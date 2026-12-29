package dbid

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
)

type stubView struct {
	val      []byte
	found    bool
	getErr   error
	closeErr error
	catVer   logentry.LSN
	lsn      logentry.LSN
	closed   bool
}

func (v *stubView) Get([]byte) ([]byte, bool, error) { return v.val, v.found, v.getErr }
func (v *stubView) CatalogVersion() logentry.LSN     { return v.catVer }
func (v *stubView) LSN() logentry.LSN                { return v.lsn }
func (v *stubView) Close() error                     { v.closed = true; return v.closeErr }

type stubLeader struct {
	reqs    []commitrequest.Request
	ans     commitrequest.Answer
	err     error
	commits int
}

func (l *stubLeader) Commit(_ context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	l.commits++
	l.reqs = append(l.reqs, req)
	return l.ans, l.err
}

func (l *stubLeader) Release(logentry.Ticket) {}

func TestStoreLoadOrInitPersistsLoadsAndRejectsCorruption(t *testing.T) {
	// Missing key generates and commits a valid 40-byte DatabaseHistory
	// (new DB ID, history number 1, new history ID) after closing view.
	s := New()
	if s.Get().IsSome() {
		t.Fatal("Get before LoadOrInit returned Some")
	}
	v := &stubView{catVer: 7, lsn: 9}
	var waitedLSN logentry.LSN
	ld := &stubLeader{ans: commitrequest.Answer{Kind: commitrequest.Committed, LSN: 10}}
	dh1, err := s.LoadOrInit(t.Context(), v, Committer{
		NewID: Random,
		Leading: func() (shardcommit.Leader, error) {
			if !v.closed {
				t.Error("view must be closed before commit")
			}
			return ld, nil
		},
		Committed: func(_ context.Context, ans commitrequest.Answer) error {
			waitedLSN = ans.LSN
			return nil
		},
	})
	if err != nil {
		t.Fatalf("LoadOrInit create: %v", err)
	}
	if err := dh1.Validate(); err != nil || dh1.Number() != 1 {
		t.Fatalf("initial DatabaseHistory = %v (validate=%v), want valid with number 1", dh1, err)
	}
	if ld.commits != 1 || waitedLSN != 10 {
		t.Fatalf("commits=%d waitedLSN=%d, want 1 and 10", ld.commits, waitedLSN)
	}
	put, ok := ld.reqs[0].Mutations[0].(logentry.TablePut)
	raw1 := dh1.Bytes()
	if !ok || !bytes.Equal(put.Key, keyspace.DatabaseIdKey()) || len(put.Value) != ids.DatabaseHistorySize || !bytes.Equal(put.Value, raw1[:]) {
		t.Fatalf("unexpected persisted mutation: %+v", ld.reqs[0].Mutations[0])
	}
	if got, ok := s.Get().Get(); !ok || got != dh1 {
		t.Fatalf("Get = (%v, %v), want (%v, true)", got, ok, dh1)
	}

	// Existing valid 40-byte value (including history number > 1) loads
	// without committing and preserves both IDs and number.
	dhExisting, err := ids.NewDatabaseHistory(dh1.DatabaseID(), 7, dh1.HistoryID())
	if err != nil {
		t.Fatal(err)
	}
	rawExisting := dhExisting.Bytes()
	s2 := New()
	v2 := &stubView{val: rawExisting[:], found: true}
	ld2 := &stubLeader{}
	dh2, err := s2.LoadOrInit(t.Context(), v2, Committer{
		Leading:   func() (shardcommit.Leader, error) { return ld2, nil },
		Committed: shardcommit.CommittedOnly,
	})
	if err != nil || dh2 != dhExisting || ld2.commits != 0 || !v2.closed {
		t.Fatalf("LoadOrInit existing = (%v, %v, commits=%d, closed=%v), want (%v, nil, 0, true)", dh2, err, ld2.commits, v2.closed, dhExisting)
	}
	if got, ok := s2.Get().Get(); !ok || got != dhExisting {
		t.Fatalf("s2.Get = (%v, %v), want (%v, true)", got, ok, dhExisting)
	}

	// Legacy 16-byte value, wrong lengths, and zero components all return
	// ErrDataCorrupted and leave Get unset.
	legacyDBID := dh1.DatabaseID().Bytes()
	zeroDB := raw1
	clear(zeroDB[:ids.DatabaseIDSize])
	zeroNum := raw1
	clear(zeroNum[ids.DatabaseIDSize : ids.DatabaseIDSize+8])
	zeroHist := raw1
	clear(zeroHist[ids.DatabaseIDSize+8:])
	var allZero [ids.DatabaseHistorySize]byte
	for _, tc := range []struct {
		name string
		val  []byte
	}{
		{"legacy_16_bytes", legacyDBID[:]},
		{"len_39", raw1[:39]},
		{"len_41", append(append([]byte(nil), raw1[:]...), 1)},
		{"all_zeros", allZero[:]},
		{"zero_db_id", zeroDB[:]},
		{"zero_history_number", zeroNum[:]},
		{"zero_history_id", zeroHist[:]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := New()
			vc := &stubView{val: tc.val, found: true}
			if _, err := sc.LoadOrInit(t.Context(), vc, Committer{
				Leading:   func() (shardcommit.Leader, error) { return ld2, nil },
				Committed: shardcommit.CommittedOnly,
			}); !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("LoadOrInit(%s) = %v, want ErrDataCorrupted", tc.name, err)
			}
			if sc.Get().IsSome() || !vc.closed {
				t.Fatalf("state after corrupt load (%s): some=%v closed=%v", tc.name, sc.Get().IsSome(), vc.closed)
			}
		})
	}

	// View get/close errors and aborted commit propagate cleanly.
	getErr := errors.New("view get failed")
	s4 := New()
	v4 := &stubView{getErr: getErr}
	if _, err := s4.LoadOrInit(t.Context(), v4, Committer{
		Leading:   func() (shardcommit.Leader, error) { return ld2, nil },
		Committed: shardcommit.CommittedOnly,
	}); !errors.Is(err, getErr) || !v4.closed || s4.Get().IsSome() {
		t.Fatalf("LoadOrInit get error = %v, closed=%v, some=%v", err, v4.closed, s4.Get().IsSome())
	}
	s5 := New()
	ldAbort := &stubLeader{ans: commitrequest.Answer{Kind: commitrequest.Aborted}}
	if _, err := s5.LoadOrInit(t.Context(), &stubView{}, Committer{
		NewID:     Random,
		Leading:   func() (shardcommit.Leader, error) { return ldAbort, nil },
		Committed: shardcommit.CommittedOnly,
	}); err == nil || s5.Get().IsSome() {
		t.Fatalf("LoadOrInit aborted = (%v, some=%v), want error and None", err, s5.Get().IsSome())
	}

	// Missing NewID refuses instead of generating a random identity.
	s6 := New()
	if _, err := s6.LoadOrInit(t.Context(), &stubView{}, Committer{
		Leading:   func() (shardcommit.Leader, error) { return ld2, nil },
		Committed: shardcommit.CommittedOnly,
	}); err == nil || s6.Get().IsSome() || ld2.commits != 0 {
		t.Fatalf("LoadOrInit with nil NewID = (err=%v, some=%v, commits=%d), want error, None, 0 commits", err, s6.Get().IsSome(), ld2.commits)
	}

	// NewID error stops before committing and leaves Get unset.
	newIDErr := errors.New("claim refused")
	s7 := New()
	if _, err := s7.LoadOrInit(t.Context(), &stubView{}, Committer{
		NewID:     func(context.Context) (ids.DatabaseHistory, error) { return ids.DatabaseHistory{}, newIDErr },
		Leading:   func() (shardcommit.Leader, error) { return ld2, nil },
		Committed: shardcommit.CommittedOnly,
	}); !errors.Is(err, newIDErr) || s7.Get().IsSome() || ld2.commits != 0 {
		t.Fatalf("LoadOrInit with NewID error = (err=%v, some=%v, commits=%d), want %v, None, 0 commits", err, s7.Get().IsSome(), ld2.commits, newIDErr)
	}

	// Existing identity does not call NewID.
	called := false
	s8 := New()
	if got, err := s8.LoadOrInit(t.Context(), &stubView{val: rawExisting[:], found: true}, Committer{
		NewID: func(context.Context) (ids.DatabaseHistory, error) {
			called = true
			return ids.DatabaseHistory{}, newIDErr
		},
		Leading:   func() (shardcommit.Leader, error) { return ld2, nil },
		Committed: shardcommit.CommittedOnly,
	}); err != nil || got != dhExisting || called {
		t.Fatalf("LoadOrInit existing with NewID = (%v, %v, called=%v), want (%v, nil, false)", got, err, called, dhExisting)
	}
}
