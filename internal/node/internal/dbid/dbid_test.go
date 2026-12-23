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
	// Missing key generates and commits a valid 16-byte ID after closing view.
	s := New()
	if s.Get().IsSome() {
		t.Fatal("Get before LoadOrInit returned Some")
	}
	v := &stubView{catVer: 7, lsn: 9}
	var waitedLSN logentry.LSN
	ld := &stubLeader{ans: commitrequest.Answer{Kind: commitrequest.Committed, LSN: 10}}
	id1, err := s.LoadOrInit(t.Context(), v, Committer{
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
	if ld.commits != 1 || waitedLSN != 10 {
		t.Fatalf("commits=%d waitedLSN=%d, want 1 and 10", ld.commits, waitedLSN)
	}
	put, ok := ld.reqs[0].Mutations[0].(logentry.TablePut)
	raw1 := id1.Bytes()
	if !ok || !bytes.Equal(put.Key, keyspace.DatabaseIdKey()) || !bytes.Equal(put.Value, raw1[:]) {
		t.Fatalf("unexpected persisted mutation: %+v", ld.reqs[0].Mutations[0])
	}
	if got, ok := s.Get().Get(); !ok || got != id1 {
		t.Fatalf("Get = (%v, %v), want (%v, true)", got, ok, id1)
	}

	// Existing valid value loads without committing.
	s2 := New()
	v2 := &stubView{val: raw1[:], found: true}
	ld2 := &stubLeader{}
	id2, err := s2.LoadOrInit(t.Context(), v2, Committer{
		Leading:   func() (shardcommit.Leader, error) { return ld2, nil },
		Committed: shardcommit.CommittedOnly,
	})
	if err != nil || id2 != id1 || ld2.commits != 0 || !v2.closed {
		t.Fatalf("LoadOrInit existing = (%v, %v, commits=%d, closed=%v), want (%v, nil, 0, true)", id2, err, ld2.commits, v2.closed, id1)
	}
	if got, ok := s2.Get().Get(); !ok || got != id1 {
		t.Fatalf("s2.Get = (%v, %v), want (%v, true)", got, ok, id1)
	}

	// Corrupt all-zero value returns ErrDataCorrupted and leaves Get unset.
	var zero [ids.DatabaseIDSize]byte
	s3 := New()
	v3 := &stubView{val: zero[:], found: true}
	if _, err := s3.LoadOrInit(t.Context(), v3, Committer{
		Leading:   func() (shardcommit.Leader, error) { return ld2, nil },
		Committed: shardcommit.CommittedOnly,
	}); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("LoadOrInit zero = %v, want ErrDataCorrupted", err)
	}
	if s3.Get().IsSome() || !v3.closed {
		t.Fatalf("s3 state after corrupt load: some=%v closed=%v", s3.Get().IsSome(), v3.closed)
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
		Leading:   func() (shardcommit.Leader, error) { return ldAbort, nil },
		Committed: shardcommit.CommittedOnly,
	}); err == nil || s5.Get().IsSome() {
		t.Fatalf("LoadOrInit aborted = (%v, some=%v), want error and None", err, s5.Get().IsSome())
	}
}
