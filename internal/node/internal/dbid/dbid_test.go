package dbid

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
)

type stubView struct {
	vals     map[string][]byte
	getErr   error
	closeErr error
	catVer   logentry.LSN
	lsn      logentry.LSN
	closed   bool
}

func (v *stubView) Get(key []byte) ([]byte, bool, error) {
	if v.getErr != nil {
		return nil, false, v.getErr
	}
	val, ok := v.vals[string(key)]
	return val, ok, nil
}
func (v *stubView) CatalogVersion() logentry.LSN { return v.catVer }
func (v *stubView) LSN() logentry.LSN            { return v.lsn }
func (v *stubView) Close() error                 { v.closed = true; return v.closeErr }

func testKey(t *testing.T, seed byte) stamp.SigningKey {
	t.Helper()
	var raw [stamp.SigningKeySize]byte
	for i := range raw {
		raw[i] = seed + byte(i+1)
	}
	sk, err := stamp.DecodeSigningKey(raw[:])
	if err != nil {
		t.Fatal(err)
	}
	return sk
}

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
	// Missing keys generate and commit a valid 40-byte DatabaseHistory and
	// 32-byte SigningKey in one Meta entry after closing view.
	s := New()
	if s.Get().IsSome() {
		t.Fatal("Get before LoadOrInit returned Some")
	}
	if _, err := s.SignStamp(1); err == nil {
		t.Fatal("SignStamp before LoadOrInit succeeded")
	}
	if _, err := s.VerifyStamp(stamp.Parsed{}); err == nil {
		t.Fatal("VerifyStamp before LoadOrInit succeeded")
	}
	v := &stubView{catVer: 7, lsn: 9}
	var waitedLSN logentry.LSN
	ld := &stubLeader{ans: commitrequest.Answer{Kind: commitrequest.Committed, LSN: 10}}
	wantKey := testKey(t, 11)
	rawWantKey := wantKey.Bytes()
	dh1, err := s.LoadOrInit(t.Context(), v, Committer{
		NewID:         Random,
		NewSigningKey: func(context.Context) (stamp.SigningKey, error) { return wantKey, nil },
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
	if len(ld.reqs[0].Mutations) != 2 {
		t.Fatalf("initial mutations = %d, want 2 (0x24 and 0x2d)", len(ld.reqs[0].Mutations))
	}
	put, ok := ld.reqs[0].Mutations[0].(logentry.TablePut)
	raw1 := dh1.Bytes()
	if !ok || !bytes.Equal(put.Key, keyspace.DatabaseIdKey()) || len(put.Value) != ids.DatabaseHistorySize || !bytes.Equal(put.Value, raw1[:]) {
		t.Fatalf("unexpected persisted database_id mutation: %+v", ld.reqs[0].Mutations[0])
	}
	sigPut, ok := ld.reqs[0].Mutations[1].(logentry.TablePut)
	if !ok || !bytes.Equal(sigPut.Key, keyspace.StampSigningKeyKey()) || len(sigPut.Value) != stamp.SigningKeySize || !bytes.Equal(sigPut.Value, rawWantKey[:]) {
		t.Fatalf("unexpected persisted stamp_signing_key mutation: %+v", ld.reqs[0].Mutations[1])
	}
	if got, ok := s.Get().Get(); !ok || got != dh1 {
		t.Fatalf("Get = (%v, %v), want (%v, true)", got, ok, dh1)
	}

	// SignStamp and VerifyStamp succeed with zero Meta views and enforce
	// format -> history (WATERMARK_INVALID) -> signature (INVALID_VALUE).
	tok, err := s.SignStamp(12345)
	if err != nil {
		t.Fatalf("SignStamp: %v", err)
	}
	parsed, err := stamp.Parse(tok)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	gotStamp, err := s.VerifyStamp(parsed)
	if err != nil || gotStamp != 12345 {
		t.Fatalf("VerifyStamp = (%d, %v), want (12345, nil)", gotStamp, err)
	}
	if _, err := s.VerifyStamp(stamp.Parsed{}); err == nil {
		t.Fatal("VerifyStamp(zero) unexpectedly succeeded")
	} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.InvalidValue {
		t.Fatalf("VerifyStamp(zero) = %v, want INVALID_VALUE", err)
	}
	otherDH, err := ids.NewDatabaseHistory(dh1.DatabaseID(), 2, dh1.HistoryID())
	if err != nil {
		t.Fatal(err)
	}
	otherKey := testKey(t, 77)
	// Wrong history signed with a rotated (different) key must still return
	// WATERMARK_INVALID rather than INVALID_VALUE.
	for _, tc := range []struct {
		name string
		key  stamp.SigningKey
	}{
		{"rotated_key", otherKey},
		{"active_key", wantKey},
	} {
		otherTok, err := stamp.Encode(otherDH, tc.key, 12345)
		if err != nil {
			t.Fatal(err)
		}
		otherParsed, err := stamp.Parse(otherTok)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.VerifyStamp(otherParsed); err == nil {
			t.Fatalf("VerifyStamp(wrong history, %s) unexpectedly succeeded", tc.name)
		} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.WatermarkInvalid {
			t.Fatalf("VerifyStamp(wrong history, %s) = %v, want WATERMARK_INVALID", tc.name, err)
		}
	}
	badSigTok, err := stamp.Encode(dh1, otherKey, 12345)
	if err != nil {
		t.Fatal(err)
	}
	badSigParsed, err := stamp.Parse(badSigTok)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.VerifyStamp(badSigParsed); err == nil {
		t.Fatal("VerifyStamp(bad signature) unexpectedly succeeded")
	} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.InvalidValue {
		t.Fatalf("VerifyStamp(bad signature) = %v, want INVALID_VALUE", err)
	}

	// Existing valid pair loads without committing and preserves both.
	dhExisting, err := ids.NewDatabaseHistory(dh1.DatabaseID(), 7, dh1.HistoryID())
	if err != nil {
		t.Fatal(err)
	}
	rawExisting := dhExisting.Bytes()
	rawOtherKey := otherKey.Bytes()
	s2 := New()
	v2 := &stubView{vals: map[string][]byte{
		string(keyspace.DatabaseIdKey()):      rawExisting[:],
		string(keyspace.StampSigningKeyKey()): rawOtherKey[:],
	}}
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
	tok2, err := s2.SignStamp(77)
	if err != nil {
		t.Fatalf("s2.SignStamp: %v", err)
	}
	p2, err := stamp.Parse(tok2)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := s2.VerifyStamp(p2); err != nil || got != 77 {
		t.Fatalf("s2.VerifyStamp = (%d, %v), want (77, nil)", got, err)
	}

	// Missing partner key, wrong lengths, and zero components all return
	// ErrDataCorrupted and leave Get unset.
	legacyDBID := dh1.DatabaseID().Bytes()
	zeroDB := raw1
	clear(zeroDB[:ids.DatabaseIDSize])
	zeroNum := raw1
	clear(zeroNum[ids.DatabaseIDSize : ids.DatabaseIDSize+8])
	zeroHist := raw1
	clear(zeroHist[ids.DatabaseIDSize+8:])
	var allZero [ids.DatabaseHistorySize]byte
	var allZeroKey [stamp.SigningKeySize]byte
	for _, tc := range []struct {
		name string
		vals map[string][]byte
	}{
		{"missing_signing_key", map[string][]byte{string(keyspace.DatabaseIdKey()): raw1[:]}},
		{"missing_database_id", map[string][]byte{string(keyspace.StampSigningKeyKey()): rawWantKey[:]}},
		{"legacy_16_bytes", map[string][]byte{string(keyspace.DatabaseIdKey()): legacyDBID[:], string(keyspace.StampSigningKeyKey()): rawWantKey[:]}},
		{"len_39", map[string][]byte{string(keyspace.DatabaseIdKey()): raw1[:39], string(keyspace.StampSigningKeyKey()): rawWantKey[:]}},
		{"len_41", map[string][]byte{string(keyspace.DatabaseIdKey()): append(append([]byte(nil), raw1[:]...), 1), string(keyspace.StampSigningKeyKey()): rawWantKey[:]}},
		{"all_zeros", map[string][]byte{string(keyspace.DatabaseIdKey()): allZero[:], string(keyspace.StampSigningKeyKey()): rawWantKey[:]}},
		{"zero_db_id", map[string][]byte{string(keyspace.DatabaseIdKey()): zeroDB[:], string(keyspace.StampSigningKeyKey()): rawWantKey[:]}},
		{"zero_history_number", map[string][]byte{string(keyspace.DatabaseIdKey()): zeroNum[:], string(keyspace.StampSigningKeyKey()): rawWantKey[:]}},
		{"zero_history_id", map[string][]byte{string(keyspace.DatabaseIdKey()): zeroHist[:], string(keyspace.StampSigningKeyKey()): rawWantKey[:]}},
		{"key_len_31", map[string][]byte{string(keyspace.DatabaseIdKey()): raw1[:], string(keyspace.StampSigningKeyKey()): rawWantKey[:31]}},
		{"key_len_33", map[string][]byte{string(keyspace.DatabaseIdKey()): raw1[:], string(keyspace.StampSigningKeyKey()): append(append([]byte(nil), rawWantKey[:]...), 1)}},
		{"key_all_zeros", map[string][]byte{string(keyspace.DatabaseIdKey()): raw1[:], string(keyspace.StampSigningKeyKey()): allZeroKey[:]}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := New()
			vc := &stubView{vals: tc.vals}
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
		NewID:         Random,
		NewSigningKey: RandomSigningKey,
		Leading:       func() (shardcommit.Leader, error) { return ldAbort, nil },
		Committed:     shardcommit.CommittedOnly,
	}); err == nil || s5.Get().IsSome() {
		t.Fatalf("LoadOrInit aborted = (%v, some=%v), want error and None", err, s5.Get().IsSome())
	}

	// Missing NewID or NewSigningKey refuses instead of generating randomly.
	s6 := New()
	if _, err := s6.LoadOrInit(t.Context(), &stubView{}, Committer{
		NewSigningKey: RandomSigningKey,
		Leading:       func() (shardcommit.Leader, error) { return ld2, nil },
		Committed:     shardcommit.CommittedOnly,
	}); err == nil || s6.Get().IsSome() || ld2.commits != 0 {
		t.Fatalf("LoadOrInit with nil NewID = (err=%v, some=%v, commits=%d), want error, None, 0 commits", err, s6.Get().IsSome(), ld2.commits)
	}
	s6b := New()
	if _, err := s6b.LoadOrInit(t.Context(), &stubView{}, Committer{
		NewID:     Random,
		Leading:   func() (shardcommit.Leader, error) { return ld2, nil },
		Committed: shardcommit.CommittedOnly,
	}); err == nil || s6b.Get().IsSome() || ld2.commits != 0 {
		t.Fatalf("LoadOrInit with nil NewSigningKey = (err=%v, some=%v, commits=%d), want error, None, 0 commits", err, s6b.Get().IsSome(), ld2.commits)
	}

	// NewID and NewSigningKey errors stop before committing and leave Get unset.
	newIDErr := errors.New("claim refused")
	s7 := New()
	if _, err := s7.LoadOrInit(t.Context(), &stubView{}, Committer{
		NewID:         func(context.Context) (ids.DatabaseHistory, error) { return ids.DatabaseHistory{}, newIDErr },
		NewSigningKey: RandomSigningKey,
		Leading:       func() (shardcommit.Leader, error) { return ld2, nil },
		Committed:     shardcommit.CommittedOnly,
	}); !errors.Is(err, newIDErr) || s7.Get().IsSome() || ld2.commits != 0 {
		t.Fatalf("LoadOrInit with NewID error = (err=%v, some=%v, commits=%d), want %v, None, 0 commits", err, s7.Get().IsSome(), ld2.commits, newIDErr)
	}
	newKeyErr := errors.New("key source refused")
	s7b := New()
	if _, err := s7b.LoadOrInit(t.Context(), &stubView{}, Committer{
		NewID:         Random,
		NewSigningKey: func(context.Context) (stamp.SigningKey, error) { return stamp.SigningKey{}, newKeyErr },
		Leading:       func() (shardcommit.Leader, error) { return ld2, nil },
		Committed:     shardcommit.CommittedOnly,
	}); !errors.Is(err, newKeyErr) || s7b.Get().IsSome() || ld2.commits != 0 {
		t.Fatalf("LoadOrInit with NewSigningKey error = (err=%v, some=%v, commits=%d), want %v, None, 0 commits", err, s7b.Get().IsSome(), ld2.commits, newKeyErr)
	}

	// Existing identity and key do not call NewID or NewSigningKey.
	called := false
	s8 := New()
	if got, err := s8.LoadOrInit(t.Context(), &stubView{vals: map[string][]byte{
		string(keyspace.DatabaseIdKey()):      rawExisting[:],
		string(keyspace.StampSigningKeyKey()): rawOtherKey[:],
	}}, Committer{
		NewID: func(context.Context) (ids.DatabaseHistory, error) {
			called = true
			return ids.DatabaseHistory{}, newIDErr
		},
		NewSigningKey: func(context.Context) (stamp.SigningKey, error) {
			called = true
			return stamp.SigningKey{}, newKeyErr
		},
		Leading:   func() (shardcommit.Leader, error) { return ld2, nil },
		Committed: shardcommit.CommittedOnly,
	}); err != nil || got != dhExisting || called {
		t.Fatalf("LoadOrInit existing with NewID/NewSigningKey = (%v, %v, called=%v), want (%v, nil, false)", got, err, called, dhExisting)
	}

	// RandomSigningKey returns a valid non-zero key from crypto/rand.
	rk, err := RandomSigningKey(t.Context())
	if err != nil {
		t.Fatalf("RandomSigningKey: %v", err)
	}
	if rk.Bytes() == ([stamp.SigningKeySize]byte{}) {
		t.Fatal("RandomSigningKey returned all zeros")
	}
}
