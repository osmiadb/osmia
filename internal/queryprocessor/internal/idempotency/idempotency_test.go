package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
)

func TestKeysAcquireWaitAndCancel(t *testing.T) {
	var keys Keys
	release, done := keys.Try([]byte("k"))
	if release == nil || done != nil {
		t.Fatal("first Try must acquire key")
	}
	rel2, done2 := keys.Try([]byte("k"))
	if rel2 != nil || done2 == nil {
		t.Fatal("second Try while held must return wait channel")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := keys.Acquire(ctx, []byte("k"), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Acquire after cancel = %v, want context.Canceled", err)
	}
	expired := make(chan time.Time)
	close(expired)
	if _, err := keys.Acquire(t.Context(), []byte("k"), expired); !errors.Is(err, ErrWaitLimit) {
		t.Fatalf("Acquire past limit = %v, want ErrWaitLimit", err)
	}
	release()
	select {
	case <-done2:
	default:
		t.Fatal("release must close wait channel")
	}
	rel3, err := keys.Acquire(t.Context(), []byte("k"), nil)
	if err != nil {
		t.Fatalf("Acquire after release = %v", err)
	}
	rel3()
}

func TestCounterInvalidateAndCounted(t *testing.T) {
	var gotN, gotB int64
	c := NewCounter(func(n, bytes int64) { gotN, gotB = n, bytes })
	c.Change(2, 20)
	c.Begin()
	c.Change(1, 10)
	c.Counted(2, 20)
	if gotN != 3 || gotB != 30 {
		t.Fatalf("counted = (%d,%d), want (3,30)", gotN, gotB)
	}
	c.Begin()
	c.Invalidate()
	c.Counted(99, 999)
	if gotN != 3 || gotB != 30 {
		t.Fatalf("invalidated pass replaced count with (%d,%d), want (3,30)", gotN, gotB)
	}
	c.Begin()
	c.Change(1, 5)
	c.Discard()
	if gotN != 4 || gotB != 35 {
		t.Fatalf("discard changed count to (%d,%d), want (4,35)", gotN, gotB)
	}
}

func encodeTestRecord(kind RecordKind, committed, expires time.Time, response string) []byte {
	buf := make([]byte, recordHeader+len(response))
	buf[0] = byte(kind)
	binary.BigEndian.PutUint64(buf[1+sha256.Size:], uint64(committed.UnixNano()))
	binary.BigEndian.PutUint64(buf[1+sha256.Size+commitrequest.LeaderTimeBytes:], uint64(expires.UnixNano()))
	copy(buf[recordHeader:], response)
	return buf
}

func TestDecodeRecordRejectsBadKindAndShortInput(t *testing.T) {
	if _, err := DecodeRecord(nil); err == nil {
		t.Fatal("empty record must fail decode")
	}
	if _, err := DecodeRecord([]byte{byte(RecordOfExecuteTx)}); err == nil {
		t.Fatal("truncated record must fail decode")
	}
	bad := make([]byte, recordHeader)
	bad[0] = 99
	if _, err := DecodeRecord(bad); err == nil {
		t.Fatal("unknown kind must fail decode")
	}
	t0 := time.Unix(10, 0).UTC()
	exp := t0.Add(time.Minute)
	buf := encodeTestRecord(RecordOfExecuteTx, t0, exp, "ok")
	r, err := DecodeRecord(buf)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Valid(t0) || r.Valid(exp) || string(r.Response) != "ok" {
		t.Fatalf("decoded record mismatch: %+v", r)
	}
	if got := RecordSize([]byte("k"), []byte("ok"), fencetoken.Digest{}); got != int64(1+recordHeader+2) {
		t.Fatalf("RecordSize = %d, want %d", got, 1+recordHeader+2)
	}
}

type fakeRemovalClock struct{ now time.Time }

func (c fakeRemovalClock) LeaderTime() time.Time { return c.now }

type fakeRemovalCommitter struct {
	calls int
	ans   commitrequest.Answer
	err   error
}

func (c *fakeRemovalCommitter) Commit(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
	c.calls++
	return c.ans, c.err
}

type fakeRemovalView struct {
	snapshots.View
	data map[string][]byte
}

func (v *fakeRemovalView) LSN() logentry.LSN            { return 1 }
func (v *fakeRemovalView) CatalogVersion() logentry.LSN { return 1 }
func (v *fakeRemovalView) Close() error                 { return nil }

func (v *fakeRemovalView) Get(key []byte) ([]byte, bool, error) {
	val, ok := v.data[string(key)]
	return val, ok, nil
}

func (v *fakeRemovalView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	for k, val := range v.data {
		kb := []byte(k)
		if string(kb) < string(lower) || (upper != nil && string(kb) >= string(upper)) {
			continue
		}
		if err := fn(kb, val); err != nil {
			return err
		}
	}
	return nil
}

func TestRemoveRecordsKeepsValidOverwrittenRecord(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	key := append(prefix, "k"...)
	validVal := encodeTestRecord(RecordOfExecuteTx, now, now.Add(time.Hour), "new")
	committer := &fakeRemovalCommitter{}
	var changes int
	var keys Keys
	sp := RemovalShard{
		Clock:     fakeRemovalClock{now: now},
		Committer: committer,
		Keys:      &keys,
		Records:   NewCounter(func(int64, int64) { changes++ }),
		ReadLSN:   func(context.Context) (logentry.LSN, error) { return 1, nil },
		ViewAt: func(context.Context, logentry.LSN) (snapshots.View, error) {
			return &fakeRemovalView{data: map[string][]byte{string(key): validVal}}, nil
		},
		Applied: func(context.Context, logentry.Ticket) error {
			t.Fatal("Applied must not be called when overwritten record is valid")
			return nil
		},
	}
	if err := removeRecords(t.Context(), sp, [][]byte{key}, now); err != nil {
		t.Fatalf("removeRecords = %v, want nil", err)
	}
	if committer.calls != 0 {
		t.Fatalf("removeRecords issued %d commit(s) for a valid overwritten record, want 0", committer.calls)
	}
	if changes != 0 {
		t.Fatalf("removeRecords updated record counter %d time(s), want 0", changes)
	}
}

func TestRemovalAbortedCommitLeavesCountUnchanged(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	key := append(prefix, "expired"...)
	expiredVal := encodeTestRecord(RecordOfExecuteTx, now.Add(-2*time.Hour), now.Add(-time.Hour), "old")
	committer := &fakeRemovalCommitter{
		ans: commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict},
	}
	var gotN, gotB int64
	var keys Keys
	records := NewCounter(func(n, bytes int64) { gotN, gotB = n, bytes })
	records.Change(1, int64(len(key)+len(expiredVal)))
	applied := false
	sp := RemovalShard{
		Clock:     fakeRemovalClock{now: now},
		Committer: committer,
		Keys:      &keys,
		Records:   records,
		ReadLSN:   func(context.Context) (logentry.LSN, error) { return 1, nil },
		ViewAt: func(context.Context, logentry.LSN) (snapshots.View, error) {
			return &fakeRemovalView{data: map[string][]byte{string(key): expiredVal}}, nil
		},
		Applied: func(context.Context, logentry.Ticket) error {
			applied = true
			return nil
		},
	}
	r := NewRemoval(RemovalDeps{
		Shards: func() []RemovalShard { return []RemovalShard{sp} },
		Now:    func() time.Time { return now },
		Wake:   func() {},
	})
	next, err := r.Step(t.Context())
	if err != nil || next.More {
		t.Fatalf("Removal.Step on Aborted = (%+v, %v), want (More:false, nil)", next, err)
	}
	if committer.calls != 1 {
		t.Fatalf("Commit calls = %d, want 1", committer.calls)
	}
	if applied {
		t.Fatal("Applied must not run when Commit answered Aborted")
	}
	wantBytes := int64(len(key) + len(expiredVal))
	if gotN != 1 || gotB != wantBytes {
		t.Fatalf("counter after Aborted = (%d, %d), want (1, %d)", gotN, gotB, wantBytes)
	}
}
