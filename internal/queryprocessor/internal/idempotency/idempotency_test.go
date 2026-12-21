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

func TestDecodeRecordRejectsBadKindAndShortInput(t *testing.T) {
	if _, err := DecodeRecord(nil); err == nil {
		t.Fatal("empty record must fail decode")
	}
	if _, err := DecodeRecord([]byte{RecordOfExecuteTx}); err == nil {
		t.Fatal("truncated record must fail decode")
	}
	bad := make([]byte, RecordHeader)
	bad[0] = 99
	if _, err := DecodeRecord(bad); err == nil {
		t.Fatal("unknown kind must fail decode")
	}
	t0 := time.Unix(10, 0).UTC()
	exp := t0.Add(time.Minute)
	buf := make([]byte, RecordHeader+2)
	buf[0] = RecordOfExecuteTx
	binary.BigEndian.PutUint64(buf[1+sha256.Size:], uint64(t0.UnixNano()))
	binary.BigEndian.PutUint64(buf[1+sha256.Size+commitrequest.LeaderTimeBytes:], uint64(exp.UnixNano()))
	copy(buf[RecordHeader:], "ok")
	r, err := DecodeRecord(buf)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Valid(t0) || r.Valid(exp) || string(r.Response) != "ok" {
		t.Fatalf("decoded record mismatch: %+v", r)
	}
	if got := RecordSize([]byte("k"), []byte("ok"), fencetoken.Digest{}); got != int64(1+RecordHeader+2) {
		t.Fatalf("RecordSize = %d, want %d", got, 1+RecordHeader+2)
	}
	_ = logentry.LSN(0)
	_ = snapshots.HoldMax
}
