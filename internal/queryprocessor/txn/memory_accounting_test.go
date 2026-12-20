package txn

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

// memStatsMu serializes process-global runtime.ReadMemStats calls in this
// package. Callers must remain non-parallel.
var memStatsMu sync.Mutex

func liveTxnHeap() uint64 {
	memStatsMu.Lock()
	defer memStatsMu.Unlock()
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

func wantTxTooLarge(t *testing.T, label string, err error, limit string) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.TxTooLarge {
		t.Fatalf("%s: err = %v, want TX_TOO_LARGE(%s)", label, err, limit)
	}
	detail, uerr := connectproto.UnmarshalErrorDetail(e.Wire("t").Details()[0])
	if uerr != nil {
		t.Fatal(uerr)
	}
	if got := detail.(*errdetails.ErrorInfo).GetMetadata()["limit"]; got != limit {
		t.Fatalf("%s: limit metadata = %q, want %s", label, got, limit)
	}
}

// Measure live Go HeapAlloc delta against account.Transaction.Writes() and
// ReadRecord() for small-key writes, deletes, point reads, and range reads,
// and verify TX_TOO_LARGE rejects growth without mutating accounted totals.
func TestTransactionMemoryHeapAmplificationAndLimits(t *testing.T) {
	const n = 8000

	t.Run("writes/small-deletes", func(t *testing.T) {
		before := liveTxnHeap()
		acct := request(t).Transaction(func() error { return nil })
		buf := newBuffer(acct)
		for i := range n {
			k := fmt.Appendf(nil, "k%09d", i) // 10-byte key, nil value
			if err := buf.del(k); err != nil {
				t.Fatalf("del %d: %v", i, err)
			}
		}
		peakAcct := acct.Writes()
		peakHeap := liveTxnHeap()
		runtime.KeepAlive(&buf)
		if peakAcct != n*10 {
			t.Fatalf("Writes() = %d, want %d", peakAcct, n*10)
		}
		var delta uint64
		if peakHeap > before {
			delta = peakHeap - before
		}
		amp := float64(delta) / float64(peakAcct)
		t.Logf("txn.buffer deletes: keys=%d accounted=%d B liveHeapDelta=%d B amplification=%.2fx", n, peakAcct, delta, amp)
		if amp > 40 {
			t.Errorf("txn.buffer deletes amplification %.2fx exceeds bound 40x", amp)
		}

		// Exceeding WritesMax must fail with TX_TOO_LARGE(limit=writes) and leave
		// Writes() unchanged.
		over := make([]byte, account.WritesMax-int(peakAcct)+1)
		err := buf.put([]byte("overflow"), over)
		wantTxTooLarge(t, "txn.buffer over WritesMax", err, "writes")
		if acct.Writes() != peakAcct {
			t.Errorf("Writes() after refused put = %d, want %d", acct.Writes(), peakAcct)
		}
	})

	t.Run("read_record/small-point-reads", func(t *testing.T) {
		before := liveTxnHeap()
		acct := request(t).Transaction(func() error { return nil })
		rs := readSet{acct: acct}
		for i := range n {
			k := fmt.Appendf(nil, "k%09d", i) // 10-byte key
			if err := rs.key(0, nil, k); err != nil {
				t.Fatalf("read key %d: %v", i, err)
			}
		}
		peakAcct := acct.ReadRecord()
		peakHeap := liveTxnHeap()
		runtime.KeepAlive(&rs)
		if peakAcct != n*10 {
			t.Fatalf("ReadRecord() = %d, want %d", peakAcct, n*10)
		}
		var delta uint64
		if peakHeap > before {
			delta = peakHeap - before
		}
		amp := float64(delta) / float64(peakAcct)
		t.Logf("txn.readSet point reads: keys=%d accounted=%d B liveHeapDelta=%d B amplification=%.2fx", n, peakAcct, delta, amp)
		if amp > 25 {
			t.Errorf("txn.readSet point reads amplification %.2fx exceeds bound 25x", amp)
		}

		over := make([]byte, account.ReadRecordMax-int(peakAcct)+1)
		err := rs.key(0, nil, over)
		wantTxTooLarge(t, "txn.readSet over ReadRecordMax", err, "read_record")
		if acct.ReadRecord() != peakAcct {
			t.Errorf("ReadRecord() after refused key = %d, want %d", acct.ReadRecord(), peakAcct)
		}
	})

	t.Run("read_record/small-range-reads", func(t *testing.T) {
		before := liveTxnHeap()
		acct := request(t).Transaction(func() error { return nil })
		rs := readSet{acct: acct}
		for i := range n {
			lo := fmt.Appendf(nil, "a%09d", i)
			hi := fmt.Appendf(nil, "b%09d", i)
			if err := rs.span(0, nil, lo, hi); err != nil {
				t.Fatalf("read span %d: %v", i, err)
			}
		}
		peakAcct := acct.ReadRecord()
		peakHeap := liveTxnHeap()
		runtime.KeepAlive(&rs)
		if peakAcct != n*20 {
			t.Fatalf("ReadRecord() = %d, want %d", peakAcct, n*20)
		}
		var delta uint64
		if peakHeap > before {
			delta = peakHeap - before
		}
		amp := float64(delta) / float64(peakAcct)
		t.Logf("txn.readSet range reads: spans=%d accounted=%d B liveHeapDelta=%d B amplification=%.2fx", n, peakAcct, delta, amp)
		if amp > 25 {
			t.Errorf("txn.readSet range reads amplification %.2fx exceeds bound 25x", amp)
		}
	})
}
