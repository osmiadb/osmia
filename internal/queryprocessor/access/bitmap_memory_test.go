package access

import (
	"errors"
	"runtime"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func bitmapMemoryTestTable(t *testing.T) (*catalog.Table, catalog.IndexID, catalog.IndexID) {
	t.Helper()
	tbl := catalog.NewTable(91)
	id, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	a, err := tbl.AddColumn("a", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	b, err := tbl.AddColumn("b", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{id}); err != nil {
		t.Fatal(err)
	}
	idxA, err := tbl.AddIndex(a)
	if err != nil {
		t.Fatal(err)
	}
	idxB, err := tbl.AddIndex(b)
	if err != nil {
		t.Fatal(err)
	}
	return tbl, idxA, idxB
}

func newBitmapAcct(t *testing.T) *account.Statement {
	t.Helper()
	return account.NewRequest(t.Context(), tenant.ID{}, account.User).
		Transaction(func() error { return nil }).
		Statement()
}

func fullEncodedBitmapChunk(t *testing.T) []byte {
	t.Helper()
	var ch bitmap.Chunk
	for off := range uint16(bitmap.ChunkBits) {
		ch.Set(off)
	}
	return ch.Encode()
}

func wantBitmapMemoryLimit(t *testing.T, label string, err error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.SizeLimitExceeded {
		t.Fatalf("%s: err = %v, want SIZE_LIMIT_EXCEEDED(statement_memory)", label, err)
	}
	detail, uerr := connectproto.UnmarshalErrorDetail(e.Wire("t").Details()[0])
	if uerr != nil {
		t.Fatal(uerr)
	}
	if got := detail.(*errdetails.ErrorInfo).GetMetadata()["limit"]; got != "statement_memory" {
		t.Fatalf("%s: limit metadata = %q, want statement_memory", label, got)
	}
}

// ScanBitmap with ORDER BY must not preallocate a slice of size Cardinality()
// before checking statement_memory. A 512-chunk contiguous Roaring span holds
// 2,097,152 row IDs in ~32 bytes of bitmap memory; without capping initial
// capacity, make([]sortCandidate, 0, card) allocates 64 MiB before the first
// Hold call fires.
func TestScanBitmapOrderByDoesNotPreallocateFullCardinalityBeforeHold(t *testing.T) {
	tbl, idxA, idxB := bitmapMemoryTestTable(t)
	tx := newBitmapMemTxn()
	fullChunk := fullEncodedBitmapChunk(t)

	// 512 contiguous full chunks = 2,097,152 row IDs in a single Roaring span.
	const numChunks = 512
	valOne := keyspace.BitmapOf(keyspace.Int64(1))
	for cid := range uint64(numChunks) {
		k, err := keyspace.BitmapForwardKey(uint64(tbl.ID), uint64(idxA), keyspace.NoTenant(), valOne, cid)
		if err != nil {
			t.Fatal(err)
		}
		tx.keys[string(k)] = fullChunk
	}
	// Populate reverse 0x01 entries for the first 32 row IDs so the gather loop
	// reaches sortScope.Hold cleanly before running out of reverse entries.
	encVal, err := keyspace.EncodeBitmapValue(valOne)
	if err != nil {
		t.Fatal(err)
	}
	for rid := uint64(0); rid < 32; rid++ {
		rk, err := keyspace.BitmapReverseKey(uint64(tbl.ID), uint64(idxB), keyspace.NoTenant(), rid)
		if err != nil {
			t.Fatal(err)
		}
		tx.keys[string(rk)] = encVal
	}

	acct := newBitmapAcct(t)
	// Leave only 128 bytes of headroom after EvalBitmap's tiny span charge.
	pre := account.MemoryMax - 128
	if err := acct.Hold(pre); err != nil {
		t.Fatal(err)
	}

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	err = ScanBitmap(tx, acct, Table{Def: tbl}, BitmapScanOptions{
		Where:   &BitmapExpr{Kind: BitmapEq, IndexID: uint32(idxA), Value: types.Int64Value(1)},
		OrderBy: []BitmapOrderCol{{IndexID: uint32(idxB)}},
	}, func(Row, int) (bool, error) { return true, nil })

	runtime.ReadMemStats(&after)
	wantBitmapMemoryLimit(t, "ScanBitmap ORDER BY over 2M-row span", err)
	if acct.Memory() != int64(pre) {
		t.Fatalf("ScanBitmap ORDER BY leaked %d bytes on SIZE_LIMIT_EXCEEDED", acct.Memory()-int64(pre))
	}

	allocDelta := after.TotalAlloc - before.TotalAlloc
	t.Logf("ScanBitmap ORDER BY 2M-row span abort: TotalAlloc delta = %d B", allocDelta)
	// Uncapped make([]sortCandidate, 0, 2_097_152) allocates >= 64 MiB.
	const maxAllowedAlloc = 16 << 20
	if allocDelta > maxAllowedAlloc {
		t.Fatalf("ScanBitmap ORDER BY allocated %d B before statement_memory abort (want <= %d B)", allocDelta, maxAllowedAlloc)
	}
}

// ScanBitmapPage.processGroup must charge statement_memory incrementally while
// decoding matching row IDs in a tie group rather than materializing the full
// matchingIDs and ties slices upfront.
func TestScanBitmapPageTieGroupDoesNotPreallocateBeforeHold(t *testing.T) {
	tbl, idxA, _ := bitmapMemoryTestTable(t)
	tx := newBitmapMemTxn()
	fullChunk := fullEncodedBitmapChunk(t)

	// 512 contiguous full chunks for a = 1 (2,097,152 matching row IDs).
	const numChunks = 512
	valOne := keyspace.BitmapOf(keyspace.Int64(1))
	for cid := range uint64(numChunks) {
		k, err := keyspace.BitmapForwardKey(uint64(tbl.ID), uint64(idxA), keyspace.NoTenant(), valOne, cid)
		if err != nil {
			t.Fatal(err)
		}
		tx.keys[string(k)] = fullChunk
	}

	acct := newBitmapAcct(t)
	// Leave enough headroom for the 512 tiny chunk payloads (~3.5 KiB) plus
	// 128 bytes so processGroup fails early inside matchingIDs collection.
	chunkBudget := numChunks*len(fullChunk) + 128
	pre := account.MemoryMax - chunkBudget
	if err := acct.Hold(pre); err != nil {
		t.Fatal(err)
	}

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	_, err := ScanBitmapPage(tx, acct, Table{Def: tbl}, BitmapPageOptions{
		OrderIndexID: uint32(idxA),
		ScanLimit:    PageScanNoLimit,
		Columns:      []int{1}, // covering (a only) -> byRowID=true
	}, func(Row, int) (PageAction, error) { return PageContinue, nil })

	runtime.ReadMemStats(&after)
	wantBitmapMemoryLimit(t, "ScanBitmapPage 2M-row tie group", err)
	if acct.Memory() != int64(pre) {
		t.Fatalf("ScanBitmapPage leaked %d bytes on SIZE_LIMIT_EXCEEDED", acct.Memory()-int64(pre))
	}

	allocDelta := after.TotalAlloc - before.TotalAlloc
	t.Logf("ScanBitmapPage 2M-row tie group abort: TotalAlloc delta = %d B", allocDelta)
	// Uncapped matchingIDs (16+ MiB) + make([]tieEntry, 0, 2M) (128 MiB) allocates > 140 MiB.
	const maxAllowedAlloc = 16 << 20
	if allocDelta > maxAllowedAlloc {
		t.Fatalf("ScanBitmapPage tie group allocated %d B before statement_memory abort (want <= %d B)", allocDelta, maxAllowedAlloc)
	}
}

// Measure live HeapAlloc vs account.Statement.Memory() and verify zero leaked
// accounting bytes across EvalBitmap, ScanBitmap ORDER BY, and ScanBitmapPage.
func TestBitmapOperatorsHeapAmplificationAndZeroLeak(t *testing.T) {
	tbl, idxA, idxB := bitmapMemoryTestTable(t)
	tx := newBitmapMemTxn()
	at := Table{Def: tbl}

	// Insert 3,000 rows with interleaved values so bitmaps stay non-trivial
	// (array/bitset containers) and form a large tie group on a = 0.
	const nRows = 3000
	var changes []Change
	for i := range nRows {
		r, err := Encode(at, []types.Value{
			types.Int64Value(int64(i + 1)),
			types.Int64Value(int64(i % 2)),
			types.Int64Value(int64(nRows - i)),
		})
		if err != nil {
			t.Fatal(err)
		}
		changes = append(changes, Change{New: &r, N: i})
	}
	if err := Apply(tx, newBitmapAcct(t), &at, "seed", changes...); err != nil {
		t.Fatal(err)
	}

	liveHeap := func() uint64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}

	// 1. EvalBitmap: RoaringBitmap tracks exact heap bytes (ratio <= 6x).
	t.Run("EvalBitmap", func(t *testing.T) {
		acct := newBitmapAcct(t)
		before := liveHeap()
		res, err := EvalBitmap(tx, acct, at, &BitmapExpr{
			Kind: BitmapAnd,
			Children: []*BitmapExpr{
				{Kind: BitmapEq, IndexID: uint32(idxA), Value: types.Int64Value(0)},
				{Kind: BitmapRange, IndexID: uint32(idxB), Lower: []Bound{{Value: types.Int64Value(1), Inclusive: true}}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		peakAcct := acct.Memory()
		peakHeap := liveHeap()
		runtime.KeepAlive(res)
		res.Release()
		if acct.Memory() != 0 {
			t.Fatalf("EvalBitmap leaked %d bytes after Release", acct.Memory())
		}
		if peakAcct <= 0 || res.Rows != nil {
			t.Fatalf("EvalBitmap peakAcct=%d", peakAcct)
		}
		var delta uint64
		if peakHeap > before {
			delta = peakHeap - before
		}
		amp := float64(delta) / float64(peakAcct)
		t.Logf("EvalBitmap: accounted=%d B liveHeapDelta=%d B amplification=%.2fx", peakAcct, delta, amp)
		if amp > 12 {
			t.Errorf("EvalBitmap amplification %.2fx exceeds bound 12x", amp)
		}
	})

	// 2. ScanBitmap ORDER BY: measures live heap while candidates are retained,
	// and verifies zero leak on normal completion and mid-stream callback error.
	t.Run("ScanBitmap/OrderBy", func(t *testing.T) {
		acct := newBitmapAcct(t)
		before := liveHeap()
		var peakAcct int64
		var peakHeap uint64
		count := 0
		err := ScanBitmap(tx, acct, at, BitmapScanOptions{
			Where:   &BitmapExpr{Kind: BitmapEq, IndexID: uint32(idxA), Value: types.Int64Value(0)},
			OrderBy: []BitmapOrderCol{{IndexID: uint32(idxB)}},
		}, func(Row, int) (bool, error) {
			if count == 0 {
				peakAcct = acct.Memory()
				peakHeap = liveHeap()
			}
			count++
			return true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if count != nRows/2 || acct.Memory() != 0 {
			t.Fatalf("ScanBitmap ORDER BY: count=%d memory=%d, want %d and 0", count, acct.Memory(), nRows/2)
		}
		var delta uint64
		if peakHeap > before {
			delta = peakHeap - before
		}
		amp := float64(delta) / float64(peakAcct)
		t.Logf("ScanBitmap ORDER BY: rows=%d accounted=%d B liveHeapDelta=%d B amplification=%.2fx", count, peakAcct, delta, amp)
		if amp > 25 {
			t.Errorf("ScanBitmap ORDER BY amplification %.2fx exceeds bound 25x", amp)
		}

		// Mid-stream error must leave zero leaked bytes.
		boom := errors.New("stop scan")
		acct = newBitmapAcct(t)
		err = ScanBitmap(tx, acct, at, BitmapScanOptions{
			Where:   &BitmapExpr{Kind: BitmapEq, IndexID: uint32(idxA), Value: types.Int64Value(0)},
			OrderBy: []BitmapOrderCol{{IndexID: uint32(idxB)}},
		}, func(Row, int) (bool, error) { return false, boom })
		if !errors.Is(err, boom) || acct.Memory() != 0 {
			t.Fatalf("ScanBitmap mid-stream error: err=%v memory=%d, want %v and 0", err, acct.Memory(), boom)
		}
	})

	// 3. ScanBitmapPage tie group (non-covering PK tie-break): measures live
	// heap while ties are retained, and verifies zero leak on PageStop / error.
	t.Run("ScanBitmapPage/TieGroup", func(t *testing.T) {
		acct := newBitmapAcct(t)
		before := liveHeap()
		var peakAcct int64
		var peakHeap uint64
		count := 0
		_, err := ScanBitmapPage(tx, acct, at, BitmapPageOptions{
			OrderIndexID: uint32(idxA),
			ScanLimit:    PageScanNoLimit,
		}, func(Row, int) (PageAction, error) {
			if count == 0 {
				peakAcct = acct.Memory()
				peakHeap = liveHeap()
			}
			count++
			if count == 10 {
				return PageStop, nil
			}
			return PageContinue, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if count != 10 || acct.Memory() != 0 {
			t.Fatalf("ScanBitmapPage tie group: count=%d memory=%d, want 10 and 0", count, acct.Memory())
		}
		var delta uint64
		if peakHeap > before {
			delta = peakHeap - before
		}
		amp := float64(delta) / float64(peakAcct)
		t.Logf("ScanBitmapPage tie group: accounted=%d B liveHeapDelta=%d B amplification=%.2fx", peakAcct, delta, amp)
		if amp > 25 {
			t.Errorf("ScanBitmapPage tie group amplification %.2fx exceeds bound 25x", amp)
		}
	})
}
