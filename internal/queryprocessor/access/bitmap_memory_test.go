package access

import (
	"bytes"
	"encoding/binary"
	"errors"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"maps"
	"math"
	"runtime"
	"slices"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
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
	return account.NewRequest(t.Context(), tenant.Key{}, account.User).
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

// Tests using minAllocBytes or liveHeap must remain non-parallel because
// runtime.ReadMemStats is process-global.
func minAllocBytes(t *testing.T, runs int, run func(measure func(op func()))) uint64 {
	t.Helper()
	best := uint64(math.MaxUint64)
	for range runs {
		measured := false
		run(func(op func()) {
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			op()
			runtime.ReadMemStats(&after)
			best = min(best, after.TotalAlloc-before.TotalAlloc)
			measured = true
		})
		if !measured {
			t.Fatal("minAllocBytes callback did not call measure")
		}
	}
	return best
}

// CandidateTopK with no Want must not preallocate a slice of size
// Cardinality() before checking statement_memory. A 512-chunk contiguous
// Roaring span holds 2,097,152 row IDs in ~32 bytes of bitmap memory, and is
// sparse among the row IDs that the tenant used; without capping initial
// capacity, a heap of card entries allocates 64 MiB before the first Hold
// call fires.
func TestScanBitmapOrderByDoesNotPreallocateFullCardinalityBeforeHold(t *testing.T) {
	tbl, idxA, idxB := bitmapMemoryTestTable(t)
	fullChunk := fullEncodedBitmapChunk(t)
	const numChunks = 512
	valOne := tablekey.BitmapOf(tablekey.Int64(1))
	counter, err := tablekey.RowIdCounterKey(tbl.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	encVal, err := tablekey.EncodeBitmapValue(valOne)
	if err != nil {
		t.Fatal(err)
	}

	allocDelta := minAllocBytes(t, 3, func(measure func(op func())) {
		tx := newBitmapMemTxn()
		// 512 contiguous full chunks = 2,097,152 row IDs in a single Roaring span.
		for cid := range uint64(numChunks) {
			k, err := tablekey.BitmapForwardKey(tbl.ID, idxA, keyspace.NoTenant(), valOne, ids.ChunkID(cid))
			if err != nil {
				t.Fatal(err)
			}
			tx.keys[string(k)] = fullChunk
		}
		tx.keys[string(counter)] = binary.AppendUvarint([]byte{0x08}, numChunks*bitmap.ChunkBits*SparseOrderDenom+1)
		// Populate reverse 0x01 entries for the first 32 row IDs so the heap
		// reaches its Hold cleanly before running out of reverse entries.
		for rid := range uint64(32) {
			rk, err := tablekey.BitmapReverseKey(tbl.ID, idxB, keyspace.NoTenant(), ids.RowID(rid))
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

		var scanErr error
		measure(func() {
			scanErr = scanOrdered(tx, acct, codec.Table{TableRef: catalog.TableRef{Def: tbl}}, orderedScan{
				Where:   EqPred{IndexID: idxA, Value: types.Int64Value(1)},
				OrderBy: []scanplan.OrderCol[catalog.ReadSource]{{IndexID: idxB}},
			}, func(codec.Row, int) (bool, error) { return true, nil })
		})
		wantBitmapMemoryLimit(t, "CandidateTopK over 2M-row span", scanErr)
		if acct.Memory() != int64(pre) {
			t.Fatalf("CandidateTopK leaked %d bytes on SIZE_LIMIT_EXCEEDED", acct.Memory()-int64(pre))
		}
	})

	t.Logf("CandidateTopK 2M-row span abort: min TotalAlloc delta = %d B", allocDelta)
	// An uncapped heap of 2,097,152 entries allocates >= 64 MiB.
	const maxAllowedAlloc = 16 << 20
	if allocDelta > maxAllowedAlloc {
		t.Fatalf("ScanBitmap ORDER BY allocated %d B before statement_memory abort (want <= %d B)", allocDelta, maxAllowedAlloc)
	}
}

// A tie group of 2,097,152 rows holds its 0x00 chunks and the bitmap of its
// rows, and no entry for each row: the scan passes its first row within the
// memory of its chunks and a little more, and allocates no slice of the rows
// of the group.
func TestScanBitmapPageTieGroupDoesNotPreallocateBeforeHold(t *testing.T) {
	tbl, idxA, _ := bitmapMemoryTestTable(t)
	fullChunk := fullEncodedBitmapChunk(t)
	const numChunks = 512
	valOne := tablekey.BitmapOf(tablekey.Int64(1))

	allocDelta := minAllocBytes(t, 3, func(measure func(op func())) {
		tx := newBitmapMemTxn()
		// 512 contiguous full chunks for a = 1 (2,097,152 matching row IDs).
		for cid := range uint64(numChunks) {
			k, err := tablekey.BitmapForwardKey(tbl.ID, idxA, keyspace.NoTenant(), valOne, ids.ChunkID(cid))
			if err != nil {
				t.Fatal(err)
			}
			tx.keys[string(k)] = fullChunk
		}

		acct := newBitmapAcct(t)
		// Leave headroom for the 512 tiny chunk payloads (~3.5 KiB) and the
		// bitmap of the group.
		chunkBudget := numChunks*len(fullChunk) + 1024
		pre := account.MemoryMax - chunkBudget
		if err := acct.Hold(pre); err != nil {
			t.Fatal(err)
		}

		var scanErr error
		measure(func() {
			_, scanErr = ScanBitmapPage(source.TransactionalScan(tx, tx), acct, codec.Table{TableRef: catalog.TableRef{Def: tbl}}, BitmapPageOptions{
				Need:           codec.Every(),
				OrderIndexID:   idxA,
				Desc:           false,
				NullsFirst:     false,
				PKDesc:         false,
				Reverse:        false,
				Boundary:       nil,
				OrderLower:     nil,
				OrderUpper:     nil,
				NullOrder:      NullOrderAll,
				Where:          nil,
				LazyLinks:      nil,
				OrderSource:    nil,
				RowSource:      nil,
				ScanLimit:      UnlimitedPageScan(),
				Want:           opt.None[uint64](),
				Residual:       false,
				Columnar:       nil,
				ThenBy:         nil,
				ExtraNullWhere: nil,
				Columns:        []int{1}, // covering (a only) -> byRowID=true
			}, func(codec.Row, int) (PageAction, error) { return PageStop, nil })
		})
		if scanErr != nil {
			t.Fatalf("ScanBitmapPage 2M-row tie group: %v", scanErr)
		}
		if acct.Memory() != int64(pre) {
			t.Fatalf("ScanBitmapPage leaked %d bytes", acct.Memory()-int64(pre))
		}
	})

	t.Logf("ScanBitmapPage 2M-row tie group first row: min TotalAlloc delta = %d B", allocDelta)
	// A slice of the 2M row IDs (16+ MiB), or an entry for each (128 MiB),
	// allocates far more.
	const maxAllowedAlloc = 16 << 20
	if allocDelta > maxAllowedAlloc {
		t.Fatalf("ScanBitmapPage tie group allocated %d B before statement_memory abort (want <= %d B)", allocDelta, maxAllowedAlloc)
	}
}

// quietTxn reads the keys of a bitmapMemTxn without recording the reads,
// and walks the keys in an order that it sorts once, so that a read keeps no
// heap of its own while an operator holds what it holds.
type quietTxn struct {
	*bitmapMemTxn
	sorted []string
}

func (*quietTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (*quietTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func newQuietTxn(m *bitmapMemTxn) *quietTxn {
	return &quietTxn{bitmapMemTxn: m, sorted: slices.Sorted(maps.Keys(m.keys))}
}

func (q *quietTxn) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) { return q.Lookup(key) }

func (q *quietTxn) Lookup(key []byte) ([]byte, bool, error) {
	v, ok := q.keys[string(key)]
	return bytes.Clone(v), ok, nil
}

func (q *quietTxn) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return q.LookupRange(lower, upper, fn)
}

func (q *quietTxn) ScanReverse(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return q.LookupRangeReverse(lower, upper, fn)
}

func (q *quietTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	for _, k := range q.sorted {
		if k < string(lower) || (upper != nil && k >= string(upper)) {
			continue
		}
		if err := fn([]byte(k), bytes.Clone(q.keys[k])); err != nil {
			return err
		}
	}
	return nil
}

func (q *quietTxn) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	for i := len(q.sorted) - 1; i >= 0; i-- {
		k := q.sorted[i]
		if k < string(lower) || (upper != nil && k >= string(upper)) {
			continue
		}
		if err := fn([]byte(k), bytes.Clone(q.keys[k])); err != nil {
			return err
		}
	}
	return nil
}

func (q *quietTxn) RecordReadRange(catalog.ReadSource, []byte, []byte) error { return nil }
func (q *quietTxn) RecordReadKey(catalog.ReadSource, []byte) error           { return nil }

// liveHeap returns the live heap of the process after a full collection.
// Callers must remain non-parallel because runtime.ReadMemStats is process-global.
func liveHeap() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// heldAmplification returns the growth of the live heap while n calls of an
// operator hold what they hold at once, divided by the memory that the n
// calls account. Each call accounts its memory in its own statement. One
// call accounts only a few KB, and the runtime and the test framework
// allocate KBs of their own, so one call alone would measure them. hold
// starts call i, and calls next while the call holds its memory; next
// starts the next call, or, after the last, measures. hold returns the
// memory that call i accounted at that time.
func heldAmplification(t *testing.T, n int, hold func(i int, next func()) int64) float64 {
	t.Helper()
	accounted := make([]int64, n)
	var before, peak uint64
	var step func(i int)
	step = func(i int) {
		if i == n {
			peak = liveHeap()
			return
		}
		accounted[i] = hold(i, func() { step(i + 1) })
	}
	before = liveHeap()
	step(0)
	var total int64
	for i, a := range accounted {
		if a <= 0 {
			t.Fatalf("call %d accounted %d B", i, a)
		}
		total += a
	}
	var delta uint64
	if peak > before {
		delta = peak - before
	}
	amp := float64(delta) / float64(total)
	t.Logf("%d calls: accounted=%d B liveHeapDelta=%d B amplification=%.2fx", n, total, delta, amp)
	return amp
}

// The memory that EvalBitmap, ScanBitmap ORDER BY, and ScanBitmapPage hold
// is accounted: the live heap that several calls hold at once grows by at
// most a few times the memory that they account. Each operator also leaves
// no accounted bytes after it ends.
func TestBitmapOperatorsHeapAmplificationAndZeroLeak(t *testing.T) {
	tbl, idxA, idxB := bitmapMemoryTestTable(t)
	m := newBitmapMemTxn()
	at := codec.Table{TableRef: catalog.TableRef{Def: tbl}}

	// Insert 3,000 rows with interleaved values so bitmaps stay non-trivial
	// (array/bitset containers) and form a large tie group on a = 0.
	const nRows = 3000
	var changes []rowwrite.Change
	for i := range nRows {
		r, err := codec.Encode(at, []types.Value{
			types.Int64Value(int64(i + 1)),
			types.Int64Value(int64(i % 2)),
			types.Int64Value(int64(nRows - i)),
		})
		if err != nil {
			t.Fatal(err)
		}
		changes = append(changes, rowwrite.Change{New: &r, N: i})
	}
	if err := rowwrite.Apply(m, newBitmapAcct(t), &at, "seed", changes...); err != nil {
		t.Fatal(err)
	}
	tx := newQuietTxn(m)

	// 1. EvalBitmap: the result holds its bitmap until Release. One result
	// accounts about 3 KB, so 256 results hold about 780 KB at once.
	t.Run("EvalBitmap", func(t *testing.T) {
		const calls = 256
		accts := make([]*account.Statement, calls)
		results := make([]*BitmapEvalResult, calls)
		for i := range accts {
			accts[i] = newBitmapAcct(t)
		}
		amp := heldAmplification(t, calls, func(i int, next func()) int64 {
			res, err := EvalBitmap(source.TransactionalScan(tx, tx), accts[i], at, AndPred{
				Children: []BitmapPredicate{
					EqPred{IndexID: idxA, Value: types.Int64Value(0)},
					RangePred{IndexID: idxB, Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(1), Inclusive: true}}},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			results[i] = res
			next()
			return accts[i].Memory()
		})
		for i, res := range results {
			res.Release()
			if accts[i].Memory() != 0 {
				t.Fatalf("EvalBitmap leaked %d bytes after Release", accts[i].Memory())
			}
			if res.Rows != nil {
				t.Fatalf("EvalBitmap kept its rows after Release")
			}
		}
		if amp > 4 {
			t.Errorf("EvalBitmap amplification %.2fx exceeds bound 4x", amp)
		}
	})

	// 2. ScanBitmap ORDER BY: each scan holds its candidates while it calls
	// back with its first row, and the next scan starts there. It verifies
	// zero leak on normal completion and mid-stream callback error.
	t.Run("ScanBitmap/OrderBy", func(t *testing.T) {
		const calls = 8
		amp := heldAmplification(t, calls, func(i int, next func()) int64 {
			acct := newBitmapAcct(t)
			var held int64
			count := 0
			err := scanOrdered(tx, acct, at, orderedScan{
				Where:   EqPred{IndexID: idxA, Value: types.Int64Value(0)},
				OrderBy: []scanplan.OrderCol[catalog.ReadSource]{{IndexID: idxB}},
			}, func(codec.Row, int) (bool, error) {
				if count == 0 {
					held = acct.Memory()
					next()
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
			return held
		})
		if amp > 6 {
			t.Errorf("ScanBitmap ORDER BY amplification %.2fx exceeds bound 6x", amp)
		}

		// Mid-stream error must leave zero leaked bytes.
		boom := errors.New("stop scan")
		acct := newBitmapAcct(t)
		err := scanOrdered(tx, acct, at, orderedScan{
			Where:   EqPred{IndexID: idxA, Value: types.Int64Value(0)},
			OrderBy: []scanplan.OrderCol[catalog.ReadSource]{{IndexID: idxB}},
		}, func(codec.Row, int) (bool, error) { return false, boom })
		if !errors.Is(err, boom) || acct.Memory() != 0 {
			t.Fatalf("ScanBitmap mid-stream error: err=%v memory=%d, want %v and 0", err, acct.Memory(), boom)
		}
	})

	// 3. ScanBitmapPage tie group (non-covering PK tie-break): each page
	// holds its ties while it calls back with its first row, and the next
	// page starts there. It verifies zero leak on PageStop.
	t.Run("ScanBitmapPage/TieGroup", func(t *testing.T) {
		const calls = 8
		amp := heldAmplification(t, calls, func(i int, next func()) int64 {
			acct := newBitmapAcct(t)
			var held int64
			count := 0
			_, err := ScanBitmapPage(source.TransactionalScan(tx, tx), acct, at, BitmapPageOptions{
				Need:           codec.Every(),
				OrderIndexID:   idxA,
				Desc:           false,
				NullsFirst:     false,
				PKDesc:         false,
				Reverse:        false,
				Boundary:       nil,
				OrderLower:     nil,
				OrderUpper:     nil,
				NullOrder:      NullOrderAll,
				Where:          nil,
				LazyLinks:      nil,
				OrderSource:    nil,
				RowSource:      nil,
				ScanLimit:      UnlimitedPageScan(),
				Want:           opt.None[uint64](),
				Residual:       false,
				Columnar:       nil,
				ThenBy:         nil,
				ExtraNullWhere: nil,
				Columns:        nil,
			}, func(codec.Row, int) (PageAction, error) {
				if count == 0 {
					held = acct.Memory()
					next()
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
			return held
		})
		if amp > 6 {
			t.Errorf("ScanBitmapPage tie group amplification %.2fx exceeds bound 6x", amp)
		}
	})
}

func (*quietTxn) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}

func (q *quietTxn) Cursor() (txn.ReadCursor, error) { return rangeCursor{q}, nil }
