//go:build osmiatest

package adjudicator

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestTheSmallThresholdsShrinkTheBoundedCachesOfTheAdjudicator(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })

	a := Start(Config{Journal: newJournal(0), Clock: fixedClock{}})
	if a.bitmaps.maxBytes != smallBitmapCacheBytes {
		t.Fatalf("bitmaps.maxBytes = %d, want %d", a.bitmaps.maxBytes, smallBitmapCacheBytes)
	}
	if a.seqs.max != smallSeqCounters {
		t.Fatalf("seqs.max = %d, want %d", a.seqs.max, smallSeqCounters)
	}
	if a.counters.max != smallHeldCounters {
		t.Fatalf("counters.max = %d, want %d", a.counters.max, smallHeldCounters)
	}
	if a.counters.flush != smallFlushCounters {
		t.Fatalf("counters.flush = %d, want %d", a.counters.flush, smallFlushCounters)
	}
	if a.history.max != maxHistoryBytes {
		t.Fatalf("history.max = %d, want %d", a.history.max, maxHistoryBytes)
	}
	if a.counters.deleteBudget != maxDeleteBytes {
		t.Fatalf("counters.deleteBudget = %d, want %d", a.counters.deleteBudget, maxDeleteBytes)
	}

	testport.SetSmallThresholds(false)
	b := Start(Config{Journal: newJournal(0), Clock: fixedClock{}})
	if b.bitmaps.maxBytes != maxBitmapCacheBytes {
		t.Fatalf("bitmaps.maxBytes = %d, want %d", b.bitmaps.maxBytes, maxBitmapCacheBytes)
	}
	if b.seqs.max != maxSeqCounters {
		t.Fatalf("seqs.max = %d, want %d", b.seqs.max, maxSeqCounters)
	}
	if b.counters.max != maxHeldCounters {
		t.Fatalf("counters.max = %d, want %d", b.counters.max, maxHeldCounters)
	}
	if b.counters.flush != flushCounters {
		t.Fatalf("counters.flush = %d, want %d", b.counters.flush, flushCounters)
	}
}

func TestSmallThresholdsEvictAndReloadBitmapsSeqsAndCounters(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })

	j := newJournal(0)
	store := map[string][]byte{}
	var applied logentry.LSN
	applyJournal := func() {
		for {
			next := applied + 1
			j.mu.Lock()
			raw, ok := j.entries[next]
			j.mu.Unlock()
			if !ok {
				return
			}
			applied = next
			e, err := logentry.DecodeEntry(applied, raw)
			if err != nil {
				t.Fatalf("DecodeEntry(%d): %v", applied, err)
			}
			for _, m := range e.Mutations {
				switch m := m.(type) {
				case logentry.TablePut:
					store[string(m.Key)] = append([]byte(nil), m.Value...)
				case logentry.TableDelete:
					delete(store, string(m.Key))
				}
			}
		}
	}

	var chunkReads int
	readChunk := func(_ context.Context, key []byte, from logentry.LSN) ([]byte, logentry.LSN, error) {
		applyJournal()
		if applied < from {
			return nil, applied, fmt.Errorf("applied %d < floor %d", applied, from)
		}
		chunkReads++
		return append([]byte(nil), store[string(key)]...), applied, nil
	}

	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: readChunk})

	// 1. Bitmap cache eviction & reload across 40 distinct chunk keys (> 4 KiB).
	const bmKeys = 40
	keysList := make([][]byte, bmKeys)
	for i := range bmKeys {
		keysList[i] = fmt.Appendf(nil, "\x02bm-key-%04d", i)
		ans := commit(t, a, commitrequest.Request{
			Snapshot:    applied,
			BitmapEdits: []commitrequest.BitmapEdit{{Key: keysList[i], Set: []uint16{uint16(i + 1)}}},
		})
		if ans.Kind != commitrequest.Committed {
			t.Fatalf("bitmap initial commit %d = %+v", i, ans)
		}
		applyJournal()
	}
	if a.bitmaps.bytes > smallBitmapCacheBytes {
		t.Fatalf("bitmaps.bytes = %d, exceeds smallBitmapCacheBytes %d", a.bitmaps.bytes, smallBitmapCacheBytes)
	}
	readsBefore := chunkReads
	for i := range 5 {
		ans := commit(t, a, commitrequest.Request{
			Snapshot:    applied,
			BitmapEdits: []commitrequest.BitmapEdit{{Key: keysList[i], Set: []uint16{uint16(100 + i)}}},
		})
		if ans.Kind != commitrequest.Committed {
			t.Fatalf("bitmap reload commit %d = %+v", i, ans)
		}
		applyJournal()
		ch, err := bitmap.DecodeChunk(store[string(keysList[i])])
		if err != nil {
			t.Fatalf("DecodeChunk(%d): %v", i, err)
		}
		if !ch.Contains(uint16(i+1)) || !ch.Contains(uint16(100+i)) {
			t.Fatalf("bitmap key %d lost prior bit after reload", i)
		}
	}
	if chunkReads == readsBefore {
		t.Fatal("bitmap cache did not evict and reload evicted keys via ReadChunk")
	}

	// 2. Columnar seq cache eviction & reload across 2 Append-Only tables.
	seqKey1, err := keyspace.ColumnarSeqKey(101, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	seqKey2, err := keyspace.ColumnarSeqKey(102, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	appendSeq := func(tableID uint64, sk []byte) uint64 {
		ans := commit(t, a, commitrequest.Request{
			Snapshot: applied,
			ColumnarAppends: []commitrequest.ColumnarAppend{{
				ColumnarAppend: logentry.ColumnarAppend{
					TableID:           tableID,
					PartitionDay:      0,
					TimeIndexColumnID: 1,
					Columns:           []logentry.ColumnarColumnSpec{{ColumnID: 1, Kind: 1}},
					Timestamps:        []int64{1},
					Rows:              [][]byte{{1}},
				},
				SeqKey: sk,
			}},
		})
		if ans.Kind != commitrequest.Committed {
			t.Fatalf("columnar append commit = %+v", ans)
		}
		applyJournal()
		v, derr := decodeSeqCounter(store[string(sk)])
		if derr != nil {
			t.Fatalf("decodeSeqCounter: %v", derr)
		}
		return v
	}
	if v := appendSeq(101, seqKey1); v != 1 {
		t.Fatalf("table 101 seq 1 = %d, want 1", v)
	}
	if v := appendSeq(102, seqKey2); v != 1 {
		t.Fatalf("table 102 seq 1 = %d, want 1", v)
	}
	seqReadsBefore := chunkReads
	if v := appendSeq(101, seqKey1); v != 2 {
		t.Fatalf("table 101 seq 2 after eviction = %d, want 2", v)
	}
	if chunkReads == seqReadsBefore {
		t.Fatal("columnar seq cache did not evict and reload table 101 via ReadChunk")
	}

	// 3. Counter cache flush, eviction, and ReadCounter reload across > smallHeldCounters counters.
	var counterReads int
	readCounter := func(k []byte) commitrequest.ReadCounter {
		return func(from logentry.LSN) (uint64, logentry.LSN, error) {
			applyJournal()
			if applied < from {
				return 0, applied, fmt.Errorf("applied %d < floor %d", applied, from)
			}
			counterReads++
			raw := store[string(k)]
			if len(raw) == 0 {
				return 0, applied, nil
			}
			n, _ := binary.Uvarint(raw)
			return n, applied, nil
		}
	}
	entriesBefore := len(j.entries)
	ctrKeys := make([][]byte, smallHeldCounters+3)
	for i := range ctrKeys {
		k, err := keyspace.AutoIncrementKey(uint64(200+i), 1, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		ctrKeys[i] = k
		n, err := a.TakeNumber(t.Context(), commitrequest.Mark{Key: k, Value: commitrequest.Counter}, 1000, applied, readCounter(k))
		if err != nil || n != 1 {
			t.Fatalf("TakeNumber(%d) = %d, %v, want 1", i, n, err)
		}
	}
	if len(j.entries) == entriesBefore {
		t.Fatal("counters cache did not flush dirty counters when reaching smallHeldCounters")
	}
	// Reload every counter to verify monotonicity across eviction and flush.
	readsBeforeReload := counterReads
	for i, k := range ctrKeys {
		n, err := a.TakeNumber(t.Context(), commitrequest.Mark{Key: k, Value: commitrequest.Counter}, 1000, applied, readCounter(k))
		if err != nil || n != 2 {
			t.Fatalf("TakeNumber(%d) second = %d, %v, want 2", i, n, err)
		}
	}
	if counterReads == readsBeforeReload {
		t.Fatal("counters cache did not evict and reload counters via ReadCounter")
	}
}
