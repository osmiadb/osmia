//go:build osmiatest

package adjudicator

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/commithistory"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestTheSmallThresholdsShrinkTheBoundedCachesOfTheAdjudicator(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })

	a := Start(Config{Journal: newJournal(0), Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	if a.bitmaps.maxBytes != smallBitmapCacheBytes {
		t.Fatalf("bitmaps.maxBytes = %d, want %d", a.bitmaps.maxBytes, smallBitmapCacheBytes)
	}
	if a.counters.max != smallHeldCounters {
		t.Fatalf("counters.max = %d, want %d", a.counters.max, smallHeldCounters)
	}
	if a.counters.flush != smallFlushCounters {
		t.Fatalf("counters.flush = %d, want %d", a.counters.flush, smallFlushCounters)
	}
	if a.hist.MaxBytes() != commithistory.MaxHistoryBytes {
		t.Fatalf("history.max = %d, want %d", a.hist.MaxBytes(), commithistory.MaxHistoryBytes)
	}
	if a.counters.deleteBudget != maxDeleteBytes {
		t.Fatalf("counters.deleteBudget = %d, want %d", a.counters.deleteBudget, maxDeleteBytes)
	}

	testport.SetSmallThresholds(false)
	b := Start(Config{Journal: newJournal(0), Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	if b.bitmaps.maxBytes != maxBitmapCacheBytes {
		t.Fatalf("bitmaps.maxBytes = %d, want %d", b.bitmaps.maxBytes, maxBitmapCacheBytes)
	}
	if b.counters.max != maxHeldCounters {
		t.Fatalf("counters.max = %d, want %d", b.counters.max, maxHeldCounters)
	}
	if b.counters.flush != flushCounters {
		t.Fatalf("counters.flush = %d, want %d", b.counters.flush, flushCounters)
	}
}

func TestSmallThresholdsEvictAndReloadBitmapsAndCounters(t *testing.T) {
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
	readChunk := func(_ context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
		applyJournal()
		if applied < from {
			return opt.None[[]byte](), applied, fmt.Errorf("applied %d < floor %d", applied, from)
		}
		chunkReads++
		return valueAt(store, key), applied, nil
	}

	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: readChunk, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})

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

	// 2. Counter cache flush, eviction, and ReadCounter reload across > smallHeldCounters counters.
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
		k, err := tablekey.AutoIncrementKey(ids.ObjectID(uint64(200+i)), 1, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		ctrKeys[i] = k
		n, err := a.TakeNumber(t.Context(), commitrequest.Mark{Key: k, Value: commitrequest.Counter}, 1000, 0, applied, readCounter(k))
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
		n, err := a.TakeNumber(t.Context(), commitrequest.Mark{Key: k, Value: commitrequest.Counter}, 1000, 0, applied, readCounter(k))
		if err != nil || n != 2 {
			t.Fatalf("TakeNumber(%d) second = %d, %v, want 2", i, n, err)
		}
	}
	if counterReads == readsBeforeReload {
		t.Fatal("counters cache did not evict and reload counters via ReadCounter")
	}
}
