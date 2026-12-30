package adjudicator

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// chunkStore simulates the KV Store state applied from journal entries for
// ReadChunk calls in Adjudicator bitmap tests.
type chunkStore struct {
	mu      sync.Mutex
	j       *journal
	applied logentry.LSN
	chunks  map[string][]byte
	// keys holds the keys of chunks in order, for the reads of a range. Each
	// write of chunks goes through put or del, which keep it.
	keys     []string
	reads    []chunkRead
	readHook func(key string, from logentry.LSN)
	readErr  error
	// streams holds the events of each stream that the entries appended,
	// and the positions that they deleted, as the Stream layer does.
	streams map[logentry.StreamID]*testStream
	// rangeLimits holds the limit of each read of a range, scans each read
	// of a range of a read of the state, views the number of the reads
	// of the state that readState opened, and stateEntries the state reads
	// performed (1 per Get, and 1 plus the returned entries per Scan).
	rangeLimits  []int
	scans        []chunkScan
	views        int
	stateEntries int
}

// chunkScan is a read of the range from lower up to upper, of at most limit
// keys.
type chunkScan struct {
	lower, upper string
	limit        int
}

// testStream is a stream of the Stream layer in memory.
type testStream struct {
	events  [][]byte
	deleted map[uint64]bool
}

type chunkRead struct {
	key  string
	from logentry.LSN
}

func newChunkStore(j *journal) *chunkStore {
	return &chunkStore{j: j, chunks: map[string][]byte{}, streams: map[logentry.StreamID]*testStream{}}
}

// put writes the value of key, and del deletes key.
func (cs *chunkStore) put(key string, value []byte) {
	if _, in := cs.chunks[key]; !in {
		i, _ := slices.BinarySearch(cs.keys, key)
		cs.keys = slices.Insert(cs.keys, i, key)
	}
	cs.chunks[key] = value
}

func (cs *chunkStore) del(key string) {
	if _, in := cs.chunks[key]; !in {
		return
	}
	i, _ := slices.BinarySearch(cs.keys, key)
	cs.keys = slices.Delete(cs.keys, i, i+1)
	delete(cs.chunks, key)
}

// applyLocked advances cs up to the latest entry in cs.j.
func (cs *chunkStore) applyLocked() {
	cs.j.mu.Lock()
	defer cs.j.mu.Unlock()
	for cs.applied < cs.j.last {
		cs.applied++
		data := cs.j.entries[cs.applied]
		entry, err := logentry.DecodeEntry(cs.applied, data)
		if err != nil {
			panic(err)
		}
		for _, m := range entry.Mutations {
			switch m := m.(type) {
			case logentry.TablePut:
				// A key with an empty value is a key: the KV Store reads it
				// back with a value that is not nil.
				cs.put(string(m.Key), append([]byte{}, m.Value...))
			case logentry.TableDelete:
				cs.del(string(m.Key))
			case logentry.TableDeleteRange:
				lo, _ := slices.BinarySearch(cs.keys, string(m.Lower))
				hi := len(cs.keys)
				if m.Upper != nil {
					hi, _ = slices.BinarySearch(cs.keys, string(m.Upper))
				}
				for _, k := range cs.keys[lo:hi] {
					delete(cs.chunks, k)
				}
				cs.keys = slices.Delete(cs.keys, lo, hi)
			case logentry.StreamAppend:
				st := cs.streams[m.Stream]
				if st == nil {
					st = &testStream{deleted: map[uint64]bool{}}
					cs.streams[m.Stream] = st
				}
				if uint64(m.Position) != uint64(len(st.events)) {
					panic(fmt.Sprintf("the entry at LSN %d appends to stream %d at position %d, and the stream has %d events", cs.applied, m.Stream, m.Position, len(st.events)))
				}
				st.events = append(st.events, m.Events...)
				cs.put(string(streamkey.StreamEndKey(m.Stream)), binary.BigEndian.AppendUint64(nil, uint64(len(st.events))))
			case logentry.StreamDelete:
				st := cs.streams[m.Stream]
				for _, r := range m.Ranges {
					for p := r.Start; p < r.End; p++ {
						if st == nil || uint64(p) >= uint64(len(st.events)) || st.deleted[uint64(p)] {
							panic(fmt.Sprintf("the entry at LSN %d deletes the position %d of stream %d, which has no such event", cs.applied, p, m.Stream))
						}
						st.deleted[uint64(p)] = true
					}
				}
			}
		}
	}
}

func (cs *chunkStore) read(_ context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
	cs.mu.Lock()
	hook := cs.readHook
	cs.mu.Unlock()
	if hook != nil {
		hook(string(key), from)
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.reads = append(cs.reads, chunkRead{key: string(key), from: from})
	if cs.readErr != nil {
		return opt.None[[]byte](), 0, cs.readErr
	}
	cs.applyLocked()
	return valueAt(cs.chunks, key), max(cs.applied, from), nil
}

func (cs *chunkStore) currentChunk(t *testing.T, key []byte) bitmap.Chunk {
	t.Helper()
	cs.mu.Lock()
	cs.applyLocked()
	raw := bytes.Clone(cs.chunks[string(key)])
	cs.mu.Unlock()
	ch, err := bitmap.DecodeChunk(raw)
	if err != nil {
		t.Fatalf("DecodeChunk(%x): %v", key, err)
	}
	return ch
}

func (cs *chunkStore) readCount() int {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return len(cs.reads)
}

func fwdKey(t *testing.T, tableID, indexID uint64, tenant keyspace.Tenant, val int64, chunkID uint64) []byte {
	t.Helper()
	k, err := tablekey.BitmapForwardKey(ids.ObjectID(tableID), ids.IndexID(indexID), tenant, tablekey.BitmapOf(tablekey.Int64(val)), ids.ChunkID(chunkID))
	if err != nil {
		t.Fatalf("BitmapForwardKey: %v", err)
	}
	return k
}

// Concurrent transactions setting and clearing disjoint bits in the same
// 4,096-bit chunk commit without false write-write conflicts and without
// losing any updates, including when multiple callers preload the uncached
// chunk concurrently before acquiring serial.
func TestConcurrentBitmapEditsMergeWithoutLostUpdatesOrFalseConflicts(t *testing.T) {
	j := newJournal(0)
	cs := newChunkStore(j)
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})

	k := fwdKey(t, 1, 1, keyspace.ForTenant(testTenantType, "t1"), 42, 0)

	// Seed pre-existing bits 0..7 in the store (uncached in Adjudicator).
	var seed bitmap.Chunk
	for i := range uint16(8) {
		seed.Set(i)
	}
	cs.put(string(k), seed.Encode())

	const workers = 16
	const bitsPerWorker = 32
	// Even workers set bits; worker 0 also clears seeded bits 0..3.
	// All workers use Snapshot=0 (concurrent on the same initial snapshot)
	// and do NOT add k to Reads.
	calls := testworkers.Start(workers, func(id int) error {
		for step := range bitsPerWorker {
			bit := uint16(16 + id*bitsPerWorker + step)
			var clearBits []uint16
			if id == 0 && step < 4 {
				clearBits = []uint16{uint16(step)}
			}
			ans, err := a.Commit(t.Context(), Request{
				Snapshot: 0,
				BitmapEdits: []commitrequest.BitmapEdit{{
					Key:   k,
					Set:   []uint16{bit},
					Clear: clearBits,
				}},
			})
			if err != nil {
				return fmt.Errorf("worker %d step %d error: %w", id, step, err)
			}
			if ans.Kind != Committed {
				return fmt.Errorf("worker %d step %d got %+v, want Committed", id, step, ans)
			}
		}
		return nil
	})
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}

	got := cs.currentChunk(t, k)
	wantCard := 4 + workers*bitsPerWorker
	if got.Cardinality() != wantCard {
		t.Fatalf("final chunk cardinality = %d, want %d", got.Cardinality(), wantCard)
	}
	for i := range uint16(4) {
		if got.Contains(i) {
			t.Errorf("cleared bit %d still present", i)
		}
	}
	for i := uint16(4); i < 8; i++ {
		if !got.Contains(i) {
			t.Errorf("preserved seed bit %d missing", i)
		}
	}
	for id := range workers {
		for step := range bitsPerWorker {
			bit := uint16(16 + id*bitsPerWorker + step)
			if !got.Contains(bit) {
				t.Errorf("concurrently set bit %d missing (lost update)", bit)
			}
		}
	}
}

// Force the exact interleaving where two goroutines both preload an uncached
// chunk at LSN 0 before either enters serial, verifying neither overwrites
// the other's committed update.
func TestConcurrentPreloadRaceDoesNotLoseUpdate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newJournal(0)
		cs := newChunkStore(j)
		bothPreloading := make(chan struct{}, 2)
		releasePreload := make(chan struct{})
		cs.readHook = func(_ string, _ logentry.LSN) {
			bothPreloading <- struct{}{}
			<-releasePreload
		}
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		k := fwdKey(t, 1, 1, keyspace.NoTenant(), 7, 0)

		results := make(chan Answer, 2)
		for _, bit := range []uint16{10, 20} {
			go func(b uint16) {
				ans, err := a.Commit(t.Context(), Request{
					Snapshot:    0,
					BitmapEdits: []commitrequest.BitmapEdit{{Key: k, Set: []uint16{b}}},
				})
				if err != nil {
					t.Errorf("Commit(%d): %v", b, err)
				}
				results <- ans
			}(bit)
		}
		<-bothPreloading
		<-bothPreloading
		close(releasePreload)

		for range 2 {
			if ans := <-results; ans.Kind != Committed {
				t.Fatalf("got %+v, want Committed", ans)
			}
		}
		got := cs.currentChunk(t, k)
		if !got.Contains(10) || !got.Contains(20) || got.Cardinality() != 2 {
			t.Fatalf("merged chunk card=%d contains10=%v contains20=%v", got.Cardinality(), got.Contains(10), got.Contains(20))
		}
	})
}

// Clearing the last bit in a chunk emits TableDelete (and leaves no key in KV),
// and setting a bit again emits a canonical TablePut.
func TestBitmapEditEmitsTableDeleteWhenEmptyAndRecordsConflictPoint(t *testing.T) {
	j := newJournal(0)
	cs := newChunkStore(j)
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})

	k := fwdKey(t, 5, 2, keyspace.ForTenant(testTenantType, "t1"), 100, 0)
	fwdSpan, err := tablekey.BitmapForwardValueSpan(5, 2, keyspace.ForTenant(testTenantType, "t1"), tablekey.BitmapOf(tablekey.Int64(100)))
	if err != nil {
		t.Fatal(err)
	}

	// Set bit 3 at LSN 1.
	ans1 := commit(t, a, Request{
		Snapshot:    0,
		BitmapEdits: []commitrequest.BitmapEdit{{Key: k, Set: []uint16{3}}},
	})
	if ans1.Kind != Committed || ans1.LSN != 1 {
		t.Fatalf("ans1 = %+v", ans1)
	}
	entry1 := j.entry(t, ans1.LSN)
	if len(entry1.Mutations) != 1 {
		t.Fatalf("entry1 mutations = %d, want 1", len(entry1.Mutations))
	}
	if _, ok := entry1.Mutations[0].(logentry.TablePut); !ok {
		t.Fatalf("entry1 mutation = %T, want TablePut", entry1.Mutations[0])
	}

	// A concurrent reader that scanned the 0x00 forward value span at Snapshot 0
	// detects Point(k) in history and aborts with Conflict.
	readerAns := commit(t, a, Request{
		Snapshot: 0,
		Reads:    []Range{{Lower: fwdSpan.Start, Upper: fwdSpan.End}},
	})
	if readerAns.Kind != Aborted || readerAns.Reason != Conflict || readerAns.Read != 0 {
		t.Fatalf("concurrent 0x00 range reader got %+v, want Aborted/Conflict on read 0", readerAns)
	}

	// Clear bit 3 at LSN 2 -> emits TableDelete.
	ans2 := commit(t, a, Request{
		Snapshot:    1,
		BitmapEdits: []commitrequest.BitmapEdit{{Key: k, Clear: []uint16{3}}},
	})
	if ans2.Kind != Committed || ans2.LSN != 2 {
		t.Fatalf("ans2 = %+v", ans2)
	}
	entry2 := j.entry(t, ans2.LSN)
	if len(entry2.Mutations) != 1 {
		t.Fatalf("entry2 mutations = %d, want 1", len(entry2.Mutations))
	}
	del, ok := entry2.Mutations[0].(logentry.TableDelete)
	if !ok || !bytes.Equal(del.Key, k) {
		t.Fatalf("entry2 mutation = %#v, want TableDelete(%x)", entry2.Mutations[0], k)
	}
	if got := cs.currentChunk(t, k); !got.IsEmpty() {
		t.Fatalf("chunk after clearing last bit has cardinality %d, want 0", got.Cardinality())
	}

	// Re-inserting bit 9 hits the cached empty entry (no extra ReadChunk) and emits TablePut.
	readsBefore := cs.readCount()
	ans3 := commit(t, a, Request{
		Snapshot:    2,
		BitmapEdits: []commitrequest.BitmapEdit{{Key: k, Set: []uint16{9}}},
	})
	if ans3.Kind != Committed {
		t.Fatalf("ans3 = %+v", ans3)
	}
	if cs.readCount() != readsBefore {
		t.Fatalf("expected cache hit on empty chunk, got %d new reads", cs.readCount()-readsBefore)
	}
	if got := cs.currentChunk(t, k); !got.Contains(9) || got.Cardinality() != 1 {
		t.Fatalf("chunk after re-insert = card %d", got.Cardinality())
	}
}

// TableDeleteRange (TRUNCATE TABLE, DROP TABLE, PURGE TENANT) invalidates
// covered cached chunks both across batches and within the same batch, while
// leaving uncovered chunks cached.
func TestBitmapCacheInvalidationOnTableDeleteRange(t *testing.T) {
	j := newJournal(0)
	cs := newChunkStore(j)
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})

	t1 := keyspace.ForTenant(testTenantType, "t1")
	t2 := keyspace.ForTenant(testTenantType, "t2")
	kT1 := fwdKey(t, 10, 1, t1, 5, 0)
	kT2 := fwdKey(t, 10, 1, t2, 5, 0)

	// Populate both tenants' chunks in cache.
	commit(t, a, Request{
		Snapshot: 0,
		BitmapEdits: []commitrequest.BitmapEdit{
			{Key: kT1, Set: []uint16{1, 2}},
			{Key: kT2, Set: []uint16{3, 4}},
		},
	})

	// 1) Separate batch PURGE TENANT / TRUNCATE FOR TENANT t1.
	t1Span, err := tablekey.IndexEntrySpan(10, 1, t1.Scope())
	if err != nil {
		t.Fatal(err)
	}
	delAns := commit(t, a, Request{
		Snapshot:  1,
		Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: t1Span.Start, Upper: t1Span.End}},
		Writes:    []Range{{Lower: t1Span.Start, Upper: t1Span.End}},
	})
	if delAns.Kind != Committed {
		t.Fatalf("delete batch = %+v", delAns)
	}

	// kT1 must have been invalidated (reloaded from ReadChunk at >= delAns.LSN)
	// and must no longer contain old bits 1, 2.
	readsBefore := cs.readCount()
	commit(t, a, Request{
		Snapshot:    delAns.LSN,
		BitmapEdits: []commitrequest.BitmapEdit{{Key: kT1, Set: []uint16{99}}},
	})
	if cs.readCount() != readsBefore+1 {
		t.Fatalf("expected 1 ReadChunk after TableDeleteRange invalidation, got %d", cs.readCount()-readsBefore)
	}
	cs.mu.Lock()
	lastRead := cs.reads[len(cs.reads)-1]
	cs.mu.Unlock()
	if lastRead.from < delAns.LSN {
		t.Fatalf("ReadChunk asked from LSN %d, want >= %d", lastRead.from, delAns.LSN)
	}
	gotT1 := cs.currentChunk(t, kT1)
	if !gotT1.Contains(99) || gotT1.Contains(1) || gotT1.Contains(2) || gotT1.Cardinality() != 1 {
		t.Fatalf("kT1 after separate delete+insert = card %d (c1=%v c2=%v c99=%v)", gotT1.Cardinality(), gotT1.Contains(1), gotT1.Contains(2), gotT1.Contains(99))
	}

	// kT2 was NOT in t1Span and stays cached with its old bits 3, 4 intact.
	readsBefore = cs.readCount()
	commit(t, a, Request{
		Snapshot:    delAns.LSN,
		BitmapEdits: []commitrequest.BitmapEdit{{Key: kT2, Set: []uint16{5}}},
	})
	if cs.readCount() != readsBefore {
		t.Fatalf("uncovered kT2 was unexpectedly evicted (%d reads)", cs.readCount()-readsBefore)
	}
	gotT2 := cs.currentChunk(t, kT2)
	if !gotT2.Contains(3) || !gotT2.Contains(4) || !gotT2.Contains(5) || gotT2.Cardinality() != 3 {
		t.Fatalf("kT2 = card %d, want 3", gotT2.Cardinality())
	}

	// 2) Same-batch TRUNCATE TABLE (TableDeleteRange covering whole table) + INSERT (BitmapEdit).
	groupSpan := tablekey.IndexEntryGroupSpan(10)
	sameBatchAns := commit(t, a, Request{
		Snapshot:  j.last,
		Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: groupSpan.Start, Upper: groupSpan.End}},
		Writes:    []Range{{Lower: groupSpan.Start, Upper: groupSpan.End}},
		BitmapEdits: []commitrequest.BitmapEdit{
			{Key: kT1, Set: []uint16{500}},
		},
	})
	if sameBatchAns.Kind != Committed {
		t.Fatalf("same-batch delete+edit = %+v", sameBatchAns)
	}
	// kT1 must contain ONLY bit 500 (not 99), and kT2 must be gone.
	gotT1 = cs.currentChunk(t, kT1)
	if !gotT1.Contains(500) || gotT1.Contains(99) || gotT1.Cardinality() != 1 {
		t.Fatalf("kT1 after same-batch truncate+insert = card %d (c99=%v c500=%v)", gotT1.Cardinality(), gotT1.Contains(99), gotT1.Contains(500))
	}
	gotT2 = cs.currentChunk(t, kT2)
	if !gotT2.IsEmpty() {
		t.Fatalf("kT2 after group TableDeleteRange has card %d, want 0", gotT2.Cardinality())
	}
}

// Failed Journal.Append leaves the bitmap cache and conflict history untouched.
func TestFailedAppendDoesNotCorruptBitmapCache(t *testing.T) {
	j := newJournal(0)
	cs := newChunkStore(j)
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	k := fwdKey(t, 1, 1, keyspace.NoTenant(), 1, 0)

	commit(t, a, Request{
		Snapshot:    0,
		BitmapEdits: []commitrequest.BitmapEdit{{Key: k, Set: []uint16{1}}},
	})
	j.appendErr = errors.New("disk full")
	if _, err := a.Commit(t.Context(), Request{
		Snapshot:    1,
		BitmapEdits: []commitrequest.BitmapEdit{{Key: k, Set: []uint16{2}}},
	}); err == nil {
		t.Fatal("expected error when journal append fails")
	}
	j.appendErr = nil
	commit(t, a, Request{
		Snapshot:    1,
		BitmapEdits: []commitrequest.BitmapEdit{{Key: k, Set: []uint16{3}}},
	})
	got := cs.currentChunk(t, k)
	if !got.Contains(1) || got.Contains(2) || !got.Contains(3) || got.Cardinality() != 2 {
		t.Fatalf("chunk after failed append = card %d (c1=%v c2=%v c3=%v)", got.Cardinality(), got.Contains(1), got.Contains(2), got.Contains(3))
	}
}

// Verify default 32 MiB cache bound and deterministic LRU eviction + floor
// advancement + reload when entries exceed the cache budget.
func TestBitmapCacheLRUBoundAndEvictionReload(t *testing.T) {
	j := newJournal(0)
	cs := newChunkStore(j)
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	if a.bitmaps.maxBytes != 32<<20 {
		t.Fatalf("default bitmap cache budget = %d, want %d (32 MiB)", a.bitmaps.maxBytes, 32<<20)
	}

	// Lower budget on this test Adjudicator to fit exactly 2 dense (513 B) chunks.
	k0 := fwdKey(t, 1, 1, keyspace.NoTenant(), 0, 0)
	k1 := fwdKey(t, 1, 1, keyspace.NoTenant(), 1, 0)
	k2 := fwdKey(t, 1, 1, keyspace.NoTenant(), 2, 0)
	singleEntryBytes := bitmapEntrySize(string(k0), make([]byte, bitmap.ChunkBitmapEncodedBytes))
	a.bitmaps.maxBytes = singleEntryBytes*2 + 16

	// Build 300 isolated bits so each chunk encodes as 513-byte TagBitmap.
	denseBits := make([]uint16, 300)
	for i := range denseBits {
		denseBits[i] = uint16(i * 13)
	}

	ans0 := commit(t, a, Request{Snapshot: 0, BitmapEdits: []commitrequest.BitmapEdit{{Key: k0, Set: denseBits}}})
	commit(t, a, Request{Snapshot: 1, BitmapEdits: []commitrequest.BitmapEdit{{Key: k1, Set: denseBits}}})
	// Touch k0 so k1 becomes the LRU victim.
	commit(t, a, Request{Snapshot: 2, BitmapEdits: []commitrequest.BitmapEdit{{Key: k0, Set: []uint16{4095}}}})
	// Insert k2 -> must evict k1 (LRU), keeping k0 and k2 within budget.
	commit(t, a, Request{Snapshot: 3, BitmapEdits: []commitrequest.BitmapEdit{{Key: k2, Set: denseBits}}})

	a.bitmaps.mu.Lock()
	bytesUsed := a.bitmaps.bytes
	_, hasK0 := a.bitmaps.entries[string(k0)]
	_, hasK1 := a.bitmaps.entries[string(k1)]
	_, hasK2 := a.bitmaps.entries[string(k2)]
	floor := a.bitmaps.floor
	a.bitmaps.mu.Unlock()

	if bytesUsed > a.bitmaps.maxBytes {
		t.Fatalf("cache bytes %d exceeded maxBytes %d", bytesUsed, a.bitmaps.maxBytes)
	}
	if !hasK0 || hasK1 || !hasK2 {
		t.Fatalf("LRU contents: hasK0=%v hasK1=%v hasK2=%v, want true/false/true", hasK0, hasK1, hasK2)
	}
	if floor < ans0.LSN {
		t.Fatalf("cache floor = %d, want >= evicted LSN", floor)
	}

	// Editing evicted k1 must reload from ReadChunk at >= floor and preserve its 300 bits.
	readsBefore := cs.readCount()
	commit(t, a, Request{Snapshot: 4, BitmapEdits: []commitrequest.BitmapEdit{{Key: k1, Set: []uint16{4094}}}})
	if cs.readCount() != readsBefore+1 {
		t.Fatalf("expected 1 ReadChunk for evicted k1, got %d", cs.readCount()-readsBefore)
	}
	gotK1 := cs.currentChunk(t, k1)
	if !gotK1.Contains(4094) || gotK1.Cardinality() != 301 {
		t.Fatalf("reloaded k1 card = %d, want 301", gotK1.Cardinality())
	}
}

// Alone.Commit and request validation work cleanly for BitmapEdits.
func TestAloneBitmapEditsAndValidation(t *testing.T) {
	j := newJournal(0)
	cs := newChunkStore(j)
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	k := fwdKey(t, 2, 1, keyspace.NoTenant(), 9, 0)

	// Validation rejections leave journal untouched.
	if _, err := a.Commit(t.Context(), Request{BitmapEdits: []commitrequest.BitmapEdit{{Key: nil, Set: []uint16{1}}}}); err == nil {
		t.Fatal("accepted empty bitmap edit key")
	}
	if _, err := a.Commit(t.Context(), Request{BitmapEdits: []commitrequest.BitmapEdit{{Key: k, Set: []uint16{bitmap.ChunkBits}}}}); err == nil {
		t.Fatal("accepted out-of-range Set offset")
	}
	if _, err := a.Commit(t.Context(), Request{BitmapEdits: []commitrequest.BitmapEdit{{Key: k, Clear: []uint16{bitmap.ChunkBits}}}}); err == nil {
		t.Fatal("accepted out-of-range Clear offset")
	}
	noReader := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	if _, err := noReader.Commit(t.Context(), Request{BitmapEdits: []commitrequest.BitmapEdit{{Key: k, Set: []uint16{1}}}}); err == nil {
		t.Fatal("accepted BitmapEdits when ReadChunk is nil")
	}
	if j.count() != 0 {
		t.Fatalf("journal took %d entries for invalid requests, want 0", j.count())
	}

	// Alone.Commit with multiple edits to the same key merges them into one mutation.
	alone, err := a.Alone(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ans, err := alone.Commit(t.Context(), Request{
		Snapshot: alone.LSN(),
		BitmapEdits: []commitrequest.BitmapEdit{
			{Key: k, Set: []uint16{1, 2}},
			{Key: k, Set: []uint16{3}, Clear: []uint16{2}},
		},
	})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("Alone.Commit = %+v, %v", ans, err)
	}
	entry := j.entry(t, ans.LSN)
	if len(entry.Mutations) != 1 {
		t.Fatalf("expected 1 deduplicated mutation for same-key edits, got %d", len(entry.Mutations))
	}
	got := cs.currentChunk(t, k)
	var bits []uint16
	got.ForEach(func(off uint16) bool {
		bits = append(bits, off)
		return true
	})
	if !slices.Equal(bits, []uint16{1, 3}) {
		t.Fatalf("Alone.Commit chunk bits = %v, want [1 3]", bits)
	}
}

// RowIdCounter allocation via TakeRowID and Alone.TakeRowID is monotonic from
// 1..math.MaxUint64, persists valid RowIdCounter protobuf, resets after
// TableDeleteRange, and returns 0 without wrapping at math.MaxUint64.
func TestRowIDCounterMonotonicAndMaxUint64Boundary(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	s := &state{values: map[string]uint64{}}

	ctrKey, err := tablekey.RowIdCounterKey(42, keyspace.ForTenant(testTenantType, "t1"))
	if err != nil {
		t.Fatal(err)
	}
	// Reject wrong key kind.
	badKey, _ := tablekey.AutoIncrementKey(42, 1, keyspace.ForTenant(testTenantType, "t1"))
	if _, err := a.TakeRowID(t.Context(), badKey, fresh, s.read(string(badKey))); err == nil {
		t.Fatal("TakeRowID accepted non-row_id_counter key")
	}

	// Monotonic 1, 2, 3 and protobuf persistence via RowIDCounterMark.
	for want := uint64(1); want <= 3; want++ {
		got, err := a.TakeRowID(t.Context(), ctrKey, fresh, s.read(string(ctrKey)))
		if err != nil || got != want {
			t.Fatalf("TakeRowID = %d, %v, want %d", got, err, want)
		}
	}
	ans := commit(t, a, Request{
		Snapshot: 0,
		Marks:    []Mark{RowIDCounterMark(ctrKey)},
	})
	if ans.Kind != Committed {
		t.Fatalf("commit RowIDCounterMark = %+v", ans)
	}
	entry := j.entry(t, ans.LSN)
	put, ok := entry.Mutations[0].(logentry.TablePut)
	if !ok || !bytes.Equal(put.Key, ctrKey) {
		t.Fatalf("mutation = %#v, want TablePut(%x)", entry.Mutations[0], ctrKey)
	}
	var pb internalv1.RowIdCounter
	if err := proto.Unmarshal(put.Value, &pb); err != nil {
		t.Fatalf("proto.Unmarshal RowIdCounter: %v", err)
	}
	if pb.GetHighestRowId() != 3 {
		t.Fatalf("persisted highest_row_id = %d, want 3", pb.GetHighestRowId())
	}

	// TableDeleteRange resets counter and fails stale snapshot with CounterDeleted.
	span, err := tablekey.RowIdCounterSpan(42, keyspace.ForTenant(testTenantType, "t1").Scope())
	if err != nil {
		t.Fatal(err)
	}
	delAns := commit(t, a, Request{
		Snapshot:  ans.LSN,
		Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}},
		Writes:    []Range{{Lower: span.Start, Upper: span.End}},
	})
	var deletedErr commitrequest.CounterDeleted
	if _, err := a.TakeRowID(t.Context(), ctrKey, ans.LSN, s.read(string(ctrKey))); !errors.As(err, &deletedErr) || deletedErr.Deleted != delAns.LSN {
		t.Fatalf("stale TakeRowID after delete = %v, want CounterDeleted(%d)", err, delAns.LSN)
	}
	if got, err := a.TakeRowID(t.Context(), ctrKey, delAns.LSN, s.read(string(ctrKey))); err != nil || got != 1 {
		t.Fatalf("fresh TakeRowID after delete = %d, %v, want 1", got, err)
	}

	// math.MaxUint64 boundary: MaxUint64-1 -> returns MaxUint64 -> then 0 without wrapping.
	maxKey, err := tablekey.RowIdCounterKey(99, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	s.values[string(maxKey)] = math.MaxUint64 - 1
	got, err := a.TakeRowID(t.Context(), maxKey, fresh, s.read(string(maxKey)))
	if err != nil || got != math.MaxUint64 {
		t.Fatalf("TakeRowID at MaxUint64-1 = %d, %v, want MaxUint64", got, err)
	}
	// Next call returns 0 and never wraps to 1.
	for range 3 {
		got, err = a.TakeRowID(t.Context(), maxKey, fresh, s.read(string(maxKey)))
		if err != nil || got != 0 {
			t.Fatalf("TakeRowID after MaxUint64 = %d, %v, want 0 (no wrap)", got, err)
		}
	}
	// Persist MaxUint64 via mark and verify protobuf round-trip.
	maxAns := commit(t, a, Request{
		Snapshot: delAns.LSN,
		Marks:    []Mark{RowIDCounterMark(maxKey)},
	})
	var pbMax internalv1.RowIdCounter
	if err := proto.Unmarshal(j.entry(t, maxAns.LSN).Mutations[0].(logentry.TablePut).Value, &pbMax); err != nil {
		t.Fatalf("proto.Unmarshal MaxUint64 RowIdCounter: %v", err)
	}
	if pbMax.GetHighestRowId() != math.MaxUint64 {
		t.Fatalf("persisted highest_row_id = %d, want MaxUint64", pbMax.GetHighestRowId())
	}

	// Alone.TakeRowID works cleanly.
	aloneKey, err := tablekey.RowIdCounterKey(100, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	alone, err := a.Alone(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer alone.End()
	if got, err := alone.TakeRowID(t.Context(), aloneKey, alone.LSN(), s.read(string(aloneKey))); err != nil || got != 1 {
		t.Fatalf("Alone.TakeRowID = %d, %v, want 1", got, err)
	}
}

// The sizes of the scale check of a range delete in the bitmap cache: the
// chunks in the range, and as many outside it, in the smaller run, how many
// times as many the larger run holds, and the range deletes of each run. The
// larger run fills about 20 MiB of the cache budget.
const (
	scaleChunks  = 10_000
	scaleFactor  = 10
	scaleDeletes = 10
)

// rangeDeleteTime fills a bitmap cache with n chunks of the tables 1 and 3,
// outside the range of the keys of the table 2. Then, scaleDeletes times,
// it puts n chunks of the table 2 and deletes that range. It returns the
// shortest time of a range delete. After the last one, the cache gives the
// chunks outside the range and none in it.
func rangeDeleteTime(t *testing.T, n int) time.Duration {
	t.Helper()
	ch, err := bitmap.DecodeChunk(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.Apply([]uint16{7}, nil); err != nil {
		t.Fatal(err)
	}
	data := ch.Encode()
	inside := make([]commitrequest.BitmapEdit, n)
	outside := make([]commitrequest.BitmapEdit, n)
	for i := range n {
		inside[i] = commitrequest.BitmapEdit{Key: fwdKey(t, 2, 1, keyspace.NoTenant(), int64(i), 0), Set: []uint16{8}}
		outside[i] = commitrequest.BitmapEdit{Key: fwdKey(t, uint64(1+2*(i%2)), 1, keyspace.NoTenant(), int64(i), 0), Set: []uint16{8}}
	}
	c := newBitmapCache(0, maxBitmapCacheBytes)
	c.mu.Lock()
	for _, e := range outside {
		c.putLocked(string(e.Key), data, 1)
	}
	c.mu.Unlock()
	span := tablekey.IndexEntryGroupSpan(2)
	del := []logentry.Mutation{logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}}
	best := time.Duration(math.MaxInt64)
	lsn := logentry.LSN(1)
	for range scaleDeletes {
		lsn++
		c.mu.Lock()
		for _, e := range inside {
			c.putLocked(string(e.Key), data, lsn)
		}
		c.mu.Unlock()
		lsn++
		start := clock.Real{}.MonoNow()
		c.commit(lsn, del, nil)
		best = min(best, clock.Real{}.MonoNow().Sub(start))
	}
	if _, _, missing, err := c.prepare(inside, nil, nil); err != nil || len(missing) != n {
		t.Fatalf("after the range delete, %d of the %d chunks in the range need a read (err %v), want all", len(missing), n, err)
	}
	if _, _, missing, err := c.prepare(outside, nil, nil); err != nil || len(missing) != 0 {
		t.Fatalf("after the range delete, %d of the %d chunks outside the range need a read (err %v), want none", len(missing), n, err)
	}
	return best
}

// TestScaleBitmapCacheRangeDeleteTakesTheSameTimeWhateverTheChunks deletes
// a range from a bitmap cache that holds scaleChunks chunks in the range and
// as many outside it, and scaleFactor times as many. The range delete takes
// at most twice the time with the smaller number plus a margin of the
// measure, far below the time of a visit of the chunks.
func TestScaleBitmapCacheRangeDeleteTakesTheSameTimeWhateverTheChunks(t *testing.T) {
	small := rangeDeleteTime(t, scaleChunks)
	large := rangeDeleteTime(t, scaleChunks*scaleFactor)
	t.Logf("a range delete took %s with %d chunks in the range and as many outside it, and %s with %d", small, scaleChunks, large, scaleChunks*scaleFactor)
	if large > 2*small+rangeDeleteMargin {
		t.Errorf("a range delete took %s with %d chunks in the range and as many outside it, and %s with %d, want at most twice the first plus %s",
			small, scaleChunks, large, scaleChunks*scaleFactor, rangeDeleteMargin)
	}
}

// rangeDeleteMargin is the margin of the scale check of a range delete: the
// time of a range delete changes from run to run with the load of the
// machine. A visit of 200,000 chunks takes more than 1 ms.
const rangeDeleteMargin = 100 * time.Microsecond

// chunkVersion is the value of a chunk from the entry at lsn on, or nil
// when the chunk is empty.
type chunkVersion struct {
	lsn  logentry.LSN
	data []byte
}

// chunkModel is the committed state of the chunks in the model test of the
// bitmap cache: the versions of each key, oldest first, and the LSN of the
// last entry.
type chunkModel struct {
	versions map[string][]chunkVersion
	lsn      logentry.LSN
}

// at returns the value of key in the state at lsn.
func (m *chunkModel) at(key string, lsn logentry.LSN) []byte {
	vs := m.versions[key]
	for i := len(vs) - 1; i >= 0; i-- {
		if vs[i].lsn <= lsn {
			return vs[i].data
		}
	}
	return nil
}

// set makes data the value of key from the last entry on.
func (m *chunkModel) set(key string, data []byte) {
	if !bytes.Equal(m.at(key, m.lsn), data) {
		m.versions[key] = append(m.versions[key], chunkVersion{lsn: m.lsn, data: bytes.Clone(data)})
	}
}

// changed returns the LSN of the last entry that changed the value of key,
// or 0.
func (m *chunkModel) changed(key string) logentry.LSN {
	vs := m.versions[key]
	if len(vs) == 0 {
		return 0
	}
	return vs[len(vs)-1].lsn
}

// apply applies the mutations of the last entry to m.
func (m *chunkModel) apply(keys []string, mutations []logentry.Mutation) {
	for _, mu := range mutations {
		switch mu := mu.(type) {
		case logentry.TableDeleteRange:
			for _, k := range keys {
				if k >= string(mu.Lower) && (mu.Upper == nil || k < string(mu.Upper)) {
					m.set(k, nil)
				}
			}
		case logentry.TableDelete:
			m.set(string(mu.Key), nil)
		case logentry.TablePut:
			m.set(string(mu.Key), mu.Value)
		}
	}
}

// TestBitmapCacheGivesTheCommittedChunks runs random requests on a bitmap
// cache: bitmap edits, alone or with range deletes and deletes in the same
// request, range deletes and deletes alone, and puts of cached keys. The
// reads of the chunks return the state at a random LSN from the floor on.
// It runs under a budget that evicts, and under the default one. The base of
// each edit is the committed chunk, or an empty one when the request deletes
// it, so no range delete leaves an old chunk in use. After each request, the
// entries and the cuts fill the bytes of the cache within its budget, the
// cache keeps no cut that no entry was put before, and each key has a live
// entry with the committed chunk, or was last changed at the floor or
// before it.
func TestBitmapCacheGivesTheCommittedChunks(t *testing.T) {
	for _, budget := range []int64{2 << 10, maxBitmapCacheBytes} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			r := rand.New(rand.NewPCG(uint64(budget), 7))
			var keys []string
			for table := uint64(1); table <= 3; table++ {
				for index := uint64(1); index <= 2; index++ {
					for v := range int64(8) {
						keys = append(keys, string(fwdKey(t, table, index, keyspace.NoTenant(), v, 0)))
					}
				}
			}
			slices.Sort(keys)
			m := &chunkModel{versions: map[string][]chunkVersion{}}
			c := new(newBitmapCache(0, budget))
			read := func(_ context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
				at := from + logentry.LSN(r.Uint64N(uint64(m.lsn-from)+1))
				return nonEmpty(m.at(string(key), at)), at, nil
			}
			randomRange := func() logentry.TableDeleteRange {
				switch r.IntN(4) {
				case 0:
					span := tablekey.IndexEntryGroupSpan(ids.ObjectID(1 + r.Uint64N(3)))
					return logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}
				case 1:
					span, err := tablekey.IndexEntrySpan(ids.ObjectID(1+r.Uint64N(3)), ids.IndexID(1+r.Uint64N(2)), keyspace.NoTenant().Scope())
					if err != nil {
						t.Fatal(err)
					}
					return logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}
				case 2:
					i, j := r.IntN(len(keys)), r.IntN(len(keys))
					return logentry.TableDeleteRange{Lower: []byte(keys[min(i, j)]), Upper: []byte(keys[max(i, j)])}
				}
				return logentry.TableDeleteRange{Lower: []byte(keys[r.IntN(len(keys))])}
			}
			for step := range 2000 {
				var mutations []logentry.Mutation
				var updates []bitmapUpdate
				switch kind := r.IntN(10); {
				case kind < 6:
					var edits []commitrequest.BitmapEdit
					for range 1 + r.IntN(3) {
						e := commitrequest.BitmapEdit{Key: []byte(keys[r.IntN(len(keys))])}
						for off := range uint16(12) {
							switch r.IntN(4) {
							case 0:
								e.Set = append(e.Set, off)
							case 1:
								e.Clear = append(e.Clear, off)
							}
						}
						edits = append(edits, e)
					}
					if r.IntN(3) == 0 {
						mutations = append(mutations, randomRange())
					}
					if r.IntN(6) == 0 {
						mutations = append(mutations, logentry.TableDelete{Key: []byte(keys[r.IntN(len(keys))])})
					}
					for attempt := 0; ; attempt++ {
						if attempt == 10 {
							t.Fatalf("step %d: the cache still misses chunks after %d reads", step, attempt)
						}
						pre, err := c.preload(t.Context(), edits, mutations, read)
						if err != nil {
							t.Fatal(err)
						}
						var missing [][]byte
						if updates, _, missing, err = c.prepare(edits, mutations, pre); err != nil {
							t.Fatal(err)
						}
						if len(missing) == 0 {
							break
						}
					}
					deleted := deletedInBatch(mutations)
					for _, u := range updates {
						var base []byte
						if deleted == nil || !deleted.Holds(commitrequest.Point(u.key)) {
							base = m.at(string(u.key), m.lsn)
						}
						ch, err := bitmap.DecodeChunk(base)
						if err != nil {
							t.Fatal(err)
						}
						for _, e := range edits {
							if bytes.Equal(e.Key, u.key) {
								if err := ch.Apply(e.Set, e.Clear); err != nil {
									t.Fatal(err)
								}
							}
						}
						if want := ch.Encode(); !bytes.Equal(u.data, want) {
							t.Fatalf("step %d: the edit of %x has the chunk %x, want %x from the committed chunk %x", step, u.key, u.data, want, base)
						}
					}
				case kind < 8:
					mutations = append(mutations, randomRange())
				case kind < 9:
					mutations = append(mutations, logentry.TableDelete{Key: []byte(keys[r.IntN(len(keys))])})
				default:
					for _, k := range keys[r.IntN(len(keys)):] {
						if _, ok := c.entries[k]; ok {
							var ch bitmap.Chunk
							ch.Set(uint16(100 + r.IntN(8)))
							mutations = append(mutations, logentry.TablePut{Key: []byte(k), Value: ch.Encode()})
							break
						}
					}
				}
				m.lsn++
				m.apply(keys, mutations)
				for _, u := range updates {
					m.set(string(u.key), u.data)
				}
				c.commit(m.lsn, mutations, updates)
				checkBitmapCache(t, step, c, m, keys)
			}
		})
	}
}

// checkBitmapCache checks the entries, the cuts, and the bytes of c, and the
// chunk that c holds for each key of keys, against m.
func checkBitmapCache(t *testing.T, step int, c *bitmapCache, m *chunkModel, keys []string) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	var size int64
	n := 0
	prevPut := uint64(math.MaxUint64)
	for e := c.head; e != nil; e = e.next {
		n++
		size += e.size
		if c.entries[e.key] != e {
			t.Fatalf("step %d: the list of use has the entry %x, which the map does not hold", step, e.key)
		}
		if e.put >= prevPut {
			t.Fatalf("step %d: the entry %x of put %d follows put %d in the list of use", step, e.key, e.put, prevPut)
		}
		prevPut = e.put
	}
	if n != len(c.entries) {
		t.Fatalf("step %d: the list of use has %d entries, and the map %d", step, n, len(c.entries))
	}
	for i, cut := range c.cutOrder {
		size += cut.size
		if i > 0 && cut.put < c.cutOrder[i-1].put {
			t.Fatalf("step %d: the cut after put %d follows the cut after put %d", step, cut.put, c.cutOrder[i-1].put)
		}
	}
	if size != c.bytes || c.bytes > c.maxBytes {
		t.Fatalf("step %d: the cache counts %d bytes, its entries and cuts have %d, and its budget is %d", step, c.bytes, size, c.maxBytes)
	}
	if len(c.cutOrder) > 0 && (c.tail == nil || c.tail.put > c.cutOrder[0].put) {
		t.Fatalf("step %d: the cache keeps the cut after put %d, and no entry was put before it", step, c.cutOrder[0].put)
	}
	for _, k := range keys {
		if e := c.liveLocked([]byte(k)); e != nil {
			if want := m.at(k, m.lsn); !bytes.Equal(e.data, want) {
				t.Fatalf("step %d: the cache holds %x for %x as of LSN %d, and the committed chunk is %x", step, e.data, k, e.lsn, want)
			}
		} else if changed := m.changed(k); changed > c.floor {
			t.Fatalf("step %d: the cache holds no chunk of %x, and the entry at LSN %d changed it after the floor %d", step, k, changed, c.floor)
		}
	}
}

// A delete of a row or of a reverse key leaves the floors of the caches, so
// that a later read of a chunk or a range that the caches do not hold does
// not wait for the apply of the delete. A delete of a forward chunk key that
// the bitmap cache let go of raises its floor: a read of the chunk from a
// state before the delete would miss it.
func TestADeleteRaisesTheBitmapFloorOnlyForAForwardChunkKey(t *testing.T) {
	e := newStreamEnv(maxStreamCacheBytes)
	a := e.a
	tn := keyspace.ForTenant(testTenantType, "t1")
	if keyspace.BucketOf(testTenantType, "t1") < 2 {
		t.Fatal("the tenant t1 is in the bucket 0 or 1, whose reverse keys can be forward keys")
	}
	var deletes []logentry.Mutation
	for _, ten := range []keyspace.Tenant{keyspace.NoTenant(), tn} {
		row, err := tablekey.TableRowKey(7, ten, []tablekey.Value{tablekey.Int64(1)})
		if err != nil {
			t.Fatal(err)
		}
		rev, err := tablekey.BitmapReverseKey(7, 2, ten, 42)
		if err != nil {
			t.Fatal(err)
		}
		deletes = append(deletes, logentry.TableDelete{Key: row}, logentry.TableDelete{Key: rev})
	}
	k0 := fwdKey(t, 7, 2, tn, 0, 0)
	k1 := fwdKey(t, 7, 2, tn, 1, 0)
	commit(t, a, Request{Snapshot: e.j.last, BitmapEdits: []commitrequest.BitmapEdit{{Key: k0, Set: []uint16{1}}}})
	a.bitmaps.maxBytes = bitmapEntrySize(string(k1), nil) + 64
	commit(t, a, Request{Snapshot: e.j.last, BitmapEdits: []commitrequest.BitmapEdit{{Key: k1, Set: []uint16{2}}}})
	if _, ok := a.bitmaps.entries[string(k0)]; ok {
		t.Fatal("the cache holds the first chunk after the put of the second")
	}
	floor := a.bitmaps.floor
	for _, m := range deletes {
		commit(t, a, Request{Snapshot: e.j.last, Mutations: []logentry.Mutation{m}, BaseCatalogVersion: ids.CatalogVersion(e.j.last)})
	}
	if got := a.bitmaps.floor; got != floor {
		t.Errorf("the deletes of rows and reverse keys raised the floor of the bitmap cache from %d to %d", floor, got)
	}
	if got := a.streams.cache.LooseFloor(keyspace.Span{Start: k0, End: append(bytes.Clone(k0), 0)}); got != 0 {
		t.Errorf("the deletes of rows and reverse keys raised the floor of the loose windows to %d", got)
	}
	ans := commit(t, a, Request{Snapshot: e.j.last, Mutations: []logentry.Mutation{logentry.TableDelete{Key: k0}}, BaseCatalogVersion: ids.CatalogVersion(e.j.last)})
	if got := a.bitmaps.floor; got != ans.LSN {
		t.Errorf("the delete at %d of a chunk that the cache let go of left the floor at %d", ans.LSN, got)
	}
}
