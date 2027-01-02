package kvcache

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

func kvEntry(k, v string) commitrequest.KeyValue {
	return commitrequest.KeyValue{Key: []byte(k), Value: []byte(v)}
}

func TestPutWindowAtMixedHeadRemoveAndLaterPut(t *testing.T) {
	sp := keyspace.Span{Start: []byte("a"), End: []byte("z")}
	c := New(10, 1<<20)
	// Simulate commit at LSN 11: Remove(headKey="a") + Insert(laterKey="d") on [a@1, b@2, c@3].
	w := NewWindow(sp)
	w.Remove([]byte("a"))
	w.Insert([]byte("d"), []byte("4"))
	c.ApplyCommit(Commit{LSN: 11, Windows: []*Window{w}})

	base := []commitrequest.KeyValue{kvEntry("a", "1"), kvEntry("b", "2"), kvEntry("c", "3")}
	if _, _, _, ok := c.PutWindowAt(sp, base, false, 10); ok {
		t.Fatal("PutWindowAt accepted head removal leaving 0 entries")
	}

	// Removing middle key "b" + inserting "d" keeps "a" only, sets complete=false,
	// and never appends "d" after the cut point.
	c2 := New(10, 1<<20)
	w2 := NewWindow(sp)
	w2.Remove([]byte("b"))
	w2.Insert([]byte("d"), []byte("4"))
	c2.ApplyCommit(Commit{LSN: 11, Windows: []*Window{w2}})
	got, complete, lsn, ok := c2.PutWindowAt(sp, base, true, 10)
	if !ok || complete || lsn != 11 {
		t.Fatalf("PutWindowAt(middle remove) = (complete=%v, lsn=%d, ok=%v), want (false, 11, true)", complete, lsn, ok)
	}
	if len(got) != 1 || !bytes.Equal(got[0].Key, []byte("a")) {
		t.Fatalf("PutWindowAt(middle remove) entries = %+v, want [a]", got)
	}

	// Put at minKey "b" + later insert "d" keeps [a, b@new] and never appends "d".
	c3 := New(10, 1<<20)
	w3 := NewWindow(sp)
	w3.Insert([]byte("b"), []byte("20"))
	w3.Insert([]byte("d"), []byte("4"))
	c3.ApplyCommit(Commit{LSN: 11, Windows: []*Window{w3}})
	got, complete, lsn, ok = c3.PutWindowAt(sp, base, true, 10)
	if !ok || complete || lsn != 11 {
		t.Fatalf("PutWindowAt(minKey put + later put) = (complete=%v, lsn=%d, ok=%v), want (false, 11, true)", complete, lsn, ok)
	}
	if len(got) != 2 || !bytes.Equal(got[0].Key, []byte("a")) || !bytes.Equal(got[1].Key, []byte("b")) || !bytes.Equal(got[1].Value, []byte("20")) {
		t.Fatalf("PutWindowAt(minKey put + later put) entries = %+v, want [a@1, b@20]", got)
	}

	// Insert then remove same head key "a" must not record firstPut.
	c4 := New(10, 1<<20)
	w4 := NewWindow(sp)
	w4.Insert([]byte("a"), []byte("9"))
	w4.Remove([]byte("a"))
	c4.ApplyCommit(Commit{LSN: 11, Windows: []*Window{w4}})
	if _, _, _, ok := c4.PutWindowAt(sp, base, false, 10); ok {
		t.Fatal("PutWindowAt accepted insert+remove of head key")
	}

	// Truncate rejects replay.
	c5 := New(10, 1<<20)
	w5 := NewWindow(sp)
	w5.Truncate()
	w5.Insert([]byte("b"), []byte("2"))
	c5.ApplyCommit(Commit{LSN: 11, Windows: []*Window{w5}})
	if _, _, _, ok := c5.PutWindowAt(sp, base, false, 10); ok {
		t.Fatal("PutWindowAt accepted truncated window")
	}
}

func TestPutWindowAtTailAppendThenEvictionPreventsStaleFullRead(t *testing.T) {
	sp := keyspace.Span{Start: []byte("k000"), End: []byte("k999")}
	c := New(10, 16<<10)
	head64 := make([]commitrequest.KeyValue, 64)
	full100 := make([]commitrequest.KeyValue, 100)
	for i := range 100 {
		e := kvEntry(fmt.Sprintf("k%03d", i), "val")
		full100[i] = e
		if i < 64 {
			head64[i] = e
		}
	}
	// Commit at LSN 11 appends at the tail (k101 > k063).
	w := NewWindow(sp)
	w.Insert([]byte("k101"), []byte("tail"))
	c.ApplyCommit(Commit{LSN: 11, Windows: []*Window{w}})

	// Unrelated commit at LSN 12 advances global c.last, which replayedLSN must NOT adopt.
	other := NewWindow(keyspace.Span{Start: []byte("x"), End: []byte("z")})
	other.Insert([]byte("x1"), []byte("v"))
	c.ApplyCommit(Commit{LSN: 12, Windows: []*Window{other}})

	// Reader R1 inserts incomplete head-64 prefix from LSN 10; replay must keep
	// all 64 entries and advance it.lsn to 11 (not global last 12).
	got, complete, replayedLSN, ok := c.PutWindowAt(sp, head64, false, 10)
	if !ok || complete || len(got) != 64 || replayedLSN != 11 {
		t.Fatalf("PutWindowAt(head64@10) = (len=%d, complete=%v, lsn=%d, ok=%v), want (64, false, 11, true)", len(got), complete, replayedLSN, ok)
	}
	if it := c.Get(WindowID(sp)); it == nil || it.LSN() != 11 {
		t.Fatalf("cached item LSN = %v, want 11", it)
	}

	// Evict the head-64 item via LRU pressure; c.floor must rise to >= 11.
	bigVal := bytes.Repeat([]byte("p"), 12<<10)
	c.PutPoint([]byte("evict-1"), bigVal, 10)
	c.PutPoint([]byte("evict-2"), bigVal, 10)
	if c.Get(WindowID(sp)) != nil {
		t.Fatal("head-64 item was not evicted under LRU pressure")
	}
	if c.Floor() < 11 {
		t.Fatalf("Floor() after evicting head-64 = %d, want >= 11", c.Floor())
	}

	// Reader R2's stale LSN 10 full read must fail both Fresh and PutWindowAt.
	if c.Fresh(WindowID(sp), 10) {
		t.Fatal("Fresh accepted stale LSN 10 after head-64 eviction")
	}
	if _, _, _, ok := c.PutWindowAt(sp, full100, true, 10); ok {
		t.Fatal("PutWindowAt accepted stale LSN 10 full read after head-64 eviction")
	}

	// A read at LSN 10 with no windowLog entry for this window stays at 10 (not global last 12).
	spClean := keyspace.Span{Start: []byte("a"), End: []byte("b")}
	cClean := New(10, 1<<20)
	cClean.ApplyCommit(Commit{LSN: 12, Windows: []*Window{other}})
	_, _, cleanLSN, ok := cClean.PutWindowAt(spClean, []commitrequest.KeyValue{kvEntry("a1", "v")}, false, 10)
	if !ok || cleanLSN != 10 {
		t.Fatalf("PutWindowAt(clean@10) = (lsn=%d, ok=%v), want (10, true)", cleanLSN, ok)
	}
}

func TestWindowLogRespectsOpsLimitAndAdvancesWindowFloor(t *testing.T) {
	sp := keyspace.Span{Start: []byte("a"), End: []byte("z")}
	c := New(0, 1<<20)
	c.maxWindowLogOps = 4
	for lsn := logentry.LSN(1); lsn <= 6; lsn++ {
		w := NewWindow(sp)
		w.Insert([]byte(fmt.Sprintf("k%02d", lsn)), []byte("v"))
		c.ApplyCommit(Commit{LSN: lsn, Windows: []*Window{w}})
	}
	if len(c.windowLog) != 4 {
		t.Fatalf("len(windowLog) = %d, want 4", len(c.windowLog))
	}
	if c.windowFloor < 2 {
		t.Fatalf("windowFloor = %d, want >= 2", c.windowFloor)
	}
	if _, _, _, ok := c.PutWindowAt(sp, []commitrequest.KeyValue{kvEntry("k00", "v")}, false, 1); ok {
		t.Fatal("PutWindowAt accepted snapshot behind windowFloor")
	}
}

func TestOversizedWindowLogEntryRaisesWindowFloor(t *testing.T) {
	sp := span("a", "z")
	c := New(10, 4096)
	w := NewWindow(sp)
	w.Insert([]byte("b"), bytes.Repeat([]byte("x"), 1500))
	c.ApplyCommit(Commit{LSN: 11, Windows: []*Window{w}})
	w = NewWindow(sp)
	w.Insert([]byte("c"), []byte("v"))
	c.ApplyCommit(Commit{LSN: 12, Windows: []*Window{w}})
	if c.windowFloor < 11 {
		t.Fatalf("windowFloor = %d, want >= 11", c.windowFloor)
	}
	if got, _, _, ok := c.PutWindowAt(sp, nil, true, 10); ok {
		t.Fatalf("PutWindowAt accepted snapshot at 10 missing write of b at 11: %d entries", len(got))
	}
}

func TestSharedPoolPressureTrimsWindowLogAndRaisesWindowFloor(t *testing.T) {
	sp := span("a", "z")
	b := memlimit.NewBudget(64 << 20)
	pool := b.Caches()
	acct := b.Account(memlimit.AdjudicatorCaches)
	defer acct.Close()
	filler := b.Account(memlimit.AdjudicatorCaches)
	defer filler.Close()
	idle1 := b.Account(memlimit.AdjudicatorCaches)
	defer idle1.Close()
	idle2 := b.Account(memlimit.AdjudicatorCaches)
	defer idle2.Close()

	// With 4 open accounts on an 8 MiB pool, part = 2 MiB and part/4 = 512 KiB.
	c := New(10, 16<<20)
	c.Share(pool, acct, func(logentry.LSN) bool { return true })
	for lsn := logentry.LSN(11); lsn <= 20; lsn++ {
		w := NewWindow(sp)
		w.Insert([]byte(fmt.Sprintf("k%02d", lsn)), bytes.Repeat([]byte("x"), 256<<10))
		c.ApplyCommit(Commit{LSN: lsn, Windows: []*Window{w}})
	}
	beforeOps := len(c.windowLog)
	if beforeOps != 10 {
		t.Fatalf("len(windowLog) before pressure = %d, want 10", beforeOps)
	}

	// Step 1: pool pressure trims windowLog to <= part/4 and raises windowFloor
	// past 10.
	filler.Add(pool.Limit())
	c.PutPoint([]byte("trigger"), bytes.Repeat([]byte("y"), 1024), 20)
	if len(c.windowLog) >= beforeOps || len(c.windowLog) == 0 {
		t.Fatalf("after part/4 trim: len(windowLog) = %d (before=%d), want in (0, %d)", len(c.windowLog), beforeOps, beforeOps)
	}
	firstFloor := c.windowFloor
	if firstFloor <= 10 {
		t.Fatalf("windowFloor = %d, want > 10 after part/4 shared pool trim", firstFloor)
	}
	if _, _, _, ok := c.PutWindowAt(sp, []commitrequest.KeyValue{kvEntry("k00", "v")}, false, 10); ok {
		t.Fatal("PutWindowAt accepted snapshot behind windowFloor after shared pool trim")
	}

	// Step 2: a protected item larger than part evicts the window item, whose
	// LSN raises the strict floor and so clears the remaining windowLog entries.
	c.PutPoint([]byte("big"), bytes.Repeat([]byte("z"), 2<<20), 20)
	if len(c.windowLog) != 0 {
		t.Fatalf("after post-eviction trim: len(windowLog) = %d, want 0", len(c.windowLog))
	}
	if c.windowFloor <= firstFloor {
		t.Fatalf("windowFloor = %d, want > %d after draining remaining windowLog", c.windowFloor, firstFloor)
	}
}

// fullPoolCache returns a cache over its part of an over-limit shared pool.
// With 4 open accounts on an 8 MiB pool, part = 2 MiB and part/4 = 512 KiB.
func fullPoolCache(t *testing.T, applied func(logentry.LSN) bool) *Cache {
	b := memlimit.NewBudget(64 << 20)
	pool := b.Caches()
	acct := b.Account(memlimit.AdjudicatorCaches)
	t.Cleanup(acct.Close)
	for range 2 {
		idle := b.Account(memlimit.AdjudicatorCaches)
		t.Cleanup(idle.Close)
	}
	filler := b.Account(memlimit.AdjudicatorCaches)
	t.Cleanup(filler.Close)
	c := New(10, 16<<20)
	c.Share(pool, acct, applied)
	filler.Add(pool.Limit())
	return c
}

// commitWindowPuts applies ten commits at LSN 11 to 20, each putting one
// 300 KiB value into the window over sp.
func commitWindowPuts(c *Cache, sp keyspace.Span) {
	for i := range 10 {
		w := NewWindow(sp)
		w.Insert([]byte(fmt.Sprintf("k%02d", i)), bytes.Repeat([]byte("x"), 300<<10))
		c.ApplyCommit(Commit{LSN: logentry.LSN(11 + i), Windows: []*Window{w}})
	}
}

// The protected item of each put is the window itself, so no eviction raises
// the strict floor, and only the trim of the windowLog after the evictions
// can remove the entry that alone exceeds the part.
func TestSharedPoolPressureDrainsWindowLogOfProtectedWindow(t *testing.T) {
	sp := span("a", "z")
	c := fullPoolCache(t, func(logentry.LSN) bool { return true })
	c.PutWindow(sp, nil, true, 10, false)
	commitWindowPuts(c, sp)
	if held := c.Get(WindowID(sp)) != nil; !held || c.Floor() != 10 {
		t.Fatalf("window item held = %v, floor = %d, want true and 10", held, c.Floor())
	}
	if len(c.windowLog) != 0 || c.windowFloor != 20 {
		t.Fatalf("len(windowLog) = %d, windowFloor = %d, want 0 and 20", len(c.windowLog), c.windowFloor)
	}
}

func TestSharedPoolPressureKeepsUnappliedWindowLog(t *testing.T) {
	sp := span("a", "z")
	c := fullPoolCache(t, func(l logentry.LSN) bool { return l <= 10 })
	commitWindowPuts(c, sp)
	if len(c.windowLog) != 10 || c.windowFloor != 10 {
		t.Fatalf("len(windowLog) = %d, windowFloor = %d, want 10 and 10", len(c.windowLog), c.windowFloor)
	}
}

// A single put inside a complete window keeps the later keys and complete.
func TestPutWindowAtReplaysSinglePutInsideWindow(t *testing.T) {
	sp := span("a", "z")
	for _, tc := range []struct {
		name string
		key  string
		want []commitrequest.KeyValue
	}{
		{"insert", "c", []commitrequest.KeyValue{kvEntry("b", "1"), kvEntry("c", "new"), kvEntry("d", "2")}},
		{"overwrite", "b", []commitrequest.KeyValue{kvEntry("b", "new"), kvEntry("d", "2")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := New(10, 1<<20)
			w := NewWindow(sp)
			w.Insert([]byte(tc.key), []byte("new"))
			c.ApplyCommit(Commit{LSN: 11, Windows: []*Window{w}})
			base := []commitrequest.KeyValue{kvEntry("b", "1"), kvEntry("d", "2")}
			got, complete, lsn, ok := c.PutWindowAt(sp, base, true, 10)
			if !ok || !complete || lsn != 11 {
				t.Fatalf("PutWindowAt = (complete=%v, lsn=%d, ok=%v), want (true, 11, true)", complete, lsn, ok)
			}
			if !slices.EqualFunc(got, tc.want, func(a, b commitrequest.KeyValue) bool {
				return bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value)
			}) {
				t.Fatalf("PutWindowAt entries = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestPutWindowAtReplaysEscalationWithoutShrinkingWarmWindow(t *testing.T) {
	sp := keyspace.Span{Start: []byte("k"), End: []byte("l")}
	c := New(1, 1<<20)
	full := make([]commitrequest.KeyValue, 100)
	for i := range full {
		full[i] = kvEntry(fmt.Sprintf("k%03d", i), "v")
	}
	// Seed a warm 64-entry prefix at LSN 1, then append at the tail at LSN 2.
	c.PutWindow(sp, full[:64], false, 1, false)
	w := NewWindow(sp)
	w.Insert([]byte("k200"), []byte("tail"))
	c.ApplyCommit(Commit{LSN: 2, Windows: []*Window{w}})

	// Escalating read (80 entries) from LSN 1 must replay LSN 2 and install 80 entries.
	got, complete, lsn, ok := c.PutWindowAt(sp, full[:80], false, 1)
	if !ok || complete || lsn != 2 || len(got) != 80 {
		t.Fatalf("PutWindowAt(80@1) = (len=%d, complete=%v, lsn=%d, ok=%v), want (80, false, 2, true)", len(got), complete, lsn, ok)
	}
	if it := c.Get(WindowID(sp)); it == nil || len(it.Entries()) != 80 || it.LSN() != 2 {
		t.Fatalf("cached item after escalation = %+v, want 80 entries at LSN 2", it)
	}

	// A narrower read (64 entries) at the same LSN 2 (at == c.last) must not
	// shrink the cached 80-entry window.
	got, complete, lsn, ok = c.PutWindowAt(sp, full[:64], false, 2)
	if !ok || complete || lsn != 2 || len(got) != 80 {
		t.Fatalf("PutWindowAt(64@2 at last) = (len=%d, complete=%v, lsn=%d, ok=%v), want preserved (80, false, 2, true)", len(got), complete, lsn, ok)
	}
	if it := c.Get(WindowID(sp)); it == nil || len(it.Entries()) != 80 {
		t.Fatalf("cached item shrank to %v, want 80 entries", it)
	}

	// An unrelated commit at LSN 3 puts at=2 < c.last; a narrower read (64 entries)
	// taking the post-replay path must still preserve the cached 80-entry window.
	other := NewWindow(span("x", "z"))
	other.Insert([]byte("x1"), []byte("v"))
	c.ApplyCommit(Commit{LSN: 3, Windows: []*Window{other}})
	got, complete, lsn, ok = c.PutWindowAt(sp, full[:64], false, 2)
	if !ok || complete || lsn != 2 || len(got) != 80 {
		t.Fatalf("PutWindowAt(64@2 post-replay) = (len=%d, complete=%v, lsn=%d, ok=%v), want preserved (80, false, 2, true)", len(got), complete, lsn, ok)
	}
	if it := c.Get(WindowID(sp)); it == nil || len(it.Entries()) != 80 {
		t.Fatalf("cached item shrank on post-replay path to %v, want 80 entries", it)
	}
}

func TestCoalesceWindowLogKeepsLastOpAtMinKey(t *testing.T) {
	id := WindowID(span("a", "z"))
	ops := []windowOp{
		{key: []byte("c"), value: []byte("3")},
		{key: []byte("a"), value: []byte("first")},
		{key: []byte("b"), del: true},
		{key: []byte("a"), value: []byte("second")},
		{key: []byte("d"), del: true},
	}
	got := coalesceWindowLog(id, 7, ops)
	if got.truncated || got.singlePut || !bytes.Equal(got.minKey, []byte("a")) {
		t.Fatalf("coalesceWindowLog = %+v, want minKey=a, truncated=false, singlePut=false", got)
	}
	kv, ok := got.firstPut.Get()
	if !ok || !bytes.Equal(kv.Key, []byte("a")) || !bytes.Equal(kv.Value, []byte("second")) {
		t.Fatalf("firstPut = (%+v, %v), want (a, second, true)", kv, ok)
	}
	// If the last op at minKey is a deletion, firstPut must be None.
	ops = append(ops, windowOp{key: []byte("a"), del: true})
	got = coalesceWindowLog(id, 8, ops)
	if got.firstPut.IsSome() || !bytes.Equal(got.minKey, []byte("a")) {
		t.Fatalf("coalesceWindowLog with final delete = %+v, want minKey=a and no firstPut", got)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		_ = coalesceWindowLog(id, 9, ops)
	}); allocs > 2 {
		t.Fatalf("coalesceWindowLog allocs = %v, want <= 2 (no map allocation)", allocs)
	}
}
