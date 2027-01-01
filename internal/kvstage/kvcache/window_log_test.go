package kvcache

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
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
	if c.WindowFloor() < 2 {
		t.Fatalf("WindowFloor() = %d, want >= 2", c.WindowFloor())
	}
	if _, _, _, ok := c.PutWindowAt(sp, []commitrequest.KeyValue{kvEntry("k00", "v")}, false, 1); ok {
		t.Fatal("PutWindowAt accepted snapshot behind WindowFloor")
	}
}
