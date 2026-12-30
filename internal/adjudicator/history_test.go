package adjudicator

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commithistory"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

// historyMetrics records the last size of the history.
type historyMetrics struct{ size int64 }

func (m *historyMetrics) TxHistorySize(bytes int64)                    { m.size = bytes }
func (m *historyMetrics) WriteStalled(time.Duration)                   {}
func (m *historyMetrics) ConsumerCounted(ids.ObjectID, ConsumerCounts) {}
func (m *historyMetrics) StreamEmitted(ids.ObjectID, uint64)           {}
func (m *historyMetrics) ScheduleSkipped(ids.ObjectID, ScheduleSkips)  {}
func (m *historyMetrics) OutboxDelivered(uint64)                       {}
func (m *historyMetrics) OutboxDiscarded(string, uint64)               {}

// checkConflictLimited verifies that h's conflict-lane eviction boundary is
// exact: an unread sentinel key reports HistoryLimit below limited and no
// abort at limited (when limited >= floor).
func checkConflictLimited(t *testing.T, h *commithistory.CommitHistory, floor, want logentry.LSN) {
	t.Helper()
	unread := points("\xff")
	if want > floor {
		if r, _, ok := h.CheckConflict(floor, want-1, unread); !ok || r != HistoryLimit {
			t.Fatalf("CheckConflict(%d, %d, unread) = (%v, %t), want HistoryLimit", floor, want-1, r, ok)
		}
	}
	if r, _, ok := h.CheckConflict(floor, max(floor, want), unread); ok {
		t.Fatalf("CheckConflict(%d, %d, unread) = (%v, %t), want clean", floor, max(floor, want), r, ok)
	}
}

// The history keeps its size within its budget: after each entry, it drops
// the oldest segments while the size is over the budget, and reports the size
// to its metric. A snapshot before a segment that the budget dropped aborts
// with HistoryLimit, also when no kept entry wrote into its reads. A snapshot
// at the dropped segment's maxLSN does not.
func TestTheHistoryKeepsItsSizeWithinItsBudget(t *testing.T) {
	m := &historyMetrics{}
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Metrics: m, MaxHistoryBytes: 10, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	reads := points("\x01z")
	check := func(what string, wantSize int64, wantLimited logentry.LSN) {
		t.Helper()
		if got := a.hist.Size(); got != wantSize || m.size != wantSize {
			t.Errorf("after %s: size=%d and the metric %d, want %d", what, got, m.size, wantSize)
		}
		checkConflictLimited(t, a.hist, 0, wantLimited)
	}
	commit(t, a, write(0, "\x01a", "\x01b"))
	check("4 bytes", 4, 0)
	commit(t, a, write(1, "\x01cdefg"))
	check("10 bytes, at the budget", 10, 0)
	if ans := commit(t, a, Request{Snapshot: 0, Reads: reads}); ans.Kind != Committed {
		t.Errorf("a snapshot before every entry at the budget got %+v, want Committed", ans)
	}
	commit(t, a, write(2, "\x01g"))
	check("12 bytes, over the budget", 8, 1)
	if ans := commit(t, a, Request{Snapshot: 0, Reads: reads}); ans.Kind != Aborted || ans.Reason != HistoryLimit || ans.LSN != 3 {
		t.Errorf("a snapshot before the segment that the budget dropped got %+v, want HistoryLimit that reads from LSN 3", ans)
	}
	if ans := commit(t, a, Request{Snapshot: 1, Reads: reads}); ans.Kind != Committed {
		t.Errorf("a snapshot at the segment that the budget dropped got %+v, want Committed", ans)
	}
	commit(t, a, write(3, "\x01hijklmnopq"))
	check("an entry of 11 bytes", 0, 4)
	if ans := commit(t, a, Request{Snapshot: 3, Reads: reads}); ans.Kind != Aborted || ans.Reason != HistoryLimit {
		t.Errorf("a snapshot before the entry over the budget by itself got %+v, want HistoryLimit", ans)
	}
}

// A request that reads nothing commits at any snapshot: before the floor of
// the history, and before an entry that the budget dropped. No entry after
// its snapshot can write into its reads. A request at the same snapshot
// that reads a key aborts.
func TestARequestThatReadsNothingCommitsBeforeTheFloorAndTheLimit(t *testing.T) {
	const floor = 5
	j := newJournal(floor)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Floor: floor, MaxHistoryBytes: 4, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	commit(t, a, write(floor, "\x01abc"))
	commit(t, a, write(floor+1, "\x01d"))
	checkConflictLimited(t, a.hist, floor, floor+1)
	for _, c := range []struct {
		snapshot logentry.LSN
		reason   commitrequest.Reason
	}{{floor - 3, BeforeFloor}, {floor, HistoryLimit}} {
		req := Request{Snapshot: c.snapshot, Writes: points("\x01e"), Mutations: puts("\x01e"), BaseCatalogVersion: ids.CatalogVersion(j.last)}
		if ans := commit(t, a, req); ans.Kind != Committed || ans.LSN == 0 {
			t.Errorf("a request at the snapshot %d that reads nothing got %+v, want an entry", c.snapshot, ans)
		}
		req.Reads = points("\x01z")
		if ans := commit(t, a, req); ans.Kind != Aborted || ans.Reason != c.reason {
			t.Errorf("a request at the snapshot %d that reads a key got %+v, want the reason %d", c.snapshot, ans, c.reason)
		}
	}
}

// TestUpdatesOfOneKeyKeepTheHistoryAtTheBytesOfTheKey writes one key in
// 100,000 entries. The history counts the key once, keeps a bounded memory,
// drops no entry at its budget, and still finds the conflict of a read at each
// snapshot before the last entry, and none at the last one. The reservation of
// the memory of the node never makes it drop an entry: a budget whose
// reservation takes every pool changes nothing.
func TestUpdatesOfOneKeyKeepTheHistoryAtTheBytesOfTheKey(t *testing.T) {
	m := &historyMetrics{}
	j := newJournal(0)
	budget := memlimit.NewBudget(64 << 20)
	pressure := budget.Account(memlimit.CommitHistory)
	pressure.Add(1 << 40)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Metrics: m, Memory: budget, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	key := Point([]byte("the-hot-key"))
	const n = 100_000
	var memory int64
	for i := range n {
		req := Request{Snapshot: logentry.LSN(i), Reads: []Range{key}, Writes: []Range{key}, Mutations: puts("v")}
		ans := commit(t, a, req)
		if ans.Kind != Committed {
			t.Fatalf("commit %d: %+v, want Committed", i, ans)
		}
		a.hist.AddApplied(ans.Ticket, req.Writes)
		memory = max(memory, a.hist.Memory())
	}
	wantSize := int64(len("the-hot-key"))
	if a.hist.Size() != wantSize || m.size != wantSize {
		t.Fatalf("history size=%d metric=%d, want %d", a.hist.Size(), m.size, wantSize)
	}
	checkConflictLimited(t, a.hist, a.floor, 0)
	if memory > 8192 {
		t.Fatalf("the memory reached %d bytes, want at most 8192", memory)
	}
	pressure.Close()
	if got := budget.Reserved(); got != a.hist.Memory() {
		t.Fatalf("the reservation holds %d bytes, want the memory of the history %d", got, a.hist.Memory())
	}
	for snap := range logentry.LSN(n) {
		if reason, _, ok := a.hist.CheckConflict(a.floor, snap, []Range{key}); !ok || reason != Conflict {
			t.Fatalf("check(%d) = (%d, %t), want a conflict", snap, reason, ok)
		}
	}
	if reason, _, ok := a.hist.CheckConflict(a.floor, n, []Range{key}); ok {
		t.Fatalf("check(%d) aborted with %d, want no conflict", n, reason)
	}
}

// TestHistoryBudget128MiBEvictionCycle exercises the default 128 MiB budget
// through a full eviction cycle, verifying byte accounting, the metric gauge,
// and tree invariants.
func TestHistoryBudget128MiBEvictionCycle(t *testing.T) {
	m := &historyMetrics{}
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Metrics: m, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	if a.hist.MaxBytes() != commithistory.MaxHistoryBytes {
		t.Fatalf("default history max=%d, want %d", a.hist.MaxBytes(), commithistory.MaxHistoryBytes)
	}

	// Each commit writes 256 point keys of 4 KiB each = 1 MiB.
	const keySize = 4096
	const keysPerCommit = 256
	const commitBytes = keySize * keysPerCommit // 1 MiB
	padding := bytes.Repeat([]byte("x"), keySize-12)

	makeBatch := func(batch int) []Range {
		rs := make([]Range, keysPerCommit)
		for i := range keysPerCommit {
			k := make([]byte, 0, keySize)
			k = fmt.Appendf(k, "%06d:%05d", batch, i)
			k = append(k, padding...)
			rs[i] = Point(k)
		}
		return rs
	}

	var firstKey Range
	const segBytes = commithistory.MaxHistoryBytes / 16
	const segCommits = segBytes / commitBytes // 8 commits per 8 MiB segment
	for batch := 1; batch <= 135; batch++ {
		ws := makeBatch(batch)
		if batch == 1 {
			firstKey = ws[0]
		}
		ans := commit(t, a, Request{
			Snapshot:           j.last,
			Writes:             ws,
			Mutations:          puts("w"),
			BaseCatalogVersion: ids.CatalogVersion(j.last),
		})
		if ans.Kind != Committed {
			t.Fatalf("batch %d got %+v, want Committed", batch, ans)
		}
		a.hist.AddApplied(ans.Ticket, ws)
		var wantSize int64
		var wantLimited logentry.LSN
		if batch <= 128 {
			wantSize = int64(batch) * commitBytes
			wantLimited = 0
		} else {
			// Crossing 128 MiB drops segment 0 (8 MiB = 8 commits, maxLSN=8).
			wantSize = int64(batch-segCommits) * commitBytes
			wantLimited = segCommits
		}
		if a.hist.Size() != wantSize || m.size != wantSize {
			t.Fatalf("batch %d: size=%d metric=%d, want %d", batch, a.hist.Size(), m.size, wantSize)
		}
		if batch > 128 && (wantSize < 15*segBytes || wantSize > commithistory.MaxHistoryBytes) {
			t.Fatalf("batch %d: retained size=%d outside [%d, %d]", batch, wantSize, 15*segBytes, commithistory.MaxHistoryBytes)
		}
		checkConflictLimited(t, a.hist, 0, wantLimited)
	}
	if err := a.hist.CheckInvariants(); err != nil {
		t.Fatal(err)
	}

	if ans := commit(t, a, Request{Snapshot: segCommits - 1, Reads: []Range{firstKey}}); ans.Kind != Aborted || ans.Reason != HistoryLimit {
		t.Fatalf("snapshot before evicted segment maxLSN %d got %+v, want HistoryLimit", segCommits, ans)
	}
	if ans := commit(t, a, Request{Snapshot: segCommits, Reads: []Range{firstKey}}); ans.Kind != Committed {
		t.Fatalf("snapshot at evicted segment maxLSN %d reading evicted key got %+v, want Committed", segCommits, ans)
	}
}

// TestAdjudicatorValidationZeroAllocs verifies that Adjudicator.Commit
// performs zero allocations on the validation path for read-only commits and
// conflict aborts.
func TestAdjudicatorValidationZeroAllocs(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	for i := 1; i <= 200; i++ {
		k := fmt.Appendf(nil, "p/%06d", i)
		commit(t, a, Request{Snapshot: j.last, Writes: []Range{Point(k)}, Mutations: puts("w"), BaseCatalogVersion: ids.CatalogVersion(j.last)})
	}
	ctx := t.Context()
	missReq := Request{Snapshot: 0, Reads: []Range{Point([]byte("p/000100x"))}}
	hitReq := Request{Snapshot: 0, Reads: []Range{Point([]byte("p/000100x")), Point([]byte("p/000100"))}}
	if ans, err := a.Commit(ctx, missReq); err != nil || ans.Kind != Committed {
		t.Fatalf("missReq got (%+v, %v), want Committed", ans, err)
	}
	if ans, err := a.Commit(ctx, hitReq); err != nil || ans.Kind != Aborted || ans.Reason != Conflict || ans.Read != 1 {
		t.Fatalf("hitReq got (%+v, %v), want Conflict on read 1", ans, err)
	}
	if allocs := testing.AllocsPerRun(100, func() { _, _ = a.Commit(ctx, missReq) }); allocs != 0 {
		t.Errorf("Adjudicator.Commit(read-only miss) allocated %v objects, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() { _, _ = a.Commit(ctx, hitReq) }); allocs != 0 {
		t.Errorf("Adjudicator.Commit(conflict abort) allocated %v objects, want 0", allocs)
	}
}
