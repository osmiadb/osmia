package adjudicator

import (
	"bytes"
	"slices"
	"sort"
	"sync"
	"unsafe"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

// maxHistoryBytes is the budget of the history, for one shard: the bytes of
// the write ranges of its entries, counted as rangeSize counts them.
const maxHistoryBytes = 128 << 20

// history is the history of the entries that the Adjudicator appended: a FIFO
// eviction queue of entries ordered by LSN paired with two maxLSN-augmented
// Interval B-Trees. Separating single-key point writes ([k, k\x00)) from wide
// spans prevents an old wide DeleteRange (lsn <= snapshot) from inflating
// maxEnd on internal nodes that hold newer point writes.
//
// Each tree deduplicates identical (Lower, Upper) intervals by storing only
// the highest live LSN. On FIFO eviction of an entry, an interval is deleted
// from its tree only when its stored LSN still equals the evicted entry's LSN.
//
// A write of a range that the tree holds supersedes the write of the older
// entry: the older entry no longer counts the range in its size, and an
// entry whose ranges are all superseded is dead. A dead entry counts no
// byte, and its eviction drops nothing that a check needs, so it does not
// move limited. The queue drops the dead entries when they are more than
// half of it. So a key that many entries write counts once in size, and
// holds one live entry of the queue.
//
// The history starts empty, with its floor at the last entry before the term.
// After each entry, it drops its oldest entries while their ranges have more
// bytes than its budget. The budget alone decides what it keeps: the memory
// of the node does not. Only the holder of the token of serial uses it.
type history struct {
	// entries is a circular FIFO queue of entries, ordered by LSN. dead
	// is the number of its dead entries.
	entries []fifoEntry
	head    int
	count   int
	dead    int
	// points indexes live single-key writes ([k, k\x00)).
	points intervalTree
	// spans indexes live non-point write ranges.
	spans intervalTree
	// floor is the LSN of the last entry before the term. The history knows
	// the writes of each entry after floor that it did not drop.
	floor logentry.LSN
	// limited is the LSN of the last entry that the history dropped at its
	// budget, or 0 when it dropped none.
	limited logentry.LSN
	// size is the sum of the sizes of live entries.
	size int64
	// max is the budget of size.
	max int64
	// retained is the bytes of the ranges that the writes of the entries
	// of the queue hold, and ranges their number. A live entry keeps the
	// ranges that a later entry superseded until its eviction.
	retained, ranges int64
	// mem holds the memory of the history in the budget of the node, as a
	// reservation, or is nil.
	mem *memlimit.Account
}

// fifoEntry is one entry in the FIFO eviction queue.
type fifoEntry struct {
	lsn logentry.LSN
	// writes are the ranges that the entry wrote, or nil when the entry is
	// dead.
	writes []keyRange
	// size is the bytes of the ranges of the entry that no later entry
	// superseded, and live their number.
	size int64
	live int
}

// add adds the entry at lsn, which wrote writes. lsn is after the LSN of
// every entry of h. Then add drops the oldest entries while the size of h is
// over its budget.
func (h *history) add(lsn logentry.LSN, writes []commitrequest.Range) {
	defer h.charge()
	var total int64
	for _, w := range writes {
		if r := keyRangeOf(w); !empty(r) {
			total += rangeSize(r)
		}
	}
	if total > h.max {
		h.clear()
		h.limited = lsn
		return
	}
	var e fifoEntry
	for _, w := range writes {
		r := keyRangeOf(w)
		if empty(r) {
			continue
		}
		t := &h.spans
		if point(r) {
			t = &h.points
		}
		prev, found := t.upsert(r, lsn)
		if found && prev == lsn {
			// The entry writes the range twice.
			continue
		}
		if e.writes == nil {
			e.writes = make([]keyRange, 0, len(writes))
		}
		n := rangeSize(r)
		e.writes = append(e.writes, r)
		e.size += n
		e.live++
		if found {
			h.supersede(prev, n)
		}
	}
	if e.live == 0 {
		return
	}
	e.lsn = lsn
	h.pushEntry(e)
	h.size += e.size
	h.retained += e.size
	h.ranges += int64(len(e.writes))
	for h.size > h.max && h.count > 0 {
		evicted := h.popEntry()
		if evicted.live == 0 {
			h.dead--
			continue
		}
		h.size -= evicted.size
		h.limited = evicted.lsn
		h.release(evicted.writes)
		for _, r := range evicted.writes {
			if point(r) {
				h.points.deleteIfLSN(r, evicted.lsn)
			} else {
				h.spans.deleteIfLSN(r, evicted.lsn)
			}
		}
	}
	if h.dead > max(h.count/2, minCompact) {
		h.compact()
	}
}

// minCompact is the number of dead entries that the queue keeps at the
// least before it drops them, so that a small queue does not copy itself at
// each entry.
const minCompact = 16

// supersede takes the range of n bytes that a later entry wrote again out of
// the size of the entry at lsn, which holds it. The entry is dead when it
// has no range left, and lets go of its writes.
func (h *history) supersede(lsn logentry.LSN, n int64) {
	i := sort.Search(h.count, func(i int) bool { return h.at(i).lsn >= lsn })
	e := h.at(i)
	e.size -= n
	e.live--
	h.size -= n
	if e.live == 0 {
		h.release(e.writes)
		e.writes = nil
		h.dead++
	}
}

// at returns the i-th entry of the queue, from its oldest.
func (h *history) at(i int) *fifoEntry {
	return &h.entries[(h.head+i)%len(h.entries)]
}

// release takes the ranges ws, which the queue lets go of, out of retained
// and ranges.
func (h *history) release(ws []keyRange) {
	for _, r := range ws {
		h.retained -= rangeSize(r)
	}
	h.ranges -= int64(len(ws))
}

// compact drops the dead entries of the queue.
func (h *history) compact() {
	buf := make([]fifoEntry, max(16, 2*(h.count-h.dead)))
	n := 0
	for i := range h.count {
		if e := h.at(i); e.live > 0 {
			buf[n] = *e
			n++
		}
	}
	h.entries, h.head, h.count, h.dead = buf, 0, n, 0
}

// The bytes of the memory of the history apart from the bytes of the keys:
// an entry of the queue, a range that an entry holds, and an item of a tree,
// whose nodes are at least half full.
const (
	entryBytes    = int64(unsafe.Sizeof(fifoEntry{}))
	keyRangeBytes = int64(unsafe.Sizeof(keyRange{}))
	treeItemBytes = 2 * int64(unsafe.Sizeof(intervalItem{}))
)

// memory returns the memory that h holds: the keys of the ranges of the
// queue, the queue, and the items of the trees. The keys of an item of a tree
// are the keys of a range of the queue.
func (h *history) memory() int64 {
	items := int64(h.points.count + h.spans.count)
	return h.retained + int64(len(h.entries))*entryBytes + h.ranges*keyRangeBytes + items*treeItemBytes
}

// charge sets the memory of h in its reservation.
func (h *history) charge() { h.mem.Set(h.memory()) }

func (h *history) clear() {
	h.entries = nil
	h.head = 0
	h.count = 0
	h.dead = 0
	h.points = intervalTree{}
	h.spans = intervalTree{}
	h.size = 0
	h.retained, h.ranges = 0, 0
}

func (h *history) pushEntry(e fifoEntry) {
	if h.count == len(h.entries) {
		newCap := max(16, len(h.entries)*2)
		buf := make([]fifoEntry, newCap)
		if h.count > 0 {
			n := copy(buf, h.entries[h.head:])
			copy(buf[n:], h.entries[:h.head])
		}
		h.entries = buf
		h.head = 0
	}
	idx := (h.head + h.count) % len(h.entries)
	h.entries[idx] = e
	h.count++
}

func (h *history) popEntry() fifoEntry {
	e := h.entries[h.head]
	h.entries[h.head] = fifoEntry{}
	h.head = (h.head + 1) % len(h.entries)
	h.count--
	if h.count == 0 {
		h.head = 0
		if len(h.entries) > 64 {
			h.entries = nil
		}
	} else if len(h.entries) > 64 && h.count*4 < len(h.entries) {
		newCap := max(64, len(h.entries)/2)
		buf := make([]fifoEntry, newCap)
		if h.head+h.count <= len(h.entries) {
			copy(buf, h.entries[h.head:h.head+h.count])
		} else {
			n := copy(buf, h.entries[h.head:])
			copy(buf[n:], h.entries[:h.count-n])
		}
		h.entries = buf
		h.head = 0
	}
	return e
}

// overlapsAfter reports whether any live write range committed after snapshot
// overlaps the read r. A reverse bitmap read is overlapped only by a write of
// one of its keys.
func (h *history) overlapsAfter(r commitrequest.Range, snapshot logentry.LSN) bool {
	return h.overlapsAfterVisits(r, snapshot, nil)
}

// overlapsAfterWithVisits behaves like overlapsAfter and also returns the
// total number of B-Tree nodes visited across both trees.
func (h *history) overlapsAfterWithVisits(r commitrequest.Range, snapshot logentry.LSN) (bool, int) {
	var visits int
	ok := h.overlapsAfterVisits(r, snapshot, &visits)
	return ok, visits
}

// overlapsAfterVisits behaves like overlapsAfter, and adds the number of the
// visited nodes to *visits when visits is not nil.
func (h *history) overlapsAfterVisits(r commitrequest.Range, snapshot logentry.LSN, visits *int) bool {
	if r.ReverseRows != nil {
		return h.reverseOverlapsAfter(r, snapshot, visits)
	}
	k := keyRangeOf(r)
	if empty(k) {
		return false
	}
	return h.points.overlapsAfterVisits(k, snapshot, visits) || h.spans.overlapsAfterVisits(k, snapshot, visits)
}

// reverseOverlapsAfter reports whether a live write committed after snapshot
// wrote a reverse key of one of the rows of the reverse bitmap read r: a
// point write of the key of one of the rows, or a range write that holds the
// key of one of them. Lower and Upper of r hold every key of the rows, so
// only the writes that overlap them can hold one, and each key in them
// begins with the reverse prefix of r.
func (h *history) reverseOverlapsAfter(r commitrequest.Range, snapshot logentry.LSN, visits *int) bool {
	prefix, rows := r.ReversePrefix, r.ReverseRows
	point := func(key []byte) bool {
		rowID, ok := tablekey.DecodeBitmapReverseSuffix(key[len(prefix):])
		return ok && rows.Contains(uint64(rowID))
	}
	if h.points.anyPointInRangeAfter(r.Lower, r.Upper, snapshot, point, visits) {
		return true
	}
	return h.spans.anyOverlapAfter(keyRangeOf(r), snapshot, func(w keyRange) bool {
		lo, hi, ok := tablekey.BitmapReverseRowRange(prefix, w.Lower, w.Upper)
		return ok && rows.HasAnyInRange(uint64(lo), uint64(hi))
	}, visits)
}

// check returns the reason of the abort of a request that read reads on the
// state at snapshot, the index in reads of the earliest conflicting read for
// Conflict, and false when the request does not abort. A request that reads
// nothing never aborts: no entry after its snapshot can write into its
// reads, whatever the floor and the dropped entries of the history.
func (h *history) check(snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	if len(reads) == 0 {
		return 0, 0, false
	}
	if snapshot < h.floor {
		return commitrequest.BeforeFloor, 0, true
	}
	if snapshot < h.limited {
		return commitrequest.HistoryLimit, 0, true
	}
	for i, r := range reads {
		if h.overlapsAfter(r, snapshot) {
			return commitrequest.Conflict, i, true
		}
	}
	return 0, 0, false
}

// CommitHistory is a thread-safe bounded conflict history over the
// maxLSN-augmented Interval B-Tree. The node keeps one of the writes of the
// SHARED tables that the Global Shard applies, so that it checks the reads
// of the SHARED tables of a Tenant Shard locally, without 2PC.
type CommitHistory struct {
	mu sync.RWMutex
	h  history
}

// NewCommitHistory returns an empty CommitHistory whose continuous-apply
// floor is floor, bounded at the 128 MiB per-shard history budget.
func NewCommitHistory(floor logentry.LSN) *CommitHistory {
	return NewCommitHistoryWithBudget(floor, maxHistoryBytes)
}

// NewCommitHistoryWithBudget returns an empty CommitHistory with floor and
// byte budget maxBytes (defaulting to maxHistoryBytes when maxBytes <= 0).
func NewCommitHistoryWithBudget(floor logentry.LSN, maxBytes int64) *CommitHistory {
	if maxBytes <= 0 {
		maxBytes = maxHistoryBytes
	}
	return &CommitHistory{h: history{floor: floor, max: maxBytes}}
}

// Add records the non-empty write ranges of the entry at lsn, evicting the
// oldest entries when the history exceeds its byte budget.
func (c *CommitHistory) Add(lsn logentry.LSN, writes []commitrequest.Range) {
	if len(writes) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if lsn <= c.h.floor {
		return
	}
	c.h.add(lsn, writes)
}

// ResetFloor clears the history and sets its continuous-apply floor to floor.
// Snapshots taken before floor abort with BeforeFloor.
func (c *CommitHistory) ResetFloor(floor logentry.LSN) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.h.clear()
	c.h.floor = floor
	c.h.limited = 0
	c.h.charge()
}

// Reserve makes the Account a hold the memory of c, as a reservation of the
// budget of the node, from now on. The memory of the node never makes c drop
// an entry.
func (c *CommitHistory) Reserve(a *memlimit.Account) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.h.mem = a
	c.h.charge()
}

// Check checks reads taken at snapshot against committed writes after
// snapshot. It returns the abort reason, the index in reads of the earliest
// conflicting read for Conflict, and true when the request must abort. The
// history keeps the last LSN of each range only, so a write after any later
// LSN counts too: a check of the writes in (snapshot, to] gets a conflict
// also for a write after to.
func (c *CommitHistory) Check(snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.h.check(snapshot, reads)
}

// Size returns the current tracked bytes in c.
func (c *CommitHistory) Size() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.h.size
}

// Floor returns the current continuous-apply floor LSN of c.
func (c *CommitHistory) Floor() logentry.LSN {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.h.floor
}

// keyRangeOf returns the keys of r: its two ends.
func keyRangeOf(r commitrequest.Range) keyRange { return keyRange{Lower: r.Lower, Upper: r.Upper} }

// point reports whether r is the range of the key Lower alone.
func point(r keyRange) bool {
	n := len(r.Lower)
	return len(r.Upper) == n+1 && r.Upper[n] == 0 && bytes.Equal(r.Upper[:n], r.Lower)
}

// empty reports whether r holds no key.
func empty(r keyRange) bool {
	return r.Upper != nil && bytes.Compare(r.Lower, r.Upper) >= 0
}

// rangeSize returns the bytes that r counts in the history: the bytes of the
// key of a point, and the bytes of both ends of another range.
func rangeSize(r keyRange) int64 {
	if point(r) {
		return int64(len(r.Lower))
	}
	return int64(len(r.Lower) + len(r.Upper))
}

// rangeSet holds ranges in the order of their first keys, so that a check
// finds the ranges that overlap a range with a binary search. A set does not
// change after newRangeSet returns it.
type rangeSet struct {
	ranges []commitrequest.Range
	// reach holds, for each i, the largest Upper of ranges[:i+1], and nil
	// when one of them has no Upper. A range that starts before the end of
	// ranges[i] overlaps one of ranges[:i+1] when it ends after reach[i].
	reach [][]byte
	// size is the sum of the sizes of the ranges.
	size int64
}

// newRangeSet returns the set of ranges. It leaves out the ranges that hold
// no key. It does not change ranges.
func newRangeSet(ranges []commitrequest.Range) *rangeSet {
	sorted := make([]commitrequest.Range, 0, len(ranges))
	var size int64
	for _, r := range ranges {
		if k := keyRangeOf(r); !empty(k) {
			sorted = append(sorted, r)
			size += rangeSize(k)
		}
	}
	slices.SortFunc(sorted, func(a, b commitrequest.Range) int { return bytes.Compare(a.Lower, b.Lower) })
	reach := make([][]byte, len(sorted))
	var last []byte
	for i, r := range sorted {
		if i == 0 || (last != nil && (r.Upper == nil || bytes.Compare(r.Upper, last) > 0)) {
			last = r.Upper
		}
		reach[i] = last
	}
	return &rangeSet{ranges: sorted, reach: reach, size: size}
}

// overlaps reports whether a range of s overlaps a range of o. It searches
// the ranges of the smaller set in the larger one.
func (s *rangeSet) overlaps(o *rangeSet) bool {
	small, large := s, o
	if len(small.ranges) > len(large.ranges) {
		small, large = large, small
	}
	if len(small.ranges) == 0 {
		return false
	}
	return slices.ContainsFunc(small.ranges, large.holds)
}

// holds reports whether r overlaps a range of s.
func (s *rangeSet) holds(r commitrequest.Range) bool {
	// i is the number of the ranges that start before the end of r.
	i := len(s.ranges)
	if r.Upper != nil {
		i = sort.Search(len(s.ranges), func(i int) bool { return bytes.Compare(s.ranges[i].Lower, r.Upper) >= 0 })
	}
	if i == 0 {
		return false
	}
	reach := s.reach[i-1]
	return reach == nil || bytes.Compare(reach, r.Lower) > 0
}
