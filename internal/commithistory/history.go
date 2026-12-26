// Package commithistory implements the thread-safe, bounded write history
// shared by leader OCC validation, post-apply Watch invalidation, and
// non-conflicting backfill overlap detection.
//
// Invariants:
//   - conflict holds applied writes declared for OCC conflict checks; both
//     CheckConflict and CheckWatch inspect it.
//   - watchOnly holds applied writes absent from the leader's declared conflict
//     write set (for example, external catalog sync updates and replica
//     entries); only CheckWatch inspects it.
//   - pending holds unapplied leader-term conflict writes matched to applied
//     entries by exact logentry.Ticket (term, lsn); only CheckConflict inspects
//     it, and uncommitted entries never leak to CheckWatch.
//   - backfill holds applied non-conflicting backfill writes; only the
//     RowOriginWrites BuildAgain check inspects it (never CheckConflict for
//     Reads/RebuildReads and never CheckWatch).
//   - pendingBackfill holds unapplied leader-term backfill writes matched to
//     applied entries by exact logentry.Ticket (term, lsn); only the
//     RowOriginWrites BuildAgain check inspects it.
//   - The sum of live bytes across all five lanes never exceeds max.
//   - Evicting from conflict raises both conflict.limited and watchOnly.limited;
//     evicting from watchOnly raises only watchOnly.limited; evicting from
//     pending raises only conflict.limited; evicting from backfill or
//     pendingBackfill raises only backfill.limited.
//   - Pending entries are never superseded inside pending or pendingBackfill:
//     each keeps its writes slice and retained byte count in the combined
//     budget until dropThrough, dropTerm, or eviction, while the interval trees
//     still index the highest live LSN per range. AddApplied therefore always
//     moves a matching entry's writes into conflict or backfill even when a
//     later pending entry wrote the same range and is later replaced on
//     failover.
//   - Every owner of a CommitHistory must feed AddApplied (and DropTermPending
//     or ResetWatchFloor when a term ends or a snapshot is installed) so
//     pending lanes drain into the applied lanes instead of accumulating for
//     the term.
//   - Each lane pairs a bounded FIFO eviction queue with two maxLSN-augmented
//     Interval B-Trees (one for single-key writes and one for general ranges)
//     that deduplicate identical ranges by storing the highest live LSN, prune
//     subtrees by maxLSN and interval bounds in O(1), and validate request
//     reads in index order with zero heap allocations. In applied lanes (and
//     direct Add/AddBackfill), a write of a range that a tree already holds
//     supersedes the older write: the history counts each range once, in the
//     last entry that wrote it, so a hot key does not fill the budget, and the
//     queue drops entries whose ranges are all superseded without moving the
//     limit of the history.
//   - SetSizeObserver registers a leaf callback invoked with Size() whenever
//     a mutation changes the combined live byte count across lanes.
//   - The package performs no map iteration, wall-clock read, or randomness, so
//     all behavior is deterministic.
package commithistory

import (
	"fmt"
	"sort"
	"sync"
	"unsafe"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/keyrange"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// MaxHistoryBytes is the default combined budget of the history for one shard
// across conflict, watch-only, pending, backfill, and pending-backfill lanes,
// counted as keyrange.Range.Size counts ranges.
const MaxHistoryBytes = 128 << 20

// appliedTailCap bounds the ring buffer of recently applied Tickets used to
// match an apply-before-RecordPending interleaving under the same term.
const appliedTailCap = 64

// WatchHistoryResult classifies a Watch gap check against applied history.
type WatchHistoryResult uint8

const (
	// WatchHistoryClean reports that no applied write after snapshot overlapped
	// any watched read range and history covers the full gap.
	WatchHistoryClean WatchHistoryResult = iota
	// WatchHistoryChanged reports that at least one applied write after snapshot
	// overlapped a watched read range.
	WatchHistoryChanged
	// WatchHistoryTrimmed reports that snapshot precedes the continuous-apply
	// watch floor or an entry evicted from either applied lane.
	WatchHistoryTrimmed
)

// history is a FIFO eviction queue of entries ordered by LSN paired with two
// maxLSN-augmented Interval B-Trees. Separating single-key point writes
// ([k, k\x00)) from wide spans prevents an old wide DeleteRange
// (lsn <= snapshot) from inflating maxEnd on internal nodes that hold newer
// point writes.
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
// half of it.
type history struct {
	// entries is a circular FIFO queue of entries, ordered by LSN. dead
	// is the number of its dead entries.
	entries []fifoEntry
	head    int
	count   int
	dead    int
	// points indexes live single-key writes ([k, k\x00)).
	points keyrange.Tree
	// spans indexes live non-point write ranges.
	spans keyrange.Tree
	// floor is the continuous-apply lower bound LSN of this lane.
	floor logentry.LSN
	// limited is the LSN of the last entry dropped for budget enforcement that
	// affects checks reading this lane, or 0 when none was dropped.
	limited logentry.LSN
	// size is the sum of the sizes of live entries.
	size int64
	// retained is the bytes of the ranges that the entries of the queue hold,
	// and ranges their number. A live entry keeps superseded ranges until its
	// eviction.
	retained, ranges int64
}

// fifoEntry is one entry in the FIFO eviction queue.
type fifoEntry struct {
	lsn logentry.LSN
	// term is the leader term of a pending entry, or 0 for applied lanes.
	term logentry.Term
	// writes are the ranges that the entry wrote, or nil when dead.
	writes []keyrange.Range
	// size is the bytes of the entry's non-superseded ranges, and live their
	// count.
	size int64
	live int
}

// addNoEvict records writes at (term, lsn) into h without evicting. If lsn is
// not strictly after the queue tail (only possible during rare interleavings),
// it keeps entries sorted by LSN and never lets an older LSN supersede a newer
// one. When allowSupersede is false, older entries keep their writes and byte
// count until dropped or evicted while the interval trees still index the max
// live LSN per range.
func (h *history) addNoEvict(term logentry.Term, lsn logentry.LSN, writes []commitrequest.Range, allowSupersede bool, onAdd func(keyrange.Range)) {
	var e fifoEntry
	for _, w := range writes {
		r := keyrange.Of(w)
		if r.Empty() {
			continue
		}
		if onAdd != nil {
			onAdd(r)
		}
		h.recordRange(&e, lsn, r, len(writes), allowSupersede)
	}
	h.insertEntry(term, lsn, e)
}

func (h *history) addRangesNoEvict(term logentry.Term, lsn logentry.LSN, writes []keyrange.Range, allowSupersede bool, onAdd func(keyrange.Range)) {
	var e fifoEntry
	for _, r := range writes {
		if r.Empty() {
			continue
		}
		if onAdd != nil {
			onAdd(r)
		}
		h.recordRange(&e, lsn, r, len(writes), allowSupersede)
	}
	h.insertEntry(term, lsn, e)
}

func (h *history) recordRange(e *fifoEntry, lsn logentry.LSN, r keyrange.Range, capHint int, allowSupersede bool) {
	t := &h.spans
	if r.IsPoint() {
		t = &h.points
	}
	prev, found := t.Upsert(r, lsn)
	if found && prev >= lsn {
		return
	}
	if e.writes == nil {
		e.writes = make([]keyrange.Range, 0, capHint)
	}
	n := r.Size()
	e.writes = append(e.writes, r)
	e.size += n
	e.live++
	if found && allowSupersede {
		h.supersede(prev, n)
	}
}

func (h *history) insertEntry(term logentry.Term, lsn logentry.LSN, e fifoEntry) {
	if e.live == 0 {
		return
	}
	e.lsn = lsn
	e.term = term
	h.pushEntry(e)
	for i := h.count - 1; i > 0 && h.at(i-1).lsn > lsn; i-- {
		a, b := h.at(i-1), h.at(i)
		*a, *b = *b, *a
	}
	h.size += e.size
	h.retained += e.size
	h.ranges += int64(len(e.writes))
}

func (h *history) oldestLiveLSN() (logentry.LSN, bool) {
	for h.count > 0 {
		head := h.at(0)
		if head.live > 0 {
			return head.lsn, true
		}
		h.popEntry()
		h.dead--
	}
	return 0, false
}

func (h *history) evictOneLive() logentry.LSN {
	for h.count > 0 {
		evicted := h.popEntry()
		if evicted.live == 0 {
			h.dead--
			continue
		}
		h.size -= evicted.size
		h.release(evicted.writes)
		h.deleteTreeEntries(evicted.writes, evicted.lsn)
		return evicted.lsn
	}
	return 0
}

func (h *history) deleteTreeEntries(ws []keyrange.Range, lsn logentry.LSN) {
	for _, r := range ws {
		if r.IsPoint() {
			h.points.DeleteIfLSN(r, lsn)
		} else {
			h.spans.DeleteIfLSN(r, lsn)
		}
	}
}

func (h *history) hasExactAtLeast(r keyrange.Range, lsn logentry.LSN) bool {
	if r.Empty() {
		return true
	}
	t := &h.spans
	if r.IsPoint() {
		t = &h.points
	}
	got, ok := t.LookupLSN(r)
	return ok && got >= lsn
}

// supersedeRangeIfAtMost removes r from h when its stored live LSN is <= maxLSN.
func (h *history) supersedeRangeIfAtMost(r keyrange.Range, maxLSN logentry.LSN) {
	t := &h.spans
	if r.IsPoint() {
		t = &h.points
	}
	prev, ok := t.LookupLSN(r)
	if !ok || prev > maxLSN {
		return
	}
	if t.DeleteIfLSN(r, prev) {
		h.supersede(prev, r.Size())
	}
}

func (h *history) maybeCompact() {
	if h.dead > max(h.count/2, minCompact) {
		h.compact()
	}
}

// minCompact is the minimum number of dead entries kept before compacting so a
// small queue does not copy itself on every entry.
const minCompact = 16

// supersede takes the range of n bytes that a later entry wrote again out of
// the size of the entry at lsn, which holds it. The entry is dead when it
// has no range left, and lets go of its writes.
func (h *history) supersede(lsn logentry.LSN, n int64) {
	i := sort.Search(h.count, func(i int) bool { return h.at(i).lsn >= lsn })
	if i >= h.count {
		return
	}
	e := h.at(i)
	if e.lsn != lsn || e.live == 0 {
		return
	}
	e.size -= n
	e.live--
	h.size -= n
	if e.live == 0 {
		h.release(e.writes)
		e.writes = nil
		h.dead++
	}
}

// dropThrough removes entries with lsn <= targetLSN without bumping limited.
// If an entry with lsn == targetLSN is present and live, it is returned with
// found == true.
func (h *history) dropThrough(targetLSN logentry.LSN) (matched fifoEntry, found bool) {
	for h.count > 0 {
		head := h.at(0)
		if head.live == 0 {
			h.popEntry()
			h.dead--
			continue
		}
		if head.lsn > targetLSN {
			break
		}
		ev := h.popEntry()
		h.size -= ev.size
		h.release(ev.writes)
		h.deleteTreeEntries(ev.writes, ev.lsn)
		if ev.lsn == targetLSN {
			return ev, true
		}
	}
	return fifoEntry{}, false
}

// dropTerm removes all live entries belonging to term without bumping limited.
func (h *history) dropTerm(term logentry.Term) {
	dropped := false
	for i := range h.count {
		e := h.at(i)
		if e.live == 0 || e.term != term {
			continue
		}
		h.size -= e.size
		h.release(e.writes)
		h.deleteTreeEntries(e.writes, e.lsn)
		e.writes = nil
		e.size = 0
		e.live = 0
		h.dead++
		dropped = true
	}
	if !dropped {
		return
	}
	if h.dead == h.count {
		h.clear()
		return
	}
	h.compact()
}

// at returns the i-th entry of the queue, from its oldest.
func (h *history) at(i int) *fifoEntry {
	return &h.entries[(h.head+i)%len(h.entries)]
}

// release takes the ranges ws out of retained and ranges.
func (h *history) release(ws []keyrange.Range) {
	for _, r := range ws {
		h.retained -= r.Size()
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

// Bytes of memory held apart from key bytes: a queue entry, a retained range,
// a tree item (whose nodes are at least half full), and an applied tail entry.
const (
	entryBytes    = int64(unsafe.Sizeof(fifoEntry{}))
	keyRangeBytes = int64(unsafe.Sizeof(keyrange.Range{}))
	treeItemBytes = 2 * int64(unsafe.Sizeof(keyrange.Item{}))
	ticketBytes   = int64(unsafe.Sizeof(appliedEntry{}))
)

type appliedEntry struct {
	ticket   logentry.Ticket
	consumed bool
}

func (h *history) memory() int64 {
	items := int64(h.points.Count() + h.spans.Count())
	return h.retained + int64(len(h.entries))*entryBytes + h.ranges*keyRangeBytes + items*treeItemBytes
}

func (h *history) clear() {
	h.entries = nil
	h.head = 0
	h.count = 0
	h.dead = 0
	h.points = keyrange.Tree{}
	h.spans = keyrange.Tree{}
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
// overlaps r.
func (h *history) overlapsAfter(r commitrequest.Range, snapshot logentry.LSN) bool {
	return h.overlapsAfterVisits(r, snapshot, nil)
}

func (h *history) overlapsAfterWithVisits(r commitrequest.Range, snapshot logentry.LSN) (bool, int) {
	var visits int
	ok := h.overlapsAfterVisits(r, snapshot, &visits)
	return ok, visits
}

func (h *history) overlapsAfterVisits(r commitrequest.Range, snapshot logentry.LSN, visits *int) bool {
	if r.ReverseRows != nil {
		return h.reverseOverlapsAfter(r, snapshot, visits)
	}
	k := keyrange.Of(r)
	if k.Empty() {
		return false
	}
	return h.points.OverlapsAfterVisits(k, snapshot, visits) || h.spans.OverlapsAfterVisits(k, snapshot, visits)
}

func (h *history) reverseOverlapsAfter(r commitrequest.Range, snapshot logentry.LSN, visits *int) bool {
	prefix, rows := r.ReversePrefix, r.ReverseRows
	pt := func(key []byte) bool {
		rowID, ok := tablekey.DecodeBitmapReverseSuffix(key[len(prefix):])
		return ok && rows.Contains(uint64(rowID))
	}
	if h.points.AnyPointInRangeAfter(r.Lower, r.Upper, snapshot, pt, visits) {
		return true
	}
	return h.spans.AnyOverlapAfter(keyrange.Of(r), snapshot, func(w keyrange.Range) bool {
		lo, hi, ok := tablekey.BitmapReverseRowRange(prefix, w.Lower, w.Upper)
		return ok && rows.HasAnyInRange(uint64(lo), uint64(hi))
	}, visits)
}

// CommitHistory is a thread-safe, bounded write history shared by leader OCC
// validation, post-apply Watch invalidation, and non-conflicting backfill
// overlap detection.
type CommitHistory struct {
	mu              sync.RWMutex
	conflict        history
	watchOnly       history
	pending         history
	backfill        history
	pendingBackfill history
	max             int64
	appliedLSN      logentry.LSN
	appliedTail     []appliedEntry
	appliedHead     int
	endedTerm       logentry.Term
	mem             *memlimit.Account
	onSize          func(int64)
}

// NewCommitHistory returns an empty CommitHistory whose continuous-apply floor
// is floor, bounded at the 128 MiB per-shard history budget.
func NewCommitHistory(floor logentry.LSN) *CommitHistory {
	return NewCommitHistoryWithBudget(floor, testport.WatchHistoryBudget(MaxHistoryBytes))
}

// NewCommitHistoryWithBudget returns an empty CommitHistory with floor and
// combined byte budget maxBytes (defaulting to MaxHistoryBytes when <= 0).
func NewCommitHistoryWithBudget(floor logentry.LSN, maxBytes int64) *CommitHistory {
	if maxBytes <= 0 {
		maxBytes = MaxHistoryBytes
	}
	return &CommitHistory{
		conflict:        history{floor: floor},
		watchOnly:       history{floor: floor},
		pending:         history{floor: floor},
		backfill:        history{floor: floor},
		pendingBackfill: history{floor: floor},
		max:             maxBytes,
		appliedLSN:      floor,
	}
}

func (c *CommitHistory) totalSizeLocked() int64 {
	return c.conflict.size + c.watchOnly.size + c.pending.size + c.backfill.size + c.pendingBackfill.size
}

func (c *CommitHistory) memoryLocked() int64 {
	return c.conflict.memory() + c.watchOnly.memory() + c.pending.memory() +
		c.backfill.memory() + c.pendingBackfill.memory() +
		int64(len(c.appliedTail))*ticketBytes
}

func (c *CommitHistory) chargeLocked() {
	c.mem.Set(c.memoryLocked())
}

func (c *CommitHistory) finishMutationLocked(prev int64) {
	c.chargeLocked()
	if c.onSize != nil {
		if sz := c.totalSizeLocked(); sz != prev {
			c.onSize(sz)
		}
	}
}

func (c *CommitHistory) evictToBudgetLocked() {
	for c.totalSizeLocked() > c.max {
		var pick *history
		var pickLSN logentry.LSN
		pickKind := 0
		for kind, lane := range [6]*history{nil, &c.conflict, &c.watchOnly, &c.pending, &c.backfill, &c.pendingBackfill} {
			if lane == nil {
				continue
			}
			lsn, ok := lane.oldestLiveLSN()
			if ok && (pick == nil || lsn < pickLSN) {
				pick, pickLSN, pickKind = lane, lsn, kind
			}
		}
		if pick == nil {
			break
		}
		evLSN := pick.evictOneLive()
		switch pickKind {
		case 1:
			c.conflict.limited = max(c.conflict.limited, evLSN)
			c.watchOnly.limited = max(c.watchOnly.limited, evLSN)
		case 2:
			c.watchOnly.limited = max(c.watchOnly.limited, evLSN)
		case 3:
			c.conflict.limited = max(c.conflict.limited, evLSN)
		case 4, 5:
			c.backfill.limited = max(c.backfill.limited, evLSN)
		}
	}
	c.conflict.maybeCompact()
	c.watchOnly.maybeCompact()
	c.pending.maybeCompact()
	c.backfill.maybeCompact()
	c.pendingBackfill.maybeCompact()
}

func (c *CommitHistory) recordAppliedTicketLocked(ticket logentry.Ticket) {
	entry := appliedEntry{ticket: ticket}
	if len(c.appliedTail) < appliedTailCap {
		c.appliedTail = append(c.appliedTail, entry)
		return
	}
	c.appliedTail[c.appliedHead] = entry
	c.appliedHead = (c.appliedHead + 1) % appliedTailCap
}

func (c *CommitHistory) consumeAppliedTicketLocked(ticket logentry.Ticket) bool {
	for i := range c.appliedTail {
		if c.appliedTail[i].ticket == ticket {
			if c.appliedTail[i].consumed {
				return false
			}
			c.appliedTail[i].consumed = true
			return true
		}
	}
	return false
}

// RecordPending records the leader's conflict write ranges for an appended
// entry identified by ticket.
func (c *CommitHistory) RecordPending(ticket logentry.Ticket, conflictWrites []commitrequest.Range) {
	c.RecordPendingWithBackfill(ticket, conflictWrites, nil)
}

// RecordPendingWithBackfill records the leader's conflict and non-conflicting
// backfill write ranges for an appended entry identified by ticket. If the
// entry was already applied with the exact same (term, lsn) Ticket, conflict
// writes move into conflict (superseding watchOnly) and backfill writes move
// into backfill (leaving watchOnly intact). If a different entry won that LSN,
// or if ticket belongs to an already-ended term, the writes are dropped.
//
// While the active term holds the owner's serial token across Append and
// RecordPendingWithBackfill, no later entry of that term can be appended (or
// applied) until this call returns; more than appliedTailCap later applies
// before it is therefore unreachable for the active term, and an ended term
// exits early via endedTerm. If an entry with lsn <= appliedLSN is nonetheless
// absent from a full appliedTail and precedes the ring's oldest LSN, it fails
// closed by raising conflict.limited (and backfill.limited when backfillWrites
// is non-empty) to at least lsn.
func (c *CommitHistory) RecordPendingWithBackfill(ticket logentry.Ticket, conflictWrites, backfillWrites []commitrequest.Range) {
	if ticket.IsZero() || ticket.LSN() == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.finishMutationLocked(c.totalSizeLocked())
	if ticket.Term() != 0 && ticket.Term() <= c.endedTerm {
		return
	}
	lsn := ticket.LSN()
	if lsn <= c.appliedLSN {
		if !c.consumeAppliedTicketLocked(ticket) {
			if len(c.appliedTail) == appliedTailCap && lsn < c.appliedTail[c.appliedHead].ticket.LSN() {
				c.conflict.limited = max(c.conflict.limited, lsn)
				if len(backfillWrites) > 0 {
					c.backfill.limited = max(c.backfill.limited, lsn)
				}
			}
			return
		}
		if len(conflictWrites) == 0 && len(backfillWrites) == 0 {
			return
		}
		if len(conflictWrites) > 0 {
			c.conflict.addNoEvict(0, lsn, conflictWrites, true, func(r keyrange.Range) {
				c.watchOnly.supersedeRangeIfAtMost(r, lsn)
			})
		}
		if len(backfillWrites) > 0 {
			c.backfill.addNoEvict(0, lsn, backfillWrites, true, nil)
		}
		c.evictToBudgetLocked()
		return
	}
	if len(conflictWrites) == 0 && len(backfillWrites) == 0 {
		return
	}
	if len(conflictWrites) > 0 {
		c.pending.addNoEvict(ticket.Term(), lsn, conflictWrites, false, nil)
	}
	if len(backfillWrites) > 0 {
		c.pendingBackfill.addNoEvict(ticket.Term(), lsn, backfillWrites, false, nil)
	}
	c.evictToBudgetLocked()
}

// AddApplied records an applied entry after the State Machine published its
// view. It matches any pending entry by exact (term, lsn) Ticket: matching
// pending conflict writes move into conflict, matching pending backfill writes
// move into backfill, and remaining watchWrites enter watchOnly; unmatched or
// different-term entries insert watchWrites into watchOnly only.
func (c *CommitHistory) AddApplied(ticket logentry.Ticket, watchWrites []commitrequest.Range) {
	lsn := ticket.LSN()
	if lsn == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.finishMutationLocked(c.totalSizeLocked())
	if lsn <= c.watchOnly.floor || lsn <= c.appliedLSN {
		return
	}
	c.appliedLSN = lsn
	c.recordAppliedTicketLocked(ticket)

	if ev, found := c.pending.dropThrough(lsn); found && ev.term == ticket.Term() {
		c.conflict.addRangesNoEvict(0, lsn, ev.writes, true, func(r keyrange.Range) {
			c.watchOnly.supersedeRangeIfAtMost(r, lsn)
		})
	}
	if ev, found := c.pendingBackfill.dropThrough(lsn); found && ev.term == ticket.Term() {
		c.backfill.addRangesNoEvict(0, lsn, ev.writes, true, nil)
	}
	if len(watchWrites) > 0 {
		var watchOnly []commitrequest.Range
		for _, w := range watchWrites {
			r := keyrange.Of(w)
			if r.Empty() || c.conflict.hasExactAtLeast(r, lsn) {
				continue
			}
			watchOnly = append(watchOnly, w)
		}
		if len(watchOnly) > 0 {
			c.watchOnly.addNoEvict(0, lsn, watchOnly, true, nil)
		}
	}
	c.evictToBudgetLocked()
}

// DropTermPending drops all unapplied pending entries of term (and ignores any
// subsequent late RecordPending for term or earlier) while preserving all
// applied conflict, backfill, and watchOnly history.
func (c *CommitHistory) DropTermPending(term logentry.Term) {
	if term == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.finishMutationLocked(c.totalSizeLocked())
	if term > c.endedTerm {
		c.endedTerm = term
	}
	c.pending.dropTerm(term)
	c.pendingBackfill.dropTerm(term)
}

// Add records the non-empty write ranges of the applied entry at lsn directly
// into the conflict lane, evicting the oldest entries across lanes when the
// combined budget is exceeded.
func (c *CommitHistory) Add(lsn logentry.LSN, writes []commitrequest.Range) {
	if len(writes) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.finishMutationLocked(c.totalSizeLocked())
	if lsn <= c.conflict.floor {
		return
	}
	if lsn > c.appliedLSN {
		c.appliedLSN = lsn
	}
	c.conflict.addNoEvict(0, lsn, writes, true, func(r keyrange.Range) {
		c.watchOnly.supersedeRangeIfAtMost(r, lsn)
	})
	c.evictToBudgetLocked()
}

// AddBackfill records the non-empty backfill write ranges of the applied entry
// at lsn directly into the backfill lane, evicting the oldest entries across
// lanes when the combined budget is exceeded.
func (c *CommitHistory) AddBackfill(lsn logentry.LSN, writes []commitrequest.Range) {
	if len(writes) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.finishMutationLocked(c.totalSizeLocked())
	if lsn <= c.backfill.floor {
		return
	}
	if lsn > c.appliedLSN {
		c.appliedLSN = lsn
	}
	c.backfill.addNoEvict(0, lsn, writes, true, nil)
	c.evictToBudgetLocked()
}

// ResetWatchFloor clears applied history and sets the continuous-apply watch
// floor to lsn on snapshot installation, dropping any pending entries at or
// before lsn while preserving pending eviction tracking above lsn.
func (c *CommitHistory) ResetWatchFloor(lsn logentry.LSN) {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.finishMutationLocked(c.totalSizeLocked())
	c.conflict.clear()
	c.watchOnly.clear()
	c.backfill.clear()
	c.watchOnly.floor = lsn
	c.watchOnly.limited = 0
	c.conflict.floor = max(c.conflict.floor, lsn)
	if c.conflict.limited <= lsn {
		c.conflict.limited = 0
	}
	c.backfill.floor = max(c.backfill.floor, lsn)
	if c.backfill.limited <= lsn {
		c.backfill.limited = 0
	}
	c.pending.dropThrough(lsn)
	c.pendingBackfill.dropThrough(lsn)
	c.appliedLSN = max(c.appliedLSN, lsn)
	c.appliedTail = nil
	c.appliedHead = 0
}

// ResetFloor clears all lanes and sets continuous-apply floors to floor.
func (c *CommitHistory) ResetFloor(floor logentry.LSN) {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.finishMutationLocked(c.totalSizeLocked())
	c.conflict.clear()
	c.watchOnly.clear()
	c.pending.clear()
	c.backfill.clear()
	c.pendingBackfill.clear()
	c.conflict.floor = floor
	c.conflict.limited = 0
	c.watchOnly.floor = floor
	c.watchOnly.limited = 0
	c.pending.floor = floor
	c.pending.limited = 0
	c.backfill.floor = floor
	c.backfill.limited = 0
	c.pendingBackfill.floor = floor
	c.pendingBackfill.limited = 0
	c.appliedLSN = floor
	c.appliedTail = nil
	c.appliedHead = 0
}

// Reserve makes the Account a hold the combined memory of c as a reservation
// in the node memory budget.
func (c *CommitHistory) Reserve(a *memlimit.Account) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.mem = a
	c.chargeLocked()
}

// SetSizeObserver installs or clears the callback invoked with Size() whenever
// a mutation changes the combined live byte count across lanes, and once
// immediately when fn is non-nil. fn is called while c holds its lock, so it
// must not block or call back into c.
func (c *CommitHistory) SetSizeObserver(fn func(int64)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onSize = fn
	if fn != nil {
		fn(c.totalSizeLocked())
	}
}

// DecideConflict evaluates OCC read conflicts (Reads after Snapshot, then
// RebuildReads after RebuildReads.Snapshot) and non-conflicting backfill
// overlaps (RowOriginWrites against backfill and pendingBackfill after
// max(Snapshot, RebuildReads.Snapshot)).
//
// Reads and RebuildReads never inspect backfill or pendingBackfill. Eviction
// of a backfill entry above max(Snapshot, RebuildReads.Snapshot) fails closed
// with BuildAgain so writers rebuild and observe the committed backfill state.
func (c *CommitHistory) DecideConflict(occFloor, appendedLSN, catalogLSN logentry.LSN, req commitrequest.Request) (commitrequest.Answer, bool) {
	if len(req.Reads) == 0 && req.RebuildReads.Empty() && len(req.RowOriginWrites) == 0 {
		return commitrequest.Answer{}, false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if r, idx, ok := c.checkConflictLocked(occFloor, req.Snapshot, req.Reads); ok {
		if r != commitrequest.Conflict {
			idx = 0
		}
		return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: r, LSN: appendedLSN, Read: idx}, true
	}
	if r, j, ok := c.checkConflictLocked(occFloor, req.RebuildReads.Snapshot, req.RebuildReads.Ranges); ok {
		if r != commitrequest.Conflict {
			return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: r, LSN: appendedLSN}, true
		}
		return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: r, LSN: appendedLSN, Read: len(req.Reads) + j}, true
	}
	if len(req.RowOriginWrites) > 0 {
		anchor := max(req.Snapshot, req.RebuildReads.Snapshot)
		if anchor < occFloor || anchor < c.backfill.floor || anchor < c.backfill.limited {
			return commitrequest.Answer{
				Kind:    commitrequest.BuildAgain,
				Catalog: max(catalogLSN, appendedLSN, occFloor, c.backfill.floor),
			}, true
		}
		for _, r := range req.RowOriginWrites {
			if c.backfill.overlapsAfter(r, anchor) || c.pendingBackfill.overlapsAfter(r, anchor) {
				return commitrequest.Answer{
					Kind:    commitrequest.BuildAgain,
					Catalog: max(catalogLSN, appendedLSN),
				}, true
			}
		}
	}
	return commitrequest.Answer{}, false
}

// CheckConflict checks reads taken at snapshot against occFloor, conflict
// floor, conflict lane evictions, and writes in conflict and pending after
// snapshot.
func (c *CommitHistory) CheckConflict(occFloor, snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	if len(reads) == 0 {
		return 0, 0, false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.checkConflictLocked(occFloor, snapshot, reads)
}

func (c *CommitHistory) checkConflictLocked(occFloor, snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	if len(reads) == 0 {
		return 0, 0, false
	}
	if snapshot < occFloor || snapshot < c.conflict.floor {
		return commitrequest.BeforeFloor, 0, true
	}
	if snapshot < c.conflict.limited {
		return commitrequest.HistoryLimit, 0, true
	}
	for i, r := range reads {
		if c.conflict.overlapsAfter(r, snapshot) || c.pending.overlapsAfter(r, snapshot) {
			return commitrequest.Conflict, i, true
		}
	}
	return 0, 0, false
}

// CheckWatch checks watched reads taken at snapshot against the continuous
// watch floor, applied-lane evictions, and applied writes in conflict and
// watchOnly after snapshot. Unapplied pending entries are never observed.
func (c *CommitHistory) CheckWatch(snapshot logentry.LSN, reads []commitrequest.Range) WatchHistoryResult {
	if len(reads) == 0 {
		return WatchHistoryClean
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if snapshot < c.watchOnly.floor || snapshot < c.watchOnly.limited {
		return WatchHistoryTrimmed
	}
	for _, r := range reads {
		if c.conflict.overlapsAfter(r, snapshot) || c.watchOnly.overlapsAfter(r, snapshot) ||
			(testport.Enabled && testport.Defect(testport.DefectWatchLeaksUnappliedAppend) && c.pending.overlapsAfter(r, snapshot)) {
			return WatchHistoryChanged
		}
	}
	return WatchHistoryClean
}

// Check checks reads taken at snapshot against the conflict and pending lanes
// using the stored conflict floor.
func (c *CommitHistory) Check(snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	return c.CheckConflict(0, snapshot, reads)
}

// Size returns the combined live byte size across conflict, watchOnly,
// pending, backfill, and pendingBackfill lanes.
func (c *CommitHistory) Size() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.totalSizeLocked()
}

// MaxBytes returns the combined byte budget configured for c.
func (c *CommitHistory) MaxBytes() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.max
}

// Memory returns the estimated memory in bytes held by c across all lanes and
// the applied ticket ring, matching the value charged to Reserve.
func (c *CommitHistory) Memory() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.memoryLocked()
}

// Floor returns the current continuous-apply conflict floor LSN of c.
func (c *CommitHistory) Floor() logentry.LSN {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conflict.floor
}

// WatchFloor returns the current continuous-apply watch floor LSN of c.
func (c *CommitHistory) WatchFloor() logentry.LSN {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.watchOnly.floor
}

// AppliedLSN returns the latest applied LSN observed by c.
func (c *CommitHistory) AppliedLSN() logentry.LSN {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.appliedLSN
}

// CheckInvariants verifies B-Tree ordering, occupancy, uniform leaf depth, and
// summary metadata invariants across all five lanes of c.
func (c *CommitHistory) CheckInvariants() error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	lanes := [5]struct {
		name string
		h    *history
	}{
		{"conflict", &c.conflict},
		{"watchOnly", &c.watchOnly},
		{"pending", &c.pending},
		{"backfill", &c.backfill},
		{"pendingBackfill", &c.pendingBackfill},
	}
	for _, lane := range lanes {
		if err := lane.h.points.CheckInvariants(); err != nil {
			return fmt.Errorf("%s points: %w", lane.name, err)
		}
		if err := lane.h.spans.CheckInvariants(); err != nil {
			return fmt.Errorf("%s spans: %w", lane.name, err)
		}
	}
	return nil
}
