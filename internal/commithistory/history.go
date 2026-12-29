// Package commithistory implements the thread-safe, segmented, bounded write
// history shared by leader OCC validation, post-apply Watch invalidation, and
// non-conflicting backfill overlap detection.
//
// Invariants:
//   - Applied entries live in chronological segments spanning at most segSpan
//     (default 30 s monotonic) or segBytes (default 1/16 of the 128 MiB shard
//     cap). Within each segment, conflict, watchOnly, and backfill write sets
//     store point keys in an arena-backed maxLSN-augmented pointIndex (counting
//     each distinct key once per segment) and non-point intervals in a
//     maxLSN-augmented keyrange.Tree.
//   - Pending entries of the active leader term live in per-term
//     pendingSegments capped at 512 ranges. Each pendingSegment keeps its
//     undrained pendingRecord entries in a head-indexed queue drained in O(1)
//     per apply without superseding pending writes across LSNs, so failover
//     replacement of a later pending entry never loses an earlier applied
//     write's conflict or backfill ranges.
//   - appliedHeapBytes and pendingHeapBytes equal the sums of the heap bytes of
//     the applied and pending segments. Every mutation of a segment adjusts
//     its total, and a reset that discards segments zeroes it.
//   - When pendingOverlapping is false, the maxLSN of each pending segment is
//     <= the first live LSN of the next pending segment. So a drain stops at
//     the first segment whose first live LSN is past its target, because no
//     later segment holds a record at or before the target. When it is true,
//     the drain visits every pending segment.
//   - The sum of key bytes across applied segments and pending segments never
//     exceeds max (except transiently inside a mutating call before
//     evictToBudgetLocked returns).
//   - Applied segments whose newest monotonic publish time is strictly older
//     than Window (330 s) are dropped on writes and by Pool's 30 s Maintenance
//     trim task.
//   - Dropping an applied segment (by age, shard cap, or node cap) raises
//     limited on conflict, watchOnly, and backfill to max(limited, segment.maxLSN).
//   - Dropping a pending segment (by shard cap or node cap) raises limited on
//     conflict and backfill (AddApplied derives all watchOnly writes at apply time).
//   - A late pending record whose ticket is absent from a full 64-entry
//     appliedTail ring and older than the ring's oldest LSN raises limited on
//     conflict and backfill to max(limited, lsn).
//   - ResetWatchFloor and ResetFloor raise floor rather than limited.
//     DropTermPending drops unapplied entries of an ended term without raising
//     limited.
//   - Lock ordering: Pool.mu -> CommitHistory.mu -> memlimit.Account.mu;
//     SetSizeObserver callbacks run under mu and must not block or call back
//     into CommitHistory or its Pool. Read and write releases of
//     CommitHistory.mu run Pool.relieve after the release when the Pool is over
//     its limit, and Pool.mu is never held across Trim.
//   - The package performs no map iteration or randomness. Monotonic time is
//     clamped non-decreasing under mu so non-monotonic injected clocks never
//     reorder segment ages.
package commithistory

import (
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/keyrange"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// MaxHistoryBytes is the default combined shard key-byte budget across applied
// and pending segments.
const MaxHistoryBytes = 128 << 20

// SegmentSpan is the maximum monotonic span of one applied segment and the
// interval between periodic Pool trim runs.
const SegmentSpan = 30 * time.Second

// Window is the retention duration for committed history segments. It is 30 s
// longer than commitrequest.HoldMax so snapshots held within HoldMax never
// conflict due to history age.
const Window = 330 * time.Second

// Compile-time guard: Window must be at least commitrequest.HoldMax.
const _ = uint(Window - commitrequest.HoldMax)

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
	// watch floor or a dropped applied segment.
	WatchHistoryTrimmed
)

type laneBounds struct {
	floor   logentry.LSN
	limited logentry.LSN
}

type config struct {
	maxBytes   int64
	window     time.Duration
	segSpan    time.Duration
	hasSegSpan bool
	now        func() clock.Mono
}

// Option configures a CommitHistory at construction time.
type Option func(*config)

// WithBudget overrides the combined shard key-byte budget. Values <= 0 use
// MaxHistoryBytes.
func WithBudget(maxBytes int64) Option {
	return func(cfg *config) {
		cfg.maxBytes = maxBytes
	}
}

// WithWindow overrides the retention window for applied segments. Values <= 0
// use Window.
func WithWindow(d time.Duration) Option {
	return func(cfg *config) {
		cfg.window = d
	}
}

// WithSegmentSpan overrides the monotonic span limit of each segment. Values
// <= 0 use SegmentSpan (or min(SegmentSpan, window/11) when WithWindow is set).
func WithSegmentSpan(d time.Duration) Option {
	return func(cfg *config) {
		if d > 0 {
			cfg.segSpan = d
			cfg.hasSegSpan = true
		}
	}
}

// WithClock overrides the monotonic clock source read under CommitHistory.mu.
// Pool.Add replaces the member's clock with the pool's monotonic clock and
// rebases any already-recorded timestamps onto it.
func WithClock(now func() clock.Mono) Option {
	return func(cfg *config) {
		if now != nil {
			cfg.now = now
		}
	}
}

// CommitHistory is a thread-safe, segmented, bounded write history shared by
// leader OCC validation, post-apply Watch invalidation, and non-conflicting
// backfill overlap detection.
type CommitHistory struct {
	mu                 historyMutex
	segments           []segment
	pending            []pendingSegment
	conflict           laneBounds
	watchOnly          laneBounds
	backfill           laneBounds
	appliedKeyBytes    int64
	pendingKeyBytes    int64
	appliedHeapBytes   int64
	pendingHeapBytes   int64
	pendingOverlapping bool
	max                int64
	segBytes           int64
	window             time.Duration
	segSpan            time.Duration
	clock              func() clock.Mono
	hasNow             bool
	lastNow            clock.Mono
	appliedLSN         logentry.LSN
	appliedTail        []appliedEntry
	appliedHead        int
	endedTerm          logentry.Term
	mem                *memlimit.Account
	countedBytes       atomic.Int64
	hasDroppable       atomic.Bool
	onSize             func(int64)
}

// NewCommitHistory returns an empty CommitHistory whose continuous-apply floor
// is floor, configured with MaxHistoryBytes and Window (both overridable by
// testport in test-only builds), SegmentSpan, and clock.Real.MonoNow unless
// opts override them. Pool.Add switches the member to the pool's monotonic
// clock and rebases any already-recorded timestamps onto it.
func NewCommitHistory(floor logentry.LSN, opts ...Option) *CommitHistory {
	window := Window
	if w := historyWindowOverride(); w > 0 {
		window = w
	}
	cfg := config{
		maxBytes: testport.WatchHistoryBudget(MaxHistoryBytes),
		window:   window,
		segSpan:  SegmentSpan,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.now == nil {
		cfg.now = clock.Real{}.MonoNow
	}
	if cfg.maxBytes <= 0 {
		cfg.maxBytes = MaxHistoryBytes
	}
	if cfg.window <= 0 {
		cfg.window = Window
	}
	if !cfg.hasSegSpan {
		cfg.segSpan = min(SegmentSpan, max(time.Nanosecond, cfg.window/11))
	}
	return &CommitHistory{
		conflict:   laneBounds{floor: floor},
		watchOnly:  laneBounds{floor: floor},
		backfill:   laneBounds{floor: floor},
		max:        cfg.maxBytes,
		segBytes:   max(1, cfg.maxBytes/16),
		window:     cfg.window,
		segSpan:    cfg.segSpan,
		clock:      cfg.now,
		appliedLSN: floor,
	}
}

// NewCommitHistoryWithBudget returns an empty CommitHistory with floor and
// combined byte budget maxBytes (defaulting to MaxHistoryBytes when <= 0).
func NewCommitHistoryWithBudget(floor logentry.LSN, maxBytes int64) *CommitHistory {
	return NewCommitHistory(floor, WithBudget(maxBytes))
}

func (c *CommitHistory) nowLocked() clock.Mono {
	raw := c.clock()
	if !c.hasNow || c.lastNow.Before(raw) {
		c.lastNow = raw
		c.hasNow = true
	}
	return c.lastNow
}

// setClockLocked switches c to next and rebases any recorded monotonic
// timestamps onto next's origin so ages stay intact across clock adoption.
func (c *CommitHistory) setClockLocked(next func() clock.Mono) {
	if c.hasNow {
		oldNow := c.nowLocked()
		newNow := next()
		shift := func(m clock.Mono) clock.Mono {
			return newNow.Add(m.Sub(oldNow))
		}
		for i := range c.segments {
			c.segments[i].firstAt = shift(c.segments[i].firstAt)
			c.segments[i].lastAt = shift(c.segments[i].lastAt)
		}
		for i := range c.pending {
			c.pending[i].firstAt = shift(c.pending[i].firstAt)
		}
		c.lastNow = newNow
	}
	c.clock = next
}

func (c *CommitHistory) totalSizeLocked() int64 {
	return c.appliedKeyBytes + c.pendingKeyBytes
}

func (c *CommitHistory) memoryLocked() int64 {
	return int64(cap(c.segments))*segmentBytes +
		int64(cap(c.pending))*pendingSegmentBytes +
		int64(cap(c.appliedTail))*ticketBytes +
		c.appliedHeapBytes +
		c.pendingHeapBytes
}

func (c *CommitHistory) finishMutationLocked(prev int64) {
	mem := c.memoryLocked()
	delta := mem - c.countedBytes.Swap(mem)
	c.hasDroppable.Store(len(c.segments) > 0 || len(c.pending) > 0)
	c.mem.Set(mem)
	if p := c.mu.pool; p != nil && delta != 0 {
		p.addUsed(delta)
	}
	if c.onSize != nil {
		if sz := c.totalSizeLocked(); sz != prev {
			c.onSize(sz)
		}
	}
}

func (c *CommitHistory) mutate(fn func()) {
	c.mu.Lock()
	prev := c.totalSizeLocked()
	defer func() {
		c.finishMutationLocked(prev)
		c.mu.Unlock()
	}()
	fn()
}

func (c *CommitHistory) dropAppliedPrefixLocked(n int) {
	for i := range n {
		c.appliedHeapBytes -= c.segments[i].heapBytes()
	}
	rem := copy(c.segments, c.segments[n:])
	clear(c.segments[rem:])
	c.segments = c.segments[:rem]
	if len(c.segments) == 0 && cap(c.segments) > 32 {
		c.segments = nil
	}
}

func (c *CommitHistory) removeAppliedAtLocked(idx int) {
	c.appliedHeapBytes -= c.segments[idx].heapBytes()
	rem := copy(c.segments[idx:], c.segments[idx+1:])
	c.segments[idx+rem] = segment{}
	c.segments = c.segments[:idx+rem]
	if len(c.segments) == 0 && cap(c.segments) > 32 {
		c.segments = nil
	}
}

func (c *CommitHistory) dropPendingPrefixLocked(n int) {
	for i := range n {
		c.pendingHeapBytes -= c.pending[i].heapBytes()
	}
	rem := copy(c.pending, c.pending[n:])
	clear(c.pending[rem:])
	c.pending = c.pending[:rem]
	if len(c.pending) <= 1 {
		c.pendingOverlapping = false
	}
	if len(c.pending) == 0 && cap(c.pending) > 32 {
		c.pending = nil
	}
}

func (c *CommitHistory) compactEmptyPendingLocked() {
	out := c.pending[:0]
	for i := range c.pending {
		if c.pending[i].liveCount() > 0 {
			out = append(out, c.pending[i])
			continue
		}
		c.pendingHeapBytes -= c.pending[i].heapBytes()
	}
	clear(c.pending[len(out):])
	c.pending = out
	if len(c.pending) <= 1 {
		c.pendingOverlapping = false
	}
	if len(c.pending) == 0 && cap(c.pending) > 32 {
		c.pending = nil
	}
}

func (c *CommitHistory) trimExpiredLocked(now clock.Mono) {
	dropped := 0
	skipLimited := defectHistoryDropSkipsLimited()
	for dropped < len(c.segments) && now.Sub(c.segments[dropped].lastAt) > c.window {
		maxLSN := c.segments[dropped].maxLSN
		if !skipLimited && !c.segments[dropped].empty() {
			c.conflict.limited = max(c.conflict.limited, maxLSN)
			c.watchOnly.limited = max(c.watchOnly.limited, maxLSN)
			c.backfill.limited = max(c.backfill.limited, maxLSN)
		}
		c.appliedKeyBytes -= c.segments[dropped].keyBytes
		dropped++
	}
	if dropped > 0 {
		c.dropAppliedPrefixLocked(dropped)
	}
}

func (c *CommitHistory) dropOldestLocked(applied, skipLimited bool) {
	if applied {
		seg := c.segments[0]
		c.appliedKeyBytes -= seg.keyBytes
		if !skipLimited && !seg.empty() {
			c.conflict.limited = max(c.conflict.limited, seg.maxLSN)
			c.watchOnly.limited = max(c.watchOnly.limited, seg.maxLSN)
			c.backfill.limited = max(c.backfill.limited, seg.maxLSN)
		}
		c.dropAppliedPrefixLocked(1)
		return
	}
	ps := c.pending[0]
	c.pendingKeyBytes -= ps.keyBytes
	if !skipLimited && ps.rangeCount > 0 {
		c.conflict.limited = max(c.conflict.limited, ps.maxLSN)
		c.backfill.limited = max(c.backfill.limited, ps.maxLSN)
	}
	c.dropPendingPrefixLocked(1)
}

func (c *CommitHistory) evictToBudgetLocked() {
	for c.totalSizeLocked() > c.max {
		hasApplied := len(c.segments) > 0
		hasPending := len(c.pending) > 0
		if !hasApplied && !hasPending {
			break
		}
		c.dropOldestLocked(hasApplied && (!hasPending || c.segments[0].maxLSN <= c.pending[0].maxLSN), false)
	}
}

// Trim drops applied segments strictly older than the retention window and
// raises limited for conflict, watchOnly, and backfill under mu.
func (c *CommitHistory) Trim() {
	c.mutate(func() { c.trimExpiredLocked(c.nowLocked()) })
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

func (c *CommitHistory) appliedTargetLocked(lsn logentry.LSN, term logentry.Term, now clock.Mono, estBytes int64) int {
	// Keep c.segments ordered by non-decreasing maxLSN.
	if n := len(c.segments); n > 0 && lsn <= c.segments[n-1].maxLSN {
		i := sort.Search(n, func(i int) bool { return c.segments[i].maxLSN >= lsn })
		if i < n {
			return i
		}
	}
	if n := len(c.segments); n > 0 {
		last := &c.segments[n-1]
		spanOK := now.Sub(last.firstAt) < c.segSpan
		sizeOK := last.empty() || estBytes == 0 || last.keyBytes+estBytes <= c.mu.pool.effectiveSegBytes(c.segBytes)
		if spanOK && sizeOK {
			return n - 1
		}
	}
	c.segments = append(c.segments, segment{
		minLSN:  lsn,
		maxLSN:  lsn,
		firstAt: now,
		lastAt:  now,
		term:    term,
	})
	return len(c.segments) - 1
}

func (c *CommitHistory) insertKeyRangesLocked(seg *segment, lsn logentry.LSN, ws *appliedWriteSet, supersedeWatch bool, writes []keyrange.Range) {
	beforeHeap := seg.heapBytes()
	var delta int64
	for _, r := range writes {
		if r.Empty() {
			continue
		}
		delta += ws.addRange(&seg.arena, &seg.spanArena, r, lsn)
		if supersedeWatch {
			delta += seg.watchOnly.supersedeAtMost(&seg.arena, r, lsn)
		}
	}
	seg.keyBytes += delta
	c.appliedKeyBytes += delta
	c.appliedHeapBytes += seg.heapBytes() - beforeHeap
}

func (c *CommitHistory) insertRangesLocked(seg *segment, lsn logentry.LSN, ws *appliedWriteSet, supersedeWatch bool, writes []commitrequest.Range) {
	beforeHeap := seg.heapBytes()
	var delta int64
	for _, w := range writes {
		r := keyrange.Of(w)
		if r.Empty() {
			continue
		}
		delta += ws.addRange(&seg.arena, &seg.spanArena, r, lsn)
		if supersedeWatch {
			delta += seg.watchOnly.supersedeAtMost(&seg.arena, r, lsn)
		}
	}
	seg.keyBytes += delta
	c.appliedKeyBytes += delta
	c.appliedHeapBytes += seg.heapBytes() - beforeHeap
}

func (c *CommitHistory) supersedeWatchAcrossSegmentsLocked(lsn logentry.LSN, writes []commitrequest.Range) {
	for i := len(c.segments) - 1; i >= 0 && c.segments[i].maxLSN >= lsn; i-- {
		seg := &c.segments[i]
		beforeHeap := seg.heapBytes()
		var delta int64
		for _, w := range writes {
			r := keyrange.Of(w)
			if r.Empty() {
				continue
			}
			delta += seg.watchOnly.supersedeAtMost(&seg.arena, r, lsn)
		}
		if delta != 0 {
			seg.keyBytes += delta
			c.appliedKeyBytes += delta
			c.appliedHeapBytes += seg.heapBytes() - beforeHeap
		}
	}
}

func (c *CommitHistory) cleanupIfEmptySegmentLocked(idx int) {
	if idx >= 0 && idx < len(c.segments) && c.segments[idx].empty() {
		c.removeAppliedAtLocked(idx)
	}
}

func (c *CommitHistory) drainPendingThroughLocked(targetLSN logentry.LSN, matchTerm logentry.Term, hasMatch bool) (matchedConflict, matchedBackfill []keyrange.Range) {
	anyEmpty := false
	for i := range c.pending {
		ps := &c.pending[i]
		if ps.head >= len(ps.records) {
			anyEmpty = true
			continue
		}
		if ps.records[ps.head].lsn > targetLSN {
			if !c.pendingOverlapping {
				break
			}
			continue
		}
		beforeHeap := ps.heapBytes()
		for ps.head < len(ps.records) && ps.records[ps.head].lsn <= targetLSN {
			rec, cPts, cSpans, bPts, bSpans := ps.popHead()
			c.pendingKeyBytes -= rec.keyBytes
			if hasMatch && rec.lsn == targetLSN && rec.term == matchTerm {
				for _, pt := range cPts {
					matchedConflict = append(matchedConflict, pointRangeOf(ps.arena.get(pt.off, pt.length)))
				}
				matchedConflict = append(matchedConflict, cSpans...)
				for _, pt := range bPts {
					matchedBackfill = append(matchedBackfill, pointRangeOf(ps.arena.get(pt.off, pt.length)))
				}
				matchedBackfill = append(matchedBackfill, bSpans...)
				continue
			}
			for _, pt := range cPts {
				ps.conflict.points.deleteIfLSN(&ps.arena, ps.arena.get(pt.off, pt.length), rec.lsn)
			}
			for _, r := range cSpans {
				ps.conflict.deleteIfLSN(&ps.arena, r, rec.lsn)
			}
			for _, pt := range bPts {
				ps.backfill.points.deleteIfLSN(&ps.arena, ps.arena.get(pt.off, pt.length), rec.lsn)
			}
			for _, r := range bSpans {
				ps.backfill.deleteIfLSN(&ps.arena, r, rec.lsn)
			}
		}
		c.pendingHeapBytes += ps.heapBytes() - beforeHeap
		if ps.liveCount() == 0 {
			anyEmpty = true
		}
	}
	if anyEmpty {
		c.compactEmptyPendingLocked()
	}
	return matchedConflict, matchedBackfill
}

func (c *CommitHistory) pendingTargetLocked(term logentry.Term, lsn logentry.LSN, now clock.Mono, addRanges int, addBytes int64) *pendingSegment {
	if n := len(c.pending); n > 0 {
		last := &c.pending[n-1]
		if last.term == term &&
			last.maxLSN <= lsn &&
			now.Sub(last.firstAt) < c.segSpan &&
			(last.rangeCount == 0 || last.rangeCount+addRanges <= maxPendingRanges) &&
			(last.keyBytes == 0 || last.keyBytes+addBytes <= c.mu.pool.effectiveSegBytes(c.segBytes)) {
			return last
		}
	}
	if n := len(c.pending); n > 0 && c.pending[n-1].maxLSN > lsn {
		c.pendingOverlapping = true
	}
	c.pending = append(c.pending, pendingSegment{
		term:    term,
		maxLSN:  lsn,
		firstAt: now,
	})
	return &c.pending[len(c.pending)-1]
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
// If an entry with lsn <= appliedLSN is absent from a full appliedTail and
// precedes the ring's oldest LSN, it fails closed by raising conflict.limited
// and backfill.limited to at least lsn.
func (c *CommitHistory) RecordPendingWithBackfill(ticket logentry.Ticket, conflictWrites, backfillWrites []commitrequest.Range) {
	if ticket.IsZero() || ticket.LSN() == 0 {
		return
	}
	c.mutate(func() {
		now := c.nowLocked()
		c.trimExpiredLocked(now)
		if ticket.Term() != 0 && ticket.Term() <= c.endedTerm {
			return
		}
		lsn := ticket.LSN()
		if lsn <= c.appliedLSN {
			if !c.consumeAppliedTicketLocked(ticket) {
				if len(c.appliedTail) == appliedTailCap && lsn < c.appliedTail[c.appliedHead].ticket.LSN() {
					c.conflict.limited = max(c.conflict.limited, lsn)
					c.backfill.limited = max(c.backfill.limited, lsn)
				}
				return
			}
			if len(conflictWrites) == 0 && len(backfillWrites) == 0 {
				return
			}
			if lsn <= c.conflict.limited && lsn <= c.backfill.limited &&
				(len(c.segments) == 0 || c.segments[0].minLSN > lsn) {
				return
			}
			est := int64(0)
			if len(c.segments) > 0 {
				last := &c.segments[len(c.segments)-1]
				est = estimateNewRanges(&last.arena, &last.conflict.writeSet, conflictWrites) +
					estimateNewRanges(&last.arena, &last.backfill.writeSet, backfillWrites)
			}
			idx := c.appliedTargetLocked(lsn, ticket.Term(), now, est)
			seg := &c.segments[idx]
			seg.touch(lsn, ticket.Term(), now)
			if len(conflictWrites) > 0 {
				c.insertRangesLocked(seg, lsn, &seg.conflict, true, conflictWrites)
			}
			if len(backfillWrites) > 0 {
				c.insertRangesLocked(seg, lsn, &seg.backfill, false, backfillWrites)
			}
			c.cleanupIfEmptySegmentLocked(idx)
			c.evictToBudgetLocked()
			return
		}
		var addRanges int
		var addBytes int64
		for _, w := range conflictWrites {
			if r := keyrange.Of(w); !r.Empty() {
				addRanges++
				addBytes += r.Size()
			}
		}
		for _, w := range backfillWrites {
			if r := keyrange.Of(w); !r.Empty() {
				addRanges++
				addBytes += r.Size()
			}
		}
		if addRanges == 0 {
			return
		}
		ps := c.pendingTargetLocked(ticket.Term(), lsn, now, addRanges, addBytes)
		beforeHeap := ps.heapBytes()
		if lsn > ps.maxLSN {
			ps.maxLSN = lsn
		}
		cpStart, cpLen, csStart, csLen, cBytes := appendPendingSlice(ps, &ps.conflictPoints, &ps.conflictSpans, &ps.conflict, lsn, conflictWrites)
		bpStart, bpLen, bsStart, bsLen, bBytes := appendPendingSlice(ps, &ps.backfillPoints, &ps.backfillSpans, &ps.backfill, lsn, backfillWrites)
		rec := pendingRecord{
			lsn:      lsn,
			term:     ticket.Term(),
			cpStart:  cpStart,
			cpLen:    cpLen,
			csStart:  csStart,
			csLen:    csLen,
			bpStart:  bpStart,
			bpLen:    bpLen,
			bsStart:  bsStart,
			bsLen:    bsLen,
			keyBytes: cBytes + bBytes,
		}
		ps.appendRecord(rec)
		ps.rangeCount += int(cpLen + csLen + bpLen + bsLen)
		c.pendingKeyBytes += rec.keyBytes
		c.pendingHeapBytes += ps.heapBytes() - beforeHeap
		c.evictToBudgetLocked()
	})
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
	c.mutate(func() {
		now := c.nowLocked()
		c.trimExpiredLocked(now)
		if lsn <= c.watchOnly.floor || lsn <= c.appliedLSN {
			return
		}
		c.appliedLSN = lsn
		c.recordAppliedTicketLocked(ticket)

		matchedConflict, matchedBackfill := c.drainPendingThroughLocked(lsn, ticket.Term(), true)
		if len(matchedConflict) == 0 && len(matchedBackfill) == 0 && len(watchWrites) == 0 {
			return
		}
		var est int64
		if len(c.segments) > 0 {
			last := &c.segments[len(c.segments)-1]
			cEst := estimateNewKeyRanges(&last.arena, &last.conflict.writeSet, matchedConflict)
			wEst := estimateNewRanges(&last.arena, &last.watchOnly.writeSet, watchWrites)
			bEst := estimateNewKeyRanges(&last.arena, &last.backfill.writeSet, matchedBackfill)
			est = max(cEst, wEst) + bEst
		}
		idx := c.appliedTargetLocked(lsn, ticket.Term(), now, est)
		seg := &c.segments[idx]
		seg.touch(lsn, ticket.Term(), now)
		if len(matchedConflict) > 0 {
			c.insertKeyRangesLocked(seg, lsn, &seg.conflict, true, matchedConflict)
		}
		if len(matchedBackfill) > 0 {
			c.insertKeyRangesLocked(seg, lsn, &seg.backfill, false, matchedBackfill)
		}
		if len(watchWrites) > 0 {
			beforeHeap := seg.heapBytes()
			var delta int64
			for _, w := range watchWrites {
				r := keyrange.Of(w)
				if r.Empty() || seg.conflict.hasExactAtLeast(&seg.arena, r, lsn) {
					continue
				}
				delta += seg.watchOnly.addRange(&seg.arena, &seg.spanArena, r, lsn)
			}
			seg.keyBytes += delta
			c.appliedKeyBytes += delta
			c.appliedHeapBytes += seg.heapBytes() - beforeHeap
		}
		c.cleanupIfEmptySegmentLocked(idx)
		c.evictToBudgetLocked()
	})
}

// DropTermPending drops all unapplied pending entries of term (and ignores any
// subsequent late RecordPending for term or earlier) while preserving all
// applied history and without raising limited.
func (c *CommitHistory) DropTermPending(term logentry.Term) {
	if term == 0 {
		return
	}
	c.mutate(func() {
		if term > c.endedTerm {
			c.endedTerm = term
		}
		out := c.pending[:0]
		for i := range c.pending {
			if c.pending[i].term == term {
				c.pendingKeyBytes -= c.pending[i].keyBytes
				c.pendingHeapBytes -= c.pending[i].heapBytes()
				continue
			}
			out = append(out, c.pending[i])
		}
		clear(c.pending[len(out):])
		c.pending = out
		if len(c.pending) <= 1 {
			c.pendingOverlapping = false
		}
		if len(c.pending) == 0 && cap(c.pending) > 32 {
			c.pending = nil
		}
	})
}

// Add records the non-empty write ranges of the applied entry at lsn directly
// into the conflict write set, evicting oldest segments when the budget is
// exceeded.
func (c *CommitHistory) Add(lsn logentry.LSN, writes []commitrequest.Range) {
	if len(writes) == 0 {
		return
	}
	c.mutate(func() {
		now := c.nowLocked()
		c.trimExpiredLocked(now)
		if lsn <= c.conflict.floor {
			return
		}
		if lsn > c.appliedLSN {
			c.appliedLSN = lsn
		}
		var est int64
		if len(c.segments) > 0 {
			last := &c.segments[len(c.segments)-1]
			est = estimateNewRanges(&last.arena, &last.conflict.writeSet, writes)
		}
		idx := c.appliedTargetLocked(lsn, 0, now, est)
		seg := &c.segments[idx]
		seg.touch(lsn, 0, now)
		c.insertRangesLocked(seg, lsn, &seg.conflict, true, writes)
		c.supersedeWatchAcrossSegmentsLocked(lsn, writes)
		c.cleanupIfEmptySegmentLocked(idx)
		// Superseding watchOnly in an earlier segment may have left it empty.
		for i := len(c.segments) - 1; i >= 0; i-- {
			if c.segments[i].empty() {
				c.removeAppliedAtLocked(i)
			}
		}
		c.evictToBudgetLocked()
	})
}

// AddBackfill records the non-empty backfill write ranges of the applied entry
// at lsn directly into the backfill write set, evicting oldest segments when
// the budget is exceeded.
func (c *CommitHistory) AddBackfill(lsn logentry.LSN, writes []commitrequest.Range) {
	if len(writes) == 0 {
		return
	}
	c.mutate(func() {
		now := c.nowLocked()
		c.trimExpiredLocked(now)
		if lsn <= c.backfill.floor {
			return
		}
		if lsn > c.appliedLSN {
			c.appliedLSN = lsn
		}
		var est int64
		if len(c.segments) > 0 {
			last := &c.segments[len(c.segments)-1]
			est = estimateNewRanges(&last.arena, &last.backfill.writeSet, writes)
		}
		idx := c.appliedTargetLocked(lsn, 0, now, est)
		seg := &c.segments[idx]
		seg.touch(lsn, 0, now)
		c.insertRangesLocked(seg, lsn, &seg.backfill, false, writes)
		c.cleanupIfEmptySegmentLocked(idx)
		c.evictToBudgetLocked()
	})
}

// ResetWatchFloor clears applied segments and raises the continuous-apply watch
// floor to lsn on snapshot installation, draining pending entries at or before
// lsn without raising limited.
func (c *CommitHistory) ResetWatchFloor(lsn logentry.LSN) {
	c.mutate(func() {
		clear(c.segments)
		c.segments = nil
		c.appliedKeyBytes = 0
		c.appliedHeapBytes = 0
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
		c.drainPendingThroughLocked(lsn, 0, false)
		c.appliedLSN = max(c.appliedLSN, lsn)
		c.appliedTail = nil
		c.appliedHead = 0
	})
}

// ResetFloor clears all applied and pending segments and sets continuous-apply
// floors to floor without raising limited.
func (c *CommitHistory) ResetFloor(floor logentry.LSN) {
	c.mutate(func() {
		clear(c.segments)
		clear(c.pending)
		c.segments = nil
		c.pending = nil
		c.appliedKeyBytes = 0
		c.pendingKeyBytes = 0
		c.appliedHeapBytes = 0
		c.pendingHeapBytes = 0
		c.pendingOverlapping = false
		c.conflict = laneBounds{floor: floor}
		c.watchOnly = laneBounds{floor: floor}
		c.backfill = laneBounds{floor: floor}
		c.appliedLSN = floor
		c.appliedTail = nil
		c.appliedHead = 0
	})
}

// Reserve makes the Account a hold the counted heap bytes of c as a
// reservation in the node memory budget for standalone histories not owned by
// a Pool.
func (c *CommitHistory) Reserve(a *memlimit.Account) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.mem = a
	c.mem.Set(c.memoryLocked())
}

// SetSizeObserver installs or clears the callback invoked with Size() whenever
// a mutation changes the combined live key-byte count, and once immediately
// when fn is non-nil. fn runs under c.mu, so it must not block or call back
// into c.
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
// overlaps (RowOriginWrites against backfill after
// max(Snapshot, RebuildReads.Snapshot)).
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
			if c.overlapsBackfillLocked(r, anchor) {
				return commitrequest.Answer{
					Kind:    commitrequest.BuildAgain,
					Catalog: max(catalogLSN, appendedLSN),
				}, true
			}
		}
	}
	return commitrequest.Answer{}, false
}

func (c *CommitHistory) overlapsConflictLocked(r commitrequest.Range, snapshot logentry.LSN) bool {
	for i := len(c.segments) - 1; i >= 0 && c.segments[i].maxLSN > snapshot; i-- {
		seg := &c.segments[i]
		if seg.conflict.overlapsAfter(&seg.arena, r, snapshot) {
			return true
		}
	}
	for i := len(c.pending) - 1; i >= 0; i-- {
		ps := &c.pending[i]
		if ps.maxLSN <= snapshot {
			continue
		}
		if ps.conflict.overlapsAfter(&ps.arena, r, snapshot) {
			return true
		}
	}
	return false
}

func (c *CommitHistory) overlapsBackfillLocked(r commitrequest.Range, anchor logentry.LSN) bool {
	for i := len(c.segments) - 1; i >= 0 && c.segments[i].maxLSN > anchor; i-- {
		seg := &c.segments[i]
		if seg.backfill.overlapsAfter(&seg.arena, r, anchor) {
			return true
		}
	}
	for i := len(c.pending) - 1; i >= 0; i-- {
		ps := &c.pending[i]
		if ps.maxLSN <= anchor {
			continue
		}
		if ps.backfill.overlapsAfter(&ps.arena, r, anchor) {
			return true
		}
	}
	return false
}

// CheckConflict checks reads taken at snapshot against occFloor, conflict
// floor, conflict limited LSN, and conflict/pending writes after snapshot.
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
		if c.overlapsConflictLocked(r, snapshot) {
			return commitrequest.Conflict, i, true
		}
	}
	return 0, 0, false
}

// CheckWatch checks watched reads taken at snapshot against the continuous
// watch floor, watchOnly limited LSN, and applied conflict and watchOnly
// writes after snapshot. Unapplied pending entries are never observed.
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
		for i := len(c.segments) - 1; i >= 0 && c.segments[i].maxLSN > snapshot; i-- {
			seg := &c.segments[i]
			if seg.conflict.overlapsAfter(&seg.arena, r, snapshot) || seg.watchOnly.overlapsAfter(&seg.arena, r, snapshot) {
				return WatchHistoryChanged
			}
		}
		if testport.Enabled && testport.Defect(testport.DefectWatchLeaksUnappliedAppend) {
			for i := len(c.pending) - 1; i >= 0; i-- {
				ps := &c.pending[i]
				if ps.maxLSN > snapshot && ps.conflict.overlapsAfter(&ps.arena, r, snapshot) {
					return WatchHistoryChanged
				}
			}
		}
	}
	return WatchHistoryClean
}

// Check checks reads taken at snapshot against the conflict and pending write
// sets using the stored conflict floor.
func (c *CommitHistory) Check(snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	return c.CheckConflict(0, snapshot, reads)
}

// Size returns the combined live key-byte count across applied and pending
// segments.
func (c *CommitHistory) Size() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.totalSizeLocked()
}

// MaxBytes returns the combined key-byte budget configured for c.
func (c *CommitHistory) MaxBytes() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.max
}

// Memory returns the counted heap bytes held by c across all applied segments,
// pending segments, and the applied ticket ring, matching the value charged to
// Reserve.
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

// CheckInvariants verifies B-Tree, pointIndex, keyBytes, and segment ordering
// invariants across all applied and pending segments.
func (c *CommitHistory) CheckInvariants() error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.checkInvariantsLocked()
}

func (c *CommitHistory) checkInvariantsLocked() error {
	var appliedBytes, appliedHeap int64
	for i := range c.segments {
		if i > 0 && c.segments[i].maxLSN < c.segments[i-1].maxLSN {
			return fmt.Errorf("applied segment %d maxLSN=%d < prev=%d", i, c.segments[i].maxLSN, c.segments[i-1].maxLSN)
		}
		if err := c.segments[i].checkInvariants(); err != nil {
			return fmt.Errorf("segment %d: %w", i, err)
		}
		appliedBytes += c.segments[i].keyBytes
		appliedHeap += c.segments[i].heapBytes()
	}
	if appliedBytes != c.appliedKeyBytes {
		return fmt.Errorf("appliedKeyBytes=%d want %d", c.appliedKeyBytes, appliedBytes)
	}
	if appliedHeap != c.appliedHeapBytes {
		return fmt.Errorf("appliedHeapBytes=%d want %d", c.appliedHeapBytes, appliedHeap)
	}
	var pendingBytes, pendingHeap int64
	for i := range c.pending {
		if !c.pendingOverlapping && i > 0 && c.pending[i].head < len(c.pending[i].records) &&
			c.pending[i-1].maxLSN > c.pending[i].records[c.pending[i].head].lsn {
			return fmt.Errorf("pending segments %d (maxLSN=%d) and %d (firstLSN=%d) overlap",
				i-1, c.pending[i-1].maxLSN, i, c.pending[i].records[c.pending[i].head].lsn)
		}
		if err := c.pending[i].checkInvariants(); err != nil {
			return fmt.Errorf("pending segment %d: %w", i, err)
		}
		pendingBytes += c.pending[i].keyBytes
		pendingHeap += c.pending[i].heapBytes()
	}
	if pendingBytes != c.pendingKeyBytes {
		return fmt.Errorf("pendingKeyBytes=%d want %d", c.pendingKeyBytes, pendingBytes)
	}
	if pendingHeap != c.pendingHeapBytes {
		return fmt.Errorf("pendingHeapBytes=%d want %d", c.pendingHeapBytes, pendingHeap)
	}
	if got, want := c.countedBytes.Load(), c.memoryLocked(); got != want {
		return fmt.Errorf("countedBytes=%d want %d", got, want)
	}
	if got, want := c.hasDroppable.Load(), len(c.segments) > 0 || len(c.pending) > 0; got != want {
		return fmt.Errorf("hasDroppable=%t want %t", got, want)
	}
	return nil
}
