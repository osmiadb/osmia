package stream

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The uptime bounds and testport names governing physical erasure of
// range-deleted events from .seg files.
const (
	// TailRotateAge is the cumulative uptime after an Erase deletion touches
	// the active tail segment before it is sealed and rotated.
	TailRotateAge = storagefixed.RewriteStartAge
	// EraseRewriteAge is the cumulative uptime after an Erase deletion touches
	// a sealed or non-tail mixed segment before it is rewritten regardless of
	// live residency.
	EraseRewriteAge = storagefixed.RewriteUrgentAge

	sceneSegmentErased          = "stream_segment_erased"
	sceneSegmentStamped         = "stream_segment_stamped"
	defectStreamKeepsPurgedTail = "stream_keeps_purged_tail"
)

var errNoRoom = errors.New("insufficient free disk space to rewrite segment")

// RewriteGate serializes segment rewrites across all Stream Stores on a node
// so at most one .seg.tmp file exists at a time. It uses a single-slot channel
// so waiting is durably blocked inside testing/synctest bubbles.
type RewriteGate struct {
	ch chan struct{}
}

// NewRewriteGate returns a new RewriteGate.
func NewRewriteGate() *RewriteGate { return &RewriteGate{ch: make(chan struct{}, 1)} }

func (g *RewriteGate) lock()   { g.ch <- struct{}{} }
func (g *RewriteGate) unlock() { <-g.ch }

// stampEmitter delivers SegStamp updates in the exact order they were enqueued
// under Store.mu without holding Store.mu during callbacks.
// Lock hierarchy: Store.mu -> qMu (never reverse); drainMu -> qMu (never reverse).
type stampEmitter struct {
	drainMu sync.Mutex
	qMu     sync.Mutex
	queue   []SegStamp
	emit    func(logentry.StreamID, ids.StreamPos, opt.Val[time.Duration])
}

func (e *stampEmitter) enqueue(stamps []SegStamp) {
	if e.emit == nil || len(stamps) == 0 {
		return
	}
	e.qMu.Lock()
	e.queue = append(e.queue, stamps...)
	e.qMu.Unlock()
}

func (e *stampEmitter) drain() {
	if e.emit == nil {
		return
	}
	e.drainMu.Lock()
	defer e.drainMu.Unlock()
	for {
		e.qMu.Lock()
		if len(e.queue) == 0 {
			e.qMu.Unlock()
			return
		}
		batch := e.queue
		e.queue = nil
		e.qMu.Unlock()
		for _, st := range batch {
			e.emit(st.Stream, st.First, st.DeletedAt)
		}
	}
}

// TimelineMode configures whether a Store tracks range-delete erasure uptime
// timestamps, rotates tail segments at TailRotateAge, and rewrites mixed
// segments at EraseRewriteAge.
//
//sumtype:decl
type TimelineMode interface {
	isTimelineMode()
}

// InspectMode disables erasure timestamp tracking, tail rotation, and erasure
// rewrites. Use it for read-only inspection and verification harnesses.
type InspectMode struct{}

func (InspectMode) isTimelineMode() {}

// LiveTimeline enables range-delete erasure timestamp tracking, 12h tail
// rotation, and 20h rewrite under a shared node-wide RewriteGate.
type LiveTimeline struct {
	// Now returns the current cumulative process uptime.
	Now func() time.Duration
	// InitialDeleted holds durable per-segment deletion uptime timestamps loaded
	// from the node's uptime tracker before Open.
	InitialDeleted map[logentry.StreamID]map[ids.StreamPos]time.Duration
	// OnSegmentDeleted records or clears (None) the deletion uptime timestamp
	// for (stream, first). Invoked in state-change order with no Store lock held.
	OnSegmentDeleted func(stream logentry.StreamID, first ids.StreamPos, deletedAt opt.Val[time.Duration])
	// Gate serializes segment rewrites across all shards on a node.
	Gate *RewriteGate
	// FreeSpace returns available disk bytes for room checks before rewriting a
	// segment, or None when unavailable or in memory.
	FreeSpace func() (opt.Val[uint64], error)
	// OnReclaim runs after Reclaim or Maintain releases the reclaiming lock when at
	// least one file was removed or rewritten.
	OnReclaim func()
}

func (LiveTimeline) isTimelineMode() {}

// SegStamp identifies a tracked range-delete erasure timestamp for one segment.
type SegStamp struct {
	Stream    logentry.StreamID
	First     ids.StreamPos
	DeletedAt opt.Val[time.Duration]
}

// MaintenanceResult summarizes one Maintain call over a Store.
type MaintenanceResult struct {
	// NextAfter is the remaining uptime duration until the next tail rotation
	// or erasure rewrite deadline, 0 if work is already due, or None if no
	// segment carries an erasure stamp.
	NextAfter opt.Val[time.Duration]
	// RoomBlocked is true when a rewrite was skipped because free space was
	// below the segment file size.
	RoomBlocked bool
	// NeedsCheckpoint is true when an overdue tail removal or erasure rewrite
	// waits for dirty segment sync or a higher durable LSN.
	NeedsCheckpoint bool
	// DidWork is true when Maintain sealed, removed, or rewrote a segment.
	DidWork bool
}

// MaxSegmentBytes returns the largest workspace size that a segment rewrite
// may write: the maximum of the configured segment size and the size of every
// live, previous-generation, or pending-removal segment file.
func (s *Store) MaxSegmentBytes() int64 { return s.meta.maxSegmentBytes.Load() }

// refreshMaxSegmentBytes recomputes maxSegmentBytes from segmentSize and all
// segment files currently tracked by m. The caller holds mu.
func (m *storeMeta) refreshMaxSegmentBytes(segmentSize int64) {
	most := segmentSize
	for _, st := range m.all() {
		for _, seg := range st.segments {
			most = max(most, seg.file.size)
			if seg.prev != nil {
				most = max(most, seg.prev.size)
			}
		}
	}
	m.maxSegmentBytes.Store(most)
}

func timelineOf(mode TimelineMode) (*LiveTimeline, error) {
	switch m := mode.(type) {
	case nil, InspectMode:
		return nil, nil
	case LiveTimeline:
		if m.Now == nil {
			return nil, errors.New("LiveTimeline requires a non-nil Now function")
		}
		cp := m
		return &cp, nil
	default:
		return nil, fmt.Errorf("unknown stream TimelineMode %T", mode)
	}
}

func (seg *segment) tailRotateDue(now time.Duration) bool {
	del, ok := seg.deletedAt.Get()
	return !seg.sealed && ok && now >= del && now-del >= TailRotateAge
}

func (seg *segment) eraseDue(now time.Duration) bool {
	del, ok := seg.deletedAt.Get()
	return ok && now >= del && now-del >= EraseRewriteAge
}

func (s *Store) drainStamps(stamps []SegStamp) {
	if s.stamps.emit == nil || len(stamps) == 0 {
		return
	}
	stampBeforeDrain(stamps)
	s.stamps.drain()
}

func (m *storeMeta) initErasure(live *LiveTimeline) []SegStamp {
	if live == nil {
		return nil
	}
	now := live.Now()
	var stamps []SegStamp
	for _, id := range slices.Sorted(maps.Keys(m.streams)) {
		st := m.streams[id]
		initStream := live.InitialDeleted[id]
		for _, seg := range st.segments {
			if seg.live < seg.file.records {
				if stamp, ok := initStream[seg.first]; ok {
					seg.deletedAt = opt.Some(stamp)
				} else {
					seg.deletedAt = opt.Some(now)
					stamps = append(stamps, SegStamp{Stream: id, First: seg.first, DeletedAt: opt.Some(now)})
				}
				m.mayReclaim(0)
			} else if initStream != nil {
				if _, ok := initStream[seg.first]; ok {
					stamps = append(stamps, SegStamp{Stream: id, First: seg.first})
				}
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(live.InitialDeleted)) {
		initStream := live.InitialDeleted[id]
		st := m.streams[id]
		for _, first := range slices.Sorted(maps.Keys(initStream)) {
			if st == nil || !hasSegFirst(st, first) {
				stamps = append(stamps, SegStamp{Stream: id, First: first})
			}
		}
	}
	return stamps
}

func hasSegFirst(st *stream, first ids.StreamPos) bool {
	for _, seg := range st.segments {
		if seg.first == first {
			return true
		}
	}
	return false
}

func (m *storeMeta) sealDueTails(live *LiveTimeline, now time.Duration) (bool, []detachedWriter) {
	if live == nil || (testport.Enabled && testport.Defect(defectStreamKeepsPurgedTail)) {
		return false, nil
	}
	sealed := false
	var toClose []detachedWriter
	for _, id := range slices.Sorted(maps.Keys(m.streams)) {
		st := m.streams[id]
		last := st.lastSegment()
		if last == nil || !last.tailRotateDue(now) {
			continue
		}
		last.sealed = true
		sealed = true
		if last.w != nil && !last.dirty {
			toClose = append(toClose, detachedWriter{streamID: id, path: last.file.path, w: last.w})
			last.w = nil
		}
		switch {
		case last.live == 0:
			m.mayReclaim(last.retired)
		case last.compactable():
			m.mayReclaim(last.compactLSN)
		default:
			m.mayReclaim(last.eraseLSN)
		}
	}
	return sealed, toClose
}

// Maintain seals any tail segments past TailRotateAge, removes ready retired
// segments (including sealed all-deleted tails), dropped streams, and ready
// previous-generation files, and rewrites segments due for 50% compaction or
// EraseRewriteAge under the shared RewriteGate and FreeSpace check.
func (s *Store) Maintain(durableLSN, minOpenViewLSN logentry.LSN) (res MaintenanceResult, err error) {
	var reclaimed bool
	defer func() {
		s.reportIfBroken(err)
		if err == nil && reclaimed && s.live != nil && s.live.OnReclaim != nil {
			s.live.OnReclaim()
		}
	}()
	s.locks.lockReclaiming()
	defer s.locks.unlockReclaiming()
	res, reclaimed, err = s.reclaim(durableLSN, minOpenViewLSN)
	return res, err
}

func (s *Store) reclaim(durableLSN, minOpenViewLSN logentry.LSN) (MaintenanceResult, bool, error) {
	ready := func(lsn logentry.LSN) bool { return lsn <= durableLSN && lsn < minOpenViewLSN }
	var now time.Duration
	if s.live != nil {
		now = s.live.Now()
	}
	var res MaintenanceResult
	jobs, sealed, removed, err := s.remove(ready, now)
	if err != nil {
		return MaintenanceResult{}, false, err
	}
	res.DidWork = sealed || removed
	ranJob := false
	for _, job := range jobs {
		skipped, err := s.compact(job)
		if err != nil {
			return MaintenanceResult{}, false, err
		}
		if skipped {
			res.RoomBlocked = true
			continue
		}
		ranJob = true
		res.DidWork = true
	}
	if ranJob {
		if s.live != nil {
			now = s.live.Now()
		}
		if _, _, _, err := s.remove(ready, now); err != nil {
			return MaintenanceResult{}, false, err
		}
	}
	if s.live != nil {
		var (
			checkErr error
			toFail   opt.Val[breakage]
		)
		s.locks.withMu(func() {
			toFail, checkErr = s.meta.checkState(s.disk.closeFailed.Load(), false)
			if checkErr == nil && !toFail.IsSome() {
				res.NextAfter, res.NeedsCheckpoint = s.meta.eraseSchedule(durableLSN, s.live.Now())
			}
		})
		if checkErr != nil {
			return MaintenanceResult{}, false, checkErr
		}
		if b, ok := toFail.Get(); ok {
			return MaintenanceResult{}, false, s.drain(b)
		}
	}
	if res.RoomBlocked {
		res.NextAfter = opt.Some(storagefixed.RoomRetryInterval)
	}
	return res, removed || ranJob, nil
}

// DeletedStamps returns all segments currently carrying an erasure uptime
// stamp, sorted by (Stream, First).
func (s *Store) DeletedStamps() []SegStamp {
	var out []SegStamp
	s.locks.withMu(func() {
		for _, id := range slices.Sorted(maps.Keys(s.meta.streams)) {
			for _, seg := range s.meta.streams[id].segments {
				if seg.deletedAt.IsSome() {
					out = append(out, SegStamp{Stream: id, First: seg.first, DeletedAt: seg.deletedAt})
				}
			}
		}
	})
	return out
}

func (m *storeMeta) eraseSchedule(durableLSN logentry.LSN, now time.Duration) (opt.Val[time.Duration], bool) {
	var best opt.Val[time.Duration]
	needsCP := false
	setMin := func(d time.Duration) {
		if d < 0 {
			d = 0
		}
		if cur, ok := best.Get(); !ok || d < cur {
			best = opt.Some(d)
		}
	}
	keepTail := testport.Enabled && testport.Defect(defectStreamKeepsPurgedTail)
	for _, id := range slices.Sorted(maps.Keys(m.streams)) {
		st := m.streams[id]
		for i, seg := range st.segments {
			del, hasDel := seg.deletedAt.Get()
			if !hasDel || seg.live >= seg.file.records {
				continue
			}
			last := i == len(st.segments)-1
			if last && !seg.sealed {
				if keepTail {
					continue
				}
				rem := TailRotateAge
				if now >= del {
					rem = TailRotateAge - (now - del)
				}
				setMin(rem)
				continue
			}
			if seg.live == 0 {
				setMin(0)
				if seg.retired > durableLSN {
					needsCP = true
				}
				continue
			}
			rem := EraseRewriteAge
			if now >= del {
				rem = EraseRewriteAge - (now - del)
			}
			if seg.compactable() {
				rem = 0
			}
			setMin(rem)
			if rem <= 0 {
				needLSN := seg.eraseLSN
				if seg.compactable() {
					needLSN = min(needLSN, seg.compactLSN)
				}
				if seg.dirty || needLSN > durableLSN {
					needsCP = true
				}
			}
		}
	}
	return best, needsCP
}

func (s *Store) checkRewriteRoom(job compaction) error {
	if s.live == nil || s.live.FreeSpace == nil {
		return nil
	}
	avail, err := s.live.FreeSpace()
	if err != nil {
		return diskerr.Corrupted(fmt.Errorf("read the free space for rewriting segment %s of stream %d: %w", job.file.path, job.st.id, err))
	}
	if free, ok := avail.Get(); ok && job.file.size > 0 && free < uint64(job.file.size) {
		s.locks.withMu(func() {
			s.meta.mayReclaim(job.readyLSN)
		})
		return errNoRoom
	}
	return nil
}

func (m *storeMeta) clearSegmentStamps(st *stream, seg *segment, dst *[]SegStamp) {
	if seg.deletedAt.IsSome() {
		*dst = append(*dst, SegStamp{Stream: st.id, First: seg.first})
	}
}

func (m *storeMeta) clearStreamStamps(st *stream, dst *[]SegStamp) {
	for _, seg := range st.segments {
		m.clearSegmentStamps(st, seg, dst)
	}
}
