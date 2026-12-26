// Package logstate owns the single-mutex in-memory state of a CommitLog:
// shard registration, open handle leadership stoppers, pending group-commit
// batches, persisted segment headers, segment list metadata, rotation request
// signaling, RetainUntilShipped / per-shard shipped watermarks, per-shard
// opt.Val[logentry.LSN] clone retention floors, monotonic first-frame
// timestamps for segment age tracking, and close/failure state.
//
// Invariants:
//   - Lock ordering is State.mu -> gate.Gate.mu. gate.Gate.mu is a leaf mutex.
//     Enqueue, BeginClose, Fail, and AdvanceCheckpoint may call Gate methods
//     while holding State.mu. No method in this package acquires any other
//     external lock, invokes a caller callback (Press runs outside State.mu in
//     commitlog), or blocks on a channel while holding State.mu.
//   - While failed == nil, unwrittenEntryBytes equals the sum of
//     gate.EntryBytes of the entries that Enqueue accepted and RecordCommitted
//     has not recorded: the groups in pending and the group that NextWrite
//     handed to the writer.
//   - Each segment's pendingEntryBytes tracks the committed gate.EntryBytes
//     stored in that segment: New seeds segments from the first uncheckpointed
//     segment onward from SegmentInit.EntryBytes, RecordCommitted adds each
//     flushed frame's entryBytes to the tail segment, and every segment in the
//     maximal checkpointed prefix has pendingEntryBytes == 0.
//   - AdvanceCheckpoint zeroes newly covered checkpointed-prefix segments and
//     calls Gate.Free with their sum, so while failed == nil, the CommitLog's
//     contribution to Gate.WALBytes() equals unwrittenEntryBytes plus the sum
//     of pendingEntryBytes across surviving segments.
//   - Waiters that must block (CloseHandleAndWait) always release State.mu
//     before receiving on a notification channel.
//   - Segments in State.segments are ordered by ascending Seq. Only the writer
//     appends at the tail, and head removal only happens when len(segments) >= 2
//     and every shard span satisfies checkpointed, shipped (when
//     retainUntilShipped is true), and cloneFloor retention.
//   - Each segment records a monotonic firstFrameAt timestamp when its first
//     frame is written (or at open time for a recovered segment that already
//     holds frames), so empty segments are excluded from OldestSegmentAge and
//     OldestPinnedCloneSegmentAge and age never moves backwards on wall-clock
//     steps.
//   - At most one rotation request is active at a time (serialized by the
//     caller's checkpoint lock). Fail replies to any pending rotation request
//     so waiters never hang after a failure.
package logstate

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/walformat"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/opt"
)

// HandleID uniquely identifies an open ShardLog handle within a State.
type HandleID uint64

// ShardNum is the dense per-CommitLog numeric identifier stored in WAL frames
// and segment headers.
type ShardNum = walformat.ShardNum

// SegmentSeq is the monotonic sequence number of a CommitLog segment file.
type SegmentSeq uint64

// ShardSpan records the first and last LSN of a shard within one segment.
type ShardSpan struct {
	First logentry.LSN
	Last  logentry.LSN
}

// ShardRecord is one entry in the shard table of a segment header.
type ShardRecord struct {
	Num          ShardNum
	ID           ids.ShardID
	Committed    logentry.LSN
	Checkpointed logentry.LSN
}

// SegmentMeta holds immutable metadata (and End, updated only by the writer
// under State.mu) describing one .wal segment file.
type SegmentMeta struct {
	Path  string
	Seq   SegmentSeq
	Start int64
	End   int64
}

// HasFrames reports whether the segment holds at least one written frame.
func (s SegmentMeta) HasFrames() bool { return s.End > s.Start }

// SegmentInit supplies the recovered metadata, per-shard LSN spans, and
// total entry bytes (entry headers plus data) of one segment passed to New.
type SegmentInit struct {
	Meta       SegmentMeta
	Shards     map[ShardNum]ShardSpan
	EntryBytes int64
}

// Config holds the recovered initial state passed to New.
type Config struct {
	NextSeq            SegmentSeq
	NextShardNum       ShardNum
	RetainUntilShipped bool
	Now                time.Time
	Gate               *gate.Gate
	Shards             []ShardRecord
	Segments           []SegmentInit
}

// GroupEntry records the shard and LSN of one entry inside a group frame.
type GroupEntry struct {
	ShardNum ShardNum
	LSN      logentry.LSN
}

// Group is one batch of entries written and fsynced together.
type Group struct {
	Count      int
	EntryBytes int64
	Buf        []byte
	Entries    []GroupEntry
}

// Shard holds the identity and LSN/wait state of one registered shard. All
// mutable fields are guarded by the owning State.mu.
type Shard struct {
	num          ShardNum
	id           ids.ShardID
	next         logentry.LSN
	committed    logentry.LSN
	checkpointed logentry.LSN
	shipped      logentry.LSN
	cloneFloor   opt.Val[logentry.LSN]
	running      bool
	changed      chan struct{}
	// commitWaits holds the channels of CaughtUp waiting for a commit of this
	// shard, sorted by ascending LSN with each LSN appearing once.
	commitWaits []commitWait
}

// ID returns the shard's immutable identifier.
func (sh *Shard) ID() ids.ShardID { return sh.id }

// Num returns the shard's immutable numeric identifier.
func (sh *Shard) Num() ShardNum { return sh.num }

func (sh *Shard) notify() {
	close(sh.changed)
	sh.changed = make(chan struct{})
	n := 0
	for n < len(sh.commitWaits) && sh.commitWaits[n].lsn <= sh.committed {
		close(sh.commitWaits[n].done)
		n++
	}
	sh.commitWaits = slices.Delete(sh.commitWaits, 0, n)
}

type commitWait struct {
	lsn  logentry.LSN
	done chan struct{}
}

type segmentEntry struct {
	meta              SegmentMeta
	shards            map[ShardNum]ShardSpan
	firstFrameAt      opt.Val[time.Time]
	pendingEntryBytes int64
}

// Rotation is the sealed outcome of AdvanceCheckpoint when no error occurred.
type Rotation interface {
	rotation()
}

// NoRotation indicates no segment rotation is needed.
type NoRotation struct{}

func (NoRotation) rotation() {}

// PendingRotation indicates the writer has been asked to rotate to a new
// segment so the advanced checkpoint floor is persisted in its header.
type PendingRotation struct {
	done <-chan error
}

func (PendingRotation) rotation() {}

// Wait blocks until the requested rotation completes or fails.
func (r PendingRotation) Wait() error { return <-r.done }

// CheckpointStep is the sealed result of AdvanceCheckpoint.
type CheckpointStep interface {
	checkpointStep()
}

// CheckpointClosed reports that the CommitLog is already closed.
type CheckpointClosed struct{}

func (CheckpointClosed) checkpointStep() {}

// CheckpointAfterCommit reports that the requested LSN exceeds Committed.
type CheckpointAfterCommit struct{ Committed logentry.LSN }

func (CheckpointAfterCommit) checkpointStep() {}

// CheckpointFailed reports that the CommitLog has already failed with Err.
type CheckpointFailed struct{ Err error }

func (CheckpointFailed) checkpointStep() {}

// CheckpointNoop reports that lsn is at or below the shard's current
// checkpoint floor, so nothing changed and no reclamation is needed.
type CheckpointNoop struct{}

func (CheckpointNoop) checkpointStep() {}

// CheckpointAdvanced reports that the shard's checkpoint floor advanced, with
// Rotation describing whether to wait for segment rotation before reclaiming
// older segments.
type CheckpointAdvanced struct{ Rotation Rotation }

func (CheckpointAdvanced) checkpointStep() {}

// WaitResult is the sealed result of CheckWaitCommitted.
type WaitResult interface {
	waitResult()
}

// WaitDone reports that the entry is already committed.
type WaitDone struct{}

func (WaitDone) waitResult() {}

// WaitPending supplies the channel closed on the next state change of the shard.
type WaitPending struct{ Changed <-chan struct{} }

func (WaitPending) waitResult() {}

// WaitClosed reports that the CommitLog is closed.
type WaitClosed struct{}

func (WaitClosed) waitResult() {}

// WaitNoEntry reports that the requested ticket does not exist on the shard.
type WaitNoEntry struct{ Last logentry.LSN }

func (WaitNoEntry) waitResult() {}

// WaitFailed reports that the CommitLog failed before committing the entry.
type WaitFailed struct{ Err error }

func (WaitFailed) waitResult() {}

// RunDecision is the sealed result of CheckRunPosition.
type RunDecision interface {
	runDecision()
}

// RunReady reports that next is committed and above the checkpoint floor.
type RunReady struct{}

func (RunReady) runDecision() {}

// RunWait supplies the channel closed on the next state change of the shard.
type RunWait struct{ Changed <-chan struct{} }

func (RunWait) runDecision() {}

// RunClosed reports that the CommitLog is closed.
type RunClosed struct{}

func (RunClosed) runDecision() {}

// RunAhead reports that the state machine applied past Committed.
type RunAhead struct{ Committed logentry.LSN }

func (RunAhead) runDecision() {}

// RunDropped reports that next is at or below Checkpointed.
type RunDropped struct{ Checkpointed logentry.LSN }

func (RunDropped) runDecision() {}

// RunFailed reports that the CommitLog failed before committing next.
type RunFailed struct{ Err error }

func (RunFailed) runDecision() {}

// WriteStep is the sealed next action returned by NextWrite to the writer loop.
type WriteStep interface {
	writeStep()
}

// StopWrite tells the writer loop to exit.
type StopWrite struct{}

func (StopWrite) writeStep() {}

// WaitWrite supplies the wake channel to wait on until new work arrives.
type WaitWrite struct{ Wake <-chan struct{} }

func (WaitWrite) writeStep() {}

// RotateSegment asks the writer loop to start a new segment and reply with err.
type RotateSegment struct{ done chan error }

func (RotateSegment) writeStep() {}

// Reply sends the rotation result back to the waiting checkpoint caller.
func (r RotateSegment) Reply(err error) { r.done <- err }

// WriteToSegment writes Group to the current tail segment Seg without rotating.
type WriteToSegment struct {
	Group *Group
	Seg   SegmentMeta
}

func (WriteToSegment) writeStep() {}

// RotateAndWriteGroup starts a new segment and writes Group to it. Full is
// true when rotation occurs because the previous segment reached the size
// limit rather than solely to record a new shard in the segment header.
type RotateAndWriteGroup struct {
	Group *Group
	Full  bool
}

func (RotateAndWriteGroup) writeStep() {}

// FrameSnapshot is a consistent snapshot of surviving segments and shard
// commit targets for ScanFrames.
type FrameSnapshot struct {
	Segments []SegmentMeta
	ShardIDs map[ShardNum]ids.ShardID
	Targets  map[ShardNum]logentry.LSN
}

// State owns the single mutex protecting CommitLog metadata and coordination.
type State struct {
	mu sync.Mutex

	closed             bool
	failed             error
	retainUntilShipped bool
	nextSeq            SegmentSeq
	nextShardNum       ShardNum
	nextHandleID       HandleID

	shardsByID  map[ids.ShardID]*Shard
	shardsByNum map[ShardNum]*Shard
	handles     map[HandleID]func()

	// persistedShards and persistedCheckpointed reflect the shard table
	// written into the header of the newest segment.
	persistedShards       map[ShardNum]bool
	persistedCheckpointed map[ShardNum]logentry.LSN

	segments            []segmentEntry
	pending             []*Group
	gate                *gate.Gate
	unwrittenEntryBytes int64
	lastShard           *Shard
	lastLSN             logentry.LSN

	rotateReq chan error
	wake      chan struct{}
}

// closedChan is returned by CaughtUp when every accepted entry is committed.
var closedChan = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// New constructs a State initialized from recovered metadata.
func New(cfg Config) *State {
	s := &State{
		retainUntilShipped:    cfg.RetainUntilShipped,
		nextSeq:               cfg.NextSeq,
		nextShardNum:          cfg.NextShardNum,
		shardsByID:            make(map[ids.ShardID]*Shard, len(cfg.Shards)),
		shardsByNum:           make(map[ShardNum]*Shard, len(cfg.Shards)),
		handles:               make(map[HandleID]func()),
		persistedShards:       make(map[ShardNum]bool, len(cfg.Shards)),
		persistedCheckpointed: make(map[ShardNum]logentry.LSN, len(cfg.Shards)),
		segments:              make([]segmentEntry, len(cfg.Segments)),
		wake:                  make(chan struct{}, 1),
	}
	for _, r := range cfg.Shards {
		sh := &Shard{
			num:          r.Num,
			id:           r.ID,
			next:         r.Committed + 1,
			committed:    r.Committed,
			checkpointed: r.Checkpointed,
			changed:      make(chan struct{}),
		}
		s.shardsByID[r.ID] = sh
		s.shardsByNum[r.Num] = sh
		s.persistedShards[r.Num] = true
		s.persistedCheckpointed[r.Num] = r.Checkpointed
	}
	for i, seg := range cfg.Segments {
		var firstFrameAt opt.Val[time.Time]
		if seg.Meta.HasFrames() {
			firstFrameAt = opt.Some(cfg.Now)
		}
		s.segments[i] = segmentEntry{meta: seg.Meta, shards: maps.Clone(seg.Shards), firstFrameAt: firstFrameAt}
	}
	s.initGateLocked(cfg.Gate, cfg.Segments)
	return s
}

func (s *State) wakeLocked() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// CaughtUp returns a channel closed once the writer commits the entries that
// Enqueue accepted before this call, or immediately when they are committed.
// After a failure the channel stays open; the writer exit signals quiescence.
func (s *State) CaughtUp() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	sh, lsn := s.lastShard, s.lastLSN
	if sh == nil || sh.committed >= lsn {
		return closedChan
	}
	i, found := slices.BinarySearchFunc(sh.commitWaits, lsn, func(w commitWait, lsn logentry.LSN) int {
		return cmp.Compare(w.lsn, lsn)
	})
	if !found {
		sh.commitWaits = slices.Insert(sh.commitWaits, i, commitWait{lsn: lsn, done: make(chan struct{})})
	}
	return sh.commitWaits[i].done
}

// OpenShard registers a new handle (and shard if unknown) unless closed.
func (s *State) OpenShard(id ids.ShardID, stopLeading func()) (*Shard, HandleID, logentry.LSN, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, 0, 0, journal.ErrClosed
	}
	sh := s.ensureShardLocked(id)
	hid := s.nextHandleID
	s.nextHandleID++
	s.handles[hid] = stopLeading
	return sh, hid, sh.committed, nil
}

func (s *State) ensureShardLocked(id ids.ShardID) *Shard {
	sh, ok := s.shardsByID[id]
	if !ok {
		num := s.nextShardNum
		s.nextShardNum++
		sh = &Shard{
			num:     num,
			id:      id,
			next:    1,
			changed: make(chan struct{}),
		}
		s.shardsByID[id] = sh
		s.shardsByNum[num] = sh
	}
	return sh
}

// CloseHandleAndWait removes hid and waits until all entries already accepted
// for sh commit, fail, or the CommitLog closes.
func (s *State) CloseHandleAndWait(sh *Shard, hid HandleID) error {
	s.mu.Lock()
	delete(s.handles, hid)
	target := sh.next - 1
	sh.notify()
	for sh.committed < target && s.failed == nil && !s.closed {
		changed := sh.changed
		s.mu.Unlock()
		<-changed
		s.mu.Lock()
	}
	err := s.failed
	s.mu.Unlock()
	return err
}

// BeginClose marks the state closed, wakes all waiters and the writer, and
// returns the leadership stoppers for every previously open handle.
func (s *State) BeginClose() ([]func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, journal.ErrClosed
	}
	s.closed = true
	s.gate.Close()
	for _, sh := range s.shardsByNum {
		sh.notify()
	}
	stoppers := slices.Collect(maps.Values(s.handles))
	s.handles = nil
	s.wakeLocked()
	return stoppers, nil
}

// IsClosed reports whether BeginClose has succeeded.
func (s *State) IsClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// Failed returns the fatal error recorded by Fail, or nil.
func (s *State) Failed() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failed
}

// Fail records err as the first fatal error, clears pending batches, replies
// to any pending rotation request, and wakes all waiters and the writer.
func (s *State) Fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return
	}
	s.failed = err
	s.pending = nil
	s.gate.Close()
	if s.rotateReq != nil {
		ch := s.rotateReq
		s.rotateReq = nil
		ch <- err
	}
	for _, sh := range s.shardsByNum {
		sh.notify()
	}
	s.wakeLocked()
}

// PendingBytes returns the total WAL bytes from the oldest segment containing
// an uncheckpointed entry through the newest segment, or 0 if none remain.
func (s *State) PendingBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bytesFromFirstLocked(func(num ShardNum, span ShardSpan) bool {
		return span.Last > s.shardsByNum[num].checkpointed
	})
}

// UnshippedBytes returns the total WAL bytes from the oldest segment containing
// an unshipped entry through the newest segment when RetainUntilShipped is
// enabled, or 0 otherwise.
func (s *State) UnshippedBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.retainUntilShipped {
		return 0
	}
	return s.bytesFromFirstLocked(func(num ShardNum, span ShardSpan) bool {
		return span.Last > s.shardsByNum[num].shipped
	})
}

func (s *State) bytesFromFirstLocked(match func(ShardNum, ShardSpan) bool) int64 {
	first := -1
	for i, seg := range s.segments {
		for num, span := range seg.shards {
			if match(num, span) {
				first = i
				break
			}
		}
		if first >= 0 {
			break
		}
	}
	if first < 0 {
		return 0
	}
	var total int64
	for _, seg := range s.segments[first:] {
		total += seg.meta.End - seg.meta.Start
	}
	return total
}

// PinnedCloneBytes returns the total WAL bytes from the oldest segment
// containing an entry at or after any shard's active clone floor through the
// newest segment, or 0 if no segment is pinned by a clone floor.
func (s *State) PinnedCloneBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bytesFromFirstLocked(func(num ShardNum, span ShardSpan) bool {
		floor, ok := s.shardsByNum[num].cloneFloor.Get()
		return ok && span.Last >= floor
	})
}

// OldestSegmentAge returns the age on the monotonic clock passed as now of the
// oldest surviving segment containing at least one frame, or opt.None when no
// segment contains frames.
func (s *State) OldestSegmentAge(now time.Time) opt.Val[time.Duration] {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, seg := range s.segments {
		if !seg.meta.HasFrames() {
			continue
		}
		if t, ok := seg.firstFrameAt.Get(); ok {
			return opt.Some(max(now.Sub(t), 0))
		}
	}
	return opt.None[time.Duration]()
}

// OldestPinnedCloneSegmentAge returns the age on the monotonic clock passed as
// now of the oldest closed segment containing at least one frame whose
// reclamation is blocked by a shard's clone floor, or opt.None if no closed
// segment with frames is blocked by one.
func (s *State) OldestPinnedCloneSegmentAge(now time.Time) opt.Val[time.Duration] {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.segments) < 2 {
		return opt.None[time.Duration]()
	}
	for _, seg := range s.segments[:len(s.segments)-1] {
		if !seg.meta.HasFrames() {
			continue
		}
		if s.blockedByCloneFloorLocked(seg) {
			if t, ok := seg.firstFrameAt.Get(); ok {
				return opt.Some(max(now.Sub(t), 0))
			}
		}
	}
	return opt.None[time.Duration]()
}

func (s *State) blockedByCloneFloorLocked(seg segmentEntry) bool {
	pinned := false
	for num, span := range seg.shards {
		sh := s.shardsByNum[num]
		if sh.checkpointed < span.Last {
			return false
		}
		if s.retainUntilShipped && sh.shipped < span.Last {
			return false
		}
		if floor, ok := sh.cloneFloor.Get(); ok && span.Last >= floor {
			pinned = true
		}
	}
	return pinned
}

// Enqueue assigns the next LSN on sh, appends the encoded entry to the tail
// pending group (starting a new group when needed), and wakes the writer.
func (s *State) Enqueue(sh *Shard, data []byte, maxGroup int) EnqueueResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return EnqueueClosed{}
	case s.failed != nil:
		return EnqueueFailed{Err: s.failed}
	}
	entrySize := gate.EntryBytes(data)
	if full, ok := s.gate.Take(entrySize).Get(); ok {
		return EnqueueFull{Opened: full.Opened}
	}
	lsn := sh.next
	sh.next++

	var g *Group
	if n := len(s.pending); n > 0 {
		g = s.pending[n-1]
	}
	if g == nil || len(g.Buf)-walformat.FrameHeaderSize+int(entrySize) > maxGroup {
		g = &Group{Buf: make([]byte, walformat.FrameHeaderSize, walformat.FrameHeaderSize+int(entrySize))}
		s.pending = append(s.pending, g)
	}
	g.Buf = walformat.AppendEntry(g.Buf, sh.num, lsn, data)
	g.Count++
	g.EntryBytes += entrySize
	g.Entries = append(g.Entries, GroupEntry{ShardNum: sh.num, LSN: lsn})
	s.unwrittenEntryBytes += entrySize
	s.lastShard, s.lastLSN = sh, lsn
	s.wakeLocked()
	return Enqueued{LSN: lsn}
}

// CheckWaitCommitted inspects whether lsn in gotTerm is committed on sh.
func (s *State) CheckWaitCommitted(sh *Shard, gotTerm, wantTerm logentry.Term, lsn logentry.LSN) WaitResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return WaitClosed{}
	case gotTerm != wantTerm || lsn == 0 || lsn >= sh.next:
		return WaitNoEntry{Last: sh.next - 1}
	case lsn <= sh.committed:
		return WaitDone{}
	case s.failed != nil:
		return WaitFailed{Err: s.failed}
	default:
		return WaitPending{Changed: sh.changed}
	}
}

// CommittedLSN returns the last committed LSN of sh.
func (s *State) CommittedLSN(sh *Shard) logentry.LSN {
	s.mu.Lock()
	defer s.mu.Unlock()
	return sh.committed
}

// ReadLSN returns the last committed LSN of sh, or journal.ErrClosed.
func (s *State) ReadLSN(sh *Shard) (logentry.LSN, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, journal.ErrClosed
	}
	return sh.committed, nil
}

// StartRunResult is the outcome of StartRun.
type StartRunResult uint8

const (
	// StartRunOK reports that the caller now owns running sh's state machine.
	StartRunOK StartRunResult = iota + 1
	// StartRunClosed reports that the CommitLog is already closed.
	StartRunClosed
	// StartRunAlreadyRunning reports that another state machine is already running on sh.
	StartRunAlreadyRunning
)

// StartRun marks sh as running a state machine unless closed or already running.
func (s *State) StartRun(sh *Shard) StartRunResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return StartRunClosed
	case sh.running:
		return StartRunAlreadyRunning
	default:
		sh.running = true
		return StartRunOK
	}
}

// StopRun clears the running flag of sh.
func (s *State) StopRun(sh *Shard) {
	s.mu.Lock()
	sh.running = false
	s.mu.Unlock()
}

// CheckRunPosition checks whether next is ready to be read and applied on sh.
func (s *State) CheckRunPosition(sh *Shard, next logentry.LSN) RunDecision {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return RunClosed{}
	case next > sh.committed+1:
		return RunAhead{Committed: sh.committed}
	case next <= sh.checkpointed:
		return RunDropped{Checkpointed: sh.checkpointed}
	case next > sh.committed:
		if s.failed != nil {
			return RunFailed{Err: s.failed}
		}
		return RunWait{Changed: sh.changed}
	default:
		return RunReady{}
	}
}

// FindSegmentForShard returns the oldest surviving segment containing an entry
// for sh at or after next, along with sh's current checkpointed LSN.
func (s *State) FindSegmentForShard(sh *Shard, next logentry.LSN) (opt.Val[SegmentMeta], logentry.LSN) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, cand := range s.segments {
		span, ok := cand.shards[sh.num]
		if ok && span.Last >= next {
			return opt.Some(cand.meta), sh.checkpointed
		}
	}
	return opt.None[SegmentMeta](), sh.checkpointed
}

// FindShardRangeSegment locates the segment holding exact LSN next for sh. If
// next was already reclaimed, it returns opt.None and the first LSN still
// available (or sh.committed+1 when no entry at or after next remains).
func (s *State) FindShardRangeSegment(sh *Shard, next logentry.LSN) (seg opt.Val[SegmentMeta], firstAvailable logentry.LSN) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, cand := range s.segments {
		span, ok := cand.shards[sh.num]
		if ok && span.Last >= next {
			if span.First > next {
				return opt.None[SegmentMeta](), span.First
			}
			return opt.Some(cand.meta), span.First
		}
	}
	return opt.None[SegmentMeta](), sh.committed + 1
}

// SnapshotFrames returns a value snapshot of surviving segments and per-shard
// commit targets, or journal.ErrClosed if closed.
func (s *State) SnapshotFrames() (FrameSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return FrameSnapshot{}, journal.ErrClosed
	}
	segs := make([]SegmentMeta, len(s.segments))
	for i, seg := range s.segments {
		segs[i] = seg.meta
	}
	shardIDs := make(map[ShardNum]ids.ShardID, len(s.shardsByNum))
	targets := make(map[ShardNum]logentry.LSN, len(s.shardsByNum))
	for num, sh := range s.shardsByNum {
		shardIDs[num] = sh.id
		targets[num] = sh.committed
	}
	return FrameSnapshot{Segments: segs, ShardIDs: shardIDs, Targets: targets}, nil
}

// ShardIDs returns all shard IDs registered in the CommitLog, sorted lexically.
func (s *State) ShardIDs() []ids.ShardID {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Sorted(maps.Keys(s.shardsByID))
}

// ShardScanTarget returns the shard handle and committed target for id, or
// found=false when id is unknown or has no committed entries.
func (s *State) ShardScanTarget(id ids.ShardID) (sh *Shard, target logentry.LSN, found bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, 0, false, journal.ErrClosed
	}
	sh, ok := s.shardsByID[id]
	if !ok || sh.committed == 0 {
		return nil, 0, false, nil
	}
	return sh, sh.committed, true, nil
}

// ShardScanRangeTarget validates a range scan request (afterLSN, upToLSN] for
// id and returns the shard handle, or nil when the range is empty.
func (s *State) ShardScanRangeTarget(id ids.ShardID, afterLSN, upToLSN logentry.LSN) (*Shard, error) {
	if id == "" {
		return nil, errors.New("scan shard range: shard ID must not be empty")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, journal.ErrClosed
	}
	if afterLSN > upToLSN {
		return nil, fmt.Errorf("scan shard %q range (%d, %d]: start LSN exceeds end LSN", id, afterLSN, upToLSN)
	}
	sh, ok := s.shardsByID[id]
	if !ok {
		if upToLSN > 0 {
			return nil, fmt.Errorf("scan shard %q range (%d, %d]: the last committed LSN is 0", id, afterLSN, upToLSN)
		}
		return nil, nil
	}
	if upToLSN > sh.committed {
		return nil, fmt.Errorf("scan shard %q range (%d, %d]: the last committed LSN is %d", id, afterLSN, upToLSN, sh.committed)
	}
	if afterLSN == upToLSN {
		return nil, nil
	}
	return sh, nil
}

// MarkShipped advances id's shipped watermark monotonically to lsn and
// requests segment rotation when unblocking reclamation requires persisting an
// updated checkpoint floor first.
func (s *State) MarkShipped(id ids.ShardID, lsn logentry.LSN) (Rotation, error) {
	if id == "" {
		return NoRotation{}, errors.New("mark shard shipped: shard ID must not be empty")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return NoRotation{}, journal.ErrClosed
	case s.failed != nil:
		return NoRotation{}, s.failed
	}
	sh, ok := s.shardsByID[id]
	if !ok {
		if lsn == 0 {
			return NoRotation{}, nil
		}
		return NoRotation{}, fmt.Errorf("mark shard %q shipped at LSN %d: the last committed LSN is 0", id, lsn)
	}
	if lsn > sh.committed {
		return NoRotation{}, fmt.Errorf("mark shard %q shipped at LSN %d: the last committed LSN is %d", id, lsn, sh.committed)
	}
	if lsn <= sh.shipped {
		return NoRotation{}, nil
	}
	sh.shipped = lsn
	if s.needsReclaimRotationLocked() {
		return s.requestRotationLocked(), nil
	}
	return NoRotation{}, nil
}

// SetCloneFloor pins or monotonically advances id's clone retention floor when
// floor is Some, or releases it when floor is None. It requests segment
// rotation when unblocking reclamation requires persisting an updated
// checkpoint floor first.
func (s *State) SetCloneFloor(id ids.ShardID, floor opt.Val[logentry.LSN]) (Rotation, error) {
	if id == "" {
		return NoRotation{}, errors.New("set shard clone floor: shard ID must not be empty")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return NoRotation{}, journal.ErrClosed
	case s.failed != nil:
		return NoRotation{}, s.failed
	}
	if lsn, ok := floor.Get(); ok {
		if lsn == 0 {
			return NoRotation{}, fmt.Errorf("set clone floor for shard %q: LSN must be at least 1", id)
		}
		sh := s.ensureShardLocked(id)
		if cur, has := sh.cloneFloor.Get(); has && lsn <= cur {
			return NoRotation{}, nil
		}
		sh.cloneFloor = opt.Some(lsn)
		if s.needsReclaimRotationLocked() {
			return s.requestRotationLocked(), nil
		}
		return NoRotation{}, nil
	}
	sh, ok := s.shardsByID[id]
	if !ok || !sh.cloneFloor.IsSome() {
		return NoRotation{}, nil
	}
	sh.cloneFloor = opt.None[logentry.LSN]()
	if s.needsReclaimRotationLocked() {
		return s.requestRotationLocked(), nil
	}
	return NoRotation{}, nil
}

// AdvanceCheckpoint updates sh.checkpointed to lsn and schedules a segment
// rotation when needed to persist the new floor before reclaiming segments.
func (s *State) AdvanceCheckpoint(sh *Shard, lsn logentry.LSN) CheckpointStep {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return CheckpointClosed{}
	case lsn > sh.committed:
		return CheckpointAfterCommit{Committed: sh.committed}
	case lsn <= sh.checkpointed:
		return CheckpointNoop{}
	case s.failed != nil:
		return CheckpointFailed{Err: s.failed}
	}
	sh.checkpointed = lsn
	s.freeCheckpointedPrefixLocked()
	if !s.needsCheckpointRotationLocked(sh.num, lsn) {
		return CheckpointAdvanced{Rotation: NoRotation{}}
	}
	return CheckpointAdvanced{Rotation: s.requestRotationLocked()}
}

func (s *State) requestRotationLocked() Rotation {
	done := make(chan error, 1)
	s.rotateReq = done
	s.wakeLocked()
	return PendingRotation{done: done}
}

func (s *State) needsCheckpointRotationLocked(shardNum ShardNum, lsn logentry.LSN) bool {
	last := s.segments[len(s.segments)-1]
	if span, ok := last.shards[shardNum]; ok && span.First <= lsn {
		return true
	}
	return s.needsHeaderPersistRotationLocked(s.allCheckpointedLocked)
}

func (s *State) needsReclaimRotationLocked() bool {
	return s.needsHeaderPersistRotationLocked(s.canReclaimLocked)
}

func (s *State) needsHeaderPersistRotationLocked(eligible func(segmentEntry) bool) bool {
	if len(s.segments) < 2 || !eligible(s.segments[0]) {
		return false
	}
	for num, sh := range s.shardsByNum {
		if s.persistedCheckpointed[num] < sh.checkpointed {
			return true
		}
	}
	return false
}

func (s *State) allCheckpointedLocked(seg segmentEntry) bool {
	for num, span := range seg.shards {
		if s.shardsByNum[num].checkpointed < span.Last {
			return false
		}
	}
	return true
}

func (s *State) canReclaimLocked(seg segmentEntry) bool {
	if !s.allCheckpointedLocked(seg) {
		return false
	}
	for num, span := range seg.shards {
		sh := s.shardsByNum[num]
		if s.retainUntilShipped && sh.shipped < span.Last {
			return false
		}
		if floor, ok := sh.cloneFloor.Get(); ok && span.Last >= floor {
			return false
		}
	}
	return true
}

// NextWrite returns the next action for the single writer loop.
func (s *State) NextWrite(segmentSize int64) WriteStep {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return StopWrite{}
	}
	if s.rotateReq != nil {
		done := s.rotateReq
		s.rotateReq = nil
		return RotateSegment{done: done}
	}
	if len(s.pending) == 0 {
		if s.closed {
			return StopWrite{}
		}
		return WaitWrite{Wake: s.wake}
	}
	g := s.pending[0]
	s.pending[0] = nil
	s.pending = s.pending[1:]
	seg := s.segments[len(s.segments)-1].meta
	full := seg.HasFrames() && seg.End >= segmentSize
	newShard := false
	for _, e := range g.Entries {
		if !s.persistedShards[e.ShardNum] {
			newShard = true
			break
		}
	}
	if full || newShard {
		return RotateAndWriteGroup{Group: g, Full: full}
	}
	return WriteToSegment{Group: g, Seg: seg}
}

// PrepareNewSegment allocates the next segment sequence number and snapshots
// the shard table for the new segment header.
func (s *State) PrepareNewSegment() (SegmentSeq, []ShardRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seq := s.nextSeq
	s.nextSeq++
	records := make([]ShardRecord, 0, len(s.shardsByNum))
	for _, sh := range s.shardsByNum {
		records = append(records, ShardRecord{
			Num:          sh.num,
			ID:           sh.id,
			Committed:    sh.committed,
			Checkpointed: sh.checkpointed,
		})
	}
	return seq, records
}

// InstallSegment appends meta, replaces the persisted shard table with records,
// and pops the oldest segment if it is empty and another segment exists.
func (s *State) InstallSegment(meta SegmentMeta, records []ShardRecord) opt.Val[SegmentMeta] {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.segments = append(s.segments, segmentEntry{
		meta:   meta,
		shards: make(map[ShardNum]ShardSpan),
	})
	s.persistedShards = make(map[ShardNum]bool, len(records))
	s.persistedCheckpointed = make(map[ShardNum]logentry.LSN, len(records))
	for _, r := range records {
		s.persistedShards[r.Num] = true
		s.persistedCheckpointed[r.Num] = r.Checkpointed
	}
	if len(s.segments) >= 2 && !s.segments[0].meta.HasFrames() {
		drop := s.segments[0].meta
		s.segments = slices.Clone(s.segments[1:])
		return opt.Some(drop)
	}
	return opt.None[SegmentMeta]()
}

// TakeReclaimable pops and returns the oldest segment if at least two segments
// exist and every shard with entries in it has checkpointed past them,
// satisfies RetainUntilShipped (shipped >= span.Last) when enabled, and has no
// active clone floor retaining the segment (span.Last < floor).
func (s *State) TakeReclaimable() opt.Val[SegmentMeta] {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.segments) < 2 || !s.canReclaimLocked(s.segments[0]) {
		return opt.None[SegmentMeta]()
	}
	seg := s.segments[0].meta
	s.segments = slices.Clone(s.segments[1:])
	return opt.Some(seg)
}

// RecordCommitted advances the tail segment's end offset and shard spans,
// moves entryBytes from unwritten pending bytes to the tail segment, records
// now as the segment's first-frame timestamp when empty, and commits and
// notifies every shard with entries in the flushed frame.
func (s *State) RecordCommitted(frameLen int64, entries []GroupEntry, entryBytes int64, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.segments) == 0 {
		return errors.New("record committed CommitLog frame: no segment is installed")
	}
	if entryBytes < 0 || entryBytes > s.unwrittenEntryBytes {
		return fmt.Errorf("record committed CommitLog frame: entry bytes %d outside [0, %d]", entryBytes, s.unwrittenEntryBytes)
	}
	last := &s.segments[len(s.segments)-1]
	s.recordCommittedBytesLocked(last, entryBytes)
	if !last.firstFrameAt.IsSome() && frameLen > 0 {
		last.firstFrameAt = opt.Some(now)
	}
	last.meta.End += frameLen
	touched := make(map[ShardNum]struct{}, len(entries))
	for _, e := range entries {
		span, ok := last.shards[e.ShardNum]
		if !ok {
			span.First = e.LSN
		}
		if e.LSN > span.Last {
			span.Last = e.LSN
		}
		last.shards[e.ShardNum] = span

		sh := s.shardsByNum[e.ShardNum]
		if e.LSN > sh.committed {
			sh.committed = e.LSN
		}
		touched[e.ShardNum] = struct{}{}
	}
	for num := range touched {
		s.shardsByNum[num].notify()
	}
	return nil
}
