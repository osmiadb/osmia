// Package commitlog implements the node-shared CommitLog that persists
// entries across multiple shards in a single segmented write-ahead log (LOCK +
// %020d.wal).
//
// Each shard obtains a *ShardLog handle via CommitLog.Shard(id), which
// implements journal.Log. A single writer, a stage of the background
// executor, batches pending entries across all shards into one
// CRC32C-framed WriteAt and one fsync per group. The stage has caught up
// when the writer committed every entry that Append took, or failed.
//
// Every .wal segment header stores the full shard table
// {shard_num, shard_id, committed_lsn, checkpointed_lsn} as of segment creation,
// so idle shards whose entries lived only in deleted segments still recover
// exact committed, checkpointed, and next = committed + 1 LSNs, and detect
// AppliedLSN() < checkpointed as journal.ErrDataCorrupted. Because a segment
// is unlinked only after every shard with entries in it has checkpointed past
// them, recovery validates headers with their raw checkpointed_lsn values and
// then raises each shard's checkpointed LSN to at least the committed_lsn in
// the oldest surviving segment header (0 for shards only named in later
// headers).
//
// Only Cut requests a segment rotation outside full segments and new shards,
// and reclaims any closed segments eligible for removal; Checkpointed,
// MarkShipped, and SetCloneFloor reclaim already-closed segments without
// rotating. An old segment is unlinked (with a directory fsync per
// unlink) only after every shard with entries in that segment has advanced
// Checkpointed to at least its highest LSN in that segment, and—when
// RetainUntilShipped is true or a shard has an active clone floor—after
// MarkShipped passes that LSN and the segment holds no LSN at or after the
// clone floor. Any disk write or fsync failure marks the CommitLog broken and
// returns journal.ErrWriteFailed to all current and subsequent callers without
// advancing CommittedLSN for unsynced entries.
//
// Open gives a CommittedLSN only for entries that it made durable, because the
// process before it can stop between a write and its fsync, or stop after an
// fsync that failed. Only the last frame of the last segment, the names in
// the directory, and the name of the directory can be not durable. So each
// Open syncs the parent of the directory, writes the last frame again in
// place, syncs the segment, and syncs the directory. When one of these steps
// fails, Open fails with journal.ErrWriteFailed.
//
// A loss of power during the second write of the last frame can lose that
// frame on a device that does not keep the old bytes of the sector that it
// writes. A directory sync that failed in one start and succeeds in the next
// counts as durable.
//
// Synchronization is partitioned into single-lock owners ordered strictly from
// outer to inner by package boundaries:
//
//   - checkpointer (checkpoint.go) owns checkpointer.mu.
//   - internal/reclaim.Remover owns Remover.sem and accepts no rotation channel,
//     so Remover.sem cannot be held across a rotation wait.
//   - internal/segindex.Index owns Index.readMu and per-segment open read files.
//   - internal/logstate.State owns State.mu and all shard, batch, segment
//     metadata, and rotation-signaling state.
//   - internal/journal/gate.Gate owns Gate.mu; lock ordering is
//     State.mu -> Gate.mu -> Pool.mu. Gate.Press runs outside State.mu so
//     OnPress never runs under State.mu or Gate.mu.
//
// ShardLog.mu is a separate leaf lock guarding only handle closure.
package commitlog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/reclaim"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/segindex"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/walformat"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	// defaultSegmentSize is the segment size when Options does not set it.
	defaultSegmentSize = 64 << 20
	// smallSegmentSize is the segment size when Options does not set it,
	// with the small thresholds of the test-only build.
	smallSegmentSize = 4 << 10
	// maxEntrySize is the largest entry that Append takes.
	maxEntrySize = 1 << 30
	// maxGroupSize is the size of the payload at which a group takes no
	// more entries. A group of one entry can be larger.
	maxGroupSize = 16 << 20
	// readSize is about the size of the frames that Run reads at once.
	readSize = 1 << 20
)

// Options are the settings of a CommitLog. The zero value holds the defaults.
type Options struct {
	// SegmentSize is the size in bytes at which the CommitLog starts a new
	// segment. A segment holds at least one frame, so a segment can grow
	// past this size by one frame. 0 means 64 MiB.
	SegmentSize int64

	// Clock measures physical fsync durations for metrics. nil means clock.Real{}.
	Clock clock.Clock

	// Metrics, when non-nil, receives CommitLog fsync duration and group size
	// observations on every physical group fsync.
	Metrics *metrics.Registry

	// Executor is the executor of the background work of the CommitLog.
	// When it is nil, Open makes one of its own in the free mode, and Close
	// closes it.
	Executor *background.Executor

	// RetainUntilShipped, when true, prevents reclaiming any closed segment
	// until every shard span in it has also been marked shipped via
	// MarkShipped.
	RetainUntilShipped bool

	// Gate tracks node-wide pending WAL and unapplied entry bytes. It must not
	// be nil.
	Gate *gate.Gate

	maxEntry int
	maxGroup int
}

// CommitLog is a node-shared multi-shard journal. The zero value is not
// usable. Call Open.
type CommitLog struct {
	maxEntry int
	maxGroup int
	gate     *gate.Gate
	state    *logstate.State
	index    *segindex.Index
	writer   *segmentWriter
	cp       *checkpointer
}

func writeFailed(err error) error { return diskerr.WriteFailed(err) }
func corrupted(err error) error   { return diskerr.Corrupted(err) }

// Open opens a disk-backed CommitLog in dir on fsys, creating dir if needed
// (its parent must exist), acquiring LOCK, recovering segments, and starting
// the group-commit writer as a stage of the executor of opts.
func Open(fsys vfs.FS, dir string, opts Options) (*CommitLog, error) {
	if opts.Gate == nil {
		return nil, errors.New("open CommitLog: gate must not be nil")
	}
	segmentSize := opts.SegmentSize
	if segmentSize <= 0 {
		segmentSize = testport.Threshold(defaultSegmentSize, smallSegmentSize)
	}
	maxEntry := opts.maxEntry
	if maxEntry <= 0 {
		maxEntry = maxEntrySize
	}
	maxGroup := opts.maxGroup
	if maxGroup <= 0 {
		maxGroup = maxGroupSize
	}
	clk := opts.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	if err := makeDir(fsys, dir); err != nil {
		return nil, err
	}
	lock, err := fsys.Lock(filepath.Join(dir, lockName))
	if err != nil {
		return nil, fmt.Errorf("lock the CommitLog directory %s: %w", dir, err)
	}
	rec, err := recoverCommitLog(fsys, dir)
	if err != nil {
		if rec.file != nil {
			if cerr := rec.file.Close(); cerr != nil {
				err = errors.Join(err, fmt.Errorf("close the last CommitLog segment: %w", cerr))
			}
		}
		if cerr := lock.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("unlock the CommitLog directory %s: %w", dir, cerr))
		}
		return nil, fmt.Errorf("open the CommitLog in %s: %w", dir, err)
	}
	executor := opts.Executor
	ownsExecutor := false
	if executor == nil {
		executor, ownsExecutor = background.New(background.Options{Clock: clk}), true
	}

	g := opts.Gate
	initialMetas := make([]logstate.SegmentMeta, len(rec.segments))
	for i, seg := range rec.segments {
		initialMetas[i] = seg.Meta
	}
	state := logstate.New(logstate.Config{
		NextSeq:            rec.nextSeq,
		NextShardNum:       rec.nextShardNum,
		RetainUntilShipped: opts.RetainUntilShipped,
		Now:                clock.Monotonic(),
		Gate:               g,
		Shards:             rec.shards,
		Segments:           rec.segments,
	})
	index := segindex.New(fsys, state, initialMetas)
	remover := reclaim.New(fsys, dir, index)
	writer := &segmentWriter{
		fsys:        fsys,
		dir:         dir,
		segmentSize: segmentSize,
		clock:       clk,
		metrics:     opts.Metrics,
		state:       state,
		remover:     remover,
		file:        rec.file,
	}
	cp := &checkpointer{
		dir:          dir,
		state:        state,
		remover:      remover,
		index:        index,
		writer:       writer,
		lock:         lock,
		executor:     executor,
		ownsExecutor: ownsExecutor,
	}
	// The writer does not read the context of the stage: it returns after
	// Close, once it wrote the entries that wait, or after a failure, which
	// it keeps in state.
	writer.stage = executor.Stage("commitlog writer", func(context.Context) error {
		writer.write()
		return nil
	}, state.CaughtUp)

	return &CommitLog{
		maxEntry: maxEntry,
		maxGroup: maxGroup,
		gate:     g,
		state:    state,
		index:    index,
		writer:   writer,
		cp:       cp,
	}, nil
}

// makeDir makes the directory dir when it does not exist, and syncs its
// parent. It syncs the parent also when dir exists, because a stop of the
// process during an earlier Open can leave a directory whose name is not
// durable.
func makeDir(fsys vfs.FS, dir string) error {
	dir = filepath.Clean(dir)
	parent := filepath.Dir(dir)
	info, err := fsys.Stat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if err := fsys.Mkdir(dir); err != nil {
			return fmt.Errorf("make the CommitLog directory %s: %w", dir, err)
		}
	case err != nil:
		return fmt.Errorf("open the CommitLog directory %s: %w", dir, err)
	case !info.IsDir():
		return fmt.Errorf("open the CommitLog directory %s: a file that is not a directory has this name", dir)
	}
	if parent == dir {
		return nil
	}
	return reclaim.SyncDir(fsys, parent)
}

func (c *CommitLog) caughtUp() <-chan struct{} {
	return c.state.CaughtUp()
}

// Shard returns a *ShardLog handle for the named shard, creating its shard
// entry if it has not been registered yet.
func (c *CommitLog) Shard(id ids.ShardID) (*ShardLog, error) {
	if id == "" {
		return nil, errors.New("open shard log: shard ID must not be empty")
	}
	s := &ShardLog{log: c, leading: make(chan struct{})}
	sh, hid, ready, err := c.state.OpenShard(id, s.stopLeading)
	if err != nil {
		return nil, err
	}
	s.shard = sh
	s.handleID = hid
	s.ready = ready
	return s, nil
}

// ShardIDs returns all shard IDs registered in the CommitLog, sorted lexically.
func (c *CommitLog) ShardIDs() []ids.ShardID {
	return c.state.ShardIDs()
}

// PendingBytes returns the total WAL bytes from the oldest uncheckpointed
// segment offset through the end of the newest segment, or 0 if all shards
// have checkpointed up to their committed LSNs.
func (c *CommitLog) PendingBytes() int64 {
	return c.state.PendingBytes()
}

// UnshippedBytes returns the total WAL bytes from the oldest segment holding
// an unshipped entry through the newest segment when RetainUntilShipped is
// enabled, or 0 otherwise.
func (c *CommitLog) UnshippedBytes() int64 {
	return c.state.UnshippedBytes()
}

// Cut rotates the active segment when it holds at least one frame so every
// entry committed before Cut sits in a sealed segment, and reclaims any closed
// segments eligible for removal. It is a no-op when the active segment holds
// no frames.
func (c *CommitLog) Cut() error {
	return c.cp.cut()
}

// MarkShipped advances shardID's shipped LSN monotonically to lsn and reclaims
// any closed segments that are now eligible for removal.
func (c *CommitLog) MarkShipped(shardID ids.ShardID, lsn logentry.LSN) error {
	return c.cp.markShipped(shardID, lsn)
}

// SetCloneFloor pins or advances shardID's clone retention floor when floor is
// Some (keeping every segment holding an entry at or after that LSN), or
// releases the floor when floor is None, reclaiming any newly eligible closed
// segments.
func (c *CommitLog) SetCloneFloor(shardID ids.ShardID, floor opt.Val[logentry.LSN]) error {
	return c.cp.setCloneFloor(shardID, floor)
}

// PinnedCloneBytes returns the total WAL bytes from the oldest segment holding
// an entry at or after any shard's clone floor through the newest segment.
func (c *CommitLog) PinnedCloneBytes() int64 {
	return c.state.PinnedCloneBytes()
}

// OldestSegmentAge returns the age on clock.Monotonic since the first frame
// was written to the oldest surviving segment containing frames (or since open
// for a recovered segment with frames), or opt.None when no segment contains
// frames.
func (c *CommitLog) OldestSegmentAge() opt.Val[time.Duration] {
	return c.state.OldestSegmentAge(clock.Monotonic())
}

// OldestPinnedCloneSegmentAge returns the age on clock.Monotonic since the
// first frame was written to the oldest closed segment containing frames whose
// reclamation is blocked by a shard's clone floor (or since open for a
// recovered segment with frames), or opt.None when no closed segment with
// frames is blocked by one.
func (c *CommitLog) OldestPinnedCloneSegmentAge() opt.Val[time.Duration] {
	return c.state.OldestPinnedCloneSegmentAge(clock.Monotonic())
}

// Close flushes all accepted pending entries (unless a write failure already
// broke the CommitLog), stops the writer, and closes the segment file and
// directory lock.
func (c *CommitLog) Close() error {
	stoppers, err := c.state.BeginClose()
	if err != nil {
		return err
	}
	for _, stop := range stoppers {
		stop()
	}
	runErr := c.writer.stage.Stop()
	return c.cp.close(runErr)
}

type cursor struct {
	path string
	off  int64
}

type readEntry struct {
	lsn  logentry.LSN
	data []byte
}

func dropped(shardID ids.ShardID, next, checkpointed logentry.LSN) error {
	return corrupted(fmt.Errorf("pass the entry of shard %q at LSN %d to the state machine: a checkpoint at LSN %d holds the entries up to it, and the state is at LSN %d", shardID, next, checkpointed, next-1))
}

func (c *CommitLog) readShard(sh *logstate.Shard, cur *cursor, next logentry.LSN) ([]readEntry, error) {
	segOpt, checkpointed, err := c.index.FindShardSegment(sh, next)
	if err != nil {
		return nil, err
	}
	seg, ok := segOpt.Get()
	if !ok {
		return nil, dropped(sh.ID(), next, checkpointed)
	}
	if cur.path != seg.Path {
		*cur = cursor{path: seg.Path, off: seg.Start}
	}
	out, err := readShardFrames(c.index, cur, sh.Num(), next, seg)
	if err != nil {
		if errors.Is(err, journal.ErrClosed) {
			return nil, err
		}
		if errors.Is(err, fs.ErrNotExist) {
			segOpt2, cp2, err2 := c.index.FindShardSegment(sh, next)
			if errors.Is(err2, journal.ErrClosed) {
				return nil, err2
			}
			if err2 == nil {
				if seg2, ok2 := segOpt2.Get(); !ok2 || seg2.Seq != seg.Seq {
					return nil, dropped(sh.ID(), next, cp2)
				}
			}
		}
		return nil, err
	}
	return out, nil
}

// FrameEntry is one shard entry decoded from a physical CommitLog frame.
type FrameEntry struct {
	ShardID ids.ShardID
	LSN     logentry.LSN
	Data    []byte
}

// ScanFrames reads every committed physical frame present in the surviving
// segments of c in frame order, passing the shard entries of each frame to fn.
func (c *CommitLog) ScanFrames(ctx context.Context, fn func([]FrameEntry) error) error {
	snap, err := c.state.SnapshotFrames()
	if err != nil {
		return err
	}
	for _, seg := range snap.Segments {
		for off := seg.Start; off < seg.End; {
			if err := ctx.Err(); err != nil {
				return err
			}
			if c.state.IsClosed() {
				return journal.ErrClosed
			}
			frames, nextOff, err := c.readFrameBatch(seg, off, snap.ShardIDs, snap.Targets)
			if err != nil {
				return err
			}
			for _, frame := range frames {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := fn(frame); err != nil {
					return err
				}
			}
			off = nextOff
		}
	}
	return nil
}

func (c *CommitLog) readFrameBatch(seg logstate.SegmentMeta, off int64, shardIDs map[logstate.ShardNum]ids.ShardID, targets map[logstate.ShardNum]logentry.LSN) ([][]FrameEntry, int64, error) {
	var frames [][]FrameEntry
	nextOff := off
	header := make([]byte, walformat.FrameHeaderSize)
	for read := int64(0); nextOff < seg.End && read < readSize; {
		where := func(err error) error {
			return corrupted(fmt.Errorf("read the frame at offset %d of the CommitLog segment %s: %w", nextOff, seg.Path, err))
		}
		if err := readAt(c.index, seg, header, nextOff); err != nil {
			if errors.Is(err, journal.ErrClosed) {
				return nil, nextOff, err
			}
			return nil, nextOff, where(err)
		}
		h, err := walformat.DecodeFrameHeader(header)
		if err != nil {
			return nil, nextOff, where(err)
		}
		size := h.Size()
		if nextOff+size > seg.End {
			return nil, nextOff, where(fmt.Errorf("the frame has %d bytes, and the committed frames of the segment end %d bytes after its start", size, seg.End-nextOff))
		}
		buf := make([]byte, size)
		if err := readAt(c.index, seg, buf, nextOff); err != nil {
			if errors.Is(err, journal.ErrClosed) {
				return nil, nextOff, err
			}
			return nil, nextOff, where(err)
		}
		_, entries, err := walformat.DecodeFrame(buf)
		if err != nil {
			return nil, nextOff, where(err)
		}
		var frame []FrameEntry
		for _, e := range entries {
			if e.LSN > targets[e.ShardNum] {
				continue
			}
			id, ok := shardIDs[e.ShardNum]
			if !ok {
				return nil, nextOff, where(fmt.Errorf("frame entry references unknown shard number %d", e.ShardNum))
			}
			frame = append(frame, FrameEntry{
				ShardID: id,
				LSN:     e.LSN,
				Data:    bytes.Clone(e.Data),
			})
		}
		if len(frame) > 0 {
			frames = append(frames, frame)
		}
		nextOff += size
		read += size
	}
	return frames, nextOff, nil
}

// ScanShard reads every committed entry of shardID present in the surviving
// segments of c in LSN order from LSN 1 up to the shard's committed LSN
// (ignoring recorded checkpoint floors so archived segment sets can be
// replayed from the start), and calls fn for each entry.
func (c *CommitLog) ScanShard(ctx context.Context, shardID ids.ShardID, fn func(logentry.LSN, []byte) error) error {
	sh, target, found, err := c.state.ShardScanTarget(shardID)
	if err != nil || !found {
		return err
	}
	var cur cursor
	for next := logentry.LSN(1); next <= target; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if c.state.IsClosed() {
			return journal.ErrClosed
		}
		entries, err := c.readShard(sh, &cur, next)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if e.lsn > target {
				return nil
			}
			if err := fn(e.lsn, e.data); err != nil {
				return err
			}
			next = e.lsn + 1
		}
	}
	return nil
}

// readShardFrames scans frames from cur.off up to seg.End until at least one
// entry for shardNum at or after next has been read and readSize bytes of
// frames have been scanned, or cur.off reaches seg.End.
func readShardFrames(idx *segindex.Index, cur *cursor, shardNum logstate.ShardNum, next logentry.LSN, seg logstate.SegmentMeta) ([]readEntry, error) {
	var out []readEntry
	header := make([]byte, walformat.FrameHeaderSize)
	expectedNext := next
	for read := int64(0); cur.off < seg.End && (len(out) == 0 || read < readSize); {
		where := func(err error) error {
			return corrupted(fmt.Errorf("read the frame at offset %d of the CommitLog segment %s: %w", cur.off, seg.Path, err))
		}
		if err := readAt(idx, seg, header, cur.off); err != nil {
			if errors.Is(err, journal.ErrClosed) {
				return nil, err
			}
			return nil, where(err)
		}
		h, err := walformat.DecodeFrameHeader(header)
		if err != nil {
			return nil, where(err)
		}
		size := h.Size()
		if cur.off+size > seg.End {
			return nil, where(fmt.Errorf("the frame has %d bytes, and the committed frames of the segment end %d bytes after its start", size, seg.End-cur.off))
		}
		buf := make([]byte, size)
		if err := readAt(idx, seg, buf, cur.off); err != nil {
			if errors.Is(err, journal.ErrClosed) {
				return nil, err
			}
			return nil, where(err)
		}
		_, entries, err := walformat.DecodeFrame(buf)
		if err != nil {
			return nil, where(err)
		}
		for _, e := range entries {
			if e.ShardNum != shardNum || e.LSN < expectedNext {
				continue
			}
			if e.LSN != expectedNext {
				return nil, where(fmt.Errorf("the frame has shard entry at LSN %d, expected %d", e.LSN, expectedNext))
			}
			out = append(out, readEntry{lsn: e.LSN, data: e.Data})
			expectedNext = e.LSN + 1
		}
		cur.off += size
		read += size
	}
	if len(out) == 0 {
		return nil, corrupted(fmt.Errorf("read shard %d entry at LSN %d from CommitLog segment %s: entry missing", shardNum, next, seg.Path))
	}
	return out, nil
}

func readAt(idx *segindex.Index, seg logstate.SegmentMeta, p []byte, off int64) error {
	n, err := idx.ReadAt(seg, p, off)
	if n == len(p) {
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		return fmt.Errorf("the file ends %d bytes after offset %d, before the %d bytes to read", n, off, len(p))
	}
	return err
}
