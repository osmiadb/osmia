// Package commitlog implements the node-shared CommitLog that persists
// entries across multiple shards in a single segmented write-ahead log (LOCK +
// %020d.wal) or in memory (OpenMem).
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
// AppliedLSN() < checkpointed as journal.ErrDataCorrupted.
//
// An old segment is unlinked (with a directory fsync per unlink) only after
// every shard with entries in that segment has advanced Checkpointed to at
// least its highest LSN in that segment. Any disk write or fsync failure marks
// the CommitLog broken and returns journal.ErrWriteFailed to all current and
// subsequent callers without advancing CommittedLSN for unsynced entries.
package commitlog

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/metrics"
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

	maxEntry int
	maxGroup int
}

// CommitLog is a node-shared multi-shard journal. The zero value is not
// usable. Call Open or OpenMem.
type CommitLog struct {
	mem         bool
	fsys        vfs.FS
	dir         string
	segmentSize int64
	maxEntry    int
	maxGroup    int
	clock       clock.Clock
	metrics     *metrics.Registry
	lock        io.Closer
	// executor is the executor of Options. ownsExecutor is true when Open
	// made it.
	executor     *background.Executor
	ownsExecutor bool

	// Lock ordering: checkpointMu -> removeMu -> readMu -> mu.
	// removeMu must never be held across <-rotateDone.
	checkpointMu sync.Mutex
	removeMu     chan struct{}
	readMu       sync.RWMutex
	mu           sync.Mutex

	closed       bool
	failed       error
	nextSeq      uint64
	nextShardNum uint32
	shardsByID   map[string]*shardState
	shardsByNum  map[uint32]*shardState
	// handles holds the ShardLogs that Shard returned and that are not
	// closed. Close ends their leadership.
	handles map[*ShardLog]struct{}

	// persistedShards and persistedCheckpointed reflect the shard table
	// written into the header of the newest segment.
	persistedShards       map[uint32]bool
	persistedCheckpointed map[uint32]logentry.LSN

	// memPendingBytes tracks uncheckpointed entry bytes in OpenMem mode.
	memPendingBytes int64

	segments []*segment
	pending  []*group
	// lastShard and lastLSN are the shard and the LSN of the last entry
	// that Append took for the writer, or nil before the first.
	lastShard *shardState
	lastLSN   logentry.LSN

	rotateReq  bool
	rotateDone chan error

	wake   chan struct{}
	writer *background.Stage
	file   vfs.File
}

// shardState holds per-shard LSNs and synchronization state. Guarded by c.mu.
type shardState struct {
	num          uint32
	id           string
	next         logentry.LSN
	committed    logentry.LSN
	checkpointed logentry.LSN
	running      bool
	changed      chan struct{}
	// commitWaits holds the channels of CommitLog.caughtUp that wait for
	// the commit of an entry of the shard, in the order of their LSNs, each
	// LSN once.
	commitWaits []commitWait

	// memEntries holds uncheckpointed entries in OpenMem mode.
	memEntries [][]byte
}

// commitWait is a channel of CommitLog.caughtUp, which notify closes when
// the shard committed lsn.
type commitWait struct {
	lsn  logentry.LSN
	done chan struct{}
}

// shardSpan records the first and last LSN of a shard within one segment.
type shardSpan struct {
	first logentry.LSN
	last  logentry.LSN
}

// segment describes one .wal segment file.
type segment struct {
	path      string
	seq       uint64
	start     int64
	end       int64
	hasFrames bool
	shards    map[uint32]shardSpan
	// reader is the file of the segment open for reading, which every read
	// of the segment shares. A copy of the segment shares it too.
	reader *segReader
}

// segReader is the file of a segment open for reading. A read opens it
// once, while it holds readMu for reading, and keeps it open for the next
// reads, so that the reads of the entries open each segment once, and not
// once for each wakeup. The removal of the segment and Close close it while
// they hold readMu for writing, so no read uses it then.
type segReader struct {
	mu sync.Mutex
	f  vfs.File
	// removed says that the segment left the CommitLog, and closed that
	// the CommitLog closed. Then no read opens the file again.
	removed, closed bool
}

// readFile returns the file of seg open for reading, and opens it when it is
// not open. The caller holds readMu for reading.
func (c *CommitLog) readFile(seg *segment) (vfs.File, error) {
	r := seg.reader
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.closed:
		return nil, journal.ErrClosed
	case r.removed:
		return nil, &fs.PathError{Op: "open", Path: seg.path, Err: fs.ErrNotExist}
	case r.f == nil:
		f, err := c.fsys.Open(seg.path)
		if err != nil {
			return nil, err
		}
		r.f = f
	}
	return r.f, nil
}

// close closes the file of the segment, when a read opened it, and makes
// the later reads fail: with journal.ErrClosed when closed is true, and as
// reads of a removed file otherwise. The caller holds readMu for writing.
func (r *segReader) close(path string, closed bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if closed {
		r.closed = true
	} else {
		r.removed = true
	}
	if r.f == nil {
		return nil
	}
	f := r.f
	r.f = nil
	if err := f.Close(); err != nil {
		return corrupted(fmt.Errorf("close the CommitLog segment %s after reads: %w", path, err))
	}
	return nil
}

// group is one batch of entries written and fsynced together.
type group struct {
	count   int
	buf     []byte
	entries []groupEntry
}

// groupEntry records the shard and LSN of one entry inside a group.
type groupEntry struct {
	shardNum uint32
	lsn      logentry.LSN
}

// ShardLog is a per-shard handle implementing journal.Log. It is the leader
// of term 1 from Shard until its Close or the Close of its CommitLog, ready
// from the LSN that the shard had committed when Shard returned it.
type ShardLog struct {
	log   *CommitLog
	state *shardState
	// ready is the committed LSN of the shard when Shard returned the
	// handle.
	ready logentry.LSN
	// leading is closed, once by endLeading, when the handle stops being
	// the leader: at its Close or at the Close of the CommitLog.
	leading    chan struct{}
	endLeading sync.Once

	mu     sync.Mutex
	closed bool
}

// term is the term of leadership of every ShardLog.
const term logentry.Term = 1

var _ journal.Log = (*ShardLog)(nil)

func writeFailed(err error) error { return diskerr.WriteFailed(err) }
func corrupted(err error) error   { return diskerr.Corrupted(err) }

// Open opens a disk-backed CommitLog in dir on fsys, creating dir if needed
// (its parent must exist), acquiring LOCK, recovering segments, and starting
// the group-commit writer as a stage of the executor of opts.
func Open(fsys vfs.FS, dir string, opts Options) (*CommitLog, error) {
	c := &CommitLog{
		fsys:                  fsys,
		dir:                   dir,
		segmentSize:           opts.SegmentSize,
		maxEntry:              opts.maxEntry,
		maxGroup:              opts.maxGroup,
		clock:                 opts.Clock,
		metrics:               opts.Metrics,
		shardsByID:            make(map[string]*shardState),
		shardsByNum:           make(map[uint32]*shardState),
		handles:               make(map[*ShardLog]struct{}),
		persistedShards:       make(map[uint32]bool),
		persistedCheckpointed: make(map[uint32]logentry.LSN),
		removeMu:              make(chan struct{}, 1),
		rotateDone:            make(chan error, 1),
		wake:                  make(chan struct{}, 1),
	}
	if c.segmentSize <= 0 {
		c.segmentSize = testport.Threshold(defaultSegmentSize, smallSegmentSize)
	}
	if c.maxEntry <= 0 {
		c.maxEntry = maxEntrySize
	}
	if c.maxGroup <= 0 {
		c.maxGroup = maxGroupSize
	}
	if c.clock == nil {
		c.clock = clock.Real{}
	}
	if err := makeDir(fsys, dir); err != nil {
		return nil, err
	}
	lock, err := fsys.Lock(filepath.Join(dir, lockName))
	if err != nil {
		return nil, fmt.Errorf("lock the CommitLog directory %s: %w", dir, err)
	}
	c.lock = lock
	if err := c.recover(); err != nil {
		if c.file != nil {
			if cerr := c.file.Close(); cerr != nil {
				err = errors.Join(err, fmt.Errorf("close the last CommitLog segment: %w", cerr))
			}
		}
		if cerr := lock.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("unlock the CommitLog directory %s: %w", dir, cerr))
		}
		return nil, fmt.Errorf("open the CommitLog in %s: %w", dir, err)
	}
	c.executor = opts.Executor
	if c.executor == nil {
		c.executor, c.ownsExecutor = background.New(background.Options{Clock: c.clock}), true
	}
	// The writer does not read the context of the stage: it returns after
	// Close, once it wrote the entries that wait, or after a failure, which
	// it keeps in c.failed.
	c.writer = c.executor.Stage("commitlog writer", func(context.Context) error {
		c.write()
		return nil
	}, c.caughtUp)
	return c, nil
}

// OpenMem returns an in-memory CommitLog that commits entries immediately
// without writing to disk.
func OpenMem() *CommitLog {
	return &CommitLog{
		mem:          true,
		maxEntry:     maxEntrySize,
		nextShardNum: 1,
		shardsByID:   make(map[string]*shardState),
		shardsByNum:  make(map[uint32]*shardState),
		handles:      make(map[*ShardLog]struct{}),
	}
}

func makeDir(fsys vfs.FS, dir string) error {
	info, err := fsys.Stat(dir)
	switch {
	case err == nil && !info.IsDir():
		return fmt.Errorf("open the CommitLog directory %s: a file that is not a directory has this name", dir)
	case err == nil:
		return nil
	case !errors.Is(err, fs.ErrNotExist):
		return fmt.Errorf("open the CommitLog directory %s: %w", dir, err)
	}
	if err := fsys.Mkdir(dir); err != nil {
		return fmt.Errorf("make the CommitLog directory %s: %w", dir, err)
	}
	return syncDir(fsys, filepath.Dir(dir))
}

func syncDir(fsys vfs.FS, dir string) error {
	d, err := fsys.OpenDir(dir)
	if err != nil {
		return writeFailed(fmt.Errorf("open the directory %s to sync it: %w", dir, err))
	}
	serr := d.Sync()
	cerr := d.Close()
	if serr != nil {
		return writeFailed(fmt.Errorf("sync the directory %s: %w", dir, serr))
	}
	if cerr != nil {
		return writeFailed(fmt.Errorf("close the directory %s after its sync: %w", dir, cerr))
	}
	return nil
}

func (c *CommitLog) lockRemove()   { c.removeMu <- struct{}{} }
func (c *CommitLog) unlockRemove() { <-c.removeMu }

func (c *CommitLog) segmentPath(seq uint64) string {
	return filepath.Join(c.dir, segmentName(seq))
}

func (st *shardState) notify() {
	close(st.changed)
	st.changed = make(chan struct{})
	n := 0
	for n < len(st.commitWaits) && st.commitWaits[n].lsn <= st.committed {
		close(st.commitWaits[n].done)
		n++
	}
	st.commitWaits = slices.Delete(st.commitWaits, 0, n)
}

// closedChan is a closed channel, which caughtUp returns when the writer
// committed every entry.
var closedChan = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// caughtUp returns a channel that is closed once the writer committed the
// entries that Append took before the call, or at once when it committed
// them already. The writer writes the groups in the order in which Append
// fills them, so the channel waits for the commit of the last entry. After
// a failure the channel stays open, and the end of the writer tells the
// executor that the stage holds no work.
func (c *CommitLog) caughtUp() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, lsn := c.lastShard, c.lastLSN
	if st == nil || st.committed >= lsn {
		return closedChan
	}
	i, found := slices.BinarySearchFunc(st.commitWaits, lsn, func(w commitWait, lsn logentry.LSN) int { return cmp.Compare(w.lsn, lsn) })
	if !found {
		st.commitWaits = slices.Insert(st.commitWaits, i, commitWait{lsn: lsn, done: make(chan struct{})})
	}
	return st.commitWaits[i].done
}

func (c *CommitLog) wakeWriter() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// Shard returns a *ShardLog handle for the named shard, creating its shard
// entry if it has not been registered yet.
func (c *CommitLog) Shard(id string) (*ShardLog, error) {
	if id == "" {
		return nil, errors.New("open shard log: shard ID must not be empty")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, journal.ErrClosed
	}
	st, ok := c.shardsByID[id]
	if !ok {
		num := c.nextShardNum
		c.nextShardNum++
		st = &shardState{
			num:     num,
			id:      id,
			next:    1,
			changed: make(chan struct{}),
		}
		c.shardsByID[id] = st
		c.shardsByNum[num] = st
	}
	s := &ShardLog{log: c, state: st, ready: st.committed, leading: make(chan struct{})}
	c.handles[s] = struct{}{}
	return s, nil
}

// PendingBytes returns the total WAL bytes from the oldest uncheckpointed
// segment offset through the end of the newest segment, or 0 if all shards
// have checkpointed up to their committed LSNs.
func (c *CommitLog) PendingBytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mem {
		return c.memPendingBytes
	}
	firstUncheckpointed := -1
	for i, seg := range c.segments {
		for num, span := range seg.shards {
			st := c.shardsByNum[num]
			if span.last > st.checkpointed {
				firstUncheckpointed = i
				break
			}
		}
		if firstUncheckpointed >= 0 {
			break
		}
	}
	if firstUncheckpointed < 0 {
		return 0
	}
	var total int64
	for _, seg := range c.segments[firstUncheckpointed:] {
		total += seg.end - seg.start
	}
	return total
}

// Close flushes all accepted pending entries (unless a write failure already
// broke the CommitLog), stops the writer, and closes the segment file and
// directory lock.
func (c *CommitLog) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return journal.ErrClosed
	}
	c.closed = true
	for _, st := range c.shardsByNum {
		st.notify()
	}
	handles := c.handles
	c.handles = nil
	c.mu.Unlock()
	for s := range handles {
		s.stopLeading()
	}
	if c.mem {
		return nil
	}
	c.wakeWriter()
	err := c.writer.Stop()

	c.checkpointMu.Lock()
	defer c.checkpointMu.Unlock()

	c.mu.Lock()
	err = errors.Join(err, c.failed)
	c.mu.Unlock()
	if c.file != nil {
		if cerr := c.file.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close the last CommitLog segment: %w", cerr))
		}
	}
	c.readMu.Lock()
	c.mu.Lock()
	segs := c.segments
	c.mu.Unlock()
	for _, seg := range segs {
		err = errors.Join(err, seg.reader.close(seg.path, true))
	}
	c.readMu.Unlock()
	if c.lock != nil {
		if cerr := c.lock.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("unlock the CommitLog directory %s: %w", c.dir, cerr))
		}
	}
	if c.ownsExecutor {
		if xerr := c.executor.Close(); xerr != nil {
			err = errors.Join(err, xerr)
		}
	}
	return err
}

func (s *ShardLog) isClosed() bool {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	return closed
}

// Append assigns the next per-shard LSN to data and queues it for commit.
func (s *ShardLog) Append(ctx context.Context, data []byte) (logentry.Ticket, error) {
	if err := ctx.Err(); err != nil {
		return logentry.Ticket{}, fmt.Errorf("append an entry to shard %q: %w", s.state.id, err)
	}
	c := s.log
	if len(data) > c.maxEntry {
		return logentry.Ticket{}, fmt.Errorf("append an entry of %d bytes to shard %q: the CommitLog takes entries of at most %d bytes", len(data), s.state.id, c.maxEntry)
	}
	s.mu.Lock()
	handleClosed := s.closed
	s.mu.Unlock()
	if handleClosed {
		return logentry.Ticket{}, journal.ErrClosed
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.closed:
		return logentry.Ticket{}, journal.ErrClosed
	case c.failed != nil:
		return logentry.Ticket{}, fmt.Errorf("append an entry to shard %q: %w", s.state.id, c.failed)
	}
	st := s.state
	lsn := st.next
	st.next++

	if c.mem {
		cp := bytes.Clone(data)
		st.memEntries = append(st.memEntries, cp)
		st.committed = lsn
		c.memPendingBytes += int64(len(cp))
		st.notify()
		return logentry.NewTicket(term, lsn), nil
	}

	var g *group
	if n := len(c.pending); n > 0 {
		g = c.pending[n-1]
	}
	if g == nil || len(g.buf)-frameHeaderSize+entryHeaderSize+len(data) > c.maxGroup {
		g = &group{buf: make([]byte, frameHeaderSize, frameHeaderSize+entryHeaderSize+len(data))}
		c.pending = append(c.pending, g)
	}
	g.buf = appendEntry(g.buf, st.num, lsn, data)
	g.count++
	g.entries = append(g.entries, groupEntry{shardNum: st.num, lsn: lsn})
	c.lastShard, c.lastLSN = st, lsn
	c.wakeWriter()
	return logentry.NewTicket(term, lsn), nil
}

// WaitCommitted waits until the entry of ticket is durably committed for
// this shard.
func (s *ShardLog) WaitCommitted(ctx context.Context, ticket logentry.Ticket) error {
	lsn := ticket.LSN()
	c := s.log
	st := s.state
	for {
		if s.isClosed() {
			return journal.ErrClosed
		}
		c.mu.Lock()
		switch {
		case c.closed:
			c.mu.Unlock()
			return journal.ErrClosed
		case ticket.Term() != term || lsn == 0 || lsn >= st.next:
			last := st.next - 1
			c.mu.Unlock()
			return fmt.Errorf("wait for the commit of shard %q at LSN %d of term %d: no entry has this ticket, and the last entry has LSN %d in term %d", st.id, lsn, ticket.Term(), last, term)
		case lsn <= st.committed:
			c.mu.Unlock()
			return nil
		case c.failed != nil:
			err := c.failed
			c.mu.Unlock()
			return fmt.Errorf("wait for the commit of shard %q at LSN %d: %w", st.id, lsn, err)
		}
		changed := st.changed
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for the commit of shard %q at LSN %d: %w", st.id, lsn, ctx.Err())
		case <-changed:
		}
	}
}

// CommittedLSN returns the last committed LSN of this shard.
func (s *ShardLog) CommittedLSN() logentry.LSN {
	s.log.mu.Lock()
	defer s.log.mu.Unlock()
	return s.state.committed
}

// LeaderState returns the leader of term 1 until the Close of the handle or
// of its CommitLog.
func (s *ShardLog) LeaderState() (journal.LeaderState, <-chan struct{}) {
	select {
	case <-s.leading:
		return journal.LeaderState{Term: term}, s.leading
	default:
		return journal.LeaderState{Term: term, Leading: true, Ready: true, ReadyLSN: s.ready}, s.leading
	}
}

// stopLeading ends the leadership of the handle: it closes leading once.
func (s *ShardLog) stopLeading() {
	s.endLeading.Do(func() { close(s.leading) })
}

// ReadLSN returns the last committed LSN of this shard, because no other
// node can take the leadership.
func (s *ShardLog) ReadLSN(ctx context.Context) (logentry.LSN, error) {
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("confirm the leadership of shard %q for a read: %w", s.state.id, err)
	}
	if s.isClosed() {
		return 0, journal.ErrClosed
	}
	c := s.log
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, journal.ErrClosed
	}
	return s.state.committed, nil
}

var errRunning = errors.New("the log layer passes entries to a state machine already, and passes them to one state machine at a time")

// Run passes committed entries of this shard to sm in LSN order.
func (s *ShardLog) Run(ctx context.Context, sm journal.StateMachine) error {
	c := s.log
	st := s.state
	if s.isClosed() {
		return journal.ErrClosed
	}
	c.mu.Lock()
	switch {
	case c.closed:
		c.mu.Unlock()
		return journal.ErrClosed
	case st.running:
		c.mu.Unlock()
		return errRunning
	}
	st.running = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		st.running = false
		c.mu.Unlock()
	}()

	next := sm.AppliedLSN() + 1
	var cur cursor
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.isClosed() {
			return journal.ErrClosed
		}
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return journal.ErrClosed
		}
		if next > st.committed+1 {
			committed := st.committed
			c.mu.Unlock()
			return fmt.Errorf("pass entries of shard %q to the state machine: the state machine applied up to LSN %d, after the last committed LSN %d", st.id, next-1, committed)
		}
		if next <= st.checkpointed {
			checkpointed := st.checkpointed
			c.mu.Unlock()
			return dropped(st.id, next, checkpointed)
		}
		if next > st.committed {
			if err := c.failed; err != nil {
				c.mu.Unlock()
				return fmt.Errorf("pass the entry of shard %q at LSN %d to the state machine: the CommitLog commits no entry after LSN %d: %w", st.id, next, next-1, err)
			}
			changed := st.changed
			c.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-changed:
			}
			continue
		}
		if c.mem {
			idx := int(next - st.checkpointed - 1)
			pending := st.memEntries[idx:]
			c.mu.Unlock()
			for i, data := range pending {
				if err := ctx.Err(); err != nil {
					return err
				}
				lsn := next + logentry.LSN(i)
				if err := sm.Apply(lsn, data); err != nil {
					return fmt.Errorf("pass the entry of shard %q at LSN %d to the state machine: %w", st.id, lsn, err)
				}
			}
			next += logentry.LSN(len(pending))
			continue
		}
		c.mu.Unlock()

		entries, err := c.readShard(st, &cur, next)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := sm.Apply(e.lsn, e.data); err != nil {
				return fmt.Errorf("pass the entry of shard %q at LSN %d to the state machine: %w", st.id, e.lsn, err)
			}
			next = e.lsn + 1
		}
	}
}

type cursor struct {
	path string
	off  int64
}

type readEntry struct {
	lsn  logentry.LSN
	data []byte
}

func dropped(shardID string, next, checkpointed logentry.LSN) error {
	return corrupted(fmt.Errorf("pass the entry of shard %q at LSN %d to the state machine: a checkpoint at LSN %d holds the entries up to it, and the state is at LSN %d", shardID, next, checkpointed, next-1))
}

func (c *CommitLog) readShard(st *shardState, cur *cursor, next logentry.LSN) ([]readEntry, error) {
	c.readMu.RLock()
	defer c.readMu.RUnlock()

	c.mu.Lock()
	var seg *segment
	for _, cand := range c.segments {
		span, ok := cand.shards[st.num]
		if ok && span.last >= next {
			segCopy := *cand
			segCopy.shards = nil
			seg = &segCopy
			break
		}
	}
	checkpointed := st.checkpointed
	c.mu.Unlock()

	if seg == nil {
		return nil, dropped(st.id, next, checkpointed)
	}
	if cur.path != seg.path {
		*cur = cursor{path: seg.path, off: seg.start}
	}
	f, err := c.readFile(seg)
	if errors.Is(err, journal.ErrClosed) {
		return nil, err
	}
	if err != nil {
		return nil, corrupted(fmt.Errorf("read the entry of shard %q at LSN %d: %w", st.id, next, err))
	}
	return readShardFrames(f, cur, st.num, next, *seg)
}

// FrameEntry is one shard entry decoded from a physical CommitLog frame.
type FrameEntry struct {
	ShardID string
	LSN     logentry.LSN
	Data    []byte
}

// ScanFrames reads every committed physical frame present in the surviving
// segments of c in frame order, passing the shard entries of each frame to fn.
// In memory mode, it passes each committed entry across shards in shard order.
func (c *CommitLog) ScanFrames(ctx context.Context, fn func([]FrameEntry) error) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return journal.ErrClosed
	}
	if c.mem {
		var nums []uint32
		for num := range c.shardsByNum {
			nums = append(nums, num)
		}
		slices.Sort(nums)
		var out []FrameEntry
		for _, num := range nums {
			st := c.shardsByNum[num]
			if st.committed == 0 {
				continue
			}
			if st.checkpointed > 0 {
				checkpointed := st.checkpointed
				c.mu.Unlock()
				return dropped(st.id, 1, checkpointed)
			}
			for i, data := range st.memEntries[:st.committed] {
				out = append(out, FrameEntry{
					ShardID: st.id,
					LSN:     logentry.LSN(i + 1),
					Data:    bytes.Clone(data),
				})
			}
		}
		c.mu.Unlock()
		for _, e := range out {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := fn([]FrameEntry{e}); err != nil {
				return err
			}
		}
		return nil
	}
	segs := make([]segment, len(c.segments))
	for i, s := range c.segments {
		segs[i] = segment{path: s.path, seq: s.seq, start: s.start, end: s.end, reader: s.reader}
	}
	shardIDs := make(map[uint32]string, len(c.shardsByNum))
	targets := make(map[uint32]logentry.LSN, len(c.shardsByNum))
	for num, st := range c.shardsByNum {
		shardIDs[num] = st.id
		targets[num] = st.committed
	}
	c.mu.Unlock()

	for _, seg := range segs {
		for off := seg.start; off < seg.end; {
			if err := ctx.Err(); err != nil {
				return err
			}
			c.mu.Lock()
			closed := c.closed
			c.mu.Unlock()
			if closed {
				return journal.ErrClosed
			}
			frames, nextOff, err := c.readFrameBatch(seg, off, shardIDs, targets)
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

func (c *CommitLog) readFrameBatch(seg segment, off int64, shardIDs map[uint32]string, targets map[uint32]logentry.LSN) ([][]FrameEntry, int64, error) {
	c.readMu.RLock()
	defer c.readMu.RUnlock()

	f, err := c.readFile(&seg)
	if errors.Is(err, journal.ErrClosed) {
		return nil, off, err
	}
	if err != nil {
		return nil, off, corrupted(fmt.Errorf("open CommitLog segment %s for frame scan: %w", seg.path, err))
	}
	var frames [][]FrameEntry
	header := make([]byte, frameHeaderSize)
	for read := int64(0); off < seg.end && read < readSize; {
		where := func(err error) error {
			return corrupted(fmt.Errorf("read the frame at offset %d of the CommitLog segment %s: %w", off, seg.path, err))
		}
		if err := readAt(f, header, off); err != nil {
			return nil, off, where(err)
		}
		h, err := decodeFrameHeader(header)
		if err != nil {
			return nil, off, where(err)
		}
		size := h.size()
		if off+size > seg.end {
			return nil, off, where(fmt.Errorf("the frame has %d bytes, and the committed frames of the segment end %d bytes after its start", size, seg.end-off))
		}
		buf := make([]byte, size)
		if err := readAt(f, buf, off); err != nil {
			return nil, off, where(err)
		}
		_, entries, err := decodeFrame(buf)
		if err != nil {
			return nil, off, where(err)
		}
		var frame []FrameEntry
		for _, e := range entries {
			if e.lsn > targets[e.shardNum] {
				continue
			}
			id, ok := shardIDs[e.shardNum]
			if !ok {
				return nil, off, where(fmt.Errorf("frame entry references unknown shard number %d", e.shardNum))
			}
			frame = append(frame, FrameEntry{
				ShardID: id,
				LSN:     e.lsn,
				Data:    bytes.Clone(e.data),
			})
		}
		if len(frame) > 0 {
			frames = append(frames, frame)
		}
		off += size
		read += size
	}
	return frames, off, nil
}

// ScanShard reads every committed entry of shardID present in the surviving
// segments of c in LSN order from LSN 1 up to the shard's committed LSN
// (ignoring recorded checkpoint floors so archived segment sets can be
// replayed from the start), and calls fn for each entry.
func (c *CommitLog) ScanShard(ctx context.Context, shardID string, fn func(logentry.LSN, []byte) error) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return journal.ErrClosed
	}
	st, ok := c.shardsByID[shardID]
	if !ok || st.committed == 0 {
		c.mu.Unlock()
		return nil
	}
	target := st.committed
	if c.mem {
		if st.checkpointed > 0 {
			checkpointed := st.checkpointed
			c.mu.Unlock()
			return dropped(st.id, 1, checkpointed)
		}
		entries := make([][]byte, int(target))
		for i, data := range st.memEntries[:target] {
			entries[i] = bytes.Clone(data)
		}
		c.mu.Unlock()
		for i, data := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := fn(logentry.LSN(i+1), data); err != nil {
				return err
			}
		}
		return nil
	}
	c.mu.Unlock()

	var cur cursor
	for next := logentry.LSN(1); next <= target; {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return journal.ErrClosed
		}
		entries, err := c.readShard(st, &cur, next)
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

// readShardFrames scans frames from cur.off up to seg.end until at least one
// entry for shardNum at or after next has been read and readSize bytes of
// frames have been scanned, or cur.off reaches seg.end.
func readShardFrames(f vfs.File, cur *cursor, shardNum uint32, next logentry.LSN, seg segment) ([]readEntry, error) {
	var out []readEntry
	header := make([]byte, frameHeaderSize)
	expectedNext := next
	for read := int64(0); cur.off < seg.end && (len(out) == 0 || read < readSize); {
		where := func(err error) error {
			return corrupted(fmt.Errorf("read the frame at offset %d of the CommitLog segment %s: %w", cur.off, seg.path, err))
		}
		if err := readAt(f, header, cur.off); err != nil {
			return nil, where(err)
		}
		h, err := decodeFrameHeader(header)
		if err != nil {
			return nil, where(err)
		}
		size := h.size()
		if cur.off+size > seg.end {
			return nil, where(fmt.Errorf("the frame has %d bytes, and the committed frames of the segment end %d bytes after its start", size, seg.end-cur.off))
		}
		buf := make([]byte, size)
		if err := readAt(f, buf, cur.off); err != nil {
			return nil, where(err)
		}
		_, entries, err := decodeFrame(buf)
		if err != nil {
			return nil, where(err)
		}
		for _, e := range entries {
			if e.shardNum != shardNum || e.lsn < expectedNext {
				continue
			}
			if e.lsn != expectedNext {
				return nil, where(fmt.Errorf("the frame has shard entry at LSN %d, expected %d", e.lsn, expectedNext))
			}
			out = append(out, readEntry{lsn: e.lsn, data: e.data})
			expectedNext = e.lsn + 1
		}
		cur.off += size
		read += size
	}
	if len(out) == 0 {
		return nil, corrupted(fmt.Errorf("read shard %d entry at LSN %d from CommitLog segment %s: entry missing", shardNum, next, seg.path))
	}
	return out, nil
}

func readAt(f vfs.File, p []byte, off int64) error {
	n, err := f.ReadAt(p, off)
	if n == len(p) {
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		return fmt.Errorf("the file ends %d bytes after offset %d, before the %d bytes to read", n, off, len(p))
	}
	return err
}

// Checkpointed advances the durable checkpoint floor for this shard to lsn.
// On a disk CommitLog, it triggers segment rotation when needed so the new
// checkpoint floor is persisted in a segment header, and unlinks any older
// segment once every shard with entries in that segment has checkpointed past
// its highest LSN in that segment.
func (s *ShardLog) Checkpointed(lsn logentry.LSN) error {
	if s.isClosed() {
		return journal.ErrClosed
	}
	c := s.log
	st := s.state

	c.checkpointMu.Lock()
	defer c.checkpointMu.Unlock()

	if s.isClosed() {
		return journal.ErrClosed
	}
	c.mu.Lock()
	switch {
	case c.closed:
		c.mu.Unlock()
		return journal.ErrClosed
	case lsn > st.committed:
		committed := st.committed
		c.mu.Unlock()
		return fmt.Errorf("drop the entries of shard %q at checkpoint LSN %d: the last committed LSN is %d, and a checkpoint cannot be after it", st.id, lsn, committed)
	case lsn <= st.checkpointed:
		c.mu.Unlock()
		return nil
	case c.failed != nil:
		err := c.failed
		c.mu.Unlock()
		return fmt.Errorf("drop the entries of shard %q at checkpoint LSN %d: %w", st.id, lsn, err)
	}

	if c.mem {
		drop := int(lsn - st.checkpointed)
		for _, e := range st.memEntries[:drop] {
			c.memPendingBytes -= int64(len(e))
		}
		st.memEntries = slices.Clone(st.memEntries[drop:])
		st.checkpointed = lsn
		c.mu.Unlock()
		return nil
	}

	st.checkpointed = lsn
	needRotate := c.needsCheckpointRotationLocked(st.num, lsn)
	if needRotate {
		c.rotateReq = true
		c.wakeWriter()
	}
	c.mu.Unlock()

	if needRotate {
		if err := <-c.rotateDone; err != nil {
			return fmt.Errorf("rotate CommitLog segment at checkpoint of shard %q at LSN %d: %w", st.id, lsn, err)
		}
	}

	for {
		c.lockRemove()
		c.readMu.Lock()
		c.mu.Lock()
		if len(c.segments) < 2 || !c.canReclaimLocked(c.segments[0]) {
			c.mu.Unlock()
			c.readMu.Unlock()
			c.unlockRemove()
			return nil
		}
		seg := c.segments[0]
		c.segments = slices.Clone(c.segments[1:])
		c.mu.Unlock()
		cerr := seg.reader.close(seg.path, false)
		c.readMu.Unlock()
		if cerr != nil {
			c.unlockRemove()
			c.fail(cerr)
			return cerr
		}

		if err := c.fsys.Remove(seg.path); err != nil {
			c.unlockRemove()
			werr := writeFailed(fmt.Errorf("remove the CommitLog segment %s after checkpoint of shard %q at LSN %d: %w", seg.path, st.id, lsn, err))
			c.fail(werr)
			return werr
		}
		if err := syncDir(c.fsys, c.dir); err != nil {
			c.unlockRemove()
			c.fail(err)
			return err
		}
		c.unlockRemove()
	}
}

// needsCheckpointRotationLocked reports whether the writer must start a new
// segment so that the checkpointed LSN floor is persisted before older
// segments are reclaimed. c.mu must be held.
func (c *CommitLog) needsCheckpointRotationLocked(shardNum uint32, lsn logentry.LSN) bool {
	last := c.segments[len(c.segments)-1]
	if span, ok := last.shards[shardNum]; ok && span.first <= lsn {
		return true
	}
	if len(c.segments) >= 2 && c.canReclaimLocked(c.segments[0]) {
		for num, st := range c.shardsByNum {
			if c.persistedCheckpointed[num] < st.checkpointed {
				return true
			}
		}
	}
	return false
}

// canReclaimLocked reports whether every shard with entries in seg has
// checkpointed at or past its highest LSN in seg. c.mu must be held.
func (c *CommitLog) canReclaimLocked(seg *segment) bool {
	for num, span := range seg.shards {
		if c.shardsByNum[num].checkpointed < span.last {
			return false
		}
	}
	return true
}

// Close closes this ShardLog handle after waiting for any previously accepted
// entries of the shard to commit or fail.
func (s *ShardLog) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return journal.ErrClosed
	}
	s.closed = true
	s.mu.Unlock()
	s.stopLeading()

	c := s.log
	st := s.state
	c.mu.Lock()
	delete(c.handles, s)
	c.mu.Unlock()
	if c.mem {
		c.mu.Lock()
		st.notify()
		c.mu.Unlock()
		return nil
	}

	c.mu.Lock()
	target := st.next - 1
	st.notify()
	for st.committed < target && c.failed == nil && !c.closed {
		changed := st.changed
		c.mu.Unlock()
		<-changed
		c.mu.Lock()
	}
	err := c.failed
	c.mu.Unlock()
	return err
}

// write is the loop of the single group-commit writer.
func (c *CommitLog) write() {
	for {
		c.mu.Lock()
		if c.failed != nil {
			c.mu.Unlock()
			return
		}
		if c.rotateReq {
			c.rotateReq = false
			c.mu.Unlock()
			_, err := c.startSegment()
			if err != nil {
				c.fail(err)
			}
			c.rotateDone <- err
			if err != nil {
				return
			}
			continue
		}
		if len(c.pending) == 0 {
			closed := c.closed
			c.mu.Unlock()
			if closed {
				return
			}
			<-c.wake
			continue
		}
		g := c.pending[0]
		c.pending[0] = nil
		c.pending = c.pending[1:]
		seg := c.segments[len(c.segments)-1]
		full := seg.hasFrames && seg.end >= c.segmentSize
		newShard := false
		for _, e := range g.entries {
			if !c.persistedShards[e.shardNum] {
				newShard = true
				break
			}
		}
		c.mu.Unlock()

		if full || newShard {
			var err error
			if seg, err = c.startSegment(); err != nil {
				c.fail(err)
				return
			}
			if full {
				testport.Scene(sceneSegmentStarted)
			}
		}

		sealFrame(g.buf, g.count)
		frame := g.buf
		count := g.count
		if testport.Enabled && testport.Defect(defectDropsSecondShard) {
			frame, count = dropSecondShard(frame)
		}
		if err := c.writeFrame(seg, frame, count); err != nil {
			c.fail(err)
			return
		}

		c.mu.Lock()
		seg.end += int64(len(frame))
		seg.hasFrames = true
		touched := make(map[uint32]struct{}, len(g.entries))
		for _, e := range g.entries {
			span, ok := seg.shards[e.shardNum]
			if !ok {
				span.first = e.lsn
			}
			if e.lsn > span.last {
				span.last = e.lsn
			}
			seg.shards[e.shardNum] = span

			st := c.shardsByNum[e.shardNum]
			if e.lsn > st.committed {
				st.committed = e.lsn
			}
			touched[e.shardNum] = struct{}{}
		}
		for num := range touched {
			c.shardsByNum[num].notify()
		}
		c.mu.Unlock()
	}
}

const sceneSegmentStarted = "wal_segment_started"

const (
	defectCommitWithoutFsync = "commit_without_fsync"
	defectIgnoreFailedFsync  = "ignore_failed_fsync"
	defectDropsSecondShard   = "commitlog_drops_second_shard"
)

func (c *CommitLog) writeFrame(seg *segment, frame []byte, count int) error {
	if _, err := c.file.WriteAt(frame, seg.end); err != nil {
		return writeFailed(fmt.Errorf("write a frame of %d bytes at offset %d of the CommitLog segment %s: %w", len(frame), seg.end, seg.path, err))
	}
	if testport.Enabled && testport.Defect(defectCommitWithoutFsync) {
		return nil
	}
	start := c.clock.Now()
	if err := c.file.Sync(); err != nil {
		if testport.Enabled && testport.Defect(defectIgnoreFailedFsync) {
			return nil
		}
		return writeFailed(fmt.Errorf("sync the CommitLog segment %s: %w", seg.path, err))
	}
	if c.metrics != nil {
		c.metrics.CommitLogSynced(c.clock.Now().Sub(start), count)
	}
	return nil
}

func (c *CommitLog) fail(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failed != nil {
		return
	}
	c.failed = err
	c.pending = nil
	if c.rotateReq {
		c.rotateReq = false
		c.rotateDone <- err
	}
	for _, st := range c.shardsByNum {
		st.notify()
	}
	c.wakeWriter()
}

func (c *CommitLog) snapshotShardTableLocked() []shardRecord {
	records := make([]shardRecord, 0, len(c.shardsByNum))
	for _, st := range c.shardsByNum {
		records = append(records, shardRecord{
			shardNum:     st.num,
			shardID:      st.id,
			committed:    st.committed,
			checkpointed: st.checkpointed,
		})
	}
	return records
}

func (c *CommitLog) startSegment() (*segment, error) {
	c.mu.Lock()
	seq := c.nextSeq
	c.nextSeq++
	records := c.snapshotShardTableLocked()
	c.mu.Unlock()

	seg, f, err := c.createSegment(seq, records)
	if err != nil {
		return nil, err
	}
	oldFile := c.file
	c.file = f
	if err := oldFile.Close(); err != nil {
		return nil, writeFailed(fmt.Errorf("close the CommitLog segment before %s: %w", seg.path, err))
	}

	c.lockRemove()
	c.readMu.Lock()
	c.mu.Lock()
	c.segments = append(c.segments, seg)
	c.persistedShards = make(map[uint32]bool, len(records))
	c.persistedCheckpointed = make(map[uint32]logentry.LSN, len(records))
	for _, r := range records {
		c.persistedShards[r.shardNum] = true
		c.persistedCheckpointed[r.shardNum] = r.checkpointed
	}
	var dropEmpty *segment
	if len(c.segments) >= 2 && !c.segments[0].hasFrames {
		dropEmpty = c.segments[0]
		c.segments = slices.Clone(c.segments[1:])
	}
	c.mu.Unlock()
	var cerr error
	if dropEmpty != nil {
		cerr = dropEmpty.reader.close(dropEmpty.path, false)
	}
	c.readMu.Unlock()
	if cerr != nil {
		c.unlockRemove()
		return nil, cerr
	}

	if dropEmpty != nil {
		if err := c.fsys.Remove(dropEmpty.path); err != nil {
			c.unlockRemove()
			return nil, writeFailed(fmt.Errorf("remove the empty CommitLog segment %s: %w", dropEmpty.path, err))
		}
		if err := syncDir(c.fsys, c.dir); err != nil {
			c.unlockRemove()
			return nil, err
		}
	}
	c.unlockRemove()
	return seg, nil
}

func (c *CommitLog) createSegment(seq uint64, records []shardRecord) (*segment, vfs.File, error) {
	path := c.segmentPath(seq)
	tmp := path + tmpSuffix
	f, err := c.fsys.Create(tmp)
	if err != nil {
		return nil, nil, writeFailed(fmt.Errorf("create the CommitLog segment %s: %w", tmp, err))
	}
	fail := func(err error) (*segment, vfs.File, error) {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, writeFailed(fmt.Errorf("close the CommitLog segment %s: %w", tmp, cerr)))
		}
		return nil, nil, err
	}
	header := encodeSegmentHeader(seq, records)
	if _, err := f.WriteAt(header, 0); err != nil {
		return fail(writeFailed(fmt.Errorf("write the header of the CommitLog segment %s: %w", tmp, err)))
	}
	if err := f.Sync(); err != nil {
		return fail(writeFailed(fmt.Errorf("sync the CommitLog segment %s: %w", tmp, err)))
	}
	if err := c.fsys.Rename(tmp, path); err != nil {
		return fail(writeFailed(fmt.Errorf("rename the CommitLog segment %s: %w", tmp, err)))
	}
	if err := syncDir(c.fsys, c.dir); err != nil {
		return fail(err)
	}
	size := int64(len(header))
	return &segment{
		path:   path,
		seq:    seq,
		start:  size,
		end:    size,
		shards: make(map[uint32]shardSpan),
		reader: &segReader{},
	}, f, nil
}
