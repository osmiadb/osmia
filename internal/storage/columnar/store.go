package columnar

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// KVReader reads the keys of the KV Store, as kv.Reader does.
type KVReader interface {
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
	ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error
}

// KVWriter takes the writes of the keys of the KV Store that the Columnar
// Store owns, into the batch of the owner, as kv.Batch does.
type KVWriter interface {
	Set(key, value []byte)
	Delete(key []byte)
}

// Options are the options of Open.
type Options struct {
	// Pool is the Pool of the node. Open makes a Pool of its own when it is
	// nil.
	Pool *Pool
	// OnBroken is called once, with no lock of the Store held, when the
	// Store breaks outside a method of its owner: a failed write or remove
	// of a file, or a part that a reader found corrupted. It can be nil.
	OnBroken func(err error)
	// OnChange is called, with no lock of the Store held, after the owner
	// changed the parts or the tombstones, so that a step can start. It
	// must not wait, and must not call the Store. It can be nil.
	OnChange func()
}

// ErrClosed is the error of a Store after Close.
var ErrClosed = errors.New("the columnar store is closed")

// Store is the Columnar Store of one shard in one directory. Its owner, the
// State Machine, changes it from one goroutine at a time: Begin and the
// methods of a Txn, Plan, Commit, and Close. Snapshots, steps, Sync,
// AfterFlush, and Stats are safe for concurrent use with them.
type Store struct {
	fs       vfs.FS
	dir      string
	pool     *Pool
	lim      limits
	onBroken func(err error)
	onChange func()

	// head is the state that the owner changes. Only the owner reads it.
	head head

	// gate drains in-flight disk mutations before a break fires breakRuns and
	// prevents any disk-changing VFS call from reaching disk after a break.
	// Lock hierarchy: Store.mu -> gate.mu (never the reverse).
	gate diskGate

	mu sync.Mutex
	// cur is the last version that the owner published.
	cur *version
	// pins counts the snapshots and the steps of each pinned version.
	pins map[uint64]int
	// live holds the name of each file of head, and reserved the name of
	// each file that a step or a flush is making, with its count.
	live     map[string]bool
	reserved map[string]int
	// pending holds each file that head no longer has, by its name, until
	// it can leave the disk.
	pending map[string]pendingFile
	// durable is the number of the last batch of the KV Store that its
	// durable state holds.
	durable uint64
	// unsynced holds the files of the flushes that no Sync made durable,
	// and dirDirty says that a name of the directory changed since the last
	// Sync.
	unsynced []vfs.File
	dirDirty bool
	// dirMade says that the directory of the Store exists.
	dirMade  bool
	tmpSeq   uint64
	broken   error
	reported bool
	closed   bool
	stats    Stats
	// stall is closed and made again each time the highest number of the
	// unmerged parts of a day changes.
	stall chan struct{}
	// stepBytes are the bytes that the flushes, the merges, and the
	// rewrites wrote, and expired the number of the parts that an expiry
	// removed.
	stepBytes [stepKinds]atomic.Uint64
	expired   atomic.Uint64
}

// head is the state of the Store at the last change of its owner.
type head struct {
	parts map[dayKey][]PartInfo
	tombs map[uint64][]Tombstone
	// layouts holds the layout of each table whose columns changed.
	layouts map[uint64]*layout
	mem     map[dayKey]*memPart
	// memBytes is the bytes of the rows of mem, and memRows their number.
	memBytes int64
	memRows  int
}

// pendingFile is a file that head no longer has. It leaves the disk when
// the durable state of the KV Store holds the batch that removed it, and
// no pinned version is before the version that removed it.
type pendingFile struct {
	version uint64
	batch   uint64
}

// addPendingLocked makes the file name pending until the durable state holds
// the batch batch and no pinned version is before version. A name that is
// pending already keeps the later of each, so that no path that makes a name
// pending removes a file that another path still needs: a step can write a
// file of the same rows, and so of the same name, as a part that an entry
// removed. The caller holds mu.
func (s *Store) addPendingLocked(name string, version, batch uint64) {
	p := s.pending[name]
	p.version, p.batch = max(p.version, version), max(p.batch, batch)
	s.pending[name] = p
}

// The kinds of the steps, as the metric of the bytes that they write names
// them.
const (
	stepFlush = iota
	stepMerge
	stepRewrite
	stepKinds
)

// StepKindNames are the names of the kinds of the steps in the label kind of
// the metric of the bytes that the steps write, in the order of
// Stats.StepBytes.
var StepKindNames = [stepKinds]string{"flush", "merge", "rewrite"}

// Open opens the Store in the directory dir on fsys, and makes the
// directory when it does not exist. tables is the durable state of the KV
// Store of the same shard: its keys of the kinds columnar_part and
// columnar_tombstone name the live parts and the deletions, and its keys of
// the kind columnar_table hold the columns of the tables whose columns
// changed. Open removes
// each file of the directory that no key names: the files of flushes and
// steps that no durable state holds. It fails, with diskerr.ErrDataCorrupted
// in the chain, when a named part is missing, has another size, or has a
// footer that is not valid.
func Open(fsys vfs.FS, dir string, tables KVReader, o Options) (*Store, error) {
	s := &Store{
		fs: fsys, dir: dir, pool: o.Pool, lim: loadLimits(), onBroken: o.OnBroken, onChange: o.OnChange,
		head: head{parts: map[dayKey][]PartInfo{}, tombs: map[uint64][]Tombstone{}, layouts: map[uint64]*layout{}, mem: map[dayKey]*memPart{}},
		pins: map[uint64]int{}, live: map[string]bool{}, reserved: map[string]int{}, pending: map[string]pendingFile{},
		stall: make(chan struct{}),
	}
	if s.pool == nil {
		return nil, fmt.Errorf("open the columnar store in %s: the options have no pool", dir)
	}
	if err := s.open(tables); err != nil {
		return nil, fmt.Errorf("open the columnar store in %s: %w", dir, err)
	}
	s.gate.init()
	s.cur = &version{id: 1, mem: map[dayKey]memView{}}
	s.refreshStats(true)
	return s, nil
}

func (s *Store) open(tables KVReader) error {
	err := tables.Scan(keys.ColumnarPart.Tag(), keys.ColumnarPart.End(), func(key, value []byte) error {
		p, err := DecodePart(key, value)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		k := dayKey{p.Table, p.Day}
		s.head.parts[k] = append(s.head.parts[k], p)
		s.live[p.Name()] = true
		return nil
	})
	if err != nil {
		return err
	}
	err = tables.Scan(keys.ColumnarTombstone.Tag(), keys.ColumnarTombstone.End(), func(key, value []byte) error {
		t, err := DecodeTombstone(key, value)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		s.head.tombs[t.Table] = append(s.head.tombs[t.Table], t)
		return nil
	})
	if err != nil {
		return err
	}
	err = tables.Scan(keys.ColumnarTable.Tag(), keys.ColumnarTable.End(), func(key, value []byte) error {
		table, l, err := decodeLayout(key, value)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		s.head.layouts[table] = l
		return nil
	})
	if err != nil {
		return err
	}
	var names []string
	switch _, err := s.fs.Stat(s.dir); {
	case err == nil:
		s.dirMade = true
		if names, err = s.fs.List(s.dir); err != nil {
			return diskerr.Corrupted(fmt.Errorf("list the parts in %s: %w", s.dir, err))
		}
	case !errors.Is(err, fs.ErrNotExist):
		return diskerr.Corrupted(fmt.Errorf("read the directory %s: %w", s.dir, err))
	}
	onDisk := map[string]bool{}
	removed := false
	for _, name := range names {
		if s.live[name] {
			onDisk[name] = true
			continue
		}
		if err := s.fs.Remove(filepath.Join(s.dir, name)); err != nil {
			return diskerr.WriteFailed(fmt.Errorf("remove the file %s that no durable state names: %w", name, err))
		}
		removed = true
	}
	if removed {
		if err := syncDir(s.fs, s.dir); err != nil {
			return err
		}
	}
	for _, k := range slices.SortedFunc(maps.Keys(s.head.parts), dayKey.compare) {
		for _, p := range s.head.parts[k] {
			if !onDisk[p.Name()] {
				return diskerr.Corrupted(fmt.Errorf("the part %s of the table %d is missing from %s", p.Name(), p.Table, s.dir))
			}
			if err := s.checkFile(&p); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkFile checks that the file of p has the size of p and a valid footer.
func (s *Store) checkFile(p *PartInfo) error {
	path := filepath.Join(s.dir, p.Name())
	info, err := s.fs.Stat(path)
	if err != nil {
		return diskerr.Corrupted(fmt.Errorf("read the size of the part %s: %w", p.Name(), err))
	}
	if info.Size() != p.Size {
		return diskerr.Corrupted(fmt.Errorf("the part %s has %d bytes, and its description gives %d", p.Name(), info.Size(), p.Size))
	}
	f, err := s.fs.Open(path)
	if err != nil {
		return diskerr.Corrupted(fmt.Errorf("open the part %s: %w", p.Name(), err))
	}
	defer func() { _ = f.Close() }()
	b := make([]byte, footerSize)
	if _, err := f.ReadAt(b, p.Size-footerSize); err != nil {
		return diskerr.Corrupted(fmt.Errorf("read the footer of the part %s: %w", p.Name(), err))
	}
	ft, err := readFooter(b, p.Size)
	if err != nil {
		return diskerr.Corrupted(fmt.Errorf("the part %s: %w", p.Name(), err))
	}
	if ft.rows != p.Rows {
		return diskerr.Corrupted(fmt.Errorf("the part %s has %d rows, and its description gives %d", p.Name(), ft.rows, p.Rows))
	}
	return nil
}

// makeDirLocked makes the directory of s before its first part, and syncs
// its parent, so that the directory is durable before a part in it is. A
// shard with no Append-Only rows has no directory of the Columnar Store.
// The caller holds mu.
func (s *Store) makeDirLocked() error {
	if s.dirMade {
		return nil
	}
	if err := s.gate.run(func() error { return vfs.MkdirAll(s.fs, s.dir) }); err != nil {
		return s.failLocked(diskerr.WriteFailed(fmt.Errorf("make the directory %s: %w", s.dir, err)))
	}
	if err := s.gate.run(func() error { return syncDir(s.fs, filepath.Dir(s.dir)) }); err != nil {
		return s.failLocked(err)
	}
	s.dirMade = true
	return nil
}

// syncDir makes the names in the directory dir durable.
func syncDir(fsys vfs.FS, dir string) error {
	d, err := fsys.OpenDir(dir)
	if err != nil {
		return diskerr.WriteFailed(fmt.Errorf("open the directory %s to sync it: %w", dir, err))
	}
	serr := d.Sync()
	cerr := d.Close()
	if serr != nil {
		return diskerr.WriteFailed(fmt.Errorf("sync the directory %s: %w", dir, serr))
	}
	if cerr != nil {
		return diskerr.WriteFailed(fmt.Errorf("close the directory %s after its sync: %w", dir, cerr))
	}
	return nil
}

// diskGate gates post-Open disk-mutating VFS operations and drains in-flight
// operations before firing breakRuns on the first store failure. Callers must
// never acquire Store.mu or call fail/failLocked while inside begin/end.
type diskGate struct {
	mu       sync.Mutex
	cond     sync.Cond
	err      error
	changes  int
	breaking bool
}

func (g *diskGate) init() {
	g.cond.L = &g.mu
}

func (g *diskGate) begin() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.breaking {
		g.cond.Wait()
	}
	if g.err != nil {
		return g.err
	}
	g.changes++
	return nil
}

func (g *diskGate) end() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.changes--
	if g.changes == 0 {
		g.cond.Broadcast()
	}
}

func (g *diskGate) run(fn func() error) error {
	if err := g.begin(); err != nil {
		return err
	}
	err := fn()
	g.end()
	return err
}

func (g *diskGate) fail(err error) error {
	g.mu.Lock()
	for g.breaking {
		g.cond.Wait()
	}
	if g.err != nil {
		first := g.err
		g.mu.Unlock()
		return first
	}
	g.breaking = true
	for g.changes > 0 {
		g.cond.Wait()
	}
	g.err, g.breaking = err, false
	g.cond.Broadcast()
	g.mu.Unlock()
	breakRuns(err)
	return err
}

// fail breaks the Store with err, unless it broke before, and returns the
// error that broke it.
func (s *Store) fail(err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failLocked(err)
}

func (s *Store) failLocked(err error) error {
	first := s.gate.fail(err)
	if s.broken == nil {
		s.broken = first
	}
	return s.broken
}

// report calls OnBroken with the error that broke the Store, once. The
// caller holds no lock.
func (s *Store) report() {
	s.mu.Lock()
	err, call := s.broken, s.broken != nil && !s.reported && s.onBroken != nil
	if call {
		s.reported = true
	}
	s.mu.Unlock()
	if call {
		s.onBroken(err)
	}
}

// usable returns the error of a broken or closed Store. The caller holds mu.
func (s *Store) usable() error {
	if s.broken != nil {
		return s.broken
	}
	if s.closed {
		return ErrClosed
	}
	return nil
}

// Sync makes durable each file of a flush and each name of the directory
// that changed. The owner of the KV Store calls it before each flush of the
// KV Store, so that no durable state names a part that a crash lost. A
// failure breaks the Store.
func (s *Store) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	for len(s.unsynced) > 0 {
		f := s.unsynced[0]
		err := s.gate.run(f.Sync)
		cerr := f.Close()
		s.unsynced = s.unsynced[1:]
		if err == nil {
			err = cerr
		}
		if err != nil {
			return s.failLocked(diskerr.WriteFailed(fmt.Errorf("sync a part in %s: %w", s.dir, err)))
		}
	}
	if s.dirDirty {
		if err := s.gate.run(func() error { return syncDir(s.fs, s.dir) }); err != nil {
			return s.failLocked(err)
		}
		s.dirDirty = false
	}
	return nil
}

// AfterFlush tells the Store that the durable state of the KV Store holds
// the batches up to the number durable. The files that only the durable
// state before named can then leave the disk.
func (s *Store) AfterFlush(durable uint64) {
	s.mu.Lock()
	s.durable = max(s.durable, durable)
	err := s.unlinkLocked()
	s.mu.Unlock()
	if err != nil {
		s.report()
	}
}

// unlinkLocked removes the pending files that can leave the disk. The
// caller holds mu.
func (s *Store) unlinkLocked() error {
	if s.broken != nil || s.closed {
		return nil
	}
	minPin := uint64(0)
	if len(s.pins) > 0 {
		minPin = slices.Sorted(maps.Keys(s.pins))[0]
	}
	for _, name := range slices.Sorted(maps.Keys(s.pending)) {
		p := s.pending[name]
		switch {
		case s.live[name]:
			// The file is live again: a part of the same rows took its name.
			delete(s.pending, name)
		case s.reserved[name] > 0 || p.batch > s.durable || (minPin != 0 && minPin < p.version):
		case defectOn(defectPartsStayOnDisk):
		default:
			if err := s.gate.run(func() error { return s.fs.Remove(filepath.Join(s.dir, name)) }); err != nil {
				return s.failLocked(diskerr.WriteFailed(fmt.Errorf("remove the part %s: %w", name, err)))
			}
			delete(s.pending, name)
			s.pool.cache.dropFile(name)
		}
	}
	return nil
}

// acquire pins the current version, and returns it.
func (s *Store) acquire() (*version, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return nil, err
	}
	s.pins[s.cur.id]++
	return s.cur, nil
}

// release unpins v.
func (s *Store) release(v *version) {
	s.mu.Lock()
	s.pins[v.id]--
	if s.pins[v.id] == 0 {
		delete(s.pins, v.id)
	}
	err := s.unlinkLocked()
	s.mu.Unlock()
	if err != nil {
		s.report()
	}
}

// publish makes v, with the next number, the current version. The caller
// holds mu.
func (s *Store) publishLocked(mem map[dayKey]memView, marks []mark) *version {
	v := &version{id: s.cur.id + 1, mem: mem, marks: marks}
	s.cur = v
	return v
}

// headMem returns the version of the MemParts of head.
func (s *Store) headMem() map[dayKey]memView {
	out := make(map[dayKey]memView, len(s.head.mem))
	for _, k := range slices.SortedFunc(maps.Keys(s.head.mem), dayKey.compare) {
		out[k] = memView{part: s.head.mem[k].clone()}
	}
	return out
}

// Close closes the Store. The owner syncs it first, through the flush of
// the KV Store. Each snapshot must be closed before.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	s.closed = true
	var err error
	for _, f := range s.unsynced {
		err = errors.Join(err, f.Close())
	}
	s.unsynced = nil
	s.pool.add(-s.head.memBytes)
	s.head.memBytes = 0
	if s.broken != nil {
		return s.broken
	}
	return err
}

// newTemp returns the path of a new file of a writer, in the directory of
// the Store, which it makes before the first part.
func (s *Store) newTemp() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return "", err
	}
	if err := s.makeDirLocked(); err != nil {
		return "", err
	}
	s.tmpSeq++
	return filepath.Join(s.dir, fmt.Sprintf("%020d%s", s.tmpSeq, tempSuffix)), nil
}

// Stats are the numbers of the metrics of a Store.
type Stats struct {
	// Parts is the number of the live parts, and MaxUnmerged the most
	// parts of level 0 of one day.
	Parts       int
	MaxUnmerged int
	// Tables holds the size of the parts and the rows of each table.
	Tables map[uint64]TableStats
	// DeletedDataParts is the number of the parts that hold rows of a
	// deletion and wait for their rewrite, and DeletedDataOldest the leader
	// time of the oldest such deletion, or the zero time.
	DeletedDataParts  int
	DeletedDataOldest time.Time
	// StepBytes are the bytes that the steps wrote, by the kinds of
	// StepKindNames, and ExpiredParts the number of the parts that an
	// expiry removed.
	StepBytes    [stepKinds]uint64
	ExpiredParts uint64
	// partTables holds the numbers of the parts of each table, without the
	// MemParts.
	partTables map[uint64]TableStats
}

// TableStats are the numbers of one table.
type TableStats struct {
	// Rows is the number of the rows in the parts and in the MemParts,
	// with the rows that a deletion removed from a part that waits for its
	// rewrite.
	Rows uint64
	// Bytes is the size of its parts.
	Bytes int64
}

// refreshStats computes the numbers of head for Stats: the numbers of the
// parts when parts is true, and the rows of the MemParts. With parts, it
// calls OnChange.
func (s *Store) refreshStats(parts bool) {
	s.mu.Lock()
	st := s.stats
	s.mu.Unlock()
	if parts {
		st = Stats{partTables: map[uint64]TableStats{}}
		for _, k := range slices.SortedFunc(maps.Keys(s.head.parts), dayKey.compare) {
			ps := s.head.parts[k]
			unmerged := 0
			for _, p := range ps {
				st.Parts++
				if p.Level == 0 {
					unmerged++
				}
				t := st.partTables[k.table]
				t.Rows += p.Rows
				t.Bytes += p.Size
				st.partTables[k.table] = t
				for _, tb := range s.head.tombs[k.table] {
					if tb.heldBy(&p) {
						st.DeletedDataParts++
						if st.DeletedDataOldest.IsZero() || tb.At.Before(st.DeletedDataOldest) {
							st.DeletedDataOldest = tb.At
						}
						break
					}
				}
			}
			st.MaxUnmerged = max(st.MaxUnmerged, unmerged)
		}
	}
	st.Tables = maps.Clone(st.partTables)
	if st.Tables == nil {
		st.Tables = map[uint64]TableStats{}
	}
	for _, k := range slices.SortedFunc(maps.Keys(s.head.mem), dayKey.compare) {
		m := s.head.mem[k]
		t := st.Tables[k.table]
		t.Rows += uint64(len(m.rows))
		st.Tables[k.table] = t
	}
	s.mu.Lock()
	if st.MaxUnmerged != s.stats.MaxUnmerged {
		close(s.stall)
		s.stall = make(chan struct{})
	}
	s.stats = st
	s.mu.Unlock()
	if parts && s.onChange != nil {
		s.onChange()
	}
}

// Stats returns the numbers of the metrics of s.
func (s *Store) Stats() Stats {
	s.mu.Lock()
	st := s.stats
	s.mu.Unlock()
	st.Tables, st.partTables = maps.Clone(st.Tables), nil
	for i := range st.StepBytes {
		st.StepBytes[i] = s.stepBytes[i].Load()
	}
	st.ExpiredParts = s.expired.Load()
	return st
}

// Stalled reports whether a day has the number of unmerged parts at which
// the appends wait for a merge, and returns a channel that closes when that
// number changes.
func (s *Store) Stalled() (bool, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats.MaxUnmerged >= s.lim.stallParts && s.broken == nil && !s.closed, s.stall
}

// isPart reports whether name is the name of a part file.
func isPart(name string) bool { return strings.HasSuffix(name, partSuffix) }
