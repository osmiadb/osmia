// Package columnar is the Columnar Store of a shard: the .cpart files that
// hold a read-only copy of the sealed rows of each table, by column. The KV
// Store stays the one source of the rows. A .cpart file is a projection that
// a shard can build again from the KV Store.
//
// # Files
//
// A Store owns one directory. Each .cpart file in it is named by the SHA-256
// digest of its bytes, and never changes. A file holds rows of one table in
// increasing order of the tenant part of their keys and of their Row IDs, in
// Row Groups of at most colpart.RowGroupRows rows. A Row Group lists its
// tenants, so a scan finds the rows of a tenant by a binary search. The
// format is in format.go, and the encodings of the chunks in codec.go and
// alp.go.
//
// The same rows and columns give the same bytes: the file holds no time and
// no LSN, the encoders choose each encoding from the values alone, and zstd
// runs with a fixed level and one thread. So two replicas that seal the same
// rows hold the same files under the same names.
//
// # Builds
//
// BuildSeal and BuildRewrite write new files from rows, and change nothing
// else: the owner of the Store installs the files that a build returns with
// Install, or drops them with Discard. A build writes a file to a temporary
// name, syncs it, renames it to the name of its hash, and syncs the
// directory, so after a crash the directory holds whole files and temporary
// files. A build starts the next file at a tenant once the file has
// DefaultTargetFileBytes bytes, and at a Row Group when one tenant has that
// many bytes in the file.
//
// # Lifetime
//
// Install adds files to a table and retires others. The Store publishes the
// live files of all tables as an immutable fileSet via an atomic pointer. Each
// fileSet holds one pin in part.pins for every file it contains, and a
// reference count starting at 1 while current on the Store. Snapshot loads
// the current fileSet and increments its reference count with a
// compare-and-swap loop (retrying if the count already reached zero), without
// acquiring Store.mu. Install and Close publish a new fileSet under Store.mu
// and decrement the old fileSet's reference count; after Close, Snapshot
// returns an empty fileSet. Whichever goroutine drops a fileSet's reference
// count to zero acquires Store.mu, drops the fileSet's pin on each of its
// files, and removes and syncs the directory for any file that is no longer
// live or pinned, unless Close has already run. Serializing final release
// with Store.mu prevents removals from racing with Close or with commitFile
// for the same content hash. Open removes the temporary files and the .cpart
// files that the owner does not name, and fails when a file that it names
// does not exist.
//
// # Open files
//
// A Store reads its files through a Group of a filepool.Pool, which the
// Store shares with the other stores of the node, so that the number of
// the open files of the node has one bound. A file is open only while a
// read uses it, or while the Pool keeps it. The Store evicts a file from
// the Group before it removes the file, so no removed file stays open
// after its last read.
//
// # Failures
//
// Each header, chunk, directory, and footer has a CRC-32C. A read that finds
// a checksum that does not match, a file that is not whole, or an I/O error
// calls OnCorrupt and fails with diskerr.ErrDataCorrupted: it returns no
// part of the data. A write, a sync, a rename, or a removal that fails calls
// OnFatalIO and fails with diskerr.ErrWriteFailed, with no second try. After
// that the Store is broken, and each later build fails with the same error.
// A disk that stalls is the concern of the FS that the owner gives: a Watch
// reports it.
//
// # Cache
//
// A ChunkCache holds decoded chunks up to a fixed number of bytes, apart from
// the block cache of the KV Store. A node shares one among its Stores. A
// chunk is immutable once decoded, so readers share it.
package columnar

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/filepool"
)

const (
	partSuffix = ".cpart"
	tmpSuffix  = ".cpart.tmp"
)

// Options configures a Store.
type Options struct {
	// Cache holds the decoded chunks. A Store without one makes a cache of
	// DefaultCacheBytes of its own.
	Cache *ChunkCache
	// OnCorrupt is called with each error of a read that found corrupted
	// data. The process stops on it.
	OnCorrupt func(error)
	// OnFatalIO is called with each error of a write, a sync, a rename, or a
	// removal. The process stops on it.
	OnFatalIO func(error)
	// TargetFileBytes is the bytes of a file after which a build starts the
	// next file, or 0 for DefaultTargetFileBytes.
	TargetFileBytes int64
	// Files is the pool of the open files that the Store shares with the
	// other stores of the node. A Store without one makes a pool of
	// open_files_max files of its own.
	Files *filepool.Pool
	// Budget, when non-nil, receives the in-memory .cpart metadata footprint
	// under its ColumnarPartMeta account.
	Budget *memlimit.Budget
}

// LivePart names a .cpart file of a table that the owner of a Store holds.
type LivePart struct {
	TableID ids.ObjectID
	Hash    [sha256.Size]byte
}

// Stats describes the files of a Store.
type Stats struct {
	// SizeBytes is the bytes of all the .cpart files on the disk.
	SizeBytes int64
	// Parts is the number of the files that the tables hold.
	Parts int
	// PinnedBytes is the bytes of the files that no table holds: files that
	// a Snapshot pins after Install retired them, and files that a build
	// wrote and that Install did not add yet.
	PinnedBytes int64
	// LargestLivePartBytes is the byte size of the largest live .cpart file
	// held by any table, or 0 when no table holds a live file.
	LargestLivePartBytes int64
}

// Store is the Columnar Store of one directory. Its methods are safe for
// concurrent use. The owner runs one build at a time.
type Store struct {
	fs          vfs.FS
	dir         string
	cache       *ChunkCache
	codecs      codecs
	onCorrupt   func(error)
	onFatalIO   func(error)
	targetBytes int64
	tmpSeq      atomic.Uint64
	// files opens the .cpart files by their paths.
	files *filepool.Group[vfs.File]

	// current holds the latest published immutable fileSet. Writes happen under
	// mu; Snapshot reads it without mu. It is never nil after Open returns.
	current atomic.Pointer[fileSet]

	mu       sync.Mutex
	metaAcct *memlimit.Account
	parts    map[[sha256.Size]byte]*part
	broken   error
	closed   bool
	// sizeBytes, partCount, pinnedBytes, and largestLivePartBytes are the
	// numbers of Stats. They change under mu, and Stats reads them without
	// it, so that a removal of a file under mu does not hold up a reader of
	// the numbers.
	sizeBytes, partCount, pinnedBytes, largestLivePartBytes atomic.Int64
}

// fileSet is an immutable snapshot of the live .cpart files of all tables.
// Every file in tables holds one pin in part.pins from newFileSetLocked until
// releaseFileSetLocked runs after refs drops to zero.
type fileSet struct {
	s      *Store
	tables []tableParts
	refs   atomic.Int64
}

// newFileSetLocked creates a published fileSet with reference count 1 and
// takes one pin in part.pins for each part in tables. The caller holds s.mu,
// or is Open before returning s.
func newFileSetLocked(s *Store, tables []tableParts) *fileSet {
	fs := &fileSet{s: s, tables: tables}
	fs.refs.Store(1)
	for _, t := range tables {
		for _, p := range t.parts {
			p.pins++
		}
	}
	return fs
}

// acquire increments the reference count of fs unless it has already reached
// zero, in which case it returns false so the caller reloads Store.current.
func (fs *fileSet) acquire() bool {
	for {
		refs := fs.refs.Load()
		if refs <= 0 {
			return false
		}
		if fs.refs.CompareAndSwap(refs, refs+1) {
			return true
		}
	}
}

// release decrements the reference count of fs and, when it reaches zero,
// acquires Store.mu to release the fileSet's pins.
func (fs *fileSet) release() {
	if fs.refs.Add(-1) != 0 {
		return
	}
	s := fs.s
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.releaseFileSetLocked(fs)
}

// tableParts is the files of one table, in increasing order of the tenant
// part and the Row ID of their first rows. Once published in a fileSet,
// neither the struct nor its parts and views slices are mutated.
type tableParts struct {
	id    ids.ObjectID
	parts []*part
	views []colpart.PartView
}

// ErrClosed is the error of a Store after Close.
var ErrClosed = errors.New("the columnar store is closed")

// Open opens the Store in the directory dir of fsys, and makes the directory
// when it does not exist. live names the files of each table. Open removes
// the temporary files and each .cpart file that live does not name, and
// syncs the directory. It fails with diskerr.ErrDataCorrupted when a file of
// live does not exist or is not whole, or when the directory holds a name
// that is no file of a Store.
func Open(fsys vfs.FS, dir string, live []LivePart, opts Options) (*Store, error) {
	s := &Store{
		fs: fsys, dir: dir, cache: opts.Cache, onCorrupt: opts.OnCorrupt, onFatalIO: opts.OnFatalIO,
		targetBytes: opts.TargetFileBytes, metaAcct: opts.Budget.Account(memlimit.ColumnarPartMeta),
		parts: map[[sha256.Size]byte]*part{},
	}
	if s.cache == nil {
		s.cache = NewChunkCache(DefaultCacheBytes)
	}
	if s.targetBytes <= 0 {
		s.targetBytes = DefaultTargetFileBytes
	}
	pool := opts.Files
	if pool == nil {
		pool = filepool.New(int(storagefixed.OpenFilesMax))
	}
	// A failed close of a file that the Pool closes for another store is a
	// failed read of the disk. OnCorrupt takes no lock of the Store.
	s.files = filepool.Attach(pool, fsys.Open, func(err error) {
		_ = s.corrupt(diskerr.Corrupted(fmt.Errorf("close a .cpart file of the columnar store in %s: %w", dir, err)))
	})
	if err := makeDir(fsys, dir); err != nil {
		return nil, s.closeAll(s.fatal(fmt.Errorf("open the columnar store in %s: %w", dir, diskerr.WriteFailed(err))))
	}
	names, err := fsys.List(dir)
	if err != nil {
		return nil, s.closeAll(s.corrupt(diskerr.Corrupted(fmt.Errorf("open the columnar store in %s: %w", dir, err))))
	}
	want := map[[sha256.Size]byte]ids.ObjectID{}
	for _, lp := range live {
		if t, ok := want[lp.Hash]; ok && t != lp.TableID {
			return nil, s.closeAll(fmt.Errorf("open the columnar store in %s: the file %s is named for the tables %d and %d", dir, fileName(lp.Hash), t, lp.TableID))
		}
		want[lp.Hash] = lp.TableID
	}
	var tables []tableParts
	removed := false
	for _, name := range names {
		path := filepath.Join(dir, name)
		switch {
		case strings.HasSuffix(name, tmpSuffix):
		case strings.HasSuffix(name, partSuffix):
			h, ok := ParseName(name)
			if !ok {
				return nil, s.closeAll(s.corrupt(diskerr.Corrupted(fmt.Errorf("open the columnar store in %s: the name %q is not the hash of a .cpart file", dir, name))))
			}
			table, ok := want[h]
			if !ok {
				break
			}
			p, err := s.openPart(path, h)
			if err != nil {
				return nil, s.closeAll(s.corrupt(fmt.Errorf("open the columnar store in %s: %w", dir, err)))
			}
			if p.table != table {
				err := diskerr.Corrupted(fmt.Errorf("open the columnar store in %s: the file %s holds the table %d, and is named for the table %d", dir, name, p.table, table))
				return nil, s.closeAll(s.corrupt(err))
			}
			p.live = true
			p.metaBytes = partMetaBytes(p.h, p.rgs)
			s.parts[h] = p
			tables = addLivePart(tables, table, p)
			s.partCount.Add(1)
			s.sizeBytes.Add(p.size)
			s.metaAcct.Add(p.metaBytes)
			continue
		default:
			return nil, s.closeAll(s.corrupt(diskerr.Corrupted(fmt.Errorf("open the columnar store in %s: the name %q is no file of a columnar store", dir, name))))
		}
		if err := fsys.Remove(path); err != nil {
			return nil, s.closeAll(s.fatal(fmt.Errorf("open the columnar store in %s: remove %s: %w", dir, name, diskerr.WriteFailed(err))))
		}
		removed = true
	}
	for _, lp := range live {
		if _, ok := s.parts[lp.Hash]; !ok {
			return nil, s.closeAll(s.corrupt(diskerr.Corrupted(fmt.Errorf("open the columnar store in %s: the file %s of the table %d does not exist", dir, fileName(lp.Hash), lp.TableID))))
		}
	}
	if removed {
		if err := syncDir(fsys, dir); err != nil {
			return nil, s.closeAll(s.fatal(fmt.Errorf("open the columnar store in %s: %w", dir, diskerr.WriteFailed(err))))
		}
	}
	s.largestLivePartBytes.Store(maxLivePartBytes(tables))
	s.current.Store(newFileSetLocked(s, tables))
	return s, nil
}

// ParseName returns the SHA-256 of the bytes of the .cpart file name, which
// the name of the file gives. ok is false for another name.
func ParseName(name string) ([sha256.Size]byte, bool) {
	var h [sha256.Size]byte
	hexed, ok := strings.CutSuffix(name, partSuffix)
	if !ok || len(hexed) != 2*sha256.Size || strings.ToLower(hexed) != hexed {
		return h, false
	}
	if _, err := hex.Decode(h[:], []byte(hexed)); err != nil {
		return h, false
	}
	return h, true
}

// closeAll closes the files and metadata account of the Store after Open
// failed, and returns err.
func (s *Store) closeAll(err error) error {
	s.metaAcct.Close()
	return errors.Join(err, s.files.Close())
}

// makeDir makes the directory dir and each parent that does not exist, and
// syncs the parent of each directory that it makes, so that the name of a
// new directory is durable before a file in it is. It syncs the parent of
// dir also when dir exists, because a stop of the process during an earlier
// Open can leave a directory whose name is not durable.
func makeDir(fsys vfs.FS, dir string) error {
	dir = filepath.Clean(dir)
	parent := filepath.Dir(dir)
	info, err := fsys.Stat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if parent != dir {
			if err := makeDir(fsys, parent); err != nil {
				return err
			}
		}
		if err := fsys.Mkdir(dir); err != nil {
			return err
		}
	case err != nil:
		return err
	case !info.IsDir():
		return fmt.Errorf("%s is not a directory", dir)
	}
	if parent == dir {
		return nil
	}
	return syncDir(fsys, parent)
}

// syncDir syncs the directory dir.
func syncDir(fsys vfs.FS, dir string) (err error) {
	d, err := fsys.OpenDir(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, d.Close()) }()
	return d.Sync()
}

// fatal reports err, a failure of a write, to OnFatalIO, breaks the Store,
// and returns err. The mark of diskerr in err goes outside it, so that the
// mark holds the text around it, such as the name of the file.
func (s *Store) fatal(err error) error {
	err = diskerr.Outside(err)
	s.mu.Lock()
	if s.broken == nil {
		s.broken = err
	}
	s.mu.Unlock()
	if s.onFatalIO != nil {
		s.onFatalIO(err)
	}
	return err
}

// corrupt reports err, a read of corrupted data, to OnCorrupt, and returns
// err. The mark of diskerr in err goes outside it, as in fatal.
func (s *Store) corrupt(err error) error {
	err = diskerr.Outside(err)
	if s.onCorrupt != nil {
		s.onCorrupt(err)
	}
	return err
}

func (s *Store) nextTmp() uint64 { return s.tmpSeq.Add(1) }

// check returns the error of a Store that cannot build. The caller holds
// mu.
func (s *Store) check() error {
	if s.closed {
		return ErrClosed
	}
	return s.broken
}

// addLivePart adds p to table id in tables, which the caller owns and has not
// published yet.
func addLivePart(tables []tableParts, id ids.ObjectID, p *part) []tableParts {
	i, ok := findTable(tables, id)
	if !ok {
		tables = slices.Insert(tables, i, tableParts{id: id})
	}
	t := &tables[i]
	parts := append(slices.Clone(t.parts), p)
	slices.SortFunc(parts, compareFirstRows)
	t.parts, t.views = parts, viewsOf(parts)
	return tables
}

func compareFirstRows(a, b *part) int {
	if c := bytes.Compare(a.info.MinTenant, b.info.MinTenant); c != 0 {
		return c
	}
	if c := cmp.Compare(a.rgs[0].spans[0].MinRowID, b.rgs[0].spans[0].MinRowID); c != 0 {
		return c
	}
	return bytes.Compare(a.hash[:], b.hash[:])
}

func viewsOf(parts []*part) []colpart.PartView {
	views := make([]colpart.PartView, len(parts))
	for i, p := range parts {
		views[i] = p
	}
	return views
}

// findTable returns the index where table id is or belongs in tables.
func findTable(tables []tableParts, id ids.ObjectID) (int, bool) {
	return slices.BinarySearchFunc(tables, id, func(t tableParts, id ids.ObjectID) int { return cmp.Compare(t.id, id) })
}

// commitFile renames the written file tmp of the table to the name of the
// hash of info, syncs the directory, and pins the file for the build. When
// the Store has a file with that hash, the bytes are the same, and it
// removes tmp and pins that file.
func (s *Store) commitFile(tmp string, table ids.ObjectID, info *PartInfo) error {
	name := filepath.Join(s.dir, fileName(info.Hash))
	s.mu.Lock()
	if err := s.check(); err != nil {
		s.mu.Unlock()
		return err
	}
	if p, ok := s.parts[info.Hash]; ok {
		p.builds++
		s.mu.Unlock()
		if err := s.fs.Remove(tmp); err != nil {
			return s.fatal(fmt.Errorf("remove the .cpart file %s: %w", tmp, diskerr.WriteFailed(err)))
		}
		return nil
	}
	// The entry holds the name while the file moves to it, so that no
	// release removes a file of the same name in between.
	p := &part{s: s, hash: info.Hash, name: name, size: int64(info.SizeBytes), table: table, builds: 1}
	s.parts[info.Hash] = p
	s.mu.Unlock()
	if err := s.fs.Rename(tmp, name); err != nil {
		return s.fatal(fmt.Errorf("rename the .cpart file %s to %s: %w", tmp, name, diskerr.WriteFailed(err)))
	}
	if err := syncDir(s.fs, s.dir); err != nil {
		return s.fatal(fmt.Errorf("sync the columnar store in %s: %w", s.dir, diskerr.WriteFailed(err)))
	}
	opened, err := s.openPart(name, info.Hash)
	if err != nil {
		return s.corrupt(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p.h, p.rgs, p.info = opened.h, opened.rgs, opened.info
	p.metaBytes = partMetaBytes(p.h, p.rgs)
	s.sizeBytes.Add(p.size)
	s.pinnedBytes.Add(p.size)
	s.metaAcct.Add(p.metaBytes)
	return nil
}

// releaseFileSetLocked drops the fileSet's pin on each part it holds and
// removes any part that is no longer live or pinned, unless the Store is
// closed. Because Snapshot.Close has no error return, a removal failure
// latches s.broken and calls s.onFatalIO via release. The caller holds mu.
func (s *Store) releaseFileSetLocked(fs *fileSet) error {
	var errs []error
	for _, t := range fs.tables {
		for _, p := range t.parts {
			if err := s.release(p); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// release drops a pin of a fileSet or a reader of p, and removes its file
// when no table holds it and nothing pins it, unless the Store is closed. The
// caller holds mu. The removal runs under mu, so that a build that writes a
// file of the same name waits for it and Close never races with it.
func (s *Store) release(p *part) error {
	p.pins--
	if !p.unused() || s.closed {
		return nil
	}
	return s.remove(p)
}

// remove removes the file of p, which no table holds and nothing pins. The
// caller holds mu.
func (s *Store) remove(p *part) error {
	if err := s.unlinkPart(p); err != nil {
		s.reportFatalRemove(err)
		return err
	}
	return nil
}

// unlinkPart deletes p from the Store maps, evicts it from the file pool,
// removes its file, and syncs the directory. The caller holds mu.
func (s *Store) unlinkPart(p *part) error {
	delete(s.parts, p.hash)
	s.sizeBytes.Add(-p.size)
	s.pinnedBytes.Add(-p.size)
	if p.metaBytes != 0 {
		s.metaAcct.Add(-p.metaBytes)
		p.metaBytes = 0
	}
	var errs []error
	if err := s.files.Evict(p.name); err != nil {
		errs = append(errs, err)
	}
	if err := s.fs.Remove(p.name); err != nil {
		errs = append(errs, err)
	} else if err := syncDir(s.fs, s.dir); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return fmt.Errorf("remove the .cpart file %s: %w", p.name, diskerr.WriteFailed(errors.Join(errs...)))
	}
	return nil
}

// reportFatalRemove latches err as s.broken and calls s.onFatalIO. The caller
// holds mu.
func (s *Store) reportFatalRemove(err error) {
	if s.broken == nil {
		s.broken = err
	}
	if s.onFatalIO != nil {
		s.onFatalIO(err)
	}
}

// Install adds the files add, which a build of this Store returned, to the
// table tableID, and retires its files retire, in one step: a Snapshot
// either has all of the change or none of it. It consumes the pin of the
// build on each file of add. A retired file stays on the disk until no
// Snapshot pins it.
func (s *Store) Install(tableID ids.ObjectID, add, retire [][sha256.Size]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if len(add) == 0 && len(retire) == 0 {
		return nil
	}
	cur := s.current.Load()
	ti, hasTable := findTable(cur.tables, tableID)
	for _, h := range add {
		p, ok := s.parts[h]
		if !ok || p.live || p.builds == 0 || p.table != tableID || p.h == nil {
			return fmt.Errorf("install the .cpart file %s in the table %d: it is not a file that a build of the table returned", fileName(h), tableID)
		}
	}
	var gone []*part
	for _, h := range retire {
		p, ok := s.parts[h]
		if !ok || !p.live || p.table != tableID || !hasTable || !slices.Contains(cur.tables[ti].parts, p) {
			return fmt.Errorf("retire the .cpart file %s of the table %d: the table does not hold it", fileName(h), tableID)
		}
		gone = append(gone, p)
	}
	tables := slices.Clone(cur.tables)
	for _, h := range add {
		p := s.parts[h]
		p.live = true
		p.builds--
		s.pinnedBytes.Add(-p.size)
		s.partCount.Add(1)
		tables = addLivePart(tables, tableID, p)
	}
	if len(gone) > 0 {
		i, _ := findTable(tables, tableID)
		parts := slices.DeleteFunc(slices.Clone(tables[i].parts), func(p *part) bool { return slices.Contains(gone, p) })
		if len(parts) == 0 {
			tables = slices.Delete(tables, i, i+1)
		} else {
			tables[i].parts, tables[i].views = parts, viewsOf(parts)
		}
	}
	for _, p := range gone {
		p.live = false
		s.partCount.Add(-1)
		s.pinnedBytes.Add(p.size)
	}
	s.largestLivePartBytes.Store(maxLivePartBytes(tables))
	next := newFileSetLocked(s, tables)
	old := s.current.Swap(next)
	if old.refs.Add(-1) == 0 {
		return s.releaseFileSetLocked(old)
	}
	return nil
}

func maxLivePartBytes(tables []tableParts) int64 {
	var maxSize int64
	for _, t := range tables {
		for _, p := range t.parts {
			if p.size > maxSize {
				maxSize = p.size
			}
		}
	}
	return maxSize
}

// Discard drops the pins of a build on the files hashes, which Install did
// not add, and removes each file that nothing else pins.
func (s *Store) Discard(hashes [][sha256.Size]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var errs []error
	for _, h := range hashes {
		p, ok := s.parts[h]
		if !ok || p.builds == 0 {
			errs = append(errs, fmt.Errorf("discard the .cpart file %s: no build pins it", fileName(h)))
			continue
		}
		p.builds--
		if p.unused() {
			errs = append(errs, s.remove(p))
		}
	}
	return errors.Join(errs...)
}

// Stats returns the sizes of the files of the Store. It takes no lock, so
// it does not wait for a change of the files: each number is one that the
// Store had, and the numbers can be of two moments next to each other.
func (s *Store) Stats() Stats {
	return Stats{
		SizeBytes:            s.sizeBytes.Load(),
		Parts:                int(s.partCount.Load()),
		PinnedBytes:          s.pinnedBytes.Load(),
		LargestLivePartBytes: s.largestLivePartBytes.Load(),
	}
}

// Part returns the file hash of the Store, when the Store holds it: a file
// of a table, or a file that a build returned and that Install or Discard
// did not end. The file does not change, and the caller reads it only while
// a Snapshot or the pin of a build holds it.
func (s *Store) Part(hash [sha256.Size]byte) (colpart.PartView, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.parts[hash]
	if !ok || p.h == nil {
		return nil, false
	}
	return p, true
}

// Snapshot pins the files that the tables hold now. They stay on the disk
// until Close of the Snapshot. Snapshot does not acquire Store.mu. After
// Close of the Store, Snapshot returns an empty Snapshot.
func (s *Store) Snapshot() colpart.Snapshot {
	for {
		fs := s.current.Load()
		if fs.acquire() {
			return &snapshot{fs: fs}
		}
	}
}

// snapshot is a Snapshot of a Store.
type snapshot struct {
	fs     *fileSet
	closed atomic.Bool
}

// TableProjection returns the files of the table tableID.
func (sn *snapshot) TableProjection(tableID ids.ObjectID) colpart.TableProjection {
	i, ok := findTable(sn.fs.tables, tableID)
	if !ok {
		return projection(nil)
	}
	return projection(sn.fs.tables[i].views)
}

// Close releases the files. A second Close does nothing.
func (sn *snapshot) Close() {
	if sn.closed.Swap(true) {
		return
	}
	sn.fs.release()
}

// projection is the files of one table in a Snapshot.
type projection []colpart.PartView

// Parts returns the files.
func (p projection) Parts() []colpart.PartView { return p }

// Close closes the files of the Store: a file that a read uses closes when
// the read ends, and no read opens a file after Close. It does not remove a
// file, also not at a later Close of a Snapshot.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	old := s.current.Swap(newFileSetLocked(s, nil))
	if old.refs.Add(-1) == 0 {
		_ = s.releaseFileSetLocked(old)
	}
	s.metaAcct.Close()
	return s.files.Close()
}

// BuildSeal writes the rows that next gives into new .cpart files of the
// table tableID with the columns cols, in increasing order of their IDs.
// next fills the row r and returns true, or returns false after the last
// row. The rows come in increasing order of their tenant part and their Row
// ID. BuildSeal returns the files that it wrote, each pinned until Install
// or Discard. It installs nothing.
func (s *Store) BuildSeal(tableID ids.ObjectID, cols []colpart.Column, next func(r *colpart.Row) (bool, error)) ([]PartInfo, error) {
	s.mu.Lock()
	err := s.check()
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	w, err := newWriter(s, tableID, cols)
	if err != nil {
		return nil, err
	}
	var r colpart.Row
	for {
		r = colpart.Row{Values: r.Values[:0]}
		ok, err := next(&r)
		if err == nil && ok {
			err = w.add(&r)
		}
		if err != nil {
			return nil, errors.Join(err, w.abort())
		}
		if !ok {
			break
		}
	}
	return w.close()
}

// BuildRewrite writes the rows of the files olds of the table tableID into
// new .cpart files with the columns cols, in increasing order of their IDs.
// For each row of olds, in increasing order of the tenant part and the Row
// ID, it fills r with the row and calls keep. A value of r is that of the
// old file when present holds true for its column; else the old file does
// not hold it, because the column was added after the file, or because the
// STRING value is oversized, or because the DECIMAL scale of the column is
// not that of the file, and keep sets it. keep may change any value, and
// returns false to leave the row out. The bytes of r belong to the rewrite,
// and are valid until keep returns: they share no memory with the file, the
// cache, or a Snapshot.
//
// extra, when it is not nil, gives more rows to write, as next of
// BuildSeal does, in increasing order of their tenant part and their Row
// ID. BuildRewrite merges them with the rows of olds in that order: a row
// of olds and a row of extra with the same tenant part and Row ID are one
// row twice, and the build fails unless keep leaves out the row of olds.
// BuildRewrite returns the files that it wrote, none when it kept no row,
// each pinned until Install or Discard. It installs nothing, and retires
// nothing.
func (s *Store) BuildRewrite(tableID ids.ObjectID, cols []colpart.Column, olds [][sha256.Size]byte, keep func(r *colpart.Row, present []bool) (bool, error), extra func(r *colpart.Row) (bool, error)) (infos []PartInfo, err error) {
	var srcs []*rewriteSource
	s.mu.Lock()
	err = s.check()
	for _, h := range olds {
		if err != nil {
			break
		}
		p, ok := s.parts[h]
		if !ok || p.table != tableID || p.h == nil {
			err = fmt.Errorf("rewrite the .cpart file %s of the table %d: the store does not hold it", fileName(h), tableID)
			break
		}
		p.pins++
		srcs = append(srcs, &rewriteSource{p: p, want: cols})
	}
	s.mu.Unlock()
	releaseSrcs := func() error {
		if len(srcs) == 0 {
			return nil
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		var rerr error
		for _, src := range srcs {
			rerr = errors.Join(rerr, s.release(src.p))
		}
		srcs = nil
		return rerr
	}
	defer func() {
		err = errors.Join(err, releaseSrcs())
	}()
	if err != nil {
		return nil, err
	}
	w, err := newWriter(s, tableID, cols)
	if err != nil {
		return nil, err
	}
	present := make([]bool, len(cols))
	var r, x colpart.Row
	var buf []byte
	// hasX is true when x holds the next row of extra, and xDone after its
	// last row.
	hasX, xDone := false, extra == nil
	for {
		var cur *rewriteSource
		for _, src := range srcs {
			if err := src.fill(); err != nil {
				return nil, errors.Join(err, w.abort())
			}
			if src.done() {
				continue
			}
			if cur == nil || cur.compare(src) > 0 {
				cur = src
			}
		}
		if !hasX && !xDone {
			x = colpart.Row{Values: x.Values[:0]}
			ok, err := extra(&x)
			if err != nil {
				return nil, errors.Join(err, w.abort())
			}
			hasX, xDone = ok, !ok
		}
		if cur == nil && !hasX {
			break
		}
		if hasX && (cur == nil || cur.compareRow(x.EncTenant, x.RowID) > 0) {
			hasX = false
			if err := w.add(&x); err != nil {
				return nil, errors.Join(err, w.abort())
			}
			continue
		}
		buf = cur.row(&r, present, buf)
		cur.i++
		ok, err := keep(&r, present)
		if err == nil && ok {
			err = w.add(&r)
		}
		if err != nil {
			return nil, errors.Join(err, w.abort())
		}
	}
	if rerr := releaseSrcs(); rerr != nil {
		return nil, errors.Join(rerr, w.abort())
	}
	return w.close()
}

// rewriteSource reads the rows of one file for BuildRewrite, a Row Group at
// a time, without the cache. It reads only the chunks of the columns of want
// that the file holds with the same kind.
type rewriteSource struct {
	p      *part
	want   []colpart.Column
	rg     int
	i      int
	loaded bool
	sys    [sysChunks]*block
	cols   map[uint64]*block
	span   int
}

// fill loads the Row Group of the next row.
func (r *rewriteSource) fill() error {
	for !r.done() && (!r.loaded || r.i == r.p.rgs[r.rg].rows) {
		if r.loaded {
			r.rg++
			r.i, r.span, r.loaded = 0, 0, false
			continue
		}
		for j, id := range [sysChunks]uint64{sysRowID, sysPK, sysKVBytes} {
			b, err := r.p.load(r.rg, id, false)
			if err != nil {
				return err
			}
			r.sys[j] = b
		}
		r.cols = map[uint64]*block{}
		for _, c := range r.want {
			if ci, ok := r.p.column(c.ID); !ok || r.p.h.cols[ci].Kind != c.Kind {
				continue
			}
			b, err := r.p.load(r.rg, c.ID, false)
			if err != nil {
				return err
			}
			r.cols[c.ID] = b
		}
		r.loaded = true
	}
	return nil
}

func (r *rewriteSource) done() bool { return r.rg >= len(r.p.rgs) }

// tenant returns the tenant part of the next row.
func (r *rewriteSource) tenant() []byte {
	spans := r.p.rgs[r.rg].spans
	for r.span < len(spans)-1 && uint32(r.i) >= spans[r.span].StartRow+spans[r.span].RowCount {
		r.span++
	}
	return spans[r.span].EncTenant
}

// rowID returns the Row ID of the next row.
func (r *rewriteSource) rowID() ids.RowID { return r.sys[0].rowIDs[r.i] }

// compare compares the next rows of r and o.
func (r *rewriteSource) compare(o *rewriteSource) int {
	return r.compareRow(o.tenant(), o.rowID())
}

// compareRow compares the next row of r with the row of the tenant part enc
// and the Row ID rowID.
func (r *rewriteSource) compareRow(enc []byte, rowID ids.RowID) int {
	if c := bytes.Compare(r.tenant(), enc); c != 0 {
		return c
	}
	return cmp.Compare(r.rowID(), rowID)
}

// row fills out with the next row for the columns want, and returns buf. It
// copies the bytes of out into buf, so that keep can change them without a
// change of the chunk, which the cache and the Snapshots share. buf holds
// the bytes of one row at a time.
func (r *rewriteSource) row(out *colpart.Row, present []bool, buf []byte) []byte {
	need := len(r.tenant()) + len(r.sys[1].str(r.i))
	for j, c := range r.want {
		present[j] = r.has(c)
		if present[j] && c.Kind == colpart.KindString && !r.cols[c.ID].nulls.has(r.i) {
			need += len(r.cols[c.ID].str(r.i))
		}
	}
	// buf does not grow below, so each slice of it stays in place.
	buf = slices.Grow(buf[:0], need)
	take := func(b []byte) []byte {
		at := len(buf)
		buf = append(buf, b...)
		return buf[at:len(buf):len(buf)]
	}
	out.EncTenant = take(r.tenant())
	out.RowID = r.rowID()
	out.PK = take(r.sys[1].str(r.i))
	out.KVBytes = uint32(r.sys[2].u64[r.i])
	out.Values = slices.Grow(out.Values[:0], len(r.want))[:len(r.want)]
	for j, c := range r.want {
		v := &out.Values[j]
		*v = colpart.Value{}
		if !present[j] {
			continue
		}
		b := r.cols[c.ID]
		if b.nulls.has(r.i) {
			v.Null = true
			continue
		}
		switch c.Kind {
		case colpart.KindBool:
			v.Bool = b.bools[r.i]
		case colpart.KindInt64:
			v.Int64 = b.i64[r.i]
		case colpart.KindUint64:
			v.Uint64 = b.u64[r.i]
		case colpart.KindFloat64:
			v.Float64 = b.f64[r.i]
		case colpart.KindDecimal:
			v.Decimal = b.dec[r.i]
		case colpart.KindBytes16:
			v.Bytes16 = b.b16[r.i]
		case colpart.KindString:
			v.String = take(b.str(r.i))
		case colpart.KindInvalid:
		}
	}
	return buf
}

// has reports whether the file holds the value of the column c at the next
// row: it has the column with the same kind and, for a DECIMAL column, the
// same scale, and the value is not oversized.
func (r *rewriteSource) has(c colpart.Column) bool {
	b, ok := r.cols[c.ID]
	if !ok || b.oversized.has(r.i) {
		return false
	}
	return c.Kind != colpart.KindDecimal || b.scale == c.Scale
}
