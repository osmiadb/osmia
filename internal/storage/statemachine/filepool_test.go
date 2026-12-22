package statemachine_test

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// fdFS is a vfs.FS on vfs.Mem that counts the files that are open: those
// that Open opened for reading, of each path, and those that Create and
// OpenReadWrite opened for writing. An Open fails with EMFILE when it would
// make more files open for reading than limit, unless limit is 0.
type fdFS struct {
	vfstest.HookFS

	mu       sync.Mutex
	limit    int
	opens    int
	reads    int
	maxReads int
	writes   int
	byPath   map[string]int
	// failClose makes the closes of the files fail.
	failClose bool
}

func newFDFS() *fdFS {
	c := &fdFS{byPath: map[string]int{}}
	c.HookFS = vfstest.HookFS{
		Base:            vfs.NewMem(),
		OnOpen:          c.open,
		OnCreate:        c.create,
		OnOpenReadWrite: c.openReadWrite,
	}
	return c
}

func (c *fdFS) open(base vfs.FS, name string) (vfs.File, error) {
	c.mu.Lock()
	if c.limit > 0 && c.reads >= c.limit {
		c.mu.Unlock()
		return nil, &fs.PathError{Op: "open", Path: name, Err: syscall.EMFILE}
	}
	c.opens++
	c.reads++
	c.maxReads = max(c.maxReads, c.reads)
	c.byPath[name]++
	c.mu.Unlock()
	f, err := base.Open(name)
	if err != nil {
		c.closed(name, false)
		return nil, err
	}
	return c.file(f, name, false), nil
}

func (c *fdFS) create(base vfs.FS, name string) (vfs.File, error) {
	return c.writer(name, base.Create)
}

func (c *fdFS) openReadWrite(base vfs.FS, name string) (vfs.File, error) {
	return c.writer(name, base.OpenReadWrite)
}

func (c *fdFS) writer(name string, open func(string) (vfs.File, error)) (vfs.File, error) {
	f, err := open(name)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.writes++
	c.mu.Unlock()
	return c.file(f, name, true), nil
}

func (c *fdFS) closed(name string, write bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if write {
		c.writes--
		return
	}
	c.reads--
	c.byPath[name]--
}

// counts returns the files open for reading, the most of them at once, and
// the files open for writing.
func (c *fdFS) counts() (reads, maxReads, writes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reads, c.maxReads, c.writes
}

// openCalls returns the number of the calls of Open.
func (c *fdFS) openCalls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opens
}

// openOf returns the number of the files at path open for reading.
func (c *fdFS) openOf(path string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.byPath[path]
}

func (c *fdFS) setLimit(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.limit, c.maxReads = n, c.reads
}

// file returns f, whose close counts the file at name as closed, for
// writing when write is true.
func (c *fdFS) file(f vfs.File, name string, write bool) vfs.File {
	return &vfstest.HookFile{Base: f, OnClose: func(base vfs.File) error {
		err := base.Close()
		c.closed(name, write)
		c.mu.Lock()
		fail := c.failClose
		c.mu.Unlock()
		if err == nil && fail {
			err = fmt.Errorf("the test fails the close: %w", syscall.EIO)
		}
		return err
	}}
}

func (c *fdFS) setFailClose(fail bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failClose = fail
}

// countNames returns the number of the names in the directory dir and the
// directories in it that end with one of the suffixes.
func countNames(t *testing.T, fsys vfs.FS, dir string, suffixes ...string) int {
	t.Helper()
	names, err := fsys.List(dir)
	if err != nil {
		t.Fatalf("List %s: %v", dir, err)
	}
	n := 0
	for _, name := range names {
		path := filepath.Join(dir, name)
		if info, err := fsys.Stat(path); err == nil && info.IsDir() {
			n += countNames(t, fsys, path, suffixes...)
			continue
		}
		for _, s := range suffixes {
			if strings.HasSuffix(name, s) {
				n++
			}
		}
	}
	return n
}

// TestOneFilePoolBoundsTheOpenFilesOfTheLayers puts more than 2,000 data
// files, .cpart files, and segment files of a KV Store, a Columnar Store,
// and a Stream layer on one pool of 32 open files. The files open for
// reading stay within the pool, the reads of many goroutines never find no
// descriptor, and a file that a layer removes has no open file after the
// reads that use it end.
func TestOneFilePoolBoundsTheOpenFilesOfTheLayers(t *testing.T) {
	const (
		limit    = 32
		kvFiles  = 40
		parts    = 1000
		segments = 1000
		workers  = 8
		table    = 7
	)
	fsys := newFDFS()
	pool := filepool.New(limit)

	kvPool := kv.NewPool(kv.PoolOptions{Files: pool})
	tables, err := kv.Open(fsys, "kv", kv.Options{Clock: clock.Real{}, Group: func([]byte) int { return 0 }, Executor: backgroundtest.New(t, clock.Real{}), Pool: kvPool})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := tables.Close(); err != nil {
			t.Errorf("Close of the KV Store: %v", err)
		}
	})
	kvKey := func(i int) []byte { return fmt.Appendf(nil, "key-%04d", i) }
	for i := range kvFiles {
		var b kv.Batch
		b.Set(kvKey(i), fmt.Appendf(nil, "value-%d", i))
		if err := tables.Write(&b); err != nil {
			t.Fatal(err)
		}
		if err := tables.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	cols, err := columnar.Open(fsys, "columnar", nil, columnar.Options{Files: pool, Cache: columnar.NewChunkCache(0), TargetFileBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cols.Close(); err != nil {
			t.Errorf("Close of the Columnar Store: %v", err)
		}
	})
	colDefs := []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}
	i := 0
	infos, err := cols.BuildSeal(table, colDefs, func(r *colpart.Row) (bool, error) {
		if i == parts {
			return false, nil
		}
		*r = colpart.Row{EncTenant: fmt.Appendf(nil, "t%04d", i), RowID: 1, PK: []byte("pk"), Values: []colpart.Value{{Int64: int64(i)}}}
		i++
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	hashes := make([][32]byte, len(infos))
	for j, info := range infos {
		hashes[j] = info.Hash
	}
	if err := cols.Install(table, hashes, nil); err != nil {
		t.Fatal(err)
	}

	streams, err := stream.Open(fsys, "streams", nil, stream.Options{Files: pool, SegmentSize: 64})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := streams.Close(); err != nil {
			t.Errorf("Close of the Stream layer: %v", err)
		}
	})
	event := func(pos int) []byte { return fmt.Appendf(nil, "the event at position %08d", pos) }
	for pos := 0; pos < segments; pos += 50 {
		var events [][]byte
		for j := range 50 {
			events = append(events, event(pos+j))
		}
		if err := streams.Append(1, logentry.StreamPos(pos), events); err != nil {
			t.Fatal(err)
		}
		if err := streams.Sync(); err != nil {
			t.Fatal(err)
		}
	}

	files := countNames(t, fsys, ".", ".data", ".value", ".cpart", ".seg")
	if files <= 2000 {
		t.Fatalf("the layers have %d files, want more than 2,000", files)
	}
	reads, _, writes := fsys.counts()
	if reads > limit || pool.Count() > limit || reads != pool.Count() {
		t.Fatalf("after the writes of %d files, %d files are open for reading and the pool counts %d, want at most %d", files, reads, pool.Count(), limit)
	}
	if writes > 1 {
		t.Fatalf("%d files are open for writing, want the last segment only", writes)
	}

	// The reads of many goroutines at once.
	readSnap := cols.Snapshot()
	views := readSnap.TableProjection(table).Parts()
	fsys.setLimit(limit + workers)
	err = testworkers.EachOn(workers, workers, func(w int) error {
		r := rand.New(rand.NewPCG(uint64(w), 1))
		var b colpart.ColBatch
		for range 400 {
			switch r.IntN(3) {
			case 0:
				k := r.IntN(kvFiles)
				v, ok, err := tables.Get(kvKey(k))
				if err != nil || !ok || string(v) != fmt.Sprintf("value-%d", k) {
					return fmt.Errorf("Get of the key %d gives %q, %v, %w", k, v, ok, err)
				}
			case 1:
				k := r.IntN(len(views))
				rg, err := views[k].RowGroup(0)
				if err == nil {
					err = rg.Read(&b, 0, 1, []ids.ColumnID{1}, colpart.SysAll)
				}
				if err != nil {
					return fmt.Errorf("read the .cpart file %d: %w", k, err)
				}
			default:
				pos := r.IntN(segments)
				got, err := streams.ReadPosition(1, 1, logentry.StreamPos(pos))
				if err != nil || string(got) != string(event(pos)) {
					return fmt.Errorf("ReadPosition %d gives %q, %w", pos, got, err)
				}
			}
		}
		return nil
	})
	readSnap.Close()
	if err != nil {
		t.Fatal(err)
	}
	reads, maxReads, _ := fsys.counts()
	if reads > limit || maxReads > limit+workers {
		t.Fatalf("after the reads, %d files are open for reading, and at most %d were, want at most %d and %d", reads, maxReads, limit, limit+workers)
	}

	// A .cpart file that Install retires while a Snapshot reads it.
	snap := cols.Snapshot()
	pv := snap.TableProjection(table).Parts()[0]
	hash := pv.Hash()
	path := filepath.Join("columnar", hex.EncodeToString(hash[:])+".cpart")
	readPart := func() {
		t.Helper()
		var b colpart.ColBatch
		rg, err := pv.RowGroup(0)
		if err == nil {
			err = rg.Read(&b, 0, 1, []ids.ColumnID{1}, colpart.SysAll)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	readPart()
	if err := cols.Install(table, nil, [][32]byte{pv.Hash()}); err != nil {
		t.Fatal(err)
	}
	readPart()
	if fsys.openOf(path) != 1 {
		t.Fatalf("the retired file that a Snapshot reads has %d open files, want 1", fsys.openOf(path))
	}
	snap.Close()
	if _, err := fsys.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the retired file after the Close of the Snapshot: %v, want it removed", err)
	}
	if n := fsys.openOf(path); n != 0 {
		t.Fatalf("the removed .cpart file has %d open files", n)
	}

	// A segment that Reclaim removes after a read of it.
	if _, err := streams.ReadPosition(1, 1, 0); err != nil {
		t.Fatal(err)
	}
	seg := filepath.Join("streams", fmt.Sprintf("%020d", 1), fmt.Sprintf("%020d-%08x.seg", 0, 0))
	if fsys.openOf(seg) != 1 {
		t.Fatalf("the segment that a read used has %d open files, want 1", fsys.openOf(seg))
	}
	if err := streams.Delete(1, 5, false, false, []logentry.StreamPosRange{{Start: 0, End: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := streams.Reclaim(5, 6); err != nil {
		t.Fatal(err)
	}
	if _, err := fsys.Stat(seg); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the retired segment after Reclaim: %v, want it removed", err)
	}
	if n := fsys.openOf(seg); n != 0 {
		t.Fatalf("the removed segment has %d open files", n)
	}
}

// TestATakeSnapshotOfMoreFilesThanThePoolStaysInThePool takes a snapshot of
// a Machine with many more .cpart files than its pool of 16 open files, on a
// disk that then refuses to open more files than the pool and a few for the
// readers. TakeSnapshot reads every file and keeps the open files within
// the pool. Then reads of the snapshot in small steps, many more than its
// files, open each file at most once.
func TestATakeSnapshotOfMoreFilesThanThePoolStaysInThePool(t *testing.T) {
	const (
		limit   = 16
		tenants = 60
	)
	fsys := newFDFS()
	pool := filepool.New(limit)
	c := newColModelOn(t, fsys, kv.NewPool(kv.PoolOptions{Files: pool}))
	for i := range tenants {
		tn := fmt.Sprintf("t%03d", i)
		c.put(tn, int64(i), pks("r", 3)...)
		c.seal(tn)
	}
	if err := c.m.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	fsys.setLimit(limit + 4)
	snap, err := c.m.TakeSnapshot()
	if err != nil {
		t.Fatalf("TakeSnapshot: %v", err)
	}
	cparts := 0
	for _, f := range snap.Files() {
		if strings.HasSuffix(f.Path, ".cpart") {
			cparts++
		}
	}
	if cparts < tenants {
		t.Fatalf("the snapshot has %d .cpart files, want at least %d", cparts, tenants)
	}
	if _, maxReads, _ := fsys.counts(); maxReads > limit+4 || pool.Count() > limit {
		t.Errorf("during TakeSnapshot, at most %d files were open for reading, and the pool counts %d after it, want at most %d", maxReads, pool.Count(), limit)
	}

	before, reads := fsys.openCalls(), 0
	buf := make([]byte, 7)
	for _, f := range snap.Files() {
		r, err := snap.Open(f.Path)
		if err != nil {
			t.Fatal(err)
		}
		for off := int64(0); off < f.Size; off += int64(len(buf)) {
			if _, err := r.ReadAt(buf, off); err != nil && !errors.Is(err, io.EOF) {
				t.Fatalf("read %s at %d: %v", f.Path, off, err)
			}
			reads++
		}
	}
	if opens := fsys.openCalls() - before; opens > len(snap.Files()) || reads <= 10*len(snap.Files()) {
		t.Errorf("%d reads of a snapshot of %d files opened %d files, want at most one for each file", reads, len(snap.Files()), opens)
	}
	if _, maxReads, _ := fsys.counts(); maxReads > limit+4 || pool.Count() > limit {
		t.Errorf("during the reads, at most %d files were open for reading, and the pool counts %d after them, want at most %d", maxReads, pool.Count(), limit)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
}
