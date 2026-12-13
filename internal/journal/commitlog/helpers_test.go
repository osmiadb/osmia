package commitlog

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

const dir = "/commitlog"

var errInjected = fmt.Errorf("the test makes the operation fail: %w", syscall.EIO)

func payload(shard string, i int) []byte {
	return fmt.Appendf(nil, "%s entry %d", shard, i)
}

func payloads(shard string, from, to int) [][]byte {
	var out [][]byte
	for i := from; i <= to; i++ {
		out = append(out, payload(shard, i))
	}
	return out
}

// mustOpen opens the CommitLog in dir on fsys with opts, on an executor of
// backgroundtest when opts has none, and closes it at the end of the test.
func mustOpen(t *testing.T, fsys vfs.FS, opts Options) *CommitLog {
	t.Helper()
	if opts.Executor == nil {
		opts.Executor = backgroundtest.New(t, clock.Real{})
	}
	c, err := Open(fsys, dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil && !errors.Is(err, journal.ErrClosed) && !errors.Is(err, journal.ErrWriteFailed) {
			t.Errorf("Close: %v", err)
		}
	})
	return c
}

func mustClose(t *testing.T, c *CommitLog) {
	t.Helper()
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func mustShard(t *testing.T, c *CommitLog, id string) *ShardLog {
	t.Helper()
	s, err := c.Shard(id)
	if err != nil {
		t.Fatalf("Shard(%q): %v", id, err)
	}
	return s
}

func mustAppend(t *testing.T, s *ShardLog, data []byte) logentry.LSN {
	t.Helper()
	ticket, err := s.Append(t.Context(), data)
	if err != nil {
		t.Fatalf("Append(%q): %v", data, err)
	}
	if ticket.Term() != term {
		t.Fatalf("Append(%q) gave a ticket of term %d, want term %d", data, ticket.Term(), term)
	}
	return ticket.LSN()
}

// at returns the ticket of the entry at lsn: the term of a ShardLog does not
// change.
func at(lsn logentry.LSN) logentry.Ticket { return logentry.NewTicket(term, lsn) }

func appendCommitted(t *testing.T, s *ShardLog, entries ...[]byte) {
	t.Helper()
	for _, data := range entries {
		lsn := mustAppend(t, s, data)
		if err := s.WaitCommitted(t.Context(), at(lsn)); err != nil {
			t.Fatalf("WaitCommitted(%d): %v", lsn, err)
		}
	}
}

func fileSize(t *testing.T, fsys vfs.FS, path string) int64 {
	t.Helper()
	info, err := fsys.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	return info.Size()
}

func change(t *testing.T, fsys vfs.FS, path string, f func(vfs.File) error) {
	t.Helper()
	file, err := fsys.OpenReadWrite(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	if err := f(file); err != nil {
		t.Fatalf("change %s: %v", path, err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

func writeFile(fsys vfs.FS, path string, data []byte) error {
	f, err := fsys.Create(path)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		return errors.Join(err, f.Close())
	}
	return f.Close()
}

func writeAt(t *testing.T, fsys vfs.FS, path string, data []byte, off int64) {
	t.Helper()
	change(t, fsys, path, func(f vfs.File) error {
		_, err := f.WriteAt(data, off)
		return err
	})
}

func flip(t *testing.T, fsys vfs.FS, path string, off int64) {
	t.Helper()
	b := []byte{0}
	change(t, fsys, path, func(f vfs.File) error {
		if _, err := f.ReadAt(b, off); err != nil {
			return err
		}
		b[0] ^= 0x5a
		_, err := f.WriteAt(b, off)
		return err
	})
}

func truncate(t *testing.T, fsys vfs.FS, path string, size int64) {
	t.Helper()
	change(t, fsys, path, func(f vfs.File) error { return f.Truncate(size) })
}

func segments(t *testing.T, fsys vfs.FS) []string {
	t.Helper()
	names, err := fsys.List(dir)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	var out []string
	for _, n := range names {
		if _, ok := parseSegmentName(n); ok {
			out = append(out, n)
		}
	}
	return out
}

func frameCounts(t *testing.T, fsys vfs.FS, path string) []int {
	t.Helper()
	data, err := vfs.ReadFile(fsys, path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	seq, ok := parseSegmentName(filepath.Base(path))
	if !ok {
		t.Fatalf("invalid segment name %s", path)
	}
	off, _, err := decodeSegmentHeader(data, seq)
	if err != nil {
		t.Fatalf("decodeSegmentHeader(%s): %v", path, err)
	}
	var out []int
	for off < int64(len(data)) {
		h, _, err := decodeFrame(data[off:])
		if err != nil {
			t.Fatalf("the frame at offset %d of %s: %v", off, path, err)
		}
		out = append(out, int(h.count))
		off += h.size()
	}
	return out
}

type collected struct {
	from    logentry.LSN
	entries [][]byte
}

type collector struct {
	journaltest.NoSnapshots

	mu      sync.Mutex
	got     collected
	applied logentry.LSN
}

func (c *collector) AppliedLSN() logentry.LSN {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.applied
}

func (c *collector) Apply(lsn logentry.LSN, data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if lsn != c.applied+1 {
		return fmt.Errorf("the log passed the entry at LSN %d after the entry at LSN %d", lsn, c.applied)
	}
	c.got.entries = append(c.got.entries, bytes.Clone(data))
	c.applied = lsn
	return nil
}

func collect(t *testing.T, s *ShardLog, from logentry.LSN) collected {
	t.Helper()
	got, err := tryCollect(t, s, from)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	return got
}

func tryCollect(t *testing.T, s *ShardLog, from logentry.LSN) (collected, error) {
	t.Helper()
	c := &collector{got: collected{from: from}, applied: from}
	if err := journaltest.RunTo(t.Context(), s, c, s.CommittedLSN()); err != nil {
		return collected{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.got, nil
}

func checkCollected(t *testing.T, got collected, from logentry.LSN, entries [][]byte) {
	t.Helper()
	if got.from != from {
		t.Fatalf("the state machine started at LSN %d, want LSN %d", got.from, from)
	}
	if len(got.entries) != len(entries) {
		t.Fatalf("the state machine got %d entries after LSN %d, want %d:\ngot  %q\nwant %q", len(got.entries), from, len(entries), got.entries, entries)
	}
	for i := range entries {
		if !bytes.Equal(got.entries[i], entries[i]) {
			t.Fatalf("entry %d after LSN %d is %q, want %q", i+1, from, got.entries[i], entries[i])
		}
	}
}

const (
	opCreate   = "create"
	opRename   = "rename"
	opRemove   = "remove"
	opWrite    = "write"
	opTruncate = "truncate"
	opSync     = "sync"
	opRead     = "read"
	opSyncDir  = "syncdir"
)

type hookFS struct {
	vfs.FS
	hook func(op, path string) error
}

func (h *hookFS) Create(name string) (vfs.File, error) {
	if err := h.hook(opCreate, name); err != nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	return h.wrap(h.FS.Create(name))(name)
}

func (h *hookFS) Open(name string) (vfs.File, error) {
	return h.wrap(h.FS.Open(name))(name)
}

func (h *hookFS) OpenReadWrite(name string) (vfs.File, error) {
	return h.wrap(h.FS.OpenReadWrite(name))(name)
}

func (h *hookFS) wrap(f vfs.File, err error) func(string) (vfs.File, error) {
	return func(name string) (vfs.File, error) {
		if err != nil {
			return nil, err
		}
		return &hookFile{File: f, h: h, path: name}, nil
	}
}

func (h *hookFS) OpenDir(name string) (vfs.Dir, error) {
	d, err := h.FS.OpenDir(name)
	if err != nil {
		return nil, err
	}
	return &hookDir{Dir: d, h: h, path: name}, nil
}

func (h *hookFS) Rename(oldname, newname string) error {
	if err := h.hook(opRename, oldname); err != nil {
		return &fs.PathError{Op: "rename", Path: oldname, Err: err}
	}
	return h.FS.Rename(oldname, newname)
}

func (h *hookFS) Remove(name string) error {
	if err := h.hook(opRemove, name); err != nil {
		return &fs.PathError{Op: "remove", Path: name, Err: err}
	}
	return h.FS.Remove(name)
}

type hookFile struct {
	vfs.File
	h    *hookFS
	path string
}

func (f *hookFile) call(op string) error {
	if err := f.h.hook(op, f.path); err != nil {
		return &fs.PathError{Op: op, Path: f.path, Err: err}
	}
	return nil
}

func (f *hookFile) Read(p []byte) (int, error) {
	if err := f.call(opRead); err != nil {
		return 0, err
	}
	return f.File.Read(p)
}

func (f *hookFile) ReadAt(p []byte, off int64) (int, error) {
	if err := f.call(opRead); err != nil {
		return 0, err
	}
	return f.File.ReadAt(p, off)
}

func (f *hookFile) Write(p []byte) (int, error) {
	if err := f.call(opWrite); err != nil {
		return 0, err
	}
	return f.File.Write(p)
}

func (f *hookFile) WriteAt(p []byte, off int64) (int, error) {
	if err := f.call(opWrite); err != nil {
		return 0, err
	}
	return f.File.WriteAt(p, off)
}

func (f *hookFile) Truncate(size int64) error {
	if err := f.call(opTruncate); err != nil {
		return err
	}
	return f.File.Truncate(size)
}

func (f *hookFile) Sync() error {
	if err := f.call(opSync); err != nil {
		return err
	}
	return f.File.Sync()
}

type hookDir struct {
	vfs.Dir
	h    *hookFS
	path string
}

func (d *hookDir) Sync() error {
	if err := d.h.hook(opSyncDir, d.path); err != nil {
		return &fs.PathError{Op: "sync", Path: d.path, Err: err}
	}
	return d.Dir.Sync()
}

type faults struct {
	mu    sync.Mutex
	op    string
	match func(path string) bool
}

func (f *faults) hook(op, path string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.match != nil && op == f.op && f.match(path) {
		return errInjected
	}
	return nil
}

func (f *faults) arm(op string, match func(path string) bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.op, f.match = op, match
}

func isSegment(path string) bool {
	base := filepath.Base(path)
	base, _ = strings.CutSuffix(base, tmpSuffix)
	_, ok := parseSegmentName(base)
	return ok
}

func anyPath(string) bool { return true }
