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
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/walformat"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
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
	if opts.Gate == nil {
		opts.Gate = gate.New(gate.Config{})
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

func mustShard(t *testing.T, c *CommitLog, id ids.ShardID) *ShardLog {
	t.Helper()
	s, err := c.Shard(id)
	if err != nil {
		t.Fatalf("Shard(%q): %v", id, err)
	}
	return s
}

func mustAppend(t *testing.T, s *ShardLog, data []byte) logentry.LSN {
	t.Helper()
	ticket := journaltest.MustAppend(t, t.Context(), s, data)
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
		h, _, err := walformat.DecodeFrame(data[off:])
		if err != nil {
			t.Fatalf("the frame at offset %d of %s: %v", off, path, err)
		}
		out = append(out, int(h.Count))
		off += h.Size()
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

func (c *collector) Apply(ticket logentry.Ticket, data []byte) error {
	lsn := ticket.LSN()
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

// hookFS returns a vfs.FS on fsys that calls hook with the kind and the path
// of each create, rename, and remove, and of each read, write, truncate,
// and sync of its files and directories, before the operation. When hook
// returns an error, the operation fails with it and does not reach fsys.
func hookFS(fsys vfs.FS, hook func(op, path string) error) vfs.FS {
	call := func(op, path, pathOp string) error {
		if err := hook(op, path); err != nil {
			return &fs.PathError{Op: pathOp, Path: path, Err: err}
		}
		return nil
	}
	file := func(f vfs.File, err error, path string) (vfs.File, error) {
		if err != nil {
			return nil, err
		}
		return &vfstest.HookFile{
			Base: f,
			OnRead: func(base vfs.File, p []byte) (int, error) {
				if err := call(opRead, path, opRead); err != nil {
					return 0, err
				}
				return base.Read(p)
			},
			OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
				if err := call(opRead, path, opRead); err != nil {
					return 0, err
				}
				return base.ReadAt(p, off)
			},
			OnWrite: func(base vfs.File, p []byte) (int, error) {
				if err := call(opWrite, path, opWrite); err != nil {
					return 0, err
				}
				return base.Write(p)
			},
			OnWriteAt: func(base vfs.File, p []byte, off int64) (int, error) {
				if err := call(opWrite, path, opWrite); err != nil {
					return 0, err
				}
				return base.WriteAt(p, off)
			},
			OnTruncate: func(base vfs.File, size int64) error {
				if err := call(opTruncate, path, opTruncate); err != nil {
					return err
				}
				return base.Truncate(size)
			},
			OnSync: func(base vfs.File) error {
				if err := call(opSync, path, opSync); err != nil {
					return err
				}
				return base.Sync()
			},
		}, nil
	}
	return &vfstest.HookFS{
		Base: fsys,
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			if err := call(opCreate, name, "open"); err != nil {
				return nil, err
			}
			f, err := base.Create(name)
			return file(f, err, name)
		},
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Open(name)
			return file(f, err, name)
		},
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.OpenReadWrite(name)
			return file(f, err, name)
		},
		OnOpenDir: func(base vfs.FS, name string) (vfs.Dir, error) {
			d, err := base.OpenDir(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookDir{Base: d, OnSync: func(base vfs.Dir) error {
				if err := call(opSyncDir, name, opSync); err != nil {
					return err
				}
				return base.Sync()
			}}, nil
		},
		OnRename: func(base vfs.FS, oldname, newname string) error {
			if err := call(opRename, oldname, opRename); err != nil {
				return err
			}
			return base.Rename(oldname, newname)
		},
		OnRemove: func(base vfs.FS, name string) error {
			if err := call(opRemove, name, opRemove); err != nil {
				return err
			}
			return base.Remove(name)
		},
	}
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
