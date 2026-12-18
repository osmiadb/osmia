package filepool

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

const testDir = "db"

// countFS is a vfs.FS on vfs.Mem that counts the opens and the open files,
// and fails or holds them on demand.
type countFS struct {
	vfstest.HookFS

	mu        sync.Mutex
	opens     []string // the base names that Open opened, in order
	closed    []string // the base names that Close closed, in order
	failOpen  error
	failClose error
	panicOpen bool
	// hold, when set, is received from before each open.
	hold chan struct{}
}

func newCountFS() *countFS {
	c := &countFS{}
	c.HookFS = vfstest.HookFS{Base: vfs.NewMem(), OnOpen: c.open}
	return c
}

func (c *countFS) open(base vfs.FS, name string) (vfs.File, error) {
	c.mu.Lock()
	hold, failOpen, panicOpen := c.hold, c.failOpen, c.panicOpen
	c.mu.Unlock()
	if hold != nil {
		<-hold
	}
	if panicOpen {
		panic("the open panics")
	}
	if failOpen != nil {
		return nil, failOpen
	}
	f, err := base.Open(name)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.opens = append(c.opens, filepath.Base(name))
	c.mu.Unlock()
	return &vfstest.HookFile{Base: f, OnClose: func(base vfs.File) error {
		err := base.Close()
		c.mu.Lock()
		defer c.mu.Unlock()
		c.closed = append(c.closed, filepath.Base(name))
		if c.failClose != nil {
			return c.failClose
		}
		return err
	}}, nil
}

// openNow returns the number of files that are open.
func (c *countFS) openNow() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.opens) - len(c.closed)
}

// store is the files of one store in a Pool.
type store struct {
	cfs   *countFS
	group *Group[vfs.File]
	names []string
	// reported holds the errors that the Pool passed to report.
	reported []error
}

// newStore writes n files on a new countFS, and attaches them to p.
func newStore(t *testing.T, p *Pool, n int) *store {
	t.Helper()
	s := &store{cfs: newCountFS()}
	if err := s.cfs.Mkdir(testDir); err != nil {
		t.Fatal(err)
	}
	for i := range n {
		name := fmt.Sprintf("%03d.file", i)
		w, err := s.cfs.Create(filepath.Join(testDir, name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(fileBytes(i)); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		s.names = append(s.names, name)
	}
	s.group = Attach(p, func(name string) (vfs.File, error) {
		return s.cfs.Open(filepath.Join(testDir, name))
	}, func(err error) { s.reported = append(s.reported, err) })
	return s
}

// newTestStore returns a store of n files in a Pool of its own with limit.
func newTestStore(t *testing.T, n, limit int) *store {
	t.Helper()
	return newStore(t, New(limit), n)
}

func fileBytes(i int) []byte { return []byte(fmt.Sprintf("the bytes of the file %d", i)) }

// openRead opens the file i, and checks its bytes.
func (s *store) openRead(i int) (Handle[vfs.File], error) {
	h, err := s.group.Open(s.names[i])
	if err != nil {
		return Handle[vfs.File]{}, err
	}
	want := fileBytes(i)
	got := make([]byte, len(want))
	if _, err := h.File().ReadAt(got, 0); err != nil && !errors.Is(err, io.EOF) {
		return Handle[vfs.File]{}, errors.Join(err, h.Release())
	}
	if !bytes.Equal(got, want) {
		return Handle[vfs.File]{}, errors.Join(fmt.Errorf("file %d has the wrong bytes", i), h.Release())
	}
	return h, nil
}

// use opens the file i, reads it, and releases it.
func (s *store) use(t *testing.T, i int) {
	t.Helper()
	h, err := s.openRead(i)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Release(); err != nil {
		t.Fatal(err)
	}
}

// checkCount checks that the Group counts the files that are open.
func (s *store) checkCount(t *testing.T, want int) {
	t.Helper()
	if got, open := s.group.Count(), s.cfs.openNow(); got != want || open != want {
		t.Fatalf("the Group counts %d open files, and %d are open, want %d", got, open, want)
	}
}

func TestPoolClosesTheLeastRecentlyUsedFileAboveTheLimit(t *testing.T) {
	s := newTestStore(t, 3, 2)
	s.use(t, 0)
	s.use(t, 1)
	s.use(t, 0)
	s.checkCount(t, 2)
	s.use(t, 2)
	s.checkCount(t, 2)
	if !slices.Equal(s.cfs.closed, []string{s.names[1]}) {
		t.Fatalf("closed %v, want the least recently used file %s", s.cfs.closed, s.names[1])
	}
	s.use(t, 0)
	if len(s.cfs.opens) != 3 {
		t.Fatalf("%d opens, want 3: an open file is not opened again", len(s.cfs.opens))
	}
}

func TestAFileInUseStaysOpenAboveTheLimit(t *testing.T) {
	s := newTestStore(t, 4, 2)
	var held []Handle[vfs.File]
	for i := range 4 {
		h, err := s.openRead(i)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, h)
	}
	s.checkCount(t, 4)
	for i := range held {
		if err := held[i].Release(); err != nil {
			t.Fatal(err)
		}
	}
	s.checkCount(t, 2)
	if !slices.Equal(s.cfs.closed, []string{s.names[0], s.names[1]}) {
		t.Fatalf("closed %v, want the first two files that readers released", s.cfs.closed)
	}
}

func TestReadersThatOpenOneFileCauseOneOpen(t *testing.T) {
	const n = 8
	s := newTestStore(t, 1, 2)
	var waiting atomic.Int32
	s.cfs.hold = make(chan struct{})
	s.group.g.onWait = func(string) {
		if waiting.Add(1) == n-1 {
			close(s.cfs.hold)
		}
	}
	held := make([]Handle[vfs.File], n)
	err := testworkers.Start(n, func(i int) error {
		var err error
		held[i], err = s.openRead(0)
		return err
	}).Wait()
	if err != nil {
		t.Fatal(err)
	}
	if len(s.cfs.opens) != 1 {
		t.Fatalf("%d readers that open one file cause %d opens", n, len(s.cfs.opens))
	}
	for i := range held {
		if err := held[i].Release(); err != nil {
			t.Fatal(err)
		}
	}
	s.checkCount(t, 1)
}

func TestReadersThatOpenOneFileGetTheErrorOfTheOpen(t *testing.T) {
	const n = 8
	s := newTestStore(t, 1, 2)
	var waiting atomic.Int32
	s.cfs.hold = make(chan struct{})
	s.cfs.failOpen = syscall.EIO
	s.group.g.onWait = func(string) {
		if waiting.Add(1) == n-1 {
			close(s.cfs.hold)
		}
	}
	errs := make([]error, n)
	err := testworkers.Start(n, func(i int) error {
		_, errs[i] = s.group.Open(s.names[0])
		return nil
	}).Wait()
	if err != nil {
		t.Fatal(err)
	}
	for i, err := range errs {
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("reader %d gets %v, want the error of the open", i, err)
		}
	}
	s.checkCount(t, 0)
	s.cfs.hold, s.cfs.failOpen = nil, nil
	s.use(t, 0)
	s.checkCount(t, 1)
}

func TestAnOpenThatPanicsIsNotKept(t *testing.T) {
	s := newTestStore(t, 1, 2)
	s.cfs.panicOpen = true
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the panic of the open does not reach the reader")
			}
		}()
		_, _ = s.group.Open(s.names[0])
	}()
	s.cfs.panicOpen = false
	s.use(t, 0)
	s.checkCount(t, 1)
}

func TestAFailedCloseAboveTheLimitReachesTheReader(t *testing.T) {
	t.Run("in Open", func(t *testing.T) {
		s := newTestStore(t, 2, 1)
		s.use(t, 0)
		s.cfs.failClose = syscall.EIO
		_, err := s.group.Open(s.names[1])
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("Open returns %v, want the error of the close", err)
		}
		s.checkCount(t, 1)
	})
	t.Run("in Release", func(t *testing.T) {
		s := newTestStore(t, 2, 1)
		h0, err := s.openRead(0)
		if err != nil {
			t.Fatal(err)
		}
		h1, err := s.openRead(1)
		if err != nil {
			t.Fatal(err)
		}
		s.cfs.failClose = syscall.EIO
		if err := h0.Release(); !errors.Is(err, syscall.EIO) {
			t.Fatalf("Release returns %v, want the error of the close", err)
		}
		s.checkCount(t, 1)
		s.cfs.failClose = nil
		if err := h1.Release(); err != nil {
			t.Fatal(err)
		}
		s.checkCount(t, 1)
		if len(s.reported) != 0 {
			t.Fatalf("the Pool reports %v to the Group whose call got the error", s.reported)
		}
	})
}

func TestEvictClosesTheFile(t *testing.T) {
	s := newTestStore(t, 2, 4)
	s.use(t, 0)
	h1, err := s.openRead(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.group.Evict(s.names[0]); err != nil {
		t.Fatal(err)
	}
	if err := s.group.Evict(s.names[1]); err != nil {
		t.Fatal(err)
	}
	s.checkCount(t, 1)
	got := make([]byte, len(fileBytes(1)))
	if _, err := h1.File().ReadAt(got, 0); err != nil || !bytes.Equal(got, fileBytes(1)) {
		t.Fatalf("an evicted file in use reads %q, %v", got, err)
	}
	if err := h1.Release(); err != nil {
		t.Fatal(err)
	}
	s.checkCount(t, 0)
	s.use(t, 1)
	if len(s.cfs.opens) != 3 {
		t.Fatalf("%d opens, want 3: an evicted file is opened again", len(s.cfs.opens))
	}
	if err := s.group.Evict(s.names[0]); err != nil {
		t.Fatal(err)
	}
}

func TestEvictReturnsTheErrorOfTheClose(t *testing.T) {
	s := newTestStore(t, 1, 4)
	s.use(t, 0)
	s.cfs.failClose = syscall.EIO
	if err := s.group.Evict(s.names[0]); !errors.Is(err, syscall.EIO) {
		t.Fatalf("Evict returns %v, want the error of the close", err)
	}
	s.checkCount(t, 0)
}

func TestCloseClosesEveryFile(t *testing.T) {
	s := newTestStore(t, 3, 4)
	s.use(t, 0)
	s.use(t, 1)
	h2, err := s.openRead(2)
	if err != nil {
		t.Fatal(err)
	}
	s.cfs.failClose = syscall.EIO
	if err := s.group.Close(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("Close returns %v, want the error of a close", err)
	}
	s.checkCount(t, 1)
	s.cfs.failClose = nil
	if err := h2.Release(); err != nil {
		t.Fatal(err)
	}
	s.checkCount(t, 0)
	if _, err := s.group.Open(s.names[0]); !errors.Is(err, ErrClosed) {
		t.Fatalf("Open after Close returns %v, want ErrClosed", err)
	}
	if err := s.group.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestASecondReleaseOfAFilePanics(t *testing.T) {
	s := newTestStore(t, 1, 4)
	h, err := s.openRead(0)
	if err != nil {
		t.Fatal(err)
	}
	other := h
	if err := h.Release(); err != nil {
		t.Fatal(err)
	}
	if err := h.Release(); err != nil { // the zero Handle
		t.Fatal(err)
	}
	defer func() {
		if v := recover(); v == nil || !strings.Contains(fmt.Sprint(v), "Release") {
			t.Fatalf("a Release of a copy of a released Handle: %v, want a panic", v)
		}
	}()
	_ = other.Release()
}

func TestFileReadersOnManyGoroutines(t *testing.T) {
	const files, limit = 12, 4
	s := newTestStore(t, files, limit)
	err := testworkers.EachOn(8, 8, func(w int) error {
		r := rand.New(rand.NewPCG(uint64(w), 5))
		var held []Handle[vfs.File]
		for range 500 {
			h, err := s.openRead(r.IntN(files))
			if err != nil {
				return err
			}
			held = append(held, h)
			if len(held) > 1 {
				if err := held[0].Release(); err != nil {
					return err
				}
				held = held[1:]
			}
		}
		for i := range held {
			if err := held[i].Release(); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	s.checkCount(t, limit)
	if err := s.group.Close(); err != nil {
		t.Fatal(err)
	}
	s.checkCount(t, 0)
}

func TestPoolBoundsOpenFilesAcrossGroups(t *testing.T) {
	const limit = 3
	pool := New(limit)
	s1 := newStore(t, pool, 3)
	s2 := newStore(t, pool, 3)
	s1.use(t, 0)
	s1.use(t, 1)
	s2.use(t, 0)
	if pool.Count() != 3 || s1.group.Count() != 2 || s2.group.Count() != 1 {
		t.Fatalf("counts = pool:%d s1:%d s2:%d, want 3, 2, 1", pool.Count(), s1.group.Count(), s2.group.Count())
	}

	// An open of s2 closes the least recently used file, of s1.
	s2.use(t, 1)
	if pool.Count() != limit || s1.group.Count() != 1 || s2.group.Count() != 2 {
		t.Fatalf("after the close counts = pool:%d s1:%d s2:%d, want 3, 1, 2", pool.Count(), s1.group.Count(), s2.group.Count())
	}
	if !slices.Equal(s1.cfs.closed, []string{s1.names[0]}) {
		t.Fatalf("s1 closed %v, want [%s]", s1.cfs.closed, s1.names[0])
	}

	// The failed close of a file of s1 for s2 reaches the report of s1, and
	// not the call of s2.
	s1.cfs.failClose = syscall.EIO
	s2.use(t, 2)
	if len(s1.reported) != 1 || !errors.Is(s1.reported[0], syscall.EIO) {
		t.Fatalf("s1 got the reports %v, want the error of the close", s1.reported)
	}
	if len(s2.reported) != 0 {
		t.Fatalf("s2 got the reports %v of a file of s1", s2.reported)
	}

	// The Close of s1 closes no file of s2.
	s1.cfs.failClose = nil
	if err := s1.group.Close(); err != nil {
		t.Fatal(err)
	}
	if s1.group.Count() != 0 || pool.Count() != 3 || s2.group.Count() != 3 {
		t.Fatalf("after the Close of s1 counts = pool:%d s1:%d s2:%d, want 3, 0, 3", pool.Count(), s1.group.Count(), s2.group.Count())
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	if pool.Count() != 0 || s2.group.Count() != 0 || s2.cfs.openNow() != 0 {
		t.Fatalf("after the Close of the Pool counts = pool:%d s2:%d, want 0, 0", pool.Count(), s2.group.Count())
	}
	if _, err := s2.group.Open(s2.names[0]); !errors.Is(err, ErrClosed) {
		t.Fatalf("Open after the Close of the Pool returns %v, want ErrClosed", err)
	}
}
