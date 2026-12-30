package segindex

import (
	"errors"
	"io/fs"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func createFile(t *testing.T, fsys vfs.FS, path string, data []byte) {
	t.Helper()
	f, err := fsys.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReadAtHoldsReadLockAndSharesIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		createFile(t, mem, "/s1", []byte("one"))

		entered := make(chan struct{}, 2)
		release := make(chan struct{})
		var unlockErr atomic.Pointer[error]
		hfs := &vfstest.HookFS{
			Base: mem,
			OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Open(name)
				if err != nil {
					return nil, err
				}
				return &vfstest.HookFile{
					Base: f,
					OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
						entered <- struct{}{}
						<-release
						return base.ReadAt(p, off)
					},
				}, nil
			},
		}

		meta1 := logstate.SegmentMeta{Path: "/s1", Seq: 1, Start: 0, End: 3}
		st := logstate.New(logstate.Config{
			NextSeq:      2,
			NextShardNum: 1,
			Gate:         gate.New(gate.Config{}),
			Segments: []logstate.SegmentInit{
				{Meta: meta1, Shards: map[logstate.ShardNum]logstate.ShardSpan{}},
			},
		})
		idx := New(hfs, st, []logstate.SegmentMeta{meta1})

		// First check single-threadedly that TryLock fails while ReadAt runs.
		done := make(chan error, 2)
		go func() {
			var buf [3]byte
			_, err := idx.ReadAt(meta1, buf[:], 0)
			if err == nil && string(buf[:]) != "one" {
				err = errors.New("unexpected read content")
			}
			done <- err
		}()
		<-entered
		if idx.readMu.TryLock() {
			idx.readMu.Unlock()
			err := errors.New("readMu was not held for reading during ReadAt")
			unlockErr.Store(&err)
		}

		// A second concurrent ReadAt must enter OnReadAt before the first is
		// released, confirming shared RLock semantics rather than exclusive Lock.
		go func() {
			var buf [3]byte
			_, err := idx.ReadAt(meta1, buf[:], 0)
			done <- err
		}()
		<-entered
		close(release)

		for range 2 {
			if err := <-done; err != nil {
				t.Fatalf("ReadAt failed: %v", err)
			}
		}
		if p := unlockErr.Load(); p != nil {
			t.Fatal(*p)
		}
	})
}

func TestReadAtBlocksRemovalUntilReadCompletesAndThenReportsNotExist(t *testing.T) {
	mem := vfs.NewMem()
	createFile(t, mem, "/s1", []byte("one"))
	createFile(t, mem, "/s2", []byte("two"))

	for range 64 {
		var readerActive atomic.Bool
		var closedWhileReading atomic.Bool
		readEntered := make(chan struct{})
		takeStarted := make(chan struct{})
		hfs := &vfstest.HookFS{
			Base: mem,
			OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Open(name)
				if err != nil {
					return nil, err
				}
				return &vfstest.HookFile{
					Base: f,
					OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
						if name == "/s1" {
							readerActive.Store(true)
							defer readerActive.Store(false)
							close(readEntered)
							<-takeStarted
							for range 16 {
								runtime.Gosched()
							}
						}
						return base.ReadAt(p, off)
					},
					OnClose: func(base vfs.File) error {
						if name == "/s1" && readerActive.Load() {
							closedWhileReading.Store(true)
						}
						return base.Close()
					},
				}, nil
			},
		}

		meta1 := logstate.SegmentMeta{Path: "/s1", Seq: 1, Start: 0, End: 3}
		meta2 := logstate.SegmentMeta{Path: "/s2", Seq: 2, Start: 0, End: 3}
		st := logstate.New(logstate.Config{
			NextSeq:      3,
			NextShardNum: 1,
			Gate:         gate.New(gate.Config{}),
			Segments: []logstate.SegmentInit{
				{Meta: meta1, Shards: map[logstate.ShardNum]logstate.ShardSpan{}},
				{Meta: meta2, Shards: map[logstate.ShardNum]logstate.ShardSpan{}},
			},
		})
		idx := New(hfs, st, []logstate.SegmentMeta{meta1, meta2})

		var reclaimed atomic.Bool
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				var buf [3]byte
				if _, err := idx.ReadAt(meta1, buf[:], 0); err != nil {
					return err
				}
				if string(buf[:]) != "one" {
					return errors.New("unexpected read content")
				}
				return nil
			}
			<-readEntered
			close(takeStarted)
			seg, err := idx.TakeReclaimable()
			if err != nil {
				return err
			}
			reclaimed.Store(seg.IsSome())
			return nil
		})
		if err := w.Wait(); err != nil {
			t.Fatalf("concurrent read/remove failed: %v", err)
		}
		if closedWhileReading.Load() {
			t.Fatal("segment file was closed while ReadAt held readMu")
		}
		if !reclaimed.Load() {
			t.Fatal("TakeReclaimable did not reclaim /s1")
		}
		var buf [3]byte
		if _, err := idx.ReadAt(meta1, buf[:], 0); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("ReadAt after removal = %v, want ErrNotExist", err)
		}
	}
}

func TestFindShardSegmentRespectsReadLockAndClose(t *testing.T) {
	meta1 := logstate.SegmentMeta{Path: "/s1", Seq: 1, Start: 0, End: 3}
	st := logstate.New(logstate.Config{
		NextSeq:      2,
		NextShardNum: 1,
		Gate:         gate.New(gate.Config{}),
	})
	sh, _, _, err := st.OpenShard("s0", func() {})
	if err != nil {
		t.Fatal(err)
	}
	_ = st.InstallSegment(meta1, nil)
	if err := st.RecordCommitted(3, []logstate.GroupEntry{{ShardNum: sh.Num(), LSN: 1}}, 0, clock.Mono{}); err != nil {
		t.Fatal(err)
	}
	idx := New(vfs.NewMem(), st, []logstate.SegmentMeta{meta1})

	// Holding readMu exclusively must block FindShardSegment until unlocked.
	for range 64 {
		started := make(chan struct{})
		var finished atomic.Bool
		idx.readMu.Lock()
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				close(started)
				segOpt, cp, err := idx.FindShardSegment(sh, 1)
				finished.Store(true)
				if err != nil {
					return err
				}
				seg, ok := segOpt.Get()
				if !ok || seg.Seq != meta1.Seq || cp != 0 {
					return errors.New("unexpected FindShardSegment result")
				}
				return nil
			}
			<-started
			for range 16 {
				runtime.Gosched()
			}
			early := finished.Load()
			idx.readMu.Unlock()
			if early {
				return errors.New("FindShardSegment returned while readMu.Lock was held")
			}
			return nil
		})
		if err := w.Wait(); err != nil {
			t.Fatalf("FindShardSegment read lock check failed: %v", err)
		}
	}

	// After CloseAll, FindShardSegment returns journal.ErrClosed.
	if err := idx.CloseAll(); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	if _, _, err := idx.FindShardSegment(sh, 1); !errors.Is(err, journal.ErrClosed) {
		t.Fatalf("FindShardSegment after CloseAll = %v, want ErrClosed", err)
	}
}

func TestReadAtAndTakeReclaimableConcurrentRace(t *testing.T) {
	mem := vfs.NewMem()
	createFile(t, mem, "/s1", []byte("one"))
	createFile(t, mem, "/s2", []byte("two"))

	meta1 := logstate.SegmentMeta{Path: "/s1", Seq: 1, Start: 0, End: 3}
	meta2 := logstate.SegmentMeta{Path: "/s2", Seq: 2, Start: 0, End: 3}
	st := logstate.New(logstate.Config{
		NextSeq:      3,
		NextShardNum: 1,
		Gate:         gate.New(gate.Config{}),
		Segments: []logstate.SegmentInit{
			{Meta: meta1, Shards: map[logstate.ShardNum]logstate.ShardSpan{}},
			{Meta: meta2, Shards: map[logstate.ShardNum]logstate.ShardSpan{}},
		},
	})
	idx := New(mem, st, []logstate.SegmentMeta{meta1, meta2})

	w := testworkers.Start(2, func(i int) error {
		if i == 0 {
			var buf [3]byte
			_, err := idx.ReadAt(meta1, buf[:], 0)
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			return nil
		}
		_, err := idx.TakeReclaimable()
		return err
	})
	if err := w.Wait(); err != nil {
		t.Fatalf("concurrent ReadAt/TakeReclaimable failed: %v", err)
	}
}

func TestCloseAllJoinsErrorsAndRejectsSubsequentReads(t *testing.T) {
	errClose1 := errors.New("close 1")
	errClose2 := errors.New("close 2")
	var mu sync.Mutex
	errByPath := map[string]error{"/s1": errClose1, "/s2": errClose2}

	mem := vfs.NewMem()
	createFile(t, mem, "/s1", []byte("one"))
	createFile(t, mem, "/s2", []byte("two"))

	hfs := &vfstest.HookFS{
		Base: mem,
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Open(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookFile{
				Base: f,
				OnClose: func(base vfs.File) error {
					cerr := base.Close()
					mu.Lock()
					e := errByPath[name]
					mu.Unlock()
					return errors.Join(cerr, e)
				},
			}, nil
		},
	}

	meta1 := logstate.SegmentMeta{Path: "/s1", Seq: 1, Start: 0, End: 3}
	meta2 := logstate.SegmentMeta{Path: "/s2", Seq: 2, Start: 0, End: 3}
	st := logstate.New(logstate.Config{
		NextSeq:      3,
		NextShardNum: 1,
		Gate:         gate.New(gate.Config{}),
		Segments: []logstate.SegmentInit{
			{Meta: meta1, Shards: map[logstate.ShardNum]logstate.ShardSpan{}},
			{Meta: meta2, Shards: map[logstate.ShardNum]logstate.ShardSpan{}},
		},
	})
	idx := New(hfs, st, []logstate.SegmentMeta{meta1, meta2})

	for _, meta := range []logstate.SegmentMeta{meta1, meta2} {
		var buf [3]byte
		if _, err := idx.ReadAt(meta, buf[:], 0); err != nil {
			t.Fatalf("ReadAt(%s): %v", meta.Path, err)
		}
	}
	err := idx.CloseAll()
	if !errors.Is(err, journal.ErrDataCorrupted) || !errors.Is(err, errClose1) || !errors.Is(err, errClose2) {
		t.Fatalf("CloseAll = %v, want corrupted wrapping both close errors", err)
	}
	var buf [3]byte
	if _, err := idx.ReadAt(meta1, buf[:], 0); !errors.Is(err, journal.ErrClosed) {
		t.Fatalf("ReadAt after CloseAll = %v, want ErrClosed", err)
	}
}
