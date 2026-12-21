package segindex

import (
	"errors"
	"io/fs"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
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

func TestReadSegmentBlocksUntilRemovalAndThenReportsNotExist(t *testing.T) {
	mem := vfs.NewMem()
	createFile(t, mem, "/s1", []byte("one"))
	createFile(t, mem, "/s2", []byte("two"))

	for range 64 {
		var readerActive atomic.Bool
		var closedWhileReading atomic.Bool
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
			Segments: []logstate.SegmentInit{
				{Meta: meta1, Shards: map[logstate.ShardNum]logstate.ShardSpan{}},
				{Meta: meta2, Shards: map[logstate.ShardNum]logstate.ShardSpan{}},
			},
		})
		idx := New(hfs, st, []logstate.SegmentMeta{meta1, meta2})

		entered := make(chan struct{})
		takeStarted := make(chan struct{})
		var reclaimed atomic.Bool

		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				return idx.ReadSegment(meta1, func(f vfs.File) error {
					readerActive.Store(true)
					defer readerActive.Store(false)
					close(entered)
					<-takeStarted
					for range 16 {
						runtime.Gosched()
					}
					var buf [3]byte
					if _, err := f.ReadAt(buf[:], 0); err != nil {
						return err
					}
					if string(buf[:]) != "one" {
						return errors.New("unexpected read content")
					}
					return nil
				})
			}
			<-entered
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
			t.Fatal("segment file was closed while ReadSegment held readMu")
		}
		if !reclaimed.Load() {
			t.Fatal("TakeReclaimable did not reclaim /s1")
		}
		if err := idx.ReadSegment(meta1, func(vfs.File) error { return nil }); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("ReadSegment after removal = %v, want ErrNotExist", err)
		}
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
		Segments: []logstate.SegmentInit{
			{Meta: meta1, Shards: map[logstate.ShardNum]logstate.ShardSpan{}},
			{Meta: meta2, Shards: map[logstate.ShardNum]logstate.ShardSpan{}},
		},
	})
	idx := New(hfs, st, []logstate.SegmentMeta{meta1, meta2})

	for _, meta := range []logstate.SegmentMeta{meta1, meta2} {
		if err := idx.ReadSegment(meta, func(vfs.File) error { return nil }); err != nil {
			t.Fatalf("ReadSegment(%s): %v", meta.Path, err)
		}
	}
	err := idx.CloseAll()
	if !errors.Is(err, journal.ErrDataCorrupted) || !errors.Is(err, errClose1) || !errors.Is(err, errClose2) {
		t.Fatalf("CloseAll = %v, want corrupted wrapping both close errors", err)
	}
	if err := idx.ReadSegment(meta1, func(vfs.File) error { return nil }); !errors.Is(err, journal.ErrClosed) {
		t.Fatalf("ReadSegment after CloseAll = %v, want ErrClosed", err)
	}
}
