package reclaim

import (
	"errors"
	"io/fs"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/segindex"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func makeDirAndFile(t *testing.T, fsys vfs.FS, dir, path string, data []byte) {
	t.Helper()
	if err := fsys.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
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

func TestInstallSegmentDropsEmptyHeadAndSyncsDir(t *testing.T) {
	mem := vfs.NewMem()
	makeDirAndFile(t, mem, "/wal", "/wal/1", nil)
	dirSyncs := 0
	hfs := &vfstest.HookFS{
		Base: mem,
		OnOpenDir: func(base vfs.FS, name string) (vfs.Dir, error) {
			d, err := base.OpenDir(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookDir{
				Base: d,
				OnSync: func(base vfs.Dir) error {
					dirSyncs++
					return base.Sync()
				},
			}, nil
		},
	}

	meta1 := logstate.SegmentMeta{Path: "/wal/1", Seq: 1, Start: 32, End: 32}
	st := logstate.New(logstate.Config{
		NextSeq:      2,
		NextShardNum: 1,
		Gate:         gate.New(gate.Config{}),
		Segments:     []logstate.SegmentInit{{Meta: meta1, Shards: map[logstate.ShardNum]logstate.ShardSpan{}}},
	})
	idx := segindex.New(hfs, st, []logstate.SegmentMeta{meta1})
	rem := New(hfs, "/wal", idx)

	meta2 := logstate.SegmentMeta{Path: "/wal/2", Seq: 2, Start: 32, End: 32}
	if err := rem.InstallSegment(meta2, nil); err != nil {
		t.Fatalf("InstallSegment: %v", err)
	}
	if _, err := mem.Stat("/wal/1"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("/wal/1 still exists after InstallSegment: %v", err)
	}
	if dirSyncs != 1 {
		t.Fatalf("dirSyncs = %d, want 1", dirSyncs)
	}
}

func TestReclaimEligibleStopsBeforeRemoveOnReaderCloseError(t *testing.T) {
	errClose := errors.New("reader close failed")
	mem := vfs.NewMem()
	makeDirAndFile(t, mem, "/wal", "/wal/1", []byte("x"))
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
					return errors.Join(base.Close(), errClose)
				},
			}, nil
		},
	}

	meta1 := logstate.SegmentMeta{Path: "/wal/1", Seq: 1, Start: 0, End: 1}
	meta2 := logstate.SegmentMeta{Path: "/wal/2", Seq: 2, Start: 0, End: 1}
	st := logstate.New(logstate.Config{
		NextSeq:      3,
		NextShardNum: 1,
		Gate:         gate.New(gate.Config{}),
		Segments: []logstate.SegmentInit{
			{Meta: meta1, Shards: map[logstate.ShardNum]logstate.ShardSpan{}},
			{Meta: meta2, Shards: map[logstate.ShardNum]logstate.ShardSpan{}},
		},
	})
	idx := segindex.New(hfs, st, []logstate.SegmentMeta{meta1, meta2})
	var buf [1]byte
	if _, err := idx.ReadAt(meta1, buf[:], 0); err != nil {
		t.Fatal(err)
	}
	rem := New(hfs, "/wal", idx)
	if err := rem.ReclaimEligible("s0", 1); !errors.Is(err, diskerr.ErrDataCorrupted) || !errors.Is(err, errClose) {
		t.Fatalf("ReclaimEligible = %v, want corrupted wrapping errClose", err)
	}
	if _, err := mem.Stat("/wal/1"); err != nil {
		t.Fatalf("/wal/1 was removed despite reader close error: %v", err)
	}
}
