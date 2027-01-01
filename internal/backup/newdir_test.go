package backup

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/internal/newdir"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// savedRecord reads the backup record that a data directory holds.
type savedRecord struct {
	fs  vfs.FS
	dir string
}

func (r savedRecord) Path() string { return filepath.Join(r.dir, RecordFile) }

func (r savedRecord) Load() (opt.Val[[]byte], error) {
	data, err := vfs.ReadFile(r.fs, r.Path())
	if err != nil {
		return opt.None[[]byte](), err
	}
	return opt.Some(data), nil
}

func (r savedRecord) Save([]byte) error { return errors.New("the test record is read-only") }

func (r savedRecord) Remove() error { return errors.New("the test record is read-only") }

func TestRestoreAndCloneOnMountPointAndIncompleteSource(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := startLife(t, store, h)
	h.put(t, tenant, "k1", "v1")
	s.pass(t)

	mountFS := func(base vfs.FS, target string) vfs.FS {
		clean := filepath.Clean(target)
		return &vfstest.HookFS{
			Base: base,
			OnRename: func(b vfs.FS, oldname, newname string) error {
				if filepath.Clean(oldname) == clean || filepath.Clean(newname) == clean {
					return syscall.EBUSY
				}
				return b.Rename(oldname, newname)
			},
			OnRemove: func(b vfs.FS, name string) error {
				if filepath.Clean(name) == clean {
					return syscall.EBUSY
				}
				return b.Remove(name)
			},
		}
	}

	t.Run("restore_into_mount_with_lost_found", func(t *testing.T) {
		mem := vfs.NewMem()
		dst := "/mnt/restored"
		if err := vfs.MkdirAll(mem, filepath.Join(dst, "lost+found")); err != nil {
			t.Fatal(err)
		}
		res, err := Restore(t.Context(), RestoreOptions{FS: mountFS(mem, dst), Store: store, DataDir: dst})
		if err != nil {
			t.Fatalf("Restore into mount point: %v", err)
		}
		rec, err := NewRecordStore(savedRecord{fs: mem, dir: dst}).Get()
		if err != nil {
			t.Fatalf("read restored backup record: %v", err)
		}
		src, ok := rec.Source.Get()
		if !ok || src.DatabaseID != res.SourceDatabaseID || src.Cut.ToTime != res.CutTime {
			t.Fatalf("restored BackupSource = %+v (present %v), want database %s cut at %d",
				src, ok, res.SourceDatabaseID, res.CutTime)
		}
		if err := CheckDataDirReady(mem, dst); err != nil {
			t.Fatalf("CheckDataDirReady: %v", err)
		}
		if info, err := mem.Stat(filepath.Join(dst, "lost+found")); err != nil || !info.IsDir() {
			t.Fatalf("lost+found missing: info=%v err=%v", info, err)
		}
		if _, err := mem.Stat(filepath.Join(dst, shardsDirName, "meta")); err != nil {
			t.Fatalf("restored meta shard missing: %v", err)
		}
	})

	t.Run("clone_local_refuses_incomplete_source", func(t *testing.T) {
		mem := vfs.NewMem()
		src := "/src"
		dst := "/dst"
		if err := vfs.MkdirAll(mem, filepath.Join(src, shardsDirName)); err != nil {
			t.Fatal(err)
		}
		mf, err := mem.Create(filepath.Join(src, newdir.MarkFileName))
		if err != nil {
			t.Fatal(err)
		}
		if err := mf.Close(); err != nil {
			t.Fatal(err)
		}
		_, err = CloneLocal(t.Context(), CloneLocalOptions{FS: mem, FromDir: src, DataDir: dst})
		if err == nil || !strings.Contains(err.Error(), "did not finish") || !strings.Contains(err.Error(), "run it again") {
			t.Fatalf("CloneLocal on incomplete source = %v, want unfinished restore message", err)
		}
		if _, serr := mem.Stat(dst); !errors.Is(serr, fs.ErrNotExist) {
			t.Fatalf("refused CloneLocal created %s", dst)
		}
	})

	t.Run("clone_local_into_mount_with_lost_found", func(t *testing.T) {
		mem := vfs.NewMem()
		src := "/src"
		dst := "/mnt/cloned"
		if _, err := Restore(t.Context(), RestoreOptions{FS: mem, Store: store, DataDir: src}); err != nil {
			t.Fatalf("seed src via Restore: %v", err)
		}
		if err := vfs.MkdirAll(mem, filepath.Join(dst, "lost+found")); err != nil {
			t.Fatal(err)
		}
		if _, err := CloneLocal(t.Context(), CloneLocalOptions{FS: mountFS(mem, dst), FromDir: src, DataDir: dst}); err != nil {
			t.Fatalf("CloneLocal into mount point: %v", err)
		}
		if info, err := mem.Stat(filepath.Join(dst, "lost+found")); err != nil || !info.IsDir() {
			t.Fatalf("lost+found missing: info=%v err=%v", info, err)
		}
	})

	t.Run("clone_remote_into_mount_with_lost_found", func(t *testing.T) {
		clk := h.clk
		frames, _ := captureValidCloneStream(t, clk)
		dstFS := vfs.NewMem()
		dst := "/mnt/remote-cloned"
		if err := vfs.MkdirAll(dstFS, filepath.Join(dst, "lost+found")); err != nil {
			t.Fatal(err)
		}
		_, err := CloneRemote(t.Context(), CloneRemoteOptions{
			FS:      mountFS(dstFS, dst),
			DataDir: dst,
			Clock:   clk,
			Stream: func(_ context.Context, onResp func(*osmiav1.CloneResponse) error) error {
				for _, fr := range frames {
					if err := onResp(fr); err != nil {
						return err
					}
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("CloneRemote into mount point: %v", err)
		}
		if info, err := dstFS.Stat(filepath.Join(dst, "lost+found")); err != nil || !info.IsDir() {
			t.Fatalf("lost+found missing: info=%v err=%v", info, err)
		}
	})
}
