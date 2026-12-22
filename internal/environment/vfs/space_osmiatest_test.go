//go:build osmiatest

package vfs_test

import (
	"errors"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func TestSpaceFSAvailAndClear(t *testing.T) {
	mem := vfs.NewMem()
	sp := vfs.NewSpaceFS(mem)
	sp.SetRoot("data")
	must(t, sp.Mkdir("data"))

	sp.SetAvail(4096)
	ds, err := sp.Statfs("data")
	must(t, err)
	if ds.Avail != 4096 {
		t.Fatalf("Avail = %d, want 4096", ds.Avail)
	}
	sp.Clear()
	ds2, err := sp.Statfs("data")
	must(t, err)
	baseDS, err := mem.Statfs("data")
	must(t, err)
	if ds2 != baseDS {
		t.Fatalf("after Clear, Statfs = %+v, want %+v", ds2, baseDS)
	}
}

func TestSpaceFSCapLazyWalkDeltasHardLinksAndFreeOnLastClose(t *testing.T) {
	dir := t.TempDir()
	sp := vfs.NewSpaceFS(vfs.OS{})
	sp.SetRoot(dir)

	// Pre-existing file + hard link discovered by lazy one-time walk.
	aPath := filepath.Join(dir, "a")
	aLink := filepath.Join(dir, "a_link")
	writeFile(t, sp, aPath, "1234567890", true) // 10 bytes
	must(t, sp.Link(aPath, aLink))

	sp.SetCap(25, true)
	ds, err := sp.Statfs(dir)
	must(t, err)
	if ds.Total != 25 || ds.Used != 10 || ds.Avail != 15 {
		t.Fatalf("after SetCap(25), Statfs = %+v, want Total=25 Used=10 Avail=15", ds)
	}

	// Open handle, unlink both names: bytes remain charged until last Close.
	f1, err := sp.Open(aPath)
	must(t, err)
	f2, err := sp.Open(aLink)
	must(t, err)
	must(t, sp.Remove(aPath))
	ds, err = sp.Statfs(dir)
	must(t, err)
	if ds.Used != 10 || ds.Avail != 15 {
		t.Fatalf("after removing first hard link, Statfs = %+v, want Used=10 Avail=15", ds)
	}
	must(t, sp.Remove(aLink))
	ds, err = sp.Statfs(dir)
	must(t, err)
	if ds.Used != 10 || ds.Avail != 15 {
		t.Fatalf("after removing last link with open handles, Statfs = %+v, want Used=10 Avail=15", ds)
	}
	must(t, f1.Close())
	ds, err = sp.Statfs(dir)
	must(t, err)
	if ds.Used != 10 || ds.Avail != 15 {
		t.Fatalf("after closing first handle, Statfs = %+v, want Used=10 Avail=15", ds)
	}
	must(t, f2.Close())
	ds, err = sp.Statfs(dir)
	must(t, err)
	if ds.Used != 0 || ds.Avail != 25 {
		t.Fatalf("after closing last handle, Statfs = %+v, want Used=0 Avail=25", ds)
	}

	// Enforce ENOSPC on growing Write, WriteAt, and Truncate; allow overwrite within size.
	bPath := filepath.Join(dir, "b")
	b, err := sp.Create(bPath)
	must(t, err)
	n, err := b.Write(make([]byte, 20))
	must(t, err)
	if n != 20 {
		t.Fatalf("wrote %d bytes, want 20", n)
	}
	if _, err := b.Write(make([]byte, 6)); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("growing Write err = %v, want ENOSPC", err)
	}
	if _, err := b.WriteAt(make([]byte, 10), 20); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("growing WriteAt err = %v, want ENOSPC", err)
	}
	if err := b.Truncate(26); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("growing Truncate err = %v, want ENOSPC", err)
	}
	// Overwriting inside existing size succeeds.
	if _, err := b.WriteAt([]byte("ok"), 0); err != nil {
		t.Fatalf("in-bounds WriteAt err = %v, want nil", err)
	}
	// Shrinking frees space immediately.
	must(t, b.Truncate(5))
	ds, err = sp.Statfs(dir)
	must(t, err)
	if ds.Used != 5 || ds.Avail != 20 {
		t.Fatalf("after Truncate(5), Statfs = %+v, want Used=5 Avail=20", ds)
	}
	must(t, b.Close())
	// Rename across directories updates tracked paths.
	sub := filepath.Join(dir, "sub")
	sub2 := filepath.Join(dir, "sub2")
	must(t, sp.Mkdir(sub))
	must(t, sp.Rename(bPath, filepath.Join(sub, "b")))
	must(t, sp.Rename(sub, sub2))
	must(t, sp.Remove(filepath.Join(sub2, "b")))
	ds, err = sp.Statfs(dir)
	must(t, err)
	if ds.Used != 0 || ds.Avail != 25 {
		t.Fatalf("after directory rename and remove, Statfs = %+v, want Used=0 Avail=25", ds)
	}
}

func TestSpaceFSDoesNotReturnENOSPCWhenDisabledAndTracksPreOpenedUnlinked(t *testing.T) {
	mem := vfs.NewMem()
	sp := vfs.NewSpaceFS(mem)
	sp.SetRoot("data")
	must(t, sp.Mkdir("data"))

	f, err := sp.Create("data/open_before_cap")
	must(t, err)
	_, err = f.Write(make([]byte, 16))
	must(t, err)
	must(t, sp.Remove("data/open_before_cap"))

	sp.SetCap(10, false)
	ds, err := sp.Statfs("data")
	must(t, err)
	if ds.Used != 16 || ds.Avail != 0 {
		t.Fatalf("over-cap Statfs = %+v, want Used=16 Avail=0", ds)
	}
	// enospc=false allows further writes past capBytes.
	if _, err := f.Write(make([]byte, 4)); err != nil {
		t.Fatalf("Write with enospc=false failed: %v", err)
	}
	ds, err = sp.Statfs("data")
	must(t, err)
	if ds.Used != 20 || ds.Avail != 0 {
		t.Fatalf("after write over cap, Statfs = %+v, want Used=20 Avail=0", ds)
	}
	must(t, f.Close())
	ds, err = sp.Statfs("data")
	must(t, err)
	if ds.Used != 0 || ds.Avail != 10 {
		t.Fatalf("after close of pre-opened unlinked file, Statfs = %+v, want Used=0 Avail=10", ds)
	}
}

func TestSpaceFSZeroAndFailedWrites(t *testing.T) {
	dir := t.TempDir()
	var zeroWrites atomic.Int32
	base := &vfstest.HookFS{
		Base: vfs.OS{},
		OnCreate: func(b vfs.FS, name string) (vfs.File, error) {
			f, err := b.Create(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookFile{
				Base: f,
				OnWrite: func(bf vfs.File, p []byte) (int, error) {
					if len(p) == 0 {
						zeroWrites.Add(1)
					}
					return bf.Write(p)
				},
			}, nil
		},
	}
	sp := vfs.NewSpaceFS(base)
	sp.SetRoot(dir)
	sp.SetCap(100, true)

	path := filepath.Join(dir, "f")
	wf, err := sp.Create(path)
	must(t, err)
	_, err = wf.Write(make([]byte, 20))
	must(t, err)
	must(t, wf.Truncate(0))
	must(t, wf.Close())

	// Failed WriteAt on read-only file with off > 0 must not inflate Used.
	rf, err := sp.Open(path)
	must(t, err)
	if n, err := rf.WriteAt(make([]byte, 10), 50); err == nil || n != 0 {
		t.Fatalf("read-only WriteAt = (%d, %v), want (0, error)", n, err)
	}
	must(t, rf.Close())
	ds, err := sp.Statfs(dir)
	must(t, err)
	if ds.Used != 0 {
		t.Fatalf("Used after failed read-only WriteAt = %d, want 0", ds.Used)
	}

	// Write(nil) after Truncate(0) with f.pos > cap and WriteAt(nil, off > cap)
	// must not return ENOSPC or inflate Used, and zero-length Write must still forward.
	sp.SetCap(10, true)
	wf2, err := sp.Create(filepath.Join(dir, "f2"))
	must(t, err)
	_, err = wf2.Write(make([]byte, 10))
	must(t, err)
	must(t, wf2.Truncate(0))
	sp.SetCap(5, true)
	if n, err := wf2.Write(nil); err != nil || n != 0 {
		t.Fatalf("Write(nil) after Truncate(0) = (%d, %v), want (0, nil)", n, err)
	}
	if zeroWrites.Load() != 1 {
		t.Fatalf("zero-length Write forwarded %d times, want 1", zeroWrites.Load())
	}
	if n, err := wf2.WriteAt(nil, 100); err != nil || n != 0 {
		t.Fatalf("WriteAt(nil, 100) = (%d, %v), want (0, nil)", n, err)
	}
	must(t, wf2.Close())
	ds, err = sp.Statfs(dir)
	must(t, err)
	if ds.Used != 0 {
		t.Fatalf("Used after zero-length writes = %d, want 0", ds.Used)
	}
}

func TestSpaceFSPreWalkHardLinkAndSamePathRename(t *testing.T) {
	dir := t.TempDir()
	sp := vfs.NewSpaceFS(vfs.OS{})
	sp.SetRoot(dir)

	aPath := filepath.Join(dir, "a")
	bPath := filepath.Join(dir, "b")
	f, err := sp.Create(aPath)
	must(t, err)
	_, err = f.Write(make([]byte, 100))
	must(t, err)
	must(t, sp.Link(aPath, bPath))
	must(t, sp.Remove(aPath))

	cPath := filepath.Join(dir, "c")
	fc, err := sp.Create(cPath)
	must(t, err)
	_, err = fc.Write(make([]byte, 100))
	must(t, err)
	must(t, sp.Rename(cPath, cPath))

	sp.SetCap(500, true)
	ds, err := sp.Statfs(dir)
	must(t, err)
	if ds.Used != 200 {
		t.Fatalf("Used after pre-walk hardlink remove and Rename(c,c) = %d, want 200", ds.Used)
	}

	// Open handle on removed hard link stays bound to the surviving link's inode.
	_, err = f.Write(make([]byte, 50))
	must(t, err)
	ds, err = sp.Statfs(dir)
	must(t, err)
	if ds.Used != 250 {
		t.Fatalf("Used after write through surviving hardlink handle = %d, want 250", ds.Used)
	}
	must(t, f.Close())
	must(t, fc.Close())
	ds, err = sp.Statfs(dir)
	must(t, err)
	if ds.Used != 250 {
		t.Fatalf("Used after closing handles with surviving links = %d, want 250", ds.Used)
	}
	must(t, sp.Remove(bPath))
	must(t, sp.Remove(cPath))
	ds, err = sp.Statfs(dir)
	must(t, err)
	if ds.Used != 0 {
		t.Fatalf("Used after removing surviving links = %d, want 0", ds.Used)
	}

	// Same-path rename on an FS without inode IDs must also avoid double-counting.
	mem := vfs.NewMem()
	must(t, mem.Mkdir("data"))
	msp := vfs.NewSpaceFS(mem)
	msp.SetRoot("data")
	mf, err := msp.Create("data/c")
	must(t, err)
	_, err = mf.Write(make([]byte, 100))
	must(t, err)
	must(t, msp.Rename("data/c", "data/c"))
	msp.SetCap(500, true)
	mds, err := msp.Statfs("data")
	must(t, err)
	if mds.Used != 100 {
		t.Fatalf("mem Used after pre-walk Rename(c,c) = %d, want 100", mds.Used)
	}
	must(t, mf.Close())
}

func TestSpaceFSConcurrentRaces(t *testing.T) {
	t.Run("rename_path_race", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mem := vfs.NewMem()
			must(t, mem.Mkdir("data"))
			listHit := make(chan struct{})
			renameDone := make(chan struct{})
			base := &vfstest.HookFS{
				Base: mem,
				OnList: func(vfs.FS, string) ([]string, error) {
					close(listHit)
					return nil, errors.New("list failed")
				},
			}
			sp := vfs.NewSpaceFS(base)
			sp.SetRoot("data")
			f, err := sp.Create("data/a")
			must(t, err)
			sp.SetCap(10, true) // Fails silently because OnList errors; s.walked stays false.
			// Reset listHit so the write's prepareWriteLocked triggers rename immediately.
			listHit = make(chan struct{})
			base.OnList = func(vfs.FS, string) ([]string, error) {
				close(listHit)
				return nil, errors.New("list failed")
			}
			err = testworkers.Start(2, func(i int) error {
				if i == 0 {
					_, werr := f.Write([]byte("x"))
					if werr == nil {
						return errors.New("expected write error")
					}
					return nil
				}
				<-listHit
				rerr := sp.Rename("data/a", "data/b")
				close(renameDone)
				return rerr
			}).Wait()
			<-renameDone
			must(t, err)
			must(t, f.Close())
		})
	})

	for _, op := range []string{"write", "write_at", "truncate"} {
		t.Run("mid_walk_lost_bytes_"+op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mem := vfs.NewMem()
				must(t, mem.Mkdir("data"))
				inIO := make(chan struct{})
				allowIO := make(chan struct{})
				base := &vfstest.HookFS{
					Base: mem,
					OnCreate: func(b vfs.FS, name string) (vfs.File, error) {
						f, err := b.Create(name)
						if err != nil {
							return nil, err
						}
						return &vfstest.HookFile{
							Base: f,
							OnWrite: func(bf vfs.File, p []byte) (int, error) {
								close(inIO)
								<-allowIO
								return bf.Write(p)
							},
							OnWriteAt: func(bf vfs.File, p []byte, off int64) (int, error) {
								close(inIO)
								<-allowIO
								return bf.WriteAt(p, off)
							},
							OnTruncate: func(bf vfs.File, sz int64) error {
								close(inIO)
								<-allowIO
								return bf.Truncate(sz)
							},
						}, nil
					},
				}
				sp := vfs.NewSpaceFS(base)
				sp.SetRoot("data")
				f, err := sp.Create("data/a")
				must(t, err)
				err = testworkers.Start(2, func(i int) error {
					if i == 0 {
						switch op {
						case "write":
							_, werr := f.Write(make([]byte, 100))
							return werr
						case "write_at":
							_, werr := f.WriteAt(make([]byte, 100), 0)
							return werr
						default:
							return f.Truncate(100)
						}
					}
					<-inIO
					sp.SetCap(500, true)
					close(allowIO)
					return nil
				}).Wait()
				must(t, err)
				ds, err := sp.Statfs("data")
				must(t, err)
				if ds.Used != 100 {
					t.Fatalf("Used after mid-walk %s = %d, want 100", op, ds.Used)
				}
				must(t, f.Close())
			})
		})
	}

	t.Run("concurrent_close_unlinked_during_walk", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mem := vfs.NewMem()
			must(t, mem.Mkdir("data"))
			baseClosed := make(chan struct{})
			allowReturn := make(chan struct{})
			base := &vfstest.HookFS{
				Base: mem,
				OnCreate: func(b vfs.FS, name string) (vfs.File, error) {
					f, err := b.Create(name)
					if err != nil {
						return nil, err
					}
					return &vfstest.HookFile{
						Base: f,
						OnClose: func(bf vfs.File) error {
							cerr := bf.Close()
							close(baseClosed)
							<-allowReturn
							return cerr
						},
					}, nil
				},
			}
			sp := vfs.NewSpaceFS(base)
			sp.SetRoot("data")
			f, err := sp.Create("data/a")
			must(t, err)
			_, err = f.Write(make([]byte, 10))
			must(t, err)
			must(t, sp.Remove("data/a"))

			var ds vfs.DiskSpace
			err = testworkers.Start(2, func(i int) error {
				if i == 0 {
					return f.Close()
				}
				<-baseClosed
				sp.SetCap(500, true)
				var serr error
				ds, serr = sp.Statfs("data")
				close(allowReturn)
				return serr
			}).Wait()
			must(t, err)
			if ds.Used != 0 {
				t.Fatalf("Used after concurrent close during walk = %d, want 0", ds.Used)
			}
		})
	})

	for _, tc := range []struct {
		name string
		mem  bool
	}{
		{name: "os", mem: false},
		{name: "mem", mem: true},
	} {
		t.Run("mid_walk_link_double_count_"+tc.name, func(t *testing.T) {
			linkDone := make(chan struct{})
			allowLinkReturn := make(chan struct{})
			var inner vfs.FS
			var root string
			if tc.mem {
				m := vfs.NewMem()
				must(t, m.Mkdir("data"))
				inner = m
				root = "data"
			} else {
				inner = vfs.OS{}
				root = t.TempDir()
			}
			base := &vfstest.HookFS{
				Base: inner,
				OnLink: func(b vfs.FS, oldname, newname string) error {
					lerr := b.Link(oldname, newname)
					close(linkDone)
					<-allowLinkReturn
					return lerr
				},
			}
			sp := vfs.NewSpaceFS(base)
			sp.SetRoot(root)
			aPath := filepath.Join(root, "a")
			aLink := filepath.Join(root, "a_link")
			writeFile(t, sp, aPath, "1234567890", true)
			err := testworkers.Start(2, func(i int) error {
				if i == 0 {
					return sp.Link(aPath, aLink)
				}
				<-linkDone
				sp.SetCap(500, true)
				close(allowLinkReturn)
				return nil
			}).Wait()
			must(t, err)
			must(t, sp.Remove(aPath))
			must(t, sp.Remove(aLink))
			ds, err := sp.Statfs(root)
			must(t, err)
			if ds.Used != 0 {
				t.Fatalf("Used after removing both links = %d, want 0", ds.Used)
			}
		})
	}
}
