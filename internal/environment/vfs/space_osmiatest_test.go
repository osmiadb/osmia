//go:build osmiatest

package vfs_test

import (
	"errors"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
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
