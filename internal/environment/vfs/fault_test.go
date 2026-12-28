//go:build osmiatest

package vfs_test

import (
	"errors"
	"io"
	"slices"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// switches is an Injector that fails each class of operations while its
// switch is on, and records the paths that it was asked about.
type switches struct {
	on    map[vfs.Class]bool
	asked []string
}

func (s *switches) inject(class vfs.Class, path string) error {
	s.asked = append(s.asked, string(class)+" "+path)
	if s.on[class] {
		return syscall.EIO
	}
	return nil
}

func TestFaultFailsSyncsWritesAndReadsOnDemand(t *testing.T) {
	mem := vfs.NewMem()
	s := &switches{on: map[vfs.Class]bool{}}
	fsys := vfs.NewFault(mem, s.inject)
	writeFile(t, fsys, "/f", "abc", true)
	f, err := fsys.OpenReadWrite("/f")
	must(t, err)
	defer closeFile(t, f)
	d, err := fsys.OpenDir("/")
	must(t, err)
	defer closeFile(t, d)
	p := make([]byte, 3)

	s.on[vfs.ClassSync] = true
	failsWith(t, "File.Sync", f.Sync(), syscall.EIO)
	failsWith(t, "Dir.Sync", d.Sync(), syscall.EIO)
	_, err = f.ReadAt(p, 0)
	must(t, err)
	s.on[vfs.ClassSync] = false
	must(t, f.Sync())
	must(t, d.Sync())

	s.on[vfs.ClassWrite] = true
	_, err = f.Write([]byte("x"))
	failsWith(t, "File.Write", err, syscall.EIO)
	_, err = f.WriteAt([]byte("x"), 0)
	failsWith(t, "File.WriteAt", err, syscall.EIO)
	failsWith(t, "File.Truncate", f.Truncate(0), syscall.EIO)
	_, err = fsys.Create("/g")
	failsWith(t, "Create", err, syscall.EIO)
	failsWith(t, "Mkdir", fsys.Mkdir("/d"), syscall.EIO)
	failsWith(t, "Rename", fsys.Rename("/f", "/g"), syscall.EIO)
	failsWith(t, "Link", fsys.Link("/f", "/g"), syscall.EIO)
	failsWith(t, "Remove", fsys.Remove("/f"), syscall.EIO)
	_, err = fsys.Lock("/LOCK")
	failsWith(t, "Lock", err, syscall.EIO)
	_, err = fsys.LockExisting("/LOCK")
	failsWith(t, "LockExisting", err, syscall.EIO)
	_, err = fsys.LockCreate("/LOCK")
	failsWith(t, "LockCreate", err, syscall.EIO)
	must(t, f.Sync())
	_, err = f.ReadAt(p, 0)
	must(t, err)
	// The writes that failed did not run.
	wantTree(t, "the disk after the failed writes", mem, map[string]string{"/f": "abc"})
	s.on[vfs.ClassWrite] = false
	_, err = f.WriteAt([]byte("x"), 0)
	must(t, err)

	s.on[vfs.ClassRead] = true
	_, err = f.Read(p)
	failsWith(t, "File.Read", err, syscall.EIO)
	_, err = f.ReadAt(p, 0)
	failsWith(t, "File.ReadAt", err, syscall.EIO)
	must(t, f.Sync())
	_, err = f.WriteAt([]byte("y"), 1)
	must(t, err)
	s.on[vfs.ClassRead] = false
	if n, err := f.ReadAt(p, 0); (err != nil && !errors.Is(err, io.EOF)) || string(p[:n]) != "xyc" {
		t.Errorf("ReadAt after the faults = %q, %v, want %q", p[:n], err, "xyc")
	}
}

func TestFaultAsksAboutThePathOfTheOperation(t *testing.T) {
	s := &switches{on: map[vfs.Class]bool{}}
	fsys := vfs.NewFault(vfs.NewMem(), s.inject)
	writeFile(t, fsys, "/f", "abc", true)
	must(t, fsys.Rename("/f", "/g"))
	f, err := fsys.Open("/g")
	must(t, err)
	p := make([]byte, 3)
	_, err = f.ReadAt(p, 0)
	must(t, err)
	closeFile(t, f)
	want := []string{"write /f", "write /f", "fsync /f", "write /f", "read /g"}
	if !slices.Equal(s.asked, want) {
		t.Errorf("the injector was asked %q, want %q", s.asked, want)
	}
}

func TestFaultOverARecordingMakesNothingDurableOnAFailedSync(t *testing.T) {
	r := vfs.NewRecording(vfs.NewMem())
	s := &switches{on: map[vfs.Class]bool{}}
	fsys := vfs.NewFault(r, s.inject)
	writeFile(t, fsys, "/f", "", true)
	syncDir(t, fsys, "/")
	f, err := fsys.OpenReadWrite("/f")
	must(t, err)
	_, err = f.Write([]byte("data"))
	must(t, err)
	s.on[vfs.ClassSync] = true
	failsWith(t, "File.Sync", f.Sync(), syscall.EIO)
	closeFile(t, f)
	wantTree(t, "power loss after the failed sync", crash(t, r, now(r), vfs.LoseUnsynced), map[string]string{"/f": ""})
}
