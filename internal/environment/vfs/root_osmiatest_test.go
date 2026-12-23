//go:build osmiatest

package vfs_test

import (
	"errors"
	"path/filepath"
	"slices"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

func TestRootContractWrappedOSStack(t *testing.T) {
	dir := t.TempDir()
	sp := vfs.NewSpaceFS(vfs.OS{})
	sp.SetRoot(dir)
	var asked []string
	fault := vfs.NewFault(sp, func(class vfs.Class, path string) error {
		asked = append(asked, string(class)+" "+path)
		return nil
	})
	w := vfs.NewWatch(fault, vfs.StallLimit, clock.Monotonic, func(error) {})
	t.Cleanup(w.Close)

	checkRootContract(t, w, dir)

	want := filepath.Join(dir, "sub/nested/final")
	if !slices.Contains(asked, "fsync "+filepath.Join(dir, "sub/nested")) {
		t.Fatalf("fault injector did not see SyncDir full path %q in %q", filepath.Join(dir, "sub/nested"), asked)
	}
	if !slices.Contains(asked, "read "+want) {
		t.Fatalf("fault injector did not see ReadAt full path %q in %q", want, asked)
	}
}

func TestRootRejectsEscapingSymlinksWrappedOSStack(t *testing.T) {
	sp := vfs.NewSpaceFS(vfs.OS{})
	fault := vfs.NewFault(sp, func(vfs.Class, string) error { return nil })
	w := vfs.NewWatch(fault, vfs.StallLimit, clock.Monotonic, func(error) {})
	t.Cleanup(w.Close)

	checkOSSymlinkEscape(t, w)
}

func TestRootFaultAndSpaceFSIntegration(t *testing.T) {
	dir := t.TempDir()
	sp := vfs.NewSpaceFS(vfs.OS{})
	sp.SetRoot(dir)
	sp.SetCap(10, true)

	target := filepath.Join(dir, "blocked")
	fault := vfs.NewFault(sp, func(class vfs.Class, path string) error {
		if class == vfs.ClassWrite && path == target {
			return syscall.EIO
		}
		return nil
	})
	w := vfs.NewWatch(fault, vfs.StallLimit, clock.Monotonic, func(error) {})
	t.Cleanup(w.Close)

	r, err := vfs.OpenRoot(w, dir)
	must(t, err)
	t.Cleanup(func() { _ = r.Close() })

	// Fault matches cleaned root + rel path.
	if _, err := r.Create("blocked"); !errors.Is(err, syscall.EIO) {
		t.Fatalf("Create(blocked) = %v, want EIO", err)
	}

	// SpaceFS enforces capacity and frees bytes only on last Close after Remove.
	f, err := r.Create("a")
	must(t, err)
	if _, err := f.Write([]byte("123456")); err != nil {
		t.Fatalf("Write 6 bytes: %v", err)
	}
	if _, err := f.Write([]byte("78901")); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("Write past cap = %v, want ENOSPC", err)
	}
	must(t, r.Remove("a"))
	_, used, err := sp.Status(dir)
	must(t, err)
	if used != 6 {
		t.Fatalf("used while unlinked file open = %d, want 6", used)
	}
	closeFile(t, f)
	_, used, err = sp.Status(dir)
	must(t, err)
	if used != 0 {
		t.Fatalf("used after last close = %d, want 0", used)
	}
}

func TestRecordingOpenRootRecordsDurableOperations(t *testing.T) {
	base := vfs.NewMem()
	must(t, vfs.MkdirAll(base, "/bk"))
	rec := vfs.NewRecording(base)
	r, err := vfs.OpenRoot(rec, "/bk")
	must(t, err)
	t.Cleanup(func() { _ = r.Close() })

	must(t, r.MkdirAll("sub"))
	f, err := r.Create("sub/tmp")
	must(t, err)
	_, err = f.Write([]byte("payload"))
	must(t, err)
	must(t, f.Sync())
	closeFile(t, f)
	must(t, r.Link("sub/tmp", "sub/final"))
	must(t, r.Remove("sub/tmp"))
	must(t, r.SyncDir("sub"))
	must(t, r.SyncDir("."))

	crashed := crash(t, rec, now(rec), vfs.LoseUnsynced)
	wantTree(t, "durable root ops", crashed, map[string]string{
		"/bk":           "dir",
		"/bk/sub":       "dir",
		"/bk/sub/final": "payload",
	})
}
