package vfs_test

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

type rootCase struct {
	name string
	open func(t *testing.T) (vfs.FS, string)
}

func releaseRootCases() []rootCase {
	return []rootCase{
		{
			name: "os",
			open: func(t *testing.T) (vfs.FS, string) {
				return vfs.OS{}, t.TempDir()
			},
		},
		{
			name: "watch_os",
			open: func(t *testing.T) (vfs.FS, string) {
				w := vfs.NewWatch(vfs.OS{}, vfs.StallLimit, clock.Monotonic, func(error) {})
				t.Cleanup(w.Close)
				return w, t.TempDir()
			},
		},
		{
			name: "mem",
			open: func(t *testing.T) (vfs.FS, string) {
				m := vfs.NewMem()
				must(t, vfs.MkdirAll(m, "/root/dir"))
				return m, "/root/dir"
			},
		},
	}
}

func checkRootContract(t *testing.T, fsys vfs.FS, dir string) {
	t.Helper()
	r, err := vfs.OpenRoot(fsys, dir)
	must(t, err)
	t.Cleanup(func() { _ = r.Close() })

	must(t, r.MkdirAll("sub/nested"))
	must(t, r.MkdirAll("."))

	f, err := r.Create("sub/nested/tmp")
	must(t, err)
	_, err = f.Write([]byte("hello"))
	must(t, err)
	must(t, f.Sync())
	closeFile(t, f)

	// Create must fail with fs.ErrExist on an existing file.
	_, err = r.Create("sub/nested/tmp")
	failsWith(t, "Create existing", err, fs.ErrExist)

	// Link publishes exclusively without overwriting.
	must(t, r.Link("sub/nested/tmp", "sub/nested/final"))
	failsWith(t, "Link existing", r.Link("sub/nested/tmp", "sub/nested/final"), fs.ErrExist)

	// Rename replaces an existing file atomically.
	f2, err := r.Create("sub/nested/tmp2")
	must(t, err)
	_, err = f2.Write([]byte("world"))
	must(t, err)
	must(t, f2.Sync())
	closeFile(t, f2)
	must(t, r.Rename("sub/nested/tmp2", "sub/nested/final"))
	must(t, r.SyncDir("sub/nested"))

	// OpenReadWrite preserves contents and supports positional reads and writes.
	rw, err := r.OpenReadWrite("sub/nested/final")
	must(t, err)
	_, err = rw.WriteAt([]byte("W"), 0)
	must(t, err)
	must(t, rw.Sync())
	buf := make([]byte, 5)
	n, err := rw.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt: %v", err)
	}
	if string(buf[:n]) != "World" {
		t.Fatalf("ReadAt = %q, want %q", buf[:n], "World")
	}
	closeFile(t, rw)

	// Open refuses directories and missing files.
	_, err = r.Open("sub/nested")
	fails(t, "Open dir", err)
	_, err = r.Open("sub/nested/missing")
	failsWith(t, "Open missing", err, fs.ErrNotExist)
	_, err = r.OpenReadWrite("sub/nested/missing")
	failsWith(t, "OpenReadWrite missing", err, fs.ErrNotExist)

	// Stat and List inspect entries deterministically.
	info, err := r.Stat("sub/nested/final")
	must(t, err)
	if info.Size() != 5 || info.IsDir() {
		t.Fatalf("Stat = size %d dir %t, want size 5 dir false", info.Size(), info.IsDir())
	}
	names, err := r.List("sub/nested")
	must(t, err)
	if want := []string{"final", "tmp"}; !slices.Equal(names, want) {
		t.Fatalf("List = %q, want %q", names, want)
	}
	rootNames, err := r.List(".")
	must(t, err)
	if want := []string{"sub"}; !slices.Equal(rootNames, want) {
		t.Fatalf("List(.) = %q, want %q", rootNames, want)
	}

	// Statfs succeeds on "." and rejects missing paths.
	ds, err := r.Statfs(".")
	must(t, err)
	if ds.Total == 0 {
		t.Fatalf("Statfs total = 0")
	}
	_, err = r.Statfs("missing")
	failsWith(t, "Statfs missing", err, fs.ErrNotExist)

	// Remove deletes files.
	must(t, r.Remove("sub/nested/tmp"))
	_, err = r.Stat("sub/nested/tmp")
	failsWith(t, "Stat removed", err, fs.ErrNotExist)

	// Reject paths that escape the root.
	for _, bad := range []string{"", "..", "../escape", "sub/../../escape", filepath.Join(dir, "abs")} {
		if _, err := r.Open(bad); err == nil {
			t.Errorf("Open(%q) unexpectedly succeeded", bad)
		}
		if _, err := r.Create(bad); err == nil {
			t.Errorf("Create(%q) unexpectedly succeeded", bad)
		}
		if _, err := r.OpenReadWrite(bad); err == nil {
			t.Errorf("OpenReadWrite(%q) unexpectedly succeeded", bad)
		}
		if err := r.MkdirAll(bad); err == nil {
			t.Errorf("MkdirAll(%q) unexpectedly succeeded", bad)
		}
		if err := r.Remove(bad); err == nil {
			t.Errorf("Remove(%q) unexpectedly succeeded", bad)
		}
		if _, err := r.Stat(bad); err == nil {
			t.Errorf("Stat(%q) unexpectedly succeeded", bad)
		}
		if _, err := r.List(bad); err == nil {
			t.Errorf("List(%q) unexpectedly succeeded", bad)
		}
		if err := r.SyncDir(bad); err == nil {
			t.Errorf("SyncDir(%q) unexpectedly succeeded", bad)
		}
		if _, err := r.Statfs(bad); err == nil {
			t.Errorf("Statfs(%q) unexpectedly succeeded", bad)
		}
	}
	if err := r.Rename("sub/nested/final", "../escape"); err == nil {
		t.Errorf("Rename escaping destination unexpectedly succeeded")
	}
	if err := r.Link("sub/nested/final", "../escape"); err == nil {
		t.Errorf("Link escaping destination unexpectedly succeeded")
	}

	// Operations after Close fail with an error.
	must(t, r.Close())
	_, err = r.Open("sub/nested/final")
	failsWith(t, "Open after Close", err, fs.ErrClosed)
}

func checkOSSymlinkEscape(t *testing.T, fsys vfs.FS) {
	t.Helper()
	outside := t.TempDir()
	secret := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(secret, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	rootDir := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(rootDir, "esc_dir")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, filepath.Join(rootDir, "esc_file")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../"+filepath.Base(outside)+"/secret.txt", filepath.Join(rootDir, "esc_rel")); err != nil {
		t.Fatal(err)
	}
	r, err := vfs.OpenRoot(fsys, rootDir)
	must(t, err)
	t.Cleanup(func() { _ = r.Close() })

	for _, name := range []string{"esc_file", "esc_rel", "esc_dir/secret.txt", "esc_dir/../secret.txt"} {
		if _, err := r.Open(name); err == nil {
			t.Errorf("Open(%q) escaped root via symlink", name)
		}
		if _, err := r.Create(name); err == nil {
			t.Errorf("Create(%q) escaped root via symlink", name)
		}
		if _, err := r.OpenReadWrite(name); err == nil {
			t.Errorf("OpenReadWrite(%q) escaped root via symlink", name)
		}
		if _, err := r.Stat(name); err == nil {
			t.Errorf("Stat(%q) escaped root via symlink", name)
		}
		if _, err := r.Statfs(name); err == nil {
			t.Errorf("Statfs(%q) escaped root via symlink", name)
		}
	}
	for _, name := range []string{"esc_dir/secret.txt", "esc_dir/../secret.txt"} {
		if err := r.Remove(name); err == nil {
			t.Errorf("Remove(%q) escaped root via symlink", name)
		}
	}
	if _, err := r.List("esc_dir"); err == nil {
		t.Errorf("List(esc_dir) escaped root via symlink")
	}
	if err := r.MkdirAll("esc_dir/sub"); err == nil {
		t.Errorf("MkdirAll(esc_dir/sub) escaped root via symlink")
	}
	if err := r.SyncDir("esc_dir"); err == nil {
		t.Errorf("SyncDir(esc_dir) escaped root via symlink")
	}
	if err := r.Rename("esc_dir/secret.txt", "moved"); err == nil {
		t.Errorf("Rename(esc_dir/secret.txt) escaped root via symlink")
	}
	if err := r.Rename("esc_file", "esc_dir/moved"); err == nil {
		t.Errorf("Rename into esc_dir escaped root via symlink")
	}
	if err := r.Link("esc_dir/secret.txt", "hard"); err == nil {
		t.Errorf("Link(esc_dir/secret.txt) escaped root via symlink")
	}
	// Remove on a symlink directly inside root unlinks the link itself without
	// affecting its outside target.
	must(t, r.Remove("esc_file"))
	got, err := os.ReadFile(secret)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "secret" {
		t.Fatalf("outside secret was modified: %q", got)
	}
}

func TestRootContractRelease(t *testing.T) {
	for _, tc := range releaseRootCases() {
		t.Run(tc.name, func(t *testing.T) {
			fsys, dir := tc.open(t)
			checkRootContract(t, fsys, dir)
		})
	}
}

func TestRootRejectsEscapingSymlinksRelease(t *testing.T) {
	for _, tc := range releaseRootCases() {
		if tc.name == "mem" {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			fsys, _ := tc.open(t)
			checkOSSymlinkEscape(t, fsys)
		})
	}
}

func TestMemOpenRootRejectsFileAndMissingDir(t *testing.T) {
	m := vfs.NewMem()
	writeFile(t, m, "/f", "x", false)
	if _, err := vfs.OpenRoot(m, "/missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("OpenRoot missing = %v, want ErrNotExist", err)
	}
	if _, err := vfs.OpenRoot(m, "/f"); err == nil {
		t.Fatalf("OpenRoot on file succeeded")
	}
}

func TestMemRootRejectsMissingParentInDotDot(t *testing.T) {
	m := vfs.NewMem()
	must(t, vfs.MkdirAll(m, "/root/real"))
	writeFile(t, m, "/root/file", "x", false)
	r, err := vfs.OpenRoot(m, "/root")
	must(t, err)
	t.Cleanup(func() { _ = r.Close() })
	if _, err := r.Open("missing/../file"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open(missing/../file) = %v, want ErrNotExist", err)
	}
	if _, err := r.Open("file/../file"); err == nil {
		t.Fatalf("Open(file/../file) succeeded")
	}
	f, err := r.Open("real/../file")
	must(t, err)
	closeFile(t, f)
}
