package vfs_test

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// disk is an implementation of vfs.FS that the tests of every implementation
// run on.
type disk struct {
	name string
	// open returns the disk, and a directory on it where the test works.
	open func(t *testing.T) (vfs.FS, string)
}

var disks = []disk{
	{"os", func(t *testing.T) (vfs.FS, string) { return vfs.OS{}, t.TempDir() }},
	{"mem", func(t *testing.T) (vfs.FS, string) {
		m := vfs.NewMem()
		must(t, vfs.MkdirAll(m, "/test/dir"))
		return m, "/test/dir"
	}},
}

// eachDisk runs test on each disk.
func eachDisk(t *testing.T, test func(t *testing.T, fsys vfs.FS, dir string)) {
	t.Helper()
	for _, d := range disks {
		t.Run(d.name, func(t *testing.T) {
			fsys, dir := d.open(t)
			test(t, fsys, dir)
		})
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// fails fails the test when err is nil.
func fails(t *testing.T, what string, err error) {
	t.Helper()
	if err == nil {
		t.Errorf("%s did not fail", what)
	}
}

// failsWith fails the test when err is not target.
func failsWith(t *testing.T, what string, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Errorf("%s = %v, want %v", what, err, target)
	}
}

func closeFile(t *testing.T, c io.Closer) {
	t.Helper()
	must(t, c.Close())
}

// writeFile makes a file at name with data, and syncs it when sync is true.
func writeFile(t *testing.T, fsys vfs.FS, name, data string, sync bool) {
	t.Helper()
	f, err := fsys.Create(name)
	must(t, err)
	_, err = f.Write([]byte(data))
	must(t, err)
	if sync {
		must(t, f.Sync())
	}
	closeFile(t, f)
}

func syncDir(t *testing.T, fsys vfs.FS, name string) {
	t.Helper()
	d, err := fsys.OpenDir(name)
	must(t, err)
	must(t, d.Sync())
	closeFile(t, d)
}

func readFile(t *testing.T, fsys vfs.FS, name string) string {
	t.Helper()
	b, err := vfs.ReadFile(fsys, name)
	must(t, err)
	return string(b)
}

func exists(t *testing.T, fsys vfs.FS, name string) bool {
	t.Helper()
	_, err := fsys.Stat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return false
	}
	must(t, err)
	return true
}

func TestFilesKeepWhatIsWritten(t *testing.T) {
	eachDisk(t, func(t *testing.T, fsys vfs.FS, dir string) {
		name := filepath.Join(dir, "f")
		f, err := fsys.Create(name)
		must(t, err)
		_, err = f.Write([]byte("hello"))
		must(t, err)
		_, err = f.WriteAt([]byte(" world"), 5)
		must(t, err)
		must(t, f.Sync())
		if got := readFile(t, fsys, name); got != "hello world" {
			t.Errorf("data = %q, want %q", got, "hello world")
		}
		p := make([]byte, 5)
		if n, err := f.ReadAt(p, 6); err != nil || string(p[:n]) != "world" {
			t.Errorf("ReadAt at 6 = %q, %v, want %q", p[:n], err, "world")
		}
		if n, err := f.ReadAt(p, 9); !errors.Is(err, io.EOF) || string(p[:n]) != "ld" {
			t.Errorf("ReadAt past the end = %q, %v, want %q, EOF", p[:n], err, "ld")
		}
		// Read moves on from where Write stopped.
		if n, err := f.Read(p); err != nil || string(p[:n]) != " worl" {
			t.Errorf("Read after Write = %q, %v, want %q", p[:n], err, " worl")
		}
		r, err := fsys.Open(name)
		must(t, err)
		if n, err := r.Read(p); err != nil || string(p[:n]) != "hello" {
			t.Errorf("first Read of a new File = %q, %v, want %q", p[:n], err, "hello")
		}
		closeFile(t, r)
		must(t, f.Truncate(4))
		must(t, f.Truncate(6))
		if got := readFile(t, fsys, name); got != "hell\x00\x00" {
			t.Errorf("data after truncates = %q, want %q", got, "hell\x00\x00")
		}
		info, err := f.Stat()
		must(t, err)
		if info.Size() != 6 || info.IsDir() || info.Name() != "f" {
			t.Errorf("Stat = %s, size %d, dir %t, want f, size 6, not a dir", info.Name(), info.Size(), info.IsDir())
		}
		closeFile(t, f)
		fails(t, "a second Close", f.Close())
		_, err = f.Write([]byte("x"))
		fails(t, "Write on a closed file", err)

		// OpenReadWrite keeps the data, and writes from the beginning.
		f, err = fsys.OpenReadWrite(name)
		must(t, err)
		_, err = f.Write([]byte("j"))
		must(t, err)
		closeFile(t, f)
		if got := readFile(t, fsys, name); got != "jell\x00\x00" {
			t.Errorf("data after OpenReadWrite = %q, want %q", got, "jell\x00\x00")
		}
	})
}

func TestOpenFailsOnTheWrongPath(t *testing.T) {
	eachDisk(t, func(t *testing.T, fsys vfs.FS, dir string) {
		file := filepath.Join(dir, "file")
		missing := filepath.Join(dir, "missing")
		writeFile(t, fsys, file, "data", false)
		_, err := fsys.Create(file)
		failsWith(t, "Create on a file", err, fs.ErrExist)
		_, err = fsys.Create(dir)
		failsWith(t, "Create on a directory", err, fs.ErrExist)
		_, err = fsys.Create(filepath.Join(missing, "f"))
		failsWith(t, "Create in a missing directory", err, fs.ErrNotExist)
		_, err = fsys.Create(filepath.Join(file, "f"))
		fails(t, "Create under a file", err)
		_, err = fsys.Open(missing)
		failsWith(t, "Open on a missing file", err, fs.ErrNotExist)
		_, err = fsys.OpenReadWrite(missing)
		failsWith(t, "OpenReadWrite on a missing file", err, fs.ErrNotExist)
		_, err = fsys.Open(dir)
		fails(t, "Open on a directory", err)
		_, err = fsys.OpenReadWrite(dir)
		fails(t, "OpenReadWrite on a directory", err)
		_, err = fsys.OpenDir(file)
		fails(t, "OpenDir on a file", err)
		_, err = fsys.OpenDir(missing)
		failsWith(t, "OpenDir on a missing directory", err, fs.ErrNotExist)
		failsWith(t, "Mkdir on a file", fsys.Mkdir(file), fs.ErrExist)

		f, err := fsys.Open(file)
		must(t, err)
		_, err = f.Write([]byte("x"))
		fails(t, "Write on a file opened for reading", err)
		_, err = f.WriteAt([]byte("x"), 0)
		fails(t, "WriteAt on a file opened for reading", err)
		fails(t, "Truncate on a file opened for reading", f.Truncate(0))
		closeFile(t, f)
		if got := readFile(t, fsys, file); got != "data" {
			t.Errorf("data = %q, want %q", got, "data")
		}
	})
}

func TestDirectoriesHoldNames(t *testing.T) {
	eachDisk(t, func(t *testing.T, fsys vfs.FS, dir string) {
		sub := filepath.Join(dir, "sub")
		must(t, fsys.Mkdir(sub))
		writeFile(t, fsys, filepath.Join(dir, "b"), "", false)
		writeFile(t, fsys, filepath.Join(dir, "a"), "", false)
		writeFile(t, fsys, filepath.Join(sub, "c"), "", false)
		names, err := fsys.List(dir)
		must(t, err)
		if want := []string{"a", "b", "sub"}; !slices.Equal(names, want) {
			t.Errorf("List = %q, want %q", names, want)
		}
		_, err = fsys.List(filepath.Join(dir, "a"))
		fails(t, "List on a file", err)
		info, err := fsys.Stat(sub)
		must(t, err)
		if !info.IsDir() || info.Name() != "sub" {
			t.Errorf("Stat = %s, dir %t, want sub, a dir", info.Name(), info.IsDir())
		}
		syncDir(t, fsys, sub)

		fails(t, "Remove on a directory that is not empty", fsys.Remove(sub))
		failsWith(t, "Remove on a missing name", fsys.Remove(filepath.Join(dir, "missing")), fs.ErrNotExist)
		must(t, fsys.Remove(filepath.Join(sub, "c")))
		must(t, fsys.Remove(sub))
		must(t, fsys.Remove(filepath.Join(dir, "a")))
		names, err = fsys.List(dir)
		must(t, err)
		if want := []string{"b"}; !slices.Equal(names, want) {
			t.Errorf("List after Remove = %q, want %q", names, want)
		}
	})
}

func TestRenameMovesAndReplaces(t *testing.T) {
	eachDisk(t, func(t *testing.T, fsys vfs.FS, dir string) {
		path := func(name string) string { return filepath.Join(dir, name) }
		writeFile(t, fsys, path("a"), "a", false)
		writeFile(t, fsys, path("b"), "b", false)
		must(t, fsys.Rename(path("a"), path("c")))
		if exists(t, fsys, path("a")) || readFile(t, fsys, path("c")) != "a" {
			t.Error("Rename did not move a to c")
		}
		must(t, fsys.Rename(path("c"), path("b")))
		if exists(t, fsys, path("c")) || readFile(t, fsys, path("b")) != "a" {
			t.Error("Rename did not replace b")
		}

		must(t, fsys.Mkdir(path("d1")))
		writeFile(t, fsys, path("d1/f"), "f", false)
		must(t, fsys.Rename(path("d1"), path("d2")))
		if exists(t, fsys, path("d1")) || readFile(t, fsys, path("d2/f")) != "f" {
			t.Error("Rename did not move the directory d1 to d2")
		}
		must(t, fsys.Mkdir(path("d3")))
		failsWith(t, "Rename over an empty directory", fsys.Rename(path("d2"), path("d3")), fs.ErrExist)
		failsWith(t, "Rename of a file over a directory", fsys.Rename(path("b"), path("d3")), fs.ErrExist)
		fails(t, "Rename of a directory over a file", fsys.Rename(path("d3"), path("b")))
		fails(t, "Rename of a directory into itself", fsys.Rename(path("d2"), path("d2/x")))
		failsWith(t, "Rename of a missing name", fsys.Rename(path("missing"), path("x")), fs.ErrNotExist)
	})
}

func TestLinkGivesAFileASecondName(t *testing.T) {
	eachDisk(t, func(t *testing.T, fsys vfs.FS, dir string) {
		a, b := filepath.Join(dir, "a"), filepath.Join(dir, "b")
		writeFile(t, fsys, a, "one", false)
		must(t, fsys.Link(a, b))
		f, err := fsys.OpenReadWrite(b)
		must(t, err)
		_, err = f.WriteAt([]byte("two"), 0)
		must(t, err)
		closeFile(t, f)
		if got := readFile(t, fsys, a); got != "two" {
			t.Errorf("data through the first name = %q, want %q", got, "two")
		}
		failsWith(t, "Link to a name that exists", fsys.Link(a, b), fs.ErrExist)
		failsWith(t, "Link of a missing file", fsys.Link(filepath.Join(dir, "missing"), filepath.Join(dir, "c")), fs.ErrNotExist)
		fails(t, "Link of a directory", fsys.Link(dir, filepath.Join(dir, "c")))
		must(t, fsys.Remove(a))
		if got := readFile(t, fsys, b); got != "two" {
			t.Errorf("data through the second name after Remove of the first = %q, want %q", got, "two")
		}
	})
}

func TestLockIsExclusive(t *testing.T) {
	eachDisk(t, func(t *testing.T, fsys vfs.FS, dir string) {
		name := filepath.Join(dir, "LOCK")
		_, err := fsys.LockExisting(name)
		failsWith(t, "LockExisting on a missing file", err, fs.ErrNotExist)
		if exists(t, fsys, name) {
			t.Error("LockExisting created the missing file")
		}
		l, err := fsys.LockCreate(name)
		must(t, err)
		if !exists(t, fsys, name) {
			t.Error("LockCreate did not make the file")
		}
		_, err = fsys.Lock(name)
		fails(t, "a second Lock", err)
		_, err = fsys.LockExisting(name)
		fails(t, "LockExisting on a held file", err)
		_, err = fsys.LockCreate(name)
		failsWith(t, "LockCreate on an existing file", err, fs.ErrExist)
		closeFile(t, l)
		l, err = fsys.LockExisting(name)
		must(t, err)
		closeFile(t, l)
		l, err = fsys.Lock(name)
		must(t, err)
		closeFile(t, l)
		_, err = fsys.Lock(filepath.Join(dir, "missing", "LOCK"))
		failsWith(t, "Lock in a missing directory", err, fs.ErrNotExist)
	})
}

func TestStatfsReturnsTheSpaceOfTheDisk(t *testing.T) {
	eachDisk(t, func(t *testing.T, fsys vfs.FS, dir string) {
		s, err := fsys.Statfs(dir)
		must(t, err)
		if s.Total == 0 || s.Used > s.Total || s.Avail > s.Total {
			t.Errorf("Statfs = %+v, want a total above 0 that holds the used and the free space", s)
		}
		_, err = fsys.Statfs(filepath.Join(dir, "missing"))
		failsWith(t, "Statfs on a missing path", err, fs.ErrNotExist)
	})
}

func TestMkdirAllAndRemoveAll(t *testing.T) {
	eachDisk(t, func(t *testing.T, fsys vfs.FS, dir string) {
		deep := filepath.Join(dir, "a", "b", "c")
		must(t, vfs.MkdirAll(fsys, deep))
		must(t, vfs.MkdirAll(fsys, deep))
		writeFile(t, fsys, filepath.Join(deep, "f"), "", false)
		fails(t, "MkdirAll over a file", vfs.MkdirAll(fsys, filepath.Join(deep, "f", "g")))
		must(t, vfs.RemoveAll(fsys, filepath.Join(dir, "a")))
		if exists(t, fsys, filepath.Join(dir, "a")) {
			t.Error("RemoveAll left the directory")
		}
		must(t, vfs.RemoveAll(fsys, filepath.Join(dir, "a")))
	})
}

func TestMemStartsRelativePathsAtTheRoot(t *testing.T) {
	m := vfs.NewMem()
	writeFile(t, m, "a", "data", false)
	if got := readFile(t, m, "/a"); got != "data" {
		t.Errorf("data at /a = %q, want %q", got, "data")
	}
	s, err := m.Statfs("/")
	must(t, err)
	if s.Used != 4 {
		t.Errorf("used space = %d, want 4", s.Used)
	}
}

func TestMemCloneIsolatesMutations(t *testing.T) {
	src := vfs.NewMem()
	must(t, vfs.MkdirAll(src, "/dir/sub"))
	writeFile(t, src, "/dir/a", "abcdef", false)
	writeFile(t, src, "/dir/empty", "", false)
	writeFile(t, src, "/dir/sub/b", "0123456789", false)
	must(t, src.Link("/dir/a", "/dir/a_link"))
	l, err := src.Lock("/LOCK")
	must(t, err)
	defer closeFile(t, l)

	// Hold an open writer on src across Clone to ensure open handles unshare.
	openWriter, err := src.OpenReadWrite("/dir/sub/b")
	must(t, err)
	defer closeFile(t, openWriter)

	c1 := src.Clone()
	c2 := c1.Clone()

	// Locks are not carried over to the clone.
	cl, err := c1.Lock("/LOCK")
	must(t, err)
	closeFile(t, cl)

	// Mutate src via open handle, rename, and remove.
	_, err = openWriter.WriteAt([]byte("XX"), 2)
	must(t, err)
	must(t, openWriter.Truncate(6))
	must(t, src.Rename("/dir/a", "/dir/a_moved"))
	must(t, src.Remove("/dir/empty"))
	writeFile(t, src, "/dir/new_in_src", "src", false)

	// Mutate c1 via WriteAt, Truncate (shrink & grow), and hard-link write.
	f1, err := c1.OpenReadWrite("/dir/a_link")
	must(t, err)
	_, err = f1.WriteAt([]byte("ZZ"), 1)
	must(t, err)
	closeFile(t, f1)
	f1b, err := c1.OpenReadWrite("/dir/sub/b")
	must(t, err)
	must(t, f1b.Truncate(3))
	must(t, f1b.Truncate(5))
	closeFile(t, f1b)
	must(t, c1.Remove("/dir/sub/b"))
	writeFile(t, c1, "/dir/sub/b", "replaced", false)

	// Mutate c2 via Write appending past initial length and empty file write.
	f2, err := c2.OpenReadWrite("/dir/sub/b")
	must(t, err)
	_, err = f2.WriteAt([]byte("TAIL"), 10)
	must(t, err)
	closeFile(t, f2)
	f2e, err := c2.OpenReadWrite("/dir/empty")
	must(t, err)
	_, err = f2e.Write([]byte("filled"))
	must(t, err)
	closeFile(t, f2e)

	// Check src.
	if got := readFile(t, src, "/dir/sub/b"); got != "01XX45" {
		t.Errorf("src /dir/sub/b = %q, want %q", got, "01XX45")
	}
	if got := readFile(t, src, "/dir/a_moved"); got != "abcdef" {
		t.Errorf("src /dir/a_moved = %q, want %q", got, "abcdef")
	}
	if got := readFile(t, src, "/dir/a_link"); got != "abcdef" {
		t.Errorf("src /dir/a_link = %q, want %q", got, "abcdef")
	}
	if exists(t, src, "/dir/a") || exists(t, src, "/dir/empty") {
		t.Error("src did not reflect rename/remove")
	}

	// Check c1: hard-link write updated both names in c1 only.
	if got := readFile(t, c1, "/dir/a"); got != "aZZdef" {
		t.Errorf("c1 /dir/a = %q, want %q", got, "aZZdef")
	}
	if got := readFile(t, c1, "/dir/a_link"); got != "aZZdef" {
		t.Errorf("c1 /dir/a_link = %q, want %q", got, "aZZdef")
	}
	if got := readFile(t, c1, "/dir/sub/b"); got != "replaced" {
		t.Errorf("c1 /dir/sub/b = %q, want %q", got, "replaced")
	}
	if got := readFile(t, c1, "/dir/empty"); got != "" {
		t.Errorf("c1 /dir/empty = %q, want empty", got)
	}
	if exists(t, c1, "/dir/new_in_src") {
		t.Error("c1 saw file created in src after Clone")
	}

	// Check c2: completely unaffected by src and c1 mutations.
	if got := readFile(t, c2, "/dir/a"); got != "abcdef" {
		t.Errorf("c2 /dir/a = %q, want %q", got, "abcdef")
	}
	if got := readFile(t, c2, "/dir/a_link"); got != "abcdef" {
		t.Errorf("c2 /dir/a_link = %q, want %q", got, "abcdef")
	}
	if got := readFile(t, c2, "/dir/sub/b"); got != "0123456789TAIL" {
		t.Errorf("c2 /dir/sub/b = %q, want %q", got, "0123456789TAIL")
	}
	if got := readFile(t, c2, "/dir/empty"); got != "filled" {
		t.Errorf("c2 /dir/empty = %q, want %q", got, "filled")
	}
}

func TestMemCloneConcurrentIsolation(t *testing.T) {
	base := vfs.NewMem()
	must(t, base.Mkdir("/d"))
	writeFile(t, base, "/d/shared", "initial-payload-0123456789", false)

	// Concurrently clone and mutate both the source and clones.
	const n = 8
	clones := make([]*vfs.Mem, n)
	for i := range n {
		clones[i] = base.Clone()
	}
	err := testworkers.Start(n+1, func(i int) error {
		if i == n {
			// Concurrent chained clones and reads on base.
			for range 20 {
				c := base.Clone()
				b, err := vfs.ReadFile(c, "/d/shared")
				if err != nil {
					return err
				}
				if string(b) != "initial-payload-0123456789" {
					return fmt.Errorf("base clone saw %q", b)
				}
			}
			return nil
		}
		m := clones[i]
		f, err := m.OpenReadWrite("/d/shared")
		if err != nil {
			return err
		}
		tag := fmt.Sprintf("worker-%02d", i)
		if _, err := f.WriteAt([]byte(tag), 0); err != nil {
			_ = f.Close()
			return err
		}
		if err := f.Truncate(int64(len(tag))); err != nil {
			_ = f.Close()
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		got, err := vfs.ReadFile(m, "/d/shared")
		if err != nil {
			return err
		}
		if string(got) != tag {
			return fmt.Errorf("clone %d saw %q, want %q", i, got, tag)
		}
		return nil
	}).Wait()
	must(t, err)
	if got := readFile(t, base, "/d/shared"); got != "initial-payload-0123456789" {
		t.Errorf("base /d/shared = %q, want %q", got, "initial-payload-0123456789")
	}
}

func TestLockDir(t *testing.T) {
	eachDisk(t, func(t *testing.T, fsys vfs.FS, dir string) {
		missing := filepath.Join(dir, "missing")
		if _, err := fsys.LockDir(missing); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("LockDir(missing) = %v, want ErrNotExist", err)
		}
		if _, err := fsys.Stat(missing); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("LockDir created missing dir: %v", err)
		}

		filePath := filepath.Join(dir, "plain")
		f, err := fsys.Create(filePath)
		must(t, err)
		must(t, f.Close())
		if _, err := fsys.LockDir(filePath); err == nil {
			t.Fatal("LockDir succeeded on regular file")
		}

		empty := filepath.Join(dir, "empty")
		must(t, fsys.Mkdir(empty))
		lk, err := fsys.LockDir(empty)
		if err != nil {
			t.Fatalf("first LockDir: %v", err)
		}
		if _, err := fsys.LockDir(empty); err == nil {
			t.Fatal("second concurrent LockDir succeeded")
		}
		if names, err := fsys.List(empty); err != nil || len(names) != 0 {
			t.Fatalf("LockDir left files in %s: %v (err=%v)", empty, names, err)
		}
		must(t, lk.Close())
		lk2, err := fsys.LockDir(empty)
		if err != nil {
			t.Fatalf("LockDir after Close: %v", err)
		}
		must(t, lk2.Close())
	})
}
