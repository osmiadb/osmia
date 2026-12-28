//go:build osmiatest

package objstore_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

func openFileStore(t *testing.T, fsys vfs.FS) objstore.Store {
	t.Helper()
	st, err := objstore.Open(t.Context(), "file:///backup", objstore.Options{FS: fsys})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func newBackupDisk(t *testing.T) *vfs.Recording {
	t.Helper()
	disk := vfs.NewMem()
	if err := disk.Mkdir("/backup"); err != nil {
		t.Fatal(err)
	}
	return vfs.NewRecording(disk)
}

// afterPowerLoss reads the object at key after a loss of power now.
func afterPowerLoss(t *testing.T, rec *vfs.Recording, key backupfmt.ObjectKey) (data string, exists bool) {
	t.Helper()
	disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
	if err != nil {
		t.Fatal(err)
	}
	r, err := objstore.OpenReader(t.Context(), "file:///backup", objstore.Options{FS: disk})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return get(t, r, key)
}

func get(t *testing.T, r objstore.Reader, key backupfmt.ObjectKey) (data string, exists bool) {
	t.Helper()
	b, err := r.Get(t.Context(), key)
	if err != nil && !errors.Is(err, objstore.ErrNotFound) {
		t.Fatal(err)
	}
	return string(b), err == nil
}

// storeAnswers are the ways in which a Store tells whether the object at key
// exists after the call. Each one alone must give an answer that a loss of
// power does not change.
var storeAnswers = map[string]func(t *testing.T, st objstore.Store, key backupfmt.ObjectKey) (exists bool){
	"Get": func(t *testing.T, st objstore.Store, key backupfmt.ObjectKey) bool {
		_, exists := get(t, st, key)
		return exists
	},
	"GetRange": func(t *testing.T, st objstore.Store, key backupfmt.ObjectKey) bool {
		_, err := st.GetRange(t.Context(), key, 0, 0)
		if err != nil && !errors.Is(err, objstore.ErrNotFound) {
			t.Fatal(err)
		}
		return err == nil
	},
	"List": func(t *testing.T, st objstore.Store, key backupfmt.ObjectKey) bool {
		objs, err := st.List(t.Context(), "")
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(objs, func(obj objstore.ObjectInfo) bool { return obj.Key == key })
	},
	"ListPage": func(t *testing.T, st objstore.Store, key backupfmt.ObjectKey) bool {
		page, err := st.ListPage(t.Context(), key.String(), opt.None[objstore.PageCursor](), 0)
		if err != nil {
			t.Fatal(err)
		}
		return len(page.Objects) == 1
	},
	"PutExclusive": func(t *testing.T, st objstore.Store, key backupfmt.ObjectKey) bool {
		if err := st.PutExclusive(t.Context(), key, []byte("probe")); err != nil && !errors.Is(err, objstore.ErrAlreadyExists) {
			t.Fatal(err)
		}
		return true
	},
	"Delete": func(t *testing.T, st objstore.Store, key backupfmt.ObjectKey) bool {
		if err := st.Delete(t.Context(), key); err != nil {
			t.Fatal(err)
		}
		return false
	},
}

// A process changes one object of the destination, and one write or sync of
// the change fails. Then somebody asks whether the object exists, and the
// power fails after the answer. The test does this for each write and each
// sync of each change.
// TestSharedMainWDirSettlesConcurrentProcessWrite verifies that shared main/w
// directories are never cached in durableNames.settled, so a concurrent write
// by another process whose SyncDir did not finish is settled before returning
// the object and survives a loss of power.
func TestSharedMainWDirSettlesConcurrentProcessWrite(t *testing.T) {
	rec := newBackupDisk(t)
	dest, hist := testDest(t)
	wal1, err := backupfmt.WALKey(dest, hist, 1, 1, 1, sha256.Sum256([]byte("wal-1")))
	if err != nil {
		t.Fatal(err)
	}
	wal2, err := backupfmt.WALKey(dest, hist, 2, 2, 1, sha256.Sum256([]byte("wal-2")))
	if err != nil {
		t.Fatal(err)
	}
	walDir := "/backup/" + path.Dir(wal1.String())

	procA := openFileStore(t, rec)
	if err := procA.PutExclusive(t.Context(), wal1, []byte("wal-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := procA.Get(t.Context(), wal1); err != nil {
		t.Fatal(err)
	}

	procB := openFileStore(t, vfs.NewFault(rec, func(class vfs.Class, name string) error {
		if class == vfs.ClassSync && name == walDir {
			return errors.New("process B died before syncing main/w")
		}
		return nil
	}))
	if err := procB.PutExclusive(t.Context(), wal2, []byte("wal-2")); err == nil {
		t.Fatal("expected procB PutExclusive to fail on SyncDir")
	}

	got, err := procA.Get(t.Context(), wal2)
	if err != nil {
		t.Fatalf("procA.Get(wal2): %v", err)
	}
	if string(got) != "wal-2" {
		t.Fatalf("got %q, want wal-2", got)
	}

	crashed, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := objstore.OpenReader(t.Context(), "file:///backup", objstore.Options{FS: crashed})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	if _, err := reader.Get(t.Context(), wal2); err != nil {
		t.Fatalf("wal2 disappeared after power loss even though procA.Get returned it: %v", err)
	}
}

func TestFileStoreAnswersHoldAfterALossOfPower(t *testing.T) {
	manifest := func(lsn logentry.LSN) backupfmt.ObjectKey {
		dest, hist := testDest(t)
		key, err := backupfmt.FileKey(dest, hist, 1, "meta", backupfmt.ObjectSeq(lsn), sha256.Sum256([]byte("manifest")))
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	put := func(st objstore.Store, key backupfmt.ObjectKey) error { return st.Put(t.Context(), key, []byte("new")) }
	changes := map[string]struct {
		key backupfmt.ObjectKey
		fn  func(objstore.Store, backupfmt.ObjectKey) error
	}{
		"make the marker": {backupfmt.MarkerKey(), func(st objstore.Store, key backupfmt.ObjectKey) error {
			return st.PutExclusive(t.Context(), key, []byte("new"))
		}},
		"make a WAL object":         {testWalKey(t, "meta", 10, 19), put},
		"make the first blob":       {testBlobKey(t, "meta", "blob"), put},
		"make a manifest":           {manifest(9), put},
		"delete a WAL object":       {testWalKey(t, "meta", 1, 9), func(st objstore.Store, key backupfmt.ObjectKey) error { return st.Delete(t.Context(), key) }},
		"delete a manifest":         {manifest(1), func(st objstore.Store, key backupfmt.ObjectKey) error { return st.Delete(t.Context(), key) }},
		"complete a multipart blob": {testBlobKey(t, "meta", "large"), completeMultipart(t)},
	}
	then := map[string]func(t *testing.T, rec *vfs.Recording, st objstore.Store) objstore.Store{
		"the process stops, and the next one asks": func(t *testing.T, rec *vfs.Recording, _ objstore.Store) objstore.Store {
			return openFileStore(t, rec)
		},
		"the process goes on and asks": func(_ *testing.T, _ *vfs.Recording, st objstore.Store) objstore.Store {
			return st
		},
		"the process makes another base and asks": func(t *testing.T, _ *vfs.Recording, st objstore.Store) objstore.Store {
			if err := put(st, manifest(99)); err != nil {
				t.Fatal(err)
			}
			return st
		},
	}
	for _, name := range slices.Sorted(maps.Keys(changes)) {
		change := changes[name]
		for _, after := range slices.Sorted(maps.Keys(then)) {
			next := then[after]
			for _, way := range slices.Sorted(maps.Keys(storeAnswers)) {
				exists := storeAnswers[way]
				t.Run(name+"/"+after+"/"+way, func(t *testing.T) {
					failed := true
					for at := 1; failed; at++ {
						rec := newBackupDisk(t)
						// The process has read the destination, so it knows
						// which names are durable.
						n, changing, stops := 0, false, strings.Contains(after, "stops")
						st := openFileStore(t, vfs.NewFault(rec, func(class vfs.Class, _ string) error {
							if class == vfs.ClassRead || !changing {
								return nil
							}
							n++
							if n == at || n > at && stops {
								failed = true
								return syscall.EIO
							}
							return nil
						}))
						if err := errors.Join(put(st, manifest(1)), put(st, testWalKey(t, "meta", 1, 9))); err != nil {
							t.Fatal(err)
						}
						if _, err := st.List(t.Context(), ""); err != nil {
							t.Fatal(err)
						}
						failed, changing = false, true
						if err := change.fn(st, change.key); (err != nil) != failed {
							t.Fatalf("the change returned %v, and a write or a sync failed: %t", err, failed)
						}
						changing = false
						st = next(t, rec, st)
						got := exists(t, st, change.key)
						_, want := afterPowerLoss(t, rec, change.key)
						if got != want {
							t.Errorf("write or sync %d failed: the answer was that the object exists: %t; after a loss of power it exists: %t", at, got, want)
						}
					}
				})
			}
		}
	}
}

func completeMultipart(t *testing.T) func(objstore.Store, backupfmt.ObjectKey) error {
	return func(st objstore.Store, key backupfmt.ObjectKey) error {
		up, err := st.StartMultipart(t.Context(), key, 3)
		if err != nil {
			return err
		}
		part, err := st.UploadPart(t.Context(), up, 1, []byte("new"))
		if err != nil {
			return err
		}
		return st.CompleteMultipart(t.Context(), up, []objstore.CompletedPart{part})
	}
}

// beforeReadFS runs the hook once, before a Root opens or stats the file, or
// lists the directory, with the name of the hook.
type beforeReadFS struct {
	vfs.FS
	hooks map[string]func()
}

func (f beforeReadFS) OpenRoot(dir string) (vfs.Root, error) {
	r, err := f.FS.OpenRoot(dir)
	return beforeReadRoot{Root: r, hooks: f.hooks}, err
}

type beforeReadRoot struct {
	vfs.Root
	hooks map[string]func()
}

func (r beforeReadRoot) runHook(name string) {
	if hook := r.hooks[name]; hook != nil {
		delete(r.hooks, name)
		hook()
	}
}

func (r beforeReadRoot) Open(name string) (vfs.File, error) {
	r.runHook(name)
	return r.Root.Open(name)
}

func (r beforeReadRoot) Stat(name string) (fs.FileInfo, error) {
	r.runHook(name)
	return r.Root.Stat(name)
}

func (r beforeReadRoot) List(name string) ([]string, error) {
	r.runHook(name)
	return r.Root.List(name)
}

// A change whose sync fails goes right before the moment when a read sees the
// names. The answer covers the names that the read saw.
func TestFileStoreSettlesTheNamesThatAReadSaw(t *testing.T) {
	blob := testBlobKey(t, "meta", "blob")
	dir := path.Dir(blob.String())
	reads := map[string]string{"Get": blob.String(), "GetRange": blob.String(), "List": dir, "ListPage": dir}
	for _, way := range slices.Sorted(maps.Keys(reads)) {
		seen := reads[way]
		t.Run(way, func(t *testing.T) {
			rec := newBackupDisk(t)
			failSync := false
			hooks := map[string]func(){}
			st := openFileStore(t, beforeReadFS{
				FS: vfs.NewFault(rec, func(class vfs.Class, name string) error {
					if failSync && class == vfs.ClassSync && name == "/backup/"+dir {
						return syscall.EIO
					}
					return nil
				}),
				hooks: hooks,
			})
			if err := st.Put(t.Context(), testBlobKey(t, "meta", "other"), []byte("other")); err != nil {
				t.Fatal(err)
			}
			if storeAnswers[way](t, st, blob) {
				t.Fatal("the store showed an object that nobody wrote")
			}
			hooks[seen] = func() {
				failSync = true
				if err := st.Put(t.Context(), blob, []byte("new")); err == nil {
					t.Error("a Put whose sync failed returned no error")
				}
				failSync = false
			}
			if !storeAnswers[way](t, st, blob) {
				t.Fatal("the read did not see the object")
			}
			if _, exists := afterPowerLoss(t, rec, blob); !exists {
				t.Fatal("a loss of power took an object that the store showed")
			}
		})
	}
}

// A Delete whose sync fails goes between the listing of a directory and the
// Stat of the listed name. The answer has no object, so it covers the removal.
func TestFileStoreSettlesARemovalThatAListSaw(t *testing.T) {
	blob := testBlobKey(t, "meta", "blob")
	for _, way := range []string{"List", "ListPage"} {
		t.Run(way, func(t *testing.T) {
			rec := newBackupDisk(t)
			failSync := false
			hooks := map[string]func(){}
			st := openFileStore(t, beforeReadFS{
				FS: vfs.NewFault(rec, func(class vfs.Class, _ string) error {
					if failSync && class == vfs.ClassSync {
						return syscall.EIO
					}
					return nil
				}),
				hooks: hooks,
			})
			if err := st.Put(t.Context(), blob, []byte("data")); err != nil {
				t.Fatal(err)
			}
			hooks[blob.String()] = func() {
				failSync = true
				if err := st.Delete(t.Context(), blob); err == nil {
					t.Error("a Delete whose sync failed returned no error")
				}
				failSync = false
			}
			if storeAnswers[way](t, st, blob) {
				t.Fatal("the read did not see the removal")
			}
			if _, exists := afterPowerLoss(t, rec, blob); exists {
				t.Fatal("a loss of power brought back an object that the store did not show")
			}
		})
	}
}

// A Store that cannot sync the directory of an object does not tell whether
// the object exists.
func TestFileStoreGivesNoAnswerThatItCannotSync(t *testing.T) {
	dest, hist := testDest(t)
	manifest, err := backupfmt.FileKey(dest, hist, 1, "meta", 1, sha256.Sum256([]byte("manifest")))
	if err != nil {
		t.Fatal(err)
	}
	ask := map[string]func(st objstore.Store, key backupfmt.ObjectKey) error{
		"Get": func(st objstore.Store, key backupfmt.ObjectKey) error {
			_, err := st.Get(t.Context(), key)
			return err
		},
		"GetRange": func(st objstore.Store, key backupfmt.ObjectKey) error {
			_, err := st.GetRange(t.Context(), key, 0, 0)
			return err
		},
		"List": func(st objstore.Store, _ backupfmt.ObjectKey) error {
			_, err := st.List(t.Context(), "")
			return err
		},
		"ListPage": func(st objstore.Store, key backupfmt.ObjectKey) error {
			_, err := st.ListPage(t.Context(), key.String(), opt.None[objstore.PageCursor](), 0)
			return err
		},
		"PutExclusive": func(st objstore.Store, key backupfmt.ObjectKey) error {
			return st.PutExclusive(t.Context(), key, []byte("probe"))
		},
		"Delete": func(st objstore.Store, key backupfmt.ObjectKey) error { return st.Delete(t.Context(), key) },
	}
	for _, key := range []backupfmt.ObjectKey{backupfmt.MarkerKey(), testWalKey(t, "meta", 1, 9), testBlobKey(t, "meta", "blob"), manifest} {
		for _, present := range []bool{true, false} {
			for _, way := range slices.Sorted(maps.Keys(ask)) {
				fn := ask[way]
				t.Run(key.String()+"/"+strconv.FormatBool(present)+"/"+way, func(t *testing.T) {
					rec := newBackupDisk(t)
					st := openFileStore(t, rec)
					if err := st.Put(t.Context(), key, []byte("data")); err != nil {
						t.Fatal(err)
					}
					if !present {
						if err := st.Delete(t.Context(), key); err != nil {
							t.Fatal(err)
						}
					}
					dir := path.Join("/backup", path.Dir(key.String()))
					if strings.Contains(key.String(), "/f/") && !present {
						// Delete removed the empty base shard and boot directories,
						// so the parent f/ directory owns the absence.
						dir = path.Dir(path.Dir(dir))
					}
					st = openFileStore(t, vfs.NewFault(rec, func(class vfs.Class, name string) error {
						if class == vfs.ClassSync && name == dir {
							return syscall.EIO
						}
						return nil
					}))
					if err := fn(st, key); err == nil || errors.Is(err, objstore.ErrNotFound) || errors.Is(err, objstore.ErrAlreadyExists) {
						t.Errorf("the answer while %s cannot be synced = %v, want an error that tells nothing about the object", dir, err)
					}
				})
			}
		}
	}
}

// dirSyncs counts the syncs of each directory in ops.
func dirSyncs(ops []vfs.Op) map[string]int {
	out := map[string]int{}
	for _, op := range ops {
		if op.Kind == vfs.OpSyncDir {
			out[op.Path]++
		}
	}
	return out
}

// The answers about the many objects of a base cost one sync of their
// directory for each process, and one more after a sync that failed.
func TestFileStoreSyncsADirectoryOnceForManyAnswers(t *testing.T) {
	const objects = 1000
	rec := newBackupDisk(t)
	keys := make([]backupfmt.ObjectKey, objects)
	st := openFileStore(t, rec)
	for i := range keys {
		keys[i] = testBlobKey(t, "meta", strconv.Itoa(i))
		if err := st.Put(t.Context(), keys[i], []byte("data")); err != nil {
			t.Fatal(err)
		}
	}
	dir := "/backup/" + path.Dir(keys[0].String())
	failSync := false
	st = openFileStore(t, vfs.NewFault(rec, func(class vfs.Class, name string) error {
		if failSync && class == vfs.ClassSync && name == dir {
			return syscall.EIO
		}
		return nil
	}))
	check := func(when string, want map[string]int) {
		t.Helper()
		from := len(rec.Ops())
		for _, key := range keys {
			if !storeAnswers["GetRange"](t, st, key) {
				t.Fatalf("%s: the store did not show %s", when, key)
			}
		}
		if got := dirSyncs(rec.Ops()[from:]); !maps.Equal(got, want) {
			t.Errorf("%s: %d answers synced %v, want %v", when, objects, got, want)
		}
	}
	check("after a start", map[string]int{dir: 1})
	check("again", map[string]int{})
	// PutExclusive conflict and Delete of an absent key on a settled directory
	// do not trigger extra syncs of dir.
	from := len(rec.Ops())
	if err := st.PutExclusive(t.Context(), keys[0], []byte("probe")); !errors.Is(err, objstore.ErrAlreadyExists) {
		t.Fatalf("PutExclusive on existing key = %v, want ErrAlreadyExists", err)
	}
	if err := st.Delete(t.Context(), testBlobKey(t, "meta", "missing")); err != nil {
		t.Fatalf("Delete on absent key = %v, want nil", err)
	}
	if got := dirSyncs(rec.Ops()[from:]); got[dir] != 0 {
		t.Errorf("no-op conflict/delete on settled dir synced %s %d times, want 0", dir, got[dir])
	}
	if err := st.Put(t.Context(), keys[0], []byte("data")); err != nil {
		t.Fatal(err)
	}
	check("after a Put", map[string]int{})
	failSync = true
	if err := st.Put(t.Context(), keys[0], []byte("data")); err == nil {
		t.Fatal("a Put whose sync failed returned no error")
	}
	if _, err := st.GetRange(t.Context(), keys[0], 0, 0); err == nil || errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("GetRange while the directory cannot be synced = %v, want an error that is not ErrNotFound", err)
	}
	failSync = false
	check("after a Put whose sync failed", map[string]int{dir: 1})
}

// A restore can read a destination on a file system that cannot sync a
// directory, and that it cannot write to.
func TestOpenReaderWritesNothingAndSyncsNothing(t *testing.T) {
	rec := newBackupDisk(t)
	keys := []backupfmt.ObjectKey{backupfmt.MarkerKey(), testBlobKey(t, "meta", "blob")}
	st := openFileStore(t, rec)
	for _, key := range keys {
		if err := st.Put(t.Context(), key, []byte("data")); err != nil {
			t.Fatal(err)
		}
	}
	r, err := objstore.OpenReader(t.Context(), "file:///backup", objstore.Options{
		FS: vfs.NewFault(rec, func(class vfs.Class, _ string) error {
			if class == vfs.ClassRead {
				return nil
			}
			return syscall.EINVAL
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	for _, key := range keys {
		if data, exists := get(t, r, key); !exists || data != "data" {
			t.Fatalf("the reader showed %s with %q (exists: %t)", key, data, exists)
		}
	}
	page, err := r.ListPage(t.Context(), "", opt.None[objstore.PageCursor](), 0)
	if err != nil || len(page.Objects) != len(keys) {
		t.Fatalf("ListPage = %+v, %v; want %d objects", page, err, len(keys))
	}
	if _, err := r.GetRange(t.Context(), testWalKey(t, "meta", 1, 1), 0, 0); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("GetRange of a missing object = %v, want ErrNotFound", err)
	}
}

// A directory sync that fails with fs.ErrNotExist or fs.ErrExist must return
// an I/O error, never ErrNotFound, ErrAlreadyExists, or nil.
func TestFileStoreSyncErrorIsNeverAnAnswer(t *testing.T) {
	blob, other := testBlobKey(t, "meta", "blob"), testBlobKey(t, "meta", "other")
	missing := testBlobKey(t, "meta", "missing")
	dir := "/backup/" + path.Dir(blob.String())
	seedUpload := func(t *testing.T, rec *vfs.Recording) objstore.MultipartUpload {
		t.Helper()
		up, err := openFileStore(t, rec).StartMultipart(t.Context(), other, 3)
		if err != nil {
			t.Fatal(err)
		}
		return up
	}
	cases := map[string]struct {
		syncDir func(rec *vfs.Recording) (syncPath string, fn func(objstore.Store) error)
		err     error
	}{
		"change: Delete, ENOENT": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return dir, func(s objstore.Store) error { return s.Delete(t.Context(), blob) }
			},
			err: fs.ErrNotExist,
		},
		"change: Delete, EEXIST": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return dir, func(s objstore.Store) error { return s.Delete(t.Context(), blob) }
			},
			err: fs.ErrExist,
		},
		"change: Put, ENOENT": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return dir, func(s objstore.Store) error { return s.Put(t.Context(), blob, []byte("new")) }
			},
			err: fs.ErrNotExist,
		},
		"change: Put, EEXIST": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return dir, func(s objstore.Store) error { return s.Put(t.Context(), blob, []byte("new")) }
			},
			err: fs.ErrExist,
		},
		"change: PutExclusive, ENOENT": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return dir, func(s objstore.Store) error { return s.PutExclusive(t.Context(), other, []byte("new")) }
			},
			err: fs.ErrNotExist,
		},
		"change: PutExclusive, EEXIST": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return dir, func(s objstore.Store) error { return s.PutExclusive(t.Context(), other, []byte("new")) }
			},
			err: fs.ErrExist,
		},
		"conflict: PutExclusive, EEXIST": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return dir, func(s objstore.Store) error { return s.PutExclusive(t.Context(), blob, []byte("new")) }
			},
			err: fs.ErrExist,
		},
		"absent: Delete, EEXIST": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return dir, func(s objstore.Store) error { return s.Delete(t.Context(), missing) }
			},
			err: fs.ErrExist,
		},
		"settle: Get, EEXIST": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return dir, func(s objstore.Store) error { _, err := s.Get(t.Context(), blob); return err }
			},
			err: fs.ErrExist,
		},
		"ensureDir: PutExclusive, EEXIST": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return "/backup/h", func(s objstore.Store) error { return s.PutExclusive(t.Context(), other, []byte("new")) }
			},
			err: fs.ErrExist,
		},
		"tmp: Put, ENOENT": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return "/backup/.tmp", func(s objstore.Store) error { return s.Put(t.Context(), blob, []byte("new")) }
			},
			err: fs.ErrNotExist,
		},
		"tmp: Put, EEXIST": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return "/backup/.tmp", func(s objstore.Store) error { return s.Put(t.Context(), blob, []byte("new")) }
			},
			err: fs.ErrExist,
		},
		"tmp: PutExclusive, ENOENT": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return "/backup/.tmp", func(s objstore.Store) error { return s.PutExclusive(t.Context(), other, []byte("new")) }
			},
			err: fs.ErrNotExist,
		},
		"tmp: PutExclusive, EEXIST": {
			syncDir: func(*vfs.Recording) (string, func(objstore.Store) error) {
				return "/backup/.tmp", func(s objstore.Store) error { return s.PutExclusive(t.Context(), other, []byte("new")) }
			},
			err: fs.ErrExist,
		},
		"tmp: CompleteMultipart, ENOENT": {
			syncDir: func(rec *vfs.Recording) (string, func(objstore.Store) error) {
				up := seedUpload(t, rec)
				part, err := openFileStore(t, rec).UploadPart(t.Context(), up, 1, []byte("new"))
				if err != nil {
					t.Fatal(err)
				}
				return "/backup/.tmp", func(s objstore.Store) error {
					return s.CompleteMultipart(t.Context(), up, []objstore.CompletedPart{part})
				}
			},
			err: fs.ErrNotExist,
		},
		"tmp: CompleteMultipart, EEXIST": {
			syncDir: func(rec *vfs.Recording) (string, func(objstore.Store) error) {
				up := seedUpload(t, rec)
				part, err := openFileStore(t, rec).UploadPart(t.Context(), up, 1, []byte("new"))
				if err != nil {
					t.Fatal(err)
				}
				return "/backup/.tmp", func(s objstore.Store) error {
					return s.CompleteMultipart(t.Context(), up, []objstore.CompletedPart{part})
				}
			},
			err: fs.ErrExist,
		},
		"upload part: UploadPart, ENOENT": {
			syncDir: func(rec *vfs.Recording) (string, func(objstore.Store) error) {
				up := seedUpload(t, rec)
				return path.Join("/backup/.tmp", string(up.UploadID)), func(s objstore.Store) error {
					_, err := s.UploadPart(t.Context(), up, 1, []byte("new"))
					return err
				}
			},
			err: fs.ErrNotExist,
		},
		"upload part: UploadPart, EEXIST": {
			syncDir: func(rec *vfs.Recording) (string, func(objstore.Store) error) {
				up := seedUpload(t, rec)
				return path.Join("/backup/.tmp", string(up.UploadID)), func(s objstore.Store) error {
					_, err := s.UploadPart(t.Context(), up, 1, []byte("new"))
					return err
				}
			},
			err: fs.ErrExist,
		},
		"tmp: AbortIncomplete, ENOENT": {
			syncDir: func(rec *vfs.Recording) (string, func(objstore.Store) error) {
				up := seedUpload(t, rec)
				return "/backup/.tmp", func(s objstore.Store) error {
					return s.AbortIncomplete(t.Context(), objstore.IncompleteUpload{Key: up.Key, UploadID: up.UploadID})
				}
			},
			err: fs.ErrNotExist,
		},
		"tmp: AbortIncomplete, EEXIST": {
			syncDir: func(rec *vfs.Recording) (string, func(objstore.Store) error) {
				up := seedUpload(t, rec)
				return "/backup/.tmp", func(s objstore.Store) error {
					return s.AbortIncomplete(t.Context(), objstore.IncompleteUpload{Key: up.Key, UploadID: up.UploadID})
				}
			},
			err: fs.ErrExist,
		},
	}
	for _, name := range slices.Sorted(maps.Keys(cases)) {
		c := cases[name]
		t.Run(name, func(t *testing.T) {
			rec := newBackupDisk(t)
			if err := openFileStore(t, rec).Put(t.Context(), blob, []byte("data")); err != nil {
				t.Fatal(err)
			}
			syncPath, fn := c.syncDir(rec)
			hit := false
			st := openFileStore(t, vfs.NewFault(rec, func(class vfs.Class, p string) error {
				if class == vfs.ClassSync && p == syncPath {
					hit = true
					return c.err
				}
				return nil
			}))
			err := fn(st)
			if !hit {
				t.Fatalf("the sync fault on %s did not fire", syncPath)
			}
			if _, ok := errors.AsType[*objstore.StoreError](err); !ok ||
				errors.Is(err, objstore.ErrNotFound) ||
				errors.Is(err, objstore.ErrAlreadyExists) ||
				errors.Is(err, context.Canceled) ||
				errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("got %v, want a *StoreError for I/O failure", err)
			}
		})
	}
}

// closeFailFS wraps opened files matching a predicate so Close fails with
// failClose.
type closeFailFS struct {
	vfs.FS
	failClose func(name string) func() error
}

func (f closeFailFS) OpenRoot(dir string) (vfs.Root, error) {
	r, err := f.FS.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return closeFailRoot{Root: r, failClose: f.failClose}, nil
}

type closeFailRoot struct {
	vfs.Root
	failClose func(name string) func() error
}

func (r closeFailRoot) Open(name string) (vfs.File, error) {
	f, err := r.Root.Open(name)
	if err != nil {
		return nil, err
	}
	if fail := r.failClose(name); fail != nil {
		return closeFailFile{File: f, fail: fail}, nil
	}
	return f, nil
}

type closeFailFile struct {
	vfs.File
	fail func() error
}

func (f closeFailFile) Close() error {
	return errors.Join(f.File.Close(), f.fail())
}

// When settling the directory of an opened object fails and closing the file
// fails with fs.ErrNotExist or fs.ErrExist, Get and GetRange return a
// StoreError that matches neither ErrNotFound nor ErrAlreadyExists.
func TestFileStoreCloseErrorAfterFailedSettleIsNeverAnAnswer(t *testing.T) {
	blob := testBlobKey(t, "meta", "blob")
	dir := "/backup/" + path.Dir(blob.String())
	reads := []struct {
		name string
		fn   func(objstore.Store, backupfmt.ObjectKey) error
	}{
		{"Get", func(st objstore.Store, key backupfmt.ObjectKey) error {
			_, err := st.Get(t.Context(), key)
			return err
		}},
		{"GetRange", func(st objstore.Store, key backupfmt.ObjectKey) error {
			_, err := st.GetRange(t.Context(), key, 0, 0)
			return err
		}},
	}
	closeErrs := []struct {
		name string
		err  error
	}{
		{"ENOENT", fs.ErrNotExist},
		{"EEXIST", fs.ErrExist},
	}
	for _, read := range reads {
		for _, ce := range closeErrs {
			t.Run(read.name+"/"+ce.name, func(t *testing.T) {
				rec := newBackupDisk(t)
				if err := openFileStore(t, rec).Put(t.Context(), blob, []byte("data")); err != nil {
					t.Fatal(err)
				}
				syncHit, closeHit := false, false
				faultFS := vfs.NewFault(rec, func(class vfs.Class, p string) error {
					if class == vfs.ClassSync && p == dir {
						syncHit = true
						return syscall.EIO
					}
					return nil
				})
				st := openFileStore(t, closeFailFS{
					FS: faultFS,
					failClose: func(name string) func() error {
						if name != blob.String() {
							return nil
						}
						return func() error {
							closeHit = true
							return ce.err
						}
					},
				})
				err := read.fn(st, blob)
				if !syncHit {
					t.Fatalf("the sync fault on %s did not fire", dir)
				}
				if !closeHit {
					t.Fatalf("the close fault on %s did not fire", blob)
				}
				if _, ok := errors.AsType[*objstore.StoreError](err); !ok ||
					errors.Is(err, objstore.ErrNotFound) ||
					errors.Is(err, objstore.ErrAlreadyExists) ||
					errors.Is(err, context.Canceled) ||
					errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("got %v, want a *StoreError for I/O failure", err)
				}
			})
		}
	}
}

func TestFileStoreRemovesEmptyBaseDirOnDelete(t *testing.T) {
	dest, hist := testDest(t)
	m1, err := backupfmt.FileKey(dest, hist, 1, "meta", 1, sha256.Sum256([]byte("m1")))
	if err != nil {
		t.Fatal(err)
	}
	m2, err := backupfmt.FileKey(dest, hist, 2, "meta", 1, sha256.Sum256([]byte("m2")))
	if err != nil {
		t.Fatal(err)
	}
	filesDir := "/backup/" + strings.TrimSuffix(backupfmt.FilePrefix(dest, hist), "/")
	listBaseDirs := func(t *testing.T, fsys vfs.FS) []string {
		t.Helper()
		dirs, err := fsys.List(filesDir)
		if err != nil {
			t.Fatalf("List(%q): %v", filesDir, err)
		}
		return dirs
	}

	t.Run("removes_empty_dir_and_keeps_non_empty_dir", func(t *testing.T) {
		rec := newBackupDisk(t)
		st := openFileStore(t, rec)
		if err := st.Put(t.Context(), m1, []byte("m1")); err != nil {
			t.Fatal(err)
		}
		if err := st.Delete(t.Context(), m1); err != nil {
			t.Fatal(err)
		}
		if got := listBaseDirs(t, rec); len(got) != 0 {
			t.Fatalf("bases/ subdirs after Delete(m1) = %q, want empty", got)
		}

		// A base directory holding an extra file must stay intact when the
		// manifest is deleted.
		if err := st.Put(t.Context(), m2, []byte("m2")); err != nil {
			t.Fatal(err)
		}
		m2Dir := path.Join("/backup", path.Dir(m2.String()))
		extraPath := path.Join(m2Dir, "keep")
		f, err := rec.Create(extraPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if err := st.Delete(t.Context(), m2); err != nil {
			t.Fatal(err)
		}
		wantDir := path.Base(path.Dir(m2Dir))
		if got := listBaseDirs(t, rec); !slices.Equal(got, []string{wantDir}) {
			t.Fatalf("f/ subdirs with sibling file = %q, want [%q]", got, wantDir)
		}
		if _, err := rec.Stat(extraPath); err != nil {
			t.Fatalf("sibling file %q disappeared: %v", extraPath, err)
		}
	})

	t.Run("list_consistent_after_crash_at_every_op", func(t *testing.T) {
		rec := newBackupDisk(t)
		st := openFileStore(t, rec)
		if err := st.Put(t.Context(), m1, []byte("m1")); err != nil {
			t.Fatal(err)
		}
		if err := st.Put(t.Context(), m2, []byte("m2")); err != nil {
			t.Fatal(err)
		}
		afterPuts := len(rec.Ops())
		if err := st.Delete(t.Context(), m1); err != nil {
			t.Fatal(err)
		}
		ops := rec.Ops()
		m1Dir := path.Join("/backup", path.Dir(m1.String()))
		m1Path := path.Join("/backup", m1.String())
		m1UnlinkSyncedAt := -1
		for i := afterPuts; i < len(ops); i++ {
			if ops[i].Kind == vfs.OpSyncDir && ops[i].Path == m1Dir {
				m1UnlinkSyncedAt = i
				break
			}
		}
		if m1UnlinkSyncedAt < 0 {
			t.Fatalf("did not find sync of %q during Delete(m1)", m1Dir)
		}
		for b := range len(ops) + 1 {
			disk, err := rec.Crash(b, vfs.LoseUnsynced)
			if err != nil {
				t.Fatalf("Crash(%d): %v", b, err)
			}
			r, err := objstore.OpenReader(t.Context(), "file:///backup", objstore.Options{FS: disk})
			if err != nil {
				t.Fatalf("OpenReader at %d: %v", b, err)
			}
			page, err := r.ListPage(t.Context(), "", opt.None[objstore.PageCursor](), 0)
			_ = r.Close()
			if err != nil {
				t.Fatalf("ListPage at boundary %d: %v", b, err)
			}
			if page.NextCursor.IsSome() {
				t.Fatalf("boundary %d: unexpected pagination cursor %v", b, page.NextCursor)
			}
			objs := page.Objects
			_, statErr := disk.Stat(m1Path)
			diskHasM1 := statErr == nil
			listedM1 := slices.ContainsFunc(objs, func(obj objstore.ObjectInfo) bool { return obj.Key == m1 })
			if listedM1 != diskHasM1 {
				t.Fatalf("boundary %d: listedM1=%t diskHasM1=%t (objs=%v)", b, listedM1, diskHasM1, objs)
			}
			if b > m1UnlinkSyncedAt && listedM1 {
				t.Fatalf("boundary %d: m1 reappeared after unlink sync at %d", b, m1UnlinkSyncedAt)
			}
			if b > afterPuts {
				listedM2 := slices.ContainsFunc(objs, func(obj objstore.ObjectInfo) bool { return obj.Key == m2 })
				if !listedM2 {
					t.Fatalf("boundary %d: durable m2 missing from List: %v", b, objs)
				}
			}
		}
		disk, err := rec.Crash(len(ops), vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		wantDir := path.Base(path.Dir(path.Dir(m2.String())))
		if got := listBaseDirs(t, disk); !slices.Equal(got, []string{wantDir}) {
			t.Fatalf("f/ subdirs after final crash = %q, want [%q]", got, wantDir)
		}
	})

	t.Run("bases_sync_error_fails_delete_and_recovers_on_retry", func(t *testing.T) {
		for _, mode := range []string{"retry_delete_same_store", "retry_delete_after_crash", "retry_put_after_fault"} {
			t.Run(mode, func(t *testing.T) {
				rec := newBackupDisk(t)
				failBasesSync := false
				hit := false
				st := openFileStore(t, vfs.NewFault(rec, func(class vfs.Class, name string) error {
					if failBasesSync && class == vfs.ClassSync && name == filesDir {
						hit = true
						return syscall.EIO
					}
					return nil
				}))
				if err := st.Put(t.Context(), m1, []byte("m1")); err != nil {
					t.Fatal(err)
				}
				// A running store has settled bases/ before a Delete.
				if _, err := st.List(t.Context(), ""); err != nil {
					t.Fatal(err)
				}
				failBasesSync = true
				for _, attempt := range []string{"Delete", "second Delete"} {
					hit = false
					err := st.Delete(t.Context(), m1)
					if !hit {
						t.Fatalf("%s: sync fault on %q did not fire, err = %v", attempt, filesDir, err)
					}
					if _, ok := errors.AsType[*objstore.StoreError](err); !ok ||
						errors.Is(err, objstore.ErrNotFound) ||
						errors.Is(err, objstore.ErrAlreadyExists) {
						t.Fatalf("%s with bases sync failure = %v, want *StoreError for I/O failure", attempt, err)
					}
				}
				failBasesSync = false
				switch mode {
				case "retry_delete_same_store":
					if err := st.Delete(t.Context(), m1); err != nil {
						t.Fatalf("retry Delete: %v", err)
					}
					if got := listBaseDirs(t, rec); len(got) != 0 {
						t.Fatalf("bases/ subdirs after retry Delete = %q, want empty", got)
					}
					disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
					if err != nil {
						t.Fatal(err)
					}
					if got := listBaseDirs(t, disk); len(got) != 0 {
						t.Fatalf("bases/ subdirs after crash = %q, want empty", got)
					}
				case "retry_delete_after_crash":
					disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
					if err != nil {
						t.Fatal(err)
					}
					// The unlink of manifest.pb was already durable, while the
					// directory removal was lost.
					if _, exists := get(t, openFileStore(t, disk), m1); exists {
						t.Fatalf("manifest m1 reappeared after crash")
					}
					reopened := openFileStore(t, disk)
					if err := reopened.Delete(t.Context(), m1); err != nil {
						t.Fatalf("Delete after crash: %v", err)
					}
					if got := listBaseDirs(t, disk); len(got) != 0 {
						t.Fatalf("bases/ subdirs after post-crash Delete = %q, want empty", got)
					}
				case "retry_put_after_fault":
					if err := st.Put(t.Context(), m1, []byte("recreated")); err != nil {
						t.Fatalf("retry Put: %v", err)
					}
					if data, exists := afterPowerLoss(t, rec, m1); !exists || data != "recreated" {
						t.Fatalf("after power loss: exists=%t data=%q, want true, %q", exists, data, "recreated")
					}
				}
			})
		}
	})
}
