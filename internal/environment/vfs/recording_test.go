//go:build osmiatest

package vfs_test

import (
	"bytes"
	"encoding/json/v2"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func init() {
	disks = append(disks,
		disk{"recording", func(t *testing.T) (vfs.FS, string) {
			r := vfs.NewRecording(vfs.NewMem())
			must(t, vfs.MkdirAll(r, "/test/dir"))
			return r, "/test/dir"
		}},
		disk{"fault", func(t *testing.T) (vfs.FS, string) {
			f := vfs.NewFault(vfs.NewMem(), func(vfs.Class, string) error { return nil })
			must(t, vfs.MkdirAll(f, "/test/dir"))
			return f, "/test/dir"
		}},
	)
}

// crash returns the disk that a crash of r at the boundary leaves.
func crash(t *testing.T, r *vfs.Recording, boundary int, c vfs.Crash) *vfs.Mem {
	t.Helper()
	m, err := r.Crash(boundary, c)
	must(t, err)
	return m
}

// now returns the boundary of r after its last operation.
func now(r *vfs.Recording) int { return len(r.Ops()) }

// tree returns each file and each directory of the disk, by its path. The
// value of a file is its data. The value of a directory is "dir".
func tree(t *testing.T, fsys vfs.FS) map[string]string {
	t.Helper()
	got := map[string]string{}
	var walk func(dir string)
	walk = func(dir string) {
		names, err := fsys.List(dir)
		must(t, err)
		for _, n := range names {
			p := filepath.Join(dir, n)
			info, err := fsys.Stat(p)
			must(t, err)
			if info.IsDir() {
				got[p] = "dir"
				walk(p)
				continue
			}
			got[p] = readFile(t, fsys, p)
		}
	}
	walk("/")
	return got
}

// treeString returns the tree in a form to print.
func treeString(tree map[string]string) string {
	var b strings.Builder
	for _, p := range slices.Sorted(maps.Keys(tree)) {
		fmt.Fprintf(&b, "%s=%q ", p, tree[p])
	}
	return b.String()
}

func wantTree(t *testing.T, what string, fsys vfs.FS, want map[string]string) {
	t.Helper()
	if got := tree(t, fsys); !maps.Equal(got, want) {
		t.Errorf("%s: disk = %s, want %s", what, treeString(got), treeString(want))
	}
}

func TestRecordingLosesUnsyncedWrites(t *testing.T) {
	r := vfs.NewRecording(vfs.NewMem())
	f, err := r.Create("/f")
	must(t, err)
	syncDir(t, r, "/")
	_, err = f.Write([]byte("abc"))
	must(t, err)
	must(t, f.Sync())
	synced := now(r)
	_, err = f.Write([]byte("def"))
	must(t, err)
	must(t, f.Truncate(5))
	unsynced := now(r)

	wantTree(t, "power loss after the sync", crash(t, r, synced, vfs.LoseUnsynced), map[string]string{"/f": "abc"})
	wantTree(t, "power loss after the unsynced write and truncate", crash(t, r, unsynced, vfs.LoseUnsynced), map[string]string{"/f": "abc"})
	wantTree(t, "process crash after the unsynced write and truncate", crash(t, r, unsynced, vfs.KeepUnsynced), map[string]string{"/f": "abcde"})

	must(t, f.Sync())
	closeFile(t, f)
	wantTree(t, "power loss after the second sync", crash(t, r, now(r), vfs.LoseUnsynced), map[string]string{"/f": "abcde"})
}

// TestRecordingGoesOnFromABoundary stops a process at a boundary while the
// operating system runs on. The next process sees each operation before the
// boundary. A loss of power takes away those that no sync covers, also when
// the next process syncs something else.
func TestRecordingGoesOnFromABoundary(t *testing.T) {
	r := vfs.NewRecording(vfs.NewMem())
	writeFile(t, r, "/f", "abc", false)
	stop := now(r)
	writeFile(t, r, "/after", "after", false)

	next, err := r.At(stop)
	must(t, err)
	wantTree(t, "the disk of the next process", next, map[string]string{"/f": "abc"})
	syncDir(t, next, "/")
	wantTree(t, "power loss after the sync of the directory", crash(t, next, now(next), vfs.LoseUnsynced), map[string]string{"/f": ""})
	f, err := next.OpenReadWrite("/f")
	must(t, err)
	must(t, f.Sync())
	closeFile(t, f)
	writeFile(t, next, "/g", "g", true)
	syncDir(t, next, "/")
	wantTree(t, "power loss after the sync of the files", crash(t, next, now(next), vfs.LoseUnsynced), map[string]string{"/f": "abc", "/g": "g"})
	wantTree(t, "the first disk", r, map[string]string{"/f": "abc", "/after": "after"})

	if _, err := r.At(now(r) + 1); err == nil {
		t.Error("At after the last boundary returned no error")
	}
}

// TestRecordingLosesWritesBeforeAFailedSync fails the sync of a file. No later
// sync makes the writes before it durable. The same data, written again, is
// durable after a sync.
func TestRecordingLosesWritesBeforeAFailedSync(t *testing.T) {
	r := vfs.NewRecording(vfs.NewMem())
	writeFile(t, r, "/f", "abc", true)
	syncDir(t, r, "/")
	f, err := r.OpenReadWrite("/f")
	must(t, err)
	_, err = f.WriteAt([]byte("def"), 3)
	must(t, err)
	must(t, r.FailSync("/f"))
	must(t, f.Sync())
	wantTree(t, "the disk after the failed sync", r, map[string]string{"/f": "abcdef"})
	wantTree(t, "power loss after a second sync", crash(t, r, now(r), vfs.LoseUnsynced), map[string]string{"/f": "abc"})

	_, err = f.WriteAt([]byte("def"), 3)
	must(t, err)
	must(t, f.Sync())
	closeFile(t, f)
	wantTree(t, "power loss after a second write and its sync", crash(t, r, now(r), vfs.LoseUnsynced), map[string]string{"/f": "abcdef"})

	if err := r.FailSync("/"); err == nil {
		t.Error("FailSync of a directory returned no error")
	}
	if err := r.FailSync("/missing"); err == nil {
		t.Error("FailSync of a missing file returned no error")
	}
}

func TestRecordingTearsWrites(t *testing.T) {
	r := vfs.NewRecording(vfs.NewMem())
	writeFile(t, r, "/f", "aaaaaaaa", true)
	syncDir(t, r, "/")
	f, err := r.OpenReadWrite("/f")
	must(t, err)
	_, err = f.Write([]byte("bbbbbbbbbb"))
	must(t, err)
	closeFile(t, f)
	tear := func(n int) vfs.Crash {
		return func(_ int, op vfs.Op) vfs.Fate {
			if op.Kind == vfs.OpWrite {
				return vfs.Fate{Keep: true, Torn: n}
			}
			return vfs.Fate{}
		}
	}
	wantTree(t, "a write torn after 3 bytes", crash(t, r, now(r), tear(3)), map[string]string{"/f": "bbbaaaaa"})
	wantTree(t, "a write torn after 9 bytes", crash(t, r, now(r), tear(9)), map[string]string{"/f": "bbbbbbbbb"})
}

func TestRecordingLosesCreationsBeforeADirectorySync(t *testing.T) {
	r := vfs.NewRecording(vfs.NewMem())
	must(t, r.Mkdir("/d"))
	syncDir(t, r, "/")
	must(t, r.Mkdir("/d/sub"))
	writeFile(t, r, "/d/f", "data", true)
	must(t, r.Link("/d/f", "/d/g"))
	lost := now(r)
	syncDir(t, r, "/d")
	kept := now(r)

	wantTree(t, "power loss before the sync of /d", crash(t, r, lost, vfs.LoseUnsynced), map[string]string{"/d": "dir"})
	wantTree(t, "process crash before the sync of /d", crash(t, r, lost, vfs.KeepUnsynced), map[string]string{
		"/d": "dir", "/d/sub": "dir", "/d/f": "data", "/d/g": "data",
	})
	wantTree(t, "power loss after the sync of /d", crash(t, r, kept, vfs.LoseUnsynced), map[string]string{
		"/d": "dir", "/d/sub": "dir", "/d/f": "data", "/d/g": "data",
	})

	// A removal is a change of a name too.
	must(t, r.Remove("/d/g"))
	wantTree(t, "power loss before the sync of a removal", crash(t, r, now(r), vfs.LoseUnsynced), map[string]string{
		"/d": "dir", "/d/sub": "dir", "/d/f": "data", "/d/g": "data",
	})
}

func TestRecordingLosesRenamesBeforeADirectorySync(t *testing.T) {
	r := vfs.NewRecording(vfs.NewMem())
	writeFile(t, r, "/meta", "old", true)
	writeFile(t, r, "/meta.tmp", "new", true)
	syncDir(t, r, "/")
	must(t, r.Rename("/meta.tmp", "/meta"))
	renamed := now(r)
	syncDir(t, r, "/")

	wantTree(t, "power loss before the sync of the directory", crash(t, r, renamed, vfs.LoseUnsynced), map[string]string{"/meta": "old", "/meta.tmp": "new"})
	wantTree(t, "process crash before the sync of the directory", crash(t, r, renamed, vfs.KeepUnsynced), map[string]string{"/meta": "new"})
	wantTree(t, "power loss after the sync of the directory", crash(t, r, now(r), vfs.LoseUnsynced), map[string]string{"/meta": "new"})
}

func TestRecordingMakesEachNameOfARenameDurableInItsOwnDirectory(t *testing.T) {
	r := vfs.NewRecording(vfs.NewMem())
	must(t, r.Mkdir("/a"))
	must(t, r.Mkdir("/b"))
	writeFile(t, r, "/a/f", "f", true)
	syncDir(t, r, "/a")
	syncDir(t, r, "/")
	must(t, r.Rename("/a/f", "/b/f"))
	syncDir(t, r, "/b")
	wantTree(t, "power loss after the sync of only the new directory", crash(t, r, now(r), vfs.LoseUnsynced), map[string]string{
		"/a": "dir", "/b": "dir", "/a/f": "f", "/b/f": "f",
	})
	syncDir(t, r, "/a")
	wantTree(t, "power loss after the sync of both directories", crash(t, r, now(r), vfs.LoseUnsynced), map[string]string{
		"/a": "dir", "/b": "dir", "/b/f": "f",
	})
}

// replaceAtomically replaces the data of the file at name with data: it
// writes a temporary file, syncs it, renames it over name, and syncs the
// directory. It skips the sync of the file when syncFile is false.
func replaceAtomically(t *testing.T, fsys vfs.FS, name, data string, syncFile bool) {
	t.Helper()
	writeFile(t, fsys, name+".tmp", data, syncFile)
	must(t, fsys.Rename(name+".tmp", name))
	syncDir(t, fsys, filepath.Dir(name))
}

func TestRecordingRebuildsTheDiskAtEveryBoundary(t *testing.T) {
	start := vfs.NewMem()
	writeFile(t, start, "/meta", "old", false)
	r := vfs.NewRecording(start)
	replaceAtomically(t, r, "/meta", "new", true)

	var kinds []vfs.OpKind
	for _, op := range r.Ops() {
		kinds = append(kinds, op.Kind)
	}
	if want := []vfs.OpKind{vfs.OpCreate, vfs.OpWrite, vfs.OpSync, vfs.OpRename, vfs.OpSyncDir}; !slices.Equal(kinds, want) {
		t.Fatalf("recording = %v, want %v", r.Ops(), want)
	}
	for b := 0; b <= now(r); b++ {
		for name, c := range map[string]vfs.Crash{"power loss": vfs.LoseUnsynced, "process crash": vfs.KeepUnsynced} {
			got := readFile(t, crash(t, r, b, c), "/meta")
			if got != "old" && got != "new" {
				t.Errorf("%s at boundary %d: /meta = %q, want the old or the new data", name, b, got)
			}
		}
	}
	if got := readFile(t, crash(t, r, now(r), vfs.LoseUnsynced), "/meta"); got != "new" {
		t.Errorf("power loss after the last sync: /meta = %q, want %q", got, "new")
	}

	// Without the sync of the file, the rename can reach the disk before the
	// data does.
	r = vfs.NewRecording(start)
	replaceAtomically(t, r, "/meta", "new", false)
	if got := readFile(t, crash(t, r, now(r), vfs.LoseUnsynced), "/meta"); got != "" {
		t.Errorf("power loss after a rename of an unsynced file: /meta = %q, want empty", got)
	}
}

func TestRecordingAsksTheCrashOnlyAboutOperationsThatWereNotDurable(t *testing.T) {
	r := vfs.NewRecording(vfs.NewMem())
	writeFile(t, r, "/f", "durable", true) // 0 create, 1 write, 2 sync
	syncDir(t, r, "/")                     // 3 syncdir
	writeFile(t, r, "/g", "lost", false)   // 4 create, 5 write
	f, err := r.OpenReadWrite("/f")
	must(t, err)
	must(t, f.Truncate(1)) // 6 truncate
	must(t, f.Sync())      // 7 sync
	closeFile(t, f)
	var asked []int
	crash(t, r, now(r), func(i int, op vfs.Op) vfs.Fate {
		asked = append(asked, i)
		return vfs.Fate{}
	})
	if want := []int{4, 5}; !slices.Equal(asked, want) {
		t.Errorf("the crash was asked about the operations %v, want %v", asked, want)
	}
}

func TestRecordingKeepsTheDiskNowWhenACrashKeepsEverything(t *testing.T) {
	start := vfs.NewMem()
	writeFile(t, start, "/start", "start", false)
	r := vfs.NewRecording(start)
	must(t, vfs.MkdirAll(r, "/a/b"))
	writeFile(t, r, "/a/b/f", "0123456789", false)
	must(t, r.Link("/a/b/f", "/a/g"))
	f, err := r.OpenReadWrite("/a/g")
	must(t, err)
	_, err = f.WriteAt([]byte("xy"), 12)
	must(t, err)
	must(t, f.Truncate(13))
	closeFile(t, f)
	must(t, r.Rename("/a/b", "/c"))
	must(t, r.Remove("/start"))
	writeFile(t, r, "/start", "again", false)
	l, err := r.Lock("/LOCK")
	must(t, err)

	wantTree(t, "the last boundary", crash(t, r, now(r), vfs.KeepUnsynced), tree(t, r))
	wantTree(t, "the first boundary", crash(t, r, 0, vfs.LoseUnsynced), map[string]string{"/start": "start"})
	if n := len(r.Ops()); n == 0 {
		t.Fatal("the recording is empty")
	}

	// The disk after a crash has no locks.
	m := crash(t, r, now(r), vfs.KeepUnsynced)
	l2, err := m.Lock("/LOCK")
	must(t, err)
	closeFile(t, l2)
	closeFile(t, l)
}

func TestRecordingStartsFromACopy(t *testing.T) {
	start := vfs.NewMem()
	writeFile(t, start, "/f", "start", false)
	r := vfs.NewRecording(start)
	writeFile(t, start, "/g", "later", false)
	writeFile(t, r, "/h", "recorded", false)
	wantTree(t, "the start", start, map[string]string{"/f": "start", "/g": "later"})
	wantTree(t, "the recording", r, map[string]string{"/f": "start", "/h": "recorded"})
	wantTree(t, "power loss", crash(t, r, now(r), vfs.LoseUnsynced), map[string]string{"/f": "start"})
}

func TestRecordingRejectsABoundaryOrAFateThatDoesNotFit(t *testing.T) {
	r := vfs.NewRecording(vfs.NewMem())
	writeFile(t, r, "/f", "data", false)
	for _, b := range []int{-1, now(r) + 1} {
		_, err := r.Crash(b, vfs.LoseUnsynced)
		fails(t, fmt.Sprintf("Crash at boundary %d", b), err)
	}
	for name, fate := range map[string]vfs.Fate{
		"a torn write that is lost":    {Torn: 2},
		"a write torn after all bytes": {Keep: true, Torn: 4},
		"a write torn after -1 bytes":  {Keep: true, Torn: -1},
	} {
		_, err := r.Crash(now(r), func(_ int, op vfs.Op) vfs.Fate {
			if op.Kind == vfs.OpWrite {
				return fate
			}
			return vfs.Fate{}
		})
		fails(t, name, err)
	}
	_, err := r.Crash(now(r), func(int, vfs.Op) vfs.Fate { return vfs.Fate{Keep: true, Torn: 1} })
	fails(t, "a torn creation", err)
}

// TestRecordingFromItsJSONGivesTheSameCrashes writes a Recording with each
// kind of operation as JSON, and reads it into a new Recording. The new one
// has the same operations, and rebuilds the same disk for each crash at each
// boundary.
func TestRecordingFromItsJSONGivesTheSameCrashes(t *testing.T) {
	start := vfs.NewMem()
	writeFile(t, start, "/start", "start", false)
	must(t, vfs.MkdirAll(start, "/a"))
	must(t, start.Link("/start", "/a/second"))
	r := vfs.NewRecording(start)
	must(t, vfs.MkdirAll(r, "/a/b"))
	writeFile(t, r, "/a/b/f", "0123456789", true)
	syncDir(t, r, "/a/b")
	must(t, r.Link("/a/b/f", "/a/g"))
	f, err := r.OpenReadWrite("/a/g")
	must(t, err)
	_, err = f.WriteAt([]byte("xy"), 12)
	must(t, err)
	must(t, f.Truncate(13))
	must(t, r.FailSync("/a/g"))
	closeFile(t, f)
	// A write through one name of the file of the start changes its other
	// name too.
	f, err = r.OpenReadWrite("/a/second")
	must(t, err)
	_, err = f.WriteAt([]byte("S"), 0)
	must(t, err)
	must(t, f.Sync())
	closeFile(t, f)
	must(t, r.Rename("/a/b", "/c"))
	must(t, r.Remove("/start"))
	writeFile(t, r, "/start", "again", false)

	data, err := json.Marshal(r)
	must(t, err)
	var again vfs.Recording
	must(t, json.Unmarshal(data, &again))

	describe := func(ops []vfs.Op) []string {
		var out []string
		for _, op := range ops {
			out = append(out, fmt.Sprintf("%s %q", op, op.Data))
		}
		return out
	}
	if got, want := describe(again.Ops()), describe(r.Ops()); !slices.Equal(got, want) {
		t.Fatalf("the Recording from the JSON has the operations\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	kinds := map[vfs.OpKind]bool{}
	for _, op := range r.Ops() {
		kinds[op.Kind] = true
	}
	if len(kinds) != 10 {
		t.Fatalf("the recording has %d kinds of operations, want each of the 10 kinds", len(kinds))
	}
	tearAll := func(_ int, op vfs.Op) vfs.Fate {
		if op.Kind == vfs.OpWrite && len(op.Data) > 1 {
			return vfs.Fate{Keep: true, Torn: 1}
		}
		return vfs.Fate{Keep: true}
	}
	for b := 0; b <= now(r); b++ {
		for name, c := range map[string]vfs.Crash{"power loss": vfs.LoseUnsynced, "process crash": vfs.KeepUnsynced, "torn writes": tearAll} {
			wantTree(t, fmt.Sprintf("%s at boundary %d of the Recording from the JSON", name, b), crash(t, &again, b, c), tree(t, crash(t, r, b, c)))
		}
	}
	wantTree(t, "the disk of the Recording from the JSON", &again, tree(t, r))

	// The same Recording gives the same bytes, and so does the one from the
	// JSON.
	for what, rec := range map[string]*vfs.Recording{"the Recording": r, "the Recording from the JSON": &again} {
		got, err := json.Marshal(rec)
		must(t, err)
		if !bytes.Equal(got, data) {
			t.Errorf("the JSON of %s differs from the first JSON:\n%s\nwant\n%s", what, got, data)
		}
	}

	// A disk from a crash of the Recording from the JSON gives a new file a
	// number that no file of the disk has. A second recording, on that disk,
	// tells its files by their numbers.
	disk := crash(t, &again, now(r), vfs.KeepUnsynced)
	want := tree(t, disk)
	second := vfs.NewRecording(disk)
	writeFile(t, second, "/fresh", "fresh", true)
	syncDir(t, second, "/")
	want["/fresh"] = "fresh"
	wantTree(t, "a crash of a recording on a disk of the Recording from the JSON", crash(t, second, now(second), vfs.LoseUnsynced), want)

	// The Recording from the JSON records what comes after.
	writeFile(t, &again, "/later", "later", false)
	if got := now(&again); got != now(r)+2 {
		t.Errorf("after a new file, the Recording from the JSON has %d operations, want %d", got, now(r)+2)
	}
	wantTree(t, "a crash before the new file", crash(t, &again, now(r), vfs.KeepUnsynced), tree(t, r))
}

func TestCrasherMatchesRecordingCrash(t *testing.T) {
	start := vfs.NewMem()
	writeFile(t, start, "/pre", "initial-data", false)
	writeFile(t, start, "/wipe", "to-be-truncated", false)
	must(t, vfs.MkdirAll(start, "/d1"))
	must(t, vfs.MkdirAll(start, "/d2"))
	r := vfs.NewRecording(start)

	// Pre-existing file modified and synced, and another truncated to empty and synced.
	pf, err := r.OpenReadWrite("/pre")
	must(t, err)
	_, err = pf.WriteAt([]byte("NEW!"), 0)
	must(t, err)
	must(t, pf.Sync())
	closeFile(t, pf)

	wf, err := r.OpenReadWrite("/wipe")
	must(t, err)
	must(t, wf.Truncate(0))
	must(t, wf.Sync())
	closeFile(t, wf)

	// File synced at an exact checkpoint stride index (256), later overwritten
	// in place without a sync so mutations to either the `< k` skip boundary or
	// the shared checkpoint snapshot copy-on-write flag fail immediately.
	sf, err := r.Create("/at_stride")
	must(t, err)
	_, err = sf.WriteAt([]byte("stride-00000"), 0)
	must(t, err)
	must(t, sf.Sync())

	// File created without syncing /d1, then written and synced across many ops.
	uf, err := r.Create("/d1/unsynced")
	must(t, err)
	for i := 0; now(r) < 255; i++ {
		_, err = uf.WriteAt([]byte(fmt.Sprintf("%04d", i)), int64(i*4))
		must(t, err)
		if i%10 == 0 && now(r) < 254 {
			must(t, uf.Sync())
		}
	}
	_, err = sf.WriteAt([]byte("stride-sync!"), 0)
	must(t, err)
	must(t, sf.Sync())
	if got := now(r); got != 257 {
		t.Fatalf("expected sync at exact op index 256 (len=257), got len=%d", got)
	}
	must(t, uf.Truncate(800))
	must(t, uf.Sync())
	closeFile(t, uf)

	// Second file written with interleaved dir ops, link, rename, and remove.
	f2, err := r.Create("/d1/f2")
	must(t, err)
	for i := range 300 {
		_, err = f2.WriteAt([]byte(fmt.Sprintf("b%03d", i)), int64(i*4))
		must(t, err)
		if i == 100 {
			must(t, f2.Sync())
		}
	}
	closeFile(t, f2)
	must(t, r.Link("/d1/f2", "/d2/f2-link"))
	syncDir(t, r, "/d2")
	must(t, r.Rename("/d1/f2", "/d2/f2-moved"))
	must(t, r.Remove("/d2/f2-link"))
	syncDir(t, r, "/d1")

	// In-place overwrite of /at_stride after its last sync (it is captured in
	// later checkpoint snapshots, so an unshared snapshot corrupts LoseUnsynced).
	_, err = sf.WriteAt([]byte("OVERWRITTEN!"), 0)
	must(t, err)
	closeFile(t, sf)

	n := now(r)
	if n < 512 {
		t.Fatalf("expected >= 512 ops to exercise Crasher checkpoints, got %d", n)
	}
	ops := r.Ops()
	stride := max(256, (n+31)/32)
	if stride >= n || ops[stride-1].Kind != vfs.OpWrite || ops[stride].Kind != vfs.OpSync {
		t.Fatalf("expected OpWrite at %d and OpSync at stride %d, got %v and %v (n=%d)", stride-1, stride, ops[stride-1].Kind, ops[stride].Kind, n)
	}
	c := r.NewCrasher()
	baseWant := map[string]string{
		"/pre":  "initial-data",
		"/wipe": "to-be-truncated",
		"/d1":   "dir",
		"/d2":   "dir",
	}
	checkBase := func(phase string) {
		t.Helper()
		wantTree(t, phase+" r.Crash(0, lose)", crash(t, r, 0, vfs.LoseUnsynced), baseWant)
		got, err := c.Crash(0, vfs.LoseUnsynced)
		must(t, err)
		wantTree(t, phase+" c.Crash(0, lose)", got, baseWant)
	}
	checkBase("after NewCrasher")
	// Append after NewCrasher to verify snapshot isolation.
	writeFile(t, r, "/after", "ignored", true)

	for _, b := range []int{-1, n + 1} {
		if _, err := c.Crash(b, vfs.LoseUnsynced); err == nil {
			t.Errorf("Crasher.Crash(%d) succeeded, want error", b)
		}
	}
	fates := map[string]vfs.Crash{
		"lose": vfs.LoseUnsynced,
		"keep": vfs.KeepUnsynced,
		"tear": func(_ int, op vfs.Op) vfs.Fate {
			if op.Kind == vfs.OpWrite && len(op.Data) > 1 {
				return vfs.Fate{Keep: true, Torn: len(op.Data) / 2}
			}
			return vfs.Fate{}
		},
		"alt": func(i int, op vfs.Op) vfs.Fate {
			if i%2 == 0 {
				return vfs.Fate{Keep: true}
			}
			if op.Kind == vfs.OpWrite && len(op.Data) > 2 {
				return vfs.Fate{Keep: true, Torn: 1}
			}
			return vfs.Fate{}
		},
	}
	fateOrder := []string{"keep", "lose", "tear", "alt"}
	type checkJob struct {
		b    int
		name string
		want map[string]string
	}
	var jobs []checkJob
	for b := 0; b <= n; b++ {
		if b != 0 && b != n && b%17 != 0 && b != stride-1 && b != stride && b != stride+1 && b != 2*stride-1 && b != 2*stride && b != 2*stride+1 {
			continue
		}
		for _, name := range fateOrder {
			fn := fates[name]
			want, err := r.Crash(b, fn)
			if err != nil {
				t.Fatalf("r.Crash(%d, %s): %v", b, name, err)
			}
			wantMap := tree(t, want)
			got, err := c.Crash(b, fn)
			if err != nil {
				t.Fatalf("c.Crash(%d, %s): %v", b, name, err)
			}
			wantTree(t, fmt.Sprintf("b=%d fate=%s", b, name), got, wantMap)
			if b == stride || b == stride+1 || b == 2*stride || b == n {
				jobs = append(jobs, checkJob{b: b, name: name, want: wantMap})
			}
		}
	}
	// Repeated and concurrent Crash calls on the same Crasher must preserve
	// shared checkpoint snapshots and match the reference trees.
	for repeat := range 2 {
		for _, job := range jobs {
			got, err := c.Crash(job.b, fates[job.name])
			if err != nil {
				t.Fatalf("repeat %d c.Crash(%d, %s): %v", repeat, job.b, job.name, err)
			}
			wantTree(t, fmt.Sprintf("repeat=%d b=%d fate=%s", repeat, job.b, job.name), got, job.want)
		}
	}
	if err := testworkers.EachOn(4, len(jobs)*4, func(i int) error {
		job := jobs[i%len(jobs)]
		got, err := c.Crash(job.b, fates[job.name])
		if err != nil {
			return fmt.Errorf("concurrent c.Crash(%d, %s): %w", job.b, job.name, err)
		}
		if gotMap := tree(t, got); !maps.Equal(gotMap, job.want) {
			return fmt.Errorf("concurrent b=%d fate=%s: disk = %s, want %s", job.b, job.name, treeString(gotMap), treeString(job.want))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	checkBase("after crash replays")
}

// TestCrasherMatchesRecordingCrashAfterAFailedSync records enough operations
// for the checkpoints of a Crasher. The write before the failed sync is not
// durable, and the write over it is. A disk that keeps every write keeps them
// in the order of the recording.
func TestCrasherMatchesRecordingCrashAfterAFailedSync(t *testing.T) {
	r := vfs.NewRecording(vfs.NewMem())
	f, err := r.Create("/f")
	must(t, err)
	syncDir(t, r, "/")
	_, err = f.WriteAt([]byte("lost"), 0)
	must(t, err)
	must(t, r.FailSync("/f"))
	_, err = f.WriteAt([]byte("kept"), 0)
	must(t, err)
	for i := 0; now(r) < 600; i++ {
		_, err = f.WriteAt(fmt.Appendf(nil, "%04d", i), 4)
		must(t, err)
		must(t, f.Sync())
	}
	closeFile(t, f)
	c := r.NewCrasher()
	for name, fate := range map[string]vfs.Crash{"power loss": vfs.LoseUnsynced, "process crash": vfs.KeepUnsynced} {
		for b := 0; b <= now(r); b += 50 {
			got, err := c.Crash(b, fate)
			must(t, err)
			wantTree(t, fmt.Sprintf("%s at boundary %d", name, b), got, tree(t, crash(t, r, b, fate)))
		}
	}
}

func TestRecordingRejectsJSONThatIsNotARecording(t *testing.T) {
	for name, tc := range map[string]struct{ data, want string }{
		"a root that is not a number":      {`{"root":"one"}`, "read a recording"},
		"two nodes with one number":        {`{"root":1,"nodes":[{"id":1,"dir":true},{"id":1,"dir":true}]}`, "two nodes with the number 1"},
		"a file with names":                {`{"root":1,"nodes":[{"id":1,"dir":true},{"id":2,"entries":{"f":1}}]}`, "the node 2 is a file, and it has names"},
		"a name of a node that is missing": {`{"root":1,"nodes":[{"id":1,"dir":true,"entries":{"f":7}}]}`, `the name "f" in the directory 1 holds the node 7`},
		"no root":                          {`{"root":3,"nodes":[{"id":1,"dir":true}]}`, "the root 3 is not a directory"},
		"a root that is a file":            {`{"root":1,"nodes":[{"id":1}]}`, "the root 1 is not a directory"},
		"an operation of an unknown kind":  {`{"root":1,"nodes":[{"id":1,"dir":true}],"ops":[{"kind":"chmod","path":"/f","node":2}]}`, `operation 0 has the unknown kind "chmod"`},
		"a write at an offset less than 0": {`{"root":1,"nodes":[{"id":1,"dir":true}],"ops":[{"kind":"write","path":"/f","node":2,"offset":-1,"data":"AA=="}]}`, "operation 0 has the offset -1"},
	} {
		t.Run(name, func(t *testing.T) {
			var r vfs.Recording
			err := json.Unmarshal([]byte(tc.data), &r)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Unmarshal = %v, want an error with %q", err, tc.want)
			}
		})
	}
}
