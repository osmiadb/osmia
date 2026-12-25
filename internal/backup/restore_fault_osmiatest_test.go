//go:build osmiatest

package backup

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

func TestRestoreCleansStagingOnInjectedFaultAndBlocksSymlinkEscape(t *testing.T) {
	ctx := t.Context()
	dbID, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000077")
	if err != nil {
		t.Fatal(err)
	}
	sm := makeShardMap(2, 1)
	tBase := backupfmt.UnixNanos(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	tSafe := tBase + backupfmt.UnixNanos(10*time.Second)

	store := objstore.NewMem()
	populateArchive(t, store, dbID, sm, nil, nil, tBase, tSafe)

	for _, failAt := range []vfs.Class{vfs.ClassWrite, vfs.ClassSync} {
		t.Run("fault_"+string(failAt), func(t *testing.T) {
			parent := t.TempDir()
			hit := false
			faulted := vfs.NewFault(vfs.OS{}, func(class vfs.Class, p string) error {
				if !hit && class == failAt && strings.Contains(p, ".osmia-restore-") && strings.Contains(p, "shards") {
					hit = true
					return errors.New("injected restore I/O fault")
				}
				return nil
			})
			dst := filepath.Join(parent, "restored")
			if _, err := Restore(ctx, RestoreOptions{FS: faulted, Store: store, DataDir: dst}); err == nil {
				t.Fatalf("expected failure on injected %s fault", failAt)
			}
			if !hit {
				t.Fatalf("injected %s fault was never reached", failAt)
			}
			if _, err := os.Stat(dst); err == nil {
				t.Fatalf("target %s exists after failed restore", dst)
			}
			entries, err := os.ReadDir(parent)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 0 {
				t.Fatalf("leftover entries in %s after failed restore: %v", parent, entries)
			}
		})
	}

	t.Run("confined_root_blocks_escaping_symlink", func(t *testing.T) {
		stage := t.TempDir()
		outside := t.TempDir()
		if err := os.Symlink(outside, filepath.Join(stage, "link")); err != nil {
			t.Fatal(err)
		}
		root, err := vfs.OpenRoot(wrapRestoreTestFS(t, vfs.OS{}), stage)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := root.Close(); cerr != nil {
				t.Fatal(cerr)
			}
		}()
		if err := writeConfinedFile(root, "link/escaped", []byte("bad")); err == nil {
			t.Fatal("writeConfinedFile followed escaping symlink")
		}
		entries, err := os.ReadDir(outside)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("outside directory modified: %v", entries)
		}
	})

	t.Run("post_rename_parent_sync_failure_cleans_datadir", func(t *testing.T) {
		parent := t.TempDir()
		dst := filepath.Join(parent, "restored")
		hit := false
		faulted := vfs.NewFault(vfs.OS{}, func(class vfs.Class, p string) error {
			if !hit && class == vfs.ClassSync && filepath.Clean(p) == filepath.Clean(parent) {
				hit = true
				return errors.New("injected parent sync fault")
			}
			return nil
		})
		if _, err := Restore(ctx, RestoreOptions{FS: faulted, Store: store, DataDir: dst}); err == nil {
			t.Fatal("expected error when parent SyncDir fails after Rename")
		}
		if !hit {
			t.Fatal("parent SyncDir fault was never triggered")
		}
		if _, err := os.Stat(dst); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("target %s still exists after parent SyncDir failure (err=%v)", dst, err)
		}
		entries, err := os.ReadDir(parent)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("leftover entries in %s after parent SyncDir failure: %v", parent, entries)
		}
	})

	t.Run("final_staging_dir_syncs_and_stream_seg_durability", func(t *testing.T) {
		segStore := objstore.NewMem()
		baseMut := map[ids.ShardID][]logentry.Mutation{
			shardmap.DataShardID(1): {
				logentry.StreamAppend{Stream: 7, Position: 0, Events: [][]byte{[]byte("seg-ev")}},
			},
		}
		populateArchive(t, segStore, dbID, sm, baseMut, nil, tBase, tSafe)

		baseMem := vfs.NewMem()
		if err := baseMem.Mkdir("/parent"); err != nil {
			t.Fatal(err)
		}
		rec := vfs.NewRecording(baseMem)
		var syncedShards, syncedRoot bool
		observed := vfs.NewFault(rec, func(class vfs.Class, p string) error {
			if class == vfs.ClassSync && strings.Contains(p, ".osmia-restore-") {
				clean := filepath.ToSlash(filepath.Clean(p))
				if strings.HasSuffix(clean, "/shards") {
					syncedShards = true
				} else if strings.Contains(filepath.Base(clean), ".osmia-restore-") {
					syncedRoot = true
				}
			}
			return nil
		})
		if _, err := Restore(ctx, RestoreOptions{FS: observed, Store: segStore, DataDir: "/parent/restored"}); err != nil {
			t.Fatalf("Restore on Recording VFS: %v", err)
		}
		if !syncedShards {
			t.Fatal("Restore did not call SyncDir on staging shards directory")
		}
		if !syncedRoot {
			t.Fatal("Restore did not call SyncDir on staging root directory")
		}

		crashed, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatalf("rec.Crash: %v", err)
		}
		var liveFiles, crashedFiles []string
		var walk func(vfs.FS, string, *[]string)
		walk = func(fsys vfs.FS, dir string, out *[]string) {
			names, lerr := fsys.List(dir)
			if lerr != nil {
				t.Fatal(lerr)
			}
			for _, name := range names {
				p := filepath.Join(dir, name)
				info, serr := fsys.Stat(p)
				if serr != nil {
					t.Fatal(serr)
				}
				if info.IsDir() {
					walk(fsys, p, out)
					continue
				}
				*out = append(*out, p)
			}
		}
		walk(rec, "/parent/restored", &liveFiles)
		walk(crashed, "/parent/restored", &crashedFiles)
		crashedSet := make(map[string]bool, len(crashedFiles))
		for _, p := range crashedFiles {
			crashedSet[p] = true
		}
		sawSeg := false
		for _, p := range liveFiles {
			if !crashedSet[p] {
				t.Fatalf("power loss dropped live file %s (live=%v crashed=%v)", p, liveFiles, crashedFiles)
			}
			if strings.Contains(filepath.ToSlash(p), "/streams/") && strings.HasSuffix(p, ".seg") {
				sawSeg = true
			}
			lf, err := rec.Open(p)
			if err != nil {
				t.Fatal(err)
			}
			cf, err := crashed.Open(p)
			if err != nil {
				_ = lf.Close()
				t.Fatalf("crashed FS missing %s: %v", p, err)
			}
			var lb, cb bytes.Buffer
			_, lerr := lb.ReadFrom(lf)
			_, cerr := cb.ReadFrom(cf)
			if err := errors.Join(lerr, cerr, lf.Close(), cf.Close()); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(lb.Bytes(), cb.Bytes()) {
				t.Fatalf("file %s bytes corrupted after LoseUnsynced", p)
			}
		}
		if !sawSeg {
			t.Fatalf("expected at least one stream .seg file in restored tree, got %v", liveFiles)
		}
		ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
		defer func() {
			if cerr := ex.Close(); cerr != nil {
				t.Fatal(cerr)
			}
		}()
		cm, err := statemachine.Open(crashed, "/parent/restored/shards/shard_1", statemachine.Options{
			Tables: kv.Options{Clock: clock.Real{}, Executor: ex},
		})
		if err != nil {
			t.Fatalf("open crashed shard_1: %v", err)
		}
		defer func() {
			if cerr := cm.Close(); cerr != nil {
				t.Fatal(cerr)
			}
		}()
		_, streams := cm.Layers()
		var gotEvents [][]byte
		if err := streams.Scan(7, func(_ logentry.StreamPos, ev []byte) error {
			gotEvents = append(gotEvents, bytes.Clone(ev))
			return nil
		}); err != nil {
			t.Fatalf("scan stream 7 after LoseUnsynced: %v", err)
		}
		if len(gotEvents) != 1 || string(gotEvents[0]) != "seg-ev" {
			t.Fatalf("stream 7 events after LoseUnsynced = %q, want [seg-ev]", gotEvents)
		}
	})
}

// TestRestoreKeepsParentDirectoriesOfAStoppedRestore stops a restore after it
// made each directory above the data directory, while the operating system
// runs on. The restore that runs again finds a directory whose name is not
// durable. It succeeds, so a loss of power after it must keep the data
// directory.
func TestRestoreKeepsParentDirectoriesOfAStoppedRestore(t *testing.T) {
	dbID, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000077")
	if err != nil {
		t.Fatal(err)
	}
	tBase := backupfmt.UnixNanos(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	store := objstore.NewMem()
	populateArchive(t, store, dbID, makeShardMap(2, 1), nil, nil, tBase, tBase+backupfmt.UnixNanos(10*time.Second))

	const dst = "/srv/osmia/restored"
	restore := func(t *testing.T, fsys vfs.FS) {
		t.Helper()
		if _, err := Restore(t.Context(), RestoreOptions{FS: fsys, Store: store, DataDir: dst}); err != nil {
			t.Fatal(err)
		}
	}
	first := vfs.NewRecording(vfs.NewMem())
	restore(t, first)
	for b, op := range first.Ops() {
		if op.Kind != vfs.OpMkdir || !strings.HasPrefix(dst, op.Path+"/") {
			continue
		}
		t.Run("stop after "+op.String(), func(t *testing.T) {
			rec, err := first.At(b + 1)
			if err != nil {
				t.Fatal(err)
			}
			restore(t, rec)
			disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := disk.Stat(dst); err != nil {
				t.Errorf("after the loss of power, the data directory: %v", err)
			}
		})
	}
}

// TestEnsureParentDirCleansNonCanonicalSpellings checks that ensureParentDir
// cleans dir before computing its parent so trailing-slash and trailing-dot
// spellings create and sync the real parent directory.
func TestEnsureParentDirCleansNonCanonicalSpellings(t *testing.T) {
	spellings := []struct {
		name string
		dir  string
	}{
		{name: "clean", dir: "/srv/parent"},
		{name: "trailing_slash", dir: "/srv/parent/"},
		{name: "trailing_dot", dir: "/srv/parent/."},
	}
	for _, existing := range []bool{false, true} {
		mode := "fresh"
		if existing {
			mode = "unsynced_existing"
		}
		for _, sp := range spellings {
			t.Run(mode+"/"+sp.name, func(t *testing.T) {
				start := vfs.NewMem()
				if err := start.Mkdir("/srv"); err != nil {
					t.Fatal(err)
				}
				rec := vfs.NewRecording(start)
				if existing {
					if err := rec.Mkdir("/srv/parent"); err != nil {
						t.Fatal(err)
					}
				}
				if err := ensureParentDir(rec, sp.dir); err != nil {
					t.Fatalf("ensureParentDir(%q): %v", sp.dir, err)
				}
				disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := disk.Stat("/srv/parent"); err != nil {
					t.Fatalf("after power loss, /srv/parent: %v", err)
				}
			})
		}
	}
}
