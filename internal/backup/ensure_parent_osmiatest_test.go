//go:build osmiatest

package backup

import (
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

func TestRestoreMidFaultCleansStagingAndPersistsNewParents(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := startLife(t, store, h)
	h.put(t, tenant, "x", "ok")
	s.pass(t)

	recFS := vfs.NewRecording(vfs.NewMem())
	faultFS := vfs.NewFault(recFS, func(class vfs.Class, name string) error {
		if class == vfs.ClassWrite && strings.Contains(name, ".osmia-restore-") && strings.Contains(name, "/shards/") {
			return errors.New("injected mid-restore write fault")
		}
		return nil
	})
	if _, err := Restore(t.Context(), RestoreOptions{FS: faultFS, Store: store, DataDir: "/deep/parent/db"}); err == nil {
		t.Fatal("expected error from mid-restore write fault")
	}
	parentEntries, err := recFS.List("/deep/parent")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range parentEntries {
		if strings.HasPrefix(e, ".osmia-restore-") {
			t.Errorf("staging dir leaked after mid-restore fault: %s", e)
		}
	}
	crashed, err := recFS.Crash(len(recFS.Ops()), vfs.LoseUnsynced)
	if err != nil {
		t.Fatal(err)
	}
	if info, err := crashed.Stat("/deep/parent"); err != nil || !info.IsDir() {
		t.Errorf("new parent dir /deep/parent lost on power loss: info=%v err=%v", info, err)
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
