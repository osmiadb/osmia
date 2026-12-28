//go:build osmiatest

package backup

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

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
