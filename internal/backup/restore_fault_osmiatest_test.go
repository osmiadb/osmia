//go:build osmiatest

package backup

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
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
}
