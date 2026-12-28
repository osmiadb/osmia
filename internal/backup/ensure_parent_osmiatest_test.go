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
		if e == "db" || strings.HasPrefix(e, ".osmia-restore-") {
			t.Errorf("created target or staging dir leaked after mid-restore fault: %s", e)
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
