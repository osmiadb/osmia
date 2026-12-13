package node

import (
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// After Meta installed a snapshot, the CatalogSyncer keeps no catalog change
// up to the catalog version of the snapshot, and a Data Shard behind that
// version catches up by the difference of the catalogs: the changes between
// its version and the snapshot are missing. The workers of a Consumer that
// the catalog of the snapshot does not have are detached with
// OBJECT_NOT_FOUND.
func TestAnInstallOnMetaResetsTheCatalogSyncAndTheConsumers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, lead, codes, _ := openMemNode(t, vfs.NewMem())
		defer func() {
			if err := n.Close(t.Context(), false); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt exit codes: %v", *codes)
			}
		}()
		execSQLTenant(t, lead, "", "CREATE TABLE a (id INT64, PRIMARY KEY (id))")
		before := n.meta.catalogVersion()
		execSQLTenant(t, lead, "", "CREATE TABLE b (id INT64, PRIMARY KEY (id))")
		after := n.meta.catalogVersion()
		if _, ok := n.syncer.deltasFor(before, after); !ok {
			t.Fatalf("before the install, the CatalogSyncer has no changes from %d to %d", before, after)
		}
		w := n.consumers.attach(1<<40, 1, "public.ghost")
		defer w.Close()

		v, err := n.meta.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		gone, err := n.installed(n.meta, v)
		if err = errors.Join(err, v.Close(), closeDispatchers(gone)); err != nil {
			t.Fatal(err)
		}
		if _, ok := n.syncer.deltasFor(before, after); ok {
			t.Errorf("after the install, the CatalogSyncer gives the changes from %d to %d, which it must not trust", before, after)
		}
		if _, err := w.Next(t.Context()); reasonOf(err) != reasons.ObjectNotFound {
			t.Errorf("the worker of a Consumer that the catalog does not have = %v, want OBJECT_NOT_FOUND", err)
		}
	})
}
