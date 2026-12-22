//go:build osmiatest

package node

import (
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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
		execSQLTenant(t, lead, "", "CREATE TABLE a (id INT64, PRIMARY KEY (id))", "CREATE STREAM s (kind STRING, payload BYTES)")
		before := n.meta.catalogVersion()
		execSQLTenant(t, lead, "", "CREATE TABLE b (id INT64, PRIMARY KEY (id))")
		after := n.meta.catalogVersion()
		if !n.syncer.HasDeltasFor(before, after) {
			t.Fatalf("before the install, the CatalogSyncer has no changes from %d to %d", before, after)
		}
		oldMeta, err := n.meta.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = oldMeta.Close() }()
		execSQLTenant(t, lead, "", "CREATE CONSUMER ghost ON s")
		w, err := n.Delivery().Subscribe(t.Context(), "ghost", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()

		gone, err := n.installed(n.meta, oldMeta)
		if err = errors.Join(err, delivery.CloseDispatchers(gone)); err != nil {
			t.Fatal(err)
		}
		if n.syncer.HasDeltasFor(before, after) {
			t.Errorf("after the install, the CatalogSyncer gives the changes from %d to %d, which it must not trust", before, after)
		}
		if _, err := w.Next(t.Context()); reasonOf(err) != reasons.ObjectNotFound {
			t.Errorf("the worker of a Consumer that the catalog does not have = %v, want OBJECT_NOT_FOUND", err)
		}
	})
}
