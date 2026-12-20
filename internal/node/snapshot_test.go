package node

import (
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
		if _, ok := n.syncer.deltasFor(before, after); !ok {
			t.Fatalf("before the install, the CatalogSyncer has no changes from %d to %d", before, after)
		}
		oldMeta, err := n.meta.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = oldMeta.Close() }()
		execSQLTenant(t, lead, "", "CREATE CONSUMER ghost ON s")
		w, err := n.Delivery().Subscribe(t.Context(), "ghost", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()

		gone, err := n.installed(n.meta, oldMeta)
		if err = errors.Join(err, delivery.CloseDispatchers(gone)); err != nil {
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

// Installing a Meta snapshot whose catalog no longer binds public.q to the
// Queue ID (because the Queue was renamed to q2 after the snapshot) detaches
// the worker subscribed to public.q with OBJECT_NOT_FOUND (QUEUE), while
// keeping subscriptions whose name binding matches the snapshot attached.
func TestAnInstallOnMetaDetachesRenamedQueueWithQueueObjectType(t *testing.T) {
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
		execSQLTenant(t, lead, "", "CREATE QUEUE q (payload BYTES)", "CREATE QUEUE keep_q (payload BYTES)")
		oldMeta, err := n.meta.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = oldMeta.Close() }()
		execSQLTenant(t, lead, "", "ALTER QUEUE q RENAME TO q2")

		wRenamed, err := n.Delivery().Subscribe(t.Context(), "public.q2", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer wRenamed.Close()
		wKept, err := n.Delivery().Subscribe(t.Context(), "public.keep_q", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer wKept.Close()

		gone, err := n.installed(n.meta, oldMeta)
		if err = errors.Join(err, delivery.CloseDispatchers(gone)); err != nil {
			t.Fatal(err)
		}
		_, err = wRenamed.Next(t.Context())
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.ObjectNotFound || !hasValue(de, reasons.MetadataObjectType, catalog.ObjectQueue) || !hasValue(de, reasons.MetadataObjectName, "public.q2") {
			t.Fatalf("after Meta snapshot install, wRenamed got %v, want OBJECT_NOT_FOUND of QUEUE public.q2", err)
		}
		if wKept.Closed() {
			t.Fatal("after Meta snapshot install, unchanged subscription public.keep_q was closed")
		}
	})
}

// A query across the tenants whose snapshot of Meta ends as the query
// registers it, because the Processor of Meta ended its requests, fails
// with that error, also while it registers its snapshots of the other
// shards, whose views the end closed.
func TestAQueryAcrossTheTenantsThatEndsAsItStartsFails(t *testing.T) {
	n, lead := openLead(t)
	ta, tb, _, _ := distinctShardTenants(t, lead)
	if err := runSQL(t, lead, "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE kv (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"); err != nil {
		t.Fatal(err)
	}
	for _, tn := range []tenant.Key{ta, tb} {
		if err := execOn(t.Context(), lead, tn, "INSERT INTO kv (id) VALUES (1)"); err != nil {
			t.Fatal(err)
		}
	}
	n.meta.proc.EndInProgress(dberr.New(reasons.LeaderUnavailable, "the test ended the requests of Meta"))
	var rows collectRows
	err := lead.Query(t.Context(), tenant.Key{}, "CROSS TENANT SELECT id FROM kv", nil, &rows)
	n.meta.proc.ResumeNew()
	if reasonOf(err) != reasons.LeaderUnavailable {
		t.Fatalf("a query across the tenants after Meta ended its requests = %v, want LEADER_UNAVAILABLE", err)
	}
	if err := lead.Query(t.Context(), tenant.Key{}, "CROSS TENANT SELECT id FROM kv", nil, &rows); err != nil {
		t.Fatalf("a query across the tenants after Meta resumed = %v", err)
	}
}
