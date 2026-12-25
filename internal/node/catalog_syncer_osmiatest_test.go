//go:build osmiatest

package node

import (
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// A change of Meta that leaves every value as it was gives an empty diff. The
// sync of a Data Shard that lost the delta must still advance its catalog
// version, with one entry.
func TestEmptyCatalogDiffSyncAdvancesShardCatalogVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		id := createStream(t, n, "jobs", *tenantStream())
		tenant, _ := sameShardTenants(t)
		sh := shardOf(n, tenant)

		view, err := n.meta.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		descriptor, found, err := view.Get(catalog.DescriptorKey(id))
		if err != nil || !found {
			t.Fatalf("read the descriptor: found=%t err=%v", found, err)
		}
		snapshot, base := view.LSN(), ids.CatalogVersion(view.CatalogVersion())
		unchanged := logentry.TablePut{Key: catalog.DescriptorKey(id), Value: append([]byte(nil), descriptor...)}
		if err := view.Close(); err != nil {
			t.Fatal(err)
		}

		old := sh.catalogVersion()
		ans, err := n.metaAdj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           snapshot,
			Mutations:          []logentry.Mutation{unchanged},
			BaseCatalogVersion: base,
			CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
			DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("commit the change of Meta: %+v, %v", ans, err)
		}
		n.metaAdj.Release(ans.Ticket)
		if err := n.waitShardAppliedLSN(t.Context(), n.meta, ans.LSN); err != nil {
			t.Fatal(err)
		}
		n.syncer.DropDeltas(old)

		applied := func() logentry.LSN {
			t.Helper()
			lsn, err := sh.machine.Views().Applied()
			if err != nil {
				t.Fatal(err)
			}
			return lsn
		}
		before := applied()
		for range 2 {
			if err := n.syncer.SyncFromDiff(t.Context(), sh.id); err != nil {
				t.Fatal(err)
			}
		}
		if got := sh.catalogVersion(); got != ans.LSN {
			t.Errorf("shard catalog version %d, want %d of Meta", got, ans.LSN)
		}
		if got := applied(); got != before+1 {
			t.Errorf("shard applied LSN %d -> %d, want one entry", before, got)
		}
	})
}
