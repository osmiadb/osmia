//go:build osmiatest

package node

import (
	"context"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// Before Meta commits catalog version V_{k+1}, every Data Shard must have
// applied at least V_k.
func TestSchemaLeaseWaitsForAllDataShardsBeforeNextDDL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		t.Cleanup(func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("close node: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}

		_, meta1, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
			{SQL: "CREATE TABLE t1 (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
		}, nil, nil)
		if err != nil {
			t.Fatalf("CREATE TABLE t1: %v", err)
		}
		if !meta1.DDL {
			t.Fatalf("expected DDL=true in TxMeta")
		}

		v1 := n.meta.catalogVersion()
		for _, sh := range n.dataShards {
			if got := sh.catalogVersion(); got >= v1 {
				t.Fatalf("data shard %q unexpectedly synced eagerly to %d >= %d right after DDL V_1", sh.id, got, v1)
			}
		}

		// Acquire syncGate on one Data Shard to force deterministic ordering:
		// DDL V_2 must block until syncGate is released so every Data Shard applies V_1.
		releaseGate, err := n.syncer.AcquireGate("shard_3")
		if err != nil {
			t.Fatalf("AcquireGate: %v", err)
		}

		calls := testworkers.Start(1, func(int) error {
			_, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
				{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
				{SQL: "CREATE TABLE t2 (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
			}, nil, nil)
			return err
		})
		synctest.Wait()

		if got := n.meta.catalogVersion(); got != v1 {
			releaseGate()
			_ = calls.Wait()
			t.Fatalf("meta advanced to %d while shard_3 was held below %d", got, v1)
		}

		releaseGate()
		if err := calls.Wait(); err != nil {
			t.Fatalf("CREATE TABLE t2: %v", err)
		}
		for _, sh := range n.dataShards {
			if got := sh.catalogVersion(); got < v1 {
				t.Fatalf("after V_2 commit, data shard %q catalog = %d < v1 (%d)", sh.id, got, v1)
			}
		}
	})
}

func TestCatalogSyncerDoesNotCommitDuplicateCatalogVersionAfterCanceledWait(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("Close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})

	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("Lead: %v", err)
	}

	if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "CREATE TABLE items (id INT64, PRIMARY KEY (id))"},
	}, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE items: %v", err)
	}

	v1 := n.meta.catalogVersion()
	if v1 == 0 {
		t.Fatal("meta catalogVersion = 0 after DDL, want > 0")
	}

	if err := n.syncer.SyncShardsTo(t.Context(), v1, "global"); err != nil {
		t.Fatalf("first SyncShardsTo: %v", err)
	}

	sh := n.byID["global"]
	// Invoking syncFromDiff, Adjudicator.Commit, or applyDelta for the
	// already-committed version (even with stale or equal req.Catalog) must not
	// append a second CatalogVersion v1 frame to the Global Shard.
	if err := n.syncer.SyncFromDiff(t.Context(), sh.id); err != nil {
		t.Fatalf("syncFromDiff after already synced: %v", err)
	}
	muts := n.syncer.LastDeltaMutations()
	writes := make([]commitrequest.Range, 0, len(muts))
	for _, m := range muts {
		if p, ok := m.(logentry.TablePut); ok {
			writes = append(writes, commitrequest.Point(p.Key))
		}
	}
	ans, err := sh.currentAdj().Commit(t.Context(), commitrequest.Request{
		Snapshot:           sh.log.CommittedLSN(),
		Writes:             writes,
		Mutations:          muts,
		BaseCatalogVersion: ids.CatalogVersion(v1),
		CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(v1))}),
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	})
	if err != nil {
		t.Fatalf("Adjudicator.Commit duplicate CatalogVersion: %v", err)
	}
	if ans.Kind != commitrequest.BuildAgain {
		t.Fatalf("duplicate CatalogVersion Commit kind = %d, want BuildAgain", ans.Kind)
	}
	if err := n.syncer.ApplyDelta(t.Context(), sh.id, v1, muts); err != nil {
		t.Fatalf("applyDelta after already-committed version: %v", err)
	}

	var count int
	if err := diskCommitLog(t, n).ScanFrames(t.Context(), func(frames []commitlog.FrameEntry) error {
		for _, f := range frames {
			if f.ShardID != "global" {
				continue
			}
			e, derr := logentry.DecodeEntry(f.LSN, f.Data)
			if derr != nil {
				return derr
			}
			if e.CatalogVersion == v1 {
				count++
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ScanFrames: %v", err)
	}
	if count != 1 {
		t.Fatalf("the Global Shard committed CatalogVersion %d %d times, want 1", v1, count)
	}
}
