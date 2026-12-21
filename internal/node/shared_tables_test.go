package node

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func errMetadata(t *testing.T, de *dberr.Error) map[string]string {
	t.Helper()
	ce := de.Wire("t")
	if len(ce.Details()) == 0 {
		return nil
	}
	m, err := connectproto.UnmarshalErrorDetail(ce.Details()[0])
	if err != nil {
		t.Fatalf("UnmarshalErrorDetail: %v", err)
	}
	return m.(*errdetails.ErrorInfo).GetMetadata()
}

func openTestNode(t *testing.T, clk clock.Clock) (*Node, *queryprocessor.Processor) {
	t.Helper()
	h, _, codes := testHalter()
	n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: filepath.Join(t.TempDir(), "data"), Clock: clk, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	p, err := n.Lead(t.Context())
	if err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatalf("Lead: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("Close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected halt codes: %v", *codes)
		}
	})
	return n, p
}

type collectRows struct {
	cols []exec.Column
	rows [][]types.Value
}

func (c *collectRows) Columns(cols []exec.Column) error {
	c.cols = append(c.cols[:0], cols...)
	return nil
}

func (c *collectRows) Row(vals []types.Value) error {
	row := make([]types.Value, len(vals))
	copy(row, vals)
	c.rows = append(c.rows, row)
	return nil
}

func TestSharedTablesZeroOverheadSnapshotPinningAndExpiry(t *testing.T) {
	vc := clock.NewVirtual(clock.Real{})
	n, p := openTestNode(t, vc)
	tnA, _, shardA, _ := distinctShardTenants(t, p)
	proc := n.byID[ids.ShardID(shardA)].proc

	// 1. Before any SHARED table exists, a tenanted interactive Transaction
	// holds the snapshot of its Tenant Shard alone.
	if _, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
		{SQL: "CREATE TABLE items (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"},
	}, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE items: %v", err)
	}
	if err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "SELECT id FROM items"}); err != nil {
			return queryprocessor.Rollback, err
		}
		if got := proc.Snapshots().Len(); got != 1 {
			return queryprocessor.Rollback, fmt.Errorf("live snapshots of the Tenant Shard without SHARED tables = %d, want 1", got)
		}
		return queryprocessor.Commit, nil
	}); err != nil {
		t.Fatalf("Transaction without SHARED tables: %v", err)
	}

	// 2. Create a SHARED table. Now a tenanted interactive Transaction pins a
	// snapshot of the SHARED tables at its first read of one, and releases it
	// on end.
	if _, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED"},
	}, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE plans: %v", err)
	}
	if _, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "INSERT INTO plans (id, lim) VALUES (1, 100)"},
	}, nil, nil); err != nil {
		t.Fatalf("INSERT plans: %v", err)
	}

	if err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if got := proc.Snapshots().Len(); got != 1 {
			return queryprocessor.Rollback, fmt.Errorf("live snapshots of the Tenant Shard before a read of a SHARED table = %d, want 1", got)
		}
		res, err := it.Execute(queryprocessor.Step{SQL: "SELECT lim FROM plans WHERE id = 1"})
		if err != nil {
			return queryprocessor.Rollback, err
		}
		if len(res.Rows) != 1 || res.Rows[0][0].AsInt64() != 100 {
			return queryprocessor.Rollback, fmt.Errorf("plans read = %v, want [[100]]", res.Rows)
		}
		if got := proc.Snapshots().Len(); got != 2 {
			return queryprocessor.Rollback, fmt.Errorf("live snapshots of the Tenant Shard after a read of a SHARED table = %d, want 2", got)
		}
		return queryprocessor.Rollback, nil
	}); err != nil {
		t.Fatalf("Transaction with SHARED table: %v", err)
	}
	if got := proc.Snapshots().Len(); got != 0 {
		t.Fatalf("live snapshots of the Tenant Shard after rollback = %d, want 0", got)
	}

	// 3. Verify SNAPSHOT_EXPIRED triggers when virtual clock advances past 5m
	// and a Shard 0 commit runs while a tenanted interactive tx holds Shard 0's snapshot.
	err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := vc.Advance(6 * time.Minute); err != nil {
			t.Fatalf("vc.Advance: %v", err)
		}
		// Commit on Shard 0 triggers Shard 0 snapshot expiry watcher.
		if _, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "UPDATE plans SET lim = 200 WHERE id = 1"},
		}, nil, nil); err != nil {
			t.Fatalf("Shard 0 UPDATE: %v", err)
		}
		_, err := it.Execute(queryprocessor.Step{SQL: "SELECT lim FROM plans WHERE id = 1"})
		if err == nil {
			t.Fatal("expected SNAPSHOT_EXPIRED after virtual clock advance")
		}
		return queryprocessor.Rollback, err
	})
	if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.SnapshotExpired {
		t.Fatalf("expired interactive tx err = %v, want SNAPSHOT_EXPIRED", err)
	}
	if got := proc.Snapshots().Len(); got != 0 {
		t.Fatalf("live snapshots of the Tenant Shard after expiry = %d, want 0", got)
	}
}

func TestSharedHistoryFloorEvictionAndSchemaChangeConflicts(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	tnA, _, _, _ := distinctShardTenants(t, p)

	if _, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "CREATE TABLE plans (id INT64, name STRING, lim INT64, PRIMARY KEY (id)) SHARED"},
		{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
		{SQL: "CREATE TABLE orders (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"},
	}, nil, nil); err != nil {
		t.Fatalf("DDL: %v", err)
	}
	if _, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "INSERT INTO plans (id, name, lim) VALUES (1, 'pro', 50)"},
	}, nil, nil); err != nil {
		t.Fatalf("INSERT plans: %v", err)
	}

	// 1. Shard 0 CommitHistory floor bump (simulating history eviction / snapshot install)
	// aborts a tenanted write commit with TX_CONFLICT and NO read metadata, while a
	// read-only tenanted transaction still commits cleanly.
	err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "SELECT lim FROM plans WHERE id = 1"}); err != nil {
			return queryprocessor.Rollback, err
		}
		if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO orders (id, note) VALUES (1, 'a')"}); err != nil {
			return queryprocessor.Rollback, err
		}
		n.ref.History().ResetFloor(n.global.machine.AppliedLSN() + 10)
		return queryprocessor.Commit, nil
	})
	if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.TxConflict {
		t.Fatalf("floor-evicted write commit = %v, want TX_CONFLICT", err)
	} else if meta := errMetadata(t, de); len(meta) != 0 {
		t.Fatalf("floor-evicted TX_CONFLICT metadata = %v, want empty", meta)
	}

	// Restore floor to current Shard 0 AppliedLSN for subsequent checks.
	n.ref.History().ResetFloor(n.global.machine.AppliedLSN())

	// Read-only tenanted transaction survives floor bump without conflict.
	if err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "SELECT lim FROM plans WHERE id = 1"}); err != nil {
			return queryprocessor.Rollback, err
		}
		n.ref.History().ResetFloor(n.global.machine.AppliedLSN() + 10)
		return queryprocessor.Commit, nil
	}); err != nil {
		t.Fatalf("read-only tx after floor bump = %v, want nil", err)
	}
	n.ref.History().ResetFloor(n.global.machine.AppliedLSN())

	// 2. Unrelated DDL sync on Shard 0 does NOT cause false conflict because
	// shard0Writes skips catalog descriptor keys.
	if err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "SELECT lim FROM plans WHERE id = 1"}); err != nil {
			return queryprocessor.Rollback, err
		}
		if _, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "CREATE TABLE unrelated (id INT64, PRIMARY KEY (id))"},
		}, nil, nil); err != nil {
			return queryprocessor.Rollback, err
		}
		if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO orders (id, note) VALUES (2, 'b')"}); err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, nil
	}); err != nil {
		t.Fatalf("write tx across unrelated DDL = %v, want nil", err)
	}

	// 3. Concurrent ALTER TABLE plans DROP COLUMN lim conflicts on write commit.
	err = p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "SELECT lim FROM plans WHERE id = 1"}); err != nil {
			return queryprocessor.Rollback, err
		}
		if _, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "ALTER TABLE plans DROP COLUMN lim"},
		}, nil, nil); err != nil {
			return queryprocessor.Rollback, err
		}
		if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO orders (id, note) VALUES (3, 'c')"}); err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, nil
	})
	if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.TxConflict {
		t.Fatalf("write tx across DROP COLUMN of read SHARED table = %v, want TX_CONFLICT", err)
	} else if meta := errMetadata(t, de); meta["objectName"] != "public.plans" {
		t.Fatalf("DROP COLUMN conflict metadata = %v, want objectName=public.plans", meta)
	}

	// 4. Concurrent DROP TABLE plans conflicts on write commit.
	err = p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "SELECT name FROM plans WHERE id = 1"}); err != nil {
			return queryprocessor.Rollback, err
		}
		if _, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "DROP TABLE plans"},
		}, nil, nil); err != nil {
			return queryprocessor.Rollback, err
		}
		if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO orders (id, note) VALUES (4, 'd')"}); err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, nil
	})
	if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.TxConflict {
		t.Fatalf("write tx across DROP TABLE of read SHARED table = %v, want TX_CONFLICT", err)
	} else if meta := errMetadata(t, de); meta["objectName"] != "public.plans" {
		t.Fatalf("DROP TABLE conflict metadata = %v, want objectName=public.plans", meta)
	}
}

func TestSharedCatalogSkewAlignmentAndMinCatalogVersion(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	tnA, _, shardA, _ := distinctShardTenants(t, p)

	_, meta, err := p.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
		{SQL: "CREATE TABLE plans (id INT64, name STRING, PRIMARY KEY (id)) SHARED"},
		{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
		{SQL: "CREATE TABLE tasks (tn tk_string, id INT64, plan_id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("DDL: %v", err)
	}
	if _, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "INSERT INTO plans (id, name) VALUES (1, 'v1')"},
	}, nil, nil); err != nil {
		t.Fatalf("INSERT plans: %v", err)
	}

	// Advance catalog on Meta and sync ONLY shardA (leaving the Global Shard lagging)
	// before a tenanted Query with min_catalog_version.
	_, meta2, err := p.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
		{SQL: "ALTER TABLE plans ADD COLUMN tier STRING DEFAULT 'free'"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("ALTER TABLE plans: %v", err)
	}
	if meta2.CatalogVersion <= meta.CatalogVersion {
		t.Fatalf("catalog version did not advance: %d <= %d", meta2.CatalogVersion, meta.CatalogVersion)
	}
	if err := n.syncer.SyncShardsTo(t.Context(), meta2.CatalogVersion, ids.ShardID(shardA)); err != nil {
		t.Fatalf("SyncShardsTo(%s): %v", shardA, err)
	}
	if got := n.global.catalogVersion(); got >= meta2.CatalogVersion {
		t.Fatalf("expected the Global Shard to lag before query, got %d >= %d", got, meta2.CatalogVersion)
	}

	ctx := queryprocessor.WithMinCatalogVersion(t.Context(), uint64(meta2.CatalogVersion))
	var out collectRows
	if err := p.Query(ctx, tnA, "SELECT id, name, tier FROM plans WHERE id = 1", nil, &out); err != nil {
		t.Fatalf("tenanted Query across catalog skew: %v", err)
	}
	if len(out.rows) != 1 || out.rows[0][2].AsString() != "free" {
		t.Fatalf("Query rows = %v, want [[1 v1 free]]", out.rows)
	}
	if got := n.global.catalogVersion(); got < meta2.CatalogVersion {
		t.Fatalf("the Global Shard catalogVersion after Query = %d, want >= %d", got, meta2.CatalogVersion)
	}

	// Now advance catalog again and sync ONLY the Global Shard (leaving shardA lagging)
	// before a tenanted ExecuteTx reading plans and writing tasks.
	_, meta3, err := p.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
		{SQL: "ALTER TABLE plans ADD COLUMN active BOOL DEFAULT TRUE"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("ALTER TABLE plans #2: %v", err)
	}
	if err := n.syncer.SyncShardsTo(t.Context(), meta3.CatalogVersion, n.global.id); err != nil {
		t.Fatalf("SyncShardsTo(the Global Shard): %v", err)
	}
	res, err := executeTx(p, t.Context(), tnA, []queryprocessor.Step{
		{SQL: "SELECT active FROM plans WHERE id = 1"},
		{SQL: "INSERT INTO tasks (id, plan_id) VALUES (1, 1)"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("tenanted ExecuteTx across reverse skew: %v", err)
	}
	if len(res) != 2 || len(res[0].Rows) != 1 || !res[0].Rows[0][0].AsBool() {
		t.Fatalf("ExecuteTx result = %v, want active=true", res)
	}
}
