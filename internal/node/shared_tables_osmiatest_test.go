//go:build osmiatest

package node

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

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
	err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "SELECT lim FROM plans WHERE id = 1"}); err != nil {
			return queryprocessor.Rollback, err
		}
		if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO orders (id, note) VALUES (1, 'a')"}); err != nil {
			return queryprocessor.Rollback, err
		}
		n.ref.ResetHistoryFloor(n.global.machine.AppliedLSN() + 10)
		return queryprocessor.Commit, nil
	})
	if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.TxConflict {
		t.Fatalf("floor-evicted write commit = %v, want TX_CONFLICT", err)
	} else if meta := errMetadata(t, de); len(meta) != 0 {
		t.Fatalf("floor-evicted TX_CONFLICT metadata = %v, want empty", meta)
	}

	// Restore floor to current Shard 0 AppliedLSN for subsequent checks.
	n.ref.ResetHistoryFloor(n.global.machine.AppliedLSN())

	// Read-only tenanted transaction survives floor bump without conflict.
	if err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "SELECT lim FROM plans WHERE id = 1"}); err != nil {
			return queryprocessor.Rollback, err
		}
		n.ref.ResetHistoryFloor(n.global.machine.AppliedLSN() + 10)
		return queryprocessor.Commit, nil
	}); err != nil {
		t.Fatalf("read-only tx after floor bump = %v, want nil", err)
	}
	n.ref.ResetHistoryFloor(n.global.machine.AppliedLSN())

	// 2. Unrelated DDL sync on Shard 0 does NOT cause false conflict because
	// shard0Writes skips catalog descriptor keys.
	if err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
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
	err = p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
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
	err = p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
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
