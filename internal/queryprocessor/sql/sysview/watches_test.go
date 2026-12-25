package sysview

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestSystemWatchesRendersColumnsAndPreservesOrder(t *testing.T) {
	s := newState()
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	s.tenantType(t)

	tnA, err := tenant.Parse(typestest.TenantTypeID, "acme", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	tag, err := ids.ParseTag("orders.watch")
	if err != nil {
		t.Fatal(err)
	}
	id1 := uuid.MustParse("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8101")
	id2 := uuid.MustParse("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8102")
	t1 := time.Unix(100, 0).UTC()
	t2 := time.Unix(200, 0).UTC()

	const globalShard = ids.ShardID("global")
	c := s.context(t, "")
	c.Server.Watches = func() []WatchStat {
		return []WatchStat{
			{
				ID:                 id1,
				NodeID:             "local",
				ShardID:            globalShard,
				RoleNames:          []string{"app"},
				TokenName:          opt.Some("tok_static"),
				StartedAt:          t1,
				Fingerprint:        "fp1",
				Statement:          "SELECT id FROM t WHERE id = ?",
				StatementTruncated: false,
				ReadRecordBytes:    128,
				ReadsShared:        false,
			},
			{
				ID:                 id2,
				NodeID:             "node-b",
				ShardID:            ids.ShardID("shard_1"),
				Tenant:             opt.Some(QueryTenant{Key: tnA, TypeName: "public.tk_string"}),
				Tag:                opt.Some(tag),
				RoleNames:          []string{"app", "monitor"},
				TokenIssuerName:    opt.Some("idp"),
				Subject:            opt.Some("alice"),
				StartedAt:          t2,
				Fingerprint:        "fp2",
				Statement:          "SELECT id FROM s WHERE id = ?",
				StatementTruncated: true,
				ReadRecordBytes:    4096,
				ReadsShared:        true,
			},
		}
	}

	got := read(t, systemviews.Watches, c)
	want := []string{
		"UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8101' | 'local' | 'global' | NULL | NULL | NULL | ['app'] | 'tok_static' | NULL | NULL | TIMESTAMP 100000000 µs | 'fp1' | 'SELECT id FROM t WHERE id = ?' | FALSE | 128 | FALSE",
		"UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8102' | 'node-b' | 'shard_1' | 'public.tk_string' | 'acme' | 'orders.watch' | ['app', 'monitor'] | NULL | 'idp' | 'alice' | TIMESTAMP 200000000 µs | 'fp2' | 'SELECT id FROM s WHERE id = ?' | TRUE | 4096 | TRUE",
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows:\n%v\nwant %d rows:\n%v", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d:\n got %s\nwant %s", i, got[i], want[i])
		}
	}

	// Verify readWatches preserves caller order rather than re-sorting.
	c.Server.Watches = func() []WatchStat {
		return []WatchStat{
			{ID: id2, NodeID: "n", ShardID: globalShard, StartedAt: t2},
			{ID: id1, NodeID: "n", ShardID: globalShard, StartedAt: t1},
		}
	}
	orderGot := read(t, systemviews.Watches, c)
	if len(orderGot) != 2 || orderGot[0][:44] != "UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8102' " {
		t.Fatalf("readWatches re-sorted caller order: %v", orderGot)
	}

	stop := errors.New("stop")
	n := 0
	if err := Read(systemviews.Watches, c, func([]types.Value) error { n++; return stop }); !errors.Is(err, stop) || n != 1 {
		t.Errorf("yield error = %v after %d rows, want stop after 1", err, n)
	}

	expired := dberr.New(reasons.SnapshotExpired, "expired")
	c.Acct = statementOf(t, expired)
	c.Server.Watches = func() []WatchStat {
		out := make([]WatchStat, 1100)
		for i := range out {
			out[i] = WatchStat{ID: id1, NodeID: "n", ShardID: globalShard, StartedAt: t1}
		}
		return out
	}
	if err := Read(systemviews.Watches, c, func([]types.Value) error { return nil }); !errors.Is(err, expired) {
		t.Errorf("expired account read = %v, want SNAPSHOT_EXPIRED", err)
	}
}
