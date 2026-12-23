//go:build osmiatest

package node

import (
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The projection holds the catalog and the SHARED tables of the Global
// Shard, and their bytes, after each entry. An entry that writes only a
// GLOBAL table moves its LSN, and writes no key of it and no entry of its
// history.
func TestRefKVProjectsTheSharedTablesOfTheGlobalShard(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	mustRun(t, p, tenant.Key{},
		"CREATE TABLE plans (id INT64, name STRING, lim INT64, PRIMARY KEY (id), INDEX (lim)) SHARED",
		"CREATE TABLE internal (id INT64, v STRING, PRIMARY KEY (id))")
	check := func(step string) {
		t.Helper()
		if err := refMatchesGlobal(n); err != nil {
			t.Fatalf("after %s: %v", step, err)
		}
	}
	check("the DDL")

	// The first write catches the catalog of the Global Shard up, which
	// changes the projection.
	mustRun(t, p, tenant.Key{}, "INSERT INTO internal (id, v) VALUES (0, '')")
	check("the catch-up of the catalog")
	lastRef := n.ref.Root().LastRef
	history := n.ref.HistorySize()
	mustRun(t, p, tenant.Key{}, "INSERT INTO internal (id, v) VALUES (1, 'a'), (2, 'b')")
	check("a write of a GLOBAL table")
	if got := n.ref.Root().LastRef; got != lastRef {
		t.Fatalf("a write of a GLOBAL table changed the projection at LSN %d, want the last change at LSN %d", got, lastRef)
	}
	if got := n.ref.HistorySize(); got != history {
		t.Fatalf("a write of a GLOBAL table added %d bytes to the history of the projection, want 0", got-history)
	}

	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, name, lim) VALUES (1, 'free', 10), (2, 'pro', 100), (3, 'team', 1000)")
	check("an INSERT of SHARED rows")
	if got := n.ref.Root().LastRef; got != n.ref.Root().Published {
		t.Fatalf("an INSERT of SHARED rows changed the projection last at LSN %d, want its LSN %d", got, n.ref.Root().Published)
	}
	if n.ref.HistorySize() <= history {
		t.Fatal("an INSERT of SHARED rows added nothing to the history of the projection")
	}
	if _, root, _ := globalProjection(n); root.Bytes == 0 {
		t.Fatal("the SHARED rows have no bytes")
	}
	mustRun(t, p, tenant.Key{}, "UPDATE plans SET name = 'f', lim = 11 WHERE id = 1")
	check("an UPDATE of a SHARED row")
	mustRun(t, p, tenant.Key{}, "DELETE FROM plans WHERE id = 2")
	check("a DELETE of a SHARED row")
	mustRun(t, p, tenant.Key{}, "TRUNCATE TABLE plans")
	check("a TRUNCATE of a SHARED table")
	if n.ref.Root().Bytes != 0 {
		t.Fatalf("the SHARED tables hold %d bytes after the TRUNCATE, want 0", n.ref.Root().Bytes)
	}
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, name, lim) VALUES (4, 'x', 1)")
	mustRun(t, p, tenant.Key{}, "DROP TABLE plans")
	check("a DROP of a SHARED table")
}

func TestARunAloneWhoseSharedReadsConflictEndsTheRun(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	ta, _, shardA, _ := distinctShardTenants(t, p)
	mustRun(t, p, tenant.Key{}, "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE items (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)")
	mustRun(t, p, ta, "INSERT INTO items (id) VALUES (1)")
	sh := n.byID[ids.ShardID(shardA)]
	a := shardAdjudicator{termAdjudicator{n: n, sh: sh}}
	alone, err := a.Alone(t.Context())
	if err != nil {
		t.Fatalf("Alone: %v", err)
	}
	n.ref.ResetHistoryFloor(n.ref.PublishedLSN() + 1)
	key := []byte("node test key")
	ans, err := alone.Commit(t.Context(), commitrequest.Request{
		Tenant:             refTenantOf(ta),
		Snapshot:           alone.LSN(),
		Writes:             []commitrequest.Range{commitrequest.Point(key)},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: []byte("x")}},
		BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		SharedSnapshot:     opt.Some(n.ref.PublishedLSN()),
		SharedReads:        []commitrequest.Range{{Lower: []byte{0}, Upper: []byte{0xff}}},
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	})
	n.ref.ResetHistoryFloor(n.ref.PublishedLSN())
	if err != nil || ans.Kind != commitrequest.Aborted || ans.Reason != commitrequest.BeforeFloor || !ans.SharedConflict {
		t.Fatalf("the commit of the run alone = %+v, %v, want an abort before the floor of the SHARED tables", ans, err)
	}
	mustRun(t, p, ta, "INSERT INTO items (id) VALUES (2)")
}
