package node

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/sim"
)

// lagged is what a node missed while a partition cut it off, and caught up
// by snapshots.
type lagged struct {
	ta, tb tenant.Key
	shardA string
	// catalog is the catalog version of the last DDL that the node missed.
	catalog logentry.LSN
	// shared is the LSN of Shard 0 that the node applied before the
	// partition. The SHARED rows changed after it.
	shared logentry.LSN
}

// lagAndCatchUp makes node 1 lead, and cuts node 3 off while node 1 runs
// DDL, writes SHARED and tenant rows, emits events, and drops a Consumer.
// Then node 1 checkpoints, which drops the entries that node 3 needs, so
// node 3 catches up by a snapshot of each shard that changed, which its
// runs install while they run. The test checks that node 3 installed the
// snapshots.
func lagAndCatchUp(c *simCluster) lagged {
	t := c.t
	t.Helper()
	p1 := c.lead(1)
	ta, tb, shardA, _ := distinctShardTenants(t, p1)
	c.createTables(p1, ta)
	c.mustDDL(p1,
		"CREATE STREAM s (tn tk_string, kind STRING) TENANT KEY (tn)",
		"CREATE CONSUMER c ON s",
		"CREATE CONSUMER gone ON s")
	c.mustExec(p1, ta, "EMIT INTO s (kind) VALUES ('a.one')")
	c.caughtUp(3, 1)
	shared, err := c.nodes[3].n.global.machine.Views().Applied()
	if err != nil {
		t.Fatal(err)
	}

	c.sim.Isolate(3)
	c.mustDDL(p1, "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE later (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)")
	c.mustExec(p1, tenant.Key{}, "UPDATE plans SET lim = 300 WHERE id = 1", "INSERT INTO plans (id, lim) VALUES (2, 50)")
	c.mustExec(p1, ta, "INSERT INTO later (id) VALUES (1)")
	c.mustDDL(p1, "DROP CONSUMER gone")
	c.mustExec(p1, ta, "EMIT INTO s (kind) VALUES ('a.two')")
	c.mustExec(p1, tb, "EMIT INTO s (kind) VALUES ('a.three')")
	ctx, cancel := c.within(time.Minute)
	_, meta, err := p1.ExecuteCatalogTx(ctx, []queryprocessor.Step{{SQL: "CREATE TABLE last (id INT64, PRIMARY KEY (id))"}}, nil, nil)
	cancel()
	if err != nil || !meta.DDL {
		t.Fatalf("the last DDL = %+v, %v", meta, err)
	}
	if err := c.nodes[1].n.checkpointer.Checkpoint(); err != nil {
		t.Fatalf("checkpoint node 1: %v", err)
	}

	c.sim.Heal(3)
	c.caughtUp(3, 1)
	for _, id := range []string{string(shardmap.MetaID), string(shardmap.GlobalID), shardA} {
		if got := c.groupOf(id).Info(3).CompactedLSN; got == 0 {
			t.Fatalf("node 3 caught up on shard %q without a snapshot", id)
		}
		if !isClosed(c.nodes[3].n.byID[ids.ShardID(id)].run.caughtUp()) {
			t.Fatalf("the run of the journal of shard %q on node 3 did not count the entries of the snapshot as passed", id)
		}
	}
	return lagged{ta: ta, tb: tb, shardA: shardA, catalog: meta.CatalogVersion, shared: shared}
}

// checkLeads checks that p, the Processor of node 3, which caught up by
// snapshots and leads, serves what the leader before it committed: it
// writes at the catalog version of the last DDL that it missed, and writes a
// SHARED row, and then each shard of node 3 has the state of node 1. Then it
// runs DDL, which reaches every Data Shard, and a tenant transaction that
// reads a SHARED row, and it serves the events and the Consumers.
func checkLeads(c *simCluster, n *Node, p *queryprocessor.Processor, l lagged) error {
	c.t.Helper()
	ctx, cancel := c.within(time.Minute)
	defer cancel()
	vctx := queryprocessor.WithMinCatalogVersion(ctx, uint64(l.catalog))
	if err := execOn(vctx, p, l.ta, "INSERT INTO later (id) VALUES (2)"); err != nil {
		return fmt.Errorf("a write at the catalog version %d of the last DDL: %w", l.catalog, err)
	}
	if got, err := queryInts(ctx, p, l.ta, "SELECT id FROM later ORDER BY id"); err != nil || !slices.Equal(got, []int64{1, 2}) {
		return fmt.Errorf("the rows of the table of the DDL that the node missed = %v, want [1 2]: %w", got, err)
	}
	if err := execOn(ctx, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (3, 70)"); err != nil {
		return fmt.Errorf("a write of a SHARED table: %w", err)
	}
	if got, err := queryInts(ctx, p, tenant.Key{}, "SELECT lim FROM plans ORDER BY id"); err != nil || !slices.Equal(got, []int64{300, 50, 70}) {
		return fmt.Errorf("the SHARED rows = %v, want [300 50 70]: %w", got, err)
	}
	if err := c.agree(1, 3); err != nil {
		return err
	}
	if err := ddlOn(ctx, p, "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE after (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"); err != nil {
		return fmt.Errorf("a DDL: %w", err)
	}
	for _, tn := range []tenant.Key{l.ta, l.tb} {
		if err := execOn(ctx, p, tn, "INSERT INTO after (id) VALUES (1)"); err != nil {
			return fmt.Errorf("a write of the new table: %w", err)
		}
	}
	err := p.Transaction(ctx, queryprocessor.Begin{Tenant: l.ta, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		res, err := it.Execute(queryprocessor.Step{SQL: "SELECT lim FROM plans WHERE id = 1"})
		if err != nil {
			return queryprocessor.Rollback, err
		}
		if len(res.Rows) != 1 || res.Rows[0][0].AsInt64() != 300 {
			return queryprocessor.Rollback, fmt.Errorf("the SHARED row in the transaction = %v, want 300", res.Rows)
		}
		_, err = it.Execute(queryprocessor.Step{SQL: "INSERT INTO kv (id, v) VALUES (5, 300)"})
		return queryprocessor.Commit, err
	})
	if err != nil {
		return fmt.Errorf("a tenant transaction that reads a SHARED row: %w", err)
	}
	if _, err := n.Delivery().Subscribe(ctx, "gone", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {})); reasonOf(err) != reasons.ObjectNotFound {
		return fmt.Errorf("Subscribe to the dropped Consumer did not fail with OBJECT_NOT_FOUND: %w", err)
	}
	w, err := n.Delivery().Subscribe(ctx, "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
	if err != nil {
		return fmt.Errorf("Subscribe: %w", err)
	}
	defer w.Close()
	if err := w.AddCredits(3); err != nil {
		return err
	}
	var types []string
	for range 3 {
		d, err := w.Next(ctx)
		if err != nil {
			return fmt.Errorf("the next delivery: %w", err)
		}
		types = append(types, d.Values[1].AsString())
	}
	slices.Sort(types)
	if !slices.Equal(types, []string{"a.one", "a.three", "a.two"}) {
		return fmt.Errorf("the deliveries have the types %v, want a.one, a.two, and a.three", types)
	}
	return nil
}

// staleSharedCommit commits, on the Tenant Shard of the tenant ta of n, a
// write whose reads of SHARED tables are at the Global Shard LSN that the
// node applied before it installed a snapshot of the Global Shard, when
// SHARED rows changed after that LSN. The node does not know which keys the
// entries that the snapshot covers wrote, so the commit must abort; one that
// commits can miss a conflict with one of them.
func staleSharedCommit(c *simCluster, n *Node, l lagged) error {
	c.t.Helper()
	ctx, cancel := c.within(time.Minute)
	defer cancel()
	sh := n.byID[ids.ShardID(l.shardA)]
	adj := shardAdjudicator{termAdjudicator{n: n, sh: sh}}
	key := []byte("node test key")
	ans, err := adj.Commit(ctx, commitrequest.Request{
		Snapshot:           sh.log.CommittedLSN(),
		Writes:             []commitrequest.Range{commitrequest.Point(key)},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: []byte("x")}},
		BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		SharedSnapshot:     opt.Some(l.shared),
		SharedReads:        []commitrequest.Range{{Lower: []byte{0}, Upper: []byte{0xff, 0xff, 0xff, 0xff}}},
	})
	if err != nil {
		return err
	}
	if ans.Kind == commitrequest.Committed {
		adj.Release(ans.Ticket)
		return errors.New("a write that read SHARED tables before the snapshot of Shard 0 committed")
	}
	if ans.Kind != commitrequest.Aborted || ans.Reason != commitrequest.BeforeFloor {
		return fmt.Errorf("a write that read SHARED tables before the snapshot of Shard 0 = %+v, want an abort before the floor", ans)
	}
	return nil
}

// A follower that a partition cut off while the leader ran DDL, wrote
// SHARED and tenant rows, emitted events, and dropped a Consumer, catches up
// by snapshots that it installs while it runs, and then leads: it serves
// the catalog, the rows, the events, and the Consumers of the old leader,
// runs DDL that reaches every Data Shard, and aborts a commit whose reads of
// SHARED tables are before its snapshot of Shard 0.
func TestALaggingFollowerCatchesUpBySnapshotsAndLeads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newSimCluster(t, 4, 3, 3)
		defer c.close()
		l := lagAndCatchUp(c)
		if err := refMatchesGlobal(c.nodes[3].n); err != nil {
			t.Fatalf("after the snapshot of the Global Shard: %v", err)
		}
		p3 := c.lead(3)
		if err := checkLeads(c, c.nodes[3].n, p3, l); err != nil {
			t.Fatal(err)
		}
		c.caughtUp(1, 3)
		if err := c.agree(1, 3); err != nil {
			t.Fatal(err)
		}
		if err := staleSharedCommit(c, c.nodes[3].n, l); err != nil {
			t.Fatal(err)
		}
	})
}

// A node that joins each group with no state catches up by a snapshot that
// the leader takes for it, and then leads.
func TestANewNodeCatchesUpByASnapshotAndLeads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newSimCluster(t, 5, 4, 3)
		defer c.close()
		p1 := c.lead(1)
		ta, tb, _, _ := distinctShardTenants(t, p1)
		c.createTables(p1, ta)
		c.mustExec(p1, tb, "INSERT INTO kv (id, v) VALUES (2, 20)")
		if err := c.nodes[1].n.checkpointer.Checkpoint(); err != nil {
			t.Fatalf("checkpoint node 1: %v", err)
		}
		const added = sim.NodeID(4)
		for _, g := range c.groups {
			if err := g.AddMember(added); err != nil {
				t.Fatal(err)
			}
		}
		c.open(added)
		c.caughtUp(added, 1)
		for i, g := range c.groups {
			if got := g.Info(added).CompactedLSN; got == 0 {
				t.Fatalf("the new node caught up on shard %q without a snapshot", AllShardIDs()[i])
			}
		}
		p4 := c.lead(added)
		if got := c.mustInts(p4, ta, "SELECT v FROM kv"); !slices.Equal(got, []int64{10}) {
			t.Fatalf("the new node reads %v of tenant A, want [10]", got)
		}
		if got := c.mustInts(p4, tb, "SELECT v FROM kv"); !slices.Equal(got, []int64{20}) {
			t.Fatalf("the new node reads %v of tenant B, want [20]", got)
		}
		if got := c.mustInts(p4, tenant.Key{}, "SELECT lim FROM plans"); !slices.Equal(got, []int64{100}) {
			t.Fatalf("the new node reads the SHARED rows %v, want [100]", got)
		}
		c.mustExec(p4, ta, "INSERT INTO kv (id, v) VALUES (3, 30)")
		c.mustDDL(p4, "CREATE TABLE more (id INT64, PRIMARY KEY (id))")
		c.mustExec(p4, tenant.Key{}, "INSERT INTO more (id) VALUES (1)")
		c.caughtUp(1, added)
		if err := c.agree(1, added); err != nil {
			t.Fatal(err)
		}
	})
}
