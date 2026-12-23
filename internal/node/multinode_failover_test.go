package node

import (
	"context"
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
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/sim"
)

// groupOf returns the group of the shard id.
func (c *simCluster) groupOf(id string) *journaltest.Group {
	for i, sid := range AllShardIDs() {
		if sid == ids.ShardID(id) {
			return c.groups[i]
		}
	}
	c.t.Fatalf("no shard %q", id)
	return nil
}

// createTables creates a tenant table kv and a SHARED table plans on p, and
// writes a row of each.
func (c *simCluster) createTables(p *queryprocessor.Processor, ta tenant.Key) {
	c.t.Helper()
	c.mustDDL(p,
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE kv (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		"CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED")
	c.mustExec(p, ta, "INSERT INTO kv (id, v) VALUES (1, 10)")
	c.mustExec(p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (1, 100)")
}

// A transaction of the leader whose commit appends its entry after a
// partition cut the leader off does not commit. The new leader
// writes another entry at the same LSN in a later term, and the old leader,
// which comes back, drops its entry for that one. When it leads again, in
// a new term on the Query Processor that it had, it reads the writes of the
// new leader, and not its own lost write, and it writes again, also DDL that
// takes an object ID after the ones of the other leader. Then every node has
// the same state.
func TestANewLeaderReplacesTheEntryThatTheOldLeaderDidNotCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newSimCluster(t, 2, 3, 3)
		defer c.close()
		p1 := c.lead(1)
		ta, _, shardA, _ := distinctShardTenants(t, p1)
		c.createTables(p1, ta)
		g := c.groupOf(shardA)

		isolate := func() { c.sim.Isolate(1) }
		c.nodes[1].hooks[shardA].beforeAppend.Store(&isolate)
		ctx, cancel := c.within(time.Minute)
		err := execOn(ctx, p1, ta, "INSERT INTO kv (id, v) VALUES (2, 20)")
		cancel()
		if r := reasonOf(err); r != reasons.CommitResultUnknown && r != reasons.LeaderUnavailable {
			t.Fatalf("the commit of the cut off leader = %v, want COMMIT_RESULT_UNKNOWN or LEADER_UNAVAILABLE", err)
		}
		lost := g.Info(1).LastLSN
		if lost <= g.Info(1).CommittedLSN {
			t.Fatalf("the cut off leader committed its entry at LSN %d", lost)
		}

		p2 := c.lead(2)
		if got := c.mustInts(p2, ta, "SELECT id FROM kv ORDER BY id"); !slices.Equal(got, []int64{1}) {
			t.Fatalf("the new leader reads the rows %v, want [1]", got)
		}
		c.mustExec(p2, ta, "INSERT INTO kv (id, v) VALUES (3, 30)")
		c.mustExec(p2, tenant.Key{}, "UPDATE plans SET lim = 200 WHERE id = 1")
		c.mustDDL(p2, "CREATE TABLE second (id INT64, PRIMARY KEY (id))")
		c.mustExec(p2, tenant.Key{}, "INSERT INTO second (id) VALUES (2)")
		if got := g.Info(2).CommittedLSN; got < lost {
			t.Fatalf("the new leader committed up to LSN %d, want at least the LSN %d of the lost entry", got, lost)
		}

		c.sim.Heal(1)
		c.caughtUp(1, 2)
		p1 = c.lead(1)
		if got := c.mustInts(p1, ta, "SELECT id FROM kv ORDER BY id"); !slices.Equal(got, []int64{1, 3}) {
			t.Fatalf("the old leader in its new term reads the rows %v, want [1 3]", got)
		}
		if got := c.mustInts(p1, tenant.Key{}, "SELECT lim FROM plans"); !slices.Equal(got, []int64{200}) {
			t.Fatalf("the old leader in its new term reads the SHARED rows %v, want [200]", got)
		}
		c.mustDDL(p1, "CREATE TABLE third (id INT64, PRIMARY KEY (id))")
		c.mustExec(p1, tenant.Key{}, "INSERT INTO third (id) VALUES (3)")
		if got := c.mustInts(p1, tenant.Key{}, "SELECT id FROM second"); !slices.Equal(got, []int64{2}) {
			t.Fatalf("after a DDL of the new term, the table of the other leader has the rows %v, want [2]", got)
		}
		if got := c.mustInts(p1, tenant.Key{}, "SELECT id FROM third"); !slices.Equal(got, []int64{3}) {
			t.Fatalf("the table of the DDL of the new term has the rows %v, want [3]", got)
		}
		c.mustExec(p1, ta, "INSERT INTO kv (id, v) VALUES (4, 40)")
		if got := c.mustInts(p1, ta, "SELECT id FROM kv ORDER BY id"); !slices.Equal(got, []int64{1, 3, 4}) {
			t.Fatalf("the old leader after its write reads the rows %v, want [1 3 4]", got)
		}
		for _, other := range []sim.NodeID{2, 3} {
			c.caughtUp(other, 1)
			if err := c.agree(1, other); err != nil {
				t.Fatal(err)
			}
		}
	})
}

// A leader that a partition cut off reads nothing: after the new leader
// changed a row, a query and a transaction on the old leader fail with
// LEADER_UNAVAILABLE, and none reads the old value.
func TestALeaderThatAPartitionCutOffReadsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newSimCluster(t, 3, 3, 3)
		defer c.close()
		p1 := c.lead(1)
		ta, _, _, _ := distinctShardTenants(t, p1)
		c.createTables(p1, ta)

		c.sim.Isolate(1)
		p2 := c.lead(2)
		c.mustExec(p2, tenant.Key{}, "UPDATE plans SET lim = 200 WHERE id = 1")
		c.mustExec(p2, ta, "UPDATE kv SET v = 11 WHERE id = 1")

		ctx, cancel := c.within(time.Minute)
		defer cancel()
		_, err := queryInts(ctx, p1, tenant.Key{}, "SELECT lim FROM plans")
		wantLeaderUnavailable(t, "a query of a SHARED table on the cut off leader", err)
		_, err = queryInts(ctx, p1, ta, "SELECT v FROM kv")
		wantLeaderUnavailable(t, "a query of a tenant table on the cut off leader", err)
		err = execOn(ctx, p1, ta, "UPDATE kv SET v = 12 WHERE id = 1")
		wantLeaderUnavailable(t, "a transaction on the cut off leader", err)
		if got := c.mustInts(p2, ta, "SELECT v FROM kv"); !slices.Equal(got, []int64{11}) {
			t.Fatalf("the new leader reads %v, want [11]", got)
		}
		c.sim.Heal(1)
	})
}

// A leader that stops leading ends what it serves at once: an interactive
// transaction that waits for its client fails at its next statement with
// LEADER_UNAVAILABLE, and its snapshot is released; a worker of a Consumer
// is detached with LEADER_UNAVAILABLE; and a new transaction fails.
func TestALeaderThatStopsLeadingEndsItsRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newSimCluster(t, 6, 3, 3)
		defer c.close()
		p1 := c.lead(1)
		ta, _, shardA, _ := distinctShardTenants(t, p1)
		c.createTables(p1, ta)
		c.mustDDL(p1, "CREATE STREAM s", "CREATE CONSUMER c ON s")
		n1 := c.nodes[1].n
		ctx, cancel := c.within(time.Minute)
		defer cancel()
		w, err := n1.Delivery().Subscribe(ctx, "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		sh := n1.byID[ids.ShardID(shardA)]
		err = p1.Transaction(ctx, queryprocessor.Begin{Tenant: ta, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
			if _, err := it.Execute(queryprocessor.Step{SQL: "SELECT v FROM kv"}); err != nil {
				return queryprocessor.Rollback, err
			}
			c.sim.Isolate(1)
			// The end of the term releases the snapshot of the transaction.
			if err := c.sim.WaitUntil(ctx, func() bool { return sh.currentAdj() == nil && sh.proc.Snapshots().Len() == 0 }); err != nil {
				t.Fatalf("wait until node 1 stops leading shard %q and releases the snapshots of its Processor: %v", shardA, err)
			}
			_, err := it.Execute(queryprocessor.Step{SQL: "SELECT v FROM kv"})
			wantLeaderUnavailable(t, "a statement after the end of the term", err)
			return queryprocessor.Rollback, nil
		})
		wantLeaderUnavailable(t, "the transaction after the end of the term", err)
		_, err = w.Next(ctx)
		wantLeaderUnavailable(t, "the next delivery after the end of the term", err)
		err = execOn(ctx, p1, ta, "INSERT INTO kv (id, v) VALUES (7, 70)")
		wantLeaderUnavailable(t, "a transaction after the end of the term", err)
		_, err = n1.Delivery().Subscribe(ctx, "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		wantLeaderUnavailable(t, "Subscribe after the end of the term", err)
		c.sim.Heal(1)
	})
}

// A Data Shard whose node no longer leads Shard 0 commits no write that read
// SHARED tables: the history of the SHARED writes of the node can miss the
// writes of the new leader of Shard 0, so the commit fails with
// LEADER_UNAVAILABLE.
func TestAWriteThatReadSharedTablesNeedsTheLeaderOfShard0(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newSimCluster(t, 7, 3, 3)
		defer c.close()
		p1 := c.lead(1)
		ta, _, shardA, _ := distinctShardTenants(t, p1)
		c.createTables(p1, ta)
		n1 := c.nodes[1].n
		g0 := c.groupOf(string(shardmap.GlobalID))
		if err := g0.Transfer(2); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := c.within(time.Minute)
		defer cancel()
		if err := c.sim.WaitUntil(ctx, func() bool {
			id, ok := g0.ReadyLeader()
			return ok && id == 2 && n1.global.currentAdj() == nil
		}); err != nil {
			t.Fatalf("move the leadership of Shard 0 to node 2: %v", err)
		}
		sh := n1.byID[ids.ShardID(shardA)]
		key := []byte("node test key")
		adj := sh.currentAdj()
		appended := adj.AppendedLSN()
		_, err := shardAdjudicator{termAdjudicator{n: n1, sh: sh}}.Commit(ctx, commitrequest.Request{
			Tenant:             refTenantOf(ta),
			Snapshot:           sh.log.CommittedLSN(),
			Writes:             []commitrequest.Range{commitrequest.Point(key)},
			Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: []byte("x")}},
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
			SharedSnapshot:     opt.Some(n1.global.log.CommittedLSN()),
			SharedReads:        []commitrequest.Range{{Lower: []byte{0}, Upper: []byte{0xff, 0xff, 0xff, 0xff}}},
			DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
		})
		wantLeaderUnavailable(t, "a write that read SHARED tables on a node that does not lead Shard 0", err)
		if got := adj.AppendedLSN(); got != appended {
			t.Fatalf("the failed write appended entries up to LSN %d, want none after LSN %d", got, appended)
		}
		ended, end := context.WithCancel(ctx)
		end()
		if err := adj.WaitRefTickets(ended, refTenantOf(ta)); err != nil {
			t.Fatalf("the failed write kept the ticket of its tenant: %v", err)
		}
	})
}

// pausingRows calls pause at the first row, as a client that waits before it
// reads the next row.
type pausingRows struct {
	rows  int
	pause func()
}

func (r *pausingRows) Columns([]exec.Column) error { return nil }

func (r *pausingRows) Row([]types.Value) error {
	r.rows++
	if r.rows == 1 {
		r.pause()
	}
	return nil
}

// A query across the tenants that a client reads slowly holds a view of
// each shard that it reads. When one of those shards stops leading, while
// the node still leads Meta, the end of its term ends the query at once:
// its views close, so that the shard can install a snapshot, and the query
// fails with LEADER_UNAVAILABLE.
func TestTheEndOfATermEndsAQueryAcrossTheTenantsThatReadsTheShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newSimCluster(t, 8, 3, 3)
		defer c.close()
		p1 := c.lead(1)
		ta, tb, shardA, _ := distinctShardTenants(t, p1)
		c.createTables(p1, ta)
		c.mustExec(p1, tb, "INSERT INTO kv (id, v) VALUES (2, 20)")
		n1 := c.nodes[1].n
		sh, g := n1.byID[ids.ShardID(shardA)], c.groupOf(shardA)
		ctx, cancel := c.within(time.Minute)
		defer cancel()
		rows := &pausingRows{pause: func() {
			term := sh.currentAdj()
			if err := g.Transfer(2); err != nil {
				t.Fatal(err)
			}
			// The term stops its waits after its Processor ended the
			// requests in progress.
			if err := c.sim.WaitUntil(ctx, func() bool { return isClosed(term.Stopped()) }); err != nil {
				t.Fatalf("move the leadership of shard %q to node 2: %v", shardA, err)
			}
		}}
		err := p1.Query(ctx, tenant.Key{}, "CROSS TENANT SELECT id FROM kv", nil, rows)
		wantLeaderUnavailable(t, "a query across the tenants after one of its shards stopped leading", err)
		if n1.meta.currentAdj() == nil {
			t.Fatal("node 1 stopped leading Meta")
		}
	})
}
