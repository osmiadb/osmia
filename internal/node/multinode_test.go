package node

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/sim"
)

// simCluster runs nodes over the simulated Journals of a
// journaltest.Cluster: one group for each shard, with a replica on each node
// of the cluster. It runs in a bubble of testing/synctest.
type simCluster struct {
	t           *testing.T
	sim         *journaltest.Cluster
	groups      []*journaltest.Group
	nodes       map[sim.NodeID]*simNode
	withMetrics bool
}

// simNode is a node of a simCluster.
type simNode struct {
	n     *Node
	ex    *background.Executor
	codes *[]int
	// proc is the Processor that Lead returned, or nil before Lead.
	proc *queryprocessor.Processor
	// reg is the metrics Registry of the node when opened with metrics.
	reg *metrics.Registry
	// hooks holds the Journal of each shard, by its ID.
	hooks map[string]*hookedLog
}

// hookedLog is a Journal that runs a function of the test once, before the
// next Append.
type hookedLog struct {
	journal.Log
	beforeAppend atomic.Pointer[func()]
}

func (l *hookedLog) Append(ctx context.Context, data []byte) (logentry.Appended, error) {
	if fn := l.beforeAppend.Swap(nil); fn != nil {
		(*fn)()
	}
	return l.Log.Append(ctx, data)
}

// newSimCluster returns a cluster of count nodes with a group for each
// shard, whose replicas are on the nodes 1 to members, and opens a node on
// each of those. The caller closes it.
func newSimCluster(t *testing.T, seed uint64, count, members int) *simCluster {
	t.Helper()
	return newSimClusterOpt(t, seed, count, members, false)
}

func newSimClusterOpt(t *testing.T, seed uint64, count, members int, withMetrics bool) *simCluster {
	t.Helper()
	c := &simCluster{
		t:           t,
		sim:         journaltest.NewCluster(journaltest.ClusterConfig{Seed: seed, Nodes: count}),
		nodes:       map[sim.NodeID]*simNode{},
		withMetrics: withMetrics,
	}
	ids := make([]sim.NodeID, members)
	for i := range ids {
		ids[i] = sim.NodeID(i + 1)
	}
	for _, id := range AllShardIDs() {
		c.groups = append(c.groups, c.sim.NewGroup(string(id), ids...))
	}
	for _, id := range ids {
		c.open(id)
	}
	return c
}

// open opens a node on the replicas of node.
func (c *simCluster) open(node sim.NodeID) *simNode {
	c.t.Helper()
	journals := map[ids.ShardID]journal.Log{}
	hooks := map[string]*hookedLog{}
	for i, id := range AllShardIDs() {
		h := &hookedLog{Log: c.groups[i].Log(node)}
		hooks[string(id)] = h
		journals[id] = h
	}
	var reg *metrics.Registry
	if c.withMetrics {
		var err error
		reg, err = metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			c.t.Fatalf("new metrics registry for node %d: %v", node, err)
		}
	}
	h, _, codes := testHalter()
	ex := background.New(background.Options{Clock: clock.Real{}})
	n, err := Open(Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop, Executor: ex, Journals: journals, Metrics: reg})
	if err != nil {
		c.t.Fatalf("open node %d: %v", node, err)
	}
	sn := &simNode{n: n, ex: ex, codes: codes, reg: reg, hooks: hooks}
	c.nodes[node] = sn
	return sn
}

// close closes the nodes, and then the cluster. It checks that no node
// stopped its process, and that the simulation kept the rules of Raft.
func (c *simCluster) close() {
	c.t.Helper()
	for _, id := range slices.Sorted(maps.Keys(c.nodes)) {
		i, sn := id, c.nodes[id]
		if err := sn.n.Close(context.Background(), false); err != nil {
			c.t.Errorf("close node %d: %v", i, err)
		}
		if err := sn.ex.Close(); err != nil {
			c.t.Errorf("close the executor of node %d: %v", i, err)
		}
		if len(*sn.codes) != 0 {
			c.t.Errorf("node %d stopped its process with the codes %v", i, *sn.codes)
		}
	}
	c.sim.Close()
	if err := c.sim.Err(); err != nil {
		c.t.Error(err)
	}
}

// moveLeaders moves the leadership of every shard to node, and waits until
// node leads each shard and is ready.
func (c *simCluster) moveLeaders(node sim.NodeID) {
	c.t.Helper()
	ctx, cancel := c.sim.Within(c.t.Context(), time.Minute)
	defer cancel()
	for _, g := range c.groups {
		for {
			id, err := g.WaitLeader(ctx)
			if err != nil {
				c.t.Fatal(err)
			}
			if id == node {
				break
			}
			if err := g.Transfer(node); err != nil {
				c.t.Fatal(err)
			}
			if err := c.sim.WaitUntil(ctx, func() bool {
				cur, ok := g.ReadyLeader()
				return !ok || cur != id
			}); err != nil {
				c.t.Fatalf("move the leadership of a shard from node %d to node %d: %v", id, node, err)
			}
		}
	}
}

// lead moves the leadership of every shard to node, and makes the node
// serve: Lead at its first term, and otherwise a wait until it started the
// term of each shard.
func (c *simCluster) lead(node sim.NodeID) *queryprocessor.Processor {
	c.t.Helper()
	c.moveLeaders(node)
	sn := c.nodes[node]
	ctx, cancel := c.sim.Within(c.t.Context(), time.Minute)
	defer cancel()
	if sn.proc == nil {
		p, err := sn.n.Lead(ctx)
		if err != nil {
			c.t.Fatalf("node %d leads: %v", node, err)
		}
		sn.proc = p
		return p
	}
	if err := c.sim.WaitUntil(ctx, func() bool { return sn.n.leadsAll() }); err != nil {
		c.t.Fatalf("node %d starts its terms: %v", node, err)
	}
	return sn.proc
}

// leadsAll reports whether n started the term of each shard.
func (n *Node) leadsAll() bool {
	for _, sh := range n.shards {
		if sh.currentAdj() == nil {
			return false
		}
	}
	return true
}

// caughtUp waits until each shard of node applied the entries that the
// leader of its group committed.
func (c *simCluster) caughtUp(node, leader sim.NodeID) {
	c.t.Helper()
	ctx, cancel := c.sim.Within(c.t.Context(), time.Minute)
	defer cancel()
	n := c.nodes[node].n
	for i, g := range c.groups {
		sh := n.shards[i]
		if err := c.sim.WaitUntil(ctx, func() bool {
			applied, err := sh.machine.Views().Applied()
			return err == nil && applied >= g.Info(leader).CommittedLSN
		}); err != nil {
			c.t.Fatalf("node %d applies the entries of shard %q: %v", node, sh.id, err)
		}
	}
}

// within returns a context of the test that ends after d of virtual time.
func (c *simCluster) within(d time.Duration) (context.Context, context.CancelFunc) {
	return c.sim.Within(c.t.Context(), d)
}

// execOn runs the statements sql in one batch of the tenant tn on p.
func execOn(ctx context.Context, p *queryprocessor.Processor, tn tenant.Key, sql ...string) error {
	steps := make([]queryprocessor.Step, len(sql))
	for i, s := range sql {
		steps[i] = queryprocessor.Step{SQL: s}
	}
	_, err := p.ExecuteTx(ctx, tn, steps, nil, nil)
	return err
}

// ddlOn runs the statements sql in one catalog transaction on p.
func ddlOn(ctx context.Context, p *queryprocessor.Processor, sql ...string) error {
	steps := make([]queryprocessor.Step, len(sql))
	for i, s := range sql {
		steps[i] = queryprocessor.Step{SQL: s}
	}
	_, _, err := p.ExecuteCatalogTx(ctx, steps, nil, nil)
	return err
}

// queryInts runs sql as a query of tn on p, and returns the first column of
// each row, as INT64.
func queryInts(ctx context.Context, p *queryprocessor.Processor, tn tenant.Key, sql string) ([]int64, error) {
	var rows collectRows
	if err := p.Query(ctx, tn, sql, nil, &rows); err != nil {
		return nil, err
	}
	out := make([]int64, len(rows.rows))
	for i, r := range rows.rows {
		out[i] = r[0].AsInt64()
	}
	return out, nil
}

// mustInts is queryInts that fails the test on an error.
func (c *simCluster) mustInts(p *queryprocessor.Processor, tn tenant.Key, sql string) []int64 {
	c.t.Helper()
	ctx, cancel := c.within(time.Minute)
	defer cancel()
	got, err := queryInts(ctx, p, tn, sql)
	if err != nil {
		c.t.Fatalf("query %q: %v", sql, err)
	}
	return got
}

// mustExec is execOn that fails the test on an error.
func (c *simCluster) mustExec(p *queryprocessor.Processor, tn tenant.Key, sql ...string) {
	c.t.Helper()
	ctx, cancel := c.within(time.Minute)
	defer cancel()
	if err := execOn(ctx, p, tn, sql...); err != nil {
		c.t.Fatalf("run %q: %v", sql, err)
	}
}

// mustDDL runs the statements sql in one catalog transaction on p, and fails
// the test on an error.
func (c *simCluster) mustDDL(p *queryprocessor.Processor, sql ...string) {
	c.t.Helper()
	ctx, cancel := c.within(time.Minute)
	defer cancel()
	if err := ddlOn(ctx, p, sql...); err != nil {
		c.t.Fatalf("run %q: %v", sql, err)
	}
}

// wantLeaderUnavailable fails the test unless err is LEADER_UNAVAILABLE.
func wantLeaderUnavailable(t *testing.T, what string, err error) {
	t.Helper()
	if reasonOf(err) != reasons.LeaderUnavailable {
		t.Fatalf("%s = %v, want LEADER_UNAVAILABLE", what, err)
	}
}

// agree checks that the State Machine of each shard has the same state on
// the nodes a and b at one LSN: the same digest, and the same leader time
// and catalog version, which the node starts its terms on.
func (c *simCluster) agree(a, b sim.NodeID) error {
	c.t.Helper()
	ctx, cancel := c.within(time.Minute)
	defer cancel()
	for i, id := range AllShardIDs() {
		var sa, sb shardState
		var serr error
		err := c.sim.WaitUntil(ctx, func() bool {
			sa, serr = stateOf(c.nodes[a].n.shards[i])
			if serr == nil {
				sb, serr = stateOf(c.nodes[b].n.shards[i])
			}
			return serr != nil || (sa.stable && sb.stable && sa.lsn == sb.lsn)
		})
		if err = errors.Join(err, serr); err != nil {
			return fmt.Errorf("read the states of shard %q on the nodes %d and %d: %w", id, a, b, err)
		}
		if sa != sb {
			return fmt.Errorf("the state of shard %q at LSN %d is %+v on node %d and %+v on node %d", id, sa.lsn, sa, a, sb, b)
		}
	}
	return nil
}

// shardState is the state of a shard of a node, as agree compares it.
type shardState struct {
	lsn        logentry.LSN
	digest     statemachine.Digest
	catalog    logentry.LSN
	leaderTime opt.Val[ids.Stamp]
	// stable is true when the shard applied no entry while the state was
	// read.
	stable bool
}

// stateOf reads the state of sh.
func stateOf(sh *shardUnit) (shardState, error) {
	views := sh.machine.Views()
	before, err := views.Applied()
	if err != nil {
		return shardState{}, err
	}
	st := shardState{catalog: views.CatalogVersion(), leaderTime: views.LeaderTime()}
	v, err := views.View()
	if err != nil {
		return shardState{}, err
	}
	st.digest, err = v.Digest()
	st.lsn = v.LSN()
	if err = errors.Join(err, v.Close()); err != nil {
		return shardState{}, err
	}
	after, err := views.Applied()
	st.stable = before == after && after == st.lsn
	return st, err
}
