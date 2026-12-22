package journaltest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/testkit/sim"
)

// The times of the Raft clock of each node. They count the elapsed time of
// the NodeClock of the node.
const (
	// tickInterval is the time between two ticks of a node. A leader sends
	// its heartbeats at each tick.
	tickInterval = 10 * time.Millisecond
	// electionTimeout is the least time after which a follower that hears
	// no leader starts an election. Each wait adds a random time up to
	// electionTimeout more. A leader that heard from no quorum in this time
	// steps down.
	electionTimeout = 150 * time.Millisecond
	// maxBatch is the most entries that one message carries.
	maxBatch = 64
	// defaultHorizon is the virtual time after which the driver stops.
	defaultHorizon = 10 * time.Minute
)

// epoch is the time of the true clock at virtual time 0.
var epoch = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)

// ClusterConfig configures a Cluster.
type ClusterConfig struct {
	// Seed decides every random choice of the run.
	Seed uint64
	// Nodes is the number of the nodes. They are the nodes 1 to Nodes.
	Nodes int
	// Mode is the mode of the Scheduler. When it is zero, the seed chooses.
	Mode sim.Mode
	// Policy is the policy of each link of the network.
	Policy sim.Policy
	// Horizon is the virtual time after which the simulation stops, so
	// that a wait that never ends fails. Zero means 10 minutes.
	Horizon time.Duration
	// Defects makes the Journal break its promises on purpose.
	Defects Defects
}

// Defects are bugs that a Journal of a Cluster has on purpose. A test that
// turns one on checks that the boundary tests catch it.
type Defects struct {
	// WaitByLSN makes WaitCommitted report the commit of each ticket whose
	// LSN is committed, whatever entry has the LSN.
	WaitByLSN bool
	// LocalRead makes ReadLSN return the committed LSN that the node knows,
	// without a confirmation from a quorum.
	LocalRead bool
	// EarlyReady makes a new leader ready at its election, before the first
	// entry of its term commits.
	EarlyReady bool
	// ReplayCovered makes Run install a snapshot that arrives while it
	// passes a batch of entries, and then pass the rest of the batch, which
	// the snapshot holds.
	ReplayCovered bool
	// StaleMembership makes a leader send the snapshot that it keeps to a
	// node that the membership of the snapshot does not have.
	StaleMembership bool
}

// Cluster is a simulation of several nodes in one process. Each Group is a
// Journal of one shard, with a replica on some of the nodes. The nodes talk
// over a sim.PacketNet, and keep the times of Raft on a sim.NodeClock each.
//
// A Cluster runs in a bubble of testing/synctest. Its driver steps the
// Scheduler only when every other goroutine of the bubble is durably
// blocked, and moves the clock of the bubble with the virtual time. So the
// same seed and the same calls give the same run. The calls of the test
// come from one goroutine at a time for that.
//
// The methods are safe for concurrent use.
type Cluster struct {
	cfg ClusterConfig
	s   *sim.Scheduler
	net *sim.PacketNet

	// mu guards the state of every Group and replica. Each event of the
	// Scheduler runs with mu held.
	mu     sync.Mutex
	clocks map[sim.NodeID]*sim.NodeClock
	nodes  []sim.NodeID
	groups map[string]*Group
	// order holds the groups in the order of their names.
	order []*Group
	// stepped is closed, and replaced, at the end of each event.
	stepped chan struct{}
	// settled is closed, and replaced, when the driver finishes synctest.Wait
	// for a caller of waitSettled. It is closed without replacement when the
	// driver returns.
	settled chan struct{}
	// wantSettle reports that a caller waits on settled.
	wantSettle bool
	closed     bool
	trace      bytes.Buffer
	// deferred holds the lines of the trace from the goroutines of Run. The
	// next event adds them in sorted order, so the trace does not depend on
	// which goroutine ran first.
	deferred []string
	// violations are the broken rules of Raft that the replicas saw.
	violations []string
	// driven is closed when the driver returned.
	driven chan struct{}
}

// NewCluster returns a Cluster of cfg.Nodes nodes, and starts its driver. It
// must run in a bubble of testing/synctest. The caller closes the Cluster.
func NewCluster(cfg ClusterConfig) *Cluster {
	if cfg.Nodes < 1 {
		panic(fmt.Sprintf("journaltest: a cluster has %d nodes; it must have at least 1", cfg.Nodes))
	}
	if cfg.Horizon <= 0 {
		cfg.Horizon = defaultHorizon
	}
	s := sim.NewScheduler(sim.SchedulerConfig{Seed: cfg.Seed, Budget: 100_000, Mode: cfg.Mode})
	c := &Cluster{
		cfg: cfg,
		s:   s,
		net: sim.NewPacketNet(s, sim.NetConfig{
			Seed:        cfg.Seed,
			Latency:     time.Millisecond,
			Jitter:      time.Millisecond,
			MaxInFlight: 4096,
			Policy:      cfg.Policy,
		}),
		clocks:  map[sim.NodeID]*sim.NodeClock{},
		groups:  map[string]*Group{},
		stepped: make(chan struct{}),
		settled: make(chan struct{}),
		driven:  make(chan struct{}),
	}
	for i := 1; i <= cfg.Nodes; i++ {
		id := sim.NodeID(i)
		c.nodes = append(c.nodes, id)
		c.clocks[id] = sim.NewNodeClock(s, sim.DrawClock(cfg.Seed, id, epoch))
		c.net.Attach(id, func(p sim.Packet) bool { return c.deliver(p) })
		s.At(0, sim.TickActor(id), func() { c.tick(id) })
	}
	//detcheck:allow the driver of the simulation runs beside the test, in its bubble.
	go c.drive()
	return c
}

// Now returns the virtual time of c.
func (c *Cluster) Now() time.Duration { return c.s.Now() }

// drive steps the Scheduler while c is open. Before each step, it waits
// until every other goroutine of the bubble is durably blocked. After a step
// that moved the virtual time, it sleeps for the same time, so the clock of
// the bubble, which the contexts of the test use, follows the virtual time.
func (c *Cluster) drive() {
	defer func() {
		c.mu.Lock()
		close(c.settled)
		c.mu.Unlock()
		close(c.driven)
	}()
	for {
		synctest.Wait()
		c.mu.Lock()
		closed := c.closed
		if closed || c.s.Now() > c.cfg.Horizon {
			c.mu.Unlock()
			return
		}
		if c.wantSettle {
			c.wantSettle = false
			close(c.settled)
			c.settled = make(chan struct{})
			c.mu.Unlock()
			continue
		}
		c.mu.Unlock()
		before := c.s.Now()
		if !c.s.Step() {
			return
		}
		if d := c.s.Now() - before; d > 0 {
			synctest.Sleep(d)
		}
	}
}

// event runs fn as an event of the Scheduler: with mu held, and the end of
// the event told to the waits of WaitUntil.
func (c *Cluster) event(fn func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if len(c.deferred) > 0 {
		slices.Sort(c.deferred)
		for _, line := range c.deferred {
			c.tracef("%s", line)
		}
		c.deferred = c.deferred[:0]
	}
	fn()
	close(c.stepped)
	c.stepped = make(chan struct{})
}

// tracef adds a line to the trace. mu must be held.
func (c *Cluster) tracef(format string, args ...any) {
	fmt.Fprintf(&c.trace, "%d ", c.s.Now())
	fmt.Fprintf(&c.trace, format, args...)
	c.trace.WriteByte('\n')
}

// deferTracef adds a line to the trace at the next event. mu must be held.
func (c *Cluster) deferTracef(format string, args ...any) {
	c.deferred = append(c.deferred, fmt.Sprintf(format, args...))
}

// violatef records a broken rule of Raft. mu must be held.
func (c *Cluster) violatef(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	c.violations = append(c.violations, msg)
	c.tracef("VIOLATION %s", msg)
}

// Trace returns the trace of the run so far: the elections, the commits,
// the snapshots, and the faults, with their virtual times. Two runs of one
// seed with the same calls give the same trace.
func (c *Cluster) Trace() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return bytes.Clone(c.trace.Bytes())
}

// Err returns an error when a replica saw a broken rule of Raft: two leaders
// in one term, two entries committed at one LSN, or a committed entry that a
// leader overwrote.
func (c *Cluster) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.violations) == 0 {
		return nil
	}
	return fmt.Errorf("the simulation broke the rules of Raft:\n%s", strings.Join(c.violations, "\n"))
}

// Close stops every replica and the driver. It waits until the driver
// returned.
func (c *Cluster) Close() {
	c.mu.Lock()
	if !c.closed {
		for _, g := range c.order {
			for _, id := range g.memberIDs() {
				if r := g.replicas[id]; !r.closed {
					r.closeLocked()
				}
			}
		}
		c.closed = true
	}
	c.mu.Unlock()
	<-c.driven
}

// envelope is the payload of a packet: a message of a replica of a group.
type envelope struct {
	group string
	m     message
}

// send sends m from one replica of g to another. mu must be held.
func (c *Cluster) send(g *Group, from, to sim.NodeID, m message) {
	c.net.Send(from, to, envelope{group: g.name, m: m})
}

// deliver gives a packet to its replica. It runs in the step of its arrival.
func (c *Cluster) deliver(p sim.Packet) bool {
	took := false
	c.event(func() {
		env := p.Payload.(envelope)
		g := c.groups[env.group]
		r := g.replicas[p.To]
		if r == nil || r.closed {
			return
		}
		took = true
		r.step(p.From, env.m)
	})
	return took
}

// tick runs a tick of each replica of node, and schedules the next tick.
func (c *Cluster) tick(node sim.NodeID) {
	c.event(func() {
		for _, g := range c.order {
			if r := g.replicas[node]; r != nil && !r.closed {
				r.tick()
			}
		}
	})
	c.s.After(tickInterval, sim.TickActor(node), func() { c.tick(node) })
}

// Isolate cuts every link to and from node.
func (c *Cluster) Isolate(node sim.NodeID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.nodes {
		if o != node {
			c.net.Cut(node, o, sim.ResetOnHeal)
			c.net.Cut(o, node, sim.ResetOnHeal)
		}
	}
	c.tracef("isolate %d", node)
}

// Heal heals every link to and from node.
func (c *Cluster) Heal(node sim.NodeID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.nodes {
		if o != node {
			c.net.Heal(node, o)
			c.net.Heal(o, node)
		}
	}
	c.tracef("heal %d", node)
}

// Cut cuts the link from one node to another until Heal of either node. The
// other direction still carries messages.
func (c *Cluster) Cut(from, to sim.NodeID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.net.Cut(from, to, sim.ResetOnHeal)
	c.tracef("cut %d->%d", from, to)
}

// Restart stops the replicas on node, and starts them again on what they
// stored: their term, their vote, their log, and the snapshot that they
// keep. The Logs of the stopped replicas are closed.
func (c *Cluster) Restart(node sim.NodeID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.restartLocked(node)
}

// RestartAll restarts every node.
func (c *Cluster) RestartAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range c.nodes {
		c.restartLocked(id)
	}
}

func (c *Cluster) restartLocked(node sim.NodeID) {
	for _, g := range c.order {
		old := g.replicas[node]
		if old == nil {
			continue
		}
		if !old.closed {
			old.closeLocked()
		}
		g.replicas[node] = newReplica(g, node, old.d, old.incarnation+1)
	}
	c.tracef("restart %d", node)
}

// Advance waits until d of virtual time passed.
func (c *Cluster) Advance(d time.Duration) {
	done := make(chan struct{})
	c.s.After(d, "journaltest/advance", func() { close(done) })
	<-done
}

// errVirtualDeadline is the cause of the end of a context of Within.
var errVirtualDeadline = errors.New("the virtual time of the wait passed")

// Within returns a context that ends after d of virtual time, with a cause
// that says so, and a function that ends it.
func (c *Cluster) Within(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	e := c.s.After(d, "journaltest/deadline", func() { cancel(fmt.Errorf("%w: %s", errVirtualDeadline, d)) })
	return ctx, func() {
		e.Cancel()
		cancel(context.Canceled)
	}
}

// waitSettled waits until the driver has observed every other goroutine of
// the bubble durably blocked, without stepping the Scheduler. It returns at
// once after the driver returned.
func (c *Cluster) waitSettled() {
	c.mu.Lock()
	c.wantSettle = true
	s := c.settled
	c.mu.Unlock()
	<-s
}

// WaitUntil waits until cond reports true. It calls cond without a lock of
// c, after every other goroutine of the bubble is durably blocked, on entry
// and after each step of the simulation, so cond can call the methods of the
// Logs and of c and sees a settled state. It returns the cause of the end
// of ctx when ctx ends first.
func (c *Cluster) WaitUntil(ctx context.Context, cond func() bool) error {
	for {
		c.waitSettled()
		if cond() {
			return nil
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		c.mu.Lock()
		ch := c.stepped
		c.mu.Unlock()
		//detcheck:allow the wait ends at the next step or at the end of ctx, and either end checks cond again
		select {
		case <-ctx.Done():
		case <-ch:
		}
	}
}

// Group is the Journal of one shard: a Raft group with a replica on some of
// the nodes of a Cluster. Log of a node gives the Journal of the shard on
// that node.
type Group struct {
	c    *Cluster
	name string
	// replicas holds the replica of each node that is a member, or was
	// added to the group.
	replicas map[sim.NodeID]*replica
	// leaders holds the leader of each term, to check that a term has one
	// leader.
	leaders map[uint64]sim.NodeID
	// committed holds the term of the entry that commits at each LSN, to
	// check that one LSN commits one entry.
	committed map[uint64]uint64
}

// NewGroup returns a group named name with a replica on each of members.
// The replicas elect a leader by themselves.
func (c *Cluster) NewGroup(name string, members ...sim.NodeID) *Group {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.groups[name] != nil {
		panic(fmt.Sprintf("journaltest: the cluster has a group %q already", name))
	}
	if len(members) == 0 {
		members = c.nodes
	}
	g := &Group{c: c, name: name, replicas: map[sim.NodeID]*replica{}, leaders: map[uint64]sim.NodeID{}, committed: map[uint64]uint64{}}
	sorted := slices.Sorted(slices.Values(members))
	for _, id := range sorted {
		if c.clocks[id] == nil {
			panic(fmt.Sprintf("journaltest: the cluster has no node %d", id))
		}
		g.replicas[id] = newReplica(g, id, &disk{snapMembers: sorted}, 0)
	}
	c.groups[name] = g
	c.order = append(c.order, g)
	slices.SortFunc(c.order, func(a, b *Group) int { return strings.Compare(a.name, b.name) })
	return g
}

// Cluster returns the Cluster of g.
func (g *Group) Cluster() *Cluster { return g.c }

// memberIDs returns the nodes that have a replica of g, in order. mu must
// be held.
func (g *Group) memberIDs() []sim.NodeID {
	return slices.Sorted(maps.Keys(g.replicas))
}

// Log returns the Journal of the group on node: its replica since its last
// restart. It panics when node has no replica of the group.
func (g *Group) Log(node sim.NodeID) journal.Log {
	g.c.mu.Lock()
	defer g.c.mu.Unlock()
	r := g.replicas[node]
	if r == nil {
		panic(fmt.Sprintf("journaltest: node %d has no replica of the group %q", node, g.name))
	}
	return r
}

// Replicas returns the nodes that have a replica of the group.
func (g *Group) Replicas() []sim.NodeID {
	g.c.mu.Lock()
	defer g.c.mu.Unlock()
	return g.memberIDs()
}

// ReadyLeader returns the node whose replica leads the group and is ready,
// in the highest term. It reports false when no replica is.
func (g *Group) ReadyLeader() (sim.NodeID, bool) {
	g.c.mu.Lock()
	defer g.c.mu.Unlock()
	r := g.leaderLocked(true)
	if r == nil {
		return 0, false
	}
	return r.id, true
}

// WaitLeader waits until a replica leads the group and is ready, and
// returns its node.
func (g *Group) WaitLeader(ctx context.Context) (sim.NodeID, error) {
	var id sim.NodeID
	err := g.c.WaitUntil(ctx, func() bool {
		var ok bool
		id, ok = g.ReadyLeader()
		return ok
	})
	if err != nil {
		return 0, fmt.Errorf("wait for a ready leader of the group %q: %w", g.name, err)
	}
	return id, nil
}

// Campaign makes the replica on node start an election at once.
func (g *Group) Campaign(node sim.NodeID) {
	g.c.mu.Lock()
	defer g.c.mu.Unlock()
	g.c.tracef("%s campaign %d", g.name, node)
	if r := g.replicas[node]; r != nil && !r.closed {
		r.campaign()
	}
}

// Transfer makes the leader of the group in the highest term hand the leadership to the replica
// on node. The leader refuses entries from the call until it steps down, or
// until an election timeout passed. It fails when no replica leads.
func (g *Group) Transfer(node sim.NodeID) error {
	g.c.mu.Lock()
	defer g.c.mu.Unlock()
	r := g.leaderLocked(false)
	if r == nil {
		return fmt.Errorf("transfer the leadership of the group %q to node %d: no replica leads the group", g.name, node)
	}
	g.c.tracef("%s transfer %d->%d", g.name, r.id, node)
	return r.transfer(node)
}

// leaderLocked returns the replica that leads the group in the highest
// term, and is ready when ready is set, or nil. A replica that a partition
// cut off can still lead an older term. mu must be held.
func (g *Group) leaderLocked(ready bool) *replica {
	var best *replica
	for _, id := range g.memberIDs() {
		r := g.replicas[id]
		if !r.closed && r.role == leader && (r.ready || !ready) && (best == nil || r.d.term > best.d.term) {
			best = r
		}
	}
	return best
}

// AddMember adds a replica of the group on node, with no state. The leader
// of the group in the highest term appends the new membership, and sends the new replica a
// snapshot when it dropped the entries that the replica needs. It fails
// when no replica leads and is ready, when the leader has a change of the
// membership that is not committed, or when node has a replica already.
func (g *Group) AddMember(node sim.NodeID) error {
	g.c.mu.Lock()
	defer g.c.mu.Unlock()
	if g.c.clocks[node] == nil {
		return fmt.Errorf("add node %d to the group %q: the cluster has no such node", node, g.name)
	}
	if g.replicas[node] != nil {
		return fmt.Errorf("add node %d to the group %q: the node has a replica already", node, g.name)
	}
	r := g.leaderLocked(true)
	if r == nil {
		return fmt.Errorf("add node %d to the group %q: no replica leads the group and is ready", node, g.name)
	}
	if err := r.addMember(node); err != nil {
		return err
	}
	g.replicas[node] = newReplica(g, node, &disk{}, 0)
	g.c.tracef("%s add %d", g.name, node)
	return nil
}

// Info is the state of a replica, for the checks of a test.
type Info struct {
	// LastLSN is the LSN of the last entry in the log, committed or not.
	LastLSN logentry.LSN
	// CommittedLSN is the LSN of the last committed entry that the replica
	// knows.
	CommittedLSN logentry.LSN
	// CompactedLSN is the LSN of the last entry that the replica dropped
	// from its log: after a checkpoint, or in a snapshot that it installed.
	CompactedLSN logentry.LSN
	// KeptSnapshotLSN is the LSN of the snapshot that the replica keeps, or
	// 0.
	KeptSnapshotLSN logentry.LSN
	// Members are the members of the group that the replica knows.
	Members []sim.NodeID
}

// Info returns the state of the replica on node.
func (g *Group) Info(node sim.NodeID) Info {
	g.c.mu.Lock()
	defer g.c.mu.Unlock()
	r := g.replicas[node]
	if r == nil {
		panic(fmt.Sprintf("journaltest: node %d has no replica of the group %q", node, g.name))
	}
	in := Info{
		LastLSN:      r.d.lastLSN(),
		CommittedLSN: r.d.lsnAt(r.commit),
		CompactedLSN: r.d.snapLSN,
		Members:      slices.Clone(r.d.members()),
	}
	if r.d.kept != nil {
		in.KeptSnapshotLSN = r.d.kept.lsn
	}
	return in
}
