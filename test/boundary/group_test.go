package boundary_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/testkit/sim"
)

// waitTime is the most virtual time that one wait of a scenario takes.
const waitTime = 10 * time.Second

// scene is a group of nodes that a scenario drives in a fixed order, in a
// bubble of testing/synctest. Each scenario returns the first broken promise
// as an error, so a test of a seeded defect can check that it fails.
type scene struct {
	ctx  context.Context
	c    *journaltest.Cluster
	g    *journaltest.Group
	sms  map[sim.NodeID]*stateMachine
	runs map[sim.NodeID]*journaltest.Run
	// staleFollower makes snapshotToRunningFollower run the follower on a
	// State Machine that keeps its state across InstallSnapshot.
	staleFollower bool
}

// newScene returns a scene on a group of the nodes members of a new cluster
// of cfg. The test closes the cluster at its end.
func newScene(t *testing.T, cfg journaltest.ClusterConfig, members ...sim.NodeID) *scene {
	c := journaltest.NewCluster(cfg)
	t.Cleanup(c.Close)
	return sceneOn(t, c.NewGroup("shard_0", members...))
}

// sceneOn returns a scene on g. The test stops the runs of the scene at its
// end, and fails when the simulation broke a rule of Raft.
func sceneOn(t *testing.T, g *journaltest.Group) *scene {
	c := g.Cluster()
	t.Cleanup(func() {
		if err := c.Err(); err != nil {
			t.Error(err)
		}
	})
	sc := &scene{ctx: t.Context(), c: c, g: g, sms: map[sim.NodeID]*stateMachine{}, runs: map[sim.NodeID]*journaltest.Run{}}
	t.Cleanup(func() {
		for _, id := range slices.Sorted(maps.Keys(sc.runs)) {
			_ = sc.runs[id].Stop()
		}
	})
	return sc
}

// within returns a context that ends after waitTime of virtual time.
func (sc *scene) within() (context.Context, context.CancelFunc) {
	return sc.c.Within(sc.ctx, waitTime)
}

// log returns the Journal of the group on node.
func (sc *scene) log(node sim.NodeID) journal.Log { return sc.g.Log(node) }

// leader waits for a ready leader, and returns it and the other members.
func (sc *scene) leader() (sim.NodeID, []sim.NodeID, error) {
	ctx, cancel := sc.within()
	defer cancel()
	id, err := sc.g.WaitLeader(ctx)
	if err != nil {
		return 0, nil, err
	}
	var others []sim.NodeID
	for _, o := range sc.g.Replicas() {
		if o != id {
			others = append(others, o)
		}
	}
	return id, others, nil
}

// until waits until cond reports true.
func (sc *scene) until(what string, cond func() bool) error {
	ctx, cancel := sc.within()
	defer cancel()
	if err := sc.c.WaitUntil(ctx, cond); err != nil {
		return fmt.Errorf("wait until %s: %w", what, err)
	}
	return nil
}

// start runs the Journal of node on sm.
func (sc *scene) start(node sim.NodeID, sm *stateMachine) {
	sc.sms[node] = sm
	sc.runs[node] = journaltest.Start(sc.ctx, sc.log(node), sm)
}

// startAll runs the Journal of each node of the group on a new stateMachine.
func (sc *scene) startAll() {
	for _, id := range sc.g.Replicas() {
		sc.start(id, newStateMachine(sc.log(id)))
	}
}

// waitApplied waits until the state machine of node has the entries up to
// lsn.
func (sc *scene) waitApplied(node sim.NodeID, lsn logentry.LSN) error {
	ctx, cancel := sc.within()
	defer cancel()
	if err := sc.runs[node].WaitApplied(ctx, lsn); err != nil {
		return fmt.Errorf("node %d: %w", node, err)
	}
	return nil
}

// commit appends the entries on node, and waits until each is committed.
func (sc *scene) commit(node sim.NodeID, entries ...[]byte) (logentry.LSN, error) {
	var last logentry.LSN
	for _, data := range entries {
		res, err := sc.log(node).Append(sc.ctx, data)
		if err != nil {
			return 0, fmt.Errorf("Append(%q) on node %d: %w", data, node, err)
		}
		var ticket logentry.Ticket
		switch v := res.(type) {
		case logentry.Accepted:
			ticket = v.Ticket
		case logentry.Full:
			return 0, fmt.Errorf("Append(%q) on node %d returned Full; expected Accepted", data, node)
		default:
			return 0, fmt.Errorf("Append(%q) on node %d returned unexpected result %T", data, node, res)
		}
		if err := sc.waitCommitted(node, ticket); err != nil {
			return 0, err
		}
		last = ticket.LSN()
	}
	return last, nil
}

// waitCommitted waits for the commit of ticket on node.
func (sc *scene) waitCommitted(node sim.NodeID, ticket logentry.Ticket) error {
	ctx, cancel := sc.within()
	defer cancel()
	if err := sc.log(node).WaitCommitted(ctx, ticket); err != nil {
		return fmt.Errorf("WaitCommitted of LSN %d in term %d on node %d: %w", ticket.LSN(), ticket.Term(), node, err)
	}
	return nil
}

// waitFate returns the error of WaitCommitted of ticket on node.
func (sc *scene) waitFate(node sim.NodeID, ticket logentry.Ticket) error {
	ctx, cancel := sc.within()
	defer cancel()
	return sc.log(node).WaitCommitted(ctx, ticket)
}

// learnsLost waits until WaitCommitted of ticket on node reports the entry
// lost. A node that does not lead the term of ticket reports at once what it
// knows, so the wait asks again after each step, until the node learns the
// commit that replaced the entry.
func (sc *scene) learnsLost(node sim.NodeID, ticket logentry.Ticket) error {
	var last error
	err := sc.until(fmt.Sprintf("node %d knows that the entry at LSN %d of term %d is lost", node, ticket.LSN(), ticket.Term()), func() bool {
		last = sc.log(node).WaitCommitted(sc.ctx, ticket)
		return !errors.Is(last, journal.ErrCommitUnknown)
	})
	if err != nil {
		return err
	}
	if !errors.Is(last, journal.ErrEntryLost) {
		return fmt.Errorf("WaitCommitted on node %d of the entry at LSN %d of term %d that a later term replaced = %s, want ErrEntryLost", node, ticket.LSN(), ticket.Term(), show(last))
	}
	return nil
}

// leading waits until node leads, and returns its first state as a leader:
// the state after the step that made it the leader.
func (sc *scene) leading(node sim.NodeID) (journal.LeaderState, error) {
	var st journal.LeaderState
	err := sc.until(fmt.Sprintf("node %d leads", node), func() bool {
		st, _ = sc.log(node).LeaderState()
		return st.Leading
	})
	return st, err
}

// ready waits until node leads and is ready.
func (sc *scene) ready(node sim.NodeID) (journal.LeaderState, error) {
	var st journal.LeaderState
	err := sc.until(fmt.Sprintf("node %d leads and is ready", node), func() bool {
		st, _ = sc.log(node).LeaderState()
		return st.Ready
	})
	return st, err
}

// checkStates checks that the state machine of each node has want.
func (sc *scene) checkStates(want [][]byte) error {
	for _, id := range slices.Sorted(maps.Keys(sc.sms)) {
		sm := sc.sms[id]
		if err := sm.err(); err != nil {
			return fmt.Errorf("node %d: %w", id, err)
		}
		if err := sm.checkState(want); err != nil {
			return fmt.Errorf("node %d: %w", id, err)
		}
	}
	return nil
}

// scenario is a case that only a group of nodes has, in a fixed order.
type scenario struct {
	name string
	// nodes is the number of the nodes of the cluster, and members the
	// nodes of the group, or all of them when it is nil.
	nodes   int
	members []sim.NodeID
	run     func(sc *scene) error
}

var scenarios = []scenario{
	{name: "a new leader with an entry of the old leader", nodes: 3, run: newLeaderWithOldEntry},
	{name: "a lost proposal and one LSN for two entries", nodes: 3, run: oneLSNForTwoEntries},
	{name: "a read on an old leader", nodes: 3, run: readOnOldLeader},
	{name: "a snapshot to a running follower", nodes: 3, run: snapshotToRunningFollower},
	{name: "a snapshot to a new node", nodes: 4, members: []sim.NodeID{1, 2, 3}, run: snapshotToNewNode},
}

// runScenario runs sc on a new cluster of cfg in a bubble, and returns its
// error.
func runScenario(t *testing.T, s scenario, cfg journaltest.ClusterConfig, staleFollower bool) (err error) {
	cfg.Nodes = s.nodes
	cfg.Horizon = time.Minute
	synctest.Test(t, func(t *testing.T) {
		sc := newScene(t, cfg, s.members...)
		sc.staleFollower = staleFollower
		if err = s.run(sc); err != nil {
			err = fmt.Errorf("%w\nthe end of the trace:\n%s", err, traceTail(sc.c.Trace(), 60))
		}
	})
	return err
}

// show returns the text of err, or "nil".
func show(err error) string {
	if err == nil {
		return "nil"
	}
	return err.Error()
}

// traceTail returns the last n lines of trace.
func traceTail(trace []byte, n int) string {
	lines := strings.Split(strings.TrimSuffix(string(trace), "\n"), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}

// newLeaderWithOldEntry checks a new leader whose log has an entry of the
// old leader that is not committed. The new leader is ready only when the
// first entry of its term commits, and that commits the entry of the old
// leader before ReadyLSN.
func newLeaderWithOldEntry(sc *scene) error {
	old, others, err := sc.leader()
	if err != nil {
		return err
	}
	next, other := others[0], others[1]
	if _, err := sc.commit(old, payloads(1, 2)...); err != nil {
		return err
	}
	// The entry reaches next only, and the old leader does not hear that it
	// did.
	sc.c.Cut(old, other)
	sc.c.Cut(next, old)
	res, err := sc.log(old).Append(sc.ctx, payload(3))
	if err != nil {
		return err
	}
	var ticket logentry.Ticket
	switch v := res.(type) {
	case logentry.Accepted:
		ticket = v.Ticket
	case logentry.Full:
		return errors.New("Append returned Full; expected Accepted")
	default:
		return fmt.Errorf("Append returned unexpected result %T", res)
	}
	if err := sc.until("the next leader has the entry of the old leader", func() bool { return sc.g.Info(next).LastLSN == ticket.LSN() }); err != nil {
		return err
	}
	sc.c.Isolate(old)
	sc.g.Campaign(next)
	st, err := sc.leading(next)
	if err != nil {
		return err
	}
	if st.Ready {
		return fmt.Errorf("the new leader is ready at its election, before the first entry of its term committed: %+v", st)
	}
	if st, err = sc.ready(next); err != nil {
		return err
	}
	if err := sc.waitCommitted(next, ticket); err != nil {
		return err
	}
	if ticket.LSN() > st.ReadyLSN {
		return fmt.Errorf("the entry of the old leader at LSN %d committed after the new leader got ready at LSN %d", ticket.LSN(), st.ReadyLSN)
	}
	if _, err := sc.log(other).Append(sc.ctx, payload(4)); !errors.Is(err, journal.ErrNotLeader) {
		return fmt.Errorf("Append on a follower = %s, want ErrNotLeader", show(err))
	}
	if fst, _ := sc.log(other).LeaderState(); fst.Leading || fst.LeaderID != st.LeaderID {
		return fmt.Errorf("LeaderState of a follower = %+v, want the leader %q", fst, st.LeaderID)
	}
	sc.c.Heal(old)
	if err := sc.until("the old leader knows the commit", func() bool { return sc.g.Info(old).CommittedLSN >= ticket.LSN() }); err != nil {
		return err
	}
	if err := sc.waitCommitted(old, ticket); err != nil {
		return err
	}
	sc.startAll()
	for _, id := range sc.g.Replicas() {
		if err := sc.waitApplied(id, 3); err != nil {
			return err
		}
	}
	return sc.checkStates(payloads(1, 3))
}

// oneLSNForTwoEntries checks a proposal of an old leader that a new leader
// drops, and the same node that leads again and gives the LSN of the lost
// entry to another entry. A wait for the lost entry never reports its
// commit.
func oneLSNForTwoEntries(sc *scene) error {
	node, others, err := sc.leader()
	if err != nil {
		return err
	}
	a, b := others[0], others[1]
	if _, err := sc.commit(node, payloads(1, 2)...); err != nil {
		return err
	}
	sc.c.Isolate(node)
	res, err := sc.log(node).Append(sc.ctx, []byte("lost"))
	if err != nil {
		return err
	}
	var lost logentry.Ticket
	switch v := res.(type) {
	case logentry.Accepted:
		lost = v.Ticket
	case logentry.Full:
		return errors.New("Append returned Full; expected Accepted")
	default:
		return fmt.Errorf("Append returned unexpected result %T", res)
	}
	sc.g.Campaign(a)
	if _, err := sc.ready(a); err != nil {
		return err
	}
	// The old leader loses the leadership, and cannot tell the fate of the
	// entry.
	if err := sc.waitFate(node, lost); !errors.Is(err, journal.ErrCommitUnknown) {
		return fmt.Errorf("WaitCommitted of the proposal of an isolated leader = %s, want ErrCommitUnknown", show(err))
	}
	sc.c.Heal(node)
	if err := sc.learnsLost(node, lost); err != nil {
		return err
	}
	sc.c.Isolate(a)
	sc.g.Campaign(node)
	if _, err := sc.ready(node); err != nil {
		return err
	}
	res, err = sc.log(node).Append(sc.ctx, []byte("second"))
	if err != nil {
		return err
	}
	var second logentry.Ticket
	switch v := res.(type) {
	case logentry.Accepted:
		second = v.Ticket
	case logentry.Full:
		return errors.New("Append returned Full; expected Accepted")
	default:
		return fmt.Errorf("Append returned unexpected result %T", res)
	}
	if second.LSN() != lost.LSN() {
		return fmt.Errorf("the second entry got LSN %d, want the LSN %d of the lost entry", second.LSN(), lost.LSN())
	}
	if err := sc.waitCommitted(node, second); err != nil {
		return err
	}
	for _, id := range []sim.NodeID{node, b} {
		if err := sc.learnsLost(id, lost); err != nil {
			return err
		}
	}
	sc.c.Heal(a)
	sc.startAll()
	for _, id := range sc.g.Replicas() {
		if err := sc.waitApplied(id, 3); err != nil {
			return err
		}
	}
	return sc.checkStates(append(payloads(1, 2), []byte("second")))
}

// readOnOldLeader checks that an old leader that a new leader replaced
// confirms no read, and that a read on the new leader sees its commits.
func readOnOldLeader(sc *scene) error {
	old, others, err := sc.leader()
	if err != nil {
		return err
	}
	next, other := others[0], others[1]
	if _, err := sc.commit(old, payloads(1, 2)...); err != nil {
		return err
	}
	sc.c.Isolate(old)
	sc.g.Campaign(next)
	if _, err := sc.ready(next); err != nil {
		return err
	}
	committed, err := sc.commit(next, payload(3))
	if err != nil {
		return err
	}
	ctx, cancel := sc.within()
	defer cancel()
	if lsn, err := sc.log(old).ReadLSN(ctx); !errors.Is(err, journal.ErrNotLeader) {
		return fmt.Errorf("ReadLSN on the old leader after LSN %d committed = %d, %s, want ErrNotLeader", committed, lsn, show(err))
	}
	if lsn, err := sc.log(other).ReadLSN(ctx); !errors.Is(err, journal.ErrNotLeader) {
		return fmt.Errorf("ReadLSN on a follower = %d, %s, want ErrNotLeader", lsn, show(err))
	}
	lsn, err := sc.log(next).ReadLSN(ctx)
	if err != nil {
		return fmt.Errorf("ReadLSN on the new leader: %w", err)
	}
	if lsn < committed {
		return fmt.Errorf("ReadLSN on the new leader = %d, want LSN %d or after it", lsn, committed)
	}
	return nil
}

// snapshotToRunningFollower checks a follower whose State Machine runs, and
// falls behind the entries that the leader keeps. The State Machine gets
// the snapshot in place of the entries that the snapshot holds, while it
// runs, and the entries after it. Its state is then the state of the
// leader.
func snapshotToRunningFollower(sc *scene) error {
	lead, others, err := sc.leader()
	if err != nil {
		return err
	}
	follower := others[1]
	sc.start(lead, newStateMachine(sc.log(lead)))
	sc.start(others[0], newStateMachine(sc.log(others[0])))
	if _, err := sc.commit(lead, payloads(1, 5)...); err != nil {
		return err
	}
	if err := sc.until("the follower knows the commits", func() bool { return sc.g.Info(follower).CommittedLSN >= 5 }); err != nil {
		return err
	}
	// The State Machine of the follower stops in the middle of the entries
	// that it got, and the follower falls behind.
	sm := newStateMachine(sc.log(follower))
	sm.stale = sc.staleFollower
	sm.holdAt(2)
	sc.start(follower, sm)
	if err := waitClosed(sc, sm.held); err != nil {
		return err
	}
	sc.c.Isolate(follower)
	if _, err := sc.commit(lead, payloads(6, 10)...); err != nil {
		return err
	}
	if err := sc.waitApplied(lead, 10); err != nil {
		return err
	}
	if err := sc.log(lead).Checkpointed(8); err != nil {
		return err
	}
	sc.c.Heal(follower)
	if err := sc.until("the follower takes the snapshot", func() bool { return sc.g.Info(follower).CompactedLSN >= 8 }); err != nil {
		return err
	}
	close(sm.release)
	if err := sc.waitApplied(follower, 10); err != nil {
		return err
	}
	if _, err := sc.commit(lead, payload(11)); err != nil {
		return err
	}
	if err := sc.waitApplied(follower, 11); err != nil {
		return err
	}
	if sm.snapshots() == 0 {
		return errors.New("the follower got no snapshot; the scenario did not cause the case")
	}
	for _, id := range []sim.NodeID{lead, others[0]} {
		if err := sc.waitApplied(id, 11); err != nil {
			return err
		}
	}
	return sc.checkStates(payloads(1, 11))
}

// waitClosed waits until ch is closed.
func waitClosed(sc *scene, ch <-chan struct{}) error {
	return sc.until("the state machine stops at its entry", func() bool {
		select {
		case <-ch:
			return true
		default:
			return false
		}
	})
}

// snapshotToNewNode checks a node that joins the group after the leader
// dropped the entries, and after the leader kept a snapshot whose
// membership does not have the node. The new node gets a snapshot that it
// can take, and the entries after it.
func snapshotToNewNode(sc *scene) error {
	lead, others, err := sc.leader()
	if err != nil {
		return err
	}
	lagging := others[1]
	sc.startAll()
	if _, err := sc.commit(lead, payloads(1, 3)...); err != nil {
		return err
	}
	if err := sc.until("the lagging follower knows the commits", func() bool { return sc.g.Info(lagging).CommittedLSN >= 3 }); err != nil {
		return err
	}
	sc.c.Isolate(lagging)
	if _, err := sc.commit(lead, payloads(4, 6)...); err != nil {
		return err
	}
	if err := sc.waitApplied(lead, 6); err != nil {
		return err
	}
	if err := sc.log(lead).Checkpointed(5); err != nil {
		return err
	}
	sc.c.Heal(lagging)
	if err := sc.waitApplied(lagging, 6); err != nil {
		return err
	}
	if in := sc.g.Info(lead); in.KeptSnapshotLSN == 0 {
		return fmt.Errorf("the leader keeps no snapshot after it sent one: %+v; the scenario did not cause the case", in)
	}
	const added sim.NodeID = 4
	if err := sc.g.AddMember(added); err != nil {
		return err
	}
	sm := newStateMachine(sc.log(added))
	sc.start(added, sm)
	if err := sc.waitApplied(added, 6); err != nil {
		return err
	}
	if _, err := sc.commit(lead, payload(7)); err != nil {
		return err
	}
	for _, id := range sc.g.Replicas() {
		if err := sc.waitApplied(id, 7); err != nil {
			return err
		}
	}
	if sm.snapshots() == 0 {
		return errors.New("the new node got no snapshot; the scenario did not cause the case")
	}
	return sc.checkStates(payloads(1, 7))
}

// TestGivesASnapshotToARunningStateMachine checks, on every Journal, a
// State Machine that runs and falls behind the entries that the Journal
// keeps. It gets the snapshot in place of the entries that the snapshot
// holds, and then the entries after it. Only a group of nodes has the
// case: on a Journal of one node, the State Machine of the node makes each
// checkpoint, so it is never behind one.
func TestGivesASnapshotToARunningStateMachine(t *testing.T) {
	forEachLogLayer(t, func(t *testing.T, ll logLayer) {
		l := ll.open(t)
		v, ok := groups.Load(l)
		if !ok {
			t.Skipf("the log layer %s has no group of nodes", ll.name)
		}
		if err := snapshotToRunningFollower(sceneOn(t, v.(*journaltest.Group))); err != nil {
			t.Fatal(err)
		}
	})
}

// TestCasesOfAGroup runs each case that only a group of nodes has, in its
// fixed order, on several seeds and both modes of the Scheduler.
func TestCasesOfAGroup(t *testing.T) {
	for _, s := range scenarios {
		t.Run(s.name, func(t *testing.T) {
			for _, mode := range []sim.Mode{sim.Uniform, sim.PCT} {
				for seed := range uint64(3) {
					if err := runScenario(t, s, journaltest.ClusterConfig{Seed: seed, Mode: mode}, false); err != nil {
						t.Fatalf("%v seed %d: %v", mode, seed, err)
					}
				}
			}
		})
	}
}

// TestCasesOfAGroupReplay checks that each case gives the same trace in two
// runs of one seed.
func TestCasesOfAGroupReplay(t *testing.T) {
	for _, s := range scenarios {
		t.Run(s.name, func(t *testing.T) {
			trace := func() []byte {
				var out []byte
				cfg := journaltest.ClusterConfig{Seed: 7, Mode: sim.PCT, Nodes: s.nodes}
				synctest.Test(t, func(t *testing.T) {
					sc := newScene(t, cfg, s.members...)
					if err := s.run(sc); err != nil {
						t.Fatal(err)
					}
					out = sc.c.Trace()
				})
				return out
			}
			first, second := trace(), trace()
			if string(first) != string(second) {
				t.Fatalf("two runs of one seed differ:\n%s\n---\n%s", first, second)
			}
		})
	}
}

// TestCatchesSeededDefects checks that the cases catch a Journal with each
// seeded defect, and a State Machine that keeps its state across a
// snapshot.
func TestCatchesSeededDefects(t *testing.T) {
	cases := []struct {
		name     string
		defects  journaltest.Defects
		scenario string
		stale    bool
	}{
		{name: "WaitCommitted by the LSN alone", defects: journaltest.Defects{WaitByLSN: true}, scenario: "a lost proposal and one LSN for two entries"},
		{name: "ReadLSN without a quorum", defects: journaltest.Defects{LocalRead: true}, scenario: "a read on an old leader"},
		{name: "ready before the first entry of the term commits", defects: journaltest.Defects{EarlyReady: true}, scenario: "a new leader with an entry of the old leader"},
		{name: "entries that the snapshot holds", defects: journaltest.Defects{ReplayCovered: true}, scenario: "a snapshot to a running follower"},
		{name: "a snapshot without the new node", defects: journaltest.Defects{StaleMembership: true}, scenario: "a snapshot to a new node"},
		{name: "a state machine that keeps its state across a snapshot", scenario: "a snapshot to a running follower", stale: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			i := slices.IndexFunc(scenarios, func(s scenario) bool { return s.name == c.scenario })
			err := runScenario(t, scenarios[i], journaltest.ClusterConfig{Seed: 1, Mode: sim.Uniform, Defects: c.defects}, c.stale)
			if err == nil {
				t.Fatalf("the case %q passed with the defect", c.scenario)
			}
			t.Logf("the case %q caught the defect: %v", c.scenario, err)
		})
	}
}
