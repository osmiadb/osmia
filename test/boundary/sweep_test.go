package boundary_test

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/testkit/sim"
)

// tickInterval is the time that a client waits before it tries again.
const tickInterval = 10 * time.Millisecond

// sweepOps is the number of the operations of one run of a sweep.
const sweepOps = 300

// sweepFaults are the faults of a sweep. Each run injects a part of them,
// as its seed decides.
var sweepFaults = []sim.ClassSpec{
	{Class: "isolate", RatePPM: 150_000, MeanInterval: time.Second},
	{Class: "campaign", RatePPM: 80_000, MeanInterval: time.Second},
	{Class: "transfer", RatePPM: 50_000, MeanInterval: time.Second},
	{Class: "restart", RatePPM: 40_000, MeanInterval: time.Second},
}

// appended is an entry that the sweep appended, and what WaitCommitted
// reported for it.
type appended struct {
	ticket logentry.Ticket
	data   []byte
	err    error
}

// sweep runs random operations and faults on a group of 3 to 5 nodes from
// seed, heals the group, and checks the promises on the result:
//
//   - every State Machine gets the committed entries in LSN order, each one
//     once, alone or inside a snapshot, and ends with the same state;
//   - an entry whose commit WaitCommitted reported is in that state at its
//     LSN, and an entry that it reported lost is not;
//   - ReadLSN returns an LSN at or after each commit that a node knew
//     before the call.
//
// It returns the trace of the run.
func sweep(t *testing.T, seed uint64, mode sim.Mode) []byte {
	var trace []byte
	synctest.Test(t, func(t *testing.T) {
		cfg := journaltest.ClusterConfig{
			Seed:   seed,
			Nodes:  3 + int(seed%3),
			Mode:   mode,
			Policy: sim.Policy{DropPPM: 10_000, ReorderPPM: 20_000},
		}
		sc := newScene(t, cfg)
		sc.startAll()
		gate := sim.NewGate(seed, sim.Swarm(seed, sweepFaults))
		work := sim.Stream(seed, "boundary/sweep")
		nodes := sc.g.Replicas()
		pick := func() sim.NodeID { return nodes[work.IntN(len(nodes))] }
		var ops bytes.Buffer
		var entries []appended
		isolated := map[sim.NodeID]bool{}
		for op := range sweepOps {
			if _, fire := gate.Try("isolate"); fire {
				n := pick()
				switch {
				case isolated[n]:
					sc.c.Heal(n)
					delete(isolated, n)
				case 2*(len(isolated)+1) < len(nodes):
					sc.c.Isolate(n)
					isolated[n] = true
				}
			}
			if _, fire := gate.Try("campaign"); fire {
				sc.g.Campaign(pick())
			}
			if _, fire := gate.Try("transfer"); fire {
				_ = sc.g.Transfer(pick())
			}
			if _, fire := gate.Try("restart"); fire {
				n := pick()
				err := sc.runs[n].Stop()
				sc.c.Restart(n)
				sc.sms[n].setLog(sc.log(n))
				sc.runs[n] = journaltest.Start(sc.ctx, sc.log(n), sc.sms[n])
				fmt.Fprintf(&ops, "op %d restart %d: Run returned %v\n", op, n, err)
			}
			n := pick()
			ctx, cancel := sc.c.Within(sc.ctx, 2*time.Second)
			switch work.IntN(5) {
			case 0, 1:
				// A client sends most entries to the node that it takes for
				// the leader, and some to another node.
				if lead, ok := sc.g.ReadyLeader(); ok && work.IntN(4) > 0 {
					n = lead
				}
				data := fmt.Appendf(nil, "seed %d op %d", seed, op)
				res, err := sc.log(n).Append(ctx, data)
				if err != nil {
					fmt.Fprintf(&ops, "op %d append on %d: %v\n", op, n, err)
					break
				}
				var ticket logentry.Ticket
				switch v := res.(type) {
				case logentry.Accepted:
					ticket = v.Ticket
				case logentry.Full:
					t.Fatalf("op %d append on %d returned Full; expected Accepted", op, n)
				default:
					t.Fatalf("op %d append on %d returned unexpected result %T", op, n, res)
				}
				err = sc.log(n).WaitCommitted(ctx, ticket)
				entries = append(entries, appended{ticket: ticket, data: data, err: err})
				fmt.Fprintf(&ops, "op %d append on %d: LSN %d term %d: %v\n", op, n, ticket.LSN(), ticket.Term(), err)
			case 2:
				var known logentry.LSN
				for _, id := range nodes {
					known = max(known, sc.log(id).CommittedLSN())
				}
				lsn, err := sc.log(n).ReadLSN(ctx)
				fmt.Fprintf(&ops, "op %d read on %d: LSN %d: %v\n", op, n, lsn, err)
				if err == nil && lsn < known {
					t.Errorf("seed %d op %d: ReadLSN on node %d = %d, and a node knew the commit of LSN %d before the call", seed, op, n, lsn, known)
				}
			case 3:
				sc.c.Advance(time.Duration(work.Int64N(int64(50 * time.Millisecond))))
			case 4:
				// The state of the node is durable up to the commits that it
				// knows, once its State Machine applied them.
				lsn := sc.log(n).CommittedLSN()
				err := sc.runs[n].WaitApplied(ctx, lsn)
				if err == nil {
					err = sc.log(n).Checkpointed(lsn)
				}
				fmt.Fprintf(&ops, "op %d checkpoint %d at LSN %d: %v\n", op, n, lsn, err)
			}
			cancel()
		}
		for _, n := range slices.Sorted(maps.Keys(isolated)) {
			sc.c.Heal(n)
		}
		// The last entry goes to the leader once the faults stopped. When
		// the leadership still moves, the client tries again.
		var lead sim.NodeID
		var last logentry.LSN
		for try := 0; ; try++ {
			var err error
			if lead, _, err = sc.leader(); err == nil {
				if last, err = sc.commit(lead, []byte("last")); err == nil {
					break
				}
			}
			retry := errors.Is(err, journal.ErrNotLeader) || errors.Is(err, journal.ErrCommitUnknown) || errors.Is(err, journal.ErrEntryLost)
			if !retry || try == 100 {
				t.Fatalf("seed %d: %v\n%s", seed, err, traceTail(sc.c.Trace(), 80))
			}
			sc.c.Advance(tickInterval)
		}
		for _, id := range nodes {
			if err := sc.waitApplied(id, last); err != nil {
				t.Fatalf("seed %d: %v\n%s", seed, err, traceTail(sc.c.Trace(), 80))
			}
		}
		want := sc.sms[lead].stateCopy()
		if err := sc.checkStates(want); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		for _, e := range entries {
			var at []byte
			if lsn := int(e.ticket.LSN()); lsn <= len(want) {
				at = want[lsn-1]
			}
			switch {
			case e.err == nil && !bytes.Equal(at, e.data):
				t.Errorf("seed %d: WaitCommitted reported the commit of %q at LSN %d, and the state has %q there", seed, e.data, e.ticket.LSN(), at)
			case errors.Is(e.err, journal.ErrEntryLost) && bytes.Equal(at, e.data):
				t.Errorf("seed %d: WaitCommitted reported %q at LSN %d lost, and it committed", seed, e.data, e.ticket.LSN())
			}
		}
		trace = append(sc.c.Trace(), ops.Bytes()...)
		installs := 0
		for _, sm := range sc.sms {
			installs += sm.snapshots()
		}
		t.Logf("seed %d %v: %d nodes, %d entries, %d snapshots installed, %d faults", seed, mode, len(nodes), len(want), installs, len(gate.Fired()))
	})
	return trace
}

// TestRandomSweeps runs random operations and faults on groups of nodes,
// with seeds in both modes of the Scheduler, and checks the promises on the
// result. The first seed of each mode runs twice, and must give the same
// trace.
func TestRandomSweeps(t *testing.T) {
	for _, mode := range []sim.Mode{sim.Uniform, sim.PCT} {
		t.Run(mode.String(), func(t *testing.T) {
			seeds := rand.New(rand.NewPCG(uint64(mode), 1))
			for i := range 8 {
				seed := seeds.Uint64N(1 << 32)
				trace := sweep(t, seed, mode)
				if i == 0 {
					if again := sweep(t, seed, mode); !bytes.Equal(trace, again) {
						t.Fatalf("seed %d: two runs differ:\n%s\n---\n%s", seed, trace, again)
					}
				}
			}
		})
	}
}
