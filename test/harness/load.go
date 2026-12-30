package harness

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// load is the load of a run: the operations of each worker. The seed decides
// it.
type load struct {
	workers [][]plannedOp
}

// plannedOp is one operation that a worker runs.
type plannedOp struct {
	// mutations are the mutations of the entry. The position of each
	// StreamAppend is 0. The leader gives the positions.
	mutations []logentry.Mutation
	// cancel says that the worker cancels the request before Append.
	cancel bool
	// noWait says that the worker does not wait for the commit, so the
	// outcome of the operation is unknown to it.
	noWait bool
	// yield says that the worker lets the other workers run after Append,
	// so that their operations start while this one waits.
	yield bool
}

// newLoad returns the load that seed decides. Each value and each event names
// the worker, the operation, and the mutation, so that no two operations send
// the same entry. Each entry starts with a TablePut or a StreamAppend, which
// holds such a value.
func newLoad(seed Seed) load {
	shape := seed.Rand(workload.StreamShape)
	workers := 2 + shape.IntN(5)
	opsPerWorker := 10 + shape.IntN(31)
	keys := 4 + shape.IntN(13)
	streams := 1 + shape.IntN(3)
	l := load{workers: make([][]plannedOp, workers)}
	for w := range workers {
		rng := seed.Rand(workload.StreamWorker + uint64(w))
		ops := make([]plannedOp, opsPerWorker)
		for i := range ops {
			n := 1 + rng.IntN(5)
			op := plannedOp{
				mutations: make([]logentry.Mutation, n),
				cancel:    rng.IntN(100) < 4,
				noWait:    rng.IntN(100) < 6,
				yield:     rng.IntN(100) < 50,
			}
			for j := range n {
				name := fmt.Sprintf("w%d.%d.%d", w, i, j)
				key := []byte(fmt.Sprintf("k%02d", rng.IntN(keys)))
				switch k := rng.IntN(100); {
				case j == 0 && k < 50, j > 0 && k < 45:
					op.mutations[j] = logentry.TablePut{Key: key, Value: []byte(name)}
				case j > 0 && k < 64:
					op.mutations[j] = logentry.TableDelete{Key: key}
				case j > 0 && k < 65:
					// A delete of a range of the keys, which the storage
					// engine applies to its files. It freezes the memtable,
					// so it is rare, and the memtables still fill.
					lower := rng.IntN(keys)
					op.mutations[j] = logentry.TableDeleteRange{
						Lower: []byte(fmt.Sprintf("k%02d", lower)),
						Upper: []byte(fmt.Sprintf("k%02d", lower+1+rng.IntN(4))),
					}
				default:
					events := make([][]byte, 1+rng.IntN(3))
					for e := range events {
						events[e] = []byte(fmt.Sprintf("%s.e%d", name, e))
					}
					op.mutations[j] = logentry.StreamAppend{Stream: logentry.StreamID(1 + rng.IntN(streams)), Events: events}
				}
			}
			ops[i] = op
		}
		l.workers[w] = ops
	}
	return l
}

// seedClock is the clock of the leader of a run. It starts at workload.ClockStart.
// Each reading moves it forward by 0 to 2 milliseconds, by the seed. So its
// times depend only on the seed and on the number of readings.
type seedClock struct {
	mu      sync.Mutex
	now     time.Time
	elapsed time.Duration
	rng     *rand.Rand
}

var _ clock.Clock = (*seedClock)(nil)

func newSeedClock(seed Seed) *seedClock {
	return &seedClock{now: workload.ClockStart, rng: seed.Rand(workload.StreamClock)}
}

// WallNow returns the time, and then moves the clock.
func (c *seedClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.now
	d := time.Duration(c.rng.IntN(3)) * time.Millisecond
	c.now = c.now.Add(d)
	c.elapsed += d
	return clock.WallOf(t)
}

func (c *seedClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.elapsed)
}

// leader stands in for the Client / Leader layer. It gives each entry its
// leader time and the positions of its stream appends, records the start of
// the operation, and appends the entry, all under one lock. So the order of
// the LSNs is the order of the leader times, of the positions, and of the
// starts in the history.
type leader struct {
	log journal.Log
	// clock gives the leader times. They do not go back, also when the
	// clock of the run goes back.
	clock   *adjudicator.LeaderClock
	history *recorder

	mu sync.Mutex
	// lengths holds the number of events of each stream in the entries
	// that Append took.
	lengths map[logentry.StreamID]uint64
	// last is the Ticket of the last entry that Append took, or the zero
	// Ticket before the first.
	last logentry.Ticket
}

// lastTicket returns the Ticket of the last entry that Append took, or the
// zero Ticket when it took none.
func (ld *leader) lastTicket() logentry.Ticket {
	ld.mu.Lock()
	defer ld.mu.Unlock()
	return ld.last
}

// newLeader returns the leader of a run with the empty state, on the clock c
// of the run.
func newLeader(l journal.Log, c clock.Clock, h *recorder) *leader {
	return &leader{log: l, clock: adjudicator.NewLeaderClock(c, opt.None[ids.Stamp]()), history: h, lengths: map[logentry.StreamID]uint64{}}
}

// appendEntry makes the entry of the mutations, records the start of the
// operation of worker, and appends the entry. It returns the number of the
// operation, and what Append returned. It returns an error in err only when
// it cannot make or record the entry, which is a defect in the harness.
func (ld *leader) appendEntry(ctx context.Context, worker int, mutations []logentry.Mutation) (op int, ticket logentry.Ticket, appendErr, err error) {
	ld.mu.Lock()
	defer ld.mu.Unlock()
	stamp, date := ld.clock.Next(opt.None[ids.Stamp]())
	var optDate opt.Val[ids.EpochMicros]
	if date != stamp.EpochMicros() {
		optDate = opt.Some(date)
	}
	e := logentry.Entry{LeaderTime: stamp, Date: optDate, Mutations: make([]logentry.Mutation, len(mutations))}
	// lengths holds the lengths of the streams that this entry appends to.
	lengths := map[logentry.StreamID]uint64{}
	for i, eff := range mutations {
		a, ok := eff.(logentry.StreamAppend)
		if !ok {
			e.Mutations[i] = eff
			continue
		}
		n, ok := lengths[a.Stream]
		if !ok {
			n = ld.lengths[a.Stream]
		}
		a.Position = logentry.StreamPos(n)
		lengths[a.Stream] = n + uint64(len(a.Events))
		e.Mutations[i] = a
	}
	data, err := logentry.EncodeEntry(e)
	if err != nil {
		return 0, logentry.Ticket{}, nil, fmt.Errorf("worker %d: %w", worker, err)
	}
	op, err = ld.history.start(worker, e)
	if err != nil {
		return 0, logentry.Ticket{}, nil, fmt.Errorf("worker %d: record the start of an operation: %w", worker, err)
	}
	res, appendErr := ld.log.Append(ctx, data)
	if appendErr != nil {
		return op, logentry.Ticket{}, appendErr, nil
	}
	switch v := res.(type) {
	case logentry.Accepted:
		ticket = v.Ticket
	case logentry.Full:
		return op, logentry.Ticket{}, fmt.Errorf("worker %d: journal gate is full", worker), nil
	default:
		return op, logentry.Ticket{}, fmt.Errorf("worker %d: unexpected journal append result %T", worker, res), nil
	}
	for s, n := range lengths {
		ld.lengths[s] = n
	}
	ld.last = ticket
	return op, ticket, nil, nil
}

// runWorkers runs the workers of the load plan, and waits for them. The
// workers start together, so that their operations overlap. It returns the
// errors of the workers, which are defects in the harness.
func runWorkers(ctx context.Context, ld *leader, plan load) error {
	errs := make([]error, len(plan.workers))
	begin := make(chan struct{})
	workers := testworkers.Start(len(plan.workers), func(w int) error {
		<-begin
		errs[w] = runWorker(ctx, ld, w, plan.workers[w])
		return nil
	})
	close(begin)
	return errors.Join(append(errs, workers.Wait())...)
}

// runWorker runs the operations of worker w, and records the end of each.
func runWorker(ctx context.Context, ld *leader, w int, ops []plannedOp) error {
	for _, p := range ops {
		opCtx := ctx
		if p.cancel {
			c, cancel := context.WithCancel(ctx)
			cancel()
			opCtx = c
		}
		op, ticket, appendErr, err := ld.appendEntry(opCtx, w, p.mutations)
		lsn := ticket.LSN()
		if p.yield {
			runtime.Gosched()
		}
		switch {
		case err != nil:
			return err
		case appendErr != nil:
			ld.history.end(op, w, history.Fail, 0, appendErr)
		case p.noWait:
			ld.history.end(op, w, history.Unknown, lsn, errNoWait)
		default:
			if err := ld.log.WaitCommitted(opCtx, ticket); err != nil {
				ld.history.end(op, w, history.Unknown, lsn, err)
			} else {
				ld.history.end(op, w, history.OK, lsn, nil)
			}
		}
	}
	return nil
}
