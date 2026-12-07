package harness

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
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
// holds such a value. Some entries end with Columnar mutations
// (columnarload.go).
func newLoad(seed Seed) load {
	shape := seed.Rand(streamShape)
	workers := 2 + shape.IntN(5)
	opsPerWorker := 10 + shape.IntN(31)
	keys := 4 + shape.IntN(13)
	streams := 1 + shape.IntN(3)
	l := load{workers: make([][]plannedOp, workers)}
	alters := newColumnarAlters(seed.Rand(streamColumnarAlter))
	for w := range workers {
		rng := seed.Rand(streamWorker + uint64(w))
		crng := seed.Rand(streamColumnar + uint64(w))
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
			op.mutations = append(op.mutations, columnarMutations(crng, w, i)...)
			if w == 0 {
				if more := alters.next(i); len(more) > 0 {
					// The changes of the columns of colAltered and the appends to
					// it follow one another, as the sync of each change and the
					// appends after it do, so no request of them gives up.
					op.mutations, op.cancel = append(op.mutations, more...), false
				}
			}
			ops[i] = op
		}
		l.workers[w] = ops
	}
	return l
}

// clockStart is the time at which the clock of every run starts.
var clockStart = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)

// seedClock is the clock of the leader of a run. It starts at clockStart.
// Each reading moves it forward by 0 to 2 milliseconds, by the seed. So its
// times depend only on the seed and on the number of readings.
type seedClock struct {
	mu  sync.Mutex
	now time.Time
	rng *rand.Rand
}

var _ clock.Clock = (*seedClock)(nil)

func newSeedClock(seed Seed) *seedClock {
	return &seedClock{now: clockStart, rng: seed.Rand(streamClock)}
}

// Now returns the time, and then moves the clock.
func (c *seedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.now
	c.now = c.now.Add(time.Duration(c.rng.IntN(3)) * time.Millisecond)
	return t
}

// leader stands in for the Client / Leader layer. It gives each entry its
// leader time, the positions of its stream appends, and the first sequence
// numbers of its Columnar appends, records the start of the operation, and
// appends the entry, all under one lock. So the order of the LSNs is the
// order of the leader times, of the positions, of the sequence numbers, and
// of the starts in the history.
type leader struct {
	log journal.Log
	// clock gives the leader times. They do not go back, also when the
	// clock of the run goes back.
	clock   *adjudicator.LeaderClock
	history *recorder

	mu sync.Mutex
	// lengths holds the number of events of each stream in the entries
	// that Append took, and seqs the last sequence number of each table and
	// tenant of the Columnar Store in those entries.
	lengths map[logentry.StreamID]uint64
	seqs    map[colSeqKey]uint64
}

// newLeader returns the leader of a run with the empty state, on the clock c
// of the run.
func newLeader(l journal.Log, c clock.Clock, h *recorder) *leader {
	return &leader{log: l, clock: adjudicator.NewLeaderClock(c, time.Time{}), history: h, lengths: map[logentry.StreamID]uint64{}, seqs: map[colSeqKey]uint64{}}
}

// appendEntry makes the entry of the mutations, records the start of the
// operation of worker, and appends the entry. It returns the number of the
// operation, and what Append returned. It returns an error in err only when
// it cannot make or record the entry, which is a defect in the harness.
func (ld *leader) appendEntry(ctx context.Context, worker int, mutations []logentry.Mutation) (op int, lsn logentry.LSN, appendErr, err error) {
	ld.mu.Lock()
	defer ld.mu.Unlock()
	e := logentry.Entry{LeaderTime: ld.clock.Now(), Mutations: make([]logentry.Mutation, len(mutations))}
	// lengths holds the lengths of the streams that this entry appends to,
	// and seqs the last sequence numbers of its Columnar appends.
	lengths := map[logentry.StreamID]uint64{}
	seqs := map[colSeqKey]uint64{}
	for i, eff := range mutations {
		if a, ok := eff.(logentry.ColumnarAppend); ok {
			k := colSeqKey{table: a.TableID, tenant: a.Tenant}
			n, ok := seqs[k]
			if !ok {
				n = ld.seqs[k]
			}
			a.FirstSeq = n + 1
			seqs[k] = n + uint64(len(a.Rows))
			e.Mutations[i] = a
			continue
		}
		a, ok := eff.(logentry.StreamAppend)
		if !ok {
			e.Mutations[i] = eff
			continue
		}
		n, ok := lengths[a.Stream]
		if !ok {
			n = ld.lengths[a.Stream]
		}
		a.Position = n
		lengths[a.Stream] = n + uint64(len(a.Events))
		e.Mutations[i] = a
	}
	data, err := logentry.EncodeEntry(e)
	if err != nil {
		return 0, 0, nil, fmt.Errorf("worker %d: %w", worker, err)
	}
	op, err = ld.history.start(worker, e)
	if err != nil {
		return 0, 0, nil, fmt.Errorf("worker %d: record the start of an operation: %w", worker, err)
	}
	lsn, appendErr = ld.log.Append(ctx, data)
	if appendErr != nil {
		return op, 0, appendErr, nil
	}
	for s, n := range lengths {
		ld.lengths[s] = n
	}
	for k, n := range seqs {
		ld.seqs[k] = n
	}
	return op, lsn, nil, nil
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
		op, lsn, appendErr, err := ld.appendEntry(opCtx, w, p.mutations)
		if p.yield {
			runtime.Gosched()
		}
		switch {
		case err != nil:
			return err
		case appendErr != nil:
			ld.history.end(op, w, Fail, 0, appendErr)
		case p.noWait:
			ld.history.end(op, w, Unknown, lsn, errNoWait)
		default:
			if err := ld.log.WaitCommitted(opCtx, lsn); err != nil {
				ld.history.end(op, w, Unknown, lsn, err)
			} else {
				ld.history.end(op, w, OK, lsn, nil)
			}
		}
	}
	return nil
}
