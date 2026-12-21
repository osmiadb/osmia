package adjudicator

import (
	"context"
	"encoding/binary"
	"errors"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// TakeNumbersIfMatch atomically checks and commits every slot of takes under
// one unbroken lock hold on the counters. If any slot would exceed its limit
// or would yield a value other than its Want, no counter is mutated. On
// mismatch, Observed holds each slot's current taken value before simulation.
// When takes references more distinct counters than maxHeldCounters, a match
// appends the updated counters under the serial token while keeping held
// counters within maxHeldCounters.
func (a *Adjudicator) TakeNumbersIfMatch(ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) (commitrequest.CounterTakeResult, error) {
	return a.counters.takeIfMatch(takes, snapshot, read, a.locked(ctx), a.lockedBatch(ctx))
}

// TakeNumbersIfMatch is Adjudicator.TakeNumbersIfMatch for a statement of the
// run alone r, which already holds the token of serial.
func (r *Alone) TakeNumbersIfMatch(ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) (commitrequest.CounterTakeResult, error) {
	return r.a.counters.takeIfMatch(takes, snapshot, read, r.held(ctx), r.heldBatch(ctx))
}

type batchAppender func(mutations []logentry.Mutation) (logentry.Ticket, error)
type batchRunner func(fn func(appendEntry batchAppender) error) error

func (a *Adjudicator) lockedBatch(ctx context.Context) batchRunner {
	return func(fn func(appendEntry batchAppender) error) error {
		if err := a.lock(ctx); err != nil {
			return err
		}
		defer a.unlock()
		var appended logentry.Ticket
		err := fn(func(mutations []logentry.Mutation) (logentry.Ticket, error) {
			ticket, err := a.append(ctx, a.clock.Now(), 0, mutations)
			if err == nil {
				appended = ticket
			}
			return ticket, err
		})
		if err == nil && !appended.IsZero() {
			a.waits.done(appended)
		}
		return err
	}
}

func (r *Alone) heldBatch(ctx context.Context) batchRunner {
	return func(fn func(appendEntry batchAppender) error) error {
		if r.ended || r.away {
			return errors.New("the run alone ended or does not hold the token of serial, so its statements take no number")
		}
		var appended logentry.Ticket
		err := fn(func(mutations []logentry.Mutation) (logentry.Ticket, error) {
			ticket, err := r.a.append(ctx, r.a.clock.Now(), 0, mutations)
			if err == nil {
				appended = ticket
			}
			return ticket, err
		})
		if err == nil && !appended.IsZero() {
			r.a.waits.done(appended)
		}
		return err
	}
}

type distinctCounter struct {
	key   string
	mark  commitrequest.Mark
	limit uint64
}

func (cs *counters) takeIfMatch(takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter, flush flusher, runBatch batchRunner) (commitrequest.CounterTakeResult, error) {
	if len(takes) == 0 {
		return commitrequest.CounterTakeResult{Matched: true}, nil
	}
	distinct := make([]distinctCounter, 0, len(takes))
	seen := make(map[string]int, len(takes))
	for _, tk := range takes {
		k := string(tk.Mark.Key)
		if idx, ok := seen[k]; ok {
			distinct[idx].limit = max(distinct[idx].limit, tk.Limit)
			continue
		}
		seen[k] = len(distinct)
		distinct = append(distinct, distinctCounter{key: k, mark: tk.Mark, limit: tk.Limit})
	}
	if len(distinct) > cs.max {
		return cs.takeIfMatchOverflow(takes, distinct, snapshot, read, runBatch)
	}
	return cs.takeIfMatchHeld(takes, distinct, snapshot, read, flush)
}

func (cs *counters) takeIfMatchHeld(takes []commitrequest.CounterTake, distinct []distinctCounter, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter, flush flusher) (commitrequest.CounterTakeResult, error) {
	keep := make(map[string]struct{}, len(distinct))
	for _, d := range distinct {
		keep[d.key] = struct{}{}
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	for {
		for _, d := range distinct {
			if deleted := cs.deletedAfter(d.mark.Key, snapshot); deleted != 0 {
				return commitrequest.CounterTakeResult{}, commitrequest.CounterDeleted{Deleted: deleted}
			}
		}
		var missing opt.Val[distinctCounter]
		unheld := 0
		for _, d := range distinct {
			if _, ok := cs.held[d.key]; !ok {
				if !missing.IsSome() {
					missing = opt.Some(d)
				}
				unheld++
			}
		}
		if d, hasMissing := missing.Get(); hasMissing {
			if len(cs.held)+unheld > cs.max {
				cs.evictClean(keep, cs.max-unheld)
			}
			if len(cs.held)+unheld > cs.max {
				marks := cs.unwrittenExcept(keep)
				cs.mu.Unlock()
				err := flush(marks)
				cs.mu.Lock()
				if err != nil {
					return commitrequest.CounterTakeResult{}, err
				}
				continue
			}
			floor := cs.floor
			cs.mu.Unlock()
			value, at, err := read(d.mark.Key)(floor)
			cs.mu.Lock()
			if err != nil {
				return commitrequest.CounterTakeResult{}, err
			}
			if _, ok := cs.held[d.key]; !ok && at >= cs.floor {
				if len(cs.held) >= cs.max {
					cs.evictClean(keep, cs.max-1)
				}
				if len(cs.held) < cs.max {
					cs.held[d.key] = &counter{mark: d.mark, taken: value, limit: d.limit, written: value, at: at}
				}
			}
			continue
		}
		sim := make(map[string]uint64, len(distinct))
		for _, d := range distinct {
			sim[d.key] = cs.held[d.key].taken
		}
		for i, tk := range takes {
			k := string(tk.Mark.Key)
			c := cs.held[k]
			from := max(sim[k], tk.Floor)
			if from >= min(c.limit, tk.Limit) {
				return commitrequest.CounterTakeResult{FullIndex: opt.Some(i)}, nil
			}
			next := from + 1
			if next != tk.Want {
				// Report c.taken rather than c.high() because take allocates
				// from c.taken, not SaveNumbers's saveAhead reservation.
				obs := make([]uint64, len(takes))
				for j, ot := range takes {
					obs[j] = cs.held[string(ot.Mark.Key)].taken
				}
				return commitrequest.CounterTakeResult{Matched: false, Observed: obs}, nil
			}
			sim[k] = next
		}
		for _, d := range distinct {
			c := cs.held[d.key]
			c.taken = max(c.taken, sim[d.key])
		}
		return commitrequest.CounterTakeResult{Matched: true}, nil
	}
}

func (cs *counters) takeIfMatchOverflow(takes []commitrequest.CounterTake, distinct []distinctCounter, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter, runBatch batchRunner) (commitrequest.CounterTakeResult, error) {
	pre := make(map[string]loadedCounter, len(distinct))
	preload := func(floor logentry.LSN, keys []distinctCounter) error {
		for _, d := range keys {
			value, at, err := read(d.mark.Key)(floor)
			if err != nil {
				return err
			}
			pre[d.key] = loadedCounter{value: value, at: at}
		}
		return nil
	}
	cs.mu.Lock()
	var initial []distinctCounter
	for _, d := range distinct {
		if _, ok := cs.held[d.key]; !ok {
			initial = append(initial, d)
		}
	}
	initFloor := cs.floor
	cs.mu.Unlock()
	if err := preload(initFloor, initial); err != nil {
		return commitrequest.CounterTakeResult{}, err
	}

	var res commitrequest.CounterTakeResult
	err := runBatch(func(appendEntry batchAppender) error {
		cs.mu.Lock()
		defer cs.mu.Unlock()
		for {
			for _, d := range distinct {
				if deleted := cs.deletedAfter(d.mark.Key, snapshot); deleted != 0 {
					return commitrequest.CounterDeleted{Deleted: deleted}
				}
			}
			var stale []distinctCounter
			for _, d := range distinct {
				if _, ok := cs.held[d.key]; ok {
					continue
				}
				if lc, ok := pre[d.key]; !ok || lc.at < cs.floor {
					stale = append(stale, d)
				}
			}
			if len(stale) > 0 {
				floor := cs.floor
				cs.mu.Unlock()
				err := preload(floor, stale)
				cs.mu.Lock()
				if err != nil {
					return err
				}
				continue
			}
			base := make(map[string]uint64, len(distinct))
			sim := make(map[string]uint64, len(distinct))
			for _, d := range distinct {
				var v uint64
				if c, ok := cs.held[d.key]; ok {
					v = c.taken
				} else {
					v = pre[d.key].value
				}
				base[d.key], sim[d.key] = v, v
			}
			for i, tk := range takes {
				k := string(tk.Mark.Key)
				limit := tk.Limit
				if c, ok := cs.held[k]; ok {
					limit = min(c.limit, tk.Limit)
				}
				from := max(sim[k], tk.Floor)
				if from >= limit {
					res = commitrequest.CounterTakeResult{FullIndex: opt.Some(i)}
					return nil
				}
				next := from + 1
				if next != tk.Want {
					obs := make([]uint64, len(takes))
					for j, ot := range takes {
						obs[j] = base[string(ot.Mark.Key)]
					}
					res = commitrequest.CounterTakeResult{Matched: false, Observed: obs}
					return nil
				}
				sim[k] = next
			}
			mutations := make([]logentry.Mutation, len(distinct))
			for i, d := range distinct {
				val := sim[d.key]
				if c, ok := cs.held[d.key]; ok {
					val = max(val, c.high())
				}
				mutations[i] = logentry.TablePut{Key: d.mark.Key, Value: encodeCounterMark(d.mark, val)}
			}
			ticket, err := appendEntry(mutations)
			if err != nil {
				return err
			}
			lsn := ticket.LSN()
			for _, d := range distinct {
				if c, ok := cs.held[d.key]; ok {
					val := max(sim[d.key], c.high())
					c.taken = max(c.taken, sim[d.key])
					c.written, c.at, c.atTicket = val, lsn, ticket
				}
			}
			if lsn > cs.floor {
				cs.floor, cs.floorTicket = lsn, ticket
			}
			res = commitrequest.CounterTakeResult{Matched: true}
			return nil
		}
	})
	if err != nil {
		return commitrequest.CounterTakeResult{}, err
	}
	return res, nil
}

func encodeCounterMark(m commitrequest.Mark, v uint64) []byte {
	value := make([]byte, 0, m.EncodedLen())
	value = binary.AppendUvarint(append(value, m.Prefix...), v)
	for _, plus := range m.Plus {
		value = binary.AppendUvarint(value, v+plus)
	}
	return append(value, m.Suffix...)
}
