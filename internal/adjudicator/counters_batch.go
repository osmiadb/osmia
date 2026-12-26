package adjudicator

import (
	"context"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/journalroom"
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
func (a *Adjudicator) TakeNumbersIfMatch(ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) (commitrequest.CounterTakeOutcome, error) {
	return a.counters.takeIfMatch(takes, snapshot, read, a.locked(ctx), a.lockedBatch(ctx))
}

// TakeNumbersIfMatch is Adjudicator.TakeNumbersIfMatch for a statement of the
// run alone r, which already holds the token of serial.
func (r *Alone) TakeNumbersIfMatch(ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) (commitrequest.CounterTakeOutcome, error) {
	return r.a.counters.takeIfMatch(takes, snapshot, read, r.held(ctx), r.heldBatch(ctx))
}

type batchOps struct {
	appendTry func(mutations []logentry.Mutation) (logentry.Appended, error)
	capture   func() journalroom.Ticket
	waitRoom  func(opened <-chan struct{}, ticket journalroom.Ticket) error
}
type batchRunner func(fn func(ops batchOps) error) error

func (a *Adjudicator) lockedBatch(ctx context.Context) batchRunner {
	return func(fn func(ops batchOps) error) error {
		if err := a.lock(ctx); err != nil {
			return err
		}
		defer a.unlock()
		var appended logentry.Ticket
		err := fn(batchOps{
			appendTry: func(mutations []logentry.Mutation) (logentry.Appended, error) {
				entryCatalog, pos := a.entryMeta(false, false, 0, opt.None[logentry.LSN]())
				res, err := appendTry(a, ctx, a.clock.Now(), entryCatalog, pos.ShardMapEpoch, pos.RefLSN, mutations)
				if acc, ok := res.(logentry.Accepted); ok && err == nil {
					appended = acc.Ticket
				}
				return res, err
			},
			capture: func() journalroom.Ticket {
				return journalroom.Capture(roomSignals(a, commitrequest.DiskFullAllowInternal))
			},
			waitRoom: func(opened <-chan struct{}, ticket journalroom.Ticket) error {
				return waitRoom(a, ctx, commitrequest.DiskFullAllowInternal, opened, ticket)
			},
		})
		if err == nil && !appended.IsZero() {
			a.waits.done(appended)
		}
		return err
	}
}

func (r *Alone) heldBatch(ctx context.Context) batchRunner {
	return func(fn func(ops batchOps) error) error {
		if r.ended || r.away {
			return errors.New("the run alone ended or does not hold the token of serial, so its statements take no number")
		}
		var appended logentry.Ticket
		err := fn(batchOps{
			appendTry: func(mutations []logentry.Mutation) (logentry.Appended, error) {
				entryCatalog, pos := r.a.entryMeta(false, false, 0, opt.None[logentry.LSN]())
				res, err := appendTry(r.a, ctx, r.a.clock.Now(), entryCatalog, pos.ShardMapEpoch, pos.RefLSN, mutations)
				if acc, ok := res.(logentry.Accepted); ok && err == nil {
					appended = acc.Ticket
				}
				return res, err
			},
			capture: func() journalroom.Ticket {
				return journalroom.Capture(roomSignals(r.a, commitrequest.DiskFullAllowInternal))
			},
			waitRoom: func(opened <-chan struct{}, ticket journalroom.Ticket) error {
				return waitRoom(r.a, ctx, commitrequest.DiskFullAllowInternal, opened, ticket)
			},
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

func (cs *counters) takeIfMatch(takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter, flush flusher, runBatch batchRunner) (commitrequest.CounterTakeOutcome, error) {
	if len(takes) == 0 {
		return commitrequest.CounterTakesMatched{}, nil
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

func (cs *counters) takeIfMatchHeld(takes []commitrequest.CounterTake, distinct []distinctCounter, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter, flush flusher) (commitrequest.CounterTakeOutcome, error) {
	keep := make(map[string]struct{}, len(distinct))
	for _, d := range distinct {
		keep[d.key] = struct{}{}
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	for {
		for _, d := range distinct {
			if deleted := cs.deletedAfter(d.mark.Key, snapshot); deleted != 0 {
				return nil, commitrequest.CounterDeleted{Deleted: deleted}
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
		if d, ok := missing.Get(); ok {
			if len(cs.held)+unheld > cs.max {
				cs.evictClean(keep, cs.max-unheld)
			}
			if len(cs.held)+unheld > cs.max {
				marks := cs.unwrittenExcept(keep)
				cs.mu.Unlock()
				err := flush(marks)
				cs.mu.Lock()
				if err != nil {
					return nil, err
				}
				continue
			}
			floor := cs.floor
			cs.mu.Unlock()
			value, at, err := read(d.mark.Key)(floor)
			cs.mu.Lock()
			if err != nil {
				return nil, err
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
		// Report c.taken rather than c.high() because take allocates from
		// c.taken, not SaveNumbers's saveAhead reservation.
		base := make(map[string]uint64, len(distinct))
		for _, d := range distinct {
			base[d.key] = cs.held[d.key].taken
		}
		outcome := commitrequest.SimulateCounterTakes(takes, base, func(k string, takeLimit uint64) uint64 {
			return min(cs.held[k].limit, takeLimit)
		})
		if matched, ok := outcome.(commitrequest.CounterTakesMatched); ok {
			for _, d := range distinct {
				c := cs.held[d.key]
				c.taken = max(c.taken, matched.Values[d.key])
			}
		}
		return outcome, nil
	}
}

func (cs *counters) takeIfMatchOverflow(takes []commitrequest.CounterTake, distinct []distinctCounter, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter, runBatch batchRunner) (commitrequest.CounterTakeOutcome, error) {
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
		return nil, err
	}

	var res commitrequest.CounterTakeOutcome
	err := runBatch(func(ops batchOps) error {
		cs.mu.Lock()
		locked := true
		defer func() {
			if locked {
				cs.mu.Unlock()
			}
		}()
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
			for _, d := range distinct {
				if c, ok := cs.held[d.key]; ok {
					base[d.key] = c.taken
				} else {
					base[d.key] = pre[d.key].value
				}
			}
			outcome := commitrequest.SimulateCounterTakes(takes, base, func(k string, takeLimit uint64) uint64 {
				if c, ok := cs.held[k]; ok {
					return min(c.limit, takeLimit)
				}
				return takeLimit
			})
			matched, ok := outcome.(commitrequest.CounterTakesMatched)
			if !ok {
				res = outcome
				return nil
			}
			mutations := make([]logentry.Mutation, len(distinct))
			for i, d := range distinct {
				val := matched.Values[d.key]
				if c, ok := cs.held[d.key]; ok {
					val = max(val, c.high())
				}
				mutations[i] = logentry.TablePut{Key: d.mark.Key, Value: d.mark.EncodeCounter(val)}
			}
			var roomTicket journalroom.Ticket
			if ops.capture != nil {
				roomTicket = ops.capture()
			}
			appended, err := ops.appendTry(mutations)
			if err != nil {
				return err
			}
			var ticket logentry.Ticket
			switch v := appended.(type) {
			case logentry.Accepted:
				ticket = v.Ticket
			case logentry.Full:
				// Release counters.mu while waiting for gate room so single-counter
				// takes can progress, then restart from the first check so any
				// concurrent allocation or eviction is observed before retrying.
				cs.mu.Unlock()
				locked = false
				if err := ops.waitRoom(v.Opened, roomTicket); err != nil {
					return err
				}
				cs.mu.Lock()
				locked = true
				continue
			default:
				return fmt.Errorf("append counter batch: unexpected result %T", appended)
			}
			lsn := ticket.LSN()
			for _, d := range distinct {
				if c, ok := cs.held[d.key]; ok {
					val := max(matched.Values[d.key], c.high())
					c.taken = max(c.taken, matched.Values[d.key])
					c.written, c.at, c.atTicket = val, lsn, ticket
				}
			}
			if lsn > cs.floor {
				cs.floor, cs.floorTicket = lsn, ticket
			}
			res = matched
			return nil
		}
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}
