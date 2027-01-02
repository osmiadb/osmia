package adjudicator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/keyrange"
	"github.com/osmiadb/osmia/internal/opt"
)

// The counters of the AUTO_INCREMENT columns give their numbers outside the
// transactions. A transaction takes a number from the Adjudicator, and not
// from the state of its snapshot, so the number is not a read of the
// transaction, and two transactions that insert at the same time do not
// conflict on the counter. The Adjudicator holds each counter that the term
// uses by its key. The key is opaque bytes, as the ranges are.
//
// In a term, a counter never gives a number twice, and gives its numbers in
// increasing order. A later term gives no number of a committed row, and no
// number that a client saw. The commit of a transaction that took a number
// or raised a counter writes the counter with a mark of the value Counter.
// The Adjudicator fills the mark when it appends the entry, with the highest
// number that the counter gave, or more. So the state after the entry of a
// row holds a counter at or above the number of the row, and a later term
// gives numbers above it. A batch shows its numbers to nobody before its
// commit: it returns its results after the commit. An interactive
// transaction shows the result of each statement before its commit, so the
// Query Processor saves the numbers that a statement took with SaveNumbers
// before it returns the result. A save writes saveAhead more numbers than it
// needs, so that the next statements need no entry of their own. A later
// term can give again a number of a batch that did not commit, which nobody
// saw.
//
// An entry that deletes keys can delete counters: the drop of a table and the
// purge of a tenant do. After such an entry, the Adjudicator no longer holds
// the counters whose keys it deleted, and reads a counter again only from a
// state at that entry or after it. The counter then gives its numbers from 1
// again, which the rows of a snapshot before that entry can still have. So
// the Adjudicator keeps the deletes of the entries of the term, and gives no
// number to a transaction whose snapshot is before an entry that deleted the
// counter: TakeNumber fails with commitrequest.CounterDeleted, and the
// transaction does not commit, as it would conflict with that entry. The
// deletes of the entries are their ranges, and the keys of the counters that
// the Adjudicator holds that they delete alone: no statement deletes a
// counter alone. The Adjudicator keeps them within maxDeleteBytes, and a
// transaction whose snapshot is before the deletes that it keeps takes no
// number either.
//
// The Adjudicator holds at most maxHeldCounters counters. To hold another
// one at the limit, it lets go of each counter whose value an entry wrote,
// and reads such a counter again only from a state at that entry or after
// it. When no counter has its value in an entry, such as the counters of
// transactions that took numbers and never committed, it first appends an
// entry that writes up to flushCounters of them. So a counter that it lets
// go never gives a number again, and the counters that it holds never grow
// past the limit.

// maxHeldCounters is the most counters that the Adjudicator holds, and
// smallHeldCounters is the limit with the small thresholds of the test-only
// build.
const (
	maxHeldCounters   = 1 << 16
	smallHeldCounters = 4
)

// flushCounters is the most counters that one entry writes to make room
// for another counter, and smallFlushCounters is the limit with the small
// thresholds of the test-only build.
const (
	flushCounters      = 1 << 12
	smallFlushCounters = 2
)

// saveAhead is the number of the numbers after the number of a save that the
// entry of the save writes to the counter.
const saveAhead = 32

// maxDeleteBytes is the budget of the deletes that the Adjudicator keeps:
// the bytes of their ranges, counted as keyrange.Range.Size counts them. The entries
// that delete ranges are those of TRUNCATE TABLE, PURGE TENANT, and DROP
// TABLE, so the budget keeps the deletes of thousands of them.
const maxDeleteBytes = 1 << 20

// counters holds the counters that the term uses. Its methods are safe for
// concurrent use.
type counters struct {
	mu   sync.Mutex
	held map[string]*counter
	// max is the most counters that the Adjudicator holds, and flush the
	// most counters that one entry writes to make room: maxHeldCounters and
	// flushCounters.
	max, flush int
	// floor is an LSN from which each state holds the value of each counter
	// that the Adjudicator does not hold: the LSN of the last entry that
	// deleted keys, of the last entry that wrote a counter that the
	// Adjudicator let go, or of the last entry before the term.
	floor logentry.LSN
	// floorTicket is the Ticket of the entry of the term at floor, or the
	// zero Ticket when floor is the LSN of a state, which holds only
	// committed entries.
	floorTicket logentry.Ticket
	// deletes are the deletes of the entries that deleted ranges or counters,
	// in the order of their LSNs, and deleteBytes their size, which stays
	// within deleteBudget, maxDeleteBytes. deletes holds each such entry
	// after deletesFrom: the last entry before the term, or the last entry
	// whose deletes it dropped at its budget.
	deletes      []entryDeletes
	deleteBytes  int64
	deleteBudget int64
	deletesFrom  logentry.LSN
}

// entryDeletes is the deletes of one entry: its ranges, and the keys of the
// counters that it deleted alone.
type entryDeletes struct {
	lsn  logentry.LSN
	keys *keyrange.Set
}

// counter is one counter that the Adjudicator holds.
type counter struct {
	// mark is the mark that writes the counter.
	mark commitrequest.Mark
	// taken is the highest number that the counter gave or that a writer
	// raised it to, or the value of the counter in the state from which the
	// Adjudicator read it.
	taken uint64
	// reserved is the highest number that a save asked an entry to write.
	reserved uint64
	// limit is the highest number of the counter.
	limit uint64
	// written is the value that the last entry of the counter wrote, and at
	// is the LSN of that entry. Before the first entry, they are the value
	// and the LSN of the state from which the Adjudicator read the counter.
	written uint64
	at      logentry.LSN
	// atTicket is the Ticket of the entry at at, or the zero Ticket before
	// the first entry: a state holds only committed entries.
	atTicket logentry.Ticket
}

// high returns the value that an entry of c writes: at least each number
// that c gave, and each number that a save reserved.
func (c *counter) high() uint64 { return max(c.taken, c.reserved) }

// filled is the value that a mark of the value Counter wrote to a counter.
// When the entry raises the counter, raise is the raise, mark is the mark,
// and c is nil when the Adjudicator did not hold the counter at the fill.
type filled struct {
	c     *counter
	value uint64
	raise *raising
	mark  commitrequest.Mark
}

// TakeNumber returns the next number of the counter of the mark m, of the
// value Counter, to a transaction whose snapshot is at the LSN snapshot: one
// more than the highest number that the counter gave or that a writer raised
// it to, and than floor, the number to which the transaction raises the
// counter at its commit. The counter never gives the number again. It fails with
// commitrequest.CounterDeleted when an entry after snapshot deleted the
// counter, or when the deletes that the Adjudicator keeps begin after
// snapshot.
// TakeNumber returns 0 when that number would be above limit, the highest
// number of the counter, and then leaves the counter as it was. When the Adjudicator does not hold the counter,
// TakeNumber reads it with read. When it holds maxHeldCounters counters, and
// none of them has its value in an entry, it first appends an entry that
// writes some of them, and waits for the token of serial to append it. A
// statement of a run alone takes its numbers through Alone.TakeNumber,
// which holds the token.
//
// TakeNumber fails with the error of read, with the error of ctx when ctx
// ends before the token, and as append does.
func (a *Adjudicator) TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error) {
	return a.counters.take(m, limit, floor, snapshot, read, a.locked(ctx))
}

// TakeNumber is Adjudicator.TakeNumber for a statement of the run alone r.
// The run holds the token of serial, so an entry that makes room waits only
// for the Journal gate when it is full. It fails after the end of the run.
func (r *Alone) TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error) {
	return r.a.counters.take(m, limit, floor, snapshot, read, r.held(ctx))
}

// rowIDCounterPrefix is the Protobuf field tag for RowIdCounter.highest_row_id,
// written before the unsigned varint value when filling a row_id_counter mark.
var rowIDCounterPrefix = func() []byte {
	field := (&internalv1.RowIdCounter{}).ProtoReflect().Descriptor().Fields().ByName("highest_row_id")
	return protowire.AppendTag(nil, field.Number(), protowire.VarintType)
}()

// RowIDCounterMark returns the commitrequest.Mark that writes a RowIdCounter
// value at key (of kind keys.RowIdCounter) with commitrequest.Counter.
func RowIDCounterMark(key []byte) commitrequest.Mark {
	return commitrequest.Mark{Key: key, Prefix: rowIDCounterPrefix, Value: commitrequest.Counter}
}

// TakeRowID allocates the next monotonic row ID (1..math.MaxUint64) from the
// row_id_counter at key for a transaction whose snapshot is at snapshot.
// It returns 0 without wrapping once the counter has reached math.MaxUint64,
// and fails with commitrequest.CounterDeleted when an entry after snapshot
// deleted the counter.
func (a *Adjudicator) TakeRowID(ctx context.Context, key []byte, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error) {
	if kind, ok := keys.KindOf(key); !ok || kind != keys.RowIdCounter {
		return 0, fmt.Errorf("take a row ID: the key is not of kind %s", keys.RowIdCounter.Name())
	}
	return a.counters.take(RowIDCounterMark(key), math.MaxUint64, 0, snapshot, read, a.locked(ctx))
}

// TakeRowID is Adjudicator.TakeRowID for a statement of the run alone r.
func (r *Alone) TakeRowID(ctx context.Context, key []byte, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error) {
	if kind, ok := keys.KindOf(key); !ok || kind != keys.RowIdCounter {
		return 0, fmt.Errorf("take a row ID: the key is not of kind %s", keys.RowIdCounter.Name())
	}
	return r.a.counters.take(RowIDCounterMark(key), math.MaxUint64, 0, snapshot, read, r.held(ctx))
}

// flusher appends the entry of the marks marks, which write counters that
// the Adjudicator holds, and returns when the Journal took it.
type flusher func(marks []commitrequest.Mark) error

// locked returns the flusher that takes the token of serial for the append.
// It fails with the error of ctx when ctx ends before the token.
func (a *Adjudicator) locked(ctx context.Context) flusher {
	return func(marks []commitrequest.Mark) error {
		commitrequest.RunWaitHook(ctx)
		if err := a.lock(ctx); err != nil {
			return err
		}
		defer a.unlock()
		return a.flush(ctx, marks)
	}
}

// held returns the flusher of the run alone r, which holds the token of
// serial. It fails after the end of the run.
func (r *Alone) held(ctx context.Context) flusher {
	return func(marks []commitrequest.Mark) error {
		if r.ended || r.away {
			return errors.New("the run alone ended or does not hold the token of serial, so its statements take no number")
		}
		return r.a.flush(ctx, marks)
	}
}

// flush appends the entry that writes the counters of marks, and records the
// values that it wrote. The caller holds the token of serial. The entry
// writes no key that a request reads, so it does not join the history.
func (a *Adjudicator) flush(ctx context.Context, marks []commitrequest.Mark) error {
	stamp, date := a.clock.Next(opt.None[ids.Stamp]())
	entryCatalog, pos := a.entryMeta(false, false, 0, opt.None[logentry.LSN](), stamp)
	mutations, _, filled, _, err := a.fill(nil, marks, nil, date.Time(), date, pos, nil, nil)
	if err != nil {
		return err
	}
	if len(mutations) == 0 {
		return nil
	}
	ticket, err := a.appender.append(ctx, stamp, date, entryCatalog, pos.ShardMapEpoch, pos.RefLSN, commitrequest.DiskFullAllowInternal, mutations)
	if err != nil {
		return err
	}
	a.counters.appended(ticket, filled, nil)
	a.appender.waits.done(ticket)
	return nil
}

// take is TakeNumber on the counters cs, which make room with flush. It
// checks the limit before it changes the counter, so a floor at the limit
// gives no number and leaves the counter below it.
func (cs *counters) take(m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter, flush flusher) (uint64, error) {
	var n uint64
	var deleted logentry.LSN
	err := cs.use(m, limit, read, flush, func(c *counter) {
		if deleted = cs.deletedAfter(m.Key, snapshot); deleted != 0 {
			return
		}
		if from := max(c.taken, floor); from < c.limit {
			c.taken = from + 1
			n = c.taken
		}
	})
	if err == nil && deleted != 0 {
		err = commitrequest.CounterDeleted{Deleted: deleted}
	}
	return n, err
}

// deletedAfter returns the LSN of the last entry after snapshot that deleted
// the counter at key, or the LSN of the last entry that cs knows when the
// deletes that it keeps begin after snapshot. It returns 0 when no entry
// after snapshot deleted the counter. The caller holds mu.
func (cs *counters) deletedAfter(key []byte, snapshot logentry.LSN) logentry.LSN {
	if snapshot < cs.deletesFrom {
		if n := len(cs.deletes); n > 0 {
			return cs.deletes[n-1].lsn
		}
		return cs.deletesFrom
	}
	var last logentry.LSN
	for k := len(cs.deletes) - 1; k >= 0 && cs.deletes[k].lsn > snapshot; k-- {
		if cs.deletes[k].keys.Holds(commitrequest.Point(key)) {
			last = max(last, cs.deletes[k].lsn)
		}
	}
	return last
}

// The commit of a request raises the counters of its CounterRaises, as SET
// AUTO_INCREMENT asks: a request that aborts, a request that fails before
// the Journal takes its entry, and a run that commits nothing, raise no
// counter. Before the request takes the token of serial, preloadRaised reads
// each such counter that the Adjudicator does not hold. Under the token,
// prepareRaises checks the reads and changes no counter, and the marks of
// the entry write the raised values. Only after the Journal took the entry
// does appended raise the counters, and hold the counters that it read. It
// then lets go of clean counters that this entry did not raise, in key order,
// until held fits within maxHeldCounters, raising the floor to the LSN of
// each evicted counter's entry. If held still exceeds maxHeldCounters because
// all other held counters are dirty, it then lets go of clean counters raised
// by this entry in key order so held never exceeds maxHeldCounters. When the
// floor rose above the state of a read meanwhile, or the Adjudicator let go
// of a counter that it held at the preload, the request reads again, and
// decides again.

// checkRaises fails when a raise of raises cannot be made: its key is not of
// a table counter kind (an AUTO_INCREMENT column or the row IDs), its floor is
// not from 1 up to its limit, or marks has no mark of the value Counter that
// writes its counter.
func checkRaises(raises []commitrequest.CounterRaise, marks []commitrequest.Mark) error {
	if len(raises) == 0 {
		return nil
	}
	written := make(map[string]bool, len(marks))
	for _, m := range marks {
		if m.Value == commitrequest.Counter {
			written[string(m.Key)] = true
		}
	}
	for _, r := range raises {
		switch kind, ok := keys.KindOf(r.Key); {
		case !ok:
			return errors.New("a raise of a counter has a key of no known kind")
		case !tablekey.IsCounterKind(kind):
			return fmt.Errorf("a raise of a counter has a key of kind %s, which is not a table counter kind", kind.Name())
		case r.Floor == 0 || r.Floor > r.Limit:
			return fmt.Errorf("a raise of a counter has the floor %d, outside 1 to its limit %d", r.Floor, r.Limit)
		case !written[string(r.Key)]:
			return errors.New("a raise of a counter has no mark that writes the counter")
		}
	}
	return nil
}

// preloadRaised returns the value of the counter of each raise of raises
// that cs does not hold, which it reads with the read that readFor returns
// for its key, from a state at the floor or after it.
func (cs *counters) preloadRaised(raises []commitrequest.CounterRaise, readFor func(key []byte) commitrequest.ReadCounter) (map[string]loadedCounter, error) {
	var out map[string]loadedCounter
	for _, r := range raises {
		k := string(r.Key)
		if _, done := out[k]; done {
			continue
		}
		cs.mu.Lock()
		_, held := cs.held[k]
		floor := cs.floor
		cs.mu.Unlock()
		if held {
			continue
		}
		value, at, err := readFor(r.Key)(floor)
		if err != nil {
			return nil, err
		}
		if out == nil {
			out = make(map[string]loadedCounter)
		}
		out[k] = loadedCounter{value: value, at: at}
	}
	return out, nil
}

// loadedCounter is the value of a counter in the state at the LSN at.
type loadedCounter struct {
	value uint64
	at    logentry.LSN
}

// raising is the raise of one counter by the entry of a request.
type raising struct {
	// to is the number to which the entry raises the counter, and limit is
	// the highest number of the counter.
	to, limit uint64
	// base is the value of the counter when the Adjudicator lets go of it
	// before the fill: the value that the last entry of the counter wrote,
	// or the value that the preload read.
	base uint64
}

// prepareRaises returns the raise of the counter of each raise of raises,
// by its key, and reports true. A counter that cs does not hold has its
// value in pre, read from a state at the floor or after it. When pre has no
// such value of a counter, prepareRaises reports false. It changes no
// counter: appended raises them after the Journal took the entry.
//
// The caller holds the token of serial, so no entry writes a counter until
// the fill. A counter that cs lets go of before the fill had its value in
// an entry, which base holds.
func (cs *counters) prepareRaises(raises []commitrequest.CounterRaise, pre map[string]loadedCounter) (map[string]raising, bool) {
	if len(raises) == 0 {
		return nil, true
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	out := make(map[string]raising, len(raises))
	for _, r := range raises {
		k := string(r.Key)
		ra := raising{to: min(r.Floor, r.Limit), limit: r.Limit}
		if c, ok := cs.held[k]; ok {
			ra.base = c.written
		} else if lc, ok := pre[k]; ok && lc.at >= cs.floor {
			ra.base = lc.value
		} else {
			return nil, false
		}
		if prev, ok := out[k]; ok {
			ra.to = max(ra.to, prev.to)
		}
		out[k] = ra
	}
	return out, true
}

// raised returns the counter at key and the value that a mark of the counter
// writes now, raised by r: the counter is nil when the Adjudicator does not
// hold it.
func (cs *counters) raised(key []byte, r raising) (*counter, uint64) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	c, ok := cs.held[string(key)]
	if !ok {
		return nil, max(r.base, r.to)
	}
	return c, max(c.high(), min(r.to, c.limit))
}

// readCounter returns the read of the counter of an AUTO_INCREMENT column at
// key, from the state through ReadChunk: the number of its message
// AutoIncrementCounter, or 0 when the state has no counter. It fails when
// the Adjudicator has no ReadChunk, or the value does not decode.
func (a *Adjudicator) readCounter(ctx context.Context) func(key []byte) commitrequest.ReadCounter {
	return func(key []byte) commitrequest.ReadCounter {
		return func(from logentry.LSN) (uint64, logentry.LSN, error) {
			if a.readChunk == nil {
				return 0, 0, errors.New("the Adjudicator reads no state, so it cannot read a counter that it does not hold")
			}
			v, at, err := a.readChunk(ctx, key, from)
			value, found := v.Get()
			if err != nil || !found {
				return 0, at, err
			}
			if kind, ok := keys.KindOf(key); ok && kind == keys.RowIdCounter {
				var msg internalv1.RowIdCounter
				if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(value, &msg); err != nil {
					return 0, at, fmt.Errorf("decode the value of the key of a row ID counter: %w", err)
				}
				return msg.GetHighestRowId(), at, nil
			}
			var msg internalv1.AutoIncrementCounter
			if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(value, &msg); err != nil {
				return 0, at, fmt.Errorf("decode the value of the key of a counter: %w", err)
			}
			return msg.GetHighestNumber(), at, nil
		}
	}
}

// SaveNumbers returns when a committed entry holds the counter of each save
// at the number of the save or above it, so that no later term gives the
// number again, and the caller can show the number. When the Adjudicator
// appended such an entry before, SaveNumbers waits until the Journal
// committed it. Otherwise it appends an entry that writes the counters with
// their marks, and waits for it. A counter that the Adjudicator no longer
// holds has its value in an entry at or before the floor, unless an entry
// deleted it. SaveNumbers waits by the Ticket of the entry of the term that
// wrote the values, and does not wait for a value that a state holds: a
// state holds only committed entries.
//
// SaveNumbers fails with the error of ctx when ctx ends first, and with
// LEADER_UNAVAILABLE when the Journal is closed, when the node is not the
// leader, or when the Journal does not confirm the entry. The caller then
// does not show the numbers: a later term can give them again. The
// transaction of the caller has not committed, so its fate is known even
// when the fate of the entry of the save is not.
func (a *Adjudicator) SaveNumbers(ctx context.Context, saves []commitrequest.Save) error {
	marks, wait := a.counters.reserve(saves)
	own := len(marks) > 0
	if own {
		if err := a.lock(ctx); err != nil {
			return err
		}
		stamp, date := a.clock.Next(opt.None[ids.Stamp]())
		entryCatalog, pos := a.entryMeta(false, false, 0, opt.None[logentry.LSN](), stamp)
		mutations, _, filled, _, err := a.fill(nil, marks, nil, date.Time(), date, pos, nil, nil)
		if err != nil {
			a.unlock()
			return err
		}
		if len(mutations) == 0 {
			own = false
			wait = laterTicket(wait, a.counters.floorTicketOf())
			a.unlock()
		} else {
			ticket, err := a.appender.append(ctx, stamp, date, entryCatalog, pos.ShardMapEpoch, pos.RefLSN, commitrequest.DiskFullAllowInternal, mutations)
			if err == nil {
				a.counters.appended(ticket, filled, nil)
			}
			a.unlock()
			if err != nil {
				return err
			}
			wait = ticket
		}
	}
	if wait.IsZero() {
		return nil
	}
	wctx, stop := a.appender.waits.until(ctx)
	err := a.appender.journal.WaitCommitted(wctx, wait)
	stop()
	if own {
		a.appender.waits.done(wait)
	}
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	}
	return dberr.New(reasons.LeaderUnavailable, "the log layer did not confirm the entry that saves the counters of AUTO_INCREMENT, so the statement shows no number that a later leader could give again")
}

// use calls fn with the counter of the mark m, under mu. When the
// Adjudicator does not hold the counter, use reads it with read, from a
// state at the floor or after it, and holds it with the highest number
// limit. When an entry raised the floor above the state of the read
// meanwhile, use reads again. When the Adjudicator holds max counters and
// can let go of none, use first writes some of them with flush, without mu,
// and then lets go of them.
func (cs *counters) use(m commitrequest.Mark, limit uint64, read commitrequest.ReadCounter, flush flusher, fn func(*counter)) error {
	key := string(m.Key)
	cs.mu.Lock()
	defer cs.mu.Unlock()
	for {
		if c, ok := cs.held[key]; ok {
			fn(c)
			return nil
		}
		if !cs.room() {
			marks := cs.unwritten()
			cs.mu.Unlock()
			err := flush(marks)
			cs.mu.Lock()
			if err != nil {
				return err
			}
			continue
		}
		floor := cs.floor
		cs.mu.Unlock()
		value, at, err := read(floor)
		cs.mu.Lock()
		if err != nil {
			return err
		}
		if _, ok := cs.held[key]; !ok && at >= cs.floor && cs.room() {
			cs.held[key] = &counter{mark: m, taken: value, limit: limit, written: value, at: at}
		}
	}
}

// room reports whether the Adjudicator can hold another counter. At max
// counters, it first lets go of each counter whose value an entry wrote, and
// raises the floor to the LSN of that entry. The caller holds mu.
func (cs *counters) room() bool {
	if len(cs.held) < cs.max {
		return true
	}
	cs.evictClean(nil, cs.max-1)
	return len(cs.held) < cs.max
}

// evictClean drops clean counters (high() == written) not present in keep, in
// sorted key order, raising floor/floorTicket as room requires, until
// len(cs.held) <= target or no evictable clean counter remains. The caller
// holds mu.
func (cs *counters) evictClean(keep map[string]struct{}, target int) {
	for _, k := range slices.Sorted(maps.Keys(cs.held)) {
		if len(cs.held) <= target {
			return
		}
		if _, skip := keep[k]; skip {
			continue
		}
		h := cs.held[k]
		if h.high() == h.written {
			delete(cs.held, k)
			if h.at > cs.floor {
				cs.floor, cs.floorTicket = h.at, h.atTicket
			}
		}
	}
}

// unwritten returns the marks of up to flush counters whose numbers no entry
// wrote, ordered by (at, key) ascending. The caller holds mu.
func (cs *counters) unwritten() []commitrequest.Mark {
	return cs.unwrittenExcept(nil)
}

// unwrittenExcept returns the marks of up to flush dirty counters not in skip,
// ordered by (at, key) ascending. The caller holds mu.
func (cs *counters) unwrittenExcept(skip map[string]struct{}) []commitrequest.Mark {
	type dirty struct {
		key  string
		at   logentry.LSN
		mark commitrequest.Mark
	}
	var candidates []dirty
	for _, k := range slices.Sorted(maps.Keys(cs.held)) {
		if _, excluded := skip[k]; excluded {
			continue
		}
		c := cs.held[k]
		if c.high() != c.written {
			candidates = append(candidates, dirty{key: k, at: c.at, mark: c.mark})
		}
	}
	slices.SortFunc(candidates, func(a, b dirty) int {
		return cmp.Or(cmp.Compare(a.at, b.at), cmp.Compare(a.key, b.key))
	})
	if len(candidates) > cs.flush {
		candidates = candidates[:cs.flush]
	}
	marks := make([]commitrequest.Mark, len(candidates))
	for i, d := range candidates {
		marks[i] = d.mark
	}
	return marks
}

// value returns the counter at key and the value that a mark of the counter
// writes now, or nil when the Adjudicator does not hold the counter.
func (cs *counters) value(key []byte) (*counter, uint64) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	c, ok := cs.held[string(key)]
	if !ok {
		return nil, 0
	}
	return c, c.high()
}

// highOf returns the value that a mark of the counter c writes now, also
// when cs no longer holds c.
func (cs *counters) highOf(c *counter) uint64 {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return c.high()
}

// floorTicketOf returns the Ticket of the entry of the term at the floor of
// cs, or the zero Ticket when a state holds the floor.
func (cs *counters) floorTicketOf() logentry.Ticket {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.floorTicket
}

// preloadDeleted reads the persisted bytes of any Counter mark whose key is
// deleted by mutations in the same batch and is not currently held in cs.held.
// Without restoring the flushed value after the delete, a batch that both
// deletes a counter (such as PURGE TENANT) and allocates from it would lose
// the counter if a concurrent flush evicted it before Commit.
func (cs *counters) preloadDeleted(ctx context.Context, marks []commitrequest.Mark, mutations []logentry.Mutation, read commitrequest.ReadChunk) (map[string]loadedChunk, error) {
	if len(marks) == 0 || read == nil {
		return nil, nil
	}
	deleted := deletedInBatch(mutations)
	if deleted == nil {
		return nil, nil
	}
	var out map[string]loadedChunk
	for _, m := range marks {
		if m.Value != commitrequest.Counter || !deleted.Holds(commitrequest.Point(m.Key)) {
			continue
		}
		k := string(m.Key)
		if _, done := out[k]; done {
			continue
		}
		for {
			cs.mu.Lock()
			if _, ok := cs.held[k]; ok {
				cs.mu.Unlock()
				break
			}
			floor := cs.floor
			cs.mu.Unlock()

			v, at, err := read(ctx, m.Key, floor)
			if err != nil {
				return nil, err
			}
			// A counter that the state does not hold writes no value after
			// the delete, as an empty one.
			raw, _ := v.Get()
			cs.mu.Lock()
			if _, ok := cs.held[k]; ok {
				cs.mu.Unlock()
				break
			}
			if at < cs.floor {
				cs.mu.Unlock()
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				continue
			}
			cs.mu.Unlock()
			if out == nil {
				out = make(map[string]loadedChunk)
			}
			out[k] = loadedChunk{data: raw, at: at}
			break
		}
	}
	return out, nil
}

// deletedCounter is a counter that a request deletes and writes with its
// mark again: c is the counter that the Adjudicator held when the request
// was decided, or nil, and then data is the value of the counter in the
// state, or empty when the state has no counter.
type deletedCounter struct {
	c    *counter
	data []byte
}

// prepareDeleted checks that every Counter mark deleted by mutations in the
// same batch is either still held in cs.held or has a fresh preloaded value at
// or after cs.floor. It returns the counter of each such mark that cs holds,
// and the raw persisted bytes of each one that it let go of, or retry=true
// when the caller must release serial and preload again. A take of another
// counter, which does not hold the token of serial, can let go of a held
// counter before the fill, so the fill writes the counter that
// prepareDeleted returns: the delete of the entry would otherwise remove the
// counter and write no value after it.
func (cs *counters) prepareDeleted(marks []commitrequest.Mark, mutations []logentry.Mutation, pre map[string]loadedChunk, hasReader bool) (map[string]deletedCounter, bool) {
	if len(marks) == 0 || !hasReader {
		return nil, false
	}
	deleted := deletedInBatch(mutations)
	if deleted == nil {
		return nil, false
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	var out map[string]deletedCounter
	for _, m := range marks {
		if m.Value != commitrequest.Counter || !deleted.Holds(commitrequest.Point(m.Key)) {
			continue
		}
		k := string(m.Key)
		d := deletedCounter{c: cs.held[k]}
		if d.c == nil {
			lc, ok := pre[k]
			if !ok || lc.at < cs.floor {
				return nil, true
			}
			d.data = lc.data
		}
		if out == nil {
			out = make(map[string]deletedCounter)
		}
		out[k] = d
	}
	return out, false
}

// appended records that the entry of ticket, which the Journal took, wrote
// each counter of filled with its value, and had the mutations mutations.
// It raises each counter that the entry raises, and holds it.
// Then the Adjudicator lets go of each counter whose key a mutation
// deletes, raises the floor to the entry when a mutation deletes keys, and
// evicts clean counters not raised by this entry first, and then clean
// counters raised by this entry if held still exceeds max, so held never
// grows past max.
func (cs *counters) appended(ticket logentry.Ticket, filled []filled, mutations []logentry.Mutation) {
	lsn := ticket.LSN()
	cs.mu.Lock()
	defer cs.mu.Unlock()
	var raised map[string]struct{}
	for _, f := range filled {
		c := f.c
		if f.raise != nil {
			// The Adjudicator can let go of the counter, and read it again,
			// after the fill: the entry is the last one that wrote it.
			k := string(f.mark.Key)
			if raised == nil {
				raised = map[string]struct{}{}
			}
			raised[k] = struct{}{}
			var ok bool
			if c, ok = cs.held[k]; !ok {
				c = &counter{mark: f.mark, taken: f.value, limit: f.raise.limit}
				cs.held[k] = c
			}
			c.taken = max(c.taken, min(f.raise.to, c.limit))
		}
		c.written, c.at, c.atTicket = f.value, lsn, ticket
	}
	d := &counterDeletes{cs: cs, ticket: ticket}
	for _, m := range mutations {
		m.AcceptMutation(d)
	}
	ranges, keys := d.ranges, d.keys
	if len(ranges) > 0 {
		deleted := keyrange.NewSet(ranges)
		for _, k := range slices.Sorted(maps.Keys(cs.held)) {
			if deleted.Holds(commitrequest.Point([]byte(k))) {
				delete(cs.held, k)
			}
		}
	}
	if all := append(ranges, keys...); len(all) > 0 {
		cs.keepDeletes(entryDeletes{lsn: lsn, keys: keyrange.NewSet(all)})
	}
	if len(cs.held) > cs.max {
		cs.evictClean(raised, cs.max)
	}
	if len(cs.held) > cs.max {
		cs.evictClean(nil, cs.max)
	}
}

// counterDeletes records the deletes of the mutations of the entry of ticket
// that it visits in cs: a deleted key lets go of its counter, and each delete
// raises the floor of cs to the entry. keys holds the deleted keys of held
// counters, and ranges the deleted ranges. The caller holds mu.
type counterDeletes struct {
	cs           *counters
	ticket       logentry.Ticket
	ranges, keys []commitrequest.Range
}

func (*counterDeletes) VisitTablePut(logentry.TablePut) {}

func (d *counterDeletes) VisitTableDelete(m logentry.TableDelete) {
	if _, ok := d.cs.held[string(m.Key)]; ok {
		d.keys = append(d.keys, commitrequest.Point(m.Key))
		delete(d.cs.held, string(m.Key))
	}
	d.cs.floor, d.cs.floorTicket = d.ticket.LSN(), d.ticket
}

func (d *counterDeletes) VisitTableDeleteRange(m logentry.TableDeleteRange) {
	d.ranges = append(d.ranges, commitrequest.Range{Lower: m.Lower, Upper: m.Upper})
	d.cs.floor, d.cs.floorTicket = d.ticket.LSN(), d.ticket
}

func (*counterDeletes) VisitStreamAppend(logentry.StreamAppend) {}
func (*counterDeletes) VisitStreamDelete(logentry.StreamDelete) {}

// keepDeletes adds the deletes d of an entry after the entries of the deletes
// that cs keeps, and then drops the oldest ones while their size is over its
// budget. The caller holds mu.
func (cs *counters) keepDeletes(d entryDeletes) {
	cs.deletes = append(cs.deletes, d)
	cs.deleteBytes += d.keys.Size()
	n := 0
	for cs.deleteBytes > cs.deleteBudget && n < len(cs.deletes) {
		cs.deleteBytes -= cs.deletes[n].keys.Size()
		cs.deletesFrom = cs.deletes[n].lsn
		n++
	}
	if n > 0 {
		m := copy(cs.deletes, cs.deletes[n:])
		clear(cs.deletes[m:])
		cs.deletes = cs.deletes[:m]
	}
}

// reserve returns the marks of the saves whose numbers no entry wrote: the
// reserved number of each such counter becomes saveAhead numbers after the
// number of the save, or its highest number. It also returns the Ticket of
// the last entry of the term that wrote the numbers of the other saves, or
// the zero Ticket when states hold all of them.
func (cs *counters) reserve(saves []commitrequest.Save) ([]commitrequest.Mark, logentry.Ticket) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	var marks []commitrequest.Mark
	var wait logentry.Ticket
	for _, s := range saves {
		c, ok := cs.held[string(s.Mark.Key)]
		switch {
		case !ok:
			wait = laterTicket(wait, cs.floorTicket)
		case c.written >= s.Number:
			wait = laterTicket(wait, c.atTicket)
		default:
			upTo := c.limit
			if c.limit >= saveAhead && s.Number < c.limit-saveAhead {
				upTo = s.Number + saveAhead
			}
			c.reserved = max(c.reserved, upTo)
			marks = append(marks, s.Mark)
		}
	}
	return marks, wait
}

// laterTicket returns the later of the Tickets a and b, as compareTickets
// orders them. The zero Ticket is before every other Ticket.
func laterTicket(a, b logentry.Ticket) logentry.Ticket {
	if compareTickets(a, b) < 0 {
		return b
	}
	return a
}
