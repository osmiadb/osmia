// Package adjudicator decides the commits of the transactions of one term of
// a leader.
//
// The Query Processor runs a transaction on a snapshot, and sends a commit
// request: the LSN of the snapshot, the ranges that the transaction read,
// the ranges that it wrote, its outcome, and the catalog version that built
// its mutations. The Adjudicator decides one request at a time. It checks
// the request against the history of the entries that it appended, fills the
// marks of the values that the commit order fixes, appends the entry to the
// Journal, and adds the entry to the history. So the order of its decisions
// is the order of the LSNs, and the transactions are serializable in that
// order.
//
// The ranges are opaque bytes. The Adjudicator compares them, and reads no
// key. It knows no SQL and no catalog, and no code of the Query Processor
// runs while it decides a request.
//
// Its state lives for one term. A new leader starts a new Adjudicator. Its
// history starts empty, with its floor at the last entry before the term.
// Every snapshot of the term is at the floor or after it, so no entry of an
// earlier term is after a snapshot, and the history needs none of them.
package adjudicator

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// Journal is the Journal as the Adjudicator uses it. A journal.Log is one.
type Journal interface {
	// Append takes the entry with the bytes data, and returns its LSN. When
	// it returns an error, the entry got no LSN, and never commits.
	Append(ctx context.Context, data []byte) (logentry.LSN, error)
	// WaitCommitted waits until the entry at lsn is committed. It returns
	// an error when it cannot tell whether the entry is committed.
	WaitCommitted(ctx context.Context, lsn logentry.LSN) error
}

// Metrics records the metrics of the Adjudicator. Its methods are safe for
// concurrent use.
type Metrics interface {
	// TxHistorySize records the size of the history, counted as its budget
	// counts it.
	TxHistorySize(bytes int64)
}

// Config is what an Adjudicator runs on.
type Config struct {
	// Journal is the Journal to which the Adjudicator appends the entries.
	Journal Journal
	// Closed is the error in the chain of an error of Journal after it
	// closed.
	Closed error
	// Clock is the clock under the leader time.
	Clock clock.Clock
	// LeaderTime is the leader time of the last entry before the term. The
	// leader time of each entry of the term is at it or after it.
	// LeaderClock, when non-nil, is shared across Adjudicators on the node so
	// LeaderTime and uuidv7() remain monotonic across shards.
	LeaderClock *LeaderClock
	// LeaderTime is the leader time of the last entry before the term, or
	// the zero Time before the first entry, when LeaderClock is nil.
	LeaderTime time.Time
	// Floor is the LSN of the last entry before the term. Every snapshot of
	// a request of the term is at Floor or after it.
	Floor logentry.LSN
	// CatalogVersion is the catalog version already applied before the term,
	// or 0 before any catalog update.
	CatalogVersion logentry.LSN
	// ObjectIDs is the highest object ID that the instance gave before the
	// term.
	ObjectIDs uint64
	// Metrics records the metrics. It is nil when no metric is recorded.
	Metrics Metrics
}

// Adjudicator decides the commit requests of one term. Its methods are safe
// for concurrent use.
type Adjudicator struct {
	journal Journal
	closed  error
	clock   *LeaderClock
	metrics Metrics

	// serial holds one token. A commit holds it while it decides its
	// request and appends the entry. A run alone holds it from its start to
	// its end.
	serial chan struct{}
	// appended is the LSN of the last entry that the Adjudicator appended,
	// or the floor before the first one. Only the holder of the token of
	// serial uses it.
	appended logentry.LSN
	// catalog is the catalog version of the last entry of the term that
	// changed the catalog, or 0 when none did. catalogLSN is the LSN of that
	// entry on this Adjudicator's journal. Only the holder of the token of
	// serial uses them.
	catalog    logentry.LSN
	catalogLSN logentry.LSN
	// history is the history of the entries of the term. Only the holder
	// of the token of serial uses it.
	history history
	// ids gives the object IDs.
	ids objectIDs
	// counters holds the counters of the AUTO_INCREMENT columns.
	counters counters
	// waits holds the commits that wait for the Journal.
	waits *waits
	// beforeStop, when it is not nil, runs in StopWaiting before it ends the
	// waits and takes the contexts of the commits. Only tests set it.
	beforeStop func()
}

// Start starts the Adjudicator of a term on c.
func Start(c Config) *Adjudicator {
	lc := c.LeaderClock
	if lc == nil {
		lc = NewLeaderClock(c.Clock, c.LeaderTime)
	}
	var catalogLSN logentry.LSN
	if c.CatalogVersion > 0 {
		catalogLSN = c.Floor
	}
	a := &Adjudicator{
		journal:    c.Journal,
		closed:     c.Closed,
		clock:      lc,
		metrics:    c.Metrics,
		serial:     make(chan struct{}, 1),
		appended:   c.Floor,
		catalog:    c.CatalogVersion,
		catalogLSN: catalogLSN,
		history:    history{floor: c.Floor, max: maxHistoryBytes},
		ids:        objectIDs{highest: c.ObjectIDs},
		counters:   counters{held: map[string]*counter{}, max: maxHeldCounters, flush: flushCounters, floor: c.Floor, deleteBudget: maxDeleteBytes, deletesFrom: c.Floor},
		waits:      newWaits(),
	}
	if a.metrics == nil {
		a.metrics = noMetrics{}
	}
	a.metrics.TxHistorySize(0)
	return a
}

// checkMark returns an error when the Adjudicator cannot fill the mark m.
func checkMark(m commitrequest.Mark) error {
	switch m.Value {
	case commitrequest.HighestObjectID, commitrequest.LeaderTime, commitrequest.Counter:
		return nil
	}
	return fmt.Errorf("a mark has the value %d, which has no meaning", m.Value)
}

// noMetrics records nothing.
type noMetrics struct{}

func (noMetrics) TxHistorySize(int64) {}

// LeaderTime returns the leader time now. It does not go back: the leader
// time of an entry that the Adjudicator appends later is at it or after it.
func (a *Adjudicator) LeaderTime() time.Time { return a.clock.Now() }

// NewV7 returns a UUID of version 7 on the leader time. It is greater than
// every UUID that NewV7 returned before, and every UUID that a committed
// transaction of an earlier term wrote.
func (a *Adjudicator) NewV7() uuid.UUID { return a.clock.NewV7() }

// lock takes the token of serial. It fails when ctx ends first.
func (a *Adjudicator) lock(ctx context.Context) error {
	select {
	case a.serial <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// unlock gives back the token of serial.
func (a *Adjudicator) unlock() { <-a.serial }

// Commit decides the request req, and answers it. When the answer is
// Committed and req has mutations, the Journal committed the entry. The
// commits that arrive together share one sync of the Journal.
//
// Commit returns an error, and no answer, when the request did not run: ctx
// ended before the Journal took the entry, the Journal is closed
// (LEADER_UNAVAILABLE), or the request is not valid. The Journal then never
// commits an entry of req.
//
// When the answer is Committed with an LSN, ctx stays among the contexts
// that StopWaiting returns until the caller calls Release with the LSN.
func (a *Adjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	p, err := prepare(req)
	if err != nil {
		return commitrequest.Answer{}, err
	}
	if err := a.lock(ctx); err != nil {
		return commitrequest.Answer{}, err
	}
	ans, later, err := a.decide(ctx, p)
	a.unlock()
	if err != nil {
		return commitrequest.Answer{}, err
	}
	if later != nil {
		ans.Read = p.firstRead(later)
	}
	return a.await(ctx, ans), nil
}

// Alone is a run alone: while it lasts, the Adjudicator decides no other
// request. It covers every range. The snapshot of a run alone is at the last
// entry that the Adjudicator appended, so its request does not conflict.
type Alone struct {
	a *Adjudicator
	// lsn is the LSN of the last entry when the run began.
	lsn logentry.LSN
	// ended is true after the run ended.
	ended bool
}

// Alone begins a run alone. It fails when ctx ends first. The caller ends the
// run with Commit or with End.
func (a *Adjudicator) Alone(ctx context.Context) (*Alone, error) {
	if err := a.lock(ctx); err != nil {
		return nil, err
	}
	return &Alone{a: a, lsn: a.appended}, nil
}

// LSN returns the LSN of the last entry that the Adjudicator appended before
// the run alone. The run reads the state at it.
func (r *Alone) LSN() logentry.LSN { return r.lsn }

// Commit decides the request req of the run alone, and ends the run before
// it waits for the Journal. Its answers and errors are those of
// Adjudicator.Commit. A run alone decides one request: Commit after the end
// of the run fails, and the request does not run.
func (r *Alone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if r.ended {
		return commitrequest.Answer{}, errors.New("the run alone ended before its commit, so the request did not run")
	}
	p, err := prepare(req)
	if err != nil {
		r.End()
		return commitrequest.Answer{}, err
	}
	ans, later, err := r.a.decide(ctx, p)
	r.End()
	if err != nil {
		return commitrequest.Answer{}, err
	}
	if later != nil {
		ans.Read = p.firstRead(later)
	}
	return r.a.await(ctx, ans), nil
}

// End ends the run alone. A call after the end does nothing.
func (r *Alone) End() {
	if !r.ended {
		r.ended = true
		r.a.unlock()
	}
}

// prepared is a request with its ranges in sets, which a commit makes
// before it takes the token of serial.
type prepared struct {
	req    commitrequest.Request
	reads  *rangeSet
	writes *rangeSet
}

// firstRead returns the index in the reads of the request of p of the first
// read that a range of a set of writes overlaps. writes are the writes of
// the entries that the check of the history returned for a conflict of p, so
// a read of p overlaps a range of one of them. firstRead first keeps the sets
// that overlap a read of p, which are few, and then tries the reads in their
// order against those sets alone.
func (p prepared) firstRead(writes []*rangeSet) int {
	var met []*rangeSet
	for _, w := range writes {
		if p.reads.overlaps(w) {
			met = append(met, w)
		}
	}
	for i, r := range p.req.Reads {
		if empty(r) {
			continue
		}
		for _, w := range met {
			if w.holds(r) {
				return i
			}
		}
	}
	// overlaps and holds compare the same ends of the same ranges, so a set
	// that overlaps a read holds it.
	panic("adjudicator: the history found a conflict, and no read of the request overlaps a write of the entries that it found")
}

// prepare returns req with its ranges in sets. It fails when a mark of req
// cannot be filled.
func prepare(req commitrequest.Request) (prepared, error) {
	for _, m := range req.Marks {
		if err := checkMark(m); err != nil {
			return prepared{}, err
		}
	}
	p := prepared{req: req, reads: newRangeSet(req.Reads)}
	if !req.NoWrite() {
		p.writes = newRangeSet(req.Writes)
	}
	return p, nil
}

// decide decides the request p, and appends its entry when it commits. The
// caller holds the token of serial.
//
// A request aborts when the history cannot tell what an entry after its
// snapshot wrote, or when such an entry wrote into a range that it read. The
// check comes before the check of the catalog, because a request that
// aborts reads again. A request with no write gets the check only.
//
// For an abort on a conflict, decide also returns the writes of the entries
// that the check of the history returns. The caller finds the read of p that
// they met after it gives back the token, so that the search does not hold
// up the other commits.
func (a *Adjudicator) decide(ctx context.Context, p prepared) (commitrequest.Answer, []*rangeSet, error) {
	if reason, later, ok := a.history.check(p.req.Snapshot, p.reads); ok {
		return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: reason, LSN: a.appended}, later, nil
	}
	if p.req.NoWrite() {
		return commitrequest.Answer{Kind: commitrequest.Committed}, nil, nil
	}
	if p.req.Catalog < a.catalog || (p.req.ChangesCatalog && p.req.CatalogVersion > 0 && p.req.CatalogVersion <= a.catalog) {
		return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: a.catalogLSN}, nil, nil
	}
	now := a.clock.Now()
	mutations, filled := a.fill(p.req.Mutations, p.req.Marks, now)
	lsn, err := a.append(ctx, now, p.req.CatalogVersion, mutations)
	if err != nil {
		return commitrequest.Answer{}, nil, err
	}
	a.counters.appended(lsn, filled, p.req.Mutations)
	a.history.add(lsn, p.writes)
	if p.req.ChangesCatalog {
		a.catalogLSN = lsn
		if p.req.CatalogVersion > 0 {
			a.catalog = p.req.CatalogVersion
		} else {
			a.catalog = lsn
		}
	}
	a.metrics.TxHistorySize(a.history.size)
	return commitrequest.Answer{Kind: commitrequest.Committed, LSN: lsn}, nil, nil
}

// fill returns the mutations of an entry: mutations, and then the write of
// each mark of marks. now is the leader time of the entry. A mark of a
// counter that the Adjudicator no longer holds writes nothing. fill also
// returns the value that each other mark of a counter writes. The caller
// holds the token of serial, so the values of the marks follow the order of
// the LSNs.
func (a *Adjudicator) fill(mutations []logentry.Mutation, marks []commitrequest.Mark, now time.Time) ([]logentry.Mutation, []filled) {
	if len(marks) == 0 {
		return mutations, nil
	}
	out := make([]logentry.Mutation, 0, len(mutations)+len(marks))
	out = append(out, mutations...)
	var counters []filled
	for _, m := range marks {
		var v uint64
		appendNumber := binary.AppendUvarint
		switch m.Value {
		case commitrequest.HighestObjectID:
			v = a.ids.last()
		case commitrequest.LeaderTime:
			// The leader time does not go back, and starts after the epoch.
			v = uint64(now.UnixNano())
			appendNumber = binary.BigEndian.AppendUint64
		case commitrequest.Counter:
			c, high := a.counters.value(m.Key)
			if c == nil {
				continue
			}
			v = high
			counters = append(counters, filled{c: c, value: v})
		}
		value := make([]byte, 0, len(m.Prefix)+(1+len(m.Plus))*binary.MaxVarintLen64+len(m.Suffix))
		value = appendNumber(append(value, m.Prefix...), v)
		for _, plus := range m.Plus {
			value = appendNumber(value, v+plus)
		}
		value = append(value, m.Suffix...)
		out = append(out, logentry.TablePut{Key: m.Key, Value: value})
	}
	return out, counters
}

// append appends the entry of mutations with the leader time now, and
// returns its LSN. The caller holds the token of serial, so the leader times
// of the entries do not go back in the order of their LSNs.
//
// When append fails, the entry has no LSN, and the Journal never commits it.
// It fails with LEADER_UNAVAILABLE when the Journal is closed.
func (a *Adjudicator) append(ctx context.Context, now time.Time, catalogVersion logentry.LSN, mutations []logentry.Mutation) (logentry.LSN, error) {
	data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: now, CatalogVersion: catalogVersion, Mutations: mutations})
	if err != nil {
		return 0, fmt.Errorf("encode the entry of %d mutations: %w", len(mutations), err)
	}
	a.waits.handOver(ctx)
	lsn, err := a.journal.Append(ctx, data)
	a.waits.handedOver(lsn, err == nil)
	switch {
	case err == nil:
		a.appended = lsn
		return lsn, nil
	case ctx.Err() != nil:
		return 0, ctx.Err()
	case a.closed != nil && errors.Is(err, a.closed):
		return 0, dberr.New(reasons.LeaderUnavailable, "the log layer is closed, so the transaction did not commit")
	}
	return 0, fmt.Errorf("append the entry of %d mutations: %w", len(mutations), err)
}

// await waits until the Journal committed the entry of the answer ans, when
// ans is Committed with an entry, and returns the answer. It answers Unknown
// with COMMIT_RESULT_UNKNOWN when the Journal cannot tell whether the entry
// is committed, and when StopWaiting ends the wait first. It answers Unknown
// with the error of ctx when ctx ends first.
func (a *Adjudicator) await(ctx context.Context, ans commitrequest.Answer) commitrequest.Answer {
	if ans.Kind != commitrequest.Committed || ans.LSN == 0 {
		return ans
	}
	wctx, stop := a.waits.until(ctx)
	defer stop()
	err := a.journal.WaitCommitted(wctx, ans.LSN)
	if err == nil {
		return ans
	}
	a.waits.done(ans.LSN)
	switch {
	case ctx.Err() != nil:
		return commitrequest.Answer{Kind: commitrequest.Unknown, Err: ctx.Err()}
	case a.waits.passed():
		return commitrequest.Answer{Kind: commitrequest.Unknown, Err: dberr.New(reasons.CommitResultUnknown, "the server stopped waiting for the log layer to confirm the commit of the entry of the transaction, because the wait for the transactions in progress reached its limit while the server stops; the transaction may have committed or not")}
	}
	return commitrequest.Answer{Kind: commitrequest.Unknown, Err: dberr.New(reasons.CommitResultUnknown, "the log layer did not confirm the commit of the entry of the transaction, so the transaction may have committed or not")}
}

// Release records that the caller of the commit of the entry at lsn, which
// the Adjudicator answered with Committed, no longer waits for the entry.
func (a *Adjudicator) Release(lsn logentry.LSN) { a.waits.done(lsn) }

// StopWaiting ends the wait of each commit for the Journal, and closes the
// channel of Stopped. A commit whose entry the Journal has not committed
// answers Unknown with COMMIT_RESULT_UNKNOWN at once, because the Journal
// took the entry and can still commit it. The commits that hand their
// entries to the Journal after StopWaiting do not wait either.
//
// StopWaiting returns the contexts of the commits that hand their entries to
// the Journal, of the commits whose entries the Journal took, and of the
// commits answered Committed whose callers did not call Release yet. It takes
// them at the moment it ends the waits, so a caller that Stopped wakes, and
// that calls Release at once, is among them.
func (a *Adjudicator) StopWaiting() []context.Context {
	if a.beforeStop != nil {
		a.beforeStop()
	}
	return a.waits.stop()
}

// Stopped returns a channel that closes when StopWaiting is called. The
// caller of a commit stops its own wait for the entry then.
func (a *Adjudicator) Stopped() <-chan struct{} { return a.waits.stopped() }

// objectIDs gives the object IDs. A transaction takes an ID from it, and not
// from the state of its snapshot, so the ID is not a read of the transaction,
// and two transactions that create objects at the same time do not conflict.
// It never gives an ID twice, also to two transactions that run at the same
// time. An ID of a transaction that does not commit is not given again
// either.
//
// Its methods are safe for concurrent use.
type objectIDs struct {
	mu sync.Mutex
	// highest is the highest object ID that the Adjudicator gave, or that
	// the instance gave before the term.
	highest uint64
}

// NewObjectID returns an object ID that the instance never gave. The commit
// of the transaction that took it fills the mark HighestObjectID with the
// same ID or a higher one.
func (a *Adjudicator) NewObjectID() (uint64, error) {
	a.ids.mu.Lock()
	defer a.ids.mu.Unlock()
	if a.ids.highest == math.MaxUint64 {
		return 0, fmt.Errorf("the instance gave every object ID up to %d", a.ids.highest)
	}
	a.ids.highest++
	return a.ids.highest, nil
}

// last returns the highest object ID that the Adjudicator gave. It is at
// least the ID of each object that a transaction committed, and only grows.
func (o *objectIDs) last() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.highest
}
