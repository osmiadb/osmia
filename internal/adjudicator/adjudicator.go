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
//
// The history pairs a bounded FIFO eviction queue with two maxLSN-augmented
// Interval B-Trees: one for single-key writes and one for general ranges. Each
// tree deduplicates identical ranges by storing the highest live LSN, prunes
// subtrees by maxLSN and interval bounds in O(1), and validates request reads
// in index order with zero heap allocations.
// The Adjudicator also maintains a bounded per-shard deterministic LRU cache
// (32 MiB) of 4,096-bit forward bitmap index chunks so concurrent transactions
// setting or clearing bits in the same chunk merge cleanly without write-write
// conflicts, while recording Point(Key) in the history so concurrent forward
// range readers conflict with TX_CONFLICT. In the same way, it holds a bounded
// deterministic LRU cache (65,536 counters) of the counters of the internal
// sequence numbers of the rows of the Append-Only tables, and gives the rows
// of each append their numbers when it decides the commit.
package adjudicator

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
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
	// ReadChunk reads uncached 4,096-bit forward bitmap chunks and counters
	// of the sequence numbers of the Append-Only tables from a state at or
	// after a requested LSN. Required when commit requests carry BitmapEdits
	// or ColumnarAppends; may be nil otherwise.
	ReadChunk commitrequest.ReadChunk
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
	// changed the catalog, or 0 when none did. Only the holder of the token of
	// serial uses it. catalogLSN is the LSN of that entry on this Adjudicator's
	// journal; only the holder of the token of serial writes it, and callers
	// may observe it concurrently through CatalogLSN.
	catalog    logentry.LSN
	catalogLSN atomic.Uint64
	// history is the history of the entries of the term. Only the holder
	// of the token of serial uses it.
	history history
	// ids gives the object IDs.
	ids objectIDs
	// counters holds the counters of the AUTO_INCREMENT columns and internal
	// row_id_counter keys.
	counters counters
	// bitmaps holds the bounded LRU cache of canonical 4,096-bit forward
	// bitmap chunks.
	bitmaps bitmapCache
	// seqs holds the bounded LRU cache of the counters of the sequence
	// numbers of the rows of the Append-Only tables.
	seqs      seqCache
	readChunk commitrequest.ReadChunk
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
	a := &Adjudicator{
		journal:   c.Journal,
		closed:    c.Closed,
		clock:     lc,
		metrics:   c.Metrics,
		serial:    make(chan struct{}, 1),
		appended:  c.Floor,
		catalog:   c.CatalogVersion,
		history:   history{floor: c.Floor, max: maxHistoryBytes},
		ids:       objectIDs{highest: c.ObjectIDs},
		counters:  counters{held: map[string]*counter{}, max: maxHeldCounters, flush: flushCounters, floor: c.Floor, deleteBudget: maxDeleteBytes, deletesFrom: c.Floor},
		bitmaps:   newBitmapCache(c.Floor, maxBitmapCacheBytes),
		seqs:      newSeqCache(c.Floor, maxSeqCounters),
		readChunk: c.ReadChunk,
		waits:     newWaits(),
	}
	if c.CatalogVersion > 0 {
		a.catalogLSN.Store(uint64(c.Floor))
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

// CatalogLSN returns the LSN of the last entry that changed the catalog on
// this Adjudicator's journal, or 0 when none did. It reflects the entry as
// soon as the Adjudicator appends it to the Journal, before the Journal
// commits it.
func (a *Adjudicator) CatalogLSN() logentry.LSN { return logentry.LSN(a.catalogLSN.Load()) }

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
	if err := checkMarks(req.Marks); err != nil {
		return commitrequest.Answer{}, err
	}
	if err := checkBitmapEdits(req.BitmapEdits, a.readChunk); err != nil {
		return commitrequest.Answer{}, err
	}
	if err := checkColumnarAppends(req.ColumnarAppends, a.readChunk); err != nil {
		return commitrequest.Answer{}, err
	}
	for {
		preloaded, err := a.preload(ctx, req)
		if err != nil {
			return commitrequest.Answer{}, err
		}
		if err := a.lock(ctx); err != nil {
			return commitrequest.Answer{}, err
		}
		ans, missing, err := a.decide(ctx, req, preloaded)
		a.unlock()
		if err != nil {
			return commitrequest.Answer{}, err
		}
		if len(missing) > 0 {
			continue
		}
		return a.await(ctx, ans), nil
	}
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
	if err := checkMarks(req.Marks); err != nil {
		r.End()
		return commitrequest.Answer{}, err
	}
	if err := checkBitmapEdits(req.BitmapEdits, r.a.readChunk); err != nil {
		r.End()
		return commitrequest.Answer{}, err
	}
	if err := checkColumnarAppends(req.ColumnarAppends, r.a.readChunk); err != nil {
		r.End()
		return commitrequest.Answer{}, err
	}
	for {
		preloaded, err := r.a.preload(ctx, req)
		if err != nil {
			r.End()
			return commitrequest.Answer{}, err
		}
		ans, missing, err := r.a.decide(ctx, req, preloaded)
		if err != nil {
			r.End()
			return commitrequest.Answer{}, err
		}
		if len(missing) > 0 {
			continue
		}
		r.End()
		return r.a.await(ctx, ans), nil
	}
}

// End ends the run alone. A call after the end does nothing.
func (r *Alone) End() {
	if !r.ended {
		r.ended = true
		r.a.unlock()
	}
}

// checkMarks fails when any mark of marks cannot be filled.
func checkMarks(marks []commitrequest.Mark) error {
	for _, m := range marks {
		if err := checkMark(m); err != nil {
			return err
		}
	}
	return nil
}

// preloaded holds what a request needs that the caches did not hold, read
// before the caller takes the token of serial.
type preloaded struct {
	chunks map[string]loadedChunk
	seqs   map[string]loadedSeq
}

// preload reads the bitmap chunks and the counters of the sequence numbers of
// req that the caches do not hold.
func (a *Adjudicator) preload(ctx context.Context, req commitrequest.Request) (preloaded, error) {
	chunks, err := a.bitmaps.preload(ctx, req.BitmapEdits, req.Mutations, a.readChunk)
	if err != nil {
		return preloaded{}, err
	}
	seqs, err := a.seqs.preload(ctx, req.ColumnarAppends, req.Mutations, a.readChunk)
	if err != nil {
		return preloaded{}, err
	}
	return preloaded{chunks: chunks, seqs: seqs}, nil
}

// decide decides the request req, and appends its entry when it commits. The
// caller holds the token of serial.
//
// A request aborts when the history cannot tell what an entry after its
// snapshot wrote, or when such an entry wrote into a range that it read. The
// check comes before the check of the catalog, because a request that
// aborts reads again. A request with no write gets the check only.
func (a *Adjudicator) decide(ctx context.Context, req commitrequest.Request, pre preloaded) (commitrequest.Answer, [][]byte, error) {
	if reason, read, ok := a.history.check(req.Snapshot, req.Reads); ok {
		return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: reason, LSN: a.appended, Read: read}, nil, nil
	}
	if req.NoWrite() {
		return commitrequest.Answer{Kind: commitrequest.Committed}, nil, nil
	}
	if req.Catalog < a.catalog || (req.ChangesCatalog && req.CatalogVersion > 0 && req.CatalogVersion <= a.catalog) {
		return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: a.CatalogLSN()}, nil, nil
	}
	updates, missing, err := a.bitmaps.prepare(req.BitmapEdits, req.Mutations, pre.chunks)
	if err != nil || len(missing) > 0 {
		return commitrequest.Answer{}, missing, err
	}
	seqs, missing, err := a.seqs.prepare(req.ColumnarAppends, req.Mutations, pre.seqs)
	if err != nil || len(missing) > 0 {
		return commitrequest.Answer{}, missing, err
	}
	now := a.clock.Now()
	mutations, filled := a.fill(req.Mutations, req.Marks, now)
	if columnar := columnarMutations(req, seqs); len(updates) > 0 || len(columnar) > 0 {
		out := make([]logentry.Mutation, 0, len(mutations)+len(updates)+len(columnar))
		out = append(out, mutations...)
		for _, u := range updates {
			if len(u.data) == 0 {
				out = append(out, logentry.TableDelete{Key: u.key})
			} else {
				out = append(out, logentry.TablePut{Key: u.key, Value: u.data})
			}
		}
		mutations = append(out, columnar...)
	}
	lsn, err := a.append(ctx, now, req.CatalogVersion, mutations)
	if err != nil {
		return commitrequest.Answer{}, nil, err
	}
	a.counters.appended(lsn, filled, req.Mutations)
	a.bitmaps.commit(lsn, req.Mutations, updates)
	a.seqs.commit(lsn, req.Mutations, seqs.updates)
	writes := req.Writes
	if len(updates) > 0 {
		allWrites := make([]commitrequest.Range, 0, len(req.Writes)+len(updates))
		allWrites = append(allWrites, req.Writes...)
		for _, u := range updates {
			allWrites = append(allWrites, commitrequest.Point(u.key))
		}
		writes = allWrites
	}
	a.history.add(lsn, writes)
	if req.ChangesCatalog {
		a.catalogLSN.Store(uint64(lsn))
		if req.CatalogVersion > 0 {
			a.catalog = req.CatalogVersion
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
