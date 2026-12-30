package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// t0 is the time of the clock of the tests.
var t0 = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)

// fixedClock is a clock whose time the test sets.
type fixedClock struct{ now time.Time }

func (c *fixedClock) WallNow() clock.Wall { return clock.WallOf(c.now) }
func (c *fixedClock) MonoNow() clock.Mono { return clock.MonoFromElapsed(c.now.Sub(t0)) }

// recordingLog is a Journal in memory that keeps the bytes of each entry
// that Append took, in the order of their LSNs.
type recordingLog struct {
	*mem.Log
	entries [][]byte
	// appendErr, when not nil, is the error of each Append, which then
	// takes no entry. Only the goroutine of the test sets it.
	appendErr error
	// lose, when it is true, makes each Append give a Ticket of lostTerm
	// and keep no entry, as a leader that a new leader replaced: the
	// entry never commits. Only the goroutine of the test sets it.
	lose bool
	// readErr and waitErr, when not nil, are the errors of each ReadLSN
	// and of each WaitCommitted. Only the goroutine of the test sets them.
	readErr, waitErr error
}

// lostTerm is the term of the Tickets of the entries that a recordingLog
// loses.
const lostTerm logentry.Term = 99

func (l *recordingLog) Append(ctx context.Context, data []byte) (logentry.Appended, error) {
	if l.appendErr != nil {
		return nil, l.appendErr
	}
	if l.lose {
		return logentry.Accepted{Ticket: logentry.NewTicket(lostTerm, l.CommittedLSN()+1)}, nil
	}
	res, err := l.Log.Append(ctx, data)
	if err == nil {
		switch v := res.(type) {
		case logentry.Accepted:
			l.entries = append(l.entries, bytes.Clone(data))
			_ = v
		case logentry.Full:
			panic("recordingLog.Append: unexpected Full")
		default:
			panic(fmt.Sprintf("recordingLog.Append: unexpected result %T", res))
		}
	}
	return res, err
}

func (l *recordingLog) WaitCommitted(ctx context.Context, ticket logentry.Ticket) error {
	switch {
	case ticket.Term() == lostTerm:
		return fmt.Errorf("a new leader took the LSN %d: %w", ticket.LSN(), journal.ErrEntryLost)
	case l.waitErr != nil:
		return l.waitErr
	}
	return l.Log.WaitCommitted(ctx, ticket)
}

func (l *recordingLog) ReadLSN(ctx context.Context) (logentry.LSN, error) {
	if l.readErr != nil {
		return 0, l.readErr
	}
	return l.Log.ReadLSN(ctx)
}

// mustReadLSN returns the LSN that j confirms for a read, and fails the test
// on an error.
func mustReadLSN(t testing.TB, j Journal) logentry.LSN {
	t.Helper()
	lsn, err := j.ReadLSN(t.Context())
	if err != nil {
		t.Fatalf("ReadLSN: %v", err)
	}
	return lsn
}

// openStateMachine opens the State Machine in the directory dir on fsys,
// with its Table / State layer on the clock c and on the executor ex, which
// runs the background work of the layer. ex runs on c too. The caller closes
// the Machine before ex closes.
func openStateMachine(fsys vfs.FS, dir string, c clock.Clock, ex *background.Executor) (*statemachine.Machine, error) {
	return statemachine.Open(fsys, dir, statemachine.Options{Tables: kv.Options{Clock: c, Executor: ex}})
}

// env is a Journal in memory and a State Machine in memory that the Log
// Layer feeds. The executor ex runs the background work of the State
// Machine.
type env struct {
	log     *recordingLog
	machine *statemachine.Machine
	run     *journaltest.Run
	ex      *background.Executor
}

// newEnv returns an env with the empty state. With feed, a run of the Log
// Layer passes each committed entry to the State Machine. The test ends the
// run and closes both at its end.
func newEnv(t testing.TB, feed bool) *env {
	t.Helper()
	ex := backgroundtest.New(t, clock.Real{})
	m, err := openStateMachine(vfs.NewMem(), "state", clock.Real{}, ex)
	if err != nil {
		t.Fatalf("open the state machine: %v", err)
	}
	e := &env{log: &recordingLog{Log: mem.New()}, machine: m, ex: ex}
	if feed {
		e.run = journaltest.Start(t.Context(), e.log, journaltest.WithoutSnapshots(m))
	}
	t.Cleanup(func() {
		if e.run != nil {
			if err := e.run.Stop(); !errors.Is(err, context.Canceled) {
				t.Errorf("the run of the log layer ended with %v, want the end of its context", err)
			}
		}
		if err := m.Close(); err != nil {
			t.Errorf("close the state machine: %v", err)
		}
		if err := e.log.Close(); err != nil {
			t.Errorf("close the log layer: %v", err)
		}
	})
	return e
}

// start starts a leader on e with the clock c.
func (e *env) start(t testing.TB, c clock.Clock) *Processor {
	t.Helper()
	return e.startWithStats(t, c, nil)
}

func (e *env) startWithStats(t testing.TB, c clock.Clock, stats StatsRecorder) *Processor {
	t.Helper()
	l, err := startOnWithStats(t.Context(), e.log, e.machine.Views(), c, nil, stats)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return l
}

// testMetrics records the metrics of the Query Processor and of the
// Adjudicator.
type testMetrics interface {
	Metrics
	adjudicator.Metrics
}

// startOn starts the term of a leader on log and views, as the node does: a
// new Adjudicator, and the Query Processor on it. Both run on the clock c,
// and record their metrics in m, which can be nil.
func startOn(ctx context.Context, log journal.Log, views *statemachine.Views, c clock.Clock, m testMetrics) (*Processor, error) {
	return startOnWithStats(ctx, log, views, c, m, nil)
}

func startOnWithStats(ctx context.Context, log journal.Log, views *statemachine.Views, c clock.Clock, m testMetrics, stats StatsRecorder) (*Processor, error) {
	state := stateViews{views}
	highest, err := HighestObjectID(state)
	if err != nil {
		return nil, err
	}
	var (
		adjMetrics adjudicator.Metrics
		metrics    Metrics
	)
	if m != nil {
		adjMetrics, metrics = m, m
	}
	adj := adjudicator.Start(adjudicator.Config{
		Journal:    log,
		Closed:     journal.ErrClosed,
		NotLeader:  journal.ErrNotLeader,
		EntryLost:  journal.ErrEntryLost,
		Clock:      c,
		LeaderTime: views.LeaderTime(),
		Floor:      log.CommittedLSN(),
		ObjectIDs:  uint64(highest),
		Metrics:    adjMetrics,
		ReadChunk:  ReadChunk(state),
		ReadState:  stateReader(state),
		// The shard sends the events of EMIT ASYNC INTO.
		ShardID:       "shard_1",
		ShardMapEpoch: func() ids.ShardMapEpoch { return 1 },
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(c.WallNow().Time()) },
	})
	return Start(ctx, Config{Storage: state, Journal: log, Adjudicator: &testAdjudicator{Adjudicator: adj}, Clock: c, Metrics: metrics, PendingAudits: NewPendingAudits(), Stats: stats, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(c.WallNow().Time()) }})
}

// stateViews is the State Machine as the Query Processor asks it for
// snapshots.
type stateViews struct{ *statemachine.Views }

func (s stateViews) View() (View, error) {
	v, err := s.Views.View()
	if err != nil {
		return nil, err
	}
	return v, nil
}

// testAdjudicator is the Adjudicator of the tests. It tells whether a run
// alone lasts.
type testAdjudicator struct {
	*adjudicator.Adjudicator
	// alone is true while a run alone lasts.
	alone atomic.Bool
	// aloneNumbers counts the numbers that runs alone took.
	aloneNumbers atomic.Int64
	// beforeTake, when it is not nil, runs once, before the first number
	// that a statement that does not run alone takes.
	beforeTake func()
	// fenceErr, when it is not nil, is the failure of each TenantFence, as
	// on a node that does not lead the shard.
	fenceErr error
}

// StoppedFor returns the single-term test Adjudicator's stop channel.
func (a *testAdjudicator) StoppedFor(logentry.Term) <-chan struct{} {
	return a.Stopped()
}

// TenantFence fails with fenceErr when it is not nil, and returns the fence
// of the Adjudicator otherwise.
func (a *testAdjudicator) TenantFence(t keyspace.Tenant) (keyspace.TenantFence, bool, error) {
	if a.fenceErr != nil {
		return keyspace.TenantFence{}, false, a.fenceErr
	}
	f, ok := a.Adjudicator.TenantFence(t)
	return f, ok, nil
}

// TakeNumber runs beforeTake before it takes the number.
func (a *testAdjudicator) TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error) {
	if f := a.beforeTake; f != nil {
		a.beforeTake = nil
		f()
	}
	return a.Adjudicator.TakeNumber(ctx, m, limit, floor, snapshot, read)
}

func (a *testAdjudicator) TakeNumbersIfMatch(ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) (commitrequest.CounterTakeOutcome, error) {
	if f := a.beforeTake; f != nil {
		a.beforeTake = nil
		f()
	}
	return a.Adjudicator.TakeNumbersIfMatch(ctx, takes, snapshot, read)
}

func (a *testAdjudicator) Alone(ctx context.Context) (Alone, error) {
	r, err := a.Adjudicator.Alone(ctx)
	if err != nil {
		return nil, err
	}
	a.alone.Store(true)
	return &testAlone{Alone: r, a: a}, nil
}

// testAlone is a run alone of a testAdjudicator.
type testAlone struct {
	*adjudicator.Alone
	a *testAdjudicator
}

// TakeNumber counts the numbers that statements of runs alone take through
// the run.
func (r *testAlone) TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error) {
	r.a.aloneNumbers.Add(1)
	return r.Alone.TakeNumber(ctx, m, limit, floor, snapshot, read)
}

func (r *testAlone) TakeNumbersIfMatch(ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) (commitrequest.CounterTakeOutcome, error) {
	r.a.aloneNumbers.Add(int64(len(takes)))
	return r.Alone.TakeNumbersIfMatch(ctx, takes, snapshot, read)
}

func (r *testAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	r.a.alone.Store(false)
	return r.Alone.Commit(ctx, req)
}

func (r *testAlone) End() {
	r.a.alone.Store(false)
	r.Alone.End()
}

// step returns the step of the statement sql with the values params.
func step(sql string, params ...types.Value) Step { return Step{SQL: sql, Params: paramsOf(params...)} }

// paramsOf returns the named parameters of a request that sends the values
// vs as $p1, $p2, and so on: NULL for a NULL value.
func paramsOf(vs ...types.Value) ParamMap {
	if len(vs) == 0 {
		return nil
	}
	m := make(ParamMap, len(vs))
	for i, v := range vs {
		slot := bind.ParamSlot{State: bind.ParamValue, Value: v}
		if v.IsNull() {
			slot.State = bind.ParamNull
		}
		m["p"+strconv.Itoa(i+1)] = slot
	}
	return m
}

// executeTx runs steps in l as ExecuteTx does, and as ExecuteCatalogTx does
// when tn is the zero ID and the first step is a statement that
// ExecuteCatalogTx sends, such as DDL.
func executeTx(l *Processor, ctx context.Context, tn tenant.Key, steps []Step, fit func([]exec.Result) error, key *Idempotency) ([]exec.Result, error) {
	if _, ok := tn.Get(); !ok && len(steps) > 0 {
		if p, err := syntax.Parse(steps[0].SQL); err == nil && p.Statement.Kind().Class().Sends(statements.RpcExecuteCatalogTx) {
			res, _, err := l.ExecuteCatalogTx(ctx, steps, fit, key)
			return res, err
		}
	}
	return l.ExecuteTx(ctx, tn, steps, fit, key)
}

// tkString returns the tenant of the tenant ID id of the tenant type
// tk_string, which the tests create, as the catalog of l has it.
func tkString(l *Processor, id string) (tenant.Key, error) {
	return l.ResolveTenant(context.Background(), "tk_string", id, dberr.Sprintf("the tenant of the test"))
}

// tkStringID returns the object ID of the tenant type tk_string in the
// catalog of l, and fails the test when it does not exist.
func tkStringID(t testing.TB, l *Processor) uint64 {
	t.Helper()
	k, err := tkString(l, "x")
	if err != nil {
		t.Fatal(err)
	}
	return uint64(k.TypeID())
}

// batch runs the steps as one batch, and fails the test on an error.
func batch(t testing.TB, l *Processor, steps ...Step) []exec.Result {
	t.Helper()
	res, err := executeTx(l, t.Context(), tenant.Key{}, steps, nil, nil)
	if err != nil {
		t.Fatalf("ExecuteTx: %v", err)
	}
	return res
}

// query runs the query sql, and fails the test on an error. The result has
// the count of the rows.
func query(t *testing.T, l *Processor, sql string) exec.Result {
	t.Helper()
	res := &queryRows{Result: exec.Result{Rows: [][]types.Value{}}}
	if err := l.Query(t.Context(), tenant.Key{}, sql, nil, res); err != nil {
		t.Fatalf("Query %q: %v", sql, err)
	}
	res.MatchedCount = opt.Some(uint64(len(res.Rows)))
	return res.Result
}

// queryRows is the exec.Rows that keeps the columns and the rows of a
// query, in the order that it passes them.
type queryRows struct {
	exec.Result
	// wait, when it is not nil, runs before each row is kept.
	wait func()
}

func (q *queryRows) Columns(cols []exec.Column) error {
	q.Result.Columns = cols
	return nil
}

func (q *queryRows) Row(values []types.Value) error {
	if q.wait != nil {
		q.wait()
	}
	q.Rows = append(q.Rows, values)
	return nil
}

// wantReason fails the test when err is not the error want of the list.
func wantReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Errorf("%s = %v, want the error %s (%s)", what, err, want.Reason(), want.Code())
	}
}

// row returns the values as one row.
func row(values ...types.Value) []types.Value { return values }

var (
	i64 = types.Int64Value
	str = types.StringValue
)

// The table of the tests, and its rows.
const createT = "CREATE TABLE t (id INT64, name STRING, ok Nullable(BOOL), PRIMARY KEY (id))"

var tColumns = []exec.Column{
	{Name: "id", Type: types.Of(types.Int64)},
	{Name: "name", Type: types.Of(types.String)},
	{Name: "ok", Type: typestest.Nullable(types.Of(types.Bool))},
}

// TestABatchReadsItsOwnWritesAndLaterReadersReadTheCommit creates a table,
// inserts rows, and reads them in one batch. A later batch and a query read
// the committed rows.
func TestABatchReadsItsOwnWritesAndLaterReadersReadTheCommit(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	ddlRes := batch(t, l, step(createT))
	if r := ddlRes[0]; r.MatchedCount.IsSome() || r.ChangedCount.IsSome() || r.Columns != nil {
		t.Errorf("the result of CREATE TABLE = %+v, want no count and no rows", r)
	}
	res := batch(t, l,
		step("INSERT INTO t (id, name, ok) VALUES ($p1, $p2, $p3), (1, 'a', NULL)", i64(2), str("b"), types.BoolValue(true)),
		step("SELECT * FROM t"))
	want := [][]types.Value{row(i64(1), str("a"), types.Null()), row(i64(2), str("b"), types.BoolValue(true))}
	if r := res[0]; r.MatchedCount.IsSome() || r.ChangedCount != opt.Some[uint64](2) || r.Columns != nil {
		t.Errorf("the result of INSERT = %+v, want changed_count 2 and no rows", r)
	}
	checkRows(t, "SELECT in the batch", res[1], want)
	checkRows(t, "SELECT in a later batch", batch(t, l, step("SELECT * FROM t"))[0], want)
	checkRows(t, "Query", query(t, l, "SELECT * FROM t"), want)
	if n := l.Snapshots().Len(); n != 0 {
		t.Errorf("%d snapshots live after the batches and the query ended, want 0", n)
	}
}

// checkRows fails the test when the result of a SELECT of the table t does
// not have the rows want, in that order.
func checkRows(t *testing.T, what string, res exec.Result, want [][]types.Value) {
	t.Helper()
	if res.MatchedCount != opt.Some(uint64(len(want))) || !reflect.DeepEqual(res.Columns, tColumns) || !reflect.DeepEqual(res.Rows, want) {
		t.Errorf("%s = %+v, want the count %d, the columns %+v, and the rows %+v", what, res, len(want), tColumns, want)
	}
}

// TestAScanReadsTheWritesOfTheTransactionInTheOrderOfTheKeys writes keys
// before, between, over, and after the keys of the state, and deletes one.
// The keys of the test are after the keys of the catalog.
// A scan reads them in the order of the keys, Get reads the last write, and
// only Get and Scan record a read.
func TestAScanReadsTheWritesOfTheTransactionInTheOrderOfTheKeys(t *testing.T) {
	e := newEnv(t, true)
	data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(t0), Mutations: []logentry.Mutation{
		logentry.TablePut{Key: []byte("b"), Value: []byte("b0")},
		logentry.TablePut{Key: []byte("d"), Value: []byte("d0")},
		logentry.TablePut{Key: []byte("f"), Value: []byte("f0")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	ticket := journaltest.MustAppend(t, t.Context(), e.log, data)
	if err := e.run.WaitApplied(t.Context(), ticket.LSN()); err != nil {
		t.Fatal(err)
	}
	l := e.start(t, &fixedClock{t0})
	s, err := l.snapshot(t.Context(), mustReadLSN(t, l.journal), false)
	if err != nil {
		t.Fatal(err)
	}
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	defer func() {
		if err := tx.Close(); err != nil {
			t.Error(err)
		}
	}()
	for _, op := range []struct {
		key string
		val []byte
		del bool
	}{
		{"a", []byte("a1"), false},
		{"d", []byte("d1"), false},
		{"c", []byte("c1"), false},
		{"f", nil, true},
		{"g", []byte("g1"), false},
		{"x", nil, true},
	} {
		var err error
		if op.del {
			err = tx.Delete([]byte(op.key))
		} else {
			err = tx.Put([]byte(op.key), op.val)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	scan := func(lower, upper string) string {
		var got []string
		var up []byte
		if upper != "" {
			up = []byte(upper)
		}
		if err := tx.Scan(nil, []byte(lower), up, func(key, value []byte) error {
			got = append(got, string(key)+"="+string(value))
			return nil
		}); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		return fmtList(got)
	}
	for _, c := range []struct{ lower, upper, want string }{
		{"a", "", "a=a1 b=b0 c=c1 d=d1 g=g1"},
		{"b", "d", "b=b0 c=c1"},
		{"c", "g", "c=c1 d=d1"},
		{"e", "", "g=g1"},
	} {
		if got := scan(c.lower, c.upper); got != c.want {
			t.Errorf("Scan(%q, %q) = %s, want %s", c.lower, c.upper, got, c.want)
		}
	}
	for key, want := range map[string]string{"a": "a1", "b": "b0", "d": "d1", "f": "", "x": ""} {
		value, found, err := tx.Get(nil, []byte(key))
		if err != nil || found != (want != "") || string(value) != want {
			t.Errorf("Get(%q) = %q, %t, %v, want %q", key, value, found, err, want)
		}
	}
	before := len(tx.Reads())
	if _, _, err := tx.Lookup([]byte("b")); err != nil {
		t.Fatal(err)
	}
	if n := len(tx.Reads()); n != before || n != 9 {
		t.Errorf("the transaction recorded %d reads after Lookup, %d before, want 9: 4 scans and 5 keys", n, before)
	}
}

// fmtList joins the items with spaces.
func fmtList(items []string) string {
	var b bytes.Buffer
	for i, s := range items {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(s)
	}
	return b.String()
}

// TestStartCommitsTheCatalogOnce starts a leader on the empty state, which
// commits the entry of the catalog, and a second leader on that state,
// which commits nothing.
func TestStartCommitsTheCatalogOnce(t *testing.T) {
	e := newEnv(t, true)
	e.start(t, &fixedClock{t0})
	if n := len(e.log.entries); n != 1 {
		t.Fatalf("the first leader appended %d entries, want 1", n)
	}
	got, err := logentry.DecodeEntry(1, e.log.entries[0])
	if err != nil {
		t.Fatal(err)
	}
	want, err := catalog.Bootstrap()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Mutations, sortedMutations(want)) {
		t.Errorf("the first entry has the mutations %v, want the mutations of catalog.Bootstrap %v", got.Mutations, want)
	}
	e.start(t, &fixedClock{t0})
	if n := len(e.log.entries); n != 1 {
		t.Errorf("the second leader appended %d entries, want none", n-1)
	}
}

// sortedMutations returns the puts of mutations in the order of their keys.
func sortedMutations(mutations []logentry.Mutation) []logentry.Mutation {
	sorted := slices.Clone(mutations)
	slices.SortFunc(sorted, func(a, b logentry.Mutation) int {
		return bytes.Compare(a.(logentry.TablePut).Key, b.(logentry.TablePut).Key)
	})
	return sorted
}

// TestStartRefusesAStateBehindTheCommittedEntries starts a leader on a State
// Machine that has not applied the committed entry.
func TestStartRefusesAStateBehindTheCommittedEntries(t *testing.T) {
	e := newEnv(t, false)
	data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(t0)})
	if err != nil {
		t.Fatal(err)
	}
	journaltest.MustAppend(t, t.Context(), e.log, data)
	if _, err := startOn(t.Context(), e.log, e.machine.Views(), &fixedClock{t0}, nil); err == nil {
		t.Error("Start succeeded on a state machine that applied no entry, while the log layer committed 1")
	}
}

// TestTheLeaderTimeDoesNotGoBackFromTheLastEntry starts a leader whose clock
// is behind the leader time of the last entry. Its entries have that leader
// time, so the State Machine applies them.
func TestTheLeaderTimeDoesNotGoBackFromTheLastEntry(t *testing.T) {
	e := newEnv(t, true)
	last := t0.Add(time.Hour)
	lastStamp := ids.StampOf(last)
	data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: lastStamp})
	if err != nil {
		t.Fatal(err)
	}
	ticket := journaltest.MustAppend(t, t.Context(), e.log, data)
	if err := e.run.WaitApplied(t.Context(), ticket.LSN()); err != nil {
		t.Fatal(err)
	}
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createT))
	prev := lastStamp
	for i, data := range e.log.entries[1:] {
		got, err := logentry.DecodeEntry(ticket.LSN()+logentry.LSN(i)+1, data)
		if err != nil {
			t.Fatal(err)
		}
		if got.LeaderTime != prev.Next() {
			t.Errorf("the entry at LSN %d has the stamp %v, want %v", got.LSN, got.LeaderTime, prev.Next())
		}
		prev = got.LeaderTime
	}
	if err := e.run.WaitApplied(t.Context(), e.log.CommittedLSN()); err != nil {
		t.Errorf("the state machine did not apply the entries of the leader: %v", err)
	}
}

// TestARefusedOrFailedStatementCommitsNothing sends batches whose
// statements the leader refuses, or that fail while they run, and queries
// that the leader refuses. None appends an entry.
func TestARefusedOrFailedStatementCommitsNothing(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createT))
	batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)"))
	for _, c := range []struct {
		name  string
		steps []Step
		want  reasons.Error
	}{
		{"a syntax error", []Step{step("SELEC * FROM t")}, reasons.SqlSyntax},
		{"too many values of parameters", []Step{step("SELECT * FROM t", i64(1))}, reasons.InvalidRequest},
		{"a statement of operational control", []Step{step("PAUSE JOB j")}, reasons.InvalidRequest},
		{"BEGIN", []Step{step("BEGIN")}, reasons.InvalidRequest},
		{"an upsert that changes its row twice", []Step{step("INSERT INTO t (id, name, ok) VALUES (2, 'b', NULL), (2, 'c', NULL) ON CONFLICT (id) DO UPDATE SET name = excluded.name")}, reasons.InvalidRequest},
		{"UPDATE IN BACKGROUND", []Step{step("UPDATE t SET name = 'b' IN BACKGROUND")}, reasons.SqlSyntax},
		{"START JOB", []Step{step("START JOB UPDATE t SET name = 'b'")}, reasons.InvalidRequest},
		{"a RETURNING that fails", []Step{step("DELETE FROM t RETURNING 1 / (id - 1)")}, reasons.DivisionByZero},
		{"a read of a table that the batch dropped", []Step{step("DROP TABLE t"), step("SELECT * FROM t")}, reasons.InvalidRequest},
		{"ADD COLUMN without a value for the rows", []Step{step("ALTER TABLE t ADD COLUMN c INT64")}, reasons.InvalidRequest},
		{"ADD COLUMN whose DEFAULT fails", []Step{step("ALTER TABLE t ADD COLUMN c INT64 DEFAULT 1 / 0")}, reasons.DivisionByZero},
		{"ADD COLUMN whose DEFAULT is NULL without NULL", []Step{step("ALTER TABLE t ADD COLUMN c INT64 DEFAULT CAST(NULL AS INT64)")}, reasons.NotNullViolation},
		{"an aggregate function in WHERE", []Step{step("SELECT id FROM t WHERE count(*) > 0")}, reasons.InvalidRequest},
		{"a missing table", []Step{step("SELECT * FROM missing")}, reasons.ObjectNotFound},
		{"a missing namespace", []Step{step("SELECT * FROM nowhere.t")}, reasons.ObjectNotFound},
		{"a table that exists", []Step{step("CREATE TABLE t (id INT64, PRIMARY KEY (id))")}, reasons.ObjectAlreadyExists},
		{"no primary key", []Step{step("CREATE TABLE u (id INT64)")}, reasons.InvalidRequest},
		{"a Nullable primary key", []Step{step("CREATE TABLE u (id Nullable(INT64), PRIMARY KEY (id))")}, reasons.InvalidRequest},
		{"a reserved name of a constraint", []Step{step("CREATE TABLE u (id INT64, CONSTRAINT _k PRIMARY KEY (id))")}, reasons.InvalidValue},
		{"a reserved name of a column", []Step{step("CREATE TABLE u (id INT64, _k INT64, PRIMARY KEY (id))")}, reasons.InvalidValue},
		{"a DEFAULT that reads a column", []Step{step("CREATE TABLE u (id INT64, n INT64 DEFAULT id, PRIMARY KEY (id))")}, reasons.InvalidRequest},
		{"a primary key of JSON", []Step{step("CREATE TABLE u (id JSON, PRIMARY KEY (id))")}, reasons.InvalidRequest},
		{"two columns with one name", []Step{step("CREATE TABLE u (id INT64, id STRING, PRIMARY KEY (id))")}, reasons.ObjectAlreadyExists},
		{"NULL in a column without NULL", []Step{step("INSERT INTO t (id, name, ok) VALUES (2, NULL, NULL)")}, reasons.NotNullViolation},
		{"a missing column", []Step{step("INSERT INTO t (id, nope) VALUES (2, 1)")}, reasons.ObjectNotFound},
		{"a column without a value", []Step{step("INSERT INTO t (id) VALUES (2)")}, reasons.NotNullViolation},
		{"a literal of another type", []Step{step("INSERT INTO t (id, name, ok) VALUES (TRUE, 'a', NULL)")}, reasons.TypeMismatch},
		{"a parameter of another type", []Step{step("INSERT INTO t (id, name, ok) VALUES ($p1, 'a', NULL)", str("2"))}, reasons.TypeMismatch},
		{"an integer out of range", []Step{step("INSERT INTO t (id, name, ok) VALUES (99999999999999999999, 'a', NULL)")}, reasons.ValueOutOfRange},
		{"a row with too few values", []Step{step("INSERT INTO t (id, name, ok) VALUES (2, 'a')")}, reasons.InvalidRequest},
		{"a primary key that exists", []Step{step("INSERT INTO t (id, name, ok) VALUES (2, 'a', NULL)"), step("INSERT INTO t (id, name, ok) VALUES (1, 'b', NULL)")}, reasons.UniqueViolation},
		{"a primary key twice in one statement", []Step{step("INSERT INTO t (id, name, ok) VALUES (2, 'a', NULL), (2, 'b', NULL)")}, reasons.UniqueViolation},
		{"a failure after DDL", []Step{step("CREATE TABLE u (id INT64, PRIMARY KEY (id))"), step("CREATE TABLE u (id INT64, PRIMARY KEY (id))")}, reasons.ObjectAlreadyExists},
	} {
		t.Run(c.name, func(t *testing.T) {
			before := e.log.CommittedLSN()
			_, err := executeTx(l, t.Context(), tenant.Key{}, c.steps, nil, nil)
			wantReason(t, "ExecuteTx", err, c.want)
			if after := e.log.CommittedLSN(); after != before {
				t.Errorf("the batch committed the entries from LSN %d up to LSN %d, want none", before+1, after)
			}
		})
	}
	for _, c := range []struct {
		name, sql string
		want      reasons.Error
	}{
		{"INSERT", "INSERT INTO t (id, name, ok) VALUES (2, 'a', NULL)", reasons.InvalidRequest},
		{"CREATE TABLE", "CREATE TABLE u (id INT64, PRIMARY KEY (id))", reasons.InvalidRequest},
		{"EXPLAIN of CREATE TABLE", "EXPLAIN CREATE TABLE u (id INT64, PRIMARY KEY (id))", reasons.InvalidRequest},
	} {
		t.Run("Query of "+c.name, func(t *testing.T) {
			err := l.Query(t.Context(), tenant.Key{}, c.sql, nil, &queryRows{})
			wantReason(t, "Query", err, c.want)
		})
	}
	checkRows(t, "SELECT after the refused batches", query(t, l, "SELECT * FROM t"), [][]types.Value{row(i64(1), str("a"), types.Null())})
	res := batch(t, l, step("CREATE TABLE IF NOT EXISTS t (other INT64, PRIMARY KEY (other))"))
	if len(res) != 1 || res[0].MatchedCount.IsSome() || res[0].ChangedCount.IsSome() || res[0].Columns != nil {
		t.Errorf("CREATE TABLE IF NOT EXISTS of a table that exists = %+v, want one result with no count and no rows", res)
	}
	checkRows(t, "SELECT after CREATE TABLE IF NOT EXISTS", query(t, l, "SELECT * FROM t"), [][]types.Value{row(i64(1), str("a"), types.Null())})
	if n := l.Snapshots().Len(); n != 0 {
		t.Errorf("%d snapshots live after the batches ended, want 0", n)
	}
}

// TestDrainWaitsForTheTransactionsInProgress begins a transaction, drains,
// and ends the transaction. The drain refuses each new transaction, and
// returns when the transaction ends.
func TestDrainWaitsForTheTransactionsInProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := idleLeader()
		if err := l.slots.Begin(slotgate.KindBatch); err != nil {
			t.Fatal(err)
		}
		drained := make(chan error, 1)
		go func() { drained <- l.Drain(t.Context()) }()
		synctest.Wait()
		if len(drained) != 0 {
			t.Fatal("Drain returned while a transaction is in progress")
		}
		wantReason(t, "begin while Drain waits", l.slots.Begin(slotgate.KindBatch), reasons.LeaderUnavailable)
		l.slots.End(slotgate.KindBatch)
		if err := <-drained; err != nil {
			t.Errorf("Drain = %v after the transaction ended, want nil", err)
		}
		if err := l.Drain(t.Context()); err != nil {
			t.Errorf("a second Drain = %v, want nil", err)
		}
	})
}

// TestDrainFailsWhenItsContextEnds drains while a transaction is in
// progress, with a context that has ended.
func TestDrainFailsWhenItsContextEnds(t *testing.T) {
	l := idleLeader()
	if err := l.slots.Begin(slotgate.KindBatch); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := l.Drain(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Drain = %v, want the end of its context", err)
	}
	l.slots.End(slotgate.KindBatch)
}

// TestADrainedLeaderRefusesBatchesAndQueries drains a leader, and sends a
// batch and a query.
func TestADrainedLeaderRefusesBatchesAndQueries(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step(createT))
	if err := l.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("SELECT * FROM t")}, nil, nil)
	wantReason(t, "ExecuteTx after Drain", err, reasons.LeaderUnavailable)
	err = l.Query(t.Context(), tenant.Key{}, "SELECT * FROM t", nil, &queryRows{})
	wantReason(t, "Query after Drain", err, reasons.LeaderUnavailable)
}
