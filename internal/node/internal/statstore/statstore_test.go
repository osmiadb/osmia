package statstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/node/internal/diskmon"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// testBase is fixed far in the future so Virtual.Advance never turns into a
// no-op against wall time.
var testBase = time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)

type postWaiter struct {
	lsn logentry.LSN
	ch  chan struct{}
}

type testShard struct {
	t                 *testing.T
	id                ids.ShardID
	enableTenantStats bool
	isGlobal          bool
	clk               *clock.Virtual
	ex                *background.Executor
	pool              *kv.Pool
	machine           *statemachine.Machine
	log               *mem.Log
	adj               *adjudicator.Adjudicator
	coord             *Coordinator
	disk              atomic.Uint64 // a diskmon.TransitionGen
	kvReads           atomic.Int64
	commits           atomic.Int64

	mu           sync.Mutex
	onPreApply   func(lsn logentry.LSN, muts []logentry.Mutation)
	onPostApply  func(lsn logentry.LSN)
	postLSN      logentry.LSN
	postWaiters  []postWaiter
	beforeCommit func(*commitrequest.Request)
	onOpenView   func() (View, bool, error)
	onGet        func(key []byte)
	onScan       func(lower, upper []byte)
	onCursorScan func(rows int)
	commitWrap   func(shardcommit.Leader) shardcommit.Leader
	onFatal      func(error)
	committed    []commitrequest.Request
}

type hookCursor struct {
	c            cursor.RangeCursor
	onCursorScan func(rows int)
}

func (h hookCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	rows := 0
	err := h.c.Scan(lower, upper, func(key, value []byte) error {
		rows++
		return fn(key, value)
	})
	if h.onCursorScan != nil {
		h.onCursorScan(rows)
	}
	return err
}

func (h hookCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return h.c.ScanReverse(lower, upper, fn)
}

func (h hookCursor) Close() error { return h.c.Close() }

type countingView struct {
	v  *statemachine.View
	ts *testShard
}

func (c countingView) LSN() logentry.LSN            { return c.v.LSN() }
func (c countingView) CatalogVersion() logentry.LSN { return c.v.CatalogVersion() }
func (c countingView) Close() error                 { return c.v.Close() }
func (c countingView) Cursor() (cursor.RangeCursor, error) {
	c.ts.kvReads.Add(1)
	cur, err := c.v.Cursor()
	if err != nil {
		return nil, err
	}
	c.ts.mu.Lock()
	fn := c.ts.onCursorScan
	c.ts.mu.Unlock()
	if fn != nil {
		return hookCursor{c: cur, onCursorScan: fn}, nil
	}
	return cur, nil
}
func (c countingView) Get(key []byte) ([]byte, bool, error) {
	c.ts.kvReads.Add(1)
	c.ts.mu.Lock()
	fn := c.ts.onGet
	c.ts.mu.Unlock()
	if fn != nil {
		fn(key)
	}
	return c.v.Get(key)
}
func (c countingView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	c.ts.kvReads.Add(1)
	c.ts.mu.Lock()
	hook := c.ts.onScan
	c.ts.mu.Unlock()
	if hook != nil {
		hook(lower, upper)
	}
	return c.v.Scan(lower, upper, fn)
}

type testApplier struct {
	ts *testShard
}

func (a testApplier) AppliedLSN() logentry.LSN { return a.ts.machine.AppliedLSN() }
func (a testApplier) Apply(ticket logentry.Ticket, data []byte) error {
	lsn := ticket.LSN()
	e, err := logentry.DecodeEntry(lsn, data)
	if err == nil && a.ts.coord != nil {
		a.ts.coord.PreApplyEntry(a.ts.id, lsn, e.Mutations)
	}
	a.ts.mu.Lock()
	pre := a.ts.onPreApply
	post := a.ts.onPostApply
	a.ts.mu.Unlock()
	if pre != nil && err == nil {
		pre(lsn, e.Mutations)
	}
	if aerr := a.ts.machine.Apply(lsn, data); aerr != nil {
		return aerr
	}
	if post != nil {
		post(lsn)
	}
	a.ts.mu.Lock()
	if lsn > a.ts.postLSN {
		a.ts.postLSN = lsn
	}
	remaining := a.ts.postWaiters[:0]
	for _, w := range a.ts.postWaiters {
		if a.ts.postLSN >= w.lsn {
			close(w.ch)
		} else {
			remaining = append(remaining, w)
		}
	}
	a.ts.postWaiters = remaining
	a.ts.mu.Unlock()
	return nil
}

func (ts *testShard) waitPostApply() {
	target := ts.log.CommittedLSN()
	ts.mu.Lock()
	if ts.postLSN >= target {
		ts.mu.Unlock()
		return
	}
	ch := make(chan struct{})
	ts.postWaiters = append(ts.postWaiters, postWaiter{lsn: target, ch: ch})
	ts.mu.Unlock()
	<-ch
}
func (a testApplier) TakeSnapshot() (journal.Snapshot, error) {
	return nil, errors.New("unsupported")
}
func (a testApplier) InstallSnapshot(journal.Snapshot) error {
	return errors.New("unsupported")
}

func newTestShard(t *testing.T, base time.Time) *testShard {
	t.Helper()
	return newTestShardWithOptions(t, ids.ShardID("global"), base, false, false)
}

func newTestShardWithOptions(t *testing.T, id ids.ShardID, base time.Time, enableTenantStats, isGlobal bool) *testShard {
	t.Helper()
	clk := clock.NewVirtual(clock.Real{})
	delta := base.Sub(clk.WallNow().Time())
	if delta <= 0 {
		t.Fatalf("test clock base %v is not strictly after wall clock %v (delta=%v)", base, clk.WallNow().Time(), delta)
	}
	if _, err := clk.Advance(delta); err != nil {
		t.Fatal(err)
	}
	ex := backgroundtest.New(t, clk)
	pool := kv.NewPool(kv.PoolOptions{})
	t.Cleanup(func() { _ = pool.Close() })
	m, err := statemachine.Open(vfs.NewMem(), string(id), statemachine.Options{
		Tables:   kv.Options{OnBroken: func(err error) { t.Errorf("kv broken: %v", err) }, Clock: clk, Pool: pool, Executor: ex},
		Streams:  stream.Options{OnBroken: func(err error) { t.Errorf("stream broken: %v", err) }, Files: pool.Files()},
		Columnar: columnar.Options{Cache: columnar.NewChunkCache(0), OnCorrupt: func(err error) { t.Errorf("col corrupt: %v", err) }, OnFatalIO: func(err error) { t.Errorf("col io: %v", err) }, Files: pool.Files()},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	l := mem.New()
	t.Cleanup(func() { _ = l.Close() })
	ts := &testShard{
		t:                 t,
		id:                id,
		enableTenantStats: enableTenantStats,
		isGlobal:          isGlobal,
		clk:               clk,
		ex:                ex,
		pool:              pool,
		machine:           m,
		log:               l,
	}
	stage := ex.Stage("test apply", func(ctx context.Context) error {
		return l.Run(ctx, testApplier{ts: ts})
	}, func() <-chan struct{} {
		return m.Views().Wait(l.CommittedLSN())
	})
	t.Cleanup(func() { _ = stage.Stop() })

	ts.adj = adjudicator.Start(adjudicator.Config{
		Journal:       l,
		Closed:        journal.ErrClosed,
		NotLeader:     journal.ErrNotLeader,
		EntryLost:     journal.ErrEntryLost,
		Clock:         clk,
		LeaderTime:    opt.Some(ids.StampOf(base)),
		WaitApplied:   m.Views().Wait,
		IsDiskFull:    ts.isDiskFull,
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	t.Cleanup(func() { ts.adj.StopWaiting() })

	ts.coord = ts.newCoordinator(ex)
	ts.coord.OnBecameLeader(ts.id)
	return ts
}

func (ts *testShard) diskState() diskmon.TransitionGen {
	return diskmon.TransitionGen(ts.disk.Load())
}

func (ts *testShard) isDiskFull() bool { return ts.diskState().Full() }

// storeDisk changes the disk state without delivering a transition callback.
func (ts *testShard) storeDisk(full bool) {
	if ts.isDiskFull() != full {
		ts.disk.Add(1)
	}
}

func (ts *testShard) setDiskFull(full bool) {
	prev := ts.diskState()
	ts.storeDisk(full)
	if gen := ts.diskState(); gen != prev {
		ts.coord.OnDiskTransition(gen)
	}
}

// passFlushInterval moves the clock past the first flush interval of a term, so
// that the next flush step writes what was recorded.
func (ts *testShard) passFlushInterval(t *testing.T) {
	t.Helper()
	if _, err := ts.clk.Advance(FlushInterval); err != nil {
		t.Fatal(err)
	}
}

func (ts *testShard) newCoordinator(ex *background.Executor) *Coordinator {
	return New(Config{
		Clock:         ts.clk,
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(ts.clk.WallNow().Time()) },
		Executor:      ex,
		DiskState:     ts.diskState,
		StopOnFailure: func(err error) {
			ts.mu.Lock()
			fn := ts.onFatal
			ts.mu.Unlock()
			if fn != nil {
				fn(err)
				return
			}
			ts.t.Errorf("statstore fatal: %v", err)
		},
		Shards: []ShardConfig{{
			ID:                ts.id,
			EnableTenantStats: ts.enableTenantStats,
			IsGlobal:          ts.isGlobal,
			OpenView: func() (View, error) {
				ts.mu.Lock()
				ov := ts.onOpenView
				ts.mu.Unlock()
				if ov != nil {
					if v, used, err := ov(); used {
						return v, err
					}
				}
				v, err := ts.machine.Views().View()
				if err != nil {
					return nil, err
				}
				return countingView{v: v, ts: ts}, nil
			},
			AppliedLSN:  ts.machine.Views().Applied,
			WaitApplied: ts.machine.Views().Wait,
			Leading: func() (shardcommit.Leader, error) {
				ts.mu.Lock()
				wrap := ts.commitWrap
				ts.mu.Unlock()
				if wrap != nil {
					return wrap(ts.adj), nil
				}
				return ts.adj, nil
			},
			LeaderTime: ts.adj.LeaderTime,
			Stopped:    ts.adj.Stopped,
			BeforeCommit: func(req *commitrequest.Request) {
				ts.commits.Add(1)
				ts.mu.Lock()
				ts.committed = append(ts.committed, *req)
				fn := ts.beforeCommit
				ts.mu.Unlock()
				if fn != nil {
					fn(req)
				}
			},
		}},
	})
}

func (ts *testShard) appendRawMutations(t *testing.T, _ time.Time, muts []logentry.Mutation) logentry.LSN {
	t.Helper()
	ans, err := ts.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:  ts.log.CommittedLSN(),
		Mutations: muts,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("append raw mutations: ans=%+v err=%v", ans, err)
	}
	<-ts.machine.Views().Wait(ans.LSN)
	ts.adj.Release(ans.Ticket)
	return ans.LSN
}

func (ts *testShard) countPersistedInPeriod(t *testing.T, period ids.StatsPeriodStart) int {
	t.Helper()
	sp, err := keyspace.StatementStatsPeriodSpan(period)
	if err != nil {
		t.Fatal(err)
	}
	v, err := ts.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	n := 0
	if err := v.Scan(sp.Start, sp.End, func(_, _ []byte) error {
		n++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

func (ts *testShard) readAll(t *testing.T) []sysview.StatementStatsEntry {
	t.Helper()
	streams, err := ts.coord.OpenStreams()
	if err != nil {
		t.Fatal(err)
	}
	var out []sysview.StatementStatsEntry
	if err := sysview.MergeStatementStatsStreams(streams, func(e sysview.StatementStatsEntry) error {
		out = append(out, e)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func makeSample(period ids.StatsPeriodStart, tag string, fpByte byte, stmt string, durUs uint64, trace string, code uint32, reason opt.Val[string]) queryprocessor.StatementSample {
	var fp ids.StatementFingerprint
	fp[0] = fpByte
	var tg opt.Val[ids.Tag]
	if tag != "" {
		parsed, err := ids.ParseTag(tag)
		if err != nil {
			panic(err)
		}
		tg = opt.Some(parsed)
	}
	return queryprocessor.StatementSample{
		PeriodStart: period,
		Tag:         tg,
		Fingerprint: fp,
		Statement:   stmt,
		GRPCCode:    code,
		Reason:      reason,
		DurationUs:  durUs,
		TraceID:     ids.TraceID(trace),
	}
}

func makeSampleN(period ids.StatsPeriodStart, i int, stmt string, durUs uint64, code uint32, reason opt.Val[string]) queryprocessor.StatementSample {
	var fp ids.StatementFingerprint
	fp[0] = byte(i >> 24)
	fp[1] = byte(i >> 16)
	fp[2] = byte(i >> 8)
	fp[3] = byte(i)
	tg, err := ids.ParseTag(fmt.Sprintf("t%d", i))
	if err != nil {
		panic(err)
	}
	return queryprocessor.StatementSample{
		PeriodStart: period,
		Tag:         opt.Some(tg),
		Fingerprint: fp,
		Statement:   stmt,
		GRPCCode:    code,
		Reason:      reason,
		DurationUs:  durUs,
	}
}

func encodeRowKV(t *testing.T, period ids.StatsPeriodStart, i int, stmt string, execs uint64) (k, v []byte) {
	t.Helper()
	var fp ids.StatementFingerprint
	fp[28] = byte(i >> 24)
	fp[29] = byte(i >> 16)
	fp[30] = byte(i >> 8)
	fp[31] = byte(i)
	k, err := keyspace.EncodeStatementStatsKey(keyspace.StatementStatsKey{
		PeriodStart: period,
		Row:         keyspace.StatementStatsShape{Fingerprint: fp},
		GRPCCode:    0,
	})
	if err != nil {
		t.Fatal(err)
	}
	v, err = keyspace.EncodeStatementStatsValue(keyspace.StatementStatsValue{
		Statement:      opt.Some(stmt),
		ExecutionCount: execs,
	})
	if err != nil {
		t.Fatal(err)
	}
	return k, v
}

type fakeLeader struct {
	commit func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error)
}

func (f fakeLeader) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	return f.commit(ctx, req)
}
func (f fakeLeader) Release(logentry.Ticket) {}

func TestIdleShardZeroReadsZeroCommits(t *testing.T) {
	ts := newTestShard(t, testBase)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })

	// One read-only term-start load runs when the shard starts; subsequent idle
	// ticks over 10 minutes must perform zero KV reads and zero commits.
	ts.ex.RunUntilQuiet()
	readsAfterLoad := ts.kvReads.Load()
	if got := ts.commits.Load(); got != 0 {
		t.Fatalf("initial term load performed %d commits, want 0", got)
	}
	backgroundtest.RunFor(t, ts.ex, ts.clk, 10*time.Minute)
	if got := ts.kvReads.Load() - readsAfterLoad; got != 0 {
		t.Errorf("idle shard performed %d KV reads after term load, want 0", got)
	}
	if got := ts.commits.Load(); got != 0 {
		t.Errorf("idle shard performed %d commits, want 0", got)
	}
}

func TestPreApplyEntryHandoffNoDoubleCountNoGap(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	rec := ts.coord.Recorder(ts.id)
	rec.RecordStatement(makeSample(p0, "app.op", 1, "SELECT ?", 100, "tr1", 0, opt.None[string]()))
	rec.RecordStatement(makeSample(p0, "app.op", 1, "SELECT ?", 200, "tr2", 0, opt.None[string]()))

	var sawPre, sawPost bool
	var preExecs, postExecs uint64
	var postOnce sync.Once
	postDone := make(chan struct{})
	ts.mu.Lock()
	ts.onPreApply = func(lsn logentry.LSN, _ []logentry.Mutation) {
		sawPre = true
		rows := ts.readAll(t)
		if len(rows) == 1 {
			preExecs = rows[0].Value.ExecutionCount
		}
		rec.RecordStatement(makeSample(p0, "app.op", 1, "SELECT ?", 50, "tr3", 0, opt.None[string]()))
	}
	ts.onPostApply = func(lsn logentry.LSN) {
		sawPost = true
		rows := ts.readAll(t)
		if len(rows) == 1 {
			postExecs = rows[0].Value.ExecutionCount
		}
		postOnce.Do(func() { close(postDone) })
	}
	ts.mu.Unlock()

	catBefore := ts.machine.CatalogVersion()
	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	if ts.commits.Load() == 0 {
		t.Fatal("expected flush commit")
	}
	<-postDone
	ts.waitPostApply()

	if !sawPre || preExecs != 2 {
		t.Errorf("before sm.Apply: saw=%v execs=%d, want true and 2 (no gap, no double-count)", sawPre, preExecs)
	}
	if !sawPost || postExecs != 3 {
		t.Errorf("after sm.Apply: saw=%v execs=%d, want true and 3 (no double-count of retired flush)", sawPost, postExecs)
	}
	if got := ts.machine.CatalogVersion(); got != catBefore {
		t.Errorf("CatalogVersion changed from %d to %d after stats flush", catBefore, got)
	}
}

func TestMidFlushReaderVisibilityNoGap(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	rec := ts.coord.Recorder(ts.id)
	const total = 600
	for i := range total {
		rec.RecordStatement(makeSampleN(p0, i, "SELECT ?", uint64(i+1), 0, opt.None[string]()))
	}

	// Complete the initial read-only load first by starting with a clean view,
	// then probe inside the first row view.Get of flushOneChunk (chunkBuilding).
	var probed atomic.Bool
	var midCount int
	var minVisKey = keyspace.StatementStatsMinVisiblePeriodKey()
	ts.mu.Lock()
	ts.onGet = func(key []byte) {
		if len(key) > 0 && !slices.Equal(key, minVisKey) && probed.CompareAndSwap(false, true) {
			midCount = len(ts.readAll(t))
		}
	}
	ts.mu.Unlock()

	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	if !probed.Load() {
		t.Fatal("onGet probe inside flushOneChunk never fired")
	}
	if midCount != total {
		t.Fatalf("mid-flush reader saw %d rows, want %d (chunkBuilding visibility gap)", midCount, total)
	}
	if got := len(ts.readAll(t)); got != total {
		t.Fatalf("post-flush reader saw %d rows, want %d", got, total)
	}
}

func TestReaderSeesInFlightDuringCommit(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	rec := ts.coord.Recorder(ts.id)
	rec.RecordStatement(makeSample(p0, "app.inflight", 3, "SELECT 3", 30, "ti", 0, opt.None[string]()))

	var sawInFlight bool
	var inFlightExecs uint64
	ts.mu.Lock()
	ts.beforeCommit = func(*commitrequest.Request) {
		rows := ts.readAll(t)
		sawInFlight = true
		if len(rows) == 1 {
			inFlightExecs = rows[0].Value.ExecutionCount
		}
	}
	ts.mu.Unlock()

	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	if !sawInFlight || inFlightExecs != 1 {
		t.Fatalf("during commit (inFlight): saw=%v execs=%d, want true and 1", sawInFlight, inFlightExecs)
	}
}

func TestReaderPinProtectsRetiredFlush(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	rec := ts.coord.Recorder(ts.id)
	rec.RecordStatement(makeSample(p0, "app.pinned", 5, "SELECT 5", 50, "tp", 0, opt.None[string]()))

	var (
		pinnedRows     []sysview.StatementStatsEntry
		retiredDuring  int
		retiredAfter   int
		ranPinScenario atomic.Bool
	)
	sh := ts.coord.shards[ts.id]
	ts.mu.Lock()
	ts.commitWrap = func(base shardcommit.Leader) shardcommit.Leader {
		return fakeLeader{commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if !ranPinScenario.CompareAndSwap(false, true) {
				return base.Commit(ctx, req)
			}
			// Take snap0 at L0 BEFORE the flush entry commits and applies.
			snap0, err := ts.machine.Views().View()
			if err != nil {
				return commitrequest.Answer{}, err
			}
			var ans commitrequest.Answer
			var cerr error
			ts.mu.Lock()
			ts.onOpenView = func() (View, bool, error) {
				ts.mu.Lock()
				ts.onOpenView = nil
				ts.mu.Unlock()
				// The reader already registered its floor pin at L0. Commit
				// and apply L1 (moving inFlight -> retired{L1}), then apply L2
				// so PreApplyEntry runs pruneRetiredLocked(L1) while the
				// reader's floor pin at L0 is still held.
				ans, cerr = base.Commit(ctx, req)
				if cerr != nil {
					return nil, true, cerr
				}
				<-ts.machine.Views().Wait(ans.LSN)
				k2, v2 := encodeRowKV(t, p0, 99, "SELECT other", 1)
				ts.appendRawMutations(t, ts.adj.LeaderTime(), []logentry.Mutation{logentry.TablePut{Key: k2, Value: v2}})
				sh.mu.Lock()
				retiredDuring = len(sh.retired)
				sh.mu.Unlock()
				return countingView{v: snap0, ts: ts}, true, nil
			}
			ts.mu.Unlock()

			pinnedRows = ts.readAll(t)
			sh.mu.Lock()
			retiredAfter = len(sh.retired)
			sh.mu.Unlock()
			return ans, cerr
		}}
	}
	ts.mu.Unlock()

	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	if !ranPinScenario.Load() {
		t.Fatal("reader pin scenario never ran")
	}
	if retiredDuring != 1 {
		t.Errorf("retired count while reader pin held = %d, want 1", retiredDuring)
	}
	if len(pinnedRows) != 1 || pinnedRows[0].Value.ExecutionCount != 1 {
		t.Errorf("pinned reader at L0 saw %+v, want 1 row with ExecutionCount=1", pinnedRows)
	}
	if retiredAfter != 0 {
		t.Errorf("retired count after reader released pin = %d, want 0", retiredAfter)
	}
}

func TestFlushAbortedMergesBackWithTiePreservingTraceID(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	rec := ts.coord.Recorder(ts.id)
	rec.RecordStatement(makeSample(p0, "app.retry", 7, "SELECT ?", 500, "earlier-trace", 0, opt.None[string]()))

	var abortedOnce atomic.Bool
	ts.mu.Lock()
	ts.beforeCommit = func(req *commitrequest.Request) {
		if abortedOnce.CompareAndSwap(false, true) {
			rec.RecordStatement(makeSample(p0, "app.retry", 7, "SELECT ?", 500, "later-trace", 0, opt.None[string]()))
			minVisKey := keyspace.StatementStatsMinVisiblePeriodKey()
			enc, err := keyspace.EncodeStatsPeriodValue(p0)
			if err != nil {
				t.Error(err)
				return
			}
			ans, err := ts.adj.Commit(t.Context(), commitrequest.Request{
				Snapshot:           req.Snapshot,
				Writes:             []commitrequest.Range{commitrequest.Point(minVisKey)},
				Mutations:          []logentry.Mutation{logentry.TablePut{Key: minVisKey, Value: enc}},
				BaseCatalogVersion: req.BaseCatalogVersion,
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			})
			if err != nil || ans.Kind != commitrequest.Committed {
				t.Errorf("competing commit failed: ans=%+v err=%v", ans, err)
				return
			}
			<-ts.machine.Views().Wait(ans.LSN)
		}
	}
	ts.mu.Unlock()

	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	rows := ts.readAll(t)
	if len(rows) != 1 {
		t.Fatalf("got %d rows, want 1", len(rows))
	}
	if rows[0].Value.ExecutionCount != 2 {
		t.Errorf("ExecutionCount = %d, want 2 (conflict merge-back lost a run)", rows[0].Value.ExecutionCount)
	}
	if rows[0].Value.MaxTimeTraceID != "earlier-trace" {
		t.Errorf("MaxTimeTraceID = %q, want earlier-trace", rows[0].Value.MaxTimeTraceID)
	}
}

func TestMultiChunkFlushRespects512KeysAnd2MiB(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	rec := ts.coord.Recorder(ts.id)
	bigStmt := strings.Repeat("a", keyspace.StatementStatsMaxStatementBytes)
	const total = 1200
	for i := range total {
		rec.RecordStatement(makeSampleN(p0, i, bigStmt, uint64(i+1), 0, opt.None[string]()))
	}

	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	ts.mu.Lock()
	reqs := append([]commitrequest.Request(nil), ts.committed...)
	ts.mu.Unlock()
	if len(reqs) < 3 {
		t.Fatalf("expected at least 3 chunked flush commits for %d x 4 KiB rows, got %d", total, len(reqs))
	}
	for i, req := range reqs {
		if len(req.Mutations) > FlushMaxKeys {
			t.Errorf("commit %d has %d mutations, over FlushMaxKeys %d", i, len(req.Mutations), FlushMaxKeys)
		}
		if i < len(reqs)-1 && len(req.Mutations) >= FlushMaxKeys {
			t.Errorf("commit %d has %d mutations, want < FlushMaxKeys %d (2 MiB byte cap must split before key cap)", i, len(req.Mutations), FlushMaxKeys)
		}
		var sz int
		for _, m := range req.Mutations {
			if put, ok := m.(logentry.TablePut); ok {
				sz += len(put.Key) + len(put.Value)
			}
		}
		if sz > FlushMaxBytes {
			t.Errorf("commit %d encoded %d bytes, over FlushMaxBytes %d", i, sz, FlushMaxBytes)
		}
	}
	if got := ts.countPersistedInPeriod(t, p0); got != total {
		t.Fatalf("persisted rows = %d, want %d", got, total)
	}
	if rows := ts.readAll(t); len(rows) != total {
		t.Fatalf("persisted+visible rows = %d, want %d", len(rows), total)
	}
}

func TestDiskFullDiscardsFinishedPeriodsKeepsOngoing(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	p1 := p0 + ids.StatsPeriodStart(ids.StatsPeriodMicros)
	rec := ts.coord.Recorder(ts.id)

	ts.setDiskFull(true)
	rec.RecordStatement(makeSample(p0, "df.old", 1, "SELECT 1", 10, "t1", 0, opt.None[string]()))

	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	if got := ts.commits.Load(); got != 0 {
		t.Fatalf("committed %d times during DISK_FULL, want 0", got)
	}
	if rows := ts.readAll(t); len(rows) != 1 || rows[0].Key.PeriodStart != p0 {
		t.Fatalf("ongoing period during DISK_FULL = %+v, want single p0 row", rows)
	}

	// One flush tick past the end of p0: in the free mode the clock also
	// follows real time, so a tick due at the boundary can fall after it.
	backgroundtest.RunFor(t, ts.ex, ts.clk, 10*time.Minute+FlushInterval)
	if got := ts.commits.Load(); got != 0 {
		t.Fatalf("committed %d times during DISK_FULL after rollover, want 0", got)
	}
	if rows := ts.readAll(t); len(rows) != 0 {
		t.Fatalf("finished period p0 was NOT discarded during DISK_FULL: %+v", rows)
	}

	rec.RecordStatement(makeSample(p1, "df.cur", 2, "SELECT 2", 20, "t2", 0, opt.None[string]()))
	ts.setDiskFull(false)
	backgroundtest.RunFor(t, ts.ex, ts.clk, time.Minute)

	rows := ts.readAll(t)
	if len(rows) != 1 || rows[0].Key.PeriodStart != p1 {
		t.Fatalf("after DISK_FULL recovery got %+v, want only p1", rows)
	}
}

func TestDiskFullCrossingPeriodBoundaryBeforeTick(t *testing.T) {
	// Subcase (a): DISK_FULL enters at 10:09:40 and recovers at 10:10:05 before
	// the next 1-minute tick; finished period 10:00 must be discarded.
	t.Run("recovers_after_boundary_discards", func(t *testing.T) {
		base := time.Date(2100, 1, 1, 10, 9, 0, 0, time.UTC)
		ts := newTestShard(t, base)
		p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(base))
		rec := ts.coord.Recorder(ts.id)

		// Start shard and finish initial empty load; nextFlush is now 10:10:00.
		ts.coord.StartShard(ts.id)
		t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
		ts.ex.RunUntilQuiet()

		// Record p0 while healthy at 10:09:00, then enter DISK_FULL at 10:09:40.
		rec.RecordStatement(makeSample(p0, "df.cross", 1, "SELECT 1", 10, "t1", 0, opt.None[string]()))
		if _, err := ts.clk.Advance(40 * time.Second); err != nil {
			t.Fatal(err)
		}
		ts.setDiskFull(true)
		// Advance to 10:10:05 (across 10:10:00) and recover before any tick runs.
		if _, err := ts.clk.Advance(25 * time.Second); err != nil {
			t.Fatal(err)
		}
		ts.setDiskFull(false)
		ts.ex.RunUntilQuiet()

		if rows := ts.readAll(t); len(rows) != 0 {
			t.Fatalf("period p0 that ended during DISK_FULL was not discarded: %+v", rows)
		}
		if got := ts.countPersistedInPeriod(t, p0); got != 0 {
			t.Fatalf("persisted p0 rows = %d, want 0", got)
		}
	})

	// Subcase (b): DISK_FULL enters at 10:09:40 and recovers at 10:09:50 (same
	// period); ongoing period 10:00 must be kept.
	t.Run("recovers_same_period_keeps", func(t *testing.T) {
		base := time.Date(2100, 1, 1, 10, 9, 0, 0, time.UTC)
		ts := newTestShard(t, base)
		p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(base))
		rec := ts.coord.Recorder(ts.id)

		ts.coord.StartShard(ts.id)
		t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
		ts.ex.RunUntilQuiet()

		rec.RecordStatement(makeSample(p0, "df.same", 2, "SELECT 2", 20, "t2", 0, opt.None[string]()))
		if _, err := ts.clk.Advance(40 * time.Second); err != nil {
			t.Fatal(err)
		}
		ts.setDiskFull(true)
		if _, err := ts.clk.Advance(10 * time.Second); err != nil {
			t.Fatal(err)
		}
		ts.setDiskFull(false)
		backgroundtest.RunFor(t, ts.ex, ts.clk, 20*time.Second)

		if rows := ts.readAll(t); len(rows) != 1 || rows[0].Key.PeriodStart != p0 {
			t.Fatalf("same-period DISK_FULL recovery lost p0: %+v", rows)
		}
	})

	// Subcase (c): flipping the disk state without a transition callback does
	// not mutate statstore's owned DISK_FULL state,
	// so healthy samples in p0 persist.
	t.Run("unlocked_diskfull_flip_without_callbacks_keeps_healthy", func(t *testing.T) {
		base := time.Date(2100, 1, 1, 10, 9, 0, 0, time.UTC)
		ts := newTestShard(t, base)
		p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(base))
		rec := ts.coord.Recorder(ts.id)

		ts.coord.StartShard(ts.id)
		t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
		ts.ex.RunUntilQuiet()

		if _, err := ts.clk.Advance(40 * time.Second); err != nil {
			t.Fatal(err)
		}
		ts.storeDisk(true)
		rec.RecordStatement(makeSample(p0, "df.nocb", 3, "SELECT 3", 30, "t3", 0, opt.None[string]()))
		if _, err := ts.clk.Advance(25 * time.Second); err != nil {
			t.Fatal(err)
		}
		ts.storeDisk(false)
		backgroundtest.RunFor(t, ts.ex, ts.clk, time.Minute)

		if got := ts.countPersistedInPeriod(t, p0); got != 1 {
			t.Fatalf("persisted p0 rows = %d, want 1", got)
		}
		if rows := ts.readAll(t); len(rows) != 1 || rows[0].Key.PeriodStart != p0 {
			t.Fatalf("visible p0 rows = %+v, want single p0 row", rows)
		}
	})
}

func TestRecordStatementDuringRecoveryKeepsHealthySamples(t *testing.T) {
	base := time.Date(2100, 1, 1, 10, 9, 0, 0, time.UTC)
	ts := newTestShard(t, base)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(base))

	var (
		simulateRace  atomic.Bool
		diskFullPolls atomic.Int64
		coord         *Coordinator
	)
	coord = New(Config{
		Clock:         ts.clk,
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(ts.clk.WallNow().Time()) },
		Executor:      ts.ex,
		DiskState: func() diskmon.TransitionGen {
			if simulateRace.CompareAndSwap(true, false) {
				diskFullPolls.Add(1)
				// Simulate the recovery finishing after RecordStatement
				// observed DISK_FULL and before it acquired s.mu.
				stale := ts.diskState()
				ts.storeDisk(false)
				coord.OnDiskTransition(ts.diskState())
				return stale
			}
			return ts.diskState()
		},
		StopOnFailure: func(err error) { t.Errorf("statstore fatal: %v", err) },
		Shards: []ShardConfig{{
			ID:                ts.id,
			EnableTenantStats: ts.enableTenantStats,
			IsGlobal:          ts.isGlobal,
			OpenView: func() (View, error) {
				v, err := ts.machine.Views().View()
				if err != nil {
					return nil, err
				}
				return countingView{v: v, ts: ts}, nil
			},
			AppliedLSN:   ts.machine.Views().Applied,
			WaitApplied:  ts.machine.Views().Wait,
			Leading:      func() (shardcommit.Leader, error) { return ts.adj, nil },
			LeaderTime:   ts.adj.LeaderTime,
			Stopped:      ts.adj.Stopped,
			BeforeCommit: nil,
		}},
	})
	ts.coord = coord
	coord.OnBecameLeader(ts.id)
	coord.StartShard(ts.id)
	t.Cleanup(func() { _ = coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	if _, err := ts.clk.Advance(40 * time.Second); err != nil {
		t.Fatal(err)
	}
	ts.setDiskFull(true)
	rec := coord.Recorder(ts.id)
	rec.RecordStatement(makeSample(p0, "df.race1", 1, "SELECT 1", 10, "r1", 0, opt.None[string]()))

	simulateRace.Store(true)
	rec.RecordStatement(makeSample(p0, "df.race2", 2, "SELECT 2", 20, "r2", 0, opt.None[string]()))
	if simulateRace.CompareAndSwap(true, false) {
		ts.setDiskFull(false)
	}

	if got := diskFullPolls.Load(); got != 0 {
		t.Fatalf("RecordStatement polled cfg.DiskState %d times, want 0", got)
	}
	backgroundtest.RunFor(t, ts.ex, ts.clk, 20*time.Second)
	if got := ts.countPersistedInPeriod(t, p0); got != 2 {
		t.Fatalf("persisted healthy p0 rows after recovery race = %d, want 2", got)
	}
}

func TestDiskFullFlushFailureDiscardsFinishedPeriod(t *testing.T) {
	base := time.Date(2100, 1, 1, 10, 9, 50, 0, time.UTC)
	ts := newTestShard(t, base)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(base))
	rec := ts.coord.Recorder(ts.id)
	rec.RecordStatement(makeSample(p0, "df.fail", 4, "SELECT 4", 40, "tf", 0, opt.None[string]()))

	var flipped atomic.Bool
	ts.mu.Lock()
	ts.commitWrap = func(baseLeader shardcommit.Leader) shardcommit.Leader {
		return fakeLeader{commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if flipped.CompareAndSwap(false, true) {
				if _, err := ts.clk.Advance(15 * time.Second); err != nil {
					return commitrequest.Answer{}, err
				}
				ts.storeDisk(true)
				return commitrequest.Answer{}, dberr.New(reasons.DiskFull, "disk full during flush")
			}
			return baseLeader.Commit(ctx, req)
		}}
	}
	ts.mu.Unlock()

	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	if !flipped.Load() {
		t.Fatal("DISK_FULL flush failure hook never ran")
	}
	if rows := ts.readAll(t); len(rows) != 0 {
		t.Fatalf("finished period p0 survived DISK_FULL flush failure: %+v", rows)
	}
	ts.storeDisk(false)
	backgroundtest.RunFor(t, ts.ex, ts.clk, time.Minute)
	if got := ts.countPersistedInPeriod(t, p0); got != 0 {
		t.Fatalf("finished period p0 persisted after recovery: %d rows", got)
	}
}

func TestAtomicMinVisiblePeriodHidesBeforeChunkedDelete(t *testing.T) {
	ts := newTestShard(t, testBase)
	pNow := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	pOld := pNow - ids.StatsPeriodStart(RetentionPeriod.Microseconds()+ids.StatsPeriodMicros)

	const oldCount = EvictMaxKeys + 4
	rec := ts.coord.Recorder(ts.id)
	for i := range oldCount {
		rec.RecordStatement(makeSampleN(pOld, i, "SELECT ?", 1, 0, opt.None[string]()))
	}
	rec.RecordStatement(makeSample(pNow, "cur.op", 9, "SELECT 9", 99, "tcur", 0, opt.None[string]()))

	var (
		sawMinVisOnly   bool
		midEvictVisible int
		minVisCommitted atomic.Bool
		minVisOnce      sync.Once
		deleteChunks    atomic.Int64
	)
	minVisDone := make(chan struct{})
	minVisKey := keyspace.StatementStatsMinVisiblePeriodKey()
	ts.mu.Lock()
	ts.onPostApply = func(lsn logentry.LSN) {
		v, err := ts.machine.Views().View()
		if err != nil {
			return
		}
		_, hasCut, _ := v.Get(minVisKey)
		_ = v.Close()
		if hasCut && !sawMinVisOnly {
			sawMinVisOnly = true
			midEvictVisible = len(ts.readAll(t))
			minVisOnce.Do(func() { close(minVisDone) })
		}
	}
	ts.beforeCommit = func(req *commitrequest.Request) {
		if len(req.Mutations) == 0 {
			return
		}
		switch m := req.Mutations[0].(type) {
		case logentry.TablePut:
			if slices.Equal(m.Key, minVisKey) {
				minVisCommitted.Store(true)
			}
		case logentry.TableDelete:
			deleteChunks.Add(1)
			if !minVisCommitted.Load() {
				t.Errorf("delete commit ran before minVisiblePeriod was committed and applied")
			} else {
				<-minVisDone
			}
			if len(req.Mutations) > EvictMaxKeys {
				t.Errorf("delete chunk has %d keys, over EvictMaxKeys %d", len(req.Mutations), EvictMaxKeys)
			}
		}
	}
	ts.mu.Unlock()

	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	ts.waitPostApply()
	if !minVisCommitted.Load() {
		t.Fatal("minVisiblePeriod commit was never observed")
	}
	<-minVisDone

	if !sawMinVisOnly {
		t.Fatal("minVisiblePeriod commit was never observed")
	}
	if midEvictVisible != 1 {
		t.Errorf("mid-eviction reader saw %d rows, want 1 (only pNow, all pOld atomically hidden)", midEvictVisible)
	}
	if got := deleteChunks.Load(); got != 2 {
		t.Errorf("deleteChunks = %d, want 2 for %d expired keys", got, oldCount)
	}
	rows := ts.readAll(t)
	if len(rows) != 1 || rows[0].Key.PeriodStart != pNow {
		t.Fatalf("after eviction got %+v, want only pNow", rows)
	}
}

func TestContinuousTrafficDoesNotStarveEviction(t *testing.T) {
	ts := newTestShard(t, testBase)
	pNow := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	pOld := pNow - ids.StatsPeriodStart(RetentionPeriod.Microseconds()+ids.StatsPeriodMicros)

	// Persist EvictMaxKeys+4 old rows directly so eviction needs E1 + 2x E2 commits.
	const oldCount = EvictMaxKeys + 4
	for start := 0; start < oldCount; start += 2000 {
		end := min(start+2000, oldCount)
		muts := make([]logentry.Mutation, 0, end-start)
		for i := start; i < end; i++ {
			k, v := encodeRowKV(t, pOld, i, "SELECT ?", 1)
			muts = append(muts, logentry.TablePut{Key: k, Value: v})
		}
		ts.appendRawMutations(t, testBase, muts)
	}

	var applied atomic.Int64
	var flushCommits atomic.Int64
	var deleteCommits atomic.Int64
	rec := ts.coord.Recorder(ts.id)
	ts.mu.Lock()
	ts.onPostApply = func(logentry.LSN) {
		n := applied.Add(1)
		if n <= 200 {
			rec.RecordStatement(makeSampleN(pNow, int(n), "SELECT ?", uint64(n), 0, opt.None[string]()))
		}
	}
	ts.beforeCommit = func(req *commitrequest.Request) {
		if len(req.Mutations) == 0 {
			return
		}
		switch req.Mutations[0].(type) {
		case logentry.TableDelete:
			deleteCommits.Add(1)
		case logentry.TablePut:
			if _, err := keyspace.DecodeStatementStatsKey(req.Mutations[0].(logentry.TablePut).Key); err == nil {
				flushCommits.Add(1)
			}
		}
	}
	ts.mu.Unlock()

	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	ts.waitPostApply()

	if deleteCommits.Load() != 2 {
		t.Fatalf("deleteCommits = %d, want 2 (eviction starved)", deleteCommits.Load())
	}
	if flushCommits.Load() > 1 {
		t.Fatalf("flushCommits = %d, want <= 1 (spun tiny flushes during eviction)", flushCommits.Load())
	}
	if got := ts.countPersistedInPeriod(t, pOld); got != 0 {
		t.Fatalf("expired pOld still has %d persisted rows", got)
	}
}

func TestPairsRetainAtMostTwoPeriodsAcross30Periods(t *testing.T) {
	ts := newTestShard(t, testBase)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	rec := ts.coord.Recorder(ts.id)
	for i := range 30 {
		p := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
		rec.RecordStatement(makeSampleN(p, i, "SELECT ?", uint64(i+1), 0, opt.None[string]()))
		backgroundtest.RunFor(t, ts.ex, ts.clk, 10*time.Minute)
	}

	sh := ts.coord.shards[ts.id]
	sh.mu.Lock()
	term, ok := sh.term.Get()
	pairCount := len(term.pairs)
	sh.mu.Unlock()
	if !ok {
		t.Fatal("expected active leader term")
	}
	if pairCount > 2 {
		t.Fatalf("retained %d periods in term.pairs across 30 periods, want <= 2", pairCount)
	}
}

func TestIdleShardExpiryAfter20Days(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	k, v := encodeRowKV(t, p0, 1, "SELECT 1", 1)
	ts.appendRawMutations(t, testBase, []logentry.Mutation{logentry.TablePut{Key: k, Value: v}})

	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	if got := len(ts.readAll(t)); got != 1 {
		t.Fatalf("before 20d expiry saw %d rows, want 1", got)
	}

	// Jump 20 days forward with ZERO new statements.
	if _, err := ts.clk.Advance(20 * 24 * time.Hour); err != nil {
		t.Fatal(err)
	}
	backgroundtest.RunFor(t, ts.ex, ts.clk, 2*FlushInterval)

	if got := len(ts.readAll(t)); got != 0 {
		t.Fatalf("after 20d idle expiry saw %d rows, want 0", got)
	}
	if got := ts.countPersistedInPeriod(t, p0); got != 0 {
		t.Fatalf("after 20d idle expiry persisted p0 rows = %d, want 0", got)
	}
}

func TestRestartReportsPersistedBytesWithZeroTraffic(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	k, v := encodeRowKV(t, p0, 1, "SELECT 1", 1)
	ts.appendRawMutations(t, testBase, []logentry.Mutation{logentry.TablePut{Key: k, Value: v}})

	ex2 := backgroundtest.New(t, ts.clk)
	coord2 := ts.newCoordinator(ex2)
	coord2.OnBecameLeader(ts.id)
	coord2.StartShard(ts.id)
	t.Cleanup(func() { _ = coord2.CloseShard(ts.id) })
	commitsBefore := ts.commits.Load()
	ex2.RunUntilQuiet()

	ms := coord2.Metrics()
	if len(ms) != 1 {
		t.Fatalf("got %d metric entries, want 1", len(ms))
	}
	wantBytes := uint64(len(k) + len(v))
	if ms[0].Bytes != wantBytes {
		t.Fatalf("osmia_statement_stats_bytes = %d after restart with zero traffic, want %d", ms[0].Bytes, wantBytes)
	}
	if got := ts.commits.Load() - commitsBefore; got != 0 {
		t.Fatalf("restart term load performed %d commits, want 0", got)
	}
}

func TestRestartResumesNeedDeleteWithZeroTraffic(t *testing.T) {
	ts := newTestShard(t, testBase)
	pNow := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	pOld := pNow - ids.StatsPeriodStart(ids.StatsPeriodMicros)

	k, v := encodeRowKV(t, pOld, 1, "SELECT old", 1)
	encMinVis, err := keyspace.EncodeStatsPeriodValue(pNow)
	if err != nil {
		t.Fatal(err)
	}
	ts.appendRawMutations(t, testBase, []logentry.Mutation{
		logentry.TablePut{Key: k, Value: v},
		logentry.TablePut{Key: keyspace.StatementStatsMinVisiblePeriodKey(), Value: encMinVis},
	})
	if got := ts.countPersistedInPeriod(t, pOld); got != 1 {
		t.Fatalf("seeded pOld count = %d, want 1", got)
	}

	// Recreate Coordinator with ZERO new statements; startup load must detect
	// keys below minVisiblePeriod and delete them immediately.
	ex2 := backgroundtest.New(t, ts.clk)
	coord2 := ts.newCoordinator(ex2)
	ts.coord = coord2
	coord2.OnBecameLeader(ts.id)
	coord2.StartShard(ts.id)
	t.Cleanup(func() { _ = coord2.CloseShard(ts.id) })
	ex2.RunUntilQuiet()

	if got := ts.countPersistedInPeriod(t, pOld); got != 0 {
		t.Fatalf("after restart with zero traffic, pOld still has %d undeleted keys", got)
	}
}

func TestStaleTermLoadDiscarded(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	k0, v0 := encodeRowKV(t, p0, 0, "SELECT 0", 1)
	ts.appendRawMutations(t, testBase, []logentry.Mutation{logentry.TablePut{Key: k0, Value: v0}})

	ex2 := backgroundtest.New(t, ts.clk)
	coord2 := ts.newCoordinator(ex2)
	ts.coord = coord2

	var flipped atomic.Bool
	ts.mu.Lock()
	ts.onScan = func(_, _ []byte) {
		if flipped.CompareAndSwap(false, true) {
			coord2.OnSteppedDown(ts.id)
			var muts []logentry.Mutation
			for i := 1; i <= 3; i++ {
				ki, vi := encodeRowKV(t, p0, i, "SELECT ?", 1)
				muts = append(muts, logentry.TablePut{Key: ki, Value: vi})
			}
			ts.appendRawMutations(t, testBase, muts)
			coord2.OnBecameLeader(ts.id)
		}
	}
	ts.mu.Unlock()

	coord2.OnBecameLeader(ts.id)
	coord2.StartShard(ts.id)
	t.Cleanup(func() { _ = coord2.CloseShard(ts.id) })
	ex2.RunUntilQuiet()

	if !flipped.Load() {
		t.Fatal("stale Scan hook never fired")
	}
	sh := coord2.shards[ts.id]
	sh.mu.Lock()
	term, ok := sh.term.Get()
	var persistedCount int
	if ok && term.pairs[p0] != nil {
		persistedCount = len(term.pairs[p0].persisted)
	}
	sh.mu.Unlock()
	if !ok || !term.loaded {
		t.Fatalf("new term not loaded: ok=%v loaded=%v", ok, term.loaded)
	}
	if persistedCount != 4 {
		t.Fatalf("new term persisted pair count = %d, want 4 (stale load corrupted new term)", persistedCount)
	}
	if ms := coord2.Metrics(); len(ms) != 1 || ms[0].PeriodPairs != 4 {
		t.Fatalf("metrics after stale load = %+v, want 1 entry with PeriodPairs=4", ms)
	}
}

func TestReaderFiltersMinVisibleOnInMemoryDeltas(t *testing.T) {
	ts := newTestShard(t, testBase)
	pNow := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	pOld := pNow - ids.StatsPeriodStart(ids.StatsPeriodMicros)

	encMinVis, err := keyspace.EncodeStatsPeriodValue(pNow)
	if err != nil {
		t.Fatal(err)
	}
	ts.appendRawMutations(t, testBase, []logentry.Mutation{
		logentry.TablePut{Key: keyspace.StatementStatsMinVisiblePeriodKey(), Value: encMinVis},
	})

	// Inject pOld directly into pending while term.minVisible is still None to
	// simulate a concurrent sample before the worker refreshes minVisible.
	sh := ts.coord.shards[ts.id]
	sh.mu.Lock()
	sh.withTerm(func(term *leaderTerm) {
		term.addPendingLocked(keyspace.StatementStatsKey{PeriodStart: pOld, Row: keyspace.StatementStatsOther{}}, keyspace.StatementStatsValue{ExecutionCount: 1})
	})
	sh.mu.Unlock()

	if rows := ts.readAll(t); len(rows) != 0 {
		t.Fatalf("reader exposed in-memory delta below persisted minVisible: %+v", rows)
	}
}

func TestFlushSkipsPeriodsBelowMinVisible(t *testing.T) {
	ts := newTestShard(t, testBase)
	pNow := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	pOld := pNow - ids.StatsPeriodStart(ids.StatsPeriodMicros)

	encMinVis, err := keyspace.EncodeStatsPeriodValue(pNow)
	if err != nil {
		t.Fatal(err)
	}
	ts.appendRawMutations(t, testBase, []logentry.Mutation{
		logentry.TablePut{Key: keyspace.StatementStatsMinVisiblePeriodKey(), Value: encMinVis},
	})

	// Start shard so initial load completes, then clear term.minVisible and
	// inject pOld into pending to exercise planFlushChunk's KV minVisible guard.
	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	sh := ts.coord.shards[ts.id]
	sh.mu.Lock()
	sh.withTerm(func(term *leaderTerm) {
		term.minVisible = opt.None[ids.StatsPeriodStart]()
		term.addPendingLocked(keyspace.StatementStatsKey{PeriodStart: pOld, Row: keyspace.StatementStatsOther{}}, keyspace.StatementStatsValue{ExecutionCount: 1})
	})
	sh.mu.Unlock()

	backgroundtest.RunFor(t, ts.ex, ts.clk, FlushInterval)
	if got := ts.countPersistedInPeriod(t, pOld); got != 0 {
		t.Fatalf("flush persisted %d keys below minVisible, want 0", got)
	}
}

func TestStepDownClearsUnsavedDeltasAndHidesGauges(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	ts.coord.Recorder(ts.id).RecordStatement(makeSample(p0, "app.unsaved", 8, "SELECT 8", 80, "tu", 0, opt.None[string]()))

	if ms := ts.coord.Metrics(); len(ms) != 1 || ms[0].PeriodPairs != 1 {
		t.Fatalf("leader Metrics() = %+v, want 1 entry with PeriodPairs=1", ms)
	}
	ts.coord.OnSteppedDown(ts.id)
	if ms := ts.coord.Metrics(); len(ms) != 0 {
		t.Fatalf("non-leader Metrics() = %+v, want empty", ms)
	}
	if rows := ts.readAll(t); len(rows) != 0 {
		t.Fatalf("after step-down readAll() = %+v, want empty", rows)
	}
	ts.coord.OnBecameLeader(ts.id)
	if rows := ts.readAll(t); len(rows) != 0 {
		t.Fatalf("after re-election readAll() = %+v, want empty (stale unsaved delta survived step-down)", rows)
	}
}

func TestUnexpectedCommitErrorPropagatesToStopOnFailure(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	ts.coord.Recorder(ts.id).RecordStatement(makeSample(p0, "app.boom", 11, "SELECT 11", 11, "tb", 0, opt.None[string]()))

	wantErr := dberr.Internal(errors.New("deliberate commit bug"))
	var gotFatal atomic.Pointer[error]
	ts.mu.Lock()
	ts.onFatal = func(err error) {
		e := err
		gotFatal.Store(&e)
	}
	ts.commitWrap = func(shardcommit.Leader) shardcommit.Leader {
		return fakeLeader{commit: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{}, wantErr
		}}
	}
	ts.mu.Unlock()

	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	fp := gotFatal.Load()
	if fp == nil || !errors.Is(*fp, wantErr) {
		t.Fatalf("StopOnFailure got %v, want %v", fp, wantErr)
	}
}

func TestUnknownCommitOutcomeDoesNotDoubleCount(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	ts.coord.Recorder(ts.id).RecordStatement(makeSample(p0, "app.unk", 12, "SELECT 12", 12, "tk", 0, opt.None[string]()))

	var (
		returnedUnknown atomic.Bool
		submittedLSN    atomic.Uint64
	)
	ts.mu.Lock()
	ts.commitWrap = func(base shardcommit.Leader) shardcommit.Leader {
		return fakeLeader{commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if returnedUnknown.CompareAndSwap(false, true) {
				// Append the entry directly to the log so it applies after the
				// flush call receives COMMIT_RESULT_UNKNOWN.
				data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(testBase), Mutations: req.Mutations})
				if err != nil {
					return commitrequest.Answer{}, err
				}
				res, err := ts.log.Append(ctx, data)
				if err != nil {
					return commitrequest.Answer{}, err
				}
				var ticket logentry.Ticket
				switch v := res.(type) {
				case logentry.Accepted:
					ticket = v.Ticket
				case logentry.Full:
					return commitrequest.Answer{}, errors.New("Append returned Full; expected Accepted")
				default:
					return commitrequest.Answer{}, fmt.Errorf("Append returned unexpected result %T", res)
				}
				submittedLSN.Store(uint64(ticket.LSN()))
				return commitrequest.Answer{
					Kind: commitrequest.Unknown,
					Err:  dberr.New(reasons.CommitResultUnknown, "simulated unknown commit outcome"),
				}, nil
			}
			return base.Commit(ctx, req)
		}}
	}
	ts.mu.Unlock()

	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	if !returnedUnknown.Load() {
		t.Fatal("unknown commit wrapper never ran")
	}
	<-ts.machine.Views().Wait(logentry.LSN(submittedLSN.Load()))
	backgroundtest.RunFor(t, ts.ex, ts.clk, 2*FlushInterval)

	rows := ts.readAll(t)
	if len(rows) != 1 || rows[0].Value.ExecutionCount != 1 {
		t.Fatalf("after unknown outcome applied, rows = %+v, want 1 row with ExecutionCount=1 (double-counted)", rows)
	}
}

func TestOverflow5000PairsAndRestartCap(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	rec := ts.coord.Recorder(ts.id)

	for i := range MaxPairsPerPeriod {
		rec.RecordStatement(makeSampleN(p0, i, "SELECT ?", 10, 0, opt.None[string]()))
	}
	rec.RecordStatement(makeSampleN(p0, 0, "SELECT ?", 15, uint32(connect.CodeInvalidArgument), opt.Some("CHECK_VIOLATION")))

	beforeScene := testport.SceneCount(testport.StatementStatsOverflowOther)
	rec.RecordStatement(makeSampleN(p0, MaxPairsPerPeriod, "SELECT overflow1", 20, 0, opt.None[string]()))
	rec.RecordStatement(makeSampleN(p0, MaxPairsPerPeriod+1, "SELECT overflow2", 30, 0, opt.None[string]()))
	rec.RecordStatement(makeSampleN(p0, MaxPairsPerPeriod+2, "SELECT overflow3", 40, uint32(connect.CodeInvalidArgument), opt.Some("CHECK_VIOLATION")))
	if testport.Enabled && testport.SceneCount(testport.StatementStatsOverflowOther) <= beforeScene {
		t.Errorf("expected StatementStatsOverflowOther scene to fire")
	}

	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	ts.ex.RunUntilQuiet()
	if err := ts.coord.CloseShard(ts.id); err != nil {
		t.Fatal(err)
	}

	ex2 := backgroundtest.New(t, ts.clk)
	ts.coord = ts.newCoordinator(ex2)
	ts.coord.OnBecameLeader(ts.id)
	ts.coord.Recorder(ts.id).RecordStatement(makeSampleN(p0, MaxPairsPerPeriod+99, "SELECT after-restart", 50, 0, opt.None[string]()))
	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ex2.RunUntilQuiet()

	rows := ts.readAll(t)
	var otherOK, otherErr int
	var otherOKExecs uint64
	for _, r := range rows {
		if r.Key.IsOther() {
			if r.Value.Statement.IsSome() || r.Value.StatementTruncated {
				t.Errorf("other row must have NULL statement and statement_truncated=false, got %+v", r.Value)
			}
			if r.Key.GRPCCode == 0 {
				otherOK++
				otherOKExecs = r.Value.ExecutionCount
			} else {
				otherErr++
			}
		}
	}
	if otherOK != 1 || otherOKExecs != 3 || otherErr != 1 {
		t.Errorf("otherOK=%d (execs=%d) otherErr=%d, want 1 (execs=3) and 1", otherOK, otherOKExecs, otherErr)
	}
	if gotPairs := ts.coord.Metrics()[0].PeriodPairs; gotPairs != MaxPairsPerPeriod {
		t.Errorf("PeriodPairs metric = %d, want %d", gotPairs, MaxPairsPerPeriod)
	}
}

func TestCapacityEvictionTarget128MiB(t *testing.T) {
	p0 := ids.StatsPeriodStart(0)
	p1 := p0 + ids.StatsPeriodStart(ids.StatsPeriodMicros)
	p2 := p1 + ids.StatsPeriodStart(ids.StatsPeriodMicros)
	term := leaderTerm{
		periodBytes: map[ids.StatsPeriodStart]int64{
			p0: 70 << 20,
			p1: 70 << 20,
			p2: 1 << 20,
		},
		persistedBytes: 141 << 20,
	}
	target, ok := term.computeEvictionTargetLocked(p2, p2).Get()
	if !ok || target != p1 {
		t.Fatalf("computeEvictionTargetLocked = (%d, %v), want (%d, true)", target, ok, p1)
	}
}

func TestStreamingCursorBatchBoundAcross50000Rows(t *testing.T) {
	ts := newTestShard(t, testBase)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))

	const totalRows = 51000
	for start := 0; start < totalRows; start += 2000 {
		end := min(start+2000, totalRows)
		muts := make([]logentry.Mutation, 0, end-start)
		for i := start; i < end; i++ {
			k, v := encodeRowKV(t, p0, i, "SELECT ?", 1)
			muts = append(muts, logentry.TablePut{Key: k, Value: v})
		}
		ts.appendRawMutations(t, testBase, muts)
	}

	var maxBatch atomic.Int64
	var scanCalls atomic.Int64
	var totalScannedRows atomic.Int64
	ts.mu.Lock()
	ts.onCursorScan = func(rows int) {
		scanCalls.Add(1)
		totalScannedRows.Add(int64(rows))
		for {
			cur := maxBatch.Load()
			if int64(rows) <= cur || maxBatch.CompareAndSwap(cur, int64(rows)) {
				break
			}
		}
	}
	ts.mu.Unlock()

	streams, err := ts.coord.OpenStreams()
	if err != nil {
		t.Fatal(err)
	}
	if got := scanCalls.Load(); got != 0 {
		t.Fatalf("OpenStreams performed %d Scan calls eagerly, want 0", got)
	}
	if got := totalScannedRows.Load(); got != 0 {
		t.Fatalf("OpenStreams scanned %d rows eagerly, want 0", got)
	}
	ss, ok := streams[0].(*shardStream)
	if !ok {
		t.Fatalf("stream type = %T, want *shardStream", streams[0])
	}
	count := 0
	if err := sysview.MergeStatementStatsStreams(streams, func(sysview.StatementStatsEntry) error {
		count++
		if count == 1 || count == 200 || count == 1000 {
			wantMaxCalls := int64((count + cursorBatchKeys - 1) / cursorBatchKeys)
			if got := scanCalls.Load(); got > wantMaxCalls {
				t.Errorf("after %d rows, Scan calls = %d, want <= %d", count, got, wantMaxCalls)
			}
			if got := totalScannedRows.Load(); got > wantMaxCalls*cursorBatchKeys {
				t.Errorf("after %d rows, scanned rows = %d, want <= %d", count, got, wantMaxCalls*cursorBatchKeys)
			}
			if len(ss.buf) > cursorBatchKeys {
				t.Errorf("after %d rows, buffered rows = %d, want <= %d", count, len(ss.buf), cursorBatchKeys)
			}
			if len(ss.deltas) != 0 {
				t.Errorf("after %d rows, delta slice = %d, want 0", count, len(ss.deltas))
			}
			var liveBytes int64
			for _, e := range ss.buf {
				liveBytes += approxKeyBytes(e.Key) + approxValBytes(e.Value)
			}
			if liveBytes >= 1<<20 {
				t.Errorf("after %d rows, live buffered bytes = %d, want < 1 MiB", count, liveBytes)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != totalRows {
		t.Fatalf("streamed %d rows, want %d", count, totalRows)
	}
	wantCalls := int64((totalRows + cursorBatchKeys - 1) / cursorBatchKeys)
	if got := maxBatch.Load(); got != cursorBatchKeys {
		t.Errorf("peak rows held per cursor refill = %d, want %d", got, cursorBatchKeys)
	}
	if got := scanCalls.Load(); got != wantCalls {
		t.Errorf("cursor Scan calls = %d, want %d", got, wantCalls)
	}
}

func TestCommitOpsChecksTermBeforeLeading(t *testing.T) {
	ts := newTestShard(t, testBase)
	sh := ts.coord.shards[ts.id]
	var leadingCalled atomic.Bool
	sh.cfg.Leading = func() (shardcommit.Leader, error) {
		leadingCalled.Store(true)
		return ts.adj, nil
	}
	aborted, err := sh.commitOps(t.Context(), termID(999), 0, 0, nil, nil, nil)
	if leadingCalled.Load() {
		t.Fatal("commitOps called Leading for an ended term")
	}
	if aborted {
		t.Fatal("commitOps reported aborted=true for stale term")
	}
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.LeaderUnavailable {
		t.Fatalf("commitOps stale term err = %v, want LEADER_UNAVAILABLE", err)
	}
}

func TestFlushAbsorbsLeaderUnavailableAndDiskFull(t *testing.T) {
	for _, reason := range []reasons.Error{reasons.LeaderUnavailable, reasons.DiskFull} {
		t.Run(reason.Reason(), func(t *testing.T) {
			ts := newTestShard(t, testBase)
			p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
			ts.coord.Recorder(ts.id).RecordStatement(makeSample(p0, "app.absorb", 1, "SELECT 1", 10, "ta", 0, opt.None[string]()))

			var calls atomic.Int64
			var fatalCalled atomic.Bool
			ts.mu.Lock()
			ts.onFatal = func(err error) {
				fatalCalled.Store(true)
				t.Errorf("unexpected StopOnFailure for %s: %v", reason.Reason(), err)
			}
			ts.commitWrap = func(base shardcommit.Leader) shardcommit.Leader {
				return fakeLeader{commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					if calls.Add(1) == 1 {
						return commitrequest.Answer{}, dberr.New(reason, "simulated "+reason.Reason())
					}
					return base.Commit(ctx, req)
				}}
			}
			ts.mu.Unlock()

			ts.passFlushInterval(t)
			ts.coord.StartShard(ts.id)
			t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
			ts.ex.RunUntilQuiet()

			if fatalCalled.Load() {
				t.Fatalf("%s propagated to StopOnFailure", reason.Reason())
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("commit attempts = %d, want 1", got)
			}
			if rows := ts.readAll(t); len(rows) != 1 || rows[0].Value.ExecutionCount != 1 {
				t.Fatalf("rows after absorbed %s = %+v, want 1 row with ExecutionCount=1", reason.Reason(), rows)
			}
			backgroundtest.RunFor(t, ts.ex, ts.clk, FlushInterval)
			if got := calls.Load(); got != 2 {
				t.Fatalf("retry commit attempts = %d, want 2", got)
			}
			if got := ts.countPersistedInPeriod(t, p0); got != 1 {
				t.Fatalf("persisted rows after retry = %d, want 1", got)
			}
		})
	}
}

func TestRestoreBuildingToSwapped(t *testing.T) {
	pCur := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	pOld := pCur - ids.StatsPeriodStart(ids.StatsPeriodMicros)
	itOld := deltaItem{key: keyspace.StatementStatsKey{PeriodStart: pOld, Row: keyspace.StatementStatsOther{}}}
	itCur := deltaItem{key: keyspace.StatementStatsKey{PeriodStart: pCur, Row: keyspace.StatementStatsOther{}}}
	itTail := deltaItem{key: keyspace.StatementStatsKey{PeriodStart: pCur, Row: keyspace.StatementStatsShape{}}}

	cases := []struct {
		name     string
		diskFull bool
		useTID   func(termID) termID
		useFID   func(flushID) flushID
		wantLen  int
		wantIdle bool
		wantHead opt.Val[ids.StatsPeriodStart]
	}{
		{name: "healthy_prepends", wantLen: 3, wantIdle: true, wantHead: opt.Some(pOld)},
		{name: "diskfull_drops_old_keeps_current", diskFull: true, wantLen: 2, wantIdle: true, wantHead: opt.Some(pCur)},
		{name: "stale_fid_noop", useFID: func(f flushID) flushID { return f + 1 }, wantLen: 1, wantIdle: false, wantHead: opt.Some(pCur)},
		{name: "stale_tid_noop", useTID: func(t termID) termID { return t + 1 }, wantLen: 1, wantIdle: false, wantHead: opt.Some(pCur)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := newTestShard(t, testBase)
			sh := ts.coord.shards[ts.id]
			if tc.diskFull {
				ts.setDiskFull(true)
			}
			var tid termID
			fid := flushID(7)
			sh.mu.Lock()
			sh.withTerm(func(term *leaderTerm) {
				tid = term.id
				term.swapped = []deltaItem{itTail}
				term.chunk = chunkBuilding{id: fid, items: []deltaItem{itOld, itCur}}
			})
			sh.mu.Unlock()
			callTID := tid
			if tc.useTID != nil {
				callTID = tc.useTID(tid)
			}
			callFID := fid
			if tc.useFID != nil {
				callFID = tc.useFID(fid)
			}
			sh.restoreBuildingToSwapped(callTID, callFID, []deltaItem{itOld, itCur})

			sh.mu.Lock()
			term, _ := sh.term.Get()
			_, isIdle := term.chunk.(chunkIdle)
			swapped := slices.Clone(term.swapped)
			sh.mu.Unlock()
			if isIdle != tc.wantIdle {
				t.Errorf("chunk idle = %v, want %v", isIdle, tc.wantIdle)
			}
			if len(swapped) != tc.wantLen {
				t.Fatalf("len(swapped) = %d, want %d", len(swapped), tc.wantLen)
			}
			if wantP, ok := tc.wantHead.Get(); ok && swapped[0].key.PeriodStart != wantP {
				t.Errorf("swapped[0].PeriodStart = %d, want %d", swapped[0].key.PeriodStart, wantP)
			}
		})
	}
}

func TestTransitionBuildingToInFlightDiskFull(t *testing.T) {
	pCur := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	pOld := pCur - ids.StatsPeriodStart(ids.StatsPeriodMicros)
	itOld := deltaItem{key: keyspace.StatementStatsKey{PeriodStart: pOld, Row: keyspace.StatementStatsOther{}}, val: keyspace.StatementStatsValue{ExecutionCount: 1}}
	itCur := deltaItem{key: keyspace.StatementStatsKey{PeriodStart: pCur, Row: keyspace.StatementStatsOther{}}, val: keyspace.StatementStatsValue{ExecutionCount: 2}}

	cases := []struct {
		name        string
		setup       func(ts *testShard)
		wantOutcome buildTransition
		wantRows    int
		wantPeriod  ids.StatsPeriodStart
	}{
		{
			name:        "active_keeps_open_current_period",
			setup:       func(ts *testShard) { ts.setDiskFull(true) },
			wantOutcome: buildTransitionDiskFullActive,
			wantRows:    1,
			wantPeriod:  pCur,
		},
		{
			name: "recovered_across_boundary_aborts_stale_cut",
			setup: func(ts *testShard) {
				sh := ts.coord.shards[ts.id]
				sh.mu.Lock()
				sh.withTerm(func(term *leaderTerm) { term.diskFullCut = pCur })
				sh.mu.Unlock()
			},
			wantOutcome: buildTransitionDiskFullCleared,
			wantRows:    1,
			wantPeriod:  pCur,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := newTestShard(t, testBase)
			sh := ts.coord.shards[ts.id]
			var tid termID
			fid := flushID(3)
			batch := []deltaItem{itOld, itCur}
			sh.mu.Lock()
			sh.withTerm(func(term *leaderTerm) {
				tid = term.id
				term.chunk = chunkBuilding{id: fid, items: batch}
			})
			sh.mu.Unlock()
			tc.setup(ts)

			got := sh.transitionBuildingToInFlight(tid, fid, batch, flushPlan{})
			if got != tc.wantOutcome {
				t.Fatalf("outcome = %v, want %v", got, tc.wantOutcome)
			}
			rows := ts.readAll(t)
			if len(rows) != tc.wantRows || rows[0].Key.PeriodStart != tc.wantPeriod {
				t.Fatalf("visible rows = %+v, want %d row in period %d", rows, tc.wantRows, tc.wantPeriod)
			}
		})
	}
}

func TestEvictionFatalErrorPropagatesToStopOnFailure(t *testing.T) {
	ts := newTestShard(t, testBase)
	pNow := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	pOld := pNow - ids.StatsPeriodStart(RetentionPeriod.Microseconds()+ids.StatsPeriodMicros)
	k, v := encodeRowKV(t, pOld, 1, "SELECT old", 1)
	ts.appendRawMutations(t, testBase, []logentry.Mutation{logentry.TablePut{Key: k, Value: v}})

	wantErr := dberr.Internal(errors.New("deliberate eviction bug"))
	var gotFatal atomic.Pointer[error]
	ts.mu.Lock()
	ts.onFatal = func(err error) {
		e := err
		gotFatal.Store(&e)
	}
	ts.commitWrap = func(shardcommit.Leader) shardcommit.Leader {
		return fakeLeader{commit: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{}, wantErr
		}}
	}
	ts.mu.Unlock()

	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	fp := gotFatal.Load()
	if fp == nil || !errors.Is(*fp, wantErr) {
		t.Fatalf("StopOnFailure got %v, want %v", fp, wantErr)
	}
}

func TestOnBecameLeaderWakesSleepingShard(t *testing.T) {
	ts := newTestShard(t, testBase)
	ts.coord.OnSteppedDown(ts.id)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	k, v := encodeRowKV(t, p0, 1, "SELECT 1", 1)
	ts.appendRawMutations(t, testBase, []logentry.Mutation{logentry.TablePut{Key: k, Value: v}})

	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	if ms := ts.coord.Metrics(); len(ms) != 0 {
		t.Fatalf("non-leader Metrics() = %+v, want empty", ms)
	}

	ts.coord.OnBecameLeader(ts.id)
	ts.ex.RunUntilQuiet()
	ms := ts.coord.Metrics()
	wantBytes := uint64(len(k) + len(v))
	if len(ms) != 1 || ms[0].Bytes != wantBytes {
		t.Fatalf("Metrics() after OnBecameLeader wake = %+v, want 1 entry with Bytes=%d", ms, wantBytes)
	}
}

func TestOutOfOrderDiskTransitionsLeaveShardHealthy(t *testing.T) {
	base := time.Date(2100, 1, 1, 10, 9, 0, 0, time.UTC)
	ts := newTestShard(t, base)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(base))
	rec := ts.coord.Recorder(ts.id)

	var avail atomic.Uint64
	m := diskmon.New(diskmon.Config{
		FS: &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnStatfs: func(vfs.FS, string) (vfs.DiskSpace, error) {
				return vfs.DiskSpace{Avail: avail.Load(), Total: 1 << 50}, nil
			},
		},
		Dir:           "data",
		InMemory:      false,
		Clock:         ts.clk,
		Logger:        nil,
		StopOnFailure: func(err error) { t.Errorf("diskmon fatal: %v", err) },
		KVStores:      nil,
		RefStepMax:    nil,
		DataShards:    nil,
	})
	// The first callback recovers the disk before the shard hears that it
	// became full, so the shard receives the recovery first.
	m.OnTransition(func(g diskmon.TransitionGen) {
		if !g.Full() {
			return
		}
		avail.Store(1 << 40)
		if err := m.Refresh(); err != nil {
			t.Error(err)
		}
	})
	m.OnTransition(ts.coord.OnDiskTransition)

	avail.Store(0)
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	if m.IsDiskFull() {
		t.Fatal("monitor stayed in DISK_FULL")
	}
	sh := ts.coord.shards[ts.id]
	sh.mu.Lock()
	gen := sh.disk
	sh.mu.Unlock()
	if gen != m.State() || gen.Full() {
		t.Fatalf("shard disk state = %d (full=%v), want %d", gen, gen.Full(), m.State())
	}

	rec.RecordStatement(makeSample(p0, "df.order", 1, "SELECT 1", 10, "o1", 0, opt.None[string]()))
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	backgroundtest.RunFor(t, ts.ex, ts.clk, 2*time.Minute)
	if got := ts.countPersistedInPeriod(t, p0); got != 1 {
		t.Fatalf("persisted p0 rows = %d, want 1", got)
	}
}

func TestNewTermSeedsDiskFullWithoutCallback(t *testing.T) {
	ts := newTestShard(t, testBase)
	pCur := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	pOld := pCur - ids.StatsPeriodStart(ids.StatsPeriodMicros)
	ts.storeDisk(true)
	ts.coord.OnBecameLeader(ts.id)

	ts.coord.Recorder(ts.id).RecordStatement(makeSample(pOld, "df.seed", 1, "SELECT 1", 10, "s1", 0, opt.None[string]()))
	if rows := ts.readAll(t); len(rows) != 0 {
		t.Fatalf("finished period is visible under DISK_FULL: %+v", rows)
	}
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	backgroundtest.RunFor(t, ts.ex, ts.clk, 2*time.Minute)
	if got := ts.countPersistedInPeriod(t, pOld); got != 0 {
		t.Fatalf("persisted rows of a finished period = %d, want 0", got)
	}
}

func TestRecordStatementDiscardsAtPeriodBoundaryWhileDiskFull(t *testing.T) {
	base := time.Date(2100, 1, 1, 10, 9, 50, 0, time.UTC)
	ts := newTestShard(t, base)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(base))
	p1 := p0 + ids.StatsPeriodStart(ids.StatsPeriodMicros)
	rec := ts.coord.Recorder(ts.id)
	ts.setDiskFull(true)
	rec.RecordStatement(makeSample(p0, "df.p0", 1, "SELECT 1", 10, "b0", 0, opt.None[string]()))

	if _, err := ts.clk.Advance(20 * time.Second); err != nil {
		t.Fatal(err)
	}
	rec.RecordStatement(makeSample(p1, "df.p1", 2, "SELECT 2", 20, "b1", 0, opt.None[string]()))
	if rows := ts.readAll(t); len(rows) != 1 || rows[0].Key.PeriodStart != p1 {
		t.Fatalf("visible rows = %+v, want only period %d", rows, p1)
	}
}

func TestReadSkipsBuildingItemsBeforeDiskFullCut(t *testing.T) {
	ts := newTestShard(t, testBase)
	pCur := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	pOld := pCur - ids.StatsPeriodStart(ids.StatsPeriodMicros)
	sh := ts.coord.shards[ts.id]
	sh.mu.Lock()
	sh.withTerm(func(term *leaderTerm) {
		term.chunk = chunkBuilding{id: 1, items: []deltaItem{
			{key: keyspace.StatementStatsKey{PeriodStart: pOld, Row: keyspace.StatementStatsOther{}}, val: keyspace.StatementStatsValue{ExecutionCount: 1}},
			{key: keyspace.StatementStatsKey{PeriodStart: pCur, Row: keyspace.StatementStatsOther{}}, val: keyspace.StatementStatsValue{ExecutionCount: 2}},
		}}
	})
	sh.mu.Unlock()
	ts.setDiskFull(true)

	if rows := ts.readAll(t); len(rows) != 1 || rows[0].Key.PeriodStart != pCur {
		t.Fatalf("visible rows = %+v, want only period %d", rows, pCur)
	}
}

func TestNewTermDoesNotFlushBeforeFlushInterval(t *testing.T) {
	ts := newTestShard(t, testBase)
	pCur := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	ts.coord.Recorder(ts.id).RecordStatement(makeSample(pCur, "df.first", 1, "SELECT 1", 10, "f1", 0, opt.None[string]()))
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	if got := ts.commits.Load(); got != 0 {
		t.Fatalf("committed %d times when the term began, want 0", got)
	}
	backgroundtest.RunFor(t, ts.ex, ts.clk, 2*FlushInterval)
	if got := ts.countPersistedInPeriod(t, pCur); got != 1 {
		t.Fatalf("persisted rows after the flush interval = %d, want 1", got)
	}
}

type wallJumpClock struct {
	*clock.Virtual
	offset atomic.Int64
}

func (c *wallJumpClock) WallNow() clock.Wall {
	return c.Virtual.WallNow().Add(time.Duration(c.offset.Load()))
}

func TestPeriodicFlushAndPurgeGuardIgnoreBackwardWallJump(t *testing.T) {
	for _, tenantMode := range []bool{false, true} {
		name := "statement"
		if tenantMode {
			name = "tenant"
		}
		t.Run(name, func(t *testing.T) {
			ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, tenantMode, false)
			wclk := &wallJumpClock{Virtual: ts.clk}
			ts.coord.clk = wclk
			ts.coord.shards[ts.id].clk = wclk
			if tenantMode {
				ts.coord.shards[ts.id].tenant.clk = wclk
			}
			ts.coord.OnBecameLeader(ts.id)
			ts.coord.StartShard(ts.id)
			t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })

			pCur := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
			rec := ts.coord.Recorder(ts.id)
			recordOne := func(fp uint64) {
				if tenantMode {
					rec.RecordTenantQuery(queryprocessor.TenantQuerySample{
						Origin:          queryprocessor.SnapshotOrigin{LSN: 0},
						Tenant:          keyspace.ForTenant(1, fmt.Sprintf("tn-%d", fp)),
						PeriodStart:     pCur,
						ExecutionTimeUs: 10,
					})
					return
				}
				rec.RecordStatement(makeSample(pCur, "bw.test", byte(fp), "SELECT 1", 10, fmt.Sprintf("f%d", fp), 0, opt.None[string]()))
			}
			recordOne(1)
			ts.ex.RunUntilQuiet()
			// Step wall clock back 1h; both flushes must still run on M.
			wclk.offset.Store(-int64(time.Hour))
			if _, err := ts.clk.Advance(FlushInterval); err != nil {
				t.Fatal(err)
			}
			ts.ex.RunUntilQuiet()
			if got := ts.commits.Load(); got != 1 {
				t.Fatalf("commits after 1 FlushInterval with -1h wall jump = %d, want 1", got)
			}
			recordOne(2)
			ts.ex.RunUntilQuiet()
			if _, err := ts.clk.Advance(FlushInterval); err != nil {
				t.Fatal(err)
			}
			ts.ex.RunUntilQuiet()
			if got := ts.commits.Load(); got != 2 {
				t.Fatalf("commits after 2 FlushIntervals with -1h wall jump = %d, want 2", got)
			}
		})
	}

	t.Run("purge_guard_ttl_uses_mono", func(t *testing.T) {
		ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, true, false)
		wclk := &wallJumpClock{Virtual: ts.clk}
		ts.coord.clk = wclk
		ts.coord.shards[ts.id].clk = wclk
		ts.coord.shards[ts.id].tenant.clk = wclk
		ts.coord.OnBecameLeader(ts.id)
		ts.coord.StartShard(ts.id)
		t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })

		tn := keyspace.ForTenant(1, "purged")
		// Shift W ahead before committing PURGE and back afterward so both
		// single-site W misuse in preApplyEntry and dual W misuse across
		// preApplyEntry and flush fail to expire the guard on M.
		wclk.offset.Store(int64(time.Hour))
		testPurgeSpanCommit(t, ts, ts.adj, tn)
		st := ts.coord.shards[ts.id].tenant
		st.mu.Lock()
		tm, ok := st.term.Get()
		_, present := tm.purgedAt[tn]
		st.mu.Unlock()
		if !ok || !present {
			t.Fatalf("expected purge guard for %v after PreApplyEntry (hasTerm=%v, present=%v)", tn, ok, present)
		}

		// Step wall clock back 1h; advancing M past purgeGuardTTL and running
		// the flush task must clear the purge guard.
		wclk.offset.Store(0)
		if _, err := ts.clk.Advance(purgeGuardTTL + time.Second); err != nil {
			t.Fatal(err)
		}
		ts.ex.RunUntilQuiet()
		st.mu.Lock()
		tm, ok = st.term.Get()
		_, present = tm.purgedAt[tn]
		st.mu.Unlock()
		if !ok || present {
			t.Fatalf("purge guard stayed after purgeGuardTTL on M following -1h wall jump (hasTerm=%v, present=%v)", ok, present)
		}
	})
}

func TestStatstoreDeadlineDoesNotDrift(t *testing.T) {
	ts := newTestShard(t, time.Date(2100, 1, 1, 10, 9, 0, 0, time.UTC))
	var fired atomic.Bool
	ts.mu.Lock()
	ts.onOpenView = func() (View, bool, error) {
		if fired.CompareAndSwap(false, true) {
			if _, err := ts.clk.Advance(FlushInterval); err != nil {
				t.Error(err)
			}
		}
		return nil, false, nil
	}
	ts.mu.Unlock()
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	if !fired.Load() {
		t.Fatal("onOpenView hook did not fire")
	}
	sh := ts.coord.shards[ts.id]
	sh.mu.Lock()
	term, ok := sh.term.Get()
	due := term.nextFlush
	sh.mu.Unlock()
	if !ok {
		t.Fatal("shard term missing")
	}
	if elapsed := ts.ex.Elapsed(); elapsed >= due {
		_, next := ts.ex.Quiet()
		t.Fatalf("elapsed=%s >= nextFlush=%s after RunUntilQuiet; next wake in %s", elapsed, due, next.Sub(ts.clk.WallNow().Time()))
	}
}
