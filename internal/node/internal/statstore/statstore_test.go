package statstore

import (
	"context"
	"errors"
	"fmt"
	"runtime"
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
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/mem"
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
)

type testShard struct {
	t        *testing.T
	id       ids.ShardID
	clk      *clock.Virtual
	ex       *background.Executor
	pool     *kv.Pool
	machine  *statemachine.Machine
	log      *mem.Log
	adj      *adjudicator.Adjudicator
	coord    *Coordinator
	diskFull atomic.Bool
	kvReads  atomic.Int64
	commits  atomic.Int64

	mu           sync.Mutex
	onPreApply   func(lsn logentry.LSN, muts []logentry.Mutation)
	onPostApply  func(lsn logentry.LSN)
	beforeCommit func(*commitrequest.Request)
	committed    []commitrequest.Request
}

type countingView struct {
	v       *statemachine.View
	kvReads *atomic.Int64
}

func (c countingView) LSN() logentry.LSN            { return c.v.LSN() }
func (c countingView) CatalogVersion() logentry.LSN { return c.v.CatalogVersion() }
func (c countingView) Close() error                 { return c.v.Close() }
func (c countingView) Cursor() (cursor.RangeCursor, error) {
	c.kvReads.Add(1)
	return c.v.Cursor()
}
func (c countingView) Get(key []byte) ([]byte, bool, error) {
	c.kvReads.Add(1)
	return c.v.Get(key)
}
func (c countingView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	c.kvReads.Add(1)
	return c.v.Scan(lower, upper, fn)
}

type testApplier struct {
	ts *testShard
}

func (a testApplier) AppliedLSN() logentry.LSN { return a.ts.machine.AppliedLSN() }
func (a testApplier) Apply(lsn logentry.LSN, data []byte) error {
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
	return nil
}
func (a testApplier) TakeSnapshot() (journal.Snapshot, error) {
	return nil, errors.New("unsupported")
}
func (a testApplier) InstallSnapshot(journal.Snapshot) error {
	return errors.New("unsupported")
}

func newTestShard(t *testing.T, base time.Time) *testShard {
	t.Helper()
	clk := clock.NewVirtual(clock.Real{})
	if delta := base.Sub(clk.Now()); delta > 0 {
		if _, err := clk.Advance(delta); err != nil {
			t.Fatal(err)
		}
	}
	ex := backgroundtest.New(t, clk)
	pool := kv.NewPool(kv.PoolOptions{})
	t.Cleanup(func() { _ = pool.Close() })
	m, err := statemachine.Open(vfs.NewMem(), "global", statemachine.Options{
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
		t:       t,
		id:      ids.ShardID("global"),
		clk:     clk,
		ex:      ex,
		pool:    pool,
		machine: m,
		log:     l,
	}
	stage := ex.Stage("test apply", func(ctx context.Context) error {
		return l.Run(ctx, testApplier{ts: ts})
	}, func() <-chan struct{} {
		return m.Views().Wait(l.CommittedLSN())
	})
	t.Cleanup(func() { _ = stage.Stop() })

	ts.adj = adjudicator.Start(adjudicator.Config{
		Journal:     l,
		Closed:      journal.ErrClosed,
		NotLeader:   journal.ErrNotLeader,
		EntryLost:   journal.ErrEntryLost,
		Clock:       clk,
		LeaderTime:  base,
		WaitApplied: m.Views().Wait,
		IsDiskFull:  ts.diskFull.Load,
	})
	t.Cleanup(func() { ts.adj.StopWaiting() })

	ts.coord = ts.newCoordinator(ex)
	ts.coord.OnBecameLeader(ts.id)
	return ts
}

func (ts *testShard) newCoordinator(ex *background.Executor) *Coordinator {
	return New(Config{
		Clock:         ts.clk,
		Executor:      ex,
		DiskFull:      ts.diskFull.Load,
		StopOnFailure: func(err error) { ts.t.Errorf("statstore fatal: %v", err) },
		Shards: []ShardConfig{{
			ID: ts.id,
			OpenView: func() (View, error) {
				v, err := ts.machine.Views().View()
				if err != nil {
					return nil, err
				}
				return countingView{v: v, kvReads: &ts.kvReads}, nil
			},
			AppliedLSN:  ts.machine.Views().Applied,
			WaitApplied: ts.machine.Views().Wait,
			Leading:     func() (shardcommit.Leader, error) { return ts.adj, nil },
			LeaderTime:  ts.adj.LeaderTime,
			Stopped:     ts.adj.Stopped,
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

func TestIdleShardZeroReadsZeroCommits(t *testing.T) {
	base := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	ts := newTestShard(t, base)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })

	backgroundtest.RunFor(t, ts.ex, ts.clk, 10*time.Minute)
	if got := ts.kvReads.Load(); got != 0 {
		t.Errorf("idle shard performed %d KV reads, want 0", got)
	}
	if got := ts.commits.Load(); got != 0 {
		t.Errorf("idle shard performed %d commits, want 0", got)
	}
}

func TestPreApplyEntryHandoffNoDoubleCountNoGap(t *testing.T) {
	base := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	ts := newTestShard(t, base)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	rec := ts.coord.Recorder(ts.id)
	rec.RecordStatement(makeSample(p0, "app.op", 1, "SELECT ?", 100, "tr1", 0, opt.None[string]()))
	rec.RecordStatement(makeSample(p0, "app.op", 1, "SELECT ?", 200, "tr2", 0, opt.None[string]()))

	// Verify exact counts right after PreApplyEntry (before sm.Apply) AND right after sm.Apply.
	var sawPre, sawPost bool
	var preExecs, postExecs uint64
	ts.mu.Lock()
	ts.onPreApply = func(lsn logentry.LSN, _ []logentry.Mutation) {
		sawPre = true
		// At this instant, PreApplyEntry moved inFlight -> retired{appliedLSN: lsn},
		// while sm.View() still returns lsn-1.
		rows := ts.readAll(t)
		if len(rows) == 1 {
			preExecs = rows[0].Value.ExecutionCount
		}
		// Add a new sample concurrently before sm.Apply finishes.
		rec.RecordStatement(makeSample(p0, "app.op", 1, "SELECT ?", 50, "tr3", 0, opt.None[string]()))
	}
	ts.onPostApply = func(lsn logentry.LSN) {
		sawPost = true
		// Now sm.View() returns lsn (persisted=2) and pending=1 -> total MUST be 3!
		rows := ts.readAll(t)
		if len(rows) == 1 {
			postExecs = rows[0].Value.ExecutionCount
		}
	}
	ts.mu.Unlock()

	catBefore := ts.machine.CatalogVersion()
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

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

func TestFlushAbortedMergesBackWithTiePreservingTraceID(t *testing.T) {
	base := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	ts := newTestShard(t, base)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	rec := ts.coord.Recorder(ts.id)
	rec.RecordStatement(makeSample(p0, "app.retry", 7, "SELECT ?", 500, "earlier-trace", 0, opt.None[string]()))

	// Force the first flush commit to abort by appending a conflicting write on minVisKey.
	var abortedOnce atomic.Bool
	ts.mu.Lock()
	ts.beforeCommit = func(req *commitrequest.Request) {
		if abortedOnce.CompareAndSwap(false, true) {
			// Record a tie-duration run while the flush is in flight.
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
	base := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	ts := newTestShard(t, base)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	rec := ts.coord.Recorder(ts.id)
	bigStmt := strings.Repeat("a", 3500)
	const total = 1200
	for i := range total {
		rec.RecordStatement(makeSampleN(p0, i, bigStmt, uint64(i+1), 0, opt.None[string]()))
	}

	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	ts.mu.Lock()
	reqs := append([]commitrequest.Request(nil), ts.committed...)
	ts.mu.Unlock()
	if len(reqs) < 3 {
		t.Fatalf("expected at least 3 chunked flush commits for %d x 3.5 KiB rows, got %d", total, len(reqs))
	}
	for i, req := range reqs {
		if len(req.Mutations) > FlushMaxKeys {
			t.Errorf("commit %d has %d mutations, over FlushMaxKeys %d", i, len(req.Mutations), FlushMaxKeys)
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
	if rows := ts.readAll(t); len(rows) != total {
		t.Fatalf("persisted+visible rows = %d, want %d", len(rows), total)
	}
}

func TestDiskFullDiscardsFinishedPeriodsKeepsOngoing(t *testing.T) {
	base := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	ts := newTestShard(t, base)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	p1 := p0 + ids.StatsPeriodStart(ids.StatsPeriodMicros)
	rec := ts.coord.Recorder(ts.id)

	ts.diskFull.Store(true)
	rec.RecordStatement(makeSample(p0, "df.old", 1, "SELECT 1", 10, "t1", 0, opt.None[string]()))

	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	// Ongoing p0 MUST remain visible in memory and MUST NOT commit while DISK_FULL.
	if got := ts.commits.Load(); got != 0 {
		t.Fatalf("committed %d times during DISK_FULL, want 0", got)
	}
	if rows := ts.readAll(t); len(rows) != 1 || rows[0].Key.PeriodStart != p0 {
		t.Fatalf("ongoing period during DISK_FULL = %+v, want single p0 row", rows)
	}

	// Advance into p1 while DISK_FULL is still active: p0 has ended and MUST be discarded.
	backgroundtest.RunFor(t, ts.ex, ts.clk, 10*time.Minute)
	if got := ts.commits.Load(); got != 0 {
		t.Fatalf("committed %d times during DISK_FULL after rollover, want 0", got)
	}
	if rows := ts.readAll(t); len(rows) != 0 {
		t.Fatalf("finished period p0 was NOT discarded during DISK_FULL: %+v", rows)
	}

	// Record p1 during DISK_FULL, then clear DISK_FULL: only p1 persists.
	rec.RecordStatement(makeSample(p1, "df.cur", 2, "SELECT 2", 20, "t2", 0, opt.None[string]()))
	ts.diskFull.Store(false)
	backgroundtest.RunFor(t, ts.ex, ts.clk, time.Minute)

	rows := ts.readAll(t)
	if len(rows) != 1 || rows[0].Key.PeriodStart != p1 {
		t.Fatalf("after DISK_FULL recovery got %+v, want only p1", rows)
	}
}

func TestAtomicMinVisiblePeriodHidesBeforeChunkedDelete(t *testing.T) {
	base := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	ts := newTestShard(t, base)
	pNow := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	pOld := pNow - ids.StatsPeriodStart(RetentionPeriod.Microseconds()+ids.StatsPeriodMicros)

	// Persist 4,100 old rows (2 delete chunks) directly plus 1 current row.
	const oldCount = EvictMaxKeys + 4
	rec := ts.coord.Recorder(ts.id)
	for i := range oldCount {
		rec.RecordStatement(makeSampleN(pOld, i, "SELECT ?", 1, 0, opt.None[string]()))
	}
	rec.RecordStatement(makeSample(pNow, "cur.op", 9, "SELECT 9", 99, "tcur", 0, opt.None[string]()))

	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })

	var sawMinVisOnly bool
	var midEvictVisible int
	var deleteChunks int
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
		}
	}
	ts.beforeCommit = func(req *commitrequest.Request) {
		if len(req.Mutations) == 0 {
			return
		}
		if _, isDel := req.Mutations[0].(logentry.TableDelete); isDel {
			deleteChunks++
			if !sawMinVisOnly {
				t.Errorf("delete commit ran before minVisiblePeriod was committed and applied")
			}
			if len(req.Mutations) > EvictMaxKeys {
				t.Errorf("delete chunk has %d keys, over EvictMaxKeys %d", len(req.Mutations), EvictMaxKeys)
			}
		}
	}
	ts.mu.Unlock()

	ts.ex.RunUntilQuiet()

	if !sawMinVisOnly {
		t.Fatal("minVisiblePeriod commit was never observed")
	}
	if midEvictVisible != 1 {
		t.Errorf("mid-eviction reader saw %d rows, want 1 (only pNow, all pOld atomically hidden)", midEvictVisible)
	}
	if deleteChunks != 2 {
		t.Errorf("deleteChunks = %d, want 2 for %d expired keys", deleteChunks, oldCount)
	}
	rows := ts.readAll(t)
	if len(rows) != 1 || rows[0].Key.PeriodStart != pNow {
		t.Fatalf("after eviction got %+v, want only pNow", rows)
	}
}

func TestOverflow5000PairsAndRestartCap(t *testing.T) {
	base := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	ts := newTestShard(t, base)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	rec := ts.coord.Recorder(ts.id)

	for i := range MaxPairsPerPeriod {
		rec.RecordStatement(makeSampleN(p0, i, "SELECT ?", 10, 0, opt.None[string]()))
	}
	// Extra outcome on existing pair #0 MUST NOT overflow.
	rec.RecordStatement(makeSampleN(p0, 0, "SELECT ?", 15, uint32(connect.CodeInvalidArgument), opt.Some("CHECK_VIOLATION")))

	beforeScene := testport.SceneCount(testport.StatementStatsOverflowOther)
	// Pairs 5000..5002 overflow into "other" grouped by (grpc_code, reason).
	rec.RecordStatement(makeSampleN(p0, MaxPairsPerPeriod, "SELECT overflow1", 20, 0, opt.None[string]()))
	rec.RecordStatement(makeSampleN(p0, MaxPairsPerPeriod+1, "SELECT overflow2", 30, 0, opt.None[string]()))
	rec.RecordStatement(makeSampleN(p0, MaxPairsPerPeriod+2, "SELECT overflow3", 40, uint32(connect.CodeInvalidArgument), opt.Some("CHECK_VIOLATION")))
	if testport.Enabled && testport.SceneCount(testport.StatementStatsOverflowOther) <= beforeScene {
		t.Errorf("expected StatementStatsOverflowOther scene to fire")
	}

	ts.coord.StartShard(ts.id)
	ts.ex.RunUntilQuiet()
	if err := ts.coord.CloseShard(ts.id); err != nil {
		t.Fatal(err)
	}

	// Simulate restart with a brand-new Coordinator over the same State Machine.
	ex2 := backgroundtest.New(t, ts.clk)
	ts.coord = ts.newCoordinator(ex2)
	ts.coord.OnBecameLeader(ts.id)
	ts.coord.Recorder(ts.id).RecordStatement(makeSampleN(p0, MaxPairsPerPeriod+99, "SELECT after-restart", 50, 0, opt.None[string]()))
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
	s := newShardState(ShardConfig{
		ID:           "global",
		OpenView:     nil,
		AppliedLSN:   nil,
		WaitApplied:  nil,
		Leading:      nil,
		LeaderTime:   nil,
		Stopped:      nil,
		BeforeCommit: nil,
	}, clock.NewVirtual(clock.Real{}), func() bool { return false })
	s.periodBytes = map[ids.StatsPeriodStart]int64{
		p0: 70 << 20,
		p1: 70 << 20,
		p2: 1 << 20,
	}
	s.persistedBytes = 141 << 20
	target, ok := s.computeEvictionTargetLocked(p2)
	if !ok || target != p1 {
		t.Fatalf("computeEvictionTargetLocked = (%d, %v), want (%d, true)", target, ok, p1)
	}
}

func TestStreamingCursorMemoryAcross50000Rows(t *testing.T) {
	base := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	ts := newTestShard(t, base)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(base))

	// Write 51,000 persisted rows in batches through the log so mem.Log.Run
	// remains the sole caller of machine.Apply.
	const totalRows = 51000
	var lastLSN logentry.LSN
	for start := 0; start < totalRows; start += 2000 {
		end := min(start+2000, totalRows)
		muts := make([]logentry.Mutation, 0, end-start)
		for i := start; i < end; i++ {
			var fp ids.StatementFingerprint
			fp[28] = byte(i >> 24)
			fp[29] = byte(i >> 16)
			fp[30] = byte(i >> 8)
			fp[31] = byte(i)
			k, err := keyspace.EncodeStatementStatsKey(keyspace.StatementStatsKey{
				PeriodStart: p0,
				Row:         keyspace.StatementStatsShape{Fingerprint: fp},
				GRPCCode:    0,
			})
			if err != nil {
				t.Fatal(err)
			}
			v, err := keyspace.EncodeStatementStatsValue(keyspace.StatementStatsValue{
				Statement:      opt.Some("SELECT ?"),
				ExecutionCount: 1,
			})
			if err != nil {
				t.Fatal(err)
			}
			muts = append(muts, logentry.TablePut{Key: k, Value: v})
		}
		data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: base, Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		ticket, err := ts.log.Append(t.Context(), data)
		if err != nil {
			t.Fatal(err)
		}
		lastLSN = ticket.LSN()
	}
	<-ts.machine.Views().Wait(lastLSN)

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	streams, err := ts.coord.OpenStreams()
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	if err := sysview.MergeStatementStatsStreams(streams, func(sysview.StatementStatsEntry) error {
		count++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	if count != totalRows {
		t.Fatalf("streamed %d rows, want %d", count, totalRows)
	}
	if after.HeapAlloc > before.HeapAlloc && after.HeapAlloc-before.HeapAlloc >= 1<<20 {
		t.Errorf("streaming %d rows retained %d bytes on heap, want < 1 MiB", count, after.HeapAlloc-before.HeapAlloc)
	}
}
