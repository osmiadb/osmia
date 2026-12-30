package queryprocessor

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
	"uuid"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func waitCond(cond func() bool) {
	for !cond() {
		runtime.Gosched()
	}
}

func insertHeavySteps(total, startID int, table string) []Step {
	const batchSize = 500
	var steps []Step
	for off := 0; off < total; off += batchSize {
		n := min(batchSize, total-off)
		var b strings.Builder
		fmt.Fprintf(&b, "INSERT INTO %s (id, grp, payload) VALUES ", table)
		for i := range n {
			if i > 0 {
				b.WriteString(", ")
			}
			id := startID + off + i
			fmt.Fprintf(&b, "(%d, %d, '%s')", id, id%4, strings.Repeat("x", 128))
		}
		steps = append(steps, Step{SQL: b.String()})
	}
	return steps
}

func insertHeavyRows(t *testing.T, p *Processor, tn tenant.Key, table string, total, startID int) {
	t.Helper()
	for _, st := range insertHeavySteps(total, startID, table) {
		if _, err := executeTx(p, t.Context(), tn, []Step{st}, nil, nil); err != nil {
			t.Fatalf("insert batch: %v", err)
		}
	}
}

func setMultiSeats(e *multiEnv, pool *seats.Pool) {
	e.query.seats = pool
	for _, sh := range e.shards {
		sh.proc.seats = pool
	}
}

func distinctShards(t *testing.T, e *multiEnv) (tnA, tnB string) {
	t.Helper()
	tnX, err := e.query.ResolveTenant(t.Context(), e.tenantType, "x", dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatal(err)
	}
	typeID := tnX.TypeID()
	sm := shardmap.Default()
	var shardA ids.ShardID
	for i := range 200 {
		raw := fmt.Sprintf("hs-tenant-%03d", i)
		sid := sm.ShardForTenant(typeID, raw)
		if shardA == "" {
			tnA, shardA = raw, sid
			continue
		}
		if sid != shardA {
			return tnA, raw
		}
	}
	t.Fatal("failed to find two tenants on distinct shards")
	return "", ""
}

func TestCrossTenantSplitAggWithOneSeat(t *testing.T) {
	e := newMultiEnv(t)
	pool := seats.NewPool(e.clock, 1)
	setMultiSeats(e, pool)

	e.ddl(
		Step{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
		Step{SQL: "CREATE TABLE items (id INT64, tn tk_string, grp INT64, payload STRING, PRIMARY KEY (id)) TENANT KEY (tn)"},
	)
	tnA, tnB := distinctShards(t, e)
	for _, st := range insertHeavySteps(2500, 1, "items") {
		e.execTenant(tnA, st)
	}
	for _, st := range insertHeavySteps(2500, 10001, "items") {
		e.execTenant(tnB, st)
	}

	res := &queryRows{}
	if err := e.query.Query(t.Context(), tenant.Key{}, "CROSS TENANT SELECT grp, count(*) FROM items GROUP BY grp ORDER BY grp", nil, res); err != nil {
		t.Fatalf("CROSS TENANT GROUP BY with 1 seat: %v", err)
	}
	if len(res.Rows) != 4 {
		t.Fatalf("groups = %d, want 4", len(res.Rows))
	}
	var total int64
	for _, row := range res.Rows {
		total += row[1].AsInt64()
	}
	if total != 5000 {
		t.Fatalf("total count = %d, want 5000", total)
	}

	topRes := &queryRows{}
	if err := e.query.Query(t.Context(), tenant.Key{}, "CROSS TENANT SELECT id FROM items ORDER BY id LIMIT 10", nil, topRes); err != nil {
		t.Fatalf("CROSS TENANT ORDER BY LIMIT with 1 seat: %v", err)
	}
	if len(topRes.Rows) != 10 || topRes.Rows[0][0].AsInt64() != 1 || topRes.Rows[9][0].AsInt64() != 10 {
		t.Fatalf("topRows = %v, want ids 1..10", topRes.Rows)
	}
	if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
		t.Fatalf("final seat snapshot = %+v, want Running=0 Waiting=0", sn)
	}
}

type yieldBlockingRows struct {
	yield      func()
	yieldCalls atomic.Int64
	sent       atomic.Int64
	blocked    chan struct{}
	unblock    chan struct{}
	blockOnce  bool
	rows       int
}

func (r *yieldBlockingRows) Columns([]exec.Column) error { return nil }

func (r *yieldBlockingRows) Row([]types.Value) error {
	n := r.sent.Add(1)
	if r.blockOnce && n == 4500 {
		if r.yield != nil {
			r.yieldCalls.Add(1)
			r.yield()
		}
		close(r.blocked)
		<-r.unblock
	}
	r.rows++
	return nil
}

func TestBlockedStreamYieldDoesNotStallSecondAggregate(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	ev := newEnv(t, true)
	p := ev.start(t, clk)
	pool := seats.NewPool(clk, 1)
	p.seats = pool

	batch(t, p, Step{SQL: "CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"})
	insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

	sink := &yieldBlockingRows{
		blocked:   make(chan struct{}),
		unblock:   make(chan struct{}),
		blockOnce: true,
	}
	q1Ctx := WithYieldReport(t.Context(), func(fn func()) { sink.yield = fn })
	errs := make([]error, 2)
	var secondCount int64

	if err := testworkers.EachOn(2, 2, func(i int) error {
		if i == 0 {
			errs[0] = p.Query(q1Ctx, tenant.Key{}, "SELECT id, payload FROM big", nil, sink)
			return nil
		}
		<-sink.blocked
		// Query 1 must have yielded its seat before blocking in its sink send,
		// so Query 2 (also heavy) must finish while Query 1 stays blocked.
		res := &queryRows{}
		errs[1] = p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, res)
		if errs[1] == nil && len(res.Rows) == 1 {
			secondCount = res.Rows[0][0].AsInt64()
		}
		close(sink.unblock)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if errs[0] != nil {
		t.Fatalf("blocked stream query err: %v", errs[0])
	}
	if errs[1] != nil {
		t.Fatalf("second heavy aggregate err: %v", errs[1])
	}
	if secondCount != 5000 {
		t.Fatalf("second heavy aggregate count = %d, want 5000", secondCount)
	}
	if sink.yieldCalls.Load() != 1 || sink.rows != 5000 {
		t.Fatalf("sink yieldCalls=%d rows=%d, want 1, 5000", sink.yieldCalls.Load(), sink.rows)
	}
	if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
		t.Fatalf("final seat snapshot = %+v, want Running=0 Waiting=0", sn)
	}
}

func TestSystemQueriesWaitingAndKillQuery(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	ev := newEnv(t, true)
	p := ev.start(t, clk)
	pool := seats.NewPool(clk, 1)
	p.seats = pool

	batch(t, p, Step{SQL: "CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"})
	insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

	var holder seats.Turn
	holder.Enable(pool, seats.NewStatement())
	if err := holder.Step(t.Context(), seats.HeavyAfter, nil); err != nil {
		t.Fatal(err)
	}

	var waitErr error
	if err := testworkers.EachOn(2, 2, func(i int) error {
		if i == 0 {
			waitErr = p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, &queryRows{})
			return nil
		}
		waitCond(func() bool { return pool.Snapshot().Waiting == 1 })

		// system.queries bypasses seats and must return immediately showing 'WAITING'.
		sq := &queryRows{Result: exec.Result{Rows: [][]types.Value{}}}
		if err := p.Query(t.Context(), tenant.Key{}, "SELECT id, state FROM system.queries", nil, sq); err != nil {
			holder.Release()
			return fmt.Errorf("query system.queries: %w", err)
		}
		var waitingID uuid.UUID
		foundWaiting := false
		for _, row := range sq.Rows {
			if row[1].AsString() == "WAITING" {
				waitingID = row[0].AsUUID()
				foundWaiting = true
			}
		}
		if !foundWaiting {
			holder.Release()
			return fmt.Errorf("system.queries did not show WAITING row: %v", sq.Rows)
		}
		killRes, kerr := p.Control(t.Context(), "KILL QUERY $id", ParamMap{
			"id": {State: ParamValue, Value: types.UUIDValue(waitingID)},
		}, internalcap.MintLoopbackControl())
		holder.Release()
		if kerr != nil || !killRes.Changed {
			return fmt.Errorf("KILL QUERY = (%+v, %w), want Changed=true, nil", killRes, kerr)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	wantReason(t, "killed queued heavy query", waitErr, reasons.QueryKilled)
	if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
		t.Fatalf("final seat snapshot = %+v, want Running=0 Waiting=0", sn)
	}
}

func TestSnapshotExpiredWhileWaitingForSeat(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	ev := newEnv(t, true)
	p := ev.start(t, clk)
	pool := seats.NewPool(clk, 1)
	p.seats = pool

	batch(t, p, Step{SQL: "CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"})
	insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

	var holder seats.Turn
	holder.Enable(pool, seats.NewStatement())
	if err := holder.Step(t.Context(), seats.HeavyAfter, nil); err != nil {
		t.Fatal(err)
	}

	var observed atomic.Int64
	pool.SetWaitObserver(func(d time.Duration) {
		observed.Add(1)
		_ = d
	})

	w2Start := make(chan struct{})
	errs := make([]error, 2)
	var w2Count int64

	if err := testworkers.EachOn(3, 3, func(i int) error {
		switch i {
		case 0:
			errs[0] = p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, &queryRows{})
		case 1:
			<-w2Start
			res := &queryRows{}
			errs[1] = p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, res)
			if errs[1] == nil && len(res.Rows) == 1 {
				w2Count = res.Rows[0][0].AsInt64()
			}
		case 2:
			waitCond(func() bool { return pool.Snapshot().Waiting == 1 })
			// Expire W1's snapshot while it waits for the seat.
			if _, err := clk.Advance(snapshots.HoldMax + time.Second); err != nil {
				holder.Release()
				close(w2Start)
				return err
			}
			close(w2Start)
			waitCond(func() bool { return pool.Snapshot().Waiting == 2 })
			holder.Release()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	wantReason(t, "expired waiting query", errs[0], reasons.SnapshotExpired)
	if errs[1] != nil || w2Count != 5000 {
		t.Fatalf("second waiter = (count=%d, err=%v), want (5000, nil)", w2Count, errs[1])
	}
	if observed.Load() == 0 {
		t.Fatal("wait observer recorded no durations")
	}
	if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
		t.Fatalf("final seat snapshot = %+v, want Running=0 Waiting=0", sn)
	}
}

func TestSystemViewCallbackYieldsSeat(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	ev := newEnv(t, true)
	pool := seats.NewPool(clk, 1)
	state := stateViews{ev.machine.Views()}
	highest, err := HighestObjectID(state)
	if err != nil {
		t.Fatal(err)
	}
	var runningInCallback atomic.Int64
	runningInCallback.Store(-1)
	var callbackCalls atomic.Int64
	adj := adjudicator.Start(adjudicator.Config{
		Journal:       ev.log,
		Closed:        journal.ErrClosed,
		Clock:         clk,
		LeaderTime:    ev.machine.Views().LeaderTime(),
		Floor:         ev.log.CommittedLSN(),
		ObjectIDs:     uint64(highest),
		ReadChunk:     ReadChunk(state),
		ReadState:     stateReader(state),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	p, err := Start(t.Context(), Config{
		Storage:     state,
		Journal:     ev.log,
		Adjudicator: &testAdjudicator{Adjudicator: adj},
		Clock:       clk,
		Seats:       pool,
		Server: sysview.Server{
			DiskWriteStopBytes: func() uint64 {
				callbackCalls.Add(1)
				runningInCallback.Store(int64(pool.Snapshot().Running))
				return 0
			},
		},
		PendingAudits: NewPendingAudits(),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	if err != nil {
		t.Fatal(err)
	}
	batch(t, p, Step{SQL: "CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"})
	insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

	res := &queryRows{}
	if err := p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big WHERE grp >= 0 AND (id < 5000 OR (SELECT disk_write_stop_bytes FROM system.server WHERE big.id > 0) = 0)", nil, res); err != nil {
		t.Fatalf("Query big with system.server subquery: %v", err)
	}
	if callbackCalls.Load() == 0 {
		t.Fatal("system.server callback did not run")
	}
	if got := runningInCallback.Load(); got != 0 {
		t.Fatalf("seats running inside system.server callback = %d, want 0", got)
	}
}

func startProcessorWithServer(t *testing.T, clk clock.Clock, pool *seats.Pool, srv sysview.Server) *Processor {
	t.Helper()
	ev := newEnv(t, true)
	state := stateViews{ev.machine.Views()}
	highest, err := HighestObjectID(state)
	if err != nil {
		t.Fatal(err)
	}
	adj := adjudicator.Start(adjudicator.Config{
		Journal:       ev.log,
		Closed:        journal.ErrClosed,
		Clock:         clk,
		LeaderTime:    ev.machine.Views().LeaderTime(),
		Floor:         ev.log.CommittedLSN(),
		ObjectIDs:     uint64(highest),
		ReadChunk:     ReadChunk(state),
		ReadState:     stateReader(state),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	p, err := Start(t.Context(), Config{
		Storage:       state,
		Journal:       ev.log,
		Adjudicator:   &testAdjudicator{Adjudicator: adj},
		Clock:         clk,
		Seats:         pool,
		Server:        srv,
		PendingAudits: NewPendingAudits(),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestMultiRowSystemViewCallbackYieldsSeat(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	pool := seats.NewPool(clk, 1)
	var callbackCalls atomic.Int64
	var maxRunning atomic.Int64
	p := startProcessorWithServer(t, clk, pool, sysview.Server{
		TokenLastUsed: func(catalog.ObjectID) (time.Time, bool) {
			callbackCalls.Add(1)
			r := int64(pool.Snapshot().Running)
			for {
				cur := maxRunning.Load()
				if r <= cur || maxRunning.CompareAndSwap(cur, r) {
					break
				}
			}
			return time.Time{}, false
		},
	})
	batch(t, p,
		Step{SQL: "CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"},
		Step{SQL: "CREATE ROLE tok_reader"},
	)
	insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)
	mintNamedToken(t, p, "tok_reader", "tok_one", 1)
	mintNamedToken(t, p, "tok_reader", "tok_two", 2)

	res := &queryRows{}
	if err := p.Query(t.Context(), tenant.Key{}, "SELECT payload FROM big UNION ALL SELECT name FROM system.tokens", nil, res); err != nil {
		t.Fatalf("Query big UNION ALL system.tokens: %v", err)
	}
	if got := callbackCalls.Load(); got != 2 {
		t.Fatalf("TokenLastUsed calls = %d, want 2", got)
	}
	if got := maxRunning.Load(); got != 0 {
		t.Fatalf("max seats running inside TokenLastUsed callback = %d, want 0", got)
	}
}

func TestSystemQueriesAndWatchesExemptFromSeats(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	pool := seats.NewPool(clk, 1)
	const rowCount = 5000
	qRows := make([]sysview.QueryStat, rowCount)
	wRows := make([]sysview.WatchStat, rowCount)
	for i := range rowCount {
		var id uuid.UUID
		id[14] = byte(i >> 8)
		id[15] = byte(i)
		qRows[i] = sysview.QueryStat{
			ID:        id,
			Kind:      "QUERY",
			State:     "RUNNING",
			StartedAt: time.Unix(1, 0),
		}
		wRows[i] = sysview.WatchStat{
			ID:        id,
			NodeID:    "n1",
			ShardID:   "s1",
			StartedAt: time.Unix(1, 0),
		}
	}
	var waited atomic.Int64
	pool.SetWaitObserver(func(time.Duration) { waited.Add(1) })
	p := startProcessorWithServer(t, clk, pool, sysview.Server{
		Queries: func() []sysview.QueryStat { return qRows },
		Watches: func() []sysview.WatchStat { return wRows },
	})

	var holder seats.Turn
	holder.Enable(pool, seats.NewStatement())
	if err := holder.Step(t.Context(), seats.HeavyAfter, nil); err != nil {
		t.Fatal(err)
	}
	defer holder.Release()

	for _, sql := range []string{
		"SELECT count(*) FROM system.queries",
		"SELECT count(*) FROM system.watches",
	} {
		res := &queryRows{}
		if err := p.Query(t.Context(), tenant.Key{}, sql, nil, res); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		if len(res.Rows) != 1 || res.Rows[0][0].AsInt64() != rowCount {
			t.Fatalf("%s = %v, want [[%d]]", sql, res.Rows, rowCount)
		}
	}
	if sn := pool.Snapshot(); sn.Seats != 1 || sn.Running != 1 || sn.Waiting != 0 {
		t.Fatalf("seat snapshot = %+v, want {Seats:1 Running:1 Waiting:0}", sn)
	}
	if got := waited.Load(); got != 0 {
		t.Fatalf("exempt queries observed %d waits, want 0", got)
	}
}

func TestSystemViewSubqueryLoopStopsOnCancel(t *testing.T) {
	const rowCount = 20000
	qRows := make([]sysview.QueryStat, rowCount)
	for i := range rowCount {
		var id uuid.UUID
		id[14] = byte(i >> 8)
		id[15] = byte(i)
		qRows[i] = sysview.QueryStat{ID: id, Kind: "QUERY", State: "RUNNING", StartedAt: time.Unix(1, 0)}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls atomic.Int64
	p := startProcessorWithServer(t, clock.NewVirtual(clock.Real{}), seats.NewPool(clock.Real{}, 1), sysview.Server{
		Queries: func() []sysview.QueryStat { return qRows },
		// Each outer row runs the subquery, which reads the view again.
		Watches: func() []sysview.WatchStat {
			if calls.Add(1) == 3 {
				cancel()
			}
			return []sysview.WatchStat{{ID: qRows[0].ID, NodeID: "n1", ShardID: "s1", StartedAt: time.Unix(1, 0)}}
		},
	})

	err := p.Query(ctx, tenant.Key{}, "SELECT id FROM system.queries AS q WHERE EXISTS (SELECT 1 FROM system.watches AS w WHERE w.id = q.id)", nil, &queryRows{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Query = %v after %d subquery reads, want context.Canceled", err, calls.Load())
	}
	if got := calls.Load(); got > 1024 {
		t.Fatalf("subquery reads = %d of %d rows, want a stop within 1024", got, rowCount)
	}
}

type seatCheckStats struct {
	pool             *seats.Pool
	mu               sync.Mutex
	stmtCalls        int
	maxStmtRunning   int
	maxTenantRunning int
}

func (s *seatCheckStats) RecordStatement(StatementSample) {
	r := s.pool.Snapshot().Running
	s.mu.Lock()
	s.stmtCalls++
	s.maxStmtRunning = max(s.maxStmtRunning, r)
	s.mu.Unlock()
}

func (s *seatCheckStats) RecordTenantQuery(TenantQuerySample) {
	r := s.pool.Snapshot().Running
	s.mu.Lock()
	s.maxTenantRunning = max(s.maxTenantRunning, r)
	s.mu.Unlock()
}

func (*seatCheckStats) RecordTenantTx(TenantTxSample)                   {}
func (*seatCheckStats) RecordWatchPhase1Tenant(WatchPhase1TenantSample) {}

func TestScatterReleasesSeatBeforeRecordingStats(t *testing.T) {
	e := newMultiEnv(t)
	pool := seats.NewPool(e.clock, 1)
	setMultiSeats(e, pool)
	rec := &seatCheckStats{pool: pool}
	e.ddl(
		Step{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
		Step{SQL: "CREATE TABLE items (id INT64, tn tk_string, grp INT64, payload STRING, PRIMARY KEY (id)) TENANT KEY (tn)"},
	)
	tnA, tnB := distinctShards(t, e)
	for _, st := range insertHeavySteps(2500, 1, "items") {
		e.execTenant(tnA, st)
	}
	for _, st := range insertHeavySteps(2500, 10001, "items") {
		e.execTenant(tnB, st)
	}
	e.query.stats = rec

	for _, sql := range []string{
		"CROSS TENANT SELECT id FROM items",
		"CROSS TENANT SELECT grp, count(*) FROM items GROUP BY grp",
	} {
		res := &queryRows{}
		if err := e.query.Query(t.Context(), tenant.Key{}, sql, nil, res); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
			t.Fatalf("%s final snapshot = %+v, want Running=0 Waiting=0", sql, sn)
		}
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.stmtCalls != 2 {
		t.Fatalf("RecordStatement calls = %d, want 2", rec.stmtCalls)
	}
	if rec.maxStmtRunning != 0 || rec.maxTenantRunning != 0 {
		t.Fatalf("max running in stats callbacks = (stmt=%d, tenant=%d), want (0, 0)", rec.maxStmtRunning, rec.maxTenantRunning)
	}
}

func TestGroupShardsYieldsHeldSeatBeforeForkJoin(t *testing.T) {
	e := newMultiEnv(t)
	pool := seats.NewPool(e.clock, 1)
	setMultiSeats(e, pool)

	e.ddl(
		Step{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
		Step{SQL: "CREATE TABLE items (id INT64, tn tk_string, grp INT64, payload STRING, PRIMARY KEY (id)) TENANT KEY (tn)"},
	)
	tnA, tnB := distinctShards(t, e)
	for _, st := range insertHeavySteps(2500, 1, "items") {
		e.execTenant(tnA, st)
	}
	for _, st := range insertHeavySteps(2500, 10001, "items") {
		e.execTenant(tnB, st)
	}

	res := &queryRows{}
	if err := e.query.Query(t.Context(), tenant.Key{}, "CROSS TENANT SELECT id FROM items UNION ALL SELECT count(*) FROM items GROUP BY grp", nil, res); err != nil {
		t.Fatalf("UNION ALL groupShards with 1 seat: %v", err)
	}
	if len(res.Rows) != 5004 {
		t.Fatalf("rows = %d, want 5004", len(res.Rows))
	}
	if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
		t.Fatalf("final snapshot = %+v, want Running=0 Waiting=0", sn)
	}
}

type yieldingQueryRows struct {
	pool     *seats.Pool
	yield    func()
	prevHeld bool
	yields   int
	unseated int
	rows     int
}

func (r *yieldingQueryRows) Columns([]exec.Column) error { return nil }

func (r *yieldingQueryRows) Row([]types.Value) error {
	running := r.pool.Snapshot().Running
	if r.prevHeld && running == 0 {
		r.unseated++
	}
	r.prevHeld = running > 0
	if r.prevHeld && r.yield != nil {
		r.yields++
		r.yield()
	}
	r.rows++
	return nil
}

func TestQueryProjectBatchAndDrivePageReseatAfterYield(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	ev := newEnv(t, true)
	p := ev.start(t, clk)
	pool := seats.NewPool(clk, 1)
	p.seats = pool

	batch(t, p, Step{SQL: "CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"})
	insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

	for _, tc := range []struct {
		name     string
		sql      string
		pageSize uint32
	}{
		{
			name: "correlated batch projection",
			sql:  "SELECT id, (SELECT max(b.id) FROM big AS b WHERE b.id = big.id) FROM big",
		},
		{
			name:     "paged key order correlated batch",
			sql:      "SELECT id, (SELECT max(b.id) FROM big AS b WHERE b.id = big.id) FROM big ORDER BY id",
			pageSize: 5000,
		},
		{
			name:     "paged heap correlated batch",
			sql:      "SELECT id, (SELECT max(b.id) FROM big AS b WHERE b.id = big.id) FROM big ORDER BY grp, id",
			pageSize: 5000,
		},
		{
			name:     "paged key order forward streaming",
			sql:      "SELECT id, payload FROM big ORDER BY id",
			pageSize: 5000,
		},
		{
			name: "plain table scan",
			sql:  "SELECT id, payload FROM big",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sink := &yieldingQueryRows{pool: pool}
			ctx := WithYieldReport(t.Context(), func(fn func()) { sink.yield = fn })
			if _, err := p.QueryPage(ctx, tenant.Key{}, tc.sql, nil, tc.pageSize, "", sink); err != nil {
				t.Fatalf("QueryPage: %v", err)
			}
			if sink.yields == 0 {
				t.Fatal("expected at least one heavy yield inside Row")
			}
			if sink.unseated != 0 {
				t.Fatalf("rows emitted unseated after yield = %d/%d", sink.unseated, sink.rows)
			}
			if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
				t.Fatalf("final snapshot = %+v, want Running=0 Waiting=0", sn)
			}
		})
	}
}

func TestCountingRowsReseatsAfterYield(t *testing.T) {
	pool := seats.NewPool(clock.Real{}, 1)
	tx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
	tx.EnableSeats(pool, seats.NewStatement())
	if err := tx.PassRows(int(seats.HeavyAfter), 0); err != nil {
		t.Fatal(err)
	}
	defer tx.ReleaseTurn()
	sink := &yieldingQueryRows{pool: pool, yield: tx.Yield}
	cr := &countingRows{out: sink, acct: tx}
	if err := cr.Row([]types.Value{types.Int64Value(1)}); err != nil {
		t.Fatalf("countingRows.Row: %v", err)
	}
	if sink.yields != 1 || cr.count != 1 {
		t.Fatalf("yields=%d count=%d, want 1, 1", sink.yields, cr.count)
	}
	if got := pool.Snapshot().Running; got != 1 {
		t.Fatalf("seats running after countingRows.Row returned = %d, want 1", got)
	}
}
