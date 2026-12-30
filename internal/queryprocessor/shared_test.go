package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// sharedConflictAdjudicator wraps a real Adjudicator and injects a Shard 0
// SharedHistory conflict on the first failTimes calls to Commit/Alone.Commit
// (even during runAloneBatch), returning Data Shard's LSN and SharedConflict=true.
type sharedConflictAdjudicator struct {
	*testAdjudicator
	remaining atomic.Int32
	reason    commitrequest.Reason
	calls     atomic.Int32
}

func (a *sharedConflictAdjudicator) maybeConflict(req commitrequest.Request) (commitrequest.Answer, bool) {
	if len(req.SharedReads) == 0 {
		return commitrequest.Answer{}, false
	}
	a.calls.Add(1)
	if a.remaining.Add(-1) < 0 {
		return commitrequest.Answer{}, false
	}
	idx := 0
	for i, r := range req.SharedReads {
		if r.Upper == nil || len(r.Lower) != len(r.Upper) || string(r.Lower) != string(r.Upper) {
			idx = i
			break
		}
	}
	return commitrequest.Answer{
		Kind:           commitrequest.Aborted,
		Reason:         a.reason,
		LSN:            a.AppendedLSN(),
		Read:           idx,
		SharedConflict: true,
	}, true
}

func (a *sharedConflictAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if ans, ok := a.maybeConflict(req); ok {
		return ans, nil
	}
	return a.Adjudicator.Commit(ctx, req)
}

func (a *sharedConflictAdjudicator) Alone(ctx context.Context) (Alone, error) {
	r, err := a.Adjudicator.Alone(ctx)
	if err != nil {
		return nil, err
	}
	return &sharedConflictAlone{Alone: r, parent: a}, nil
}

type sharedConflictAlone struct {
	*adjudicator.Alone
	parent *sharedConflictAdjudicator
}

func (a *sharedConflictAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if ans, ok := a.parent.maybeConflict(req); ok {
		a.End()
		return ans, nil
	}
	return a.Alone.Commit(ctx, req)
}

type twoShardRouter struct {
	global    twoShardEntry
	tenant    twoShardEntry
	dbHistory opt.Val[ids.DatabaseHistory]
	epoch     ids.ShardMapEpoch
	catchUp   func(ctx context.Context, minVer logentry.LSN, shardIDs ...ids.ShardID) error
}

type twoShardEntry struct {
	id   string
	proc *Processor
}

func (e twoShardEntry) ID() ids.ShardID               { return ids.ShardID(e.id) }
func (e twoShardEntry) Storage() Storage              { return e.proc.storage }
func (e twoShardEntry) Journal() Journal              { return e.proc.journal }
func (e twoShardEntry) LeaderTime() time.Time         { return e.proc.adj.LeaderTime() }
func (e twoShardEntry) MonoNow() clock.Mono           { return e.proc.monoNow() }
func (e twoShardEntry) Processor() (*Processor, bool) { return e.proc, e.proc != nil }
func (e twoShardEntry) BeginInFlight(mode SlotAdmission) (func(), error) {
	return e.proc.BeginSlot(mode)
}

func (r *twoShardRouter) Meta() Shard                                   { return r.global }
func (r *twoShardRouter) Global() Shard                                 { return r.global }
func (r *twoShardRouter) DataShards() []Shard                           { return []Shard{r.tenant} }
func (r *twoShardRouter) DatabaseHistory() opt.Val[ids.DatabaseHistory] { return r.dbHistory }
func (r *twoShardRouter) ShardMapEpoch() ids.ShardMapEpoch {
	if r.epoch == 0 {
		return shardmap.Default().Epoch
	}
	return r.epoch
}
func (r *twoShardRouter) ShardForTenant(ids.TenantTypeID, string) (Shard, error) {
	return r.tenant, nil
}
func (r *twoShardRouter) MetaCatalogVersion(context.Context) (logentry.LSN, error) {
	v, err := r.global.proc.storage.View()
	if err != nil {
		return 0, err
	}
	ver := v.CatalogVersion()
	_ = v.Close()
	return ver, nil
}
func (r *twoShardRouter) CatchUpCatalog(ctx context.Context, minVer logentry.LSN, shardIDs ...ids.ShardID) error {
	return r.CatchUpCatalogFor(ctx, minVer, "x-osmia-min-catalog-version", shardIDs...)
}
func (r *twoShardRouter) CatchUpCatalogFor(ctx context.Context, minVer logentry.LSN, _ dberr.ConstMsg, shardIDs ...ids.ShardID) error {
	if r.catchUp != nil {
		return r.catchUp(ctx, minVer, shardIDs...)
	}
	return nil
}

func (r *twoShardRouter) DropOutbox(context.Context, OutboxDrop) ([]ShardDiscardCount, error) {
	return nil, dberr.New(reasons.Unimplemented, "the router of two shards runs no DROP OUTBOX")
}
func (*twoShardRouter) AwaitJobStopBarrier(context.Context, StopBarrierTarget, logentry.LSN) error {
	return nil
}
func (r *twoShardRouter) Watches() (WatchRegistry, bool) { return nil, false }

func execLocalDDL(t *testing.T, p *Processor, steps ...Step) {
	t.Helper()
	prev := p.router
	p.router = singleShardRouter{shard: singleShard{reader: p.reader}}
	defer func() { p.router = prev }()
	if _, err := executeTx(p, t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
		t.Fatalf("local DDL: %v", err)
	}
}

func startTwoShardHarness(t *testing.T, wrapTenantAdj func(*adjudicator.Adjudicator) Adjudicator) (*Processor, *Processor, *twoShardRouter) {
	t.Helper()
	return startTwoShards(t, twoShards{wrapTenantAdj: wrapTenantAdj})
}

// twoShards is the setup of the tenant shard shard_1 of startTwoShards.
type twoShards struct {
	// wrapTenantAdj, when it is not nil, wraps the Adjudicator of shard_1.
	wrapTenantAdj func(*adjudicator.Adjudicator) Adjudicator
	// tenantLog, when it is not nil, is the Journal of shard_1: the harness
	// puts it over the Journal in memory of shard_1, and runs the Log Layer
	// of shard_1 through it.
	tenantLog *holdLog
	// tenantWait, when it is not nil, runs before each wait of the Query
	// Processor of shard_1 for its State Machine, with the LSN of the wait.
	tenantWait func(logentry.LSN)
	// ticketWait, when it is not nil, runs before each wait of shard_1 for
	// the tickets of a tenant.
	ticketWait func()
	// refDown, when it is not nil, is the down of the testRef of shard_1.
	refDown *atomic.Bool
}

// ticketAdjudicator is the Adjudicator of shard_1 of startTwoShards. As the
// node does, a commit that read SHARED tables holds a ticket of its tenant
// from before its commit until the State Machine applied its entry.
type ticketAdjudicator struct {
	Adjudicator
	raw     *adjudicator.Adjudicator
	storage Storage
	before  func()
}

func (a ticketAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if len(req.SharedReads) == 0 {
		return a.Adjudicator.Commit(ctx, req)
	}
	gen := a.raw.AcquireRefTicket(req.Tenant)
	defer a.raw.ReleaseRefTicket(req.Tenant, gen, false)
	ans, err := a.Adjudicator.Commit(ctx, req)
	if err == nil && ans.Kind == commitrequest.Committed && !ans.Ticket.IsZero() {
		<-a.storage.Wait(ans.LSN)
	}
	return ans, err
}

func (a ticketAdjudicator) WaitRefTickets(ctx context.Context, tn keyspace.Tenant) error {
	if a.before != nil {
		a.before()
	}
	return a.raw.WaitRefTickets(ctx, tn)
}

func (a ticketAdjudicator) WaitAllRefTickets(ctx context.Context) error {
	if a.before != nil {
		a.before()
	}
	return a.raw.WaitAllRefTickets(ctx)
}

// testRef is the projection of the SHARED tables of startTwoShards and of
// newMultiEnv: the state of the Global Shard itself, whose Check reports no
// conflict, so a SHARED read of the tests conflicts with no write of the
// Global Shard.
type testRef struct {
	global func() *Processor
	// down, when it is not nil and holds true, makes each ReadIndex fail
	// with errGlobalDown, as when the Global Shard has lost its quorum.
	down *atomic.Bool
}

// errGlobalDown is the error of testRef.ReadIndex while its down is true.
var errGlobalDown = errors.New("the Global Shard of the test is down")

func (r testRef) ReadIndex(ctx context.Context) (logentry.LSN, error) {
	if r.down != nil && r.down.Load() {
		return 0, errGlobalDown
	}
	lsn, err := r.global().readLSN(ctx)
	if err != nil {
		return 0, err
	}
	return lsn, r.global().waitApplied(ctx, lsn)
}

func (r testRef) View() (View, error) { return r.global().storage.View() }

func (r testRef) PublishedLSN() logentry.LSN {
	lsn, _ := r.global().storage.Applied()
	return lsn
}

func (r testRef) Wait(ctx context.Context, lsn logentry.LSN) error {
	return r.global().waitApplied(ctx, lsn)
}

func (r testRef) Check(logentry.LSN, []commitrequest.Range) (commitrequest.Reason, int, bool) {
	return 0, 0, false
}

// startTwoShards starts the Query Processors of the Global Shard and of the
// tenant shard shard_1 with the setup c. shard_1 reads the SHARED tables
// through a testRef.
func startTwoShards(t *testing.T, c twoShards) (*Processor, *Processor, *twoShardRouter) {
	t.Helper()
	clk := clock.NewVirtual(&fixedClock{t0})
	dbID, err := ids.DatabaseIDFromBytes([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2})
	if err != nil {
		t.Fatalf("DatabaseIDFromBytes: %v", err)
	}
	histID, err := ids.HistoryIDFromBytes([]byte{2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2})
	if err != nil {
		t.Fatalf("HistoryIDFromBytes: %v", err)
	}
	dbHist, err := ids.NewDatabaseHistory(dbID, 1, histID)
	if err != nil {
		t.Fatalf("NewDatabaseHistory: %v", err)
	}
	router := &twoShardRouter{dbHistory: opt.Some(dbHist), epoch: shardmap.Default().Epoch}

	makeShard := func(id string, c twoShards, ref Ref) *Processor {
		var e *env
		var log journal.Log
		if c.tenantLog != nil {
			e = newEnv(t, false)
			c.tenantLog.Log = e.log
			e.run = journaltest.Start(t.Context(), c.tenantLog, journaltest.WithoutSnapshots(e.machine))
			log = c.tenantLog
		} else {
			e = newEnv(t, true)
			log = e.log
		}
		state := stateViews{e.machine.Views()}
		highest, err := HighestObjectID(state)
		if err != nil {
			t.Fatalf("HighestObjectID(%s): %v", id, err)
		}
		rawAdj := adjudicator.Start(adjudicator.Config{
			Journal:       log,
			Closed:        journal.ErrClosed,
			Clock:         clk,
			LeaderTime:    e.machine.Views().LeaderTime(),
			Floor:         log.CommittedLSN(),
			ObjectIDs:     uint64(highest),
			ReadChunk:     ReadChunk(state),
			ReadState:     stateReader(state),
			ShardMapEpoch: router.ShardMapEpoch,
			DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
		})
		var adj Adjudicator = &testAdjudicator{Adjudicator: rawAdj}
		if c.wrapTenantAdj != nil {
			adj = c.wrapTenantAdj(rawAdj)
		}
		var storage Storage = state
		if c.tenantWait != nil {
			storage = waitHook{Storage: state, before: c.tenantWait}
		}
		if ref != nil {
			adj = ticketAdjudicator{Adjudicator: adj, raw: rawAdj, storage: state, before: c.ticketWait}
		}
		proc, err := Start(t.Context(), Config{
			Storage:       storage,
			Journal:       log,
			Adjudicator:   adj,
			Clock:         clk,
			Router:        router,
			Catalogs:      catalog.NewVersions(),
			ShardID:       ids.ShardID(id),
			Ref:           ref,
			PendingAudits: NewPendingAudits(),
			DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
		})
		if err != nil {
			t.Fatalf("Start(%s): %v", id, err)
		}
		return proc
	}

	gProc := makeShard(string(shardmap.GlobalID), twoShards{}, nil)
	tProc := makeShard("shard_1", c, testRef{global: func() *Processor { return router.global.proc }, down: c.refDown})
	router.global = twoShardEntry{id: string(shardmap.GlobalID), proc: gProc}
	router.tenant = twoShardEntry{id: "shard_1", proc: tProc}

	ddl := []Step{
		{SQL: "CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED"},
		{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
		{SQL: "CREATE TABLE items (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"},
		{SQL: "CREATE TABLE tasks (tn tk_string, id INT64, plan_id INT64, PRIMARY KEY (id), LINK plan (plan_id) TO plans) TENANT KEY (tn)"},
		{SQL: "CREATE TABLE seq_items (tn tk_string, id INT64 AUTO_INCREMENT, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"},
		{SQL: "CREATE STREAM tev (tn tk_string, n INT64) TENANT KEY (tn)"},
		{SQL: "CREATE CONSUMER cl ON tev"},
	}
	execLocalDDL(t, gProc, ddl...)
	execLocalDDL(t, tProc, ddl...)
	if _, err := executeTx(gProc, t.Context(), tenant.Key{}, []Step{
		{SQL: "INSERT INTO plans (id, lim) VALUES (1, 42)"},
	}, nil, nil); err != nil {
		t.Fatalf("INSERT plans: %v", err)
	}
	return gProc, tProc, router
}

func TestRunAloneBatchHandlesSharedConflictByRetryingOrReturningTxConflict(t *testing.T) {
	// Case 1: Fail all 3 concurrent runs + 1 runAloneBatch run -> 2nd runAloneBatch succeeds!
	var wrapper *sharedConflictAdjudicator
	_, tProc, _ := startTwoShardHarness(t, func(a *adjudicator.Adjudicator) Adjudicator {
		wrapper = &sharedConflictAdjudicator{testAdjudicator: &testAdjudicator{Adjudicator: a}, reason: commitrequest.Conflict}
		wrapper.remaining.Store(concurrentRuns + 1)
		return wrapper
	})
	tn, err := tkString(tProc, "acme")
	if err != nil {
		t.Fatalf("tenant.Parse: %v", err)
	}
	res, err := executeTx(tProc, t.Context(), tn, []Step{
		{SQL: "SELECT lim FROM plans WHERE id = 1"},
		{SQL: "INSERT INTO items (id, v) VALUES (1, 10)"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("ExecuteTx after 1 runAloneBatch shared conflict = %v, want success", err)
	}
	if len(res) != 2 || len(res[0].Rows) != 1 || res[0].Rows[0][0].AsInt64() != 42 {
		t.Fatalf("unexpected ExecuteTx result: %v", res)
	}
	if got := wrapper.calls.Load(); got != concurrentRuns+2 {
		t.Fatalf("Commit attempts = %d, want %d", got, concurrentRuns+2)
	}

	// Case 2: Fail all 3 concurrent runs + all 3 runAloneBatch runs -> returns
	// proper TX_CONFLICT with read metadata (never leaks raw conflictError/INTERNAL).
	wrapper.calls.Store(0)
	wrapper.remaining.Store(concurrentRuns + aloneSharedRetries + 5)
	_, err = executeTx(tProc, t.Context(), tn, []Step{
		{SQL: "SELECT lim FROM plans WHERE id = 1"},
		{SQL: "INSERT INTO items (id, v) VALUES (2, 20)"},
	}, nil, nil)
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.TxConflict {
		t.Fatalf("persistent runAloneBatch shared conflict = %v, want *dberr.Error(TX_CONFLICT)", err)
	}
	meta := metadataOf(t, de)
	if meta["objectName"] != "public.plans" || meta["stepIndex"] != "0" {
		t.Fatalf("persistent runAloneBatch TX_CONFLICT metadata = %v, want objectName=public.plans stepIndex=0", meta)
	}

	// Case 3: Persistent HistoryLimit during runAloneBatch -> TX_CONFLICT with NO read metadata.
	wrapper.reason = commitrequest.HistoryLimit
	wrapper.remaining.Store(concurrentRuns + aloneSharedRetries + 5)
	_, err = executeTx(tProc, t.Context(), tn, []Step{
		{SQL: "SELECT lim FROM plans WHERE id = 1"},
		{SQL: "INSERT INTO items (id, v) VALUES (3, 30)"},
	}, nil, nil)
	de, ok = errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.TxConflict {
		t.Fatalf("persistent runAloneBatch HistoryLimit = %v, want TX_CONFLICT", err)
	}
	if meta := metadataOf(t, de); len(meta) != 0 {
		t.Fatalf("HistoryLimit TX_CONFLICT metadata = %v, want empty", meta)
	}
}

func TestAlignSharedSnapshotRetriesOnCatalogVersionSkew(t *testing.T) {
	gProc, tProc, router := startTwoShardHarness(t, nil)
	tn, err := tkString(tProc, "acme")
	if err != nil {
		t.Fatalf("tenant.Parse: %v", err)
	}

	// Give shard_1 a data entry at LSN 3 so both shards produce identical
	// catalog version LSN 4 when ALTER TABLE runs locally in this 2-shard harness.
	if _, err := executeTx(tProc, t.Context(), tn, []Step{
		{SQL: "INSERT INTO items (id, v) VALUES (99, 1)"},
	}, nil, nil); err != nil {
		t.Fatalf("seed shard_1 LSN 3: %v", err)
	}

	// Advance catalog ONLY on shard_0 so shard_0.CatalogVersion() > shard_1.CatalogVersion().
	execLocalDDL(t, gProc, Step{SQL: "ALTER TABLE plans ADD COLUMN extra INT64 DEFAULT 7"})
	gs, err := gProc.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatalf("gProc.snapshot: %v", err)
	}
	gVer := gs.CatalogVersion()
	if err := gs.Close(); err != nil {
		t.Fatalf("close gProc snapshot: %v", err)
	}

	var syncedShard1 atomic.Int32
	router.catchUp = func(ctx context.Context, minVer logentry.LSN, shardIDs ...ids.ShardID) error {
		if minVer < gVer {
			return nil
		}
		for _, id := range shardIDs {
			if id == "shard_1" && syncedShard1.Add(1) == 1 {
				execLocalDDL(t, tProc, Step{SQL: "ALTER TABLE plans ADD COLUMN extra INT64 DEFAULT 7"})
			}
		}
		return nil
	}

	res, err := executeTx(tProc, t.Context(), tn, []Step{
		{SQL: "SELECT id, lim, extra FROM plans WHERE id = 1"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("ExecuteTx across skew: %v", err)
	}
	if len(res) != 1 || len(res[0].Rows) != 1 || res[0].Rows[0][2].AsInt64() != 7 {
		t.Fatalf("rows = %v, want [[1 42 7]]", res[0].Rows)
	}
	if syncedShard1.Load() == 0 {
		t.Fatal("expected alignSharedSnapshot to call CatchUpCatalog on lagging shard_1")
	}
}

// A request of a tenant on a table with a LINK to a SHARED table talks to
// the Global Shard only when it follows the link: while the Global Shard
// is down, a SELECT, an INSERT, and a Query that do not follow the link
// succeed, and those that follow it fail.
func TestAnUnusedLinkToASharedTableDoesNotCoupleARequestToTheGlobalShard(t *testing.T) {
	var down atomic.Bool
	_, tProc, _ := startTwoShards(t, twoShards{refDown: &down})
	tn, err := tkString(tProc, "acme")
	if err != nil {
		t.Fatalf("tenant.Parse: %v", err)
	}
	down.Store(true)

	res, err := executeTx(tProc, t.Context(), tn, []Step{
		{SQL: "INSERT INTO tasks (id, plan_id) VALUES (1, 1)"},
		{SQL: "SELECT id, plan_id FROM tasks WHERE id = 1"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("ExecuteTx without the link while the Global Shard is down = %v, want success", err)
	}
	if len(res) != 2 || len(res[1].Rows) != 1 || res[1].Rows[0][1].AsInt64() != 1 {
		t.Fatalf("ExecuteTx result = %v, want the row (1, 1)", res)
	}
	if err := tProc.Query(t.Context(), tn, "SELECT * FROM tasks", nil, &queryRows{}); err != nil {
		t.Fatalf("Query without the link while the Global Shard is down = %v, want success", err)
	}

	for _, sql := range []string{
		"SELECT t.plan.lim FROM tasks AS t",
		"SELECT id FROM tasks AS t WHERE t.plan.lim > 1",
		"SELECT id FROM tasks AS t ORDER BY t.plan.lim",
		"SELECT 1 WHERE EXISTS (SELECT 1 FROM tasks AS t WHERE t.plan.lim > 1)",
		"WITH x AS (SELECT t.plan.lim AS l FROM tasks AS t) SELECT l FROM x",
	} {
		if _, err := executeTx(tProc, t.Context(), tn, []Step{{SQL: sql}}, nil, nil); !errors.Is(err, errGlobalDown) {
			t.Errorf("ExecuteTx %q while the Global Shard is down = %v, want %v", sql, err, errGlobalDown)
		}
		if err := tProc.Query(t.Context(), tn, sql, nil, &queryRows{}); !errors.Is(err, errGlobalDown) {
			t.Errorf("Query %q while the Global Shard is down = %v, want %v", sql, err, errGlobalDown)
		}
	}
	if _, err := executeTx(tProc, t.Context(), tn, []Step{{SQL: "UPDATE tasks SET plan_id = 1 WHERE id = 1 RETURNING tasks.plan.lim"}}, nil, nil); !errors.Is(err, errGlobalDown) {
		t.Errorf("ExecuteTx with RETURNING over the link while the Global Shard is down = %v, want %v", err, errGlobalDown)
	}

	down.Store(false)
	res, err = executeTx(tProc, t.Context(), tn, []Step{{SQL: "SELECT t.plan.lim FROM tasks AS t"}}, nil, nil)
	if err != nil {
		t.Fatalf("ExecuteTx over the link = %v, want success", err)
	}
	if len(res) != 1 || len(res[0].Rows) != 1 || res[0].Rows[0][0].AsInt64() != 42 {
		t.Fatalf("ExecuteTx over the link = %v, want [[42]]", res)
	}
}

// The expression of a SET AUTO_INCREMENT, a SEEK CONSUMER, and a FENCE
// TENANT REPLACE of a tenant reads a SHARED table from the Global Shard,
// by a subquery or by a link, and the commit checks the read: while the
// Global Shard is down, the statement fails with its error, and the same
// statement without a SHARED table runs.
func TestTheExpressionOfATenantStatementReadsSharedTablesFromTheGlobalShard(t *testing.T) {
	var down atomic.Bool
	var reads *sharedConflictAdjudicator
	_, tProc, _ := startTwoShards(t, twoShards{refDown: &down, wrapTenantAdj: func(a *adjudicator.Adjudicator) Adjudicator {
		reads = &sharedConflictAdjudicator{testAdjudicator: &testAdjudicator{Adjudicator: a}}
		return reads
	}})
	tn, err := tkString(tProc, "acme")
	if err != nil {
		t.Fatalf("tenant.Parse: %v", err)
	}
	ta, tb := testFenceToken(t, 1), testFenceToken(t, 2)
	run := func(token fencetoken.Digest, steps ...Step) ([]exec.Result, error) {
		res, _, err := tProc.ExecuteBatch(t.Context(), Batch{Tenant: tn, Steps: steps, Fence: token, Auth: DataBatch(internalcap.MintLoopbackDataTx())})
		return res, err
	}
	var none fencetoken.Digest
	if _, err := run(none, step("INSERT INTO tasks (id, plan_id) VALUES (1, 1)")); err != nil {
		t.Fatalf("INSERT tasks: %v", err)
	}
	// Both read the value 42 of plans.lim.
	const byQuery, byLink = "(SELECT lim FROM plans WHERE id = 1)", "(SELECT t.plan.lim FROM tasks AS t WHERE t.id = 1)"
	// shared runs the steps while the Global Shard is down, and then while it
	// is up: the first run fails with the error of the Global Shard, and the
	// second commits with reads of SHARED tables.
	shared := func(token fencetoken.Digest, steps ...Step) []exec.Result {
		t.Helper()
		down.Store(true)
		if _, err := run(token, steps...); !errors.Is(err, errGlobalDown) {
			t.Errorf("%q while the Global Shard is down = %v, want %v", steps[0].SQL, err, errGlobalDown)
		}
		down.Store(false)
		reads.calls.Store(0)
		res, err := run(token, steps...)
		if err != nil {
			t.Fatalf("%q = %v, want success", steps[0].SQL, err)
		}
		if reads.calls.Load() == 0 {
			t.Errorf("the commit of %q has no reads of SHARED tables", steps[0].SQL)
		}
		return res
	}
	// local runs the steps while the Global Shard is down, and wants success.
	local := func(token fencetoken.Digest, steps ...Step) []exec.Result {
		t.Helper()
		down.Store(true)
		defer down.Store(false)
		res, err := run(token, steps...)
		if err != nil {
			t.Fatalf("%q while the Global Shard is down = %v, want success", steps[0].SQL, err)
		}
		return res
	}
	insertedID := func(res []exec.Result) int64 { return res[len(res)-1].Rows[0][0].AsInt64() }
	insert := step("INSERT INTO seq_items (v) VALUES (0) RETURNING id")

	if got := insertedID(local(none, step("SET AUTO_INCREMENT ON seq_items (id) = 5"), insert)); got != 6 {
		t.Errorf("the INSERT after SET AUTO_INCREMENT = 5 got the id %d, want 6", got)
	}
	if got := insertedID(shared(none, step("SET AUTO_INCREMENT ON seq_items (id) = "+byQuery), insert)); got != 43 {
		t.Errorf("the INSERT after SET AUTO_INCREMENT by a subquery got the id %d, want 43", got)
	}
	if got := insertedID(shared(none, step("SET AUTO_INCREMENT ON seq_items (id) = "+byLink+" + 10"), insert)); got != 53 {
		t.Errorf("the INSERT after SET AUTO_INCREMENT by a link got the id %d, want 53", got)
	}

	// ORDER BY or LIMIT alone of an UPDATE or a DELETE reads a SHARED table.
	local(none, step("INSERT INTO items (id, v) VALUES (10, 1), (11, 2), (12, 3)"))
	for _, w := range []struct {
		sql  string
		want int64
	}{
		{"UPDATE items SET v = v + 1 ORDER BY v * " + byQuery + " DESC LIMIT 1 RETURNING id", 12},
		{"UPDATE items SET v = v + 1 ORDER BY id LIMIT " + byLink + " - 41 RETURNING id", 10},
		{"DELETE FROM items ORDER BY v - " + byLink + " DESC LIMIT 1 RETURNING id", 12},
		{"DELETE FROM items ORDER BY id LIMIT " + byQuery + " - 41 RETURNING id", 10},
	} {
		if got := shared(none, step(w.sql)); len(got[0].Rows) != 1 || got[0].Rows[0][0].AsInt64() != w.want {
			t.Errorf("%q returns %v, want the id %d", w.sql, got[0].Rows, w.want)
		}
	}

	// The Adjudicator of the test has no Consumers, so a SEEK CONSUMER runs
	// up to its commit only: the sequence number -1 fails with
	// VALUE_OUT_OF_RANGE, and NULL with INVALID_VALUE.
	seek := func(value string) error {
		_, err := run(none, step("SEEK CONSUMER cl TO SEQ "+value))
		return err
	}
	down.Store(true)
	wantReason(t, "SEEK CONSUMER without a SHARED table while the Global Shard is down", seek("-1"), reasons.ValueOutOfRange)
	for _, lim := range []string{byQuery, byLink} {
		down.Store(true)
		if err := seek(lim + " - 43"); !errors.Is(err, errGlobalDown) {
			t.Errorf("SEEK CONSUMER over %s while the Global Shard is down = %v, want %v", lim, err, errGlobalDown)
		}
		down.Store(false)
		wantReason(t, "SEEK CONSUMER over "+lim, seek(lim+" - 43"), reasons.ValueOutOfRange)
	}

	// fenceID returns the fence ID of the tenant, from the TENANT_FENCED of
	// a write without a token.
	fenceID := func() types.Value {
		t.Helper()
		_, err := run(none, step("INSERT INTO items (id, v) VALUES (1, 1)"))
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != reasons.TenantFenced {
			t.Fatalf("a write without a token of a fenced tenant = %v, want TENANT_FENCED", err)
		}
		return types.UUIDValue(uuid.MustParse(metadataOf(t, e)["fenceId"]))
	}
	// The fence ID is NULL, and the statement fails, unless it reads the
	// value 42.
	replace := func(lim string) string { return "FENCE TENANT REPLACE CASE WHEN " + lim + " = 42 THEN $p1 END" }
	if _, err := run(ta, step("FENCE TENANT")); err != nil {
		t.Fatalf("FENCE TENANT: %v", err)
	}
	first := fenceID()
	local(tb, step("FENCE TENANT REPLACE $p1", first))
	second := fenceID()
	shared(ta, step(replace(byQuery), second))
	third := fenceID()
	shared(tb, step(replace(byLink), third))
	if fourth := fenceID(); first.AsUUID() == second.AsUUID() || second.AsUUID() == third.AsUUID() || third.AsUUID() == fourth.AsUUID() {
		t.Errorf("the fence IDs %v, %v, %v, %v repeat, want a new one after each FENCE TENANT REPLACE", first, second, third, fourth)
	}
}

// outsideAdjudicator is the Adjudicator of shard_1 of startTwoShards whose
// commits that read SHARED tables conflict while remaining stays above 0,
// so that a batch runs alone. Its run alone waits outside the token of
// serial at a commit that reads SHARED tables, as a run alone of the node
// waits there for the Global Shard: during runs in the wait. answers holds
// the answers of the commits of its runs alone.
type outsideAdjudicator struct {
	*sharedConflictAdjudicator
	during  func(context.Context) error
	answers []commitrequest.Answer
}

func (a *outsideAdjudicator) Alone(ctx context.Context) (Alone, error) {
	r, err := a.Adjudicator.Alone(ctx)
	if err != nil {
		return nil, err
	}
	return &outsideAlone{Alone: r, parent: a}, nil
}

type outsideAlone struct {
	*adjudicator.Alone
	parent *outsideAdjudicator
}

func (r *outsideAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if len(req.SharedReads) > 0 {
		if err := r.Outside(ctx, r.parent.during); err != nil {
			return commitrequest.Answer{}, err
		}
	}
	ans, err := r.Alone.Commit(ctx, req)
	if err == nil {
		r.parent.answers = append(r.parent.answers, ans)
	}
	return ans, err
}

// A change of the catalog of the shard, of a table that the batch does not
// use, that commits while the commit of a run alone waits outside the token
// of serial makes the commit answer BuildAgain, and ends the run. The batch
// builds its writes again with the new catalog, and commits them without
// the run.
func TestARunAloneCommitsAfterACatalogChangeDuringItsWaitOutsideTheTokenOfSerial(t *testing.T) {
	var wrapper *outsideAdjudicator
	gProc, tProc, _ := startTwoShardHarness(t, func(a *adjudicator.Adjudicator) Adjudicator {
		wrapper = &outsideAdjudicator{sharedConflictAdjudicator: &sharedConflictAdjudicator{testAdjudicator: &testAdjudicator{Adjudicator: a}, reason: commitrequest.Conflict}}
		wrapper.remaining.Store(concurrentRuns)
		return wrapper
	})
	tn, err := tkString(tProc, "acme")
	if err != nil {
		t.Fatalf("tenant.Parse: %v", err)
	}
	// The entry of the row puts the entries of shard_1 at the LSNs of
	// those of the Global Shard, which has a row of plans, so that a change
	// of the catalog of both gives them the same version.
	if _, err := executeTx(tProc, t.Context(), tn, []Step{{SQL: "INSERT INTO items (id, v) VALUES (99, 1)"}}, nil, nil); err != nil {
		t.Fatalf("INSERT items: %v", err)
	}
	ran := false
	wrapper.during = func(ctx context.Context) error {
		if ran {
			return nil
		}
		ran = true
		ddl := Step{SQL: "ALTER TABLE tasks ADD COLUMN note INT64 DEFAULT 7"}
		execLocalDDL(t, gProc, ddl)
		execLocalDDL(t, tProc, ddl)
		g, err := catalogVersionOf(ctx, gProc)
		if err != nil {
			return err
		}
		v, err := catalogVersionOf(ctx, tProc)
		if err != nil {
			return err
		}
		if g != v {
			return fmt.Errorf("the catalog of shard_1 is at %d after the change, and that of the Global Shard at %d", v, g)
		}
		return nil
	}
	res, err := executeTx(tProc, t.Context(), tn, []Step{
		{SQL: "SELECT lim FROM plans WHERE id = 1"},
		{SQL: "INSERT INTO items (id, v) VALUES (1, 10)"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("ExecuteTx of a run alone after a change of the catalog during its wait = %v, want success", err)
	}
	if len(res) != 2 || len(res[0].Rows) != 1 || res[0].Rows[0][0].AsInt64() != 42 {
		t.Fatalf("unexpected ExecuteTx result: %v", res)
	}
	if !ran {
		t.Fatal("the batch did not run alone")
	}
	if len(wrapper.answers) != 1 || wrapper.answers[0].Kind != commitrequest.BuildAgain {
		t.Fatalf("the answers of the commits of the runs alone = %+v, want one BuildAgain", wrapper.answers)
	}
	res, err = executeTx(tProc, t.Context(), tn, []Step{
		{SQL: "SELECT v FROM items WHERE id = 1"},
		{SQL: "INSERT INTO tasks (id, plan_id) VALUES (1, 1)"},
		{SQL: "SELECT note FROM tasks WHERE id = 1"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("ExecuteTx after the run alone: %v", err)
	}
	if len(res[0].Rows) != 1 || res[0].Rows[0][0].AsInt64() != 10 {
		t.Fatalf("the row that the batch built again = %v, want v 10", res[0].Rows)
	}
	if len(res[2].Rows) != 1 || res[2].Rows[0][0].AsInt64() != 7 {
		t.Fatalf("the column that the change added = %v, want note 7", res[2].Rows)
	}
}

// catalogVersionOf returns the catalog version of the last state of p.
func catalogVersionOf(ctx context.Context, p *Processor) (logentry.LSN, error) {
	s, err := p.snapshot(ctx, 0, false)
	if err != nil {
		return 0, err
	}
	v := s.CatalogVersion()
	return v, s.Close()
}
