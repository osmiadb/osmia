package queryprocessor

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestTenantStatsQueryPaginatedFullScanAndExclusions(t *testing.T) {
	e := newEnv(t, true)
	spy := &spyStatsRecorder{}
	l := e.startWithStats(t, clock.Real{}, spy)

	batch(t, l, step("CREATE TABLE tsq (id INT64, note STRING, PRIMARY KEY (id))"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO tsq (id, note) VALUES (1, 'aaaa'), (2, 'bbbb'), (3, 'cccc'), (4, 'dddd')")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	beforeQ := len(spy.allTenantQueries())
	// Paginated query with PageSize=1: tenant_stats.scan_bytes uses ScannedBytes()
	// (full scan), NOT PageScannedBytes().
	if _, err := l.QueryPage(t.Context(), tenant.Key{}, "SELECT id, note FROM tsq ORDER BY id", nil, 1, "", discardStatsRows{}); err != nil {
		t.Fatal(err)
	}
	qs := spy.allTenantQueries()
	if len(qs) != beforeQ+1 {
		t.Fatalf("tenant queries = %d, want %d", len(qs), beforeQ+1)
	}
	paged := qs[len(qs)-1]
	if paged.ScanBytes == 0 {
		t.Errorf("paginated Query scan_bytes = 0, want > 0")
	}
	stmts := spy.all()
	lastStmt := stmts[len(stmts)-1]
	if paged.ScanBytes < lastStmt.MaxScanBytes {
		t.Errorf("tenant_stats scan_bytes %d < statement_stats PageScannedBytes %d", paged.ScanBytes, lastStmt.MaxScanBytes)
	}

	// System view query records query_count=1 and scan_bytes=0.
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.tables LIMIT 1", nil, discardStatsRows{}); err != nil {
		t.Fatal(err)
	}
	qs = spy.allTenantQueries()
	sv := qs[len(qs)-1]
	if sv.ScanBytes != 0 {
		t.Errorf("system view Query scan_bytes = %d, want 0", sv.ScanBytes)
	}

	// Read-only ExecuteTx counts tx_commit_count=1 and 0 query_count!
	beforeQ, beforeTx := len(spy.allTenantQueries()), len(spy.allTenantTxs())
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		ReadOnly: true,
		Steps:    []Step{step("SELECT id FROM tsq")},
		Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatal(err)
	}
	if len(spy.allTenantQueries()) != beforeQ {
		t.Errorf("read-only ExecuteTx incremented query_count")
	}
	txs := spy.allTenantTxs()
	if len(txs) != beforeTx+1 || txs[len(txs)-1].Outcome != TenantTxCommitted {
		t.Fatalf("read-only ExecuteTx tenant tx = %+v, want 1 committed", txs[beforeTx:])
	}

	// DryRun records neither query nor tx.
	beforeTx = len(spy.allTenantTxs())
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		DryRun: true,
		Steps:  []Step{step("INSERT INTO tsq (id, note) VALUES (99, 'dry')")},
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatal(err)
	}
	if len(spy.allTenantTxs()) != beforeTx {
		t.Errorf("DryRun emitted tenant tx: %+v", spy.allTenantTxs()[beforeTx:])
	}
}

func TestTenantStatsTxReplayTruncatePurgeAndConflicts(t *testing.T) {
	e := newEnv(t, true)
	spy := &spyStatsRecorder{}
	l := e.startWithStats(t, clock.Real{}, spy)

	batch(t, l,
		step("CREATE TENANT TYPE tk AS STRING"),
		step("CREATE TABLE ttx (tn tk, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE STREAM ev (tn tk, x INT64) TENANT KEY (tn)"),
	)
	tn := mustResolveTenant(t, l, "public.tk", "alpha")

	// Idempotency replay records 0 new tenant tx!
	hash := sha256.Sum256([]byte("req-1"))
	idem := &Idempotency{
		Key:      "k-1",
		TTL:      time.Hour,
		Hash:     hash,
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("INSERT INTO ttx (id, v) VALUES (1, 10)")}, nil, idem); err != nil {
		t.Fatal(err)
	}
	beforeReplay := len(spy.allTenantTxs())
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("INSERT INTO ttx (id, v) VALUES (1, 10)")}, nil, idem); err != nil {
		t.Fatal(err)
	}
	if len(spy.allTenantTxs()) != beforeReplay {
		t.Errorf("idempotency replay emitted tenant tx: %+v", spy.allTenantTxs()[beforeReplay:])
	}

	// TRUNCATE TABLE commits with write_bytes=0.
	beforeTrunc := len(spy.allTenantTxs())
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("TRUNCATE TABLE ttx")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	txs := spy.allTenantTxs()
	if len(txs) != beforeTrunc+1 || txs[len(txs)-1].Outcome != TenantTxCommitted || txs[len(txs)-1].WriteBytes != 0 {
		t.Fatalf("TRUNCATE tenant tx = %+v, want committed with write_bytes=0", txs[beforeTrunc:])
	}

	// Committed PURGE TENANT skips itself!
	beforePurge := len(spy.allTenantTxs())
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("PURGE TENANT FORCE")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if len(spy.allTenantTxs()) != beforePurge {
		t.Errorf("committed PURGE TENANT emitted tenant tx: %+v", spy.allTenantTxs()[beforePurge:])
	}

	// Pre-execution conflict / step error records aborted tx.
	beforeAbort := len(spy.allTenantTxs())
	if err := l.Transaction(t.Context(), Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("INSERT INTO ttx (id, v) VALUES (2, 20)")); err != nil {
			return Rollback, err
		}
		return Rollback, nil
	}); err != nil {
		t.Fatal(err)
	}
	txs = spy.allTenantTxs()
	if len(txs) != beforeAbort+1 || txs[len(txs)-1].Outcome != TenantTxAborted || txs[len(txs)-1].WriteBytes != 0 {
		t.Fatalf("rolled back interactive tx = %+v, want aborted with write_bytes=0", txs[beforeAbort:])
	}

	// StreamOpStats visitor counts EMIT, EMIT ASYNC, EventEmit, ACK/NAK/DEFER/TERM (not Extend), and Purge.
	em, st, purged := streamOpStats([]commitrequest.StreamOp{
		commitrequest.StreamEmit{},
		commitrequest.OutboxEmit{},
		commitrequest.ConsumerInsertDLQ{},
		commitrequest.ConsumerSettle{Action: commitrequest.SettleAck},
		commitrequest.ConsumerSettle{Action: commitrequest.SettleNak},
		commitrequest.ConsumerSettle{Action: commitrequest.SettleDefer},
		commitrequest.ConsumerSettle{Action: commitrequest.SettleTerm},
		commitrequest.ConsumerSettle{Action: commitrequest.SettleExtend},
	}, []commitrequest.DomainOp{
		commitrequest.EventEmit{},
		commitrequest.EventTruncate{},
		commitrequest.EventExpire{},
	})
	if em != 3 || st != 4 || purged {
		t.Fatalf("streamOpStats = (emitted=%d, settled=%d, purged=%v), want (3, 4, false)", em, st, purged)
	}
	_, _, purged = streamOpStats([]commitrequest.StreamOp{commitrequest.TenantPurge{}}, nil)
	if !purged {
		t.Fatal("streamOpStats(TenantPurge) purged = false, want true")
	}
	em, _, purged = streamOpStats(nil, []commitrequest.DomainOp{commitrequest.EventPurgeTenant{}})
	if em != 0 || !purged {
		t.Fatalf("streamOpStats(EventPurgeTenant) = (emitted=%d, purged=%v), want (0, true)", em, purged)
	}

	// Sanity check dberr conflict path doesn't leak into Query count.
	beforeQ := len(spy.allTenantQueries())
	err := l.Query(t.Context(), tn, "SELECT * FROM nonexistent_tbl", nil, discardStatsRows{})
	var de *dberr.Error
	if !errors.As(err, &de) || de.Reason() != reasons.ObjectNotFound {
		t.Fatalf("expected OBJECT_NOT_FOUND, got %v", err)
	}
	if len(spy.allTenantQueries()) != beforeQ+1 {
		t.Errorf("post-snapshot bind error Query count = %d, want %d", len(spy.allTenantQueries())-beforeQ, 1)
	}
}

func mustResolveTenant(t *testing.T, l *Processor, typ, id string) tenant.Key {
	t.Helper()
	k, err := l.ResolveTenant(t.Context(), typ, id, dberr.Sprintf("tenant"))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

type steppingStatsClock struct {
	mu      sync.Mutex
	cur     time.Time
	step    time.Duration
	elapsed time.Duration
}

func (c *steppingStatsClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.cur
	c.cur = c.cur.Add(c.step)
	return clock.WallOf(t)
}

func (c *steppingStatsClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := c.elapsed
	c.elapsed += c.step
	return clock.MonoFromElapsed(d)
}

func (c *steppingStatsClock) advance(d time.Duration) {
	c.mu.Lock()
	c.cur = c.cur.Add(d)
	c.elapsed += d
	c.mu.Unlock()
}

type commitHookAdj struct {
	Adjudicator
	onCommit func(ctx context.Context, base Adjudicator, req commitrequest.Request) (commitrequest.Answer, error)
}

func (a *commitHookAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if a.onCommit != nil {
		return a.onCommit(ctx, a.Adjudicator, req)
	}
	return a.Adjudicator.Commit(ctx, req)
}

func TestTenantStatsInteractivePreAdmissionSuppressions(t *testing.T) {
	spy := &spyStatsRecorder{}
	l := newEnv(t, true).startWithStats(t, &fixedClock{t0}, spy)
	batch(t, l,
		step("CREATE TENANT TYPE tk_pa AS STRING"),
		step("CREATE TABLE tpa (tn tk_pa, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	tn := mustResolveTenant(t, l, "public.tk_pa", "fenced-t")
	tok1 := testFenceToken(t, 1)
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		Tenant: tn,
		Steps:  []Step{step("FENCE TENANT")},
		Fence:  tok1,
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatal(err)
	}

	// 1a: Read-only BeginTx rejected with TENANT_FENCED before OnIdle.
	spy.reset()
	err := l.Transaction(t.Context(), Begin{Tenant: tn, ReadOnly: true, Cap: internalcap.MintLoopbackDataTx()}, func(*Interactive) (End, error) {
		t.Fatal("callback must not run on fenced read-only begin")
		return Rollback, nil
	})
	wantReason(t, "1a ro BeginTx fenced", err, reasons.TenantFenced)
	if got := spy.allTenantTxs(); len(got) != 0 {
		t.Errorf("1a leaked tenant txs: %+v", got)
	}

	// 1b: Read-write step-0 SELECT rejected in hooks.Before() with TENANT_FENCED.
	spy.reset()
	err = l.Transaction(t.Context(), Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		_, e := it.Execute(step("SELECT id FROM tpa"))
		return Rollback, e
	})
	wantReason(t, "1b rw step-0 SELECT fenced", err, reasons.TenantFenced)
	if got := spy.allTenantTxs(); len(got) != 0 {
		t.Errorf("1b leaked tenant txs: %+v", got)
	}

	// 1c: Read-write step-0 FENCE TENANT REPLACE rejected in hooks.After(changes).
	spy.reset()
	err = l.Transaction(t.Context(), Begin{Tenant: tn, Fence: tok1, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		_, e := it.Execute(step("FENCE TENANT REPLACE CAST('ffffffff-ffff-7fff-bfff-ffffffffffff' AS UUID)"))
		return Rollback, e
	})
	wantReason(t, "1c rw step-0 REPLACE fenced", err, reasons.TenantFenced)
	if got := spy.allTenantTxs(); len(got) != 0 {
		t.Errorf("1c leaked tenant txs: %+v", got)
	}

	// 1d: Malformed MinWatermark rejected before OnIdle.
	spy.reset()
	err = l.Transaction(t.Context(), Begin{Tenant: tn, Fence: tok1, MinWatermark: "not-a-watermark", Cap: internalcap.MintLoopbackDataTx()}, func(*Interactive) (End, error) {
		t.Fatal("callback must not run on bad min_watermark")
		return Rollback, nil
	})
	if err == nil {
		t.Fatal("1d expected error for malformed MinWatermark")
	}
	if got := spy.allTenantTxs(); len(got) != 0 {
		t.Errorf("1d leaked tenant txs: %+v", got)
	}

	// 1e: BeginTx IDEMPOTENCY_KEY_REUSED rejected before OnIdle.
	tnOpen := mustResolveTenant(t, l, "public.tk_pa", "open-t")
	h1 := sha256.Sum256([]byte("req-a"))
	h2 := sha256.Sum256([]byte("req-b"))
	if _, err := l.ExecuteTx(t.Context(), tnOpen, []Step{step("INSERT INTO tpa (id) VALUES (1)")}, nil, &Idempotency{
		Key:      "pa-key",
		TTL:      time.Hour,
		Hash:     h1,
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}); err != nil {
		t.Fatal(err)
	}
	spy.reset()
	err = l.Transaction(t.Context(), Begin{
		Tenant: tnOpen,
		Key: &InteractiveKey{
			Key:      "pa-key",
			TTL:      time.Hour,
			Hash:     h2,
			Response: func() ([]byte, error) { return []byte("bad"), nil },
			Replay:   func([]byte, logentry.LSN) error { return nil },
		},
		Cap: internalcap.MintLoopbackDataTx(),
	}, func(*Interactive) (End, error) {
		t.Fatal("callback must not run on reused key")
		return Rollback, nil
	})
	wantReason(t, "1e BeginTx reused key", err, reasons.IdempotencyKeyReused)
	if got := spy.allTenantTxs(); len(got) != 0 {
		t.Errorf("1e leaked tenant txs: %+v", got)
	}

	// 1g: Zero-step Commit on fenced tenant (admitDenied) emits 0 tenant txs.
	spy.reset()
	err = l.Transaction(t.Context(), Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(*Interactive) (End, error) {
		return Commit, nil
	})
	wantReason(t, "1g zero-step Commit fenced", err, reasons.TenantFenced)
	if got := spy.allTenantTxs(); len(got) != 0 {
		t.Errorf("1g leaked tenant txs: %+v", got)
	}
}

func TestTenantStatsDroppedTableNotConflict(t *testing.T) {
	spy := &spyStatsRecorder{}
	l := newEnv(t, true).startWithStats(t, &fixedClock{t0}, spy)
	batch(t, l, step("CREATE TABLE td (id INT64, v INT64, PRIMARY KEY (id))"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO td (id, v) VALUES (1, 1)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	spy.reset()
	err := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, e := it.Execute(step("UPDATE td SET v = 2 WHERE id = 1")); e != nil {
			return Rollback, e
		}
		batch(t, l, step("DROP TABLE td"))
		return Commit, nil
	})
	wantReason(t, "concurrent DROP TABLE", err, reasons.ObjectNotFound)
	txs := spy.allTenantTxs()
	if len(txs) != 1 || txs[0].Outcome != TenantTxAborted || txs[0].ConflictCount != 0 {
		t.Fatalf("DROP TABLE tenant tx = %+v, want 1 aborted with ConflictCount=0", txs)
	}
}

func TestTenantStatsBuildAgainRefreshesWriteBytes(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE ba (id INT64, name STRING, PRIMARY KEY (id))"))
	batch(t, l, step("INSERT INTO ba (id, name) VALUES (1, 'a')"))

	tx := begin(t, l)
	runIn(t, tx, step("INSERT INTO ba (id, name) VALUES (2, 'b')"))
	before := tx.Account().Writes()
	calls := 0
	var rebuiltCat, bumpedVer logentry.LSN
	retrySend := func(_ context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
		calls++
		if calls == 1 {
			batch(t, l, step("ALTER TABLE ba ADD COLUMN pad STRING DEFAULT '0123456789abcdef0123456789abcdef0123456789abcdef'"))
			bumpedVer = lastStateOf(t, l).CatalogVersion()
			return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: bumpedVer}, nil
		}
		rebuiltCat = logentry.LSN(req.BaseCatalogVersion)
		return commitrequest.Answer{Kind: commitrequest.Committed, LSN: bumpedVer + 1}, nil
	}
	cr, err := l.commitCatalog(t.Context(), tx, retrySend, commitrequest.DiskFullRejectClient, nil, commitEffects{})
	if err != nil {
		t.Fatalf("commitCatalog after BuildAgain failed: %v", err)
	}
	after := tx.Account().Writes()
	if calls != 2 || rebuiltCat != bumpedVer || after <= before {
		t.Fatalf("BuildAgain calls=%d rebuiltCat=%d bumpedVer=%d writes before=%d after=%d", calls, rebuiltCat, bumpedVer, before, after)
	}
	if cr.writeBytes != uint64(after) {
		t.Fatalf("commitResult.writeBytes = %d, want %d (before=%d)", cr.writeBytes, after, before)
	}
}

func TestTenantStatsQueryValidityRejectionNotRecorded(t *testing.T) {
	spy := &spyStatsRecorder{}
	l := newEnv(t, true).startWithStats(t, &fixedClock{t0}, spy)
	batch(t, l,
		step("CREATE TENANT TYPE qv_t AS STRING"),
		step("CREATE TABLE qv (tn qv_t, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	tn := mustResolveTenant(t, l, "public.qv_t", "org-mode1")
	spy.reset()
	err := l.Query(t.Context(), tn, "SELECT * FROM system.tenant_stats", nil, discardStatsRows{})
	wantReason(t, "Mode-1 system.tenant_stats", err, reasons.InvalidRequest)
	if got := spy.allTenantQueries(); len(got) != 0 {
		t.Fatalf("Mode-1 INVALID_REQUEST leaked tenant queries: %+v", got)
	}
}

func TestTenantStatsFenceBatchIncludesStep0Time(t *testing.T) {
	clk := &steppingStatsClock{cur: t0, step: 500 * time.Microsecond}
	spy := &spyStatsRecorder{}
	l := newEnv(t, true).startWithStats(t, clk, spy)
	batch(t, l, step("CREATE TENANT TYPE fb_t AS STRING"))
	tn := mustResolveTenant(t, l, "public.fb_t", "fb-1")
	spy.reset()
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		Tenant: tn,
		Steps:  []Step{step("FENCE TENANT")},
		Fence:  testFenceToken(t, 1),
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatal(err)
	}
	txs := spy.allTenantTxs()
	if len(txs) != 1 || txs[0].Outcome != TenantTxCommitted || txs[0].ExecutionTimeUs == 0 {
		t.Fatalf("FENCE TENANT batch tenant tx = %+v, want committed with ExecutionTimeUs > 0", txs)
	}
}

func TestTenantStatsInteractiveReplayRetryConflictsAndIdleWait(t *testing.T) {
	clk := &steppingStatsClock{cur: t0, step: 100 * time.Microsecond}
	spy := &spyStatsRecorder{}
	l := newEnv(t, true).startWithStats(t, clk, spy)
	batch(t, l, step("CREATE TABLE rc (id INT64, v INT64, PRIMARY KEY (id))"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO rc (id, v) VALUES (1, 1)")}, nil, nil); err != nil {
		t.Fatal(err)
	}

	// Interactive idempotency replay emits 0 TenantTxSamples.
	hash := sha256.Sum256([]byte("itx-replay"))
	mkKey := func() *InteractiveKey {
		return &InteractiveKey{
			Key:      "itx-k",
			TTL:      time.Hour,
			Hash:     hash,
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte, logentry.LSN) error { return nil },
		}
	}
	if err := l.Transaction(t.Context(), Begin{Key: mkKey(), Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("UPDATE rc SET v = 2 WHERE id = 1")); err != nil {
			return Rollback, err
		}
		return Commit, nil
	}); err != nil {
		t.Fatal(err)
	}
	spy.reset()
	if err := l.Transaction(t.Context(), Begin{Key: mkKey(), Cap: internalcap.MintLoopbackDataTx()}, func(*Interactive) (End, error) {
		t.Fatal("replayed interactive tx must not run callback")
		return Rollback, nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := spy.allTenantTxs(); len(got) != 0 {
		t.Fatalf("interactive idempotency replay leaked tenant txs: %+v", got)
	}

	// Interactive idle-wait exclusion: advancing clock by 10s while idle must NOT enter ExecutionTimeUs.
	spy.reset()
	if err := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("SELECT v FROM rc WHERE id = 1")); err != nil {
			return Rollback, err
		}
		clk.advance(10 * time.Second)
		if _, err := it.Execute(step("UPDATE rc SET v = 3 WHERE id = 1")); err != nil {
			return Rollback, err
		}
		return Commit, nil
	}); err != nil {
		t.Fatal(err)
	}
	txs := spy.allTenantTxs()
	if len(txs) != 1 || txs[0].Outcome != TenantTxCommitted || txs[0].ExecutionTimeUs == 0 || txs[0].ExecutionTimeUs >= uint64(time.Second.Microseconds()) {
		t.Fatalf("interactive idle-wait tenant tx = %+v, want committed with 0 < ExecutionTimeUs < 1s", txs)
	}

	// ExecuteTx auto-retry intermediate conflict: commits with ConflictCount=1,
	// accumulated ExecutionTimeUs, and preserves FIRST attempt's SnapshotOrigin.LSN.
	baseAdj := l.adj
	attempt := 0
	var winnerLSN logentry.LSN
	l.adj = &commitHookAdj{
		Adjudicator: baseAdj,
		onCommit: func(ctx context.Context, base Adjudicator, req commitrequest.Request) (commitrequest.Answer, error) {
			if attempt == 0 {
				attempt++
				prevStats := l.stats
				l.adj = base
				l.stats = nil
				if _, err := l.ExecuteTx(ctx, tenant.Key{}, []Step{step("UPDATE rc SET v = 50 WHERE id = 1")}, nil, nil); err != nil {
					l.stats = prevStats
					return commitrequest.Answer{}, err
				}
				l.stats = prevStats
				winnerLSN = lastStateOf(t, l).LSN()
				l.adj = &commitHookAdj{Adjudicator: base}
			}
			return base.Commit(ctx, req)
		},
	}
	firstSnap := lastStateOf(t, l).LSN()
	spy.reset()
	_, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("UPDATE rc SET v = 51 WHERE id = 1")}, nil, nil)
	l.adj = baseAdj
	if err != nil {
		t.Fatalf("intermediate retry ExecuteTx failed: %v", err)
	}
	txs = spy.allTenantTxs()
	if len(txs) != 1 || txs[0].Outcome != TenantTxCommitted || txs[0].ConflictCount != 1 || txs[0].ExecutionTimeUs == 0 {
		t.Fatalf("intermediate retry tenant tx = %+v, want committed conflict=1 exec>0", txs)
	}
	if winnerLSN <= firstSnap || txs[0].Origin.LSN != firstSnap {
		t.Fatalf("retry Origin.LSN = %d, want first attempt snapshot %d (winnerLSN=%d)", txs[0].Origin.LSN, firstSnap, winnerLSN)
	}

	// ExecuteTx auto-retry exhaustion: 3 conflicting runs with last run >= shortBatch
	// fails with TX_CONFLICT and emits Committed=false, ConflictCount>=3.
	conflicts := 0
	var hook *commitHookAdj
	hook = &commitHookAdj{
		Adjudicator: baseAdj,
		onCommit: func(ctx context.Context, base Adjudicator, req commitrequest.Request) (commitrequest.Answer, error) {
			conflicts++
			prevStats := l.stats
			l.adj = base
			l.stats = nil
			if _, err := l.ExecuteTx(ctx, tenant.Key{}, []Step{step("UPDATE rc SET v = v + 1 WHERE id = 1")}, nil, nil); err != nil {
				l.stats = prevStats
				return commitrequest.Answer{}, err
			}
			l.stats = prevStats
			if conflicts == concurrentRuns-1 {
				clk.mu.Lock()
				clk.step = shortBatch + time.Millisecond
				clk.mu.Unlock()
			}
			l.adj = hook
			return base.Commit(ctx, req)
		},
	}
	l.adj = hook
	spy.reset()
	_, err = l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("UPDATE rc SET v = 99 WHERE id = 1")}, nil, nil)
	l.adj = baseAdj
	clk.mu.Lock()
	clk.step = 100 * time.Microsecond
	clk.mu.Unlock()
	wantReason(t, "retry exhaustion ExecuteTx", err, reasons.TxConflict)
	txs = spy.allTenantTxs()
	if len(txs) != 1 || txs[0].Outcome != TenantTxAborted || txs[0].ConflictCount < 3 {
		t.Fatalf("retry exhaustion tenant tx = %+v, want aborted with ConflictCount>=3", txs)
	}
}

// A step 0 that is refused is not counted, so a role cannot fill the rows of
// tenant_stats with tenant IDs that it makes up.
func TestTenantStatsInteractiveRefusedFirstStepNotRecorded(t *testing.T) {
	f := newFenceTest(t)
	batch(t, f.l, step("CREATE ROLE nobody"), step("GRANT ANY TENANT ON TENANT TYPE tk_string TO nobody"))
	_, lp := mintNamedToken(t, f.l, "nobody", "tok_nobody", 77)
	fake := mustResolveTenant(t, f.l, "public.tk_string", "fake-tenant")
	dc, err := auth.AuthorizeDataTx(lp, fake)
	if err != nil {
		t.Fatal(err)
	}
	spy := &spyStatsRecorder{}
	f.l.stats = spy
	insert := func(b Begin) error {
		return f.l.Transaction(t.Context(), b, func(it *Interactive) (End, error) {
			_, err := it.Execute(step("INSERT INTO r (k) VALUES (1)"))
			return Rollback, err
		})
	}

	wantReason(t, "step 0 without the privilege", insert(Begin{Tenant: fake, Cap: dc}), reasons.PermissionDenied)
	if got := spy.allTenantTxs(); len(got) != 0 {
		t.Errorf("a refused privilege check of step 0 recorded %+v", got)
	}

	// The check of the TTL of a new idempotency key refuses step 0 too.
	f.l.diskFull = func() bool { return true }
	err = insert(Begin{Tenant: f.tn, Cap: internalcap.MintLoopbackDataTx(), Key: &InteractiveKey{
		Key:      "long-ttl",
		TTL:      48 * time.Hour,
		Response: func() ([]byte, error) { return nil, nil },
		Replay:   func([]byte, logentry.LSN) error { return nil },
	}})
	wantReason(t, "step 0 with a long TTL on a full disk", err, reasons.DiskFull)
	if got := spy.allTenantTxs(); len(got) != 0 {
		t.Errorf("a refused admission of step 0 recorded %+v", got)
	}
}

// A run of a batch that conflicted can find a record of its idempotency key,
// which another leader wrote between its two runs.
func TestTenantStatsRetryThatFindsARecord(t *testing.T) {
	none := func(*testing.T) fencetoken.Digest { return fencetoken.Digest{} }
	token := func(t *testing.T) fencetoken.Digest { return testFenceToken(t, 1) }
	insert := []Step{step("INSERT INTO r (k) VALUES (1)")}
	cross := []Step{step("INSERT INTO x (k) VALUES (1)")}
	fenced := []Step{step("FENCE TENANT"), step("INSERT INTO r (k) VALUES (1)")}
	unfenced := []Step{step("FENCE TENANT"), step("UNFENCE TENANT")}
	for _, tc := range []struct {
		name          string
		tenant        string
		token         func(*testing.T) fencetoken.Digest
		steps, record []Step
		recordHash    byte
		// reason is the error of the batch, or none when it replays.
		reason opt.Val[reasons.Error]
	}{
		{name: "replay", tenant: "a", token: none, steps: insert, record: insert, recordHash: 1},
		{name: "key reused without a tenant", token: none, steps: cross, record: cross, recordHash: 2, reason: opt.Some(reasons.IdempotencyKeyReused)},
		{name: "key reused", tenant: "a", token: none, steps: insert, record: insert, recordHash: 2, reason: opt.Some(reasons.IdempotencyKeyReused)},
		{name: "key reused past the fence", tenant: "a", token: token, steps: fenced, record: unfenced, recordHash: 2, reason: opt.Some(reasons.IdempotencyKeyReused)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, true)
			spy := &spyStatsRecorder{}
			l := e.startWithStats(t, &fixedClock{t0}, spy)
			batch(t, l,
				step("CREATE TENANT TYPE tk_string AS STRING"),
				step("CREATE TABLE r (tn tk_string, k INT64, PRIMARY KEY (k)) TENANT KEY (tn)"),
				step("CREATE TABLE x (k INT64, PRIMARY KEY (k))"),
			)
			var tn tenant.Key
			if tc.tenant != "" {
				tn = mustResolveTenant(t, l, "public.tk_string", tc.tenant)
			}
			other := e.start(t, &fixedClock{t0})
			send := func(p *Processor, steps []Step, hash byte) error {
				_, _, err := p.ExecuteBatch(t.Context(), Batch{
					Tenant: tn, Steps: steps, Fence: tc.token(t), Auth: DataBatch(internalcap.MintLoopbackDataTx()),
					Key: &Idempotency{
						Key: "k", TTL: time.Hour, Hash: [sha256.Size]byte{hash},
						Response: func() ([]byte, error) { return []byte("ok"), nil },
						Replay:   func([]byte) error { return nil },
					},
				})
				return err
			}
			sent := false
			l.adj = &commitHookAdj{Adjudicator: l.adj, onCommit: func(ctx context.Context, base Adjudicator, req commitrequest.Request) (commitrequest.Answer, error) {
				if sent {
					return base.Commit(ctx, req)
				}
				sent = true
				if err := send(other, tc.record, tc.recordHash); err != nil {
					return commitrequest.Answer{}, err
				}
				return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict, LSN: lastStateOf(t, other).LSN(), Read: -1}, nil
			}}
			spy.reset()

			err := send(l, tc.steps, 1)
			got := spy.allTenantTxs()
			want, fails := tc.reason.Get()
			if !fails {
				if err != nil {
					t.Fatal(err)
				}
				if len(got) != 0 {
					t.Errorf("a replay on a retry recorded %+v", got)
				}
				return
			}
			wantReason(t, tc.name, err, want)
			if len(got) != 1 || got[0].Outcome != TenantTxAborted || got[0].ConflictCount != 1 {
				t.Errorf("tenant txs = %+v, want 1 aborted with ConflictCount 1", got)
			}
		})
	}
}
