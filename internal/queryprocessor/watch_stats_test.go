package queryprocessor

import (
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestRunWatchStatsHandoffRetryAndReopen(t *testing.T) {
	t.Run("paginated_watch_fields_and_phase2_isolation", func(t *testing.T) {
		e := newEnv(t, true)
		spy := &spyStatsRecorder{}
		p := e.startWithStats(t, &fixedClock{t0}, spy)
		batch(t, p, step("CREATE TABLE items (id INT64, note STRING, PRIMARY KEY (id))"))
		batch(t, p, step("INSERT INTO items (id, note) VALUES (1, 'alpha'), (2, 'beta')"))
		spy.reset()

		var sawZeroInFlight bool
		wreg := newFakeWatchRegistry(p)
		wreg.onRegister = func(spec WatchSpec, h *fakeWatchHandle) {
			sawZeroInFlight = p.inFlight.Len() == 0
			h.onPromote = func() {
				h.wakeCh <- WatchWakeEvent{
					Outcome: WatchOutcomeChanged{},
					Pos:     WatchPos{LSN: 5, CatalogVersion: 1, ShardMapEpoch: p.router.ShardMapEpoch()},
				}
			}
		}
		p.router = newWatchRouterWrapper(p.router, wreg)

		wantTag, err := ids.ParseTag("watch.paged")
		if err != nil {
			t.Fatal(err)
		}
		var frames []WatchFrame
		err = RunWatch(WithRequestTag(t.Context(), opt.Some(wantTag)), p, nil, WatchRequest{
			SQL:           "SELECT id, upper(note) FROM items ORDER BY note, id",
			PageSize:      1,
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopLiveAuth,
			Send: func(f WatchFrame) error {
				frames = append(frames, f)
				return nil
			},
		})
		if err != nil {
			t.Fatalf("RunWatch: %v", err)
		}
		if !sawZeroInFlight {
			t.Fatalf("inFlight handle was still active when RegisterProvisional ran")
		}
		if len(frames) != 2 || frames[0].State != WatchStateWatching || frames[1].State != WatchStateChanged {
			t.Fatalf("frames = %+v, want [WATCHING, CHANGED]", frames)
		}
		if len(spy.allTenantQueries()) != 0 {
			t.Fatalf("Watch Phase 1 must never call RecordTenantQuery, got %+v", spy.allTenantQueries())
		}
		stmts := spy.all()
		if len(stmts) != 1 {
			t.Fatalf("statement_stats count = %d, want 1: %+v", len(stmts), stmts)
		}
		s := stmts[0]
		if got, ok := s.Tag.Get(); !ok || got != wantTag {
			t.Fatalf("sample tag = (%v, %t), want (%v, true)", got, ok, wantTag)
		}
		if s.GRPCCode != 0 || s.Reason.IsSome() {
			t.Fatalf("sample code/reason = (%d, %+v), want OK and None", s.GRPCCode, s.Reason)
		}
		if s.MatchedCount != 0 || s.ChangedCount != 0 || s.RowErrorCount != 0 || s.MaxWriteBytes != 0 || s.MaxReadRecordBytes != 0 {
			t.Fatalf("unexpected non-zero write/row counters in Watch sample: %+v", s)
		}
		if s.MaxValueBytes == 0 || s.MaxMemoryBytes == 0 || s.MaxScanBytes == 0 || s.MaxPageOrderKeyBytes == 0 {
			t.Fatalf("expected non-zero Phase 1 value/memory/scan/order_key peaks, got %+v", s)
		}
		tw := spy.allWatchPhase1Tenants()
		if len(tw) != 1 {
			t.Fatalf("WatchPhase1TenantSample count = %d, want 1: %+v", len(tw), tw)
		}
		if tw[0].Tenant != keyspace.NoTenant() || tw[0].ScanBytes == 0 {
			t.Fatalf("unexpected Global WatchPhase1TenantSample: %+v", tw[0])
		}
	})

	t.Run("history_trimmed_retry_closes_inflight_and_records_each_attempt", func(t *testing.T) {
		e := newEnv(t, true)
		spy := &spyStatsRecorder{}
		p := e.startWithStats(t, &fixedClock{t0}, spy)
		batch(t, p, step("CREATE TABLE items (id INT64, PRIMARY KEY (id))"))
		batch(t, p, step("INSERT INTO items (id) VALUES (1)"))
		spy.reset()

		var (
			regCalls int
			firstID  ids.WatchID
			secondID ids.WatchID
		)
		wreg := newFakeWatchRegistry(p)
		wreg.checkLocal = func(_ ids.ShardID, _ logentry.LSN, reads []commitrequest.Range) WatchHistoryResult {
			if regCalls == 1 && len(reads) > 0 {
				return WatchHistoryTrimmed
			}
			return WatchHistoryClean
		}
		wreg.onRegister = func(spec WatchSpec, h *fakeWatchHandle) {
			if p.inFlight.Len() != 0 {
				t.Errorf("attempt %d: inFlight.Len() = %d during RegisterProvisional, want 0", regCalls+1, p.inFlight.Len())
			}
			regCalls++
			if regCalls == 1 {
				firstID = spec.ID
			} else {
				secondID = spec.ID
				h.onPromote = func() {
					h.wakeCh <- WatchWakeEvent{
						Outcome: WatchOutcomeKilled{},
						Pos:     WatchPos{LSN: 5, CatalogVersion: 1, ShardMapEpoch: p.router.ShardMapEpoch()},
					}
				}
			}
		}
		p.router = newWatchRouterWrapper(p.router, wreg)

		wantTag, _ := ids.ParseTag("watch.retry")
		err := RunWatch(WithRequestTag(t.Context(), opt.Some(wantTag)), p, nil, WatchRequest{
			SQL:           "SELECT id FROM items",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopLiveAuth,
			Send:          func(WatchFrame) error { return nil },
		})
		wantReason(t, "Watch killed in Phase 2", err, reasons.QueryKilled)
		if regCalls != 2 || firstID == (ids.WatchID{}) || firstID != secondID {
			t.Fatalf("retry regCalls=%d firstID=%s secondID=%s, want 2 calls with identical non-zero WatchID", regCalls, firstID, secondID)
		}
		stmts := spy.all()
		if len(stmts) != 2 {
			t.Fatalf("statement_stats count across retry = %d, want 2: %+v", len(stmts), stmts)
		}
		for i, s := range stmts {
			if s.GRPCCode != 0 || s.Reason.IsSome() {
				t.Errorf("attempt %d sample = (%d, %+v), want OK and None (Phase 2 KILL WATCH must not overwrite)", i, s.GRPCCode, s.Reason)
			}
			if s.MaxScanBytes != 0 || s.MaxPageOrderKeyBytes != 0 {
				t.Errorf("unpaginated Watch attempt %d had non-zero page peaks: %+v", i, s)
			}
		}
		if len(spy.allWatchPhase1Tenants()) != 2 || len(spy.allTenantQueries()) != 0 {
			t.Fatalf("tenant samples across retry: watch=%d query=%d, want 2 and 0", len(spy.allWatchPhase1Tenants()), len(spy.allTenantQueries()))
		}
	})

	t.Run("after_watermark_reopen_records_once_and_invalid_rejected_zero", func(t *testing.T) {
		gProc, tProc, router := startTwoShards(t, twoShards{})
		ta, ok := tProc.sharedRefs.TenantAccess()
		if !ok {
			t.Fatal("expected tenant shard access")
		}
		lref := &laggingRef{base: ta.Ref()}
		role, err := sharedrefs.TenantShard(sharedrefs.TenantAccess{
			ShardID: ta.ShardID,
			Barrier: ta.Barrier,
			Ref:     lref,
		})
		if err != nil {
			t.Fatal(err)
		}
		tProc.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
			Role:              role,
			Snapshots:         tProc.snapshots,
			Catalogs:          tProc.catalogs,
			Now:               tProc.now,
			MonoNow:           tProc.monoNow,
			ReadLSN:           tProc.readLSN,
			ConfirmedSnapshot: tProc.confirmedSnapshot,
			SnapshotAt:        tProc.snapshot,
			CatchUpCatalog:    router.CatchUpCatalog,
			MinCatalogVersion: minCatalogVersion,
		})
		spy := &spyStatsRecorder{}
		tProc.stats = spy
		wreg := newFakeWatchRegistry(tProc)
		wreg.onRegister = func(_ WatchSpec, h *fakeWatchHandle) {
			h.onPromote = func() {
				h.wakeCh <- WatchWakeEvent{
					Outcome: WatchOutcomeClosed{},
					Pos:     WatchPos{LSN: 1, CatalogVersion: 1, ShardMapEpoch: router.ShardMapEpoch()},
				}
			}
		}
		tProc.router = newWatchRouterWrapper(tProc.router, wreg)

		tn, err := tkString(tProc, "wpreopen")
		if err != nil {
			t.Fatal(err)
		}
		lsn1, err := gProc.readLSN(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		oldView, err := gProc.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = oldView.Close() }()

		_, roMeta, err := tProc.ExecuteBatch(t.Context(), Batch{
			Tenant:   tn,
			Steps:    []Step{step("SELECT lim FROM plans WHERE id = 1")},
			ReadOnly: true,
			Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := executeTx(gProc, t.Context(), tenant.Key{}, []Step{step("INSERT INTO plans (id, lim) VALUES (2, 99)")}, nil, nil); err != nil {
			t.Fatal(err)
		}
		lsn2, err := gProc.readLSN(t.Context())
		if err != nil || lsn2 <= lsn1 {
			t.Fatalf("lsn2=%d lsn1=%d err=%v", lsn2, lsn1, err)
		}
		tok := decodeWM(t, roMeta.Watermark)
		tok.Pos.RefLSN = opt.Some(lsn2)
		wm := encodeWM(t, tok)

		spy.reset()
		lref.resetCounts()
		lref.arm(oldView, lsn1, lsn2)
		err = RunWatch(t.Context(), tProc, nil, WatchRequest{
			Tenant:         tn,
			SQL:            "SELECT lim FROM plans WHERE id = 2",
			AfterWatermark: wm,
			Cap:            internalcap.MintLoopbackQuery(),
			CheckLiveAuth:  noopLiveAuth,
			Send:           func(WatchFrame) error { return nil },
		})
		wantReason(t, "Watch closed in Phase 2", err, reasons.LeaderUnavailable)
		if _, _, waits := lref.counts(); len(waits) == 0 || waits[0] < lsn2 {
			t.Fatalf("Watch did not reopen for RefLSN >= %d: waits=%v", lsn2, waits)
		}
		if got := spy.all(); len(got) != 1 || got[0].GRPCCode != 0 {
			t.Fatalf("reopened Watch statement_stats = %+v, want 1 OK sample", got)
		}
		tw := spy.allWatchPhase1Tenants()
		if len(tw) != 1 || tw[0].ScanBytes == 0 {
			t.Fatalf("reopened Watch tenant samples = %+v, want 1 sample with ScanBytes > 0", tw)
		}
		if len(spy.allTenantQueries()) != 0 {
			t.Fatalf("reopened Watch called RecordTenantQuery: %+v", spy.allTenantQueries())
		}

		// Invalid after_watermark and syntax error emit zero samples.
		spy.reset()
		wantReason(t, "bad after_watermark", RunWatch(t.Context(), tProc, nil, WatchRequest{
			Tenant:         tn,
			SQL:            "SELECT lim FROM plans WHERE id = 2",
			AfterWatermark: "invalid",
			Cap:            internalcap.MintLoopbackQuery(),
			CheckLiveAuth:  noopLiveAuth,
			Send:           func(WatchFrame) error { return nil },
		}), reasons.InvalidValue)
		wantReason(t, "syntax error", RunWatch(t.Context(), tProc, nil, WatchRequest{
			Tenant:        tn,
			SQL:           "SELEC BROKEN",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopLiveAuth,
			Send:          func(WatchFrame) error { return nil },
		}), reasons.SqlSyntax)
		if len(spy.all()) != 0 || len(spy.allWatchPhase1Tenants()) != 0 {
			t.Fatalf("rejected Watch emitted samples: stmts=%+v tenants=%+v", spy.all(), spy.allWatchPhase1Tenants())
		}

		// Non-watchable query emits statement_stats INVALID_REQUEST and zero tenant_stats.
		spy.reset()
		wantReason(t, "non-watchable NOW()", RunWatch(t.Context(), tProc, nil, WatchRequest{
			Tenant:        tn,
			SQL:           "SELECT NOW()",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopLiveAuth,
			Send:          func(WatchFrame) error { return nil },
		}), reasons.InvalidRequest)
		stmts := spy.all()
		if len(stmts) != 1 || stmts[0].GRPCCode != uint32(connect.CodeInvalidArgument) || stmts[0].Reason != opt.Some(reasons.InvalidRequest.Reason()) {
			t.Fatalf("non-watchable statement_stats = %+v, want 1 INVALID_REQUEST", stmts)
		}
		if len(spy.allWatchPhase1Tenants()) != 0 {
			t.Fatalf("non-watchable Watch emitted tenant_stats: %+v", spy.allWatchPhase1Tenants())
		}
		if tProc.inFlight.Len() != 0 {
			t.Fatalf("inFlight leaked %d entries", tProc.inFlight.Len())
		}
	})

	t.Run("phase1_duration_excludes_phase2_wait", func(t *testing.T) {
		e := newEnv(t, true)
		clk := &stepClock{now: t0, step: 5 * time.Millisecond}
		spy := &spyStatsRecorder{}
		p := e.startWithStats(t, clk, spy)
		batch(t, p, step("CREATE TABLE items (id INT64, PRIMARY KEY (id))"))
		batch(t, p, step("INSERT INTO items (id) VALUES (1)"))
		spy.reset()

		wreg := newFakeWatchRegistry(p)
		wreg.onRegister = func(_ WatchSpec, h *fakeWatchHandle) {
			h.onPromote = func() {
				clk.now = clk.now.Add(10 * time.Second)
				h.wakeCh <- WatchWakeEvent{
					Outcome: WatchOutcomeChanged{},
					Pos:     WatchPos{LSN: 5, CatalogVersion: 1, ShardMapEpoch: p.router.ShardMapEpoch()},
				}
			}
		}
		p.router = newWatchRouterWrapper(p.router, wreg)

		err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:           "SELECT id FROM items",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopLiveAuth,
			Send:          func(WatchFrame) error { return nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		stmts := spy.all()
		if len(stmts) != 1 || stmts[0].DurationUs == 0 || stmts[0].DurationUs >= uint64((10*time.Second).Microseconds()) {
			t.Fatalf("DurationUs = %+v, want > 0 and < 10s", stmts)
		}
		tw := spy.allWatchPhase1Tenants()
		if len(tw) != 1 || tw[0].ExecutionTimeUs == 0 || tw[0].ExecutionTimeUs >= uint64((10*time.Second).Microseconds()) {
			t.Fatalf("WatchPhase1TenantSample = %+v, want 1 sample with 0 < ExecutionTimeUs < 10s", tw)
		}
	})

	t.Run("stage1_catalog_changed_accounting", func(t *testing.T) {
		e := newEnv(t, true)
		spy := &spyStatsRecorder{}
		p := e.startWithStats(t, &fixedClock{t0}, spy)
		batch(t, p, step("CREATE TABLE gone (id INT64, PRIMARY KEY (id))"))
		afterWM := queryWatermarkOf(t, p, tenant.Key{}, "SELECT id FROM gone")
		batch(t, p, step("DROP TABLE gone"))

		wreg := newFakeWatchRegistry(p)
		p.router = newWatchRouterWrapper(p.router, wreg)

		// (a) Valid watchable query on dropped table records 1 OK StatementSample,
		// 1 WatchPhase1TenantSample with ScanBytes == 0, and leaks no inFlight entry.
		spy.reset()
		var frames []WatchFrame
		err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:            "SELECT id FROM gone",
			AfterWatermark: afterWM,
			Cap:            internalcap.MintLoopbackQuery(),
			CheckLiveAuth:  noopLiveAuth,
			Send:           func(fr WatchFrame) error { frames = append(frames, fr); return nil },
		})
		if err != nil {
			t.Fatalf("Stage-1 watchable dropped table RunWatch: %v", err)
		}
		if len(frames) != 1 || frames[0].State != WatchStateChanged {
			t.Fatalf("frames = %+v, want single WATCH_STATE_CHANGED", frames)
		}
		stmts := spy.all()
		if len(stmts) != 1 || stmts[0].GRPCCode != 0 || stmts[0].Reason.IsSome() {
			t.Fatalf("Stage-1 OK statement_stats = %+v, want 1 OK sample", stmts)
		}
		tw := spy.allWatchPhase1Tenants()
		if len(tw) != 1 || tw[0].Tenant != keyspace.NoTenant() || tw[0].ScanBytes != 0 {
			t.Fatalf("Stage-1 OK WatchPhase1TenantSample = %+v, want 1 Global sample with ScanBytes == 0", tw)
		}
		if len(spy.allTenantQueries()) != 0 {
			t.Fatalf("Stage-1 OK called RecordTenantQuery: %+v", spy.allTenantQueries())
		}
		if p.inFlight.Len() != 0 {
			t.Fatalf("inFlight leaked %d entries after Stage-1 OK", p.inFlight.Len())
		}

		// (b) Raw non-watchable query on dropped table records 1 INVALID_REQUEST
		// StatementSample and 0 WatchPhase1TenantSamples.
		spy.reset()
		err = RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:            "SELECT NOW() FROM gone",
			AfterWatermark: afterWM,
			Cap:            internalcap.MintLoopbackQuery(),
			CheckLiveAuth:  noopLiveAuth,
			Send:           func(WatchFrame) error { return nil },
		})
		wantReason(t, "Stage-1 raw non-watchable NOW()", err, reasons.InvalidRequest)
		stmts = spy.all()
		if len(stmts) != 1 || stmts[0].GRPCCode != uint32(connect.CodeInvalidArgument) || stmts[0].Reason != opt.Some(reasons.InvalidRequest.Reason()) {
			t.Fatalf("Stage-1 non-watchable statement_stats = %+v, want 1 INVALID_REQUEST", stmts)
		}
		if len(spy.allWatchPhase1Tenants()) != 0 {
			t.Fatalf("Stage-1 non-watchable emitted WatchPhase1TenantSample: %+v", spy.allWatchPhase1Tenants())
		}
		if len(spy.allTenantQueries()) != 0 {
			t.Fatalf("Stage-1 non-watchable called RecordTenantQuery: %+v", spy.allTenantQueries())
		}
		if p.inFlight.Len() != 0 {
			t.Fatalf("inFlight leaked %d entries after Stage-1 non-watchable", p.inFlight.Len())
		}
	})

	t.Run("watch_errors_check_no_leak", func(t *testing.T) {
		e := newEnv(t, true)
		spy := &spyStatsRecorder{}
		p := e.startWithStats(t, &fixedClock{t0}, spy)
		p.router = newWatchRouterWrapper(p.router, newFakeWatchRegistry(p))
		err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:           "SELECT id FROM no_such_table",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopLiveAuth,
			Send:          func(WatchFrame) error { return nil },
		})
		wantReason(t, "missing table", err, reasons.ObjectNotFound)
		if p.inFlight.Len() != 0 {
			t.Fatalf("inFlight leaked %d entries after error", p.inFlight.Len())
		}
	})
}

type stepClock struct {
	now     time.Time
	step    time.Duration
	elapsed time.Duration
}

func (c *stepClock) WallNow() clock.Wall {
	t := c.now
	c.now = c.now.Add(c.step)
	return clock.WallOf(t)
}

func (c *stepClock) MonoNow() clock.Mono {
	d := c.elapsed
	c.elapsed += c.step
	return clock.MonoFromElapsed(d)
}

func (c *stepClock) Since(t time.Time) time.Duration { return c.WallNow().Time().Sub(t) }
