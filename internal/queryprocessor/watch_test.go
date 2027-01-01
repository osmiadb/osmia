package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/format/watermark"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type fakeWatchHandle struct {
	id           ids.WatchID
	reg          *fakeWatchRegistry
	wakeCh       chan WatchWakeEvent
	promoted     atomic.Bool
	promoteCalls atomic.Int64
	closed       atomic.Bool
	onPromote    func()
	onWait       func()
}

func (h *fakeWatchHandle) ID() ids.WatchID { return h.id }

func (h *fakeWatchHandle) Promote() bool {
	if h.closed.Load() {
		return false
	}
	if !h.promoted.CompareAndSwap(false, true) {
		return false
	}
	h.promoteCalls.Add(1)
	if h.onPromote != nil {
		h.onPromote()
	}
	return true
}

func (h *fakeWatchHandle) Close() {
	h.closed.Store(true)
	h.promoted.Store(false)
}

func (h *fakeWatchHandle) TryWake() (WatchWakeEvent, bool) {
	select {
	case ev := <-h.wakeCh:
		return ev, true
	default:
		return WatchWakeEvent{}, false
	}
}

func noopLiveAuth() (opt.Val[auth.LivePrincipal], error) {
	return opt.None[auth.LivePrincipal](), nil
}

func (h *fakeWatchHandle) Wait(ctx context.Context, hb <-chan time.Time) WatchWaitResult {
	if h.onWait != nil {
		h.onWait()
	}
	return WaitWatchChannels(ctx, h.wakeCh, hb, func(ev WatchWakeEvent) WatchWakeEvent { return ev })
}

type recordedWatchEvent struct {
	shardID ids.ShardID
	outcome WatchOutcome
}

type fakeWatchRegistry struct {
	mu              sync.Mutex
	reserved        int
	maxReserved     int
	reserveErr      error
	registerPos     func(WatchPos) WatchPos
	onRegister      func(WatchSpec, *fakeWatchHandle)
	onPromote       func(*fakeWatchHandle)
	checkLocal      func(ids.ShardID, logentry.LSN, []commitrequest.Range) WatchHistoryResult
	checkRef        func(logentry.LSN, []commitrequest.Range) WatchHistoryResult
	localCalls      int
	refCalls        int
	events          []recordedWatchEvent
	killedIDs       []ids.WatchID
	killFn          func(ids.WatchID) bool
	lastSpec        WatchSpec
	lastHandle      *fakeWatchHandle
	registerCalls   int
	slotsAtRegister int
	viewsAtRegister int
	querySlots      *atomic.Int64
	procForCheck    *Processor
}

func newFakeWatchRegistry(p *Processor) *fakeWatchRegistry {
	return &fakeWatchRegistry{procForCheck: p}
}

func (r *fakeWatchRegistry) ReserveSlot() (func(), error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.reserveErr != nil {
		return nil, r.reserveErr
	}
	r.reserved++
	if r.reserved > r.maxReserved {
		r.maxReserved = r.reserved
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			r.mu.Lock()
			r.reserved--
			r.mu.Unlock()
		})
	}, nil
}

func (r *fakeWatchRegistry) RegisterProvisional(_ context.Context, spec WatchSpec) (WatchHandle, WatchPos, error) {
	r.mu.Lock()
	r.registerCalls++
	r.lastSpec = spec
	if r.querySlots != nil {
		r.slotsAtRegister = int(r.querySlots.Load())
	}
	if r.procForCheck != nil {
		r.viewsAtRegister = r.procForCheck.Snapshots().Len()
	}
	pos := spec.BasePos
	if r.registerPos != nil {
		pos = r.registerPos(spec.BasePos)
	}
	h := &fakeWatchHandle{
		id:     spec.ID,
		reg:    r,
		wakeCh: make(chan WatchWakeEvent, 1),
	}
	if r.onPromote != nil {
		fn := r.onPromote
		h.onPromote = func() { fn(h) }
	}
	r.lastHandle = h
	onReg := r.onRegister
	r.mu.Unlock()
	if onReg != nil {
		onReg(spec, h)
	}
	return h, pos, nil
}

func (r *fakeWatchRegistry) CheckLocalHistory(shardID ids.ShardID, baseLSN logentry.LSN, reads []commitrequest.Range) WatchHistoryResult {
	r.mu.Lock()
	r.localCalls++
	fn := r.checkLocal
	r.mu.Unlock()
	if fn != nil {
		return fn(shardID, baseLSN, reads)
	}
	return WatchHistoryClean
}

func (r *fakeWatchRegistry) CheckRefHistory(baseRefLSN logentry.LSN, reads []commitrequest.Range) WatchHistoryResult {
	r.mu.Lock()
	r.refCalls++
	fn := r.checkRef
	r.mu.Unlock()
	if fn != nil {
		return fn(baseRefLSN, reads)
	}
	return WatchHistoryClean
}

func (r *fakeWatchRegistry) RecordEvent(shardID ids.ShardID, outcome WatchOutcome) {
	r.mu.Lock()
	r.events = append(r.events, recordedWatchEvent{shardID: shardID, outcome: outcome})
	r.mu.Unlock()
}

func (r *fakeWatchRegistry) Kill(id ids.WatchID) bool {
	r.mu.Lock()
	r.killedIDs = append(r.killedIDs, id)
	fn := r.killFn
	r.mu.Unlock()
	if fn != nil {
		return fn(id)
	}
	return false
}

type watchRouterWrapper struct {
	ShardRouter
	reg      WatchRegistry
	epoch    atomic.Uint64
	identity opt.Val[stamp.Identity]
}

func newWatchRouterWrapper(base ShardRouter, reg WatchRegistry) *watchRouterWrapper {
	ident := opt.None[stamp.Identity]()
	if dh, ok := base.DatabaseHistory().Get(); ok {
		id, err := randomStampIdentity(dh)
		if err != nil {
			panic(err)
		}
		ident = opt.Some(id)
	}
	w := &watchRouterWrapper{ShardRouter: base, reg: reg, identity: ident}
	w.epoch.Store(uint64(base.ShardMapEpoch()))
	return w
}

func (w *watchRouterWrapper) Watches() (WatchRegistry, bool) { return w.reg, w.reg != nil }
func (w *watchRouterWrapper) ShardMapEpoch() ids.ShardMapEpoch {
	return ids.ShardMapEpoch(w.epoch.Load())
}
func (w *watchRouterWrapper) DatabaseHistory() opt.Val[ids.DatabaseHistory] {
	return identityHistory(w.identity)
}
func (w *watchRouterWrapper) SignStamp(st ids.Stamp) (string, error) {
	return signStampWith(w.identity, st)
}
func (w *watchRouterWrapper) VerifyStamp(p stamp.Parsed) (ids.Stamp, error) {
	return verifyStampWith(w.identity, p)
}

func readAuthSnapshot(t *testing.T, p *Processor) authz.Snapshot {
	t.Helper()
	s, err := p.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := s.Catalog().Auth(s.Scan)
	if cerr := s.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if err != nil {
		t.Fatal(err)
	}
	return snap.WithAuthEnabled(true)
}

func queryWatermarkOf(t *testing.T, p *Processor, tn tenant.Key, sql string) string {
	t.Helper()
	var wm string
	ctx := WithWatermarkReport(t.Context(), func(w string) { wm = w })
	if err := p.Query(ctx, tn, sql, nil, watchDiscardRows{}); err != nil {
		t.Fatalf("Query(%q): %v", sql, err)
	}
	if wm == "" {
		t.Fatalf("Query(%q) returned empty watermark", sql)
	}
	return wm
}

func TestRunWatchPhase1ReleasesSlotAndViewAndEmits30sHeartbeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p, step("CREATE TABLE items (id INT64, v INT64, PRIMARY KEY (id))"))
		batch(t, p, step("INSERT INTO items (id, v) VALUES (1, 10)"))

		var querySlots atomic.Int64
		p.slots = slotgate.New(func(k slotgate.Kind, n int) {
			if k == slotgate.KindQuery {
				querySlots.Store(int64(n))
			}
		})
		wreg := newFakeWatchRegistry(p)
		wreg.querySlots = &querySlots
		p.router = newWatchRouterWrapper(p.router, wreg)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var (
			mu     sync.Mutex
			frames []WatchFrame
		)
		sentWatch := make(chan struct{})
		sentHB1 := make(chan struct{})
		sentHB2 := make(chan struct{})
		hbCount := 0
		errCh := make(chan error, 1)

		go func() {
			errCh <- RunWatch(ctx, p, nil, WatchRequest{
				SQL:           "SELECT id, v FROM items",
				Cap:           internalcap.MintLoopbackQuery(),
				CheckLiveAuth: noopLiveAuth,
				Send: func(f WatchFrame) error {
					mu.Lock()
					frames = append(frames, f)
					mu.Unlock()
					switch f.State {
					case WatchStateWatching:
						close(sentWatch)
					case WatchStateHeartbeat:
						hbCount++
						switch hbCount {
						case 1:
							close(sentHB1)
						case 2:
							close(sentHB2)
						}
					case WatchStateChanged:
					}
					return nil
				},
			})
		}()

		<-sentWatch
		if wreg.slotsAtRegister != 0 || wreg.viewsAtRegister != 0 {
			t.Fatalf("Phase 1 leaked resources into RegisterProvisional: slots=%d views=%d, want (0, 0)", wreg.slotsAtRegister, wreg.viewsAtRegister)
		}
		if got := querySlots.Load(); got != 0 {
			t.Fatalf("Phase 2 holds %d query slots, want 0", got)
		}
		if got := p.Snapshots().Len(); got != 0 {
			t.Fatalf("Phase 2 holds %d snapshots, want 0", got)
		}

		// 29s must not emit a heartbeat yet.
		<-clock.NewElapsedTimer(29 * time.Second).C()
		synctest.Wait()
		mu.Lock()
		if len(frames) != 1 {
			mu.Unlock()
			t.Fatalf("unexpected frame before 30s: %+v", frames)
		}
		mu.Unlock()

		// 30s emits HEARTBEAT #1 and resets the timer.
		<-clock.NewElapsedTimer(1 * time.Second).C()
		<-sentHB1
		// 60s emits HEARTBEAT #2.
		<-clock.NewElapsedTimer(30 * time.Second).C()
		<-sentHB2

		cancel()
		err := <-errCh
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("RunWatch cancel err = %v, want context.Canceled", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(frames) != 3 {
			t.Fatalf("frames = %+v, want 3 frames (WATCHING + 2 HEARTBEAT)", frames)
		}
		if frames[0].State != WatchStateWatching || frames[0].Watermark == "" {
			t.Fatalf("frame[0] = %+v, want WATCHING with watermark", frames[0])
		}
		for i := 1; i <= 2; i++ {
			if frames[i].State != WatchStateHeartbeat {
				t.Fatalf("frame[%d] = %+v, want HEARTBEAT", i, frames[i])
			}
		}
	})
}

func TestRunWatchGapCheckDetectsDataCatalogEpochAndRetriesTrimmed(t *testing.T) {
	t.Run("data_gap_emits_changed_without_watching", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p, step("CREATE TABLE items (id INT64, v INT64, PRIMARY KEY (id))"))

		wreg := newFakeWatchRegistry(p)
		wreg.checkLocal = func(_ ids.ShardID, _ logentry.LSN, reads []commitrequest.Range) WatchHistoryResult {
			cat, data := splitWatchRanges(reads)
			if len(data) > 0 && len(cat) == 0 {
				return WatchHistoryChanged
			}
			return WatchHistoryClean
		}
		wreg.registerPos = func(b WatchPos) WatchPos {
			b.LSN++
			return b
		}
		p.router = newWatchRouterWrapper(p.router, wreg)

		var frames []WatchFrame
		err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:           "SELECT id FROM items",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopLiveAuth,
			Send: func(f WatchFrame) error {
				frames = append(frames, f)
				if f.State == WatchStateWatching {
					return errors.New("unexpected WATCH_STATE_WATCHING")
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("RunWatch: %v", err)
		}
		if len(frames) != 1 || frames[0].State != WatchStateChanged || frames[0].Watermark == "" {
			t.Fatalf("frames = %+v, want single WATCH_STATE_CHANGED with watermark", frames)
		}
		if len(wreg.events) != 1 {
			t.Fatalf("events = %+v, want 1", wreg.events)
		}
		if _, ok := wreg.events[0].outcome.(WatchOutcomeChanged); !ok {
			t.Fatalf("outcome = %T, want WatchOutcomeChanged", wreg.events[0].outcome)
		}
		if wreg.lastHandle.promoted.Load() {
			t.Fatal("gap-closed watch was promoted")
		}
		if !wreg.lastHandle.closed.Load() {
			t.Fatal("gap-closed watch handle was not closed")
		}
	})

	t.Run("catalog_gap_emits_catalog_changed", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p, step("CREATE TABLE items (id INT64, v INT64, PRIMARY KEY (id))"))

		wreg := newFakeWatchRegistry(p)
		wreg.checkLocal = func(_ ids.ShardID, _ logentry.LSN, reads []commitrequest.Range) WatchHistoryResult {
			cat, _ := splitWatchRanges(reads)
			if len(cat) > 0 {
				return WatchHistoryChanged
			}
			return WatchHistoryClean
		}
		p.router = newWatchRouterWrapper(p.router, wreg)

		var frames []WatchFrame
		if err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:           "SELECT id FROM items",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopLiveAuth,
			Send: func(f WatchFrame) error {
				frames = append(frames, f)
				if f.State == WatchStateWatching {
					return errors.New("unexpected WATCH_STATE_WATCHING")
				}
				return nil
			},
		}); err != nil {
			t.Fatalf("RunWatch: %v", err)
		}
		if len(frames) != 1 || frames[0].State != WatchStateChanged {
			t.Fatalf("frames = %+v, want single WATCH_STATE_CHANGED", frames)
		}
		if len(wreg.events) != 1 {
			t.Fatalf("events = %+v, want 1", wreg.events)
		}
		if _, ok := wreg.events[0].outcome.(WatchOutcomeCatalogChanged); !ok {
			t.Fatalf("outcome = %T, want WatchOutcomeCatalogChanged", wreg.events[0].outcome)
		}
	})

	t.Run("epoch_change_emits_catalog_changed", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p, step("CREATE TABLE items (id INT64, PRIMARY KEY (id))"))

		wreg := newFakeWatchRegistry(p)
		wreg.registerPos = func(b WatchPos) WatchPos {
			b.ShardMapEpoch++
			return b
		}
		p.router = newWatchRouterWrapper(p.router, wreg)

		var frames []WatchFrame
		if err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:           "SELECT id FROM items",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopLiveAuth,
			Send: func(f WatchFrame) error {
				frames = append(frames, f)
				if f.State == WatchStateWatching {
					return errors.New("unexpected WATCH_STATE_WATCHING")
				}
				return nil
			},
		}); err != nil {
			t.Fatalf("RunWatch: %v", err)
		}
		if len(frames) != 1 || frames[0].State != WatchStateChanged {
			t.Fatalf("frames = %+v, want single WATCH_STATE_CHANGED", frames)
		}
		if _, ok := wreg.events[0].outcome.(WatchOutcomeCatalogChanged); !ok {
			t.Fatalf("outcome = %T, want WatchOutcomeCatalogChanged", wreg.events[0].outcome)
		}
	})

	t.Run("trimmed_without_after_retries_3_times_then_overflows", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p, step("CREATE TABLE items (id INT64, PRIMARY KEY (id))"))

		wreg := newFakeWatchRegistry(p)
		wreg.checkLocal = func(ids.ShardID, logentry.LSN, []commitrequest.Range) WatchHistoryResult {
			return WatchHistoryTrimmed
		}
		p.router = newWatchRouterWrapper(p.router, wreg)

		var frames []WatchFrame
		if err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:           "SELECT id FROM items",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopLiveAuth,
			Send: func(f WatchFrame) error {
				frames = append(frames, f)
				if f.State == WatchStateWatching {
					return errors.New("unexpected WATCH_STATE_WATCHING")
				}
				return nil
			},
		}); err != nil {
			t.Fatalf("RunWatch: %v", err)
		}
		if wreg.registerCalls != 4 {
			t.Fatalf("registerCalls = %d, want 4 (initial + 3 retries)", wreg.registerCalls)
		}
		if len(frames) != 1 || frames[0].State != WatchStateChanged {
			t.Fatalf("frames = %+v, want single WATCH_STATE_CHANGED", frames)
		}
		if _, ok := wreg.events[0].outcome.(WatchOutcomeHistoryOverflow); !ok {
			t.Fatalf("outcome = %T, want WatchOutcomeHistoryOverflow", wreg.events[0].outcome)
		}
	})

	t.Run("trimmed_with_after_does_not_retry", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p, step("CREATE TABLE items (id INT64, PRIMARY KEY (id))"))
		afterWM := queryWatermarkOf(t, p, tenant.Key{}, "SELECT id FROM items")

		wreg := newFakeWatchRegistry(p)
		wreg.checkLocal = func(ids.ShardID, logentry.LSN, []commitrequest.Range) WatchHistoryResult {
			return WatchHistoryTrimmed
		}
		p.router = newWatchRouterWrapper(p.router, wreg)

		var frames []WatchFrame
		if err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:            "SELECT id FROM items",
			AfterWatermark: afterWM,
			Cap:            internalcap.MintLoopbackQuery(),
			CheckLiveAuth:  noopLiveAuth,
			Send: func(f WatchFrame) error {
				frames = append(frames, f)
				if f.State == WatchStateWatching {
					return errors.New("unexpected WATCH_STATE_WATCHING")
				}
				return nil
			},
		}); err != nil {
			t.Fatalf("RunWatch: %v", err)
		}
		if wreg.registerCalls != 1 {
			t.Fatalf("registerCalls with after_watermark = %d, want 1", wreg.registerCalls)
		}
		if len(frames) != 1 || frames[0].State != WatchStateChanged {
			t.Fatalf("frames = %+v, want single WATCH_STATE_CHANGED", frames)
		}
		if _, ok := wreg.events[0].outcome.(WatchOutcomeHistoryOverflow); !ok {
			t.Fatalf("outcome = %T, want WatchOutcomeHistoryOverflow", wreg.events[0].outcome)
		}
	})
}

func TestRunWatchPreSendRevokeAndFenceBeatChangedWithoutMetric(t *testing.T) {
	t.Run("revoke_beats_queued_changed_and_skips_metric", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p,
			step("CREATE TABLE t1 (id INT64, PRIMARY KEY (id))"),
			step("CREATE TABLE t2 (id INT64, PRIMARY KEY (id))"),
			step("CREATE ROLE watcher"),
			step("GRANT SELECT ON TABLE public.t1 TO watcher"),
			step("GRANT SELECT ON TABLE public.t2 TO watcher"),
		)
		rawTok, lpBefore := mintNamedToken(t, p, "watcher", "w_tok", 41)
		qc, err := auth.AuthorizeQuery(lpBefore, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}

		// Queue CHANGED during promotion, then REVOKE SELECT ON t2 before Send.
		var curSnap atomic.Pointer[authz.Snapshot]
		snapBefore := readAuthSnapshot(t, p)
		curSnap.Store(&snapBefore)

		wreg := newFakeWatchRegistry(p)
		p.router = newWatchRouterWrapper(p.router, wreg)

		var frames []WatchFrame
		runErr := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL: "SELECT t1.id FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.id = t1.id)",
			Cap: qc,
			CheckLiveAuth: func() (opt.Val[auth.LivePrincipal], error) {
				snap := *curSnap.Load()
				lp, af := auth.VerifyLiveCredential(qc.Principal(), clock.WallOf(t0), snap)
				if af != nil {
					return opt.None[auth.LivePrincipal](), af
				}
				return opt.Some(lp), nil
			},
			Send: func(f WatchFrame) error {
				frames = append(frames, f)
				if f.State == WatchStateWatching {
					batch(t, p, step("REVOKE SELECT ON TABLE public.t2 FROM watcher"))
					snapAfter := readAuthSnapshot(t, p)
					curSnap.Store(&snapAfter)
					wreg.lastHandle.wakeCh <- WatchWakeEvent{
						Outcome: WatchOutcomeChanged{},
						Pos:     WatchPos{LSN: 10, CatalogVersion: 1, ShardMapEpoch: p.router.ShardMapEpoch()},
					}
				}
				return nil
			},
		})
		_ = rawTok
		wantReason(t, "revoke beats CHANGED", runErr, reasons.PermissionDenied)
		if len(wreg.events) != 0 {
			t.Fatalf("osmia_watch_events_total recorded %+v when PERMISSION_DENIED won", wreg.events)
		}
		for _, f := range frames {
			if f.State == WatchStateChanged {
				t.Fatalf("emitted WATCH_STATE_CHANGED despite REVOKE: %+v", frames)
			}
		}
	})

	t.Run("fence_beats_queued_changed_and_skips_metric", func(t *testing.T) {
		f := newFenceTest(t)
		tok := testFenceToken(t, 7)

		wreg := newFakeWatchRegistry(f.l)
		f.l.router = newWatchRouterWrapper(f.l.router, wreg)

		var frames []WatchFrame
		err := RunWatch(t.Context(), f.l, nil, WatchRequest{
			Tenant:        f.tn,
			SQL:           "SELECT k FROM r",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopLiveAuth,
			Send: func(fr WatchFrame) error {
				frames = append(frames, fr)
				if fr.State == WatchStateWatching {
					f.ok("fence tenant", tok, step("FENCE TENANT"))
					wreg.lastHandle.wakeCh <- WatchWakeEvent{
						Outcome: WatchOutcomeChanged{},
						Pos:     WatchPos{LSN: 10, CatalogVersion: 1, ShardMapEpoch: f.l.router.ShardMapEpoch()},
					}
				}
				return nil
			},
		})
		wantReason(t, "fence beats CHANGED", err, reasons.TenantFenced)
		if len(wreg.events) != 0 {
			t.Fatalf("osmia_watch_events_total recorded %+v when TENANT_FENCED won", wreg.events)
		}
		for _, fr := range frames {
			if fr.State == WatchStateChanged {
				t.Fatalf("emitted WATCH_STATE_CHANGED despite FENCE: %+v", frames)
			}
		}
	})
}

func TestRunWatchDropRecreateAndStage1AfterWatermarkAndRename(t *testing.T) {
	t.Run("drop_only_watched_object_emits_changed_not_permission_denied", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p,
			step("CREATE TABLE t1 (id INT64, PRIMARY KEY (id))"),
			step("CREATE ROLE watcher"),
			step("GRANT SELECT ON TABLE public.t1 TO watcher"),
		)
		_, lpBefore := mintNamedToken(t, p, "watcher", "w_drop", 51)
		qc, err := auth.AuthorizeQuery(lpBefore, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}

		var curSnap atomic.Pointer[authz.Snapshot]
		snapBefore := readAuthSnapshot(t, p)
		curSnap.Store(&snapBefore)

		wreg := newFakeWatchRegistry(p)
		wreg.onPromote = func(h *fakeWatchHandle) {
			// DROP t1 and recreate same-name t1 with NO grant on the new object ID.
			batch(t, p,
				step("DROP TABLE t1"),
				step("CREATE TABLE t1 (id INT64, PRIMARY KEY (id))"),
			)
			snapAfter := readAuthSnapshot(t, p)
			curSnap.Store(&snapAfter)
			h.wakeCh <- WatchWakeEvent{
				Outcome: WatchOutcomeCatalogChanged{},
				Pos:     WatchPos{LSN: 10, CatalogVersion: 3, ShardMapEpoch: p.router.ShardMapEpoch()},
			}
		}
		p.router = newWatchRouterWrapper(p.router, wreg)

		var frames []WatchFrame
		if err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL: "SELECT id FROM t1",
			Cap: qc,
			CheckLiveAuth: func() (opt.Val[auth.LivePrincipal], error) {
				lp, af := auth.VerifyLiveCredential(qc.Principal(), clock.WallOf(t0), *curSnap.Load())
				if af != nil {
					return opt.None[auth.LivePrincipal](), af
				}
				return opt.Some(lp), nil
			},
			Send: func(fr WatchFrame) error { frames = append(frames, fr); return nil },
		}); err != nil {
			t.Fatalf("RunWatch after DROP+CREATE: %v", err)
		}
		if len(frames) != 2 || frames[1].State != WatchStateChanged {
			t.Fatalf("frames = %+v, want [WATCHING, CHANGED]", frames)
		}
		if len(wreg.events) != 1 {
			t.Fatalf("events = %+v, want 1", wreg.events)
		}
	})

	t.Run("stage1_after_watermark_object_not_found_checks_surviving_privs_and_watchability", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p,
			step("CREATE TABLE gone (id INT64, PRIMARY KEY (id))"),
			step("CREATE TABLE alive (id INT64, PRIMARY KEY (id))"),
			step("CREATE ROLE watcher"),
			step("GRANT SELECT ON TABLE public.gone TO watcher"),
			step("GRANT SELECT ON TABLE public.alive TO watcher"),
		)
		afterWM := queryWatermarkOf(t, p, tenant.Key{}, "SELECT id FROM gone")
		_, lpBefore := mintNamedToken(t, p, "watcher", "w_stage1", 52)
		qc, err := auth.AuthorizeQuery(lpBefore, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}
		batch(t, p, step("DROP TABLE gone"))

		var querySlots atomic.Int64
		p.slots = slotgate.New(func(k slotgate.Kind, n int) {
			if k == slotgate.KindQuery {
				querySlots.Store(int64(n))
			}
		})
		wreg := newFakeWatchRegistry(p)
		wreg.querySlots = &querySlots
		p.router = newWatchRouterWrapper(p.router, wreg)

		// With SELECT on alive intact, Stage-1 emits WATCH_STATE_CHANGED immediately.
		var frames []WatchFrame
		if err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:            "SELECT gone.id FROM gone WHERE EXISTS (SELECT 1 FROM alive WHERE alive.id = gone.id)",
			AfterWatermark: afterWM,
			Cap:            qc,
			CheckLiveAuth:  noopLiveAuth,
			Send:           func(fr WatchFrame) error { frames = append(frames, fr); return nil },
		}); err != nil {
			t.Fatalf("Stage-1 allowed RunWatch: %v", err)
		}
		if len(frames) != 1 || frames[0].State != WatchStateChanged || frames[0].Watermark == "" {
			t.Fatalf("frames = %+v, want single WATCH_STATE_CHANGED", frames)
		}
		if wreg.registerCalls != 0 {
			t.Fatalf("Stage-1 registered %d times, want 0", wreg.registerCalls)
		}
		if len(wreg.events) != 1 {
			t.Fatalf("events = %+v, want 1", wreg.events)
		}

		// Non-watchable function NOW() fails Stage-1 with INVALID_REQUEST.
		err = RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:            "SELECT id, NOW() FROM gone",
			AfterWatermark: afterWM,
			Cap:            qc,
			CheckLiveAuth:  noopLiveAuth,
			Send:           func(WatchFrame) error { return nil },
		})
		wantReason(t, "Stage-1 NOW()", err, reasons.InvalidRequest)

		// Non-watchable system.* view fails Stage-1 with INVALID_REQUEST.
		err = RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:            "SELECT gone.id FROM gone WHERE EXISTS (SELECT 1 FROM system.server)",
			AfterWatermark: afterWM,
			Cap:            qc,
			CheckLiveAuth:  noopLiveAuth,
			Send:           func(WatchFrame) error { return nil },
		})
		wantReason(t, "Stage-1 system.server", err, reasons.InvalidRequest)

		// Revoking SELECT on surviving table alive beats Stage-1 CHANGED.
		batch(t, p, step("REVOKE SELECT ON TABLE public.alive FROM watcher"))
		err = RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:            "SELECT gone.id FROM gone WHERE EXISTS (SELECT 1 FROM alive WHERE alive.id = gone.id)",
			AfterWatermark: afterWM,
			Cap:            qc,
			CheckLiveAuth:  noopLiveAuth,
			Send:           func(WatchFrame) error { return nil },
		})
		wantReason(t, "Stage-1 revoked surviving table", err, reasons.PermissionDenied)
		if len(wreg.events) != 1 {
			t.Fatalf("osmia_watch_events_total grew on PERMISSION_DENIED: %+v", wreg.events)
		}
	})

	t.Run("stage1_equal_catalog_version_returns_object_not_found", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p, step("CREATE TABLE existing (id INT64, PRIMARY KEY (id))"))
		afterWM := queryWatermarkOf(t, p, tenant.Key{}, "SELECT id FROM existing")
		wreg := newFakeWatchRegistry(p)
		p.router = newWatchRouterWrapper(p.router, wreg)

		var frames []WatchFrame
		err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:            "SELECT id FROM never_existed",
			AfterWatermark: afterWM,
			Cap:            internalcap.MintLoopbackQuery(),
			CheckLiveAuth:  noopLiveAuth,
			Send:           func(fr WatchFrame) error { frames = append(frames, fr); return nil },
		})
		wantReason(t, "equal catalog version missing table", err, reasons.ObjectNotFound)
		if len(frames) != 0 || len(wreg.events) != 0 {
			t.Fatalf("unexpected frames=%+v events=%+v on equal-version OBJECT_NOT_FOUND", frames, wreg.events)
		}
	})

	t.Run("rename_checks_renamed_object_identity", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p,
			step("CREATE TABLE old_name (id INT64, PRIMARY KEY (id))"),
			step("CREATE ROLE r"),
			step("GRANT SELECT ON TABLE public.old_name TO r"),
		)
		_, lp := mintNamedToken(t, p, "r", "w_ren", 53)
		s, err := p.confirmedSnapshot(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		tTarget, found, err := s.Catalog().Reader(s.Get).Name(catalog.PublicID, "old_name")
		_ = s.Close()
		if err != nil || !found {
			t.Fatalf("resolve old_name: found=%v err=%v", found, err)
		}
		batch(t, p, step("ALTER TABLE old_name RENAME TO new_name"))
		snapRenamed := readAuthSnapshot(t, p)
		lpRenamed, af := auth.VerifyLiveCredential(lp.Principal(), clock.WallOf(t0), snapRenamed)
		if af != nil {
			t.Fatal(af)
		}
		if err := CheckWatchPrincipal(lpRenamed, tenant.Key{}, WatchSurvivingTargets{ObjectIDs: []ids.ObjectID{tTarget.ID}}); err != nil {
			t.Fatalf("CheckWatchPrincipal after rename before revoke: %v", err)
		}
		batch(t, p, step("REVOKE SELECT ON TABLE public.new_name FROM r"))
		snapAfter := readAuthSnapshot(t, p)
		lpAfter, af := auth.VerifyLiveCredential(lp.Principal(), clock.WallOf(t0), snapAfter)
		if af != nil {
			t.Fatal(af)
		}
		wantReason(t, "CheckWatchPrincipal after rename+revoke",
			CheckWatchPrincipal(lpAfter, tenant.Key{}, WatchSurvivingTargets{ObjectIDs: []ids.ObjectID{tTarget.ID}}),
			reasons.PermissionDenied,
		)
	})

	t.Run("event_revoke_enforced", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		const evID ids.ObjectID = 901
		seedEventDescriptor(t, p, evID, "ev_watch")
		batch(t, p, step("CREATE ROLE ev_watch_role"))
		setEventSelectGrant(t, p, "ev_watch_role", catalog.PublicName, "ev_watch", true)
		_, lp := mintNamedToken(t, p, "ev_watch_role", "w_ev", 54)
		snapBefore := readAuthSnapshot(t, p)
		lpBefore, af := auth.VerifyLiveCredential(lp.Principal(), clock.WallOf(t0), snapBefore)
		if af != nil {
			t.Fatal(af)
		}
		if err := CheckWatchPrincipal(lpBefore, tenant.Key{}, WatchSurvivingTargets{ObjectIDs: []ids.ObjectID{evID}}); err != nil {
			t.Fatalf("CheckWatchPrincipal(Event) before revoke: %v", err)
		}
		setEventSelectGrant(t, p, "ev_watch_role", catalog.PublicName, "ev_watch", false)
		snapAfter := readAuthSnapshot(t, p)
		lpAfter, af := auth.VerifyLiveCredential(lp.Principal(), clock.WallOf(t0), snapAfter)
		if af != nil {
			t.Fatal(af)
		}
		wantReason(t, "CheckWatchPrincipal(Event) after revoke",
			CheckWatchPrincipal(lpAfter, tenant.Key{}, WatchSurvivingTargets{ObjectIDs: []ids.ObjectID{evID}}),
			reasons.PermissionDenied,
		)
	})
}

func TestValidateWatchRequestRejectsBadInputsWithoutSlot(t *testing.T) {
	wantReason(t, "EXPLAIN", ValidateWatchRequest(tenant.Key{}, "EXPLAIN SELECT id FROM items", nil, 0, ""), reasons.InvalidRequest)
	wantReason(t, "INSERT", ValidateWatchRequest(tenant.Key{}, "INSERT INTO items (id) VALUES (1)", nil, 0, ""), reasons.InvalidRequest)
	wantReason(t, "CROSS TENANT", ValidateWatchRequest(tenant.Key{}, "CROSS TENANT SELECT id FROM items", nil, 0, ""), reasons.InvalidRequest)
	wantReason(t, "page_token without page_size", ValidateWatchRequest(tenant.Key{}, "SELECT id FROM items", nil, 0, "tok"), reasons.InvalidRequest)
}

func TestRunWatchPromoteFalseBlocksOnWaitForWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p, step("CREATE TABLE items (id INT64, PRIMARY KEY (id))"))

		wreg := newFakeWatchRegistry(p)
		enteredWait := make(chan struct{})
		wreg.onRegister = func(_ WatchSpec, h *fakeWatchHandle) {
			// Simulate concurrent claimer marking entry closed/claimed before
			// sending the WakeEvent on wakeCh so Promote returns false and
			// wakeCh is still empty when runWatchAttempt branches on !Promote().
			h.closed.Store(true)
			h.onWait = func() {
				close(enteredWait)
			}
		}
		p.router = newWatchRouterWrapper(p.router, wreg)

		var frames []WatchFrame
		errCh := make(chan error, 1)
		go func() {
			errCh <- RunWatch(t.Context(), p, nil, WatchRequest{
				SQL:           "SELECT id FROM items",
				Cap:           internalcap.MintLoopbackQuery(),
				CheckLiveAuth: noopLiveAuth,
				Send: func(f WatchFrame) error {
					frames = append(frames, f)
					return nil
				},
			})
		}()

		<-enteredWait
		wreg.lastHandle.wakeCh <- WatchWakeEvent{
			Outcome: WatchOutcomeChanged{},
			Pos:     WatchPos{LSN: 5, CatalogVersion: 1, ShardMapEpoch: p.router.ShardMapEpoch()},
		}
		if err := <-errCh; err != nil {
			t.Fatalf("RunWatch when Promote returned false before sendWakes = %v, want nil with CHANGED", err)
		}
		if len(frames) != 1 || frames[0].State != WatchStateChanged || frames[0].Watermark == "" {
			t.Fatalf("frames = %+v, want single WATCH_STATE_CHANGED", frames)
		}
		if len(wreg.events) != 1 {
			t.Fatalf("events = %+v, want 1", wreg.events)
		}
	})
}

func TestRunWatchRecordEventOnlyAfterSendSucceeds(t *testing.T) {
	sendErr := errors.New("client disconnected")
	t.Run("gap_send_failure_skips_record_event", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p, step("CREATE TABLE items (id INT64, PRIMARY KEY (id))"))

		wreg := newFakeWatchRegistry(p)
		wreg.checkLocal = func(_ ids.ShardID, _ logentry.LSN, reads []commitrequest.Range) WatchHistoryResult {
			cat, data := splitWatchRanges(reads)
			if len(data) > 0 && len(cat) == 0 {
				return WatchHistoryChanged
			}
			return WatchHistoryClean
		}
		p.router = newWatchRouterWrapper(p.router, wreg)

		err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:           "SELECT id FROM items",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopLiveAuth,
			Send:          func(WatchFrame) error { return sendErr },
		})
		if !errors.Is(err, sendErr) {
			t.Fatalf("RunWatch err = %v, want %v", err, sendErr)
		}
		if len(wreg.events) != 0 {
			t.Fatalf("RecordEvent recorded %+v after failed Send, want 0", wreg.events)
		}
	})

	t.Run("phase2_send_failure_skips_record_event", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p, step("CREATE TABLE items (id INT64, PRIMARY KEY (id))"))

		wreg := newFakeWatchRegistry(p)
		p.router = newWatchRouterWrapper(p.router, wreg)

		err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:           "SELECT id FROM items",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopLiveAuth,
			Send: func(f WatchFrame) error {
				if f.State == WatchStateWatching {
					wreg.lastHandle.wakeCh <- WatchWakeEvent{
						Outcome: WatchOutcomeChanged{},
						Pos:     WatchPos{LSN: 5, CatalogVersion: 1, ShardMapEpoch: p.router.ShardMapEpoch()},
					}
					return nil
				}
				return sendErr
			},
		})
		if !errors.Is(err, sendErr) {
			t.Fatalf("RunWatch err = %v, want %v", err, sendErr)
		}
		if len(wreg.events) != 0 {
			t.Fatalf("RecordEvent recorded %+v after failed Phase-2 Send, want 0", wreg.events)
		}
	})
}

func TestRunWatchAuthAndFencePrecedeAfterWatermark(t *testing.T) {
	f := newFenceTest(t)
	batch(t, f.l,
		step("CREATE ROLE r_no_sel"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_no_sel"),
		step("CREATE ROLE r_sel"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_sel"),
		step("GRANT SELECT ON TABLE public.r TO r_sel"),
	)
	_, lpNoSel := mintNamedToken(t, f.l, "r_no_sel", "tok_no_sel", 61)
	qcNoSel, err := auth.AuthorizeQuery(lpNoSel, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	_, lpSel := mintNamedToken(t, f.l, "r_sel", "tok_sel", 62)
	qcSel, err := auth.AuthorizeQuery(lpSel, f.tn)
	if err != nil {
		t.Fatal(err)
	}

	otherDBID, err := ids.DatabaseIDFromBytes(bytes.Repeat([]byte{0xAB}, ids.DatabaseIDSize))
	if err != nil {
		t.Fatal(err)
	}
	otherHistID, err := ids.HistoryIDFromBytes(bytes.Repeat([]byte{0xCD}, ids.HistoryIDSize))
	if err != nil {
		t.Fatal(err)
	}
	otherHist, err := ids.NewDatabaseHistory(otherDBID, 1, otherHistID)
	if err != nil {
		t.Fatal(err)
	}
	tid, _ := f.tn.Get()
	wrongWM, err := watermark.Encode(watermark.Token{
		DatabaseHistory: otherHist,
		Partition:       keyspace.ForTenant(f.tn.TypeID(), tid),
		Pos: watermark.Pos{
			LSN:            0,
			RefLSN:         opt.None[logentry.LSN](),
			CatalogVersion: 0,
			ShardMapEpoch:  shardmap.Default().Epoch,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	wreg := newFakeWatchRegistry(f.l)
	f.l.router = newWatchRouterWrapper(f.l.router, wreg)

	// Unfenced: invalid and wrong-DBID after_watermark fail with INVALID_VALUE / WATERMARK_INVALID.
	wantReason(t, "unfenced malformed after_watermark", RunWatch(t.Context(), f.l, nil, WatchRequest{
		Tenant:         f.tn,
		SQL:            "SELECT k FROM r",
		AfterWatermark: "not-a-watermark",
		Cap:            qcSel,
		CheckLiveAuth:  noopLiveAuth,
		Send:           func(WatchFrame) error { return nil },
	}), reasons.InvalidValue)
	wantReason(t, "unfenced wrong-DBID after_watermark", RunWatch(t.Context(), f.l, nil, WatchRequest{
		Tenant:         f.tn,
		SQL:            "SELECT k FROM r",
		AfterWatermark: wrongWM,
		Cap:            qcSel,
		CheckLiveAuth:  noopLiveAuth,
		Send:           func(WatchFrame) error { return nil },
	}), reasons.WatermarkInvalid)

	// Fence tenant f.tn.
	tok := testFenceToken(t, 19)
	f.ok("fence tenant", tok, step("FENCE TENANT"))

	// (a) Unauthorized + fenced + invalid/foreign-DB after_watermark -> PERMISSION_DENIED.
	for name, wm := range map[string]string{"malformed": "not-a-watermark", "foreign_db": wrongWM} {
		wantReason(t, "unauth+fenced+"+name, RunWatch(t.Context(), f.l, nil, WatchRequest{
			Tenant:         f.tn,
			SQL:            "SELECT k FROM r",
			AfterWatermark: wm,
			Cap:            qcNoSel,
			CheckLiveAuth:  noopLiveAuth,
			Send:           func(WatchFrame) error { return nil },
		}), reasons.PermissionDenied)
	}

	// (b) Authorized + fenced + invalid/foreign-DB after_watermark -> TENANT_FENCED.
	for name, wm := range map[string]string{"malformed": "not-a-watermark", "foreign_db": wrongWM} {
		wantReason(t, "auth+fenced+"+name, RunWatch(t.Context(), f.l, nil, WatchRequest{
			Tenant:         f.tn,
			SQL:            "SELECT k FROM r",
			AfterWatermark: wm,
			Cap:            qcSel,
			CheckLiveAuth:  noopLiveAuth,
			Send:           func(WatchFrame) error { return nil },
		}), reasons.TenantFenced)
	}

	// (c) Authorized + fenced + missing table + invalid after_watermark -> TENANT_FENCED.
	wantReason(t, "auth+fenced+missing+bad_wm", RunWatch(t.Context(), f.l, nil, WatchRequest{
		Tenant:         f.tn,
		SQL:            "SELECT k FROM does_not_exist",
		AfterWatermark: "not-a-watermark",
		Cap:            qcSel,
		CheckLiveAuth:  noopLiveAuth,
		Send:           func(WatchFrame) error { return nil },
	}), reasons.TenantFenced)
}

func TestRunWatchPreWatchingRevokeAndFenceAndNilLiveAuth(t *testing.T) {
	t.Run("nil_check_live_auth_fails_closed", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p, step("CREATE TABLE items (id INT64, PRIMARY KEY (id))"))
		wreg := newFakeWatchRegistry(p)
		p.router = newWatchRouterWrapper(p.router, wreg)

		err := RunWatch(t.Context(), p, nil, WatchRequest{
			SQL:  "SELECT id FROM items",
			Cap:  internalcap.MintLoopbackQuery(),
			Send: func(WatchFrame) error { return nil },
		})
		wantReason(t, "nil CheckLiveAuth", err, reasons.Internal)
	})

	t.Run("pre_watching_revoke_after_register_and_after_promote", func(t *testing.T) {
		for _, stage := range []string{"after_register", "after_promote"} {
			t.Run(stage, func(t *testing.T) {
				e := newEnv(t, true)
				p := e.start(t, &fixedClock{t0})
				batch(t, p,
					step("CREATE TABLE items (id INT64, PRIMARY KEY (id))"),
					step("CREATE ROLE watcher"),
					step("GRANT SELECT ON TABLE public.items TO watcher"),
				)
				_, lp := mintNamedToken(t, p, "watcher", "w_pre", 71)
				qc, err := auth.AuthorizeQuery(lp, tenant.Key{})
				if err != nil {
					t.Fatal(err)
				}
				wreg := newFakeWatchRegistry(p)
				if stage == "after_register" {
					wreg.onRegister = func(WatchSpec, *fakeWatchHandle) {
						batch(t, p, step("REVOKE SELECT ON TABLE public.items FROM watcher"))
					}
				} else {
					wreg.onPromote = func(*fakeWatchHandle) {
						batch(t, p, step("REVOKE SELECT ON TABLE public.items FROM watcher"))
					}
				}
				p.router = newWatchRouterWrapper(p.router, wreg)

				var (
					frames            []WatchFrame
					onRegisteredCalls int
				)
				runErr := RunWatch(t.Context(), p, nil, WatchRequest{
					SQL:           "SELECT id FROM items",
					Cap:           qc,
					CheckLiveAuth: noopLiveAuth,
					OnRegistered: func(WatchSurvivingTargets) (func(), error) {
						onRegisteredCalls++
						return func() {}, nil
					},
					Send: func(fr WatchFrame) error {
						frames = append(frames, fr)
						return errors.New("unexpected frame despite pre-WATCHING invalidation")
					},
				})
				wantReason(t, "pre-WATCHING revoke "+stage, runErr, reasons.PermissionDenied)
				if len(frames) != 0 {
					t.Fatalf("emitted frames %+v despite pre-WATCHING REVOKE", frames)
				}
				wantCalls := 0
				if stage == "after_promote" {
					wantCalls = 1
				}
				if onRegisteredCalls != wantCalls {
					t.Fatalf("OnRegistered calls at %s = %d, want %d", stage, onRegisteredCalls, wantCalls)
				}
				if got := int(wreg.lastHandle.promoteCalls.Load()); got != wantCalls {
					t.Fatalf("Promote calls at %s = %d, want %d", stage, got, wantCalls)
				}
			})
		}
	})

	t.Run("pre_watching_fence_after_register_and_after_promote", func(t *testing.T) {
		for _, stage := range []string{"after_register", "after_promote"} {
			t.Run(stage, func(t *testing.T) {
				f := newFenceTest(t)
				tok := testFenceToken(t, 23)
				wreg := newFakeWatchRegistry(f.l)
				if stage == "after_register" {
					wreg.onRegister = func(WatchSpec, *fakeWatchHandle) {
						f.ok("fence tenant", tok, step("FENCE TENANT"))
					}
				} else {
					wreg.onPromote = func(*fakeWatchHandle) {
						f.ok("fence tenant", tok, step("FENCE TENANT"))
					}
				}
				f.l.router = newWatchRouterWrapper(f.l.router, wreg)

				var (
					frames            []WatchFrame
					onRegisteredCalls int
				)
				runErr := RunWatch(t.Context(), f.l, nil, WatchRequest{
					Tenant:        f.tn,
					SQL:           "SELECT k FROM r",
					Cap:           internalcap.MintLoopbackQuery(),
					CheckLiveAuth: noopLiveAuth,
					OnRegistered: func(WatchSurvivingTargets) (func(), error) {
						onRegisteredCalls++
						return func() {}, nil
					},
					Send: func(fr WatchFrame) error {
						frames = append(frames, fr)
						return errors.New("unexpected frame despite pre-WATCHING invalidation")
					},
				})
				wantReason(t, "pre-WATCHING fence "+stage, runErr, reasons.TenantFenced)
				if len(frames) != 0 {
					t.Fatalf("emitted frames %+v despite pre-WATCHING FENCE", frames)
				}
				wantCalls := 0
				if stage == "after_promote" {
					wantCalls = 1
				}
				if onRegisteredCalls != wantCalls {
					t.Fatalf("OnRegistered calls at %s = %d, want %d", stage, onRegisteredCalls, wantCalls)
				}
				if got := int(wreg.lastHandle.promoteCalls.Load()); got != wantCalls {
					t.Fatalf("Promote calls at %s = %d, want %d", stage, got, wantCalls)
				}
			})
		}
	})
}

type lagMetaStorage struct {
	snapshots.Storage
	stale    snapshots.View
	caughtUp *atomic.Bool
}

func (s lagMetaStorage) View() (snapshots.View, error) {
	if !s.caughtUp.Load() {
		return &nonClosingView{View: s.stale}, nil
	}
	return s.Storage.View()
}

type lagMetaShard struct {
	Shard
	storage snapshots.Storage
}

func (s lagMetaShard) Storage() snapshots.Storage { return s.storage }

type lagMetaRouter struct {
	ShardRouter
	stale       snapshots.View
	staleVer    logentry.LSN
	caughtUp    atomic.Bool
	catchUpVer  logentry.LSN
	catchUpID   ids.ShardID
	catchUpHits int
}

func (r *lagMetaRouter) Meta() Shard {
	base := r.ShardRouter.Meta()
	return lagMetaShard{Shard: base, storage: lagMetaStorage{Storage: base.Storage(), stale: r.stale, caughtUp: &r.caughtUp}}
}

func (r *lagMetaRouter) MetaCatalogVersion(ctx context.Context) (logentry.LSN, error) {
	if !r.caughtUp.Load() {
		return r.staleVer, nil
	}
	return r.ShardRouter.MetaCatalogVersion(ctx)
}

func (r *lagMetaRouter) CatchUpCatalog(_ context.Context, minVer logentry.LSN, shardIDs ...ids.ShardID) error {
	r.catchUpHits++
	r.catchUpVer = minVer
	if len(shardIDs) > 0 {
		r.catchUpID = shardIDs[0]
	}
	r.caughtUp.Store(true)
	return nil
}

func TestCheckWatchAuthWaitsForMinCatalogVersion(t *testing.T) {
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	batch(t, p,
		step("CREATE TABLE items (id INT64, PRIMARY KEY (id))"),
		step("CREATE ROLE watcher"),
		step("GRANT SELECT ON TABLE public.items TO watcher"),
	)
	_, lp := mintNamedToken(t, p, "watcher", "w_lag", 73)
	qc, err := auth.AuthorizeQuery(lp, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	staleView, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := staleView.Close(); cerr != nil {
			t.Errorf("close staleView: %v", cerr)
		}
	}()
	verBefore := staleView.CatalogVersion()
	itemsTarget, found, err := catalog.Get(staleView.Get).Name(catalog.PublicID, "items")
	if err != nil || !found {
		t.Fatalf("resolve items: found=%v err=%v", found, err)
	}
	surviving := WatchSurvivingTargets{ObjectIDs: []ids.ObjectID{itemsTarget.ID}}

	batch(t, p, step("REVOKE SELECT ON TABLE public.items FROM watcher"))
	freshView, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	verAfter := freshView.CatalogVersion()
	if cerr := freshView.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if verAfter <= verBefore {
		t.Fatalf("expected catalog version advance after REVOKE: before=%d after=%d", verBefore, verAfter)
	}

	origRouter := p.router
	origAuthRouter := p.auth.router
	lr := &lagMetaRouter{
		ShardRouter: origRouter,
		stale:       staleView,
		staleVer:    verBefore,
	}
	p.router = lr
	p.auth.router = lr
	defer func() {
		p.router = origRouter
		p.auth.router = origAuthRouter
	}()

	err = checkWatchEvictAndAuthAndFence(t.Context(), p, WatchRequest{
		Cap:           qc,
		CheckLiveAuth: noopLiveAuth,
	}, surviving, WatchPos{CatalogVersion: ids.CatalogVersion(verAfter)})
	wantReason(t, "lagging Meta view catches up to minCatalogVersion", err, reasons.PermissionDenied)
	if lr.catchUpHits != 1 || lr.catchUpVer != verAfter || lr.catchUpID != shardmap.MetaID {
		t.Fatalf("CatchUpCatalog calls = (hits=%d, ver=%d, shard=%q), want (1, %d, %q)", lr.catchUpHits, lr.catchUpVer, lr.catchUpID, verAfter, shardmap.MetaID)
	}
}
