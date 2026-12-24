package queryprocessor

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/watermark"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type wmCountingRef struct {
	Ref
	readIndexCalls atomic.Int32
	waitCalls      atomic.Int32
	publishedCalls atomic.Int32
}

func (r *wmCountingRef) ReadIndex(ctx context.Context) (logentry.LSN, error) {
	r.readIndexCalls.Add(1)
	return r.Ref.ReadIndex(ctx)
}

func (r *wmCountingRef) Wait(ctx context.Context, lsn logentry.LSN) error {
	r.waitCalls.Add(1)
	return r.Ref.Wait(ctx, lsn)
}

func (r *wmCountingRef) PublishedLSN() logentry.LSN {
	r.publishedCalls.Add(1)
	return r.Ref.PublishedLSN()
}

type noCommitPosAdjudicator struct {
	Adjudicator
	overrideLSN logentry.LSN
	dropPos     atomic.Bool
}

func (a *noCommitPosAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	ans, err := a.Adjudicator.Commit(ctx, req)
	if err == nil && ans.Kind == commitrequest.Committed && a.dropPos.Load() {
		ans.CommitPos = opt.None[commitrequest.CommitPos]()
		if a.overrideLSN > ans.LSN {
			ans.LSN = a.overrideLSN
		}
	}
	return ans, err
}

type mutableDBRouter struct {
	ShardRouter
	dbID  atomic.Pointer[opt.Val[ids.DatabaseID]]
	epoch atomic.Uint64
}

func newMutableDBRouter(base ShardRouter, dbID opt.Val[ids.DatabaseID], epoch ids.ShardMapEpoch) *mutableDBRouter {
	r := &mutableDBRouter{ShardRouter: base}
	r.dbID.Store(&dbID)
	r.epoch.Store(uint64(epoch))
	return r
}

func (r *mutableDBRouter) DatabaseID() opt.Val[ids.DatabaseID] {
	return *r.dbID.Load()
}

func (r *mutableDBRouter) ShardMapEpoch() ids.ShardMapEpoch {
	return ids.ShardMapEpoch(r.epoch.Load())
}

func decodeWM(t *testing.T, raw string) watermark.Token {
	t.Helper()
	tok, err := watermark.Decode(raw)
	if err != nil {
		t.Fatalf("Decode(%q) failed: %v", raw, err)
	}
	return tok
}

func encodeWM(t *testing.T, tok watermark.Token) string {
	t.Helper()
	s, err := watermark.Encode(tok)
	if err != nil {
		t.Fatalf("Encode(%+v) failed: %v", tok, err)
	}
	return s
}

func TestWatermarkFutureAndStaleEpochBarriers(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))
	batch(t, l, step(insert1))

	var meta WMCollector
	_, m, err := l.ExecuteBatch(t.Context(), Batch{
		Steps:        []Step{step("SELECT 1")},
		ReadOnly:     true,
		SetWatermark: meta.set,
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil || m.Watermark == "" {
		t.Fatalf("seed ExecuteBatch = (%+v, %v)", m, err)
	}
	baseTok := decodeWM(t, m.Watermark)

	// Future epoch -> INVALID_VALUE.
	futEpoch := baseTok
	futEpoch.Pos.ShardMapEpoch++
	_, _, err = l.ExecuteBatch(t.Context(), Batch{
		Steps:        []Step{step("SELECT 1")},
		ReadOnly:     true,
		MinWatermark: encodeWM(t, futEpoch),
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	wantReason(t, "future epoch", err, reasons.InvalidValue)

	// Future catalog version -> INVALID_VALUE naming min_watermark, not header name.
	futCat := baseTok
	futCat.Pos.CatalogVersion += 100
	_, _, err = l.ExecuteBatch(t.Context(), Batch{
		Steps:        []Step{step("SELECT 1")},
		ReadOnly:     true,
		MinWatermark: encodeWM(t, futCat),
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	wantReason(t, "future catalog version", err, reasons.InvalidValue)
	if de, ok := errors.AsType[*dberr.Error](err); !ok || !strings.Contains(de.Error(), "min_watermark") || strings.Contains(de.Error(), "x-osmia-min-catalog-version") {
		t.Fatalf("future catalog version message = %q, want min_watermark and not header name", err)
	}

	// Future shard LSN at current epoch -> INVALID_VALUE.
	futLSN := baseTok
	futLSN.Pos.LSN += 100
	_, _, err = l.ExecuteBatch(t.Context(), Batch{
		Steps:        []Step{step("SELECT 1")},
		ReadOnly:     true,
		MinWatermark: encodeWM(t, futLSN),
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	wantReason(t, "future LSN", err, reasons.InvalidValue)

	// Future RefLSN on non-tenant shard -> INVALID_VALUE.
	futRef := baseTok
	futRef.Pos.RefLSN = opt.Some(baseTok.Pos.LSN + 100)
	_, _, err = l.ExecuteBatch(t.Context(), Batch{
		Steps:        []Step{step("SELECT 1")},
		ReadOnly:     true,
		MinWatermark: encodeWM(t, futRef),
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	wantReason(t, "future RefLSN", err, reasons.InvalidValue)

	// Stale epoch (tok.Epoch < currentEpoch) skips raw LSN comparison and succeeds.
	mr := newMutableDBRouter(l.router, l.router.DatabaseID(), 2)
	prevRouter := l.router
	l.router = mr
	defer func() { l.router = prevRouter }()
	staleEpoch := baseTok
	staleEpoch.Pos.ShardMapEpoch = 1
	staleEpoch.Pos.LSN = baseTok.Pos.LSN + 9999
	// MetaView has no ShardMapKey persisted on singleShard, so metaEpoch reads mr.ShardMapEpoch() == 2.
	_, sm, err := l.ExecuteBatch(t.Context(), Batch{
		Steps:        []Step{step("SELECT 1")},
		ReadOnly:     true,
		MinWatermark: encodeWM(t, staleEpoch),
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil || sm.Watermark == "" {
		t.Fatalf("stale epoch ExecuteBatch = (%+v, %v), want ok", sm, err)
	}
	if gotEpoch := decodeWM(t, sm.Watermark).Pos.ShardMapEpoch; gotEpoch != 2 {
		t.Fatalf("stale epoch follow-up watermark epoch = %d, want 2", gotEpoch)
	}
}

type WMCollector struct {
	calls int
	last  string
}

func (c *WMCollector) set(w string) {
	c.calls++
	c.last = w
}

func TestDatabaseIDNoneReturnsLeaderUnavailableExceptCatalogTx(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))

	orig := l.router
	noneRouter := newMutableDBRouter(orig, opt.None[ids.DatabaseID](), orig.ShardMapEpoch())
	l.router = noneRouter
	defer func() { l.router = orig }()

	// ExecuteCatalogTx still succeeds without DatabaseID.
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("CREATE TABLE cat_ok (id INT64, PRIMARY KEY (id))")},
		Auth:  CatalogBatch(internalcap.MintLoopbackCatalogTx()),
	}); err != nil {
		t.Fatalf("ExecuteCatalogTx with DatabaseID=None failed: %v", err)
	}

	// ExecuteTx (write and read_only) fails with LEADER_UNAVAILABLE.
	for _, ro := range []bool{false, true} {
		_, _, err := l.ExecuteBatch(t.Context(), Batch{
			Steps:    []Step{step("SELECT 1")},
			ReadOnly: ro,
			Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
		})
		wantReason(t, "ExecuteTx with DatabaseID=None", err, reasons.LeaderUnavailable)
	}

	// Query fails with LEADER_UNAVAILABLE before streaming rows.
	var rows queryRows
	_, err := l.FencedQueryPage(t.Context(), tenant.Key{}, fencetoken.Digest{}, "SELECT 1", nil, 0, "", &rows, internalcap.MintLoopbackQuery())
	wantReason(t, "Query with DatabaseID=None", err, reasons.LeaderUnavailable)
	if len(rows.Rows) != 0 {
		t.Fatalf("Query emitted %d rows despite DatabaseID=None", len(rows.Rows))
	}

	// Transaction fails with LEADER_UNAVAILABLE.
	err = l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(*Interactive) (End, error) {
		t.Fatal("Transaction body ran with DatabaseID=None")
		return Rollback, nil
	})
	wantReason(t, "Transaction with DatabaseID=None", err, reasons.LeaderUnavailable)

	// Replay also fails with LEADER_UNAVAILABLE when DatabaseID is None.
	l.router = orig
	key := &Idempotency{
		Key:      "k-none",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{9},
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{Steps: []Step{step(insert1)}, Key: key, Auth: DataBatch(internalcap.MintLoopbackDataTx())}); err != nil {
		t.Fatalf("seed keyed ExecuteTx: %v", err)
	}
	l.router = noneRouter
	_, _, err = l.ExecuteBatch(t.Context(), Batch{Steps: []Step{step(insert1)}, Key: key, Auth: DataBatch(internalcap.MintLoopbackDataTx())})
	wantReason(t, "ExecuteTx replay with DatabaseID=None", err, reasons.LeaderUnavailable)
}

func TestCommitPosNoneFallbackAndCandidateWatermarkBeforeFit(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))

	origAdj := l.adj
	wrap := &noCommitPosAdjudicator{Adjudicator: origAdj, overrideLSN: 777}
	wrap.dropPos.Store(true)
	l.adj = wrap
	defer func() { l.adj = origAdj }()

	var seenBeforeFit string
	var wc WMCollector
	_, meta, err := l.ExecuteBatch(t.Context(), Batch{
		Steps:        []Step{step(insert1)},
		SetWatermark: wc.set,
		Fit: func([]exec.Result) error {
			seenBeforeFit = wc.last
			return nil
		},
		Auth: DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("ExecuteBatch with CommitPos=None failed: %v", err)
	}
	if seenBeforeFit == "" {
		t.Fatal("SetWatermark was not called before Fit")
	}
	tok := decodeWM(t, meta.Watermark)
	if tok.Pos.LSN != 777 {
		t.Fatalf("CommitPos=None fallback watermark LSN = %d, want max(s.LSN, ans.LSN) = 777", tok.Pos.LSN)
	}
	if len(seenBeforeFit) != len(meta.Watermark) {
		t.Fatalf("candidate watermark len %d != final watermark len %d", len(seenBeforeFit), len(meta.Watermark))
	}
}

func TestReplaySkipsMinWatermarkValidationAndReencodesDBID(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))

	origDBID, ok := l.router.DatabaseID().Get()
	if !ok {
		t.Fatal("missing DatabaseID")
	}
	newDBID, err := ids.DatabaseIDFromBytes([]byte{9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9})
	if err != nil {
		t.Fatal(err)
	}
	var batchWM string
	bKey := &Idempotency{
		Key:      "reenc-batch",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{5},
		Response: func() ([]byte, error) { return []byte("first"), nil },
		Replay:   func([]byte) error { return nil },
	}
	_, bMeta, err := l.ExecuteBatch(t.Context(), Batch{
		Steps:        []Step{step(insert1)},
		Key:          bKey,
		SetWatermark: func(w string) { batchWM = w },
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil || bMeta.Watermark == "" {
		t.Fatalf("seed batch = (%+v, %v)", bMeta, err)
	}
	if len(batchWM) != len(bMeta.Watermark) {
		t.Fatalf("candidate watermark len %d != committed watermark len %d", len(batchWM), len(bMeta.Watermark))
	}
	origBatchTok := decodeWM(t, bMeta.Watermark)

	// Switch router DatabaseID to simulate restore/clone.
	mr := newMutableDBRouter(l.router, opt.Some(newDBID), l.router.ShardMapEpoch())
	prevRouter := l.router
	l.router = mr
	defer func() { l.router = prevRouter }()

	// Miss carrying W_old fails with WATERMARK_INVALID.
	_, _, err = l.ExecuteBatch(t.Context(), Batch{
		Steps:        []Step{step("SELECT 1")},
		ReadOnly:     true,
		MinWatermark: bMeta.Watermark,
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	wantReason(t, "miss with pre-restore watermark", err, reasons.WatermarkInvalid)

	// Replay carrying W_old succeeds and re-encodes original CommitPos under newDBID.
	_, rMeta, err := l.ExecuteBatch(t.Context(), Batch{
		Steps:        []Step{step(insert1)},
		Key:          bKey,
		MinWatermark: bMeta.Watermark,
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("replay with pre-restore watermark failed: %v", err)
	}
	reTok := decodeWM(t, rMeta.Watermark)
	if reTok.DatabaseID != newDBID || reTok.DatabaseID == origDBID || reTok.Pos != origBatchTok.Pos {
		t.Fatalf("replayed watermark = %+v, want DBID=%v Pos=%+v", reTok, newDBID, origBatchTok.Pos)
	}

	// Same for interactive BeginTx replay carrying W_old.
	l.router = prevRouter
	ik, _ := interactiveKey("reenc-tx", "tx")
	var txWM string
	if err := l.Transaction(t.Context(), Begin{
		Key:          ik,
		SetWatermark: func(w string) { txWM = w },
		Cap:          internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		_, err := tx.Execute(step(insert2))
		return Commit, err
	}); err != nil || txWM == "" {
		t.Fatalf("seed interactive tx = (wm=%q, err=%v)", txWM, err)
	}
	origTxTok := decodeWM(t, txWM)

	l.router = mr
	var reTxWM string
	ikAgain, got := interactiveKey("reenc-tx", "ignored")
	ikAgain.Hash = [sha256.Size]byte{1}
	if err := l.Transaction(t.Context(), Begin{
		Key:          ikAgain,
		MinWatermark: txWM,
		SetWatermark: func(w string) { reTxWM = w },
		Cap:          internalcap.MintLoopbackDataTx(),
	}, func(*Interactive) (End, error) {
		t.Fatal("replayed interactive tx ran body")
		return Rollback, nil
	}); err != nil || !got.got {
		t.Fatalf("interactive replay with pre-restore watermark = (%+v, err=%v)", got, err)
	}
	reTxTok := decodeWM(t, reTxWM)
	if reTxTok.DatabaseID != newDBID || reTxTok.Pos != origTxTok.Pos {
		t.Fatalf("replayed tx watermark = %+v, want DBID=%v Pos=%+v", reTxTok, newDBID, origTxTok.Pos)
	}
}

func TestTenantNonSharedWatermarkDoesZeroRefKVCallsAndSharedWaits(t *testing.T) {
	_, tProc, router := startTwoShards(t, twoShards{})
	ta, ok := tProc.sharedRefs.TenantAccess()
	if !ok {
		t.Fatal("expected tenant shard access")
	}
	cref := &wmCountingRef{Ref: ta.Ref()}
	role, err := sharedrefs.TenantShard(sharedrefs.TenantAccess{
		ShardID: ta.ShardID,
		Barrier: ta.Barrier,
		Ref:     cref,
	})
	if err != nil {
		t.Fatal(err)
	}
	tProc.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
		Role:              role,
		Snapshots:         tProc.snapshots,
		Catalogs:          tProc.catalogs,
		Now:               tProc.now,
		ReadLSN:           tProc.readLSN,
		ConfirmedSnapshot: tProc.confirmedSnapshot,
		SnapshotAt:        tProc.snapshot,
		CatchUpCatalog:    router.CatchUpCatalog,
		MinCatalogVersion: minCatalogVersion,
	})
	// Resolve tenant key from the table created in startTwoShards.
	v, err := router.global.proc.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	cv := router.global.proc.catalogs.Take(v.CatalogVersion())
	tn, err := tenant.Resolve(catalogTypes{c: cv.Reader(v.Get), v: cv, scan: v.Scan}, "tk_string", "acme", dberr.Sprintf("tenant"))
	router.global.proc.catalogs.Release(cv)
	_ = v.Close()
	if err != nil {
		t.Fatalf("resolve tenant: %v", err)
	}

	// 1. Non-SHARED ExecuteTx + Query with RefLSN=None make 0 RefKV ReadIndex/Wait calls.
	_, wMeta, err := tProc.ExecuteBatch(t.Context(), Batch{
		Tenant: tn,
		Steps:  []Step{step("INSERT INTO items (id, v) VALUES (1, 10)")},
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("tenant non-SHARED ExecuteBatch: %v", err)
	}
	wNoRef := decodeWM(t, wMeta.Watermark)
	if wNoRef.Pos.RefLSN.IsSome() {
		t.Fatalf("non-SHARED watermark unexpectedly has RefLSN=%+v", wNoRef.Pos.RefLSN)
	}
	cref.readIndexCalls.Store(0)
	cref.waitCalls.Store(0)

	var out queryRows
	ctx := WithMinWatermark(t.Context(), wMeta.Watermark)
	if _, err := tProc.FencedQueryPage(ctx, tn, fencetoken.Digest{}, "SELECT id FROM items", nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
		t.Fatalf("tenant non-SHARED Query with min_watermark: %v", err)
	}
	if cref.readIndexCalls.Load() != 0 || cref.waitCalls.Load() != 0 {
		t.Fatalf("non-SHARED Query touched RefKV: ReadIndex=%d Wait=%d, want 0/0", cref.readIndexCalls.Load(), cref.waitCalls.Load())
	}

	// 2. Non-SHARED Query with RefLSN=Some(0) calls RefKV ReadIndex and Wait.
	wWithRef := wNoRef
	wWithRef.Pos.RefLSN = opt.Some(logentry.LSN(0))
	ctx = WithMinWatermark(t.Context(), encodeWM(t, wWithRef))
	if _, err := tProc.FencedQueryPage(ctx, tn, fencetoken.Digest{}, "SELECT id FROM items", nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
		t.Fatalf("tenant Query with RefLSN=Some(0): %v", err)
	}
	if cref.readIndexCalls.Load() == 0 || cref.waitCalls.Load() == 0 {
		t.Fatalf("Query with RefLSN=Some(0) skipped RefKV: ReadIndex=%d Wait=%d", cref.readIndexCalls.Load(), cref.waitCalls.Load())
	}

	// 3. RefLSN beyond Global Shard ReadIndex fails with INVALID_VALUE.
	wFutureRef := wNoRef
	wFutureRef.Pos.RefLSN = opt.Some(logentry.LSN(999999))
	ctx = WithMinWatermark(t.Context(), encodeWM(t, wFutureRef))
	_, err = tProc.FencedQueryPage(ctx, tn, fencetoken.Digest{}, "SELECT id FROM items", nil, 0, "", &out, internalcap.MintLoopbackQuery())
	wantReason(t, "tenant Query with future RefLSN", err, reasons.InvalidValue)
}

func TestMultiShardMode2ExplainAndSysviews(t *testing.T) {
	e := newMultiEnv(t)
	if _, _, err := e.query.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("CREATE TABLE g_items (id INT64, PRIMARY KEY (id))")},
		Auth:  CatalogBatch(internalcap.MintLoopbackCatalogTx()),
	}); err != nil {
		t.Fatalf("CREATE TABLE g_items: %v", err)
	}
	var gotWM string
	ctx := WithWatermarkReport(t.Context(), func(w string) { gotWM = w })
	var out queryRows
	if _, err := e.query.FencedQueryPage(ctx, tenant.Key{}, fencetoken.Digest{}, "EXPLAIN SELECT id FROM g_items", nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
		t.Fatalf("Mode 2 EXPLAIN SELECT: %v", err)
	}
	if gotWM == "" {
		t.Fatal("Mode 2 EXPLAIN SELECT returned empty watermark; Global() was not opened")
	}

	// system.auto_increments emits a watermark in Mode 2.
	gotWM = ""
	if _, err := e.query.FencedQueryPage(ctx, tenant.Key{}, fencetoken.Digest{}, "SELECT table_name FROM system.auto_increments", nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
		t.Fatalf("Mode 2 system.auto_increments: %v", err)
	}
	if gotWM == "" {
		t.Fatal("Mode 2 system.auto_increments returned empty watermark")
	}

	// system.tables emits "" and rejects min_watermark with INVALID_REQUEST.
	gotWM = ""
	if _, err := e.query.FencedQueryPage(ctx, tenant.Key{}, fencetoken.Digest{}, "SELECT table_name FROM system.tables", nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
		t.Fatalf("Mode 2 system.tables: %v", err)
	}
	if gotWM != "" {
		t.Fatalf("Mode 2 system.tables emitted watermark %q, want empty", gotWM)
	}
	ctxBad := WithMinWatermark(t.Context(), "invalid-token-ignored-after-sysview-check")
	_, err := e.query.FencedQueryPage(ctxBad, tenant.Key{}, fencetoken.Digest{}, "SELECT table_name FROM system.tables", nil, 0, "", &out, internalcap.MintLoopbackQuery())
	wantReason(t, "Mode 2 system.tables with min_watermark", err, reasons.InvalidRequest)

	// CROSS TENANT rejects min_watermark with INVALID_REQUEST.
	_, err = e.query.FencedQueryPage(ctxBad, tenant.Key{}, fencetoken.Digest{}, "CROSS TENANT SELECT id FROM g_items", nil, 0, "", &out, internalcap.MintLoopbackQuery())
	wantReason(t, "CROSS TENANT with min_watermark", err, reasons.InvalidRequest)
}

type laggingRef struct {
	base           sharedrefs.Ref
	mu             sync.Mutex
	armed          bool
	oldView        snapshots.View
	oldLSN         logentry.LSN
	releaseAt      logentry.LSN
	readIndexCalls int32
	waitCalls      int32
	waitLSNs       []logentry.LSN
}

func (r *laggingRef) arm(oldView snapshots.View, oldLSN, releaseAt logentry.LSN) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.armed = true
	r.oldView = oldView
	r.oldLSN = oldLSN
	r.releaseAt = releaseAt
	r.waitLSNs = nil
}

func (r *laggingRef) resetCounts() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.readIndexCalls = 0
	r.waitCalls = 0
	r.waitLSNs = nil
}

func (r *laggingRef) counts() (readIdx, waits int32, lsns []logentry.LSN) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]logentry.LSN, len(r.waitLSNs))
	copy(out, r.waitLSNs)
	return r.readIndexCalls, r.waitCalls, out
}

func (r *laggingRef) ReadIndex(ctx context.Context) (logentry.LSN, error) {
	r.mu.Lock()
	r.readIndexCalls++
	r.mu.Unlock()
	return r.base.ReadIndex(ctx)
}

func (r *laggingRef) View() (snapshots.View, error) {
	r.mu.Lock()
	if r.armed {
		v := &nonClosingView{View: r.oldView}
		r.mu.Unlock()
		return v, nil
	}
	r.mu.Unlock()
	return r.base.View()
}

func (r *laggingRef) PublishedLSN() logentry.LSN {
	r.mu.Lock()
	if r.armed {
		lsn := r.oldLSN
		r.mu.Unlock()
		return lsn
	}
	r.mu.Unlock()
	return r.base.PublishedLSN()
}

func (r *laggingRef) Wait(ctx context.Context, lsn logentry.LSN) error {
	r.mu.Lock()
	r.waitCalls++
	r.waitLSNs = append(r.waitLSNs, lsn)
	if r.armed && lsn >= r.releaseAt {
		r.armed = false
	}
	r.mu.Unlock()
	return r.base.Wait(ctx, lsn)
}

func (r *laggingRef) Check(snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	return r.base.Check(snapshot, reads)
}

type nonClosingView struct {
	snapshots.View
}

func (v *nonClosingView) Close() error { return nil }

func TestQueryMode1AuthPrecedesFenceAndWatermarkAndAlignUsesMinLSN(t *testing.T) {
	t.Run("auth precedes fence and watermark including reopen", func(t *testing.T) {
		f := newFenceTest(t)
		ta := testFenceToken(t, 1)
		batch(t, f.l,
			step("CREATE ROLE r_none"),
			step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_none"),
		)
		_, noneLP := mintNamedToken(t, f.l, "r_none", "tok_none", 91)
		unauthCap, err := auth.AuthorizeQuery(noneLP, f.tn)
		if err != nil {
			t.Fatal(err)
		}
		f.ok("fence tenant", ta, step("FENCE TENANT"))

		var out queryRows
		badCtx := WithMinWatermark(t.Context(), "not-a-valid-watermark")
		_, err = f.l.FencedQueryPage(badCtx, f.tn, fencetoken.Digest{}, "SELECT k FROM r", nil, 0, "", &out, unauthCap)
		wantReason(t, "unauth + fenced + invalid min_watermark", err, reasons.PermissionDenied)

		_, err = f.l.FencedQueryPage(badCtx, f.tn, fencetoken.Digest{}, "SELECT k FROM r", nil, 0, "", &out, internalcap.MintLoopbackQuery())
		wantReason(t, "auth + fenced + invalid min_watermark", err, reasons.TenantFenced)

		out = queryRows{}
		_, err = f.l.FencedQueryPage(badCtx, f.tn, fencetoken.Digest{}, "SELECT k FROM missing_tbl", nil, 0, "", &out, internalcap.MintLoopbackQuery())
		wantReason(t, "auth + fenced + missing table + invalid min_watermark", err, reasons.TenantFenced)

		// Capture a stale snapshot handle before creating t_new so the first
		// open lacks t_new and min_watermark forces reopen + catalog catch-up.
		staleView, err := f.l.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = staleView.Close() }()
		batch(t, f.l, step("CREATE TABLE t_new (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
		_, wmMeta, err := f.l.ExecuteBatch(t.Context(), Batch{
			Tenant: f.tn,
			Steps:  []Step{step("INSERT INTO t_new (id) VALUES (1)")},
			Fence:  ta,
			Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if err != nil || wmMeta.Watermark == "" {
			t.Fatalf("seed t_new = (%+v, %v)", wmMeta, err)
		}

		var snapCalls atomic.Int32
		origCoord := f.l.sharedRefs
		f.l.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
			Role:      sharedrefs.SingleShard(),
			Snapshots: f.l.snapshots,
			Catalogs:  f.l.catalogs,
			Now:       f.l.now,
			ReadLSN:   f.l.readLSN,
			ConfirmedSnapshot: func(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) {
				if snapCalls.Add(1) == 1 && minLSN == 0 {
					return snapshots.OpenHandle(&nonClosingView{View: staleView}, f.l.snapshots, f.l.now(), f.l.catalogs), nil
				}
				return f.l.confirmedSnapshot(ctx, minLSN)
			},
			SnapshotAt:        f.l.snapshot,
			CatchUpCatalog:    f.l.router.CatchUpCatalog,
			MinCatalogVersion: minCatalogVersion,
		})
		defer func() { f.l.sharedRefs = origCoord }()

		wmCtx := WithMinWatermark(t.Context(), wmMeta.Watermark)
		// Authorized caller reopens and reads t_new.
		out = queryRows{}
		if _, err := f.l.FencedQueryPage(wmCtx, f.tn, ta, "SELECT id FROM t_new", nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
			t.Fatalf("reopen Query t_new = %v, want ok", err)
		}
		if len(out.Rows) != 1 || out.Rows[0][0].AsInt64() != 1 {
			t.Fatalf("reopen Query t_new rows = %v, want [[1]]", out.Rows)
		}

		// Unauthorized caller reopens on stale snapshot, then gets PERMISSION_DENIED on snapshot 2 (never TENANT_FENCED).
		snapCalls.Store(0)
		_, err = f.l.FencedQueryPage(wmCtx, f.tn, fencetoken.Digest{}, "SELECT id FROM t_new", nil, 0, "", &out, unauthCap)
		wantReason(t, "unauth + fenced + reopen t_new", err, reasons.PermissionDenied)

		// Mode 1 Query fails with LEADER_UNAVAILABLE before streaming rows when DatabaseID is None.
		origRouter := f.l.router
		f.l.router = newMutableDBRouter(origRouter, opt.None[ids.DatabaseID](), origRouter.ShardMapEpoch())
		defer func() { f.l.router = origRouter }()
		out = queryRows{}
		_, err = f.l.FencedQueryPage(t.Context(), f.tn, ta, "SELECT id FROM t_new", nil, 0, "", &out, internalcap.MintLoopbackQuery())
		wantReason(t, "mode 1 Query with DatabaseID=None", err, reasons.LeaderUnavailable)
		if len(out.Rows) != 0 {
			t.Fatalf("mode 1 Query emitted %d rows despite DatabaseID=None", len(out.Rows))
		}
	})

	t.Run("tenant shard Align receives wb.minLSN on reopen", func(t *testing.T) {
		gProc, tProc, router := startTwoShards(t, twoShards{})
		tn, err := tkString(tProc, "acme")
		if err != nil {
			t.Fatal(err)
		}
		// Keep LSNs aligned so ALTER TABLE produces matching CatalogVersion on both shards.
		staleView, err := tProc.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = staleView.Close() }()
		_, wmMeta, err := tProc.ExecuteBatch(t.Context(), Batch{
			Tenant: tn,
			Steps:  []Step{step("INSERT INTO items (id, v) VALUES (1, 10)")},
			Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if err != nil || wmMeta.Watermark == "" {
			t.Fatalf("seed items = (%+v, %v)", wmMeta, err)
		}
		wantLSN := decodeWM(t, wmMeta.Watermark).Pos.LSN

		// Advance catalog on Global inside ConfirmedSnapshot once reopen passes
		// wantLSN, so Align hits catalog skew on the reopen pass (not iteration 1).
		var synced atomic.Int32
		var skewed atomic.Bool
		var inCatchUp atomic.Bool
		router.catchUp = func(_ context.Context, _ logentry.LSN, shardIDs ...ids.ShardID) error {
			if !skewed.Load() {
				return nil
			}
			for _, id := range shardIDs {
				if id == "shard_1" && synced.Add(1) == 1 {
					inCatchUp.Store(true)
					execLocalDDL(t, tProc, Step{SQL: "ALTER TABLE plans ADD COLUMN note INT64 DEFAULT 1"})
					inCatchUp.Store(false)
				}
			}
			return nil
		}

		ta, ok := tProc.sharedRefs.TenantAccess()
		if !ok {
			t.Fatal("expected tenant shard access")
		}
		role, err := sharedrefs.TenantShard(sharedrefs.TenantAccess{
			ShardID: ta.ShardID,
			Barrier: ta.Barrier,
			Ref:     ta.Ref(),
		})
		if err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		var minLSNs []logentry.LSN
		var readCalls atomic.Int32
		tProc.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
			Role:      role,
			Snapshots: tProc.snapshots,
			Catalogs:  tProc.catalogs,
			Now:       tProc.now,
			ReadLSN: func(ctx context.Context) (logentry.LSN, error) {
				if readCalls.Add(1) == 1 {
					return staleView.LSN(), nil
				}
				return tProc.readLSN(ctx)
			},
			ConfirmedSnapshot: func(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) {
				if inCatchUp.Load() {
					return tProc.confirmedSnapshot(ctx, minLSN)
				}
				mu.Lock()
				minLSNs = append(minLSNs, minLSN)
				n := len(minLSNs)
				mu.Unlock()
				if n == 1 && minLSN == 0 {
					return snapshots.OpenHandle(&nonClosingView{View: staleView}, tProc.snapshots, tProc.now(), tProc.catalogs), nil
				}
				if minLSN == wantLSN && skewed.CompareAndSwap(false, true) {
					execLocalDDL(t, gProc, Step{SQL: "ALTER TABLE plans ADD COLUMN note INT64 DEFAULT 1"})
				}
				return tProc.confirmedSnapshot(ctx, minLSN)
			},
			SnapshotAt:        tProc.snapshot,
			CatchUpCatalog:    router.CatchUpCatalog,
			MinCatalogVersion: minCatalogVersion,
		})

		var out queryRows
		ctx := WithMinWatermark(t.Context(), wmMeta.Watermark)
		if _, err := tProc.FencedQueryPage(ctx, tn, fencetoken.Digest{}, "SELECT lim FROM plans WHERE id = 1", nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
			t.Fatalf("Query with Align reopen = %v", err)
		}
		mu.Lock()
		got := append([]logentry.LSN(nil), minLSNs...)
		mu.Unlock()
		if synced.Load() == 0 || len(got) < 3 {
			t.Fatalf("expected catalog skew retry in Align (synced=%d, minLSNs=%v)", synced.Load(), got)
		}
		for i := 1; i < len(got); i++ {
			if got[i] != wantLSN {
				t.Fatalf("ConfirmedSnapshot call %d got minLSN=%d, want %d (full=%v)", i, got[i], wantLSN, got)
			}
		}
	})
}

func TestMode2SingleAndMultiShardErrorPrecedenceAndCatchUp(t *testing.T) {
	t.Run("single shard Mode 2", func(t *testing.T) {
		e := newEnv(t, true)
		l := e.start(t, &fixedClock{t0})
		batch(t, l,
			step("CREATE TABLE items (id INT64, PRIMARY KEY (id))"),
			step("CREATE ROLE r_reader"),
			step("GRANT SELECT ON TABLE items TO r_reader"),
		)
		_, readerLP := mintNamedToken(t, l, "r_reader", "tok_r", 41)
		readerCap, err := auth.AuthorizeQuery(readerLP, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}

		badCtx := WithMinWatermark(t.Context(), "bad-token")
		var out queryRows
		_, err = l.FencedQueryPage(badCtx, tenant.Key{}, fencetoken.Digest{}, "SELECT id FROM nonexistent_tbl", nil, 0, "", &out, internalcap.MintLoopbackQuery())
		wantReason(t, "single-shard nonexistent_tbl + invalid min_watermark", err, reasons.InvalidValue)

		_, err = l.FencedQueryPage(badCtx, tenant.Key{}, fencetoken.Digest{}, "SELECT name FROM system.tokens", nil, 0, "", &out, readerCap)
		wantReason(t, "single-shard unauth system.tokens + invalid min_watermark", err, reasons.PermissionDenied)

		_, err = l.FencedQueryPage(badCtx, tenant.Key{}, fencetoken.Digest{}, "SELECT name FROM system.tokens", nil, 0, "", &out, internalcap.MintLoopbackQuery())
		wantReason(t, "single-shard auth system.tokens + invalid min_watermark", err, reasons.InvalidRequest)

		var gotWM string
		wmCtx := WithWatermarkReport(t.Context(), func(w string) { gotWM = w })
		const joinSQL = "SELECT table_name FROM system.auto_increments WHERE EXISTS (SELECT 1 FROM system.tables)"
		if _, err := l.FencedQueryPage(wmCtx, tenant.Key{}, fencetoken.Digest{}, joinSQL, nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
			t.Fatalf("single-shard auto_increments+tables = %v", err)
		}
		if gotWM != "" {
			t.Fatalf("single-shard auto_increments+tables emitted watermark %q, want empty", gotWM)
		}
		_, err = l.FencedQueryPage(badCtx, tenant.Key{}, fencetoken.Digest{}, joinSQL, nil, 0, "", &out, internalcap.MintLoopbackQuery())
		wantReason(t, "single-shard auto_increments+tables + min_watermark", err, reasons.InvalidRequest)
	})

	t.Run("multi shard Mode 2", func(t *testing.T) {
		e := newMultiEnv(t)
		batch(t, e.query,
			step("CREATE TABLE items (id INT64, PRIMARY KEY (id))"),
			step("CREATE ROLE r_reader"),
			step("GRANT SELECT ON TABLE items TO r_reader"),
		)
		_, readerLP := mintNamedToken(t, e.query, "r_reader", "tok_r2", 42)
		readerCap, err := auth.AuthorizeQuery(readerLP, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}

		badCtx := WithMinWatermark(t.Context(), "bad-token")
		var out queryRows
		_, err = e.query.FencedQueryPage(badCtx, tenant.Key{}, fencetoken.Digest{}, "SELECT id FROM nonexistent_tbl", nil, 0, "", &out, internalcap.MintLoopbackQuery())
		wantReason(t, "multi-shard nonexistent_tbl + invalid min_watermark", err, reasons.InvalidValue)

		_, err = e.query.FencedQueryPage(badCtx, tenant.Key{}, fencetoken.Digest{}, "SELECT name FROM system.tokens", nil, 0, "", &out, readerCap)
		wantReason(t, "multi-shard unauth system.tokens + invalid min_watermark", err, reasons.PermissionDenied)

		_, err = e.query.FencedQueryPage(badCtx, tenant.Key{}, fencetoken.Digest{}, "SELECT name FROM system.tokens", nil, 0, "", &out, internalcap.MintLoopbackQuery())
		wantReason(t, "multi-shard auth system.tokens + invalid min_watermark", err, reasons.InvalidRequest)

		var gotWM string
		wmCtx := WithWatermarkReport(t.Context(), func(w string) { gotWM = w })
		const joinSQL = "SELECT table_name FROM system.auto_increments WHERE EXISTS (SELECT 1 FROM system.tables)"
		if _, err := e.query.FencedQueryPage(wmCtx, tenant.Key{}, fencetoken.Digest{}, joinSQL, nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
			t.Fatalf("multi-shard auto_increments+tables = %v", err)
		}
		if gotWM != "" {
			t.Fatalf("multi-shard auto_increments+tables emitted watermark %q, want empty", gotWM)
		}
		_, err = e.query.FencedQueryPage(badCtx, tenant.Key{}, fencetoken.Digest{}, joinSQL, nil, 0, "", &out, internalcap.MintLoopbackQuery())
		wantReason(t, "multi-shard auto_increments+tables + min_watermark", err, reasons.InvalidRequest)

		// Verify stale Meta snapshot catches up before returning OBJECT_NOT_FOUND for a newly created table.
		staleMetaView, err := e.router.meta.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = staleMetaView.Close() }()
		e.ddl(step("CREATE TABLE late_tbl (id INT64, PRIMARY KEY (id))"))
		e.execShared(step("INSERT INTO late_tbl (id) VALUES (7)"))
		gLSN, err := e.router.global.proc.readLSN(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		mCatVer, err := e.router.MetaCatalogVersion(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		lateWM, err := encodeSnapshotWatermark(e.query.router, tenant.Key{}, gLSN, 0, opt.None[logentry.LSN](), mCatVer)
		if err != nil {
			t.Fatal(err)
		}
		origRouter := e.query.router
		var viewCalls atomic.Int32
		e.query.router = &staleFirstMetaRouter{
			ShardRouter: origRouter,
			staleView:   staleMetaView,
			calls:       &viewCalls,
		}
		defer func() { e.query.router = origRouter }()
		out = queryRows{}
		ctxLate := WithMinWatermark(t.Context(), lateWM)
		if _, err := e.query.FencedQueryPage(ctxLate, tenant.Key{}, fencetoken.Digest{}, "SELECT id FROM late_tbl", nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
			t.Fatalf("multi-shard stale Meta catch-up Query late_tbl = %v", err)
		}
		if viewCalls.Load() < 2 || len(out.Rows) != 1 || out.Rows[0][0].AsInt64() != 7 {
			t.Fatalf("late_tbl (viewCalls=%d, rows=%v), want >=2 and [[7]]", viewCalls.Load(), out.Rows)
		}
	})
}

type staleFirstMetaRouter struct {
	ShardRouter
	staleView snapshots.View
	calls     *atomic.Int32
}

func (r *staleFirstMetaRouter) Meta() Shard {
	return staleFirstMetaShard{Shard: r.ShardRouter.Meta(), staleView: r.staleView, calls: r.calls}
}

func (r *staleFirstMetaRouter) Global() Shard {
	g := r.ShardRouter.Global()
	if g.ID() == r.ShardRouter.Meta().ID() {
		return staleFirstMetaShard{Shard: g, staleView: r.staleView, calls: r.calls}
	}
	return g
}

type staleFirstMetaShard struct {
	Shard
	staleView snapshots.View
	calls     *atomic.Int32
}

func (s staleFirstMetaShard) Storage() Storage {
	return staleFirstMetaStorage{Storage: s.Shard.Storage(), staleView: s.staleView, calls: s.calls}
}

type staleFirstMetaStorage struct {
	Storage
	staleView snapshots.View
	calls     *atomic.Int32
}

func (s staleFirstMetaStorage) View() (View, error) {
	if s.calls.Add(1) == 1 {
		return &nonClosingView{View: s.staleView}, nil
	}
	return s.Storage.View()
}

func TestWatermarkEpochBehindMetaAndNonTenantRefLSNFloor(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))
	batch(t, l, step(insert1))
	_, m1, err := l.ExecuteBatch(t.Context(), Batch{
		Steps:    []Step{step("SELECT 1")},
		ReadOnly: true,
		Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatal(err)
	}
	tok1 := decodeWM(t, m1.Watermark)

	batch(t, l, step(insert2))
	_, m2, err := l.ExecuteBatch(t.Context(), Batch{
		Steps:    []Step{step("SELECT 1")},
		ReadOnly: true,
		Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatal(err)
	}
	tok2 := decodeWM(t, m2.Watermark)

	// Persist ShardMap Epoch=3 in Meta storage while router reports currentEpoch=2.
	sm := shardmap.Default()
	sm.Epoch = 3
	rawSM, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	smKey := keyspace.ShardMapKey()
	ans, err := l.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:           v.LSN(),
		Reads:              []commitrequest.Range{commitrequest.Point(smKey)},
		Writes:             []commitrequest.Range{commitrequest.Point(smKey)},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: smKey, Value: rawSM}},
		BaseCatalogVersion: ids.CatalogVersion(v.CatalogVersion()),
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	})
	_ = v.Close()
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("persist ShardMap epoch=3 = (%+v, %v)", ans, err)
	}
	if err := l.waitApplied(t.Context(), ans.LSN); err != nil {
		t.Fatal(err)
	}

	orig := l.router
	mr := newMutableDBRouter(orig, orig.DatabaseID(), 2)
	l.router = mr
	defer func() { l.router = orig }()

	// currentEpoch (2) < tok.Epoch (3) <= metaEpoch (3) -> LEADER_UNAVAILABLE.
	behindTok := tok2
	behindTok.Pos.ShardMapEpoch = 3
	_, err = enforceMinWatermark(t.Context(), l, shardmap.GlobalID, l.journal, tenant.Key{}, encodeWM(t, behindTok))
	wantReason(t, "currentEpoch < tok.Epoch <= metaEpoch", err, reasons.LeaderUnavailable)

	// tok.Epoch (4) > metaEpoch (3) -> INVALID_VALUE.
	futureTok := tok2
	futureTok.Pos.ShardMapEpoch = 4
	_, err = enforceMinWatermark(t.Context(), l, shardmap.GlobalID, l.journal, tenant.Key{}, encodeWM(t, futureTok))
	wantReason(t, "tok.Epoch > metaEpoch", err, reasons.InvalidValue)

	// Non-tenant hasRef raises minLSN = max(minLSN, refLSN) both on stale epoch and equal epoch.
	staleRefTok := tok1
	staleRefTok.Pos.ShardMapEpoch = 1
	staleRefTok.Pos.LSN = tok1.Pos.LSN
	staleRefTok.Pos.RefLSN = opt.Some(tok2.Pos.LSN)
	wb, err := enforceMinWatermark(t.Context(), l, shardmap.GlobalID, l.journal, tenant.Key{}, encodeWM(t, staleRefTok))
	if err != nil {
		t.Fatalf("stale epoch with RefLSN: %v", err)
	}
	if wb.minLSN != tok2.Pos.LSN {
		t.Fatalf("stale epoch non-tenant RefLSN minLSN = %d, want %d", wb.minLSN, tok2.Pos.LSN)
	}

	eqRefTok := tok1
	eqRefTok.Pos.ShardMapEpoch = 2
	eqRefTok.Pos.LSN = tok1.Pos.LSN
	eqRefTok.Pos.RefLSN = opt.Some(tok2.Pos.LSN)
	wb, err = enforceMinWatermark(t.Context(), l, shardmap.GlobalID, l.journal, tenant.Key{}, encodeWM(t, eqRefTok))
	if err != nil {
		t.Fatalf("equal epoch with RefLSN: %v", err)
	}
	if wb.minLSN != tok2.Pos.LSN {
		t.Fatalf("equal epoch non-tenant RefLSN minLSN = %d, want %d", wb.minLSN, tok2.Pos.LSN)
	}
}

type buildAgainDropPosAdj struct {
	Adjudicator
	raw         *adjudicator.Adjudicator
	l           *Processor
	conflictCnt atomic.Int32
	buildOnce   atomic.Bool
	ddlStep     string
	bumpedVer   atomic.Uint64
}

func (a *buildAgainDropPosAdj) bumpAndBuildAgain(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, bool) {
	if req.CatalogChange.IsSome() || !a.buildOnce.CompareAndSwap(false, true) {
		return commitrequest.Answer{}, false
	}
	if _, _, err := a.l.ExecuteBatch(ctx, Batch{
		Steps: []Step{step(a.ddlStep)},
		Auth:  CatalogBatch(internalcap.MintLoopbackCatalogTx()),
	}); err != nil {
		panic(err)
	}
	ver, _ := catalogVersionOf(ctx, a.l)
	a.bumpedVer.Store(uint64(ver))
	return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: ver}, true
}

func (a *buildAgainDropPosAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if a.conflictCnt.Add(-1) >= 0 {
		return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict, LSN: a.raw.AppendedLSN(), Read: -1}, nil
	}
	if ans, ok := a.bumpAndBuildAgain(ctx, req); ok {
		return ans, nil
	}
	ans, err := a.Adjudicator.Commit(ctx, req)
	if err == nil && ans.Kind == commitrequest.Committed && !req.CatalogChange.IsSome() {
		ans.CommitPos = opt.None[commitrequest.CommitPos]()
	}
	return ans, err
}

func (a *buildAgainDropPosAdj) Alone(ctx context.Context) (Alone, error) {
	al, err := a.Adjudicator.Alone(ctx)
	if err != nil {
		return nil, err
	}
	return &buildAgainDropPosAlone{Alone: al, parent: a}, nil
}

type buildAgainDropPosAlone struct {
	Alone
	parent *buildAgainDropPosAdj
}

func (a *buildAgainDropPosAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if !req.CatalogChange.IsSome() && a.parent.buildOnce.CompareAndSwap(false, true) {
		a.End()
		if _, _, err := a.parent.l.ExecuteBatch(ctx, Batch{
			Steps: []Step{step(a.parent.ddlStep)},
			Auth:  CatalogBatch(internalcap.MintLoopbackCatalogTx()),
		}); err != nil {
			panic(err)
		}
		ver, _ := catalogVersionOf(ctx, a.parent.l)
		a.parent.bumpedVer.Store(uint64(ver))
		return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: ver}, nil
	}
	ans, err := a.Alone.Commit(ctx, req)
	if err == nil && ans.Kind == commitrequest.Committed && !req.CatalogChange.IsSome() {
		ans.CommitPos = opt.None[commitrequest.CommitPos]()
	}
	return ans, err
}

func TestBatchBuildAgainWithCommitPosNoneEmitsUpdatedCatalogVersion(t *testing.T) {
	for _, tc := range []struct {
		name      string
		conflicts int32
		ddl       string
		insert    string
	}{
		{"runConcurrent", 0, "CREATE TABLE u_conc (id INT64, PRIMARY KEY (id))", insert1},
		{"runAloneBatch", concurrentRuns, "CREATE TABLE u_alone (id INT64, PRIMARY KEY (id))", insert2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, true)
			l := e.start(t, &fixedClock{t0})
			batch(t, l, step(createIDs))
			origAdj := l.adj
			rawAdj := origAdj.(*testAdjudicator).Adjudicator
			wrap := &buildAgainDropPosAdj{Adjudicator: origAdj, raw: rawAdj, l: l, ddlStep: tc.ddl}
			wrap.conflictCnt.Store(tc.conflicts)
			l.adj = wrap
			defer func() { l.adj = origAdj }()

			_, meta, err := l.ExecuteBatch(t.Context(), Batch{
				Steps: []Step{step(tc.insert)},
				Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
			})
			if err != nil {
				t.Fatalf("%s ExecuteBatch: %v", tc.name, err)
			}
			wantVer := ids.CatalogVersion(wrap.bumpedVer.Load())
			if wantVer == 0 {
				t.Fatalf("%s did not trigger BuildAgain", tc.name)
			}
			tok := decodeWM(t, meta.Watermark)
			if tok.Pos.CatalogVersion != wantVer {
				t.Fatalf("%s watermark CatalogVersion = %d, want bumped %d", tc.name, tok.Pos.CatalogVersion, wantVer)
			}
		})
	}
}

func TestSharedRefLSNAndLaggingRefReopenAcrossRPCs(t *testing.T) {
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
		ReadLSN:           tProc.readLSN,
		ConfirmedSnapshot: tProc.confirmedSnapshot,
		SnapshotAt:        tProc.snapshot,
		CatchUpCatalog:    router.CatchUpCatalog,
		MinCatalogVersion: minCatalogVersion,
	})
	tn, err := tkString(tProc, "acme")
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

	// (a) Query reading SHARED table emits RefLSN == Some(lsn1).
	var qWM string
	qCtx := WithWatermarkReport(t.Context(), func(w string) { qWM = w })
	var out queryRows
	if _, err := tProc.FencedQueryPage(qCtx, tn, fencetoken.Digest{}, "SELECT lim FROM plans WHERE id = 1", nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
		t.Fatalf("Query SHARED: %v", err)
	}
	if got := decodeWM(t, qWM).Pos.RefLSN; got != opt.Some(lsn1) {
		t.Fatalf("Query SHARED RefLSN = %+v, want Some(%d)", got, lsn1)
	}

	// (b) read_only ExecuteTx reading SHARED table emits RefLSN == Some(lsn1).
	_, roMeta, err := tProc.ExecuteBatch(t.Context(), Batch{
		Tenant:   tn,
		Steps:    []Step{step("SELECT lim FROM plans WHERE id = 1")},
		ReadOnly: true,
		Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("read_only ExecuteTx SHARED: %v", err)
	}
	if got := decodeWM(t, roMeta.Watermark).Pos.RefLSN; got != opt.Some(lsn1) {
		t.Fatalf("read_only ExecuteTx SHARED RefLSN = %+v, want Some(%d)", got, lsn1)
	}

	// (c) read_only interactive Transaction reading SHARED table emits RefLSN == Some(lsn1).
	var txWM string
	if err := tProc.Transaction(t.Context(), Begin{
		Tenant:       tn,
		ReadOnly:     true,
		SetWatermark: func(w string) { txWM = w },
		Cap:          internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		res, err := tx.Execute(step("SELECT lim FROM plans WHERE id = 1"))
		if err != nil || len(res.Rows) != 1 {
			t.Fatalf("interactive SELECT SHARED = (%v, %v)", res, err)
		}
		return Commit, err
	}); err != nil {
		t.Fatalf("interactive read_only SHARED: %v", err)
	}
	if got := decodeWM(t, txWM).Pos.RefLSN; got != opt.Some(lsn1) {
		t.Fatalf("interactive read_only SHARED RefLSN = %+v, want Some(%d)", got, lsn1)
	}

	// (d) Non-SHARED interactive Transaction with no RefLSN makes 0 RefKV ReadIndex/Wait calls.
	lref.resetCounts()
	if err := tProc.Transaction(t.Context(), Begin{
		Tenant:   tn,
		ReadOnly: true,
		Cap:      internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		_, err := tx.Execute(step("SELECT id FROM items"))
		return Commit, err
	}); err != nil {
		t.Fatalf("interactive non-SHARED: %v", err)
	}
	if ri, wa, _ := lref.counts(); ri != 0 || wa != 0 {
		t.Fatalf("interactive non-SHARED touched RefKV: ReadIndex=%d Wait=%d, want 0/0", ri, wa)
	}

	// (e) Non-SHARED interactive Transaction with RefLSN set calls RefKV ReadIndex and Wait.
	lref.resetCounts()
	if err := tProc.Transaction(t.Context(), Begin{
		Tenant:       tn,
		ReadOnly:     true,
		MinWatermark: txWM,
		Cap:          internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		_, err := tx.Execute(step("SELECT id FROM items"))
		return Commit, err
	}); err != nil {
		t.Fatalf("interactive non-SHARED with RefLSN: %v", err)
	}
	if ri, wa, _ := lref.counts(); ri == 0 || wa == 0 {
		t.Fatalf("interactive with RefLSN skipped RefKV: ReadIndex=%d Wait=%d", ri, wa)
	}

	// (f) Insert row (2, 99) into SHARED plans -> lsn2 > lsn1, then hold laggingRef at oldView/lsn1.
	if _, err := executeTx(gProc, t.Context(), tenant.Key{}, []Step{step("INSERT INTO plans (id, lim) VALUES (2, 99)")}, nil, nil); err != nil {
		t.Fatalf("INSERT plans(2, 99): %v", err)
	}
	lsn2, err := gProc.readLSN(t.Context())
	if err != nil || lsn2 <= lsn1 {
		t.Fatalf("lsn2=%d lsn1=%d err=%v", lsn2, lsn1, err)
	}
	wRef2Tok := decodeWM(t, roMeta.Watermark)
	wRef2Tok.Pos.RefLSN = opt.Some(lsn2)
	wRef2 := encodeWM(t, wRef2Tok)

	// Query reopen observes row (2, 99) and emits RefLSN >= lsn2 after laggingRef advances on Wait(lsn2).
	lref.arm(oldView, lsn1, lsn2)
	qWM = ""
	out = queryRows{}
	if _, err := tProc.FencedQueryPage(WithMinWatermark(qCtx, wRef2), tn, fencetoken.Digest{}, "SELECT lim FROM plans WHERE id = 2", nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
		t.Fatalf("Query laggingRef reopen: %v", err)
	}
	if len(out.Rows) != 1 || out.Rows[0][0].AsInt64() != 99 {
		t.Fatalf("Query laggingRef reopen rows = %v, want [[99]]", out.Rows)
	}
	gotRef, hasGotRef := decodeWM(t, qWM).Pos.RefLSN.Get()
	if !hasGotRef || gotRef < lsn2 {
		t.Fatalf("Query laggingRef reopen RefLSN = %+v, want >= %d", decodeWM(t, qWM).Pos.RefLSN, lsn2)
	}

	// ExecuteTx (read_only -> runUncommitted) reopen observes row (2, 99) after laggingRef advances on Wait(lsn2).
	lref.arm(oldView, lsn1, lsn2)
	res, _, err := tProc.ExecuteBatch(t.Context(), Batch{
		Tenant:       tn,
		Steps:        []Step{step("SELECT lim FROM plans WHERE id = 2")},
		ReadOnly:     true,
		MinWatermark: wRef2,
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("read_only ExecuteTx laggingRef reopen: %v", err)
	}
	if len(res) != 1 || len(res[0].Rows) != 1 || res[0].Rows[0][0].AsInt64() != 99 {
		t.Fatalf("read_only ExecuteTx laggingRef reopen rows = %v, want [[99]]", res)
	}

	// ExecuteTx (write -> runConcurrent) reopen observes row (2, 99) after laggingRef advances on Wait(lsn2).
	lref.arm(oldView, lsn1, lsn2)
	res, _, err = tProc.ExecuteBatch(t.Context(), Batch{
		Tenant:       tn,
		Steps:        []Step{step("SELECT lim FROM plans WHERE id = 2"), step("INSERT INTO items (id, v) VALUES (50, 500)")},
		MinWatermark: wRef2,
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("write ExecuteTx laggingRef reopen: %v", err)
	}
	if len(res) != 2 || len(res[0].Rows) != 1 || res[0].Rows[0][0].AsInt64() != 99 {
		t.Fatalf("write ExecuteTx laggingRef reopen rows = %v, want [[99]]", res)
	}

	// Interactive BeginTx reopen refreshes lazyShared floor to lsn2 and observes row (2, 99).
	lref.arm(oldView, lsn1, lsn2)
	if err := tProc.Transaction(t.Context(), Begin{
		Tenant:       tn,
		ReadOnly:     true,
		MinWatermark: wRef2,
		Cap:          internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		lref.resetCounts()
		res, err := tx.Execute(step("SELECT lim FROM plans WHERE id = 2"))
		if err != nil {
			return Rollback, err
		}
		if len(res.Rows) != 1 || res.Rows[0][0].AsInt64() != 99 {
			t.Fatalf("interactive laggingRef reopen rows = %v, want [[99]]", res.Rows)
		}
		_, _, waitLSNs := lref.counts()
		if len(waitLSNs) == 0 || waitLSNs[0] < lsn2 {
			t.Fatalf("interactive lazyShared Wait LSNs = %v, want >= %d (needReopen did not refresh floor)", waitLSNs, lsn2)
		}
		return Commit, nil
	}); err != nil {
		t.Fatalf("interactive laggingRef reopen: %v", err)
	}
}

type observeCommitPosAdj struct {
	Adjudicator
	mu      sync.Mutex
	answers []commitrequest.Answer
}

func (a *observeCommitPosAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	ans, err := a.Adjudicator.Commit(ctx, req)
	if err == nil {
		a.mu.Lock()
		a.answers = append(a.answers, ans)
		a.mu.Unlock()
	}
	return ans, err
}

func TestRealNoOpFenceReturnsCommitPosNoneWithUsableWatermark(t *testing.T) {
	f := newFenceTest(t)
	ta := testFenceToken(t, 1)
	f.ok("initial fence", ta, step("FENCE TENANT"))

	orig := f.l.adj
	obs := &observeCommitPosAdj{Adjudicator: orig}
	f.l.adj = obs
	defer func() { f.l.adj = orig }()

	for _, sql := range []string{"FENCE TENANT", "FENCE TENANT FORCE"} {
		obs.mu.Lock()
		obs.answers = nil
		obs.mu.Unlock()
		_, meta, err := f.l.ExecuteBatch(t.Context(), Batch{
			Tenant: f.tn,
			Steps:  []Step{step(sql)},
			Fence:  ta,
			Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if err != nil {
			t.Fatalf("unchanged %s failed: %v", sql, err)
		}
		obs.mu.Lock()
		ans := append([]commitrequest.Answer(nil), obs.answers...)
		obs.mu.Unlock()
		if len(ans) != 1 || ans[0].Kind != commitrequest.Committed || ans[0].CommitPos.IsSome() {
			t.Fatalf("unchanged %s answers = %+v, want 1 Committed with CommitPos=None", sql, ans)
		}
		if meta.Watermark == "" {
			t.Fatalf("unchanged %s returned empty watermark", sql)
		}
		_ = decodeWM(t, meta.Watermark)
		var out queryRows
		ctx := WithMinWatermark(t.Context(), meta.Watermark)
		if _, err := f.l.FencedQueryPage(ctx, f.tn, ta, "SELECT k FROM r", nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
			t.Fatalf("follow-up Query with unchanged %s watermark failed: %v", sql, err)
		}
	}
}
