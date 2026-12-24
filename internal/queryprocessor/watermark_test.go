package queryprocessor

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/watermark"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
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
