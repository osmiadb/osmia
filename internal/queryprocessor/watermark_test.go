package queryprocessor

import (
	"context"
	"crypto/sha256"
	"errors"
	"strconv"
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
	"github.com/osmiadb/osmia/internal/format/stamp"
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
	identity atomic.Pointer[opt.Val[stamp.Identity]]
	epoch    atomic.Uint64
}

func newMutableDBRouter(base ShardRouter, dbHistory opt.Val[ids.DatabaseHistory], epoch ids.ShardMapEpoch) *mutableDBRouter {
	ident := opt.None[stamp.Identity]()
	if dh, ok := dbHistory.Get(); ok {
		id, err := randomStampIdentity(dh)
		if err != nil {
			panic(err)
		}
		ident = opt.Some(id)
	}
	r := &mutableDBRouter{ShardRouter: base}
	r.identity.Store(&ident)
	r.epoch.Store(uint64(epoch))
	return r
}

func (r *mutableDBRouter) DatabaseHistory() opt.Val[ids.DatabaseHistory] {
	return identityHistory(*r.identity.Load())
}

func (r *mutableDBRouter) SignStamp(st ids.Stamp) (string, error) {
	return signStampWith(*r.identity.Load(), st)
}

func (r *mutableDBRouter) VerifyStamp(p stamp.Parsed) (ids.Stamp, error) {
	return verifyStampWith(*r.identity.Load(), p)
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
	mr := newMutableDBRouter(l.router, l.router.DatabaseHistory(), 2)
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
	noneRouter := newMutableDBRouter(orig, opt.None[ids.DatabaseHistory](), orig.ShardMapEpoch())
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

	origHist, ok := l.router.DatabaseHistory().Get()
	if !ok {
		t.Fatal("missing DatabaseHistory")
	}
	newDBID, err := ids.DatabaseIDFromBytes([]byte{9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9})
	if err != nil {
		t.Fatal(err)
	}
	newHistID, err := ids.HistoryIDFromBytes([]byte{8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8})
	if err != nil {
		t.Fatal(err)
	}
	newHist, err := ids.NewDatabaseHistory(newDBID, 1, newHistID)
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

	// Switch router DatabaseHistory to simulate restore/clone.
	mr := newMutableDBRouter(l.router, opt.Some(newHist), l.router.ShardMapEpoch())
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

	// Replay carrying W_old succeeds and re-encodes original CommitPos under newHist.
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
	if reTok.DatabaseHistory != newHist || reTok.DatabaseHistory == origHist || reTok.Pos != origBatchTok.Pos {
		t.Fatalf("replayed watermark = %+v, want History=%v Pos=%+v", reTok, newHist, origBatchTok.Pos)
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
	if reTxTok.DatabaseHistory != newHist || reTxTok.Pos != origTxTok.Pos {
		t.Fatalf("replayed tx watermark = %+v, want History=%v Pos=%+v", reTxTok, newHist, origTxTok.Pos)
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
		MonoNow:           tProc.monoNow,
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
			MonoNow:   f.l.monoNow,
			ReadLSN:   f.l.readLSN,
			ConfirmedSnapshot: func(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) {
				if snapCalls.Add(1) == 1 && minLSN == 0 {
					return snapshots.OpenHandle(&nonClosingView{View: staleView}, f.l.snapshots, f.l.now(), f.l.monoNow(), f.l.catalogs), nil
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
		f.l.router = newMutableDBRouter(origRouter, opt.None[ids.DatabaseHistory](), origRouter.ShardMapEpoch())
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
			MonoNow:   tProc.monoNow,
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
					return snapshots.OpenHandle(&nonClosingView{View: staleView}, tProc.snapshots, tProc.now(), tProc.monoNow(), tProc.catalogs), nil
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
	mr := newMutableDBRouter(orig, orig.DatabaseHistory(), 2)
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
		MonoNow:           tProc.monoNow,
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

func makeTestHistory(t *testing.T, dbText string, num ids.HistoryNumber, histText string) ids.DatabaseHistory {
	t.Helper()
	dbID, err := ids.ParseDatabaseID(dbText)
	if err != nil {
		t.Fatal(err)
	}
	hid, err := ids.ParseHistoryID(histText)
	if err != nil {
		t.Fatal(err)
	}
	dh, err := ids.NewDatabaseHistory(dbID, num, hid)
	if err != nil {
		t.Fatal(err)
	}
	return dh
}

func wantWatermarkInvalidCause(t *testing.T, what string, err error, wantCause string, forbidden ...string) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("%s: err = %v (%T), want *dberr.Error with WATERMARK_INVALID", what, err, err)
	}
	if de.Reason() != reasons.WatermarkInvalid {
		t.Fatalf("%s: reason = %s (err=%v), want WATERMARK_INVALID", what, de.Reason().IdentName(), err)
	}
	gotCause, has := de.Value(reasons.MetadataWatermarkCause)
	if !has || gotCause != wantCause {
		t.Fatalf("%s: watermarkCause = (%q, %v), want (%q, true)", what, gotCause, has, wantCause)
	}
	wire := de.Wire("trace-check")
	msg := de.Error()
	wireMsg := wire.Message()
	for _, f := range forbidden {
		if strings.Contains(msg, f) || strings.Contains(wireMsg, f) {
			t.Errorf("%s: message leaked %q: %q", what, f, msg)
		}
		if strings.Contains(gotCause, f) {
			t.Errorf("%s: watermarkCause leaked %q: %q", what, f, gotCause)
		}
	}
}

func TestDatabaseHistoryComparisonAllRPCsAndNoLeaks(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))
	batch(t, l, step(insert1))

	const (
		dbA   = "019512ef-0000-7000-8000-00000000a001"
		dbB   = "019512ef-0000-7000-8000-00000000b002"
		histA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		histB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		num1  = ids.HistoryNumber(42719)
		num2  = ids.HistoryNumber(91823)
	)
	serverBase := makeTestHistory(t, dbA, num1, histA)
	serverNewer := makeTestHistory(t, dbA, num2, histB)
	origRouter := l.router
	wreg := newFakeWatchRegistry(l)
	defer func() { l.router = origRouter }()

	setRouter := func(h ids.DatabaseHistory) {
		l.router = newWatchRouterWrapper(newMutableDBRouter(origRouter, opt.Some(h), origRouter.ShardMapEpoch()), wreg)
	}
	setRouter(serverBase)

	var wc WMCollector
	_, meta, err := l.ExecuteBatch(t.Context(), Batch{
		Steps:        []Step{step("SELECT 1")},
		ReadOnly:     true,
		SetWatermark: wc.set,
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil || meta.Watermark == "" {
		t.Fatalf("seed watermark = (%+v, %v)", meta, err)
	}
	baseTok := decodeWM(t, meta.Watermark)

	cases := []struct {
		name      string
		tokHist   ids.DatabaseHistory
		srvHist   ids.DatabaseHistory
		wantCause string // empty means accepted
	}{
		{"same", serverBase, serverBase, ""},
		{"different_database_id", makeTestHistory(t, dbB, num1, histA), serverBase, "different_database"},
		{"same_db_same_num_different_history_id", makeTestHistory(t, dbA, num1, histB), serverBase, "different_database"},
		{"server_newer", serverBase, serverNewer, "server_newer"},
		{"server_older", serverNewer, serverBase, "server_older"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setRouter(tc.srvHist)
			tok := baseTok
			tok.DatabaseHistory = tc.tokHist
			rawWM := encodeWM(t, tok)
			forbidden := []string{
				tc.tokHist.DatabaseID().String(),
				tc.srvHist.DatabaseID().String(),
				tc.tokHist.HistoryID().String(),
				tc.srvHist.HistoryID().String(),
				strconv.FormatUint(uint64(tc.tokHist.Number()), 10),
				strconv.FormatUint(uint64(tc.srvHist.Number()), 10),
			}

			// Query
			var rows queryRows
			_, qErr := l.FencedQueryPage(WithMinWatermark(t.Context(), rawWM), tenant.Key{}, fencetoken.Digest{}, "SELECT id FROM t ORDER BY id", nil, 0, "", &rows, internalcap.MintLoopbackQuery())
			if tc.wantCause == "" {
				if qErr != nil {
					t.Fatalf("Query same history failed: %v", qErr)
				}
			} else {
				wantWatermarkInvalidCause(t, "Query", qErr, tc.wantCause, forbidden...)
			}

			// Watch
			wCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			wErr := RunWatch(wCtx, l, nil, WatchRequest{
				SQL:            "SELECT id FROM t ORDER BY id",
				AfterWatermark: rawWM,
				Cap:            internalcap.MintLoopbackQuery(),
				CheckLiveAuth:  noopLiveAuth,
				Send: func(f WatchFrame) error {
					if f.State == WatchStateWatching {
						cancel()
					}
					return nil
				},
			})
			if tc.wantCause == "" {
				if !errors.Is(wErr, context.Canceled) {
					t.Fatalf("Watch same history err = %v, want context.Canceled after WATCHING", wErr)
				}
			} else {
				wantWatermarkInvalidCause(t, "Watch", wErr, tc.wantCause, forbidden...)
			}

			// ExecuteTx (read_only and write)
			for _, ro := range []bool{true, false} {
				_, _, bErr := l.ExecuteBatch(t.Context(), Batch{
					Steps:        []Step{step("SELECT id FROM t WHERE id = 1")},
					ReadOnly:     ro,
					MinWatermark: rawWM,
					Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
				})
				label := "ExecuteTx write"
				if ro {
					label = "ExecuteTx read_only"
				}
				if tc.wantCause == "" {
					if bErr != nil {
						t.Fatalf("%s same history failed: %v", label, bErr)
					}
				} else {
					wantWatermarkInvalidCause(t, label, bErr, tc.wantCause, forbidden...)
				}
			}

			// BeginTx
			txErr := l.Transaction(t.Context(), Begin{
				ReadOnly:     true,
				MinWatermark: rawWM,
				Cap:          internalcap.MintLoopbackDataTx(),
			}, func(*Interactive) (End, error) {
				if tc.wantCause != "" {
					t.Fatal("BeginTx body ran on mismatched history")
				}
				return Rollback, nil
			})
			if tc.wantCause == "" {
				if txErr != nil {
					t.Fatalf("BeginTx same history failed: %v", txErr)
				}
			} else {
				wantWatermarkInvalidCause(t, "BeginTx", txErr, tc.wantCause, forbidden...)
			}
		})
	}
}

func TestCrossHistoryWatermarkCheckedBeforePartition(t *testing.T) {
	f := newFenceTest(t)
	origRouter := f.l.router
	wreg := newFakeWatchRegistry(f.l)
	defer func() { f.l.router = origRouter }()

	const (
		dbA   = "019512ef-0000-7000-8000-00000000c001"
		dbB   = "019512ef-0000-7000-8000-00000000d002"
		histA = "11111111111111111111111111111111"
		histB = "22222222222222222222222222222222"
	)
	serverHist := makeTestHistory(t, dbA, 20001, histA)
	f.l.router = newWatchRouterWrapper(newMutableDBRouter(origRouter, opt.Some(serverHist), origRouter.ShardMapEpoch()), wreg)

	tid, _ := f.tn.Get()
	// Use a different TenantTypeID for the same tenant ID to simulate a tenant
	// type recreated with a different internal ID in another history.
	otherTypeID := f.tn.TypeID() + 1
	if otherTypeID >= keyspace.MaxTenantTypeID {
		otherTypeID = 1
	}
	otherPart := keyspace.ForTenant(otherTypeID, tid)

	// Same history with mismatched partition still fails with INVALID_VALUE.
	sameHistOtherPart := encodeWM(t, watermark.Token{
		DatabaseHistory: serverHist,
		Partition:       otherPart,
		Pos: watermark.Pos{
			LSN:            0,
			RefLSN:         opt.None[logentry.LSN](),
			CatalogVersion: 0,
			ShardMapEpoch:  origRouter.ShardMapEpoch(),
		},
	})
	var out queryRows
	_, sameErr := f.l.FencedQueryPage(WithMinWatermark(t.Context(), sameHistOtherPart), f.tn, fencetoken.Digest{}, "SELECT k FROM r", nil, 0, "", &out, internalcap.MintLoopbackQuery())
	wantReason(t, "same history wrong partition", sameErr, reasons.InvalidValue)

	// Every mismatched history beats partition mismatch and returns WATERMARK_INVALID.
	for _, tc := range []struct {
		name      string
		tokHist   ids.DatabaseHistory
		wantCause string
	}{
		{"different_database_id", makeTestHistory(t, dbB, 20001, histA), "different_database"},
		{"different_history_id", makeTestHistory(t, dbA, 20001, histB), "different_database"},
		{"server_newer", makeTestHistory(t, dbA, 10001, histB), "server_newer"},
		{"server_older", makeTestHistory(t, dbA, 30001, histB), "server_older"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rawWM := encodeWM(t, watermark.Token{
				DatabaseHistory: tc.tokHist,
				Partition:       otherPart,
				Pos: watermark.Pos{
					LSN:            0,
					RefLSN:         opt.None[logentry.LSN](),
					CatalogVersion: 0,
					ShardMapEpoch:  origRouter.ShardMapEpoch(),
				},
			})
			_, qErr := f.l.FencedQueryPage(WithMinWatermark(t.Context(), rawWM), f.tn, fencetoken.Digest{}, "SELECT k FROM r", nil, 0, "", &out, internalcap.MintLoopbackQuery())
			wantWatermarkInvalidCause(t, "Query", qErr, tc.wantCause)

			wErr := RunWatch(t.Context(), f.l, nil, WatchRequest{
				Tenant:         f.tn,
				SQL:            "SELECT k FROM r",
				AfterWatermark: rawWM,
				Cap:            internalcap.MintLoopbackQuery(),
				CheckLiveAuth:  noopLiveAuth,
				Send:           func(WatchFrame) error { return nil },
			})
			wantWatermarkInvalidCause(t, "Watch", wErr, tc.wantCause)

			_, _, bErr := f.l.ExecuteBatch(t.Context(), Batch{
				Tenant:       f.tn,
				Steps:        []Step{step("SELECT k FROM r")},
				ReadOnly:     true,
				MinWatermark: rawWM,
				Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
			})
			wantWatermarkInvalidCause(t, "ExecuteTx", bErr, tc.wantCause)

			txErr := f.l.Transaction(t.Context(), Begin{
				Tenant:       f.tn,
				ReadOnly:     true,
				MinWatermark: rawWM,
				Cap:          internalcap.MintLoopbackDataTx(),
			}, func(*Interactive) (End, error) {
				t.Fatal("BeginTx body ran on cross-history watermark")
				return Rollback, nil
			})
			wantWatermarkInvalidCause(t, "BeginTx", txErr, tc.wantCause)
		})
	}
}

func TestPageTokenRefusedAcrossDatabaseHistory(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))
	batch(t, l, step("INSERT INTO t (id) VALUES (1), (2), (3)"))

	const (
		dbA   = "019512ef-0000-7000-8000-00000000e001"
		dbB   = "019512ef-0000-7000-8000-00000000f002"
		histA = "33333333333333333333333333333333"
		histB = "44444444444444444444444444444444"
	)
	baseHist := makeTestHistory(t, dbA, 1, histA)
	origRouter := l.router
	defer func() { l.router = origRouter }()
	l.router = newMutableDBRouter(origRouter, opt.Some(baseHist), origRouter.ShardMapEpoch())

	var page1 queryRows
	toks, err := l.QueryPage(t.Context(), tenant.Key{}, "SELECT id FROM t ORDER BY id", nil, 1, "", &page1)
	if err != nil || toks.Next == "" {
		t.Fatalf("page 1 = (toks=%+v, err=%v), want non-empty Next", toks, err)
	}

	for _, tc := range []struct {
		name string
		hist ids.DatabaseHistory
	}{
		{"different_database_id", makeTestHistory(t, dbB, 1, histA)},
		{"different_history_number", makeTestHistory(t, dbA, 2, histA)},
		{"same_number_different_history_id", makeTestHistory(t, dbA, 1, histB)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l.router = newMutableDBRouter(origRouter, opt.Some(tc.hist), origRouter.ShardMapEpoch())

			var qOut queryRows
			_, qErr := l.QueryPage(t.Context(), tenant.Key{}, "SELECT id FROM t ORDER BY id", nil, 1, toks.Next, &qOut)
			wantReason(t, "Query page_token", qErr, reasons.InvalidValue)

			_, _, bErr := l.ExecuteBatch(t.Context(), Batch{
				Steps:    []Step{{SQL: "SELECT id FROM t ORDER BY id", PageSize: 1, PageToken: toks.Next}},
				ReadOnly: true,
				Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
			})
			wantReason(t, "ExecuteTx step page_token", bErr, reasons.InvalidValue)

			txErr := l.Transaction(t.Context(), Begin{
				ReadOnly: true,
				Cap:      internalcap.MintLoopbackDataTx(),
			}, func(tx *Interactive) (End, error) {
				_, serr := tx.Execute(Step{SQL: "SELECT id FROM t ORDER BY id", PageSize: 1, PageToken: toks.Next})
				return Rollback, serr
			})
			wantReason(t, "Transaction step page_token", txErr, reasons.InvalidValue)
		})
	}

	// Same history still accepts the page token on all three RPC paths.
	l.router = newMutableDBRouter(origRouter, opt.Some(baseHist), origRouter.ShardMapEpoch())
	var qOut queryRows
	if _, err := l.QueryPage(t.Context(), tenant.Key{}, "SELECT id FROM t ORDER BY id", nil, 1, toks.Next, &qOut); err != nil {
		t.Fatalf("same-history Query page_token failed: %v", err)
	}
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		Steps:    []Step{{SQL: "SELECT id FROM t ORDER BY id", PageSize: 1, PageToken: toks.Next}},
		ReadOnly: true,
		Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatalf("same-history ExecuteTx step page_token failed: %v", err)
	}
	if err := l.Transaction(t.Context(), Begin{
		ReadOnly: true,
		Cap:      internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		_, serr := tx.Execute(Step{SQL: "SELECT id FROM t ORDER BY id", PageSize: 1, PageToken: toks.Next})
		return Rollback, serr
	}); err != nil {
		t.Fatalf("same-history Transaction step page_token failed: %v", err)
	}
}

func TestReplayPreservesPageTokenAndUnrecordedKeyFails(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))
	batch(t, l, step("INSERT INTO t (id) VALUES (10), (20)"))

	const (
		dbA   = "019512ef-0000-7000-8000-000000001111"
		histA = "55555555555555555555555555555555"
		histB = "66666666666666666666666666666666"
	)
	oldHist := makeTestHistory(t, dbA, 1, histA)
	newHist := makeTestHistory(t, dbA, 2, histB)
	origRouter := l.router
	defer func() { l.router = origRouter }()
	l.router = newMutableDBRouter(origRouter, opt.Some(oldHist), origRouter.ShardMapEpoch())

	var recordedPageToken string
	var replayedPageToken string
	batchKey := &Idempotency{
		Key:      "page-replay-batch",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{0x42},
		Response: func() ([]byte, error) { return []byte(recordedPageToken), nil },
		Replay:   func(b []byte) error { replayedPageToken = string(b); return nil },
	}
	res, meta, err := l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{
			step("INSERT INTO t (id) VALUES (30)"),
			{SQL: "SELECT id FROM t ORDER BY id", PageSize: 1},
		},
		Fit: func(rs []exec.Result) error {
			recordedPageToken = rs[1].NextPageToken
			return nil
		},
		Key:  batchKey,
		Auth: DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil || len(res) != 2 || recordedPageToken == "" || meta.Watermark == "" {
		t.Fatalf("seed batch = (len=%d, tok=%q, wm=%q, err=%v)", len(res), recordedPageToken, meta.Watermark, err)
	}
	oldBatchWM := meta.Watermark

	// Seed interactive transaction too.
	ik, _ := interactiveKey("page-replay-tx", "tx")
	var oldTxWM string
	if err := l.Transaction(t.Context(), Begin{
		Key:          ik,
		SetWatermark: func(w string) { oldTxWM = w },
		Cap:          internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		_, serr := tx.Execute(step("INSERT INTO t (id) VALUES (40)"))
		return Commit, serr
	}); err != nil || oldTxWM == "" {
		t.Fatalf("seed interactive tx = (wm=%q, err=%v)", oldTxWM, err)
	}

	// Move router to newer history.
	l.router = newMutableDBRouter(origRouter, opt.Some(newHist), origRouter.ShardMapEpoch())

	// ExecuteTx replay succeeds without and with old min_watermark, preserves
	// the recorded page token, and re-encodes the watermark under newHist.
	for _, wm := range []string{"", oldBatchWM} {
		replayedPageToken = ""
		_, rMeta, rErr := l.ExecuteBatch(t.Context(), Batch{
			Steps: []Step{
				step("INSERT INTO t (id) VALUES (30)"),
				{SQL: "SELECT id FROM t ORDER BY id", PageSize: 1},
			},
			Key:          batchKey,
			MinWatermark: wm,
			Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if rErr != nil {
			t.Fatalf("ExecuteTx replay (minWM=%q) failed: %v", wm, rErr)
		}
		if replayedPageToken != recordedPageToken {
			t.Fatalf("ExecuteTx replay (minWM=%q) page_token = %q, want preserved %q", wm, replayedPageToken, recordedPageToken)
		}
		if got := decodeWM(t, rMeta.Watermark).DatabaseHistory; got != newHist {
			t.Fatalf("ExecuteTx replay watermark history = %v, want %v", got, newHist)
		}
		var followOut queryRows
		if _, ferr := l.FencedQueryPage(WithMinWatermark(t.Context(), rMeta.Watermark), tenant.Key{}, fencetoken.Digest{}, "SELECT id FROM t ORDER BY id", nil, 0, "", &followOut, internalcap.MintLoopbackQuery()); ferr != nil {
			t.Fatalf("Query with replayed watermark failed: %v", ferr)
		}
		var pageOut queryRows
		_, perr := l.QueryPage(t.Context(), tenant.Key{}, "SELECT id FROM t ORDER BY id", nil, 1, replayedPageToken, &pageOut)
		wantReason(t, "Query with replayed pre-history page_token", perr, reasons.InvalidValue)
	}

	// Interactive BeginTx replay succeeds without and with old min_watermark.
	for _, wm := range []string{"", oldTxWM} {
		var reTxWM string
		ikAgain, got := interactiveKey("page-replay-tx", "ignored")
		ikAgain.Hash = [sha256.Size]byte{1}
		txErr := l.Transaction(t.Context(), Begin{
			Key:          ikAgain,
			MinWatermark: wm,
			SetWatermark: func(w string) { reTxWM = w },
			Cap:          internalcap.MintLoopbackDataTx(),
		}, func(*Interactive) (End, error) {
			t.Fatal("replayed BeginTx ran body")
			return Rollback, nil
		})
		if txErr != nil || !got.got {
			t.Fatalf("BeginTx replay (minWM=%q) = (%+v, err=%v)", wm, got, txErr)
		}
		if gotHist := decodeWM(t, reTxWM).DatabaseHistory; gotHist != newHist {
			t.Fatalf("BeginTx replay watermark history = %v, want %v", gotHist, newHist)
		}
	}

	// Unrecorded ExecuteTx key and BeginTx key with old min_watermark fail with
	// WATERMARK_INVALID (server_newer) and write nothing.
	missBatchKey := &Idempotency{
		Key:      "page-replay-batch-miss",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{0x43},
		Response: func() ([]byte, error) { return []byte("miss"), nil },
		Replay:   func([]byte) error { return nil },
	}
	_, _, missBatchErr := l.ExecuteBatch(t.Context(), Batch{
		Steps:        []Step{step("INSERT INTO t (id) VALUES (999)")},
		Key:          missBatchKey,
		MinWatermark: oldBatchWM,
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	wantWatermarkInvalidCause(t, "unrecorded ExecuteTx key", missBatchErr, "server_newer")

	missTxKey, _ := interactiveKey("page-replay-tx-miss", "tx")
	missTxErr := l.Transaction(t.Context(), Begin{
		Key:          missTxKey,
		MinWatermark: oldTxWM,
		Cap:          internalcap.MintLoopbackDataTx(),
	}, func(*Interactive) (End, error) {
		t.Fatal("unrecorded BeginTx with old min_watermark ran body")
		return Rollback, nil
	})
	wantWatermarkInvalidCause(t, "unrecorded BeginTx key", missTxErr, "server_newer")

	var checkOut queryRows
	if _, err := l.QueryPage(t.Context(), tenant.Key{}, "SELECT id FROM t WHERE id = 999", nil, 0, "", &checkOut); err != nil {
		t.Fatalf("verify no write: %v", err)
	}
	if len(checkOut.Rows) != 0 {
		t.Fatalf("unrecorded ExecuteTx wrote %d rows despite WATERMARK_INVALID", len(checkOut.Rows))
	}
}
