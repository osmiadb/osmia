package queryprocessor

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func verifyStampToken(t *testing.T, r ShardRouter, tok string) ids.Stamp {
	t.Helper()
	if len(tok) != stamp.EncodedLen {
		t.Fatalf("len(stamp) = %d (%q), want %d", len(tok), tok, stamp.EncodedLen)
	}
	parsed, err := stamp.Parse(tok)
	if err != nil {
		t.Fatalf("stamp.Parse(%q): %v", tok, err)
	}
	got, err := r.VerifyStamp(parsed)
	if err != nil {
		t.Fatalf("VerifyStamp(%q): %v", tok, err)
	}
	return got
}

type stampOverrideView struct {
	View
	lt opt.Val[ids.Stamp]
}

func (v stampOverrideView) LeaderTime() opt.Val[ids.Stamp] { return v.lt }

type stampOverrideRef struct {
	Ref
	lt opt.Val[ids.Stamp]
}

func (r stampOverrideRef) View() (View, error) {
	v, err := r.Ref.View()
	if err != nil {
		return nil, err
	}
	return stampOverrideView{View: v, lt: r.lt}, nil
}

func TestSystemJobsScatterIncludesMetaLeaderTime(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED"),
		step("CREATE TABLE items (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	if _, err := executeTx(e.router.global.proc, t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO plans (id, lim) VALUES (1, 10)"),
	}, nil, nil); err != nil {
		t.Fatalf("seed SHARED plan: %v", err)
	}

	// Advance Meta Shard's committed LeaderTime well ahead of Global and all Data Shards.
	metaView, err := e.router.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	metaLSN, metaCat := metaView.LSN(), metaView.CatalogVersion()
	_ = metaView.Close()
	metaFuture := ids.StampOf(t0.Add(24 * time.Hour))
	ans, err := e.router.meta.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:           metaLSN,
		BaseCatalogVersion: ids.CatalogVersion(metaCat),
		Marks:              []commitrequest.Mark{{Key: []byte("meta_stamp_probe"), Value: commitrequest.LeaderTime}},
		MinCommitTime:      opt.Some(metaFuture),
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("meta commit = (%+v, %v), want Committed", ans, err)
	}
	<-e.router.meta.machine.Views().Wait(ans.LSN)
	metaLT, ok := e.router.meta.machine.Views().LeaderTime().Get()
	if !ok || metaLT <= metaFuture {
		t.Fatalf("meta LeaderTime = (%v, %t), want > %v", metaLT, ok, metaFuture)
	}

	// Query system.jobs (Mode 2 Scatter reading Meta + Global).
	var gotStamp string
	var rows queryRows
	ctx := WithStampReport(t.Context(), func(s string) { gotStamp = s })
	if _, err := e.query.FencedQueryPage(ctx, tenant.Key{}, fencetoken.Digest{}, "SELECT id FROM system.jobs", nil, 0, "", &rows, internalcap.MintLoopbackQuery()); err != nil {
		t.Fatalf("Query system.jobs: %v", err)
	}
	got := verifyStampToken(t, e.router, gotStamp)
	if got < metaLT {
		t.Fatalf("system.jobs stamp = %v, want >= meta LeaderTime %v", got, metaLT)
	}

	// CROSS TENANT query reading a SHARED table must include ref's LeaderTime() from mv.all.
	refFuture := metaLT + 1_000_000
	prevCross, ok := e.query.sharedRefs.CrossRef()
	if !ok {
		t.Fatal("expected CrossRef on multiEnv query processor")
	}
	crossProc, err := Start(t.Context(), Config{
		Storage:       instrumentedStorage{e.router.meta},
		Journal:       e.router.meta.log,
		Adjudicator:   &testAdjudicator{Adjudicator: e.router.meta.adj},
		Clock:         e.clock,
		Metrics:       e.metrics,
		Router:        e.router,
		Catalogs:      e.catalogs,
		ShardID:       shardmap.MetaID,
		Ref:           stampOverrideRef{Ref: prevCross.Ref(), lt: opt.Some(refFuture)},
		PendingAudits: NewPendingAudits(),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(e.clock.WallNow().Time()) },
	})
	if err != nil {
		t.Fatalf("Start crossProc: %v", err)
	}
	var crossStamp string
	var crossRows queryRows
	crossCtx := WithStampReport(t.Context(), func(s string) { crossStamp = s })
	if _, err := crossProc.FencedQueryPage(crossCtx, tenant.Key{}, fencetoken.Digest{}, "CROSS TENANT SELECT id FROM items WHERE EXISTS (SELECT 1 FROM plans WHERE id = 1)", nil, 0, "", &crossRows, internalcap.MintLoopbackQuery()); err != nil {
		t.Fatalf("CROSS TENANT SHARED Query: %v", err)
	}
	if got := verifyStampToken(t, e.router, crossStamp); got < refFuture {
		t.Fatalf("CROSS TENANT SHARED stamp = %v, want >= ref LeaderTime %v", got, refFuture)
	}
}

type recordMinCommitTimeAdj struct {
	Adjudicator
	raw         *adjudicator.Adjudicator
	mu          sync.Mutex
	reqs        []commitrequest.Request
	aloneReqs   []commitrequest.Request
	forceAlone  atomic.Int32
	dropCommit  atomic.Bool
	returnLSN   logentry.LSN
	commitCalls atomic.Int32
}

type recordingStampAlone struct {
	*adjudicator.Alone
	parent *recordMinCommitTimeAdj
}

func (r recordingStampAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	r.parent.mu.Lock()
	r.parent.aloneReqs = append(r.parent.aloneReqs, req)
	r.parent.mu.Unlock()
	return r.Alone.Commit(ctx, req)
}

func (a *recordMinCommitTimeAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	a.commitCalls.Add(1)
	a.mu.Lock()
	a.reqs = append(a.reqs, req)
	a.mu.Unlock()
	if a.forceAlone.Add(-1) >= 0 {
		return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict, LSN: req.Snapshot}, nil
	}
	ans, err := a.Adjudicator.Commit(ctx, req)
	if err == nil && ans.Kind == commitrequest.Committed && a.dropCommit.Load() {
		ans.CommitPos = opt.None[commitrequest.CommitPos]()
		ans.CommitStamp = 0
		if a.returnLSN > ans.LSN {
			ans.LSN = a.returnLSN
		}
	}
	return ans, err
}

func (a *recordMinCommitTimeAdj) Alone(ctx context.Context) (Alone, error) {
	al, err := a.raw.Alone(ctx)
	if err != nil {
		return nil, err
	}
	return recordingStampAlone{Alone: al, parent: a}, nil
}

func TestZeroRowSharedIdempotencySetsMinCommitTime(t *testing.T) {
	advanceGlobal := func(t *testing.T, gProc *Processor, router *twoShardRouter) ids.Stamp {
		t.Helper()
		gv, err := gProc.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		gLSN, gCat := gv.LSN(), gv.CatalogVersion()
		_ = gv.Close()
		future := ids.StampOf(t0.Add(12 * time.Hour))
		ans, err := gProc.adj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           gLSN,
			BaseCatalogVersion: ids.CatalogVersion(gCat),
			Marks:              []commitrequest.Mark{{Key: []byte("global_stamp_bump"), Value: commitrequest.LeaderTime}},
			MinCommitTime:      opt.Some(future),
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("advance global = (%+v, %v)", ans, err)
		}
		if err := gProc.waitApplied(t.Context(), ans.LSN); err != nil {
			t.Fatalf("waitApplied global: %v", err)
		}
		_ = router
		return ans.CommitStamp
	}

	t.Run("runConcurrent", func(t *testing.T) {
		var rec *recordMinCommitTimeAdj
		gProc, tProc, router := startTwoShardHarness(t, func(raw *adjudicator.Adjudicator) Adjudicator {
			rec = &recordMinCommitTimeAdj{Adjudicator: &testAdjudicator{Adjudicator: raw}, raw: raw}
			return rec
		})
		globalStamp := advanceGlobal(t, gProc, router)
		rec.mu.Lock()
		rec.reqs = nil
		rec.mu.Unlock()
		tn, err := tkString(tProc, "acme")
		if err != nil {
			t.Fatal(err)
		}
		key := &Idempotency{
			Key:      "k-shared-zero-conc",
			TTL:      time.Hour,
			Hash:     [sha256.Size]byte{1},
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte) error { return nil },
		}
		_, meta, err := tProc.ExecuteBatch(t.Context(), Batch{
			Tenant: tn,
			Steps:  []Step{step("UPDATE items SET v = 1 WHERE id = 999 AND EXISTS (SELECT 1 FROM plans WHERE id = 1)")},
			Key:    key,
			Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if err != nil {
			t.Fatalf("ExecuteBatch: %v", err)
		}
		rec.mu.Lock()
		reqs := append([]commitrequest.Request(nil), rec.reqs...)
		rec.mu.Unlock()
		if len(reqs) != 1 {
			t.Fatalf("commit requests = %d, want 1", len(reqs))
		}
		if got, ok := reqs[0].MinCommitTime.Get(); !ok || got < globalStamp {
			t.Fatalf("runConcurrent Request.MinCommitTime = (%v, %t), want >= %v", got, ok, globalStamp)
		}
		if got := verifyStampToken(t, router, meta.Stamp); got <= globalStamp {
			t.Fatalf("runConcurrent response stamp = %v, want > %v", got, globalStamp)
		}
	})

	t.Run("runAloneBatch", func(t *testing.T) {
		var rec *recordMinCommitTimeAdj
		gProc, tProc, router := startTwoShardHarness(t, func(raw *adjudicator.Adjudicator) Adjudicator {
			rec = &recordMinCommitTimeAdj{Adjudicator: &testAdjudicator{Adjudicator: raw}, raw: raw}
			return rec
		})
		rec.forceAlone.Store(concurrentRuns)
		globalStamp := advanceGlobal(t, gProc, router)
		tn, err := tkString(tProc, "acme")
		if err != nil {
			t.Fatal(err)
		}
		key := &Idempotency{
			Key:      "k-shared-zero-alone",
			TTL:      time.Hour,
			Hash:     [sha256.Size]byte{2},
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte) error { return nil },
		}
		_, meta, err := tProc.ExecuteBatch(t.Context(), Batch{
			Tenant: tn,
			Steps:  []Step{step("UPDATE items SET v = 1 WHERE id = 999 AND EXISTS (SELECT 1 FROM plans WHERE id = 1)")},
			Key:    key,
			Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if err != nil {
			t.Fatalf("ExecuteBatch(runAloneBatch): %v", err)
		}
		rec.mu.Lock()
		aloneReqs := append([]commitrequest.Request(nil), rec.aloneReqs...)
		rec.mu.Unlock()
		if len(aloneReqs) != 1 {
			t.Fatalf("alone commit requests = %d, want 1", len(aloneReqs))
		}
		if got, ok := aloneReqs[0].MinCommitTime.Get(); !ok || got < globalStamp {
			t.Fatalf("runAloneBatch Request.MinCommitTime = (%v, %t), want >= %v", got, ok, globalStamp)
		}
		if got := verifyStampToken(t, router, meta.Stamp); got <= globalStamp {
			t.Fatalf("runAloneBatch response stamp = %v, want > %v", got, globalStamp)
		}
	})

	t.Run("interactive", func(t *testing.T) {
		var rec *recordMinCommitTimeAdj
		gProc, tProc, router := startTwoShardHarness(t, func(raw *adjudicator.Adjudicator) Adjudicator {
			rec = &recordMinCommitTimeAdj{Adjudicator: &testAdjudicator{Adjudicator: raw}, raw: raw}
			return rec
		})
		globalStamp := advanceGlobal(t, gProc, router)
		rec.mu.Lock()
		rec.reqs = nil
		rec.mu.Unlock()
		tn, err := tkString(tProc, "acme")
		if err != nil {
			t.Fatal(err)
		}
		ik, _ := interactiveKey("k-shared-zero-tx", "tx")
		var gotStamp string
		err = tProc.Transaction(t.Context(), Begin{
			Tenant:   tn,
			Key:      ik,
			SetStamp: func(s string) { gotStamp = s },
			Cap:      internalcap.MintLoopbackDataTx(),
		}, func(tx *Interactive) (End, error) {
			_, serr := tx.Execute(step("SELECT lim FROM plans WHERE id = 1"))
			return Commit, serr
		})
		if err != nil {
			t.Fatalf("Transaction: %v", err)
		}
		rec.mu.Lock()
		reqs := append([]commitrequest.Request(nil), rec.reqs...)
		rec.mu.Unlock()
		if len(reqs) != 1 {
			t.Fatalf("interactive commit requests = %d, want 1", len(reqs))
		}
		if got, ok := reqs[0].MinCommitTime.Get(); !ok || got < globalStamp {
			t.Fatalf("interactive Request.MinCommitTime = (%v, %t), want >= %v", got, ok, globalStamp)
		}
		if got := verifyStampToken(t, router, gotStamp); got <= globalStamp {
			t.Fatalf("interactive response stamp = %v, want > %v", got, globalStamp)
		}
	})
}

func TestZeroEntryNoWriteFallsBackToSnapshotStamp(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE ids (id INT64, PRIMARY KEY (id))"))
	batch(t, l, step("INSERT INTO ids (id) VALUES (1)"))

	snapView, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	snapLT, ok := snapView.LeaderTime().Get()
	_ = snapView.Close()
	if !ok || snapLT == 0 {
		t.Fatalf("expected non-zero snapshot LeaderTime, got (%v, %t)", snapLT, ok)
	}

	origAdj := l.adj
	wrap := &noCommitPosAdjudicator{Adjudicator: origAdj, overrideLSN: 999}
	wrap.dropPos.Store(true)
	l.adj = wrap
	defer func() { l.adj = origAdj }()

	_, meta, err := l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("INSERT INTO ids (id) VALUES (2)")},
		Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("ExecuteBatch: %v", err)
	}
	if got := verifyStampToken(t, l.router, meta.Stamp); got != snapLT {
		t.Fatalf("ExecuteBatch zero-entry fallback stamp = %v, want snapshot LeaderTime %v", got, snapLT)
	}

	// Interactive commit returning CommitPos=None falls back to snapshot LeaderTime.
	v2, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	snapLT2, ok := v2.LeaderTime().Get()
	_ = v2.Close()
	if !ok || snapLT2 == 0 {
		t.Fatalf("expected non-zero snapshot LeaderTime 2, got (%v, %t)", snapLT2, ok)
	}
	var txStamp string
	err = l.Transaction(t.Context(), Begin{
		SetStamp: func(s string) { txStamp = s },
		Cap:      internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		_, serr := tx.Execute(step("INSERT INTO ids (id) VALUES (3)"))
		return Commit, serr
	})
	if err != nil {
		t.Fatalf("Transaction: %v", err)
	}
	if got := verifyStampToken(t, l.router, txStamp); got != snapLT2 {
		t.Fatalf("Transaction zero-entry fallback stamp = %v, want snapshot LeaderTime %v", got, snapLT2)
	}
}

func TestDatabaseIDNoneFailsNonWatermarkQueries(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE t_items (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	prev := e.router.identity
	e.router.identity = opt.None[stamp.Identity]()
	defer func() { e.router.identity = prev }()

	for _, sql := range []string{
		"SELECT table_name FROM system.tables",
		"CROSS TENANT SELECT id FROM t_items",
	} {
		var rows queryRows
		_, err := e.query.FencedQueryPage(t.Context(), tenant.Key{}, fencetoken.Digest{}, sql, nil, 0, "", &rows, internalcap.MintLoopbackQuery())
		wantReason(t, sql+" with DatabaseID=None", err, reasons.LeaderUnavailable)
		if len(rows.Rows) != 0 {
			t.Fatalf("%s emitted %d rows despite DatabaseID=None", sql, len(rows.Rows))
		}
	}
}

func TestIdempotencyReplayReSignsOriginalCommitPosStamp(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))

	origRouter := l.router
	newDBID, err := ids.ParseDatabaseID("01234567-89ab-cdef-0123-456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	newHistID, err := ids.ParseHistoryID("fedcba9876543210fedcba9876543210")
	if err != nil {
		t.Fatal(err)
	}
	newHist, err := ids.NewDatabaseHistory(newDBID, 2, newHistID)
	if err != nil {
		t.Fatal(err)
	}

	bKey := &Idempotency{
		Key:      "stamp-replay-batch",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{0x11},
		Response: func() ([]byte, error) { return []byte("batch-ok"), nil },
		Replay:   func([]byte) error { return nil },
	}
	_, bMeta, err := l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("INSERT INTO t (id) VALUES (1)")},
		Key:   bKey,
		Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("seed batch: %v", err)
	}
	s1 := bMeta.Stamp
	n1 := verifyStampToken(t, origRouter, s1)

	ik, _ := interactiveKey("stamp-replay-tx", "tx")
	var s2 string
	if err := l.Transaction(t.Context(), Begin{
		Key:      ik,
		SetStamp: func(s string) { s2 = s },
		Cap:      internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		_, serr := tx.Execute(step("INSERT INTO t (id) VALUES (2)"))
		return Commit, serr
	}); err != nil {
		t.Fatalf("seed interactive: %v", err)
	}
	n2 := verifyStampToken(t, origRouter, s2)
	if s1 >= s2 || s1[:stamp.PrefixLen] != s2[:stamp.PrefixLen] {
		t.Fatalf("initial stamps out of order: s1=%q s2=%q", s1, s2)
	}

	// Advance shard with another write so snapshot stamp is strictly newer than s2.
	_, w3, err := l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("INSERT INTO t (id) VALUES (3)")},
		Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("later write: %v", err)
	}
	if s2 >= w3.Stamp {
		t.Fatalf("later write %q not > s2 %q", w3.Stamp, s2)
	}

	// Same-history replays return byte-identical s1 and s2.
	_, rbSame, err := l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("INSERT INTO t (id) VALUES (1)")},
		Key:   bKey,
		Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil || rbSame.Stamp != s1 {
		t.Fatalf("same-history batch replay = (%q, %v), want %q", rbSame.Stamp, err, s1)
	}
	var rtSame string
	ikAgain, got := interactiveKey("stamp-replay-tx", "ignored")
	ikAgain.Hash = [sha256.Size]byte{1}
	if err := l.Transaction(t.Context(), Begin{
		Key:      ikAgain,
		SetStamp: func(s string) { rtSame = s },
		Cap:      internalcap.MintLoopbackDataTx(),
	}, func(*Interactive) (End, error) {
		t.Fatal("replayed BeginTx ran body")
		return Rollback, nil
	}); err != nil || !got.got || rtSame != s2 {
		t.Fatalf("same-history interactive replay = (%q, got=%v, err=%v), want %q", rtSame, got.got, err, s2)
	}

	// Rotate history + signing key; replays re-sign original CommitPos.Stamp.
	newRouter := newMutableDBRouter(origRouter, opt.Some(newHist), origRouter.ShardMapEpoch())
	l.router = newRouter
	_, rbNew, err := l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("INSERT INTO t (id) VALUES (1)")},
		Key:   bKey,
		Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("new-history batch replay: %v", err)
	}
	var rtNew string
	ikNew, gotNew := interactiveKey("stamp-replay-tx", "ignored")
	ikNew.Hash = [sha256.Size]byte{1}
	if err := l.Transaction(t.Context(), Begin{
		Key:      ikNew,
		SetStamp: func(s string) { rtNew = s },
		Cap:      internalcap.MintLoopbackDataTx(),
	}, func(*Interactive) (End, error) {
		t.Fatal("replayed BeginTx ran body")
		return Rollback, nil
	}); err != nil || !gotNew.got {
		t.Fatalf("new-history interactive replay = (got=%v, err=%v)", gotNew.got, err)
	}
	if rbNew.Stamp[:stamp.PrefixLen] == s1[:stamp.PrefixLen] || rtNew[:stamp.PrefixLen] == s2[:stamp.PrefixLen] {
		t.Fatalf("replayed stamps kept old prefix: rbNew=%q rtNew=%q", rbNew.Stamp, rtNew)
	}
	if rbNew.Stamp[:stamp.PrefixLen] != rtNew[:stamp.PrefixLen] || rbNew.Stamp >= rtNew {
		t.Fatalf("re-signed stamps broke prefix/order: rbNew=%q rtNew=%q", rbNew.Stamp, rtNew)
	}
	if verifyStampToken(t, newRouter, rbNew.Stamp) != n1 || verifyStampToken(t, newRouter, rtNew) != n2 {
		t.Fatalf("re-signed raw stamps did not preserve (%v, %v)", n1, n2)
	}
}

type countingSignRouter struct {
	ShardRouter
	signs atomic.Uint64
}

func (r *countingSignRouter) SignStamp(st ids.Stamp) (string, error) {
	r.signs.Add(1)
	return r.ShardRouter.SignStamp(st)
}

func TestResponseStampAndReplayWorkScaling(t *testing.T) {
	sizes := workmeter.Sizes{Small: 10, Large: 500}
	type warmCase struct {
		l    *Processor
		cr   *countingSignRouter
		bKey *Idempotency
		seq  int
	}
	setup := func(t *testing.T, op string, n int) *warmCase {
		t.Helper()
		e := newEnv(t, true)
		l := e.start(t, &fixedClock{t0})
		batch(t, l, step("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"))
		for i := range n {
			batch(t, l, step(fmt.Sprintf("INSERT INTO items (id, v) VALUES (%d, 'row-%d')", i, i)))
		}
		cr := &countingSignRouter{ShardRouter: l.router}
		l.router = cr
		bKey := &Idempotency{
			Key:      "scale-batch",
			TTL:      time.Hour,
			Hash:     [sha256.Size]byte{0x22},
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte) error { return nil },
		}
		ik, _ := interactiveKey("scale-tx", "tx")

		switch op {
		case "batch_replay":
			if _, _, err := l.ExecuteBatch(t.Context(), Batch{
				Steps: []Step{step("SELECT id, v FROM items ORDER BY id"), step("INSERT INTO items (id, v) VALUES (99999, 'seed')")},
				Key:   bKey,
				Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
			}); err != nil {
				t.Fatal(err)
			}
		case "interactive_replay":
			if err := l.Transaction(t.Context(), Begin{Key: ik, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
				_, serr := tx.Execute(step("INSERT INTO items (id, v) VALUES (99999, 'seed')"))
				return Commit, serr
			}); err != nil {
				t.Fatal(err)
			}
		}
		cr.signs.Store(0)
		return &warmCase{l: l, cr: cr, bKey: bKey}
	}
	runOp := func(t *testing.T, op string, n int, wc *warmCase) uint64 {
		t.Helper()
		wc.seq++
		wc.cr.signs.Store(0)
		switch op {
		case "query":
			var rows queryRows
			var got string
			ctx := WithStampReport(t.Context(), func(s string) { got = s })
			if _, err := wc.l.FencedQueryPage(ctx, tenant.Key{}, fencetoken.Digest{}, "SELECT id, v FROM items ORDER BY id", nil, 0, "", &rows, internalcap.MintLoopbackQuery()); err != nil {
				t.Fatal(err)
			}
			if len(rows.Rows) != n || got == "" {
				t.Fatalf("query rows=%d want %d, stamp=%q", len(rows.Rows), n, got)
			}
		case "batch_write":
			var got exec.Result
			_, meta, err := wc.l.ExecuteBatch(t.Context(), Batch{
				Steps: []Step{step("SELECT id, v FROM items ORDER BY id"), step(fmt.Sprintf("UPDATE items SET v = 'w-%d' WHERE id = 0", wc.seq))},
				Fit:   func(rs []exec.Result) error { got = rs[0]; return nil },
				Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
			})
			if err != nil || len(got.Rows) != n || meta.Stamp == "" {
				t.Fatalf("batch_write rows=%d stamp=%q err=%v", len(got.Rows), meta.Stamp, err)
			}
		case "batch_read_only":
			rs, meta, err := wc.l.ExecuteBatch(t.Context(), Batch{
				Steps:    []Step{step("SELECT id, v FROM items ORDER BY id")},
				ReadOnly: true,
				Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
			})
			if err != nil || len(rs[0].Rows) != n || meta.Stamp == "" {
				t.Fatalf("batch_read_only rows=%d stamp=%q err=%v", len(rs[0].Rows), meta.Stamp, err)
			}
		case "batch_dry_run":
			rs, meta, err := wc.l.ExecuteBatch(t.Context(), Batch{
				Steps:  []Step{step("SELECT id, v FROM items ORDER BY id"), step("INSERT INTO items (id, v) VALUES (99999, 'd')")},
				DryRun: true,
				Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
			})
			if err != nil || len(rs[0].Rows) != n || meta.Stamp == "" {
				t.Fatalf("batch_dry_run rows=%d stamp=%q err=%v", len(rs[0].Rows), meta.Stamp, err)
			}
		case "batch_replay":
			_, meta, err := wc.l.ExecuteBatch(t.Context(), Batch{
				Steps: []Step{step("SELECT id, v FROM items ORDER BY id"), step("INSERT INTO items (id, v) VALUES (99999, 'seed')")},
				Key:   wc.bKey,
				Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
			})
			if err != nil || meta.Stamp == "" {
				t.Fatalf("batch_replay stamp=%q err=%v", meta.Stamp, err)
			}
		case "interactive_write":
			var got string
			err := wc.l.Transaction(t.Context(), Begin{
				SetStamp: func(s string) { got = s },
				Cap:      internalcap.MintLoopbackDataTx(),
			}, func(tx *Interactive) (End, error) {
				if _, serr := tx.Execute(step("SELECT id, v FROM items ORDER BY id")); serr != nil {
					return Rollback, serr
				}
				_, serr := tx.Execute(step(fmt.Sprintf("UPDATE items SET v = 'i-%d' WHERE id = 0", wc.seq)))
				return Commit, serr
			})
			if err != nil || got == "" {
				t.Fatalf("interactive_write stamp=%q err=%v", got, err)
			}
		case "interactive_replay":
			var got string
			ikAgain, seen := interactiveKey("scale-tx", "ignored")
			ikAgain.Hash = [sha256.Size]byte{1}
			err := wc.l.Transaction(t.Context(), Begin{
				Key:      ikAgain,
				SetStamp: func(s string) { got = s },
				Cap:      internalcap.MintLoopbackDataTx(),
			}, func(*Interactive) (End, error) {
				t.Fatal("replayed BeginTx ran body")
				return Rollback, nil
			})
			if err != nil || !seen.got || got == "" {
				t.Fatalf("interactive_replay got=%v stamp=%q err=%v", seen.got, got, err)
			}
		}
		calls := wc.cr.signs.Load()
		if calls != 1 {
			t.Fatalf("%s(n=%d): SignStamp calls = %d, want 1", op, n, calls)
		}
		return calls
	}

	for _, op := range []string{"query", "batch_write", "batch_read_only", "batch_dry_run", "batch_replay", "interactive_write", "interactive_replay"} {
		t.Run(op, func(t *testing.T) {
			t.Run("cold", func(t *testing.T) {
				workmeter.Check(t, op+" cold SignStamp calls", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
					wc := setup(t, op, n)
					return runOp(t, op, n, wc)
				})
			})
			t.Run("warm", func(t *testing.T) {
				warm := map[int]*warmCase{
					sizes.Small: setup(t, op, sizes.Small),
					sizes.Large: setup(t, op, sizes.Large),
				}
				for _, n := range []int{sizes.Small, sizes.Large} {
					runOp(t, op, n, warm[n])
				}
				workmeter.Check(t, op+" warm SignStamp calls", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
					return runOp(t, op, n, warm[n])
				})
			})
		})
	}
}

func flipHexAt(s string, idx int) string {
	b := []byte(s)
	if b[idx] == '0' {
		b[idx] = '1'
	} else {
		b[idx] = '0'
	}
	return string(b)
}

func TestAfterStampValidationOrderAndBounds(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"))
	batch(t, l, step("INSERT INTO items (id, v) VALUES (1, 'seed')"))

	dbA, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-00000000a001")
	if err != nil {
		t.Fatal(err)
	}
	dbB, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-00000000b002")
	if err != nil {
		t.Fatal(err)
	}
	h1, err := ids.ParseHistoryID("11111111111111111111111111111111")
	if err != nil {
		t.Fatal(err)
	}
	h2, err := ids.ParseHistoryID("22222222222222222222222222222222")
	if err != nil {
		t.Fatal(err)
	}
	curHist, err := ids.NewDatabaseHistory(dbA, 2, h2)
	if err != nil {
		t.Fatal(err)
	}
	otherDBHist, err := ids.NewDatabaseHistory(dbB, 2, h2)
	if err != nil {
		t.Fatal(err)
	}
	olderHist, err := ids.NewDatabaseHistory(dbA, 1, h1)
	if err != nil {
		t.Fatal(err)
	}
	newerHist, err := ids.NewDatabaseHistory(dbA, 3, h1)
	if err != nil {
		t.Fatal(err)
	}
	sameNumOtherHist, err := ids.NewDatabaseHistory(dbA, 2, h1)
	if err != nil {
		t.Fatal(err)
	}

	origRouter := l.router
	curRouter := newMutableDBRouter(origRouter, opt.Some(curHist), origRouter.ShardMapEpoch())
	l.router = curRouter
	defer func() { l.router = origRouter }()

	signWith := func(dh ids.DatabaseHistory, st ids.Stamp) string {
		t.Helper()
		id, err := randomStampIdentity(dh)
		if err != nil {
			t.Fatal(err)
		}
		tok, err := id.Sign(st)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}

	validTok, err := curRouter.SignStamp(ids.StampOf(t0.Add(time.Minute)))
	if err != nil {
		t.Fatal(err)
	}
	maxStampTok, err := curRouter.SignStamp(stamp.MaxStamp)
	if err != nil {
		t.Fatal(err)
	}
	belowMinTok, err := curRouter.SignStamp(stamp.MinStamp - 1)
	if err != nil {
		t.Fatal(err)
	}
	maxAfterTok, err := curRouter.SignStamp(stamp.MaxAfterStamp)
	if err != nil {
		t.Fatal(err)
	}
	minStampTok, err := curRouter.SignStamp(stamp.MinStamp)
	if err != nil {
		t.Fatal(err)
	}

	// Valid boundary values pass decodeAfterStampForRequest.
	if got, err := decodeAfterStampForRequest(l, maxAfterTok); err != nil || got != stamp.MaxAfterStamp {
		t.Fatalf("MaxAfterStamp = (%v, %v), want (%v, nil)", got, err, stamp.MaxAfterStamp)
	}
	if got, err := decodeAfterStampForRequest(l, minStampTok); err != nil || got != stamp.MinStamp {
		t.Fatalf("MinStamp = (%v, %v), want (%v, nil)", got, err, stamp.MinStamp)
	}

	// Step 1: bad format beats wrong history and never echoes raw bytes.
	const badSecret = "BAD_STAMP_SECRET_999"
	for _, raw := range []string{
		"not-a-stamp-" + badSecret,
		"s2." + validTok[3:],
		strings.ToUpper(signWith(otherDBHist, ids.StampOf(t0))),
	} {
		_, _, err := l.ExecuteBatch(t.Context(), Batch{
			Steps:      []Step{step("INSERT INTO items (id, v) VALUES (99, 'nope')")},
			AfterStamp: raw,
			Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
		})
		wantReason(t, "bad format", err, reasons.InvalidValue)
		if strings.Contains(err.Error(), raw) || strings.Contains(err.Error(), badSecret) {
			t.Fatalf("error leaked raw after_stamp: %q", err.Error())
		}
	}

	// Step 2: history mismatch beats bad HMAC and carries exact watermarkCause.
	for _, tc := range []struct {
		name      string
		raw       string
		wantCause string
		wantSub   string
	}{
		{"different_db", flipHexAt(signWith(otherDBHist, ids.StampOf(t0)), stamp.EncodedLen-1), "different_database", ""},
		{"same_num_diff_hist", flipHexAt(signWith(sameNumOtherHist, ids.StampOf(t0)), stamp.EncodedLen-1), "different_database", ""},
		{"server_newer", flipHexAt(signWith(olderHist, ids.StampOf(t0)), stamp.EncodedLen-1), "server_newer", "drop the old stamp and send the request without it"},
		{"server_older", flipHexAt(signWith(newerHist, ids.StampOf(t0)), stamp.EncodedLen-1), "server_older", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := l.ExecuteBatch(t.Context(), Batch{
				Steps:      []Step{step("INSERT INTO items (id, v) VALUES (99, 'nope')")},
				AfterStamp: tc.raw,
				Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
			})
			wantWatermarkInvalidCause(t, tc.name, err, tc.wantCause, tc.raw)
			if tc.wantSub != "" && !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("message %q missing %q", err.Error(), tc.wantSub)
			}
		})
	}

	// Step 3: current history with 1-bit flipped payload or MAC -> INVALID_VALUE.
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"flipped_payload", flipHexAt(validTok, stamp.PrefixLen+2)},
		{"flipped_mac", flipHexAt(validTok, stamp.EncodedLen-1)},
	} {
		_, _, err := l.ExecuteBatch(t.Context(), Batch{
			Steps:      []Step{step("INSERT INTO items (id, v) VALUES (99, 'nope')")},
			AfterStamp: tc.raw,
			Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
		})
		wantReason(t, tc.name, err, reasons.InvalidValue)
		if strings.Contains(err.Error(), tc.raw) {
			t.Fatalf("%s leaked raw token: %q", tc.name, err.Error())
		}
	}

	// Step 4: authentically signed MaxStamp and MinStamp-1 -> INVALID_VALUE.
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"max_stamp", maxStampTok},
		{"below_min_stamp", belowMinTok},
	} {
		_, _, err := l.ExecuteBatch(t.Context(), Batch{
			Steps:      []Step{step("INSERT INTO items (id, v) VALUES (99, 'nope')")},
			AfterStamp: tc.raw,
			Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
		})
		wantReason(t, tc.name, err, reasons.InvalidValue)
	}

	// Value-receiver sumtype fail-closed default check for typed-nil and nil.
	for _, bad := range []historyRelation{(*historySame)(nil), (*historyDifferentDatabase)(nil), nil} {
		err := checkHistoryRelation(bad, "after_stamp", "drop the old stamp and send the request without it")
		wantReason(t, "bad historyRelation", err, reasons.Internal)
	}

	// ExecuteBatch rejects read_only, dry_run, and catalog batches with after_stamp.
	for _, tc := range []struct {
		name string
		b    Batch
	}{
		{"read_only", Batch{Steps: []Step{step("SELECT 1")}, ReadOnly: true, AfterStamp: validTok, Auth: DataBatch(internalcap.MintLoopbackDataTx())}},
		{"dry_run", Batch{Steps: []Step{step("INSERT INTO items (id, v) VALUES (99, 'd')")}, DryRun: true, AfterStamp: validTok, Auth: DataBatch(internalcap.MintLoopbackDataTx())}},
		{"catalog", Batch{Steps: []Step{step("CREATE TABLE x (id INT64, PRIMARY KEY (id))")}, AfterStamp: validTok, Auth: CatalogBatch(internalcap.MintLoopbackCatalogTx())}},
	} {
		_, _, err := l.ExecuteBatch(t.Context(), tc.b)
		wantReason(t, tc.name, err, reasons.InvalidRequest)
	}

	// 0-row write without idempotency_key still validates after_stamp and fails
	// before SQL execution; with valid after_stamp it writes nothing and returns snapshot stamp.
	_, _, err = l.ExecuteBatch(t.Context(), Batch{
		Steps:      []Step{step("UPDATE items SET v = 'x' WHERE id = 999")},
		AfterStamp: maxStampTok,
		Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
	})
	wantReason(t, "0-row write bad after_stamp", err, reasons.InvalidValue)

	var errStepsCalled bool
	_, _, err = l.ExecuteBatch(t.Context(), Batch{
		Steps:      []Step{step("INSERT INTO items (id, v) VALUES (99, 'x')")},
		Fit:        func([]exec.Result) error { errStepsCalled = true; return nil },
		AfterStamp: maxStampTok,
		Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
	})
	wantReason(t, "invalid after_stamp before fit", err, reasons.InvalidValue)
	if errStepsCalled {
		t.Fatal("SQL steps ran despite invalid after_stamp")
	}

	snapView, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	snapLT, ok := snapView.LeaderTime().Get()
	_ = snapView.Close()
	if !ok {
		t.Fatal("missing snapshot LeaderTime")
	}
	_, zMeta, err := l.ExecuteBatch(t.Context(), Batch{
		Steps:      []Step{step("UPDATE items SET v = 'x' WHERE id = 999")},
		AfterStamp: validTok,
		Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("0-row write valid after_stamp: %v", err)
	}
	if got := verifyStampToken(t, curRouter, zMeta.Stamp); got != snapLT {
		t.Fatalf("0-row write stamp = %v, want snapshot %v (must not advance)", got, snapLT)
	}

	// Recorded replay ignores old-history / malformed after_stamp and re-signs original stamp.
	var bKeyReplayed bool
	bKey := &Idempotency{
		Key:      "k-after-stamp-replay",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{0x55},
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { bKeyReplayed = true; return nil },
	}
	_, seedMeta, err := l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("INSERT INTO items (id, v) VALUES (2, 'two')")},
		Key:   bKey,
		Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatal(err)
	}
	_, repMeta, err := l.ExecuteBatch(t.Context(), Batch{
		Steps:      []Step{step("INSERT INTO items (id, v) VALUES (2, 'two')")},
		Key:        bKey,
		AfterStamp: signWith(olderHist, ids.StampOf(t0)),
		Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil || !bKeyReplayed || repMeta.Stamp != seedMeta.Stamp {
		t.Fatalf("replay with old after_stamp = (replayed=%t, stamp=%q, err=%v), want %q", bKeyReplayed, repMeta.Stamp, err, seedMeta.Stamp)
	}
}

func TestAfterStampRunAloneBatchMinCommitTime(t *testing.T) {
	advanceGlobal := func(t *testing.T, gProc *Processor, offset time.Duration) ids.Stamp {
		t.Helper()
		gv, err := gProc.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		gLSN, gCat := gv.LSN(), gv.CatalogVersion()
		_ = gv.Close()
		future := ids.StampOf(t0.Add(offset))
		ans, err := gProc.adj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           gLSN,
			BaseCatalogVersion: ids.CatalogVersion(gCat),
			Marks:              []commitrequest.Mark{{Key: []byte("global_alone_bump"), Value: commitrequest.LeaderTime}},
			MinCommitTime:      opt.Some(future),
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("advance global = (%+v, %v)", ans, err)
		}
		if err := gProc.waitApplied(t.Context(), ans.LSN); err != nil {
			t.Fatalf("waitApplied global: %v", err)
		}
		return ans.CommitStamp
	}

	t.Run("after_stamp_gt_shared", func(t *testing.T) {
		var rec *recordMinCommitTimeAdj
		gProc, tProc, router := startTwoShardHarness(t, func(raw *adjudicator.Adjudicator) Adjudicator {
			rec = &recordMinCommitTimeAdj{Adjudicator: &testAdjudicator{Adjudicator: raw}, raw: raw}
			return rec
		})
		globalStamp := advanceGlobal(t, gProc, 12*time.Hour)
		afterStamp := globalStamp + 5_000_000
		tok, err := router.SignStamp(afterStamp)
		if err != nil {
			t.Fatal(err)
		}
		rec.forceAlone.Store(concurrentRuns)
		tn, err := tkString(tProc, "acme")
		if err != nil {
			t.Fatal(err)
		}
		_, meta, err := tProc.ExecuteBatch(t.Context(), Batch{
			Tenant:     tn,
			Steps:      []Step{step("INSERT INTO items (id, v) VALUES (501, 1)")},
			AfterStamp: tok,
			Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if err != nil {
			t.Fatalf("ExecuteBatch(runAloneBatch after_stamp): %v", err)
		}
		rec.mu.Lock()
		aloneReqs := append([]commitrequest.Request(nil), rec.aloneReqs...)
		rec.mu.Unlock()
		if len(aloneReqs) != 1 {
			t.Fatalf("alone commit requests = %d, want 1", len(aloneReqs))
		}
		if got := aloneReqs[0].MinCommitTime; got != opt.Some(afterStamp) {
			t.Fatalf("runAloneBatch Request.MinCommitTime = %v, want Some(%v)", got, afterStamp)
		}
		if got := verifyStampToken(t, router, meta.Stamp); got != afterStamp.Next() {
			t.Fatalf("runAloneBatch stamp = %v, want %v", got, afterStamp.Next())
		}
	})

	t.Run("zero_row_shared_idempotency_after_lt_shared", func(t *testing.T) {
		var rec *recordMinCommitTimeAdj
		gProc, tProc, router := startTwoShardHarness(t, func(raw *adjudicator.Adjudicator) Adjudicator {
			rec = &recordMinCommitTimeAdj{Adjudicator: &testAdjudicator{Adjudicator: raw}, raw: raw}
			return rec
		})
		globalStamp := advanceGlobal(t, gProc, 12*time.Hour)
		afterStamp := globalStamp - 1_000_000
		tok, err := router.SignStamp(afterStamp)
		if err != nil {
			t.Fatal(err)
		}
		rec.forceAlone.Store(concurrentRuns)
		tn, err := tkString(tProc, "acme")
		if err != nil {
			t.Fatal(err)
		}
		key := &Idempotency{
			Key:      "k-alone-after-lt-shared",
			TTL:      time.Hour,
			Hash:     [sha256.Size]byte{0x31},
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte) error { return nil },
		}
		_, meta, err := tProc.ExecuteBatch(t.Context(), Batch{
			Tenant:     tn,
			Steps:      []Step{step("UPDATE items SET v = 1 WHERE id = 999 AND EXISTS (SELECT 1 FROM plans WHERE id = 1)")},
			Key:        key,
			AfterStamp: tok,
			Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if err != nil {
			t.Fatalf("ExecuteBatch(runAloneBatch zero-row): %v", err)
		}
		rec.mu.Lock()
		aloneReqs := append([]commitrequest.Request(nil), rec.aloneReqs...)
		rec.mu.Unlock()
		if len(aloneReqs) != 1 {
			t.Fatalf("alone commit requests = %d, want 1", len(aloneReqs))
		}
		if got := aloneReqs[0].MinCommitTime; got != opt.Some(globalStamp) {
			t.Fatalf("runAloneBatch Request.MinCommitTime = %v, want Some(%v)", got, globalStamp)
		}
		if got := verifyStampToken(t, router, meta.Stamp); got != globalStamp.Next() {
			t.Fatalf("runAloneBatch stamp = %v, want %v", got, globalStamp.Next())
		}
	})

	t.Run("zero_row_shared_idempotency_after_gt_shared", func(t *testing.T) {
		var rec *recordMinCommitTimeAdj
		gProc, tProc, router := startTwoShardHarness(t, func(raw *adjudicator.Adjudicator) Adjudicator {
			rec = &recordMinCommitTimeAdj{Adjudicator: &testAdjudicator{Adjudicator: raw}, raw: raw}
			return rec
		})
		globalStamp := advanceGlobal(t, gProc, 12*time.Hour)
		afterStamp := globalStamp + 5_000_000
		tok, err := router.SignStamp(afterStamp)
		if err != nil {
			t.Fatal(err)
		}
		rec.forceAlone.Store(concurrentRuns)
		tn, err := tkString(tProc, "acme")
		if err != nil {
			t.Fatal(err)
		}
		key := &Idempotency{
			Key:      "k-alone-after-gt-shared",
			TTL:      time.Hour,
			Hash:     [sha256.Size]byte{0x32},
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte) error { return nil },
		}
		_, meta, err := tProc.ExecuteBatch(t.Context(), Batch{
			Tenant:     tn,
			Steps:      []Step{step("UPDATE items SET v = 1 WHERE id = 999 AND EXISTS (SELECT 1 FROM plans WHERE id = 1)")},
			Key:        key,
			AfterStamp: tok,
			Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if err != nil {
			t.Fatalf("ExecuteBatch(runAloneBatch zero-row after>shared): %v", err)
		}
		rec.mu.Lock()
		aloneReqs := append([]commitrequest.Request(nil), rec.aloneReqs...)
		rec.mu.Unlock()
		if len(aloneReqs) != 1 {
			t.Fatalf("alone commit requests = %d, want 1", len(aloneReqs))
		}
		if got := aloneReqs[0].MinCommitTime; got != opt.Some(afterStamp) {
			t.Fatalf("runAloneBatch Request.MinCommitTime = %v, want Some(%v)", got, afterStamp)
		}
		if got := verifyStampToken(t, router, meta.Stamp); got != afterStamp.Next() {
			t.Fatalf("runAloneBatch stamp = %v, want %v", got, afterStamp.Next())
		}
	})
}

type countingVerifyRouter struct {
	ShardRouter
	verifies atomic.Uint64
}

func (r *countingVerifyRouter) VerifyStamp(p stamp.Parsed) (ids.Stamp, error) {
	r.verifies.Add(1)
	return r.ShardRouter.VerifyStamp(p)
}

func TestAfterStampRouterVerifyWorkScaling(t *testing.T) {
	sizes := workmeter.Sizes{Small: 16, Large: 256}
	otherDB, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-00000000c003")
	if err != nil {
		t.Fatal(err)
	}
	otherHistID, err := ids.ParseHistoryID("33333333333333333333333333333333")
	if err != nil {
		t.Fatal(err)
	}
	otherHist, err := ids.NewDatabaseHistory(otherDB, 1, otherHistID)
	if err != nil {
		t.Fatal(err)
	}
	otherID, err := randomStampIdentity(otherHist)
	if err != nil {
		t.Fatal(err)
	}
	badHistTok, err := otherID.Sign(ids.StampOf(t0.Add(time.Minute)))
	if err != nil {
		t.Fatal(err)
	}

	type warmCase struct {
		l        *Processor
		vr       *countingVerifyRouter
		validTok string
		bKey     *Idempotency
		replayed bool
		seq      int
	}
	setup := func(t *testing.T, op string, n int) *warmCase {
		t.Helper()
		e := newEnv(t, true)
		l := e.start(t, &fixedClock{t0})
		batch(t, l, step("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"))
		for i := range n {
			batch(t, l, step(fmt.Sprintf("INSERT INTO items (id, v) VALUES (%d, 'row-%d')", i, i)))
		}
		validTok, err := l.router.SignStamp(ids.StampOf(t0.Add(time.Minute)))
		if err != nil {
			t.Fatal(err)
		}
		vr := &countingVerifyRouter{ShardRouter: l.router}
		l.router = vr
		wc := &warmCase{l: l, vr: vr, validTok: validTok}
		wc.bKey = &Idempotency{
			Key:      "scale-after-stamp-replay",
			TTL:      time.Hour,
			Hash:     [sha256.Size]byte{0x44},
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte) error { wc.replayed = true; return nil },
		}
		if op == "recorded_replay" {
			if _, _, err := l.ExecuteBatch(t.Context(), Batch{
				Steps: []Step{step("INSERT INTO items (id, v) VALUES (99999, 'seed')")},
				Key:   wc.bKey,
				Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
			}); err != nil {
				t.Fatal(err)
			}
		}
		vr.verifies.Store(0)
		return wc
	}
	runOp := func(t *testing.T, op string, n int, wc *warmCase) uint64 {
		t.Helper()
		wc.seq++
		wc.vr.verifies.Store(0)
		switch op {
		case "valid_write":
			_, meta, err := wc.l.ExecuteBatch(t.Context(), Batch{
				Steps:      []Step{step(fmt.Sprintf("UPDATE items SET v = 'w-%d' WHERE id = 0", wc.seq))},
				AfterStamp: wc.validTok,
				Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
			})
			if err != nil || meta.Stamp == "" {
				t.Fatalf("valid_write(n=%d) = (%q, %v)", n, meta.Stamp, err)
			}
		case "recorded_replay":
			wc.replayed = false
			_, meta, err := wc.l.ExecuteBatch(t.Context(), Batch{
				Steps:      []Step{step("INSERT INTO items (id, v) VALUES (99999, 'seed')")},
				Key:        wc.bKey,
				AfterStamp: wc.validTok,
				Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
			})
			if err != nil || !wc.replayed || meta.Stamp == "" {
				t.Fatalf("recorded_replay(n=%d) = (replayed=%t, stamp=%q, err=%v)", n, wc.replayed, meta.Stamp, err)
			}
		case "bad_format":
			_, _, err := wc.l.ExecuteBatch(t.Context(), Batch{
				Steps:      []Step{step("UPDATE items SET v = 'bad' WHERE id = 0")},
				AfterStamp: "bad-format",
				Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
			})
			wantReason(t, "bad_format", err, reasons.InvalidValue)
		case "bad_history":
			_, _, err := wc.l.ExecuteBatch(t.Context(), Batch{
				Steps:      []Step{step("UPDATE items SET v = 'bad' WHERE id = 0")},
				AfterStamp: badHistTok,
				Auth:       DataBatch(internalcap.MintLoopbackDataTx()),
			})
			wantReason(t, "bad_history", err, reasons.WatermarkInvalid)
		}
		calls := wc.vr.verifies.Load()
		want := uint64(0)
		if op == "valid_write" {
			want = 1
		}
		if calls != want {
			t.Fatalf("%s(n=%d): VerifyStamp calls = %d, want %d", op, n, calls, want)
		}
		return calls
	}

	for _, op := range []string{"valid_write", "recorded_replay", "bad_format", "bad_history"} {
		t.Run(op, func(t *testing.T) {
			t.Run("cold", func(t *testing.T) {
				workmeter.Check(t, op+" cold VerifyStamp calls", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
					wc := setup(t, op, n)
					return runOp(t, op, n, wc)
				})
			})
			t.Run("warm", func(t *testing.T) {
				warm := map[int]*warmCase{
					sizes.Small: setup(t, op, sizes.Small),
					sizes.Large: setup(t, op, sizes.Large),
				}
				for _, n := range []int{sizes.Small, sizes.Large} {
					runOp(t, op, n, warm[n])
				}
				workmeter.Check(t, op+" warm VerifyStamp calls", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
					return runOp(t, op, n, warm[n])
				})
			})
		})
	}
}
