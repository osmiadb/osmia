package queryprocessor

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type spyStatsRecorder struct {
	mu                sync.Mutex
	samples           []StatementSample
	tenantQueries     []TenantQuerySample
	tenantTxs         []TenantTxSample
	watchPhase1Tenant []WatchPhase1TenantSample
}

func (s *spyStatsRecorder) RecordStatement(sample StatementSample) {
	s.mu.Lock()
	s.samples = append(s.samples, sample)
	s.mu.Unlock()
}

func (s *spyStatsRecorder) RecordTenantQuery(sample TenantQuerySample) {
	s.mu.Lock()
	s.tenantQueries = append(s.tenantQueries, sample)
	s.mu.Unlock()
}

func (s *spyStatsRecorder) RecordTenantTx(sample TenantTxSample) {
	s.mu.Lock()
	s.tenantTxs = append(s.tenantTxs, sample)
	s.mu.Unlock()
}

func (s *spyStatsRecorder) RecordWatchPhase1Tenant(sample WatchPhase1TenantSample) {
	s.mu.Lock()
	s.watchPhase1Tenant = append(s.watchPhase1Tenant, sample)
	s.mu.Unlock()
}

func (s *spyStatsRecorder) all() []StatementSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]StatementSample(nil), s.samples...)
}

func (s *spyStatsRecorder) allTenantQueries() []TenantQuerySample {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]TenantQuerySample(nil), s.tenantQueries...)
}

func (s *spyStatsRecorder) allTenantTxs() []TenantTxSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]TenantTxSample(nil), s.tenantTxs...)
}

func (s *spyStatsRecorder) allWatchPhase1Tenants() []WatchPhase1TenantSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]WatchPhase1TenantSample(nil), s.watchPhase1Tenant...)
}

type discardStatsRows struct{}

func (discardStatsRows) Columns([]exec.Column) error { return nil }
func (discardStatsRows) Row([]types.Value) error     { return nil }

func TestStatsRecorderMappingAndExclusions(t *testing.T) {
	e := newEnv(t, true)
	spy := &spyStatsRecorder{}
	l := e.startWithStats(t, clock.Real{}, spy)

	batch(t, l, step("CREATE TABLE stats_t (id INT64, note STRING, PRIMARY KEY (id))"))
	batch(t, l, step("CREATE QUEUE stats_q (id INT64)"), step("CREATE TABLE stats_hook (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO stats_q (id) VALUES (id))"))
	batch(t, l, step("INSERT INTO stats_t (id, note) VALUES (1, 'a'), (2, 'b'), (3, 'c')"))
	tagSkip, _ := ids.ParseTag("skip.dup")
	resSkip, _, err := l.ExecuteBatch(WithRequestTag(t.Context(), opt.Some(tagSkip)), Batch{
		Steps: []Step{step("INSERT INTO stats_t (id, note) VALUES (1, 'dup'), (4, 'd') ON ROW ERROR SKIP")},
		Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(resSkip) != 1 || len(resSkip[0].RowErrors) != 1 {
		t.Fatalf("expected 1 skipped row error, got %+v", resSkip)
	}
	tagPlainPage, _ := ids.ParseTag("page.plain")
	if _, err := l.QueryPage(WithRequestTag(t.Context(), opt.Some(tagPlainPage)), tenant.Key{}, "SELECT id, note FROM stats_t ORDER BY id", nil, 1, "", discardStatsRows{}); err != nil {
		t.Fatal(err)
	}
	tagSubPage, _ := ids.ParseTag("page.subquery")
	if _, err := l.QueryPage(WithRequestTag(t.Context(), opt.Some(tagSubPage)), tenant.Key{}, "SELECT id, note FROM stats_t WHERE note IN (SELECT note FROM stats_t) ORDER BY id", nil, 1, "", discardStatsRows{}); err != nil {
		t.Fatal(err)
	}
	tagUnp, _ := ids.ParseTag("query.unpaged")
	if err := l.Query(WithRequestTag(t.Context(), opt.Some(tagUnp)), tenant.Key{}, "SELECT id FROM stats_t", nil, discardStatsRows{}); err != nil {
		t.Fatal(err)
	}
	tagRO, _ := ids.ParseTag("batch.readonly")
	if _, _, err := l.ExecuteBatch(WithRequestTag(t.Context(), opt.Some(tagRO)), Batch{
		ReadOnly: true,
		Steps:    []Step{step("SELECT id FROM stats_t")},
		Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatal(err)
	}
	tagDry, _ := ids.ParseTag("batch.dryrun")
	if _, _, err := l.ExecuteBatch(WithRequestTag(t.Context(), opt.Some(tagDry)), Batch{
		DryRun: true,
		Steps:  []Step{step("INSERT INTO stats_t (id, note) VALUES (99, 'dry')")},
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatal(err)
	}
	// StartJob binds then fails with UNIMPLEMENTED and MUST record.
	tagJob, _ := ids.ParseTag("job.start")
	_, _, jobErr := l.StartJob(WithRequestTag(t.Context(), opt.Some(tagJob)), StartJobRequest{Tenant: tenant.Key{}, Fence: fencetoken.Digest{}, SQL: "START JOB DELETE FROM stats_hook", Cap: internalcap.MintLoopbackJob()}, nil)
	if jobErr == nil {
		t.Fatal("expected StartJob to return UNIMPLEMENTED")
	}
	// Syntax error MUST be excluded.
	tagBad, _ := ids.ParseTag("syntax.excluded")
	_ = l.Query(WithRequestTag(t.Context(), opt.Some(tagBad)), tenant.Key{}, "SELEC BROKEN", nil, discardStatsRows{})
	// ControlJob MUST be excluded.
	tagCJ, _ := ids.ParseTag("controljob.excluded")
	_, _ = l.ControlJob(WithRequestTag(t.Context(), opt.Some(tagCJ)), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB 'j1'", nil, internalcap.MintLoopbackJob())

	var (
		plainPage, subPage                                               StatementSample
		sawSkip, sawPlainPage, sawSubPage, sawUnp, sawRO, sawDry, sawJob bool
	)
	for _, s := range spy.all() {
		tg, _ := s.Tag.Get()
		if tg == tagBad || tg == tagCJ {
			t.Errorf("excluded operation recorded sample: %+v", s)
		}
		if s.GRPCCode == 0 && s.Reason.IsSome() {
			t.Errorf("OK sample must have nil Reason, got %+v", s)
		}
		switch tg {
		case tagSkip:
			sawSkip = true
			if s.RowErrorCount != 1 || s.ChangedCount != 1 || s.Reason.IsSome() {
				t.Errorf("skip.dup sample = %+v, want row_error_count=1 changed=1 reason=none", s)
			}
		case tagPlainPage:
			sawPlainPage = true
			plainPage = s
			if s.MaxScanBytes == 0 || s.MaxPageOrderKeyBytes == 0 {
				t.Errorf("plain paginated query missing scan/order key peaks: %+v", s)
			}
		case tagSubPage:
			sawSubPage = true
			subPage = s
			if s.MaxScanBytes == 0 || s.MaxPageOrderKeyBytes == 0 {
				t.Errorf("subquery paginated query missing scan/order key peaks: %+v", s)
			}
			if s.MaxWriteBytes != 0 || s.MaxReadRecordBytes != 0 {
				t.Errorf("Query must have zero write/read_record bytes: %+v", s)
			}
		case tagUnp:
			sawUnp = true
			if s.MaxScanBytes != 0 || s.MaxPageOrderKeyBytes != 0 || s.MaxWriteBytes != 0 || s.MaxReadRecordBytes != 0 {
				t.Errorf("unpaginated Query must have zero page/write/read_record bytes: %+v", s)
			}
		case tagRO:
			sawRO = true
			if s.MaxScanBytes != 0 || s.MaxPageOrderKeyBytes != 0 || s.MaxWriteBytes != 0 || s.MaxReadRecordBytes != 0 {
				t.Errorf("read_only batch must have zero page/write/read_record bytes: %+v", s)
			}
		case tagDry:
			sawDry = true
			if s.MaxWriteBytes == 0 || s.MaxReadRecordBytes == 0 {
				t.Errorf("dry_run writable tx INSERT must record write/read_record bytes: %+v", s)
			}
		case tagJob:
			sawJob = true
			if s.GRPCCode != uint32(connect.CodeUnimplemented) || s.Reason.IsSome() {
				t.Errorf("StartJob sample = (code=%d, reason=%+v), want UNIMPLEMENTED and nil reason", s.GRPCCode, s.Reason)
			}
		}
	}
	if !sawSkip || !sawPlainPage || !sawSubPage || !sawUnp || !sawRO || !sawDry || !sawJob {
		t.Errorf("missing expected samples: skip=%v plainPage=%v subPage=%v unp=%v ro=%v dry=%v job=%v",
			sawSkip, sawPlainPage, sawSubPage, sawUnp, sawRO, sawDry, sawJob)
	}
	if sawPlainPage && sawSubPage && subPage.MaxScanBytes != plainPage.MaxScanBytes {
		t.Errorf("subquery MaxScanBytes = %d, want PageScannedBytes == plain %d (not total ScannedBytes)", subPage.MaxScanBytes, plainPage.MaxScanBytes)
	}
}

func (s *spyStatsRecorder) reset() {
	s.mu.Lock()
	s.samples = nil
	s.tenantQueries = nil
	s.tenantTxs = nil
	s.watchPhase1Tenant = nil
	s.mu.Unlock()
}

func TestStatsFenceReplayAndInteractiveAdmissionSuppressLeaks(t *testing.T) {
	spy := &spyStatsRecorder{}
	l := newEnv(t, true).startWithStats(t, &fixedClock{t0}, spy)
	batch(t, l, step("CREATE TENANT TYPE tk_string AS STRING"), step("CREATE TABLE r (tn tk_string, k INT64, PRIMARY KEY (k)) TENANT KEY (tn)"))
	tn, err := tkString(l, "a")
	if err != nil {
		t.Fatal(err)
	}
	tok1 := testFenceToken(t, 1)
	tok2 := testFenceToken(t, 2)
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		Tenant: tn,
		Steps:  []Step{step("FENCE TENANT")},
		Fence:  tok1,
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatal(err)
	}

	// B-B9: Batch FENCE TENANT FORCE takeover with idempotency key records 1
	// sample on the first execution and 0 new samples on replay.
	spy.reset()
	replayed := false
	keyHash := sha256.Sum256([]byte("fence-force-replay"))
	mkKey := func() *Idempotency {
		return &Idempotency{
			Key:      "fence-force-replay",
			TTL:      time.Hour,
			Hash:     keyHash,
			Response: func() ([]byte, error) { return []byte("forced"), nil },
			Replay:   func(b []byte) error { replayed = string(b) == "forced"; return nil },
		}
	}
	tagFirst, _ := ids.ParseTag("fence.force.first")
	if _, _, err := l.ExecuteBatch(WithRequestTag(t.Context(), opt.Some(tagFirst)), Batch{
		Tenant: tn,
		Steps:  []Step{step("FENCE TENANT FORCE")},
		Fence:  tok2,
		Key:    mkKey(),
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatalf("first FENCE TENANT FORCE failed: %v", err)
	}
	if got := spy.all(); len(got) != 1 || got[0].GRPCCode != 0 {
		t.Fatalf("first FENCE TENANT FORCE samples = %+v, want 1 OK sample", got)
	}

	spy.reset()
	tagReplay, _ := ids.ParseTag("fence.force.replay")
	if _, _, err := l.ExecuteBatch(WithRequestTag(t.Context(), opt.Some(tagReplay)), Batch{
		Tenant: tn,
		Steps:  []Step{step("FENCE TENANT FORCE")},
		Fence:  tok2,
		Key:    mkKey(),
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil || !replayed {
		t.Fatalf("replay FENCE TENANT FORCE = (replayed=%v, err=%v), want (true, nil)", replayed, err)
	}
	if got := spy.all(); len(got) != 0 {
		t.Fatalf("replayed FENCE TENANT FORCE leaked samples: %+v", got)
	}

	// B-B10: Interactive deferred FENCE TENANT REPLACE with mismatched fence ID
	// fails with TENANT_FENCED in hooks.After and must record 0 samples.
	spy.reset()
	tagReplace, _ := ids.ParseTag("fence.replace.bad")
	err = l.Transaction(WithRequestTag(t.Context(), opt.Some(tagReplace)), Begin{
		Tenant: tn,
		Fence:  tok1,
		Tag:    opt.Some(tagReplace),
		Cap:    internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		_, e := tx.Execute(step("FENCE TENANT REPLACE CAST('ffffffff-ffff-7fff-bfff-ffffffffffff' AS UUID)"))
		return Rollback, e
	})
	wantReason(t, "interactive FENCE TENANT REPLACE wrong id", err, reasons.TenantFenced)
	if got := spy.all(); len(got) != 0 {
		t.Fatalf("rejected interactive FENCE TENANT REPLACE leaked samples: %+v", got)
	}
	if got := spy.allTenantTxs(); len(got) != 0 {
		t.Fatalf("rejected interactive FENCE TENANT REPLACE leaked tenant txs: %+v", got)
	}

	// B-B11: Interactive statically known FENCE TENANT rejected with
	// TENANT_FENCED during pre-execution admission must record 0 samples.
	spy.reset()
	tagReady, _ := ids.ParseTag("fence.ready.rejected")
	err = l.Transaction(WithRequestTag(t.Context(), opt.Some(tagReady)), Begin{
		Tenant: tn,
		Fence:  tok1,
		Tag:    opt.Some(tagReady),
		Cap:    internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		_, e := tx.Execute(step("FENCE TENANT"))
		return Rollback, e
	})
	wantReason(t, "interactive FENCE TENANT rejected", err, reasons.TenantFenced)
	if got := spy.all(); len(got) != 0 {
		t.Fatalf("rejected interactive FENCE TENANT leaked samples: %+v", got)
	}
	if got := spy.allTenantTxs(); len(got) != 0 {
		t.Fatalf("rejected interactive FENCE TENANT leaked tenant txs: %+v", got)
	}
}

func TestClassifyStatementErrParity(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		ctxErr   error
		wantCode uint32
		wantRs   opt.Val[string]
		wantSkip bool
	}{
		{name: "ok", err: nil, ctxErr: nil, wantCode: 0, wantRs: opt.None[string](), wantSkip: false},
		{name: "conflict", err: errConflict, ctxErr: nil, wantCode: 0, wantRs: opt.None[string](), wantSkip: true},
		{name: "counter_deleted", err: commitrequest.CounterDeleted{}, ctxErr: nil, wantCode: 0, wantRs: opt.None[string](), wantSkip: true},
		{name: "dberr", err: dberr.New(reasons.ObjectNotFound, "missing"), ctxErr: context.Canceled, wantCode: uint32(connect.CodeNotFound), wantRs: opt.Some(reasons.ObjectNotFound.Reason()), wantSkip: false},
		{name: "ctx_deadline_wins", err: errors.New("boom"), ctxErr: context.DeadlineExceeded, wantCode: uint32(connect.CodeDeadlineExceeded), wantRs: opt.None[string](), wantSkip: false},
		{name: "ctx_canceled", err: errors.New("boom"), ctxErr: context.Canceled, wantCode: uint32(connect.CodeCanceled), wantRs: opt.None[string](), wantSkip: false},
		{name: "err_deadline_before_ctx_canceled", err: context.DeadlineExceeded, ctxErr: context.Canceled, wantCode: uint32(connect.CodeDeadlineExceeded), wantRs: opt.None[string](), wantSkip: false},
		{name: "err_canceled", err: context.Canceled, ctxErr: nil, wantCode: uint32(connect.CodeCanceled), wantRs: opt.None[string](), wantSkip: false},
		{name: "fallback_internal", err: errors.New("unexpected bug"), ctxErr: nil, wantCode: uint32(connect.CodeInternal), wantRs: opt.None[string](), wantSkip: false},
	}
	for _, tc := range cases {
		code, rs, skip := classifyStatementErr(tc.err, tc.ctxErr)
		if code != tc.wantCode || rs != tc.wantRs || skip != tc.wantSkip {
			t.Errorf("%s: got (code=%d, reason=%+v, skip=%v), want (code=%d, reason=%+v, skip=%v)",
				tc.name, code, rs, skip, tc.wantCode, tc.wantRs, tc.wantSkip)
		}
	}
}

func TestStatsInteractiveTransactionSamples(t *testing.T) {
	spy := &spyStatsRecorder{}
	l := newEnv(t, true).startWithStats(t, clock.Real{}, spy)
	batch(t, l, step("CREATE TABLE istats (id INT64, PRIMARY KEY (id))"))
	batch(t, l, step("INSERT INTO istats (id) VALUES (1)"))
	spy.reset()

	tag, _ := ids.ParseTag("tx.interactive")
	err := l.Transaction(WithRequestTag(t.Context(), opt.Some(tag)), Begin{
		Tag: opt.Some(tag),
		Cap: internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		if _, e := tx.Execute(step("INSERT INTO istats (id) VALUES (2)")); e != nil {
			return Rollback, e
		}
		_, e := tx.Execute(step("INSERT INTO istats (id) VALUES (1)"))
		return Rollback, e
	})
	wantReason(t, "interactive duplicate PK", err, reasons.UniqueViolation)

	samples := spy.all()
	if len(samples) != 2 {
		t.Fatalf("interactive tx samples = %+v, want 2 (1 OK + 1 error)", samples)
	}
	var okCount, errCount int
	for _, s := range samples {
		if s.GRPCCode == 0 {
			okCount++
			if s.Reason.IsSome() {
				t.Errorf("interactive OK sample must have nil Reason, got %+v", s)
			}
			if s.ChangedCount != 1 {
				t.Errorf("interactive OK sample ChangedCount = %d, want 1", s.ChangedCount)
			}
		} else {
			errCount++
			if s.GRPCCode != uint32(connect.CodeAlreadyExists) || s.Reason != opt.Some(reasons.UniqueViolation.Reason()) {
				t.Errorf("interactive error sample = (code=%d, reason=%+v), want (ALREADY_EXISTS, UNIQUE_VIOLATION)", s.GRPCCode, s.Reason)
			}
		}
	}
	if okCount != 1 || errCount != 1 {
		t.Fatalf("interactive tx okCount=%d errCount=%d, want 1 and 1", okCount, errCount)
	}
}

func TestStatsMinWatermarkReopenRecordsOnce(t *testing.T) {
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
	spy := &spyStatsRecorder{}
	tProc.stats = spy

	tn, err := tkString(tProc, "wmstats")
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
		t.Fatalf("seed read_only ExecuteTx SHARED: %v", err)
	}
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

	// Query that triggers a min_watermark snapshot reopen records exactly 1 sample.
	spy.reset()
	lref.resetCounts()
	lref.arm(oldView, lsn1, lsn2)
	tagQ, _ := ids.ParseTag("wm.reopen.query")
	var out queryRows
	if _, err := tProc.FencedQueryPage(WithMinWatermark(WithRequestTag(t.Context(), opt.Some(tagQ)), wRef2), tn, fencetoken.Digest{}, "SELECT lim FROM plans WHERE id = 2", nil, 0, "", &out, internalcap.MintLoopbackQuery()); err != nil {
		t.Fatalf("Query laggingRef reopen: %v", err)
	}
	if len(out.Rows) != 1 || out.Rows[0][0].AsInt64() != 99 {
		t.Fatalf("Query laggingRef reopen rows = %v, want [[99]]", out.Rows)
	}
	if _, _, waits := lref.counts(); len(waits) == 0 || waits[0] < lsn2 {
		t.Fatalf("Query did not trigger min_watermark reopen wait >= %d: waits=%v", lsn2, waits)
	}
	if got := spy.all(); len(got) != 1 || got[0].GRPCCode != 0 || got[0].MatchedCount != 1 {
		t.Fatalf("Query laggingRef reopen samples = %+v, want 1 OK sample with MatchedCount=1", got)
	}

	// Query rejected by min_watermark before execution records 0 samples.
	spy.reset()
	tagQBad, _ := ids.ParseTag("wm.bad.query")
	_, err = tProc.FencedQueryPage(WithMinWatermark(WithRequestTag(t.Context(), opt.Some(tagQBad)), "bad-token"), tn, fencetoken.Digest{}, "SELECT lim FROM plans WHERE id = 2", nil, 0, "", &queryRows{}, internalcap.MintLoopbackQuery())
	wantReason(t, "Query invalid min_watermark", err, reasons.InvalidValue)
	if got := spy.all(); len(got) != 0 {
		t.Fatalf("rejected Query leaked samples: %+v", got)
	}

	// read_only ExecuteTx that triggers a min_watermark reopen records exactly 1 sample.
	spy.reset()
	lref.resetCounts()
	lref.arm(oldView, lsn1, lsn2)
	tagRO, _ := ids.ParseTag("wm.reopen.ro")
	res, _, err := tProc.ExecuteBatch(WithRequestTag(t.Context(), opt.Some(tagRO)), Batch{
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
	if _, _, waits := lref.counts(); len(waits) == 0 || waits[0] < lsn2 {
		t.Fatalf("read_only ExecuteTx did not trigger min_watermark reopen wait >= %d: waits=%v", lsn2, waits)
	}
	if got := spy.all(); len(got) != 1 || got[0].GRPCCode != 0 || got[0].MatchedCount != 1 {
		t.Fatalf("read_only ExecuteTx laggingRef reopen samples = %+v, want 1 OK sample with MatchedCount=1", got)
	}

	// Write ExecuteTx with step-0 FENCE TENANT that triggers a min_watermark
	// reopen emits firstAuth.sample once (3 samples total, not 4).
	tok1 := testFenceToken(t, 1)
	spy.reset()
	lref.resetCounts()
	lref.arm(oldView, lsn1, lsn2)
	tagW, _ := ids.ParseTag("wm.reopen.write")
	res, _, err = tProc.ExecuteBatch(WithRequestTag(t.Context(), opt.Some(tagW)), Batch{
		Tenant: tn,
		Fence:  tok1,
		Steps: []Step{
			step("FENCE TENANT"),
			step("SELECT lim FROM plans WHERE id = 2"),
			step("INSERT INTO items (id, v) VALUES (50, 500)"),
		},
		MinWatermark: wRef2,
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("write ExecuteTx laggingRef reopen: %v", err)
	}
	if len(res) != 3 || len(res[1].Rows) != 1 || res[1].Rows[0][0].AsInt64() != 99 {
		t.Fatalf("write ExecuteTx laggingRef reopen res = %v, want 3 steps with plans[2]=99", res)
	}
	if _, _, waits := lref.counts(); len(waits) == 0 || waits[0] < lsn2 {
		t.Fatalf("write ExecuteTx did not trigger min_watermark reopen wait >= %d: waits=%v", lsn2, waits)
	}
	got := spy.all()
	if len(got) != 3 {
		t.Fatalf("write ExecuteTx laggingRef reopen samples = %+v, want 3 (1 per step)", got)
	}
	for _, s := range got {
		if s.GRPCCode != 0 {
			t.Errorf("write ExecuteTx sample had non-OK code: %+v", s)
		}
	}

	// Write ExecuteTx with step-0 FENCE TENANT rejected by min_watermark before
	// execution records 0 samples (firstAuth.sample is not leaked).
	tok2 := testFenceToken(t, 2)
	spy.reset()
	tagWBad, _ := ids.ParseTag("wm.bad.write")
	_, _, err = tProc.ExecuteBatch(WithRequestTag(t.Context(), opt.Some(tagWBad)), Batch{
		Tenant:       tn,
		Fence:        tok2,
		Steps:        []Step{step("FENCE TENANT FORCE")},
		MinWatermark: "bad-token",
		Auth:         DataBatch(internalcap.MintLoopbackDataTx()),
	})
	wantReason(t, "write ExecuteTx invalid min_watermark", err, reasons.InvalidValue)
	if got := spy.all(); len(got) != 0 {
		t.Fatalf("rejected write ExecuteTx leaked samples: %+v", got)
	}
}
