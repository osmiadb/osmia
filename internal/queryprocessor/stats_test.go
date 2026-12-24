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
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type spyStatsRecorder struct {
	mu      sync.Mutex
	samples []StatementSample
}

func (s *spyStatsRecorder) RecordStatement(sample StatementSample) {
	s.mu.Lock()
	s.samples = append(s.samples, sample)
	s.mu.Unlock()
}

func (s *spyStatsRecorder) all() []StatementSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]StatementSample(nil), s.samples...)
}

type discardStatsRows struct{}

func (discardStatsRows) Columns([]exec.Column) error { return nil }
func (discardStatsRows) Row([]types.Value) error     { return nil }

func TestStatsRecorderMappingAndExclusions(t *testing.T) {
	e := newEnv(t, true)
	spy := &spyStatsRecorder{}
	l := e.startWithStats(t, clock.Real{}, spy)

	batch(t, l, step("CREATE TABLE stats_t (id INT64, note STRING, PRIMARY KEY (id))"))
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
	jobErr := l.StartJob(WithRequestTag(t.Context(), opt.Some(tagJob)), tenant.Key{}, fencetoken.Digest{}, "START JOB DELETE FROM stats_t", nil, internalcap.MintLoopbackJob())
	if jobErr == nil {
		t.Fatal("expected StartJob to return UNIMPLEMENTED")
	}
	// Syntax error MUST be excluded.
	tagBad, _ := ids.ParseTag("syntax.excluded")
	_ = l.Query(WithRequestTag(t.Context(), opt.Some(tagBad)), tenant.Key{}, "SELEC BROKEN", nil, discardStatsRows{})
	// ControlJob MUST be excluded.
	tagCJ, _ := ids.ParseTag("controljob.excluded")
	_ = l.ControlJob(WithRequestTag(t.Context(), opt.Some(tagCJ)), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB 'j1'", nil, internalcap.MintLoopbackJob())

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
