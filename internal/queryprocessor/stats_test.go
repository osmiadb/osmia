package queryprocessor

import (
	"sync"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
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
	l := e.start(t, clock.Real{})
	spy := &spyStatsRecorder{}
	SetStatsRecorder(l, spy)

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
