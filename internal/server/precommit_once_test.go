package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/server/internal/boundary"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/consumegate"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
	"github.com/osmiadb/osmia/internal/server/internal/session"
)

type preCommitStreamView struct {
	boundaryTestView
	entries map[string][]byte
}

func (v preCommitStreamView) Get(key []byte) ([]byte, bool, error) {
	val, ok := v.entries[string(key)]
	return val, ok, nil
}

func (v preCommitStreamView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	for k, val := range v.entries {
		kb := []byte(k)
		if len(lower) > 0 && string(kb) < string(lower) {
			continue
		}
		if len(upper) > 0 && string(kb) >= string(upper) {
			continue
		}
		if err := fn(kb, val); err != nil {
			return err
		}
	}
	return nil
}

type preCommitStreamStorage struct {
	emptyTenantStorage
	entries map[string][]byte
}

func (s preCommitStreamStorage) View() (queryprocessor.View, error) {
	return preCommitStreamView{entries: s.entries}, nil
}

type preCommitTestAdj struct {
	stubLeaderAdj
	conflictsLeft   atomic.Int64
	commits         atomic.Int64
	emitCompletions atomic.Int64
	seq             ids.StreamSeq
}

func (a *preCommitTestAdj) NewV7() uuid.UUID {
	return uuid.UUID{0x01, 15: byte(a.commits.Load() + 1)}
}

func (*preCommitTestAdj) Stopped() <-chan struct{} { return nil }
func (*preCommitTestAdj) Release(logentry.Ticket)  {}

func (a *preCommitTestAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	a.commits.Add(1)
	if a.conflictsLeft.Add(-1) >= 0 {
		return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict, LSN: req.Snapshot}, nil
	}
	if ec, ok := req.EmitCompletion.Get(); ok {
		a.emitCompletions.Add(1)
		now := a.clk.WallNow().Time()
		ae := commitrequest.AssignedEmits{
			CommitPos: commitrequest.CommitPos{LSN: 2, CatalogVersion: 1, ShardMapEpoch: 1},
			Emits:     []commitrequest.AssignedEmit{{Seq: a.seq, EmittedAt: now, VisibleAt: now}},
		}
		err, matched := ec.Match(commitrequest.EmitCompletionCases[error]{
			Results: func(fn func(context.Context, commitrequest.AssignedEmits) error) error {
				return fn(ctx, ae)
			},
			Record: func(_ commitrequest.Mark, fn func(context.Context, commitrequest.AssignedEmits) ([]byte, error)) error {
				_, rerr := fn(ctx, ae)
				return rerr
			},
		})
		if !matched {
			return commitrequest.Answer{}, errors.New("uninitialized EmitCompletion")
		}
		if err != nil {
			return commitrequest.Answer{}, err
		}
	}
	return commitrequest.Answer{Kind: commitrequest.Committed, LSN: req.Snapshot}, nil
}

func setupPreCommitService(t *testing.T, conflictsBeforeCommit int64) (*databaseService, *preCommitTestAdj) {
	t.Helper()
	st := catalog.NewStream(10)
	if _, err := st.Schema.AddColumn("k", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	descBytes, err := catalog.EncodeDescriptor(st)
	if err != nil {
		t.Fatal(err)
	}
	nameBytes, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindStream, ID: 10})
	if err != nil {
		t.Fatal(err)
	}
	entries := map[string][]byte{
		string(catalog.DescriptorKey(10)):               descBytes,
		string(catalog.NameKey(catalog.PublicID, "ev")): nameBytes,
	}
	h, _, _ := testHalter()
	clk := clock.NewVirtual(clock.Real{})
	d := Deps{
		Config: config.Config{Listen: "127.0.0.1:0", InMemory: true},
		Logger: logging.New(io.Discard, slog.LevelInfo),
		Clock:  clk,
		Halt:   h,
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, 0)
	if err != nil {
		t.Fatal(err)
	}
	adj := &preCommitTestAdj{
		stubLeaderAdj: stubLeaderAdj{clk: clk},
		seq:           7,
	}
	adj.conflictsLeft.Store(conflictsBeforeCommit)
	lead, err := queryprocessor.Start(t.Context(), queryprocessor.Config{
		Storage:       preCommitStreamStorage{entries: entries},
		Journal:       &hookJournal{},
		Adjudicator:   adj,
		Clock:         clk,
		SkipBootstrap: true,
		PendingAudits: queryprocessor.NewPendingAudits(),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	if err != nil {
		t.Fatalf("queryprocessor.Start: %v", err)
	}
	cs := conns.New(clock.Monotonic)
	cg := consumegate.New(d.MaxConsumeStreams)
	gate := lifecycle.NewPhaseGate(lifecycle.PhaseDeps{
		Config: d.Config,
		Logger: d.Logger,
		Halt:   h,
		Conns:  cs,
	})
	sessions := session.New(clk)
	svc := newDatabaseService(d, reg, gate, cs, cg, sessions)
	svc.boundary = boundary.New()
	gate.Attach(lead, nil, nil, nil, nil)
	gate.Serving(t.Context(), "127.0.0.1:0")
	return svc, adj
}

func findBoundaryRule(tbl *boundary.Table, id boundary.RuleID) (boundary.Rule, bool) {
	for _, r := range tbl.List() {
		if r.ID == id {
			return r, true
		}
	}
	return boundary.Rule{}, false
}

func TestExecuteTxPreCommitOnceAcrossRetriesAndModes(t *testing.T) {
	t.Run("conflict_retry_and_emit_completion_consume_one_skip", func(t *testing.T) {
		svc, adj := setupPreCommitService(t, 1)
		rule, err := svc.boundary.Add(boundary.RuleSpec{
			Skip:   1,
			Count:  boundary.TimesCount{N: 1},
			Effect: boundary.TxConflictEffect{Target: boundary.TxBatch},
		})
		if err != nil {
			t.Fatalf("boundary.Add: %v", err)
		}
		res, err := svc.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "EMIT INTO ev (k) VALUES (1) RETURNING _seq"}},
		})
		if err != nil {
			t.Fatalf("ExecuteTx with conflict retry and deferred RETURNING: %v", err)
		}
		if adj.commits.Load() != 2 || adj.emitCompletions.Load() != 1 {
			t.Fatalf("commits=%d emitCompletions=%d, want 2/1", adj.commits.Load(), adj.emitCompletions.Load())
		}
		if got := res.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetUint64Value(); got != 7 {
			t.Fatalf("returned _seq = %d, want 7", got)
		}
		gotRule, ok := findBoundaryRule(svc.boundary, rule.ID)
		if !ok || gotRule.SkippedCount != 1 || gotRule.MatchedCount != 0 {
			t.Fatalf("rule after retry RPC = (%+v, ok=%v), want skipped=1 matched=0", gotRule, ok)
		}

		// The rule still holds its armed firing with zero skips remaining.
		_, err = svc.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "SELECT 1"}},
		})
		wantServerReason(t, err, reasons.TxConflict, "")
		gotRule, ok = findBoundaryRule(svc.boundary, rule.ID)
		if !ok || gotRule.SkippedCount != 1 || gotRule.MatchedCount != 1 {
			t.Fatalf("rule after second RPC = (%+v, ok=%v), want skipped=1 matched=1", gotRule, ok)
		}
	})

	t.Run("emit_completion_never_runs_precommit_rule", func(t *testing.T) {
		svc, adj := setupPreCommitService(t, 0)
		rule, err := svc.boundary.Add(boundary.RuleSpec{
			Skip:   1,
			Count:  boundary.TimesCount{N: 1},
			Effect: boundary.TxConflictEffect{Target: boundary.TxBatch},
		})
		if err != nil {
			t.Fatalf("boundary.Add: %v", err)
		}
		if _, err := svc.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "EMIT INTO ev (k) VALUES (1) RETURNING _seq"}},
		}); err != nil {
			t.Fatalf("ExecuteTx with deferred RETURNING: %v", err)
		}
		if adj.emitCompletions.Load() != 1 {
			t.Fatalf("emitCompletions=%d, want 1", adj.emitCompletions.Load())
		}
		gotRule, ok := findBoundaryRule(svc.boundary, rule.ID)
		if !ok || gotRule.SkippedCount != 1 || gotRule.MatchedCount != 0 {
			t.Fatalf("rule after deferred RETURNING RPC = (%+v, ok=%v), want skipped=1 matched=0", gotRule, ok)
		}
	})

	t.Run("read_only_and_dry_run_consume_no_skip", func(t *testing.T) {
		svc, _ := setupPreCommitService(t, 0)
		rule, err := svc.boundary.Add(boundary.RuleSpec{
			Skip:   1,
			Count:  boundary.TimesCount{N: 1},
			Effect: boundary.TxConflictEffect{Target: boundary.TxBatch},
		})
		if err != nil {
			t.Fatalf("boundary.Add: %v", err)
		}
		if _, err := svc.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
			ReadOnly: true,
			Steps:    []*osmiav1.SqlStep{{Sql: "SELECT 1"}},
		}); err != nil {
			t.Fatalf("read_only ExecuteTx: %v", err)
		}
		if _, err := svc.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
			DryRun: true,
			Steps:  []*osmiav1.SqlStep{{Sql: "EMIT INTO ev (k) VALUES (1)"}},
		}); err != nil {
			t.Fatalf("dry_run ExecuteTx: %v", err)
		}
		gotRule, ok := findBoundaryRule(svc.boundary, rule.ID)
		if !ok || gotRule.SkippedCount != 0 || gotRule.MatchedCount != 0 {
			t.Fatalf("rule after read_only and dry_run = (%+v, ok=%v), want skipped=0 matched=0", gotRule, ok)
		}
	})
}
