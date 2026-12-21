package harness

import (
	"fmt"
	"github.com/osmiadb/osmia/internal/opt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// skipKinds returns the kinds of the statements of steps (skipKindOf).
func skipKinds(steps []history.Step) []int {
	var out []int
	for _, st := range steps {
		if k := check.SkipKindOf(st.SQL); k != check.SkipNone {
			out = append(out, k)
		}
	}
	return out
}

func safeStepParamsErrors(op workload.TxOp) []string {
	steps := op.Steps()
	if !workload.HasStepParams(steps) {
		return nil
	}
	return op.Match(workload.TxOpBodyCases[[]string]{
		ExecuteTx: func(b workload.ExecuteTxBody) []string {
			return b.Mode.Match(workload.ExecuteTxModeCases[[]string]{
				ReadWrite:     func() []string { return nil },
				ReadOnly:      func() []string { return nil },
				DryRun:        func() []string { return []string{"dry_run op contains step_params"} },
				FoldPair:      func() []string { return nil },
				RedriveProbe:  func() []string { return nil },
				BoundaryProbe: func() []string { return nil },
				RefusalProbe:  func() []string { return nil },
				StepRefusal:   func() []string { return nil },
				KeyReuse:      func() []string { return nil },
			})
		},
		ExecuteTxPageWalk: func(workload.ExecuteTxPageWalkBody) []string { return nil },
		Query:             func(workload.QueryBody) []string { return nil },
		QueryPageWalk:     func(workload.QueryPageWalkBody) []string { return nil },
		Transaction: func(b workload.TransactionBody) []string {
			var errs []string
			if b.Mode.IsRollback() {
				errs = append(errs, "rollback Transaction contains step_params")
			}
			cs, hasCommit := b.Commit.Get()
			if !hasCommit || cs.Count <= 0 || cs.Count > len(b.Steps) {
				errs = append(errs, fmt.Sprintf("Transaction with step_params has invalid CommitSteps=%d for %d steps", cs.Count, len(b.Steps)))
				return errs
			}
			commitAt := len(b.Steps) - cs.Count
			if workload.HasStepParams(b.Steps[:commitAt]) {
				errs = append(errs, fmt.Sprintf("Transaction has step_params before CommitTx.steps (commitAt=%d)", commitAt))
			}
			for j := commitAt; j < len(b.Steps); j++ {
				for name, ref := range b.Steps[j].StepParams {
					if uint64(ref.Step) >= uint64(j-commitAt) {
						errs = append(errs, fmt.Sprintf("step %d param %q refs CommitTx.steps index %d outside [0, %d)", j, name, ref.Step, j-commitAt))
					}
				}
			}
			if cut, hasCut := b.Cut.Get(); hasCut {
				if cut.Match(workload.TxStreamCutCases[bool]{
					AfterCommit: func(workload.AfterCommitCut) bool { return false },
					AtStep:      func(sc workload.AtStepCut) bool { return sc.Step > commitAt },
				}) {
					cutStep := cut.Match(workload.TxStreamCutCases[int]{
						AfterCommit: func(workload.AfterCommitCut) int { return 0 },
						AtStep:      func(sc workload.AtStepCut) int { return sc.Step },
					})
					errs = append(errs, fmt.Sprintf("Cut.Step=%d exceeds commitAt=%d with step_params in CommitTx.steps", cutStep, commitAt))
				}
			}
			return errs
		},
		TransactionPageWalk: func(workload.TransactionPageWalkBody) []string { return nil },
	})
}

func TestSafeStepParamsRelativeToCommitTx(t *testing.T) {
	splitTail := func(refStep uint32) workload.TxOp {
		op := workload.InteractiveTxOp("",
			history.Step{SQL: "SELECT 1"},
			history.Step{SQL: "SELECT 2 AS id"},
			history.Step{SQL: "SELECT $1", Params: []history.Value{history.OmittedValue()}, StepParams: map[string]history.StepRef{"p1": history.SingleColumnRef(refStep, "id")}},
		)
		tx, _ := op.Transaction()
		tx.Commit = opt.Some(workload.TxCommitSteps{Count: 2, Only: false})
		op.Body = tx
		return op
	}
	if errs := safeStepParamsErrors(splitTail(0)); len(errs) != 0 {
		t.Errorf("split-tail ref.Step=0 returned unexpected errors: %v", errs)
	}
	errs := safeStepParamsErrors(splitTail(1))
	if len(errs) != 1 || !strings.Contains(errs[0], "outside [0, 1)") {
		t.Errorf("split-tail ref.Step=1 returned %v, want one error reporting range outside [0, 1)", errs)
	}
}

// TestSkipMixOpsCombineATableAnEventAndADeadLetter checks the combined
// requests of ON ROW ERROR SKIP of the loads of several seeds: each load has
// one of each way of skipMixModes, each with an INSERT into a table, an
// EMIT, and an INSERT INTO dead_letters() with ON ROW ERROR SKIP and
// RETURNING. The keyed batch goes twice on its worker, the Transaction has a
// statement with ON ROW ERROR SKIP in CommitTx.steps, the dry run has no
// marker, and the aborted batch has an assert. The load of the crash points
// has a keyed batch too.
func TestSkipMixOpsCombineATableAnEventAndADeadLetter(t *testing.T) {
	combined := func(op workload.TxOp) bool {
		kinds := skipKinds(op.Steps())
		return len(kinds) >= 3 && slices.Equal(kinds[:3], []int{check.SkipTable, check.SkipEvent, check.SkipDeadLetter})
	}
	checkSafeStepParams := func(seed Seed, label string, op workload.TxOp) {
		t.Helper()
		for _, msg := range safeStepParamsErrors(op) {
			t.Errorf("seed %d (%s): %s", seed, label, msg)
		}
	}
	commitWithChild, commitSplitTail := 0, 0
	for _, seed := range []Seed{1, 2, 3, 37} {
		l := workload.NewTxLoad(uint64(seed))
		modes := map[int]int{}
		seen := map[int64]bool{}
		for _, w := range l.Workers {
			for i, op := range w.Ops {
				checkSafeStepParams(seed, "load", op)
				if !combined(op) {
					continue
				}
				m, marked := workload.OpMarker(op)
				if marked && seen[m] {
					continue
				}
				seen[m] = true
				steps := op.Steps()
				tx, isTx := op.Transaction()
				cs, _ := tx.Commit.Get()
				key := op.IdempotencyKey()
				switch {
				case isDryRunOp(op):
					modes[workload.SkipMixDryRun]++
					if marked {
						t.Errorf("seed %d: the dry run %v has a marker", seed, steps)
					}
					if workload.HasStepParams(steps) {
						t.Errorf("seed %d: SkipMixDryRun unexpectedly has step_params", seed)
					}
				case isTx && cs.Count > 0:
					if check.SkipKindOf(steps[len(steps)-cs.Count].SQL) == check.SkipNone && check.SkipKindOf(steps[len(steps)-2].SQL) == check.SkipNone {
						t.Errorf("seed %d: the Transaction has no statement with ON ROW ERROR SKIP in CommitTx.steps", seed)
					}
					if workload.HasStepParams(steps) {
						commitWithChild++
						if cs.Count != len(steps) || !cs.Only {
							t.Errorf("seed %d: SkipMixCommitSteps with child has CommitSteps=%d (len=%d) CommitOnly=%v, want full CommitOnly suffix", seed, cs.Count, len(steps), cs.Only)
						}
					} else if cs.Count < len(steps) {
						commitSplitTail++
					}
					modes[workload.SkipMixCommitSteps]++
				case (isTx && tx.Mode.IsRollback()) || steps[0].Assert.IsSome():
					if isTx && tx.Mode.IsRollback() && workload.HasStepParams(steps) {
						t.Errorf("seed %d: SkipMixAborted rollback unexpectedly has step_params", seed)
					}
					modes[workload.SkipMixAborted]++
				case key != "" && slices.ContainsFunc(w.Ops[i+1:], func(o workload.TxOp) bool { return o.IdempotencyKey() == key }):
					modes[workload.SkipMixKeyed]++
				default:
					t.Errorf("seed %d: the combined request %+v is of no way of skipMixModes", seed, op)
				}
			}
		}
		for _, kind := range []struct {
			name string
			cut  int
		}{
			{"cut-in-request", workload.CutInRequest},
			{"cut-after-commit", workload.CutAfterCommit},
		} {
			for _, w := range l.WithCuts(uint64(seed), kind.cut) {
				for _, op := range w.Ops {
					checkSafeStepParams(seed, kind.name, op)
				}
			}
		}
		for mode := range workload.SkipMixModes {
			want := workload.SkipMixOps / workload.SkipMixModes
			if mode < workload.SkipMixOps%workload.SkipMixModes {
				want++
			}
			if modes[mode] != want {
				t.Errorf("seed %d: the load has %d combined requests of the way %d, want %d", seed, modes[mode], mode, want)
			}
		}
		crash := newCrashTxLoad(seed)
		keyed := 0
		for _, w := range crash.Workers {
			for _, op := range w.Ops {
				checkSafeStepParams(seed, "crash", op)
				if combined(op) && op.IdempotencyKey() != "" {
					keyed++
				}
			}
		}
		if keyed < 2 {
			t.Errorf("seed %d: the load of the crash points sends %d keyed combined batches, want 2 or more", seed, keyed)
		}
	}
	if commitWithChild == 0 {
		t.Error("none of the tested seeds produced SkipMixCommitSteps with the child ac step")
	}
	if commitSplitTail == 0 {
		t.Error("none of the tested seeds produced SkipMixCommitSteps split across execute and CommitTx.steps")
	}
}

// TestSQLSkipStatementsAreATableAnEventAndADeadLetter checks the statements
// of the run of osmia sql: each parses, has ON ROW ERROR SKIP, and they are
// an INSERT into a table, an EMIT, and an INSERT INTO dead_letters(), whose
// columns w name the markers of their batches.
func TestSQLSkipStatementsAreATableAnEventAndADeadLetter(t *testing.T) {
	sqls := sqlSkipStatements(sqlSkipCLIMarkers, workload.NewTxLoad(1).TenantTables[0])
	var kinds []int
	for _, sql := range sqls {
		if _, err := syntax.Parse(sql); err != nil {
			t.Errorf("the statement %q does not parse: %v", sql, err)
		}
		kinds = append(kinds, check.SkipKindOf(sql))
	}
	if want := []int{check.SkipTable, check.SkipEvent, check.SkipDeadLetter}; !slices.Equal(kinds, want) {
		t.Errorf("the statements are of the kinds %v, want %v", kinds, want)
	}
	p, err := syntax.Parse(sqls[0])
	if err != nil {
		t.Fatal(err)
	}
	ins := p.Statement.(*syntax.Insert)
	for _, row := range ins.Values {
		lit, ok := row[1].(*syntax.Literal)
		if !ok {
			t.Fatalf("the INSERT writes w = %v, want a literal", row[1])
		}
		if m, ok := workload.WriterMarker(lit.Text.Raw()); !ok || m != sqlSkipCLIMarkers+1 {
			t.Errorf("the INSERT writes w = %q, want the writer of the marker %d", lit.Text, sqlSkipCLIMarkers+1)
		}
	}
}

// skipAnswer returns the results of the statements of steps that a server
// gives when each statement with ON ROW ERROR SKIP writes and returns its
// input row 0 and skips its input row 1, with or without errs.
func skipAnswer(steps []history.Step, errs bool) []history.StepResult {
	res := make([]history.StepResult, len(steps))
	for j, st := range steps {
		res[j].ChangedCount = 1
		if check.SkipKindOf(st.SQL) == check.SkipNone {
			continue
		}
		res[j].Rows, res[j].ReturnedRowIndices = [][]history.Value{{history.Int64Value(1)}}, []uint32{0}
		if errs {
			res[j].RowErrors = []history.RowError{{RowIndex: 1, Reason: reasons.CheckViolation.Reason(), Metadata: map[string]string{reasons.MetadataConstraint.Name(): "c"}}}
		}
	}
	return res
}

func isDryRunOp(op workload.TxOp) bool {
	ex, ok := op.ExecuteTx()
	return ok && ex.Mode.Match(workload.ExecuteTxModeCases[bool]{
		ReadWrite:     func() bool { return false },
		ReadOnly:      func() bool { return false },
		DryRun:        func() bool { return true },
		FoldPair:      func() bool { return false },
		RedriveProbe:  func() bool { return false },
		BoundaryProbe: func() bool { return false },
		RefusalProbe:  func() bool { return false },
		StepRefusal:   func() bool { return false },
		KeyReuse:      func() bool { return false },
	})
}

// TestCountSkipScenesCountsTheSkipsOfTheHistory checks the scenes of ON ROW
// ERROR SKIP that countSkipScenes counts from the answers of the combined
// requests of a load, and that it counts none for requests that skipped no
// row, that rolled back, or that failed otherwise.
func TestCountSkipScenesCountsTheSkipsOfTheHistory(t *testing.T) {
	_, p := workload.NewTxLoadWithPlanner(1)
	rng := rand.New(rand.NewPCG(1, 2))
	keyed := p.SkipMixOp(rng, workload.SkipMixKeyed)[0]
	tx := p.SkipMixOp(rng, workload.SkipMixCommitSteps)[0]
	dry := p.SkipMixOp(rng, workload.SkipMixDryRun)[0]
	opOf := func(op workload.TxOp, method string, o history.Outcome, reason string, errs bool, edit func(*history.Request, *history.Response)) history.Op {
		steps := op.Steps()
		var body history.RequestBody
		switch method {
		case history.MethodExecuteTx:
			body = history.ExecuteTxRequest{Steps: steps, DryRun: isDryRunOp(op)}
		case history.MethodTransaction:
			tx, _ := op.Transaction()
			cs, _ := tx.Commit.Get()
			body = history.TransactionRequest{Steps: steps, CommitSteps: cs.Count}
		default:
			t.Fatalf("unexpected method %q", method)
		}
		req := &history.Request{Tenant: optString(op.Tenant), Body: body}
		res := &history.Response{Results: skipAnswer(steps, errs)}
		if edit != nil {
			edit(req, res)
		}
		if o != history.OK {
			res = nil
		}
		return history.Op{Request: req, Outcome: o, Reason: reason, Response: res}
	}
	rowScenes := map[int]string{check.SkipTable: check.SceneSkipTableRows, check.SkipEvent: check.SceneSkipEventRows, check.SkipDeadLetter: check.SceneSkipDeadLetterRows}
	rowsOf := func(op workload.TxOp, extra check.Scenes) check.Scenes {
		s := check.Scenes{check.SceneSkipCombined: 1}
		for _, st := range op.Steps() {
			if k := check.SkipKindOf(st.SQL); k != check.SkipNone && strings.Contains(st.SQL, " RETURNING ") {
				s[rowScenes[k]]++
			}
		}
		s.Add(extra)
		return s
	}
	for _, tc := range []struct {
		name string
		op   history.Op
		want check.Scenes
	}{
		{"a committed batch", opOf(keyed, history.MethodExecuteTx, history.OK, "", true, nil), rowsOf(keyed, nil)},
		{"a replayed answer", opOf(keyed, history.MethodExecuteTx, history.OK, "", true, func(_ *history.Request, res *history.Response) { res.Replayed = true }), rowsOf(keyed, check.Scenes{check.SceneSkipReplayed: 1})},
		{"a Transaction with CommitTx.steps", opOf(tx, history.MethodTransaction, history.OK, "", true, nil), rowsOf(tx, check.Scenes{check.SceneSkipCommitSteps: 1})},
		{"a dry run", opOf(dry, history.MethodExecuteTx, history.OK, "", true, nil), check.Scenes{check.SceneSkipDryRun: 1}},
		{"a batch that skipped no row", opOf(keyed, history.MethodExecuteTx, history.OK, "", false, nil), check.Scenes{}},
		{"a batch without RETURNING", opOf(keyed, history.MethodExecuteTx, history.OK, "", true, func(_ *history.Request, res *history.Response) {
			for j := range res.Results {
				res.Results[j].ReturnedRowIndices = nil
			}
		}), check.Scenes{check.SceneSkipCombined: 1}},
		{"a Transaction that rolled back", func() history.Op {
			op := opOf(tx, history.MethodTransaction, history.OK, "", true, nil)
			op.Finish = history.FinishRollback
			return op
		}(), check.Scenes{}},
		{"a batch that failed with ASSERTION_FAILED", opOf(keyed, history.MethodExecuteTx, history.Fail, reasons.AssertionFailed.Reason(), false, nil), check.Scenes{check.SceneSkipAssertionFailed: 1}},
		{"a batch that failed otherwise", opOf(keyed, history.MethodExecuteTx, history.Fail, reasons.BufferFull.Reason(), false, nil), check.Scenes{}},
	} {
		got := check.CountSkipScenes([]history.Op{tc.op})
		for _, name := range check.SkipSceneNames {
			if name != check.SceneSkipSQLCLI && got[name] != tc.want[name] {
				t.Errorf("%s: the scene %s counted %d times, want %d", tc.name, name, got[name], tc.want[name])
			}
		}
	}
}
