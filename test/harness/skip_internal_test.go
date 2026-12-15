package harness

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// skipKinds returns the kinds of the statements of steps (skipKindOf).
func skipKinds(steps []Step) []int {
	var out []int
	for _, st := range steps {
		if k := skipKindOf(st.SQL); k != skipNone {
			out = append(out, k)
		}
	}
	return out
}

// skipAnswer returns the results of the statements of steps that a server
// gives when each statement with ON ROW ERROR SKIP writes and returns its
// input row 0 and skips its input row 1, with or without errs.
func skipAnswer(steps []Step, errs bool) []StepResult {
	res := make([]StepResult, len(steps))
	for j, st := range steps {
		res[j].Count = 1
		if skipKindOf(st.SQL) == skipNone {
			continue
		}
		res[j].Rows, res[j].ReturnedRowIndices = [][]Value{{Int64Value(1)}}, []uint32{0}
		if errs {
			res[j].RowErrors = []RowError{{RowIndex: 1, Reason: reasons.CheckViolation.Reason(), Metadata: map[string]string{reasons.MetadataConstraint.Name(): "c"}}}
		}
	}
	return res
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
	combined := func(op txOp) bool {
		kinds := skipKinds(op.steps)
		return len(kinds) >= 3 && slices.Equal(kinds[:3], []int{skipTable, skipEvent, skipDeadLetter})
	}
	for _, seed := range []Seed{1, 2, 3, 37} {
		l := newTxLoad(seed)
		modes := map[int]int{}
		seen := map[int64]bool{}
		for _, w := range l.workers {
			for i, op := range w.ops {
				if !combined(op) {
					continue
				}
				m, marked := opMarker(op)
				if marked && seen[m] {
					continue
				}
				seen[m] = true
				switch {
				case op.dryRun:
					modes[skipMixDryRun]++
					if marked {
						t.Errorf("seed %d: the dry run %v has a marker", seed, op.steps)
					}
				case op.commitSteps > 0:
					if skipKindOf(op.steps[len(op.steps)-op.commitSteps].SQL) == skipNone && skipKindOf(op.steps[len(op.steps)-2].SQL) == skipNone {
						t.Errorf("seed %d: the Transaction has no statement with ON ROW ERROR SKIP in CommitTx.steps", seed)
					}
					modes[skipMixCommitSteps]++
				case op.rollback || op.steps[0].Assert != nil:
					modes[skipMixAborted]++
				case op.key != "" && slices.ContainsFunc(w.ops[i+1:], func(o txOp) bool { return o.key == op.key }):
					modes[skipMixKeyed]++
				default:
					t.Errorf("seed %d: the combined request %+v is of no way of skipMixModes", seed, op)
				}
			}
		}
		for mode := range skipMixModes {
			want := skipMixOps / skipMixModes
			if mode < skipMixOps%skipMixModes {
				want++
			}
			if modes[mode] != want {
				t.Errorf("seed %d: the load has %d combined requests of the way %d, want %d", seed, modes[mode], mode, want)
			}
		}
		crash := newCrashTxLoad(seed)
		keyed := 0
		for _, w := range crash.workers {
			for _, op := range w.ops {
				if combined(op) && op.key != "" {
					keyed++
				}
			}
		}
		if keyed < 2 {
			t.Errorf("seed %d: the load of the crash points sends %d keyed combined batches, want 2 or more", seed, keyed)
		}
	}
}

// TestCountSkipScenesCountsTheSkipsOfTheHistory checks the scenes of ON ROW
// ERROR SKIP that countSkipScenes counts from the answers of the combined
// requests of a load, and that it counts none for requests that skipped no
// row, that rolled back, or that failed otherwise.
func TestCountSkipScenesCountsTheSkipsOfTheHistory(t *testing.T) {
	_, p := newTxLoadWithPlanner(Seed(1))
	rng := rand.New(rand.NewPCG(1, 2))
	keyed := p.skipMixOp(rng, skipMixKeyed)[0]
	tx := p.skipMixOp(rng, skipMixCommitSteps)[0]
	dry := p.skipMixOp(rng, skipMixDryRun)[0]
	opOf := func(op txOp, method string, o Outcome, reason string, errs bool, edit func(*Request, *Response)) Op {
		req := &Request{Method: method, Tenant: op.tenant, Steps: op.steps, DryRun: op.dryRun, CommitSteps: op.commitSteps}
		res := &Response{Results: skipAnswer(op.steps, errs)}
		if edit != nil {
			edit(req, res)
		}
		if o != OK {
			res = nil
		}
		return Op{Request: req, Outcome: o, Reason: reason, Response: res}
	}
	rowScenes := map[int]string{skipTable: SceneSkipTableRows, skipEvent: SceneSkipEventRows, skipDeadLetter: SceneSkipDeadLetterRows}
	rowsOf := func(op txOp, extra Scenes) Scenes {
		s := Scenes{SceneSkipCombined: 1}
		for _, st := range op.steps {
			if k := skipKindOf(st.SQL); k != skipNone && strings.Contains(st.SQL, " RETURNING ") {
				s[rowScenes[k]]++
			}
		}
		s.Add(extra)
		return s
	}
	for _, tc := range []struct {
		name string
		op   Op
		want Scenes
	}{
		{"a committed batch", opOf(keyed, MethodExecuteTx, OK, "", true, nil), rowsOf(keyed, nil)},
		{"a replayed answer", opOf(keyed, MethodExecuteTx, OK, "", true, func(_ *Request, res *Response) { res.Replayed = true }), rowsOf(keyed, Scenes{SceneSkipReplayed: 1})},
		{"a Transaction with CommitTx.steps", opOf(tx, MethodTransaction, OK, "", true, nil), rowsOf(tx, Scenes{SceneSkipCommitSteps: 1})},
		{"a dry run", opOf(dry, MethodExecuteTx, OK, "", true, nil), Scenes{SceneSkipDryRun: 1}},
		{"a batch that skipped no row", opOf(keyed, MethodExecuteTx, OK, "", false, nil), Scenes{}},
		{"a batch without RETURNING", opOf(keyed, MethodExecuteTx, OK, "", true, func(_ *Request, res *Response) {
			for j := range res.Results {
				res.Results[j].ReturnedRowIndices = nil
			}
		}), Scenes{SceneSkipCombined: 1}},
		{"a Transaction that rolled back", func() Op {
			op := opOf(tx, MethodTransaction, OK, "", true, nil)
			op.Finish = FinishRollback
			return op
		}(), Scenes{}},
		{"a batch that failed with ASSERTION_FAILED", opOf(keyed, MethodExecuteTx, Fail, reasons.AssertionFailed.Reason(), false, nil), Scenes{SceneSkipAssertionFailed: 1}},
		{"a batch that failed otherwise", opOf(keyed, MethodExecuteTx, Fail, reasons.BufferFull.Reason(), false, nil), Scenes{}},
	} {
		got := countSkipScenes([]Op{tc.op})
		for _, name := range SkipSceneNames {
			if name != SceneSkipSQLCLI && got[name] != tc.want[name] {
				t.Errorf("%s: the scene %s counted %d times, want %d", tc.name, name, got[name], tc.want[name])
			}
		}
	}
}

// TestSQLSkipStatementsAreATableAnEventAndADeadLetter checks the statements
// of the run of osmia sql: each parses, has ON ROW ERROR SKIP, and they are
// an INSERT into a table, an EMIT, and an INSERT INTO dead_letters(), whose
// columns w name the markers of their batches.
func TestSQLSkipStatementsAreATableAnEventAndADeadLetter(t *testing.T) {
	sqls := sqlSkipStatements(sqlSkipCLIMarkers, newTxLoad(Seed(1)).tenantTables[0])
	var kinds []int
	for _, sql := range sqls {
		if _, err := syntax.Parse(sql); err != nil {
			t.Errorf("the statement %q does not parse: %v", sql, err)
		}
		kinds = append(kinds, skipKindOf(sql))
	}
	if want := []int{skipTable, skipEvent, skipDeadLetter}; !slices.Equal(kinds, want) {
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
		if m, ok := writerMarker(lit.Text); !ok || m != sqlSkipCLIMarkers+1 {
			t.Errorf("the INSERT writes w = %q, want the writer of the marker %d", lit.Text, sqlSkipCLIMarkers+1)
		}
	}
}

// TestAlterEmitsLeaveOutTheRowsThatSkipFails checks the events that the
// checks want of an EMIT with ON ROW ERROR SKIP to an object of the changes:
// the event of each row that the definition before the commit allows, and
// none of a row that fails on it, here a CAST of the marker of the names of
// the events. Without ON ROW ERROR SKIP, the failing row fails the whole
// EMIT.
func TestAlterEmitsLeaveOutTheRowsThatSkipFails(t *testing.T) {
	d := eventsDefOf(t, evTestID, "CREATE STREAM alt_ev_t (k INT64, w STRING, v Nullable(STRING) DEFAULT 'x')")
	params := []Value{Int64Value(7), StringValue("m1"), StringValue(markerEventName + "-k"), StringValue("m1")}
	for _, tc := range []struct {
		sql      string
		payloads int
		fails    bool
	}{
		{"EMIT INTO alt_ev_t (k, w) VALUES ($p1, $p2), (CAST(lower($p3) AS INT64), $p4) ON ROW ERROR SKIP", 1, false},
		{"EMIT INTO alt_ev_t (k, w) VALUES ($p1, $p2), (CAST(lower($p3) AS INT64), $p4)", 1, true},
	} {
		c := &txChecker{model: newTxModel(), streams: newStreamChecker(), scenes: Scenes{}, committed: map[int][]logentry.LSN{0: {3}}}
		c.model.events.versions[evTestID] = []eventVersion{{lsn: 1, def: d, table: eventTable(evTestID, d.schema())}}
		c.model.events.named = []eventName{{name: "alt_ev_t", id: evTestID, from: 1}}
		c.ops = []Op{{Request: &Request{Method: MethodExecuteTx, Steps: []Step{{SQL: tc.sql, Params: params}}}}}
		p, perr := syntax.Parse(tc.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		s := p.Statement.(*syntax.Emit)
		w, err := emitOf(s, params)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.alterEmits(0, 0, w, s, params)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if len(got) != tc.payloads {
			t.Fatalf("%s: alterEmits gives %d events, want %d", tc.sql, len(got), tc.payloads)
		}
		failed := strings.HasPrefix(got[0].payload, "<an EMIT that fails")
		if failed != tc.fails || !tc.fails && (!got[0].vis.skips || got[0].vis.row != 0 || !strings.Contains(got[0].payload, "m1")) {
			t.Errorf("%s: alterEmits gives the event %+v, want one that fails: %t", tc.sql, got[0], tc.fails)
		}
	}
}
