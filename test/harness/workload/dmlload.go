package workload

import (
	"math/rand/v2"
	"slices"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

// UpseqTable is a shared table with a non-key AUTO_INCREMENT column used to
// exercise DO UPDATE SET on AUTO_INCREMENT and floor/counter interactions.
const (
	UpseqTable       = "upseq"
	CreateUpseqTable = "CREATE TABLE " + UpseqTable + " (k INT64, seq INT64 AUTO_INCREMENT, w STRING, PRIMARY KEY (k))"

	upseqRaiseBase = int64(500)
	upseqRaiseStep = int64(100)
)

// DMLBlindspotCreateSteps returns the DDL steps creating UpseqTable.
func DMLBlindspotCreateSteps() []history.Step {
	return []history.Step{{SQL: CreateUpseqTable}}
}

// DMLBlindspotSetupSteps returns the initial rows seeded into UpseqTable
// using auto-allocated sequence values.
func DMLBlindspotSetupSteps(p *Planner) []history.Step {
	return []history.Step{{
		SQL:    "INSERT INTO " + UpseqTable + " (k, w) VALUES (0, $p1), (1, $p2)",
		Params: []history.Value{p.Writer(), p.Writer()},
	}}
}

// DMLBlindspotFinalReads returns the final read verifying UpseqTable rows.
func DMLBlindspotFinalReads() []TxOp {
	return []TxOp{QueryStepOp("", history.Step{SQL: "SELECT * FROM " + UpseqTable + " ORDER BY k"})}
}

// AddDMLBlindspotOps appends deterministic DML and expression workload
// operations to the non-planned workers of l using its own PRNG stream so
// existing worker streams and crash-load prefixes remain unchanged.
func AddDMLBlindspotOps(rng *rand.Rand, p *Planner, l *TxLoad) {
	if len(l.Workers) == 0 {
		return
	}
	var targets []int
	for w := range l.Workers {
		if !slices.ContainsFunc(l.Workers[w].Ops, func(op TxOp) bool { return op.Planned }) {
			targets = append(targets, w)
		}
	}
	if len(targets) == 0 {
		for w := range l.Workers {
			targets = append(targets, w)
		}
	}
	nextRaise := upseqRaiseBase
	takeRaise := func() history.Value {
		v := nextRaise
		nextRaise += upseqRaiseStep
		return history.Int64Value(v)
	}
	groups := make([][]TxOp, 0, 5)
	groups = append(groups, dmlAutoIncOps(p, takeRaise))
	groups = append(groups, dmlOptionalDoUpdateOps(rng, p))
	groups = append(groups, dmlOrderSwitchRefusalOps(p))
	groups = append(groups, dmlOrderByExprOps(p))
	groups = append(groups, dmlEmptyMapOps(p))
	for i, ops := range groups {
		w := targets[i%len(targets)]
		l.Workers[w].Ops = append(l.Workers[w].Ops, ops...)
	}
}

// dmlAutoIncOps builds DO UPDATE SET AUTO_INCREMENT operations covering
// intra-statement floor raises, zero and unchanged updates, ON ROW ERROR SKIP,
// explicit INSERT + DO UPDATE cross-statement/cross-batch floor interactions,
// and an interactive transaction with explicit INSERT and UPDATE.
func dmlAutoIncOps(p *Planner, takeRaise func() history.Value) []TxOp {
	raise1 := takeRaise()
	raise2 := takeRaise()
	raise3 := takeRaise()
	raise4 := takeRaise()
	raise5 := takeRaise()
	raise6 := takeRaise()

	mixedRaise := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    "INSERT INTO " + UpseqTable + " (k, w) VALUES (0, $p1), ($p2, $p3) ON CONFLICT (k) DO UPDATE SET seq = $p4, w = excluded.w RETURNING k, seq, w",
		Params: []history.Value{p.Writer(), p.NewKey(0), p.Writer(), raise1},
	}})...)
	mixedZero := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    "INSERT INTO " + UpseqTable + " (k, w) VALUES (0, $p1), ($p2, $p3) ON CONFLICT (k) DO UPDATE SET seq = 0, w = excluded.w RETURNING k, seq, w",
		Params: []history.Value{p.Writer(), p.NewKey(0), p.Writer()},
	}})...)
	mixedUnchanged := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    "INSERT INTO " + UpseqTable + " (k, w) VALUES (1, $p1), ($p2, $p3) ON CONFLICT (k) DO UPDATE SET seq = " + UpseqTable + ".seq, w = " + UpseqTable + ".w RETURNING k, seq, w",
		Params: []history.Value{p.Writer(), p.NewKey(0), p.Writer()},
	}})...)
	mixedSkip := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    "INSERT INTO " + UpseqTable + " (k, w) VALUES (0, $p1), ($p2, $p3) ON CONFLICT (k) DO UPDATE SET seq = $p4, w = excluded.w ON ROW ERROR SKIP RETURNING k, seq, w",
		Params: []history.Value{p.Writer(), p.NewKey(0), p.Writer(), raise2},
	}})...)
	explicitAndAutoSameBatch := ExecuteTxOp("", p.Marked([]history.Step{
		{
			SQL:    "INSERT INTO " + UpseqTable + " (k, seq, w) VALUES (0, $p1, $p2) ON CONFLICT (k) DO UPDATE SET seq = $p3, w = excluded.w RETURNING k, seq, w",
			Params: []history.Value{raise3, p.Writer(), raise4},
		},
		{
			SQL:    "INSERT INTO " + UpseqTable + " (k, w) VALUES ($p1, $p2) RETURNING k, seq, w",
			Params: []history.Value{p.NewKey(0), p.Writer()},
		},
	})...)
	followUpAuto := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    "INSERT INTO " + UpseqTable + " (k, w) VALUES ($p1, $p2) RETURNING k, seq, w",
		Params: []history.Value{p.NewKey(0), p.Writer()},
	}})...)
	interactiveExplicit := TxOp{
		Body: TransactionBody{
			Mode: TxCommit(),
			Steps: p.Marked([]history.Step{
				{
					SQL:    "INSERT INTO " + UpseqTable + " (k, seq, w) VALUES ($p1, $p2, $p3) RETURNING k, seq, w",
					Params: []history.Value{p.NewKey(0), raise5, p.Writer()},
				},
				{
					SQL:    "UPDATE " + UpseqTable + " SET seq = $p1, w = $p2 WHERE k = 1 RETURNING k, seq, w",
					Params: []history.Value{raise6, p.Writer()},
				},
			}),
			Continuation: opt.None[TxContinuation](),
			Idempotency:  opt.None[TxIdempotency](),
			Commit:       opt.None[TxCommitSteps](),
			Cut:          opt.None[TxStreamCut](),
			Sched:        opt.None[SchedFill](),
		},
	}
	return []TxOp{mixedRaise, mixedZero, mixedUnchanged, mixedSkip, explicitAndAutoSameBatch, followUpAuto, interactiveExplicit}
}

// dmlOptionalDoUpdateOps builds INSERT ... ON CONFLICT DO UPDATE operations
// with OPTIONAL SET assignments and OPTIONAL WHERE predicates covering all
// omitted, WHERE FALSE, mixed, explicit NULL, shared control parameter, and
// partial OPTIONAL refusal probe forms.
func dmlOptionalDoUpdateOps(rng *rand.Rand, p *Planner) []TxOp {
	om := history.OmittedValue()
	cVal := func() history.Value { return history.Int64Value(int64(rng.IntN(3))) }
	sqlMixed := "INSERT INTO " + NpTable + " (id, u, c, w) VALUES (0, NULL, $p1, $p2) ON CONFLICT (id) DO UPDATE SET OPTIONAL c = excluded.c + $p3, OPTIONAL w = $p4 WHERE OPTIONAL (" + NpTable + ".c <> $p5) RETURNING id, c, w"
	allOmitted := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    sqlMixed,
		Params: []history.Value{cVal(), p.Writer(), om, om, om},
	}})...)
	allOmittedWhereFalse := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    "INSERT INTO " + NpTable + " (id, u, c, w) VALUES (0, NULL, $p1, $p2) ON CONFLICT (id) DO UPDATE SET OPTIONAL c = $p3 WHERE FALSE RETURNING id, c, w",
		Params: []history.Value{cVal(), p.Writer(), om},
	}})...)
	mixedInteractive := InteractiveTxOp("", p.Marked([]history.Step{{
		SQL:    sqlMixed,
		Params: []history.Value{cVal(), p.Writer(), history.Int64Value(1), om, history.Int64Value(99)},
	}})...)
	explicitNull := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    "INSERT INTO " + NpTable + " (id, u, c, w) VALUES (0, NULL, $p1, $p2) ON CONFLICT (id) DO UPDATE SET OPTIONAL u = $p3, OPTIONAL c = $p4 WHERE OPTIONAL (" + NpTable + ".c <> $p5) RETURNING id, u, c, w",
		Params: []history.Value{cVal(), p.Writer(), history.NullValue(), history.Int64Value(2), history.Int64Value(99)},
	}})...)
	sqlShared := "INSERT INTO " + NpTable + " (id, u, c, w) VALUES (0, NULL, $p1, $p2) ON CONFLICT (id) DO UPDATE SET OPTIONAL c = $p3 WHERE OPTIONAL (" + NpTable + ".c <> $p3) RETURNING id, c, w"
	sharedGiven := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    sqlShared,
		Params: []history.Value{cVal(), p.Writer(), history.Int64Value(3)},
	}})...)
	sharedOmitted := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    sqlShared,
		Params: []history.Value{cVal(), p.Writer(), om},
	}})...)
	partialRefusal := ModeExecuteTxOp("", BatchBoundaryProbe(), history.Step{
		SQL:    "INSERT INTO " + NpTable + " (id, u, c, w) VALUES (0, NULL, $p1, $p2) ON CONFLICT (id) DO UPDATE SET OPTIONAL w = $p3 WHERE OPTIONAL (" + NpTable + ".c >= $p4 AND " + NpTable + ".c <= $p5)",
		Params: []history.Value{cVal(), p.Writer(), p.Writer(), history.Int64Value(0), om},
	})
	return []TxOp{allOmitted, allOmittedWhereFalse, mixedInteractive, explicitNull, sharedGiven, sharedOmitted, partialRefusal}
}

// dmlOrderSwitchRefusalOps builds marked UPDATE and DELETE ORDER BY SWITCH
// refusal probes expecting INVALID_REQUEST.
func dmlOrderSwitchRefusalOps(p *Planner) []TxOp {
	updSwitch := func(tbl string) string {
		return "UPDATE " + tbl + " SET n = n + 1 WHERE k = $p1 ORDER BY SWITCH $p2 DEFAULT 'by_k' WHEN 'by_k' THEN k ASC WHEN 'by_n' THEN n DESC END"
	}
	delSwitch := func(tbl string) string {
		return "DELETE FROM " + tbl + " WHERE k = $p1 ORDER BY SWITCH $p2 DEFAULT 'by_k' WHEN 'by_k' THEN k ASC WHEN 'by_n' THEN n DESC END"
	}
	ops := []TxOp{
		ModeExecuteTxOp("", BatchRefusalProbe(), p.Marked([]history.Step{{
			SQL:    updSwitch(p.Tables[0]),
			Params: []history.Value{history.Int64Value(0), history.StringValue("by_k")},
		}})...),
		ModeExecuteTxOp("", BatchRefusalProbe(), p.Marked([]history.Step{{
			SQL:    delSwitch(p.Tables[0]),
			Params: []history.Value{history.Int64Value(0), history.OmittedValue()},
		}})...),
	}
	if len(p.Tenants) > 0 && len(p.TenantTables) > 0 {
		tn := p.Tenants[0]
		tbl := p.TenantTables[0]
		ops = append(ops,
			ModeExecuteTxOp(tn, BatchRefusalProbe(), p.MarkedIn(tn, []history.Step{{
				SQL:    updSwitch(tbl),
				Params: []history.Value{history.Int64Value(0), history.StringValue(SwitchLabelMarker)},
			}})...),
			ModeExecuteTxOp(tn, BatchRefusalProbe(), p.MarkedIn(tn, []history.Step{{
				SQL:    delSwitch(tbl),
				Params: []history.Value{history.Int64Value(0), history.StringValue("by_n")},
			}})...),
		)
	}
	return ops
}

// dmlOrderByExprOps builds SELECT queries whose ORDER BY references
// expressions outside the SELECT list.
func dmlOrderByExprOps(p *Planner) []TxOp {
	t0 := p.Tables[0]
	ops := []TxOp{
		QueryStepOp("", history.Step{SQL: "SELECT k FROM " + t0 + " ORDER BY n + 1"}),
		ReadOnlyExecuteTxOp("", history.Step{SQL: "SELECT k FROM " + t0 + " ORDER BY n + 1 DESC, k ASC"}),
		QueryStepOp("", history.Step{
			SQL:    "SELECT k, w FROM " + t0 + " WHERE k < $p1 ORDER BY (n * 2) - k ASC",
			Params: []history.Value{history.Int64Value(int64(p.Hot + 1))},
		}),
	}
	if len(p.Tenants) > 0 && len(p.TenantTables) > 0 {
		ops = append(ops, QueryStepOp(p.Tenants[0], history.Step{
			SQL: "SELECT k FROM " + p.TenantTables[0] + " ORDER BY n + 1 ASC, k DESC",
		}))
	}
	return ops
}

// dmlEmptyMapOps builds INSERT, UPDATE, DO UPDATE, and SELECT operations
// exercising empty MAP[] literals across typed contexts on ExTable.
func dmlEmptyMapOps(p *Planner) []TxOp {
	selSQL := "SELECT k, m, CAST(MAP[] AS Map(STRING, INT64)) AS cm, " +
		"CAST(MAP[] AS Nullable(Map(STRING, INT64))) AS nm, " +
		"CASE WHEN k = 0 THEN MAP[] ELSE m END AS km, " +
		"COALESCE(NULL, m, MAP[]) AS co, " +
		"CASE WHEN k = 0 THEN CAST(MAP[] AS Map(STRING, INT64)) ELSE MAP['z' => 1] END AS kc, " +
		"COALESCE(NULL, MAP['a' => 1], CAST(MAP[] AS Map(STRING, INT64))) AS coc, " +
		"MAP[] IS DISTINCT FROM m AS ld, m IS DISTINCT FROM MAP[] AS rd, " +
		"MAP[] IS NOT DISTINCT FROM m AS ln, m IS NOT DISTINCT FROM MAP[] AS rn, " +
		"MAP[] = m AS le, m = MAP[] AS re, " +
		"MAP[] <> m AS lne, m <> MAP[] AS rne " +
		"FROM " + ExTable + " ORDER BY k"
	k1 := history.Int64Value(p.exKey())
	k2 := history.Int64Value(p.exKey())
	return []TxOp{
		ExecuteTxOp("", p.Marked([]history.Step{{
			SQL:    "INSERT INTO " + ExTable + " (k, a, m) VALUES ($p1, ARRAY[1], MAP[]), ($p2, ARRAY[2], MAP['x' => 7]) RETURNING k, m",
			Params: []history.Value{k1, k2},
		}})...),
		ExecuteTxOp("", p.Marked([]history.Step{{
			SQL: "UPDATE " + ExTable + " SET m = MAP[] WHERE k = 0 RETURNING k, m",
		}})...),
		ExecuteTxOp("", p.Marked([]history.Step{{
			SQL: "INSERT INTO " + ExTable + " (k, a, m) VALUES (0, ARRAY[1], MAP['a' => 1]) ON CONFLICT (k) DO UPDATE SET m = MAP[] RETURNING k, m",
		}})...),
		QueryStepOp("", history.Step{SQL: selSQL}),
		ReadOnlyExecuteTxOp("", history.Step{SQL: selSQL}),
	}
}
