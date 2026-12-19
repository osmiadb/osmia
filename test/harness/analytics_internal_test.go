package harness

import (
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/test/harness/history"
)

// micros returns the microseconds of the instant of the text in RFC 3339.
func micros(t *testing.T, text string) int64 {
	t.Helper()
	at, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		t.Fatal(err)
	}
	return at.UnixMicro()
}

// The requests of anFixedRequests, by their names: the setup, and the
// reads whose answers the tests know.
const (
	afChathamFill = "chatham fill"
	afApiaFill    = "apia fill"
	afFilter      = "filter"
	afSketchCross = "sketch cross"
	afFoldEnd     = "fold at the end"
	afFoldOver    = "fold over the end"
)

// anFixedRequests returns the requests of the script of the analytic
// queries after the setup of p, by their names, in their order: the
// inserts of events of h_org/42 around the hour that Pacific/Chatham reads
// twice and the day that Pacific/Apia skipped, and of h_acct/42, whose
// plan 3 has the offset 2^63 - 6, at n 1 and 5 in place of its first
// events; FILL of each, FILTER over a division by 0, sketches over the
// tenants of h_org, a pair of folded reads at the end of the range of INT64,
// an event at n 6, a folded read over the end, and the refusals. The folded
// reads have no condition on the primary key, so that INDEX (n) and the
// bound of the arithmetic choose the rows.
func anFixedRequests(t *testing.T, p *workload.Planner) ([]workload.TxOp, map[string]int) {
	t.Helper()
	org, acct := "h_org/42", "h_acct/42"
	ts := func(text string) history.Value { return tsOfMicros(micros(t, text)) }
	row := func(id int64, at string, n int64) []history.Value {
		return []history.Value{history.Int64Value(id), ts(at), workload.AnDay(micros(t, at) / 1e6), history.Int64Value(n), history.Uint64Value(1), history.DecimalValue("1.50"), history.Float64Value(float64(n)), history.StringValue("a"), history.Int64Value(n), p.Writer()}
	}
	insert := func(table string, rows ...[]history.Value) history.Step {
		s := history.Step{SQL: "INSERT INTO " + table + " (" + workload.AnEventColumns + ") VALUES " + workload.ParamTuples(len(rows), 10)}
		for _, r := range rows {
			s.Params = append(s.Params, r...)
		}
		return s
	}
	query := func(tn, sql string, params ...history.Value) workload.TxOp {
		return workload.TxOp{Method: history.MethodQuery, Tenant: tn, Steps: []history.Step{{SQL: sql, Params: params}}}
	}
	foldRead := func(cond string) history.Step {
		return history.Step{SQL: "SELECT e.id, e.n FROM " + workload.AnEv("h_acct") + " AS e WHERE e.n + " + cond + " > $p1", Params: []history.Value{history.Int64Value(math.MaxInt64 - 2)}}
	}
	folded, other := foldRead("e.org.plan.off_i"), foldRead("(SELECT x.off_i FROM "+workload.AnPlan+" AS x WHERE x.id = e.org.plan_id)")
	folded.SQL, other.SQL = workload.FoldPairTag+folded.SQL, workload.FoldPairTag+other.SQL
	byName := map[string]int{}
	var ops []workload.TxOp
	add := func(name string, op workload.TxOp) {
		byName[name] = len(ops)
		ops = append(ops, op)
	}
	add("insert", workload.TxOp{Method: history.MethodExecuteTx, Tenant: org, Steps: p.MarkedIn(org, []history.Step{insert(workload.AnEv("h_org"),
		row(1_000_000, "2026-04-04T13:20:00Z", 1), row(1_000_001, "2026-04-04T13:30:00Z", 0), row(1_000_002, "2026-04-04T14:10:00Z", -1), row(1_000_003, "2026-04-04T14:20:00Z", 3),
		row(1_000_010, "2011-12-29T12:00:00Z", 2), row(1_000_011, "2011-12-30T12:00:00Z", 4))})})
	add("insert acct", workload.TxOp{Method: history.MethodExecuteTx, Tenant: acct, Steps: p.MarkedIn(acct, []history.Step{
		{SQL: "DELETE FROM " + workload.AnEv("h_acct") + " WHERE id < 1000000"},
		insert(workload.AnEv("h_acct"), row(1_000_020, "2026-01-01T00:00:00Z", 5), row(1_000_022, "2026-01-01T00:00:00Z", 1)),
	})})
	add(afChathamFill, query(org, "SELECT date_trunc('hour', e.at, 'Pacific/Chatham') AS b, count(*) AS c FROM "+workload.AnEv("h_org")+" AS e WHERE e.id >= 1000000 AND e.id < 1000010 GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE 'Pacific/Chatham' ORDER BY b",
		ts("2026-04-04T12:30:00Z"), ts("2026-04-04T15:20:00Z")))
	add(afApiaFill, query(org, "SELECT date_trunc('day', e.at, $p3) AS b, count(*) AS c FROM "+workload.AnEv("h_org")+" AS e WHERE e.id >= 1000010 AND e.id < 1000020 GROUP BY b FILL FROM $p1 TO $p2 STEP '1 days' TIME ZONE $p3 ORDER BY b",
		ts("2011-12-28T12:00:00Z"), ts("2011-12-31T12:00:00Z"), history.StringValue("Pacific/Apia")))
	add(afFilter, query(org, "SELECT sum(100 / e.n) FILTER (WHERE e.n <> 0) AS q, count(*) FILTER (WHERE e.n = 0) AS z FROM "+workload.AnEv("h_org")+" AS e WHERE e.id >= 1000000 AND e.id < 1000010"))
	add(afSketchCross, query("", "CROSS TENANT SELECT approx_count_distinct(e.s) AS ds, approx_count_distinct(e.at) AS dt, approx_percentile(e.f, 0.5) AS pf, approx_percentile(e.d, 0.9) AS pd FROM "+workload.AnEv("h_org")+" AS e"))
	add(afFoldEnd, workload.TxOp{Method: history.MethodExecuteTx, Tenant: acct, ReadOnly: true, Steps: []history.Step{folded, other}})
	add("insert acct over", workload.TxOp{Method: history.MethodExecuteTx, Tenant: acct, Steps: p.MarkedIn(acct, []history.Step{insert(workload.AnEv("h_acct"), row(1_000_021, "2026-01-01T00:00:00Z", 6))})})
	add(afFoldOver, workload.TxOp{Method: history.MethodQuery, Tenant: acct, Steps: []history.Step{foldRead("e.org.plan.off_i")}})
	for i, op := range workload.AnRefusals(org, 1774483200) {
		add("refusal "+strconv.Itoa(i), op)
	}
	return ops, byName
}

// analyticsScript runs the requests of the load of the analytic queries
// on a server: the setup, anFixedRequests, and then requests of
// analyticsOp. It returns the history, the commits, and the index in the
// history of each request of anFixedRequests.
func analyticsScript(t *testing.T) ([]history.Op, []history.Commit, map[string]int) {
	t.Helper()
	NeedProcesses(t)
	rng := rand.New(rand.NewPCG(11, 12))
	p := &workload.Planner{}
	ddl := slices.Concat(workload.TenantTypeCreateSteps(), []history.Step{{SQL: workload.CreateMarkerTable}, {SQL: workload.CreateTenantMarkerTable}}, workload.KTCreateSteps(), workload.AnalyticsCreateSteps())
	reqs := []workload.TxOp{p.DDLOp(ddl), {Method: history.MethodExecuteTx, Steps: p.Marked(p.AnalyticsSharedSetup(rng)), MinLatestCatalog: true}}
	reqs = append(reqs, p.AnalyticsTenantSetup(rng)...)
	fixed, byName := anFixedRequests(t, p)
	for name, i := range byName {
		byName[name] = len(reqs) + i
	}
	reqs = append(reqs, fixed...)
	for range 150 {
		reqs = append(reqs, p.AnalyticsOp(rng)...)
	}
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	rec := &recorder{}
	stop, err := runServerLife(Context(t), dir, 0, dataDir, func(addr string) error {
		return sendAll(Context(t), addr, history.EntryGRPC, 0, 0, reqs, rec)
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := check.CheckStop(stop); len(vs) > 0 {
		t.Fatalf("the server of the script stopped by itself: %v", vs)
	}
	ops, err := history.Ops(rec.history())
	if err != nil {
		t.Fatal(err)
	}
	mr, err := readMultiCommits(Context(t), filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	commits, _, _, _, err := check.BuildEpochCommits(mr.frames)
	if err != nil {
		t.Fatal(err)
	}
	return ops, commits, byName
}

func TestAnalyticsScriptPassesTheChecksWithTheAnswersOfTheRules(t *testing.T) {
	ops, commits, byName := analyticsScript(t)
	if vs, err := check.CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v, %v on the script of the analytic queries, want none", vs, err)
	}
	if vs := check.CheckAnalytics(ops); len(vs) > 0 {
		t.Fatalf("CheckAnalytics reported %v on the script of the analytic queries, want none", vs)
	}
	ts := func(text string) history.Value { return tsOfMicros(micros(t, text)) }
	i := history.Int64Value
	for _, tc := range []struct {
		name string
		want [][]history.Value
	}{
		{afChathamFill, [][]history.Value{{ts("2026-04-04T12:15:00Z"), i(1)}, {ts("2026-04-04T13:15:00Z"), i(2)}, {ts("2026-04-04T14:15:00Z"), i(1)}, {ts("2026-04-04T15:15:00Z"), i(0)}}},
		{afApiaFill, [][]history.Value{{ts("2011-12-28T10:00:00Z"), i(0)}, {ts("2011-12-29T10:00:00Z"), i(1)}, {ts("2011-12-30T10:00:00Z"), i(1)}, {ts("2011-12-31T10:00:00Z"), i(0)}}},
		// 100/1 + 100/-1 + 100/3, and the row of n 0.
		{afFilter, [][]history.Value{{i(33), i(1)}}},
		{afFoldEnd, [][]history.Value{{i(1_000_020), i(5)}}},
	} {
		op := ops[byName[tc.name]]
		if op.Outcome != history.OK || history.RowText(op.Response.Results[0].Rows[0]) == "" || !slices.Equal(history.RowSet(op.Response.Results[0].Rows), history.RowSet(tc.want)) {
			t.Errorf("the request %q ended with %s %s and the rows %v, want %v", tc.name, op.Outcome, op.Reason, op.Response, history.RowSet(tc.want))
		}
	}
	if op := ops[byName[afFoldOver]]; op.Outcome != history.Fail || op.Reason != "VALUE_OUT_OF_RANGE" {
		t.Errorf("the folded read over the end of INT64 ended with %s %s, want VALUE_OUT_OF_RANGE", op.Outcome, op.Reason)
	}
	kinds := map[string]bool{}
	for _, op := range ops {
		if op.Outcome == history.Fail {
			kinds[op.Reason] = true
		}
	}
	for _, r := range []string{"INVALID_REQUEST", "INVALID_VALUE", "VALUE_OUT_OF_RANGE"} {
		if !kinds[r] {
			t.Errorf("no request of the script failed with %s", r)
		}
	}
}

// Each wrong answer that a defect of the server could give fails the
// checks: a bucket left out, the buckets of a server that does not follow
// the changes of the offsets, an error of the argument of an aggregate on a
// row that FILTER leaves out, a sketch merged in a wrong way, an overflow
// at the end of the range or none past it, two folded reads that disagree,
// and a refused query that succeeds.
func TestAnalyticsChecksReportTheWrongAnswersOfAServer(t *testing.T) {
	ops, commits, byName := analyticsScript(t)
	ts := func(text string) history.Value { return tsOfMicros(micros(t, text)) }
	i := history.Int64Value
	withResult := func(name string, step int, rows ...[]history.Value) []history.Op {
		return withRows(ops, byName[name], step, rows...)
	}
	failed := func(name, reason string) []history.Op {
		out := slices.Clone(ops)
		op := out[byName[name]]
		op.Outcome, op.Reason, op.Code, op.Response, op.Error = history.Fail, reason, "InvalidArgument", nil, reason
		out[byName[name]] = op
		return out
	}
	succeeded := func(name string, rows ...[][]history.Value) []history.Op {
		out := slices.Clone(ops)
		op := out[byName[name]]
		op.Outcome, op.Reason, op.Code, op.Error = history.OK, "", "", ""
		op.Response = &history.Response{}
		for _, r := range rows {
			op.Response.Results = append(op.Response.Results, history.StepResult{Rows: r})
		}
		out[byName[name]] = op
		return out
	}
	sketch := ops[byName[afSketchCross]].Response.Results[0].Rows[0]
	plusOne := slices.Clone(sketch)
	plusOne[0] = i(*sketch[0].Int64 + 1)
	nextFloat := slices.Clone(sketch)
	nextFloat[2] = history.Float64Value(math.Nextafter(*sketch[2].Float64, math.Inf(1)))
	refused := "refusal 0"
	for _, tc := range []struct {
		name string
		ops  []history.Op
	}{
		{"a bucket without rows left out", withResult(afChathamFill, 0, []history.Value{ts("2026-04-04T12:15:00Z"), i(1)}, []history.Value{ts("2026-04-04T13:15:00Z"), i(2)}, []history.Value{ts("2026-04-04T14:15:00Z"), i(1)})},
		{"the rows of an hour read twice in the later bucket", withResult(afChathamFill, 0, []history.Value{ts("2026-04-04T12:15:00Z"), i(0)}, []history.Value{ts("2026-04-04T13:15:00Z"), i(2)}, []history.Value{ts("2026-04-04T14:15:00Z"), i(2)}, []history.Value{ts("2026-04-04T15:15:00Z"), i(0)})},
		{"a bucket for the skipped day", withResult(afApiaFill, 0, []history.Value{ts("2011-12-28T10:00:00Z"), i(0)}, []history.Value{ts("2011-12-29T10:00:00Z"), i(1)}, []history.Value{ts("2011-12-30T10:00:00Z"), i(1)}, []history.Value{ts("2011-12-30T10:00:00Z"), i(0)}, []history.Value{ts("2011-12-31T10:00:00Z"), i(0)})},
		{"a division by 0 on a row that FILTER leaves out", failed(afFilter, "DIVISION_BY_ZERO")},
		{"approx_count_distinct of another merge", withResult(afSketchCross, 0, plusOne)},
		{"approx_percentile of another merge", withResult(afSketchCross, 0, nextFloat)},
		{"an overflow at the end of INT64", failed(afFoldEnd, "VALUE_OUT_OF_RANGE")},
		{"no overflow past the end of INT64", succeeded(afFoldOver, [][]history.Value{{i(1_000_020), i(5)}, {i(1_000_021), i(6)}})},
		{"folded reads that disagree", withResult(afFoldEnd, 1)},
		{"a refused query that succeeds", succeeded(refused, nil)},
		{"a refused query with another reason", failed(refused, "INVALID_VALUE")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs, err := check.CheckTransactions(tc.ops, commits)
			if err != nil {
				t.Fatal(err)
			}
			vs = append(vs, check.CheckAnalytics(tc.ops)...)
			if len(vs) == 0 {
				t.Fatal("the checks reported no violation")
			}
		})
	}
}

// tsOfMicros returns the TIMESTAMP of micros microseconds of the Unix time.
func tsOfMicros(micros int64) history.Value {
	ts := time.UnixMicro(micros).UTC()
	return history.TimestampValue(ts.Unix(), int32(ts.Nanosecond()))
}
