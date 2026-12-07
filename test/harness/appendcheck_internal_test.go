package harness

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The operations of appendRequests, by their numbers.
const (
	opAppendSetup = iota
	opAppendRows
	opAppendTenant
	opAppendRead
	opAppendBad
	opAppendAggregates
	opAppendTruncate
	opAppendReadAfter
)

// appendRequests returns a script of the requests of the load of the
// Append-Only tables: a batch that writes a row of t0 and appends rows to
// aoTable with INSERT and with an AppendBatch, in two days, a batch of a
// tenant that appends to tnaoTable, reads of the rows and of their
// aggregates, a batch whose AppendBatch has a row that breaks CHECK, and a
// TRUNCATE TABLE of aoTable.
func appendRequests() []txOp {
	row := func(at time.Time, k int64, w string) []Value {
		return []Value{TimestampValue(at.Unix(), 0), Int64Value(k), Float64Value(1.25), StringValue(w), NullValue()}
	}
	insert := func(table string, rows ...[]Value) Step {
		s := Step{SQL: "INSERT INTO " + table + " (" + strings.Join(appendColumns, ", ") + ") VALUES " + strings.TrimSuffix(strings.Repeat("(?, ?, ?, ?, ?), ", len(rows)), ", ")}
		for _, r := range rows {
			s.Params = append(s.Params, r...)
		}
		return s
	}
	day0, day1 := aoDays[0].Add(time.Hour), aoDays[1].Add(time.Hour)
	dst := tnaoTimes[0]
	return []txOp{
		opAppendSetup: {method: MethodExecuteTx, steps: slices.Concat([]Step{{SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: createData("t0", false)}}, createAppendOnlySteps()), key: ddlMarkerKey(1)},
		opAppendRows: {method: MethodExecuteTx, steps: []Step{
			{SQL: "INSERT INTO t0 " + insertColumns + " VALUES (?, ?, ?, ?)", Params: []Value{Int64Value(1), StringValue("a"), NullValue(), Int64Value(startAmount)}},
			insert(aoTable, row(day0, 1, "a1"), row(day1, 2, "a2")),
			markerStep(2),
		}, appends: []AppendBatch{{Table: aoTable, Columns: appendColumns, Rows: [][]Value{row(day0.Add(time.Minute), 3, "a3")}}}},
		opAppendTenant: {method: MethodExecuteTx, tenant: "a", steps: []Step{insert(tnaoTable, row(dst.Add(-3*time.Hour), 4, "a4"), row(dst.Add(3*time.Hour), 6, "a5")), markerStepIn("a", 3)}},
		opAppendRead:   {method: MethodQuery, steps: []Step{{SQL: "SELECT at, w FROM " + aoTable + " ORDER BY at DESC LIMIT 2"}}},
		opAppendBad: {method: MethodExecuteTx, tenant: "a", steps: []Step{markerStepIn("a", 4)}, appends: []AppendBatch{
			{Table: tnaoTable, Columns: appendColumns, Rows: [][]Value{row(dst, 1, "b1"), row(dst, -1, "b2")}},
		}, badRow: &BadRow{Append: 0, Row: 1, Reason: reasons.CheckViolation.Reason()}},
		opAppendAggregates: {method: MethodQuery, tenant: "a", steps: []Step{{SQL: "SELECT date_trunc('day', at, '" + dstZone + "') AS d, count(*) AS n, percentile(k, 0.5) AS m, date_part('hour', min(at), '" + dstZone + "') AS h FROM " + tnaoTable + " GROUP BY date_trunc('day', at, '" + dstZone + "') ORDER BY d"}}},
		opAppendTruncate:   {method: MethodExecuteTx, steps: []Step{{SQL: "TRUNCATE TABLE " + aoTable}, markerStep(5)}},
		opAppendReadAfter:  {method: MethodQuery, steps: []Step{selectAll(aoTable)}},
	}
}

// appendOutcomes are the outcomes of the operations of appendRequests.
var appendOutcomes = []Outcome{OK, OK, OK, OK, Fail, OK, OK, OK}

// appendRun runs appendRequests on a server, and returns the history and the
// commits.
func appendRun(t *testing.T) ([]Op, []Commit) {
	t.Helper()
	ops, commits, _ := runScript(t, appendRequests(), appendOutcomes)
	return ops, commits
}

// columnarOf returns the index of the first Columnar mutation of the type T
// in the entry of c, and the mutation.
func columnarOf[T logentry.Mutation](t *testing.T, c Commit) (int, T) {
	t.Helper()
	for i, m := range effectsOf(t, c) {
		if x, ok := m.(T); ok {
			return i, x
		}
	}
	var zero T
	t.Fatalf("the entry at LSN %d has no mutation of the type %T", c.LSN, zero)
	return -1, zero
}

// TestTheChecksFindNoViolationInTheAppendScript runs the script of the
// Append-Only tables, and checks that CheckTransactions finds nothing: the
// appended rows, the reads in the order of the time, date_trunc, date_part,
// percentile, the error of the bad row, and the TRUNCATE TABLE agree with
// the model.
func TestTheChecksFindNoViolationInTheAppendScript(t *testing.T) {
	ops, commits := appendRun(t)
	vs, err := CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Errorf("CheckTransactions reported violations of a correct server: %v", vs)
	}
	if got := len(ops[opAppendRead].Response.Results[0].Rows); got != 2 {
		t.Errorf("the read of the last rows returned %d rows, want 2", got)
	}
	if scenes := countAppendScenes(ops); scenes[SceneDateTruncAcrossDST] != 1 {
		t.Errorf("the scenes of the script are %v, want one read by the days of a change of the daylight saving time", scenes)
	}
}

// TestCheckTransactionsReportsAnEntryThatLosesAnAppendedRow drops an append
// of a day from the entry of a batch, which keeps its other writes: the rows
// of its statements are lost, which breaks CL-1.
func TestCheckTransactionsReportsAnEntryThatLosesAnAppendedRow(t *testing.T) {
	ops, commits := appendRun(t)
	i := commitOf(t, commits, 2)
	at, a := columnarOf[logentry.ColumnarAppend](t, commits[i])
	commits[i] = editEntry(t, commits[i], func(ms []logentry.Mutation) []logentry.Mutation { return slices.Delete(ms, at, at+1) })
	checkReports(t, ops, commits, "CL-1", "appends 0 rows", "in the day "+strconv.Itoa(int(a.PartitionDay)), "statements append 2")
}

// TestCheckTransactionsReportsAnAppendOfAnotherValue changes the value of a
// row that an entry appends: the entry appends another row than its
// statements compute, which breaks TX-3.
func TestCheckTransactionsReportsAnAppendOfAnotherValue(t *testing.T) {
	ops, commits := appendRun(t)
	i := commitOf(t, commits, 3)
	commits[i] = editEntry(t, commits[i], func(ms []logentry.Mutation) []logentry.Mutation {
		for j, m := range ms {
			if a, ok := m.(logentry.ColumnarAppend); ok {
				a.Rows = slices.Clone(a.Rows)
				a.Rows[0] = colRowOf(t, a.Rows[0], "zz")
				ms[j] = a
			}
		}
		return ms
	})
	checkReports(t, ops, commits, "TX-3", "appends other rows")
}

// colRowOf returns the canonical value v with the payload of its last
// field, the column note or w, replaced by s.
func colRowOf(t *testing.T, v []byte, s string) []byte {
	t.Helper()
	i := strings.LastIndex(string(v), "a")
	if i < 0 {
		t.Fatalf("the row has no string of the load")
	}
	out := slices.Clone(v[:i])
	out[len(out)-1] = byte(len(s) + 1)
	return append(out, s...)
}

// TestCheckTransactionsReportsASequenceNumberThatTheCounterDidNotGive moves
// the first sequence number of an append: the numbers do not continue the
// counter of the table and the tenant, which breaks TX-2.
func TestCheckTransactionsReportsASequenceNumberThatTheCounterDidNotGive(t *testing.T) {
	ops, commits := appendRun(t)
	i := commitOf(t, commits, 3)
	at, a := columnarOf[logentry.ColumnarAppend](t, commits[i])
	a.FirstSeq += 5
	commits[i] = editEntry(t, commits[i], func(ms []logentry.Mutation) []logentry.Mutation { ms[at] = a; return ms })
	checkReports(t, ops, commits, "TX-2", "from the sequence number 6")
}

// TestCheckTransactionsReportsAnExpiryBeforeTheTTL adds an entry of the
// leader that expires the first day of the rows of aoTable: with the leader
// time of the run, the TTL of the day has not passed, which breaks CL-1. With
// a leader time after the TTL, the expiry breaks nothing.
func TestCheckTransactionsReportsAnExpiryBeforeTheTTL(t *testing.T) {
	ops, commits := appendRun(t)
	_, a := columnarOf[logentry.ColumnarAppend](t, commits[commitOf(t, commits, 2)])
	expiry := func(at time.Time) Commit {
		last := commits[len(commits)-1]
		e := logentry.Entry{LeaderTime: at, Mutations: []logentry.Mutation{logentry.ExpireColumnarParts{TableID: a.TableID, Partitions: []logentry.ExpiredPartition{{PartitionDay: a.PartitionDay, MaxTimestamp: a.Timestamps[len(a.Timestamps)-1]}}}}}
		data, err := logentry.EncodeEntry(e)
		if err != nil {
			t.Fatal(err)
		}
		return Commit{LSN: last.LSN + 1, Data: data}
	}
	e, err := logentry.DecodeEntry(commits[len(commits)-1].LSN, commits[len(commits)-1].Data)
	if err != nil {
		t.Fatal(err)
	}
	checkReports(t, ops, append(slices.Clone(commits), expiry(e.LeaderTime.Add(time.Millisecond))), "CL-1", "whose TTL passes after the leader time")
	vs, err := CheckTransactions(ops, append(slices.Clone(commits), expiry(ttlClock)))
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Errorf("CheckTransactions reported violations of an expiry past the TTL: %v", vs)
	}
}

// TestCheckTransactionsReportsABadRowThatFailsAtAnotherIndex changes the
// index of the row in the metadata of the error of the batch with a bad row,
// which breaks TX-4, as does a success of that batch.
func TestCheckTransactionsReportsABadRowThatFailsAtAnotherIndex(t *testing.T) {
	ops, commits := appendRun(t)
	ops[opAppendBad].RowIndex = "0"
	checkReports(t, ops, commits, "TX-4", "rowIndex \"0\"")
	ops[opAppendBad].Outcome = OK
	checkReports(t, ops, commits, "TX-4", "succeeded")
}

// TestSameAppendOnlyComparesTheTimeIndexAndTheTTL gives sameAppendOnly the
// statement of aoTable and descriptors with its TIME INDEX and TTL, which
// agree, and with another TTL, another column of TIME INDEX, or no
// Append-Only table, which do not.
func TestSameAppendOnlyComparesTheTimeIndexAndTheTTL(t *testing.T) {
	p, err := syntax.Parse(createAppendOnlySteps()[0].SQL)
	if err != nil {
		t.Fatal(err)
	}
	s := p.Statement.(*syntax.CreateTable)
	day, ok := timeval.IntervalFromMicros(logentry.MicrosPerDay)
	two, ok2 := timeval.IntervalFromMicros(2 * logentry.MicrosPerDay)
	if !ok || !ok2 {
		t.Fatal("no INTERVAL of a day")
	}
	table := func(appendOnly bool, timeIndex catalog.ColumnID, ttl timeval.Interval) *catalog.Table {
		return &catalog.Table{AppendOnly: appendOnly, TimeIndexColumn: timeIndex, TTLInterval: ttl, Columns: []catalog.Column{{ID: 1, Name: "at"}, {ID: 2, Name: "k"}}}
	}
	if err := sameAppendOnly(s, table(true, 1, day)); err != nil {
		t.Errorf("sameAppendOnly of the descriptor of the statement = %v", err)
	}
	for name, d := range map[string]*catalog.Table{
		"another TTL":        table(true, 1, two),
		"another TIME INDEX": table(true, 2, day),
		"a standard table":   table(false, 0, timeval.Interval{}),
	} {
		if err := sameAppendOnly(s, d); err == nil {
			t.Errorf("sameAppendOnly of a descriptor with %s found no difference", name)
		}
	}
}
