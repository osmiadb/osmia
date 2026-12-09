package harness

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The load of a run on a server writes and reads two Append-Only tables
// too. aoTable has no tenant column and a TTL of one day, and lives on the
// global shard with the other shared tables. tnaoTable has a tenant column,
// and lives on the Data Shard of each tenant. Both have a column of TIME
// INDEX, an INT64 column k with INDEX and CHECK (k >= 0), a FLOAT64 column, a
// column w that names each row once, and a column that can be NULL.
//
// The times of the rows of aoTable are in two UTC days of the year 2100, so
// that no TTL passes in a run, unless a life starts with the clock of the
// operating system of the server stopped between those days
// (planServerTTL). The times of the rows of tnaoTable are around the
// changes of the daylight saving time of 2026 in America/New_York, so that
// date_trunc and date_part with that time zone meet days of 23 and of 25
// hours.
//
// The setup creates both tables. The load sends these requests on them:
//
//   - a batch with a marker that writes rows of the standard tables of its
//     shard, as the other batches do, and appends rows to the Append-Only
//     table of the same shard with INSERT, with a structured AppendBatch, or
//     both, so that the rows and the table changes commit in one entry. Some
//     go as an interactive transaction when they have no AppendBatch,
//   - a batch with structured AppendBatch elements, of which one row breaks
//     CHECK, or has a value of another type, so that the whole batch fails
//     with the index of the AppendBatch and of the row,
//   - a Query that reads the rows, counts and sums them, takes the
//     percentile of k, groups them by date_trunc, time_bucket, or date_part,
//     reads them by the equality of the indexed column, and reads the last
//     rows in the order of the time,
//   - a batch that truncates an Append-Only table, of a tenant or whole,
//   - a batch that purges a tenant of aoTenants, whose rows share the parts
//     of the Data Shard of the first tenant of the load with the rows of the
//     other tenants of that shard.
//
// In about one load in percentileProbeOneIn, a Query keeps more values of
// percentile than the working memory of a statement holds.

// The Append-Only tables of the load of a run on a server.
const (
	aoTable   = "ao"
	tnaoTable = tenantTablePrefix + "ao"
)

// isAppendOnlyTable reports whether the table name of the load is an
// Append-Only table.
func isAppendOnlyTable(name string) bool { return name == aoTable || name == tnaoTable }

// appendColumns are the columns that the load writes into an Append-Only
// table, in a batch with a tenant ID for tnaoTable.
var appendColumns = []string{"at", "k", "x", "w", "note"}

// createAppendOnlySteps returns the statements that create the Append-Only
// tables of the load.
func createAppendOnlySteps() []Step {
	return []Step{
		{SQL: "CREATE APPEND ONLY TABLE " + aoTable + " (at TIMESTAMP, k INT64, x FLOAT64, w STRING, note Nullable(STRING), TIME INDEX (at), INDEX (k), CHECK (k >= 0)) TTL at + INTERVAL '1 day'"},
		{SQL: "CREATE APPEND ONLY TABLE " + tnaoTable + " (g STRING, at TIMESTAMP, k INT64, x FLOAT64, w STRING, note Nullable(STRING), TENANT KEY (g), TIME INDEX (at), INDEX (k), CHECK (k >= 0))"},
	}
}

// aoDays are the starts of the UTC days of the rows of aoTable. A server
// whose clock stands at ttlClock expires the first of them, and keeps the
// second.
var aoDays = []time.Time{
	time.Date(2100, time.January, 1, 0, 0, 0, 0, time.UTC),
	time.Date(2100, time.January, 5, 0, 0, 0, 0, time.UTC),
}

// ttlClock is the time at which planServerTTL stops the clock of a server:
// more than the TTL of aoTable after the first day of aoDays, and before
// the second.
var ttlClock = time.Date(2100, time.January, 3, 0, 0, 0, 0, time.UTC)

// dstZone is the time zone of the reads of tnaoTable with date_trunc and
// date_part.
const dstZone = "America/New_York"

// tnaoTimes are the times around which the rows of tnaoTable are: the
// changes of the daylight saving time of 2026 in dstZone, and a day in the
// summer.
var tnaoTimes = []time.Time{
	time.Date(2026, time.March, 8, 7, 0, 0, 0, time.UTC),
	time.Date(2026, time.November, 1, 6, 0, 0, 0, time.UTC),
	time.Date(2026, time.June, 15, 12, 0, 0, 0, time.UTC),
}

// tnaoSpread is how far from its time of tnaoTimes a row of tnaoTable is, at
// most, before or after it.
const tnaoSpread = 30 * time.Hour

// aoFloats are the FLOAT64 values of the rows: decimal fractions that ALP
// encodes as integers.
var aoFloats = []float64{0.5, 1.25, 12.34, -3.75, 100, 0.1, 2.2, -0.001}

// The rows of an append of the load, at most, and the requests of the load
// of the Append-Only tables of each worker: one in appendOpOneIn of the
// requests of the load, after them.
const (
	appendRowsMax = 3
	appendOpOneIn = 3
)

// percentileProbeOneIn says how often a seed schedules a Query that keeps
// more values of percentile than the working memory of a statement holds.
const percentileProbeOneIn = 4

// AppendBatch is a structured AppendBatch of a batch: rows for the columns
// Columns of the Append-Only table Table.
type AppendBatch struct {
	Table   string    `json:"table"`
	Columns []string  `json:"columns"`
	Rows    [][]Value `json:"rows"`
}

// BadRow is the row of an AppendBatch of a batch that breaks a rule: the
// row Row of the AppendBatch Append, whose error has the reason Reason.
type BadRow struct {
	Append int    `json:"append"`
	Row    int    `json:"row"`
	Reason string `json:"reason"`
}

// protoAppends returns the AppendBatch elements of appends.
func protoAppends(appends []AppendBatch) ([]*osmiav1.AppendBatch, error) {
	out := make([]*osmiav1.AppendBatch, len(appends))
	for i, a := range appends {
		b := &osmiav1.AppendBatch{Table: a.Table, Columns: a.Columns}
		for _, row := range a.Rows {
			values, err := protoValues(row)
			if err != nil {
				return nil, err
			}
			b.Rows = append(b.Rows, &osmiav1.Row{Values: values})
		}
		out[i] = b
	}
	return out, nil
}

// appendLoad is the shape of the load of the Append-Only tables.
type appendLoad struct {
	// tenants are the tenant IDs of the rows of tnaoTable besides those of
	// the load: two IDs of the Data Shard of the first tenant of the load.
	tenants []string
	// rows is the number of the rows that the load appended before, which
	// names the next row.
	rows int
}

// newAppendLoad returns the shape of the load of the Append-Only tables of
// a load whose tenants are tenants.
func newAppendLoad(tenants []string) *appendLoad {
	a := &appendLoad{}
	shard := shardmap.Default().ShardForTenant(tenants[0])
	for i := 0; len(a.tenants) < 2; i++ {
		cand := fmt.Sprintf("ao-tenant-%d", i)
		if shardmap.Default().ShardForTenant(cand) == shard {
			a.tenants = append(a.tenants, cand)
		}
	}
	return a
}

// appendTenant returns a tenant ID for a request on tnaoTable: one of the
// load, or one of the tenants of the Append-Only tables.
func (p *planner) appendTenant(rng *rand.Rand) string {
	if rng.IntN(2) == 0 {
		return p.ao.tenants[rng.IntN(len(p.ao.tenants))]
	}
	return p.tenants[rng.IntN(len(p.tenants))]
}

// appendRow returns the values of the next row of the Append-Only table
// name, for appendColumns.
func (p *planner) appendRow(rng *rand.Rand, name string) []Value {
	p.ao.rows++
	var at time.Time
	if name == aoTable {
		at = aoDays[rng.IntN(len(aoDays))].Add(time.Duration(rng.Int64N(int64(24 * time.Hour))))
	} else {
		at = tnaoTimes[rng.IntN(len(tnaoTimes))].Add(time.Duration(rng.Int64N(int64(2*tnaoSpread))) - tnaoSpread)
	}
	at = uniqueTime(at, p.ao.rows)
	note := NullValue()
	if rng.IntN(3) > 0 {
		note = StringValue(fmt.Sprintf("n%d", rng.IntN(4)))
	}
	return []Value{
		TimestampValue(at.Unix(), int32(at.Nanosecond())),
		Int64Value(int64(rng.IntN(10))),
		Float64Value(aoFloats[rng.IntN(len(aoFloats))]),
		StringValue("a" + strconv.Itoa(p.ao.rows)),
		note,
	}
}

// uniqueTime returns at in its second, plus n microseconds: the time of the
// row number n of the load, which no other row of the load has, so that
// ORDER BY of the time gives one order of the rows. n is less than a
// million.
func uniqueTime(at time.Time, n int) time.Time {
	return at.Truncate(time.Second).Add(time.Duration(n) * time.Microsecond)
}

// appendInsert returns an INSERT of 1 to appendRowsMax rows into the
// Append-Only table name.
func (p *planner) appendInsert(rng *rand.Rand, name string) Step {
	var tuples []string
	var params []Value
	for range 1 + rng.IntN(appendRowsMax) {
		tuples = append(tuples, "(?, ?, ?, ?, ?)")
		params = append(params, p.appendRow(rng, name)...)
	}
	return Step{SQL: "INSERT INTO " + name + " (" + strings.Join(appendColumns, ", ") + ") VALUES " + strings.Join(tuples, ", "), Params: params}
}

// appendBatch returns an AppendBatch of 0 to appendRowsMax rows of the
// Append-Only table name.
func (p *planner) appendBatch(rng *rand.Rand, name string) AppendBatch {
	b := AppendBatch{Table: name, Columns: appendColumns}
	for range rng.IntN(appendRowsMax + 1) {
		b.Rows = append(b.Rows, p.appendRow(rng, name))
	}
	return b
}

// appendOp returns the next request of a worker on the Append-Only tables,
// which reads its random numbers from rng.
func (p *planner) appendOp(rng *rand.Rand, modes *rand.Rand) txOp {
	tn := ""
	name := aoTable
	if rng.IntN(2) == 0 {
		tn, name = p.appendTenant(rng), tnaoTable
	}
	switch k := rng.IntN(100); {
	case k < 18:
		return p.threeStoreOp(rng, modes, tn, name)
	case k < 35:
		steps := p.writes(rng, tn)
		insert := rng.IntN(3) > 0
		if insert {
			steps = append(steps, p.appendInsert(rng, name))
		}
		var appends []AppendBatch
		if !insert || rng.IntN(3) == 0 {
			appends = append(appends, p.appendBatch(rng, name))
		}
		op := txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps), appends: appends}
		if len(appends) == 0 {
			return p.sendMode(modes, op)
		}
		return op
	case k < 50:
		return p.badAppend(rng, tn, name)
	case k < 86:
		return txOp{method: MethodQuery, tenant: tn, steps: []Step{p.appendRead(rng, name)}}
	case k < 90:
		step := Step{SQL: "TRUNCATE TABLE " + name}
		return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{step})}
	}
	tn = p.ao.tenants[rng.IntN(len(p.ao.tenants))]
	return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{{SQL: "PURGE TENANT ?", Params: []Value{StringValue(tn)}}})}
}

// threeStoreOp returns a single transaction that atomically writes across all
// three stores (KV DML + Columnar append + Stream EMIT/EmitMutation) on one
// shard. When it has no structured AppendBatch or EmitMutation, it also runs
// as an interactive Transaction (including rollbacks) via sendMode.
func (p *planner) threeStoreOp(rng *rand.Rand, modes *rand.Rand, tn, aoName string) txOp {
	steps := p.writes(rng, tn)
	insert := rng.IntN(3) > 0
	if insert {
		steps = append(steps, p.appendInsert(rng, aoName))
	}
	var appends []AppendBatch
	if !insert || rng.IntN(3) == 0 {
		appends = append(appends, p.appendBatch(rng, aoName))
	}
	events := p.events(rng, tn, 1, false)
	events[0].stream = keepStream
	if len(appends) == 0 && rng.IntN(2) == 0 {
		events[0].structured = false
	}
	emitSQL, emits := p.emitSteps(tn, events)
	steps = append(steps, emitSQL...)
	op := txOp{
		method:  MethodExecuteTx,
		tenant:  tn,
		steps:   p.markedIn(tn, steps),
		appends: appends,
		emits:   emits,
	}
	if len(appends) == 0 && len(emits) == 0 {
		return p.sendMode(modes, op)
	}
	return op
}

// badAppend returns a batch with a marker, a valid KV update, a valid Stream
// EMIT, and one to three AppendBatch elements of the Append-Only table name,
// one of whose rows breaks CHECK or has a STRING in the column k of INT64.
// The batch must abort atomically so neither the KV update nor the Stream
// EMIT takes effect.
func (p *planner) badAppend(rng *rand.Rand, tn, name string) txOp {
	var appends []AppendBatch
	for range 1 + rng.IntN(3) {
		b := p.appendBatch(rng, name)
		if len(b.Rows) == 0 {
			b.Rows = append(b.Rows, p.appendRow(rng, name))
		}
		appends = append(appends, b)
	}
	bad := &BadRow{Append: rng.IntN(len(appends))}
	bad.Row = rng.IntN(len(appends[bad.Append].Rows))
	row := appends[bad.Append].Rows[bad.Row]
	if rng.IntN(2) == 0 {
		row[1], bad.Reason = Int64Value(-1-int64(rng.IntN(5))), reasons.CheckViolation.Reason()
	} else {
		row[1], bad.Reason = StringValue("k"), reasons.TypeMismatch.Reason()
	}
	kvTable := p.tables[0]
	if tn != "" {
		kvTable = p.tenantTables[0]
	}
	events := p.events(rng, tn, 1, false)
	events[0].stream, events[0].structured = keepStream, false
	emitSQL, _ := p.emitSteps(tn, events)
	steps := append([]Step{{
		SQL:    "UPDATE " + kvTable + " SET n = n + 1 WHERE k = 0",
		Params: nil,
	}}, emitSQL...)
	return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps), appends: appends, badRow: bad}
}

// appendRead returns a statement that reads the Append-Only table name.
func (p *planner) appendRead(rng *rand.Rand, name string) Step {
	switch k := rng.IntN(9); k {
	case 0:
		return selectAll(name)
	case 1:
		return Step{SQL: "SELECT count(*) AS n, sum(k) AS s, min(at) AS lo, max(at) AS hi, percentile(k, 0.5) AS m, percentile(k, 0.25) AS q FROM " + name}
	case 2:
		day := "date_trunc('day', at, '" + dstZone + "')"
		return Step{SQL: "SELECT " + day + " AS d, count(*) AS n, percentile(k, 0.75) AS q FROM " + name + " GROUP BY " + day + " ORDER BY d"}
	case 3:
		hour := "date_part('hour', at, '" + dstZone + "')"
		return Step{SQL: "SELECT " + hour + " AS h, count(*) AS n FROM " + name + " GROUP BY " + hour + " ORDER BY h"}
	case 4:
		bucket := "time_bucket(INTERVAL '6 hours', at)"
		return Step{SQL: "SELECT " + bucket + " AS b, count(*) AS n, sum(k) AS s FROM " + name + " GROUP BY " + bucket + " ORDER BY b"}
	case 5:
		return Step{SQL: "SELECT w, at FROM " + name + " WHERE k = ?", Params: []Value{Int64Value(int64(rng.IntN(10)))}}
	case 6:
		return Step{SQL: "SELECT w FROM " + name + " WHERE k IN (?, ?)", Params: []Value{Int64Value(int64(rng.IntN(10))), Int64Value(int64(rng.IntN(10)))}}
	case 7:
		week, dow := "date_trunc('week', at)", "date_part('dow', at, '"+dstZone+"')"
		return Step{SQL: "SELECT " + week + " AS d, " + dow + " AS dow, count(*) AS n FROM " + name + " GROUP BY " + week + ", " + dow + " ORDER BY d, dow"}
	}
	return Step{SQL: "SELECT at, w FROM " + name + " ORDER BY at DESC LIMIT " + strconv.Itoa(1+rng.IntN(4))}
}

// percentileProbeOp returns a Query whose statement keeps just under 64 MiB
// in its working memory, with the two rows of a UNION of long strings, as
// bitmapMemProbeOp does, and keeps a value of percentile for each of them,
// and for each row of aoTable, which takes the statement over the limit.
// It sends about 33 KiB, and returns no rows.
func percentileProbeOp() txOp {
	const sql = "WITH " +
		"b0 AS (SELECT CAST(? AS STRING) AS s), " +
		"b1 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b0), " +
		"b2 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b1), " +
		"b3 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b2), " +
		"b4 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b3), " +
		"b5 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b4), " +
		"u AS (" +
		"SELECT '1' || s || ? AS x FROM b5 " +
		"UNION " +
		"SELECT '2' || s || ? AS x FROM b5 " +
		"UNION ALL " +
		"SELECT w AS x FROM " + aoTable +
		") SELECT percentile(char_length(x), 0.5) AS m FROM u"
	seedStr := StringValue(strings.Repeat("a", 1023))
	padStr := StringValue(strings.Repeat("b", 32408))
	return txOp{method: MethodQuery, steps: []Step{{SQL: sql, Params: []Value{seedStr, padStr, padStr}}}, percentileProbe: true}
}

// finalAppendReads returns the Queries that read every row of the
// Append-Only tables after the load, their counts, sums, and percentiles,
// which a life after a changed bit of a part compares with the life before
// it, and the counts of the rows of tnaoTable by their days in dstZone.
func finalAppendReads() []txOp {
	var ops []txOp
	for _, name := range []string{aoTable, tnaoTable} {
		ops = append(ops,
			txOp{method: MethodQuery, steps: []Step{selectAll(name)}},
			txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT count(*) AS n, sum(k) AS s, min(at) AS lo, max(at) AS hi, percentile(k, 0.5) AS m FROM " + name}}},
		)
	}
	day := "date_trunc('day', at, '" + dstZone + "')"
	return append(ops, txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT " + day + " AS d, count(*) AS n FROM " + tnaoTable + " GROUP BY " + day + " ORDER BY d"}}})
}

// appendSetup returns the statements of the setup on the Append-Only table
// name, in a batch with the tenant ID tn for tnaoTable: an insert of a row
// in each day of aoDays into aoTable, so that the expiry of a TTL has rows
// to delete, and of a row into tnaoTable. rng is the stream of the setup.
func (p *planner) appendSetup(rng *rand.Rand, name string) Step {
	if name == tnaoTable {
		return p.appendInsert(rng, name)
	}
	var tuples []string
	var params []Value
	for _, day := range aoDays {
		row := p.appendRow(rng, name)
		at := uniqueTime(day.Add(time.Duration(rng.Int64N(int64(24*time.Hour)))), p.ao.rows)
		row[0] = TimestampValue(at.Unix(), int32(at.Nanosecond()))
		tuples = append(tuples, "(?, ?, ?, ?, ?)")
		params = append(params, row...)
	}
	return Step{SQL: "INSERT INTO " + name + " (" + strings.Join(appendColumns, ", ") + ") VALUES " + strings.Join(tuples, ", "), Params: params}
}

// errorInfoOf returns the reason and the metadata of the error ce.
func errorInfoOf(ce *connect.Error) (string, map[string]string, error) {
	for _, d := range ce.Details() {
		m, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			return "", nil, fmt.Errorf("decode a detail of the error %w: %w", ce, err)
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			return info.GetReason(), info.GetMetadata(), nil
		}
	}
	return "", nil, nil
}

// expectedFailureEnd returns the end of the operation of a request that
// expects a failure, when it ended with that failure: a batch with a bad row
// that failed with CHECK_VIOLATION or TYPE_MISMATCH, which keeps the
// metadata appendIndex and rowIndex, a Query of percentile that failed with
// SIZE_LIMIT_EXCEEDED and limit=statement_memory, and a batch of a REDRIVE
// near the limit of the writes that failed with TX_TOO_LARGE and
// limit=writes. ok is false for another end, which the checks then compare
// with what the request expects.
func expectedFailureEnd(sendErr error, cut bool, req *Request) (end Event, ok bool, err error) {
	if req.BadRow == nil && !req.PercentileProbe && !req.RedriveProbe {
		return Event{}, false, nil
	}
	ce, isConnect := errors.AsType[*connect.Error](sendErr)
	if !isConnect || !ce.IsRemote() {
		return Event{}, false, nil
	}
	reason, md, err := errorInfoOf(ce)
	if err != nil {
		return Event{}, false, err
	}
	end = Event{Type: string(Fail), Code: ce.Code().String(), Reason: reason, Cut: cut, Error: sendErr.Error()}
	switch {
	case req.BadRow != nil && (reason == reasons.CheckViolation.Reason() || reason == reasons.TypeMismatch.Reason()):
		end.AppendIndex, end.RowIndex = md["appendIndex"], md["rowIndex"]
		return end, true, nil
	case req.PercentileProbe && reason == reasons.SizeLimitExceeded.Reason() && md["limit"] == "statement_memory",
		req.RedriveProbe && reason == reasons.TxTooLarge.Reason() && md["limit"] == "writes":
		end.ErrorLimit = md["limit"]
		return end, true, nil
	}
	return Event{}, false, nil
}
