package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// The load of the columnar projection runs on the tables of the analytic
// queries (analytics_load.go) and on clGlob, a GLOBAL table that only this
// load writes. One worker, the worker of the projection, sends its requests
// one after the other (columnarPlan), while the other workers read and
// write the same tables:
//
//   - Batches of bulk inserts of clBulkMin to clBulkMax events each, as
//     INSERT INTO ... SELECT * FROM unnest($p1): into an_ev_dev for the one
//     tenant of h_dev (clDevTenant), two into an_g in one batch, and now
//     and then into the events of a tenant of another tenant type. Each
//     crosses the number of unsealed rows from which a shard with the small
//     thresholds seals a table, so the shard seals the rows into .cpart
//     files while the other workers write and read them. The rows of
//     an_ev_dev are of one tenant, so its files hold one tenant. The batches
//     are small: the test-only build checks the whole state of a shard at
//     each step of its storage engine, which makes a large table slow in
//     each of the many runs of the faults. A test of the projection sends a
//     bulk insert of more rows than a Row Group (clRowGroupBulk).
//   - An UPDATE of a quarter of the bulk rows of an_g, and a DELETE of some
//     bulk rows of an_ev_dev, which mark sealed rows, so that a rewrite
//     removes their stale copies.
//   - Instant changes of the definition of an_g across its sealed rows:
//     ADD COLUMN, an UPDATE of the new column, DROP COLUMN, and DROP INDEX.
//     An ADD INDEX of a table with rows runs as a job, which the load does
//     not start.
//   - A Transaction that reads clGlob before an UPDATE of half of its sealed
//     rows, and then, after the rewrite of its file and a checkpoint, reads
//     every row of it again through the file that its snapshot holds.
//   - Queries over the sealed rows that the server refuses at a limit: a
//     FILL of more than maxFillBuckets buckets (fill_buckets), with a
//     tenant, CROSS TENANT, and without a tenant, and aggregates of the
//     events with long values that need more working memory than a
//     statement has (statement_memory, clMemoryProbe).
//   - A TRUNCATE TABLE or a PURGE TENANT of clDevTenant, which retires its
//     file of one tenant, and a TRUNCATE TABLE of the tenant of the third
//     bulk insert, whose file can hold rows of other tenants, which a
//     rewrite then removes.
//
// The waits of the worker give the steps of the projection the time to
// seal and to rewrite.

// clGlob is the GLOBAL table of the Transaction across the rewrite of its
// file.
const clGlob = "cl_g"

// The rows of a bulk insert of the load of the projection, and of the
// insert into clGlob.
const (
	clBulkMin = 90
	clBulkMax = 140
	clRows    = 100
)

// clBulkIDs is the first ID of the rows of the bulk inserts. A bulk insert
// of the batch with the marker m writes the IDs from clBulkIDs + m *
// clBulkSpan on, which no other insert of the load writes.
const (
	clBulkIDs  int64 = 1 << 40
	clBulkSpan int64 = 1 << 14
)

// clLongEvery says which rows of a bulk insert get the long value of the
// column w (writers): one in clLongEvery, so that the files hold STRING
// values that they do not hold whole, and the most of the rows stay out of
// the value files of the storage engine.
const clLongEvery = 97

// writers returns the two values of the column w that the next batch can
// write: "m" and its marker, and the same with longWriterBytes more bytes.
// writerMarker reads the marker back from both.
func (p *planner) writers() (short, long history.Value) {
	m := p.markers + 1
	return history.StringValue(fmt.Sprintf("m%d", m)), history.StringValue(fmt.Sprintf("m%d.%s", m, strings.Repeat("w", longWriterBytes)))
}

// clStepWait is the time for which the worker of the projection waits for
// the steps of the projection before a request that needs them.
const clStepWait = 200 * time.Millisecond

// clDevTenant is the one tenant of anTenants of the tenant type h_dev, so
// that the rows of an_ev_dev are of one tenant.
func clDevTenant() string {
	i := slices.IndexFunc(anTenants, func(tn string) bool { return check.RefTypeName(tn) == "h_dev" })
	return anTenants[i]
}

// columnarCreateSteps returns the statements that create clGlob.
func columnarCreateSteps() []history.Step {
	return []history.Step{{SQL: "CREATE TABLE " + clGlob + " (id INT64, n INT64, s STRING, w STRING, PRIMARY KEY (id))"}}
}

// columnarFinalReads returns the requests that read every table of the
// loads of the analytic queries and of the projection after the load:
// CROSS TENANT Queries of the tables with TENANT KEY, and Queries without a
// tenant of the others.
func columnarFinalReads() []txOp {
	ops := []txOp{
		{method: history.MethodQuery, steps: []history.Step{selectAll(anPlan)}},
		{method: history.MethodQuery, steps: []history.Step{selectAll(anGlob)}},
		{method: history.MethodQuery, steps: []history.Step{selectAll(clGlob)}},
	}
	for _, tt := range anTypes {
		for _, name := range []string{anOrg(tt), anEv(tt)} {
			ops = append(ops, txOp{method: history.MethodQuery, steps: []history.Step{{SQL: "CROSS TENANT " + selectAll(name).SQL}}})
		}
	}
	return ops
}

// columnarPlan returns the requests of the worker of the projection.
func (p *planner) columnarPlan(rng *rand.Rand) []txOp {
	var ops []txOp
	add := func(op txOp) { ops = append(ops, op) }
	dev := clDevTenant()
	devLo, devN, op := p.clBulk(rng, dev, anEv("h_dev"), clBulkMin+rng.IntN(clBulkMax-clBulkMin+1))
	add(op)
	gLo, gN, op := p.clBulk(rng, "", anGlob, clBulkMin+rng.IntN(clBulkMax-clBulkMin+1), clBulkMin+rng.IntN(clBulkMax-clBulkMin+1))
	add(op)
	third := ""
	if rng.IntN(2) == 0 {
		others := slices.DeleteFunc(slices.Clone(anTenants), func(tn string) bool { return check.RefTypeName(tn) == "h_dev" })
		third = others[rng.IntN(len(others))]
		_, _, op = p.clBulk(rng, third, anEv(check.RefTypeName(third)), clBulkMin+rng.IntN(clBulkMax-clBulkMin+1))
		add(op)
	}
	clLo := clBulkIDs + (p.markers+1)*clBulkSpan
	add(txOp{method: history.MethodExecuteTx, steps: p.marked([]history.Step{p.clRows(rng, clLo)})})

	refusals := p.clRefusals(dev)
	for _, i := range rng.Perm(len(refusals)) {
		add(refusals[i])
	}

	q := history.Int64Value(gLo + int64(gN)/4)
	add(txOp{method: history.MethodExecuteTx, wait: clStepWait, steps: p.marked([]history.Step{{
		SQL: "UPDATE " + anGlob + " SET n = n + 1, w = $p1 WHERE id >= $p2 AND id < $p3", Params: []history.Value{p.writer(), history.Int64Value(gLo), q},
	}})})
	del := history.Int64Value(devLo + int64(min(devN, 30)))
	add(txOp{method: history.MethodExecuteTx, tenant: dev, steps: p.markedIn(dev, []history.Step{{
		SQL: "DELETE FROM " + anEv("h_dev") + " WHERE id >= $p1 AND id < $p2", Params: []history.Value{history.Int64Value(devLo), del},
	}})})

	add(p.clOpenView(rng, clLo))

	add(p.ddlOp([]history.Step{{SQL: "ALTER TABLE " + anGlob + " ADD COLUMN cx Nullable(INT64)"}}))
	set := txOp{method: history.MethodExecuteTx, minLatestCatalog: true, steps: p.marked([]history.Step{{
		SQL: "UPDATE " + anGlob + " SET cx = n, w = $p1 WHERE id >= $p2 AND id < $p3", Params: []history.Value{p.writer(), q, history.Int64Value(gLo + int64(gN)/4 + 32)},
	}})}
	add(set)
	add(txOp{method: history.MethodQuery, minLatestCatalog: true, wait: clStepWait, steps: []history.Step{{SQL: "SELECT count(*) AS c, sum(e.cx) AS s, count(e.cx) AS n FROM " + anGlob + " AS e WHERE e.n >= $p1", Params: []history.Value{history.Int64Value(0)}}}})
	add(p.ddlOp([]history.Step{{SQL: "ALTER TABLE " + anGlob + " DROP COLUMN cx"}}))
	add(p.ddlOp([]history.Step{{SQL: "ALTER TABLE " + anGlob + " DROP INDEX (at)"}}))

	removal := "PURGE TENANT"
	if rng.IntN(2) == 0 {
		removal = "TRUNCATE TABLE " + anEv("h_dev")
	}
	add(txOp{method: history.MethodExecuteTx, tenant: dev, wait: clStepWait, steps: p.markedIn(dev, []history.Step{{SQL: removal}})})
	if third != "" {
		add(txOp{method: history.MethodExecuteTx, tenant: third, steps: p.markedIn(third, []history.Step{{SQL: "TRUNCATE TABLE " + anEv(check.RefTypeName(third))}})})
	}
	// A read of the events of every tenant after the rewrites that the
	// removals start.
	add(txOp{method: history.MethodQuery, wait: clStepWait, steps: []history.Step{{SQL: "CROSS TENANT SELECT count(*) AS c, sum(e.n) AS s, approx_count_distinct(e.s) AS d FROM " + anEv("h_dev") + " AS e"}}})
	return ops
}

// clBulk returns a batch of bulk inserts of events into the table name,
// with the tenant tn, or with none when tn is "": one insert of each number
// of rows of sizes. It returns the first ID and the number of the rows.
func (p *planner) clBulk(rng *rand.Rand, tn, name string, sizes ...int) (lo int64, n int, op txOp) {
	lo = clBulkIDs + (p.markers+1)*clBulkSpan
	short, long := p.writers()
	var steps []history.Step
	for _, size := range sizes {
		rows := make([]history.Value, size)
		for i := range size {
			w := short
			if (n+i)%clLongEvery == 0 {
				w = long
			}
			rows[i] = history.StructValue(anRow(rng, lo+int64(n+i), w)...)
		}
		n += size
		steps = append(steps, history.Step{SQL: "INSERT INTO " + name + " (" + anEventColumns + ") SELECT * FROM unnest($p1) AS u(" + anEventColumns + ")", Params: []history.Value{history.ArrayValue(rows...)}})
	}
	if tn == "" {
		return lo, n, txOp{method: history.MethodExecuteTx, steps: p.marked(steps)}
	}
	return lo, n, txOp{method: history.MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)}
}

// clRows returns the insert of clRows rows into clGlob, with the IDs from
// lo on.
func (p *planner) clRows(rng *rand.Rand, lo int64) history.Step {
	w, _ := p.writers()
	rows := make([]history.Value, clRows)
	for i := range clRows {
		rows[i] = history.StructValue(history.Int64Value(lo+int64(i)), history.Int64Value(int64(rng.IntN(41)-20)), history.StringValue([]string{"a", "b", "c", ""}[rng.IntN(4)]), w)
	}
	return history.Step{SQL: "INSERT INTO " + clGlob + " (id, n, s, w) SELECT * FROM unnest($p1) AS u(id, n, s, w)", Params: []history.Value{history.ArrayValue(rows...)}}
}

// clOpenView returns the Transaction across the rewrite of the file of
// clGlob, whose rows have the IDs from lo on. Its first statement reads one
// row by its key, which reads no file, and takes its snapshot. Its client
// then marks half of the rows of the file, which makes the shard rewrite
// the file, and inserts rows of clGlob after the rewrite, so that a
// checkpoint makes the rewrite durable. The Transaction then reads every row
// of its snapshot through the old file, and rolls back.
func (p *planner) clOpenView(rng *rand.Rand, lo int64) txOp {
	mark := txOp{method: history.MethodExecuteTx, steps: p.marked([]history.Step{{
		SQL: "UPDATE " + clGlob + " SET n = n + 1, w = $p1 WHERE id >= $p2 AND id < $p3", Params: []history.Value{p.writer(), history.Int64Value(lo), history.Int64Value(lo + clRows/2)},
	}})}
	var tuples []string
	var params []history.Value
	pad := history.StringValue(strings.Repeat("v", 600))
	for i := range 10 {
		tuples = append(tuples, "("+check.ParamMarks(len(params), 4)+")")
		params = append(params, history.Int64Value(lo+clRows+int64(i)), history.Int64Value(int64(rng.IntN(41)-20)), pad, p.writer())
	}
	after := txOp{method: history.MethodExecuteTx, wait: clStepWait, steps: p.marked([]history.Step{{SQL: "INSERT INTO " + clGlob + " (id, n, s, w) VALUES " + strings.Join(tuples, ", "), Params: params}})}
	settle := txOp{method: history.MethodQuery, wait: clStepWait, steps: []history.Step{{SQL: "SELECT count(*) AS c FROM " + clGlob + " AS e WHERE e.id >= $p1", Params: []history.Value{history.Int64Value(lo + clRows)}}}}
	return txOp{
		method:      history.MethodTransaction,
		wait:        clStepWait,
		steps:       []history.Step{{SQL: "SELECT n, w FROM " + clGlob + " WHERE id = $p1", Params: []history.Value{history.Int64Value(lo)}}},
		between:     &mark,
		betweenMore: []txOp{after, settle},
		decide: func([]history.StepResult) ([]history.Step, bool) {
			return []history.Step{{SQL: "SELECT count(*) AS c, sum(e.n) AS s, count(*) FILTER (WHERE e.s = 'a') AS a FROM " + clGlob + " AS e"}}, true
		},
	}
}

// clFillSpan is the span of a FILL of the load of the projection that the
// server refuses: two days of seconds, more than maxFillBuckets buckets.
const clFillSpan = 2 * 86400

// clRefusals returns the Queries over the sealed rows that the server
// refuses at a limit: FILLs of more than maxFillBuckets buckets, with the
// tenant tn, CROSS TENANT, and without a tenant, and clMemoryProbe.
func (p *planner) clRefusals(tn string) []txOp {
	from := anWindows[1][0]
	f, to := history.TimestampValue(from, 0), history.TimestampValue(from+clFillSpan, 0)
	fill := func(name string) string {
		return "SELECT date_trunc('second', e.at, 'UTC') AS b, count(*) AS c, approx_count_distinct(e.s) AS d FROM " + name + " AS e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 second' TIME ZONE 'UTC'"
	}
	ev := anEv(check.RefTypeName(tn))
	limited := func(op txOp, limit string) txOp {
		op.limitProbe = limit
		return op
	}
	return []txOp{
		limited(txOp{method: history.MethodQuery, tenant: tn, steps: []history.Step{{SQL: fill(ev), Params: []history.Value{f, to}}}}, "fill_buckets"),
		limited(txOp{method: history.MethodQuery, steps: []history.Step{{SQL: "CROSS TENANT " + fill(ev), Params: []history.Value{f, to}}}}, "fill_buckets"),
		limited(txOp{method: history.MethodQuery, steps: []history.Step{{SQL: fill(anGlob), Params: []history.Value{f, to}}}}, "fill_buckets"),
		limited(clMemoryProbe(tn, ev), "statement_memory"),
	}
}

// clMemoryProbe returns a Query with the tenant tn of the aggregates of the
// events of the table ev and of three long STRING values, which a UNION
// holds at once. Each value is within the limit of a computed value, and
// the three alone need more working memory than a statement has, so the
// server refuses the Query with the limit statement_memory whatever rows
// the table has.
func clMemoryProbe(tn, ev string) txOp {
	const sql = "WITH " +
		"b0 AS (SELECT CAST($p1 AS STRING) AS s), " +
		"b1 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b0), " +
		"b2 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b1), " +
		"b3 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b2), " +
		"b4 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b3), " +
		"b5 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b4), " +
		"u AS (SELECT '1' || s || $p2 AS x FROM b5 UNION SELECT '2' || s || $p2 AS x FROM b5 UNION SELECT '3' || s || $p2 AS x FROM b5 UNION ALL SELECT e.s AS x FROM "
	return txOp{method: history.MethodQuery, tenant: tn, steps: []history.Step{{
		SQL:    sql + ev + " AS e) SELECT approx_count_distinct(x) AS d, count(*) FILTER (WHERE x <> '') AS c FROM u",
		Params: []history.Value{history.StringValue(strings.Repeat("a", 1023)), history.StringValue(strings.Repeat("b", 32408))},
	}}}
}

// The polls of awaitColumnarParts: the time between two reads of the
// metrics, and the most reads.
const (
	awaitPartsEvery = 50 * time.Millisecond
	awaitPartsReads = 600
)

// awaitColumnarParts waits until the metric osmia_columnar_parts of the
// server at the address addr is n or more: until the steps of the
// projection installed the files that a request after it needs. It fails
// when the server does not reach n files in awaitPartsReads reads.
func awaitColumnarParts(ctx context.Context, addr string, n int) error {
	var got float64
	for range awaitPartsReads {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", nil)
		if err != nil {
			return err
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return fmt.Errorf("read the metrics of the server: %w", err)
		}
		body, err := io.ReadAll(res.Body)
		err = errors.Join(err, res.Body.Close())
		if err != nil {
			return fmt.Errorf("read the metrics of the server: %w", err)
		}
		for line := range strings.Lines(string(body)) {
			if rest, ok := strings.CutPrefix(line, "osmia_columnar_parts "); ok {
				if got, err = strconv.ParseFloat(strings.TrimSpace(rest), 64); err != nil {
					return fmt.Errorf("read the metric osmia_columnar_parts: %w", err)
				}
			}
		}
		if got >= float64(n) {
			return nil
		}
		<-clock.NewTimer(clock.Real{}, awaitPartsEvery).C()
	}
	return fmt.Errorf("the server holds %v .cpart files after %s, want %d", got, awaitPartsEvery*awaitPartsReads, n)
}
