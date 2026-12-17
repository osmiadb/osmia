package conformance

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The rows of the tables of the tests of the sketches: the same rows in the
// table sk_g without a tenant column, and in the table sk_t of the tenants
// sk-00 to sk-15, where the tenant of a row is its id modulo 16. v has
// 10,000 distinct values, and lat a log-normal distribution of latencies in
// milliseconds, with NULL in one row of eleven.
const (
	sketchRows    = 20000
	sketchTenants = 16
	createSkG     = "CREATE TABLE sk_g (id INT64, k INT64, v STRING, lat Nullable(FLOAT64), PRIMARY KEY (id))"
	createSkT     = "CREATE TABLE sk_t (tn tk_string, id INT64, k INT64, v STRING, lat Nullable(FLOAT64), PRIMARY KEY (id)) TENANT KEY (tn)"
	insertSk      = "INSERT INTO %s (id, k, v, lat) SELECT u.id, u.k, u.v, u.lat FROM unnest($p1) AS u(id INT64, k INT64, v STRING, lat Nullable(FLOAT64))"
)

// sketchRow is a row of the tables of the sketches.
type sketchRow struct {
	id, k int64
	v     string
	lat   float64
	null  bool
}

// sketchData returns the rows of the tables of the sketches.
func sketchData() []sketchRow {
	r := rand.New(rand.NewPCG(14, 9))
	rows := make([]sketchRow, sketchRows)
	for i := range rows {
		id := int64(i + 1)
		rows[i] = sketchRow{id: id, k: id % 4, v: fmt.Sprintf("item-%d", id*7919%10000), lat: math.Exp(3 + r.NormFloat64()), null: id%11 == 0}
	}
	return rows
}

// structsOf returns the rows as the value of the parameter of insertSk.
func structsOf(rows []sketchRow) *osmiav1.Value {
	vs := make([]*osmiav1.Value, len(rows))
	for i, row := range rows {
		lat := float64Value(row.lat)
		if row.null {
			lat = nullValue()
		}
		vs[i] = structValue(int64Value(row.id), int64Value(row.k), stringValue(row.v), lat)
	}
	return arrayValue(vs...)
}

// sketchTenant returns the tenant of the row id in sk_t.
func sketchTenant(id int64) string { return fmt.Sprintf("sk-%02d", id%sketchTenants) }

// sketchTables creates the tables of the sketches with their rows.
func sketchTables(t *testing.T, cl *client) {
	t.Helper()
	cl.execDDL(t, sqlStep(createTKString), sqlStep(createSkG), sqlStep(createSkT))
	rows := sketchData()
	cl.batch(t, sqlStep(fmt.Sprintf(insertSk, "sk_g"), structsOf(rows)))
	for tn := range int64(sketchTenants) {
		var part []sketchRow
		for _, row := range rows {
			if row.id%sketchTenants == tn {
				part = append(part, row)
			}
		}
		cl.batchIn(t, sketchTenant(tn), sqlStep(fmt.Sprintf(insertSk, "sk_t"), structsOf(part)))
	}
}

// queryRows returns the rows of the Query sql with the tenant tenant, or
// with none when it is "".
func queryRows(t *testing.T, cl *client, tenant, sql string, params ...*osmiav1.Value) []*osmiav1.Row {
	t.Helper()
	req := &osmiav1.QueryRequest{Sql: sql, Params: paramsOf(params...)}
	if tenant != "" {
		req.Tenant = tenantKey(tenant)
	}
	got, res := cl.query(t, req)
	if got.code != 0 {
		t.Fatalf("Query of %s with the tenant %q = %v, want the rows", sql, tenant, got)
	}
	return res.GetRows()
}

// sameRows fails the test when the rows a and b differ: in their number, or
// in a value, also in a bit of a FLOAT64.
func sameRows(t *testing.T, what string, a, b []*osmiav1.Row) {
	t.Helper()
	if !slices.EqualFunc(a, b, func(x, y *osmiav1.Row) bool { return proto.Equal(x, y) }) {
		t.Fatalf("%s: the rows %v differ from %v", what, a, b)
	}
}

// within fails the test when got is not within 2.5% of want.
func within(t *testing.T, what string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 0.025*math.Abs(want) {
		t.Errorf("%s is %v, want %v within 2.5%%", what, got, want)
	}
}

// approx_count_distinct and approx_percentile give the same values, bit for
// bit, for the same rows in a table without a tenant column, in the table of
// the tenants read CROSS TENANT over the Data Shards, and for each tenant
// alone, through ExecuteTx and Query. The estimates of the distinct values
// of each group are within 2.5% of the exact numbers, and the quantiles of
// the log-normal latencies within 2.5% of the exact quantiles, with the exact
// minimum for the quantile 0 and the exact maximum for 1. FILTER gives the
// sketch of the rows of its condition, and a group without a value has 0 and
// NULL.
func TestAnalyticsSketchesDoNotDependOnTheShards(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			const grouped = "SELECT k, approx_count_distinct(v) AS d, approx_percentile(lat, 0.5) AS p50, approx_percentile(lat, 0.99) AS p99, " +
				"approx_percentile(lat, 0) AS p0, approx_percentile(lat, 1) AS p1 FROM %s GROUP BY k ORDER BY k"
			global := queryRows(t, cl, "", fmt.Sprintf(grouped, "sk_g"))
			sameRows(t, "ExecuteTx and Query", cl.batch(t, sqlStep(fmt.Sprintf(grouped, "sk_g")))[0].GetRows().GetRows(), global)
			sameRows(t, "CROSS TENANT and one store", queryRows(t, cl, "", "CROSS TENANT "+fmt.Sprintf(grouped, "sk_t")), global)

			rows := sketchData()
			for k := range int64(4) {
				distinct := map[string]bool{}
				var lats []float64
				for _, row := range rows {
					if row.k != k {
						continue
					}
					distinct[row.v] = true
					if !row.null {
						lats = append(lats, row.lat)
					}
				}
				slices.Sort(lats)
				got := global[k].GetValues()
				within(t, fmt.Sprintf("the estimate of the distinct values of the group %d", k), float64(got[1].GetInt64Value()), float64(len(distinct)))
				within(t, fmt.Sprintf("the quantile 0.5 of the group %d", k), got[2].GetFloat64Value(), lats[int(0.5*float64(len(lats)-1))])
				within(t, fmt.Sprintf("the quantile 0.99 of the group %d", k), got[3].GetFloat64Value(), lats[int(0.99*float64(len(lats)-1))])
				if got[4].GetFloat64Value() != lats[0] || got[5].GetFloat64Value() != lats[len(lats)-1] {
					t.Errorf("the quantiles 0 and 1 of the group %d are %v and %v, want %v and %v", k, got[4].GetFloat64Value(), got[5].GetFloat64Value(), lats[0], lats[len(lats)-1])
				}
			}

			const one = "SELECT approx_count_distinct(v) AS d, approx_percentile(lat, 0.5) AS p, approx_percentile(lat, 0.9) AS p90 FROM "
			for _, tn := range []int64{0, 3, 15} {
				sameRows(t, "the tenant "+sketchTenant(tn), queryRows(t, cl, sketchTenant(tn), one+"sk_t"),
					queryRows(t, cl, "", one+fmt.Sprintf("sk_g WHERE id %% %d = %d", sketchTenants, tn)))
			}

			const filtered = "SELECT approx_count_distinct(v) FILTER (WHERE k = 1) AS d, approx_percentile(lat, 0.5) FILTER (WHERE k = 1) AS p, " +
				"approx_count_distinct(v) FILTER (WHERE FALSE) AS none, approx_percentile(lat, 0.5) FILTER (WHERE FALSE) AS pnone FROM "
			want := []*osmiav1.Row{values(global[1].GetValues()[1], global[1].GetValues()[2], int64Value(0), nullValue())}
			sameRows(t, "FILTER", queryRows(t, cl, "", filtered+"sk_g"), want)
			sameRows(t, "FILTER CROSS TENANT", queryRows(t, cl, "", "CROSS TENANT "+filtered+"sk_t"), want)

			const empty = "SELECT approx_count_distinct(v) AS d, approx_percentile(lat, 0.5) AS p FROM %s WHERE id < 0"
			emptyCols := cols("d", "INT64", "p", "Nullable(FLOAT64)")
			cl.checkBoth(t, fmt.Sprintf(empty, "sk_g"), nil, emptyCols, []*osmiav1.Row{values(int64Value(0), nullValue())}, false)
			cl.checkQueryIn(t, "", "CROSS TENANT "+fmt.Sprintf(empty, "sk_t"), emptyCols, []*osmiav1.Row{values(int64Value(0), nullValue())}, false)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT k, approx_count_distinct(v) AS d FROM sk_t WHERE id < 0 GROUP BY k", cols("k", "INT64", "d", "INT64"), nil, false)
		},
	}, sketchTables)
}

// The estimate of 100,000 distinct values, and the quantiles of 100,000
// log-normal latencies, are within 2.5% of the exact values. The values of
// one Array give the same results in any order.
func TestAnalyticsSketchesAreAccurate(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the query reads no table"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			r := rand.New(rand.NewPCG(5, 77))
			const n = 100000
			lats := make([]float64, n)
			elems := make([]*osmiav1.Value, n)
			for i := range elems {
				lats[i] = math.Exp(4 + 1.5*r.NormFloat64())
				elems[i] = structValue(int64Value(int64(i)*2654435761), float64Value(lats[i]))
			}
			const sql = "SELECT approx_count_distinct(u.x) AS d, approx_percentile(u.l, 0.5) AS p50, approx_percentile(u.l, 0.9) AS p90, " +
				"approx_percentile(u.l, 0.999) AS p999 FROM unnest($p1) AS u(x INT64, l FLOAT64)"
			got := cl.batch(t, sqlStep(sql, arrayValue(elems...)))[0].GetRows().GetRows()
			r.Shuffle(n, func(i, j int) { elems[i], elems[j] = elems[j], elems[i] })
			sameRows(t, "the values in another order", cl.batch(t, sqlStep(sql, arrayValue(elems...)))[0].GetRows().GetRows(), got)
			slices.Sort(lats)
			vs := got[0].GetValues()
			within(t, "the estimate of 100,000 distinct values", float64(vs[0].GetInt64Value()), n)
			for i, q := range []float64{0.5, 0.9, 0.999} {
				within(t, fmt.Sprintf("the quantile %v", q), vs[1+i].GetFloat64Value(), lats[int(q*float64(n-1))])
			}
		},
	})
}

// The quantile of approx_percentile is a literal from 0 to 1: another fails
// with VALUE_OUT_OF_RANGE. A NaN or an infinity among the values fails with
// INVALID_VALUE.
func TestAnalyticsSketchesRefuseBadArguments(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			failsWithReason(t, cl, "VALUE_OUT_OF_RANGE", "SELECT approx_percentile(lat, 1.5) AS p FROM sk_g")
			failsWithReason(t, cl, "VALUE_OUT_OF_RANGE", "SELECT approx_percentile(lat, -0.1) AS p FROM sk_g")
			for _, x := range []string{"'NaN'", "'Infinity'", "'-Infinity'"} {
				failsWithReason(t, cl, "INVALID_VALUE", "SELECT approx_percentile(CAST("+x+" AS FLOAT64), 0.5) AS p FROM sk_g")
			}
		},
	}, sketchTables)
}

// GROUP BY ... FILL gives approx_count_distinct 0 and approx_percentile NULL
// in a bucket without rows, and in a bucket whose rows have no value.
func TestAnalyticsSketchesFillTheEmptyBuckets(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			i, f, null := int64Value, float64Value, nullValue()
			ts := func(s string) *osmiav1.Value { return instant(t, s) }
			cl.checkBoth(t, "SELECT date_trunc('day', at, 'UTC') AS day, approx_count_distinct(region) AS r, approx_percentile(amount, 0) AS lo, "+
				"approx_percentile(amount, 1) AS hi FROM obs WHERE at >= $p1 AND at < $p2 GROUP BY day FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 'UTC' ORDER BY day",
				[]*osmiav1.Value{ts("2026-03-01T00:00:00Z"), ts("2026-03-05T00:00:00Z")},
				cols("day", "public.obs_at", "r", "INT64", "lo", "Nullable(FLOAT64)", "hi", "Nullable(FLOAT64)"),
				[]*osmiav1.Row{
					values(ts("2026-03-01T00:00:00Z"), i(2), f(5), f(10)),
					values(ts("2026-03-02T00:00:00Z"), i(0), null, null),
					values(ts("2026-03-03T00:00:00Z"), i(1), null, null),
					values(ts("2026-03-04T00:00:00Z"), i(0), null, null),
				}, true)
		},
	}, obsTable)
}
