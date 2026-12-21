package queryprocessor

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/sketch"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// obsValue returns the values of v and x of the row id of the table obs of
// populateObs: 3,000 distinct values of v, and x NULL for one row of seven.
func obsValue(id int) (string, string) {
	if id%7 == 0 {
		return fmt.Sprintf("v%d", id%3000), "NULL"
	}
	return fmt.Sprintf("v%d", id%3000), fmt.Sprintf("%g", math.Exp(float64(id%101)/17)*float64(1-2*(id%3%2)))
}

// populateObs creates the table obs (tn, id, k, v, x) TENANT KEY (tn) with
// rows rows for each of three tenants on each Data Shard, and returns the
// tenants by their shard and the number of the rows. The rows of each shard
// hit fewer than 2,048 registers of approx_count_distinct(v), and the rows
// of all the shards more.
func populateObs(e *multiEnv, rows int) (map[ids.ShardID][]string, int) {
	e.t.Helper()
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE obs (tn tk_string, id INT64, k INT64, v STRING, x Nullable(FLOAT64), PRIMARY KEY (id)) TENANT KEY (tn)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(e.t, e.query), 3)
	id := 0
	for _, sid := range shardmap.DefaultDataShardIDs() {
		for _, tn := range byShard[sid] {
			var b strings.Builder
			b.WriteString("INSERT INTO obs (id, k, v, x) VALUES ")
			for i := range rows {
				id++
				if i > 0 {
					b.WriteByte(',')
				}
				v, x := obsValue(id)
				fmt.Fprintf(&b, "(%d, %d, '%s', %s)", id, id%3, v, x)
			}
			e.execTenant(tn, step(b.String()))
		}
	}
	return byShard, id
}

// A CROSS TENANT query whose Group runs on each Data Shard apart gives the
// rows, bit for bit, that the same query gives on one store of all the
// rows: the sketches of approx_count_distinct, sparse on each shard and
// dense together, approx_percentile, and the other aggregates that merge,
// with GROUP BY, WHERE, and FILTER. A query of one tenant, or of one row,
// reads it once, from the view of its shard alone.
func TestCrossTenantSketchesGiveTheResultOfOneStore(t *testing.T) {
	e := newMultiEnv(t)
	byShard, _ := populateObs(e, 150)
	one := byShard[shardmap.DefaultDataShardIDs()[3]][1]
	for _, sql := range []string{
		"CROSS TENANT SELECT k, approx_count_distinct(v) AS d, approx_percentile(x, 0.5) AS p, approx_percentile(x, 0) AS p0, approx_percentile(x, 1) AS p1, " +
			"count(*) AS c, count(x) AS cx, sum(id) AS s, avg(id) AS a, min(v) AS mn, max(x) AS mx, percentile(x, 0.9) AS pe FROM obs GROUP BY k ORDER BY k",
		"CROSS TENANT SELECT approx_count_distinct(v) AS d, approx_count_distinct(tn) AS t, approx_percentile(id, 0.25) AS p FROM obs",
		"CROSS TENANT SELECT k, approx_count_distinct(v) FILTER (WHERE x > 1) AS d, approx_percentile(x, 0.75) FILTER (WHERE k = 1) AS p FROM obs WHERE id > 100 GROUP BY k ORDER BY k",
		"CROSS TENANT SELECT approx_count_distinct(v) AS d, approx_percentile(x, 0.5) AS p FROM obs WHERE x > 1000000",
		"CROSS TENANT SELECT count(*) AS c, approx_count_distinct(v) AS d, sum(id) AS s FROM obs WHERE tn = '" + one + "'",
		"CROSS TENANT SELECT count(*) AS c, max(v) AS m FROM obs WHERE tn = '" + one + "' AND id = 1651",
	} {
		assertSameQuery(t, e, sql)
	}
	res := assertSameQuery(t, e, "CROSS TENANT SELECT count(*) AS c FROM obs WHERE tn = '"+one+"'")
	if got := res.Rows[0][0].AsInt64(); got != 150 {
		t.Fatalf("the tenant %s has %d rows, want 150", one, got)
	}
}

// The statement memory of a Group that runs on each Data Shard apart counts
// the groups and the sketches after the merge: a CROSS TENANT query that
// holds exactly the limit runs on the Data Shards and on one store, and with
// one byte more fails on both with SIZE_LIMIT_EXCEEDED and the limit
// statement_memory.
func TestCrossTenantSketchesCountTheMergedSketches(t *testing.T) {
	e := newMultiEnv(t)
	_, n := populateObs(e, 150)
	var h sketch.HLL
	var p sketch.Percentile
	for id := 1; id <= n; id++ {
		v, x := obsValue(id)
		h.Add(types.StringValue(v))
		if x != "NULL" {
			var f float64
			if _, err := fmt.Sscan(x, &f); err != nil {
				t.Fatal(err)
			}
			p.Add(f)
		}
	}
	if h.Sparse() {
		t.Fatal("the sketch of all the rows is sparse")
	}
	need := account.GroupMemorySize(nil, 2, 0) + h.KeptBytes() + p.KeptBytes()
	const sql = "CROSS TENANT SELECT approx_count_distinct(v) AS d, approx_percentile(x, 0.5) AS p FROM obs"
	e.query.held, e.ref.held = account.MemoryMax-need, account.MemoryMax-need
	assertSameQuery(t, e, sql)
	e.query.held, e.ref.held = account.MemoryMax-need+1, account.MemoryMax-need+1
	for _, pair := range []struct {
		name string
		p    *Processor
	}{{"multi", e.query}, {"ref", e.ref}} {
		_, err := runQueryResult(t.Context(), pair.p, tenant.Key{}, sql)
		wantLimit(t, pair.name+" at the limit and 1 byte", err, reasons.SizeLimitExceeded, "statement_memory")
	}
}
