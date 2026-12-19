package queryprocessor

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/querygen"
)

// keysScanned returns the keys that the scans of the Data Shards of e read
// since the last resetCounters, and the number of the Data Shards that a
// scan read.
func (e *multiEnv) keysScanned() (keys int64, shards int) {
	for _, sh := range e.router.dataShards {
		keys += sh.keysScanned.Load()
		if sh.scansCalled.Load() > 0 {
			shards++
		}
	}
	return keys, shards
}

// A CROSS TENANT query whose WHERE has equality on the TENANT KEY column
// reads the rows of that tenant alone, on its Data Shard: a top-level
// condition, and the condition of a correlated subquery on the tenant of the
// row of the outer query. The rows are those of a read of every tenant.
func TestACrossTenantEqualityOnTheTenantKeyReadsOnlyThatTenant(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE ta (tn tk_string, k INT64, v INT64, PRIMARY KEY (k)) TENANT KEY (tn)"),
	)
	e.execTenant("x", step("INSERT INTO ta (k, v) VALUES (1, 1), (2, 1)"))
	e.execTenant("y", step("INSERT INTO ta (k, v) VALUES (3, 99)"))
	for _, c := range []struct {
		sql    string
		keys   int64
		shards int
	}{
		// The rows of x.
		{"CROSS TENANT SELECT k, v FROM ta WHERE tn = 'x' ORDER BY k", 2, 1},
		{"CROSS TENANT SELECT k, v FROM ta WHERE tn IN ('x', NULL) ORDER BY k", 2, 1},
		{"CROSS TENANT SELECT k, v FROM ta WHERE tn = 'z' ORDER BY k", 0, 1},
		// The 3 rows of the outer query, then for each the rows of its
		// tenant: 2 for each row of x, and 1 for the row of y.
		{"CROSS TENANT SELECT o.k, (SELECT max(i.v) FROM ta AS i WHERE i.tn = o.tn AND i.k > o.k) FROM ta AS o ORDER BY o.k", 3 + 2 + 2 + 1, -1},
	} {
		e.resetCounters()
		assertSameQuery(t, e, c.sql)
		keys, shards := e.keysScanned()
		if keys != c.keys || c.shards >= 0 && shards != c.shards {
			t.Errorf("%s read %d keys on %d Data Shards, want %d keys on %d", c.sql, keys, shards, c.keys, c.shards)
		}
	}
}

// A CROSS TENANT query whose WHERE has a range on the TENANT KEY column
// reads the first key of each tenant out of the range, and no other row of
// it, for each base type of a tenant type in the order of the type: INT64
// with negative numbers, UINT64 with numbers of more digits, UUID, and
// STRING.
func TestACrossTenantRangeOnTheTenantKeySkipsTheTenantsOutOfIt(t *testing.T) {
	for _, c := range []struct {
		base    string
		tenants []string
		where   string
		in      int
	}{
		{"INT64", []string{"-10", "-2", "3", "10"}, "tn > -3", 3},
		{"INT64", []string{"-10", "-2", "3", "10"}, "tn BETWEEN -10 AND -2", 2},
		{"UINT64", []string{"2", "9", "10", "100"}, "tn >= 9 AND tn < 100", 2},
		{"UUID", []string{"00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002", "f0000000-0000-4000-8000-000000000003"}, "tn > '00000000-0000-4000-8000-000000000001'", 2},
		{"STRING", []string{"a", "b", "c", "d"}, "tn <= 'b'", 2},
	} {
		t.Run(c.base+"/"+c.where, func(t *testing.T) {
			e := newMultiEnv(t)
			e.tenantType = "tk_case"
			e.ddl(
				step("CREATE TENANT TYPE tk_case AS "+c.base),
				step("CREATE TABLE ta (tn tk_case, k INT64, PRIMARY KEY (k)) TENANT KEY (tn)"),
			)
			// Each tenant has 5 rows, but for the size of its tenant ID. A
			// tenant out of the range costs no more for its rows.
			rows := 0
			for i, tn := range c.tenants {
				var values []string
				for j := range 5 + 20*i {
					values = append(values, fmt.Sprintf("(%d)", 1000*i+j))
				}
				rows += len(values)
				e.execTenant(tn, step("INSERT INTO ta (k) VALUES "+strings.Join(values, ", ")))
			}
			sql := "CROSS TENANT SELECT tn, k FROM ta WHERE " + c.where + " ORDER BY k"
			e.resetCounters()
			got := assertSameQuery(t, e, sql)
			if len(got.Rows) == 0 {
				t.Fatalf("%s gave no row", sql)
			}
			// The scan reads the first key of a tenant out of the range, and
			// starts its read again after the tenant: the read of the rows of
			// every Data Shard in the order of their keys reads at most one
			// key of each Data Shard again.
			skipped := len(c.tenants) - c.in
			keys, _ := e.keysScanned()
			if limit := int64(len(got.Rows) + skipped*(shardmap.DefaultDataShards+1)); keys > limit {
				t.Errorf("%s read %d keys of %d rows, want at most %d: the rows of the tenants in the range, and a few keys for each of the %d other tenants", sql, keys, rows, limit, skipped)
			}
		})
	}
}

// foldDDL is a chain of links whose first link has the tenant column as its
// only column: events -> tenants -> plans, a SHARED table, with the tenant
// type tk_string.
var foldDDL = foldDDLOf("tk_string")

// foldDDLOf is foldDDL with the tenant type tk.
func foldDDLOf(tk string) []Step {
	return []Step{
		step("CREATE TENANT TYPE IF NOT EXISTS " + tk + " AS STRING"),
		step("CREATE TABLE plans (id INT64, active BOOL, keep INTERVAL, PRIMARY KEY (id)) SHARED"),
		step("CREATE TABLE tenants (tn " + tk + ", plan_id INT64, PRIMARY KEY (tn), LINK plan (plan_id) TO plans) TENANT KEY (tn)"),
		step("CREATE TABLE events (tn " + tk + ", id INT64, at TIMESTAMP, PRIMARY KEY (id), INDEX (at), LINK tenant (tn) TO tenants) TENANT KEY (tn)"),
		step("CREATE TABLE events_pk (tn " + tk + ", id INT64, at TIMESTAMP, PRIMARY KEY (at, id), LINK tenant (tn) TO tenants) TENANT KEY (tn)"),
		step("CREATE TABLE events_uq (tn " + tk + ", id INT64, at TIMESTAMP, PRIMARY KEY (id), UNIQUE (at), LINK tenant (tn) TO tenants) TENANT KEY (tn)"),
	}
}

// insertEvents inserts n events into the tenant tn of e, from the ID first
// on, one second apart from 2026-01-01.
func insertEvents(e *multiEnv, tn string, first, n int) {
	for start := 0; start < n; start += 1000 {
		var rows []string
		for i := start; i < min(n, start+1000); i++ {
			rows = append(rows, fmt.Sprintf("(%d, TIMESTAMP '2026-01-01T00:00:00Z' + INTERVAL '%d seconds')", first+i, i))
		}
		e.execTenant(tn, step("INSERT INTO events (id, at) VALUES "+strings.Join(rows, ", ")))
	}
}

// A tenant whose plan makes the condition of WHERE FALSE costs the same
// reads whether it holds 10 events or 20,000: the scan reads its tenant row
// and its plan once, and no event. In a statement that names the tenant, it
// reads no event at all, and in a CROSS TENANT query it reads the first key
// of the events of the tenant.
func TestAConstantFalseTenantReadsNoRowsWhateverItsSize(t *testing.T) {
	cost := map[int][2]int64{}
	for _, n := range []int{10, 20_000} {
		e := newMultiEnv(t)
		e.ddl(foldDDL...)
		e.execShared(step("INSERT INTO plans (id, active, keep) VALUES (1, FALSE, INTERVAL '1 day'), (2, TRUE, INTERVAL '1 day')"))
		e.execTenant("off", step("INSERT INTO tenants (tn, plan_id) VALUES ('off', 1)"))
		e.execTenant("on", step("INSERT INTO tenants (tn, plan_id) VALUES ('on', 2)"))
		insertEvents(e, "off", 0, n)
		insertEvents(e, "on", 100_000, 3)
		off, err := e.query.ResolveTenant(t.Context(), "tk_string", "off", dberr.Sprintf("the tenant of the test"))
		if err != nil {
			t.Fatal(err)
		}

		e.resetCounters()
		got, err := runQueryResult(t.Context(), e.query, off, "SELECT e.id FROM events AS e WHERE e.tenant.plan.active")
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Rows) != 0 {
			t.Fatalf("the events of an inactive plan are %v, want none", got.Rows)
		}
		single, _ := e.keysScanned()

		e.resetCounters()
		res := assertSameQuery(t, e, "CROSS TENANT SELECT e.id FROM events AS e WHERE e.tenant.plan.active ORDER BY e.id")
		if len(res.Rows) != 3 {
			t.Fatalf("the events of active plans are %v, want the 3 events of the tenant on", res.Rows)
		}
		cross, _ := e.keysScanned()
		cost[n] = [2]int64{single, cross}
	}
	if cost[10] != cost[20_000] {
		t.Errorf("the reads of the scans (one tenant, CROSS TENANT) are %v for 10 events and %v for 20,000, want the same", cost[10], cost[20_000])
	}
	// The tenant row, and no event. The plan is a row of a SHARED table,
	// which no Data Shard reads.
	if cost[10][0] != 1 {
		t.Errorf("the scan of a tenant whose plan is inactive read %d keys of its Data Shard, want 1: its tenant row", cost[10][0])
	}
}

// The condition at + e.tenant.plan.keep < $now reads the range of the
// events older than the time that the plan keeps them, by an INDEX (at), a
// PRIMARY KEY (at, id), or a UNIQUE (at), and reads no other event, with the
// same rows as the evaluation on each row.
func TestAFoldedArithmeticConditionReadsTheRangeOfTheKey(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(foldDDL...)
	e.execShared(step("INSERT INTO plans (id, active, keep) VALUES (1, TRUE, INTERVAL '100 seconds')"))
	e.execTenant("x", step("INSERT INTO tenants (tn, plan_id) VALUES ('x', 1)"))
	insertEvents(e, "x", 0, 1000)
	e.execTenant("x", step("INSERT INTO events_pk (id, at) SELECT id, at FROM events"), step("INSERT INTO events_uq (id, at) SELECT id, at FROM events"))
	x, err := e.query.ResolveTenant(t.Context(), "tk_string", "x", dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatal(err)
	}
	at, err := timeval.ParseTimestamp("2026-01-01T00:02:00Z")
	if err != nil {
		t.Fatal(err)
	}
	now := types.TimestampValue(at)
	for _, sql := range []string{
		"SELECT e.id FROM events AS e WHERE e.at + e.tenant.plan.keep < $p1",
		"SELECT e.id FROM events AS e WHERE $p1 > e.at + e.tenant.plan.keep",
		"SELECT e.id FROM events_pk AS e WHERE e.at + e.tenant.plan.keep < $p1",
		"SELECT e.id FROM events_uq AS e WHERE e.at + e.tenant.plan.keep < $p1",
	} {
		e.resetCounters()
		got, err := runQueryResult(t.Context(), e.query, x, sql, now)
		if err != nil {
			t.Fatal(err)
		}
		want, err := runQueryResult(t.Context(), e.ref, x, sql, now)
		if err != nil {
			t.Fatal(err)
		}
		// The events of the first 20 seconds: at + 100 s < 00:02:00.
		sortRows(got.Rows)
		sortRows(want.Rows)
		if len(got.Rows) != 20 || fmt.Sprint(got.Rows) != fmt.Sprint(want.Rows) {
			t.Fatalf("%s gave %d rows %v, want the 20 rows %v", sql, len(got.Rows), got.Rows, want.Rows)
		}
		if keys, _ := e.keysScanned(); keys > 50 {
			t.Errorf("%s read %d keys, want the range of the 20 events and its entries, far fewer than the 1000 events", sql, keys)
		}
	}
}

// sortRows sorts rows of one INT64 by its value.
func sortRows(rows [][]types.Value) {
	slices.SortFunc(rows, func(a, b []types.Value) int { return cmp.Compare(a[0].AsInt64(), b[0].AsInt64()) })
}

// A paginated read settles the terms of its tenant and the range of its
// key as a read of one page does: the pages of a tenant whose plan makes
// the condition FALSE read no event, and the pages of a condition of
// arithmetic read the range of the PRIMARY KEY (at, id).
func TestAPaginatedReadSettlesItsTenantAndTheRangeOfItsKey(t *testing.T) {
	e := newMultiEnv(t)
	e.tenantType = querygen.TenantType
	e.ddl(foldDDLOf(querygen.TenantType)...)
	e.execShared(step("INSERT INTO plans (id, active, keep) VALUES (1, TRUE, INTERVAL '100 seconds'), (2, FALSE, INTERVAL '100 seconds')"))
	e.execTenant("x", step("INSERT INTO tenants (tn, plan_id) VALUES ('x', 1)"))
	e.execTenant("off", step("INSERT INTO tenants (tn, plan_id) VALUES ('off', 2)"))
	insertEvents(e, "x", 0, 1000)
	insertEvents(e, "off", 10_000, 1000)
	e.execTenant("x", step("INSERT INTO events_pk (id, at) SELECT id, at FROM events"))

	e.resetCounters()
	if rows := walkMultiAndRefPages(t, e, "off", "SELECT e.id FROM events AS e WHERE e.tenant.plan.active ORDER BY e.id", 7); len(rows) != 0 {
		t.Fatalf("the pages of an inactive plan hold %v, want no row", rows)
	}
	if keys, _ := e.keysScanned(); keys > 4 {
		t.Errorf("the pages of an inactive plan read %d keys, want the tenant row of each page alone", keys)
	}
	// at + 100 s < 00:02:00 holds for the 20 events before 00:00:20.
	const old = " AS e WHERE e.at + e.tenant.plan.keep < TIMESTAMP '2026-01-01T00:02:00Z' ORDER BY "
	for _, c := range []struct {
		sql    string
		narrow bool
	}{
		// A page in the order of the primary key of a table with an
		// index reads the primary key in its order, and a page in the
		// order of an index reads one range of it, so the two intervals
		// of at + keep < $now do not narrow it: the rows of these pages
		// are the rows of the evaluation on each row.
		{sql: "SELECT e.id FROM events" + old + "e.id"},
		{sql: "SELECT e.id FROM events" + old + "e.at"},
		// at + keep > $now is one interval, up to the end of TIMESTAMP:
		// at + 100 s > 00:17:59 holds for the 20 events after 00:16:19.
		{sql: "SELECT e.id FROM events AS e WHERE e.at + e.tenant.plan.keep > TIMESTAMP '2026-01-01T00:17:59Z' ORDER BY e.at", narrow: true},
		{sql: "SELECT e.id FROM events_pk" + old + "e.at, e.id", narrow: true},
	} {
		e.resetCounters()
		if rows := walkMultiAndRefPages(t, e, "x", c.sql, 7); len(rows) != 20 {
			t.Fatalf("the pages of %s hold %d rows, want 20", c.sql, len(rows))
		}
		if keys, _ := e.keysScanned(); c.narrow && keys > 200 {
			t.Errorf("the pages of %s read %d keys, want the range of the 20 events, far fewer than the 1000 events", c.sql, keys)
		}
	}
}

// kidsEnv returns a multiEnv with a table kids whose link parent has the
// tenant column as its only column, to the table cfg with an INDEX (val),
// and kids has an INDEX (v). The tenant x has the kids 0 up to 999 with
// v = c, the tenant o the kid 9223372036854775807, and the tenant n one kid
// with a NULL v. val is 1 in each tenant.
func kidsEnv(t *testing.T) *multiEnv {
	t.Helper()
	e := newMultiEnv(t)
	e.tenantType = querygen.TenantType
	e.ddl(
		step("CREATE TENANT TYPE IF NOT EXISTS "+querygen.TenantType+" AS STRING"),
		step("CREATE TABLE cfg (tn "+querygen.TenantType+", val INT64, PRIMARY KEY (tn), INDEX (val)) TENANT KEY (tn)"),
		step("CREATE TABLE kids (tn "+querygen.TenantType+", c INT64, v Nullable(INT64), PRIMARY KEY (c), INDEX (v), LINK parent (tn) TO cfg) TENANT KEY (tn)"),
	)
	for _, tn := range []string{"x", "o", "n"} {
		e.execTenant(tn, step("INSERT INTO cfg (tn, val) VALUES ('"+tn+"', 1)"))
	}
	var rows []string
	for c := range 1000 {
		rows = append(rows, fmt.Sprintf("(%d, %d)", c, c))
	}
	e.execTenant("x", step("INSERT INTO kids (c, v) VALUES "+strings.Join(rows, ", ")))
	e.execTenant("o", step("INSERT INTO kids (c, v) VALUES (9223372036854775807, 0)"))
	e.execTenant("n", step("INSERT INTO kids (c, v) VALUES (1, NULL)"))
	return e
}

// failsWith checks that sql fails with the reason want in the tenant tn of
// e, on a read of one page of size pageSize, or of the whole result when
// pageSize is 0, and on the reference processor.
func failsWith(t *testing.T, e *multiEnv, tn, sql string, pageSize uint32, want reasons.Error) {
	t.Helper()
	key := mustParseTenant(t, e.query, tn)
	for _, p := range []*Processor{e.query, e.ref} {
		_, err := p.QueryPage(t.Context(), key, sql, nil, pageSize, "", &queryRows{Result: exec.Result{Rows: [][]types.Value{}}})
		var dbe *dberr.Error
		if !errors.As(err, &dbe) || dbe.Reason() != want {
			t.Errorf("%s in the tenant %s (page size %d) = %v, want %v", sql, tn, pageSize, err, want)
		}
	}
}

// A comparison of arithmetic that keeps no row, because it compares with
// NULL or its constant is NULL, still fails the statement on a row where
// its evaluation fails: the scan reads the values of the column where it
// fails, as the evaluation of WHERE on each row does.
func TestAComparisonOfArithmeticWithNullStillFailsWhereItOverflows(t *testing.T) {
	e := kidsEnv(t)
	for _, sql := range []string{
		"SELECT k.c FROM kids AS k WHERE k.c + k.parent.val < CAST(NULL AS INT64)",
		"SELECT k.c FROM kids AS k WHERE k.c + k.parent.val = NULLIF(k.parent.val, 1)",
	} {
		failsWith(t, e, "o", sql, 0, reasons.ValueOutOfRange)
	}
}

// A comparison of arithmetic whose constant fails for every value of the
// column narrows nothing, and the scan of its index reads the rows with a
// NULL in the column too: the evaluation of WHERE on such a row fails, in a
// read of the whole result and of a page in the order of the column or of
// the primary key.
func TestAComparisonOfArithmeticThatNarrowsNothingReadsTheNullRows(t *testing.T) {
	e := kidsEnv(t)
	const where = "SELECT k.c FROM kids AS k WHERE k.v + 1 / (k.parent.val - 1) < 2"
	failsWith(t, e, "n", where, 0, reasons.DivisionByZero)
	failsWith(t, e, "n", where+" ORDER BY k.v", 7, reasons.DivisionByZero)
	failsWith(t, e, "n", where+" ORDER BY k.c", 7, reasons.DivisionByZero)
}

// A term that is constant within the tenant, which the scan settles once
// for the tenant, chooses no index: the scan reads the range of the
// primary key that the other terms give, or an index that they name.
func TestATermSettledForTheTenantDoesNotChooseTheScan(t *testing.T) {
	e := kidsEnv(t)
	x := mustParseTenant(t, e.query, "x")
	for _, c := range []struct {
		sql  string
		want int
	}{
		// c + 1 < 2 holds for the kid 0.
		{"SELECT k.c FROM kids AS k WHERE k.parent.val > 0 AND k.c + k.parent.val < 2", 1},
		// v = 1 holds for the kid 1.
		{"SELECT k.c FROM kids AS k WHERE k.v IS NOT DISTINCT FROM k.parent.val", 1},
		{"SELECT k.c FROM kids AS k WHERE k.parent.val > 0 AND k.v IS NOT DISTINCT FROM k.parent.val", 1},
	} {
		e.resetCounters()
		got, err := runQueryResult(t.Context(), e.query, x, c.sql)
		if err != nil {
			t.Fatal(err)
		}
		want, err := runQueryResult(t.Context(), e.ref, x, c.sql)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Rows) != c.want || fmt.Sprint(got.Rows) != fmt.Sprint(want.Rows) {
			t.Fatalf("%s gave %v, want the %d rows %v", c.sql, got.Rows, c.want, want.Rows)
		}
		// The tenant row, and the key and the row of the kid.
		if keys, _ := e.keysScanned(); keys > 5 {
			t.Errorf("%s read %d keys, want the few keys of its tenant row and its kid, far fewer than the 1000 kids", c.sql, keys)
		}
	}
}

// c + 0.1 = 1.1 on a DECIMAL(38, 0) overflows at both ends of the type,
// and the scan reads the values where it overflows and the value 1 alone.
func TestADecimalSumThatOverflowsAtBothEndsNarrowsTheKey(t *testing.T) {
	e := newMultiEnv(t)
	e.tenantType = querygen.TenantType
	e.ddl(
		step("CREATE TENANT TYPE IF NOT EXISTS "+querygen.TenantType+" AS STRING"),
		step("CREATE TABLE dec (tn "+querygen.TenantType+", c DECIMAL(38, 0), PRIMARY KEY (c)) TENANT KEY (tn)"),
	)
	var rows []string
	for c := range 1000 {
		rows = append(rows, fmt.Sprintf("(%d)", c))
	}
	e.execTenant("x", step("INSERT INTO dec (c) VALUES "+strings.Join(rows, ", ")))
	x := mustParseTenant(t, e.query, "x")
	const sql = "SELECT c FROM dec WHERE c + CAST(0.1 AS DECIMAL(2, 1)) = CAST(1.1 AS DECIMAL(2, 1))"
	e.resetCounters()
	got, err := runQueryResult(t.Context(), e.query, x, sql)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Rows) != 1 {
		t.Fatalf("%s gave %v, want the row 1", sql, got.Rows)
	}
	if keys, _ := e.keysScanned(); keys > 3 {
		t.Errorf("%s read %d keys, want the key of the row 1, far fewer than the 1000 rows", sql, keys)
	}
}
