package exec

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// coverTable returns the table public.t with the object ID 21:
//
//	tn STRING, id INT64, s Nullable(STRING), n INT64,
//	d Nullable(DECIMAL(10, 2)), tags Array(STRING), u INT64,
//	e Nullable(STRING), k1 INT64, k2 Nullable(STRING),
//	TENANT KEY (tn), PRIMARY KEY (id), INDEX (s), INDEX (n), INDEX (d),
//	INDEX (tags), UNIQUE (e), UNIQUE (k1, k2)
func coverTable(t *testing.T) *catalog.Table {
	t.Helper()
	must := func(typ types.Type, err error) types.Type {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return typ
	}
	str := types.Of(types.String)
	nullStr := must(types.NullableOf(str))
	tbl := catalog.NewTable(21)
	for _, c := range []catalog.Column{
		{Name: "tn", Type: str},
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "s", Type: nullStr},
		{Name: "n", Type: types.Of(types.Int64)},
		{Name: "d", Type: must(types.NullableOf(must(types.DecimalOf(10, 2))))},
		{Name: "tags", Type: must(types.ArrayOf(str))},
		{Name: "u", Type: types.Of(types.Int64)},
		{Name: "e", Type: nullStr},
		{Name: "k1", Type: types.Of(types.Int64)},
		{Name: "k2", Type: nullStr},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.TenantColumn = 1
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	for _, col := range []catalog.ColumnID{3, 4, 5, 6} {
		if _, err := tbl.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tbl.AddUnique("t_e_key", []catalog.ColumnID{8}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("t_k_key", []catalog.ColumnID{9, 10}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// coverRun binds, plans, and runs statements on the table of coverTable in
// tx, in the tenant of tx.
type coverRun struct {
	t   *testing.T
	tx  *pageTestTxn
	tbl *catalog.Table
}

// plan returns the plan of sql with the kinds of the values params.
func (c coverRun) plan(sql string, params []types.Value) plan.Plan {
	c.t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		c.t.Fatalf("parse %q: %v", sql, perr)
	}
	typs := make([]types.Type, len(params))
	for i, v := range params {
		var err error
		if typs[i], err = types.TypeOf(v); err != nil {
			c.t.Fatalf("the type of the parameter %d of %q: %v", i+1, sql, err)
		}
	}
	cat := oneTable{t: c.tbl}
	s, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Params: typs, Tenant: c.tx.tenant})
	if err != nil {
		c.t.Fatalf("bind %q: %v", sql, err)
	}
	return plan.Build(s)
}

// run runs the plan p with the values params, and returns its result and the
// reads of one key that it made, by the kind of the key.
func (c coverRun) run(p plan.Plan, params []types.Value, sql string) (Result, map[keys.Kind]int) {
	c.t.Helper()
	acct := account.NewRequest(c.t.Context(), c.tx.tenant, account.User).Transaction(func() error { return nil }).Statement()
	c.tx.points = map[keys.Kind]int{}
	defer func() { c.tx.points = nil }()
	res, err := Execute(c.tx, acct, p, params, &pageTestLeader{})
	if err != nil {
		c.t.Fatalf("run %q with %v: %v", sql, params, err)
	}
	return res, c.tx.points
}

// exec runs sql in the tenant ten.
func (c coverRun) exec(ten tenant.ID, sql string) {
	c.t.Helper()
	c.tx.tenant = ten
	c.run(c.plan(sql, nil), nil, sql)
}

// newCoverRun returns the run of statements on the table of coverTable in
// the tenant x, which it fills in the tenants x and y with rows of values
// from small sets, so that the values repeat, and then changes and deletes
// some of them.
func newCoverRun(t *testing.T) (coverRun, tenant.ID) {
	t.Helper()
	x, err := tenant.Parse("x", "the tenant of the test")
	if err != nil {
		t.Fatal(err)
	}
	y, err := tenant.Parse("y", "the tenant of the test")
	if err != nil {
		t.Fatal(err)
	}
	tbl := coverTable(t)
	c := coverRun{t: t, tx: newPageTestTxn(oneTable{t: tbl}), tbl: tbl}
	rng := rand.New(rand.NewPCG(712, 1))
	strs := []string{"a", "b", "c", "d"}
	value := func(nulls int, v string) string {
		if rng.IntN(nulls) == 0 {
			return "NULL"
		}
		return v
	}
	rows := map[tenant.ID][]string{}
	for id := 1; id <= 400; id++ {
		ten, name := x, "x"
		if id%5 == 0 {
			ten, name = y, "y"
		}
		tags := make([]string, rng.IntN(3))
		for i := range tags {
			tags[i] = "'" + strs[rng.IntN(len(strs))] + "'"
		}
		rows[ten] = append(rows[ten], fmt.Sprintf("('%s', %d, %s, %d, %s, CAST(ARRAY[%s] AS Array(STRING)), %d, %s, %d, %s)",
			name, id,
			value(5, "'"+strs[rng.IntN(len(strs))]+"'"),
			rng.IntN(6),
			value(6, fmt.Sprintf("%d.%d", rng.IntN(3), 5*rng.IntN(2))),
			strings.Join(tags, ", "),
			rng.IntN(1000),
			value(4, fmt.Sprintf("'e%d'", id)),
			rng.IntN(7),
			value(3, fmt.Sprintf("'k%d'", id))))
	}
	for _, ten := range []tenant.ID{x, y} {
		vs := rows[ten]
		for len(vs) > 0 {
			n := min(len(vs), 50)
			c.exec(ten, "INSERT INTO t (tn, id, s, n, d, tags, u, e, k1, k2) VALUES "+strings.Join(vs[:n], ", "))
			vs = vs[n:]
		}
		for _, sql := range []string{
			"UPDATE t SET s = 'b', n = n + 1 WHERE id % 7 = 0",
			"UPDATE t SET d = NULL, e = NULL WHERE n = 3",
			"UPDATE t SET u = u + 1, k2 = 'z' || k2 WHERE s IS NULL",
			"DELETE FROM t WHERE id % 11 = 0",
		} {
			c.exec(ten, sql)
		}
	}
	c.tx.tenant = x
	return c, x
}

// A scan through the entries of a unique constraint, or through
// single-column bitmap indexes, that gives only the columns that the
// statement reads gives the same result as the same plan that reads whole
// rows, over rows of values that repeat and that statements changed, up to
// the order of rows with equal ORDER BY keys. A scan whose keys hold each
// column that the statement reads gets no key of a row, and gets no key of
// row_id_map unless it reads a column of the primary key.
func TestACoveringScanGivesTheResultOfAScanOfWholeRows(t *testing.T) {
	c, _ := newCoverRun(t)

	rng := rand.New(rand.NewPCG(712, 2))
	str := func() types.Value { return types.StringValue([]string{"a", "b", "c", "d", "e"}[rng.IntN(5)]) }
	num := func() types.Value { return types.Int64Value(int64(rng.IntN(7))) }
	dec := func() types.Value {
		d, err := decimal.Parse([]string{"0", "0.5", "1.5", "1.50", "2.0"}[rng.IntN(5)])
		if err != nil {
			t.Fatal(err)
		}
		return types.DecimalValue(d)
	}
	entry := func() types.Value { return types.StringValue(fmt.Sprintf("e%d", 1+rng.IntN(400))) }
	key2 := func() types.Value { return types.StringValue(fmt.Sprintf("k%d", 1+rng.IntN(400))) }
	for _, q := range []struct {
		sql    string
		params []func() types.Value
		// covers is true when the keys of each scan hold the columns that
		// the statement reads, and rowMap when the covering scan reads
		// row_id_map.
		covers, rowMap bool
		// keyed is the number of the first columns of the result that
		// ORDER BY orders by, when rows with equal values in them can come
		// in any order, and 0 when the order of the rows is fixed.
		keyed int
	}{
		{"SELECT count(*) FROM t WHERE s = ?", []func() types.Value{str}, true, false, 0},
		{"SELECT id FROM t WHERE s = ?", []func() types.Value{str}, true, true, 0},
		{"SELECT tn, s, n FROM t WHERE n IN (?, ?)", []func() types.Value{num, num}, true, false, 0},
		{"SELECT id, n, d FROM t WHERE n > ? AND s IS NULL", []func() types.Value{num}, true, true, 0},
		{"SELECT count(*), max(n) FROM t WHERE NOT (s = ?) OR n = ?", []func() types.Value{str, num}, true, false, 0},
		{"SELECT d, s FROM t WHERE d = ?", []func() types.Value{dec}, true, false, 0},
		{"SELECT id, d FROM t WHERE d >= ? AND n = ?", []func() types.Value{dec, num}, true, true, 0},
		{"SELECT id, s FROM t WHERE n = ? ORDER BY s", []func() types.Value{num}, true, true, 0},
		{"SELECT id, s, n FROM t WHERE n >= ? ORDER BY s DESC NULLS FIRST, n", []func() types.Value{num}, true, true, 0},
		{"SELECT id, s FROM t ORDER BY s", nil, true, true, 0},
		{"SELECT n, s FROM t ORDER BY n DESC", nil, true, false, 1},
		{"SELECT s FROM t ORDER BY s", nil, true, false, 1},
		{"SELECT s, count(*) FROM t WHERE n >= ? GROUP BY s ORDER BY s", []func() types.Value{num}, true, false, 0},
		{"SELECT EXISTS (SELECT 1 FROM t WHERE s = ? AND n = ?)", []func() types.Value{str, num}, true, false, 0},
		{"SELECT id FROM t WHERE n = ? AND EXISTS (SELECT 1 FROM t AS b WHERE b.s = t.s AND b.n = ?)", []func() types.Value{num, num}, true, true, 0},
		{"SELECT id FROM t WHERE e = ?", []func() types.Value{entry}, true, false, 0},
		{"SELECT k1, k2, id, tn FROM t WHERE k1 = ?", []func() types.Value{num}, true, false, 0},
		{"SELECT count(*) FROM t WHERE k1 = ? AND k2 > ?", []func() types.Value{num, key2}, true, false, 0},
		{"SELECT tn, e FROM t WHERE e IS NULL", nil, true, false, 0},
		{"SELECT e FROM t WHERE e > ? ORDER BY e", []func() types.Value{entry}, true, false, 0},
		{"SELECT id FROM t WHERE has(tags, ?)", []func() types.Value{str}, false, false, 0},
		{"SELECT e, u FROM t WHERE e = ?", []func() types.Value{entry}, false, false, 0},
		{"SELECT id, s FROM t WHERE s = ? ORDER BY id DESC", []func() types.Value{str}, false, false, 0},
	} {
		fetched := 0
		for range 8 {
			params := make([]types.Value, len(q.params))
			for i, f := range q.params {
				params[i] = f()
			}
			p := c.plan(q.sql, params)
			covers := false
			for _, s := range plan.Scans(p) {
				covers = covers || s.Columns != nil
			}
			covered, coveredReads := c.run(p, params, q.sql)
			for _, s := range plan.Scans(p) {
				s.Columns = nil
			}
			whole, wholeReads := c.run(p, params, q.sql)
			fetched += wholeReads[keys.TableRow]
			if !sameResult(covered, whole, q.keyed) {
				t.Errorf("%s with %v gives %v, and with whole rows %v", q.sql, params, covered.Rows, whole.Rows)
			}
			switch {
			case !q.covers:
				if coveredReads[keys.TableRow] != wholeReads[keys.TableRow] {
					t.Errorf("%s with %v reads %d rows, and with whole rows %d", q.sql, params, coveredReads[keys.TableRow], wholeReads[keys.TableRow])
				}
			case !covers:
				t.Errorf("%s gives whole rows", q.sql)
			case coveredReads[keys.TableRow] != 0:
				t.Errorf("%s with %v reads %d rows", q.sql, params, coveredReads[keys.TableRow])
			case !q.rowMap && coveredReads[keys.RowIdMap] != 0:
				t.Errorf("%s with %v reads %d keys of row_id_map", q.sql, params, coveredReads[keys.RowIdMap])
			}
		}
		if fetched == 0 {
			t.Errorf("%s reads no row with whole rows for 8 values of its parameters", q.sql)
		}
	}
}

// sameResult reports whether a and b have the same columns and rows, in the
// same order, or, for keyed above 0, the same rows with the same values of
// their first keyed columns in the same order: the order of rows with equal
// values in those columns is not fixed.
func sameResult(a, b Result, keyed int) bool {
	if keyed == 0 || len(a.Rows) != len(b.Rows) {
		return reflect.DeepEqual(a, b)
	}
	sorted := func(r Result) []string {
		out := make([]string, len(r.Rows))
		for i, row := range r.Rows {
			out[i] = fmt.Sprint(row)
		}
		slices.Sort(out)
		return out
	}
	for i := range a.Rows {
		if !reflect.DeepEqual(a.Rows[i][:keyed], b.Rows[i][:keyed]) {
			return false
		}
	}
	return a.Count == b.Count && reflect.DeepEqual(a.Columns, b.Columns) && slices.Equal(sorted(a), sorted(b))
}

// A Sort over a scan through the entries of a unique constraint holds each
// row by its size as the table stores it, and so does a statement for the row
// of a value that it keeps of a fixed subquery, also when the statement reads
// only columns that the entries hold: the statement fills its working memory
// with those rows and the rows of its result, and one more byte fails with
// SIZE_LIMIT_EXCEEDED.
func TestARowThatAStatementHoldsCountsItsSizeAsTheTableStoresIt(t *testing.T) {
	c, x := newCoverRun(t)
	// stored returns the working-memory body size of the row with the primary
	// key id.
	stored := func(id types.Value) int {
		tbl := access.Table{Def: c.tbl, Tenant: x}
		key, err := tbl.RowKey([]types.Value{id})
		if err != nil {
			t.Fatal(err)
		}
		v, ok := c.tx.keys[string(key)]
		if !ok {
			t.Fatalf("no row has the key %v", id)
		}
		row, err := tbl.DecodeRow(key, v)
		if err != nil {
			t.Fatal(err)
		}
		return access.RowMemorySize(len(key)+len(v), row)
	}
	const first = "SELECT id, e FROM t WHERE e > 'e' ORDER BY e LIMIT 1"
	one, _ := c.run(c.plan(first, nil), nil, first)
	if len(one.Rows) != 1 {
		t.Fatalf("%s gives %v, want a row", first, one.Rows)
	}
	id, e := one.Rows[0][0], one.Rows[0][1]
	for _, q := range []struct {
		sql    string
		params []types.Value
		// rows returns the bytes of the rows that the statement holds, by
		// its result.
		rows func(res Result) int
	}{
		{"SELECT id, k1 FROM t WHERE k1 = 3 ORDER BY id DESC", nil, func(res Result) int {
			n := 0
			for _, r := range res.Rows {
				n += access.SortRowOverhead + stored(r[0]) + access.ValueSlotBytes
			}
			return n
		}},
		{"SELECT (SELECT id FROM t WHERE e = ?)", []types.Value{e}, func(Result) int { return access.ValueMemorySize(id) }},
		{"SELECT ? IN (SELECT id FROM t WHERE e = ?)", []types.Value{types.Int64Value(0), e}, func(Result) int { return access.HashEntryOverhead + access.ValueMemorySize(id) }},
	} {
		p := c.plan(q.sql, q.params)
		res, _ := c.run(p, q.params, q.sql)
		total := q.rows(res)
		for _, r := range res.Rows {
			total += access.CollectedRowSize(r)
		}
		for _, held := range []int{account.MemoryMax - total, account.MemoryMax - total + 1} {
			acct := account.NewRequest(t.Context(), x, account.User).Transaction(func() error { return nil }).Statement()
			if err := acct.Hold(held); err != nil {
				t.Fatal(err)
			}
			_, err := Execute(c.tx, acct, p, q.params, &pageTestLeader{})
			var e *dberr.Error
			switch fits := held+total <= account.MemoryMax; {
			case fits && err != nil:
				t.Errorf("%s with %d bytes held = %v, want its rows", q.sql, held, err)
			case !fits && (!errors.As(err, &e) || e.Reason() != reasons.SizeLimitExceeded):
				t.Errorf("%s with %d bytes held = %v, want SIZE_LIMIT_EXCEEDED", q.sql, held, err)
			}
		}
	}
}
