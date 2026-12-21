package bind

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// keeper runs each subquery as oneScan does, and keeps the results of its
// fixed subqueries for the statement, as the executor does.
type keeper struct {
	*oneScan
	cache *SubqueryCache
}

func newKeeper(rows [][]types.Value, subqueries []*BoundSubquery) *keeper {
	return &keeper{oneScan: &oneScan{rows: rows, subqueries: subqueries, runs: map[int]int{}}, cache: NewSubqueryCache(testStatement())}
}

func (r *keeper) SubqueryCache() *SubqueryCache { return r.cache }

// testStatement returns the account of a statement with no limit of time.
func testStatement() *account.Statement {
	return account.NewRequest(context.Background(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
}

// A subquery that reads no row outside itself, and is not Volatile, runs
// once in a run of the statement, also inside a subquery that runs for
// each row. A subquery that reads the row of the query around it, or is
// Volatile, runs again at each evaluation of its expression.
func TestAFixedSubqueryRunsOnceInARunOfItsStatement(t *testing.T) {
	registerForTest(t, function{name: "test_volatile", volatile: true, compile: func(exprBinder, *syntax.Call, *scope) (*Expr, error) {
		return constantOf(types.Int64Value(10), types.Of(types.Int64)), nil
	}})
	c := twoTables(t)
	i := types.Int64Value
	u := [][]types.Value{{i(1), i(10), types.ArrayValue(nil)}, {i(2), i(20), types.ArrayValue(nil)}}
	for _, q := range []struct {
		sql  string
		want []bool
		runs map[int]int
	}{
		{"SELECT id FROM t WHERE EXISTS (SELECT id FROM u WHERE ref = 10)", []bool{true, true, true}, map[int]int{0: 1}},
		{"SELECT id FROM t WHERE (SELECT id FROM u WHERE ref = 20) = 2", []bool{true, true, true}, map[int]int{0: 1}},
		{"SELECT id FROM t WHERE id - 9 IN (SELECT id FROM u)", []bool{true, false, false}, map[int]int{0: 1}},
		{"SELECT id FROM t WHERE EXISTS (SELECT id FROM u WHERE ref = t.id)", []bool{true, false, true}, map[int]int{0: 3}},
		{"SELECT id FROM t WHERE (SELECT id FROM u WHERE ref = t.id) = 2", []bool{false, false, true}, map[int]int{0: 3}},
		{"SELECT id FROM t WHERE 1 IN (SELECT id FROM u WHERE ref = t.id)", []bool{true, false, false}, map[int]int{0: 3}},
		{"SELECT id FROM t WHERE EXISTS (SELECT id FROM u WHERE ref = test_volatile())", []bool{true, true, true}, map[int]int{0: 3}},
		{"SELECT id FROM t WHERE EXISTS (SELECT id FROM u WHERE ref = t.id AND id IN (SELECT id FROM u AS w WHERE w.ref = 10))", []bool{true, false, false}, map[int]int{0: 3, 1: 1}},
	} {
		sel := selectIn(t, q.sql, c)
		runner := newKeeper(u, sel.Subqueries)
		env := &Env{Work: unlimited{}, Queries: runner}
		var got []bool
		for _, id := range []int64{10, 15, 20} {
			v, err := sel.Where.Eval([]types.Value{i(id), types.StringValue("a")}, env)
			if err != nil {
				t.Fatalf("%s for the id %d: %v", q.sql, id, err)
			}
			got = append(got, !v.IsNull() && v.AsBool())
		}
		if !slices.Equal(got, q.want) || !maps.Equal(runner.runs, q.runs) {
			t.Errorf("%s = %v for the rows of t, and runs the subqueries %v times; want %v, and %v", q.sql, got, runner.runs, q.want, q.runs)
		}
	}
}

// listed runs each subquery as the rows rows, whatever its query, each with
// the size 10, and keeps the results of its fixed subqueries, as keeper
// does, in cache, whose rows count in acct.
type listed struct {
	rows  [][]types.Value
	acct  *account.Statement
	cache *SubqueryCache
}

func (r *listed) Run(_ SubqueryRef, _ []types.Value, _ *Env, fn func(row []types.Value, size int) (bool, error)) error {
	for _, row := range r.rows {
		if more, err := fn(row, 10); err != nil || !more {
			return err
		}
	}
	return nil
}

// Follow finds no row: the tests of listed follow no path.
func (*listed) SemiMode(SemiJoinID, *Env) (SemiMode, error) { return SemiUnchosen, nil }

func (*listed) ProbeSemi(SemiJoinRef, []types.Value, []types.Value, *Env) (bool, error) {
	return false, errors.New("listed runs no semi-join")
}

func (r *listed) Follow(PathRef, []types.Value, string) ([]types.Value, bool, error) {
	return nil, false, nil
}

func (r *listed) SubqueryCache() *SubqueryCache { return r.cache }

// inWith evaluates the item of the SELECT sql, which has one parameter
// with the value x, and with the rows rows for each subquery, in an Env
// whose account is w. It returns the value, and the runner.
func inWith(t *testing.T, sql string, x types.Value, rows [][]types.Value, w Work) (types.Value, *listed, error) {
	t.Helper()
	c := twoTables(t)
	s, err := bindIn(t, sql, c, c)
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	acct := testStatement()
	runner := &listed{rows: rows, acct: acct, cache: NewSubqueryCache(acct)}
	v, err := s.(*Select).Items[0].Eval(nil, &Env{Params: []types.Value{x}, Work: w, Queries: runner})
	return v, runner, err
}

// The set of the values of IN holds each value once, and NULL once: the
// statement counts the size of the row of each in its working memory. IN
// finds a value by its hash, and compares it with the values that can make
// it UNKNOWN: the values that hold NULL, or every value when X holds NULL.
func TestTheSetOfINHoldsEachValueOnce(t *testing.T) {
	i, null := types.Int64Value, types.Null()
	ints := [][]types.Value{{i(1)}, {i(1)}, {null}, {i(2)}, {null}, {i(1)}, {i(3)}}
	wantIntHolds := 4 * (account.HashEntryOverhead + account.ValueSlotBytes)
	for _, c := range []struct {
		x    types.Value
		want types.Value
	}{
		{i(2), types.BoolValue(true)},
		{i(5), null},
	} {
		v, runner, err := inWith(t, "SELECT $p1 IN (SELECT id FROM u) AS v", c.x, ints, unlimited{})
		if err != nil || !types.Equal(v, c.want) || runner.acct.Memory() != int64(wantIntHolds) {
			t.Errorf("%v IN the set = %v, %v, and the set holds %d bytes; want %v, and %d", c.x, v, err, runner.acct.Memory(), c.want, wantIntHolds)
		}
	}
	pair := func(a, b types.Value) types.Value { return types.StructValue([]types.Value{a, b}) }
	pairs := [][]types.Value{{pair(i(1), i(1))}, {pair(i(2), null)}, {pair(i(2), null)}, {pair(i(3), i(3))}}
	wantPairHolds := 3 * (account.HashEntryOverhead + 3*account.ValueSlotBytes)
	for _, c := range []struct {
		x    types.Value
		want types.Value
	}{
		{pair(i(1), i(1)), types.BoolValue(true)},
		{pair(i(2), i(2)), null},
		{pair(i(4), i(4)), types.BoolValue(false)},
		{pair(i(3), null), null},
		{pair(i(4), null), types.BoolValue(false)},
	} {
		v, runner, err := inWith(t, "SELECT $p1 IN (SELECT STRUCT(id AS a, ref AS b) FROM u) AS v", c.x, pairs, unlimited{})
		if err != nil || !types.Equal(v, c.want) || runner.acct.Memory() != int64(wantPairHolds) {
			t.Errorf("%v IN the set = %v, %v, and the set holds %d bytes; want %v, and %d", c.x, v, err, runner.acct.Memory(), c.want, wantPairHolds)
		}
	}
}

// IN counts each comparison of its lookup in the account of the statement,
// and stops with the error of the account. An X that holds NULL is
// compared with each value of the set, as each can make the result
// UNKNOWN, so many values make the loop long. An X without NULL is
// compared only with the values that hold NULL in the same fields and equal
// X in the others, so a set of 100 such values that X does not equal
// elsewhere takes no comparison of them.
func TestINCountsEachComparisonOfItsSet(t *testing.T) {
	var pairs [][]types.Value
	for n := range 100 {
		pairs = append(pairs, []types.Value{types.StructValue([]types.Value{types.Int64Value(int64(n)), types.Null()})})
	}
	const sql = "SELECT $p1 IN (SELECT STRUCT(id AS a, ref AS b) FROM u) AS v"
	x := types.StructValue([]types.Value{types.Int64Value(1000), types.Null()})
	counted := &stopAt{at: math.MaxInt}
	if v, _, err := inWith(t, sql, x, pairs, counted); err != nil || v.IsNull() || v.AsBool() {
		t.Fatalf("the Struct IN the set = %v, %v, want FALSE", v, err)
	}
	if counted.passes < 100 {
		t.Errorf("IN passed the account %d times, want at least 100: one for each value of the set", counted.passes)
	}
	for _, at := range []int{1, counted.passes} {
		if _, _, err := inWith(t, sql, x, pairs, &stopAt{at: at}); !errors.Is(err, errStopped) {
			t.Errorf("IN with an account that stops at the pass %d = %v, want its error", at, err)
		}
	}
	whole := types.StructValue([]types.Value{types.Int64Value(1000), types.Int64Value(1000)})
	counted = &stopAt{at: math.MaxInt}
	if v, _, err := inWith(t, sql, whole, pairs, counted); err != nil || v.IsNull() || v.AsBool() {
		t.Fatalf("the Struct without NULL IN the set = %v, %v, want FALSE", v, err)
	}
	if counted.passes >= 100 {
		t.Errorf("IN of a Struct without NULL passed the account %d times, want fewer than 100: the set compares it with no value whose field a is not 1000", counted.passes)
	}
	one := types.StructValue([]types.Value{types.Int64Value(7), types.Int64Value(1000)})
	if v, _, err := inWith(t, sql, one, pairs, unlimited{}); err != nil || !v.IsNull() {
		t.Errorf("(7, 1000) IN a set with (7, NULL) = %v, %v, want UNKNOWN", v, err)
	}
}

// IN of a Struct without NULL hashes its other fields once for each group
// of the values of the set that hold NULL in the same fields, and counts
// each hash in the account of the statement, even when no value of the
// group has the hash: a set with many such groups makes the loop long.
func TestINCountsTheLookupOfEachGroupOfFieldsHoldingNull(t *testing.T) {
	const width = 8
	var rows [][]types.Value
	for j := range width {
		fields := make([]types.Value, width)
		for k := range fields {
			fields[k] = types.Int64Value(int64(j))
		}
		fields[j] = types.Null()
		rows = append(rows, []types.Value{types.StructValue(fields)})
	}
	const sql = "SELECT $p1 IN (SELECT STRUCT(id AS a, ref AS b) FROM u) AS v"
	fields := make([]types.Value, width)
	for k := range fields {
		fields[k] = types.Int64Value(1000)
	}
	x := types.StructValue(fields)
	counted := &stopAt{at: math.MaxInt}
	if v, _, err := inWith(t, sql, x, rows, counted); err != nil || v.IsNull() || v.AsBool() {
		t.Fatalf("the Struct IN the set = %v, %v, want FALSE", v, err)
	}
	if counted.passes < width {
		t.Errorf("IN passed the account %d times, want at least %d: one for each group of fields holding NULL", counted.passes, width)
	}
	if _, _, err := inWith(t, sql, x, rows, &stopAt{at: counted.passes}); !errors.Is(err, errStopped) {
		t.Errorf("IN with an account that stops at the pass %d = %v, want its error", counted.passes, err)
	}
}

// A subquery names the slots of the row of the query around it whose
// columns it reads, at any depth inside it and through a query of WITH. It
// is Opaque when it reads that row from the row of a group.
func TestASubqueryNamesTheSlotsThatItReadsOfTheRowAroundIt(t *testing.T) {
	c := twoTables(t)
	for _, q := range []struct {
		sql    string
		slots  []int
		opaque bool
	}{
		{"SELECT (SELECT count(*) FROM u WHERE u.ref = t.id) AS c FROM t", []int{0}, false},
		{"SELECT (SELECT count(*) FROM u WHERE u.ref = t.id AND u.id > char_length(t.name)) AS c FROM t", []int{0, 1}, false},
		{"SELECT (SELECT count(*) FROM u WHERE EXISTS (SELECT 1 FROM u AS w WHERE w.id = u.id AND w.ref < char_length(t.name))) AS c FROM t", []int{1}, false},
		{"SELECT (SELECT count(*) FROM u WHERE u.ref = 3) AS c FROM t", nil, false},
		{"SELECT (WITH w AS (SELECT v.id FROM u AS v WHERE v.ref = char_length(tag)) SELECT count(*) FROM w) AS c FROM u, unnest(u.tags) AS tag", []int{3}, false},
		{"SELECT t.id, (SELECT count(*) FROM u WHERE u.ref = t.id) AS c FROM t GROUP BY t.id", []int{}, true},
	} {
		sel := selectIn(t, q.sql, c)
		sq := sel.Subqueries[0]
		if !slices.Equal(sq.Meta.Slots, q.slots) && len(sq.Meta.Slots)+len(q.slots) > 0 || sq.Meta.Opaque != q.opaque {
			t.Errorf("%s: the subquery reads the slots %v, opaque %v; want %v, %v", q.sql, sq.Meta.Slots, sq.Meta.Opaque, q.slots, q.opaque)
		}
	}
}
