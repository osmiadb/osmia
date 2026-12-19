package bind

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// controls returns the names of the parameters that control each OPTIONAL
// item of b.
func controls(b Bound) [][]string {
	out := make([][]string, len(b.Optionals))
	for i, it := range b.Optionals {
		for _, id := range it.Controls {
			out[i] = append(out[i], b.Params[id].Name)
		}
		slices.Sort(out[i])
	}
	return out
}

// required returns the names of the required parameters of b.
func required(b Bound) []string {
	var out []string
	for _, e := range b.Params {
		if e.Required {
			out = append(out, e.Name)
		}
	}
	slices.Sort(out)
	return out
}

// A parameter outside every OPTIONAL item is required. The parameters that
// control an item are its parameters that are not required, so a parameter
// of two items controls both.
func TestOptionalItemsTakeTheParametersThatOnlyTheyHave(t *testing.T) {
	var n int
	c := oneTable{t: itemsWithNote(t), reads: &n}
	for _, tc := range []struct {
		sql      string
		required []string
		controls [][]string
	}{
		{"SELECT id FROM t WHERE id > $min AND OPTIONAL (name = $n) AND OPTIONAL (id >= $lo AND id < $hi AND id != $min)", []string{"min"}, [][]string{{"n"}, {"hi", "lo"}}},
		{"SELECT id FROM t WHERE OPTIONAL (name = $s) AND OPTIONAL (name != $s OR id = $x)", nil, [][]string{{"s"}, {"s", "x"}}},
		{"SELECT id FROM t WHERE OPTIONAL (id IN (SELECT u.id FROM t AS u WHERE u.name = $n))", nil, [][]string{{"n"}}},
		{"SELECT name FROM t GROUP BY name HAVING OPTIONAL (count(*) > $n)", nil, [][]string{{"n"}}},
		{"UPDATE t SET OPTIONAL name = $n WHERE id = $id AND OPTIONAL (name != $n)", []string{"id"}, [][]string{{"n"}, {"n"}}},
		{"UPDATE t SET name = $n, OPTIONAL note = $note || 'x' WHERE id = $n2", []string{"n", "n2"}, [][]string{{"note"}}},
		{"INSERT INTO t (id, name) VALUES ($id, 'x') ON CONFLICT (id) DO UPDATE SET OPTIONAL name = $name", []string{"id"}, [][]string{{"name"}}},
		{"DELETE FROM t WHERE OPTIONAL (name = $n)", nil, [][]string{{"n"}}},
	} {
		b, err := bindInBound(t, tc.sql, c, c)
		if err != nil {
			t.Fatalf("bind %s: %v", tc.sql, err)
		}
		if got := required(b); !slices.Equal(got, tc.required) {
			t.Errorf("%s has the required parameters %v, want %v", tc.sql, got, tc.required)
		}
		if got := controls(b); !slices.EqualFunc(got, tc.controls, slices.Equal) {
			t.Errorf("%s has the OPTIONAL items controlled by %v, want %v", tc.sql, got, tc.controls)
		}
	}
}

// SET keeps the OPTIONAL item of each assignment, and 0 for an assignment
// without OPTIONAL.
func TestSetKeepsTheOptionalItemOfEachAssignment(t *testing.T) {
	var n int
	c := oneTable{t: itemsWithNote(t), reads: &n}
	st, err := bindIn(t, "UPDATE t SET name = $n, OPTIONAL note = $note WHERE OPTIONAL (name = $x)", c, c)
	if err != nil {
		t.Fatal(err)
	}
	if got := st.(*Update).Optional; !slices.Equal(got, []opt.Val[OptionalID]{opt.None[OptionalID](), opt.Some(OptionalID(0))}) {
		t.Errorf("Update.Optional = %v, want [None Some(0)]", got)
	}
	st, err = bindIn(t, "INSERT INTO t (id, name) VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET OPTIONAL name = $a, note = 'y'", c, c)
	if err != nil {
		t.Fatal(err)
	}
	if got := st.(*Insert).OnConflict.Update.Optional; !slices.Equal(got, []opt.Val[OptionalID]{opt.Some(OptionalID(0)), opt.None[OptionalID]()}) {
		t.Errorf("ConflictUpdate.Optional = %v, want [Some(0) None]", got)
	}
}

// An OPTIONAL item with no parameter that only OPTIONAL items have can
// never be omitted, and fails with INVALID_REQUEST.
func TestAnOptionalItemThatCannotBeOmittedFails(t *testing.T) {
	var n int
	c := oneTable{t: itemsWithNote(t), reads: &n}
	for _, sql := range []string{
		"SELECT id FROM t WHERE OPTIONAL (name = 'a')",
		"SELECT id FROM t WHERE id = $id AND OPTIONAL (id > $id)",
		"SELECT id FROM t WHERE OPTIONAL (id = $id) AND id < $id",
		"UPDATE t SET OPTIONAL name = 'x' WHERE id = 1",
		"UPDATE t SET OPTIONAL name = $n WHERE name = $n",
	} {
		if _, err := bindIn(t, sql, c, c); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("bind %s: %v, want INVALID_REQUEST", sql, err)
		}
	}
}

// A subquery inside an OPTIONAL item is Optional, also a subquery inside
// such a subquery, and one outside is not.
func TestASubqueryKnowsWhetherItIsInsideAnOptionalItem(t *testing.T) {
	var n int
	c := oneTable{t: itemsWithNote(t), reads: &n}
	st, err := bindIn(t, "SELECT (SELECT max(u.id) FROM t AS u) AS m FROM t WHERE OPTIONAL (EXISTS (SELECT 1 FROM t AS v WHERE v.id = $x AND v.name IN (SELECT w.name FROM t AS w)))", c, c)
	if err != nil {
		t.Fatal(err)
	}
	var got []bool
	for _, q := range st.(*Select).Subqueries {
		got = append(got, q.Meta.Optional)
	}
	slices.SortFunc(got, func(a, b bool) int { return boolOrder(a) - boolOrder(b) })
	if want := []bool{false, true, true}; !slices.Equal(got, want) {
		t.Errorf("the subqueries are Optional %v, want %v", got, want)
	}
}

// boolOrder orders false before true.
func boolOrder(b bool) int {
	if b {
		return 1
	}
	return 0
}

// MaskOf omits an item when the request omits each of its parameters, uses
// it when the request sends each of them, and fails with INVALID_REQUEST
// when the request sends a part of them.
func TestMaskOfOmitsTheItemsWhoseParametersTheRequestOmits(t *testing.T) {
	table := ParamTable{{Name: "a"}, {Name: "b"}, {Name: "c"}}
	items := []OptionalItem{{Controls: []int{0}}, {Controls: []int{1, 2}}, {Controls: []int{2}}}
	for _, tc := range []struct {
		omitted []bool
		want    []bool
		fails   bool
	}{
		{[]bool{false, false, false}, []bool{false, false, false}, false},
		{[]bool{true, true, true}, []bool{true, true, true}, false},
		{[]bool{false, true, true}, []bool{false, true, true}, false},
		{[]bool{true, false, true}, nil, true},
		{[]bool{true, true, false}, nil, true},
	} {
		m, err := MaskOf(items, table, func(id int) bool { return tc.omitted[id] })
		if tc.fails {
			if reasonOf(err) != reasons.InvalidRequest {
				t.Errorf("MaskOf with the omitted parameters %v: %v, want INVALID_REQUEST", tc.omitted, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("MaskOf with the omitted parameters %v: %v", tc.omitted, err)
		}
		for i, want := range tc.want {
			if m.Omitted(OptionalID(i)) != want {
				t.Errorf("MaskOf with the omitted parameters %v omits the item %d: %v, want %v", tc.omitted, i, m.Omitted(OptionalID(i)), want)
			}
		}
	}
	many := make([]OptionalItem, 130)
	for i := range many {
		many[i].Controls = []int{i % 2}
	}
	m, err := MaskOf(many, ParamTable{{Name: "x"}, {Name: "y"}}, func(id int) bool { return id == 1 })
	if err != nil {
		t.Fatal(err)
	}
	for i := range many {
		if m.Omitted(OptionalID(i)) != (i%2 == 1) {
			t.Errorf("the item %d of 130 is omitted: %v, want %v", i, m.Omitted(OptionalID(i)), i%2 == 1)
		}
	}
	if OptionalMask(nil).Omitted(3) {
		t.Error("the zero OptionalMask omits an item")
	}
}

// A parameter of a query of WITH belongs to the OPTIONAL item of its place
// in the text, wherever an item of FROM names the query: an OPTIONAL item
// of the query is one item, and a parameter outside every item of the query
// stays required inside an OPTIONAL item that reads the query.
func TestAParameterOfAQueryOfWithKeepsTheItemOfItsText(t *testing.T) {
	var n int
	c := oneTable{t: itemsWithNote(t), reads: &n}
	for _, tc := range []struct {
		sql      string
		required []string
		controls [][]string
	}{
		{"WITH x AS (SELECT id FROM t WHERE OPTIONAL (name = $s)) SELECT id FROM x", nil, [][]string{{"s"}}},
		{"WITH x AS (SELECT id FROM t WHERE OPTIONAL (name = $s)) SELECT id FROM t", nil, [][]string{{"s"}}},
		{"WITH x AS (SELECT id FROM t WHERE OPTIONAL (name = $s)) SELECT id FROM x WHERE EXISTS (SELECT 1 FROM x AS y) AND OPTIONAL (id = $n)", nil, [][]string{{"s"}, {"n"}}},
		{"WITH x AS (SELECT id FROM t WHERE id = $id) SELECT id FROM t WHERE OPTIONAL (id IN (SELECT id FROM x) AND name = $n)", []string{"id"}, [][]string{{"n"}}},
	} {
		b, err := bindInBound(t, tc.sql, c, c)
		if err != nil {
			t.Fatalf("bind %s: %v", tc.sql, err)
		}
		if got := required(b); !slices.Equal(got, tc.required) {
			t.Errorf("%s has the required parameters %v, want %v", tc.sql, got, tc.required)
		}
		if got := controls(b); !slices.EqualFunc(got, tc.controls, slices.Equal) {
			t.Errorf("%s has the OPTIONAL items controlled by %v, want %v", tc.sql, got, tc.controls)
		}
	}
	const sql = "WITH x AS (SELECT id FROM t WHERE id = $id) SELECT id FROM t WHERE OPTIONAL (id IN (SELECT id FROM x))"
	if _, err := bindIn(t, sql, c, c); reasonOf(err) != reasons.InvalidRequest {
		t.Errorf("bind %s: %v, want INVALID_REQUEST", sql, err)
	}
}

// A query of WITH is Optional when each item of FROM that names it is
// inside an OPTIONAL item, and so are the subqueries inside it: the Probe
// of the semi-join of the IN of its WHERE too.
func TestAQueryOfWithIsOptionalWhenOnlyOptionalItemsReadIt(t *testing.T) {
	var n int
	c := oneTable{t: itemsWithNote(t), reads: &n}
	for _, tc := range []struct {
		sql  string
		want []bool
	}{
		{"WITH x AS (SELECT u.id FROM t AS u) SELECT id FROM t WHERE OPTIONAL (id IN (SELECT x.id FROM x WHERE x.id = $n)) AND EXISTS (SELECT 1 FROM x)", []bool{false, false, true}},
		{"WITH x AS (SELECT u.id FROM t AS u) SELECT id FROM t WHERE EXISTS (SELECT 1 FROM x) AND OPTIONAL (id IN (SELECT x.id FROM x WHERE x.id = $n))", []bool{false, false, true}},
		{"WITH x AS (SELECT u.id FROM t AS u WHERE u.id IN (SELECT v.id FROM t AS v)) SELECT id FROM t WHERE OPTIONAL (id IN (SELECT x.id FROM x WHERE x.id = $n))", []bool{true, true, true, true}},
		{"WITH x AS (SELECT u.id FROM t AS u WHERE u.id IN (SELECT v.id FROM t AS v)) SELECT id FROM t WHERE OPTIONAL (id IN (SELECT x.id FROM x WHERE x.id = $n)) AND EXISTS (SELECT 1 FROM x)", []bool{false, false, false, false, true}},
	} {
		st, err := bindIn(t, tc.sql, c, c)
		if err != nil {
			t.Fatalf("bind %s: %v", tc.sql, err)
		}
		var got []bool
		for _, q := range st.(*Select).Subqueries {
			got = append(got, q.Meta.Optional)
		}
		slices.SortFunc(got, func(a, b bool) int { return boolOrder(a) - boolOrder(b) })
		if !slices.Equal(got, tc.want) {
			t.Errorf("the subqueries of %s are Optional %v, want %v", tc.sql, got, tc.want)
		}
	}
}

// An aggregate inside an OPTIONAL item of HAVING carries the item, and one
// outside every item carries none.
func TestAnAggregateCarriesItsOptionalItem(t *testing.T) {
	var n int
	c := oneTable{t: itemsWithNote(t), reads: &n}
	st, err := bindIn(t, "SELECT name, count(*) AS c FROM t GROUP BY name HAVING max(id) > 0 AND OPTIONAL (max(id) > $n)", c, c)
	if err != nil {
		t.Fatal(err)
	}
	var got []int
	for _, a := range st.(*Select).Aggregates {
		if id, ok := a.Optional.Get(); ok {
			got = append(got, int(id))
		} else {
			got = append(got, -1)
		}
	}
	slices.Sort(got)
	if want := []int{-1, -1, 0}; !slices.Equal(got, want) {
		t.Errorf("the aggregates carry the items %v, want %v", got, want)
	}
}
