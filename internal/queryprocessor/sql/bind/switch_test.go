package bind

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// switchOf returns a SELECT of the table t with ORDER BY SWITCH $s of n
// branches with the labels b1 to bn.
func switchOf(n int) string {
	var sb strings.Builder
	sb.WriteString("SELECT id FROM t ORDER BY SWITCH $s")
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&sb, " WHEN 'b%d' THEN id", i)
	}
	sb.WriteString(" END")
	return sb.String()
}

// ORDER BY SWITCH takes 1 to MaxSwitchBranches branches with distinct labels
// that follow the rule of the names of objects, and a DEFAULT that names one
// of them. It is only in the top-level query of a SELECT.
func TestOrderBySwitchChecksItsBranchesAndItsPlace(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	for _, tc := range []struct {
		sql  string
		want reasons.Error
	}{
		{switchOf(MaxSwitchBranches), reasons.Error{}},
		{switchOf(MaxSwitchBranches + 1), reasons.InvalidValue},
		{"SELECT id FROM t ORDER BY SWITCH $s WHEN 'Newest' THEN id END", reasons.InvalidValue},
		{"SELECT id FROM t ORDER BY SWITCH $s WHEN '' THEN id END", reasons.InvalidValue},
		{"SELECT id FROM t ORDER BY SWITCH $s WHEN '1st' THEN id END", reasons.InvalidValue},
		{"SELECT id FROM t ORDER BY SWITCH $s WHEN '" + strings.Repeat("a", 64) + "' THEN id END", reasons.InvalidValue},
		{"SELECT id FROM t ORDER BY SWITCH $s WHEN '" + strings.Repeat("a", 63) + "' THEN id END", reasons.Error{}},
		{"SELECT id FROM t ORDER BY SWITCH $s WHEN 'a' THEN id WHEN 'a' THEN name END", reasons.InvalidValue},
		{"SELECT id FROM t ORDER BY SWITCH $s DEFAULT 'c' WHEN 'a' THEN id WHEN 'b' THEN name END", reasons.InvalidRequest},
		{"SELECT id FROM t WHERE id IN (SELECT u.id FROM t AS u ORDER BY SWITCH $s WHEN 'a' THEN u.id END)", reasons.InvalidRequest},
		{"SELECT (SELECT u.id FROM t AS u ORDER BY SWITCH $s WHEN 'a' THEN u.id END LIMIT 1) AS x FROM t", reasons.InvalidRequest},
		{"WITH w AS (SELECT id FROM t ORDER BY SWITCH $s WHEN 'a' THEN id END) SELECT id FROM w", reasons.InvalidRequest},
		{"INSERT INTO t (id, name) SELECT id, name FROM t ORDER BY SWITCH $s WHEN 'a' THEN id END", reasons.InvalidRequest},
		{"SELECT id FROM t WHERE id = $s ORDER BY SWITCH $s WHEN 'a' THEN id END", reasons.TypeMismatch},
		{"SELECT id FROM t UNION SELECT id FROM t ORDER BY SWITCH $s WHEN 'up' THEN id WHEN 'down' THEN id DESC END", reasons.Error{}},
	} {
		if _, err := bindIn(t, tc.sql, c, c); reasonOf(err) != tc.want {
			t.Errorf("bind %s: %v, want %v", tc.sql, err, tc.want)
		}
	}
}

// The parameter of ORDER BY SWITCH is required without DEFAULT. With
// DEFAULT, it controls an item that a request omits by omitting it, unless
// the statement requires it elsewhere: the item then has no control, and the
// statement binds.
func TestTheParameterOfASwitchWithDefaultIsOptional(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	for _, tc := range []struct {
		sql      string
		required []string
		controls [][]string
	}{
		{"SELECT id FROM t ORDER BY SWITCH $s WHEN 'a' THEN id END", []string{"s"}, [][]string{}},
		{"SELECT id FROM t ORDER BY SWITCH $s DEFAULT 'a' WHEN 'a' THEN id END", nil, [][]string{{"s"}}},
		{"SELECT id FROM t WHERE name = $s ORDER BY SWITCH $s DEFAULT 'a' WHEN 'a' THEN id END", []string{"s"}, [][]string{nil}},
		{"SELECT id FROM t WHERE OPTIONAL (name = $s) ORDER BY SWITCH $s DEFAULT 'a' WHEN 'a' THEN id END", nil, [][]string{{"s"}, {"s"}}},
	} {
		b, err := bindInBound(t, tc.sql, c, c)
		if err != nil {
			t.Fatalf("bind %s: %v", tc.sql, err)
		}
		if got := required(b); !slices.Equal(got, tc.required) {
			t.Errorf("%s has the required parameters %v, want %v", tc.sql, got, tc.required)
		}
		if got := controls(b); !slices.EqualFunc(got, tc.controls, slices.Equal) {
			t.Errorf("%s has the items controlled by %v, want %v", tc.sql, got, tc.controls)
		}
		if e := b.Params[0]; e.Type.Kind() != types.String || !e.Type.Nullable() {
			t.Errorf("%s gives $s the type %s, want Nullable(STRING)", tc.sql, e.Type)
		}
	}
}

// A run takes the branch whose label the parameter holds, and the DEFAULT
// branch when the request omits the parameter. NULL and a value that is no
// label fail with INVALID_VALUE, and the error does not hold the value.
func TestASwitchTakesTheBranchThatItsParameterNames(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	b, err := bindInBound(t, "SELECT id FROM t ORDER BY SWITCH $s DEFAULT 'b' WHEN 'a' THEN id WHEN 'b' THEN id DESC WHEN 'c' THEN name END", c, c)
	if err != nil {
		t.Fatal(err)
	}
	sw := b.Statement.(*Select).Switch
	const secret = "secret_label_value"
	for _, tc := range []struct {
		name  string
		state ParamState
		value types.Value
		want  int
		err   reasons.Error
	}{
		{"label a", ParamValue, types.StringValue("a"), 0, reasons.Error{}},
		{"label c", ParamValue, types.StringValue("c"), 2, reasons.Error{}},
		{"omitted", ParamOmitted, types.Null(), 1, reasons.Error{}},
		{"NULL", ParamNull, types.Null(), 0, reasons.InvalidValue},
		{"no label", ParamValue, types.StringValue(secret), 0, reasons.InvalidValue},
		{"a label of another case", ParamValue, types.StringValue("A"), 0, reasons.InvalidValue},
	} {
		mask, err := MaskOf(b.Optionals, b.Params, func(int) bool { return tc.state == ParamOmitted })
		if err != nil {
			t.Fatal(err)
		}
		got, err := sw.Branch(&Env{Params: []types.Value{tc.value}, Omitted: mask})
		if reasonOf(err) != tc.err || err == nil && got != tc.want {
			t.Errorf("%s: Branch = %d, %v; want %d, %v", tc.name, got, err, tc.want, tc.err)
		}
		if err != nil && strings.Contains(err.Error(), secret) {
			t.Errorf("%s: the error %q holds the value of the parameter", tc.name, err)
		}
	}
}

// A paginated SELECT completes the order of each branch with the primary key
// in the direction of the last item of the branch, unless the branch has it.
func TestAPaginatedSwitchCompletesEachBranch(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	p, perr := syntax.Parse("SELECT id FROM t ORDER BY SWITCH $s WHEN 'a' THEN name WHEN 'b' THEN name DESC WHEN 'c' THEN id DESC, name END")
	if perr != nil {
		t.Fatal(perr)
	}
	b, err := Bind(p, Catalog{Uses: c, Reads: c}, Request{Paginated: true})
	if err != nil {
		t.Fatal(err)
	}
	sel := b.Statement.(*Select)
	if !sel.Paginated || sel.Order != nil {
		t.Fatalf("Paginated %v, Order %v; want a paginated SELECT without Order", sel.Paginated, sel.Order)
	}
	for i, want := range [][]bool{{false, false}, {true, true}, {true, false}} {
		var desc []bool
		for _, k := range sel.Switch.Branches[i].Order {
			desc = append(desc, k.Desc)
		}
		if !slices.Equal(desc, want) {
			t.Errorf("branch %d: DESC of the order %v, want %v", i, desc, want)
		}
	}
}

// The parameter of ORDER BY SWITCH takes the type STRING before the bare
// parameters of the items of the query, so an item can be the same bare
// parameter, and a branch can sort by the alias of that item. The errors of
// the labels name each label by its offset, and do not hold it.
func TestTheParameterOfASwitchTypesABareItem(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	for _, sql := range []string{
		"SELECT $s AS x FROM t ORDER BY SWITCH $s WHEN 'a' THEN id END",
		"SELECT $s AS x FROM t ORDER BY SWITCH $s WHEN 'a' THEN x END",
		"SELECT id, $s AS x FROM t ORDER BY SWITCH $s DEFAULT 'a' WHEN 'a' THEN x, id WHEN 'b' THEN id DESC END",
	} {
		for _, paginated := range []bool{false, true} {
			p, perr := syntax.Parse(sql)
			if perr != nil {
				t.Fatal(perr)
			}
			b, err := Bind(p, Catalog{Uses: c, Reads: c}, Request{Paginated: paginated})
			if err != nil {
				t.Errorf("bind %s with Paginated %v: %v", sql, paginated, err)
				continue
			}
			sel := b.Statement.(*Select)
			if col := sel.Columns[len(sel.Columns)-1]; col.Type.Kind() != types.String {
				t.Errorf("bind %s with Paginated %v: the item $s has the type %s, want STRING", sql, paginated, col.Type)
			}
		}
	}
	for _, tc := range []struct{ sql, secret string }{
		{"SELECT id FROM t ORDER BY SWITCH $s WHEN 'Secret_x' THEN id END", "Secret_x"},
		{"SELECT id FROM t ORDER BY SWITCH $s WHEN 'secret_x' THEN id WHEN 'secret_x' THEN name END", "secret_x"},
		{"SELECT id FROM t ORDER BY SWITCH $s DEFAULT 'secret_x' WHEN 'a' THEN id END", "secret_x"},
	} {
		if _, err := bindIn(t, tc.sql, c, c); err == nil || strings.Contains(err.Error(), tc.secret) {
			t.Errorf("bind %s: %v, want an error without the label", tc.sql, err)
		}
	}
}

// An EMIT ... FROM with ORDER BY SWITCH parses, and fails with
// INVALID_REQUEST in bind: the switch is only in the top-level query of a
// SELECT.
func TestAnEmitRejectsASwitch(t *testing.T) {
	const sql = "EMIT INTO ev (t) VALUES (u.t) FROM unnest($p1) AS u(t STRING) ORDER BY SWITCH $s WHEN 'a' THEN u.t END"
	if _, err := bindEmit(t, sql); reasonOf(err) != reasons.InvalidRequest {
		t.Errorf("bind %s: %v, want INVALID_REQUEST", sql, err)
	}
}

// orderItems returns n items of ORDER BY, each the column id or name.
func orderItems(n int) string {
	items := make([]string, n)
	for i := range items {
		items[i] = []string{"id", "name DESC"}[i%2]
	}
	return strings.Join(items, ", ")
}

// An ORDER BY has 1 to MaxOrderItems items, as the user writes them: in a
// SELECT, in a subquery, in each branch of ORDER BY SWITCH, and in an UPDATE
// or a DELETE.
func TestOrderByHasAtMostMaxOrderItems(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	for _, count := range []int{MaxOrderItems, MaxOrderItems + 1} {
		want := reasons.Error{}
		if count > MaxOrderItems {
			want = reasons.InvalidValue
		}
		o := orderItems(count)
		for _, sql := range []string{
			"SELECT id FROM t ORDER BY " + o,
			"SELECT id FROM t ORDER BY name, " + orderItems(count-1),
			"SELECT id FROM t WHERE id IN (SELECT u.id FROM t AS u ORDER BY " + strings.ReplaceAll(o, "id", "u.id") + " LIMIT 1)",
			"SELECT id FROM t ORDER BY SWITCH $s WHEN 'a' THEN id WHEN 'b' THEN " + o + " END",
			"UPDATE t SET name = 'b' ORDER BY " + o + " LIMIT 1",
			"DELETE FROM t ORDER BY " + o + " LIMIT 1",
		} {
			if _, err := bindIn(t, sql, c, c); reasonOf(err) != want {
				t.Errorf("bind ORDER BY of %d items in %.60s: %v, want %v", count, sql, err, want)
			}
		}
	}
}
