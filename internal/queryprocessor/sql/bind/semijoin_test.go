package bind

import "testing"

// IN with a subquery is a semi-join when each condition of the subquery is
// one whose evaluation on a row of its table cannot fail, also a negated
// one, and not when an operand of a condition can fail, such as + that can
// overflow.
func TestINIsASemiJoinWhenNoConditionOfItsSubqueryCanFail(t *testing.T) {
	c := twoTables(t)
	for _, q := range []struct {
		where string
		semi  bool
	}{
		{"u.ref = 1", true},
		{"u.ref IS NULL", true},
		{"u.ref IS NOT NULL", true},
		{"u.ref IN (1, 2)", true},
		{"u.ref NOT IN (1, 2)", true},
		{"u.ref BETWEEN 1 AND 2", true},
		{"u.ref NOT BETWEEN 1 AND 2", true},
		{"u.ref IS DISTINCT FROM 1", true},
		{"u.ref IS NOT DISTINCT FROM 1", true},
		{"has(u.tags, 'a')", true},
		{"has_any(u.tags, $p1)", true},
		{"has_all(u.tags, $p1)", true},
		{"(u.ref, u.id) IN ((1, 2))", true},
		{"NOT (u.ref IS NOT NULL OR u.ref NOT IN (1))", true},
		{"u.ref + 1 IS NOT NULL", false},
		{"u.ref NOT IN (u.id + 1)", false},
		{"u.ref NOT BETWEEN 1 AND u.id + 1", false},
		{"u.ref + 1 IS NULL", false},
		{"(u.ref, u.id) IN ((1, u.id + 1))", false},
		{"has(u.tags, 'a') AND u.ref + 1 = 2", false},
	} {
		sql := "SELECT id FROM t WHERE id IN (SELECT u.id FROM u WHERE " + q.where + ")"
		sel := selectIn(t, sql, c)
		if got := sel.Where.Semi().IsSome(); got != q.semi {
			t.Errorf("%s is a semi-join: %v, want %v", sql, got, q.semi)
		}
	}
}
