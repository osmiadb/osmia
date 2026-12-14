package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The operands of an expression are the expressions whose values it takes,
// down to the columns, which have none. A chain of one + or one - gives its
// operator and its two operands, and a longer chain or another operator
// gives none. An expression that runs a subquery has no operands: it reads
// the row through the subquery too.
func TestTheOperandsOfAnExpressionLeadToItsColumns(t *testing.T) {
	c := twoTables(t)
	where := func(cond string) *Expr {
		t.Helper()
		return selectIn(t, "SELECT u.id FROM u WHERE "+cond, c).Where
	}
	cmp := where("u.id + 1 < u.ref")
	if ops := cmp.Operands(); len(ops) != 2 {
		t.Fatalf("u.id + 1 < u.ref has %d operands, want 2", len(ops))
	}
	sum := cmp.Operands()[0]
	op, a, b, ok := sum.Additive()
	if !ok || op != syntax.OpAdd || a.Slot != 0 || b.Slot >= 0 {
		t.Errorf("u.id + 1 is Additive (%v, %v, %+v, %+v), want + of the slot 0 and a constant", ok, op, a, b)
	}
	if len(a.Operands()) != 0 {
		t.Errorf("the column u.id has the operands %v, want none", a.Operands())
	}
	if _, _, _, ok := where("u.id - u.ref < 1").Operands()[0].Additive(); !ok {
		t.Error("u.id - u.ref is not Additive")
	}
	for _, cond := range []string{"u.id + u.ref + 1 < 3", "u.id * 2 < 3"} {
		if _, _, _, ok := where(cond).Operands()[0].Additive(); ok {
			t.Errorf("the left operand of %s is Additive, want not", cond)
		}
	}
	if ops := where("EXISTS (SELECT 1 FROM t WHERE t.id = u.id)").Operands(); len(ops) != 0 {
		t.Errorf("EXISTS with a subquery has the operands %v, want none", ops)
	}
}
