package rangegen

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
)

func TestNotInQueryWithNullAndEmptyDynSets(t *testing.T) {
	tbl := &TableDef{
		Name: "t",
		Columns: []ColumnDef{
			{Name: "c", Kind: sqltypes.Int64, Nullable: true},
		},
	}
	inQ := &Expr{Kind: ExprInQuery, Col: 0, SQL: "c IN (SELECT x FROM u)"}
	notInQ := &Expr{Kind: ExprNot, Children: []*Expr{inQ}, SQL: "NOT (c IN (SELECT x FROM u))"}
	nullRow := []Value{NullVal(sqltypes.Int64)}

	inPred := inQ.compile(tbl, nil)
	if got := inPred.eval(nullRow, nil, inPred.prepareInSets(nil)); got != TruthFalse {
		t.Fatalf("NULL IN (empty subquery) with prepared inSets = %v, want TruthFalse", got)
	}
	if got := inPred.eval(nullRow, nil, nil); got != TruthFalse {
		t.Fatalf("NULL IN (empty subquery) with nil inSets = %v, want TruthFalse", got)
	}
	if got := inPred.evalPrepared(nullRow, nil, nil); got != TruthFalse {
		t.Fatalf("evalPrepared NULL IN (empty subquery) with nil inSets = %v, want TruthFalse", got)
	}

	pred := notInQ.compile(tbl, nil)
	if got := pred.eval(nullRow, nil, pred.prepareInSets(nil)); got != TruthTrue {
		t.Fatalf("NOT (NULL IN (empty subquery)) with prepared inSets = %v, want TruthTrue", got)
	}
	if got := pred.eval(nullRow, nil, nil); got != TruthTrue {
		t.Fatalf("NOT (NULL IN (empty subquery)) with nil inSets = %v, want TruthTrue", got)
	}
	if got := pred.evalPrepared(nullRow, nil, nil); got != TruthTrue {
		t.Fatalf("evalPrepared NOT (NULL IN (empty subquery)) with nil inSets = %v, want TruthTrue", got)
	}
	nonEmpty := pred.prepareInSets(map[*Expr]*DynInSet{
		inQ: {Vals: []Value{IntVal(1)}},
	})
	if got := pred.eval(nullRow, nil, nonEmpty); got != TruthUnknown {
		t.Fatalf("NOT (NULL IN (1)) = %v, want TruthUnknown", got)
	}

	var nilExpr *Expr
	if got := nilExpr.compile(tbl, nil).eval(nullRow, nil, nil); got != TruthTrue {
		t.Fatalf("nil Expr compiled predicate = %v, want TruthTrue", got)
	}
}
