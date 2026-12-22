package sqlmodel

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// Truth is 3-valued SQL logic: False < Unknown < True, so AND = min, OR = max.
type Truth int

const (
	TruthFalse Truth = iota
	TruthUnknown
	TruthTrue
)

// InSet is the pre-evaluated value set for an IN (<query>) node bound into a
// Pred.
type InSet struct {
	Vals    []Value
	HasNull bool
}

// Pred is a pre-bound 3-valued SQL predicate tree over one table (and an
// optional outer table when created with BindCorrelatedPred). BindPred and
// BindCorrelatedPred resolve all column references once so Eval runs without
// re-parsing SQL text.
type Pred struct {
	b     *Bound
	expr  syntax.Expr
	table *catalog.Table
	outer *catalog.Table
}

// PredInnerAlias and PredOuterAlias qualify column references in a syntax.Expr
// passed to BindPred or BindCorrelatedPred so inner and outer columns stay
// unambiguous even when both tables share column names.
const (
	PredInnerAlias = "__inner__"
	PredOuterAlias = "__outer__"
)

// BindPred binds an uncorrelated expr against table for repeated 3-valued
// evaluation via Eval.
func BindPred(table *catalog.Table, expr syntax.Expr) (*Pred, error) {
	if table == nil {
		return nil, errors.New("BindPred: table is nil")
	}
	sc := &scope{items: []scopeItem{{def: table, name: PredInnerAlias}}}
	return bindPred(table, nil, sc, expr)
}

// BindCorrelatedPred binds expr against table with outer bound under
// outerAlias in the enclosing scope for repeated 3-valued evaluation via Eval.
func BindCorrelatedPred(table, outer *catalog.Table, outerAlias string, expr syntax.Expr) (*Pred, error) {
	if table == nil {
		return nil, errors.New("BindCorrelatedPred: table is nil")
	}
	if outer == nil {
		return nil, errors.New("BindCorrelatedPred: outer table is nil")
	}
	if outerAlias == "" {
		return nil, errors.New("BindCorrelatedPred: outer alias is empty")
	}
	outerScope := &scope{items: []scopeItem{{def: outer, name: outerAlias}}}
	sc := &scope{outer: outerScope, items: []scopeItem{{def: table, name: PredInnerAlias}}}
	return bindPred(table, outer, sc, expr)
}

func bindPred(table, outer *catalog.Table, sc *scope, expr syntax.Expr) (*Pred, error) {
	bd := newBinder(NewCatalog(DefaultTenantLayout()), nil, nil)
	if err := bd.bindExpr(expr, sc); err != nil {
		return nil, err
	}
	return &Pred{
		b:     bd.b,
		expr:  expr,
		table: table,
		outer: outer,
	}, nil
}

// Eval evaluates p on row (with optional outerRow when bound with an outer
// table and optional pre-evaluated dynamic IN sets for *syntax.In nodes).
func (p *Pred) Eval(row, outerRow []Value, inSets map[*syntax.In]InSet) (Truth, error) {
	f := &frame{items: []rowScope{{t: p.table, row: row}}}
	if p.outer != nil {
		f.outer = &frame{items: []rowScope{{t: p.outer, row: outerRow}}}
	}
	ev := evaluator{
		b:      p.b,
		frame:  f,
		ids:    AnyVolatile{},
		inSets: inSets,
	}
	o, err := ev.eval(p.expr, boolType)
	if err != nil {
		return TruthFalse, err
	}
	if !o.ok {
		return TruthFalse, fmt.Errorf("predicate evaluation failed with %s", o.fails)
	}
	if o.v.IsNull() {
		return TruthUnknown, nil
	}
	if o.v.Bool == nil {
		return TruthFalse, fmt.Errorf("predicate evaluated to non-BOOL value of kind %s", KindOf(o.v))
	}
	if *o.v.Bool {
		return TruthTrue, nil
	}
	return TruthFalse, nil
}
