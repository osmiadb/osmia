package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Union holds the SELECT parts of a query after the first, which UNION joins
// to the result before them.
type Union struct {
	Parts []*Query
	Dedup int
}

func (b queryBinder) bindUnion(q *syntax.Query, sc *scope, sel *selectPart) error {
	if len(q.Selects) == 1 {
		return nil
	}
	first := sel.query
	cols := first.Columns
	parts := make([]selectPart, len(q.Selects))
	parts[0] = *sel
	for i, s := range q.Selects[1:] {
		part, err := b.bindSelectPart(s, sc.sibling())
		if err != nil {
			return err
		}
		p := part.query
		if len(p.Columns) != len(cols) {
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the SELECT after the UNION at the offset %d has %d columns, and the first SELECT has %d; each SELECT of a UNION gives the same number of columns", q.Unions[i].At, len(p.Columns), len(cols)))
		}
		parts[i+1] = part
	}
	for j := range cols {
		var colType types.Type
		for k := range parts {
			if t := parts[k].query.Columns[j].Type; !typerule.IsNull(t) {
				colType = t
				break
			}
		}
		for k := range parts {
			for _, dp := range parts[k].deferred {
				if dp.col != j {
					continue
				}
				if err := b.resolveDeferred(parts[k].query, dp, colType); err != nil {
					return err
				}
			}
		}
	}
	sel.deferred = nil
	for j := range cols {
		expr0 := selectItemExpr(q.Selects[0], j)
		if expr0 == nil || !typerule.IsLiteral(expr0) {
			continue
		}
		for k := 1; k < len(parts); k++ {
			t := parts[k].query.Columns[j].Type
			if typerule.IsNull(t) {
				continue
			}
			if exprK := selectItemExpr(q.Selects[k], j); exprK != nil && typerule.IsLiteral(exprK) {
				continue
			}
			if !cols[j].Type.NonNull().Equal(t.NonNull()) {
				x, err := exprBinder(b).compileAs(expr0, parts[0].sc, typerule.Expect{T: t.NonNull()})
				if err != nil {
					return err
				}
				if x.typ.NonNull().Equal(t.NonNull()) {
					first.Items[j] = x
					cols[j].Type = x.typ
				}
			}
			break
		}
	}
	nullable := make([]bool, len(cols))
	for j, c := range cols {
		nullable[j] = c.Type.Nullable()
	}
	for i, s := range q.Selects[1:] {
		part := parts[i+1]
		p := part.query
		for j := range cols {
			if err := b.unionColumn(s, part, j, cols[j].Type); err != nil {
				return err
			}
			nullable[j] = nullable[j] || p.Columns[j].Type.Nullable()
		}
		first.Parts = append(first.Parts, p)
		if !q.Unions[i].All {
			first.Dedup = i + 2
		}
	}
	for j, c := range cols {
		if nullable[j] {
			cols[j].Type = typerule.OrNone(c.Type)
		}
	}
	sel.orderByResult()
	return nil
}

func selectItemExpr(s *syntax.Select, j int) syntax.Expr {
	for k := 0; k <= j && k < len(s.Items); k++ {
		if s.Items[k].Star {
			return nil
		}
		if k == j {
			return s.Items[k].Expr
		}
	}
	return nil
}

func (b queryBinder) unionColumn(s *syntax.Select, part selectPart, j int, t types.Type) error {
	p := part.query
	got := p.Columns[j].Type
	if got.NonNull().Equal(t.NonNull()) {
		return nil
	}
	expr := selectItemExpr(s, j)
	if expr != nil && typerule.IsLiteral(expr) {
		x, err := exprBinder(b).compileAs(expr, part.sc, typerule.Expect{T: t.NonNull()})
		if err != nil {
			return err
		}
		if x.typ.NonNull().Equal(t.NonNull()) {
			p.Items[j], p.Columns[j].Type = x, x.typ
			return nil
		}
	}
	at := s.At
	if expr != nil {
		at = expr.Pos()
	}
	return typerule.Mismatch(at, dberr.Sprintf("UNION joins the column %d of the type %s to a column of the type %s; write CAST to give the columns one type", j+1, dberr.IdentOf(got), dberr.IdentOf(t)))
}

func (b queryBinder) resolveDeferred(q *Query, dp deferredParam, colType types.Type) error {
	var x *Expr
	var err error
	eb := exprBinder(b)
	if !typerule.IsNull(colType) {
		x, err = eb.compileParam(dp.param, typerule.Expect{T: colType})
	} else {
		spec, ok, kerr := b.s.out.knownParam(dp.param)
		switch {
		case kerr != nil:
			return kerr
		case !ok:
			return typerule.Mismatch(dp.param.Pos(), dberr.Sprintf("the parameter $%s has no type from its static context; write CAST($%s AS <type>)", dberr.IdentOf(dp.param), dberr.IdentOf(dp.param)))
		}
		x, err = eb.bindParam(dp.param, spec)
	}
	if err != nil {
		return err
	}
	*q.Items[dp.col] = *x
	q.Columns[dp.col].Type = x.typ
	return nil
}

func (b queryBinder) resolveOwnDeferred(deferred []deferredParam, q *Query) error {
	for _, dp := range deferred {
		if err := b.resolveDeferred(q, dp, types.Type{}); err != nil {
			return err
		}
	}
	return nil
}
