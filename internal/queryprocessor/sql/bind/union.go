package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Union holds the SELECT parts of a query after the first, which UNION
// joins to the result before them.
type Union struct {
	// Parts are the SELECT parts after the first, in their order. Each has
	// as many items as the first part, of the same types.
	Parts []*Query
	// Dedup is the number of the first parts, the first part with them,
	// whose rows the result gives once each: the parts up to the last UNION
	// without ALL. UNION without ALL removes the rows that are equal to a
	// row before them, and a UNION ALL after it adds its rows as they are.
	// Dedup is 0 when every UNION has ALL.
	Dedup int
}

// bindUnion binds the SELECT parts of q after the first, which UNION joins
// to the result before them. sc is the scope of the first SELECT part, and
// sel that part, which becomes what ORDER BY reads. A further part binds in
// a sibling of sc.
//
// The result has the names of the columns of the first part. The parts
// have one number of columns, or the query fails with INVALID_REQUEST. The
// columns at one position have one type, except that a column of a part
// can be Nullable where the column of another part is not: the column of
// the result is then Nullable. Another type fails with TYPE_MISMATCH: no
// value converts to the type of another part. A literal in a part after the
// first is the literal of the type of the column of the first part, as a
// literal is where the clause expects a type.
func (b binder) takeDeferred(lv *level) []deferredParam {
	if b.deferred == nil || lv == nil {
		return nil
	}
	ds := b.deferred[lv]
	delete(b.deferred, lv)
	return ds
}

func (b binder) bindUnion(q *syntax.Query, sc *scope, sel *selectPart) error {
	if len(q.Selects) == 1 {
		return nil
	}
	firstDeferred := b.takeDeferred(sc.level)
	first := sel.query
	cols := first.Columns
	parts := make([]selectPart, len(q.Selects))
	parts[0] = *sel
	partDeferred := make([][]deferredParam, len(q.Selects))
	partDeferred[0] = firstDeferred
	for i, s := range q.Selects[1:] {
		part, err := b.bindSelectPart(s, sc.sibling())
		if err != nil {
			return err
		}
		partDeferred[i+1] = b.takeDeferred(sc.level)
		p := part.query
		if len(p.Columns) != len(cols) {
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the SELECT after the UNION at the offset %d has %d columns, and the first SELECT has %d; each SELECT of a UNION gives the same number of columns", q.Unions[i].At, len(p.Columns), len(cols)))
		}
		parts[i+1] = part
	}
	// Resolve any deferred bare '?' items across all UNION parts bidirectionally.
	for j := range cols {
		var colType types.Type
		for k := range parts {
			if t := parts[k].query.Columns[j].Type; !isNull(t) {
				colType = t
				break
			}
		}
		for k, ds := range partDeferred {
			for _, dp := range ds {
				if dp.col != j {
					continue
				}
				if err := b.resolveDeferred(parts[k].query, dp, colType); err != nil {
					return err
				}
			}
		}
	}
	// If column j of part 0 is a literal or generator (such as uuidv7()/NOW())
	// and a later part gives a non-literal nominal or specific type, retype
	// part 0's item to that type so UNION is bidirectional for literals too.
	for j := range cols {
		expr0 := selectItemExpr(q.Selects[0], j)
		if expr0 == nil || !isLiteral(expr0) {
			continue
		}
		for k := 1; k < len(parts); k++ {
			t := parts[k].query.Columns[j].Type
			if isNull(t) {
				continue
			}
			if exprK := selectItemExpr(q.Selects[k], j); exprK != nil && isLiteral(exprK) {
				continue
			}
			if !cols[j].Type.NonNull().Equal(t.NonNull()) {
				x, err := b.compileAs(expr0, parts[0].sc, expect{t: t.NonNull()})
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
			cols[j].Type = orNone(c.Type)
		}
	}
	sel.orderByResult()
	return nil
}

// selectItemExpr returns the syntax expression for column j of s when no '*'
// precedes it, or nil otherwise.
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

// unionColumn checks the column j of the SELECT part part, whose syntax is
// s, against the type t of the column of the first part. A literal of
// another type becomes a literal of t.
func (b binder) unionColumn(s *syntax.Select, part selectPart, j int, t types.Type) error {
	p := part.query
	got := p.Columns[j].Type
	if got.NonNull().Equal(t.NonNull()) {
		return nil
	}
	expr := selectItemExpr(s, j)
	if expr != nil && isLiteral(expr) {
		x, err := b.compileAs(expr, part.sc, expect{t: t.NonNull()})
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
	return mismatch(at, dberr.Sprintf("UNION joins the column %d of the type %s to a column of the type %s; write CAST to give the columns one type", j+1, dberr.IdentOf(got), dberr.IdentOf(t)))
}

// isLiteral reports whether e is a literal or a zero-argument generator
// (uuidv7, uuidv4, NOW) that adopts a contextual type.
func isLiteral(e syntax.Expr) bool {
	switch e := e.(type) {
	case *syntax.Literal, *syntax.TypedLiteral:
		return true
	case *syntax.Call:
		if !e.Star && !e.Distinct && e.Filter == nil && len(e.Args) == 0 {
			switch lowerASCII(e.Name.Name) {
			case "uuidv7", "uuidv4", "now":
				return true
			}
		}
	case *syntax.Unary:
		_, ok := negativeNumber(e)
		return ok
	}
	return false
}

// resolveDeferred binds the bare parameter of the deferred item dp of the
// query q. It takes the type colType of the column of another part of a
// UNION, or else the type of the other occurrences of its name that the
// binder met. Without either, it fails with TYPE_MISMATCH.
func (b binder) resolveDeferred(q *Query, dp deferredParam, colType types.Type) error {
	var x *Expr
	var err error
	if !isNull(colType) {
		x, err = b.compileParam(dp.param, expect{t: colType})
	} else {
		spec, ok, kerr := b.knownParam(dp.param)
		switch {
		case kerr != nil:
			return kerr
		case !ok:
			return mismatch(dp.param.Pos(), dberr.Sprintf("the parameter $%s has no type from its static context; write CAST($%s AS <type>)", dberr.IdentOf(dp.param), dberr.IdentOf(dp.param)))
		}
		x, err = b.bindParam(dp.param, spec)
	}
	if err != nil {
		return err
	}
	// The alias of the item points at the placeholder: fill it in place.
	*q.Items[dp.col] = *x
	q.Columns[dp.col].Type = x.typ
	return nil
}

// resolveOwnDeferred binds the deferred items of the single SELECT part q
// at the level lv from the other occurrences of their names. A query of a
// UNION has resolved them already, and has none left.
func (b binder) resolveOwnDeferred(lv *level, q *Query) error {
	for _, dp := range b.takeDeferred(lv) {
		if err := b.resolveDeferred(q, dp, types.Type{}); err != nil {
			return err
		}
	}
	return nil
}
