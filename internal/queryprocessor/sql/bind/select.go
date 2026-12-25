package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type selectItemsResult struct {
	cols     []Column
	colIDs   []dberr.Ident
	items    []*Expr
	aliases  map[string]*Expr
	deferred []deferredParam
}

// SelectItemOutputName returns the explicit alias or default output column name
// of item, or ("", false) when item is nil, a star item, or unnamed.
func SelectItemOutputName(item *syntax.SelectItem) (string, bool) {
	id := selectItemOutputIdent(item)
	if id == nil {
		return "", false
	}
	return id.Name, true
}

func selectItemOutputIdent(item *syntax.SelectItem) *syntax.Ident {
	if item == nil || item.Star {
		return nil
	}
	if item.Alias != nil {
		return item.Alias
	}
	return exprDefaultIdent(item.Expr)
}

func exprDefaultIdent(expr syntax.Expr) *syntax.Ident {
	switch e := expr.(type) {
	case *syntax.ColumnRef:
		if len(e.Parts) > 0 && e.Parts[len(e.Parts)-1] != nil {
			return e.Parts[len(e.Parts)-1]
		}
	case *syntax.Fold:
		return postfixDefaultIdent(e)
	}
	return nil
}

// selectItems checks the items of a SELECT in the scope sc. It returns the
// columns of the result, the expression of each column, the items with AS by
// the name that AS gives, and any bare '?' items deferred for UNION or
// parameter resolution. '*' is every column of every relation of FROM, and
// <name>.* every column of the relation that the name refers to. An item that
// is a column alone, without AS, has the name of the column, and another item
// without AS has no name. A name that AS gives follows types.CheckOutputName,
// which keeps the case of a name in quotes.
func (b queryBinder) selectItems(list []*syntax.SelectItem, sc *scope) (selectItemsResult, error) {
	res := selectItemsResult{aliases: map[string]*Expr{}}
	for _, item := range list {
		if item.Star {
			if len(sc.relations) == 0 {
				return selectItemsResult{}, dberr.New(reasons.InvalidRequest, "a SELECT with no FROM has no columns for '*'")
			}
			rels := sc.relations
			if item.Table != nil {
				r, err := sc.named(objectParts(item.Table))
				if err != nil {
					return selectItemsResult{}, err
				}
				rels = []*relation{r}
			}
			for _, r := range rels {
				for pos, c := range r.columns {
					if r.isHidden(pos) {
						continue
					}
					x, err := sc.read(columnRef{rel: r, pos: pos}, 0, item.At, b.s.ec.optional)
					if err != nil {
						return selectItemsResult{}, err
					}
					res.cols = append(res.cols, c)
					res.colIDs = append(res.colIDs, r.colIdent(pos))
					res.items = append(res.items, x)
				}
			}
			continue
		}
		x, target, deferred, err := b.selectItem(item.Expr, sc, len(res.cols))
		if err != nil {
			return selectItemsResult{}, err
		}
		if deferred != nil {
			res.deferred = append(res.deferred, deferredParam{col: len(res.cols), param: deferred})
		} else {
			b.s.pass.recordExprSyntax(x, item.Expr)
			switch {
			case target:
				// The column gives the type, and the statement checks it.
			case typerule.IsNull(x.typ):
				return selectItemsResult{}, typerule.Mismatch(item.Expr.Pos(), dberr.Sprintf("the item of the SELECT is NULL alone, which has no type; write CAST(NULL AS <type>)"))
			case !x.typ.Complete():
				return selectItemsResult{}, typerule.Mismatch(item.Expr.Pos(), dberr.Sprintf("the value of the parameter does not give its whole type: an empty Array or Map, or a Struct, whose fields have no names, takes its type from a column, and the item of the SELECT has none"))
			}
		}
		var name string
		var nameID dberr.Ident
		if id := selectItemOutputIdent(item); id != nil {
			name = id.Name
			if item.Alias != nil {
				if err := types.CheckOutputName(id.Name, id.Quoted); err != nil {
					return selectItemsResult{}, err
				}
				nameID = dberr.IdentOf(id)
				if res.aliases[name] == nil {
					res.aliases[name] = x
				}
			} else if x.nameID != (dberr.Ident{}) {
				nameID = x.nameID
			} else {
				nameID = dberr.IdentOf(id)
			}
		}
		res.cols = append(res.cols, Column{Name: name, Type: x.typ})
		res.colIDs = append(res.colIDs, nameID)
		res.items = append(res.items, x)
	}
	return res, nil
}

// selectItem checks the expression e of the item of a SELECT that gives the
// column at the index col of the result, in the scope sc. An item that is
// written to a column of a table takes the type of that column, as a value of
// VALUES does: target is then true.
func (b queryBinder) selectItem(e syntax.Expr, sc *scope, col int) (x *Expr, target bool, deferred *syntax.Param, err error) {
	eb := exprBinder(b)
	if sc.level != nil && col < len(sc.level.targets) {
		x, err = eb.compileAs(e, sc, typerule.Expect{T: sc.level.targets[col]})
		return x, true, nil, err
	}
	if p, ok := e.(*syntax.Param); ok {
		if err := b.s.ec.rule.param(p.Pos()); err != nil {
			return nil, false, nil, err
		}
		if sc.level != nil && col == 0 && b.s.ec.inTarget.at == sc.level {
			x, err = eb.compileParam(p, typerule.Expect{T: b.s.ec.inTarget.t, Compare: true})
			return x, false, nil, err
		}
		if !b.s.ec.returning && sc.level != nil {
			// Defer resolution until the binder sees every SELECT part of the
			// query and its LIMIT; a parameter that neither gives a type fails
			// then with TYPE_MISMATCH.
			return &Expr{form: OtherForm{}}, false, p, nil
		}
	}
	x, err = eb.compile(e, sc)
	return x, false, nil, err
}

// objectParts returns the names of n, with the namespace first.
func objectParts(n *syntax.ObjectName) []*syntax.Ident {
	if n.Schema != nil {
		return []*syntax.Ident{n.Schema, n.Name}
	}
	return []*syntax.Ident{n.Name}
}

// MaxOrderItems is the most items that one ORDER BY has, as the user writes
// it: the primary key that completes the order of a page or of a write does
// not count.
const MaxOrderItems = 64

// orderBy checks the items of ORDER BY of a query whose SELECT part is sel.
// An item that is a name alone, and the name of an item of the SELECT with
// AS, sorts by that item. Another item is an expression in the scope of sel.
// An ORDER BY with more than MaxOrderItems items is INVALID_VALUE.
func (b queryBinder) orderBy(order []*syntax.OrderItem, sel selectPart) ([]SortKey, error) {
	if len(order) > MaxOrderItems {
		return nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("ORDER BY has %d items, more than the limit of %d", len(order), MaxOrderItems))
	}
	keys := make([]SortKey, len(order))
	for i, o := range order {
		if l, ok := o.Expr.(*syntax.Literal); ok && l.Kind == syntax.LiteralInt {
			return nil, notBuilt(dberr.Sprintf("this server does not sort by the position of an item of the SELECT"))
		}
		var x *Expr
		if ref, ok := o.Expr.(*syntax.ColumnRef); ok && len(ref.Parts) == 1 && readsName(ref.Parts[0]) {
			x = sel.aliases[ref.Parts[0].Name]
		}
		if x == nil {
			var err error
			if x, err = exprBinder(b).compile(o.Expr, sel.sc); err != nil {
				return nil, err
			}
			b.s.pass.recordExprSyntax(x, o.Expr)
		}
		if !typerule.IsNull(x.typ) && !x.typ.Kind().Ordered() {
			return nil, typerule.Mismatch(o.Expr.Pos(), dberr.Sprintf("ORDER BY takes values of a type with an order, and the expression has the type %s", dberr.IdentOf(x.typ)))
		}
		// NULL is after every value in an ascending order, and before every
		// value in a descending one, unless NULLS says where it is.
		nullsFirst := o.Desc
		switch o.Nulls {
		case syntax.NullsFirst:
			nullsFirst = true
		case syntax.NullsLast:
			nullsFirst = false
		}
		keys[i] = SortKey{Value: x, Desc: o.Desc, NullsFirst: nullsFirst}
	}
	return keys, nil
}

// count checks the expression e of LIMIT. It reads no column, and its type
// is INT64. It returns nil when e is nil. The statement checks its value when
// it runs.
func (b queryBinder) count(e syntax.Expr) (*Expr, error) {
	if e == nil {
		return nil, nil
	}
	x, err := exprBinder(b).compileAs(e, &scope{}, typerule.Expect{T: types.Of(types.Int64)})
	if err != nil {
		return nil, err
	}
	if !typerule.IsNull(x.typ) && x.typ.Kind() != types.Int64 {
		return nil, typerule.Mismatch(e.Pos(), dberr.Sprintf("LIMIT takes INT64, and the expression has the type %s", dberr.IdentOf(x.typ)))
	}
	return x, nil
}
