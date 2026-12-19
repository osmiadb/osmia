package syntax

import "strings"

// SameExpr reports whether a and b are the same expression syntax at two
// places: the same node shapes, operators, names, and literals, ignoring byte
// offsets, nesting depths, and parameter occurrence indices. An unquoted
// identifier equals another only when both have the same text and the same
// ability to read names without uppercase letters. Function names compare
// without regard to ASCII case.
func SameExpr(a, b Expr) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	switch na := a.(type) {
	case *Literal:
		nb, ok := b.(*Literal)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return na.Kind == nb.Kind && na.Text == nb.Text
	case *TypedLiteral:
		nb, ok := b.(*TypedLiteral)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return na.Type == nb.Type && na.Text == nb.Text
	case *Param:
		nb, ok := b.(*Param)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return na.Name == nb.Name
	case *ColumnRef:
		nb, ok := b.(*ColumnRef)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return sameSlice(na.Parts, nb.Parts, sameIdent)
	case *Unary:
		nb, ok := b.(*Unary)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return na.Op == nb.Op && SameExpr(na.X, nb.X)
	case *Binary:
		nb, ok := b.(*Binary)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return na.Op == nb.Op && SameExpr(na.L, nb.L) && SameExpr(na.R, nb.R)
	case *Chain:
		nb, ok := b.(*Chain)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return na.Op == nb.Op && sameSlice(na.Terms, nb.Terms, SameExpr)
	case *Fold:
		nb, ok := b.(*Fold)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return SameExpr(na.First, nb.First) && sameSlice(na.Steps, nb.Steps, sameStep)
	case *IsNull:
		nb, ok := b.(*IsNull)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return na.Not == nb.Not && SameExpr(na.X, nb.X)
	case *Between:
		nb, ok := b.(*Between)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return na.Not == nb.Not && SameExpr(na.X, nb.X) && SameExpr(na.Low, nb.Low) && SameExpr(na.High, nb.High)
	case *In:
		nb, ok := b.(*In)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return na.Not == nb.Not && SameExpr(na.X, nb.X) && sameSlice(na.List, nb.List, SameExpr) && sameQuery(na.Query, nb.Query)
	case *Tuple:
		nb, ok := b.(*Tuple)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return sameSlice(na.Elems, nb.Elems, SameExpr)
	case *Like:
		nb, ok := b.(*Like)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return na.Not == nb.Not && SameExpr(na.X, nb.X) && SameExpr(na.Pattern, nb.Pattern) && SameExpr(na.Escape, nb.Escape)
	case *Case:
		nb, ok := b.(*Case)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return SameExpr(na.Operand, nb.Operand) && sameSlice(na.Whens, nb.Whens, sameWhen) && SameExpr(na.Else, nb.Else)
	case *Cast:
		nb, ok := b.(*Cast)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return SameExpr(na.X, nb.X) && sameType(na.Type, nb.Type)
	case *Call:
		nb, ok := b.(*Call)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		if na.Name == nil || nb.Name == nil {
			return false
		}
		return upperASCII(na.Name.Name) == upperASCII(nb.Name.Name) &&
			na.Star == nb.Star && na.Distinct == nb.Distinct &&
			sameSlice(na.Args, nb.Args, SameExpr) && SameExpr(na.Filter, nb.Filter)
	case *Optional:
		nb, ok := b.(*Optional)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return SameExpr(na.Cond, nb.Cond)
	case *Exists:
		nb, ok := b.(*Exists)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return sameQuery(na.Query, nb.Query)
	case *Subquery:
		nb, ok := b.(*Subquery)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return sameQuery(na.Query, nb.Query)
	case *ArrayLit:
		nb, ok := b.(*ArrayLit)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return sameSlice(na.Elems, nb.Elems, SameExpr)
	case *ArrayQuery:
		nb, ok := b.(*ArrayQuery)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return sameQuery(na.Query, nb.Query)
	case *StructLit:
		nb, ok := b.(*StructLit)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return sameSlice(na.Fields, nb.Fields, sameStructField)
	case *MapLit:
		nb, ok := b.(*MapLit)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return sameSlice(na.Keys, nb.Keys, SameExpr) && sameSlice(na.Values, nb.Values, SameExpr)
	}
	return false
}

func sameSlice[T any](a, b []T, eq func(T, T) bool) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !eq(a[i], b[i]) {
			return false
		}
	}
	return true
}

func readsIdentName(id *Ident) bool {
	return id.Quoted || !strings.ContainsFunc(id.Name, func(r rune) bool { return 'A' <= r && r <= 'Z' })
}

func sameIdent(a, b *Ident) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Name == b.Name && readsIdentName(a) == readsIdentName(b)
}

func sameObjectName(a, b *ObjectName) bool {
	if a == nil || b == nil {
		return a == b
	}
	return sameIdent(a.Schema, b.Schema) && sameIdent(a.Name, b.Name)
}

func sameLiteral(a, b *Literal) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Kind == b.Kind && a.Text == b.Text
}

func sameStep(a, b Step) bool {
	return a.Op == b.Op && SameExpr(a.Y, b.Y) && sameIdent(a.Name, b.Name) && sameSlice(a.Project, b.Project, sameProjectItem)
}

func sameProjectItem(a, b *ProjectItem) bool {
	if a == nil || b == nil {
		return a == b
	}
	return sameSlice(a.Parts, b.Parts, sameIdent) && sameSlice(a.Items, b.Items, sameProjectItem) && sameIdent(a.Alias, b.Alias)
}

func sameWhen(a, b *When) bool {
	if a == nil || b == nil {
		return a == b
	}
	return SameExpr(a.Cond, b.Cond) && SameExpr(a.Then, b.Then)
}

func sameStructField(a, b *StructField) bool {
	if a == nil || b == nil {
		return a == b
	}
	return SameExpr(a.X, b.X) && sameIdent(a.Name, b.Name)
}

func sameType(a, b *Type) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Kind == b.Kind &&
		sameLiteral(a.Precision, b.Precision) && sameLiteral(a.Scale, b.Scale) &&
		sameType(a.Elem, b.Elem) && sameType(a.Key, b.Key) &&
		sameSlice(a.Fields, b.Fields, sameTypeField) &&
		sameObjectName(a.Name, b.Name)
}

func sameTypeField(a, b *TypeField) bool {
	if a == nil || b == nil {
		return a == b
	}
	return sameIdent(a.Name, b.Name) && sameType(a.Type, b.Type)
}

func sameQuery(a, b *Query) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.CrossTenant == b.CrossTenant &&
		a.ExcludingFenced == b.ExcludingFenced &&
		sameSlice(a.With, b.With, sameCTE) &&
		sameSlice(a.Selects, b.Selects, sameSelect) &&
		sameSlice(a.Unions, b.Unions, func(x, y Union) bool { return x.All == y.All }) &&
		sameSlice(a.OrderBy, b.OrderBy, sameOrderItem) &&
		sameOrderSwitch(a.OrderSwitch, b.OrderSwitch) &&
		SameExpr(a.Limit, b.Limit)
}

func sameCTE(a, b *CTE) bool {
	if a == nil || b == nil {
		return a == b
	}
	return sameIdent(a.Name, b.Name) && sameQuery(a.Query, b.Query)
}

func sameSelect(a, b *Select) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Distinct == b.Distinct &&
		sameSlice(a.Items, b.Items, sameSelectItem) &&
		sameFrom(a.From, b.From) &&
		SameExpr(a.Where, b.Where) &&
		sameSlice(a.GroupBy, b.GroupBy, SameExpr) &&
		sameFill(a.Fill, b.Fill) &&
		SameExpr(a.Having, b.Having)
}

func sameFill(a, b *Fill) bool {
	if a == nil || b == nil {
		return a == b
	}
	return SameExpr(a.From, b.From) && SameExpr(a.To, b.To) && SameExpr(a.Step, b.Step) && SameExpr(a.TimeZone, b.TimeZone)
}

func sameSelectItem(a, b *SelectItem) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Star == b.Star && sameObjectName(a.Table, b.Table) && SameExpr(a.Expr, b.Expr) && sameIdent(a.Alias, b.Alias)
}

func sameFrom(a, b *From) bool {
	if a == nil || b == nil {
		return a == b
	}
	return sameTableRef(a.First, b.First) && sameTableFunc(a.Unnest, b.Unnest)
}

func sameTableRef(a, b TableRef) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	switch na := a.(type) {
	case *TableName:
		nb, ok := b.(*TableName)
		if !ok || na == nil || nb == nil {
			return ok && na == nb
		}
		return sameObjectName(na.Name, nb.Name) && sameIdent(na.Alias, nb.Alias)
	case *TableFunc:
		nb, ok := b.(*TableFunc)
		return ok && sameTableFunc(na, nb)
	}
	return false
}

func sameTableFunc(a, b *TableFunc) bool {
	if a == nil || b == nil {
		return a == b
	}
	return sameIdent(a.Name, b.Name) &&
		sameSlice(a.Args, b.Args, SameExpr) &&
		sameIdent(a.Alias, b.Alias) &&
		sameSlice(a.Columns, b.Columns, sameTableFuncColumn)
}

func sameTableFuncColumn(a, b *TableFuncColumn) bool {
	if a == nil || b == nil {
		return a == b
	}
	return sameIdent(a.Name, b.Name) && sameType(a.Type, b.Type)
}

func sameOrderItem(a, b *OrderItem) bool {
	if a == nil || b == nil {
		return a == b
	}
	return SameExpr(a.Expr, b.Expr) && a.Desc == b.Desc && a.Nulls == b.Nulls
}

func sameOrderSwitch(a, b *OrderSwitch) bool {
	if a == nil || b == nil {
		return a == b
	}
	return SameExpr(a.Param, b.Param) && sameLiteral(a.Default, b.Default) && sameSlice(a.Branches, b.Branches, sameOrderWhen)
}

func sameOrderWhen(a, b *OrderWhen) bool {
	if a == nil || b == nil {
		return a == b
	}
	return sameLiteral(a.Label, b.Label) && sameSlice(a.OrderBy, b.OrderBy, sameOrderItem)
}
