package bind

import (
	"fmt"
	"reflect"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// A grouped query makes groups of the rows of its FROM for which WHERE
// holds: one group for each set of rows with equal values of the keys of
// GROUP BY, and one group of every row for a query with no GROUP BY. The
// items of its SELECT, HAVING, and ORDER BY then read the row of a group,
// which holds the value of each key, and then the value of each call of an
// aggregate function over the rows of the group. A column of FROM is in that
// row only as a key, and an expression of the row of FROM only in the
// argument of an aggregate function.

// Grouping holds what GROUP BY, HAVING, and the aggregate functions add to
// a query.
type Grouping struct {
	// Keys are the expressions of GROUP BY. They read the row of FROM.
	Keys []*Expr
	// Aggregates are the calls of the aggregate functions in the items of
	// the SELECT, in HAVING, and in ORDER BY. The row of a group holds the
	// value of each after the keys, in their order.
	Aggregates []*Aggregate
	// Having is the condition of HAVING, which reads the row of a group, or
	// nil.
	Having *Expr
	// Fill is FILL of GROUP BY, or nil.
	Fill *Fill
}

// Grouped reports whether the query makes groups of its rows: it has GROUP
// BY or HAVING, or calls an aggregate function.
func (g *Grouping) Grouped() bool {
	return len(g.Keys) > 0 || len(g.Aggregates) > 0 || g.Having != nil
}

// grouping is what the scope of the clauses of a grouped query after GROUP
// BY reads: the keys of the groups, and the aggregates.
type grouping struct {
	// query is the query, which takes each aggregate that the clauses call.
	query *Query
	// rows is the scope of the row of FROM, in which the keys and the
	// arguments of the aggregates read.
	rows *scope
	// keys holds the expressions of GROUP BY, as the statement writes them,
	// with the expression of the item of the SELECT in place of its name.
	keys []syntax.Expr
	// aliases holds the name of the item of the SELECT that each key of
	// GROUP BY is, or "" for a key that the statement writes as an
	// expression.
	aliases []string
}

// bindGroup binds GROUP BY, FILL, and HAVING of s, after FROM and WHERE,
// and before the items of the SELECT. sc is the scope of the query, and out
// the query so far. It returns the scope of the clauses after it: the items
// of the SELECT, and ORDER BY. A query with GROUP BY, with HAVING, or with
// an item that calls an aggregate function is grouped: the scope of those
// clauses reads the row of a group.
//
// A key of GROUP BY that is a name alone, which names no column of FROM or
// of the queries that enclose it, is the item of the SELECT with that name
// after AS: the key is the expression of the item, and the name reads the
// key in the clauses after GROUP BY. Two items with the name fail with
// INVALID_REQUEST.
func (b binder) bindGroup(s *syntax.Select, sc *scope, out *Query) (*scope, error) {
	aggregates := slices.ContainsFunc(s.Items, func(item *syntax.SelectItem) bool {
		return item.Expr != nil && callsAggregate(item.Expr)
	})
	if len(s.GroupBy) == 0 && s.Having == nil && !aggregates {
		return sc, nil
	}
	g := &grouping{query: out, rows: sc, keys: slices.Clone(s.GroupBy), aliases: make([]string, len(s.GroupBy))}
	for i, e := range s.GroupBy {
		if l, ok := e.(*syntax.Literal); ok && l.Kind == syntax.LiteralInt {
			return nil, notBuilt("this server does not group by the position of an item of the SELECT")
		}
		if ref, ok := e.(*syntax.ColumnRef); ok && len(ref.Parts) == 1 && !sc.names(ref.Parts[0].Name) {
			item, err := aliasedItem(s.Items, ref.Parts[0])
			if err != nil {
				return nil, err
			}
			if item != nil {
				g.keys[i], g.aliases[i] = item.Expr, ref.Parts[0].Name
			}
		}
		x, err := b.compile(g.keys[i], sc)
		if err != nil {
			return nil, err
		}
		out.Keys = append(out.Keys, x)
	}
	if s.Fill != nil {
		var err error
		if out.Fill, err = b.bindFill(s.Fill, g, sc); err != nil {
			return nil, err
		}
	}
	grouped := *sc
	grouped.group = g
	if s.Having != nil {
		var err error
		if out.Having, err = b.condition(s.Having, &grouped, "HAVING"); err != nil {
			return nil, err
		}
	}
	return &grouped, nil
}

// names reports whether the name alone names a column or a LINK of the
// level of s, or of a level that encloses it.
func (s *scope) names(name string) bool {
	for ; s != nil; s = s.parent {
		if len(s.members[name]) > 0 {
			return true
		}
	}
	return false
}

// aliasedItem returns the item of items whose name after AS is the name
// of id, or nil when no item has it. Two items with it fail with
// INVALID_REQUEST.
func aliasedItem(items []*syntax.SelectItem, id *syntax.Ident) (*syntax.SelectItem, error) {
	var found *syntax.SelectItem
	for _, item := range items {
		if item.Alias == nil || item.Alias.Name != id.Name || !readsName(id) {
			continue
		}
		if found != nil {
			//msgcheck:allow the name is a name in the text of the statement, which the rule allows, and the offset is a number
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the key %s of GROUP BY at the offset %d is the name of two items of the SELECT; give them different names", id.Name, id.At))
		}
		found = item
	}
	return found, nil
}

// key returns the expression that reads the key of GROUP BY that is the
// expression e, as the statement writes it, from the row of a group. It
// returns nil when g is nil, or no key is e. The name of an item of the
// SELECT that is a key reads the key. A key that is a column alone is no
// expression here: column finds it, by the column that its name
// reads.
func (g *grouping) key(e syntax.Expr) *Expr {
	if g == nil {
		return nil
	}
	if x := g.written(e); x != nil {
		return x
	}
	if ref, ok := e.(*syntax.ColumnRef); ok && len(ref.Parts) == 1 {
		return g.aliased(ref.Parts[0])
	}
	return nil
}

// written returns the expression that reads the key of GROUP BY that the
// statement writes as the expression e, or nil.
func (g *grouping) written(e syntax.Expr) *Expr {
	for i, k := range g.keys {
		if _, isLocal := g.query.Keys[i].LocalSlot(); !isLocal && sameSyntax(reflect.ValueOf(k), reflect.ValueOf(e)) {
			key := g.query.Keys[i]
			return column(i, 0, key.name, key.typ)
		}
	}
	return nil
}

// aliased returns the expression that reads the key of GROUP BY that is the
// item of the SELECT with the name id, or nil.
func (g *grouping) aliased(id *syntax.Ident) *Expr {
	for i, name := range g.aliases {
		if name != "" && name == id.Name && readsName(id) {
			return column(i, 0, name, g.query.Keys[i].typ)
		}
	}
	return nil
}

// prefix returns the expression that reads the key of GROUP BY that the
// first names of ref write, as key does, and the names after it: the
// fields of the key, or the columns that a path from the key reads. It
// returns nil when g is nil, or no key is such names. A first name that
// names a relation of FROM, or of a query that encloses it, names the
// relation, and not the item of the SELECT with that name.
func (g *grouping) prefix(ref *syntax.ColumnRef) (*Expr, []*syntax.Ident) {
	if g == nil {
		return nil, nil
	}
	for n := len(ref.Parts) - 1; n >= 1; n-- {
		if x := g.written(&syntax.ColumnRef{Parts: ref.Parts[:n]}); x != nil {
			return x, ref.Parts[n:]
		}
	}
	if len(ref.Parts) > 1 && !g.rows.qualifies(ref.Parts) {
		if x := g.aliased(ref.Parts[0]); x != nil {
			return x, ref.Parts[1:]
		}
	}
	return nil, nil
}

// qualifies reports whether the first one or two names of parts, in front
// of a column, name a relation of the level of s, or of a level that
// encloses it.
func (s *scope) qualifies(parts []*syntax.Ident) bool {
	for ; s != nil; s = s.parent {
		for n := 1; n <= 2 && n < len(parts); n++ {
			if s.matchesQualifier(parts[:n]) {
				return true
			}
		}
	}
	return false
}

// column returns the expression that reads the column c of the row of FROM
// from the row of a group: the key that is c alone. level is the number of
// the query levels between the expression and the grouped query, as in
// columnRef.expr. A column that is no key fails with INVALID_REQUEST at the
// offset at.
func (g *grouping) column(c columnRef, level, at int) (*Expr, error) {
	col := c.rel.columns[c.pos]
	for i, k := range g.query.Keys {
		if slot, ok := k.LocalSlot(); ok && slot == c.rel.offset+c.pos {
			x := column(i, 0, col.Name, k.typ)
			if level > 0 {
				x = outerColumn(level, i, col.Name, k.typ)
			}
			return x, nil
		}
	}
	//msgcheck:allow the names are names in the text of the statement, which the rule allows, and the offset is a number
	return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s.%s at the offset %d is not in GROUP BY, and not in the argument of an aggregate function; a grouped query reads a column only there", c.rel.name, col.Name, at))
}

// callsAggregate reports whether the expression e calls an aggregate
// function outside its subqueries. A call in a subquery is a call of the
// subquery.
func callsAggregate(e syntax.Expr) bool {
	found := false
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if found {
			return
		}
		// The other kinds are the values of the nodes, which hold no node.
		//exhaustive:ignore
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			switch n := v.Interface().(type) {
			case *syntax.Query:
				return
			case *syntax.Call:
				f, ok := functions.Lookup(lowerASCII(n.Name.Name))
				found = ok && f.Kind() == functions.KindAggregate
			}
			walk(v.Elem())
		case reflect.Struct:
			for i := range v.NumField() {
				walk(v.Field(i))
			}
		case reflect.Slice:
			for i := range v.Len() {
				walk(v.Index(i))
			}
		default:
		}
	}
	walk(reflect.ValueOf(e))
	return found
}

// sameSyntax reports whether a and b are the same part of the syntax of a
// statement at two places: the same nodes, with the same operators, names,
// and literals, at any offsets and levels of nesting. A name in quotes is
// the name without them when both read the same names: a name with
// uppercase letters in quotes is not the same name without quotes. The
// name of a function does not depend on case, and two occurrences of a
// parameter are the same parameter.
func sameSyntax(a, b reflect.Value) bool {
	if a.Kind() != b.Kind() {
		return false
	}
	// The other kinds are the values of the nodes, which Equal compares.
	//exhaustive:ignore
	switch a.Kind() {
	case reflect.Interface, reflect.Pointer:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() == b.IsNil()
		}
		if a.Elem().Type() != b.Elem().Type() {
			return false
		}
		switch na := a.Interface().(type) {
		case *syntax.Ident:
			nb := b.Interface().(*syntax.Ident)
			return na.Name == nb.Name && readsName(na) == readsName(nb)
		case *syntax.Param:
			// Each occurrence of a parameter has its own index.
			return na.Name == b.Interface().(*syntax.Param).Name
		case *syntax.Call:
			nb := b.Interface().(*syntax.Call)
			return lowerASCII(na.Name.Name) == lowerASCII(nb.Name.Name) && na.Star == nb.Star && na.Distinct == nb.Distinct &&
				sameSyntax(reflect.ValueOf(na.Args), reflect.ValueOf(nb.Args)) &&
				sameSyntax(reflect.ValueOf(na.Filter), reflect.ValueOf(nb.Filter))
		}
		return sameSyntax(a.Elem(), b.Elem())
	case reflect.Struct:
		for i := range a.NumField() {
			// At is the offset of a node, and Depth its level of nesting.
			if name := a.Type().Field(i).Name; name != "At" && name != "Depth" && !sameSyntax(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true
	case reflect.Slice:
		if a.Len() != b.Len() {
			return false
		}
		for i := range a.Len() {
			if !sameSyntax(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	default:
		return a.Equal(b)
	}
}
