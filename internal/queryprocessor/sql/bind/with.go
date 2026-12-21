package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A query of WITH is a named query, which the FROM of the query that has
// the WITH, and of the queries inside it, reads as a table. Each item of
// FROM that names it runs the query again, as an item that names a table
// reads the table again: the query keeps no rows between two runs. So a
// query of WITH holds no rows of its own in the working memory, and an item
// of a join reads it once for each row of the items before the item.
//
// The query is a subquery of the statement: one, whatever the number of
// the items that name it, and none when no item names it. So EXPLAIN shows
// each table that the query reads once, at its place in the text, and shows
// nothing of a query of WITH that the statement does not read. The query
// binds once, as a subquery of the query that has the WITH, before the FROM
// of that query: it reads the columns of the queries that enclose that
// query, and not the columns of its FROM. It reads the queries of WITH
// before it in the same WITH, and not itself or the queries after it.
//
// A query of WITH binds where the WITH is, whether an item names it or not.
// So its parameters, its OPTIONAL items, the targets of a CROSS TENANT
// query that it reads, and the nominal types and the links that it uses
// belong to the statement once. Its subquery and the subqueries and the
// paths inside it run only where an item of FROM names it: a gate of the
// subquery is each such item, and the statement drops each subquery and
// path that no place runs when it ends. The query reads the levels that
// enclose the WITH through a shadow of each of them: a scope with the
// relations of the level, and a level of its own, which records what the
// query reads outside itself. An item that names the query adds those
// reads to the levels, so the levels read nothing for a query that no item
// names.

// withDef is a query of WITH.
type withDef struct {
	name *syntax.Ident
	// view is the scope in which the query binds: a scope at the place of
	// the query level that has the WITH, with no relation, whose level holds
	// the queries of WITH before this one, and whose parents are the
	// shadows of the levels that enclose that level.
	view *scope
	// sq is the query as a subquery of the statement. Its gates are the
	// items of FROM that name it.
	sq *BoundSubquery
}

// WithRef is the source of an item of FROM that names a query of WITH.
type WithRef struct {
	// Query is the query of WITH, as a subquery of the statement. The items
	// that name one query of WITH share it.
	Query *BoundSubquery
	// Up is the number of the query levels between the level of the item
	// and the level that has the WITH: 0 when the item is in the FROM of
	// that level. The query reads the rows of the levels that enclose that
	// level.
	Up int
}

func (*WithRef) source() {}

// bindWith binds the queries of WITH of q, whose names the FROM of q and of
// the queries inside it can read. sc is the scope of the level of q, with
// no relation. Two queries of one WITH with one name fail with
// INVALID_REQUEST.
func (b queryBinder) bindWith(q *syntax.Query, sc *scope) error {
	for i, cte := range q.With {
		for _, before := range sc.level.with {
			if before.name.Name == cte.Name.Name {
				return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the name %s at the offset %d names two queries of WITH; give one of them another name", dberr.IdentOf(cte.Name), cte.Name.At))
			}
		}
		def := &withDef{
			name: cte.Name,
			view: &scope{parent: shadow(sc.parent), level: &level{with: sc.level.with[:i:i]}},
		}
		var err error
		if def.sq, err = b.bindSubquery(cte.Query, def.view, types.Type{}); err != nil {
			return err
		}
		sc.level.with = append(sc.level.with, def)
	}
	return nil
}

// shadow returns the shadow of the scope sc and of the scopes that enclose
// it: scopes with their relations, whose levels record what a query of
// WITH reads outside itself apart from the levels of sc. It returns sc for
// nil and for the zero scope, which have no level.
func shadow(sc *scope) *scope {
	if sc == nil || sc.level == nil {
		return sc
	}
	s, lv := *sc, *sc.level
	lv.outer, lv.slots, lv.opaque = Deps{}, nil, false
	s.level, s.parent = &lv, shadow(sc.parent)
	return &s
}

// withQuery binds the item name of FROM when it names a query of WITH: it
// adds the relation of the query to the scope sc, and returns the source of
// its rows. ok is false when name names no query of WITH, and then the item
// is a table. A name with a namespace names a table. A name names the query
// of WITH of the nearest level that has one of the name, before a table.
func (b queryBinder) withQuery(name *syntax.TableName, sc *scope) (src Source, ok bool, err error) {
	if name.Name.Schema != nil {
		return nil, false, nil
	}
	def, up, home := lookupWith(name.Name.Name.Name, sc)
	if def == nil {
		return nil, false, nil
	}
	b.s.pass.runs(def.sq, b.s.ec)
	// The level that has the WITH, and the levels that enclose it, read
	// what the query reads of them. The levels between the item and the
	// level of the WITH read what the query reads outside that level,
	// which is outside them too.
	for v, s := def.view, home; v != nil && v.level != nil; v, s = v.parent, s.parent {
		s.level.outer = s.level.outer.and(v.level.outer)
		s.level.mergeOuter(v.level)
	}
	if !def.view.level.outer.None() {
		for s, n := sc, up; n > 0; s, n = s.parent, n-1 {
			s.level.outer.Outer = true
		}
	}
	columns := def.sq.Query.Columns
	nameID := dberr.IdentOf(def.name)
	if name.Alias != nil {
		nameID = dberr.IdentOf(name.Alias)
	}
	r := &relation{
		name:       opt.Some(nameID),
		columns:    append([]Column(nil), columns...),
		colIDs:     append([]dberr.Ident(nil), def.sq.Query.colIDs...),
		qualifiers: []qualifier{{name: nameID.String()}},
		at:         name.Pos(),
	}
	if err := sc.add(r, name.Pos()); err != nil {
		return nil, false, err
	}
	return &WithRef{Query: def.sq, Up: up}, true, nil
}

// lookupWith returns the query of WITH that the name names in the scope sc,
// the number of the levels between sc and the level that has it, and the
// scope of that level. It returns nil when no level has a query of the
// name.
func lookupWith(name string, sc *scope) (*withDef, int, *scope) {
	for up, s := 0, sc; s != nil && s.level != nil; up, s = up+1, s.parent {
		for _, def := range s.level.with {
			if def.name.Name == name {
				return def, up, s
			}
		}
	}
	return nil, 0, nil
}
