package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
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
// binds as a subquery of the query that has the WITH, before the FROM of
// that query: it reads the columns of the queries that enclose that query,
// and not the columns of its FROM. It reads the queries of WITH before it
// in the same WITH, and not itself or the queries after it.

// withDef is a query of WITH.
type withDef struct {
	name  *syntax.Ident
	query *syntax.Query
	// view is the scope in which the query binds: a scope at the place of
	// the query level that has the WITH, with no relation, whose level holds
	// the queries of WITH before this one.
	view *scope
	// columns are the columns of the result of the query.
	columns []Column
	// outer is what the query reads outside the level that has the WITH,
	// as the Deps of an expression of that level.
	outer Deps
	// sq is the query as a subquery of the statement, or nil until an item
	// of FROM names it.
	sq *Subquery
	// optional is the OPTIONAL item at the place of the WITH, as
	// binder.optional: a parameter of the query belongs to the item of its
	// place in the text, wherever an item of FROM names the query.
	optional int
}

// WithRef is the source of an item of FROM that names a query of WITH.
type WithRef struct {
	// Query is the query of WITH, as a subquery of the statement. The items
	// that name one query of WITH share it.
	Query *Subquery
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
//
// The bind here checks each query, and gives its columns. A query binds
// again, as a subquery of the statement, at the first item of FROM that
// names it, so that a query that no item names adds no subquery.
func (b *binder) bindWith(q *syntax.Query, sc *scope) error {
	for i, cte := range q.With {
		for _, before := range sc.level.with {
			if before.name.Name == cte.Name.Name {
				//msgcheck:allow the name is a name in the text of the statement, which the rule allows, and the offset is a number
				return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the name %s at the offset %d names two queries of WITH; give one of them another name", cte.Name.Name, cte.Name.At))
			}
		}
		def := &withDef{
			name:     cte.Name,
			query:    cte.Query,
			view:     &scope{parent: sc.parent, level: &level{with: sc.level.with[:i:i]}},
			optional: b.optional,
		}
		subqueries, paths, usedTypes, usedLinks, volatile := len(b.subqueries), len(b.paths), len(b.usedTypes), len(b.usedLinks), b.volatile
		sq, err := b.subquery(cte.Query, def.view)
		b.subqueries, b.paths, b.usedTypes, b.usedLinks, b.volatile = b.subqueries[:subqueries], b.paths[:paths], b.usedTypes[:usedTypes], b.usedLinks[:usedLinks], volatile
		forget(def.view, subqueries)
		if err != nil {
			return err
		}
		def.columns, def.outer = sq.Query.Columns, def.view.level.outer
		sc.level.outer = sc.level.outer.and(def.outer)
		sc.level.mergeOuter(def.view.level)
		sc.level.with = append(sc.level.with, def)
	}
	return nil
}

// withQuery binds the item name of FROM when it names a query of WITH: it
// adds the relation of the query to the scope sc, and returns the source of
// its rows. ok is false when name names no query of WITH, and then the item
// is a table. A name with a namespace names a table. A name names the query
// of WITH of the nearest level that has one of the name, before a table.
func (b *binder) withQuery(name *syntax.TableName, sc *scope) (src Source, ok bool, err error) {
	if name.Name.Schema != nil {
		return nil, false, nil
	}
	def, up := lookupWith(name.Name.Name.Name, sc)
	if def == nil {
		return nil, false, nil
	}
	ref := b.gate()
	if def.sq == nil {
		optional := b.optional
		b.optional = def.optional
		def.sq, err = b.subquery(def.query, def.view)
		b.optional = optional
		if err != nil {
			return nil, false, err
		}
		def.sq.gates = nil
	} else if def.sq.Volatile {
		// The query runs again for this item, so the queries that hold the
		// item are Volatile too.
		b.volatile++
	}
	// The levels between the item and the level of the WITH read what the
	// query reads outside that level, which is outside them too.
	if !def.outer.None() {
		for s, n := sc, up; n > 0; s, n = s.parent, n-1 {
			s.level.outer.Outer = true
		}
	}
	def.sq.gates = append(def.sq.gates, ref)
	r := &relation{name: def.name.Name, columns: append([]Column(nil), def.columns...), at: name.Pos()}
	if name.Alias != nil {
		r.name = name.Alias.Name
	}
	r.qualifiers = []qualifier{{name: r.name}}
	if err := sc.add(r, name.Pos()); err != nil {
		return nil, false, err
	}
	return &WithRef{Query: def.sq, Up: up}, true, nil
}

// forget drops the subquery of each query of WITH that the scope sc can
// name whose subquery has an Index from n on: the check of a query of WITH
// binds the queries that it names, and then drops the subqueries from n on.
func forget(sc *scope, n int) {
	for s := sc; s != nil && s.level != nil; s = s.parent {
		for _, def := range s.level.with {
			if def.sq != nil && def.sq.Index >= n {
				def.sq = nil
			}
		}
	}
}

// lookupWith returns the query of WITH that the name names in the scope sc,
// and the number of the levels between sc and the level that has it. It
// returns nil when no level has a query of the name.
func lookupWith(name string, sc *scope) (*withDef, int) {
	for up, s := 0, sc; s != nil && s.level != nil; up, s = up+1, s.parent {
		for _, def := range s.level.with {
			if def.name.Name == name {
				return def, up
			}
		}
	}
	return nil, 0
}
