package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A query level is one query: the query of the statement, or a subquery.
// Its row holds the columns of the items of its FROM, in the order of the
// items, and a slot is the position of a column in that row. A scope holds
// the names of one level, and the scope of the level that encloses it. A
// name is a column of the nearest level that has it.

// relation is an item of FROM as the expressions name it: a table, or
// another source of rows with named columns. A kind of item builds its
// relation, and adds it to the scope with add: resolve reads only the
// relation.
type relation struct {
	// name is the name of the relation in an error: the name that AS gives,
	// or else the name of the table without its namespace.
	name string
	// qualifiers are the names that refer to the relation in front of the
	// name of a column: the name that AS gives, or else the name of the
	// table, and the name with the namespace.
	qualifiers []qualifier
	// columns are the columns of the relation, in their order. keys holds,
	// for each column, the object ID of the table whose primary key of one
	// column the column holds as it is, or 0. It is nil when no column
	// does.
	columns []Column
	keys    []uint64
	// reads holds the columns of the table of the relation that the
	// statement reads, or is nil for another relation.
	reads *ColumnSet
	// item is the index of the relation in the items of FROM of its level,
	// and offset the slot of its first column. put sets them.
	item, offset int
	// at is the offset of the read of the relation in the text of the
	// statement: of its item of FROM, or 0 for the table of an INSERT, an
	// UPDATE, or a DELETE. link is the name of a table with its namespace,
	// or of a query of WITH, whose link columns begin paths, and empty for
	// another relation.
	at   int
	link string
	// tenant is the position of the tenant column plus 1, in a table whose
	// rows the statement reads of every tenant, and 0 otherwise. The values
	// of its columns that name rows then have the tenant ID of their row.
	tenant int
	// positions holds the position of each column by its name. put sets it.
	positions map[string]int
}

// qualifier is a name that refers to a relation in front of the name of a
// column: the name of a table with its namespace, or a name alone, with an
// empty namespace.
type qualifier struct{ schema, name string }

// columnRef is a column of a relation: the column at pos of rel.
type columnRef struct {
	rel *relation
	pos int
}

// expr returns the expression that reads the column c from the row of the
// query level that is level levels out. 0 is the level of the expression.
// A column that names a row of a table whose rows the statement reads of
// every tenant gives its value the tenant ID of the row.
func (c columnRef) expr(level int) *Expr {
	col, key := c.rel.columns[c.pos], c.rel.keyOf(c.pos)
	read := func(pos int) *Expr {
		c.rel.reads.add(pos)
		if level > 0 {
			return outerColumn(level, c.rel.offset+pos, col.Name, col.Type, key)
		}
		return column(c.rel.offset+pos, c.rel.item, col.Name, col.Type, key)
	}
	x := read(c.pos)
	x.from = c.rel.originOf(c.pos)
	if _, link := refOf(col.Type); c.rel.tenant > 0 && (link || key != 0) {
		inTenant(x, read(c.rel.tenant-1), c.rel.name)
	}
	return x
}

// keyOf returns the object ID of the table whose primary key the column at
// pos of r holds as it is, or 0.
func (r *relation) keyOf(pos int) uint64 {
	if r.keys == nil {
		return 0
	}
	return r.keys[pos]
}

// level is what the scopes of one query level share. A query with several
// SELECT parts has a scope for the FROM of each part, and one level.
type level struct {
	// outer is what the query of the level reads from the levels that
	// enclose it, as the Deps of an expression of the level that holds the
	// query. resolve fills it.
	outer Deps
	// with holds the queries of WITH that the FROM of the level can name.
	with []*withDef
	// targets holds the type of the column to which each item of the
	// SELECT parts of the level is written, in the order of the items: the
	// columns of INSERT ... SELECT. It is nil for another query.
	targets []types.Type
	// reads holds the slots of the level that its expressions read, when
	// the binder needs to know them, and is nil otherwise.
	reads map[int]bool
	// items is the number of the items of FROM of the query of the level,
	// of its SELECT with the most: each is a level of nesting around
	// everything that the query holds.
	items int
}

// scope holds the columns that the expressions of a query level can read:
// the columns of the relations of its FROM, and through parent the columns
// of the levels that enclose it. The zero scope has no column, and is the
// scope of an expression outside every query.
type scope struct {
	// parent is the scope of the query level that encloses this one, or
	// nil.
	parent *scope
	// level is the level of the scope. It is nil in the zero scope.
	level *level
	// relations are the relations of the level, in the order of FROM, and
	// width is the number of their columns: the slots of the row.
	relations []*relation
	width     int
	// columns holds the columns of the relations by name: the first two
	// columns of each name, which decide whether the name alone is one
	// column. qualified holds the relations by qualifier.
	columns   map[string][]columnRef
	qualified map[qualifier]*relation
	// group is the grouping of the clauses of a grouped query after GROUP
	// BY, which read the row of a group, and nil in another scope.
	group *grouping
}

// newScope returns the scope of a new query level inside the level of
// parent, with no relation. parent is nil for the query of a statement.
func newScope(parent *scope) *scope {
	return &scope{parent: parent, level: &level{}}
}

// sibling returns a scope of the query level of s with no relation: the
// scope of the FROM of another SELECT part of the query.
func (s *scope) sibling() *scope {
	return &scope{parent: s.parent, level: s.level}
}

// resultScope returns a scope of the query level of s whose one relation
// holds the columns cols of the rows of a result, in their order: the
// expressions of the scope read a row of the result. A column with no name
// has no name to read it by.
func (s *scope) resultScope(cols []Column) *scope {
	out := s.sibling()
	out.put(&relation{name: "the result", columns: cols})
	return out
}

// add adds the relation r of the item of FROM at the offset at of the
// statement after the relations of s, as put does. A name alone that refers
// to r, and to a relation of s too, fails with INVALID_REQUEST: the name in
// front of a column would name both.
func (s *scope) add(r *relation, at int) error {
	for _, q := range r.qualifiers {
		if q.schema == "" && s.qualified[q] != nil {
			//msgcheck:allow the name is a name in the text of the statement, which the rule allows, and the offset is a number
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the name %s at the offset %d names two items of FROM; give one of them another name with AS", q.name, at))
		}
	}
	s.put(r)
	return nil
}

// put adds the relation r after the relations of s, and gives it the next
// slots of the row.
func (s *scope) put(r *relation) {
	if s.columns == nil {
		s.columns, s.qualified = map[string][]columnRef{}, map[qualifier]*relation{}
	}
	r.item, r.offset = len(s.relations), s.width
	s.relations = append(s.relations, r)
	s.width += len(r.columns)
	for _, q := range r.qualifiers {
		s.qualified[q] = r
	}
	r.positions = make(map[string]int, len(r.columns))
	for pos, c := range r.columns {
		r.positions[c.Name] = pos
		if len(s.columns[c.Name]) < 2 {
			s.columns[c.Name] = append(s.columns[c.Name], columnRef{rel: r, pos: pos})
		}
	}
}

// resolve returns the expression that reads the column that ref names, and
// the names after the column: the fields that ref reads from it. The column
// is a column of the nearest query level that has the name.
//
// In a level, the names in front of the column, when there are, name a
// relation: the name that AS gives, or else the name of the table, with or
// without its namespace. A first name that can begin both, the name of a
// relation and the name of a column, fails with INVALID_REQUEST, as a field
// of the column and a column of the relation could have the same names:
// resolve does not choose one. A name alone that is a column of two
// relations fails with INVALID_REQUEST too. resolve returns
// OBJECT_NOT_FOUND when no level has such a column.
func (s *scope) resolve(ref *syntax.ColumnRef) (*Expr, []*syntax.Ident, error) {
	for level, sc := 0, s; sc != nil; level, sc = level+1, sc.parent {
		c, fields, found, err := sc.find(ref.Parts)
		if err != nil {
			return nil, nil, err
		}
		if !found {
			continue
		}
		// Each query between s and sc reads the column from outside itself.
		for d, in := level, s; d > 0; d, in = d-1, in.parent {
			if d == 1 {
				in.level.outer.Items = max(in.level.outer.Items, c.rel.item+1)
			} else {
				in.level.outer.Outer = true
			}
		}
		x, err := sc.read(c, level, ref.Parts[0].At)
		return x, fields, err
	}
	name := ref.Parts[0].Name
	if len(s.relations) == 1 {
		name = s.relations[0].name + "." + name
	}
	return nil, nil, notFound("column", name)
}

// read returns the expression that reads the column c of the level of s
// from the level that is level levels in from it, as columnRef.expr does. A
// scope of a grouped query reads it from the row of a group, where it can
// fail at the offset at.
func (s *scope) read(c columnRef, level, at int) (*Expr, error) {
	if s.level.reads != nil {
		s.level.reads[c.rel.offset+c.pos] = true
	}
	if s.group != nil {
		return s.group.column(c, level, at)
	}
	return c.expr(level), nil
}

// find returns the column of the level of s that the names parts read, and
// the names after it. found is false when the level has no relation and no
// column that parts can name.
func (s *scope) find(parts []*syntax.Ident) (c columnRef, fields []*syntax.Ident, found bool, err error) {
	first := parts[0]
	alone := s.columns[first.Name]
	// named is the first relation that the names in front name, and missing
	// the name after it, which is no column of it.
	var named *relation
	var missing string
	var qualified []columnRef
	var rest []*syntax.Ident
	for n := 1; n <= 2 && n < len(parts); n++ {
		q := qualifier{name: first.Name}
		if n == 2 {
			q = qualifier{schema: first.Name, name: parts[1].Name}
		}
		r := s.qualified[q]
		if r == nil {
			continue
		}
		pos, ok := r.positions[parts[n].Name]
		if ok {
			qualified, rest = append(qualified, columnRef{rel: r, pos: pos}), parts[n+1:]
		}
		if named == nil {
			named, missing = r, parts[n].Name
		}
	}
	switch {
	case len(alone) > 0 && named != nil:
		//msgcheck:allow the name is the name of an object, which the rule allows, and the offset is a number
		return columnRef{}, nil, false, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the name %s at the offset %d names both the table and a column; give the table another name with AS, and write that name in front of the column", first.Name, first.At))
	case len(alone) > 1:
		//msgcheck:allow the names are names in the text of the statement, which the rule allows, and the offset is a number
		return columnRef{}, nil, false, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the name %s at the offset %d names a column of %s and a column of %s; write the name of one of them in front of the column", first.Name, first.At, alone[0].rel.name, alone[1].rel.name))
	case len(alone) == 1:
		return alone[0], parts[1:], true, nil
	case len(qualified) > 1:
		//msgcheck:allow the names are names in the text of the statement, which the rule allows, and the offset is a number
		return columnRef{}, nil, false, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the names at the offset %d name a column of %s and a column of %s; give one of them another name with AS", first.At, qualified[0].rel.name, qualified[1].rel.name))
	case len(qualified) == 1:
		return qualified[0], rest, true, nil
	case named != nil:
		return columnRef{}, nil, false, notFound("column", named.name+"."+missing)
	}
	return columnRef{}, nil, false, nil
}

// named returns the relation of s that the names parts refer to in front of
// '*'. It returns OBJECT_NOT_FOUND when s has no such relation.
func (s *scope) named(parts []*syntax.Ident) (*relation, error) {
	q := qualifier{name: parts[len(parts)-1].Name}
	full := q.name
	if len(parts) == 2 {
		q.schema = parts[0].Name
		full = q.schema + "." + q.name
	}
	if r := s.qualified[q]; r != nil {
		return r, nil
	}
	return nil, notFound("table", full)
}

// compileColumnRef checks the reference ref to a column of the scope sc,
// or to a field of the column, or to a column that a path from the column
// reads. In a grouped scope, the names after a key of GROUP BY that the
// first names of ref write read the key.
func (b *binder) compileColumnRef(ref *syntax.ColumnRef, sc *scope) (*Expr, error) {
	x, fields := sc.group.prefix(ref)
	if x == nil {
		var err error
		if x, fields, err = sc.resolve(ref); err != nil {
			return nil, err
		}
		if err := b.rule.column(x, ref.Parts[0].At); err != nil {
			return nil, err
		}
		b.rule.columnNames(ref.Parts[:len(ref.Parts)-len(fields)], x)
	}
	var err error
	if len(fields) == 0 {
		return x, nil
	}
	typ, from := x.typ, x.from
	steps := make([]foldStep, len(fields))
	for i, name := range fields {
		if steps[i], typ, from, err = b.dot(typ, from, syntax.Step{At: name.At, Op: syntax.OpField, Name: name}, ref.Depth, sc); err != nil {
			return nil, err
		}
	}
	y := folded(typ, x, steps)
	y.from = from
	return y, nil
}
