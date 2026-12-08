package bind

import (
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The step .<column> after a value of a REF reads the row that the value
// names, and returns its column. A chain of such steps from a link column
// of a read of the statement is a path: e.manager.manager reads the
// manager of the row of e, and then the manager of that row. Each prefix
// of a chain that ends at a link is a Path of the statement, and the
// statement has one Path for each name of a path and each read where it
// begins, wherever the text writes it. The step to the column of the
// primary key reads no row: the value of the REF is the key.
//
// A path begins at a link column of a relation: a table of FROM, a query of
// WITH in FROM, or the table of an INSERT, an UPDATE, or a DELETE. A key of
// GROUP BY that is such a column, or a path, begins it too, from the row of
// a group. A REF that an expression computes, such as a subquery or
// COALESCE, begins no path.
//
// A Path reads its rows through Env.Queries.Follow, which keeps the last
// row of each Path: the expressions of one row that follow one Path read
// its row once. In a statement that reads the rows of every tenant, the
// value of the REF has the tenant ID of its row, and the read takes the row
// of that tenant.

// Path is a path of a statement: the read of the rows that the last link
// of a chain of links names, from the rows of one read of the statement.
type Path struct {
	// Index is the index of the path in the paths of its statement.
	Index int
	// Name is the path as EXPLAIN shows it: the name of the read where it
	// begins, and the names of the links, such as e.manager.manager.
	Name string
	// At is the offset of the read where the path begins: of its item of
	// FROM, or 0 for the table of an INSERT, an UPDATE, or a DELETE. First
	// is the offset of the first name in the text whose step reads the
	// rows of the path.
	At, First int
	// Hops is the number of the links that the path follows.
	Hops int
	// Target is the table that the last link names, with the tenant ID of
	// the transaction.
	Target Table
	// Link and Column are the name of the table, with its namespace, and
	// the name of the column of the last link: the names of a
	// REFERENCE_VIOLATION when the target has no row of the value.
	Link, Column string
}

// origin is where the value of an expression of a REF comes from, when a
// path can begin there: a link column of a relation, or the end of a path
// from one. A path that follows the value has the name name, and is
// hops+1 links long. The offset at of the relation is the read where the
// path begins.
type origin struct {
	rel  *relation
	name string
	hops int
	// link and column name the link column of the value, as in Path.
	link, column string
}

// originOf returns the origin of the value of the column at pos of r, or
// nil when no path begins there: the column is not a link, or r is no
// table or query of WITH.
func (r *relation) originOf(pos int) *origin {
	c := r.columns[pos]
	if _, ok := refOf(c.Type); !ok || r.link == "" {
		return nil
	}
	return &origin{rel: r, name: r.name + "." + c.Name, link: r.link, column: c.Name}
}

// nesting returns the number of the levels of nesting around a step of a
// path in the scope s, whose name is at the level of nesting depth: depth,
// and the items of FROM of the query of each level, which are levels
// around everything that the query holds.
func (s *scope) nesting(depth int) int {
	for sc := s; sc != nil && sc.level != nil; sc = sc.parent {
		depth += sc.level.items
	}
	return depth
}

// dot checks the step .name s after a value of the type t, whose origin is
// from: the field of a Struct, or a step of a path through a REF. depth is
// the level of nesting of the name. It returns the step, the type of the
// value after it, and the origin of that value.
func (b *binder) dot(t types.Type, from *origin, s syntax.Step, depth int, sc *scope) (foldStep, types.Type, *origin, error) {
	if _, ok := refOf(t); !ok {
		step, typ, err := fieldRule(b, t, s, sc)
		return step, typ, nil, err
	}
	return b.follow(t, from, s, depth, sc)
}

// follow checks the step .name s after a value of the REF type t, whose
// origin is from. The column of the primary key of the target gives the
// key, and reads no row. Another column of the target reads the row that
// the value names, through a Path, and gives the value of the column. The
// type of the column is the type of the result, or, after a Nullable REF,
// the type that orNone gives, with the value that has nothing for NULL: a
// NULL REF names no row. A name that is no column of the target fails
// with OBJECT_NOT_FOUND. A path longer than the limit of the nesting fails
// with INVALID_VALUE, as a statement that nests deeper does: a step counts
// as a level, as an item of FROM does. The expressions that a table keeps
// read no other row, so a step that reads a row fails there with
// INVALID_REQUEST.
func (b *binder) follow(t types.Type, from *origin, s syntax.Step, depth int, sc *scope) (foldStep, types.Type, *origin, error) {
	r, _ := refOf(t)
	def, schema, object, err := b.refTarget(r)
	if err != nil {
		return foldStep{}, types.Type{}, nil, err
	}
	if b.rule == nil {
		if err := b.checkTableAccess(def, schema+"."+object); err != nil {
			return foldStep{}, types.Type{}, nil, err
		}
	}
	key, _ := def.ColumnIndex(def.PrimaryKey.Columns[0])
	if def.Columns[key].Name == s.Name.Name {
		b.rule.named(s.Name, nameUse{table: def.ID, column: def.Columns[key].ID})
		typ := r.KeyType()
		if t.Nullable() {
			typ, _ = types.NullableOf(typ)
		}
		return foldStep{apply: func(v, _ types.Value, _ *Env) (types.Value, error) { return v, nil }}, typ, nil, nil
	}
	pos, found := def.ColumnIndexByName(s.Name.Name)
	if !found {
		return foldStep{}, types.Type{}, nil, notFound("column", object+"."+s.Name.Name)
	}
	if err := b.rule.path(s.At); err != nil {
		return foldStep{}, types.Type{}, nil, err
	}
	if from == nil {
		return foldStep{}, types.Type{}, nil, notBuilt("this server follows a link only from a link column of a table or of a query of WITH, such as t.<link column>.<column>, and from a key of GROUP BY that is such a column or a path")
	}
	if sc.nesting(depth)+from.hops+1 > syntax.MaxDepth {
		return foldStep{}, types.Type{}, nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("the statement nests more than the limit of %d levels", syntax.MaxDepth))
	}
	p := b.path(from, b.pathTable(def, schema, object), s.At)
	col := def.Columns[pos]
	typ := col.Type
	if t.Nullable() {
		typ = orNone(typ)
	}
	var next *origin
	if _, link := refOf(col.Type); link {
		next = &origin{rel: from.rel, name: from.name + "." + col.Name, hops: from.hops + 1, link: schema + "." + object, column: col.Name}
	}
	// A link of the row names a row of the tenant of the row, which is the
	// tenant of the value of the REF.
	tagged := next != nil && p.Target.EveryTenant()
	return foldStep{queries: true, apply: func(v, _ types.Value, env *Env) (types.Value, error) {
		if v.IsNull() {
			return types.NullOf(typ), nil
		}
		row, found, err := env.Queries.Follow(p, v)
		switch {
		case err != nil:
			return types.Value{}, err
		case !found:
			return types.Value{}, missingTarget(p)
		}
		out := row[pos]
		if id, ok := v.Tenant(); tagged && ok && !out.IsNull() {
			out = out.InTenant(id)
		}
		return out, nil
	}}, typ, next, nil
}

// missingTarget returns the REFERENCE_VIOLATION error of the path p, whose
// target has no row of the value of its last link. The checks of a
// statement keep each link to a row that exists at the end of the
// statement, so a path finds no row only in a statement that writes: in
// RETURNING, after the statement removed the row, and in an INSERT ...
// VALUES, before a later row of VALUES inserts it.
func missingTarget(p *Path) error {
	//msgcheck:allow the message and the metadata hold the names of a path, of tables, and of a column, which the rule allows
	return dberr.New(reasons.ReferenceViolation, fmt.Sprintf("the path %s reads the row of the table %s that the column %s of the table %s names, and the statement has no such row at this point: it removed the row, or did not write it yet", p.Name, p.Target.Name, p.Column, p.Link),
		//msgcheck:allow the name of a table is allowed in an error
		dberr.Field(reasons.MetadataTable, p.Link),
		//msgcheck:allow the name of a column is allowed in an error
		dberr.Field(reasons.MetadataColumn, p.Column))
}

// refTarget returns the definition of the target of the REF type r, and the
// names of its namespace and of the table. In an expression that a table
// keeps, a link to the table itself names the definition of the rule: the
// table that CREATE TABLE makes has no ID yet and is in no catalog, and
// its links to itself name the ID 0, as the definition does.
func (b *binder) refTarget(r types.Type) (*catalog.Table, string, string, error) {
	target := r.Target()
	def, err := b.refDefinition(catalog.ObjectID(target.ID))
	if err != nil {
		return nil, "", "", err
	}
	schema, object := catalog.PublicName, target.Name
	if i := strings.LastIndexByte(target.Name, '.'); i >= 0 {
		schema, object = target.Name[:i], target.Name[i+1:]
	}
	return def, schema, object, nil
}

// refDefinition returns the definition of the table id, the target of a
// REF.
func (b *binder) refDefinition(id catalog.ObjectID) (*catalog.Table, error) {
	if b.rule != nil && b.rule.table.ID == id {
		return b.rule.table, nil
	}
	d, found, err := b.catalog.Uses.Descriptor(id)
	if err != nil {
		return nil, err
	}
	def, ok := d.(*catalog.Table)
	if !found || !ok {
		return nil, fmt.Errorf("the table %d, which a REF names, has no definition", id)
	}
	return def, nil
}

// pathTable returns the table def, the target of a path, with the tenant ID
// of the transaction, as useTable gives a table that a statement names.
func (b *binder) pathTable(def *catalog.Table, schema, object string) Table {
	tn := b.tenant
	if testport.Enabled && testport.Defect(defectIgnoresTenant) {
		tn = tenant.ID{}
	}
	return Table{Table: access.Table{Def: def, Name: schema + "." + object, Tenant: tn}.Prepare(), Schema: schema, Object: object, As: object}
}

// path returns the Path of the statement that follows the value of the
// origin from, and reads the table target. at is the offset of the name
// that follows it. A path of the same name from the same read is the same
// Path: the clauses of an INSERT, an UPDATE, or a DELETE, such as WHERE and
// RETURNING, read its table through scopes of their own, and the read is
// one.
func (b *binder) path(from *origin, target Table, at int) *Path {
	for _, p := range b.paths {
		if p.At == from.rel.at && p.Name == from.name {
			p.First = min(p.First, at)
			return p
		}
	}
	p := &Path{Index: len(b.paths), Name: from.name, At: from.rel.at, First: at, Hops: from.hops + 1, Target: target, Link: from.link, Column: from.column}
	b.paths = append(b.paths, p)
	return p
}
