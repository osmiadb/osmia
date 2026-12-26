package bind

import (
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A query level is one query: the query of the statement, or a subquery.
// Its row holds the columns of the items of its FROM, in the order of the
// items, and a slot is the position of a column in that row. A scope holds
// the names of one level, and the scope of the level that encloses it. A
// name is a column or link of the nearest level that has it.

// relation is an item of FROM as the expressions name it: a table, or
// another source of rows with named columns. A kind of item builds its
// relation, and adds it to the scope with add: resolve reads only the
// relation.
type relation struct {
	// name is the name of the relation in an error: the name that AS gives,
	// or else the name of the object without its namespace. Absent means
	// "the result" (in resultScope) or an unnamed definition relation.
	name opt.Val[dberr.Ident]
	// qualifiers are the names that refer to the relation in front of the
	// name of a column or link: the name that AS gives, or else the name of
	// the table, and the name with the namespace.
	qualifiers []qualifier
	// columns are the columns of the relation, in their order. colIDs holds
	// each column's dberr.Ident parallel to columns. hidden marks non-public
	// columns that keep their slot index to match catalog column positions but
	// are invisible to SQL resolution and star expansion.
	columns []Column
	colIDs  []dberr.Ident
	hidden  []bool
	// reads holds the columns of the table or of the events of the
	// relation that the statement reads, or is nil for another relation.
	reads *ColumnSet
	// onRead runs when an expression reads any column of the relation.
	onRead func() error
	// item is the index of the relation in the items of FROM of its level,
	// and offset the slot of its first column. put sets them.
	item, offset int
	// at is the offset of the read of the relation in the text of the
	// statement: of its item of FROM, or 0 for the table of an INSERT, an
	// UPDATE, or a DELETE.
	at int
	// table, schema, object, and links hold the catalog definition and LINKs
	// of the relation when it is a table (and nil/empty otherwise).
	table  *catalog.Table
	schema string
	object string
	links  map[string]*catalog.Link
	// events holds the definition of the events of the relation when it is
	// a read of the events of a Stream or a Queue, and eventBase the
	// position of the first column of events among the columns, after the
	// system columns. The LINKs of links are the LINKs of events. eventsID
	// is the object ID of the Stream or the Queue of events, and eventsName
	// its name with its namespace. reads then holds the columns of events,
	// by their positions in events.Columns.
	events     *catalog.EventSchema
	eventBase  int
	eventsID   catalog.ObjectID
	eventsName string
	// tenant is the position of the tenant column plus 1, in a table whose
	// rows the statement reads of every tenant, and 0 otherwise.
	tenant int
	// asyncEvent is true for the event of an EMIT ASYNC INTO, whose LINKs
	// lead to the rows of the partition of its receiver, which the
	// transaction does not read.
	asyncEvent bool
	// positions holds the position of each column by its name. put sets it.
	positions map[string]int
}

// qualifier is a name that refers to a relation in front of the name of a
// column or link: the name of a table with its namespace, or a name alone,
// with an empty namespace.
type qualifier struct{ schema, name string }

// columnRef is a column of a relation: the column at pos of rel.
type columnRef struct {
	rel *relation
	pos int
}

// memberRef is a column or a LINK of a relation: pos >= 0 for a column,
// or link != nil (with pos == -1) for a LINK.
type memberRef struct {
	rel  *relation
	pos  int
	link *catalog.Link
}

// expr returns the expression that reads the column c from the row of the
// query level that is level levels out. 0 is the level of the expression.
// The read belongs to item, or to no OPTIONAL item when item is absent.
func (r *relation) colIdent(pos int) dberr.Ident {
	if pos < len(r.colIDs) {
		return r.colIDs[pos]
	}
	return dberr.Ident{}
}

func (r *relation) isHidden(pos int) bool {
	return pos < len(r.hidden) && r.hidden[pos]
}

func (c columnRef) expr(level int, item opt.Val[OptionalID]) (*Expr, error) {
	col := c.rel.columns[c.pos]
	colID := c.rel.colIdent(c.pos)
	if c.rel.onRead != nil {
		if err := c.rel.onRead(); err != nil {
			return nil, err
		}
	}
	if pos := c.pos - c.rel.eventBase; pos >= 0 {
		c.rel.reads.add(pos, item)
	}
	if level > 0 {
		return outerColumn(level, c.rel.offset+c.pos, col.Name, colID, col.Type), nil
	}
	return column(c.rel.offset+c.pos, c.rel.item, col.Name, colID, col.Type), nil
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
	// slots holds the slots of the row of the level that encloses the level
	// whose columns the query of the level reads, and opaque is true when
	// it reads that row in another way too: through a LINK, or from the row
	// of a group. resolve fills them.
	slots  map[int]bool
	opaque bool
}

// readOuter records that the query of l reads the member m of the level of
// sc, the level that encloses it.
func (l *level) readOuter(sc *scope, m memberRef) {
	if m.link != nil || sc.group != nil {
		l.opaque = true
		return
	}
	if l.slots == nil {
		l.slots = map[int]bool{}
	}
	l.slots[m.rel.offset+m.pos] = true
}

// mergeOuter records that the query of l reads what the query of o reads
// of the level that encloses both.
func (l *level) mergeOuter(o *level) {
	l.opaque = l.opaque || o.opaque
	for slot := range o.slots {
		if l.slots == nil {
			l.slots = map[int]bool{}
		}
		l.slots[slot] = true
	}
}

// scope holds the columns and links that the expressions of a query level
// can read: the columns and links of the relations of its FROM, and through
// parent those of the levels that enclose it. The zero scope has no column,
// and is the scope of an expression outside every query.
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
	// members holds the columns and links of the relations by name: the
	// first two members of each name, which decide whether the name alone
	// is unambiguous. qualified holds the relations by qualifier.
	members   map[string][]memberRef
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
// holds the columns cols of the rows of a result, in their order, with the
// error identifiers colIDs: the expressions of the scope read a row of the
// result. A column with no name has no name to read it by.
func (s *scope) resultScope(cols []Column, colIDs []dberr.Ident) *scope {
	out := s.sibling()
	out.put(&relation{columns: cols, colIDs: colIDs})
	return out
}

// add adds the relation r of the item of FROM at the offset at of the
// statement after the relations of s, as put does. A name alone that refers
// to r, and to a relation of s too, fails with INVALID_REQUEST: the name in
// front of a column would name both.
func (r *relation) nameText() string {
	id, _ := r.name.Get()
	return id.String()
}

func (r *relation) nameIdent() dberr.Ident {
	id, _ := r.name.Get()
	return id
}

func (r *relation) nameMsg() dberr.Msg {
	if id, ok := r.name.Get(); ok {
		return dberr.Sprintf("%s", id)
	}
	return dberr.Sprintf("the result")
}

func (s *scope) add(r *relation, at int) error {
	for _, q := range r.qualifiers {
		if q.schema == "" && s.qualified[q] != nil {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the name %s at the offset %d names two items of FROM; give one of them another name with AS", r.nameMsg(), at))
		}
	}
	s.put(r)
	return nil
}

// put adds the relation r after the relations of s, and gives it the next
// slots of the row.
func (s *scope) put(r *relation) {
	if s.members == nil {
		s.members, s.qualified = map[string][]memberRef{}, map[qualifier]*relation{}
	}
	r.item, r.offset = len(s.relations), s.width
	s.relations = append(s.relations, r)
	s.width += len(r.columns)
	for _, q := range r.qualifiers {
		s.qualified[q] = r
	}
	r.positions = make(map[string]int, len(r.columns))
	for pos, c := range r.columns {
		if r.isHidden(pos) {
			continue
		}
		r.positions[c.Name] = pos
		if len(s.members[c.Name]) < 2 {
			s.members[c.Name] = append(s.members[c.Name], memberRef{rel: r, pos: pos})
		}
	}
	for _, lnk := range r.linkList() {
		if len(s.members[lnk.Name]) < 2 {
			s.members[lnk.Name] = append(s.members[lnk.Name], memberRef{rel: r, pos: -1, link: lnk})
		}
	}
}

// resolveMember resolves ref to a column or LINK of the nearest enclosing
// scope, recording outer query dependencies along the way, and returns the
// owning scope, nesting level offset, matched member, and remaining field
// names after the member.
func (s *scope) resolveMember(ref *syntax.ColumnRef) (*scope, int, memberRef, []*syntax.Ident, error) {
	for lvl, sc := 0, s; sc != nil; lvl, sc = lvl+1, sc.parent {
		m, fields, found, err := sc.find(ref.Parts)
		if err != nil {
			return nil, 0, memberRef{}, nil, err
		}
		if !found {
			continue
		}
		// Each query between s and sc reads from outside itself.
		for d, in := lvl, s; d > 0; d, in = d-1, in.parent {
			if d == 1 {
				in.level.outer.Items = max(in.level.outer.Items, m.rel.item+1)
				in.level.readOuter(sc, m)
			} else {
				in.level.outer.Outer = true
			}
		}
		return sc, lvl, m, fields, nil
	}
	first := ref.Parts[0]
	if len(s.relations) == 1 {
		return nil, 0, memberRef{}, nil, s.relations[0].missingColumn(first, first.At)
	}
	return nil, 0, memberRef{}, nil, columnNotFound(dberr.Sprintf("%s", dberr.IdentOf(first)), first.At)
}

// missingColumn returns the OBJECT_NOT_FOUND error of the column name, which
// the relation r does not have, and which the statement names at the offset
// at. A table names the column by its canonical name. Another relation,
// such as a query of WITH, is no object of the catalog, and the error names
// no object.
func (r *relation) missingColumn(name *syntax.Ident, at int) error {
	if r.object == "" {
		return columnNotFound(dberr.Sprintf("%s.%s", r.nameMsg(), dberr.IdentOf(name)), at)
	}
	colID := dberr.Qualified(dberr.Qualified(nameIdent("schema", r.schema), nameIdent("object", r.object)), dberr.IdentOf(name))
	return catalog.NotFound(catalog.ObjectColumn, colID)
}

// columnNotFound returns the OBJECT_NOT_FOUND error of the column name, of
// no object of the catalog, which the statement names at the offset at: it
// has the kind of the object and the offset, and no name.
func columnNotFound(name dberr.Msg, at int) error {
	return dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the column %s does not exist", name), dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn),
		dberr.FieldInt(reasons.MetadataSqlOffset, int64(at)))
}

// read returns the expression that reads the column c of the level of s
// from the level that is level levels in from it, as columnRef.expr does,
// for item (or no OPTIONAL item when item is absent). A scope of a grouped
// query reads it from the row of a group, where it can fail at the offset
// at.
func (s *scope) read(c columnRef, level, at int, item opt.Val[OptionalID]) (*Expr, error) {
	if s.level.reads != nil {
		s.level.reads[c.rel.offset+c.pos] = true
	}
	if s.group != nil {
		return s.group.column(c, level, at)
	}
	return c.expr(level, item)
}

// matchesQualifier reports whether parts (1 or 2 identifiers) directly names
// a FROM relation of s.
func (s *scope) matchesQualifier(parts []*syntax.Ident) bool {
	switch len(parts) {
	case 1:
		return s.qualified[qualifier{name: parts[0].Name}] != nil
	case 2:
		return s.qualified[qualifier{schema: parts[0].Name, name: parts[1].Name}] != nil
	}
	return false
}

// readsName reports whether the name id can read a column, a LINK, or an
// item of the SELECT with the name id.Name. A name without quotes that has
// uppercase letters reads none: only a name in quotes reads a name with
// uppercase letters, which AS gives in quotes to a column of a result.
func readsName(id *syntax.Ident) bool {
	return id.Quoted || !strings.ContainsFunc(id.Name, func(r rune) bool { return 'A' <= r && r <= 'Z' })
}

// find returns the column or LINK of the level of s that the names parts
// read, and the names after it. found is false when the level has no
// relation and no column or LINK that parts can name.
func (s *scope) find(parts []*syntax.Ident) (m memberRef, fields []*syntax.Ident, found bool, err error) {
	first := parts[0]
	var alone []memberRef
	if readsName(first) {
		alone = s.members[first.Name]
	}
	// named is the first relation that the names in front name, and missing
	// the name after it, which is neither a column nor a link of it.
	var named *relation
	var missing *syntax.Ident
	var qualified []memberRef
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
		if readsName(parts[n]) {
			if pos, ok := r.positions[parts[n].Name]; ok {
				qualified, rest = append(qualified, memberRef{rel: r, pos: pos}), parts[n+1:]
			} else if lnk, ok := r.links[parts[n].Name]; ok {
				qualified, rest = append(qualified, memberRef{rel: r, pos: -1, link: lnk}), parts[n+1:]
			}
		}
		if named == nil {
			named, missing = r, parts[n]
		}
	}
	switch {
	case len(alone) > 0 && named != nil:
		return memberRef{}, nil, false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the name %s at the offset %d names both the table and a column; give the table another name with AS, and write that name in front of the column", dberr.IdentOf(first), first.At))
	case len(alone) > 1:
		return memberRef{}, nil, false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the name %s at the offset %d names a column of %s and a column of %s; write the name of one of them in front of the column", dberr.IdentOf(first), first.At, alone[0].rel.nameMsg(), alone[1].rel.nameMsg()))
	case len(alone) == 1:
		return alone[0], parts[1:], true, nil
	case len(qualified) > 1:
		return memberRef{}, nil, false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the names at the offset %d name a column of %s and a column of %s; give one of them another name with AS", first.At, qualified[0].rel.nameMsg(), qualified[1].rel.nameMsg()))
	case len(qualified) == 1:
		return qualified[0], rest, true, nil
	case named != nil:
		return memberRef{}, nil, false, named.missingColumn(missing, missing.At)
	}
	return memberRef{}, nil, false, nil
}

// named returns the relation of s that the names parts refer to in front of
// '*'. It returns OBJECT_NOT_FOUND of the table when s has no such relation:
// a name alone names a table of the namespace public, as in FROM.
func (s *scope) named(parts []*syntax.Ident) (*relation, error) {
	q := qualifier{name: parts[len(parts)-1].Name}
	schemaID := publicNameIdent()
	if len(parts) == 2 {
		q.schema = parts[0].Name
		schemaID = dberr.IdentOf(parts[0])
	}
	if r := s.qualified[q]; r != nil {
		return r, nil
	}
	return nil, catalog.NotFound(catalog.ObjectTable, dberr.Qualified(schemaID, dberr.IdentOf(parts[len(parts)-1])))
}

// resolveRef resolves a dot-separated reference ref in scope sc to either a
// value expression *Expr or an active *linkHandle (when ref ends at a LINK).
func (b exprBinder) resolveRef(ref *syntax.ColumnRef, sc *scope) (*Expr, *linkHandle, error) {
	if x := sc.group.key(ref); x != nil {
		return x, nil, nil
	}
	if x, fields := sc.group.prefix(ref); x != nil {
		y, err := b.applyStructFields(x, fields, sc)
		if err != nil {
			return nil, nil, err
		}
		y.name, y.nameID = ref.Parts[len(ref.Parts)-1].Name, dberr.IdentOf(ref.Parts[len(ref.Parts)-1])
		return y, nil, nil
	}
	defScope, lvl, m, fields, err := sc.resolveMember(ref)
	if err != nil {
		return nil, nil, err
	}
	if m.link != nil {
		prefixLen := len(ref.Parts) - len(fields) - 1
		linkIdent := ref.Parts[prefixLen]
		if prefixLen > 0 && m.rel.table != nil && b.s.ec.rule != nil && b.s.ec.rule.names != nil {
			b.s.ec.rule.names(ref.Parts[prefixLen-1], nameUse{table: m.rel.table.ID})
		}
		pb := pathBinder(b)
		h, err := pb.startLink(defScope, lvl, m.rel, m.link, linkIdent.At)
		if err != nil {
			return nil, nil, err
		}
		var x *Expr
		for i, name := range fields {
			if h != nil {
				nextExpr, nextH, err := pb.followLinkStep(h, name, ref.Depth, sc)
				if err != nil {
					return nil, nil, err
				}
				x, h = nextExpr, nextH
			} else {
				y, err := b.applyStructFields(x, fields[i:], sc)
				if err != nil {
					return nil, nil, err
				}
				y.name, y.nameID = ref.Parts[len(ref.Parts)-1].Name, dberr.IdentOf(ref.Parts[len(ref.Parts)-1])
				return y, nil, nil
			}
		}
		if h != nil {
			return nil, h, nil
		}
		x.name, x.nameID = ref.Parts[len(ref.Parts)-1].Name, dberr.IdentOf(ref.Parts[len(ref.Parts)-1])
		return x, nil, nil
	}
	x, err := defScope.read(columnRef{rel: m.rel, pos: m.pos}, lvl, ref.Parts[0].At, b.s.ec.optional)
	if err != nil {
		return nil, nil, err
	}
	if err := b.s.ec.rule.column(x, ref.Parts[0].At); err != nil {
		return nil, nil, err
	}
	b.s.ec.rule.columnNames(ref.Parts[:len(ref.Parts)-len(fields)], x)
	if len(fields) == 0 {
		return x, nil, nil
	}
	y, err := b.applyStructFields(x, fields, sc)
	if err != nil {
		return nil, nil, err
	}
	y.name, y.nameID = ref.Parts[len(ref.Parts)-1].Name, dberr.IdentOf(ref.Parts[len(ref.Parts)-1])
	return y, nil, nil
}

// applyStructFields applies a sequence of .field steps to a Struct expression x.
func (b exprBinder) applyStructFields(x *Expr, fields []*syntax.Ident, sc *scope) (*Expr, error) {
	if len(fields) == 0 {
		return x, nil
	}
	typ := x.typ
	steps := make([]foldStep, len(fields))
	for i, name := range fields {
		var err error
		if steps[i], typ, err = fieldRule(b, typ, syntax.Step{At: name.At, Op: syntax.OpField, Name: name}, sc); err != nil {
			return nil, err
		}
	}
	return folded(typ, x, steps), nil
}

// compileColumnRef checks the reference ref to a column, Struct field, or
// LINK path in scope sc. A bare LINK without a trailing column or .(...) fails
// with INVALID_REQUEST.
func (b exprBinder) compileColumnRef(ref *syntax.ColumnRef, sc *scope) (*Expr, error) {
	x, h, err := b.resolveRef(ref, sc)
	if err != nil {
		return nil, err
	}
	if h != nil {
		return nil, bareLinkError(h)
	}
	return x, nil
}

// linkList returns the LINKs of the table or of the events of r, in the
// order of their IDs, or nil for another relation.
func (r *relation) linkList() []*catalog.Link {
	if len(r.links) == 0 {
		return nil
	}
	var list []catalog.Link
	switch {
	case r.table != nil:
		list = r.table.Links
	case r.events != nil:
		list = r.events.Links
	}
	out := make([]*catalog.Link, 0, len(list))
	for i := range list {
		if list[i].Stage != catalog.StagePublic {
			continue
		}
		out = append(out, &list[i])
	}
	return out
}

// linkColumn returns the column position in the table or event schema of r,
// and the position among the columns of r, of the column id of a LINK of r.
// found is false when r has no such column.
func (r *relation) linkColumn(id catalog.ColumnID) (colPos catalog.ColPos, slot int, found bool) {
	if r.events != nil {
		p, ok := r.events.ColumnIndex(id)
		return p, r.eventBase + int(p), ok
	}
	p, ok := r.table.ColumnIndex(id)
	return p, int(p), ok
}
