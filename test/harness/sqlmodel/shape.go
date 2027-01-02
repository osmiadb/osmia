package sqlmodel

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The model computes the definition that each ALTER TABLE gives a table
// from the definition before it, and a check compares it with the
// definition that the committed entry writes. A definition is compared as
// its shape:
// the parts of the definition that a user sees or that decide the rows, in a
// text that names the IDs of the columns and of the fields of each Struct.
// The IDs are part of it, because a row holds each value under its ID: a
// column or a field that ADD COLUMN or ADD FIELD adds takes a new ID, so
// that no old value appears in it.

// TableShape is the shape of the definition of a table.
type TableShape struct {
	columns   []shapeColumn
	maxColumn catalog.ColumnID
	maxLink   catalog.LinkID
	pk        []catalog.ColumnID
	tenant    catalog.ColumnID
	shared    bool
	// indexes are the indexes, uniques the names and the columns of
	// the unique constraints, checks the names and the conditions of the
	// CHECK constraints, and links the outgoing links, in the order of their IDs.
	indexes []shapeIndex
	uniques []string
	checks  []string
	links   []shapeLink
	// incoming are the links that point to the table, as "table.link" of
	// their IDs, in their order.
	incoming []string
}

// shapeIndex is the shape of an index.
type shapeIndex struct {
	col catalog.ColumnID
}

// shapeLink is the shape of a table-level LINK.
type shapeLink struct {
	id     catalog.LinkID
	name   string
	cols   []catalog.ColumnID
	target catalog.ObjectID
	unique catalog.ConstraintID
}

// shapeColumn is the shape of a column.
type shapeColumn struct {
	id       catalog.ColumnID
	name     string
	typ      sigType
	maxField types.FieldID
	def, gen string
	autoinc  bool
	// origin is the text of the value of the rows from before a column that
	// ADD COLUMN added, and "" for a column of CREATE TABLE.
	origin string
}

// sigType is a type with the IDs of the fields of its Structs.
type sigType struct {
	// kind is the kind of the type, or the text of a type with no part.
	kind     string
	nullable bool
	fields   []sigField
	elem     *sigType
	key      string
}

// sigField is a field of a Struct.
type sigField struct {
	name string
	id   types.FieldID
	typ  sigType
}

// sigOf returns the type t with the IDs of its fields.
func sigOf(t types.Type) sigType {
	s := sigType{nullable: t.Nullable()}
	// A type without a field takes its text as its kind.
	scalar := func() { s.kind = t.NonNull().String() }
	typ, ok := t.Kind().SQLType()
	if !ok {
		scalar()
		return s
	}
	typ.Match(sqltypes.Cases[func()]{
		Bool:      scalar,
		Int64:     scalar,
		Uint64:    scalar,
		Decimal:   scalar,
		Float64:   scalar,
		String:    scalar,
		Bytes:     scalar,
		Uuid:      scalar,
		Timestamp: scalar,
		Date:      scalar,
		Interval:  scalar,
		Json:      scalar,
		Array: func() {
			s.kind = "Array"
			e := sigOf(t.Elem())
			s.elem = &e
		},
		Struct: func() {
			s.kind = "Struct"
			for _, f := range t.Fields() {
				s.fields = append(s.fields, sigField{name: f.Name, id: f.ID, typ: sigOf(f.Type)})
			}
		},
		Map: func() {
			s.kind = "Map"
			s.key = t.Key().String()
			e := sigOf(t.Value())
			s.elem = &e
		},
	})()
	return s
}

// String returns the text of s.
func (s sigType) String() string {
	var b strings.Builder
	switch s.kind {
	case "Struct":
		b.WriteString("Struct(")
		for i, f := range s.fields {
			if i > 0 {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "%s#%d %s", f.name, f.id, f.typ)
		}
		b.WriteString(")")
	case "Array":
		fmt.Fprintf(&b, "Array(%s)", s.elem)
	case "Map":
		fmt.Fprintf(&b, "Map(%s, %s)", s.key, s.elem)
	default:
		b.WriteString(s.kind)
	}
	if s.nullable {
		return "Nullable(" + b.String() + ")"
	}
	return b.String()
}

// Clone returns a copy of s that shares nothing with it.
func (s sigType) clone() sigType {
	out := s
	out.fields = nil
	for _, f := range s.fields {
		out.fields = append(out.fields, sigField{name: f.name, id: f.id, typ: f.typ.clone()})
	}
	if s.elem != nil {
		e := s.elem.clone()
		out.elem = &e
	}
	return out
}

// structAt returns the Struct of s at the path of the names of the fields
// before the last, which an ALTER COLUMN ... FIELD statement names. Each
// name goes into the field of that name. The elements of an Array and the
// values of a Map go into their Struct without a name.
func (s *sigType) structAt(path []string) (*sigType, error) {
	t := s
	for {
		for t.kind == "Array" || t.kind == "Map" {
			t = t.elem
		}
		if t.kind != "Struct" {
			return nil, fmt.Errorf("the type %s is no Struct", t)
		}
		if len(path) == 0 {
			return t, nil
		}
		i := slices.IndexFunc(t.fields, func(f sigField) bool { return f.name == path[0] })
		if i < 0 {
			return nil, fmt.Errorf("the Struct has no field %s", path[0])
		}
		t, path = &t.fields[i].typ, path[1:]
	}
}

// ShapeOf returns the shape of the definition t. origin returns the value
// that the rows from before a column that ADD COLUMN added hold in it, as
// its definition gives it: the decoding of the bytes of its origin, which
// the model leaves to the caller.
func ShapeOf(t *catalog.Table, origin func(catalog.Column) (Value, error)) (*TableShape, error) {
	s := &TableShape{maxColumn: t.MaxColumnID, maxLink: t.MaxLinkID, pk: slices.Clone(t.PrimaryKey.Columns), tenant: t.TenantColumn, shared: t.Shared}
	for _, c := range t.Columns {
		sc := shapeColumn{id: c.ID, name: c.Name, typ: sigOf(c.Type), maxField: c.MaxFieldID, autoinc: c.AutoIncrement}
		if c.Default != nil {
			sc.def = c.Default.SQL
		}
		if c.Generated != nil {
			sc.gen = c.Generated.SQL
		}
		if c.HasOriginDefault {
			if origin == nil {
				return nil, fmt.Errorf("the column %s has a value of the rows from before it, and no decoding of it", c.Name)
			}
			v, err := origin(c)
			if err != nil {
				return nil, fmt.Errorf("the value of the rows from before the column %s: %w", c.Name, err)
			}
			sc.origin = history.RowText([]Value{v})
		}
		s.columns = append(s.columns, sc)
	}
	for _, ix := range t.Indexes {
		s.indexes = append(s.indexes, shapeIndex{col: ix.Column})
	}
	for _, u := range t.Uniques {
		s.uniques = append(s.uniques, fmt.Sprintf("%s%v", u.Name, u.Columns))
	}
	for _, ck := range t.Checks {
		s.checks = append(s.checks, ck.Name+": "+ck.Condition.SQL)
	}
	for _, l := range t.Links {
		s.links = append(s.links, shapeLink{id: l.ID, name: l.Name, cols: slices.Clone(l.Columns), target: l.TargetTable, unique: l.TargetUnique})
	}
	for _, l := range t.IncomingTableLinks {
		s.incoming = append(s.incoming, linkName(l))
	}
	return s, nil
}

// linkName returns the text of the link l in tableShape.incoming.
func linkName(l catalog.IncomingTableLink) string { return fmt.Sprintf("%d.%d", l.Table, l.Link) }

// Unlink takes the links unlinked out of the links that point to s.
func (s *TableShape) Unlink(unlinked []catalog.IncomingTableLink) {
	for _, l := range unlinked {
		s.incoming = slices.DeleteFunc(s.incoming, func(x string) bool { return x == linkName(l) })
	}
}

// Link adds the links added to the links that point to s, keeping their order.
func (s *TableShape) Link(added []catalog.IncomingTableLink) {
	for _, l := range added {
		name := linkName(l)
		if !slices.Contains(s.incoming, name) {
			s.incoming = append(s.incoming, name)
		}
	}
}

// Clone returns a copy of s that shares nothing with it.
func (s *TableShape) Clone() *TableShape {
	out := *s
	out.columns = nil
	for _, c := range s.columns {
		c.typ = c.typ.clone()
		out.columns = append(out.columns, c)
	}
	out.pk = slices.Clone(s.pk)
	out.indexes = slices.Clone(s.indexes)
	out.uniques = slices.Clone(s.uniques)
	out.checks = slices.Clone(s.checks)
	out.links = nil
	for _, l := range s.links {
		out.links = append(out.links, shapeLink{id: l.id, name: l.name, cols: slices.Clone(l.cols), target: l.target, unique: l.unique})
	}
	out.incoming = slices.Clone(s.incoming)
	return &out
}

// Lines returns the text of s, a line for each part.
func (s *TableShape) Lines() []string {
	out := []string{fmt.Sprintf("shared %t, primary key %v, tenant column %d, highest column ID %d, highest link ID %d", s.shared, s.pk, s.tenant, s.maxColumn, s.maxLink)}
	for _, c := range s.columns {
		out = append(out, fmt.Sprintf("column %d %s %s, highest field ID %d, DEFAULT %q, AS %q, AUTO_INCREMENT %t, value from before it %q", c.id, c.name, c.typ, c.maxField, c.def, c.gen, c.autoinc, c.origin))
	}
	var ixDesc []string
	for _, ix := range s.indexes {
		ixDesc = append(ixDesc, fmt.Sprint(ix.col))
	}
	var linkDesc []string
	for _, l := range s.links {
		linkDesc = append(linkDesc, fmt.Sprintf("%s%v->%d/%d", l.name, l.cols, l.target, l.unique))
	}
	out = append(out, fmt.Sprintf("indexes on the columns %v", ixDesc), fmt.Sprintf("unique constraints %q", s.uniques), fmt.Sprintf("CHECK constraints %q", s.checks), fmt.Sprintf("links %v", linkDesc), fmt.Sprintf("links to the table %v", s.incoming))
	return out
}

// DiffShapes says where got differs from want, or returns "".
func DiffShapes(want, got *TableShape) string {
	w, g := want.Lines(), got.Lines()
	for i := range max(len(w), len(g)) {
		switch {
		case i >= len(w):
			return fmt.Sprintf("it has %q more", g[i])
		case i >= len(g):
			return fmt.Sprintf("it lacks %q", w[i])
		case w[i] != g[i]:
			return fmt.Sprintf("it has %q in place of %q", g[i], w[i])
		}
	}
	return ""
}

// column returns the position of the column name of s.
func (s *TableShape) column(name string) (int, error) {
	i := slices.IndexFunc(s.columns, func(c shapeColumn) bool { return c.name == name })
	if i < 0 {
		return 0, fmt.Errorf("the table has no column %s", name)
	}
	return i, nil
}

// OriginNow is the origin of a column that ADD COLUMN adds with the DEFAULT
// NOW(): the time of the DDL, which the model cannot compute.
const OriginNow = "NOW()"

// Alter applies the action s of an ALTER TABLE, an ALTER STREAM, or an
// ALTER QUEUE to sh, as the rules of the actions say. origin gives the text
// of the value of the rows from before a column that ADD COLUMN adds with
// its definition and type, or OriginNow. An action that the load does not
// send fails with errNotRun.
func (sh *TableShape) Alter(s *syntax.SchemaAlteration, origin func(*syntax.ColumnDef, types.Type) (string, error), resolveType TypeResolver, resolveTable func(string) (*catalog.Table, error)) error {
	switch s.Action {
	case syntax.AlterRenameTable:
		return nil
	case syntax.AlterAddColumn:
		d := s.ColumnDef
		typ, err := TypeOfWith(d.Type, resolveType)
		if err != nil {
			return err
		}
		if err := types.CheckStoredColumnType(typ); err != nil {
			return err
		}
		typ, maxField, err := typ.GiveFieldIDs(0)
		if err != nil {
			return err
		}
		o, err := origin(d, typ)
		if err != nil {
			return err
		}
		sh.maxColumn++
		sh.columns = append(sh.columns, shapeColumn{id: sh.maxColumn, name: d.Name.Name, typ: sigOf(typ), maxField: maxField, def: d.DefaultText, gen: d.GeneratedText, autoinc: d.AutoIncrement, origin: o})
		return nil
	case syntax.AlterDropColumn:
		i, err := sh.column(s.Column.Name)
		if err != nil {
			return err
		}
		id := sh.columns[i].id
		sh.columns = slices.Delete(sh.columns, i, i+1)
		sh.indexes = slices.DeleteFunc(sh.indexes, func(ix shapeIndex) bool { return ix.col == id })
		return nil
	case syntax.AlterRenameColumn:
		i, err := sh.column(s.Column.Name)
		if err != nil {
			return err
		}
		sh.columns[i].name = s.NewName.Name
		return nil
	case syntax.AlterSetDefault:
		i, err := sh.column(s.Column.Name)
		if err != nil {
			return err
		}
		sh.columns[i].def = s.DefaultText
		return nil
	case syntax.AlterDropDefault:
		i, err := sh.column(s.Column.Name)
		if err != nil {
			return err
		}
		sh.columns[i].def = ""
		return nil
	case syntax.AlterDropExpression:
		i, err := sh.column(s.Column.Name)
		if err != nil {
			return err
		}
		sh.columns[i].gen, sh.columns[i].def = "", ""
		return nil
	case syntax.AlterSetDataType:
		i, err := sh.column(s.Column.Name)
		if err != nil {
			return err
		}
		typ, err := TypeOfWith(s.Type, resolveType)
		if err != nil {
			return err
		}
		if err := types.CheckStoredColumnType(typ); err != nil {
			return err
		}
		if typ.NonNull().Kind() == types.Struct {
			return NotRunForm("SET DATA TYPE to a Struct")
		}
		sh.columns[i].typ = sigOf(typ)
		return nil
	case syntax.AlterAddField, syntax.AlterRenameField, syntax.AlterDropField:
		return sh.alterField(s, resolveType)
	case syntax.AlterDropIndex:
		i, err := sh.column(s.Column.Name)
		if err != nil {
			return err
		}
		id := sh.columns[i].id
		pos := slices.IndexFunc(sh.indexes, func(ix shapeIndex) bool { return ix.col == id })
		if pos < 0 {
			return fmt.Errorf("the column %s has no index", s.Column.Name)
		}
		sh.indexes = slices.Delete(sh.indexes, pos, pos+1)
		return nil
	case syntax.AlterAddLink:
		if s.Link == nil || resolveTable == nil {
			return NotRunForm("ALTER TABLE ... ADD LINK without link definition")
		}
		target, err := resolveTable(s.Link.Target.Name.Name)
		if err != nil {
			return err
		}
		cols := make([]catalog.ColumnID, len(s.Link.Columns))
		for k, colIdent := range s.Link.Columns {
			i, err := sh.column(colIdent.Name)
			if err != nil {
				return err
			}
			cols[k] = sh.columns[i].id
		}
		cols, unique, err := linkKeyOf(target, s.Link, cols)
		if err != nil {
			return err
		}
		sh.maxLink++
		sh.links = append(sh.links, shapeLink{id: sh.maxLink, name: s.Link.Name.Name, cols: cols, target: target.ID, unique: unique})
		return nil
	case syntax.AlterDropLink:
		name := s.LinkName.Name
		pos := slices.IndexFunc(sh.links, func(l shapeLink) bool { return l.name == name })
		if pos < 0 {
			return fmt.Errorf("the table has no link %s", name)
		}
		sh.links = slices.Delete(sh.links, pos, pos+1)
		return nil
	case syntax.AlterDropConstraint:
		name := s.ConstraintName.Name
		u := slices.IndexFunc(sh.uniques, func(x string) bool { return strings.HasPrefix(x, name+"[") })
		k := slices.IndexFunc(sh.checks, func(x string) bool { return strings.HasPrefix(x, name+": ") })
		switch {
		case u >= 0:
			sh.uniques = slices.Delete(sh.uniques, u, u+1)
		case k >= 0:
			sh.checks = slices.Delete(sh.checks, k, k+1)
		default:
			return fmt.Errorf("the table has no constraint %s", name)
		}
		return nil
	case syntax.AlterAddIndex, syntax.AlterRebuildIndex,
		syntax.AlterAddConstraint, syntax.AlterRebuildConstraint, syntax.AlterSetTTL, syntax.AlterDropTTL:
	}
	return NotRunForm("ALTER TABLE ... %s", s.Action)
}

// alterField applies ADD FIELD, RENAME FIELD, or DROP FIELD of s to the
// type of its column. A field that ADD FIELD adds takes the ID after the
// highest field ID of the column, which only grows.
func (sh *TableShape) alterField(s *syntax.SchemaAlteration, resolveType TypeResolver) error {
	i, err := sh.column(s.Column.Name)
	if err != nil {
		return err
	}
	c := &sh.columns[i]
	var path []string
	for _, f := range s.Field {
		path = append(path, f.Name)
	}
	if len(path) == 0 {
		return errors.New("the statement names no field")
	}
	st, err := c.typ.structAt(path[:len(path)-1])
	if err != nil {
		return err
	}
	last := path[len(path)-1]
	at := slices.IndexFunc(st.fields, func(f sigField) bool { return f.name == last })
	switch s.Action {
	case syntax.AlterAddField:
		if at >= 0 {
			return fmt.Errorf("the Struct has a field %s", last)
		}
		typ, err := TypeOfWith(s.Type, resolveType)
		if err != nil {
			return err
		}
		if typ.NonNull().Kind() == types.Struct || typ.Kind() == types.Array || typ.Kind() == types.Map {
			return NotRunForm("ADD FIELD of a type that holds a Struct")
		}
		c.maxField++
		st.fields = append(st.fields, sigField{name: last, id: c.maxField, typ: sigOf(typ)})
	case syntax.AlterRenameField:
		if at < 0 {
			return fmt.Errorf("the Struct has no field %s", last)
		}
		st.fields[at].name = s.NewName.Name
	case syntax.AlterDropField:
		if at < 0 {
			return fmt.Errorf("the Struct has no field %s", last)
		}
		st.fields = slices.Delete(st.fields, at, at+1)
	case syntax.AlterAddColumn, syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterSetDataType, syntax.AlterDropExpression,
		syntax.AlterAddIndex, syntax.AlterDropIndex,
		syntax.AlterRebuildIndex, syntax.AlterAddConstraint, syntax.AlterDropConstraint, syntax.AlterRebuildConstraint,
		syntax.AlterSetTTL, syntax.AlterDropTTL, syntax.AlterAddLink, syntax.AlterDropLink:
		return fmt.Errorf("the action %s changes no field", s.Action)
	}
	return nil
}

// MaxColumn returns the highest column ID that the shape gave, which ADD
// COLUMN gives the column that it adds.
func (s *TableShape) MaxColumn() catalog.ColumnID { return s.maxColumn }

// NowColumns returns the IDs and the names of the columns of the shape that
// ADD COLUMN added with the DEFAULT NOW(), whose origin is OriginNow: the
// time of the DDL, which the caller reads from the definition that the
// commit wrote (SetOrigin).
func (s *TableShape) NowColumns() []catalog.Column {
	var out []catalog.Column
	for _, c := range s.columns {
		if c.origin == OriginNow {
			vn, err := types.ParseName("column", c.name)
			if err != nil {
				panic(err)
			}
			out = append(out, catalog.NewColumn(c.id, vn, types.Type{}))
		}
	}
	return out
}

// Origin returns the text of the value of the rows from before the column
// id of the shape, and false when the shape has no column id.
func (s *TableShape) Origin(id catalog.ColumnID) (string, bool) {
	for _, c := range s.columns {
		if c.id == id {
			return c.origin, true
		}
	}
	return "", false
}

// SetOrigin sets the text of the value of the rows from before the column
// id of the shape to origin.
func (s *TableShape) SetOrigin(id catalog.ColumnID, origin string) {
	for k := range s.columns {
		if s.columns[k].id == id {
			s.columns[k].origin = origin
		}
	}
}

// AddCheck adds to the shape the CHECK constraint of the name name and of
// the text text of its condition, which ADD CONSTRAINT of an object of
// events adds after the caller checks the condition on the events.
func (s *TableShape) AddCheck(name, text string) {
	s.checks = append(s.checks, name+": "+text)
}

// EventTable returns the definition of a table with the object ID id that
// has the columns, the CHECK constraints, the links, and the TENANT KEY of
// the events e, and no primary key, as the statements on the events bind
// them: the shape of the events is the shape of that table.
func EventTable(id catalog.ObjectID, e catalog.EventSchema) *catalog.Table {
	e = e.Clone()
	t := catalog.NewTable(id)
	t.Columns, t.MaxColumnID, t.MaxConstraintID, t.MaxLinkID = e.Columns, e.MaxColumnID, e.MaxConstraintID, e.MaxLinkID
	t.TenantColumn, t.TenantType = e.TenantColumn, e.TenantType
	t.Checks, t.Links = e.Checks, e.Links
	return t
}

// EventLogSchema returns the EventSchema view of an EVENT descriptor.
func EventLogSchema(e *catalog.Event) catalog.EventSchema {
	if e == nil {
		return catalog.EventSchema{}
	}
	return catalog.EventSchema{ColumnSchema: e.ColumnSchema()}
}
