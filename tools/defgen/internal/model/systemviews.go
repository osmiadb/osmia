package model

import (
	"fmt"
	"io/fs"
	"slices"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

const (
	tenantAccess = "tenant"
	tenantColumn = "tenant"
	arrayType    = "Array"
)

var (
	notElements      = []string{arrayType, "JSON"}
	systemViewIdents = []string{"Access", "View", "Column", "Lookup", "All", "Reader", "Handlers", "NewReaders", "Readers"}
)

// SystemViewList is the validated list of system views and fixed statement rows.
type SystemViewList struct {
	path       string
	accesses   []*ViewAccess
	views      []*ViewDef
	statements []*RowsDef
}

// Path returns the slash-separated path of defs/systemviews.txtpb.
func (l *SystemViewList) Path() string { return l.path }

// Accesses returns a copy of the view access rules.
func (l *SystemViewList) Accesses() []*ViewAccess { return slices.Clone(l.accesses) }

// Views returns a copy of the system view definitions.
func (l *SystemViewList) Views() []*ViewDef { return slices.Clone(l.views) }

// Statements returns a copy of the statement row definitions.
func (l *SystemViewList) Statements() []*RowsDef { return slices.Clone(l.statements) }

// ViewAccess is one validated access rule for system views.
type ViewAccess struct {
	name        string
	title       string
	description string
	ident       string
}

// Name returns the lowercase rule name.
func (a *ViewAccess) Name() string { return a.name }

// Title returns the display title.
func (a *ViewAccess) Title() string { return a.title }

// Description returns who may read views under this rule.
func (a *ViewAccess) Description() string { return a.description }

// Ident returns the generated Go constant identifier.
func (a *ViewAccess) Ident() string { return a.ident }

// ViewDef is one validated system view.
type ViewDef struct {
	name    string
	ident   string
	access  *ViewAccess
	columns []*ColumnDef
}

// Name returns the view name without the "system." prefix.
func (v *ViewDef) Name() string { return v.name }

// Ident returns the generated Go identifier of the view.
func (v *ViewDef) Ident() string { return v.ident }

// Access returns the view's access rule.
func (v *ViewDef) Access() *ViewAccess { return v.access }

// Columns returns a copy of the view's columns.
func (v *ViewDef) Columns() []*ColumnDef { return slices.Clone(v.columns) }

// RowsDef is the validated column list of a statement returning fixed rows.
type RowsDef struct {
	name    string
	ident   string
	columns []*ColumnDef
}

// Name returns the statement name.
func (r *RowsDef) Name() string { return r.name }

// Ident returns the generated Go identifier prefix.
func (r *RowsDef) Ident() string { return r.ident }

// Columns returns a copy of the row columns.
func (r *RowsDef) Columns() []*ColumnDef { return slices.Clone(r.columns) }

// ColumnDef is one validated column of a system view or statement row.
type ColumnDef struct {
	name        string
	ident       string
	typ         *SQLType
	element     *SQLType
	nullable    bool
	description string
}

// Name returns the column name.
func (c *ColumnDef) Name() string { return c.name }

// Ident returns the generated Go struct field name.
func (c *ColumnDef) Ident() string { return c.ident }

// Type returns the base SQL type (Array for Array columns).
func (c *ColumnDef) Type() *SQLType { return c.typ }

// Element returns the element SQL type for Array columns, or false otherwise.
func (c *ColumnDef) Element() (*SQLType, bool) { return c.element, c.element != nil }

// Nullable reports whether the column is Nullable.
func (c *ColumnDef) Nullable() bool { return c.nullable }

// Description returns the column description.
func (c *ColumnDef) Description() string { return c.description }

// TypeName returns the column type as SQL writes it.
func (c *ColumnDef) TypeName() string {
	name := c.typ.name
	if c.element != nil {
		name += "(" + c.element.name + ")"
	}
	if c.nullable {
		name = "Nullable(" + name + ")"
	}
	return name
}

type systemViewSchema struct {
	list, access, view, rows, column []protoreflect.FieldDescriptor
}

func readSystemViews(root fs.FS, p string, files *protoregistry.Files, types *SQLTypeList, stmts *StatementList) (*SystemViewList, SourceDoc, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	l := &SystemViewList{path: p}
	msg, err := l.read(data, md, types, stmts)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	return l, makeSourceDoc(p, md, msg), nil
}

func systemViewShape(md protoreflect.MessageDescriptor) (systemViewSchema, error) {
	var s systemViewSchema
	var err error
	if s.list, err = checkFields(md,
		fieldSpec{"repeated ViewAccess accesses", "accesses", protoreflect.MessageKind, true},
		fieldSpec{"repeated SystemView views", "views", protoreflect.MessageKind, true},
		fieldSpec{"repeated StatementRows statements", "statements", protoreflect.MessageKind, true},
		retiredSpec,
	); err != nil {
		return s, err
	}
	if s.access, err = checkFields(s.list[0].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"string title", "title", protoreflect.StringKind, false},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
	); err != nil {
		return s, err
	}
	if s.view, err = checkFields(s.list[1].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"string access", "access", protoreflect.StringKind, false},
		fieldSpec{"repeated Column columns", "columns", protoreflect.MessageKind, true},
	); err != nil {
		return s, err
	}
	if s.rows, err = checkFields(s.list[2].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"repeated Column columns", "columns", protoreflect.MessageKind, true},
	); err != nil {
		return s, err
	}
	if s.view[2].Message() != s.rows[1].Message() {
		return s, fmt.Errorf("the columns of %s and of %s must be one message", s.view[2].FullName(), s.rows[1].FullName())
	}
	s.column, err = checkFields(s.view[2].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"string type", "type", protoreflect.StringKind, false},
		fieldSpec{"string element", "element", protoreflect.StringKind, false},
		fieldSpec{"bool nullable", "nullable", protoreflect.BoolKind, false},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
	)
	return s, err
}

func (l *SystemViewList) read(data []byte, md protoreflect.MessageDescriptor, types *SQLTypeList, stmts *StatementList) (protoreflect.Message, error) {
	s, err := systemViewShape(md)
	if err != nil {
		return nil, err
	}
	msg, err := unmarshal(l.path, md, data)
	if err != nil {
		return nil, err
	}
	retired := map[string]bool{}
	for _, name := range stringValues(msg.Get(s.list[3]).List()) {
		retired[name] = true
	}
	accesses := msg.Get(s.list[0]).List()
	for i := range accesses.Len() {
		a, err := l.readAccess(accesses.Get(i).Message(), s.access)
		if err != nil {
			return nil, fmt.Errorf("access %d: %w", i+1, err)
		}
		l.accesses = append(l.accesses, a)
	}
	views := msg.Get(s.list[1]).List()
	for i := range views.Len() {
		v, err := l.readView(views.Get(i).Message(), s, types, retired)
		if err != nil {
			return nil, fmt.Errorf("view %d: %w", i+1, err)
		}
		l.views = append(l.views, v)
	}
	statements := msg.Get(s.list[2]).List()
	for i := range statements.Len() {
		r, err := l.readRows(statements.Get(i).Message(), s, types, stmts)
		if err != nil {
			return nil, fmt.Errorf("statement %d: %w", i+1, err)
		}
		l.statements = append(l.statements, r)
	}
	for _, a := range l.accesses {
		if !slices.ContainsFunc(l.views, func(v *ViewDef) bool { return v.access == a }) {
			return nil, fmt.Errorf("the access %s has no view; give it a view, or remove it", a.name)
		}
	}
	if err := l.checkIdents(); err != nil {
		return nil, err
	}
	return msg, nil
}

func (l *SystemViewList) readAccess(m protoreflect.Message, f []protoreflect.FieldDescriptor) (*ViewAccess, error) {
	a := &ViewAccess{name: m.Get(f[0]).String(), title: m.Get(f[1]).String(), description: m.Get(f[2]).String()}
	switch {
	case !functionNameRE.MatchString(a.name):
		return nil, fmt.Errorf("the name %q must be lower case letters and digits, with one \"_\" between the words", a.name)
	case slices.ContainsFunc(l.accesses, func(o *ViewAccess) bool { return o.name == a.name }):
		return nil, fmt.Errorf("the name %q is not unique", a.name)
	case a.title == "":
		return nil, fmt.Errorf("%s has no title; give the name of the rule in the table", a.name)
	case a.description == "":
		return nil, fmt.Errorf("%s has no description; say who can read a view of the rule, and which rows they see", a.name)
	}
	a.ident = "Access" + GoName(a.name)
	return a, checkTexts(a.name, a.title, a.description)
}

func (l *SystemViewList) readView(m protoreflect.Message, s systemViewSchema, types *SQLTypeList, retired map[string]bool) (*ViewDef, error) {
	v := &ViewDef{name: m.Get(s.view[0]).String()}
	switch {
	case !functionNameRE.MatchString(v.name):
		return nil, fmt.Errorf("the name %q must be lower case letters and digits, with one \"_\" between the words", v.name)
	case slices.ContainsFunc(l.views, func(o *ViewDef) bool { return o.name == v.name }):
		return nil, fmt.Errorf("the name %q is not unique", v.name)
	}
	v.ident = GoName(v.name)
	access := m.Get(s.view[1]).String()
	i := slices.IndexFunc(l.accesses, func(a *ViewAccess) bool { return a.name == access })
	if i < 0 {
		return nil, fmt.Errorf("system.%s has the access %q, which is not an access of the list", v.name, access)
	}
	v.access = l.accesses[i]
	cols, err := readColumns(m.Get(s.view[2]).List(), s.column, types)
	if err != nil {
		return nil, fmt.Errorf("system.%s: %w", v.name, err)
	}
	v.columns = cols
	for _, c := range cols {
		if name := v.name + "." + c.name; retired[name] {
			return nil, fmt.Errorf("system.%s: the column %s is retired; give the column another name, because an old query would read it with the meaning of the column that had the name before", v.name, c.name)
		}
	}
	if v.access.name == tenantAccess && !slices.ContainsFunc(cols, func(c *ColumnDef) bool { return c.name == tenantColumn }) {
		return nil, fmt.Errorf("system.%s has the access %s, but no column %s; a view of that access is read by the rules of a table that declares TENANT KEY (%s)", v.name, tenantAccess, tenantColumn, tenantColumn)
	}
	return v, nil
}

func (l *SystemViewList) readRows(m protoreflect.Message, s systemViewSchema, types *SQLTypeList, stmts *StatementList) (*RowsDef, error) {
	r := &RowsDef{name: m.Get(s.rows[0]).String()}
	switch {
	case !slices.ContainsFunc(stmts.statements, func(st *StatementDef) bool { return st.name == r.name }):
		return nil, fmt.Errorf("%q is not a statement of the list %s", r.name, stmts.path)
	case slices.ContainsFunc(l.statements, func(o *RowsDef) bool { return o.name == r.name }):
		return nil, fmt.Errorf("the name %q is not unique", r.name)
	}
	r.ident = StatementIdent(r.name)
	cols, err := readColumns(m.Get(s.rows[1]).List(), s.column, types)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", r.name, err)
	}
	r.columns = cols
	return r, nil
}

func readColumns(list protoreflect.List, f []protoreflect.FieldDescriptor, types *SQLTypeList) ([]*ColumnDef, error) {
	if list.Len() == 0 {
		return nil, fmt.Errorf("it has no column")
	}
	var cols []*ColumnDef
	for i := range list.Len() {
		m := list.Get(i).Message()
		c := &ColumnDef{
			name:        m.Get(f[0]).String(),
			nullable:    m.Get(f[3]).Bool(),
			description: m.Get(f[4]).String(),
		}
		if err := c.check(m.Get(f[1]).String(), m.Get(f[2]).String(), types); err != nil {
			return nil, fmt.Errorf("column %d: %w", i+1, err)
		}
		for _, o := range cols {
			switch {
			case o.name == c.name:
				return nil, fmt.Errorf("column %d: the name %q is not unique", i+1, c.name)
			case o.ident == c.ident:
				return nil, fmt.Errorf("column %d: the column %s gives the Go identifier %s, which the column %s also gives", i+1, c.name, c.ident, o.name)
			}
		}
		cols = append(cols, c)
	}
	return cols, nil
}

func (c *ColumnDef) check(typ, element string, types *SQLTypeList) error {
	if !functionNameRE.MatchString(c.name) {
		return fmt.Errorf("the name %q must be lower case letters and digits, with one \"_\" between the words", c.name)
	}
	c.ident = GoName(c.name)
	if c.ident == "Values" {
		return fmt.Errorf("the column %s gives the Go identifier Values, which the method of a row has", c.name)
	}
	if c.typ = types.byName[typ]; c.typ == nil {
		return fmt.Errorf("%s has the type %q, which is not a type of the list %s", c.name, typ, types.path)
	}
	switch {
	case c.typ.name == arrayType && element == "":
		return fmt.Errorf("%s is an Array with no element; give the type of its elements", c.name)
	case c.typ.name == arrayType:
		if c.element = types.byName[element]; c.element == nil {
			return fmt.Errorf("%s has the element %q, which is not a type of the list %s", c.name, element, types.path)
		}
		if !c.element.Bare() || slices.Contains(notElements, element) {
			return fmt.Errorf("%s has the element %s, which an Array of a column cannot hold; give a type that SQL writes without arguments, and not %s", c.name, element, strings.Join(notElements, " or "))
		}
	case element != "":
		return fmt.Errorf("%s has the element %q, but only an Array has an element", c.name, element)
	case !c.typ.Bare():
		return fmt.Errorf("%s has the type %s, which SQL cannot write without arguments", c.name, typ)
	}
	if c.nullable && !c.typ.nullable {
		return fmt.Errorf("%s is a Nullable %s, but Nullable cannot hold %s", c.name, typ, typ)
	}
	if c.description == "" {
		return fmt.Errorf("%s has no description; say what a value of the column is", c.name)
	}
	return checkTexts(c.name, c.description)
}

func (l *SystemViewList) checkIdents() error {
	idents := map[string]string{}
	for _, id := range slices.Concat(systemViewIdents, DefaultTokenNames.Reserved()) {
		idents[id] = "the Go code of the list"
	}
	add := func(id, item string) error {
		if other, ok := idents[id]; ok {
			return fmt.Errorf("%s gives the Go identifier %s, which %s also gives", item, id, other)
		}
		idents[id] = item
		return nil
	}
	for _, a := range l.accesses {
		if err := add(a.ident, "the access "+a.name); err != nil {
			return err
		}
	}
	for _, v := range l.views {
		if err := add(v.ident, "the view system."+v.name); err != nil {
			return err
		}
		if err := add(v.ident+"Row", "the view system."+v.name); err != nil {
			return err
		}
	}
	for _, r := range l.statements {
		if err := add(r.ident+"Columns", "the statement "+r.name); err != nil {
			return err
		}
		if err := add(r.ident+"Row", "the statement "+r.name); err != nil {
			return err
		}
	}
	return nil
}
