package main

import (
	"bytes"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// statementsPath is the list of the statements. The list of the system views
// names its statements, so its reader reads it too.
const statementsPath = "defs/statements.txtpb"

// The rule of the access tenant: a view of that access is read by the rules
// of a table that declares TENANT KEY (tenant), so it has the column tenant.
const (
	tenantAccess = "tenant"
	tenantColumn = "tenant"
)

// arrayType is the name of the type whose columns have an element type.
const arrayType = "Array"

// The types that the elements of an Array cannot have, by the rules of the
// types. A type with arguments cannot be an element of a column either,
// because the list writes the element without arguments.
var notElements = []string{arrayType, "JSON"}

// systemViewIdents are the identifiers that the Go code of the list of the
// system views declares for itself, other than the constants of the rules.
// No view and no statement can give one of them.
var systemViewIdents = []string{"Access", "View", "Column", "Lookup", "All", "Reader", "Handlers", "NewReaders", "Readers"}

// systemViewList is the list of the system views that defgen has read and
// checked.
type systemViewList struct {
	path       string
	accesses   []*viewAccess
	views      []*viewDef
	statements []*rowsDef
}

// viewAccess is one rule of who can read a view.
type viewAccess struct {
	name, title, description, ident string
}

// viewDef is one view of the namespace system.
type viewDef struct {
	name, ident string
	access      *viewAccess
	columns     []*columnDef
}

// rowsDef is the rows of a statement whose rows have fixed columns.
type rowsDef struct {
	name, ident string
	columns     []*columnDef
}

// columnDef is one column of a view or of the rows of a statement.
type columnDef struct {
	name, ident  string
	typ, element *sqlType // element is nil when typ is not Array
	nullable     bool
	description  string
}

// typeName returns the type of the column as SQL writes it, such as
// Nullable(STRING) or Array(STRING).
func (c *columnDef) typeName() string {
	name := c.typ.name
	if c.element != nil {
		name += "(" + c.element.name + ")"
	}
	if c.nullable {
		name = "Nullable(" + name + ")"
	}
	return name
}

// systemViewSchema holds the fields of the schema of the list of the system
// views.
type systemViewSchema struct {
	list, access, view, rows, column []protoreflect.FieldDescriptor
}

// readSystemViews reads and checks the list of the system views in the
// .txtpb file at p of root. The columns name the types of the list of the
// types, and the statements name the statements of the list of the
// statements, so it reads those lists too.
func readSystemViews(root fs.FS, p string, files *protoregistry.Files) (source, error) {
	types, err := readSQLTypes(root, sqlTypesPath, files)
	if err != nil {
		return nil, err
	}
	stmts, err := readStatements(root, statementsPath, files)
	if err != nil {
		return nil, err
	}
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, err
	}
	l := &systemViewList{path: p}
	if err := l.read(data, md, types, stmts.(*statementList)); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	return l, nil
}

// systemViewShape checks that md has the shape that defgen reads, and
// returns its fields.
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

// read reads the rules, the views, and the statements of data, a message of
// md.
func (l *systemViewList) read(data []byte, md protoreflect.MessageDescriptor, types *sqlTypeList, stmts *statementList) error {
	s, err := systemViewShape(md)
	if err != nil {
		return err
	}
	msg, err := unmarshal(l.path, md, data)
	if err != nil {
		return err
	}
	retired := map[string]bool{}
	for _, name := range stringValues(msg.Get(s.list[3]).List()) {
		retired[name] = true
	}
	accesses := msg.Get(s.list[0]).List()
	for i := range accesses.Len() {
		a, err := l.readAccess(accesses.Get(i).Message(), s.access)
		if err != nil {
			return fmt.Errorf("access %d: %w", i+1, err)
		}
		l.accesses = append(l.accesses, a)
	}
	views := msg.Get(s.list[1]).List()
	for i := range views.Len() {
		v, err := l.readView(views.Get(i).Message(), s, types, retired)
		if err != nil {
			return fmt.Errorf("view %d: %w", i+1, err)
		}
		l.views = append(l.views, v)
	}
	statements := msg.Get(s.list[2]).List()
	for i := range statements.Len() {
		r, err := l.readRows(statements.Get(i).Message(), s, types, stmts)
		if err != nil {
			return fmt.Errorf("statement %d: %w", i+1, err)
		}
		l.statements = append(l.statements, r)
	}
	for _, a := range l.accesses {
		if !slices.ContainsFunc(l.views, func(v *viewDef) bool { return v.access == a }) {
			return fmt.Errorf("the access %s has no view; give it a view, or remove it", a.name)
		}
	}
	return l.checkIdents()
}

// readAccess reads and checks one rule of who can read a view. f holds the
// fields of its message.
func (l *systemViewList) readAccess(m protoreflect.Message, f []protoreflect.FieldDescriptor) (*viewAccess, error) {
	a := &viewAccess{name: m.Get(f[0]).String(), title: m.Get(f[1]).String(), description: m.Get(f[2]).String()}
	switch {
	case !functionNameRE.MatchString(a.name):
		return nil, fmt.Errorf("the name %q must be lower case letters and digits, with one \"_\" between the words", a.name)
	case slices.ContainsFunc(l.accesses, func(o *viewAccess) bool { return o.name == a.name }):
		return nil, fmt.Errorf("the name %q is not unique", a.name)
	case a.title == "":
		return nil, fmt.Errorf("%s has no title; give the name of the rule in the table", a.name)
	case a.description == "":
		return nil, fmt.Errorf("%s has no description; say who can read a view of the rule, and which rows they see", a.name)
	}
	a.ident = "Access" + goName(a.name)
	return a, checkTexts(a.name, a.title, a.description)
}

// readView reads and checks one view. retired holds the retired names.
func (l *systemViewList) readView(m protoreflect.Message, s systemViewSchema, types *sqlTypeList, retired map[string]bool) (*viewDef, error) {
	v := &viewDef{name: m.Get(s.view[0]).String()}
	switch {
	case !functionNameRE.MatchString(v.name):
		return nil, fmt.Errorf("the name %q must be lower case letters and digits, with one \"_\" between the words", v.name)
	case slices.ContainsFunc(l.views, func(o *viewDef) bool { return o.name == v.name }):
		return nil, fmt.Errorf("the name %q is not unique", v.name)
	}
	v.ident = goName(v.name)
	access := m.Get(s.view[1]).String()
	i := slices.IndexFunc(l.accesses, func(a *viewAccess) bool { return a.name == access })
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
	if v.access.name == tenantAccess && !slices.ContainsFunc(cols, func(c *columnDef) bool { return c.name == tenantColumn }) {
		return nil, fmt.Errorf("system.%s has the access %s, but no column %s; a view of that access is read by the rules of a table that declares TENANT KEY (%s)", v.name, tenantAccess, tenantColumn, tenantColumn)
	}
	return v, nil
}

// readRows reads and checks the rows of one statement.
func (l *systemViewList) readRows(m protoreflect.Message, s systemViewSchema, types *sqlTypeList, stmts *statementList) (*rowsDef, error) {
	r := &rowsDef{name: m.Get(s.rows[0]).String()}
	switch {
	case !slices.ContainsFunc(stmts.statements, func(st *statementDef) bool { return st.name == r.name }):
		return nil, fmt.Errorf("%q is not a statement of the list %s", r.name, stmts.path)
	case slices.ContainsFunc(l.statements, func(o *rowsDef) bool { return o.name == r.name }):
		return nil, fmt.Errorf("the name %q is not unique", r.name)
	}
	r.ident = statementIdent(r.name)
	cols, err := readColumns(m.Get(s.rows[1]).List(), s.column, types)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", r.name, err)
	}
	r.columns = cols
	return r, nil
}

// readColumns reads and checks the columns of a view or of the rows of a
// statement. f holds the fields of the message of a column.
func readColumns(list protoreflect.List, f []protoreflect.FieldDescriptor, types *sqlTypeList) ([]*columnDef, error) {
	if list.Len() == 0 {
		return nil, fmt.Errorf("it has no column")
	}
	var cols []*columnDef
	for i := range list.Len() {
		m := list.Get(i).Message()
		c := &columnDef{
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

// check checks one column, with the names of its type and of the type of its
// elements.
func (c *columnDef) check(typ, element string, types *sqlTypeList) error {
	if !functionNameRE.MatchString(c.name) {
		return fmt.Errorf("the name %q must be lower case letters and digits, with one \"_\" between the words", c.name)
	}
	c.ident = goName(c.name)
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
		if !c.element.bare() || slices.Contains(notElements, element) {
			return fmt.Errorf("%s has the element %s, which an Array of a column cannot hold; give a type that SQL writes without arguments, and not %s", c.name, element, strings.Join(notElements, " or "))
		}
	case element != "":
		return fmt.Errorf("%s has the element %q, but only an Array has an element", c.name, element)
	case !c.typ.bare():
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

// checkIdents checks that the views, the statements, and the rules give
// distinct Go identifiers, and that none gives an identifier of the Go code
// of the list.
func (l *systemViewList) checkIdents() error {
	idents := map[string]string{}
	for _, id := range append(slices.Clone(systemViewIdents), l.tokens().reserved()...) {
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

// tokens returns the Go code of the list that every list of tokens has.
func (l *systemViewList) tokens() tokenTable {
	t := tokenTable{
		names: defaultTableNames, token: "View", recv: "v", item: "view", items: "views",
		entries: "viewTable", entry: "viewEntry", identName: "name", identDoc: "the name of the view, as Name returns it",
	}
	for _, v := range l.views {
		t.idents = append(t.idents, v.ident)
	}
	return t
}

// goFiles returns the Go package of the list.
func (l *systemViewList) goFiles() (outputs, error) {
	var b bytes.Buffer
	p := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	p("// Code generated by tools/defgen from %s. DO NOT EDIT.\n\n", l.path)
	p(`// Package systemviews holds the views of the namespace system, their
// columns, and who can read them. It also holds the columns of the rows of
// the statements whose rows have fixed columns, such as EXPLAIN.
//
// The interface Handlers has one method for each view, which returns what
// reads the view. The server implements it, so that it decides how to read
// each view: a type that lacks a method does not compile as one. A method
// returns nil for a view that the server does not build.
//
// Each view and each such statement has a row type, such as ServerRow, with
// one field for each column. A reader passes its rows as values of that
// type, so a column that the list renames or removes does not compile, and
// Values puts the values in the order of the columns.
package systemviews

import (
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
)

// Access is a rule of who can read a view, and which rows of the view they
// see. The zero value is not one of the rules.
type Access int32

// The rules of who can read a view.
const (
`)
	for i, a := range l.accesses {
		p("\t%s Access = %d // %s\n", a.ident, i+1, a.title)
	}
	p(")\n\n// Title returns the name of the rule in the documents, or \"\" for a number\n// that is not a rule.\nfunc (a Access) Title() string {\n\tswitch a {\n")
	for _, a := range l.accesses {
		p("\tcase %s:\n\t\treturn %s\n", a.ident, strconv.Quote(a.title))
	}
	p("\t}\n\treturn \"\"\n}\n\n// Description returns who can read a view of the rule, and which rows\n// they see, or \"\" for a number that is not a rule.\nfunc (a Access) Description() string {\n\tswitch a {\n")
	for _, a := range l.accesses {
		p("\tcase %s:\n\t\treturn %s\n", a.ident, strconv.Quote(a.description))
	}
	p("\t}\n\treturn \"\"\n}\n\n")
	p(`// View is one view of the namespace system. Code outside this package can
// make only the zero value, which is not a view of the list.
type View struct {
	i int
}

// Name returns the name of the view without "system.", such as
// "table_tenants".
func (v View) Name() string { return viewTable[v.i].name }

// String returns the name of the view with "system.", such as
// "system.table_tenants", or "" for the zero View.
func (v View) String() string {
	if v.i == 0 {
		return ""
	}
	return "system." + viewTable[v.i].name
}

// Access returns the rule of who can read the view.
func (v View) Access() Access { return viewTable[v.i].access }

// Columns returns the columns of the view, in their order.
func (v View) Columns() []Column { return slices.Clone(viewTable[v.i].columns) }

// Lookup returns the view with the name, without "system.". The second
// result is false when no view has the name.
func Lookup(name string) (View, bool) {
	for i := 1; i < len(viewTable); i++ {
		if viewTable[i].name == name {
			return View{i}, true
		}
	}
	return View{}, false
}

`)
	p("// All returns every view, in the order of the list.\nfunc All() []View {\n\treturn []View{")
	for i, v := range l.views {
		if i > 0 {
			p(", ")
		}
		p("%s", v.ident)
	}
	p("}\n}\n\n// The views of the list, in the order of the list.\nvar (\n")
	for i, v := range l.views {
		p("\t%s = View{%d} // system.%s\n", v.ident, i+1, v.name)
	}
	p(`)

// Column is a column of a view or of the rows of a statement. Code outside
// this package can make only the zero value, which is not a column of the
// list.
type Column struct {
	name, typeName, description string
	typ, element                sqltypes.Type
	nullable                    bool
}

// Name returns the name of the column.
func (c Column) Name() string { return c.name }

// Type returns the type of the column without Nullable and without the type
// of its elements: Array for Array(STRING).
func (c Column) Type() sqltypes.Type { return c.typ }

// Element returns the type of the elements of a column of an Array, or the
// zero sqltypes.Type for a column of another type.
func (c Column) Element() sqltypes.Type { return c.element }

// Nullable reports whether the column is Nullable.
func (c Column) Nullable() bool { return c.nullable }

// TypeName returns the type of the column as SQL writes it, such as
// "Nullable(STRING)" or "Array(STRING)".
func (c Column) TypeName() string { return c.typeName }

// Description returns what a value of the column is.
func (c Column) Description() string { return c.description }

`)
	for _, r := range l.statements {
		p("// %sColumns returns the columns of the rows of %s, in their order.\nfunc %sColumns() []Column { return slices.Clone(%sColumns) }\n\n", r.ident, r.name, r.ident, lowerFirst(r.ident))
	}
	p(`// Reader reads the rows of a view in the context c, and passes each row to
// yield. It stops at the first error of yield, and returns it.
type Reader[C, R any] func(c C, yield func(row R) error) error

// Handlers is the code that reads the views. It has one method for each
// view, which returns what reads the view in a context C, with values V, or
// nil when the server does not build the view.
type Handlers[C, V any] interface {
`)
	for _, v := range l.views {
		p("\t// %s returns what reads system.%s.\n\t%s(v View) Reader[C, %sRow[V]]\n", v.ident, v.name, v.ident, v.ident)
	}
	p("}\n\n// NewReaders returns what impl gives for each view.\nfunc NewReaders[C, V any](impl Handlers[C, V]) Readers[C, V] {\n\tt := Readers[C, V]{r: make([]Reader[C, []V], len(viewTable))}\n")
	for i, v := range l.views {
		p("\tt.r[%d] = values(impl.%s(%s))\n", i+1, v.ident, v.ident)
	}
	p(`	return t
}

// Readers holds what reads each view.
type Readers[C, V any] struct {
	r []Reader[C, []V]
}

// Of returns what reads the view v, which passes each row as its values in
// the order of the columns. It returns nil for a view that the server does
// not build, and for the zero View.
func (t Readers[C, V]) Of(v View) Reader[C, []V] { return t.r[v.i] }

// values returns what passes each row that r reads as its values, or nil
// when r is nil.
func values[C, V any, R interface{ Values() []V }](r Reader[C, R]) Reader[C, []V] {
	if r == nil {
		return nil
	}
	return func(c C, yield func(row []V) error) error {
		return r(c, func(row R) error { return yield(row.Values()) })
	}
}

`)
	for _, v := range l.views {
		writeRowType(&b, v.ident+"Row", "a row of system."+v.name, v.columns)
	}
	for _, r := range l.statements {
		writeRowType(&b, r.ident+"Row", "a row of "+r.name, r.columns)
	}
	p("type viewEntry struct {\n\tname    string\n\taccess  Access\n\tcolumns []Column\n}\n\n")
	p("// viewTable holds the views. Its first entry is the zero value of View.\nvar viewTable = [...]viewEntry{\n\t{},\n")
	for _, v := range l.views {
		p("\t{name: %s, access: %s, columns: []Column{\n", strconv.Quote(v.name), v.access.ident)
		writeColumns(&b, v.columns)
		p("\t}},\n")
	}
	p("}\n\n")
	l.tokens().write(&b)
	for _, r := range l.statements {
		p("\n// %sColumns holds the columns of the rows of %s.\nvar %sColumns = []Column{\n", lowerFirst(r.ident), r.name, lowerFirst(r.ident))
		writeColumns(&b, r.columns)
		p("}\n")
	}
	src, err := formatGo(l.path, b.Bytes())
	if err != nil {
		return nil, err
	}
	return outputs{path.Join(listGoDir, "systemviews", "zz_generated.go"): src}, nil
}

// writeRowType writes the type of a row with the columns, whose
// documentation says that it is what, and its method Values.
func writeRowType(b *bytes.Buffer, typ, what string, cols []*columnDef) {
	fmt.Fprintf(b, "// %s is %s, with one field for each column. The linter\n// exhaustruct fails on a literal of it that does not set every field.\n//\n//exhaustruct:enforce\ntype %s[V any] struct {\n", typ, what, typ)
	for _, c := range cols {
		fmt.Fprintf(b, "\t%s V // %s %s\n", c.ident, c.name, c.typeName())
	}
	fmt.Fprintf(b, "}\n\n// Values returns the values of the row, in the order of the columns.\nfunc (r %s[V]) Values() []V {\n\treturn []V{", typ)
	for i, c := range cols {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(b, "r.%s", c.ident)
	}
	b.WriteString("}\n}\n\n")
}

// writeColumns writes the entries of the columns.
func writeColumns(b *bytes.Buffer, cols []*columnDef) {
	for _, c := range cols {
		fmt.Fprintf(b, "\t\t{name: %s, typeName: %s, typ: sqltypes.%s", strconv.Quote(c.name), strconv.Quote(c.typeName()), c.typ.ident)
		if c.element != nil {
			fmt.Fprintf(b, ", element: sqltypes.%s", c.element.ident)
		}
		if c.nullable {
			b.WriteString(", nullable: true")
		}
		fmt.Fprintf(b, ", description: %s},\n", strconv.Quote(c.description))
	}
}

// lowerFirst returns s with its first letter in lower case.
func lowerFirst(s string) string {
	return strings.ToLower(s[:1]) + s[1:]
}
