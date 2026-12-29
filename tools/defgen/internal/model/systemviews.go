package model

import (
	"fmt"
	"io/fs"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

const (
	arrayType = "Array"
)

var (
	notElements      = []string{arrayType, "JSON"}
	systemViewIdents = []string{"View", "Column", "Lookup", "All", "Reader", "Handlers", "NewReaders", "Readers", "SettingGroup", "SettingGroupByName", "IsByteSizeSetting"}
	authSettingViews = map[string]bool{"tokens": true, "token_issuers": true}
)

// SettingGroup is one validated value of osmia.defs.v1.SettingGroup, including
// the zero value (SETTING_GROUP_UNSPECIFIED).
type SettingGroup struct {
	name   string
	short  string
	number int32
	ident  string
	doc    []string
}

// Name returns the protobuf enum value name.
func (g SettingGroup) Name() string { return g.name }

// Short returns the enum value name without its prefix, in lowercase.
func (g SettingGroup) Short() string { return g.short }

// Number returns the numeric enum value.
func (g SettingGroup) Number() int32 { return g.number }

// Ident returns the generated Go constant identifier.
func (g SettingGroup) Ident() string { return g.ident }

// Doc returns a copy of the leading comment lines of the enum value.
func (g SettingGroup) Doc() []string { return slices.Clone(g.doc) }

// IsNone reports whether g is SETTING_GROUP_UNSPECIFIED (0).
func (g SettingGroup) IsNone() bool { return g.number == 0 }

// SystemViewList is the validated list of system views and fixed statement rows.
type SystemViewList struct {
	path          string
	settingGroups []SettingGroup
	views         []*ViewDef
	statements    []*RowsDef
}

// Path returns the slash-separated path of defs/systemviews.txtpb.
func (l SystemViewList) Path() string { return l.path }

// SettingGroups returns a copy of the SettingGroup enum values in declaration order.
func (l SystemViewList) SettingGroups() []SettingGroup {
	out := make([]SettingGroup, len(l.settingGroups))
	for i, g := range l.settingGroups {
		g.doc = slices.Clone(g.doc)
		out[i] = g
	}
	return out
}

// Views returns a copy of the system view definitions.
func (l SystemViewList) Views() []*ViewDef { return slices.Clone(l.views) }

// Statements returns a copy of the statement row definitions.
func (l SystemViewList) Statements() []*RowsDef { return slices.Clone(l.statements) }

// ViewDef is one validated system view.
type ViewDef struct {
	name    string
	ident   string
	columns []*ColumnDef
}

// Name returns the view name without the "system." prefix.
func (v *ViewDef) Name() string { return v.name }

// Ident returns the generated Go identifier of the view.
func (v *ViewDef) Ident() string { return v.ident }

// Columns returns a copy of the view's columns.
func (v *ViewDef) Columns() []*ColumnDef { return slices.Clone(v.columns) }

// SettingColumns returns the view's setting columns in declaration order.
func (v *ViewDef) SettingColumns() []*ColumnDef {
	var out []*ColumnDef
	for _, c := range v.columns {
		if !c.settingGroup.IsNone() {
			out = append(out, c)
		}
	}
	return out
}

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
	name         string
	ident        string
	typ          *SQLType
	element      *SQLType
	nullable     bool
	description  string
	settingGroup SettingGroup
	byteSize     bool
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

// SettingGroup returns the column's setting group (SETTING_GROUP_UNSPECIFIED for non-settings).
func (c *ColumnDef) SettingGroup() SettingGroup { return c.settingGroup }

// ByteSize reports whether the column is a byte-size setting column.
func (c *ColumnDef) ByteSize() bool { return c.byteSize }

// TypeName returns the column type as SQL writes it.
func (c *ColumnDef) TypeName() string {
	name := c.nonNullType()
	if c.nullable {
		name = "Nullable(" + name + ")"
	}
	return name
}

func (c *ColumnDef) nonNullType() string {
	if c.element != nil {
		return c.typ.name + "(" + c.element.name + ")"
	}
	return c.typ.name
}

type systemViewSchema struct {
	list, view, rows, column []protoreflect.FieldDescriptor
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
		fieldSpec{"repeated SystemView views", "views", protoreflect.MessageKind, true},
		fieldSpec{"repeated StatementRows statements", "statements", protoreflect.MessageKind, true},
		retiredSpec,
	); err != nil {
		return s, err
	}
	if s.view, err = checkFields(s.list[0].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"repeated Column columns", "columns", protoreflect.MessageKind, true},
	); err != nil {
		return s, err
	}
	if s.rows, err = checkFields(s.list[1].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"repeated Column columns", "columns", protoreflect.MessageKind, true},
	); err != nil {
		return s, err
	}
	if s.view[1].Message() != s.rows[1].Message() {
		return s, fmt.Errorf("the columns of %s and of %s must be one message", s.view[1].FullName(), s.rows[1].FullName())
	}
	s.column, err = checkFields(s.view[1].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"string type", "type", protoreflect.StringKind, false},
		fieldSpec{"string element", "element", protoreflect.StringKind, false},
		fieldSpec{"bool nullable", "nullable", protoreflect.BoolKind, false},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
		fieldSpec{"SettingGroup setting_group", "setting_group", protoreflect.EnumKind, false},
		fieldSpec{"bool byte_size", "byte_size", protoreflect.BoolKind, false},
	)
	return s, err
}

func readSettingGroups(ed protoreflect.EnumDescriptor) ([]SettingGroup, map[int32]SettingGroup, error) {
	locs := ed.ParentFile().SourceLocations()
	vals := ed.Values()
	groups := make([]SettingGroup, 0, vals.Len())
	byNum := make(map[int32]SettingGroup, vals.Len())
	for i := range vals.Len() {
		ev := vals.Get(i)
		var doc []string
		if raw := strings.TrimSpace(locs.ByDescriptor(ev).LeadingComments); raw != "" {
			for line := range strings.SplitSeq(raw, "\n") {
				doc = append(doc, strings.TrimSpace(line))
			}
		}
		short := ShortName(ev)
		ident := EnumConst(ev)
		if ev.Number() == 0 {
			short = "none"
			ident = "SettingGroupNone"
		}
		sg := SettingGroup{
			name:   string(ev.Name()),
			short:  short,
			number: int32(ev.Number()),
			ident:  ident,
			doc:    doc,
		}
		groups = append(groups, sg)
		byNum[sg.number] = sg
	}
	if zero, ok := byNum[0]; !ok || zero.name != "SETTING_GROUP_UNSPECIFIED" {
		return nil, nil, fmt.Errorf("the enum %s must define SETTING_GROUP_UNSPECIFIED = 0", ed.FullName())
	}
	return groups, byNum, nil
}

func (l *SystemViewList) read(data []byte, md protoreflect.MessageDescriptor, types *SQLTypeList, stmts *StatementList) (protoreflect.Message, error) {
	s, err := systemViewShape(md)
	if err != nil {
		return nil, err
	}
	groups, groupByNum, err := readSettingGroups(s.column[5].Enum())
	if err != nil {
		return nil, err
	}
	l.settingGroups = groups
	msg, err := unmarshal(l.path, md, data)
	if err != nil {
		return nil, err
	}
	retired := map[string]bool{}
	for _, name := range stringValues(msg.Get(s.list[2]).List()) {
		retired[name] = true
	}
	views := msg.Get(s.list[0]).List()
	for i := range views.Len() {
		v, err := l.readView(views.Get(i).Message(), s, types, groupByNum, retired)
		if err != nil {
			return nil, fmt.Errorf("view %d: %w", i+1, err)
		}
		l.views = append(l.views, v)
	}
	statements := msg.Get(s.list[1]).List()
	for i := range statements.Len() {
		r, err := l.readRows(statements.Get(i).Message(), s, types, groupByNum, stmts)
		if err != nil {
			return nil, fmt.Errorf("statement %d: %w", i+1, err)
		}
		l.statements = append(l.statements, r)
	}
	if err := l.checkSettingColumns(); err != nil {
		return nil, err
	}
	if err := l.checkIdents(); err != nil {
		return nil, err
	}
	return msg, nil
}

func (l *SystemViewList) readView(m protoreflect.Message, s systemViewSchema, types *SQLTypeList, groups map[int32]SettingGroup, retired map[string]bool) (*ViewDef, error) {
	v := &ViewDef{name: m.Get(s.view[0]).String()}
	switch {
	case !functionNameRE.MatchString(v.name):
		return nil, fmt.Errorf("the name %q must be lower case letters and digits, with one \"_\" between the words", v.name)
	case slices.ContainsFunc(l.views, func(o *ViewDef) bool { return o.name == v.name }):
		return nil, fmt.Errorf("the name %q is not unique", v.name)
	}
	v.ident = GoName(v.name)
	cols, err := readColumns(m.Get(s.view[1]).List(), s.column, types, groups, true)
	if err != nil {
		return nil, fmt.Errorf("system.%s: %w", v.name, err)
	}
	v.columns = cols
	var prevGroup opt.Val[SettingGroup]
	for i, c := range cols {
		if name := v.name + "." + c.name; retired[name] {
			return nil, fmt.Errorf("system.%s: the column %s is retired; give the column another name, because an old query would read it with the meaning of the column that had the name before", v.name, c.name)
		}
		if c.settingGroup.IsNone() {
			continue
		}
		if prev, ok := prevGroup.Get(); ok && c.settingGroup.number < prev.number {
			return nil, fmt.Errorf("system.%s: column %d (%s) has setting_group %s (%d) after %s (%d); setting columns must appear in non-decreasing setting_group order", v.name, i+1, c.name, c.settingGroup.name, c.settingGroup.number, prev.name, prev.number)
		}
		prevGroup = opt.Some(c.settingGroup)
	}
	return v, nil
}

func (l *SystemViewList) readRows(m protoreflect.Message, s systemViewSchema, types *SQLTypeList, groups map[int32]SettingGroup, stmts *StatementList) (*RowsDef, error) {
	r := &RowsDef{name: m.Get(s.rows[0]).String()}
	switch {
	case !slices.ContainsFunc(stmts.statements, func(st *StatementDef) bool { return st.name == r.name }):
		return nil, fmt.Errorf("%q is not a statement of the list %s", r.name, stmts.path)
	case slices.ContainsFunc(l.statements, func(o *RowsDef) bool { return o.name == r.name }):
		return nil, fmt.Errorf("the name %q is not unique", r.name)
	}
	r.ident = StatementIdent(r.name)
	cols, err := readColumns(m.Get(s.rows[1]).List(), s.column, types, groups, false)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", r.name, err)
	}
	r.columns = cols
	return r, nil
}

func readColumns(list protoreflect.List, f []protoreflect.FieldDescriptor, types *SQLTypeList, groups map[int32]SettingGroup, allowSettings bool) ([]*ColumnDef, error) {
	if list.Len() == 0 {
		return nil, fmt.Errorf("it has no column")
	}
	var cols []*ColumnDef
	for i := range list.Len() {
		m := list.Get(i).Message()
		groupNum := int32(m.Get(f[5]).Enum())
		sg, ok := groups[groupNum]
		if !ok {
			return nil, fmt.Errorf("column %d: %s has unknown setting_group %d", i+1, m.Get(f[0]).String(), groupNum)
		}
		byteSize := m.Get(f[6]).Bool()
		if !allowSettings && (!sg.IsNone() || byteSize) {
			return nil, fmt.Errorf("column %d: %s sets setting_group or byte_size, which statement rows do not allow", i+1, m.Get(f[0]).String())
		}
		c := &ColumnDef{
			name:         m.Get(f[0]).String(),
			nullable:     m.Get(f[3]).Bool(),
			description:  m.Get(f[4]).String(),
			settingGroup: sg,
			byteSize:     byteSize,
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
	if c.byteSize {
		if c.settingGroup.IsNone() {
			return fmt.Errorf("%s has byte_size true, but only a setting column with a setting_group can set byte_size", c.name)
		}
		if c.typ.name != "UINT64" {
			return fmt.Errorf("%s has byte_size true with type %s, but a byte_size setting must have type UINT64", c.name, c.typ.name)
		}
	}
	if c.description == "" {
		return fmt.Errorf("%s has no description; say what a value of the column is", c.name)
	}
	return checkTexts(c.name, c.description)
}

func (l *SystemViewList) checkSettingColumns() error {
	type settingSig struct {
		view     string
		typ      string
		group    SettingGroup
		byteSize bool
	}
	schemaSeen := map[string]settingSig{}
	groupSeen := map[string]settingSig{}
	for _, v := range l.views {
		isAuth := authSettingViews[v.name]
		for _, c := range v.columns {
			if c.settingGroup.IsNone() {
				continue
			}
			sig := settingSig{view: v.name, typ: c.nonNullType(), group: c.settingGroup, byteSize: c.byteSize}
			if prev, ok := groupSeen[c.name]; ok && prev.group.number != sig.group.number {
				return fmt.Errorf("setting column %s has setting_group %s in system.%s and %s in system.%s; shared setting column names must share one setting_group", c.name, prev.group.name, prev.view, sig.group.name, sig.view)
			}
			groupSeen[c.name] = sig
			if isAuth {
				continue
			}
			if prev, ok := schemaSeen[c.name]; ok {
				if prev.typ != sig.typ || prev.byteSize != sig.byteSize {
					return fmt.Errorf("setting column %s disagrees between system.%s (%s, %s, byte_size=%t) and system.%s (%s, %s, byte_size=%t); shared setting columns must have identical type, setting_group, and byte_size",
						c.name, prev.view, prev.typ, prev.group.name, prev.byteSize, sig.view, sig.typ, sig.group.name, sig.byteSize)
				}
				continue
			}
			schemaSeen[c.name] = sig
		}
	}
	return nil
}

func (l *SystemViewList) checkIdents() error {
	idents := map[string]string{}
	for _, id := range slices.Concat(systemViewIdents, DefaultTokenNames().Reserved()) {
		idents[id] = "the Go code of the list"
	}
	for _, sg := range l.settingGroups {
		idents[sg.ident] = "the Go code of the list"
	}
	add := func(id, item string) error {
		if other, ok := idents[id]; ok {
			return fmt.Errorf("%s gives the Go identifier %s, which %s also gives", item, id, other)
		}
		idents[id] = item
		return nil
	}
	for _, v := range l.views {
		if err := add(v.ident, "the view system."+v.name); err != nil {
			return err
		}
		if err := add(v.ident+"Row", "the view system."+v.name); err != nil {
			return err
		}
		if len(v.SettingColumns()) > 0 {
			if err := add(v.ident+"Settings", "the view system."+v.name); err != nil {
				return err
			}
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
