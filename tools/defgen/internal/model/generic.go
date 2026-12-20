package model

import (
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// FieldKind classifies a field in a generic single-table list.
type FieldKind int

const (
	// FieldString is a scalar string field.
	FieldString FieldKind = iota
	// FieldStrings is a repeated string field.
	FieldStrings
	// FieldEnum is a scalar enum field.
	FieldEnum
)

// Field describes one field of an item in a GenericList.
type Field struct {
	name string
	kind FieldKind
	enum protoreflect.EnumDescriptor
}

// Name returns the protobuf field name.
func (f Field) Name() string { return f.name }

// Kind returns the field kind.
func (f Field) Kind() FieldKind { return f.kind }

// Enum returns the enum descriptor for FieldEnum fields, or nil otherwise.
func (f Field) Enum() protoreflect.EnumDescriptor { return f.enum }

// FieldValue is the sealed value of one item field: StringValue,
// StringsValue, or EnumValue.
type FieldValue interface {
	isFieldValue()
	Texts() []string
}

// StringValue holds a scalar string field value.
type StringValue struct{ val string }

func (StringValue) isFieldValue() {}

// Val returns the string value.
func (v StringValue) Val() string { return v.val }

// Texts returns the string value as a one-element slice.
func (v StringValue) Texts() []string { return []string{v.val} }

// StringsValue holds a repeated string field value.
type StringsValue struct{ vals []string }

func (StringsValue) isFieldValue() {}

// Vals returns a copy of the string slice.
func (v StringsValue) Vals() []string { return slices.Clone(v.vals) }

// Texts returns a copy of the string slice.
func (v StringsValue) Texts() []string { return slices.Clone(v.vals) }

// EnumValue holds a non-zero enum field value.
type EnumValue struct {
	val protoreflect.EnumValueDescriptor
}

func (EnumValue) isFieldValue() {}

// Val returns the enum value descriptor.
func (v EnumValue) Val() protoreflect.EnumValueDescriptor { return v.val }

// Texts returns nil because enum values carry no free text.
func (EnumValue) Texts() []string { return nil }

// GenericList is a validated single-table definition list whose items consist
// of string, repeated string, and enum fields.
type GenericList struct {
	path   string
	name   string
	fields []Field
	items  [][]FieldValue
}

// Path returns the slash-separated path of the .txtpb file.
func (l *GenericList) Path() string { return l.path }

// Name returns the base name of the list without ".txtpb".
func (l *GenericList) Name() string { return l.name }

// Fields returns a copy of the item fields in schema order.
func (l *GenericList) Fields() []Field { return slices.Clone(l.fields) }

// Items returns a copy of the rows in file order.
func (l *GenericList) Items() [][]FieldValue {
	out := make([][]FieldValue, len(l.items))
	for i, row := range l.items {
		out[i] = slices.Clone(row)
	}
	return out
}

// Enums returns the distinct enum descriptors used by fields of l in schema order.
func (l *GenericList) Enums() []protoreflect.EnumDescriptor {
	var out []protoreflect.EnumDescriptor
	for _, f := range l.fields {
		if f.kind == FieldEnum && !slices.Contains(out, f.enum) {
			out = append(out, f.enum)
		}
	}
	return out
}

// Value returns the value of the field with name in item.
func (l *GenericList) Value(item []FieldValue, name string) FieldValue {
	return item[slices.IndexFunc(l.fields, func(f Field) bool { return f.name == name })]
}

type listRule struct {
	fields []Field
	check  func(l *GenericList) error
}

var listRules = map[string]listRule{
	"keys": {
		fields: []Field{
			{name: "name", kind: FieldString},
			{name: "tag", kind: FieldString},
			{name: "parts", kind: FieldStrings},
			{name: "value", kind: FieldString},
			{name: "description", kind: FieldString},
			{name: "encodings", kind: FieldStrings},
			{name: "class", kind: FieldEnum},
		},
		check: checkKeys,
	},
	"metrics": {
		fields: []Field{
			{name: "name", kind: FieldString},
			{name: "type", kind: FieldEnum},
			{name: "labels", kind: FieldStrings},
			{name: "description", kind: FieldString},
			{name: "nodes", kind: FieldEnum},
		},
		check: checkMetrics,
	},
}

func readGenericList(root fs.FS, p string, files *protoregistry.Files) (*GenericList, SourceDoc, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	itemsField, err := checkShape(md)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	itemFields := itemsField.Message().Fields()
	l := &GenericList{
		path: p,
		name: strings.TrimSuffix(path.Base(p), ".txtpb"),
	}
	for i := range itemFields.Len() {
		l.fields = append(l.fields, newField(itemFields.Get(i)))
	}
	values := msg.Get(itemsField).List()
	for i := range values.Len() {
		item := values.Get(i).Message()
		row := make([]FieldValue, itemFields.Len())
		for j, f := range l.fields {
			v, err := f.read(item.Get(itemFields.Get(j)))
			if err != nil {
				return nil, SourceDoc{}, fmt.Errorf("%s: item %d: the field %s %w", p, i+1, f.name, err)
			}
			row[j] = v
		}
		l.items = append(l.items, row)
	}
	if err := l.checkNames(); err != nil {
		return nil, SourceDoc{}, err
	}
	if err := l.checkRules(); err != nil {
		return nil, SourceDoc{}, err
	}
	return l, makeSourceDoc(p, md, msg), nil
}

func newField(fd protoreflect.FieldDescriptor) Field {
	f := Field{name: string(fd.Name()), kind: FieldString}
	switch {
	case fd.Kind() == protoreflect.EnumKind:
		f.kind, f.enum = FieldEnum, fd.Enum()
	case fd.IsList():
		f.kind = FieldStrings
	}
	return f
}

func (f Field) read(v protoreflect.Value) (FieldValue, error) {
	switch f.kind {
	case FieldEnum:
		n := v.Enum()
		ev := f.enum.Values().ByNumber(n)
		switch {
		case n == 0:
			return nil, fmt.Errorf("is not set, or has the zero value of the enum %s; set one of the other values", f.enum.FullName())
		case ev == nil:
			return nil, fmt.Errorf("has the number %d, which is not a value of the enum %s", n, f.enum.FullName())
		}
		return EnumValue{val: ev}, nil
	case FieldStrings:
		vs := v.List()
		out := make([]string, vs.Len())
		for i := range vs.Len() {
			out[i] = vs.Get(i).String()
		}
		return checkLineBreaks(StringsValue{vals: out})
	case FieldString:
	}
	return checkLineBreaks(StringValue{val: v.String()})
}

func checkLineBreaks(v FieldValue) (FieldValue, error) {
	for _, s := range v.Texts() {
		if err := oneLine(s); err != nil {
			return nil, err
		}
	}
	return v, nil
}

func checkShape(md protoreflect.MessageDescriptor) (protoreflect.FieldDescriptor, error) {
	fields := md.Fields()
	if fields.Len() != 2 || !fields.Get(0).IsList() || fields.Get(0).Kind() != protoreflect.MessageKind {
		return nil, fmt.Errorf("the message %s must have exactly two fields: a repeated message that holds the items, and then %q", md.FullName(), retiredSpec.decl)
	}
	if f := fields.Get(1); string(f.Name()) != RetiredField || f.Kind() != protoreflect.StringKind || !f.IsList() {
		return nil, fmt.Errorf("the message %s must have exactly two fields: a repeated message that holds the items, and then %q", md.FullName(), retiredSpec.decl)
	}
	item := fields.Get(0).Message()
	itemFields := item.Fields()
	if itemFields.Len() == 0 || itemFields.Get(0).Name() != "name" {
		return nil, fmt.Errorf("the first field of the message %s must be \"string name\"", item.FullName())
	}
	for i := range itemFields.Len() {
		f := itemFields.Get(i)
		switch {
		case f.Kind() == protoreflect.StringKind:
		case f.Kind() == protoreflect.EnumKind && !f.IsList():
			e := f.Enum()
			for j := range e.Values().Len() {
				if v := e.Values().Get(j); !strings.HasPrefix(string(v.Name()), EnumPrefix(e)) {
					return nil, fmt.Errorf("the value %s of the enum %s must begin with %q, because a cell of the table shows the value without it", v.Name(), e.FullName(), EnumPrefix(e))
				}
			}
		default:
			return nil, fmt.Errorf("the field %s must be a string, a repeated string, or an enum, because it fills one cell of a table", f.FullName())
		}
	}
	if f := itemFields.Get(0); f.IsList() || f.Kind() != protoreflect.StringKind {
		return nil, fmt.Errorf("the first field of the message %s must be \"string name\"", item.FullName())
	}
	return fields.Get(0), nil
}

func (l *GenericList) checkNames() error {
	idents := map[string]string{"Item": "the type Item", "All": "the function All"}
	for _, e := range l.Enums() {
		ids := map[string]string{EnumType(e): "the enum " + string(e.FullName())}
		for _, ev := range EnumValues(e) {
			ids[EnumConst(ev)] = fmt.Sprintf("the value %s of the enum %s", ev.Name(), e.FullName())
		}
		for _, id := range slices.Sorted(maps.Keys(ids)) {
			if other, ok := idents[id]; ok {
				return fmt.Errorf("%s: %s gives the Go identifier %s, which %s also gives", l.path, ids[id], id, other)
			}
			idents[id] = ids[id]
		}
	}
	names := make([]string, len(l.items))
	for i, item := range l.items {
		names[i] = item[0].(StringValue).val
	}
	return checkItemNames(l.path, names, idents)
}

func (l *GenericList) checkRules() error {
	for i, item := range l.items {
		for j, v := range item {
			if slices.ContainsFunc(v.Texts(), linkRE.MatchString) {
				return fmt.Errorf("%s: item %d: the field %s has a Markdown link, but the text of a definition file must not link to the specification", l.path, i+1, l.fields[j].name)
			}
		}
	}
	r, ok := listRules[l.name]
	if !ok {
		return nil
	}
	sameField := func(a, b Field) bool { return a.name == b.name && a.kind == b.kind }
	if !slices.EqualFunc(l.fields, r.fields, sameField) {
		return fmt.Errorf("%s: an item has the fields %s, but an item of this list must have the fields %s", l.path, describeFields(l.fields), describeFields(r.fields))
	}
	return r.check(l)
}

func describeFields(fields []Field) string {
	kinds := map[FieldKind]string{FieldString: "string", FieldStrings: "repeated string", FieldEnum: "enum"}
	out := make([]string, len(fields))
	for i, f := range fields {
		out[i] = f.name + " " + kinds[f.kind]
	}
	return strings.Join(out, ", ")
}
