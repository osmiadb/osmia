package main

import (
	"bytes"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// sqlTypesPath is the list of the types of SQL. The lists of the functions
// and of the operators name its types, so their readers read it too.
const sqlTypesPath = "defs/sqltypes.txtpb"

// valueMessage is the message of the API that holds a value of each type.
const valueMessage = "osmia.v1.Value"

// sqlTypeIdents are the identifiers that the Go code of the list of the types
// declares for itself. No type can give one of them.
var sqlTypeIdents = []string{"Type", "Lookup", "All", "ArgRule", "ResultRule", "Arg", "Result", "ArgOf", "ArgByRule", "ResultOf", "ResultByRule"}

// sqlTypeNameRE matches the name of a type: the name that SQL writes, such
// as INT64 or Array.
var sqlTypeNameRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]*$`)

// sqlTypeList is the list of the types that defgen has read and checked, with
// the rules that the signatures of the functions and the operators use.
type sqlTypeList struct {
	path     string
	types    []*sqlType
	byName   map[string]*sqlType
	patterns *patternSchema
}

// sqlType is one type of SQL.
type sqlType struct {
	name                                  string
	forms                                 []string
	description                           string
	equality, order, key, index, nullable bool
	equalityNote, orderNote, indexNote    string
	literals                              []string
	valueField, valueNote                 string
	protoType                             string // the type of the field valueField, as the table shows it, or "" without valueField
	ident                                 string
}

// bare reports whether SQL can write the type without arguments.
func (t *sqlType) bare() bool { return slices.Contains(t.forms, t.name) }

// readSQLTypes reads and checks the list of the types in the .txtpb file at p
// of root.
func readSQLTypes(root fs.FS, p string, files *protoregistry.Files) (*sqlTypeList, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, err
	}
	listFields, err := checkFields(md, fieldSpec{"repeated SqlType types", "types", protoreflect.MessageKind, true}, retiredSpec)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	f, err := checkFields(listFields[0].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"repeated string forms", "forms", protoreflect.StringKind, true},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
		fieldSpec{"bool equality", "equality", protoreflect.BoolKind, false},
		fieldSpec{"string equality_note", "equality_note", protoreflect.StringKind, false},
		fieldSpec{"bool order", "order", protoreflect.BoolKind, false},
		fieldSpec{"string order_note", "order_note", protoreflect.StringKind, false},
		fieldSpec{"bool key", "key", protoreflect.BoolKind, false},
		fieldSpec{"bool index", "index", protoreflect.BoolKind, false},
		fieldSpec{"string index_note", "index_note", protoreflect.StringKind, false},
		fieldSpec{"bool nullable", "nullable", protoreflect.BoolKind, false},
		fieldSpec{"repeated string literals", "literals", protoreflect.StringKind, true},
		fieldSpec{"string value_field", "value_field", protoreflect.StringKind, false},
		fieldSpec{"string value_note", "value_note", protoreflect.StringKind, false},
	)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	patterns, err := readPatternSchema(md.ParentFile())
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	value, err := files.FindDescriptorByName(valueMessage)
	valueMD, ok := value.(protoreflect.MessageDescriptor)
	if err != nil || !ok {
		return nil, fmt.Errorf("%s: the Protobuf files have no message %s, whose fields hold the values of the types", p, valueMessage)
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, err
	}

	l := &sqlTypeList{path: p, byName: map[string]*sqlType{}, patterns: patterns}
	items := msg.Get(listFields[0]).List()
	for i := range items.Len() {
		it := items.Get(i).Message()
		t := &sqlType{
			name:         it.Get(f[0]).String(),
			forms:        stringValues(it.Get(f[1]).List()),
			description:  it.Get(f[2]).String(),
			equality:     it.Get(f[3]).Bool(),
			equalityNote: it.Get(f[4]).String(),
			order:        it.Get(f[5]).Bool(),
			orderNote:    it.Get(f[6]).String(),
			key:          it.Get(f[7]).Bool(),
			index:        it.Get(f[8]).Bool(),
			indexNote:    it.Get(f[9]).String(),
			nullable:     it.Get(f[10]).Bool(),
			literals:     stringValues(it.Get(f[11]).List()),
			valueField:   it.Get(f[12]).String(),
			valueNote:    it.Get(f[13]).String(),
		}
		if err := l.checkType(t, valueMD); err != nil {
			return nil, fmt.Errorf("%s: type %d: %w", p, i+1, err)
		}
		l.types = append(l.types, t)
		l.byName[t.name] = t
	}
	if err := l.checkIdents(); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	return l, nil
}

// checkType checks one type by itself, and against the types before it.
func (l *sqlTypeList) checkType(t *sqlType, value protoreflect.MessageDescriptor) error {
	if !sqlTypeNameRE.MatchString(t.name) {
		return fmt.Errorf("the name %q must be letters and digits, and begin with a letter, as SQL writes the name of a type", t.name)
	}
	if _, dup := l.byName[t.name]; dup {
		return fmt.Errorf("the name %q is not unique", t.name)
	}
	if len(t.forms) == 0 {
		return fmt.Errorf("the type %s has no form; give how SQL writes it", t.name)
	}
	for i, form := range t.forms {
		if form != t.name && (!strings.HasPrefix(form, t.name+"(") || !strings.HasSuffix(form, ")")) {
			return fmt.Errorf("the form %q of %s must be %s, or %s and its arguments in parentheses", form, t.name, t.name, t.name)
		}
		if slices.Contains(t.forms[:i], form) {
			return fmt.Errorf("the form %q of %s is not unique", form, t.name)
		}
	}
	if len(t.literals) == 0 {
		return fmt.Errorf("the type %s has no literal; give an example of a literal of the type", t.name)
	}
	for _, s := range append(slices.Clone(t.forms), t.literals...) {
		if s == "" || strings.Contains(s, "`") {
			return fmt.Errorf("a form or a literal of %s is empty or has \"`\", but the table shows it in a code span", t.name)
		}
	}
	if t.description == "" {
		return fmt.Errorf("the field description of %s is empty", t.name)
	}
	for _, note := range []struct {
		name, text string
		has        bool
	}{{"equality_note", t.equalityNote, t.equality}, {"order_note", t.orderNote, t.order}, {"index_note", t.indexNote, t.index}} {
		if note.text != "" && !note.has {
			return fmt.Errorf("%s has the field %s, but the type does not have what the note is about", t.name, note.name)
		}
	}
	if err := checkTexts(t.name, append([]string{t.description, t.equalityNote, t.orderNote, t.indexNote, t.valueNote}, append(t.forms, t.literals...)...)...); err != nil {
		return err
	}
	t.ident = goName(t.name)
	if t.valueField == "" {
		if t.valueNote == "" {
			return fmt.Errorf("the type %s has neither a value_field nor a value_note; give the field of %s that holds its values, or say in value_note which field holds them", t.name, value.FullName())
		}
		return nil
	}
	fd := value.Fields().ByName(protoreflect.Name(t.valueField))
	if fd == nil || fd.ContainingOneof() == nil {
		return fmt.Errorf("the value_field %q of %s is not a field of a oneof of %s", t.valueField, t.name, value.FullName())
	}
	for _, o := range l.types {
		if o.valueField == t.valueField {
			return fmt.Errorf("the value_field %q of %s is also the value_field of %s; one field holds the values of one type", t.valueField, t.name, o.name)
		}
	}
	t.protoType = protoTypeName(fd, value.ParentFile().Package())
	return nil
}

// checkTexts fails when a text of the item has a line break or a Markdown
// link. A text fills one cell of a table, and goes to the output of
// programs, so it must not link to the specification.
func checkTexts(item string, texts ...string) error {
	for _, s := range texts {
		if err := oneLine(s); err != nil {
			return fmt.Errorf("a text of %s %w", item, err)
		}
		if linkRE.MatchString(s) {
			return fmt.Errorf("a text of %s has a Markdown link, but the text of a definition file must not link to the specification", item)
		}
	}
	return nil
}

// protoTypeName returns the type of the field fd as the table shows it: the
// name of a scalar type, the name of a message of the package pkg without the
// package, or the full name of another message.
func protoTypeName(fd protoreflect.FieldDescriptor, pkg protoreflect.FullName) string {
	if fd.Message() == nil {
		return fd.Kind().String()
	}
	if m := fd.Message(); m.ParentFile().Package() == pkg {
		return string(m.Name())
	}
	return string(fd.Message().FullName())
}

// checkIdents checks that the types and the rules give distinct Go
// identifiers.
func (l *sqlTypeList) checkIdents() error {
	idents := map[string]string{}
	for _, id := range append(slices.Clone(sqlTypeIdents), l.tokens().reserved()...) {
		idents[id] = "the Go code of the list"
	}
	add := func(id, item string) error {
		if other, ok := idents[id]; ok {
			return fmt.Errorf("%s gives the Go identifier %s, which %s also gives", item, id, other)
		}
		idents[id] = item
		return nil
	}
	for _, t := range l.types {
		if err := add(t.ident, "the type "+t.name); err != nil {
			return err
		}
	}
	for _, r := range append(slices.Clone(l.patterns.argRules), l.patterns.resultRules...) {
		if err := add(r.ident, "the value "+r.name); err != nil {
			return err
		}
	}
	return nil
}

// tokens returns the Go code of the list that every list of tokens has.
func (l *sqlTypeList) tokens() tokenTable {
	t := tokenTable{
		names: defaultTableNames, token: "Type", recv: "t", item: "type", items: "types",
		entries: "typeTable", entry: "typeEntry", identName: "name", identDoc: "the name of the type, as Name returns it",
	}
	for _, ty := range l.types {
		t.idents = append(t.idents, ty.ident)
	}
	return t
}

// goFiles returns the Go package of the list.
func (l *sqlTypeList) goFiles() (outputs, error) {
	var b bytes.Buffer
	p := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	p("// Code generated by tools/defgen from %s. DO NOT EDIT.\n\n", l.path)
	p("// Package sqltypes holds the types of SQL, what each type can do, and the\n")
	p("// types that the arguments of the functions, the operands of the operators,\n")
	p("// and their results take.\npackage sqltypes\n\n")

	p("// Type is one type of SQL, without its arguments. Code outside this package\n")
	p("// can make only the zero value, which is not a type of the list.\n")
	p("type Type struct {\n\ti int\n}\n\n")
	p("// Name returns the name of the type, as SQL writes it without arguments.\n")
	p("func (t Type) Name() string { return typeTable[t.i].name }\n\n")
	p("// Equality reports whether = compares two values of the type.\n")
	p("func (t Type) Equality() bool { return typeTable[t.i].equality }\n\n")
	p("// Order reports whether < and > order the values of the type.\n")
	p("func (t Type) Order() bool { return typeTable[t.i].order }\n\n")
	p("// Key reports whether a primary key and a UNIQUE constraint can have the\n// type.\n")
	p("func (t Type) Key() bool { return typeTable[t.i].key }\n\n")
	p("// Index reports whether an index can have the type.\n")
	p("func (t Type) Index() bool { return typeTable[t.i].index }\n\n")
	p("// Nullable reports whether Nullable can hold the type.\n")
	p("func (t Type) Nullable() bool { return typeTable[t.i].nullable }\n\n")
	p("// Lookup returns the type with the name, as SQL writes it without\n")
	p("// arguments. The second result is false when no type has the name.\n")
	p("func Lookup(name string) (Type, bool) {\n\tfor i := 1; i < len(typeTable); i++ {\n")
	p("\t\tif typeTable[i].name == name {\n\t\t\treturn Type{i}, true\n\t\t}\n\t}\n\treturn Type{}, false\n}\n\n")
	p("// All returns every type, in the order of the list.\nfunc All() []Type {\n\treturn []Type{")
	for i, t := range l.types {
		if i > 0 {
			p(", ")
		}
		p("%s", t.ident)
	}
	p("}\n}\n\n")
	p("// The types of the list, in the order of the list.\nvar (\n")
	for i, t := range l.types {
		p("\t%s = Type{%d} // %s\n", t.ident, i+1, t.name)
	}
	p(")\n\n")
	p("type typeEntry struct {\n\tname string\n\tequality, order, key, index, nullable bool\n}\n\n")
	p("// typeTable holds the types. Its first entry is the zero value of Type.\n")
	p("var typeTable = [...]typeEntry{\n\t{},\n")
	for _, t := range l.types {
		p("\t{name: %s, equality: %t, order: %t, key: %t, index: %t, nullable: %t},\n", strconv.Quote(t.name), t.equality, t.order, t.key, t.index, t.nullable)
	}
	p("}\n\n")
	l.tokens().write(&b)
	l.patterns.goSource(&b)
	src, err := formatGo(l.path, b.Bytes())
	if err != nil {
		return nil, err
	}
	return outputs{path.Join(listGoDir, "sqltypes", "zz_generated.go"): src}, nil
}
