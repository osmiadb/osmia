package model

import (
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// SQLTypesPath is the repository-relative path of the SQL types list.
const SQLTypesPath = "defs/sqltypes.txtpb"

const valueMessage = "osmia.v1.Value"

var (
	sqlTypeIdents = []string{"Type", "Lookup", "All", "ArgRule", "ResultRule", "Arg", "Result", "ArgOf", "ArgByRule", "ResultOf", "ResultByRule"}
	sqlTypeNameRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]*$`)
)

// SQLTypeList is the validated list of SQL types and argument/result rules.
type SQLTypeList struct {
	path     string
	types    []*SQLType
	byName   map[string]*SQLType
	patterns *PatternSchema
}

// Path returns the slash-separated path of defs/sqltypes.txtpb.
func (l *SQLTypeList) Path() string { return l.path }

// Types returns a copy of the SQL types in list order.
func (l *SQLTypeList) Types() []*SQLType { return slices.Clone(l.types) }

// Lookup returns the SQL type with the given name, if present.
func (l *SQLTypeList) Lookup(name string) (*SQLType, bool) {
	t, ok := l.byName[name]
	return t, ok
}

// Patterns returns the argument and result rule schema.
func (l *SQLTypeList) Patterns() *PatternSchema { return l.patterns }

// SQLType is one validated SQL type.
type SQLType struct {
	name                                  string
	forms                                 []string
	description                           string
	equality, order, key, index, nullable bool
	equalityNote, orderNote, indexNote    string
	literals                              []string
	valueField, valueNote                 string
	ident                                 string
}

// Name returns the SQL type name without arguments.
func (t *SQLType) Name() string { return t.name }

// Ident returns the generated Go identifier of the type.
func (t *SQLType) Ident() string { return t.ident }

// Bare reports whether SQL can write the type without arguments.
func (t *SQLType) Bare() bool { return slices.Contains(t.forms, t.name) }

// Equality reports whether = compares values of this type.
func (t *SQLType) Equality() bool { return t.equality }

// Order reports whether < and > order values of this type.
func (t *SQLType) Order() bool { return t.order }

// Key reports whether primary keys and UNIQUE constraints accept this type.
func (t *SQLType) Key() bool { return t.key }

// Index reports whether indexes accept this type.
func (t *SQLType) Index() bool { return t.index }

// Nullable reports whether Nullable can wrap this type.
func (t *SQLType) Nullable() bool { return t.nullable }

func readSQLTypes(root fs.FS, p string, files *protoregistry.Files) (*SQLTypeList, SourceDoc, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	listFields, err := checkFields(md, fieldSpec{"repeated SqlType types", "types", protoreflect.MessageKind, true}, retiredSpec)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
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
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	patterns, err := readPatternSchema(md.ParentFile())
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	value, err := files.FindDescriptorByName(valueMessage)
	valueMD, ok := value.(protoreflect.MessageDescriptor)
	if err != nil || !ok {
		return nil, SourceDoc{}, fmt.Errorf("%s: the Protobuf files have no message %s, whose fields hold the values of the types", p, valueMessage)
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, SourceDoc{}, err
	}

	l := &SQLTypeList{path: p, byName: map[string]*SQLType{}, patterns: patterns}
	items := msg.Get(listFields[0]).List()
	for i := range items.Len() {
		it := items.Get(i).Message()
		t := &SQLType{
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
			return nil, SourceDoc{}, fmt.Errorf("%s: type %d: %w", p, i+1, err)
		}
		l.types = append(l.types, t)
		l.byName[t.name] = t
	}
	if err := l.checkIdents(); err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	return l, makeSourceDoc(p, md, msg), nil
}

func (l *SQLTypeList) checkType(t *SQLType, value protoreflect.MessageDescriptor) error {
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
	for _, s := range slices.Concat(t.forms, t.literals) {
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
	}{
		{"equality_note", t.equalityNote, t.equality},
		{"order_note", t.orderNote, t.order},
		{"index_note", t.indexNote, t.index},
	} {
		if note.text != "" && !note.has {
			return fmt.Errorf("%s has the field %s, but the type does not have what the note is about", t.name, note.name)
		}
	}
	if err := checkTexts(t.name, slices.Concat([]string{t.description, t.equalityNote, t.orderNote, t.indexNote, t.valueNote}, t.forms, t.literals)...); err != nil {
		return err
	}
	t.ident = GoName(t.name)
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
	return nil
}

func (l *SQLTypeList) checkIdents() error {
	idents := map[string]string{}
	for _, id := range slices.Concat(sqlTypeIdents, DefaultTokenNames.Reserved()) {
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
	for _, r := range slices.Concat(l.patterns.argRules, l.patterns.resultRules) {
		if err := add(r.ident, "the value "+r.name); err != nil {
			return err
		}
	}
	return nil
}
