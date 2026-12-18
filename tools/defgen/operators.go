package main

import (
	"bytes"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// groupTables maps the name of a group of operators, without the prefix of
// the enum, to the table that shows its operators, or to "" when only the
// precedence list includes them.
var groupTables = map[string]string{"string": "string", "json": "json", "access": ""}

// The values of the Fixity enum without the prefix.
const (
	fixityPrefix = "prefix"
	fixityInfix  = "infix"
)

// operatorIdents are the identifiers that the Go code of the list of the
// operators declares for itself, other than the constants of its enums. No
// operator and no level can give one of them.
var operatorIdents = []string{"Fixity", "Associativity", "Operator", "Form", "Forms", "FormKernels", "Kernels", "Level", "All", "Levels"}

// operatorList is the list of the operators that defgen has read and
// checked.
type operatorList struct {
	path      string
	types     *sqlTypeList
	fixities  []*enumText
	groups    []*enumText
	assocs    []*enumText
	tables    []*enumText
	operators []*operatorDef
	forms     []*opFormDef
	levels    []*levelDef
}

// operatorDef is one operator.
type operatorDef struct {
	name, ident string
	syntax      []string
	fixity      *enumText
	level       *levelDef
	group       *enumText
	operandRule *enumText
	result      *resultRef
	description string
	usage       string
	forms       []*opFormDef
}

// opFormDef is one form of an operator.
type opFormDef struct {
	op          *operatorDef
	operands    []*sqlType
	result      resultRef
	description string
	table       *enumText
	method      string // the name of the method of the interface Forms
}

// levelDef is one level of precedence.
type levelDef struct {
	name, ident string
	assoc       *enumText
	operators   []*operatorDef
}

// readOperators reads and checks the list of the operators in the .txtpb file
// at p of root. The forms name the types of the list of the types, so it
// reads that list too.
func readOperators(root fs.FS, p string, files *protoregistry.Files) (source, error) {
	types, err := readSQLTypes(root, sqlTypesPath, files)
	if err != nil {
		return nil, err
	}
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, err
	}
	lf, err := checkFields(md,
		fieldSpec{"repeated Operator operators", "operators", protoreflect.MessageKind, true},
		fieldSpec{"repeated OperatorForm forms", "forms", protoreflect.MessageKind, true},
		fieldSpec{"repeated Level levels", "levels", protoreflect.MessageKind, true},
		retiredSpec,
	)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	of, err := checkFields(lf[0].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"repeated string syntax", "syntax", protoreflect.StringKind, true},
		fieldSpec{"Fixity fixity", "fixity", protoreflect.EnumKind, false},
		fieldSpec{"string level", "level", protoreflect.StringKind, false},
		fieldSpec{"OperatorGroup group", "group", protoreflect.EnumKind, false},
		fieldSpec{"ArgRule operand_rule", "operand_rule", protoreflect.EnumKind, false},
		fieldSpec{"ResultType result", "result", protoreflect.MessageKind, false},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
		fieldSpec{"string usage", "usage", protoreflect.StringKind, false},
	)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	ff, err := checkFields(lf[1].Message(),
		fieldSpec{"string operator", "operator", protoreflect.StringKind, false},
		fieldSpec{"repeated string operands", "operands", protoreflect.StringKind, true},
		fieldSpec{"ResultType result", "result", protoreflect.MessageKind, false},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
		fieldSpec{"FormTable table", "table", protoreflect.EnumKind, false},
	)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	vf, err := checkFields(lf[2].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"Associativity associativity", "associativity", protoreflect.EnumKind, false},
	)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	for _, f := range []protoreflect.FieldDescriptor{of[6], ff[2]} {
		if err := checkPatternMessage(f, types.patterns.result); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
	}
	if of[5].Enum().FullName() != types.patterns.argRule.Enum().FullName() {
		return nil, fmt.Errorf("%s: the field %s must be a %s", p, of[5].FullName(), types.patterns.argRule.Enum().FullName())
	}
	l := &operatorList{path: p, types: types}
	for _, e := range []struct {
		out *[]*enumText
		ed  protoreflect.EnumDescriptor
	}{{&l.fixities, of[2].Enum()}, {&l.groups, of[4].Enum()}, {&l.assocs, vf[1].Enum()}, {&l.tables, ff[4].Enum()}} {
		if *e.out, err = readEnumTexts(e.ed); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, err
	}
	levels := msg.Get(lf[2]).List()
	for i := range levels.Len() {
		m := levels.Get(i).Message()
		v := &levelDef{name: m.Get(vf[0]).String(), assoc: byNumber(l.assocs, m.Get(vf[1]).Enum())}
		switch {
		case !functionNameRE.MatchString(v.name):
			return nil, fmt.Errorf("%s: level %d: the name %q must be lower case letters and digits, with one \"_\" between the words", p, i+1, v.name)
		case l.level(v.name) != nil:
			return nil, fmt.Errorf("%s: level %d: the name %q is not unique", p, i+1, v.name)
		case v.assoc == nil:
			return nil, fmt.Errorf("%s: level %d: %s has no associativity; set the field associativity", p, i+1, v.name)
		}
		v.ident = "Level" + goName(v.name)
		l.levels = append(l.levels, v)
	}
	ops := msg.Get(lf[0]).List()
	for i := range ops.Len() {
		o, err := l.readOperator(ops.Get(i).Message(), of)
		if err != nil {
			return nil, fmt.Errorf("%s: operator %d: %w", p, i+1, err)
		}
		l.operators = append(l.operators, o)
		o.level.operators = append(o.level.operators, o)
	}
	forms := msg.Get(lf[1]).List()
	for i := range forms.Len() {
		f, err := l.readForm(forms.Get(i).Message(), ff)
		if err != nil {
			return nil, fmt.Errorf("%s: form %d: %w", p, i+1, err)
		}
		l.forms = append(l.forms, f)
		f.op.forms = append(f.op.forms, f)
	}
	if err := l.checkGroups(); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	return l, nil
}

// level returns the level with the name, or nil.
func (l *operatorList) level(name string) *levelDef {
	for _, v := range l.levels {
		if v.name == name {
			return v
		}
	}
	return nil
}

// operator returns the operator with the name, or nil.
func (l *operatorList) operator(name string) *operatorDef {
	for _, o := range l.operators {
		if o.name == name {
			return o
		}
	}
	return nil
}

// readOperator reads and checks one operator.
func (l *operatorList) readOperator(m protoreflect.Message, f []protoreflect.FieldDescriptor) (*operatorDef, error) {
	o := &operatorDef{
		name:        m.Get(f[0]).String(),
		syntax:      stringValues(m.Get(f[1]).List()),
		fixity:      byNumber(l.fixities, m.Get(f[2]).Enum()),
		level:       l.level(m.Get(f[3]).String()),
		group:       byNumber(l.groups, m.Get(f[4]).Enum()),
		description: m.Get(f[7]).String(),
		usage:       m.Get(f[8]).String(),
	}
	if !functionNameRE.MatchString(o.name) {
		return nil, fmt.Errorf("the name %q must be lower case letters and digits, with one \"_\" between the words", o.name)
	}
	o.ident = goName(o.name)
	if l.operator(o.name) != nil {
		return nil, fmt.Errorf("the name %q is not unique", o.name)
	}
	switch {
	case len(o.syntax) == 0:
		return nil, fmt.Errorf("%s has no syntax; give how SQL writes it", o.name)
	case o.fixity == nil:
		return nil, fmt.Errorf("%s has no fixity; set the field fixity", o.name)
	case o.level == nil:
		return nil, fmt.Errorf("the level %q of %s is not a level of the list", m.Get(f[3]).String(), o.name)
	case o.group == nil:
		return nil, fmt.Errorf("%s has no group; set the field group, the row of the documents that shows it", o.name)
	}
	for i, s := range o.syntax {
		if s == "" || strings.Contains(s, "`") || slices.Contains(o.syntax[:i], s) {
			return nil, fmt.Errorf("the syntax %q of %s must not be empty, must have no \"`\", and must be unique", s, o.name)
		}
	}
	if strings.Contains(o.usage, "`") {
		return nil, fmt.Errorf("the usage %q of %s has \"`\", but the table shows it in a code span", o.usage, o.name)
	}
	if err := checkTexts(o.name, append([]string{o.description, o.usage}, o.syntax...)...); err != nil {
		return nil, err
	}
	if m.Has(f[5]) {
		if o.operandRule = byNumber(l.types.patterns.argRules, m.Get(f[5]).Enum()); o.operandRule == nil {
			return nil, fmt.Errorf("%s: the operand_rule must be a value of %s other than the zero value", o.name, f[5].Enum().FullName())
		}
	}
	if m.Has(f[6]) {
		r, err := l.types.readResult(m.Get(f[6]).Message())
		if err != nil {
			return nil, fmt.Errorf("%s: the result: %w", o.name, err)
		}
		o.result = &r
	}
	return o, nil
}

// readForm reads and checks one form of an operator.
func (l *operatorList) readForm(m protoreflect.Message, f []protoreflect.FieldDescriptor) (*opFormDef, error) {
	name := m.Get(f[0]).String()
	form := &opFormDef{op: l.operator(name), description: m.Get(f[3]).String(), table: byNumber(l.tables, m.Get(f[4]).Enum())}
	switch {
	case form.op == nil:
		return nil, fmt.Errorf("the operator %q is not an operator of the list", name)
	case form.table == nil:
		return nil, fmt.Errorf("a form of %s has no table; set the field table", name)
	case form.op.operandRule != nil || form.op.result != nil:
		return nil, fmt.Errorf("the operator %s has forms, so it must have no operand_rule and no result; its forms give them", name)
	}
	if err := checkTexts(name, form.description); err != nil {
		return nil, err
	}
	operands := stringValues(m.Get(f[1]).List())
	want := 2
	if form.op.fixity.short != fixityInfix {
		want = 1
	}
	if len(operands) != want {
		return nil, fmt.Errorf("a form of %s has %d operands, but a %s operator has %d", name, len(operands), form.op.fixity.short, want)
	}
	form.method = form.op.ident
	for _, n := range operands {
		t := l.types.byName[n]
		if t == nil {
			return nil, fmt.Errorf("a form of %s: the type %q is not a type of the list %s", name, n, l.types.path)
		}
		form.operands = append(form.operands, t)
		form.method += t.ident
	}
	for _, other := range form.op.forms {
		if slices.Equal(other.operands, form.operands) {
			return nil, fmt.Errorf("%s has two forms with the operands %s; a use could not choose one of them", name, form.text())
		}
	}
	if !m.Has(f[2]) {
		return nil, fmt.Errorf("the form %s has no result; give the type of the result", form.text())
	}
	r, err := l.types.readResult(m.Get(f[2]).Message())
	if err != nil {
		return nil, fmt.Errorf("the form %s: the result: %w", form.text(), err)
	}
	form.result = r
	return form, nil
}

// text returns how SQL writes a use of the form, such as "DATE - INTERVAL".
func (f *opFormDef) text() string {
	names := make([]string, len(f.operands))
	for i, t := range f.operands {
		names[i] = t.name
	}
	switch f.op.fixity.short {
	case fixityInfix:
		return names[0] + " " + f.op.syntax[0] + " " + names[1]
	case fixityPrefix:
		if op := f.op.syntax[0]; unicode.IsLetter(rune(op[len(op)-1])) {
			return op + " " + names[0]
		}
		return f.op.syntax[0] + names[0]
	}
	return names[0] + " " + f.op.syntax[0]
}

// checkGroups checks that each table can show its operators: a row of the
// table of the operators and of the table of the strings has the types of the
// operands, and a row of the table of JSON has a usage and the type of the
// result. It also checks that each level and each group has an operator, and
// that the operators, the levels, and the forms give distinct Go identifiers.
func (l *operatorList) checkGroups() error {
	for _, g := range l.groups {
		table, own := groupTables[g.short]
		if !slices.ContainsFunc(l.operators, func(o *operatorDef) bool { return o.group == g }) {
			return fmt.Errorf("the group %s has no operator", g.name)
		}
		for _, o := range l.operators {
			switch {
			case o.group != g:
			case (!own || table == "string") && o.operandRule == nil && len(o.forms) == 0:
				return fmt.Errorf("the operator %s has no forms and no operand_rule, but the table of its group shows the types of its operands", o.name)
			case table == "json" && (o.usage == "" || o.result == nil):
				return fmt.Errorf("the operator %s has no usage or no result, but the table of its group shows them", o.name)
			}
		}
	}
	for _, v := range l.levels {
		if len(v.operators) == 0 {
			return fmt.Errorf("the level %s has no operator", v.name)
		}
	}
	idents := map[string]string{}
	for _, id := range append(slices.Clone(operatorIdents), l.tokens().reserved()...) {
		idents[id] = "the Go code of the list"
	}
	for _, values := range [][]*enumText{l.fixities, l.assocs} {
		for _, v := range values {
			idents[v.ident] = "the value " + v.name
		}
	}
	add := func(id, item string) error {
		if other, ok := idents[id]; ok {
			return fmt.Errorf("%s gives the Go identifier %s, which %s also gives", item, id, other)
		}
		idents[id] = item
		return nil
	}
	for _, o := range l.operators {
		if err := add(o.ident, "the operator "+o.name); err != nil {
			return err
		}
	}
	for _, v := range l.levels {
		if err := add(v.ident, "the level "+v.name); err != nil {
			return err
		}
	}
	methods := map[string]string{}
	for _, f := range l.forms {
		if other, ok := methods[f.method]; ok {
			return fmt.Errorf("the form %s gives the method %s, which the form %s also gives", f.text(), f.method, other)
		}
		methods[f.method] = f.text()
	}
	return nil
}

// tokens returns the Go code of the list that every list of tokens has.
func (l *operatorList) tokens() tokenTable {
	t := tokenTable{
		names: defaultTableNames, token: "Operator", recv: "o", item: "operator", items: "operators",
		entries: "operatorTable", entry: "operatorEntry", identName: "name", identDoc: "the name of the operator, as Name returns it",
	}
	for _, o := range l.operators {
		t.idents = append(t.idents, o.ident)
	}
	return t
}

// goFiles returns the Go package of the list.
func (l *operatorList) goFiles() (outputs, error) {
	var b bytes.Buffer
	p := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	p("// Code generated by tools/defgen from %s. DO NOT EDIT.\n\n", l.path)
	p(`// Package operators holds the operators of SQL, their forms, and the levels
// of their precedence.
//
// The interface Forms has one method for each form of each operator. The code
// that computes the operators implements it, so that it has a kernel for each
// form: a type that lacks a method does not compile as a Forms.
package operators

import (
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
)

`)
	writeGoEnum(&b, "Fixity", "Fixity is where an operator stands among its operands.", l.fixities)
	writeGoEnum(&b, "Associativity", "Associativity is how a level applies a chain of its operators.", l.assocs)
	p(`// Operator is one operator of SQL. Code outside this package can make only
// the zero value, which is not an operator of the list.
type Operator struct {
	i int
}

// Name returns the name of the operator, in lower case.
func (o Operator) Name() string { return operatorTable[o.i].name }

// Syntax returns how SQL writes the operator. The spellings after the first
// one mean the same. "[NOT]" marks a NOT that the operator can have.
func (o Operator) Syntax() []string { return slices.Clone(operatorTable[o.i].syntax) }

// Fixity returns where the operator stands among its operands.
func (o Operator) Fixity() Fixity { return operatorTable[o.i].fixity }

// Level returns the level of the precedence of the operator.
func (o Operator) Level() Level { return operatorTable[o.i].level }

// OperandRule returns the rule that gives the types of the operands of an
// operator that takes every type with a capability. The operands of one use
// have the same type. The second result is false for an operator with forms,
// and for an operator whose types are rules of its own.
func (o Operator) OperandRule() (sqltypes.ArgRule, bool) {
	return operatorTable[o.i].operandRule, operatorTable[o.i].operandRule != 0
}

// Result returns the type of the result of an operator with no forms. The
// second result is false when the list does not give it.
func (o Operator) Result() (sqltypes.Result, bool) {
	return operatorTable[o.i].result, operatorTable[o.i].hasResult
}

// Forms returns the forms of the operator, in the order of the list.
func (o Operator) Forms() []Form { return slices.Clone(operatorTable[o.i].forms) }

// Form returns the form of the operator whose operands have the types, in
// order. The second result is false when the operator has no such form.
func (o Operator) Form(operands ...sqltypes.Type) (Form, bool) {
	for _, f := range operatorTable[o.i].forms {
		if slices.Equal(formTable[f.i].operands, operands) {
			return f, true
		}
	}
	return Form{}, false
}

// Form is one form of an operator: the types of its operands, and the type of
// its result. Code outside this package can make only the zero value, which
// is not a form of the list.
type Form struct {
	i int
}

// Operator returns the operator of the form.
func (f Form) Operator() Operator { return formTable[f.i].operator }

// Operands returns the type of each operand, in order. A type with arguments
// stands for every type with its name.
func (f Form) Operands() []sqltypes.Type { return slices.Clone(formTable[f.i].operands) }

// Result returns the type of the result.
func (f Form) Result() sqltypes.Result { return formTable[f.i].result }

// Kernels holds the kernel of each form.
type Kernels[K any] struct {
	k []K
}

// Of returns the kernel of the form f.
func (ks Kernels[K]) Of(f Form) K { return ks.k[f.i] }

// Level is one level of precedence. Code outside this package can make only
// the zero value, which is not a level of the list.
type Level struct {
	i int
}

// Name returns the name of the level, in lower case.
func (v Level) Name() string { return levelTable[v.i].name }

// Associativity returns how the level applies a chain of its operators.
func (v Level) Associativity() Associativity { return levelTable[v.i].associativity }

// Precedence returns the place of the level: 1 for the level that binds least
// tightly, and a larger number for a level that binds more tightly.
func (v Level) Precedence() int { return len(levelTable) - v.i }

// Operators returns the operators of the level, in the order of the list.
func (v Level) Operators() []Operator { return slices.Clone(levelTable[v.i].operators) }

`)
	p("// Forms is the code that computes the operators. It has one method for each\n// form, which returns the kernel of the form.\ntype Forms[K any] interface {\n")
	for _, f := range l.forms {
		p("\t// %s returns the kernel of %s.\n\t%s(f Form) K\n", f.method, f.text(), f.method)
	}
	p("}\n\n// FormKernels returns the kernel of each form.\nfunc FormKernels[K any](impl Forms[K]) Kernels[K] {\n\tks := Kernels[K]{k: make([]K, len(formTable))}\n")
	for i, f := range l.forms {
		p("\tks.k[%d] = impl.%s(Form{%d})\n", i+1, f.method, i+1)
	}
	p("\treturn ks\n}\n\n")
	p("// All returns every operator, in the order of the list.\nfunc All() []Operator {\n\treturn []Operator{")
	for i, o := range l.operators {
		if i > 0 {
			p(", ")
		}
		p("%s", o.ident)
	}
	p("}\n}\n\n")
	p("// Levels returns every level, from the level that binds most tightly.\nfunc Levels() []Level {\n\treturn []Level{")
	for i, v := range l.levels {
		if i > 0 {
			p(", ")
		}
		p("%s", v.ident)
	}
	p("}\n}\n\n")
	p("// The operators of the list, in the order of the list.\nvar (\n")
	for i, o := range l.operators {
		p("\t%s = Operator{%d} // %s\n", o.ident, i+1, strings.Join(o.syntax, " "))
	}
	p(")\n\n// The levels of the list, from the level that binds most tightly.\nvar (\n")
	for i, v := range l.levels {
		p("\t%s = Level{%d}\n", v.ident, i+1)
	}
	p(")\n\n")
	p("type operatorEntry struct {\n\tname string\n\tsyntax []string\n\tfixity Fixity\n\tlevel Level\n\toperandRule sqltypes.ArgRule\n\tresult sqltypes.Result\n\thasResult bool\n\tforms []Form\n}\n\n")
	p("type formEntry struct {\n\toperator Operator\n\toperands []sqltypes.Type\n\tresult sqltypes.Result\n}\n\n")
	p("type levelEntry struct {\n\tname string\n\tassociativity Associativity\n\toperators []Operator\n}\n\n")
	p("// operatorTable holds the operators. Its first entry is the zero value of\n// Operator.\nvar operatorTable = [...]operatorEntry{\n\t{},\n")
	for _, o := range l.operators {
		syntax := make([]string, len(o.syntax))
		for i, s := range o.syntax {
			syntax[i] = strconv.Quote(s)
		}
		p("\t{name: %s, syntax: []string{%s}, fixity: %s, level: %s", strconv.Quote(o.name), strings.Join(syntax, ", "), o.fixity.ident, o.level.ident)
		if o.operandRule != nil {
			p(", operandRule: sqltypes.%s", o.operandRule.ident)
		}
		if o.result != nil {
			p(", result: %s, hasResult: true", o.result.goValue())
		}
		if len(o.forms) > 0 {
			forms := make([]string, len(o.forms))
			for i, f := range o.forms {
				forms[i] = fmt.Sprintf("{%d}", slices.Index(l.forms, f)+1)
			}
			p(", forms: []Form{%s}", strings.Join(forms, ", "))
		}
		p("},\n")
	}
	p("}\n\n// formTable holds the forms. Its first entry is the zero value of Form.\nvar formTable = [...]formEntry{\n\t{},\n")
	for _, f := range l.forms {
		types := make([]string, len(f.operands))
		for i, t := range f.operands {
			types[i] = "sqltypes." + t.ident
		}
		p("\t{operator: %s, operands: []sqltypes.Type{%s}, result: %s}, // %s\n", f.op.ident, strings.Join(types, ", "), f.result.goValue(), f.text())
	}
	p("}\n\n// levelTable holds the levels. Its first entry is the zero value of Level.\nvar levelTable = [...]levelEntry{\n\t{},\n")
	for _, v := range l.levels {
		ops := make([]string, len(v.operators))
		for i, o := range v.operators {
			ops[i] = o.ident
		}
		p("\t{name: %s, associativity: %s, operators: []Operator{%s}},\n", strconv.Quote(v.name), v.assoc.ident, strings.Join(ops, ", "))
	}
	p("}\n\n")
	l.tokens().write(&b)
	src, err := formatGo(l.path, b.Bytes())
	if err != nil {
		return nil, err
	}
	return outputs{path.Join(listGoDir, "operators", "zz_generated.go"): src}, nil
}
