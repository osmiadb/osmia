package model

import (
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"unicode"

	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

var groupTables = map[string]string{"string": "string", "json": "json", "access": ""}

const (
	fixityPrefix = "prefix"
	fixityInfix  = "infix"
)

var operatorIdents = []string{"Fixity", "Associativity", "Operator", "Form", "Forms", "FormKernels", "Kernels", "Level", "All", "Levels"}

// OperatorList is the validated list of SQL operators, forms, and precedence levels.
type OperatorList struct {
	path      string
	fixities  []EnumText
	groups    []EnumText
	assocs    []EnumText
	tables    []EnumText
	operators []*OperatorDef
	forms     []*OpFormDef
	levels    []*LevelDef
}

// Path returns the slash-separated path of defs/operators.txtpb.
func (l *OperatorList) Path() string { return l.path }

// Fixities returns a copy of the Fixity enum values.
func (l *OperatorList) Fixities() []EnumText { return cloneEnumTexts(l.fixities) }

// Groups returns a copy of the OperatorGroup enum values.
func (l *OperatorList) Groups() []EnumText { return cloneEnumTexts(l.groups) }

// Assocs returns a copy of the Associativity enum values.
func (l *OperatorList) Assocs() []EnumText { return cloneEnumTexts(l.assocs) }

// Tables returns a copy of the FormTable enum values.
func (l *OperatorList) Tables() []EnumText { return cloneEnumTexts(l.tables) }

// Operators returns a copy of the validated operator definitions.
func (l *OperatorList) Operators() []*OperatorDef { return slices.Clone(l.operators) }

// Forms returns a copy of the validated operator form definitions.
func (l *OperatorList) Forms() []*OpFormDef { return slices.Clone(l.forms) }

// Levels returns a copy of the validated precedence levels from tightest to loosest.
func (l *OperatorList) Levels() []*LevelDef { return slices.Clone(l.levels) }

// OperatorDef is one validated SQL operator.
type OperatorDef struct {
	name        string
	ident       string
	syntax      []string
	fixity      EnumText
	level       *LevelDef
	group       EnumText
	operandRule opt.Val[EnumText]
	result      ResultRef
	description string
	usage       string
	forms       []*OpFormDef
}

// Name returns the lowercase operator name.
func (o *OperatorDef) Name() string { return o.name }

// Ident returns the generated Go identifier of the operator.
func (o *OperatorDef) Ident() string { return o.ident }

// Syntax returns a copy of the SQL spellings for the operator.
func (o *OperatorDef) Syntax() []string { return slices.Clone(o.syntax) }

// Fixity returns the fixity enum value.
func (o *OperatorDef) Fixity() EnumText { return o.fixity }

// Level returns the precedence level.
func (o *OperatorDef) Level() *LevelDef { return o.level }

// Group returns the operator group enum value.
func (o *OperatorDef) Group() EnumText { return o.group }

// OperandRule returns the operand ArgRule, if set.
func (o *OperatorDef) OperandRule() (EnumText, bool) { return o.operandRule.Get() }

// Result returns the operator result type or rule, if set.
func (o *OperatorDef) Result() (ResultRef, bool) { return o.result, o.result != nil }

// Description returns the operator description.
func (o *OperatorDef) Description() string { return o.description }

// Usage returns the usage example string, or "".
func (o *OperatorDef) Usage() string { return o.usage }

// Forms returns a copy of the operator's forms.
func (o *OperatorDef) Forms() []*OpFormDef { return slices.Clone(o.forms) }

// OpFormDef is one validated typed form of an operator.
type OpFormDef struct {
	index       int
	op          *OperatorDef
	operands    []*SQLType
	result      ResultRef
	description string
	table       EnumText
	method      string
}

// Index returns the 1-based position of the form in the operator list.
func (f *OpFormDef) Index() int { return f.index }

// Operator returns the owning operator.
func (f *OpFormDef) Operator() *OperatorDef { return f.op }

// Operands returns a copy of the operand SQL types.
func (f *OpFormDef) Operands() []*SQLType { return slices.Clone(f.operands) }

// Result returns the result type or rule.
func (f *OpFormDef) Result() ResultRef { return f.result }

// Description returns the form description.
func (f *OpFormDef) Description() string { return f.description }

// Table returns the documentation table enum value.
func (f *OpFormDef) Table() EnumText { return f.table }

// Method returns the generated Forms interface method name.
func (f *OpFormDef) Method() string { return f.method }

// Text returns how SQL writes a use of the form, such as "DATE - INTERVAL".
func (f *OpFormDef) Text() string {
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

// LevelDef is one validated precedence level.
type LevelDef struct {
	name      string
	ident     string
	assoc     EnumText
	operators []*OperatorDef
}

// Name returns the lowercase level name.
func (v *LevelDef) Name() string { return v.name }

// Ident returns the generated Go identifier of the level.
func (v *LevelDef) Ident() string { return v.ident }

// Assoc returns the associativity enum value.
func (v *LevelDef) Assoc() EnumText { return v.assoc }

// Operators returns a copy of the operators at this precedence level.
func (v *LevelDef) Operators() []*OperatorDef { return slices.Clone(v.operators) }

func readOperators(root fs.FS, p string, files *protoregistry.Files, types *SQLTypeList) (*OperatorList, SourceDoc, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	lf, err := checkFields(md,
		fieldSpec{"repeated Operator operators", "operators", protoreflect.MessageKind, true},
		fieldSpec{"repeated OperatorForm forms", "forms", protoreflect.MessageKind, true},
		fieldSpec{"repeated Level levels", "levels", protoreflect.MessageKind, true},
		retiredSpec,
	)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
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
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	ff, err := checkFields(lf[1].Message(),
		fieldSpec{"string operator", "operator", protoreflect.StringKind, false},
		fieldSpec{"repeated string operands", "operands", protoreflect.StringKind, true},
		fieldSpec{"ResultType result", "result", protoreflect.MessageKind, false},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
		fieldSpec{"FormTable table", "table", protoreflect.EnumKind, false},
	)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	vf, err := checkFields(lf[2].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"Associativity associativity", "associativity", protoreflect.EnumKind, false},
	)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	for _, f := range []protoreflect.FieldDescriptor{of[6], ff[2]} {
		if err := checkPatternMessage(f, types.patterns.result); err != nil {
			return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
		}
	}
	if of[5].Enum().FullName() != types.patterns.argRule.Enum().FullName() {
		return nil, SourceDoc{}, fmt.Errorf("%s: the field %s must be a %s", p, of[5].FullName(), types.patterns.argRule.Enum().FullName())
	}
	l := &OperatorList{path: p}
	for _, e := range []struct {
		out *[]EnumText
		ed  protoreflect.EnumDescriptor
	}{
		{&l.fixities, of[2].Enum()},
		{&l.groups, of[4].Enum()},
		{&l.assocs, vf[1].Enum()},
		{&l.tables, ff[4].Enum()},
	} {
		if *e.out, err = readEnumTexts(e.ed); err != nil {
			return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
		}
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	levels := msg.Get(lf[2]).List()
	for i := range levels.Len() {
		m := levels.Get(i).Message()
		assoc, hasAssoc := byEnumNumber(l.assocs, m.Get(vf[1]).Enum())
		v := &LevelDef{name: m.Get(vf[0]).String(), assoc: assoc}
		switch {
		case !functionNameRE.MatchString(v.name):
			return nil, SourceDoc{}, fmt.Errorf("%s: level %d: the name %q must be lower case letters and digits, with one \"_\" between the words", p, i+1, v.name)
		case l.level(v.name) != nil:
			return nil, SourceDoc{}, fmt.Errorf("%s: level %d: the name %q is not unique", p, i+1, v.name)
		case !hasAssoc:
			return nil, SourceDoc{}, fmt.Errorf("%s: level %d: %s has no associativity; set the field associativity", p, i+1, v.name)
		}
		v.ident = "Level" + GoName(v.name)
		l.levels = append(l.levels, v)
	}
	ops := msg.Get(lf[0]).List()
	for i := range ops.Len() {
		o, err := l.readOperator(ops.Get(i).Message(), of, types)
		if err != nil {
			return nil, SourceDoc{}, fmt.Errorf("%s: operator %d: %w", p, i+1, err)
		}
		l.operators = append(l.operators, o)
		o.level.operators = append(o.level.operators, o)
	}
	forms := msg.Get(lf[1]).List()
	for i := range forms.Len() {
		f, err := l.readForm(forms.Get(i).Message(), ff, types, i+1)
		if err != nil {
			return nil, SourceDoc{}, fmt.Errorf("%s: form %d: %w", p, i+1, err)
		}
		l.forms = append(l.forms, f)
		f.op.forms = append(f.op.forms, f)
	}
	if err := l.checkGroups(); err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	return l, makeSourceDoc(p, md, msg), nil
}

func (l *OperatorList) level(name string) *LevelDef {
	for _, v := range l.levels {
		if v.name == name {
			return v
		}
	}
	return nil
}

func (l *OperatorList) operator(name string) *OperatorDef {
	for _, o := range l.operators {
		if o.name == name {
			return o
		}
	}
	return nil
}

func (l *OperatorList) readOperator(m protoreflect.Message, f []protoreflect.FieldDescriptor, types *SQLTypeList) (*OperatorDef, error) {
	fixity, hasFixity := byEnumNumber(l.fixities, m.Get(f[2]).Enum())
	group, hasGroup := byEnumNumber(l.groups, m.Get(f[4]).Enum())
	o := &OperatorDef{
		name:        m.Get(f[0]).String(),
		syntax:      stringValues(m.Get(f[1]).List()),
		fixity:      fixity,
		level:       l.level(m.Get(f[3]).String()),
		group:       group,
		description: m.Get(f[7]).String(),
		usage:       m.Get(f[8]).String(),
	}
	if !functionNameRE.MatchString(o.name) {
		return nil, fmt.Errorf("the name %q must be lower case letters and digits, with one \"_\" between the words", o.name)
	}
	o.ident = GoName(o.name)
	if l.operator(o.name) != nil {
		return nil, fmt.Errorf("the name %q is not unique", o.name)
	}
	switch {
	case len(o.syntax) == 0:
		return nil, fmt.Errorf("%s has no syntax; give how SQL writes it", o.name)
	case !hasFixity:
		return nil, fmt.Errorf("%s has no fixity; set the field fixity", o.name)
	case o.level == nil:
		return nil, fmt.Errorf("the level %q of %s is not a level of the list", m.Get(f[3]).String(), o.name)
	case !hasGroup:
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
	if err := checkTexts(o.name, slices.Concat([]string{o.description, o.usage}, o.syntax)...); err != nil {
		return nil, err
	}
	if m.Has(f[5]) {
		rule, ok := byEnumNumber(types.patterns.argRules, m.Get(f[5]).Enum())
		if !ok {
			return nil, fmt.Errorf("%s: the operand_rule must be a value of %s other than the zero value", o.name, f[5].Enum().FullName())
		}
		o.operandRule = opt.Some(rule)
	}
	if m.Has(f[6]) {
		r, err := types.readResult(m.Get(f[6]).Message())
		if err != nil {
			return nil, fmt.Errorf("%s: the result: %w", o.name, err)
		}
		o.result = r
	}
	return o, nil
}

func (l *OperatorList) readForm(m protoreflect.Message, f []protoreflect.FieldDescriptor, types *SQLTypeList, idx int) (*OpFormDef, error) {
	name := m.Get(f[0]).String()
	table, hasTable := byEnumNumber(l.tables, m.Get(f[4]).Enum())
	form := &OpFormDef{
		index:       idx,
		op:          l.operator(name),
		description: m.Get(f[3]).String(),
		table:       table,
	}
	switch {
	case form.op == nil:
		return nil, fmt.Errorf("the operator %q is not an operator of the list", name)
	case !hasTable:
		return nil, fmt.Errorf("a form of %s has no table; set the field table", name)
	case form.op.operandRule.IsSome() || form.op.result != nil:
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
		t := types.byName[n]
		if t == nil {
			return nil, fmt.Errorf("a form of %s: the type %q is not a type of the list %s", name, n, types.path)
		}
		form.operands = append(form.operands, t)
		form.method += t.ident
	}
	for _, other := range form.op.forms {
		if slices.Equal(other.operands, form.operands) {
			return nil, fmt.Errorf("%s has two forms with the operands %s; a use could not choose one of them", name, form.Text())
		}
	}
	if !m.Has(f[2]) {
		return nil, fmt.Errorf("the form %s has no result; give the type of the result", form.Text())
	}
	r, err := types.readResult(m.Get(f[2]).Message())
	if err != nil {
		return nil, fmt.Errorf("the form %s: the result: %w", form.Text(), err)
	}
	form.result = r
	return form, nil
}

func (l *OperatorList) checkGroups() error {
	for _, g := range l.groups {
		table, own := groupTables[g.short]
		if !slices.ContainsFunc(l.operators, func(o *OperatorDef) bool { return o.group.name == g.name }) {
			return fmt.Errorf("the group %s has no operator", g.name)
		}
		for _, o := range l.operators {
			switch {
			case o.group.name != g.name:
			case (!own || table == "string") && !o.operandRule.IsSome() && len(o.forms) == 0:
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
	for _, id := range slices.Concat(operatorIdents, DefaultTokenNames.Reserved()) {
		idents[id] = "the Go code of the list"
	}
	for _, values := range [][]EnumText{l.fixities, l.assocs} {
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
			return fmt.Errorf("the form %s gives the method %s, which the form %s also gives", f.Text(), f.method, other)
		}
		methods[f.method] = f.Text()
	}
	return nil
}
