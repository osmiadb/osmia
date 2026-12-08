package main

import (
	"bytes"
	"fmt"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// The messages of the schema of the list of the types that the lists of the
// functions and of the operators use for the types of arguments, operands,
// and results.
const (
	argTypeMessage    = "ArgType"
	resultTypeMessage = "ResultType"
)

// patternSchema holds the messages and the rules of the types of arguments
// and of results.
type patternSchema struct {
	arg, result                     protoreflect.MessageDescriptor
	argType, argRule, argForm       protoreflect.FieldDescriptor
	resultType, resultRule, nullFld protoreflect.FieldDescriptor
	argRules, resultRules           []*enumText
}

// enumText is one value of an enum whose comment holds the text of a table.
// The first line of the comment is the text, and the lines after it, which
// can be none, say what the value means.
type enumText struct {
	enum   protoreflect.FullName // the enum that has the value
	name   string                // the name of the value in the schema
	short  string                // the name without the prefix of the enum, in lower case
	number int32
	text   string
	doc    []string
	ident  string // the name of the Go constant
}

// readPatternSchema reads the messages of the types of arguments and of
// results from the file of the schema of the list of the types.
func readPatternSchema(file protoreflect.FileDescriptor) (*patternSchema, error) {
	s := &patternSchema{
		arg:    file.Messages().ByName(argTypeMessage),
		result: file.Messages().ByName(resultTypeMessage),
	}
	if s.arg == nil || s.result == nil {
		return nil, fmt.Errorf("the file %s must have the messages %s and %s, the types of the arguments and of the results", file.Path(), argTypeMessage, resultTypeMessage)
	}
	af, err := checkFields(s.arg,
		fieldSpec{"string type", "type", protoreflect.StringKind, false},
		fieldSpec{"ArgRule rule", "rule", protoreflect.EnumKind, false},
		fieldSpec{"string form", "form", protoreflect.StringKind, false},
	)
	if err != nil {
		return nil, err
	}
	rf, err := checkFields(s.result,
		fieldSpec{"string type", "type", protoreflect.StringKind, false},
		fieldSpec{"ResultRule rule", "rule", protoreflect.EnumKind, false},
		fieldSpec{"bool nullable", "nullable", protoreflect.BoolKind, false},
	)
	if err != nil {
		return nil, err
	}
	for _, pair := range [][2]protoreflect.FieldDescriptor{{af[0], af[1]}, {rf[0], rf[1]}} {
		if o := pair[0].ContainingOneof(); o == nil || o != pair[1].ContainingOneof() {
			return nil, fmt.Errorf("the fields %s and %s must be in one oneof, because a type is a type of the list or a rule", pair[0].FullName(), pair[1].FullName())
		}
	}
	s.argType, s.argRule, s.argForm = af[0], af[1], af[2]
	s.resultType, s.resultRule, s.nullFld = rf[0], rf[1], rf[2]
	if s.argRules, err = readEnumTexts(s.argRule.Enum()); err != nil {
		return nil, err
	}
	if s.resultRules, err = readEnumTexts(s.resultRule.Enum()); err != nil {
		return nil, err
	}
	return s, nil
}

// readEnumTexts reads the values of an enum other than the zero value. Each
// has a leading comment whose first line is the text of the tables.
func readEnumTexts(ed protoreflect.EnumDescriptor) ([]*enumText, error) {
	var out []*enumText
	locs := ed.ParentFile().SourceLocations()
	for _, v := range enumValues(ed) {
		lines := strings.Split(strings.TrimSpace(locs.ByDescriptor(v).LeadingComments), "\n")
		for i := range lines {
			lines[i] = strings.TrimSpace(lines[i])
		}
		if lines[0] == "" {
			return nil, fmt.Errorf("the value %s must have a leading comment whose first line is the text of the tables", v.FullName())
		}
		if linkRE.MatchString(lines[0]) {
			return nil, fmt.Errorf("the text of the value %s has a Markdown link, but the text of a definition file must not link to the specification", v.FullName())
		}
		out = append(out, &enumText{enum: ed.FullName(), name: string(v.Name()), short: shortName(v), number: int32(v.Number()), text: lines[0], doc: lines[1:], ident: enumConst(v)})
	}
	return out, nil
}

// byNumber returns the value with the number n, or nil.
func byNumber(values []*enumText, n protoreflect.EnumNumber) *enumText {
	for _, v := range values {
		if v.number == int32(n) {
			return v
		}
	}
	return nil
}

// checkPatternMessage fails unless the field f is a message want: the messages of
// the types of the arguments and of the results of the list of the types. The
// Go code of a list makes their values with the Go code of that list.
func checkPatternMessage(f protoreflect.FieldDescriptor, want protoreflect.MessageDescriptor) error {
	if f.Message() == nil || f.Message().FullName() != want.FullName() {
		return fmt.Errorf("the field %s must be a %s", f.FullName(), want.FullName())
	}
	return nil
}

// argRef is the type of an argument or an operand: a type of the list, or a
// rule.
type argRef struct {
	typ  *sqlType
	rule *enumText
	form string // how the documents write the type, or "" for its first form
}

// resultRef is the type of a result: a type of the list, or a rule.
type resultRef struct {
	typ      *sqlType
	rule     *enumText
	nullable bool
}

// readArg reads a message of the type of an argument.
func (l *sqlTypeList) readArg(m protoreflect.Message) (argRef, error) {
	s := l.patterns
	var a argRef
	switch {
	case m.Has(s.argType):
		name := m.Get(s.argType).String()
		if a.typ = l.byName[name]; a.typ == nil {
			return a, fmt.Errorf("the type %q is not a type of the list %s", name, l.path)
		}
	case m.Has(s.argRule):
		if a.rule = byNumber(s.argRules, m.Get(s.argRule).Enum()); a.rule == nil {
			return a, fmt.Errorf("the rule must be a value of %s other than the zero value", s.argRule.Enum().FullName())
		}
	default:
		return a, fmt.Errorf("a type of an argument has neither a type nor a rule")
	}
	a.form = m.Get(s.argForm).String()
	switch {
	case a.form == "":
	case a.typ == nil:
		return a, fmt.Errorf("the rule %s has the form %q, but only a type of the list has a form", a.rule.name, a.form)
	case !strings.HasPrefix(a.form, a.typ.name+"(") || !strings.HasSuffix(a.form, ")") || strings.Contains(a.form, "`"):
		return a, fmt.Errorf("the form %q of the type %s must be %s and its arguments in parentheses", a.form, a.typ.name, a.typ.name)
	}
	return a, nil
}

// readResult reads a message of the type of a result. SQL writes a type of
// the list in a result without arguments, so a type with arguments in a
// result is a rule.
func (l *sqlTypeList) readResult(m protoreflect.Message) (resultRef, error) {
	s := l.patterns
	r := resultRef{nullable: m.Get(s.nullFld).Bool()}
	switch {
	case m.Has(s.resultType):
		name := m.Get(s.resultType).String()
		if r.typ = l.byName[name]; r.typ == nil {
			return r, fmt.Errorf("the type %q is not a type of the list %s", name, l.path)
		}
		if !r.typ.bare() {
			return r, fmt.Errorf("the result is the type %s, which SQL cannot write without arguments; give a rule of %s", name, s.resultRule.Enum().FullName())
		}
		if r.nullable && !r.typ.nullable {
			return r, fmt.Errorf("the result is a Nullable %s, but Nullable cannot hold %s", name, name)
		}
	case m.Has(s.resultRule):
		if r.rule = byNumber(s.resultRules, m.Get(s.resultRule).Enum()); r.rule == nil {
			return r, fmt.Errorf("the rule must be a value of %s other than the zero value", s.resultRule.Enum().FullName())
		}
	default:
		return r, fmt.Errorf("a type of a result has neither a type nor a rule")
	}
	return r, nil
}

// key returns a string that identifies the type or rule of an argument.
func (a argRef) key() string {
	switch {
	case a.rule != nil:
		return "rule:" + a.rule.text
	case a.form != "":
		return a.form
	}
	return a.typ.forms[0]
}

// goValue returns the Go expression, in a package other than sqltypes, for
// the type of an argument.
func (a argRef) goValue() string {
	if a.rule != nil {
		return "sqltypes.ArgByRule(sqltypes." + a.rule.ident + ")"
	}
	return "sqltypes.ArgOf(sqltypes." + a.typ.ident + ")"
}

// goValue returns the Go expression, in a package other than sqltypes, for
// the type of a result.
func (r resultRef) goValue() string {
	if r.rule != nil {
		return fmt.Sprintf("sqltypes.ResultByRule(sqltypes.%s, %t)", r.rule.ident, r.nullable)
	}
	return fmt.Sprintf("sqltypes.ResultOf(sqltypes.%s, %t)", r.typ.ident, r.nullable)
}

// goSource writes the Go code of the rules, and of the types of the arguments
// and of the results, into b.
func (s *patternSchema) goSource(b *bytes.Buffer) {
	p := func(format string, args ...any) { fmt.Fprintf(b, format, args...) }
	writeGoEnum(b, "ArgRule", "ArgRule is a type of an argument or an operand that words give, and not\n// one type. The comment on each value begins with the text of the tables in\n// the documents.", s.argRules)
	writeGoEnum(b, "ResultRule", "ResultRule is a type of a result that a rule gives from the types of the\n// arguments. The comment on each value begins with the text of the tables in\n// the documents.", s.resultRules)
	p(`// Arg is the type that an argument of a function or an operand of an
// operator takes: a type, which stands for every type with its name whatever
// its arguments are, or a rule.
type Arg struct {
	t    Type
	rule ArgRule
}

// ArgOf returns the type of an argument that takes the type t.
func ArgOf(t Type) Arg { return Arg{t: t} }

// ArgByRule returns the type of an argument that the rule r gives.
func ArgByRule(r ArgRule) Arg { return Arg{rule: r} }

// Type returns the type that the argument takes. The second result is false
// when a rule gives the type.
func (a Arg) Type() (Type, bool) { return a.t, a.t != Type{} }

// Rule returns the rule that gives the type of the argument. The second
// result is false when the argument takes a type.
func (a Arg) Rule() (ArgRule, bool) { return a.rule, a.rule != 0 }

// Result is the type of the result of a function or an operator: a type,
// which SQL writes without arguments, or a rule.
type Result struct {
	t        Type
	rule     ResultRule
	nullable bool
}

// ResultOf returns the type of a result of the type t, Nullable when nullable
// is true.
func ResultOf(t Type, nullable bool) Result { return Result{t: t, nullable: nullable} }

// ResultByRule returns the type of a result that the rule r gives, Nullable
// when nullable is true.
func ResultByRule(r ResultRule, nullable bool) Result { return Result{rule: r, nullable: nullable} }

// Type returns the type of the result. The second result is false when a
// rule gives the type.
func (r Result) Type() (Type, bool) { return r.t, r.t != Type{} }

// Rule returns the rule that gives the type of the result. The second result
// is false when the result has a type.
func (r Result) Rule() (ResultRule, bool) { return r.rule, r.rule != 0 }

// Nullable reports whether the type of the result is Nullable.
func (r Result) Nullable() bool { return r.nullable }
`)
}
