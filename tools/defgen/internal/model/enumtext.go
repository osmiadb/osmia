package model

import (
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	argTypeMessage    = "ArgType"
	resultTypeMessage = "ResultType"
)

// EnumText is one non-zero enum value whose schema leading comment supplies
// the table text (first line) and optional description lines (remaining lines).
type EnumText struct {
	enum   protoreflect.FullName
	name   string
	short  string
	number int32
	text   string
	doc    []string
	ident  string
}

// Enum returns the full protobuf name of the enum owning this value.
func (e EnumText) Enum() protoreflect.FullName { return e.enum }

// Name returns the protobuf enum value name.
func (e EnumText) Name() string { return e.name }

// Short returns the enum value name without its prefix, in lowercase.
func (e EnumText) Short() string { return e.short }

// Number returns the numeric enum value.
func (e EnumText) Number() int32 { return e.number }

// Text returns the first line of the enum value's leading comment.
func (e EnumText) Text() string { return e.text }

// Doc returns a copy of the comment lines after Text.
func (e EnumText) Doc() []string { return slices.Clone(e.doc) }

// Ident returns the generated Go constant identifier.
func (e EnumText) Ident() string { return e.ident }

func (e EnumText) withIdent(ident string) EnumText {
	e.ident = ident
	return e
}

// PatternSchema holds the ArgType/ResultType descriptors and rule enums
// declared alongside sqltypes.proto.
type PatternSchema struct {
	arg, result                     protoreflect.MessageDescriptor
	argType, argRule, argForm       protoreflect.FieldDescriptor
	resultType, resultRule, nullFld protoreflect.FieldDescriptor
	argRules, resultRules           []EnumText
}

// ArgRules returns a copy of the ArgRule enum values.
func (s *PatternSchema) ArgRules() []EnumText { return cloneEnumTexts(s.argRules) }

// ResultRules returns a copy of the ResultRule enum values.
func (s *PatternSchema) ResultRules() []EnumText { return cloneEnumTexts(s.resultRules) }

func cloneEnumTexts(in []EnumText) []EnumText {
	out := make([]EnumText, len(in))
	for i, e := range in {
		e.doc = slices.Clone(e.doc)
		out[i] = e
	}
	return out
}

func readPatternSchema(file protoreflect.FileDescriptor) (*PatternSchema, error) {
	s := &PatternSchema{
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

func readEnumTexts(ed protoreflect.EnumDescriptor) ([]EnumText, error) {
	var out []EnumText
	locs := ed.ParentFile().SourceLocations()
	for _, v := range EnumValues(ed) {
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
		out = append(out, EnumText{
			enum:   ed.FullName(),
			name:   string(v.Name()),
			short:  ShortName(v),
			number: int32(v.Number()),
			text:   lines[0],
			doc:    lines[1:],
			ident:  EnumConst(v),
		})
	}
	return out, nil
}

func byEnumNumber(values []EnumText, n protoreflect.EnumNumber) (EnumText, bool) {
	for _, v := range values {
		if v.number == int32(n) {
			return v, true
		}
	}
	return EnumText{}, false
}

func checkPatternMessage(f protoreflect.FieldDescriptor, want protoreflect.MessageDescriptor) error {
	if f.Message() == nil || f.Message().FullName() != want.FullName() {
		return fmt.Errorf("the field %s must be a %s", f.FullName(), want.FullName())
	}
	return nil
}

// ArgRef is the sealed type of a function argument or operator operand: either
// ArgTypeRef or ArgRuleRef.
type ArgRef interface {
	isArgRef()
	Key() string
}

// ArgTypeRef identifies a concrete SQL type (optionally with an argument form).
type ArgTypeRef struct {
	typ  *SQLType
	form string
}

func (ArgTypeRef) isArgRef() {}

// Type returns the referenced SQL type.
func (a ArgTypeRef) Type() *SQLType { return a.typ }

// Form returns the optional display form, or "" for the type's first form.
func (a ArgTypeRef) Form() string { return a.form }

// Key returns the deduplication key for signature conflict checks.
func (a ArgTypeRef) Key() string {
	if a.form != "" {
		return a.form
	}
	return a.typ.forms[0]
}

// ArgRuleRef identifies an argument type determined by an ArgRule enum value.
type ArgRuleRef struct {
	rule EnumText
}

func (ArgRuleRef) isArgRef() {}

// Rule returns the referenced ArgRule value.
func (a ArgRuleRef) Rule() EnumText { return a.rule }

// Key returns the deduplication key for signature conflict checks.
func (a ArgRuleRef) Key() string { return "rule:" + a.rule.text }

// ResultRef is the sealed type of a function or operator result: either
// ResultTypeRef or ResultRuleRef.
type ResultRef interface {
	isResultRef()
	Nullable() bool
}

// ResultTypeRef identifies a concrete bare SQL result type.
type ResultTypeRef struct {
	typ      *SQLType
	nullable bool
}

func (ResultTypeRef) isResultRef() {}

// Type returns the referenced SQL type.
func (r ResultTypeRef) Type() *SQLType { return r.typ }

// Nullable reports whether the result is wrapped in Nullable.
func (r ResultTypeRef) Nullable() bool { return r.nullable }

// ResultRuleRef identifies a result type determined by a ResultRule enum value.
type ResultRuleRef struct {
	rule     EnumText
	nullable bool
}

func (ResultRuleRef) isResultRef() {}

// Rule returns the referenced ResultRule value.
func (r ResultRuleRef) Rule() EnumText { return r.rule }

// Nullable reports whether the result is wrapped in Nullable.
func (r ResultRuleRef) Nullable() bool { return r.nullable }

func (l *SQLTypeList) readArg(m protoreflect.Message) (ArgRef, error) {
	s := l.patterns
	switch {
	case m.Has(s.argType):
		name := m.Get(s.argType).String()
		typ := l.byName[name]
		if typ == nil {
			return nil, fmt.Errorf("the type %q is not a type of the list %s", name, l.path)
		}
		form := m.Get(s.argForm).String()
		if form != "" && (!strings.HasPrefix(form, typ.name+"(") || !strings.HasSuffix(form, ")") || strings.Contains(form, "`")) {
			return nil, fmt.Errorf("the form %q of the type %s must be %s and its arguments in parentheses", form, typ.name, typ.name)
		}
		return ArgTypeRef{typ: typ, form: form}, nil
	case m.Has(s.argRule):
		rule, ok := byEnumNumber(s.argRules, m.Get(s.argRule).Enum())
		if !ok {
			return nil, fmt.Errorf("the rule must be a value of %s other than the zero value", s.argRule.Enum().FullName())
		}
		if form := m.Get(s.argForm).String(); form != "" {
			return nil, fmt.Errorf("the rule %s has the form %q, but only a type of the list has a form", rule.name, form)
		}
		return ArgRuleRef{rule: rule}, nil
	default:
		return nil, fmt.Errorf("a type of an argument has neither a type nor a rule")
	}
}

func (l *SQLTypeList) readResult(m protoreflect.Message) (ResultRef, error) {
	s := l.patterns
	nullable := m.Get(s.nullFld).Bool()
	switch {
	case m.Has(s.resultType):
		name := m.Get(s.resultType).String()
		typ := l.byName[name]
		if typ == nil {
			return nil, fmt.Errorf("the type %q is not a type of the list %s", name, l.path)
		}
		if !typ.Bare() {
			return nil, fmt.Errorf("the result is the type %s, which SQL cannot write without arguments; give a rule of %s", name, s.resultRule.Enum().FullName())
		}
		if nullable && !typ.nullable {
			return nil, fmt.Errorf("the result is a Nullable %s, but Nullable cannot hold %s", name, name)
		}
		return ResultTypeRef{typ: typ, nullable: nullable}, nil
	case m.Has(s.resultRule):
		rule, ok := byEnumNumber(s.resultRules, m.Get(s.resultRule).Enum())
		if !ok {
			return nil, fmt.Errorf("the rule must be a value of %s other than the zero value", s.resultRule.Enum().FullName())
		}
		return ResultRuleRef{rule: rule, nullable: nullable}, nil
	default:
		return nil, fmt.Errorf("a type of a result has neither a type nor a rule")
	}
}
