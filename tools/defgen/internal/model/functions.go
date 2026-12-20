package model

import (
	"fmt"
	"io/fs"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// Function kinds matching the short names of FunctionKind enum values.
const (
	KindScalar    = "scalar"
	KindAggregate = "aggregate"
	KindTable     = "table"
)

var functionIdents = []string{
	"Kind", "Dependence", "EmptyResult", "Function", "Form", "Param", "Signature", "Lookup", "All",
	"Scalar", "Aggregate", "Table", "Kernels", "ScalarKernels", "AggregateKernels", "TableKernels",
}

// FunctionList is the validated list of SQL functions.
type FunctionList struct {
	path        string
	kinds       []EnumText
	groups      []EnumText
	dependences []EnumText
	empties     []EnumText
	functions   []*FunctionDef
}

// Path returns the slash-separated path of defs/functions.txtpb.
func (l *FunctionList) Path() string { return l.path }

// Kinds returns a copy of the FunctionKind enum values.
func (l *FunctionList) Kinds() []EnumText { return cloneEnumTexts(l.kinds) }

// Groups returns a copy of the FunctionGroup enum values.
func (l *FunctionList) Groups() []EnumText { return cloneEnumTexts(l.groups) }

// Dependences returns a copy of the Dependence enum values.
func (l *FunctionList) Dependences() []EnumText { return cloneEnumTexts(l.dependences) }

// Empties returns a copy of the EmptyResult enum values.
func (l *FunctionList) Empties() []EnumText { return cloneEnumTexts(l.empties) }

// Functions returns a copy of the validated function definitions.
func (l *FunctionList) Functions() []*FunctionDef { return slices.Clone(l.functions) }

// FunctionDef is one validated SQL function.
type FunctionDef struct {
	name       string
	ident      string
	kind       EnumText
	group      opt.Val[EnumText]
	dependence EnumText
	forms      []*FormDef
}

// Name returns the lowercase function name.
func (f *FunctionDef) Name() string { return f.name }

// Ident returns the generated Go identifier of the function.
func (f *FunctionDef) Ident() string { return f.ident }

// Kind returns the function kind enum value.
func (f *FunctionDef) Kind() EnumText { return f.kind }

// Group returns the scalar function group, if set.
func (f *FunctionDef) Group() (EnumText, bool) { return f.group.Get() }

// Dependence returns the function dependence enum value.
func (f *FunctionDef) Dependence() EnumText { return f.dependence }

// Forms returns a copy of the call forms of the function.
func (f *FunctionDef) Forms() []*FormDef { return slices.Clone(f.forms) }

// FormDef is one validated way to call a function.
type FormDef struct {
	index       int
	params      []ParamDef
	star        bool
	distinct    bool
	signatures  []*SignatureDef
	description string
	empty       opt.Val[EnumText]
}

// Index returns the 1-based position of the form across the whole list.
func (f *FormDef) Index() int { return f.index }

// Params returns a copy of the form parameters.
func (f *FormDef) Params() []ParamDef { return slices.Clone(f.params) }

// Star reports whether the form takes * in place of arguments.
func (f *FormDef) Star() bool { return f.star }

// Distinct reports whether the form permits DISTINCT.
func (f *FormDef) Distinct() bool { return f.distinct }

// Signatures returns a copy of the form signatures.
func (f *FormDef) Signatures() []*SignatureDef { return slices.Clone(f.signatures) }

// Description returns the form description.
func (f *FormDef) Description() string { return f.description }

// Empty returns the aggregate empty-input result enum value, if set.
func (f *FormDef) Empty() (EnumText, bool) { return f.empty.Get() }

// ParamDef is one validated parameter of a function form.
type ParamDef struct {
	name     string
	optional bool
	variadic bool
}

// Name returns the parameter name.
func (p ParamDef) Name() string { return p.name }

// Optional reports whether the parameter is optional.
func (p ParamDef) Optional() bool { return p.optional }

// Variadic reports whether the parameter repeats.
func (p ParamDef) Variadic() bool { return p.variadic }

// SignatureDef is one validated argument/result signature of a form.
type SignatureDef struct {
	index  int
	args   []ArgRef
	result ResultRef
	method string
}

// Index returns the 1-based position of the signature across the whole list.
func (s *SignatureDef) Index() int { return s.index }

// Args returns a copy of the argument types or rules.
func (s *SignatureDef) Args() []ArgRef { return slices.Clone(s.args) }

// Result returns the result type or rule, or false for a table function.
func (s *SignatureDef) Result() (ResultRef, bool) { return s.result, s.result != nil }

// Method returns the generated interface method name for this signature.
func (s *SignatureDef) Method() string { return s.method }

// Text returns the signature text for comments, such as "abs(INT64)" or "count(*)".
func (s *SignatureDef) Text(f *FunctionDef, form *FormDef) string {
	if form.star {
		return f.name + "(*)"
	}
	args := make([]string, len(s.args))
	for i, a := range s.args {
		switch a := a.(type) {
		case ArgRuleRef:
			args[i] = a.rule.short
		case ArgTypeRef:
			args[i] = a.typ.name
		}
	}
	return f.name + "(" + strings.Join(args, ", ") + ")"
}

type functionSchema struct {
	functions                                []protoreflect.FieldDescriptor
	function, form, param, signature         []protoreflect.FieldDescriptor
	kind, group, dependence, empty           protoreflect.EnumDescriptor
	signatureArgs, signatureResult, formList protoreflect.FieldDescriptor
}

func readFunctions(root fs.FS, p string, files *protoregistry.Files, types *SQLTypeList) (*FunctionList, SourceDoc, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	s, err := functionShape(md, types.patterns)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	l := &FunctionList{path: p}
	if l.kinds, err = readEnumTexts(s.kind); err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	if l.groups, err = readEnumTexts(s.group); err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	if l.dependences, err = readEnumTexts(s.dependence); err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	if l.empties, err = readEnumTexts(s.empty); err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	for i, k := range l.kinds {
		l.kinds[i] = k.withIdent("Kind" + GoName(k.short))
		if k.short != KindScalar && k.short != KindAggregate && k.short != KindTable {
			return nil, SourceDoc{}, fmt.Errorf("%s: the kind %s is not one that defgen knows: %s, %s, or %s", p, k.name, KindScalar, KindAggregate, KindTable)
		}
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	items := msg.Get(s.functions[0]).List()
	seen := map[string]bool{}
	var formCount, sigCount int
	for i := range items.Len() {
		f, err := l.readFunction(items.Get(i).Message(), s, types, &formCount, &sigCount)
		if err == nil && seen[f.name] {
			err = fmt.Errorf("the name %q is not unique", f.name)
		}
		if err != nil {
			return nil, SourceDoc{}, fmt.Errorf("%s: function %d: %w", p, i+1, err)
		}
		seen[f.name] = true
		l.functions = append(l.functions, f)
	}
	if err := l.nameMethods(); err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	if err := l.checkIdents(); err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	return l, makeSourceDoc(p, md, msg), nil
}

func functionShape(md protoreflect.MessageDescriptor, patterns *PatternSchema) (functionSchema, error) {
	var s functionSchema
	var err error
	if s.functions, err = checkFields(md, fieldSpec{"repeated Function functions", "functions", protoreflect.MessageKind, true}, retiredSpec); err != nil {
		return s, err
	}
	if s.function, err = checkFields(s.functions[0].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"FunctionKind kind", "kind", protoreflect.EnumKind, false},
		fieldSpec{"FunctionGroup group", "group", protoreflect.EnumKind, false},
		fieldSpec{"Dependence dependence", "dependence", protoreflect.EnumKind, false},
		fieldSpec{"repeated Form forms", "forms", protoreflect.MessageKind, true},
	); err != nil {
		return s, err
	}
	s.kind, s.group, s.dependence, s.formList = s.function[1].Enum(), s.function[2].Enum(), s.function[3].Enum(), s.function[4]
	if s.form, err = checkFields(s.formList.Message(),
		fieldSpec{"repeated Param params", "params", protoreflect.MessageKind, true},
		fieldSpec{"bool star", "star", protoreflect.BoolKind, false},
		fieldSpec{"bool distinct", "distinct", protoreflect.BoolKind, false},
		fieldSpec{"repeated Signature signatures", "signatures", protoreflect.MessageKind, true},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
		fieldSpec{"EmptyResult empty", "empty", protoreflect.EnumKind, false},
	); err != nil {
		return s, err
	}
	s.empty = s.form[5].Enum()
	if s.param, err = checkFields(s.form[0].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"bool optional", "optional", protoreflect.BoolKind, false},
		fieldSpec{"bool variadic", "variadic", protoreflect.BoolKind, false},
	); err != nil {
		return s, err
	}
	if s.signature, err = checkFields(s.form[3].Message(),
		fieldSpec{"repeated ArgType args", "args", protoreflect.MessageKind, true},
		fieldSpec{"ResultType result", "result", protoreflect.MessageKind, false},
	); err != nil {
		return s, err
	}
	s.signatureArgs, s.signatureResult = s.signature[0], s.signature[1]
	if err := checkPatternMessage(s.signatureArgs, patterns.arg); err != nil {
		return s, err
	}
	return s, checkPatternMessage(s.signatureResult, patterns.result)
}

func (l *FunctionList) readFunction(m protoreflect.Message, s functionSchema, types *SQLTypeList, formCount, sigCount *int) (*FunctionDef, error) {
	kind, hasKind := byEnumNumber(l.kinds, m.Get(s.function[1]).Enum())
	group, hasGroup := byEnumNumber(l.groups, m.Get(s.function[2]).Enum())
	dep, hasDep := byEnumNumber(l.dependences, m.Get(s.function[3]).Enum())
	f := &FunctionDef{
		name:       m.Get(s.function[0]).String(),
		kind:       kind,
		dependence: dep,
	}
	if hasGroup {
		f.group = opt.Some(group)
	}
	if !functionNameRE.MatchString(f.name) {
		return nil, fmt.Errorf("the name %q must be lower case letters and digits, with one \"_\" between the words", f.name)
	}
	f.ident = GoName(f.name)
	switch {
	case !hasKind:
		return nil, fmt.Errorf("%s has no kind; set the field kind", f.name)
	case !hasDep:
		return nil, fmt.Errorf("%s has no dependence; set the field dependence, what the value of a call depends on", f.name)
	case f.kind.short == KindScalar && !hasGroup:
		return nil, fmt.Errorf("%s is a scalar function, so it must have a group, the table that shows it", f.name)
	case f.kind.short != KindScalar && hasGroup:
		return nil, fmt.Errorf("%s is not a scalar function, so it must have no group; the table of its kind shows it", f.name)
	}
	forms := m.Get(s.formList).List()
	if forms.Len() == 0 {
		return nil, fmt.Errorf("%s has no form; give a way to call it", f.name)
	}
	for i := range forms.Len() {
		*formCount++
		form, err := l.readForm(f, forms.Get(i).Message(), s, types, *formCount, sigCount)
		if err != nil {
			return nil, fmt.Errorf("%s: form %d: %w", f.name, i+1, err)
		}
		f.forms = append(f.forms, form)
	}
	return f, f.checkSignatures()
}

func (l *FunctionList) readForm(f *FunctionDef, m protoreflect.Message, s functionSchema, types *SQLTypeList, formIdx int, sigCount *int) (*FormDef, error) {
	empty, hasEmpty := byEnumNumber(l.empties, m.Get(s.form[5]).Enum())
	form := &FormDef{
		index:       formIdx,
		star:        m.Get(s.form[1]).Bool(),
		distinct:    m.Get(s.form[2]).Bool(),
		description: m.Get(s.form[4]).String(),
	}
	if hasEmpty {
		form.empty = opt.Some(empty)
	}
	aggregate := f.kind.short == KindAggregate
	switch {
	case form.star && !aggregate, form.distinct && !aggregate:
		return nil, fmt.Errorf("only an aggregate function takes * and DISTINCT")
	case aggregate && !hasEmpty:
		return nil, fmt.Errorf("an aggregate function must have the field empty, its result over no rows")
	case !aggregate && hasEmpty:
		return nil, fmt.Errorf("only an aggregate function has the field empty")
	case form.description == "":
		return nil, fmt.Errorf("the field description is empty")
	}
	if err := checkTexts(f.name, form.description); err != nil {
		return nil, err
	}
	params := m.Get(s.form[0]).List()
	for i := range params.Len() {
		pm := params.Get(i).Message()
		form.params = append(form.params, ParamDef{
			name:     pm.Get(s.param[0]).String(),
			optional: pm.Get(s.param[1]).Bool(),
			variadic: pm.Get(s.param[2]).Bool(),
		})
	}
	if err := form.checkParams(); err != nil {
		return nil, err
	}
	sigs := m.Get(s.form[3]).List()
	if sigs.Len() == 0 {
		return nil, fmt.Errorf("the form has no signature; give the types of its arguments and of its result")
	}
	for i := range sigs.Len() {
		*sigCount++
		sig, err := readSignature(f, form, sigs.Get(i).Message(), s, types, *sigCount)
		if err != nil {
			return nil, fmt.Errorf("signature %d: %w", i+1, err)
		}
		form.signatures = append(form.signatures, sig)
	}
	return form, nil
}

func (form *FormDef) checkParams() error {
	if form.star && len(form.params) > 0 {
		return fmt.Errorf("a form with * has no parameter")
	}
	optional, variadic := 0, 0
	for i, p := range form.params {
		switch {
		case p.name == "" || strings.ContainsAny(p.name, "`,()[]\r\n") || strings.Contains(p.name, "..."):
			return fmt.Errorf("the name %q of parameter %d must not be empty, and must have no \"`\", \",\", \"(\", \")\", \"[\", \"]\", \"...\", or line break, because the documents write it in a call", p.name, i+1)
		case slices.ContainsFunc(form.params[:i], func(o ParamDef) bool { return o.name == p.name }):
			return fmt.Errorf("the name %q of parameter %d is not unique", p.name, i+1)
		case p.optional && p.variadic:
			return fmt.Errorf("parameter %s is optional and repeats; a parameter can be one of them", p.name)
		case p.optional:
			optional++
		case p.variadic:
			variadic++
		case optional > 0 || variadic > 0:
			return fmt.Errorf("parameter %s comes after a parameter that is optional or repeats; only the last parameters can be one of them", p.name)
		}
	}
	switch {
	case optional > 1:
		return fmt.Errorf("the form has %d optional parameters; it can have one", optional)
	case optional > 0 && variadic > 0:
		return fmt.Errorf("the form has a parameter that is optional and one that repeats; it can have one of them")
	}
	return nil
}

func readSignature(f *FunctionDef, form *FormDef, m protoreflect.Message, s functionSchema, types *SQLTypeList, sigIdx int) (*SignatureDef, error) {
	sig := &SignatureDef{index: sigIdx}
	args := m.Get(s.signatureArgs).List()
	if args.Len() != len(form.params) {
		return nil, fmt.Errorf("the signature has %d arguments, but the form has %d parameters; give one type for each parameter", args.Len(), len(form.params))
	}
	for i := range args.Len() {
		a, err := types.readArg(args.Get(i).Message())
		if err != nil {
			return nil, fmt.Errorf("argument %d: %w", i+1, err)
		}
		sig.args = append(sig.args, a)
	}
	switch hasResult := m.Has(s.signatureResult); {
	case f.kind.short == KindTable && hasResult:
		return nil, fmt.Errorf("a table function has no result type; its result is rows")
	case f.kind.short != KindTable && !hasResult:
		return nil, fmt.Errorf("the signature has no result; give the type of the result")
	case hasResult:
		r, err := types.readResult(m.Get(s.signatureResult).Message())
		if err != nil {
			return nil, fmt.Errorf("the result: %w", err)
		}
		sig.result = r
	}
	return sig, nil
}

func (f *FunctionDef) checkSignatures() error {
	seen := map[string]int{}
	n := 0
	for _, form := range f.forms {
		for _, sig := range form.signatures {
			n++
			parts := []string{strconv.Itoa(len(sig.args)), strconv.FormatBool(form.star)}
			for _, a := range sig.args {
				parts = append(parts, a.Key())
			}
			key := strings.Join(parts, "\x00")
			if other, ok := seen[key]; ok {
				return fmt.Errorf("%s: signatures %d and %d take the same types; a call cannot choose one of them", f.name, other, n)
			}
			seen[key] = n
		}
	}
	return nil
}

func (l *FunctionList) nameMethods() error {
	seen := map[string]string{}
	for _, f := range l.functions {
		var sigs []*SignatureDef
		var forms []*FormDef
		for _, form := range f.forms {
			for _, sig := range form.signatures {
				sigs = append(sigs, sig)
				forms = append(forms, form)
			}
		}
		for i, sig := range sigs {
			sig.method = f.ident
			switch {
			case len(sigs) == 1:
			case forms[i].star:
				sig.method += "Star"
			default:
				for _, a := range sig.args {
					switch a := a.(type) {
					case ArgRuleRef:
						sig.method += GoName(a.rule.short)
					case ArgTypeRef:
						sig.method += a.typ.ident
					}
				}
			}
			if other, ok := seen[sig.method]; ok {
				return fmt.Errorf("a signature of %s gives the method %s, which a signature of %s also gives", f.name, sig.method, other)
			}
			seen[sig.method] = f.name
		}
	}
	return nil
}

func (l *FunctionList) checkIdents() error {
	idents := map[string]string{}
	for _, id := range slices.Concat(functionIdents, FunctionTokenNames.Reserved()) {
		idents[id] = "the Go code of the list"
	}
	for _, values := range [][]EnumText{l.kinds, l.dependences, l.empties} {
		for _, v := range values {
			idents[v.ident] = "the value " + v.name
		}
	}
	for _, f := range l.functions {
		if other, ok := idents[f.ident]; ok {
			return fmt.Errorf("the function %s gives the Go identifier %s, which %s also gives", f.name, f.ident, other)
		}
		idents[f.ident] = "the function " + f.name
	}
	return nil
}
