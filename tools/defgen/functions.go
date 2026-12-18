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

// The kinds of the functions, as the values of the enum FunctionKind give
// them without the prefix.
const (
	kindScalar    = "scalar"
	kindAggregate = "aggregate"
	kindTable     = "table"
)

// functionIdents are the identifiers that the Go code of the list of the
// functions declares for itself, other than the constants of its enums. No
// function can give one of them.
var functionIdents = []string{
	"Kind", "Dependence", "EmptyResult", "Function", "Form", "Param", "Signature", "Lookup", "All",
	"Scalar", "Aggregate", "Table", "Kernels", "ScalarKernels", "AggregateKernels", "TableKernels",
}

// functionNameRE matches the name of a function: lower case letters and
// digits, with one "_" between the words.
var functionNameRE = regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)

// functionList is the list of the functions that defgen has read and
// checked.
type functionList struct {
	path        string
	types       *sqlTypeList
	kinds       []*enumText
	groups      []*enumText
	dependences []*enumText
	empties     []*enumText
	functions   []*functionDef
}

// functionDef is one function.
type functionDef struct {
	name, ident string
	kind        *enumText
	group       *enumText // nil for a function that is not scalar
	dependence  *enumText
	forms       []*formDef
}

// formDef is one way to call a function.
type formDef struct {
	params         []paramDef
	star, distinct bool
	signatures     []*signatureDef
	description    string
	empty          *enumText // nil for a function that is not an aggregate
}

// paramDef is one parameter of a form.
type paramDef struct {
	name               string
	optional, variadic bool
}

// signatureDef is the types of the arguments and of the result of a form.
type signatureDef struct {
	args   []argRef
	result *resultRef // nil for a table function
	method string     // the name of the method of the interface of the kind
}

// functionSchema holds the fields of the schema of the list of the
// functions.
type functionSchema struct {
	functions                                []protoreflect.FieldDescriptor // of FunctionList
	function, form, param, signature         []protoreflect.FieldDescriptor
	kind, group, dependence, empty           protoreflect.EnumDescriptor
	signatureArgs, signatureResult, formList protoreflect.FieldDescriptor
}

// readFunctions reads and checks the list of the functions in the .txtpb
// file at p of root. The signatures name the types of the list of the types,
// so it reads that list too.
func readFunctions(root fs.FS, p string, files *protoregistry.Files) (source, error) {
	types, err := readSQLTypes(root, sqlTypesPath, files)
	if err != nil {
		return nil, err
	}
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, err
	}
	s, err := functionShape(md, types.patterns)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	l := &functionList{path: p, types: types}
	if l.kinds, err = readEnumTexts(s.kind); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	if l.groups, err = readEnumTexts(s.group); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	if l.dependences, err = readEnumTexts(s.dependence); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	if l.empties, err = readEnumTexts(s.empty); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	for _, k := range l.kinds {
		k.ident = "Kind" + goName(k.short)
		if k.short != kindScalar && k.short != kindAggregate && k.short != kindTable {
			return nil, fmt.Errorf("%s: the kind %s is not one that defgen knows: %s, %s, or %s", p, k.name, kindScalar, kindAggregate, kindTable)
		}
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, err
	}
	items := msg.Get(s.functions[0]).List()
	seen := map[string]bool{}
	for i := range items.Len() {
		f, err := l.readFunction(items.Get(i).Message(), s)
		if err == nil && seen[f.name] {
			err = fmt.Errorf("the name %q is not unique", f.name)
		}
		if err != nil {
			return nil, fmt.Errorf("%s: function %d: %w", p, i+1, err)
		}
		seen[f.name] = true
		l.functions = append(l.functions, f)
	}
	if err := l.nameMethods(); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	if err := l.checkIdents(); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	return l, nil
}

// functionShape checks that md has the shape that defgen reads, and returns
// its fields.
func functionShape(md protoreflect.MessageDescriptor, patterns *patternSchema) (functionSchema, error) {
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

// readFunction reads and checks one function.
func (l *functionList) readFunction(m protoreflect.Message, s functionSchema) (*functionDef, error) {
	f := &functionDef{
		name:       m.Get(s.function[0]).String(),
		kind:       byNumber(l.kinds, m.Get(s.function[1]).Enum()),
		group:      byNumber(l.groups, m.Get(s.function[2]).Enum()),
		dependence: byNumber(l.dependences, m.Get(s.function[3]).Enum()),
	}
	if !functionNameRE.MatchString(f.name) {
		return nil, fmt.Errorf("the name %q must be lower case letters and digits, with one \"_\" between the words", f.name)
	}
	f.ident = goName(f.name)
	switch {
	case f.kind == nil:
		return nil, fmt.Errorf("%s has no kind; set the field kind", f.name)
	case f.dependence == nil:
		return nil, fmt.Errorf("%s has no dependence; set the field dependence, what the value of a call depends on", f.name)
	case f.kind.short == kindScalar && f.group == nil:
		return nil, fmt.Errorf("%s is a scalar function, so it must have a group, the table that shows it", f.name)
	case f.kind.short != kindScalar && f.group != nil:
		return nil, fmt.Errorf("%s is not a scalar function, so it must have no group; the table of its kind shows it", f.name)
	}
	forms := m.Get(s.formList).List()
	if forms.Len() == 0 {
		return nil, fmt.Errorf("%s has no form; give a way to call it", f.name)
	}
	for i := range forms.Len() {
		form, err := l.readForm(f, forms.Get(i).Message(), s)
		if err != nil {
			return nil, fmt.Errorf("%s: form %d: %w", f.name, i+1, err)
		}
		f.forms = append(f.forms, form)
	}
	return f, f.checkSignatures()
}

// readForm reads and checks one form of the function f.
func (l *functionList) readForm(f *functionDef, m protoreflect.Message, s functionSchema) (*formDef, error) {
	form := &formDef{
		star:        m.Get(s.form[1]).Bool(),
		distinct:    m.Get(s.form[2]).Bool(),
		description: m.Get(s.form[4]).String(),
		empty:       byNumber(l.empties, m.Get(s.form[5]).Enum()),
	}
	aggregate := f.kind.short == kindAggregate
	switch {
	case form.star && !aggregate, form.distinct && !aggregate:
		return nil, fmt.Errorf("only an aggregate function takes * and DISTINCT")
	case aggregate && form.empty == nil:
		return nil, fmt.Errorf("an aggregate function must have the field empty, its result over no rows")
	case !aggregate && form.empty != nil:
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
		form.params = append(form.params, paramDef{name: pm.Get(s.param[0]).String(), optional: pm.Get(s.param[1]).Bool(), variadic: pm.Get(s.param[2]).Bool()})
	}
	if err := form.checkParams(); err != nil {
		return nil, err
	}
	sigs := m.Get(s.form[3]).List()
	if sigs.Len() == 0 {
		return nil, fmt.Errorf("the form has no signature; give the types of its arguments and of its result")
	}
	for i := range sigs.Len() {
		sig, err := l.readSignature(f, form, sigs.Get(i).Message(), s)
		if err != nil {
			return nil, fmt.Errorf("signature %d: %w", i+1, err)
		}
		form.signatures = append(form.signatures, sig)
	}
	return form, nil
}

// checkParams checks the parameters of a form: their names, and that the
// parameters that a call can leave out, and the ones that repeat, are the
// last ones.
func (form *formDef) checkParams() error {
	if form.star && len(form.params) > 0 {
		return fmt.Errorf("a form with * has no parameter")
	}
	optional, variadic := 0, 0
	for i, p := range form.params {
		switch {
		case p.name == "" || strings.ContainsAny(p.name, "`,()[]\r\n") || strings.Contains(p.name, "..."):
			return fmt.Errorf("the name %q of parameter %d must not be empty, and must have no \"`\", \",\", \"(\", \")\", \"[\", \"]\", \"...\", or line break, because the documents write it in a call", p.name, i+1)
		case slices.ContainsFunc(form.params[:i], func(o paramDef) bool { return o.name == p.name }):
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

// readSignature reads and checks one signature of the form of the function
// f.
func (l *functionList) readSignature(f *functionDef, form *formDef, m protoreflect.Message, s functionSchema) (*signatureDef, error) {
	sig := &signatureDef{}
	args := m.Get(s.signatureArgs).List()
	if args.Len() != len(form.params) {
		return nil, fmt.Errorf("the signature has %d arguments, but the form has %d parameters; give one type for each parameter", args.Len(), len(form.params))
	}
	for i := range args.Len() {
		a, err := l.types.readArg(args.Get(i).Message())
		if err != nil {
			return nil, fmt.Errorf("argument %d: %w", i+1, err)
		}
		sig.args = append(sig.args, a)
	}
	switch hasResult := m.Has(s.signatureResult); {
	case f.kind.short == kindTable && hasResult:
		return nil, fmt.Errorf("a table function has no result type; its result is rows")
	case f.kind.short != kindTable && !hasResult:
		return nil, fmt.Errorf("the signature has no result; give the type of the result")
	case hasResult:
		r, err := l.types.readResult(m.Get(s.signatureResult).Message())
		if err != nil {
			return nil, fmt.Errorf("the result: %w", err)
		}
		sig.result = &r
	}
	return sig, nil
}

// checkSignatures fails when two signatures of the forms of the function take
// the same types, because a call could not choose one of them.
func (f *functionDef) checkSignatures() error {
	seen := map[string]int{}
	n := 0
	for _, form := range f.forms {
		for _, sig := range form.signatures {
			n++
			parts := []string{strconv.Itoa(len(sig.args)), strconv.FormatBool(form.star)}
			for _, a := range sig.args {
				parts = append(parts, a.key())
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

// nameMethods names the method of the interface of the kind of each
// signature: the name of the function when it has one signature, and
// otherwise the name of the function and the types of the arguments, or
// "Star" for *. It fails when two signatures give one name.
func (l *functionList) nameMethods() error {
	seen := map[string]string{}
	for _, f := range l.functions {
		var sigs []*signatureDef
		var forms []*formDef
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
					if a.rule != nil {
						sig.method += goName(a.rule.short)
					} else {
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

// functionTableNames are the names of tableNames in the package of the
// functions, where the function count and the interface Table take the
// default names.
var functionTableNames = tableNames{count: "FunctionCount", newTable: "NewFunctionTable", table: "FunctionTable"}

// tokens returns the Go code of the list that every list of tokens has.
func (l *functionList) tokens() tokenTable {
	t := tokenTable{
		names: functionTableNames, token: "Function", recv: "f", item: "function", items: "functions",
		entries: "functionTable", entry: "functionEntry", identName: "name", identDoc: "the name of the function, as Name returns it",
	}
	for _, f := range l.functions {
		t.idents = append(t.idents, f.ident)
	}
	return t
}

// checkIdents checks that the functions give distinct Go identifiers, and
// that no function gives an identifier of the Go code of the list.
func (l *functionList) checkIdents() error {
	idents := map[string]string{}
	for _, id := range append(slices.Clone(functionIdents), l.tokens().reserved()...) {
		idents[id] = "the Go code of the list"
	}
	for _, values := range [][]*enumText{l.kinds, l.dependences, l.empties} {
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

// text returns the signature of the form of the function f as a comment
// shows it, such as "abs(INT64)" or "count(*)".
func (sig *signatureDef) text(f *functionDef, form *formDef) string {
	if form.star {
		return f.name + "(*)"
	}
	args := make([]string, len(sig.args))
	for i, a := range sig.args {
		if a.rule != nil {
			args[i] = a.rule.short
		} else {
			args[i] = a.typ.name
		}
	}
	return f.name + "(" + strings.Join(args, ", ") + ")"
}

// goFiles returns the Go package of the list.
func (l *functionList) goFiles() (outputs, error) {
	var b bytes.Buffer
	p := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	p("// Code generated by tools/defgen from %s. DO NOT EDIT.\n\n", l.path)
	p(`// Package functions holds the functions of SQL: their kinds, the ways to call
// them, and the types of their arguments and of their results.
//
// The interfaces Scalar, Aggregate, and Table have one method for each
// signature of each function of their kind. The code that computes the
// functions implements them, so that it has a kernel for each signature: a
// type that lacks a method does not compile as one of them.
package functions

import (
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
)

`)
	writeGoEnum(&b, "Kind", "Kind is what a function gives.", l.kinds)
	writeGoEnum(&b, "Dependence", "Dependence is what the value of a call of a function depends on.", l.dependences)
	writeGoEnum(&b, "EmptyResult", "EmptyResult is the result of an aggregate function over no rows.", l.empties)
	p(`// Function is one function of SQL. Code outside this package can make only
// the zero value, which is not a function of the list.
type Function struct {
	i int
}

// Name returns the name of the function, in lower case.
func (f Function) Name() string { return functionTable[f.i].name }

// Kind returns what the function gives.
func (f Function) Kind() Kind { return functionTable[f.i].kind }

// Dependence returns what the value of a call depends on.
func (f Function) Dependence() Dependence { return functionTable[f.i].dependence }

// Forms returns the ways to call the function.
func (f Function) Forms() []Form { return slices.Clone(functionTable[f.i].forms) }

// Form is one way to call a function: its parameters, and the signatures of
// the types of its arguments and of its result.
type Form struct {
	i int
}

// Function returns the function of the form.
func (f Form) Function() Function { return formTable[f.i].function }

// Params returns the parameters, in order.
func (f Form) Params() []Param { return slices.Clone(formTable[f.i].params) }

// Star reports whether the call writes * in place of the arguments. Then the
// form has no parameter.
func (f Form) Star() bool { return formTable[f.i].star }

// Distinct reports whether the call can write DISTINCT before its argument.
func (f Form) Distinct() bool { return formTable[f.i].distinct }

// Signatures returns the signatures. The first signature whose types the
// arguments have is the signature of the call.
func (f Form) Signatures() []Signature { return slices.Clone(formTable[f.i].signatures) }

// Empty returns the result of an aggregate function over no rows, or the
// zero EmptyResult for another function.
func (f Form) Empty() EmptyResult { return formTable[f.i].empty }

// Param is one parameter of a form.
type Param struct {
	name               string
	optional, variadic bool
}

// Name returns the name of the parameter in the documents.
func (p Param) Name() string { return p.name }

// Optional reports whether a call can leave out the argument. Only the last
// parameter can be optional.
func (p Param) Optional() bool { return p.optional }

// Variadic reports whether the parameter repeats. The parameters that repeat
// are the last ones, and a call writes them again as a group.
func (p Param) Variadic() bool { return p.variadic }

// Signature is the types of the arguments of a call, one for each parameter
// of its form, and the type of its result.
type Signature struct {
	i int
}

// Form returns the form of the signature.
func (s Signature) Form() Form { return signatureTable[s.i].form }

// Args returns the type of each argument, in the order of the parameters.
func (s Signature) Args() []sqltypes.Arg { return slices.Clone(signatureTable[s.i].args) }

// Result returns the type of the result. The second result is false for a
// table function, whose result is rows.
func (s Signature) Result() (sqltypes.Result, bool) {
	return signatureTable[s.i].result, signatureTable[s.i].hasResult
}

// Lookup returns the function with the name, in lower case. The second result
// is false when no function has the name.
func Lookup(name string) (Function, bool) {
	f, ok := byName[name]
	return f, ok
}

`)
	p("// All returns every function, in the order of the list.\nfunc All() []Function {\n\treturn []Function{")
	for i, f := range l.functions {
		if i > 0 {
			p(", ")
		}
		p("%s", f.ident)
	}
	p("}\n}\n\n")
	p("// The functions of the list, in the order of the list.\nvar (\n")
	for i, f := range l.functions {
		p("\t%s = Function{%d} // %s\n", f.ident, i+1, f.name)
	}
	p(")\n\n")

	for _, k := range []struct{ kind, iface, doc string }{
		{kindScalar, "Scalar", "Scalar is the code that computes the scalar functions"},
		{kindAggregate, "Aggregate", "Aggregate is the code that computes the aggregate functions"},
		{kindTable, "Table", "Table is the code that gives the rows of the table functions"},
	} {
		p("// %s. It has one method for\n// each signature of each function, which returns the kernel of the signature.\n", k.doc)
		p("type %s[K any] interface {\n", k.iface)
		for _, f := range l.functions {
			if f.kind.short != k.kind {
				continue
			}
			for _, form := range f.forms {
				for _, sig := range form.signatures {
					p("\t// %s returns the kernel of %s.\n\t%s(s Signature) K\n", sig.method, sig.text(f, form), sig.method)
				}
			}
		}
		p("}\n\n")
		p("// %sKernels returns the kernel of each signature of the %s functions.\n", k.iface, k.kind)
		p("func %sKernels[K any](impl %s[K]) Kernels[K] {\n\tks := Kernels[K]{k: make([]K, len(signatureTable))}\n", k.iface, k.iface)
		n := 0
		for _, f := range l.functions {
			for _, form := range f.forms {
				for _, sig := range form.signatures {
					n++
					if f.kind.short == k.kind {
						p("\tks.k[%d] = impl.%s(Signature{%d})\n", n, sig.method, n)
					}
				}
			}
		}
		p("\treturn ks\n}\n\n")
	}
	p(`// Kernels holds the kernel of each signature of the functions of one kind.
type Kernels[K any] struct {
	k []K
}

// Of returns the kernel of the signature s. It returns the zero K for a
// signature of a function of another kind.
func (ks Kernels[K]) Of(s Signature) K { return ks.k[s.i] }

type functionEntry struct {
	name       string
	kind       Kind
	dependence Dependence
	forms      []Form
}

type formEntry struct {
	function       Function
	params         []Param
	star, distinct bool
	signatures     []Signature
	empty          EmptyResult
}

type signatureEntry struct {
	form      Form
	args      []sqltypes.Arg
	result    sqltypes.Result
	hasResult bool
}

`)
	var functionRows, formRows, signatureRows bytes.Buffer
	nForm, nSig := 0, 0
	for i, f := range l.functions {
		var forms []string
		for _, form := range f.forms {
			nForm++
			forms = append(forms, fmt.Sprintf("{%d}", nForm))
			var sigs []string
			for _, sig := range form.signatures {
				nSig++
				sigs = append(sigs, fmt.Sprintf("{%d}", nSig))
				args := make([]string, len(sig.args))
				for j, a := range sig.args {
					args[j] = a.goValue()
				}
				fmt.Fprintf(&signatureRows, "\t{form: Form{%d}", nForm)
				if len(args) > 0 {
					fmt.Fprintf(&signatureRows, ", args: []sqltypes.Arg{%s}", strings.Join(args, ", "))
				}
				if sig.result != nil {
					fmt.Fprintf(&signatureRows, ", result: %s, hasResult: true", sig.result.goValue())
				}
				signatureRows.WriteString("},\n")
			}
			fmt.Fprintf(&formRows, "\t{function: Function{%d}", i+1)
			if len(form.params) > 0 {
				params := make([]string, len(form.params))
				for j, prm := range form.params {
					params[j] = fmt.Sprintf("{name: %s, optional: %t, variadic: %t}", strconv.Quote(prm.name), prm.optional, prm.variadic)
				}
				fmt.Fprintf(&formRows, ", params: []Param{%s}", strings.Join(params, ", "))
			}
			fmt.Fprintf(&formRows, ", star: %t, distinct: %t, signatures: []Signature{%s}", form.star, form.distinct, strings.Join(sigs, ", "))
			if form.empty != nil {
				fmt.Fprintf(&formRows, ", empty: %s", form.empty.ident)
			}
			formRows.WriteString("},\n")
		}
		fmt.Fprintf(&functionRows, "\t{name: %s, kind: %s, dependence: %s, forms: []Form{%s}},\n", strconv.Quote(f.name), f.kind.ident, f.dependence.ident, strings.Join(forms, ", "))
	}
	p("// functionTable holds the functions. Its first entry is the zero value of\n// Function.\nvar functionTable = [...]functionEntry{\n\t{},\n%s}\n\n", functionRows.String())
	p("// formTable holds the forms. Its first entry is the zero value of Form.\nvar formTable = [...]formEntry{\n\t{},\n%s}\n\n", formRows.String())
	p("// signatureTable holds the signatures. Its first entry is the zero value of\n// Signature.\nvar signatureTable = [...]signatureEntry{\n\t{},\n%s}\n\n", signatureRows.String())
	p("// byName holds each function by its name.\nvar byName = map[string]Function{\n")
	for _, f := range l.functions {
		p("\t%s: %s,\n", strconv.Quote(f.name), f.ident)
	}
	p("}\n\n")
	l.tokens().write(&b)
	src, err := formatGo(l.path, b.Bytes())
	if err != nil {
		return nil, err
	}
	return outputs{path.Join(listGoDir, "functions", "zz_generated.go"): src}, nil
}

// writeGoEnum writes a Go type for an enum of a list, with a constant for
// each value and the comment of the value, and a method String that returns
// the name of the value without the prefix, in lower case.
func writeGoEnum(b *bytes.Buffer, typ, doc string, values []*enumText) {
	fmt.Fprintf(b, "// %s\n// The zero value is not one of the values.\ntype %s int32\n\n// The values of %s.\nconst (\n", doc, typ, typ)
	for _, v := range values {
		fmt.Fprintf(b, "\t// %s\n", v.text)
		for _, line := range v.doc {
			fmt.Fprintf(b, "\t// %s\n", line)
		}
		fmt.Fprintf(b, "\t%s %s = %d\n", v.ident, typ, v.number)
	}
	fmt.Fprintf(b, ")\n\n// String returns the name of the value in lower case, or \"\" for a number\n// that is not a value.\nfunc (v %s) String() string {\n\tswitch v {\n", typ)
	for _, v := range values {
		fmt.Fprintf(b, "\tcase %s:\n\t\treturn %q\n", v.ident, v.short)
	}
	b.WriteString("\t}\n\treturn \"\"\n}\n\n")
}
