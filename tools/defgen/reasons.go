package main

import (
	"bytes"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
)

// reasonsPath is the list of the errors that the server returns. The official
// SDKs use it, so defgen reads it with its own code.
const reasonsPath = "defs/reasons.txtpb"

// The Go packages of the list of errors: one for the server, and one for the
// official Go SDK.
const (
	reasonsServerDir = "internal/gen/defs/reasons"
	reasonsSDKDir    = "api/go/reasons"
)

// reasonsIdents are the identifiers that the Go code of the list of errors
// declares for itself. No item can give one of them.
var reasonsIdents = []string{"Error", "MetadataField", "Retry", "Lookup", "RetryOf"}

// reasons is the list of errors that defgen has read and checked.
type reasons struct {
	path    string
	errors  []errorDef
	fields  []fieldDef
	retries []retryDef // the values of the enum Retry, without the zero value
	// retryEnum is the full name of the enum Retry.
	retryEnum protoreflect.FullName
	// fallbacks give the retry of a gRPC code whose pair with a reason is not
	// in the list. A code that they do not name has fallbackOther.
	fallbacks     []fallbackDef
	fallbackOther *retryDef
}

// errorDef is one error that the server returns.
type errorDef struct {
	reason    string // "" when only the gRPC code identifies the error
	code      string // the name of the value of google.rpc.Code
	codeNum   int32
	situation string
	retry     *retryDef
	metadata  []*fieldDef // the fields whose reasons name this error
	ident     string
}

// fieldDef is one field of the metadata of google.rpc.ErrorInfo.
type fieldDef struct {
	name            string
	description     string
	reasons         []string
	errorsWithField string
	values          []string
	ident           string
}

// retryDef is one value of the enum Retry. Its leading comment is the text of
// the table.
type retryDef struct {
	name   string
	number int32
	text   string
	ident  string
}

// fallbackDef is the retry of a gRPC code alone.
type fallbackDef struct {
	code    string
	codeNum int32
	retry   *retryDef
}

// codeFallbacks give the retry that the official SDK uses when the pair of a
// gRPC code and a reason is not in the list: the SDK decides by the gRPC code
// alone. The keys name values of google.rpc.Code, and the values name values
// of the enum Retry.
var codeFallbacks = []struct{ code, retry string }{
	{"ABORTED", "RETRY_ALWAYS"},
	{"UNAVAILABLE", "RETRY_ALWAYS"},
	{"UNKNOWN", "RETRY_IF_IDEMPOTENCY_KEY"},
	{"DEADLINE_EXCEEDED", "RETRY_IF_IDEMPOTENCY_KEY"},
}

// otherCodeFallback is the retry for a gRPC code that codeFallbacks does not
// name.
const otherCodeFallback = "RETRY_NEVER"

// readReasons reads and checks the list of errors in the .txtpb file at p of
// root.
func readReasons(root fs.FS, p string, files *protoregistry.Files) (*reasons, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, err
	}
	s, err := reasonsShape(md)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	r := &reasons{path: p}
	if err := r.readRetries(s.retry.Enum()); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	if err := r.readFallbacks(s.code.Enum()); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	msg := dynamicpb.NewMessage(md)
	if err := (prototext.UnmarshalOptions{}).Unmarshal(data, msg); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}

	errs := msg.Get(s.errors).List()
	for i := range errs.Len() {
		item := errs.Get(i).Message()
		e := errorDef{
			reason:    item.Get(s.name).String(),
			codeNum:   int32(item.Get(s.code).Enum()),
			situation: item.Get(s.situation).String(),
		}
		if err := r.checkError(&e, s, int32(item.Get(s.retry).Enum())); err != nil {
			return nil, fmt.Errorf("%s: error %d: %w", p, i+1, err)
		}
		r.errors = append(r.errors, e)
	}

	fields := msg.Get(s.fields).List()
	for i := range fields.Len() {
		item := fields.Get(i).Message()
		f := fieldDef{
			name:            item.Get(s.fieldName).String(),
			description:     item.Get(s.description).String(),
			reasons:         stringValues(item.Get(s.reasons).List()),
			errorsWithField: item.Get(s.errorsWithField).String(),
			values:          stringValues(item.Get(s.values).List()),
		}
		if err := r.checkField(&f); err != nil {
			return nil, fmt.Errorf("%s: metadata field %d: %w", p, i+1, err)
		}
		r.fields = append(r.fields, f)
	}

	if err := r.checkErrors(); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	if err := r.checkFields(); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	if err := r.checkIdents(); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	return r, nil
}

// stringValues returns the values of a repeated string field.
func stringValues(l protoreflect.List) []string {
	var out []string
	for i := range l.Len() {
		out = append(out, l.Get(i).String())
	}
	return out
}

// reasonsSchema holds the fields of the schema of the list of errors.
type reasonsSchema struct {
	errors, fields                  protoreflect.FieldDescriptor
	name, code, situation, retry    protoreflect.FieldDescriptor
	fieldName, description, reasons protoreflect.FieldDescriptor
	errorsWithField, values         protoreflect.FieldDescriptor
}

// reasonsShape checks that md has the shape that defgen reads, and returns
// its fields.
func reasonsShape(md protoreflect.MessageDescriptor) (reasonsSchema, error) {
	var s reasonsSchema
	var err error
	field := func(md protoreflect.MessageDescriptor, name string, kind protoreflect.Kind, repeated bool) protoreflect.FieldDescriptor {
		if err != nil {
			return nil
		}
		f := md.Fields().ByName(protoreflect.Name(name))
		if f == nil || f.Kind() != kind || f.IsList() != repeated || f.IsMap() {
			form := kind.String()
			if repeated {
				form = "repeated " + form
			}
			err = fmt.Errorf("the message %s must have the field %s, a %s", md.FullName(), name, form)
			return nil
		}
		return f
	}
	s.errors = field(md, "errors", protoreflect.MessageKind, true)
	s.fields = field(md, "metadata_fields", protoreflect.MessageKind, true)
	if err != nil {
		return s, err
	}
	e := s.errors.Message()
	s.name = field(e, "name", protoreflect.StringKind, false)
	s.code = field(e, "code", protoreflect.EnumKind, false)
	s.situation = field(e, "situation", protoreflect.StringKind, false)
	s.retry = field(e, "retry", protoreflect.EnumKind, false)
	f := s.fields.Message()
	s.fieldName = field(f, "name", protoreflect.StringKind, false)
	s.description = field(f, "description", protoreflect.StringKind, false)
	s.reasons = field(f, "reasons", protoreflect.StringKind, true)
	s.errorsWithField = field(f, "errors_with_field", protoreflect.StringKind, false)
	s.values = field(f, "values", protoreflect.StringKind, true)
	if err != nil {
		return s, err
	}
	if c := s.code.Enum().FullName(); c != "google.rpc.Code" {
		return s, fmt.Errorf("the field %s must be a google.rpc.Code, not a %s", s.code.FullName(), c)
	}
	return s, nil
}

// readRetries reads the values of the enum Retry. Each value other than the
// zero value has a leading comment of one line, which is the text of the
// table.
func (r *reasons) readRetries(ed protoreflect.EnumDescriptor) error {
	r.retryEnum = ed.FullName()
	values := ed.Values()
	locs := ed.ParentFile().SourceLocations()
	for i := range values.Len() {
		v := values.Get(i)
		if v.Number() == 0 {
			continue
		}
		text := strings.TrimSpace(locs.ByDescriptor(v).LeadingComments)
		if text == "" || strings.Contains(text, "\n") {
			return fmt.Errorf("the value %s must have a leading comment of one line, because the comment is the text of the table", v.FullName())
		}
		r.retries = append(r.retries, retryDef{name: string(v.Name()), number: int32(v.Number()), text: text, ident: goName(string(v.Name()))})
	}
	return nil
}

// readFallbacks resolves codeFallbacks and otherCodeFallback against the
// enums of the schema.
func (r *reasons) readFallbacks(codes protoreflect.EnumDescriptor) error {
	retry := func(name string) (*retryDef, error) {
		for i := range r.retries {
			if r.retries[i].name == name {
				return &r.retries[i], nil
			}
		}
		return nil, fmt.Errorf("the retry %s for a gRPC code alone is not a value of the enum Retry other than the zero value", name)
	}
	var err error
	if r.fallbackOther, err = retry(otherCodeFallback); err != nil {
		return err
	}
	for _, f := range codeFallbacks {
		v := codes.Values().ByName(protoreflect.Name(f.code))
		if v == nil {
			return fmt.Errorf("the gRPC code %s of a retry for a gRPC code alone is not a value of %s", f.code, codes.FullName())
		}
		rd, err := retry(f.retry)
		if err != nil {
			return err
		}
		r.fallbacks = append(r.fallbacks, fallbackDef{code: f.code, codeNum: int32(v.Number()), retry: rd})
	}
	return nil
}

// checkError checks one error by itself, and fills its code and its retry.
func (r *reasons) checkError(e *errorDef, s reasonsSchema, retry int32) error {
	if e.reason != "" && !itemNameRE.MatchString(e.reason) {
		return fmt.Errorf("the name %q must be letters and digits, with one \"_\", \"-\", or \".\" between them", e.reason)
	}
	code := s.code.Enum().Values().ByNumber(protoreflect.EnumNumber(e.codeNum))
	if e.codeNum == 0 || code == nil {
		return fmt.Errorf("the field code must be a gRPC code other than OK")
	}
	e.code = string(code.Name())
	for i := range r.retries {
		if r.retries[i].number == retry {
			e.retry = &r.retries[i]
		}
	}
	if e.retry == nil {
		return fmt.Errorf("the field retry must be a value of %s other than the zero value", s.retry.Enum().FullName())
	}
	if e.situation == "" {
		return fmt.Errorf("the field situation is empty")
	}
	if err := oneLine(e.situation); err != nil {
		return fmt.Errorf("the field situation %w", err)
	}
	e.ident = goName(e.reason)
	if e.reason == "" {
		e.ident = goName(e.code)
	}
	return nil
}

// checkErrors checks the rules that relate the errors: one reason always has
// the same gRPC code, and only one error has a given gRPC code and no reason.
func (r *reasons) checkErrors() error {
	for i, e := range r.errors {
		for j, o := range r.errors[:i] {
			switch {
			case e.reason != "" && e.reason == o.reason && e.code != o.code:
				return fmt.Errorf("error %d: the reason %s has the gRPC code %s, but error %d gives it the gRPC code %s; one reason always has the same gRPC code", i+1, e.reason, e.code, j+1, o.code)
			case e.reason != "" && e.reason == o.reason:
				return fmt.Errorf("error %d: the reason %s is not unique; error %d has it", i+1, e.reason, j+1)
			case e.reason == "" && o.reason == "" && e.code == o.code:
				return fmt.Errorf("error %d: the gRPC code %s has two errors with no reason; error %d is the other", i+1, e.code, j+1)
			}
		}
	}
	return nil
}

// checkField checks one metadata field by itself.
func (r *reasons) checkField(f *fieldDef) error {
	if !itemNameRE.MatchString(f.name) {
		return fmt.Errorf("the name %q must be letters and digits, with one \"_\", \"-\", or \".\" between them", f.name)
	}
	if f.description == "" {
		return fmt.Errorf("the field description of %s is empty", f.name)
	}
	if (len(f.reasons) == 0) == (f.errorsWithField == "") {
		return fmt.Errorf("the field %s must have either reasons or errors_with_field, and not both", f.name)
	}
	for _, v := range []string{f.description, f.errorsWithField} {
		if err := oneLine(v); err != nil {
			return fmt.Errorf("a field of %s %w", f.name, err)
		}
	}
	for i, v := range f.values {
		if v == "" || strings.ContainsAny(v, "`\r\n") {
			return fmt.Errorf("the value %q of %s must not be empty, and must have no \"`\" and no line break, because it is in a code span", v, f.name)
		}
		if slices.Contains(f.values[:i], v) {
			return fmt.Errorf("the value %q of %s is not unique", v, f.name)
		}
	}
	f.ident = "Metadata" + camelName(f.name)
	return nil
}

// checkFields checks the rules that relate the metadata fields to the other
// items: the names are unique, and each reason of a field is the reason of an
// error.
func (r *reasons) checkFields() error {
	for i := range r.fields {
		f := &r.fields[i]
		for j, o := range r.fields[:i] {
			if f.name == o.name {
				return fmt.Errorf("metadata field %d: the name %q is not unique; metadata field %d has it", i+1, f.name, j+1)
			}
		}
		for k, reason := range f.reasons {
			if slices.Contains(f.reasons[:k], reason) {
				return fmt.Errorf("metadata field %d: the reason %s is in the reasons of %s twice", i+1, reason, f.name)
			}
			e := r.errorWithReason(reason)
			if e == nil {
				return fmt.Errorf("metadata field %d: the reason %s of %s is not the reason of an error in the list", i+1, reason, f.name)
			}
			e.metadata = append(e.metadata, f)
		}
	}
	return nil
}

func (r *reasons) errorWithReason(reason string) *errorDef {
	for i := range r.errors {
		if reason != "" && r.errors[i].reason == reason {
			return &r.errors[i]
		}
	}
	return nil
}

// checkIdents checks that the items give distinct Go identifiers.
func (r *reasons) checkIdents() error {
	idents := map[string]string{}
	for _, id := range reasonsIdents {
		idents[id] = "the Go code of the list"
	}
	add := func(id, item string) error {
		if other, ok := idents[id]; ok {
			return fmt.Errorf("%s gives the Go identifier %s, which %s also gives", item, id, other)
		}
		idents[id] = item
		return nil
	}
	for _, v := range r.retries {
		if err := add(v.ident, "the value "+v.name); err != nil {
			return err
		}
	}
	for _, e := range r.errors {
		item := "the reason " + e.reason
		if e.reason == "" {
			item = "the error with the gRPC code " + e.code + " and no reason"
		}
		if err := add(e.ident, item); err != nil {
			return err
		}
	}
	for _, f := range r.fields {
		if err := add(f.ident, "the metadata field "+f.name); err != nil {
			return err
		}
	}
	return nil
}

// camelName returns the exported Go identifier for a name in camel case. It
// keeps the case of each letter, except that each part between the
// separators starts with an uppercase letter.
func camelName(name string) string {
	var b strings.Builder
	for part := range strings.FieldsFuncSeq(name, func(r rune) bool { return r == '_' || r == '-' || r == '.' }) {
		b.WriteString(strings.ToUpper(part[:1]) + part[1:])
	}
	return b.String()
}

// goFiles returns the Go package of the list for the server, and the one for
// the official Go SDK.
func (r *reasons) goFiles() (outputs, error) {
	want := outputs{}
	for _, dir := range []string{reasonsServerDir, reasonsSDKDir} {
		src, err := formatGo(r.path, r.goSource(dir == reasonsSDKDir))
		if err != nil {
			return nil, err
		}
		want[path.Join(dir, "zz_generated.go")] = src
	}
	return want, nil
}

// goSource returns the Go code of the list. Code outside the package cannot
// make an Error or a MetadataField other than the zero value, so it can use
// only the items of the list. The code for the official SDK also tells when
// the SDK sends a request again.
func (r *reasons) goSource(sdk bool) []byte {
	var b bytes.Buffer
	p := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	p("// Code generated by tools/defgen from %s. DO NOT EDIT.\n\n", r.path)
	if sdk {
		p("// Package reasons holds the errors that the server returns, the fields of\n")
		p("// their metadata, and when the official SDK sends a request again after each\n// error.\n")
	} else {
		p("// Package reasons holds the errors that the server returns, and the fields of\n// their metadata.\n")
	}
	p("package reasons\n\nimport (\n\t\"slices\"\n\n\t\"connectrpc.com/connect/v2\"\n)\n\n")

	p("// Error is one error that the server returns. Code outside this package can\n")
	p("// make only the zero value, which is not an error of the list.\n")
	p("type Error struct {\n\ti int\n}\n\n")
	p("// Reason returns the reason of the error. It returns \"\" when only the gRPC\n// code identifies the error.\n")
	p("func (e Error) Reason() string { return errorTable[e.i].reason }\n\n")
	p("// Code returns the gRPC code of the error.\n")
	p("func (e Error) Code() connect.Code { return errorTable[e.i].code }\n\n")
	if sdk {
		p("// Retry returns when the official SDK sends the request again after the\n// error.\n")
		p("func (e Error) Retry() Retry { return errorTable[e.i].retry }\n\n")
	}
	p("// Metadata returns the fields of the metadata that the list gives to the\n")
	p("// reason of the error. It does not return the fields that the list gives\n")
	p("// to errors that it names in words.\n")
	p("func (e Error) Metadata() []MetadataField { return slices.Clone(errorTable[e.i].metadata) }\n\n")

	p("// MetadataField is one field of the metadata of google.rpc.ErrorInfo. Code\n")
	p("// outside this package can make only the zero value, which is not a field of\n// the list.\n")
	p("type MetadataField struct {\n\ti int\n}\n\n")
	p("// Name returns the key of the field in the metadata.\n")
	p("func (f MetadataField) Name() string { return fieldTable[f.i].name }\n\n")
	p("// Values returns the values that the field can have. It returns nil when\n// the field can have any value.\n")
	p("func (f MetadataField) Values() []string { return slices.Clone(fieldTable[f.i].values) }\n\n")

	if sdk {
		p("// Retry tells when the official SDK sends a request again after an error.\n")
		p("type Retry int\n\n// The values of Retry.\nconst (\n")
		for _, v := range r.retries {
			p("\t// %s.\n\t%s Retry = %d\n", v.text, v.ident, v.number)
		}
		p(")\n\n")
		p("// Lookup returns the error of the list with the gRPC code and the reason.\n")
		p("// reason is \"\" for an error with no reason. The second result is false\n")
		p("// when the list has no such error.\n")
		p("func Lookup(code connect.Code, reason string) (Error, bool) {\n")
		p("\tfor i := 1; i < len(errorTable); i++ {\n")
		p("\t\tif errorTable[i].code == code && errorTable[i].reason == reason {\n")
		p("\t\t\treturn Error{i}, true\n\t\t}\n\t}\n\treturn Error{}, false\n}\n\n")
		p("// RetryOf returns when the official SDK sends the request again after an\n")
		p("// error with the gRPC code and the reason. reason is \"\" for an error with no\n")
		p("// reason. When the list has no error with the pair, RetryOf decides by the\n")
		p("// gRPC code alone.\n")
		p("func RetryOf(code connect.Code, reason string) Retry {\n")
		p("\tif e, ok := Lookup(code, reason); ok {\n\t\treturn e.Retry()\n\t}\n")
		p("\tif r, ok := codeRetries[code]; ok {\n\t\treturn r\n\t}\n")
		p("\treturn %s\n}\n\n", r.fallbackOther.ident)
		p("// codeRetries holds the retry for a gRPC code alone. Every other gRPC code\n// has %s.\n", r.fallbackOther.ident)
		p("var codeRetries = map[connect.Code]Retry{\n")
		for _, f := range r.fallbacks {
			p("\t%d: %s, // %s\n", f.codeNum, f.retry.ident, f.code)
		}
		p("}\n\n")
	}

	p("// The errors of the list, in the order of the list.\nvar (\n")
	for i, e := range r.errors {
		what := e.reason
		if e.reason == "" {
			what = "no reason, " + e.code
		}
		p("\t%s = Error{%d} // %s\n", e.ident, i+1, what)
	}
	p(")\n\n// The fields of the metadata, in the order of the list.\nvar (\n")
	for i, f := range r.fields {
		p("\t%s = MetadataField{%d} // %s\n", f.ident, i+1, f.name)
	}
	p(")\n\n")

	p("type errorEntry struct {\n\treason string\n\tcode connect.Code\n")
	if sdk {
		p("\tretry Retry\n")
	}
	p("\tmetadata []MetadataField\n}\n\n")
	p("// errorTable holds the errors. Its first entry is the zero value of Error.\n")
	p("var errorTable = [...]errorEntry{\n\t{},\n")
	for _, e := range r.errors {
		p("\t{\n\t\treason: %s,\n\t\tcode: %d, // %s\n", strconv.Quote(e.reason), e.codeNum, e.code)
		if sdk {
			p("\t\tretry: %s,\n", e.retry.ident)
		}
		if len(e.metadata) > 0 {
			ids := make([]string, len(e.metadata))
			for i, f := range e.metadata {
				ids[i] = f.ident
			}
			p("\t\tmetadata: []MetadataField{%s},\n", strings.Join(ids, ", "))
		}
		p("\t},\n")
	}
	p("}\n\n")

	p("type fieldEntry struct {\n\tname string\n\tvalues []string\n}\n\n")
	p("// fieldTable holds the fields of the metadata. Its first entry is the zero\n// value of MetadataField.\n")
	p("var fieldTable = [...]fieldEntry{\n\t{},\n")
	for _, f := range r.fields {
		p("\t{name: %s", strconv.Quote(f.name))
		if len(f.values) > 0 {
			quoted := make([]string, len(f.values))
			for i, v := range f.values {
				quoted[i] = strconv.Quote(v)
			}
			p(", values: []string{%s}", strings.Join(quoted, ", "))
		}
		p("},\n")
	}
	p("}\n")
	return b.Bytes()
}
