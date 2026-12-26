package model

import (
	"fmt"
	"io/fs"
	"slices"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

var reasonsIdents = []string{"Error", "MetadataField", "CodeFallback", "All", "Parse", "CodeFallbacks", "OtherCodeFallback"}

// ReasonsList is the validated list of server errors, metadata fields, and
// retry fallback policies.
type ReasonsList struct {
	path          string
	errors        []ErrorDef
	fields        []MetadataField
	retries       []RetryDef
	retryEnum     protoreflect.FullName
	fallbacks     []CodeFallback
	fallbackOther RetryDef
}

// Path returns the slash-separated path of defs/reasons.txtpb.
func (r ReasonsList) Path() string { return r.path }

// Errors returns a copy of the validated error definitions.
func (r ReasonsList) Errors() []ErrorDef {
	out := make([]ErrorDef, len(r.errors))
	for i, e := range r.errors {
		e.metadata = slices.Clone(e.metadata)
		out[i] = e
	}
	return out
}

// Fields returns a copy of the validated metadata field definitions.
func (r ReasonsList) Fields() []MetadataField {
	out := make([]MetadataField, len(r.fields))
	for i, f := range r.fields {
		f.reasons = slices.Clone(f.reasons)
		f.values = slices.Clone(f.values)
		out[i] = f
	}
	return out
}

// RetryEnumTexts returns the Retry enum definitions as EnumText values.
func (r ReasonsList) RetryEnumTexts() []EnumText {
	out := make([]EnumText, 0, len(r.retries))
	for _, v := range r.retries {
		out = append(out, EnumText{
			enum:   r.retryEnum,
			name:   v.name,
			number: v.number,
			text:   v.text,
			ident:  v.ident,
		})
	}
	return out
}

// Fallbacks returns a copy of the explicit gRPC code-only retry fallbacks.
func (r ReasonsList) Fallbacks() []CodeFallback { return slices.Clone(r.fallbacks) }

// FallbackOther returns the retry policy for unlisted gRPC codes.
func (r ReasonsList) FallbackOther() RetryDef { return r.fallbackOther }

// ErrorDef is one validated server error definition.
type ErrorDef struct {
	reason    string
	code      string
	codeNum   int32
	situation string
	retry     RetryDef
	metadata  []MetadataField
	ident     string
}

// Name returns the reason, or the gRPC code name when reason is empty.
func (e ErrorDef) Name() string {
	if e.reason == "" {
		return e.code
	}
	return e.reason
}

// Reason returns the error reason, or "" for code-only errors.
func (e ErrorDef) Reason() string { return e.reason }

// Code returns the google.rpc.Code enum value name.
func (e ErrorDef) Code() string { return e.code }

// CodeNum returns the numeric google.rpc.Code value.
func (e ErrorDef) CodeNum() int32 { return e.codeNum }

// Retry returns the retry policy of the error.
func (e ErrorDef) Retry() RetryDef { return e.retry }

// Metadata returns a copy of the metadata fields linked to this error's reason.
func (e ErrorDef) Metadata() []MetadataField {
	out := make([]MetadataField, len(e.metadata))
	for i, f := range e.metadata {
		f.reasons = slices.Clone(f.reasons)
		f.values = slices.Clone(f.values)
		out[i] = f
	}
	return out
}

// Ident returns the generated Go identifier of the error.
func (e ErrorDef) Ident() string { return e.ident }

// MetadataField is one validated google.rpc.ErrorInfo metadata field.
type MetadataField struct {
	name            string
	description     string
	reasons         []string
	errorsWithField string
	values          []string
	ident           string
}

// Name returns the metadata key name.
func (f MetadataField) Name() string { return f.name }

// Values returns a copy of the allowed values, or nil when unrestricted.
func (f MetadataField) Values() []string { return slices.Clone(f.values) }

// Ident returns the generated Go identifier of the metadata field.
func (f MetadataField) Ident() string { return f.ident }

// RetryDef is one non-zero value of the Retry enum.
type RetryDef struct {
	name   string
	number int32
	text   string
	ident  string
}

// Name returns the protobuf enum value name.
func (d RetryDef) Name() string { return d.name }

// CodeFallback pairs a gRPC code name with its fallback Retry policy.
type CodeFallback struct {
	code    string
	codeNum int32
	retry   RetryDef
}

// Code returns the google.rpc.Code enum value name.
func (f CodeFallback) Code() string { return f.code }

// CodeNum returns the numeric google.rpc.Code value.
func (f CodeFallback) CodeNum() int32 { return f.codeNum }

// Retry returns the fallback retry policy.
func (f CodeFallback) Retry() RetryDef { return f.retry }

type reasonsSchema struct {
	errors, fields                  protoreflect.FieldDescriptor
	codeFallbacks, otherFallback    protoreflect.FieldDescriptor
	name, code, situation, retry    protoreflect.FieldDescriptor
	fallbackCode, fallbackRetry     protoreflect.FieldDescriptor
	fieldName, description, reasons protoreflect.FieldDescriptor
	errorsWithField, values         protoreflect.FieldDescriptor
}

func readReasons(root fs.FS, p string, files *protoregistry.Files) (*ReasonsList, SourceDoc, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	s, err := reasonsShape(md)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	r := &ReasonsList{path: p}
	if err := r.readRetries(s.retry.Enum()); err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	if err := r.readFallbacks(msg, s); err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	errs := msg.Get(s.errors).List()
	for i := range errs.Len() {
		item := errs.Get(i).Message()
		e := ErrorDef{
			reason:    item.Get(s.name).String(),
			codeNum:   int32(item.Get(s.code).Enum()),
			situation: item.Get(s.situation).String(),
		}
		if err := r.checkError(&e, s, int32(item.Get(s.retry).Enum())); err != nil {
			return nil, SourceDoc{}, fmt.Errorf("%s: error %d: %w", p, i+1, err)
		}
		r.errors = append(r.errors, e)
	}
	fields := msg.Get(s.fields).List()
	for i := range fields.Len() {
		item := fields.Get(i).Message()
		f := MetadataField{
			name:            item.Get(s.fieldName).String(),
			description:     item.Get(s.description).String(),
			reasons:         stringValues(item.Get(s.reasons).List()),
			errorsWithField: item.Get(s.errorsWithField).String(),
			values:          stringValues(item.Get(s.values).List()),
		}
		if err := r.checkField(&f); err != nil {
			return nil, SourceDoc{}, fmt.Errorf("%s: metadata field %d: %w", p, i+1, err)
		}
		r.fields = append(r.fields, f)
	}
	if err := r.checkErrors(); err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	if err := r.checkFields(); err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	if err := r.checkIdents(); err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	return r, makeSourceDoc(p, md, msg), nil
}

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
	s.codeFallbacks = field(md, "code_fallbacks", protoreflect.MessageKind, true)
	s.otherFallback = field(md, "other_code_fallback", protoreflect.EnumKind, false)
	if err != nil {
		return s, err
	}
	e := s.errors.Message()
	s.name = field(e, "name", protoreflect.StringKind, false)
	s.code = field(e, "code", protoreflect.EnumKind, false)
	s.situation = field(e, "situation", protoreflect.StringKind, false)
	s.retry = field(e, "retry", protoreflect.EnumKind, false)
	fb := s.codeFallbacks.Message()
	s.fallbackCode = field(fb, "code", protoreflect.EnumKind, false)
	s.fallbackRetry = field(fb, "retry", protoreflect.EnumKind, false)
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
	if c := s.fallbackCode.Enum().FullName(); c != "google.rpc.Code" {
		return s, fmt.Errorf("the field %s must be a google.rpc.Code, not a %s", s.fallbackCode.FullName(), c)
	}
	if got, want := s.fallbackRetry.Enum().FullName(), s.retry.Enum().FullName(); got != want {
		return s, fmt.Errorf("the field %s must be a %s, not a %s", s.fallbackRetry.FullName(), want, got)
	}
	if got, want := s.otherFallback.Enum().FullName(), s.retry.Enum().FullName(); got != want {
		return s, fmt.Errorf("the field %s must be a %s, not a %s", s.otherFallback.FullName(), want, got)
	}
	return s, nil
}

func (r *ReasonsList) readRetries(ed protoreflect.EnumDescriptor) error {
	r.retryEnum = ed.FullName()
	locs := ed.ParentFile().SourceLocations()
	for _, v := range EnumValues(ed) {
		text := strings.TrimSpace(locs.ByDescriptor(v).LeadingComments)
		if text == "" || strings.Contains(text, "\n") {
			return fmt.Errorf("the value %s must have a leading comment of one line, because the comment is the text of the table", v.FullName())
		}
		r.retries = append(r.retries, RetryDef{
			name:   string(v.Name()),
			number: int32(v.Number()),
			text:   text,
			ident:  GoName(string(v.Name())),
		})
	}
	return nil
}

func isErrorRetry(name string) bool {
	switch name {
	case "RETRY_ALWAYS", "RETRY_IF_IDEMPOTENCY_KEY", "RETRY_WITH_NEW_TOKEN", "RETRY_NEVER":
		return true
	}
	return false
}

func isFallbackRetry(name string) bool {
	switch name {
	case "RETRY_ALWAYS", "RETRY_SAFE_OR_IDEMPOTENT", "RETRY_IF_IDEMPOTENCY_KEY", "RETRY_NEVER":
		return true
	}
	return false
}

func (r *ReasonsList) lookupRetry(num int32) (RetryDef, bool) {
	for _, rd := range r.retries {
		if rd.number == num {
			return rd, true
		}
	}
	return RetryDef{}, false
}

func (r *ReasonsList) readFallbacks(msg protoreflect.Message, s reasonsSchema) error {
	otherNum := int32(msg.Get(s.otherFallback).Enum())
	other, ok := r.lookupRetry(otherNum)
	if !ok {
		return fmt.Errorf("the field other_code_fallback must be a value of %s other than the zero value", s.otherFallback.Enum().FullName())
	}
	if !isFallbackRetry(other.name) {
		return fmt.Errorf("the field other_code_fallback must be RETRY_ALWAYS, RETRY_SAFE_OR_IDEMPOTENT, RETRY_IF_IDEMPOTENCY_KEY, or RETRY_NEVER, not %s", other.name)
	}
	r.fallbackOther = other

	fbs := msg.Get(s.codeFallbacks).List()
	if fbs.Len() == 0 {
		return fmt.Errorf("the field code_fallbacks is empty")
	}
	seen := map[string]int{}
	for i := range fbs.Len() {
		item := fbs.Get(i).Message()
		codeNum := int32(item.Get(s.fallbackCode).Enum())
		code := s.fallbackCode.Enum().Values().ByNumber(protoreflect.EnumNumber(codeNum))
		if codeNum == 0 || code == nil {
			return fmt.Errorf("code fallback %d: the field code must be a gRPC code other than OK", i+1)
		}
		codeName := string(code.Name())
		if prev, dup := seen[codeName]; dup {
			return fmt.Errorf("code fallback %d: the gRPC code %s is not unique; code fallback %d has it", i+1, codeName, prev)
		}
		seen[codeName] = i + 1

		retryNum := int32(item.Get(s.fallbackRetry).Enum())
		rd, ok := r.lookupRetry(retryNum)
		if !ok {
			return fmt.Errorf("code fallback %d: the field retry must be a value of %s other than the zero value", i+1, s.fallbackRetry.Enum().FullName())
		}
		if !isFallbackRetry(rd.name) {
			return fmt.Errorf("code fallback %d: the field retry must be RETRY_ALWAYS, RETRY_SAFE_OR_IDEMPOTENT, RETRY_IF_IDEMPOTENCY_KEY, or RETRY_NEVER, not %s", i+1, rd.name)
		}
		r.fallbacks = append(r.fallbacks, CodeFallback{code: codeName, codeNum: codeNum, retry: rd})
	}
	return nil
}

func (r *ReasonsList) checkError(e *ErrorDef, s reasonsSchema, retry int32) error {
	if e.reason != "" && !itemNameRE.MatchString(e.reason) {
		return fmt.Errorf("the name %q must be letters and digits, with one \"_\", \"-\", or \".\" between them", e.reason)
	}
	code := s.code.Enum().Values().ByNumber(protoreflect.EnumNumber(e.codeNum))
	if e.codeNum == 0 || code == nil {
		return fmt.Errorf("the field code must be a gRPC code other than OK")
	}
	e.code = string(code.Name())
	rd, ok := r.lookupRetry(retry)
	if !ok {
		return fmt.Errorf("the field retry must be a value of %s other than the zero value", s.retry.Enum().FullName())
	}
	if !isErrorRetry(rd.name) {
		return fmt.Errorf("the field retry must be RETRY_ALWAYS, RETRY_IF_IDEMPOTENCY_KEY, RETRY_WITH_NEW_TOKEN, or RETRY_NEVER, not %s", rd.name)
	}
	e.retry = rd
	if e.situation == "" {
		return fmt.Errorf("the field situation is empty")
	}
	if err := oneLine(e.situation); err != nil {
		return fmt.Errorf("the field situation %w", err)
	}
	e.ident = GoName(e.reason)
	if e.reason == "" {
		e.ident = GoName(e.code)
	}
	return nil
}

func (r *ReasonsList) checkErrors() error {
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

func (r *ReasonsList) checkField(f *MetadataField) error {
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
	f.ident = "Metadata" + CamelName(f.name)
	return nil
}

func (r *ReasonsList) checkFields() error {
	for i := range r.fields {
		f := r.fields[i]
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

func (r *ReasonsList) errorWithReason(reason string) *ErrorDef {
	for i := range r.errors {
		if reason != "" && r.errors[i].reason == reason {
			return &r.errors[i]
		}
	}
	return nil
}

func (r *ReasonsList) checkIdents() error {
	idents := map[string]string{}
	for _, id := range slices.Concat(reasonsIdents, DefaultTokenNames().Reserved()) {
		idents[id] = "the Go code of the list"
	}
	add := func(id, item string) error {
		if other, ok := idents[id]; ok {
			return fmt.Errorf("%s gives the Go identifier %s, which %s also gives", item, id, other)
		}
		idents[id] = item
		return nil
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
