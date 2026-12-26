package dberr

import (
	"fmt"
	"slices"
	"strconv"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// domain is the domain of every google.rpc.ErrorInfo that the server
// returns.
const domain = "osmiadb"

// MaxBytes is the limit on the size of one error: the bytes of the message,
// and of each key and value of the metadata, added together. gRPC carries an
// error in the trailers, and a receiver replaces trailers that exceed its
// limit with another error. Many receivers have a limit of 8 KiB, and this
// limit leaves room for the encoding and for the other trailers.
const MaxBytes = 2048

// ellipsis ends a message or a value that Wire cut to fit in MaxBytes.
const ellipsis = "..."

// Error is an error that the server returns to a client. It has an error of
// the list, a message, and metadata. It can also have a cause, which the
// server never sends to the client.
type Error struct {
	err      reasons.Error
	message  string
	metadata []FieldValue
	cause    error
}

// FieldValue is one field of the metadata, with its value.
type FieldValue struct {
	field reasons.MetadataField
	value string
}

// Field returns the field f of the metadata with the constant value v.
func Field(f reasons.MetadataField, v ConstMsg) FieldValue {
	return FieldValue{field: f, value: string(v)}
}

// FieldIdent returns the field f of the metadata with the identifier v.
func FieldIdent(f reasons.MetadataField, v Ident) FieldValue {
	return FieldValue{field: f, value: v.s}
}

// FieldInt returns the field f of the metadata with the integer v, in
// decimal.
func FieldInt(f reasons.MetadataField, v int64) FieldValue {
	return FieldValue{field: f, value: strconv.FormatInt(v, 10)}
}

// FieldUint returns the field f of the metadata with the unsigned integer v,
// in decimal.
func FieldUint(f reasons.MetadataField, v uint64) FieldValue {
	return FieldValue{field: f, value: strconv.FormatUint(v, 10)}
}

// FieldMsg returns the field f of the metadata with the formatted message v.
func FieldMsg(f reasons.MetadataField, v Msg) FieldValue {
	return FieldValue{field: f, value: v.s}
}

// New returns the error e with the message and the fields of the metadata.
func New(e reasons.Error, message string, fields ...FieldValue) *Error {
	return &Error{err: e, message: message, metadata: fields}
}

// NewMsg returns the error e with the message m and the fields of the
// metadata.
func NewMsg(e reasons.Error, m Msg, fields ...FieldValue) *Error {
	return &Error{err: e, message: m.s, metadata: fields}
}

// Internal returns an error that reports a defect in the DB. cause says
// what the defect is. The server does not send cause to the client.
func Internal(cause error) *Error {
	return &Error{err: reasons.Internal, message: "internal error", cause: cause}
}

// Reason returns the error of the list.
func (e *Error) Reason() reasons.Error { return e.err }

// Error returns the message.
func (e *Error) Error() string { return e.message }

// Msg returns the message as a Msg, which another error or a log line may
// hold.
func (e *Error) Msg() Msg { return Msg{s: e.message} }

// Value returns the value of the field f of the metadata of e, the last
// one when e has the field twice, as Wire sends it. ok is false when e does
// not have the field.
func (e *Error) Value(f reasons.MetadataField) (_ string, ok bool) {
	for _, fv := range slices.Backward(e.metadata) {
		if fv.field == f {
			return fv.value, true
		}
	}
	return "", false
}

// Detail returns what the log of the operator holds of e: the message of the
// cause when e has one, and the message of e otherwise. Each place that
// builds a message or a cause passes no data value to it.
func (e *Error) Detail() string {
	if e.cause != nil {
		return e.cause.Error()
	}
	return e.message
}

// Unwrap returns the cause.
func (e *Error) Unwrap() error { return e.cause }

// Wire returns the error as the server sends it to the client. traceID is
// the trace ID of the request. The message of an INTERNAL error has the trace
// ID, so that a user can report it and an operator can find the log line of
// the request. Wire does not send the cause.
//
// When the error exceeds MaxBytes, Wire cuts the message first. It cuts the
// values of the metadata only when the keys and the values alone exceed
// MaxBytes.
//
// An error whose row in the list has no reason has no google.rpc.ErrorInfo.
// Its gRPC code alone identifies it.
func (e *Error) Wire(traceID string) *connect.Error {
	message := e.message
	if e.err == reasons.Internal {
		message += ", trace ID " + traceID
	}
	if e.err.Reason() == "" {
		return connect.NewError(e.err.Code(), cut(message, MaxBytes))
	}
	if err := checkValues(e.metadata); err != nil {
		return Internal(err).Wire(traceID)
	}
	metadata := fit(e.metadata)
	used := 0
	for k, v := range metadata {
		used += len(k) + len(v)
	}
	ce := connect.NewError(e.err.Code(), cut(message, MaxBytes-used))
	info := &errdetails.ErrorInfo{Reason: e.err.Reason(), Domain: domain}
	if len(metadata) > 0 {
		info.Metadata = metadata
	}
	d, err := connectproto.NewErrorDetail(info)
	if err != nil {
		// ErrorInfo is a Protobuf message, so NewErrorDetail does not fail.
		return Internal(err).Wire(traceID)
	}
	return ce.WithDetail(d)
}

// checkValues fails when a field of the list of the values of the field
// has a value that is not in that list. Such a value is a defect in the DB: a
// client compares the value with the list.
func checkValues(fields []FieldValue) error {
	for _, f := range fields {
		if vs := f.field.Values(); vs != nil && !slices.Contains(vs, f.value) {
			return fmt.Errorf("the metadata field %s has the value %q, which is not in its list", f.field.Name(), f.value)
		}
	}
	return nil
}

// fit returns the metadata as a map. When the keys and the values exceed
// MaxBytes, it cuts each value to an equal share of the space that the keys
// leave.
func fit(fields []FieldValue) map[string]string {
	if len(fields) == 0 {
		return nil
	}
	keys, values := 0, 0
	for _, f := range fields {
		keys += len(f.field.Name())
		values += len(f.value)
	}
	share := -1
	if keys+values > MaxBytes {
		share = max(MaxBytes-keys, 0) / len(fields)
	}
	m := make(map[string]string, len(fields))
	for _, f := range fields {
		v := f.value
		if share >= 0 {
			v = cut(v, share)
		}
		m[f.field.Name()] = v
	}
	return m
}

// cut returns s when it has n bytes or fewer. Otherwise it returns the
// longest start of s that ends at a whole UTF-8 character and, with ellipsis
// after it, has n bytes or fewer. It returns "" when n is too small for
// ellipsis.
func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	if n < len(ellipsis) {
		return ""
	}
	end := n - len(ellipsis)
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end] + ellipsis
}

// With returns a copy of e that also has the fields of the metadata.
func (e *Error) With(fields ...FieldValue) *Error {
	c := *e
	c.metadata = append(slices.Clip(e.metadata), fields...)
	return &c
}

// Replace returns a copy of e whose metadata replaces any existing entry for
// each field in fields and appends new fields, leaving other fields in place.
func (e *Error) Replace(fields ...FieldValue) *Error {
	c := *e
	out := make([]FieldValue, 0, len(e.metadata)+len(fields))
	for _, existing := range e.metadata {
		if !slices.ContainsFunc(fields, func(f FieldValue) bool { return f.field == existing.field }) {
			out = append(out, existing)
		}
	}
	for _, f := range fields {
		if i := slices.IndexFunc(out, func(o FieldValue) bool { return o.field == f.field }); i >= 0 {
			out[i] = f
		} else {
			out = append(out, f)
		}
	}
	c.metadata = out
	return &c
}

// Within returns a copy of e whose message says first where the error
// happened: what, then ": ", then the message of e. The copy keeps the
// reason, every field of the metadata, and the cause of e.
func (e *Error) Within(what string) *Error {
	c := *e
	c.message = what + ": " + e.message
	return &c
}

// WithinMsg returns a copy of e with the typed text what in front of its
// message, as Within does.
func (e *Error) WithinMsg(what Msg) *Error {
	c := *e
	c.message = what.s + ": " + e.message
	return &c
}

// RowError is the failure of one input row of a statement that skipped the
// row and went on. It has the error of the list, the message, and the
// metadata of the failure, without stepIndex and rowIndex: RowIndex names
// the row, and the result of the statement names the statement.
type RowError struct {
	RowIndex uint32
	Reason   reasons.Error
	Message  string
	Metadata map[string]string
}

// AsRowError returns e, the failure of the input row rowIndex, as a
// RowError. It fits the message and the metadata in MaxBytes as Wire does,
// and never cuts a UTF-8 character. It fails when a field of the metadata
// has a value that is not in the list of its values, which is a defect in
// the DB.
func AsRowError(e *Error, rowIndex uint32) (RowError, error) {
	fields := make([]FieldValue, 0, len(e.metadata))
	for _, f := range e.metadata {
		if f.field != reasons.MetadataStepIndex && f.field != reasons.MetadataRowIndex {
			fields = append(fields, f)
		}
	}
	if err := checkValues(fields); err != nil {
		return RowError{}, err
	}
	metadata := fit(fields)
	used := 0
	for k, v := range metadata {
		used += len(k) + len(v)
	}
	return RowError{RowIndex: rowIndex, Reason: e.err, Message: cut(e.message, MaxBytes-used), Metadata: metadata}, nil
}
