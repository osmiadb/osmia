package dberr

import (
	"errors"
	"maps"
	"math"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

func TestWireHasTheCodeTheMessageAndErrorInfo(t *testing.T) {
	ce := New(reasons.ObjectNotFound, "table app.users does not exist",
		Field(reasons.MetadataObjectType, "TABLE"), Field(reasons.MetadataObjectName, "app.users")).Wire("t")
	if ce.Code() != connect.CodeNotFound || ce.Message() != "table app.users does not exist" {
		t.Errorf("Wire = %v, want NOT_FOUND with the message", ce)
	}
	if len(ce.Details()) != 1 {
		t.Fatalf("Wire has %d details, want 1", len(ce.Details()))
	}
	m, err := connectproto.UnmarshalErrorDetail(ce.Details()[0])
	if err != nil {
		t.Fatal(err)
	}
	info, ok := m.(*errdetails.ErrorInfo)
	if !ok || info.GetReason() != "OBJECT_NOT_FOUND" || info.GetDomain() != "osmiadb" ||
		info.GetMetadata()["objectType"] != "TABLE" || info.GetMetadata()["objectName"] != "app.users" {
		t.Errorf("the detail is %v, want ErrorInfo of OBJECT_NOT_FOUND with the metadata", m)
	}
}

// NewMsg gives the error with the text of the Msg as its message, and the
// metadata.
func TestNewMsgHasTheTextOfTheMsg(t *testing.T) {
	e := NewMsg(reasons.InvalidValue, Sprintf("the text has %d bytes", 3), FieldInt(reasons.MetadataLimit, 2))
	if limit, ok := e.Value(reasons.MetadataLimit); e.Reason() != reasons.InvalidValue || e.Error() != "the text has 3 bytes" || !ok || limit != "2" {
		t.Errorf("NewMsg = %v %q %q, want INVALID_VALUE with the text and the limit 2", e.Reason(), e.Error(), limit)
	}
}

func TestFieldMsgAndWithinMsg(t *testing.T) {
	inner := NewMsg(reasons.InvalidValue, Sprintf("bad value"),
		FieldMsg(reasons.MetadataPath, Sprintf("a.%s", Ident{s: "b"})),
		Field(reasons.MetadataLimit, "row"))
	inner.cause = errors.New("inner cause")
	got, ok := inner.Value(reasons.MetadataPath)
	if !ok || got != "a.b" {
		t.Fatalf("FieldMsg value = (%q, %t), want (\"a.b\", true)", got, ok)
	}
	wrapped := inner.WithinMsg(Sprintf("step %d", 2))
	if wrapped.Error() != "step 2: bad value" {
		t.Errorf("WithinMsg message = %q, want \"step 2: bad value\"", wrapped.Error())
	}
	if wrapped.Reason() != reasons.InvalidValue || !errors.Is(wrapped, inner.cause) {
		t.Errorf("WithinMsg dropped reason %v or cause %v", wrapped.Reason(), wrapped.Unwrap())
	}
	if got := metadata(t, wrapped.Wire("t")); len(got) != 2 || got["path"] != "a.b" || got["limit"] != "row" {
		t.Errorf("WithinMsg metadata = %v, want path=a.b and limit=row", got)
	}
	if inner.Error() != "bad value" {
		t.Errorf("WithinMsg mutated receiver message to %q", inner.Error())
	}
	if got := Const(ConstMsg("100%")).String(); got != "100%" {
		t.Errorf("Const(\"100%%\") = %q, want \"100%%\"", got)
	}
}

func TestDurationAndRFC3339NanoMsg(t *testing.T) {
	for _, d := range []time.Duration{
		0,
		time.Nanosecond,
		-time.Nanosecond,
		1500 * time.Nanosecond,
		250 * time.Microsecond,
		1250 * time.Microsecond,
		1500 * time.Millisecond,
		-65*time.Second - 40*time.Millisecond,
		2*time.Hour + 3*time.Minute + 4*time.Second + 500*time.Microsecond,
		math.MaxInt64,
		math.MinInt64,
	} {
		if got, want := DurationMsg(d).String(), d.String(); got != want {
			t.Errorf("DurationMsg(%v) = %q, want %q", d, got, want)
		}
	}
	loc := time.FixedZone("JST", 9*3600)
	for _, tm := range []time.Time{
		time.Date(2026, 12, 19, 12, 34, 56, 0, time.UTC),
		time.Date(2026, 12, 19, 12, 34, 56, 120_000_000, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, 999_999_999, time.UTC),
		time.Date(2026, 12, 19, 21, 34, 56, 5, loc),
	} {
		if got, want := RFC3339NanoMsg(tm).String(), tm.UTC().Format(time.RFC3339Nano); got != want {
			t.Errorf("RFC3339NanoMsg(%v) = %q, want %q", tm, got, want)
		}
	}
}

func TestInternalDoesNotSendTheCause(t *testing.T) {
	cause := errors.New("the secret cause")
	e := Internal(cause)
	if !errors.Is(e, cause) {
		t.Error("Internal does not wrap its cause")
	}
	ce := e.Wire("4bf92f3577b34da6a3ce929d0e0e4736")
	if ce.Code() != connect.CodeInternal || errors.Is(ce, cause) || len(ce.Details()) != 0 ||
		strings.Contains(ce.Message(), "secret") {
		t.Errorf("Wire = %v with %d details, want INTERNAL without the cause", ce, len(ce.Details()))
	}
	if !strings.Contains(ce.Message(), "4bf92f3577b34da6a3ce929d0e0e4736") {
		t.Errorf("the message %q does not have the trace ID", ce.Message())
	}
}

// size returns the size of ce as MaxBytes counts it.
func size(t *testing.T, ce *connect.Error) int {
	t.Helper()
	n := len(ce.Message())
	for _, d := range ce.Details() {
		m, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			t.Fatal(err)
		}
		for k, v := range m.(*errdetails.ErrorInfo).GetMetadata() {
			n += len(k) + len(v)
		}
	}
	return n
}

func TestWireCutsALongMessageToTheLimit(t *testing.T) {
	name := strings.Repeat("é", MaxBytes)
	ce := New(reasons.ObjectNotFound, "table "+name+" does not exist",
		Field(reasons.MetadataObjectType, "TABLE"), Field(reasons.MetadataObjectName, "app.users")).Wire("t")
	if got := size(t, ce); got > MaxBytes || got < MaxBytes-len("é")-len(ellipsis) {
		t.Errorf("the error has %d bytes, want at most %d and close to it", got, MaxBytes)
	}
	if !utf8.ValidString(ce.Message()) || !strings.HasSuffix(ce.Message(), ellipsis) {
		t.Errorf("the cut message is not valid UTF-8 that ends with %q", ellipsis)
	}
	m, err := connectproto.UnmarshalErrorDetail(ce.Details()[0])
	if err != nil {
		t.Fatal(err)
	}
	if got := m.(*errdetails.ErrorInfo).GetMetadata()["objectName"]; got != "app.users" {
		t.Errorf("objectName = %q, want the value without a cut", got)
	}
}

func TestWireCutsTheMetadataOnlyWhenItAloneExceedsTheLimit(t *testing.T) {
	long := strings.Repeat("a", MaxBytes)
	ce := New(reasons.ObjectNotFound, "the object does not exist",
		Field(reasons.MetadataObjectType, "TABLE"), Field(reasons.MetadataObjectName, ConstMsg(long))).Wire("t")
	if got := size(t, ce); got > MaxBytes {
		t.Errorf("the error has %d bytes, want at most %d", got, MaxBytes)
	}
}

func TestWireKeepsAnErrorWithinTheLimit(t *testing.T) {
	msg := strings.Repeat("m", MaxBytes-len("objectName")-len("x"))
	ce := New(reasons.ObjectNotFound, msg, Field(reasons.MetadataObjectName, "x")).Wire("t")
	if ce.Message() != msg {
		t.Error("Wire cut a message that fits in the limit")
	}
}

func TestWireCutsAnErrorWithoutReason(t *testing.T) {
	ce := New(reasons.Cancelled, strings.Repeat("m", MaxBytes+1)).Wire("t")
	if ce.Code() != connect.CodeCanceled || len(ce.Details()) != 0 || len(ce.Message()) > MaxBytes {
		t.Errorf("Wire = %d bytes with code %v and %d details, want CANCELLED without details within the limit",
			len(ce.Message()), ce.Code(), len(ce.Details()))
	}
}

// metadata returns the metadata of the ErrorInfo of ce.
func metadata(t *testing.T, ce *connect.Error) map[string]string {
	t.Helper()
	m, err := connectproto.UnmarshalErrorDetail(ce.Details()[0])
	if err != nil {
		t.Fatal(err)
	}
	return m.(*errdetails.ErrorInfo).GetMetadata()
}

func TestWithAddsFieldsToACopy(t *testing.T) {
	e := New(reasons.ObjectNotFound, "table t does not exist", Field(reasons.MetadataObjectType, "TABLE"))
	a := e.With(Field(reasons.MetadataStepIndex, "1"))
	b := e.With(Field(reasons.MetadataStepIndex, "2"))
	if got := metadata(t, a.Wire("t")); got["objectType"] != "TABLE" || got["stepIndex"] != "1" || a.Reason() != reasons.ObjectNotFound || a.Error() != e.Error() {
		t.Errorf("With(stepIndex=1) has the metadata %v, want objectType=TABLE and stepIndex=1 with the reason and the message of e", got)
	}
	if got := metadata(t, b.Wire("t")); got["stepIndex"] != "2" {
		t.Errorf("a second With has the metadata %v, want stepIndex=2", got)
	}
	if got := metadata(t, e.Wire("t")); len(got) != 1 {
		t.Errorf("e has the metadata %v after With, want objectType alone", got)
	}
}

func TestWithinPrefixesTheMessageAndKeepsTheRest(t *testing.T) {
	cause := errors.New("cause")
	e := New(reasons.SizeLimitExceeded, "a value is too large",
		Field(reasons.MetadataLimit, "computed_value"),
		Field(reasons.MetadataColumn, "c"))
	e.cause = cause
	w := e.Within("the condition of c")
	if w.Error() != "the condition of c: a value is too large" || w.Reason() != reasons.SizeLimitExceeded || !errors.Is(w, cause) {
		t.Errorf("Within = %q with the reason %v, want the prefixed message, the reason of e, and its cause", w.Error(), w.Reason())
	}
	if got := metadata(t, w.Wire("t")); len(got) != 2 || got["limit"] != "computed_value" || got["column"] != "c" {
		t.Errorf("Within has the metadata %v, want limit=computed_value and column=c", got)
	}
	if e.Error() != "a value is too large" {
		t.Errorf("e has the message %q after Within, want its own", e.Error())
	}
}

func TestWireTurnsAValueOutsideTheListOfAFieldIntoInternal(t *testing.T) {
	for _, v := range []string{"table", "TABLES", ""} {
		ce := New(reasons.ObjectNotFound, "the table app.users does not exist",
			Field(reasons.MetadataObjectType, ConstMsg(v)), Field(reasons.MetadataObjectName, "app.users")).Wire("t")
		if ce.Code() != connect.CodeInternal || strings.Contains(ce.Message(), "app.users") {
			t.Errorf("Wire with objectType %q = %v, want INTERNAL without the message", v, ce)
		}
	}
	for _, v := range reasons.MetadataObjectType.Values() {
		ce := New(reasons.ObjectNotFound, "m", Field(reasons.MetadataObjectType, ConstMsg(v))).Wire("t")
		if ce.Code() != connect.CodeNotFound {
			t.Errorf("Wire with objectType %q = %v, want NOT_FOUND", v, ce)
		}
	}
}

// AsRowError keeps the reason and every field of the metadata but stepIndex
// and rowIndex, and takes the row from its argument.
func TestAsRowErrorDropsTheStepAndTheRow(t *testing.T) {
	e := New(reasons.UniqueViolation, "the row breaks the UNIQUE constraint u_email",
		Field(reasons.MetadataStepIndex, "3"), Field(reasons.MetadataRowIndex, "9"),
		Field(reasons.MetadataConstraint, "u_email"), Field(reasons.MetadataColumn, "email"),
		Field(reasons.MetadataLink, "owner"), Field(reasons.MetadataLimit, "row"))
	re, err := AsRowError(e, 7)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"constraint": "u_email", "column": "email", "link": "owner", "limit": "row"}
	if re.RowIndex != 7 || re.Reason != reasons.UniqueViolation || re.Message != e.Error() || !maps.Equal(re.Metadata, want) {
		t.Errorf("AsRowError = %+v, want row 7, UNIQUE_VIOLATION, the message, and the metadata %v", re, want)
	}
	re, err = AsRowError(New(reasons.DivisionByZero, "a value was divided by 0", Field(reasons.MetadataRowIndex, "1")), 1)
	if err != nil || re.Metadata != nil {
		t.Errorf("AsRowError of an error with rowIndex alone = %+v, %v, want no metadata", re, err)
	}
}

// AsRowError refuses a value of a field that is not in the list of the
// values of the field, as Wire does: such a value can be a data value.
func TestAsRowErrorRefusesAValueOutsideTheListOfAField(t *testing.T) {
	for _, v := range []string{"ROW", "a value of the data", ""} {
		if _, err := AsRowError(New(reasons.SizeLimitExceeded, "the row is too large", Field(reasons.MetadataLimit, ConstMsg(v))), 0); err == nil {
			t.Errorf("AsRowError with limit %q succeeded, want an error", v)
		}
	}
	for _, v := range reasons.MetadataLimit.Values() {
		if _, err := AsRowError(New(reasons.SizeLimitExceeded, "the row is too large", Field(reasons.MetadataLimit, ConstMsg(v))), 0); err != nil {
			t.Errorf("AsRowError with limit %q: %v", v, err)
		}
	}
}

// rowErrorBytes returns the size of re that MaxBytes bounds: the bytes of
// the message, and of each key and value of the metadata.
func rowErrorBytes(re RowError) int {
	n := len(re.Message)
	for k, v := range re.Metadata {
		n += len(k) + len(v)
	}
	return n
}

// AsRowError fits the message and the metadata in MaxBytes at each size
// around the limit, and cuts the message at a whole UTF-8 character, also
// where a character of 2, 3, or 4 bytes crosses the limit.
func TestAsRowErrorCutsTheMessageAtACharacter(t *testing.T) {
	const meta = len("constraint") + len("u")
	for _, r := range []string{"é", "あ", "😀"} {
		for total := MaxBytes - 3; total <= MaxBytes+2; total++ {
			for pad := range len(r) {
				body := strings.Repeat("m", pad) + strings.Repeat(r, MaxBytes)
				msg := body[:total-meta]
				for !utf8.ValidString(msg) {
					msg = msg[:len(msg)-1]
				}
				re, err := AsRowError(New(reasons.CheckViolation, msg, Field(reasons.MetadataConstraint, "u")), 0)
				if err != nil {
					t.Fatal(err)
				}
				switch got := rowErrorBytes(re); {
				case got > MaxBytes || !utf8.ValidString(re.Message):
					t.Errorf("%q, %d bytes: the row error has %d bytes, valid UTF-8 %v, want at most %d bytes of valid UTF-8", r, len(msg)+meta, got, utf8.ValidString(re.Message), MaxBytes)
				case len(msg)+meta <= MaxBytes && re.Message != msg:
					t.Errorf("%q, %d bytes: AsRowError cut a message that fits", r, len(msg)+meta)
				case len(msg)+meta > MaxBytes && (!strings.HasSuffix(re.Message, ellipsis) || !strings.HasPrefix(msg, strings.TrimSuffix(re.Message, ellipsis)) || got < MaxBytes-len(r)+1):
					t.Errorf("%q, %d bytes: the cut message has %d bytes, want the longest start of the message with %q within %d bytes", r, len(msg)+meta, got, ellipsis, MaxBytes)
				}
			}
		}
	}
}

// AsRowError cuts the values of the metadata when the keys and the values
// alone exceed MaxBytes.
func TestAsRowErrorCutsTheMetadataWhenItAloneExceedsTheLimit(t *testing.T) {
	re, err := AsRowError(New(reasons.NotNullViolation, "the column is NULL",
		Field(reasons.MetadataObjectName, ConstMsg(strings.Repeat("ü", MaxBytes))), Field(reasons.MetadataColumn, "c")), 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := rowErrorBytes(re); got > MaxBytes || !utf8.ValidString(re.Metadata["objectName"]) {
		t.Errorf("the row error has %d bytes, want at most %d of valid UTF-8", got, MaxBytes)
	}
}

// Value gives the value of a field of the metadata, the last one of a field
// that the error has twice, and no value of a field that it does not have.
func TestValueGivesAFieldOfTheMetadata(t *testing.T) {
	e := New(reasons.SizeLimitExceeded, "m", Field(reasons.MetadataLimit, "row")).With(Field(reasons.MetadataRowIndex, "1"), Field(reasons.MetadataLimit, "event"))
	if v, ok := e.Value(reasons.MetadataLimit); !ok || v != "event" {
		t.Errorf("Value(limit) = %q, %v, want event", v, ok)
	}
	if v, ok := e.Value(reasons.MetadataColumn); ok {
		t.Errorf("Value(column) = %q, want no value", v)
	}
}

func TestReplaceReplacesFieldsInOrderWithoutDuplicatesOrMutation(t *testing.T) {
	e := New(reasons.CheckViolation, "check failed",
		Field(reasons.MetadataObjectType, "STREAM"),
		Field(reasons.MetadataConstraint, "c1"),
		Field(reasons.MetadataObjectName, "public.s"),
		Field(reasons.MetadataObjectType, "QUEUE"),
	)
	got := e.Replace(
		Field(reasons.MetadataObjectType, "TABLE"),
		Field(reasons.MetadataObjectName, "public.t"),
		Field(reasons.MetadataOnDelete, "h1"),
		Field(reasons.MetadataTarget, "public.s"),
		Field(reasons.MetadataOnDelete, "h2"),
	)
	want := []FieldValue{
		Field(reasons.MetadataConstraint, "c1"),
		Field(reasons.MetadataObjectType, "TABLE"),
		Field(reasons.MetadataObjectName, "public.t"),
		Field(reasons.MetadataOnDelete, "h2"),
		Field(reasons.MetadataTarget, "public.s"),
	}
	if len(got.metadata) != len(want) {
		t.Fatalf("Replace metadata = %+v, want %+v", got.metadata, want)
	}
	for i := range want {
		if got.metadata[i].field != want[i].field || got.metadata[i].value != want[i].value {
			t.Errorf("Replace metadata[%d] = %+v, want %+v", i, got.metadata[i], want[i])
		}
	}
	if got.Reason() != reasons.CheckViolation || got.Error() != "check failed" {
		t.Errorf("Replace changed reason or message: %v %q", got.Reason(), got.Error())
	}
	// Receiver remains unchanged (no aliasing or mutation).
	if len(e.metadata) != 4 || e.metadata[0].value != "STREAM" || e.metadata[2].value != "public.s" || e.metadata[3].value != "QUEUE" {
		t.Errorf("Replace mutated receiver metadata to %+v", e.metadata)
	}
	// Passing no fields leaves a clean copy of the receiver.
	unchanged := got.Replace()
	if len(unchanged.metadata) != len(want) {
		t.Errorf("Replace() metadata len = %d, want %d", len(unchanged.metadata), len(want))
	}
}
