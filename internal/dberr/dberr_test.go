package dberr

import (
	"errors"
	"strings"
	"testing"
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
		Field(reasons.MetadataObjectType, "TABLE"), Field(reasons.MetadataObjectName, long)).Wire("t")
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
	e := New(reasons.SizeLimitExceeded, "a value is too large", Field(reasons.MetadataLimit, "computed_value"))
	e.cause = cause
	w := e.Within("the condition of c")
	if w.Error() != "the condition of c: a value is too large" || w.Reason() != reasons.SizeLimitExceeded || !errors.Is(w, cause) {
		t.Errorf("Within = %q with the reason %v, want the prefixed message, the reason of e, and its cause", w.Error(), w.Reason())
	}
	if got := metadata(t, w.Wire("t")); len(got) != 1 || got["limit"] != "computed_value" {
		t.Errorf("Within has the metadata %v, want limit=computed_value", got)
	}
	if e.Error() != "a value is too large" {
		t.Errorf("e has the message %q after Within, want its own", e.Error())
	}
}

func TestWireTurnsAValueOutsideTheListOfAFieldIntoInternal(t *testing.T) {
	for _, v := range []string{"table", "TABLES", ""} {
		ce := New(reasons.ObjectNotFound, "the table app.users does not exist",
			Field(reasons.MetadataObjectType, v), Field(reasons.MetadataObjectName, "app.users")).Wire("t")
		if ce.Code() != connect.CodeInternal || strings.Contains(ce.Message(), "app.users") {
			t.Errorf("Wire with objectType %q = %v, want INTERNAL without the message", v, ce)
		}
	}
	for _, v := range reasons.MetadataObjectType.Values() {
		ce := New(reasons.ObjectNotFound, "m", Field(reasons.MetadataObjectType, v)).Wire("t")
		if ce.Code() != connect.CodeNotFound {
			t.Errorf("Wire with objectType %q = %v, want NOT_FOUND", v, ce)
		}
	}
}
