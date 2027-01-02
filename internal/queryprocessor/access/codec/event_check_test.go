package codec

import (
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
)

func testStreamRef(t *testing.T) catalog.StreamRef {
	t.Helper()
	events := &catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns: []catalog.Column{
				{ID: 1, Name: "req", Type: types.Of(types.String)},
				{ID: 2, Name: "opt", Type: nullString},
			},
			MaxColumnID: 2,
		},
	}
	sv, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	ov, err := types.ParseName("object", "ev")
	if err != nil {
		t.Fatal(err)
	}
	return catalog.StreamRef{
		Kind:      catalog.KindStream,
		ID:        7,
		Name:      "public.ev",
		NameIdent: dberr.Qualified(dberr.IdentOf(sv), dberr.IdentOf(ov)),
		Events:    events,
	}
}

func TestCheckEventColumns(t *testing.T) {
	s := testStreamRef(t)

	if err := CheckEventColumns(s, []types.Value{types.StringValue("ok"), types.Null()}); err != nil {
		t.Fatalf("valid row rejected: %v", err)
	}
	if err := CheckEventColumns(s, []types.Value{types.StringValue("only-one")}); err == nil {
		t.Errorf("wrong value count accepted")
	}
	err := CheckEventColumns(s, []types.Value{types.Null(), types.Null()})
	wantReason(t, "NULL in non-nullable event column", err, reasons.NotNullViolation)
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("error = %T, want *dberr.Error", err)
	}
	if md := errMetadata(t, de); md[reasons.MetadataColumn.Name()] != "req" {
		t.Errorf("metadata column = %q, want %q", md[reasons.MetadataColumn.Name()], "req")
	}
	if err := CheckEventColumns(s, []types.Value{types.Int64Value(1), types.Null()}); err == nil {
		t.Errorf("mismatched column type accepted")
	}
	decType, err := types.DecimalOf(3, 1)
	if err != nil {
		t.Fatal(err)
	}
	decStream := s
	decEvents := s.Events.Clone()
	decEvents.Columns[0].Type = decType
	decStream.Events = &decEvents
	big, err := decimal.Parse("999.9")
	if err != nil {
		t.Fatal(err)
	}
	err = CheckEventColumns(decStream, []types.Value{types.DecimalValue(big), types.Null()})
	wantReason(t, "decimal out of range event column", err, reasons.ValueOutOfRange)
}

func TestCheckEventSize(t *testing.T) {
	s := testStreamRef(t)
	if err := CheckEventSize(s, eventMaxBytes); err != nil {
		t.Fatalf("event at exact limit rejected: %v", err)
	}
	err := CheckEventSize(s, eventMaxBytes+1)
	wantReason(t, "event over limit", err, reasons.SizeLimitExceeded)
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("error = %T, want *dberr.Error", err)
	}
	if md := errMetadata(t, de); md[reasons.MetadataLimit.Name()] != "event" {
		t.Errorf("metadata limit = %q, want %q", md[reasons.MetadataLimit.Name()], "event")
	}
}

func TestCheckHeaders(t *testing.T) {
	n, err := CheckHeaders([]logentry.StreamHeader{
		{Name: "a-1", Value: logentry.NewEventText("hi")},
		{Name: "b_2", Value: logentry.NewEventText("!")},
	})
	if err != nil || n != 9 {
		t.Fatalf("CheckHeaders valid = (%d, %v), want (9, nil)", n, err)
	}

	dup := []logentry.StreamHeader{
		{Name: "k", Value: logentry.NewEventText("1")},
		{Name: "k", Value: logentry.NewEventText("2")},
	}
	_, err = CheckHeaders(dup)
	wantReason(t, "duplicate header", err, reasons.InvalidRequest)

	tooMany := make([]logentry.StreamHeader, headersMax+1)
	for i := range tooMany {
		tooMany[i] = logentry.StreamHeader{Name: "a", Value: logentry.NewEventText("")}
	}
	_, err = CheckHeaders(tooMany)
	wantReason(t, "too many headers", err, reasons.InvalidValue)

	for _, c := range []struct {
		name    string
		headers []logentry.StreamHeader
	}{
		{"empty name", []logentry.StreamHeader{{Name: "", Value: logentry.NewEventText("v")}}},
		{"long name", []logentry.StreamHeader{{Name: strings.Repeat("a", headerNameMaxBytes+1), Value: logentry.NewEventText("v")}}},
		{"uppercase name", []logentry.StreamHeader{{Name: "Bad", Value: logentry.NewEventText("v")}}},
		{"invalid utf8 value", []logentry.StreamHeader{{Name: "ok", Value: logentry.NewEventText("\xff")}}},
		{"total bytes over limit", []logentry.StreamHeader{{Name: "ok", Value: logentry.NewEventText(strings.Repeat("x", headersMaxBytes))}}},
	} {
		_, err := CheckHeaders(c.headers)
		wantReason(t, c.name, err, reasons.InvalidValue)
	}
}

func TestCheckEventLogHeaders(t *testing.T) {
	n, err := CheckEventLogHeaders([]logentry.StreamHeader{
		{Name: "X-Trace.ID", Value: logentry.NewEventText("hi")},
		{Name: "traceparent", Value: logentry.NewEventText("00-abc")},
	})
	if err != nil || n != len("X-Trace.ID")+2+len("traceparent")+6 {
		t.Fatalf("CheckEventLogHeaders valid = (%d, %v), want (%d, nil)", n, err, len("X-Trace.ID")+2+len("traceparent")+6)
	}

	dup := []logentry.StreamHeader{
		{Name: "k", Value: logentry.NewEventText("1")},
		{Name: "k", Value: logentry.NewEventText("2")},
	}
	_, err = CheckEventLogHeaders(dup)
	wantReason(t, "duplicate header", err, reasons.InvalidRequest)

	tooMany := make([]logentry.StreamHeader, headersMax+1)
	for i := range tooMany {
		tooMany[i] = logentry.StreamHeader{Name: "k" + string(rune('a'+i%26)), Value: logentry.NewEventText("")}
	}
	_, err = CheckEventLogHeaders(tooMany)
	wantReason(t, "too many headers", err, reasons.SizeLimitExceeded)

	for _, c := range []struct {
		name    string
		headers []logentry.StreamHeader
		want    reasons.Error
	}{
		{"empty key", []logentry.StreamHeader{{Name: "", Value: logentry.NewEventText("v")}}, reasons.InvalidValue},
		{"invalid utf8 key", []logentry.StreamHeader{{Name: "\xff", Value: logentry.NewEventText("v")}}, reasons.InvalidValue},
		{"control char key", []logentry.StreamHeader{{Name: "a\nb", Value: logentry.NewEventText("v")}}, reasons.InvalidValue},
		{"invalid utf8 value", []logentry.StreamHeader{{Name: "ok", Value: logentry.NewEventText("\xff")}}, reasons.InvalidValue},
		{"key over 64 bytes", []logentry.StreamHeader{{Name: strings.Repeat("a", headerNameMaxBytes+1), Value: logentry.NewEventText("v")}}, reasons.SizeLimitExceeded},
		{"total bytes over 16KiB", []logentry.StreamHeader{{Name: "ok", Value: logentry.NewEventText(strings.Repeat("x", headersMaxBytes))}}, reasons.SizeLimitExceeded},
	} {
		_, err := CheckEventLogHeaders(c.headers)
		wantReason(t, c.name, err, c.want)
	}
}
