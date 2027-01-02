package codec

import (
	"errors"
	"fmt"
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

	atCount := make([]logentry.StreamHeader, headersMax)
	for i := range atCount {
		atCount[i] = logentry.StreamHeader{Name: fmt.Sprintf("k%02d", i), Value: logentry.NewEventText("")}
	}
	if n, err := CheckHeaders(atCount); err != nil || n != headersMax*3 {
		t.Fatalf("CheckHeaders at %d entries = (%d, %v), want (%d, nil)", headersMax, n, err, headersMax*3)
	}

	atKey := []logentry.StreamHeader{{Name: strings.Repeat("a", headerNameMaxBytes), Value: logentry.NewEventText("")}}
	if n, err := CheckHeaders(atKey); err != nil || n != headerNameMaxBytes {
		t.Fatalf("CheckHeaders at %d-byte key = (%d, %v), want (%d, nil)", headerNameMaxBytes, n, err, headerNameMaxBytes)
	}

	atTotal := []logentry.StreamHeader{{Name: "ok", Value: logentry.NewEventText(strings.Repeat("x", headersMaxBytes-2))}}
	if n, err := CheckHeaders(atTotal); err != nil || n != headersMaxBytes {
		t.Fatalf("CheckHeaders at %d total bytes = (%d, %v), want (%d, nil)", headersMaxBytes, n, err, headersMaxBytes)
	}

	dup := []logentry.StreamHeader{
		{Name: "k", Value: logentry.NewEventText("1")},
		{Name: "k", Value: logentry.NewEventText("2")},
	}
	_, err = CheckHeaders(dup)
	wantReason(t, "duplicate header", err, reasons.InvalidRequest)

	tooMany := make([]logentry.StreamHeader, headersMax+1)
	for i := range tooMany {
		tooMany[i] = logentry.StreamHeader{Name: fmt.Sprintf("k%02d", i), Value: logentry.NewEventText("")}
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
		{"dot in name", []logentry.StreamHeader{{Name: "x-trace.id", Value: logentry.NewEventText("v")}}},
		{"invalid utf8 name", []logentry.StreamHeader{{Name: "\xff", Value: logentry.NewEventText("v")}}},
		{"control char name", []logentry.StreamHeader{{Name: "a\nb", Value: logentry.NewEventText("v")}}},
		{"invalid utf8 value", []logentry.StreamHeader{{Name: "ok", Value: logentry.NewEventText("\xff")}}},
		{"total bytes over limit", []logentry.StreamHeader{{Name: "ok", Value: logentry.NewEventText(strings.Repeat("x", headersMaxBytes-1))}}},
	} {
		_, err := CheckHeaders(c.headers)
		wantReason(t, c.name, err, reasons.InvalidValue)
	}
}
