package cli

import (
	"math"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

func int64Value(i int64) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_Int64Value{Int64Value: i}}
}

func stringValue(s string) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: s}}
}

func nullValue() *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_Null{Null: structpb.NullValue_NULL_VALUE}}
}

// writeTable writes one result with the columns cols and the rows rows as a
// table.
func writeTable(cols []*osmiav1.Column, rows ...[]*osmiav1.Value) (string, error) {
	var b strings.Builder
	w := newResultWriter(formatTable, &b)
	if err := w.columns(cols); err != nil {
		return "", err
	}
	for _, r := range rows {
		if err := w.row(r); err != nil {
			return "", err
		}
	}
	err := w.end()
	return b.String(), err
}

func TestTableKeepsEachRowOnOneLine(t *testing.T) {
	got, err := writeTable([]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "note", Type: "STRING"}},
		[]*osmiav1.Value{int64Value(10), stringValue("a\nb\tc")})
	if err != nil {
		t.Fatal(err)
	}
	if want := "id | note\n---+--------\n10 | a\\nb\\tc\n(1 row)\n"; got != want {
		t.Errorf("the table is\n%s\nwant\n%s", got, want)
	}
}

// The table writes the text form of a type, x” for BYTES, NULL, and the
// value of JSON of a composite value.
func TestTableWritesTheTextOfEachType(t *testing.T) {
	cols := []*osmiav1.Column{
		{Name: "tz", Type: "TIMESTAMP('Asia/Tokyo')"},
		{Name: "iv", Type: "INTERVAL"},
		{Name: "bt", Type: "Nullable(BYTES)"},
		{Name: "r", Type: `Struct("order" DATE, x Nullable(INT64))`},
		{Name: "n", Type: "Nullable(DECIMAL(3, 1))"},
	}
	row := []*osmiav1.Value{
		{Kind: &osmiav1.Value_TimestampValue{TimestampValue: &timestamppb.Timestamp{Seconds: 1768435200}}},
		{Kind: &osmiav1.Value_IntervalValue{IntervalValue: durationpb.New(90 * 60e9)}},
		{Kind: &osmiav1.Value_BytesValue{BytesValue: []byte{0xde, 0xad}}},
		{Kind: &osmiav1.Value_StructValue{StructValue: &osmiav1.StructValue{Fields: []*osmiav1.Value{nullValue(), int64Value(7)}}}},
		nullValue(),
	}
	got, err := writeTable(cols, row)
	if err != nil {
		t.Fatal(err)
	}
	want := "tz                               | iv                | bt      | r                    | n\n" +
		"---------------------------------+-------------------+---------+----------------------+-----\n" +
		`2026-01-15T09:00:00.000000+09:00 | 1 hour 30 minutes | x'dead' | {"order":null,"x":7} | NULL` + "\n(1 row)\n"
	if got != want {
		t.Errorf("the table is\n%s\nwant\n%s", got, want)
	}
}

// osmia sql fails on a column whose type it does not know, and on a value
// that is not of the type of its column.
func TestOutputRefusesAValueThatIsNotOfItsType(t *testing.T) {
	if _, err := writeTable([]*osmiav1.Column{{Name: "x", Type: "VARCHAR"}}); err == nil {
		t.Error("a column of the type VARCHAR was written")
	}
	tests := []struct {
		typ string
		v   *osmiav1.Value
	}{
		{"INT64", stringValue("1")},
		{"INT64", &osmiav1.Value{}},
		{"FLOAT64", &osmiav1.Value{Kind: &osmiav1.Value_Float64Value{Float64Value: math.NaN()}}},
		{"DECIMAL(3, 1)", &osmiav1.Value{Kind: &osmiav1.Value_DecimalValue{DecimalValue: "1.25"}}},
		{"DECIMAL(3, 1)", &osmiav1.Value{Kind: &osmiav1.Value_DecimalValue{DecimalValue: "x"}}},
		{"UUID", &osmiav1.Value{Kind: &osmiav1.Value_UuidValue{UuidValue: "x"}}},
		{"TIMESTAMP", &osmiav1.Value{Kind: &osmiav1.Value_TimestampValue{TimestampValue: &timestamppb.Timestamp{Seconds: math.MaxInt64}}}},
		{"INTERVAL", &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: &durationpb.Duration{Nanos: 1}}}},
		{"INTERVAL", &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: &durationpb.Duration{Seconds: math.MaxInt64}}}},
		{"JSON", &osmiav1.Value{Kind: &osmiav1.Value_JsonValue{JsonValue: "{"}}},
		{"Array(INT64)", &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: []*osmiav1.Value{stringValue("1")}}}}},
		{"Struct(x INT64)", &osmiav1.Value{Kind: &osmiav1.Value_StructValue{StructValue: &osmiav1.StructValue{}}}},
		{"Struct(x DATE)", &osmiav1.Value{Kind: &osmiav1.Value_StructValue{StructValue: &osmiav1.StructValue{Fields: []*osmiav1.Value{stringValue("x")}}}}},
		{"Map(INT64, INT64)", &osmiav1.Value{Kind: &osmiav1.Value_MapValue{MapValue: &osmiav1.MapValue{Entries: []*osmiav1.MapEntry{{Key: stringValue("1"), Value: int64Value(1)}}}}}},
		{"Map(INT64, INT64)", &osmiav1.Value{Kind: &osmiav1.Value_MapValue{MapValue: &osmiav1.MapValue{Entries: []*osmiav1.MapEntry{{Key: int64Value(1), Value: stringValue("1")}}}}}},
		{"Map(INT64, INT64)", &osmiav1.Value{Kind: &osmiav1.Value_MapValue{MapValue: &osmiav1.MapValue{Entries: []*osmiav1.MapEntry{
			{Key: int64Value(1), Value: int64Value(1)}, {Key: int64Value(1), Value: int64Value(2)},
		}}}}},
	}
	for _, format := range []string{formatTable, formatJSON} {
		for _, tt := range tests {
			w := newResultWriter(format, &strings.Builder{})
			if err := w.columns([]*osmiav1.Column{{Name: "x", Type: tt.typ}}); err != nil {
				t.Fatal(err)
			}
			if err := w.row([]*osmiav1.Value{tt.v}); err == nil {
				t.Errorf("%s: a value %v of the type %s was written", format, tt.v, tt.typ)
			}
		}
		w := newResultWriter(format, &strings.Builder{})
		if err := w.columns([]*osmiav1.Column{{Name: "x", Type: "INT64"}}); err != nil {
			t.Fatal(err)
		}
		if err := w.row([]*osmiav1.Value{int64Value(1), int64Value(2)}); err == nil {
			t.Errorf("%s: a row of two values for one column was written", format)
		}
	}
}

// --format json gives each column a key that no other column of the row
// has: a column without a name, or with the name of a column before it,
// takes its name with "_" and its position, again while that key is taken.
func TestJSONGivesEachColumnItsOwnKey(t *testing.T) {
	tests := []struct {
		names []string
		want  string
	}{
		{[]string{"id", "note"}, `{"id":1,"note":2}`},
		{[]string{"id", "id", ""}, `{"id":1,"id_2":2,"_3":3}`},
		{[]string{"", ""}, `{"_1":1,"_2":2}`},
		{[]string{"a", "a", "a_2"}, `{"a":1,"a_2_2":2,"a_2":3}`},
		{[]string{"", "_1", "_1_1"}, `{"_1_1_1":1,"_1":2,"_1_1":3}`},
		{[]string{"x", "", "x", "_2"}, `{"x":1,"_2_2":2,"x_3":3,"_2":4}`},
	}
	for _, tt := range tests {
		cols := make([]*osmiav1.Column, len(tt.names))
		row := make([]*osmiav1.Value, len(tt.names))
		for i, n := range tt.names {
			cols[i] = &osmiav1.Column{Name: n, Type: "INT64"}
			row[i] = int64Value(int64(i + 1))
		}
		var b strings.Builder
		w := newResultWriter(formatJSON, &b)
		if err := w.columns(cols); err != nil {
			t.Fatal(err)
		}
		if err := w.row(row); err != nil {
			t.Fatal(err)
		}
		if got := strings.TrimSuffix(b.String(), "\n"); got != tt.want {
			t.Errorf("the columns %q give %s, want %s", tt.names, got, tt.want)
		}
	}
}

func TestOutputFormatsNominalColumns(t *testing.T) {
	cols := []*osmiav1.Column{
		{Name: "id", Type: "public.task_id"},
		{Name: "amt", Type: "Nullable(billing.amount)"},
		{Name: "tags", Type: "Array(public.plan_id)"},
		{Name: "info", Type: "Struct(id public.task_id, amt Nullable(billing.amount))"},
		{Name: "m", Type: "Map(public.plan_id, public.task_id)"},
	}
	row := []*osmiav1.Value{
		int64Value(42),
		{Kind: &osmiav1.Value_DecimalValue{DecimalValue: "12.55"}},
		{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: []*osmiav1.Value{stringValue("pro")}}}},
		{Kind: &osmiav1.Value_StructValue{StructValue: &osmiav1.StructValue{Fields: []*osmiav1.Value{int64Value(7), nullValue()}}}},
		{Kind: &osmiav1.Value_MapValue{MapValue: &osmiav1.MapValue{Entries: []*osmiav1.MapEntry{{Key: stringValue("a"), Value: int64Value(9)}}}}},
	}
	got, err := writeTable(cols, row)
	if err != nil {
		t.Fatalf("writeTable nominal: %v", err)
	}
	if !strings.Contains(got, "42") || !strings.Contains(got, "12.55") || !strings.Contains(got, `["pro"]`) || !strings.Contains(got, `{"id":7,"amt":null}`) || !strings.Contains(got, `{"a":9}`) {
		t.Errorf("unexpected table output:\n%s", got)
	}
	var jb strings.Builder
	w := newResultWriter(formatJSON, &jb)
	if err := w.columns(cols); err != nil {
		t.Fatal(err)
	}
	if err := w.row(row); err != nil {
		t.Fatal(err)
	}
	if gotJSON := strings.TrimSpace(jb.String()); gotJSON != `{"id":42,"amt":12.55,"tags":["pro"],"info":{"id":7,"amt":null},"m":{"a":9}}` {
		t.Errorf("JSON nominal output = %s", gotJSON)
	}
}
