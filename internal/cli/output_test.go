package cli

import (
	"encoding/json"
	"maps"
	"math"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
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
		{Name: "ts", Type: "TIMESTAMP"},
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
	want := "ts                          | iv    | bt      | r                    | n\n" +
		"----------------------------+-------+---------+----------------------+-----\n" +
		`2026-01-15T00:00:00.000000Z | 1h30m | x'dead' | {"order":null,"x":7} | NULL` + "\n(1 row)\n"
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

// writeRowErrorsOf returns what writeRowErrors writes of errs in format.
func writeRowErrorsOf(t *testing.T, format string, errs ...*osmiav1.RowError) string {
	t.Helper()
	var b strings.Builder
	if err := writeRowErrors(&b, format, errs); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// manyKeys returns metadata with n keys, so that the order of a map does
// not give the byte order of the keys by chance.
func manyKeys(n int) (map[string]string, []string) {
	md := make(map[string]string, n)
	keys := make([]string, n)
	for i := range n {
		k := string(rune('z'-i)) + "k"
		md[k] = "v" + k
		keys[n-1-i] = k
	}
	return md, keys
}

// --format json writes each RowError as one JSON object on one line, in the
// order of the RowErrors: metadata is an object, empty when there is no
// metadata, with its members in the byte order of their keys, and each text
// is a JSON string with its control characters escaped.
func TestRowErrorsAsJSONLines(t *testing.T) {
	errs := []*osmiav1.RowError{
		{RowIndex: 0, Reason: "DIVISION_BY_ZERO", Message: "division by zero"},
		{RowIndex: 3, Reason: "CHECK_VIOLATION", Message: "a\nb\t\"c\"\x01 é", Metadata: map[string]string{"objectName": "public.t", "constraint": "k_ok", "Z": "line\nbreak"}},
		{RowIndex: 4294967295, Reason: "INVALID_VALUE", Message: "", Metadata: map[string]string{}},
	}
	got := writeRowErrorsOf(t, formatJSON, errs...)
	want := `{"row_index":0,"reason":"DIVISION_BY_ZERO","message":"division by zero","metadata":{}}` + "\n" +
		`{"row_index":3,"reason":"CHECK_VIOLATION","message":"a\nb\t\"c\"\u0001 é","metadata":{"Z":"line\nbreak","constraint":"k_ok","objectName":"public.t"}}` + "\n" +
		`{"row_index":4294967295,"reason":"INVALID_VALUE","message":"","metadata":{}}` + "\n"
	if got != want {
		t.Errorf("the RowErrors are\n%s\nwant\n%s", got, want)
	}
	i := 0
	for line := range strings.Lines(got) {
		var rec struct {
			RowIndex uint32            `json:"row_index"`
			Reason   string            `json:"reason"`
			Message  string            `json:"message"`
			Metadata map[string]string `json:"metadata"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("the line %q is not a JSON object: %v", line, err)
		}
		e := errs[i]
		if rec.RowIndex != e.GetRowIndex() || rec.Reason != e.GetReason() || rec.Message != e.GetMessage() || rec.Metadata == nil || !maps.Equal(rec.Metadata, e.GetMetadata()) {
			t.Errorf("the line %q reads as %+v, want %v", line, rec, e)
		}
		i++
	}

	md, keys := manyKeys(20)
	line := writeRowErrorsOf(t, formatJSON, &osmiav1.RowError{Metadata: md})
	var members []string
	for _, k := range keys {
		members = append(members, `"`+k+`":"v`+k+`"`)
	}
	if want := `{"row_index":0,"reason":"","message":"","metadata":{` + strings.Join(members, ",") + "}}\n"; line != want {
		t.Errorf("the RowError is\n%s\nwant\n%s", line, want)
	}
}

// --format table writes each RowError on one line: its position, its
// reason, its message, and its metadata in the byte order of the keys, with
// the line breaks and the tabs of the text escaped.
func TestRowErrorsAsTableLines(t *testing.T) {
	got := writeRowErrorsOf(t, formatTable,
		&osmiav1.RowError{RowIndex: 0, Reason: "DIVISION_BY_ZERO", Message: "division by zero"},
		&osmiav1.RowError{RowIndex: 3, Reason: "CHECK_VIOLATION", Message: "a\nb\r\tc", Metadata: map[string]string{"objectName": "public.t", "constraint": "k_ok", "Z": "line\nbreak"}},
	)
	want := "row 0: DIVISION_BY_ZERO: division by zero\n" +
		`row 3: CHECK_VIOLATION: a\nb\r\tc (Z=line\nbreak, constraint=k_ok, objectName=public.t)` + "\n"
	if got != want {
		t.Errorf("the RowErrors are\n%s\nwant\n%s", got, want)
	}

	md, keys := manyKeys(20)
	var pairs []string
	for _, k := range keys {
		pairs = append(pairs, k+"=v"+k)
	}
	if got, want := writeRowErrorsOf(t, formatTable, &osmiav1.RowError{RowIndex: 1, Reason: "R", Message: "m", Metadata: md}), "row 1: R: m ("+strings.Join(pairs, ", ")+")\n"; got != want {
		t.Errorf("the RowError is\n%s\nwant\n%s", got, want)
	}
	if got := writeRowErrorsOf(t, formatTable); got != "" {
		t.Errorf("no RowError writes %q, want nothing", got)
	}
}

// A RowError whose text is not valid UTF-8 has no JSON string, and its write
// fails.
func TestRowErrorsRefuseTextThatIsNotUTF8(t *testing.T) {
	for _, re := range []*osmiav1.RowError{
		{RowIndex: 2, Reason: "R", Message: "\xff"},
		{RowIndex: 2, Reason: "R", Metadata: map[string]string{"\xff": "v"}},
		{RowIndex: 2, Reason: "R", Metadata: map[string]string{"k": "\xff"}},
	} {
		var b strings.Builder
		if err := writeRowErrors(&b, formatJSON, []*osmiav1.RowError{re}); err == nil {
			t.Errorf("the RowError %q was written as %q", re, b.String())
		}
	}
}

func TestStepCountsOmitsAbsentAxisAndHandlesMissingKind(t *testing.T) {
	p, err := syntax.Parse("INSERT INTO t (id) VALUES (1)")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		format       string
		wantInsert   string
		wantNoKindOK string
	}{
		{formatJSON, "{\"matched_count\":0,\"changed_count\":2}\n", "{}\n"},
		{formatTable, "changed 2\n", "OK\n"},
	} {
		var out, errOut strings.Builder
		s := &session{opts: remoteOptions{format: tc.format}, out: newResultWriter(tc.format, &out), errOut: &errOut}
		if _, err := s.writeStep(p.Statement, &osmiav1.StepResult{MatchedCount: 99, ChangedCount: 2}, true); err != nil {
			t.Fatalf("writeStep(%s): %v", tc.format, err)
		}
		if got := out.String(); got != tc.wantInsert {
			t.Errorf("writeStep(%s) for plain INSERT = %q, want %q", tc.format, got, tc.wantInsert)
		}

		out.Reset()
		if err := s.out.stepCounts(opt.None[statements.Kind](), opt.None[uint64](), opt.None[uint64]()); err != nil {
			t.Fatalf("stepCounts(%s): %v", tc.format, err)
		}
		if got := out.String(); got != tc.wantNoKindOK {
			t.Errorf("stepCounts(%s) with no kind or counts = %q, want %q", tc.format, got, tc.wantNoKindOK)
		}
	}
}

func uint64Value(u uint64) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_Uint64Value{Uint64Value: u}}
}

func TestFormatByteSizeExactBinaryUnits(t *testing.T) {
	tests := []struct {
		in   uint64
		want string
	}{
		{0, "0B"},
		{1, "1B"},
		{1023, "1023B"},
		{1024, "1KiB"},
		{1536, "1536B"},
		{1 << 20, "1MiB"},
		{64 << 20, "64MiB"},
		{64<<20 + 1, "67108865B"},
		{1 << 30, "1GiB"},
		{3 << 30, "3GiB"},
		{1 << 40, "1TiB"},
		{math.MaxUint64, "18446744073709551615B"},
	}
	for _, tc := range tests {
		if got := formatByteSize(tc.in); got != tc.want {
			t.Errorf("formatByteSize(%d) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestTableFormatsDirectByteSizeSettingsAndKeepsOthersRaw(t *testing.T) {
	parse := func(tb testing.TB, sql string) syntax.Statement {
		tb.Helper()
		p, err := syntax.Parse(sql)
		if err != nil {
			tb.Fatalf("parse %q: %v", sql, err)
		}
		return p.Statement
	}
	viewCols := func(v systemviews.View) []*osmiav1.Column {
		cols := v.Columns()
		out := make([]*osmiav1.Column, len(cols))
		for i, c := range cols {
			out[i] = &osmiav1.Column{Name: c.Name(), Type: c.TypeName()}
		}
		return out
	}
	render := func(format string, stmt syntax.Statement, cols []*osmiav1.Column, rows ...[]*osmiav1.Value) string {
		t.Helper()
		var b strings.Builder
		w := newResultWriter(format, &b)
		if err := w.queryColumns(stmt, cols); err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			if err := w.row(r); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.end(); err != nil {
			t.Fatal(err)
		}
		return b.String()
	}

	// Direct projection, alias, qualifier, and Nullable(UINT64) vs NULL vs non-exact value.
	cols := []*osmiav1.Column{
		{Name: "stream_name", Type: "STRING"},
		{Name: "max_bytes", Type: "Nullable(UINT64)"},
		{Name: "tenant_cap", Type: "Nullable(UINT64)"},
		{Name: "half", Type: "Nullable(UINT64)"},
	}
	stmt := parse(t, "SELECT s.stream_name, s.max_bytes, s.max_bytes_per_tenant AS tenant_cap, s.max_bytes / 2 AS half FROM system.streams AS s")
	rows := [][]*osmiav1.Value{
		{stringValue("a"), uint64Value(64 << 20), uint64Value(0), uint64Value(32 << 20)},
		{stringValue("b"), uint64Value(64<<20 + 1), nullValue(), uint64Value(33554432)},
	}
	gotTable := render(formatTable, stmt, cols, rows...)
	wantTable := "stream_name | max_bytes | tenant_cap | half\n" +
		"------------+-----------+------------+---------\n" +
		"a           | 64MiB     | 0B         | 33554432\n" +
		"b           | 67108865B | NULL       | 33554432\n" +
		"(2 rows)\n"
	if gotTable != wantTable {
		t.Errorf("table output:\n%s\nwant:\n%s", gotTable, wantTable)
	}
	gotJSON := render(formatJSON, stmt, cols, rows...)
	wantJSON := `{"stream_name":"a","max_bytes":67108864,"tenant_cap":0,"half":33554432}` + "\n" +
		`{"stream_name":"b","max_bytes":67108865,"tenant_cap":null,"half":33554432}` + "\n"
	if gotJSON != wantJSON {
		t.Errorf("json output:\n%s\nwant:\n%s", gotJSON, wantJSON)
	}

	// Wildcard * and <alias>.* format byte_size columns; 3-part qualified column also matches.
	streamCols := viewCols(systemviews.Streams)
	starRow := []*osmiav1.Value{
		stringValue("public"), stringValue("s"), stringValue("TENANT"), stringValue("public.tk"), stringValue("ws"),
		nullValue(), uint64Value(10 << 30), uint64Value(100 << 20), stringValue("REJECT"),
	}
	for _, sql := range []string{"SELECT * FROM system.streams", "SELECT st.* FROM system.streams AS st"} {
		got := render(formatTable, parse(t, sql), streamCols, starRow)
		if !strings.Contains(got, "10GiB") || !strings.Contains(got, "100MiB") {
			t.Errorf("%q table output did not format byte_size columns:\n%s", sql, got)
		}
	}
	qualStmt := parse(t, "SELECT system.streams.max_bytes FROM system.streams")
	if got := render(formatTable, qualStmt, []*osmiav1.Column{{Name: "max_bytes", Type: "Nullable(UINT64)"}}, []*osmiav1.Value{uint64Value(1 << 40)}); !strings.Contains(got, "1TiB") {
		t.Errorf("3-part qualified column was not formatted:\n%s", got)
	}

	// Excluded shapes remain exact UINT64 integers.
	nonFormatted := []struct {
		name string
		sql  string
		cols []*osmiav1.Column
		val  uint64
		raw  string
	}{
		{"computed expression", "SELECT max_bytes / 2 AS mb FROM system.streams", []*osmiav1.Column{{Name: "mb", Type: "Nullable(UINT64)"}}, 64 << 20, "67108864"},
		{"cast expression", "SELECT CAST(max_bytes AS UINT64) AS mb FROM system.streams", []*osmiav1.Column{{Name: "mb", Type: "UINT64"}}, 64 << 20, "67108864"},
		{"union all", "SELECT max_bytes FROM system.streams UNION ALL SELECT max_bytes FROM system.queues", []*osmiav1.Column{{Name: "max_bytes", Type: "Nullable(UINT64)"}}, 64 << 20, "67108864"},
		{"group by", "SELECT max_bytes FROM system.streams GROUP BY max_bytes", []*osmiav1.Column{{Name: "max_bytes", Type: "Nullable(UINT64)"}}, 64 << 20, "67108864"},
		{"with cte", "WITH s AS (SELECT max_bytes FROM system.streams) SELECT max_bytes FROM s", []*osmiav1.Column{{Name: "max_bytes", Type: "Nullable(UINT64)"}}, 64 << 20, "67108864"},
		{"unnest join", "SELECT max_bytes FROM system.streams, unnest(ARRAY[1]) AS u", []*osmiav1.Column{{Name: "max_bytes", Type: "Nullable(UINT64)"}}, 64 << 20, "67108864"},
		{"stats size_bytes", "SELECT size_bytes FROM system.stream_stats", []*osmiav1.Column{{Name: "size_bytes", Type: "UINT64"}}, 64 << 20, "67108864"},
		{"non-system table", "SELECT max_bytes FROM public.streams", []*osmiav1.Column{{Name: "max_bytes", Type: "UINT64"}}, 64 << 20, "67108864"},
		{"unqualified table", "SELECT max_bytes FROM streams", []*osmiav1.Column{{Name: "max_bytes", Type: "UINT64"}}, 64 << 20, "67108864"},
		{"wrong alias qualifier", "SELECT streams.max_bytes FROM system.streams AS s", []*osmiav1.Column{{Name: "max_bytes", Type: "Nullable(UINT64)"}}, 64 << 20, "67108864"},
		{"explain", "EXPLAIN SELECT max_bytes FROM system.streams", []*osmiav1.Column{{Name: "max_bytes", Type: "Nullable(UINT64)"}}, 64 << 20, "67108864"},
	}
	for _, tc := range nonFormatted {
		t.Run(tc.name, func(t *testing.T) {
			got := render(formatTable, parse(t, tc.sql), tc.cols, []*osmiav1.Value{uint64Value(tc.val)})
			if !strings.Contains(got, tc.raw) || strings.Contains(got, "MiB") {
				t.Errorf("%q table output = %q, want raw %s", tc.sql, got, tc.raw)
			}
		})
	}

	// Plain columns() resets any prior byte_size classification.
	var b strings.Builder
	tw := &tableWriter{w: &b}
	if err := tw.queryColumns(parse(t, "SELECT max_bytes FROM system.streams"), []*osmiav1.Column{{Name: "max_bytes", Type: "Nullable(UINT64)"}}); err != nil {
		t.Fatal(err)
	}
	if err := tw.columns([]*osmiav1.Column{{Name: "max_bytes", Type: "UINT64"}}); err != nil {
		t.Fatal(err)
	}
	if err := tw.row([]*osmiav1.Value{uint64Value(64 << 20)}); err != nil {
		t.Fatal(err)
	}
	if err := tw.end(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "67108864") || strings.Contains(b.String(), "MiB") {
		t.Errorf("columns() did not reset byteSize state:\n%s", b.String())
	}
}

func TestByteSizeClassificationIsOColumnsNotORows(t *testing.T) {
	parsed, err := syntax.Parse("SELECT * FROM system.streams")
	if err != nil {
		t.Fatal(err)
	}
	viewCols := systemviews.Streams.Columns()
	cols := make([]*osmiav1.Column, len(viewCols))
	for i, c := range viewCols {
		cols[i] = &osmiav1.Column{Name: c.Name(), Type: c.TypeName()}
	}
	row := []*osmiav1.Value{
		stringValue("public"), stringValue("s"), stringValue("GLOBAL"), nullValue(), nullValue(),
		nullValue(), uint64Value(64 << 20), nullValue(), stringValue("REJECT"),
	}
	workmeter.Check(t, "IsByteSizeSetting lookups", workmeter.Sizes{Small: 10, Large: 1000}, workmeter.Flat{}, func(n int) uint64 {
		var lookups uint64
		var b strings.Builder
		tw := &tableWriter{
			w: &b,
			lookupByteSize: func(v systemviews.View, col string) bool {
				lookups++
				return systemviews.IsByteSizeSetting(v, col)
			},
		}
		if err := tw.queryColumns(parsed.Statement, cols); err != nil {
			t.Fatal(err)
		}
		for range n {
			if err := tw.row(row); err != nil {
				t.Fatal(err)
			}
		}
		if err := tw.end(); err != nil {
			t.Fatal(err)
		}
		if lookups == 0 {
			t.Fatalf("expected IsByteSizeSetting lookups > 0 for n=%d, got 0", n)
		}
		if !strings.Contains(b.String(), "64MiB") {
			t.Fatalf("expected formatted 64MiB in output for n=%d", n)
		}
		return lookups
	})
}
