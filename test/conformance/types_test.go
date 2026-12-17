package conformance

import (
	"math"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/genproto/googleapis/type/date"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The tests in this file write a value of each type through the parameters
// of the statements, and read the values back, as the Protobuf
// representation of the types says.

// Values of osmia.v1 of the types other than INT64, STRING, BOOL, and NULL.
func uint64Value(v uint64) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_Uint64Value{Uint64Value: v}}
}

func float64Value(v float64) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_Float64Value{Float64Value: v}}
}

func decimalValue(v string) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_DecimalValue{DecimalValue: v}}
}

func bytesValue(v ...byte) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_BytesValue{BytesValue: v}}
}

func uuidValue(v string) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_UuidValue{UuidValue: v}}
}

func timestampValue(sec int64, nanos int32) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_TimestampValue{TimestampValue: &timestamppb.Timestamp{Seconds: sec, Nanos: nanos}}}
}

func dateValue(y, m, d int32) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_DateValue{DateValue: &date.Date{Year: y, Month: m, Day: d}}}
}

func intervalValue(sec int64, nanos int32) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: &durationpb.Duration{Seconds: sec, Nanos: nanos}}}
}

func jsonValue(v string) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_JsonValue{JsonValue: v}}
}

func arrayValue(vs ...*osmiav1.Value) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: vs}}}
}

func structValue(fields ...*osmiav1.Value) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_StructValue{StructValue: &osmiav1.StructValue{Fields: fields}}}
}

// mapValue returns a Map value whose entries are the pairs of kv: a key,
// and then its value.
func mapValue(kv ...*osmiav1.Value) *osmiav1.Value {
	m := &osmiav1.MapValue{}
	for i := 0; i < len(kv); i += 2 {
		m.Entries = append(m.Entries, &osmiav1.MapEntry{Key: kv[i], Value: kv[i+1]})
	}
	return &osmiav1.Value{Kind: &osmiav1.Value_MapValue{MapValue: m}}
}

// The table with a column of each type, and composite types in each other.
const createEvery = `CREATE TABLE every (
	id INT64,
	b BOOL, u UINT64, f FLOAT64, d DECIMAL(12, 2), s STRING, by BYTES, uu UUID,
	ts TIMESTAMP, tz TIMESTAMP, dt DATE, iv INTERVAL, j Nullable(JSON),
	a Array(Struct(x INT64, y Nullable(STRING))),
	m Map(STRING, Array(INT64)),
	ns Nullable(Struct(p DECIMAL(5, 1), q Map(DATE, BYTES))),
	PRIMARY KEY (id))`

// everyColumns are the columns of the table every.
var everyColumns = []*osmiav1.Column{
	{Name: "id", Type: "INT64"},
	{Name: "b", Type: "BOOL"}, {Name: "u", Type: "UINT64"}, {Name: "f", Type: "FLOAT64"}, {Name: "d", Type: "DECIMAL(12, 2)"},
	{Name: "s", Type: "STRING"}, {Name: "by", Type: "BYTES"}, {Name: "uu", Type: "UUID"},
	{Name: "ts", Type: "TIMESTAMP"}, {Name: "tz", Type: "TIMESTAMP"}, {Name: "dt", Type: "DATE"}, {Name: "iv", Type: "INTERVAL"},
	{Name: "j", Type: "Nullable(JSON)"},
	{Name: "a", Type: "Array(Struct(x INT64, y Nullable(STRING)))"},
	{Name: "m", Type: "Map(STRING, Array(INT64))"},
	{Name: "ns", Type: "Nullable(Struct(p DECIMAL(5, 1), q Map(DATE, BYTES)))"},
}

// A column of each type takes a value through a parameter, and a SELECT
// returns the value, over gRPC and HTTP/JSON. The values come back as the
// Protobuf representation says: a DECIMAL with the digits of the scale of
// its column, a TIMESTAMP cut to microseconds, a JSON in its text form, and
// a Map with its entries in the order of the keys. A server that keeps its
// data on the disk returns the same values after it starts again.
func TestAColumnOfEachTypeReturnsTheValuesOfItsParameters(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			const insert = "INSERT INTO every (id, b, u, f, d, s, by, uu, ts, tz, dt, iv, j, a, m, ns) VALUES ($p1, $p2, $p3, $p4, $p5, $p6, $p7, $p8, $p9, $p10, $p11, $p12, $p13, $p14, $p15, $p16)"
			first := []*osmiav1.Value{
				int64Value(1),
				boolValue(true), uint64Value(math.MaxUint64), float64Value(-1.5e300), decimalValue("1.5"),
				stringValue("é\x00"), bytesValue(0x00, 0xff), uuidValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"),
				timestampValue(1768467600, 123456789), timestampValue(1768467600, 999999999), dateValue(2026, 1, 15), intervalValue(-90061, -500000000),
				jsonValue(`{ "b": 1.10, "a": "A" }`),
				arrayValue(structValue(int64Value(1), nullValue()), structValue(int64Value(2), stringValue("x"))),
				mapValue(stringValue("b"), arrayValue(int64Value(1), int64Value(2)), stringValue("a"), arrayValue()),
				structValue(decimalValue("-12.3"), mapValue(dateValue(2026, 1, 1), bytesValue(1), dateValue(1999, 12, 31), bytesValue())),
			}
			second := []*osmiav1.Value{
				int64Value(2),
				boolValue(false), uint64Value(0), float64Value(math.Copysign(0, -1)), decimalValue("-9999999999.99"),
				stringValue(""), bytesValue(), uuidValue("ffffffff-ffff-ffff-ffff-ffffffffffff"),
				timestampValue(-62135596800, 0), timestampValue(253402300799, 999999000), dateValue(9999, 12, 31), intervalValue(315576000000, 0),
				nullValue(),
				arrayValue(),
				mapValue(),
				nullValue(),
			}
			cl.execDDL(t, sqlStep(createEvery))
			cl.batch(t, sqlStep(insert, first...), sqlStep(insert, second...))
			want := []*osmiav1.Row{
				values(
					int64Value(1),
					boolValue(true), uint64Value(math.MaxUint64), float64Value(-1.5e300), decimalValue("1.50"),
					stringValue("é\x00"), bytesValue(0x00, 0xff), uuidValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"),
					timestampValue(1768467600, 123456000), timestampValue(1768467600, 999999000), dateValue(2026, 1, 15), intervalValue(-90061, -500000000),
					jsonValue(`{"a":"A","b":1.10}`),
					arrayValue(structValue(int64Value(1), nullValue()), structValue(int64Value(2), stringValue("x"))),
					mapValue(stringValue("a"), arrayValue(), stringValue("b"), arrayValue(int64Value(1), int64Value(2))),
					structValue(decimalValue("-12.3"), mapValue(dateValue(1999, 12, 31), bytesValue(), dateValue(2026, 1, 1), bytesValue(1))),
				),
				values(
					int64Value(2),
					boolValue(false), uint64Value(0), float64Value(0), decimalValue("-9999999999.99"),
					stringValue(""), bytesValue(), uuidValue("ffffffff-ffff-ffff-ffff-ffffffffffff"),
					timestampValue(-62135596800, 0), timestampValue(253402300799, 999999000), dateValue(9999, 12, 31), intervalValue(315576000000, 0),
					nullValue(), arrayValue(), mapValue(), nullValue(),
				),
			}
			cl.checkBoth(t, "SELECT * FROM every ORDER BY id", nil, everyColumns, want, true)

			// A parameter takes the type of the column that it sets.
			cl.batch(t, sqlStep("UPDATE every SET d = $p1, m = $p2, ns = $p3 WHERE id = 2", decimalValue("7"), mapValue(stringValue("k"), arrayValue(int64Value(-1))), structValue(decimalValue("0.5"), mapValue())))
			want[1].Values[4] = decimalValue("7.00")
			want[1].Values[14] = mapValue(stringValue("k"), arrayValue(int64Value(-1)))
			want[1].Values[15] = structValue(decimalValue("0.5"), mapValue())
			cl.checkBoth(t, "SELECT * FROM every WHERE id = $p1", []*osmiav1.Value{int64Value(2)}, everyColumns, want[1:], true)

			// CAST(? AS T) gives a standalone parameter its static type.
			cl.checkBoth(t, "SELECT CAST($p1 AS DECIMAL(38, 1)) AS d, CAST($p2 AS Array(UUID)) AS a, CAST($p3 AS UINT64) AS u", []*osmiav1.Value{decimalValue("1.50"), arrayValue(uuidValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091")), uint64Value(7)},
				[]*osmiav1.Column{{Name: "d", Type: "DECIMAL(38, 1)"}, {Name: "a", Type: "Array(UUID)"}, {Name: "u", Type: "UINT64"}},
				[]*osmiav1.Row{values(decimalValue("1.5"), arrayValue(uuidValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091")), uint64Value(7))}, true)

			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkBoth(t, "SELECT * FROM every ORDER BY id", nil, everyColumns, want, true)
			}
		},
	})
}

// keyCase is a type that a primary key can have, and values of the type in
// their order, as a client sends them and as the server returns them.
type keyCase struct {
	typ      string
	sent     []*osmiav1.Value
	returned []*osmiav1.Value
}

// keyCases are the types that a primary key can have, with values in
// their order.
var keyCases = []keyCase{
	{typ: "BOOL", sent: []*osmiav1.Value{boolValue(false), boolValue(true)}},
	{typ: "INT64", sent: []*osmiav1.Value{int64Value(math.MinInt64), int64Value(-1), int64Value(0), int64Value(1), int64Value(math.MaxInt64)}},
	{typ: "UINT64", sent: []*osmiav1.Value{uint64Value(0), uint64Value(1), uint64Value(247), uint64Value(1 << 63), uint64Value(math.MaxUint64)}},
	{
		typ:      "DECIMAL(5, 2)",
		sent:     []*osmiav1.Value{decimalValue("-999.99"), decimalValue("-1.5"), decimalValue("0"), decimalValue("1.25"), decimalValue("999.99")},
		returned: []*osmiav1.Value{decimalValue("-999.99"), decimalValue("-1.50"), decimalValue("0.00"), decimalValue("1.25"), decimalValue("999.99")},
	},
	{typ: "FLOAT64", sent: []*osmiav1.Value{float64Value(-math.MaxFloat64), float64Value(-1.5), float64Value(-math.SmallestNonzeroFloat64), float64Value(0), float64Value(math.SmallestNonzeroFloat64), float64Value(1e21)}},
	{typ: "STRING", sent: []*osmiav1.Value{stringValue(""), stringValue("\x00"), stringValue("a"), stringValue("a\x00"), stringValue("ab"), stringValue("é")}},
	{typ: "BYTES", sent: []*osmiav1.Value{bytesValue(), bytesValue(0), bytesValue(0, 0), bytesValue(1), bytesValue(0xff)}},
	{typ: "UUID", sent: []*osmiav1.Value{uuidValue("00000000-0000-0000-0000-000000000000"), uuidValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), uuidValue("8193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), uuidValue("ffffffff-ffff-ffff-ffff-ffffffffffff")}},
	{typ: "TIMESTAMP", sent: []*osmiav1.Value{timestampValue(-62135596800, 0), timestampValue(-1, 999999000), timestampValue(0, 0), timestampValue(253402300799, 999999000)}},
	{typ: "DATE", sent: []*osmiav1.Value{dateValue(1, 1, 1), dateValue(1969, 12, 31), dateValue(1970, 1, 1), dateValue(9999, 12, 31)}},
	{typ: "INTERVAL", sent: []*osmiav1.Value{intervalValue(-315576000000, 0), intervalValue(0, -1000), intervalValue(0, 0), intervalValue(0, 1000), intervalValue(315576000000, 0)}},
}

// A primary key can be of each type with an order. A SELECT returns the
// rows in the order of the values of the key, and a range of the key with
// parameters returns the rows in it. A value equal to the value of a row,
// such as 1.250 for 1.25, has its key.
func TestAPrimaryKeyOfEachTypeKeepsTheOrderOfItsValues(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for i, kc := range keyCases {
				table := "k" + strconv.Itoa(i)
				returned := kc.returned
				if returned == nil {
					returned = kc.sent
				}
				cl.execDDL(t, sqlStep("CREATE TABLE "+table+" (k "+kc.typ+", n INT64, PRIMARY KEY (k))"))
				var steps []*osmiav1.SqlStep
				// The rows go in from the middle out, so that no order of the
				// inserts is the order of the keys.
				for _, j := range outOfOrder(len(kc.sent)) {
					steps = append(steps, sqlStep("INSERT INTO "+table+" (k, n) VALUES ($p1, $p2)", kc.sent[j], int64Value(int64(j))))
				}
				cl.batch(t, steps...)
				columns := []*osmiav1.Column{{Name: "k", Type: kc.typ}}
				rows := func(vs ...*osmiav1.Value) []*osmiav1.Row {
					out := make([]*osmiav1.Row, len(vs))
					for i, v := range vs {
						out[i] = values(v)
					}
					return out
				}
				reversed := make([]*osmiav1.Value, len(returned))
				for i, v := range returned {
					reversed[len(returned)-1-i] = v
				}
				mid := len(kc.sent) / 2
				cl.checkBoth(t, "SELECT k FROM "+table+" ORDER BY k", nil, columns, rows(returned...), true)
				cl.checkBoth(t, "SELECT k FROM "+table+" ORDER BY k DESC", nil, columns, rows(reversed...), true)
				cl.checkBoth(t, "SELECT k FROM "+table+" WHERE k > $p1 ORDER BY k", kc.sent[mid:mid+1], columns, rows(returned[mid+1:]...), true)
				cl.checkBoth(t, "SELECT k FROM "+table+" WHERE k >= $p1 AND k < $p2 ORDER BY k", []*osmiav1.Value{kc.sent[1], kc.sent[len(kc.sent)-1]}, columns, rows(returned[1:len(returned)-1]...), true)
				cl.checkBoth(t, "SELECT n FROM "+table+" WHERE k = $p1", kc.sent[mid:mid+1], []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(int64(mid)))}, true)
			}

			// A bound of DECIMAL can have more digits than the column.
			dec := []*osmiav1.Column{{Name: "k", Type: "DECIMAL(5, 2)"}}
			cl.checkBoth(t, "SELECT k FROM k3 WHERE k > $p1 AND k <= $p2 ORDER BY k", []*osmiav1.Value{decimalValue("-1.501"), decimalValue("1.2499")}, dec,
				[]*osmiav1.Row{values(decimalValue("-1.50")), values(decimalValue("0.00"))}, true)
			cl.checkBoth(t, "SELECT k FROM k3 WHERE k > $p1 ORDER BY k", []*osmiav1.Value{decimalValue("1000")}, dec, nil, true)
			cl.checkBoth(t, "SELECT k FROM k3 WHERE k = $p1", []*osmiav1.Value{decimalValue("1.251")}, dec, nil, true)
			cl.fails(t, failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.k3", "constraint": "_pkey"}},
				sqlStep("INSERT INTO k3 (k, n) VALUES ($p1, 9)", decimalValue("1.250")))
		},
	})
}

// outOfOrder returns the numbers from 0 up to n, from the middle out.
func outOfOrder(n int) []int {
	var out []int
	for d := 0; len(out) < n; d++ {
		if i := n/2 + d; i < n {
			out = append(out, i)
		}
		if i := n/2 - d - 1; d >= 0 && i >= 0 && len(out) < n {
			out = append(out, i)
		}
	}
	return out
}

// A type nests at most 16 levels, and a Struct has at most 256 fields: a
// type over a limit fails with INVALID_VALUE. Two fields with one name fail
// with INVALID_REQUEST, and a primary key of a type without an order fails
// with INVALID_REQUEST. A DECIMAL has at most 38 digits.
func TestTheLimitsAndTheRulesOfTheTypes(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("CREATE TABLE and DROP TABLE DDL statements run in ExecuteTx batches"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			fields := func(n int) string {
				f := make([]string, n)
				for i := range f {
					f[i] = "f" + strconv.Itoa(i) + " INT64"
				}
				return "Struct(" + strings.Join(f, ", ") + ")"
			}
			for _, cs := range []struct {
				typ    string
				reason string
				code   connect.Code
			}{
				{typ: depth(16), reason: ""},
				{typ: depth(17), reason: "INVALID_VALUE", code: connect.CodeInvalidArgument},
				{typ: fields(256), reason: ""},
				{typ: fields(257), reason: "INVALID_VALUE", code: connect.CodeInvalidArgument},
				{typ: "Struct(a INT64, a STRING)", reason: "INVALID_REQUEST", code: connect.CodeInvalidArgument},
				{typ: "Struct(\"A\" INT64)", reason: "INVALID_VALUE", code: connect.CodeInvalidArgument},
				{typ: "DECIMAL(38, 38)", reason: ""},
				{typ: "DECIMAL(39, 0)", reason: "INVALID_VALUE", code: connect.CodeInvalidArgument},
				{typ: "DECIMAL(5, 6)", reason: "INVALID_VALUE", code: connect.CodeInvalidArgument},
			} {
				create := "CREATE TABLE limited (id INT64, c " + cs.typ + ", PRIMARY KEY (id))"
				if cs.reason == "" {
					cl.execDDL(t, sqlStep(create), sqlStep("DROP TABLE limited"))
					continue
				}
				cl.execDDLFails(t, failure{code: cs.code, reason: cs.reason}, sqlStep(create))
			}
			for _, typ := range []string{"JSON", "Array(INT64)", "Struct(a INT64)", "Map(STRING, INT64)"} {
				cl.execDDLFails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, sqlStep("CREATE TABLE keyed (k "+typ+", PRIMARY KEY (k))"))
			}
			// TIMESTAMP has no argument of a time zone.
			const zoned = "CREATE TABLE limited (id INT64, c TIMESTAMP"
			cl.execDDLFails(t, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": strconv.Itoa(len(zoned))}}, sqlStep(zoned+"('Asia/Tokyo'), PRIMARY KEY (id))"))
		},
	})
}

// depth returns a type of levels levels of Array, Struct, and Map.
func depth(levels int) string {
	typ := "INT64"
	for i := range levels {
		switch i % 3 {
		case 0:
			typ = "Array(" + typ + ")"
		case 1:
			typ = "Struct(f " + typ + ")"
		default:
			typ = "Map(STRING, " + typ + ")"
		}
	}
	return typ
}

// A value of a parameter that breaks the check of its type fails with the
// reason of the check, and the batch writes nothing. A check that needs the
// type of the column, such as the digits of a DECIMAL and a NULL in a field
// of a Struct, fails when the statement writes the value.
func TestAParameterThatBreaksTheCheckOfItsTypeFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createEvery))
			cl.batch(t, sqlStep(insertEvery, validEvery()...), sqlStep("DELETE FROM every"))
			const invalid, outOfRange, mismatch = "INVALID_VALUE", "VALUE_OUT_OF_RANGE", "TYPE_MISMATCH"
			deep := int64Value(1)
			for range 17 {
				deep = arrayValue(deep)
			}
			cases := []struct {
				what   string
				pos    int
				v      *osmiav1.Value
				reason string
			}{
				{what: "a UUID without hyphens", pos: 7, v: uuidValue("0193a4b27c1e7d3f9a2b4c5d6e7f8091"), reason: invalid},
				{what: "a UUID in braces", pos: 7, v: uuidValue("{0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091}"), reason: invalid},
				{what: "a DECIMAL with an exponent", pos: 4, v: decimalValue("1e5"), reason: invalid},
				{what: "a DECIMAL of 39 digits", pos: 4, v: decimalValue(strings.Repeat("9", 39)), reason: outOfRange},
				{what: "a DECIMAL with more digits after the point than its column", pos: 4, v: decimalValue("1.234"), reason: outOfRange},
				{what: "a DECIMAL with more digits before the point than its column", pos: 4, v: decimalValue("12345678901"), reason: outOfRange},
				{what: "a FLOAT64 of NaN", pos: 3, v: float64Value(math.NaN()), reason: outOfRange},
				{what: "a FLOAT64 of infinity", pos: 3, v: float64Value(math.Inf(-1)), reason: outOfRange},
				{what: "a JSON with a key twice", pos: 12, v: jsonValue(`{"a":1,"a":2}`), reason: invalid},
				{what: "a text that is not JSON", pos: 12, v: jsonValue(`{"a":`), reason: invalid},
				{what: "a DATE that does not exist", pos: 10, v: dateValue(2026, 2, 30), reason: invalid},
				{what: "a DATE of the year 0", pos: 10, v: dateValue(0, 1, 1), reason: outOfRange},
				{what: "an INTERVAL with a part of a microsecond", pos: 11, v: intervalValue(1, 500), reason: invalid},
				{what: "a Struct of one field too few", pos: 15, v: structValue(decimalValue("1")), reason: mismatch},
				{what: "a Struct with NULL in a field that does not allow NULL", pos: 15, v: structValue(nullValue(), mapValue()), reason: invalid},
				{what: "a Struct with a DECIMAL that does not fit its field", pos: 15, v: structValue(decimalValue("0.25"), mapValue()), reason: outOfRange},
				{what: "a Map with a key twice", pos: 14, v: mapValue(stringValue("a"), arrayValue(), stringValue("a"), arrayValue()), reason: invalid},
				{what: "a Map with a NULL value", pos: 14, v: mapValue(stringValue("a"), nullValue()), reason: invalid},
				{what: "a Map with keys of two types", pos: 14, v: mapValue(stringValue("a"), arrayValue(), int64Value(1), arrayValue()), reason: mismatch},
				{what: "a Map of another type of keys", pos: 14, v: mapValue(int64Value(1), arrayValue()), reason: mismatch},
				{what: "an Array with a NULL element", pos: 13, v: arrayValue(nullValue()), reason: invalid},
				{what: "an Array of elements of two types", pos: 13, v: arrayValue(structValue(int64Value(1), nullValue()), stringValue("x")), reason: mismatch},
				{what: "an Array that nests 17 levels", pos: 13, v: deep, reason: invalid},
				{what: "an INT64 in a UINT64 column", pos: 2, v: int64Value(1), reason: mismatch},
			}
			for _, cs := range cases {
				checkParameter(t, cl, cs.pos, cs.v, cs.reason, cs.what)
			}
			cl.checkBoth(t, "SELECT id FROM every", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}}, nil, false)
			// A UUID in uppercase is the same UUID, and the server writes it
			// back in lowercase.
			params := validEvery()
			params[7] = uuidValue("0193A4B2-7c1e-7D3F-9A2B-4C5D6E7F8091")
			cl.batch(t, sqlStep(insertEvery, params...))
			cl.checkBoth(t, "SELECT uu, CAST(uu AS STRING) AS s FROM every WHERE uu = $p1", []*osmiav1.Value{uuidValue("0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091")},
				[]*osmiav1.Column{{Name: "uu", Type: "UUID"}, {Name: "s", Type: "STRING"}},
				[]*osmiav1.Row{values(uuidValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), stringValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"))}, false)
		},
	})
}

// insertEvery inserts a row of the table every with a parameter for each
// column.
const insertEvery = "INSERT INTO every (id, b, u, f, d, s, by, uu, ts, tz, dt, iv, j, a, m, ns) VALUES ($p1, $p2, $p3, $p4, $p5, $p6, $p7, $p8, $p9, $p10, $p11, $p12, $p13, $p14, $p15, $p16)"

// validEvery returns the values of a row of the table every.
func validEvery() []*osmiav1.Value {
	return []*osmiav1.Value{
		int64Value(1), boolValue(true), uint64Value(1), float64Value(1), decimalValue("1"), stringValue("s"), bytesValue(), uuidValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"),
		timestampValue(0, 0), timestampValue(0, 0), dateValue(2026, 1, 1), intervalValue(0, 0), nullValue(), arrayValue(), mapValue(), nullValue(),
	}
}

// checkParameter sends a batch that inserts a valid row into the table
// every, and then a row with the value v in the column at the position pos.
// It fails the test when the batch does not fail with the reason, and the
// code of the reason. what names the value in the message.
func checkParameter(t *testing.T, cl *client, pos int, v *osmiav1.Value, reason, what string) {
	t.Helper()
	params := validEvery()
	params[pos] = v
	code := connect.CodeInvalidArgument
	if reason == "VALUE_OUT_OF_RANGE" {
		code = connect.CodeOutOfRange
	}
	got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep(insertEvery, validEvery()...), sqlStep(insertEvery, params...)}})
	if got.code != code || got.reason != reason {
		t.Errorf("%s: %v, want the code %v and the reason %s", what, got, code, reason)
	}
}

// A TIMESTAMP and an INTERVAL from gRPC can be outside the range of their
// types, and a TIMESTAMP can have nanos outside the range of
// google.protobuf.Timestamp. Protobuf JSON cannot write them, so HTTP/JSON
// cannot send them. They fail with the reason of the check.
func TestAParameterOutsideTheRangeOfProtobufJSONFails(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  GRPCOnly("Protobuf JSON cannot encode out-of-range Timestamp or Duration values"),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			checkParameter(t, cl, 8, timestampValue(253402300800, 0), "VALUE_OUT_OF_RANGE", "a TIMESTAMP after 9999")
			checkParameter(t, cl, 8, timestampValue(0, -1), "INVALID_VALUE", "a TIMESTAMP with nanos out of range")
			checkParameter(t, cl, 11, intervalValue(math.MaxInt64, 0), "VALUE_OUT_OF_RANGE", "an INTERVAL out of the range")
			checkParameter(t, cl, 11, intervalValue(1, -1), "INVALID_VALUE", "an INTERVAL with nanos of another sign")
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createEvery))
	})
}
