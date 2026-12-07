package conformance

import (
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file run CAST between the types, and write the literals
// of each type.

// castType is a type of the list that the CAST of every pair takes: the name
// of the type, and an expression of a value of the type.
type castType struct {
	name, value string
}

// castTypes are the types, one of each kind, in the order of the list of
// the types.
var castTypes = []castType{
	{"BOOL", "TRUE"},
	{"INT64", "42"},
	{"UINT64", "CAST(42 AS UINT64)"},
	{"DECIMAL(10, 2)", "42.00"},
	{"FLOAT64", "4.2e1"},
	{"STRING", "'x'"},
	{"BYTES", "X'78'"},
	{"UUID", "UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'"},
	{"TIMESTAMP", "TIMESTAMP '2026-01-15T09:00:00+09:00'"},
	{"DATE", "DATE '2026-01-15'"},
	{"INTERVAL", "INTERVAL '1 day 2 hours'"},
	{"JSON", `JSON '{"a": 1}'`},
	{"Array(INT64)", "ARRAY[1, 2]"},
	{"Struct(a INT64)", "STRUCT(1 AS a)"},
	{"Map(STRING, INT64)", "MAP['a' => 1]"},
}

// conversion is the CAST of a pair of types that CAST converts: the value
// that it converts, when it is not the value of castTypes, the value that it
// returns, and the type of the result, when it is not the type to.
type conversion struct {
	from string
	want *osmiav1.Value
	typ  string
}

// the instant 2026-01-15T00:00:00Z, the value of the TIMESTAMP of castTypes.
const castInstant = 1768435200

// conversions holds each pair of the types of castTypes, from and to, that
// CAST converts. CAST fails with TYPE_MISMATCH for every other pair.
var conversions = map[[2]string]conversion{
	// A type to itself.
	{"BOOL", "BOOL"}:                             {want: boolValue(true)},
	{"STRING", "STRING"}:                         {want: stringValue("x")},
	{"BYTES", "BYTES"}:                           {want: bytesValue('x')},
	{"UUID", "UUID"}:                             {want: uuidValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091")},
	{"TIMESTAMP", "TIMESTAMP"}:                   {want: timestampValue(castInstant, 0)},
	{"DATE", "DATE"}:                             {want: dateValue(2026, 1, 15)},
	{"INTERVAL", "INTERVAL"}:                     {want: intervalValue(93600, 0)},
	{"JSON", "JSON"}:                             {want: jsonValue(`{"a":1}`)},
	{"Array(INT64)", "Array(INT64)"}:             {want: arrayValue(int64Value(1), int64Value(2))},
	{"Struct(a INT64)", "Struct(a INT64)"}:       {want: structValue(int64Value(1))},
	{"Map(STRING, INT64)", "Map(STRING, INT64)"}: {want: mapValue(stringValue("a"), int64Value(1))},

	// INT64 and UINT64 to INT64 and UINT64, to DECIMAL, and to FLOAT64.
	{"INT64", "INT64"}:           {want: int64Value(42)},
	{"INT64", "UINT64"}:          {want: uint64Value(42)},
	{"UINT64", "INT64"}:          {want: int64Value(42)},
	{"UINT64", "UINT64"}:         {want: uint64Value(42)},
	{"INT64", "DECIMAL(10, 2)"}:  {want: decimalValue("42.00")},
	{"UINT64", "DECIMAL(10, 2)"}: {want: decimalValue("42.00")},
	{"INT64", "FLOAT64"}:         {want: float64Value(42)},
	{"UINT64", "FLOAT64"}:        {want: float64Value(42)},
	// DECIMAL to FLOAT64, to DECIMAL, and to INT64 and UINT64.
	{"DECIMAL(10, 2)", "FLOAT64"}:        {want: float64Value(42)},
	{"DECIMAL(10, 2)", "DECIMAL(10, 2)"}: {want: decimalValue("42.00")},
	{"DECIMAL(10, 2)", "INT64"}:          {want: int64Value(42)},
	{"DECIMAL(10, 2)", "UINT64"}:         {want: uint64Value(42)},
	// FLOAT64 to INT64 and UINT64, to DECIMAL, and to itself.
	{"FLOAT64", "INT64"}:          {want: int64Value(42)},
	{"FLOAT64", "UINT64"}:         {want: uint64Value(42)},
	{"FLOAT64", "DECIMAL(10, 2)"}: {want: decimalValue("42.00")},
	{"FLOAT64", "FLOAT64"}:        {want: float64Value(42)},

	// BOOL, the numeric types, UUID, TIMESTAMP, DATE, and INTERVAL to STRING,
	// in their text forms.
	{"BOOL", "STRING"}:           {want: stringValue("true")},
	{"INT64", "STRING"}:          {want: stringValue("42")},
	{"UINT64", "STRING"}:         {want: stringValue("42")},
	{"DECIMAL(10, 2)", "STRING"}: {want: stringValue("42.00")},
	{"FLOAT64", "STRING"}:        {want: stringValue("42")},
	{"UUID", "STRING"}:           {want: stringValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091")},
	{"TIMESTAMP", "STRING"}:      {want: stringValue("2026-01-15T00:00:00.000000Z")},
	{"DATE", "STRING"}:           {want: stringValue("2026-01-15")},
	{"INTERVAL", "STRING"}:       {want: stringValue("1 day 2 hours")},
	// STRING to BOOL, the numeric types, UUID, TIMESTAMP, DATE, and INTERVAL,
	// from their text forms.
	{"STRING", "BOOL"}:           {from: "'TRUE'", want: boolValue(true)},
	{"STRING", "INT64"}:          {from: "'+042'", want: int64Value(42)},
	{"STRING", "UINT64"}:         {from: "'42'", want: uint64Value(42)},
	{"STRING", "DECIMAL(10, 2)"}: {from: "'42.5'", want: decimalValue("42.50")},
	{"STRING", "FLOAT64"}:        {from: "'4.2e1'", want: float64Value(42)},
	{"STRING", "UUID"}:           {from: "'0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", want: uuidValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091")},
	{"STRING", "TIMESTAMP"}:      {from: "'2026-01-15 09:00:00.1234567+09:00'", want: timestampValue(castInstant, 123456000)},
	{"STRING", "DATE"}:           {from: "'2026-01-15'", want: dateValue(2026, 1, 15)},
	{"STRING", "INTERVAL"}:       {from: "'1 day 2 hours'", want: intervalValue(93600, 0)},
	// STRING and BYTES each way, and STRING and BYTES to JSON and back.
	{"STRING", "BYTES"}: {from: "'é'", want: bytesValue(0xc3, 0xa9)},
	{"BYTES", "STRING"}: {from: "X'c3a9'", want: stringValue("é")},
	{"STRING", "JSON"}:  {from: `'{"b": [1.10], "a": null}'`, want: jsonValue(`{"a":null,"b":[1.10]}`)},
	{"BYTES", "JSON"}:   {from: "X'5b315d'", want: jsonValue(`[1]`)},
	{"JSON", "STRING"}:  {from: `JSON '{"b": 1, "a": "é"}'`, want: stringValue(`{"a":"é","b":1}`)},
	{"JSON", "BYTES"}:   {from: `JSON '[1]'`, want: bytesValue('[', '1', ']')},
	// JSON to BOOL, the numeric types, UUID, TIMESTAMP, DATE, and INTERVAL,
	// from the values of JSON of their kinds. The null of JSON is NULL, so
	// the result is Nullable.
	{"JSON", "BOOL"}:           {from: `JSON 'true'`, want: boolValue(true), typ: "Nullable(BOOL)"},
	{"JSON", "INT64"}:          {from: `JSON '4.2e1'`, want: int64Value(42), typ: "Nullable(INT64)"},
	{"JSON", "UINT64"}:         {from: `JSON '42'`, want: uint64Value(42), typ: "Nullable(UINT64)"},
	{"JSON", "DECIMAL(10, 2)"}: {from: `JSON '42.5'`, want: decimalValue("42.50"), typ: "Nullable(DECIMAL(10, 2))"},
	{"JSON", "FLOAT64"}:        {from: `JSON '42'`, want: float64Value(42), typ: "Nullable(FLOAT64)"},
	{"JSON", "UUID"}:           {from: `JSON '"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"'`, want: uuidValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), typ: "Nullable(UUID)"},
	{"JSON", "TIMESTAMP"}:      {from: `JSON '"2026-01-15T09:00:00+09:00"'`, want: timestampValue(castInstant, 0), typ: "Nullable(TIMESTAMP)"},
	{"JSON", "DATE"}:           {from: `JSON '"2026-01-15"'`, want: dateValue(2026, 1, 15), typ: "Nullable(DATE)"},
	{"JSON", "INTERVAL"}:       {from: `JSON '"1 day 2 hours"'`, want: intervalValue(93600, 0), typ: "Nullable(INTERVAL)"},
	// JSON to an Array, a Struct, and a Map with STRING keys, and an Array, a
	// Struct, and a Map with STRING keys to JSON.
	{"JSON", "Array(INT64)"}:       {from: `JSON '[1, 2.0, 3e0]'`, want: arrayValue(int64Value(1), int64Value(2), int64Value(3))},
	{"JSON", "Struct(a INT64)"}:    {want: structValue(int64Value(1))},
	{"JSON", "Map(STRING, INT64)"}: {from: `JSON '{"b": 2, "a": 1}'`, want: mapValue(stringValue("a"), int64Value(1), stringValue("b"), int64Value(2))},
	{"Array(INT64)", "JSON"}:       {from: "ARRAY[1, -2]", want: jsonValue(`[1,-2]`)},
	{"Struct(a INT64)", "JSON"}:    {want: jsonValue(`{"a":1}`)},
	{"Map(STRING, INT64)", "JSON"}: {from: "MAP['b' => 2, 'a' => 1]", want: jsonValue(`{"a":1,"b":2}`)},
	// TIMESTAMP to the DATE in UTC, and DATE to the start of the day in UTC.
	{"TIMESTAMP", "DATE"}: {from: "TIMESTAMP '2026-01-15T08:59:59+09:00'", want: dateValue(2026, 1, 14)},
	{"DATE", "TIMESTAMP"}: {want: timestampValue(castInstant, 0)},
}

// CAST converts a value of each type of the list to each type that the
// table conversions gives, and fails with TYPE_MISMATCH, at the offset of
// CAST, for every other pair. The pairs come from the list of the types, so
// each pair is in the test.
func TestCastOfEveryPairOfTypes(t *testing.T) {
	parallel(t)
	type pair struct {
		from, to castType
		conv     conversion
	}
	var converts, refused []pair
	for _, from := range castTypes {
		for _, to := range castTypes {
			conv, ok := conversions[[2]string{from.name, to.name}]
			if conv.from == "" {
				conv.from = from.value
			}
			if ok {
				converts = append(converts, pair{from, to, conv})
			} else {
				refused = append(refused, pair{from, to, conv})
			}
		}
	}
	if len(converts) != len(conversions) {
		t.Fatalf("the table has %d pairs, and %d of them are pairs of the list of the types", len(conversions), len(converts))
	}
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			var items []string
			var columns []*osmiav1.Column
			var row []*osmiav1.Value
			for i, p := range converts {
				name := "c" + strconv.Itoa(i)
				items = append(items, "CAST("+p.conv.from+" AS "+p.to.name+") AS "+name)
				typ := p.conv.typ
				if typ == "" {
					typ = p.to.name
				}
				columns = append(columns, &osmiav1.Column{Name: name, Type: typ})
				row = append(row, p.conv.want)
			}
			cl.checkBoth(t, "SELECT "+strings.Join(items, ", "), nil, columns, []*osmiav1.Row{values(row...)}, true)
			for _, p := range refused {
				const prefix = "SELECT 1 AS n, "
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": strconv.Itoa(len(prefix))}},
					sqlStep(prefix+"CAST("+p.conv.from+" AS "+p.to.name+")"))
			}
		},
	})
}

// A CAST of a value that its rule does not convert fails with the reason
// of the rule: VALUE_OUT_OF_RANGE for a value that the type does not hold,
// and INVALID_VALUE for a text or a value of JSON that is not of the type.
// A CAST of NULL is the NULL of its type, and the empty value of an Array
// and a Map, and so is a CAST of the null of JSON to a type other than
// STRING, BYTES, JSON, and a Struct. A CAST to a TIMESTAMP with a time zone
// gives the value that time zone.
func TestCastOfAValueFollowsTheRuleOfItsPair(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			outOfRange := failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}
			for _, cs := range []struct {
				expr string
				want failure
			}{
				{"CAST(-1 AS UINT64)", outOfRange},
				{"CAST(CAST('18446744073709551615' AS UINT64) AS INT64)", outOfRange},
				{"CAST(1000 AS DECIMAL(5, 2))", outOfRange},
				{"CAST(1.255 AS DECIMAL(5, 2))", outOfRange},
				{"CAST(1234.5 AS DECIMAL(5, 2))", outOfRange},
				{"CAST(1.5 AS INT64)", outOfRange},
				{"CAST(-1.0 AS UINT64)", outOfRange},
				{"CAST(1e19 AS INT64)", outOfRange},
				{"CAST(-1e0 AS UINT64)", outOfRange},
				{"CAST(0.125e0 AS DECIMAL(5, 2))", outOfRange},
				{"CAST('yes' AS BOOL)", invalid},
				{"CAST(' 1' AS INT64)", invalid},
				{"CAST('1,000' AS INT64)", invalid},
				{"CAST('9223372036854775808' AS INT64)", outOfRange},
				{"CAST('1e2' AS DECIMAL(5, 2))", invalid},
				{"CAST('NaN' AS FLOAT64)", invalid},
				{"CAST('1e400' AS FLOAT64)", outOfRange},
				{"CAST('0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091' AS UUID)", invalid},
				{"CAST('2026-01-15T09:00:00' AS TIMESTAMP)", invalid},
				{"CAST('2026-01-15T09:00:60Z' AS TIMESTAMP)", invalid},
				{"CAST('2026-02-30' AS DATE)", invalid},
				{"CAST('1 month' AS INTERVAL)", invalid},
				{"CAST(X'ff' AS STRING)", invalid},
				{"CAST('{\"a\": 1, \"a\": 2}' AS JSON)", invalid},
				{"CAST(X'ff' AS JSON)", invalid},
				{"CAST(JSON '[1.5]' AS Array(INT64))", outOfRange},
				{"CAST(JSON '[\"1\"]' AS Array(INT64))", invalid},
				{"CAST(JSON '[null]' AS Array(INT64))", invalid},
				{"CAST(JSON '{}' AS Array(INT64))", invalid},
				{"CAST(JSON '{\"b\": 1}' AS Struct(a INT64))", invalid},
				{"CAST(JSON '{\"a\": 1, \"b\": 1}' AS Struct(a INT64))", invalid},
				{"CAST(JSON '{\"a\": null}' AS Map(STRING, INT64))", invalid},
				{"CAST(JSON '[\"AP8\"]' AS Array(BYTES))", invalid},
				{"CAST(JSON '1.5' AS INT64)", outOfRange},
				{"CAST(JSON '-1' AS UINT64)", outOfRange},
				{"CAST(JSON '1e400' AS FLOAT64)", outOfRange},
				{"CAST(JSON '1.255' AS DECIMAL(5, 2))", outOfRange},
				{"CAST(JSON '\"1\"' AS INT64)", invalid},
				{"CAST(JSON '1' AS BOOL)", invalid},
				{"CAST(JSON '20260115' AS DATE)", invalid},
				{"CAST(JSON '\"2026-02-30\"' AS DATE)", invalid},
				{"CAST(JSON '[1]' AS INT64)", invalid},
				{"CAST(JSON '{}' AS INTERVAL)", invalid},
				{"CAST(JSON '\"3652501 days\"' AS INTERVAL)", outOfRange},
				{"CAST(JSON 'null' AS Struct(a INT64))", invalid},
				{"CAST(TIMESTAMP '9999-12-31T23:59:59Z' AS TIMESTAMP('Asia/Tokyo'))", failure{}},
				{"CAST(CAST(TIMESTAMP '9999-12-31T23:59:59Z' AS TIMESTAMP('Asia/Tokyo')) AS DATE)", outOfRange},
			} {
				if cs.want.reason == "" {
					cl.batch(t, sqlStep("SELECT "+cs.expr))
					continue
				}
				cl.fails(t, cs.want, sqlStep("SELECT "+cs.expr))
			}
			tokyo := "TIMESTAMP('Asia/Tokyo')"
			cl.checkBoth(t, "SELECT CAST(NULL AS INT64) AS i, CAST(NULL AS Struct(a INT64)) AS s, CAST(NULL AS Array(STRING)) AS a, CAST(NULL AS Map(STRING, INT64)) AS m, "+
				"CAST(ARRAY[] AS Array(DATE)) AS e, CAST(MAP[] AS Map(UUID, JSON)) AS em, CAST(STRUCT(1, 'x') AS Struct(a UINT64, b STRING)) AS p, "+
				"CAST('2026-01-15T09:00:00' AS "+tokyo+") AS z, CAST(DATE '2026-01-15' AS "+tokyo+") AS zd, CAST(TIMESTAMP '2026-01-14T15:00:00Z' AS "+tokyo+") AS zt, "+
				"CAST(CAST(TIMESTAMP '2026-01-14T15:00:00Z' AS "+tokyo+") AS DATE) AS dz, CAST(CAST(TIMESTAMP '2026-01-14T15:00:00Z' AS "+tokyo+") AS STRING) AS sz, "+
				"CAST(JSON '{\"t\": \"2026-01-15T09:00:00\", \"b\": \"AP8=\", \"n\": null}' AS Struct(t "+tokyo+", b BYTES, n Nullable(STRING), j Nullable(JSON))) AS js, "+
				"CAST(ARRAY[STRUCT(X'00ff' AS b, CAST(TIMESTAMP '2026-01-14T15:00:00Z' AS "+tokyo+") AS t)] AS JSON) AS ja, "+
				"CAST(JSON 'null' AS INT64) AS jn, CAST(JSON 'null' AS Array(STRING)) AS jna, CAST(JSON 'null' AS Map(STRING, INT64)) AS jnm, "+
				"CAST(JSON '{\"a\": 1}'->'b' AS Array(STRING)) AS jma, CAST(JSON '{\"a\": 1}'->'b' AS DATE) AS jmd, CAST(JSON 'null' AS STRING) AS jns",
				nil,
				[]*osmiav1.Column{
					{Name: "i", Type: "Nullable(INT64)"}, {Name: "s", Type: "Nullable(Struct(a INT64))"}, {Name: "a", Type: "Array(STRING)"}, {Name: "m", Type: "Map(STRING, INT64)"},
					{Name: "e", Type: "Array(DATE)"}, {Name: "em", Type: "Map(UUID, JSON)"}, {Name: "p", Type: "Struct(a UINT64, b STRING)"},
					{Name: "z", Type: tokyo}, {Name: "zd", Type: tokyo}, {Name: "zt", Type: tokyo}, {Name: "dz", Type: "DATE"}, {Name: "sz", Type: "STRING"},
					{Name: "js", Type: "Struct(t " + tokyo + ", b BYTES, n Nullable(STRING), j Nullable(JSON))"}, {Name: "ja", Type: "JSON"},
					{Name: "jn", Type: "Nullable(INT64)"}, {Name: "jna", Type: "Array(STRING)"}, {Name: "jnm", Type: "Map(STRING, INT64)"},
					{Name: "jma", Type: "Array(STRING)"}, {Name: "jmd", Type: "Nullable(DATE)"}, {Name: "jns", Type: "STRING"},
				},
				[]*osmiav1.Row{values(
					nullValue(), nullValue(), arrayValue(), mapValue(),
					arrayValue(), mapValue(), structValue(uint64Value(1), stringValue("x")),
					timestampValue(castInstant, 0), timestampValue(castInstant-9*3600, 0), timestampValue(castInstant-9*3600, 0), dateValue(2026, 1, 15), stringValue("2026-01-15T00:00:00.000000+09:00"),
					structValue(timestampValue(castInstant, 0), bytesValue(0x00, 0xff), nullValue(), nullValue()),
					jsonValue(`[{"b":"AP8=","t":"2026-01-15T00:00:00.000000+09:00"}]`),
					nullValue(), arrayValue(), mapValue(), arrayValue(), nullValue(), stringValue("null"),
				)},
				true)
		},
	})
}
