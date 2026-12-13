package querygen

import (
	"strconv"
	"strings"
)

// kind is a kind of type of the DB.
type kind int

const (
	kindBool kind = iota
	kindInt64
	kindUint64
	kindDecimal
	kindFloat64
	kindString
	kindBytes
	kindUUID
	kindTimestamp
	kindDate
	kindInterval
	kindJSON
	kindArray
	kindStruct
	kindMap
)

// kinds holds, for each kind, the name of its types and whether it has an
// order.
var kinds = [...]struct {
	name    string
	ordered bool
}{
	kindBool:      {"BOOL", true},
	kindInt64:     {"INT64", true},
	kindUint64:    {"UINT64", true},
	kindDecimal:   {"DECIMAL", true},
	kindFloat64:   {"FLOAT64", true},
	kindString:    {"STRING", true},
	kindBytes:     {"BYTES", true},
	kindUUID:      {"UUID", true},
	kindTimestamp: {"TIMESTAMP", true},
	kindDate:      {"DATE", true},
	kindInterval:  {"INTERVAL", true},
	kindJSON:      {"JSON", false},
	kindArray:     {"Array", false},
	kindStruct:    {"Struct", false},
	kindMap:       {"Map", false},
}

// typ is a type of the DB.
type typ struct {
	kind kind
	// nominal is the name of a CREATE TYPE nominal scalar type, or "".
	nominal string
	// null is true for Nullable.
	null bool
	// prec and scale are the arguments of a DECIMAL.
	prec, scale int
	// elem is the type of the elements of an Array. key and value are the
	// types of a Map.
	elem, key, value *typ
	// fields are the fields of a Struct.
	fields []field
}

// field is a field of a Struct.
type field struct {
	name string
	t    *typ
}

// String returns the name of t, as SQL writes it.
func (t *typ) String() string {
	if t.null {
		return "Nullable(" + t.base() + ")"
	}
	return t.base()
}

// base returns the name of t without Nullable. Two expressions whose types
// have one base give the same columns in a UNION and the same branches in a
// CASE.
func (t *typ) base() string {
	if t.nominal != "" {
		return t.nominal
	}
	return t.scalarBase()
}

// scalarBase returns the underlying built-in SQL type name of t without
// Nullable and without nominal wrapping.
func (t *typ) scalarBase() string {
	// The other kinds have no argument and no part.
	//exhaustive:ignore
	switch t.kind {
	case kindDecimal:
		return "DECIMAL(" + strconv.Itoa(t.prec) + ", " + strconv.Itoa(t.scale) + ")"
	case kindArray:
		return "Array(" + t.elem.String() + ")"
	case kindMap:
		return "Map(" + t.key.String() + ", " + t.value.String() + ")"
	case kindStruct:
		fs := make([]string, len(t.fields))
		for i, f := range t.fields {
			fs[i] = f.name + " " + f.t.String()
		}
		return "Struct(" + strings.Join(fs, ", ") + ")"
	}
	return kinds[t.kind].name
}

// scalarType returns the underlying non-Nullable built-in scalar type of t.
func (t *typ) scalarType() *typ {
	u := *t
	u.nominal = ""
	u.null = false
	return &u
}

// ordered reports whether the values of t have an order.
func (t *typ) ordered() bool { return kinds[t.kind].ordered }

// holdsNull reports whether an expression of t can be NULL: an Array and a
// Map have no NULL.
func (t *typ) holdsNull() bool { return t.kind != kindArray && t.kind != kindMap }

// nullable returns Nullable(t).
func nullable(t *typ) *typ {
	u := *t
	u.null = true
	return &u
}

// The types that the generator makes expressions of.
var (
	boolType     = &typ{kind: kindBool}
	int64Type    = &typ{kind: kindInt64}
	uint64Type   = &typ{kind: kindUint64}
	decimalType  = &typ{kind: kindDecimal, prec: 5, scale: 2}
	sumType      = &typ{kind: kindDecimal, prec: 38, scale: 2}
	float64Type  = &typ{kind: kindFloat64}
	stringType   = &typ{kind: kindString}
	bytesType    = &typ{kind: kindBytes}
	uuidType     = &typ{kind: kindUUID}
	timeType     = &typ{kind: kindTimestamp}
	dateType     = &typ{kind: kindDate}
	intervalType = &typ{kind: kindInterval}
	jsonType     = &typ{kind: kindJSON}
	int64sType   = &typ{kind: kindArray, elem: int64Type}
	stringsType  = &typ{kind: kindArray, elem: stringType}
	recordType   = &typ{kind: kindStruct, fields: []field{{"a", int64Type}, {"b", nullable(stringType)}}}
	mapType      = &typ{kind: kindMap, key: stringType, value: int64Type}

	// Nominal scalar types across all 11 ordered scalar base types.
	nomBoolType     = &typ{kind: kindBool, nominal: "qg_bool"}
	nomInt64Type    = &typ{kind: kindInt64, nominal: "qg_i64"}
	nomUint64Type   = &typ{kind: kindUint64, nominal: "qg_u64"}
	nomDecimalType  = &typ{kind: kindDecimal, prec: 5, scale: 2, nominal: "qg_dec"}
	nomFloat64Type  = &typ{kind: kindFloat64, nominal: "qg_f64"}
	nomStringType   = &typ{kind: kindString, nominal: "qg_str"}
	nomBytesType    = &typ{kind: kindBytes, nominal: "qg_bytes"}
	nomUUIDType     = &typ{kind: kindUUID, nominal: "qg_uuid"}
	nomTimeType     = &typ{kind: kindTimestamp, nominal: "qg_ts"}
	nomDateType     = &typ{kind: kindDate, nominal: "qg_date"}
	nomIntervalType = &typ{kind: kindInterval, nominal: "qg_iv"}

	// Composite types over nominal scalar types.
	nomInt64sType  = &typ{kind: kindArray, elem: nomInt64Type}
	nomStringsType = &typ{kind: kindArray, elem: nomStringType}
	nomRecordType  = &typ{kind: kindStruct, fields: []field{{"a", nomInt64Type}, {"b", nullable(nomStringType)}}}
	nomMapType     = &typ{kind: kindMap, key: nomStringType, value: nomInt64Type}
)

// nominalTypes lists all CREATE TYPE nominal scalar types declared by Schema.
var nominalTypes = []*typ{
	nomBoolType,
	nomInt64Type,
	nomUint64Type,
	nomDecimalType,
	nomFloat64Type,
	nomStringType,
	nomBytesType,
	nomUUIDType,
	nomTimeType,
	nomDateType,
	nomIntervalType,
}

// columnTypes are the types of the columns of the generated tables, besides
// the primary key: each kind, Nullable where the kind allows it, and nominal
// scalar types across Nullable, Array, Struct, and Map.
var columnTypes = []*typ{
	boolType, nullable(boolType),
	int64Type, nullable(int64Type),
	uint64Type,
	decimalType, nullable(decimalType),
	float64Type, nullable(float64Type),
	stringType, nullable(stringType),
	bytesType,
	uuidType,
	timeType, nullable(timeType),
	dateType,
	intervalType,
	jsonType, nullable(jsonType),
	int64sType, stringsType,
	recordType, nullable(recordType),
	mapType,
	nomBoolType,
	nomInt64Type, nullable(nomInt64Type),
	nomUint64Type,
	nomDecimalType, nullable(nomDecimalType),
	nomFloat64Type,
	nomStringType, nullable(nomStringType),
	nomBytesType,
	nomUUIDType, nullable(nomUUIDType),
	nomTimeType, nullable(nomTimeType),
	nomDateType,
	nomIntervalType,
	nomInt64sType, nomStringsType,
	nomRecordType, nullable(nomRecordType),
	nomMapType,
}

// exprTypes are the types of the expressions that compare and that make
// the columns of a query: the types of the columns, and the type of the sum
// of two DECIMAL(5, 2).
var exprTypes = func() []*typ {
	ts := []*typ{sumType}
	for _, t := range columnTypes {
		if !t.null {
			ts = append(ts, t)
		}
	}
	return ts
}()

// The values of the generated rows and constants. They are few, so that
// the comparisons and the joins of the queries meet equal values. Some are
// equal values with another form: 1 and 1.0 in JSON, an instant with two
// offsets, and a day of 24 hours. The times have the ends of the ranges of
// TIMESTAMP and DATE, where the calendar functions and the arithmetic fail.
var (
	int64Values   = []string{"-1", "0", "1", "2", "3"}
	uint64Values  = []string{"0", "1", "2", "3"}
	decimalValues = []string{"-1.5", "0", "0.25", "1", "2.5"}
	float64Values = []string{"-1.5e0", "0e0", "0.5e0", "1e0", "2e0"}
	stringValues  = []string{"''", "'a'", "'b'", "'ab'", "'B'"}
	bytesValues   = []string{"X''", "X'00'", "X'61'", "X'6162'"}
	uuidValues    = []string{"UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", "UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8092'", "UUID '00000000-0000-4000-8000-000000000000'"}
	timeValues    = []string{"TIMESTAMP '2026-01-15T00:00:00Z'", "TIMESTAMP '2026-01-15T09:00:00+09:00'", "TIMESTAMP '2026-01-16T00:00:00Z'", "TIMESTAMP '1999-12-31T23:59:59.5Z'", "TIMESTAMP '0001-01-01T00:00:00Z'", "TIMESTAMP '9999-12-31T23:59:59.999999Z'"}
	dateValues    = []string{"DATE '2026-01-15'", "DATE '2026-01-16'", "DATE '1999-12-31'", "DATE '0001-01-01'", "DATE '9999-12-31'"}
	// The time zones, the units, and the texts of the calendar functions.
	// The zones have offsets with seconds in their past and a change of the
	// clock at midnight.
	timeZones      = []string{"'UTC'", "'Asia/Tokyo'", "'America/New_York'", "'America/Sao_Paulo'"}
	truncUnits     = []string{"'year'", "'quarter'", "'month'", "'week'", "'day'", "'hour'", "'minute'", "'second'"}
	dateTruncUnits = []string{"'year'", "'quarter'", "'month'", "'week'"}
	partUnits      = []string{"'year'", "'quarter'", "'month'", "'day'", "'hour'", "'minute'", "'second'", "'dow'"}
	datePartUnits  = []string{"'year'", "'quarter'", "'month'", "'day'", "'dow'"}
	bucketWidths   = []string{"INTERVAL '1 hour'", "INTERVAL '1 day'", "INTERVAL '90 minutes'"}
	localTimes     = []string{"'2026-01-15 09:00'", "'2026/1/15'", "'2026-01-15T09:00:00+09:00'", "'2018-11-04 00:30'"}
	intervalValues = []string{"INTERVAL '0 seconds'", "INTERVAL '1 day'", "INTERVAL '24 hours'", "INTERVAL '-2 hours'", "INTERVAL '90 minutes'"}
	jsonValues     = []string{`1`, `1.0`, `"a"`, `null`, `[1,"a"]`, `{"a":1}`, `{"a":1.00,"b":[true]}`, `{"b":"x","a":2}`, `{"a":{"a":1}}`}
	jsonKeys       = []string{"a", "b", "c"}
	jsonPaths      = []string{"'$.a'", "'$.b'", "'$.a.a'", "'$[0]'"}
	likePatterns   = []string{"'%'", "'a%'", "'%b'", "'_'", "'a_'", "''", "'A%'"}
)

// value returns a value of t that is not NULL, as an expression of the base
// type of t.
func (g *Gen) value(t *typ) string {
	if t.nominal != "" {
		return "CAST(" + g.scalarValue(t) + " AS " + t.nominal + ")"
	}
	return g.scalarValue(t)
}

// scalarValue returns a non-NULL expression of t's underlying built-in type.
func (g *Gen) scalarValue(t *typ) string {
	switch t.kind {
	case kindBool:
		return g.one("TRUE", "FALSE")
	case kindInt64:
		return g.of(int64Values)
	case kindUint64:
		return "CAST(" + g.of(uint64Values) + " AS UINT64)"
	case kindDecimal:
		var fit []string
		for _, v := range decimalValues {
			whole, frac, _ := strings.Cut(strings.TrimPrefix(v, "-"), ".")
			if len(frac) <= t.scale && (whole == "0" || len(whole) <= t.prec-t.scale) {
				fit = append(fit, v)
			}
		}
		return "CAST(" + g.of(fit) + " AS " + t.scalarBase() + ")"
	case kindFloat64:
		return g.of(float64Values)
	case kindString:
		return g.of(stringValues)
	case kindBytes:
		return g.of(bytesValues)
	case kindUUID:
		return g.of(uuidValues)
	case kindTimestamp:
		return g.of(timeValues)
	case kindDate:
		return g.of(dateValues)
	case kindInterval:
		return g.of(intervalValues)
	case kindJSON:
		return "JSON '" + g.of(jsonValues) + "'"
	case kindArray:
		n := 1 + g.r.IntN(3)
		if g.r.IntN(8) == 0 {
			return "CAST(ARRAY[] AS " + t.base() + ")"
		}
		vs := make([]string, n)
		for i := range vs {
			vs[i] = g.value(t.elem)
		}
		return "ARRAY[" + strings.Join(vs, ", ") + "]"
	case kindStruct:
		return "CAST(JSON '" + g.jsonOf(t) + "' AS " + t.base() + ")"
	case kindMap:
		if t.key.nominal != "" || t.value.nominal != "" {
			var es []string
			for _, k := range jsonKeys {
				if g.r.IntN(2) == 0 {
					keyExpr := "'" + k + "'"
					if t.key.nominal != "" {
						keyExpr = "CAST(" + keyExpr + " AS " + t.key.nominal + ")"
					}
					es = append(es, keyExpr+" => "+g.value(t.value))
				}
			}
			if len(es) == 0 {
				return "CAST(MAP[] AS " + t.base() + ")"
			}
			return "MAP[" + strings.Join(es, ", ") + "]"
		}
		return "CAST(JSON '" + g.jsonOf(t) + "' AS " + t.base() + ")"
	}
	panic("querygen: a value of an unknown kind")
}

// jsonOf returns the text of a JSON value that CAST makes a value of t of,
// which is not NULL: an object for a Struct and a Map. A Nullable field is
// null or left out at times.
func (g *Gen) jsonOf(t *typ) string {
	switch t.kind {
	case kindBool:
		return g.one("true", "false")
	case kindInt64:
		return g.of(int64Values)
	case kindUint64:
		return g.of(uint64Values)
	case kindDecimal:
		return g.of(decimalValues)
	case kindFloat64:
		return g.one("-1.5", "0", "0.5", "1", "2")
	case kindString:
		return `"` + g.of(jsonKeys) + `"`
	case kindBytes:
		return g.one(`""`, `"AA=="`, `"YQ=="`, `"YWI="`)
	case kindUUID:
		return g.one(`"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"`, `"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8092"`, `"00000000-0000-4000-8000-000000000000"`)
	case kindTimestamp:
		return g.one(`"2026-01-15T00:00:00Z"`, `"2026-01-15T09:00:00+09:00"`, `"2026-01-16T00:00:00Z"`)
	case kindDate:
		return g.one(`"2026-01-15"`, `"2026-01-16"`, `"1999-12-31"`)
	case kindInterval:
		return g.one(`"0 seconds"`, `"1 day"`, `"24 hours"`, `"-2 hours"`)
	case kindJSON:
		return g.of(jsonValues)
	case kindArray:
		n := g.r.IntN(3)
		vs := make([]string, n)
		for i := range vs {
			vs[i] = g.jsonOf(t.elem)
		}
		return "[" + strings.Join(vs, ",") + "]"
	case kindStruct:
		var ms []string
		for _, f := range t.fields {
			switch n := g.r.IntN(6); {
			case f.t.null && n == 0:
				continue
			case f.t.null && n == 1:
				ms = append(ms, `"`+f.name+`":null`)
			default:
				ms = append(ms, `"`+f.name+`":`+g.jsonOf(f.t))
			}
		}
		return "{" + strings.Join(ms, ",") + "}"
	case kindMap:
		var ms []string
		for _, k := range jsonKeys {
			if g.r.IntN(2) == 0 {
				ms = append(ms, `"`+k+`":`+g.jsonOf(t.value))
			}
		}
		return "{" + strings.Join(ms, ",") + "}"
	}
	panic("querygen: a JSON value of an unknown kind")
}

// literal returns a constant of the base type of t: NULL at times when t
// is Nullable.
func (g *Gen) literal(t *typ) string {
	if t.holdsNull() && g.r.IntN(6) == 0 {
		return "CAST(NULL AS " + t.base() + ")"
	}
	return g.value(t)
}

// rowValue returns a value of a column of the type t in a row: NULL for one
// of four rows when t is Nullable.
func (g *Gen) rowValue(t *typ) string {
	if t.null && g.r.IntN(4) == 0 {
		return "NULL"
	}
	return g.value(t)
}
