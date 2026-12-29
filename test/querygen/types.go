package querygen

import (
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
)

// typ is a type of the DB.
type typ struct {
	// kind is the type of the list of the types of SQL of t, without its
	// arguments.
	kind sqltypes.Type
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
	name := func() string { return t.kind.Name() }
	return t.kind.Match(sqltypes.Cases[func() string]{
		Bool:      name,
		Int64:     name,
		Uint64:    name,
		Decimal:   func() string { return "DECIMAL(" + strconv.Itoa(t.prec) + ", " + strconv.Itoa(t.scale) + ")" },
		Float64:   name,
		String:    name,
		Bytes:     name,
		Uuid:      name,
		Timestamp: name,
		Date:      name,
		Interval:  name,
		Json:      name,
		Array:     func() string { return "Array(" + t.elem.String() + ")" },
		Struct: func() string {
			fs := make([]string, len(t.fields))
			for i, f := range t.fields {
				fs[i] = f.name + " " + f.t.String()
			}
			return "Struct(" + strings.Join(fs, ", ") + ")"
		},
		Map: func() string { return "Map(" + t.key.String() + ", " + t.value.String() + ")" },
	})()
}

// scalarType returns the underlying non-Nullable built-in scalar type of t.
func (t *typ) scalarType() *typ {
	u := *t
	u.nominal = ""
	u.null = false
	return &u
}

// ordered reports whether the values of t have an order.
func (t *typ) ordered() bool { return t.kind.Order() }

// nullable returns Nullable(t).
func nullable(t *typ) *typ {
	u := *t
	u.null = true
	return &u
}

// The types that the generator makes expressions of.
var (
	boolType     = &typ{kind: sqltypes.Bool}
	int64Type    = &typ{kind: sqltypes.Int64}
	uint64Type   = &typ{kind: sqltypes.Uint64}
	decimalType  = &typ{kind: sqltypes.Decimal, prec: 5, scale: 2}
	sumType      = &typ{kind: sqltypes.Decimal, prec: 38, scale: 2}
	float64Type  = &typ{kind: sqltypes.Float64}
	stringType   = &typ{kind: sqltypes.String}
	bytesType    = &typ{kind: sqltypes.Bytes}
	uuidType     = &typ{kind: sqltypes.Uuid}
	timeType     = &typ{kind: sqltypes.Timestamp}
	dateType     = &typ{kind: sqltypes.Date}
	intervalType = &typ{kind: sqltypes.Interval}
	jsonType     = &typ{kind: sqltypes.Json}
	int64sType   = &typ{kind: sqltypes.Array, elem: int64Type}
	stringsType  = &typ{kind: sqltypes.Array, elem: stringType}
	recordType   = &typ{kind: sqltypes.Struct, fields: []field{{"a", int64Type}, {"b", nullable(stringType)}}}
	recordsType  = &typ{kind: sqltypes.Array, elem: recordType}
	mapType      = &typ{kind: sqltypes.Map, key: stringType, value: int64Type}

	// Nominal scalar types across all 11 ordered scalar base types.
	nomBoolType     = &typ{kind: sqltypes.Bool, nominal: "qg_bool"}
	nomInt64Type    = &typ{kind: sqltypes.Int64, nominal: "qg_i64"}
	nomUint64Type   = &typ{kind: sqltypes.Uint64, nominal: "qg_u64"}
	nomDecimalType  = &typ{kind: sqltypes.Decimal, prec: 5, scale: 2, nominal: "qg_dec"}
	nomFloat64Type  = &typ{kind: sqltypes.Float64, nominal: "qg_f64"}
	nomStringType   = &typ{kind: sqltypes.String, nominal: "qg_str"}
	nomBytesType    = &typ{kind: sqltypes.Bytes, nominal: "qg_bytes"}
	nomUUIDType     = &typ{kind: sqltypes.Uuid, nominal: "qg_uuid"}
	nomTimeType     = &typ{kind: sqltypes.Timestamp, nominal: "qg_ts"}
	nomDateType     = &typ{kind: sqltypes.Date, nominal: "qg_date"}
	nomIntervalType = &typ{kind: sqltypes.Interval, nominal: "qg_iv"}

	// Composite types over nominal scalar types.
	nomInt64sType  = &typ{kind: sqltypes.Array, elem: nomInt64Type}
	nomStringsType = &typ{kind: sqltypes.Array, elem: nomStringType}
	nomRecordType  = &typ{kind: sqltypes.Struct, fields: []field{{"a", nomInt64Type}, {"b", nullable(nomStringType)}}}
	nomMapType     = &typ{kind: sqltypes.Map, key: nomStringType, value: nomInt64Type}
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
	int64Values      = []string{"-1", "0", "1", "2", "3"}
	uint64Values     = []string{"0", "1", "2", "3"}
	int64ExprValues  = []string{"-1", "0", "1", "2", "3", "0B", "1B", "2B", "1KiB"}
	uint64ExprValues = []string{"0", "1", "2", "3", "0B", "1B", "2B", "1KiB"}
	decimalValues    = []string{"-1.5", "0", "0.25", "1", "2.5"}
	float64Values    = []string{"-1.5e0", "0e0", "0.5e0", "1e0", "2e0"}
	stringValues     = []string{"''", "'a'", "'b'", "'ab'", "'B'"}
	bytesValues      = []string{"X''", "X'00'", "X'61'", "X'6162'"}
	uuidValues       = []string{"UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", "UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8092'", "UUID '00000000-0000-4000-8000-000000000000'"}
	timeValues       = []string{"TIMESTAMP '2026-01-15T00:00:00Z'", "TIMESTAMP '2026-01-15T09:00:00+09:00'", "TIMESTAMP '2026-01-16T00:00:00Z'", "TIMESTAMP '1999-12-31T23:59:59.5Z'", "TIMESTAMP '0001-01-01T00:00:00Z'", "TIMESTAMP '9999-12-31T23:59:59.999999Z'"}
	dateValues       = []string{"DATE '2026-01-15'", "DATE '2026-01-16'", "DATE '1999-12-31'", "DATE '0001-01-01'", "DATE '9999-12-31'"}
	// The time zones, the units, and the texts of the calendar functions.
	// The zones have offsets with seconds in their past and a change of the
	// clock at midnight.
	timeZones      = []string{"'UTC'", "'Asia/Tokyo'", "'America/New_York'", "'America/Sao_Paulo'"}
	truncUnits     = []string{"'year'", "'quarter'", "'month'", "'week'", "'day'", "'hour'", "'minute'", "'second'"}
	dateTruncUnits = []string{"'year'", "'quarter'", "'month'", "'week'"}
	partUnits      = []string{"'year'", "'quarter'", "'month'", "'day'", "'hour'", "'minute'", "'second'", "'dow'"}
	datePartUnits  = []string{"'year'", "'quarter'", "'month'", "'day'", "'dow'"}
	bucketWidths   = []string{"1h", "1d", "90m"}
	localTimes     = []string{"'2026-01-15 09:00'", "'2026/1/15'", "'2026-01-15T09:00:00+09:00'", "'2018-11-04 00:30'"}
	intervalValues = []string{"0s", "1d", "24h", "(-2h)", "90m"}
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
	return t.kind.Match(sqltypes.Cases[func() string]{
		Bool: func() string {
			return g.one("TRUE", "FALSE")
		},
		Int64: func() string {
			return g.of(int64ExprValues)
		},
		Uint64: func() string {
			return "CAST(" + g.of(uint64ExprValues) + " AS UINT64)"
		},
		Decimal: func() string {
			var fit []string
			for _, v := range decimalValues {
				whole, frac, _ := strings.Cut(strings.TrimPrefix(v, "-"), ".")
				if len(frac) <= t.scale && (whole == "0" || len(whole) <= t.prec-t.scale) {
					fit = append(fit, v)
				}
			}
			return "CAST(" + g.of(fit) + " AS " + t.scalarBase() + ")"
		},
		Float64: func() string {
			return g.of(float64Values)
		},
		String: func() string {
			return g.of(stringValues)
		},
		Bytes: func() string {
			return g.of(bytesValues)
		},
		Uuid: func() string {
			return g.of(uuidValues)
		},
		Timestamp: func() string {
			return g.of(timeValues)
		},
		Date: func() string {
			return g.of(dateValues)
		},
		Interval: func() string {
			return g.of(intervalValues)
		},
		Json: func() string {
			return "JSON '" + g.of(jsonValues) + "'"
		},
		Array: func() string {
			n := 1 + g.r.IntN(3)
			if g.r.IntN(8) == 0 {
				return "CAST(ARRAY[] AS " + t.base() + ")"
			}
			vs := make([]string, n)
			for i := range vs {
				vs[i] = g.value(t.elem)
			}
			return "ARRAY[" + strings.Join(vs, ", ") + "]"
		},
		Struct: func() string {
			return "CAST(JSON '" + g.jsonOf(t) + "' AS " + t.base() + ")"
		},
		Map: func() string {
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
		},
	})()
}

// jsonOf returns the text of a JSON value that CAST makes a value of t of,
// which is not NULL: an object for a Struct and a Map. A Nullable field is
// null or left out at times.
func (g *Gen) jsonOf(t *typ) string {
	return t.kind.Match(sqltypes.Cases[func() string]{
		Bool: func() string {
			return g.one("true", "false")
		},
		Int64: func() string {
			return g.of(int64Values)
		},
		Uint64: func() string {
			return g.of(uint64Values)
		},
		Decimal: func() string {
			return g.of(decimalValues)
		},
		Float64: func() string {
			return g.one("-1.5", "0", "0.5", "1", "2")
		},
		String: func() string {
			return `"` + g.of(jsonKeys) + `"`
		},
		Bytes: func() string {
			return g.one(`""`, `"AA=="`, `"YQ=="`, `"YWI="`)
		},
		Uuid: func() string {
			return g.one(`"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"`, `"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8092"`, `"00000000-0000-4000-8000-000000000000"`)
		},
		Timestamp: func() string {
			return g.one(`"2026-01-15T00:00:00Z"`, `"2026-01-15T09:00:00+09:00"`, `"2026-01-16T00:00:00Z"`)
		},
		Date: func() string {
			return g.one(`"2026-01-15"`, `"2026-01-16"`, `"1999-12-31"`)
		},
		Interval: func() string {
			return g.one(`"0s"`, `"1d"`, `"24h"`, `"-2h"`)
		},
		Json: func() string {
			return g.of(jsonValues)
		},
		Array: func() string {
			n := g.r.IntN(3)
			vs := make([]string, n)
			for i := range vs {
				vs[i] = g.jsonOf(t.elem)
			}
			return "[" + strings.Join(vs, ",") + "]"
		},
		Struct: func() string {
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
		},
		Map: func() string {
			var ms []string
			for _, k := range jsonKeys {
				if g.r.IntN(2) == 0 {
					ms = append(ms, `"`+k+`":`+g.jsonOf(t.value))
				}
			}
			return "{" + strings.Join(ms, ",") + "}"
		},
	})()
}

// literal returns a constant of the base type of t: NULL at times when t
// is Nullable.
func (g *Gen) literal(t *typ) string {
	if g.r.IntN(6) == 0 {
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
