// Package types holds the types of SQL and their values.
//
// A Type is the type of a column, of an expression, or of a parameter. Its
// Kind is one of the kinds below. DECIMAL has a precision and a scale,
// TIMESTAMP a time zone, Array the type of its elements, Map the types of
// its keys and its values, Struct its fields, and REF the table whose rows
// it names and the type of the primary key of that table. Nullable is a
// flag of a Type: Nullable(T) is T with the flag.
//
// The functions that build a Type check the rules of the types: which type
// can hold which, the limit of the nesting and of the fields of a Struct,
// the names of the fields, and the digits of DECIMAL. So every Type that
// they return is a type of the DB. A Type is a value: it never changes
// after it is built, and it can be shared.
//
// A Value is one value of any type, NULL as the zero Value. A value of an
// Array, a Map, or a Struct holds its elements, its entries, or the values
// of its fields. A Value does not hold its Type: a Value of DECIMAL has no
// scale, and a Value of a Struct has no names of its fields. The column or
// the expression that holds the value has the type. A value of a REF is the
// value of the primary key of the row that it names: a Value of the kind of
// the key, as ValueType gives it.
//
// Equal compares two values for identity, so that NULL equals NULL. Compare
// orders the values of the kinds that a key can hold, in the order of the
// encodings of the keys.
//
// Neither a Type nor a Value has a method that writes a Value as text, so
// that a value of the data does not reach the text of an error or a log
// line through fmt.
package types

import "fmt"

// Kind is a type without its arguments and without Nullable. The zero Kind
// is no type: the type of NULL written alone, or a part of the type of a
// parameter that its value does not give.
type Kind uint8

// The kinds.
const (
	Int64 Kind = iota + 1
	String
	Bool
	Uint64
	Float64
	Decimal
	Bytes
	UUID
	Timestamp
	Date
	Interval
	JSON
	Array
	Struct
	Map
	Ref
	Nominal
)

// kindNames holds the name in SQL of each kind.
var kindNames = [...]string{
	Int64:     "INT64",
	String:    "STRING",
	Bool:      "BOOL",
	Uint64:    "UINT64",
	Float64:   "FLOAT64",
	Decimal:   "DECIMAL",
	Bytes:     "BYTES",
	UUID:      "UUID",
	Timestamp: "TIMESTAMP",
	Date:      "DATE",
	Interval:  "INTERVAL",
	JSON:      "JSON",
	Array:     "Array",
	Struct:    "Struct",
	Map:       "Map",
	Ref:       "REF",
	Nominal:   "NOMINAL",
}

// String returns the name of the kind in SQL, such as "INT64" or "Array".
func (k Kind) String() string {
	if k.Valid() {
		return kindNames[k]
	}
	return fmt.Sprintf("Kind(%d)", uint8(k))
}

// Valid reports whether k is one of the kinds.
func (k Kind) Valid() bool { return k >= Int64 && k <= Nominal }

// Ordered reports whether the values of the kind k have an order: whether
// the operators < and > take them, and a primary key and the key of a Map
// can have the kind. Every kind but JSON, Array, Struct, Map, and REF has
// one. A REF names a row, and a row has no order of its own.
func (k Kind) Ordered() bool { return k.Valid() && (k < JSON || k == Nominal) }

// Composite reports whether a value of the kind k holds other values: an
// Array, a Struct, or a Map.
func (k Kind) Composite() bool { return k == Array || k == Struct || k == Map }
