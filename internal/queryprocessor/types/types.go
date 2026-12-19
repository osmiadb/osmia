// Package types holds the types of SQL and their values.
//
// A Type is the type of a column, of an expression, or of a parameter. Its
// Kind is one of the kinds below. DECIMAL has a precision and a scale,
// Array the type of its elements, Map the types of its keys and its values,
// Struct its fields, and Nominal a nominal scalar type over a built-in
// ordered scalar type. Nullable is a flag of a Type:
// Nullable(T) is T with the flag.
//
// Each Kind before Nominal is one type of the generated list of the types of
// SQL, and the compiler fails when the two have a different number of
// types. The list gives what each such kind can do, and the groups of the
// kinds, such as IsNumeric, put each such kind in one group.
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
// the expression that holds the value has the type. A value of a Nominal
// type is a value of its underlying scalar type, as ValueType gives it.
//
// Equal compares two values for identity, so that NULL equals NULL. Compare
// orders the values of the kinds that a key can hold, in the order of the
// encodings of the keys.
//
// Neither a Type nor a Value has a method that writes a Value as text, so
// that a value of the data does not reach the text of an error or a log
// line through fmt.
//
// JSONValue takes a jsonvalue.Doc, which only the functions of package
// jsonvalue make, so each JSON value holds a valid document in its text
// form.
// The error types of the packages of values (decimal, numeric, jsonvalue,
// and uuidvalue) are each a ReasonError, whose message they build with
// dberr.Sprintf, and ValueError turns one into an error of the DB.
//
// # Names for errors and logs
//
// Type, Kind, ValidName, and namePrefix implement dberr.Named. Type is
// immutable after construction: Fields returns a clone of the field slice,
// StructOf checks every field name with CheckName, and NominalOf checks
// NominalTarget.Schema (when non-empty) and NominalTarget.Name with CheckName.
// Kind is a uint8 enum whose IdentName returns only constant type names.
// ValidName is constructed only by ParseName and ParseOutputName, whose
// callers tools/msgcheck restricts to name-validating packages and tests.
// namePrefix is an unexported struct constructed only inside checkName,
// holding at most NameMaxBytes bytes of valid UTF-8 from the start of a
// rejected name.
package types

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
)

// Kind is a type without its arguments and without Nullable. The zero Kind
// is no type: the type of NULL written alone, or a part of the type of a
// parameter that its value does not give.
type Kind uint8

// IdentName returns the name of k for errors and logs.
func (k Kind) IdentName() string { return k.String() }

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
	Nominal
)

// Every kind before Nominal is a type of the list of the types of SQL.
var _ [sqltypes.Count]struct{} = [Nominal - 1]struct{}{}

// builtin is what a kind of a type of the list of the types of SQL is.
// exhaustruct fails on a literal of it that does not set every field.
//
//exhaustruct:enforce
type builtin struct {
	kind  Kind
	group group
}

// group is a set of kinds whose values are alike. Each kind of a type of the
// list is in one group. Nominal and a value that is not a kind are in
// groupNone.
type group uint8

// The groups.
const (
	groupNone group = iota
	groupBool
	groupInteger
	groupFraction
	groupText
	groupUUID
	groupTemporal
	groupJSON
	groupComposite
)

// builtins holds the kind and the group of each type of the list of the
// types of SQL.
var builtins = sqltypes.NewTable(sqltypes.Cases[builtin]{
	Bool:      builtin{kind: Bool, group: groupBool},
	Int64:     builtin{kind: Int64, group: groupInteger},
	Uint64:    builtin{kind: Uint64, group: groupInteger},
	Decimal:   builtin{kind: Decimal, group: groupFraction},
	Float64:   builtin{kind: Float64, group: groupFraction},
	String:    builtin{kind: String, group: groupText},
	Bytes:     builtin{kind: Bytes, group: groupText},
	Uuid:      builtin{kind: UUID, group: groupUUID},
	Timestamp: builtin{kind: Timestamp, group: groupTemporal},
	Date:      builtin{kind: Date, group: groupTemporal},
	Interval:  builtin{kind: Interval, group: groupTemporal},
	Json:      builtin{kind: JSON, group: groupJSON},
	Array:     builtin{kind: Array, group: groupComposite},
	Struct:    builtin{kind: Struct, group: groupComposite},
	Map:       builtin{kind: Map, group: groupComposite},
})

// sqlTypes holds the type of the list of the types of SQL of each kind
// before Nominal.
var sqlTypes = func() (a [Nominal]sqltypes.Type) {
	for _, t := range sqltypes.All() {
		a[KindOf(t)] = t
	}
	return a
}()

// KindOf returns the kind of the type t of the list of the types of SQL, or
// the zero Kind for the zero sqltypes.Type.
func KindOf(t sqltypes.Type) Kind { return builtins.Get(t).kind }

// SQLType returns the type of the list of the types of SQL that has the kind
// k. The second result is false for Nominal, whose types the list does not
// have, and for a value that is not a kind.
func (k Kind) SQLType() (sqltypes.Type, bool) {
	if !k.Valid() || k == Nominal {
		return sqltypes.Type{}, false
	}
	return sqlTypes[k], true
}

// group returns the group of the kind k.
func (k Kind) group() group {
	t, ok := k.SQLType()
	if !ok {
		return groupNone
	}
	return builtins.Get(t).group
}

// String returns the name of the kind in SQL, such as "INT64" or "Array".
func (k Kind) String() string {
	if k == Nominal {
		return "NOMINAL"
	}
	if t, ok := k.SQLType(); ok {
		return t.Name()
	}
	return fmt.Sprintf("Kind(%d)", uint8(k))
}

// Valid reports whether k is one of the kinds.
func (k Kind) Valid() bool { return k >= Int64 && k <= Nominal }

// Ordered reports whether the values of the kind k have an order: whether
// the operators < and > take them, and a primary key and the key of a Map
// can have the kind. Every kind but JSON, Array, Struct, and Map has one.
func (k Kind) Ordered() bool {
	t, ok := k.SQLType()
	return k == Nominal || ok && t.Order()
}

// The methods below put each kind of a type of the list of the types of SQL
// in one group. Nominal is in none of them: the kind of its underlying type
// gives the group of its values.

// IsComposite reports whether a value of the kind k holds other values: an
// Array, a Struct, or a Map.
func (k Kind) IsComposite() bool { return k.group() == groupComposite }

// IsNumeric reports whether the kind k is a number: INT64, UINT64, DECIMAL,
// or FLOAT64.
func (k Kind) IsNumeric() bool {
	g := k.group()
	return g == groupInteger || g == groupFraction
}

// IsInteger reports whether the kind k is an integer: INT64 or UINT64.
func (k Kind) IsInteger() bool { return k.group() == groupInteger }

// IsTextOrBytes reports whether the kind k is STRING or BYTES.
func (k Kind) IsTextOrBytes() bool { return k.group() == groupText }

// IsTemporal reports whether the kind k is a time or a length of time:
// TIMESTAMP, DATE, or INTERVAL.
func (k Kind) IsTemporal() bool { return k.group() == groupTemporal }
