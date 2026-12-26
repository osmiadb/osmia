package types

import (
	"errors"
	"fmt"
	"hash/maphash"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
)

// Equal reports whether a and b are the same value: both NULL, or values of
// the same kind that the operator = finds equal. The elements, the fields,
// and the entries of composite values are equal in their order, and their
// NULLs are equal, as GROUP BY and DISTINCT take them. Two JSON values are
// equal when their content is, so 1 and 1.0 are equal. Two values that
// name rows are not equal when both have a tenant ID, and the IDs differ.
func Equal(a, b Value) bool { return equal(a, b, false) }

// Identical reports whether a and b are equal, as Equal says, and have the
// same tenant ID, or both none: a value without a tenant ID is not
// identical to a value with one. A set of the distinct values of a column
// holds both, so that the set does not depend on the order of its values.
func Identical(a, b Value) bool { return equal(a, b, true) }

// equal reports whether a and b are equal, as Equal says, or as Identical
// says when strict is true.
func equal(a, b Value, strict bool) bool {
	a.rejectHole()
	b.rejectHole()
	if a.kind != b.kind {
		return false
	}
	switch a.kind {
	case JSON:
		return jsonvalue.Equal(a.s, b.s)
	case Array, Struct, Map:
		if len(a.elems) != len(b.elems) {
			return false
		}
		for i := range a.elems {
			if !equal(a.elems[i], b.elems[i], strict) {
				return false
			}
		}
		return true
	case Bool, Int64, Uint64, Decimal, Float64, String, Bytes, UUID,
		Timestamp, Date, Interval, Nominal:
	}
	// Each scalar value has one representation: a DECIMAL has no zeros at
	// the end of its coefficient, and a FLOAT64 is not -0.0.
	return a.scale == b.scale && a.i == b.i && a.j == b.j && a.s == b.s
}

// SameStoredValue reports whether a and b hold the same canonical stored
// value observable by a query: both NULL, or values of the same kind whose
// stored forms match. Non-JSON scalars match Equal, JSON compares canonical
// normalized text byte-for-byte (so 1 and 1.0, or -0 and 0, differ while
// reordered object keys match), and Array, Struct, and Map compare their
// elements, fields, and entries recursively.
func SameStoredValue(a, b Value) bool {
	a.rejectHole()
	b.rejectHole()
	if a.kind != b.kind {
		return false
	}
	switch a.kind {
	case JSON:
		return a.s == b.s
	case Array, Struct, Map:
		if len(a.elems) != len(b.elems) {
			return false
		}
		for i := range a.elems {
			if !SameStoredValue(a.elems[i], b.elems[i]) {
				return false
			}
		}
		return true
	case Bool, Int64, Uint64, Decimal, Float64, String, Bytes, UUID,
		Timestamp, Date, Interval, Nominal:
	}
	// Each scalar value has one representation: a DECIMAL has no zeros at
	// the end of its coefficient, and a FLOAT64 is not -0.0.
	return a.scale == b.scale && a.i == b.i && a.j == b.j && a.s == b.s
}

// WriteHash writes v to h, so that two values that Equal finds equal write
// the same bytes, and a lookup can compare a value only with the values of
// its hash. A JSON value writes its content as jsonvalue.WriteHash does:
// two equal JSON values can have different texts, such as 1 and 1.0.
func WriteHash(h *maphash.Hash, v Value) {
	v.rejectHole()
	_ = h.WriteByte(byte(v.kind))
	switch v.kind {
	case JSON:
		jsonvalue.WriteHash(h, v.s)
		return
	case Array, Struct, Map:
		maphash.WriteComparable(h, len(v.elems))
		for _, e := range v.elems {
			WriteHash(h, e)
		}
		return
	case Bool, Int64, Uint64, Decimal, Float64, String, Bytes, UUID,
		Timestamp, Date, Interval, Nominal:
	}
	maphash.WriteComparable(h, [2]uint64{v.i, v.j})
	_ = h.WriteByte(v.scale)
	_, _ = h.WriteString(v.s)
}

// Truth is a value of the three-valued logic of SQL: TRUE, FALSE, or
// UNKNOWN, the truth of a comparison with NULL.
type Truth uint8

// The values of the three-valued logic.
const (
	Unknown Truth = iota
	False
	True
)

// Eq returns the result of a = b in the three-valued logic. A NULL operand
// gives UNKNOWN, also NULL = NULL. Two JSON values are equal when their
// content is. Two Arrays of different lengths, and two Maps with different
// sets of keys, are FALSE. Otherwise an Array, a Struct, and a Map combine
// the results of their elements, fields, and values: FALSE when one is
// FALSE, else UNKNOWN when one is UNKNOWN, else TRUE. Two values that name
// rows are FALSE when both have a tenant ID, and the IDs differ. a and b
// have one kind, or one is NULL: Eq panics for two kinds.
func Eq(a, b Value) Truth {
	a.rejectHole()
	b.rejectHole()
	if a.IsNull() || b.IsNull() {
		return Unknown
	}
	if a.kind != b.kind {
		// Precondition: callers compare values of the same kind (or NULL).
		panic(fmt.Sprintf("types: Eq of a value of the kind %s and a value of the kind %s", a.kind, b.kind))
	}
	switch a.kind {
	case Array, Struct:
		if len(a.elems) != len(b.elems) {
			return False
		}
		return all(len(a.elems), func(i int) Truth { return Eq(a.elems[i], b.elems[i]) })
	case Map:
		if len(a.elems) != len(b.elems) {
			return False
		}
		// The entries are in the order of their keys, so two Maps with one
		// set of keys have each key at the same place.
		for i := 0; i < len(a.elems); i += 2 {
			if Compare(a.elems[i], b.elems[i]) != 0 {
				return False
			}
		}
		return all(len(a.elems)/2, func(i int) Truth { return Eq(a.elems[2*i+1], b.elems[2*i+1]) })
	case Bool, Int64, Uint64, Decimal, Float64, String, Bytes, UUID,
		Timestamp, Date, Interval, JSON, Nominal:
	}
	if Equal(a, b) {
		return True
	}
	return False
}

// all combines the results of n comparisons, part(0) to part(n-1), as AND
// does: FALSE when one is FALSE, else UNKNOWN when one is UNKNOWN, else
// TRUE.
func all(n int, part func(int) Truth) Truth {
	t := True
	for i := range n {
		switch part(i) {
		case False:
			return False
		case Unknown:
			t = Unknown
		case True:
		}
	}
	return t
}

// TypeOf returns the type that the value v of a parameter gives. The value
// gives no type for NULL, the elements of an empty Array, and the keys and
// the values of an empty Map: TypeOf has the zero Kind there. A Struct
// value has no names of its fields, so the fields of its type have no
// names. A DECIMAL value gives DECIMAL(38, s), with the scale s of the
// value. The type of an Array is the type of its elements together: a part
// that one element does not give, another can.
//
// TypeOf fails with TYPE_MISMATCH when two elements of an Array, two keys or
// two values of a Map, have different types.
func TypeOf(v Value) (Type, error) {
	v.rejectHole()
	switch v.kind {
	case 0:
		return Type{}, nil
	case Decimal:
		return Type{kind: Decimal, precision: decimal.MaxDigits, scale: v.scale}, nil
	case Array:
		elem, err := joinAll(v.elems, 0, 1, dberr.Sprintf("the elements of the Array"))
		if err != nil {
			return Type{}, err
		}
		return Type{kind: Array, elem: &elem}, nil
	case Map:
		key, err := joinAll(v.elems, 0, 2, dberr.Sprintf("the keys of the Map"))
		if err != nil {
			return Type{}, err
		}
		value, err := joinAll(v.elems, 1, 2, dberr.Sprintf("the values of the Map"))
		if err != nil {
			return Type{}, err
		}
		return Type{kind: Map, key: &key, elem: &value}, nil
	case Struct:
		fields := make([]Field, len(v.elems))
		for i, f := range v.elems {
			t, err := TypeOf(f)
			if err != nil {
				return Type{}, err
			}
			fields[i] = Field{Type: t}
		}
		return Type{kind: Struct, fields: fields}, nil
	case Bool, Int64, Uint64, Float64, String, Bytes, UUID, Timestamp,
		Date, Interval, JSON, Nominal:
	}
	return Type{kind: v.kind}, nil
}

// joinAll returns the type of the values values[first], values[first+step],
// and so on together. what names them in the error.
func joinAll(values []Value, first, step int, what dberr.Msg) (Type, error) {
	var t Type
	for i := first; i < len(values); i += step {
		u, err := TypeOf(values[i])
		if err != nil {
			return Type{}, err
		}
		var ok bool
		if t, ok = join(t, u); !ok {
			return Type{}, dberr.NewMsg(reasons.TypeMismatch, dberr.Sprintf("%s have different types, such as %s and %s; they have one type", what, dberr.IdentOf(t), dberr.IdentOf(u)))
		}
	}
	return t, nil
}

// join returns the type of the values of the types a and b together, from
// TypeOf. ok is false when a value of a and a value of b cannot have one
// type.
func join(a, b Type) (Type, bool) {
	switch {
	case a.kind == 0:
		return b, true
	case b.kind == 0:
		return a, true
	case a.kind != b.kind:
		return Type{}, false
	}
	switch a.kind {
	case Decimal:
		a.scale = max(a.scale, b.scale)
	case Array:
		elem, ok := join(*a.elem, *b.elem)
		if !ok {
			return Type{}, false
		}
		a.elem = &elem
	case Map:
		key, ok := join(*a.key, *b.key)
		if !ok {
			return Type{}, false
		}
		value, ok := join(*a.elem, *b.elem)
		if !ok {
			return Type{}, false
		}
		a.key, a.elem = &key, &value
	case Struct:
		if len(a.fields) != len(b.fields) {
			return Type{}, false
		}
		fields := make([]Field, len(a.fields))
		for i := range fields {
			t, ok := join(a.fields[i].Type, b.fields[i].Type)
			if !ok {
				return Type{}, false
			}
			fields[i] = Field{Type: t}
		}
		a.fields = fields
	case Bool, Int64, Uint64, Float64, String, Bytes, UUID, Timestamp,
		Date, Interval, JSON, Nominal:
	}
	return a, true
}

// Check checks that v is a value of the type t. It fails with INVALID_VALUE
// when v is NULL and t does not allow NULL, or a part of v is NULL where t
// has no NULL: an element of an Array, a key or a value of a Map, a field of
// a Struct that does not allow NULL. It fails with VALUE_OUT_OF_RANGE when a
// DECIMAL does not fit the precision and the scale of its type. A caller
// that has another error for a NULL in place of v checks it first, such as
// NOT_NULL_VIOLATION for a column.
//
// The type of a value is the job of bind: Check fails with an error without
// a reason, a defect, when a part of v has another kind than t, a Struct
// has another number of fields, or a STRING is not valid UTF-8.
func (t Type) Check(v Value) error {
	v.rejectHole()
	if t.kind == Nominal {
		if t.elem == nil {
			if v.IsNull() {
				if t.nullable {
					return nil
				}
				return dberr.New(reasons.InvalidValue, "the value is NULL, and its type does not allow NULL")
			}
			return fmt.Errorf("the nominal type %s has no base type", t)
		}
		if err := t.ValueType().Check(v); err != nil {
			return err
		}
		return CheckTenantValue(t, v)
	}
	if v.IsNull() {
		if t.nullable {
			return nil
		}
		return dberr.New(reasons.InvalidValue, "the value is NULL, and its type does not allow NULL")
	}
	if v.kind != t.kind {
		return fmt.Errorf("the value is of the kind %s, and its type is %s", v.kind, t)
	}
	switch t.kind {
	case Decimal:
		if !v.AsDecimal().FitsIn(int(t.precision), int(t.scale)) {
			return dberr.NewMsg(reasons.ValueOutOfRange, dberr.Sprintf("the value does not fit %s: it has more than %d digits after the point, or more than %d digits before it", dberr.IdentOf(t), t.scale, t.precision-t.scale))
		}
	case String:
		if !utf8.ValidString(v.s) {
			return errors.New("the STRING value is not valid UTF-8")
		}
	case Array:
		for i, e := range v.elems {
			if e.IsNull() {
				return dberr.New(reasons.InvalidValue, fmt.Sprintf("the element %d of the Array is NULL; an Array has no NULL element", i+1))
			}
			if err := t.elem.Check(e); err != nil {
				return within(err, dberr.Sprintf("the element %d of the Array", i+1))
			}
		}
	case Map:
		for i := 0; i < len(v.elems); i += 2 {
			if err := t.key.Check(v.elems[i]); err != nil {
				return within(err, dberr.Sprintf("the key of the entry %d of the Map", i/2+1))
			}
			if err := t.elem.Check(v.elems[i+1]); err != nil {
				return within(err, dberr.Sprintf("the value of the entry %d of the Map", i/2+1))
			}
		}
	case Struct:
		if len(v.elems) != len(t.fields) {
			return fmt.Errorf("the Struct value has %d fields, and its type has %d", len(v.elems), len(t.fields))
		}
		for i, f := range t.fields {
			if err := f.Type.Check(v.elems[i]); err != nil {
				fn, _ := t.FieldName(i)
				return within(err, dberr.Sprintf("the field %s of the Struct", dberr.IdentOf(fn)))
			}
		}
	case Bool, Int64, Uint64, Float64, Bytes, UUID, Timestamp, Date, Interval, JSON, Nominal:
	}
	return nil
}

// within returns err, an error of a part of a value, with place, which
// names the part, in front of its message. It keeps the reason and the
// metadata of err.
func within(err error, place dberr.Msg) error {
	var e *dberr.Error
	if errors.As(err, &e) {
		return e.WithinMsg(place)
	}
	return fmt.Errorf("%s: %w", place, err)
}
