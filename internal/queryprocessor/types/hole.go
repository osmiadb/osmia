package types

import "math"

// ValueSlotBytes is the fixed in-memory size of one SQL value slot.
const ValueSlotBytes = 64

// ValueMemorySize returns the deterministic in-memory size of v: ValueSlotBytes
// plus byte-slice payload for STRING/BYTES/JSON, plus the recursive sizes of
// all elements, map entries, or struct fields (including NULL fields). A hole
// returns its carried memory size.
func ValueMemorySize(v Value) int {
	if size, ok := HoleMemorySize(v); ok {
		return size
	}
	n := ValueSlotBytes
	if v.IsNull() {
		return n
	}
	switch v.Kind() {
	case String:
		n += len(v.AsString())
	case Bytes:
		n += len(v.AsBytes())
	case JSON:
		n += len(v.AsJSON())
	case Array:
		for _, e := range v.Elems() {
			n += ValueMemorySize(e)
		}
		return n
	case Map:
		for i := range v.Entries() {
			k, e := v.Entry(i)
			n += ValueMemorySize(k) + ValueMemorySize(e)
		}
		return n
	case Struct:
		for _, f := range v.Fields() {
			n += ValueMemorySize(f)
		}
		return n
	case Bool, Int64, Uint64, Decimal, Float64,
		UUID, Timestamp, Date, Interval, Nominal:
	}
	return n
}

// holeKind marks a Value slot left undecoded because its column was outside
// codec.Need (in osmiatest builds) or carries an unloaded external cell mark
// (in every build). Stored as uint8 so SQL Kind switches stay exhaustive over
// actual SQL type kinds; carries ValueMemorySize in i.
const holeKind uint8 = 255

// HoleValue returns a hole Value carrying memSize bytes for ValueMemorySize.
// Every exported operation on Value other than HoleMemorySize and
// ValueMemorySize panics when given a hole.
func HoleValue(memSize int) Value {
	if memSize < 0 {
		panic("types: hole memory size is negative")
	}
	return Value{kind: Kind(holeKind), i: uint64(memSize)}
}

// HoleMemorySize returns the carried memory size and true when v is a hole,
// or (0, false) otherwise.
func HoleMemorySize(v Value) (int, bool) {
	if uint8(v.kind) != holeKind {
		return 0, false
	}
	// A hole shares i with the integer kinds, so the conversion checks its
	// bound.
	if v.i > math.MaxInt {
		panic("types: hole memory size overflows int")
	}
	return int(v.i), true
}

func (v Value) rejectHole() {
	if uint8(v.kind) == holeKind {
		panic("types: read of a hole Value omitted from codec.Need")
	}
}
