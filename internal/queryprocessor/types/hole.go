package types

// holeKind marks a Value slot left undecoded because its column was outside
// codec.Need (in osmiatest builds) or carries an unloaded external cell mark
// (in every build). Stored as uint8 so SQL Kind switches stay exhaustive over
// actual SQL type kinds; carries ValueMemorySize in i.
const holeKind uint8 = 255

// HoleValue returns a hole Value carrying memSize bytes for account.ValueMemorySize.
// Every other exported operation on Value panics when given a hole.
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
	return int(v.i), true
}

func (v Value) rejectHole() {
	if uint8(v.kind) == holeKind {
		panic("types: read of a hole Value omitted from codec.Need")
	}
}
