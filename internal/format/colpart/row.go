package colpart

import "github.com/osmiadb/osmia/internal/format/ids"

// Column is a user column of a .cpart file.
type Column struct {
	// ID is the column ID: it does not change for the life of the column.
	ID uint64
	// Kind is the layout of the values of the column.
	Kind Kind
	// Scale is the scale of the values of a DECIMAL column. A writer puts
	// it in each chunk of the column. A header does not hold it.
	Scale uint8
}

// Row is a row that a build of .cpart files writes.
type Row struct {
	// EncTenant is the tenant part of the key of the row. It is empty for a
	// table with no tenant column.
	EncTenant []byte
	// RowID is the Row ID of the row: at least 1.
	RowID ids.RowID
	// PK is the encoded primary key of the row: the bytes of its key after
	// the tenant part.
	PK []byte
	// KVBytes is the size of the row in the working memory of a statement
	// that holds it: the larger of the bytes of its key and its value in the
	// KV Store and the sizes of all its values.
	KVBytes uint32
	// Values holds the value of each column of the build, in its order.
	Values []Value
}

// Value is the value of a column in a Row. The field of the Kind of the
// column holds it, unless Null is true.
type Value struct {
	Null    bool
	Bool    bool
	Int64   int64
	Uint64  uint64
	Float64 float64
	Decimal Decimal128
	Bytes16 [16]byte
	// String holds a STRING value (or its leading ZoneStringBoundBytes prefix
	// when Oversized is true). A value longer than the projection holds is
	// oversized: the file marks its row, and keeps only its bounds in the
	// ZoneMap.
	String []byte
	// Oversized marks a STRING value known to exceed MaxStringBytes without
	// loading the full payload (for example from an external row_cell mark).
	Oversized bool
}
