package colpart

import (
	"crypto/sha256"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

// Snapshot is the set of the .cpart files of a shard at one point of its
// state. The files of a Snapshot stay on the disk until Close, also when the
// shard replaces or deletes them.
type Snapshot interface {
	// TableProjection returns the .cpart files of the table tableID.
	TableProjection(tableID ids.ObjectID) TableProjection
	// Close releases the files.
	Close()
}

// State is the columnar projection of the state of a shard at one point: the
// .cpart files of each table that is not SHARED, and the watermark and the
// marks of each tenant of such a table. The keys of the watermarks and the
// marks are local to the replica, so a read of them is no read of a
// transaction.
type State interface {
	// TableProjection returns the .cpart files of the table tableID.
	TableProjection(tableID ids.ObjectID) TableProjection
	// ColumnarWatermark returns the watermark of the tenant tn of the table
	// tableID: the zero watermark when the state has none.
	ColumnarWatermark(tableID ids.ObjectID, tn keyspace.Tenant) (*internalv1.ColumnarWatermark, error)
	// ColumnarMarks returns the marked rows of the tenant tn of the table
	// tableID.
	ColumnarMarks(tableID ids.ObjectID, tn keyspace.Tenant) (*bitmap.RoaringBitmap, error)
}

// TableProjection is the .cpart files of one table in a Snapshot.
type TableProjection interface {
	// Parts returns the files, in increasing order of the tenant part and
	// the Row ID of their first row. The caller does not change the slice.
	Parts() []PartView
}

// PartView is one .cpart file.
type PartView interface {
	// Hash returns the SHA-256 digest of the file.
	Hash() [sha256.Size]byte
	// RowGroups returns the number of Row Groups of the file.
	RowGroups() int
	// Tenants returns the rows of each tenant in the Row Group rg, in
	// increasing order of the tenant part. The caller does not change the
	// slice.
	Tenants(rg int) []TenantSpan
	// ZoneMap returns the range of the values of the column colID in the
	// Row Group rg. ok is false when the file has no values of the column.
	ZoneMap(rg int, colID ids.ColumnID) (zm ZoneMap, ok bool)
	// RowGroup opens the Row Group rg for a read.
	RowGroup(rg int) (RowGroupReader, error)
}

// TenantSpan is the rows of one tenant in a Row Group: the rows from
// StartRow to StartRow+RowCount-1, with the Row IDs from MinRowID to
// MaxRowID in increasing order.
type TenantSpan struct {
	// EncTenant is the tenant part of the keys of the rows. It is empty for
	// a table with no tenant column.
	EncTenant []byte
	StartRow  uint32
	RowCount  uint32
	MinRowID  ids.RowID
	MaxRowID  ids.RowID
}

// ZoneMap is the range of the values of one column in a Row Group. Min and
// Max are encoded so that bytes.Compare orders them as the values, as
// Int64Bound and the other Bound functions encode them. A long value is cut,
// and the cut Min and Max still hold every value between them.
type ZoneMap struct {
	// MinMax is the range of the values that are not NULL. It holds none
	// when each value of the column is NULL. A STRING value that the
	// projection does not hold still counts in it.
	MinMax opt.Val[ZoneRange]
	// NullCount is the number of rows whose value is NULL.
	NullCount uint32
	// OversizedCount is the number of rows whose STRING value the
	// projection does not hold.
	OversizedCount uint32
}

// ZoneRange is the lowest value Min and the highest value Max of a column
// in a Row Group, encoded as ZoneMap says.
type ZoneRange struct {
	Min, Max []byte
}

// RowGroupReader reads the rows of one Row Group.
type RowGroupReader interface {
	// Rows returns the number of rows of the Row Group.
	Rows() int
	// Read resets dst, and fills it with n rows from the row start, with
	// the system values sys of each row, and with the values of the columns
	// cols. n is at most MaxBatchRows. The slices of dst of the system
	// values that sys does not name stay empty. A column of cols that the
	// file has no values of gets a Vec of KindInvalid: the caller knows the
	// value of a column that was added after the file was written.
	Read(dst *ColBatch, start, n int, cols []ids.ColumnID, sys Sys) error
}

// Sys is a set of the system values of the rows of a batch: the values of
// a row that are not the value of a column.
type Sys uint8

const (
	// SysRowIDs fills RowIDs.
	SysRowIDs Sys = 1 << iota
	// SysPKs fills PKs.
	SysPKs
	// SysKVBytes fills KVBytes.
	SysKVBytes
	// SysAll fills each system value.
	SysAll = SysRowIDs | SysPKs | SysKVBytes
)
