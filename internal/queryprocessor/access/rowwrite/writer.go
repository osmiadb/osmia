package rowwrite

import (
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TableWriter is the narrow write-side transaction contract through which row
// mutations read conflict-checked keys and write table rows, unique constraint
// entries, row IDs, and forward bitmap chunks.
type TableWriter interface {
	// Get returns the value at key and records the point read under src.
	Get(src catalog.ReadSource, key []byte) (value []byte, found bool, err error)
	// Lookup returns the value at key without recording a read.
	Lookup(key []byte) (value []byte, found bool, err error)
	// RecordReadKey records the point read of key under src without reading
	// its value.
	RecordReadKey(src catalog.ReadSource, key []byte) error
	// Scan calls fn with each key in [lower, upper) and records the range read
	// under src.
	Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error
	// Put writes value at key.
	Put(key, value []byte) error
	// Delete removes key.
	Delete(key []byte) error
	// PutRow writes a table row associated with rows for catalog-change rebuild.
	PutRow(key, value []byte, rows txn.Rows) error
	// DeleteRow removes a table row associated with rows for catalog-change rebuild.
	DeleteRow(key []byte, rows txn.Rows) error
	// DeleteRange removes every key in [lower, upper), or [lower, ∞) when upper
	// is None.
	DeleteRange(lower []byte, upper opt.Val[[]byte]) error
	// SetBitmapBit buffers setting bit offset (0..4095) in the forward bitmap
	// chunk at chunkKey.
	SetBitmapBit(chunkKey []byte, offset uint16) error
	// ClearBitmapBit buffers clearing bit offset (0..4095) in the forward bitmap
	// chunk at chunkKey.
	ClearBitmapBit(chunkKey []byte, offset uint16) error
	// TakeRowID allocates the next monotonic row ID for tableID and ten.
	TakeRowID(tableID catalog.ObjectID, ten keyspace.Tenant) (uint64, error)
	// Wrote reports whether the transaction wrote key.
	Wrote(key []byte) bool
	// Require adds a commit precondition.
	Require(p txn.Precondition)
	// Truncated records that a statement truncated def for ten (or all tenants
	// when ten is zero).
	Truncated(def *catalog.Table, ten tenant.Key)
	// HasTruncated reports whether a statement truncated id for ten without
	// writing a row since.
	HasTruncated(id catalog.ObjectID, ten tenant.Key) bool
}

var _ TableWriter = (*txn.Tx)(nil)
