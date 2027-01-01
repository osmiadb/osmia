// Package access scans tables, primary keys, unique constraints, single-column
// bitmap indexes, cross-link predicates, chunked key-set scans (ScanChunk),
// and Stream/Queue/Consumer events and DLQs.
//
// Pure stateless row, key, event-TLV, origin-default, bitmap-spec, and counter
// codecs live in queryprocessor/access/codec. Read-source interfaces and sealed
// unions live in queryprocessor/access/source. Columnar .cpart scan merging
// and tenant enumeration live in queryprocessor/access/colscan. Transactional
// table row mutations and constraint enforcement live in
// queryprocessor/access/rowwrite.
package access

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

// PreconditionRecorder records commit preconditions without granting full row
// write access.
type PreconditionRecorder interface {
	Require(p txn.Precondition)
}

// Reader is a transactional read view combining uncommitted-write overlay
// reads with OCC read-set recording. A Reader has no method that writes.
type Reader interface {
	source.OverlayReader
	source.OCCRecorder
	// Get returns the value at key and records the point read under src.
	Get(src catalog.ReadSource, key []byte) (value []byte, found bool, err error)
	// Scan calls fn with each key in [lower, upper) and records the range read
	// under src.
	Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error
	// ScanReverse calls fn with each key in [lower, upper) in reverse order
	// and records the range read under src.
	ScanReverse(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error
}

var (
	_ PreconditionRecorder = (*txn.Tx)(nil)
	_ Reader               = (*txn.Tx)(nil)
)
