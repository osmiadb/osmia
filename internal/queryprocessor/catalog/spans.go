package catalog

import (
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
)

// RowSpan returns the span of the keys of the rows of the table id, of every
// tenant.
func RowSpan(id ObjectID) keyspace.Span { return tablekey.TableRowGroupSpan(id) }

// TableSpans returns the spans that hold every key of the table id: the
// rows, the index entries, the unique entries, the row ID map, the counters of
// the AUTO_INCREMENT columns, and the row ID counter, in that order. They hold
// no key of another table, and the keys of every tenant.
func TableSpans(id ObjectID) []keyspace.Span {
	dropOnly := eachKind(func(s tableKeySpec) []keyspace.Span { return s.dropOnlySpans(id) })
	return append(TruncateSpans(id), dropOnly...)
}

// TruncateSpans returns the spans of the rows, the index entries, the unique
// entries, and the row ID map of the table id, of every tenant, in that order.
// It excludes auto_increment and row_id_counter so TRUNCATE preserves counters.
func TruncateSpans(id ObjectID) []keyspace.Span {
	return eachKind(func(s tableKeySpec) []keyspace.Span { return s.truncateSpans(id) })
}

// DroppedSpans returns the spans of the keys of the table that the change
// of its definition from old to def takes away, of every tenant: the
// entries of each index, of each key of a REF column, and of each unique
// constraint that def does not have, the counters of each AUTO_INCREMENT
// column that def does not have, and the row ID map when def has no row IDs
// left (the last index of a SHARED table goes). A SHARED table retains its
// row ID counter until DROP TABLE so row IDs are never reused if an index is
// added again. A table that is not SHARED keeps its row IDs without an index.
// The spans are in that order, each in the order of the IDs.
//
// The DDL that changes the definition deletes these spans, and so does a
// Data Shard that catches up with the catalog by the difference of two
// catalogs, so both remove the same keys.
func DroppedSpans(old, def *Table) ([]keyspace.Span, error) {
	return eachKindErr(func(s tableKeySpec) ([]keyspace.Span, error) { return s.droppedSpans(old, def) })
}
