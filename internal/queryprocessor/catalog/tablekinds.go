package catalog

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// tableKeySpec classifies one key kind mapped to package tablekey into its
// table lifecycle role and span builders.
type tableKeySpec interface {
	sealedTableKeySpec()
}

type rowDataSpec struct {
	primary    bool
	groupSpan  func(ids.ObjectID) keyspace.Span
	tenantSpan func(*Table, keyspace.Scope) ([]keyspace.Span, error)
}

func (rowDataSpec) sealedTableKeySpec() {}

type counterSpec struct {
	groupSpan  func(ids.ObjectID) keyspace.Span
	tenantSpan func(*Table, keyspace.Scope) ([]keyspace.Span, error)
}

func (counterSpec) sealedTableKeySpec() {}

type columnarSpec struct{}

func (columnarSpec) sealedTableKeySpec() {}

type tableKinds struct{}

var _ tablekey.Kinds[tableKeySpec] = tableKinds{}

func (tableKinds) TableRow() tableKeySpec {
	return rowDataSpec{
		primary:   true,
		groupSpan: tablekey.TableRowGroupSpan,
		tenantSpan: func(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			s, err := tablekey.TableRowSpan(t.ID, scope)
			if err != nil {
				return nil, err
			}
			return []keyspace.Span{s}, nil
		},
	}
}

func (tableKinds) IndexEntry() tableKeySpec {
	return rowDataSpec{
		groupSpan: tablekey.IndexEntryGroupSpan,
		tenantSpan: func(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			spans := make([]keyspace.Span, 0, len(t.Indexes))
			for _, ix := range t.Indexes {
				s, err := tablekey.IndexEntrySpan(t.ID, ix.ID, scope)
				if err != nil {
					return nil, err
				}
				spans = append(spans, s)
			}
			return spans, nil
		},
	}
}

func (tableKinds) UniqueEntry() tableKeySpec {
	return rowDataSpec{
		groupSpan: tablekey.UniqueEntryGroupSpan,
		tenantSpan: func(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			spans := make([]keyspace.Span, 0, len(t.Uniques))
			for _, u := range t.Uniques {
				s, err := tablekey.UniqueEntrySpan(t.ID, u.ID, scope)
				if err != nil {
					return nil, err
				}
				spans = append(spans, s)
			}
			return spans, nil
		},
	}
}

func (tableKinds) AutoIncrement() tableKeySpec {
	return counterSpec{
		groupSpan: tablekey.AutoIncrementGroupSpan,
		tenantSpan: func(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			var spans []keyspace.Span
			for _, c := range t.Columns {
				if !c.AutoIncrement {
					continue
				}
				s, err := tablekey.AutoIncrementSpan(t.ID, c.ID, scope)
				if err != nil {
					return nil, err
				}
				spans = append(spans, s)
			}
			return spans, nil
		},
	}
}

func (tableKinds) ColumnarPart() tableKeySpec { return columnarSpec{} }

func (tableKinds) ColumnarWatermark() tableKeySpec { return columnarSpec{} }

func (tableKinds) RowIdCounter() tableKeySpec {
	return counterSpec{
		groupSpan: tablekey.RowIdCounterGroupSpan,
		tenantSpan: func(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			s, err := tablekey.RowIdCounterSpan(t.ID, scope)
			if err != nil {
				return nil, err
			}
			return []keyspace.Span{s}, nil
		},
	}
}

func (tableKinds) RowIdMap() tableKeySpec {
	return rowDataSpec{
		groupSpan: tablekey.RowIdMapGroupSpan,
		tenantSpan: func(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			s, err := tablekey.RowIdMapSpan(t.ID, scope)
			if err != nil {
				return nil, err
			}
			return []keyspace.Span{s}, nil
		},
	}
}

func (tableKinds) ColumnarMark() tableKeySpec { return columnarSpec{} }

func rowDataGroupSpans(id ObjectID, includePrimary bool) []keyspace.Span {
	var spans []keyspace.Span
	for _, entry := range tablekey.KindValues(tableKinds{}) {
		switch s := entry.Value.(type) {
		case rowDataSpec:
			if includePrimary || !s.primary {
				spans = append(spans, s.groupSpan(id))
			}
		case counterSpec, columnarSpec:
		}
	}
	return spans
}

func counterGroupSpans(id ObjectID) []keyspace.Span {
	var spans []keyspace.Span
	for _, entry := range tablekey.KindValues(tableKinds{}) {
		switch s := entry.Value.(type) {
		case counterSpec:
			spans = append(spans, s.groupSpan(id))
		case rowDataSpec, columnarSpec:
		}
	}
	return spans
}

// SharedSpans returns the row-data key spans of table id held by the
// projection of SHARED tables: rows, index entries, unique entries, and row ID
// map entries, in key-list order.
func SharedSpans(id ObjectID) []keyspace.Span {
	return rowDataGroupSpans(id, true)
}

// SecondaryRowSpans returns the non-row row-data key spans of table id: index
// entries, unique entries, and row ID map entries, in key-list order.
func SecondaryRowSpans(id ObjectID) []keyspace.Span {
	return rowDataGroupSpans(id, false)
}

// TenantRowSpans returns the row-data key spans of table t in scope: rows,
// index entries, unique entries, and row ID map entries, in key-list order.
func TenantRowSpans(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
	var spans []keyspace.Span
	for _, entry := range tablekey.KindValues(tableKinds{}) {
		switch s := entry.Value.(type) {
		case rowDataSpec:
			part, err := s.tenantSpan(t, scope)
			if err != nil {
				return nil, err
			}
			spans = append(spans, part...)
		case counterSpec, columnarSpec:
		}
	}
	return spans, nil
}

// TenantCounterSpans returns the counter key spans of table t in scope:
// AUTO_INCREMENT column counters and the row ID counter, in key-list order.
func TenantCounterSpans(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
	var spans []keyspace.Span
	for _, entry := range tablekey.KindValues(tableKinds{}) {
		switch s := entry.Value.(type) {
		case counterSpec:
			part, err := s.tenantSpan(t, scope)
			if err != nil {
				return nil, err
			}
			spans = append(spans, part...)
		case rowDataSpec, columnarSpec:
		}
	}
	return spans, nil
}

// IsRowDataKind reports whether k is a table row-data key kind included in
// TRUNCATE TABLE, SHARED projection, and row-data size accounting.
func IsRowDataKind(k keys.Kind) bool {
	spec, ok := tablekey.MatchKind(k, tableKinds{})
	if !ok {
		return false
	}
	switch spec.(type) {
	case rowDataSpec:
		return true
	case counterSpec, columnarSpec:
		return false
	}
	return false
}

// IsCounterKind reports whether k is a table counter key kind preserved by
// TRUNCATE TABLE and removed by DROP TABLE and PURGE TENANT.
func IsCounterKind(k keys.Kind) bool {
	spec, ok := tablekey.MatchKind(k, tableKinds{})
	if !ok {
		return false
	}
	switch spec.(type) {
	case counterSpec:
		return true
	case rowDataSpec, columnarSpec:
		return false
	}
	return false
}
