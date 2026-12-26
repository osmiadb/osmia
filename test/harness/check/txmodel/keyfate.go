package txmodel

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// keyFate classifies the expected removal behavior of one key kind mapped to
// package tablekey.
type keyFate interface {
	sealedKeyFate()
}

type rowDataFate struct {
	groupSpan  func(ids.ObjectID) keyspace.Span
	tenantSpan func(*catalog.Table, keyspace.Scope) ([]keyspace.Span, error)
}

func (rowDataFate) sealedKeyFate() {}

type counterFate struct {
	groupSpan  func(ids.ObjectID) keyspace.Span
	tenantSpan func(*catalog.Table, keyspace.Scope) ([]keyspace.Span, error)
}

func (counterFate) sealedKeyFate() {}

type shardOnlyFate struct{}

func (shardOnlyFate) sealedKeyFate() {}

type tableKeyFates struct{}

var _ tablekey.Kinds[keyFate] = tableKeyFates{}

func (tableKeyFates) TableRow() keyFate {
	return rowDataFate{
		groupSpan: tablekey.TableRowGroupSpan,
		tenantSpan: func(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			s, err := tablekey.TableRowSpan(t.ID, scope)
			if err != nil {
				return nil, err
			}
			return []keyspace.Span{s}, nil
		},
	}
}

func (tableKeyFates) IndexEntry() keyFate {
	return rowDataFate{
		groupSpan: tablekey.IndexEntryGroupSpan,
		tenantSpan: func(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error) {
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

func (tableKeyFates) UniqueEntry() keyFate {
	return rowDataFate{
		groupSpan: tablekey.UniqueEntryGroupSpan,
		tenantSpan: func(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error) {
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

func (tableKeyFates) AutoIncrement() keyFate {
	return counterFate{
		groupSpan: tablekey.AutoIncrementGroupSpan,
		tenantSpan: func(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error) {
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

func (tableKeyFates) ColumnarPart() keyFate { return shardOnlyFate{} }

func (tableKeyFates) ColumnarWatermark() keyFate { return shardOnlyFate{} }

func (tableKeyFates) RowIdCounter() keyFate {
	return counterFate{
		groupSpan: tablekey.RowIdCounterGroupSpan,
		tenantSpan: func(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			s, err := tablekey.RowIdCounterSpan(t.ID, scope)
			if err != nil {
				return nil, err
			}
			return []keyspace.Span{s}, nil
		},
	}
}

func (tableKeyFates) RowIdMap() keyFate {
	return rowDataFate{
		groupSpan: tablekey.RowIdMapGroupSpan,
		tenantSpan: func(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			s, err := tablekey.RowIdMapSpan(t.ID, scope)
			if err != nil {
				return nil, err
			}
			return []keyspace.Span{s}, nil
		},
	}
}

func (tableKeyFates) ColumnarMark() keyFate { return shardOnlyFate{} }

func truncateTableSpans(id catalog.ObjectID) []keyspace.Span {
	var spans []keyspace.Span
	for _, entry := range tablekey.KindValues(tableKeyFates{}) {
		switch f := entry.Value.(type) {
		case rowDataFate:
			spans = append(spans, f.groupSpan(id))
		case counterFate, shardOnlyFate:
		}
	}
	return spans
}

func dropTableSpans(id catalog.ObjectID) []keyspace.Span {
	spans := truncateTableSpans(id)
	for _, entry := range tablekey.KindValues(tableKeyFates{}) {
		switch f := entry.Value.(type) {
		case counterFate:
			spans = append(spans, f.groupSpan(id))
		case rowDataFate, shardOnlyFate:
		}
	}
	return spans
}

func tenantRowSpans(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error) {
	var spans []keyspace.Span
	for _, entry := range tablekey.KindValues(tableKeyFates{}) {
		switch f := entry.Value.(type) {
		case rowDataFate:
			part, err := f.tenantSpan(t, scope)
			if err != nil {
				return nil, err
			}
			spans = append(spans, part...)
		case counterFate, shardOnlyFate:
		}
	}
	return spans, nil
}

func tenantCounterSpans(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error) {
	var spans []keyspace.Span
	for _, entry := range tablekey.KindValues(tableKeyFates{}) {
		switch f := entry.Value.(type) {
		case counterFate:
			part, err := f.tenantSpan(t, scope)
			if err != nil {
				return nil, err
			}
			spans = append(spans, part...)
		case rowDataFate, shardOnlyFate:
		}
	}
	return spans, nil
}
