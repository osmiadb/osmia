package txmodel

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// keyFate is the expected removal behavior of one key kind mapped to package
// tablekey. Each method is the answer of the kind to one question, so a kind
// does not compile until it answers every question.
type keyFate interface {
	sealedKeyFate()

	// truncateSpans returns the spans that TRUNCATE TABLE and DROP TABLE
	// remove from the table id.
	truncateSpans(id catalog.ObjectID) []keyspace.Span
	// dropOnlySpans returns the spans that DROP TABLE removes from the table
	// id and TRUNCATE TABLE keeps.
	dropOnlySpans(id catalog.ObjectID) []keyspace.Span
	// tenantRowSpans returns the spans that TRUNCATE TABLE and PURGE TENANT
	// remove from t in scope.
	tenantRowSpans(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error)
	// tenantCounterSpans returns the spans that PURGE TENANT removes from t in
	// scope and TRUNCATE TABLE keeps.
	tenantCounterSpans(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error)
	// projected reports whether the projection of the SHARED tables holds the
	// keys of the kind for a SHARED table.
	projected() bool
}

type rowDataFate struct {
	groupSpan  func(ids.ObjectID) keyspace.Span
	tenantSpan func(*catalog.Table, keyspace.Scope) ([]keyspace.Span, error)
}

func (rowDataFate) sealedKeyFate() {}

func (f rowDataFate) truncateSpans(id catalog.ObjectID) []keyspace.Span {
	return []keyspace.Span{f.groupSpan(id)}
}

func (rowDataFate) dropOnlySpans(catalog.ObjectID) []keyspace.Span { return nil }

func (f rowDataFate) tenantRowSpans(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error) {
	return f.tenantSpan(t, scope)
}

func (rowDataFate) tenantCounterSpans(*catalog.Table, keyspace.Scope) ([]keyspace.Span, error) {
	return nil, nil
}

func (rowDataFate) projected() bool { return true }

type counterFate struct {
	groupSpan  func(ids.ObjectID) keyspace.Span
	tenantSpan func(*catalog.Table, keyspace.Scope) ([]keyspace.Span, error)
}

func (counterFate) sealedKeyFate() {}

func (counterFate) truncateSpans(catalog.ObjectID) []keyspace.Span { return nil }

func (f counterFate) dropOnlySpans(id catalog.ObjectID) []keyspace.Span {
	return []keyspace.Span{f.groupSpan(id)}
}

func (counterFate) tenantRowSpans(*catalog.Table, keyspace.Scope) ([]keyspace.Span, error) {
	return nil, nil
}

func (f counterFate) tenantCounterSpans(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error) {
	return f.tenantSpan(t, scope)
}

func (counterFate) projected() bool { return false }

type shardOnlyFate struct{}

func (shardOnlyFate) sealedKeyFate() {}

func (shardOnlyFate) truncateSpans(catalog.ObjectID) []keyspace.Span { return nil }

func (shardOnlyFate) dropOnlySpans(catalog.ObjectID) []keyspace.Span { return nil }

func (shardOnlyFate) tenantRowSpans(*catalog.Table, keyspace.Scope) ([]keyspace.Span, error) {
	return nil, nil
}

func (shardOnlyFate) tenantCounterSpans(*catalog.Table, keyspace.Scope) ([]keyspace.Span, error) {
	return nil, nil
}

func (shardOnlyFate) projected() bool { return false }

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

func (tableKeyFates) RowCell() keyFate {
	return rowDataFate{
		groupSpan: tablekey.RowCellGroupSpan,
		tenantSpan: func(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			s, err := tablekey.RowCellSpan(t.ID, scope)
			if err != nil {
				return nil, err
			}
			return []keyspace.Span{s}, nil
		},
	}
}

// InProjection reports whether the projection of the SHARED tables holds the
// keys of kind k of a SHARED table.
func InProjection(k keys.Kind) bool {
	fate, ok := tablekey.MatchKind(k, tableKeyFates{})
	return ok && fate.projected()
}

func truncateTableSpans(id catalog.ObjectID) []keyspace.Span {
	var spans []keyspace.Span
	for _, fate := range tablekey.KindValues(tableKeyFates{}) {
		spans = append(spans, fate.truncateSpans(id)...)
	}
	return spans
}

func dropTableSpans(id catalog.ObjectID) []keyspace.Span {
	spans := truncateTableSpans(id)
	for _, fate := range tablekey.KindValues(tableKeyFates{}) {
		spans = append(spans, fate.dropOnlySpans(id)...)
	}
	return spans
}

func tenantRowSpans(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error) {
	var spans []keyspace.Span
	for _, fate := range tablekey.KindValues(tableKeyFates{}) {
		part, err := fate.tenantRowSpans(t, scope)
		if err != nil {
			return nil, err
		}
		spans = append(spans, part...)
	}
	return spans, nil
}

func tenantCounterSpans(t *catalog.Table, scope keyspace.Scope) ([]keyspace.Span, error) {
	var spans []keyspace.Span
	for _, fate := range tablekey.KindValues(tableKeyFates{}) {
		part, err := fate.tenantCounterSpans(t, scope)
		if err != nil {
			return nil, err
		}
		spans = append(spans, part...)
	}
	return spans, nil
}
