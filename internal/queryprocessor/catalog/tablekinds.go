package catalog

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// tableKeySpec is the lifecycle of one key kind mapped to package tablekey.
// Each method is the answer of the kind to one question of a statement or of
// the projection of the SHARED tables, so a kind does not compile until it
// answers every question. rowData, counter, and columnar answer the questions
// that are the same for their category. None of them has droppedSpans, so each
// kind also states what a change of the definition of its table takes away.
type tableKeySpec interface {
	sealedTableKeySpec()

	// truncateSpans returns the spans that TRUNCATE TABLE and DROP TABLE
	// remove from the table id, of every tenant.
	truncateSpans(id ObjectID) []keyspace.Span
	// dropOnlySpans returns the spans that DROP TABLE removes from the table
	// id and TRUNCATE TABLE keeps, of every tenant.
	dropOnlySpans(id ObjectID) []keyspace.Span
	// sharedSpans returns the spans of the SHARED table id that the
	// projection of the SHARED tables holds.
	sharedSpans(id ObjectID) []keyspace.Span
	// secondarySpans returns the spans of the data that the table id holds
	// beside its rows.
	secondarySpans(id ObjectID) []keyspace.Span
	// tenantRowSpans returns the spans that TRUNCATE TABLE and PURGE TENANT
	// remove from t in scope, and that the size of the rows of a tenant counts.
	tenantRowSpans(t *Table, scope keyspace.Scope) ([]keyspace.Span, error)
	// tenantCounterSpans returns the spans that PURGE TENANT removes from t in
	// scope and TRUNCATE TABLE keeps.
	tenantCounterSpans(t *Table, scope keyspace.Scope) ([]keyspace.Span, error)
	// isRowData reports whether the keys of the kind are row data of a table.
	isRowData() bool
	// isCounter reports whether the keys of the kind are a counter of a table.
	isCounter() bool
	// droppedSpans returns the spans, of every tenant, that the change of the
	// definition of a table from old to def takes away.
	droppedSpans(old, def *Table) ([]keyspace.Span, error)
}

// rowData answers for a kind that holds the data of the rows of a table.
//
//exhaustruct:enforce
type rowData struct {
	group  func(ids.ObjectID) keyspace.Span
	tenant func(*Table, keyspace.Scope) ([]keyspace.Span, error)
}

func (rowData) sealedTableKeySpec() {}

func (r rowData) truncateSpans(id ObjectID) []keyspace.Span { return []keyspace.Span{r.group(id)} }

func (rowData) dropOnlySpans(ObjectID) []keyspace.Span { return nil }

func (r rowData) sharedSpans(id ObjectID) []keyspace.Span { return []keyspace.Span{r.group(id)} }

func (r rowData) secondarySpans(id ObjectID) []keyspace.Span { return []keyspace.Span{r.group(id)} }

func (r rowData) tenantRowSpans(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
	return r.tenant(t, scope)
}

func (rowData) tenantCounterSpans(*Table, keyspace.Scope) ([]keyspace.Span, error) { return nil, nil }

func (rowData) isRowData() bool { return true }

func (rowData) isCounter() bool { return false }

// counter answers for a kind that holds a counter of a table.
//
//exhaustruct:enforce
type counter struct {
	group  func(ids.ObjectID) keyspace.Span
	tenant func(*Table, keyspace.Scope) ([]keyspace.Span, error)
}

func (counter) sealedTableKeySpec() {}

func (counter) truncateSpans(ObjectID) []keyspace.Span { return nil }

func (c counter) dropOnlySpans(id ObjectID) []keyspace.Span { return []keyspace.Span{c.group(id)} }

func (counter) sharedSpans(ObjectID) []keyspace.Span { return nil }

func (counter) secondarySpans(ObjectID) []keyspace.Span { return nil }

func (counter) tenantRowSpans(*Table, keyspace.Scope) ([]keyspace.Span, error) { return nil, nil }

func (c counter) tenantCounterSpans(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
	return c.tenant(t, scope)
}

func (counter) isRowData() bool { return false }

func (counter) isCounter() bool { return true }

// columnar answers for a kind of the columnar copy of a table, which no
// statement on the table removes.
type columnar struct{}

func (columnar) sealedTableKeySpec() {}

func (columnar) truncateSpans(ObjectID) []keyspace.Span { return nil }

func (columnar) dropOnlySpans(ObjectID) []keyspace.Span { return nil }

func (columnar) sharedSpans(ObjectID) []keyspace.Span { return nil }

func (columnar) secondarySpans(ObjectID) []keyspace.Span { return nil }

func (columnar) tenantRowSpans(*Table, keyspace.Scope) ([]keyspace.Span, error) { return nil, nil }

func (columnar) tenantCounterSpans(*Table, keyspace.Scope) ([]keyspace.Span, error) {
	return nil, nil
}

func (columnar) isRowData() bool { return false }

func (columnar) isCounter() bool { return false }

// keptOnChange is the answer of a kind whose keys stay when the definition of
// the table changes.
type keptOnChange struct{}

func (keptOnChange) droppedSpans(*Table, *Table) ([]keyspace.Span, error) { return nil, nil }

// droppedWithIndex takes away the entries of each index that def does not
// have, in the order of the indexes of old.
type droppedWithIndex struct{}

func (droppedWithIndex) droppedSpans(old, def *Table) ([]keyspace.Span, error) {
	var spans []keyspace.Span
	for _, ix := range old.Indexes {
		if slices.ContainsFunc(def.Indexes, func(n Index) bool { return n.ID == ix.ID }) {
			continue
		}
		s, err := tablekey.IndexEntrySpan(old.ID, ix.ID, keyspace.AllTenants())
		if err != nil {
			return nil, err
		}
		spans = append(spans, s)
	}
	return spans, nil
}

// droppedWithUnique takes away the entries of each unique constraint that def
// does not have, in the order of the constraints of old.
type droppedWithUnique struct{}

func (droppedWithUnique) droppedSpans(old, def *Table) ([]keyspace.Span, error) {
	var spans []keyspace.Span
	for _, u := range old.Uniques {
		if slices.ContainsFunc(def.Uniques, func(n Unique) bool { return n.ID == u.ID }) {
			continue
		}
		s, err := tablekey.UniqueEntrySpan(old.ID, u.ID, keyspace.AllTenants())
		if err != nil {
			return nil, err
		}
		spans = append(spans, s)
	}
	return spans, nil
}

// droppedWithAutoIncrement takes away the counters of each AUTO_INCREMENT
// column that def does not have as one, in the order of the columns of old.
type droppedWithAutoIncrement struct{}

func (droppedWithAutoIncrement) droppedSpans(old, def *Table) ([]keyspace.Span, error) {
	var spans []keyspace.Span
	for _, c := range old.Columns {
		if !c.AutoIncrement {
			continue
		}
		if pos, found := def.ColumnIndex(c.ID); found && def.Columns[pos].AutoIncrement {
			continue
		}
		s, err := tablekey.AutoIncrementSpan(old.ID, c.ID, keyspace.AllTenants())
		if err != nil {
			return nil, err
		}
		spans = append(spans, s)
	}
	return spans, nil
}

// droppedWithRowIDs takes away the row ID map when def has no row IDs left.
type droppedWithRowIDs struct{}

func (droppedWithRowIDs) droppedSpans(old, def *Table) ([]keyspace.Span, error) {
	if !HasRowIDs(old) || HasRowIDs(def) {
		return nil, nil
	}
	return []keyspace.Span{tablekey.RowIdMapGroupSpan(old.ID)}, nil
}

type tableRowSpec struct {
	rowData
	keptOnChange
}

// secondarySpans returns none: the rows are not data beside the rows.
func (tableRowSpec) secondarySpans(ObjectID) []keyspace.Span { return nil }

type indexEntrySpec struct {
	rowData
	droppedWithIndex
}

type uniqueEntrySpec struct {
	rowData
	droppedWithUnique
}

type autoIncrementSpec struct {
	counter
	droppedWithAutoIncrement
}

type columnarSpec struct {
	columnar
	keptOnChange
}

// rowIDCounterSpec keeps the counter when the definition changes, so that a
// SHARED table does not use a row ID again when it gets an index again.
type rowIDCounterSpec struct {
	counter
	keptOnChange
}

type rowIDMapSpec struct {
	rowData
	droppedWithRowIDs
}

type rowCellSpec struct {
	rowData
	keptOnChange
}

type tableKinds struct{}

var _ tablekey.Kinds[tableKeySpec] = tableKinds{}

func (tableKinds) TableRow() tableKeySpec {
	return tableRowSpec{rowData: rowData{
		group: tablekey.TableRowGroupSpan,
		tenant: func(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			s, err := tablekey.TableRowSpan(t.ID, scope)
			if err != nil {
				return nil, err
			}
			return []keyspace.Span{s}, nil
		},
	}}
}

func (tableKinds) IndexEntry() tableKeySpec {
	return indexEntrySpec{rowData: rowData{
		group: tablekey.IndexEntryGroupSpan,
		tenant: func(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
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
	}}
}

func (tableKinds) UniqueEntry() tableKeySpec {
	return uniqueEntrySpec{rowData: rowData{
		group: tablekey.UniqueEntryGroupSpan,
		tenant: func(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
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
	}}
}

func (tableKinds) AutoIncrement() tableKeySpec {
	return autoIncrementSpec{counter: counter{
		group: tablekey.AutoIncrementGroupSpan,
		tenant: func(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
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
	}}
}

func (tableKinds) ColumnarPart() tableKeySpec { return columnarSpec{} }

func (tableKinds) ColumnarWatermark() tableKeySpec { return columnarSpec{} }

func (tableKinds) RowIdCounter() tableKeySpec {
	return rowIDCounterSpec{counter: counter{
		group: tablekey.RowIdCounterGroupSpan,
		tenant: func(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			s, err := tablekey.RowIdCounterSpan(t.ID, scope)
			if err != nil {
				return nil, err
			}
			return []keyspace.Span{s}, nil
		},
	}}
}

func (tableKinds) RowIdMap() tableKeySpec {
	return rowIDMapSpec{rowData: rowData{
		group: tablekey.RowIdMapGroupSpan,
		tenant: func(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			s, err := tablekey.RowIdMapSpan(t.ID, scope)
			if err != nil {
				return nil, err
			}
			return []keyspace.Span{s}, nil
		},
	}}
}

func (tableKinds) ColumnarMark() tableKeySpec { return columnarSpec{} }

func (tableKinds) RowCell() tableKeySpec {
	return rowCellSpec{rowData: rowData{
		group: tablekey.RowCellGroupSpan,
		tenant: func(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
			s, err := tablekey.RowCellSpan(t.ID, scope)
			if err != nil {
				return nil, err
			}
			return []keyspace.Span{s}, nil
		},
	}}
}

// eachKind concatenates the spans that part gives for each table key kind, in
// key-list order.
func eachKind(part func(tableKeySpec) []keyspace.Span) []keyspace.Span {
	var spans []keyspace.Span
	for _, spec := range tablekey.KindValues(tableKinds{}) {
		spans = append(spans, part(spec)...)
	}
	return spans
}

func eachKindErr(part func(tableKeySpec) ([]keyspace.Span, error)) ([]keyspace.Span, error) {
	var spans []keyspace.Span
	for _, spec := range tablekey.KindValues(tableKinds{}) {
		s, err := part(spec)
		if err != nil {
			return nil, err
		}
		spans = append(spans, s...)
	}
	return spans, nil
}

// SharedSpans returns the row-data key spans of table id held by the
// projection of SHARED tables: rows, index entries, unique entries, and row ID
// map entries, in key-list order.
func SharedSpans(id ObjectID) []keyspace.Span {
	return eachKind(func(s tableKeySpec) []keyspace.Span { return s.sharedSpans(id) })
}

// SecondaryRowSpans returns the non-row row-data key spans of table id: index
// entries, unique entries, and row ID map entries, in key-list order.
func SecondaryRowSpans(id ObjectID) []keyspace.Span {
	return eachKind(func(s tableKeySpec) []keyspace.Span { return s.secondarySpans(id) })
}

// TenantRowSpans returns the row-data key spans of table t in scope: rows,
// index entries, unique entries, and row ID map entries, in key-list order.
func TenantRowSpans(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
	return eachKindErr(func(s tableKeySpec) ([]keyspace.Span, error) { return s.tenantRowSpans(t, scope) })
}

// TenantCounterSpans returns the counter key spans of table t in scope:
// AUTO_INCREMENT column counters and the row ID counter, in key-list order.
func TenantCounterSpans(t *Table, scope keyspace.Scope) ([]keyspace.Span, error) {
	return eachKindErr(func(s tableKeySpec) ([]keyspace.Span, error) { return s.tenantCounterSpans(t, scope) })
}

// IsRowDataKind reports whether k is a table row-data key kind included in
// TRUNCATE TABLE, SHARED projection, and row-data size accounting.
func IsRowDataKind(k keys.Kind) bool {
	spec, ok := tablekey.MatchKind(k, tableKinds{})
	return ok && spec.isRowData()
}

// IsCounterKind reports whether k is a table counter key kind preserved by
// TRUNCATE TABLE and removed by DROP TABLE and PURGE TENANT.
func IsCounterKind(k keys.Kind) bool {
	spec, ok := tablekey.MatchKind(k, tableKinds{})
	return ok && spec.isCounter()
}
