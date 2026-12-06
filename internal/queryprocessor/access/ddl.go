package access

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// CreateTable writes the definition of the new table t, its name name in
// the namespace ns, and the definition of each table that a link of t points
// to, with the links of t. full is the name of t with its namespace.
func CreateTable(tx Txn, ns catalog.ObjectID, name, full string, t *catalog.Table) error {
	target, err := catalog.EncodeNameTarget(t.Object())
	if err != nil {
		return err
	}
	if err := putDefinition(tx, t, full); err != nil {
		return err
	}
	tx.Put(catalog.NameKey(ns, name), target)
	return linkTargets(tx, t, full)
}

// putDefinition writes d, the definition of the object name, which a
// statement creates or changes. Every statement writes a definition through
// it, so each one checks the limits of the catalog on the definition and on
// the catalog after it applies: the columns of a table and the size of the
// definition, which catalog.CheckDefinition checks, and the size of the
// catalog, which grows by the change of the size of the definition, as
// catalog.CheckGrowth checks. putDefinition writes nothing when a limit
// fails.
func putDefinition(tx Txn, d catalog.Descriptor, name string) error {
	descriptor, err := catalog.EncodeDescriptor(d)
	if err != nil {
		return err
	}
	if err := catalog.CheckDefinition(d, name, descriptor); err != nil {
		return err
	}
	before, err := tx.CatalogBytes()
	if err != nil {
		return err
	}
	key := catalog.DescriptorKey(d.Object().ID)
	old, found, err := tx.Lookup(key)
	if err != nil {
		return err
	}
	after := before + int64(len(descriptor))
	if found {
		after -= int64(len(old))
	}
	if err := catalog.CheckGrowth(before, after); err != nil {
		return err
	}
	tx.Put(key, descriptor)
	return nil
}

// CreateIndex writes the definition t.Def, which has the new index id, and
// the entries of the index for each row of the table. The transaction
// created the table, so the rows are the rows that it wrote: CreateIndex
// reads them through tx, as a scan of every row of every tenant. It passes
// each row and each entry through acct, and fails with INVALID_VALUE when
// the key of an entry is larger than keyMaxBytes.
func CreateIndex(tx Txn, acct *account.Statement, t Table, id catalog.IndexID) error {
	i := slices.IndexFunc(t.Def.Indexes, func(ix catalog.Index) bool { return ix.ID == id })
	if i < 0 {
		return fmt.Errorf("create the index %d of the table %d: the definition has no such index", id, t.Def.ID)
	}
	set, err := indexEntries(t.Def, t.Def.Indexes[i])
	if err != nil {
		return err
	}
	if err := putDefinition(tx, t.Def, t.Name); err != nil {
		return err
	}
	all := Table{Def: t.Def, Name: t.Name}
	return Scan(tx, acct, all, Range{}, nil, func(row Row, _ int) (bool, error) {
		r, err := entryRowOf(all, row.Values)
		if err != nil {
			return false, err
		}
		held := acct.Scope()
		defer held.Release()
		entries, err := set.entries(r, acct, held)
		if err != nil {
			return false, err
		}
		for _, e := range entries {
			if err := set.checkSize(t, e, "a row of the table"); err != nil {
				return false, err
			}
			tx.Put(e.key, nil)
			if err := acct.Pass(len(e.key)); err != nil {
				return false, err
			}
		}
		return true, nil
	})
}

// DropTable removes the name name of the table id in the namespace ns, its
// definition, and every key of the table: its rows, and the entries and the
// counters that begin with the ID of the table. full is the name of the
// table with its namespace. It reads the definition of the table, and fails
// with DEPENDENTS_EXIST when a link of another table points to it. It
// writes the definition of each table that a link of the table points to,
// without those links.
func DropTable(tx Txn, ns catalog.ObjectID, name, full string, id catalog.ObjectID) error {
	def, err := tableDef(tx, id)
	if err != nil {
		return err
	}
	return dropTables(tx, []droppedTable{{ns: ns, name: name, full: full, def: def}}, "DROP TABLE")
}

// TruncateTable removes the rows of t that the statement writes, with the
// index entries and the unique entries of the rows: in a table with a tenant
// column and a transaction with a tenant ID, the rows of that tenant, and
// otherwise every row of t, of every tenant. The counters of the
// AUTO_INCREMENT columns stay.
func TruncateTable(tx Txn, t Table) error {
	if _, ok := t.Tenant.Get(); ok && t.Def.HasTenant() {
		return TruncateTenant(tx, t, t.Tenant)
	}
	if err := checkTruncate(tx, t.Def, t.Name, tenant.ID{}); err != nil {
		return err
	}
	deleteSpans(tx, rowSpans(t.Def.ID))
	return nil
}

// TruncateTenant removes the rows of the tenant id of the table t, which has
// a tenant column, with the index entries and the unique entries of the
// rows. The counters of the AUTO_INCREMENT columns stay.
//
// TruncateTable and TruncateTenant fail with DEPENDENTS_EXIST when a link of
// another table points to the table, unless the transaction truncated the
// rows of that table that the link can hold before, and wrote no row of it
// since.
func TruncateTenant(tx Txn, t Table, id tenant.ID) error {
	if err := checkTruncate(tx, t.Def, t.Name, id); err != nil {
		return err
	}
	spans, err := tenantSpans(t.Def, id)
	if err != nil {
		return err
	}
	deleteSpans(tx, spans)
	return nil
}

// PurgeTenant returns the delete of PURGE TENANT of the tenant id, for
// txn.Tx.DeleteRanges: the rows of the tenant in each table with a tenant
// column, with their index entries and unique entries, the counters of the
// tenant of the AUTO_INCREMENT columns of those tables, and the idempotency
// keys of the tenant. The span of the idempotency keys depends on no table,
// so the delete has a range in every catalog.
func PurgeTenant(id tenant.ID) txn.Ranges { return purge{id: id} }

// purge is the delete of PURGE TENANT of one tenant.
type purge struct{ id tenant.ID }

// TruncateTenantSpans returns the key spans deleted by TRUNCATE TABLE ... FOR
// TENANT for tenant id in table t: table_row, index_entry, unique_entry,
// ref_key, and row_id_map. It preserves auto_increment and row_id_counter so
// post-TRUNCATE inserts never reuse prior numbers or row IDs.
func TruncateTenantSpans(t *catalog.Table, id tenant.ID) ([]keyspace.Span, error) {
	return tenantSpans(t, id)
}

// PurgeTenantSpans returns the key spans deleted by PURGE TENANT for tenant id
// across tables: idempotency keys plus, for every tenanted table, table_row,
// index_entry, unique_entry, ref_key, row_id_map, auto_increment, and
// row_id_counter.
func PurgeTenantSpans(tables []*catalog.Table, id tenant.ID) ([]keyspace.Span, error) {
	s, ok := id.Get()
	if !ok {
		return nil, errors.New("PURGE TENANT has no tenant ID")
	}
	scope := keyspace.ForTenant(s).Scope()
	idempotency, err := keyspace.IdempotencyKeySpan(scope)
	if err != nil {
		return nil, err
	}
	spans := []keyspace.Span{idempotency}
	keepLater := testport.Enabled && testport.Defect(defectPurgeKeepsLaterTables)
	for _, t := range tables {
		if !t.HasTenant() {
			continue
		}
		ts, err := tenantSpans(t, id)
		if err != nil {
			return nil, err
		}
		spans = append(spans, ts...)
		for _, c := range t.Columns {
			if !c.AutoIncrement {
				continue
			}
			counters, err := keyspace.AutoIncrementSpan(uint64(t.ID), uint64(c.ID), scope)
			if err != nil {
				return nil, err
			}
			spans = append(spans, counters)
		}
		rowIDCounter, err := keyspace.RowIdCounterSpan(uint64(t.ID), scope)
		if err != nil {
			return nil, err
		}
		spans = append(spans, rowIDCounter)
		if keepLater {
			break
		}
	}
	return spans, nil
}

// Build returns the spans of the tenant in the catalog whose tables are
// tables.
func (p purge) Build(tables []*catalog.Table) ([]keyspace.Span, error) {
	return PurgeTenantSpans(tables, p.id)
}

// defectPurgeKeepsLaterTables is the defect of the test-only build that
// makes PURGE TENANT remove the rows of the tenant only from the first table
// with a tenant column.
const defectPurgeKeepsLaterTables = "purge_keeps_later_tables"

// deleteSpans removes the keys of each span of spans.
func deleteSpans(tx Txn, spans []keyspace.Span) {
	for _, span := range spans {
		tx.DeleteRange(span.Start, span.End)
	}
}

// RowSpan returns the span of the keys of the rows of the table id, of every
// tenant.
func RowSpan(id catalog.ObjectID) keyspace.Span { return keyspace.TableRowGroupSpan(uint64(id)) }

// TableSpans returns the spans that hold every key of the table id: the
// rows, the index entries, the unique entries, the row ID map, the counters of
// the AUTO_INCREMENT columns, and the row ID counter, in that order. They hold
// no key of another table, and the keys of every tenant.
func TableSpans(id catalog.ObjectID) []keyspace.Span {
	return append(rowSpans(id),
		keyspace.AutoIncrementGroupSpan(uint64(id)),
		keyspace.RowIdCounterGroupSpan(uint64(id)),
	)
}

// rowSpans returns the spans of the rows, the index entries, the unique
// entries, and the row ID map of the table id, of every tenant, in that order.
// It excludes auto_increment and row_id_counter so TRUNCATE preserves counters.
func rowSpans(id catalog.ObjectID) []keyspace.Span {
	return []keyspace.Span{
		keyspace.TableRowGroupSpan(uint64(id)),
		keyspace.IndexEntryGroupSpan(uint64(id)),
		keyspace.UniqueEntryGroupSpan(uint64(id)),
		keyspace.RowIdMapGroupSpan(uint64(id)),
	}
}
