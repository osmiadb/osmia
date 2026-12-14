package access

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// TruncateTable removes the rows of t that the statement writes, with the
// index entries, the unique entries, and the row ID map entries of the
// rows: in a table with a tenant column and a transaction with a tenant ID,
// the rows of that tenant, and otherwise every row of t, of every tenant.
// The counters of the AUTO_INCREMENT columns and of the row IDs stay, so no
// number and no row ID is given twice.
func TruncateTable(tx Txn, t Table) error {
	if _, ok := t.Tenant.Get(); ok && t.Def.HasTenant() {
		return TruncateTenant(tx, t, t.Tenant)
	}
	if err := checkTruncate(tx, t, tenant.Key{}); err != nil {
		return err
	}
	deleteSpans(tx, catalog.TruncateSpans(t.Def.ID))
	return nil
}

// TruncateTenant removes the rows of the tenant id of the table t, which has
// a tenant column, with the index entries, the unique entries, and the row
// ID map entries of the rows. The counters of the AUTO_INCREMENT columns and
// of the row IDs stay.
//
// TruncateTable and TruncateTenant fail with DEPENDENTS_EXIST when an
// ENFORCED link of another table points to the table, unless the transaction
// truncated the rows of that table that the link can hold before, and wrote
// no row of it since. t.Links holds those links.
func TruncateTenant(tx Txn, t Table, id tenant.Key) error {
	if err := checkTruncate(tx, t, id); err != nil {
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
// column of its tenant type, with their index entries and unique entries,
// the counters of the tenant of the AUTO_INCREMENT columns and of the row
// IDs of those tables, and the idempotency keys of the tenant. The span of the idempotency keys depends on no table,
// so the delete has a range in every catalog.
func PurgeTenant(id tenant.Key) txn.Ranges { return purge{id: id} }

// purge is the delete of PURGE TENANT of one tenant.
type purge struct{ id tenant.Key }

// TruncateTenantSpans returns the key spans deleted by TRUNCATE TABLE in a
// transaction with the tenant ID id in table t: table_row, index_entry,
// unique_entry, ref_key, and row_id_map. It preserves auto_increment and
// row_id_counter so post-TRUNCATE inserts never reuse prior numbers or row
// IDs.
func TruncateTenantSpans(t *catalog.Table, id tenant.Key) ([]keyspace.Span, error) {
	return tenantSpans(t, id)
}

// PurgeTenantSpans returns the key spans deleted by PURGE TENANT for tenant id
// across tables: idempotency keys plus, for every table with a tenant column
// of the tenant type of id, table_row, index_entry, unique_entry, ref_key,
// row_id_map, auto_increment, and row_id_counter. The keys of a table hold
// no tenant type, so a table of another tenant type, whose rows of the same
// tenant ID are another tenant, has no span.
func PurgeTenantSpans(tables []*catalog.Table, id tenant.Key) ([]keyspace.Span, error) {
	s, ok := id.Get()
	if !ok {
		return nil, errors.New("PURGE TENANT has no tenant ID")
	}
	scope := keyspace.ForTenant(id.TypeID(), s).Scope()
	idempotency, err := keyspace.IdempotencyKeySpan(scope)
	if err != nil {
		return nil, err
	}
	spans := []keyspace.Span{idempotency}
	keepLater := testport.Enabled && testport.Defect(defectPurgeKeepsLaterTables)
	for _, t := range tables {
		if t.TenantTypeID() != id.TypeID() {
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

// checkTruncate fails with DEPENDENTS_EXIST when an ENFORCED link of another
// table points to the table t, whose rows of the tenant ten, or of every
// tenant for the zero ID, a TRUNCATE TABLE removes: unless the transaction
// truncated the rows of that table that the link can hold, and wrote no row
// of it since. Then it records the truncation in the transaction. The answer
// depends only on the schema, and on what the transaction truncated before,
// not on the rows. A default LINK does not stop TRUNCATE TABLE.
func checkTruncate(tx Txn, t Table, ten tenant.Key) error {
	if t.Links != nil {
		for _, in := range t.Links.TableIncoming {
			if in.Def.ID != t.Def.ID && !tx.HasTruncated(in.Def.ID, ten) {
				//msgcheck:allow the message and the metadata hold the names of tables and of a link, which the rule allows
				return dberr.New(reasons.DependentsExist, fmt.Sprintf("TRUNCATE TABLE of the table %s, which the ENFORCED link %s of the table %s points to; truncate that table first in the same transaction", t.Name, in.Link.Name, in.Name),
					dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
					//msgcheck:allow the name of an object is allowed in an error
					dberr.Field(reasons.MetadataObjectName, catalog.LinkName(in.Name, in.Link.Name)))
			}
		}
	}
	tx.Truncated(t.Def, ten)
	return nil
}
