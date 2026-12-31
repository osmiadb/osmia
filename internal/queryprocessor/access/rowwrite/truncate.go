package rowwrite

import (
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TruncateTable removes the rows of t that the statement writes, with the
// index entries, the unique entries, and the row ID map entries of the
// rows: in a table with a tenant column and a transaction with a tenant ID,
// the rows of that tenant, and otherwise every row of t, of every tenant.
// The counters of the AUTO_INCREMENT columns and of the row IDs stay, so no
// number and no row ID is given twice.
func TruncateTable(tx TableWriter, t codec.Table) error {
	if _, ok := t.Tenant.Get(); ok && t.Def.HasTenant() {
		return truncateTenant(tx, t, t.Tenant)
	}
	if err := checkTruncate(tx, t, tenant.Key{}); err != nil {
		return err
	}
	return deleteSpans(tx, catalog.TruncateSpans(t.Def.ID))
}

// truncateTenant removes the rows of the tenant id of the table t, which has
// a tenant column, with the index entries, the unique entries, and the row
// ID map entries of the rows. The counters of the AUTO_INCREMENT columns and
// of the row IDs stay.
//
// TruncateTable and truncateTenant fail with DEPENDENTS_EXIST when an
// ENFORCED link of another table points to the table, unless the transaction
// truncated the rows of that table that the link can hold before, and wrote
// no row of it since. t.Links holds those links.
func truncateTenant(tx TableWriter, t codec.Table, id tenant.Key) error {
	if err := checkTruncate(tx, t, id); err != nil {
		return err
	}
	spans, err := codec.TenantSpans(t.Def, id)
	if err != nil {
		return err
	}
	return deleteSpans(tx, spans)
}

// PurgeTenant returns the delete of PURGE TENANT of the tenant id, for
// txn.Tx.DeleteRanges: the idempotency keys, tenant_stats, tenant_job (0x28),
// active_dml_job (0x2a), and job_data (0x2b) spans of the tenant, plus the
// rows of the tenant in each table with a tenant column of its tenant type,
// with their index entries and unique entries, and the counters of the tenant
// of the AUTO_INCREMENT columns and of the row IDs of those tables. The
// non-table spans depend on no table, so the delete has ranges in every
// catalog.
func PurgeTenant(id tenant.Key) txn.Ranges { return purge{id: id} }

// purge is the delete of PURGE TENANT of one tenant.
type purge struct{ id tenant.Key }

func noPurgeNonTableSpan(keyspace.Scope) (opt.Val[keyspace.Span], error) {
	return opt.None[keyspace.Span](), nil
}

func somePurgeSpan(fn func(keyspace.Scope) (keyspace.Span, error)) func(keyspace.Scope) (opt.Val[keyspace.Span], error) {
	return func(scope keyspace.Scope) (opt.Val[keyspace.Span], error) {
		sp, err := fn(scope)
		if err != nil {
			return opt.None[keyspace.Span](), err
		}
		return opt.Some(sp), nil
	}
}

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var purgeNonTableKindSpans = keys.NewTable(keys.Cases[func(keyspace.Scope) (opt.Val[keyspace.Span], error)]{
	IdempotencyKey:    somePurgeSpan(keyspace.IdempotencyKeySpan),
	TenantStats:       somePurgeSpan(keyspace.TenantStatsSpan),
	TenantJob:         somePurgeSpan(keyspace.TenantJobSpan),
	ActiveDmlJob:      somePurgeSpan(keyspace.ActiveDmlJobSpan),
	JobData:           somePurgeSpan(keyspace.JobDataSpan),
	TableRow:          noPurgeNonTableSpan,
	IndexEntry:        noPurgeNonTableSpan,
	UniqueEntry:       noPurgeNonTableSpan,
	AutoIncrement:     noPurgeNonTableSpan,
	Job:               noPurgeNonTableSpan,
	StatementStats:    noPurgeNonTableSpan,
	Descriptor:        noPurgeNonTableSpan,
	Name:              noPurgeNonTableSpan,
	IdCounter:         noPurgeNonTableSpan,
	ConsumerState:     noPurgeNonTableSpan,
	Role:              noPurgeNonTableSpan,
	Grant:             noPurgeNonTableSpan,
	Token:             noPurgeNonTableSpan,
	Issuer:            noPurgeNonTableSpan,
	TokenHash:         noPurgeNonTableSpan,
	ClusterState:      noPurgeNonTableSpan,
	StreamEnd:         noPurgeNonTableSpan,
	ColumnarPart:      noPurgeNonTableSpan,
	ColumnarWatermark: noPurgeNonTableSpan,
	ShardMap:          noPurgeNonTableSpan,
	RowIdCounter:      noPurgeNonTableSpan,
	RowIdMap:          noPurgeNonTableSpan,
	ColumnarMark:      noPurgeNonTableSpan,
	StreamEvent:       noPurgeNonTableSpan,
	StreamMeta:        noPurgeNonTableSpan,
	ScheduleState:     noPurgeNonTableSpan,
	TenantFence:       noPurgeNonTableSpan,
	OutboxMeta:        noPurgeNonTableSpan,
	OutboxPayload:     noPurgeNonTableSpan,
	InboxDedup:        noPurgeNonTableSpan,
	RetiredDedup:      noPurgeNonTableSpan,
	ControlState:      noPurgeNonTableSpan,
	DatabaseId:        noPurgeNonTableSpan,
	CompletedEvent:    noPurgeNonTableSpan,
	JobProgress:       noPurgeNonTableSpan,
	TableJobLease:     noPurgeNonTableSpan,
	RowCell:           noPurgeNonTableSpan,
})

// purgeTenantSpans returns the key spans deleted by PURGE TENANT for tenant id
// across tables: idempotency keys, tenant_stats, tenant_job (0x28),
// active_dml_job (0x2a), and job_data (0x2b) plus, for every table with a
// tenant column of the tenant type of id, table_row, index_entry,
// unique_entry, ref_key, row_id_map, auto_increment, and row_id_counter. The
// keys of a table hold no tenant type, so a table of another tenant type,
// whose rows of the same tenant ID are another tenant, has no span.
func purgeTenantSpans(tables []*catalog.Table, id tenant.Key) ([]keyspace.Span, error) {
	s, ok := id.Get()
	if !ok {
		return nil, errors.New("PURGE TENANT has no tenant ID")
	}
	scope := keyspace.ForTenant(id.TypeID(), s).Scope()
	var spans []keyspace.Span
	for _, k := range keys.Kinds() {
		spVal, err := purgeNonTableKindSpans.Get(k)(scope)
		if err != nil {
			return nil, err
		}
		if sp, ok := spVal.Get(); ok {
			spans = append(spans, sp)
		}
	}
	keepLater := defectOn(defectPurgeKeepsLaterTables)
	for _, t := range tables {
		if t.TenantTypeID() != id.TypeID() {
			continue
		}
		ts, err := codec.TenantSpans(t, id)
		if err != nil {
			return nil, err
		}
		spans = append(spans, ts...)
		counters, err := catalog.TenantCounterSpans(t, scope)
		if err != nil {
			return nil, err
		}
		spans = append(spans, counters...)
		if keepLater {
			break
		}
	}
	return spans, nil
}

// Build returns the spans of the tenant in the catalog whose tables are
// tables.
func (p purge) Build(tables []*catalog.Table) ([]keyspace.Span, error) {
	return purgeTenantSpans(tables, p.id)
}

// Equal reports whether other is a purge of the same tenant.
func (p purge) Equal(other txn.Ranges) bool {
	o, ok := other.(purge)
	return ok && p.id == o.id
}

// deleteSpans removes the keys of each span of spans.
func deleteSpans(tx TableWriter, spans []keyspace.Span) error {
	for _, span := range spans {
		if err := tx.DeleteRange(span.Start, opt.Some(span.End)); err != nil {
			return err
		}
	}
	return nil
}

// checkTruncate fails with DEPENDENTS_EXIST when an ENFORCED link of another
// table points to the table t, whose rows of the tenant ten, or of every
// tenant for the zero ID, a TRUNCATE TABLE removes: unless the transaction
// truncated the rows of that table that the link can hold, and wrote no row
// of it since. Then it records the truncation in the transaction. The answer
// depends only on the schema, and on what the transaction truncated before,
// not on the rows. A default LINK does not stop TRUNCATE TABLE.
func checkTruncate(tx TableWriter, t codec.Table, ten tenant.Key) error {
	if t.Links != nil {
		for _, in := range t.Links.TableIncoming {
			if in.Def.ID != t.Def.ID && !tx.HasTruncated(in.Def.ID, ten) {
				return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("TRUNCATE TABLE of the table %s, which the ENFORCED link %s of the table %s points to; truncate that table first in the same transaction", t.NameIdent, dberr.IdentOf(in.Link), in.NameIdent),
					dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
					dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(in.NameIdent, dberr.IdentOf(in.Link))))
			}
		}
	}
	tx.Truncated(t.Def, ten)
	return nil
}
