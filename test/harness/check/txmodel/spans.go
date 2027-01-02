package txmodel

import (
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// truncateSpans returns the ranges of the keys that TRUNCATE TABLE of t
// deletes for the tenant tn of the batch, or for no tenant when tn is "": the
// rows of the tenant of a table with a tenant column, with their entries,
// and otherwise every row, index entry, unique entry, and row ID map entry of
// t. It leaves out the counters of the AUTO_INCREMENT columns and of the row
// IDs, which a truncate keeps.
func truncateSpans(layout sqlmodel.TenantLayout, t *catalog.Table, tn string) ([]keyspace.Span, error) {
	if tn == "" || !t.HasTenant() {
		return truncateTableSpans(t.ID), nil
	}
	return TenantSpans(layout, t, tn)
}

// TenantSpans returns the ranges of the keys of the rows of the tenant tn
// under layout, a tenant ref of the tenant type of t, which has a tenant
// column, and of their entries: of the indexes, of the unique constraints, of
// the keys of the links, and of the row ID map.
func TenantSpans(layout sqlmodel.TenantLayout, t *catalog.Table, tn string) ([]keyspace.Span, error) {
	return tenantRowSpans(t, layout.Keyspace(tn).Scope())
}

// purgeSpans returns the ranges of the keys that PURGE TENANT of the tenant
// tn deletes on the state of the batch: the idempotency keys, tenant_stats,
// tenant_job (0x28), active_dml_job (0x2a), and job_data (0x2b) spans of the
// tenant, and of each table whose tenant column has the tenant type of tn, in
// the order of the object IDs of the tables, the rows of the tenant with their
// entries, and the counters of the tenant of its AUTO_INCREMENT columns and of
// its row IDs.
func (b *BatchRun) purgeSpans(tn string) ([]keyspace.Span, error) {
	scope := b.model.layout.Keyspace(tn).Scope()
	typeID := b.model.layout.TypeOf(tn)
	idempotency, err := keyspace.IdempotencyKeySpan(scope)
	if err != nil {
		return nil, err
	}
	tenantStats, err := keyspace.TenantStatsSpan(scope)
	if err != nil {
		return nil, err
	}
	tenantJob, err := keyspace.TenantJobSpan(scope)
	if err != nil {
		return nil, err
	}
	activeDmlJob, err := keyspace.ActiveDmlJobSpan(scope)
	if err != nil {
		return nil, err
	}
	jobData, err := keyspace.JobDataSpan(scope)
	if err != nil {
		return nil, err
	}
	spans := []keyspace.Span{idempotency, tenantStats, tenantJob, activeDmlJob, jobData}
	for _, id := range slices.Sorted(maps.Keys(b.model.tables)) {
		t := b.model.tables[id]
		if !t.HasTenant() || t.TenantTypeID() != typeID {
			continue
		}
		ts, err := TenantSpans(b.model.layout, t, tn)
		if err != nil {
			return nil, err
		}
		spans = append(spans, ts...)
		counters, err := tenantCounterSpans(t, scope)
		if err != nil {
			return nil, err
		}
		spans = append(spans, counters...)
	}
	return spans, nil
}

// eventPurgeSpans returns the 0x2e event_entry spans that PURGE TENANT of the
// tenant tn must delete, in ascending EVENT ObjectID order.
func (b *BatchRun) eventPurgeSpans(tn string) ([]keyspace.Span, error) {
	scope := b.model.layout.Keyspace(tn).Scope()
	typeID := b.model.layout.TypeOf(tn)
	var spans []keyspace.Span
	for _, id := range slices.Sorted(maps.Keys(b.model.eventLogDefs)) {
		ev := b.model.eventLogDefs[id]
		if ev == nil || !ev.HasTenant() || ev.TenantTypeID() != typeID {
			continue
		}
		sp, err := eventkey.EventEntrySpan(id, scope)
		if err != nil {
			return nil, err
		}
		spans = append(spans, sp)
	}
	return spans, nil
}
