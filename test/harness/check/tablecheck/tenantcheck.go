package tablecheck

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// WriterColumn is the column of data tables holding the marker of the batch
// that last wrote the row.
const WriterColumn = "w"

// TenantWriteChanges holds the row writes, deletes, range deletes, and
// descriptor updates of a committed entry.
type TenantWriteChanges struct {
	PutTables map[string]*catalog.Table
	Deletes   [][]byte
	Ranges    []logentry.TableDeleteRange
	Tables    map[catalog.ObjectID]*catalog.Table
}

// CheckTenantWrites checks TN-1 on the committed entry at lsn of operation i.
func CheckTenantWrites(ops []history.Op, model checkcore.ModelView, f *checkcore.Findings, lsn logentry.LSN, i int, ch TenantWriteChanges) {
	op := ops[i]
	tn, hasTn := op.Request.Tenant.Get()
	if !hasTn {
		return
	}
	report := func(what string, others []string) {
		if len(others) > 0 {
			f.AddViolation("TN-1", "the committed entry at LSN %d of the transaction of operation %d with the tenant %s %s %d rows of other tenants, such as %s", lsn, op.ID, tn, what, len(others), others[0])
		}
	}
	var others []string
	for _, key := range slices.Sorted(maps.Keys(ch.PutTables)) {
		if id, ok := KeyTenantFor(model.TenantLayout(), ch.PutTables[key], key); ok && id != tn {
			others = append(others, DescribeTenantRow(key, id))
		}
	}
	report("writes", others)
	others = nil
	for _, key := range ch.Deletes {
		if !bytes.HasPrefix(key, keys.TableRow.Tag()) {
			continue
		}
		t := rowTableOf(model, ch.Tables, key)
		if id, ok := KeyTenantFor(model.TenantLayout(), t, string(key)); ok && id != tn {
			others = append(others, DescribeTenantRow(string(key), id))
		}
	}
	report("deletes", others)
	others = nil
	for _, r := range ch.Ranges {
		span := keyspace.Span{Start: r.Lower, End: r.Upper}
		ids := slices.Sorted(model.TableIDs())
		for _, id := range ids {
			t, ok := model.TableByID(id)
			if !ok {
				continue
			}
			var keys []string
			for key := range model.Rows(id) {
				keys = append(keys, key)
			}
			slices.Sort(keys)
			for _, key := range keys {
				if !span.Contains([]byte(key)) {
					continue
				}
				if kt, ok := KeyTenantFor(model.TenantLayout(), &t, key); ok && kt != tn {
					others = append(others, DescribeTenantRow(key, kt))
				}
			}
		}
	}
	report("deletes with its ranges", others)
}

func rowTableOf(model checkcore.ModelView, chTables map[catalog.ObjectID]*catalog.Table, key []byte) *catalog.Table {
	id, err := checkcore.RowTable(key)
	if err != nil {
		return nil
	}
	if t, ok := chTables[id]; ok {
		return t
	}
	t, ok := model.TableByID(id)
	if !ok {
		return nil
	}
	return &t
}

// KeyTenant returns the tenant ref encoded in row key of table t.
func KeyTenant(t *catalog.Table, key string) (ref string, ok bool) {
	return KeyTenantFor(sqlmodel.DefaultTenantLayout(), t, key)
}

// KeyTenantFor returns KeyTenant under layout.
func KeyTenantFor(layout sqlmodel.TenantLayout, t *catalog.Table, key string) (ref string, ok bool) {
	if t == nil || !t.HasTenant() {
		return "", false
	}
	_, kt, _, err := tablekey.DecodeTableRowPrefix([]byte(key), t.TenantTypeID())
	if err != nil {
		return "", false
	}
	id, ok := kt.ID()
	if !ok {
		return "", false
	}
	return layout.Ref(uint64(kt.TypeID()), id), true
}

// DescribeTenantRow formats a row key and its tenant for a violation message.
func DescribeTenantRow(key, tn string) string {
	return fmt.Sprintf("the row %x of the tenant %s", key, tn)
}

// CheckTenantReads checks TN-1 on reads with a tenant ID.
func CheckTenantReads(h *checkcore.HistoryIndex, model checkcore.ModelView, f *checkcore.Findings) {
	for i, op := range h.Ops {
		tn, hasTn := op.Request.Tenant.Get()
		res := checkcore.Results(op)
		if !hasTn || len(res) == 0 {
			continue
		}
		for j, s := range h.Statements[i] {
			q, ok := s.(*syntax.Query)
			if !ok || j >= len(res) {
				continue
			}
			spec, err := checkcore.ReadOf(q)
			if err != nil {
				continue
			}
			name := spec.RowsOf()
			col, typeID, ok := model.TenantColumn(name)
			if !ok {
				continue
			}
			pos := slices.IndexFunc(res[j].Columns, func(rc history.Column) bool { return rc.Name == col })
			if pos < 0 {
				f.AddViolation("TN-1", "statement %d of operation %d with the tenant %s reads the table %s, and its result has no tenant column %s", j, op.ID, tn, name, col)
				continue
			}
			var others []string
			for _, row := range res[j].Rows {
				if id := ValueTenantFor(model.TenantLayout(), typeID, row[pos]); id != tn {
					others = append(others, fmt.Sprintf("a row of the tenant %q", id))
				}
			}
			if len(others) > 0 {
				f.AddViolation("TN-1", "statement %d of operation %d with the tenant %s reads %d rows of other tenants of the table %s, such as %s", j, op.ID, tn, len(others), name, others[0])
			}
		}
	}
}

// ValueTenant returns the tenant ref of v for tenant type typeID, or "".
func ValueTenant(typeID uint64, v history.Value) string {
	return ValueTenantFor(sqlmodel.DefaultTenantLayout(), typeID, v)
}

// ValueTenantFor returns ValueTenant under layout.
func ValueTenantFor(layout sqlmodel.TenantLayout, typeID uint64, v history.Value) string {
	ref, _ := layout.TenantOf(typeID, v)
	return ref
}

// CheckPurgedReads checks TN-2 on reads following committed PURGE TENANTs.
func CheckPurgedReads(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, purges *checkcore.PurgeIndex, model checkcore.ModelView, f *checkcore.Findings) {
	all := purges.All()
	if len(all) == 0 {
		return
	}
	done := h.Done()
	for i, op := range h.Ops {
		res := checkcore.Results(op)
		if len(res) == 0 {
			continue
		}
		var follows []checkcore.Purge
		lower, _, _ := h.Window(idx, i, done)
		for _, p := range all {
			if p.LSN <= lower || h.Ops[p.Op].Request.Life < op.Request.Life {
				follows = append(follows, p)
			}
		}
		if len(follows) == 0 {
			continue
		}
		for j, s := range h.Statements[i] {
			q, ok := s.(*syntax.Query)
			if !ok || j >= len(res) {
				continue
			}
			spec, err := checkcore.ReadOf(q)
			if err != nil {
				continue
			}
			name := spec.RowsOf()
			col, typeID, ok := model.TenantColumn(name)
			if !ok {
				continue
			}
			tenantPos := slices.IndexFunc(res[j].Columns, func(rc history.Column) bool { return rc.Name == col })
			writerPos := slices.IndexFunc(res[j].Columns, func(rc history.Column) bool { return rc.Name == WriterColumn })
			if tenantPos < 0 || writerPos < 0 {
				continue
			}
			var purged []string
			for _, row := range res[j].Rows {
				tn := ValueTenantFor(model.TenantLayout(), typeID, row[tenantPos])
				wrote, ok := WriterCommit(h, idx, row[writerPos])
				if !ok {
					continue
				}
				for _, p := range follows {
					if p.Tenant == tn && wrote < p.LSN {
						purged = append(purged, fmt.Sprintf("a row of the tenant %s that a batch committed at LSN %d wrote, before the PURGE TENANT of operation %d, committed at LSN %d", tn, wrote, h.Ops[p.Op].ID, p.LSN))
						break
					}
				}
			}
			if len(purged) > 0 {
				f.AddViolation("TN-2", "statement %d of operation %d reads %d rows of purged tenants of the table %s after their purges, such as %s", j, op.ID, len(purged), name, purged[0])
			}
		}
	}
}

// WriterCommit returns the commit LSN of the batch named by writer column value w.
func WriterCommit(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, w history.Value) (logentry.LSN, bool) {
	if w.String == nil {
		return 0, false
	}
	m, ok := workload.WriterMarker(*w.String)
	if !ok {
		return 0, false
	}
	i, ok := idx.OpOfMarker(m)
	if !ok || len(h.Committed[i]) != 1 {
		return 0, false
	}
	return h.Committed[i][0], true
}
