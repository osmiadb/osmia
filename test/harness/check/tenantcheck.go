package check

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The checks of the tenants run on the history and the committed entries of
// a run on a server, as a part of CheckTransactions. They look only at what
// the server did: the keys that an entry writes, and the rows that a read
// returns. A row of a table with a tenant column has the tenant ID of its
// tenant column, which the key of the row also holds.

// checkTenantWrites checks TN-1 on the committed entry at lsn with the
// changes ch, of the batch of operation i. In a batch with a tenant ID, each
// row of a table with a tenant column that the entry writes or deletes is a
// row of that tenant, and the ranges that the entry deletes remove no row of
// another tenant from the state before the entry.
func (c *TxChecker) checkTenantWrites(lsn logentry.LSN, i int, ch *entryChanges) {
	op := c.ops[i]
	tn, hasTn := op.Request.Tenant.Get()
	if !hasTn {
		return
	}
	report := func(what string, others []string) {
		if len(others) > 0 {
			c.add("TN-1", "the committed entry at LSN %d of the transaction of operation %d with the tenant %s %s %d rows of other tenants, such as %s", lsn, op.ID, tn, what, len(others), others[0])
		}
	}
	var others []string
	for _, key := range slices.Sorted(maps.Keys(ch.puts)) {
		if id, ok := keyTenant(ch.rowTables[key], key); ok && id != tn {
			others = append(others, describeTenantRow(key, id))
		}
	}
	report("writes", others)
	others = nil
	for _, key := range ch.deletes {
		if !bytes.HasPrefix(key, keys.TableRow.Tag()) {
			continue
		}
		t := c.rowTableOf(ch, key)
		if id, ok := keyTenant(t, string(key)); ok && id != tn {
			others = append(others, describeTenantRow(string(key), id))
		}
	}
	report("deletes", others)
	others = nil
	for _, r := range ch.ranges {
		span := keyspace.Span{Start: r.Lower, End: r.Upper}
		for _, id := range slices.Sorted(maps.Keys(c.model.rows)) {
			for _, key := range slices.Sorted(maps.Keys(c.model.rows[id])) {
				if !span.Contains([]byte(key)) {
					continue
				}
				if kt, ok := keyTenant(c.model.tables[id], key); ok && kt != tn {
					others = append(others, describeTenantRow(key, kt))
				}
			}
		}
	}
	report("deletes with its ranges", others)
}

// rowTableOf returns the definition of the table of the row whose key is
// key, from the changes ch or from the model, or nil when neither has it.
func (c *TxChecker) rowTableOf(ch *entryChanges, key []byte) *catalog.Table {
	id, err := RowTable(key)
	if err != nil {
		return nil
	}
	if t, ok := ch.tables[id]; ok {
		return t
	}
	return c.model.tables[id]
}

// keyTenant returns the tenant ref (sqlmodel.TenantRef) of the key of a row of t. ok
// is false when t is nil, when t has no tenant column, or when the key does
// not decode, which the check of the state reports.
func keyTenant(t *catalog.Table, key string) (ref string, ok bool) {
	if t == nil || !t.HasTenant() {
		return "", false
	}
	_, kt, _, err := tablekey.DecodeTableRowPrefix([]byte(key), ids.TenantTypeID(t.TenantTypeID()))
	if err != nil {
		return "", false
	}
	id, ok := kt.ID()
	if !ok {
		return "", false
	}
	return sqlmodel.TenantRef(uint64(kt.TypeID()), id), true
}

// describeTenantRow returns the row whose key is key, of the tenant tn, in a
// form for a message.
func describeTenantRow(key, tn string) string {
	return fmt.Sprintf("the row %x of the tenant %s", key, tn)
}

// checkTenantReads checks TN-1 on the reads of the operations with a tenant
// ID that the server answered: each row that a read of a table with a tenant column
// returns has the tenant ID of the operation in its tenant column. The
// check takes the reads of each column of one table. The checks of the
// reads compare all the rows of the other reads with the rows of the tenant.
func (c *TxChecker) checkTenantReads() {
	for i, op := range c.ops {
		tn, hasTn := op.Request.Tenant.Get()
		res := results(op)
		if !hasTn || len(res) == 0 {
			continue
		}
		for j, s := range c.statements[i] {
			q, ok := s.(*syntax.Query)
			if !ok || j >= len(res) {
				continue
			}
			// observations reports a read of another form.
			spec, err := readOf(q)
			if err != nil {
				continue
			}
			name := spec.rowsOf()
			col, typeID, ok := c.model.tenantColumn(name)
			if !ok {
				continue
			}
			pos := slices.IndexFunc(res[j].Columns, func(rc history.Column) bool { return rc.Name == col })
			if pos < 0 {
				c.add("TN-1", "statement %d of operation %d with the tenant %s reads the table %s, and its result has no tenant column %s", j, op.ID, tn, name, col)
				continue
			}
			var others []string
			for _, row := range res[j].Rows {
				if id := valueTenant(typeID, row[pos]); id != tn {
					others = append(others, fmt.Sprintf("a row of the tenant %q", id))
				}
			}
			if len(others) > 0 {
				c.add("TN-1", "statement %d of operation %d with the tenant %s reads %d rows of other tenants of the table %s, such as %s", j, op.ID, tn, len(others), name, others[0])
			}
		}
	}
}

// valueTenant returns the tenant ref of the value v of a tenant column of
// the tenant type typeID, or "" when v is no tenant ID.
func valueTenant(typeID uint64, v history.Value) string {
	ref, _ := sqlmodel.TenantOf(typeID, v)
	return ref
}

// tenantColumn returns the name of the tenant column of the table name, and
// the object ID of its tenant type, from a version of the name with a table
// that has a tenant column. ok is false when no table of the name has a
// tenant column. The load never gives a name tables of two definitions.
func (m *txModel) tenantColumn(name string) (col string, typeID uint64, ok bool) {
	for _, v := range m.versions[name] {
		if v.table == nil || !v.table.HasTenant() {
			continue
		}
		if i, ok := v.table.ColumnIndex(v.table.TenantColumn); ok {
			return v.table.Columns[i].Name, v.table.TenantTypeID(), true
		}
	}
	return "", 0, false
}

// purge is a committed PURGE TENANT: its tenant, the LSN of its commit, and
// the operation of its batch.
type purge struct {
	tenant string
	lsn    logentry.LSN
	op     int
}

// purges returns the committed PURGE TENANT statements in LSN order.
func (c *TxChecker) purges() []purge {
	var out []purge
	for _, lsn := range c.lsns {
		i, ok := c.commitOp[lsn]
		if !ok {
			continue
		}
		op := c.ops[i]
		for _, s := range c.statements[i] {
			if _, ok := s.(*syntax.PurgeTenant); !ok {
				continue
			}
			// The check of the entry reports a tenant ID that the batch
			// cannot purge.
			opTn, _ := op.Request.Tenant.Get()
			if tn, err := batchPurgedTenant(opTn); err == nil {
				out = append(out, purge{tenant: tn, lsn: lsn, op: i})
			}
		}
	}
	return out
}

// checkPurgedReads checks TN-2 on the reads that the server answered. A
// read follows a committed PURGE TENANT when the purge is not after the
// earliest state that the read can see: when a batch that succeeded before the read
// started is committed at the LSN of the purge or after it, or when the
// purge is committed in an earlier life of the server, whose start applied
// every committed entry. Such a read returns no row of the tenant of a table
// with a tenant column whose writer, the batch of the marker in its column
// w, is committed before the purge.
func (c *TxChecker) checkPurgedReads() {
	purges := c.purges()
	if len(purges) == 0 {
		return
	}
	done := c.done()
	for i, op := range c.ops {
		res := results(op)
		if len(res) == 0 {
			continue
		}
		var follows []purge
		lower, _, _ := c.window(i, done)
		for _, p := range purges {
			if p.lsn <= lower || c.ops[p.op].Request.Life < op.Request.Life {
				follows = append(follows, p)
			}
		}
		if len(follows) == 0 {
			continue
		}
		for j, s := range c.statements[i] {
			q, ok := s.(*syntax.Query)
			if !ok || j >= len(res) {
				continue
			}
			spec, err := readOf(q)
			if err != nil {
				continue
			}
			name := spec.rowsOf()
			col, typeID, ok := c.model.tenantColumn(name)
			if !ok {
				continue
			}
			tenantPos := slices.IndexFunc(res[j].Columns, func(rc history.Column) bool { return rc.Name == col })
			writerPos := slices.IndexFunc(res[j].Columns, func(rc history.Column) bool { return rc.Name == writerColumn })
			if tenantPos < 0 || writerPos < 0 {
				continue
			}
			var purged []string
			for _, row := range res[j].Rows {
				tn := valueTenant(typeID, row[tenantPos])
				wrote, ok := c.writerCommit(row[writerPos])
				if !ok {
					continue
				}
				for _, p := range follows {
					if p.tenant == tn && wrote < p.lsn {
						purged = append(purged, fmt.Sprintf("a row of the tenant %s that a batch committed at LSN %d wrote, before the PURGE TENANT of operation %d, committed at LSN %d", tn, wrote, c.ops[p.op].ID, p.lsn))
						break
					}
				}
			}
			if len(purged) > 0 {
				c.add("TN-2", "statement %d of operation %d reads %d rows of purged tenants of the table %s after their purges, such as %s", j, op.ID, len(purged), name, purged[0])
			}
		}
	}
}

// writerColumn is the column of a table of the data that holds the marker
// of the batch that wrote the row last.
const writerColumn = "w"

// writerCommit returns the LSN of the commit of the batch whose marker the
// value w of the column writerColumn names. ok is false when w names no
// batch that is committed once.
func (c *TxChecker) writerCommit(w history.Value) (logentry.LSN, bool) {
	if w.String == nil {
		return 0, false
	}
	m, ok := workload.WriterMarker(*w.String)
	if !ok {
		return 0, false
	}
	i, ok := c.byMarker[m]
	if !ok || len(c.committed[i]) != 1 {
		return 0, false
	}
	return c.committed[i][0], true
}
