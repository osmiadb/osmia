package check

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
)

type purge = checkcore.Purge

func (c *TxChecker) checkTenantWrites(lsn logentry.LSN, i int, ch *entryChanges) {
	tablecheck.CheckTenantWrites(c.ops, c.modelView(), &c.findings, lsn, i, tablecheck.TenantWriteChanges{
		PutTables: ch.rowTables,
		Deletes:   ch.deletes,
		Ranges:    ch.ranges,
		Tables:    ch.tables,
	})
}

func (c *TxChecker) checkTenantReads() {
	tablecheck.CheckTenantReads(c.historyIndex(), c.modelView(), &c.findings)
}

func (m *txModel) tenantColumn(name string) (col string, typeID uint64, ok bool) {
	for _, v := range m.versions[name] {
		if v.table == nil || !v.table.HasTenant() {
			continue
		}
		if i, ok := v.table.ColumnIndex(v.table.TenantColumn); ok {
			return v.table.Columns[i].Name, uint64(v.table.TenantTypeID()), true
		}
	}
	return "", 0, false
}

func (c *TxChecker) purges() []purge {
	return c.purgeIndex().All()
}

func (c *TxChecker) checkPurgedReads() {
	tablecheck.CheckPurgedReads(c.historyIndex(), &c.idem, c.purgeIndex(), c.modelView(), &c.findings)
}
