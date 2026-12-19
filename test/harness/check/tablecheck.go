package check

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

type counterAt = checkcore.CounterAt
type counterRaise = tablecheck.CounterRaise

const autoIncrementsColumns = tablecheck.AutoIncrementsColumns

func sameRules(s *syntax.CreateTable, t *catalog.Table) error {
	return tablecheck.SameRules(s, t)
}

func (c *TxChecker) checkEntryWrites(lsn logentry.LSN, b *batchRun, ch *entryChanges, add func(invariant, format string, args ...any), addScene func(string, uint64)) {
	tablecheck.CheckEntryWrites(
		c.modelView(),
		c.numberState,
		c.rowIDs,
		lsn,
		tablecheck.BatchWrites{
			Entries:        b.entries,
			RowIDMapValues: b.rowIDMapValues,
			RevValues:      b.revValues,
			BitmapDeltas:   b.bitmapDeltas,
			Ranges:         b.ranges,
			Counters:       b.counters,
			RowIDCounters:  b.rowIDCounters,
			Raises:         b.raises,
			Recorded:       b.recorded,
		},
		tablecheck.WriteChanges{
			Entries:       ch.entries,
			EntryValues:   ch.entryValues,
			Counters:      ch.counters,
			RowIDCounters: ch.rowIDCounters,
		},
		add,
		addScene,
	)
}

func (c *TxChecker) checkRaises(lsn logentry.LSN, b *batchRun, _ *entryChanges, add func(invariant, format string, args ...any), addScene func(string, uint64)) {
	tablecheck.CheckRaises(
		c.numberState,
		lsn,
		b.raises,
		b.recorded,
		add,
		addScene,
	)
}

func (c *TxChecker) checkRowIDs(lsn logentry.LSN, ch *entryChanges) {
	tablecheck.CheckRowIDs(c.modelView(), &c.rowIDs, &c.findings, lsn, tablecheck.RowIDChanges{
		Ranges:        ch.ranges,
		Tables:        ch.tables,
		RowIDCounters: ch.rowIDCounters,
		StoredRowIDs: func(yield func(string, tablecheck.RowIDEntry) bool) {
			for k, r := range ch.stored {
				if !yield(k, tablecheck.RowIDEntry{Table: ch.rowTables[k], RowID: r.rowID}) {
					return
				}
			}
		},
		Entries: ch.entries,
	})
}

func (c *TxChecker) checkNumbers(lsn logentry.LSN, numbers map[string][]history.Value, ch *entryChanges) {
	tablecheck.CheckNumbers(&c.numberState, &c.findings, lsn, numbers, ch.ranges, ch.counters)
}

func counterUint64(v history.Value) (uint64, bool) { return checkcore.CounterUint64(v) }

func (c *TxChecker) checkAutoIncrementReads() {
	tablecheck.CheckAutoIncrementReads(c.historyIndex(), &c.idem, c.modelView(), c.numberState.CounterLog, &c.findings)
}
