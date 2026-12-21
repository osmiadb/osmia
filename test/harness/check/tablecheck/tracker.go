package tablecheck

import (
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Tracker owns the committed AUTO_INCREMENT state, row ID state, generated
// volatile rows, and per-commit AUTO_INCREMENT allocations for a single
// transaction check run.
//
//exhaustruct:enforce
type Tracker struct {
	numbers       NumberState
	rowIDs        RowIDState
	genRows       map[logentry.LSN][]GenRow
	commitNumbers map[logentry.LSN]map[string][]history.Value
}

// NewTracker returns an initialized Tracker.
func NewTracker() Tracker {
	return Tracker{
		numbers:       NewNumberState(),
		rowIDs:        NewRowIDState(),
		genRows:       map[logentry.LSN][]GenRow{},
		commitNumbers: map[logentry.LSN]map[string][]history.Value{},
	}
}

// RecordGenRows stores the generated volatile rows committed at lsn.
func (t *Tracker) RecordGenRows(lsn logentry.LSN, rows []GenRow) {
	if len(rows) > 0 {
		t.genRows[lsn] = rows
	}
}

// GenRows returns a cloned slice of the generated volatile rows committed at lsn.
func (t *Tracker) GenRows(lsn logentry.LSN) []GenRow { return slices.Clone(t.genRows[lsn]) }

// RecordNumbers stores the AUTO_INCREMENT numbers allocated at lsn.
func (t *Tracker) RecordNumbers(lsn logentry.LSN, nums map[string][]history.Value) {
	if len(nums) > 0 {
		t.commitNumbers[lsn] = nums
	}
}

// Numbers returns a cloned map of the AUTO_INCREMENT numbers allocated at lsn.
func (t *Tracker) Numbers(lsn logentry.LSN) map[string][]history.Value {
	return maps.Clone(t.commitNumbers[lsn])
}

// NumberState returns the current AUTO_INCREMENT NumberState snapshot.
func (t *Tracker) NumberState() NumberState { return t.numbers }

// RowIDState returns the current RowIDState snapshot.
func (t *Tracker) RowIDState() RowIDState { return t.rowIDs }

// CheckEntryWrites validates index, bitmap, counter, and row_id_counter writes.
func (t *Tracker) CheckEntryWrites(model checkcore.ModelView, lsn logentry.LSN, b BatchWrites, ch WriteChanges, add func(invariant, format string, args ...any), addScene func(string, uint64)) {
	CheckEntryWrites(model, t.numbers, t.rowIDs, lsn, b, ch, add, addScene)
}

// CheckRowIDs validates monotonic row IDs and row_id_counter writes at lsn.
func (t *Tracker) CheckRowIDs(model checkcore.ModelView, f *checkcore.Findings, lsn logentry.LSN, ch RowIDChanges) {
	CheckRowIDs(model, &t.rowIDs, f, lsn, ch)
}

// CheckNumbers validates monotonic AUTO_INCREMENT allocations at lsn.
func (t *Tracker) CheckNumbers(f *checkcore.Findings, lsn logentry.LSN, numbers map[string][]history.Value, ranges []logentry.TableDeleteRange, counters map[string][]byte) {
	CheckNumbers(&t.numbers, f, lsn, numbers, ranges, counters)
}

// CheckIDs validates ordering rules of generated volatile values.
func (t *Tracker) CheckIDs(h *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, f *checkcore.Findings) {
	CheckIDs(h, idem, t.genRows, f)
}

// CheckAutoIncrementReads validates reads of system.auto_increments.
func (t *Tracker) CheckAutoIncrementReads(h *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, model checkcore.ModelView, f *checkcore.Findings) {
	CheckAutoIncrementReads(h, idem, model, t.numbers.CounterLog, f)
}
