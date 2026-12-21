package tablecheck

import (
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

func (t *Tracker) ensureMaps() {
	if t.numbers.Given == nil {
		t.numbers.Given = map[string]map[string]logentry.LSN{}
	}
	if t.numbers.AutoCounters == nil {
		t.numbers.AutoCounters = map[string]uint64{}
	}
	if t.numbers.CounterLog == nil {
		t.numbers.CounterLog = map[string][]checkcore.CounterAt{}
	}
	if t.rowIDs.Counters == nil {
		t.rowIDs = NewRowIDState()
	}
	if t.genRows == nil {
		t.genRows = map[logentry.LSN][]GenRow{}
	}
	if t.commitNumbers == nil {
		t.commitNumbers = map[logentry.LSN]map[string][]history.Value{}
	}
}

// RecordGenRows stores the generated volatile rows committed at lsn.
func (t *Tracker) RecordGenRows(lsn logentry.LSN, rows []GenRow) {
	t.ensureMaps()
	if len(rows) > 0 {
		t.genRows[lsn] = rows
	}
}

// GenRows returns the generated volatile rows committed at lsn.
func (t *Tracker) GenRows(lsn logentry.LSN) []GenRow { return t.genRows[lsn] }

// GenRowsMap returns the per-commit generated row map.
func (t *Tracker) GenRowsMap() map[logentry.LSN][]GenRow { return t.genRows }

// RecordNumbers stores the AUTO_INCREMENT numbers allocated at lsn.
func (t *Tracker) RecordNumbers(lsn logentry.LSN, nums map[string][]history.Value) {
	t.ensureMaps()
	if len(nums) > 0 {
		t.commitNumbers[lsn] = nums
	}
}

// Numbers returns the AUTO_INCREMENT numbers allocated at lsn.
func (t *Tracker) Numbers(lsn logentry.LSN) map[string][]history.Value { return t.commitNumbers[lsn] }

// NumbersMap returns the per-commit AUTO_INCREMENT allocations map.
func (t *Tracker) NumbersMap() map[logentry.LSN]map[string][]history.Value { return t.commitNumbers }

// CounterLog returns the committed AUTO_INCREMENT counter log.
func (t *Tracker) CounterLog() map[string][]checkcore.CounterAt { return t.numbers.CounterLog }

// NumberState returns the current AUTO_INCREMENT NumberState snapshot.
func (t *Tracker) NumberState() NumberState { return t.numbers }

// SetNumberState replaces the owned NumberState for fixture setup.
func (t *Tracker) SetNumberState(ns NumberState) { t.numbers = ns }

// RowIDState returns the current RowIDState snapshot.
func (t *Tracker) RowIDState() RowIDState { return t.rowIDs }

// SetRowIDState replaces the owned RowIDState for fixture setup.
func (t *Tracker) SetRowIDState(rs RowIDState) { t.rowIDs = rs }

// CheckEntryWrites validates index, bitmap, counter, and row_id_counter writes.
func (t *Tracker) CheckEntryWrites(model checkcore.ModelView, lsn logentry.LSN, b BatchWrites, ch WriteChanges, add func(invariant, format string, args ...any), addScene func(string, uint64)) {
	t.ensureMaps()
	CheckEntryWrites(model, t.numbers, t.rowIDs, lsn, b, ch, add, addScene)
}

// CheckRaises validates SET AUTO_INCREMENT raises in a batch.
func (t *Tracker) CheckRaises(lsn logentry.LSN, raises map[string][]CounterRaise, recorded map[string][]history.Value, add func(invariant, format string, args ...any), addScene func(string, uint64)) {
	t.ensureMaps()
	CheckRaises(t.numbers, lsn, raises, recorded, add, addScene)
}

// CheckRowIDs validates monotonic row IDs and row_id_counter writes at lsn.
func (t *Tracker) CheckRowIDs(model checkcore.ModelView, f *checkcore.Findings, lsn logentry.LSN, ch RowIDChanges) {
	t.ensureMaps()
	CheckRowIDs(model, &t.rowIDs, f, lsn, ch)
}

// CheckNumbers validates monotonic AUTO_INCREMENT allocations at lsn.
func (t *Tracker) CheckNumbers(f *checkcore.Findings, lsn logentry.LSN, numbers map[string][]history.Value, ranges []logentry.TableDeleteRange, counters map[string][]byte) {
	t.ensureMaps()
	CheckNumbers(&t.numbers, f, lsn, numbers, ranges, counters)
}

// CheckIDs validates ordering rules of generated volatile values.
func (t *Tracker) CheckIDs(h *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, f *checkcore.Findings) {
	t.ensureMaps()
	CheckIDs(h, idem, t.genRows, f)
}

// CheckAutoIncrementReads validates reads of system.auto_increments.
func (t *Tracker) CheckAutoIncrementReads(h *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, model checkcore.ModelView, f *checkcore.Findings) {
	t.ensureMaps()
	CheckAutoIncrementReads(h, idem, model, t.numbers.CounterLog, f)
}
