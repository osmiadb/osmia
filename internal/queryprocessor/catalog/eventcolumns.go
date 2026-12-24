package catalog

import (
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// StreamColumn is a system column of the events of a Stream or a Queue as
// a statement reads them.
type StreamColumn struct {
	Name string
	Type types.Type
}

// The positions of the system columns in the values of a read of events.
// The columns of the EventSchema follow the system columns of the read.
const (
	EventIDColumn = iota
	SeqColumn
	EmittedAtColumn
	VisibleAtColumn
	OrderingKeyColumn
	NameColumn
	HeadersColumn
	CausedByColumn
	// EventSystemColumnCount is the number of the system columns of
	// EventSystemColumns.
	EventSystemColumnCount
)

// ReceiptColumn is the position of _receipt in a read of the scheduled
// events, after the columns of EventSystemColumns.
const ReceiptColumn = EventSystemColumnCount

// The positions of the columns of a tick of a Schedule in a read of its
// unsettled events or of its DLQ, after the columns of EventSystemColumns.
// The columns of the read of a Schedule that follow EventSystemColumns in
// the read of a Queue come TickColumnCount positions later.
const (
	ScheduledAtColumn = EventSystemColumnCount + iota
	TriggerColumn
	// TickColumnCount is the number of the columns of a tick.
	TickColumnCount = iota
)

// The positions of the columns of the state of a delivery in a read of the
// unsettled events of a Consumer or a Queue, after the columns of
// EventSystemColumns.
const (
	UnsettledStateColumn = EventSystemColumnCount + iota
	UnsettledDeliveredAtColumn
	UnsettledDueAtColumn
)

// The positions of the columns of a DLQ in a read of the DLQ of a Consumer
// or a Queue, after the columns of EventSystemColumns.
const (
	DeadLetteredAtColumn = EventSystemColumnCount + iota
	DeadLetterReasonColumn
	DeliverCountColumn
	DeferCountColumn
	RedriveCountColumn
	LastErrorColumn
)

// The positions of the fixed system columns of completed_events() for a
// Consumer, a Queue, or a Schedule. EventIDColumn (0) and SeqColumn (1)
// precede these columns. A TENANT KEY target appends its tenant key column
// immediately after these eight columns (at position CompletedSystemColumnCount).
const (
	CompletedAtColumn = iota + 2
	CompletedOutcomeColumn
	CompletedDeliverCountColumn
	CompletedDeferCountColumn
	CompletedRedriveCountColumn
	CompletedLastErrorColumn
	// CompletedSystemColumnCount is the number of fixed system columns of
	// completed_events().
	CompletedSystemColumnCount
)

// The system columns of the events of a typed Stream or Queue. Each read of
// events gives the system columns first, in a fixed order, and then the
// columns of the EventSchema in the order of their definition. The names of
// the system columns begin with "_", which no column of an EventSchema has.
var (
	// eventSystemColumns are the eight system columns of every read of
	// events with their payload.
	eventSystemColumns = func() []StreamColumn {
		headers, err := types.MapOf(types.Of(types.String), types.Of(types.String))
		if err != nil {
			panic("catalog: a Map cannot have STRING keys and values: " + err.Error()) // unreachable: constant valid key/value types
		}
		causedBy, err := types.ArrayOf(types.Of(types.UUID))
		if err != nil {
			panic("catalog: an Array cannot have UUID elements: " + err.Error()) // unreachable: constant valid element type
		}
		return []StreamColumn{
			{Name: "_event_id", Type: types.Of(types.UUID)},
			{Name: "_seq", Type: types.Of(types.Uint64)},
			{Name: "_emitted_at", Type: types.Of(types.Timestamp)},
			{Name: "_visible_at", Type: types.Of(types.Timestamp)},
			{Name: "_ordering_key", Type: mustNullable(types.Of(types.String))},
			{Name: "_name", Type: mustNullable(types.Of(types.String))},
			{Name: "_headers", Type: headers},
			{Name: "_caused_by", Type: causedBy},
		}
	}()
	// scheduledSystemColumns are eventSystemColumns and then _receipt, for
	// a read of the scheduled events.
	scheduledSystemColumns = append(slices.Clip(eventSystemColumns), StreamColumn{Name: "_receipt", Type: types.Of(types.String)})
	// unsettledSystemColumns are eventSystemColumns and then the seven
	// columns of the state of a delivery, for a read of the unsettled
	// events of a Consumer or a Queue.
	unsettledSystemColumns = append(slices.Clip(eventSystemColumns),
		StreamColumn{Name: "_state", Type: types.Of(types.String)},
		StreamColumn{Name: "_delivered_at", Type: mustNullable(types.Of(types.Timestamp))},
		StreamColumn{Name: "_due_at", Type: mustNullable(types.Of(types.Timestamp))},
		StreamColumn{Name: "_deliver_count", Type: types.Of(types.Uint64)},
		StreamColumn{Name: "_defer_count", Type: types.Of(types.Uint64)},
		StreamColumn{Name: "_redrive_count", Type: types.Of(types.Uint64)},
		StreamColumn{Name: "_last_error", Type: mustNullable(types.Of(types.String))},
	)
	// deadLetterSystemColumns are eventSystemColumns and then the six
	// columns of a DLQ, for a read of a DLQ.
	deadLetterSystemColumns = append(slices.Clip(eventSystemColumns),
		StreamColumn{Name: "_dead_lettered_at", Type: types.Of(types.Timestamp)},
		StreamColumn{Name: "_dead_letter_reason", Type: types.Of(types.String)},
		StreamColumn{Name: "_deliver_count", Type: types.Of(types.Uint64)},
		StreamColumn{Name: "_defer_count", Type: types.Of(types.Uint64)},
		StreamColumn{Name: "_redrive_count", Type: types.Of(types.Uint64)},
		StreamColumn{Name: "_last_error", Type: mustNullable(types.Of(types.String))},
	)
	// tickColumns are the two columns of a tick of a Schedule.
	tickColumns = []StreamColumn{
		{Name: "_scheduled_at", Type: types.Of(types.Timestamp)},
		{Name: "_trigger", Type: types.Of(types.String)},
	}
	// tickReturningColumns are eventSystemColumns and then tickColumns, for
	// RETURNING of TRIGGER SCHEDULE.
	tickReturningColumns = append(slices.Clip(eventSystemColumns), tickColumns...)
	// tickUnsettledColumns and tickDeadLetterColumns are the system columns
	// of a read of the unsettled events and of the DLQ of a Schedule:
	// eventSystemColumns, tickColumns, and then the columns of the state.
	tickUnsettledColumns  = withTick(unsettledSystemColumns)
	tickDeadLetterColumns = withTick(deadLetterSystemColumns)
	// completedSystemColumns are the eight fixed system columns of
	// completed_events() for a Consumer, a Queue, or a Schedule.
	completedSystemColumns = []StreamColumn{
		{Name: "_event_id", Type: types.Of(types.UUID)},
		{Name: "_seq", Type: types.Of(types.Uint64)},
		{Name: "_completed_at", Type: types.Of(types.Timestamp)},
		{Name: "_outcome", Type: types.Of(types.String)},
		{Name: "_deliver_count", Type: types.Of(types.Uint64)},
		{Name: "_defer_count", Type: types.Of(types.Uint64)},
		{Name: "_redrive_count", Type: types.Of(types.Uint64)},
		{Name: "_last_error", Type: mustNullable(types.Of(types.String))},
	}
)

// withTick returns the columns cols, which start with eventSystemColumns,
// with tickColumns after eventSystemColumns.
func withTick(cols []StreamColumn) []StreamColumn {
	out := slices.Clone(cols[:EventSystemColumnCount])
	out = append(out, tickColumns...)
	return append(out, cols[EventSystemColumnCount:]...)
}

// mustNullable returns Nullable(t) for a type t that can be Nullable.
func mustNullable(t types.Type) types.Type {
	n, err := types.NullableOf(t)
	if err != nil {
		panic("catalog: the type " + t.String() + " cannot be Nullable: " + err.Error()) // unreachable: called only on STRING and TIMESTAMP at init
	}
	return n
}

// EventSystemColumns returns the system columns of a read of the events of
// a typed Stream or Queue with their payload, in their order. The caller
// does not change them.
func EventSystemColumns() []StreamColumn { return eventSystemColumns }

// ScheduledSystemColumns returns the system columns of a read of the
// scheduled events: those of EventSystemColumns, and then _receipt. The
// caller does not change them.
func ScheduledSystemColumns() []StreamColumn { return scheduledSystemColumns }

// UnsettledSystemColumns returns the system columns of a read of the
// unsettled events of a Consumer or a Queue: those of EventSystemColumns,
// and then the columns of the state of a delivery. The caller does not
// change them.
func UnsettledSystemColumns() []StreamColumn { return unsettledSystemColumns }

// DeadLetterSystemColumns returns the system columns of a read of the DLQ
// of a Consumer or a Queue: those of EventSystemColumns, and then the
// columns of the DLQ. The caller does not change them.
func DeadLetterSystemColumns() []StreamColumn { return deadLetterSystemColumns }

// TickReturningColumns returns the columns that RETURNING of TRIGGER
// SCHEDULE reads: those of EventSystemColumns, and then _scheduled_at and
// _trigger. The caller does not change them.
func TickReturningColumns() []StreamColumn { return tickReturningColumns }

// TickShift returns the number of the columns of a tick that a read of the
// unsettled events or of the DLQ of d has after EventSystemColumns:
// TickColumnCount for a Schedule, and 0 for a Consumer or a Queue. A
// position after EventSystemColumns in the read of a Queue, such as
// DeadLetteredAtColumn, is that much later in the read of d.
func (d DeadLetters) TickShift() int {
	if d.Kind == KindSchedule {
		return TickColumnCount
	}
	return 0
}

// UnsettledColumns returns the system columns of a read of the unsettled
// events of d: those of UnsettledSystemColumns, with _scheduled_at and
// _trigger after EventSystemColumns for a Schedule. The caller does not
// change them.
func (d DeadLetters) UnsettledColumns() []StreamColumn {
	if d.Kind == KindSchedule {
		return tickUnsettledColumns
	}
	return unsettledSystemColumns
}

// EventSystemColumnIdent returns the validated identifier of the system
// column at index col in EventSystemColumns.
func EventSystemColumnIdent(col int) dberr.Ident {
	vn, err := types.ParseName("column", eventSystemColumns[col].Name)
	if err != nil {
		panic("catalog: invalid event system column name: " + err.Error()) // unreachable: eventSystemColumns holds valid constant names
	}
	return dberr.IdentOf(vn)
}

// DeadLetterSystemColumnIdent returns the validated identifier of the system
// column at index col in DeadLetterSystemColumns.
func DeadLetterSystemColumnIdent(col int) dberr.Ident {
	vn, err := types.ParseName("column", deadLetterSystemColumns[col].Name)
	if err != nil {
		panic("catalog: invalid dead letter system column name: " + err.Error()) // unreachable: deadLetterSystemColumns holds valid constant names
	}
	return dberr.IdentOf(vn)
}

// UnsettledSystemColumnIdent returns the validated identifier of the system
// column at index col in UnsettledSystemColumns.
func UnsettledSystemColumnIdent(col int) dberr.Ident {
	vn, err := types.ParseName("column", unsettledSystemColumns[col].Name)
	if err != nil {
		panic("catalog: invalid unsettled system column name: " + err.Error()) // unreachable: unsettledSystemColumns holds valid constant names
	}
	return dberr.IdentOf(vn)
}

// DeadLetterColumns returns the system columns of a read of the DLQ of d:
// those of DeadLetterSystemColumns, with _scheduled_at and _trigger after
// EventSystemColumns for a Schedule. The caller does not change them.
func (d DeadLetters) DeadLetterColumns() []StreamColumn {
	if d.Kind == KindSchedule {
		return tickDeadLetterColumns
	}
	return deadLetterSystemColumns
}

// CompletedSystemColumns returns the eight fixed system columns of
// completed_events() for a Consumer, a Queue, or a Schedule. The caller does
// not change them.
func CompletedSystemColumns() []StreamColumn { return completedSystemColumns }

// CompletedSystemColumnIdent returns the validated identifier of the fixed
// system column at index col in CompletedSystemColumns.
func CompletedSystemColumnIdent(col int) dberr.Ident {
	vn, err := types.ParseName("column", completedSystemColumns[col].Name)
	if err != nil {
		panic("catalog: invalid completed system column name: " + err.Error()) // unreachable: completedSystemColumns holds valid constant names
	}
	return dberr.IdentOf(vn)
}
