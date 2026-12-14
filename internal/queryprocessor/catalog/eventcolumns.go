package catalog

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// StreamColumn is a column of the events of a Stream as a statement reads
// them.
type StreamColumn struct {
	Name string
	Type types.Type
}

// The positions of the columns of an event in the values of its row.
const (
	EventIDColumn = iota
	SeqColumn
	EmittedAtColumn
	VisibleAtColumn
	TypeColumn
	TenantColumn
	OrderingKeyColumn
	NameColumn
	HeadersColumn
	PayloadColumn
)

// streamColumns holds the columns of the events, in their order.
var streamColumns = func() []StreamColumn {
	nullableString, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		panic("catalog: a STRING cannot be Nullable: " + err.Error())
	}
	headers, err := types.MapOf(types.Of(types.String), types.Of(types.String))
	if err != nil {
		panic("catalog: a Map cannot have STRING keys and values: " + err.Error())
	}
	return []StreamColumn{
		{Name: "event_id", Type: types.Of(types.UUID)},
		{Name: "seq", Type: types.Of(types.Uint64)},
		{Name: "emitted_at", Type: types.Of(types.Timestamp)},
		{Name: "visible_at", Type: types.Of(types.Timestamp)},
		{Name: "type", Type: types.Of(types.String)},
		{Name: "tenant", Type: nullableString},
		{Name: "ordering_key", Type: nullableString},
		{Name: "name", Type: nullableString},
		{Name: "headers", Type: headers},
		{Name: "payload", Type: types.Of(types.Bytes)},
	}
}()

// StreamColumns returns the columns of the events of a Stream, in their
// order. The caller does not change them.
func StreamColumns() []StreamColumn { return streamColumns }

// ReceiptColumn is the position of the column receipt of a scheduled event,
// after the columns of StreamColumns.
const ReceiptColumn = PayloadColumn + 1

// The positions of the columns of an event of a DLQ after the columns of
// StreamColumns.
const (
	DeadLetteredAtColumn = PayloadColumn + 1 + iota
	DeadLetterReasonColumn
	LastErrorColumn
	DeliverCountColumn
	RedriveCountColumn
)

// deadLetterColumns holds the columns of the events of a DLQ, in their
// order.
var deadLetterColumns = func() []StreamColumn {
	nullableString, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		panic("catalog: a STRING cannot be Nullable: " + err.Error())
	}
	return append(slices.Clip(streamColumns),
		StreamColumn{Name: "dead_lettered_at", Type: types.Of(types.Timestamp)},
		StreamColumn{Name: "dead_letter_reason", Type: types.Of(types.String)},
		StreamColumn{Name: "last_error", Type: nullableString},
		StreamColumn{Name: "deliver_count", Type: types.Of(types.Uint64)},
		StreamColumn{Name: "redrive_count", Type: types.Of(types.Uint64)},
	)
}()

// DeadLetterColumns returns the columns of the events of a DLQ, in their
// order: the columns of StreamColumns, and then the columns of the DLQ. The
// caller does not change them.
func DeadLetterColumns() []StreamColumn { return deadLetterColumns }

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
			panic("catalog: a Map cannot have STRING keys and values: " + err.Error())
		}
		causedBy, err := types.ArrayOf(types.Of(types.UUID))
		if err != nil {
			panic("catalog: an Array cannot have UUID elements: " + err.Error())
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
)

// mustNullable returns Nullable(t) for a type t that can be Nullable.
func mustNullable(t types.Type) types.Type {
	n, err := types.NullableOf(t)
	if err != nil {
		panic("catalog: the type " + t.String() + " cannot be Nullable: " + err.Error())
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
