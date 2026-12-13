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
