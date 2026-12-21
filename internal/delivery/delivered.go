package delivery

import (
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// DeliveredTenant identifies the tenant of a delivered event. TypeName is
// qualified (with its namespace), and is empty when the catalog no longer has
// the tenant type.
type DeliveredTenant struct {
	TypeID   ids.TenantTypeID
	TypeName string
	ID       string
}

// DeliveredTick holds the scheduled time and trigger of a tick of a Schedule.
type DeliveredTick struct {
	ScheduledAt time.Time
	Trigger     logentry.TickTrigger
}

// Delivered is a delivery of an event to a worker.
type Delivered struct {
	Receipt   string
	EventID   [16]byte
	Seq       ids.StreamSeq
	EmittedAt time.Time
	// Tenant identifies the tenant of an event of a tenant.
	Tenant opt.Val[DeliveredTenant]
	// DeliverCount counts the deliveries of the event without the
	// deliveries after a DEFER, DeferCount its DEFERs, and RedriveCount the
	// times that the event came back from the DLQ.
	DeliverCount uint64
	DeferCount   uint64
	RedriveCount uint64
	Headers      []logentry.StreamHeader
	// Columns are the columns of the events of the Stream or the Queue at
	// the catalog version of the delivery, in the order of their
	// definition, and Values the values of the event in them. A column that
	// ALTER added after the event was written has the value that ADD
	// COLUMN gave to the events before it.
	Columns []catalog.Column
	Values  []types.Value
	// CausedBy are the event IDs of the deliveries that the transaction of
	// the event settled.
	CausedBy [][16]byte
	// OrderingKey is the ordering key of the event, or empty when it has
	// none.
	OrderingKey string
	AckWait     time.Duration
	MaxDeliver  uint64
	// Tick holds the scheduled time and trigger of a tick of a Schedule.
	Tick opt.Val[DeliveredTick]
}
