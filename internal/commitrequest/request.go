// Package commitrequest defines the commit request, which the Query Processor
// sends to the Adjudicator, and the answer to it. The package belongs to
// neither of them, so that the two use these types and do not import each
// other.
//
// A commit request holds what a transaction read, what it wrote, and its
// outcome. The ranges are opaque bytes: the Adjudicator compares them, and
// reads no key. The values that the commit order fixes are marks, which the
// Adjudicator fills, and the sequence numbers and the times of the events of
// the Streams, which the Adjudicator gives.
//
// The small thresholds of the test-only build give fewer events in the
// entry of a SEEK and in a step of a backfill (MaxSeekEvents,
// MaxBackfilledEvents), so that the SEEKs and the new Consumers of its
// tests, which have tens of events, take several entries.
//
// # Names for errors and logs
//
// PendingCategory implements dberr.Named. It is a uint8 enum whose IdentName
// returns only the four constant metadata values ("pending", "dlq",
// "scheduled", "outbox") or "".
package commitrequest

import (
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// HoldMax is the longest monotonic duration for which a transaction or a query
// holds its snapshot: from the reading taken with the snapshot, to the last
// read of a query, or to the commit of a transaction. It lives here so
// snapshot expiry and commit-history retention share one bound without
// importing each other.
const HoldMax = 5 * time.Minute

// Request is a commit request: what a transaction read, what it wrote, and
// its outcome.
type Request struct {
	// Snapshot is the LSN of the state that the transaction read.
	Snapshot logentry.LSN
	// Reads are the ranges that the transaction read. The request aborts
	// when an entry after Snapshot wrote into one of them.
	Reads []Range
	// RebuildReads are same-shard reads performed during BuildAgain at LSN L1.
	RebuildReads RebuildReads
	// BackfillWrites are non-conflicting backfill ranges skipped by Reads checks.
	BackfillWrites []Range
	// RowOriginWrites are the snapshot origin keys (when present) and target
	// table_row keys of buffered row writes, checked against BackfillWrites.
	RowOriginWrites []Range
	// SharedSnapshot is the Global Shard LSN of the state of the SHARED
	// tables that a transaction of a tenant read, when SharedReads is
	// non-empty, or missing when no SHARED snapshot was referenced.
	SharedSnapshot opt.Val[logentry.LSN]
	// SharedReads are the ranges of SHARED tables that a transaction of a
	// tenant read. The request aborts with SharedConflict when a Global
	// Shard entry after SharedSnapshot wrote into one of them.
	SharedReads []Range
	// Tenant is the tenant of the transaction, or NoTenant. A commit on a
	// Tenant Shard with SharedReads holds a ticket of the tenant until the
	// entry is applied, and the snapshots of the tenant wait for it.
	Tenant keyspace.Tenant
	// FencePrecondition, when it is not nil, is what the commit needs of
	// the fence of Tenant, and FenceTransition what the statements did to
	// it. The Adjudicator decides them with DecideFence on the fence of the
	// last entry, before it checks the reads, and the request fails with a
	// FenceRejected when they do not hold. A request of a transaction of a
	// tenant has a FencePrecondition.
	FencePrecondition *FencePrecondition
	FenceTransition   FenceTransition
	// RefTicket is the number of the ticket of Tenant that the commit
	// holds, or 0. When the Journal takes the entry of the request, the
	// ticket gets its LSN, so that the ticket lasts until the entry is
	// applied.
	RefTicket uint64
	// SharedDataDelta is the change of the bytes of the data of the SHARED
	// tables that the mutations make on the Global Shard: the keys and the
	// values of the rows, the row ID maps, the index entries, and the unique
	// entries that they write, less those that they replace or delete. A
	// deletion of a range counts as no change. The chunks of the
	// BitmapEdits are not in it: the Adjudicator adds their change. A
	// request whose change is positive is rejected when the data of the
	// SHARED tables would grow over its limit.
	SharedDataDelta int64
	// Writes are the ranges that the transaction declares as written. When
	// the request commits, its entry joins the history with them, and a
	// later request that read one of them conflicts with the entry.
	Writes []Range
	// Mutations are the mutations of the entry, without the marks.
	Mutations []logentry.Mutation
	// Marks are the writes of the values that the commit order fixes. The
	// entry has them after Mutations.
	Marks []Mark
	// CounterRaises are the raises of the counters of AUTO_INCREMENT
	// columns that the commit makes, such as those of SET AUTO_INCREMENT.
	// The mark of each counter is among Marks.
	CounterRaises []CounterRaise
	// BitmapEdits are bit set and clear deltas against 4,096-bit forward bitmap
	// index chunks. The Adjudicator merges them onto the current chunk state
	// when deciding the commit, emits canonical TablePut or TableDelete
	// mutations, and records Point(Key) in the conflict history.
	BitmapEdits []BitmapEdit
	// StreamOps are the operations on the Streams of the shard, in the
	// order in which the transaction ran them: each a StreamEmit, a
	// StreamTruncate, a StreamPurgeTenant, a StreamExpire, a StreamPromote,
	// a StreamCancel, or a StreamExtend, or an operation on a Consumer: a
	// ConsumerSettle, a ConsumerRedrive, a ConsumerDeleteDLQ, a
	// ConsumerInsertDLQ, or a ConsumerSeek, or the one
	// operation of its request on a Consumer: a ConsumerDeliver, a
	// ConsumerExpire, or a ConsumerBackfill, or an operation on a Schedule:
	// the one ScheduleFire of its request, or the ScheduleLiquidates of a
	// change of the catalog. The Adjudicator applies them
	// when it decides the commit, so it gives the events their sequence
	// numbers and times in the order of the LSNs, and checks the limits of
	// the Streams on the state of the commit. The entry has their writes
	// after Mutations, the marks, and the bitmap chunks.
	StreamOps []StreamOp
	// Finalize, when it is not nil, runs when the Adjudicator has decided
	// that the request commits, and has given the events of StreamOps their
	// sequence numbers and times, before it appends the entry. It returns
	// the mutations that the entry has after every other mutation, such as
	// the record of an idempotency key, which holds the results of the
	// events. When it fails, the request does not run, and Commit returns
	// its error. It runs while the Adjudicator decides no other request, so
	// it does a bounded amount of work, and reads no state.
	Finalize func(Finalized) ([]logentry.Mutation, error)
	// BaseCatalogVersion is the catalog version that the mutations were
	// built with: the LSN of the state whose catalog built them. A request
	// whose catalog is older than the last catalog that the Adjudicator
	// committed gets BuildAgain.
	BaseCatalogVersion ids.CatalogVersion
	// CatalogChange, when Some, marks that the mutations change the catalog.
	CatalogChange opt.Val[CatalogChange]
	// TTLOrigin reports whether the entry holds row or column deletions
	// produced by table TTL.
	TTLOrigin bool
	// MinCommitTime is the earliest stamp of another shard that the entry of
	// the request must follow. When Some, the Adjudicator chooses a stamp
	// strictly after MinCommitTime.
	MinCommitTime opt.Val[ids.Stamp]
	// DiskFullPolicy declares how the request behaves when free disk space is
	// below disk_write_stop_bytes. The zero value (DiskFullPolicyUnset) is
	// fail-closed.
	DiskFullPolicy DiskFullPolicy
}

// CatalogChange marks a commit request that changes the catalog. When Target
// is None, the entry's own LSN becomes the catalog version that later requests
// must be built with (and Entry.CatalogVersion is 0). When Target is Some,
// Target is written to Entry.CatalogVersion and checked against subsequent
// requests.
type CatalogChange struct {
	Target opt.Val[ids.CatalogVersion]
}

// NoWrite reports whether the outcome of r is no write: r has no mutation,
// no mark, no bitmap edit, and no operation on a Stream. Such a request gets
// the conflict check only, and makes no entry. There are two exceptions, each
// of which makes an entry: a request whose fence writes, and a request whose
// CatalogChange has a Target. The entry of the latter carries the Target as
// its catalog version with no mutation, so that the catalog version advances
// when a change of the catalog leaves every value as it was. A CatalogChange
// without a Target makes no entry. The outcome of a transaction that failed
// is no write, so that the failure is returned only when what the transaction
// read is still current.
func (r Request) NoWrite() bool {
	return len(r.Mutations) == 0 && len(r.Marks) == 0 && len(r.BitmapEdits) == 0 &&
		len(r.StreamOps) == 0
}

// StreamOp is an operation on a Stream of a commit request: a StreamEmit, a
// StreamTruncate, a StreamPurgeTenant, a StreamExpire, a StreamPromote, a
// StreamCancel, a StreamExtend, or an operation on a Consumer of a Stream or
// on a Queue: a ConsumerDeliver, a ConsumerSettle, a ConsumerExpire, a
// ConsumerBackfill, a ConsumerRedrive, a ConsumerDeleteDLQ, a
// ConsumerInsertDLQ, or a ConsumerSeek, or an operation on the automatic
// firing of a Schedule: a ScheduleFire or a ScheduleLiquidate, or an
// operation of EMIT ASYNC INTO: an OutboxEmit, an OutboxDeliver, an
// OutboxAck, an OutboxRetireDedup, an OutboxClearPendingRetire, an
// OutboxDiscard, an OutboxDrop, an OutboxRecordCutoff, or an OutboxSweep. A
// Queue is a Stream and its one Consumer with the object ID of the Queue:
// StreamLimits.IsQueue says it. So is a Schedule, whose Stream holds its
// ticks: StreamLimits.IsSchedule says it.
//
// Each operation states what it is with its methods, and AcceptStreamOp
// gives it to the method of a StreamOpVisitor for its type, so that a
// decision that differs for each type handles every type.
type StreamOp interface {
	// StreamID returns the Stream of the operation. ok is false for an
	// operation on no one Stream: an operation of EMIT ASYNC INTO other
	// than OutboxDeliver, and a TenantPurge.
	StreamID() (id logentry.StreamID, ok bool)
	// IsOutbox reports whether the operation is an operation of EMIT ASYNC
	// INTO.
	IsOutbox() bool
	// RunsAlone reports whether the operation is the one operation of its
	// request, which has no mutation and no mark either: a ConsumerDeliver,
	// a ConsumerExpire, a ConsumerBackfill, a ScheduleFire, and each
	// operation of EMIT ASYNC INTO but OutboxEmit.
	RunsAlone() bool
	// IsTransitionOnly reports whether the operation is a change over time
	// of the Streams, the Consumers, the Schedules, or the outbox, which
	// makes no entry when it changes nothing: a StreamExpire, a
	// StreamPromote, and each operation that RunsAlone.
	IsTransitionOnly() bool
	// PreEmitExpiry returns the limits of the Stream of an operation that
	// adds events to it after the events that are too old are deleted: a
	// StreamEmit, and an OutboxDeliver. ok is false for another operation.
	PreEmitExpiry() (limits StreamLimits, ok bool)
	// AssignsEmit reports whether the Adjudicator gives the operation an
	// event, which Finalized.Emits and Answer.Emits hold: a StreamEmit, a
	// ConsumerInsertDLQ, and an OutboxEmit.
	AssignsEmit() bool
	// DefaultDiskFullPolicy returns the compile-time DISK_FULL admission
	// policy for this operation when a pure StreamOp request leaves
	// Request.DiskFullPolicy unset.
	DefaultDiskFullPolicy() DiskFullPolicy
	// AcceptStreamOp calls the method of v for the type of the operation.
	AcceptStreamOp(v StreamOpVisitor) error
	isStreamOp()
}

// StreamEmit adds one event to a Stream. The Adjudicator gives the event its
// sequence number, after the last one of the Stream on the shard, and its
// times: its emitted_at is the leader time of the entry, and its visible_at
// the time that Schedule gives. Before it adds the event, it deletes the
// events of the Stream that Limits says are too old, and it makes room for
// the event within the size limits, or rejects the request. An EMIT reads
// nothing, so two EMITs to one Stream at the same time both commit, one
// after the other.
//
// An event whose visible_at is after the commit time is scheduled: it is
// committed, and not visible until visible_at. An event with a name
// (Event.HasName) has a Schedule. When the tenant of the event has a
// scheduled event with the same name in the Stream, the request fails with
// NAMED_EVENT_EXISTS, or the event is not emitted with
// Schedule.IgnoreConflict.
type StreamEmit struct {
	Stream logentry.StreamID
	// Name is the validated name of the Stream or the Queue with its
	// namespace, which an error of the event names.
	Name dberr.Ident
	// Limits are the limits of the Stream, from the catalog that built the
	// request. Each StreamEmit of one Stream in a request has the same.
	Limits StreamLimits
	// Event is the event. The Adjudicator sets its Seq, EmittedAt, and
	// VisibleAt.
	Event logentry.StreamEvent
	// Schedule is when the event becomes visible. The zero Schedule makes
	// it visible at the commit.
	Schedule Schedule
	// TickAtCommit says that the event is a tick (Event.HasTick) whose
	// scheduled time is the commit time: the Adjudicator sets its
	// ScheduledAt to its emitted_at.
	TickAtCommit bool
}

// Schedule is when the event of a StreamEmit becomes visible, and what a
// scheduled event has.
type Schedule struct {
	Kind ScheduleKind
	// AtMicros is the time of ScheduleAt, and AfterMicros the period of
	// ScheduleAfter, in microseconds. The event becomes visible at the
	// commit when that time is not after the commit time, or when that
	// period is not more than 0.
	AtMicros    ids.EpochMicros
	AfterMicros ids.DurationMicros
	// LatestMicros is the latest visible_at, in microseconds since the
	// Unix epoch: the end of the range of TIMESTAMP. When the commit time
	// plus the period of ScheduleAfter is after it, the request fails with
	// VALUE_OUT_OF_RANGE.
	LatestMicros ids.EpochMicros
	// Token is the token of the receipt of the event.
	Token uint64
	// IgnoreConflict says what an EMIT with a name does when the tenant has
	// a scheduled event with the same name: emit no event when it is true,
	// and fail the request otherwise.
	IgnoreConflict bool
}

// ScheduleKind is the kind of a Schedule.
type ScheduleKind uint8

// The kinds of the Schedules.
const (
	// ScheduleNone makes the event visible at the commit, and gives it no
	// receipt.
	ScheduleNone ScheduleKind = iota
	// ScheduleAt is VISIBLE AT: the event becomes visible at AtMicros.
	ScheduleAt
	// ScheduleAfter is VISIBLE AFTER: the event becomes visible
	// AfterMicros after the commit time.
	ScheduleAfter
)

// StreamLimits are the limits of the events that a Stream keeps on a shard.
// A limit that the Stream does not have holds no value.
type StreamLimits struct {
	// MaxAge is how long the Stream keeps an event after it became
	// visible. It is more than 0.
	MaxAge opt.Val[ids.DurationMicros]
	// MaxSize is the most bytes of events that the Stream keeps on the
	// shard, and MaxSizePerTenant the most that it keeps for one tenant.
	// The bytes of an event are logentry.StreamEvent.Size.
	MaxSize          opt.Val[uint64]
	MaxSizePerTenant opt.Val[uint64]
	// DropOldest says what an EMIT does when a size limit has no room for
	// its event: delete the oldest events until it fits, when it is true,
	// and reject the request otherwise.
	DropOldest bool
	// IsQueue says that the Stream is a Queue: its events wait for a
	// delivery by the Queue when they become visible, and leave it when
	// they are settled or move to its DLQ. A Queue has no max_age and
	// rejects an EMIT that a size limit has no room for.
	IsQueue bool
	// IsSchedule says that the Queue is a Schedule (IsQueue is then true):
	// its events are ticks, with no tenant, no column, no ordering key, no
	// name, no headers, and no schedule, and each event that the Stream
	// takes is a tick.
	IsSchedule bool
}

// StreamTruncate deletes the events of one tenant of a Stream, or the events
// of the Stream with no tenant when Tenant is NoTenant. It keeps the
// sequence numbers of the Stream: the next event gets a higher number than
// the events that it deleted.
type StreamTruncate struct {
	Stream logentry.StreamID
	Tenant keyspace.Tenant
}

// StreamPurgeTenant deletes the events of the tenant Tenant of the tenant
// type TenantTypeID of a Stream, and every key of the Stream that holds the
// tenant. It keeps the sequence numbers of the Stream, as StreamTruncate
// does.
type StreamPurgeTenant struct {
	Stream       logentry.StreamID
	TenantTypeID ids.TenantTypeID
	Tenant       string
}

// StreamExpire deletes the events of a Stream on the shard that have been
// visible for MaxAgeMicros or longer at the leader time of the entry, from
// the oldest, as a StreamEmit to a Stream with that max_age does, and at most
// MaxExpiredEvents of them. MaxAgeMicros is more than 0. A request whose
// StreamOps are only StreamExpire, and that has nothing else to write, makes
// no entry when no event is expired, as StreamPromote says.
type StreamExpire struct {
	Stream       logentry.StreamID
	MaxAgeMicros ids.DurationMicros
}

// MaxExpiredEvents is the most events that one StreamExpire deletes.
const MaxExpiredEvents = 1000

// StreamPromote makes the scheduled events of a Stream on the shard whose
// visible_at is at or before the leader time of the entry visible, in the
// order of their visible_at and then of their sequence numbers, at most
// MaxPromotedEvents of them. Their bytes stay at their positions in the
// Stream layer. A request whose
// StreamOps are only StreamExpire and StreamPromote, and that has nothing
// else to write, makes no entry when no event changes. Its answer is then
// Committed with the LSN of the last entry that made the events of its
// Streams visible before it, or with the LSN 0 when there was none.
type StreamPromote struct {
	Stream logentry.StreamID
}

// MaxPromotedEvents is the most events that one StreamPromote makes
// visible.
const MaxPromotedEvents = 1000

// StreamCancel deletes the scheduled event of a Stream with the event ID
// EventID, of the tenant Tenant, or with no tenant when Tenant is NoTenant.
// When the shard has no such event that is still scheduled, or its receipt
// has another token than Token, the request fails with RECEIPT_INVALID
// carrying the objectType and objectName metadata of Target.
type StreamCancel struct {
	Stream  logentry.StreamID
	Tenant  keyspace.Tenant
	EventID [16]byte
	Token   uint64
	Target  ReceiptTarget
}

// StreamExtend moves the visible_at of the scheduled event of a Stream with
// the event ID EventID, of the tenant Tenant, or with no tenant when
// Tenant is NoTenant, to the leader time of the entry plus the period of its
// VISIBLE AFTER. When the shard has no such event that is still scheduled,
// its receipt has another token than Token, or the event has no period
// because it came from VISIBLE AT, the request fails with RECEIPT_INVALID
// carrying the objectType and objectName metadata of Target.
// When the new visible_at is after LatestMicros, the end of the range of
// TIMESTAMP, it fails with VALUE_OUT_OF_RANGE.
type StreamExtend struct {
	Stream       logentry.StreamID
	Tenant       keyspace.Tenant
	EventID      [16]byte
	Token        uint64
	LatestMicros ids.EpochMicros
	Target       ReceiptTarget
}

// ConsumerDeliver delivers at most Max events of the Consumer Consumer of
// the Stream Stream on the shard, more than 0 and at most
// MaxDeliveredEvents: one event for each tenant in turn, the event of the
// earliest place among its events whose redelivery is due and the first of
// its events that wait for a delivery. With a Tenant other than NoTenant,
// it delivers the events of the tenant Tenant alone, and
// the turn of the other tenants does not move. The answer has the
// deliveries, and More when the Consumer can deliver more events now. A
// request of ConsumerDeliver has no other operation, and makes no entry
// when it delivers nothing.
type ConsumerDeliver struct {
	Stream   logentry.StreamID
	Consumer ids.ObjectID
	Max      int
	Tenant   keyspace.Tenant
}

// MaxDeliveredEvents is the most events that one ConsumerDeliver delivers.
const MaxDeliveredEvents = 1000

// SettleAction is what a ConsumerSettle does with a delivery.
type SettleAction uint8

// The actions of a ConsumerSettle.
const (
	// SettleAck completes the event.
	SettleAck SettleAction = iota + 1
	// SettleNak makes the event wait for a redelivery, or moves it to the
	// DLQ when its deliveries reached max_deliver.
	SettleNak
	// SettleTerm moves the event to the DLQ.
	SettleTerm
	// SettleExtend moves the deadline of the delivery to the leader time of
	// the entry plus the ack_wait of the delivery.
	SettleExtend
	// SettleDefer makes the event wait for its next delivery for the delay
	// of the settlement, which does not count in its deliveries, or moves
	// it to the DLQ when its DEFERs reached max_defer.
	SettleDefer
)

// ConsumerSettle settles the delivery of the event with the event ID
// EventID, of the tenant Tenant, or with no tenant when Tenant is NoTenant,
// to the Consumer Consumer of the Stream Stream: the delivery that the
// receipt with SeekEpoch and Token names. When that delivery is not in
// progress at the leader time of the entry, the request fails with
// RECEIPT_INVALID carrying the objectType and objectName metadata of Target.
// When the new deadline of a SettleExtend is after LatestMicros, the end of
// the range of TIMESTAMP, it fails with VALUE_OUT_OF_RANGE.
type ConsumerSettle struct {
	Stream    logentry.StreamID
	Consumer  ids.ObjectID
	Tenant    keyspace.Tenant
	EventID   [16]byte
	SeekEpoch uint64
	Token     uint64
	Action    SettleAction
	// Delay is the delay of a NAK or a DEFER, from 0 up to
	// MaxNakDelayMicros. A NAK with no delay waits for the backoff of the
	// Consumer. A DEFER has a delay.
	Delay opt.Val[ids.DurationMicros]
	// Reason is the reason of a NAK, a DEFER, or a TERM, which the DLQ
	// keeps as the last error.
	Reason opt.Val[string]
	// LatestMicros is the latest deadline of a SettleExtend, in
	// microseconds since the Unix epoch.
	LatestMicros ids.EpochMicros
	Target       ReceiptTarget
}

// MaxNakDelayMicros is the longest delay of a NAK or a DEFER, and
// MaxReasonBytes the longest reason of a NAK, a DEFER, or a TERM.
const (
	MaxNakDelayMicros = 24 * 60 * 60 * 1_000_000
	MaxReasonBytes    = 1 << 10
)

// ConsumerExpire runs the changes over time of the Consumer Consumer of the
// Stream Stream on the shard: the deliveries whose ack_wait passed wait for
// a redelivery or move to the DLQ, the events of the DLQ that are older
// than its dead_letter_max_age leave it, and the oldest events of the DLQ
// leave it for dead_letter_max_bytes_per_tenant and dead_letter_max_bytes,
// after an ALTER that lowered one of them. One entry changes at most
// MaxExpiredEvents events, and the answer has More when more are due. A
// request of ConsumerExpire has no other operation, and makes no entry when
// nothing is due.
type ConsumerExpire struct {
	Stream   logentry.StreamID
	Consumer ids.ObjectID
}

// ConsumerBackfill gives the Consumer Consumer of the Stream Stream the
// events of the shard that were visible before the Consumer was on the
// shard and that it takes: the events from its start_at. After that, it gives each tenant the rest of the events of its last
// ConsumerSeek. One entry gives at most MaxBackfilledEvents events, and the
// answer has More until the Consumer took every such event. A request of
// ConsumerBackfill has no other operation, and makes no entry when it
// changes nothing.
type ConsumerBackfill struct {
	Stream   logentry.StreamID
	Consumer ids.ObjectID
}

// DeadLetter names an event in the DLQ of a Consumer by the key of the
// event there: the time at which it moved to the DLQ, in microseconds since
// the Unix epoch, and its event ID.
type DeadLetter struct {
	DeadLetteredAt ids.EpochMicros
	EventID        [16]byte
}

// ConsumerRedrive moves the events Items from the DLQ of the Consumer
// Consumer of the Stream Stream, of the tenant Tenant, or with no tenant
// when Tenant is NoTenant, back to the events that wait for a delivery by
// the Consumer, as one REDRIVE does: after every event that waits for a
// delivery before the commit, in the order of their sequence numbers. Each
// event keeps its position in the Stream layer until it is settled or
// deleted, also when the Stream deletes it, and its deliveries and its
// DEFERs start again from 0. The events of a Queue count in its size
// limits again: the request fails with BUFFER_FULL or
// TENANT_QUOTA_EXCEEDED when they have no room.
//
// The transaction read the DLQ where the events are, so a commit after its
// snapshot that changed them is a conflict. Only an earlier operation of
// the same request can remove an event from the DLQ before the
// ConsumerRedrive: a move to the DLQ whose dead_letter_max_bytes_per_tenant
// or dead_letter_max_bytes deletes the oldest events. The ConsumerRedrive
// skips such an event.
type ConsumerRedrive struct {
	Stream   logentry.StreamID
	Consumer ids.ObjectID
	Tenant   keyspace.Tenant
	Items    []DeadLetter
}

// ConsumerDeleteDLQ deletes the events Items from the DLQ of the Consumer
// Consumer of the Stream Stream, of the tenant Tenant, or with no tenant
// when Tenant is NoTenant, as one DELETE FROM dead_letters() does. The
// position of an event in the Stream layer is deleted when nothing else
// holds it. It skips an event that is no longer in the DLQ, as
// ConsumerRedrive does.
type ConsumerDeleteDLQ struct {
	Stream   logentry.StreamID
	Consumer ids.ObjectID
	Tenant   keyspace.Tenant
	Items    []DeadLetter
}

// SeekTo is where a ConsumerSeek moves a Consumer.
type SeekTo uint8

// The places of a ConsumerSeek.
const (
	// SeekEarliest takes again every event that the Stream keeps.
	SeekEarliest SeekTo = iota + 1
	// SeekLatest takes only the events that become visible after the
	// commit.
	SeekLatest
	// SeekTime takes again the events whose visible_at is
	// ConsumerSeek.TimeMicros or after it.
	SeekTime
	// SeekSeq takes again the events whose sequence number is
	// ConsumerSeek.Seq or more.
	SeekSeq
)

// ConsumerSeek moves the Consumer Consumer of the Stream Stream,
// for the tenant Tenant, or for the events with no tenant when Tenant is
// NoTenant, to the place To, as one SEEK CONSUMER does. At the commit, the
// Consumer forgets the events of the tenant in process and that wait for a
// delivery, and the receipts of their deliveries become invalid. Then the
// visible events of the tenant from the place, of the filter of the
// Consumer, and not in its DLQ, wait for a delivery, and the events that
// become visible later wait when they are at the place or after it. The
// entry of the commit gives at most MaxSeekEvents events, and the
// ConsumerBackfills of the Consumer give the rest. The DLQ does not change.
type ConsumerSeek struct {
	Stream   logentry.StreamID
	Consumer ids.ObjectID
	Tenant   keyspace.Tenant
	To       SeekTo
	// TimeMicros is the visible_at of SeekTime, in microseconds since the
	// Unix epoch, and Seq the sequence number of SeekSeq.
	TimeMicros ids.EpochMicros
	Seq        ids.StreamSeq
}

// ConsumerInsertDLQ puts the event Event in the DLQ of the Consumer
// Consumer of the Stream Stream, as one row of INSERT INTO dead_letters()
// does: the event gets a sequence number and a position of the Stream, the
// commit time as its times, and the reason, the last error, and the counts
// of the request. No Consumer delivers it, and the Stream does not keep it:
// the DLQ alone holds its position. The answer gives what the Adjudicator
// gave the event in Answer.Emits.
type ConsumerInsertDLQ struct {
	Stream   logentry.StreamID
	Consumer ids.ObjectID
	// Event is the event, with its event ID, its tenant, and its parts. The
	// Adjudicator gives its sequence number and its times.
	Event        logentry.StreamEvent
	Reason       consumerkey.DeadLetterReason
	LastError    opt.Val[string]
	DeliverCount uint64
	DeferCount   uint64
	RedriveCount uint64
}

// ScheduleFire runs the automatic firing of the Schedule Schedule at the
// leader time of the entry: when a scheduled time of its cron expression
// passed after the last one that the state of its firing counted, it adds
// one tick for the latest of them, counts the others as skipped, or counts
// them all as skipped when the tick of its last firing is not settled. It
// adds nothing and waits while the ticks that are not settled leave no room
// for a tick, and it does nothing while the Schedule is paused. The answer
// has the next scheduled time in NextDue, when the firing does not wait. A
// request of ScheduleFire has no other operation, and makes no entry when it
// changes nothing.
type ScheduleFire struct {
	Schedule ids.ObjectID
}

// ScheduleLiquidate counts as skipped the scheduled times of the cron
// expression OldCron in the zone OldTimeZone that passed after the anchor
// OldAnchorMicros and the last time that the state of the firing of the
// Schedule Schedule counted, up to UpToMicros, and ends its wait for room.
// A change of the catalog that pauses the Schedule, or that gives it a new
// cron expression or time zone, has it: the times before the change that no
// tick took are counted once, with the rule that the Schedule had.
type ScheduleLiquidate struct {
	Schedule                    ids.ObjectID
	OldCron, OldTimeZone        string
	OldAnchorMicros, UpToMicros ids.EpochMicros
}

// Delivery is one delivery of an event to a Consumer, which a
// ConsumerDeliver made.
type Delivery struct {
	Stream logentry.StreamID
	// Pos is the position of the event in the Stream layer, which holds its
	// bytes.
	Pos     uint64
	EventID [16]byte
	Tenant  keyspace.Tenant
	Seq     ids.StreamSeq
	// EmittedAt is the commit time of the event, in microseconds since the
	// Unix epoch.
	EmittedAt   ids.EpochMicros
	OrderingKey opt.Val[string]
	// DeliverCount counts the deliveries of the event without the
	// deliveries after a DEFER, DeferCount its DEFERs, and RedriveCount the
	// times that the event came back from the DLQ.
	DeliverCount uint64
	DeferCount   uint64
	RedriveCount uint64
	// AckWaitMicros is the ack_wait of the delivery, and MaxDeliver is the
	// max_deliver of the Consumer, Queue, or Schedule at the delivery.
	AckWaitMicros ids.DurationMicros
	MaxDeliver    uint64
	Receipt       string
}

// Finalized is what Finalize gets: the commit time and causal commit position
// of the entry, and what the Adjudicator gave each StreamEmit,
// ConsumerInsertDLQ, and OutboxEmit of the request, in the order of the
// StreamOps.
type Finalized struct {
	CommitTime time.Time
	CommitPos  CommitPos
	Emits      []AssignedEmit
}

// AssignedEmit is what the Adjudicator gave the event of a StreamEmit, of a
// ConsumerInsertDLQ, or of an OutboxEmit. The event of an OutboxEmit gets
// its EmittedAt alone: the receiver gives it its sequence number and its
// visible_at.
type AssignedEmit struct {
	EventID [16]byte
	// Ignored is true when the StreamEmit emitted no event, because its
	// tenant had a scheduled event with the same name and the StreamEmit
	// ignores the conflict. The other fields are then zero.
	Ignored bool
	Seq     ids.StreamSeq
	// EmittedAt is the commit time of the entry, truncated to the
	// microsecond, and VisibleAt the time from which the event is visible.
	EmittedAt time.Time
	VisibleAt time.Time
	// Receipt is the receipt of the event of a StreamEmit with a Schedule,
	// or empty for one with the zero Schedule. It is invalid at once when
	// the event became visible at the commit.
	Receipt string
}

// BitmapEdit applies bit sets and clears (offsets 0..4095) to one 4,096-bit
// forward bitmap index chunk at Key. Shared is true when the chunk is of a
// SHARED table, so that its bytes count in the data of the SHARED tables.
type BitmapEdit struct {
	Key    []byte
	Set    []uint16
	Clear  []uint16
	Shared bool
}

// ReadState opens a read of a state at the LSN from or after it, which the
// caller closes. The Adjudicator reads with one such read each key and each
// range of the state of the Streams that one round of its reads needs and
// that it does not hold.
type ReadState func(ctx context.Context, from logentry.LSN) (StateRead, error)

// StateRead is a read of one state, as ReadState opens it.
type StateRead interface {
	// LSN returns the LSN of the state.
	LSN() logentry.LSN
	// Get returns the value at key, which holds no value when the key does
	// not exist. A key can hold an empty value. The caller can keep the
	// value.
	Get(key []byte) (opt.Val[[]byte], error)
	// Scan returns the first keys of the range from lower up to upper, at
	// most limit of them, and their values, in the order of the keys. The
	// caller can keep them.
	Scan(lower, upper []byte, limit int) ([]KeyValue, error)
	// Close ends the read.
	Close() error
}

// KeyValue is a key and its value.
type KeyValue struct {
	Key, Value []byte
}

// ReadChunk reads the value at key in a state at the LSN from or after it:
// the value, which holds no value when the key does not exist, and the LSN
// of the state that it read. The Adjudicator reads with it the canonical
// encoded 4,096-bit bitmap chunks and the counters that it does not hold.
type ReadChunk func(ctx context.Context, key []byte, from logentry.LSN) (value opt.Val[[]byte], at logentry.LSN, err error)

// Range is the keys from Lower up to Upper, as opaque bytes. Lower is in the
// range, and Upper is not. A nil Upper is after every key.
//
// A read of Reads or SharedReads can also be a reverse bitmap read: the
// reverse keys of one index and tenant of the rows of ReverseRows, under
// ReversePrefix, as keyspace.BitmapReversePrefix gives it. Such a read holds
// only those keys, and Lower and Upper are the range from the key of the
// smallest of the rows up to and including the key of the largest, which
// holds them. ReverseRead makes it. A write into the range conflicts with
// the read only when it writes the reverse key of one of the rows. The
// writes of a request and the history hold no reverse bitmap read.
type Range struct {
	Lower, Upper []byte
	// ReversePrefix is the prefix of the reverse keys of a reverse bitmap
	// read, and nil for another range.
	ReversePrefix []byte
	// ReverseRows is the non-empty set of the row IDs of a reverse bitmap
	// read, and nil for another range. No one changes it after ReverseRead.
	ReverseRows *bitmap.RoaringBitmap
}

// ReverseRead returns the reverse bitmap read of the rows of rows under the
// reverse prefix prefix. rows is not empty, and the read keeps it: the caller
// does not change it after the call.
func ReverseRead(prefix []byte, rows *bitmap.RoaringBitmap) Range {
	lo, _ := rows.Minimum()
	hi, _ := rows.Maximum()
	span := tablekey.BitmapReverseRowSpan(prefix, ids.RowID(lo), ids.RowID(hi))
	return Range{Lower: span.Start, Upper: span.End, ReversePrefix: prefix, ReverseRows: rows}
}

// Point returns the range of key alone: Upper is key with a zero byte after
// it, the first key after key. Lower and Upper share one copy of key.
func Point(key []byte) Range {
	buf := make([]byte, len(key)+1)
	copy(buf, key)
	return Range{Lower: buf[:len(key):len(key)], Upper: buf}
}

// Mark is the write of a value that the commit order fixes. The Adjudicator
// fills the value when it appends the entry: the entry writes at Key the
// bytes of Prefix, then the value, then the value plus each number of Plus,
// in the order of Plus, and then the bytes of Suffix. Each number has the
// encoding of its Value. So no code of the Query Processor runs while the
// Adjudicator decides a commit, and the Adjudicator knows no format of a
// value except the encodings of the numbers.
type Mark struct {
	Key    []byte
	Prefix []byte
	Value  Value
	Plus   []uint64
	Suffix []byte
}

// Value is a value that the commit order fixes.
type Value uint8

// The values that a mark can hold.
const (
	// HighestObjectID is the highest object ID that the Adjudicator gave,
	// as an unsigned varint. Each entry after the entry of the mark holds
	// the same ID or a higher one, so the counter of the object IDs does
	// not go back in LSN order.
	HighestObjectID Value = iota + 1
	// LeaderTime is the leader time of the entry, in nanoseconds since the
	// Unix epoch, as 8 bytes in big-endian order. The leader time of an
	// entry is the commit time of its transactions.
	LeaderTime
	// Counter is the value of the counter whose key is the key of the mark,
	// as an unsigned varint: at least the highest number that the
	// Adjudicator gave from the counter, or that it raised the counter to.
	// Each entry after the entry of the mark holds the same value or a
	// higher one, unless an entry between them deleted the key. When an
	// entry before the entry of the mark deleted the key after the number
	// was given, the mark writes nothing.
	Counter
	// MarkCommitPos writes the leader time of the entry, the leader time plus
	// each number of Plus, and the fixed-size CommitPos of the entry, between
	// Prefix and Suffix.
	MarkCommitPos
)

// LeaderTimeBytes is the size of a number of a mark of LeaderTime.
const LeaderTimeBytes = 8

// CommitPosBytes is the fixed encoded byte size of a CommitPos:
// LSN (8) + has_ref (1) + RefLSN (8) + CatalogVersion (8) + ShardMapEpoch (8).
const CommitPosBytes = 8 + 1 + 8 + 8 + 8

// CommitPos identifies the causal position of a committed entry on its shard.
type CommitPos struct {
	LSN            logentry.LSN
	RefLSN         opt.Val[logentry.LSN]
	CatalogVersion ids.CatalogVersion
	ShardMapEpoch  ids.ShardMapEpoch
}

// AppendCommitPos appends p in big-endian fixed format (CommitPosBytes bytes)
// to dst.
func AppendCommitPos(dst []byte, p CommitPos) []byte {
	dst = binary.BigEndian.AppendUint64(dst, uint64(p.LSN))
	if ref, ok := p.RefLSN.Get(); ok {
		dst = append(dst, 1)
		dst = binary.BigEndian.AppendUint64(dst, uint64(ref))
	} else {
		dst = append(dst, 0)
		dst = binary.BigEndian.AppendUint64(dst, 0)
	}
	dst = binary.BigEndian.AppendUint64(dst, uint64(p.CatalogVersion))
	return binary.BigEndian.AppendUint64(dst, uint64(p.ShardMapEpoch))
}

// EncodeCommitPos encodes p in big-endian fixed format (CommitPosBytes bytes).
func EncodeCommitPos(p CommitPos) []byte {
	return AppendCommitPos(make([]byte, 0, CommitPosBytes), p)
}

// DecodeCommitPos decodes a fixed-size CommitPos from b.
func DecodeCommitPos(b [CommitPosBytes]byte) (CommitPos, error) {
	p := CommitPos{
		LSN:            logentry.LSN(binary.BigEndian.Uint64(b[0:8])),
		CatalogVersion: ids.CatalogVersion(binary.BigEndian.Uint64(b[17:25])),
		ShardMapEpoch:  ids.ShardMapEpoch(binary.BigEndian.Uint64(b[25:33])),
	}
	refRaw := logentry.LSN(binary.BigEndian.Uint64(b[9:17]))
	switch b[8] {
	case 0:
		if refRaw != 0 {
			return CommitPos{}, fmt.Errorf("decode commit position: absent ref LSN has non-zero payload %d", refRaw)
		}
	case 1:
		p.RefLSN = opt.Some(refRaw)
	default:
		return CommitPos{}, fmt.Errorf("decode commit position: invalid has_ref flag %d", b[8])
	}
	return p, nil
}

// EncodedLen returns the most bytes that the value of m can have: the size
// of the value for a mark of LeaderTime or MarkCommitPos, whose numbers have a
// fixed size, and the size with the longest unsigned varint of each number
// otherwise.
func (m Mark) EncodedLen() int {
	switch m.Value {
	case LeaderTime:
		return len(m.Prefix) + (1+len(m.Plus))*LeaderTimeBytes + len(m.Suffix)
	case MarkCommitPos:
		return len(m.Prefix) + (1+len(m.Plus))*LeaderTimeBytes + CommitPosBytes + len(m.Suffix)
	case HighestObjectID, Counter:
		return len(m.Prefix) + (1+len(m.Plus))*binary.MaxVarintLen64 + len(m.Suffix)
	default:
		return len(m.Prefix) + (1+len(m.Plus))*binary.MaxVarintLen64 + len(m.Suffix)
	}
}

// FillLeaderTime returns the value that m, a mark of LeaderTime, writes for
// an entry with the leader time at, as the Adjudicator fills it: Prefix,
// then the time, then the time plus each number of Plus, each in
// nanoseconds since the Unix epoch as 8 bytes in big-endian order, and then
// the suffix: suffix when it has a value, and Suffix otherwise.
func (m Mark) FillLeaderTime(at time.Time, suffix opt.Val[[]byte]) []byte {
	tail, ok := suffix.Get()
	if !ok {
		tail = m.Suffix
	}
	v := uint64(at.UnixNano())
	value := make([]byte, 0, len(m.Prefix)+(1+len(m.Plus))*LeaderTimeBytes+len(tail))
	value = binary.BigEndian.AppendUint64(append(value, m.Prefix...), v)
	for _, plus := range m.Plus {
		value = binary.BigEndian.AppendUint64(value, v+plus)
	}
	return append(value, tail...)
}

// FillCommitPos returns the value that m, a mark of MarkCommitPos, writes for
// an entry with leader time at and causal position pos: Prefix, then the time,
// then the time plus each number of Plus, then the fixed-size CommitPos, and
// then suffix when it has a value, or Suffix otherwise.
func (m Mark) FillCommitPos(at time.Time, pos CommitPos, suffix opt.Val[[]byte]) []byte {
	tail, ok := suffix.Get()
	if !ok {
		tail = m.Suffix
	}
	v := uint64(at.UnixNano())
	value := make([]byte, 0, len(m.Prefix)+(1+len(m.Plus))*LeaderTimeBytes+CommitPosBytes+len(tail))
	value = binary.BigEndian.AppendUint64(append(value, m.Prefix...), v)
	for _, plus := range m.Plus {
		value = binary.BigEndian.AppendUint64(value, v+plus)
	}
	value = AppendCommitPos(value, pos)
	return append(value, tail...)
}

// EncodeCounter returns the value that m, a mark of Counter or
// HighestObjectID, writes for v: Prefix, then v, then v plus each number of
// Plus, each as an unsigned varint, and then Suffix.
func (m Mark) EncodeCounter(v uint64) []byte {
	value := make([]byte, 0, m.EncodedLen())
	value = binary.AppendUvarint(append(value, m.Prefix...), v)
	for _, plus := range m.Plus {
		value = binary.AppendUvarint(value, v+plus)
	}
	return append(value, m.Suffix...)
}

// DecodeLeaderTime reads a number of a mark of LeaderTime.
func DecodeLeaderTime(b [LeaderTimeBytes]byte) time.Time {
	return time.Unix(0, int64(binary.BigEndian.Uint64(b[:])))
}

// CounterDeleted is the failure of a take of a number of a counter by a
// transaction when an entry after the snapshot of the transaction deleted
// the counter, such as the entry of PURGE TENANT. The counter then gives its
// numbers from 1 again, and the snapshot can still have rows with those
// numbers, which the entry deleted, so the transaction cannot commit. Deleted
// is the LSN of the last entry that deleted the counter: a snapshot at it or
// after it has none of those rows.
type CounterDeleted struct {
	Deleted logentry.LSN
}

func (e CounterDeleted) Error() string {
	return "an entry after the snapshot of the transaction deleted the counter of an AUTO_INCREMENT column"
}

// ReadCounter reads a counter in a state at the LSN from or after it: the
// value of the counter, which is 0 when the state has no counter, and the
// LSN of the state that it read.
type ReadCounter func(from logentry.LSN) (value uint64, at logentry.LSN, err error)

// CounterRaise is a raise of the counter of an AUTO_INCREMENT column at the
// commit of a request: Key is the key of the counter, whose mark of the value
// Counter is among the Marks of the request, Limit is the highest number of
// the counter, and Floor, from 1 up to Limit, is the number to which the
// commit raises the counter. When the request commits, the counter gives
// only numbers above Floor after it, and the mark of the counter writes
// Floor or more. A request that does not commit raises no counter.
type CounterRaise struct {
	Key          []byte
	Limit, Floor uint64
}

// CounterTake is one slot of an atomic compare-and-take batch across counters:
// Mark writes the counter with the value Counter, Limit is its highest number,
// Floor is the floor the transaction would apply before taking, and Want is the
// provisional number the caller expects the take to yield.
type CounterTake struct {
	Mark               Mark
	Limit, Floor, Want uint64
}

// CounterTakeOutcome is the sealed outcome of TakeNumbersIfMatch.
type CounterTakeOutcome interface {
	counterTakeOutcome()
}

// CounterTakesMatched reports that every slot matched its Want and every
// counter in the batch was committed atomically. Values holds the final
// simulated value of each counter from SimulateCounterTakes (nil when takes
// is empty).
type CounterTakesMatched struct {
	Values map[string]uint64
}

func (CounterTakesMatched) counterTakeOutcome() {}

// CounterTakesFull reports that the slot at Index would exceed its limit and
// no counter was mutated.
type CounterTakesFull struct {
	Index int
}

func (CounterTakesFull) counterTakeOutcome() {}

// CounterTakesMismatch reports that at least one slot did not match its Want,
// no counter was mutated, and Observed holds the current taken value of each
// slot's counter before the simulated batch (len(Observed) == len(takes)).
type CounterTakesMismatch struct {
	Observed []uint64
}

func (CounterTakesMismatch) counterTakeOutcome() {}

// UseTakeLimit returns takeLimit unchanged for callers of SimulateCounterTakes
// that impose no stricter limit than CounterTake.Limit.
func UseTakeLimit(_ string, takeLimit uint64) uint64 { return takeLimit }

// SimulateCounterTakes evaluates takes against the initial taken values in
// base without mutating base. limitOf must be non-nil and returns the effective
// limit for each slot given its counter key and tk.Limit. For each slot i,
// from is max(current, tk.Floor). If from >= limit, it returns
// CounterTakesFull{Index: i}. If from+1 != tk.Want, it returns
// CounterTakesMismatch with Observed holding base of every slot
// (len(Observed) == len(takes)). If every slot matches, it returns
// CounterTakesMatched with Values holding the final simulated values.
func SimulateCounterTakes(takes []CounterTake, base map[string]uint64, limitOf func(key string, takeLimit uint64) uint64) CounterTakeOutcome {
	if len(takes) == 0 {
		return CounterTakesMatched{}
	}
	sim := maps.Clone(base)
	if sim == nil {
		sim = make(map[string]uint64, len(takes))
	}
	for i, tk := range takes {
		k := string(tk.Mark.Key)
		limit := limitOf(k, tk.Limit)
		from := max(sim[k], tk.Floor)
		if from >= limit {
			return CounterTakesFull{Index: i}
		}
		next := from + 1
		if next != tk.Want {
			obs := make([]uint64, len(takes))
			for j, ot := range takes {
				obs[j] = base[string(ot.Mark.Key)]
			}
			return CounterTakesMismatch{Observed: obs}
		}
		sim[k] = next
	}
	return CounterTakesMatched{Values: sim}
}

// Save is a number that the counter of a mark must hold in a committed entry
// before the caller shows the number: the mark of the counter, of the value
// Counter, and the number.
type Save struct {
	Mark   Mark
	Number uint64
}

// Kind is the kind of an answer to a commit request.
type Kind uint8

// The kinds of the answers.
const (
	// Committed is the answer to a request that commits. For a request
	// with mutations, the Journal committed its entry at the LSN of the
	// answer. For a request with no write, no entry after its snapshot
	// wrote into its reads, and the LSN of the answer is 0.
	Committed Kind = iota + 1
	// Aborted is the answer to a request that does not commit. The answer
	// has the reason, and the LSN to read from: the state at that LSN has
	// the writes of every entry that the request conflicted with.
	Aborted
	// BuildAgain is the answer to a request whose mutations were built with
	// an older catalog than the last one. The Query Processor builds the
	// mutations again with the catalog of the answer, and sends the request
	// again. It does not read again.
	BuildAgain
	// Unknown is the answer to a request whose entry the Journal took, and
	// did not confirm. The entry may commit or not. The error of the answer
	// says why.
	Unknown
)

// Reason is the reason of an abort.
type Reason uint8

// The reasons of an abort.
const (
	// Conflict is the abort of a request when an entry after its snapshot
	// wrote into a range that it read.
	Conflict Reason = iota + 1
	// HistoryLimit is the abort of a request whose snapshot is before an
	// entry that the history dropped for its age or at its limit. The
	// Adjudicator no longer knows what that entry wrote.
	HistoryLimit
	// BeforeFloor is the abort of a request whose snapshot is before the
	// floor of the history: an entry of an earlier term can be after it.
	BeforeFloor
)

// NextDue holds the earliest deadlines left by a transition or held in
// memory for a Consumer: Date is the earliest wall-clock deadline (scheduled
// promotion, redelivery, schedule fire, or immediate size eviction),
// DeleteDate is the earliest age-deletion deadline gated by DeletableUpTo,
// and Mono is the earliest end of an ack_wait on clock.Mono.
type NextDue struct {
	Date       opt.Val[ids.EpochMicros]
	DeleteDate opt.Val[ids.EpochMicros]
	Mono       opt.Val[clock.Mono]
}

// Merge returns the earlier deadline of each kind from n and other.
func (n NextDue) Merge(other NextDue) NextDue {
	if d, ok := other.Date.Get(); ok {
		if cur, has := n.Date.Get(); !has || d < cur {
			n.Date = opt.Some(d)
		}
	}
	if d, ok := other.DeleteDate.Get(); ok {
		if cur, has := n.DeleteDate.Get(); !has || d < cur {
			n.DeleteDate = opt.Some(d)
		}
	}
	if m, ok := other.Mono.Get(); ok {
		if cur, has := n.Mono.Get(); !has || m.Before(cur) {
			n.Mono = opt.Some(m)
		}
	}
	return n
}

// IsZero reports whether none of Date, DeleteDate, or Mono holds a deadline.
func (n NextDue) IsZero() bool {
	return !n.Date.IsSome() && !n.DeleteDate.IsSome() && !n.Mono.IsSome()
}

// Answer is the answer to a commit request.
type Answer struct {
	Kind Kind
	// LSN is the LSN of the entry of Committed, the actual LSN of the entry of
	// Unknown when known, and the LSN to read from of Aborted.
	LSN logentry.LSN
	// Ticket is the Ticket of the entry of Committed, or the zero Ticket
	// when Committed has no entry. The caller of the commit releases the
	// entry with it. For Unknown produced by the Adjudicator, Ticket carries
	// the entry's Ticket with LSN > 0.
	Ticket logentry.Ticket
	// Reason is the reason of Aborted.
	Reason Reason
	// Read is, for Aborted with the reason Conflict, the index in the Reads
	// of the request of the first read that an entry after the snapshot
	// wrote into. Several entries can have written into reads of the
	// request, and Read is the first read that any of them wrote into. When
	// SharedConflict is true, Read indexes into SharedReads instead. Read
	// is -1 when the entries wrote state that the Adjudicator reads for the
	// request, and no read of the request.
	Read int
	// SharedConflict is true when Aborted was caused by a Global Shard write
	// conflicting with SharedReads, rather than a conflict on Reads.
	SharedConflict bool
	// Catalog is the catalog version that BuildAgain asks for: the LSN of
	// the last entry that changed the catalog.
	Catalog logentry.LSN
	// Err is the error of Unknown.
	Err error
	// CommitTime is, for Committed with an entry, the leader time of the
	// entry: the commit time of the request. It is strictly after the
	// MinCommitTime of the request when set.
	CommitTime time.Time
	// CommitStamp is, for Committed with an entry, the stamp of the entry.
	CommitStamp ids.Stamp
	// CommitPos is, for Committed with an entry, the causal commit position
	// of the entry. It holds no value on a Committed answer that wrote no
	// entry.
	CommitPos opt.Val[CommitPos]
	// Emits is, for Committed, what the Adjudicator gave the event of each
	// StreamEmit, ConsumerInsertDLQ, and OutboxEmit of the request, in the
	// order of the StreamOps.
	Emits []AssignedEmit
	// Deliveries are, for Committed, the deliveries of the ConsumerDeliver
	// of the request, in the order in which it made them.
	Deliveries []Delivery
	// More is, for Committed, true when the ConsumerDeliver,
	// ConsumerExpire, ConsumerBackfill, OutboxDiscard, OutboxDrop, or
	// OutboxSweep of the request left work that a next request of the same
	// operation does now.
	More bool
	// NextDue is, for Committed, the earliest deadlines that the request left:
	// Date is the earliest wall-clock deadline (the time at which the oldest
	// event left in the DLQ of the Consumer passes its dead_letter_max_age,
	// the oldest completed record passes completed_max_age, a waiting event
	// becomes due again, the visible_at of the next scheduled event of the
	// Stream, the time at which its oldest visible event passes max_age, or
	// the next scheduled time of the Schedule), and Mono is the earliest end
	// of an ack_wait on clock.Mono.
	NextDue NextDue
	// TickLeft is, for Committed, true when the request settled a tick of
	// a Schedule or moved one to its DLQ: the ticks that are not settled
	// have room for another tick.
	TickLeft bool
	// OutboxDeliver is, for Committed, what the OutboxDeliver of the
	// request did with each of its events, in the order of its events.
	OutboxDeliver []OutboxDeliverOutcome
	// OutboxDiscarded is, for Committed, the number of the events that the
	// OutboxDiscard and the OutboxDrop of the request discarded.
	OutboxDiscarded uint64
	// OutboxSweepNext is, for Committed, the continuation key for the next
	// OutboxSweep when More is true and partial-hour work remains.
	OutboxSweepNext opt.Val[[]byte]
}
