package commitrequest

import (
	"math"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The operations of this file move the events of EMIT ASYNC INTO from the
// outbox of a sender shard to a receiver shard, with no commit across the
// two shards. Each is a StreamOp of a request on one shard:
//
//   - OutboxEmit, on the sender, adds an event to the outbox in the entry
//     of its transaction, at the commit time T1.
//   - OutboxDeliver, on the receiver, stores the events of a group at a
//     commit time T3 after T1, and records each stored event, so that a
//     second delivery stores nothing.
//   - OutboxAck, on the sender, removes the delivered events at a commit
//     time T4 after T3, and keeps the IDs of the stored events until the
//     receiver retired their records.
//   - OutboxRetireDedup, on the receiver, moves the records of the stored
//     events to the records of their hour of retirement, at a time T5 at or
//     after T4. OutboxClearPendingRetire, on the sender, then forgets the
//     IDs.
//   - OutboxDiscard and OutboxDrop, on the sender, discard events without
//     delivery, and OutboxRecordCutoff, on the receiver, keeps the position
//     up to which DROP OUTBOX TO dropped the events of a sender shard.
//   - OutboxSweep, on any shard, removes the payloads of the hours whose
//     events are all gone, and the records of the stored events whose
//     senders removed them long enough ago.
//
// Each operation but OutboxEmit runs alone in its request.
//
// A request that carries a time of another shard gives it as its
// MinCommitTime, so that its commit time comes after that time.

// The limits of the bytes of the events of EMIT ASYNC INTO that a sender
// holds and has not delivered, as OutboxEventSize counts them.
const (
	// MaxOutboxGroupBytes is the limit of one group, and so the most bytes
	// of one event.
	MaxOutboxGroupBytes = 64 << 20
	// maxOutboxSenderBytes is the limit of one sender tenant.
	maxOutboxSenderBytes = 256 << 20
	// maxOutboxGlobalBytes is the limit of the Global Shard.
	maxOutboxGlobalBytes = 1 << 30
)

// The limits of the outbox with the small thresholds of the test-only
// build, in the same ratio as the limits of the release build, so that a
// test reaches each of them with kilobytes of events.
const (
	smallOutboxGroupBytes  = 4 << 10
	smallOutboxSenderBytes = 16 << 10
	smallOutboxGlobalBytes = 64 << 10
)

// OutboxLimits are the limits of the bytes of the events of EMIT ASYNC INTO
// that a sender holds and has not delivered. A group holds up to Group
// bytes; a sender tenant up to Sender bytes over all its groups, and the
// Global Shard up to Global bytes over all its groups.
type OutboxLimits struct {
	Group, Sender, Global uint64
}

// OutboxQuotas returns the limits of the outbox.
func OutboxQuotas() OutboxLimits {
	return OutboxLimits{
		Group:  uint64(testport.Threshold(MaxOutboxGroupBytes, smallOutboxGroupBytes)),
		Sender: uint64(testport.Threshold(maxOutboxSenderBytes, smallOutboxSenderBytes)),
		Global: uint64(testport.Threshold(maxOutboxGlobalBytes, smallOutboxGlobalBytes)),
	}
}

// OutboxEventSize returns the size of the event p that the limits of the
// outbox count: the bytes of its typed columns and of the names and the
// values of its headers, and at least the size that a small event of a
// Stream counts.
func OutboxEventSize(p outboxkey.OutboxPayload) uint64 {
	n := uint64(len(p.Columns))
	for _, h := range p.Headers {
		n += uint64(len(h.Name)) + uint64(len(h.Value))
	}
	return max(n, logentry.StreamEvent{}.Size())
}

// maxShardIDBytes is the longest ID of a shard that the payload of an
// event of EMIT ASYNC INTO holds, for the bound of its writes.
const maxShardIDBytes = 64

// MaxWrites returns the most bytes that the entry of a request of the
// sender src writes for the emit e, as a transaction counts its writes. It
// fails when a key cannot hold a tenant of e.
//
// The emit puts the payload of the event and its key in its group, adds it
// to the counts of the sender and of the shard, and to the counts of the
// live events of its hour of the sender and of the shard, and writes the
// key of its group, which a new group also puts by its age and by its
// receiver.
func (e OutboxEmit) MaxWrites(src keyspace.Tenant) (int, error) {
	g := outboxkey.OutboxGroup{Src: src, Dst: e.Dst, Target: e.Target}
	var b writeBound
	pos := outboxkey.OutboxPos{}
	b.add(outboxkey.OutboxPayloadKey(0, g, pos))
	p := e.Payload
	p.OriginShardID = ids.ShardID(strings.Repeat("s", maxShardIDBytes))
	p.EmittedAtMicros = -1
	// The request gets the catalog version of its build, which a statement
	// does not know yet.
	p.CatalogVersion = math.MaxUint64
	payload, err := outboxkey.EncodeOutboxPayload(p)
	if err != nil {
		return 0, err
	}
	b.n += len(payload)
	b.add(outboxkey.OutboxEntryKey(g, pos))
	b.n += outboxkey.OutboxEntrySize
	b.add(outboxkey.OutboxSenderStatsKey(src))
	b.add(outboxkey.OutboxShardStatsKey(), nil)
	b.n += 2 * outboxkey.OutboxStatsSize
	b.add(outboxkey.OutboxSenderHourKey(src, 0))
	b.add(outboxkey.OutboxHourRefKey(0), nil)
	b.n += 2 * outboxkey.OutboxCountSize
	b.add(outboxkey.OutboxGroupKey(g))
	meta, err := outboxkey.MaxOutboxGroupMetaSize(e.TargetKind, len(e.TargetSchema), len(e.TargetName))
	if err != nil {
		return 0, err
	}
	b.n += meta
	b.add(outboxkey.OutboxGroupAgeKey(0, g))
	b.add(outboxkey.OutboxDestIndexKey(g))
	return b.n, b.err
}

// The bounds of the operations of EMIT ASYNC INTO.
const (
	// MaxOutboxEvents is the most events of one OutboxDeliver, one
	// OutboxAck, and one OutboxRetireDedup.
	MaxOutboxEvents = 256
	// MaxOutboxDiscardEvents is the most events that one OutboxDiscard or
	// one OutboxDrop discards.
	MaxOutboxDiscardEvents = 4096
)

// OutboxEmit adds one event of EMIT ASYNC INTO to the outbox of the shard,
// for the group of the tenant of the request as the sender, the receiver
// Dst, and the target Stream or Queue Target. The commit time of the request
// is the emitted_at of the event, and the order of the OutboxEmits in the
// request is their order in the group.
type OutboxEmit struct {
	// Dst is the receiver: the tenant of the event for a target with
	// TENANT KEY, and NoTenant for a global Stream or Queue.
	Dst keyspace.Tenant
	// Target is the object ID of the target, TargetKind its kind, and
	// TargetSchema and TargetName its namespace and its name, which the
	// system view and the logs of the outbox show. TargetSchemaIdent and
	// TargetNameIdent carry the validated names for errors and logs.
	Target                             ids.ObjectID
	TargetKind                         outboxkey.OutboxTargetKind
	TargetSchema, TargetName           string
	TargetSchemaIdent, TargetNameIdent dberr.Ident
	// Payload is the event, without its emitted_at and its shard ID, which
	// the commit gives it.
	Payload outboxkey.OutboxPayload
}

// OutboxDeliverEvent is one event of an OutboxDeliver: its position in the
// order of its group, the ID of the shard that committed it, and the event
// as the target stores it. The commit gives the event its sequence number
// and its visible_at.
type OutboxDeliverEvent struct {
	Pos           outboxkey.OutboxPos
	OriginShardID ids.ShardID
	Event         logentry.StreamEvent
}

// OutboxDeliver stores the events of one group in the target Stream or Queue
// of the shard of the request, in the order of Events. An event that the
// receiver stored before, or that a cutoff of DROP OUTBOX TO dropped, is not
// stored again. When the target has no room for an event, the events before
// it are stored, and it and the events after it wait.
type OutboxDeliver struct {
	Group outboxkey.OutboxGroup
	// Name is the name of the target with its namespace, which an error
	// names, NameIdent carries the validated name for errors and logs, and
	// Limits its limits, from the catalog that built the request.
	Name      string
	NameIdent dberr.Ident
	Limits    StreamLimits
	Events    []OutboxDeliverEvent
}

// OutboxDeliverKind is what an OutboxDeliver did with one event.
type OutboxDeliverKind uint8

// The kinds of the outcomes of an event of an OutboxDeliver.
const (
	// OutboxStored is an event that the request stored.
	OutboxStored OutboxDeliverKind = iota + 1
	// OutboxDuplicate is an event that the receiver stored before.
	OutboxDuplicate
	// OutboxCutoffDropped is an event that a cutoff of DROP OUTBOX TO
	// dropped.
	OutboxCutoffDropped
	// OutboxDeferredAfterPrefix is an event that waits, because the target
	// had no room for it or for an event before it.
	OutboxDeferredAfterPrefix
)

// OutboxDeliverOutcome is what an OutboxDeliver did with one event.
// CommittedAt is, for OutboxDuplicate, the commit time of the first store
// of the event.
type OutboxDeliverOutcome struct {
	Kind        OutboxDeliverKind
	CommittedAt time.Time
}

// OutboxAckEvent is one event of an OutboxAck: its position in its group,
// the hour of its emit, its ID, and whether the receiver stored it.
type OutboxAckEvent struct {
	Pos      outboxkey.OutboxPos
	EmitHour uint64
	EventID  [16]byte
	Stored   bool
}

// OutboxAck removes from the outbox of the shard the events of one group
// that an OutboxDeliver on the receiver decided, and keeps the IDs of the
// stored ones until the receiver retired their records. An event that the
// outbox no longer has changes no count.
type OutboxAck struct {
	Group  outboxkey.OutboxGroup
	Events []OutboxAckEvent
}

// OutboxRetireDedup moves the records of the events EventIDs that the
// receiver Dst of the shard stored to the records of the hour of the commit
// time of the request. A record that the receiver no longer has, such as
// one that PURGE TENANT removed, stays absent.
type OutboxRetireDedup struct {
	Dst      keyspace.Tenant
	EventIDs [][16]byte
}

// OutboxClearPendingRetire forgets the IDs of the stored events of the
// receiver Dst that the OutboxAck, the OutboxDiscard, or the OutboxDrop at
// AckLSN kept, after the receiver retired their records. It changes nothing
// when the IDs are gone.
//
// The IDs that one request keeps for one receiver can be more than the
// MaxOutboxEvents of one OutboxRetireDedup: an OutboxAck keeps at most
// MaxOutboxEvents of them, and an OutboxDiscard or an OutboxDrop keeps the
// first MaxOutboxEvents events of each group that it discards from, so at
// most MaxOutboxDiscardEvents in all. The receiver retires them with
// OutboxRetireDedups of at most MaxOutboxEvents IDs each, and the sender
// sends the OutboxClearPendingRetire after the last of them.
type OutboxClearPendingRetire struct {
	Dst    keyspace.Tenant
	AckLSN uint64
}

// OutboxDiscard discards without delivery up to Max events of one group at
// the head of its order, because the target was dropped. Cause is the cause
// that the metrics and the logs record. The OutboxDiscarded of the Answer
// is the number of the events that it discarded.
type OutboxDiscard struct {
	Group outboxkey.OutboxGroup
	Cause string
	Max   int
}

// OutboxDrop discards without delivery up to Max events of the outbox of
// the shard for DROP OUTBOX: the events of the sender Tenant for FROM, or
// the events for the receiver Tenant for TO (To is true), and only those
// to the target Target when it holds one. When Cutoff holds one, it
// discards only the events at or before it: the events whose epoch of
// the ShardMap is before Cutoff.Epoch, or is Cutoff.Epoch with an LSN at or
// before Cutoff.LSN. The OutboxDiscarded of the Answer is the number of the
// events that it discarded.
type OutboxDrop struct {
	To     bool
	Tenant keyspace.Tenant
	Target opt.Val[ids.ObjectID]
	Cutoff opt.Val[outboxkey.OutboxCutoff]
	Max    int
}

// OutboxRecordCutoff keeps on the receiver Dst of the shard the position up
// to which DROP OUTBOX TO dropped the events of the sender shard
// OriginShardID to the target Target, or to every target for 0. A cutoff
// does not move back: the later of the kept and the new position stays.
type OutboxRecordCutoff struct {
	Dst           keyspace.Tenant
	Target        ids.ObjectID
	OriginShardID ids.ShardID
	Cutoff        outboxkey.OutboxCutoff
}

// OutboxSweep removes, with deletions of ranges, what no event of EMIT
// ASYNC INTO needs any more: the payloads of each past hour whose events
// the shard no longer holds, the payloads of the removed events of an hour
// at least OutboxPartialSweepHours old whose other events wait, and the
// records of the events that receivers stored and retired
// OutboxRetiredHours hours or more before the hour of the commit time. The
// More of the Answer is true when it left past hours with no live event for
// another request. The deletions of the payloads of the removed events of
// the hours whose other events wait never set More, and each OutboxSweep
// starts them from the first key of the hour.
type OutboxSweep struct{}

// The hours after which OutboxSweep removes what it removes.
const (
	// OutboxRetiredHours is the age in hours at which the records of the
	// retired events of an hour go.
	OutboxRetiredHours = 3
	// OutboxPartialSweepHours is the age in hours at which the payloads of
	// the removed events of an hour go while other events of the hour
	// wait.
	OutboxPartialSweepHours = 20
)

// TenantPurge removes the state of EMIT ASYNC INTO of the tenant
// TenantTypeID and Tenant of the shard for PURGE TENANT: its outbox, as a
// sender, and the records of the events that it received. The
// StreamPurgeTenant operations that follow it remove the events of the
// tenant in each Stream and Queue of its tenant type, with the state of
// their Consumers. With RequireDrained, the request fails with
// TENANT_NOT_DRAINED when the tenant has events that are not finished, as
// TenantDrain counts them: in the Consumers and the Queues of its tenant
// type, in the Streams and the Queues of those StreamPurgeTenant
// operations, and in its outbox.
type TenantPurge struct {
	TenantTypeID   ids.TenantTypeID
	Tenant         string
	RequireDrained bool
}

// TenantDrain counts the events of a tenant that are not finished, in the
// kinds that PURGE TENANT checks in this order: the events that wait for a
// Consumer or a Queue or are in process, the events in a DLQ, the events
// that are not visible yet, and the events of EMIT ASYNC INTO that the
// outbox holds.
type TenantDrain struct {
	Pending, DLQ, Scheduled, Outbox uint64
}

// PendingCategory is the kind of undrained events that metadata
// pendingCategory of TENANT_NOT_DRAINED names.
type PendingCategory uint8

// The values of PendingCategory.
const (
	DrainPending PendingCategory = iota + 1
	DrainDLQ
	DrainScheduled
	DrainOutbox
)

// IdentName returns the metadata value of c, or "" for an unknown category.
func (c PendingCategory) IdentName() string {
	switch c {
	case DrainPending:
		return "pending"
	case DrainDLQ:
		return "dlq"
	case DrainScheduled:
		return "scheduled"
	case DrainOutbox:
		return "outbox"
	}
	return ""
}

// String returns the metadata value of c, as IdentName returns it.
func (c PendingCategory) String() string { return c.IdentName() }

// Undrained returns the first kind of d that has events, and its count.
// drained is true when no kind has an event.
func (d TenantDrain) Undrained() (category PendingCategory, count uint64, drained bool) {
	switch {
	case d.Pending > 0:
		return DrainPending, d.Pending, false
	case d.DLQ > 0:
		return DrainDLQ, d.DLQ, false
	case d.Scheduled > 0:
		return DrainScheduled, d.Scheduled, false
	case d.Outbox > 0:
		return DrainOutbox, d.Outbox, false
	}
	return 0, 0, true
}
