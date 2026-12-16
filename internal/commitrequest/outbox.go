package commitrequest

import (
	"time"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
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
//
// A request that carries a time of another shard gives it as its
// MinCommitTime, so that its commit time comes after that time.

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
	// system view and the logs of the outbox show.
	Target                   uint64
	TargetKind               keyspace.OutboxTargetKind
	TargetSchema, TargetName string
	// Payload is the event, without its emitted_at and its shard ID, which
	// the commit gives it.
	Payload keyspace.OutboxPayload
}

// OutboxDeliverEvent is one event of an OutboxDeliver: its position in the
// order of its group, the ID of the shard that committed it, and the event
// as the target stores it. The commit gives the event its sequence number
// and its visible_at.
type OutboxDeliverEvent struct {
	Pos           keyspace.OutboxPos
	OriginShardID string
	Event         logentry.StreamEvent
}

// OutboxDeliver stores the events of one group in the target Stream or Queue
// of the shard of the request, in the order of Events. An event that the
// receiver stored before, or that a cutoff of DROP OUTBOX TO dropped, is not
// stored again. When the target has no room for an event, the events before
// it are stored, and it and the events after it wait.
type OutboxDeliver struct {
	Group keyspace.OutboxGroup
	// Name is the name of the target with its namespace, which an error
	// names, and Limits its limits, from the catalog that built the
	// request.
	Name   string
	Limits StreamLimits
	Events []OutboxDeliverEvent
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
	Pos      keyspace.OutboxPos
	EmitHour uint64
	EventID  [16]byte
	Stored   bool
}

// OutboxAck removes from the outbox of the shard the events of one group
// that an OutboxDeliver on the receiver decided, and keeps the IDs of the
// stored ones until the receiver retired their records. An event that the
// outbox no longer has changes no count.
type OutboxAck struct {
	Group  keyspace.OutboxGroup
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
// receiver Dst that the OutboxAck at AckLSN kept, after the receiver retired
// their records. It changes nothing when the IDs are gone.
type OutboxClearPendingRetire struct {
	Dst    keyspace.Tenant
	AckLSN uint64
}

// OutboxDiscard discards without delivery up to Max events of one group at
// the head of its order, because the target was dropped. Cause is the cause
// that the metrics and the logs record. The OutboxDiscarded of the Answer
// is the number of the events that it discarded.
type OutboxDiscard struct {
	Group keyspace.OutboxGroup
	Cause string
	Max   int
}

// OutboxDrop discards without delivery up to Max events of the outbox of
// the shard for DROP OUTBOX: the events of the sender Tenant for FROM, or
// the events for the receiver Tenant for TO (To is true), and only those
// to the target Target when HasTarget is true. When HasCutoff is true, it
// discards only the events at or before Cutoff: the events whose epoch of
// the ShardMap is before Cutoff.Epoch, or is Cutoff.Epoch with an LSN at or
// before Cutoff.LSN. The OutboxDiscarded of the Answer is the number of the
// events that it discarded.
type OutboxDrop struct {
	To        bool
	Tenant    keyspace.Tenant
	HasTarget bool
	Target    uint64
	HasCutoff bool
	Cutoff    keyspace.OutboxCutoff
	Max       int
}

// OutboxRecordCutoff keeps on the receiver Dst of the shard the position up
// to which DROP OUTBOX TO dropped the events of the sender shard
// OriginShardID to the target Target, or to every target for 0. A cutoff
// does not move back: the later of the kept and the new position stays.
type OutboxRecordCutoff struct {
	Dst           keyspace.Tenant
	Target        uint64
	OriginShardID string
	Cutoff        keyspace.OutboxCutoff
}

// TenantPurge removes the state of the tenant TenantTypeID and Tenant of
// the shard for PURGE TENANT: its events, the state of its Consumers, its
// outbox, and the records of the events that it received. With
// RequireDrained, the request fails when the tenant has events that are not
// finished.
type TenantPurge struct {
	TenantTypeID   uint64
	Tenant         string
	RequireDrained bool
}

func (OutboxEmit) isStreamOp()               {}
func (OutboxDeliver) isStreamOp()            {}
func (OutboxAck) isStreamOp()                {}
func (OutboxRetireDedup) isStreamOp()        {}
func (OutboxClearPendingRetire) isStreamOp() {}
func (OutboxDiscard) isStreamOp()            {}
func (OutboxDrop) isStreamOp()               {}
func (OutboxRecordCutoff) isStreamOp()       {}
func (TenantPurge) isStreamOp()              {}
