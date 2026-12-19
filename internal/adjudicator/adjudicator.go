// Package adjudicator decides the commits of the transactions of one term of
// a leader.
//
// The Query Processor runs a transaction on a snapshot, and sends a commit
// request: the LSN of the snapshot, the ranges that the transaction read,
// the ranges that it wrote, its outcome, and the catalog version that built
// its mutations. The Adjudicator decides one request at a time. It checks
// the request against the history of the entries that it appended, fills the
// marks of the values that the commit order fixes, appends the entry to the
// Journal, and adds the entry to the history. So the order of its decisions
// is the order of the LSNs, and the transactions are serializable in that
// order.
//
// The ranges are opaque bytes. The Adjudicator compares them, and reads no
// key of them. It knows no SQL and no catalog, and no code of the Query
// Processor runs while it decides a request, except the Finalize of the
// request, which builds the mutations that hold the results of its events.
//
// Its state lives for one term. A new leader starts a new Adjudicator. Its
// history starts empty, with its floor at the last entry before the term.
// Every snapshot of the term is at the floor or after it, so no entry of an
// earlier term is after a snapshot, and the history needs none of them.
//
// A commit waits for its entry by the Ticket that the Journal gave the
// entry, and not by its LSN: after a change of the leader, another entry
// can take the LSN of an entry that never commits. The errors of the
// Journal tell the outcome. An entry that the Journal did not take, or that
// it knows is lost, did not commit, and the commit fails with
// LEADER_UNAVAILABLE. An entry whose fate the Journal cannot tell answers
// Unknown with COMMIT_RESULT_UNKNOWN.
//
// The history pairs a bounded FIFO eviction queue with two maxLSN-augmented
// Interval B-Trees: one for single-key writes and one for general ranges. Each
// tree deduplicates identical ranges by storing the highest live LSN, prunes
// subtrees by maxLSN and interval bounds in O(1), and validates request reads
// in index order with zero heap allocations. A write of a range that a tree
// holds supersedes the older write: the history counts each range once, in
// the last entry that wrote it, so a hot key does not fill the budget, and
// the queue drops the entries whose ranges are all superseded without moving
// the limit of the history.
//
// The history holds its memory in the budget of the node as a reservation:
// it raises the pressure on the pools of the node, and the memory of the
// node never makes it drop an entry. Only its own budget does. The caches
// of the bitmap chunks, of the state of the Streams, and of the schedulers of
// the Consumers hold their memory in the pool of the caches of the node, and
// each lets go of its own least recently used entries when it adds one while
// the pool is over its limit.
// The Adjudicator also maintains a bounded per-shard deterministic LRU cache
// (32 MiB) of 4,096-bit forward bitmap index chunks so concurrent transactions
// setting or clearing bits in the same chunk merge cleanly without write-write
// conflicts, while recording Point(Key) in the history so concurrent forward
// range readers conflict with TX_CONFLICT.
//
// # SHARED tables
//
// The node checks the reads of the SHARED tables of a commit on a Tenant
// Shard outside the token of serial, against the projection of the Global
// Shard that it keeps. While it checks them and until the entry is applied,
// the commit holds a ticket of its tenant: AcquireRefTicket gives it, and
// ReleaseRefTicket gives it back. A snapshot of the tenant waits with
// WaitRefTickets for each ticket of the tenant that was given before the
// wait began, so it holds each entry whose reads of the SHARED tables passed
// the check before a write of the Global Shard that it reads. The tickets
// of one tenant never wait for those of another, and a ticket is a number
// of its tenant, so a late release of an ended ticket does nothing.
//
// The Adjudicator of the Global Shard keeps the limit of the bytes of the
// data of the SHARED tables. The node gives it the bytes that the applied
// entries hold, and the Adjudicator adds the change of each entry that it
// appended after them: its SharedDataDelta, and the change of the bytes of
// the chunks of its BitmapEdits that are Shared, which the Adjudicator
// makes. A request whose change is positive fails with
// SIZE_LIMIT_EXCEEDED when the sum would pass the limit. A
// request that makes the data smaller passes over the limit too, so that a
// user can delete rows to make room.
//
// # Streams
//
// The Adjudicator also decides the operations on the Streams of a request:
// it gives each event its sequence number, the next one of its Stream on the
// shard, its emitted_at, the leader time of the entry, and its visible_at,
// and it keeps the limits of the Stream. An EMIT reads nothing, so the EMITs
// to one Stream at the same time do not conflict: the token of serial puts
// them in the order of the LSNs. Before the operations, it deletes the
// visible events of each Stream that gets an event that have been visible
// for max_age or longer. Then it runs the operations in their order. An EMIT
// that a size limit has no room for deletes the oldest visible events of its
// tenant, and then of the shard, with on_full DROP_OLDEST, and is rejected
// before the entry with REJECT. The limits count the scheduled events, and
// no limit deletes them: when the scheduled events alone fill a limit, the
// EMIT is rejected. The sequence numbers survive TRUNCATE STREAM and PURGE
// TENANT, which delete the range of the keys of the tenant in the entry.
//
// An event whose visible_at is after its commit time is scheduled. It has
// the keys of the scheduled indexes of its tenant, by event ID, by
// visible_at, by name, by sequence number, and by emitted_at, and no key of
// the visible indexes, so no read of the visible events finds it. A
// StreamPromote moves the scheduled events whose visible_at has come to the
// visible indexes, by sequence number, by emitted_at, and by visible_at, in
// the order of their visible_at and then of their sequence numbers, which is
// the order of the visible index by visible_at, and leaves their bytes at
// their positions in the Stream layer. So the events at one visible_at that
// one entry cannot take become visible after the ones before them in that
// order, and never before. A CANCEL deletes the keys of a scheduled event, and
// its position. An EMIT with a name reads the key of the name, and a CANCEL
// the key of the event ID, both after the changes of the earlier operations
// of the request, so they see the events that the request emitted or
// canceled.
//
// Before the Adjudicator decides a request, also the request of a run
// alone, it makes visible the scheduled events of each Stream that the
// request references whose visible_at is at or before the leader time of
// the request: the Stream of each operation, and the Stream of each read
// that begins in the keys of its events. It does it with the StreamPromote
// of the Node, in entries of their own of at most
// commitrequest.MaxPromotedEvents events. So an EMIT comes after every event
// whose visible_at is at or before its own in the order of the entries, and
// a CANCEL or a name finds no event that is visible at its commit time.
// Commit checks the reads of the request after these entries, so a request
// that read the events of the Stream before them conflicts with them, and
// reads them again. A run alone checks its reads before them, against the
// entries before the run, and commits: its snapshot did not see the events
// that they made visible, which is a read of those events visible late. A
// Stream promises only that an event is not visible before its visible_at,
// and not that it is visible at it, so the run alone keeps the promises of
// the Stream, and still never conflicts.
//
// A Commit lets go of the token of serial between two such entries when the
// first made the most events of an entry visible, and decides the request
// again, so that other requests run between them. It checks the reads of
// the request only once no due event is left. The drop of a Consumer, which
// deletes its state in entries of their own before the entry of the
// change of the catalog, lets go of the token between them in the same way,
// and the Consumer takes no delivery and no settlement until the request
// has its answer. A run alone holds the token through all of them.
//
// A run alone begins once the State Machine applied the last entry, so
// that its snapshot is at that entry. It waits for the apply without the
// token of serial, and holds a second token, turn, meanwhile: each request
// that can append an entry takes turn before serial, so no entry comes
// before the run begins. A read of the state of the Consumers takes serial
// alone.
//
// Each run leaves the deadlines that its operations create, of the kinds
// of DeadlineKind, and the answer gives the earliest as NextDue: the
// visible_at of a scheduled event, the expiry of an event of a Stream with
// a max_age, the end of the ack_wait of a delivery, the time at which a
// waiting event is due again, the age of the oldest event of a DLQ, and the
// next scheduled time of a Schedule. The node runs the transitions over
// time at that time.
//
// The state of a Stream on a shard is in the KV Store, as the package
// keyspace describes it: the indexes and the counts of the events of each
// tenant under the keys of the tenant, and, under the keys of the Stream,
// the counts of the shard and three keys for each tenant: at the oldest
// visible event of the tenant, at its next scheduled event, and at the lowest
// position of its events, each holding the tenant. So the keys of the Stream
// are in the order of the oldest visible events, of the next scheduled
// events, and of the lowest positions of the tenants. Max_age and
// DROP_OLDEST take the first oldest visible event, delete it through the
// index by visible_at of its tenant, and move the key of the tenant to its
// next visible event. A StreamPromote takes the first next scheduled event
// in the same way. The keys are three for each tenant, and not one for each
// event, so that TRUNCATE and PURGE TENANT stay bounded: the counts of the
// tenant name its keys, and the entry deletes those keys and the range of
// the tenant, and leaves no key that holds the tenant. A key for each event
// would hold the tenant too, and the deletion of the range of a tenant could
// only find those keys by reading every event of the tenant. The positions
// of the events of a tenant grow with their sequence numbers, so the lowest
// position of a tenant is the lower of its first visible event and its first
// scheduled event by sequence number.
//
// The Adjudicator holds this state in a bounded deterministic LRU cache (16
// MiB) with an LSN floor, as it holds the bitmap chunks: the counts, the end
// of each Stream in the Stream layer, the first keys of the ranges of the
// oldest visible and of the next scheduled events and of the indexes that
// the decisions walk, and the keys of the scheduled events by event ID and by
// name that the decisions read. It reads what it does not hold before it
// takes the token. When a decision needs more than it read, it lets go of
// the token, reads more, and decides again.
//
// # Consumers
//
// The Adjudicator also decides every change of the state of the Consumers of
// the shard, which the keys of the kind consumer_state hold, as package
// keyspace describes them. Each change is decided while the Adjudicator holds
// the token of serial, on the state after the last entry, and the entry
// writes its result: the leader picks the events, the tokens of the
// receipts, the deadlines, and the jitter of a NAK before it appends the
// entry, and the State Machine applies only the puts and the deletions. So a
// new leader takes over the receipts and the deadlines from the state.
//
// The Adjudicator knows no catalog. The node gives it a ConsumerSource,
// which returns the ConsumerSet of a catalog version: the Consumers of each
// Stream with their settings, and the match of their filters. A decision
// takes the set of the catalog version of the last entry that changed the
// catalog, and reads it again before the token when the catalog changed, so
// that no EMIT, promotion, or settlement takes the Consumers of an older
// catalog.
//
// An event that becomes visible, by an EMIT or by a promotion, waits for a
// delivery by each Consumer of its Stream that takes it from its start_at.
// A ConsumerBackfill gives a Consumer the events of its start_at from before
// it was on the shard, in entries of at most
// commitrequest.MaxBackfilledEvents events. A Consumer delivers nothing on a
// shard until its backfill there ends, so each event that it took still
// waits for a delivery, and a backfill that a new leader runs again
// from the start finds the events that it took and adds none twice.
//
// A Queue is a Stream and its one Consumer, with the object ID of the
// Queue: an event that becomes visible goes straight to the events that wait
// for a delivery by the Queue, and to no index of the visible events of the
// Stream. Its bytes count among the visible events of the Stream, so the
// size limits of the Queue count every event that is not settled, until an
// ACK, which deletes its position at once, or a move to the DLQ, which holds
// its position.
//
// The state of a Consumer has three states of an event in process: in
// delivery ('INFLIGHT'), waiting for a redelivery after a NAK or the end of
// its ack_wait, and deferred by a DEFER. MaxShardInflight bounds the events
// in delivery of a Consumer on a shard: every delivery waits while the shard
// is at it. max_inflight_per_tenant (max_inflight for the events with no
// tenant) bounds the events in process of a tenant, in all three states: a
// first delivery waits while the tenant is at it, and a due redelivery does
// not.
//
// A ConsumerDeliver makes the deliveries of a Consumer. The scheduler of the
// Consumer visits the tenants of the shard in the cyclic order of their keys
// from an in-memory cursor, and holds the deadline of each event in
// delivery, which MaxShardInflight bounds. The events that wait for a
// redelivery or are deferred have no state in memory: the key of the
// earliest such event of each tenant (keyspace.ConsumerWaitDueKey) says which
// tenants have such events that are due, and a decision visits them with
// the members of the ring, in the same cyclic order. Those keys are in the
// order of their times: when one read of them does not hold every due
// tenant, the decision walks the tenants in KV from the cursor instead. At
// each tenant, the candidates are its due waiting events and, when the
// tenant has room for a first delivery, its first event that waits in
// either band and whose ordering key no event in process holds; a decision
// delivers the candidate with the smallest place in the queue: an event in
// process keeps the place that it had when it waited for its first
// delivery.
// A decision reads a bounded number of keys. It reads all the due waiting
// events of a tenant that it visits, which max_inflight_per_tenant or
// max_inflight bounds, and visits no other tenant once it reached the
// bound. The scan of the events of a tenant that wait for a delivery walks
// both bands together in the order of their places, and goes on from a
// cursor past the events whose ordering keys are held: the cursor is a
// place, as a key of the band in the Stream. A decision that reaches the
// read bound after it read one key of the scan keeps the cursor on that
// tenant so the next decision resumes there. An entry that releases an
// ordering key of the tenant, or adds an event in either band below the
// cursor, resets it. A ConsumerDeliver for one tenant visits that tenant
// alone, and leaves the cursor of the other tenants.
// While the active tenants of the schedulers of the shard fit within their
// memory budget (16 MiB, and 64 KiB with the small thresholds of the
// test-only build), the scheduler holds them in a key-ordered ring and parks
// a tenant that has nothing to deliver now; an entry that makes the tenant
// able to deliver puts it back in the ring. When the budget cannot hold
// them, the scheduler drops its members and walks the tenants in KV from the
// same cursor, ending an idle walk once a full round with no delivery, no
// state change, and no due waiting event completes. All cursors live only
// in leader memory and are never written to Journal entries. A new leader
// loads the deadlines of the deliveries with a bounded walk over the tenants
// before the first delivery, and the pass of the node reads the first key of
// the earliest waiting events to know when a Consumer can deliver again.

// The scheduler keeps three invariants:
//   - (I1) A decision answers More=false only when no tenant of the shard has
//     an event it may deliver now (a pending event under both caps with an
//     unlocked ordering key, or a due waiting event under the cap of the
//     shard).
//   - (I2) A tenant's scan cursor never skips an event it may deliver now.
//   - (I3) The scheduler memory is a hard bound: what cannot fit is dropped
//     from memory and found again from KV in order, never kept unaccounted,
//     and the position the walk needs to make progress is accounted for
//     within the bound.
//
// A ConsumerSettle takes a delivery that is still in process at the leader
// time of the entry: its receipt has the token and the seek epoch of the
// record of the event, and its deadline has not passed. An ACK completes the
// event, a NAK and the end of an ack_wait make it wait for a redelivery,
// after the delay of the NAK or after a backoff that doubles from
// retry_delay_min up to retry_delay_max with a jitter, a DEFER makes it wait
// for the delay of the DEFER, and a TERM, a NAK or an expiry at max_deliver,
// and a DEFER at max_defer move it to the DLQ. An EXTEND moves the deadline
// by the ack_wait of the delivery. A redelivery counts in the deliveries of
// the event, and the delivery after a DEFER does not. A Queue deletes an
// event that is completed or in the DLQ. The DLQ holds
// the position of each of its events, under the lowest positions of the live
// events of the Stream, so the Stream layer deletes a position only when
// neither the Stream nor a Consumer holds it. A ConsumerExpire ends the
// deliveries whose deadlines passed and deletes the oldest events of the DLQ
// past dead_letter_max_age, dead_letter_max_size_per_tenant, or
// dead_letter_max_size, in bounded entries. A
// ConsumerInsertDLQ puts an event in the DLQ of one Consumer with a new
// sequence number and position, which no index of the Stream has: the DLQ
// alone holds it, so no other Consumer and no SEEK gives it.
// A delivery records its leader time, which the views of the events in
// process show. The decision of an entry counts its deliveries, its
// settlements, its expiries, and its moves to the DLQ for each Consumer, and
// the Adjudicator reports the counts to its Metrics after it appended the
// entry: a decision that reads more and decides again reports nothing.
//
// The events of a Consumer that are not settled are in two bands
// (keyspace.ConsumerBand). A ConsumerRedrive moves events from the DLQ back
// to the events that wait for a delivery. An event that the Stream still has
// goes to the band in the Stream, where the Stream holds its position, with
// a key of its position among the events that came back from the DLQ. An
// event that the Stream no longer has, or that a ConsumerInsertDLQ put in
// the DLQ, goes to the band out of the Stream, and holds its position there
// (keyspace.HeldByOutOfStream). The events of both bands that came back from
// the DLQ count in the limits of the size of the DLQ of a Consumer with the
// DLQ until they are settled (keyspace.ConsumerShardMeta.HeldBytes); the
// limits delete the oldest events of the DLQ alone. When the limits of the
// Stream delete an event of the band in the Stream that came back from the
// DLQ, its state moves to the band out of the Stream with its place, its
// state, and its ordering key, and its bytes move with it. The counts of the
// tenant count the events that hold positions (HeldCount): the events in the
// DLQ and in the band out of the Stream. A ConsumerDeleteDLQ deletes events
// from the DLQ, and their positions when nothing else holds them.
//
// A ConsumerSeek moves a Consumer for one tenant. It deletes with one range
// the band in the Stream of the tenant (keyspace.ConsumerTransientSpan): the
// events that wait for a delivery, the events in process with their
// deadlines and ordering keys, and the keys of the events that came back
// from the DLQ while the Stream has them. It counts one more SEEK of the
// tenant (SeekEpoch), which each delivery in the band in the Stream names,
// so a settlement of a receipt from before it fails. The DLQ and the band
// out of the Stream stay, with their positions, their states, and the
// receipts of their deliveries, which name the epoch of their delivery. So
// the entry of a SEEK writes a bounded number of keys, whatever the state
// of the tenant. Then the visible events of
// the tenant from the place of the SEEK, and not in its DLQ, wait for a delivery: at most commitrequest.MaxSeekEvents
// in the entry of the SEEK, and the rest in the entries of the
// ConsumerBackfills of the Consumer, from a cursor in the counts of the
// tenant up to the events that were visible at the commit of the SEEK. An
// event that becomes visible ahead of the cursor waits for the backfill, so
// no event waits twice. While the backfill goes on, the tenant delivers only
// the events in the Stream that wait at the place of the cursor or before
// it: an event that became visible later, or that a REDRIVE moved back after
// the SEEK, has a later place and waits until the backfill ends, so the
// tenant and each ordering key deliver in the order of the places. A
// redelivery does not wait. Each step of the backfill says that the
// Consumer can deliver more. An event that leaves the DLQ ahead of the
// cursor (REDRIVE, deletion, or a limit of the DLQ) leaves a key that the
// backfill skips, so that the backfill does not give an event that was in
// the DLQ at the SEEK. The counts of the tenant keep the place of the SEEK:
// the events that become visible later wait only from it, and the backfill
// of the start_at of the Consumer skips a tenant that had a SEEK.
//
// The queue of the events of a tenant that wait for a delivery is in the
// order of their places (keyspace.ConsumerQueuePos): their effective visible
// time, and then their enqueue_seq. An event that becomes visible has its
// place by visible_at and seq, which the event alone gives. The events of
// one REDRIVE take places after every event that waits before the commit,
// in the order of seq within it: the commit time, or the last place of the
// tenant when that is later, which a stopped clock needs, with the next
// enqueue_seqs after the places at that time
// (ConsumerTenantStats.NextEnqueueSeq). An event that becomes visible in the
// same microsecond as a REDRIVE, after it, can come before the events of
// that REDRIVE: both became visible in that microsecond, an order that no
// promise gives. The deletion by the limits of a Stream and a backfill find
// the key of an event that became visible from the event alone, with no
// index by event ID.
//
// The deletion of the oldest events by the limits of a Stream deletes the
// state of each Consumer for the event that is not in its DLQ and did not
// come back from it, which ends a delivery and releases its ordering key. TRUNCATE STREAM and PURGE TENANT
// delete the state of each Consumer for the tenant with one range, and the
// keys under the keys of the shard and of the Stream that name the tenant,
// which the counts of the tenant name, with the key of its earliest waiting
// event. The drop of a Consumer deletes its
// state on the shard in entries of their own before the entry of the drop,
// one range for each tenant.
//
// # EMIT ASYNC INTO
//
// The events of EMIT ASYNC INTO wait in the outbox of the shard of their
// sender, in the keys of the kinds outbox_meta and outbox_payload, until
// the shard of their receiver stored them. The operations of EMIT ASYNC
// INTO of the package commitrequest change these keys, and the records of
// the stored events in the keys of the kinds inbox_dedup and retired_dedup
// on the receiver. A run reads them through kv: a point with lookup, and a
// range through a loose window, which no run replays, with the changes of
// the run laid over it. So a commit records in the cache the value of each
// key that it writes, and drops each loose window that a write falls in.
//
// The position of an event is the epoch of the ShardMap, the LSN of the
// entry of its emit, and the order of the emit in the entry. The entry of
// a request gets the LSN after the last entry that the Adjudicator
// appended, because the Adjudicator alone appends the entries of the shard
// in the term, and the Journal numbers them one by one. An entry whose LSN
// is another fails its request as a defect, as does an entry of
// OutboxAck, OutboxDiscard, or OutboxDrop, whose key of the events to
// retire holds that LSN.
//
// The counts of the sender, of the receivers of the Global Shard, of the
// shard, and of the groups change with each event that comes in or goes
// out, so that the limits of the outbox are checked in O(1): a key of
// counts that comes to no event is deleted, except the count of an hour of
// the shard, which stays at 0 until OutboxSweep removes the payloads of the
// hour with one deletion of a range.
//
// An OutboxAck removes each event with deletions of single keys, never with
// a deletion of a range, so that the deletions of ranges of the KV Store
// stay with the operations that are rare: OutboxSweep, OutboxDrop, and
// OutboxDiscard. OutboxDiscard and OutboxDrop remove the events of a group
// from its head, and remember the first commitrequest.MaxOutboxEvents
// event IDs of each group as events that the receiver may have stored,
// because a delivery of those events may have stored them before their
// removal: the records of the receiver then retire, as after an OutboxAck,
// instead of staying.
//
// An OutboxDeliver that PAUSE OUTBOX or a fence of its receiver holds back
// commits no entry: decide answers it before the scheduled events of its
// target become visible, and before its old events expire. A delivery
// finds the record of an event in each hour of retired_dedup that
// OutboxSweep has not removed: by its key in the last
// commitrequest.OutboxRetiredHours+1 hours, and in each older hour that the
// shard still has, which it finds one after another.
//
// OutboxSweep removes at most maxOutboxSweepRanges ranges in one entry.
// The past hours with no live event come first, each with one range, and
// only they set More, so the requests that follow remove at least one of
// them each and end. An hour at least
// commitrequest.OutboxPartialSweepHours old whose events do not all wait
// gets one range for each run of the keys of its payloads between the
// events that wait, with the ranges that are left; when the hour has more
// such runs, the first of them go, and the others stay until the events
// between them go.
package adjudicator

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/outbox"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Journal is the Journal as the Adjudicator uses it. A journal.Log is one.
type Journal interface {
	// Append takes the entry with the bytes data, and returns its Ticket.
	// When it returns an error, the entry got no LSN, and never commits.
	Append(ctx context.Context, data []byte) (logentry.Ticket, error)
	// WaitCommitted waits until the entry of ticket is committed. It
	// returns an error when the entry does not commit, or when it cannot
	// tell whether the entry is committed.
	WaitCommitted(ctx context.Context, ticket logentry.Ticket) error
}

// Metrics records the metrics of the Adjudicator. Its methods are safe for
// concurrent use.
type Metrics interface {
	// TxHistorySize records the size of the history, counted as its budget
	// counts it.
	TxHistorySize(bytes int64)
	// ConsumerCounted records what an appended entry did to the events of
	// the Consumer consumerID.
	ConsumerCounted(consumerID ids.ObjectID, n ConsumerCounts)
	// StreamEmitted records that an appended entry emitted n events into
	// the Stream or the Queue streamID. An event that an INSERT INTO
	// dead_letters() puts in a DLQ is not emitted, though it takes a
	// position of the stream.
	StreamEmitted(streamID ids.ObjectID, n uint64)
	// ScheduleSkipped records that an appended entry skipped the scheduled
	// times n of the automatic firing of the Schedule scheduleID.
	ScheduleSkipped(scheduleID ids.ObjectID, n ScheduleSkips)
	// OutboxDelivered records that an appended entry removed from the
	// outbox of the shard n events of EMIT ASYNC INTO that their receivers
	// stored.
	OutboxDelivered(n uint64)
	// OutboxDiscarded records that an appended entry discarded n events of
	// EMIT ASYNC INTO of the outbox of the shard without delivery, for the
	// cause cause.
	OutboxDiscarded(cause string, n uint64)
}

// ConsumerCounts is what entries did to the events of one Consumer.
type ConsumerCounts struct {
	// Delivered counts the deliveries, and the redeliveries.
	Delivered uint64
	// Acked, Naked, Deferred, and Termed count the settlements of each
	// action.
	Acked, Naked, Deferred, Termed uint64
	// Expired counts the deliveries whose ack_wait passed.
	Expired uint64
	// DeadLetteredMaxDeliver, DeadLetteredMaxDefer, and DeadLetteredTerm
	// count the events that moved to the DLQ, by the reason of the move.
	DeadLetteredMaxDeliver, DeadLetteredMaxDefer, DeadLetteredTerm uint64
}

// Config is what an Adjudicator runs on.
type Config struct {
	// Journal is the Journal to which the Adjudicator appends the entries.
	Journal Journal
	// Closed is the error in the chain of an error of Journal after it
	// closed.
	Closed error
	// NotLeader is the error in the chain of an error of Append when the
	// node is not the leader, or when the leader dropped the entry. The
	// Journal then never commits the entry.
	NotLeader error
	// EntryLost is the error in the chain of an error of WaitCommitted when
	// the entry never commits.
	EntryLost error
	// Clock is the clock under the leader time.
	Clock clock.Clock
	// LeaderTime is the leader time of the last entry before the term. The
	// leader time of each entry of the term is at it or after it.
	// LeaderClock, when non-nil, is shared across Adjudicators on the node so
	// LeaderTime and uuidv7() remain monotonic across shards.
	LeaderClock *LeaderClock
	// LeaderTime is the leader time of the last entry before the term, or
	// the zero Time before the first entry, when LeaderClock is nil.
	LeaderTime time.Time
	// Floor is the LSN of the last entry before the term. Every snapshot of
	// a request of the term is at Floor or after it.
	Floor logentry.LSN
	// CatalogVersion is the catalog version already applied before the term,
	// or 0 before any catalog update.
	CatalogVersion logentry.LSN
	// ObjectIDs is the highest object ID that the instance gave before the
	// term.
	ObjectIDs uint64
	// ShardMapEpoch returns the epoch of the current ShardMap, which the
	// position of an event of EMIT ASYNC INTO holds, and ShardID is the ID
	// of the shard, which the event holds as the shard that committed it.
	// ShardMapEpoch is nil on a shard that sends no such event.
	ShardMapEpoch func() ids.ShardMapEpoch
	ShardID       ids.ShardID
	// Fences are the fences of the tenants of the shard before the term,
	// which LoadFences reads.
	Fences map[keyspace.Tenant]keyspace.TenantFence
	// FenceChanged, when it is not nil, gets the tenant of each entry that
	// sets or removes a fence, after the Adjudicator appended the entry:
	// fenced tells whether the tenant is fenced after it. The Adjudicator
	// calls it while it decides no other request, so it does not block.
	FenceChanged func(tenant keyspace.Tenant, fenced bool)
	// Metrics records the metrics. It is nil when no metric is recorded.
	Metrics Metrics
	// ReadChunk reads uncached 4,096-bit forward bitmap chunks and counters
	// from a state at or after a requested LSN. Required when commit
	// requests carry BitmapEdits or StreamOps; may be nil otherwise.
	ReadChunk commitrequest.ReadChunk
	// ReadState opens the reads of the keys and the ranges of the state of
	// the Streams that the Adjudicator does not hold. Required when commit
	// requests carry StreamOps; may be nil otherwise.
	ReadState commitrequest.ReadState
	// Consumers is what the Adjudicator of a shard whose Streams have
	// Consumers runs on. When it holds no value, the Streams of the shard
	// have no Consumers.
	Consumers opt.Val[ConsumersConfig]
	// SharedData is the limit of the data of the SHARED tables, which only
	// the Adjudicator of the Global Shard keeps.
	SharedData opt.Val[SharedDataConfig]
	// WaitApplied returns a channel that closes when the State Machine of
	// the shard applied the entry at an LSN, or stopped. A ticket whose
	// entry the Journal took lasts until it closes, and a run alone begins
	// once it closes for the last entry. When it is nil, a ticket ends at
	// its release, and a run alone begins at once.
	WaitApplied func(logentry.LSN) <-chan struct{}

	// Memory, when it is not nil, is the budget of the memory of the node.
	// The history holds its memory there as a reservation, and the caches
	// of the bitmap chunks, of the state of the Streams, and of the
	// schedulers of the Consumers hold theirs in its pool of the caches,
	// which they keep within its limit too. StopWaiting gives back what they
	// hold.
	Memory *memlimit.Budget

	// Optional cache budget overrides; zero uses the default (or small-threshold)
	// budget for each cache.
	MaxHistoryBytes       int64
	MaxCounterDeleteBytes int64
	MaxHeldCounters       int
	FlushCounters         int
	MaxBitmapCacheBytes   int64
	MaxStreamCacheBytes   int64
	MaxConsumerSchedBytes int64
}

// ConsumersConfig is what the Adjudicator of a shard whose Streams have
// Consumers runs on.
type ConsumersConfig struct {
	// Source gives the Consumers of the Streams of the shard at a catalog
	// version.
	Source ConsumerSource
	// Ready gets the IDs of the Consumers that can deliver more events after
	// an entry: events wait for them, a redelivery became due, or a
	// settlement made room. The Adjudicator calls it while it decides no
	// other request, so it does not block.
	Ready func(consumers []ids.ObjectID)
	// NextDue gets the earliest deadline that a committed request left, as
	// the NextDue of its answer, once the Journal committed its entry: the
	// time at which a request of the transitions over time has work. It
	// must not block.
	NextDue func(at ids.EpochMicros)
}

// SharedDataConfig is the limit of the data of the SHARED tables.
type SharedDataConfig struct {
	// MaxBytes is the limit of the bytes of the data of the SHARED tables.
	// The Adjudicator keeps no limit when it is not more than 0.
	MaxBytes int64
	// Applied gives the LSN of the last applied entry and the bytes that the
	// applied entries hold.
	Applied func() (logentry.LSN, int64)
}

// Adjudicator decides the commit requests of one term. Its methods are safe
// for concurrent use.
type Adjudicator struct {
	journal Journal
	// closed, notLeader, and entryLost are the errors of Config.
	closed, notLeader, entryLost error
	clock                        *LeaderClock
	metrics                      Metrics

	// serial holds one token. A commit holds it while it decides its
	// request and appends the entry. A run alone holds it from its start to
	// its end. turn holds one token too, which each taker of serial that can
	// append an entry takes first and gives back once it holds serial: a
	// run alone that waits for the shard to apply the entries before it
	// holds turn and not serial, so no entry comes in the meantime.
	serial chan struct{}
	turn   chan struct{}
	// waitApplied is the WaitApplied of the Config.
	waitApplied func(logentry.LSN) <-chan struct{}
	// appended is the LSN of the last entry that the Adjudicator appended,
	// or the floor before the first one. Only the holder of the token of
	// serial uses it. appendedAtomic mirrors appended for concurrent readers.
	appended       logentry.LSN
	appendedAtomic atomic.Uint64
	// floor is the LSN of the last entry before the term. Every entry after
	// it is an entry that the Adjudicator appended.
	floor logentry.LSN
	// refTickets holds the tickets of the tenants.
	refTickets refTickets
	// shared keeps the limit of the data of the SHARED tables. Only the
	// holder of the token of serial uses it.
	shared sharedData
	// catalog is the catalog version of the last entry of the term that
	// changed the catalog, or 0 when none did. Only the holder of the token of
	// serial uses it. catalogLSN is the LSN of that entry on this Adjudicator's
	// journal; only the holder of the token of serial writes it, and callers
	// may observe it concurrently through CatalogLSN.
	catalog    logentry.LSN
	catalogLSN atomic.Uint64
	// history is the history of the entries of the term. Only the holder
	// of the token of serial uses it.
	history history
	// ids gives the object IDs.
	ids objectIDs
	// counters holds the counters of the AUTO_INCREMENT columns and internal
	// row_id_counter keys.
	counters counters
	// fences holds the fences of the tenants of the shard, and
	// fenceChanged is the FenceChanged of the Config.
	fences       *fences
	fenceChanged func(tenant keyspace.Tenant, fenced bool)
	// nextDue is the NextDue of the ConsumersConfig, or nil when the Config
	// has none.
	nextDue func(at ids.EpochMicros)
	// bitmaps holds the bounded LRU cache of canonical 4,096-bit forward
	// bitmap chunks.
	bitmaps bitmapCache
	// streams holds the bounded LRU cache of the state of the Streams.
	streams   streamCache
	readChunk commitrequest.ReadChunk
	readState commitrequest.ReadState
	// waits holds the commits that wait for the Journal.
	waits *waits
	// beforeStop, when it is not nil, runs in StopWaiting before it ends the
	// waits and takes the contexts of the commits. Only tests set it.
	beforeStop func()
	// accounts are the Accounts of the history and of the caches in the
	// budget of the memory of the node.
	accounts []*memlimit.Account
	// afterPreload and afterRetry, when non-nil, run in Commit after preload
	// before taking serial (Window W1) and after decide returns retry=true
	// (Window W2). Only tests set them.
	afterPreload func(context.Context)
	afterRetry   func(context.Context)
	// beforeFill, when non-nil, runs in decide under the token of serial
	// before the fill of the marks of the entry. Only tests set it.
	beforeFill func()
}

// Start starts the Adjudicator of a term on c.
func Start(c Config) *Adjudicator {
	lc := c.LeaderClock
	if lc == nil {
		lc = NewLeaderClock(c.Clock, c.LeaderTime)
	}
	histMax := int64(maxHistoryBytes)
	if c.MaxHistoryBytes > 0 {
		histMax = c.MaxHistoryBytes
	}
	delBudget := int64(maxDeleteBytes)
	if c.MaxCounterDeleteBytes > 0 {
		delBudget = c.MaxCounterDeleteBytes
	}
	heldMax := int(testport.Threshold(maxHeldCounters, smallHeldCounters))
	if c.MaxHeldCounters > 0 {
		heldMax = c.MaxHeldCounters
	}
	flushMax := int(testport.Threshold(flushCounters, smallFlushCounters))
	if c.FlushCounters > 0 {
		flushMax = c.FlushCounters
	}
	bmMax := testport.Threshold(int64(maxBitmapCacheBytes), int64(smallBitmapCacheBytes))
	if c.MaxBitmapCacheBytes > 0 {
		bmMax = c.MaxBitmapCacheBytes
	}
	streamMax := testport.Threshold(maxStreamCacheBytes, smallStreamCacheBytes)
	if c.MaxStreamCacheBytes > 0 {
		streamMax = c.MaxStreamCacheBytes
	}
	a := &Adjudicator{
		journal:    c.Journal,
		closed:     c.Closed,
		notLeader:  c.NotLeader,
		entryLost:  c.EntryLost,
		clock:      lc,
		metrics:    c.Metrics,
		serial:     make(chan struct{}, 1),
		turn:       make(chan struct{}, 1),
		appended:   c.Floor,
		floor:      c.Floor,
		refTickets: refTickets{queues: map[keyspace.Tenant]*tenantRefQueue{}, applied: c.WaitApplied},
		catalog:    c.CatalogVersion,
		history:    history{floor: c.Floor, max: histMax},
		ids:        objectIDs{highest: c.ObjectIDs},
		counters:   counters{held: map[string]*counter{}, max: heldMax, flush: flushMax, floor: c.Floor, deleteBudget: delBudget, deletesFrom: c.Floor},
		bitmaps:    newBitmapCache(c.Floor, bmMax),
		streams:    newStreamCache(c.Floor, streamMax),
		readChunk:  c.ReadChunk,
		readState:  c.ReadState,
		waits:      newWaits(),

		fences:       newFences(c.Fences),
		fenceChanged: c.FenceChanged,
		waitApplied:  c.WaitApplied,
	}
	if sd, ok := c.SharedData.Get(); ok {
		a.shared = sharedData{max: sd.MaxBytes, applied: sd.Applied}
	}
	var source ConsumerSource
	var ready func([]ids.ObjectID)
	if cc, ok := c.Consumers.Get(); ok {
		source, ready, a.nextDue = cc.Source, cc.Ready, cc.NextDue
	}
	a.appendedAtomic.Store(uint64(c.Floor))
	a.streams.cons = newConsumers(source, ready, c.CatalogVersion)
	a.streams.cons.fences = a.fences
	a.streams.newID = lc.NewV7
	a.streams.outbox = outbox.NewConfig(c.ShardID, c.ShardMapEpoch, commitrequest.OutboxQuotas())
	if c.MaxConsumerSchedBytes > 0 {
		a.streams.cons.maxBytes = c.MaxConsumerSchedBytes
	}
	if c.CatalogVersion > 0 {
		a.catalogLSN.Store(uint64(c.Floor))
	}
	if a.metrics == nil {
		a.metrics = noMetrics{}
	}
	a.streams.cons.metrics = a.metrics
	a.share(c.Memory)
	a.metrics.TxHistorySize(0)
	return a
}

// share makes the history and the caches of a hold their memory in the
// budget b: the history as a reservation, and the caches in the pool of the
// caches.
func (a *Adjudicator) share(b *memlimit.Budget) {
	if b == nil {
		return
	}
	pool := b.Caches()
	hist, bm, st, cons := b.Reservation(), pool.Account(), pool.Account(), pool.Account()
	a.accounts = []*memlimit.Account{hist, bm, st, cons}
	a.history.mem = hist
	a.history.charge()
	a.bitmaps.pool, a.bitmaps.mem = pool, bm
	a.streams.cache.Share(pool, st)
	a.streams.cons.pool, a.streams.cons.mem = pool, cons
}

// checkMark returns an error when the Adjudicator cannot fill the mark m.
func checkMark(m commitrequest.Mark) error {
	switch m.Value {
	case commitrequest.HighestObjectID, commitrequest.LeaderTime, commitrequest.Counter:
		return nil
	}
	return fmt.Errorf("a mark has the value %d, which has no meaning", m.Value)
}

// noMetrics records nothing.
type noMetrics struct{}

func (noMetrics) TxHistorySize(int64)                          {}
func (noMetrics) ConsumerCounted(ids.ObjectID, ConsumerCounts) {}
func (noMetrics) StreamEmitted(ids.ObjectID, uint64)           {}
func (noMetrics) ScheduleSkipped(ids.ObjectID, ScheduleSkips)  {}
func (noMetrics) OutboxDelivered(uint64)                       {}
func (noMetrics) OutboxDiscarded(string, uint64)               {}

// LeaderTime returns the leader time now. It does not go back: the leader
// time of an entry that the Adjudicator appends later is at it or after it.
func (a *Adjudicator) LeaderTime() time.Time { return a.clock.Now() }

// NewV7 returns a UUID of version 7 on the leader time. It is greater than
// every UUID that NewV7 returned before, and every UUID that a committed
// transaction of an earlier term wrote.
func (a *Adjudicator) NewV7() uuid.UUID { return a.clock.NewV7() }

// CatalogLSN returns the LSN of the last entry that changed the catalog on
// this Adjudicator's journal, or 0 when none did. It reflects the entry as
// soon as the Adjudicator appends it to the Journal, before the Journal
// commits it.
func (a *Adjudicator) CatalogLSN() logentry.LSN { return logentry.LSN(a.catalogLSN.Load()) }

// AppendedLSN returns the LSN of the last entry that the Adjudicator appended
// to its journal, or the initial floor before the first append.
func (a *Adjudicator) AppendedLSN() logentry.LSN { return logentry.LSN(a.appendedAtomic.Load()) }

// lock takes the token of serial, after the token of turn, which it gives
// back once it holds serial. It fails when ctx ends first.
func (a *Adjudicator) lock(ctx context.Context) error {
	if err := takeToken(ctx, a.turn); err != nil {
		return err
	}
	defer func() { <-a.turn }()
	return takeToken(ctx, a.serial)
}

// lockRead takes the token of serial without the token of turn, for a read
// that appends no entry. It fails when ctx ends first.
func (a *Adjudicator) lockRead(ctx context.Context) error { return takeToken(ctx, a.serial) }

// unlock gives back the token of serial.
func (a *Adjudicator) unlock() { <-a.serial }

// takeToken takes the one token of the channel token. It fails when ctx ends
// first.
func takeToken(ctx context.Context, token chan struct{}) error {
	//detcheck:allow serializes concurrent callers entering the adjudicator and honors caller context cancellation
	select {
	case token <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Commit decides the request req, and answers it. When the answer is
// Committed and req has mutations, the Journal committed the entry. The
// commits that arrive together share one sync of the Journal.
//
// Commit returns an error, and no answer, when the request did not run: ctx
// ended before the Journal took the entry, the Journal is closed or the node
// is not the leader (LEADER_UNAVAILABLE), the Journal knows that it lost the
// entry (LEADER_UNAVAILABLE), or the request is not valid. The Journal then
// never commits an entry of req.
//
// When the answer is Committed with an entry, ctx stays among the contexts
// that StopWaiting returns until the caller calls Release with the Ticket of
// the answer.
func (a *Adjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if err := checkMarks(req.Marks); err != nil {
		return commitrequest.Answer{}, err
	}
	if err := checkRaises(req.CounterRaises, req.Marks); err != nil {
		return commitrequest.Answer{}, err
	}
	if err := checkBitmapEdits(req.BitmapEdits, a.readChunk); err != nil {
		return commitrequest.Answer{}, err
	}
	streams, err := checkStreamOps(req, a.readState)
	if err != nil {
		return commitrequest.Answer{}, err
	}
	pre := preloaded{streams: initialWants(req, streams)}
	for {
		if err := a.preload(ctx, req, &pre); err != nil {
			a.endUnlocked(ctx, &pre)
			return commitrequest.Answer{}, err
		}
		if a.afterPreload != nil {
			a.afterPreload(ctx)
		}
		if err := a.lock(ctx); err != nil {
			a.endUnlocked(ctx, &pre)
			return commitrequest.Answer{}, err
		}
		ans, retry, err := a.decide(ctx, req, &pre, false)
		if err != nil || !retry {
			a.end(&pre, ans)
		}
		a.unlock()
		if err != nil {
			return commitrequest.Answer{}, err
		}
		if retry {
			if a.afterRetry != nil {
				a.afterRetry(ctx)
			}
			continue
		}
		return a.await(ctx, ans)
	}
}

// Alone is a run alone: while it lasts, the Adjudicator decides no other
// request. It covers every range. The snapshot of a run alone is at the last
// entry that the Adjudicator appended, so its request does not conflict: the
// only entries after its snapshot are the promotions of the scheduled
// events of its Streams, which its commit appends before its own entry, and
// its reads are checked before them.
type Alone struct {
	a *Adjudicator
	// lsn is the LSN of the last entry when the run began.
	lsn logentry.LSN
	// ended is true after the run ended. away is true while Outside runs
	// its wait without the token of serial.
	ended, away bool
}

// Alone begins a run alone. It fails when ctx ends first. The caller ends the
// run with Commit or with End.
//
// The run begins once the State Machine of the shard applied the last entry
// that the Adjudicator appended, so that the snapshot of the run at that
// entry needs no wait. Alone waits for it without the token of serial: it
// holds the token of turn then, so no request appends an entry before the
// run begins. It fails with LEADER_UNAVAILABLE when StopWaiting ends the
// term during that wait.
func (a *Adjudicator) Alone(ctx context.Context) (*Alone, error) {
	if err := takeToken(ctx, a.turn); err != nil {
		return nil, err
	}
	defer func() { <-a.turn }()
	if err := takeToken(ctx, a.serial); err != nil {
		return nil, err
	}
	lsn := a.appended
	if a.waitApplied == nil {
		return &Alone{a: a, lsn: lsn}, nil
	}
	applied := a.waitApplied(lsn)
	select {
	case <-applied:
		return &Alone{a: a, lsn: lsn}, nil
	default:
	}
	a.unlock()
	//detcheck:allow a run alone waits for the apply of the entries before it, the end of the term, or the end of its request
	select {
	case <-applied:
	case <-a.waits.stopped():
		return nil, dberr.New(reasons.LeaderUnavailable, "the term of the leader ended while the run alone waited for the shard to apply the entries before it, so the transaction did not commit")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := takeToken(ctx, a.serial); err != nil {
		return nil, err
	}
	return &Alone{a: a, lsn: a.appended}, nil
}

// LSN returns the LSN of the last entry that the Adjudicator appended before
// the run alone. The run reads the state at it.
func (r *Alone) LSN() logentry.LSN { return r.lsn }

// Outside runs wait without the token of serial, so that other requests
// run while wait waits, and then takes the token again, with the token of
// turn first, as a commit does. The entries of other requests can then
// come after the snapshot of the run: Commit checks the reads of the
// request of the run against them, as it checks them against the entries
// before the run, before it appends anything. When wait fails, or ctx ends
// before the token, the run ends, and Outside returns the error. Outside
// after the end of the run fails, and runs nothing.
func (r *Alone) Outside(ctx context.Context, wait func(context.Context) error) error {
	if r.ended {
		return errors.New("the run alone ended before its wait outside the token of serial")
	}
	r.away = true
	r.a.unlock()
	err := wait(ctx)
	if err == nil {
		err = r.a.lock(ctx)
	}
	r.away = false
	if err != nil {
		r.ended = true
		return err
	}
	return nil
}

// Commit decides the request req of the run alone, and ends the run before
// it waits for the Journal. Its answers and errors are those of
// Adjudicator.Commit. A run alone decides one request: Commit after the end
// of the run fails, and the request does not run.
func (r *Alone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if r.ended {
		return commitrequest.Answer{}, errors.New("the run alone ended before its commit, so the request did not run")
	}
	ans, err := r.decide(ctx, req)
	r.End()
	if err != nil {
		return commitrequest.Answer{}, err
	}
	return r.a.await(ctx, ans)
}

// decide decides the request req of the run alone, and appends its entry
// when it commits.
func (r *Alone) decide(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if err := checkMarks(req.Marks); err != nil {
		return commitrequest.Answer{}, err
	}
	if err := checkRaises(req.CounterRaises, req.Marks); err != nil {
		return commitrequest.Answer{}, err
	}
	if err := checkBitmapEdits(req.BitmapEdits, r.a.readChunk); err != nil {
		return commitrequest.Answer{}, err
	}
	streams, err := checkStreamOps(req, r.a.readState)
	if err != nil {
		return commitrequest.Answer{}, err
	}
	// The reads of the run are checked once, against the entries after its
	// snapshot: those of other requests while the run waited outside the
	// token of serial, if it did. Each entry after them is a promotion of
	// this commit.
	if ans, ok := r.a.conflict(req); ok {
		return ans, nil
	}
	pre := preloaded{streams: initialWants(req, streams)}
	for {
		if err := r.a.preload(ctx, req, &pre); err != nil {
			r.a.end(&pre, commitrequest.Answer{})
			return commitrequest.Answer{}, err
		}
		ans, retry, err := r.a.decide(ctx, req, &pre, true)
		if err != nil || !retry {
			r.a.end(&pre, ans)
			return ans, err
		}
	}
}

// End ends the run alone. A call after the end does nothing. A run that
// does not hold the token of serial, as when a panic left the wait of
// Outside, gives back no token.
func (r *Alone) End() {
	if !r.ended {
		r.ended = true
		if !r.away {
			r.a.unlock()
		}
	}
}

// checkMarks fails when any mark of marks cannot be filled.
func checkMarks(marks []commitrequest.Mark) error {
	for _, m := range marks {
		if err := checkMark(m); err != nil {
			return err
		}
	}
	return nil
}

// preloaded holds what a request needs that the caches did not hold, read
// before the caller takes the token of serial. Its streams lives across the
// tries of the request, and gathers what each try asked for.
//
// promoted and dropping live across the tries too: promoted is the Ticket
// of the last entry that promoteDue appended for the request, or the zero
// Ticket, and dropping holds the Consumers whose drop detachDropped began
// for the request.
type preloaded struct {
	chunks   map[string]loadedChunk
	counters map[string]loadedChunk
	raised   map[string]loadedCounter
	streams  *streamLoads
	promoted logentry.Ticket
	dropping []ids.ObjectID
}

// end ends what the tries of the request left once the request has its
// answer ans, or none: no one waits for the last promotion unless it is the
// entry of ans, and the Consumers whose drop the request began take
// requests again. The caller holds the token of serial.
func (a *Adjudicator) end(pre *preloaded, ans commitrequest.Answer) {
	if !pre.promoted.IsZero() && (ans.Kind != commitrequest.Committed || ans.Ticket != pre.promoted) {
		a.waits.done(pre.promoted)
	}
	pre.promoted = logentry.Ticket{}
	for _, id := range pre.dropping {
		if s, ok := a.streams.cons.scheds[id]; ok {
			s.dropping = false
		}
	}
	pre.dropping = nil
}

// endUnlocked is end for a caller that does not hold the token of serial:
// it takes the token for it, also when ctx ended, when the tries left
// something to end.
func (a *Adjudicator) endUnlocked(ctx context.Context, pre *preloaded) {
	if pre.promoted.IsZero() && len(pre.dropping) == 0 {
		return
	}
	if err := a.lock(context.WithoutCancel(ctx)); err != nil {
		return
	}
	a.end(pre, commitrequest.Answer{})
	a.unlock()
}

// preload reads the bitmap chunks, any evicted counters deleted in the same
// batch, the counters that req raises, and the state of the Streams of req
// that the caches do not hold.
func (a *Adjudicator) preload(ctx context.Context, req commitrequest.Request, pre *preloaded) error {
	chunks, err := a.bitmaps.preload(ctx, req.BitmapEdits, req.Mutations, a.readChunk)
	if err != nil {
		return err
	}
	counters, err := a.counters.preloadDeleted(ctx, req.Marks, req.Mutations, a.readChunk)
	if err != nil {
		return err
	}
	raised, err := a.counters.preloadRaised(req.CounterRaises, a.readCounter(ctx))
	if err != nil {
		return err
	}
	pre.chunks, pre.counters, pre.raised = chunks, counters, raised
	return a.streams.preload(ctx, pre.streams, a.readState)
}

// decide decides the request req, and appends its entry when it commits. The
// caller holds the token of serial. retry is true when a cache dropped what
// req needs after preload, when the decision needs more of the state of
// the Streams, or when decide appended an entry of a promotion or of the
// drop of a Consumer and more of them follow: the caller lets go of the
// token, preloads again, and decides again, so that other requests run
// between the entries. A run alone holds the token through its request, and
// decide then appends every such entry at once.
//
// decide first answers an OutboxDeliver that PAUSE OUTBOX or a fence of its
// receiver holds back, with no entry, as heldDelivery says. Then it makes
// visible the scheduled events of the Streams that req references whose
// visible_at is at or before the leader time of req, in entries of their
// own, as promoteDue does: all of them, before the check of the reads. Then
// it checks the reads of req against the history, unless alone is true: a
// run alone checks them before, as conflict does.
//
// A request aborts when the history cannot tell what an entry after its
// snapshot wrote, or when such an entry wrote into a range that it read. The
// check comes before the check of the catalog, because a request that
// aborts reads again. A request with no write gets the check only. A
// request with an operation on the DLQ or the place of a Consumer whose
// drop another request began aborts too, with no read named: the entries of
// the drop write the state of the Consumer.
func (a *Adjudicator) decide(ctx context.Context, req commitrequest.Request, pre *preloaded, alone bool) (ans commitrequest.Answer, retry bool, err error) {
	fence, err := a.fences.decide(req)
	if err != nil {
		return commitrequest.Answer{}, false, err
	}
	now := a.clock.NowAtLeast(req.MinCommitTime)
	if pre.streams != nil {
		pre.streams.catalog = a.catalog
	}
	if outcomes, held, retry, err := a.streams.heldDelivery(req.StreamOps, pre.streams, now); err != nil || retry {
		return commitrequest.Answer{}, retry, err
	} else if held {
		return commitrequest.Answer{Kind: commitrequest.Committed, OutboxDeliver: outcomes}, false, nil
	}
	if retry, err = a.promoteDue(ctx, pre, now, !alone); err != nil || retry {
		return commitrequest.Answer{}, retry, err
	}
	if !alone {
		if ans, ok := a.conflict(req); ok {
			return ans, false, nil
		}
	}
	if req.NoWrite() && !fence.Writes() {
		return commitrequest.Answer{Kind: commitrequest.Committed}, false, nil
	}
	target, hasTarget := req.TargetCatalogVersion.Get()
	if logentry.LSN(req.BaseCatalogVersion) < a.catalog || (req.ChangesCatalog && hasTarget && logentry.LSN(target) <= a.catalog) {
		return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: a.CatalogLSN()}, false, nil
	}
	if retry, err := a.detachDropped(ctx, req, pre, now, !alone); err != nil || retry {
		return commitrequest.Answer{}, retry, err
	}
	updates, sharedChunks, missing, err := a.bitmaps.prepare(req.BitmapEdits, req.Mutations, pre.chunks)
	if err != nil || len(missing) > 0 {
		return commitrequest.Answer{}, len(missing) > 0, err
	}
	sharedDelta := req.SharedDataDelta + sharedChunks
	if err := a.shared.check(sharedDelta); err != nil {
		return commitrequest.Answer{}, false, err
	}
	run, err := a.streams.prepare(req.StreamOps, pre.streams, now, fenceStep{tenant: req.Tenant, out: fence}, outboxStep{next: a.appended + 1, sender: req.Tenant})
	if errors.Is(err, errConsumerDropping) {
		return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict, LSN: a.appended, Read: -1}, false, nil
	}
	if err != nil || run == nil {
		return commitrequest.Answer{}, run == nil && err == nil, err
	}
	deleted, retryCounters := a.counters.prepareDeleted(req.Marks, req.Mutations, pre.counters, a.readChunk != nil)
	if retryCounters {
		return commitrequest.Answer{}, true, nil
	}
	var token [32]byte
	if req.FencePrecondition != nil {
		token = req.FencePrecondition.Token.Sum()
	}
	change, fenceMutation, fenceWrites, err := a.fences.prepare(req.Tenant, fence, token, now, a.clock.NewV7)
	if err != nil {
		return commitrequest.Answer{}, false, err
	}
	raises, ok := a.counters.prepareRaises(req.CounterRaises, pre.raised)
	if !ok {
		return commitrequest.Answer{}, true, nil
	}
	if a.beforeFill != nil {
		a.beforeFill()
	}
	mutations, filled := a.fill(req.Mutations, req.Marks, now, deleted, raises)
	if fenceWrites {
		mutations = append(slices.Clip(mutations), fenceMutation)
	}
	streams := run.mutations()
	if len(streams) == 0 && !fenceWrites && transitionOnly(req) {
		a.streams.applyConsumers(run)
		return commitrequest.Answer{Kind: commitrequest.Committed, LSN: pre.promoted.LSN(), Ticket: pre.promoted, More: run.more(), NextDue: run.nextDue(), TickLeft: run.tickGone(),
			OutboxDeliver: run.outboxDeliver(), OutboxDiscarded: run.outboxDiscarded()}, false, nil
	}
	if len(updates) > 0 || len(streams) > 0 {
		out := make([]logentry.Mutation, 0, len(mutations)+len(updates)+len(streams))
		out = append(out, mutations...)
		for _, u := range updates {
			if len(u.data) == 0 {
				out = append(out, logentry.TableDelete{Key: u.key})
			} else {
				out = append(out, logentry.TablePut{Key: u.key, Value: u.data})
			}
		}
		mutations = append(out, streams...)
	}
	if req.Finalize != nil {
		more, err := req.Finalize(commitrequest.Finalized{CommitTime: now, Emits: run.emits()})
		if err != nil {
			return commitrequest.Answer{}, false, err
		}
		mutations = append(mutations, more...)
	}
	// The entry holds the catalog version 0 when the request sets none.
	ticket, err := a.append(ctx, now, logentry.LSN(target), mutations)
	if err != nil {
		return commitrequest.Answer{}, false, err
	}
	lsn := ticket.LSN()
	if run.outboxUsedLSN() && lsn != run.outboxNext() {
		// The Journal took the entry, and no caller of the commit waits
		// for it.
		a.waits.done(ticket)
		return commitrequest.Answer{}, false, fmt.Errorf("the entry of a request of EMIT ASYNC INTO got the LSN %d, and its keys hold the LSN %d that the Adjudicator gave it", lsn, run.outboxNext())
	}
	if req.RefTicket != 0 {
		a.refTickets.appended(req.Tenant, req.RefTicket, lsn)
	}
	a.shared.appended(lsn, sharedDelta)
	a.counters.appended(ticket, filled, req.Mutations)
	a.bitmaps.commit(lsn, req.Mutations, updates)
	if fenceWrites {
		a.fences.commit(change)
	}
	a.streams.commit(lsn, req.Mutations, run)
	writes := req.Writes
	runWrites := run.writes()
	if len(updates) > 0 || len(runWrites) > 0 || fenceWrites {
		allWrites := make([]commitrequest.Range, 0, len(req.Writes)+len(updates)+len(runWrites)+1)
		allWrites = append(allWrites, req.Writes...)
		for _, u := range updates {
			allWrites = append(allWrites, commitrequest.Point(u.key))
		}
		if fenceWrites {
			allWrites = append(allWrites, commitrequest.Point(change.key))
		}
		writes = append(allWrites, runWrites...)
	}
	a.history.add(lsn, writes)
	if fenceWrites {
		if a.fenceChanged != nil {
			a.fenceChanged(change.tenant, !change.unfence)
		}
	}
	if req.ChangesCatalog {
		a.catalogLSN.Store(uint64(lsn))
		if hasTarget {
			a.catalog = logentry.LSN(target)
		} else {
			a.catalog = lsn
		}
	}
	a.metrics.TxHistorySize(a.history.size)
	return commitrequest.Answer{Kind: commitrequest.Committed, LSN: lsn, Ticket: ticket, CommitTime: now, Emits: run.emits(), Deliveries: run.deliveries(), More: run.more(), NextDue: run.nextDue(), TickLeft: run.tickGone(),
		OutboxDeliver: run.outboxDeliver(), OutboxDiscarded: run.outboxDiscarded()}, false, nil
}

// detachDropped takes each Consumer that the catalog change req drops off
// the shard before the entry of req: in entries of their own, it deletes the
// state of its tenants and the keys of the Stream that its DLQ holds. The entry of req then deletes what is
// left of its state. Each entry changes at most maxConsumerChanges tenants
// or events. A Consumer whose Stream req drops as well needs none of it.
// retry is true when a step needs state that the cache does not hold, and,
// when yield is true, after an entry that left more of the drop: the
// Consumer stays dropping across the tries, so that no request between
// them delivers or settles its events, until the request has its answer.
func (a *Adjudicator) detachDropped(ctx context.Context, req commitrequest.Request, pre *preloaded, now time.Time, yield bool) (retry bool, err error) {
	if pre.streams == nil || !req.ChangesCatalog {
		return false, nil
	}
	ids, streams := droppedConsumers(req.Mutations)
	for _, id := range ids {
		for {
			run, done, err := a.streams.prepareDetach(id, pre.streams, now, streams)
			// The step marks the Consumer dropping also when it then needs
			// more state or fails, so the request ends the mark with the
			// other tries.
			if s, ok := a.streams.cons.scheds[id]; ok && s.dropping && !slices.Contains(pre.dropping, id) {
				pre.dropping = append(pre.dropping, id)
			}
			if err != nil || run == nil {
				return run == nil && err == nil, err
			}
			if mutations := run.mutations(); len(mutations) > 0 {
				ticket, err := a.append(ctx, now, 0, mutations)
				if err != nil {
					return false, err
				}
				a.waits.done(ticket)
				a.streams.commit(ticket.LSN(), nil, run)
				a.history.add(ticket.LSN(), run.writes())
				a.metrics.TxHistorySize(a.history.size)
				if yield && !done {
					return true, nil
				}
			}
			if done {
				break
			}
		}
	}
	return false, nil
}

// conflict returns the answer Aborted when the history cannot tell what an
// entry after the snapshot of req wrote, or when such an entry wrote into a
// range that req read. The caller holds the token of serial.
func (a *Adjudicator) conflict(req commitrequest.Request) (commitrequest.Answer, bool) {
	r, idx, ok := a.history.check(req.Snapshot, req.Reads)
	if !ok {
		return commitrequest.Answer{}, false
	}
	if r != commitrequest.Conflict {
		idx = 0
	}
	return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: r, LSN: a.appended, Read: idx}, true
}

// promoteDue makes the scheduled events of each Stream of pre whose
// visible_at is at or before the leader time now visible, before the
// request of pre is decided at now. Each entry is the entry of one
// StreamPromote, which makes at most commitrequest.MaxPromotedEvents events
// visible, and promoteDue appends them until a StreamPromote finds no such
// event. So the history has their writes when Commit checks the reads of
// the request, and a request that read the events of such a Stream at a
// snapshot before them conflicts. The entry of the request comes after them,
// and the Journal commits the entries in the order of their LSNs, so a
// caller that waits for the entry of the request waits for them too.
// pre.promoted is the Ticket of the last of them, across the tries of the
// request: the caller answers a request of transitions that writes no entry
// of its own with it, and records that no one waits for it otherwise.
// retry is true when promoteDue needs state that the cache does not hold,
// and, when yield is true, after an entry that made the most events of one
// entry visible: the caller decides again, and promoteDue goes on.
func (a *Adjudicator) promoteDue(ctx context.Context, pre *preloaded, now time.Time, yield bool) (retry bool, err error) {
	if pre.streams == nil {
		return false, nil
	}
	for _, id := range pre.streams.streams {
		for {
			run, err := a.streams.prepare([]commitrequest.StreamOp{commitrequest.StreamPromote{Stream: id}}, pre.streams, now, fenceStep{}, outboxStep{})
			if err != nil || run == nil {
				return run == nil && err == nil, err
			}
			mutations := run.mutations()
			if len(mutations) == 0 {
				break
			}
			ticket, err := a.append(ctx, now, 0, mutations)
			if err != nil {
				return false, err
			}
			if !pre.promoted.IsZero() {
				a.waits.done(pre.promoted)
			}
			pre.promoted = ticket
			a.streams.commit(ticket.LSN(), nil, run)
			a.history.add(ticket.LSN(), run.writes())
			a.metrics.TxHistorySize(a.history.size)
			if yield && run.more() {
				return true, nil
			}
		}
	}
	return false, nil
}

// fill returns the mutations of an entry: mutations, and then the write of
// each mark of marks. now is the leader time of the entry. A mark of a
// counter that the Adjudicator no longer holds writes nothing, unless the
// entry deletes the counter: then it writes the counter of deleted, as
// prepareDeleted returned it. fill also returns the value that each other
// mark of a counter writes. The caller
// holds the token of serial, so the values of the marks follow the order of
// the LSNs. A mark of a counter of raises writes the value raised, also when
// the Adjudicator does not hold the counter.
func (a *Adjudicator) fill(mutations []logentry.Mutation, marks []commitrequest.Mark, now time.Time, deleted map[string]deletedCounter, raises map[string]raising) ([]logentry.Mutation, []filled) {
	if len(marks) == 0 {
		return mutations, nil
	}
	out := make([]logentry.Mutation, 0, len(mutations)+len(marks))
	out = append(out, mutations...)
	var counters []filled
	for _, m := range marks {
		var v uint64
		switch m.Value {
		case commitrequest.HighestObjectID:
			v = a.ids.last()
		case commitrequest.LeaderTime:
			// The leader time does not go back, and starts after the epoch.
			out = append(out, logentry.TablePut{Key: m.Key, Value: m.FillLeaderTime(now, opt.None[[]byte]())})
			continue
		case commitrequest.Counter:
			if r, ok := raises[string(m.Key)]; ok {
				var c *counter
				c, v = a.counters.raised(m.Key, r)
				counters = append(counters, filled{c: c, value: v, raise: &r, mark: m})
				break
			}
			c, high := a.counters.value(m.Key)
			if c == nil {
				d, ok := deleted[string(m.Key)]
				if !ok {
					continue
				}
				if d.c == nil {
					if len(d.data) > 0 {
						out = append(out, logentry.TablePut{Key: m.Key, Value: d.data})
					}
					continue
				}
				c, high = d.c, a.counters.highOf(d.c)
			}
			v = high
			counters = append(counters, filled{c: c, value: v})
		}
		value := make([]byte, 0, m.EncodedLen())
		value = binary.AppendUvarint(append(value, m.Prefix...), v)
		for _, plus := range m.Plus {
			value = binary.AppendUvarint(value, v+plus)
		}
		value = append(value, m.Suffix...)
		out = append(out, logentry.TablePut{Key: m.Key, Value: value})
	}
	return out, counters
}

// append appends the entry of mutations with the leader time now, and
// returns its Ticket. The caller holds the token of serial, so the leader
// times of the entries do not go back in the order of their LSNs.
//
// When append fails, the Journal did not take the entry, and never commits
// it. It fails with LEADER_UNAVAILABLE when the Journal is closed, or when
// the node is not the leader.
func (a *Adjudicator) append(ctx context.Context, now time.Time, catalogVersion logentry.LSN, mutations []logentry.Mutation) (logentry.Ticket, error) {
	data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: now, CatalogVersion: catalogVersion, Mutations: mutations})
	if err != nil {
		return logentry.Ticket{}, fmt.Errorf("encode the entry of %d mutations: %w", len(mutations), err)
	}
	a.waits.handOver(ctx)
	ticket, err := a.journal.Append(ctx, data)
	a.waits.handedOver(ticket, err == nil)
	switch {
	case err == nil:
		a.appended = ticket.LSN()
		a.appendedAtomic.Store(uint64(ticket.LSN()))
		return ticket, nil
	case ctx.Err() != nil:
		return logentry.Ticket{}, ctx.Err()
	case a.closed != nil && errors.Is(err, a.closed):
		return logentry.Ticket{}, dberr.New(reasons.LeaderUnavailable, "the log layer is closed, so the transaction did not commit")
	case a.notLeader != nil && errors.Is(err, a.notLeader):
		return logentry.Ticket{}, dberr.New(reasons.LeaderUnavailable, "the node is not the leader of the log layer, so the transaction did not commit")
	}
	return logentry.Ticket{}, fmt.Errorf("append the entry of %d mutations: %w", len(mutations), err)
}

// await waits until the Journal committed the entry of the answer ans, when
// ans is Committed with an entry, and returns the answer. A Committed
// answer with a NextDue gives it to the NextDue of the ConsumersConfig
// then. It fails with LEADER_UNAVAILABLE when the Journal knows that the
// entry never commits.
// It answers Unknown with COMMIT_RESULT_UNKNOWN when the Journal cannot tell
// whether the entry commits, and when StopWaiting ends the wait first. It
// answers Unknown with the error of ctx when ctx ends first.
func (a *Adjudicator) await(ctx context.Context, ans commitrequest.Answer) (commitrequest.Answer, error) {
	ans, err := a.awaitEntry(ctx, ans)
	if err == nil && ans.Kind == commitrequest.Committed && a.nextDue != nil {
		if due, ok := ans.NextDue.Get(); ok {
			a.nextDue(due)
		}
	}
	return ans, err
}

// awaitEntry is await before it gives the NextDue of the answer.
func (a *Adjudicator) awaitEntry(ctx context.Context, ans commitrequest.Answer) (commitrequest.Answer, error) {
	if ans.Kind != commitrequest.Committed || ans.Ticket.IsZero() {
		return ans, nil
	}
	wctx, stop := a.waits.until(ctx)
	defer stop()
	err := a.journal.WaitCommitted(wctx, ans.Ticket)
	if err == nil {
		return ans, nil
	}
	a.waits.done(ans.Ticket)
	switch {
	case a.entryLost != nil && errors.Is(err, a.entryLost):
		return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "the log layer lost the entry of the transaction after a change of the leader, so the transaction did not commit")
	case ctx.Err() != nil:
		return commitrequest.Answer{Kind: commitrequest.Unknown, Err: ctx.Err()}, nil
	case a.waits.passed():
		return commitrequest.Answer{Kind: commitrequest.Unknown, Err: dberr.New(reasons.CommitResultUnknown, "the server stopped waiting for the log layer to confirm the commit of the entry of the transaction, because the wait for the transactions in progress reached its limit while the server stops; the transaction may have committed or not")}, nil
	}
	return commitrequest.Answer{Kind: commitrequest.Unknown, Err: dberr.New(reasons.CommitResultUnknown, "the log layer did not confirm the commit of the entry of the transaction, so the transaction may have committed or not")}, nil
}

// Release records that the caller of the commit of the entry of ticket,
// which the Adjudicator answered with Committed, no longer waits for the
// entry.
func (a *Adjudicator) Release(ticket logentry.Ticket) { a.waits.done(ticket) }

// StopWaiting ends the wait of each commit for the Journal, and closes the
// channel of Stopped. A commit whose entry the Journal has not committed
// answers Unknown with COMMIT_RESULT_UNKNOWN at once, because the Journal
// took the entry and can still commit it. The commits that hand their
// entries to the Journal after StopWaiting do not wait either.
//
// StopWaiting returns the contexts of the commits that hand their entries to
// the Journal, of the commits whose entries the Journal took, and of the
// commits answered Committed whose callers did not call Release yet. It takes
// them at the moment it ends the waits, so a caller that Stopped wakes, and
// that calls Release at once, is among them. It gives back the memory that
// the history and the caches hold in the budget of the node.
func (a *Adjudicator) StopWaiting() []context.Context {
	if a.beforeStop != nil {
		a.beforeStop()
	}
	for _, acc := range a.accounts {
		acc.Close()
	}
	return a.waits.stop()
}

// Stopped returns a channel that closes when StopWaiting is called. The
// caller of a commit stops its own wait for the entry then.
func (a *Adjudicator) Stopped() <-chan struct{} { return a.waits.stopped() }

// objectIDs gives the object IDs. A transaction takes an ID from it, and not
// from the state of its snapshot, so the ID is not a read of the transaction,
// and two transactions that create objects at the same time do not conflict.
// It never gives an ID twice, also to two transactions that run at the same
// time. An ID of a transaction that does not commit is not given again
// either.
//
// Its methods are safe for concurrent use.
type objectIDs struct {
	mu sync.Mutex
	// highest is the highest object ID that the Adjudicator gave, or that
	// the instance gave before the term.
	highest uint64
}

// NewObjectID returns an object ID that the instance never gave. The commit
// of the transaction that took it fills the mark HighestObjectID with the
// same ID or a higher one.
func (a *Adjudicator) NewObjectID() (uint64, error) {
	a.ids.mu.Lock()
	defer a.ids.mu.Unlock()
	if a.ids.highest == math.MaxUint64 {
		return 0, fmt.Errorf("the instance gave every object ID up to %d", a.ids.highest)
	}
	a.ids.highest++
	return a.ids.highest, nil
}

// last returns the highest object ID that the Adjudicator gave. It is at
// least the ID of each object that a transaction committed, and only grows.
func (o *objectIDs) last() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.highest
}

// refTickets holds the tickets of the commits on a Tenant Shard that read
// SHARED tables, for each tenant. The numbers of the tickets grow over all
// the tenants, so a number names one ticket for the whole term.
type refTickets struct {
	mu sync.Mutex
	// last is the number of the last ticket given.
	last   uint64
	queues map[keyspace.Tenant]*tenantRefQueue
	// applied is Config.WaitApplied.
	applied func(logentry.LSN) <-chan struct{}
	// held holds the tickets that were released while the State Machine
	// had not applied their entries, in increasing order of the LSNs of
	// the entries. Each stays in its queue until its entry is applied or
	// the term stops.
	held []heldRefTicket
}

// heldRefTicket is a released ticket gen of the tenant tn that lasts until
// the State Machine applied its entry at lsn.
type heldRefTicket struct {
	tn  keyspace.Tenant
	gen uint64
	lsn logentry.LSN
}

// tenantRefQueue holds the tickets of one tenant that did not end.
// The map of refTickets holds it while it has a ticket or a wait.
type tenantRefQueue struct {
	// active holds the tickets, in increasing order of their numbers.
	active []refTicket
	// released closes when a ticket is released or ends, and is replaced
	// then.
	released chan struct{}
	// waits counts the calls of WaitRefTickets that wait on the queue.
	waits int
}

// refTicket is a ticket: its number, and the LSN of its entry when the
// Journal took it, or 0. held is true after its release.
type refTicket struct {
	gen  uint64
	lsn  logentry.LSN
	held bool
}

// AcquireRefTicket gives a ticket of the tenant tn, and returns its number.
// The caller releases it with ReleaseRefTicket, and puts the number in the
// RefTicket of its request.
func (a *Adjudicator) AcquireRefTicket(tn keyspace.Tenant) uint64 {
	t := &a.refTickets
	t.mu.Lock()
	defer t.mu.Unlock()
	t.prune(a.Stopped())
	t.last++
	q := t.queues[tn]
	if q == nil {
		q = &tenantRefQueue{released: make(chan struct{})}
		t.queues[tn] = q
	}
	q.active = append(q.active, refTicket{gen: t.last})
	return t.last
}

// appended gives the ticket gen of tn the LSN lsn of the entry that the
// Journal took.
func (t *refTickets) appended(tn keyspace.Tenant, gen uint64, lsn logentry.LSN) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if q := t.queues[tn]; q != nil {
		if i, found := q.find(gen); found {
			q.active[i].lsn = lsn
		}
	}
}

// ReleaseRefTicket releases the ticket gen of the tenant tn. When entry is
// true and the Journal took the entry of the ticket, the Journal can still
// commit it, so the ticket lasts until the State Machine applied the entry
// or the term stops. Otherwise the ticket ends at once. A ticket that is
// not held, such as one released before, is ignored.
func (a *Adjudicator) ReleaseRefTicket(tn keyspace.Tenant, gen uint64, entry bool) {
	t := &a.refTickets
	t.mu.Lock()
	defer t.mu.Unlock()
	q := t.queues[tn]
	if q == nil {
		return
	}
	i, found := q.find(gen)
	if !found || q.active[i].held {
		return
	}
	if lsn := q.active[i].lsn; entry && lsn != 0 && t.applied != nil && !closed(t.applied(lsn)) && !closed(a.Stopped()) {
		q.active[i].held = true
		j, _ := slices.BinarySearchFunc(t.held, lsn, func(h heldRefTicket, lsn logentry.LSN) int { return cmp.Compare(h.lsn, lsn) })
		t.held = slices.Insert(t.held, j, heldRefTicket{tn: tn, gen: gen, lsn: lsn})
		q.wake()
		return
	}
	t.end(tn, q, i)
}

// WaitRefTickets waits until each ticket of the tenant tn that was given
// before the call ended. It does not wait for the tickets of other
// tenants, nor for those given after the call. It fails when ctx ends
// first.
func (a *Adjudicator) WaitRefTickets(ctx context.Context, tn keyspace.Tenant) error {
	t := &a.refTickets
	t.mu.Lock()
	upto := t.last
	t.mu.Unlock()
	return a.waitRefTickets(ctx, tn, upto)
}

// WaitAllRefTickets waits until each ticket that was given before the call
// ended, of every tenant. It does not wait for the tickets given after the
// call. It fails when ctx ends first.
func (a *Adjudicator) WaitAllRefTickets(ctx context.Context) error {
	t := &a.refTickets
	t.mu.Lock()
	t.prune(a.Stopped())
	upto := t.last
	tenants := slices.SortedFunc(maps.Keys(t.queues), func(a, b keyspace.Tenant) int {
		ai, _ := a.ID()
		bi, _ := b.ID()
		return cmp.Or(cmp.Compare(a.TypeID(), b.TypeID()), strings.Compare(ai, bi))
	})
	t.mu.Unlock()
	for _, tn := range tenants {
		if err := a.waitRefTickets(ctx, tn, upto); err != nil {
			return err
		}
	}
	return nil
}

// waitRefTickets waits until each ticket of the tenant tn whose number is
// at most upto ended. It fails when ctx ends first.
func (a *Adjudicator) waitRefTickets(ctx context.Context, tn keyspace.Tenant, upto uint64) error {
	t := &a.refTickets
	stopped := a.Stopped()
	t.mu.Lock()
	defer t.mu.Unlock()
	t.prune(stopped)
	q := t.queues[tn]
	if q == nil {
		return nil
	}
	q.waits++
	defer func() {
		q.waits--
		t.drop(tn, q)
	}()
	for len(q.active) > 0 && q.active[0].gen <= upto {
		released := q.released
		var applied, stop <-chan struct{}
		if first := q.active[0]; first.held {
			applied, stop = t.applied(first.lsn), stopped
		}
		t.mu.Unlock()
		//detcheck:allow a snapshot of a tenant waits for the end of the tickets of the tenant, and honors the context of its request
		select {
		case <-released:
		case <-applied:
		case <-stop:
		case <-ctx.Done():
			t.mu.Lock()
			return ctx.Err()
		}
		t.mu.Lock()
		t.prune(stopped)
	}
	return nil
}

// prune ends the held tickets whose entries the State Machine applied, and
// every held ticket once stopped is closed. The caller holds mu.
func (t *refTickets) prune(stopped <-chan struct{}) {
	all := len(t.held) > 0 && closed(stopped)
	n := 0
	for n < len(t.held) && (all || closed(t.applied(t.held[n].lsn))) {
		h := t.held[n]
		if q := t.queues[h.tn]; q != nil {
			if i, found := q.find(h.gen); found {
				t.end(h.tn, q, i)
			}
		}
		n++
	}
	t.held = slices.Delete(t.held, 0, n)
}

// end ends the ticket at i of the queue q of tn. The caller holds mu.
func (t *refTickets) end(tn keyspace.Tenant, q *tenantRefQueue, i int) {
	q.active = slices.Delete(q.active, i, i+1)
	q.wake()
	t.drop(tn, q)
}

// find returns the index of the ticket gen in q.
func (q *tenantRefQueue) find(gen uint64) (int, bool) {
	return slices.BinarySearchFunc(q.active, gen, func(r refTicket, gen uint64) int { return cmp.Compare(r.gen, gen) })
}

// wake wakes the waits on q.
func (q *tenantRefQueue) wake() {
	close(q.released)
	q.released = make(chan struct{})
}

// closed reports whether the channel c is closed.
func closed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// drop removes the queue q of tn when it holds no ticket and no wait. The
// caller holds mu.
func (t *refTickets) drop(tn keyspace.Tenant, q *tenantRefQueue) {
	if len(q.active) == 0 && q.waits == 0 && t.queues[tn] == q {
		delete(t.queues, tn)
	}
}

// sharedData keeps the limit of the bytes of the data of the SHARED tables
// on the Global Shard.
type sharedData struct {
	// max is the limit, or 0 when the Adjudicator keeps none.
	max int64
	// applied gives the LSN of the last applied entry, and the bytes that
	// the applied entries hold.
	applied func() (logentry.LSN, int64)
	// pending holds the appended entries with a change of the bytes, in the
	// order of their LSNs, from after the last applied entry that the last
	// call of applied gave.
	pending []sharedDelta
}

// sharedDelta is the change of the bytes of the data of the SHARED tables
// that the entry at lsn makes.
type sharedDelta struct {
	lsn   logentry.LSN
	delta int64
}

// check fails with SIZE_LIMIT_EXCEEDED when the entry of a request with the
// change delta would make the data of the SHARED tables larger than the
// limit. A change that makes the data no larger passes.
func (s *sharedData) check(delta int64) error {
	if s.max <= 0 || delta <= 0 {
		return nil
	}
	total := s.total()
	if total+delta <= s.max {
		return nil
	}
	return dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("the data of the SHARED tables would have %d bytes, more than the limit of %d bytes of the data of the SHARED tables", total+delta, s.max),
		dberr.Field(reasons.MetadataLimit, "shared_data_size"))
}

// total returns the bytes of the data of the SHARED tables after the
// appended entries.
func (s *sharedData) total() int64 {
	lsn, total := s.applied()
	i := 0
	for i < len(s.pending) && s.pending[i].lsn <= lsn {
		i++
	}
	s.pending = slices.Delete(s.pending, 0, i)
	for _, p := range s.pending {
		total += p.delta
	}
	return total
}

// appended records the change delta of the entry at lsn, which the
// Adjudicator appended.
func (s *sharedData) appended(lsn logentry.LSN, delta int64) {
	if s.max <= 0 || delta == 0 {
		return
	}
	s.total()
	s.pending = append(s.pending, sharedDelta{lsn: lsn, delta: delta})
}
