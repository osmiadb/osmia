package consumerkey

import (
	"cmp"
	"fmt"
	"math"
	"math/bits"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// ConsumerBand is a band of the events of a Consumer for a tenant that are
// not settled. BandInStream holds the events whose bytes the Stream keeps:
// the events that became visible, and the events that came back from the DLQ
// while the Stream still had them. BandOutOfStream holds the events that came
// back from the DLQ after the Stream no longer had them, or that the DLQ took
// with no delivery: they hold their positions themselves, and a SEEK keeps
// them. A Queue has only BandInStream.
type ConsumerBand uint8

// The bands.
const (
	BandInStream ConsumerBand = iota
	BandOutOfStream
)

// first returns the first mark of b.
func (b ConsumerBand) first() byte {
	if b == BandOutOfStream {
		return consumerOutOfStreamMark
	}
	return consumerInStreamMark
}

// bandOf returns the band whose kind of key at offset has the mark mark, or
// false when no band has it.
func bandOf(mark, offset byte) (ConsumerBand, bool) {
	switch mark {
	case consumerInStreamMark + offset:
		return BandInStream, true
	case consumerOutOfStreamMark + offset:
		return BandOutOfStream, true
	}
	return 0, false
}

// ConsumerQueuePos is the place of an event in the order of the delivery of
// the events of a tenant: by Stamp, then by QueuedAt, then by EnqueueSeq, and
// then by the event ID. The place of an event does not change while it is not
// settled: a NAK, the end of its ack_wait, and a DEFER keep it.
type ConsumerQueuePos struct {
	// Stamp is the stamp of the entry that made the event visible, or of the
	// REDRIVE entry that moved it back from the DLQ.
	Stamp ids.Stamp
	// QueuedAt is the effective visible time of the event, in microseconds
	// since the Unix epoch: its visible_at, or the commit time of the
	// REDRIVE that moved it back from the DLQ.
	QueuedAt ids.EpochMicros
	// EnqueueSeq orders the events with one (Stamp, QueuedAt): the sequence
	// number of an event that became visible, and for a REDRIVE, a number
	// after the place of each event that waited before it
	// (ConsumerTenantStats.NextEnqueueSeq).
	EnqueueSeq EnqueueSeq
}

// VisibleQueuePos returns the place of the event ev that became visible.
func VisibleQueuePos(ev ConsumerEvent) ConsumerQueuePos {
	return ConsumerQueuePos{Stamp: ev.Stamp, QueuedAt: ev.VisibleAt, EnqueueSeq: EnqueueSeq(ev.Seq)}
}

// Compare returns -1, 0, or +1 when p is before, at, or after q.
func (p ConsumerQueuePos) Compare(q ConsumerQueuePos) int {
	return cmp.Or(
		cmp.Compare(p.Stamp, q.Stamp),
		cmp.Compare(p.QueuedAt, q.QueuedAt),
		cmp.Compare(p.EnqueueSeq, q.EnqueueSeq),
	)
}

// ConsumerDeliveryState is the state of an event in process.
type ConsumerDeliveryState byte

// The states of an event in process.
const (
	// StateDelivering is an event in delivery, which waits for its
	// settlement until its ack_wait passes.
	StateDelivering ConsumerDeliveryState = iota + 1
	// StateRetryWaiting is an event that waits for a redelivery after a NAK
	// or the end of its ack_wait.
	StateRetryWaiting
	// StateDeferred is an event that a DEFER made wait for its next
	// delivery.
	StateDeferred
)

// valid reports whether s is one of the states.
func (s ConsumerDeliveryState) valid() bool { return s >= StateDelivering && s <= StateDeferred }

// ConsumerHolder is what holds a position of the Stream layer for a
// Consumer: an event in its DLQ, or an event in its band out of the Stream.
type ConsumerHolder byte

// The holders of positions.
const (
	HeldByDLQ ConsumerHolder = iota + 1
	HeldByOutOfStream
)

// mark returns the mark of the keys of the positions that h holds.
func (h ConsumerHolder) mark() (byte, error) {
	switch h {
	case HeldByDLQ:
		return consumerDLQPosMark, nil
	case HeldByOutOfStream:
		return consumerOutOfStreamPos, nil
	}
	return 0, fmt.Errorf("encode a key of the kind %s: the holder %d has no meaning", keys.ConsumerState.Name(), h)
}

// ConsumerSeekFloor is the kind of the bound below which the last SEEK of a
// tenant takes no event.
type ConsumerSeekFloor byte

// The kinds of the bounds of a SEEK.
const (
	SeekFloorNone ConsumerSeekFloor = iota
	SeekFloorTime
	SeekFloorSeq
	// SeekFloorTimePast records a SEEK TO TIMESTAMP whose target time was at
	// or before the SEEK commit time: later events are always taken, while
	// backfill still filters by SeekFloorAt.
	SeekFloorTimePast
)

// DeadLetterReason is why an event moved to the DLQ.
type DeadLetterReason byte

const (
	// DeadLetterMaxDeliver is an event whose deliveries reached max_deliver.
	DeadLetterMaxDeliver DeadLetterReason = 1
	// DeadLetterTerm is an event that a TERM moved.
	DeadLetterTerm DeadLetterReason = 2
	// DeadLetterMaxDefer is an event whose DEFERs reached max_defer, and
	// that a DEFER moved.
	DeadLetterMaxDefer DeadLetterReason = 3
)

// heldBytes returns the sum of the bytes of the three kinds of events that a
// DLQ holds, or math.MaxUint64 when it does not fit.
func heldBytes(dlq, redriven, out uint64) uint64 {
	n, c1 := bits.Add64(dlq, redriven, 0)
	n, c2 := bits.Add64(n, out, 0)
	if c1|c2 != 0 {
		return math.MaxUint64
	}
	return n
}

// HeldBytes returns the bytes that the DLQ of a Consumer with the state m
// on the shard holds, which its dead_letter_max_bytes bounds: the events in
// the DLQ, the events that came back from it while the Stream had them, and
// the events of the band out of the Stream. It is math.MaxUint64 when the
// sum does not fit.
func (m ConsumerShardMeta) HeldBytes() uint64 {
	return heldBytes(m.ShardDLQBytes, m.ShardInStreamRedrivenBytes, m.ShardOutOfStreamBytes)
}

// Takes reports whether a Consumer of a Stream with the state m on the
// shard takes an event that becomes visible at visibleAt, when no SEEK
// decides it.
func (m ConsumerShardMeta) Takes(visibleAt ids.EpochMicros) bool {
	return m.LatestMode || visibleAt >= m.StartVisibleAt
}

// InProcess returns the number of the events of c in process.
func (c ConsumerBandCounts) InProcess() uint64 {
	return c.DeliveringCount + c.RetryWaitingCount + c.DeferredCount
}

// Add counts n more events in the state state. A negative n counts fewer.
func (c *ConsumerBandCounts) Add(state ConsumerDeliveryState, n int) {
	switch state {
	case StateDelivering:
		c.DeliveringCount += uint64(n)
	case StateRetryWaiting:
		c.RetryWaitingCount += uint64(n)
	case StateDeferred:
		c.DeferredCount += uint64(n)
	}
}

// Of returns the number of the events of c in the state state.
func (c ConsumerBandCounts) Of(state ConsumerDeliveryState) uint64 {
	switch state {
	case StateDelivering:
		return c.DeliveringCount
	case StateRetryWaiting:
		return c.RetryWaitingCount
	case StateDeferred:
		return c.DeferredCount
	}
	return 0
}

// HeldBytes returns the bytes that the DLQ of the tenant with the counts s
// holds, which its dead_letter_max_bytes_per_tenant bounds, as
// ConsumerShardMeta.HeldBytes counts them on the shard.
func (s ConsumerTenantStats) HeldBytes() uint64 {
	return heldBytes(s.DLQBytes, s.InStreamRedrivenBytes, s.OutOfStreamBytes)
}

// Band returns the counts of the band b of s.
func (s *ConsumerTenantStats) Band(b ConsumerBand) *ConsumerBandCounts {
	if b == BandOutOfStream {
		return &s.OutOfStream
	}
	return &s.InStream
}

// PendingCount returns the number of the events of s that wait for a
// delivery, in both bands.
func (s ConsumerTenantStats) PendingCount() uint64 {
	return s.InStream.PendingCount + s.OutOfStream.PendingCount
}

// InProcess returns the number of the events of s in process, in both
// bands: the count that max_delivering_per_tenant and max_delivering bound.
func (s ConsumerTenantStats) InProcess() uint64 {
	return s.InStream.InProcess() + s.OutOfStream.InProcess()
}

// Waiting returns the number of the events of s that wait for a redelivery
// or are deferred, in both bands.
func (s ConsumerTenantStats) Waiting() uint64 {
	return s.Of(StateRetryWaiting) + s.Of(StateDeferred)
}

// Of returns the number of the events of s in the state state, in both
// bands.
func (s ConsumerTenantStats) Of(state ConsumerDeliveryState) uint64 {
	return s.InStream.Of(state) + s.OutOfStream.Of(state)
}

// BlockedKeyCount returns the number of the ordering keys that the events of
// s in process hold, in both bands.
func (s ConsumerTenantStats) BlockedKeyCount() uint64 {
	return s.InStream.BlockedKeyCount + s.OutOfStream.BlockedKeyCount
}

// OldestPendingAt returns the QueuedAt of the first event of s that waits
// for a delivery in place order, or 0 when none waits.
func (s ConsumerTenantStats) OldestPendingAt() ids.EpochMicros {
	switch {
	case s.InStream.PendingCount == 0:
		return s.OutOfStream.OldestPendingAt
	case s.OutOfStream.PendingCount == 0:
		return s.InStream.OldestPendingAt
	}
	if s.InStream.OldestPendingStamp < s.OutOfStream.OldestPendingStamp ||
		(s.InStream.OldestPendingStamp == s.OutOfStream.OldestPendingStamp && s.InStream.OldestPendingAt <= s.OutOfStream.OldestPendingAt) {
		return s.InStream.OldestPendingAt
	}
	return s.OutOfStream.OldestPendingAt
}

// SeekAhead reports whether the last SEEK of a tenant with the counts s
// gives in a later entry the visible event at the place (stamp, at, seq): an
// event after the cursor of its backfill, and with a stamp at or before the
// stamp of the SEEK.
func (s ConsumerTenantStats) SeekAhead(stamp ids.Stamp, at ids.EpochMicros, seq ids.StreamSeq) bool {
	b, ok := s.SeekBackfill.Get()
	if !ok || stamp > b.Until {
		return false
	}
	switch {
	case stamp != b.Stamp:
		return stamp > b.Stamp
	case at != b.At:
		return at > b.At
	default:
		return seq > b.Seq
	}
}

// SeekTakes reports whether the last SEEK of a tenant with the counts s
// takes an event that becomes visible later with visible_at at and sequence
// number seq.
func (s ConsumerTenantStats) SeekTakes(at ids.EpochMicros, seq ids.StreamSeq) bool {
	switch s.SeekFloor {
	case SeekFloorTime:
		return at >= s.SeekFloorAt
	case SeekFloorSeq:
		return seq >= s.SeekFloorSeq
	case SeekFloorNone, SeekFloorTimePast:
	}
	return true
}

// SeekBackfillTakes reports whether the backfill of the last SEEK of a tenant
// with the counts s takes an event with visible_at at and sequence number seq.
func (s ConsumerTenantStats) SeekBackfillTakes(at ids.EpochMicros, seq ids.StreamSeq) bool {
	if s.SeekFloor == SeekFloorTimePast {
		return at >= s.SeekFloorAt
	}
	return s.SeekTakes(at, seq)
}

// TakesVisible reports whether a Consumer of a Stream with the state m on
// the shard takes for a tenant with the counts s the event at the place
// (stamp, at, seq) that becomes visible: from the place of the last SEEK of
// the tenant when it had one, and else from the start of the Consumer. An
// event that the SEEK gives in a later entry waits for that entry instead.
func (s ConsumerTenantStats) TakesVisible(m ConsumerShardMeta, stamp ids.Stamp, at ids.EpochMicros, seq ids.StreamSeq) bool {
	if s.SeekEpoch == 0 {
		return m.Takes(at)
	}
	return s.SeekTakes(at, seq) && !s.SeekAhead(stamp, at, seq)
}

// Delivering reports whether the event of f is in delivery.
func (f ConsumerInflight) Delivering() bool { return f.State == StateDelivering }
