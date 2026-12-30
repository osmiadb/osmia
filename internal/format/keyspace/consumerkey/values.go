package consumerkey

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
)

// The sizes of the fixed values of the keys of the kind consumer_state.
const (
	ConsumerShardMetaValueSize   = 8 + 1 + 10*8
	ConsumerTenantStatsValueSize = 10*8 + 2*consumerBandCountsSize + 7*8 + 2
	consumerBandCountsSize       = 5*8 + 2*8
	ConsumerTimeValueSize        = 8
	ConsumerCountValueSize       = 8
	consumerUnsettledBaseSize    = 16 + 8 + 24 + 1
	ConsumerUnsettledValueSize   = consumerUnsettledBaseSize + 8
)

// appendPlace appends the place pos as the values have it.
func appendPlace(v []byte, pos ConsumerQueuePos) []byte {
	return binary.BigEndian.AppendUint64(keyenc.AppendTime(keyenc.AppendStamp(v, pos.Stamp), pos.QueuedAt), uint64(pos.EnqueueSeq))
}

// decodePlace reads the 24 bytes that appendPlace appended.
func decodePlace(v []byte) ConsumerQueuePos {
	return ConsumerQueuePos{
		Stamp:      keyenc.DecodeStamp(v),
		QueuedAt:   keyenc.DecodeTime(v[8:]),
		EnqueueSeq: EnqueueSeq(binary.BigEndian.Uint64(v[16:])),
	}
}

// ConsumerShardMeta is the value of the key of the state of a Consumer on a
// shard.
type ConsumerShardMeta struct {
	// StartVisibleAt is the visible_at, in microseconds since the Unix
	// epoch, from which the Consumer takes the events, and LatestMode says
	// that every event becoming visible later is taken without comparing
	// StartVisibleAt, while BackfillDone and StartVisibleAt decide earlier ones.
	StartVisibleAt ids.EpochMicros
	LatestMode     bool
	// BackfillDone says that the Consumer took every event before its
	// creation that it takes.
	BackfillDone bool
	// ShardDeliveringCount is the number of the events of the shard in
	// delivery ('INFLIGHT'), which the cap of the shard bounds, and
	// ShardInProcessCount the number of the events of the shard in process:
	// in delivery, waiting for a redelivery, or deferred.
	ShardDeliveringCount uint64
	ShardInProcessCount  uint64
	// ShardDLQCount is the number of the events of the shard in the DLQ, and
	// ShardDLQBytes the sum of their sizes.
	ShardDLQCount uint64
	ShardDLQBytes uint64
	// ShardOutOfStreamBytes is the sum of the sizes of the events of the
	// shard in the band out of the Stream, and ShardInStreamRedrivenBytes
	// the sum of the sizes of the events of the shard that came back from
	// the DLQ while the Stream had them and are not settled. Both count in
	// the dead_letter_max_bytes of a Consumer with the DLQ (HeldBytes). A
	// Queue has no events of the first kind, and counts none of the second,
	// which count in its own size limits.
	ShardOutOfStreamBytes      uint64
	ShardInStreamRedrivenBytes uint64
	// ConvergedPerTenantBytes is a bound of the bytes that each tenant of
	// the shard holds in the DLQ (ConsumerTenantStats.HeldBytes), with
	// math.MaxUint64 when nothing bounds them: when it is at most the
	// dead_letter_max_bytes_per_tenant of the Consumer, no tenant holds more
	// than that limit.
	ConvergedPerTenantBytes uint64
	// DroppedUnconsumedCount is the number of the events that the limits of
	// the Stream removed before the Consumer finished them, and
	// DLQDroppedCount the number of the events that the limits of the DLQ
	// removed.
	DroppedUnconsumedCount uint64
	DLQDroppedCount        uint64
	// RedrivenCount is the number of the events that REDRIVE moved back
	// from the DLQ.
	RedrivenCount uint64
}

// The bits of the flags of a ConsumerShardMeta.
const (
	consumerLatestModeFlag   byte = 1 << 0
	consumerBackfillDoneFlag byte = 1 << 1
)

// EncodeConsumerShardMeta returns the value of the key of the state of a
// Consumer on a shard.
func EncodeConsumerShardMeta(m ConsumerShardMeta) []byte {
	v := keyenc.AppendTime(make([]byte, 0, ConsumerShardMetaValueSize), m.StartVisibleAt)
	var flags byte
	if m.LatestMode {
		flags |= consumerLatestModeFlag
	}
	if m.BackfillDone {
		flags |= consumerBackfillDoneFlag
	}
	v = append(v, flags)
	for _, n := range []uint64{
		m.ShardDeliveringCount, m.ShardInProcessCount, m.ShardDLQCount, m.ShardDLQBytes, m.ShardOutOfStreamBytes,
		m.DroppedUnconsumedCount, m.DLQDroppedCount, m.RedrivenCount, m.ShardInStreamRedrivenBytes, m.ConvergedPerTenantBytes,
	} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	return v
}

// DecodeConsumerShardMeta reads a value that EncodeConsumerShardMeta made.
func DecodeConsumerShardMeta(value []byte) (ConsumerShardMeta, error) {
	if len(value) != ConsumerShardMetaValueSize {
		return ConsumerShardMeta{}, fmt.Errorf("decode the state of a Consumer on a shard: the value has %d bytes, want %d", len(value), ConsumerShardMetaValueSize)
	}
	flags := value[8]
	if flags&^(consumerLatestModeFlag|consumerBackfillDoneFlag) != 0 {
		return ConsumerShardMeta{}, fmt.Errorf("decode the state of a Consumer on a shard: the flags %#02x have bits with no meaning", flags)
	}
	n := func(i int) uint64 { return binary.BigEndian.Uint64(value[9+8*i:]) }
	m := ConsumerShardMeta{
		StartVisibleAt: keyenc.DecodeTime(value), LatestMode: flags&consumerLatestModeFlag != 0, BackfillDone: flags&consumerBackfillDoneFlag != 0,
		ShardDeliveringCount: n(0), ShardInProcessCount: n(1), ShardDLQCount: n(2), ShardDLQBytes: n(3), ShardOutOfStreamBytes: n(4),
		DroppedUnconsumedCount: n(5), DLQDroppedCount: n(6), RedrivenCount: n(7), ShardInStreamRedrivenBytes: n(8), ConvergedPerTenantBytes: n(9),
	}
	if m.ShardDeliveringCount > m.ShardInProcessCount {
		return ConsumerShardMeta{}, fmt.Errorf("decode the state of a Consumer on a shard: %d events in delivery, more than the %d events in process", m.ShardDeliveringCount, m.ShardInProcessCount)
	}
	return m, nil
}

// ConsumerBandCounts are the counts of the events of a tenant in one band.
type ConsumerBandCounts struct {
	// PendingCount is the number of the events that wait for a delivery
	// ('PENDING'), and DeliveringCount, RetryWaitingCount, and DeferredCount
	// the numbers of the events in process in each of their states
	// ('INFLIGHT', 'RETRY_WAITING', 'DEFERRED').
	PendingCount      uint64
	DeliveringCount   uint64
	RetryWaitingCount uint64
	DeferredCount     uint64
	// BlockedKeyCount is the number of the ordering keys that the events in
	// process hold.
	BlockedKeyCount uint64
	// OldestPendingStamp is the Stamp of the first event that waits for a
	// delivery, and OldestPendingAt is its QueuedAt in microseconds since
	// the Unix epoch. Both are 0 when PendingCount is 0.
	OldestPendingStamp ids.Stamp
	OldestPendingAt    ids.EpochMicros
}

func appendBandCounts(v []byte, c ConsumerBandCounts) []byte {
	for _, n := range []uint64{c.PendingCount, c.DeliveringCount, c.RetryWaitingCount, c.DeferredCount, c.BlockedKeyCount} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	return keyenc.AppendTime(keyenc.AppendStamp(v, c.OldestPendingStamp), c.OldestPendingAt)
}

func decodeBandCounts(v []byte) ConsumerBandCounts {
	n := func(i int) uint64 { return binary.BigEndian.Uint64(v[8*i:]) }
	return ConsumerBandCounts{
		PendingCount: n(0), DeliveringCount: n(1), RetryWaitingCount: n(2), DeferredCount: n(3), BlockedKeyCount: n(4),
		OldestPendingStamp: keyenc.DecodeStamp(v[40:]),
		OldestPendingAt:    keyenc.DecodeTime(v[48:]),
	}
}

// ConsumerTenantStats is the value of the key of the counts of a Consumer for
// a tenant.
type ConsumerTenantStats struct {
	// SeekEpoch is the number of the SEEKs of the tenant, which each receipt
	// names, so that a SEEK makes the receipts of the band in the Stream
	// before it invalid.
	SeekEpoch streamkey.SeekEpoch
	// InStream and OutOfStream are the counts of the events of each band.
	InStream    ConsumerBandCounts
	OutOfStream ConsumerBandCounts
	// OutOfStreamBytes is the sum of the sizes of the events in the band out
	// of the Stream, and InStreamRedrivenBytes the sum of the sizes of the
	// events of a Consumer that came back from the DLQ while the Stream had
	// them and are not settled.
	OutOfStreamBytes      uint64
	InStreamRedrivenBytes uint64
	// DLQCount is the number of the events in the DLQ, and DLQBytes the sum
	// of their sizes.
	DLQCount uint64
	DLQBytes uint64
	// OldestDLQAt is the time at which the oldest event in the DLQ moved
	// there, in microseconds since the Unix epoch, or 0 when DLQCount is 0.
	OldestDLQAt ids.EpochMicros
	// WaitDueAt is the earliest time at which an event that waits for a
	// redelivery or is deferred is due, in either band, in microseconds
	// since the Unix epoch, or 0 when none waits: the time of the key of
	// the tenant among the earliest waiting events (ConsumerWaitDueKey).
	WaitDueAt ids.EpochMicros
	// HeldCount is the number of the events that hold their positions in
	// the keys of the held positions: the events in the DLQ (HeldByDLQ), and
	// the events of the band out of the Stream (HeldByOutOfStream).
	// MinHeldPos is the lowest of those positions when HeldCount is more
	// than 0: the part of the key of the Consumer among the lowest positions
	// of the live events of the stream.
	HeldCount  uint64
	MinHeldPos ids.StreamPos
	// LastQueuedStamp is the latest ConsumerQueuePos.Stamp that an event of
	// the tenant got, and NextEnqueueSeq the lowest EnqueueSeq after each
	// place with that Stamp: no event that waits for a delivery has a later
	// (Stamp, EnqueueSeq) than (LastQueuedStamp, NextEnqueueSeq).
	LastQueuedStamp ids.Stamp
	NextEnqueueSeq  EnqueueSeq
	// SeekFloor says which of the events that become visible the last SEEK
	// of the tenant takes: the events whose visible_at is SeekFloorAt or
	// after it, or whose sequence number is SeekFloorSeq or more. With
	// SeekFloorNone or SeekFloorTimePast, it takes every event that becomes
	// visible later.
	SeekFloor    ConsumerSeekFloor
	SeekFloorAt  ids.EpochMicros
	SeekFloorSeq ids.StreamSeq
	// SeekBackfill is the cursor of the backfill of the last SEEK, when the
	// SEEK gives the tenant the visible events of the Stream in later
	// entries.
	SeekBackfill opt.Val[ConsumerSeekBackfill]
}

// ConsumerSeekBackfill is the cursor of the backfill of a SEEK: the SEEK
// gives the events after (Stamp, At, Seq) in place order, up to the events
// whose stamp is Until.
type ConsumerSeekBackfill struct {
	Stamp ids.Stamp
	At    ids.EpochMicros
	Seq   ids.StreamSeq
	Until ids.Stamp
}

// consumerSeekBackfillFlag is the bit of the flags of a ConsumerTenantStats
// that says that its SEEK gives events in later entries.
const consumerSeekBackfillFlag byte = 1 << 0

// EncodeConsumerTenantStats returns the value of the key of the counts of a
// Consumer for a tenant.
func EncodeConsumerTenantStats(s ConsumerTenantStats) []byte {
	v := make([]byte, 0, ConsumerTenantStatsValueSize)
	backfill, hasBackfill := s.SeekBackfill.Get()
	for _, n := range []uint64{uint64(s.SeekEpoch), s.OutOfStreamBytes, s.DLQCount, s.DLQBytes, s.HeldCount, uint64(s.MinHeldPos), uint64(s.NextEnqueueSeq), uint64(s.SeekFloorSeq), uint64(backfill.Seq), s.InStreamRedrivenBytes} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	v = appendBandCounts(appendBandCounts(v, s.InStream), s.OutOfStream)
	v = keyenc.AppendTime(v, s.OldestDLQAt)
	v = keyenc.AppendStamp(v, s.LastQueuedStamp)
	v = keyenc.AppendTime(v, s.SeekFloorAt)
	v = keyenc.AppendStamp(v, backfill.Stamp)
	v = keyenc.AppendTime(v, backfill.At)
	v = keyenc.AppendStamp(v, backfill.Until)
	v = keyenc.AppendTime(v, s.WaitDueAt)
	var flags byte
	if hasBackfill {
		flags |= consumerSeekBackfillFlag
	}
	return append(v, byte(s.SeekFloor), flags)
}

// DecodeConsumerTenantStats reads a value that EncodeConsumerTenantStats
// made.
func DecodeConsumerTenantStats(value []byte) (ConsumerTenantStats, error) {
	if len(value) != ConsumerTenantStatsValueSize {
		return ConsumerTenantStats{}, fmt.Errorf("decode the counts of a Consumer for a tenant: the value has %d bytes, want %d", len(value), ConsumerTenantStatsValueSize)
	}
	n := func(i int) uint64 { return binary.BigEndian.Uint64(value[8*i:]) }
	bands := value[10*8:]
	times := bands[2*consumerBandCountsSize:]
	at := func(i int) ids.EpochMicros { return keyenc.DecodeTime(times[8*i:]) }
	st := func(i int) ids.Stamp { return keyenc.DecodeStamp(times[8*i:]) }
	floor, flags := ConsumerSeekFloor(times[56]), times[57]
	if floor > SeekFloorTimePast {
		return ConsumerTenantStats{}, fmt.Errorf("decode the counts of a Consumer for a tenant: the bound of the SEEK %d has no meaning", floor)
	}
	if flags&^consumerSeekBackfillFlag != 0 {
		return ConsumerTenantStats{}, fmt.Errorf("decode the counts of a Consumer for a tenant: the flags %#02x have bits with no meaning", flags)
	}
	s := ConsumerTenantStats{
		SeekEpoch: streamkey.SeekEpoch(n(0)), OutOfStreamBytes: n(1), DLQCount: n(2), DLQBytes: n(3), HeldCount: n(4), MinHeldPos: ids.StreamPos(n(5)), NextEnqueueSeq: EnqueueSeq(n(6)),
		SeekFloorSeq: ids.StreamSeq(n(7)), InStreamRedrivenBytes: n(9),
		InStream: decodeBandCounts(bands), OutOfStream: decodeBandCounts(bands[consumerBandCountsSize:]),
		OldestDLQAt: at(0), LastQueuedStamp: st(1), SeekFloorAt: at(2), WaitDueAt: at(6),
		SeekFloor: floor,
	}
	backfill := ConsumerSeekBackfill{Stamp: st(3), At: at(4), Seq: ids.StreamSeq(n(8)), Until: st(5)}
	switch {
	case flags&consumerSeekBackfillFlag != 0:
		s.SeekBackfill = opt.Some(backfill)
	case backfill != ConsumerSeekBackfill{}:
		return ConsumerTenantStats{}, fmt.Errorf("decode the counts of a Consumer for a tenant: the cursor of a backfill is set with no backfill")
	}
	return s, nil
}

// ConsumerEvent is what the state of a Consumer keeps of an event: all that
// a delivery and the DLQ need without the bytes of the event.
type ConsumerEvent struct {
	streamkey.StreamEventRef
	Seq ids.StreamSeq
	// Stamp is the stamp of the entry that made the event visible.
	Stamp ids.Stamp
	// EmittedAt is the commit time of the event, and VisibleAt the time from
	// which it is visible, in microseconds since the Unix epoch.
	EmittedAt ids.EpochMicros
	VisibleAt ids.EpochMicros
	// OrderingKey is the ordering key of the event, when it has one.
	OrderingKey opt.Val[string]
}

// consumerEventFixedSize is the size of the fixed fields of a ConsumerEvent.
const consumerEventFixedSize = 8 + 4 + 8 + 8 + 8 + 8

// consumerEventSize returns the size of a ConsumerEvent whose ordering key
// has orderingKey bytes, or that has none.
func consumerEventSize(orderingKey opt.Val[int]) int {
	return consumerEventFixedSize + keyenc.OptionalSize(orderingKey)
}

// ConsumerPendingSize returns the size of the value that
// EncodeConsumerPending makes of an event whose ordering key has
// orderingKey bytes and whose last error has lastError bytes, or that has
// none of them, with the counts of its deliveries and of its DEFERs when
// counts is true: when one of them is not 0.
func ConsumerPendingSize(orderingKey, lastError opt.Val[int], counts bool) int {
	n := consumerEventSize(orderingKey) + 8 + 1 + keyenc.OptionalSize(lastError)
	if counts {
		n += 16
	}
	return n
}

// ConsumerInflightSize returns the size of the value that
// EncodeConsumerInflight makes of an event whose ordering key has
// orderingKey bytes and whose last error has lastError bytes, or that has
// none of them.
func ConsumerInflightSize(orderingKey, lastError opt.Val[int]) int {
	return consumerEventSize(orderingKey) + 1 + 11*8 + 1 + keyenc.OptionalSize(lastError)
}

// ConsumerDeadLetterSize returns the size of the value that
// EncodeConsumerDeadLetter makes of an event whose ordering key has
// orderingKey bytes and whose last error has lastError bytes, or that has
// none of them.
func ConsumerDeadLetterSize(orderingKey, lastError opt.Val[int]) int {
	return consumerEventSize(orderingKey) + 3*8 + 1 + keyenc.OptionalSize(lastError)
}

func appendConsumerEvent(v []byte, e ConsumerEvent) []byte {
	v = binary.BigEndian.AppendUint64(streamkey.AppendEventRef(v, e.StreamEventRef), uint64(e.Seq))
	v = keyenc.AppendTime(keyenc.AppendTime(keyenc.AppendStamp(v, e.Stamp), e.EmittedAt), e.VisibleAt)
	return keyenc.AppendOptional(v, e.OrderingKey)
}

// consumerEvent reads the fields that appendConsumerEvent appended at the
// start of the value of r.
func consumerEvent(r *keyenc.FieldReader) ConsumerEvent {
	if r.Err() != nil {
		return ConsumerEvent{}
	}
	if n := r.Len(); n < consumerEventFixedSize {
		r.Fail(fmt.Errorf("decode the value of %s: it has %d bytes, want at least %d", r.What(), n, consumerEventFixedSize))
		return ConsumerEvent{}
	}
	v := r.Fixed(consumerEventFixedSize)
	e := ConsumerEvent{
		StreamEventRef: streamkey.ReadEventRef(v),
		Seq:            ids.StreamSeq(binary.BigEndian.Uint64(v[12:])),
		Stamp:          keyenc.DecodeStamp(v[20:]),
		EmittedAt:      keyenc.DecodeTime(v[28:]),
		VisibleAt:      keyenc.DecodeTime(v[36:]),
	}
	e.OrderingKey = r.Optional()
	return e
}

// ConsumerPending is the value of a key of an event that waits for a
// delivery.
type ConsumerPending struct {
	Event ConsumerEvent
	// RedriveCount is the number of the times that REDRIVE moved the event
	// back from the DLQ, and FromRedrive says that the event came back from
	// the DLQ.
	RedriveCount uint64
	FromRedrive  bool
	// DeliverCount and DeferCount are the counts of the deliveries and of
	// the DEFERs that the event keeps for its next delivery, as
	// ConsumerInflight has them. They are 0 for an event that no delivery
	// gave back.
	DeliverCount uint64
	DeferCount   uint64
	// LastError is the last reason that a NAK, a DEFER, or a TERM gave
	// before the event came back from the DLQ, when one gave a reason.
	LastError opt.Val[string]
}

// The bits of the flags of the values of the state of a Consumer.
const (
	consumerFromRedriveFlag byte = 1 << 0
	// consumerHasCountsFlag says that the value of a ConsumerPending has its
	// DeliverCount and its DeferCount. A value whose counts are both 0 has
	// neither the bit nor the counts, so that each ConsumerPending has one
	// encoding.
	consumerHasCountsFlag byte = 1 << 1
)

// EncodeConsumerPending returns the value of a key of an event that waits
// for a delivery.
func EncodeConsumerPending(p ConsumerPending) []byte {
	v := appendConsumerEvent(nil, p.Event)
	v = binary.BigEndian.AppendUint64(v, p.RedriveCount)
	var flags byte
	if p.FromRedrive {
		flags |= consumerFromRedriveFlag
	}
	counts := p.DeliverCount != 0 || p.DeferCount != 0
	if counts {
		flags |= consumerHasCountsFlag
	}
	v = append(v, flags)
	if counts {
		v = binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(v, p.DeliverCount), p.DeferCount)
	}
	return keyenc.AppendOptional(v, p.LastError)
}

// DecodeConsumerPending reads a value that EncodeConsumerPending made.
func DecodeConsumerPending(value []byte) (ConsumerPending, error) {
	r := keyenc.NewFieldReader(value, "an event that waits for a delivery")
	p := ConsumerPending{Event: consumerEvent(&r)}
	p.RedriveCount = binary.BigEndian.Uint64(r.Fixed(8))
	flags := r.Flags(consumerFromRedriveFlag | consumerHasCountsFlag)
	p.FromRedrive = flags&consumerFromRedriveFlag != 0
	if flags&consumerHasCountsFlag != 0 {
		v := r.Fixed(16)
		p.DeliverCount, p.DeferCount = binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:])
		if r.Err() == nil && p.DeliverCount == 0 && p.DeferCount == 0 {
			r.Fail(fmt.Errorf("decode the value of %s: it has the counts of its deliveries and of its DEFERs, and both are 0", r.What()))
		}
	}
	p.LastError = r.Optional()
	if err := r.End(); err != nil {
		return ConsumerPending{}, err
	}
	return p, nil
}

// ConsumerInflight is the value of a key of an event in process.
type ConsumerInflight struct {
	Event ConsumerEvent
	// State is the state of the event, and DueAt the time of its next
	// change, in microseconds since the Unix epoch: the end of its ack_wait
	// in delivery, and the time of its next delivery when it waits for a
	// redelivery or is deferred. It is the time of the key of the event by
	// state.
	State ConsumerDeliveryState
	DueAt ids.EpochMicros
	// Place is the place of the event in the order of the delivery, which
	// it keeps while it is in process.
	Place ConsumerQueuePos
	// DeliveredAt is the leader time of the last delivery of the event, in
	// microseconds since the Unix epoch.
	DeliveredAt ids.EpochMicros
	// AckWaitMicros is the ack_wait of the delivery, as the Consumer had it
	// when it delivered the event, and Token the token of its receipt.
	// ReceiptSeekEpoch is the SEEK epoch of the tenant that the receipt of
	// the delivery names.
	AckWaitMicros    ids.DurationMicros
	Token            uint64
	ReceiptSeekEpoch streamkey.SeekEpoch
	// DeliverCount is the number of the deliveries of the event since it
	// became visible or came back from the DLQ, without the deliveries after
	// a DEFER, DeferCount the number of its DEFERs, and RedriveCount the
	// number of the times that it came back from the DLQ.
	DeliverCount uint64
	DeferCount   uint64
	RedriveCount uint64
	// LastError is the last reason that a NAK, a DEFER, or a TERM gave,
	// when one gave a reason.
	LastError opt.Val[string]
	// FromRedrive says that the event came back from the DLQ.
	FromRedrive bool
}

// EncodeConsumerInflight returns the value of a key of an event in process.
func EncodeConsumerInflight(f ConsumerInflight) []byte {
	v := appendConsumerEvent(nil, f.Event)
	v = append(v, byte(f.State))
	v = appendPlace(keyenc.AppendTime(keyenc.AppendDuration(keyenc.AppendTime(v, f.DueAt), f.AckWaitMicros), f.DeliveredAt), f.Place)
	for _, n := range []uint64{f.Token, uint64(f.ReceiptSeekEpoch), f.DeliverCount, f.DeferCount, f.RedriveCount} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	var flags byte
	if f.FromRedrive {
		flags |= consumerFromRedriveFlag
	}
	v = append(v, flags)
	return keyenc.AppendOptional(v, f.LastError)
}

// DecodeConsumerInflight reads a value that EncodeConsumerInflight made.
func DecodeConsumerInflight(value []byte) (ConsumerInflight, error) {
	r := keyenc.NewFieldReader(value, "an event in process")
	f := ConsumerInflight{Event: consumerEvent(&r)}
	f.State = ConsumerDeliveryState(r.Fixed(1)[0])
	if r.Err() == nil && !f.State.valid() {
		r.Fail(fmt.Errorf("decode the value of an event in process: the state %d has no meaning", f.State))
	}
	v := r.Fixed(11 * 8)
	f.DueAt, f.AckWaitMicros, f.DeliveredAt = keyenc.DecodeTime(v), keyenc.DecodeDuration(v[8:]), keyenc.DecodeTime(v[16:])
	f.Place = decodePlace(v[24:])
	n := func(i int) uint64 { return binary.BigEndian.Uint64(v[48+8*i:]) }
	f.Token, f.ReceiptSeekEpoch, f.DeliverCount, f.DeferCount, f.RedriveCount = n(0), streamkey.SeekEpoch(n(1)), n(2), n(3), n(4)
	f.FromRedrive = r.Flags(consumerFromRedriveFlag)&consumerFromRedriveFlag != 0
	f.LastError = r.Optional()
	if err := r.End(); err != nil {
		return ConsumerInflight{}, err
	}
	return f, nil
}

// ConsumerUnsettled is the value of a key of an event that is not settled,
// by sequence number, and of an event in process by state: what finds its
// state, which the place of the event and its event ID give, and for an
// event in delivery the ack_wait with which it was delivered.
type ConsumerUnsettled struct {
	EventID [16]byte
	// Pos is the position of the event in the Stream layer.
	Pos   ids.StreamPos
	Place ConsumerQueuePos
	// AckWaitMicros is the ack_wait of the delivery while the event is in
	// delivery, and none otherwise.
	AckWaitMicros opt.Val[ids.DurationMicros]
}

// EncodeConsumerUnsettled returns the value of a key of an event that is not
// settled.
func EncodeConsumerUnsettled(u ConsumerUnsettled) []byte {
	size := consumerUnsettledBaseSize
	ackWait, hasAckWait := u.AckWaitMicros.Get()
	if hasAckWait {
		size = ConsumerUnsettledValueSize
	}
	v := append(make([]byte, 0, size), u.EventID[:]...)
	v = appendPlace(binary.BigEndian.AppendUint64(v, uint64(u.Pos)), u.Place)
	if !hasAckWait {
		return append(v, 0)
	}
	return keyenc.AppendDuration(append(v, 1), ackWait)
}

// DecodeConsumerUnsettled reads a value that EncodeConsumerUnsettled made.
func DecodeConsumerUnsettled(value []byte) (ConsumerUnsettled, error) {
	if len(value) < consumerUnsettledBaseSize {
		return ConsumerUnsettled{}, fmt.Errorf("decode an event that is not settled: the value has %d bytes, want %d or %d", len(value), consumerUnsettledBaseSize, ConsumerUnsettledValueSize)
	}
	u := ConsumerUnsettled{
		EventID: [16]byte(value),
		Pos:     ids.StreamPos(binary.BigEndian.Uint64(value[16:])),
		Place:   decodePlace(value[24:]),
	}
	switch value[48] {
	case 0:
		if len(value) != consumerUnsettledBaseSize {
			return ConsumerUnsettled{}, fmt.Errorf("decode an event that is not settled: the value has %d bytes with no ack_wait, want %d", len(value), consumerUnsettledBaseSize)
		}
		return u, nil
	case 1:
		if len(value) != ConsumerUnsettledValueSize {
			return ConsumerUnsettled{}, fmt.Errorf("decode an event that is not settled: the value has %d bytes with ack_wait, want %d", len(value), ConsumerUnsettledValueSize)
		}
		ackWait := keyenc.DecodeDuration(value[49:])
		if ackWait <= 0 {
			return ConsumerUnsettled{}, fmt.Errorf("decode an event that is not settled: ack_wait %d is not positive", ackWait)
		}
		u.AckWaitMicros = opt.Some(ackWait)
		return u, nil
	default:
		return ConsumerUnsettled{}, fmt.Errorf("decode an event that is not settled: the ack_wait flag %#02x is not 0 or 1", value[48])
	}
}

// ConsumerDeadLetter is the value of a key of an event in the DLQ.
type ConsumerDeadLetter struct {
	Event  ConsumerEvent
	Reason DeadLetterReason
	// LastError is the last reason that a NAK, a DEFER, or a TERM gave,
	// when one gave a reason.
	LastError opt.Val[string]
	// DeliverCount is the number of the deliveries before the event moved to
	// the DLQ, DeferCount the number of its DEFERs, and RedriveCount the
	// number of the times that it came back from the DLQ before.
	DeliverCount uint64
	DeferCount   uint64
	RedriveCount uint64
}

// EncodeConsumerDeadLetter returns the value of a key of an event in the DLQ.
func EncodeConsumerDeadLetter(d ConsumerDeadLetter) []byte {
	v := appendConsumerEvent(nil, d.Event)
	for _, n := range []uint64{d.DeliverCount, d.DeferCount, d.RedriveCount} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	v = append(v, byte(d.Reason))
	return keyenc.AppendOptional(v, d.LastError)
}

// DecodeConsumerDeadLetter reads a value that EncodeConsumerDeadLetter made.
func DecodeConsumerDeadLetter(value []byte) (ConsumerDeadLetter, error) {
	r := keyenc.NewFieldReader(value, "an event in the DLQ")
	d := ConsumerDeadLetter{Event: consumerEvent(&r)}
	v := r.Fixed(3 * 8)
	d.DeliverCount, d.DeferCount, d.RedriveCount = binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:]), binary.BigEndian.Uint64(v[16:])
	d.Reason = DeadLetterReason(r.Fixed(1)[0])
	if r.Err() == nil && (d.Reason < DeadLetterMaxDeliver || d.Reason > DeadLetterMaxDefer) {
		r.Fail(fmt.Errorf("decode the value of an event in the DLQ: the reason %d has no meaning", d.Reason))
	}
	d.LastError = r.Optional()
	if err := r.End(); err != nil {
		return ConsumerDeadLetter{}, err
	}
	return d, nil
}

// EncodeConsumerTimeValue returns the value of a key of an event in the DLQ
// by event ID: the time at which the event moved to the DLQ, in microseconds
// since the Unix epoch.
func EncodeConsumerTimeValue(at ids.EpochMicros) []byte {
	return keyenc.AppendTime(make([]byte, 0, ConsumerTimeValueSize), at)
}

// DecodeConsumerTimeValue reads a value that EncodeConsumerTimeValue made.
func DecodeConsumerTimeValue(value []byte) (ids.EpochMicros, error) {
	if len(value) != ConsumerTimeValueSize {
		return 0, fmt.Errorf("decode the time of an event in the DLQ: the value has %d bytes, want %d", len(value), ConsumerTimeValueSize)
	}
	return keyenc.DecodeTime(value), nil
}

// EncodeConsumerHeldCount returns the value of a key of a held position:
// the number of the events that hold it.
func EncodeConsumerHeldCount(count uint64) []byte {
	return binary.BigEndian.AppendUint64(make([]byte, 0, ConsumerCountValueSize), count)
}

// DecodeConsumerHeldCount reads a value that EncodeConsumerHeldCount made.
// It fails on the count 0: a position that no event holds has no key.
func DecodeConsumerHeldCount(value []byte) (uint64, error) {
	if len(value) != ConsumerCountValueSize {
		return 0, fmt.Errorf("decode the count of a held position: the value has %d bytes, want %d", len(value), ConsumerCountValueSize)
	}
	n := binary.BigEndian.Uint64(value)
	if n == 0 {
		return 0, fmt.Errorf("decode the count of a held position: the count is 0, and a position with no event has no key")
	}
	return n, nil
}
