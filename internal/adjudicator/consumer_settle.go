package adjudicator

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// faultExpiryHold is the clock fault of the test-only build that holds the
// end of the deliveries whose ack_wait passed: while it is on, no
// ConsumerExpire ends them, and a ConsumerDeliver of their Consumer neither
// ends them nor delivers. So a request that comes after a move of the clock
// past the deadline of a delivery comes before the end of the delivery.
const faultExpiryHold = "delivery_expiry_hold"

// expiryHeld reports whether faultExpiryHold is on.
func expiryHeld() bool { return testport.Enabled && testport.Fault(testport.Clock, faultExpiryHold) }

// consumerSettler decides ACK/NAK/TERM/DEFER/EXTEND settlements and
// delivery/DLQ expiry sweeps during a run.
//
//exhaustruct:enforce
type consumerSettler struct {
	core  *consumerDecider
	holds *consumerHolds
	dlq   *consumerDLQ
	comp  *consumerCompleted
}

// settled records that the event of the record f of t, a tenant of c, in
// the band b, which removeActive deleted, is completed: the Queue or the
// band out of the Stream lets go of it, and its
// position is deleted when nothing holds it any longer. An event that came
// back from the DLQ leaves the bytes that the limits of the DLQ count.
func (s *consumerSettler) settled(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, f consumerkey.ConsumerInflight) kvstage.Step[struct{}] {
	switch {
	case b == consumerkey.BandOutOfStream:
		size := uint64(f.Event.Size)
		if t.stats.OutOfStreamBytes < size || c.meta.ShardOutOfStreamBytes < size {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d settles an event out of the Stream of %d bytes, and its counts do not hold it", c.id, size))
		}
		t.stats.OutOfStreamBytes -= size
		c.meta.ShardOutOfStreamBytes -= size
		free, ab, ok := s.holds.release(c, t, consumerkey.HeldByOutOfStream, uint64(f.Event.Pos)).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		s.core.putMeta(c)
		s.core.putCStats(c, t)
		if !free {
			return kvstage.Ready(struct{}{})
		}
		return s.core.str.freePos(c.id, c.def.Stream, c.def.IsQueue, t.tenant, f.Event)
	case c.def.IsQueue:
		return s.core.queueLeave(c, t, f.Event, true)
	case f.FromRedrive:
		if err := s.holds.dropRedriven(c, t, f.Event); err != nil {
			return kvstage.Fault[struct{}](err)
		}
		s.core.putMeta(c)
		s.core.putCStats(c, t)
	}
	return kvstage.Ready(struct{}{})
}

// backoff returns the wait before the redelivery of an event after its
// deliverCount-th delivery ends with a NAK with no delay or with the end of
// its ack_wait: a base that doubles
// from retry_delay_min up to retry_delay_max, with a uniform jitter of a
// quarter of the base around it, within the two.
func backoff(c Consumer, deliverCount uint64, jitter func(n int64) int64) ids.DurationMicros {
	lo, hi := c.RetryDelayMinMicros, c.RetryDelayMaxMicros
	base := lo
	for i := uint64(1); i < deliverCount && base < hi; i++ {
		if base > hi/2 {
			base = hi
			break
		}
		base *= 2
	}
	base = min(base, hi)
	from, to := max(lo, base-base/4), min(hi, base+base/4)
	if to <= from {
		return from
	}
	return from + ids.DurationMicros(jitter(int64(to-from+1)))
}

// jitter returns a random number from 0 up to n, n not included, for n
// above 0. The remainder of a random uint64 makes some numbers more likely
// than others by at most n/2^64 of their chance, nothing for a backoff.
func jitter(n int64) int64 { return int64(randomUint64() % uint64(n)) }

// randomUint64 returns a random number from the operating system.
func randomUint64() uint64 {
	// rand.Read never fails: it stops the process when the operating
	// system gives no random bytes.
	var b [8]byte
	//detcheck:allow leader draws cryptographic randomness for delivery receipt tokens and retry backoff jitter
	_, _ = rand.Read(b[:])
	return binary.BigEndian.Uint64(b[:])
}

// wantConsumerSettle queues the independent point keys read by settle so
// cold-cache settlements avoid serial preload rounds.
func wantConsumerSettle(l *kvstage.Loads, op commitrequest.ConsumerSettle) {
	tenant := op.Tenant
	l.WantPoint(consumerkey.ConsumerShardMetaKey(op.Consumer))
	if key, err := consumerkey.ConsumerTenantStatsKey(op.Consumer, tenant); err == nil {
		l.WantPoint(key)
	}
	for _, b := range bands {
		if key, err := consumerkey.ConsumerActiveKey(op.Consumer, tenant, b, op.EventID); err == nil {
			l.WantPoint(key)
		}
	}
	if op.Action == commitrequest.SettleAck {
		l.WantPoint(consumerkey.CompletedShardCountsKey(op.Consumer))
		if key, err := consumerkey.CompletedCountsKey(op.Consumer, tenant); err == nil {
			l.WantPoint(key)
		}
		if key, err := consumerkey.CompletedRecordKey(op.Consumer, tenant, op.EventID); err == nil {
			l.WantPoint(key)
		}
		if key, err := consumerkey.CompletedBucketByIDKey(op.Consumer, tenant.Bucket()); err == nil {
			l.WantPoint(key)
		}
	}
}

// wantConsumerExpire queues consumer metadata alongside the shard's 0x00 and
// 0x10 completed_event roots before the first ConsumerExpire decision.
func wantConsumerExpire(l *kvstage.Loads, op commitrequest.ConsumerExpire) {
	l.WantPoint(consumerkey.ConsumerShardMetaKey(op.Consumer))
	l.WantPoint(consumerkey.CompletedShardCountsKey(op.Consumer))
	l.WantLoose(consumerkey.CompletedBucketAgeSpan(op.Consumer), max(kvstage.DefaultWindow, maxCompletedEvictPerExpire+1))
}

// receiptInvalid is the failure of a settlement whose receipt names no
// delivery in progress.
func receiptInvalid() error {
	return dberr.New(reasons.ReceiptInvalid, "the receipt names no delivery in progress: the delivery was settled, its expiry committed, a SEEK or a FENCE TENANT of its tenant came after it, its event or its Consumer was deleted, or the receipt is not a receipt of a delivery")
}

// settle settles the delivery that op names. It fails with RECEIPT_INVALID
// when the delivery is not in progress: the record of the event is not in
// delivery, or has another token or another SEEK epoch than the receipt. An
// extension fails with VALUE_OUT_OF_RANGE when the new deadline is after
// op.LatestMicros.
func (s *consumerSettler) settle(op commitrequest.ConsumerSettle) kvstage.Step[struct{}] {
	if op.Action == commitrequest.SettleAck {
		if def, found := s.core.set.Consumer(op.Consumer); found && def.Stream == op.Stream {
			s.comp.wantAgeIfOverSize(def, commitrequest.MaxCompletedEvictPerSettle)
		}
	}
	c, step := s.core.consumerOf(op.Consumer, op.Stream)
	found, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if !found || c.sched.dropFence.Active() || !c.metaHas {
		return kvstage.Fault[struct{}](receiptInvalid())
	}
	t, ab, ok := s.core.ctenant(c, op.Tenant).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if !t.has {
		return kvstage.Fault[struct{}](receiptInvalid())
	}
	f, b, step := s.core.activeOf(c, t, op.EventID)
	found, ab, ok = step.Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	switch {
	case !found || f.Token != op.Token || uint64(f.ReceiptSeekEpoch) != op.SeekEpoch:
		return kvstage.Fault[struct{}](receiptInvalid())
	case !f.Delivering() && (f.State != consumerkey.StateRetryWaiting || !defectOn(defectAckAfterExpiry)):
		return kvstage.Fault[struct{}](receiptInvalid())
	}
	if op.Reason.IsSome() && op.Action != commitrequest.SettleAck && op.Action != commitrequest.SettleExtend {
		f.LastError = op.Reason
	}
	old := f
	switch op.Action {
	case commitrequest.SettleAck:
		c.counts.Acked++
		if defectOn(defectRedeliversAcked) {
			return s.redeliverAcked(c, t, b, op.EventID, f, &old)
		}
		s.comp.wantAgeIfOverSize(c.def, commitrequest.MaxCompletedEvictPerSettle)
		if _, ab, ok := s.core.removeActive(c, t, b, op.EventID, f).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if _, ab, ok := s.settled(c, t, b, f).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		return s.comp.record(c, t, op.EventID, f, consumerkey.CompletedOutcomeAck)
	case commitrequest.SettleTerm:
		c.counts.Termed++
		return s.dlq.toDLQ(c, t, b, op.EventID, f, consumerkey.DeadLetterTerm, evictPrefetchHere)
	case commitrequest.SettleNak:
		c.counts.Naked++
		if f.DeliverCount >= c.def.MaxDeliver {
			return s.dlq.toDLQ(c, t, b, op.EventID, f, consumerkey.DeadLetterMaxDeliver, evictPrefetchHere)
		}
		delay, ok := op.Delay.Get()
		if !ok {
			delay = backoff(c.def, f.DeliverCount, jitter)
		}
		f.State, f.DueAt = consumerkey.StateRetryWaiting, s.core.now.Add(delay)
		if _, ab, ok := s.core.putActive(c, t, b, op.EventID, f, &old).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		s.notifyWaiting(c, delay)
	case commitrequest.SettleDefer:
		c.counts.Deferred++
		if f.DeferCount >= c.def.MaxDefer {
			return s.dlq.toDLQ(c, t, b, op.EventID, f, consumerkey.DeadLetterMaxDefer, evictPrefetchHere)
		}
		f.DeferCount++
		delay, _ := op.Delay.Get()
		f.State, f.DueAt = consumerkey.StateDeferred, s.core.now.Add(delay)
		if _, ab, ok := s.core.putActive(c, t, b, op.EventID, f, &old).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		s.notifyWaiting(c, delay)
	case commitrequest.SettleExtend:
		if f.AckWaitMicros > ids.DurationMicros(op.LatestMicros-s.core.now) {
			return kvstage.Fault[struct{}](dberr.New(reasons.ValueOutOfRange, "the time of the extension plus the ack_wait of the delivery is after the end of the range of TIMESTAMP, so the delivery has no deadline"))
		}
		f.DueAt = s.core.now.Add(f.AckWaitMicros)
		return s.core.putActive(c, t, b, op.EventID, f, &old)
	default:
		return kvstage.Fault[struct{}](fmt.Errorf("a settlement has the action %d, which has no meaning", op.Action))
	}
	return kvstage.Ready(struct{}{})
}

// notifyWaiting records whether c can deliver more after a settlement that
// made a delivery of c wait delay before its redelivery. With no delay, the
// event is due at once. With a delay, the event is not due, and the
// settlement leaves room for another event only when the deliveries of c on
// the shard were at the cap of the shard: the other limits count the events
// in process, which the waiting event still is. The run left the time at
// which the event becomes due.
func (s *consumerSettler) notifyWaiting(c *runConsumer, delay ids.DurationMicros) {
	if delay <= 0 || c.meta.ShardDeliveringCount == s.core.cons.maxShardInflight-1 {
		c.delivery.notify = true
	}
}

// expireDeliveries ends the deliveries of c whose ack_wait passed, at most
// limit of them: each waits for a redelivery after the backoff of its
// deliveries, or moves to the DLQ when its deliveries reached max_deliver.
func (s *consumerSettler) expireDeliveries(c *runConsumer, limit int) kvstage.Step[struct{}] {
	expired := c.sched.expired
	if len(expired) > limit {
		expired = expired[:limit]
	}
	type loaded struct {
		t *runCTenant
		f consumerkey.ConsumerInflight
	}
	items := make([]loaded, len(expired))
	var g kvstage.PreloadGather
	for i, x := range expired {
		tenant, err := streamkey.DecodeStreamTenantPart([]byte(x.part))
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		s.comp.wantRecordKeys(c, tenant, x.id)
		t, ab, okT := kvstage.Gather(&g, s.core.ctenant(c, tenant))
		if !okT {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			// Queue the active key in the same preload round even while the
			// tenant stats key is missing.
			key, err := consumerkey.ConsumerActiveKey(c.id, tenant, x.band, x.id)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			if _, ab, ok := kvstage.Gather(&g, s.core.kv.Lookup(key)); !ok && ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		fv, ab, ok := kvstage.Gather(&g, s.core.activeIn(c, t, x.band, x.id))
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		f, found := fv.Get()
		if !found || !f.Delivering() || f.DueAt > s.core.now {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has an expired delivery that its state does not hold", c.id))
		}
		items[i] = loaded{t: t, f: f}
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if !defectOn(defectDropsExpired) {
		var moves []dlqMove
		for i, x := range expired {
			if items[i].f.DeliverCount >= c.def.MaxDeliver {
				moves = append(moves, dlqMove{t: items[i].t, band: x.band, id: x.id, ev: items[i].f.Event, fromRedrive: items[i].f.FromRedrive})
			}
		}
		if _, ab, ok := s.dlq.prefetchMoves(c, moves).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	for i, x := range expired {
		t, f := items[i].t, items[i].f
		c.counts.Expired++
		if defectOn(defectDropsExpired) {
			if _, ab, ok := s.core.removeActive(c, t, x.band, x.id, f).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			if _, ab, ok := s.settled(c, t, x.band, f).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			continue
		}
		if f.DeliverCount >= c.def.MaxDeliver {
			if _, ab, ok := s.dlq.toDLQ(c, t, x.band, x.id, f, consumerkey.DeadLetterMaxDeliver, evictPrefetchedByBatch).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			continue
		}
		old := f
		f.State, f.DueAt = consumerkey.StateRetryWaiting, s.core.now.Add(backoff(c.def, f.DeliverCount, jitter))
		if _, ab, ok := s.core.putActive(c, t, x.band, x.id, f, &old).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		c.delivery.notify = true
	}
	if len(c.sched.expired) > limit {
		s.core.setMore(true)
	}
	return kvstage.Ready(struct{}{})
}

// expireConsumer runs the changes over time of the Consumer of op.
func (s *consumerSettler) expireConsumer(op commitrequest.ConsumerExpire) kvstage.Step[struct{}] {
	c, step := s.core.consumerOf(op.Consumer, op.Stream)
	found, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if !found || c.sched.dropFence.Active() || !c.metaHas {
		return kvstage.Ready(struct{}{})
	}
	if s.core.set.BackgroundPaused() && !defectOn(defectBackgroundPausedIgnored) {
		return kvstage.Ready(struct{}{})
	}
	sched := c.sched
	if !sched.loaded {
		return s.core.walkConsumer(c)
	}
	s.comp.wantShardCounts(c)
	s.core.cons.classify(sched, s.core.now)
	if !expiryHeld() {
		if _, ab, ok := s.expireDeliveries(c, maxConsumerChanges).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	if _, ab, ok := s.dlq.enforceDLQAge(c, maxConsumerChanges).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := s.dlq.convergeTenantDLQ(c, maxConsumerChanges).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := s.dlq.enforceDLQSize(c, maxConsumerChanges, evictPrefetchHere).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	return s.comp.expire(c, maxCompletedEvictPerExpire)
}
