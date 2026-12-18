package adjudicator

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"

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

// settled records that the event of the record f of t, a tenant of c, in
// the band b, which removeActive deleted, is completed: the Queue or the
// band out of the Stream lets go of it, and its
// position is deleted when nothing holds it any longer. An event that came
// back from the DLQ leaves the bytes that the limits of the DLQ count.
func (r *streamRun) settled(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, f consumerkey.ConsumerInflight) bool {
	switch {
	case b == consumerkey.BandOutOfStream:
		size := uint64(f.Event.Size)
		if t.stats.OutOfStreamBytes < size || c.meta.ShardOutOfStreamBytes < size {
			r.err = fmt.Errorf("consumer %d settles an event out of the Stream of %d bytes, and its counts do not hold it", c.id, size)
			return false
		}
		t.stats.OutOfStreamBytes -= size
		c.meta.ShardOutOfStreamBytes -= size
		free, ok := r.release(c, t, consumerkey.HeldByOutOfStream, f.Event.Pos)
		if !ok {
			return false
		}
		r.putMeta(c)
		r.putCStats(c, t)
		return !free || r.freePos(c, t, f.Event)
	case c.queue:
		return r.queueLeave(c, t, f.Event, true)
	case f.FromRedrive:
		if !r.dropRedriven(c, t, f.Event) {
			return false
		}
		r.putMeta(c)
		r.putCStats(c, t)
	}
	return true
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

// receiptInvalid is the failure of a settlement whose receipt names no
// delivery in progress.
func receiptInvalid() error {
	return dberr.New(reasons.ReceiptInvalid, "the receipt names no delivery in progress: the delivery was settled, its ack_wait passed, a SEEK or a FENCE TENANT of its tenant came after it, its event or its Consumer was deleted, or the receipt is not a receipt of a delivery")
}

// settle settles the delivery that op names. It fails with RECEIPT_INVALID
// when the delivery is not in progress: the record of the event is not in
// delivery, or has another token or another SEEK epoch than the receipt. An
// extension fails with VALUE_OUT_OF_RANGE when the new deadline is after
// op.LatestMicros.
func (r *streamRun) settle(op commitrequest.ConsumerSettle) error {
	c, ok := r.consumerOf(op.Consumer, op.Stream)
	if !ok {
		return nil
	}
	if c == nil || c.sched.dropping || !c.metaHas {
		return receiptInvalid()
	}
	t, ok := r.ctenant(c, op.Tenant)
	if !ok {
		return nil
	}
	if !t.has {
		return receiptInvalid()
	}
	f, b, found, ok := r.activeOf(c, t, op.EventID)
	switch {
	case !ok:
		return nil
	case !found || !f.Delivering() || f.Token != op.Token || f.ReceiptSeekEpoch != op.SeekEpoch:
		return receiptInvalid()
	case f.DueAt <= r.now && !defectOn(defectAckAfterExpiry):
		return receiptInvalid()
	}
	if op.Reason.IsSome() && op.Action != commitrequest.SettleAck && op.Action != commitrequest.SettleExtend {
		f.LastError = op.Reason
	}
	old := f
	switch op.Action {
	case commitrequest.SettleAck:
		c.counts.Acked++
		if defectOn(defectRedeliversAcked) {
			r.redeliverAcked(c, t, b, op.EventID, f, &old)
			return nil
		}
		if r.removeActive(c, t, b, op.EventID, f) {
			r.settled(c, t, b, f)
		}
	case commitrequest.SettleTerm:
		c.counts.Termed++
		r.toDLQ(c, t, b, op.EventID, f, consumerkey.DeadLetterTerm)
	case commitrequest.SettleNak:
		c.counts.Naked++
		if f.DeliverCount >= c.def.MaxDeliver {
			r.toDLQ(c, t, b, op.EventID, f, consumerkey.DeadLetterMaxDeliver)
			return nil
		}
		delay, ok := op.Delay.Get()
		if !ok {
			delay = backoff(c.def, f.DeliverCount, jitter)
		}
		f.State, f.DueAt = consumerkey.StateRetryWaiting, r.now.Add(delay)
		r.putActive(c, t, b, op.EventID, f, &old)
		r.notifyWaiting(c, delay)
	case commitrequest.SettleDefer:
		c.counts.Deferred++
		if f.DeferCount >= c.def.MaxDefer {
			r.toDLQ(c, t, b, op.EventID, f, consumerkey.DeadLetterMaxDefer)
			return nil
		}
		f.DeferCount++
		delay, _ := op.Delay.Get()
		f.State, f.DueAt = consumerkey.StateDeferred, r.now.Add(delay)
		r.putActive(c, t, b, op.EventID, f, &old)
		r.notifyWaiting(c, delay)
	case commitrequest.SettleExtend:
		if f.AckWaitMicros > ids.DurationMicros(op.LatestMicros-r.now) {
			return dberr.New(reasons.ValueOutOfRange, "the time of the extension plus the ack_wait of the delivery is after the end of the range of TIMESTAMP, so the delivery has no deadline")
		}
		f.DueAt = r.now.Add(f.AckWaitMicros)
		r.putActive(c, t, b, op.EventID, f, &old)
	default:
		return fmt.Errorf("a settlement has the action %d, which has no meaning", op.Action)
	}
	return nil
}

// notifyWaiting records whether c can deliver more after a settlement that
// made a delivery of c wait delay before its redelivery. With no delay, the
// event is due at once. With a delay, the event is not due, and the
// settlement leaves room for another event only when the deliveries of c on
// the shard were at the cap of the shard: the other limits count the events
// in process, which the waiting event still is. The run left the time at
// which the event becomes due.
func (r *streamRun) notifyWaiting(c *runConsumer, delay ids.DurationMicros) {
	if delay <= 0 || c.meta.ShardDeliveringCount == r.c.cons.maxShardInflight-1 {
		c.notify = true
	}
}

// expireDeliveries ends the deliveries of c whose ack_wait passed, at most
// limit of them: each waits for a redelivery after the backoff of its
// deliveries, or moves to the DLQ when its deliveries reached max_deliver.
func (r *streamRun) expireDeliveries(c *runConsumer, limit int) bool {
	for i, x := range c.sched.expired {
		if i == limit {
			r.sched.More = true
			return true
		}
		tenant, err := streamkey.DecodeStreamTenantPart([]byte(x.part))
		if err != nil {
			r.err = err
			return false
		}
		t, ok := r.ctenant(c, tenant)
		if !ok {
			return false
		}
		f, found, ok := r.activeIn(c, t, x.band, x.id)
		if !ok {
			return false
		}
		if !found || !f.Delivering() || f.DueAt > r.now {
			r.err = fmt.Errorf("consumer %d has an expired delivery that its state does not hold", c.id)
			return false
		}
		c.counts.Expired++
		if defectOn(defectDropsExpired) {
			if !r.removeActive(c, t, x.band, x.id, f) || !r.settled(c, t, x.band, f) {
				return false
			}
			continue
		}
		if f.DeliverCount >= c.def.MaxDeliver {
			if !r.toDLQ(c, t, x.band, x.id, f, consumerkey.DeadLetterMaxDeliver) {
				return false
			}
			continue
		}
		old := f
		f.State, f.DueAt = consumerkey.StateRetryWaiting, r.now.Add(backoff(c.def, f.DeliverCount, jitter))
		if !r.putActive(c, t, x.band, x.id, f, &old) {
			return false
		}
		c.notify = true
	}
	return true
}

// expireConsumer runs the changes over time of the Consumer of op.
func (r *streamRun) expireConsumer(op commitrequest.ConsumerExpire) {
	c, ok := r.consumerOf(op.Consumer, op.Stream)
	if !ok || c == nil || c.sched.dropping || !c.metaHas {
		return
	}
	s := c.sched
	if !s.loaded {
		r.walkConsumer(c)
		return
	}
	r.c.cons.classify(s, r.now)
	if !expiryHeld() && !r.expireDeliveries(c, maxConsumerChanges) {
		return
	}
	if !r.enforceDLQAge(c, maxConsumerChanges) || !r.convergeTenantDLQ(c, maxConsumerChanges) {
		return
	}
	r.enforceDLQSize(c, maxConsumerChanges)
}
