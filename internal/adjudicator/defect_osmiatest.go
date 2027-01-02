//go:build osmiatest

package adjudicator

import (
	"cmp"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/kvstage"
	"github.com/osmiadb/osmia/internal/opt"
)

// The breaks of the defect switches that take more than one line. The caller
// checks the switch, and the release build has a stub of each function.

// redeliverAcked makes the event id of t, a tenant of c, in process in the
// band b with the record f, wait for a redelivery that is due at once, in
// place of the ACK that ends its delivery, with defectRedeliversAcked. old
// is the record before the settlement.
func (s *consumerSettler) redeliverAcked(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, f consumerkey.ConsumerInflight, old *consumerkey.ConsumerInflight) kvstage.Step[struct{}] {
	f.State, f.DueAt = consumerkey.StateRetryWaiting, s.core.now
	if _, ab, ok := s.core.putActive(c, t, b, id, f, old, activeTimerRemove).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	c.delivery.notify = true
	return kvstage.Ready(struct{}{})
}

// receiverStamps holds the stamp of the last entry of the shard, for
// defectSkipsHLCAdvance and defectAfterStampSkipsHLCAdvance: the one of the
// last entry that the Journal took, or before the first, the one of the last
// entry before the term. Only the holder of serial reads or writes it.
type receiverStamps struct {
	stamp opt.Val[ids.Stamp]
}

func newReceiverStamps(beforeTerm opt.Val[ids.Stamp]) receiverStamps {
	return receiverStamps{stamp: beforeTerm}
}

func (r *receiverStamps) took(stamp ids.Stamp) { r.stamp = opt.Some(stamp) }

func (r *receiverStamps) last() opt.Val[ids.Stamp] { return r.stamp }

// unadvancedReceiverStamp returns the stamp of the entry of ops, with
// defectSkipsHLCAdvance, in place of stamp. A delivery of EMIT ASYNC INTO
// takes the latest stamp of its events, as a receiver does whose clock
// follows only the log of its shard and did not see the stamps of the sender.
// The shards of a node share one clock, whose stamps always advance, so no
// move of the clock gives such a stamp. last is the stamp of the last entry
// of the shard: the stamps of a log advance, so a delivery whose events are
// not after last keeps stamp.
func unadvancedReceiverStamp(ops []commitrequest.StreamOp, last opt.Val[ids.Stamp], stamp ids.Stamp) ids.Stamp {
	for _, op := range ops {
		d, ok := op.(commitrequest.OutboxDeliver)
		if !ok || len(d.Events) == 0 {
			continue
		}
		latest := slices.MaxFunc(d.Events, func(a, b commitrequest.OutboxDeliverEvent) int {
			return cmp.Compare(a.EmittedAtStamp, b.EmittedAtStamp)
		}).EmittedAtStamp
		if prev, ok := last.Get(); !ok || latest > prev {
			return latest
		}
	}
	return stamp
}

// unadvancedAfterStamp returns et with stamp set to minCommit and date clamped
// to at most minCommit.EpochMicros(), with defectAfterStampSkipsHLCAdvance,
// when the commit is non-catalog, carries no OutboxDeliver, and minCommit is
// strictly after last (the stamp of the shard's previous entry). Keeping
// prev < floor and date <= stamp keeps the shard's own log monotonic while
// breaking TX-7 (entry.LeaderTime == after_stamp).
func unadvancedAfterStamp(minCommit opt.Val[ids.Stamp], catalogChange bool, streamOps []commitrequest.StreamOp, last opt.Val[ids.Stamp], et entryTime) entryTime {
	if catalogChange {
		return et
	}
	floor, ok := minCommit.Get()
	if !ok {
		return et
	}
	for _, op := range streamOps {
		if _, isOutbox := op.(commitrequest.OutboxDeliver); isOutbox {
			return et
		}
	}
	if prev, hasPrev := last.Get(); hasPrev && floor <= prev {
		return et
	}
	et.stamp = floor
	et.date = min(et.date, floor.EpochMicros())
	return et
}
