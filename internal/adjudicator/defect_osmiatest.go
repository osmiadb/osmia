//go:build osmiatest

package adjudicator

import (
	"cmp"
	"slices"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/opt"
)

// The breaks of the defect switches that take more than one line. The caller
// checks the switch, and the release build has a stub of each function.

// forgetQueue deletes only the events of t, a tenant of c, that wait for a
// delivery in the band in the Stream, as a SEEK with defectSeekKeepsReceipts
// does: the events in process keep their state and their deadlines.
func (s *consumerSeeker) forgetQueue(c *runConsumer, t *runCTenant) kvstage.Step[struct{}] {
	span, err := consumerkey.ConsumerPendingSpan(c.id, t.tenant, consumerkey.BandInStream)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	t.pending(consumerkey.BandInStream).Truncate()
	t.scans[pendingWindow] = nil
	s.core.kv.ClearRange(span)
	t.stats.InStream.PendingCount, t.stats.InStream.OldestPendingAt = 0, 0
	part := string(t.part)
	c.delivery.skips[part], c.changes.touched[part], c.delivery.notify = nil, true, true
	return kvstage.Ready(struct{}{})
}

// keptInProcess reports whether the event id of t, a tenant of c, is in
// process, for the backfill of a SEEK with defectSeekKeepsReceipts: the SEEK
// kept the state of the events in process, so the backfill does not give
// them again. It returns Missing when the run does not have the state of
// the event.
func (s *consumerSeeker) keptInProcess(c *runConsumer, t *runCTenant, id [16]byte) kvstage.Step[bool] {
	inflight, err := consumerkey.ConsumerInflightKey(c.id, t.tenant, id)
	if err != nil {
		return kvstage.Fault[bool](err)
	}
	v, ab, ok := s.core.kv.Lookup(inflight).Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	return kvstage.Ready(v.IsSome())
}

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

// skipWhenFull counts the times of the firing f of the Schedule id up to
// latest, count of them, as missed, with defectSkipsWhenBufferFull, when the
// ticks that are not settled leave no room for a tick. fd is the firing of
// the catalog.
func (d *scheduleDecider) skipWhenFull(id ids.ObjectID, f *runFiring, fd ScheduleFiring, latest ids.EpochMicros, count uint64) {
	d.skip(id, f, latest, count, 0)
	d.putFiring(f)
	d.leaveAfter(fd, latest)
}

// maxBacklogTicks bounds the ticks of one firing with
// defectFiresOverdueBacklog.
const maxBacklogTicks = 100

// overdueTicks returns the times of the firing fd after base up to latest,
// at most maxBacklogTicks of them, as the ticks of one firing with
// defectFiresOverdueBacklog.
func overdueTicks(fd ScheduleFiring, base, latest ids.EpochMicros) (times []ids.EpochMicros) {
	for at := base; len(times) < maxBacklogTicks; {
		next, ok := cronNext(fd.Cron, at)
		if !ok || next > latest {
			break
		}
		times, at = append(times, next), next
	}
	return times
}

// blockingTick makes the tick id with the sequence number seq, which TRIGGER
// SCHEDULE or REDRIVE gave the Schedule sched, the last tick of its firing,
// with defectRedriveOrManualBlocks. It returns Missing when the run does not
// have what it needs.
func (d *scheduleDecider) blockingTick(sched ids.ObjectID, id [16]byte, seq ids.StreamSeq) kvstage.Step[struct{}] {
	f, ab, ok := d.firing(sched).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	f.state.HasLastAutoTick, f.state.LastAutoTickID, f.state.LastAutoTickSeq = true, id, seq
	d.putFiring(f)
	return kvstage.Ready(struct{}{})
}

// receiverStamps holds the stamp of the last entry of the shard, for
// defectSkipsHLCAdvance: the one of the last entry that the Journal took, or
// before the first, the one of the last entry before the term. Only the
// holder of serial reads or writes it.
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
