//go:build osmiatest

package adjudicator

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
)

// The breaks of the defect switches that take more than one line. The caller
// checks the switch, and the release build has a stub of each function.

// forgetQueue deletes only the events of t, a tenant of c, that wait for a
// delivery in the band in the Stream, as a SEEK with defectSeekKeepsReceipts
// does: the events in process keep their state and their deadlines.
func (r *streamRun) forgetQueue(c *runConsumer, t *runCTenant) Step[struct{}] {
	span, err := consumerkey.ConsumerPendingSpan(c.id, t.tenant, consumerkey.BandInStream)
	if err != nil {
		return Fault[struct{}](err)
	}
	t.pending(consumerkey.BandInStream).Truncate()
	t.scans[pendingWindow] = nil
	r.kv.clearRange(span)
	t.stats.InStream.PendingCount, t.stats.InStream.OldestPendingAt = 0, 0
	part := string(t.part)
	c.skips[part], c.touched[part], c.notify = nil, true, true
	return Ready(struct{}{})
}

// keptInProcess reports whether the event id of t, a tenant of c, is in
// process, for the backfill of a SEEK with defectSeekKeepsReceipts: the SEEK
// kept the state of the events in process, so the backfill does not give
// them again. It returns Missing when the run does not have the state of
// the event.
func (r *streamRun) keptInProcess(c *runConsumer, t *runCTenant, id [16]byte) Step[bool] {
	inflight, err := consumerkey.ConsumerInflightKey(c.id, t.tenant, id)
	if err != nil {
		return Fault[bool](err)
	}
	v, ab, ok := r.kv.lookup(inflight).Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	return Ready(v.IsSome())
}

// redeliverAcked makes the event id of t, a tenant of c, in process in the
// band b with the record f, wait for a redelivery that is due at once, in
// place of the ACK that ends its delivery, with defectRedeliversAcked. old
// is the record before the settlement.
func (r *streamRun) redeliverAcked(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, f consumerkey.ConsumerInflight, old *consumerkey.ConsumerInflight) Step[struct{}] {
	f.State, f.DueAt = consumerkey.StateRetryWaiting, r.now
	if _, ab, ok := r.putActive(c, t, b, id, f, old).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	c.notify = true
	return Ready(struct{}{})
}

// skipWhenFull counts the times of the firing f of the Schedule id up to
// latest, count of them, as missed, with defectSkipsWhenBufferFull, when the
// ticks that are not settled leave no room for a tick. fd is the firing of
// the catalog.
func (r *streamRun) skipWhenFull(id ids.ObjectID, f *runFiring, fd ScheduleFiring, latest ids.EpochMicros, count uint64) {
	r.skip(id, f, latest, count, 0)
	r.putFiring(f)
	r.leaveAfter(fd, latest)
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
func (r *streamRun) blockingTick(sched ids.ObjectID, id [16]byte, seq uint64) Step[struct{}] {
	f, ab, ok := r.firing(sched).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	f.state.HasLastAutoTick, f.state.LastAutoTickID, f.state.LastAutoTickSeq = true, id, seq
	r.putFiring(f)
	return Ready(struct{}{})
}
