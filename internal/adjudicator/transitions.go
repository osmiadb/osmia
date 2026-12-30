package adjudicator

import (
	"context"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// detachDropped takes each Consumer that the catalog change req drops off
// the shard before the entry of req: in entries of their own, it deletes the
// state of its tenants and the keys of the Stream that its DLQ holds. The entry of req then deletes what is
// left of its state. Each entry changes at most maxConsumerChanges tenants
// or events. A Consumer whose Stream req drops as well needs none of it.
// retry is true when a step needs state that the cache does not hold, and,
// when yield is true, after an entry that left more of the drop: the
// Consumer stays dropping across the tries, so that no request between
// them delivers or settles its events, until the request has its answer.
func (a *Adjudicator) detachDropped(ctx context.Context, req commitrequest.Request, pre *preloaded, now time.Time, mono clock.Mono, yield bool, policy commitrequest.DiskFullPolicy) (retry bool, err error) {
	if pre.streams == nil || !req.CatalogChange.IsSome() {
		return false, nil
	}
	ids, streams := droppedConsumers(req.Mutations)
	for _, id := range ids {
		for {
			run, done, err := a.streams.prepareDetach(id, pre.streams, now, mono, streams, &pre.drops)
			if err != nil || run == nil {
				return run == nil && err == nil, err
			}
			if mutations := run.mutations(); len(mutations) > 0 {
				entryCatalog, pos := a.entryMeta(false, false, 0, opt.None[logentry.LSN]())
				ticket, err := a.appender.append(ctx, now, entryCatalog, pos.ShardMapEpoch, pos.RefLSN, policy, mutations)
				if err != nil {
					return false, err
				}
				a.appender.waits.done(ticket)
				a.streams.commit(ticket.LSN(), nil, run)
				a.hist.RecordPending(ticket, run.writes())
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
func (a *Adjudicator) promoteDue(ctx context.Context, pre *preloaded, now time.Time, mono clock.Mono, deletable ids.EpochMicros, yield bool, policy commitrequest.DiskFullPolicy) (retry bool, err error) {
	if pre.streams == nil {
		return false, nil
	}
	r, ok := a.streams.newRun(pre.streams, now, mono, deletable, 0)
	if !ok {
		return true, nil
	}
	if r.str.set.BackgroundPaused() && !defectOn(defectBackgroundPausedIgnored) {
		return false, nil
	}
	for _, id := range pre.streams.streams {
		for {
			run, err := a.streams.prepare([]commitrequest.StreamOp{commitrequest.StreamPromote{Stream: id}}, pre.streams, now, mono, deletable, fenceStep{}, outboxStep{})
			if err != nil || run == nil {
				return run == nil && err == nil, err
			}
			mutations := run.mutations()
			if len(mutations) == 0 {
				break
			}
			entryCatalog, pos := a.entryMeta(false, false, 0, opt.None[logentry.LSN]())
			ticket, err := a.appender.append(ctx, now, entryCatalog, pos.ShardMapEpoch, pos.RefLSN, policy, mutations)
			if err != nil {
				return false, err
			}
			if !pre.promoted.IsZero() {
				a.appender.waits.done(pre.promoted)
			}
			pre.promoted = ticket
			a.streams.commit(ticket.LSN(), nil, run)
			a.hist.RecordPending(ticket, run.writes())
			if yield && run.more() {
				return true, nil
			}
		}
	}
	return false, nil
}
