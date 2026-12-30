package adjudicator

import (
	"context"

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
func (a *Adjudicator) detachDropped(ctx context.Context, req commitrequest.Request, pre *preloaded, stamp ids.Stamp, mono clock.Mono, yield bool, policy commitrequest.DiskFullPolicy) (nextStamp ids.Stamp, retry bool, err error) {
	if pre.streams == nil || !req.CatalogChange.IsSome() {
		return stamp, false, nil
	}
	cids, streams := droppedConsumers(req.Mutations)
	if len(cids) == 0 {
		return stamp, false, nil
	}
	for _, id := range cids {
		for {
			run, done, err := a.streams.prepareDetach(id, pre.streams, stamp, mono, streams, &pre.drops)
			if err != nil || run == nil {
				return stamp, run == nil && err == nil, err
			}
			if mutations := run.mutations(); len(mutations) > 0 {
				entryCatalog, pos := a.entryMeta(false, false, 0, opt.None[logentry.LSN]())
				ticket, err := a.appender.append(ctx, stamp, entryCatalog, pos.ShardMapEpoch, pos.RefLSN, policy, mutations)
				if err != nil {
					return stamp, false, err
				}
				a.appender.waits.done(ticket)
				a.streams.commit(ticket.LSN(), nil, run)
				a.hist.RecordPending(ticket, run.writes())
				if yield && !done {
					return stamp, true, nil
				}
				stamp = a.clock.Next(opt.None[ids.Stamp]())
			}
			if done {
				break
			}
		}
	}
	return stamp, false, nil
}

// promoteDue makes the scheduled events of each Stream of pre whose
// visible_at is at or before the entry stamp visible, before the request of
// pre is decided. Each entry is the entry of one StreamPromote, which makes
// at most commitrequest.MaxPromotedEvents events visible, and each entry
// takes a strictly greater stamp from the LeaderClock. On success, nextStamp
// is the unused stamp for the caller's entry, and checked is the lowest stamp
// up to which every stream in pre was checked with no due events remaining, or
// None when no streams were checked or background work is paused.
// pre.promoted is the Ticket of the last of them, across the tries of the
// request: the caller answers a request of transitions that writes no entry
// of its own with it, and records that no one waits for it otherwise.
// retry is true when promoteDue needs state that the cache does not hold,
// and, when yield is true, after an entry that made the most events of one
// entry visible: the caller decides again, and promoteDue goes on.
func (a *Adjudicator) promoteDue(ctx context.Context, pre *preloaded, stamp ids.Stamp, mono clock.Mono, deletable ids.EpochMicros, yield bool, policy commitrequest.DiskFullPolicy) (nextStamp ids.Stamp, checked opt.Val[ids.Stamp], retry bool, err error) {
	if pre.streams == nil || len(pre.streams.streams) == 0 {
		return stamp, opt.None[ids.Stamp](), false, nil
	}
	r, ok := a.streams.newRun(pre.streams, stamp, mono, deletable, 0)
	if !ok {
		return stamp, opt.None[ids.Stamp](), true, nil
	}
	if r.str.set.BackgroundPaused() && !defectOn(defectBackgroundPausedIgnored) {
		return stamp, opt.None[ids.Stamp](), false, nil
	}
	for _, id := range pre.streams.streams {
		for {
			run, err := a.streams.prepare([]commitrequest.StreamOp{commitrequest.StreamPromote{Stream: id}}, pre.streams, stamp, mono, deletable, fenceStep{}, outboxStep{})
			if err != nil || run == nil {
				return stamp, opt.None[ids.Stamp](), run == nil && err == nil, err
			}
			mutations := run.mutations()
			if len(mutations) == 0 {
				if prev, has := checked.Get(); !has || stamp < prev {
					checked = opt.Some(stamp)
				}
				break
			}
			entryCatalog, pos := a.entryMeta(false, false, 0, opt.None[logentry.LSN]())
			ticket, err := a.appender.append(ctx, stamp, entryCatalog, pos.ShardMapEpoch, pos.RefLSN, policy, mutations)
			if err != nil {
				return stamp, opt.None[ids.Stamp](), false, err
			}
			if !pre.promoted.IsZero() {
				a.appender.waits.done(pre.promoted)
			}
			pre.promoted = ticket
			a.streams.commit(ticket.LSN(), nil, run)
			a.hist.RecordPending(ticket, run.writes())
			if yield && run.more() {
				return stamp, opt.None[ids.Stamp](), true, nil
			}
			stamp = a.clock.Next(opt.None[ids.Stamp]())
		}
	}
	return stamp, checked, false, nil
}
