package outboxstage

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// WantDeliver records the initial preload keys for op.
func WantDeliver(l *kvstage.Loads, op commitrequest.OutboxDeliver, target DeliverTarget) {
	target.WantTarget(l, logentry.StreamID(op.Group.Target), op.Group.Dst)
	for _, e := range op.Events {
		if key, err := outboxkey.InboxDedupEventKey(op.Group.Dst, e.Event.EventID); err == nil {
			l.WantPoint(key)
		}
	}
}

// WantAck records the initial preload keys for op.
func WantAck(l *kvstage.Loads, op commitrequest.OutboxAck) {
	g := op.Group
	if key, err := outboxkey.OutboxGroupKey(g); err == nil {
		l.WantPoint(key)
	}
	for _, e := range op.Events {
		if key, err := outboxkey.OutboxEntryKey(g, e.Pos); err == nil {
			l.WantPoint(key)
		}
	}
	if span, err := outboxkey.OutboxEntrySpan(g); err == nil {
		l.WantLoose(span, len(op.Events)+1)
	}
}

// HeldDelivery returns the outcomes of an OutboxDeliver held back by PAUSE
// OUTBOX or a receiver fence so it commits no entry.
func HeldDelivery(ops []commitrequest.StreamOp, target DeliverTarget) (outcomes []commitrequest.OutboxDeliverOutcome, held bool, err error) {
	if len(ops) != 1 {
		return nil, false, nil
	}
	op, ok := ops[0].(commitrequest.OutboxDeliver)
	if !ok {
		return nil, false, nil
	}
	if target.BackgroundPaused() && !defectOn(defectBackgroundPausedIgnored) {
		outcomes = make([]commitrequest.OutboxDeliverOutcome, len(op.Events))
		for i := range outcomes {
			outcomes[i].Kind = commitrequest.OutboxDeferredAfterPrefix
		}
		return outcomes, true, nil
	}
	if target.OutboxPaused() && !defectOn(defectOutboxDeliversWhilePaused) {
		outcomes = make([]commitrequest.OutboxDeliverOutcome, len(op.Events))
		for i := range outcomes {
			outcomes[i].Kind = commitrequest.OutboxDeferredAfterPrefix
		}
		return outcomes, true, nil
	}
	if target.ReceiverFenced(op.Group.Dst) && !defectOn(defectDeliversToFenced) {
		return nil, true, dberr.New(reasons.TenantFenced, "the receiver tenant of the events of EMIT ASYNC INTO is fenced, so they wait in the outbox of the sender")
	}
	return nil, false, nil
}

// Deliver stores the non-duplicate, uncovered events of op in its target
// through DeliverTarget up to the first event that does not fit.
func (d *Decider) Deliver(op commitrequest.OutboxDeliver) kvstage.Step[struct{}] {
	d.deliver = make([]commitrequest.OutboxDeliverOutcome, len(op.Events))
	dst := op.Group.Dst
	targetID := logentry.StreamID(op.Group.Target)
	var initG kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&initG, d.target.CheckCapacity(targetID, op.Limits.IsQueue, dst, TargetCheck{Limits: op.Limits, Name: op.Name})); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	hour, ok := outboxkey.OutboxHour(d.now)
	if !ok {
		return kvstage.Fault[struct{}](fmt.Errorf("the commit time %d is before the Unix epoch, and a delivery of EMIT ASYNC INTO takes a later one", d.now))
	}
	// Gather every dedup, retired, and cutoff read first so a miss requests
	// them in one preload round.
	type cutoffKey struct {
		target ids.ObjectID
		shard  ids.ShardID
	}
	cutoffs := map[cutoffKey]opt.Val[outboxkey.OutboxCutoff]{}
	committed := make([]ids.EpochMicros, len(op.Events))
	dup := make([]bool, len(op.Events))
	var g kvstage.PreloadGather
	for i, e := range op.Events {
		if e.Event.EmittedAt >= d.now && !defectOn(defectSkipsHLCAdvance) {
			return kvstage.Fault[struct{}](fmt.Errorf("an event of EMIT ASYNC INTO committed at %d is delivered at %d, which is not after it", e.Event.EmittedAt, d.now))
		}
		key, err := outboxkey.InboxDedupEventKey(dst, e.Event.EventID)
		val, ab, ok := kvstage.Gather(&g, d.obLookup(key, err))
		if !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
		v, found := val.Get()
		if ok && found && !defectOn(defectSkipsInboxDedup) {
			if committed[i], err = outboxkey.DecodeDedupCommittedAt(v); err != nil {
				return kvstage.Fault[struct{}](err)
			}
			dup[i] = true
		}
		if !ok || !found {
			for back := outboxkey.HourBucket(0); back <= commitrequest.OutboxRetiredHours && back <= hour; back++ {
				rkey, rerr := outboxkey.RetiredDedupKey(hour-back, dst, e.Event.EventID)
				rval, rab, rok := kvstage.Gather(&g, d.obLookup(rkey, rerr))
				if !rok && rab.IsFault() {
					return rab.Into[struct{}]()
				}
				if rv, rfound := rval.Get(); rok && rfound {
					if committed[i], err = outboxkey.DecodeDedupCommittedAt(rv); err != nil {
						return kvstage.Fault[struct{}](err)
					}
					dup[i] = true
					break
				}
			}
		}
		for _, target := range []ids.ObjectID{0, op.Group.Target} {
			ck := cutoffKey{target, e.OriginShardID}
			if _, seen := cutoffs[ck]; seen {
				continue
			}
			ckey, cerr := outboxkey.InboxDedupCutoffKey(dst, target, e.OriginShardID)
			cval, cab, cok := kvstage.Gather(&g, d.obLookup(ckey, cerr))
			if !cok {
				if cab.IsFault() {
					return cab.Into[struct{}]()
				}
				continue
			}
			cutoffs[ck] = opt.None[outboxkey.OutboxCutoff]()
			if cv, cfound := cval.Get(); cfound {
				c, err := outboxkey.DecodeOutboxCutoff(cv)
				if err != nil {
					return kvstage.Fault[struct{}](err)
				}
				cutoffs[ck] = opt.Some(c)
			}
		}
	}
	if _, ab, ok := kvstage.Gather(&g, d.oldRetired(dst, uint64(hour), op.Events, dup, committed)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	kinds := make([]commitrequest.OutboxDeliverKind, len(op.Events))
	stored := map[[16]byte]bool{}
	var sizes []uint64
	var store []int
	for i, e := range op.Events {
		covered := false
		for _, target := range []ids.ObjectID{0, op.Group.Target} {
			if c, ok := cutoffs[cutoffKey{target, e.OriginShardID}].Get(); ok && c.Covers(e.Pos) {
				covered = true
			}
		}
		switch {
		case dup[i]:
			kinds[i] = commitrequest.OutboxDuplicate
		case stored[e.Event.EventID]:
			kinds[i], dup[i], committed[i] = commitrequest.OutboxDuplicate, true, d.now
		case covered:
			kinds[i] = commitrequest.OutboxCutoffDropped
		default:
			kinds[i] = commitrequest.OutboxStored
			stored[e.Event.EventID] = true
			store = append(store, i)
			sizes = append(sizes, e.Event.Size())
		}
	}
	if len(store) > 0 {
		room, ab, ok := d.target.CheckCapacity(targetID, op.Limits.IsQueue, dst, TargetCheck{
			Limits:         op.Limits,
			Name:           op.Name,
			Sizes:          sizes,
			RejectWhenZero: store[0] == 0,
		}).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if room.Fit < len(store) {
			first := store[room.Fit]
			for i := first; i < len(kinds); i++ {
				kinds[i] = commitrequest.OutboxDeferredAfterPrefix
			}
			store = store[:room.Fit]
		}
	}
	for i := range kinds {
		d.deliver[i].Kind = kinds[i]
		if kinds[i] == commitrequest.OutboxDuplicate {
			d.deliver[i].CommittedAt = committed[i].Time().In(d.at.Location())
		}
	}
	for _, i := range store {
		ev := op.Events[i].Event
		if _, ab, ok := d.target.AppendDelivered(targetID, op.Limits.IsQueue, dst, DeliveredEvent{Event: ev, Limits: op.Limits}).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		key, err := outboxkey.InboxDedupEventKey(dst, ev.EventID)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		d.stage.Put(key, outboxkey.EncodeDedupCommittedAt(d.now), false)
	}
	return kvstage.Ready(struct{}{})
}

// oldRetired scans un-swept retired_dedup hours older than the direct lookup
// window and marks matching events as duplicates.
func (d *Decider) oldRetired(dst keyspace.Tenant, hour uint64, events []commitrequest.OutboxDeliverEvent, dup []bool, committed []ids.EpochMicros) kvstage.Step[struct{}] {
	if hour < commitrequest.OutboxRetiredHours {
		return kvstage.Ready(struct{}{})
	}
	end := outboxkey.RetiredDedupGroupSpan(hour - commitrequest.OutboxRetiredHours).Start
	old, ab, ok := d.obScanAll(keyspace.Span{Start: keys.RetiredDedup.Tag(), End: end}).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if len(old) == 0 {
		return kvstage.Ready(struct{}{})
	}
	byID := map[[16]byte][]int{}
	for i, e := range events {
		if !dup[i] {
			byID[e.Event.EventID] = append(byID[e.Event.EventID], i)
		}
	}
	for _, kv := range old {
		_, rdst, id, err := outboxkey.DecodeRetiredDedupKey(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if rdst != dst {
			continue
		}
		for _, i := range byID[id] {
			if dup[i] {
				continue
			}
			if committed[i], err = outboxkey.DecodeDedupCommittedAt(kv.Value); err != nil {
				return kvstage.Fault[struct{}](err)
			}
			dup[i] = true
		}
	}
	return kvstage.Ready(struct{}{})
}

// Ack removes the events of a that remain in the outbox and notes stored event
// IDs for retirement.
func (d *Decider) Ack(a commitrequest.OutboxAck) kvstage.Step[struct{}] {
	var g kvstage.PreloadGather
	grp, ab, ok := kvstage.Gather(&g, d.obGroup(a.Group))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	entries := make([]outboxkey.OutboxEntry, len(a.Events))
	held := make([]bool, len(a.Events))
	for i, e := range a.Events {
		ev, ab, ok := kvstage.Gather(&g, d.obEntry(a.Group, e.Pos))
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		entries[i], held[i] = ev.Get()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	var stored [][16]byte
	for i, e := range a.Events {
		if e.Stored {
			stored = append(stored, e.EventID)
		}
		if !held[i] {
			continue
		}
		if entries[i].EventID != e.EventID {
			return kvstage.Fault[struct{}](fmt.Errorf("the outbox holds another event at the position of an event that its receiver decided"))
		}
		if _, ab, ok := d.obRemove(grp, e.Pos, entries[i]).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if e.Stored {
			d.delivered++
		}
	}
	if _, ab, ok := d.obSettle(grp).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if err := d.obRetire(a.Group.Dst, stored); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if err := d.obFlushRetire(); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}
