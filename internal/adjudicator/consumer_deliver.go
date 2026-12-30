package adjudicator

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
)

// idleOrigin is the cursor position where an unbroken run of zero-delivery
// walks began and whether those walks already wrapped past the keyspace end.
type idleOrigin struct {
	key     []byte
	wrapped bool
}

// ringPlan is what a decision of the deliveries did to the scheduler: the
// new turn cursor, the members to park in ring mode, and the idle-round
// origin in walking mode.
type ringPlan struct {
	parked   []*schedTenant
	unparked map[string]bool
	cursor   opt.Val[[]byte]
	idle     opt.Val[idleOrigin]
}

// walkResult is what a step of the walk over the tenants of a Consumer
// read: the members and the timers of the tenants that it passed, the next
// key of the walk, and whether it ended.
type walkResult struct {
	tenants []walkTenant
	next    []byte
	done    bool
}

type walkTenant struct {
	part   string
	lag    bool
	timers []*timer
}

// consumerDeliverer decides pending-event scans, redeliveries, ring/walk
// scheduling, and delivery output during a run.
//
//exhaustruct:enforce
type consumerDeliverer struct {
	core       *consumerDecider
	settle     *consumerSettler
	deliveries []commitrequest.Delivery
}

// unparkInPlan prevents an earlier decision in the same run from parking
// part after a subsequent operation in the run unblocked it.
func (c *runConsumer) unparkInPlan(part string) {
	if c.delivery.plan == nil {
		return
	}
	if c.delivery.plan.unparked == nil {
		c.delivery.plan.unparked = map[string]bool{}
	}
	c.delivery.plan.unparked[part] = true
}

// redeliver delivers again the event id of t, a tenant of c, whose record f
// in the band b waits for a redelivery or is deferred, and is due. A
// redelivery counts in the deliveries of the event, and the delivery after
// a DEFER does not.
func (d *consumerDeliverer) redeliver(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, f consumerkey.ConsumerInflight) kvstage.Step[struct{}] {
	old := f
	if f.State == consumerkey.StateRetryWaiting {
		f.DeliverCount++
	}
	f.State, f.DueAt, f.AckWaitMicros, f.DeliveredAt = consumerkey.StateDelivering, d.core.now.Add(c.def.AckWaitMicros), c.def.AckWaitMicros, d.core.now
	f.Token, f.ReceiptSeekEpoch = randomUint64(), t.stats.SeekEpoch
	if _, ab, ok := d.core.putActive(c, t, b, id, f, &old, activeTimerStart).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if err := d.delivered(c, t, id, f); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

// deliverPending delivers the event of t, a tenant of c, that waits for a
// delivery in the band b with the key and the value of kv.
func (d *consumerDeliverer) deliverPending(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, kv commitrequest.KeyValue) kvstage.Step[struct{}] {
	_, _, _, pos, id, err := consumerkey.DecodeConsumerPendingKey(kv.Key)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	p, err := consumerkey.DecodeConsumerPending(kv.Value)
	if err != nil {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d: %w", c.id, err))
	}
	f := consumerkey.ConsumerInflight{
		Event: p.Event, State: consumerkey.StateDelivering, DueAt: d.core.now.Add(c.def.AckWaitMicros), Place: pos,
		AckWaitMicros: c.def.AckWaitMicros, DeliveredAt: d.core.now, Token: randomUint64(), ReceiptSeekEpoch: t.stats.SeekEpoch,
		DeliverCount: p.DeliverCount + 1, DeferCount: p.DeferCount, RedriveCount: p.RedriveCount, FromRedrive: p.FromRedrive, LastError: p.LastError,
	}
	if orderingKey, ok := f.Event.OrderingKey.Get(); ok {
		lock, err := consumerkey.ConsumerOrderingKey(c.id, t.tenant, b, orderingKey)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		d.core.kv.PutConflict(lock, streamkey.EncodeStreamEventIDValue(id), false)
		t.stats.Band(b).BlockedKeyCount++
	}
	if _, ab, ok := d.core.putActive(c, t, b, id, f, nil, activeTimerStart).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := d.core.removePending(c, t, b, kv.Key, pos.Stamp, pos.QueuedAt, p.Event, true).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if err := d.delivered(c, t, id, f); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

// delivered records the delivery of the event id of t, a tenant of c, with
// the record f, for the answer.
func (d *consumerDeliverer) delivered(c *runConsumer, t *runCTenant, id [16]byte, f consumerkey.ConsumerInflight) error {
	receipt, err := streamkey.EncodeReceipt(streamkey.Receipt{
		Kind: streamkey.ReceiptDelivery, ObjectID: c.id, EventID: id, SeekEpoch: f.ReceiptSeekEpoch, Token: streamkey.NewReceiptToken(f.Token), Tenant: t.tenant,
	})
	if err != nil {
		return err
	}
	ev := f.Event
	d.deliveries = append(d.deliveries, commitrequest.Delivery{
		Stream: c.def.Stream, Pos: uint64(ev.Pos), EventID: id, Tenant: t.tenant, Seq: ev.Seq, EmittedAt: ev.EmittedAt,
		OrderingKey:  ev.OrderingKey,
		DeliverCount: f.DeliverCount, DeferCount: f.DeferCount, RedriveCount: f.RedriveCount,
		AckWaitMicros: f.AckWaitMicros, MaxDeliver: c.def.MaxDeliver, Receipt: receipt,
	})
	c.counts.Delivered++
	return nil
}

// scanResult is what the scan of a tenant for the oldest event that a
// delivery can take found.
type scanResult uint8

const (
	// scanFound found the event.
	scanFound scanResult = iota + 1
	// scanNone found that every event that waits has an ordering key that
	// an event in process holds.
	scanNone
	// scanPaused reached maxScan before finding either, and resumes from
	// its cursor in the next decision.
	scanPaused
)

// skipOf returns the pending-scan cursor of the ring-mode member part of c.
func (c *runConsumer) skipOf(part string) []byte {
	if skip, ok := c.delivery.skips[part]; ok {
		return skip
	}
	if st := c.sched.members[part]; st != nil {
		return st.skip
	}
	return nil
}

// bandScan is the scan of the events of one band of a tenant that wait for
// a delivery: the keys that it read and did not pass yet, and the key from
// which the range goes on after them, or nil at its end. from is where the
// scan starts, before its first read. gate is the seekGate of the band, or
// nil.
type bandScan struct {
	band    consumerkey.ConsumerBand
	from    []byte
	gate    []byte
	loaded  bool
	entries []commitrequest.KeyValue
	next    []byte
}

// unread reports whether the next key of s needs a read of the range.
func (s *bandScan) unread() bool {
	return !s.loaded || (len(s.entries) == 0 && s.next != nil)
}

// scanHead returns the first key of s that the scan did not pass, which it
// reads from the range of the band of t when it passed every key that it
// read. The returned kvstage.Step[bool] is false at the end of the range, or after
// the gate of s.
func (d *consumerDeliverer) scanHead(t *runCTenant, s *bandScan) (commitrequest.KeyValue, kvstage.Step[bool]) {
	var kv commitrequest.KeyValue
	for s.unread() {
		pos := s.next
		if !s.loaded {
			pos = s.from
		}
		entries, next, step := d.fromWindow(t, pendingWindow+int(s.band), pos)
		if _, ab, ok := step.Unwrap(); !ok {
			return kv, ab.Into[bool]()
		}
		s.entries, s.next, s.loaded = entries, next, true
	}
	if len(s.entries) == 0 {
		return kv, kvstage.Ready(false)
	}
	if e := s.entries[0]; s.gate == nil || bytes.Compare(e.Key, s.gate) <= 0 {
		return e, kvstage.Ready(true)
	}
	return kv, kvstage.Ready(false)
}

// atBand returns key, a key of the events of t that wait for a delivery in
// either band, or a cursor among them, at the same place in the band b. It
// returns nil, the start of the band, for nil.
func (t *runCTenant) atBand(b consumerkey.ConsumerBand, key []byte) []byte {
	mark := t.keys.PendingSpan(b).Start
	if len(key) < len(mark) {
		return nil
	}
	out := bytes.Clone(key)
	out[len(mark)-1] = mark[len(mark)-1]
	return out
}

// lockLookahead multiplies a tenant's successful ordering-key lock reads in
// the current decision attempt to bound the already-loaded pending entries
// per band whose ordering-key locks unlockedHead requests on a lock-key miss.
const lockLookahead = 4

// unlockedHead returns the event of t, a tenant of c, with the earliest
// place among its events that wait for a delivery in either band and whose
// ordering key no event in process holds, with its band. It scans the two
// bands together in the order of the places, from the place of start, and
// stops at the first event with a later place than bound when bound is not
// nil. While the SEEK of t gives events in later entries, an event of
// either band after the place of the cursor of its backfill waits for them:
// the scan of each band stops there (seekGate), so that its cursor never
// passes an event that waits. On an ordering-key lock miss, it inspects at
// most min(lockLookahead*max(1, t.lockReads), walkWindow) already-loaded
// pending entries per band, stopping at s.gate and bound, only to add wants
// for their ordering-key locks without advancing the scan or counters; a
// corrupt entry key (when bound is not nil) or value in that range, or a
// lock-key fault, faults the decision. nextSkip is the cursor of the scan, a
// key of the band in the Stream: every event of either band whose place is
// before it has an ordering key that an event in process holds. A scan that
// reached the keys of the decision pauses once it read one key, so that each
// decision moves the cursor.
func (d *consumerDeliverer) unlockedHead(c *runConsumer, t *runCTenant, start []byte, bound *consumerkey.ConsumerQueuePos) (b consumerkey.ConsumerBand, kv commitrequest.KeyValue, nextSkip []byte, step kvstage.Step[scanResult]) {
	gate, err := seekGate(c, t)
	if err != nil {
		return 0, kv, nil, kvstage.Fault[scanResult](err)
	}
	var scans []*bandScan
	for _, b := range bands {
		if t.stats.Band(b).PendingCount == 0 {
			continue
		}
		s := &bandScan{band: b, from: t.atBand(b, start)}
		if gate != nil {
			s.gate = t.atBand(b, gate)
		}
		scans = append(scans, s)
	}
	skip := start
	n := len(t.keys.PendingSpan(consumerkey.BandInStream).Start)
	newest := defectOn(defectOutOfOrder)
	var found *commitrequest.KeyValue
	var foundBand consumerkey.ConsumerBand
	read := false
	for {
		var cur *bandScan
		var head commitrequest.KeyValue
		for _, s := range scans {
			if found != nil && s.unread() {
				return foundBand, *found, t.atBand(consumerkey.BandInStream, found.Key), kvstage.Ready(scanFound)
			}
			e, st := d.scanHead(t, s)
			has, ab, ok := st.Unwrap()
			if !ok {
				return 0, kv, nil, ab.Into[scanResult]()
			}
			if has && (cur == nil || bytes.Compare(e.Key[n:], head.Key[n:]) < 0) {
				cur, head = s, e
			}
		}
		if cur == nil {
			break
		}
		_, _, _, place, _, err := consumerkey.DecodeConsumerPendingKey(head.Key)
		if err != nil {
			return 0, kv, nil, kvstage.Fault[scanResult](fmt.Errorf("consumer %d: %w", c.id, err))
		}
		if bound != nil && place.Compare(*bound) > 0 {
			break
		}
		if read && d.core.scanned >= d.core.cons.maxScan {
			d.core.setMore(true)
			return 0, kv, skip, kvstage.Ready(scanPaused)
		}
		d.core.scanned++
		read = true
		cur.entries = cur.entries[1:]
		p, err := consumerkey.DecodeConsumerPending(head.Value)
		if err != nil {
			return 0, kv, nil, kvstage.Fault[scanResult](fmt.Errorf("consumer %d: %w", c.id, err))
		}
		orderingKey, hasKey := p.Event.OrderingKey.Get()
		free := !hasKey || defectOn(defectIgnoresOrderingKey)
		if !free {
			held, ab, ok := d.core.locked(c, t, orderingKey).Unwrap()
			if !ok {
				if ab.IsFault() {
					return 0, kv, nil, ab.Into[scanResult]()
				}
				ahead := min(lockLookahead*max(1, t.lockReads), walkWindow)
				for _, s := range scans {
					for _, e := range s.entries[:min(len(s.entries), ahead)] {
						if s.gate != nil && bytes.Compare(e.Key, s.gate) > 0 {
							break
						}
						if bound != nil {
							_, _, _, place, _, err := consumerkey.DecodeConsumerPendingKey(e.Key)
							if err != nil {
								return 0, kv, nil, kvstage.Fault[scanResult](fmt.Errorf("consumer %d: %w", c.id, err))
							}
							if place.Compare(*bound) > 0 {
								break
							}
						}
						p, err := consumerkey.DecodeConsumerPending(e.Value)
						if err != nil {
							return 0, kv, nil, kvstage.Fault[scanResult](fmt.Errorf("consumer %d: %w", c.id, err))
						}
						if key, ok := p.Event.OrderingKey.Get(); ok {
							if _, lab, lok := d.core.locked(c, t, key).Unwrap(); !lok && lab.IsFault() {
								return 0, kv, nil, lab.Into[scanResult]()
							}
						}
					}
				}
				return 0, kv, nil, ab.Into[scanResult]()
			}
			t.lockReads++
			free = !held
		}
		switch {
		case free && newest:
			found, foundBand = &head, cur.band
		case free:
			return cur.band, head, t.atBand(consumerkey.BandInStream, head.Key), kvstage.Ready(scanFound)
		default:
			skip = append(t.atBand(consumerkey.BandInStream, head.Key), 0)
		}
	}
	if found != nil {
		return foundBand, *found, t.atBand(consumerkey.BandInStream, found.Key), kvstage.Ready(scanFound)
	}
	return 0, kv, skip, kvstage.Ready(scanNone)
}

// seekGate returns, as a key of the band in the Stream, the last place of
// the events of t, a tenant of c, that wait for a delivery in either band
// and that a delivery can take while the SEEK of t gives events in later
// entries: the events at the place of the cursor of its backfill or before
// it. The events after it, which became visible or came back from the DLQ
// after the SEEK, have later places, and wait until the backfill ends, so
// that the tenant and each ordering key deliver in the order of the places.
// It returns nil when t has no such backfill.
func seekGate(c *runConsumer, t *runCTenant) ([]byte, error) {
	backfill, ok := t.stats.SeekBackfill.Get()
	if !ok {
		return nil, nil
	}
	pos := consumerkey.ConsumerQueuePos{Stamp: backfill.Stamp, QueuedAt: backfill.At, EnqueueSeq: consumerkey.EnqueueSeq(backfill.Seq)}
	return consumerkey.ConsumerPendingKey(c.id, t.tenant, consumerkey.BandInStream, pos, [16]byte(bytes.Repeat([]byte{0xff}, 16)))
}

// fromWindow returns the keys of the range of the kind k of t from the key
// pos, or from the first for nil, as the run changed them, and the key from
// which the keys go on after them, or nil when they end there.
func (d *consumerDeliverer) fromWindow(t *runCTenant, k int, pos []byte) (entries []commitrequest.KeyValue, next []byte, step kvstage.Step[struct{}]) {
	base := t.window(k)
	if _, ab, ok := d.core.kv.Load(base).Unwrap(); !ok {
		return nil, nil, ab.Into[struct{}]()
	}
	if from, next, holds := base.From(pos, len(base.Base())+len(base.Inserted())); holds {
		return from, next, kvstage.Ready(struct{}{})
	}
	if w := t.scans[k]; w == nil || bytes.Compare(pos, w.Span().Start) < 0 {
		t.scans[k] = kvcache.NewWindow(keyspace.Span{Start: pos, End: base.Span().End})
		d.core.kv.WantLoose(t.scans[k].Span(), walkWindow)
	}
	w := t.scans[k]
	if _, ab, ok := d.core.kv.Load(w).Unwrap(); !ok {
		return nil, nil, ab.Into[struct{}]()
	}
	from, next, holds := w.From(pos, walkWindow)
	if !holds {
		t.scans[k] = nil
		return d.fromWindow(t, k, pos)
	}
	for _, e := range from {
		if !d.core.kv.Deletes(e.Key) {
			entries = append(entries, e)
		}
	}
	for _, ins := range base.Inserted() {
		if bytes.Compare(ins.Key, pos) >= 0 && (next == nil || bytes.Compare(ins.Key, next) < 0) {
			i, found := slices.BinarySearchFunc(entries, ins.Key, compareEntry)
			if found {
				entries[i] = ins
			} else {
				entries = slices.Insert(entries, i, ins)
			}
		}
	}
	return entries, next, kvstage.Ready(struct{}{})
}

// dueRef is an event in process that waits for its next delivery and is
// due: its band, its event ID, and its place.
type dueRef struct {
	band  consumerkey.ConsumerBand
	id    [16]byte
	place consumerkey.ConsumerQueuePos
}

// dueWaiting returns the due event of t, a tenant of c, that waits for a
// redelivery or is deferred, with the earliest place: the event of the next
// redelivery of the tenant. It reads the keys by state of all the waiting
// events of t that are due, which max_delivering_per_tenant or max_delivering
// bounds, and counts them in the keys of the decision: a decision that
// reaches its keys there visits no other tenant.
func (d *consumerDeliverer) dueWaiting(c *runConsumer, t *runCTenant) (dueRef, kvstage.Step[bool]) {
	var ref dueRef
	if t.stats.Waiting() == 0 || t.stats.WaitDueAt > d.core.now {
		return ref, kvstage.Ready(false)
	}
	found := false
	for _, b := range bands {
		for _, state := range waitingStates {
			if t.stats.Band(b).Of(state) == 0 {
				continue
			}
			k := stateKind(b, state)
			var pos []byte
			for done := false; !done; {
				entries, next, step := d.fromWindow(t, k, pos)
				if _, ab, ok := step.Unwrap(); !ok {
					return ref, ab.Into[bool]()
				}
				for _, e := range entries {
					_, _, _, _, due, _, err := consumerkey.DecodeConsumerStateDueKey(e.Key)
					if err != nil {
						return ref, kvstage.Fault[bool](err)
					}
					if due > d.core.now {
						done = true
						break
					}
					d.core.scanned++
					u, err := consumerkey.DecodeConsumerUnsettled(e.Value)
					if err != nil {
						return ref, kvstage.Fault[bool](fmt.Errorf("consumer %d: %w", c.id, err))
					}
					if !found || u.Place.Compare(ref.place) < 0 {
						ref, found = dueRef{band: b, id: u.EventID, place: u.Place}, true
					}
				}
				if next == nil {
					break
				}
				pos = next
			}
		}
	}
	return ref, kvstage.Ready(found)
}

// pickResult is what a visit of a tenant in a decision of the deliveries did.
type pickResult uint8

const (
	// picked delivered an event of the tenant.
	picked pickResult = iota + 1
	// blocked found events that wait, none of which can be delivered now.
	blocked
	// idle found nothing that waits.
	idle
	// paused reached maxScan before knowing whether an event after the held
	// prefix can be delivered.
	paused
)

// pick delivers at most one event of tenant of c, and none of a fenced
// tenant, whose events are blocked: the candidate with the
// earliest place among its due events that wait for a redelivery or are
// deferred and, when the tenant has room for one more event in process, its
// events that wait for a delivery in either band whose ordering key is free.
// startSkip and nextSkip are the cursors of the scan of those events
// (unlockedHead). The caller checked that c has room for one more delivery
// on the shard.
func (d *consumerDeliverer) pick(c *runConsumer, tenant keyspace.Tenant, startSkip []byte) (nextSkip []byte, step kvstage.Step[pickResult]) {
	if d.core.fence.fenced(tenant) {
		return startSkip, kvstage.Ready(blocked)
	}
	t, ab, ok := d.core.ctenant(c, tenant).Unwrap()
	if !ok {
		return nil, ab.Into[pickResult]()
	}
	if !t.has {
		return nil, kvstage.Ready(idle)
	}
	room := t.stats.InProcess() < c.def.inflightCap(t.tenant) || defectOn(defectIgnoresMaxInflight)
	due, dst := d.dueWaiting(c, t)
	hasDue, ab, ok := dst.Unwrap()
	if !ok {
		return nil, ab.Into[pickResult]()
	}
	if hasDue && !room && defectOn(defectCapBlocksRedelivery) {
		hasDue = false
	}
	nextSkip = startSkip
	if room && t.stats.PendingCount() > 0 {
		var bound *consumerkey.ConsumerQueuePos
		if hasDue {
			bound = &due.place
		}
		b, head, skip, sst := d.unlockedHead(c, t, startSkip, bound)
		sres, ab, ok := sst.Unwrap()
		if !ok {
			return nil, ab.Into[pickResult]()
		}
		nextSkip = skip
		switch sres {
		case scanPaused:
			return skip, kvstage.Ready(paused)
		case scanFound:
			if _, ab, ok := d.deliverPending(c, t, b, head).Unwrap(); !ok {
				return nil, ab.Into[pickResult]()
			}
			nextSkip = append(skip, 0)
			if t.stats.PendingCount() == 0 {
				nextSkip = nil
			}
			return nextSkip, kvstage.Ready(picked)
		case scanNone:
		}
	}
	switch {
	case hasDue:
		fv, ab, ok := d.core.activeIn(c, t, due.band, due.id).Unwrap()
		if !ok {
			return nil, ab.Into[pickResult]()
		}
		f, found := fv.Get()
		if !found || !waiting(f) {
			return nil, kvstage.Fault[pickResult](fmt.Errorf("consumer %d has a due waiting event with no waiting record", c.id))
		}
		if _, ab, ok := d.redeliver(c, t, due.band, due.id, f).Unwrap(); !ok {
			return nil, ab.Into[pickResult]()
		}
		return nextSkip, kvstage.Ready(picked)
	case t.stats.PendingCount() > 0:
		return nextSkip, kvstage.Ready(blocked)
	}
	return nil, kvstage.Ready(idle)
}

// dueTenants returns the tenant parts of c whose waiting events are due at
// the leader time, from the keys of the earliest waiting events, in the
// order of those keys, at most limit of them. more is true when more such
// tenants can be after them.
func (d *consumerDeliverer) dueTenants(c *runConsumer, limit int) (parts []string, more bool, step kvstage.Step[struct{}]) {
	d.core.kv.WantLoose(c.delivery.waitDue.Span(), limit+1)
	if _, ab, ok := d.core.kv.Load(c.delivery.waitDue).Unwrap(); !ok {
		return nil, false, ab.Into[struct{}]()
	}
	entries := c.delivery.waitDue.Peek(limit + 1)
	for i, e := range entries {
		_, at, tenant, err := consumerkey.DecodeConsumerWaitDueKey(e.Key)
		if err != nil {
			return nil, false, kvstage.Fault[struct{}](err)
		}
		if at > d.core.now {
			return parts, false, kvstage.Ready(struct{}{})
		}
		if i == limit {
			return parts, true, kvstage.Ready(struct{}{})
		}
		part, err := streamkey.EncodeStreamTenantPart(tenant)
		if err != nil {
			return nil, false, kvstage.Fault[struct{}](err)
		}
		parts = append(parts, string(part))
	}
	return parts, !c.delivery.waitDue.Complete() && len(entries) > 0, kvstage.Ready(struct{}{})
}

// deliver makes the deliveries of op. For a paused Consumer, it only
// expires the deliveries whose ack_wait passed, and makes no delivery.
func (d *consumerDeliverer) deliver(op commitrequest.ConsumerDeliver) kvstage.Step[struct{}] {
	c, step := d.core.consumerOf(op.Consumer, op.Stream)
	found, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if !found || c.sched.dropFence.Active() || !c.metaHas || !c.meta.BackfillDone {
		return kvstage.Ready(struct{}{})
	}
	if d.core.set.BackgroundPaused() && !defectOn(defectBackgroundPausedIgnored) {
		return kvstage.Ready(struct{}{})
	}
	s := c.sched
	if !s.loaded {
		return d.core.walkConsumer(c)
	}
	d.core.cons.classify(s, d.core.monoCheck)
	if len(s.expired) > 0 {
		if expiryHeld() {
			return kvstage.Ready(struct{}{})
		}
		d.core.setMore(true)
		return d.settle.expireDeliveries(c, maxConsumerChanges)
	}
	if c.def.Paused && !defectOn(defectDeliversWhilePaused) {
		return kvstage.Ready(struct{}{})
	}
	if c.meta.ShardDeliveringCount >= d.core.cons.maxShardInflight {
		return kvstage.Ready(struct{}{})
	}
	limit := min(max(op.Max, 1), commitrequest.MaxDeliveredEvents)
	switch {
	case op.Tenant.HasTenant():
		return d.deliverTenant(c, op.Tenant, limit)
	case s.overflow:
		return d.deliverWalking(c, limit)
	default:
		return d.deliverRing(c, limit)
	}
}

// deliverTenant makes the deliveries of c to tenant alone, at most limit:
// the turn of the other tenants does not move.
func (d *consumerDeliverer) deliverTenant(c *runConsumer, tenant keyspace.Tenant, limit int) kvstage.Step[struct{}] {
	part, err := streamkey.EncodeStreamTenantPart(tenant)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	p := string(part)
	if _, ab, ok := d.prefetchTenantAt(c, p, tenant, c.skipOf(p)).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	plan := &ringPlan{}
	for len(d.deliveries) < limit && c.meta.ShardDeliveringCount < d.core.cons.maxShardInflight {
		if d.core.scanned >= d.core.cons.maxScan {
			d.core.setMore(true)
			break
		}
		nextSkip, step := d.pick(c, tenant, c.skipOf(p))
		res, ab, ok := step.Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		c.delivery.skips[p] = nextSkip
		if res == paused {
			d.core.setMore(true)
			break
		}
		if res != picked {
			break
		}
	}
	if len(d.deliveries) == limit && c.meta.ShardDeliveringCount < d.core.cons.maxShardInflight {
		d.core.setMore(true)
	}
	c.delivery.plan = plan
	return kvstage.Ready(struct{}{})
}

// visit is a tenant that a decision of the deliveries visits: a member of
// the ring, or a tenant with due waiting events, which st is nil for when
// it is no member.
type visit struct {
	part string
	st   *schedTenant
}

// deliverRing makes the deliveries of c, at most limit, from its key-ordered
// ring of active tenants and its tenants with due waiting events: one event
// of each in cyclic key order from cursor. A member with events that wait
// and none that a delivery can take parks. When the decision holds every
// such tenant, a tenant that delivered takes another turn after the rest.
// The keys of the tenants with due waiting events are in the order of their
// times, not of the turn: when one read of them does not hold them all, the
// decision walks the tenants in KV instead (deliverWalking), so that each
// tenant comes in turn.
func (d *consumerDeliverer) deliverRing(c *runConsumer, limit int) kvstage.Step[struct{}] {
	s := c.sched
	shardCap := d.core.cons.maxShardInflight
	visitCap := d.core.cons.maxVisits
	dueParts, dueMore, step := d.dueTenants(c, walkWindow)
	if _, ab, ok := step.Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if dueMore {
		return d.deliverWalking(c, limit)
	}
	turn := ringTurn(c.id, s.cursor)
	members := s.ring.CollectFrom(turn, limit+visitCap)
	var q []visit
	seen := map[string]bool{}
	for _, st := range members {
		q = append(q, visit{part: st.part, st: st})
		seen[st.part] = true
	}
	for _, part := range dueParts {
		if !seen[part] {
			q = append(q, visit{part: part, st: s.members[part]})
			seen[part] = true
		}
	}
	slices.SortStableFunc(q, func(a, b visit) int {
		ka, kb := a.part >= turn, b.part >= turn
		switch {
		case ka != kb && ka:
			return -1
		case ka != kb:
			return 1
		case a.part < b.part:
			return -1
		case a.part > b.part:
			return 1
		}
		return 0
	})
	whole := len(members) == s.ring.Len()
	if len(q) == 0 {
		return kvstage.Ready(struct{}{})
	}
	if _, ab, ok := d.prefetchVisits(c, q[:min(len(q), limit)]).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	plan := &ringPlan{}
	nextCursor := opt.None[[]byte]()
	visits := 0
	for i := 0; i < len(q) && len(d.deliveries) < limit; i++ {
		if c.meta.ShardDeliveringCount >= shardCap {
			break
		}
		v := q[i]
		if visits++; visits > visitCap || d.core.scanned >= d.core.cons.maxScan {
			nextCursor = opt.Some(tenantStartCursor(c.id, v.part))
			d.core.setMore(true)
			break
		}
		tenant, err := streamkey.DecodeStreamTenantPart([]byte(v.part))
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		nextSkip, step := d.pick(c, tenant, c.skipOf(v.part))
		res, ab, ok := step.Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		c.delivery.skips[v.part] = nextSkip
		if res == paused {
			nextCursor = opt.Some(nextSkip)
			d.core.setMore(true)
			break
		}
		if res == picked && defectOn(defectStarvesTenants) {
			i--
			continue
		}
		nextCursor = opt.Some(tenantAfterCursor(c.id, v.part))
		switch {
		case res == blocked && v.st != nil:
			plan.parked = append(plan.parked, v.st)
		case res == picked && whole:
			q = append(q, v)
		}
	}
	if len(d.deliveries) == limit && c.meta.ShardDeliveringCount < shardCap {
		d.core.setMore(true)
	}
	plan.cursor = nextCursor
	c.delivery.plan = plan
	return kvstage.Ready(struct{}{})
}

// deliverWalking makes the deliveries of c, at most limit, when its scheduler
// is over the member budget, or when deliverRing does not hold the tenants
// with due waiting events: it walks the tenants of c in KV in key order
// from cursor, at most once round, and delivers one event of each. When a
// tenant's held-run scan reaches maxScan, cursor stays at that 0x02 pending
// key so the next decision resumes there. Zero-delivery walks answer
// More=false once an unbroken sweep with no state change and no newly due
// timer covers the whole key range of c, unless a waiting event of a tenant
// is due.
func (d *consumerDeliverer) deliverWalking(c *runConsumer, limit int) kvstage.Step[struct{}] {
	s := c.sched
	group := consumerkey.ConsumerStateGroupSpan(c.id)
	from := s.cursor
	if len(from) == 0 {
		from = group.Start
	}
	roundStart := from
	midTenant, midPart, isMid := pendingCursor(c.id, from)
	if isMid {
		roundStart = tenantStartCursor(c.id, midPart)
	}
	idle, idleWrapped := from, false
	if orig, ok := s.idle.Get(); ok {
		idle, idleWrapped = orig.key, orig.wrapped
	}
	shardCap := d.core.cons.maxShardInflight
	pos, wrapped, busy, round := from, false, false, false
	if isMid {
		if _, ab, ok := d.prefetchTenantAt(c, midPart, midTenant, pos).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		nextSkip, step := d.pick(c, midTenant, pos)
		res, ab, ok := step.Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		c.delivery.skips[midPart] = nextSkip
		if res == paused {
			pos, busy = nextSkip, true
			d.core.setMore(true)
		} else {
			pos = tenantAfterCursor(c.id, midPart)
		}
		if idleWrapped && bytes.Compare(pos, idle) >= 0 {
			round = true
		}
	}
	for reads := 0; len(d.deliveries) < limit && !busy && !round && c.meta.ShardDeliveringCount < shardCap; reads++ {
		end := group.End
		if wrapped {
			end = roundStart
		}
		if bytes.Compare(pos, end) >= 0 {
			if wrapped {
				pos = roundStart
				if idleWrapped && bytes.Compare(pos, idle) >= 0 {
					round = true
				}
				break
			}
			if idleWrapped {
				pos, round = group.Start, true
				break
			}
			wrapped, idleWrapped, pos = true, true, group.Start
			if bytes.Compare(pos, idle) >= 0 {
				round = true
				break
			}
			continue
		}
		if reads == walkReads || d.core.scanned >= d.core.cons.maxScan {
			d.core.setMore(true)
			break
		}
		w := kvcache.NewWindow(keyspace.Span{Start: pos, End: end})
		d.core.kv.WantLoose(w.Span(), walkWindow)
		if _, ab, ok := d.core.kv.Load(w).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		entries, moreEntries := walkEntries(d.core.kv, w)
		next, tenants, err := walkStep(c.id, entries, pos, moreEntries)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if _, ab, ok := d.prefetchTenants(c, tenants).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		for _, wt := range tenants {
			if c.meta.ShardDeliveringCount >= shardCap || len(d.deliveries) == limit || d.core.scanned >= d.core.cons.maxScan {
				next = wt.start
				d.core.setMore(len(d.deliveries) == limit || d.core.scanned >= d.core.cons.maxScan)
				break
			}
			nextSkip, step := d.pick(c, wt.tenant, c.skipOf(wt.part))
			res, ab, ok := step.Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			d.core.scanned++
			c.delivery.skips[wt.part] = nextSkip
			if res == paused {
				next, busy = nextSkip, true
				d.core.setMore(true)
				break
			}
		}
		if c.meta.ShardDeliveringCount >= shardCap {
			pos = next
			break
		}
		if next == nil {
			if wrapped {
				pos = roundStart
				if idleWrapped && bytes.Compare(pos, idle) >= 0 {
					round = true
				}
				break
			}
			if idleWrapped {
				pos, round = group.Start, true
				break
			}
			wrapped, idleWrapped, next = true, true, group.Start
		}
		pos = next
		if idleWrapped && bytes.Compare(pos, idle) >= 0 {
			round = true
			break
		}
	}
	plan := &ringPlan{cursor: opt.Some(pos)}
	dueParts, _, step := d.dueTenants(c, 1)
	if _, ab, ok := step.Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	switch {
	case c.meta.ShardDeliveringCount >= shardCap:
		d.core.setMore(false)
	case len(d.deliveries) > 0 || len(dueParts) > 0:
		d.core.setMore(true)
	case round:
		d.core.setMore(false)
	default:
		d.core.setMore(true)
		plan.idle = opt.Some(idleOrigin{key: idle, wrapped: idleWrapped})
	}
	c.delivery.plan = plan
	return kvstage.Ready(struct{}{})
}

// walkEntries returns up to walkWindow live entries of w after applying any
// writes and range truncations that kv already recorded, and whether the span
// can hold further keys after them.
func walkEntries(kv *kvstage.Stage, w *kvcache.Window) (entries []commitrequest.KeyValue, more bool) {
	raw := w.Peek(walkWindow)
	more = !w.Complete() || len(raw) == walkWindow
	return kv.Overlay(w.Span(), raw, more), more
}

// prefetchTenants asks for the counts and the first pending events of each
// walked tenant of c all at once.
func (d *consumerDeliverer) prefetchTenants(c *runConsumer, tenants []stepTenant) kvstage.Step[struct{}] {
	var g kvstage.PreloadGather
	for _, wt := range tenants {
		if _, ok := c.byPart[wt.part]; ok {
			continue
		}
		key, err := consumerkey.ConsumerTenantStatsKey(c.id, wt.tenant)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if _, ab, ok := kvstage.Gather(&g, d.core.kv.Lookup(key)); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
		if wt.stats.InStream.PendingCount > 0 {
			if _, ab, ok := kvstage.Gather(&g, d.prefetchPending(c, wt.tenant, nil)); !ok && ab.IsFault() {
				return ab.Into[struct{}]()
			}
		}
	}
	return g.Done()
}

func (d *consumerDeliverer) prefetchTenantAt(c *runConsumer, part string, tenant keyspace.Tenant, skip []byte) kvstage.Step[struct{}] {
	var g kvstage.PreloadGather
	if _, ok := c.byPart[part]; !ok {
		key, err := consumerkey.ConsumerTenantStatsKey(c.id, tenant)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if _, ab, ok := kvstage.Gather(&g, d.core.kv.Lookup(key)); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
	}
	if _, ab, ok := kvstage.Gather(&g, d.prefetchPending(c, tenant, skip)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	return g.Done()
}

// prefetchVisits asks for the counts and the first pending events of each
// tenant of q all at once.
func (d *consumerDeliverer) prefetchVisits(c *runConsumer, q []visit) kvstage.Step[struct{}] {
	var g kvstage.PreloadGather
	for _, v := range q {
		if _, ok := c.byPart[v.part]; ok {
			continue
		}
		tenant, err := streamkey.DecodeStreamTenantPart([]byte(v.part))
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		key, err := consumerkey.ConsumerTenantStatsKey(c.id, tenant)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if _, ab, ok := kvstage.Gather(&g, d.core.kv.Lookup(key)); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
		if v.st != nil && v.st.lag {
			if _, ab, ok := kvstage.Gather(&g, d.prefetchPending(c, tenant, c.skipOf(v.part))); !ok && ab.IsFault() {
				return ab.Into[struct{}]()
			}
		}
	}
	return g.Done()
}

// prefetchPending asks for the first events that wait for a delivery in the
// band in the Stream of tenant of c, starting from skip when non-nil.
func (d *consumerDeliverer) prefetchPending(c *runConsumer, tenant keyspace.Tenant, skip []byte) kvstage.Step[struct{}] {
	span, err := consumerkey.ConsumerPendingSpan(c.id, tenant, consumerkey.BandInStream)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if len(skip) > 0 {
		span.Start = skip
		d.core.kv.WantLoose(span, walkWindow)
	}
	return d.core.kv.Load(kvcache.NewWindow(span))
}

// stepTenant is a tenant that a step of a walk over the state of a Consumer
// passed: its tenant part, its counts, and the first key of its keys and the
// key after them.
type stepTenant struct {
	part       string
	tenant     keyspace.Tenant
	stats      consumerkey.ConsumerTenantStats
	start, end []byte
}

// walkStep reads entries, the keys of the state of the Consumer id from pos
// on: it returns each tenant whose counts they hold, and the key of the walk
// after them, or nil when the keys end there. more is true when the keys of
// the state go on after entries. The first key of the state of a tenant is
// its counts, and the keys of the state of the shard are among the keys of
// no tenant, which come after the keys of every tenant.
func walkStep(id ids.ObjectID, entries []commitrequest.KeyValue, pos []byte, more bool) (next []byte, tenants []stepTenant, err error) {
	next = pos
	for _, e := range entries {
		if bytes.Compare(e.Key, next) < 0 {
			continue
		}
		_, tenant, rest, err := consumerkey.DecodeConsumerStatePrefix(e.Key)
		if err != nil {
			return nil, nil, fmt.Errorf("consumer %d: %w", id, err)
		}
		if len(rest) == 0 {
			return nil, nil, fmt.Errorf("consumer %d has a key of its state with no mark", id)
		}
		if tail := consumerkey.ConsumerShardTailSpan(id); tail.Contains(e.Key) {
			next = tail.End
			continue
		}
		if !tenant.HasTenant() && rest[0] == 0x00 {
			next = append(bytes.Clone(e.Key), 0)
			continue
		}
		if rest[0] != 0x01 {
			return nil, nil, fmt.Errorf("consumer %d has a tenant whose first key of its state is not its counts", id)
		}
		st, err := consumerkey.DecodeConsumerTenantStats(e.Value)
		if err != nil {
			return nil, nil, fmt.Errorf("consumer %d: %w", id, err)
		}
		part, err := streamkey.EncodeStreamTenantPart(tenant)
		if err != nil {
			return nil, nil, err
		}
		partStr := string(part)
		start, end := tenantStartCursor(id, partStr), tenantAfterCursor(id, partStr)
		tenants = append(tenants, stepTenant{part: partStr, tenant: tenant, stats: st, start: start, end: end})
		next = end
	}
	if !more {
		return nil, tenants, nil
	}
	return next, tenants, nil
}
