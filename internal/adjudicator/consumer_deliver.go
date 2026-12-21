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

// unparkInPlan prevents an earlier decision in the same run from parking
// part after a subsequent operation in the run unblocked it.
func (c *runConsumer) unparkInPlan(part string) {
	if c.plan == nil {
		return
	}
	if c.plan.unparked == nil {
		c.plan.unparked = map[string]bool{}
	}
	c.plan.unparked[part] = true
}

// redeliver delivers again the event id of t, a tenant of c, whose record f
// in the band b waits for a redelivery or is deferred, and is due. A
// redelivery counts in the deliveries of the event, and the delivery after
// a DEFER does not.
func (r *consumerDecider) redeliver(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, f consumerkey.ConsumerInflight) kvstage.Step[struct{}] {
	old := f
	if f.State == consumerkey.StateRetryWaiting {
		f.DeliverCount++
	}
	f.State, f.DueAt, f.AckWaitMicros, f.DeliveredAt = consumerkey.StateDelivering, r.now.Add(c.def.AckWaitMicros), c.def.AckWaitMicros, r.now
	f.Token, f.ReceiptSeekEpoch = randomUint64(), t.stats.SeekEpoch
	if _, ab, ok := r.putActive(c, t, b, id, f, &old).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if err := r.delivered(c, t, id, f); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

// deliverPending delivers the event of t, a tenant of c, that waits for a
// delivery in the band b with the key and the value of kv.
func (r *consumerDecider) deliverPending(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, kv commitrequest.KeyValue) kvstage.Step[struct{}] {
	_, _, _, pos, id, err := consumerkey.DecodeConsumerPendingKey(kv.Key)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	p, err := consumerkey.DecodeConsumerPending(kv.Value)
	if err != nil {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d: %w", c.id, err))
	}
	f := consumerkey.ConsumerInflight{
		Event: p.Event, State: consumerkey.StateDelivering, DueAt: r.now.Add(c.def.AckWaitMicros), Place: pos,
		AckWaitMicros: c.def.AckWaitMicros, DeliveredAt: r.now, Token: randomUint64(), ReceiptSeekEpoch: t.stats.SeekEpoch,
		DeliverCount: p.DeliverCount + 1, DeferCount: p.DeferCount, RedriveCount: p.RedriveCount, FromRedrive: p.FromRedrive, LastError: p.LastError,
	}
	if orderingKey, ok := f.Event.OrderingKey.Get(); ok {
		lock, err := r.lockOf(c, t, b, orderingKey)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		r.cput(lock, streamkey.EncodeStreamEventIDValue(id))
		t.stats.Band(b).BlockedKeyCount++
	}
	if _, ab, ok := r.putActive(c, t, b, id, f, nil).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := r.removePending(c, t, b, kv.Key, pos.QueuedAt, p.Event, true).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if err := r.delivered(c, t, id, f); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

// delivered records the delivery of the event id of t, a tenant of c, with
// the record f, for the answer.
func (r *consumerDecider) delivered(c *runConsumer, t *runCTenant, id [16]byte, f consumerkey.ConsumerInflight) error {
	receipt, err := streamkey.EncodeReceipt(streamkey.Receipt{
		Kind: streamkey.ReceiptDelivery, ObjectID: c.id, EventID: id, SeekEpoch: f.ReceiptSeekEpoch, Token: streamkey.NewReceiptToken(f.Token), Tenant: t.tenant,
	})
	if err != nil {
		return err
	}
	ev := f.Event
	r.deliveries = append(r.deliveries, commitrequest.Delivery{
		Stream: c.stream, Pos: uint64(ev.Pos), EventID: id, Tenant: t.tenant, Seq: uint64(ev.Seq), EmittedAt: ev.EmittedAt,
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
	if skip, ok := c.skips[part]; ok {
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
func (r *consumerDecider) scanHead(t *runCTenant, s *bandScan) (commitrequest.KeyValue, kvstage.Step[bool]) {
	var kv commitrequest.KeyValue
	for s.unread() {
		pos := s.next
		if !s.loaded {
			pos = s.from
		}
		entries, next, step := r.fromWindow(t, pendingWindow+int(s.band), pos)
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

// unlockedHead returns the event of t, a tenant of c, with the earliest
// place among its events that wait for a delivery in either band and whose
// ordering key no event in process holds, with its band. It scans the two
// bands together in the order of the places, from the place of start, and
// stops at the first event with a later place than bound when bound is not
// nil. While the SEEK of t gives events in later entries, an event of
// either band after the place of the cursor of its backfill waits for them:
// the scan of each band stops there (seekGate), so that its cursor never
// passes an event that waits. nextSkip is the cursor of the
// scan, a key of the band in the Stream: every event of either band whose
// place is before it has an ordering key that an event in process holds. A
// scan that reached the keys of the decision pauses once it read one key,
// so that each decision moves the cursor.
func (r *consumerDecider) unlockedHead(c *runConsumer, t *runCTenant, start []byte, bound *consumerkey.ConsumerQueuePos) (b consumerkey.ConsumerBand, kv commitrequest.KeyValue, nextSkip []byte, step kvstage.Step[scanResult]) {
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
			e, st := r.scanHead(t, s)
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
		if read && r.scanned >= r.cons.maxScan {
			r.setMore(true)
			return 0, kv, skip, kvstage.Ready(scanPaused)
		}
		r.scanned++
		read = true
		cur.entries = cur.entries[1:]
		p, err := consumerkey.DecodeConsumerPending(head.Value)
		if err != nil {
			return 0, kv, nil, kvstage.Fault[scanResult](fmt.Errorf("consumer %d: %w", c.id, err))
		}
		orderingKey, hasKey := p.Event.OrderingKey.Get()
		free := !hasKey || defectOn(defectIgnoresOrderingKey)
		if !free {
			held, ab, ok := r.locked(c, t, orderingKey).Unwrap()
			if !ok {
				return 0, kv, nil, ab.Into[scanResult]()
			}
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
	pos := consumerkey.ConsumerQueuePos{QueuedAt: backfill.At, EnqueueSeq: consumerkey.EnqueueSeq(backfill.Seq)}
	return consumerkey.ConsumerPendingKey(c.id, t.tenant, consumerkey.BandInStream, pos, [16]byte(bytes.Repeat([]byte{0xff}, 16)))
}

// fromWindow returns the keys of the range of the kind k of t from the key
// pos, or from the first for nil, as the run changed them, and the key from
// which the keys go on after them, or nil when they end there.
func (r *consumerDecider) fromWindow(t *runCTenant, k int, pos []byte) (entries []commitrequest.KeyValue, next []byte, step kvstage.Step[struct{}]) {
	base := t.window(k)
	if _, ab, ok := r.kv.Load(base).Unwrap(); !ok {
		return nil, nil, ab.Into[struct{}]()
	}
	if from, next, holds := base.From(pos, len(base.Base())+len(base.Inserted())); holds {
		return from, next, kvstage.Ready(struct{}{})
	}
	if w := t.scans[k]; w == nil || bytes.Compare(pos, w.Span().Start) < 0 {
		t.scans[k] = kvcache.NewWindow(keyspace.Span{Start: pos, End: base.Span().End})
		r.kv.WantLoose(t.scans[k].Span(), walkWindow)
	}
	w := t.scans[k]
	if _, ab, ok := r.kv.Load(w).Unwrap(); !ok {
		return nil, nil, ab.Into[struct{}]()
	}
	from, next, holds := w.From(pos, walkWindow)
	if !holds {
		t.scans[k] = nil
		return r.fromWindow(t, k, pos)
	}
	for _, e := range from {
		if !r.kv.Deletes(e.Key) {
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
// events of t that are due, which max_inflight_per_tenant or max_inflight
// bounds, and counts them in the keys of the decision: a decision that
// reaches its keys there visits no other tenant.
func (r *consumerDecider) dueWaiting(c *runConsumer, t *runCTenant) (dueRef, kvstage.Step[bool]) {
	var ref dueRef
	if t.stats.Waiting() == 0 || t.stats.WaitDueAt > r.now {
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
				entries, next, step := r.fromWindow(t, k, pos)
				if _, ab, ok := step.Unwrap(); !ok {
					return ref, ab.Into[bool]()
				}
				for _, e := range entries {
					_, _, _, _, due, _, err := consumerkey.DecodeConsumerStateDueKey(e.Key)
					if err != nil {
						return ref, kvstage.Fault[bool](err)
					}
					if due > r.now {
						done = true
						break
					}
					r.scanned++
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
func (r *consumerDecider) pick(c *runConsumer, tenant keyspace.Tenant, startSkip []byte) (nextSkip []byte, step kvstage.Step[pickResult]) {
	if r.fenced(tenant) {
		return startSkip, kvstage.Ready(blocked)
	}
	t, ab, ok := r.ctenant(c, tenant).Unwrap()
	if !ok {
		return nil, ab.Into[pickResult]()
	}
	if !t.has {
		return nil, kvstage.Ready(idle)
	}
	room := t.stats.InProcess() < c.def.inflightCap(t.tenant) || defectOn(defectIgnoresMaxInflight)
	due, dst := r.dueWaiting(c, t)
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
		b, head, skip, sst := r.unlockedHead(c, t, startSkip, bound)
		sres, ab, ok := sst.Unwrap()
		if !ok {
			return nil, ab.Into[pickResult]()
		}
		nextSkip = skip
		switch sres {
		case scanPaused:
			return skip, kvstage.Ready(paused)
		case scanFound:
			if _, ab, ok := r.deliverPending(c, t, b, head).Unwrap(); !ok {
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
		fv, ab, ok := r.activeIn(c, t, due.band, due.id).Unwrap()
		if !ok {
			return nil, ab.Into[pickResult]()
		}
		f, found := fv.Get()
		if !found || !waiting(f) {
			return nil, kvstage.Fault[pickResult](fmt.Errorf("consumer %d has a due waiting event with no waiting record", c.id))
		}
		if _, ab, ok := r.redeliver(c, t, due.band, due.id, f).Unwrap(); !ok {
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
func (r *consumerDecider) dueTenants(c *runConsumer, limit int) (parts []string, more bool, step kvstage.Step[struct{}]) {
	r.kv.WantLoose(c.waitDue.Span(), limit+1)
	if _, ab, ok := r.kv.Load(c.waitDue).Unwrap(); !ok {
		return nil, false, ab.Into[struct{}]()
	}
	entries := c.waitDue.Peek(limit + 1)
	for i, e := range entries {
		_, at, tenant, err := consumerkey.DecodeConsumerWaitDueKey(e.Key)
		if err != nil {
			return nil, false, kvstage.Fault[struct{}](err)
		}
		if at > r.now {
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
	return parts, !c.waitDue.Complete() && len(entries) > 0, kvstage.Ready(struct{}{})
}

// deliver makes the deliveries of op. For a paused Consumer, it only
// expires the deliveries whose ack_wait passed, and makes no delivery.
func (r *consumerDecider) deliver(op commitrequest.ConsumerDeliver) kvstage.Step[struct{}] {
	c, step := r.consumerOf(op.Consumer, op.Stream)
	found, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if !found || c.sched.dropping || !c.metaHas || !c.meta.BackfillDone {
		return kvstage.Ready(struct{}{})
	}
	s := c.sched
	if !s.loaded {
		return r.walkConsumer(c)
	}
	r.cons.classify(s, r.now)
	if len(s.expired) > 0 {
		if expiryHeld() {
			return kvstage.Ready(struct{}{})
		}
		r.setMore(true)
		return r.expireDeliveries(c, maxConsumerChanges)
	}
	if c.def.Paused && !defectOn(defectDeliversWhilePaused) {
		return kvstage.Ready(struct{}{})
	}
	if c.meta.ShardDeliveringCount >= r.cons.maxShardInflight {
		return kvstage.Ready(struct{}{})
	}
	limit := min(max(op.Max, 1), commitrequest.MaxDeliveredEvents)
	switch {
	case op.Tenant.HasTenant():
		return r.deliverTenant(c, op.Tenant, limit)
	case s.overflow:
		return r.deliverWalking(c, limit)
	default:
		return r.deliverRing(c, limit)
	}
}

// deliverTenant makes the deliveries of c to tenant alone, at most limit:
// the turn of the other tenants does not move.
func (r *consumerDecider) deliverTenant(c *runConsumer, tenant keyspace.Tenant, limit int) kvstage.Step[struct{}] {
	part, err := streamkey.EncodeStreamTenantPart(tenant)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	p := string(part)
	if _, ab, ok := r.prefetchTenantAt(c, p, tenant, c.skipOf(p)).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	plan := &ringPlan{}
	for len(r.deliveries) < limit && c.meta.ShardDeliveringCount < r.cons.maxShardInflight {
		if r.scanned >= r.cons.maxScan {
			r.setMore(true)
			break
		}
		nextSkip, step := r.pick(c, tenant, c.skipOf(p))
		res, ab, ok := step.Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		c.skips[p] = nextSkip
		if res == paused {
			r.setMore(true)
			break
		}
		if res != picked {
			break
		}
	}
	if len(r.deliveries) == limit && c.meta.ShardDeliveringCount < r.cons.maxShardInflight {
		r.setMore(true)
	}
	c.plan = plan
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
func (r *consumerDecider) deliverRing(c *runConsumer, limit int) kvstage.Step[struct{}] {
	s := c.sched
	shardCap := r.cons.maxShardInflight
	visitCap := r.cons.maxVisits
	dueParts, dueMore, step := r.dueTenants(c, walkWindow)
	if _, ab, ok := step.Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if dueMore {
		return r.deliverWalking(c, limit)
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
	if _, ab, ok := r.prefetchVisits(c, q[:min(len(q), limit)]).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	plan := &ringPlan{}
	nextCursor := opt.None[[]byte]()
	visits := 0
	for i := 0; i < len(q) && len(r.deliveries) < limit; i++ {
		if c.meta.ShardDeliveringCount >= shardCap {
			break
		}
		v := q[i]
		if visits++; visits > visitCap || r.scanned >= r.cons.maxScan {
			nextCursor = opt.Some(tenantStartCursor(c.id, v.part))
			r.setMore(true)
			break
		}
		tenant, err := streamkey.DecodeStreamTenantPart([]byte(v.part))
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		nextSkip, step := r.pick(c, tenant, c.skipOf(v.part))
		res, ab, ok := step.Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		c.skips[v.part] = nextSkip
		if res == paused {
			nextCursor = opt.Some(nextSkip)
			r.setMore(true)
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
	if len(r.deliveries) == limit && c.meta.ShardDeliveringCount < shardCap {
		r.setMore(true)
	}
	plan.cursor = nextCursor
	c.plan = plan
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
func (r *consumerDecider) deliverWalking(c *runConsumer, limit int) kvstage.Step[struct{}] {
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
	idle, idleWrapped := s.idle, s.idleWrapped
	if len(idle) == 0 {
		idle, idleWrapped = from, false
	}
	shardCap := r.cons.maxShardInflight
	pos, wrapped, busy, round := from, false, false, false
	if isMid {
		if _, ab, ok := r.prefetchTenantAt(c, midPart, midTenant, pos).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		nextSkip, step := r.pick(c, midTenant, pos)
		res, ab, ok := step.Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		c.skips[midPart] = nextSkip
		if res == paused {
			pos, busy = nextSkip, true
			r.setMore(true)
		} else {
			pos = tenantAfterCursor(c.id, midPart)
		}
		if idleWrapped && bytes.Compare(pos, idle) >= 0 {
			round = true
		}
	}
	for reads := 0; len(r.deliveries) < limit && !busy && !round && c.meta.ShardDeliveringCount < shardCap; reads++ {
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
		if reads == walkReads || r.scanned >= r.cons.maxScan {
			r.setMore(true)
			break
		}
		w := kvcache.NewWindow(keyspace.Span{Start: pos, End: end})
		r.kv.WantLoose(w.Span(), walkWindow)
		if _, ab, ok := r.kv.Load(w).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		entries, moreEntries := r.walkEntries(w)
		next, tenants, err := walkStep(c.id, entries, pos, moreEntries)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if _, ab, ok := r.prefetchTenants(c, tenants).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		for _, wt := range tenants {
			if c.meta.ShardDeliveringCount >= shardCap || len(r.deliveries) == limit || r.scanned >= r.cons.maxScan {
				next = wt.start
				r.setMore(len(r.deliveries) == limit || r.scanned >= r.cons.maxScan)
				break
			}
			nextSkip, step := r.pick(c, wt.tenant, c.skipOf(wt.part))
			res, ab, ok := step.Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			r.scanned++
			c.skips[wt.part] = nextSkip
			if res == paused {
				next, busy = nextSkip, true
				r.setMore(true)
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
	dueParts, _, step := r.dueTenants(c, 1)
	if _, ab, ok := step.Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	switch {
	case c.meta.ShardDeliveringCount >= shardCap:
		r.setMore(false)
	case len(r.deliveries) > 0 || len(dueParts) > 0:
		r.setMore(true)
	case round:
		r.setMore(false)
	default:
		r.setMore(true)
		if len(idle) > 0 {
			plan.idle = opt.Some(idleOrigin{key: idle, wrapped: idleWrapped})
		}
	}
	c.plan = plan
	return kvstage.Ready(struct{}{})
}

// walkEntries returns up to walkWindow live entries of w after applying any
// writes and range truncations that the current run already recorded, and
// whether the span can hold further keys after them.
func (r *consumerDecider) walkEntries(w *kvcache.Window) (entries []commitrequest.KeyValue, more bool) {
	raw := w.Peek(walkWindow)
	more = !w.Complete() || len(raw) == walkWindow
	return r.kv.Overlay(w.Span(), raw, more), more
}

// prefetchTenants asks for the counts and the first pending events of each
// walked tenant of c all at once.
func (r *consumerDecider) prefetchTenants(c *runConsumer, tenants []stepTenant) kvstage.Step[struct{}] {
	var g kvstage.PreloadGather
	for _, wt := range tenants {
		if _, ok := c.byPart[wt.part]; ok {
			continue
		}
		key, err := consumerkey.ConsumerTenantStatsKey(c.id, wt.tenant)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if _, ab, ok := kvstage.Gather(&g, r.kv.Lookup(key)); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
		if wt.stats.InStream.PendingCount > 0 {
			if _, ab, ok := kvstage.Gather(&g, r.prefetchPending(c, wt.tenant, nil)); !ok && ab.IsFault() {
				return ab.Into[struct{}]()
			}
		}
	}
	return g.Done()
}

func (r *consumerDecider) prefetchTenantAt(c *runConsumer, part string, tenant keyspace.Tenant, skip []byte) kvstage.Step[struct{}] {
	var g kvstage.PreloadGather
	if _, ok := c.byPart[part]; !ok {
		key, err := consumerkey.ConsumerTenantStatsKey(c.id, tenant)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if _, ab, ok := kvstage.Gather(&g, r.kv.Lookup(key)); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
	}
	if _, ab, ok := kvstage.Gather(&g, r.prefetchPending(c, tenant, skip)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	return g.Done()
}

// prefetchVisits asks for the counts and the first pending events of each
// tenant of q all at once.
func (r *consumerDecider) prefetchVisits(c *runConsumer, q []visit) kvstage.Step[struct{}] {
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
		if _, ab, ok := kvstage.Gather(&g, r.kv.Lookup(key)); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
		if v.st != nil && v.st.lag {
			if _, ab, ok := kvstage.Gather(&g, r.prefetchPending(c, tenant, c.skipOf(v.part))); !ok && ab.IsFault() {
				return ab.Into[struct{}]()
			}
		}
	}
	return g.Done()
}

// prefetchPending asks for the first events that wait for a delivery in the
// band in the Stream of tenant of c, starting from skip when non-nil.
func (r *consumerDecider) prefetchPending(c *runConsumer, tenant keyspace.Tenant, skip []byte) kvstage.Step[struct{}] {
	span, err := consumerkey.ConsumerPendingSpan(c.id, tenant, consumerkey.BandInStream)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if len(skip) > 0 {
		span.Start = skip
		r.kv.WantLoose(span, walkWindow)
	}
	return r.kv.Load(kvcache.NewWindow(span))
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

// walkConsumer takes a step of the walk over the tenants of c, which loads
// its scheduler: it reads the counts of the tenants and the deadlines of
// their deliveries, by state in each band. The run applies the step after
// it ends, so More is true: the next run of the operation goes on with the
// walk, or with the operation on the loaded scheduler.
func (r *consumerDecider) walkConsumer(c *runConsumer) kvstage.Step[struct{}] {
	r.setMore(true)
	s := c.sched
	group := consumerkey.ConsumerStateGroupSpan(c.id)
	pos := s.walk
	if pos == nil {
		pos = group.Start
	}
	res := &walkResult{}
	for reads := 0; ; reads++ {
		if reads == walkReads {
			res.next = pos
			r.setMore(true)
			break
		}
		w := kvcache.NewWindow(keyspace.Span{Start: pos, End: group.End})
		r.kv.WantLoose(w.Span(), walkWindow)
		if _, ab, ok := r.kv.Load(w).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		entries := w.Peek(walkWindow)
		next, tenants, err := walkStep(c.id, entries, pos, !w.Complete() || len(entries) == walkWindow)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		var g kvstage.PreloadGather
		for _, wt := range tenants {
			obs := walkTenant{part: wt.part, lag: wt.stats.PendingCount() > 0}
			for _, b := range bands {
				delivering := wt.stats.Band(b).DeliveringCount
				if delivering == 0 {
					continue
				}
				span, err := consumerkey.ConsumerStateDueStateSpan(c.id, wt.tenant, b, consumerkey.StateDelivering)
				if err != nil {
					return kvstage.Fault[struct{}](err)
				}
				iw := kvcache.NewWindow(span)
				n := int(min(delivering, MaxShardInflight)) + 1
				r.kv.WantWindow(span, n)
				if _, ab, ok := kvstage.Gather(&g, r.kv.Load(iw)); !ok {
					if ab.IsFault() {
						return ab.Into[struct{}]()
					}
					continue
				}
				for _, e := range iw.Peek(n) {
					_, _, _, _, due, seq, err := consumerkey.DecodeConsumerStateDueKey(e.Key)
					if err != nil {
						return kvstage.Fault[struct{}](err)
					}
					u, err := consumerkey.DecodeConsumerUnsettled(e.Value)
					if err != nil {
						return kvstage.Fault[struct{}](fmt.Errorf("consumer %d: %w", c.id, err))
					}
					obs.timers = append(obs.timers, &timer{id: u.EventID, part: wt.part, band: b, due: due, seq: seq, index: -1})
				}
			}
			res.tenants = append(res.tenants, obs)
		}
		if _, ab, ok := g.Done().Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if next == nil {
			res.done = true
			break
		}
		pos = next
	}
	c.walk = res
	return kvstage.Ready(struct{}{})
}
