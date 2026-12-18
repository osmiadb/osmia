package adjudicator

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
)

// ringPlan is what a decision of the deliveries did to the scheduler: the
// new turn cursor, the members to park in ring mode, and the idle-round
// origin in walking mode.
type ringPlan struct {
	parked      []*schedTenant
	unparked    map[string]bool
	cursor      []byte
	hasCursor   bool
	idle        []byte
	idleWrapped bool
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
func (r *streamRun) redeliver(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, f consumerkey.ConsumerInflight) bool {
	old := f
	if f.State == consumerkey.StateRetryWaiting {
		f.DeliverCount++
	}
	f.State, f.DueAt, f.AckWaitMicros, f.DeliveredAt = consumerkey.StateDelivering, r.now.Add(c.def.AckWaitMicros), c.def.AckWaitMicros, r.now
	f.Token, f.ReceiptSeekEpoch = randomUint64(), t.stats.SeekEpoch
	if !r.putActive(c, t, b, id, f, &old) {
		return false
	}
	return r.delivered(c, t, id, f)
}

// deliverPending delivers the event of t, a tenant of c, that waits for a
// delivery in the band b with the key and the value of kv.
func (r *streamRun) deliverPending(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, kv commitrequest.KeyValue) bool {
	_, _, _, pos, id, err := consumerkey.DecodeConsumerPendingKey(kv.Key)
	if err != nil {
		r.err = err
		return false
	}
	p, err := consumerkey.DecodeConsumerPending(kv.Value)
	if err != nil {
		r.err = fmt.Errorf("consumer %d: %w", c.id, err)
		return false
	}
	f := consumerkey.ConsumerInflight{
		Event: p.Event, State: consumerkey.StateDelivering, DueAt: r.now.Add(c.def.AckWaitMicros), Place: pos,
		AckWaitMicros: c.def.AckWaitMicros, DeliveredAt: r.now, Token: randomUint64(), ReceiptSeekEpoch: t.stats.SeekEpoch,
		DeliverCount: p.DeliverCount + 1, DeferCount: p.DeferCount, RedriveCount: p.RedriveCount, FromRedrive: p.FromRedrive, LastError: p.LastError,
	}
	if orderingKey, ok := f.Event.OrderingKey.Get(); ok {
		lock := r.lockOf(c, t, b, orderingKey)
		if lock == nil {
			return false
		}
		r.cput(lock, streamkey.EncodeStreamEventIDValue(id))
		t.stats.Band(b).BlockedKeyCount++
	}
	if !r.putActive(c, t, b, id, f, nil) || !r.removePending(c, t, b, kv.Key, pos.QueuedAt, p.Event, true) {
		return false
	}
	return r.delivered(c, t, id, f)
}

// delivered records the delivery of the event id of t, a tenant of c, with
// the record f, for the answer.
func (r *streamRun) delivered(c *runConsumer, t *runCTenant, id [16]byte, f consumerkey.ConsumerInflight) bool {
	receipt, err := streamkey.EncodeReceipt(streamkey.Receipt{
		Kind: streamkey.ReceiptDelivery, ObjectID: c.id, EventID: id, SeekEpoch: f.ReceiptSeekEpoch, Token: f.Token, Tenant: t.tenant,
	})
	if err != nil {
		r.err = err
		return false
	}
	ev := f.Event
	r.con.deliveries = append(r.con.deliveries, commitrequest.Delivery{
		Stream: c.s.id, Pos: ev.Pos, EventID: id, Tenant: t.tenant, Seq: ev.Seq, EmittedAt: ev.EmittedAt,
		OrderingKey:  ev.OrderingKey,
		DeliverCount: f.DeliverCount, DeferCount: f.DeferCount, RedriveCount: f.RedriveCount, AckWaitMicros: f.AckWaitMicros, Receipt: receipt,
	})
	c.counts.Delivered++
	return true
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
// read. has is false at the end of the range, or after the gate of s.
func (r *streamRun) scanHead(t *runCTenant, s *bandScan) (kv commitrequest.KeyValue, has, ok bool) {
	for s.unread() {
		pos := s.next
		if !s.loaded {
			pos = s.from
		}
		entries, next, ok := r.fromWindow(t, pendingWindow+int(s.band), pos)
		if !ok {
			return kv, false, false
		}
		s.entries, s.next, s.loaded = entries, next, true
	}
	if len(s.entries) == 0 {
		return kv, false, true
	}
	if e := s.entries[0]; s.gate == nil || bytes.Compare(e.Key, s.gate) <= 0 {
		return e, true, true
	}
	return kv, false, true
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
func (r *streamRun) unlockedHead(c *runConsumer, t *runCTenant, start []byte, bound *consumerkey.ConsumerQueuePos) (b consumerkey.ConsumerBand, kv commitrequest.KeyValue, nextSkip []byte, res scanResult, ok bool) {
	gate, err := seekGate(c, t)
	if err != nil {
		r.err = err
		return 0, kv, nil, 0, false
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
				return foundBand, *found, t.atBand(consumerkey.BandInStream, found.Key), scanFound, true
			}
			e, has, ok := r.scanHead(t, s)
			if !ok {
				return 0, kv, nil, 0, false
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
			r.err = fmt.Errorf("consumer %d: %w", c.id, err)
			return 0, kv, nil, 0, false
		}
		if bound != nil && place.Compare(*bound) > 0 {
			break
		}
		if read && r.con.scanned >= r.c.cons.maxScan {
			r.sched.More = true
			return 0, kv, skip, scanPaused, true
		}
		r.con.scanned++
		read = true
		cur.entries = cur.entries[1:]
		p, err := consumerkey.DecodeConsumerPending(head.Value)
		if err != nil {
			r.err = fmt.Errorf("consumer %d: %w", c.id, err)
			return 0, kv, nil, 0, false
		}
		orderingKey, hasKey := p.Event.OrderingKey.Get()
		free := !hasKey || defectOn(defectIgnoresOrderingKey)
		if !free {
			held, ok := r.locked(c, t, orderingKey)
			if !ok {
				return 0, kv, nil, 0, false
			}
			free = !held
		}
		switch {
		case free && newest:
			found, foundBand = &head, cur.band
		case free:
			return cur.band, head, t.atBand(consumerkey.BandInStream, head.Key), scanFound, true
		default:
			skip = append(t.atBand(consumerkey.BandInStream, head.Key), 0)
		}
	}
	if found != nil {
		return foundBand, *found, t.atBand(consumerkey.BandInStream, found.Key), scanFound, true
	}
	return 0, kv, skip, scanNone, true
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
	pos := consumerkey.ConsumerQueuePos{QueuedAt: backfill.At, EnqueueSeq: backfill.Seq}
	return consumerkey.ConsumerPendingKey(c.id, t.tenant, consumerkey.BandInStream, pos, [16]byte(bytes.Repeat([]byte{0xff}, 16)))
}

// fromWindow returns the keys of the range of the kind k of t from the key
// pos, or from the first for nil, as the run changed them, and the key from
// which the keys go on after them, or nil when they end there.
func (r *streamRun) fromWindow(t *runCTenant, k int, pos []byte) (entries []commitrequest.KeyValue, next []byte, ok bool) {
	base := t.window(k)
	if !r.kv.load(base) {
		return nil, nil, false
	}
	if from, next, holds := base.From(pos, len(base.Base())+len(base.Inserted())); holds {
		return from, next, true
	}
	if w := t.scans[k]; w == nil || bytes.Compare(pos, w.Span().Start) < 0 {
		t.scans[k] = kvcache.NewWindow(keyspace.Span{Start: pos, End: base.Span().End})
		r.kv.loads.wantLoose(t.scans[k].Span(), walkWindow)
	}
	w := t.scans[k]
	if !r.kv.load(w) {
		return nil, nil, false
	}
	from, next, holds := w.From(pos, walkWindow)
	if !holds {
		t.scans[k] = nil
		return r.fromWindow(t, k, pos)
	}
	for _, e := range from {
		if !r.kv.deletes(e.Key) {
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
	return entries, next, true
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
func (r *streamRun) dueWaiting(c *runConsumer, t *runCTenant) (ref dueRef, found, ok bool) {
	if t.stats.Waiting() == 0 || t.stats.WaitDueAt > r.now {
		return ref, false, true
	}
	for _, b := range bands {
		for _, state := range waitingStates {
			if t.stats.Band(b).Of(state) == 0 {
				continue
			}
			k := stateKind(b, state)
			var pos []byte
			for done := false; !done; {
				entries, next, ok := r.fromWindow(t, k, pos)
				if !ok {
					return ref, false, false
				}
				for _, e := range entries {
					_, _, _, _, due, _, err := consumerkey.DecodeConsumerStateDueKey(e.Key)
					if err != nil {
						r.err = err
						return ref, false, false
					}
					if due > r.now {
						done = true
						break
					}
					r.con.scanned++
					u, err := consumerkey.DecodeConsumerUnsettled(e.Value)
					if err != nil {
						r.err = fmt.Errorf("consumer %d: %w", c.id, err)
						return ref, false, false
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
	return ref, found, true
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
func (r *streamRun) pick(c *runConsumer, tenant keyspace.Tenant, startSkip []byte) (res pickResult, nextSkip []byte, ok bool) {
	if r.fenced(tenant) {
		return blocked, startSkip, true
	}
	t, ok := r.ctenant(c, tenant)
	if !ok {
		return 0, nil, false
	}
	if !t.has {
		return idle, nil, true
	}
	room := t.stats.InProcess() < c.def.inflightCap(t.tenant) || defectOn(defectIgnoresMaxInflight)
	due, hasDue, ok := r.dueWaiting(c, t)
	if !ok {
		return 0, nil, false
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
		b, head, skip, sres, ok := r.unlockedHead(c, t, startSkip, bound)
		if !ok {
			return 0, nil, false
		}
		nextSkip = skip
		switch sres {
		case scanPaused:
			return paused, skip, true
		case scanFound:
			if !r.deliverPending(c, t, b, head) {
				return 0, nil, false
			}
			nextSkip = append(skip, 0)
			if t.stats.PendingCount() == 0 {
				nextSkip = nil
			}
			return picked, nextSkip, true
		case scanNone:
		}
	}
	switch {
	case hasDue:
		f, found, ok := r.activeIn(c, t, due.band, due.id)
		if !ok {
			return 0, nil, false
		}
		if !found || !waiting(f) {
			r.err = fmt.Errorf("consumer %d has a due waiting event with no waiting record", c.id)
			return 0, nil, false
		}
		if !r.redeliver(c, t, due.band, due.id, f) {
			return 0, nil, false
		}
		return picked, nextSkip, true
	case t.stats.PendingCount() > 0:
		return blocked, nextSkip, true
	}
	return idle, nil, true
}

// dueTenants returns the tenant parts of c whose waiting events are due at
// the leader time, from the keys of the earliest waiting events, in the
// order of those keys, at most limit of them. more is true when more such
// tenants can be after them.
func (r *streamRun) dueTenants(c *runConsumer, limit int) (parts []string, more, ok bool) {
	r.kv.loads.wantLoose(c.waitDue.Span(), limit+1)
	if !r.kv.load(c.waitDue) {
		return nil, false, false
	}
	entries := c.waitDue.Peek(limit + 1)
	for i, e := range entries {
		_, at, tenant, err := consumerkey.DecodeConsumerWaitDueKey(e.Key)
		if err != nil {
			r.err = err
			return nil, false, false
		}
		if at > r.now {
			return parts, false, true
		}
		if i == limit {
			return parts, true, true
		}
		part, err := streamkey.EncodeStreamTenantPart(tenant)
		if err != nil {
			r.err = err
			return nil, false, false
		}
		parts = append(parts, string(part))
	}
	return parts, !c.waitDue.Complete() && len(entries) > 0, true
}

// deliver makes the deliveries of op. For a paused Consumer, it only
// expires the deliveries whose ack_wait passed, and makes no delivery.
func (r *streamRun) deliver(op commitrequest.ConsumerDeliver) {
	c, ok := r.consumerOf(op.Consumer, op.Stream)
	if !ok || c == nil || c.sched.dropping || !c.metaHas || !c.meta.BackfillDone {
		return
	}
	s := c.sched
	if !s.loaded {
		r.walkConsumer(c)
		return
	}
	r.c.cons.classify(s, r.now)
	if len(s.expired) > 0 {
		if expiryHeld() {
			return
		}
		r.sched.More = true
		r.expireDeliveries(c, maxConsumerChanges)
		return
	}
	if c.def.Paused && !defectOn(defectDeliversWhilePaused) {
		return
	}
	if c.meta.ShardDeliveringCount >= r.c.cons.maxShardInflight {
		return
	}
	limit := min(max(op.Max, 1), commitrequest.MaxDeliveredEvents)
	switch {
	case op.Tenant.HasTenant():
		r.deliverTenant(c, op.Tenant, limit)
	case s.overflow:
		r.deliverWalking(c, limit)
	default:
		r.deliverRing(c, limit)
	}
}

// deliverTenant makes the deliveries of c to tenant alone, at most limit:
// the turn of the other tenants does not move.
func (r *streamRun) deliverTenant(c *runConsumer, tenant keyspace.Tenant, limit int) {
	part, err := streamkey.EncodeStreamTenantPart(tenant)
	if err != nil {
		r.err = err
		return
	}
	p := string(part)
	if !r.prefetchTenantAt(c, p, tenant, c.skipOf(p)) {
		return
	}
	plan := &ringPlan{}
	for len(r.con.deliveries) < limit && c.meta.ShardDeliveringCount < r.c.cons.maxShardInflight {
		if r.con.scanned >= r.c.cons.maxScan {
			r.sched.More = true
			break
		}
		res, nextSkip, ok := r.pick(c, tenant, c.skipOf(p))
		if !ok {
			return
		}
		c.skips[p] = nextSkip
		if res == paused {
			r.sched.More = true
			break
		}
		if res != picked {
			break
		}
	}
	if len(r.con.deliveries) == limit && c.meta.ShardDeliveringCount < r.c.cons.maxShardInflight {
		r.sched.More = true
	}
	c.plan = plan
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
func (r *streamRun) deliverRing(c *runConsumer, limit int) {
	s := c.sched
	shardCap := r.c.cons.maxShardInflight
	visitCap := r.c.cons.maxVisits
	dueParts, dueMore, ok := r.dueTenants(c, walkWindow)
	if !ok {
		return
	}
	if dueMore {
		r.deliverWalking(c, limit)
		return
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
		return
	}
	if !r.prefetchVisits(c, q[:min(len(q), limit)]) {
		return
	}
	plan := &ringPlan{}
	nextCursor := s.cursor
	hasCursor := false
	visits := 0
	for i := 0; i < len(q) && len(r.con.deliveries) < limit; i++ {
		if c.meta.ShardDeliveringCount >= shardCap {
			break
		}
		v := q[i]
		if visits++; visits > visitCap || r.con.scanned >= r.c.cons.maxScan {
			nextCursor, hasCursor = tenantStartCursor(c.id, v.part), true
			r.sched.More = true
			break
		}
		tenant, err := streamkey.DecodeStreamTenantPart([]byte(v.part))
		if err != nil {
			r.err = err
			return
		}
		res, nextSkip, ok := r.pick(c, tenant, c.skipOf(v.part))
		if !ok {
			return
		}
		c.skips[v.part] = nextSkip
		if res == paused {
			nextCursor, hasCursor = nextSkip, true
			r.sched.More = true
			break
		}
		if res == picked && defectOn(defectStarvesTenants) {
			i--
			continue
		}
		nextCursor, hasCursor = tenantAfterCursor(c.id, v.part), true
		switch {
		case res == blocked && v.st != nil:
			plan.parked = append(plan.parked, v.st)
		case res == picked && whole:
			q = append(q, v)
		}
	}
	if len(r.con.deliveries) == limit && c.meta.ShardDeliveringCount < shardCap {
		r.sched.More = true
	}
	plan.cursor, plan.hasCursor = nextCursor, hasCursor
	c.plan = plan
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
func (r *streamRun) deliverWalking(c *runConsumer, limit int) {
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
	shardCap := r.c.cons.maxShardInflight
	pos, wrapped, busy, round := from, false, false, false
	if isMid {
		if !r.prefetchTenantAt(c, midPart, midTenant, pos) {
			return
		}
		res, nextSkip, ok := r.pick(c, midTenant, pos)
		if !ok {
			return
		}
		c.skips[midPart] = nextSkip
		if res == paused {
			pos, busy = nextSkip, true
			r.sched.More = true
		} else {
			pos = tenantAfterCursor(c.id, midPart)
		}
		if idleWrapped && bytes.Compare(pos, idle) >= 0 {
			round = true
		}
	}
	for reads := 0; len(r.con.deliveries) < limit && !busy && !round && c.meta.ShardDeliveringCount < shardCap; reads++ {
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
		if reads == walkReads || r.con.scanned >= r.c.cons.maxScan {
			r.sched.More = true
			break
		}
		w := kvcache.NewWindow(keyspace.Span{Start: pos, End: end})
		r.kv.loads.wantLoose(w.Span(), walkWindow)
		if !r.kv.load(w) {
			return
		}
		entries, moreEntries := r.walkEntries(w)
		next, tenants, err := walkStep(c.id, entries, pos, moreEntries)
		if err != nil {
			r.err = err
			return
		}
		if !r.prefetchTenants(c, tenants) {
			return
		}
		for _, wt := range tenants {
			if c.meta.ShardDeliveringCount >= shardCap || len(r.con.deliveries) == limit || r.con.scanned >= r.c.cons.maxScan {
				next = wt.start
				r.sched.More = len(r.con.deliveries) == limit || r.con.scanned >= r.c.cons.maxScan
				break
			}
			res, nextSkip, ok := r.pick(c, wt.tenant, c.skipOf(wt.part))
			if !ok {
				return
			}
			r.con.scanned++
			c.skips[wt.part] = nextSkip
			if res == paused {
				next, busy = nextSkip, true
				r.sched.More = true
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
	plan := &ringPlan{cursor: pos, hasCursor: true}
	dueParts, _, ok := r.dueTenants(c, 1)
	if !ok {
		return
	}
	switch {
	case c.meta.ShardDeliveringCount >= shardCap:
		r.sched.More = false
	case len(r.con.deliveries) > 0 || len(dueParts) > 0:
		r.sched.More = true
	case round:
		r.sched.More = false
	default:
		r.sched.More = true
		plan.idle, plan.idleWrapped = idle, idleWrapped
	}
	c.plan = plan
}

// walkEntries returns up to walkWindow live entries of w after applying any
// writes and range truncations that the current run already recorded, and
// whether the span can hold further keys after them.
func (r *streamRun) walkEntries(w *kvcache.Window) (entries []commitrequest.KeyValue, more bool) {
	raw := w.Peek(walkWindow)
	more = !w.Complete() || len(raw) == walkWindow
	return r.kv.overlay(w.Span(), raw, more), more
}

// prefetchTenants asks for the counts and the first pending events of each
// walked tenant of c all at once.
func (r *streamRun) prefetchTenants(c *runConsumer, tenants []stepTenant) bool {
	for _, wt := range tenants {
		if _, ok := c.byPart[wt.part]; ok {
			continue
		}
		key, err := consumerkey.ConsumerTenantStatsKey(c.id, wt.tenant)
		if err != nil {
			r.err = err
			return false
		}
		r.kv.lookup(key)
		if wt.stats.InStream.PendingCount > 0 && !r.prefetchPending(c, wt.tenant, nil) {
			return false
		}
	}
	return !r.kv.missing
}

func (r *streamRun) prefetchTenantAt(c *runConsumer, part string, tenant keyspace.Tenant, skip []byte) bool {
	if _, ok := c.byPart[part]; !ok {
		key, err := consumerkey.ConsumerTenantStatsKey(c.id, tenant)
		if err != nil {
			r.err = err
			return false
		}
		r.kv.lookup(key)
	}
	if !r.prefetchPending(c, tenant, skip) {
		return false
	}
	return !r.kv.missing
}

// prefetchVisits asks for the counts and the first pending events of each
// tenant of q all at once.
func (r *streamRun) prefetchVisits(c *runConsumer, q []visit) bool {
	for _, v := range q {
		if _, ok := c.byPart[v.part]; ok {
			continue
		}
		tenant, err := streamkey.DecodeStreamTenantPart([]byte(v.part))
		if err != nil {
			r.err = err
			return false
		}
		key, err := consumerkey.ConsumerTenantStatsKey(c.id, tenant)
		if err != nil {
			r.err = err
			return false
		}
		r.kv.lookup(key)
		if v.st != nil && v.st.lag && !r.prefetchPending(c, tenant, c.skipOf(v.part)) {
			return false
		}
	}
	return !r.kv.missing
}

// prefetchPending asks for the first events that wait for a delivery in the
// band in the Stream of tenant of c, starting from skip when non-nil.
func (r *streamRun) prefetchPending(c *runConsumer, tenant keyspace.Tenant, skip []byte) bool {
	span, err := consumerkey.ConsumerPendingSpan(c.id, tenant, consumerkey.BandInStream)
	if err != nil {
		r.err = err
		return false
	}
	if len(skip) > 0 {
		span.Start = skip
		r.kv.loads.wantLoose(span, walkWindow)
	}
	r.kv.load(kvcache.NewWindow(span))
	return true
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
func (r *streamRun) walkConsumer(c *runConsumer) {
	r.sched.More = true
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
			r.sched.More = true
			break
		}
		w := kvcache.NewWindow(keyspace.Span{Start: pos, End: group.End})
		r.kv.loads.wantLoose(w.Span(), walkWindow)
		if !r.kv.load(w) {
			return
		}
		entries := w.Peek(walkWindow)
		next, tenants, err := walkStep(c.id, entries, pos, !w.Complete() || len(entries) == walkWindow)
		if err != nil {
			r.err = err
			return
		}
		missing := false
		for _, wt := range tenants {
			obs := walkTenant{part: wt.part, lag: wt.stats.PendingCount() > 0}
			for _, b := range bands {
				delivering := wt.stats.Band(b).DeliveringCount
				if delivering == 0 {
					continue
				}
				span, err := consumerkey.ConsumerStateDueStateSpan(c.id, wt.tenant, b, consumerkey.StateDelivering)
				if err != nil {
					r.err = err
					return
				}
				iw := kvcache.NewWindow(span)
				n := int(min(delivering, MaxShardInflight)) + 1
				r.kv.loads.wantWindow(span, n)
				if !r.kv.load(iw) {
					missing = true
					continue
				}
				for _, e := range iw.Peek(n) {
					_, _, _, _, due, seq, err := consumerkey.DecodeConsumerStateDueKey(e.Key)
					if err != nil {
						r.err = err
						return
					}
					u, err := consumerkey.DecodeConsumerUnsettled(e.Value)
					if err != nil {
						r.err = fmt.Errorf("consumer %d: %w", c.id, err)
						return
					}
					obs.timers = append(obs.timers, &timer{id: u.EventID, part: wt.part, band: b, due: due, seq: seq, index: -1})
				}
			}
			res.tenants = append(res.tenants, obs)
		}
		if missing {
			r.kv.missing = true
			return
		}
		if next == nil {
			res.done = true
			break
		}
		pos = next
	}
	c.walk = res
}
