package adjudicator

import (
	"bytes"
	"fmt"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// consumerSeeker decides SEEK, initial Consumer backfill, and SEEK backfill
// steps during a run.
//
//exhaustruct:enforce
type consumerSeeker struct {
	core  *consumerDecider
	holds *consumerHolds
}

// takesVisible reports whether c takes for t, one of its tenants, the event
// ev that becomes visible (keyspace.ConsumerTenantStats.TakesVisible).
func (c *runConsumer) takesVisible(t *runCTenant, ev consumerkey.ConsumerEvent) bool {
	return c.def.IsQueue || t.stats.TakesVisible(c.meta, ev.Stamp, ev.VisibleAt, ev.Seq)
}

// seek moves the Consumer of op for its tenant to the place of op, as one
// SEEK CONSUMER does. A request of a SEEK of a Queue, which the Query
// Processor never builds, fails.
//
// The SEEK forgets the state of the tenant that it replaces (forget), and
// counts one more SEEK in the counts of the tenant, which the receipts name.
// It keeps its place in the counts: the visible_at or the sequence number
// below which no event that becomes visible later waits for a delivery, and
// the cursor of its backfill, which gives the visible events of the tenant
// from the place up to the events of the commit time, in the order of
// visible_at and seq, at most commitrequest.MaxSeekEvents of them in the
// entry of the SEEK. A ConsumerBackfill gives the rest, and an event that
// becomes visible before the cursor passes it waits for the backfill (see
// takesVisible). The key of the tenant among the tenants whose SEEK goes on
// stays while the backfill does.
func (s *consumerSeeker) seek(op commitrequest.ConsumerSeek) kvstage.Step[struct{}] {
	c, t, ab, ok := s.core.opTenant(op.Consumer, op.Stream, op.Tenant)
	if !ok {
		return ab.Into[struct{}]()
	}
	if c.def.IsQueue {
		return kvstage.Fault[struct{}](fmt.Errorf("a SEEK of the queue %d, which has no SEEK", c.id))
	}
	s.core.ensureMeta(c)
	was := t.stats.SeekBackfill.IsSome()
	if _, ab, ok := s.forget(c, t).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	st := &t.stats
	if !defectOn(defectSeekKeepsReceipts) {
		st.SeekEpoch++
	}
	st.SeekFloor, st.SeekFloorAt, st.SeekFloorSeq = consumerkey.SeekFloorNone, 0, 0
	backfill := consumerkey.ConsumerSeekBackfill{Stamp: math.MinInt64, At: math.MinInt64, Until: s.core.stamp}
	st.SeekBackfill = opt.Some(backfill)
	switch op.To {
	case commitrequest.SeekEarliest:
	case commitrequest.SeekLatest:
		st.SeekBackfill = opt.None[consumerkey.ConsumerSeekBackfill]()
	case commitrequest.SeekTime:
		st.SeekFloorAt = op.TimeMicros
		if op.TimeMicros <= s.core.now {
			st.SeekFloor = consumerkey.SeekFloorTimePast
		} else {
			st.SeekFloor = consumerkey.SeekFloorTime
		}
		backfill.Stamp = ids.Stamp(op.TimeMicros)
		st.SeekBackfill = opt.Some(backfill)
	case commitrequest.SeekSeq:
		st.SeekFloor, st.SeekFloorSeq = consumerkey.SeekFloorSeq, op.Seq
	}
	if st.SeekBackfill.IsSome() {
		done, ab, ok := s.seekFill(c, t, commitrequest.MaxSeekEvents()).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if done {
			endSeekBackfill(st)
		}
	}
	switch {
	case st.SeekBackfill.IsSome() && !was:
		key, err := consumerkey.ConsumerSeekKey(c.id, t.tenant)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		s.core.kv.PutConflict(key, []byte{}, false)
	case !st.SeekBackfill.IsSome() && was:
		if err := delSeekKey(s.core.kv, c, t); err != nil {
			return kvstage.Fault[struct{}](err)
		}
	}
	s.core.putMeta(c)
	s.core.putCStats(c, t)
	return kvstage.Ready(struct{}{})
}

// endSeekBackfill clears the cursor of the backfill of a SEEK in st.
func endSeekBackfill(st *consumerkey.ConsumerTenantStats) {
	st.SeekBackfill = opt.None[consumerkey.ConsumerSeekBackfill]()
}

// moveSeekCursor moves the cursor of the backfill of the SEEK of st to the
// place (stamp, at, seq).
func moveSeekCursor(st *consumerkey.ConsumerTenantStats, stamp ids.Stamp, at ids.EpochMicros, seq ids.StreamSeq) {
	b, _ := st.SeekBackfill.Get()
	b.Stamp, b.At, b.Seq = stamp, at, seq
	st.SeekBackfill = opt.Some(b)
}

// delSeekKey deletes the key of t, a tenant of c, among the tenants whose
// SEEK goes on.
func delSeekKey(kv *kvstage.Stage, c *runConsumer, t *runCTenant) error {
	key, err := consumerkey.ConsumerSeekKey(c.id, t.tenant)
	if err != nil {
		return err
	}
	kv.DelConflict(key)
	return nil
}

// forget deletes the state of c for t, one of its tenants, that a SEEK
// replaces, with one range (keyspace.ConsumerTransientSpan): the band in the
// Stream, with the events that wait for a delivery, the events in process
// and the ordering keys that they hold, the keys of the events that came
// back from the DLQ while the Stream has them, and the events that the last
// SEEK does not give. The receipts of those deliveries are no longer valid,
// and the events in process leave the counts of the shard, as the events
// that came back from the DLQ leave the bytes that the limits of the DLQ
// count. The DLQ and the
// band out of the Stream stay: their events keep their state, and their
// receipts stay valid. The key of t among the earliest waiting events moves
// to the earliest waiting event of the band out of the Stream.
func (s *consumerSeeker) forget(c *runConsumer, t *runCTenant) kvstage.Step[struct{}] {
	if defectOn(defectSeekKeepsReceipts) {
		return s.forgetQueue(c, t)
	}
	span, err := consumerkey.ConsumerTransientSpan(c.id, t.tenant)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	in := t.stats.InStream
	if c.meta.ShardDeliveringCount < in.DeliveringCount || c.meta.ShardInProcessCount < in.InProcess() {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has counts of a tenant that the counts of the shard do not hold", c.id))
	}
	if err := s.holds.subRedriven(c, t, t.stats.InStreamRedrivenBytes); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	c.meta.ShardDeliveringCount -= in.DeliveringCount
	c.meta.ShardInProcessCount -= in.InProcess()
	t.truncateBand(consumerkey.BandInStream)
	s.core.kv.ClearRange(span)
	wasWaiting := t.stats.Waiting() > 0
	t.stats.InStream = consumerkey.ConsumerBandCounts{}
	if wasWaiting {
		has := t.stats.Waiting() > 0
		at := ids.EpochMicros(0)
		if has {
			var ab kvstage.Abort
			var ok bool
			at, ab, ok = s.core.earliestWait(c, t).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
		}
		if err := s.core.moveWait(c, t, true, has, at); err != nil {
			return kvstage.Fault[struct{}](err)
		}
	}
	part := string(t.part)
	c.changes.forgotten[part], c.delivery.skips[part], c.changes.touched[part], c.delivery.notify = true, nil, true, true
	c.changes.timers = append(c.changes.timers, timerRemoveTenant{part: part, band: opt.Some(consumerkey.BandInStream)})
	return kvstage.Ready(struct{}{})
}

// seekFill gives t, a tenant of c, the next events of the backfill of its
// last SEEK, at most limit of them: the visible events of the tenant after
// the cursor of the backfill, up to the events whose visible_at is the
// commit time of the SEEK, that match the filter of c, are at the place of
// the SEEK or after it, are not in its DLQ, and did not leave its DLQ after
// the SEEK. It moves the cursor past the events that it read, and stops
// when it read maxScan keys in the run. The returned kvstage.Step[bool] is true when
// the backfill reached its end. The caller writes the counts of t.
func (s *consumerSeeker) seekFill(c *runConsumer, t *runCTenant, limit int) kvstage.Step[bool] {
	sid := c.def.Stream
	st, ab, ok := s.core.str.streamTenant(sid, t.tenant).Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	if !st.has || st.stats.VisibleCount == 0 {
		return kvstage.Ready(true)
	}
	added := 0
	for {
		backfill, _ := t.stats.SeekBackfill.Get()
		cursor, err := streamkey.StreamByVisibleAtKey(sid, t.tenant, backfill.Stamp, backfill.At, backfill.Seq)
		if err != nil {
			return kvstage.Fault[bool](err)
		}
		entries, next, step := s.visibleFrom(st, append(cursor, 0))
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[bool]()
		}
		type candidate struct {
			stamp ids.Stamp
			at    ids.EpochMicros
			seq   ids.StreamSeq
			take  bool
			ev    consumerkey.ConsumerEvent
			id    [16]byte
		}
		var cands []candidate
		end := next == nil
		var g kvstage.PreloadGather
		for _, e := range entries {
			if next != nil && bytes.Compare(e.Key, next) >= 0 {
				break
			}
			_, _, stamp, at, seq, err := streamkey.DecodeStreamByVisibleAtKey(e.Key)
			if err != nil {
				return kvstage.Fault[bool](err)
			}
			if stamp > backfill.Until {
				end = true
				break
			}
			x := candidate{stamp: stamp, at: at, seq: seq}
			v, err := streamkey.DecodeStreamByVisibleAtValue(e.Value)
			if err != nil {
				return kvstage.Fault[bool](fmt.Errorf("stream %d: %w", sid, err))
			}
			if t.stats.SeekBackfillTakes(at, seq) {
				if x.ev, err = consumerEvent(e.Key, v); err != nil {
					return kvstage.Fault[bool](err)
				}
				x.id = v.EventID
				dlq, err := consumerkey.ConsumerDLQByIDKey(c.id, t.tenant, v.EventID)
				if err != nil {
					return kvstage.Fault[bool](err)
				}
				skip, err := consumerkey.ConsumerSeekSkipKey(c.id, t.tenant, stamp, at, seq)
				if err != nil {
					return kvstage.Fault[bool](err)
				}
				inDLQ, ab, ok1 := kvstage.Gather(&g, s.core.kv.Lookup(dlq))
				if !ok1 && ab.IsFault() {
					return ab.Into[bool]()
				}
				skipped, ab, ok2 := kvstage.Gather(&g, s.core.kv.Lookup(skip))
				if !ok2 && ab.IsFault() {
					return ab.Into[bool]()
				}
				if ok1 && ok2 {
					x.take = (!inDLQ.IsSome() || defectOn(defectSeekRequeuesDLQ)) && !skipped.IsSome()
				}
				if defectOn(defectSeekKeepsReceipts) {
					held, ab, ok3 := kvstage.Gather(&g, s.keptInProcess(c, t, v.EventID))
					if !ok3 && ab.IsFault() {
						return ab.Into[bool]()
					}
					if ok3 {
						x.take = x.take && !held
					}
				}
			}
			cands = append(cands, x)
		}
		if _, ab, ok := g.Done().Unwrap(); !ok {
			return ab.Into[bool]()
		}
		for _, x := range cands {
			if s.core.scanned >= s.core.cons.maxScan || (x.take && added == limit) {
				return kvstage.Ready(false)
			}
			s.core.scanned++
			if x.take {
				if _, ab, ok := s.core.addPending(c, t, x.id, x.ev).Unwrap(); !ok {
					return ab.Into[bool]()
				}
				added++
			}
			moveSeekCursor(&t.stats, x.stamp, x.at, x.seq)
		}
		if end {
			return kvstage.Ready(true)
		}
		// The keys up to the last key that the window read are done, also
		// when the run deleted them.
		_, _, stamp, at, seq, err := streamkey.DecodeStreamByVisibleAtKey(next[:len(next)-1])
		if err != nil {
			return kvstage.Fault[bool](err)
		}
		moveSeekCursor(&t.stats, stamp, at, seq)
	}
}

func compareEntry(e commitrequest.KeyValue, key []byte) int { return bytes.Compare(e.Key, key) }

// visibleFrom returns the visible events of t, a tenant of a Stream, from
// the key pos of the index by visible_at, as the run changed them, and the
// key from which the events go on after them, or nil when they end there.
func (s *consumerSeeker) visibleFrom(t *runTenant, pos []byte) (entries []commitrequest.KeyValue, next []byte, step kvstage.Step[struct{}]) {
	if _, ab, ok := s.core.kv.Load(t.byVisible()).Unwrap(); !ok {
		return nil, nil, ab.Into[struct{}]()
	}
	if from, next, holds := t.byVisible().From(pos, len(t.byVisible().Base())+len(t.byVisible().Inserted())); holds {
		return from, next, kvstage.Ready(struct{}{})
	}
	w := kvcache.NewWindow(keyspace.Span{Start: pos, End: t.byVisible().Span().End})
	s.core.kv.WantLoose(w.Span(), walkWindow)
	if _, ab, ok := s.core.kv.Load(w).Unwrap(); !ok {
		return nil, nil, ab.Into[struct{}]()
	}
	from, next, holds := w.From(pos, walkWindow)
	if !holds {
		return nil, nil, kvstage.Fault[struct{}](fmt.Errorf("a window of the visible events from a key holds no key from it"))
	}
	for _, e := range from {
		if !s.core.kv.Deletes(e.Key) {
			entries = append(entries, e)
		}
	}
	for _, ins := range t.byVisible().Inserted() {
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

// seekBackfill takes a step of the backfills of the SEEKs of c: it gives the
// first tenant among the tenants whose SEEK goes on its next events, at
// most commitrequest.MaxBackfilledEvents of them, and ends the backfill of
// the tenant when it reaches its end: it deletes the key of the tenant
// among them, and the keys of the events that left the DLQ, which the
// backfill no longer reads. The run has More while a tenant had a backfill.
func (s *consumerSeeker) seekBackfill(c *runConsumer) kvstage.Step[struct{}] {
	w := kvcache.NewWindow(consumerkey.ConsumerSeekSpan(c.id))
	s.core.kv.WantLoose(w.Span(), 1)
	fkv, ab, ok := s.core.kv.First(w).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	kv, found := fkv.Get()
	if !found {
		return kvstage.Ready(struct{}{})
	}
	_, tenant, err := consumerkey.DecodeConsumerSeekKey(kv.Key)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	t, ab, ok := s.core.ctenant(c, tenant).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if !t.stats.SeekBackfill.IsSome() {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has a tenant among the tenants whose SEEK goes on, and its counts have no backfill", c.id))
	}
	s.core.setMore(true)
	done, ab, ok := s.seekFill(c, t, commitrequest.MaxBackfilledEvents()).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	// The cursor moved, or the backfill ended: events that waited after the
	// cursor can be delivered now.
	c.delivery.notify = true
	if done {
		skip, err := consumerkey.ConsumerSeekSkipSpan(c.id, t.tenant)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		s.core.kv.TruncateRange(skip)
		endSeekBackfill(&t.stats)
		s.core.kv.DelConflict(kv.Key)
	}
	s.core.putCStats(c, t)
	return kvstage.Ready(struct{}{})
}

// backfill takes a step of the backfill of the Consumer of op: it walks the
// tenants of the Stream in the order of their keys, and gives the Consumer
// each visible event that it takes and does not have yet: the events from
// its start_at. The Consumer delivers
// nothing before its backfill ends, so each event that it took still waits
// for a delivery, and a backfill that a new leader runs again from the start
// adds no event twice. A tenant that had a SEEK takes its events from the
// SEEK instead, so the backfill skips it. After that backfill ends, a step goes on with the
// backfills of the SEEKs (seekBackfill).
func (s *consumerSeeker) backfill(op commitrequest.ConsumerBackfill) kvstage.Step[struct{}] {
	c, step := s.core.consumerOf(op.Consumer, op.Stream)
	found, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if !found || c.sched.dropFence.Active() {
		return kvstage.Ready(struct{}{})
	}
	s.core.ensureMeta(c)
	if c.meta.BackfillDone {
		return s.seekBackfill(c)
	}
	group := streamkey.StreamEventGroupSpan(c.def.Stream)
	pos := c.sched.backfill
	if pos == nil {
		pos = group.Start
	}
	added, limit := 0, commitrequest.MaxBackfilledEvents()
	for {
		if added >= limit || s.core.scanned > s.core.cons.maxScan {
			c.backfill = opt.Some(backfillUpdate{next: pos})
			s.core.setMore(true)
			return kvstage.Ready(struct{}{})
		}
		w := kvcache.NewWindow(keyspace.Span{Start: pos, End: group.End})
		s.core.kv.WantLoose(w.Span(), 1)
		fkv, ab, ok := s.core.kv.First(w).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		kv, found := fkv.Get()
		if !found {
			break
		}
		_, tenant, _, err := streamkey.DecodeStreamEventPrefix(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		scope, err := streamkey.StreamEventSpan(c.def.Stream, tenant.Scope())
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		var initG kvstage.PreloadGather
		t, ab, ok := kvstage.Gather(&initG, s.core.str.streamTenant(c.def.Stream, tenant))
		if !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
		ct, ab, ok := kvstage.Gather(&initG, s.core.ctenant(c, tenant))
		if !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
		if _, ab, ok := initG.Done().Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		index := t.byVisible().Span()
		if bytes.Compare(pos, index.End) >= 0 || t.stats.VisibleCount == 0 || ct.stats.SeekEpoch > 0 {
			pos = scope.End
			continue
		}
		from := pos
		if bytes.Compare(from, index.Start) < 0 {
			from = index.Start
		}
		if c.def.Start == ConsumerStartTime {
			startKey, err := streamkey.StreamByVisibleAtKey(c.def.Stream, tenant, ids.Stamp(c.def.StartAtMicros), math.MinInt64, 0)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			if bytes.Compare(from, startKey) < 0 {
				from = startKey
			}
		}
		iw := kvcache.NewWindow(keyspace.Span{Start: from, End: index.End})
		s.core.kv.WantLoose(iw.Span(), streamWindow)
		if _, ab, ok := s.core.kv.Load(iw).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		entries := iw.Peek(streamWindow)
		n, next, step := s.backfillEntries(c, c.def.Stream, tenant, entries, limit-added)
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		added += n
		switch {
		case next != nil:
			pos = next
		case !iw.Complete() || len(entries) == streamWindow:
			pos = append(bytes.Clone(entries[len(entries)-1].Key), 0)
		default:
			pos = scope.End
		}
	}
	c.meta.BackfillDone = true
	s.core.putMeta(c)
	c.backfill = opt.Some(backfillUpdate{next: nil})
	c.delivery.notify = true
	w := kvcache.NewWindow(consumerkey.ConsumerSeekSpan(c.id))
	s.core.kv.WantLoose(w.Span(), 1)
	fkv, ab, ok := s.core.kv.First(w).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if fkv.IsSome() {
		s.core.setMore(true)
	}
	return kvstage.Ready(struct{}{})
}

// backfillEntries gives c the events of entries, keys of tenant of sid,
// in the index that the backfill of c reads, at most limit of them. It reads
// every key that it needs before it changes anything, so that a run that
// misses keys reads them all at once. next is the key at which the backfill
// stops within entries, or nil when it took them all.
func (s *consumerSeeker) backfillEntries(c *runConsumer, sid logentry.StreamID, tenant keyspace.Tenant, entries []commitrequest.KeyValue, limit int) (n int, next []byte, step kvstage.Step[struct{}]) {
	type candidate struct {
		ev consumerkey.ConsumerEvent
		id [16]byte
	}
	var cands []candidate
	var g kvstage.PreloadGather
	ct, ab, hasCT := kvstage.Gather(&g, s.core.ctenant(c, tenant))
	if !hasCT && ab.IsFault() {
		return 0, nil, ab.Into[struct{}]()
	}
	for _, e := range entries {
		s.core.scanned++
		_, _, _, visibleAt, _, err := streamkey.DecodeStreamByVisibleAtKey(e.Key)
		if err != nil {
			return 0, nil, kvstage.Fault[struct{}](err)
		}
		key, value := e.Key, e.Value
		v, err := streamkey.DecodeStreamByVisibleAtValue(value)
		if err != nil {
			return 0, nil, kvstage.Fault[struct{}](err)
		}
		if !c.def.IsQueue && visibleAt < c.meta.StartVisibleAt {
			continue
		}
		ev, err := consumerEvent(key, v)
		if err != nil {
			return 0, nil, kvstage.Fault[struct{}](err)
		}
		pkey, err := consumerkey.ConsumerPendingKey(c.id, tenant, consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev), v.EventID)
		if err != nil {
			return 0, nil, kvstage.Fault[struct{}](err)
		}
		val, ab, ok := kvstage.Gather(&g, s.core.kv.Lookup(pkey))
		if !ok {
			if ab.IsFault() {
				return 0, nil, ab.Into[struct{}]()
			}
			continue
		}
		if !val.IsSome() {
			cands = append(cands, candidate{ev: ev, id: v.EventID})
		}
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return 0, nil, ab.Into[struct{}]()
	}
	for i, x := range cands {
		if i == limit {
			key, err := streamkey.StreamByVisibleAtKey(sid, tenant, x.ev.Stamp, x.ev.VisibleAt, x.ev.Seq)
			if err != nil {
				return 0, nil, kvstage.Fault[struct{}](err)
			}
			return i, key, kvstage.Ready(struct{}{})
		}
		if _, ab, ok := s.core.addPending(c, ct, x.id, x.ev).Unwrap(); !ok {
			return 0, nil, ab.Into[struct{}]()
		}
	}
	return len(cands), nil, kvstage.Ready(struct{}{})
}
