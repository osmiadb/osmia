package adjudicator

import (
	"bytes"
	"fmt"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
)

// seekAhead reports whether the last SEEK of a tenant with the counts st
// gives in a later entry the visible event with the visible_at at and the
// sequence number seq: an event after the cursor of its backfill, and with
// a visible_at at or before the commit time of the SEEK.
func seekAhead(st keyspace.ConsumerTenantStats, at int64, seq uint64) bool {
	if !st.HasSeekBackfill || at > st.SeekBackfillUntil {
		return false
	}
	return at > st.SeekBackfillAt || (at == st.SeekBackfillAt && seq > st.SeekBackfillSeq)
}

// seekTakes reports whether the last SEEK of a tenant with the counts st
// takes the event with the visible_at at and the sequence number seq: an
// event at the place of the SEEK or after it.
func seekTakes(st keyspace.ConsumerTenantStats, at int64, seq uint64) bool {
	switch st.SeekFloor {
	case keyspace.SeekFloorTime:
		return at >= st.SeekFloorAt
	case keyspace.SeekFloorSeq:
		return seq >= st.SeekFloorSeq
	case keyspace.SeekFloorNone:
	}
	return true
}

// takesVisible reports whether c takes for t, one of its tenants, the event
// ev that becomes visible: from the place of the last SEEK of t when t had
// one, and else from the start_at of c. An event that the SEEK gives in a
// later entry waits for that entry instead.
func (c *runConsumer) takesVisible(t *runCTenant, ev keyspace.ConsumerEvent) bool {
	if t.stats.SeekEpoch == 0 {
		return c.takes(ev.VisibleAt)
	}
	return seekTakes(t.stats, ev.VisibleAt, ev.Seq) && !seekAhead(t.stats, ev.VisibleAt, ev.Seq)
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
func (r *streamRun) seek(op commitrequest.ConsumerSeek) error {
	c, t, ok := r.opTenant(op.Consumer, op.Stream, op.HasTenant, op.TenantTypeID, op.Tenant)
	if !ok {
		return nil
	}
	if c.queue {
		return fmt.Errorf("a SEEK of the queue %d, which has no SEEK", c.id)
	}
	r.ensureMeta(c)
	was := t.stats.HasSeekBackfill
	if !r.forget(c, t) {
		return nil
	}
	st := &t.stats
	if !defectOn(defectSeekKeepsReceipts) {
		st.SeekEpoch++
	}
	st.SeekFloor, st.SeekFloorAt, st.SeekFloorSeq = keyspace.SeekFloorNone, 0, 0
	st.HasSeekBackfill, st.SeekBackfillAt, st.SeekBackfillSeq, st.SeekBackfillUntil = true, math.MinInt64, 0, r.now
	switch op.To {
	case commitrequest.SeekEarliest:
	case commitrequest.SeekLatest:
		st.HasSeekBackfill, st.SeekBackfillAt, st.SeekBackfillUntil = false, 0, 0
	case commitrequest.SeekTime:
		st.SeekFloor, st.SeekFloorAt, st.SeekBackfillAt = keyspace.SeekFloorTime, op.TimeMicros, op.TimeMicros
	case commitrequest.SeekSeq:
		st.SeekFloor, st.SeekFloorSeq = keyspace.SeekFloorSeq, op.Seq
	}
	if st.HasSeekBackfill {
		done, ok := r.seekFill(c, t, commitrequest.MaxSeekEvents())
		if !ok {
			return nil
		}
		if done {
			endSeekBackfill(st)
		}
	}
	switch {
	case st.HasSeekBackfill && !was:
		key, err := keyspace.ConsumerSeekKey(c.id, t.tenant)
		if err != nil {
			return err
		}
		r.cput(key, []byte{})
	case !st.HasSeekBackfill && was && !r.delSeekKey(c, t):
		return nil
	}
	r.putMeta(c)
	r.putCStats(c, t)
	return nil
}

// endSeekBackfill clears the cursor of the backfill of a SEEK in st.
func endSeekBackfill(st *keyspace.ConsumerTenantStats) {
	st.HasSeekBackfill, st.SeekBackfillAt, st.SeekBackfillSeq, st.SeekBackfillUntil = false, 0, 0, 0
}

// delSeekKey deletes the key of t, a tenant of c, among the tenants whose
// SEEK goes on.
func (r *streamRun) delSeekKey(c *runConsumer, t *runCTenant) bool {
	key, err := keyspace.ConsumerSeekKey(c.id, t.tenant)
	if err != nil {
		r.err = err
		return false
	}
	r.cdel(key)
	return true
}

// forget deletes the state of c for t, one of its tenants, that a SEEK
// replaces, with one range (keyspace.ConsumerTransientSpan): the band in the
// Stream, with the events that wait for a delivery, the events in process
// and the ordering keys that they hold, the keys of the events that came
// back from the DLQ while the Stream has them, and the events that the last
// SEEK does not give. The receipts of those deliveries are no longer valid,
// and the events in process leave the counts of the shard. The DLQ and the
// band out of the Stream stay: their events keep their state, and their
// receipts stay valid. The key of t among the earliest waiting events moves
// to the earliest waiting event of the band out of the Stream.
func (r *streamRun) forget(c *runConsumer, t *runCTenant) bool {
	if defectOn(defectSeekKeepsReceipts) {
		return r.forgetQueue(c, t)
	}
	span, err := keyspace.ConsumerTransientSpan(c.id, t.tenant)
	if err != nil {
		r.err = err
		return false
	}
	in := t.stats.InStream
	if c.meta.ShardDeliveringCount < in.DeliveringCount || c.meta.ShardInProcessCount < in.InProcess() {
		r.err = fmt.Errorf("consumer %d has counts of a tenant that the counts of the shard do not hold", c.id)
		return false
	}
	c.meta.ShardDeliveringCount -= in.DeliveringCount
	c.meta.ShardInProcessCount -= in.InProcess()
	t.truncateBand(keyspace.BandInStream)
	r.kv.clearRange(span)
	wasWaiting := t.stats.Waiting() > 0
	t.stats.InStream = keyspace.ConsumerBandCounts{}
	if wasWaiting {
		has := t.stats.Waiting() > 0
		at := int64(0)
		if has {
			var ok bool
			if at, ok = r.earliestWait(c, t); !ok {
				return false
			}
		}
		if !r.moveWait(c, t, true, has, at) {
			return false
		}
	}
	part := string(t.part)
	c.forgotten[part], c.skips[part], c.touched[part], c.notify = true, nil, true, true
	c.timers = slices.DeleteFunc(c.timers, func(op timerOp) bool {
		return op.t != nil && op.t.part == part && op.t.band == keyspace.BandInStream
	})
	return true
}

// seekFill gives t, a tenant of c, the next events of the backfill of its
// last SEEK, at most limit of them: the visible events of the tenant after
// the cursor of the backfill, up to the events whose visible_at is the
// commit time of the SEEK, that match the filter of c, are at the place of
// the SEEK or after it, are not in its DLQ, and did not leave its DLQ after
// the SEEK. It moves the cursor past the events that it read, and stops
// when it read maxScan keys in the run. done is true when the backfill
// reached its end. The caller writes the counts of t.
func (r *streamRun) seekFill(c *runConsumer, t *runCTenant, limit int) (done, ok bool) {
	s := c.s
	st, ok := r.tenant(s, t.tenant)
	if !ok {
		return false, false
	}
	if !st.has || st.stats.VisibleCount == 0 {
		return true, true
	}
	added := 0
	for {
		cursor, err := keyspace.StreamByVisibleAtKey(uint64(s.id), t.tenant, t.stats.SeekBackfillAt, t.stats.SeekBackfillSeq)
		if err != nil {
			r.err = err
			return false, false
		}
		entries, next, ok := r.visibleFrom(st, append(cursor, 0))
		if !ok {
			return false, false
		}
		type candidate struct {
			at   int64
			seq  uint64
			take bool
			ev   keyspace.ConsumerEvent
			id   [16]byte
		}
		var cands []candidate
		end, missing := next == nil, false
		for _, e := range entries {
			if next != nil && bytes.Compare(e.Key, next) >= 0 {
				break
			}
			_, _, at, seq, err := keyspace.DecodeStreamByVisibleAtKey(e.Key)
			if err != nil {
				r.err = err
				return false, false
			}
			if at > t.stats.SeekBackfillUntil {
				end = true
				break
			}
			x := candidate{at: at, seq: seq}
			v, err := keyspace.DecodeStreamByVisibleAtValue(e.Value)
			if err != nil {
				r.err = fmt.Errorf("stream %d: %w", s.id, err)
				return false, false
			}
			if seekTakes(t.stats, at, seq) {
				if x.ev, err = consumerEvent(e.Key, v); err != nil {
					r.err = err
					return false, false
				}
				x.id = v.EventID
				dlq, err := keyspace.ConsumerDLQByIDKey(c.id, t.tenant, v.EventID)
				if err != nil {
					r.err = err
					return false, false
				}
				skip, err := keyspace.ConsumerSeekSkipKey(c.id, t.tenant, at, seq)
				if err != nil {
					r.err = err
					return false, false
				}
				_, inDLQ, ok1 := r.kv.lookup(dlq)
				_, skipped, ok2 := r.kv.lookup(skip)
				missing = missing || !ok1 || !ok2
				x.take = (!inDLQ || defectOn(defectSeekRequeuesDLQ)) && !skipped
				if defectOn(defectSeekKeepsReceipts) {
					held, ok3, err := r.keptInProcess(c, t, v.EventID)
					if err != nil {
						r.err = err
						return false, false
					}
					missing = missing || !ok3
					x.take = x.take && !held
				}
			}
			cands = append(cands, x)
		}
		if missing {
			r.kv.missing = true
			return false, false
		}
		for _, x := range cands {
			if r.con.scanned >= r.c.cons.maxScan || (x.take && added == limit) {
				return false, true
			}
			r.con.scanned++
			if x.take {
				if !r.addPending(c, t, x.id, x.ev) {
					return false, false
				}
				added++
			}
			t.stats.SeekBackfillAt, t.stats.SeekBackfillSeq = x.at, x.seq
		}
		if end {
			return true, true
		}
		// The keys up to the last key that the window read are done, also
		// when the run deleted them.
		_, _, at, seq, err := keyspace.DecodeStreamByVisibleAtKey(next[:len(next)-1])
		if err != nil {
			r.err = err
			return false, false
		}
		t.stats.SeekBackfillAt, t.stats.SeekBackfillSeq = at, seq
	}
}

// visibleFrom returns the visible events of t, a tenant of a Stream, from
// the key pos of the index by visible_at, as the run changed them, and the
// key from which the events go on after them, or nil when they end there.
func (r *streamRun) visibleFrom(t *runTenant, pos []byte) (entries []commitrequest.KeyValue, next []byte, ok bool) {
	if !r.kv.load(t.byVisible()) {
		return nil, nil, false
	}
	if from, next, holds := t.byVisible().From(pos, len(t.byVisible().Base())+len(t.byVisible().Inserted())); holds {
		return from, next, true
	}
	w := kvcache.NewWindow(keyspace.Span{Start: pos, End: t.byVisible().Span().End})
	r.kv.loads.wantLoose(w.Span(), walkWindow)
	if !r.kv.load(w) {
		return nil, nil, false
	}
	from, next, holds := w.From(pos, walkWindow)
	if !holds {
		r.err = fmt.Errorf("a window of the visible events from a key holds no key from it")
		return nil, nil, false
	}
	for _, e := range from {
		if !r.kv.deletes(e.Key) {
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
	return entries, next, true
}

// seekBackfill takes a step of the backfills of the SEEKs of c: it gives the
// first tenant among the tenants whose SEEK goes on its next events, at
// most commitrequest.MaxBackfilledEvents of them, and ends the backfill of
// the tenant when it reaches its end: it deletes the key of the tenant
// among them, and the keys of the events that left the DLQ, which the
// backfill no longer reads. The run has More while a tenant had a backfill.
func (r *streamRun) seekBackfill(c *runConsumer) {
	w := kvcache.NewWindow(keyspace.ConsumerSeekSpan(c.id))
	r.kv.loads.wantLoose(w.Span(), 1)
	kv, found, ok := r.kv.first(w)
	if !ok || !found {
		return
	}
	_, tenant, err := keyspace.DecodeConsumerSeekKey(kv.Key)
	if err != nil {
		r.err = err
		return
	}
	t, ok := r.ctenant(c, tenant)
	if !ok {
		return
	}
	if !t.stats.HasSeekBackfill {
		r.err = fmt.Errorf("consumer %d has a tenant among the tenants whose SEEK goes on, and its counts have no backfill", c.id)
		return
	}
	r.more = true
	done, ok := r.seekFill(c, t, commitrequest.MaxBackfilledEvents())
	if !ok {
		return
	}
	// The cursor moved, or the backfill ended: events that waited after the
	// cursor can be delivered now.
	c.notify = true
	if done {
		skip, err := keyspace.ConsumerSeekSkipSpan(c.id, t.tenant)
		if err != nil {
			r.err = err
			return
		}
		r.kv.truncateRange(skip)
		endSeekBackfill(&t.stats)
		r.cdel(kv.Key)
	}
	r.putCStats(c, t)
}
