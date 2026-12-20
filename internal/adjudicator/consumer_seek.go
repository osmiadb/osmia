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
	"github.com/osmiadb/osmia/internal/opt"
)

// takesVisible reports whether c takes for t, one of its tenants, the event
// ev that becomes visible (keyspace.ConsumerTenantStats.TakesVisible).
func (c *runConsumer) takesVisible(t *runCTenant, ev consumerkey.ConsumerEvent) bool {
	return c.queue || t.stats.TakesVisible(c.meta, ev.VisibleAt, ev.Seq)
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
func (r *consumerDecider) seek(op commitrequest.ConsumerSeek) kvstage.Step[struct{}] {
	c, t, ab, ok := r.opTenant(op.Consumer, op.Stream, op.Tenant)
	if !ok {
		return ab.Into[struct{}]()
	}
	if c.queue {
		return kvstage.Fault[struct{}](fmt.Errorf("a SEEK of the queue %d, which has no SEEK", c.id))
	}
	r.ensureMeta(c)
	was := t.stats.SeekBackfill.IsSome()
	if _, ab, ok := r.forget(c, t).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	st := &t.stats
	if !defectOn(defectSeekKeepsReceipts) {
		st.SeekEpoch++
	}
	st.SeekFloor, st.SeekFloorAt, st.SeekFloorSeq = consumerkey.SeekFloorNone, 0, 0
	backfill := consumerkey.ConsumerSeekBackfill{At: math.MinInt64, Until: r.now}
	st.SeekBackfill = opt.Some(backfill)
	switch op.To {
	case commitrequest.SeekEarliest:
	case commitrequest.SeekLatest:
		st.SeekBackfill = opt.None[consumerkey.ConsumerSeekBackfill]()
	case commitrequest.SeekTime:
		st.SeekFloor, st.SeekFloorAt = consumerkey.SeekFloorTime, op.TimeMicros
		backfill.At = op.TimeMicros
		st.SeekBackfill = opt.Some(backfill)
	case commitrequest.SeekSeq:
		st.SeekFloor, st.SeekFloorSeq = consumerkey.SeekFloorSeq, ids.StreamSeq(op.Seq)
	}
	if st.SeekBackfill.IsSome() {
		done, ab, ok := r.seekFill(c, t, commitrequest.MaxSeekEvents()).Unwrap()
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
		r.cput(key, []byte{})
	case !st.SeekBackfill.IsSome() && was:
		if err := r.delSeekKey(c, t); err != nil {
			return kvstage.Fault[struct{}](err)
		}
	}
	r.putMeta(c)
	r.putCStats(c, t)
	return kvstage.Ready(struct{}{})
}

// endSeekBackfill clears the cursor of the backfill of a SEEK in st.
func endSeekBackfill(st *consumerkey.ConsumerTenantStats) {
	st.SeekBackfill = opt.None[consumerkey.ConsumerSeekBackfill]()
}

// moveSeekCursor moves the cursor of the backfill of the SEEK of st to the
// visible_at at and the sequence number seq.
func moveSeekCursor(st *consumerkey.ConsumerTenantStats, at ids.EpochMicros, seq uint64) {
	b, _ := st.SeekBackfill.Get()
	b.At, b.Seq = at, ids.StreamSeq(seq)
	st.SeekBackfill = opt.Some(b)
}

// delSeekKey deletes the key of t, a tenant of c, among the tenants whose
// SEEK goes on.
func (r *consumerDecider) delSeekKey(c *runConsumer, t *runCTenant) error {
	key, err := consumerkey.ConsumerSeekKey(c.id, t.tenant)
	if err != nil {
		return err
	}
	r.cdel(key)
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
func (r *consumerDecider) forget(c *runConsumer, t *runCTenant) kvstage.Step[struct{}] {
	if defectOn(defectSeekKeepsReceipts) {
		return r.forgetQueue(c, t)
	}
	span, err := consumerkey.ConsumerTransientSpan(c.id, t.tenant)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	in := t.stats.InStream
	if c.meta.ShardDeliveringCount < in.DeliveringCount || c.meta.ShardInProcessCount < in.InProcess() {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has counts of a tenant that the counts of the shard do not hold", c.id))
	}
	if err := r.subRedriven(c, t, t.stats.InStreamRedrivenBytes); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	c.meta.ShardDeliveringCount -= in.DeliveringCount
	c.meta.ShardInProcessCount -= in.InProcess()
	t.truncateBand(consumerkey.BandInStream)
	r.kv.ClearRange(span)
	wasWaiting := t.stats.Waiting() > 0
	t.stats.InStream = consumerkey.ConsumerBandCounts{}
	if wasWaiting {
		has := t.stats.Waiting() > 0
		at := ids.EpochMicros(0)
		if has {
			var ab kvstage.Abort
			var ok bool
			at, ab, ok = r.earliestWait(c, t).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
		}
		if err := r.moveWait(c, t, true, has, at); err != nil {
			return kvstage.Fault[struct{}](err)
		}
	}
	part := string(t.part)
	c.forgotten[part], c.skips[part], c.touched[part], c.notify = true, nil, true, true
	c.timers = slices.DeleteFunc(c.timers, func(op timerOp) bool {
		return op.t != nil && op.t.part == part && op.t.band == consumerkey.BandInStream
	})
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
func (r *consumerDecider) seekFill(c *runConsumer, t *runCTenant, limit int) kvstage.Step[bool] {
	sid := c.stream
	st, ab, ok := r.str.streamTenant(sid, t.tenant).Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	if !st.has || st.stats.VisibleCount == 0 {
		return kvstage.Ready(true)
	}
	added := 0
	for {
		backfill, _ := t.stats.SeekBackfill.Get()
		cursor, err := streamkey.StreamByVisibleAtKey(sid, t.tenant, backfill.At, backfill.Seq)
		if err != nil {
			return kvstage.Fault[bool](err)
		}
		entries, next, step := r.visibleFrom(st, append(cursor, 0))
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[bool]()
		}
		type candidate struct {
			at   ids.EpochMicros
			seq  uint64
			take bool
			ev   consumerkey.ConsumerEvent
			id   [16]byte
		}
		var cands []candidate
		end := next == nil
		var g kvstage.PreloadGather
		for _, e := range entries {
			if next != nil && bytes.Compare(e.Key, next) >= 0 {
				break
			}
			_, _, at, seq, err := streamkey.DecodeStreamByVisibleAtKey(e.Key)
			if err != nil {
				return kvstage.Fault[bool](err)
			}
			if at > backfill.Until {
				end = true
				break
			}
			x := candidate{at: at, seq: uint64(seq)}
			v, err := streamkey.DecodeStreamByVisibleAtValue(e.Value)
			if err != nil {
				return kvstage.Fault[bool](fmt.Errorf("stream %d: %w", sid, err))
			}
			if t.stats.SeekTakes(at, seq) {
				if x.ev, err = consumerEvent(e.Key, v); err != nil {
					return kvstage.Fault[bool](err)
				}
				x.id = v.EventID
				dlq, err := consumerkey.ConsumerDLQByIDKey(c.id, t.tenant, v.EventID)
				if err != nil {
					return kvstage.Fault[bool](err)
				}
				skip, err := consumerkey.ConsumerSeekSkipKey(c.id, t.tenant, at, seq)
				if err != nil {
					return kvstage.Fault[bool](err)
				}
				inDLQ, ab, ok1 := kvstage.Gather(&g, r.kv.Lookup(dlq))
				if !ok1 && ab.IsFault() {
					return ab.Into[bool]()
				}
				skipped, ab, ok2 := kvstage.Gather(&g, r.kv.Lookup(skip))
				if !ok2 && ab.IsFault() {
					return ab.Into[bool]()
				}
				if ok1 && ok2 {
					x.take = (!inDLQ.IsSome() || defectOn(defectSeekRequeuesDLQ)) && !skipped.IsSome()
				}
				if defectOn(defectSeekKeepsReceipts) {
					held, ab, ok3 := kvstage.Gather(&g, r.keptInProcess(c, t, v.EventID))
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
			if r.scanned >= r.cons.maxScan || (x.take && added == limit) {
				return kvstage.Ready(false)
			}
			r.scanned++
			if x.take {
				if _, ab, ok := r.addPending(c, t, x.id, x.ev).Unwrap(); !ok {
					return ab.Into[bool]()
				}
				added++
			}
			moveSeekCursor(&t.stats, x.at, x.seq)
		}
		if end {
			return kvstage.Ready(true)
		}
		// The keys up to the last key that the window read are done, also
		// when the run deleted them.
		_, _, at, seq, err := streamkey.DecodeStreamByVisibleAtKey(next[:len(next)-1])
		if err != nil {
			return kvstage.Fault[bool](err)
		}
		moveSeekCursor(&t.stats, at, uint64(seq))
	}
}

func compareEntry(e commitrequest.KeyValue, key []byte) int { return bytes.Compare(e.Key, key) }

// visibleFrom returns the visible events of t, a tenant of a Stream, from
// the key pos of the index by visible_at, as the run changed them, and the
// key from which the events go on after them, or nil when they end there.
func (r *consumerDecider) visibleFrom(t *runTenant, pos []byte) (entries []commitrequest.KeyValue, next []byte, step kvstage.Step[struct{}]) {
	if _, ab, ok := r.kv.Load(t.byVisible()).Unwrap(); !ok {
		return nil, nil, ab.Into[struct{}]()
	}
	if from, next, holds := t.byVisible().From(pos, len(t.byVisible().Base())+len(t.byVisible().Inserted())); holds {
		return from, next, kvstage.Ready(struct{}{})
	}
	w := kvcache.NewWindow(keyspace.Span{Start: pos, End: t.byVisible().Span().End})
	r.kv.WantLoose(w.Span(), walkWindow)
	if _, ab, ok := r.kv.Load(w).Unwrap(); !ok {
		return nil, nil, ab.Into[struct{}]()
	}
	from, next, holds := w.From(pos, walkWindow)
	if !holds {
		return nil, nil, kvstage.Fault[struct{}](fmt.Errorf("a window of the visible events from a key holds no key from it"))
	}
	for _, e := range from {
		if !r.kv.Deletes(e.Key) {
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
func (r *consumerDecider) seekBackfill(c *runConsumer) kvstage.Step[struct{}] {
	w := kvcache.NewWindow(consumerkey.ConsumerSeekSpan(c.id))
	r.kv.WantLoose(w.Span(), 1)
	fkv, ab, ok := r.kv.First(w).Unwrap()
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
	t, ab, ok := r.ctenant(c, tenant).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if !t.stats.SeekBackfill.IsSome() {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has a tenant among the tenants whose SEEK goes on, and its counts have no backfill", c.id))
	}
	r.setMore(true)
	done, ab, ok := r.seekFill(c, t, commitrequest.MaxBackfilledEvents()).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	// The cursor moved, or the backfill ended: events that waited after the
	// cursor can be delivered now.
	c.notify = true
	if done {
		skip, err := consumerkey.ConsumerSeekSkipSpan(c.id, t.tenant)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		r.kv.TruncateRange(skip)
		endSeekBackfill(&t.stats)
		r.cdel(kv.Key)
	}
	r.putCStats(c, t)
	return kvstage.Ready(struct{}{})
}
