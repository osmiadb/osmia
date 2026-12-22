package outboxstage

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

// outboxRetire is the events of one receiver whose records it retires.
type outboxRetire struct {
	dst keyspace.Tenant
	ids [][16]byte
}

// WantRetireDedup records the initial preload keys for op.
func WantRetireDedup(l *kvstage.Loads, op commitrequest.OutboxRetireDedup) {
	for _, id := range op.EventIDs {
		if key, err := outboxkey.InboxDedupEventKey(op.Dst, id); err == nil {
			l.WantPoint(key)
		}
	}
}

// obRetire records event IDs whose inbox_dedup rows receiver dst retires.
func (d *Decider) obRetire(dst keyspace.Tenant, ids [][16]byte) error {
	if len(ids) == 0 {
		return nil
	}
	part, err := outboxkey.OutboxMetaPrefix(dst)
	if err != nil {
		return err
	}
	if d.retire == nil {
		d.retire = map[string]*outboxRetire{}
	}
	rt, ok := d.retire[string(part)]
	if !ok {
		rt = &outboxRetire{dst: dst}
		d.retire[string(part)] = rt
		d.retireOrder = append(d.retireOrder, string(part))
	}
	rt.ids = append(rt.ids, ids...)
	return nil
}

// obFlushRetire writes the pending-retire key of each noted receiver under Next.
func (d *Decider) obFlushRetire() error {
	for _, part := range d.retireOrder {
		rt := d.retire[part]
		key, err := outboxkey.OutboxPendingRetireKey(rt.dst, d.next)
		if err != nil {
			return err
		}
		v, err := outboxkey.EncodeOutboxRetire(outboxkey.OutboxRetire{AckTimeMicros: d.now, EventIDs: rt.ids})
		if err != nil {
			return err
		}
		d.stage.Put(key, v, true)
		d.usedLSN = true
	}
	return nil
}

// RetireDedup moves inbox_dedup records of op to the retired_dedup bucket of
// the run's commit hour.
func (d *Decider) RetireDedup(op commitrequest.OutboxRetireDedup) kvstage.Step[struct{}] {
	hour, ok := outboxkey.OutboxHour(d.now)
	if !ok {
		return kvstage.Fault[struct{}](fmt.Errorf("the commit time %d is before the Unix epoch, and a retirement of EMIT ASYNC INTO takes a later one", d.now))
	}
	values := make([][]byte, len(op.EventIDs))
	found := make([]bool, len(op.EventIDs))
	var g kvstage.PreloadGather
	for i, id := range op.EventIDs {
		key, err := outboxkey.InboxDedupEventKey(op.Dst, id)
		val, ab, ok := kvstage.Gather(&g, d.obLookup(key, err))
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		values[i], found[i] = val.Get()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	for i, id := range op.EventIDs {
		key, err := outboxkey.InboxDedupEventKey(op.Dst, id)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if !found[i] {
			continue
		}
		still, ab, ok := d.stage.Lookup(key).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if !still.IsSome() {
			continue
		}
		retired, err := outboxkey.RetiredDedupKey(hour, op.Dst, id)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		d.stage.Del(key)
		d.stage.Put(retired, values[i], false)
	}
	return kvstage.Ready(struct{}{})
}

// ClearPendingRetire deletes the pending-retire key named by c if present.
func (d *Decider) ClearPendingRetire(c commitrequest.OutboxClearPendingRetire) kvstage.Step[struct{}] {
	key, err := outboxkey.OutboxPendingRetireKey(c.Dst, logentry.LSN(c.AckLSN))
	val, ab, ok := d.obLookup(key, err).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if val.IsSome() {
		d.stage.Del(key)
	}
	return kvstage.Ready(struct{}{})
}

// RecordCutoff keeps the later of c.Cutoff and the stored cutoff, removing
// per-target cutoffs subsumed by a new wildcard cutoff.
func (d *Decider) RecordCutoff(c commitrequest.OutboxRecordCutoff) kvstage.Step[struct{}] {
	key, err := outboxkey.InboxDedupCutoffKey(c.Dst, c.Target, c.OriginShardID)
	val, ab, ok := d.obLookup(key, err).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	next := c.Cutoff
	if v, found := val.Get(); found {
		had, err := outboxkey.DecodeOutboxCutoff(v)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if next = had.Later(c.Cutoff); next == had {
			return kvstage.Ready(struct{}{})
		}
	}
	if c.Target != 0 {
		all, err := outboxkey.InboxDedupCutoffKey(c.Dst, 0, c.OriginShardID)
		aval, ab, ok := d.obLookup(all, err).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if av, found := aval.Get(); found {
			every, err := outboxkey.DecodeOutboxCutoff(av)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			if every.Later(next) == every {
				return kvstage.Ready(struct{}{})
			}
		}
		d.stage.Put(key, outboxkey.EncodeOutboxCutoff(next), false)
		return kvstage.Ready(struct{}{})
	}
	span, err := outboxkey.InboxDedupCutoffSpan(c.Dst)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	cutoffs, ab, ok := d.obScanAll(span).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	for _, kv := range cutoffs {
		k, err := outboxkey.DecodeInboxDedupKey(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if !k.Cutoff || k.Target == 0 || k.OriginShardID != c.OriginShardID {
			continue
		}
		one, err := outboxkey.DecodeOutboxCutoff(kv.Value)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if next.Later(one) == next {
			d.stage.Del(kv.Key)
		}
	}
	d.stage.Put(key, outboxkey.EncodeOutboxCutoff(next), false)
	return kvstage.Ready(struct{}{})
}

// obDropHead discards up to most events from the head of g matching cutoff
// when set.
func (d *Decider) obDropHead(g outboxkey.OutboxGroup, cutoff opt.Val[outboxkey.OutboxCutoff], most int) (n int, rest bool, step kvstage.Step[struct{}]) {
	grp, ab, ok := d.obGroup(g).Unwrap()
	if !ok {
		return 0, false, ab.Into[struct{}]()
	}
	if !grp.has {
		return 0, false, kvstage.Ready(struct{}{})
	}
	span, err := outboxkey.OutboxEntrySpan(g)
	if err != nil {
		return 0, false, kvstage.Fault[struct{}](err)
	}
	want := int(min(uint64(most), grp.meta.PendingCount)) + 1
	entries, _, st := d.obScan(span, want)
	if _, ab, ok := st.Unwrap(); !ok {
		return 0, false, ab.Into[struct{}]()
	}
	var ids [][16]byte
	for _, kv := range entries {
		k, err := outboxkey.DecodeOutboxMetaKey(kv.Key)
		if err != nil {
			return 0, false, kvstage.Fault[struct{}](err)
		}
		if c, ok := cutoff.Get(); ok && !c.Covers(k.Pos) {
			break
		}
		if n == most {
			rest = true
			break
		}
		e, err := outboxkey.DecodeOutboxEntry(kv.Value)
		if err != nil {
			return 0, false, kvstage.Fault[struct{}](err)
		}
		if _, ab, ok := d.obRemove(grp, k.Pos, e).Unwrap(); !ok {
			return 0, false, ab.Into[struct{}]()
		}
		if n < commitrequest.MaxOutboxEvents {
			ids = append(ids, e.EventID)
		}
		n++
	}
	if _, ab, ok := d.obSettle(grp).Unwrap(); !ok {
		return 0, false, ab.Into[struct{}]()
	}
	if err := d.obRetire(g.Dst, ids); err != nil {
		return 0, false, kvstage.Fault[struct{}](err)
	}
	return n, rest, kvstage.Ready(struct{}{})
}

// Discard drops events from the head of op.Group.
func (d *Decider) Discard(op commitrequest.OutboxDiscard) kvstage.Step[struct{}] {
	n, rest, step := d.obDropHead(op.Group, opt.None[outboxkey.OutboxCutoff](), op.Max)
	if _, ab, ok := step.Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	d.discarded, d.cause = uint64(n), op.Cause
	d.more = rest
	if err := d.obFlushRetire(); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

// Drop drops up to op.Max events across the groups selected by op.
func (d *Decider) Drop(op commitrequest.OutboxDrop) kvstage.Step[struct{}] {
	var span keyspace.Span
	var err error
	if op.To {
		span, err = outboxkey.OutboxDestIndexSpan(op.Tenant)
	} else {
		span, err = outboxkey.OutboxGroupSpan(op.Tenant)
	}
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	left := op.Max
	from := span.Start
chunks:
	for {
		index, more, step := d.obScan(keyspace.Span{Start: from, End: span.End}, MaxDropScanGroups)
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		var groups []outboxkey.OutboxGroup
		for _, kv := range index {
			var k outboxkey.OutboxMetaKey
			if op.To {
				k, err = outboxkey.DecodeOutboxShardMetaKey(kv.Key)
			} else {
				k, err = outboxkey.DecodeOutboxMetaKey(kv.Key)
			}
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			if target, ok := op.Target.Get(); !ok || k.Group.Target == target {
				groups = append(groups, k.Group)
			}
		}
		for _, g := range groups {
			if key, err := outboxkey.OutboxGroupKey(g); err == nil {
				d.stage.WantPoint(key)
			}
			if entries, err := outboxkey.OutboxEntrySpan(g); err == nil {
				d.stage.WantLoose(entries, min(left, kvstage.DefaultWindow)+1)
			}
		}
		for i, g := range groups {
			n, rest, st := d.obDropHead(g, op.Cutoff, left)
			if _, ab, ok := st.Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			left -= n
			d.discarded += uint64(n)
			if rest || (left == 0 && (i < len(groups)-1 || more)) {
				d.more = true
				break chunks
			}
		}
		if !more || len(index) == 0 {
			break
		}
		from = append(bytes.Clone(index[len(index)-1].Key), 0)
	}
	d.cause = manualDropCause
	if err := d.obFlushRetire(); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

// partialSweepResult is the remaining range budget and optional continuation
// key returned by sweepPartial.
type partialSweepResult struct {
	left int
	next opt.Val[[]byte]
}

// cloneOptBytes returns a cloned copy of v when Some, preserving None.
func cloneOptBytes(v opt.Val[[]byte]) opt.Val[[]byte] {
	if b, ok := v.Get(); ok {
		return opt.Some(bytes.Clone(b))
	}
	return opt.None[[]byte]()
}

// retiredElapsed returns the elapsed duration from the start of oldestHour to
// now, clamped to [0, math.MaxInt64].
func retiredElapsed(now ids.EpochMicros, oldestHour outboxkey.HourBucket) time.Duration {
	if oldestHour >= math.MaxInt64/outboxkey.MicrosPerHour {
		return 0
	}
	origin := ids.EpochMicros(int64(oldestHour) * outboxkey.MicrosPerHour)
	if now <= origin {
		return 0
	}
	diff := now - origin
	const maxMicros = math.MaxInt64 / int64(time.Microsecond)
	if diff >= ids.EpochMicros(maxMicros) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(diff) * time.Microsecond
}

// Sweep deletes expired retired_dedup records (carrying the oldest swept
// retirement bucket's elapsed age), payloads of empty past hours, and dead
// payload runs of sufficiently old hours with live events starting from
// op.PartialFrom.
func (d *Decider) Sweep(op commitrequest.OutboxSweep) kvstage.Step[struct{}] {
	now, ok := outboxkey.OutboxHour(d.now)
	if !ok {
		return kvstage.Fault[struct{}](fmt.Errorf("the commit time %d is before the Unix epoch, and a sweep of EMIT ASYNC INTO takes a later one", d.now))
	}
	left := MaxSweepRanges
	if now >= commitrequest.OutboxRetiredHours {
		end := outboxkey.RetiredDedupGroupSpan(uint64(now - commitrequest.OutboxRetiredHours + 1)).Start
		old := keyspace.Span{Start: keys.RetiredDedup.Tag(), End: end}
		first, _, step := d.obScan(old, 1)
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if len(first) > 0 {
			if left == 0 {
				d.more = true
				d.sweepNext = cloneOptBytes(op.PartialFrom)
				return kvstage.Ready(struct{}{})
			}
			oldestHour, _, _, err := outboxkey.DecodeRetiredDedupKey(first[0].Key)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			d.stage.TruncateRangeElapsed(keyspace.Span{Start: first[0].Key, End: end}, retiredElapsed(d.now, oldestHour))
			left--
		}
	}
	refs, ab, ok := d.obScanAll(outboxkey.OutboxHourRefSpan()).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	var partial []outboxkey.HourBucket
	for _, kv := range refs {
		k, err := outboxkey.DecodeOutboxShardMetaKey(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		n, err := outboxkey.DecodeOutboxCount(kv.Value)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if k.Hour >= now {
			break
		}
		switch {
		case n == 0 && left == 0:
			d.more = true
			d.sweepNext = cloneOptBytes(op.PartialFrom)
			return kvstage.Ready(struct{}{})
		case n == 0:
			d.stage.TruncateRange(outboxkey.OutboxPayloadGroupSpan(uint64(k.Hour)))
			d.stage.Del(kv.Key)
			left--
		case k.Hour+commitrequest.OutboxPartialSweepHours <= now:
			partial = append(partial, k.Hour)
		}
	}
	curFrom := op.PartialFrom
	for _, hour := range partial {
		bucket := outboxkey.OutboxPayloadGroupSpan(uint64(hour))
		start := bucket.Start
		if fromKey, hasFrom := curFrom.Get(); hasFrom {
			if bytes.Compare(fromKey, bucket.End) >= 0 {
				continue
			}
			if bytes.Compare(fromKey, start) > 0 {
				start = fromKey
			}
		}
		if left == 0 {
			d.more = true
			d.sweepNext = opt.Some(bytes.Clone(start))
			return kvstage.Ready(struct{}{})
		}
		var res partialSweepResult
		res, ab, ok = d.sweepPartial(hour, left, start).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		left = res.left
		if res.next.IsSome() {
			d.more = true
			d.sweepNext = cloneOptBytes(res.next)
			return kvstage.Ready(struct{}{})
		}
		curFrom = opt.None[[]byte]()
	}
	d.sweepNext = opt.None[[]byte]()
	return kvstage.Ready(struct{}{})
}

// sweepPartial deletes up to left dead payload ranges inside hour at or after
// start. When left reaches 0 with gaps remaining, next holds the resume key.
func (d *Decider) sweepPartial(hour outboxkey.HourBucket, left int, start []byte) kvstage.Step[partialSweepResult] {
	if hour >= math.MaxInt64/outboxkey.MicrosPerHour {
		return kvstage.Ready(partialSweepResult{left: left})
	}
	end := ids.EpochMicros(int64(hour+1) * outboxkey.MicrosPerHour)
	ages, ab, ok := d.obScanAll(keyspace.Span{Start: outboxkey.OutboxGroupAgeSpan().Start, End: outboxkey.OutboxGroupAgeFrom(end)}).Unwrap()
	if !ok {
		return ab.Into[partialSweepResult]()
	}
	var live []keyspace.Span
	var g kvstage.PreloadGather
	for _, kv := range ages {
		k, err := outboxkey.DecodeOutboxShardMetaKey(kv.Key)
		if err != nil {
			return kvstage.Fault[partialSweepResult](err)
		}
		span, err := outboxkey.OutboxPayloadGroupHourSpan(hour, k.Group)
		if err != nil {
			return kvstage.Fault[partialSweepResult](err)
		}
		if h, _ := outboxkey.OutboxHour(k.OldestMicros); h == hour {
			entries, err := outboxkey.OutboxEntrySpan(k.Group)
			if err != nil {
				return kvstage.Fault[partialSweepResult](err)
			}
			head, _, step := d.obScan(entries, 1)
			if _, ab, ok := kvstage.Gather(&g, step); !ok {
				if ab.IsFault() {
					return ab.Into[partialSweepResult]()
				}
				continue
			}
			if len(head) == 0 {
				return kvstage.Fault[partialSweepResult](errors.New("a group of the outbox by the commit time of its oldest event has no event"))
			}
			hk, err := outboxkey.DecodeOutboxMetaKey(head[0].Key)
			if err != nil {
				return kvstage.Fault[partialSweepResult](err)
			}
			if span.Start, err = outboxkey.OutboxPayloadKey(hour, k.Group, hk.Pos); err != nil {
				return kvstage.Fault[partialSweepResult](err)
			}
		}
		live = append(live, span)
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[partialSweepResult]()
	}
	slices.SortFunc(live, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
	bucket := outboxkey.OutboxPayloadGroupSpan(uint64(hour))
	from := start
	var resume []byte
	for _, l := range append(live, keyspace.Span{Start: bucket.End, End: bucket.End}) {
		if bytes.Compare(l.End, from) <= 0 {
			continue
		}
		if bytes.Compare(from, l.Start) < 0 {
			if left == 0 {
				if resume == nil {
					resume = from
				}
				return kvstage.Ready(partialSweepResult{left: 0, next: opt.Some(bytes.Clone(resume))})
			}
			d.stage.TruncateRange(keyspace.Span{Start: from, End: l.Start})
			resume = l.Start
			left--
		}
		if bytes.Compare(l.End, from) > 0 {
			from = l.End
		}
	}
	return kvstage.Ready(partialSweepResult{left: left})
}
