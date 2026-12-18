package adjudicator

import (
	"fmt"
	"slices"
	"strconv"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// A TenantPurge comes before the StreamPurgeTenant operations of its PURGE
// TENANT, so that its check of the events of the tenant sees the state
// after the operations before it, and before any of its deletions. It
// removes the state of EMIT ASYNC INTO of the tenant in the order of the
// operations: an OutboxEmit after it adds an event to an empty outbox.
//
// As a sender, the tenant loses its keys of outbox_meta (one range) and the
// payloads of its events (one range for each hour in which it has live
// events), and the state of the shard loses what counts them: the counts of
// the shard, the counts of the live events of each hour, and the keys of
// its groups by age and by receiver. A receiver can have stored the first
// events of a group that the sender has not removed yet, so the purge
// keeps the IDs of the first MaxOutboxEvents events of each group as
// events whose records the receiver retires, as OutboxDrop does; a
// receiver retires only the records that it has.
//
// As a receiver, the tenant loses its records of the events that it stored
// and its cutoffs (one range of inbox_dedup), and its records of the
// retired events (one range in each hour of retired_dedup that has keys).
// Its fence stays. The deletions read no range of the request and count in
// no limit of its writes.

// purgedStreams returns the Streams and the Queues of the StreamPurgeTenant
// operations of ops for the tenant of p, each once, in increasing order. A
// request with two PURGE TENANT of one tenant has the operations of each
// Stream twice.
func purgedStreams(ops []commitrequest.StreamOp, p commitrequest.TenantPurge) []logentry.StreamID {
	var out []logentry.StreamID
	for _, op := range ops {
		if s, ok := op.(commitrequest.StreamPurgeTenant); ok && s.TenantTypeID == p.TenantTypeID && s.Tenant == p.Tenant {
			out = append(out, s.Stream)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// checkTenantPurge fails when the TenantPurge p names a tenant that a key
// cannot hold.
func checkTenantPurge(p commitrequest.TenantPurge) error {
	if p.Tenant == "" {
		return fmt.Errorf("purges a tenant with an empty tenant ID")
	}
	if _, err := outboxkey.OutboxMetaPrefix(keyspace.ForTenant(p.TenantTypeID, p.Tenant)); err != nil {
		return fmt.Errorf("purges a tenant that a key cannot hold: %w", err)
	}
	return nil
}

// tenantPurge runs the TenantPurge p of a request whose StreamPurgeTenant
// operations for the tenant of p name streams. With p.RequireDrained, it
// fails with TENANT_NOT_DRAINED when the tenant has events that are not
// finished.
func (r *streamRun) tenantPurge(p commitrequest.TenantPurge, streams []logentry.StreamID) error {
	tn := keyspace.ForTenant(p.TenantTypeID, p.Tenant)
	if p.RequireDrained {
		d, ok := r.tenantDrain(tn, streams)
		if !ok {
			return nil
		}
		if err := notDrained(d); err != nil {
			return err
		}
	}
	if r.purgeSender(tn) && !defectOn(defectPurgeKeepsDedup) {
		r.purgeReceiver(tn)
	}
	return nil
}

// notDrained returns TENANT_NOT_DRAINED for the first kind of d that has
// events, or nil when d has none.
func notDrained(d commitrequest.TenantDrain) error {
	category, n, drained := d.Undrained()
	if drained {
		return nil
	}
	//msgcheck:allow the kind of the events is one of the four values of pendingCategory
	return dberr.New(reasons.TenantNotDrained, fmt.Sprintf("the tenant has %d events of the kind %s that are not finished, so PURGE TENANT does not remove it; finish them first, or write PURGE TENANT FORCE to remove them too", n, category),
		//msgcheck:allow the kind of the events is one of the four values of pendingCategory
		dberr.Field(reasons.MetadataPendingCategory, category),
		//msgcheck:allow the number of the events is no data value
		dberr.Field(reasons.MetadataPendingCount, strconv.FormatUint(n, 10)))
}

// tenantDrain counts the events of the tenant tn that are not finished: in
// each Consumer and Queue of its tenant type, in the Streams and the Queues
// streams, and in its outbox. ok is false when the run does not have them;
// it reads all of them before it returns, so that the next try of the
// request reads them at once.
func (r *streamRun) tenantDrain(tn keyspace.Tenant, streams []logentry.StreamID) (d commitrequest.TenantDrain, ok bool) {
	ok = true
	for _, id := range r.con.set.OfTenantType(tn.TypeID()) {
		def, found := r.con.set.Consumer(id)
		if !found {
			continue
		}
		c, okc := r.consumerOf(id, def.Stream)
		if !okc {
			ok = false
			continue
		}
		if c == nil || c.sched.dropping {
			continue
		}
		t, okt := r.ctenant(c, tn)
		if !okt {
			ok = false
			continue
		}
		if t.has {
			d.Pending += t.stats.PendingCount() + t.stats.InProcess()
			d.DLQ += t.stats.DLQCount
		}
	}
	for _, id := range streams {
		t, okt := r.tenant(r.stream(id), tn)
		if !okt {
			ok = false
			continue
		}
		if t.has {
			d.Scheduled += t.stats.ScheduledCount
		}
	}
	key, err := outboxkey.OutboxSenderStatsKey(tn)
	if err != nil {
		r.err = err
		return d, false
	}
	sender, okSender := r.obStats(key)
	d.Outbox = sender.Count
	return d, ok && okSender && r.err == nil
}

// purgeSender removes the outbox of the sender src. It returns false when
// the run does not have what it needs.
func (r *streamRun) purgeSender(src keyspace.Tenant) bool {
	groupSpan, err := outboxkey.OutboxGroupSpan(src)
	if err != nil {
		r.err = err
		return false
	}
	hourSpan, err := outboxkey.OutboxSenderHourSpan(src)
	if err != nil {
		r.err = err
		return false
	}
	groups, okGroups := r.obScanAll(groupSpan)
	hours, okHours := r.obScanAll(hourSpan)
	if !okGroups || !okHours {
		return false
	}
	var count, size uint64
	for _, kv := range groups {
		k, err := outboxkey.DecodeOutboxMetaKey(kv.Key)
		if err != nil {
			r.err = err
			return false
		}
		meta, err := outboxkey.DecodeOutboxGroupMeta(kv.Value)
		if err != nil {
			r.err = err
			return false
		}
		if !r.purgeGroup(k.Group, meta) {
			return false
		}
		count += meta.PendingCount
		size += meta.PendingBytes
	}
	var live uint64
	for _, kv := range hours {
		k, err := outboxkey.DecodeOutboxMetaKey(kv.Key)
		if err != nil {
			r.err = err
			return false
		}
		n, err := outboxkey.DecodeOutboxCount(kv.Value)
		if err != nil {
			r.err = err
			return false
		}
		if !r.obTakeHourRef(k.Hour, n) {
			return false
		}
		payloads, err := outboxkey.OutboxPayloadSpan(k.Hour, src.Scope())
		if err != nil {
			r.err = err
			return false
		}
		r.kv.clearRange(payloads)
		live += n
	}
	if live != count {
		r.err = fmt.Errorf("the outbox of a sender has %d events in its groups and %d live events in its hours", count, live)
		return false
	}
	if count > 0 && !r.obAddStats(outboxkey.OutboxShardStatsKey(), count, size, true) {
		return false
	}
	span, err := outboxkey.OutboxSenderMetaSpan(src.Scope())
	if err != nil {
		r.err = err
		return false
	}
	r.kv.clearRange(span)
	r.obFlushRetire()
	return r.err == nil
}

// purgeGroup removes the keys of the group g, whose key holds meta, from
// the state of the shard, and keeps the IDs of its first events as events
// whose records the receiver retires.
func (r *streamRun) purgeGroup(g outboxkey.OutboxGroup, meta outboxkey.OutboxGroupMeta) bool {
	span, err := outboxkey.OutboxEntrySpan(g)
	if err != nil {
		r.err = err
		return false
	}
	want := int(min(meta.PendingCount, commitrequest.MaxOutboxEvents))
	head, _, ok := r.obScan(span, want)
	if !ok {
		return false
	}
	ids := make([][16]byte, 0, want)
	for _, kv := range head[:min(len(head), want)] {
		e, err := outboxkey.DecodeOutboxEntry(kv.Value)
		if err != nil {
			r.err = err
			return false
		}
		ids = append(ids, e.EventID)
	}
	grp := &obGroupState{g: g, meta: meta, oldest: meta.OldestEmittedAtMicros}
	return r.obIndexGroup(grp, true) && r.obRetire(g.Dst, ids)
}

// obTakeHourRef takes n events away from the count of the live events of
// the shard in the hour hour. The count stays at 0, as for the removal of
// one event.
func (r *streamRun) obTakeHourRef(hour, n uint64) bool {
	key := outboxkey.OutboxHourRefKey(hour)
	v, found, ok := r.kv.lookup(key)
	if !ok {
		return false
	}
	var have uint64
	if found {
		var err error
		if have, err = outboxkey.DecodeOutboxCount(v); err != nil {
			r.err = err
			return false
		}
	}
	if have < n {
		r.err = fmt.Errorf("the count of the live events of an hour of the outbox is %d, and %d events of a sender in the hour leave", have, n)
		return false
	}
	r.kv.put(key, outboxkey.EncodeOutboxCount(have-n), false)
	return true
}

// purgeReceiver removes the records of the events that the receiver dst
// stored, its cutoffs, and the records of its retired events.
func (r *streamRun) purgeReceiver(dst keyspace.Tenant) {
	inbox, err := outboxkey.InboxDedupSpan(dst.Scope())
	if err != nil {
		r.err = err
		return
	}
	r.kv.clearRange(inbox)
	from := keys.RetiredDedup.Tag()
	for {
		first, _, ok := r.obScan(keyspace.Span{Start: from, End: keys.RetiredDedup.End()}, 1)
		if !ok || len(first) == 0 {
			return
		}
		hour, _, _, err := outboxkey.DecodeRetiredDedupKey(first[0].Key)
		if err != nil {
			r.err = err
			return
		}
		span, err := outboxkey.RetiredDedupSpan(hour, dst.Scope())
		if err != nil {
			r.err = err
			return
		}
		r.kv.clearRange(span)
		from = outboxkey.RetiredDedupGroupSpan(hour).End
	}
}
