package outboxstage

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// CheckTenantPurge fails when p names a tenant that an outbox key cannot hold.
func CheckTenantPurge(p commitrequest.TenantPurge) error {
	if p.Tenant == "" {
		return fmt.Errorf("purges a tenant with an empty tenant ID")
	}
	if _, err := outboxkey.OutboxMetaPrefix(keyspace.ForTenant(p.TenantTypeID, p.Tenant)); err != nil {
		return fmt.Errorf("purges a tenant that a key cannot hold: %w", err)
	}
	return nil
}

// WantTenantPurge records the initial preload keys for op.
func WantTenantPurge(l *kvstage.Loads, op commitrequest.TenantPurge) {
	tn := keyspace.ForTenant(op.TenantTypeID, op.Tenant)
	if key, err := outboxkey.OutboxSenderStatsKey(tn); err == nil {
		l.WantPoint(key)
	}
	l.WantPoint(outboxkey.OutboxShardStatsKey())
}

// SenderCount returns the number of undelivered outbox events sent by tn.
func (d *Decider) SenderCount(tn keyspace.Tenant) kvstage.Step[uint64] {
	key, err := outboxkey.OutboxSenderStatsKey(tn)
	if err != nil {
		return kvstage.Fault[uint64](err)
	}
	stats, ab, ok := d.obStats(key).Unwrap()
	if !ok {
		return ab.Into[uint64]()
	}
	return kvstage.Ready(stats.Count)
}

// PurgeSender removes the outbox metadata, payloads, and shard references of
// sender src, keeping the first commitrequest.MaxOutboxEvents event IDs per
// group for receiver retirement.
func (d *Decider) PurgeSender(src keyspace.Tenant) kvstage.Step[struct{}] {
	groupSpan, err := outboxkey.OutboxGroupSpan(src)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	hourSpan, err := outboxkey.OutboxSenderHourSpan(src)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	var g kvstage.PreloadGather
	groups, ab, ok := kvstage.Gather(&g, d.obScanAll(groupSpan))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	hours, ab, ok := kvstage.Gather(&g, d.obScanAll(hourSpan))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	var count, size uint64
	for _, kv := range groups {
		k, err := outboxkey.DecodeOutboxMetaKey(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		meta, err := outboxkey.DecodeOutboxGroupMeta(kv.Value)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if _, ab, ok := d.purgeGroup(k.Group, meta).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		count += meta.PendingCount
		size += meta.PendingBytes
	}
	var live uint64
	for _, kv := range hours {
		k, err := outboxkey.DecodeOutboxMetaKey(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		n, err := outboxkey.DecodeOutboxCount(kv.Value)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if _, ab, ok := d.obTakeHourRef(k.Hour, n).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		payloads, err := outboxkey.OutboxPayloadSpan(uint64(k.Hour), src.Scope())
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		d.stage.ClearRange(payloads)
		live += n
	}
	if live != count {
		return kvstage.Fault[struct{}](fmt.Errorf("the outbox of a sender has %d events in its groups and %d live events in its hours", count, live))
	}
	if count > 0 {
		if _, ab, ok := d.obAddStats(outboxkey.OutboxShardStatsKey(), count, size, true).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	span, err := outboxkey.OutboxSenderMetaSpan(src.Scope())
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	d.stage.ClearRange(span)
	if err := d.obFlushRetire(); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

// purgeGroup removes g's shard index keys and records up to MaxOutboxEvents
// event IDs for retirement.
func (d *Decider) purgeGroup(g outboxkey.OutboxGroup, meta outboxkey.OutboxGroupMeta) kvstage.Step[struct{}] {
	span, err := outboxkey.OutboxEntrySpan(g)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	want := int(min(meta.PendingCount, commitrequest.MaxOutboxEvents))
	head, _, step := d.obScan(span, want)
	if _, ab, ok := step.Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	ids := make([][16]byte, 0, want)
	for _, kv := range head[:min(len(head), want)] {
		e, err := outboxkey.DecodeOutboxEntry(kv.Value)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		ids = append(ids, e.EventID)
	}
	grp := &obGroupState{g: g, meta: meta, oldest: meta.OldestEmittedAtMicros}
	if err := d.obIndexGroup(grp, true); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if err := d.obRetire(g.Dst, ids); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

// obTakeHourRef subtracts n live events from the shard hour reference count,
// leaving a zero count key in place for sweep.
func (d *Decider) obTakeHourRef(hour outboxkey.HourBucket, n uint64) kvstage.Step[struct{}] {
	key := outboxkey.OutboxHourRefKey(hour)
	val, ab, ok := d.stage.Lookup(key).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	var have uint64
	if v, found := val.Get(); found {
		var err error
		if have, err = outboxkey.DecodeOutboxCount(v); err != nil {
			return kvstage.Fault[struct{}](err)
		}
	}
	if have < n {
		return kvstage.Fault[struct{}](fmt.Errorf("the count of the live events of an hour of the outbox is %d, and %d events of a sender in the hour leave", have, n))
	}
	d.stage.Put(key, outboxkey.EncodeOutboxCount(have-n), false)
	return kvstage.Ready(struct{}{})
}

// PurgeReceiver removes inbox_dedup and retired_dedup entries of receiver dst.
func (d *Decider) PurgeReceiver(dst keyspace.Tenant) kvstage.Step[struct{}] {
	inbox, err := outboxkey.InboxDedupSpan(dst.Scope())
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	d.stage.ClearRange(inbox)
	from := keys.RetiredDedup.Tag()
	for {
		first, _, step := d.obScan(keyspace.Span{Start: from, End: keys.RetiredDedup.End()}, 1)
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if len(first) == 0 {
			return kvstage.Ready(struct{}{})
		}
		hour, _, _, err := outboxkey.DecodeRetiredDedupKey(first[0].Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		span, err := outboxkey.RetiredDedupSpan(uint64(hour), dst.Scope())
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		d.stage.ClearRange(span)
		from = outboxkey.RetiredDedupGroupSpan(uint64(hour)).End
	}
}
