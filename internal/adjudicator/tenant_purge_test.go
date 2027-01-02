package adjudicator

import (
	"bytes"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// purgeOf returns the TenantPurge of the tenant tn.
func purgeOf(tn keyspace.Tenant, requireDrained bool) commitrequest.TenantPurge {
	id, _ := tn.ID()
	return commitrequest.TenantPurge{TenantTypeID: tn.TypeID(), Tenant: id, RequireDrained: requireDrained}
}

func notTenantKey(*testing.T, []byte, keyspace.Tenant) bool { return false }

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var tenantKeyChecks = keys.NewTable(keys.Cases[func(t *testing.T, key []byte, tn keyspace.Tenant) bool]{
	OutboxMeta: func(t *testing.T, key []byte, tn keyspace.Tenant) bool {
		span, err := outboxkey.OutboxSenderMetaSpan(tn.Scope())
		if err != nil {
			t.Fatal(err)
		}
		return span.Contains(key)
	},
	OutboxPayload: func(t *testing.T, key []byte, tn keyspace.Tenant) bool {
		_, g, _, err := outboxkey.DecodeOutboxPayloadKey(key)
		if err != nil {
			t.Fatal(err)
		}
		return g.Src == tn
	},
	InboxDedup: func(t *testing.T, key []byte, tn keyspace.Tenant) bool {
		k, err := outboxkey.DecodeInboxDedupKey(key)
		if err != nil {
			t.Fatal(err)
		}
		return k.Dst == tn
	},
	RetiredDedup: func(t *testing.T, key []byte, tn keyspace.Tenant) bool {
		_, dst, _, err := outboxkey.DecodeRetiredDedupKey(key)
		if err != nil {
			t.Fatal(err)
		}
		return dst == tn
	},
	TableRow:          notTenantKey,
	IndexEntry:        notTenantKey,
	UniqueEntry:       notTenantKey,
	AutoIncrement:     notTenantKey,
	IdempotencyKey:    notTenantKey,
	Job:               notTenantKey,
	StatementStats:    notTenantKey,
	Descriptor:        notTenantKey,
	Name:              notTenantKey,
	IdCounter:         notTenantKey,
	ConsumerState:     notTenantKey,
	Role:              notTenantKey,
	Grant:             notTenantKey,
	Token:             notTenantKey,
	Issuer:            notTenantKey,
	TokenHash:         notTenantKey,
	ClusterState:      notTenantKey,
	StreamEnd:         notTenantKey,
	ColumnarPart:      notTenantKey,
	ColumnarWatermark: notTenantKey,
	ShardMap:          notTenantKey,
	RowIdCounter:      notTenantKey,
	RowIdMap:          notTenantKey,
	ColumnarMark:      notTenantKey,
	StreamEvent:       notTenantKey,
	StreamMeta:        notTenantKey,
	ScheduleState:     notTenantKey,
	TenantFence:       notTenantKey,
	ControlState:      notTenantKey,
	EventEntry:        notTenantKey,
	EventMeta:         notTenantKey,
	DatabaseId:        notTenantKey,
	TenantStats:       notTenantKey,
	JobProgress:       notTenantKey,
	TenantJob:         notTenantKey,
	TableJobLease:     notTenantKey,
	ActiveDmlJob:      notTenantKey,
	JobData:           notTenantKey,
	RowCell:           notTenantKey,
	StampSigningKey:   notTenantKey,
})

// ofTenant reports whether the key of the state of EMIT ASYNC INTO is a key
// of tn: a key of its outbox as a sender, a payload of an event of it, a
// record of an event that it received, or a record of a retired event of
// it.
func ofTenant(t *testing.T, key []byte, tn keyspace.Tenant) bool {
	t.Helper()
	kind, _ := keys.KindOf(key)
	return tenantKeyChecks.Get(kind)(t, key, tn)
}

// A TenantPurge removes the outbox of its tenant as a sender, in each hour
// of its events, with the counts of the shard that hold them, and the
// records of the events that the tenant received, in inbox_dedup and in
// each hour of retired_dedup. It keeps the first 256 events of each group
// to retire, and leaves the state of another tenant as it was.
func TestTenantPurgeRemovesTheStateOfEmitAsyncOfItsTenant(t *testing.T) {
	snd, oth := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
	var ops []commitrequest.StreamOp
	for range 300 {
		ops = append(ops, snd.emitTo(shopT, outboxTarget, 64))
	}
	snd.must(t, acme, time.Time{}, ops...)
	snd.clk.add(time.Hour)
	other := snd.emitTo(beta, outboxTarget+1, 64)
	snd.must(t, acme, time.Time{}, other, snd.emitTo(beta, outboxTarget+1, 64), snd.emitTo(beta, outboxTarget+1, 64))
	snd.must(t, beta, time.Time{}, snd.emitTo(shopT, outboxTarget, 64), snd.emitTo(shopT, outboxTarget, 64))

	// acme and beta receive events from another shard, and each retires
	// the record of one of them in another hour.
	for _, dst := range []keyspace.Tenant{acme, beta} {
		e := oth.must(t, shopT, time.Time{}, oth.emitTo(dst, outboxTarget, 32), oth.emitTo(dst, outboxTarget, 32))
		d := deliverOf(t, oth, outboxkey.OutboxGroup{Src: shopT, Dst: dst, Target: outboxTarget}, 2, commitrequest.StreamLimits{})
		snd.must(t, global, e.CommitTime.Add(time.Microsecond), d)
		snd.must(t, global, time.Time{}, commitrequest.OutboxRetireDedup{Dst: dst, EventIDs: [][16]byte{d.Events[0].Event.EventID}})
	}
	snd.clk.add(time.Hour)
	if n := len(slices.Collect(maps.Keys(snd.state()))); n == 0 {
		t.Fatal("the shard has no state of EMIT ASYNC INTO before the purge")
	}
	before := snd.state()
	retired := len(pendingRetire(t, before))

	snd.must(t, acme, time.Time{}, purgeOf(acme, false))
	after := snd.state()
	held := checkOutbox(t, after)
	if len(held) != 2 || held[0].g.Src != beta || held[1].g.Src != beta {
		t.Fatalf("the outbox holds %+v after the purge of acme, want the 2 events of beta", held)
	}
	for k, v := range after {
		if ofTenant(t, []byte(k), acme) {
			t.Errorf("the purge of acme left its key %x", k)
		}
		if old, ok := before[k]; ok && ofTenant(t, []byte(k), beta) && !bytes.Equal(old, v) {
			t.Errorf("the purge of acme changed the key %x of beta", k)
		}
	}
	for k := range before {
		if _, ok := after[k]; !ok && ofTenant(t, []byte(k), beta) {
			t.Errorf("the purge of acme deleted the key %x of beta", k)
		}
	}
	ids := pendingRetire(t, after)[retired:]
	if len(ids) != 256+3 || !slices.Contains(ids, ops[0].(commitrequest.OutboxEmit).Payload.EventID) || slices.Contains(ids, ops[256].(commitrequest.OutboxEmit).Payload.EventID) || !slices.Contains(ids, other.Payload.EventID) {
		t.Fatalf("the purge keeps %d events to retire, want the first 256 of one group and the 3 of the other", len(ids))
	}
}

// A TenantPurge works in the order of the operations of its request: it
// removes the events that an OutboxEmit before it added, and keeps the
// events of an OutboxEmit after it. A TenantPurge with RequireDrained
// after them fails with TENANT_NOT_DRAINED and the events of the outbox.
func TestTenantPurgeFollowsTheOrderOfItsRequest(t *testing.T) {
	snd := newOutboxEnv("shard_1", 0)
	snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 64), snd.emitTo(shopT, outboxTarget+1, 64))
	keep := snd.emitTo(shopT, outboxTarget, 64)
	snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 64), purgeOf(acme, false), keep)
	held := checkOutbox(t, snd.state())
	if len(held) != 1 || held[0].entry.EventID != keep.Payload.EventID {
		t.Fatalf("the outbox holds %+v, want the event emitted after the purge", held)
	}

	_, err := snd.do(t, acme, time.Time{}, purgeOf(acme, false), snd.emitTo(shopT, outboxTarget, 64), snd.emitTo(beta, outboxTarget, 64), purgeOf(acme, true))
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.TenantNotDrained {
		t.Fatalf("a purge that requires a drained tenant after two emits = %v, want TENANT_NOT_DRAINED", err)
	}
	category, _ := e.Value(reasons.MetadataPendingCategory)
	count, _ := e.Value(reasons.MetadataPendingCount)
	if category != "outbox" || count != "2" {
		t.Errorf("TENANT_NOT_DRAINED has the pendingCategory %q and the pendingCount %q, want outbox and 2", category, count)
	}
	if held := checkOutbox(t, snd.state()); len(held) != 1 {
		t.Fatalf("the failed request changed the outbox to %+v", held)
	}
	snd.must(t, acme, time.Time{}, purgeOf(acme, false), purgeOf(acme, true))
	if held := checkOutbox(t, snd.state()); len(held) != 0 {
		t.Fatalf("the outbox holds %+v after the purge", held)
	}
	snd.must(t, acme, time.Time{}, purgeOf(acme, true))
}

// Two TenantPurge of one request write the events to retire of a receiver
// under the one LSN of the request. The key keeps the events of both: the
// event that the first purge removed, and the event that the second purge
// removed after an OutboxEmit between them.
func TestTenantPurgeTwiceInARequestKeepsTheEventsToRetireOfBoth(t *testing.T) {
	snd := newOutboxEnv("shard_1", 0)
	first := snd.emitTo(beta, outboxTarget, 64)
	snd.must(t, acme, time.Time{}, first)
	second := snd.emitTo(beta, outboxTarget, 64)
	snd.must(t, acme, time.Time{}, purgeOf(acme, false), second, purgeOf(acme, false))
	if held := checkOutbox(t, snd.state()); len(held) != 0 {
		t.Fatalf("the outbox holds %+v after the purges", held)
	}
	ids := pendingRetire(t, snd.state())
	if len(ids) != 2 || !slices.Contains(ids, first.Payload.EventID) || !slices.Contains(ids, second.Payload.EventID) {
		t.Fatalf("the shard keeps %d events to retire, want the event of each purge", len(ids))
	}
}
