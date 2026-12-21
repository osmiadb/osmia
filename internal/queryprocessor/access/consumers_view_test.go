package access

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// consumerViewState is the state of a Stream and of its Consumer 5 on one
// shard, in keys.
type consumerViewState struct {
	t    *testing.T
	keys map[string][]byte
}

// look reads the keys of s from lower up to upper, in their order.
func (s *consumerViewState) look(lower, upper []byte, fn func(key, value []byte) error) error {
	var in []string
	for k := range s.keys {
		if k >= string(lower) && k < string(upper) {
			in = append(in, k)
		}
	}
	slices.Sort(in)
	for _, k := range in {
		if err := fn([]byte(k), s.keys[k]); err != nil {
			return err
		}
	}
	return nil
}

// owner adds the key of the lowest position pos of the owner of the
// tenant kt of the Stream pageStreamID.
func (s *consumerViewState) owner(kt keyspace.Tenant, pos uint64, owner streamkey.StreamOwner) {
	part, err := streamkey.EncodeStreamTenantPart(kt)
	if err != nil {
		s.t.Fatal(err)
	}
	s.keys[string(streamkey.StreamShardMinPosKey(pageStreamID, ids.StreamPos(pos), owner))] = part
}

// live adds the counts of the live events of the tenant kt to the Stream.
func (s *consumerViewState) live(kt keyspace.Tenant, pos uint64) {
	key, err := streamkey.StreamTenantStatsKey(pageStreamID, kt)
	if err != nil {
		s.t.Fatal(err)
	}
	s.keys[string(key)] = streamkey.EncodeStreamTenantStats(streamkey.StreamTenantStats{VisibleCount: 1, MinLivePos: ids.StreamPos(pos)})
	s.owner(kt, pos, streamkey.StreamOwnerTenant)
}

// stats adds the counts of the Consumer id for the tenant kt.
func (s *consumerViewState) stats(id uint64, kt keyspace.Tenant, st consumerkey.ConsumerTenantStats) {
	key, err := consumerkey.ConsumerTenantStatsKey(ids.ObjectID(id), kt)
	if err != nil {
		s.t.Fatal(err)
	}
	s.keys[string(key)] = consumerkey.EncodeConsumerTenantStats(st)
}

// The tenants of a Consumer are the tenants with live events in its Stream
// and the tenants whose positions it holds, each once, with the counts of
// the Consumer for the tenant. A tenant whose events the Consumer finished,
// and a tenant whose positions another Consumer holds, have no row. A read
// of one tenant reads its counts alone.
func TestReadConsumerTenantsFindsEachTenantOnce(t *testing.T) {
	s := &consumerViewState{t: t, keys: map[string][]byte{}}
	const id, other = 5, 6
	live, held, both, done, others := keyspace.ForTenant(typestest.TenantTypeID, "live"), keyspace.ForTenant(typestest.TenantTypeID, "held"), keyspace.ForTenant(typestest.TenantTypeID, "both"), keyspace.ForTenant(typestest.TenantTypeID, "done"), keyspace.ForTenant(typestest.TenantTypeID, "others")
	s.live(live, 10)
	s.stats(id, live, consumerkey.ConsumerTenantStats{InStream: consumerkey.ConsumerBandCounts{PendingCount: 2}})
	s.owner(held, 3, streamkey.StreamOwnerConsumer(id))
	s.stats(id, held, consumerkey.ConsumerTenantStats{DLQCount: 1, DLQBytes: 7})
	s.live(both, 20)
	s.owner(both, 1, streamkey.StreamOwnerConsumer(id))
	s.stats(id, both, consumerkey.ConsumerTenantStats{OutOfStream: consumerkey.ConsumerBandCounts{DeferredCount: 1}})
	s.live(done, 30)
	s.stats(id, done, consumerkey.ConsumerTenantStats{SeekEpoch: 4})
	s.owner(others, 2, streamkey.StreamOwnerConsumer(other))
	s.stats(other, others, consumerkey.ConsumerTenantStats{DLQCount: 1})

	read := func(tn tenant.Key) map[string]consumerkey.ConsumerTenantStats {
		t.Helper()
		got := map[string]consumerkey.ConsumerTenantStats{}
		err := ReadConsumerTenants(s.look, pageStatement(t), id, pageStreamID, tn, func(ct ConsumerTenant) error {
			name, _ := ct.Tenant.ID()
			if _, dup := got[name]; dup {
				t.Errorf("the tenant %s has two rows", name)
			}
			got[name] = ct.Stats
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	all := read(tenant.Key{})
	if len(all) != 3 || all["live"].PendingCount() != 2 || all["held"].DLQBytes != 7 || all["both"].InProcess() != 1 {
		t.Errorf("the tenants of the Consumer = %+v, want live, held, and both with their counts", all)
	}
	held1, err := tenant.Parse(typestest.TenantTypeID, "held", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	one := read(held1)
	if len(one) != 1 || one["held"].DLQCount != 1 {
		t.Errorf("the read of the tenant held = %+v, want its counts alone", one)
	}
}

// The totals of a Consumer sum the counts of the Consumer of each shard that
// the read finds, and the bytes that the limits of the DLQ of each count.
func TestReadConsumerTotalsSumsTheShards(t *testing.T) {
	s := &consumerViewState{t: t, keys: map[string][]byte{}}
	key := consumerkey.ConsumerShardMetaKey(5)
	s.keys[string(key)] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{ShardInProcessCount: 3, ShardDLQCount: 2, ShardDLQBytes: 20, DroppedUnconsumedCount: 4, DLQDroppedCount: 5, RedrivenCount: 6,
		ShardInStreamRedrivenBytes: 3, ShardOutOfStreamBytes: 1,
	})
	twice := func(lower, upper []byte, fn func(key, value []byte) error) error {
		if err := s.look(lower, upper, fn); err != nil {
			return err
		}
		return s.look(lower, upper, fn)
	}
	got, err := ReadConsumerTotals(twice, pageStatement(t), 5)
	if err != nil {
		t.Fatal(err)
	}
	if want := (ConsumerTotals{DLQCount: 4, DLQBytes: 40, HeldBytes: 48, DroppedUnconsumedCount: 8, DLQDroppedCount: 10, RedrivenCount: 12}); got != want {
		t.Errorf("the totals of two shards = %+v, want %+v", got, want)
	}
}

// The tenants of a Queue are the tenants with events that it keeps, visible
// or scheduled, and the tenants whose events it holds, each once, with the
// counts of their events and of their deliveries. A tenant with no event
// left has no row, and a read of one tenant reads its counts alone.
func TestReadQueueTenantsFindsEachTenantOnce(t *testing.T) {
	s := &consumerViewState{t: t, keys: map[string][]byte{}}
	const id = pageStreamID
	tk := func(name string) keyspace.Tenant { return keyspace.ForTenant(typestest.TenantTypeID, name) }
	live, scheduled, held, both, done := tk("live"), tk("scheduled"), tk("held"), tk("both"), tk("done")
	s.live(live, 10)
	s.stats(id, live, consumerkey.ConsumerTenantStats{InStream: consumerkey.ConsumerBandCounts{PendingCount: 1}})
	key, err := streamkey.StreamTenantStatsKey(id, scheduled)
	if err != nil {
		t.Fatal(err)
	}
	s.keys[string(key)] = streamkey.EncodeStreamTenantStats(streamkey.StreamTenantStats{ScheduledCount: 2, ScheduledBytes: 8, NextScheduledAt: 50, MinLivePos: 15})
	s.owner(scheduled, 15, streamkey.StreamOwnerTenant)
	s.owner(held, 3, streamkey.StreamOwnerConsumer(id))
	s.stats(id, held, consumerkey.ConsumerTenantStats{DLQCount: 1, DLQBytes: 7})
	s.live(both, 20)
	s.owner(both, 1, streamkey.StreamOwnerConsumer(id))
	s.stats(id, both, consumerkey.ConsumerTenantStats{InStream: consumerkey.ConsumerBandCounts{DeliveringCount: 1}, DLQCount: 1})
	s.owner(done, 30, streamkey.StreamOwnerConsumer(id))
	s.stats(id, done, consumerkey.ConsumerTenantStats{SeekEpoch: 4})

	read := func(tn tenant.Key) map[string]QueueTenant {
		t.Helper()
		got := map[string]QueueTenant{}
		err := ReadQueueTenants(s.look, pageStatement(t), id, tn, func(qt QueueTenant) error {
			name, _ := qt.Tenant.ID()
			if _, dup := got[name]; dup {
				t.Errorf("the tenant %s has two rows", name)
			}
			if kt, ok := qt.Events.Tenant.Get(); !ok || kt != qt.Tenant {
				t.Errorf("the events of the tenant %s name the tenant %+v", name, qt.Events.Tenant)
			}
			got[name] = qt
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	all := read(tenant.Key{})
	if len(all) != 4 || all["live"].Delivery.PendingCount() != 1 || all["live"].Events.EventCount != 1 ||
		all["scheduled"].Events.ScheduledCount != 2 || all["scheduled"].Events.SizeBytes != 8 || all["scheduled"].Delivery.PendingCount() != 0 ||
		all["held"].Delivery.DLQBytes != 7 || all["held"].Events.EventCount != 0 ||
		all["both"].Delivery.InProcess() != 1 || all["both"].Events.EventCount != 1 {
		t.Errorf("the tenants of the Queue = %+v, want live, scheduled, held, and both with their counts", all)
	}
	held1, err := tenant.Parse(typestest.TenantTypeID, "held", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	if one := read(held1); len(one) != 1 || one["held"].Delivery.DLQCount != 1 {
		t.Errorf("the read of the tenant held = %+v, want its counts alone", one)
	}
}
