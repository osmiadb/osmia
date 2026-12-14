package access

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
func (s *consumerViewState) owner(kt keyspace.Tenant, pos uint64, owner keyspace.StreamOwner) {
	part, err := keyspace.EncodeStreamTenantPart(kt)
	if err != nil {
		s.t.Fatal(err)
	}
	s.keys[string(keyspace.StreamShardMinPosKey(pageStreamID, pos, owner))] = part
}

// live adds the counts of the live events of the tenant kt to the Stream.
func (s *consumerViewState) live(kt keyspace.Tenant, pos uint64) {
	key, err := keyspace.StreamTenantStatsKey(pageStreamID, kt)
	if err != nil {
		s.t.Fatal(err)
	}
	s.keys[string(key)] = keyspace.EncodeStreamTenantStats(keyspace.StreamTenantStats{VisibleCount: 1, MinLivePos: pos})
	s.owner(kt, pos, keyspace.StreamOwnerTenant)
}

// stats adds the counts of the Consumer id for the tenant kt.
func (s *consumerViewState) stats(id uint64, kt keyspace.Tenant, st keyspace.ConsumerTenantStats) {
	key, err := keyspace.ConsumerTenantStatsKey(id, kt)
	if err != nil {
		s.t.Fatal(err)
	}
	s.keys[string(key)] = keyspace.EncodeConsumerTenantStats(st)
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
	s.stats(id, live, keyspace.ConsumerTenantStats{InStream: keyspace.ConsumerBandCounts{PendingCount: 2}})
	s.owner(held, 3, keyspace.StreamOwnerConsumer(id))
	s.stats(id, held, keyspace.ConsumerTenantStats{DLQCount: 1, DLQBytes: 7})
	s.live(both, 20)
	s.owner(both, 1, keyspace.StreamOwnerConsumer(id))
	s.stats(id, both, keyspace.ConsumerTenantStats{OutOfStream: keyspace.ConsumerBandCounts{DeferredCount: 1}})
	s.live(done, 30)
	s.stats(id, done, keyspace.ConsumerTenantStats{SeekEpoch: 4})
	s.owner(others, 2, keyspace.StreamOwnerConsumer(other))
	s.stats(other, others, keyspace.ConsumerTenantStats{DLQCount: 1})
	c := &catalog.Consumer{ID: id, Stream: pageStreamID}

	read := func(tn tenant.Key) map[string]keyspace.ConsumerTenantStats {
		t.Helper()
		got := map[string]keyspace.ConsumerTenantStats{}
		err := ReadConsumerTenants(s.look, pageStatement(t), c, tn, func(ct ConsumerTenant) error {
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
// the read finds.
func TestReadConsumerTotalsSumsTheShards(t *testing.T) {
	s := &consumerViewState{t: t, keys: map[string][]byte{}}
	key := keyspace.ConsumerShardMetaKey(5)
	s.keys[string(key)] = keyspace.EncodeConsumerShardMeta(keyspace.ConsumerShardMeta{ShardInProcessCount: 3, ShardDLQCount: 2, ShardDLQBytes: 20, DroppedUnconsumedCount: 4, DLQDroppedCount: 5, RedrivenCount: 6})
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
	if want := (ConsumerTotals{InflightCount: 6, DLQCount: 4, DLQBytes: 40, DroppedUnconsumedCount: 8, DLQDroppedCount: 10, RedrivenCount: 12}); got != want {
		t.Errorf("the totals of two shards = %+v, want %+v", got, want)
	}
}
