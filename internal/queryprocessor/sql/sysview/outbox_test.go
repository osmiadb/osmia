package sysview

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// putGroup writes the keys of the group g with meta to s: its counts under
// its sender, its key by its receiver, and an oldest event entry and payload
// whose emitted date is date.
func (s *state) putGroup(t *testing.T, g outboxkey.OutboxGroup, meta outboxkey.OutboxGroupMeta, date ids.EpochMicros) {
	t.Helper()
	key, err := outboxkey.OutboxGroupKey(g)
	if err != nil {
		t.Fatal(err)
	}
	value, err := outboxkey.EncodeOutboxGroupMeta(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(key, value); err != nil {
		t.Fatal(err)
	}
	if key, err = outboxkey.OutboxDestIndexKey(g); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(key, []byte{}); err != nil {
		t.Fatal(err)
	}
	var eventID [16]byte
	eventID[15] = 1
	hour, ok := outboxkey.OutboxHour(meta.OldestEmittedAtMicros)
	if !ok {
		t.Fatalf("OutboxHour(%d): invalid stamp", meta.OldestEmittedAtMicros)
	}
	pos := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1, EmitOrdinal: 0}
	ekey, err := outboxkey.OutboxEntryKey(g, pos)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ekey, outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{
		EmitHour:        hour,
		EmittedAtMicros: meta.OldestEmittedAtMicros,
		EventID:         eventID,
	})); err != nil {
		t.Fatal(err)
	}
	pkey, err := outboxkey.OutboxPayloadKey(hour, g, pos)
	if err != nil {
		t.Fatal(err)
	}
	var emittedDate opt.Val[ids.EpochMicros]
	if date != meta.OldestEmittedAtMicros.EpochMicros() {
		emittedDate = opt.Some(date)
	}
	pval, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{
		OriginShardID:   "shard_1",
		EventID:         eventID,
		EmittedAtMicros: meta.OldestEmittedAtMicros,
		EmittedDate:     emittedDate,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(pkey, pval); err != nil {
		t.Fatal(err)
	}
}

// system.outbox has a row for each group of the events of EMIT ASYNC INTO of
// each shard, in the order of the shards and of the keys of the groups by
// their receiver, with the counts of the group and the reason of its last
// try that the server keeps. The Global Shard as a sender and a global
// target have NULL as their tenant, and a sender of a tenant type that was
// dropped has the ID of the type, which is not NULL.
func TestSystemOutboxShowsTheGroupsOfEachShard(t *testing.T) {
	shard1, global := newState(), newState()
	for _, s := range []*state{shard1, global} {
		s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
		s.tenantType(t)
	}
	a := keyspace.ForTenant(typestest.TenantTypeID, "a")
	gone := keyspace.ForTenant(99, "x")
	toGlobal := outboxkey.OutboxGroup{Src: a, Dst: keyspace.NoTenant(), Target: 5}
	fromGone := outboxkey.OutboxGroup{Src: gone, Dst: a, Target: 6}
	fromGlobal := outboxkey.OutboxGroup{Src: keyspace.NoTenant(), Dst: a, Target: 6}
	shard1.putGroup(t, toGlobal, outboxkey.OutboxGroupMeta{PendingCount: 2, PendingBytes: 200, OldestEmittedAtMicros: 1_000_000, TargetKind: outboxkey.OutboxTargetQueue, TargetSchema: "public", TargetName: "jobs"}, 1_000_000)
	shard1.putGroup(t, fromGone, outboxkey.OutboxGroupMeta{PendingCount: 1, PendingBytes: 64, OldestEmittedAtMicros: 9_000_000, TargetKind: outboxkey.OutboxTargetStream, TargetSchema: "public", TargetName: "events"}, 3_000_000)
	global.putGroup(t, fromGlobal, outboxkey.OutboxGroupMeta{PendingCount: 1, PendingBytes: 70, OldestEmittedAtMicros: 2_000_000, TargetKind: outboxkey.OutboxTargetStream, TargetSchema: "public", TargetName: "events"}, 2_000_000)
	shards := []struct {
		id string
		s  *state
	}{{"global", global}, {"shard_1", shard1}}
	c := shard1.crossContext(t)
	// The keys of a sender are on the shard of the sender alone.
	c.Look = func(lower, upper []byte, fn func(key, value []byte) error) error {
		if err := global.scan(lower, upper, fn); err != nil {
			return err
		}
		return shard1.scan(lower, upper, fn)
	}
	c.SystemShardLookup = func(lower, upper []byte, fn func(shardID ids.ShardID, key, value []byte) error) error {
		for _, sh := range shards {
			if err := sh.s.scan(lower, upper, func(key, value []byte) error { return fn(ids.ShardID(sh.id), key, value) }); err != nil {
				return err
			}
		}
		return nil
	}
	c.Server.OutboxLastError = func(shardID ids.ShardID, g outboxkey.OutboxGroup) (string, bool) {
		return "TENANT_FENCED", shardID == "shard_1" && g == fromGone
	}
	got := read(t, systemviews.Outbox, c)
	want := []string{
		"'global' | NULL | NULL | 'STREAM' | 'public' | 'events' | 'public.tk_string' | 'a' | 1 | 70 | TIMESTAMP 2000000 µs | NULL",
		"'shard_1' | '#99' | 'x' | 'STREAM' | 'public' | 'events' | 'public.tk_string' | 'a' | 1 | 64 | TIMESTAMP 3000000 µs | 'TENANT_FENCED'",
		"'shard_1' | 'public.tk_string' | 'a' | 'QUEUE' | 'public' | 'jobs' | NULL | NULL | 2 | 200 | TIMESTAMP 1000000 µs | NULL",
	}
	if !slices.Equal(got, want) {
		t.Errorf("system.outbox has the rows\n%q\nwant\n%q", got, want)
	}
}
