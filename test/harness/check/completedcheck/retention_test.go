package completedcheck

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Retention removes one event of a Stream with two Consumers: the visibility
// indexes of the Stream are deleted once, and each Consumer drops its own
// active state.
func TestStreamRetentionIsExcusedForEachConsumer(t *testing.T) {
	sm := shardmap.Default()
	tn := keyspace.ForTenant(testTenantType, "tp")
	sid := sm.ShardForTenant(testTenantType, "tp")
	const c1, c2, stream ids.ObjectID = 10, 11, 9
	ev, _ := makeUUID(1)
	objects := []ObjectConfig{
		{ID: c1, Kind: ObjectKindConsumer, StreamID: stream, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000},
		{ID: c2, Kind: ObjectKindConsumer, StreamID: stream, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000},
	}
	check := func(t *testing.T, muts []logentry.Mutation) []history.Violation {
		t.Helper()
		return runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sid: {}},
			Objects:        objects,
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 1, muts...)}},
		}).Violations()
	}
	shared := streamRetentionMuts(t, stream, c1, tn, 1)
	secondMeta := logentry.TablePut{Key: consumerkey.ConsumerShardMetaKey(c2), Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{DroppedUnconsumedCount: 1})}

	t.Run("two consumers", func(t *testing.T) {
		muts := append([]logentry.Mutation{
			logentry.TableDelete{Key: activeKey(t, c1, tn, ev)},
			logentry.TableDelete{Key: activeKey(t, c2, tn, ev)},
			secondMeta,
		}, shared...)
		if v := check(t, muts); len(v) != 0 {
			t.Fatalf("unexpected violations: %+v", v)
		}
	})

	// The deleted visibility indexes excuse only a Consumer that counts the
	// event as dropped.
	t.Run("a consumer without a dropped count is not excused", func(t *testing.T) {
		muts := append([]logentry.Mutation{
			logentry.TableDelete{Key: activeKey(t, c1, tn, ev)},
			logentry.TableDelete{Key: activeKey(t, c2, tn, ev)},
		}, shared...)
		if v := check(t, muts); !hasViolation(v, "EV-12", "object 11") {
			t.Fatalf("retention excused a consumer that dropped nothing: %+v", v)
		}
	})

	// Another Consumer holds the event, so the Stream keeps its position and
	// writes no StreamDelete.
	t.Run("position held", func(t *testing.T) {
		muts := append([]logentry.Mutation{logentry.TableDelete{Key: activeKey(t, c1, tn, ev)}}, shared[1:]...)
		if v := check(t, muts); len(v) != 0 {
			t.Fatalf("unexpected violations: %+v", v)
		}
	})

	t.Run("a queue is not excused", func(t *testing.T) {
		muts := append([]logentry.Mutation{logentry.TableDelete{Key: activeKey(t, c1, tn, ev)}}, shared...)
		v := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sid: {}},
			Objects:        []ObjectConfig{{ID: c1, Kind: ObjectKindQueue, StreamID: stream, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000}},
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 1, muts...)}},
		}).Violations()
		if !hasViolation(v, "EV-12", "without writing a 0x02") {
			t.Fatalf("retention excused a queue: %+v", v)
		}
	})

	t.Run("a consumer drops no more than the deleted events", func(t *testing.T) {
		other, _ := makeUUID(2)
		muts := append([]logentry.Mutation{
			logentry.TableDelete{Key: activeKey(t, c1, tn, ev)},
			logentry.TableDelete{Key: activeKey(t, c1, tn, other)},
		}, streamRetentionMuts(t, stream, c1, tn, 2)...)
		if !hasViolation(check(t, muts), "EV-12", "without writing a 0x02") {
			t.Fatal("two settlements were excused by one deleted event")
		}
	})
}

// A CROSS TENANT read of a Consumer whose descriptor is only in the WAL takes
// the tenant type from the source Stream, and matches any tenant without it.
func TestCrossTenantReadOfWALConsumer(t *testing.T) {
	sm := shardmap.Default()
	tn := keyspace.ForTenant(testTenantType, "tp")
	sid := sm.ShardForTenant(testTenantType, "tp")
	const po, stream ids.ObjectID = 10, 9
	const at = 1_700_000_000_000_000
	ev, s := makeUUID(1)
	tbl := map[string]string{}
	rk, rv, tk, sz := putCompletedRecord(t, tbl, po, tn, ev, at, consumerkey.CompletedOutcomeAck)
	writeValidCounts(t, tbl, po, tn, 1, sz, at)

	def := catalog.NewStream(catalog.ObjectID(stream))
	def.Schema.Columns = []catalog.Column{{ID: 1, Name: "g", Type: types.NominalOf(types.NominalTarget{ID: ids.ObjectID(testTenantType), Schema: "public", Name: "h_tenant", IsTenant: true}, types.Of(types.String))}}
	def.Schema.MaxColumnID = 1
	def.Schema.TenantColumn = 1
	def.Schema.TenantType = testTenantType
	value, err := catalog.EncodeDescriptor(def)
	if err != nil {
		t.Fatal(err)
	}
	streamPut := logentry.TablePut{Key: catalog.DescriptorKey(catalog.ObjectID(stream)), Value: value}

	check := func(t *testing.T, tenant string, first ...logentry.Mutation) []history.Violation {
		t.Helper()
		cols := []history.Column{{Name: "_event_id"}, {Name: "_outcome"}, {Name: "g"}}
		muts := append(first, descMut(t, po, stream, 60_000_000, 1<<20))
		return runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tbl}},
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {
				mustEncodeEntry(t, 1, muts...),
				mustEncodeEntry(t, 2, logentry.TableDelete{Key: activeKey(t, po, tn, ev)}, logentry.TablePut{Key: rk, Value: rv}, logentry.TablePut{Key: tk}),
			}},
			Reads: []CompletedReadCheck{{ObjectID: po, CrossTenant: true, TenantColumn: "g", Op: history.Op{ID: 1, Invoked: 0, Ended: 1, Outcome: history.OK,
				Response: &history.Response{Results: []history.StepResult{{Columns: cols, Rows: [][]history.Value{{history.UUIDValue(s), history.StringValue("ACK"), history.StringValue(tenant)}}}}}}}},
		}).Violations()
	}

	t.Run("unknown tenant type", func(t *testing.T) {
		if v := check(t, "tp"); len(v) != 0 {
			t.Fatalf("unexpected violations: %+v", v)
		}
	})
	t.Run("tenant type of the stream", func(t *testing.T) {
		if v := check(t, "tp", streamPut); len(v) != 0 {
			t.Fatalf("unexpected violations: %+v", v)
		}
		if !hasViolation(check(t, "other", streamPut), "EV-12", "unknown or fabricated") {
			t.Fatal("a row with the tenant of no record passed")
		}
	})
}

// A purged tenant that writes again after the purge keeps its tenant key in
// compacted storage, whatever it writes.
func TestSE8ReusedTenantWithoutCompletedRecords(t *testing.T) {
	sm := shardmap.Default()
	tn := keyspace.ForTenant(testTenantType, "reused-tenant")
	sid := sm.ShardForTenant(testTenantType, "reused-tenant")
	k, err := streamkey.StreamBySeqKey(9, tn, 1)
	if err != nil {
		t.Fatal(err)
	}
	event, err := logentry.EncodeStreamEvent(logentry.StreamEvent{HasTenant: true, TenantTypeID: testTenantType, Tenant: "reused-tenant"})
	if err != nil {
		t.Fatal(err)
	}
	marker := []byte("pre-purge-marker")
	check := func(t *testing.T, lsn logentry.LSN, m logentry.Mutation, blob []byte) []history.Violation {
		t.Helper()
		return runCheck(t, Input{
			ShardMap:          sm,
			LayersByShard:     map[ids.ShardID]history.Model{sid: {}},
			CommitsByShard:    map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, lsn, m)}},
			PurgedTenants:     []PurgedTenantSpec{{Tenant: tn, TenantID: "reused-tenant", ShardID: sid, PurgeLSN: opt.Some(logentry.LSN(5)), PrePurgeMarkers: [][]byte{marker}}},
			CompactedRawBytes: map[ids.ShardID][]byte{sid: blob},
		}).Violations()
	}
	put := logentry.TablePut{Key: k, Value: []byte("x")}
	for name, m := range map[string]logentry.Mutation{
		"table put":     put,
		"stream append": logentry.StreamAppend{Stream: 9, Position: 1, Events: [][]byte{event}},
	} {
		t.Run(name, func(t *testing.T) {
			if v := check(t, 7, m, k); len(v) != 0 {
				t.Fatalf("unexpected violations: %+v", v)
			}
			if !hasViolation(check(t, 7, m, append(append([]byte(nil), k...), marker...)), "SE-8", "pre-purge marker") {
				t.Fatal("a pre-purge marker of a reused tenant passed")
			}
		})
	}
	t.Run("write before the purge", func(t *testing.T) {
		if !hasViolation(check(t, 3, put, k), "SE-8", "encoded tenant key bytes") {
			t.Fatal("tenant key bytes of a tenant that was not reused passed")
		}
	})
}
