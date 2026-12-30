package completedcheck

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

const testTenantType ids.TenantTypeID = 1

func mustEncodeEntry(t *testing.T, lsn logentry.LSN, muts ...logentry.Mutation) history.Commit {
	t.Helper()
	b, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: ids.StampOf(time.Unix(1_700_000_000, 0).UTC()),
		Mutations:  muts,
	})
	if err != nil {
		t.Fatal(err)
	}
	return history.Commit{LSN: lsn, Data: b}
}

func makeUUID(n byte) ([16]byte, string) {
	id := [16]byte{0x01, 0x95, 0x12, 0xef, 0, 0, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, n}
	s := fmt.Sprintf("%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
		id[0], id[1], id[2], id[3], id[4], id[5], id[6], id[7], id[8], id[9], id[10], id[11], id[12], id[13], id[14], id[15])
	return id, s
}

func twoShardTenants(sm shardmap.Map) (tA, tB keyspace.Tenant, sA, sB ids.ShardID) {
	tA = keyspace.ForTenant(testTenantType, "tenant-a")
	sA = sm.ShardForTenant(testTenantType, "tenant-a")
	for i := range 1000 {
		name := fmt.Sprintf("tenant-b-%d", i)
		s := sm.ShardForTenant(testTenantType, name)
		if s != sA {
			return tA, keyspace.ForTenant(testTenantType, name), sA, s
		}
	}
	panic("failed to find two tenants on distinct shards")
}

func putCompletedRecord(t *testing.T, tbl map[string]string, objID ids.ObjectID, tn keyspace.Tenant, evID [16]byte, at ids.EpochMicros, outcome consumerkey.CompletedOutcome) (recKey, recVal, timeKey []byte, sz uint64) {
	t.Helper()
	var err error
	recKey, err = consumerkey.CompletedRecordKey(objID, tn, evID)
	if err != nil {
		t.Fatal(err)
	}
	recVal, err = consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{
		Seq:          1,
		CompletedAt:  at,
		Outcome:      outcome,
		DeliverCount: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	timeKey, err = consumerkey.CompletedByTimeKey(objID, tn, at, evID)
	if err != nil {
		t.Fatal(err)
	}
	sz, err = consumerkey.CompletedRecordBytes(recKey, recVal)
	if err != nil {
		t.Fatal(err)
	}
	tbl[string(recKey)] = string(recVal)
	tbl[string(timeKey)] = ""
	return recKey, recVal, timeKey, sz
}

func writeValidCounts(t *testing.T, tbl map[string]string, objID ids.ObjectID, tn keyspace.Tenant, count, sz uint64, oldest ids.EpochMicros) {
	t.Helper()
	ck, err := consumerkey.CompletedCountsKey(objID, tn)
	if err != nil {
		t.Fatal(err)
	}
	cv, err := consumerkey.EncodeCompletedCounts(consumerkey.CompletedCounts{
		Count:             count,
		SizeBytes:         sz,
		OldestCompletedAt: opt.Some(oldest),
	})
	if err != nil {
		t.Fatal(err)
	}
	ak, err := consumerkey.CompletedBucketAgeKey(objID, oldest, tn.Bucket())
	if err != nil {
		t.Fatal(err)
	}
	bk, err := consumerkey.CompletedBucketByIDKey(objID, tn.Bucket())
	if err != nil {
		t.Fatal(err)
	}
	tbl[string(ck)] = string(cv)
	tbl[string(consumerkey.CompletedShardCountsKey(objID))] = string(cv)
	tbl[string(ak)] = ""
	tbl[string(bk)] = string(consumerkey.EncodeCompletedBucketOldestAt(oldest))
}

func cloneMap(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func runCheck(t *testing.T, in Input) *checkcore.Findings {
	t.Helper()
	f := checkcore.NewFindings(nil, nil)
	in.Findings = f
	if err := Check(in); err != nil {
		t.Fatal(err)
	}
	return f
}

func hasViolation(vs []history.Violation, inv, substr string) bool {
	for _, v := range vs {
		if v.Invariant == inv && strings.Contains(v.Message, substr) {
			return true
		}
	}
	return false
}

func activeKey(t *testing.T, objID ids.ObjectID, tn keyspace.Tenant, evID [16]byte) []byte {
	t.Helper()
	p, err := consumerkey.ConsumerStatePrefix(objID, tn)
	if err != nil {
		t.Fatal(err)
	}
	return append(append(p, consumerMarkInStreamActive), evID[:]...)
}

func dlqKeyVal(t *testing.T, objID ids.ObjectID, tn keyspace.Tenant, seq ids.StreamSeq, evID [16]byte, reason consumerkey.DeadLetterReason) ([]byte, []byte) {
	t.Helper()
	p, err := consumerkey.ConsumerStatePrefix(objID, tn)
	if err != nil {
		t.Fatal(err)
	}
	k := append(p, consumerMarkDLQ)
	k = binary.BigEndian.AppendUint64(k, uint64(seq))
	k = append(k, evID[:]...)
	v := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{Reason: reason, Event: consumerkey.ConsumerEvent{Seq: seq}})
	return k, v
}

func descMut(t *testing.T, objID ids.ObjectID, streamID ids.ObjectID, age ids.DurationMicros, maxSize uint64) logentry.Mutation {
	t.Helper()
	c := catalog.NewConsumer(catalog.ObjectID(streamID), "public", "c")
	c.ID = catalog.ObjectID(objID)
	c.CompletedMaxAge = opt.Some(age)
	c.CompletedMaxSize = opt.Some(maxSize)
	c.Start = catalog.StartEarliest{}
	c.MaxInflight = opt.Some[uint64](8)
	c.AckWait = 30_000_000
	c.MaxDeliver = 3
	c.RetryDelayMin = 1_000_000
	c.RetryDelayMax = 2_000_000
	b, err := catalog.EncodeDescriptor(c)
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: catalog.DescriptorKey(catalog.ObjectID(objID)), Value: b}
}

func pendingKey(t *testing.T, objID ids.ObjectID, tn keyspace.Tenant, band consumerkey.ConsumerBand, evID [16]byte) []byte {
	t.Helper()
	k, err := consumerkey.ConsumerPendingKey(objID, tn, band, consumerkey.ConsumerQueuePos{QueuedAt: 1, EnqueueSeq: 1}, evID)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func streamRetentionMuts(t *testing.T, streamID, objID ids.ObjectID, tn keyspace.Tenant, dropped uint64) []logentry.Mutation {
	t.Helper()
	visK, err := streamkey.StreamByVisibleAtKey(streamID, tn, 1_000_000, 1_000_000, 1)
	if err != nil {
		t.Fatal(err)
	}
	seqK, err := streamkey.StreamBySeqKey(streamID, tn, 1)
	if err != nil {
		t.Fatal(err)
	}
	emK, err := streamkey.StreamByEmittedAtKey(streamID, tn, 1_000_000, 1)
	if err != nil {
		t.Fatal(err)
	}
	return []logentry.Mutation{
		logentry.StreamDelete{Stream: logentry.StreamID(streamID), Ranges: []logentry.StreamPosRange{{Start: 1, End: 2}}},
		logentry.TableDelete{Key: visK},
		logentry.TableDelete{Key: seqK},
		logentry.TableDelete{Key: emK},
		logentry.TablePut{Key: consumerkey.ConsumerShardMetaKey(objID), Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{DroppedUnconsumedCount: dropped})},
	}
}

func outboxCommit(t *testing.T, tn keyspace.Tenant, sid ids.ShardID, lsn logentry.LSN, id [16]byte, caused [][16]byte) history.Commit {
	t.Helper()
	pk, err := outboxkey.OutboxPayloadKey(1, outboxkey.OutboxGroup{Src: tn, Dst: tn, Target: 1}, outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1})
	if err != nil {
		t.Fatal(err)
	}
	pv, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{
		EventID: id, EmittedAtMicros: 100, CatalogVersion: 1, OriginShardID: sid, Columns: []byte{1}, CausedBy: caused,
	})
	if err != nil {
		t.Fatal(err)
	}
	return mustEncodeEntry(t, lsn, logentry.TablePut{Key: pk, Value: pv})
}

func streamCommit(t *testing.T, lsn logentry.LSN, evID [16]byte, caused [][16]byte) history.Commit {
	t.Helper()
	raw, err := logentry.EncodeStreamEvent(logentry.StreamEvent{
		EventID:      evID,
		Seq:          1,
		HasTenant:    true,
		TenantTypeID: testTenantType,
		Tenant:       "tp",
		CausedBy:     caused,
		Payload:      logentry.NewEventBytes([]byte("p")),
	})
	if err != nil {
		t.Fatal(err)
	}
	return mustEncodeEntry(t, lsn, logentry.StreamAppend{Stream: 1, Position: 1, Events: [][]byte{raw}})
}

func TestSceneNamesReturnsFreshCopy(t *testing.T) {
	s1 := SceneNames()
	orig := s1[0]
	s1[0] = "mutated"
	if got := SceneNames()[0]; got != orig {
		t.Fatalf("SceneNames()[0] mutated to %q, want %q", got, orig)
	}
}

func TestEV12MissingUnderDiskFullAndEvictionOrder(t *testing.T) {
	sm := shardmap.Default()
	tn := keyspace.ForTenant(testTenantType, "df-tenant")
	sid := sm.ShardForTenant(testTenantType, "df-tenant")
	const objID ids.ObjectID = 10
	evID, _ := makeUUID(1)
	at1 := ids.EpochMicros(1_000_000)
	at2 := ids.EpochMicros(2_000_000)

	t.Run("missing record under DISK_FULL", func(t *testing.T) {
		op := history.Op{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}}
		f := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: map[string]string{}}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, objID, tn, evID)})},
			},
			Ops:       []history.Op{op},
			CommitOps: map[checkcore.CommitRef]int{{Shard: sid, LSN: 1}: 0},
			Objects:   []ObjectConfig{{ID: objID, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 1 << 20}},
			SpaceWindows: []history.DiskSpaceWindow{{
				Life:    0,
				SetMark: opt.Some(history.DiskSpaceMark{At: 0, SpaceGen: 1, StopBytes: 100, AvailBytes: 50}),
				AckMark: opt.Some(history.DiskSpaceMark{At: 0, SpaceGen: 2, StopBytes: 100, AvailBytes: 50}),
			}},
		})
		if !hasViolation(f.Violations(), "EV-12", "without writing a 0x02") || !hasViolation(f.Violations(), "EV-12", "DISK_FULL") {
			t.Fatalf("got violations %+v, want EV-12 missing write during DISK_FULL", f.Violations())
		}
	})

	t.Run("disabled completed_max_age=0 allows absence", func(t *testing.T) {
		f := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: map[string]string{}}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, objID, tn, evID)})},
			},
			Objects: []ObjectConfig{{ID: objID, TenantType: testTenantType, CompletedMaxAgeMicros: 0, CompletedMaxSizeBytes: 1 << 20}},
		})
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations for completed_max_age=0: %+v", f.Violations())
		}
	})

	t.Run("out-of-order eviction fails EV-12", func(t *testing.T) {
		ev2, _ := makeUUID(2)
		tbl := map[string]string{}
		rk1, rv1, tk1, sz1 := putCompletedRecord(t, tbl, objID, tn, evID, at1, consumerkey.CompletedOutcomeAck)
		rk2, rv2, tk2, _ := putCompletedRecord(t, tbl, objID, tn, ev2, at2, consumerkey.CompletedOutcomeAck)
		delete(tbl, string(rk2))
		delete(tbl, string(tk2))
		writeValidCounts(t, tbl, objID, tn, 1, sz1, at1)

		f := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tbl}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {
					mustEncodeEntry(t, 1,
						logentry.TableDelete{Key: activeKey(t, objID, tn, evID)},
						logentry.TablePut{Key: rk1, Value: rv1},
						logentry.TablePut{Key: tk1},
						logentry.TableDelete{Key: activeKey(t, objID, tn, ev2)},
						logentry.TablePut{Key: rk2, Value: rv2},
						logentry.TablePut{Key: tk2},
					),
					mustEncodeEntry(t, 2, logentry.TableDelete{Key: rk2}, logentry.TableDelete{Key: tk2}),
				},
			},
			Objects: []ObjectConfig{{ID: objID, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 1 << 20}},
		})
		if !hasViolation(f.Violations(), "EV-12", "while older event") {
			t.Fatalf("got violations %+v, want EV-12 eviction order", f.Violations())
		}
	})

	t.Run("stream retention delete does not trigger false EV-12", func(t *testing.T) {
		muts := append([]logentry.Mutation{logentry.TableDelete{Key: activeKey(t, objID, tn, evID)}}, streamRetentionMuts(t, 9, objID, tn, 1)...)
		f := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sid: {}},
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 1, muts...)}},
			Objects:        []ObjectConfig{{ID: objID, Kind: ObjectKindConsumer, StreamID: 9, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 1 << 20}},
		})
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations for StreamDelete retention: %+v", f.Violations())
		}
	})

	t.Run("valid DISK_FULL settlement credits disk full scene", func(t *testing.T) {
		tbl := map[string]string{}
		rk, rv, tk, sz := putCompletedRecord(t, tbl, objID, tn, evID, 1_700_000_000_000_000, consumerkey.CompletedOutcomeAck)
		writeValidCounts(t, tbl, objID, tn, 1, sz, 1_700_000_000_000_000)
		op := history.Op{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}}
		f := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tbl}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, objID, tn, evID)}, logentry.TablePut{Key: rk, Value: rv}, logentry.TablePut{Key: tk})},
			},
			Ops:       []history.Op{op},
			CommitOps: map[checkcore.CommitRef]int{{Shard: sid, LSN: 1}: 0},
			Objects:   []ObjectConfig{{ID: objID, Kind: ObjectKindConsumer, StreamID: 9, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 1 << 20}},
			SpaceWindows: []history.DiskSpaceWindow{{
				Life:    0,
				SetMark: opt.Some(history.DiskSpaceMark{At: 0, SpaceGen: 1, StopBytes: 100, AvailBytes: 50}),
				AckMark: opt.Some(history.DiskSpaceMark{At: 0, SpaceGen: 2, StopBytes: 100, AvailBytes: 50}),
			}},
		})
		if len(f.Violations()) != 0 || f.Scenes()[SceneCompletedEventRecordedDiskFull] != 1 {
			t.Fatalf("got violations=%+v disk_full_scene=%d, want 0 violations and scene=1", f.Violations(), f.Scenes()[SceneCompletedEventRecordedDiskFull])
		}
	})

	t.Run("unrelated StreamDelete does not mask missing ACK", func(t *testing.T) {
		f := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {mustEncodeEntry(t, 1,
					logentry.TableDelete{Key: activeKey(t, objID, tn, evID)},
					logentry.StreamDelete{Stream: 999, Ranges: []logentry.StreamPosRange{{Start: 1, End: 2}}},
				)},
			},
			Objects: []ObjectConfig{{ID: objID, StreamID: 9, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 1 << 20}},
		})
		if !hasViolation(f.Violations(), "EV-12", "without writing a 0x02") {
			t.Fatalf("unrelated StreamDelete masked missing ACK: %+v", f.Violations())
		}
	})

	t.Run("P1a P1b P1c config evolution and isolation", func(t *testing.T) {
		// P1a: later ALTER to 0 does not hide skipped record at LSN 2.
		p1a := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: {mustEncodeEntry(t, 1, descMut(t, objID, 9, 60_000_000, 1<<20)), mustEncodeEntry(t, 2, descMut(t, objID, 9, 0, 1<<20))},
				sid:             {mustEncodeEntry(t, 1, descMut(t, objID, 9, 60_000_000, 1<<20)), mustEncodeEntry(t, 2, logentry.TableDelete{Key: activeKey(t, objID, tn, evID)}), mustEncodeEntry(t, 3, descMut(t, objID, 9, 0, 1<<20))},
			},
		})
		if !hasViolation(p1a.Violations(), "EV-12", "without writing a 0x02") {
			t.Fatalf("P1a missed EV-12: %+v", p1a.Violations())
		}

		// P1b: Meta-only descriptors do not override shard initial config.
		p1b := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {}},
			Objects:       []ObjectConfig{{ID: objID, Kind: ObjectKindConsumer, StreamID: 9, TenantType: testTenantType, CompletedMaxAgeMicros: 0, CompletedMaxSizeBytes: 1 << 20}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: {mustEncodeEntry(t, 1, descMut(t, objID, 9, 0, 1<<20)), mustEncodeEntry(t, 2, descMut(t, objID, 9, 60_000_000, 1<<20))},
				sid:             {mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, objID, tn, evID)})},
			},
		})
		if len(p1b.Violations()) != 0 {
			t.Fatalf("P1b false positive: %+v", p1b.Violations())
		}

		// P1c: two shards do not leak config across shards.
		tA, tB, sA, sB := twoShardTenants(sm)
		mk := func(tn keyspace.Tenant) []history.Commit {
			return []history.Commit{
				mustEncodeEntry(t, 1, descMut(t, objID, 9, 0, 1<<20)),
				mustEncodeEntry(t, 2, logentry.TableDelete{Key: activeKey(t, objID, tn, evID)}),
				mustEncodeEntry(t, 3, descMut(t, objID, 9, 60_000_000, 1<<20)),
			}
		}
		p1c := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sA: {}, sB: {}},
			CommitsByShard: map[ids.ShardID][]history.Commit{sA: mk(tA), sB: mk(tB)},
		})
		if len(p1c.Violations()) != 0 {
			t.Fatalf("P1c cross-shard config leak: %+v", p1c.Violations())
		}
	})

	t.Run("P3 unjustified eviction and range delete without cause", func(t *testing.T) {
		tbl := map[string]string{}
		rk, rv, tk, _ := putCompletedRecord(t, tbl, objID, tn, evID, 1_700_000_000_000_000, consumerkey.CompletedOutcomeAck)
		f := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {
					mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, objID, tn, evID)}, logentry.TablePut{Key: rk, Value: rv}, logentry.TablePut{Key: tk}),
					mustEncodeEntry(t, 2, logentry.TableDelete{Key: rk}, logentry.TableDelete{Key: tk}),
				},
			},
			Objects: []ObjectConfig{{ID: objID, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 1 << 20}},
		})
		if !hasViolation(f.Violations(), "EV-12", "without completed_max_age") {
			t.Fatalf("P3 missed unjustified eviction: %+v", f.Violations())
		}

		sp := consumerkey.CompletedEventGroupSpan(objID)
		rBad := runCheck(t, Input{
			ShardMap: sm,
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {mustEncodeEntry(t, 1, logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End})},
			},
		})
		if !hasViolation(rBad.Violations(), "EV-12", "without DROP, TRUNCATE, or PURGE") {
			t.Fatalf("unjustified range delete passed: %+v", rBad.Violations())
		}
		// DROP justifies the range delete.
		rDrop := runCheck(t, Input{
			ShardMap: sm,
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {mustEncodeEntry(t, 1,
					logentry.TableDelete{Key: catalog.DescriptorKey(catalog.ObjectID(objID))},
					logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End},
				)},
			},
		})
		if len(rDrop.Violations()) != 0 {
			t.Fatalf("DROP-justified range delete failed: %+v", rDrop.Violations())
		}
	})

	t.Run("P18 age eviction attributed to age scene even with put in same commit", func(t *testing.T) {
		e2, _ := makeUUID(2)
		tbl := map[string]string{}
		rk1, rv1, tk1, _ := putCompletedRecord(t, tbl, objID, tn, evID, 1_000_000, consumerkey.CompletedOutcomeAck)
		rk2, rv2, tk2, _ := putCompletedRecord(t, tbl, objID, tn, e2, 1_700_000_000_000_000, consumerkey.CompletedOutcomeAck)
		f := runCheck(t, Input{
			ShardMap: sm,
			Objects:  []ObjectConfig{{ID: objID, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 1 << 20}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {
					mustEncodeEntry(t, 1, logentry.TablePut{Key: rk1, Value: rv1}, logentry.TablePut{Key: tk1}),
					mustEncodeEntry(t, 2, logentry.TableDelete{Key: rk1}, logentry.TableDelete{Key: tk1}, logentry.TablePut{Key: rk2, Value: rv2}, logentry.TablePut{Key: tk2}),
				},
			},
		})
		if f.Scenes()[SceneCompletedEventEvictedAge] != 1 || f.Scenes()[SceneCompletedEventEvictedSize] != 0 {
			t.Fatalf("P18 scenes = age:%d size:%d, want age:1 size:0", f.Scenes()[SceneCompletedEventEvictedAge], f.Scenes()[SceneCompletedEventEvictedSize])
		}
	})

	t.Run("MAX_DELIVER REDRIVE live outcome mismatch and missing expected", func(t *testing.T) {
		dlqK, dlqV := dlqKeyVal(t, objID, tn, 1, evID, consumerkey.DeadLetterMaxDeliver)
		tbl := map[string]string{}
		rk, rv, tk, sz := putCompletedRecord(t, tbl, objID, tn, evID, at1, consumerkey.CompletedOutcomeAck)
		writeValidCounts(t, tbl, objID, tn, 1, sz, at1)

		// MAX_DELIVER DLQ move wrote ACK instead of MAX_DELIVER -> fails both WAL and live outcome check.
		badMD := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tbl}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, objID, tn, evID)}, logentry.TablePut{Key: dlqK, Value: dlqV}, logentry.TablePut{Key: rk, Value: rv}, logentry.TablePut{Key: tk})},
			},
			Objects: []ObjectConfig{{ID: objID, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 1 << 20}},
		})
		if !hasViolation(badMD.Violations(), "EV-12", "want MAX_DELIVER") {
			t.Fatalf("missing MAX_DELIVER outcome violation: %+v", badMD.Violations())
		}

		// Live outcome mismatch from ExpectedOutcomes.
		badLiveOut := runCheck(t, Input{
			ShardMap:         sm,
			LayersByShard:    map[ids.ShardID]history.Model{sid: {Tables: tbl}},
			ExpectedOutcomes: []ExpectedOutcome{{ObjectID: objID, Tenant: tn, EventID: evID, Outcome: consumerkey.CompletedOutcomeTerm, CommitLSN: 1, ShardID: sid}},
		})
		if !hasViolation(badLiveOut.Violations(), "EV-12", "live completed_event outcome is ACK, want TERM") {
			t.Fatalf("missing live outcome mismatch: %+v", badLiveOut.Violations())
		}

		// Missing expected live record.
		missingExp := runCheck(t, Input{
			ShardMap:         sm,
			LayersByShard:    map[ids.ShardID]history.Model{sid: {}},
			ExpectedOutcomes: []ExpectedOutcome{{ObjectID: objID, Tenant: tn, EventID: evID, Outcome: consumerkey.CompletedOutcomeAck, CommitLSN: 1, ShardID: sid}},
		})
		if !hasViolation(missingExp.Violations(), "EV-12", "missing from live 0x26") {
			t.Fatalf("missing live presence violation: %+v", missingExp.Violations())
		}

		// REDRIVE supersedes prior ExpectedOutcome.
		redriven := runCheck(t, Input{
			ShardMap:         sm,
			LayersByShard:    map[ids.ShardID]history.Model{sid: {}},
			ExpectedOutcomes: []ExpectedOutcome{{ObjectID: objID, Tenant: tn, EventID: evID, Outcome: consumerkey.CompletedOutcomeTerm, CommitLSN: 1, ShardID: sid}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {mustEncodeEntry(t, 2, logentry.TablePut{Key: activeKey(t, objID, tn, evID)})},
			},
		})
		if len(redriven.Violations()) != 0 {
			t.Fatalf("REDRIVE did not supersede prior settlement: %+v", redriven.Violations())
		}

		// Range delete clears prior ExpectedOutcome (with TRUNCATE cause).
		cSp, _ := consumerkey.ConsumerStateSpan(objID, tn.Scope())
		eSp, _ := consumerkey.CompletedEventSpan(objID, tn.Scope())
		cleared := runCheck(t, Input{
			ShardMap:         sm,
			LayersByShard:    map[ids.ShardID]history.Model{sid: {}},
			ExpectedOutcomes: []ExpectedOutcome{{ObjectID: objID, Tenant: tn, EventID: evID, Outcome: consumerkey.CompletedOutcomeAck, CommitLSN: 1, ShardID: sid}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {mustEncodeEntry(t, 2,
					logentry.TableDeleteRange{Lower: cSp.Start, Upper: cSp.End},
					logentry.TableDeleteRange{Lower: eSp.Start, Upper: eSp.End},
				)},
			},
		})
		if len(cleared.Violations()) != 0 {
			t.Fatalf("range delete did not clear prior settlement: %+v", cleared.Violations())
		}
	})
}

func TestEV9AllStructuralAndMaxSizeRules(t *testing.T) {
	sm := shardmap.Default()
	tA, tB, sA, sB := twoShardTenants(sm)
	const objID ids.ObjectID = 20
	ev1, _ := makeUUID(1)
	ev2, _ := makeUUID(2)
	at1 := ids.EpochMicros(10_000)

	tblA := map[string]string{}
	rkA, _, tkA, szA := putCompletedRecord(t, tblA, objID, tA, ev1, at1, consumerkey.CompletedOutcomeAck)
	writeValidCounts(t, tblA, objID, tA, 1, szA, at1)

	tblB := map[string]string{}
	_, _, _, szB := putCompletedRecord(t, tblB, objID, tB, ev2, at1, consumerkey.CompletedOutcomeTerm)
	writeValidCounts(t, tblB, objID, tB, 1, szB, at1)

	// Clean 2-shard identical-object layout passes.
	if f := runCheck(t, Input{ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sA: {Tables: tblA}, sB: {Tables: tblB}}}); len(f.Violations()) != 0 {
		t.Fatalf("clean 2-shard layout violations = %+v, want none", f.Violations())
	}

	ckA, _ := consumerkey.CompletedCountsKey(objID, tA)
	skA := consumerkey.CompletedShardCountsKey(objID)
	akA, _ := consumerkey.CompletedBucketAgeKey(objID, at1, tA.Bucket())
	bkA, _ := consumerkey.CompletedBucketByIDKey(objID, tA.Bucket())
	otherTK, _ := consumerkey.CompletedByTimeKey(objID, tA, at1+500, ev1)
	orphanTK, _ := consumerkey.CompletedByTimeKey(objID, tA, at1+900, ev2)
	badVal, _ := consumerkey.EncodeCompletedCounts(consumerkey.CompletedCounts{Count: 1, SizeBytes: szA + 1, OldestCompletedAt: opt.Some(at1)})
	stale10, _ := consumerkey.CompletedBucketAgeKey(objID, at1+123, 777)
	stale11, _ := consumerkey.CompletedBucketByIDKey(objID, 777)
	stale01, _ := consumerkey.CompletedCountsKey(objID, tB)

	cases := []struct {
		name   string
		shard  ids.ShardID
		mutate func(m map[string]string)
		inv    string
		substr string
	}{
		{"wrong 0x00 bytes", sA, func(m map[string]string) { m[string(skA)] = string(badVal) }, "EV-9", "0x00 counts mismatch"},
		{"missing 0x00", sA, func(m map[string]string) { delete(m, string(skA)) }, "EV-9", "missing 0x00 counts"},
		{"stale 0x00", sA, func(m map[string]string) { m[string(consumerkey.CompletedShardCountsKey(99))] = string(badVal) }, "EV-9", "stale 0x00 counts"},
		{"wrong 0x01 bytes", sA, func(m map[string]string) { m[string(ckA)] = string(badVal) }, "EV-9", "0x01 counts mismatch"},
		{"missing 0x01", sA, func(m map[string]string) { delete(m, string(ckA)) }, "EV-9", "missing 0x01 counts"},
		{"stale 0x01", sA, func(m map[string]string) { m[string(stale01)] = string(badVal) }, "EV-9", "stale 0x01 counts"},
		{"0x03 non-empty value", sA, func(m map[string]string) { m[string(tkA)] = "x" }, "EV-9", "0x03 key has 1 value bytes"},
		{"missing 0x03", sA, func(m map[string]string) { delete(m, string(tkA)) }, "EV-9", "without matching 0x03"},
		{"0x03 time mismatch", sA, func(m map[string]string) { delete(m, string(tkA)); m[string(otherTK)] = "" }, "EV-9", "0x03 completed_at"},
		{"duplicate 0x03", sA, func(m map[string]string) { m[string(otherTK)] = "" }, "EV-9", "stale duplicate 0x03"},
		{"orphan 0x03", sA, func(m map[string]string) { m[string(orphanTK)] = "" }, "EV-9", "stale 0x03 key without 0x02"},
		{"missing 0x10", sA, func(m map[string]string) { delete(m, string(akA)) }, "EV-9", "0x10 index"},
		{"stale 0x10", sA, func(m map[string]string) { m[string(stale10)] = "" }, "EV-9", "stale 0x10 entry"},
		{"missing 0x11", sA, func(m map[string]string) { delete(m, string(bkA)) }, "EV-9", "0x11 index"},
		{"stale 0x11", sA, func(m map[string]string) { m[string(stale11)] = string(consumerkey.EncodeCompletedBucketOldestAt(at1)) }, "EV-9", "stale 0x11 entry"},
		{"corrupt 0x11 tenant bytes", sA, func(m map[string]string) {
			m[string(append(bytes.Clone(bkA), []byte("tenant-a")...))] = string(consumerkey.EncodeCompletedBucketOldestAt(at1))
		}, "EV-9", "malformed completed_event key"},
		{"meta shard key", shardmap.MetaID, func(m map[string]string) {}, "SH-1", "Meta shard"},
		{"wrong shard key placement", sB, func(m map[string]string) {}, "SH-1", "is on shard"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := cloneMap(tblA)
			tc.mutate(m)
			f := runCheck(t, Input{ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{tc.shard: {Tables: m}}})
			if !hasViolation(f.Violations(), tc.inv, tc.substr) {
				t.Fatalf("got violations %+v, want %s containing %q", f.Violations(), tc.inv, tc.substr)
			}
		})
	}
	_ = rkA

	// Cross-shard identical 0x02 key fails SH-1.
	dupF := runCheck(t, Input{ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sA: {Tables: tblA}, sB: {Tables: tblA}}})
	if !hasViolation(dupF.Violations(), "SH-1", "appears on both") {
		t.Fatalf("got violations %+v, want SH-1 cross-shard duplicate", dupF.Violations())
	}

	// P14: live bytes over completed_max_bytes fails EV-9 when no ALTER/cap exemption exists.
	overF := runCheck(t, Input{
		ShardMap:      sm,
		LayersByShard: map[ids.ShardID]history.Model{sA: {Tables: tblA}},
		Objects:       []ObjectConfig{{ID: objID, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: szA - 1}},
	})
	if !hasViolation(overF.Violations(), "EV-9", "exceed completed_max_bytes") {
		t.Fatalf("P14 missed EV-9 completed_max_bytes violation: %+v", overF.Violations())
	}

	// Downward ALTER exempts transient over-size bytes.
	bigTbl := map[string]string{}
	bigRK, err := consumerkey.CompletedRecordKey(objID, tA, ev1)
	if err != nil {
		t.Fatal(err)
	}
	bigRV, err := consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{
		Seq: 1, CompletedAt: at1, Outcome: consumerkey.CompletedOutcomeAck, DeliverCount: 1,
		LastError: opt.Some(strings.Repeat("x", 1<<20)),
	})
	if err != nil {
		t.Fatal(err)
	}
	bigTK, err := consumerkey.CompletedByTimeKey(objID, tA, at1, ev1)
	if err != nil {
		t.Fatal(err)
	}
	bigSZ, err := consumerkey.CompletedRecordBytes(bigRK, bigRV)
	if err != nil {
		t.Fatal(err)
	}
	bigTbl[string(bigRK)] = string(bigRV)
	bigTbl[string(bigTK)] = ""
	writeValidCounts(t, bigTbl, objID, tA, 1, bigSZ, at1)

	altF := runCheck(t, Input{
		ShardMap:      sm,
		LayersByShard: map[ids.ShardID]history.Model{sA: {Tables: bigTbl}},
		Objects:       []ObjectConfig{{ID: objID, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 2 << 20}},
		CommitsByShard: map[ids.ShardID][]history.Commit{
			sA: {
				mustEncodeEntry(t, 1, logentry.TablePut{Key: bigRK, Value: bigRV}, logentry.TablePut{Key: bigTK}),
				mustEncodeEntry(t, 2, descMut(t, objID, 9, 60_000_000, 1<<20)),
			},
		},
	})
	if hasViolation(altF.Violations(), "EV-9", "exceed completed_max_bytes") {
		t.Fatalf("downward ALTER should exempt transient over-size: %+v", altF.Violations())
	}
}

func TestEV11CausedByAllPathsAndProbes(t *testing.T) {
	sm := shardmap.Default()
	tA, _, sA, sB := twoShardTenants(sm)
	tn := keyspace.ForTenant(testTenantType, "cb-tenant")
	sid := sm.ShardForTenant(testTenantType, "cb-tenant")
	ev1, s1 := makeUUID(1)
	ev2, s2 := makeUUID(2)
	_, sExt := makeUUID(3)
	outID, _ := makeUUID(9)

	// Crash-truncated ExecuteTx history: InvokeRequestEvent exists, EndRequestEvent absent.
	events := []history.Event{{
		Index: 0, Op: 0, Worker: 0,
		Kind: history.InvokeRequestEvent{Request: history.Request{
			EntryPoint: history.EntryGRPC,
			Tenant:     opt.Some("cb-tenant"),
			Body: history.ExecuteTxRequest{
				CausalSettlements: []history.CausalSettlement{
					{EventID: s1, Action: history.SettleAck, Target: "c1", Tenant: "cb-tenant"},
					{EventID: sExt, Action: history.SettleExtend, Target: "c1", Tenant: "cb-tenant"},
					{EventID: s1, Action: history.SettleTerm, Target: "q1"},
					{EventID: s2, Action: history.SettleNak, Target: "c1", Tenant: "cb-tenant"},
				},
			},
		}},
	}}
	ops, err := history.Ops(events)
	if err != nil {
		t.Fatal(err)
	}
	makeStreamCommit := func(lsn logentry.LSN, caused [][16]byte) history.Commit {
		return streamCommit(t, lsn, outID, caused)
	}
	makeOutboxCommit := func(lsn logentry.LSN, caused [][16]byte) history.Commit {
		pk, err := outboxkey.OutboxPayloadKey(1, outboxkey.OutboxGroup{Src: tn, Dst: tn, Target: 1}, outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1})
		if err != nil {
			t.Fatal(err)
		}
		pv, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{
			EventID: outID, EmittedAtMicros: 100, CatalogVersion: 1, OriginShardID: sid, Columns: []byte{1}, CausedBy: caused,
		})
		if err != nil {
			t.Fatal(err)
		}
		return mustEncodeEntry(t, lsn, logentry.TablePut{Key: pk, Value: pv})
	}

	if f := runCheck(t, Input{
		ShardMap:       sm,
		CommitsByShard: map[ids.ShardID][]history.Commit{sid: {makeStreamCommit(5, [][16]byte{ev1, ev2}), makeOutboxCommit(6, [][16]byte{ev1, ev2})}},
		Ops:            ops,
		CommitOps:      map[checkcore.CommitRef]int{{Shard: sid, LSN: 5}: 0, {Shard: sid, LSN: 6}: 0},
	}); len(f.Violations()) != 0 {
		t.Fatalf("clean crash-truncated caused_by violations = %+v, want none", f.Violations())
	}

	badF := runCheck(t, Input{
		ShardMap:       sm,
		CommitsByShard: map[ids.ShardID][]history.Commit{sid: {makeStreamCommit(5, [][16]byte{ev2}), makeOutboxCommit(6, [][16]byte{ev2, ev1})}},
		Ops:            ops,
		CommitOps:      map[checkcore.CommitRef]int{{Shard: sid, LSN: 5}: 0, {Shard: sid, LSN: 6}: 0},
	})
	if !hasViolation(badF.Violations(), "EV-11", "stream 1 event 0 has _caused_by") || !hasViolation(badF.Violations(), "EV-11", "outbox event") {
		t.Fatalf("got violations %+v, want EV-11 stream and outbox mismatches", badF.Violations())
	}

	// P4: zero-settlement batch carrying spurious _caused_by fails EV-11.
	p4Op := history.Op{ID: 0, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{CausalEmits: []history.CausalEmit{{Kind: history.CausalEmitStream, Target: "s"}}}}}
	p4 := runCheck(t, Input{
		ShardMap:       sm,
		Ops:            []history.Op{p4Op},
		CommitOps:      map[checkcore.CommitRef]int{{Shard: sid, LSN: 5}: 0},
		CommitsByShard: map[ids.ShardID][]history.Commit{sid: {makeStreamCommit(5, [][16]byte{ev1})}},
	})
	if !hasViolation(p4.Violations(), "EV-11", "has _caused_by") {
		t.Fatalf("P4 missed spurious _caused_by: %+v", p4.Violations())
	}

	// P6: OutboxPayload source [ev1], destination StreamAppend [] on another shard fails EV-11.
	p6Op := history.Op{ID: 0, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{
		CausalSettlements: []history.CausalSettlement{{EventID: s1, Action: history.SettleAck}},
		CausalEmits:       []history.CausalEmit{{Kind: history.CausalEmitOutbox, Target: "s"}},
	}}}
	p6 := runCheck(t, Input{
		ShardMap:  sm,
		Ops:       []history.Op{p6Op},
		CommitOps: map[checkcore.CommitRef]int{{Shard: sA, LSN: 5}: 0},
		CommitsByShard: map[ids.ShardID][]history.Commit{
			sA: {outboxCommit(t, tA, sA, 5, outID, [][16]byte{ev1})},
			sB: {makeStreamCommit(8, nil)},
		},
	})
	if !hasViolation(p6.Violations(), "EV-11", "destination stream") {
		t.Fatalf("P6 missed Outbox destination _caused_by loss: %+v", p6.Violations())
	}

	// P8: per-shard LSN 5 collision across two shards passes with CommitRef.
	p8 := runCheck(t, Input{
		ShardMap: sm,
		Ops: []history.Op{
			{ID: 0, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{CausalSettlements: []history.CausalSettlement{{EventID: s1, Action: history.SettleAck}}}}},
			{ID: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{CausalSettlements: []history.CausalSettlement{{EventID: s2, Action: history.SettleAck}}}}},
		},
		CommitOps: map[checkcore.CommitRef]int{{Shard: sA, LSN: 5}: 0, {Shard: sB, LSN: 5}: 1},
		CommitsByShard: map[ids.ShardID][]history.Commit{
			sA: {streamCommit(t, 5, ev1, [][16]byte{ev1})},
			sB: {streamCommit(t, 5, ev2, [][16]byte{ev2})},
		},
	})
	if len(p8.Violations()) != 0 {
		t.Fatalf("P8 shard-qualified CommitRef collision failed: %+v", p8.Violations())
	}

	// Interactive Transaction StepEvent causal settlements verified.
	txOps, err := history.Ops([]history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Body: history.TransactionRequest{}}}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.StepEvent{
			Step:              history.Step{SQL: "ACK ON c1 'r1'"},
			CausalSettlements: []history.CausalSettlement{{EventID: s1, Action: history.SettleAck}},
		}},
		{Index: 2, Op: 0, Worker: 0, Kind: history.StepEvent{
			Step:        history.Step{SQL: "EMIT INTO s1 (type, payload) VALUES ('t', x'01')"},
			CausalEmits: []history.CausalEmit{{Kind: history.CausalEmitStream, Target: "s1"}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	txBad := runCheck(t, Input{
		ShardMap:       sm,
		Ops:            txOps,
		CommitOps:      map[checkcore.CommitRef]int{{Shard: sA, LSN: 7}: 0},
		CommitsByShard: map[ids.ShardID][]history.Commit{sA: {streamCommit(t, 7, outID, nil)}},
	})
	if !hasViolation(txBad.Violations(), "EV-11", "has _caused_by") {
		t.Fatalf("interactive Transaction missed EV-11: %+v", txBad.Violations())
	}

	// Marker-based commit matching works when CommitOps is nil.
	markerKey := append(keys.TableRow.Tag(), 1)
	markerKey = binary.BigEndian.AppendUint64(markerKey, uint64(42)^uint64(1<<63))
	rawEv, err := logentry.EncodeStreamEvent(logentry.StreamEvent{EventID: outID, Seq: 1, Payload: logentry.NewEventBytes([]byte("p"))})
	if err != nil {
		t.Fatal(err)
	}
	mkF := runCheck(t, Input{
		ShardMap: sm,
		Ops:      txOps,
		Markers:  map[int64]int{42: 0},
		CommitsByShard: map[ids.ShardID][]history.Commit{
			sA: {mustEncodeEntry(t, 9, logentry.TablePut{Key: markerKey, Value: []byte{1}}, logentry.StreamAppend{Stream: 1, Position: 1, Events: [][]byte{rawEv}})},
		},
	})
	if !hasViolation(mkF.Violations(), "EV-11", "has _caused_by") {
		t.Fatalf("marker matching missed EV-11: %+v", mkF.Violations())
	}
	_ = tA
}

func TestSE8PurgeReuseSubstringPrePurgeAndAllReadChecks(t *testing.T) {
	sm := shardmap.Default()
	const tid = "t1"
	tn := keyspace.ForTenant(testTenantType, tid)
	tnLong := keyspace.ForTenant(testTenantType, "t10")
	sid := sm.ShardForTenant(testTenantType, tid)
	const objID ids.ObjectID = 10
	ev, evStr := makeUUID(1)
	_, ghostStr := makeUUID(200)

	// P9: tenant reused strictly after purge LSN passes SE-8.
	tblReuse := map[string]string{}
	rk, rv, tk, sz := putCompletedRecord(t, tblReuse, objID, tn, ev, 2_000_000, consumerkey.CompletedOutcomeAck)
	writeValidCounts(t, tblReuse, objID, tn, 1, sz, 2_000_000)
	p9 := runCheck(t, Input{
		ShardMap:      sm,
		LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tblReuse}},
		CommitsByShard: map[ids.ShardID][]history.Commit{
			sid: {mustEncodeEntry(t, 7, logentry.TableDelete{Key: activeKey(t, objID, tn, ev)}, logentry.TablePut{Key: rk, Value: rv}, logentry.TablePut{Key: tk})},
		},
		Objects:       []ObjectConfig{{ID: objID, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 1 << 20}},
		PurgedTenants: []PurgedTenantSpec{{Tenant: tn, TenantID: tid, ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](3)}},
	})
	if len(p9.Violations()) != 0 {
		t.Fatalf("P9 post-purge reuse false positive: %+v", p9.Violations())
	}

	// Pre-purge surviving live 0x26 key fails SE-8.
	purgeLive := runCheck(t, Input{
		ShardMap:      sm,
		LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tblReuse}},
		PurgedTenants: []PurgedTenantSpec{{Tenant: tn, TenantID: tid, ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](9)}},
	})
	if !hasViolation(purgeLive.Violations(), "SE-8", "live completed_event key") {
		t.Fatalf("missing SE-8 live key after purge: %+v", purgeLive.Violations())
	}

	// P9b: encoded tenant key bytes for "t10" do not trigger SE-8 for purged "t1".
	partLong, err := checkcore.EncodedTenantKeyPart(tnLong)
	if err != nil {
		t.Fatal(err)
	}
	partPurged, err := checkcore.EncodedTenantKeyPart(tn)
	if err != nil {
		t.Fatal(err)
	}
	p9b := runCheck(t, Input{
		ShardMap:          sm,
		PurgedTenants:     []PurgedTenantSpec{{Tenant: tn, TenantID: tid, ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](3)}},
		CompactedRawBytes: map[ids.ShardID][]byte{sid: append([]byte("hdr"), partLong...)},
	})
	if len(p9b.Violations()) != 0 {
		t.Fatalf("P9b substring false positive: %+v", p9b.Violations())
	}
	rawHit := runCheck(t, Input{
		ShardMap:          sm,
		PurgedTenants:     []PurgedTenantSpec{{Tenant: tn, TenantID: tid, ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](3)}},
		CompactedRawBytes: map[ids.ShardID][]byte{sid: append([]byte("hdr"), partPurged...)},
	})
	if !hasViolation(rawHit.Violations(), "SE-8", "encoded tenant key bytes") {
		t.Fatalf("missing SE-8 encoded tenant key bytes violation: %+v", rawHit.Violations())
	}

	// P10: read ended strictly before purge op started passes SE-8.
	purgeOp := history.Op{ID: 50, Invoked: 10, Ended: 12, Outcome: history.OK}
	makeRead := func(evS, outS string, n int) CompletedReadCheck {
		rows := make([][]history.Value, 0, n)
		for range n {
			rows = append(rows, []history.Value{history.UUIDValue(evS), history.StringValue(outS)})
		}
		return CompletedReadCheck{
			ObjectID: objID,
			Tenant:   tn,
			Op: history.Op{
				ID: 1, Invoked: 1, Ended: 2, Outcome: history.OK,
				Response: &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "_event_id"}, {Name: "_outcome"}}, Rows: rows}}},
			},
		}
	}
	p10 := runCheck(t, Input{
		ShardMap:      sm,
		Ops:           []history.Op{purgeOp},
		Reads:         []CompletedReadCheck{makeRead(evStr, "ACK", 1)},
		PurgedTenants: []PurgedTenantSpec{{Tenant: tn, TenantID: tid, ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](9), PurgeOp: opt.Some(50)}},
	})
	if len(p10.Violations()) != 0 {
		t.Fatalf("P10 pre-purge read false positive: %+v", p10.Violations())
	}

	// P12: duplicate _event_id, wrong _outcome, and fabricated _event_id all fail EV-12 without crediting scene.
	p12 := runCheck(t, Input{
		ShardMap:      sm,
		LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tblReuse}},
		Reads:         []CompletedReadCheck{makeRead(evStr, "TERM", 2), makeRead(ghostStr, "ACK", 1)},
	})
	if !hasViolation(p12.Violations(), "EV-12", "duplicate _event_id") ||
		!hasViolation(p12.Violations(), "EV-12", "want ACK") ||
		!hasViolation(p12.Violations(), "EV-12", "unknown or fabricated _event_id") {
		t.Fatalf("P12 missed read output violations: %+v", p12.Violations())
	}
	if p12.Scenes()[SceneCompletedEventsReadOK] != 0 {
		t.Fatalf("P12 credited completed_events_read_ok=%d, want 0", p12.Scenes()[SceneCompletedEventsReadOK])
	}

	// All remaining read checks (AU-1, TN-3, JWT cross-tenant, bad column, bad outcome, bad UUID, TN-1, SE-8).
	jwtReq := &history.Request{JWTCredential: history.JWTCredential{Subject: opt.Some("u")}}
	authObs := checkcore.AuthObservation{Credential: checkcore.CredentialIncarnation{BoundTenant: opt.Some(history.TenantRef{Type: "h_tenant", ID: tid})}}
	readCases := []struct {
		name   string
		rc     CompletedReadCheck
		inv    string
		substr string
	}{
		{"modelled deny", CompletedReadCheck{Op: history.Op{ID: 1, Outcome: history.Fail, Reason: "PERMISSION_DENIED"}, Allows: true, Modelled: true}, "AU-1", "was denied"},
		{"modelled allow", CompletedReadCheck{Op: history.Op{ID: 2, Outcome: history.OK, Response: &history.Response{}}, Allows: false, Modelled: true}, "TN-3", "unauthorized"},
		{"jwt cross tenant", CompletedReadCheck{Op: history.Op{ID: 3, Outcome: history.OK, Request: jwtReq, Response: &history.Response{}}, CrossTenant: true, Auth: authObs}, "TN-3", "tenant-bound JWT"},
		{"wrong column name", CompletedReadCheck{Op: history.Op{ID: 4, Outcome: history.OK, Response: &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "bad"}, {Name: "_seq"}, {Name: "_completed_at"}, {Name: "_outcome"}, {Name: "_deliver_count"}, {Name: "_defer_count"}, {Name: "_redrive_count"}, {Name: "_last_error"}}}}}}}, "EV-12", "column 0"},
		{"invalid outcome", makeRead(evStr, "BOGUS", 1), "EV-12", "invalid _outcome"},
		{"invalid uuid", makeRead("not-a-uuid", "ACK", 1), "EV-12", "invalid _event_id"},
		{"foreign tenant leak", CompletedReadCheck{ObjectID: objID, Tenant: tnLong, Op: history.Op{ID: 7, Outcome: history.OK, Response: &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "_event_id"}, {Name: "_outcome"}}, Rows: [][]history.Value{{history.UUIDValue(evStr), history.StringValue("ACK")}}}}}}}, "TN-1", "foreign tenant"},
		{"purged tenant event", CompletedReadCheck{ObjectID: objID, Tenant: tn, Op: history.Op{ID: 8, Invoked: 20, Ended: 21, Outcome: history.OK, Response: &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "_event_id"}, {Name: "_outcome"}}, Rows: [][]history.Value{{history.UUIDValue(evStr), history.StringValue("ACK")}}}}}}}, "SE-8", "purged tenant event"},
	}
	for _, tc := range readCases {
		t.Run(tc.name, func(t *testing.T) {
			f := runCheck(t, Input{
				ShardMap:      sm,
				Ops:           []history.Op{purgeOp},
				LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tblReuse}},
				PurgedTenants: []PurgedTenantSpec{{Tenant: tn, TenantID: tid, ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](9), PurgeOp: opt.Some(50)}},
				Reads:         []CompletedReadCheck{tc.rc},
			})
			if !hasViolation(f.Violations(), tc.inv, tc.substr) {
				t.Fatalf("got violations %+v, want %s containing %q", f.Violations(), tc.inv, tc.substr)
			}
		})
	}

	// Unmodelled denial never credits AU-1 or scene.
	unm := runCheck(t, Input{
		ShardMap: sm,
		Reads:    []CompletedReadCheck{{Op: history.Op{ID: 99, Outcome: history.Fail, Reason: "PERMISSION_DENIED"}, Allows: true, Modelled: false}},
	})
	if hasViolation(unm.Violations(), "AU-1", "") || unm.Scenes()[SceneCompletedEventsReadOK] != 0 {
		t.Fatalf("unmodelled denial misbehaved: %+v scenes=%v", unm.Violations(), unm.Scenes())
	}
}

func TestR2CompletedProbesAndMutationKills(t *testing.T) {
	sm := shardmap.Default()
	tn := keyspace.ForTenant(testTenantType, "tp")
	sid := sm.ShardForTenant(testTenantType, "tp")
	const po ids.ObjectID = 10
	const T = 1_700_000_000_000_000
	ob := func(kind ObjectKind, stream ids.ObjectID, max uint64) []ObjectConfig {
		return []ObjectConfig{{ID: po, Kind: kind, StreamID: stream, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: max}}
	}
	sdel := func(s ids.ObjectID) logentry.Mutation {
		return logentry.StreamDelete{Stream: logentry.StreamID(s), Ranges: []logentry.StreamPosRange{{Start: 1, End: 2}}}
	}
	good := func(t *testing.T, tn keyspace.Tenant, lsn logentry.LSN) (map[string]string, history.Commit, string) {
		t.Helper()
		ev, s := makeUUID(1)
		tbl := map[string]string{}
		rk, rv, tk, sz := putCompletedRecord(t, tbl, po, tn, ev, T, consumerkey.CompletedOutcomeAck)
		writeValidCounts(t, tbl, po, tn, 1, sz, T)
		return tbl, mustEncodeEntry(t, lsn, logentry.TableDelete{Key: activeKey(t, po, tn, ev)}, logentry.TablePut{Key: rk, Value: rv}, logentry.TablePut{Key: tk}), s
	}
	rd := func(tn keyspace.Tenant, id, inv, end int, ev, out string) CompletedReadCheck {
		return CompletedReadCheck{ObjectID: po, Tenant: tn, Op: history.Op{ID: id, Invoked: inv, Ended: end, Outcome: history.OK,
			Response: &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "_event_id"}, {Name: "_outcome"}}, Rows: [][]history.Value{{history.UUIDValue(ev), history.StringValue(out)}}}}}}}
	}

	t.Run("Q1 Queue ACK StreamDelete does not mask missing 0x02", func(t *testing.T) {
		ev, _ := makeUUID(1)
		f := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sid: {}},
			Objects:        ob(ObjectKindQueue, po, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, po, tn, ev)}, sdel(po))}},
		})
		if !hasViolation(f.Violations(), "EV-12", "without writing a 0x02") {
			t.Fatalf("Q1 missed Queue ACK missing 0x02: %+v", f.Violations())
		}
	})

	t.Run("Q1b Schedule unrelated StreamDelete does not mask missing 0x02", func(t *testing.T) {
		ev, _ := makeUUID(1)
		f := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{shardmap.GlobalID: {}},
			Objects:        ob(ObjectKindSchedule, 0, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{shardmap.GlobalID: {mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, po, keyspace.NoTenant(), ev)}, sdel(999))}},
		})
		if !hasViolation(f.Violations(), "EV-12", "without writing a 0x02") {
			t.Fatalf("Q1b missed Schedule missing 0x02: %+v", f.Violations())
		}
	})

	t.Run("Q1c explicit ACK in same commit as retention drop is not excused", func(t *testing.T) {
		ev, s := makeUUID(1)
		muts := append([]logentry.Mutation{logentry.TableDelete{Key: activeKey(t, po, tn, ev)}}, streamRetentionMuts(t, 9, po, tn, 1)...)
		op := history.Op{ID: 0, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{CausalSettlements: []history.CausalSettlement{{EventID: s, Action: history.SettleAck}}}}}
		f := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sid: {}},
			Objects:        ob(ObjectKindConsumer, 9, 1<<20),
			Ops:            []history.Op{op},
			CommitOps:      map[checkcore.CommitRef]int{{Shard: sid, LSN: 1}: 0},
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 1, muts...)}},
		})
		if !hasViolation(f.Violations(), "EV-12", "without writing a 0x02") {
			t.Fatalf("Q1c excused explicit ACK during retention commit: %+v", f.Violations())
		}
	})

	t.Run("Q2 range delete requires matching object and tenant cause", func(t *testing.T) {
		ev, _ := makeUUID(1)
		tbl := map[string]string{}
		rk, rv, tk, _ := putCompletedRecord(t, tbl, po, tn, ev, T, consumerkey.CompletedOutcomeAck)
		sp := consumerkey.CompletedEventGroupSpan(po)
		f := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {}},
			Objects:       ob(ObjectKindConsumer, 9, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {
				mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, po, tn, ev)}, logentry.TablePut{Key: rk, Value: rv}, logentry.TablePut{Key: tk}),
				mustEncodeEntry(t, 2, sdel(999), logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End}),
			}},
		})
		if !hasViolation(f.Violations(), "EV-12", "without DROP, TRUNCATE, or PURGE") {
			t.Fatalf("Q2 missed unjustified range delete: %+v", f.Violations())
		}

		// DROP of object 99 must not justify deleting object 10's group span.
		dropWrong := runCheck(t, Input{
			ShardMap: sm,
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {
				mustEncodeEntry(t, 1, logentry.TableDelete{Key: catalog.DescriptorKey(99)}, logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End}),
			}},
		})
		if !hasViolation(dropWrong.Violations(), "EV-12", "without DROP, TRUNCATE, or PURGE") {
			t.Fatalf("DROP of unrelated object 99 justified range delete of object 10: %+v", dropWrong.Violations())
		}

		// Matching ConsumerStateSpan of another tenant must not justify tn's CompletedEventSpan.
		otherTn := keyspace.ForTenant(testTenantType, "other")
		cOther, _ := consumerkey.ConsumerStateSpan(po, otherTn.Scope())
		eTn, _ := consumerkey.CompletedEventSpan(po, tn.Scope())
		wrongTn := runCheck(t, Input{
			ShardMap: sm,
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {
				mustEncodeEntry(t, 1,
					logentry.TableDeleteRange{Lower: cOther.Start, Upper: cOther.End},
					logentry.TableDeleteRange{Lower: eTn.Start, Upper: eTn.End},
				),
			}},
		})
		if !hasViolation(wrongTn.Violations(), "EV-12", "without DROP, TRUNCATE, or PURGE") {
			t.Fatalf("unrelated tenant ConsumerState range justified CompletedEventSpan delete: %+v", wrongTn.Violations())
		}
	})

	t.Run("Q3 read before REDRIVE allows historical WAL outcome", func(t *testing.T) {
		ev, s := makeUUID(1)
		t1 := map[string]string{}
		rk, rv1, tk1, _ := putCompletedRecord(t, t1, po, tn, ev, T-2, consumerkey.CompletedOutcomeMaxDeliver)
		t2 := map[string]string{}
		_, rv2, tk2, sz := putCompletedRecord(t, t2, po, tn, ev, T, consumerkey.CompletedOutcomeAck)
		writeValidCounts(t, t2, po, tn, 1, sz, T)
		dk, dv := dlqKeyVal(t, po, tn, 1, ev, consumerkey.DeadLetterMaxDeliver)
		a := activeKey(t, po, tn, ev)
		f := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: t2}},
			Objects:       ob(ObjectKindConsumer, 9, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {
				mustEncodeEntry(t, 1, logentry.TableDelete{Key: a}, logentry.TablePut{Key: dk, Value: dv}, logentry.TablePut{Key: rk, Value: rv1}, logentry.TablePut{Key: tk1}),
				mustEncodeEntry(t, 2, logentry.TableDelete{Key: dk}, logentry.TablePut{Key: a}),
				mustEncodeEntry(t, 3, logentry.TableDelete{Key: a}, logentry.TablePut{Key: rk, Value: rv2}, logentry.TableDelete{Key: tk1}, logentry.TablePut{Key: tk2}),
			}},
			Reads: []CompletedReadCheck{rd(tn, 1, 1, 2, s, "MAX_DELIVER")},
		})
		if len(f.Violations()) != 0 {
			t.Fatalf("Q3 false positive: %+v", f.Violations())
		}
	})

	t.Run("Q4 CROSS TENANT read without and with tenant key column", func(t *testing.T) {
		tbl, cm, s := good(t, tn, 1)
		r := rd(keyspace.NoTenant(), 1, 5, 6, s, "ACK")
		r.CrossTenant = true
		f := runCheck(t, Input{ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tbl}}, Objects: ob(ObjectKindConsumer, 9, 1<<20), CommitsByShard: map[ids.ShardID][]history.Commit{sid: {cm}}, Reads: []CompletedReadCheck{r}})
		if len(f.Violations()) != 0 {
			t.Fatalf("Q4 false positive: %+v", f.Violations())
		}

		// With 9th tenant-key column matching the right tenant -> OK; wrong tenant -> EV-12.
		cols9 := []history.Column{
			{Name: "_event_id"}, {Name: "_seq"}, {Name: "_completed_at"}, {Name: "_outcome"},
			{Name: "_deliver_count"}, {Name: "_defer_count"}, {Name: "_redrive_count"}, {Name: "_last_error"},
			{Name: "g"},
		}
		make9 := func(tnVal string) CompletedReadCheck {
			return CompletedReadCheck{
				ObjectID: po, CrossTenant: true,
				Op: history.Op{ID: 2, Invoked: 5, Ended: 6, Outcome: history.OK, Response: &history.Response{Results: []history.StepResult{{
					Columns: cols9,
					Rows:    [][]history.Value{{history.UUIDValue(s), history.Uint64Value(1), history.Int64Value(T), history.StringValue("ACK"), history.Uint64Value(1), history.Uint64Value(0), history.Uint64Value(0), history.NullValue(), history.StringValue(tnVal)}},
				}}}},
			}
		}
		ok9 := runCheck(t, Input{ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tbl}}, Objects: ob(ObjectKindConsumer, 9, 1<<20), CommitsByShard: map[ids.ShardID][]history.Commit{sid: {cm}}, Reads: []CompletedReadCheck{make9("tp")}})
		if len(ok9.Violations()) != 0 {
			t.Fatalf("9-column CROSS TENANT valid row failed: %+v", ok9.Violations())
		}
		bad9 := runCheck(t, Input{ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tbl}}, Objects: ob(ObjectKindConsumer, 9, 1<<20), CommitsByShard: map[ids.ShardID][]history.Commit{sid: {cm}}, Reads: []CompletedReadCheck{make9("other")}})
		if !hasViolation(bad9.Violations(), "EV-12", "unknown or fabricated _event_id") {
			t.Fatalf("9-column CROSS TENANT wrong tenant passed: %+v", bad9.Violations())
		}
	})

	t.Run("Q5 Q6 Q7 purge reuse and overlapping reads", func(t *testing.T) {
		tbl, cm7, s := good(t, tn, 7)
		q5 := runCheck(t, Input{
			ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tbl}}, Objects: ob(ObjectKindConsumer, 9, 1<<20), CommitsByShard: map[ids.ShardID][]history.Commit{sid: {cm7}},
			Ops:           []history.Op{{ID: 0, Invoked: 1, Ended: 2, Outcome: history.OK}},
			PurgedTenants: []PurgedTenantSpec{{Tenant: tn, TenantID: "tp", ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](3), PurgeOp: opt.Some(0)}},
			Reads:         []CompletedReadCheck{rd(tn, 1, 20, 21, s, "ACK")},
		})
		if len(q5.Violations()) != 0 {
			t.Fatalf("Q5 false positive: %+v", q5.Violations())
		}

		_, cm1, s1 := good(t, tn, 1)
		cs, _ := consumerkey.ConsumerStateSpan(po, tn.Scope())
		es, _ := consumerkey.CompletedEventSpan(po, tn.Scope())
		q6 := runCheck(t, Input{
			ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sid: {}}, Objects: ob(ObjectKindConsumer, 9, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {cm1, mustEncodeEntry(t, 3, logentry.TableDeleteRange{Lower: cs.Start, Upper: cs.End}, logentry.TableDeleteRange{Lower: es.Start, Upper: es.End})}},
			Ops:            []history.Op{{ID: 0, Invoked: 10, Ended: 12, Outcome: history.OK}},
			PurgedTenants:  []PurgedTenantSpec{{Tenant: tn, TenantID: "tp", ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](3), PurgeOp: opt.Some(0)}},
			Reads:          []CompletedReadCheck{rd(tn, 1, 9, 11, s1, "ACK")},
		})
		if len(q6.Violations()) != 0 {
			t.Fatalf("Q6 false positive: %+v", q6.Violations())
		}

		rk, _ := consumerkey.CompletedRecordKey(po, tn, [16]byte{1})
		q7 := runCheck(t, Input{
			ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tbl}}, Objects: ob(ObjectKindConsumer, 9, 1<<20), CommitsByShard: map[ids.ShardID][]history.Commit{sid: {cm7}},
			PurgedTenants:     []PurgedTenantSpec{{Tenant: tn, TenantID: "tp", ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](3)}},
			CompactedRawBytes: map[ids.ShardID][]byte{sid: rk},
		})
		if len(q7.Violations()) != 0 {
			t.Fatalf("Q7 false positive: %+v", q7.Violations())
		}

		// PrePurgeMarkers still catch leaked pre-purge sentinel bytes after legitimate reuse.
		sentinel := []byte("pre-purge-marker-xyz")
		q7Marker := runCheck(t, Input{
			ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tbl}}, Objects: ob(ObjectKindConsumer, 9, 1<<20), CommitsByShard: map[ids.ShardID][]history.Commit{sid: {cm7}},
			PurgedTenants:     []PurgedTenantSpec{{Tenant: tn, TenantID: "tp", ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](3), PrePurgeMarkers: [][]byte{sentinel}}},
			CompactedRawBytes: map[ids.ShardID][]byte{sid: append(bytes.Clone(rk), sentinel...)},
		})
		if !hasViolation(q7Marker.Violations(), "SE-8", "pre-purge marker") {
			t.Fatalf("pre-purge marker missed after reuse: %+v", q7Marker.Violations())
		}

		// WAL-derived purge LSN (no explicit PurgeLSN) uses TenantStatsSpan (0x25)
		// to allow post-purge reuse while rejecting pre-purge surviving rows.
		ts, _ := keyspace.TenantStatsSpan(tn.Scope())
		walPurgeReuse := runCheck(t, Input{
			ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tbl}}, Objects: ob(ObjectKindConsumer, 9, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {
				mustEncodeEntry(t, 3,
					logentry.TableDeleteRange{Lower: ts.Start, Upper: ts.End},
					logentry.TableDeleteRange{Lower: cs.Start, Upper: cs.End},
					logentry.TableDeleteRange{Lower: es.Start, Upper: es.End},
				),
				cm7,
			}},
			PurgedTenants: []PurgedTenantSpec{{Tenant: tn, TenantID: "tp", ShardID: sid}},
		})
		if len(walPurgeReuse.Violations()) != 0 {
			t.Fatalf("WAL-derived purge LSN failed to allow post-purge reuse: %+v", walPurgeReuse.Violations())
		}

		// A stream/consumer truncate clears only the truncated object's 0x26
		// span (without 0x25 TenantStatsSpan) and must not advance the tenant's
		// purge LSN across sibling objects.
		const sibObj ids.ObjectID = 98
		csSib, _ := consumerkey.ConsumerStateSpan(sibObj, tn.Scope())
		esSib, _ := consumerkey.CompletedEventSpan(sibObj, tn.Scope())
		ssSib, _ := streamkey.StreamEventSpan(77, tn.Scope())
		truncNotPurge := runCheck(t, Input{
			ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tbl}},
			Objects: []ObjectConfig{
				{ID: po, Kind: ObjectKindConsumer, StreamID: 9, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 1 << 20},
				{ID: sibObj, Kind: ObjectKindConsumer, StreamID: 77, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 1 << 20},
			},
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {
				mustEncodeEntry(t, 3,
					logentry.TableDeleteRange{Lower: ts.Start, Upper: ts.End},
					logentry.TableDeleteRange{Lower: cs.Start, Upper: cs.End},
					logentry.TableDeleteRange{Lower: es.Start, Upper: es.End},
				),
				cm7,
				mustEncodeEntry(t, 12,
					logentry.TableDeleteRange{Lower: ssSib.Start, Upper: ssSib.End},
					logentry.TableDeleteRange{Lower: csSib.Start, Upper: csSib.End},
					logentry.TableDeleteRange{Lower: esSib.Start, Upper: esSib.End},
				),
			}},
			PurgedTenants: []PurgedTenantSpec{{Tenant: tn, TenantID: "tp", ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](3)}},
		})
		if len(truncNotPurge.Violations()) != 0 {
			t.Fatalf("object-scoped truncate falsely advanced tenant purge LSN: %+v", truncNotPurge.Violations())
		}

		// CommitOps resolves purge window when PurgeOp is absent.
		viaCommitOps := runCheck(t, Input{
			ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sid: {}}, Objects: ob(ObjectKindConsumer, 9, 1<<20),
			Ops:           []history.Op{{ID: 0, Invoked: 10, Ended: 12, Outcome: history.OK}},
			CommitOps:     map[checkcore.CommitRef]int{{Shard: sid, LSN: 3}: 0},
			PurgedTenants: []PurgedTenantSpec{{Tenant: tn, TenantID: "tp", ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](3)}},
			Reads:         []CompletedReadCheck{rd(tn, 1, 1, 2, s1, "ACK")},
		})
		if len(viaCommitOps.Violations()) != 0 {
			t.Fatalf("CommitOps purge window resolution failed: %+v", viaCommitOps.Violations())
		}
	})

	t.Run("Q8 Q9 unmapped OutboxPayload source and missing declared CausalEmit", func(t *testing.T) {
		tA, _, sA, sB := twoShardTenants(sm)
		ev1, s1 := makeUUID(1)
		id, _ := makeUUID(9)
		op := history.Op{ID: 0, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}}
		q8 := runCheck(t, Input{
			ShardMap:       sm,
			Ops:            []history.Op{op},
			CommitOps:      map[checkcore.CommitRef]int{{Shard: sA, LSN: 99}: 0},
			CommitsByShard: map[ids.ShardID][]history.Commit{sA: {outboxCommit(t, tA, sA, 5, id, [][16]byte{ev1})}, sB: {streamCommit(t, 8, id, nil)}},
		})
		if !hasViolation(q8.Violations(), "EV-11", "destination stream") || q8.Scenes()[SceneCausedByUnmappedEmitCommit] != 2 {
			t.Fatalf("Q8 missed unmapped OutboxPayload or count: violations=%+v scenes=%v", q8.Violations(), q8.Scenes())
		}

		q8CtrlOp := history.Op{ID: 0, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{CausalSettlements: []history.CausalSettlement{{EventID: s1, Action: history.SettleAck}}}}}
		q8Ctrl := runCheck(t, Input{
			ShardMap:       sm,
			Ops:            []history.Op{q8CtrlOp},
			CommitOps:      map[checkcore.CommitRef]int{{Shard: sA, LSN: 5}: 0},
			CommitsByShard: map[ids.ShardID][]history.Commit{sA: {outboxCommit(t, tA, sA, 5, id, [][16]byte{ev1})}, sB: {streamCommit(t, 8, id, nil)}},
		})
		if !hasViolation(q8Ctrl.Violations(), "EV-11", "destination stream") {
			t.Fatalf("Q8Control missed mapped OutboxPayload destination mismatch: %+v", q8Ctrl.Violations())
		}

		q9Op := history.Op{ID: 0, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{CausalEmits: []history.CausalEmit{{Kind: history.CausalEmitOutbox, Target: "s"}}}}}
		q9 := runCheck(t, Input{
			ShardMap:       sm,
			Ops:            []history.Op{q9Op},
			CommitOps:      map[checkcore.CommitRef]int{{Shard: sid, LSN: 5}: 0},
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 5)}},
		})
		if !hasViolation(q9.Violations(), "EV-11", "declared causal emit") {
			t.Fatalf("Q9 missed missing declared CausalEmit: %+v", q9.Violations())
		}
	})

	t.Run("Q10 unknown object config fails EV-12 without crediting age scene", func(t *testing.T) {
		_, cm, _ := good(t, tn, 1)
		ev1, _ := makeUUID(1)
		rk, _ := consumerkey.CompletedRecordKey(po, tn, ev1)
		ev2, _ := makeUUID(2)
		f := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {}},
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {
				cm,
				mustEncodeEntry(t, 2, logentry.TableDelete{Key: rk}),
				mustEncodeEntry(t, 3, logentry.TableDelete{Key: activeKey(t, po, tn, ev2)}),
			}},
		})
		if !hasViolation(f.Violations(), "EV-12", "evicted object 10") ||
			!hasViolation(f.Violations(), "EV-12", "settled object 10") ||
			!hasViolation(f.Violations(), "EV-12", "without known object config") {
			t.Fatalf("Q10 missed unknown-config violations: %+v", f.Violations())
		}
		if f.Scenes()[SceneCompletedEventEvictedAge] != 0 {
			t.Fatalf("Q10 credited age scene=%d, want 0", f.Scenes()[SceneCompletedEventEvictedAge])
		}
	})

	t.Run("Q11 downward ALTER exemption ends at next settlement", func(t *testing.T) {
		tbl := map[string]string{}
		var cs []history.Commit
		var total uint64
		lsn := logentry.LSN(0)
		for i := range 10 {
			lsn++
			if i == 5 {
				cs = append(cs, mustEncodeEntry(t, lsn, descMut(t, po, 9, 60_000_000, 1<<20)))
				lsn++
			}
			ev, _ := makeUUID(byte(i + 1))
			rk, _ := consumerkey.CompletedRecordKey(po, tn, ev)
			rv, err := consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{Seq: 1, CompletedAt: T, Outcome: consumerkey.CompletedOutcomeAck, DeliverCount: 1, LastError: opt.Some(strings.Repeat("x", 300<<10))})
			if err != nil {
				t.Fatal(err)
			}
			tk, _ := consumerkey.CompletedByTimeKey(po, tn, T, ev)
			sz, _ := consumerkey.CompletedRecordBytes(rk, rv)
			total += sz
			tbl[string(rk)], tbl[string(tk)] = string(rv), ""
			cs = append(cs, mustEncodeEntry(t, lsn, logentry.TableDelete{Key: activeKey(t, po, tn, ev)}, logentry.TablePut{Key: rk, Value: rv}, logentry.TablePut{Key: tk}))
		}
		writeValidCounts(t, tbl, po, tn, 10, total, T)
		f := runCheck(t, Input{ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: tbl}}, Objects: ob(ObjectKindConsumer, 9, 2<<20), CommitsByShard: map[ids.ShardID][]history.Commit{sid: cs}})
		if !hasViolation(f.Violations(), "EV-9", "after evicting only 0 records") {
			t.Fatalf("Q11 missed post-ALTER over-size settlements: %+v", f.Violations())
		}
	})

	t.Run("capacity eviction, threshold, and per-settle cap exemption", func(t *testing.T) {
		ev1, _ := makeUUID(1)
		ev2, _ := makeUUID(2)
		tmp := map[string]string{}
		rk1, rv1, tk1, sz := putCompletedRecord(t, tmp, po, tn, ev1, T-100, consumerkey.CompletedOutcomeAck)
		rk2, rv2, tk2, _ := putCompletedRecord(t, tmp, po, tn, ev2, T, consumerkey.CompletedOutcomeAck)

		// Valid size eviction: remObjBytes = 2*sz > maxSize = 2*sz-1.
		okCap := runCheck(t, Input{
			ShardMap: sm,
			Objects:  ob(ObjectKindConsumer, 9, 2*sz-1),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {
				mustEncodeEntry(t, 1, logentry.TablePut{Key: rk1, Value: rv1}, logentry.TablePut{Key: tk1}),
				mustEncodeEntry(t, 2, logentry.TableDelete{Key: rk1}, logentry.TableDelete{Key: tk1}, logentry.TablePut{Key: rk2, Value: rv2}, logentry.TablePut{Key: tk2}),
			}},
		})
		if len(okCap.Violations()) != 0 || okCap.Scenes()[SceneCompletedEventEvictedSize] != 1 {
			t.Fatalf("valid size eviction = violations:%+v size_scene:%d, want none and 1", okCap.Violations(), okCap.Scenes()[SceneCompletedEventEvictedSize])
		}

		// Invalid eviction between maxSize/2 and maxSize: remObjBytes = 2*sz <= maxSize = 3*sz.
		halfBad := runCheck(t, Input{
			ShardMap: sm,
			Objects:  ob(ObjectKindConsumer, 9, 3*sz),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {
				mustEncodeEntry(t, 1, logentry.TablePut{Key: rk1, Value: rv1}, logentry.TablePut{Key: tk1}),
				mustEncodeEntry(t, 2, logentry.TableDelete{Key: rk1}, logentry.TableDelete{Key: tk1}, logentry.TablePut{Key: rk2, Value: rv2}, logentry.TablePut{Key: tk2}),
			}},
		})
		if !hasViolation(halfBad.Violations(), "EV-12", "without completed_max_age") {
			t.Fatalf("eviction below maxSize (above maxSize/2) passed: %+v", halfBad.Violations())
		}

		// Valid per-settle cap exemption: 10 pre-existing records (~4 MiB <= 5 MiB),
		// downward ALTER to 1 MiB, then 11th settlement evicts 8 oldest leaving 3 (~1.2 MiB > 1 MiB).
		tbl := map[string]string{}
		var setupMuts []logentry.Mutation
		var rks, tks [][]byte
		bigErr := opt.Some(strings.Repeat("e", 400<<10))
		putBig := func(ev [16]byte, at ids.EpochMicros) (rk, rv, tk []byte, recSz uint64) {
			rk, err := consumerkey.CompletedRecordKey(po, tn, ev)
			if err != nil {
				t.Fatal(err)
			}
			rv, err = consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{Seq: 1, CompletedAt: at, Outcome: consumerkey.CompletedOutcomeAck, DeliverCount: 1, LastError: bigErr})
			if err != nil {
				t.Fatal(err)
			}
			tk, err = consumerkey.CompletedByTimeKey(po, tn, at, ev)
			if err != nil {
				t.Fatal(err)
			}
			recSz, err = consumerkey.CompletedRecordBytes(rk, rv)
			if err != nil {
				t.Fatal(err)
			}
			tbl[string(rk)] = string(rv)
			tbl[string(tk)] = ""
			return rk, rv, tk, recSz
		}
		var bigSz uint64
		for i := range 10 {
			ev, _ := makeUUID(byte(i + 1))
			rk, rv, tk, rs := putBig(ev, T-ids.EpochMicros(100-i))
			bigSz = rs
			rks, tks = append(rks, rk), append(tks, tk)
			setupMuts = append(setupMuts, logentry.TablePut{Key: rk, Value: rv}, logentry.TablePut{Key: tk})
		}
		ev11, _ := makeUUID(11)
		rk11, rv11, tk11, _ := putBig(ev11, T)
		settleMuts := []logentry.Mutation{logentry.TableDelete{Key: activeKey(t, po, tn, ev11)}, logentry.TablePut{Key: rk11, Value: rv11}, logentry.TablePut{Key: tk11}}
		for i := range maxCompletedEvictPerSettle {
			delete(tbl, string(rks[i]))
			delete(tbl, string(tks[i]))
			settleMuts = append(settleMuts, logentry.TableDelete{Key: rks[i]}, logentry.TableDelete{Key: tks[i]})
		}
		writeValidCounts(t, tbl, po, tn, 3, 3*bigSz, T-ids.EpochMicros(100-maxCompletedEvictPerSettle))
		capOK := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sid: {Tables: tbl}},
			Objects:        ob(ObjectKindConsumer, 9, 5<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 1, setupMuts...), mustEncodeEntry(t, 2, descMut(t, po, 9, 60_000_000, 1<<20)), mustEncodeEntry(t, 3, settleMuts...)}},
		})
		if len(capOK.Violations()) != 0 || capOK.Scenes()[SceneCompletedEventEvictedSize] != maxCompletedEvictPerSettle {
			t.Fatalf("per-settle cap=8 exemption failed: violations=%+v size_scene=%d", capOK.Violations(), capOK.Scenes()[SceneCompletedEventEvictedSize])
		}

		// Negative: settlement over maxSize without 8 evictions fails EV-9 (never blanket-exempts objects with commits).
		overNoCap := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sid: {Tables: tbl}},
			Objects:        ob(ObjectKindConsumer, 9, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 1, setupMuts...)}},
		})
		if !hasViolation(overNoCap.Violations(), "EV-9", "after evicting only 0 records") {
			t.Fatalf("settlement over maxSize without cap evictions passed: %+v", overNoCap.Violations())
		}
	})

	t.Run("settlement variants TERM MAX_DEFER NAK pending cstate range REDRIVE evicted read", func(t *testing.T) {
		ev1, s1 := makeUUID(1)
		tbl := map[string]string{}
		rk, rvAck, tk, sz := putCompletedRecord(t, tbl, po, tn, ev1, T, consumerkey.CompletedOutcomeAck)
		writeValidCounts(t, tbl, po, tn, 1, sz, T)

		// TERM DLQ move writing ACK fails EV-12 want TERM.
		dkTerm, dvTerm := dlqKeyVal(t, po, tn, 1, ev1, consumerkey.DeadLetterTerm)
		badTerm := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sid: {Tables: tbl}},
			Objects:        ob(ObjectKindConsumer, 9, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, po, tn, ev1)}, logentry.TablePut{Key: dkTerm, Value: dvTerm}, logentry.TablePut{Key: rk, Value: rvAck}, logentry.TablePut{Key: tk})}},
		})
		if !hasViolation(badTerm.Violations(), "EV-12", "want TERM") {
			t.Fatalf("TERM mismatch missed: %+v", badTerm.Violations())
		}

		// MAX_DEFER DLQ move writing ACK fails EV-12 want MAX_DEFER.
		dkDef, dvDef := dlqKeyVal(t, po, tn, 1, ev1, consumerkey.DeadLetterMaxDefer)
		badDef := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sid: {Tables: tbl}},
			Objects:        ob(ObjectKindConsumer, 9, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, po, tn, ev1)}, logentry.TablePut{Key: dkDef, Value: dvDef}, logentry.TablePut{Key: rk, Value: rvAck}, logentry.TablePut{Key: tk})}},
		})
		if !hasViolation(badDef.Violations(), "EV-12", "want MAX_DEFER") {
			t.Fatalf("MAX_DEFER mismatch missed: %+v", badDef.Violations())
		}

		// NAK/DEFER moving active back to pending is valid without 0x02.
		nakOK := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sid: {}},
			Objects:        ob(ObjectKindConsumer, 9, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, po, tn, ev1)}, logentry.TablePut{Key: pendingKey(t, po, tn, consumerkey.BandInStream, ev1)})}},
		})
		if len(nakOK.Violations()) != 0 {
			t.Fatalf("NAK/DEFER back to pending false positive: %+v", nakOK.Violations())
		}

		// ConsumerState range delete covering active key is valid without 0x02.
		cSp, _ := consumerkey.ConsumerStateSpan(po, tn.Scope())
		cRangeOK := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sid: {}},
			Objects:        ob(ObjectKindConsumer, 9, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, po, tn, ev1)}, logentry.TableDeleteRange{Lower: cSp.Start, Upper: cSp.End})}},
		})
		if len(cRangeOK.Violations()) != 0 {
			t.Fatalf("consumer_state range delete false positive: %+v", cRangeOK.Violations())
		}

		// REDRIVE putting prior ExpectedOutcome back into pending supersedes it.
		redrivePend := runCheck(t, Input{
			ShardMap:         sm,
			LayersByShard:    map[ids.ShardID]history.Model{sid: {}},
			Objects:          ob(ObjectKindConsumer, 9, 1<<20),
			ExpectedOutcomes: []ExpectedOutcome{{ObjectID: po, Tenant: tn, EventID: ev1, Outcome: consumerkey.CompletedOutcomeTerm, CommitLSN: 1, ShardID: sid}},
			CommitsByShard:   map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 2, logentry.TablePut{Key: pendingKey(t, po, tn, consumerkey.BandInStream, ev1)})}},
		})
		if len(redrivePend.Violations()) != 0 {
			t.Fatalf("REDRIVE to pending did not supersede expected outcome: %+v", redrivePend.Violations())
		}

		// Evicted record read: ACK allowed, TERM rejected.
		rkOld, rvOld, tkOld, _ := putCompletedRecord(t, map[string]string{}, po, tn, ev1, 1_000_000, consumerkey.CompletedOutcomeAck)
		evictedCommits := []history.Commit{
			mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, po, tn, ev1)}, logentry.TablePut{Key: rkOld, Value: rvOld}, logentry.TablePut{Key: tkOld}),
			mustEncodeEntry(t, 2, logentry.TableDelete{Key: rkOld}, logentry.TableDelete{Key: tkOld}),
		}
		evictedBad := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sid: {}},
			Objects:        ob(ObjectKindConsumer, 9, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: evictedCommits},
			Reads:          []CompletedReadCheck{rd(tn, 1, 5, 6, s1, "TERM")},
		})
		if !hasViolation(evictedBad.Violations(), "EV-12", "never recorded with that outcome") {
			t.Fatalf("evicted record wrong _outcome passed: %+v", evictedBad.Violations())
		}
		evictedOK := runCheck(t, Input{
			ShardMap:       sm,
			LayersByShard:  map[ids.ShardID]history.Model{sid: {}},
			Objects:        ob(ObjectKindConsumer, 9, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: evictedCommits},
			Reads:          []CompletedReadCheck{rd(tn, 1, 5, 6, s1, "ACK")},
		})
		if len(evictedOK.Violations()) != 0 {
			t.Fatalf("evicted record valid ACK outcome unexpected violations: %+v", evictedOK.Violations())
		}
	})

	t.Run("same-commit DLQ move and size eviction allows TERM outcome only with dlq delete", func(t *testing.T) {
		ev1, _ := makeUUID(0x71)
		rk, rv, tk, _ := putCompletedRecord(t, map[string]string{}, po, tn, ev1, T, consumerkey.CompletedOutcomeTerm)
		dlqKey, err := consumerkey.ConsumerDLQKey(po, tn, T, ev1)
		if err != nil {
			t.Fatal(err)
		}
		withDLQDel := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: map[string]string{string(rk): string(rv), string(tk): ""}}},
			Objects:       ob(ObjectKindConsumer, 9, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {
				mustEncodeEntry(t, 1,
					logentry.TableDelete{Key: activeKey(t, po, tn, ev1)},
					logentry.TableDelete{Key: dlqKey},
					logentry.TablePut{Key: rk, Value: rv},
					logentry.TablePut{Key: tk},
				),
			}},
		})
		if hasViolation(withDLQDel.Violations(), "EV-12", "") {
			t.Fatalf("same-commit DLQ move+evict TERM got unexpected EV-12 violations: %+v", withDLQDel.Violations())
		}

		withoutDLQDel := runCheck(t, Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: map[string]string{string(rk): string(rv), string(tk): ""}}},
			Objects:       ob(ObjectKindConsumer, 9, 1<<20),
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {
				mustEncodeEntry(t, 1,
					logentry.TableDelete{Key: activeKey(t, po, tn, ev1)},
					logentry.TablePut{Key: rk, Value: rv},
					logentry.TablePut{Key: tk},
				),
			}},
		})
		if !hasViolation(withoutDLQDel.Violations(), "EV-12", "want ACK") {
			t.Fatalf("active delete with TERM and no DLQ put/delete missed EV-12: %+v", withoutDLQDel.Violations())
		}

		// Cross-check pre-send CausalSettlements action and exact LeaderTime match.
		for _, tc := range []struct {
			name    string
			action  string
			out     consumerkey.CompletedOutcome
			dlqAt   ids.EpochMicros
			wantSub string
		}{
			{"explicit ACK recorded TERM", history.SettleAck, consumerkey.CompletedOutcomeTerm, T, "want ACK"},
			{"explicit TERM recorded MAX_DELIVER", history.SettleTerm, consumerkey.CompletedOutcomeMaxDeliver, T, "want TERM"},
			{"stale DLQ tombstone timestamp", history.SettleTerm, consumerkey.CompletedOutcomeTerm, T - 1_000_000, "want ACK"},
			{"matching TERM at LeaderTime", history.SettleTerm, consumerkey.CompletedOutcomeTerm, T, ""},
			{"matching NAK recorded MAX_DELIVER at LeaderTime", history.SettleNak, consumerkey.CompletedOutcomeMaxDeliver, T, ""},
			{"matching DEFER recorded MAX_DEFER at LeaderTime", history.SettleDefer, consumerkey.CompletedOutcomeMaxDefer, T, ""},
		} {
			ev, evs := makeUUID(0x73)
			rkC, rvC, tkC, _ := putCompletedRecord(t, map[string]string{}, po, tn, ev, T, tc.out)
			dkC, derr := consumerkey.ConsumerDLQKey(po, tn, tc.dlqAt, ev)
			if derr != nil {
				t.Fatal(derr)
			}
			ops, oerr := history.Ops([]history.Event{
				{Index: 0, Kind: history.InvokeRequestEvent{Request: history.Request{
					EntryPoint: history.EntryGRPC,
					Body: history.ExecuteTxRequest{
						Steps:             []history.Step{{SQL: "SELECT 1"}},
						CausalSettlements: []history.CausalSettlement{{EventID: evs, Action: tc.action, Target: "q"}},
					},
				}}},
				{Index: 1, Kind: history.EndRequestEvent{Outcome: history.OK}},
			})
			if oerr != nil {
				t.Fatal(oerr)
			}
			f := runCheck(t, Input{
				ShardMap:  sm,
				Ops:       ops,
				CommitOps: map[checkcore.CommitRef]int{{Shard: sid, LSN: 1}: 0},
				Objects:   ob(ObjectKindConsumer, 9, 1<<20),
				CommitsByShard: map[ids.ShardID][]history.Commit{sid: {
					mustEncodeEntry(t, 1,
						logentry.TableDelete{Key: activeKey(t, po, tn, ev)},
						logentry.TableDelete{Key: dkC},
						logentry.TablePut{Key: rkC, Value: rvC},
						logentry.TablePut{Key: tkC},
					),
				}},
			})
			if tc.wantSub == "" {
				if hasViolation(f.Violations(), "EV-12", "") {
					t.Errorf("%s got unexpected EV-12 violations: %+v", tc.name, f.Violations())
				}
			} else if !hasViolation(f.Violations(), "EV-12", tc.wantSub) {
				t.Errorf("%s missed EV-12 %q: %+v", tc.name, tc.wantSub, f.Violations())
			}
		}
	})

	t.Run("nil LayersByShard skips live presence while empty map enforces it", func(t *testing.T) {
		ev1, _ := makeUUID(0x72)
		rk, rv, tk, _ := putCompletedRecord(t, map[string]string{}, po, tn, ev1, T, consumerkey.CompletedOutcomeAck)
		commits := map[ids.ShardID][]history.Commit{sid: {
			mustEncodeEntry(t, 1,
				logentry.TableDelete{Key: activeKey(t, po, tn, ev1)},
				logentry.TablePut{Key: rk, Value: rv},
				logentry.TablePut{Key: tk},
			),
		}}
		histOnly := runCheck(t, Input{ShardMap: sm, LayersByShard: nil, Objects: ob(ObjectKindConsumer, 9, 1<<20), CommitsByShard: commits})
		if hasViolation(histOnly.Violations(), "EV-12", "missing from live") {
			t.Fatalf("nil LayersByShard wrongly ran live presence check: %+v", histOnly.Violations())
		}
		withEmpty := runCheck(t, Input{ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{}, Objects: ob(ObjectKindConsumer, 9, 1<<20), CommitsByShard: commits})
		if !hasViolation(withEmpty.Violations(), "EV-12", "missing from live") {
			t.Fatalf("empty LayersByShard missed live presence violation: %+v", withEmpty.Violations())
		}
	})
}
