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
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

const testTenantType ids.TenantTypeID = 1

func mustEncodeEntry(t *testing.T, lsn logentry.LSN, muts ...logentry.Mutation) history.Commit {
	t.Helper()
	b, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: time.Unix(1_700_000_000, 0).UTC(),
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
	sv, err := consumerkey.EncodeCompletedCounts(consumerkey.CompletedCounts{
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
	tbl[string(consumerkey.CompletedShardCountsKey(objID))] = string(sv)
	tbl[string(ak)] = ""
	tbl[string(bk)] = string(consumerkey.EncodeCompletedBucketOldestAt(oldest))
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

func TestEV12MissingUnderDiskFullAndEvictionOrder(t *testing.T) {
	sm := shardmap.Default()
	tn := keyspace.ForTenant(testTenantType, "df-tenant")
	sid := sm.ShardForTenant(testTenantType, "df-tenant")
	const objID ids.ObjectID = 10
	evID, _ := makeUUID(1)
	at1 := ids.EpochMicros(1_000_000)
	at2 := ids.EpochMicros(2_000_000)

	t.Run("missing record under DISK_FULL", func(t *testing.T) {
		f := checkcore.NewFindings(nil, nil)
		err := Check(Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: map[string]string{}}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, objID, tn, evID)})},
			},
			Objects: []ObjectConfig{{ID: objID, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 1 << 20}},
			SpaceWindows: []history.DiskSpaceWindow{{
				Life:    0,
				SetMark: opt.Some(history.DiskSpaceMark{At: 0, SpaceGen: 1, StopBytes: 100, AvailBytes: 50}),
				AckMark: opt.Some(history.DiskSpaceMark{At: 1, SpaceGen: 2, StopBytes: 100, AvailBytes: 50}),
			}},
			Findings: f,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !hasViolation(f.Violations(), "EV-12", "without writing a 0x02") {
			t.Fatalf("got violations %+v, want EV-12 missing write", f.Violations())
		}
	})

	t.Run("disabled completed_max_age=0 allows absence", func(t *testing.T) {
		f := checkcore.NewFindings(nil, nil)
		err := Check(Input{
			ShardMap:      sm,
			LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: map[string]string{}}},
			CommitsByShard: map[ids.ShardID][]history.Commit{
				sid: {mustEncodeEntry(t, 1, logentry.TableDelete{Key: activeKey(t, objID, tn, evID)})},
			},
			Objects:  []ObjectConfig{{ID: objID, TenantType: testTenantType, CompletedMaxAgeMicros: 0, CompletedMaxSizeBytes: 1 << 20}},
			Findings: f,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations for completed_max_age=0: %+v", f.Violations())
		}
	})

	t.Run("out-of-order eviction fails EV-12", func(t *testing.T) {
		ev2, _ := makeUUID(2)
		tbl := map[string]string{}
		rk1, rv1, tk1, sz1 := putCompletedRecord(t, tbl, objID, tn, evID, at1, consumerkey.CompletedOutcomeAck)
		rk2, rv2, tk2, _ := putCompletedRecord(t, tbl, objID, tn, ev2, at2, consumerkey.CompletedOutcomeAck)
		// Only ev1 remains live after evicting newer ev2.
		delete(tbl, string(rk2))
		delete(tbl, string(tk2))
		writeValidCounts(t, tbl, objID, tn, 1, sz1, at1)

		f := checkcore.NewFindings(nil, nil)
		err := Check(Input{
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
			Objects:  []ObjectConfig{{ID: objID, TenantType: testTenantType, CompletedMaxAgeMicros: 60_000_000, CompletedMaxSizeBytes: 1 << 20}},
			Findings: f,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !hasViolation(f.Violations(), "EV-12", "while older event") {
			t.Fatalf("got violations %+v, want EV-12 eviction order", f.Violations())
		}
	})
}

func TestEV9ByteRecomputationStaleIndexAndTwoShardIsolation(t *testing.T) {
	sm := shardmap.Default()
	tA, tB, sA, sB := twoShardTenants(sm)
	const objID ids.ObjectID = 20
	ev1, _ := makeUUID(1)
	ev2, _ := makeUUID(2)
	at1 := ids.EpochMicros(10_000)

	// Clean 2-shard identical-object layout passes with zero violations.
	tblA := map[string]string{}
	_, _, _, szA := putCompletedRecord(t, tblA, objID, tA, ev1, at1, consumerkey.CompletedOutcomeAck)
	writeValidCounts(t, tblA, objID, tA, 1, szA, at1)

	tblB := map[string]string{}
	_, _, _, szB := putCompletedRecord(t, tblB, objID, tB, ev2, at1, consumerkey.CompletedOutcomeTerm)
	writeValidCounts(t, tblB, objID, tB, 1, szB, at1)

	cleanF := checkcore.NewFindings(nil, nil)
	if err := Check(Input{
		ShardMap: sm,
		LayersByShard: map[ids.ShardID]history.Model{
			sA: {Tables: tblA},
			sB: {Tables: tblB},
		},
		Findings: cleanF,
	}); err != nil {
		t.Fatal(err)
	}
	if len(cleanF.Violations()) != 0 {
		t.Fatalf("clean 2-shard layout violations = %+v, want none", cleanF.Violations())
	}

	// Wrong 0x00 SizeBytes by +1 fails EV-9.
	badBytesTbl := map[string]string{}
	for k, v := range tblA {
		badBytesTbl[k] = v
	}
	badShardCounts, err := consumerkey.EncodeCompletedCounts(consumerkey.CompletedCounts{
		Count:             1,
		SizeBytes:         szA + 1,
		OldestCompletedAt: opt.Some(at1),
	})
	if err != nil {
		t.Fatal(err)
	}
	badBytesTbl[string(consumerkey.CompletedShardCountsKey(objID))] = string(badShardCounts)
	badF := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sA: {Tables: badBytesTbl}}, Findings: badF}); err != nil {
		t.Fatal(err)
	}
	if !hasViolation(badF.Violations(), "EV-9", "0x00 counts mismatch") {
		t.Fatalf("got violations %+v, want EV-9 0x00 counts mismatch", badF.Violations())
	}

	// Wrong 0x01 SizeBytes by +1 fails EV-9 independently of 0x00.
	badTenantTbl := map[string]string{}
	for k, v := range tblA {
		badTenantTbl[k] = v
	}
	tCountsKey, err := consumerkey.CompletedCountsKey(objID, tA)
	if err != nil {
		t.Fatal(err)
	}
	badTenantCounts, err := consumerkey.EncodeCompletedCounts(consumerkey.CompletedCounts{
		Count:             1,
		SizeBytes:         szA + 1,
		OldestCompletedAt: opt.Some(at1),
	})
	if err != nil {
		t.Fatal(err)
	}
	badTenantTbl[string(tCountsKey)] = string(badTenantCounts)
	badTF := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sA: {Tables: badTenantTbl}}, Findings: badTF}); err != nil {
		t.Fatal(err)
	}
	if !hasViolation(badTF.Violations(), "EV-9", "0x01 counts mismatch") {
		t.Fatalf("got violations %+v, want EV-9 0x01 counts mismatch", badTF.Violations())
	}

	// Stale 0x03 key fails EV-9.
	staleTbl := map[string]string{}
	for k, v := range tblA {
		staleTbl[k] = v
	}
	staleTK, err := consumerkey.CompletedByTimeKey(objID, tA, at1+500, ev1)
	if err != nil {
		t.Fatal(err)
	}
	staleTbl[string(staleTK)] = ""
	staleF := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sA: {Tables: staleTbl}}, Findings: staleF}); err != nil {
		t.Fatal(err)
	}
	if !hasViolation(staleF.Violations(), "EV-9", "stale duplicate 0x03") {
		t.Fatalf("got violations %+v, want EV-9 stale duplicate 0x03", staleF.Violations())
	}

	// Cross-shard identical 0x02 key fails SH-1.
	dupF := checkcore.NewFindings(nil, nil)
	if err := Check(Input{
		ShardMap: sm,
		LayersByShard: map[ids.ShardID]history.Model{
			sA: {Tables: tblA},
			sB: {Tables: tblA},
		},
		Findings: dupF,
	}); err != nil {
		t.Fatal(err)
	}
	if !hasViolation(dupF.Violations(), "SH-1", "appears on both") {
		t.Fatalf("got violations %+v, want SH-1 cross-shard duplicate", dupF.Violations())
	}

	// Tenant bytes stuffed into 0x11 fail EV-9.
	corrupt11 := map[string]string{}
	for k, v := range tblA {
		corrupt11[k] = v
	}
	bk, err := consumerkey.CompletedBucketByIDKey(objID, tA.Bucket())
	if err != nil {
		t.Fatal(err)
	}
	corrupt11[string(append(bytes.Clone(bk), []byte("tenant-a")...))] = string(consumerkey.EncodeCompletedBucketOldestAt(at1))
	c11F := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{sA: {Tables: corrupt11}}, Findings: c11F}); err != nil {
		t.Fatal(err)
	}
	if !hasViolation(c11F.Violations(), "EV-9", "malformed completed_event key") {
		t.Fatalf("got violations %+v, want EV-9 malformed 0x11 key", c11F.Violations())
	}
}

func TestEV11CausedByCrashTruncatedStreamAndOutbox(t *testing.T) {
	sm := shardmap.Default()
	tn := keyspace.ForTenant(testTenantType, "cb-tenant")
	sid := sm.ShardForTenant(testTenantType, "cb-tenant")
	ev1, s1 := makeUUID(1)
	ev2, s2 := makeUUID(2)
	_, sExt := makeUUID(3)
	outID, _ := makeUUID(9)

	// Crash-truncated history: InvokeRequestEvent exists, EndRequestEvent absent.
	events := []history.Event{{
		Index:  0,
		Op:     0,
		Worker: 0,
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

	makeStreamCommit := func(caused [][16]byte) history.Commit {
		raw, err := logentry.EncodeStreamEvent(logentry.StreamEvent{
			EventID:      outID,
			Seq:          1,
			HasTenant:    true,
			TenantTypeID: testTenantType,
			Tenant:       "cb-tenant",
			CausedBy:     caused,
			Payload:      logentry.NewEventBytes([]byte("p")),
		})
		if err != nil {
			t.Fatal(err)
		}
		return mustEncodeEntry(t, 5, logentry.StreamAppend{Stream: 1, Position: 1, Events: [][]byte{raw}})
	}
	makeOutboxCommit := func(caused [][16]byte) history.Commit {
		pk, err := outboxkey.OutboxPayloadKey(1, outboxkey.OutboxGroup{Src: tn, Dst: tn, Target: 1}, outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1})
		if err != nil {
			t.Fatal(err)
		}
		pv, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{
			EventID:         outID,
			EmittedAtMicros: 100,
			CatalogVersion:  1,
			OriginShardID:   sid,
			Columns:         []byte{1},
			CausedBy:        caused,
		})
		if err != nil {
			t.Fatal(err)
		}
		return mustEncodeEntry(t, 6, logentry.TablePut{Key: pk, Value: pv})
	}

	// Clean ordered deduplicated [ev1, ev2] passes on crash-truncated op.
	cleanF := checkcore.NewFindings(nil, nil)
	if err := Check(Input{
		ShardMap: sm,
		CommitsByShard: map[ids.ShardID][]history.Commit{
			sid: {makeStreamCommit([][16]byte{ev1, ev2}), makeOutboxCommit([][16]byte{ev1, ev2})},
		},
		Ops:       ops,
		CommitOps: map[logentry.LSN]int{5: 0, 6: 0},
		Findings:  cleanF,
	}); err != nil {
		t.Fatal(err)
	}
	if len(cleanF.Violations()) != 0 {
		t.Fatalf("clean crash-truncated caused_by violations = %+v, want none", cleanF.Violations())
	}

	// Missing first settlement [ev2] fails EV-11 on both Stream and Outbox.
	badF := checkcore.NewFindings(nil, nil)
	if err := Check(Input{
		ShardMap: sm,
		CommitsByShard: map[ids.ShardID][]history.Commit{
			sid: {makeStreamCommit([][16]byte{ev2}), makeOutboxCommit([][16]byte{ev2, ev1})},
		},
		Ops:       ops,
		CommitOps: map[logentry.LSN]int{5: 0, 6: 0},
		Findings:  badF,
	}); err != nil {
		t.Fatal(err)
	}
	if !hasViolation(badF.Violations(), "EV-11", "stream 1 event 0 has _caused_by") {
		t.Fatalf("got violations %+v, want EV-11 stream caused_by mismatch", badF.Violations())
	}
	if !hasViolation(badF.Violations(), "EV-11", "outbox event") {
		t.Fatalf("got violations %+v, want EV-11 outbox caused_by mismatch", badF.Violations())
	}
}

func TestSE8PurgedTenantBytesAndUnmodelledRead(t *testing.T) {
	sm := shardmap.Default()
	const tenantID = "purge-marker-xyz-99"
	tn := keyspace.ForTenant(testTenantType, tenantID)
	sid := sm.ShardForTenant(testTenantType, tenantID)
	var raw [16]byte
	binary.BigEndian.PutUint64(raw[8:], 77)

	f := checkcore.NewFindings(nil, nil)
	err := Check(Input{
		ShardMap:      sm,
		LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: map[string]string{}}},
		PurgedTenants: []PurgedTenantSpec{{Tenant: tn, TenantID: tenantID, ShardID: sid, PurgeLSN: 4}},
		CompactedRawBytes: map[ids.ShardID][]byte{
			sid: []byte("leftover-" + tenantID + "-bytes"),
		},
		Reads: []CompletedReadCheck{{
			Op: history.Op{
				ID:      1,
				Outcome: history.Fail,
				Reason:  "PERMISSION_DENIED",
			},
			ObjectID: 1,
			Tenant:   tn,
			Allows:   true,
			Modelled: false,
		}},
		Findings: f,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !hasViolation(f.Violations(), "SE-8", tenantID) {
		t.Fatalf("got violations %+v, want SE-8 raw tenant bytes", f.Violations())
	}
	if hasViolation(f.Violations(), "AU-1", "") {
		t.Fatalf("unmodelled completed_events() denial credited false AU-1 violation: %+v", f.Violations())
	}
	if got := f.Scenes()[SceneCompletedEventsReadOK]; got != 0 {
		t.Fatalf("unmodelled denied read credited %s=%d, want 0", SceneCompletedEventsReadOK, got)
	}
	_ = raw
}
