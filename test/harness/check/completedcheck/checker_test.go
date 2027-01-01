package completedcheck

import (
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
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
		return outboxCommit(t, tn, sid, lsn, outID, caused)
	}

	if f := runCheck(t, Input{
		CommitsByShard: map[ids.ShardID][]history.Commit{sid: {makeStreamCommit(5, [][16]byte{ev1, ev2}), makeOutboxCommit(6, [][16]byte{ev1, ev2})}},
		Ops:            ops,
		CommitOps:      map[checkcore.CommitRef]int{{Shard: sid, LSN: 5}: 0, {Shard: sid, LSN: 6}: 0},
	}); len(f.Violations()) != 0 {
		t.Fatalf("clean crash-truncated caused_by violations = %+v, want none", f.Violations())
	}

	badF := runCheck(t, Input{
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
		Ops:     txOps,
		Markers: map[int64]int{42: 0},
		CommitsByShard: map[ids.ShardID][]history.Commit{
			sA: {mustEncodeEntry(t, 9, logentry.TablePut{Key: markerKey, Value: []byte{1}}, logentry.StreamAppend{Stream: 1, Position: 1, Events: [][]byte{rawEv}})},
		},
	})
	if !hasViolation(mkF.Violations(), "EV-11", "has _caused_by") {
		t.Fatalf("marker matching missed EV-11: %+v", mkF.Violations())
	}

	// Unmapped OutboxPayload source and missing declared CausalEmit.
	q8Op := history.Op{ID: 0, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}}
	q8 := runCheck(t, Input{
		Ops:            []history.Op{q8Op},
		CommitOps:      map[checkcore.CommitRef]int{{Shard: sA, LSN: 99}: 0},
		CommitsByShard: map[ids.ShardID][]history.Commit{sA: {outboxCommit(t, tA, sA, 5, outID, [][16]byte{ev1})}, sB: {streamCommit(t, 8, outID, nil)}},
	})
	if !hasViolation(q8.Violations(), "EV-11", "destination stream") || q8.Scenes()[SceneCausedByUnmappedEmitCommit] != 2 {
		t.Fatalf("Q8 missed unmapped OutboxPayload or count: violations=%+v scenes=%v", q8.Violations(), q8.Scenes())
	}

	q9Op := history.Op{ID: 0, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{CausalEmits: []history.CausalEmit{{Kind: history.CausalEmitOutbox, Target: "s"}}}}}
	q9 := runCheck(t, Input{
		Ops:            []history.Op{q9Op},
		CommitOps:      map[checkcore.CommitRef]int{{Shard: sid, LSN: 5}: 0},
		CommitsByShard: map[ids.ShardID][]history.Commit{sid: {mustEncodeEntry(t, 5)}},
	})
	if !hasViolation(q9.Violations(), "EV-11", "declared causal emit") {
		t.Fatalf("Q9 missed missing declared CausalEmit: %+v", q9.Violations())
	}
}
