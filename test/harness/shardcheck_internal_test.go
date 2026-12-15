package harness

import (
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

func TestCheckCatalogSyncAllowsUnknownDropCommittedAfterCreate(t *testing.T) {
	const (
		dropSQL   = "DROP TABLE IF EXISTS d0"
		createSQL = "CREATE TABLE IF NOT EXISTS d0 (k INT64, PRIMARY KEY (k))"
		insertSQL = "INSERT INTO d0 (k) VALUES (1)"
	)

	makeDDLOp := func(id int, sql string, outcome Outcome, invoked, ended int) Op {
		return Op{
			ID: id,
			Request: &Request{
				Method: MethodExecuteTx,
				Life:   0,
				Steps:  []Step{{SQL: sql}},
			},
			Outcome: outcome,
			Invoked: invoked,
			Ended:   ended,
		}
	}

	makeNotFoundInsertOp := func(id, invoked, ended int) Op {
		return Op{
			ID: id,
			Request: &Request{
				Method: MethodExecuteTx,
				Life:   0,
				Steps:  []Step{{SQL: insertSQL}},
			},
			Outcome: Fail,
			Reason:  reasons.ObjectNotFound.Reason(),
			Error:   "the table d0 does not exist",
			Invoked: invoked,
			Ended:   ended,
		}
	}

	t.Run("unknown drop before create", func(t *testing.T) {
		ops := []Op{
			makeDDLOp(0, dropSQL, Unknown, 0, 1),
			makeDDLOp(1, createSQL, OK, 2, 3),
			makeNotFoundInsertOp(2, 4, 5),
		}
		vs := CheckCatalogSync(nil, ops)
		if len(vs) != 0 {
			t.Fatalf("got %d violations %v, want 0", len(vs), vs)
		}
	})

	t.Run("ok drop before create", func(t *testing.T) {
		ops := []Op{
			makeDDLOp(0, dropSQL, OK, 0, 1),
			makeDDLOp(1, createSQL, OK, 2, 3),
			makeNotFoundInsertOp(2, 4, 5),
		}
		vs := CheckCatalogSync(nil, ops)
		if len(vs) != 1 || vs[0].Invariant != "SH-3" {
			t.Fatalf("got violations %v, want 1 SH-3 violation", vs)
		}
	})

	t.Run("unknown drop invoked after failed insert", func(t *testing.T) {
		ops := []Op{
			makeDDLOp(0, createSQL, OK, 0, 1),
			makeNotFoundInsertOp(1, 2, 3),
			makeDDLOp(2, dropSQL, Unknown, 4, 5),
		}
		vs := CheckCatalogSync(nil, ops)
		if len(vs) != 1 || vs[0].Invariant != "SH-3" {
			t.Fatalf("got violations %v, want 1 SH-3 violation", vs)
		}
	})
}

func TestCheckCatalogSyncHandlesReplayedKeyedCreateTable(t *testing.T) {
	const (
		createSQL = "CREATE TABLE d0 (k INT64, PRIMARY KEY (k))"
		dropSQL   = "DROP TABLE d0"
		selectSQL = "SELECT * FROM d0"
		key       = "ddl-10"
	)

	makeKeyedDDL := func(id int, sql, k string, outcome Outcome, replayedResp bool, invoked, ended int) Op {
		var res *Response
		if outcome == OK {
			res = &Response{Replayed: replayedResp}
		}
		return Op{
			ID: id,
			Request: &Request{
				Method: MethodExecuteTx,
				Life:   0,
				Key:    k,
				Steps:  []Step{{SQL: sql}},
			},
			Outcome:  outcome,
			Response: res,
			Invoked:  invoked,
			Ended:    ended,
		}
	}

	makeNotFoundSelect := func(id, invoked, ended int) Op {
		return Op{
			ID: id,
			Request: &Request{
				Method: MethodQuery,
				Life:   0,
				Steps:  []Step{{SQL: selectSQL}},
			},
			Outcome: Fail,
			Reason:  reasons.ObjectNotFound.Reason(),
			Error:   "the table d0 does not exist",
			Invoked: invoked,
			Ended:   ended,
		}
	}

	t.Run("ok create then drop then replayed create allows OBJECT_NOT_FOUND", func(t *testing.T) {
		ops := []Op{
			makeKeyedDDL(0, createSQL, key, OK, false, 0, 1),
			makeKeyedDDL(1, dropSQL, "", OK, false, 2, 3),
			makeKeyedDDL(2, createSQL, key, OK, true, 4, 5),
			makeNotFoundSelect(3, 6, 7),
		}
		if vs := CheckCatalogSync(nil, ops); len(vs) != 0 {
			t.Fatalf("got %d violations %v, want 0", len(vs), vs)
		}
	})

	t.Run("unknown create then drop then replayed create allows OBJECT_NOT_FOUND", func(t *testing.T) {
		ops := []Op{
			makeKeyedDDL(0, createSQL, key, Unknown, false, 0, 1),
			makeKeyedDDL(1, dropSQL, "", OK, false, 2, 3),
			makeKeyedDDL(2, createSQL, key, OK, true, 4, 5),
			makeNotFoundSelect(3, 6, 7),
		}
		if vs := CheckCatalogSync(nil, ops); len(vs) != 0 {
			t.Fatalf("got %d violations %v, want 0", len(vs), vs)
		}
	})

	t.Run("unknown create confirmed by replay without drop reports SH-3", func(t *testing.T) {
		ops := []Op{
			makeKeyedDDL(0, createSQL, key, Unknown, false, 0, 1),
			makeKeyedDDL(1, createSQL, key, OK, true, 2, 3),
			makeNotFoundSelect(2, 4, 5),
		}
		vs := CheckCatalogSync(nil, ops)
		if len(vs) != 1 || vs[0].Invariant != "SH-3" {
			t.Fatalf("got violations %v, want 1 SH-3 violation", vs)
		}
	})
}

func TestCheckShardPlacementReportsMisplacedBitmapKeys(t *testing.T) {
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{
			{SQL: createTenantType},
			{SQL: createMarkerTable},
			{SQL: createRuleTables[0]}, // np
			{SQL: createRuleTables[2]}, // ap
			{SQL: createRuleTables[5]}, // bm
			{SQL: createRuleTables[6]}, // tn_bm
		}, key: ddlMarkerKey(1)},
	}
	_, _, merged := runScript(t, reqs, []Outcome{OK})
	smBytes := merged.Tables[string(keyspace.ShardMapKey())]
	if smBytes == "" {
		t.Fatal("merged state missing ShardMap key")
	}
	sm, err := shardmap.Unmarshal([]byte(smBytes))
	if err != nil {
		t.Fatal(err)
	}
	sharedTbl := tableOf(t, merged, bmTable)
	tenantTbl := tableOf(t, merged, tbmTable)
	sharedDesc := merged.Tables[string(catalog.DescriptorKey(sharedTbl.ID))]
	tenantDesc := merged.Tables[string(catalog.DescriptorKey(tenantTbl.ID))]

	const tn = "tenant-a"
	rightTenantShard := sm.ShardForTenant(tenantType, tn)
	wrongTenantShard := shardmap.GlobalID
	if wrongTenantShard == rightTenantShard {
		wrongTenantShard = "shard_1"
	}
	wrongSharedShard := "shard_1"

	sharedFwd, err := keyspace.BitmapForwardKey(uint64(sharedTbl.ID), uint64(sharedTbl.Indexes[0].ID), keyspace.NoTenant(), keyspace.BitmapOf(keyspace.Int64(1)), 0)
	if err != nil {
		t.Fatal(err)
	}
	sharedMap, err := keyspace.RowIdMapKey(uint64(sharedTbl.ID), keyspace.NoTenant(), 1)
	if err != nil {
		t.Fatal(err)
	}
	sharedCtr, err := keyspace.RowIdCounterKey(uint64(sharedTbl.ID), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	kt := keyspace.ForTenant(tenantType, tn)
	tenantFwd, err := keyspace.BitmapForwardKey(uint64(tenantTbl.ID), uint64(tenantTbl.Indexes[0].ID), kt, keyspace.BitmapOf(keyspace.Int64(1)), 0)
	if err != nil {
		t.Fatal(err)
	}
	tenantMap, err := keyspace.RowIdMapKey(uint64(tenantTbl.ID), kt, 1)
	if err != nil {
		t.Fatal(err)
	}
	tenantCtr, err := keyspace.RowIdCounterKey(uint64(tenantTbl.ID), kt)
	if err != nil {
		t.Fatal(err)
	}

	var ch bitmap.Chunk
	ch.Set(1)
	chunkVal := string(ch.Encode())

	baseLayers := func() map[string]Model {
		meta := map[string]string{
			string(keyspace.ShardMapKey()):              smBytes,
			string(catalog.DescriptorKey(sharedTbl.ID)): sharedDesc,
			string(catalog.DescriptorKey(tenantTbl.ID)): tenantDesc,
		}
		m := map[string]Model{
			shardmap.MetaID:   {Tables: meta},
			shardmap.GlobalID: {Tables: map[string]string{}},
			"shard_1":         {Tables: map[string]string{}},
		}
		if _, ok := m[rightTenantShard]; !ok {
			m[rightTenantShard] = Model{Tables: map[string]string{}}
		}
		if _, ok := m[wrongTenantShard]; !ok {
			m[wrongTenantShard] = Model{Tables: map[string]string{}}
		}
		return m
	}

	// Honest placement of all shared and tenanted bitmap keys passes with 0 violations.
	honest := baseLayers()
	honest[shardmap.GlobalID].Tables[string(sharedFwd)] = chunkVal
	honest[shardmap.GlobalID].Tables[string(sharedMap)] = "pk"
	honest[shardmap.GlobalID].Tables[string(sharedCtr)] = "00000001"
	honest[rightTenantShard].Tables[string(tenantFwd)] = chunkVal
	honest[rightTenantShard].Tables[string(tenantMap)] = "pk"
	honest[rightTenantShard].Tables[string(tenantCtr)] = "00000001"
	if vs := CheckShardPlacement(honest, nil); len(vs) > 0 {
		t.Fatalf("CheckShardPlacement reported %v on honest placement, want none", vs)
	}

	for _, tc := range []struct {
		name       string
		wrongShard string
		key        []byte
		wantWord   string
	}{
		{"misplaced shared index_entry", wrongSharedShard, sharedFwd, "index"},
		{"misplaced shared row_id_map", wrongSharedShard, sharedMap, "row_id_map"},
		{"misplaced shared row_id_counter", wrongSharedShard, sharedCtr, "row_id_counter"},
		{"misplaced tenanted index_entry", wrongTenantShard, tenantFwd, "index"},
		{"misplaced tenanted row_id_map", wrongTenantShard, tenantMap, "row_id_map"},
		{"misplaced tenanted row_id_counter", wrongTenantShard, tenantCtr, "row_id_counter"},
		{"tenanted row_id_counter on meta", shardmap.MetaID, tenantCtr, "row_id_counter"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layers := baseLayers()
			layers[tc.wrongShard] = Model{Tables: maps.Clone(layers[tc.wrongShard].Tables)}
			layers[tc.wrongShard].Tables[string(tc.key)] = chunkVal
			vs := CheckShardPlacement(layers, nil)
			found := false
			for _, v := range vs {
				if v.Invariant == "SH-1" && strings.Contains(v.Message, tc.wantWord) {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("CheckShardPlacement reported %v, want SH-1 mentioning %q", vs, tc.wantWord)
			}
		})
	}
}

// TestCheckCatalogSyncAllowsTheDropOfAStream gives CheckCatalogSync the
// catalog sync entry of a Data Shard after a DROP STREAM, which deletes the
// stream from the Stream layer, and one that deletes positions of a stream
// without dropping it, which no sync does.
func TestCheckCatalogSyncAllowsTheDropOfAStream(t *testing.T) {
	frames := func(d logentry.StreamDelete) []commitlog.FrameEntry {
		meta, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: time.Unix(1, 0), Mutations: []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(9)}}})
		if err != nil {
			t.Fatal(err)
		}
		data, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: time.Unix(1, 0), CatalogVersion: 1, Mutations: []logentry.Mutation{d}})
		if err != nil {
			t.Fatal(err)
		}
		return []commitlog.FrameEntry{{ShardID: shardmap.MetaID, LSN: 1, Data: meta}, {ShardID: shardmap.GlobalID, LSN: 1, Data: data}}
	}
	if vs := CheckCatalogSync(frames(logentry.StreamDelete{Stream: 9, Drop: true}), nil); len(vs) != 0 {
		t.Fatalf("the sync of a dropped Stream: got the violations %v, want none", vs)
	}
	vs := CheckCatalogSync(frames(logentry.StreamDelete{Stream: 9, Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}}), nil)
	if len(vs) != 1 || vs[0].Invariant != "SH-3" || !strings.Contains(vs[0].Message, "deletes positions of stream 9 without dropping it") {
		t.Fatalf("the sync of positions of a stream: got the violations %v, want one of SH-3", vs)
	}
}

// The key of the fence of a tenant is on the Data Shard of the tenant, and
// has a tenant. CheckShardPlacement reports one on another shard, one with
// no tenant, and one that does not decode.
func TestCheckShardPlacementReportsMisplacedTenantFence(t *testing.T) {
	sm := shardmap.Default()
	smBytes, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	const tn = "tenant-a"
	right := sm.ShardForTenant(tenantType, tn)
	wrong := shardmap.GlobalID
	if wrong == right {
		wrong = shardmap.DataShardID(1)
	}
	layers := func() map[string]Model {
		m := map[string]Model{shardmap.MetaID: {Tables: map[string]string{string(keyspace.ShardMapKey()): string(smBytes)}}}
		for _, id := range []string{shardmap.GlobalID, right, wrong} {
			m[id] = Model{Tables: map[string]string{}}
		}
		return m
	}
	key := func(kt keyspace.Tenant) string {
		k, err := keyspace.TenantFenceKey(kt)
		if err != nil {
			t.Fatal(err)
		}
		return string(k)
	}
	fence := key(keyspace.ForTenant(tenantType, tn))
	honest := layers()
	honest[right].Tables[fence] = "x"
	if vs := CheckShardPlacement(honest, nil); len(vs) > 0 {
		t.Fatalf("CheckShardPlacement reported %v for the fence on the shard of its tenant, want none", vs)
	}
	for _, tc := range []struct {
		shard, key, word string
	}{
		{shardmap.MetaID, fence, "is on shard"},
		{wrong, fence, "is on shard"},
		{right, key(keyspace.NoTenant()), "has no tenant"},
		{shardmap.GlobalID, key(keyspace.NoTenant()), "has no tenant"},
		{right, fence + "\x00", "does not decode"},
	} {
		l := layers()
		l[tc.shard].Tables[tc.key] = "x"
		vs := CheckShardPlacement(l, nil)
		if len(vs) != 1 || vs[0].Invariant != "SH-1" || !strings.Contains(vs[0].Message, "tenant_fence key") || !strings.Contains(vs[0].Message, tc.word) {
			t.Errorf("CheckShardPlacement of the key %x on %q reported %v, want one SH-1 of a tenant_fence key that %s", tc.key, tc.shard, vs, tc.word)
		}
	}
	entry, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: time.Unix(1, 0), Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte(fence), Value: []byte("x")}}})
	if err != nil {
		t.Fatal(err)
	}
	if vs := CheckShardPlacement(layers(), map[string][]Commit{wrong: {{LSN: 1, Data: entry}}}); len(vs) == 0 {
		t.Error("CheckShardPlacement reported nothing for a commit that wrote the fence on another shard")
	}
}

func TestCheckShardPlacementReportsMisplacedStreamAndScheduleState(t *testing.T) {
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{
			{SQL: createMarkerTable},
			{SQL: "CREATE TYPE " + nomCodeType + " AS STRING"}, {SQL: createRuleTables[0]},
			{SQL: globalKeepSpec.create()},
		}, key: ddlMarkerKey(1)},
	}
	_, _, merged := runScript(t, reqs, []Outcome{OK})
	smBytes := merged.Tables[string(keyspace.ShardMapKey())]
	sm, err := shardmap.Unmarshal([]byte(smBytes))
	if err != nil {
		t.Fatal(err)
	}
	keepTarget, err := catalog.DecodeNameTarget([]byte(merged.Tables[string(catalog.NameKey(catalog.PublicID, globalKeepStream))]))
	if err != nil {
		t.Fatal(err)
	}
	keepID := logentry.StreamID(keepTarget.ID)

	const tn = "tenant-a"
	rightTenantShard := sm.ShardForTenant(tenantType, tn)
	wrongTenantShard := shardmap.GlobalID
	if wrongTenantShard == rightTenantShard {
		wrongTenantShard = "shard_1"
	}
	wrongSharedShard := "shard_1"

	tenantConsKey, err := keyspace.ConsumerTenantStatsKey(99, keyspace.ForTenant(tenantType, tn))
	if err != nil {
		t.Fatal(err)
	}
	consShardMetaKey := keyspace.ConsumerShardMetaKey(99)
	consDLQAgeKey, err := keyspace.ConsumerDLQAgeKey(99, 1000, keyspace.ForTenant(tenantType, tn))
	if err != nil {
		t.Fatal(err)
	}
	consWaitKey, err := keyspace.ConsumerWaitDueKey(99, 1000, keyspace.ForTenant(tenantType, tn))
	if err != nil {
		t.Fatal(err)
	}
	consSeekKey, err := keyspace.ConsumerSeekKey(99, keyspace.ForTenant(tenantType, tn))
	if err != nil {
		t.Fatal(err)
	}
	streamEndKey := keyspace.StreamEndKey(uint64(keepID))
	streamMetaKey := keyspace.StreamShardStatsKey(uint64(keepID))
	scheduleStateKey := keyspace.ScheduleStateKey(77)

	sharedEvBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Seq: 1, Payload: []byte("a")})
	if err != nil {
		t.Fatal(err)
	}
	tenantEvBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Seq: 1, HasTenant: true, TenantTypeID: tenantType, Tenant: tn, Payload: []byte("b")})
	if err != nil {
		t.Fatal(err)
	}

	baseLayers := func() map[string]Model {
		meta := map[string]string{
			string(keyspace.ShardMapKey()):                          smBytes,
			string(catalog.DescriptorKey(catalog.ObjectID(keepID))): merged.Tables[string(catalog.DescriptorKey(catalog.ObjectID(keepID)))],
		}
		m := map[string]Model{
			shardmap.MetaID:   {Tables: meta},
			shardmap.GlobalID: {Tables: map[string]string{}, Streams: map[logentry.StreamID][]StreamEvent{}},
			"shard_1":         {Tables: map[string]string{}, Streams: map[logentry.StreamID][]StreamEvent{}},
		}
		if _, ok := m[rightTenantShard]; !ok {
			m[rightTenantShard] = Model{Tables: map[string]string{}, Streams: map[logentry.StreamID][]StreamEvent{}}
		}
		if _, ok := m[wrongTenantShard]; !ok {
			m[wrongTenantShard] = Model{Tables: map[string]string{}, Streams: map[logentry.StreamID][]StreamEvent{}}
		}
		return m
	}

	// Honest placement passes with 0 violations.
	honest := baseLayers()
	honest[rightTenantShard].Tables[string(tenantConsKey)] = "x"
	honest[shardmap.GlobalID].Tables[string(consShardMetaKey)] = "x"
	honest["shard_1"].Tables[string(consShardMetaKey)] = "x"
	honest[rightTenantShard].Tables[string(consDLQAgeKey)] = "x"
	honest[rightTenantShard].Tables[string(consSeekKey)] = ""
	honest[rightTenantShard].Tables[string(consWaitKey)] = ""
	honest[shardmap.GlobalID].Tables[string(streamEndKey)] = "x"
	honest[shardmap.GlobalID].Tables[string(streamMetaKey)] = "x"
	honest[shardmap.GlobalID].Tables[string(scheduleStateKey)] = "x"
	honest[shardmap.GlobalID].Streams[keepID] = []StreamEvent{{Pos: 0, Data: string(sharedEvBytes)}}
	honest[rightTenantShard].Streams[keepID] = []StreamEvent{{Pos: 0, Data: string(tenantEvBytes)}}
	if vs := CheckShardPlacement(honest, nil); len(vs) > 0 {
		t.Fatalf("CheckShardPlacement reported %v on honest placement, want none", vs)
	}

	assertSH1 := func(t *testing.T, vs []Violation, wantWord string) {
		t.Helper()
		for _, v := range vs {
			if v.Invariant == "SH-1" && strings.Contains(v.Message, wantWord) {
				return
			}
		}
		t.Errorf("CheckShardPlacement reported %v, want SH-1 mentioning %q", vs, wantWord)
	}

	t.Run("misplaced consumer_state", func(t *testing.T) {
		l := baseLayers()
		l[wrongTenantShard].Tables[string(tenantConsKey)] = "x"
		assertSH1(t, CheckShardPlacement(l, nil), "consumer_state")

		l2 := baseLayers()
		l2[shardmap.MetaID].Tables[string(tenantConsKey)] = "x"
		assertSH1(t, CheckShardPlacement(l2, nil), "consumer_state")

		l3 := baseLayers()
		l3[shardmap.MetaID].Tables[string(consShardMetaKey)] = "x"
		assertSH1(t, CheckShardPlacement(l3, nil), "consumer_state shard meta")

		l4 := baseLayers()
		l4[wrongTenantShard].Tables[string(consDLQAgeKey)] = "x"
		assertSH1(t, CheckShardPlacement(l4, nil), "consumer_state DLQ age")

		l5 := baseLayers()
		l5[shardmap.MetaID].Tables[string(consDLQAgeKey)] = "x"
		assertSH1(t, CheckShardPlacement(l5, nil), "consumer_state DLQ age")

		l6 := baseLayers()
		l6[wrongTenantShard].Tables[string(consSeekKey)] = ""
		assertSH1(t, CheckShardPlacement(l6, nil), "consumer_state SEEK backfill")

		l7 := baseLayers()
		l7[wrongTenantShard].Tables[string(consWaitKey)] = ""
		assertSH1(t, CheckShardPlacement(l7, nil), "consumer_state earliest waiting event")
	})

	t.Run("stream_end and stream_meta on meta", func(t *testing.T) {
		l := baseLayers()
		l[shardmap.MetaID].Tables[string(streamEndKey)] = "x"
		assertSH1(t, CheckShardPlacement(l, nil), "stream metadata key")

		l2 := baseLayers()
		l2[shardmap.MetaID].Tables[string(streamMetaKey)] = "x"
		assertSH1(t, CheckShardPlacement(l2, nil), "stream metadata key")
	})

	t.Run("schedule_state off the Global Shard", func(t *testing.T) {
		for _, shard := range []string{shardmap.MetaID, "shard_1"} {
			l := baseLayers()
			l[shard].Tables[string(scheduleStateKey)] = "x"
			assertSH1(t, CheckShardPlacement(l, nil), "schedule_state")
		}
	})

	t.Run("misplaced stream events", func(t *testing.T) {
		l := baseLayers()
		l[wrongSharedShard].Streams[keepID] = []StreamEvent{{Pos: 0, Data: string(sharedEvBytes)}}
		assertSH1(t, CheckShardPlacement(l, nil), "stream")

		l2 := baseLayers()
		l2[wrongTenantShard].Streams[keepID] = []StreamEvent{{Pos: 0, Data: string(tenantEvBytes)}}
		assertSH1(t, CheckShardPlacement(l2, nil), "stream")
	})

	t.Run("the keys of another tenant type", func(t *testing.T) {
		const otherType = tenantType + 1
		var otherTn string
		for i := 0; otherTn == ""; i++ {
			if id := fmt.Sprintf("tenant-%d", i); sm.ShardForTenant(otherType, id) != sm.ShardForTenant(tenantType, id) {
				otherTn = id
			}
		}
		right, wrong := sm.ShardForTenant(otherType, otherTn), sm.ShardForTenant(tenantType, otherTn)
		kt := keyspace.ForTenant(otherType, otherTn)
		var tableKeys [][]byte
		for _, f := range []func() ([]byte, error){
			func() ([]byte, error) { return keyspace.IdempotencyKeyPrefix(kt) },
			func() ([]byte, error) { return keyspace.StreamEventPrefix(uint64(keepID), kt) },
			func() ([]byte, error) { return keyspace.ConsumerStatePrefix(99, kt) },
			func() ([]byte, error) { return keyspace.ConsumerSeekKey(99, kt) },
		} {
			k, err := f()
			if err != nil {
				t.Fatal(err)
			}
			tableKeys = append(tableKeys, k)
		}
		evBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Seq: 1, HasTenant: true, TenantTypeID: otherType, Tenant: otherTn, Payload: []byte("c")})
		if err != nil {
			t.Fatal(err)
		}
		place := func(shard string) map[string]Model {
			l := baseLayers()
			if _, ok := l[shard]; !ok {
				l[shard] = Model{Tables: map[string]string{}, Streams: map[logentry.StreamID][]StreamEvent{}}
			}
			for _, k := range tableKeys {
				l[shard].Tables[string(k)] = ""
			}
			l[shard].Streams[keepID] = []StreamEvent{{Pos: 0, Data: string(evBytes)}}
			return l
		}
		if vs := CheckShardPlacement(place(right), nil); len(vs) > 0 {
			t.Fatalf("CheckShardPlacement reported %v for the keys of the tenant type %d on its shard %q, want none", vs, otherType, right)
		}
		vs := CheckShardPlacement(place(wrong), nil)
		for _, word := range []string{"idempotency key", "stream_event key", "consumer_state key", "consumer_state SEEK backfill", "stream"} {
			assertSH1(t, vs, word)
		}
	})

	t.Run("misplaced stream commit mutations", func(t *testing.T) {
		makeEntry := func(mut logentry.Mutation) []byte {
			b, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: time.Unix(1, 0), Mutations: []logentry.Mutation{mut}})
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
		stApp := logentry.StreamAppend{Stream: keepID, Position: 0, Events: [][]byte{tenantEvBytes}}
		for _, tc := range []struct {
			name string
			mut  logentry.Mutation
			word string
		}{
			{"StreamAppend", stApp, fmt.Sprintf("stream %d event", keepID)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				entries := map[string][]Commit{wrongTenantShard: {{LSN: 1, Data: makeEntry(tc.mut)}}}
				assertSH1(t, CheckShardPlacement(baseLayers(), entries), tc.word)
			})
		}
	})
}

func TestMergeShardLayersReportsStreamSH1Violations(t *testing.T) {
	t.Run("meta stream rejected", func(t *testing.T) {
		_, vs := mergeShardLayers(map[string]Model{
			shardmap.MetaID: {
				Tables:  map[string]string{},
				Streams: map[logentry.StreamID][]StreamEvent{9: {{Pos: 0, Data: "x"}}},
			},
		})
		if len(vs) != 1 {
			t.Fatalf("mergeShardLayers on meta with a stream reported %v, want 1 SH-1 violation", vs)
		}
	})

	t.Run("per-shard ConsumerShardMetaKey allowed on multiple shards", func(t *testing.T) {
		metaKey := string(keyspace.ConsumerShardMetaKey(99))
		_, vs := mergeShardLayers(map[string]Model{
			shardmap.MetaID:   {Tables: map[string]string{}},
			shardmap.GlobalID: {Tables: map[string]string{metaKey: "a"}},
			"shard_1":         {Tables: map[string]string{metaKey: "b"}},
		})
		if len(vs) != 0 {
			t.Fatalf("mergeShardLayers with ConsumerShardMetaKey on shard_0 and shard_1 reported %v, want none", vs)
		}
	})
}

// refKVScript runs requests that create and write the SHARED tables of the
// load of the tenant types on a server, which stops with SIGTERM, and
// returns its data directory, and the state and the Table / State layer of
// its Global Shard from its stop.
func refKVScript(t *testing.T) (string, State, Model) {
	t.Helper()
	NeedProcesses(t)
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	ddl := slices.Concat(tenantTypeCreateSteps(), []Step{{SQL: createMarkerTable}, {SQL: createTenantMarkerTable}}, ktCreateSteps())
	reqs := []txOp{
		{method: MethodExecuteTx, steps: ddl, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, steps: []Step{
			{SQL: "INSERT INTO " + ktSh + " (k, v, label, w) VALUES (0, 0, 'L0', 'm2'), (1, 1, 'L1', 'm2'), (2, 2, 'L2', 'm2')"},
			{SQL: "INSERT INTO " + ktGlob + " (k, v, w) VALUES (0, 0, 'm2')"},
			markerStep(2),
		}},
		{method: MethodExecuteTx, steps: []Step{{SQL: "DELETE FROM " + ktSh + " WHERE k = 1"}, {SQL: "UPDATE " + ktSh + " SET v = 7 WHERE k = 2"}, markerStep(3)}},
		{method: MethodExecuteTx, tenant: ttOrg, steps: []Step{{SQL: "INSERT INTO " + ktWs + " (name, w) VALUES ('ws', 'm4')"}, markerStepIn(ttOrg, 4)}},
	}
	rec := &recorder{}
	if _, err := runServerLife(Context(t), dir, 0, dataDir, func(addr string) error {
		return sendAll(Context(t), addr, EntryGRPC, 0, 0, reqs, rec)
	}); err != nil {
		t.Fatal(err)
	}
	states, layers, err := openStopAll(dataDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	return dataDir, states[shardmap.GlobalID], layers[shardmap.GlobalID]
}

func TestCheckRefKV(t *testing.T) {
	dataDir, state, global := refKVScript(t)
	vs, matched, err := CheckRefKV(dataDir, global, state.LSN)
	if err != nil || len(vs) > 0 || !matched {
		t.Fatalf("CheckRefKV reported %v, %t, %v on the projection at the stop, want no violation and a match", vs, matched, err)
	}
	var sharedRow string
	for k := range global.Tables {
		if kind, _, ok := keyspace.GroupID([]byte(k)); ok && kind == keys.TableRow && refKVKey([]byte(k), map[uint64]bool{sharedTableID(t, global): true}) {
			sharedRow = k
		}
	}
	if sharedRow == "" {
		t.Fatal("the Global Shard has no row of kt_sh")
	}
	edit := func(f func(m map[string]string)) Model {
		m := Model{Tables: maps.Clone(global.Tables), Streams: global.Streams}
		f(m.Tables)
		return m
	}
	for _, tc := range []struct {
		name  string
		model Model
		lsn   logentry.LSN
		words string
	}{
		{"a projection after the Global Shard", global, state.LSN - 1, fmt.Sprintf("holds the Global Shard up to LSN %d, and the Global Shard is at LSN %d", state.LSN, state.LSN-1)},
		{"a lost row", edit(func(m map[string]string) { m[sharedRow+"\x00"] = "row" }), state.LSN, "lacks keys of the catalog and of the SHARED tables"},
		{"a row that the Global Shard deleted", edit(func(m map[string]string) { delete(m, sharedRow) }), state.LSN, "has keys that the catalog and the SHARED tables of the Global Shard do not have"},
		{"another value", edit(func(m map[string]string) { m[sharedRow] += "x" }), state.LSN, "has other values than the Global Shard"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs, matched, err := CheckRefKV(dataDir, tc.model, tc.lsn)
			if err != nil {
				t.Fatal(err)
			}
			if matched || !slices.ContainsFunc(vs, func(v Violation) bool { return v.Invariant == "OP-3" && strings.Contains(v.Message, tc.words) }) {
				t.Errorf("CheckRefKV reported %v, %t, want a violation of OP-3 that says %q", vs, matched, tc.words)
			}
		})
	}
	// A projection before the Global Shard is rebuilt by the next start.
	if vs, matched, err := CheckRefKV(dataDir, global, state.LSN+1); err != nil || len(vs) > 0 || matched {
		t.Errorf("CheckRefKV reported %v, %t, %v on a projection before the Global Shard, want no violation and no match", vs, matched, err)
	}
}

// sharedTableID returns the ID of the SHARED table kt_sh in the state m.
func sharedTableID(t *testing.T, m Model) uint64 {
	t.Helper()
	ids := map[uint64]bool{}
	scan := func(lower, upper []byte, fn func(key, value []byte) error) error {
		for _, k := range slices.Sorted(maps.Keys(m.Tables)) {
			if k >= string(lower) && (upper == nil || k < string(upper)) {
				if err := fn([]byte(k), []byte(m.Tables[k])); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := catalog.Scan(scan).SharedTables(func(id catalog.ObjectID) error {
		ids[uint64(id)] = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 2 {
		t.Fatalf("the state has the SHARED tables %v, want kt_sh and kt_shx", ids)
	}
	return slices.Min(slices.Collect(maps.Keys(ids)))
}

// TestCheckShardPlacementReportsMisplacedColumnarKeys places the keys of
// the projection of a table with no tenant column and of a table with a
// tenant column: honest placement passes, the key of one .cpart file may be
// on two shards, and a watermark or a mark on another shard than the one of
// its tenant, a key on Meta, and a key of a SHARED table are violations of
// SH-1. The checks of the state report a key of a table with no descriptor.
func TestCheckShardPlacementReportsMisplacedColumnarKeys(t *testing.T) {
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{
			{SQL: createTenantType},
			{SQL: createMarkerTable},
			{SQL: createRuleTables[0]}, // np
			{SQL: createRuleTables[2]}, // ap
			{SQL: createRuleTables[5]}, // bm
			{SQL: createRuleTables[6]}, // tn_bm
		}, key: ddlMarkerKey(1)},
	}
	_, _, merged := runScript(t, reqs, []Outcome{OK})
	smBytes := merged.Tables[string(keyspace.ShardMapKey())]
	sm, err := shardmap.Unmarshal([]byte(smBytes))
	if err != nil {
		t.Fatal(err)
	}
	globalTbl := tableOf(t, merged, bmTable)
	tenantTbl := tableOf(t, merged, tbmTable)
	sharedTbl := *globalTbl
	sharedTbl.ID = globalTbl.ID + 1000
	sharedTbl.Shared = true
	sharedDesc, err := catalog.EncodeDescriptor(&sharedTbl)
	if err != nil {
		t.Fatal(err)
	}

	const tn = "tenant-a"
	kt := keyspace.ForTenant(tenantType, tn)
	right := sm.ShardForTenant(tenantType, tn)
	wrong := shardmap.GlobalID
	if wrong == right {
		wrong = "shard_1"
	}
	var hash [32]byte
	hash[0] = 1
	globalPart := keyspace.ColumnarPartKey(uint64(globalTbl.ID), hash)
	globalWM, err := keyspace.ColumnarWatermarkKey(uint64(globalTbl.ID), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	tenantPart := keyspace.ColumnarPartKey(uint64(tenantTbl.ID), hash)
	tenantWM, err := keyspace.ColumnarWatermarkKey(uint64(tenantTbl.ID), kt)
	if err != nil {
		t.Fatal(err)
	}
	tenantMark, err := keyspace.ColumnarMarkKey(uint64(tenantTbl.ID), kt, 0)
	if err != nil {
		t.Fatal(err)
	}
	sharedWM, err := keyspace.ColumnarWatermarkKey(uint64(sharedTbl.ID), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	base := func() map[string]Model {
		m := map[string]Model{
			shardmap.MetaID: {Tables: map[string]string{
				string(keyspace.ShardMapKey()):              smBytes,
				string(catalog.DescriptorKey(globalTbl.ID)): merged.Tables[string(catalog.DescriptorKey(globalTbl.ID))],
				string(catalog.DescriptorKey(tenantTbl.ID)): merged.Tables[string(catalog.DescriptorKey(tenantTbl.ID))],
				string(catalog.DescriptorKey(sharedTbl.ID)): string(sharedDesc),
			}},
			shardmap.GlobalID: {Tables: map[string]string{}},
			"shard_1":         {Tables: map[string]string{}},
		}
		for _, id := range []string{right, wrong} {
			if _, ok := m[id]; !ok {
				m[id] = Model{Tables: map[string]string{}}
			}
		}
		return m
	}
	honest := base()
	honest[shardmap.GlobalID].Tables[string(globalPart)] = "p"
	honest[shardmap.GlobalID].Tables[string(globalWM)] = "w"
	honest[right].Tables[string(tenantPart)] = "p"
	honest[wrong].Tables[string(tenantPart)] = "p"
	honest[right].Tables[string(tenantWM)] = "w"
	honest[right].Tables[string(tenantMark)] = "m"
	if vs := CheckShardPlacement(honest, nil); len(vs) > 0 {
		t.Fatalf("CheckShardPlacement reported %v on honest placement, want none", vs)
	}
	if _, vs := mergeShardLayers(honest); len(vs) > 0 {
		t.Fatalf("mergeShardLayers reported %v for the key of one .cpart file on two shards, want none", vs)
	}
	for _, tc := range []struct {
		name  string
		shard string
		key   []byte
		want  string
	}{
		{"a watermark of a table with no tenant column off the Global Shard", "shard_1", globalWM, "columnar_watermark"},
		{"a watermark of a tenant on another shard", wrong, tenantWM, "columnar_watermark"},
		{"a mark of a tenant on another shard", wrong, tenantMark, "columnar_mark"},
		{"a mark on Meta", shardmap.MetaID, tenantMark, "columnar_mark"},
		{"a watermark of a SHARED table", shardmap.GlobalID, sharedWM, "SHARED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layers := base()
			layers[tc.shard] = Model{Tables: maps.Clone(layers[tc.shard].Tables)}
			layers[tc.shard].Tables[string(tc.key)] = "x"
			vs := CheckShardPlacement(layers, nil)
			if !slices.ContainsFunc(vs, func(v Violation) bool { return v.Invariant == "SH-1" && strings.Contains(v.Message, tc.want) }) {
				t.Errorf("CheckShardPlacement reported %v, want SH-1 mentioning %q", vs, tc.want)
			}
		})
	}

	orphan := Model{Tables: maps.Clone(merged.Tables)}
	orphanWM, err := keyspace.ColumnarWatermarkKey(uint64(globalTbl.ID)+2000, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	orphan.Tables[string(orphanWM)] = "w"
	orphan.Tables[string(globalPart)] = "p"
	vs := ruleViolations(orphan)
	if len(vs) != 1 || !strings.Contains(vs[0].Message, "columnar_watermark") {
		t.Errorf("the checks of the state reported %v, want one violation of the watermark of a table with no descriptor", vs)
	}
}

// TestMergeShardLayersSkipsTheProjectionOfADroppedTable merges a Data Shard
// that holds the keys of the projection of a table whose drop committed on
// meta and has not synced to the shard: the merged state has none of them,
// and it keeps the keys of the projection of a table that meta has.
func TestMergeShardLayersSkipsTheProjectionOfADroppedTable(t *testing.T) {
	const dropped, kept = catalog.ObjectID(300), catalog.ObjectID(301)
	projection := func(id catalog.ObjectID) []string {
		t.Helper()
		var hash [32]byte
		hash[0] = byte(id)
		wm, err := keyspace.ColumnarWatermarkKey(uint64(id), keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		mark, err := keyspace.ColumnarMarkKey(uint64(id), keyspace.NoTenant(), 0)
		if err != nil {
			t.Fatal(err)
		}
		return []string{string(keyspace.ColumnarPartKey(uint64(id), hash)), string(wm), string(mark)}
	}
	data := map[string]string{
		string(catalog.DescriptorKey(dropped)): "d",
		string(catalog.DescriptorKey(kept)):    "k",
	}
	for _, id := range []catalog.ObjectID{dropped, kept} {
		for _, k := range projection(id) {
			data[k] = "v"
		}
	}
	merged, vs := mergeShardLayers(map[string]Model{
		shardmap.MetaID: {Tables: map[string]string{string(catalog.DescriptorKey(kept)): "k"}},
		"shard_1":       {Tables: data},
	})
	if len(vs) != 0 {
		t.Fatalf("mergeShardLayers reported %v, want none", vs)
	}
	for _, k := range projection(dropped) {
		if _, ok := merged.Tables[k]; ok {
			t.Errorf("the merged state has the key %x of the projection of the dropped table", k)
		}
	}
	for _, k := range projection(kept) {
		if _, ok := merged.Tables[k]; !ok {
			t.Errorf("the merged state has no key %x of the projection of the table on meta", k)
		}
	}
}
