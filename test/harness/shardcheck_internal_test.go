package harness

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/columnar"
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
	rightTenantShard := sm.ShardForTenant(tn)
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
	kt := keyspace.ForTenant(tn)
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

func TestCheckShardPlacementReportsMisplacedColumnarAndStreamState(t *testing.T) {
	aoSteps := createAppendOnlySteps()
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{
			{SQL: createMarkerTable},
			aoSteps[0], // ao (shared Append-Only)
			aoSteps[1], // tnao (tenanted Append-Only)
			{SQL: "CREATE STREAM " + keepStream + " (" + loadStreams[3].settings + ")"},
		}, key: ddlMarkerKey(1)},
	}
	_, _, merged := runScript(t, reqs, []Outcome{OK})
	smBytes := merged.Tables[string(keyspace.ShardMapKey())]
	sm, err := shardmap.Unmarshal([]byte(smBytes))
	if err != nil {
		t.Fatal(err)
	}
	aoTbl := tableOf(t, merged, aoTable)
	tnaoTbl := tableOf(t, merged, tnaoTable)
	keepTarget, err := catalog.DecodeNameTarget([]byte(merged.Tables[string(catalog.NameKey(catalog.PublicID, keepStream))]))
	if err != nil {
		t.Fatal(err)
	}
	keepID := logentry.StreamID(keepTarget.ID)

	const tn = "tenant-a"
	rightTenantShard := sm.ShardForTenant(tn)
	wrongTenantShard := shardmap.GlobalID
	if wrongTenantShard == rightTenantShard {
		wrongTenantShard = "shard_1"
	}
	wrongSharedShard := "shard_1"

	sharedSeqKey, err := keyspace.ColumnarSeqKey(uint64(aoTbl.ID), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	tenantSeqKey, err := keyspace.ColumnarSeqKey(uint64(tnaoTbl.ID), keyspace.ForTenant(tn))
	if err != nil {
		t.Fatal(err)
	}
	tenantConsKey, err := keyspace.ConsumerTenantStatsKey(99, keyspace.ForTenant(tn))
	if err != nil {
		t.Fatal(err)
	}
	consShardMetaKey := keyspace.ConsumerShardMetaKey(99)
	consDLQAgeKey, err := keyspace.ConsumerDLQAgeKey(99, 1000, keyspace.ForTenant(tn))
	if err != nil {
		t.Fatal(err)
	}
	consSeekKey, err := keyspace.ConsumerSeekKey(99, keyspace.ForTenant(tn))
	if err != nil {
		t.Fatal(err)
	}
	streamEndKey := keyspace.StreamEndKey(uint64(keepID))
	streamMetaKey := keyspace.StreamShardStatsKey(uint64(keepID))

	sharedEvBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Seq: 1, Type: "t", Payload: []byte("a")})
	if err != nil {
		t.Fatal(err)
	}
	tenantEvBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Seq: 1, Type: "t", HasTenant: true, Tenant: tn, Payload: []byte("b")})
	if err != nil {
		t.Fatal(err)
	}

	baseLayers := func() map[string]Model {
		meta := map[string]string{
			string(keyspace.ShardMapKey()):                   smBytes,
			string(catalog.DescriptorKey(aoTbl.ID)):          merged.Tables[string(catalog.DescriptorKey(aoTbl.ID))],
			string(catalog.DescriptorKey(tnaoTbl.ID)):        merged.Tables[string(catalog.DescriptorKey(tnaoTbl.ID))],
			string(catalog.DescriptorKey(catalog.ObjectID(keepID))): merged.Tables[string(catalog.DescriptorKey(catalog.ObjectID(keepID)))],
		}
		m := map[string]Model{
			shardmap.MetaID:   {Tables: meta},
			shardmap.GlobalID: {Tables: map[string]string{}, Columnar: map[uint64][]columnar.Row{}, Streams: map[logentry.StreamID][]StreamEvent{}},
			"shard_1":         {Tables: map[string]string{}, Columnar: map[uint64][]columnar.Row{}, Streams: map[logentry.StreamID][]StreamEvent{}},
		}
		if _, ok := m[rightTenantShard]; !ok {
			m[rightTenantShard] = Model{Tables: map[string]string{}, Columnar: map[uint64][]columnar.Row{}, Streams: map[logentry.StreamID][]StreamEvent{}}
		}
		if _, ok := m[wrongTenantShard]; !ok {
			m[wrongTenantShard] = Model{Tables: map[string]string{}, Columnar: map[uint64][]columnar.Row{}, Streams: map[logentry.StreamID][]StreamEvent{}}
		}
		return m
	}

	// Honest 3-store placement passes with 0 violations.
	honest := baseLayers()
	honest[shardmap.GlobalID].Tables[string(sharedSeqKey)] = "\x08\x01"
	honest[rightTenantShard].Tables[string(tenantSeqKey)] = "\x08\x01"
	honest[rightTenantShard].Tables[string(tenantConsKey)] = "x"
	honest[shardmap.GlobalID].Tables[string(consShardMetaKey)] = "x"
	honest["shard_1"].Tables[string(consShardMetaKey)] = "x"
	honest[rightTenantShard].Tables[string(consDLQAgeKey)] = "x"
	honest[rightTenantShard].Tables[string(consSeekKey)] = ""
	honest[shardmap.GlobalID].Tables[string(streamEndKey)] = "x"
	honest[shardmap.GlobalID].Tables[string(streamMetaKey)] = "x"
	honest[shardmap.GlobalID].Columnar[uint64(aoTbl.ID)] = []columnar.Row{{Seq: 1, Time: 100}}
	honest[rightTenantShard].Columnar[uint64(tnaoTbl.ID)] = []columnar.Row{{Tenant: tn, Seq: 1, Time: 100}}
	honest[shardmap.GlobalID].Streams[keepID] = []StreamEvent{{Pos: 0, Data: string(sharedEvBytes)}}
	honest[rightTenantShard].Streams[keepID] = []StreamEvent{{Pos: 0, Data: string(tenantEvBytes)}}
	if vs := CheckShardPlacement(honest, nil); len(vs) > 0 {
		t.Fatalf("CheckShardPlacement reported %v on honest 3-store placement, want none", vs)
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

	t.Run("misplaced columnar_seq", func(t *testing.T) {
		l := baseLayers()
		l[wrongSharedShard].Tables[string(sharedSeqKey)] = "\x08\x01"
		assertSH1(t, CheckShardPlacement(l, nil), "columnar_seq")

		l2 := baseLayers()
		l2[wrongTenantShard].Tables[string(tenantSeqKey)] = "\x08\x01"
		assertSH1(t, CheckShardPlacement(l2, nil), "columnar_seq")

		l3 := baseLayers()
		l3[shardmap.MetaID].Tables[string(tenantSeqKey)] = "\x08\x01"
		assertSH1(t, CheckShardPlacement(l3, nil), "columnar_seq")
	})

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
	})

	t.Run("stream_end and stream_meta on meta", func(t *testing.T) {
		l := baseLayers()
		l[shardmap.MetaID].Tables[string(streamEndKey)] = "x"
		assertSH1(t, CheckShardPlacement(l, nil), "stream metadata key")

		l2 := baseLayers()
		l2[shardmap.MetaID].Tables[string(streamMetaKey)] = "x"
		assertSH1(t, CheckShardPlacement(l2, nil), "stream metadata key")
	})

	t.Run("misplaced columnar rows", func(t *testing.T) {
		l := baseLayers()
		l[wrongSharedShard].Columnar[uint64(aoTbl.ID)] = []columnar.Row{{Seq: 1, Time: 100}}
		assertSH1(t, CheckShardPlacement(l, nil), "shared columnar table")

		l2 := baseLayers()
		l2[wrongTenantShard].Columnar[uint64(tnaoTbl.ID)] = []columnar.Row{{Tenant: tn, Seq: 1, Time: 100}}
		assertSH1(t, CheckShardPlacement(l2, nil), "columnar table")
	})

	t.Run("misplaced stream events", func(t *testing.T) {
		l := baseLayers()
		l[wrongSharedShard].Streams[keepID] = []StreamEvent{{Pos: 0, Data: string(sharedEvBytes)}}
		assertSH1(t, CheckShardPlacement(l, nil), "stream")

		l2 := baseLayers()
		l2[wrongTenantShard].Streams[keepID] = []StreamEvent{{Pos: 0, Data: string(tenantEvBytes)}}
		assertSH1(t, CheckShardPlacement(l2, nil), "stream")
	})

	t.Run("misplaced columnar and stream commit mutations", func(t *testing.T) {
		makeEntry := func(mut logentry.Mutation) []byte {
			b, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: time.Unix(1, 0), Mutations: []logentry.Mutation{mut}})
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
		colApp := logentry.ColumnarAppend{
			TableID: uint64(tnaoTbl.ID), HasTenant: true, Tenant: tn, TimeIndexColumnID: 2,
			Columns: []logentry.ColumnarColumnSpec{{ColumnID: 1, Kind: 2}, {ColumnID: 2, Kind: 9}},
			FirstSeq: 1, Timestamps: []int64{100}, Rows: [][]byte{{0x01}},
		}
		colDel := logentry.ColumnarDelete{TableID: uint64(tnaoTbl.ID), HasTenant: true, Tenant: tn}
		stApp := logentry.StreamAppend{Stream: keepID, Position: 0, Events: [][]byte{tenantEvBytes}}
		for _, tc := range []struct {
			name string
			mut  logentry.Mutation
			word string
		}{
			{"ColumnarAppend", colApp, "columnar table"},
			{"ColumnarDelete", colDel, "columnar delete"},
			{"StreamAppend", stApp, "stream 5 event"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				entries := map[string][]Commit{wrongTenantShard: {{LSN: 1, Data: makeEntry(tc.mut)}}}
				assertSH1(t, CheckShardPlacement(baseLayers(), entries), tc.word)
			})
		}
	})
}

func TestMergeShardLayersReportsColumnarAndStreamSH1Violations(t *testing.T) {
	t.Run("meta columnar and stream rejected", func(t *testing.T) {
		_, vs := mergeShardLayers(map[string]Model{
			shardmap.MetaID: {
				Tables:   map[string]string{},
				Columnar: map[uint64][]columnar.Row{7: {{Seq: 1, Time: 10}}},
				Streams:  map[logentry.StreamID][]StreamEvent{9: {{Pos: 0, Data: "x"}}},
			},
		})
		if len(vs) != 2 {
			t.Fatalf("mergeShardLayers on meta with columnar+stream reported %v, want 2 SH-1 violations", vs)
		}
	})

	t.Run("cross-shard columnar row collision rejected", func(t *testing.T) {
		row := columnar.Row{Tenant: "a", Time: 100, Seq: 1, Value: []byte("v")}
		_, vs := mergeShardLayers(map[string]Model{
			shardmap.MetaID:   {Tables: map[string]string{}},
			shardmap.GlobalID: {Tables: map[string]string{}, Columnar: map[uint64][]columnar.Row{7: {row}}},
			"shard_1":         {Tables: map[string]string{}, Columnar: map[uint64][]columnar.Row{7: {row}}},
		})
		if len(vs) != 1 || vs[0].Invariant != "SH-1" || !strings.Contains(vs[0].Message, "columnar table 7 row") {
			t.Fatalf("mergeShardLayers collision reported %v, want 1 SH-1 violation for columnar row", vs)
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
