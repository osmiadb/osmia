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
