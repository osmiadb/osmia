package harness

import (
	"fmt"
	"github.com/osmiadb/osmia/internal/opt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

func TestCheckShardPlacementReportsMisplacedBitmapKeys(t *testing.T) {
	ddlOp := workload.ExecuteTxOp("",
		history.Step{SQL: workload.CreateTenantType},
		history.Step{SQL: workload.CreateMarkerTable},
		history.Step{SQL: workload.CreateRuleTables[0]}, // np
		history.Step{SQL: workload.CreateRuleTables[2]}, // ap
		history.Step{SQL: workload.CreateRuleTables[5]}, // bm
		history.Step{SQL: workload.CreateRuleTables[6]}, // tn_bm
	)
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = exDDL
	reqs := []workload.TxOp{ddlOp}
	_, _, merged := runScript(t, reqs, []history.Outcome{history.OK})
	smBytes := merged.Tables[string(keyspace.ShardMapKey())]
	if smBytes == "" {
		t.Fatal("merged state missing ShardMap key")
	}
	sm, err := shardmap.Unmarshal([]byte(smBytes))
	if err != nil {
		t.Fatal(err)
	}
	sharedTbl := tableOf(t, merged, workload.BmTable)
	tenantTbl := tableOf(t, merged, workload.TbmTable)
	sharedDesc := merged.Tables[string(catalog.DescriptorKey(sharedTbl.ID))]
	tenantDesc := merged.Tables[string(catalog.DescriptorKey(tenantTbl.ID))]

	const tn = "tenant-a"
	rightTenantShard := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn)
	wrongTenantShard := shardmap.GlobalID
	if wrongTenantShard == rightTenantShard {
		wrongTenantShard = "shard_1"
	}
	wrongSharedShard := "shard_1"

	sharedFwd, err := tablekey.BitmapForwardKey(sharedTbl.ID, sharedTbl.Indexes[0].ID, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(1)), 0)
	if err != nil {
		t.Fatal(err)
	}
	sharedMap, err := tablekey.RowIdMapKey(sharedTbl.ID, keyspace.NoTenant(), 1)
	if err != nil {
		t.Fatal(err)
	}
	sharedCtr, err := tablekey.RowIdCounterKey(sharedTbl.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	kt := keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn)
	tenantFwd, err := tablekey.BitmapForwardKey(tenantTbl.ID, tenantTbl.Indexes[0].ID, kt, tablekey.BitmapOf(tablekey.Int64(1)), 0)
	if err != nil {
		t.Fatal(err)
	}
	tenantMap, err := tablekey.RowIdMapKey(tenantTbl.ID, kt, 1)
	if err != nil {
		t.Fatal(err)
	}
	tenantCtr, err := tablekey.RowIdCounterKey(tenantTbl.ID, kt)
	if err != nil {
		t.Fatal(err)
	}

	var ch bitmap.Chunk
	ch.Set(1)
	chunkVal := string(ch.Encode())

	baseLayers := func() map[ids.ShardID]history.Model {
		meta := map[string]string{
			string(keyspace.ShardMapKey()):              smBytes,
			string(catalog.DescriptorKey(sharedTbl.ID)): sharedDesc,
			string(catalog.DescriptorKey(tenantTbl.ID)): tenantDesc,
		}
		m := map[ids.ShardID]history.Model{
			ids.ShardID(string(shardmap.MetaID)):   {Tables: meta},
			ids.ShardID(string(shardmap.GlobalID)): {Tables: map[string]string{}},
			"shard_1":                              {Tables: map[string]string{}},
		}
		if _, ok := m[rightTenantShard]; !ok {
			m[rightTenantShard] = history.Model{Tables: map[string]string{}}
		}
		if _, ok := m[wrongTenantShard]; !ok {
			m[wrongTenantShard] = history.Model{Tables: map[string]string{}}
		}
		return m
	}

	// Honest placement of all shared and tenanted bitmap keys passes with 0 violations.
	honest := baseLayers()
	honest[ids.ShardID(string(shardmap.GlobalID))].Tables[string(sharedFwd)] = chunkVal
	honest[ids.ShardID(string(shardmap.GlobalID))].Tables[string(sharedMap)] = "pk"
	honest[ids.ShardID(string(shardmap.GlobalID))].Tables[string(sharedCtr)] = "00000001"
	honest[rightTenantShard].Tables[string(tenantFwd)] = chunkVal
	honest[rightTenantShard].Tables[string(tenantMap)] = "pk"
	honest[rightTenantShard].Tables[string(tenantCtr)] = "00000001"
	if vs := check.CheckShardPlacement(honest, nil); len(vs) > 0 {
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
		{"misplaced tenanted index_entry", string(wrongTenantShard), tenantFwd, "index"},
		{"misplaced tenanted row_id_map", string(wrongTenantShard), tenantMap, "row_id_map"},
		{"misplaced tenanted row_id_counter", string(wrongTenantShard), tenantCtr, "row_id_counter"},
		{"tenanted row_id_counter on meta", string(shardmap.MetaID), tenantCtr, "row_id_counter"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layers := baseLayers()
			layers[ids.ShardID(tc.wrongShard)] = history.Model{Tables: maps.Clone(layers[ids.ShardID(tc.wrongShard)].Tables)}
			layers[ids.ShardID(tc.wrongShard)].Tables[string(tc.key)] = chunkVal
			vs := check.CheckShardPlacement(layers, nil)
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

func TestCheckShardPlacementReportsMisplacedStreamAndScheduleState(t *testing.T) {
	ddlOp := workload.ExecuteTxOp("",
		history.Step{SQL: workload.CreateMarkerTable},
		history.Step{SQL: "CREATE TYPE " + workload.NomCodeType + " AS STRING"},
		history.Step{SQL: workload.CreateRuleTables[0]},
		history.Step{SQL: workload.GlobalKeepSpec.Create()},
	)
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = exDDL
	reqs := []workload.TxOp{ddlOp}
	_, _, merged := runScript(t, reqs, []history.Outcome{history.OK})
	smBytes := merged.Tables[string(keyspace.ShardMapKey())]
	sm, err := shardmap.Unmarshal([]byte(smBytes))
	if err != nil {
		t.Fatal(err)
	}
	keepTarget, err := catalog.DecodeNameTarget([]byte(merged.Tables[string(catalog.NameKey(catalog.PublicID, workload.GlobalKeepStream))]))
	if err != nil {
		t.Fatal(err)
	}
	keepID := logentry.StreamID(keepTarget.ID)

	const tn = "tenant-a"
	rightTenantShard := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn)
	wrongTenantShard := shardmap.GlobalID
	if wrongTenantShard == rightTenantShard {
		wrongTenantShard = "shard_1"
	}
	wrongSharedShard := "shard_1"

	tenantConsKey, err := consumerkey.ConsumerTenantStatsKey(99, keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn))
	if err != nil {
		t.Fatal(err)
	}
	consShardMetaKey := consumerkey.ConsumerShardMetaKey(99)
	consDLQAgeKey, err := consumerkey.ConsumerDLQAgeKey(99, 1000, keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn))
	if err != nil {
		t.Fatal(err)
	}
	consWaitKey, err := consumerkey.ConsumerWaitDueKey(99, 1000, keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn))
	if err != nil {
		t.Fatal(err)
	}
	consSeekKey, err := consumerkey.ConsumerSeekKey(99, keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn))
	if err != nil {
		t.Fatal(err)
	}
	streamEndKey := streamkey.StreamEndKey(keepID)
	streamMetaKey := streamkey.StreamShardStatsKey(keepID)
	scheduleStateKey := streamkey.ScheduleStateKey(77)

	sharedEvBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Seq: 1, Payload: logentry.NewEventBytes([]byte("a"))})
	if err != nil {
		t.Fatal(err)
	}
	tenantEvBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Seq: 1, HasTenant: true, TenantTypeID: ids.TenantTypeID(sqlmodel.TenantType), Tenant: tn, Payload: logentry.NewEventBytes([]byte("b"))})
	if err != nil {
		t.Fatal(err)
	}

	baseLayers := func() map[ids.ShardID]history.Model {
		meta := map[string]string{
			string(keyspace.ShardMapKey()):                          smBytes,
			string(catalog.DescriptorKey(catalog.ObjectID(keepID))): merged.Tables[string(catalog.DescriptorKey(catalog.ObjectID(keepID)))],
		}
		m := map[ids.ShardID]history.Model{
			ids.ShardID(string(shardmap.MetaID)):   {Tables: meta},
			ids.ShardID(string(shardmap.GlobalID)): {Tables: map[string]string{}, Streams: map[logentry.StreamID][]history.StreamEvent{}},
			"shard_1":                              {Tables: map[string]string{}, Streams: map[logentry.StreamID][]history.StreamEvent{}},
		}
		if _, ok := m[rightTenantShard]; !ok {
			m[rightTenantShard] = history.Model{Tables: map[string]string{}, Streams: map[logentry.StreamID][]history.StreamEvent{}}
		}
		if _, ok := m[wrongTenantShard]; !ok {
			m[wrongTenantShard] = history.Model{Tables: map[string]string{}, Streams: map[logentry.StreamID][]history.StreamEvent{}}
		}
		return m
	}

	// Honest placement passes with 0 violations.
	honest := baseLayers()
	honest[rightTenantShard].Tables[string(tenantConsKey)] = "x"
	honest[ids.ShardID(string(shardmap.GlobalID))].Tables[string(consShardMetaKey)] = "x"
	honest["shard_1"].Tables[string(consShardMetaKey)] = "x"
	honest[rightTenantShard].Tables[string(consDLQAgeKey)] = "x"
	honest[rightTenantShard].Tables[string(consSeekKey)] = ""
	honest[rightTenantShard].Tables[string(consWaitKey)] = ""
	honest[ids.ShardID(string(shardmap.GlobalID))].Tables[string(streamEndKey)] = "x"
	honest[ids.ShardID(string(shardmap.GlobalID))].Tables[string(streamMetaKey)] = "x"
	honest[ids.ShardID(string(shardmap.GlobalID))].Tables[string(scheduleStateKey)] = "x"
	honest[ids.ShardID(string(shardmap.GlobalID))].Streams[keepID] = []history.StreamEvent{{Pos: 0, Data: string(sharedEvBytes)}}
	honest[rightTenantShard].Streams[keepID] = []history.StreamEvent{{Pos: 0, Data: string(tenantEvBytes)}}
	if vs := check.CheckShardPlacement(honest, nil); len(vs) > 0 {
		t.Fatalf("CheckShardPlacement reported %v on honest placement, want none", vs)
	}

	assertSH1 := func(t *testing.T, vs []history.Violation, wantWord string) {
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
		assertSH1(t, check.CheckShardPlacement(l, nil), "consumer_state")

		l2 := baseLayers()
		l2[ids.ShardID(string(shardmap.MetaID))].Tables[string(tenantConsKey)] = "x"
		assertSH1(t, check.CheckShardPlacement(l2, nil), "consumer_state")

		l3 := baseLayers()
		l3[ids.ShardID(string(shardmap.MetaID))].Tables[string(consShardMetaKey)] = "x"
		assertSH1(t, check.CheckShardPlacement(l3, nil), "consumer_state shard meta")

		l4 := baseLayers()
		l4[wrongTenantShard].Tables[string(consDLQAgeKey)] = "x"
		assertSH1(t, check.CheckShardPlacement(l4, nil), "consumer_state DLQ age")

		l5 := baseLayers()
		l5[ids.ShardID(string(shardmap.MetaID))].Tables[string(consDLQAgeKey)] = "x"
		assertSH1(t, check.CheckShardPlacement(l5, nil), "consumer_state DLQ age")

		l6 := baseLayers()
		l6[wrongTenantShard].Tables[string(consSeekKey)] = ""
		assertSH1(t, check.CheckShardPlacement(l6, nil), "consumer_state SEEK backfill")

		l7 := baseLayers()
		l7[wrongTenantShard].Tables[string(consWaitKey)] = ""
		assertSH1(t, check.CheckShardPlacement(l7, nil), "consumer_state earliest waiting event")
	})

	t.Run("stream_end and stream_meta on meta", func(t *testing.T) {
		l := baseLayers()
		l[ids.ShardID(string(shardmap.MetaID))].Tables[string(streamEndKey)] = "x"
		assertSH1(t, check.CheckShardPlacement(l, nil), "stream metadata key")

		l2 := baseLayers()
		l2[ids.ShardID(string(shardmap.MetaID))].Tables[string(streamMetaKey)] = "x"
		assertSH1(t, check.CheckShardPlacement(l2, nil), "stream metadata key")
	})

	t.Run("schedule_state off the Global Shard", func(t *testing.T) {
		for _, shard := range []string{string(shardmap.MetaID), "shard_1"} {
			l := baseLayers()
			l[ids.ShardID(shard)].Tables[string(scheduleStateKey)] = "x"
			assertSH1(t, check.CheckShardPlacement(l, nil), "schedule_state")
		}
	})

	t.Run("misplaced stream events", func(t *testing.T) {
		l := baseLayers()
		l[ids.ShardID(wrongSharedShard)].Streams[keepID] = []history.StreamEvent{{Pos: 0, Data: string(sharedEvBytes)}}
		assertSH1(t, check.CheckShardPlacement(l, nil), "stream")

		l2 := baseLayers()
		l2[wrongTenantShard].Streams[keepID] = []history.StreamEvent{{Pos: 0, Data: string(tenantEvBytes)}}
		assertSH1(t, check.CheckShardPlacement(l2, nil), "stream")
	})

	t.Run("the keys of another tenant type", func(t *testing.T) {
		const otherType = sqlmodel.TenantType + 1
		var otherTn string
		for i := 0; otherTn == ""; i++ {
			if id := fmt.Sprintf("tenant-%d", i); sm.ShardForTenant(ids.TenantTypeID(otherType), id) != sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), id) {
				otherTn = id
			}
		}
		right, wrong := sm.ShardForTenant(ids.TenantTypeID(otherType), otherTn), sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), otherTn)
		kt := keyspace.ForTenant(ids.TenantTypeID(otherType), otherTn)
		var tableKeys [][]byte
		for _, f := range []func() ([]byte, error){
			func() ([]byte, error) { return keyspace.IdempotencyKeyPrefix(kt) },
			func() ([]byte, error) { return streamkey.StreamEventPrefix(keepID, kt) },
			func() ([]byte, error) { return consumerkey.ConsumerStatePrefix(99, kt) },
			func() ([]byte, error) { return consumerkey.ConsumerSeekKey(99, kt) },
		} {
			k, err := f()
			if err != nil {
				t.Fatal(err)
			}
			tableKeys = append(tableKeys, k)
		}
		evBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Seq: 1, HasTenant: true, TenantTypeID: ids.TenantTypeID(otherType), Tenant: otherTn, Payload: logentry.NewEventBytes([]byte("c"))})
		if err != nil {
			t.Fatal(err)
		}
		place := func(shard string) map[ids.ShardID]history.Model {
			l := baseLayers()
			if _, ok := l[ids.ShardID(shard)]; !ok {
				l[ids.ShardID(shard)] = history.Model{Tables: map[string]string{}, Streams: map[logentry.StreamID][]history.StreamEvent{}}
			}
			for _, k := range tableKeys {
				l[ids.ShardID(shard)].Tables[string(k)] = ""
			}
			l[ids.ShardID(shard)].Streams[keepID] = []history.StreamEvent{{Pos: 0, Data: string(evBytes)}}
			return l
		}
		if vs := check.CheckShardPlacement(place(string(right)), nil); len(vs) > 0 {
			t.Fatalf("CheckShardPlacement reported %v for the keys of the tenant type %d on its shard %q, want none", vs, otherType, right)
		}
		vs := check.CheckShardPlacement(place(string(wrong)), nil)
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
				entries := map[ids.ShardID][]history.Commit{wrongTenantShard: {{LSN: 1, Data: makeEntry(tc.mut)}}}
				assertSH1(t, check.CheckShardPlacement(baseLayers(), entries), tc.word)
			})
		}
	})
}

// refKVScript runs requests that create and write the SHARED tables of the
// load of the tenant types on a server, which stops with SIGTERM, and
// returns its data directory, and the state and the Table / State layer of
// its Global Shard from its stop.
func refKVScript(t *testing.T) (string, check.State, history.Model) {
	t.Helper()
	NeedProcesses(t)
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	ddl := slices.Concat(workload.TenantTypeCreateSteps(), []history.Step{{SQL: workload.CreateMarkerTable}, {SQL: workload.CreateTenantMarkerTable}}, workload.KTCreateSteps())
	ddlOp := workload.ExecuteTxOp("", ddl...)
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = exDDL
	reqs := []workload.TxOp{
		ddlOp,
		workload.ExecuteTxOp("",
			history.Step{SQL: "INSERT INTO " + workload.KTSh + " (k, v, label, w) VALUES (0, 0, 'L0', 'm2'), (1, 1, 'L1', 'm2'), (2, 2, 'L2', 'm2')"},
			history.Step{SQL: "INSERT INTO " + workload.KTGlob + " (k, v, w) VALUES (0, 0, 'm2')"},
			workload.MarkerStep(2),
		),
		workload.ExecuteTxOp("", history.Step{SQL: "DELETE FROM " + workload.KTSh + " WHERE k = 1"}, history.Step{SQL: "UPDATE " + workload.KTSh + " SET v = 7 WHERE k = 2"}, workload.MarkerStep(3)),
		workload.ExecuteTxOp(ttOrg, history.Step{SQL: "INSERT INTO " + workload.KTWs + " (name, w) VALUES ('ws', 'm4')"}, workload.MarkerStepIn(ttOrg, 4)),
	}
	rec := &recorder{}
	if _, err := runServerLife(Context(t), dir, 0, dataDir, opt.None[uint64](), opt.None[ids.DatabaseHistory](), func(addr string) error {
		return sendAll(Context(t), addr, history.EntryGRPC, authIdentity{}, 0, 0, reqs, rec)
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
	vs, matched, err := check.CheckRefKV(filepath.Join(dataDir, node.RefKVDir), global, state.LSN)
	if err != nil || len(vs) > 0 || !matched {
		t.Fatalf("CheckRefKV reported %v, %t, %v on the projection at the stop, want no violation and a match", vs, matched, err)
	}
	var sharedRow string
	for k := range global.Tables {
		if kind, _, ok := keyspace.GroupID([]byte(k)); ok && kind == keys.TableRow && check.RefKVKey([]byte(k), map[uint64]bool{sharedTableID(t, global): true}) {
			sharedRow = k
		}
	}
	if sharedRow == "" {
		t.Fatal("the Global Shard has no row of kt_sh")
	}
	edit := func(f func(m map[string]string)) history.Model {
		m := history.Model{Tables: maps.Clone(global.Tables), Streams: global.Streams}
		f(m.Tables)
		return m
	}
	for _, tc := range []struct {
		name  string
		model history.Model
		lsn   logentry.LSN
		words string
	}{
		{"a projection after the Global Shard", global, state.LSN - 1, fmt.Sprintf("holds the Global Shard up to LSN %d, and the Global Shard is at LSN %d", state.LSN, state.LSN-1)},
		{"a lost row", edit(func(m map[string]string) { m[sharedRow+"\x00"] = "row" }), state.LSN, "lacks keys of the catalog and of the SHARED tables"},
		{"a row that the Global Shard deleted", edit(func(m map[string]string) { delete(m, sharedRow) }), state.LSN, "has keys that the catalog and the SHARED tables of the Global Shard do not have"},
		{"another value", edit(func(m map[string]string) { m[sharedRow] += "x" }), state.LSN, "has other values than the Global Shard"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs, matched, err := check.CheckRefKV(filepath.Join(dataDir, node.RefKVDir), tc.model, tc.lsn)
			if err != nil {
				t.Fatal(err)
			}
			if matched || !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "OP-3" && strings.Contains(v.Message, tc.words) }) {
				t.Errorf("CheckRefKV reported %v, %t, want a violation of OP-3 that says %q", vs, matched, tc.words)
			}
		})
	}
	// A projection before the Global Shard is rebuilt by the next start.
	if vs, matched, err := check.CheckRefKV(filepath.Join(dataDir, node.RefKVDir), global, state.LSN+1); err != nil || len(vs) > 0 || matched {
		t.Errorf("CheckRefKV reported %v, %t, %v on a projection before the Global Shard, want no violation and no match", vs, matched, err)
	}
}

// sharedTableID returns the ID of the SHARED table kt_sh in the state m.
func sharedTableID(t *testing.T, m history.Model) uint64 {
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
	ddlOp := workload.ExecuteTxOp("",
		history.Step{SQL: workload.CreateTenantType},
		history.Step{SQL: workload.CreateMarkerTable},
		history.Step{SQL: workload.CreateRuleTables[0]}, // np
		history.Step{SQL: workload.CreateRuleTables[2]}, // ap
		history.Step{SQL: workload.CreateRuleTables[5]}, // bm
		history.Step{SQL: workload.CreateRuleTables[6]}, // tn_bm
	)
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = exDDL
	reqs := []workload.TxOp{ddlOp}
	_, _, merged := runScript(t, reqs, []history.Outcome{history.OK})
	smBytes := merged.Tables[string(keyspace.ShardMapKey())]
	sm, err := shardmap.Unmarshal([]byte(smBytes))
	if err != nil {
		t.Fatal(err)
	}
	globalTbl := tableOf(t, merged, workload.BmTable)
	tenantTbl := tableOf(t, merged, workload.TbmTable)
	sharedTbl := *globalTbl
	sharedTbl.ID = globalTbl.ID + 1000
	sharedTbl.Shared = true
	sharedDesc, err := catalog.EncodeDescriptor(&sharedTbl)
	if err != nil {
		t.Fatal(err)
	}

	const tn = "tenant-a"
	kt := keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn)
	right := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn)
	wrong := shardmap.GlobalID
	if wrong == right {
		wrong = "shard_1"
	}
	var hash [32]byte
	hash[0] = 1
	globalPart := tablekey.ColumnarPartKey(globalTbl.ID, hash)
	globalWM, err := tablekey.ColumnarWatermarkKey(globalTbl.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	tenantPart := tablekey.ColumnarPartKey(tenantTbl.ID, hash)
	tenantWM, err := tablekey.ColumnarWatermarkKey(tenantTbl.ID, kt)
	if err != nil {
		t.Fatal(err)
	}
	tenantMark, err := tablekey.ColumnarMarkKey(tenantTbl.ID, kt, 0)
	if err != nil {
		t.Fatal(err)
	}
	sharedWM, err := tablekey.ColumnarWatermarkKey(sharedTbl.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	base := func() map[ids.ShardID]history.Model {
		m := map[ids.ShardID]history.Model{
			ids.ShardID(string(shardmap.MetaID)): {Tables: map[string]string{
				string(keyspace.ShardMapKey()):              smBytes,
				string(catalog.DescriptorKey(globalTbl.ID)): merged.Tables[string(catalog.DescriptorKey(globalTbl.ID))],
				string(catalog.DescriptorKey(tenantTbl.ID)): merged.Tables[string(catalog.DescriptorKey(tenantTbl.ID))],
				string(catalog.DescriptorKey(sharedTbl.ID)): string(sharedDesc),
			}},
			ids.ShardID(string(shardmap.GlobalID)): {Tables: map[string]string{}},
			"shard_1":                              {Tables: map[string]string{}},
		}
		for _, id := range []string{string(right), string(wrong)} {
			if _, ok := m[ids.ShardID(id)]; !ok {
				m[ids.ShardID(id)] = history.Model{Tables: map[string]string{}}
			}
		}
		return m
	}
	honest := base()
	honest[ids.ShardID(string(shardmap.GlobalID))].Tables[string(globalPart)] = "p"
	honest[ids.ShardID(string(shardmap.GlobalID))].Tables[string(globalWM)] = "w"
	honest[right].Tables[string(tenantPart)] = "p"
	honest[wrong].Tables[string(tenantPart)] = "p"
	honest[right].Tables[string(tenantWM)] = "w"
	honest[right].Tables[string(tenantMark)] = "m"
	if vs := check.CheckShardPlacement(honest, nil); len(vs) > 0 {
		t.Fatalf("CheckShardPlacement reported %v on honest placement, want none", vs)
	}
	if _, vs := check.MergeShardLayers(honest); len(vs) > 0 {
		t.Fatalf("mergeShardLayers reported %v for the key of one .cpart file on two shards, want none", vs)
	}
	for _, tc := range []struct {
		name  string
		shard string
		key   []byte
		want  string
	}{
		{"a watermark of a table with no tenant column off the Global Shard", "shard_1", globalWM, "columnar_watermark"},
		{"a watermark of a tenant on another shard", string(wrong), tenantWM, "columnar_watermark"},
		{"a mark of a tenant on another shard", string(wrong), tenantMark, "columnar_mark"},
		{"a mark on Meta", string(shardmap.MetaID), tenantMark, "columnar_mark"},
		{"a watermark of a SHARED table", string(shardmap.GlobalID), sharedWM, "SHARED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layers := base()
			layers[ids.ShardID(tc.shard)] = history.Model{Tables: maps.Clone(layers[ids.ShardID(tc.shard)].Tables)}
			layers[ids.ShardID(tc.shard)].Tables[string(tc.key)] = "x"
			vs := check.CheckShardPlacement(layers, nil)
			if !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "SH-1" && strings.Contains(v.Message, tc.want) }) {
				t.Errorf("CheckShardPlacement reported %v, want SH-1 mentioning %q", vs, tc.want)
			}
		})
	}

	orphan := history.Model{Tables: maps.Clone(merged.Tables)}
	orphanWM, err := tablekey.ColumnarWatermarkKey(ids.ObjectID(uint64(globalTbl.ID)+2000), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	orphan.Tables[string(orphanWM)] = "w"
	orphan.Tables[string(globalPart)] = "p"
	vs := check.RuleViolations(orphan)
	if len(vs) != 1 || !strings.Contains(vs[0].Message, "columnar_watermark") {
		t.Errorf("the checks of the state reported %v, want one violation of the watermark of a table with no descriptor", vs)
	}
}
