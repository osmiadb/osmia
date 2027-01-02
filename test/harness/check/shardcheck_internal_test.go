package check

import (
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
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

	makeDDLOp := func(id int, sql string, outcome history.Outcome, invoked, ended int) history.Op {
		return history.Op{
			ID:      id,
			Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: sql}}}},
			Outcome: outcome,
			Invoked: invoked,
			Ended:   ended,
		}
	}

	makeNotFoundInsertOp := func(id, invoked, ended int) history.Op {
		return history.Op{
			ID:      id,
			Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: insertSQL}}}},
			Outcome: history.Fail,
			Reason:  reasons.ObjectNotFound.Reason(),
			Error:   "the table d0 does not exist",
			Invoked: invoked,
			Ended:   ended,
		}
	}

	t.Run("unknown drop before create", func(t *testing.T) {
		ops := []history.Op{
			makeDDLOp(0, dropSQL, history.Unknown, 0, 1),
			makeDDLOp(1, createSQL, history.OK, 2, 3),
			makeNotFoundInsertOp(2, 4, 5),
		}
		vs := CheckCatalogSync(nil, ops)
		if len(vs) != 0 {
			t.Fatalf("got %d violations %v, want 0", len(vs), vs)
		}
	})

	t.Run("ok drop before create", func(t *testing.T) {
		ops := []history.Op{
			makeDDLOp(0, dropSQL, history.OK, 0, 1),
			makeDDLOp(1, createSQL, history.OK, 2, 3),
			makeNotFoundInsertOp(2, 4, 5),
		}
		vs := CheckCatalogSync(nil, ops)
		if len(vs) != 1 || vs[0].Invariant != "SH-3" {
			t.Fatalf("got violations %v, want 1 SH-3 violation", vs)
		}
	})

	t.Run("unknown drop invoked after failed insert", func(t *testing.T) {
		ops := []history.Op{
			makeDDLOp(0, createSQL, history.OK, 0, 1),
			makeNotFoundInsertOp(1, 2, 3),
			makeDDLOp(2, dropSQL, history.Unknown, 4, 5),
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

	makeKeyedDDL := func(id int, sql, k string, outcome history.Outcome, replayedResp bool, invoked, ended int) history.Op {
		var res *history.Response
		if outcome == history.OK {
			res = &history.Response{Replayed: replayedResp}
		}
		key := opt.None[string]()
		if k != "" {
			key = opt.Some(k)
		}
		return history.Op{
			ID:       id,
			Request:  &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: key, Steps: []history.Step{{SQL: sql}}}},
			Outcome:  outcome,
			Response: res,
			Invoked:  invoked,
			Ended:    ended,
		}
	}

	makeNotFoundSelect := func(id, invoked, ended int) history.Op {
		return history.Op{
			ID:      id,
			Request: &history.Request{Life: 0, Body: history.QueryRequest{Step: history.Step{SQL: selectSQL}}},
			Outcome: history.Fail,
			Reason:  reasons.ObjectNotFound.Reason(),
			Error:   "the table d0 does not exist",
			Invoked: invoked,
			Ended:   ended,
		}
	}

	t.Run("ok create then drop then replayed create allows OBJECT_NOT_FOUND", func(t *testing.T) {
		ops := []history.Op{
			makeKeyedDDL(0, createSQL, key, history.OK, false, 0, 1),
			makeKeyedDDL(1, dropSQL, "", history.OK, false, 2, 3),
			makeKeyedDDL(2, createSQL, key, history.OK, true, 4, 5),
			makeNotFoundSelect(3, 6, 7),
		}
		if vs := CheckCatalogSync(nil, ops); len(vs) != 0 {
			t.Fatalf("got %d violations %v, want 0", len(vs), vs)
		}
	})

	t.Run("unknown create then drop then replayed create allows OBJECT_NOT_FOUND", func(t *testing.T) {
		ops := []history.Op{
			makeKeyedDDL(0, createSQL, key, history.Unknown, false, 0, 1),
			makeKeyedDDL(1, dropSQL, "", history.OK, false, 2, 3),
			makeKeyedDDL(2, createSQL, key, history.OK, true, 4, 5),
			makeNotFoundSelect(3, 6, 7),
		}
		if vs := CheckCatalogSync(nil, ops); len(vs) != 0 {
			t.Fatalf("got %d violations %v, want 0", len(vs), vs)
		}
	})

	t.Run("unknown create confirmed by replay without drop reports SH-3", func(t *testing.T) {
		ops := []history.Op{
			makeKeyedDDL(0, createSQL, key, history.Unknown, false, 0, 1),
			makeKeyedDDL(1, createSQL, key, history.OK, true, 2, 3),
			makeNotFoundSelect(2, 4, 5),
		}
		vs := CheckCatalogSync(nil, ops)
		if len(vs) != 1 || vs[0].Invariant != "SH-3" {
			t.Fatalf("got violations %v, want 1 SH-3 violation", vs)
		}
	})
}

// TestCheckCatalogSyncAllowsTheDropOfAStream gives CheckCatalogSync the
// catalog sync entry of a Data Shard after a DROP STREAM, which deletes the
// stream from the Stream layer, and one that deletes positions of a stream
// without dropping it, which no sync does.
func TestCheckCatalogSyncAllowsTheDropOfAStream(t *testing.T) {
	frames := func(d logentry.StreamDelete) []commitlog.FrameEntry {
		meta, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(time.Unix(1, 0)), Mutations: []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(9)}}})
		if err != nil {
			t.Fatal(err)
		}
		data, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(time.Unix(1, 0)), CatalogVersion: 1, Mutations: []logentry.Mutation{d}})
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

func TestMergeShardLayersReportsStreamSH1Violations(t *testing.T) {
	t.Run("meta stream rejected", func(t *testing.T) {
		_, vs := MergeShardLayers(map[ids.ShardID]history.Model{
			ids.ShardID(string(shardmap.MetaID)): {
				Tables:  map[string]string{},
				Streams: map[logentry.StreamID][]history.StreamEvent{9: {{Pos: 0, Data: "x"}}},
			},
		})
		if len(vs) != 1 {
			t.Fatalf("mergeShardLayers on meta with a stream reported %v, want 1 SH-1 violation", vs)
		}
	})

	t.Run("per-shard ConsumerShardMetaKey allowed on multiple shards", func(t *testing.T) {
		metaKey := string(consumerkey.ConsumerShardMetaKey(99))
		_, vs := MergeShardLayers(map[ids.ShardID]history.Model{
			ids.ShardID(string(shardmap.MetaID)):   {Tables: map[string]string{}},
			ids.ShardID(string(shardmap.GlobalID)): {Tables: map[string]string{metaKey: "a"}},
			"shard_1":                              {Tables: map[string]string{metaKey: "b"}},
		})
		if len(vs) != 0 {
			t.Fatalf("mergeShardLayers with ConsumerShardMetaKey on shard_0 and shard_1 reported %v, want none", vs)
		}
	})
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
		wm, err := tablekey.ColumnarWatermarkKey(id, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		mark, err := tablekey.ColumnarMarkKey(id, keyspace.NoTenant(), 0)
		if err != nil {
			t.Fatal(err)
		}
		return []string{string(tablekey.ColumnarPartKey(id, hash)), string(wm), string(mark)}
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
	merged, vs := MergeShardLayers(map[ids.ShardID]history.Model{
		ids.ShardID(string(shardmap.MetaID)): {Tables: map[string]string{string(catalog.DescriptorKey(kept)): "k"}},
		"shard_1":                            {Tables: data},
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

// The projection of a table is never on the Meta shard. CheckShardPlacement
// reports a key of each columnar kind there.
func TestCheckShardPlacementReportsColumnarKeysOnMeta(t *testing.T) {
	smBytes, err := shardmap.Marshal(shardmap.Default())
	if err != nil {
		t.Fatal(err)
	}
	wm, err := tablekey.ColumnarWatermarkKey(7, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	mark, err := tablekey.ColumnarMarkKey(7, keyspace.NoTenant(), 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		kind keys.Kind
		key  []byte
	}{
		{keys.ColumnarPart, tablekey.ColumnarPartKey(7, [32]byte{})},
		{keys.ColumnarWatermark, wm},
		{keys.ColumnarMark, mark},
	} {
		vs := CheckShardPlacement(map[ids.ShardID]history.Model{
			ids.ShardID(string(shardmap.MetaID)): {Tables: map[string]string{string(keyspace.ShardMapKey()): string(smBytes), string(tc.key): "v"}},
		}, nil)
		if len(vs) != 1 || vs[0].Invariant != "SH-1" || !strings.Contains(vs[0].Message, "the "+tc.kind.Name()+" key") {
			t.Errorf("CheckShardPlacement of a %s key on meta reported %v, want one SH-1 of that kind", tc.kind.Name(), vs)
		}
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
	right := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn)
	wrong := shardmap.GlobalID
	if wrong == right {
		wrong = shardmap.DataShardID(1)
	}
	layers := func() map[ids.ShardID]history.Model {
		m := map[ids.ShardID]history.Model{ids.ShardID(string(shardmap.MetaID)): {Tables: map[string]string{string(keyspace.ShardMapKey()): string(smBytes)}}}
		for _, id := range []string{string(shardmap.GlobalID), string(right), string(wrong)} {
			m[ids.ShardID(id)] = history.Model{Tables: map[string]string{}}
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
	fence := key(keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn))
	honest := layers()
	honest[right].Tables[fence] = "x"
	if vs := CheckShardPlacement(honest, nil); len(vs) > 0 {
		t.Fatalf("CheckShardPlacement reported %v for the fence on the shard of its tenant, want none", vs)
	}
	for _, tc := range []struct {
		shard, key, word string
	}{
		{string(shardmap.MetaID), fence, "is on shard"},
		{string(wrong), fence, "is on shard"},
		{string(right), key(keyspace.NoTenant()), "has no tenant"},
		{string(shardmap.GlobalID), key(keyspace.NoTenant()), "has no tenant"},
		{string(right), fence + "\x00", "does not decode"},
	} {
		l := layers()
		l[ids.ShardID(tc.shard)].Tables[tc.key] = "x"
		vs := CheckShardPlacement(l, nil)
		if len(vs) != 1 || vs[0].Invariant != "SH-1" || !strings.Contains(vs[0].Message, "tenant_fence key") || !strings.Contains(vs[0].Message, tc.word) {
			t.Errorf("CheckShardPlacement of the key %x on %q reported %v, want one SH-1 of a tenant_fence key that %s", tc.key, tc.shard, vs, tc.word)
		}
	}
	entry, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(time.Unix(1, 0)), Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte(fence), Value: []byte("x")}}})
	if err != nil {
		t.Fatal(err)
	}
	if vs := CheckShardPlacement(layers(), map[ids.ShardID][]history.Commit{wrong: {{LSN: 1, Data: entry}}}); len(vs) == 0 {
		t.Error("CheckShardPlacement reported nothing for a commit that wrote the fence on another shard")
	}
}

func TestCheckShardPlacementReportsMisplacedStampSigningKey(t *testing.T) {
	smBytes, err := shardmap.Marshal(shardmap.Default())
	if err != nil {
		t.Fatal(err)
	}
	sigKey := keyspace.StampSigningKeyKey()
	sigVal := make([]byte, 32)
	for i := range sigVal {
		sigVal[i] = byte(i + 1)
	}
	tenantShard := shardmap.DataShardID(1)
	layers := func() map[ids.ShardID]history.Model {
		return map[ids.ShardID]history.Model{
			shardmap.MetaID:   {Tables: map[string]string{string(keyspace.ShardMapKey()): string(smBytes)}},
			shardmap.GlobalID: {Tables: map[string]string{}},
			tenantShard:       {Tables: map[string]string{}},
		}
	}

	honest := layers()
	honest[shardmap.MetaID].Tables[string(sigKey)] = string(sigVal)
	if vs := CheckShardPlacement(honest, nil); len(vs) != 0 {
		t.Fatalf("CheckShardPlacement with stamp_signing_key on meta reported %v, want none", vs)
	}

	metaEntry, err := logentry.EncodeEntry(logentry.Entry{
		LSN:        1,
		LeaderTime: ids.StampOf(time.Unix(1, 0)),
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: sigKey, Value: sigVal}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := CheckShardPlacement(layers(), map[ids.ShardID][]history.Commit{shardmap.MetaID: {{LSN: 1, Data: metaEntry}}}); len(vs) != 0 {
		t.Fatalf("CheckShardPlacement with stamp_signing_key commit on meta reported %v, want none", vs)
	}

	for _, sid := range []ids.ShardID{shardmap.GlobalID, tenantShard} {
		l := layers()
		l[sid].Tables[string(sigKey)] = string(sigVal)
		vs := CheckShardPlacement(l, nil)
		if len(vs) != 1 || vs[0].Invariant != "SH-1" || !strings.Contains(vs[0].Message, "stamp_signing_key") {
			t.Errorf("CheckShardPlacement state on %q reported %v, want 1 SH-1 stamp_signing_key violation", sid, vs)
		}
		vs = CheckShardPlacement(layers(), map[ids.ShardID][]history.Commit{sid: {{LSN: 1, Data: metaEntry}}})
		if len(vs) != 1 || vs[0].Invariant != "SH-1" || !strings.Contains(vs[0].Message, "stamp_signing_key") {
			t.Errorf("CheckShardPlacement commit on %q reported %v, want 1 SH-1 stamp_signing_key violation", sid, vs)
		}
	}
}

// The keys of EMIT ASYNC INTO are on the shard of their party: the keys of a
// sender tenant and of a receiver tenant on the Data Shard of the tenant,
// and the keys with no tenant on the Global Shard. The keys of a group by
// its age and by its receiver are on the shard of its sender. The other
// keys of the state of the delivery are on any shard but the Meta Shard,
// under the same bytes on each, so the merge of the shards takes them as no
// collision.
func TestCheckShardPlacementReportsMisplacedOutboxAndInboxKeys(t *testing.T) {
	sm := shardmap.Default()
	smBytes, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	const tn = "tenant-a"
	sender := keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn)
	right := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn)
	wrong := shardmap.GlobalID
	if wrong == right {
		wrong = shardmap.DataShardID(1)
	}
	layers := func() map[ids.ShardID]history.Model {
		m := map[ids.ShardID]history.Model{ids.ShardID(string(shardmap.MetaID)): {Tables: map[string]string{string(keyspace.ShardMapKey()): string(smBytes)}}}
		for _, id := range []string{string(shardmap.GlobalID), string(right), string(wrong)} {
			m[ids.ShardID(id)] = history.Model{Tables: map[string]string{}}
		}
		return m
	}
	must := func(k []byte, err error) string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return string(k)
	}
	none := keyspace.NoTenant()
	toGlobal := outboxkey.OutboxGroup{Src: sender, Dst: none, Target: 7}
	fromGlobal := outboxkey.OutboxGroup{Src: none, Dst: sender, Target: 7}
	pos := outboxkey.OutboxPos{SourceLSN: 3}
	tenantKeys := []string{
		must(outboxkey.OutboxSenderStatsKey(sender)),
		must(outboxkey.OutboxGroupKey(toGlobal)),
		must(outboxkey.OutboxEntryKey(toGlobal, pos)),
		must(outboxkey.OutboxPayloadKey(5, toGlobal, pos)),
		must(outboxkey.InboxDedupEventKey(sender, [16]byte{1})),
		must(outboxkey.InboxDedupCutoffKey(sender, 0, shardmap.GlobalID)),
		must(outboxkey.RetiredDedupKey(5, sender, [16]byte{1})),
		must(outboxkey.OutboxGroupAgeKey(10, toGlobal)),
		must(outboxkey.OutboxDestIndexKey(toGlobal)),
	}
	globalKeys := []string{
		must(outboxkey.OutboxSenderStatsKey(none)),
		must(outboxkey.OutboxGroupKey(fromGlobal)),
		must(outboxkey.OutboxEntryKey(fromGlobal, pos)),
		must(outboxkey.OutboxPayloadKey(5, fromGlobal, pos)),
		must(outboxkey.InboxDedupEventKey(none, [16]byte{1})),
		must(outboxkey.RetiredDedupKey(5, none, [16]byte{1})),
		must(outboxkey.OutboxGroupAgeKey(10, fromGlobal)),
		must(outboxkey.OutboxDestIndexKey(fromGlobal)),
	}
	shardKeys := []string{
		string(outboxkey.OutboxShardStatsKey()),
		string(outboxkey.OutboxHourRefKey(5)),
		must(outboxkey.OutboxPendingRetireKey(none, 9)),
	}
	honest := layers()
	for _, k := range tenantKeys {
		honest[right].Tables[k] = "x"
	}
	for _, k := range globalKeys {
		honest[ids.ShardID(string(shardmap.GlobalID))].Tables[k] = "x"
	}
	for _, k := range shardKeys {
		for _, id := range []string{string(shardmap.GlobalID), string(right), string(wrong)} {
			honest[ids.ShardID(id)].Tables[k] = id
		}
	}
	if vs := CheckShardPlacement(honest, nil); len(vs) > 0 {
		t.Fatalf("CheckShardPlacement reported %v for the keys of EMIT ASYNC INTO on the shards of their parties, want none", vs)
	}
	if _, vs := MergeShardLayers(honest); len(vs) > 0 {
		t.Fatalf("MergeShardLayers reported %v for the state of the delivery on each shard, want none", vs)
	}

	type misplaced struct{ shard, key, word string }
	var cases []misplaced
	for _, k := range tenantKeys {
		cases = append(cases, misplaced{string(wrong), k, "is on shard"}, misplaced{string(shardmap.MetaID), k, "is on shard"})
	}
	for _, k := range globalKeys {
		cases = append(cases, misplaced{string(right), k, "is on shard"})
	}
	for _, k := range shardKeys {
		cases = append(cases, misplaced{string(shardmap.MetaID), k, "state of the delivery"})
	}
	cases = append(cases,
		misplaced{string(right), tenantKeys[0] + "\x00", "does not decode"},
		misplaced{string(right), tenantKeys[3] + "\x00", "does not decode"},
		misplaced{string(right), tenantKeys[4] + "\x00", "does not decode"},
		misplaced{string(right), tenantKeys[6] + "\x00", "does not decode"},
	)
	for _, tc := range cases {
		l := layers()
		l[ids.ShardID(tc.shard)].Tables[tc.key] = "x"
		vs := CheckShardPlacement(l, nil)
		if len(vs) != 1 || vs[0].Invariant != "SH-1" || !strings.Contains(vs[0].Message, "EMIT ASYNC INTO") || !strings.Contains(vs[0].Message, tc.word) {
			t.Errorf("CheckShardPlacement of the key %x on %q reported %v, want one SH-1 of a key of EMIT ASYNC INTO that %s", tc.key, tc.shard, vs, tc.word)
		}
	}
	entry, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(time.Unix(1, 0)), Mutations: []logentry.Mutation{
		logentry.TablePut{Key: []byte(tenantKeys[4]), Value: []byte("x")},
		logentry.TableDelete{Key: []byte(tenantKeys[2])},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if vs := CheckShardPlacement(layers(), map[ids.ShardID][]history.Commit{wrong: {{LSN: 1, Data: entry}}}); len(vs) != 2 {
		t.Errorf("CheckShardPlacement of a commit that wrote and deleted keys of a tenant on another shard reported %v, want two violations", vs)
	}
}

func TestExternalCatalogStampingInHarnessChecks(t *testing.T) {
	enc := func(lsn logentry.LSN, catVer logentry.LSN, muts ...logentry.Mutation) []byte {
		t.Helper()
		b, err := logentry.EncodeEntry(logentry.Entry{
			LSN:            lsn,
			LeaderTime:     ids.StampOf(time.Unix(1, 0)),
			CatalogVersion: catVer,
			Mutations:      muts,
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	ctrlBytes, err := catalog.EncodeControlState(catalog.ControlState{
		BackgroundPaused:         true,
		BackgroundPausedAtMicros: opt.Some(ids.EpochMicros(100)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctrlPut := logentry.TablePut{Key: keyspace.ControlStateKey(), Value: ctrlBytes}
	catPut := logentry.TablePut{Key: catalog.DescriptorKey(9), Value: []byte("d")}
	dataShard := shardmap.DefaultDataShardIDs()[0]
	rowKey, err := tablekey.RowIdCounterKey(9, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	rowPut := logentry.TablePut{Key: rowKey, Value: []byte("v")}

	t.Run("non-sync entry with CatalogVersion equal to prev passes SH-3 and is retained with CatalogSync false", func(t *testing.T) {
		frames := []commitlog.FrameEntry{
			{ShardID: shardmap.MetaID, LSN: 1, Data: enc(1, 0, ctrlPut)},
			{ShardID: dataShard, LSN: 1, Data: enc(1, 1, ctrlPut)},
			{ShardID: dataShard, LSN: 2, Data: enc(2, 1, rowPut)},
		}
		if vs := CheckCatalogSync(frames, nil); len(vs) != 0 {
			t.Fatalf("CheckCatalogSync reported %v, want none", vs)
		}
		commits, shardOf, localOf, _, err := BuildEpochCommits(frames)
		if err != nil {
			t.Fatalf("BuildEpochCommits: %v", err)
		}
		var sawSync, sawNonSync bool
		for _, cm := range commits {
			if shardOf[cm.LSN] != dataShard {
				continue
			}
			switch localOf[cm.LSN] {
			case 1:
				sawSync = true
				if !cm.CatalogSync {
					t.Fatalf("sync commit on %s LSN 1 had CatalogSync=false, want true", dataShard)
				}
			case 2:
				sawNonSync = true
				if cm.CatalogSync {
					t.Fatalf("non-sync commit on %s LSN 2 had CatalogSync=true, want false", dataShard)
				}
			}
		}
		if !sawSync || !sawNonSync {
			t.Fatalf("commits missing expected entries: sawSync=%v sawNonSync=%v", sawSync, sawNonSync)
		}
	})

	t.Run("decreasing CatalogVersion reports SH-3", func(t *testing.T) {
		frames := []commitlog.FrameEntry{
			{ShardID: shardmap.MetaID, LSN: 1, Data: enc(1, 0, catPut)},
			{ShardID: dataShard, LSN: 1, Data: enc(1, 1, catPut)},
			{ShardID: dataShard, LSN: 2, Data: enc(2, 0, rowPut)},
		}
		vs := CheckCatalogSync(frames, nil)
		if len(vs) != 1 || vs[0].Invariant != "SH-3" || !strings.Contains(vs[0].Message, "decreasing catalog version 0 after 1") {
			t.Fatalf("CheckCatalogSync reported %v, want one SH-3 decreasing catalog version violation", vs)
		}
	})

	t.Run("catalog mutation outside sync reports SH-3", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			frames []commitlog.FrameEntry
		}{
			{
				name: "prev zero",
				frames: []commitlog.FrameEntry{
					{ShardID: dataShard, LSN: 1, Data: enc(1, 0, catPut)},
				},
			},
			{
				name: "prev positive",
				frames: []commitlog.FrameEntry{
					{ShardID: shardmap.MetaID, LSN: 1, Data: enc(1, 0, catPut)},
					{ShardID: dataShard, LSN: 1, Data: enc(1, 1, catPut)},
					{ShardID: dataShard, LSN: 2, Data: enc(2, 1, catPut)},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				vs := CheckCatalogSync(tc.frames, nil)
				if len(vs) != 1 || vs[0].Invariant != "SH-3" || !strings.Contains(vs[0].Message, "mutated catalog outside a sync entry") {
					t.Fatalf("CheckCatalogSync reported %v, want one SH-3 non-sync catalog mutation violation", vs)
				}
			})
		}
	})

	t.Run("CheckShardPlacement allows ScheduleState delete only on sync entry", func(t *testing.T) {
		smBytes, err := shardmap.Marshal(shardmap.Default())
		if err != nil {
			t.Fatal(err)
		}
		schedKey := append(append([]byte(nil), keys.ScheduleState.Tag()...), 0, 0, 0, 0, 0, 0, 0, 7)
		schedDel := logentry.TableDelete{Key: schedKey}
		layers := make(map[ids.ShardID]history.Model)
		for _, id := range shardIDs() {
			layers[id] = history.Model{Tables: map[string]string{}, Streams: map[logentry.StreamID][]history.StreamEvent{}}
		}
		layers[shardmap.MetaID].Tables[string(keyspace.ShardMapKey())] = string(smBytes)
		syncOnly := map[ids.ShardID][]history.Commit{
			dataShard: {{LSN: 1, Data: enc(1, 1, schedDel)}},
		}
		if vs := CheckShardPlacement(layers, syncOnly); len(vs) != 0 {
			t.Fatalf("sync ScheduleState delete reported %v, want none", vs)
		}
		nonSync := map[ids.ShardID][]history.Commit{
			dataShard: {
				{LSN: 1, Data: enc(1, 1, ctrlPut)},
				{LSN: 2, Data: enc(2, 1, schedDel)},
			},
		}
		if vs := CheckShardPlacement(layers, nonSync); len(vs) != 1 || vs[0].Invariant != "SH-1" || !strings.Contains(vs[0].Message, "schedule_state") {
			t.Fatalf("non-sync ScheduleState delete reported %v, want 1 SH-1 schedule_state violation", vs)
		}
	})
}

func TestShardPlacementMergeDecodeAndTxModelForJobProgressKeys(t *testing.T) {
	sm := shardmap.Default()
	const (
		tt        = ids.TenantTypeID(70000)
		pinnedID  = "pinned-tenant"
		pinnedTo  = ids.ShardID("shard_8")
		jobIDText = "019512ef-0000-7000-8000-000000000077"
	)
	jobID, err := ids.ParseJobID(jobIDText)
	if err != nil {
		t.Fatal(err)
	}
	pinnedBucket := keyspace.BucketOf(tt, pinnedID)
	bucketShard := sm.ShardForBucket(pinnedBucket)
	if bucketShard == pinnedTo {
		t.Fatalf("expected pinnedBucket %d to map off %s", pinnedBucket, pinnedTo)
	}
	otherShard := shardmap.DataShardID(2)
	if otherShard == bucketShard || otherShard == pinnedTo {
		otherShard = shardmap.DataShardID(3)
	}
	sm.Pins = map[shardmap.Tenant]ids.ShardID{
		{TypeID: tt, ID: pinnedID}: pinnedTo,
	}
	smBytes, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	layers := func() map[ids.ShardID]history.Model {
		m := map[ids.ShardID]history.Model{}
		for _, id := range shardIDs() {
			m[id] = history.Model{Tables: map[string]string{}}
		}
		m[shardmap.MetaID] = history.Model{Tables: map[string]string{string(keyspace.ShardMapKey()): string(smBytes)}}
		return m
	}

	globalKey := keyspace.JobProgressKey(ids.NoTenantType, 0, jobID)
	tenantKey := keyspace.JobProgressKey(tt, pinnedBucket, jobID)

	// Valid placement on Global Shard, bucket owner shard, and pinned tenant shard.
	globalProg, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         jobID,
		StopSeq:       0,
		ProcessedRows: 0,
		Cursor:        jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: []byte{1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	tenantProg, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         jobID,
		StopSeq:       0,
		ProcessedRows: 0,
		Cursor:        jobfmt.CursorAfterRow{TenantID: opt.Some(pinnedID), PrimaryKey: nil},
	})
	if err != nil {
		t.Fatal(err)
	}
	tenantPKProg, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         jobID,
		StopSeq:       0,
		ProcessedRows: 0,
		Cursor:        jobfmt.CursorAfterRow{TenantID: opt.Some(pinnedID), PrimaryKey: []byte{1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	honest := layers()
	honest[shardmap.GlobalID].Tables[string(globalKey)] = string(globalProg)
	honest[bucketShard].Tables[string(tenantKey)] = string(tenantProg)
	honest[pinnedTo].Tables[string(tenantKey)] = string(tenantProg)
	if vs := CheckShardPlacement(honest, nil); len(vs) != 0 {
		t.Fatalf("honest CheckShardPlacement reported %v, want none", vs)
	}
	leaked := layers()
	leaked[bucketShard].Tables[string(tenantKey)] = string(tenantPKProg)
	if vs := CheckShardPlacement(leaked, nil); len(vs) != 1 || vs[0].Invariant != "SH-1" || !strings.Contains(vs[0].Message, "primary key bytes") {
		t.Fatalf("CheckShardPlacement(tenant PK in 0x27) = %v, want 1 SH-1 primary key violation", vs)
	}

	// MergeShardLayers allows identical 0x27 key on bucket shard and pinned shard.
	if _, vs := MergeShardLayers(honest); len(vs) != 0 {
		t.Fatalf("MergeShardLayers reported %v for bucket+pinned 0x27 keys, want none", vs)
	}

	nonOwnedBucket := uint16(0)
	for nonOwnedBucket == pinnedBucket || sm.ShardForBucket(nonOwnedBucket) == pinnedTo {
		nonOwnedBucket++
	}

	// CheckShardPlacement rejects invalid state and commit entries.
	badCases := []struct {
		name  string
		shard ids.ShardID
		key   []byte
		want  string
	}{
		{"meta_rejected", shardmap.MetaID, globalKey, "placed on"},
		{"decode_failure", bucketShard, tenantKey[:26], "does not decode"},
		{"global_nonzero_tt", shardmap.GlobalID, tenantKey, "non-zero prefix"},
		{"global_nonzero_bucket", shardmap.GlobalID, keyspace.JobProgressKey(ids.NoTenantType, 1, jobID), "non-zero prefix"},
		{"tenant_zero_tt", bucketShard, globalKey, "invalid prefix"},
		{"tenant_max_tt", bucketShard, keyspace.JobProgressKey(keyspace.MaxTenantTypeID, pinnedBucket, jobID), "invalid prefix"},
		{"tenant_bad_bucket", bucketShard, keyspace.JobProgressKey(tt, keyspace.BucketCount, jobID), "invalid prefix"},
		{"tenant_wrong_shard", otherShard, tenantKey, "does not own job_progress key"},
		{"pin_of_other_tenant_type", pinnedTo, keyspace.JobProgressKey(tt+1, pinnedBucket, jobID), "does not own job_progress key"},
		{"pin_of_other_bucket", pinnedTo, keyspace.JobProgressKey(tt, nonOwnedBucket, jobID), "does not own job_progress key"},
	}
	for _, tc := range badCases {
		t.Run("state/"+tc.name, func(t *testing.T) {
			l := layers()
			l[tc.shard].Tables[string(tc.key)] = "x"
			vs := CheckShardPlacement(l, nil)
			if len(vs) != 1 || vs[0].Invariant != "SH-1" || !strings.Contains(vs[0].Message, tc.want) {
				t.Fatalf("CheckShardPlacement(%s) = %v, want 1 SH-1 containing %q", tc.name, vs, tc.want)
			}
		})
		t.Run("commit/"+tc.name, func(t *testing.T) {
			commits := map[ids.ShardID][]history.Commit{
				tc.shard: {mustEncodeEntry(t, 1, logentry.TablePut{Key: tc.key, Value: []byte("x")})},
			}
			vs := CheckShardPlacement(layers(), commits)
			if len(vs) != 1 || vs[0].Invariant != "SH-1" || !strings.Contains(vs[0].Message, tc.want) {
				t.Fatalf("CheckShardPlacement(commit %s) = %v, want 1 SH-1 containing %q", tc.name, vs, tc.want)
			}
		})
	}

	// state.go decodeState excludes valid 0x27 keys from s.other.
	ds, vs := decodeState(history.Model{
		Tables: map[string]string{
			string(globalKey): "g",
			string(tenantKey): "t",
		},
	}, sqlmodel.DefaultTenantLayout())
	if len(vs) != 0 {
		t.Fatalf("decodeState reported %v, want none", vs)
	}
	if len(ds.other) != 0 {
		t.Fatalf("decodeState placed 0x27 keys in s.other: %v", ds.other)
	}

	// A 0x27 key that is not valid is not shard-local: decodeState keeps it
	// and MergeShardLayers reports it on two shards.
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"truncated", tenantKey[:26]},
		{"global_nonzero_bucket", keyspace.JobProgressKey(ids.NoTenantType, 1, jobID)},
		{"tenant_max_tt", keyspace.JobProgressKey(keyspace.MaxTenantTypeID, 0, jobID)},
		{"tenant_bad_bucket", keyspace.JobProgressKey(tt, keyspace.BucketCount, jobID)},
	} {
		t.Run("invalid_not_local/"+tc.name, func(t *testing.T) {
			ds, vs := decodeState(history.Model{Tables: map[string]string{string(tc.key): "x"}}, sqlmodel.DefaultTenantLayout())
			if len(vs) != 0 {
				t.Fatalf("decodeState reported %v, want none", vs)
			}
			if _, ok := ds.other[string(tc.key)]; !ok {
				t.Errorf("decodeState left the key %x out of s.other", tc.key)
			}
			l := layers()
			l[bucketShard].Tables[string(tc.key)] = "x"
			l[pinnedTo].Tables[string(tc.key)] = "x"
			_, vs = MergeShardLayers(l)
			if len(vs) != 1 || vs[0].Invariant != "SH-1" || !strings.Contains(vs[0].Message, "appears on both") {
				t.Errorf("MergeShardLayers of the key %x on two shards = %v, want 1 SH-1 duplicate", tc.key, vs)
			}
		})
	}

	// txmodel.Model.Decode routes 0x27 puts/deletes/ranges into ch.JobProgress.
	pureRange := logentry.TableDeleteRange{Lower: keys.JobProgress.Tag(), Upper: keys.JobProgress.End()}
	crossRange := logentry.TableDeleteRange{Lower: keys.JobProgress.Tag(), Upper: []byte{keys.JobProgress.Tag()[0] + 1, 0x01}}
	entry := logentry.Entry{
		LSN:        1,
		LeaderTime: ids.StampOf(time.Unix(1, 0)),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: tenantKey, Value: []byte("v")},
			logentry.TableDelete{Key: globalKey},
			pureRange,
			crossRange,
		},
	}
	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	ch, err := m.Decode(entry)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(ch.JobProgress) != 4 {
		t.Fatalf("len(ch.JobProgress) = %d, want 4", len(ch.JobProgress))
	}
	if len(ch.Other) != 0 || len(ch.Deletes) != 0 {
		t.Fatalf("0x27 leaked into Other=%d Deletes=%d", len(ch.Other), len(ch.Deletes))
	}
	if len(ch.Ranges) != 1 {
		t.Fatalf("len(ch.Ranges) = %d, want 1 (cross-kind range only)", len(ch.Ranges))
	}
	// Each entry writes only 0x27 keys, so only len(ch.JobProgress) decides
	// both methods.
	for _, tc := range []struct {
		name string
		mut  logentry.Mutation
	}{
		{"put", logentry.TablePut{Key: tenantKey, Value: []byte("v")}},
		{"delete", logentry.TableDelete{Key: globalKey}},
		{"range", pureRange},
	} {
		t.Run("job_progress_only/"+tc.name, func(t *testing.T) {
			ch, err := m.Decode(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(time.Unix(1, 0)), Mutations: []logentry.Mutation{tc.mut}})
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if len(ch.JobProgress) != 1 {
				t.Fatalf("len(ch.JobProgress) = %d, want 1", len(ch.JobProgress))
			}
			if ch.NoDataOrCatalogEffects() {
				t.Error("NoDataOrCatalogEffects() = true, want false")
			}
			if !ch.HasNonStatsEffects() {
				t.Error("HasNonStatsEffects() = false, want true")
			}
		})
	}
	var got []string
	txmodel.CheckRowWrites(&txmodel.BatchRun{}, ch, func(inv, format string, _ ...any) {
		got = append(got, inv+":"+format)
	})
	if len(got) != 4 {
		t.Fatalf("CheckRowWrites reported %d violations (%v), want 4 TX-2 violations", len(got), got)
	}
	for _, msg := range got {
		if !strings.HasPrefix(msg, "TX-2:") {
			t.Errorf("unexpected invariant %q, want TX-2", msg)
		}
	}
}

func TestCheckCatalogSyncDMLDropKills(t *testing.T) {
	commitAt := time.Unix(100, 0).UTC()
	metaEntry, err := logentry.EncodeEntry(logentry.Entry{
		LSN:        1,
		LeaderTime: ids.StampOf(commitAt),
		Mutations:  []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(10)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	jid, _ := ids.JobIDFromBytes([]byte{0x01, 0x95, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x77})
	tn := keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), "t1")
	tRef := jobfmt.JobTenantRef{TypeID: ids.TenantTypeID(sqlmodel.TenantType), ID: "t1", TypeName: opt.None[string]()}
	tenantShard := shardmap.Default().ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), "t1")

	encodeRec := func(scope jobfmt.DMLScope, st jobfmt.JobStatus) []byte {
		b, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID:            jid,
			Statement:     "",
			Status:        st,
			ProcessedRows: 0,
			StartedAt:     1,
			StopSeq:       0,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec:          jobfmt.DMLJobSpec{Scope: scope, Statement: jobfmt.DMLUpdate{}, TargetNamespaceID: opt.None[ids.ObjectID](), TargetTableID: 10, FrozenNow: 1},
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	check := func(shard ids.ShardID, muts ...logentry.Mutation) []history.Violation {
		dataEntry, err := logentry.EncodeEntry(logentry.Entry{
			LSN:            1,
			LeaderTime:     ids.StampOf(commitAt),
			CatalogVersion: 1,
			Mutations:      muts,
		})
		if err != nil {
			t.Fatal(err)
		}
		return CheckCatalogSync([]commitlog.FrameEntry{
			{ShardID: shardmap.MetaID, LSN: 1, Data: metaEntry},
			{ShardID: shard, LSN: 1, Data: dataEntry},
		}, nil)
	}

	activeTn, _ := keyspace.ActiveDmlJobKey(tn, jid)
	payloadTn, _ := keyspace.JobPayloadKey(tn, jid)
	cursorTn, _ := keyspace.JobRowCursorKey(tn, jid)
	stmtTn, _ := keyspace.JobStatementKey(tn, jid)
	termTn, _ := keyspace.TenantJobKey(tn, jid)
	singleScope := jobfmt.DMLSingleTenant{Tenant: tRef, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 2, CredentialTenantBound: false}
	if vs := check(tenantShard,
		logentry.TableDelete{Key: activeTn},
		logentry.TableDelete{Key: payloadTn},
		logentry.TableDelete{Key: cursorTn},
		logentry.TablePut{Key: termTn, Value: encodeRec(singleScope, jobfmt.StatusKilled{FinishedAt: ids.EpochMicrosOf(commitAt)})},
	); len(vs) != 0 {
		t.Fatalf("valid tenant drop-kill sync reported %v, want none", vs)
	}

	activeGlobal, _ := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jid)
	payloadGlobal, _ := keyspace.JobPayloadKey(keyspace.NoTenant(), jid)
	cursorGlobal, _ := keyspace.JobRowCursorKey(keyspace.NoTenant(), jid)
	globalScope := jobfmt.DMLGlobal{LeaseEpoch: 3}
	if vs := check(shardmap.GlobalID,
		logentry.TableDelete{Key: activeGlobal},
		logentry.TableDelete{Key: payloadGlobal},
		logentry.TableDelete{Key: cursorGlobal},
		logentry.TablePut{Key: keyspace.JobKey(jid), Value: encodeRec(globalScope, jobfmt.StatusKilled{FinishedAt: ids.EpochMicrosOf(commitAt)})},
	); len(vs) != 0 {
		t.Fatalf("valid global drop-kill sync reported %v, want none", vs)
	}

	for _, tc := range []struct {
		name  string
		shard ids.ShardID
		mut   logentry.Mutation
	}{
		{"delete_subkey_03", tenantShard, logentry.TableDelete{Key: stmtTn}},
		{"delete_0x29_on_data_shard", tenantShard, logentry.TableDelete{Key: keyspace.TableJobLeaseKey(10, tenantShard)}},
		{"put_non_killed_0x28", tenantShard, logentry.TablePut{Key: termTn, Value: encodeRec(singleScope, jobfmt.StatusRunning{})}},
		{"put_wrong_finished_at", tenantShard, logentry.TablePut{Key: termTn, Value: encodeRec(singleScope, jobfmt.StatusKilled{FinishedAt: 1})}},
		{"put_0x28_on_global", shardmap.GlobalID, logentry.TablePut{Key: termTn, Value: encodeRec(singleScope, jobfmt.StatusKilled{FinishedAt: ids.EpochMicrosOf(commitAt)})}},
		{"put_0x06_on_tenant_shard", tenantShard, logentry.TablePut{Key: keyspace.JobKey(jid), Value: encodeRec(globalScope, jobfmt.StatusKilled{FinishedAt: ids.EpochMicrosOf(commitAt)})}},
	} {
		if vs := check(tc.shard, tc.mut); len(vs) != 1 || vs[0].Invariant != "SH-3" {
			t.Errorf("%s: got %v, want 1 SH-3 violation", tc.name, vs)
		}
	}
}

func TestShardCheckEventPlacementAndMergeShardLayers(t *testing.T) {
	sm := shardmap.Default()
	smRaw, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	const (
		evID       ids.ObjectID = 77
		tenantType              = ids.TenantTypeID(100)
	)
	tn := keyspace.ForTenant(tenantType, "alpha")
	owner := sm.ShardForTenant(tenantType, "alpha")
	wrongShard := shardmap.GlobalID
	if owner == wrongShard {
		wrongShard = shardmap.DefaultDataShardIDs()[0]
	}
	tenantEntryKey, err := eventkey.EventBySeqKey(evID, tn, 1)
	if err != nil {
		t.Fatal(err)
	}
	globalEntryKey, err := eventkey.EventBySeqKey(evID, keyspace.NoTenant(), 1)
	if err != nil {
		t.Fatal(err)
	}
	metaStatsKey := eventkey.EventShardStatsKey(evID)

	baseLayers := func() map[ids.ShardID]history.Model {
		return map[ids.ShardID]history.Model{
			shardmap.MetaID:   {Tables: map[string]string{string(keyspace.ShardMapKey()): string(smRaw)}},
			shardmap.GlobalID: {Tables: map[string]string{}},
		}
	}

	okLayers := baseLayers()
	okLayers[owner] = history.Model{Tables: map[string]string{
		string(tenantEntryKey): "v",
		string(metaStatsKey):   "s1",
	}}
	okLayers[shardmap.GlobalID].Tables[string(globalEntryKey)] = "g"
	okLayers[shardmap.GlobalID].Tables[string(metaStatsKey)] = "s0"
	if vs := CheckShardPlacement(okLayers, nil); len(vs) != 0 {
		t.Fatalf("valid EVENT placement violations = %+v, want none", vs)
	}
	if _, vs := MergeShardLayers(okLayers); len(vs) != 0 {
		t.Fatalf("MergeShardLayers with EventMeta on two shards = %+v, want no collision", vs)
	}

	for _, tc := range []struct {
		name  string
		shard ids.ShardID
		key   []byte
	}{
		{"tenant event_entry on wrong shard", wrongShard, tenantEntryKey},
		{"tenant event_entry on meta", shardmap.MetaID, tenantEntryKey},
		{"global event_entry on non-global", shardmap.DefaultDataShardIDs()[0], globalEntryKey},
		{"event_meta on meta", shardmap.MetaID, metaStatsKey},
		{"malformed event_entry", owner, []byte{0x2e, 0x01}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layers := baseLayers()
			m := layers[tc.shard]
			if m.Tables == nil {
				m.Tables = map[string]string{}
			}
			m.Tables[string(tc.key)] = "x"
			layers[tc.shard] = m
			vs := CheckShardPlacement(layers, nil)
			if len(vs) != 1 || vs[0].Invariant != "SH-1" {
				t.Fatalf("%s: violations = %+v, want 1 SH-1", tc.name, vs)
			}
		})
	}

	evDesc, err := catalog.EncodeDescriptor(catalog.NewEvent(evID))
	if err != nil {
		t.Fatal(err)
	}
	dropLayers := baseLayers()
	dropLayers[shardmap.GlobalID].Tables[string(catalog.DescriptorKey(evID))] = string(evDesc)
	dropLayers[shardmap.GlobalID].Tables[string(globalEntryKey)] = "stale"
	merged, vs := MergeShardLayers(dropLayers)
	if len(vs) != 0 {
		t.Fatalf("pending DROP EVENT MergeShardLayers violations = %+v, want none", vs)
	}
	if _, leaked := merged.Tables[string(globalEntryKey)]; leaked {
		t.Fatal("pending DROP EVENT leaked 0x2e key into merged model")
	}
}
