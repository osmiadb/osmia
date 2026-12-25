package watchcheck

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func mustEncodeEntry(t *testing.T, shard ids.ShardID, lsn logentry.LSN, catVer logentry.LSN, lt time.Time, muts ...logentry.Mutation) commitlog.FrameEntry {
	t.Helper()
	b, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime:     lt,
		CatalogVersion: catVer,
		Mutations:      muts,
	})
	if err != nil {
		t.Fatal(err)
	}
	return commitlog.FrameEntry{ShardID: shard, LSN: lsn, Data: b}
}

func testDBID(t *testing.T) ids.DatabaseID {
	t.Helper()
	id, err := ids.DatabaseIDFromBytes([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func testWM(t *testing.T, lsn logentry.LSN, ref opt.Val[logentry.LSN], catVer ids.CatalogVersion, epoch ids.ShardMapEpoch) history.DecodedWatermark {
	t.Helper()
	return history.DecodedWatermark{
		DatabaseID:     testDBID(t),
		LSN:            lsn,
		RefLSN:         ref,
		CatalogVersion: catVer,
		ShardMapEpoch:  epoch,
	}
}

func testTenantWM(t *testing.T, ttID ids.TenantTypeID, tid string, lsn logentry.LSN, ref opt.Val[logentry.LSN], catVer ids.CatalogVersion, epoch ids.ShardMapEpoch) history.DecodedWatermark {
	t.Helper()
	wm := testWM(t, lsn, ref, catVer, epoch)
	wm.PartitionHasTenant = true
	wm.TenantTypeID = ttID
	wm.TenantID = tid
	return wm
}

func testValidName(t *testing.T, s string) types.ValidName {
	t.Helper()
	n, err := types.ParseName("object", s)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func testTable(id ids.ObjectID, shared bool, cols ...catalog.Column) *catalog.Table {
	tbl := &catalog.Table{
		ID:              id,
		KeyVersion:      catalog.KeyVersion1,
		MaxColumnID:     catalog.ColumnID(len(cols)),
		MaxConstraintID: 1,
		Shared:          shared,
		Columns:         cols,
		PrimaryKey:      catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	return tbl
}

func encodeTableDDL(t *testing.T, ns ids.ObjectID, name string, tbl *catalog.Table) []logentry.Mutation {
	t.Helper()
	descRaw, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	nameRaw, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: tbl.ID})
	if err != nil {
		t.Fatal(err)
	}
	return []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(tbl.ID), Value: descRaw},
		logentry.TablePut{Key: catalog.NameKey(ns, name), Value: nameRaw},
	}
}

func encodeNamespaceDDL(t *testing.T, id ids.ObjectID, name string) []logentry.Mutation {
	t.Helper()
	descRaw, err := catalog.EncodeDescriptor(&catalog.Namespace{ID: id})
	if err != nil {
		t.Fatal(err)
	}
	nameRaw, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: id})
	if err != nil {
		t.Fatal(err)
	}
	return []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(id), Value: descRaw},
		logentry.TablePut{Key: catalog.NameKey(catalog.NoNamespace, name), Value: nameRaw},
	}
}

func encodeRowPut(t *testing.T, tbl *catalog.Table, rowID ids.RowID, vals ...types.Value) logentry.Mutation {
	t.Helper()
	enc := codec.Table{TableRef: catalog.TableRef{Def: tbl}}
	key, val, err := enc.EncodeRow(vals)
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: key, Value: codec.PrependRowID(val, rowID)}
}

func encodeRowDel(t *testing.T, tbl *catalog.Table, vals ...types.Value) logentry.Mutation {
	t.Helper()
	enc := codec.Table{TableRef: catalog.TableRef{Def: tbl}}
	key, _, err := enc.EncodeRow(vals)
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TableDelete{Key: key}
}

func mustCheckExact(t *testing.T, in Input, wantInv string, wantCount int, wantSubstr string) *checkcore.Findings {
	t.Helper()
	f := checkcore.NewFindings(nil, nil)
	in.Findings = f
	if in.ShardMap.Epoch == 0 {
		in.ShardMap = shardmap.Default()
	}
	if err := Check(in); err != nil {
		t.Fatalf("Check returned unexpected error: %v", err)
	}
	vs := f.Violations()
	if len(vs) != wantCount {
		t.Fatalf("violations = %+v (len %d), want %d", vs, len(vs), wantCount)
	}
	for _, v := range vs {
		if wantInv != "" && v.Invariant != wantInv {
			t.Fatalf("violation invariant = %q, want %q (msg=%q)", v.Invariant, wantInv, v.Message)
		}
	}
	if wantSubstr != "" && (len(vs) == 0 || !strings.Contains(vs[0].Message, wantSubstr)) {
		t.Fatalf("violation message = %+v, want substring %q", vs, wantSubstr)
	}
	return f
}

func TestRawTimelineRetainsCatSyncAndNoCrossShardEpochLeak(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	tbl := testTable(42, false, catalog.Column{ID: 1, Name: "id", Type: types.Of(types.Int64)})
	statKey := append(bytes.Clone(keys.StatementStats.Tag()), "s1"...)
	tenantStatKey := append(bytes.Clone(keys.TenantStats.Tag()), "t1"...)
	compKey := append(bytes.Clone(keys.CompletedEvent.Tag()), "c1"...)
	jobProgKey := append(bytes.Clone(keys.JobProgress.Tag()), "j1"...)
	sm := shardmap.Default()
	sm.Epoch = 9
	smBytes, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}

	frames := []commitlog.FrameEntry{
		mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, encodeTableDDL(t, catalog.PublicID, "items", tbl)...),
		mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second),
			logentry.TablePut{Key: statKey, Value: []byte{1}},
			logentry.TablePut{Key: tenantStatKey, Value: []byte{2}},
			logentry.TablePut{Key: compKey, Value: []byte{3}},
			logentry.TablePut{Key: jobProgKey, Value: []byte{4}},
		),
		mustEncodeEntry(t, shardmap.GlobalID, 3, 1, t0.Add(2*time.Second), encodeRowPut(t, tbl, 1, types.Int64Value(1))),
		mustEncodeEntry(t, shardmap.MetaID, 50, 50, t0.Add(3*time.Second), logentry.TablePut{Key: keyspace.ShardMapKey(), Value: smBytes}),
	}
	tl, err := BuildRawTimeline(frames)
	if err != nil {
		t.Fatal(err)
	}
	pts := tl.ByShard[shardmap.GlobalID]
	if len(pts) != 3 {
		t.Fatalf("len(pts) = %d, want 3", len(pts))
	}
	qn := QualifiedName{Namespace: catalog.PublicID, Name: "items"}
	if !pts[0].CatalogChanged || !pts[0].TouchedNames[qn] || !pts[0].TouchedObjects[tbl.ID] {
		t.Fatalf("pt[0] missed qualified catalog tracking: %+v", pts[0])
	}
	refs, err := ResolveQueryRefs("SELECT id FROM items", tl, shardmap.GlobalID, 1, opt.None[logentry.LSN]())
	if err != nil {
		t.Fatal(err)
	}
	known := collectKnownNameIDs(tl)
	if !pts[1].NonResultOnly || pts[1].TouchMatchesRefs(refs, known) {
		t.Fatalf("pt[1] (0x07/0x25/0x26/0x27) must be NonResultOnly: %+v", pts[1])
	}
	if pts[2].NonResultOnly || !pts[2].TouchMatchesRefs(refs, known) {
		t.Fatalf("pt[2] row write must match items: %+v", pts[2])
	}
}

func TestEventPageStreamDLQUnnestPaginationAndNotRunForm(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	streamID := ids.ObjectID(50)
	consID := ids.ObjectID(60)
	tn := keyspace.ForTenant(1, "t0")
	ev1, ev2 := [16]byte{1}, [16]byte{2}
	vis1 := ids.EpochMicrosOf(t0)
	vis2 := ids.EpochMicrosOf(t0.Add(5 * time.Second))

	k1, err := streamkey.StreamByVisibleAtKey(streamID, tn, vis1, 1)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := streamkey.StreamByVisibleAtKey(streamID, tn, vis2, 2)
	if err != nil {
		t.Fatal(err)
	}
	sk, err := streamkey.StreamSchedByTimeKey(streamID, tn, vis2, 3)
	if err != nil {
		t.Fatal(err)
	}
	dlq1, err := consumerkey.ConsumerDLQKey(consID, tn, vis1, ev1)
	if err != nil {
		t.Fatal(err)
	}
	frames := []commitlog.FrameEntry{
		mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0,
			logentry.TablePut{Key: k1, Value: streamkey.EncodeStreamEventIDValue(ev1)},
			logentry.TablePut{Key: k2, Value: streamkey.EncodeStreamEventIDValue(ev2)},
			logentry.TablePut{Key: sk, Value: streamkey.EncodeStreamEventIDValue(ev2)},
			logentry.TablePut{Key: dlq1, Value: []byte{1}},
		),
		mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(10*time.Second),
			logentry.TableDelete{Key: k1},
			logentry.TableDelete{Key: dlq1},
		),
	}
	tl, err := BuildRawTimeline(frames)
	if err != nil {
		t.Fatal(err)
	}
	pt1, _ := tl.PointAt(shardmap.GlobalID, 1)
	if got := pt1.VisibleStreamEvents(streamID, tn, vis1); len(got) != 1 || got[0].EventID != ev1 {
		t.Fatalf("at vis1 got %+v, want [ev1]", got)
	}
	if got := pt1.VisibleStreamEvents(streamID, tn, vis2); len(got) != 2 {
		t.Fatalf("at vis2 got %+v, want [ev1, ev2]", got)
	}
	if got := pt1.ScheduledStreamEvents(streamID, tn); len(got) != 1 {
		t.Fatalf("scheduled got %+v, want 1", got)
	}
	if got := pt1.DeadLetterEvents(consID, tn); len(got) != 1 {
		t.Fatalf("pt1 DLQ got %+v, want 1", got)
	}
	pt2, _ := tl.PointAt(shardmap.GlobalID, 2)
	if got := pt2.VisibleStreamEvents(streamID, tn, vis2); len(got) != 1 || got[0].EventID != ev2 {
		t.Fatalf("pt2 visible after max_age got %+v, want [ev2]", got)
	}
	if got := pt2.DeadLetterEvents(consID, tn); len(got) != 0 {
		t.Fatalf("pt2 DLQ after max_age got %+v, want empty", got)
	}

	base := []map[string]history.Value{
		{"id": history.Int64Value(1), "tags": history.ArrayValue(history.StringValue("a"), history.StringValue("b"))},
		{"id": history.Int64Value(2), "tags": history.ArrayValue(history.StringValue("c"))},
	}
	flat, err := UnnestRows(base, "id", "tags", "tag")
	if err != nil || len(flat) != 3 {
		t.Fatalf("UnnestRows = (%d, %v), want (3, nil)", len(flat), err)
	}
	p1, tok, err := PageWindow(flat, 2, "")
	if err != nil || len(p1) != 2 || tok != "2" {
		t.Fatalf("PageWindow(0) = (%d, %q, %v)", len(p1), tok, err)
	}
	p2, tok2, err := PageWindow(flat, 2, tok)
	if err != nil || len(p2) != 1 || tok2 != "" {
		t.Fatalf("PageWindow(2) = (%d, %q, %v)", len(p2), tok2, err)
	}
	cat := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	st := sqlmodel.NewState(cat)
	if _, err := EvalModelQuery(cat, st, "", sqlmodel.DefaultTenantLayout(), "SELECT length('a', 'b')", nil, 0, ""); err == nil || !strings.Contains(err.Error(), "unmodeled") {
		t.Fatalf("expected explicit unmodeled error, got %v", err)
	}
}

func TestCheckRejectsNilFindingsAndZeroEpoch(t *testing.T) {
	if err := Check(Input{ShardMap: shardmap.Default()}); err == nil {
		t.Fatal("expected error for nil Findings")
	}
	if err := Check(Input{Findings: checkcore.NewFindings(nil, nil)}); err == nil {
		t.Fatal("expected error for zero ShardMap.Epoch")
	}
}

func TestCheckWT1IndividualComponentsAndObservedRows(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	tbl := testTable(7, false,
		catalog.Column{ID: 1, Name: "id", Type: types.Of(types.Int64)},
		catalog.Column{ID: 2, Name: "qty", Type: types.Of(types.Int64)},
	)
	frames := []commitlog.FrameEntry{
		mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, encodeTableDDL(t, catalog.PublicID, "items", tbl)...),
		mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), encodeRowPut(t, tbl, 1, types.Int64Value(1), types.Int64Value(10))),
	}
	minWM := testWM(t, 2, opt.Some[logentry.LSN](2), 2, 2)
	recs := []history.WatchRecord{
		{Seq: 0, PrefixMark: 1, Kind: history.WatermarkReadRecord{ReadID: 1, Method: history.MethodQuery, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id, qty FROM items ORDER BY id", MinWatermark: opt.Some(minWM)}},
		{Seq: 1, PrefixMark: 2, Kind: history.WatermarkReadEndRecord{ReadID: 1, Outcome: history.OK}},
	}

	t.Run("clean_control", func(t *testing.T) {
		f := mustCheckExact(t, Input{
			RawFrames:    frames,
			WatchRecords: recs,
			CausalStates: []CausalReadState{{
				ReadID:         1,
				ShardID:        shardmap.GlobalID,
				ObservedLSN:    2,
				ObservedRefLSN: opt.Some[logentry.LSN](2),
				ObservedCatVer: 2,
				ObservedEpoch:  2,
				ObservedRows:   opt.Some([][]history.Value{{history.Int64Value(1), history.Int64Value(10)}}),
			}},
		}, "", 0, "")
		if f.Scenes()[SceneCausalReadChecked] != 1 {
			t.Fatalf("SceneCausalReadChecked = %d, want 1", f.Scenes()[SceneCausalReadChecked])
		}
	})

	cases := []struct {
		name   string
		cs     []CausalReadState
		substr string
	}{
		{"stale_epoch", []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 2, ObservedRefLSN: opt.Some[logentry.LSN](2), ObservedCatVer: 2, ObservedEpoch: 1}}, "ShardMapEpoch"},
		{"stale_lsn", []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 1, ObservedRefLSN: opt.Some[logentry.LSN](2), ObservedCatVer: 2, ObservedEpoch: 2}}, "LSN"},
		{"stale_ref_lsn", []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 2, ObservedRefLSN: opt.Some[logentry.LSN](1), ObservedCatVer: 2, ObservedEpoch: 2}}, "RefLSN"},
		{"missing_ref_lsn", []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 2, ObservedCatVer: 2, ObservedEpoch: 2}}, "RefLSN"},
		{"stale_cat_ver", []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 2, ObservedRefLSN: opt.Some[logentry.LSN](2), ObservedCatVer: 1, ObservedEpoch: 2}}, "CatalogVersion"},
		{"missing_causal_state", nil, "without causal observation"},
		{"spoofed_watermark_stale_rows", []CausalReadState{{
			ReadID:         1,
			ShardID:        shardmap.GlobalID,
			ObservedLSN:    2,
			ObservedRefLSN: opt.Some[logentry.LSN](2),
			ObservedCatVer: 2,
			ObservedEpoch:  2,
			ObservedRows:   opt.Some([][]history.Value{}),
		}}, "rows"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := mustCheckExact(t, Input{RawFrames: frames, WatchRecords: recs, CausalStates: tc.cs}, "WT-1", 1, tc.substr)
			if f.Scenes()[SceneCausalReadChecked] != 0 {
				t.Fatalf("SceneCausalReadChecked = %d, want 0 on violation", f.Scenes()[SceneCausalReadChecked])
			}
		})
	}
}

func TestCheckWT2IndividualRulesAndNegativeControls(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	i64 := types.Of(types.Int64)
	str := types.Of(types.String)
	tagsType, err := types.ArrayOf(str)
	if err != nil {
		t.Fatal(err)
	}
	layout := sqlmodel.DefaultTenantLayout()
	tnCol := types.NominalOf(types.NominalTarget{ID: ids.ObjectID(layout.Base()), Schema: catalog.PublicName, Name: sqlmodel.TenantTypeName, IsTenant: true}, str)

	items := testTable(7, false,
		catalog.Column{ID: 1, Name: "id", Type: i64},
		catalog.Column{ID: 2, Name: "qty", Type: i64},
		catalog.Column{ID: 3, Name: "cust_id", Type: i64},
		catalog.Column{ID: 4, Name: "tags", Type: tagsType},
	)
	custs := testTable(8, false,
		catalog.Column{ID: 1, Name: "id", Type: i64},
		catalog.Column{ID: 2, Name: "name", Type: str},
	)
	custLink := catalog.NewLink(testValidName(t, "customer"), []catalog.ColumnID{3}, custs.ID, testValidName(t, "public"), testValidName(t, "customers"), false, 0)
	custLink.ID = 1
	items.Links = []catalog.Link{custLink}
	items.MaxLinkID = 1

	shared := testTable(9, true,
		catalog.Column{ID: 1, Name: "id", Type: i64},
		catalog.Column{ID: 2, Name: "lim", Type: i64},
	)
	tnItems := &catalog.Table{
		ID:              10,
		KeyVersion:      catalog.KeyVersion1,
		MaxColumnID:     3,
		MaxConstraintID: 1,
		TenantColumn:    1,
		TenantType:      layout.Base(),
		Columns: []catalog.Column{
			{ID: 1, Name: "tn", Type: tnCol},
			{ID: 2, Name: "id", Type: i64},
			{ID: 3, Name: "qty", Type: i64},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{2}},
	}
	appItems := testTable(11, false, catalog.Column{ID: 1, Name: "id", Type: i64})
	st := catalog.NewStream(12)
	_, _ = st.Schema.AddColumn("type", str)
	stDesc, _ := catalog.EncodeDescriptor(st)
	stName, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindStream, ID: st.ID})
	cons := catalog.NewConsumer(st.ID, catalog.PublicName, "s_events")
	cons.ID = 13
	cons.Start = catalog.StartEarliest{}
	cons.MaxInflight = opt.Some[uint64](8)
	cons.AckWait = 30_000_000
	cons.MaxDeliver = 3
	cons.RetryDelayMin = 1_000_000
	cons.RetryDelayMax = 2_000_000
	consDesc, _ := catalog.EncodeDescriptor(cons)
	consName, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindConsumer, ID: cons.ID})
	ttDesc, _ := catalog.EncodeDescriptor(&catalog.NominalType{ID: ids.ObjectID(layout.Base()), Base: str, IsTenant: true})
	ttName, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindType, ID: ids.ObjectID(layout.Base())})

	baseDDL := func() []logentry.Mutation {
		var m []logentry.Mutation
		m = append(m, logentry.TablePut{Key: catalog.DescriptorKey(ids.ObjectID(layout.Base())), Value: ttDesc})
		m = append(m, logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "h_tenant"), Value: ttName})
		m = append(m, encodeNamespaceDDL(t, 77, "app")...)
		m = append(m, encodeTableDDL(t, catalog.PublicID, "items", items)...)
		m = append(m, encodeTableDDL(t, catalog.PublicID, "customers", custs)...)
		m = append(m, encodeTableDDL(t, catalog.PublicID, "plans", shared)...)
		m = append(m, encodeTableDDL(t, catalog.PublicID, "tn_items", tnItems)...)
		m = append(m, encodeTableDDL(t, 77, "items", appItems)...)
		m = append(m,
			logentry.TablePut{Key: catalog.DescriptorKey(st.ID), Value: stDesc},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "s_events"), Value: stName},
			logentry.TablePut{Key: catalog.DescriptorKey(cons.ID), Value: consDesc},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "c_events"), Value: consName},
		)
		return m
	}

	sm := shardmap.Default()
	wm1 := testWM(t, 1, opt.Some[logentry.LSN](1), 1, 1)
	wm2 := testWM(t, 2, opt.Some[logentry.LSN](2), 1, 1)
	wm3 := testWM(t, 3, opt.Some[logentry.LSN](3), 1, 1)
	emptyTags := types.ArrayValue(nil)
	baseFrames := []commitlog.FrameEntry{
		mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, baseDDL()...),
	}

	t.Run("shared_gap_missed", func(t *testing.T) {
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), encodeRowPut(t, shared, 1, types.Int64Value(1), types.Int64Value(10))),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id, lim FROM plans", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm2)}},
			},
		}, "WT-2", 1, "SHARED")
	})

	t.Run("post_watching_miss_without_after_watermark", func(t *testing.T) {
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), encodeRowPut(t, items, 1, types.Int64Value(1), types.Int64Value(10), types.Int64Value(1), emptyTags)),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items"}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm1)}},
				{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.OK}},
			},
		}, "WT-2", 1, "subsequent")
	})

	t.Run("link_target_row_change", func(t *testing.T) {
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second),
				encodeRowPut(t, custs, 1, types.Int64Value(1), types.StringValue("alice")),
				encodeRowPut(t, items, 1, types.Int64Value(1), types.Int64Value(10), types.Int64Value(1), emptyTags),
			),
			mustEncodeEntry(t, shardmap.GlobalID, 3, 1, t0.Add(2*time.Second),
				encodeRowPut(t, custs, 2, types.Int64Value(1), types.StringValue("bob")),
			),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT o.id, o.customer.name FROM items AS o ORDER BY o.id", AfterWatermark: opt.Some(wm2)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm3)}},
			},
		}, "WT-2", 1, "data")
	})

	t.Run("link_target_drop", func(t *testing.T) {
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 2, t0.Add(time.Second),
				logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "customers")},
				logentry.TableDelete{Key: catalog.DescriptorKey(custs.ID)},
			),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT o.id, o.customer.name FROM items AS o ORDER BY o.id", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm2)}},
			},
		}, "WT-2", 1, "catalog")
	})

	t.Run("subquery_in_order_by", func(t *testing.T) {
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second),
				encodeRowPut(t, items, 1, types.Int64Value(1), types.Int64Value(10), types.Int64Value(1), emptyTags),
				encodeRowPut(t, items, 2, types.Int64Value(2), types.Int64Value(20), types.Int64Value(2), emptyTags),
				encodeRowPut(t, custs, 1, types.Int64Value(1), types.StringValue("a")),
				encodeRowPut(t, custs, 2, types.Int64Value(2), types.StringValue("z")),
			),
			mustEncodeEntry(t, shardmap.GlobalID, 3, 1, t0.Add(2*time.Second),
				encodeRowPut(t, custs, 1, types.Int64Value(1), types.StringValue("zz")),
			),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items ORDER BY (SELECT name FROM customers WHERE customers.id = items.id)", AfterWatermark: opt.Some(wm2)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm3)}},
			},
		}, "WT-2", 1, "data")
	})

	t.Run("namespaced_table_write_caught", func(t *testing.T) {
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), encodeRowPut(t, appItems, 1, types.Int64Value(1))),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM app.items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm2)}},
			},
		}, "WT-2", 1, "data")
	})

	t.Run("cross_namespace_ddl_no_false_positive", func(t *testing.T) {
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 2, t0.Add(time.Second), logentry.TableDelete{Key: catalog.NameKey(77, "items")}),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm2)}},
			},
		}, "", 0, "")
	})

	t.Run("stream_append_caught", func(t *testing.T) {
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), logentry.StreamAppend{Stream: logentry.StreamID(st.ID), Position: 0, Events: [][]byte{[]byte("e")}}),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT _event_id FROM s_events ORDER BY _seq", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm2)}},
			},
		}, "WT-2", 1, "stream")
	})

	t.Run("stream_delete_caught", func(t *testing.T) {
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), logentry.StreamDelete{Stream: logentry.StreamID(st.ID), Drop: true}),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT _event_id FROM s_events ORDER BY _seq", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm2)}},
			},
		}, "WT-2", 1, "stream")
	})

	t.Run("delete_range_caught", func(t *testing.T) {
		span := tablekey.TableRowGroupSpan(items.ID)
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), encodeRowPut(t, items, 1, types.Int64Value(1), types.Int64Value(10), types.Int64Value(1), emptyTags)),
			mustEncodeEntry(t, shardmap.GlobalID, 3, 1, t0.Add(2*time.Second), logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm2)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm3)}},
			},
		}, "WT-2", 1, "data")
	})

	t.Run("descriptor_change_caught", func(t *testing.T) {
		updatedDesc, _ := catalog.EncodeDescriptor(items)
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 2, t0.Add(time.Second), logentry.TablePut{Key: catalog.DescriptorKey(items.ID), Value: updatedDesc}),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm2)}},
			},
		}, "WT-2", 1, "catalog")
	})

	t.Run("missing_watching_watermark_violates", func(t *testing.T) {
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: baseFrames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching}},
			},
		}, "WT-2", 1, "missing watermark")
	})

	t.Run("unapplied_pending_leak", func(t *testing.T) {
		mustCheckExact(t, Input{
			ShardMap:         sm,
			RawFrames:        baseFrames,
			UnappliedPending: true,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wm1)}},
			},
		}, "WT-2", 1, "Shape D")
	})

	t.Run("unnest_change_caught", func(t *testing.T) {
		tags1 := types.ArrayValue([]types.Value{types.StringValue("a")})
		tags2 := types.ArrayValue([]types.Value{types.StringValue("a"), types.StringValue("b")})
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), encodeRowPut(t, items, 1, types.Int64Value(1), types.Int64Value(10), types.Int64Value(1), tags1)),
			mustEncodeEntry(t, shardmap.GlobalID, 3, 1, t0.Add(2*time.Second), encodeRowPut(t, items, 2, types.Int64Value(1), types.Int64Value(10), types.Int64Value(1), tags2)),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT i.id, x FROM items AS i, unnest(i.tags) AS x ORDER BY i.id, x", AfterWatermark: opt.Some(wm2)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm3)}},
			},
		}, "WT-2", 1, "data")
	})

	t.Run("other_tenant_same_shard_no_false_positive", func(t *testing.T) {
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second),
				encodeRowPut(t, tnItems, 1, types.StringValue("t1"), types.Int64Value(1), types.Int64Value(5)),
			),
		)
		tnWM1 := testTenantWM(t, layout.Base(), "t0", 1, opt.Some[logentry.LSN](1), 1, 1)
		tnWM2 := testTenantWM(t, layout.Base(), "t0", 2, opt.Some[logentry.LSN](2), 1, 1)
		mustCheckExact(t, Input{
			ShardMap:     sm,
			TenantLayout: layout,
			RawFrames:    frames,
			WatchBases:   []WatchBaseOverride{{WatchID: 1, ShardID: shardmap.GlobalID, Base: tnWM1}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, Tenant: opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}), SQL: "SELECT id FROM tn_items", AfterWatermark: opt.Some(tnWM1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(tnWM2)}},
			},
		}, "", 0, "")
	})

	t.Run("non_matching_where_row_no_false_positive", func(t *testing.T) {
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), encodeRowPut(t, items, 1, types.Int64Value(99), types.Int64Value(5), types.Int64Value(1), emptyTags)),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items WHERE id = 1", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm2)}},
			},
		}, "", 0, "")
	})

	t.Run("page_window_outside_page_no_false_positive", func(t *testing.T) {
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second),
				encodeRowPut(t, items, 1, types.Int64Value(1), types.Int64Value(1), types.Int64Value(1), emptyTags),
			),
			mustEncodeEntry(t, shardmap.GlobalID, 3, 1, t0.Add(2*time.Second),
				encodeRowPut(t, items, 2, types.Int64Value(2), types.Int64Value(2), types.Int64Value(1), emptyTags),
			),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items ORDER BY id", PageSize: opt.Some[uint32](1), AfterWatermark: opt.Some(wm2)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm3)}},
			},
		}, "", 0, "")
	})

	t.Run("truncated_crash_prefix_no_false_positive", func(t *testing.T) {
		frames := append(append([]commitlog.FrameEntry(nil), baseFrames...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), encodeRowPut(t, items, 1, types.Int64Value(1), types.Int64Value(1), types.Int64Value(1), emptyTags)),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm1)}},
			},
		}, "", 0, "")
	})
}

func TestCheckTransientRevertSceneCredit(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	tbl := testTable(7, false,
		catalog.Column{ID: 1, Name: "id", Type: types.Of(types.Int64)},
		catalog.Column{ID: 2, Name: "qty", Type: types.Of(types.Int64)},
	)
	wm1 := testWM(t, 1, opt.Some[logentry.LSN](1), 1, 1)
	wm2 := testWM(t, 2, opt.Some[logentry.LSN](2), 1, 1)
	wm3 := testWM(t, 3, opt.Some[logentry.LSN](3), 1, 1)
	wm4 := testWM(t, 4, opt.Some[logentry.LSN](4), 1, 1)

	// Plain insert + update (never reverted) MUST NOT credit SceneTransientChangeCaught.
	fNoRevert := mustCheckExact(t, Input{
		RawFrames: []commitlog.FrameEntry{
			mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, encodeTableDDL(t, catalog.PublicID, "items", tbl)...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), encodeRowPut(t, tbl, 1, types.Int64Value(1), types.Int64Value(10))),
			mustEncodeEntry(t, shardmap.GlobalID, 3, 1, t0.Add(2*time.Second), encodeRowPut(t, tbl, 2, types.Int64Value(1), types.Int64Value(20))),
		},
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wm3)}},
		},
	}, "", 0, "")
	if got := fNoRevert.Scenes()[SceneTransientChangeCaught]; got != 0 {
		t.Fatalf("plain insert+update credited SceneTransientChangeCaught = %d, want 0", got)
	}

	// True revert (10 -> 20 -> 10) credits SceneTransientChangeCaught.
	fRevert := mustCheckExact(t, Input{
		RawFrames: []commitlog.FrameEntry{
			mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, encodeTableDDL(t, catalog.PublicID, "items", tbl)...),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), encodeRowPut(t, tbl, 1, types.Int64Value(1), types.Int64Value(10))),
			mustEncodeEntry(t, shardmap.GlobalID, 3, 1, t0.Add(2*time.Second), encodeRowPut(t, tbl, 1, types.Int64Value(1), types.Int64Value(20))),
			mustEncodeEntry(t, shardmap.GlobalID, 4, 1, t0.Add(3*time.Second), encodeRowPut(t, tbl, 1, types.Int64Value(1), types.Int64Value(10))),
		},
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm2)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wm4)}},
		},
	}, "", 0, "")
	if got := fRevert.Scenes()[SceneTransientChangeCaught]; got != 1 {
		t.Fatalf("true revert credited SceneTransientChangeCaught = %d, want 1", got)
	}
	_ = encodeRowDel
}

func TestCheckWT3TrimWindow(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	tbl := testTable(7, false, catalog.Column{ID: 1, Name: "id", Type: types.Of(types.Int64)})
	frames := []commitlog.FrameEntry{mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, encodeTableDDL(t, catalog.PublicID, "items", tbl)...)}
	wm2 := testWM(t, 2, opt.Some[logentry.LSN](2), 1, 1)
	wm4 := testWM(t, 4, opt.Some[logentry.LSN](4), 1, 1)
	wm5 := testWM(t, 5, opt.Some[logentry.LSN](5), 1, 1)

	// FromLSN < base < ToLSN must violate WT-3.
	mustCheckExact(t, Input{
		RawFrames:    frames,
		HistoryTrims: []HistoryTrimWindow{{ShardID: shardmap.GlobalID, FromLSN: 1, ToLSN: 4}},
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm2)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm5)}},
		},
	}, "WT-3", 1, "trimmed/restored")

	// base == ToLSN is not covered by trim.
	mustCheckExact(t, Input{
		RawFrames:    frames,
		HistoryTrims: []HistoryTrimWindow{{ShardID: shardmap.GlobalID, FromLSN: 1, ToLSN: 4}},
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm4)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm5)}},
		},
	}, "", 0, "")
}

func TestCheckWT4IndividualRulesAndNegativeControls(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	tbl := testTable(7, false, catalog.Column{ID: 1, Name: "id", Type: types.Of(types.Int64)})
	frames := []commitlog.FrameEntry{mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, encodeTableDDL(t, catalog.PublicID, "items", tbl)...)}
	wm1 := testWM(t, 1, opt.Some[logentry.LSN](1), 1, 1)
	wm2 := testWM(t, 2, opt.Some[logentry.LSN](2), 1, 1)

	t.Run("watch_open_after_revoke", func(t *testing.T) {
		f := mustCheckExact(t, Input{
			RawFrames:  frames,
			AuthEvents: []AuthEvent{{WatchID: 1, At: opt.Some(t0.Add(time.Second)), Reason: "PERMISSION_DENIED"}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm1)}},
			},
		}, "WT-4", 1, "remained open")
		if f.Scenes()[SceneAuthEvictionChecked] != 0 {
			t.Fatalf("must not credit SceneAuthEvictionChecked when Watch remained open")
		}
	})

	t.Run("changed_after_revoke", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames:  frames,
			AuthEvents: []AuthEvent{{WatchID: 1, At: opt.Some(t0.Add(time.Second)), Reason: "PERMISSION_DENIED"}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wm2), ObservedAt: opt.Some(t0.Add(2 * time.Second))}},
				{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.Fail, Reason: opt.Some("PERMISSION_DENIED"), EndedAt: opt.Some(t0.Add(2 * time.Second))}},
			},
		}, "WT-4", 1, "delivered CHANGED")
	})

	t.Run("changed_and_ok_before_revoke_no_false_positive", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames:  frames,
			AuthEvents: []AuthEvent{{WatchID: 1, At: opt.Some(t0.Add(time.Hour)), Reason: "PERMISSION_DENIED"}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wm2), ObservedAt: opt.Some(t0)}},
				{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.OK, EndedAt: opt.Some(t0)}},
			},
		}, "", 0, "")
	})

	t.Run("watch_open_after_admin_kill", func(t *testing.T) {
		f := mustCheckExact(t, Input{
			RawFrames:  frames,
			KillEvents: []KillEvent{{TargetWatchID: 1, CallerIsUnboundAdmin: true, Outcome: history.OK, At: opt.Some(t0.Add(time.Second))}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm1)}},
			},
		}, "WT-4", 1, "remained open")
		if f.Scenes()[SceneKillWatchChecked] != 0 {
			t.Fatalf("must not credit SceneKillWatchChecked when Watch remained open")
		}
	})

	t.Run("non_admin_kill_succeeded", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames:  frames,
			KillEvents: []KillEvent{{TargetWatchID: 1, CallerIsUnboundAdmin: false, Outcome: history.OK}},
		}, "WT-4", 1, "non-admin KILL WATCH")
	})
}

func TestCheckWT5IndividualRules(t *testing.T) {
	t.Run("oltp_blocked", func(t *testing.T) {
		mustCheckExact(t, Input{
			SnapshotEvidence: []SnapshotObservation{{WatchID: 1, OLTPCommittedAfterWatching: false, MaxAllowedIdleAge: 5 * time.Second}},
		}, "WT-5", 1, "blocked OLTP")
	})
	t.Run("snapshot_age_exceeded", func(t *testing.T) {
		mustCheckExact(t, Input{
			SnapshotEvidence: []SnapshotObservation{{WatchID: 1, OLTPCommittedAfterWatching: true, ObservedOldestAge: 60 * time.Second, MaxAllowedIdleAge: 5 * time.Second}},
		}, "WT-5", 1, "retained Phase 1 snapshot")
	})
	t.Run("non_positive_threshold_violates", func(t *testing.T) {
		f := mustCheckExact(t, Input{
			SnapshotEvidence: []SnapshotObservation{{WatchID: 1, OLTPCommittedAfterWatching: true, ObservedOldestAge: 10 * time.Hour}},
		}, "WT-5", 1, "non-positive")
		if f.Scenes()[SceneSnapshotReleased] != 0 {
			t.Fatalf("must not credit SceneSnapshotReleased when threshold is non-positive")
		}
	})
	t.Run("concurrent_long_read_allowed", func(t *testing.T) {
		mustCheckExact(t, Input{
			SnapshotEvidence: []SnapshotObservation{{WatchID: 1, ConcurrentLongReadActive: true, ObservedOldestAge: 2 * time.Minute, MaxAllowedIdleAge: 5 * time.Second}},
		}, "", 0, "")
	})
}
