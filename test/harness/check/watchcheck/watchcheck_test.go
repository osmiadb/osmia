package watchcheck

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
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
		LeaderTime:     ids.StampOf(lt),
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
		t.Fatalf("pt[1] (0x07/0x25/0x27) must be NonResultOnly: %+v", pts[1])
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

	k1, err := streamkey.StreamByVisibleAtKey(streamID, tn, ids.Stamp(vis1), vis1, 1)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := streamkey.StreamByVisibleAtKey(streamID, tn, ids.Stamp(vis2), vis2, 2)
	if err != nil {
		t.Fatal(err)
	}
	sk, err := streamkey.StreamSchedByTimeKey(streamID, tn, vis2, 3)
	if err != nil {
		t.Fatal(err)
	}
	sByID, err := streamkey.StreamSchedByIDKey(streamID, tn, ev2)
	if err != nil {
		t.Fatal(err)
	}
	dlq1, err := consumerkey.ConsumerDLQKey(consID, tn, vis1, ev1)
	if err != nil {
		t.Fatal(err)
	}
	visVal1 := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
		StreamEventRef: streamkey.StreamEventRef{Pos: 0, Size: 64},
		EmittedAt:      vis1,
		EventID:        ev1,
	})
	visVal2 := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
		StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 64},
		EmittedAt:      vis2,
		EventID:        ev2,
	})
	schedVal := streamkey.EncodeStreamScheduled(streamkey.StreamScheduled{
		StreamEventRef: streamkey.StreamEventRef{Pos: 2, Size: 64},
		Seq:            3,
		EmittedAt:      vis1,
		VisibleAt:      vis2,
	})
	dlqVal := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
		Event: consumerkey.ConsumerEvent{
			StreamEventRef: streamkey.StreamEventRef{Pos: 0, Size: 64},
			Seq:            1,
			EmittedAt:      vis1,
			VisibleAt:      vis1,
		},
		Reason:       consumerkey.DeadLetterMaxDeliver,
		DeliverCount: 1,
	})
	frames := []commitlog.FrameEntry{
		mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0,
			logentry.TablePut{Key: k1, Value: visVal1},
			logentry.TablePut{Key: k2, Value: visVal2},
			logentry.TablePut{Key: sk, Value: streamkey.EncodeStreamEventIDValue(ev2)},
			logentry.TablePut{Key: sByID, Value: schedVal},
			logentry.TablePut{Key: dlq1, Value: dlqVal},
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
	if got, err := pt1.VisibleStreamEvents(streamID, tn, vis1); err != nil || len(got) != 1 || got[0].EventID != ev1 {
		t.Fatalf("at vis1 got (%+v, %v), want [ev1]", got, err)
	}
	if got, err := pt1.VisibleStreamEvents(streamID, tn, vis2); err != nil || len(got) != 2 {
		t.Fatalf("at vis2 got (%+v, %v), want [ev1, ev2]", got, err)
	}
	if got, err := pt1.ScheduledStreamEvents(streamID, tn); err != nil || len(got) != 1 || got[0].EventID != ev2 {
		t.Fatalf("scheduled got (%+v, %v), want 1", got, err)
	}
	if got, err := pt1.DeadLetterEvents(consID, tn); err != nil || len(got) != 1 || got[0].EventID != ev1 {
		t.Fatalf("pt1 DLQ got (%+v, %v), want 1", got, err)
	}
	pt2, _ := tl.PointAt(shardmap.GlobalID, 2)
	if got, err := pt2.VisibleStreamEvents(streamID, tn, vis2); err != nil || len(got) != 1 || got[0].EventID != ev2 {
		t.Fatalf("pt2 visible after max_age got (%+v, %v), want [ev2]", got, err)
	}
	if got, err := pt2.DeadLetterEvents(consID, tn); err != nil || len(got) != 0 {
		t.Fatalf("pt2 DLQ after max_age got (%+v, %v), want empty", got, err)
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
				ObservedRows:   [][]history.Value{{history.Int64Value(1), history.Int64Value(10)}},
			}},
		}, "", 0, "")
		if f.Scenes()[SceneCausalReadChecked] != 1 {
			t.Fatalf("SceneCausalReadChecked = %d, want 1", f.Scenes()[SceneCausalReadChecked])
		}
	})

	validRows := [][]history.Value{{history.Int64Value(1), history.Int64Value(10)}}
	cases := []struct {
		name   string
		cs     []CausalReadState
		substr string
	}{
		{"stale_epoch", []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 2, ObservedRefLSN: opt.Some[logentry.LSN](2), ObservedCatVer: 2, ObservedEpoch: 1, ObservedRows: validRows}}, "ShardMapEpoch"},
		{"stale_lsn", []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 1, ObservedRefLSN: opt.Some[logentry.LSN](2), ObservedCatVer: 2, ObservedEpoch: 2, ObservedRows: [][]history.Value{}}}, "LSN"},
		{"stale_ref_lsn", []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 2, ObservedRefLSN: opt.Some[logentry.LSN](1), ObservedCatVer: 2, ObservedEpoch: 2, ObservedRows: validRows}}, "RefLSN"},
		{"missing_ref_lsn", []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 2, ObservedCatVer: 2, ObservedEpoch: 2, ObservedRows: validRows}}, "RefLSN"},
		{"stale_cat_ver", []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 2, ObservedRefLSN: opt.Some[logentry.LSN](2), ObservedCatVer: 1, ObservedEpoch: 2, ObservedRows: validRows}}, "CatalogVersion"},
		{"missing_causal_state", nil, "without causal observation"},
		{"missing_observed_rows", []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 2, ObservedRefLSN: opt.Some[logentry.LSN](2), ObservedCatVer: 2, ObservedEpoch: 2}}, "missing observed rows"},
		{"spoofed_watermark_stale_rows", []CausalReadState{{
			ReadID:         1,
			ShardID:        shardmap.GlobalID,
			ObservedLSN:    2,
			ObservedRefLSN: opt.Some[logentry.LSN](2),
			ObservedCatVer: 2,
			ObservedEpoch:  2,
			ObservedRows:   [][]history.Value{},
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
}

func TestCheckWT3TrimWindow(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	tbl := testTable(7, false, catalog.Column{ID: 1, Name: "id", Type: types.Of(types.Int64)})
	frames := []commitlog.FrameEntry{mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, encodeTableDDL(t, catalog.PublicID, "items", tbl)...)}
	wm2 := testWM(t, 2, opt.Some[logentry.LSN](2), 1, 1)
	wm4 := testWM(t, 4, opt.Some[logentry.LSN](4), 1, 1)
	wm5 := testWM(t, 5, opt.Some[logentry.LSN](5), 1, 1)

	// FromLSN < base < EvictionObservedAtLSN must violate WT-3.
	mustCheckExact(t, Input{
		RawFrames:    frames,
		HistoryTrims: []HistoryTrimWindow{{ShardID: shardmap.GlobalID, FromLSN: 1, EvictionObservedAtLSN: 4}},
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm2)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm5)}},
		},
	}, "WT-3", 1, "eviction window")

	// base == EvictionObservedAtLSN is not covered by the eviction window.
	mustCheckExact(t, Input{
		RawFrames:    frames,
		HistoryTrims: []HistoryTrimWindow{{ShardID: shardmap.GlobalID, FromLSN: 1, EvictionObservedAtLSN: 4}},
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm4)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm5)}},
		},
	}, "", 0, "")

	// Ref eviction window must be ignored for a Watch that does not read SHARED tables.
	mustCheckExact(t, Input{
		RawFrames:    frames,
		HistoryTrims: []HistoryTrimWindow{{ShardID: shardmap.GlobalID, IsRef: true, FromLSN: 1, EvictionObservedAtLSN: 4}},
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm2)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm5)}},
		},
	}, "", 0, "")

	// Ref eviction window MUST violate WT-3 for a Watch that reads a SHARED table.
	shared := testTable(8, true, catalog.Column{ID: 1, Name: "id", Type: types.Of(types.Int64)})
	sharedFrames := []commitlog.FrameEntry{mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, encodeTableDDL(t, catalog.PublicID, "plans", shared)...)}
	mustCheckExact(t, Input{
		RawFrames:    sharedFrames,
		HistoryTrims: []HistoryTrimWindow{{ShardID: shardmap.GlobalID, IsRef: true, FromLSN: 1, EvictionObservedAtLSN: 4}},
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM plans", AfterWatermark: opt.Some(wm2)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm5)}},
		},
	}, "WT-3", 1, "ref=true")
}

func TestCheckWT4IndividualRulesAndNegativeControls(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	tbl := testTable(7, false, catalog.Column{ID: 1, Name: "id", Type: types.Of(types.Int64)})
	frames := []commitlog.FrameEntry{mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, encodeTableDDL(t, catalog.PublicID, "items", tbl)...)}
	wm1 := testWM(t, 1, opt.Some[logentry.LSN](1), 1, 1)
	wm2 := testWM(t, 2, opt.Some[logentry.LSN](2), 1, 1)
	wmLowLSNSameCat := testWM(t, 3, opt.Some[logentry.LSN](3), 50, 1)
	wmLowLSNOldCat := testWM(t, 3, opt.Some[logentry.LSN](3), 1, 1)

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

	t.Run("changed_during_inflight_kill_excluded", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames: frames,
			KillEvents: []KillEvent{{
				TargetWatchID:        1,
				CallerIsUnboundAdmin: true,
				Outcome:              history.OK,
				At:                   opt.Some(t0.Add(10 * time.Second)),
				CompletedAt:          opt.Some(t0.Add(20 * time.Second)),
				PostEventAt:          opt.Some(t0.Add(25 * time.Second)),
			}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wm2), ObservedAt: opt.Some(t0.Add(15 * time.Second))}},
				{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.OK, EndedAt: opt.Some(t0.Add(15 * time.Second))}},
			},
		}, "", 0, "")
	})

	t.Run("changed_during_inflight_revoke_excluded", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames: frames,
			AuthEvents: []AuthEvent{{
				WatchID:                 1,
				At:                      opt.Some(t0.Add(10 * time.Second)),
				CompletedAt:             opt.Some(t0.Add(20 * time.Second)),
				CommittedCatalogVersion: opt.Some[ids.CatalogVersion](50),
				PostEventAt:             opt.Some(t0.Add(25 * time.Second)),
				Reason:                  "PERMISSION_DENIED",
			}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wmLowLSNOldCat), ObservedAt: opt.Some(t0.Add(15 * time.Second))}},
				{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.OK, EndedAt: opt.Some(t0.Add(15 * time.Second))}},
			},
		}, "", 0, "")
	})

	t.Run("revoke_catver_50_catches_tenant_lsn_3_same_catver", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames: frames,
			AuthEvents: []AuthEvent{{
				WatchID:                 1,
				At:                      opt.Some(t0.Add(10 * time.Second)),
				CompletedAt:             opt.Some(t0.Add(20 * time.Second)),
				CommittedCatalogVersion: opt.Some[ids.CatalogVersion](50),
				PostEventAt:             opt.Some(t0.Add(25 * time.Second)),
				Reason:                  "PERMISSION_DENIED",
			}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wmLowLSNSameCat), ObservedAt: opt.Some(t0.Add(15 * time.Second))}},
				{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.Fail, Reason: opt.Some("PERMISSION_DENIED"), EndedAt: opt.Some(t0.Add(21 * time.Second))}},
			},
		}, "WT-4", 1, "CatalogVersion 50")
	})

	t.Run("revoke_catver_50_catches_post_completion_stale_catver", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames: frames,
			AuthEvents: []AuthEvent{{
				WatchID:                 1,
				At:                      opt.Some(t0.Add(10 * time.Second)),
				CompletedAt:             opt.Some(t0.Add(20 * time.Second)),
				CommittedCatalogVersion: opt.Some[ids.CatalogVersion](50),
				PostEventAt:             opt.Some(t0.Add(25 * time.Second)),
				Reason:                  "PERMISSION_DENIED",
			}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wmLowLSNOldCat), ObservedAt: opt.Some(t0.Add(30 * time.Second))}},
				{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.Fail, Reason: opt.Some("PERMISSION_DENIED"), EndedAt: opt.Some(t0.Add(22 * time.Second))}},
			},
		}, "WT-4", 1, "delivered CHANGED")
	})

	t.Run("probe_n1_revoke_catver_5_before_reply_ok_end", func(t *testing.T) {
		wmCat5 := testWM(t, 2, opt.Some[logentry.LSN](2), 5, 1)
		f := mustCheckExact(t, Input{
			RawFrames: frames,
			AuthEvents: []AuthEvent{{
				WatchID:                 1,
				At:                      opt.Some(t0.Add(10 * time.Second)),
				CompletedAt:             opt.Some(t0.Add(20 * time.Second)),
				CommittedCatalogVersion: opt.Some[ids.CatalogVersion](5),
				PostEventAt:             opt.Some(t0.Add(25 * time.Second)),
				Reason:                  "PERMISSION_DENIED",
			}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wmCat5), ObservedAt: opt.Some(t0.Add(15 * time.Second))}},
				{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.OK, EndedAt: opt.Some(t0.Add(15 * time.Second))}},
			},
		}, "WT-4", 1, "CatalogVersion 5")
		if f.Scenes()[SceneAuthEvictionChecked] != 0 {
			t.Fatalf("SceneAuthEvictionChecked = %d, want 0", f.Scenes()[SceneAuthEvictionChecked])
		}
	})

	t.Run("probe_n2_revoke_changed_before_reply_end_after_reply", func(t *testing.T) {
		wmCat4 := testWM(t, 2, opt.Some[logentry.LSN](2), 4, 1)
		mustCheckExact(t, Input{
			RawFrames: frames,
			AuthEvents: []AuthEvent{{
				WatchID:                 1,
				At:                      opt.Some(t0.Add(10 * time.Second)),
				CompletedAt:             opt.Some(t0.Add(20 * time.Second)),
				CommittedCatalogVersion: opt.Some[ids.CatalogVersion](5),
				PostEventAt:             opt.Some(t0.Add(25 * time.Second)),
				Reason:                  "PERMISSION_DENIED",
			}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wmCat4), ObservedAt: opt.Some(t0.Add(19 * time.Second))}},
				{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.OK, EndedAt: opt.Some(t0.Add(21 * time.Second))}},
			},
		}, "", 0, "")
	})

	t.Run("probe_n2_revoke_changed_at_reply_time_violates", func(t *testing.T) {
		wmCat4 := testWM(t, 2, opt.Some[logentry.LSN](2), 4, 1)
		mustCheckExact(t, Input{
			RawFrames: frames,
			AuthEvents: []AuthEvent{{
				WatchID:                 1,
				At:                      opt.Some(t0.Add(10 * time.Second)),
				CompletedAt:             opt.Some(t0.Add(20 * time.Second)),
				CommittedCatalogVersion: opt.Some[ids.CatalogVersion](5),
				PostEventAt:             opt.Some(t0.Add(25 * time.Second)),
				Reason:                  "PERMISSION_DENIED",
			}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wmCat4), ObservedAt: opt.Some(t0.Add(20 * time.Second))}},
				{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.OK, EndedAt: opt.Some(t0.Add(21 * time.Second))}},
			},
		}, "WT-4", 2, "delivered CHANGED")
	})

	t.Run("probe_n2_kill_changed_before_reply_end_after_reply", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames: frames,
			KillEvents: []KillEvent{{
				TargetWatchID:        1,
				CallerIsUnboundAdmin: true,
				Outcome:              history.OK,
				At:                   opt.Some(t0.Add(10 * time.Second)),
				CompletedAt:          opt.Some(t0.Add(20 * time.Second)),
				PostEventAt:          opt.Some(t0.Add(25 * time.Second)),
			}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wm2), ObservedAt: opt.Some(t0.Add(19 * time.Second))}},
				{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.OK, EndedAt: opt.Some(t0.Add(21 * time.Second))}},
			},
		}, "", 0, "")
	})

	t.Run("auth_client_cancelled_after_timeout_reports_wt4", func(t *testing.T) {
		f := mustCheckExact(t, Input{
			RawFrames:  frames,
			AuthEvents: []AuthEvent{{WatchID: 1, At: opt.Some(t0.Add(time.Second)), CompletedAt: opt.Some(t0.Add(2 * time.Second)), PostEventAt: opt.Some(t0.Add(4 * time.Second)), Reason: "PERMISSION_DENIED"}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.Unknown, Code: opt.Some("canceled"), ClientCancelled: true, EndedAt: opt.Some(t0.Add(5 * time.Second))}},
			},
		}, "WT-4", 1, "remained open")
		if f.Scenes()[SceneAuthEvictionChecked] != 0 {
			t.Fatalf("SceneAuthEvictionChecked = %d, want 0", f.Scenes()[SceneAuthEvictionChecked])
		}
	})

	t.Run("kill_client_cancelled_after_timeout_reports_wt4", func(t *testing.T) {
		f := mustCheckExact(t, Input{
			RawFrames:  frames,
			KillEvents: []KillEvent{{TargetWatchID: 1, CallerIsUnboundAdmin: true, Outcome: history.OK, At: opt.Some(t0.Add(time.Second)), CompletedAt: opt.Some(t0.Add(2 * time.Second)), PostEventAt: opt.Some(t0.Add(4 * time.Second))}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.Unknown, Code: opt.Some("canceled"), ClientCancelled: true, EndedAt: opt.Some(t0.Add(5 * time.Second))}},
			},
		}, "WT-4", 1, "remained open")
		if f.Scenes()[SceneKillWatchChecked] != 0 {
			t.Fatalf("SceneKillWatchChecked = %d, want 0", f.Scenes()[SceneKillWatchChecked])
		}
	})

	t.Run("auth_wrong_reason", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames:  frames,
			AuthEvents: []AuthEvent{{WatchID: 1, At: opt.Some(t0.Add(time.Second)), CompletedAt: opt.Some(t0.Add(2 * time.Second)), Reason: "PERMISSION_DENIED"}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.Fail, Reason: opt.Some("INTERNAL"), EndedAt: opt.Some(t0.Add(3 * time.Second))}},
			},
		}, "WT-4", 1, "ended with")
	})

	t.Run("auth_ok_after_revoke", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames:  frames,
			AuthEvents: []AuthEvent{{WatchID: 1, At: opt.Some(t0.Add(time.Second)), CompletedAt: opt.Some(t0.Add(2 * time.Second)), Reason: "PERMISSION_DENIED"}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.OK, EndedAt: opt.Some(t0.Add(3 * time.Second))}},
			},
		}, "WT-4", 1, "completed with OK")
	})

	t.Run("auth_ended_after_post_event", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames:  frames,
			AuthEvents: []AuthEvent{{WatchID: 1, At: opt.Some(t0.Add(time.Second)), CompletedAt: opt.Some(t0.Add(2 * time.Second)), PostEventAt: opt.Some(t0.Add(4 * time.Second)), Reason: "PERMISSION_DENIED"}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.Fail, Reason: opt.Some("PERMISSION_DENIED"), EndedAt: opt.Some(t0.Add(5 * time.Second))}},
			},
		}, "WT-4", 1, "after post-event time")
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

	t.Run("admin_kill_wrong_reason", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames:  frames,
			KillEvents: []KillEvent{{TargetWatchID: 1, CallerIsUnboundAdmin: true, Outcome: history.OK, At: opt.Some(t0.Add(time.Second)), CompletedAt: opt.Some(t0.Add(2 * time.Second))}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.Fail, Reason: opt.Some("INTERNAL"), EndedAt: opt.Some(t0.Add(3 * time.Second))}},
			},
		}, "WT-4", 1, "want QUERY_KILLED")
	})

	t.Run("admin_kill_changed_after_complete", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames:  frames,
			KillEvents: []KillEvent{{TargetWatchID: 1, CallerIsUnboundAdmin: true, Outcome: history.OK, At: opt.Some(t0.Add(time.Second)), CompletedAt: opt.Some(t0.Add(2 * time.Second))}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wm2), ObservedAt: opt.Some(t0.Add(3 * time.Second))}},
				{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.Fail, Reason: opt.Some("QUERY_KILLED"), EndedAt: opt.Some(t0.Add(3 * time.Second))}},
			},
		}, "WT-4", 1, "delivered CHANGED")
	})

	t.Run("admin_kill_ended_after_post_event", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames:  frames,
			KillEvents: []KillEvent{{TargetWatchID: 1, CallerIsUnboundAdmin: true, Outcome: history.OK, At: opt.Some(t0.Add(time.Second)), CompletedAt: opt.Some(t0.Add(2 * time.Second)), PostEventAt: opt.Some(t0.Add(4 * time.Second))}},
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.Fail, Reason: opt.Some("QUERY_KILLED"), EndedAt: opt.Some(t0.Add(5 * time.Second))}},
			},
		}, "WT-4", 1, "after post-event time")
	})

	t.Run("non_admin_kill_succeeded", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames:  frames,
			KillEvents: []KillEvent{{TargetWatchID: 1, CallerIsUnboundAdmin: false, Outcome: history.OK}},
		}, "WT-4", 1, "non-admin KILL WATCH")
	})

	t.Run("non_admin_kill_wrong_reason", func(t *testing.T) {
		mustCheckExact(t, Input{
			RawFrames:  frames,
			KillEvents: []KillEvent{{TargetWatchID: 1, CallerIsUnboundAdmin: false, Outcome: history.Fail, Reason: opt.Some("INTERNAL")}},
		}, "WT-4", 1, "want PERMISSION_DENIED")
	})
}

func TestCheckWT1EventsModeAndProbeP1(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	str := types.Of(types.String)
	st := catalog.NewStream(12)
	if _, err := st.Schema.AddColumn("type", str); err != nil {
		t.Fatal(err)
	}
	stDesc, err := catalog.EncodeDescriptor(st)
	if err != nil {
		t.Fatal(err)
	}
	stName, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindStream, ID: st.ID})
	if err != nil {
		t.Fatal(err)
	}
	cons := catalog.NewConsumer(st.ID, catalog.PublicName, "s_events")
	cons.ID = 13
	cons.Start = catalog.StartEarliest{}
	cons.MaxInflight = opt.Some[uint64](8)
	cons.AckWait = 30_000_000
	cons.MaxDeliver = 3
	cons.RetryDelayMin = 1_000_000
	cons.RetryDelayMax = 2_000_000
	consDesc, err := catalog.EncodeDescriptor(cons)
	if err != nil {
		t.Fatal(err)
	}
	consName, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindConsumer, ID: cons.ID})
	if err != nil {
		t.Fatal(err)
	}
	ddl := []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(st.ID), Value: stDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "s_events"), Value: stName},
		logentry.TablePut{Key: catalog.DescriptorKey(cons.ID), Value: consDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "c_events"), Value: consName},
	}

	t.Run("probe_p1_stream_bogus_rows_rejected", func(t *testing.T) {
		frames := []commitlog.FrameEntry{mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, ddl...)}
		wm := testWM(t, 1, opt.Some[logentry.LSN](1), 1, 1)
		f := mustCheckExact(t, Input{
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatermarkReadRecord{ReadID: 1, Method: history.MethodQuery, Protocol: history.WatchProtocolGRPC, SQL: "SELECT type FROM s_events ORDER BY _seq", MinWatermark: opt.Some(wm)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatermarkReadEndRecord{ReadID: 1, Outcome: history.OK}},
			},
			CausalStates: []CausalReadState{{
				ReadID:         1,
				ShardID:        shardmap.GlobalID,
				ObservedLSN:    1,
				ObservedRefLSN: opt.Some[logentry.LSN](1),
				ObservedCatVer: 1,
				ObservedEpoch:  1,
				ObservedRows:   [][]history.Value{{history.StringValue("garbage")}, {history.StringValue("garbage2")}},
			}},
		}, "WT-1", 1, "rows")
		if f.Scenes()[SceneCausalReadChecked] != 0 {
			t.Fatalf("SceneCausalReadChecked = %d, want 0", f.Scenes()[SceneCausalReadChecked])
		}
	})

	evVisID := [16]byte{0x01, 0x02}
	evSchedID := [16]byte{0x03, 0x04}
	evDLQID := [16]byte{0x05, 0x06}
	visMicros := ids.EpochMicrosOf(t0)
	schedMicros := ids.EpochMicrosOf(t0.Add(time.Hour))
	tn := keyspace.NoTenant()

	encodeEv := func(id [16]byte, seq ids.StreamSeq, vis ids.EpochMicros, typ string) []byte {
		payload, err := codec.EncodeEventColumns(st.Schema.Columns, []types.Value{types.StringValue(typ)})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := logentry.EncodeStreamEvent(logentry.StreamEvent{
			EventID:   id,
			Seq:       seq,
			EmittedAt: visMicros,
			VisibleAt: vis,
			Payload:   logentry.NewEventBytes(payload),
		})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	visKey, err := streamkey.StreamByVisibleAtKey(st.ID, tn, ids.Stamp(visMicros), visMicros, 1)
	if err != nil {
		t.Fatal(err)
	}
	visVal := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
		StreamEventRef: streamkey.StreamEventRef{Pos: 0, Size: 64},
		EmittedAt:      visMicros,
		EventID:        evVisID,
	})
	schedTimeKey, err := streamkey.StreamSchedByTimeKey(st.ID, tn, schedMicros, 2)
	if err != nil {
		t.Fatal(err)
	}
	schedIDKey, err := streamkey.StreamSchedByIDKey(st.ID, tn, evSchedID)
	if err != nil {
		t.Fatal(err)
	}
	schedVal := streamkey.EncodeStreamScheduled(streamkey.StreamScheduled{
		StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 64},
		Seq:            2,
		EmittedAt:      visMicros,
		VisibleAt:      schedMicros,
	})
	dlqKey, err := consumerkey.ConsumerDLQKey(cons.ID, tn, visMicros, evDLQID)
	if err != nil {
		t.Fatal(err)
	}
	dlqVal := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
		Event: consumerkey.ConsumerEvent{
			StreamEventRef: streamkey.StreamEventRef{Pos: 2, Size: 64},
			Seq:            3,
			EmittedAt:      visMicros,
			VisibleAt:      visMicros,
		},
		Reason:       consumerkey.DeadLetterMaxDeliver,
		DeliverCount: 1,
	})
	frames := []commitlog.FrameEntry{
		mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, ddl...),
		mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0,
			logentry.StreamAppend{Stream: logentry.StreamID(st.ID), Position: 0, Events: [][]byte{
				encodeEv(evVisID, 1, visMicros, "vis"),
				encodeEv(evSchedID, 2, schedMicros, "sched"),
				encodeEv(evDLQID, 3, visMicros, "dlq"),
			}},
			logentry.TablePut{Key: visKey, Value: visVal},
			logentry.TablePut{Key: schedTimeKey, Value: streamkey.EncodeStreamEventIDValue(evSchedID)},
			logentry.TablePut{Key: schedIDKey, Value: schedVal},
			logentry.TablePut{Key: dlqKey, Value: dlqVal},
		),
	}
	wm2 := testWM(t, 2, opt.Some[logentry.LSN](2), 1, 1)
	checkEvent := func(name, sql string, wantRows [][]history.Value) {
		t.Run(name, func(t *testing.T) {
			recs := []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatermarkReadRecord{ReadID: 1, Method: history.MethodQuery, Protocol: history.WatchProtocolGRPC, SQL: sql, MinWatermark: opt.Some(wm2)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatermarkReadEndRecord{ReadID: 1, Outcome: history.OK}},
			}
			f := mustCheckExact(t, Input{
				RawFrames:    frames,
				WatchRecords: recs,
				CausalStates: []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 2, ObservedRefLSN: opt.Some[logentry.LSN](2), ObservedCatVer: 1, ObservedEpoch: 1, ObservedRows: wantRows}},
			}, "", 0, "")
			if f.Scenes()[SceneCausalReadChecked] != 1 {
				t.Fatalf("SceneCausalReadChecked = %d, want 1", f.Scenes()[SceneCausalReadChecked])
			}
			mustCheckExact(t, Input{
				RawFrames:    frames,
				WatchRecords: recs,
				CausalStates: []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 2, ObservedRefLSN: opt.Some[logentry.LSN](2), ObservedCatVer: 1, ObservedEpoch: 1, ObservedRows: [][]history.Value{}}},
			}, "WT-1", 1, "rows")
		})
	}
	checkEvent("visible_stream_eval", "SELECT _event_id, type FROM s_events ORDER BY _seq ASC", [][]history.Value{{history.UUIDValue(uuid.UUID(evVisID).String()), history.StringValue("vis")}})
	checkEvent("scheduled_stream_eval", "SELECT _event_id, type FROM scheduled_events(s_events) ORDER BY _visible_at ASC", [][]history.Value{{history.UUIDValue(uuid.UUID(evSchedID).String()), history.StringValue("sched")}})
	checkEvent("dlq_eval", "SELECT _event_id, type FROM dead_letters(c_events) ORDER BY _seq ASC", [][]history.Value{{history.UUIDValue(uuid.UUID(evDLQID).String()), history.StringValue("dlq")}})

	t.Run("event_query_rejects_unsupported_clauses", func(t *testing.T) {
		tl, err := BuildRawTimeline(frames)
		if err != nil {
			t.Fatal(err)
		}
		for _, sql := range []string{
			"SELECT _event_id FROM s_events WHERE _seq = 1",
			"SELECT _event_id FROM s_events LIMIT 1",
			"SELECT DISTINCT _event_id FROM s_events",
		} {
			if _, err := EvalWatchQuery(tl, shardmap.GlobalID, 2, opt.Some[logentry.LSN](2), sqlmodel.DefaultTenantLayout(), opt.None[keyspace.Tenant](), "", sql, nil, 0, "", opt.None[ids.EpochMicros]()); err == nil {
				t.Fatalf("expected explicit error for unsupported event query %q", sql)
			}
		}
	})

	t.Run("event_query_order_by_desc", func(t *testing.T) {
		evVis2ID := [16]byte{0x07, 0x08}
		visKey2, err := streamkey.StreamByVisibleAtKey(st.ID, tn, ids.Stamp(visMicros+1), visMicros+1, 4)
		if err != nil {
			t.Fatal(err)
		}
		visVal2 := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
			StreamEventRef: streamkey.StreamEventRef{Pos: 3, Size: 64},
			EmittedAt:      visMicros + 1,
			EventID:        evVis2ID,
		})
		descFrames := append(slices.Clone(frames),
			mustEncodeEntry(t, shardmap.GlobalID, 3, 1, t0.Add(time.Second),
				logentry.StreamAppend{Stream: logentry.StreamID(st.ID), Position: 3, Events: [][]byte{encodeEv(evVis2ID, 4, visMicros+1, "vis2")}},
				logentry.TablePut{Key: visKey2, Value: visVal2},
			),
		)
		wm3 := testWM(t, 3, opt.Some[logentry.LSN](3), 1, 1)
		recs := []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatermarkReadRecord{ReadID: 1, Method: history.MethodQuery, Protocol: history.WatchProtocolGRPC, SQL: "SELECT _seq, type FROM s_events ORDER BY _seq DESC", MinWatermark: opt.Some(wm3)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatermarkReadEndRecord{ReadID: 1, Outcome: history.OK}},
		}
		mustCheckExact(t, Input{
			RawFrames:    descFrames,
			WatchRecords: recs,
			CausalStates: []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 3, ObservedRefLSN: opt.Some[logentry.LSN](3), ObservedCatVer: 1, ObservedEpoch: 1, ObservedRows: [][]history.Value{
				{history.Uint64Value(4), history.StringValue("vis2")},
				{history.Uint64Value(1), history.StringValue("vis")},
			}}},
		}, "", 0, "")
		mustCheckExact(t, Input{
			RawFrames:    descFrames,
			WatchRecords: recs,
			CausalStates: []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 3, ObservedRefLSN: opt.Some[logentry.LSN](3), ObservedCatVer: 1, ObservedEpoch: 1, ObservedRows: [][]history.Value{
				{history.Uint64Value(1), history.StringValue("vis")},
				{history.Uint64Value(4), history.StringValue("vis2")},
			}}},
		}, "WT-1", 1, "rows")
	})
}

func TestEvalBaseUnnestTypedSortAndWhere(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	i64, str := types.Of(types.Int64), types.Of(types.String)
	tagsType, err := types.ArrayOf(str)
	if err != nil {
		t.Fatal(err)
	}
	items := testTable(7, false,
		catalog.Column{ID: 1, Name: "id", Type: i64},
		catalog.Column{ID: 2, Name: "tags", Type: tagsType},
	)
	frames := []commitlog.FrameEntry{
		mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, encodeTableDDL(t, catalog.PublicID, "items", items)...),
		mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0,
			encodeRowPut(t, items, 1, types.Int64Value(2), types.ArrayValue([]types.Value{types.StringValue("a")})),
			encodeRowPut(t, items, 2, types.Int64Value(10), types.ArrayValue([]types.Value{types.StringValue("b")})),
		),
		mustEncodeEntry(t, shardmap.GlobalID, 3, 1, t0,
			encodeRowPut(t, items, 2, types.Int64Value(10), types.ArrayValue([]types.Value{types.StringValue("b"), types.StringValue("c")})),
		),
	}
	wm2 := testWM(t, 2, opt.Some[logentry.LSN](2), 1, 1)
	wm3 := testWM(t, 3, opt.Some[logentry.LSN](3), 1, 1)

	t.Run("probe_p3_numeric_id_order", func(t *testing.T) {
		recs := []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatermarkReadRecord{ReadID: 1, Method: history.MethodQuery, Protocol: history.WatchProtocolGRPC, SQL: "SELECT i.id, x FROM items AS i, unnest(i.tags) AS x ORDER BY i.id, x", MinWatermark: opt.Some(wm2)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatermarkReadEndRecord{ReadID: 1, Outcome: history.OK}},
		}
		mustCheckExact(t, Input{
			RawFrames:    frames,
			WatchRecords: recs,
			CausalStates: []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 2, ObservedRefLSN: opt.Some[logentry.LSN](2), ObservedCatVer: 1, ObservedEpoch: 1, ObservedRows: [][]history.Value{
				{history.Int64Value(2), history.StringValue("a")},
				{history.Int64Value(10), history.StringValue("b")},
			}}},
		}, "", 0, "")
		mustCheckExact(t, Input{
			RawFrames:    frames,
			WatchRecords: recs,
			CausalStates: []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 2, ObservedRefLSN: opt.Some[logentry.LSN](2), ObservedCatVer: 1, ObservedEpoch: 1, ObservedRows: [][]history.Value{
				{history.Int64Value(10), history.StringValue("b")},
				{history.Int64Value(2), history.StringValue("a")},
			}}},
		}, "WT-1", 1, "rows")
	})

	t.Run("base_unnest_rejects_where_clause", func(t *testing.T) {
		tl, err := BuildRawTimeline(frames)
		if err != nil {
			t.Fatal(err)
		}
		for _, sql := range []string{
			"SELECT i.id, x FROM items AS i, unnest(i.tags) AS x WHERE i.id = 2",
			"SELECT i.id, x FROM items AS i, unnest(i.tags) AS x WHERE NOT (i.id = 2)",
		} {
			if _, err := EvalWatchQuery(tl, shardmap.GlobalID, 2, opt.Some[logentry.LSN](2), sqlmodel.DefaultTenantLayout(), opt.None[keyspace.Tenant](), "", sql, nil, 0, "", opt.None[ids.EpochMicros]()); err == nil {
				t.Fatalf("expected explicit error for WHERE in base unnest query %q", sql)
			}
		}
		err = Check(Input{
			ShardMap:  shardmap.Default(),
			RawFrames: frames,
			Findings:  checkcore.NewFindings(nil, nil),
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT i.id, x FROM items AS i, unnest(i.tags) AS x WHERE i.id = 2", AfterWatermark: opt.Some(wm2)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm3)}},
			},
		})
		if err == nil {
			t.Fatal("expected Check error when base unnest Watch query uses WHERE")
		}
	})

	t.Run("unsupported_limit_rejected_explicitly", func(t *testing.T) {
		tl, err := BuildRawTimeline(frames)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := EvalWatchQuery(tl, shardmap.GlobalID, 2, opt.Some[logentry.LSN](2), sqlmodel.DefaultTenantLayout(), opt.None[keyspace.Tenant](), "", "SELECT i.id, x FROM items AS i, unnest(i.tags) AS x LIMIT 1", nil, 0, "", opt.None[ids.EpochMicros]()); err == nil {
			t.Fatal("expected explicit error for unsupported LIMIT in base unnest evaluation")
		}
	})
}

func TestCheckWT2SurvivingMutationsAndProbeP8(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	i64, str := types.Of(types.Int64), types.Of(types.String)
	items := testTable(7, false,
		catalog.Column{ID: 1, Name: "id", Type: i64},
		catalog.Column{ID: 2, Name: "qty", Type: i64},
	)
	custs := testTable(8, false,
		catalog.Column{ID: 1, Name: "id", Type: i64},
		catalog.Column{ID: 2, Name: "name", Type: str},
	)
	shared := testTable(9, true,
		catalog.Column{ID: 1, Name: "id", Type: i64},
		catalog.Column{ID: 2, Name: "lim", Type: i64},
	)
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
	var ddl []logentry.Mutation
	ddl = append(ddl, encodeTableDDL(t, catalog.PublicID, "items", items)...)
	ddl = append(ddl, encodeTableDDL(t, catalog.PublicID, "customers", custs)...)
	ddl = append(ddl, encodeTableDDL(t, catalog.PublicID, "plans", shared)...)
	ddl = append(ddl,
		logentry.TablePut{Key: catalog.DescriptorKey(st.ID), Value: stDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "s_events"), Value: stName},
		logentry.TablePut{Key: catalog.DescriptorKey(cons.ID), Value: consDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "c_events"), Value: consName},
	)
	sm := shardmap.Default()
	wm1 := testWM(t, 1, opt.Some[logentry.LSN](1), 1, 1)
	wm2 := testWM(t, 2, opt.Some[logentry.LSN](2), 1, 1)
	wmNoRef := testWM(t, 1, opt.None[logentry.LSN](), 1, 1)
	baseFrames := []commitlog.FrameEntry{mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, ddl...)}

	t.Run("spurious_changed_without_pending", func(t *testing.T) {
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: baseFrames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wm1)}},
			},
		}, "WT-2", 1, "no matching commit")
	})

	t.Run("shared_missing_ref_lsn_overflow_allowed", func(t *testing.T) {
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: baseFrames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id, lim FROM plans", AfterWatermark: opt.Some(wmNoRef)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameChanged, Watermark: opt.Some(wmNoRef)}},
			},
		}, "", 0, "")
	})

	t.Run("post_watching_shared_write_missed", func(t *testing.T) {
		frames := append(slices.Clone(baseFrames),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), encodeRowPut(t, shared, 1, types.Int64Value(1), types.Int64Value(10))),
		)
		mustCheckExact(t, Input{
			ShardMap:  sm,
			RawFrames: frames,
			WatchRecords: []history.WatchRecord{
				{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id, lim FROM plans", AfterWatermark: opt.Some(wm1)}},
				{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm1)}},
				{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.OK}},
			},
		}, "WT-2", 1, "subsequent SHARED")
	})

	t.Run("consumer_source_stream_resolution", func(t *testing.T) {
		tl, err := BuildRawTimeline(baseFrames)
		if err != nil {
			t.Fatal(err)
		}
		refs, err := ResolveQueryRefs("SELECT _event_id FROM dead_letters(c_events)", tl, shardmap.GlobalID, 1, opt.None[logentry.LSN]())
		if err != nil {
			t.Fatal(err)
		}
		if !refs.ObjectIDs[st.ID] {
			t.Fatalf("expected ResolveQueryRefs(dead_letters(c_events)) to include source stream ID %d, got %+v", st.ID, refs.ObjectIDs)
		}
	})

	t.Run("subquery_clause_walks", func(t *testing.T) {
		tl, err := BuildRawTimeline(baseFrames)
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct{ name, sql string }{
			{"order_by_switch", "SELECT id FROM items ORDER BY SWITCH $p1 WHEN 'a' THEN (SELECT name FROM customers WHERE customers.id = items.id) END"},
			{"group_by", "SELECT id FROM items GROUP BY id, (SELECT name FROM customers WHERE customers.id = items.id)"},
			{"limit", "SELECT id FROM items LIMIT (SELECT id FROM customers)"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				refs, err := ResolveQueryRefs(tc.sql, tl, shardmap.GlobalID, 1, opt.None[logentry.LSN]())
				if err != nil {
					t.Fatalf("ResolveQueryRefs(%q): %v", tc.sql, err)
				}
				if !refs.ObjectIDs[custs.ID] {
					t.Fatalf("ResolveQueryRefs(%q) missed customers ID %d (got %+v)", tc.sql, custs.ID, refs.ObjectIDs)
				}
			})
		}
	})

	t.Run("dlq_and_visible_key_touch_tracking", func(t *testing.T) {
		visKey, err := streamkey.StreamByVisibleAtKey(st.ID, keyspace.NoTenant(), ids.StampOf(t0), ids.EpochMicrosOf(t0), 1)
		if err != nil {
			t.Fatal(err)
		}
		dlqKey, err := consumerkey.ConsumerDLQKey(cons.ID, keyspace.NoTenant(), ids.EpochMicrosOf(t0), [16]byte{1})
		if err != nil {
			t.Fatal(err)
		}
		frames := append(slices.Clone(baseFrames),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second),
				logentry.TablePut{Key: visKey, Value: []byte{1}},
				logentry.TablePut{Key: dlqKey, Value: []byte{1}},
			),
		)
		tl, err := BuildRawTimeline(frames)
		if err != nil {
			t.Fatal(err)
		}
		pt2, _ := tl.PointAt(shardmap.GlobalID, 2)
		if !pt2.TouchedObjects[st.ID] {
			t.Fatalf("expected StreamByVisibleAtKey write to touch stream ID %d", st.ID)
		}
		if !pt2.TouchedObjects[cons.ID] {
			t.Fatalf("expected ConsumerDLQKey write to touch consumer ID %d", cons.ID)
		}
	})

	t.Run("probe_p8_cancelled_watch_with_observed_bound_reports_wt2", func(t *testing.T) {
		frames := append(slices.Clone(baseFrames),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0, encodeRowPut(t, items, 1, types.Int64Value(1), types.Int64Value(10))),
			mustEncodeEntry(t, shardmap.GlobalID, 3, 1, t0.Add(time.Second), encodeRowPut(t, items, 2, types.Int64Value(2), types.Int64Value(20))),
		)
		recs := []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id, qty FROM items", AfterWatermark: opt.Some(wm2)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm2)}},
			{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.Unknown, EndedAt: opt.Some(t0.Add(time.Hour))}},
		}
		mustCheckExact(t, Input{
			ShardMap:       sm,
			RawFrames:      frames,
			WatchRecords:   recs,
			ObservedBounds: []WatchObservedBound{{WatchID: 1, Local: opt.Some(LocalShardBound{ShardID: shardmap.GlobalID, UpperLSN: 3})}},
		}, "WT-2", 1, "subsequent")
		mustCheckExact(t, Input{
			ShardMap:       sm,
			RawFrames:      frames,
			WatchRecords:   recs,
			ObservedBounds: []WatchObservedBound{{WatchID: 1, Local: opt.Some(LocalShardBound{ShardID: shardmap.GlobalID, UpperLSN: 2})}},
		}, "", 0, "")
	})

	t.Run("probe_n4_mismatched_bound_shard_returns_error", func(t *testing.T) {
		frames := append(slices.Clone(baseFrames),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0, encodeRowPut(t, items, 1, types.Int64Value(1), types.Int64Value(10))),
		)
		recs := []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id, qty FROM items", AfterWatermark: opt.Some(wm2)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm2)}},
			{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.Unknown, EndedAt: opt.Some(t0.Add(time.Hour))}},
		}
		err := Check(Input{
			ShardMap:       sm,
			RawFrames:      frames,
			WatchRecords:   recs,
			ObservedBounds: []WatchObservedBound{{WatchID: 1, Local: opt.Some(LocalShardBound{ShardID: "zzz", UpperLSN: 3})}},
			Findings:       checkcore.NewFindings(nil, nil),
		})
		if err == nil || !strings.Contains(err.Error(), "zzz") {
			t.Fatalf("expected mismatched bound shard error containing %q, got %v", "zzz", err)
		}
	})

	t.Run("post_watching_shared_write_bounded_by_upper_ref_lsn", func(t *testing.T) {
		frames := append(slices.Clone(baseFrames),
			mustEncodeEntry(t, shardmap.GlobalID, 2, 1, t0.Add(time.Second), encodeRowPut(t, shared, 1, types.Int64Value(1), types.Int64Value(10))),
		)
		recs := []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id, lim FROM plans", AfterWatermark: opt.Some(wm1)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, State: history.WatchFrameWatching, Watermark: opt.Some(wm1)}},
			{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 1, Outcome: history.Unknown, EndedAt: opt.Some(t0.Add(time.Hour))}},
		}
		mustCheckExact(t, Input{
			ShardMap:       sm,
			RawFrames:      frames,
			WatchRecords:   recs,
			ObservedBounds: []WatchObservedBound{{WatchID: 1, UpperRefLSN: opt.Some[logentry.LSN](2)}},
		}, "WT-2", 1, "subsequent SHARED")
		mustCheckExact(t, Input{
			ShardMap:       sm,
			RawFrames:      frames,
			WatchRecords:   recs,
			ObservedBounds: []WatchObservedBound{{WatchID: 1, UpperRefLSN: opt.Some[logentry.LSN](1)}},
		}, "", 0, "")
	})

	t.Run("corrupt_catalog_descriptor_returns_error", func(t *testing.T) {
		bad := []commitlog.FrameEntry{
			mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, logentry.TablePut{Key: catalog.DescriptorKey(99), Value: []byte{0xff, 0xff}}),
		}
		if _, err := BuildRawTimeline(bad); err == nil {
			t.Fatal("expected BuildRawTimeline error on corrupt catalog descriptor")
		}
	})

	t.Run("corrupt_data_keys_return_errors", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			key  []byte
		}{
			{"stream_event", append(bytes.Clone(keys.StreamEvent.Tag()), 0xff)},
			{"consumer_state", append(bytes.Clone(keys.ConsumerState.Tag()), 0xff)},
			{"table_row", append(bytes.Clone(keys.TableRow.Tag()), 0xff)},
			{"index_entry", append(bytes.Clone(keys.IndexEntry.Tag()), 0xff)},
			{"unique_entry", append(bytes.Clone(keys.UniqueEntry.Tag()), 0xff)},
			{"row_id_map", append(bytes.Clone(keys.RowIdMap.Tag()), 0xff)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				bad := []commitlog.FrameEntry{
					mustEncodeEntry(t, shardmap.GlobalID, 1, 1, t0, logentry.TablePut{Key: tc.key, Value: []byte{1}}),
				}
				if _, err := BuildRawTimeline(bad); err == nil {
					t.Fatalf("expected BuildRawTimeline error on corrupt %s key", tc.name)
				}
			})
		}
		pt := TimelinePoint{
			LSN:        1,
			namesAfter: map[QualifiedName]catalog.NameTarget{{Namespace: catalog.PublicID, Name: "items"}: {Kind: catalog.KindTable, ID: items.ID}},
			nsIDs:      map[string]ids.ObjectID{catalog.PublicName: catalog.PublicID},
			descsAfter: map[ids.ObjectID]catalog.Descriptor{items.ID: items},
			kvAfter:    map[string][]byte{string(append(bytes.Clone(keys.TableRow.Tag()), 0xff)): {1}},
		}
		if _, _, err := buildEvalState(pt, true, TimelinePoint{}, false, sqlmodel.DefaultTenantLayout()); err == nil {
			t.Fatal("expected buildEvalState error on corrupt table row key")
		}
	})

	t.Run("buildEvalState resolves external row_cell from kvAfter", func(t *testing.T) {
		tbl := catalog.NewTable(92)
		tbl.Shared = true
		pk, err := tbl.AddColumn("id", types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		bodyCol, err := tbl.AddColumn("body", types.Of(types.Bytes))
		if err != nil {
			t.Fatal(err)
		}
		if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{pk}); err != nil {
			t.Fatal(err)
		}
		rk, err := (codec.Table{TableRef: catalog.TableRef{Def: tbl}}).RowKey([]types.Value{types.Int64Value(1)})
		if err != nil {
			t.Fatal(err)
		}
		payload := bytes.Repeat([]byte("w"), 600)
		mark := rowvalue.Mark{
			EncodedLength: uint64(len(payload)),
			MemorySize:    uint64(types.ValueSlotBytes + len(payload)),
			SHA256:        sha256.Sum256(payload),
		}
		rv := rowvalue.EncodeMarkField(rowvalue.AppendRowIDPrefix(nil, 1), uint32(bodyCol), mark)
		ck, err := rowvalue.CellKey(rk, uint32(bodyCol))
		if err != nil {
			t.Fatal(err)
		}
		pt := TimelinePoint{
			LSN:        1,
			namesAfter: map[QualifiedName]catalog.NameTarget{{Namespace: catalog.PublicID, Name: "docs"}: {Kind: catalog.KindTable, ID: tbl.ID}},
			nsIDs:      map[string]ids.ObjectID{catalog.PublicName: catalog.PublicID},
			descsAfter: map[ids.ObjectID]catalog.Descriptor{tbl.ID: tbl},
			kvAfter: map[string][]byte{
				string(rk): rv,
				string(ck): payload,
			},
		}
		_, st, err := buildEvalState(TimelinePoint{}, false, pt, true, sqlmodel.DefaultTenantLayout())
		if err != nil {
			t.Fatalf("buildEvalState with row_cell: %v", err)
		}
		rows, err := st.Rows(tbl.ID, "")
		wantBody := *history.BytesValue(payload).Bytes
		if err != nil || len(rows) != 1 || rows[0].Values[1].Bytes == nil || *rows[0].Values[1].Bytes != wantBody {
			t.Fatalf("rows = %+v (err=%v), want 1 row with %d-byte body", rows, err, len(payload))
		}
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

func TestEventEntryTimelineDecodingAndDeleteRange(t *testing.T) {
	const evID ids.ObjectID = 77
	tn := keyspace.ForTenant(7, "acme")
	statsKey, err := eventkey.EventTenantStatsKey(evID, tn)
	if err != nil {
		t.Fatal(err)
	}
	bySeqKey, err := eventkey.EventBySeqKey(evID, tn, 1)
	if err != nil {
		t.Fatal(err)
	}
	evSpan := eventkey.EventEntryGroupSpan(evID)

	tl, err := BuildRawTimeline([]commitlog.FrameEntry{
		mustEncodeEntry(t, shardmap.GlobalID, 1, 0, time.Unix(1, 0),
			logentry.TablePut{Key: statsKey, Value: make([]byte, eventkey.EventTenantStatsValueSize)},
		),
		mustEncodeEntry(t, shardmap.GlobalID, 2, 0, time.Unix(2, 0),
			logentry.TablePut{Key: bySeqKey, Value: make([]byte, eventkey.EventBySeqValueSize)},
		),
		mustEncodeEntry(t, shardmap.GlobalID, 3, 0, time.Unix(3, 0),
			logentry.TableDeleteRange{Lower: evSpan.Start, Upper: evSpan.End},
		),
	})
	if err != nil {
		t.Fatalf("BuildTimeline(EventEntry): %v", err)
	}
	pts := tl.ByShard[shardmap.GlobalID]
	if len(pts) != 3 {
		t.Fatalf("len(pts) = %d, want 3", len(pts))
	}
	if pts[0].HasStreamMutation || pts[0].TouchedObjects[evID] {
		t.Fatalf("stats key point = (HasStreamMutation=%v, touched=%v), want (false, false)", pts[0].HasStreamMutation, pts[0].TouchedObjects[evID])
	}
	if !pts[1].HasStreamMutation || !pts[1].TouchedObjects[evID] {
		t.Fatalf("by_seq point = (HasStreamMutation=%v, touched=%v), want (true, true)", pts[1].HasStreamMutation, pts[1].TouchedObjects[evID])
	}
	if !pts[2].HasStreamMutation {
		t.Fatal("EventEntry TableDeleteRange did not set HasStreamMutation")
	}
}

// With no earlier put in the WAL, the range delete removes no key, so only
// the range itself can mark the Stream mutation.
func TestEventEntryDeleteRangeWithoutPutsMarksStreamMutation(t *testing.T) {
	sp := eventkey.EventEntryGroupSpan(77)
	tl, err := BuildRawTimeline([]commitlog.FrameEntry{
		mustEncodeEntry(t, shardmap.GlobalID, 1, 0, time.Unix(1, 0),
			logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End},
		),
	})
	if err != nil {
		t.Fatalf("BuildRawTimeline: %v", err)
	}
	if !tl.ByShard[shardmap.GlobalID][0].HasStreamMutation {
		t.Fatal("EventEntry TableDeleteRange did not set HasStreamMutation")
	}
}
