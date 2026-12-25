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
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func mustEncodeEntry(t *testing.T, lsn logentry.LSN, catVer logentry.LSN, lt time.Time, muts ...logentry.Mutation) commitlog.FrameEntry {
	t.Helper()
	b, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime:     lt,
		CatalogVersion: catVer,
		Mutations:      muts,
	})
	if err != nil {
		t.Fatal(err)
	}
	return commitlog.FrameEntry{ShardID: shardmap.GlobalID, LSN: lsn, Data: b}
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

func TestRawTimelineRetainsCatSyncAndIgnoresNonResultKinds(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	tblID := ids.ObjectID(42)
	tbl := &catalog.Table{ID: tblID, KeyVersion: catalog.KeyVersion1, MaxColumnID: 1, MaxConstraintID: 1, Columns: []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}}, PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}}}
	descRaw, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	nameRaw, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: tblID})
	if err != nil {
		t.Fatal(err)
	}
	statKey := append(bytes.Clone(keys.StatementStats.Tag()), "s1"...)
	tenantStatKey := append(bytes.Clone(keys.TenantStats.Tag()), "t1"...)
	compKey := append(bytes.Clone(keys.CompletedEvent.Tag()), "c1"...)
	jobProgKey := append(bytes.Clone(keys.JobProgress.Tag()), "j1"...)
	rowKey, err := tablekey.TableRowKey(tblID, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatal(err)
	}

	frames := []commitlog.FrameEntry{
		mustEncodeEntry(t, 1, 1, t0,
			logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: descRaw},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "items"), Value: nameRaw},
		),
		mustEncodeEntry(t, 2, 1, t0.Add(time.Second),
			logentry.TablePut{Key: statKey, Value: []byte{1}},
			logentry.TablePut{Key: tenantStatKey, Value: []byte{2}},
			logentry.TablePut{Key: compKey, Value: []byte{3}},
			logentry.TablePut{Key: jobProgKey, Value: []byte{4}},
		),
		mustEncodeEntry(t, 3, 1, t0.Add(2*time.Second),
			logentry.TablePut{Key: rowKey, Value: []byte("v1")},
		),
	}
	tl, err := BuildRawTimeline(frames, 1)
	if err != nil {
		t.Fatal(err)
	}
	pts := tl.ByShard[shardmap.GlobalID]
	if len(pts) != 3 {
		t.Fatalf("len(pts) = %d, want 3 (raw frames must not drop catsync)", len(pts))
	}
	if !pts[0].CatalogChanged || !pts[0].TouchedNames["items"] || !pts[0].TouchedObjects[tblID] {
		t.Fatalf("pt[0] missed catalog/name tracking: %+v", pts[0])
	}
	if !pts[1].NonResultOnly || pts[1].TouchMatchesRefs([]string{"items"}, collectKnownNameIDs(tl)) {
		t.Fatalf("pt[1] (0x07/0x25/0x26/0x27) must be NonResultOnly: %+v", pts[1])
	}
	if pts[2].NonResultOnly || !pts[2].TouchMatchesRefs([]string{"items"}, collectKnownNameIDs(tl)) {
		t.Fatalf("pt[2] row write must match items: %+v", pts[2])
	}
}

func TestEventPageStreamDLQUnnestPaginationAndNotRunForm(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	streamID := ids.ObjectID(50)
	consID := ids.ObjectID(60)
	tn := keyspace.ForTenant(1, "t0")
	ev1 := [16]byte{1}
	ev2 := [16]byte{2}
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
	dlq1, err := consumerkey.ConsumerDLQKey(consID, tn, vis1, ev1)
	if err != nil {
		t.Fatal(err)
	}

	frames := []commitlog.FrameEntry{
		mustEncodeEntry(t, 1, 1, t0,
			logentry.TablePut{Key: k1, Value: streamkey.EncodeStreamEventIDValue(ev1)},
			logentry.TablePut{Key: k2, Value: streamkey.EncodeStreamEventIDValue(ev2)},
			logentry.TablePut{Key: dlq1, Value: []byte{1}},
		),
		// max_age expiry deletes ev1 and dlq1.
		mustEncodeEntry(t, 2, 1, t0.Add(10*time.Second),
			logentry.TableDelete{Key: k1},
			logentry.TableDelete{Key: dlq1},
		),
	}
	tl, err := BuildRawTimeline(frames, 1)
	if err != nil {
		t.Fatal(err)
	}
	pt1, _ := tl.PointAt(shardmap.GlobalID, 1)
	if got := pt1.VisibleStreamEvents(streamID, tn, vis1); len(got) != 1 || got[0].EventID != ev1 {
		t.Fatalf("at vis1 got %+v, want [ev1]", got)
	}
	// Timed promotion reveals ev2 at vis2.
	if got := pt1.VisibleStreamEvents(streamID, tn, vis2); len(got) != 2 {
		t.Fatalf("at vis2 got %+v, want [ev1, ev2]", got)
	}
	if got := pt1.DeadLetterEvents(consID, tn); len(got) != 1 || got[0].EventID != ev1 {
		t.Fatalf("pt1 DLQ got %+v, want [ev1]", got)
	}
	// After max_age expiry at LSN 2, ev1 and dlq1 are gone.
	pt2, _ := tl.PointAt(shardmap.GlobalID, 2)
	if got := pt2.VisibleStreamEvents(streamID, tn, vis2); len(got) != 1 || got[0].EventID != ev2 {
		t.Fatalf("pt2 visible after max_age got %+v, want [ev2]", got)
	}
	if got := pt2.DeadLetterEvents(consID, tn); len(got) != 0 {
		t.Fatalf("pt2 DLQ after max_age got %+v, want empty", got)
	}

	// Unnest 2-item FROM <base>, unnest(...) + page_size/page_token.
	base := []map[string]history.Value{
		{"id": history.Int64Value(1), "tags": history.ArrayValue(history.StringValue("a"), history.StringValue("b"))},
		{"id": history.Int64Value(2), "tags": history.ArrayValue(history.StringValue("c"))},
	}
	flat, err := UnnestRows(base, "id", "tags", "tag")
	if err != nil {
		t.Fatal(err)
	}
	if len(flat) != 3 {
		t.Fatalf("UnnestRows len = %d, want 3", len(flat))
	}
	p1, tok, err := PageWindow(flat, 2, "")
	if err != nil || len(p1) != 2 || tok != "2" {
		t.Fatalf("PageWindow(0) = (%d, %q, %v), want (2, \"2\", nil)", len(p1), tok, err)
	}
	p2, tok2, err := PageWindow(flat, 2, tok)
	if err != nil || len(p2) != 1 || tok2 != "" {
		t.Fatalf("PageWindow(2) = (%d, %q, %v), want (1, \"\", nil)", len(p2), tok2, err)
	}

	// sqlmodel NotRunForm must fail explicitly, never pass silently.
	cat := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	st := sqlmodel.NewState(cat)
	if _, err := EvalModelQuery(cat, st, "", sqlmodel.DefaultTenantLayout(), "SELECT length('a', 'b')", nil, 0, ""); err == nil || !strings.Contains(err.Error(), "unmodeled") {
		t.Fatalf("expected explicit error for NotRunForm/unmodeled query, got %v", err)
	}
}

func TestCheckAllInvariantsCleanTruncatedAndViolated(t *testing.T) {
	t0 := time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)
	tblID := ids.ObjectID(7)
	tbl := &catalog.Table{ID: tblID, KeyVersion: catalog.KeyVersion1, MaxColumnID: 1, MaxConstraintID: 1, Columns: []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}}, PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}}}
	descRaw, _ := catalog.EncodeDescriptor(tbl)
	nameRaw, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: tblID})
	rowKey, err := tablekey.TableRowKey(tblID, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatal(err)
	}

	frames := []commitlog.FrameEntry{
		mustEncodeEntry(t, 1, 1, t0,
			logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: descRaw},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "items"), Value: nameRaw},
		),
		mustEncodeEntry(t, 2, 1, t0.Add(time.Second), logentry.TablePut{Key: rowKey, Value: []byte("temp")}),
		mustEncodeEntry(t, 3, 1, t0.Add(2*time.Second), logentry.TableDelete{Key: rowKey}),
	}
	wm1 := testWM(t, 1, opt.Some[logentry.LSN](1), 1, 1)
	wm3 := testWM(t, 3, opt.Some[logentry.LSN](3), 1, 1)

	hasInv := func(f *checkcore.Findings, inv string) bool {
		for _, v := range f.Violations() {
			if v.Invariant == inv {
				return true
			}
		}
		return false
	}

	// Clean run including truncated crash prefix (no WatchEndRecord) and concurrent snapshot age > 0.
	fClean := checkcore.NewFindings(nil, nil)
	if err := Check(Input{
		RawFrames: frames,
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 1, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1), SentAt: t0}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 1, FrameSeq: 0, State: history.WatchFrameChanged, Watermark: opt.Some(wm3), ObservedAt: t0.Add(3 * time.Second)}},
			{Seq: 2, PrefixMark: 3, Kind: history.WatermarkReadRecord{ReadID: 10, Method: history.MethodQuery, Protocol: history.WatchProtocolHTTPJSON, SourceWatchID: opt.Some(1), SQL: "SELECT id FROM items", MinWatermark: opt.Some(wm3), SentAt: t0.Add(4 * time.Second)}},
			{Seq: 3, PrefixMark: 4, Kind: history.WatermarkReadEndRecord{ReadID: 10, Outcome: history.OK}},
		},
		CausalStates:     []CausalReadState{{ReadID: 10, ShardID: shardmap.GlobalID, ObservedLSN: 3, ObservedRefLSN: opt.Some[logentry.LSN](3), ObservedCatVer: 1, ObservedEpoch: 1}},
		KillEvents:       []KillEvent{{TargetWatchID: 1, CallerIsUnboundAdmin: false, Outcome: history.Fail, Code: opt.Some("permission_denied")}},
		SnapshotEvidence: []SnapshotObservation{{WatchID: 1, ConcurrentLongReadActive: true, ObservedOldestAge: 2 * time.Minute, MaxAllowedIdleAge: 5 * time.Second}},
		Findings:         fClean,
	}); err != nil {
		t.Fatal(err)
	}
	if len(fClean.Violations()) != 0 {
		t.Fatalf("clean Check violations = %+v", fClean.Violations())
	}

	// WT-1 violation (stale LSN, RefLSN, CatalogVersion, ShardMapEpoch).
	f1 := checkcore.NewFindings(nil, nil)
	_ = Check(Input{
		RawFrames: frames,
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatermarkReadRecord{ReadID: 1, Method: history.MethodQuery, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", MinWatermark: opt.Some(wm3)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatermarkReadEndRecord{ReadID: 1, Outcome: history.OK}},
		},
		CausalStates: []CausalReadState{{ReadID: 1, ShardID: shardmap.GlobalID, ObservedLSN: 1, ObservedRefLSN: opt.Some[logentry.LSN](1), ObservedCatVer: 0, ObservedEpoch: 1}},
		Findings:     f1,
	})
	if !hasInv(f1, "WT-1") {
		t.Fatalf("expected WT-1 violation, got %+v", f1.Violations())
	}

	// WT-2 violations: transient change-then-revert missed across gap + unapplied pending leak.
	f2 := checkcore.NewFindings(nil, nil)
	_ = Check(Input{
		RawFrames: frames,
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 2, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 2, FrameSeq: 0, State: history.WatchFrameWatching, Watermark: opt.Some(wm3)}},
			{Seq: 2, PrefixMark: 3, Kind: history.WatchInvokeRecord{WatchID: 3, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
			{Seq: 3, PrefixMark: 4, Kind: history.WatchFrameRecord{WatchID: 3, FrameSeq: 0, State: history.WatchFrameChanged, Watermark: opt.Some(wm1)}},
		},
		UnappliedPending: true,
		Findings:         f2,
	})
	if len(f2.Violations()) < 2 || !hasInv(f2, "WT-2") {
		t.Fatalf("expected >= 2 WT-2 violations, got %+v", f2.Violations())
	}

	// WT-3 violation: WATCHING emitted across evicted history trim window.
	f3 := checkcore.NewFindings(nil, nil)
	_ = Check(Input{
		RawFrames: frames,
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 4, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 4, FrameSeq: 0, State: history.WatchFrameWatching, Watermark: opt.Some(wm3)}},
		},
		HistoryTrims: []HistoryTrimWindow{{ShardID: shardmap.GlobalID, FromLSN: 1, ToLSN: 3}},
		Findings:     f3,
	})
	if !hasInv(f3, "WT-3") {
		t.Fatalf("expected WT-3 violation, got %+v", f3.Violations())
	}

	// WT-4 violations: CHANGED delivered after REVOKE + non-admin KILL WATCH succeeded.
	f4 := checkcore.NewFindings(nil, nil)
	_ = Check(Input{
		RawFrames: frames,
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 5, Protocol: history.WatchProtocolGRPC, SQL: "SELECT id FROM items", AfterWatermark: opt.Some(wm1)}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 5, FrameSeq: 0, State: history.WatchFrameChanged, Watermark: opt.Some(wm3), ObservedAt: t0.Add(5 * time.Second)}},
			{Seq: 2, PrefixMark: 3, Kind: history.WatchEndRecord{WatchID: 5, Outcome: history.OK}},
		},
		AuthEvents: []AuthEvent{{WatchID: 5, At: t0.Add(4 * time.Second), Reason: "PERMISSION_DENIED"}},
		KillEvents: []KillEvent{{TargetWatchID: 5, CallerIsUnboundAdmin: false, Outcome: history.OK}},
		Findings:   f4,
	})
	if !hasInv(f4, "WT-4") || len(f4.Violations()) < 2 {
		t.Fatalf("expected >= 2 WT-4 violations, got %+v", f4.Violations())
	}

	// TN-4 violation: Watch left open past post-fence operation after FENCE TENANT.
	tnRef := history.TenantRef{Type: "public.tk_string", ID: "t0"}
	fTN := checkcore.NewFindings(nil, nil)
	_ = Check(Input{
		RawFrames: frames,
		WatchRecords: []history.WatchRecord{
			{Seq: 0, PrefixMark: 1, Kind: history.WatchInvokeRecord{WatchID: 6, Protocol: history.WatchProtocolGRPC, Tenant: opt.Some(tnRef), SQL: "SELECT id FROM items"}},
			{Seq: 1, PrefixMark: 2, Kind: history.WatchFrameRecord{WatchID: 6, FrameSeq: 0, State: history.WatchFrameChanged, ObservedAt: t0.Add(5 * time.Second)}},
		},
		FenceEvents: []FenceEvent{{Tenant: tnRef, ShardID: shardmap.GlobalID, LSN: 3, FenceTokenRef: opt.Some("fence-new"), At: t0.Add(4 * time.Second), PostFenceAt: opt.Some(t0.Add(6 * time.Second))}},
		Findings:    fTN,
	})
	if !hasInv(fTN, "TN-4") {
		t.Fatalf("expected TN-4 violation, got %+v", fTN.Violations())
	}

	// WT-5 violation: Phase 1 snapshot pinned in idle Phase 2.
	f5 := checkcore.NewFindings(nil, nil)
	_ = Check(Input{
		SnapshotEvidence: []SnapshotObservation{{WatchID: 7, OLTPCommittedAfterWatching: true, ObservedOldestAge: 60 * time.Second, MaxAllowedIdleAge: 5 * time.Second}},
		Findings:         f5,
	})
	if !hasInv(f5, "WT-5") {
		t.Fatalf("expected WT-5 violation, got %+v", f5.Violations())
	}
}
