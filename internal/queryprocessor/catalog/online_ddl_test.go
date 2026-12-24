package catalog

import (
	"errors"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func parseTestJobID(s string) (ids.JobID, error) {
	return ids.ParseJobID(s)
}

func mustJobID(t *testing.T, s string) ids.JobID {
	t.Helper()
	id, err := ids.ParseJobID(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func assertDBReason(t *testing.T, err error, want reasons.Error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Fatalf("err = %v, want reason %s", err, want.Reason())
	}
}

func roundTripTable(t *testing.T, tbl *Table) *Table {
	t.Helper()
	raw, err := EncodeDescriptor(tbl)
	if err != nil {
		t.Fatalf("EncodeDescriptor: %v", err)
	}
	got, err := DecodeDescriptor(tbl.ID, raw)
	if err != nil {
		t.Fatalf("DecodeDescriptor: %v", err)
	}
	out := got.(*Table)
	if !reflect.DeepEqual(out, tbl) {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", out, tbl)
	}
	return out
}

func TestPendingDDLAllVariantsRoundTripAndLifecycle(t *testing.T) {
	jid := mustJobID(t, "01947c00-0000-7000-8000-000000000010")
	tt := types.NominalTarget{ID: 77, Schema: "public", Name: "ws_id", IsTenant: true}

	t.Run("add_index", func(t *testing.T) {
		base := accounts(t, 10)
		started, err := BeginOnlineDDL(base, jid, StartAddIndex{Column: 2, KeyVersion: KeyVersion1})
		if err != nil {
			t.Fatal(err)
		}
		if len(base.PendingDDL) != 0 || len(base.Indexes) != 0 {
			t.Fatal("BeginOnlineDDL mutated input table")
		}
		if _, found := started.IndexOf(2); found {
			t.Fatal("DELETE_ONLY index leaked through IndexOf")
		}
		if kind, _, _ := KeyName(started, IndexKey(started.Indexes[0].ID), -1); kind != "" {
			t.Fatalf("DELETE_ONLY index leaked through KeyName: %q", kind)
		}
		roundTripTable(t, started)

		paused, err := SetPendingDDLPaused(started, jid, true)
		if err != nil {
			t.Fatal(err)
		}
		if !paused.PendingDDL[0].DDLHeader().Paused || paused.PendingDDL[0].DDLHeader().StopSeq != 1 {
			t.Fatalf("paused header = %+v, want Paused=true StopSeq=1", paused.PendingDDL[0].DDLHeader())
		}
		if started.PendingDDL[0].DDLHeader().Paused || started.PendingDDL[0].DDLHeader().StopSeq != 0 {
			t.Fatal("SetPendingDDLPaused mutated input table")
		}
		resumed, err := SetPendingDDLPaused(paused, jid, false)
		if err != nil {
			t.Fatal(err)
		}
		if resumed.PendingDDL[0].DDLHeader().Paused || resumed.PendingDDL[0].DDLHeader().StopSeq != 2 {
			t.Fatalf("resumed header = %+v, want Paused=false StopSeq=2", resumed.PendingDDL[0].DDLHeader())
		}
		pausedAgain, err := SetPendingDDLPaused(resumed, jid, true)
		if err != nil {
			t.Fatal(err)
		}
		if !pausedAgain.PendingDDL[0].DDLHeader().Paused || pausedAgain.PendingDDL[0].DDLHeader().StopSeq != 3 {
			t.Fatalf("pausedAgain header = %+v, want Paused=true StopSeq=3", pausedAgain.PendingDDL[0].DDLHeader())
		}
		roundTripTable(t, pausedAgain)

		if _, _, err := FinalizeOnlineDDL(started, jid, nil, opt.None[types.NominalTarget]()); err == nil {
			t.Fatal("FinalizeOnlineDDL allowed finalizing directly from DELETE_ONLY")
		}
		writeOnly, err := PromoteToWriteOnly(started, jid)
		if err != nil {
			t.Fatal(err)
		}
		if _, found := writeOnly.IndexOf(2); found {
			t.Fatal("WRITE_ONLY index leaked through IndexOf")
		}
		roundTripTable(t, writeOnly)

		aborted, _, err := AbortOnlineDDL(writeOnly, jid, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(aborted.PendingDDL) != 0 || len(aborted.Indexes) != 0 || aborted.MaxIndexID != writeOnly.MaxIndexID {
			t.Fatalf("AbortOnlineDDL = (pending=%d, indexes=%d, max=%d), want (0, 0, %d)", len(aborted.PendingDDL), len(aborted.Indexes), aborted.MaxIndexID, writeOnly.MaxIndexID)
		}

		finalized, _, err := FinalizeOnlineDDL(writeOnly, jid, nil, opt.None[types.NominalTarget]())
		if err != nil {
			t.Fatal(err)
		}
		if len(finalized.PendingDDL) != 0 {
			t.Fatal("FinalizeOnlineDDL left PendingDDL")
		}
		if ix, found := finalized.IndexOf(2); !found || ix.Stage != StagePublic {
			t.Fatalf("IndexOf(2) = (%+v, %v), want public index", ix, found)
		}
		if kind, _, _ := KeyName(finalized, IndexKey(finalized.Indexes[0].ID), -1); kind != KeyTypeIndex {
			t.Fatalf("KeyName = %q, want %q", kind, KeyTypeIndex)
		}
	})

	t.Run("add_unique", func(t *testing.T) {
		base := accounts(t, 11)
		started, err := BeginOnlineDDL(base, jid, StartAddUnique{Name: "u_name", Columns: []ColumnID{2}, KeyVersion: KeyVersion1})
		if err != nil {
			t.Fatal(err)
		}
		uid := started.Uniques[0].ID
		if !started.HasConstraint("u_name") {
			t.Fatal("HasConstraint must include staged unique constraint")
		}
		if _, found := started.UniqueOn([]ColumnID{2}); found {
			t.Fatal("DELETE_ONLY unique leaked through UniqueOn")
		}
		if _, found := started.UniqueByID(uid); found {
			t.Fatal("DELETE_ONLY unique leaked through UniqueByID")
		}
		if kind, _, _ := KeyName(started, UniqueKey(uid), -1); kind != "" {
			t.Fatalf("DELETE_ONLY unique leaked through KeyName: %q", kind)
		}
		roundTripTable(t, started)

		writeOnly, err := PromoteToWriteOnly(started, jid)
		if err != nil {
			t.Fatal(err)
		}
		roundTripTable(t, writeOnly)

		aborted, _, err := AbortOnlineDDL(writeOnly, jid, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(aborted.Uniques) != 0 || aborted.MaxConstraintID != writeOnly.MaxConstraintID {
			t.Fatalf("AbortOnlineDDL lowered MaxConstraintID or kept unique: %+v", aborted)
		}

		finalized, _, err := FinalizeOnlineDDL(writeOnly, jid, nil, opt.None[types.NominalTarget]())
		if err != nil {
			t.Fatal(err)
		}
		if _, found := finalized.UniqueOn([]ColumnID{2}); !found {
			t.Fatal("finalized unique missing from UniqueOn")
		}
		if _, found := finalized.UniqueByID(uid); !found {
			t.Fatal("finalized unique missing from UniqueByID")
		}
		if kind, name, _ := KeyName(finalized, UniqueKey(uid), -1); kind != KeyTypeUnique || name != "u_name" {
			t.Fatalf("KeyName = (%q, %q), want (%q, u_name)", kind, name, KeyTypeUnique)
		}
	})

	t.Run("add_check", func(t *testing.T) {
		base := accounts(t, 12)
		started, err := BeginOnlineDDL(base, jid, StartAddCheck{Name: "ck_bal", Condition: Expression{SQL: "balance >= 0"}})
		if err != nil {
			t.Fatal(err)
		}
		if !started.HasConstraint("ck_bal") {
			t.Fatal("HasConstraint must include staged CHECK constraint")
		}
		if _, err := PromoteToWriteOnly(started, jid); err == nil {
			t.Fatal("PromoteToWriteOnly must reject WRITE_ONLY add_check")
		}
		roundTripTable(t, started)

		aborted, _, err := AbortOnlineDDL(started, jid, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(aborted.Checks) != 0 || aborted.MaxConstraintID != started.MaxConstraintID {
			t.Fatalf("AbortOnlineDDL lowered MaxConstraintID or kept check: %+v", aborted)
		}

		finalized, _, err := FinalizeOnlineDDL(started, jid, nil, opt.None[types.NominalTarget]())
		if err != nil {
			t.Fatal(err)
		}
		if len(finalized.Checks) != 1 || finalized.Checks[0].Stage != StagePublic {
			t.Fatalf("finalized checks = %+v", finalized.Checks)
		}
	})

	t.Run("add_link_and_peers", func(t *testing.T) {
		parent := accounts(t, 20)
		child := accounts(t, 21)
		if _, err := child.AddIndex(2); err != nil {
			t.Fatal(err)
		}
		link := Link{Name: "owner_link", Columns: []ColumnID{2}, TargetTable: parent.ID, TargetSchema: "public", TargetName: "parent", Enforced: true}
		started, err := BeginOnlineDDL(child, jid, StartAddLink{Link: link})
		if err != nil {
			t.Fatal(err)
		}
		lid := started.Links[0].ID
		parentWithIn := parent.Clone()
		parentWithIn.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindTable, Table: child.ID, Link: lid,
			TableName: "public.child", LinkName: "owner_link", Enforced: true, Stage: StageWriteOnly,
		})
		roundTripTable(t, started)
		roundTripTable(t, parentWithIn)

		aborted, peersAfterAbort, err := AbortOnlineDDL(started, jid, []*Table{parentWithIn})
		if err != nil {
			t.Fatal(err)
		}
		if len(aborted.Links) != 0 || aborted.MaxLinkID != started.MaxLinkID {
			t.Fatalf("AbortOnlineDDL lowered MaxLinkID or kept link: %+v", aborted)
		}
		if len(peersAfterAbort) != 1 || len(peersAfterAbort[0].IncomingTableLinks) != 0 {
			t.Fatalf("AbortOnlineDDL peers = %+v, want incoming link removed", peersAfterAbort)
		}
		if len(parentWithIn.IncomingTableLinks) != 1 {
			t.Fatal("AbortOnlineDDL mutated peer input")
		}

		finalized, peersAfterFin, err := FinalizeOnlineDDL(started, jid, []*Table{parentWithIn}, opt.None[types.NominalTarget]())
		if err != nil {
			t.Fatal(err)
		}
		if finalized.Links[0].Stage != StagePublic {
			t.Fatalf("finalized link stage = %s, want PUBLIC", finalized.Links[0].Stage)
		}
		if len(peersAfterFin) != 1 || peersAfterFin[0].IncomingTableLinks[0].Stage != StagePublic {
			t.Fatalf("finalized peer incoming link = %+v, want PUBLIC", peersAfterFin)
		}
	})

	t.Run("set_not_null", func(t *testing.T) {
		base := accounts(t, 13)
		started, err := BeginOnlineDDL(base, jid, StartSetNotNull{Column: 5})
		if err != nil {
			t.Fatal(err)
		}
		roundTripTable(t, started)

		eff, err := WriteColumnType(started, 5, opt.None[types.NominalTarget]())
		if err != nil || eff.Nullable() {
			t.Fatalf("WriteColumnType = (%s, %v), want non-null", eff, err)
		}
		if !started.Columns[4].Type.Nullable() {
			t.Fatal("declared column type changed before finalize")
		}
		aborted, _, err := AbortOnlineDDL(started, jid, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !aborted.Columns[4].Type.Nullable() {
			t.Fatal("AbortOnlineDDL changed column nullability")
		}
		finalized, _, err := FinalizeOnlineDDL(started, jid, nil, opt.None[types.NominalTarget]())
		if err != nil {
			t.Fatal(err)
		}
		if finalized.Columns[4].Type.Nullable() {
			t.Fatal("FinalizeOnlineDDL did not make column non-null")
		}
	})

	t.Run("set_column_tenant_type", func(t *testing.T) {
		base := accounts(t, 14)
		started, err := BeginOnlineDDL(base, jid, StartSetColumnTenantType{Column: 5, TenantTypeID: ids.TenantTypeID(tt.ID)})
		if err != nil {
			t.Fatal(err)
		}
		roundTripTable(t, started)

		if _, err := WriteColumnType(started, 5, opt.None[types.NominalTarget]()); err == nil {
			t.Fatal("WriteColumnType must fail without matching NominalTarget")
		}
		wrong := tt
		wrong.ID = 999
		if _, err := WriteColumnType(started, 5, opt.Some(wrong)); err == nil {
			t.Fatal("WriteColumnType must fail with mismatched NominalTarget")
		}
		eff, err := WriteColumnType(started, 5, opt.Some(tt))
		if err != nil {
			t.Fatal(err)
		}
		if !eff.Nullable() || eff.Kind() != types.Nominal || eff.NominalTarget() != tt {
			t.Fatalf("WriteColumnType = %s, want Nullable(public.ws_id)", eff)
		}

		aborted, _, err := AbortOnlineDDL(started, jid, nil)
		if err != nil {
			t.Fatal(err)
		}
		if aborted.Columns[4].Type.Kind() != types.String {
			t.Fatalf("AbortOnlineDDL changed type to %s", aborted.Columns[4].Type)
		}

		if _, _, err := FinalizeOnlineDDL(started, jid, nil, opt.None[types.NominalTarget]()); err == nil {
			t.Fatal("FinalizeOnlineDDL must reject missing tenant target")
		}
		finalized, _, err := FinalizeOnlineDDL(started, jid, nil, opt.Some(tt))
		if err != nil {
			t.Fatal(err)
		}
		gotType := finalized.Columns[4].Type
		if !gotType.Nullable() || gotType.Kind() != types.Nominal || gotType.NominalTarget() != tt {
			t.Fatalf("finalized column type = %s, want Nullable(public.ws_id)", gotType)
		}
	})

	t.Run("backfill_column_and_definition_limit", func(t *testing.T) {
		base := accounts(t, 15)
		col := Column{Name: "tag", Type: stringType, Default: &Expression{SQL: "'x'"}}
		started, err := BeginOnlineDDL(base, jid, StartBackfillColumn{Column: col})
		if err != nil {
			t.Fatal(err)
		}
		roundTripTable(t, started)

		writeOnly, err := PromoteToWriteOnly(started, jid)
		if err != nil {
			t.Fatal(err)
		}
		roundTripTable(t, writeOnly)

		aborted, _, err := AbortOnlineDDL(writeOnly, jid, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(aborted.Columns) != len(base.Columns) || aborted.MaxColumnID != writeOnly.MaxColumnID {
			t.Fatalf("AbortOnlineDDL lowered MaxColumnID or kept column: %+v", aborted)
		}

		finalized, _, err := FinalizeOnlineDDL(writeOnly, jid, nil, opt.None[types.NominalTarget]())
		if err != nil {
			t.Fatal(err)
		}
		if finalized.Columns[len(finalized.Columns)-1].Stage != StagePublic {
			t.Fatal("finalized backfilled column not PUBLIC")
		}

		// Definition column limit counts non-public staged columns too.
		full := NewTable(16)
		for range ColumnsMax {
			if _, err := full.AddColumn("c"+string(rune('a')), int64Type); err == nil {
				break
			}
		}
		full = typed(t, 16)
		for len(full.Columns) < ColumnsMax {
			full.MaxColumnID++
			full.Columns = append(full.Columns, Column{ID: full.MaxColumnID, Name: "col", Type: int64Type})
		}
		full.MaxColumnID++
		full.Columns = append(full.Columns, Column{ID: full.MaxColumnID, Name: "pending_col", Type: int64Type, Stage: StageDeleteOnly, Default: &Expression{SQL: "1"}})
		if err := CheckDefinition(full, dberr.Ident{}, nil); err == nil {
			t.Fatal("CheckDefinition ignored non-public staged column when checking ColumnsMax")
		}
	})

	t.Run("rebuild_index", func(t *testing.T) {
		base := accounts(t, 17)
		oldID, err := base.AddIndex(2)
		if err != nil {
			t.Fatal(err)
		}
		started, err := BeginOnlineDDL(base, jid, StartRebuildKey{Target: RebuildIndexTarget{IndexID: oldID}, KeyVersion: KeyVersion1})
		if err != nil {
			t.Fatal(err)
		}
		if len(started.Indexes) != 2 {
			t.Fatalf("len(Indexes) = %d, want 2 (public + shadow)", len(started.Indexes))
		}
		shadowID := started.Indexes[1].ID
		if ix, found := started.IndexOf(2); !found || ix.ID != oldID {
			t.Fatalf("IndexOf(2) = (%+v, %v), want old public index %d", ix, found, oldID)
		}
		roundTripTable(t, started)

		writeOnly, err := PromoteToWriteOnly(started, jid)
		if err != nil {
			t.Fatal(err)
		}
		roundTripTable(t, writeOnly)

		aborted, _, err := AbortOnlineDDL(writeOnly, jid, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(aborted.Indexes) != 1 || aborted.Indexes[0].ID != oldID || aborted.MaxIndexID != writeOnly.MaxIndexID {
			t.Fatalf("AbortOnlineDDL = %+v, want old index %d kept and MaxIndexID %d", aborted.Indexes, oldID, writeOnly.MaxIndexID)
		}

		finalized, _, err := FinalizeOnlineDDL(writeOnly, jid, nil, opt.None[types.NominalTarget]())
		if err != nil {
			t.Fatal(err)
		}
		if len(finalized.Indexes) != 1 || finalized.Indexes[0].ID != shadowID || finalized.Indexes[0].Stage != StagePublic {
			t.Fatalf("finalized indexes = %+v, want public shadow index %d", finalized.Indexes, shadowID)
		}
	})

	t.Run("rebuild_unique_repoints_peers_and_self", func(t *testing.T) {
		parent := accounts(t, 30)
		oldUID, err := parent.AddUnique("u_owner", []ColumnID{2})
		if err != nil {
			t.Fatal(err)
		}
		selfLID, err := parent.AddLink(Link{
			Name: "self_owner", Columns: []ColumnID{2}, TargetTable: parent.ID,
			TargetSchema: "public", TargetName: "parent", Enforced: true, TargetUnique: oldUID,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := parent.AddIndex(2); err != nil {
			t.Fatal(err)
		}
		parent.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindTable, Table: parent.ID, Link: selfLID,
			TableName: "public.parent", LinkName: "self_owner", Enforced: true, TargetUnique: oldUID,
		})
		child := accounts(t, 31)
		if _, err := child.AddIndex(2); err != nil {
			t.Fatal(err)
		}
		childLID, err := child.AddLink(Link{
			Name: "p_owner", Columns: []ColumnID{2}, TargetTable: parent.ID,
			TargetSchema: "public", TargetName: "parent", Enforced: true, TargetUnique: oldUID,
		})
		if err != nil {
			t.Fatal(err)
		}
		parent.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindTable, Table: child.ID, Link: childLID,
			TableName: "public.child", LinkName: "p_owner", Enforced: true, TargetUnique: oldUID,
		})
		untouched := accounts(t, 32)

		started, err := BeginOnlineDDL(parent, jid, StartRebuildKey{Target: RebuildUniqueTarget{ConstraintID: oldUID}, KeyVersion: KeyVersion1})
		if err != nil {
			t.Fatal(err)
		}
		shadowUID := started.Uniques[1].ID
		roundTripTable(t, started)

		writeOnly, err := PromoteToWriteOnly(started, jid)
		if err != nil {
			t.Fatal(err)
		}
		aborted, _, err := AbortOnlineDDL(writeOnly, jid, []*Table{child, untouched})
		if err != nil {
			t.Fatal(err)
		}
		if len(aborted.Uniques) != 1 || aborted.Uniques[0].ID != oldUID || aborted.MaxConstraintID != writeOnly.MaxConstraintID {
			t.Fatalf("AbortOnlineDDL = %+v, want old unique %d and MaxConstraintID %d", aborted.Uniques, oldUID, writeOnly.MaxConstraintID)
		}

		finalized, updatedPeers, err := FinalizeOnlineDDL(writeOnly, jid, []*Table{child, untouched}, opt.None[types.NominalTarget]())
		if err != nil {
			t.Fatal(err)
		}
		if len(finalized.Uniques) != 1 || finalized.Uniques[0].ID != shadowUID || finalized.Uniques[0].Stage != StagePublic {
			t.Fatalf("finalized uniques = %+v, want public shadow %d", finalized.Uniques, shadowUID)
		}
		if finalized.Links[0].TargetUnique != shadowUID {
			t.Fatalf("self link TargetUnique = %d, want %d", finalized.Links[0].TargetUnique, shadowUID)
		}
		for _, in := range finalized.IncomingTableLinks {
			if in.TargetUnique != shadowUID {
				t.Fatalf("incoming link %s TargetUnique = %d, want %d", in.LinkName, in.TargetUnique, shadowUID)
			}
		}
		if len(updatedPeers) != 1 || updatedPeers[0].ID != child.ID || updatedPeers[0].Links[0].TargetUnique != shadowUID {
			t.Fatalf("updatedPeers = %+v, want child link re-pointed to %d", updatedPeers, shadowUID)
		}
		if child.Links[0].TargetUnique != oldUID {
			t.Fatal("FinalizeOnlineDDL mutated peer input")
		}
		dropped, err := DroppedSpans(writeOnly, finalized)
		if err != nil {
			t.Fatal(err)
		}
		if len(dropped) != 1 {
			t.Fatalf("DroppedSpans after rebuild finalize = %d spans, want 1 (old unique)", len(dropped))
		}
	})
}

func TestBeginOnlineDDLRejectsWriteOnlyIncomingLinkConflicts(t *testing.T) {
	jid := mustJobID(t, "01947c00-0000-7000-8000-000000000020")
	parent := accounts(t, 40)
	uid, err := parent.AddUnique("u_owner", []ColumnID{2})
	if err != nil {
		t.Fatal(err)
	}
	parent.AddIncomingTableLink(IncomingTableLink{
		ChildKind: KindTable, Table: 41, Link: 1,
		TableName: "public.child", LinkName: "to_pk", Enforced: true, TargetUnique: 0, Stage: StageWriteOnly,
	})
	parent.AddIncomingTableLink(IncomingTableLink{
		ChildKind: KindTable, Table: 42, Link: 1,
		TableName: "public.child2", LinkName: "to_u", Enforced: true, TargetUnique: uid, Stage: StageWriteOnly,
	})

	_, err = BeginOnlineDDL(parent, jid, StartRebuildKey{Target: RebuildUniqueTarget{ConstraintID: uid}, KeyVersion: KeyVersion1})
	assertDBReason(t, err, reasons.JobInProgress)

	_, err = BeginOnlineDDL(parent, jid, StartSetColumnTenantType{Column: 2, TenantTypeID: 99})
	assertDBReason(t, err, reasons.JobInProgress)

	_, err = BeginOnlineDDL(parent, jid, StartSetColumnTenantType{Column: 1, TenantTypeID: 99})
	assertDBReason(t, err, reasons.JobInProgress)

	// Reject a second concurrent PendingDDL on the same table.
	clean := accounts(t, 43)
	withJob, err := BeginOnlineDDL(clean, jid, StartAddIndex{Column: 2, KeyVersion: KeyVersion1})
	if err != nil {
		t.Fatal(err)
	}
	jid2 := mustJobID(t, "01947c00-0000-7000-8000-000000000021")
	_, err = BeginOnlineDDL(withJob, jid2, StartAddCheck{Name: "ck", Condition: Expression{SQL: "balance > 0"}})
	assertDBReason(t, err, reasons.JobInProgress)
}

func TestPendingDDLDecodeRejectsInvalidWireShapes(t *testing.T) {
	jid := mustJobID(t, "01947c00-0000-7000-8000-000000000030")
	jb := jid.Bytes()
	baseMsg := func(t *testing.T) *internalv1.TableDescriptor {
		t.Helper()
		tm, err := tableMessage(accounts(t, 50))
		if err != nil {
			t.Fatal(err)
		}
		return tm
	}
	cases := map[string]func(*internalv1.TableDescriptor){
		"zero job_id": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: make([]byte, ids.JobIDSize),
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
				Op:    &internalv1.PendingDdl_SetNotNull{SetNotNull: &internalv1.PendingSetNotNull{ColumnId: 5}},
			}}
		},
		"short job_id": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:8],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
				Op:    &internalv1.PendingDdl_SetNotNull{SetNotNull: &internalv1.PendingSetNotNull{ColumnId: 5}},
			}}
		},
		"unspecified pending stage": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_UNSPECIFIED,
				Op:    &internalv1.PendingDdl_SetNotNull{SetNotNull: &internalv1.PendingSetNotNull{ColumnId: 5}},
			}}
		},
		"public pending stage": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_PUBLIC,
				Op:    &internalv1.PendingDdl_SetNotNull{SetNotNull: &internalv1.PendingSetNotNull{ColumnId: 5}},
			}}
		},
		"absent pending stage": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_ABSENT,
				Op:    &internalv1.PendingDdl_SetNotNull{SetNotNull: &internalv1.PendingSetNotNull{ColumnId: 5}},
			}}
		},
		"absent column stage": func(tm *internalv1.TableDescriptor) {
			tm.Columns[1].Stage = internalv1.SchemaStage_SCHEMA_STAGE_ABSENT
		},
		"unknown column stage": func(tm *internalv1.TableDescriptor) {
			tm.Columns[1].Stage = 99
		},
		"missing op oneof": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
			}}
		},
		"nil op payload": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
				Op:    &internalv1.PendingDdl_SetNotNull{},
			}}
		},
		"missing rebuild target": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY,
				Op:    &internalv1.PendingDdl_RebuildKey{RebuildKey: &internalv1.PendingRebuildKey{KeyVersion: uint32(KeyVersion1)}},
			}}
		},
		"delete_only set_not_null": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY,
				Op:    &internalv1.PendingDdl_SetNotNull{SetNotNull: &internalv1.PendingSetNotNull{ColumnId: 5}},
			}}
		},
		"mismatched stage between pending and index": func(tm *internalv1.TableDescriptor) {
			tm.MaxIndexId = 1
			tm.Indexes = []*internalv1.IndexDescriptor{{IndexId: 1, ColumnId: 2, KeyVersion: 1, IsExplicit: true, Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY}}
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY,
				Op:    &internalv1.PendingDdl_AddIndex{AddIndex: &internalv1.PendingAddIndex{IndexId: 1}},
			}}
		},
		"orphan non-public index": func(tm *internalv1.TableDescriptor) {
			tm.MaxIndexId = 1
			tm.Indexes = []*internalv1.IndexDescriptor{{IndexId: 1, ColumnId: 2, KeyVersion: 1, IsExplicit: true, Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY}}
		},
		"orphan non-public column": func(tm *internalv1.TableDescriptor) {
			tm.Columns[4].Stage = internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY
		},
		"set_not_null on non-nullable column": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
				Op:    &internalv1.PendingDdl_SetNotNull{SetNotNull: &internalv1.PendingSetNotNull{ColumnId: 2}},
			}}
		},
		"set_column_tenant_type on non-string column": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
				Op:    &internalv1.PendingDdl_SetColumnTenantType{SetColumnTenantType: &internalv1.PendingSetColumnTenantType{ColumnId: 3, TenantTypeId: 9}},
			}}
		},
		"set_column_tenant_type with zero tenant_type_id": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
				Op:    &internalv1.PendingDdl_SetColumnTenantType{SetColumnTenantType: &internalv1.PendingSetColumnTenantType{ColumnId: 5}},
			}}
		},
		"non-public incoming link not enforced": func(tm *internalv1.TableDescriptor) {
			tm.IncomingTableLinks = []*internalv1.IncomingTableLink{{
				ChildKind: internalv1.ObjectKind_OBJECT_KIND_TABLE, TableId: 99, LinkId: 1,
				TableName: "public.c", LinkName: "l", Enforced: false, Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
			}}
		},
		"duplicate job_id": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{
				{
					JobId: jb[:],
					Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
					Op:    &internalv1.PendingDdl_SetNotNull{SetNotNull: &internalv1.PendingSetNotNull{ColumnId: 5}},
				},
				{
					JobId: jb[:],
					Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
					Op:    &internalv1.PendingDdl_SetColumnTenantType{SetColumnTenantType: &internalv1.PendingSetColumnTenantType{ColumnId: 2, TenantTypeId: 7}},
				},
			}
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			tm := baseMsg(t)
			mutate(tm)
			raw := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: tm}})
			if got, err := DecodeDescriptor(50, raw); err == nil {
				t.Fatalf("DecodeDescriptor succeeded: %+v", got)
			}
		})
	}

	// Non-public column on a Stream descriptor is rejected.
	st := NewStream(51)
	if _, err := st.Schema.AddColumn("c", typestest.Nullable(int64Type)); err != nil {
		t.Fatal(err)
	}
	st.Schema.Columns[0].Stage = StageWriteOnly
	if _, err := EncodeDescriptor(st); err == nil {
		t.Fatal("EncodeDescriptor accepted non-public column on Stream")
	}
}
