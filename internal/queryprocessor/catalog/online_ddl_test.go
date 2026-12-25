package catalog

import (
	"errors"
	"math"
	"reflect"
	"strings"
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
		if name, cols := KeyNameIdent(started, IndexKey(started.Indexes[0].ID), -1); name.String() != "" || len(cols) != 0 {
			t.Fatalf("DELETE_ONLY index leaked through KeyNameIdent: (%q, %v)", name, cols)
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

		exhausted := started.Clone()
		exhausted.PendingDDL[0] = PendingAddIndex{
			Header:  PendingDDLHeader{JobID: jid, Stage: StageDeleteOnly, StopSeq: math.MaxUint64},
			IndexID: started.Indexes[0].ID,
		}
		if _, err := SetPendingDDLPaused(exhausted, jid, true); err == nil {
			t.Fatal("SetPendingDDLPaused allowed StopSeq overflow past MaxUint64")
		}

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
		if name, cols := KeyNameIdent(finalized, IndexKey(finalized.Indexes[0].ID), -1); name.String() != "owner" || len(cols) != 1 || cols[0].String() != "owner" {
			t.Fatalf("KeyNameIdent = (%q, %v), want (owner, [owner])", name, cols)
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
		if name, cols := KeyNameIdent(started, UniqueKey(uid), -1); name.String() != "" || len(cols) != 0 {
			t.Fatalf("DELETE_ONLY unique leaked through KeyNameIdent: (%q, %v)", name, cols)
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
		if name, cols := KeyNameIdent(finalized, UniqueKey(uid), -1); name.String() != "u_name" || len(cols) != 1 || cols[0].String() != "owner" {
			t.Fatalf("KeyNameIdent = (%q, %v), want (u_name, [owner])", name, cols)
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

		aborted, peersAfterAbort, err := AbortOnlineDDL(started, jid, []Descriptor{parentWithIn})
		if err != nil {
			t.Fatal(err)
		}
		if len(aborted.Links) != 0 || aborted.MaxLinkID != started.MaxLinkID {
			t.Fatalf("AbortOnlineDDL lowered MaxLinkID or kept link: %+v", aborted)
		}
		if len(peersAfterAbort) != 1 || len(peersAfterAbort[0].(*Table).IncomingTableLinks) != 0 {
			t.Fatalf("AbortOnlineDDL peers = %+v, want incoming link removed", peersAfterAbort)
		}
		if len(parentWithIn.IncomingTableLinks) != 1 {
			t.Fatal("AbortOnlineDDL mutated peer input")
		}

		finalized, peersAfterFin, err := FinalizeOnlineDDL(started, jid, []Descriptor{parentWithIn}, opt.None[types.NominalTarget]())
		if err != nil {
			t.Fatal(err)
		}
		if finalized.Links[0].Stage != StagePublic {
			t.Fatalf("finalized link stage = %s, want PUBLIC", finalized.Links[0].Stage)
		}
		if len(peersAfterFin) != 1 || peersAfterFin[0].(*Table).IncomingTableLinks[0].Stage != StagePublic {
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
		started, err := BeginOnlineDDL(base, jid, StartSetColumnTenantType{Column: 5, TenantTypeID: ids.TenantTypeID(tt.ID), Schema: tt.Schema, Name: tt.Name})
		if err != nil {
			t.Fatal(err)
		}
		roundTripTable(t, started)

		if _, err := WriteColumnType(started, 5, opt.None[types.NominalTarget]()); err != nil {
			t.Fatalf("WriteColumnType with self-contained target = %v, want nil", err)
		}
		wrong := tt
		wrong.ID = 999
		if _, err := WriteColumnType(started, 5, opt.Some(wrong)); err == nil {
			t.Fatal("WriteColumnType must fail with mismatched NominalTarget")
		}
		wrongName := tt
		wrongName.Name = "other"
		if _, err := WriteColumnType(started, 5, opt.Some(wrongName)); err == nil {
			t.Fatal("WriteColumnType must fail with mismatched NominalTarget name")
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

		if _, _, err := FinalizeOnlineDDL(started, jid, nil, opt.None[types.NominalTarget]()); err != nil {
			t.Fatalf("FinalizeOnlineDDL with self-contained target = %v, want nil", err)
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

	t.Run("set_column_tenant_type_nullability_changes", func(t *testing.T) {
		base := accounts(t, 141)
		forbid, err := BeginOnlineDDL(base, jid, StartSetColumnTenantType{
			Column: 5, TenantTypeID: ids.TenantTypeID(tt.ID), Schema: tt.Schema, Name: tt.Name, NullChange: TenantNullForbid,
		})
		if err != nil {
			t.Fatal(err)
		}
		roundTripTable(t, forbid)
		wt, err := WriteColumnType(forbid, 5, opt.None[types.NominalTarget]())
		if err != nil || wt.Nullable() || wt.Kind() != types.Nominal || wt.NominalTarget() != tt {
			t.Fatalf("forbid WriteColumnType = (%s, %v), want non-null public.ws_id", wt, err)
		}
		finForbid, _, err := FinalizeOnlineDDL(forbid, jid, nil, opt.None[types.NominalTarget]())
		if err != nil {
			t.Fatal(err)
		}
		if got := finForbid.Columns[4].Type; got.Nullable() || got.Kind() != types.Nominal || got.NominalTarget() != tt {
			t.Fatalf("forbid finalized type = %s, want non-null public.ws_id", got)
		}

		allow, err := BeginOnlineDDL(base, jid, StartSetColumnTenantType{
			Column: 2, TenantTypeID: ids.TenantTypeID(tt.ID), Schema: tt.Schema, Name: tt.Name, NullChange: TenantNullAllow,
		})
		if err != nil {
			t.Fatal(err)
		}
		roundTripTable(t, allow)
		wtAllow, err := WriteColumnType(allow, 2, opt.None[types.NominalTarget]())
		if err != nil || wtAllow.Nullable() || wtAllow.Kind() != types.Nominal || wtAllow.NominalTarget() != tt {
			t.Fatalf("allow WriteColumnType = (%s, %v), want non-null public.ws_id during WRITE_ONLY", wtAllow, err)
		}
		finAllow, _, err := FinalizeOnlineDDL(allow, jid, nil, opt.None[types.NominalTarget]())
		if err != nil {
			t.Fatal(err)
		}
		if got := finAllow.Columns[1].Type; !got.Nullable() || got.Kind() != types.Nominal || got.NominalTarget() != tt {
			t.Fatalf("allow finalized type = %s, want Nullable(public.ws_id)", got)
		}

		if _, err := BeginOnlineDDL(base, jid, StartSetColumnTenantType{
			Column: 2, TenantTypeID: ids.TenantTypeID(tt.ID), Schema: tt.Schema, Name: tt.Name, NullChange: TenantNullForbid,
		}); err == nil {
			t.Fatal("BeginOnlineDDL accepted TenantNullForbid on non-null STRING")
		}
		if _, err := BeginOnlineDDL(base, jid, StartSetColumnTenantType{
			Column: 5, TenantTypeID: ids.TenantTypeID(tt.ID), Schema: tt.Schema, Name: tt.Name, NullChange: TenantNullAllow,
		}); err == nil {
			t.Fatal("BeginOnlineDDL accepted TenantNullAllow on Nullable(STRING)")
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
		full := typed(t, 16)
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
		aborted, _, err := AbortOnlineDDL(writeOnly, jid, []Descriptor{child, untouched})
		if err != nil {
			t.Fatal(err)
		}
		if len(aborted.Uniques) != 1 || aborted.Uniques[0].ID != oldUID || aborted.MaxConstraintID != writeOnly.MaxConstraintID {
			t.Fatalf("AbortOnlineDDL = %+v, want old unique %d and MaxConstraintID %d", aborted.Uniques, oldUID, writeOnly.MaxConstraintID)
		}

		finalized, updatedPeers, err := FinalizeOnlineDDL(writeOnly, jid, []Descriptor{child, untouched}, opt.None[types.NominalTarget]())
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
		if len(updatedPeers) != 1 || updatedPeers[0].Object().ID != child.ID || updatedPeers[0].(*Table).Links[0].TargetUnique != shadowUID {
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

	_, err = BeginOnlineDDL(parent, jid, StartSetColumnTenantType{Column: 2, TenantTypeID: 99, Schema: "public", Name: "ws_id"})
	assertDBReason(t, err, reasons.JobInProgress)

	_, err = BeginOnlineDDL(parent, jid, StartSetColumnTenantType{Column: 1, TenantTypeID: 99, Schema: "public", Name: "ws_id"})
	assertDBReason(t, err, reasons.JobInProgress)

	// Unrelated incoming WRITE_ONLY link on PK (TargetUnique 0) or another unique
	// must NOT block REBUILD CONSTRAINT or SET DATA TYPE on a different key.
	u2, err := parent.AddUnique("u_balance", []ColumnID{3})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BeginOnlineDDL(parent, jid, StartRebuildKey{Target: RebuildUniqueTarget{ConstraintID: u2}, KeyVersion: KeyVersion1}); err != nil {
		t.Fatalf("BeginOnlineDDL(RebuildKey u2) blocked by unrelated WRITE_ONLY incoming links: %v", err)
	}
	otherParent := accounts(t, 44)
	uOther, err := otherParent.AddUnique("u_bal", []ColumnID{3})
	if err != nil {
		t.Fatal(err)
	}
	otherParent.AddIncomingTableLink(IncomingTableLink{
		ChildKind: KindTable, Table: 45, Link: 1,
		TableName: "public.child3", LinkName: "to_u_bal", Enforced: true, TargetUnique: uOther, Stage: StageWriteOnly,
	})
	if _, err := BeginOnlineDDL(otherParent, jid, StartSetColumnTenantType{Column: 2, TenantTypeID: 99, Schema: "public", Name: "ws_id"}); err != nil {
		t.Fatalf("BeginOnlineDDL(SetColumnTenantType owner) blocked by unrelated WRITE_ONLY incoming link: %v", err)
	}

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
				Op:    &internalv1.PendingDdl_SetColumnTenantType{SetColumnTenantType: &internalv1.PendingSetColumnTenantType{ColumnId: 3, TenantTypeId: 9, SchemaName: "public", TypeName: "ws_id"}},
			}}
		},
		"set_column_tenant_type with zero tenant_type_id": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
				Op:    &internalv1.PendingDdl_SetColumnTenantType{SetColumnTenantType: &internalv1.PendingSetColumnTenantType{ColumnId: 5, SchemaName: "public", TypeName: "ws_id"}},
			}}
		},
		"set_column_tenant_type missing schema or name": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
				Op:    &internalv1.PendingDdl_SetColumnTenantType{SetColumnTenantType: &internalv1.PendingSetColumnTenantType{ColumnId: 5, TenantTypeId: 9}},
			}}
		},
		"set_column_tenant_type unknown null_change": func(tm *internalv1.TableDescriptor) {
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
				Op:    &internalv1.PendingDdl_SetColumnTenantType{SetColumnTenantType: &internalv1.PendingSetColumnTenantType{ColumnId: 5, TenantTypeId: 9, SchemaName: "public", TypeName: "ws_id", NullChange: internalv1.PendingNullChange(99)}},
			}}
		},
		"non-public incoming link not enforced": func(tm *internalv1.TableDescriptor) {
			tm.IncomingTableLinks = []*internalv1.IncomingTableLink{{
				ChildKind: internalv1.ObjectKind_OBJECT_KIND_TABLE, TableId: 99, LinkId: 1,
				TableName: "public.c", LinkName: "l", Enforced: false, Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
			}}
		},
		"remote incoming link with delete_only stage": func(tm *internalv1.TableDescriptor) {
			tm.IncomingTableLinks = []*internalv1.IncomingTableLink{{
				ChildKind: internalv1.ObjectKind_OBJECT_KIND_TABLE, TableId: 99, LinkId: 1,
				TableName: "public.c", LinkName: "l", Enforced: true, Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY,
			}}
		},
		"orphan non-public unique": func(tm *internalv1.TableDescriptor) {
			tm.MaxConstraintId = 2
			tm.Uniques = []*internalv1.UniqueDescriptor{{
				ConstraintId: 2, Name: "u_orphan", ColumnIds: []uint32{2}, KeyVersion: uint32(KeyVersion1),
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY,
			}}
		},
		"orphan non-public check": func(tm *internalv1.TableDescriptor) {
			tm.MaxConstraintId = 2
			tm.Checks = checkMessages([]Check{{ID: 2, Name: "ck_orphan", Condition: Expression{SQL: "balance > 0"}, Stage: StageWriteOnly}})
		},
		"orphan non-public link": func(tm *internalv1.TableDescriptor) {
			tm.MaxLinkId = 1
			tm.Links = linkMessages([]Link{{
				ID: 1, Name: "l_orphan", Columns: []ColumnID{2}, TargetTable: 99,
				TargetSchema: "public", TargetName: "p", Enforced: false, Stage: StageWriteOnly,
			}})
		},
		"index targeting non-public column": func(tm *internalv1.TableDescriptor) {
			tm.MaxColumnId = 6
			cols, err := columnMessages([]Column{{
				ID: 6, Name: "tag", Type: stringType, Default: &Expression{SQL: "'x'"}, Stage: StageDeleteOnly,
			}})
			if err != nil {
				t.Fatal(err)
			}
			tm.Columns = append(tm.Columns, cols...)
			tm.MaxIndexId = 1
			tm.Indexes = []*internalv1.IndexDescriptor{{
				IndexId: 1, ColumnId: 6, KeyVersion: uint32(KeyVersion1), IsExplicit: true,
			}}
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY,
				Op:    &internalv1.PendingDdl_BackfillColumn{BackfillColumn: &internalv1.PendingBackfillColumn{ColumnId: 6}},
			}}
		},
		"rebuild_key index key version mismatch": func(tm *internalv1.TableDescriptor) {
			tm.MaxIndexId = 2
			tm.Indexes = []*internalv1.IndexDescriptor{
				{IndexId: 1, ColumnId: 2, KeyVersion: uint32(KeyVersion1), IsExplicit: true},
				{IndexId: 2, ColumnId: 2, KeyVersion: uint32(KeyVersion1 + 1), IsExplicit: true, Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY},
			}
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY,
				Op: &internalv1.PendingDdl_RebuildKey{RebuildKey: &internalv1.PendingRebuildKey{
					Target:     &internalv1.PendingRebuildKey_IndexId{IndexId: 2},
					KeyVersion: uint32(KeyVersion1),
				}},
			}}
		},
		"rebuild_key index without public counterpart": func(tm *internalv1.TableDescriptor) {
			tm.MaxIndexId = 1
			tm.Indexes = []*internalv1.IndexDescriptor{
				{IndexId: 1, ColumnId: 2, KeyVersion: uint32(KeyVersion1), IsExplicit: true, Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY},
			}
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY,
				Op: &internalv1.PendingDdl_RebuildKey{RebuildKey: &internalv1.PendingRebuildKey{
					Target:     &internalv1.PendingRebuildKey_IndexId{IndexId: 1},
					KeyVersion: uint32(KeyVersion1),
				}},
			}}
		},
		"rebuild_key unique with swapped composite columns": func(tm *internalv1.TableDescriptor) {
			tm.MaxConstraintId = 3
			tm.Uniques = []*internalv1.UniqueDescriptor{
				{ConstraintId: 2, Name: "u_ab", ColumnIds: []uint32{2, 3}, KeyVersion: uint32(KeyVersion1)},
				{ConstraintId: 3, Name: "u_ab", ColumnIds: []uint32{3, 2}, KeyVersion: uint32(KeyVersion1), Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY},
			}
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY,
				Op: &internalv1.PendingDdl_RebuildKey{RebuildKey: &internalv1.PendingRebuildKey{
					Target:     &internalv1.PendingRebuildKey_ConstraintId{ConstraintId: 3},
					KeyVersion: uint32(KeyVersion1),
				}},
			}}
		},
		"pending add_link not enforced": func(tm *internalv1.TableDescriptor) {
			tm.MaxLinkId = 1
			tm.Links = linkMessages([]Link{{
				ID: 1, Name: "l_unenforced", Columns: []ColumnID{2}, TargetTable: 99,
				TargetSchema: "public", TargetName: "p", Enforced: false, Stage: StageWriteOnly,
			}})
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
				Op:    &internalv1.PendingDdl_AddLink{AddLink: &internalv1.PendingAddLink{LinkId: 1}},
			}}
		},
		"pending backfill_column without default generated or auto_increment": func(tm *internalv1.TableDescriptor) {
			tm.Columns[4].Stage = internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY,
				Op:    &internalv1.PendingDdl_BackfillColumn{BackfillColumn: &internalv1.PendingBackfillColumn{ColumnId: 5}},
			}}
		},
		"pending backfill_column in primary key": func(tm *internalv1.TableDescriptor) {
			tm.Columns[0].AutoIncrement = true
			tm.Columns[0].Stage = internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY,
				Op:    &internalv1.PendingDdl_BackfillColumn{BackfillColumn: &internalv1.PendingBackfillColumn{ColumnId: 1}},
			}}
		},
		"non-shadow duplicate index column": func(tm *internalv1.TableDescriptor) {
			tm.MaxIndexId = 2
			tm.Indexes = []*internalv1.IndexDescriptor{
				{IndexId: 1, ColumnId: 2, KeyVersion: uint32(KeyVersion1), IsExplicit: true},
				{IndexId: 2, ColumnId: 2, KeyVersion: uint32(KeyVersion1), IsExplicit: true},
			}
		},
		"non-shadow duplicate unique name": func(tm *internalv1.TableDescriptor) {
			tm.MaxConstraintId = 3
			tm.Uniques = []*internalv1.UniqueDescriptor{
				{ConstraintId: 2, Name: "u_dup", ColumnIds: []uint32{2}, KeyVersion: uint32(KeyVersion1)},
				{ConstraintId: 3, Name: "u_dup", ColumnIds: []uint32{3}, KeyVersion: uint32(KeyVersion1)},
			}
		},
		"self-link stage mismatch": func(tm *internalv1.TableDescriptor) {
			tm.MaxIndexId = 1
			tm.Indexes = []*internalv1.IndexDescriptor{
				{IndexId: 1, ColumnId: 2, KeyVersion: uint32(KeyVersion1), IsExplicit: true},
			}
			tm.MaxLinkId = 1
			tm.Links = linkMessages([]Link{{
				ID: 1, Name: "l_self", Columns: []ColumnID{2}, TargetTable: 50,
				TargetSchema: "public", TargetName: "accounts", Enforced: true, Stage: StageWriteOnly,
			}})
			tm.IncomingTableLinks = []*internalv1.IncomingTableLink{{
				ChildKind: internalv1.ObjectKind_OBJECT_KIND_TABLE, TableId: 50, LinkId: 1,
				TableName: "public.accounts", LinkName: "l_self", Enforced: true,
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_PUBLIC,
			}}
			tm.PendingDdl = []*internalv1.PendingDdl{{
				JobId: jb[:],
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
				Op:    &internalv1.PendingDdl_AddLink{AddLink: &internalv1.PendingAddLink{LinkId: 1}},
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
					Op:    &internalv1.PendingDdl_SetColumnTenantType{SetColumnTenantType: &internalv1.PendingSetColumnTenantType{ColumnId: 2, TenantTypeId: 7, SchemaName: "public", TypeName: "ws_id"}},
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

	// Non-public CHECK on a Stream descriptor is rejected on both encode and decode.
	stCheck := NewStream(52)
	if _, err := stCheck.Schema.AddColumn("c", int64Type); err != nil {
		t.Fatal(err)
	}
	stCheck.Schema.MaxConstraintID = 1
	stCheck.Schema.Checks = []Check{{ID: 1, Name: "ck_s", Condition: Expression{SQL: "c > 0"}, Stage: StageWriteOnly}}
	if _, err := EncodeDescriptor(stCheck); err == nil {
		t.Fatal("EncodeDescriptor accepted non-public CHECK on Stream")
	}
	if sm, err := streamMessage(stCheck); err != nil {
		t.Fatal(err)
	} else {
		raw := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Stream{Stream: sm}})
		if _, err := DecodeDescriptor(52, raw); err == nil {
			t.Fatal("DecodeDescriptor accepted non-public CHECK on Stream")
		}
	}

	// Non-public LINK on a Stream descriptor is rejected on both encode and decode.
	stLink := NewStream(53)
	if _, err := stLink.Schema.AddColumn("c", int64Type); err != nil {
		t.Fatal(err)
	}
	stLink.Schema.MaxLinkID = 1
	stLink.Schema.Links = []Link{{
		ID: 1, Name: "l_s", Columns: []ColumnID{1}, TargetTable: 99,
		TargetSchema: "public", TargetName: "p", Enforced: false, Stage: StageWriteOnly,
	}}
	if _, err := EncodeDescriptor(stLink); err == nil {
		t.Fatal("EncodeDescriptor accepted non-public LINK on Stream")
	}
	if sm, err := streamMessage(stLink); err != nil {
		t.Fatal(err)
	} else {
		raw := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Stream{Stream: sm}})
		if _, err := DecodeDescriptor(53, raw); err == nil {
			t.Fatal("DecodeDescriptor accepted non-public LINK on Stream")
		}
	}

	// FinalizeOnlineDDL also rejects swapped composite shadow unique columns.
	swapped := accounts(t, 54)
	if _, err := swapped.AddUnique("u_ab", []ColumnID{2, 3}); err != nil {
		t.Fatal(err)
	}
	swapped.MaxConstraintID++
	swappedShadowID := swapped.MaxConstraintID
	swapped.Uniques = append(swapped.Uniques, Unique{
		ID: swappedShadowID, Name: "u_ab", Columns: []ColumnID{3, 2}, KeyVersion: KeyVersion1, Stage: StageWriteOnly,
	})
	swapped.PendingDDL = []PendingDDL{PendingRebuildKey{
		Header:     PendingDDLHeader{JobID: jid, Stage: StageWriteOnly},
		Target:     RebuildUniqueTarget{ConstraintID: swappedShadowID},
		KeyVersion: KeyVersion1,
	}}
	if _, _, err := FinalizeOnlineDDL(swapped, jid, nil, opt.None[types.NominalTarget]()); err == nil {
		t.Fatal("FinalizeOnlineDDL accepted shadow unique with swapped composite columns")
	}
}

func TestOnlineDDLPeerCompletenessAndEventPeers(t *testing.T) {
	jid := mustJobID(t, "01947c00-0000-7000-8000-000000000040")

	t.Run("add_link_rejects_missing_or_bad_peers", func(t *testing.T) {
		parent := accounts(t, 60)
		child := accounts(t, 61)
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
		streamWithParentID := NewStream(parent.ID)
		badCases := []struct {
			name  string
			peers []Descriptor
		}{
			{"nil peers", nil},
			{"parent lacking incoming link", []Descriptor{parent}},
			{"non-table parent peer", []Descriptor{streamWithParentID}},
			{"duplicate peer ID", []Descriptor{parentWithIn, parentWithIn}},
			{"peer equals primary ID", []Descriptor{parentWithIn, child}},
			{"nil peer element", []Descriptor{nil}},
		}
		for _, tc := range badCases {
			if _, _, err := FinalizeOnlineDDL(started, jid, tc.peers, opt.None[types.NominalTarget]()); err == nil {
				t.Errorf("FinalizeOnlineDDL(%s) succeeded, want error", tc.name)
			}
			if _, _, err := AbortOnlineDDL(started, jid, tc.peers); err == nil {
				t.Errorf("AbortOnlineDDL(%s) succeeded, want error", tc.name)
			}
		}
	})

	t.Run("self_link_finalize_and_abort", func(t *testing.T) {
		tbl := accounts(t, 62)
		if _, err := tbl.AddIndex(2); err != nil {
			t.Fatal(err)
		}
		link := Link{Name: "self_owner", Columns: []ColumnID{2}, TargetTable: tbl.ID, TargetSchema: "public", TargetName: "accounts", Enforced: true}
		started, err := BeginOnlineDDL(tbl, jid, StartAddLink{Link: link})
		if err != nil {
			t.Fatal(err)
		}
		if len(started.IncomingTableLinks) != 1 || started.IncomingTableLinks[0].Stage != StageWriteOnly {
			t.Fatalf("started self IncomingTableLinks = %+v, want 1 WRITE_ONLY entry", started.IncomingTableLinks)
		}
		aborted, peersAfterAbort, err := AbortOnlineDDL(started, jid, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(aborted.Links) != 0 || len(aborted.IncomingTableLinks) != 0 || len(peersAfterAbort) != 0 {
			t.Fatalf("AbortOnlineDDL self-link = (links=%d, incoming=%d, peers=%d), want all 0", len(aborted.Links), len(aborted.IncomingTableLinks), len(peersAfterAbort))
		}
		finalized, peersAfterFin, err := FinalizeOnlineDDL(started, jid, nil, opt.None[types.NominalTarget]())
		if err != nil {
			t.Fatal(err)
		}
		if len(finalized.Links) != 1 || finalized.Links[0].Stage != StagePublic ||
			len(finalized.IncomingTableLinks) != 1 || finalized.IncomingTableLinks[0].Stage != StagePublic ||
			len(peersAfterFin) != 0 {
			t.Fatalf("FinalizeOnlineDDL self-link = (links=%+v, incoming=%+v, peers=%d)", finalized.Links, finalized.IncomingTableLinks, len(peersAfterFin))
		}
	})

	t.Run("rebuild_unique_repoints_table_stream_and_queue_and_rejects_missing", func(t *testing.T) {
		parent := accounts(t, 70)
		oldUID, err := parent.AddUnique("u_owner", []ColumnID{2})
		if err != nil {
			t.Fatal(err)
		}
		childTbl := accounts(t, 71)
		if _, err := childTbl.AddIndex(2); err != nil {
			t.Fatal(err)
		}
		childTblL1, err := childTbl.AddLink(Link{
			Name: "p_owner_1", Columns: []ColumnID{2}, TargetTable: parent.ID,
			TargetSchema: "public", TargetName: "parent", Enforced: true, TargetUnique: oldUID,
		})
		if err != nil {
			t.Fatal(err)
		}
		childTblL2, err := childTbl.AddLink(Link{
			Name: "p_owner_2", Columns: []ColumnID{2}, TargetTable: parent.ID,
			TargetSchema: "public", TargetName: "parent", Enforced: false, TargetUnique: oldUID,
		})
		if err != nil {
			t.Fatal(err)
		}
		childStream := NewStream(72)
		if _, err := childStream.Schema.AddColumn("owner", stringType); err != nil {
			t.Fatal(err)
		}
		childStream.Schema.MaxLinkID = 1
		childStream.Schema.Links = []Link{{
			ID: 1, Name: "s_owner", Columns: []ColumnID{1}, TargetTable: parent.ID,
			TargetSchema: "public", TargetName: "parent", Enforced: false, TargetUnique: oldUID,
		}}
		childQueue := &Queue{
			ID:             73,
			DeliveryPolicy: DeliveryPolicy{MaxInflight: opt.Some[uint64](16), AckWait: 30_000_000, MaxDeliver: 5, MaxDefer: ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 60_000_000},
		}
		if _, err := childQueue.Schema.AddColumn("owner", stringType); err != nil {
			t.Fatal(err)
		}
		childQueue.Schema.MaxLinkID = 1
		childQueue.Schema.Links = []Link{{
			ID: 1, Name: "q_owner", Columns: []ColumnID{1}, TargetTable: parent.ID,
			TargetSchema: "public", TargetName: "parent", Enforced: false, TargetUnique: oldUID,
		}}
		parent.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindTable, Table: childTbl.ID, Link: childTblL1,
			TableName: "public.child_tbl", LinkName: "p_owner_1", Enforced: true, TargetUnique: oldUID,
		})
		parent.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindTable, Table: childTbl.ID, Link: childTblL2,
			TableName: "public.child_tbl", LinkName: "p_owner_2", Enforced: false, TargetUnique: oldUID,
		})
		parent.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindStream, Table: childStream.ID, Link: 1,
			TableName: "public.child_stream", LinkName: "s_owner", Enforced: false, TargetUnique: oldUID,
		})
		parent.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindQueue, Table: childQueue.ID, Link: 1,
			TableName: "public.child_queue", LinkName: "q_owner", Enforced: false, TargetUnique: oldUID,
		})

		started, err := BeginOnlineDDL(parent, jid, StartRebuildKey{Target: RebuildUniqueTarget{ConstraintID: oldUID}, KeyVersion: KeyVersion1})
		if err != nil {
			t.Fatal(err)
		}
		shadowUID := started.Uniques[1].ID
		writeOnly, err := PromoteToWriteOnly(started, jid)
		if err != nil {
			t.Fatal(err)
		}

		// Missing peers, partial peers, kind mismatch, and missing link must all fail.
		// The stream carries the links of the table child, so only its kind
		// is wrong.
		wrongKindStream := NewStream(childTbl.ID)
		if _, err := wrongKindStream.Schema.AddColumn("owner", stringType); err != nil {
			t.Fatal(err)
		}
		wrongKindStream.Schema.MaxLinkID = childTbl.MaxLinkID
		for _, l := range childTbl.Links {
			l.Columns, l.Enforced = []ColumnID{1}, false
			wrongKindStream.Schema.Links = append(wrongKindStream.Schema.Links, l)
		}
		childQueueNoLink := childQueue.Clone()
		childQueueNoLink.Schema.Links = nil
		for _, tc := range []struct {
			name  string
			peers []Descriptor
		}{
			{"nil peers", nil},
			{"missing queue peer", []Descriptor{childTbl, childStream}},
			{"kind mismatch", []Descriptor{wrongKindStream, childStream, childQueue}},
			{"child missing link", []Descriptor{childTbl, childStream, childQueueNoLink}},
		} {
			if _, _, err := FinalizeOnlineDDL(writeOnly, jid, tc.peers, opt.None[types.NominalTarget]()); err == nil {
				t.Errorf("FinalizeOnlineDDL(%s) succeeded, want error", tc.name)
			}
		}

		finalized, updated, err := FinalizeOnlineDDL(writeOnly, jid, []Descriptor{childTbl, childStream, childQueue}, opt.None[types.NominalTarget]())
		if err != nil {
			t.Fatal(err)
		}
		if len(updated) != 3 {
			t.Fatalf("len(updated) = %d, want 3 (table once, stream, queue)", len(updated))
		}
		for _, in := range finalized.IncomingTableLinks {
			if in.TargetUnique != shadowUID {
				t.Fatalf("incoming link %s TargetUnique = %d, want %d", in.LinkName, in.TargetUnique, shadowUID)
			}
		}
		var sawTbl, sawStream, sawQueue bool
		for _, d := range updated {
			cs, ok := ColumnSchemaOf(d)
			if !ok {
				t.Fatalf("updated peer %v has no ColumnSchema", d.Object())
			}
			for _, l := range cs.Links {
				if l.TargetUnique != shadowUID {
					t.Fatalf("updated peer %v link %s TargetUnique = %d, want %d", d.Object(), l.Name, l.TargetUnique, shadowUID)
				}
			}
			switch d.Object().Kind {
			case KindTable:
				sawTbl = true
			case KindStream:
				sawStream = true
			case KindQueue:
				sawQueue = true
			case KindNamespace, KindConsumer, KindType, KindSchedule:
				t.Fatalf("unexpected updated peer kind %s", d.Object().Kind)
			}
		}
		if !sawTbl || !sawStream || !sawQueue {
			t.Fatalf("updated peer kinds = (table=%v, stream=%v, queue=%v), want all true", sawTbl, sawStream, sawQueue)
		}
		// Originals remain unmutated.
		if childTbl.Links[0].TargetUnique != oldUID || childTbl.Links[1].TargetUnique != oldUID ||
			childStream.Schema.Links[0].TargetUnique != oldUID || childQueue.Schema.Links[0].TargetUnique != oldUID {
			t.Fatal("FinalizeOnlineDDL mutated original peer descriptors")
		}
	})
}

func TestSetColumnTenantTypeRejectsNominalAndTenantColumns(t *testing.T) {
	jid := mustJobID(t, "01947c00-0000-7000-8000-000000000050")
	srcTT := types.NominalTarget{ID: 88, Schema: "public", Name: "src_id", IsTenant: true}
	dstTT := types.NominalTarget{ID: 77, Schema: "public", Name: "ws_id", IsTenant: true}
	srcNominal := types.NominalOf(srcTT, stringType)
	srcNullNominal := typestest.Nullable(srcNominal)

	// Plain STRING (col 2) and Nullable(STRING) (col 5) succeed across all entry points.
	for _, colID := range []ColumnID{2, 5} {
		base := accounts(t, 80+ObjectID(colID))
		started, err := BeginOnlineDDL(base, jid, StartSetColumnTenantType{Column: colID, TenantTypeID: ids.TenantTypeID(dstTT.ID), Schema: dstTT.Schema, Name: dstTT.Name})
		if err != nil {
			t.Fatalf("col %d BeginOnlineDDL failed: %v", colID, err)
		}
		roundTripTable(t, started)
		eff, err := WriteColumnType(started, colID, opt.Some(dstTT))
		if err != nil || eff.Kind() != types.Nominal || eff.NominalTarget() != dstTT {
			t.Fatalf("col %d WriteColumnType = (%s, %v), want %s", colID, eff, err, dstTT.Name)
		}
		fin, _, err := FinalizeOnlineDDL(started, jid, nil, opt.Some(dstTT))
		if err != nil {
			t.Fatalf("col %d FinalizeOnlineDDL failed: %v", colID, err)
		}
		pos, _ := fin.ColumnIndex(colID)
		if fin.Columns[pos].Type.Kind() != types.Nominal || fin.Columns[pos].Type.NominalTarget() != dstTT {
			t.Fatalf("col %d finalized type = %s, want %s", colID, fin.Columns[pos].Type, dstTT.Name)
		}
	}

	makeNominalTable := func(id ObjectID, colType types.Type, isTenantKey bool) *Table {
		tbl := accounts(t, id)
		tbl.Columns[1].Type = colType
		if isTenantKey {
			tbl.TenantColumn, tbl.TenantType = 2, ids.TenantTypeID(srcTT.ID)
		}
		return tbl
	}
	cases := []struct {
		name  string
		table func() *Table
	}{
		{"nominal_string", func() *Table { return makeNominalTable(86, srcNominal, false) }},
		{"nullable_nominal_string", func() *Table { return makeNominalTable(87, srcNullNominal, false) }},
		{"tenant_key", func() *Table { return makeNominalTable(88, srcNominal, true) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tbl := tc.table()
			if _, err := BeginOnlineDDL(tbl, jid, StartSetColumnTenantType{Column: 2, TenantTypeID: ids.TenantTypeID(dstTT.ID), Schema: dstTT.Schema, Name: dstTT.Name}); err == nil {
				t.Fatal("BeginOnlineDDL accepted non-plain-STRING column")
			}
			staged := tbl.Clone()
			staged.PendingDDL = []PendingDDL{PendingSetColumnTenantType{
				Header:       PendingDDLHeader{JobID: jid, Stage: StageWriteOnly},
				ColumnID:     2,
				TenantTypeID: ids.TenantTypeID(dstTT.ID),
				Schema:       dstTT.Schema,
				Name:         dstTT.Name,
			}}
			tm, err := tableMessage(staged)
			if err != nil {
				t.Fatal(err)
			}
			raw := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: tm}})
			if _, err := DecodeDescriptor(tbl.ID, raw); err == nil {
				t.Fatal("DecodeDescriptor accepted non-plain-STRING column")
			}
			if _, err := WriteColumnType(staged, 2, opt.Some(dstTT)); err == nil {
				t.Fatal("WriteColumnType accepted non-plain-STRING column")
			}
			if _, _, err := FinalizeOnlineDDL(staged, jid, nil, opt.Some(dstTT)); err == nil {
				t.Fatal("FinalizeOnlineDDL accepted non-plain-STRING column")
			}
		})
	}
}

func TestValidatePendingDDLChecksRebuildIndexKeyVersion(t *testing.T) {
	jid := mustJobID(t, "01947c00-0000-7000-8000-000000000060")
	tbl := accounts(t, 90)
	if _, err := tbl.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	tbl.MaxIndexID++
	shadowID := tbl.MaxIndexID
	tbl.Indexes = append(tbl.Indexes, Index{
		ID: shadowID, Column: 2, KeyVersion: KeyVersion1 + 1, Stage: StageDeleteOnly,
	})
	tbl.PendingDDL = []PendingDDL{PendingRebuildKey{
		Header:     PendingDDLHeader{JobID: jid, Stage: StageDeleteOnly},
		Target:     RebuildIndexTarget{IndexID: shadowID},
		KeyVersion: KeyVersion1,
	}}
	if _, err := validatePendingDDL(tbl); err == nil {
		t.Fatal("validatePendingDDL accepted rebuild_key index with mismatched key version")
	}
}

func assertErrorContains(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("err = %v, want an error with %q", err, want)
	}
}

// Each case breaks one rule of an otherwise valid pending DDL, and names the
// error of that rule.
func TestValidatePendingDDLRejectsEachBrokenRule(t *testing.T) {
	jid := mustJobID(t, "01947c00-0000-7000-8000-000000000070")
	jid2 := mustJobID(t, "01947c00-0000-7000-8000-000000000071")
	writeOnly := PendingDDLHeader{JobID: jid, Stage: StageWriteOnly}
	second := PendingDDLHeader{JobID: jid2, Stage: StageWriteOnly}
	deleteOnly := PendingDDLHeader{JobID: jid, Stage: StageDeleteOnly}

	index := func(tbl *Table, stage SchemaStage) {
		tbl.MaxIndexID = 1
		tbl.Indexes = []Index{{ID: 1, Column: 2, KeyVersion: KeyVersion1, Stage: stage}}
	}
	unique := func(tbl *Table, stage SchemaStage) {
		tbl.MaxConstraintID = 2
		tbl.Uniques = []Unique{{ID: 2, Name: "u", Columns: []ColumnID{2}, KeyVersion: KeyVersion1, Stage: stage}}
	}
	check := func(tbl *Table, stage SchemaStage) {
		tbl.MaxConstraintID = 2
		tbl.Checks = []Check{{ID: 2, Name: "ck", Condition: Expression{SQL: "balance > 0"}, Stage: stage}}
	}
	link := func(tbl *Table, stage SchemaStage) {
		tbl.MaxLinkID = 1
		tbl.Links = []Link{{ID: 1, Name: "l", Columns: []ColumnID{2}, TargetTable: 99, TargetSchema: "public", TargetName: "p", Enforced: true, Stage: stage}}
	}
	// backfill stages the column note, which is then not public.
	backfill := func(tbl *Table) {
		tbl.Columns[4].Stage = StageWriteOnly
		tbl.Columns[4].Default = &Expression{SQL: "'x'"}
		tbl.PendingDDL = append(tbl.PendingDDL, PendingBackfillColumn{Header: second, ColumnID: 5})
	}
	addTwice := func(tbl *Table, op func(PendingDDLHeader) PendingDDL) {
		tbl.PendingDDL = []PendingDDL{op(writeOnly), op(second)}
	}

	for _, tc := range []struct {
		name  string
		build func(tbl *Table)
		want  string
	}{
		{"two operations alter one column", func(tbl *Table) {
			tbl.PendingDDL = []PendingDDL{
				PendingSetNotNull{Header: writeOnly, ColumnID: 5},
				PendingSetColumnTenantType{Header: second, ColumnID: 5, TenantTypeID: 9, Schema: "public", Name: "ws_id"},
			}
		}, "two pending DDL operations altering column 5"},
		{"an altered column is not public", func(tbl *Table) {
			tbl.PendingDDL = []PendingDDL{PendingSetNotNull{Header: writeOnly, ColumnID: 5}}
			backfill(tbl)
		}, "altering non-public column 5"},
		{"two add_index of one index", func(tbl *Table) {
			index(tbl, StageWriteOnly)
			addTwice(tbl, func(h PendingDDLHeader) PendingDDL { return PendingAddIndex{Header: h, IndexID: 1} })
		}, "two pending DDL entries for index 1"},
		{"two add_unique of one constraint", func(tbl *Table) {
			unique(tbl, StageWriteOnly)
			addTwice(tbl, func(h PendingDDLHeader) PendingDDL { return PendingAddUnique{Header: h, ConstraintID: 2} })
		}, "two pending DDL entries for unique constraint 2"},
		{"two add_check of one constraint", func(tbl *Table) {
			check(tbl, StageWriteOnly)
			addTwice(tbl, func(h PendingDDLHeader) PendingDDL { return PendingAddCheck{Header: h, ConstraintID: 2} })
		}, "two pending DDL entries for CHECK constraint 2"},
		{"two add_link of one link", func(tbl *Table) {
			link(tbl, StageWriteOnly)
			addTwice(tbl, func(h PendingDDLHeader) PendingDDL { return PendingAddLink{Header: h, LinkID: 1} })
		}, "two pending DDL entries for link 1"},
		{"add_index of a public index", func(tbl *Table) {
			index(tbl, StagePublic)
			tbl.PendingDDL = []PendingDDL{PendingAddIndex{Header: writeOnly, IndexID: 1}}
		}, "disagrees with index stage"},
		{"add_unique of a public constraint", func(tbl *Table) {
			unique(tbl, StagePublic)
			tbl.PendingDDL = []PendingDDL{PendingAddUnique{Header: writeOnly, ConstraintID: 2}}
		}, "pending add_unique 2 stage"},
		{"add_check of a public constraint", func(tbl *Table) {
			check(tbl, StagePublic)
			tbl.PendingDDL = []PendingDDL{PendingAddCheck{Header: writeOnly, ConstraintID: 2}}
		}, "pending add_check 2 stage"},
		{"add_link of a public link", func(tbl *Table) {
			link(tbl, StagePublic)
			tbl.PendingDDL = []PendingDDL{PendingAddLink{Header: writeOnly, LinkID: 1}}
		}, "pending add_link 1 stage"},
		{"DELETE_ONLY add_check", func(tbl *Table) {
			check(tbl, StageDeleteOnly)
			tbl.PendingDDL = []PendingDDL{PendingAddCheck{Header: deleteOnly, ConstraintID: 2}}
		}, "pending add_check must be WRITE_ONLY"},
		{"DELETE_ONLY add_link", func(tbl *Table) {
			link(tbl, StageDeleteOnly)
			tbl.PendingDDL = []PendingDDL{PendingAddLink{Header: deleteOnly, LinkID: 1}}
		}, "pending add_link must be WRITE_ONLY"},
		{"DELETE_ONLY set_column_tenant_type", func(tbl *Table) {
			tbl.PendingDDL = []PendingDDL{PendingSetColumnTenantType{Header: deleteOnly, ColumnID: 5, TenantTypeID: 9, Schema: "public", Name: "ws_id"}}
		}, "pending set_column_tenant_type must be WRITE_ONLY"},
		{"a unique constraint on a non-public column", func(tbl *Table) {
			unique(tbl, StagePublic)
			tbl.Uniques[0].Columns = []ColumnID{5}
			backfill(tbl)
		}, `unique constraint "u" of the table 100 references non-public column 5`},
		{"a link on a non-public column", func(tbl *Table) {
			link(tbl, StagePublic)
			tbl.Links[0].Columns = []ColumnID{5}
			backfill(tbl)
		}, `link "l" of the table 100 references non-public column 5`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl := accounts(t, 100)
			tc.build(tbl)
			_, err := validatePendingDDL(tbl)
			assertErrorContains(t, err, tc.want)
		})
	}
}

func TestEncodeRejectsTwoPublicUniquesOnOneColumnSet(t *testing.T) {
	tbl := accounts(t, 101)
	if _, err := tbl.AddUnique("u_one", []ColumnID{2, 3}); err != nil {
		t.Fatal(err)
	}
	tbl.MaxConstraintID++
	tbl.Uniques = append(tbl.Uniques, Unique{ID: tbl.MaxConstraintID, Name: "u_two", Columns: []ColumnID{3, 2}, KeyVersion: KeyVersion1})
	_, err := EncodeDescriptor(tbl)
	assertErrorContains(t, err, `has the columns of the unique constraint "u_one"`)
}

func TestPromoteToWriteOnlyRejectsAWriteOnlyJob(t *testing.T) {
	jid := mustJobID(t, "01947c00-0000-7000-8000-000000000072")
	started, err := BeginOnlineDDL(accounts(t, 102), jid, StartAddIndex{Column: 2, KeyVersion: KeyVersion1})
	if err != nil {
		t.Fatal(err)
	}
	writeOnly, err := PromoteToWriteOnly(started, jid)
	if err != nil {
		t.Fatal(err)
	}
	_, err = PromoteToWriteOnly(writeOnly, jid)
	assertErrorContains(t, err, "stage is WRITE_ONLY, want DELETE_ONLY")
}

func TestFinalizeSetColumnTenantTypeRejectsAWrongTarget(t *testing.T) {
	jid := mustJobID(t, "01947c00-0000-7000-8000-000000000073")
	good := types.NominalTarget{ID: 77, Schema: "public", Name: "ws_id", IsTenant: true}
	started, err := BeginOnlineDDL(accounts(t, 103), jid, StartSetColumnTenantType{Column: 5, TenantTypeID: ids.TenantTypeID(good.ID), Schema: good.Schema, Name: good.Name})
	if err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*types.NominalTarget){
		"not a tenant type": func(nt *types.NominalTarget) { nt.IsTenant = false },
		"another type":      func(nt *types.NominalTarget) { nt.ID++ },
		"no schema":         func(nt *types.NominalTarget) { nt.Schema = "" },
		"no name":           func(nt *types.NominalTarget) { nt.Name = "" },
	} {
		t.Run(name, func(t *testing.T) {
			wrong := good
			mutate(&wrong)
			_, _, err := FinalizeOnlineDDL(started, jid, nil, opt.Some(wrong))
			assertErrorContains(t, err, "invalid tenant nominal target")
		})
	}
}

// FinalizeOnlineDDL and AbortOnlineDDL of ADD LINK reject a parent whose
// incoming link disagrees with the link or is not WRITE_ONLY.
func TestAddLinkRejectsAWrongIncomingLinkOfTheParent(t *testing.T) {
	jid := mustJobID(t, "01947c00-0000-7000-8000-000000000074")
	parent := accounts(t, 104)
	child := accounts(t, 105)
	if _, err := child.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	started, err := BeginOnlineDDL(child, jid, StartAddLink{Link: Link{
		Name: "owner_link", Columns: []ColumnID{2}, TargetTable: parent.ID,
		TargetSchema: "public", TargetName: "parent", Enforced: true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*IncomingTableLink)
		want   string
	}{
		{"not enforced", func(in *IncomingTableLink) { in.Enforced = false }, "disagrees with link metadata"},
		{"another target unique", func(in *IncomingTableLink) { in.TargetUnique = 7 }, "disagrees with link metadata"},
		{"public stage", func(in *IncomingTableLink) { in.Stage = StagePublic }, "has stage PUBLIC, want WRITE_ONLY"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := IncomingTableLink{
				ChildKind: KindTable, Table: child.ID, Link: started.Links[0].ID,
				TableName: "public.child", LinkName: "owner_link", Enforced: true, Stage: StageWriteOnly,
			}
			tc.mutate(&in)
			withIn := parent.Clone()
			withIn.AddIncomingTableLink(in)
			_, _, err := FinalizeOnlineDDL(started, jid, []Descriptor{withIn}, opt.None[types.NominalTarget]())
			assertErrorContains(t, err, tc.want)
			_, _, err = AbortOnlineDDL(started, jid, []Descriptor{withIn})
			assertErrorContains(t, err, tc.want)
		})
	}
}

func TestOnlineDDLPeerIDs(t *testing.T) {
	jid := mustJobID(t, "01947c00-0000-7000-8000-000000000080")

	t.Run("rebuild_unique_peers_and_self_dedup", func(t *testing.T) {
		parent := accounts(t, 200)
		oldUID, err := parent.AddUnique("u_owner", []ColumnID{2})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := parent.AddUnique("u_balance", []ColumnID{3}); err != nil {
			t.Fatal(err)
		}
		otherUID := parent.Uniques[1].ID
		// Self-link targeting oldUID must be excluded.
		parent.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindTable, Table: parent.ID, Link: 1,
			TableName: "public.parent", LinkName: "self_l", Enforced: true, TargetUnique: oldUID,
		})
		// Duplicate child Table links targeting oldUID must be deduplicated.
		parent.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindTable, Table: 201, Link: 1,
			TableName: "public.child_t", LinkName: "t_l1", Enforced: true, TargetUnique: oldUID,
		})
		parent.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindTable, Table: 201, Link: 2,
			TableName: "public.child_t", LinkName: "t_l2", Enforced: true, TargetUnique: oldUID,
		})
		// Stream and Queue peers targeting oldUID.
		parent.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindStream, Table: 202, Link: 1,
			TableName: "public.child_s", LinkName: "s_l", Enforced: false, TargetUnique: oldUID,
		})
		parent.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindQueue, Table: 203, Link: 1,
			TableName: "public.child_q", LinkName: "q_l", Enforced: false, TargetUnique: oldUID,
		})
		// Unrelated peer targeting a different unique must be excluded.
		parent.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindTable, Table: 204, Link: 1,
			TableName: "public.other", LinkName: "o_l", Enforced: true, TargetUnique: otherUID,
		})
		started, err := BeginOnlineDDL(parent, jid, StartRebuildKey{
			Target:     RebuildUniqueTarget{ConstraintID: oldUID},
			KeyVersion: KeyVersion1,
		})
		if err != nil {
			t.Fatal(err)
		}
		got, err := OnlineDDLPeerIDs(started, jid)
		if err != nil {
			t.Fatal(err)
		}
		want := []ObjectID{201, 202, 203}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("OnlineDDLPeerIDs(rebuild unique) = %v, want %v", got, want)
		}
	})

	t.Run("add_link_remote_and_self", func(t *testing.T) {
		parent := accounts(t, 210)
		child := accounts(t, 211)
		if _, err := child.AddIndex(2); err != nil {
			t.Fatal(err)
		}
		remote, err := BeginOnlineDDL(child, jid, StartAddLink{Link: Link{
			Name: "p_l", Columns: []ColumnID{2}, TargetTable: parent.ID,
			TargetSchema: "public", TargetName: "parent", Enforced: true,
		}})
		if err != nil {
			t.Fatal(err)
		}
		got, err := OnlineDDLPeerIDs(remote, jid)
		if err != nil || !reflect.DeepEqual(got, []ObjectID{parent.ID}) {
			t.Fatalf("OnlineDDLPeerIDs(remote add_link) = (%v, %v), want ([%d], nil)", got, err, parent.ID)
		}

		selfChild := accounts(t, 212)
		if _, err := selfChild.AddIndex(2); err != nil {
			t.Fatal(err)
		}
		self, err := BeginOnlineDDL(selfChild, jid, StartAddLink{Link: Link{
			Name: "self_l", Columns: []ColumnID{2}, TargetTable: selfChild.ID,
			TargetSchema: "public", TargetName: "self", Enforced: true,
		}})
		if err != nil {
			t.Fatal(err)
		}
		got, err = OnlineDDLPeerIDs(self, jid)
		if err != nil || len(got) != 0 {
			t.Fatalf("OnlineDDLPeerIDs(self add_link) = (%v, %v), want (empty, nil)", got, err)
		}
	})

	t.Run("add_index_add_unique_and_rebuild_index_return_empty", func(t *testing.T) {
		base := accounts(t, 220)
		addIx, err := BeginOnlineDDL(base, jid, StartAddIndex{Column: 2, KeyVersion: KeyVersion1})
		if err != nil {
			t.Fatal(err)
		}
		if got, err := OnlineDDLPeerIDs(addIx, jid); err != nil || len(got) != 0 {
			t.Fatalf("OnlineDDLPeerIDs(add_index) = (%v, %v), want empty", got, err)
		}
		addU, err := BeginOnlineDDL(base, jid, StartAddUnique{Name: "u_owner", Columns: []ColumnID{2}, KeyVersion: KeyVersion1})
		if err != nil {
			t.Fatal(err)
		}
		if got, err := OnlineDDLPeerIDs(addU, jid); err != nil || len(got) != 0 {
			t.Fatalf("OnlineDDLPeerIDs(add_unique) = (%v, %v), want empty", got, err)
		}
		withIx := base.Clone()
		ixID, err := withIx.AddIndex(2)
		if err != nil {
			t.Fatal(err)
		}
		rebIx, err := BeginOnlineDDL(withIx, jid, StartRebuildKey{Target: RebuildIndexTarget{IndexID: ixID}, KeyVersion: KeyVersion1})
		if err != nil {
			t.Fatal(err)
		}
		if got, err := OnlineDDLPeerIDs(rebIx, jid); err != nil || len(got) != 0 {
			t.Fatalf("OnlineDDLPeerIDs(rebuild_index) = (%v, %v), want empty", got, err)
		}
	})

	t.Run("errors", func(t *testing.T) {
		base := accounts(t, 230)
		if _, err := OnlineDDLPeerIDs(nil, jid); err == nil {
			t.Fatal("OnlineDDLPeerIDs(nil, jid) succeeded, want error")
		}
		if _, err := OnlineDDLPeerIDs(base, ids.JobID{}); err == nil {
			t.Fatal("OnlineDDLPeerIDs(base, zero) succeeded, want error")
		}
		if _, err := OnlineDDLPeerIDs(base, jid); err == nil {
			t.Fatal("OnlineDDLPeerIDs(missing job) succeeded, want error")
		}

		// Missing link on PendingAddLink.
		missLink := base.Clone()
		missLink.PendingDDL = []PendingDDL{PendingAddLink{
			Header: PendingDDLHeader{JobID: jid, Stage: StageWriteOnly},
			LinkID: 99,
		}}
		assertErrorContains(t, func() error { _, e := OnlineDDLPeerIDs(missLink, jid); return e }(), "link 99 not found")

		// Zero TargetTable on PendingAddLink.
		zeroTarget := base.Clone()
		zeroTarget.MaxLinkID = 1
		zeroTarget.Links = []Link{{ID: 1, Name: "bad", Columns: []ColumnID{2}, TargetTable: 0, Enforced: true, Stage: StageWriteOnly}}
		zeroTarget.PendingDDL = []PendingDDL{PendingAddLink{
			Header: PendingDDLHeader{JobID: jid, Stage: StageWriteOnly},
			LinkID: 1,
		}}
		assertErrorContains(t, func() error { _, e := OnlineDDLPeerIDs(zeroTarget, jid); return e }(), "zero target table")

		// Nil target on PendingRebuildKey.
		nilTarget := base.Clone()
		nilTarget.PendingDDL = []PendingDDL{PendingRebuildKey{
			Header: PendingDDLHeader{JobID: jid, Stage: StageDeleteOnly},
		}}
		assertErrorContains(t, func() error { _, e := OnlineDDLPeerIDs(nilTarget, jid); return e }(), "nil target")

		// Missing shadow unique counterpart.
		missShadowU := base.Clone()
		missShadowU.PendingDDL = []PendingDDL{PendingRebuildKey{
			Header:     PendingDDLHeader{JobID: jid, Stage: StageDeleteOnly},
			Target:     RebuildUniqueTarget{ConstraintID: 99},
			KeyVersion: KeyVersion1,
		}}
		assertErrorContains(t, func() error { _, e := OnlineDDLPeerIDs(missShadowU, jid); return e }(), "shadow unique constraint 99 not found")

		// Missing public unique counterpart.
		missPubU := base.Clone()
		missPubU.MaxConstraintID = 2
		missPubU.Uniques = []Unique{{ID: 2, Name: "u_owner", Columns: []ColumnID{2}, KeyVersion: KeyVersion1, Stage: StageDeleteOnly}}
		missPubU.PendingDDL = []PendingDDL{PendingRebuildKey{
			Header:     PendingDDLHeader{JobID: jid, Stage: StageDeleteOnly},
			Target:     RebuildUniqueTarget{ConstraintID: 2},
			KeyVersion: KeyVersion1,
		}}
		assertErrorContains(t, func() error { _, e := OnlineDDLPeerIDs(missPubU, jid); return e }(), "public unique constraint for shadow 2 not found")

		// Missing public index counterpart.
		missPubIx := base.Clone()
		missPubIx.MaxIndexID = 1
		missPubIx.Indexes = []Index{{ID: 1, Column: 2, KeyVersion: KeyVersion1, Stage: StageDeleteOnly}}
		missPubIx.PendingDDL = []PendingDDL{PendingRebuildKey{
			Header:     PendingDDLHeader{JobID: jid, Stage: StageDeleteOnly},
			Target:     RebuildIndexTarget{IndexID: 1},
			KeyVersion: KeyVersion1,
		}}
		assertErrorContains(t, func() error { _, e := OnlineDDLPeerIDs(missPubIx, jid); return e }(), "public index for shadow index 1 not found")

		// Zero table ID in incoming link targeting rebuilt old unique.
		zeroIn := base.Clone()
		oldUID, err := zeroIn.AddUnique("u_owner", []ColumnID{2})
		if err != nil {
			t.Fatal(err)
		}
		zeroIn.AddIncomingTableLink(IncomingTableLink{
			ChildKind: KindTable, Table: 0, Link: 1,
			TableName: "public.bad", LinkName: "bad_l", Enforced: true, TargetUnique: oldUID,
		})
		zeroIn.MaxConstraintID++
		shadowUID := zeroIn.MaxConstraintID
		zeroIn.Uniques = append(zeroIn.Uniques, Unique{ID: shadowUID, Name: "u_owner", Columns: []ColumnID{2}, KeyVersion: KeyVersion1, Stage: StageDeleteOnly})
		zeroIn.PendingDDL = []PendingDDL{PendingRebuildKey{
			Header:     PendingDDLHeader{JobID: jid, Stage: StageDeleteOnly},
			Target:     RebuildUniqueTarget{ConstraintID: shadowUID},
			KeyVersion: KeyVersion1,
		}}
		assertErrorContains(t, func() error { _, e := OnlineDDLPeerIDs(zeroIn, jid); return e }(), "zero table ID")
	})
}
