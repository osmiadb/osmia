package txn

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func hookTableDef(t *testing.T, id catalog.ObjectID, hooks ...catalog.OnDeleteEmit) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	if _, err := tbl.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{tbl.Columns[0].ID}); err != nil {
		t.Fatal(err)
	}
	for _, h := range hooks {
		if _, err := catalog.AddOnDeleteEmit(tbl, h); err != nil {
			t.Fatal(err)
		}
	}
	return tbl
}

func hookSnapshot(t *testing.T, lsn logentry.LSN, defs ...*catalog.Table) *memSnapshot {
	t.Helper()
	kv := make([]string, 0, len(defs)*2)
	for _, d := range defs {
		enc, err := catalog.EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		kv = append(kv, string(catalog.DescriptorKey(d.ID)), string(enc))
	}
	return newSnapshot(lsn, kv...)
}

func TestDeletedTablesSavepointAndHookSetConflict(t *testing.T) {
	h1 := catalog.OnDeleteEmit{Name: "h1", Target: catalog.QueueTarget{ID: 50}, Stage: catalog.StagePublic}
	h2 := catalog.OnDeleteEmit{Name: "h2", Target: catalog.QueueTarget{ID: 51}, Stage: catalog.StageWriteOnly}
	t1Snap := hookTableDef(t, 10, h1)
	t2Snap := hookTableDef(t, 20, h2)
	jid, err := ids.ParseJobID("019512ef-0000-7000-8000-0000000000dd")
	if err != nil {
		t.Fatal(err)
	}
	t2Snap.PendingDDL = []catalog.PendingDDL{catalog.PendingAddOnDelete{
		Header: catalog.PendingDDLHeader{JobID: jid, Stage: catalog.StageWriteOnly},
		HookID: t2Snap.OnDeleteEmits[0].ID,
	}}
	t3Snap := hookTableDef(t, 30, h1)

	tx := New(hookSnapshot(t, 1, t1Snap, t2Snap, t3Snap), &counter{}, request(t))
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	// INSERT/UPDATE only on t3 must not conflict on hook-set change.
	tx.UseTable(30, "public", "t3", qualifiedIdent("public.t3"))
	if err := tx.PutRow([]byte("\x7ft3#1"), []byte("v"), fromRows{def: t3Snap}); err != nil {
		t.Fatal(err)
	}

	// Step 1: Delete t2 inside a savepoint and roll it back.
	if _, err := tx.BeginStatement(1); err != nil {
		t.Fatal(err)
	}
	sp, err := tx.Savepoint()
	if err != nil {
		t.Fatal(err)
	}
	tx.UseTable(20, "public", "t2", qualifiedIdent("public.t2"))
	if err := tx.DeleteRow([]byte("\x7ft2#1"), fromRows{def: t2Snap}); err != nil {
		t.Fatal(err)
	}
	sp.Rollback()

	// Step 2: Delete t1 PK 1, then re-insert the same PK 1 in step 3.
	if _, err := tx.BeginStatement(2); err != nil {
		t.Fatal(err)
	}
	tx.UseTable(10, "public", "t1", qualifiedIdent("public.t1"))
	if err := tx.DeleteRow([]byte("\x7ft1#1"), fromRows{def: t1Snap}); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.BeginStatement(3); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutRow([]byte("\x7ft1#1"), []byte("new"), fromRows{def: t1Snap}); err != nil {
		t.Fatal(err)
	}

	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request = (%v, %v), want nil", failure, err)
	}

	// Changing hooks on t2 (rolled back) and t3 (put-only) must not conflict.
	t2Changed := hookTableDef(t, 20)
	t3Changed := hookTableDef(t, 30)
	clean := hookSnapshot(t, 2, t1Snap, t2Changed, t3Changed)
	if _, err := tx.BuildAgain(req, clean, clean.Catalog(), &changeRecorder{}); err != nil {
		t.Fatalf("BuildAgain with only rolled-back t2 and put-only t3 changed = %v, want nil", err)
	}

	// Dropping the hook on t1 must conflict at step 2 even though PK 1 was re-inserted.
	t1Dropped := hookTableDef(t, 10)
	dropped := hookSnapshot(t, 3, t1Dropped, t2Changed, t3Changed)
	_, err = tx.BuildAgain(req, dropped, dropped.Catalog(), &changeRecorder{})
	dc, ok := errors.AsType[DefinitionChanged](err)
	if !ok {
		t.Fatalf("BuildAgain after DROP ON DELETE on t1 = %v, want DefinitionChanged", err)
	}
	if dc.Read.Step != 2 || !dc.Read.InStep || dc.Read.Name.Schema != "public" || dc.Read.Name.Object != "t1" {
		t.Fatalf("DefinitionChanged.Read = %+v, want step=2 public.t1", dc.Read)
	}

	// Stage transition (WRITE_ONLY -> PUBLIC) on t2 when actually deleted must also conflict.
	tx2 := New(hookSnapshot(t, 1, t2Snap), &counter{}, request(t))
	if _, err := tx2.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	tx2.UseTable(20, "public", "t2", qualifiedIdent("public.t2"))
	if err := tx2.DeleteRow([]byte("\x7ft2#1"), fromRows{def: t2Snap}); err != nil {
		t.Fatal(err)
	}
	req2, failure, err := tx2.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request2 = (%v, %v), want nil", failure, err)
	}
	t2Promoted := t2Snap.Clone()
	t2Promoted.OnDeleteEmits[0].Stage = catalog.StagePublic
	t2Promoted.PendingDDL = nil
	promoted := hookSnapshot(t, 2, t2Promoted)
	if _, err := tx2.BuildAgain(req2, promoted, promoted.Catalog(), &changeRecorder{}); func() bool { _, ok := errors.AsType[DefinitionChanged](err); return !ok }() {
		t.Fatalf("BuildAgain after WRITE_ONLY->PUBLIC transition = %v, want DefinitionChanged", err)
	}

	// Subsequent delete on an already-recorded table preserves the first delete step.
	if _, err := tx.BeginStatement(5); err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteRow([]byte("\x7ft1#2"), fromRows{def: t1Snap}); err != nil {
		t.Fatal(err)
	}
	if got := tx.schema.deletedTables[10].step; got != 2 {
		t.Fatalf("deletedTables[10].step = %d, want preserved earliest step 2", got)
	}
}
