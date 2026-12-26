package ddl

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func testAcct(t *testing.T) *account.Statement {
	t.Helper()
	return account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
}

func setupDeleteHookTarget(t *testing.T, tx *memTxn, nsID catalog.ObjectID, nsName, stName, qName string) (st *catalog.Stream, q *catalog.Queue) {
	t.Helper()
	st = catalog.NewStream(200)
	if err := CreateStream(tx, nsID, stName, nsName+"."+stName, st); err != nil {
		t.Fatal(err)
	}
	q = &catalog.Queue{
		ID: 201,
		DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight:      opt.Some[uint64](16),
			AckWait:          30_000_000,
			MaxDeliver:       20,
			MaxDefer:         100,
			RetryDelayMin:    1_000_000,
			RetryDelayMax:    300_000_000,
			CompletedMaxAge:  opt.Some(catalog.ConsumerCompletedMaxAgeDefaultMicros),
			CompletedMaxSize: opt.Some(catalog.CompletedMaxSizeDefaultBytes),
		},
	}
	if err := CreateQueue(tx, nsID, qName, nsName+"."+qName, q); err != nil {
		t.Fatal(err)
	}
	return st, q
}

func TestDeleteHookLifecycleAndDependencies(t *testing.T) {
	tx := newMemTxn()
	nsA, nsB := catalog.ObjectID(10), catalog.ObjectID(11)
	if err := CreateNamespace(tx, "a", &catalog.Namespace{ID: nsA}); err != nil {
		t.Fatal(err)
	}
	if err := CreateNamespace(tx, "b", &catalog.Namespace{ID: nsB}); err != nil {
		t.Fatal(err)
	}
	st, q := setupDeleteHookTarget(t, tx, nsA, "a", "ev", "jobs")
	// Attach a Consumer to st so we verify CASCADE on DropStream does not drop it when a hook blocks the drop.
	stWithConsumer := st.Clone()
	stWithConsumer.Consumers = []catalog.AttachedConsumer{{ID: 250, Namespace: nsA, Schema: "a", Name: "c1"}}
	if err := putDefinition(tx, stWithConsumer, "a.ev"); err != nil {
		t.Fatal(err)
	}

	tbl := catalog.NewTable(300)
	idCol, _ := tbl.AddColumn("id", types.Of(types.Int64))
	_ = tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{idCol})
	_, err := catalog.AddOnDeleteEmit(tbl, catalog.OnDeleteEmit{Name: "h_st", Target: catalog.StreamTarget{ID: st.ID}, Stage: catalog.StagePublic})
	if err != nil {
		t.Fatal(err)
	}
	_, err = catalog.AddOnDeleteEmit(tbl, catalog.OnDeleteEmit{Name: "h_q", Target: catalog.QueueTarget{ID: q.ID}, Stage: catalog.StagePublic})
	if err != nil {
		t.Fatal(err)
	}
	if err := CreateTable(tx, nsB, "items", "b.items", tbl); err != nil {
		t.Fatal(err)
	}

	// IncomingDeleteHooks must be populated on both Stream and Queue.
	gotSt, _ := streamDef(tx, st.ID)
	if len(gotSt.IncomingDeleteHooks) != 1 || gotSt.IncomingDeleteHooks[0].Table != tbl.ID || gotSt.IncomingDeleteHooks[0].Hook != 1 {
		t.Fatalf("Stream IncomingDeleteHooks = %+v", gotSt.IncomingDeleteHooks)
	}
	gotQDesc, _, _ := catalog.Get(unnamed(tx)).Descriptor(q.ID)
	gotQ := gotQDesc.(*catalog.Queue)
	if len(gotQ.IncomingDeleteHooks) != 1 || gotQ.IncomingDeleteHooks[0].Table != tbl.ID || gotQ.IncomingDeleteHooks[0].Hook != 2 {
		t.Fatalf("Queue IncomingDeleteHooks = %+v", gotQ.IncomingDeleteHooks)
	}

	// DropStream (with and without CASCADE) and DropQueue fail with DEPENDENTS_EXIST (objectType = TABLE, objectName = b.items).
	wantMeta := map[string]string{"objectType": catalog.ObjectTable, "objectName": "b.items"}
	wantDDLError(t, "DropStream no cascade", DropStream(tx, nsA, "ev", "a.ev", st.ID, false), reasons.DependentsExist, wantMeta)
	wantDDLError(t, "DropStream cascade", DropStream(tx, nsA, "ev", "a.ev", st.ID, true), reasons.DependentsExist, wantMeta)
	wantDDLError(t, "DropQueue", DropQueue(tx, nsA, "jobs", "a.jobs", q.ID), reasons.DependentsExist, wantMeta)
	// Cross-schema DROP SCHEMA a CASCADE fails with DEPENDENTS_EXIST pointing at b.items.
	_, err = DropNamespace(tx, testAcct(t), nsA, "a", true)
	wantDDLError(t, "DropNamespace cross-schema cascade", err, reasons.DependentsExist, wantMeta)
	// Attached consumer was NOT dropped when DropStream(..., true) failed.
	gotStAfter, _ := streamDef(tx, st.ID)
	if len(gotStAfter.Consumers) != 1 {
		t.Fatalf("DropStream cascade failure lost consumer: %+v", gotStAfter.Consumers)
	}

	// AlterTable dropping h_st removes its IncomingDeleteHook and permits DropStream.
	afterDropHook := tbl.Clone()
	afterDropHook.OnDeleteEmits = slices.Delete(afterDropHook.OnDeleteEmits, 0, 1)
	if err := AlterTable(tx, tbl, afterDropHook, "b.items", nil, nil); err != nil {
		t.Fatalf("AlterTable drop h_st: %v", err)
	}
	gotStAfter, _ = streamDef(tx, st.ID)
	if len(gotStAfter.IncomingDeleteHooks) != 0 {
		t.Fatalf("Stream still holds IncomingDeleteHooks after hook drop: %+v", gotStAfter.IncomingDeleteHooks)
	}
	if err := DropStream(tx, nsA, "ev", "a.ev", st.ID, true); err != nil {
		t.Fatalf("DropStream after hook drop: %v", err)
	}

	// DropTable removes remaining IncomingDeleteHook on Queue q and permits DropQueue.
	if _, err := DropTable(tx, nsB, "items", "b.items", tbl.ID, false); err != nil {
		t.Fatalf("DropTable: %v", err)
	}
	gotQDesc, _, _ = catalog.Get(unnamed(tx)).Descriptor(q.ID)
	if hooks := gotQDesc.(*catalog.Queue).IncomingDeleteHooks; len(hooks) != 0 {
		t.Fatalf("Queue still holds IncomingDeleteHooks after DropTable: %+v", hooks)
	}
	if err := DropQueue(tx, nsA, "jobs", "a.jobs", q.ID); err != nil {
		t.Fatalf("DropQueue after DropTable: %v", err)
	}
}

func TestDropSchemaCascadeCoDropsTableAndHookTarget(t *testing.T) {
	tx := newMemTxn()
	nsA := catalog.ObjectID(20)
	if err := CreateNamespace(tx, "app", &catalog.Namespace{ID: nsA}); err != nil {
		t.Fatal(err)
	}
	st, q := setupDeleteHookTarget(t, tx, nsA, "app", "ev", "jobs")
	tbl := catalog.NewTable(310)
	idCol, _ := tbl.AddColumn("id", types.Of(types.Int64))
	_ = tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{idCol})
	_, _ = catalog.AddOnDeleteEmit(tbl, catalog.OnDeleteEmit{Name: "h_st", Target: catalog.StreamTarget{ID: st.ID}, Stage: catalog.StagePublic})
	_, _ = catalog.AddOnDeleteEmit(tbl, catalog.OnDeleteEmit{Name: "h_q", Target: catalog.QueueTarget{ID: q.ID}, Stage: catalog.StagePublic})
	if err := CreateTable(tx, nsA, "items", "app.items", tbl); err != nil {
		t.Fatal(err)
	}
	if _, err := DropNamespace(tx, testAcct(t), nsA, "app", true); err != nil {
		t.Fatalf("DROP SCHEMA app CASCADE co-drop failed: %v", err)
	}
}
