package txn

import (
	"bytes"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestUseTypeRecordsDefinitionReadWithTypeMetadata(t *testing.T) {
	tx := New(newSnapshot(3), &counter{}, request(t))
	if _, err := tx.BeginStatement(2); err != nil {
		t.Fatal(err)
	}
	tx.UseObject(42, catalog.KindType, "public", "task_id", qualifiedIdent("public.task_id"))
	tx.UseObject(42, catalog.KindType, "public", "task_id", qualifiedIdent("public.task_id")) // duplicate is deduplicated
	if err := tx.Put([]byte("\x7fx"), []byte("v")); err != nil {
		t.Fatal(err)
	}

	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request() = %v, %v, want success", failure, err)
	}
	wantKey := catalog.DescriptorKey(42)
	idx := -1
	for i, r := range req.Reads {
		if bytes.Equal(r.Lower, wantKey) {
			idx = i
			break
		}
	}
	if idx < 0 {
		t.Fatalf("Request().Reads has no descriptor read for type 42")
	}
	c := tx.Conflicted(idx)
	if !c.InStep || c.Step != 2 || !c.Named {
		t.Fatalf("Conflicted(%d) = %+v, want Step=2 Named=true", idx, c)
	}
	if c.Name.ObjectType != catalog.ObjectNominalType || c.Name.Schema != "public" || c.Name.Object != "task_id" || !c.Name.Definition {
		t.Errorf("Conflicted(%d).Name = %+v, want ObjectType=TYPE Schema=public Object=task_id Definition=true", idx, c.Name)
	}
}

func TestBuildAgainConflictsWhenUsedLinkIsDropped(t *testing.T) {
	child := tableOf(t, 7, 2)
	linkID, err := child.AddLink(catalog.Link{Name: "parent", Columns: []catalog.ColumnID{2}, TargetTable: 8, TargetSchema: "public", TargetName: "parents", Enforced: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	childEncoded, err := catalog.EncodeDescriptor(child)
	if err != nil {
		t.Fatal(err)
	}
	childDropped := child.Clone()
	childDropped.Links = nil
	childDropped.Indexes = nil
	childDroppedEncoded, err := catalog.EncodeDescriptor(childDropped)
	if err != nil {
		t.Fatal(err)
	}

	snap := newSnapshot(3, string(catalog.DescriptorKey(7)), string(childEncoded))
	tx := New(snap, &counter{}, request(t))
	if _, err := tx.BeginStatement(1); err != nil {
		t.Fatal(err)
	}
	tx.UseObject(7, catalog.KindTable, "public", "children", qualifiedIdent("public.children"))
	tx.UseLink(7, linkID, "public.children", "parent", qualifiedIdent("public.children.parent"))
	if err := tx.Put([]byte("\x7fx"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request() = %v, %v, want success", failure, err)
	}

	// Same link still present: BuildAgain succeeds.
	sameSnap := newSnapshot(4, string(catalog.DescriptorKey(7)), string(childEncoded))
	if _, err := tx.BuildAgain(req, sameSnap, sameSnap.Catalog(), &changeRecorder{}); err != nil {
		t.Fatalf("BuildAgain with link still present = %v, want nil", err)
	}

	// Link dropped: BuildAgain returns DefinitionChanged naming the link.
	laterSnap := newSnapshot(5, string(catalog.DescriptorKey(7)), string(childDroppedEncoded))
	_, err = tx.BuildAgain(req, laterSnap, laterSnap.Catalog(), &changeRecorder{})
	d, ok := errors.AsType[DefinitionChanged](err)
	if !ok {
		t.Fatalf("BuildAgain after DROP LINK = %v, want DefinitionChanged", err)
	}
	if !d.Read.Named || !d.Read.InStep || d.Read.Step != 1 {
		t.Fatalf("DefinitionChanged.Read = %+v, want Step=1 Named=true", d.Read)
	}
	if d.Read.Name.ObjectType != catalog.ObjectLink || d.Read.Name.Object != "children.parent" || d.Read.Name.Schema != "public" || !d.Read.Name.Definition {
		t.Errorf("DefinitionChanged.Read.Name = %+v, want ObjectType=LINK Schema=public Object=children.parent", d.Read.Name)
	}
}

func TestBuildAgainConflictsWhenNominalColumnChangesToBase(t *testing.T) {
	nom := types.NominalOf(types.NominalTarget{ID: 42, Schema: "public", Name: "task_id"}, types.Of(types.Int64))
	oldTbl := catalog.NewTable(7)
	if _, err := oldTbl.AddColumn("id", nom); err != nil {
		t.Fatal(err)
	}
	if err := oldTbl.SetPrimaryKey("_pk", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	newTbl := oldTbl.Clone()
	newTbl.Columns[0].Type = types.Of(types.Int64)

	oldEnc, err := catalog.EncodeDescriptor(oldTbl)
	if err != nil {
		t.Fatal(err)
	}
	newEnc, err := catalog.EncodeDescriptor(newTbl)
	if err != nil {
		t.Fatal(err)
	}
	tx := New(newSnapshot(3, string(catalog.DescriptorKey(7)), string(oldEnc)), &counter{}, request(t))
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	tx.UseObject(7, catalog.KindTable, "public", "tasks", qualifiedIdent("public.tasks"))
	tx.UseColumns(oldTbl.ID, oldTbl.Columns, "public", "tasks", qualifiedIdent("public.tasks"), ColumnUse{Read: []catalog.ColumnID{1}})
	if err := tx.Put([]byte("\x7fx"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request() = %v, %v, want success", failure, err)
	}
	later := newSnapshot(4, string(catalog.DescriptorKey(7)), string(newEnc))
	_, err = tx.BuildAgain(req, later, later.Catalog(), &changeRecorder{})
	d, ok := errors.AsType[DefinitionChanged](err)
	if !ok {
		t.Fatalf("BuildAgain after nominal->base SET DATA TYPE = %v, want DefinitionChanged", err)
	}
	if !d.Read.Named || d.Read.Name.Schema != "public" || d.Read.Name.Object != "tasks" {
		t.Errorf("DefinitionChanged.Read = %+v, want public.tasks", d.Read)
	}
}

func TestDeferAndRunDDLChecks(t *testing.T) {
	tx := New(newSnapshot(3), &counter{}, request(t))
	sentinel := errors.New("mismatch")
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	tx.DeferDDLCheck(func(catalog.Reader) error { return nil })
	if _, err := tx.BeginStatement(2); err != nil {
		t.Fatal(err)
	}
	tx.DeferDDLCheck(func(catalog.Reader) error { return sentinel })

	step, err := tx.RunDDLChecks()
	if !errors.Is(err, sentinel) || step != 2 {
		t.Fatalf("RunDDLChecks() = (%d, %v), want (2, %v)", step, err, sentinel)
	}
}
