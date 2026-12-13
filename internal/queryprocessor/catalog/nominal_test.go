package catalog

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestNominalTypeDescriptorAndUsers(t *testing.T) {
	nt := &NominalType{ID: 42, Base: types.Of(types.UUID)}
	nt.AddUser(TypeUser{Table: 20, Column: 3, TableName: "public.b"})
	nt.AddUser(TypeUser{Table: 10, Column: 2, TableName: "public.a"})
	nt.AddUser(TypeUser{Table: 10, Column: 1, TableName: "public.a"})
	nt.AddUser(TypeUser{Table: 10, Column: 2, TableName: "public.a_renamed"}) // updates name in place
	wantUsers := []TypeUser{
		{Table: 10, Column: 1, TableName: "public.a"},
		{Table: 10, Column: 2, TableName: "public.a_renamed"},
		{Table: 20, Column: 3, TableName: "public.b"},
	}
	if !slices.Equal(nt.Users, wantUsers) {
		t.Fatalf("Users = %+v, want %+v", nt.Users, wantUsers)
	}

	raw, err := EncodeDescriptor(nt)
	if err != nil {
		t.Fatalf("EncodeDescriptor: %v", err)
	}
	dec, err := DecodeDescriptor(42, raw)
	if err != nil {
		t.Fatalf("DecodeDescriptor: %v", err)
	}
	got, ok := dec.(*NominalType)
	if !ok {
		t.Fatalf("decoded type = %T, want *NominalType", dec)
	}
	if got.ID != 42 || !got.Base.Identical(types.Of(types.UUID)) || !slices.Equal(got.Users, wantUsers) {
		t.Errorf("decoded NominalType = %+v, want %+v", got, nt)
	}

	// Clone does not alias Users.
	cl := nt.Clone()
	cl.RemoveTableUsers(10)
	if len(cl.Users) != 1 || cl.Users[0] != (TypeUser{Table: 20, Column: 3, TableName: "public.b"}) {
		t.Errorf("after RemoveTableUsers(10): %+v", cl.Users)
	}
	if len(nt.Users) != 3 {
		t.Error("Clone aliased Users slice")
	}
	cl.RemoveUser(20, 3)
	if len(cl.Users) != 0 {
		t.Errorf("after RemoveUser: %+v", cl.Users)
	}

	// NameTarget round-trip for KindType.
	target := NameTarget{Kind: KindType, ID: 42}
	encodedTarget, err := EncodeNameTarget(target)
	if err != nil {
		t.Fatalf("EncodeNameTarget: %v", err)
	}
	if gotTarget, err := DecodeNameTarget(encodedTarget); err != nil || gotTarget != target {
		t.Errorf("KindType NameTarget round-trip = (%+v, %v), want %+v", gotTarget, err, target)
	}

	// Validation rejects invalid nominal types.
	bad := []*NominalType{
		{ID: 0, Base: int64Type},
		{ID: 1, Base: types.Of(types.JSON)},
		{ID: 1, Base: nullInt64},
		{ID: 1, Base: types.NominalOf(types.NominalTarget{ID: 9, Schema: "public", Name: "x"}, int64Type)},
		{ID: 1, Base: int64Type, Users: []TypeUser{{Table: 0, Column: 1, TableName: "public.a"}}},
		{ID: 1, Base: int64Type, Users: []TypeUser{{Table: 1, Column: 1, TableName: ""}}},
		{ID: 1, Base: int64Type, Users: []TypeUser{{Table: 2, Column: 1, TableName: "public.b"}, {Table: 1, Column: 1, TableName: "public.a"}}},
		{ID: 1, Base: int64Type, Users: []TypeUser{{Table: 1, Column: 1, TableName: "public.a"}, {Table: 1, Column: 1, TableName: "public.a"}}},
		{ID: 1, Base: boolType, IsTenant: true},
		{ID: 1, Base: types.Of(types.Timestamp), IsTenant: true},
	}
	for i, b := range bad {
		if _, err := EncodeDescriptor(b); err == nil {
			t.Errorf("bad NominalType[%d] encoded without error", i)
		}
	}
}

// A tenant type over each base type that a tenant type takes decodes to
// itself, and a column of it keeps IsTenant.
func TestTenantTypeDescriptorKeepsIsTenant(t *testing.T) {
	for _, k := range []types.Kind{types.String, types.UUID, types.Int64, types.Uint64} {
		nt := &NominalType{ID: 42, Base: types.Of(k), IsTenant: true}
		raw, err := EncodeDescriptor(nt)
		if err != nil {
			t.Fatalf("EncodeDescriptor of a tenant type over %s: %v", k, err)
		}
		dec, err := DecodeDescriptor(42, raw)
		if err != nil {
			t.Fatal(err)
		}
		if got := dec.(*NominalType); !got.IsTenant || !got.Base.Identical(types.Of(k)) {
			t.Errorf("the tenant type over %s decodes to %+v", k, got)
		}
	}
	tbl := withTenant(accounts(t, 6), 2, 40)
	got := mustDecodeTable(t, 6, mustEncode(t, tbl))
	if c := got.Columns[1].Type; c.Kind() != types.Nominal || !c.NominalTarget().IsTenant || got.TenantType != 40 || got.Scope() != ScopeTenant {
		t.Errorf("the tenant column decodes to %s, tenant type %d, scope %d", c, got.TenantType, got.Scope())
	}
	if s := accounts(t, 5).Scope(); s != ScopeGlobal {
		t.Errorf("the scope of a table without TENANT KEY and SHARED = %d, want ScopeGlobal", s)
	}
	shared := accounts(t, 5)
	shared.Shared = true
	if s := shared.Scope(); s != ScopeShared {
		t.Errorf("the scope of a SHARED table = %d, want ScopeShared", s)
	}
}

func TestTableNominalColumnsSharedLinksAndAutoIndexes(t *testing.T) {
	taskID := types.NominalOf(types.NominalTarget{ID: 100, Schema: "public", Name: "task_id"}, types.Of(types.UUID))
	planID := types.NominalOf(types.NominalTarget{ID: 101, Schema: "public", Name: "plan_id"}, stringType)

	// Shared table with nominal column types (including inside Nullable, Array, Struct, Map).
	sharedTbl := NewTable(200)
	sharedTbl.Shared = true
	if _, err := sharedTbl.AddColumn("plan", planID); err != nil {
		t.Fatal(err)
	}
	if _, err := sharedTbl.AddColumn("tags", typestest.Must(types.ArrayOf(taskID))); err != nil {
		t.Fatal(err)
	}
	if _, err := sharedTbl.AddColumn("meta", typestest.Must(types.MapOf(planID, taskID))); err != nil {
		t.Fatal(err)
	}
	if _, err := sharedTbl.AddColumn("info", typestest.Must(types.StructOf([]types.Field{
		{Name: "t", Type: typestest.Nullable(taskID)},
	}))); err != nil {
		t.Fatal(err)
	}
	if err := sharedTbl.SetPrimaryKey("shared_pk", []ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	raw, err := EncodeDescriptor(sharedTbl)
	if err != nil {
		t.Fatalf("EncodeDescriptor(sharedTbl): %v", err)
	}
	gotShared := mustDecodeTable(t, 200, raw)
	if !gotShared.Shared {
		t.Error("decoded sharedTbl.Shared = false, want true")
	}
	if !gotShared.Columns[0].Type.Identical(planID) || gotShared.Columns[0].Type.NominalTarget().Schema != "public" || gotShared.Columns[0].Type.NominalTarget().Name != "plan_id" {
		t.Errorf("decoded nominal column = %s (%+v)", gotShared.Columns[0].Type, gotShared.Columns[0].Type.NominalTarget())
	}

	// Table with composite PK, PK-prefix link, non-PK-prefix composite link, and shared explicit+auto index.
	child := NewTable(201)
	for _, c := range []struct {
		name string
		typ  types.Type
	}{
		{"a", int64Type},
		{"b", int64Type},
		{"c", int64Type},
		{"x", planID},
		{"y", taskID},
	} {
		if _, err := child.AddColumn(c.name, c.typ); err != nil {
			t.Fatal(err)
		}
	}
	if err := child.SetPrimaryKey("child_pk", []ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	// PK-prefix link (a, b): needs no auto-index.
	if _, err := child.AddLink("pk_link", []ColumnID{1, 2}, 200, "public", "parent1"); err != nil {
		t.Fatal(err)
	}
	// Non-PK-prefix link (b, x): b is part of a 2-col PK (not 1-col PK), so BOTH b and x need auto-indexes.
	if _, err := child.AddLink("non_pk_link", []ColumnID{2, 4}, 200, "public", "parent2"); err != nil {
		t.Fatal(err)
	}
	if child.IsLinkAutoIndex(1) {
		t.Error("IsLinkAutoIndex(a) = true for PK-prefix link, want false")
	}
	if !child.IsLinkAutoIndex(2) || !child.IsLinkAutoIndex(4) {
		t.Errorf("IsLinkAutoIndex(b)=%v, IsLinkAutoIndex(x)=%v, want true, true", child.IsLinkAutoIndex(2), child.IsLinkAutoIndex(4))
	}
	if child.IsLinkAutoIndex(3) {
		t.Error("IsLinkAutoIndex(c) = true for unlinked column, want false")
	}
	// Add explicit index on x (shared with link auto-index) and auto-only index on b.
	if _, err := child.AddIndex(4); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddLinkAutoIndex(2); err != nil {
		t.Fatal(err)
	}
	child.AddIncomingTableLink(IncomingTableLink{Table: 201, Link: 1, TableName: "public.child", LinkName: "pk_link"})

	rawChild, err := EncodeDescriptor(child)
	if err != nil {
		t.Fatalf("EncodeDescriptor(child): %v", err)
	}
	decChild := mustDecodeTable(t, 201, rawChild)
	if len(decChild.Links) != 2 || decChild.MaxLinkID != 2 || len(decChild.IncomingTableLinks) != 1 {
		t.Fatalf("decoded links=%+v maxLinkID=%d incoming=%+v", decChild.Links, decChild.MaxLinkID, decChild.IncomingTableLinks)
	}
	for _, ix := range decChild.Indexes {
		switch ix.Column {
		case 4:
			if !ix.Explicit || !decChild.IsLinkAutoIndex(ix.Column) {
				t.Errorf("shared index col 4: explicit=%v auto=%v, want true, true", ix.Explicit, decChild.IsLinkAutoIndex(ix.Column))
			}
		case 2:
			if ix.Explicit || !decChild.IsLinkAutoIndex(ix.Column) {
				t.Errorf("auto-only index col 2: explicit=%v auto=%v, want false, true", ix.Explicit, decChild.IsLinkAutoIndex(ix.Column))
			}
		}
	}

	// Non-PK-prefix composite link containing a 1-column PK column: PK column uses PRIMARY_KEY (NOT auto-index).
	onePK := NewTable(202)
	_, _ = onePK.AddColumn("id", int64Type)
	_, _ = onePK.AddColumn("other", int64Type)
	_ = onePK.SetPrimaryKey("one_pk", []ColumnID{1})
	if _, err := onePK.AddLink("comp", []ColumnID{1, 2}, 200, "public", "parent"); err != nil {
		t.Fatal(err)
	}
	if onePK.IsLinkAutoIndex(1) {
		t.Error("1-column PK column in non-PK-prefix composite link reported IsLinkAutoIndex == true, want false")
	}
	if !onePK.IsLinkAutoIndex(2) {
		t.Error("non-PK column in composite link reported IsLinkAutoIndex == false, want true")
	}
	if _, err := onePK.AddLinkAutoIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeDescriptor(onePK); err != nil {
		t.Errorf("EncodeDescriptor(onePK) with auto-index only on non-PK col: %v", err)
	}
}

func TestLegacyIndexDecodeDefaultsExplicitTrue(t *testing.T) {
	tbl := accounts(t, 300)
	if _, err := tbl.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	raw, err := EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	var pb internalv1.Descriptor
	if err := proto.Unmarshal(raw, &pb); err != nil {
		t.Fatal(err)
	}
	// Simulate legacy protobuf bytes where is_explicit was unset (false).
	pb.GetTable().Indexes[0].IsExplicit = false
	legacy, err := proto.Marshal(&pb)
	if err != nil {
		t.Fatal(err)
	}
	got := mustDecodeTable(t, 300, legacy)
	if !got.Indexes[0].Explicit {
		t.Error("legacy decoded index without link auto-index had Explicit == false, want true")
	}
}

func TestTableValidationRejectsInvalidSharedLinksAndIndexes(t *testing.T) {
	// Shared + TENANT KEY rejected.
	tbl := accounts(t, 400)
	withTenant(tbl, 2, 40).Shared = true
	if _, err := EncodeDescriptor(tbl); err == nil {
		t.Error("Shared + TenantColumn encoded without error")
	}

	// Link colliding with column name rejected on encode.
	c := accounts(t, 402)
	if _, err := c.AddLink("owner", []ColumnID{2}, 400, "public", "p"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddLinkAutoIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeDescriptor(c); err == nil {
		t.Error("link colliding with column name encoded without error")
	}

	// Missing auto-index on non-PK-prefix link rejected on encode.
	missingAuto := accounts(t, 403)
	if _, err := missingAuto.AddLink("parent", []ColumnID{2}, 400, "public", "p"); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeDescriptor(missingAuto); err == nil {
		t.Error("non-PK-prefix link without auto-index encoded without error")
	}

	// Index with Explicit=false on a column with no link auto-index rejected.
	orphanAuto := accounts(t, 404)
	orphanAuto.MaxIndexID = 1
	orphanAuto.Indexes = []Index{{ID: 1, Column: 2, KeyVersion: KeyVersion1, Explicit: false}}
	if _, err := EncodeDescriptor(orphanAuto); err == nil {
		t.Error("non-explicit index without link auto-index encoded without error")
	}
}

func TestVersionHasSharedTablesCachesAndStopsEarly(t *testing.T) {
	kv := map[string][]byte{}
	put := func(key, val []byte) { kv[string(key)] = slices.Clone(val) }

	t1 := accounts(t, 10)
	t2 := accounts(t, 11)
	b1, err := EncodeDescriptor(t1)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := EncodeDescriptor(t2)
	if err != nil {
		t.Fatal(err)
	}
	put(DescriptorKey(10), b1)
	put(DescriptorKey(11), b2)

	scans := 0
	keysVisited := 0
	scan := func(lower, upper []byte, fn func(key, value []byte) error) error {
		scans++
		keys := make([]string, 0, len(kv))
		for k := range kv {
			if string(lower) <= k && (upper == nil || k < string(upper)) {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		for _, k := range keys {
			keysVisited++
			if err := fn([]byte(k), kv[k]); err != nil {
				return err
			}
		}
		return nil
	}

	vs := NewVersions()
	v1 := vs.Take(1)
	defer vs.Release(v1)
	has, err := v1.HasSharedTables(scan)
	if err != nil || has {
		t.Fatalf("HasSharedTables (no shared) = (%v, %v), want false, nil", has, err)
	}
	if scans != 1 {
		t.Fatalf("scans = %d, want 1", scans)
	}
	has, err = v1.HasSharedTables(scan)
	if err != nil || has || scans != 1 {
		t.Fatalf("cached HasSharedTables = (%v, %v, scans=%d), want false, nil, 1", has, err, scans)
	}

	// Add a shared table with lowest ID so scan stops early on the first descriptor.
	tShared := accounts(t, 5)
	tShared.Shared = true
	bShared, err := EncodeDescriptor(tShared)
	if err != nil {
		t.Fatal(err)
	}
	put(DescriptorKey(5), bShared)

	scans = 0
	keysVisited = 0
	v2 := vs.Take(2)
	defer vs.Release(v2)
	has, err = v2.HasSharedTables(scan)
	if err != nil || !has {
		t.Fatalf("HasSharedTables (with shared) = (%v, %v), want true, nil", has, err)
	}
	if scans != 1 || keysVisited != 1 {
		t.Errorf("early stop check: scans=%d keysVisited=%d, want 1, 1", scans, keysVisited)
	}
	has, err = v2.HasSharedTables(scan)
	if err != nil || !has || scans != 1 {
		t.Fatalf("cached HasSharedTables (true) = (%v, %v, scans=%d), want true, nil, 1", has, err, scans)
	}
}

func mustDecodeTable(t *testing.T, id ObjectID, raw []byte) *Table {
	t.Helper()
	d, err := DecodeDescriptor(id, raw)
	if err != nil {
		t.Fatalf("DecodeDescriptor: %v", err)
	}
	tbl, ok := d.(*Table)
	if !ok {
		t.Fatalf("decoded %T, want *Table", d)
	}
	return tbl
}

func mustEncode(t *testing.T, d Descriptor) []byte {
	t.Helper()
	raw, err := EncodeDescriptor(d)
	if err != nil {
		t.Fatalf("EncodeDescriptor: %v", err)
	}
	return raw
}
