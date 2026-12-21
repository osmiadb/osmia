package catalog

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestNominalTypeDescriptorAndUsers(t *testing.T) {
	nt := &NominalType{ID: 42, Base: types.Of(types.UUID)}
	nt.AddUser(TypeUser{UserKind: KindTable, Table: 20, Column: 3, TableName: "public.b"})
	nt.AddUser(TypeUser{UserKind: KindTable, Table: 10, Column: 2, TableName: "public.a"})
	nt.AddUser(TypeUser{UserKind: KindTable, Table: 10, Column: 1, TableName: "public.a"})
	nt.AddUser(TypeUser{UserKind: KindTable, Table: 10, Column: 2, TableName: "public.a_renamed"}) // updates name in place
	wantUsers := []TypeUser{
		{UserKind: KindTable, Table: 10, Column: 1, TableName: "public.a"},
		{UserKind: KindTable, Table: 10, Column: 2, TableName: "public.a_renamed"},
		{UserKind: KindTable, Table: 20, Column: 3, TableName: "public.b"},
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
	if len(cl.Users) != 1 || cl.Users[0] != (TypeUser{UserKind: KindTable, Table: 20, Column: 3, TableName: "public.b"}) {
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
		{ID: 1, Base: int64Type, Users: []TypeUser{{UserKind: KindTable, Table: 0, Column: 1, TableName: "public.a"}}},
		{ID: 1, Base: int64Type, Users: []TypeUser{{UserKind: KindTable, Table: 1, Column: 1, TableName: ""}}},
		{ID: 1, Base: int64Type, Users: []TypeUser{{UserKind: KindTable, Table: 2, Column: 1, TableName: "public.b"}, {UserKind: KindTable, Table: 1, Column: 1, TableName: "public.a"}}},
		{ID: 1, Base: int64Type, Users: []TypeUser{{UserKind: KindTable, Table: 1, Column: 1, TableName: "public.a"}, {UserKind: KindTable, Table: 1, Column: 1, TableName: "public.a"}}},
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

func TestTableNominalColumnsSharedLinksAndIndexes(t *testing.T) {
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

	// Table with composite PK, PK-prefix link, non-PK-prefix composite ENFORCED link, and a default link.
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
	// PK-prefix link (a, b) needs no index; the ENFORCED non-PK-prefix link
	// (b, x) needs an index on b and x. The default link (c) needs none.
	if _, err := child.AddLink(Link{Name: "pk_link", Columns: []ColumnID{1, 2}, TargetTable: 200, TargetSchema: "public", TargetName: "parent1", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddLink(Link{Name: "non_pk_link", Columns: []ColumnID{2, 4}, TargetTable: 200, TargetSchema: "public", TargetName: "parent2", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddLink(Link{Name: "plain", Columns: []ColumnID{3}, TargetTable: 200, TargetSchema: "public", TargetName: "parent3", Enforced: false}); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddIndex(4); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeDescriptor(child); err == nil {
		t.Error("EncodeDescriptor(child) without INDEX (b) for the ENFORCED link succeeded, want an error")
	}
	if _, err := child.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	child.AddIncomingTableLink(IncomingTableLink{ChildKind: KindTable, Table: 201, Link: 1, TableName: "public.child", LinkName: "pk_link"})

	rawChild, err := EncodeDescriptor(child)
	if err != nil {
		t.Fatalf("EncodeDescriptor(child): %v", err)
	}
	decChild := mustDecodeTable(t, 201, rawChild)
	if len(decChild.Links) != 3 || decChild.MaxLinkID != 3 || len(decChild.IncomingTableLinks) != 1 {
		t.Fatalf("decoded links=%+v maxLinkID=%d incoming=%+v", decChild.Links, decChild.MaxLinkID, decChild.IncomingTableLinks)
	}
	if got := []bool{decChild.Links[0].Enforced, decChild.Links[1].Enforced, decChild.Links[2].Enforced}; !slices.Equal(got, []bool{true, true, false}) {
		t.Errorf("decoded Enforced = %v, want [true true false]", got)
	}
	if len(decChild.Indexes) != 2 {
		t.Errorf("decoded indexes = %+v, want the 2 indexes that AddIndex added", decChild.Indexes)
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
	if _, err := c.AddLink(Link{Name: "owner", Columns: []ColumnID{2}, TargetTable: 400, TargetSchema: "public", TargetName: "p", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeDescriptor(c); err == nil {
		t.Error("link colliding with column name encoded without error")
	}

	// An ENFORCED non-PK-prefix link without its index is rejected on encode,
	// and a default one is not.
	missing := accounts(t, 403)
	if _, err := missing.AddLink(Link{Name: "parent", Columns: []ColumnID{2}, TargetTable: 400, TargetSchema: "public", TargetName: "p", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeDescriptor(missing); err == nil {
		t.Error("ENFORCED non-PK-prefix link without an index encoded without error")
	}
	plain := accounts(t, 404)
	if _, err := plain.AddLink(Link{Name: "parent", Columns: []ColumnID{2}, TargetTable: 400, TargetSchema: "public", TargetName: "p", Enforced: false}); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeDescriptor(plain); err != nil {
		t.Errorf("default non-PK-prefix link without an index: %v", err)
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

// The users of a nominal type are columns of tables, Streams, and Queues, in
// the order of their kinds, then of their objects, and then of their
// columns, and keep their kinds through the encoding.
func TestTheUsersOfANominalTypeKeepTheKindsOfTheirObjects(t *testing.T) {
	nt := &NominalType{ID: 42, Base: types.Of(types.UUID), IsTenant: true}
	nt.AddUser(TypeUser{UserKind: KindQueue, Table: 5, Column: 1, TableName: "public.jobs"})
	nt.AddUser(TypeUser{UserKind: KindStream, Table: 30, Column: 2, TableName: "public.paid"})
	nt.AddUser(TypeUser{UserKind: KindTable, Table: 50, Column: 1, TableName: "public.t"})
	nt.AddUser(TypeUser{UserKind: KindStream, Table: 30, Column: 1, TableName: "public.paid"})
	want := []TypeUser{
		{UserKind: KindTable, Table: 50, Column: 1, TableName: "public.t"},
		{UserKind: KindStream, Table: 30, Column: 1, TableName: "public.paid"},
		{UserKind: KindStream, Table: 30, Column: 2, TableName: "public.paid"},
		{UserKind: KindQueue, Table: 5, Column: 1, TableName: "public.jobs"},
	}
	if !slices.Equal(nt.Users, want) {
		t.Fatalf("Users = %+v, want %+v", nt.Users, want)
	}
	value, err := EncodeDescriptor(nt)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeDescriptor(42, value)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.(*NominalType).Users, want) {
		t.Errorf("the decoded users = %+v, want %+v", got.(*NominalType).Users, want)
	}
	nt.RemoveTableUsers(30)
	if want := []TypeUser{want[0], want[3]}; !slices.Equal(nt.Users, want) {
		t.Errorf("after RemoveTableUsers(30): %+v, want %+v", nt.Users, want)
	}
	for _, kind := range []ObjectKind{0, KindConsumer, KindNamespace} {
		bad := nt.Clone()
		bad.Users = []TypeUser{{UserKind: kind, Table: 5, Column: 1, TableName: "public.x"}}
		if _, err := EncodeDescriptor(bad); err == nil {
			t.Errorf("EncodeDescriptor took a user of the kind %s", kind)
		}
	}
}

func TestEncodeDescriptorRefusesUnresolvedNominalType(t *testing.T) {
	unresolved := types.NominalOf(types.NominalTarget{ID: 99, Schema: "public", Name: "order_id"}, types.Type{})
	arrTyp, err := types.ArrayOf(unresolved)
	if err != nil {
		t.Fatal(err)
	}
	mapTyp, err := types.MapOf(types.Of(types.String), unresolved)
	if err != nil {
		t.Fatal(err)
	}
	structTyp, err := types.StructOf([]types.Field{{ID: 1, Name: "id", Type: unresolved}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		typ  types.Type
	}{
		{"top-level", unresolved},
		{"array element", arrTyp},
		{"map value", mapTyp},
		{"struct field", structTyp},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl := typed(t, 5, tc.typ)
			if _, err := EncodeDescriptor(tbl); err == nil {
				t.Fatalf("EncodeDescriptor accepted unresolved nominal type in %s", tc.name)
			}
		})
	}
}
