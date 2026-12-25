package ddl

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// An instance has at most catalog.TenantTypesMax tenant types. The tenant
// type after them fails with INVALID_VALUE and writes no name or
// definition. A nominal type that is no tenant type does not count.
func TestCreateTypeChecksTheLimitOfTheTenantTypes(t *testing.T) {
	tx := &memTxn{keys: map[string][]byte{}}
	if err := CreateNamespace(tx, "public", &catalog.Namespace{ID: catalog.PublicID}); err != nil {
		t.Fatal(err)
	}
	for i := range catalog.TenantTypesMax {
		name := fmt.Sprintf("tk_%d", i)
		nt := &catalog.NominalType{ID: catalog.ObjectID(100 + i), Base: stringType, IsTenant: true}
		if err := CreateType(tx, catalog.PublicID, name, "public."+name, nt); err != nil {
			t.Fatalf("CreateType of the tenant type %d: %v", i+1, err)
		}
	}
	if err := CreateType(tx, catalog.PublicID, "plain", "public.plain", &catalog.NominalType{ID: 300, Base: stringType}); err != nil {
		t.Errorf("CreateType of a nominal type over the limit of the tenant types = %v, want nil", err)
	}
	err := CreateType(tx, catalog.PublicID, "over", "public.over", &catalog.NominalType{ID: 301, Base: stringType, IsTenant: true})
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue {
		t.Fatalf("CreateType of the tenant type %d = %v, want INVALID_VALUE", catalog.TenantTypesMax+1, err)
	}
	if _, found, _ := tx.get(catalog.NameKey(catalog.PublicID, "over")); found {
		t.Errorf("the tenant type over the limit wrote its name")
	}
	if _, found, _ := tx.get(catalog.DescriptorKey(301)); found {
		t.Errorf("the tenant type over the limit wrote its definition")
	}
}

// DROP TYPE of a tenant type that a column uses inside Nullable, Array,
// Struct, or Map fails with DEPENDENTS_EXIST, and succeeds after the table
// goes.
func TestDropTypeFailsForATenantTypeThatAColumnUsesInside(t *testing.T) {
	tk := typestest.Tenant(stringType)
	arr := typestest.Must(types.ArrayOf(tk))
	str := typestest.Must(types.StructOf([]types.Field{{Name: "o", Type: tk}}))
	mp := typestest.Must(types.MapOf(tk, int64Type))
	for _, c := range []struct {
		name string
		typ  types.Type
	}{{"Nullable", typestest.Nullable(tk)}, {"Array", arr}, {"Struct", str}, {"Map", mp}} {
		tx := &memTxn{keys: map[string][]byte{}}
		if err := CreateNamespace(tx, "public", &catalog.Namespace{ID: catalog.PublicID}); err != nil {
			t.Fatal(err)
		}
		nt := &catalog.NominalType{ID: typestest.TenantTypeID, Base: stringType, IsTenant: true}
		if err := CreateType(tx, catalog.PublicID, "tk_string", "public.tk_string", nt); err != nil {
			t.Fatal(err)
		}
		tbl := catalog.NewTable(30)
		_, _ = tbl.AddColumn("id", int64Type)
		_, _ = tbl.AddColumn("c", c.typ)
		_ = tbl.SetPrimaryKey("_pk", []catalog.ColumnID{1})
		if err := CreateTable(tx, catalog.PublicID, "u", "public.u", tbl); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		err := DropType(tx, catalog.PublicID, "tk_string", "public.tk_string", typestest.TenantTypeID)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.DependentsExist {
			t.Errorf("%s: DropType in use = %v, want DEPENDENTS_EXIST", c.name, err)
		}
		if _, err := DropTable(tx, catalog.PublicID, "u", "public.u", 30, false); err != nil {
			t.Fatal(err)
		}
		if err := DropType(tx, catalog.PublicID, "tk_string", "public.tk_string", typestest.TenantTypeID); err != nil {
			t.Errorf("%s: DropType after the table went = %v", c.name, err)
		}
	}
}

// eventsOf returns the events of a Stream or a Queue with the columns of the
// table t, its links, and its tenant column, as ALTER and CREATE give them.
func eventsOf(t *catalog.Table) catalog.EventSchema {
	return catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns:      t.Columns,
			MaxColumnID:  t.MaxColumnID,
			MaxLinkID:    t.MaxLinkID,
			TenantColumn: t.TenantColumn,
			TenantType:   t.TenantType,
			Links:        t.Links,
		},
	}
}

// eventsCatalog returns a catalog with the namespace public, the tenant
// type public.tk_string, and the table public.shops (shop tk_string, id
// INT64, PRIMARY KEY (shop, id)) TENANT KEY (shop), with the ID 20.
func eventsCatalog(t *testing.T) *memTxn {
	t.Helper()
	tx := &memTxn{keys: map[string][]byte{}}
	if err := CreateNamespace(tx, "public", &catalog.Namespace{ID: catalog.PublicID}); err != nil {
		t.Fatal(err)
	}
	nt := &catalog.NominalType{ID: typestest.TenantTypeID, Base: stringType, IsTenant: true}
	if err := CreateType(tx, catalog.PublicID, "tk_string", "public.tk_string", nt); err != nil {
		t.Fatal(err)
	}
	shops := catalog.NewTable(20)
	_, _ = shops.AddColumn("shop", typestest.Tenant(stringType))
	_, _ = shops.AddColumn("id", int64Type)
	_ = shops.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2})
	shops.TenantColumn, shops.TenantType = 1, typestest.TenantTypeID
	if err := CreateTable(tx, catalog.PublicID, "shops", "public.shops", shops); err != nil {
		t.Fatal(err)
	}
	return tx
}

// tenantEvents returns the events (ws tk_string, shop INT64, extra typ,
// LINK sh (ws, shop) TO shops) TENANT KEY (ws).
func tenantEvents(typ types.Type) catalog.EventSchema {
	def := catalog.NewTable(0)
	_, _ = def.AddColumn("ws", typestest.Tenant(stringType))
	_, _ = def.AddColumn("shop", int64Type)
	_, _ = def.AddColumn("extra", typ)
	_, _ = def.AddLink(catalog.Link{Name: "sh", Columns: []catalog.ColumnID{1, 2}, TargetTable: 20, TargetSchema: "public", TargetName: "shops", Enforced: false})
	def.TenantColumn, def.TenantType = 1, typestest.TenantTypeID
	return eventsOf(def)
}

// typeUsers returns the users of the nominal type id in tx.
func typeUsers(t *testing.T, tx *memTxn, id catalog.ObjectID) []catalog.TypeUser {
	t.Helper()
	nt, err := typeDef(tx, id)
	if err != nil {
		t.Fatal(err)
	}
	return nt.Users
}

// incoming returns the links that point to the table id in tx.
func incoming(t *testing.T, tx *memTxn, id catalog.ObjectID) []catalog.IncomingTableLink {
	t.Helper()
	def, err := tableDef(tx, id)
	if err != nil {
		t.Fatal(err)
	}
	return def.IncomingTableLinks
}

// A Stream and a Queue register each column that uses a nominal type in
// the users of the type, with their kind: the column of TENANT KEY, and a
// column that has the type inside Nullable, Array, Struct, or Map. Their
// links are in the definition of their target. DROP TYPE and DROP TABLE of
// such a type and target fail with DEPENDENTS_EXIST until the object goes,
// which takes its users and its links away.
func TestStreamsAndQueuesUseTypesAndTables(t *testing.T) {
	tk := typestest.Tenant(stringType)
	for _, kind := range []catalog.ObjectKind{catalog.KindStream, catalog.KindQueue} {
		for _, c := range []struct {
			name string
			typ  types.Type
		}{
			{"Nullable", typestest.Nullable(tk)},
			{"Array", typestest.Must(types.ArrayOf(tk))},
			{"Struct", typestest.Must(types.StructOf([]types.Field{{Name: "o", Type: tk}}))},
			{"Map", typestest.Must(types.MapOf(int64Type, tk))},
		} {
			what := kind.String() + " with " + c.name
			tx := eventsCatalog(t)
			e := tenantEvents(c.typ)
			var err error
			if kind == catalog.KindStream {
				s := catalog.NewStream(30)
				s.Schema = e
				err = CreateStream(tx, catalog.PublicID, "ev", "public.ev", s)
			} else {
				q := &catalog.Queue{ID: 30, Schema: e, DeliveryPolicy: catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: 100, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000}, TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)}}
				err = CreateQueue(tx, catalog.PublicID, "ev", "public.ev", q)
			}
			if err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			want := []catalog.TypeUser{
				{UserKind: catalog.KindTable, Table: 20, Column: 1, TableName: "public.shops"},
				{UserKind: kind, Table: 30, Column: 1, TableName: "public.ev"},
				{UserKind: kind, Table: 30, Column: 3, TableName: "public.ev"},
			}
			if got := typeUsers(t, tx, typestest.TenantTypeID); !slices.Equal(got, want) {
				t.Errorf("%s: the users of the type = %+v, want %+v", what, got, want)
			}
			wantIn := []catalog.IncomingTableLink{{ChildKind: kind, Table: 30, Link: 1, TableName: "public.ev", LinkName: "sh"}}
			if got := incoming(t, tx, 20); !slices.Equal(got, wantIn) {
				t.Errorf("%s: the links to shops = %+v, want %+v", what, got, wantIn)
			}
			_, dropErr := DropTable(tx, catalog.PublicID, "shops", "public.shops", 20, false)
			wantReason(t, what+": DROP TABLE of the target", dropErr, reasons.DependentsExist)
			if kind == catalog.KindStream {
				err = DropStream(tx, catalog.PublicID, "ev", "public.ev", 30, false)
			} else {
				err = DropQueue(tx, catalog.PublicID, "ev", "public.ev", 30)
			}
			if err != nil {
				t.Fatalf("%s: drop: %v", what, err)
			}
			if got := incoming(t, tx, 20); len(got) != 0 {
				t.Errorf("%s: the links to shops after the drop = %+v", what, got)
			}
			if got := typeUsers(t, tx, typestest.TenantTypeID); !slices.Equal(got, want[:1]) {
				t.Errorf("%s: the users of the type after the drop = %+v, want %+v", what, got, want[:1])
			}
			if _, err := DropTable(tx, catalog.PublicID, "shops", "public.shops", 20, false); err != nil {
				t.Errorf("%s: DROP TABLE after the drop: %v", what, err)
			}
			if err := DropType(tx, catalog.PublicID, "tk_string", "public.tk_string", typestest.TenantTypeID); err != nil {
				t.Errorf("%s: DROP TYPE after the drop: %v", what, err)
			}
		}
	}
}

// DROP TYPE of a type that a column of a Stream or a Queue uses fails with
// DEPENDENTS_EXIST that names the column of the object.
func TestDropTypeNamesTheColumnOfAStreamOrAQueue(t *testing.T) {
	tx := eventsCatalog(t)
	if err := CreateType(tx, catalog.PublicID, "money", "public.money", &catalog.NominalType{ID: 901, Base: int64Type}); err != nil {
		t.Fatal(err)
	}
	money := types.NominalOf(types.NominalTarget{ID: 901, Schema: "public", Name: "money"}, int64Type)
	q := &catalog.Queue{ID: 30, Schema: tenantEvents(money), DeliveryPolicy: catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: 100, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000}, TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)}}
	if err := CreateQueue(tx, catalog.PublicID, "ev", "public.ev", q); err != nil {
		t.Fatal(err)
	}
	err := DropType(tx, catalog.PublicID, "money", "public.money", 901)
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.DependentsExist || !strings.Contains(e.Error(), "the column extra of the queue public.ev") {
		t.Errorf("DROP TYPE = %v, want DEPENDENTS_EXIST of the column extra of the queue public.ev", err)
	}
}

// ALTER of a Stream or a Queue writes the users of the types that its
// columns use after the change, and RENAME TO names the object by its new
// name in the users of the types and in the definition of each Consumer of
// a Stream.
func TestAlterAndRenameOfEventsKeepTheirUsers(t *testing.T) {
	tx := eventsCatalog(t)
	s := catalog.NewStream(30)
	s.Schema = tenantEvents(int64Type)
	if err := CreateStream(tx, catalog.PublicID, "ev", "public.ev", s); err != nil {
		t.Fatal(err)
	}
	c := catalog.NewConsumer(30, "public", "ev")
	c.ID, c.Start, c.MaxInflightPerTenant = 40, catalog.StartLatest{}, opt.Some[uint64](16)
	c.AckWait, c.MaxDeliver, c.RetryDelayMin, c.RetryDelayMax = 30_000_000, 20, 1_000_000, 300_000_000
	if err := CreateConsumer(tx, catalog.PublicID, "public", "w", c); err != nil {
		t.Fatal(err)
	}
	old, err := streamDef(tx, 30)
	if err != nil {
		t.Fatal(err)
	}
	def := old.Clone()
	def.Schema.Columns[2].Type = typestest.Nullable(typestest.Tenant(stringType))
	if err := AlterEvents(tx, old, def, "public.ev", nil); err != nil {
		t.Fatal(err)
	}
	want := []catalog.TypeUser{
		{UserKind: catalog.KindTable, Table: 20, Column: 1, TableName: "public.shops"},
		{UserKind: catalog.KindStream, Table: 30, Column: 1, TableName: "public.ev"},
		{UserKind: catalog.KindStream, Table: 30, Column: 3, TableName: "public.ev"},
	}
	if got := typeUsers(t, tx, typestest.TenantTypeID); !slices.Equal(got, want) {
		t.Errorf("the users after ALTER = %+v, want %+v", got, want)
	}
	if err := RenameEvents(tx, catalog.PublicID, "ev", "ev2", "public.ev2", def); err != nil {
		t.Fatal(err)
	}
	want[1].TableName, want[2].TableName = "public.ev2", "public.ev2"
	if got := typeUsers(t, tx, typestest.TenantTypeID); !slices.Equal(got, want) {
		t.Errorf("the users after RENAME TO = %+v, want %+v", got, want)
	}
	d, _, err := catalog.Get(unnamed(tx)).Descriptor(40)
	if err != nil {
		t.Fatal(err)
	}
	if got := d.(*catalog.Consumer).StreamFull(); got != "public.ev2" {
		t.Errorf("the Consumer names the Stream %s after RENAME TO, want public.ev2", got)
	}
	if _, found, _ := tx.get(catalog.NameKey(catalog.PublicID, "ev")); found {
		t.Error("the old name of the Stream stays after RENAME TO")
	}
	after, err := streamDef(tx, 30)
	if err != nil {
		t.Fatal(err)
	}
	def = after.Clone()
	def.Schema.Columns = def.Schema.Columns[:2]
	if err := AlterEvents(tx, after, def, "public.ev2", nil); err != nil {
		t.Fatal(err)
	}
	if got := typeUsers(t, tx, typestest.TenantTypeID); !slices.Equal(got, want[:2]) {
		t.Errorf("the users after DROP COLUMN = %+v, want %+v", got, want[:2])
	}
}

// DROP SCHEMA ... CASCADE drops the Queues and the Streams of the namespace
// with the tables that their links point to, and without CASCADE fails with
// DEPENDENTS_EXIST for a Queue.
func TestDropNamespaceDropsQueues(t *testing.T) {
	tx := eventsCatalog(t)
	q := &catalog.Queue{ID: 30, Schema: tenantEvents(int64Type), DeliveryPolicy: catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: 100, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000}, TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)}}
	if err := CreateQueue(tx, catalog.PublicID, "q", "public.q", q); err != nil {
		t.Fatal(err)
	}
	_, dropErr := DropNamespace(tx, statementAccount(t), catalog.PublicID, "public", false)
	wantReason(t, "DROP SCHEMA without CASCADE", dropErr, reasons.DependentsExist)
	if _, err := DropNamespace(tx, statementAccount(t), catalog.PublicID, "public", true); err != nil {
		t.Fatalf("DROP SCHEMA CASCADE: %v", err)
	}
	for _, id := range []catalog.ObjectID{20, 30, typestest.TenantTypeID} {
		if _, found, _ := tx.get(catalog.DescriptorKey(id)); found {
			t.Errorf("the object %d stays after DROP SCHEMA CASCADE", id)
		}
	}
}

// At the end of a transaction that switched a column between a nominal type
// and its base type, a link of a Stream whose columns no longer have the
// types of the primary key of its target fails with DEPENDENTS_EXIST.
func TestCheckTableLinkTypesChecksTheLinksOfEvents(t *testing.T) {
	tx := eventsCatalog(t)
	s := catalog.NewStream(30)
	s.Schema = tenantEvents(int64Type)
	if err := CreateStream(tx, catalog.PublicID, "ev", "public.ev", s); err != nil {
		t.Fatal(err)
	}
	c := catalog.Get(unnamed(tx))
	if err := CheckTableLinkTypes(c, 30, "public.ev"); err != nil {
		t.Errorf("the links of the Stream before the change: %v", err)
	}
	old, err := streamDef(tx, 30)
	if err != nil {
		t.Fatal(err)
	}
	def := old.Clone()
	def.Schema.Columns[1].Type = types.Of(types.Uint64)
	if err := AlterEvents(tx, old, def, "public.ev", nil); err != nil {
		t.Fatal(err)
	}
	wantReason(t, "the links of the Stream after the change", CheckTableLinkTypes(c, 30, "public.ev"), reasons.DependentsExist)
	wantReason(t, "the links to the table after the change", CheckTableLinkTypes(c, 20, "public.shops"), reasons.DependentsExist)
}
