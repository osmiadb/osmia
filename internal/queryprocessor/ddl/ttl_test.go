package ddl

import (
	"errors"
	"maps"
	"slices"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func wantDDLError(t *testing.T, what string, err error, want reasons.Error, meta map[string]string) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Fatalf("%s: got %v, want %v", what, err, want)
	}
	if meta == nil {
		return
	}
	got := map[string]string{}
	if d := e.Wire("").Details(); len(d) > 0 {
		detail, err := connectproto.UnmarshalErrorDetail(d[0])
		if err != nil {
			t.Fatal(err)
		}
		got = detail.(*errdetails.ErrorInfo).GetMetadata()
	}
	if !maps.Equal(got, meta) {
		t.Fatalf("%s: metadata %v, want %v", what, got, meta)
	}
}

func makeTTLChain(t *testing.T, tx *memTxn, nsGrand, nsParent, nsChild catalog.ObjectID, sGrand, sParent, sChild string, place func(*catalog.Table, catalog.TableTTLSpec)) (grandID, parentID, childID catalog.ObjectID) {
	t.Helper()
	mustName := func(kind dberr.ConstMsg, s string) types.ValidName {
		vn, err := types.ParseName(kind, s)
		if err != nil {
			t.Fatal(err)
		}
		return vn
	}
	grand := catalog.NewTable(100)
	gid, _ := grand.AddColumn("id", types.Of(types.Int64))
	gexp, _ := grand.AddColumn("exp", types.Of(types.Timestamp))
	_ = grand.SetPrimaryKey("_pkey", []catalog.ColumnID{gid})
	if err := CreateTable(tx, nsGrand, "grand", sGrand+".grand", grand); err != nil {
		t.Fatal(err)
	}

	parent := catalog.NewTable(101)
	pid, _ := parent.AddColumn("id", types.Of(types.Int64))
	pgid, _ := parent.AddColumn("gid", types.Of(types.Int64))
	_ = parent.SetPrimaryKey("_pkey", []catalog.ColumnID{pid})
	gpLinkID, _ := parent.AddLink(catalog.NewLink(mustName("link", "gp"), []catalog.ColumnID{pgid}, grand.ID, mustName("schema", sGrand), mustName("table", "grand"), false, 0))
	if err := CreateTable(tx, nsParent, "parent", sParent+".parent", parent); err != nil {
		t.Fatal(err)
	}

	child := catalog.NewTable(102)
	cid, _ := child.AddColumn("id", types.Of(types.Int64))
	cpid, _ := child.AddColumn("pid", types.Of(types.Int64))
	_ = child.SetPrimaryKey("_pkey", []catalog.ColumnID{cid})
	pLinkID, _ := child.AddLink(catalog.NewLink(mustName("link", "p"), []catalog.ColumnID{cpid}, parent.ID, mustName("schema", sParent), mustName("table", "parent"), false, 0))
	place(child, catalog.TableTTLSpec{
		Expr:                catalog.Expression{SQL: "p.gp.exp"},
		ReferencedColumnIDs: []catalog.ColumnID{cpid},
		LinkedRefs: []catalog.LinkedTableColumnRef{
			{OwnerTable: child.ID, Link: pLinkID, TargetTable: parent.ID, TargetColumn: opt.None[catalog.ColumnID]()},
			{OwnerTable: parent.ID, Link: gpLinkID, TargetTable: grand.ID, TargetColumn: opt.Some(gexp)},
		},
	})
	if err := CreateTable(tx, nsChild, "child", sChild+".child", child); err != nil {
		t.Fatal(err)
	}
	return grand.ID, parent.ID, child.ID
}

// rowTTL declares spec as the row TTL of child.
func rowTTL(child *catalog.Table, spec catalog.TableTTLSpec) {
	child.RowTTL = opt.Some(spec)
}

// columnOnlyTTL declares spec as the TTL of a column of child, which has no row
// TTL.
func columnOnlyTTL(child *catalog.Table, spec catalog.TableTTLSpec) {
	memo, _ := child.AddColumn("memo", types.Of(types.String))
	pos, _ := child.ColumnIndex(memo)
	child.Columns[pos].TTL = opt.Some(catalog.ColumnTTLSpec{
		Expr:                spec.Expr,
		SetExpr:             catalog.Expression{SQL: "''"},
		ReferencedColumnIDs: spec.ReferencedColumnIDs,
		LinkedRefs:          spec.LinkedRefs,
	})
}

func TestDropTableRejectsTTLTargetDependents(t *testing.T) {
	t.Run("row TTL", func(t *testing.T) { testDropTableRejectsTTLTargetDependents(t, rowTTL) })
	t.Run("column TTL only", func(t *testing.T) { testDropTableRejectsTTLTargetDependents(t, columnOnlyTTL) })
}

func testDropTableRejectsTTLTargetDependents(t *testing.T, place func(*catalog.Table, catalog.TableTTLSpec)) {
	tx := newMemTxn()
	if err := CreateNamespace(tx, "public", &catalog.Namespace{ID: catalog.PublicID}); err != nil {
		t.Fatal(err)
	}
	grandID, parentID, childID := makeTTLChain(t, tx, catalog.PublicID, catalog.PublicID, catalog.PublicID, "public", "public", "public", place)

	_, err := DropTable(tx, catalog.PublicID, "parent", "public.parent", parentID, false)
	wantDDLError(t, "DROP TABLE parent", err, reasons.DependentsExist, map[string]string{
		"objectType": "TABLE",
		"objectName": "public.child",
	})

	_, err = DropTable(tx, catalog.PublicID, "grand", "public.grand", grandID, false)
	wantDDLError(t, "DROP TABLE grand", err, reasons.DependentsExist, map[string]string{
		"objectType": "TABLE",
		"objectName": "public.child",
	})

	// Dropping the TTL table itself succeeds and frees its targets.
	if _, err := DropTable(tx, catalog.PublicID, "child", "public.child", childID, false); err != nil {
		t.Fatalf("DROP TABLE child: %v", err)
	}
	if _, err := DropTable(tx, catalog.PublicID, "parent", "public.parent", parentID, false); err != nil {
		t.Fatalf("DROP TABLE parent after child dropped: %v", err)
	}
	if _, err := DropTable(tx, catalog.PublicID, "grand", "public.grand", grandID, false); err != nil {
		t.Fatalf("DROP TABLE grand after parent dropped: %v", err)
	}
}

func TestDropSchemaCascadeCoDropsTTLTableAndInSchemaTargets(t *testing.T) {
	tx := newMemTxn()
	const nsID catalog.ObjectID = 50
	if err := CreateNamespace(tx, "app", &catalog.Namespace{ID: nsID}); err != nil {
		t.Fatal(err)
	}
	grandID, parentID, childID := makeTTLChain(t, tx, nsID, nsID, nsID, "app", "app", "app", rowTTL)

	// Also add a self-linked TTL table in the same schema.
	mustName := func(kind dberr.ConstMsg, s string) types.ValidName {
		vn, err := types.ParseName(kind, s)
		if err != nil {
			t.Fatal(err)
		}
		return vn
	}
	self := catalog.NewTable(103)
	sid, _ := self.AddColumn("id", types.Of(types.Int64))
	spid, _ := self.AddColumn("pid", types.Of(types.Int64))
	sexp, _ := self.AddColumn("exp", types.Of(types.Timestamp))
	_ = self.SetPrimaryKey("_pkey", []catalog.ColumnID{sid})
	slID, _ := self.AddLink(catalog.NewLink(mustName("link", "self"), []catalog.ColumnID{spid}, self.ID, mustName("schema", "app"), mustName("table", "self_ttl"), false, 0))
	self.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: self.ID, Link: slID, TableName: "app.self_ttl", LinkName: "self"})
	self.RowTTL = opt.Some(catalog.TableTTLSpec{
		Expr:                catalog.Expression{SQL: "self.exp"},
		ReferencedColumnIDs: []catalog.ColumnID{spid},
		LinkedRefs: []catalog.LinkedTableColumnRef{
			{OwnerTable: self.ID, Link: slID, TargetTable: self.ID, TargetColumn: opt.Some(sexp)},
		},
	})
	if err := CreateTable(tx, nsID, "self_ttl", "app.self_ttl", self); err != nil {
		t.Fatal(err)
	}

	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if _, err := DropNamespace(tx, acct, nsID, "app", true); err != nil {
		t.Fatalf("DROP SCHEMA app CASCADE: %v", err)
	}
	for _, id := range []catalog.ObjectID{nsID, grandID, parentID, childID, self.ID} {
		if _, found, _ := tx.Lookup(catalog.DescriptorKey(id)); found {
			t.Errorf("descriptor %d still exists after DROP SCHEMA CASCADE", id)
		}
	}
}

func TestDropSchemaCascadeRejectsCrossSchemaTTLDependent(t *testing.T) {
	tx := newMemTxn()
	const appNS catalog.ObjectID = 50
	const extNS catalog.ObjectID = 60
	if err := CreateNamespace(tx, "app", &catalog.Namespace{ID: appNS}); err != nil {
		t.Fatal(err)
	}
	if err := CreateNamespace(tx, "ext", &catalog.Namespace{ID: extNS}); err != nil {
		t.Fatal(err)
	}
	makeTTLChain(t, tx, appNS, appNS, extNS, "app", "app", "ext", rowTTL)

	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	_, err := DropNamespace(tx, acct, appNS, "app", true)
	wantDDLError(t, "DROP SCHEMA app CASCADE with ext.child TTL", err, reasons.DependentsExist, map[string]string{
		"objectType": "TABLE",
		"objectName": "ext.child",
	})
	// Confirm app tables were not dropped.
	var remaining []catalog.ObjectID
	for _, id := range []catalog.ObjectID{100, 101} {
		if _, found, _ := tx.Lookup(catalog.DescriptorKey(id)); found {
			remaining = append(remaining, id)
		}
	}
	if !slices.Equal(remaining, []catalog.ObjectID{100, 101}) {
		t.Fatalf("remaining app tables = %v, want [100 101]", remaining)
	}
}
