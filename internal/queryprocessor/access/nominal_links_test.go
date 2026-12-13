package access

import (
	"errors"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func errMetadata(t *testing.T, de *dberr.Error) map[string]string {
	t.Helper()
	ce := de.Wire("")
	for _, d := range ce.Details() {
		v, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			continue
		}
		if info, ok := v.(*errdetails.ErrorInfo); ok {
			return info.GetMetadata()
		}
	}
	return nil
}

func TestNominalTypeUsersDropNamespaceAndCheckTableLinkTypes(t *testing.T) {
	tx := &memTxn{keys: map[string][]byte{}}
	acct := statementAccount(t)

	// Create schema s1 with type t_id, and schema s2 with table u using s1.t_id.
	if err := CreateNamespace(tx, "public", &catalog.Namespace{ID: catalog.PublicID}); err != nil {
		t.Fatal(err)
	}
	if err := CreateNamespace(tx, "s1", &catalog.Namespace{ID: 10}); err != nil {
		t.Fatal(err)
	}
	if err := CreateNamespace(tx, "s2", &catalog.Namespace{ID: 11}); err != nil {
		t.Fatal(err)
	}
	nt := &catalog.NominalType{ID: 20, Base: int64Type}
	if err := CreateType(tx, 10, "t_id", "s1.t_id", nt); err != nil {
		t.Fatal(err)
	}
	nomType := types.NominalOf(types.NominalTarget{ID: 20, Schema: "s1", Name: "t_id"}, int64Type)
	arrNom, _ := types.ArrayOf(nomType)

	tbl := catalog.NewTable(30)
	_, _ = tbl.AddColumn("id", nomType)
	_, _ = tbl.AddColumn("tags", arrNom)
	_ = tbl.SetPrimaryKey("_pk", []catalog.ColumnID{1})
	if err := CreateTable(tx, 11, "u", "s2.u", tbl); err != nil {
		t.Fatal(err)
	}

	// DROP TYPE fails with DEPENDENTS_EXIST naming column u.id.
	err := DropType(tx, 10, "t_id", "s1.t_id", 20)
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.DependentsExist {
		t.Fatalf("DropType in use = %v, want DEPENDENTS_EXIST", err)
	}
	meta := errMetadata(t, de)
	if meta[reasons.MetadataObjectType.Name()] != "column" || meta[reasons.MetadataObjectName.Name()] != "u.id" {
		t.Errorf("DropType metadata = %v, want column u.id", meta)
	}

	// DROP SCHEMA s1 CASCADE fails because s2.u still uses s1.t_id.
	err = DropNamespace(tx, acct, 10, "s1", true)
	de, ok = errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.DependentsExist {
		t.Fatalf("DropNamespace s1 CASCADE with cross-schema user = %v, want DEPENDENTS_EXIST", err)
	}

	// Drop s2.u, then DROP SCHEMA s1 CASCADE succeeds.
	if err := DropTable(tx, 11, "u", "s2.u", 30); err != nil {
		t.Fatalf("DropTable s2.u = %v", err)
	}
	if err := DropNamespace(tx, acct, 10, "s1", true); err != nil {
		t.Fatalf("DropNamespace s1 CASCADE after dropping cross-schema user = %v", err)
	}
}

func TestCompositeLinkWriteChecksAndBitmapIntersection(t *testing.T) {
	tx := newBitmapMemTxn()
	acct := statementAccount(t)

	parentDef := catalog.NewTable(10)
	_, _ = parentDef.AddColumn("a", int64Type)
	_, _ = parentDef.AddColumn("b", int64Type)
	_ = parentDef.SetPrimaryKey("_pk", []catalog.ColumnID{1, 2})

	childDef := catalog.NewTable(20)
	_, _ = childDef.AddColumn("id", int64Type)
	_, _ = childDef.AddColumn("pa", nullInt64)
	_, _ = childDef.AddColumn("pb", nullInt64)
	_ = childDef.SetPrimaryKey("_pk", []catalog.ColumnID{1})
	linkID, _ := childDef.AddLink("p", []catalog.ColumnID{2, 3}, 10, "public", "parents")
	_, _ = childDef.AddLinkAutoIndex(2)
	_, _ = childDef.AddLinkAutoIndex(3)
	parentDef.AddIncomingTableLink(catalog.IncomingTableLink{Table: 20, Link: linkID, TableName: "public.children", LinkName: "p"})

	parent := Prepare(catalog.TableRef{
		Def:  parentDef,
		Name: "public.parents",
		Links: &catalog.Links{
			TableIncoming: []catalog.TableIncoming{{
				Def:     childDef,
				Name:    "public.children",
				Link:    childDef.Links[0],
				Columns: []int{1, 2},
			}},
		},
	})
	child := Prepare(catalog.TableRef{
		Def:  childDef,
		Name: "public.children",
		Links: &catalog.Links{
			TableTargets: []catalog.TableTarget{{
				Def:     parentDef,
				Name:    "public.parents",
				Link:    childDef.Links[0],
				Columns: []int{1, 2},
			}},
		},
	})

	// Insert parent (1, 2) and (1, 3) and (4, 2).
	for _, vals := range [][]types.Value{
		{types.Int64Value(1), types.Int64Value(2)},
		{types.Int64Value(1), types.Int64Value(3)},
		{types.Int64Value(4), types.Int64Value(2)},
	} {
		row, err := Encode(parent, vals)
		if err != nil {
			t.Fatal(err)
		}
		if err := Apply(tx, acct, &parent, "VALUES", Change{New: &row, N: 0}); err != nil {
			t.Fatal(err)
		}
	}

	// Partial NULL child row succeeds without matching parent.
	partialRow, err := Encode(child, []types.Value{types.Int64Value(100), types.Int64Value(999), types.Null()})
	if err != nil {
		t.Fatal(err)
	}
	if err := Apply(tx, acct, &child, "VALUES", Change{New: &partialRow, N: 0}); err != nil {
		t.Fatalf("partial NULL link insert = %v, want nil", err)
	}

	// Non-NULL missing parent fails with REFERENCE_VIOLATION (table & link metadata).
	badRow, err := Encode(child, []types.Value{types.Int64Value(101), types.Int64Value(9), types.Int64Value(9)})
	if err != nil {
		t.Fatal(err)
	}
	err = Apply(tx, acct, &child, "VALUES", Change{New: &badRow, N: 0})
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.ReferenceViolation {
		t.Fatalf("missing composite parent = %v, want REFERENCE_VIOLATION", err)
	}
	meta := errMetadata(t, de)
	if meta[reasons.MetadataTable.Name()] != "public.children" || meta[reasons.MetadataLink.Name()] != "p" {
		t.Errorf("REFERENCE_VIOLATION metadata = %v, want table=public.children link=p", meta)
	}

	// Insert child referencing (1, 3) and another referencing (4, 2):
	// Deleting parent (1, 2) MUST succeed because intersection of pa=1 ({200}) and pb=2 ({201}) is empty!
	c1, _ := Encode(child, []types.Value{types.Int64Value(200), types.Int64Value(1), types.Int64Value(3)})
	c2, _ := Encode(child, []types.Value{types.Int64Value(201), types.Int64Value(4), types.Int64Value(2)})
	if err := Apply(tx, acct, &child, "VALUES", Change{New: &c1, N: 0}, Change{New: &c2, N: 1}); err != nil {
		t.Fatalf("valid composite children insert = %v", err)
	}
	p12, _ := Encode(parent, []types.Value{types.Int64Value(1), types.Int64Value(2)})
	if err := Apply(tx, acct, &parent, "DELETE", Change{Old: &p12, N: 0}); err != nil {
		t.Fatalf("deleting unreferenced parent (1,2) with non-overlapping children = %v, want nil", err)
	}

	// Deleting parent (1, 3) MUST fail with DEPENDENTS_EXIST (objectType=link, objectName=children.p).
	p13, _ := Encode(parent, []types.Value{types.Int64Value(1), types.Int64Value(3)})
	err = Apply(tx, acct, &parent, "DELETE", Change{Old: &p13, N: 0})
	de, ok = errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.DependentsExist {
		t.Fatalf("deleting referenced parent (1,3) = %v, want DEPENDENTS_EXIST", err)
	}
	meta = errMetadata(t, de)
	if meta[reasons.MetadataObjectType.Name()] != "link" || meta[reasons.MetadataObjectName.Name()] != "children.p" {
		t.Errorf("DEPENDENTS_EXIST metadata = %v, want link children.p", meta)
	}

	// Builder.Truncation detects newly added IncomingTableLinks.
	noLinks := parentDef.Clone()
	noLinks.IncomingTableLinks = nil
	if err := (Builder{}).Truncation(noLinks, parentDef); !errors.Is(err, txn.ErrNewRule) {
		t.Errorf("Builder.Truncation with new IncomingTableLinks = %v, want ErrNewRule", err)
	}

	// CheckTableLinkTypes detects mismatched nominal/base link types.
	nom := types.NominalOf(types.NominalTarget{ID: 99, Schema: "public", Name: "aid"}, int64Type)
	mismatchedParent := parentDef.Clone()
	mismatchedParent.Columns[0].Type = nom
	mismatchedChild := childDef.Clone()
	mismatchedChild.Columns[1].Type = typestest.Nullable(int64Type)
	if err := CheckTableLinkTypes(fakeReader{10: mismatchedParent, 20: mismatchedChild}, 10, "public.parents"); err == nil {
		t.Errorf("CheckTableLinkTypes with mismatched nominal/base = nil, want DEPENDENTS_EXIST")
	}
}

type fakeReader map[catalog.ObjectID]catalog.Descriptor

func (f fakeReader) Name(catalog.ObjectID, string) (catalog.NameTarget, bool, error) {
	return catalog.NameTarget{}, false, nil
}

func (f fakeReader) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	d, ok := f[id]
	return d, ok, nil
}
