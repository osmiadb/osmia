package rowwrite

import (
	"errors"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
	linkID, _ := childDef.AddLink(catalog.Link{Name: "p", Columns: []catalog.ColumnID{2, 3}, TargetTable: 10, TargetSchema: "public", TargetName: "parents", Enforced: true})
	_, _ = childDef.AddIndex(2)
	_, _ = childDef.AddIndex(3)
	parentDef.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: 20, Link: linkID, TableName: "public.children", LinkName: "p", Enforced: true})

	parent := codec.Prepare(catalog.TableRef{
		Def:       parentDef,
		Name:      "public.parents",
		NameIdent: identOf("public", "parents"),
		Links: &catalog.Links{
			TableIncoming: []catalog.TableIncoming{{
				Def:       childDef,
				Name:      "public.children",
				NameIdent: identOf("public", "children"),
				Link:      childDef.Links[0],
				Columns:   []int{1, 2},
			}},
		},
	})
	child := codec.Prepare(catalog.TableRef{
		Def:       childDef,
		Name:      "public.children",
		NameIdent: identOf("public", "children"),
		Links: &catalog.Links{
			TableTargets: []catalog.TableTarget{{
				Def:       parentDef,
				Name:      "public.parents",
				NameIdent: identOf("public", "parents"),
				Link:      childDef.Links[0],
				Columns:   []int{1, 2},
			}},
		},
	})

	// Insert parent (1, 2) and (1, 3) and (4, 2).
	for _, vals := range [][]types.Value{
		{types.Int64Value(1), types.Int64Value(2)},
		{types.Int64Value(1), types.Int64Value(3)},
		{types.Int64Value(4), types.Int64Value(2)},
	} {
		row, err := codec.Encode(parent, vals)
		if err != nil {
			t.Fatal(err)
		}
		if err := Apply(tx, acct, &parent, "VALUES", Change{New: &row, N: 0}); err != nil {
			t.Fatal(err)
		}
	}

	// Partial NULL child row succeeds without matching parent.
	partialRow, err := codec.Encode(child, []types.Value{types.Int64Value(100), types.Int64Value(999), types.Null()})
	if err != nil {
		t.Fatal(err)
	}
	if err := Apply(tx, acct, &child, "VALUES", Change{New: &partialRow, N: 0}); err != nil {
		t.Fatalf("partial NULL link insert = %v, want nil", err)
	}

	// Non-NULL missing parent fails with REFERENCE_VIOLATION (table & link metadata).
	badRow, err := codec.Encode(child, []types.Value{types.Int64Value(101), types.Int64Value(9), types.Int64Value(9)})
	if err != nil {
		t.Fatal(err)
	}
	err = Apply(tx, acct, &child, "VALUES", Change{New: &badRow, N: 0})
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.ReferenceViolation {
		t.Fatalf("missing composite parent = %v, want REFERENCE_VIOLATION", err)
	}
	meta := errMetadata(t, de)
	if meta[reasons.MetadataObjectType.Name()] != "TABLE" || meta[reasons.MetadataObjectName.Name()] != "public.children" || meta[reasons.MetadataLink.Name()] != "p" {
		t.Errorf("REFERENCE_VIOLATION metadata = %v, want objectType=TABLE objectName=public.children link=p", meta)
	}

	// Insert child referencing (1, 3) and another referencing (4, 2):
	// Deleting parent (1, 2) MUST succeed because intersection of pa=1 ({200}) and pb=2 ({201}) is empty!
	c1, _ := codec.Encode(child, []types.Value{types.Int64Value(200), types.Int64Value(1), types.Int64Value(3)})
	c2, _ := codec.Encode(child, []types.Value{types.Int64Value(201), types.Int64Value(4), types.Int64Value(2)})
	if err := Apply(tx, acct, &child, "VALUES", Change{New: &c1, N: 0}, Change{New: &c2, N: 1}); err != nil {
		t.Fatalf("valid composite children insert = %v", err)
	}
	p12 := storedRow(t, tx, parent, []types.Value{types.Int64Value(1), types.Int64Value(2)})
	if err := Apply(tx, acct, &parent, "DELETE", Change{Old: opt.Some(p12), N: 0}); err != nil {
		t.Fatalf("deleting unreferenced parent (1,2) with non-overlapping children = %v, want nil", err)
	}

	// Deleting parent (1, 3) MUST fail with DEPENDENTS_EXIST (objectType=LINK, objectName=public.children.p).
	p13 := storedRow(t, tx, parent, []types.Value{types.Int64Value(1), types.Int64Value(3)})
	err = Apply(tx, acct, &parent, "DELETE", Change{Old: opt.Some(p13), N: 0})
	de, ok = errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.DependentsExist {
		t.Fatalf("deleting referenced parent (1,3) = %v, want DEPENDENTS_EXIST", err)
	}
	meta = errMetadata(t, de)
	if meta[reasons.MetadataObjectType.Name()] != "LINK" || meta[reasons.MetadataObjectName.Name()] != "public.children.p" {
		t.Errorf("DEPENDENTS_EXIST metadata = %v, want LINK public.children.p", meta)
	}

	// Builder.Truncation detects newly added IncomingTableLinks.
	noLinks := parentDef.Clone()
	noLinks.IncomingTableLinks = nil
	if err := (Builder{}).Truncation(noLinks, parentDef); !errors.Is(err, txn.ErrNewRule) {
		t.Errorf("Builder.Truncation with new IncomingTableLinks = %v, want ErrNewRule", err)
	}
}

// A new default LINK to a table puts no rule on its rows, whether a table, a
// Stream, or a Queue has it, so a TRUNCATE TABLE that checked the links at
// an earlier definition needs no new check. A new ENFORCED link needs one.
func TestOnlyANewEnforcedLinkIsANewRuleOnTheTruncationOfItsTarget(t *testing.T) {
	parent := catalog.NewTable(10)
	_, _ = parent.AddColumn("id", int64Type)
	_ = parent.SetPrimaryKey("_pk", []catalog.ColumnID{1})
	for _, c := range []struct {
		kind     catalog.ObjectKind
		enforced bool
		want     error
	}{
		{catalog.KindTable, false, nil},
		{catalog.KindStream, false, nil},
		{catalog.KindQueue, false, nil},
		{catalog.KindTable, true, txn.ErrNewRule},
	} {
		def := parent.Clone()
		def.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: c.kind, Table: 20, Link: 1, TableName: "public.child", LinkName: "p", Enforced: c.enforced})
		if err := (Builder{}).Truncation(parent, def); !errors.Is(err, c.want) || (err == nil) != (c.want == nil) {
			t.Errorf("Truncation after a new link of a %s, ENFORCED %t = %v, want %v", c.kind, c.enforced, err, c.want)
		}
	}
}
