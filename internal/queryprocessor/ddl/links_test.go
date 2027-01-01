package ddl

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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

	// DROP TYPE fails with DEPENDENTS_EXIST naming the column s2.u.id.
	err := DropType(tx, 10, "t_id", "s1.t_id", 20)
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.DependentsExist {
		t.Fatalf("DropType in use = %v, want DEPENDENTS_EXIST", err)
	}
	meta := errMetadata(t, de)
	if meta[reasons.MetadataObjectType.Name()] != "COLUMN" || meta[reasons.MetadataObjectName.Name()] != "s2.u.id" {
		t.Errorf("DropType metadata = %v, want COLUMN s2.u.id", meta)
	}

	// DROP SCHEMA s1 CASCADE fails because s2.u still uses s1.t_id.
	_, err = DropNamespace(tx, acct, 10, "s1", true)
	de, ok = errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.DependentsExist {
		t.Fatalf("DropNamespace s1 CASCADE with cross-schema user = %v, want DEPENDENTS_EXIST", err)
	}

	// Drop s2.u, then DROP SCHEMA s1 CASCADE succeeds.
	if _, err := DropTable(tx, 11, "u", "s2.u", 30, false); err != nil {
		t.Fatalf("DropTable s2.u = %v", err)
	}
	if _, err := DropNamespace(tx, acct, 10, "s1", true); err != nil {
		t.Fatalf("DropNamespace s1 CASCADE after dropping cross-schema user = %v", err)
	}
}

// CheckTableLinkTypes fails when a column of a link and the column of the
// primary key of its target do not have the same type, as a nominal type
// and its base type do not.
func TestCheckTableLinkTypesRejectsANominalTypeAgainstItsBase(t *testing.T) {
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
	parentDef.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: 20, Link: linkID, TableName: "public.children", LinkName: "p", Enforced: true})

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

// CheckTableLinkTypes checks the incoming links of a Stream and of a Queue
// as it checks those of a table: a primary key column that changes to a
// nominal type no longer matches the column of the link of the events.
func TestCheckTableLinkTypesChecksTheLinksOfStreamsAndQueues(t *testing.T) {
	parent := catalog.NewTable(10)
	_, _ = parent.AddColumn("id", int64Type)
	_ = parent.SetPrimaryKey("_pk", []catalog.ColumnID{1})
	events := catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns:     []catalog.Column{{ID: 1, Name: "note", Type: nullString}, {ID: 2, Name: "invoice_id", Type: nullInt64}},
			MaxColumnID: 2,
			MaxLinkID:   1,
			Links:       []catalog.Link{{ID: 1, Name: "invoice", Columns: []catalog.ColumnID{2}, TargetTable: 10, TargetSchema: "public", TargetName: "invoices"}},
		},
	}
	stream := catalog.NewStream(20)
	stream.Schema = events.Clone()
	queue := &catalog.Queue{ID: 30, Schema: events.Clone()}
	for _, c := range []struct {
		kind  catalog.ObjectKind
		child catalog.Descriptor
		full  string
	}{
		{catalog.KindStream, stream, "public.invoice_events"},
		{catalog.KindQueue, queue, "public.invoice_jobs"},
	} {
		p := parent.Clone()
		p.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: c.kind, Table: c.child.Object().ID, Link: 1, TableName: c.full, LinkName: "invoice"})
		if err := CheckTableLinkTypes(fakeReader{10: p, c.child.Object().ID: c.child}, 10, "public.invoices"); err != nil {
			t.Errorf("the link of the %s with the type of the primary key: CheckTableLinkTypes = %v, want nil", c.kind, err)
		}
		p.Columns[0].Type = types.NominalOf(types.NominalTarget{ID: 99, Schema: "public", Name: "invoice_id"}, int64Type)
		err := CheckTableLinkTypes(fakeReader{10: p, c.child.Object().ID: c.child}, 10, "public.invoices")
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.DependentsExist {
			t.Fatalf("the link of the %s with the base of a nominal primary key: CheckTableLinkTypes = %v, want DEPENDENTS_EXIST", c.kind, err)
		}
		meta := errMetadata(t, de)
		if meta[reasons.MetadataObjectType.Name()] != "LINK" || meta[reasons.MetadataObjectName.Name()] != c.full+".invoice" {
			t.Errorf("the link of the %s: metadata = %v, want LINK %s.invoice", c.kind, meta, c.full)
		}
	}
}

// The check of the links of a Stream or a Queue at the end of the
// transaction names the link by the name that its object has then, which
// the target of the link holds: a RENAME TO after the change that the check
// follows gives the new name.
func TestCheckTableLinkTypesNamesTheLinkOfEventsByTheirNameAtTheEnd(t *testing.T) {
	parent := catalog.NewTable(10)
	_, _ = parent.AddColumn("id", types.NominalOf(types.NominalTarget{ID: 99, Schema: "public", Name: "invoice_id"}, int64Type))
	_ = parent.SetPrimaryKey("_pk", []catalog.ColumnID{1})
	events := catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns:     []catalog.Column{{ID: 1, Name: "invoice_id", Type: int64Type}},
			MaxColumnID: 1,
			MaxLinkID:   1,
			Links:       []catalog.Link{{ID: 1, Name: "invoice", Columns: []catalog.ColumnID{1}, TargetTable: 10, TargetSchema: "public", TargetName: "invoices"}},
		},
	}
	stream := catalog.NewStream(20)
	stream.Schema = events.Clone()
	queue := &catalog.Queue{ID: 30, Schema: events.Clone()}
	for _, c := range []struct {
		kind  catalog.ObjectKind
		child catalog.Descriptor
	}{{catalog.KindStream, stream}, {catalog.KindQueue, queue}} {
		p := parent.Clone()
		p.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: c.kind, Table: c.child.Object().ID, Link: 1, TableName: "public.renamed", LinkName: "invoice"})
		err := CheckTableLinkTypes(fakeReader{10: p, c.child.Object().ID: c.child}, c.child.Object().ID, "public.before")
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.DependentsExist {
			t.Fatalf("the link of the %s to a nominal primary key: CheckTableLinkTypes = %v, want DEPENDENTS_EXIST", c.kind, err)
		}
		if meta := errMetadata(t, de); meta[reasons.MetadataObjectName.Name()] != "public.renamed.invoice" {
			t.Errorf("the link of the renamed %s: metadata = %v, want public.renamed.invoice", c.kind, meta)
		}
	}
}

func TestAddPendingTypeUserEnforcesDefinitionAndCatalogLimits(t *testing.T) {
	target := types.NominalTarget{ID: 20, Schema: "public", Name: "org_id", IsTenant: true}

	t.Run("definition_limit", func(t *testing.T) {
		tx := &memTxn{keys: map[string][]byte{}}
		nt := &catalog.NominalType{ID: target.ID, Base: stringType, IsTenant: true}
		longName := "public." + strings.Repeat("t", 120)
		// Compute the exact encoded size of one TypeUser entry and pack just
		// below DefinitionMaxBytes so adding one more crosses the limit.
		seed := catalog.TypeUser{UserKind: catalog.KindTable, Table: 100, Column: 1, TableName: longName}
		baseRaw, err := catalog.EncodeDescriptor(nt)
		if err != nil {
			t.Fatal(err)
		}
		nt.Users = []catalog.TypeUser{seed}
		oneRaw, err := catalog.EncodeDescriptor(nt)
		if err != nil {
			t.Fatal(err)
		}
		perUser := len(oneRaw) - len(baseRaw)
		count := (catalog.DefinitionMaxBytes - len(baseRaw)) / perUser
		nt.Users = make([]catalog.TypeUser, count)
		for i := range count {
			nt.Users[i] = catalog.TypeUser{
				UserKind: catalog.KindTable, Table: catalog.ObjectID(100 + i), Column: 1, TableName: longName,
			}
		}
		raw, err := catalog.EncodeDescriptor(nt)
		if err != nil {
			t.Fatal(err)
		}
		for len(raw) > catalog.DefinitionMaxBytes {
			nt.Users = nt.Users[:len(nt.Users)-1]
			raw, err = catalog.EncodeDescriptor(nt)
			if err != nil {
				t.Fatal(err)
			}
		}
		for {
			nt.Users = append(nt.Users, catalog.TypeUser{
				UserKind: catalog.KindTable, Table: catalog.ObjectID(100 + len(nt.Users)), Column: 1, TableName: longName,
			})
			nextRaw, eerr := catalog.EncodeDescriptor(nt)
			if eerr != nil {
				t.Fatal(eerr)
			}
			if len(nextRaw) > catalog.DefinitionMaxBytes {
				nt.Users = nt.Users[:len(nt.Users)-1]
				break
			}
			raw = nextRaw
		}
		if len(raw) > catalog.DefinitionMaxBytes {
			t.Fatalf("seed descriptor already exceeds limit: %d > %d", len(raw), catalog.DefinitionMaxBytes)
		}
		if err := tx.Put(catalog.DescriptorKey(target.ID), raw); err != nil {
			t.Fatal(err)
		}
		err = addPendingTypeUser(tx, target, 99999, 1, longName)
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.SizeLimitExceeded {
			t.Fatalf("addPendingTypeUser over DefinitionMaxBytes = %v, want SIZE_LIMIT_EXCEEDED", err)
		}
		if meta := errMetadata(t, de); meta[reasons.MetadataLimit.Name()] != "definition" {
			t.Fatalf("metadata = %v, want limit=definition", meta)
		}
	})

	t.Run("catalog_growth_limit", func(t *testing.T) {
		tx := &memTxn{keys: map[string][]byte{}}
		nt := &catalog.NominalType{ID: target.ID, Base: stringType, IsTenant: true}
		rawNT, err := catalog.EncodeDescriptor(nt)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(catalog.DescriptorKey(target.ID), rawNT); err != nil {
			t.Fatal(err)
		}
		// Seed raw descriptor values totaling exactly catalog.MaxBytes so the
		// single added TypeUser pushes the catalog past MaxBytes.
		remaining := catalog.MaxBytes - len(rawNT)
		chunk := make([]byte, catalog.DefinitionMaxBytes)
		for id := catalog.ObjectID(1000); remaining > 0; id++ {
			n := min(remaining, len(chunk))
			if err := tx.Put(catalog.DescriptorKey(id), chunk[:n]); err != nil {
				t.Fatal(err)
			}
			remaining -= n
		}
		if got, err := tx.CatalogBytes(); err != nil || got != catalog.MaxBytes {
			t.Fatalf("seeded CatalogBytes = (%d, %v), want %d", got, err, catalog.MaxBytes)
		}
		err = addPendingTypeUser(tx, target, 2000, 1, fmt.Sprintf("public.%s", strings.Repeat("u", 40)))
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.SizeLimitExceeded {
			t.Fatalf("addPendingTypeUser over catalog.MaxBytes = %v, want SIZE_LIMIT_EXCEEDED", err)
		}
		if meta := errMetadata(t, de); meta[reasons.MetadataLimit.Name()] != "catalog" {
			t.Fatalf("metadata = %v, want limit=catalog", meta)
		}
	})
}

func TestObjectColumnsEvent(t *testing.T) {
	tx := &memTxn{keys: map[string][]byte{}}
	ev := catalog.NewEvent(88)
	ev.MaxColumnID = 1
	ev.Columns = []catalog.Column{{ID: 1, Name: "amount", Type: int64Type, Stage: catalog.StagePublic}}
	raw, err := catalog.EncodeDescriptor(ev)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(catalog.DescriptorKey(ev.ID), raw); err != nil {
		t.Fatal(err)
	}
	cols, err := objectColumns(tx, ev.ID)
	if err != nil {
		t.Fatalf("objectColumns(Event): %v", err)
	}
	if len(cols) != 1 || cols[0].ID != 1 || cols[0].Name != "amount" {
		t.Fatalf("objectColumns(Event) = %+v, want [amount]", cols)
	}
}
