package sysview

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestSystemViewsHideNonPublicOnlineDDLElements(t *testing.T) {
	parent := catalog.NewTable(10)
	if _, err := parent.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := parent.AddColumn("name", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if err := parent.SetPrimaryKey("parent_pk", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := parent.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := parent.AddUnique("u_pub", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	if _, err := parent.AddCheck("ck_pub", catalog.Expression{SQL: "id > 0"}); err != nil {
		t.Fatal(err)
	}
	if _, err := parent.AddLink(catalog.Link{
		Name: "l_pub", Columns: []catalog.ColumnID{1}, TargetTable: parent.ID,
		TargetSchema: "public", TargetName: "parent", Enforced: false,
	}); err != nil {
		t.Fatal(err)
	}
	parent.AddIncomingTableLink(catalog.IncomingTableLink{
		ChildKind: catalog.KindTable, Table: parent.ID, Link: 1,
		TableName: "public.parent", LinkName: "l_pub", Enforced: false,
	})

	// Insert a non-public staged column before "name" so ordinal_position must skip it.
	parent.MaxColumnID++
	hiddenColID := parent.MaxColumnID
	parent.Columns = []catalog.Column{
		parent.Columns[0],
		{
			ID: hiddenColID, Name: "hidden_col", Type: types.Of(types.String),
			Default: &catalog.Expression{SQL: "'x'"}, Stage: catalog.StageDeleteOnly,
		},
		parent.Columns[1],
	}
	jid1, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000101")
	if err != nil {
		t.Fatal(err)
	}
	parent.PendingDDL = append(parent.PendingDDL, catalog.PendingBackfillColumn{
		Header:   catalog.PendingDDLHeader{JobID: jid1, Stage: catalog.StageDeleteOnly},
		ColumnID: hiddenColID,
	})
	parent.MaxIndexID++
	shadowIx := parent.MaxIndexID
	parent.Indexes = append(parent.Indexes, catalog.Index{
		ID: shadowIx, Column: 2, KeyVersion: catalog.KeyVersion1, Stage: catalog.StageWriteOnly,
	})
	jid2, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000102")
	if err != nil {
		t.Fatal(err)
	}
	parent.PendingDDL = append(parent.PendingDDL, catalog.PendingRebuildKey{
		Header:     catalog.PendingDDLHeader{JobID: jid2, Stage: catalog.StageWriteOnly},
		Target:     catalog.RebuildIndexTarget{IndexID: shadowIx},
		KeyVersion: catalog.KeyVersion1,
	})
	parent.MaxConstraintID++
	parent.Uniques = append(parent.Uniques, catalog.Unique{
		ID: parent.MaxConstraintID, Name: "u_hidden", Columns: []catalog.ColumnID{1, 2},
		KeyVersion: catalog.KeyVersion1, Stage: catalog.StageWriteOnly,
	})
	jid5, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000105")
	if err != nil {
		t.Fatal(err)
	}
	parent.PendingDDL = append(parent.PendingDDL, catalog.PendingAddUnique{
		Header:       catalog.PendingDDLHeader{JobID: jid5, Stage: catalog.StageWriteOnly},
		ConstraintID: parent.MaxConstraintID,
	})
	parent.MaxConstraintID++
	parent.Checks = append(parent.Checks, catalog.Check{
		ID: parent.MaxConstraintID, Name: "ck_hidden", Condition: catalog.Expression{SQL: "id < 100"}, Stage: catalog.StageWriteOnly,
	})
	jid3, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000103")
	if err != nil {
		t.Fatal(err)
	}
	parent.PendingDDL = append(parent.PendingDDL, catalog.PendingAddCheck{
		Header:       catalog.PendingDDLHeader{JobID: jid3, Stage: catalog.StageWriteOnly},
		ConstraintID: parent.MaxConstraintID,
	})
	parent.MaxLinkID++
	hiddenLID := parent.MaxLinkID
	parent.Links = append(parent.Links, catalog.Link{
		ID: hiddenLID, Name: "l_hidden", Columns: []catalog.ColumnID{2}, TargetTable: parent.ID,
		TargetSchema: "public", TargetName: "parent", Enforced: true, Stage: catalog.StageWriteOnly,
	})
	parent.AddIncomingTableLink(catalog.IncomingTableLink{
		ChildKind: catalog.KindTable, Table: parent.ID, Link: hiddenLID,
		TableName: "public.parent", LinkName: "l_hidden", Enforced: true, Stage: catalog.StageWriteOnly,
	})
	jid4, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000104")
	if err != nil {
		t.Fatal(err)
	}
	parent.PendingDDL = append(parent.PendingDDL, catalog.PendingAddLink{
		Header: catalog.PendingDDLHeader{JobID: jid4, Stage: catalog.StageWriteOnly},
		LinkID: hiddenLID,
	})

	s := newState()
	s.object(t, catalog.PublicID, "parent", parent)
	nsTarget, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	nsDesc, err := catalog.EncodeDescriptor(&catalog.Namespace{ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(catalog.NameKey(catalog.NoNamespace, catalog.PublicName), nsTarget); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(catalog.DescriptorKey(catalog.PublicID), nsDesc); err != nil {
		t.Fatal(err)
	}

	ctx := s.context(t, "")
	var gotCols []string
	var gotOrds []uint64
	if err := readColumns(ctx, func(r systemviews.ColumnsRow[types.Value]) error {
		gotCols = append(gotCols, r.ColumnName.AsString())
		gotOrds = append(gotOrds, r.OrdinalPosition.AsUint64())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotCols, []string{"id", "name"}) || !slices.Equal(gotOrds, []uint64{1, 2}) {
		t.Fatalf("system.columns = (%v, %v), want ([id name], [1 2])", gotCols, gotOrds)
	}

	var gotIndexes []string
	if err := readIndexes(ctx, func(r systemviews.IndexesRow[types.Value]) error {
		gotIndexes = append(gotIndexes, r.ColumnName.AsString())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotIndexes, []string{"name"}) {
		t.Fatalf("system.indexes = %v, want [name]", gotIndexes)
	}

	var gotConstraints []string
	if err := readConstraints(ctx, func(r systemviews.ConstraintsRow[types.Value]) error {
		gotConstraints = append(gotConstraints, r.ConstraintName.AsString())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotConstraints, []string{"parent_pk", "u_pub", "ck_pub"}) {
		t.Fatalf("system.constraints = %v, want [parent_pk u_pub ck_pub]", gotConstraints)
	}

	var gotLinks []string
	if err := readLinks(ctx, func(r systemviews.LinksRow[types.Value]) error {
		gotLinks = append(gotLinks, r.LinkName.AsString())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotLinks, []string{"l_pub"}) {
		t.Fatalf("system.links = %v, want [l_pub]", gotLinks)
	}
}

func TestSystemAutoIncrementsHidesNonPublicColumns(t *testing.T) {
	tbl := catalog.NewTable(20)
	pkID, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	pubAI, err := tbl.AddColumn("pub_seq", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	tbl.Columns[1].AutoIncrement = true
	if err := tbl.SetPrimaryKey("ai_pk", []catalog.ColumnID{pkID}); err != nil {
		t.Fatal(err)
	}
	tbl.MaxColumnID++
	delAI := tbl.MaxColumnID
	tbl.Columns = append(tbl.Columns, catalog.Column{
		ID: delAI, Name: "del_seq", Type: types.Of(types.Int64), AutoIncrement: true, Stage: catalog.StageDeleteOnly,
	})
	tbl.MaxColumnID++
	woAI := tbl.MaxColumnID
	tbl.Columns = append(tbl.Columns, catalog.Column{
		ID: woAI, Name: "wo_seq", Type: types.Of(types.Int64), AutoIncrement: true, Stage: catalog.StageWriteOnly,
	})
	jid1, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000201")
	if err != nil {
		t.Fatal(err)
	}
	jid2, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000202")
	if err != nil {
		t.Fatal(err)
	}
	tbl.PendingDDL = []catalog.PendingDDL{
		catalog.PendingBackfillColumn{Header: catalog.PendingDDLHeader{JobID: jid1, Stage: catalog.StageDeleteOnly}, ColumnID: delAI},
		catalog.PendingBackfillColumn{Header: catalog.PendingDDLHeader{JobID: jid2, Stage: catalog.StageWriteOnly}, ColumnID: woAI},
	}

	s := newState()
	s.object(t, catalog.PublicID, "ai_tbl", tbl)
	nsTarget, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	nsDesc, err := catalog.EncodeDescriptor(&catalog.Namespace{ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(catalog.NameKey(catalog.NoNamespace, catalog.PublicName), nsTarget); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(catalog.DescriptorKey(catalog.PublicID), nsDesc); err != nil {
		t.Fatal(err)
	}
	for _, entry := range []struct {
		col catalog.ColumnID
		val uint64
	}{{pubAI, 3}, {delAI, 7}, {woAI, 9}} {
		key, err := tablekey.AutoIncrementKey(tbl.ID, entry.col, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		val, err := proto.Marshal(&internalv1.AutoIncrementCounter{HighestNumber: entry.val})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Put(key, val); err != nil {
			t.Fatal(err)
		}
	}

	ctx := s.context(t, "")
	var got []string
	if err := readAutoIncrements(ctx, func(r systemviews.AutoIncrementsRow[types.Value]) error {
		got = append(got, r.ColumnName.AsString())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"pub_seq"}) {
		t.Fatalf("system.auto_increments = %v, want [pub_seq]", got)
	}
}
