package rowwrite

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type recordingSink struct {
	*sink
	reads []commitrequest.Range
	srcs  []catalog.ReadName
}

func newRecordingSink() *recordingSink {
	return &recordingSink{sink: newSink()}
}

func (s *recordingSink) RecordRebuildRead(src catalog.ReadSource, rng commitrequest.Range) error {
	s.reads = append(s.reads, rng)
	if src != nil {
		s.srcs = append(s.srcs, src.ReadName())
	} else {
		s.srcs = append(s.srcs, catalog.ReadName{})
	}
	return nil
}

func TestBuilderRowsMergesBackfilledHiddenFieldsAndRowID(t *testing.T) {
	// SHARED table starts without RowIDs and without hidden column 3.
	oldDef := catalog.NewTable(40)
	oldDef.Shared = true
	if _, err := oldDef.AddColumn("id", int64Type); err != nil {
		t.Fatal(err)
	}
	if _, err := oldDef.AddColumn("name", stringType); err != nil {
		t.Fatal(err)
	}
	if err := oldDef.SetPrimaryKey("pk", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	newDef := oldDef.Clone()
	if _, err := newDef.AddColumn("hidden_wo", nullInt64); err != nil {
		t.Fatal(err)
	}
	newDef.Columns[2].Stage = catalog.StageWriteOnly
	newDef.Columns[2].HasOriginDefault = true
	newDef.Columns[2].OriginDefault = originOf(t, newDef.Columns[2], types.Int64Value(1))
	if _, err := newDef.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	newDef.Indexes[0].Stage = catalog.StageWriteOnly
	if !catalog.HasRowIDs(newDef) {
		t.Fatal("expected SHARED table with index to have row IDs")
	}

	oldTbl := codec.Prepare(catalog.TableRef{Def: oldDef, Name: "public.s", NameIdent: identOf("public", "s")})
	newTbl := codec.Prepare(catalog.TableRef{Def: newDef, Name: "public.s", NameIdent: identOf("public", "s")})

	// User updated row 1's PUBLIC column name from "old" to "user-new" without hidden_wo or RowID.
	userRow := encoded(t, oldTbl, []types.Value{types.Int64Value(1), types.StringValue("user-new")})
	// Backfill concurrently wrote RowID=42 and hidden_wo=999 into row 1 at L1.
	bfRow := encoded(t, newTbl, []types.Value{types.Int64Value(1), types.StringValue("old"), types.Int64Value(999)})
	bfStored := codec.PrependRowID(bfRow.Value(), ids.RowID(42))
	before := func(key []byte) ([]byte, bool, error) {
		if bytes.Equal(key, userRow.Key()) {
			return bfStored, true, nil
		}
		return nil, false, nil
	}
	s := newRecordingSink()
	b := Builder{Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Int64Value(0), nil }}
	if err := b.Rows(&rows{t: &oldTbl}, newDef, []txn.RowChange{{Key: userRow.Key(), Value: userRow.Value(), Origin: userRow.Key()}}, before, s); err != nil {
		t.Fatalf("Builder.Rows merge = %v, want nil", err)
	}
	gotVal, ok := s.puts[string(userRow.Key())]
	if !ok {
		t.Fatalf("missing put for row 1")
	}
	vals, rid, err := newTbl.DecodeRowWithID(userRow.Key(), gotVal)
	if err != nil {
		t.Fatal(err)
	}
	if rid != 42 {
		t.Errorf("merged rowID = %d, want 42", rid)
	}
	if !types.Equal(vals[1], types.StringValue("user-new")) {
		t.Errorf("PUBLIC column name = %v, want user-new", vals[1])
	}
	if !types.Equal(vals[2], types.Int64Value(999)) {
		t.Errorf("hidden_wo = %v, want 999 (merged from before(Origin) at L1)", vals[2])
	}

	// If before(Origin) does NOT physically contain hidden_wo yet, do not overwrite a value written by tx.
	bfNoHidden := codec.PrependRowID(encoded(t, oldTbl, []types.Value{types.Int64Value(1), types.StringValue("old")}).Value(), ids.RowID(42))
	userWithHidden := encoded(t, newTbl, []types.Value{types.Int64Value(1), types.StringValue("user-new"), types.Int64Value(555)})
	s2 := newRecordingSink()
	if err := b.Rows(&rows{t: &newTbl}, newDef, []txn.RowChange{{Key: userRow.Key(), Value: userWithHidden.Value(), Origin: userRow.Key()}}, func([]byte) ([]byte, bool, error) {
		return bfNoHidden, true, nil
	}, s2); err != nil {
		t.Fatalf("Builder.Rows without physical hidden field = %v", err)
	}
	vals2, rid2, err := newTbl.DecodeRowWithID(userRow.Key(), s2.puts[string(userRow.Key())])
	if err != nil {
		t.Fatal(err)
	}
	if rid2 != 42 || !types.Equal(vals2[2], types.Int64Value(555)) {
		t.Errorf("got (rid=%d, hidden_wo=%v), want (42, 555)", rid2, vals2[2])
	}
}

func TestBuilderRowsAllocatesSharedRowIDWhenMissing(t *testing.T) {
	oldDef := catalog.NewTable(41)
	oldDef.Shared = true
	_, _ = oldDef.AddColumn("id", int64Type)
	_, _ = oldDef.AddColumn("tag", stringType)
	_ = oldDef.SetPrimaryKey("pk", []catalog.ColumnID{1})
	newDef := oldDef.Clone()
	_, _ = newDef.AddIndex(2)
	newDef.Indexes[0].Stage = catalog.StageWriteOnly

	oldTbl := codec.Prepare(catalog.TableRef{Def: oldDef, Name: "public.sh", NameIdent: identOf("public", "sh")})
	newTbl := codec.Prepare(catalog.TableRef{Def: newDef, Name: "public.sh", NameIdent: identOf("public", "sh")})

	existing := encoded(t, oldTbl, []types.Value{types.Int64Value(1), types.StringValue("old")})
	updated := encoded(t, oldTbl, []types.Value{types.Int64Value(1), types.StringValue("new")})
	inserted := encoded(t, oldTbl, []types.Value{types.Int64Value(2), types.StringValue("ins")})
	deleted := encoded(t, oldTbl, []types.Value{types.Int64Value(3), types.StringValue("del")})

	var nextID ids.RowID
	b := Builder{
		Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
		AllocRowID: func(tid catalog.ObjectID, kt keyspace.Tenant) (ids.RowID, error) {
			if tid != 41 || kt != keyspace.NoTenant() {
				t.Fatalf("unexpected AllocRowID(%d, %v)", tid, kt)
			}
			nextID++
			return nextID, nil
		},
	}
	before := func(key []byte) ([]byte, bool, error) {
		switch {
		case bytes.Equal(key, existing.Key()):
			return existing.Value(), true, nil
		case bytes.Equal(key, deleted.Key()):
			return deleted.Value(), true, nil
		}
		return nil, false, nil
	}
	s := newRecordingSink()
	changes := []txn.RowChange{
		{Key: updated.Key(), Value: updated.Value(), Origin: existing.Key()},
		{Key: inserted.Key(), Value: inserted.Value()},
		{Key: deleted.Key(), Deleted: true, Origin: deleted.Key()},
	}
	if err := b.Rows(&rows{t: &oldTbl}, newDef, changes, before, s); err != nil {
		t.Fatalf("Builder.Rows shared RowID alloc = %v", err)
	}
	if nextID != 2 {
		t.Fatalf("allocated %d RowIDs, want 2 (UPDATE + INSERT, not DELETE)", nextID)
	}
	_, ridUpd, err := newTbl.DecodeRowWithID(updated.Key(), s.puts[string(updated.Key())])
	if err != nil || ridUpd == 0 {
		t.Fatalf("updated rowID = (%d, %v), want non-zero", ridUpd, err)
	}
	_, ridIns, err := newTbl.DecodeRowWithID(inserted.Key(), s.puts[string(inserted.Key())])
	if err != nil || ridIns == 0 || ridIns == ridUpd {
		t.Fatalf("inserted rowID = (%d, %v), want distinct non-zero", ridIns, err)
	}
	if !s.deleted[string(deleted.Key())] {
		t.Fatalf("deleted row with rowID=0 was not deleted")
	}
	mapKey, err := tablekey.RowIdMapKey(41, keyspace.NoTenant(), ridUpd)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := s.puts[string(mapKey)]; !ok {
		t.Fatalf("missing RowIdMap entry for newly allocated rowID %d", ridUpd)
	}
}

func TestBuilderRowsProbesChecksUniquesAndLinksAndRepointedTargetUnique(t *testing.T) {
	// Re-pointed TargetUnique with identical columns is unchanged (no ErrNewRule even without Catalog).
	parent := catalog.NewTable(50)
	_, _ = parent.AddColumn("id", int64Type)
	_, _ = parent.AddColumn("code", stringType)
	_ = parent.SetPrimaryKey("pk", []catalog.ColumnID{1})
	u1, _ := parent.AddUnique("u1", []catalog.ColumnID{2})
	u2, _ := parent.AddUnique("u2", []catalog.ColumnID{2})
	oldParent := parent.Clone()
	oldParent.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: 51, Link: 1, TableName: "public.child", LinkName: "l", Enforced: true, TargetUnique: u1})
	newParent := parent.Clone()
	newParent.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: 51, Link: 1, TableName: "public.child", LinkName: "l", Enforced: true, TargetUnique: u2})
	if got := newLinks(oldParent, newParent); len(got) != 0 {
		t.Fatalf("re-pointed TargetUnique with identical columns treated as new: %+v", got)
	}

	// Different target columns IS treated as new.
	u3, _ := newParent.AddUnique("u3", []catalog.ColumnID{1, 2})
	diffParent := parent.Clone()
	diffParent.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: 51, Link: 1, TableName: "public.child", LinkName: "l", Enforced: true, TargetUnique: u3})
	if got := newLinks(oldParent, diffParent); len(got) != 1 {
		t.Fatalf("different target columns not treated as new: %+v", got)
	}

	// Newly staged CHECK (StageWriteOnly) runs Check callback; StageDeleteOnly does not.
	tbl := codec.Prepare(catalog.TableRef{Def: parent, Name: "public.parent", NameIdent: identOf("public", "parent")})
	withCheckWO := parent.Clone()
	_, _ = withCheckWO.AddCheck("ck_pos", catalog.Expression{SQL: "id > 0"})
	withCheckWO.Checks[0].Stage = catalog.StageWriteOnly
	bad := encoded(t, tbl, []types.Value{types.Int64Value(-1), types.StringValue("a")})
	badVal := codec.PrependRowID(bad.Value(), ids.RowID(1))
	bCheck := Builder{
		Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
		Check: func(_ *catalog.Table, _ string, _ dberr.Ident, ck catalog.Check, row []types.Value) error {
			if row[0].AsInt64() <= 0 {
				return dberr.New(reasons.CheckViolation, "check failed")
			}
			return nil
		},
	}
	err := bCheck.Rows(&rows{t: &tbl}, withCheckWO, []txn.RowChange{{Key: bad.Key(), Value: badVal}}, func([]byte) ([]byte, bool, error) { return nil, false, nil }, newRecordingSink())
	wantReason(t, "newly staged WRITE_ONLY CHECK", err, reasons.CheckViolation)

	withCheckDO := withCheckWO.Clone()
	withCheckDO.Checks[0].Stage = catalog.StageDeleteOnly
	if err := bCheck.Rows(&rows{t: &tbl}, withCheckDO, []txn.RowChange{{Key: bad.Key(), Value: badVal}}, func([]byte) ([]byte, bool, error) { return nil, false, nil }, newRecordingSink()); err != nil {
		t.Fatalf("StageDeleteOnly CHECK unexpectedly failed: %v", err)
	}

	// Newly staged UNIQUE detects duplicate at L1 and records RebuildRead when clean.
	noUnique := catalog.NewTable(52)
	_, _ = noUnique.AddColumn("id", int64Type)
	_, _ = noUnique.AddColumn("email", stringType)
	_ = noUnique.SetPrimaryKey("pk", []catalog.ColumnID{1})
	withUnique := noUnique.Clone()
	uid, _ := withUnique.AddUnique("u_email", []catalog.ColumnID{2})
	withUnique.Uniques[0].Stage = catalog.StageWriteOnly
	oldU := codec.Prepare(catalog.TableRef{Def: noUnique, Name: "public.users", NameIdent: identOf("public", "users")})
	newU := codec.Prepare(catalog.TableRef{Def: withUnique, Name: "public.users", NameIdent: identOf("public", "users")})
	r1 := encoded(t, newU, []types.Value{types.Int64Value(1), types.StringValue("a@x")})
	r2 := encoded(t, newU, []types.Value{types.Int64Value(2), types.StringValue("a@x")})
	r1Val := codec.PrependRowID(r1.Value(), ids.RowID(1))
	r2Val := codec.PrependRowID(r2.Value(), ids.RowID(2))
	dupEntry, err := tablekey.UniqueEntryKey(52, uid, keyspace.NoTenant(), []tablekey.EntryValue{tablekey.EntryOf(tablekey.String("a@x"), false)}, []tablekey.Value{tablekey.Int64(2)})
	if err != nil {
		t.Fatal(err)
	}
	bDup := Builder{
		Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
		Scan: func(lower, upper []byte, fn func(key, value []byte) error) error {
			if bytes.Compare(dupEntry, lower) >= 0 && (upper == nil || bytes.Compare(dupEntry, upper) < 0) {
				return fn(dupEntry, nil)
			}
			return nil
		},
	}
	err = bDup.Rows(&rows{t: &oldU}, withUnique, []txn.RowChange{{Key: r1.Key(), Value: r1Val}}, func([]byte) ([]byte, bool, error) { return nil, false, nil }, newRecordingSink())
	wantReason(t, "newly staged UNIQUE duplicate at L1", err, reasons.UniqueViolation)

	// Same-batch duplicate also fails with UNIQUE_VIOLATION.
	sClean := newRecordingSink()
	bClean := Builder{
		Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
		Scan:    func(_, _ []byte, _ func(key, value []byte) error) error { return nil },
	}
	err = bClean.Rows(&rows{t: &oldU}, withUnique, []txn.RowChange{{Key: r1.Key(), Value: r1Val}, {Key: r2.Key(), Value: r2Val}}, func([]byte) ([]byte, bool, error) { return nil, false, nil }, sClean)
	wantReason(t, "newly staged UNIQUE in-batch duplicate", err, reasons.UniqueViolation)

	// Clean insert records RebuildRead on the UNIQUE constraint span.
	sProbe := newRecordingSink()
	if err := bClean.Rows(&rows{t: &oldU}, withUnique, []txn.RowChange{{Key: r1.Key(), Value: r1Val}}, func([]byte) ([]byte, bool, error) { return nil, false, nil }, sProbe); err != nil {
		t.Fatalf("clean UNIQUE rebuild failed: %v", err)
	}
	if len(sProbe.reads) != 1 || sProbe.srcs[0].KeyType != catalog.KeyTypeUnique {
		t.Fatalf("RebuildReads = (%d reads, srcs=%+v), want 1 UNIQUE read", len(sProbe.reads), sProbe.srcs)
	}
}

func TestBuilderRowsProbesOutgoingAndIncomingEnforcedLinks(t *testing.T) {
	parentDef, childDef := func() (*catalog.Table, *catalog.Table) {
		p, c := linkedPair(t, false)
		return p.Def, c.Def
	}()
	// Strip link from old snapshots so links are newly staged.
	childNoLink := childDef.Clone()
	childNoLink.Links = nil
	childWithLink := childDef.Clone()
	childWithLink.Links[0].Stage = catalog.StageWriteOnly
	childWithLink.PendingDDL = []catalog.PendingDDL{catalog.PendingAddLink{
		Header: catalog.PendingDDLHeader{JobID: testJobID(t, 9), Stage: catalog.StageWriteOnly, StopSeq: 1},
		LinkID: childWithLink.Links[0].ID,
	}}

	parentNoIn := parentDef.Clone()
	parentWithIn := parentDef.Clone()
	parentWithIn.AddIncomingTableLink(catalog.IncomingTableLink{
		ChildKind: catalog.KindTable, Table: childDef.ID, Link: childDef.Links[0].ID,
		TableName: "public.children", LinkName: "l", Enforced: true, Stage: catalog.StageWriteOnly,
	})

	pTbl := codec.Prepare(catalog.TableRef{Def: parentDef, Name: "public.parents", NameIdent: identOf("public", "parents")})
	cOld := codec.Prepare(catalog.TableRef{Def: childNoLink, Name: "public.children", NameIdent: identOf("public", "children")})
	cNew := codec.Prepare(catalog.TableRef{Def: childWithLink, Name: "public.children", NameIdent: identOf("public", "children")})

	pRow := encoded(t, pTbl, []types.Value{types.Int64Value(7), types.StringValue("k")})
	cRow := encoded(t, cNew, []types.Value{types.Int64Value(100), types.Int64Value(7), types.Null()})
	cRowVal := codec.PrependRowID(cRow.Value(), ids.RowID(10))

	cat := func(defs ...*catalog.Table) catalog.Reader {
		m := map[string][]byte{}
		for _, d := range defs {
			m[string(catalog.DescriptorKey(d.ID))] = encodedDefinition(t, d)
		}
		return catalog.Get(func(key []byte) ([]byte, bool, error) {
			v, ok := m[string(key)]
			return v, ok, nil
		})
	}

	// Outgoing link missing parent fails with REFERENCE_VIOLATION.
	bMissing := Builder{
		Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
		Catalog: cat(parentWithIn, childWithLink),
		Scan:    func(_, _ []byte, _ func(key, value []byte) error) error { return nil },
	}
	err := bMissing.Rows(&rows{t: &cOld}, childWithLink, []txn.RowChange{{Key: cRow.Key(), Value: cRowVal}}, func([]byte) ([]byte, bool, error) { return nil, false, nil }, newRecordingSink())
	wantReason(t, "outgoing ENFORCED link missing parent", err, reasons.ReferenceViolation)

	// Outgoing link with parent present succeeds and records RebuildRead.
	sOut := newRecordingSink()
	err = bMissing.Rows(&rows{t: &cOld}, childWithLink, []txn.RowChange{{Key: cRow.Key(), Value: cRowVal}}, func(key []byte) ([]byte, bool, error) {
		if bytes.Equal(key, pRow.Key()) {
			return codec.PrependRowID(pRow.Value(), ids.RowID(1)), true, nil
		}
		return nil, false, nil
	}, sOut)
	if err != nil {
		t.Fatalf("outgoing ENFORCED link with parent = %v, want nil", err)
	}
	if len(sOut.reads) != 1 || sOut.srcs[0].Object != "parents" {
		t.Fatalf("outgoing link RebuildReads = (%d, %+v), want 1 read on parents", len(sOut.reads), sOut.srcs)
	}

	// Incoming link via bitmap index detects child and returns DEPENDENTS_EXIST.
	childIx := childWithLink.Indexes[0]
	fwdKey, err := tablekey.BitmapForwardKey(childWithLink.ID, childIx.ID, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(7)), 0)
	if err != nil {
		t.Fatal(err)
	}
	bHasChild := Builder{
		Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
		Catalog: cat(parentWithIn, childWithLink),
		Scan: func(lower, upper []byte, fn func(key, value []byte) error) error {
			if bytes.Compare(fwdKey, lower) >= 0 && (upper == nil || bytes.Compare(fwdKey, upper) < 0) {
				return fn(fwdKey, []byte{1})
			}
			return nil
		},
	}
	pOldTbl := codec.Prepare(catalog.TableRef{Def: parentNoIn, Name: "public.parents", NameIdent: identOf("public", "parents")})
	pStored := codec.PrependRowID(pRow.Value(), ids.RowID(1))
	err = bHasChild.Rows(&rows{t: &pOldTbl}, parentWithIn, []txn.RowChange{{Key: pRow.Key(), Deleted: true, Origin: pRow.Key()}}, func(key []byte) ([]byte, bool, error) {
		if bytes.Equal(key, pRow.Key()) {
			return pStored, true, nil
		}
		return nil, false, nil
	}, newRecordingSink())
	wantReason(t, "incoming ENFORCED link bitmap match", err, reasons.DependentsExist)

	// Incoming link with no child succeeds and records RebuildRead on child index.
	sIn := newRecordingSink()
	bNoChild := Builder{
		Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
		Catalog: cat(parentWithIn, childWithLink),
		Scan:    func(_, _ []byte, _ func(key, value []byte) error) error { return nil },
	}
	err = bNoChild.Rows(&rows{t: &pOldTbl}, parentWithIn, []txn.RowChange{{Key: pRow.Key(), Deleted: true, Origin: pRow.Key()}}, func(key []byte) ([]byte, bool, error) {
		if bytes.Equal(key, pRow.Key()) {
			return pStored, true, nil
		}
		return nil, false, nil
	}, sIn)
	if err != nil {
		t.Fatalf("incoming ENFORCED link clean delete = %v", err)
	}
	if len(sIn.reads) != 1 || sIn.srcs[0].Object != "children" || sIn.srcs[0].KeyType != catalog.KeyTypeIndex {
		t.Fatalf("incoming link RebuildReads = (%d, %+v), want 1 INDEX read on children", len(sIn.reads), sIn.srcs)
	}
}
