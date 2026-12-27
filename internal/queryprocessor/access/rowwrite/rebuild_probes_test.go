package rowwrite

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type recordingSink struct {
	*sink
	reads []commitrequest.Range
	srcs  []catalog.ReadName
	steps []opt.Val[int]
}

func newRecordingSink() *recordingSink {
	return &recordingSink{sink: newSink()}
}

func (s *recordingSink) RecordRebuildRead(src catalog.ReadSource, rng commitrequest.Range, step opt.Val[int]) error {
	s.reads = append(s.reads, rng)
	s.steps = append(s.steps, step)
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
	st1, err := newTbl.DecodeStored(userRow.Key(), gotVal)
	if err != nil {
		t.Fatal(err)
	}
	kv1, err := st1.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	vals, rid := kv1.Values(), kv1.RowID()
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
	st2, err := newTbl.DecodeStored(userRow.Key(), s2.puts[string(userRow.Key())])
	if err != nil {
		t.Fatal(err)
	}
	kv2, err := st2.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	vals2, rid2 := kv2.Values(), kv2.RowID()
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
	stUpd, err := newTbl.DecodeStored(updated.Key(), s.puts[string(updated.Key())])
	if err != nil || stUpd.RowID() == 0 {
		t.Fatalf("updated rowID = (%d, %v), want non-zero", stUpd.RowID(), err)
	}
	ridUpd := stUpd.RowID()
	stIns, err := newTbl.DecodeStored(inserted.Key(), s.puts[string(inserted.Key())])
	if err != nil || stIns.RowID() == 0 || stIns.RowID() == ridUpd {
		t.Fatalf("inserted rowID = (%d, %v), want distinct non-zero", stIns.RowID(), err)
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
		CheckReads: func(*catalog.Table, string, catalog.Check) ([]int, error) {
			return []int{0}, nil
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

	// Incoming link via bitmap index detects child and returns txn.ErrNewRule.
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
	if !errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("incoming ENFORCED link bitmap match = %v, want txn.ErrNewRule", err)
	}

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

func TestApplyAndApplyRowUpdateUnbackfilledSharedRowAllocatesRowID(t *testing.T) {
	for _, singleRow := range []bool{false, true} {
		name := "Apply"
		if singleRow {
			name = "ApplyRow"
		}
		t.Run(name, func(t *testing.T) {
			def := catalog.NewTable(60)
			def.Shared = true
			_, _ = def.AddColumn("id", int64Type)
			_, _ = def.AddColumn("tag", stringType)
			_ = def.SetPrimaryKey("pk", []catalog.ColumnID{1})
			ixID, _ := def.AddIndex(2)
			tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.sh", NameIdent: identOf("public", "sh")})

			oldRow := encoded(t, tbl, []types.Value{types.Int64Value(1), types.StringValue("old")})
			newRow := encoded(t, tbl, []types.Value{types.Int64Value(1), types.StringValue("new")})
			// Un-backfilled SHARED row has RowID == 0.
			if oldRow.RowID() != 0 {
				t.Fatalf("setup oldRow.RowID() = %d, want 0", oldRow.RowID())
			}

			mem := newBitmapMemTxn()
			mem.keys[string(oldRow.Key())] = oldRow.Value()
			acct := statementAccount(t)
			var err error
			if singleRow {
				err = ApplyRow(mem, acct, &tbl, "UPDATE", Change{Old: opt.Some(kvOf(t, tbl, *oldRow)), New: newRow})
			} else {
				err = Apply(mem, acct, &tbl, "UPDATE", Change{Old: opt.Some(kvOf(t, tbl, *oldRow)), New: newRow})
			}
			if err != nil {
				t.Fatalf("%s failed: %v", name, err)
			}
			storedVal, ok := mem.keys[string(oldRow.Key())]
			if !ok {
				t.Fatalf("missing updated row")
			}
			rid, _, err := codec.DecodeRowIDPrefix(def.ID, storedVal)
			if err != nil || rid == 0 {
				t.Fatalf("DecodeRowIDPrefix = (rid=%d, err=%v), want non-zero valid rowID", rid, err)
			}
			mapKey, err := tablekey.RowIdMapKey(def.ID, keyspace.NoTenant(), rid)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := mem.keys[string(mapKey)]; !ok {
				t.Fatalf("missing RowIdMap entry for allocated rowID %d", rid)
			}
			fwdKey, err := tablekey.BitmapForwardKey(def.ID, ixID, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.String("new")), tablekey.BitmapChunkID(rid))
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := mem.keys[string(fwdKey)]; !ok {
				t.Fatalf("missing forward bitmap chunk for tag=new and rowID %d", rid)
			}
			revKey, err := tablekey.BitmapReverseKey(def.ID, ixID, keyspace.NoTenant(), rid)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := mem.keys[string(revKey)]; !ok {
				t.Fatalf("missing reverse bitmap entry for rowID %d", rid)
			}
		})
	}
}

func TestBuilderRowsTenantIsolationForTargetUniqueLinks(t *testing.T) {
	// TENANT KEY table with UNIQUE(code) where tenant_id is NOT in code.
	base := catalog.NewTable(61)
	_, _ = base.AddColumn("tenant_id", typestest.Tenant(types.Of(types.String)))
	_, _ = base.AddColumn("id", int64Type)
	_, _ = base.AddColumn("code", stringType)
	_, _ = base.AddColumn("ref_code", nullString)
	_ = base.SetPrimaryKey("pk", []catalog.ColumnID{1, 2})
	base.TenantColumn, base.TenantType = 1, typestest.TenantTypeID
	uCode, _ := base.AddUnique("u_code", []catalog.ColumnID{3})

	// (a) Cross-tenant parent move T1 -> T2 keeping code='dup' must still check T1 children.
	newIn := base.Clone()
	selfLinkID, _ := newIn.AddLink(catalog.Link{
		Name: "self_ref", Columns: []catalog.ColumnID{4}, TargetTable: base.ID,
		TargetSchema: "public", TargetName: "t", TargetUnique: uCode, Enforced: true, Stage: catalog.StageWriteOnly,
	})
	_, _ = newIn.AddIndex(4)
	newIn.AddIncomingTableLink(catalog.IncomingTableLink{
		ChildKind: catalog.KindTable, Table: base.ID, Link: selfLinkID,
		TableName: "public.t", LinkName: "self_ref", TargetUnique: uCode, Enforced: true, Stage: catalog.StageWriteOnly,
	})
	newIn.PendingDDL = []catalog.PendingDDL{catalog.PendingAddLink{
		Header: catalog.PendingDDLHeader{JobID: testJobID(t, 61), Stage: catalog.StageWriteOnly, StopSeq: 1},
		LinkID: selfLinkID,
	}}
	oldTbl := codec.Prepare(catalog.TableRef{Def: base, Name: "public.t", NameIdent: identOf("public", "t")})
	newTbl := codec.Prepare(catalog.TableRef{Def: newIn, Name: "public.t", NameIdent: identOf("public", "t")})

	t1 := tenantID(t, "t1")
	kt1, err := codec.KeyTenant(newIn, t1)
	if err != nil {
		t.Fatal(err)
	}
	oldParent := encoded(t, newTbl, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.StringValue("dup"), types.Null()})
	movedParent := encoded(t, newTbl, []types.Value{types.StringValue("t2"), types.Int64Value(1), types.StringValue("dup"), types.Null()})
	oldParentVal := codec.PrependRowID(oldParent.Value(), ids.RowID(1))
	movedParentVal := codec.PrependRowID(movedParent.Value(), ids.RowID(2))
	childFwdKey, err := tablekey.BitmapForwardKey(newIn.ID, newIn.Indexes[0].ID, kt1, tablekey.BitmapOf(tablekey.String("dup")), 0)
	if err != nil {
		t.Fatal(err)
	}
	catDesc := encodedDefinition(t, newIn)
	cat := catalog.Get(func(key []byte) ([]byte, bool, error) {
		if bytes.Equal(key, catalog.DescriptorKey(newIn.ID)) {
			return catDesc, true, nil
		}
		return nil, false, nil
	})
	var childChunk bitmap.Chunk
	childChunk.Set(99)
	childChunkBytes := childChunk.Encode()
	bMove := Builder{
		Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
		Catalog: cat,
		Scan: func(lower, upper []byte, fn func(key, value []byte) error) error {
			if bytes.Compare(childFwdKey, lower) >= 0 && (upper == nil || bytes.Compare(childFwdKey, upper) < 0) {
				return fn(childFwdKey, childChunkBytes)
			}
			return nil
		},
	}
	moveChanges := []txn.RowChange{
		{Key: oldParent.Key(), Deleted: true, Origin: oldParent.Key()},
		{Key: movedParent.Key(), Value: movedParentVal, Origin: oldParent.Key()},
	}
	err = bMove.Rows(&rows{t: &oldTbl}, newIn, moveChanges, func(key []byte) ([]byte, bool, error) {
		if bytes.Equal(key, oldParent.Key()) {
			return oldParentVal, true, nil
		}
		return nil, false, nil
	}, newRecordingSink())
	if !errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("cross-tenant parent move with T1 child = %v, want txn.ErrNewRule", err)
	}

	// (b) Self-link in T1 when only T2 has code='only-t2' in out must fail REFERENCE_VIOLATION.
	rowT1 := encoded(t, newTbl, []types.Value{types.StringValue("t1"), types.Int64Value(10), types.StringValue("c1"), types.StringValue("only-t2")})
	rowT2 := encoded(t, newTbl, []types.Value{types.StringValue("t2"), types.Int64Value(20), types.StringValue("only-t2"), types.Null()})
	rowT1Val := codec.PrependRowID(rowT1.Value(), ids.RowID(10))
	rowT2Val := codec.PrependRowID(rowT2.Value(), ids.RowID(20))
	bSelf := Builder{
		Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
		Catalog: cat,
		Scan:    func(_, _ []byte, _ func(key, value []byte) error) error { return nil },
	}
	err = bSelf.Rows(&rows{t: &oldTbl}, newIn, []txn.RowChange{
		{Key: rowT1.Key(), Value: rowT1Val},
		{Key: rowT2.Key(), Value: rowT2Val},
	}, func([]byte) ([]byte, bool, error) { return nil, false, nil }, newRecordingSink())
	wantReason(t, "self-link in T1 targeting tuple only in T2", err, reasons.ReferenceViolation)
}

func TestBuilderRowsHiddenFieldMergeUsesOldStage(t *testing.T) {
	// (a) WRITE_ONLY -> PUBLIC must still merge col=999 written by backfill at L1.
	woDef := catalog.NewTable(62)
	_, _ = woDef.AddColumn("id", int64Type)
	_, _ = woDef.AddColumn("name", stringType)
	_, _ = woDef.AddColumn("col", nullInt64)
	_ = woDef.SetPrimaryKey("pk", []catalog.ColumnID{1})
	woDef.Columns[2].Stage = catalog.StageWriteOnly
	woDef.Columns[2].HasOriginDefault = true
	woDef.Columns[2].OriginDefault = originOf(t, woDef.Columns[2], types.Int64Value(1))
	pubDef := woDef.Clone()
	pubDef.Columns[2].Stage = catalog.StagePublic

	woTbl := codec.Prepare(catalog.TableRef{Def: woDef, Name: "public.h", NameIdent: identOf("public", "h")})
	pubTbl := codec.Prepare(catalog.TableRef{Def: pubDef, Name: "public.h", NameIdent: identOf("public", "h")})
	userRow := encoded(t, pubTbl, []types.Value{types.Int64Value(1), types.StringValue("user"), types.Null()})
	bfRow := encoded(t, pubTbl, []types.Value{types.Int64Value(1), types.StringValue("old"), types.Int64Value(999)})
	userStored := codec.PrependRowID(userRow.Value(), ids.RowID(1))
	bfStored := codec.PrependRowID(bfRow.Value(), ids.RowID(1))

	b := Builder{Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil }}
	s1 := newRecordingSink()
	if err := b.Rows(&rows{t: &woTbl}, pubDef, []txn.RowChange{{Key: userRow.Key(), Value: userStored, Origin: userRow.Key()}}, func(key []byte) ([]byte, bool, error) {
		if bytes.Equal(key, userRow.Key()) {
			return bfStored, true, nil
		}
		return nil, false, nil
	}, s1); err != nil {
		t.Fatalf("WRITE_ONLY -> PUBLIC merge failed: %v", err)
	}
	stPub, err := pubTbl.DecodeStored(userRow.Key(), s1.puts[string(userRow.Key())])
	if err != nil {
		t.Fatal(err)
	}
	kvPub, err := stPub.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	vals1 := kvPub.Values()
	if !types.Equal(vals1[1], types.StringValue("user")) || !types.Equal(vals1[2], types.Int64Value(999)) {
		t.Fatalf("WRITE_ONLY -> PUBLIC got (name=%v, col=%v), want (user, 999)", vals1[1], vals1[2])
	}

	// (b) PUBLIC -> WRITE_ONLY must preserve the user-written col=777 instead of reverting to prev col=111.
	userWrote := encoded(t, pubTbl, []types.Value{types.Int64Value(1), types.StringValue("user"), types.Int64Value(777)})
	prevRow := encoded(t, pubTbl, []types.Value{types.Int64Value(1), types.StringValue("old"), types.Int64Value(111)})
	userWroteStored := codec.PrependRowID(userWrote.Value(), ids.RowID(1))
	prevStored := codec.PrependRowID(prevRow.Value(), ids.RowID(1))
	s2 := newRecordingSink()
	if err := b.Rows(&rows{t: &pubTbl}, woDef, []txn.RowChange{{Key: userWrote.Key(), Value: userWroteStored, Origin: userWrote.Key()}}, func(key []byte) ([]byte, bool, error) {
		if bytes.Equal(key, userWrote.Key()) {
			return prevStored, true, nil
		}
		return nil, false, nil
	}, s2); err != nil {
		t.Fatalf("PUBLIC -> WRITE_ONLY merge failed: %v", err)
	}
	stWO, err := woTbl.DecodeStored(userWrote.Key(), s2.puts[string(userWrote.Key())])
	if err != nil {
		t.Fatal(err)
	}
	kvWO, err := stWO.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	vals2 := kvWO.Values()
	if !types.Equal(vals2[2], types.Int64Value(777)) {
		t.Fatalf("PUBLIC -> WRITE_ONLY got col=%v, want 777", vals2[2])
	}
}

func TestBuilderRowsSharedAdoptsBackfilledRowIDAndPreservesOrigin(t *testing.T) {
	oldDef := catalog.NewTable(63)
	oldDef.Shared = true
	_, _ = oldDef.AddColumn("id", int64Type)
	_, _ = oldDef.AddColumn("tag", stringType)
	_ = oldDef.SetPrimaryKey("pk", []catalog.ColumnID{1})
	newDef := oldDef.Clone()
	_, _ = newDef.AddIndex(2)
	newDef.Indexes[0].Stage = catalog.StageWriteOnly

	oldTbl := codec.Prepare(catalog.TableRef{Def: oldDef, Name: "public.sh", NameIdent: identOf("public", "sh")})
	newTbl := codec.Prepare(catalog.TableRef{Def: newDef, Name: "public.sh", NameIdent: identOf("public", "sh")})

	// ch.Value has RowID=50 (allocated at S0), while before(Origin) at L1 has RowID=42 (backfilled).
	userRow := encoded(t, newTbl, []types.Value{types.Int64Value(1), types.StringValue("new")})
	userStored := codec.PrependRowID(userRow.Value(), ids.RowID(50))
	bfRow := encoded(t, newTbl, []types.Value{types.Int64Value(1), types.StringValue("old")})
	bfStored := codec.PrependRowID(bfRow.Value(), ids.RowID(42))

	s := newRecordingSink()
	b := Builder{Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil }}
	err := b.Rows(&rows{t: &oldTbl}, newDef, []txn.RowChange{{Key: userRow.Key(), Value: userStored, Origin: userRow.Key()}}, func(key []byte) ([]byte, bool, error) {
		if bytes.Equal(key, userRow.Key()) {
			return bfStored, true, nil
		}
		return nil, false, nil
	}, s)
	if err != nil {
		t.Fatalf("Builder.Rows failed: %v", err)
	}
	stGot, err := newTbl.DecodeStored(userRow.Key(), s.puts[string(userRow.Key())])
	if err != nil {
		t.Fatal(err)
	}
	gotRID := stGot.RowID()
	if gotRID != 42 {
		t.Fatalf("rebuilt RowID = %d, want 42 (adopted from backfilled L1 row)", gotRID)
	}
	if !bytes.Equal(s.origins[string(userRow.Key())], userRow.Key()) {
		t.Fatalf("rebuilt origin = %x, want %x (preserved for RowOriginWrites)", s.origins[string(userRow.Key())], userRow.Key())
	}
	// Old bitmap entry for tag="old" at offset 42 must be cleared, and new tag="new" at 42 set.
	oldFwd, _ := tablekey.BitmapForwardKey(newDef.ID, newDef.Indexes[0].ID, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.String("old")), tablekey.BitmapChunkID(42))
	newFwd, _ := tablekey.BitmapForwardKey(newDef.ID, newDef.Indexes[0].ID, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.String("new")), tablekey.BitmapChunkID(42))
	if !slices.Contains(s.edits[string(oldFwd)][1], tablekey.BitmapChunkOffset(42)) {
		t.Fatalf("expected old tag bitmap bit 42 cleared")
	}
	if !slices.Contains(s.edits[string(newFwd)][0], tablekey.BitmapChunkOffset(42)) {
		t.Fatalf("expected new tag bitmap bit 42 set")
	}
}

func TestBuilderRowsFailClosedOnNilCallbacks(t *testing.T) {
	base := catalog.NewTable(64)
	_, _ = base.AddColumn("id", int64Type)
	_, _ = base.AddColumn("email", stringType)
	_ = base.SetPrimaryKey("pk", []catalog.ColumnID{1})
	tbl := codec.Prepare(catalog.TableRef{Def: base, Name: "public.t", NameIdent: identOf("public", "t")})
	row := encoded(t, tbl, []types.Value{types.Int64Value(1), types.StringValue("a@x")})
	storedRow := codec.PrependRowID(row.Value(), ids.RowID(1))
	nilBefore := func([]byte) ([]byte, bool, error) { return nil, false, nil }
	emptyBuilder := Builder{Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil }}

	// No new rules: nil Check/Scan/Catalog succeeds.
	if err := emptyBuilder.Rows(&rows{t: &tbl}, base.Clone(), []txn.RowChange{{Key: row.Key(), Value: storedRow}}, nilBefore, newRecordingSink()); err != nil {
		t.Fatalf("no new rules with nil callbacks = %v, want nil", err)
	}

	// New active CHECK with nil Check fails closed with ErrNewRule.
	withCheck := base.Clone()
	_, _ = withCheck.AddCheck("ck", catalog.Expression{SQL: "id > 0"})
	withCheck.Checks[0].Stage = catalog.StageWriteOnly
	if err := emptyBuilder.Rows(&rows{t: &tbl}, withCheck, []txn.RowChange{{Key: row.Key(), Value: storedRow}}, nilBefore, newRecordingSink()); !errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("new CHECK with nil Check = %v, want ErrNewRule", err)
	}
	// Delete-only batch does not apply CHECK.
	if err := emptyBuilder.Rows(&rows{t: &tbl}, withCheck, []txn.RowChange{{Key: row.Key(), Deleted: true}}, nilBefore, newRecordingSink()); err != nil {
		t.Fatalf("new CHECK on delete-only with nil Check = %v, want nil", err)
	}

	// New active UNIQUE with nil Scan fails closed with ErrNewRule.
	withUnique := base.Clone()
	_, _ = withUnique.AddUnique("u_email", []catalog.ColumnID{2})
	withUnique.Uniques[0].Stage = catalog.StageWriteOnly
	if err := emptyBuilder.Rows(&rows{t: &tbl}, withUnique, []txn.RowChange{{Key: row.Key(), Value: storedRow}}, nilBefore, newRecordingSink()); !errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("new UNIQUE with nil Scan = %v, want ErrNewRule", err)
	}

	// New active outgoing ENFORCED link with nil Catalog/Scan fails closed with ErrNewRule.
	withLink := base.Clone()
	_, _ = withLink.AddLink(catalog.Link{
		Name: "l", Columns: []catalog.ColumnID{1}, TargetTable: 99,
		TargetSchema: "public", TargetName: "p", Enforced: true, Stage: catalog.StageWriteOnly,
	})
	if err := emptyBuilder.Rows(&rows{t: &tbl}, withLink, []txn.RowChange{{Key: row.Key(), Value: storedRow}}, nilBefore, newRecordingSink()); !errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("new outgoing link with nil Catalog/Scan = %v, want ErrNewRule", err)
	}

	// New active CHECK with nil CheckReads fails closed with ErrNewRule (not codec.Every).
	withCheckReads := Builder{
		Default: emptyBuilder.Default,
		Check:   func(*catalog.Table, string, dberr.Ident, catalog.Check, []types.Value) error { return nil },
	}
	if err := withCheckReads.Rows(&rows{t: &tbl}, withCheck, []txn.RowChange{{Key: row.Key(), Value: storedRow}}, nilBefore, newRecordingSink()); !errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("new CHECK with nil CheckReads = %v, want ErrNewRule", err)
	}

	// New hidden generated column with nil GeneratedReads fails closed with ErrNewRule (not codec.Every).
	withGen := base.Clone()
	genID, err := withGen.AddColumn("g", int64Type)
	if err != nil {
		t.Fatal(err)
	}
	genPos, _ := withGen.ColumnIndex(genID)
	withGen.Columns[genPos].Stage = catalog.StageWriteOnly
	withGen.Columns[genPos].Generated = &catalog.Expression{SQL: "id + 1"}
	withGenBuilder := Builder{
		Default: emptyBuilder.Default,
		Generated: func(*catalog.Table, string, dberr.Ident, catalog.Column, []types.Value) (types.Value, error) {
			return types.Int64Value(2), nil
		},
	}
	if err := withGenBuilder.Rows(&rows{t: &tbl}, withGen, []txn.RowChange{{Key: row.Key(), Value: storedRow}}, nilBefore, newRecordingSink()); !errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("new generated column with nil GeneratedReads = %v, want ErrNewRule", err)
	}
}

func TestBuilderRowsChecksNewDeleteHooks(t *testing.T) {
	base := catalog.NewTable(64)
	_, _ = base.AddColumn("id", int64Type)
	_, _ = base.AddColumn("body", stringType)
	_ = base.SetPrimaryKey("pk", []catalog.ColumnID{1})
	tbl := codec.Prepare(catalog.TableRef{Def: base, Name: "public.t", NameIdent: identOf("public", "t")})
	row := encoded(t, tbl, []types.Value{types.Int64Value(1), types.StringValue("bad")})
	storedRow := codec.PrependRowID(row.Value(), ids.RowID(1))
	nilBefore := func([]byte) ([]byte, bool, error) { return nil, false, nil }
	stepIdx := opt.Some(3)

	withHook := base.Clone()
	if _, err := catalog.AddOnDeleteEmit(withHook, catalog.OnDeleteEmit{
		Name:   "h",
		Target: catalog.QueueTarget{ID: 90},
		Stage:  catalog.StageWriteOnly,
	}); err != nil {
		t.Fatal(err)
	}

	// Nil DeleteHookReads fails closed with ErrNewRule.
	noReads := Builder{
		Default:          func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
		CheckDeleteHooks: func(codec.Table, codec.Row) error { return nil },
	}
	if err := noReads.Rows(&rows{t: &tbl}, withHook, []txn.RowChange{{Key: row.Key(), Value: storedRow, Step: stepIdx}}, nilBefore, newRecordingSink()); !errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("new delete hook with nil DeleteHookReads = %v, want ErrNewRule", err)
	}

	// Nil CheckDeleteHooks fails closed with ErrNewRule.
	noCheck := Builder{
		Default:         noReads.Default,
		DeleteHookReads: func(*catalog.Table, string, dberr.Ident) ([]int, error) { return []int{1}, nil },
	}
	if err := noCheck.Rows(&rows{t: &tbl}, withHook, []txn.RowChange{{Key: row.Key(), Value: storedRow, Step: stepIdx}}, nilBefore, newRecordingSink()); !errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("new delete hook with nil CheckDeleteHooks = %v, want ErrNewRule", err)
	}

	// Wired hooks request read columns and wrap violations with stepIndex.
	var sawReads, sawCheck bool
	var sawBody string
	wantErr := dberr.New(reasons.CheckViolation, "hook check failed")
	wired := Builder{
		Default: noReads.Default,
		DeleteHookReads: func(*catalog.Table, string, dberr.Ident) ([]int, error) {
			sawReads = true
			return []int{1}, nil
		},
		CheckDeleteHooks: func(_ codec.Table, r codec.Row) error {
			sawCheck = true
			sawBody = r.Values[1].AsString()
			return wantErr
		},
	}
	err := wired.Rows(&rows{t: &tbl}, withHook, []txn.RowChange{{Key: row.Key(), Value: storedRow, Step: stepIdx}}, nilBefore, newRecordingSink())
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.CheckViolation {
		t.Fatalf("new delete hook check err = %v, want CHECK_VIOLATION", err)
	}
	if got, has := de.Value(reasons.MetadataStepIndex); !has || got != "3" {
		t.Fatalf("CHECK_VIOLATION stepIndex = (%q, %v), want (\"3\", true)", got, has)
	}
	if !sawReads || !sawCheck || sawBody != "bad" {
		t.Fatalf("hook callbacks = (reads=%v check=%v body=%q), want (true true \"bad\")", sawReads, sawCheck, sawBody)
	}

	// Promoting an already-active StageWriteOnly hook to StagePublic skips re-validation.
	oldActive := withHook.Clone()
	promoted := withHook.Clone()
	promoted.OnDeleteEmits[0].Stage = catalog.StagePublic
	oldTbl := codec.Prepare(catalog.TableRef{Def: oldActive, Name: "public.t", NameIdent: identOf("public", "t")})
	if err := noReads.Rows(&rows{t: &oldTbl}, promoted, []txn.RowChange{{Key: row.Key(), Value: storedRow, Step: stepIdx}}, nilBefore, newRecordingSink()); err != nil {
		t.Fatalf("promote StageWriteOnly->StagePublic = %v, want nil", err)
	}
}

func TestBuilderRowsStepIndexAndDefaultAndProbeStep(t *testing.T) {
	base := catalog.NewTable(65)
	_, _ = base.AddColumn("id", int64Type)
	_, _ = base.AddColumn("val", int64Type)
	_ = base.SetPrimaryKey("pk", []catalog.ColumnID{1})
	oldTbl := codec.Prepare(catalog.TableRef{Def: base, Name: "public.t", NameIdent: identOf("public", "t")})
	row := encoded(t, oldTbl, []types.Value{types.Int64Value(1), types.Int64Value(1)})
	storedRow := codec.PrependRowID(row.Value(), ids.RowID(1))
	nilBefore := func([]byte) ([]byte, bool, error) { return nil, false, nil }

	// Added NOT NULL column whose Default returns INVALID_VALUE / NOT_NULL_VIOLATION propagates stepIndex.
	withCol := base.Clone()
	_, _ = withCol.AddColumn("extra", int64Type)
	withCol.Columns[2].HasOriginDefault = true
	withCol.Columns[2].OriginDefault = originOf(t, withCol.Columns[2], types.Int64Value(0))
	bDefault := Builder{
		Default: func(*catalog.Table, catalog.Column) (types.Value, error) {
			return types.Value{}, dberr.New(reasons.InvalidValue, "bad default")
		},
	}
	errStep := bDefault.Rows(&rows{t: &oldTbl}, withCol, []txn.RowChange{{Key: row.Key(), Value: storedRow, Step: opt.Some(2)}}, nilBefore, newRecordingSink())
	de, ok := errors.AsType[*dberr.Error](errStep)
	if !ok || de.Reason() != reasons.InvalidValue {
		t.Fatalf("Default INVALID_VALUE with step = %v, want INVALID_VALUE", errStep)
	}
	if got, has := de.Value(reasons.MetadataStepIndex); !has || got != "2" {
		t.Fatalf("Default INVALID_VALUE stepIndex = (%q, %t), want (\"2\", true)", got, has)
	}
	errNoStep := bDefault.Rows(&rows{t: &oldTbl}, withCol, []txn.RowChange{{Key: row.Key(), Value: storedRow}}, nilBefore, newRecordingSink())
	deNo, ok := errors.AsType[*dberr.Error](errNoStep)
	if !ok || deNo.Reason() != reasons.InvalidValue {
		t.Fatalf("Default INVALID_VALUE without step = %v, want INVALID_VALUE", errNoStep)
	}
	if got, has := deNo.Value(reasons.MetadataStepIndex); has {
		t.Fatalf("Default INVALID_VALUE without step got stepIndex=%q, want absent", got)
	}

	// Added NOT NULL column with NULL default fails codec.Encode with NOT_NULL_VIOLATION and stepIndex.
	bNullDef := Builder{
		Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
	}
	errNN := bNullDef.Rows(&rows{t: &oldTbl}, withCol, []txn.RowChange{{Key: row.Key(), Value: storedRow, Step: opt.Some(3)}}, nilBefore, newRecordingSink())
	deNN, ok := errors.AsType[*dberr.Error](errNN)
	if !ok || deNN.Reason() != reasons.NotNullViolation {
		t.Fatalf("NOT_NULL_VIOLATION with step = %v, want NOT_NULL_VIOLATION", errNN)
	}
	if got, has := deNN.Value(reasons.MetadataStepIndex); !has || got != "3" {
		t.Fatalf("NOT_NULL_VIOLATION stepIndex = (%q, %t), want (\"3\", true)", got, has)
	}

	// RecordRebuildRead carries the row change's stepIndex.
	withUnique := base.Clone()
	_, _ = withUnique.AddUnique("u_val", []catalog.ColumnID{2})
	withUnique.Uniques[0].Stage = catalog.StageWriteOnly
	sProbe := newRecordingSink()
	bScan := Builder{
		Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
		Scan:    func(_, _ []byte, _ func(key, value []byte) error) error { return nil },
	}
	if err := bScan.Rows(&rows{t: &oldTbl}, withUnique, []txn.RowChange{{Key: row.Key(), Value: storedRow, Step: opt.Some(4)}}, nilBefore, sProbe); err != nil {
		t.Fatalf("UNIQUE probe failed: %v", err)
	}
	if len(sProbe.steps) != 1 || sProbe.steps[0] != opt.Some(4) {
		t.Fatalf("RecordRebuildRead steps = %+v, want [Some(4)]", sProbe.steps)
	}
}
