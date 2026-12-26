package rowwrite

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestBuildAgainStageWriteOnlyColumnModes(t *testing.T) {
	base := catalog.NewTable(88)
	if _, err := base.AddColumn("id", int64Type); err != nil {
		t.Fatal(err)
	}
	if _, err := base.AddColumn("x", int64Type); err != nil {
		t.Fatal(err)
	}
	if err := base.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}

	// Old schema has columns in StageDeleteOnly (so foreground writes omit them).
	oldDef := base.Clone()
	defID, err := oldDef.AddColumn("u", nullInt64)
	if err != nil {
		t.Fatal(err)
	}
	oldDef.Columns[2].Stage = catalog.StageDeleteOnly
	oldDef.Columns[2].Default = &catalog.Expression{SQL: "100"}
	oldDef.Columns[2].HasOriginDefault = true
	genID, err := oldDef.AddColumn("g", int64Type)
	if err != nil {
		t.Fatal(err)
	}
	oldDef.Columns[3].Stage = catalog.StageDeleteOnly
	oldDef.Columns[3].Generated = &catalog.Expression{SQL: "x * 2"}
	oldDef.Columns[3].HasOriginDefault = true
	aiID, err := oldDef.AddColumn("n", int64Type)
	if err != nil {
		t.Fatal(err)
	}
	oldDef.Columns[4].Stage = catalog.StageDeleteOnly
	oldDef.Columns[4].AutoIncrement = true
	oldDef.Columns[4].HasOriginDefault = true

	newDef := oldDef.Clone()
	newDef.Columns[2].Stage = catalog.StageWriteOnly
	newDef.Columns[3].Stage = catalog.StageWriteOnly
	newDef.Columns[4].Stage = catalog.StageWriteOnly

	oldTbl := codec.Prepare(catalog.TableRef{Def: oldDef, Name: "public.t", NameIdent: identOf("public", "t")})
	newTbl := codec.Prepare(catalog.TableRef{Def: newDef, Name: "public.t", NameIdent: identOf("public", "t")})

	// Row 1 exists in L1 with explicit NULL for u (must be preserved on UPDATE),
	// missing g (must be recomputed), missing n (must stay missing on UPDATE).
	r1Prev, err := codec.EncodeOmit(newTbl, []types.Value{types.Int64Value(1), types.Int64Value(10), types.Null(), types.Null(), types.Null()}, []catalog.ColumnID{genID, aiID})
	if err != nil {
		t.Fatal(err)
	}
	r1PrevVal := codec.PrependRowID(r1Prev.Value(), ids.RowID(1))
	// Row 2 exists in L1 with all three columns missing.
	r2Prev, err := codec.Encode(oldTbl, []types.Value{types.Int64Value(2), types.Int64Value(5), types.Null(), types.Null(), types.Null()})
	if err != nil {
		t.Fatal(err)
	}
	r2PrevVal := codec.PrependRowID(r2Prev.Value(), ids.RowID(2))
	// Foreground writes under oldDef (StageDeleteOnly omits u, g, n):
	upd1 := encoded(t, oldTbl, []types.Value{types.Int64Value(1), types.Int64Value(11), types.Null(), types.Null(), types.Null()})
	upd2 := encoded(t, oldTbl, []types.Value{types.Int64Value(2), types.Int64Value(6), types.Null(), types.Null(), types.Null()})
	ins3 := encoded(t, oldTbl, []types.Value{types.Int64Value(3), types.Int64Value(7), types.Null(), types.Null(), types.Null()})

	before := func(key []byte) ([]byte, bool, error) {
		switch {
		case bytes.Equal(key, upd1.Key()):
			return r1PrevVal, true, nil
		case bytes.Equal(key, upd2.Key()):
			return r2PrevVal, true, nil
		default:
			return nil, false, nil
		}
	}

	var allocs int64
	b := Builder{
		Default: func(_ *catalog.Table, c catalog.Column) (types.Value, error) {
			if c.ID == defID {
				return types.Int64Value(100), nil
			}
			return types.Null(), nil
		},
		Generated: func(_ *catalog.Table, _ string, _ dberr.Ident, c catalog.Column, row []types.Value) (types.Value, error) {
			if c.ID != genID {
				return types.Null(), nil
			}
			x := row[1].AsInt64()
			return types.Int64Value(x * 2), nil
		},
		GeneratedReads: func(*catalog.Table, string, catalog.Column) ([]int, error) {
			return []int{1}, nil
		},
		AllocAuto: func(_ *catalog.Table, _ dberr.Ident, c catalog.Column, _ []types.Value) (types.Value, error) {
			if c.ID != aiID {
				return types.Null(), nil
			}
			allocs++
			return types.Int64Value(500 + allocs), nil
		},
	}

	s := newRecordingSink()
	changes := []txn.RowChange{
		{Key: upd1.Key(), Value: codec.PrependRowID(upd1.Value(), ids.RowID(1)), Origin: upd1.Key(), Step: opt.Some(0)},
		{Key: upd2.Key(), Value: codec.PrependRowID(upd2.Value(), ids.RowID(2)), Origin: upd2.Key(), Step: opt.Some(1)},
		{Key: ins3.Key(), Value: codec.PrependRowID(ins3.Value(), ids.RowID(3)), Step: opt.Some(2)},
	}
	if err := b.Rows(&rows{t: &oldTbl}, newDef, changes, before, s); err != nil {
		t.Fatalf("Builder.Rows = %v, want nil", err)
	}
	if allocs != 1 {
		t.Fatalf("AllocAuto calls = %d, want 1 (INSERT only; UPDATE keeps AUTO_INCREMENT missing)", allocs)
	}

	// Row 1: explicit NULL for u preserved (present, not missing), g=22, n missing.
	st1, err := newTbl.DecodeStored(upd1.Key(), s.puts[string(upd1.Key())])
	if err != nil {
		t.Fatal(err)
	}
	kv1, err := st1.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	v1, m1 := kv1.Values(), kv1.Missing()
	if !v1[2].IsNull() || slices.Contains(m1, defID) {
		t.Errorf("row 1 u = (%v, missing=%v), want explicit NULL present", v1[2], m1)
	}
	if !types.Equal(v1[3], types.Int64Value(22)) || slices.Contains(m1, genID) {
		t.Errorf("row 1 g = (%v, missing=%v), want 22 present", v1[3], m1)
	}
	if !slices.Equal(m1, []catalog.ColumnID{aiID}) {
		t.Errorf("row 1 missing = %v, want [%d]", m1, aiID)
	}

	// Row 2: missing u populated with default 100, g=12, n missing.
	st2, err := newTbl.DecodeStored(upd2.Key(), s.puts[string(upd2.Key())])
	if err != nil {
		t.Fatal(err)
	}
	kv2, err := st2.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	v2, m2 := kv2.Values(), kv2.Missing()
	if !types.Equal(v2[2], types.Int64Value(100)) || !types.Equal(v2[3], types.Int64Value(12)) {
		t.Errorf("row 2 = %v, want u=100, g=12", v2)
	}
	if !slices.Equal(m2, []catalog.ColumnID{aiID}) {
		t.Errorf("row 2 missing = %v, want [%d]", m2, aiID)
	}

	// Row 3 (INSERT): u=100, g=14, n=501, nothing missing.
	st3, err := newTbl.DecodeStored(ins3.Key(), s.puts[string(ins3.Key())])
	if err != nil {
		t.Fatal(err)
	}
	kv3, err := st3.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	v3, m3 := kv3.Values(), kv3.Missing()
	if !types.Equal(v3[2], types.Int64Value(100)) || !types.Equal(v3[3], types.Int64Value(14)) || !types.Equal(v3[4], types.Int64Value(501)) {
		t.Errorf("row 3 = %v, want u=100, g=14, n=501", v3)
	}
	if len(m3) != 0 {
		t.Errorf("row 3 missing = %v, want none", m3)
	}

	// Generated evaluation error preserves exact reason and attaches stepIndex.
	bErr := b
	bErr.Generated = func(*catalog.Table, string, dberr.Ident, catalog.Column, []types.Value) (types.Value, error) {
		return types.Value{}, dberr.NewMsg(reasons.DivisionByZero, dberr.Sprintf("division by zero"))
	}
	err = bErr.Rows(&rows{t: &oldTbl}, newDef, []txn.RowChange{
		{Key: upd1.Key(), Value: codec.PrependRowID(upd1.Value(), ids.RowID(1)), Origin: upd1.Key(), Step: opt.Some(7)},
	}, before, newRecordingSink())
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.DivisionByZero {
		t.Fatalf("generated eval error = %v, want DIVISION_BY_ZERO", err)
	}
	if step, has := de.Value(reasons.MetadataStepIndex); !has || step != "7" {
		t.Fatalf("stepIndex = (%v, %v), want (7, true)", step, has)
	}
}

func TestBuildAgainStageWriteOnlyAddLinkEnforced(t *testing.T) {
	parent := catalog.NewTable(90)
	if _, err := parent.AddColumn("id", int64Type); err != nil {
		t.Fatal(err)
	}
	if err := parent.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	child := catalog.NewTable(91)
	if _, err := child.AddColumn("id", int64Type); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddColumn("pid", int64Type); err != nil {
		t.Fatal(err)
	}
	if err := child.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddIndex(2); err != nil {
		t.Fatal(err)
	}

	childWithLink := child.Clone()
	linkID, err := childWithLink.AddLink(catalog.Link{
		Name:         "p",
		Columns:      []catalog.ColumnID{2},
		TargetTable:  parent.ID,
		TargetSchema: "public",
		TargetName:   "parent",
		Enforced:     true,
		Stage:        catalog.StageWriteOnly,
	})
	if err != nil {
		t.Fatal(err)
	}
	childWithLink.PendingDDL = []catalog.PendingDDL{
		catalog.PendingAddLink{Header: catalog.PendingDDLHeader{JobID: testJobID(t, 1), Stage: catalog.StageWriteOnly}, LinkID: linkID},
	}
	parentWithIn := parent.Clone()
	parentWithIn.AddIncomingTableLink(catalog.IncomingTableLink{
		ChildKind: catalog.KindTable,
		Table:     child.ID,
		Link:      linkID,
		TableName: "public.child",
		LinkName:  "p",
		Enforced:  true,
		Stage:     catalog.StageWriteOnly,
	})

	childTbl := codec.Prepare(catalog.TableRef{Def: child, Name: "public.child", NameIdent: identOf("public", "child")})
	parentTbl := codec.Prepare(catalog.TableRef{Def: parent, Name: "public.parent", NameIdent: identOf("public", "parent")})

	childRow := encoded(t, childTbl, []types.Value{types.Int64Value(1), types.Int64Value(99)})
	childRowVal := codec.PrependRowID(childRow.Value(), ids.RowID(1))
	parentRow := encoded(t, parentTbl, []types.Value{types.Int64Value(99)})
	parentRowVal := codec.PrependRowID(parentRow.Value(), ids.RowID(10))

	cat := colLinkCatalog{parent.ID: parentWithIn, child.ID: childWithLink}
	b := Builder{
		Catalog: cat,
		Scan:    func([]byte, []byte, func([]byte, []byte) error) error { return nil },
	}
	// Child outgoing probe fails with REFERENCE_VIOLATION and stepIndex when parent row is missing.
	err = b.Rows(&rows{t: &childTbl}, childWithLink, []txn.RowChange{
		{Key: childRow.Key(), Value: childRowVal, Step: opt.Some(4)},
	}, func([]byte) ([]byte, bool, error) { return nil, false, nil }, newRecordingSink())
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.ReferenceViolation {
		t.Fatalf("child outgoing error = %v, want REFERENCE_VIOLATION", err)
	}
	if step, has := de.Value(reasons.MetadataStepIndex); !has || step != "4" {
		t.Fatalf("stepIndex = (%v, %v), want (4, true)", step, has)
	}

	// Parent incoming probe returns txn.ErrNewRule when a child row references the deleted parent key.
	bIn := Builder{
		Catalog: cat,
		Scan: func(_, _ []byte, fn func([]byte, []byte) error) error {
			return fn(childRow.Key(), childRowVal)
		},
	}
	err = bIn.Rows(&rows{t: &parentTbl}, parentWithIn, []txn.RowChange{
		{Key: parentRow.Key(), Deleted: true, Origin: parentRow.Key(), Step: opt.Some(2)},
	}, func(k []byte) ([]byte, bool, error) {
		if bytes.Equal(k, parentRow.Key()) {
			return parentRowVal, true, nil
		}
		return nil, false, nil
	}, newRecordingSink())
	if !errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("parent incoming error = %v, want txn.ErrNewRule", err)
	}
}

func TestBuildAgainFinalizedColumnMissingFromRowIsNewRule(t *testing.T) {
	old := catalog.NewTable(92)
	if _, err := old.AddColumn("id", int64Type); err != nil {
		t.Fatal(err)
	}
	if _, err := old.AddColumn("x", int64Type); err != nil {
		t.Fatal(err)
	}
	if err := old.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := old.AddColumn("n", int64Type); err != nil {
		t.Fatal(err)
	}
	old.Columns[2].Stage = catalog.StageWriteOnly
	old.Columns[2].AutoIncrement = true
	old.Columns[2].HasOriginDefault = true
	def := old.Clone()
	def.Columns[2].Stage = catalog.StagePublic
	def.Columns[2].HasOriginDefault = false

	oldTbl := codec.Prepare(catalog.TableRef{Def: old, Name: "public.t", NameIdent: identOf("public", "t")})
	values := []types.Value{types.Int64Value(1), types.Int64Value(2), types.Null()}
	stored := encoded(t, oldTbl, []types.Value{values[0], values[1], types.Int64Value(7)})
	written, err := codec.EncodeOmit(oldTbl, values, []catalog.ColumnID{3})
	if err != nil {
		t.Fatal(err)
	}
	err = Builder{}.Rows(&rows{t: &oldTbl}, def, []txn.RowChange{
		{Key: stored.Key(), Value: codec.PrependRowID(written.Value(), ids.RowID(1)), Origin: stored.Key(), Step: opt.Some(0)},
	}, func([]byte) ([]byte, bool, error) {
		return codec.PrependRowID(stored.Value(), ids.RowID(1)), true, nil
	}, newRecordingSink())
	if !errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("Builder.Rows = %v, want txn.ErrNewRule", err)
	}
}

type colLinkCatalog map[catalog.ObjectID]catalog.Descriptor

func (c colLinkCatalog) Name(catalog.ObjectID, string) (catalog.NameTarget, bool, error) {
	return catalog.NameTarget{}, false, nil
}

func (c colLinkCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	d, ok := c[id]
	return d, ok, nil
}
