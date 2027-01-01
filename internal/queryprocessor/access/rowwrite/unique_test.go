package rowwrite

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The unique constraint (n, s) of docs fails a call of Apply with
// UNIQUE_VIOLATION when, after all its changes, two rows of a tenant have
// the same n and the same s: a row and a row of an earlier call, or two
// rows of the call. Rows with NULL in s do not collide, and rows of two
// tenants do not collide. A call that moves the values among its rows, so
// that two rows have the same values only between its changes, passes, and
// the same changes in two calls fail.
func TestAUniqueConstraintChecksTheRowsAtTheEndOfACall(t *testing.T) {
	str := types.StringValue
	row := func(tbl codec.Table, id int64, s types.Value, n int64, tn string) []types.Value {
		r := []types.Value{types.Int64Value(id), s, types.Int64Value(n), types.ArrayValue(nil)}
		if tbl.Def.HasTenant() {
			r = append(r, str(tn))
		}
		return r
	}
	plain, tenanted := docs(t, 9, false), docs(t, 9, true)
	for _, c := range []struct {
		name string
		tbl  codec.Table
		// calls are the calls of Apply, each with the old and new rows of
		// its changes. A nil row is no row.
		calls [][][2][]types.Value
		// fails is the call that fails, counted from 0, or -1.
		fails int
	}{
		{"a row with the values of a row of an earlier call", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, str("a"), 1, "")}},
			{{nil, row(plain, 2, str("a"), 1, "")}},
		}, 1},
		{"two rows with the same values in one call", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, str("a"), 1, "")}, {nil, row(plain, 2, str("a"), 1, "")}},
		}, 0},
		{"rows with NULL", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, types.Null(), 1, "")}, {nil, row(plain, 2, types.Null(), 1, "")}},
			{{nil, row(plain, 3, types.Null(), 1, "")}},
		}, -1},
		{"rows with another value in one column", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, str("a"), 1, "")}, {nil, row(plain, 2, str("a"), 2, "")}, {nil, row(plain, 3, str("b"), 1, "")}},
		}, -1},
		{"rows of two tenants", tenanted, [][][2][]types.Value{
			{{nil, row(tenanted, 1, str("a"), 1, "t1")}},
			{{nil, row(tenanted, 2, str("a"), 1, "t2")}},
		}, -1},
		{"two rows of one tenant", tenanted, [][][2][]types.Value{
			{{nil, row(tenanted, 1, str("a"), 1, "t1")}},
			{{nil, row(tenanted, 2, str("a"), 1, "t2")}},
			{{nil, row(tenanted, 3, str("a"), 1, "t2")}},
		}, 2},
		{"values that move among the rows of one call", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, str("a"), 1, "")}, {nil, row(plain, 2, str("a"), 2, "")}},
			{{row(plain, 1, str("a"), 1, ""), row(plain, 1, str("a"), 2, "")}, {row(plain, 2, str("a"), 2, ""), row(plain, 2, str("a"), 3, "")}},
			{{row(plain, 2, str("a"), 3, ""), row(plain, 2, str("a"), 1, "")}, {row(plain, 1, str("a"), 2, ""), row(plain, 1, str("a"), 3, "")}},
		}, -1},
		{"a row that moves to another key with its values", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, str("a"), 1, "")}},
			{{row(plain, 1, str("a"), 1, ""), row(plain, 5, str("a"), 1, "")}},
		}, -1},
		{"values that move among rows of two calls", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, str("a"), 1, "")}, {nil, row(plain, 2, str("a"), 2, "")}},
			{{row(plain, 1, str("a"), 1, ""), row(plain, 1, str("a"), 2, "")}},
		}, 1},
	} {
		m := &memTxn{keys: map[string][]byte{}}
		failed := -1
		for i, call := range c.calls {
			changes := make([]Change, len(call))
			for j, ch := range call {
				changes[j].N = j
				if ch[0] != nil {
					changes[j].Old = opt.Some(storedRow(t, m, c.tbl, ch[0]))
				}
				if ch[1] != nil {
					changes[j].New = checked(t, c.tbl, ch[1])
				}
			}
			tbl := c.tbl
			if err := Apply(m, statement(t), &tbl, "the rows", changes...); err != nil {
				wantReason(t, c.name, err, reasons.UniqueViolation)
				failed = i
				break
			}
		}
		if failed != c.fails {
			t.Errorf("%s: the call %d failed, want %d", c.name, failed, c.fails)
		}
	}
}

func TestUniqueAndLinkChecksAccountScannedBytes(t *testing.T) {
	str := types.StringValue
	// 1. Unique constraint check reads: non-conflicting insert scans its own
	// entry key; conflicting insert scans the existing entry key; NULL skips.
	plain := docs(t, 9, false)
	uid := plain.Def.Uniques[0].ID
	m := &memTxn{keys: map[string][]byte{}}
	r1 := encoded(t, plain, []types.Value{types.Int64Value(1), str("a"), types.Int64Value(1), types.ArrayValue(nil)})
	uAcct1 := statement(t)
	if err := Apply(m, uAcct1, &plain, "VALUES", Change{New: opt.Some(CheckedRow{row: *r1, valid: true})}); err != nil {
		t.Fatal(err)
	}
	e, err := plain.EntryKeysOf(catalog.UniqueKey(uid))
	if err != nil {
		t.Fatal(err)
	}
	sp, err := e.Span([]types.Value{types.Int64Value(1), str("a")})
	if err != nil {
		t.Fatal(err)
	}
	var entryLen uint64
	for k := range m.keys {
		if bytes.Compare([]byte(k), sp.Start) >= 0 && bytes.Compare([]byte(k), sp.End) < 0 {
			entryLen = uint64(len(k))
			break
		}
	}
	if entryLen == 0 || uAcct1.ScannedBytes() != entryLen {
		t.Errorf("unique non-conflicting insert ScannedBytes() = %d, want entry key length %d", uAcct1.ScannedBytes(), entryLen)
	}

	rDup := encoded(t, plain, []types.Value{types.Int64Value(2), str("a"), types.Int64Value(1), types.ArrayValue(nil)})
	uAcctDup := statement(t)
	if err := Apply(m, uAcctDup, &plain, "VALUES", Change{New: opt.Some(CheckedRow{row: *rDup, valid: true})}); err == nil {
		t.Fatal("expected unique violation")
	}
	if uAcctDup.ScannedBytes() != entryLen {
		t.Errorf("unique conflicting insert ScannedBytes() = %d, want %d", uAcctDup.ScannedBytes(), entryLen)
	}

	rNull := encoded(t, plain, []types.Value{types.Int64Value(3), types.Null(), types.Int64Value(1), types.ArrayValue(nil)})
	uAcctNull := statement(t)
	if err := Apply(m, uAcctNull, &plain, "VALUES", Change{New: opt.Some(CheckedRow{row: *rNull, valid: true})}); err != nil {
		t.Fatal(err)
	}
	if uAcctNull.ScannedBytes() != 0 {
		t.Errorf("unique NULL insert ScannedBytes() = %d, want 0", uAcctNull.ScannedBytes())
	}

	// A duplicate primary key counts the row that the check reads.
	pk := r1.Key()
	rDupPK := encoded(t, plain, []types.Value{types.Int64Value(1), str("b"), types.Int64Value(1), types.ArrayValue(nil)})
	uAcctDupPK := statement(t)
	wantReason(t, "insert of a duplicate primary key", Apply(m, uAcctDupPK, &plain, "VALUES", Change{New: opt.Some(CheckedRow{row: *rDupPK, valid: true})}), reasons.UniqueViolation)
	if want := uint64(len(pk) + len(m.keys[string(pk)])); uAcctDupPK.ScannedBytes() != want {
		t.Errorf("duplicate primary key insert ScannedBytes() = %d, want %d", uAcctDupPK.ScannedBytes(), want)
	}

	// 2. Enforced link target check (PK point probe and UNIQUE span scan).
	for _, unique := range []bool{false, true} {
		lm := newBitmapMemTxn()
		parent, child := linkedPair(t, unique)
		pRow := encoded(t, parent, []types.Value{types.Int64Value(1), str("A")})
		if err := Apply(lm, statement(t), &parent, "VALUES", Change{New: opt.Some(CheckedRow{row: *pRow, valid: true})}); err != nil {
			t.Fatal(err)
		}
		var cVals []types.Value
		if unique {
			cVals = []types.Value{types.Int64Value(10), types.Null(), str("A")}
		} else {
			cVals = []types.Value{types.Int64Value(10), types.Int64Value(1), types.Null()}
		}
		cRow := encoded(t, child, cVals)
		tgtAcct := statement(t)
		if err := Apply(lm, tgtAcct, &child, "VALUES", Change{New: opt.Some(CheckedRow{row: *cRow, valid: true})}); err != nil {
			t.Fatal(err)
		}
		var wantTgt uint64
		if !unique {
			wantTgt = uint64(len(pRow.Key()) + len(lm.keys[string(pRow.Key())]))
		} else {
			pe, err := parent.EntryKeysOf(catalog.UniqueKey(parent.Def.Uniques[0].ID))
			if err != nil {
				t.Fatal(err)
			}
			psp, err := pe.Span([]types.Value{str("A")})
			if err != nil {
				t.Fatal(err)
			}
			for k := range lm.keys {
				if bytes.Compare([]byte(k), psp.Start) >= 0 && bytes.Compare([]byte(k), psp.End) < 0 {
					wantTgt = uint64(len(k))
					break
				}
			}
		}
		if wantTgt == 0 || tgtAcct.ScannedBytes() != wantTgt {
			t.Errorf("link target unique=%t ScannedBytes() = %d, want %d", unique, tgtAcct.ScannedBytes(), wantTgt)
		}

		// Delete of referenced parent checks target existence (PK/unique) plus
		// single-column child bitmap forward index entry.
		delAcct := statement(t)
		if err := Apply(lm, delAcct, &parent, "DELETE", Change{Old: opt.Some(storedRow(t, lm, parent, pRow.Values))}); err == nil {
			t.Fatalf("unique=%t: expected DEPENDENTS_EXIST", unique)
		}
		colID := catalog.ColumnID(2)
		val := types.Int64Value(1)
		if unique {
			colID, val = 3, str("A")
		}
		ix, ok := child.Def.IndexOf(colID)
		if !ok {
			t.Fatal("missing child link index")
		}
		kv, err := codec.KeyValue(child.Def.Columns[colID-1].Type, val)
		if err != nil {
			t.Fatal(err)
		}
		bmSp, err := tablekey.BitmapForwardValueSpan(child.Def.ID, ix.ID, keyspace.NoTenant(), tablekey.BitmapOf(kv))
		if err != nil {
			t.Fatal(err)
		}
		var bmBytes uint64
		for k, v := range lm.keys {
			if bytes.Compare([]byte(k), bmSp.Start) >= 0 && bytes.Compare([]byte(k), bmSp.End) < 0 {
				bmBytes += uint64(len(k) + len(v))
				break
			}
		}
		if bmBytes == 0 || delAcct.ScannedBytes() != bmBytes {
			t.Errorf("link incoming single-col bitmap unique=%t ScannedBytes() = %d, want %d", unique, delAcct.ScannedBytes(), bmBytes)
		}
	}

	// 3. Incoming link covered by child PK prefix scans table_row (key + value).
	{
		lm := newBitmapMemTxn()
		pdef := catalog.NewTable(80)
		if _, err := pdef.AddColumn("id", int64Type); err != nil {
			t.Fatal(err)
		}
		if err := pdef.SetPrimaryKey("pk", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		cdef := catalog.NewTable(81)
		for _, c := range []catalog.Column{{Name: "p", Type: int64Type}, {Name: "seq", Type: int64Type}} {
			if _, err := cdef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := cdef.SetPrimaryKey("pk", []catalog.ColumnID{1, 2}); err != nil {
			t.Fatal(err)
		}
		l := catalog.Link{Name: "p", Columns: []catalog.ColumnID{1}, TargetTable: 80, TargetSchema: "public", TargetName: "p", Enforced: true}
		if l.ID, err = cdef.AddLink(l); err != nil {
			t.Fatal(err)
		}
		parent := codec.Table{TableRef: catalog.TableRef{Def: pdef, Name: "public.p", Links: &catalog.Links{
			TableIncoming: []catalog.TableIncoming{{Def: cdef, Name: "public.c", Link: l, Columns: []int{0}, Key: []int{0}}},
		}}}
		child := codec.Table{TableRef: catalog.TableRef{Def: cdef, Name: "public.c", Links: &catalog.Links{
			TableTargets: []catalog.TableTarget{{Link: l, Columns: []int{0}, Def: pdef, Name: "public.p"}},
		}}}
		pRow := encoded(t, parent, []types.Value{types.Int64Value(1)})
		cRow := encoded(t, child, []types.Value{types.Int64Value(1), types.Int64Value(10)})
		if err := Apply(lm, statement(t), &parent, "VALUES", Change{New: opt.Some(CheckedRow{row: *pRow, valid: true})}); err != nil {
			t.Fatal(err)
		}
		if err := Apply(lm, statement(t), &child, "VALUES", Change{New: opt.Some(CheckedRow{row: *cRow, valid: true})}); err != nil {
			t.Fatal(err)
		}
		delAcct := statement(t)
		if err := Apply(lm, delAcct, &parent, "DELETE", Change{Old: opt.Some(storedRow(t, lm, parent, pRow.Values))}); err == nil {
			t.Fatal("expected DEPENDENTS_EXIST for PK-prefix child")
		}
		want := uint64(len(cRow.Key()) + len(lm.keys[string(cRow.Key())]))
		if delAcct.ScannedBytes() != want {
			t.Errorf("link incoming PK-prefix ScannedBytes() = %d, want %d", delAcct.ScannedBytes(), want)
		}
	}

	// 4. Incoming link on child's sole non-tenant PK column point-probes table_row.
	{
		lm := newBitmapMemTxn()
		pdef := catalog.NewTable(82)
		for _, c := range []catalog.Column{{Name: "a", Type: int64Type}, {Name: "b", Type: int64Type}} {
			if _, err := pdef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := pdef.SetPrimaryKey("pk", []catalog.ColumnID{1, 2}); err != nil {
			t.Fatal(err)
		}
		cdef := catalog.NewTable(83)
		for _, c := range []catalog.Column{{Name: "b", Type: int64Type}, {Name: "a", Type: int64Type}} {
			if _, err := cdef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := cdef.SetPrimaryKey("pk", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		l := catalog.Link{Name: "p", Columns: []catalog.ColumnID{2, 1}, TargetTable: 82, TargetSchema: "public", TargetName: "p", Enforced: true}
		if l.ID, err = cdef.AddLink(l); err != nil {
			t.Fatal(err)
		}
		parent := codec.Table{TableRef: catalog.TableRef{Def: pdef, Name: "public.p", Links: &catalog.Links{
			TableIncoming: []catalog.TableIncoming{{Def: cdef, Name: "public.c", Link: l, Columns: []int{1, 0}, Key: []int{0, 1}}},
		}}}
		child := codec.Table{TableRef: catalog.TableRef{Def: cdef, Name: "public.c", Links: &catalog.Links{
			TableTargets: []catalog.TableTarget{{Link: l, Columns: []int{1, 0}, Def: pdef, Name: "public.p"}},
		}}}
		pRow := encoded(t, parent, []types.Value{types.Int64Value(1), types.Int64Value(2)})
		cRow := encoded(t, child, []types.Value{types.Int64Value(2), types.Int64Value(1)})
		if err := Apply(lm, statement(t), &parent, "VALUES", Change{New: opt.Some(CheckedRow{row: *pRow, valid: true})}); err != nil {
			t.Fatal(err)
		}
		if err := Apply(lm, statement(t), &child, "VALUES", Change{New: opt.Some(CheckedRow{row: *cRow, valid: true})}); err != nil {
			t.Fatal(err)
		}
		delAcct := statement(t)
		if err := Apply(lm, delAcct, &parent, "DELETE", Change{Old: opt.Some(storedRow(t, lm, parent, pRow.Values))}); err == nil {
			t.Fatal("expected DEPENDENTS_EXIST for sole-PK child")
		}
		want := uint64(len(cRow.Key()) + len(lm.keys[string(cRow.Key())]))
		if delAcct.ScannedBytes() != want {
			t.Errorf("link incoming sole-PK probe ScannedBytes() = %d, want %d", delAcct.ScannedBytes(), want)
		}
	}

	// 5. Incoming multi-column link intersects bitmap forward entries (key + value).
	{
		lm := newBitmapMemTxn()
		pdef := catalog.NewTable(84)
		for _, c := range []catalog.Column{{Name: "a", Type: int64Type}, {Name: "b", Type: int64Type}} {
			if _, err := pdef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := pdef.SetPrimaryKey("pk", []catalog.ColumnID{1, 2}); err != nil {
			t.Fatal(err)
		}
		cdef := catalog.NewTable(85)
		for _, c := range []catalog.Column{{Name: "id", Type: int64Type}, {Name: "a", Type: int64Type}, {Name: "b", Type: int64Type}} {
			if _, err := cdef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := cdef.SetPrimaryKey("pk", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		ixA, err := cdef.AddIndex(2)
		if err != nil {
			t.Fatal(err)
		}
		ixB, err := cdef.AddIndex(3)
		if err != nil {
			t.Fatal(err)
		}
		l := catalog.Link{Name: "p", Columns: []catalog.ColumnID{2, 3}, TargetTable: 84, TargetSchema: "public", TargetName: "p", Enforced: true}
		if l.ID, err = cdef.AddLink(l); err != nil {
			t.Fatal(err)
		}
		parent := codec.Table{TableRef: catalog.TableRef{Def: pdef, Name: "public.p", Links: &catalog.Links{
			TableIncoming: []catalog.TableIncoming{{Def: cdef, Name: "public.c", Link: l, Columns: []int{1, 2}, Key: []int{0, 1}}},
		}}}
		child := codec.Table{TableRef: catalog.TableRef{Def: cdef, Name: "public.c", Links: &catalog.Links{
			TableTargets: []catalog.TableTarget{{Link: l, Columns: []int{1, 2}, Def: pdef, Name: "public.p"}},
		}}}
		pRow := encoded(t, parent, []types.Value{types.Int64Value(1), types.Int64Value(2)})
		cRow := encoded(t, child, []types.Value{types.Int64Value(10), types.Int64Value(1), types.Int64Value(2)})
		if err := Apply(lm, statement(t), &parent, "VALUES", Change{New: opt.Some(CheckedRow{row: *pRow, valid: true})}); err != nil {
			t.Fatal(err)
		}
		if err := Apply(lm, statement(t), &child, "VALUES", Change{New: opt.Some(CheckedRow{row: *cRow, valid: true})}); err != nil {
			t.Fatal(err)
		}
		delAcct := statement(t)
		if err := Apply(lm, delAcct, &parent, "DELETE", Change{Old: opt.Some(storedRow(t, lm, parent, pRow.Values))}); err == nil {
			t.Fatal("expected DEPENDENTS_EXIST for multi-col bitmap child")
		}
		var want uint64
		for _, pair := range []struct {
			ix  catalog.IndexID
			val int64
		}{{ixA, 1}, {ixB, 2}} {
			kv, err := codec.KeyValue(int64Type, types.Int64Value(pair.val))
			if err != nil {
				t.Fatal(err)
			}
			sp, err := tablekey.BitmapForwardValueSpan(cdef.ID, pair.ix, keyspace.NoTenant(), tablekey.BitmapOf(kv))
			if err != nil {
				t.Fatal(err)
			}
			for k, v := range lm.keys {
				if bytes.Compare([]byte(k), sp.Start) >= 0 && bytes.Compare([]byte(k), sp.End) < 0 {
					want += uint64(len(k) + len(v))
				}
			}
		}
		if want == 0 || delAcct.ScannedBytes() != want {
			t.Errorf("link incoming multi-col bitmap ScannedBytes() = %d, want %d", delAcct.ScannedBytes(), want)
		}
	}
}
