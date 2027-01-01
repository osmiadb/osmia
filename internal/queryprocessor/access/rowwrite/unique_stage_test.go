package rowwrite

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func uniqueSpanKeys(m *memTxn, tblID catalog.ObjectID, uid catalog.ConstraintID) []string {
	sp, err := tablekey.UniqueEntrySpan(tblID, uid, keyspace.AllTenants())
	if err != nil {
		panic(err)
	}
	var out []string
	for k := range m.keys {
		if sp.Contains([]byte(k)) {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

func TestStageDeleteOnlyAndWriteOnlyUniqueMaintenance(t *testing.T) {
	tblDel := docs(t, 42, false)
	tblDel.Def = tblDel.Def.Clone()
	tblDel.Def.Uniques = nil
	jid, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000402")
	if err != nil {
		t.Fatal(err)
	}
	tblDel.Def, err = catalog.BeginOnlineDDL(tblDel.Def, jid, catalog.StartAddUnique{
		Name:       "u_s",
		Columns:    []catalog.ColumnID{2},
		KeyVersion: catalog.KeyVersion1,
	})
	if err != nil {
		t.Fatal(err)
	}
	uid := tblDel.Def.Uniques[len(tblDel.Def.Uniques)-1].ID

	m := &memTxn{keys: map[string][]byte{}}
	r1 := encoded(t, tblDel, []types.Value{types.Int64Value(1), types.StringValue("dup"), types.Int64Value(1), types.ArrayValue(nil)})
	r2 := encoded(t, tblDel, []types.Value{types.Int64Value(2), types.StringValue("dup"), types.Int64Value(2), types.ArrayValue(nil)})
	rBig := encoded(t, tblDel, []types.Value{types.Int64Value(3), types.StringValue(strings.Repeat("x", codec.KeyMaxBytes+10)), types.Int64Value(3), types.ArrayValue(nil)})

	// StageDeleteOnly: INSERT skips 0x03 writes, allows duplicates, and skips KeyMaxBytes check.
	if err := Apply(m, statement(t), &tblDel, "VALUES", Change{New: opt.Some(CheckedRow{row: *r1, valid: true})}, Change{New: opt.Some(CheckedRow{row: *r2, valid: true})}, Change{New: opt.Some(CheckedRow{row: *rBig, valid: true})}); err != nil {
		t.Fatalf("StageDeleteOnly Apply = %v, want nil", err)
	}
	if got := uniqueSpanKeys(m, tblDel.Def.ID, uid); len(got) != 0 {
		t.Fatalf("StageDeleteOnly INSERT wrote unique entries %x, want none", got)
	}
	// ApplyRow also skips StageDeleteOnly verification and write.
	r4 := encoded(t, tblDel, []types.Value{types.Int64Value(4), types.StringValue("dup"), types.Int64Value(4), types.ArrayValue(nil)})
	if err := ApplyRow(m, statement(t), &tblDel, "VALUES", Change{New: opt.Some(CheckedRow{row: *r4, valid: true})}); err != nil {
		t.Fatalf("StageDeleteOnly ApplyRow = %v, want nil", err)
	}
	if got := uniqueSpanKeys(m, tblDel.Def.ID, uid); len(got) != 0 {
		t.Fatalf("StageDeleteOnly ApplyRow wrote unique entries %x, want none", got)
	}

	// Pre-populate a 0x03 entry for r1 and verify UPDATE keeping unique col keeps it,
	// UPDATE changing unique col deletes it without writing the new entry, and DELETE deletes it.
	r1Key, err := tablekey.UniqueEntryKey(tblDel.Def.ID, uid, keyspace.NoTenant(), []tablekey.EntryValue{tablekey.EntryOf(tablekey.String("dup"), false)}, []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	r2Key, err := tablekey.UniqueEntryKey(tblDel.Def.ID, uid, keyspace.NoTenant(), []tablekey.EntryValue{tablekey.EntryOf(tablekey.String("dup"), false)}, []tablekey.Value{tablekey.Int64(2)})
	if err != nil {
		t.Fatal(err)
	}
	m.keys[string(r1Key)] = nil
	m.keys[string(r2Key)] = nil

	r1Same := encoded(t, tblDel, []types.Value{types.Int64Value(1), types.StringValue("dup"), types.Int64Value(9), types.ArrayValue(nil)})
	if err := Apply(m, statement(t), &tblDel, "VALUES", Change{Old: opt.Some(storedRow(t, m, tblDel, r1.Values)), New: opt.Some(CheckedRow{row: *r1Same, valid: true})}); err != nil {
		t.Fatalf("StageDeleteOnly UPDATE non-unique col = %v", err)
	}
	if _, ok := m.keys[string(r1Key)]; !ok {
		t.Fatal("StageDeleteOnly UPDATE keeping unique col deleted existing 0x03 entry")
	}

	r1Moved := encoded(t, tblDel, []types.Value{types.Int64Value(1), types.StringValue("moved"), types.Int64Value(9), types.ArrayValue(nil)})
	if err := Apply(m, statement(t), &tblDel, "VALUES", Change{Old: opt.Some(storedRow(t, m, tblDel, r1Same.Values)), New: opt.Some(CheckedRow{row: *r1Moved, valid: true})}); err != nil {
		t.Fatalf("StageDeleteOnly UPDATE unique col = %v", err)
	}
	if got := uniqueSpanKeys(m, tblDel.Def.ID, uid); len(got) != 1 || got[0] != string(r2Key) {
		t.Fatalf("StageDeleteOnly UPDATE unique col left %x, want only r2Key", got)
	}

	if err := Apply(m, statement(t), &tblDel, "VALUES", Change{Old: opt.Some(storedRow(t, m, tblDel, r2.Values))}); err != nil {
		t.Fatalf("StageDeleteOnly DELETE = %v", err)
	}
	if got := uniqueSpanKeys(m, tblDel.Def.ID, uid); len(got) != 0 {
		t.Fatalf("StageDeleteOnly DELETE left %x, want empty", got)
	}

	// StageWriteOnly writes entries, enforces UNIQUE_VIOLATION, and checks KeyMaxBytes.
	tblWO := tblDel
	tblWO.Def, err = catalog.PromoteToWriteOnly(tblDel.Def, jid)
	if err != nil {
		t.Fatal(err)
	}
	r5 := encoded(t, tblWO, []types.Value{types.Int64Value(5), types.StringValue("wo"), types.Int64Value(5), types.ArrayValue(nil)})
	if err := Apply(m, statement(t), &tblWO, "VALUES", Change{New: opt.Some(CheckedRow{row: *r5, valid: true})}); err != nil {
		t.Fatalf("StageWriteOnly Apply = %v", err)
	}
	if got := uniqueSpanKeys(m, tblWO.Def.ID, uid); len(got) != 1 {
		t.Fatalf("StageWriteOnly INSERT wrote %d entries, want 1", len(got))
	}
	r6 := encoded(t, tblWO, []types.Value{types.Int64Value(6), types.StringValue("wo"), types.Int64Value(6), types.ArrayValue(nil)})
	wantReason(t, "StageWriteOnly duplicate Apply", Apply(m, statement(t), &tblWO, "VALUES", Change{New: opt.Some(CheckedRow{row: *r6, valid: true})}), reasons.UniqueViolation)
	wantReason(t, "StageWriteOnly duplicate ApplyRow", ApplyRow(m, statement(t), &tblWO, "VALUES", Change{New: opt.Some(CheckedRow{row: *r6, valid: true})}), reasons.UniqueViolation)
	rTooBig := encoded(t, tblWO, []types.Value{types.Int64Value(7), types.StringValue(strings.Repeat("y", codec.KeyMaxBytes+10)), types.Int64Value(7), types.ArrayValue(nil)})
	wantReason(t, "StageWriteOnly oversized key", Apply(m, statement(t), &tblWO, "VALUES", Change{New: opt.Some(CheckedRow{row: *rTooBig, valid: true})}), reasons.InvalidValue)
}

func TestWriteBackfillUniqueRowSkipSamePKDuplicateNullSizeAndTenants(t *testing.T) {
	for _, tenanted := range []bool{false, true} {
		tbl := docs(t, 43, tenanted)
		jid, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000403")
		if err != nil {
			t.Fatal(err)
		}
		tbl.Def, err = catalog.BeginOnlineDDL(tbl.Def, jid, catalog.StartAddUnique{
			Name:       "u_s",
			Columns:    []catalog.ColumnID{2},
			KeyVersion: catalog.KeyVersion1,
		})
		if err != nil {
			t.Fatal(err)
		}
		tbl.Def, err = catalog.PromoteToWriteOnly(tbl.Def, jid)
		if err != nil {
			t.Fatal(err)
		}
		u := tbl.Def.Uniques[len(tbl.Def.Uniques)-1]
		m := &memTxn{keys: map[string][]byte{}}
		get := func(k []byte) ([]byte, bool, error) { return m.Get(nil, k) }

		makeVals := func(id int64, s types.Value, tn string) []types.Value {
			vals := []types.Value{types.Int64Value(id), s, types.Int64Value(id), types.ArrayValue(nil)}
			if tenanted {
				vals = append(vals, types.StringValue(tn))
			}
			return vals
		}

		// Two NULL rows never collide; repeating the same row skips redundant Put.
		n1, err := WriteBackfillUniqueRow(m, get, &tbl, u, makeVals(1, types.Null(), "t1"), dberr.Sprintf("row 1"))
		if err != nil || n1 == 0 {
			t.Fatalf("null row 1 = (%d, %v), want (>0, nil)", n1, err)
		}
		n1Dup, err := WriteBackfillUniqueRow(m, get, &tbl, u, makeVals(1, types.Null(), "t1"), dberr.Sprintf("row 1"))
		if err != nil || n1Dup != 0 {
			t.Fatalf("null row 1 repeat = (%d, %v), want (0, nil)", n1Dup, err)
		}
		if _, err := WriteBackfillUniqueRow(m, get, &tbl, u, makeVals(2, types.Null(), "t1"), dberr.Sprintf("row 2")); err != nil {
			t.Fatalf("null row 2 = %v, want nil", err)
		}

		// Non-NULL row writes once, skips same PK, fails UNIQUE_VIOLATION on other PK in same tenant.
		n3, err := WriteBackfillUniqueRow(m, get, &tbl, u, makeVals(3, types.StringValue("a"), "t1"), dberr.Sprintf("row 3"))
		if err != nil || n3 == 0 {
			t.Fatalf("row 3 = (%d, %v), want (>0, nil)", n3, err)
		}
		n3Same, err := WriteBackfillUniqueRow(m, get, &tbl, u, makeVals(3, types.StringValue("a"), "t1"), dberr.Sprintf("row 3"))
		if err != nil || n3Same != 0 {
			t.Fatalf("row 3 same-PK repeat = (%d, %v), want (0, nil)", n3Same, err)
		}
		wantReason(t, "duplicate other PK", func() error {
			_, e := WriteBackfillUniqueRow(m, get, &tbl, u, makeVals(4, types.StringValue("a"), "t1"), dberr.Sprintf("row 4"))
			return e
		}(), reasons.UniqueViolation)
		if tenanted {
			if _, err := WriteBackfillUniqueRow(m, get, &tbl, u, makeVals(4, types.StringValue("a"), "t2"), dberr.Sprintf("row 4 t2")); err != nil {
				t.Fatalf("same value in different tenant = %v, want nil", err)
			}
		}

		// Oversized key fails with INVALID_VALUE before writing.
		before := len(uniqueSpanKeys(m, tbl.Def.ID, u.ID))
		wantReason(t, "oversized backfill unique key", func() error {
			_, e := WriteBackfillUniqueRow(m, get, &tbl, u, makeVals(5, types.StringValue(strings.Repeat("z", codec.KeyMaxBytes+5)), "t1"), dberr.Sprintf("row 5"))
			return e
		}(), reasons.InvalidValue)
		if after := len(uniqueSpanKeys(m, tbl.Def.ID, u.ID)); after != before {
			t.Fatalf("oversized key mutated unique entries: %d -> %d", before, after)
		}
	}
}
