package access

import (
	"cmp"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// seed is the seed of the values that the tests choose, so that each run
// checks the same values.
const seed = 0x636174616c6f67

var (
	int64Type    = types.Of(types.Int64)
	stringType   = types.Of(types.String)
	boolType     = types.Of(types.Bool)
	nullString   = typestest.Nullable(types.Of(types.String))
	nullInt64    = typestest.Nullable(types.Of(types.Int64))
	nullBoolType = typestest.Nullable(types.Of(types.Bool))
)

// accounts returns a table with the ID id, with a primary key of one INT64
// column, and a column of each type after it:
//
//	id INT64 (1), owner STRING (2), balance INT64 (3), active BOOL (4),
//	note Nullable(STRING) (5), PRIMARY KEY (id)
func accounts(t testing.TB, id catalog.ObjectID) Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	for _, c := range []catalog.Column{{Name: "id", Type: int64Type}, {Name: "owner", Type: stringType}, {Name: "balance", Type: int64Type}, {Name: "active", Type: boolType}, {Name: "note", Type: nullString}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatalf("AddColumn(%q): %v", c.Name, err)
		}
	}
	if err := tbl.SetPrimaryKey("accounts_pk", []catalog.ColumnID{1}); err != nil {
		t.Fatalf("SetPrimaryKey: %v", err)
	}
	return Table{TableRef: catalog.TableRef{Def: tbl, Name: "public.accounts"}}
}

// composite returns a table with the ID id, with a primary key of three
// columns of three types:
//
//	region STRING (1), flag BOOL (2), n INT64 (3), v Nullable(BOOL) (4),
//	w Nullable(INT64) (5), PRIMARY KEY (region, flag, n)
func composite(t testing.TB, id catalog.ObjectID) Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	for _, c := range []catalog.Column{{Name: "region", Type: stringType}, {Name: "flag", Type: boolType}, {Name: "n", Type: int64Type}, {Name: "v", Type: nullBoolType}, {Name: "w", Type: nullInt64}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatalf("AddColumn(%q): %v", c.Name, err)
		}
	}
	if err := tbl.SetPrimaryKey("composite_pk", []catalog.ColumnID{1, 2, 3}); err != nil {
		t.Fatalf("SetPrimaryKey: %v", err)
	}
	return Table{TableRef: catalog.TableRef{Def: tbl, Name: "public.composite"}}
}

// gaps returns a table whose columns are not in the order of their IDs, and
// whose highest IDs are above the IDs of its columns and its constraint, as
// after columns and constraints were dropped. Its primary key is not in the
// order of the columns either.
func gaps(id catalog.ObjectID) Table {
	return Table{TableRef: catalog.TableRef{Name: "public.gaps", Def: &catalog.Table{
		ID: id,
		ColumnSchema: catalog.ColumnSchema{
			Columns: []catalog.Column{
				{ID: 7, Name: "c7", Type: nullInt64},
				{ID: 2, Name: "c2", Type: stringType},
				{ID: 9, Name: "c9", Type: int64Type},
				{ID: 4, Name: "c4", Type: boolType},
			},
			MaxColumnID:     11,
			MaxConstraintID: 5,
		},
		PrimaryKey: catalog.PrimaryKey{ID: 4, Name: "gaps_pk", Columns: []catalog.ColumnID{9, 2}},
		KeyVersion: catalog.KeyVersion1,
		MaxIndexID: 3,
	}}}
}

// randomValue returns a value of the type typ from r. It returns NULL for
// one of four values of a type that allows NULL.
func randomValue(r *rand.Rand, typ types.Type) types.Value { return typestest.Value(r, typ) }

// randomRow returns a row of tbl from r.
func randomRow(r *rand.Rand, tbl Table) []types.Value {
	row := make([]types.Value, len(tbl.Def.Columns))
	for i, c := range tbl.Def.Columns {
		row[i] = randomValue(r, c.Type)
	}
	return row
}

// primaryKey returns the values of the primary key of tbl in row.
func primaryKey(tbl Table, row []types.Value) []types.Value {
	pk := make([]types.Value, len(tbl.Def.PrimaryKey.Columns))
	for i, id := range tbl.Def.PrimaryKey.Columns {
		pos, _ := tbl.Def.ColumnIndex(id)
		pk[i] = row[pos]
	}
	return pk
}

// decodedKey returns the values of the primary key that the key of a row of
// tbl holds, in the order of the key, as DecodeRow decodes the key.
func decodedKey(tbl Table, key []byte) ([]types.Value, error) {
	row, err := tbl.rowDecoder().decodeKey(tbl.Def, key)
	if err != nil {
		return nil, err
	}
	return primaryKey(tbl, row), nil
}

// sign returns -1, 0, or 1, the sign of n.
func sign(n int) int { return cmp.Compare(n, 0) }

// encodedDefinition returns the encoded definition of d.
func encodedDefinition(t *testing.T, d catalog.Descriptor) []byte {
	t.Helper()
	v, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// indexed returns a table with the ID id, an index of the column name, a
// unique constraint on the column code, and the AUTO_INCREMENT column n:
//
//	id INT64 (1), name STRING (2), code STRING (3), n INT64 AUTO_INCREMENT (4),
//	PRIMARY KEY (id), INDEX (name), UNIQUE (code)
func indexed(t *testing.T, id catalog.ObjectID) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	for _, c := range []catalog.Column{{Name: "id", Type: int64Type}, {Name: "name", Type: stringType}, {Name: "code", Type: stringType}, {Name: "n", Type: int64Type}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.Columns[3].AutoIncrement = true
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("code_key", []catalog.ColumnID{3}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// orderedScan is a scan of the candidates of Where in the order of the
// bitmap indexes OrderBy, as a SELECT without pages reads them.
type orderedScan struct {
	Where     BitmapPredicate
	OrderBy   []scanplan.OrderCol[catalog.ReadSource]
	RowSource catalog.ReadSource
}

// scanOrdered runs the scan o through ScanBitmapPage with no byte cutoff,
// and calls fn with each row until it returns false.
func scanOrdered(tx Reader, acct *account.Statement, t Table, o orderedScan, fn func(row Row, size int) (bool, error)) error {
	oc := o.OrderBy[0]
	_, err := ScanBitmapPage(tx, acct, t, BitmapPageOptions{
		OrderIndexID: ids.IndexID(oc.Key.ID),
		Desc:         oc.Desc,
		NullsFirst:   oc.NullsFirst,
		ThenBy:       o.OrderBy[1:],
		Where:        o.Where,
		OrderSource:  oc.Source,
		RowSource:    o.RowSource,
		ScanLimit:    PageScanNoLimit,
	}, func(row Row, size int) (PageAction, error) {
		more, err := fn(row, size)
		if err != nil || !more {
			return PageStop, err
		}
		return PageContinue, nil
	})
	return err
}
