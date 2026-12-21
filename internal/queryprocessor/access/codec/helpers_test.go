package codec

import (
	"cmp"
	"errors"
	"math/rand/v2"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

const seed = 0x636174616c6f67

var (
	int64Type    = types.Of(types.Int64)
	stringType   = types.Of(types.String)
	boolType     = types.Of(types.Bool)
	nullString   = typestest.Nullable(types.Of(types.String))
	nullInt64    = typestest.Nullable(types.Of(types.Int64))
	nullBoolType = typestest.Nullable(types.Of(types.Bool))
)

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

func randomValue(r *rand.Rand, typ types.Type) types.Value { return typestest.Value(r, typ) }

func randomRow(r *rand.Rand, tbl Table) []types.Value {
	row := make([]types.Value, len(tbl.Def.Columns))
	for i, c := range tbl.Def.Columns {
		row[i] = randomValue(r, c.Type)
	}
	return row
}

func primaryKey(tbl Table, row []types.Value) []types.Value {
	pk := make([]types.Value, len(tbl.Def.PrimaryKey.Columns))
	for i, id := range tbl.Def.PrimaryKey.Columns {
		pos, _ := tbl.Def.ColumnIndex(id)
		pk[i] = row[pos]
	}
	return pk
}

func decodedKey(tbl Table, key []byte) ([]types.Value, error) {
	row, err := tbl.DecodeKey(key)
	if err != nil {
		return nil, err
	}
	return primaryKey(tbl, row), nil
}

func sign(n int) int { return cmp.Compare(n, 0) }

func wantReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	var e *dberr.Error
	if !errors.As(err, &e) || e.Reason() != want {
		t.Fatalf("%s = %v, want %v", what, err, want)
	}
}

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

func originOf(c catalog.Column, v types.Value) []byte {
	if v.IsNull() {
		return nil
	}
	return appendField(nil, c, v)[uvarintLen(uint64(c.ID)):]
}

// encodeRowWithID encodes a row as EncodeRow does and prepends the internal
// [0x00, uvarint(rowID)] prefix when rowID > 0.
func (tbl Table) encodeRowWithID(row []types.Value, rowID ids.RowID) (key, value []byte, err error) {
	key, value, err = tbl.EncodeRow(row)
	if err != nil || rowID == 0 {
		return key, value, err
	}
	return key, PrependRowID(value, rowID), nil
}
