package access

import (
	"context"
	"errors"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// seed is the seed of the values that the tests choose, so that each run
// checks the same values.
const seed = 0x636174616c6f67

var (
	int64Type  = types.Of(types.Int64)
	stringType = types.Of(types.String)
	boolType   = types.Of(types.Bool)
	nullString = typestest.Nullable(types.Of(types.String))
	nullInt64  = typestest.Nullable(types.Of(types.Int64))
)

// accounts returns a table with the ID id, with a primary key of one INT64
// column, and a column of each type after it:
//
//	id INT64 (1), owner STRING (2), balance INT64 (3), active BOOL (4),
//	note Nullable(STRING) (5), PRIMARY KEY (id)
func accounts(t testing.TB, id catalog.ObjectID) codec.Table {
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
	return codec.Table{TableRef: catalog.TableRef{Def: tbl, Name: "public.accounts"}}
}

// randomValue returns a value of the type typ from r. It returns NULL for
// one of four values of a type that allows NULL.
func randomValue(r *rand.Rand, typ types.Type) types.Value { return typestest.Value(r, typ) }

// primaryKey returns the values of the primary key of tbl in row.
func primaryKey(tbl codec.Table, row []types.Value) []types.Value {
	pk := make([]types.Value, len(tbl.Def.PrimaryKey.Columns))
	for i, id := range tbl.Def.PrimaryKey.Columns {
		pos, _ := tbl.Def.ColumnIndex(id)
		pk[i] = row[pos]
	}
	return pk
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
func scanOrdered(tx Reader, acct *account.Statement, t codec.Table, o orderedScan, fn func(row codec.Row, size int) (bool, error)) error {
	oc := o.OrderBy[0]
	_, err := ScanBitmapPage(source.TransactionalScan(tx, tx), acct, t, codec.Every(), BitmapPageOptions{
		OrderIndexID:   oc.IndexID,
		Desc:           oc.Desc,
		NullsFirst:     oc.NullsFirst,
		PKDesc:         false,
		Reverse:        false,
		Boundary:       nil,
		Keys:           opt.None[scanplan.KeySet](),
		Where:          o.Where,
		LazyLinks:      nil,
		OrderSource:    oc.Source,
		RowSource:      o.RowSource,
		ScanLimit:      UnlimitedPageScan(),
		Want:           opt.None[uint64](),
		Residual:       false,
		Columnar:       nil,
		ThenBy:         o.OrderBy[1:],
		ExtraNullWhere: nil,
		Columns:        nil,
	}, func(row codec.Row, size int) (PageAction, error) {
		more, err := fn(row, size)
		if err != nil || !more {
			return PageStop, err
		}
		return PageContinue, nil
	})
	return err
}

func mustBytesLimit(t testing.TB, n int64) PageScanLimit {
	t.Helper()
	limit, err := BytesPageScanLimit(n)
	if err != nil {
		t.Fatalf("BytesPageScanLimit(%d): %v", n, err)
	}
	return limit
}

func arrayOf(t types.Type) types.Type { return typestest.Must(types.ArrayOf(t)) }

func wantReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Errorf("%s = %v, want the error %s", what, err, want.Reason())
	}
}

func statement(t *testing.T) *account.Statement {
	return account.NewRequest(context.Background(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
}

func allowAllCheck([]types.Value) error { return nil }

func checkedRow(t *testing.T, tbl codec.Table, values []types.Value) opt.Val[rowwrite.CheckedRow] {
	t.Helper()
	row, err := rowwrite.NewCheckedRow(tbl, values, nil, allowAllCheck)
	if err != nil {
		t.Fatalf("NewCheckedRow(%v): %v", values, err)
	}
	return opt.Some(row)
}

func encoded(t *testing.T, tbl codec.Table, values []types.Value) *codec.Row {
	t.Helper()
	row, err := codec.Encode(tbl, values)
	if err != nil {
		t.Fatalf("Encode(%v): %v", values, err)
	}
	return &row
}

func docs(t testing.TB, id catalog.ObjectID, tenanted bool) codec.Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	cols := []catalog.Column{{Name: "id", Type: int64Type}, {Name: "s", Type: nullString}, {Name: "n", Type: int64Type}, {Name: "tags", Type: arrayOf(stringType)}}
	if tenanted {
		cols = append(cols, catalog.Column{Name: "tn", Type: typestest.Tenant(stringType)})
	}
	for _, c := range cols {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if tenanted {
		tbl.TenantColumn, tbl.TenantType = 5, typestest.TenantTypeID
	}
	if _, err := tbl.AddUnique("_n_s_key", []catalog.ColumnID{3, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.EncodeDescriptor(tbl); err != nil {
		t.Fatal(err)
	}
	return codec.Table{TableRef: catalog.TableRef{Def: tbl, Name: "public.docs"}}
}

func docRow(r *rand.Rand, tbl codec.Table, id int64) []types.Value {
	s := types.Null()
	if k := r.IntN(4); k > 0 {
		s = types.StringValue([]string{"", "a", "b"}[k-1])
	}
	tags := make([]types.Value, r.IntN(4))
	for i := range tags {
		tags[i] = types.StringValue([]string{"x", "y", "z"}[r.IntN(3)])
	}
	row := []types.Value{types.Int64Value(id), s, types.Int64Value(int64(r.IntN(3) - 1)), types.ArrayValue(tags)}
	if tbl.Def.HasTenant() {
		row = append(row, types.StringValue([]string{"t1", "t2"}[r.IntN(2)]))
	}
	return row
}

func docRowAmong(r *rand.Rand, tbl codec.Table, id int64, others map[int64][]types.Value) []types.Value {
	for {
		row := docRow(r, tbl, id)
		if row[1].IsNull() || !slices.ContainsFunc(slices.Collect(maps.Keys(others)), func(k int64) bool {
			o := others[k]
			return k != id && !o[1].IsNull() && o[1].AsString() == row[1].AsString() && o[2].AsInt64() == row[2].AsInt64()
		}) {
			return row
		}
	}
}
