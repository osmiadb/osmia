package access

import (
	"bytes"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	internalv1 "github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// tenanted returns a table with the ID id and the tenant column tenant_id of
// the kind kind:
//
//	tenant_id kind (1), id INT64 (2), note Nullable(STRING) (3),
//	TENANT KEY (tenant_id), PRIMARY KEY (id)
//
// When inKey is true, the primary key is (tenant_id, id).
func tenanted(t testing.TB, id catalog.ObjectID, kind types.Kind, inKey bool) Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	for _, c := range []catalog.Column{{Name: "tenant_id", Type: typestest.Tenant(types.Of(kind))}, {Name: "id", Type: int64Type}, {Name: "note", Type: nullString}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatalf("AddColumn(%q): %v", c.Name, err)
		}
	}
	pk := []catalog.ColumnID{2}
	if inKey {
		pk = []catalog.ColumnID{1, 2}
	}
	if err := tbl.SetPrimaryKey("_pkey", pk); err != nil {
		t.Fatalf("SetPrimaryKey: %v", err)
	}
	tbl.TenantColumn, tbl.TenantType = 1, typestest.TenantTypeID
	if _, err := catalog.EncodeDescriptor(tbl); err != nil {
		t.Fatalf("the definition of the table: %v", err)
	}
	return Table{TableRef: catalog.TableRef{Def: tbl, Name: "public.tenanted"}}
}

// tenantID returns the tenant ID s.
func tenantID(t testing.TB, s string) tenant.Key {
	t.Helper()
	id, err := tenant.Parse(typestest.TenantTypeID, s, "the tenant ID")
	if err != nil {
		t.Fatalf("parse the tenant ID %q: %v", s, err)
	}
	return id
}

// someTenants are STRING tenant IDs: the shortest and the longest, one that
// begins another, and one of each byte that a tenant ID can have.
var someTenants = []string{"a", "ab", "b", "tenant_42", "A.Z:0-9_", strings.Repeat("x", tenant.MaxBytes)}

// tenantRow returns a row of a table of tenanted from r.
func tenantRow(r *rand.Rand, kind types.Kind) []types.Value {
	tv := randomValue(r, int64Type)
	if kind == types.String {
		tv = types.StringValue(someTenants[r.IntN(len(someTenants))])
	}
	return []types.Value{tv, randomValue(r, int64Type), randomValue(r, nullString)}
}

// The key of a row of a table with a tenant column has the tenant ID of the
// value of the column: a STRING as it is, and an INT64 in decimal. So the
// key is in the range of that tenant, and the value of the row does not hold
// the column. The row decodes to its values, whatever the tenant of the
// transaction is, and the key of its primary key in its tenant is its key.
func TestTheKeyOfARowHasTheTenantIDOfItsTenantColumn(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 7))
	for _, kind := range []types.Kind{types.String, types.Int64} {
		for _, inKey := range []bool{false, true} {
			tbl := tenanted(t, 11, kind, inKey)
			name := kind.String() + ", in the primary key " + strconv.FormatBool(inKey)
			for range 200 {
				row := tenantRow(r, kind)
				key, value, err := tbl.EncodeRow(row)
				if err != nil {
					t.Fatalf("%s: EncodeRow(%#v): %v", name, row, err)
				}
				id, err := tenant.Of(typestest.TenantTypeID, row[0], "the tenant column")
				if err != nil {
					t.Fatal(err)
				}
				s, _ := id.Get()
				span, err := tablekey.TableRowSpan(11, keyspace.ForTenant(typestest.TenantTypeID, s).Scope())
				if err != nil || !span.Contains(key) {
					t.Errorf("%s: the key %x of the row %#v is not in the range of the tenant %q", name, key, row, s)
				}
				if want := appendField(nil, tbl.Def.Columns[2], row[2]); !bytes.Equal(value, want) {
					t.Errorf("%s: the value of the row %#v is %x, want %x", name, row, value, want)
				}
				for _, scope := range []tenant.Key{{}, id} {
					got, err := Table{TableRef: catalog.TableRef{Def: tbl.Def}, Tenant: scope}.DecodeRow(key, value)
					if err != nil || !slices.EqualFunc(got, row, types.Equal) {
						t.Errorf("%s: DecodeRow(EncodeRow(%#v)) = %#v, %v", name, row, got, err)
					}
				}
				again, err := Table{TableRef: catalog.TableRef{Def: tbl.Def}, Tenant: id}.RowKey(primaryKey(tbl, row))
				if err != nil || !bytes.Equal(again, key) {
					t.Errorf("%s: RowKey of the row %#v in its tenant = %x, %v, want %x", name, row, again, err, key)
				}
			}
			if key, err := tbl.RowKey([]types.Value{types.Int64Value(1)}); err == nil {
				t.Errorf("%s: RowKey with no tenant ID = %x, want an error", name, key)
			}
		}
	}
}

// A row that a statement writes has a tenant ID that follows the rule, and
// in a transaction with a tenant ID, the tenant ID of that transaction.
func TestEncodeChecksTheTenantIDOfTheRow(t *testing.T) {
	str, num := tenanted(t, 11, types.String, false), tenanted(t, 12, types.Int64, false)
	row := func(tv types.Value) []types.Value {
		return []types.Value{tv, types.Int64Value(1), types.Null()}
	}
	a, seven := tenantID(t, "a"), tenantID(t, "7")
	for _, c := range []struct {
		name string
		tbl  Table
		row  []types.Value
		// fails is the error of Encode, or the zero reason.
		fails reasons.Error
	}{
		{name: "a row of the tenant of the transaction", tbl: Table{TableRef: catalog.TableRef{Def: str.Def}, Tenant: a}, row: row(types.StringValue("a"))},
		{name: "a row of any tenant with no tenant ID", tbl: str, row: row(types.StringValue("b"))},
		{name: "an INT64 row of the tenant", tbl: Table{TableRef: catalog.TableRef{Def: num.Def}, Tenant: seven}, row: row(types.Int64Value(7))},
		{name: "a row of another tenant", tbl: Table{TableRef: catalog.TableRef{Def: str.Def}, Tenant: a}, row: row(types.StringValue("b")), fails: reasons.TenantMismatch},
		{name: "a tenant ID that begins with the tenant ID", tbl: Table{TableRef: catalog.TableRef{Def: str.Def}, Tenant: a}, row: row(types.StringValue("ab")), fails: reasons.TenantMismatch},
		{name: "an INT64 row of another tenant", tbl: Table{TableRef: catalog.TableRef{Def: num.Def}, Tenant: seven}, row: row(types.Int64Value(70)), fails: reasons.TenantMismatch},
		{name: "an empty tenant ID", tbl: str, row: row(types.StringValue("")), fails: reasons.InvalidValue},
		{name: "a tenant ID with a space", tbl: str, row: row(types.StringValue("a b")), fails: reasons.InvalidValue},
		{name: "a tenant ID over the limit", tbl: str, row: row(types.StringValue(strings.Repeat("x", tenant.MaxBytes+1))), fails: reasons.InvalidValue},
		{name: "a tenant ID that breaks the rule in a tenant", tbl: Table{TableRef: catalog.TableRef{Def: str.Def}, Tenant: a}, row: row(types.StringValue("é")), fails: reasons.InvalidValue},
		{name: "NULL in the tenant column", tbl: str, row: row(types.Null()), fails: reasons.NotNullViolation},
	} {
		_, err := Encode(c.tbl, c.row)
		switch {
		case c.fails != (reasons.Error{}):
			wantReason(t, c.name, err, c.fails)
		case err != nil:
			t.Errorf("%s: Encode = %v, want the row", c.name, err)
		}
	}
	if _, err := Encode(Table{TableRef: catalog.TableRef{Def: accounts(t, 9).Def}, Tenant: a}, []types.Value{types.Int64Value(1), types.StringValue("o"), types.Int64Value(0), types.BoolValue(true), types.Null()}); err != nil {
		t.Errorf("Encode of a row of a table without a tenant column in a tenant = %v, want the row", err)
	}
}

// memTxn is a Txn over a map of keys. Its writes go to the map at once.
type memTxn struct{ keys map[string][]byte }

func (*memTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (*memTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func (m *memTxn) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) { return m.get(key) }

func (m *memTxn) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return m.scan(lower, upper, fn)
}

func (m *memTxn) ScanReverse(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return m.LookupRangeReverse(lower, upper, fn)
}

func (m *memTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return m.scan(lower, upper, fn)
}

func (m *memTxn) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	var in []string
	for k := range m.keys {
		if k >= string(lower) && (upper == nil || k < string(upper)) {
			in = append(in, k)
		}
	}
	sort.Sort(sort.Reverse(sort.StringSlice(in)))
	for _, k := range in {
		if err := fn([]byte(k), m.keys[k]); err != nil {
			return err
		}
	}
	return nil
}

func (m *memTxn) RecordReadRange(catalog.ReadSource, []byte, []byte) error { return nil }
func (m *memTxn) RecordReadKey(catalog.ReadSource, []byte) error           { return nil }
func (m *memTxn) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}

// get returns the value at key.
func (m *memTxn) get(key []byte) ([]byte, bool, error) {
	v, ok := m.keys[string(key)]
	return v, ok, nil
}

// scan calls fn with each key from lower up to upper and its value.
func (m *memTxn) scan(lower, upper []byte, fn func(key, value []byte) error) error {
	var in []string
	for k := range m.keys {
		if k >= string(lower) && (upper == nil || k < string(upper)) {
			in = append(in, k)
		}
	}
	sort.Strings(in)
	for _, k := range in {
		if err := fn([]byte(k), m.keys[k]); err != nil {
			return err
		}
	}
	return nil
}

func (m *memTxn) Put(key, value []byte) error                    { m.keys[string(key)] = value; return nil }
func (m *memTxn) Delete(key []byte) error                        { delete(m.keys, string(key)); return nil }
func (m *memTxn) PutRow(key, value []byte, _ txn.Rows) error     { return m.Put(key, value) }
func (m *memTxn) DeleteRow(key []byte, _ txn.Rows) error         { return m.Delete(key) }
func (m *memTxn) DeleteRange([]byte, opt.Val[[]byte]) error      { return nil }
func (m *memTxn) SetBitmapBit([]byte, uint16) error              { return nil }
func (m *memTxn) ClearBitmapBit([]byte, uint16) error            { return nil }
func (m *memTxn) Wrote([]byte) bool                              { return false }
func (m *memTxn) Lookup(key []byte) ([]byte, bool, error)        { return m.get(key) }
func (m *memTxn) Require(_ txn.Precondition)                     {}
func (m *memTxn) Truncated(*catalog.Table, tenant.Key)           {}
func (m *memTxn) HasTruncated(catalog.ObjectID, tenant.Key) bool { return false }

// TakeRowID gives the next row ID of the table tableID in the tenant part
// ten, and keeps the counter at its key, as the commit of a transaction
// does.
func (m *memTxn) TakeRowID(tableID catalog.ObjectID, ten keyspace.Tenant) (uint64, error) {
	key, err := tablekey.RowIdCounterKey(tableID, ten)
	if err != nil {
		return 0, err
	}
	var cur uint64
	if v, ok := m.keys[string(key)]; ok {
		if cur, err = DecodeRowIDCounter(v); err != nil {
			return 0, err
		}
	}
	if cur == math.MaxUint64 {
		return 0, dberr.New(reasons.ValueOutOfRange, "the row ID counter gave its highest number")
	}
	cur++
	v, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: cur})
	if err != nil {
		return 0, err
	}
	m.keys[string(key)] = v
	return cur, nil
}

// put writes the row row of tbl, with its row ID and its row ID map entry
// when tbl has row IDs.
func (m *memTxn) put(t *testing.T, tbl Table, row []types.Value) {
	t.Helper()
	key, value, err := tbl.EncodeRow(row)
	if err != nil {
		t.Fatalf("EncodeRow(%#v): %v", row, err)
	}
	if catalog.HasRowIDs(tbl.Def) {
		_, kt, pk, err := tablekey.DecodeTableRowPrefix(key, tbl.Def.TenantTypeID())
		if err != nil {
			t.Fatal(err)
		}
		rowID, err := m.TakeRowID(tbl.Def.ID, kt)
		if err != nil {
			t.Fatal(err)
		}
		mapKey, err := tablekey.RowIdMapKey(tbl.Def.ID, kt, ids.RowID(rowID))
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Put(mapKey, pk); err != nil {
			t.Fatal(err)
		}
		value = prependRowID(value, ids.RowID(rowID))
	}
	if err := m.Put(key, value); err != nil {
		t.Fatal(err)
	}
}

// A scan in a transaction with a tenant ID reads the rows of that tenant
// alone, in the range of the primary key. A scan in a transaction without
// one reads every row of the table, in the order of the tenant ID and then
// of the primary key, also out of the range of the primary key. A table
// without a tenant column has every row in each transaction.
func TestAScanReadsTheRowsOfTheTenantOfTheTransaction(t *testing.T) {
	tbl := tenanted(t, 11, types.String, false)
	other := accounts(t, 12)
	m := &memTxn{keys: map[string][]byte{}}
	row := func(tn string, id int64) []types.Value {
		return []types.Value{types.StringValue(tn), types.Int64Value(id), types.Null()}
	}
	for _, r := range [][]types.Value{row("b", 1), row("a", 2), row("ab", 1), row("a", 1)} {
		m.put(t, tbl, r)
	}
	for _, id := range []int64{1, 2} {
		m.put(t, other, []types.Value{types.Int64Value(id), types.StringValue("o"), types.Int64Value(0), types.BoolValue(true), types.Null()})
	}
	read := func(tbl Table, r Range) [][]types.Value {
		var got [][]types.Value
		if err := Scan(TransactionalScan(m, m), statementAccount(t), tbl, r, nil, nil, func(row Row, _ int) (bool, error) {
			got = append(got, row.Values)
			return true, nil
		}); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		return got
	}
	one := Range{Columns: []Column{{Equal: [][]types.Value{{types.Int64Value(1)}}}}}
	a := tenantID(t, "a")
	for _, c := range []struct {
		name string
		tbl  Table
		r    Range
		want [][]types.Value
	}{
		{name: "the tenant a", tbl: Table{TableRef: catalog.TableRef{Def: tbl.Def}, Tenant: a}, want: [][]types.Value{row("a", 1), row("a", 2)}},
		{name: "the tenant a, id = 1", tbl: Table{TableRef: catalog.TableRef{Def: tbl.Def}, Tenant: a}, r: one, want: [][]types.Value{row("a", 1)}},
		{name: "a tenant with no row", tbl: Table{TableRef: catalog.TableRef{Def: tbl.Def}, Tenant: tenantID(t, "c")}},
		{name: "every tenant", tbl: tbl, want: [][]types.Value{row("b", 1), row("a", 1), row("a", 2), row("ab", 1)}},
		{name: "every tenant, id = 1", tbl: tbl, r: one, want: [][]types.Value{row("b", 1), row("a", 1), row("a", 2), row("ab", 1)}},
	} {
		if got := read(c.tbl, c.r); !slices.EqualFunc(got, c.want, func(a, b []types.Value) bool { return slices.EqualFunc(a, b, types.Equal) }) {
			t.Errorf("%s: the scan reads %#v, want %#v", c.name, got, c.want)
		}
	}
	if got := read(Table{TableRef: catalog.TableRef{Def: other.Def}, Tenant: a}, Range{}); len(got) != 2 {
		t.Errorf("a scan of a table without a tenant column in the tenant a reads %d rows, want 2", len(got))
	}
}

// A key decodes only when its tenant ID is a value of the tenant column that
// a row could have: a tenant ID that follows the rule, the decimal of an
// INT64, and the value of the column in the primary key.
func TestAKeyWithATenantIDThatNoRowHasDoesNotDecode(t *testing.T) {
	str, num, inKey := tenanted(t, 11, types.String, false), tenanted(t, 11, types.Int64, false), tenanted(t, 11, types.String, true)
	key := func(tn string, pk ...tablekey.Value) []byte {
		k, err := tablekey.TableRowKey(11, keyspace.ForTenant(typestest.TenantTypeID, tn), pk)
		if err != nil {
			t.Fatalf("TableRowKey: %v", err)
		}
		return k
	}
	id := tablekey.Int64(1)
	noTenant, err := tablekey.TableRowKey(11, keyspace.NoTenant(), []tablekey.Value{id})
	if err != nil {
		t.Fatalf("TableRowKey: %v", err)
	}
	for _, c := range []struct {
		name string
		tbl  Table
		key  []byte
	}{
		{name: "a tenant ID with a space", tbl: str, key: key("a b", id)},
		{name: "an empty tenant ID", tbl: str, key: key("", id)},
		{name: "an INT64 tenant ID with a leading 0", tbl: num, key: key("007", id)},
		{name: "an INT64 tenant ID that is no number", tbl: num, key: key("abc", id)},
		{name: "an INT64 tenant ID over the range", tbl: num, key: key("9223372036854775808", id)},
		{name: "a tenant ID that is not the value in the primary key", tbl: inKey, key: key("a", tablekey.String("b"), id)},
		{name: "a key with no tenant ID", tbl: str, key: noTenant},
	} {
		if got, err := c.tbl.DecodeRow(c.key, nil); err == nil {
			t.Errorf("%s: DecodeRow of the key %x = %#v, want an error", c.name, c.key, got)
		}
	}
}

// The writes of a transaction build again with the definition of their table
// in a later catalog, and keep the tenant of each row.
func TestARowOfATenantBuildsAgainInItsTenant(t *testing.T) {
	tbl := Table{TableRef: catalog.TableRef{Def: tenanted(t, 11, types.String, false).Def, Name: "public.tenanted"}, Tenant: tenantID(t, "a")}
	row, err := Encode(tbl, []types.Value{types.StringValue("a"), types.Int64Value(1), types.StringValue("n")})
	if err != nil {
		t.Fatal(err)
	}
	renamed := tbl.Def.Clone()
	renamed.Columns[2].Name = "renamed"
	value := stored(&row, 1)
	got := buildRows(t, tbl, renamed, nil, txn.RowChange{Key: row.key, Value: value})
	if v, ok := got.puts[string(row.key)]; !ok || !bytes.Equal(v, value) {
		t.Errorf("the put builds %x at %x, want %x", v, row.key, value)
	}
}

func (m *memTxn) Cursor() (txn.ReadCursor, error) { return rangeCursor{m}, nil }

func (*memTxn) RemainingReadRecord() int64 { return account.ReadRecordMax }
