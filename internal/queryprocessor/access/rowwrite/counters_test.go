package rowwrite

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"math"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// The mark of a counter writes at the key of the counter of the column, of
// the tenant of the row, a value that DecodeCounter reads as the number that
// the Adjudicator fills: the prefix of the mark and then the varint of the
// number. A row of another tenant than the transaction has no counter.
func TestTheMarkOfACounterWritesTheValueOfTheCounter(t *testing.T) {
	def := catalog.NewTable(9)
	for _, c := range []struct {
		name string
		typ  types.Type
	}{{"tn", typestest.Tenant(types.Of(types.String))}, {"id", types.Of(types.Int64)}} {
		if _, err := def.AddColumn(c.name, c.typ); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	def.TenantColumn, def.TenantType = 1, typestest.TenantTypeID
	def.Columns[1].AutoIncrement = true
	ta, err := tenant.Parse(typestest.TenantTypeID, "a", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	tbl := codec.Table{TableRef: catalog.TableRef{Def: def, Name: "public.notes"}, Tenant: ta}
	row := []types.Value{types.StringValue("a"), types.Null()}
	m, err := Counter(tbl, def.Columns[1], row)
	if err != nil {
		t.Fatal(err)
	}
	other, err := Counter(codec.Table{TableRef: catalog.TableRef{Def: def, Name: "public.notes"}}, def.Columns[1], []types.Value{types.StringValue("b"), types.Null()})
	if err != nil {
		t.Fatal(err)
	}
	if m.Value != commitrequest.Counter || string(m.Key) == string(other.Key) {
		t.Fatalf("the marks of the tenants a and b are %+v and %+v, want marks of a counter at two keys", m, other)
	}
	value := protowire.AppendVarint(append([]byte(nil), m.Prefix...), 42)
	if n, err := codec.DecodeCounter(value); err != nil || n != 42 {
		t.Fatalf("DecodeCounter of the value of the mark = %d, %v, want 42", n, err)
	}
	full, err := proto.Marshal(&internalv1.AutoIncrementCounter{HighestNumber: 42})
	if err != nil || string(full) != string(value) {
		t.Fatalf("the value of the mark is %x, and the message has %x (%v)", value, full, err)
	}
	if _, err := codec.DecodeCounter([]byte{0x08}); err == nil {
		t.Fatal("DecodeCounter of a value cut in the varint succeeded")
	}
	_, err = Counter(tbl, def.Columns[1], []types.Value{types.StringValue("b"), types.Null()})
	wantReason(t, "Counter of a row of another tenant", err, reasons.TenantMismatch)
}

// The numbers of a counter are the values of its column: the counter of an
// INT64 column ends at the largest INT64. A written value raises the counter
// when it is 1 or more.
func TestTheNumbersOfACounterAreValuesOfItsColumn(t *testing.T) {
	i, u := catalog.Column{Type: types.Of(types.Int64)}, catalog.Column{Type: types.Of(types.Uint64)}
	if CounterLimit(i) != math.MaxInt64 || CounterLimit(u) != math.MaxUint64 {
		t.Fatalf("the limits are %d and %d, want the largest INT64 and UINT64", CounterLimit(i), CounterLimit(u))
	}
	if v := Number(i, math.MaxInt64); !types.Equal(v, types.Int64Value(math.MaxInt64)) {
		t.Fatalf("Number of INT64 = %v", v)
	}
	if v := Number(u, math.MaxUint64); !types.Equal(v, types.Uint64Value(math.MaxUint64)) {
		t.Fatalf("Number of UINT64 = %v", v)
	}
	for _, c := range []struct {
		col  catalog.Column
		v    types.Value
		n    uint64
		ok   bool
		what string
	}{
		{i, types.Int64Value(5), 5, true, "5"},
		{i, types.Int64Value(0), 0, false, "0"},
		{i, types.Int64Value(-3), 0, false, "-3"},
		{i, types.Null(), 0, false, "NULL"},
		{u, types.Uint64Value(math.MaxUint64), math.MaxUint64, true, "the largest UINT64"},
	} {
		if n, ok := Raises(c.col, c.v); ok != c.ok || ok && n != c.n {
			t.Errorf("Raises of %s = %d, %v, want %d, %v", c.what, n, ok, c.n, c.ok)
		}
	}
}
