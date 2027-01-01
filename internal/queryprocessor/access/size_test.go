package access

import (
	"cmp"
	"errors"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// wantSizes returns the size of the table tbl in m, and the size of each
// tenant that has rows, from the tenant part of each key of the table.
func wantSizes(t *testing.T, m *memTxn, tbl codec.Table) (Size, map[string]Size) {
	t.Helper()
	id := tbl.Def.ID
	var total Size
	tenants := map[string]Size{}
	for k, v := range m.keys {
		key := []byte(k)
		n := uint64(len(k) + len(v))
		var (
			kt  keyspace.Tenant
			row bool
			err error
		)
		switch {
		case tablekey.TableRowGroupSpan(id).Contains(key):
			_, kt, _, err = tablekey.DecodeTableRowPrefix(key, tbl.Def.TenantTypeID())
			row = true
		case tablekey.IndexEntryGroupSpan(id).Contains(key):
			_, _, kt, _, err = tablekey.DecodeIndexEntryPrefix(key, tbl.Def.TenantTypeID())
		case tablekey.UniqueEntryGroupSpan(id).Contains(key):
			_, _, kt, _, err = tablekey.DecodeUniqueEntryPrefix(key, tbl.Def.TenantTypeID())
		case tablekey.AutoIncrementGroupSpan(id).Contains(key):
			_, _, kt, err = tablekey.DecodeAutoIncrementKey(key, tbl.Def.TenantTypeID())
		case tablekey.RowIdMapGroupSpan(id).Contains(key):
			_, kt, _, err = tablekey.DecodeRowIdMapKey(key, tbl.Def.TenantTypeID())
		case tablekey.RowIdCounterGroupSpan(id).Contains(key):
			_, kt, err = tablekey.DecodeRowIdCounterKey(key, tbl.Def.TenantTypeID())
		default:
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		total.Bytes += n
		s, _ := kt.ID()
		ts := tenants[s]
		ts.Bytes += n
		if row {
			total.Rows++
			ts.Rows++
		}
		tenants[s] = ts
	}
	for s, ts := range tenants {
		if ts.Rows == 0 {
			delete(tenants, s)
		}
	}
	return total, tenants
}

// TableSize counts the rows of a table and the bytes of its rows, of its
// index entries and unique entries, and of its counters, of every tenant,
// and nothing of another table. TenantSizes gives each tenant with rows,
// in the order of the keys of the rows, with its rows, its entries, and its
// counters; with a tenant ID, that tenant alone. A tenant with a counter
// and no row has no size of its own.
func TestTheSizeOfATableCountsEachKeyOfTheTable(t *testing.T) {
	for _, tenanted := range []bool{false, true} {
		r := rand.New(rand.NewPCG(seed, 11))
		tbl := docs(t, 9, tenanted)
		def := tbl.Def.Clone()
		def.Columns[2].AutoIncrement = true
		tbl.Def = def
		other := docs(t, 10, tenanted)
		m := &memTxn{keys: map[string][]byte{}}
		written := map[catalog.ObjectID]map[int64][]types.Value{tbl.Def.ID: {}, other.Def.ID: {}}
		for id := range int64(40) {
			for _, into := range []codec.Table{tbl, other} {
				rows := written[into.Def.ID]
				rows[id] = docRowAmong(r, into, id, rows)
				if err := rowwrite.Apply(m, statement(t), &into, "the rows", rowwrite.Change{New: checkedRow(t, into, rows[id])}); err != nil {
					t.Fatal(err)
				}
			}
		}
		for _, tn := range []string{"t1", "t3"} {
			kt := keyspace.NoTenant()
			if tenanted {
				kt = keyspace.ForTenant(typestest.TenantTypeID, tn)
			}
			key, err := tablekey.AutoIncrementKey(tbl.Def.ID, tbl.Def.Columns[2].ID, kt)
			if err != nil {
				t.Fatal(err)
			}
			m.keys[string(key)] = []byte{1, 2, 3}
			rcKey, err := tablekey.RowIdCounterKey(tbl.Def.ID, kt)
			if err != nil {
				t.Fatal(err)
			}
			m.keys[string(rcKey)] = []byte{0x08, 0x2a}
			rmKey, err := tablekey.RowIdMapKey(tbl.Def.ID, kt, 1)
			if err != nil {
				t.Fatal(err)
			}
			m.keys[string(rmKey)] = []byte{0x01, 0x02, 0x03, 0x04}
		}
		look := catalog.Scan(m.scan)
		total, tenants := wantSizes(t, m, tbl)
		if got, err := TableSize(look, statement(t), tbl.Def); err != nil || got != total {
			t.Errorf("tenanted %v: TableSize = %+v, %v, want %+v", tenanted, got, err, total)
		}
		if !tenanted {
			continue
		}
		var order []string
		got := map[string]Size{}
		err := TenantSizes(look, statement(t), tbl.Def, tenant.Key{}, func(id string, s Size) error {
			order = append(order, id)
			got[id] = s
			return nil
		})
		inKeyOrder := slices.IsSortedFunc(order, func(a, b string) int {
			return cmp.Or(cmp.Compare(keyspace.BucketOf(typestest.TenantTypeID, a), keyspace.BucketOf(typestest.TenantTypeID, b)), strings.Compare(a, b))
		})
		if err != nil || !maps.Equal(got, tenants) || !inKeyOrder {
			t.Errorf("TenantSizes = %v in the order %q, %v, want %v", got, order, err, tenants)
		}
		var one []string
		err = TenantSizes(look, statement(t), tbl.Def, tenantID(t, "t2"), func(id string, s Size) error {
			one = append(one, id)
			if s != tenants["t2"] {
				t.Errorf("the size of t2 alone is %+v, want %+v", s, tenants["t2"])
			}
			return nil
		})
		if err != nil || !slices.Equal(one, []string{"t2"}) {
			t.Errorf("TenantSizes of t2 gives %q, %v, want t2 alone", one, err)
		}
		none := 0
		if err := TenantSizes(look, statement(t), tbl.Def, tenantID(t, "t3"), func(string, Size) error { none++; return nil }); err != nil || none != 0 {
			t.Errorf("TenantSizes of a tenant with a counter and no row gives %d tenants, %v, want none", none, err)
		}

		stop := errors.New("stop")
		calls := 0
		if err := TenantSizes(look, statement(t), tbl.Def, tenant.Key{}, func(string, Size) error { calls++; return stop }); !errors.Is(err, stop) || calls != 1 {
			t.Errorf("TenantSizes with an fn that fails = %v after %d calls, want the error of fn after 1 call", err, calls)
		}
		broken := func(_, _ []byte, _ func(key, value []byte) error) error { return stop }
		if _, err := TableSize(broken, statement(t), tbl.Def); !errors.Is(err, stop) {
			t.Errorf("TableSize with a read that fails = %v, want the error of the read", err)
		}
		if err := TenantSizes(broken, statement(t), tbl.Def, tenantID(t, "t2"), func(string, Size) error { return nil }); !errors.Is(err, stop) {
			t.Errorf("TenantSizes with a read that fails = %v, want the error of the read", err)
		}
	}
}
