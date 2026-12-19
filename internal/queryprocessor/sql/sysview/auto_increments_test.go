package sysview

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// counters returns the state of the tests of system.auto_increments: the
// table counted without a tenant column, whose counter of n is at 7, the
// table notes with TENANT KEY, whose counters of id are at 3 for the tenant
// a, 5 for b, and 0 for c, and the table plain, which has no AUTO_INCREMENT
// column.
func counters(t *testing.T) *state {
	t.Helper()
	s := newState()
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	s.tenantType(t)
	table := func(id catalog.ObjectID, name string, cols []catalog.Column, tenantColumn bool) *catalog.Table {
		tbl := catalog.NewTable(id)
		for _, c := range cols {
			if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
			tbl.Columns[len(tbl.Columns)-1].AutoIncrement = c.AutoIncrement
		}
		if tenantColumn {
			tbl.TenantColumn, tbl.TenantType = 1, typestest.TenantTypeID
		}
		if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
			t.Fatal(err)
		}
		s.object(t, catalog.PublicID, name, tbl)
		return tbl
	}
	int64Column := types.Of(types.Int64)
	counted := table(3, "counted", []catalog.Column{{Name: "id", Type: int64Column}, {Name: "n", Type: types.Of(types.Uint64), AutoIncrement: true}}, false)
	notes := table(4, "notes", []catalog.Column{{Name: "tn", Type: typestest.Tenant(types.Of(types.String))}, {Name: "id", Type: int64Column, AutoIncrement: true}}, true)
	table(5, "plain", []catalog.Column{{Name: "id", Type: int64Column}, {Name: "n", Type: int64Column}}, false)
	put := func(tbl *catalog.Table, col catalog.ColumnID, kt keyspace.Tenant, n uint64) {
		key, err := tablekey.AutoIncrementKey(tbl.ID, col, kt)
		if err != nil {
			t.Fatal(err)
		}
		value, err := proto.Marshal(&internalv1.AutoIncrementCounter{HighestNumber: n})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Put(key, value); err != nil {
			t.Fatal(err)
		}
	}
	put(counted, 2, keyspace.NoTenant(), 7)
	for id, n := range map[string]uint64{"a": 3, "b": 5, "c": 0} {
		put(notes, 2, keyspace.ForTenant(typestest.TenantTypeID, id), n)
	}
	return s
}

// system.auto_increments shows each counter at 1 or above: the counters of
// the tenant of a Query with a tenant in the mode 1, the counters without a
// tenant in the mode 2, and both, of every tenant, in the mode 3.
func TestSystemAutoIncrementsShowsTheCountersOfItsMode(t *testing.T) {
	s := counters(t)
	const (
		counted = "'public' | 'counted' | 'n' | NULL | NULL | 7"
		noteA   = "'public' | 'notes' | 'id' | 'public.tk_string' | 'a' | 3"
		noteB   = "'public' | 'notes' | 'id' | 'public.tk_string' | 'b' | 5"
	)
	for _, tc := range []struct {
		what string
		c    *Context
		want []string
	}{
		{"the mode 1 of the tenant a", s.context(t, "a"), []string{noteA}},
		{"the mode 1 of the tenant c", s.context(t, "c"), nil},
		{"the mode 2", s.context(t, ""), []string{counted}},
		{"the mode 3", s.crossContext(t), []string{counted, noteA, noteB}},
	} {
		got := read(t, systemviews.AutoIncrements, tc.c)
		slices.Sort(got)
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: the rows are %q, want %q", tc.what, got, tc.want)
		}
	}
}
