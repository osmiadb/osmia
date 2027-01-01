package exec

import (
	"fmt"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// fencedColWorld returns the KV state of the table t (tn, a tenant column
// over STRING, id INT64, v INT64, PRIMARY KEY (id)), whose tenants a, b, c,
// and d each have 300 rows, sealed into one file of Row Groups of 100 rows.
// After the seal, a and c have 5 more rows in the KV Store alone, so the
// rows of b and d are in the file alone. The tenants b and e, which has no
// row, are fenced. It returns the Txn of the KV Store alone, and the Txn of
// the KV Store with the projection.
func fencedColWorld(t *testing.T) (*pageTestTxn, *colTestTxn) {
	t.Helper()
	tbl := catalog.NewTable(42)
	for _, c := range []catalog.Column{{Name: "tn", Type: typestest.Tenant(types.Of(types.String))}, {Name: "id", Type: types.Of(types.Int64)}, {Name: "v", Type: types.Of(types.Int64)}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.TenantColumn, tbl.TenantType = 1, typestest.TenantTypeID
	if err := tbl.SetPrimaryKey("t_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	kv := newPageTestTxn(oneTable{t: tbl})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	insert := func(id string, first, n int64) codec.Table {
		at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
		at.Tenant = tenantKey(t, id)
		for i := range n {
			row, err := codec.Encode(at, []types.Value{types.StringValue(id), types.Int64Value(first + i), types.Int64Value((first + i) % 7)})
			if err != nil {
				t.Fatal(err)
			}
			if err := rowwrite.Apply(kv, acct, &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
				t.Fatal(err)
			}
		}
		return at
	}
	var at codec.Table
	var sealed []keyspace.Tenant
	for i, id := range []string{"a", "b", "c", "d"} {
		at = insert(id, int64(1000*i), 300)
		sealed = append(sealed, keyspace.ForTenant(typestest.TenantTypeID, id))
	}
	proj := accesstest.New()
	upTo := make([]uint64, len(sealed))
	for i := range upTo {
		upTo[i] = kv.nextNum
	}
	if err := proj.SealTenants(at, sealed, upTo, 100, colState{kv}); err != nil {
		t.Fatal(err)
	}
	insert("a", 500, 5)
	insert("c", 2500, 5)
	// A commit writes the counter of the row IDs of each tenant that wrote
	// a row, which the transaction of the test does not.
	for _, kt := range sealed {
		key, err := tablekey.RowIdCounterKey(tbl.ID, kt)
		if err != nil {
			t.Fatal(err)
		}
		value, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: kv.nextNum})
		if err != nil {
			t.Fatal(err)
		}
		if err := kv.Put(key, value); err != nil {
			t.Fatal(err)
		}
	}
	for i, id := range []string{"b", "e"} {
		key, err := keyspace.TenantFenceKey(keyspace.ForTenant(typestest.TenantTypeID, id))
		if err != nil {
			t.Fatal(err)
		}
		if err := kv.Put(key, keyspace.EncodeTenantFence(keyspace.TenantFence{FenceID: [16]byte{15: byte(i + 1)}})); err != nil {
			t.Fatal(err)
		}
	}
	return kv, &colTestTxn{pageTestTxn: kv, proj: proj}
}

// A CROSS TENANT query over a table whose rows are in a columnar file and
// in the KV Store fails with TENANT_FENCED when it reads a fenced tenant:
// one whose rows are in the file alone, and one without rows. With
// EXCLUDING FENCED, a scan and a GROUP BY that read the file give the rows
// of the tenants that are not fenced, as the KV Store alone gives them for
// a query that names those tenants, and read no row of the file of a
// fenced tenant.
func TestACrossTenantQueryOfAColumnarFileLeavesTheFencedTenantsOut(t *testing.T) {
	kv, col := fencedColWorld(t)
	for _, sql := range []string{
		"CROSS TENANT SELECT tn, count(*) AS c, sum(v) AS s FROM t GROUP BY tn",
		"CROSS TENANT SELECT tn, id, v FROM t",
		"CROSS TENANT SELECT count(*) AS c FROM t WHERE tn = 'e'",
		"CROSS TENANT SELECT count(*) AS c FROM t WHERE tn > 'a' AND tn < 'c'",
	} {
		for _, tx := range []Txn{kv, col} {
			if got := runCol(t, tx, sql, false); got.reason != fmt.Sprint(reasons.TenantFenced) {
				t.Errorf("%s gave %v, want TENANT_FENCED", sql, got)
			}
		}
	}
	for _, q := range []struct{ sql, where string }{
		{"SELECT tn, count(*) AS c, sum(v) AS s, max(id) AS m FROM t WHERE %s GROUP BY tn", "tn IN ('a', 'c', 'd')"},
		{"SELECT count(*) AS c, sum(v) AS s FROM t WHERE %s", "tn IN ('a', 'c', 'd')"},
		{"SELECT tn, id, v FROM t WHERE %s AND v = 3", "tn IN ('a', 'c', 'd')"},
		{"SELECT tn, count(*) AS c FROM t WHERE %s AND tn >= 'b' GROUP BY tn", "tn IN ('c', 'd')"},
	} {
		want := runCol(t, kv, "CROSS TENANT "+fmt.Sprintf(q.sql, q.where), false)
		if want.reason != "" || len(want.rows) == 0 {
			t.Fatalf("the oracle of %s gave %v", q.sql, want)
		}
		before := col.kvRows()
		excluding := "CROSS TENANT EXCLUDING FENCED " + fmt.Sprintf(q.sql, "TRUE")
		got := runCol(t, col, excluding, false)
		if got.reason != "" || !slices.Equal(got.rows, want.rows) {
			t.Errorf("%s gave %v, want %v", excluding, got, want)
		}
		if read := col.kvRows() - before; read >= 300 {
			t.Errorf("%s read %d rows of the KV Store, want the rows of the file from the file", excluding, read)
		}
		if got := runCol(t, kv, excluding, false); got.reason != "" || !slices.Equal(got.rows, want.rows) {
			t.Errorf("%s over the KV Store alone gave %v, want %v", excluding, got, want)
		}
	}
	if got := runCol(t, col, "CROSS TENANT SELECT tn, count(*) AS c FROM t WHERE tn IN ('a', 'd') GROUP BY tn", false); got.reason != "" || len(got.rows) != 2 {
		t.Errorf("a query of the tenants that are not fenced gave %v, want 2 groups", got)
	}
}
