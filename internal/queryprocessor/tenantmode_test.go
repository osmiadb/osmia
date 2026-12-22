package queryprocessor

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// ResolveTenant finds the tenant type of a request in the catalog, and
// gives the key of its tenant ID. A namespace or a type that does not exist
// fails with OBJECT_NOT_FOUND, with the object type of the missing object,
// and a type that is no tenant type with INVALID_REQUEST.
func TestResolveTenantFindsTheTenantTypeInTheCatalog(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE SCHEMA billing"), step("CREATE TENANT TYPE billing.account_id AS UUID"), step("CREATE TENANT TYPE shop_id AS INT64"), step("CREATE TYPE plan_id AS STRING"))
	of := dberr.Sprintf("the field tenant of QueryRequest")
	shop, err := l.ResolveTenant(t.Context(), "shop_id", "42", of)
	if id, _ := shop.Get(); err != nil || id != "42" || shop.TypeID() == 0 {
		t.Fatalf("ResolveTenant(shop_id, 42) = %+v, %v", shop, err)
	}
	if again, err := l.ResolveTenant(t.Context(), "public.shop_id", "42", of); err != nil || again != shop {
		t.Errorf("ResolveTenant(public.shop_id, 42) = %+v, %v, want %+v", again, err, shop)
	}
	account, err := l.ResolveTenant(t.Context(), "billing.account_id", "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091", of)
	if err != nil || account.TypeID() == shop.TypeID() {
		t.Errorf("ResolveTenant(billing.account_id) = %+v, %v, want another tenant type than shop_id", account, err)
	}
	for _, c := range []struct {
		typ, id    string
		want       reasons.Error
		objectType string
	}{
		{"nowhere.shop_id", "42", reasons.ObjectNotFound, "SCHEMA"},
		{"billing.shop_id", "42", reasons.ObjectNotFound, "TYPE"},
		{"missing", "42", reasons.ObjectNotFound, "TYPE"},
		{"plan_id", "42", reasons.InvalidRequest, ""},
		{"INT64", "42", reasons.InvalidRequest, ""},
		{"shop_id", "042", reasons.InvalidValue, ""},
		{"shop_id", "", reasons.InvalidRequest, ""},
		{"", "42", reasons.InvalidRequest, ""},
		{"a.b.c", "42", reasons.InvalidValue, ""},
	} {
		_, err := l.ResolveTenant(t.Context(), c.typ, c.id, of)
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != c.want {
			t.Errorf("ResolveTenant(%q, %q) = %v, want %s", c.typ, c.id, err, c.want.Reason())
			continue
		}
		if c.objectType != "" && metadataOf(t, e)["objectType"] != c.objectType {
			t.Errorf("ResolveTenant(%q, %q) has the metadata %v, want the object type %s", c.typ, c.id, metadataOf(t, e), c.objectType)
		}
	}
}

// twoTypeTenants returns the tenants of the tenant ID id of the tenant
// types ta_t and tb_t of l, which modeTables creates.
func twoTypeTenants(t *testing.T, l *Processor, id string) (tenant.Key, tenant.Key) {
	t.Helper()
	a, err := l.ResolveTenant(t.Context(), "ta_t", id, dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := l.ResolveTenant(t.Context(), "tb_t", id, dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatal(err)
	}
	return a, b
}

// modeTables creates the tenant types ta_t and tb_t over STRING, the table
// ta of ta_t, the table tb of tb_t, the SHARED table s, the GLOBAL table g,
// the Stream ev without TENANT KEY, and the Streams eva of ta_t and evb of
// tb_t.
func modeTables(t *testing.T, l *Processor) {
	t.Helper()
	batch(t, l,
		step("CREATE TENANT TYPE ta_t AS STRING"), step("CREATE TENANT TYPE tb_t AS STRING"),
		step("CREATE TABLE ta (tn ta_t, k INT64 AUTO_INCREMENT, v INT64, PRIMARY KEY (k)) TENANT KEY (tn)"),
		step("CREATE TABLE tb (tn tb_t, k INT64 AUTO_INCREMENT, v INT64, PRIMARY KEY (k)) TENANT KEY (tn)"),
		step("CREATE TABLE s (k INT64, v INT64, PRIMARY KEY (k)) SHARED"),
		step("CREATE TABLE g (k INT64, PRIMARY KEY (k))"),
		step("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"),
		step("CREATE STREAM eva (tn ta_t, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (tn)"),
		step("CREATE STREAM evb (tn tb_t, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (tn)"))
}

// sameBucketID returns a tenant ID whose virtual bucket is the same for the
// tenant types a and b, so the keys of the rows of its two tenants in two
// tables have the same tenant part.
func sameBucketID(t *testing.T, a, b uint64) string {
	t.Helper()
	for i := range 100000 {
		id := fmt.Sprintf("c%d", i)
		if keyspace.BucketOf(ids.TenantTypeID(a), id) == keyspace.BucketOf(ids.TenantTypeID(b), id) {
			return id
		}
	}
	t.Fatal("no tenant ID has the same bucket in the two tenant types")
	return ""
}

// Two tenant types with the same tenant ID are two tenants: the rows of
// one are no rows of the other, the AUTO_INCREMENT counters, the
// idempotency keys, and the events of the Stream of each are apart, and
// PURGE TENANT of one keeps all of the other, also when the tenant ID has
// the same bucket in both types.
func TestTwoTenantTypesWithTheSameTenantIDAreTwoTenants(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	modeTables(t, l)
	probe, _ := twoTypeTenants(t, l, "x")
	_, other := twoTypeTenants(t, l, "x")
	id := sameBucketID(t, uint64(probe.TypeID()), uint64(other.TypeID()))
	a, b := twoTypeTenants(t, l, id)
	insert := func(tn tenant.Key, table string, v int64) {
		t.Helper()
		if _, err := executeTx(l, t.Context(), tn, []Step{step("INSERT INTO "+table+" (v) VALUES ($p1)", i64(v)), step("EMIT INTO ev" + table[1:] + " (type, payload) VALUES ('e', X'00')")}, nil, nil); err != nil {
			t.Fatalf("INSERT INTO %s: %v", table, err)
		}
	}
	insert(a, "ta", 1)
	insert(a, "ta", 2)
	insert(b, "tb", 10)
	res, err := executeTx(l, t.Context(), b, []Step{step("SELECT k, v FROM tb")}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantRows(t, "the rows of tb of the tenant of tb_t", res[0], [][]types.Value{{i64(1), i64(10)}})
	if n := eventCount(t, l, a, "SELECT * FROM eva"); n != 2 {
		t.Errorf("the events of the tenant of ta_t = %d, want 2", n)
	}
	if n := eventCount(t, l, b, "SELECT * FROM evb"); n != 1 {
		t.Errorf("the events of the tenant of tb_t = %d, want 1", n)
	}

	key := func(response string) *Idempotency {
		return &Idempotency{Key: "k1", TTL: time.Hour, Hash: sha256.Sum256([]byte("same")), Response: func() ([]byte, error) { return []byte(response), nil }, Replay: func([]byte) error { return errors.New("replayed") }}
	}
	if _, err := executeTx(l, t.Context(), a, []Step{step("INSERT INTO ta (v) VALUES (3)")}, nil, key("a")); err != nil {
		t.Fatalf("the keyed batch of the tenant of ta_t: %v", err)
	}
	if _, err := executeTx(l, t.Context(), b, []Step{step("INSERT INTO tb (v) VALUES (11)")}, nil, key("b")); err != nil {
		t.Fatalf("the keyed batch of the tenant of tb_t with the same key: %v", err)
	}

	if _, err := executeTx(l, t.Context(), a, []Step{step("PURGE TENANT")}, nil, nil); err != nil {
		t.Fatalf("PURGE TENANT of the tenant of ta_t: %v", err)
	}
	all := query(t, l, "CROSS TENANT SELECT tn, v FROM tb ORDER BY v")
	wantRows(t, "the rows of tb after the purge of the tenant of ta_t", all, [][]types.Value{{types.StringValue(id), i64(10)}, {types.StringValue(id), i64(11)}})
	if got := query(t, l, "CROSS TENANT SELECT v FROM ta"); len(got.Rows) != 0 {
		t.Errorf("the rows of ta after the purge = %v, want none", got.Rows)
	}
	if n := eventCount(t, l, a, "SELECT * FROM eva"); n != 0 {
		t.Errorf("the events of the tenant of ta_t after its purge = %d, want 0", n)
	}
	if n := eventCount(t, l, b, "SELECT * FROM evb"); n != 1 {
		t.Errorf("the events of the tenant of tb_t after the purge of the other = %d, want 1", n)
	}
	res, err = executeTx(l, t.Context(), b, []Step{step("INSERT INTO tb (v) VALUES (12) RETURNING k")}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantRows(t, "the counter of tb after the purge of the tenant of ta_t", res[0], [][]types.Value{{i64(3)}})
	if _, err := executeTx(l, t.Context(), b, []Step{step("INSERT INTO tb (v) VALUES (13)")}, nil, key("b")); err == nil || err.Error() != "replayed" {
		t.Errorf("the batch of the tenant of tb_t with the key that it recorded = %v, want the replay of its record", err)
	}
}

// A statement of the class of the tenant operations, PURGE TENANT, goes in
// ExecuteTx or Transaction with a tenant, outside a read-only transaction,
// and takes no EXPLAIN.
func TestPurgeTenantNeedsAWriteTransactionWithATenant(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	modeTables(t, l)
	a, _ := twoTypeTenants(t, l, "x")
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("PURGE TENANT")}, nil, nil)
	wantReason(t, "PURGE TENANT without a tenant", err, reasons.InvalidRequest)
	_, err = executeTx(l, t.Context(), a, []Step{step("EXPLAIN PURGE TENANT")}, nil, nil)
	wantReason(t, "EXPLAIN PURGE TENANT", err, reasons.InvalidRequest)
	_, _, err = l.ExecuteBatch(t.Context(), Batch{Tenant: a, Steps: []Step{step("PURGE TENANT")}, ReadOnly: true, Auth: DataBatch(internalcap.MintLoopbackDataTx())})
	wantReason(t, "PURGE TENANT in a read-only transaction", err, reasons.InvalidRequest)
	err = l.Query(t.Context(), a, "PURGE TENANT", nil, &queryRows{})
	wantReason(t, "PURGE TENANT with Query", err, reasons.InvalidRequest)
	if _, err = executeTx(l, t.Context(), a, []Step{step("PURGE TENANT FORCE")}, nil, nil); err != nil {
		t.Fatalf("PURGE TENANT FORCE: %v", err)
	}
}

// A request with a tenant reads and writes its TENANT KEY tables and reads
// the SHARED tables, a request without a tenant the GLOBAL and SHARED
// tables and the events with no tenant, and a CROSS TENANT query the rows
// and the events of every tenant and the SHARED tables.
func TestTheModeOfAQueryDecidesWhatItReads(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	modeTables(t, l)
	batch(t, l, step("INSERT INTO s (k, v) VALUES (1, 100)"), step("INSERT INTO g (k) VALUES (1)"), step("EMIT INTO ev (type, payload) VALUES ('none', X'00')"))
	a, b := twoTypeTenants(t, l, "x")
	for _, tn := range []tenant.Key{a, b} {
		table := map[tenant.Key]string{a: "ta", b: "tb"}[tn]
		if _, err := executeTx(l, t.Context(), tn, []Step{step("INSERT INTO " + table + " (v) VALUES (1)"), step("EMIT INTO ev" + table[1:] + " (type, payload) VALUES ('tenant', X'00')")}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	wantRows(t, "a SHARED table with a tenant", query1(t, l, a, "SELECT v FROM s"), [][]types.Value{{i64(100)}})
	wantRows(t, "a SHARED table without a tenant", query(t, l, "SELECT v FROM s"), [][]types.Value{{i64(100)}})
	wantRows(t, "the events without a tenant", query(t, l, "SELECT type FROM ev"), [][]types.Value{{types.StringValue("none")}})
	wantRows(t, "the events of every tenant", query(t, l, "CROSS TENANT SELECT type FROM eva"), [][]types.Value{{types.StringValue("tenant")}})
	wantRows(t, "the rows of every tenant with a SHARED table", query(t, l, "CROSS TENANT SELECT a.v, (SELECT s.v FROM s WHERE s.k = a.v) FROM ta AS a"), [][]types.Value{{i64(1), i64(100)}})
	for sql, tn := range map[string]tenant.Key{
		"SELECT * FROM tb":              a,
		"SELECT * FROM g":               a,
		"CROSS TENANT SELECT * FROM ta": a,
		"SELECT * FROM ta":              {},
		"SELECT * FROM ev":              a,
		"SELECT * FROM evb":             a,
		"SELECT * FROM eva":             {},
		"CROSS TENANT SELECT * FROM ev": {},
	} {
		err := l.Query(t.Context(), tn, sql, nil, &queryRows{})
		wantReason(t, fmt.Sprintf("Query %q with the tenant %+v", sql, tn), err, reasons.InvalidRequest)
	}
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("CROSS TENANT SELECT * FROM ta")}, nil, nil)
	wantReason(t, "a CROSS TENANT query in ExecuteTx", err, reasons.InvalidRequest)
	_, _, err = l.ExecuteBatch(t.Context(), Batch{Steps: []Step{step("CROSS TENANT SELECT * FROM ta")}, ReadOnly: true, Auth: DataBatch(internalcap.MintLoopbackDataTx())})
	wantReason(t, "a CROSS TENANT query in a read-only transaction", err, reasons.InvalidRequest)
	_, err = l.QueryPage(t.Context(), tenant.Key{}, "CROSS TENANT SELECT * FROM ta ORDER BY k", nil, 1, "", &queryRows{})
	wantReason(t, "a paginated CROSS TENANT query", err, reasons.InvalidRequest)
}

// query1 runs the query sql with the tenant tn, and fails the test on an
// error.
func query1(t *testing.T, l *Processor, tn tenant.Key, sql string) exec.Result {
	t.Helper()
	res := &queryRows{}
	if err := l.Query(t.Context(), tn, sql, nil, res); err != nil {
		t.Fatalf("Query %q: %v", sql, err)
	}
	return res.Result
}
