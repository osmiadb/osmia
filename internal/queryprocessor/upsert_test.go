package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The row that an INSERT ... ON CONFLICT would insert meets every rule of a
// row that it inserts, also when it conflicts with a row: NOT NULL and the
// CHECK constraints. So whether the statement fails does not depend on
// whether the table has the row.
func TestTheRowThatAnUpsertWouldInsertMeetsTheRulesOfTheTable(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step("CREATE TABLE items (id INT64, name STRING, qty INT64, PRIMARY KEY (id), CONSTRAINT qty_min CHECK (qty >= 0))"))
	batch(t, l, step("INSERT INTO items (id, name, qty) VALUES (1, 'a', 1)"))
	for _, c := range []struct {
		sql  string
		want reasons.Error
	}{
		{"INSERT INTO items (id, name, qty) VALUES (1, 'a', -1) ON CONFLICT (id) DO NOTHING", reasons.CheckViolation},
		{"INSERT INTO items (id, name, qty) VALUES (1, 'a', -1) ON CONFLICT (id) DO UPDATE SET qty = 2", reasons.CheckViolation},
		{"INSERT INTO items (id, qty) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET qty = items.qty + excluded.qty", reasons.NotNullViolation},
	} {
		_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step(c.sql)}, nil, nil)
		wantReason(t, c.sql, err, c.want)
	}
	wantRows(t, "the rows after the failures", query(t, l, "SELECT * FROM items"), [][]types.Value{{i64(1), str("a"), i64(1)}})
}

// In a table with TENANT KEY, ON CONFLICT names the columns of a key without
// the tenant column, and also with it: each key holds in each tenant, so
// the tenant column changes nothing. A table whose primary key is its
// tenant column, one row for each tenant, names that column.
func TestAnUpsertCanNameTheTenantColumn(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE settings (id tk_string, plan STRING, PRIMARY KEY (id)) TENANT KEY (id)"),
		step("CREATE TABLE counters (tenant_id tk_string, name STRING, value INT64, PRIMARY KEY (tenant_id, name)) TENANT KEY (tenant_id)"),
	)
	tn, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	for _, plan := range []string{"free", "pro"} {
		steps := []Step{
			step("INSERT INTO settings (plan) VALUES ($p1) ON CONFLICT (id) DO UPDATE SET plan = excluded.plan", str(plan)),
			step("INSERT INTO counters (name, value) VALUES ('a', 1) ON CONFLICT (name) DO UPDATE SET value = counters.value + 1"),
			step("INSERT INTO counters (name, value) VALUES ('b', 1) ON CONFLICT (tenant_id, name) DO UPDATE SET value = counters.value + 1"),
		}
		if _, err := executeTx(l, t.Context(), tn, steps, nil, nil); err != nil {
			t.Fatalf("the upserts with the plan %s: %v", plan, err)
		}
	}
	wantRows(t, "settings", query(t, l, "CROSS TENANT SELECT plan FROM settings"), [][]types.Value{{str("pro")}})
	wantRows(t, "counters", query(t, l, "CROSS TENANT SELECT name, value FROM counters ORDER BY name"), [][]types.Value{{str("a"), i64(2)}, {str("b"), i64(2)}})
}

// The row that an INSERT ... ON CONFLICT would insert takes the next number
// of an AUTO_INCREMENT column, as the row of an INSERT does, also when it
// conflicts. last_insert_value() gives the last row that the statement
// inserted, and not a row that DO UPDATE changed. A value that DO UPDATE
// writes to an AUTO_INCREMENT column raises its counter, as the value of
// UPDATE does.
func TestAnUpsertNumbersTheRowsThatItInserts(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step("CREATE TABLE users (id INT64 AUTO_INCREMENT, email STRING, PRIMARY KEY (id), UNIQUE (email))"))
	const upsert = "INSERT INTO users (email) VALUES ($p1) ON CONFLICT (email) DO UPDATE SET email = excluded.email RETURNING id, last_insert_value(users.id)"
	res := batch(t, l,
		step(upsert, str("a")),
		step(upsert, str("a")),
		step("INSERT INTO users (email) VALUES ('b'), ('a') ON CONFLICT (email) DO UPDATE SET email = excluded.email"),
		step("SELECT last_insert_value(users.id)"),
	)
	wantRows(t, "the upsert that inserts", res[0], [][]types.Value{{i64(1), i64(1)}})
	wantRows(t, "the upsert that changes the row", res[1], [][]types.Value{{i64(1), i64(1)}})
	wantRows(t, "last_insert_value() after rows that the statement inserted and changed", res[3], [][]types.Value{{i64(3)}})

	batch(t, l, step("CREATE TABLE seqs (k STRING, n INT64 AUTO_INCREMENT, PRIMARY KEY (k))"))
	res = batch(t, l,
		step("INSERT INTO seqs (k) VALUES ('a')"),
		step("INSERT INTO seqs (k) VALUES ('a') ON CONFLICT (k) DO UPDATE SET n = 100"),
		step("INSERT INTO seqs (k) VALUES ('c') RETURNING n"),
	)
	wantRows(t, "an INSERT after DO UPDATE SET n = 100", res[2], [][]types.Value{{i64(101)}})
	wantRows(t, "the rows", query(t, l, "SELECT k FROM seqs WHERE n = 100"), [][]types.Value{{str("a")}})
}

// An INSERT ... ON CONFLICT DO UPDATE keeps the key of each row that it
// inserted or changed in the working memory of the statement up to its
// end, to fail a row that conflicts with one of them. DO NOTHING keeps
// none, and the rows of its query count only while it decides them.
func TestAnUpsertCountsTheKeysOfItsRows(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE kv (k STRING, v INT64, PRIMARY KEY (k))"))
	batch(t, l, step("INSERT INTO kv (k, v) VALUES ('a', 1)"))
	def := tableOf(t, l, "kv")
	var keys int64
	for _, k := range []string{"a", "bb"} {
		key, err := access.Table{TableRef: catalog.TableRef{Def: def}}.RowKey([]types.Value{str(k)})
		if err != nil {
			t.Fatal(err)
		}
		keys += int64(len(key))
	}
	tx := begin(t, l)
	for i, c := range []struct {
		sql  string
		want int64
	}{
		{"INSERT INTO kv (k, v) VALUES ('a', 2), ('bb', 3) ON CONFLICT (k) DO UPDATE SET v = excluded.v", keys},
		{"INSERT INTO kv (k, v) SELECT k, v FROM kv ON CONFLICT (k) DO NOTHING", 0},
	} {
		parsed, err := parse(c.sql, statements.RpcExecuteTx, tenant.Key{}, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		st, err := tx.BeginStatement(i)
		if err != nil {
			t.Fatal(err)
		}
		pr, err := (&planCache{}).prepare(tx, parsed, nil, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil)
		p := pr.plan
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if _, err := exec.Execute(tx, st, p, nil, nil, new(exec.LastInserts)); err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if st.Memory() != c.want {
			t.Errorf("the account of %s counts %d bytes, want %d", c.sql, st.Memory(), c.want)
		}
	}
}

// A path in DO UPDATE follows a link of the row of the table, and a link of
// the row that the statement would insert, as excluded. In a statement
// without a tenant ID, each reads the target in the tenant of its row.
func TestAnUpsertFollowsTheLinksOfBothRows(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE shelves (tenant_id tk_string, id INT64, name STRING, PRIMARY KEY (id)) TENANT KEY (tenant_id)"),
		step("CREATE TABLE stock (tenant_id tk_string, id INT64, shelf_id INT64, label Nullable(STRING), PRIMARY KEY (id), LINK shelf (shelf_id) TO shelves) TENANT KEY (tenant_id)"),
	)
	for _, name := range []string{"a", "b"} {
		tn, err := tkString(l, name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := executeTx(l, t.Context(), tn, []Step{
			step("INSERT INTO shelves (id, name) VALUES (1, $p1), (2, $p2)", str(name+"1"), str(name+"2")),
			step("INSERT INTO stock (id, shelf_id, label) VALUES (1, 1, NULL)"),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		res, err := executeTx(l, t.Context(), tn, []Step{
			step("INSERT INTO stock (id, shelf_id, label) VALUES (1, 2, NULL) ON CONFLICT (id) DO UPDATE SET label = stock.shelf.name || '>' || excluded.shelf.name, shelf_id = excluded.shelf_id RETURNING tenant_id, label, shelf.name"),
		}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		wantRows(t, "RETURNING "+name, res[0], [][]types.Value{{str(name), str(name + "1>" + name + "2"), str(name + "2")}})
	}
}
