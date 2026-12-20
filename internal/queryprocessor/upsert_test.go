package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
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

func execInTx(t *testing.T, l *Processor, tx *txn.Tx, seq int, sql string, params ParamMap) (exec.Result, int64, error) {
	t.Helper()
	parsed, err := parse(sql, statements.RpcExecuteTx, tx.Tenant(), nil, false)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	st, err := tx.BeginStatement(seq)
	if err != nil {
		t.Fatalf("BeginStatement %q: %v", sql, err)
	}
	pr, err := (&planCache{}).prepare(tx, parsed, params, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil)
	if err != nil {
		t.Fatalf("prepare %q: %v", sql, err)
	}
	res, err := exec.Execute(tx, st, pr.plan, pr.values, l.lead, new(exec.LastInserts))
	return res, st.Memory(), err
}

func checkCounts(t *testing.T, what string, got exec.Result, wantMatched, wantChanged opt.Val[uint64], legacy uint64) {
	t.Helper()
	if got.MatchedCount != wantMatched || got.ChangedCount != wantChanged || got.Count != legacy {
		t.Errorf("%s: counts = (matched=%v changed=%v count=%d), want (matched=%v changed=%v count=%d)",
			what, got.MatchedCount, got.ChangedCount, got.Count,
			wantMatched, wantChanged, legacy)
	}
}

func TestNoOpUpdateAndUpsertElideWritesAndKeepTwoAxisCounts(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l,
		step("CREATE TABLE docs (id INT64, v INT64, j JSON, s Struct(a INT64), PRIMARY KEY (id))"),
		step("CREATE TABLE seqs (k STRING, n INT64 AUTO_INCREMENT, PRIMARY KEY (k))"),
	)
	batch(t, l,
		step(`INSERT INTO docs (id, v, j, s) VALUES (1, 10, JSON '{"b":2,"a":1}', STRUCT(1)), (2, 20, JSON '{"a":1}', STRUCT(2)), (3, 30, JSON '{"a":1}', STRUCT(3))`),
		step("INSERT INTO seqs (k, n) VALUES ('a', 10)"),
	)

	// No-op UPDATE emits zero writes, charges 0 bytes of WritesMax, and skips statement memory without RETURNING.
	tx := begin(t, l)
	res, mem, err := execInTx(t, l, tx, 0, `UPDATE docs SET j = JSON '{"a": 1, "b": 2}' WHERE id = 1`, nil)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "no-op UPDATE JSON key reorder", res, opt.Some[uint64](1), opt.Some[uint64](0), 1)
	if !tx.WroteNothing() || len(tx.Writes()) != 0 || tx.Account().Writes() != 0 || mem != 0 {
		t.Errorf("no-op UPDATE wrote=%v muts=%d writeBytes=%d mem=%d, want nothing and 0", !tx.WroteNothing(), len(tx.Writes()), tx.Account().Writes(), mem)
	}

	// JSON number lexeme difference (1 vs 1.0) counts as a real stored change.
	tx = begin(t, l)
	res, _, err = execInTx(t, l, tx, 0, `UPDATE docs SET j = JSON '{"a": 1.0}' WHERE id = 2`, nil)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "UPDATE JSON 1 -> 1.0", res, opt.Some[uint64](1), opt.Some[uint64](1), 1)
	if tx.WroteNothing() || len(tx.Writes()) != 1 || tx.Account().Writes() == 0 {
		t.Errorf("JSON 1 -> 1.0 UPDATE wrote=%v muts=%d writeBytes=%d, want 1 TablePut", !tx.WroteNothing(), len(tx.Writes()), tx.Account().Writes())
	}

	// Mixed changed/unchanged UPDATE ... ORDER BY ... RETURNING preserves order and returns old/next rows.
	tx = begin(t, l)
	res, _, err = execInTx(t, l, tx, 0, `UPDATE docs SET v = CASE WHEN id = 2 THEN 25 ELSE v END ORDER BY id DESC RETURNING id, v`, nil)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "mixed UPDATE ORDER BY RETURNING", res, opt.Some[uint64](3), opt.Some[uint64](1), 3)
	wantRows(t, "mixed UPDATE RETURNING", res, [][]types.Value{{i64(3), i64(30)}, {i64(2), i64(25)}, {i64(1), i64(10)}})
	if len(tx.Writes()) != 1 {
		t.Errorf("mixed UPDATE emitted %d mutations, want 1", len(tx.Writes()))
	}

	// All-OPTIONAL omitted UPDATE sets both axes with changed=0 and zero writes.
	tx = begin(t, l)
	omitted := ParamMap{"p1": {State: bind.ParamOmitted}}
	resOpt, _, err := execInTx(t, l, tx, 0, "UPDATE docs SET OPTIONAL v = $p1 WHERE id = 1 RETURNING id, v", omitted)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "all-optional omitted UPDATE", resOpt, opt.Some[uint64](1), opt.Some[uint64](0), 1)
	if !tx.WroteNothing() || len(tx.Writes()) != 0 {
		t.Errorf("all-optional omitted UPDATE wrote=%v muts=%d, want none", !tx.WroteNothing(), len(tx.Writes()))
	}
	wantRows(t, "all-optional omitted RETURNING", resOpt, [][]types.Value{{i64(1), i64(10)}})

	tx = begin(t, l)
	resOptZero, _, err := execInTx(t, l, tx, 0, "UPDATE docs SET OPTIONAL v = $p1 WHERE id = 999", omitted)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "all-optional omitted UPDATE zero-row", resOptZero, opt.Some[uint64](0), opt.Some[uint64](0), 0)

	// Unchanged UPDATE and DO UPDATE on an AUTO_INCREMENT column skip RaiseCounter;
	// tx.WroteNothing covers both row writes and counter raises (counterOrder).
	tx = begin(t, l)
	res, _, err = execInTx(t, l, tx, 0, "UPDATE seqs SET n = 10 WHERE k = 'a'", nil)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "no-op AUTO_INCREMENT UPDATE", res, opt.Some[uint64](1), opt.Some[uint64](0), 1)
	if !tx.WroteNothing() {
		t.Errorf("no-op AUTO_INCREMENT UPDATE wrote=true (muts=%d writeBytes=%d), want no writes or counter raises", len(tx.Writes()), tx.Account().Writes())
	}

	tx = begin(t, l)
	res, _, err = execInTx(t, l, tx, 0, "INSERT INTO seqs (k, n) VALUES ('a', 0) ON CONFLICT (k) DO UPDATE SET n = 10", nil)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "no-op AUTO_INCREMENT DO UPDATE", res, opt.Some[uint64](1), opt.Some[uint64](0), 1)
	if !tx.WroteNothing() {
		t.Errorf("no-op AUTO_INCREMENT DO UPDATE wrote=true (muts=%d writeBytes=%d), want no writes or counter raises", len(tx.Writes()), tx.Account().Writes())
	}

	// DO UPDATE mixes insert (changed=1), unchanged update (matched=1), WHERE-skip (0/0), and changed update (1/1).
	tx = begin(t, l)
	res, _, err = execInTx(t, l, tx, 0,
		"INSERT INTO docs (id, v, j, s) VALUES "+
			"(1, 99, JSON '{\"a\":1}', STRUCT(1)), "+
			"(2, 20, JSON '{\"a\":1}', STRUCT(2)), "+
			"(3, 35, JSON '{\"a\":1}', STRUCT(3)), "+
			"(4, 40, JSON '{\"a\":1}', STRUCT(4)) "+
			"ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE excluded.v <> 99 RETURNING id, v",
		nil)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "mixed DO UPDATE", res, opt.Some[uint64](2), opt.Some[uint64](2), 3)
	wantRows(t, "mixed DO UPDATE RETURNING", res, [][]types.Value{{i64(2), i64(20)}, {i64(3), i64(35)}, {i64(4), i64(40)}})
	if len(tx.Writes()) != 3 {
		t.Errorf("mixed DO UPDATE emitted %d mutations, want 3 (table_row for id 3, table_row + row_id_map for id 4)", len(tx.Writes()))
	}

	// Duplicate target after an unchanged DO UPDATE row fails strict mode (INVALID_REQUEST) and skips with UNIQUE_VIOLATION before WHERE.
	tx = begin(t, l)
	_, _, err = execInTx(t, l, tx, 0,
		"INSERT INTO docs (id, v, j, s) VALUES (1, 10, JSON '{\"a\":1}', STRUCT(1)), (1, 99, JSON '{\"a\":1}', STRUCT(1)) "+
			"ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE excluded.v <> 99",
		nil)
	wantReason(t, "duplicate after unchanged DO UPDATE strict", err, reasons.InvalidRequest)

	tx = begin(t, l)
	res, _, err = execInTx(t, l, tx, 0,
		"INSERT INTO docs (id, v, j, s) VALUES (1, 10, JSON '{\"a\":1}', STRUCT(1)), (1, 99, JSON '{\"a\":1}', STRUCT(1)) "+
			"ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE excluded.v <> 99 ON ROW ERROR SKIP RETURNING id",
		nil)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "duplicate after unchanged DO UPDATE SKIP", res, opt.Some[uint64](1), opt.Some[uint64](0), 1)
	if len(res.RowErrors) != 1 || res.RowErrors[0].RowIndex != 1 || res.RowErrors[0].Reason != reasons.UniqueViolation {
		t.Errorf("RowErrors = %+v, want row 1 UNIQUE_VIOLATION", res.RowErrors)
	}
	if !tx.WroteNothing() || len(tx.Writes()) != 0 {
		t.Errorf("unchanged DO UPDATE SKIP wrote=%v muts=%d, want none", !tx.WroteNothing(), len(tx.Writes()))
	}

	// All-OPTIONAL omitted DO UPDATE reports matched=1, changed=0 (and 0/0 when WHERE skips),
	// writes nothing, and still records u.keys.
	tx = begin(t, l)
	resOptUp, _, err := execInTx(t, l, tx, 0, "INSERT INTO docs (id, v, j, s) VALUES (1, 10, JSON '{\"a\":1}', STRUCT(1)) ON CONFLICT (id) DO UPDATE SET OPTIONAL v = $p1", omitted)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "all-optional omitted DO UPDATE", resOptUp, opt.Some[uint64](1), opt.Some[uint64](0), 1)
	if !tx.WroteNothing() || len(tx.Writes()) != 0 {
		t.Errorf("all-optional omitted DO UPDATE wrote=%v muts=%d, want none", !tx.WroteNothing(), len(tx.Writes()))
	}

	tx = begin(t, l)
	resOptUpZero, _, err := execInTx(t, l, tx, 0, "INSERT INTO docs (id, v, j, s) VALUES (1, 10, JSON '{\"a\":1}', STRUCT(1)) ON CONFLICT (id) DO UPDATE SET OPTIONAL v = $p1 WHERE FALSE", omitted)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "all-optional omitted DO UPDATE WHERE false", resOptUpZero, opt.Some[uint64](0), opt.Some[uint64](0), 0)

	tx = begin(t, l)
	_, _, err = execInTx(t, l, tx, 0, "INSERT INTO docs (id, v, j, s) VALUES (1, 10, JSON '{\"a\":1}', STRUCT(1)), (1, 20, JSON '{\"a\":1}', STRUCT(1)) ON CONFLICT (id) DO UPDATE SET OPTIONAL v = $p1", omitted)
	wantReason(t, "duplicate after all-optional omitted DO UPDATE", err, reasons.InvalidRequest)

	// Candidate row numbering still advances on conflict even when DO UPDATE is unchanged.
	batch(t, l, step("CREATE TABLE ai_gap (id INT64 AUTO_INCREMENT, k STRING, v INT64, PRIMARY KEY (id), UNIQUE (k))"))
	batch(t, l, step("INSERT INTO ai_gap (k, v) VALUES ('x', 1)"))
	resAI := batch(t, l,
		step("INSERT INTO ai_gap (k, v) VALUES ('x', 1) ON CONFLICT (k) DO UPDATE SET v = excluded.v"),
		step("INSERT INTO ai_gap (k, v) VALUES ('y', 2) RETURNING id"),
	)
	checkCounts(t, "no-op DO UPDATE with AUTO_INCREMENT candidate", resAI[0], opt.Some[uint64](1), opt.Some[uint64](0), 1)
	wantRows(t, "AUTO_INCREMENT gap preserved", resAI[1], [][]types.Value{{i64(3)}})
}

func TestNoOpUpdateIgnoresDroppedColumnAndStructFieldResidualBytes(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l,
		step("CREATE TABLE evolved (id INT64, keep INT64, old_col STRING, st Struct(a INT64, b STRING), PRIMARY KEY (id))"),
	)
	batch(t, l,
		step("INSERT INTO evolved (id, keep, old_col, st) VALUES (1, 10, 'residual', STRUCT(7, 'dropme'))"),
	)
	batch(t, l,
		step("ALTER TABLE evolved DROP COLUMN old_col"),
		step("ALTER TABLE evolved ALTER COLUMN st DROP FIELD b"),
	)
	tx := begin(t, l)
	res, _, err := execInTx(t, l, tx, 0, "UPDATE evolved SET keep = 10, st = STRUCT(7) WHERE id = 1", nil)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "no-op UPDATE after DROP COLUMN and DROP FIELD", res, opt.Some[uint64](1), opt.Some[uint64](0), 1)
	if !tx.WroteNothing() || len(tx.Writes()) != 0 || tx.Account().Writes() != 0 {
		t.Errorf("UPDATE with residual dropped bytes wrote=%v muts=%d writeBytes=%d, want none", !tx.WroteNothing(), len(tx.Writes()), tx.Account().Writes())
	}
}

func TestNoOpUpdateBidirectionalOCC(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l,
		step("CREATE TABLE occ_a (id INT64, v INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE occ_b (id INT64, PRIMARY KEY (id))"),
	)
	batch(t, l,
		step("INSERT INTO occ_a (id, v) VALUES (1, 10)"),
	)

	// Direction 1: a concurrent reader survives a committed no-op UPDATE without retry.
	runs := 0
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("SELECT v FROM occ_a WHERE id = 1"), step("INSERT INTO occ_b (id) VALUES (1)")}, func([]exec.Result) error {
		runs++
		batch(t, l, step("UPDATE occ_a SET v = 10 WHERE id = 1"))
		return nil
	}, nil); err != nil || runs != 1 {
		t.Fatalf("reader across no-op UPDATE = %v (runs=%d), want nil and 1 run", err, runs)
	}

	// Direction 2a: a no-op UPDATE transaction that also writes detects a concurrent writer on its read range.
	runs = 0
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("UPDATE occ_a SET v = 10 WHERE id = 1"), step("INSERT INTO occ_b (id) VALUES (2)")}, func([]exec.Result) error {
		runs++
		if runs == 1 {
			batch(t, l, step("UPDATE occ_a SET v = 20 WHERE id = 1"))
		}
		return nil
	}, nil); err != nil || runs != 2 {
		t.Fatalf("no-op UPDATE tx across concurrent writer = %v (runs=%d), want retry after TX_CONFLICT (runs=2)", err, runs)
	}

	// Direction 2b: a no-op UPDATE transaction that also writes detects concurrent ALTER TABLE ... DROP COLUMN.
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("UPDATE occ_a SET v = 20 WHERE id = 1"), step("INSERT INTO occ_b (id) VALUES (3)")}, func([]exec.Result) error {
		batch(t, l, step("ALTER TABLE occ_a DROP COLUMN v"))
		return nil
	}, nil)
	wantReason(t, "no-op UPDATE tx detects concurrent DROP COLUMN", err, reasons.ObjectNotFound)
}

func TestTwoAxisCountsAcrossStatementKindsAndZeroRowEarlyReturns(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l,
		step("CREATE TABLE items (id INT64, v INT64, PRIMARY KEY (id))"),
		step("CREATE STREAM events (id INT64)"),
		step("CREATE CONSUMER cg ON events"),
		step("CREATE SCHEDULE job WITH (cron = '0 * * * *')"),
	)
	tx := begin(t, l)
	for i, c := range []struct {
		name    string
		sql     string
		matched opt.Val[uint64]
		changed opt.Val[uint64]
		legacy  uint64
	}{
		{"plain INSERT", "INSERT INTO items (id, v) VALUES (1, 10)", opt.None[uint64](), opt.Some[uint64](1), 1},
		{"SELECT", "SELECT id FROM items", opt.Some[uint64](1), opt.None[uint64](), 1},
		{"EXPLAIN", "EXPLAIN SELECT id FROM items", opt.Some[uint64](1), opt.None[uint64](), 1},
		{"DO NOTHING conflict", "INSERT INTO items (id, v) VALUES (1, 20) ON CONFLICT (id) DO NOTHING", opt.None[uint64](), opt.Some[uint64](0), 0},
		{"DO NOTHING insert", "INSERT INTO items (id, v) VALUES (2, 20) ON CONFLICT (id) DO NOTHING", opt.None[uint64](), opt.Some[uint64](1), 1},
		{"DELETE", "DELETE FROM items WHERE id = 2", opt.Some[uint64](1), opt.Some[uint64](1), 1},
		{"EMIT", "EMIT INTO events (id) VALUES (1)", opt.None[uint64](), opt.Some[uint64](1), 1},
		{"INSERT dead_letters", "INSERT INTO dead_letters(cg) (id) VALUES (2)", opt.None[uint64](), opt.Some[uint64](1), 1},
		{"TRIGGER SCHEDULE", "TRIGGER SCHEDULE job", opt.None[uint64](), opt.Some[uint64](1), 1},
		{"CANCEL NAMED zero-row", "CANCEL ON events NAMED 'missing'", opt.Some[uint64](0), opt.Some[uint64](0), 0},
		{"REDRIVE zero-row", "REDRIVE FROM dead_letters(cg) LIMIT 0", opt.Some[uint64](0), opt.Some[uint64](0), 0},
		{"DELETE dead_letters zero-row", "DELETE FROM dead_letters(cg) LIMIT 0", opt.Some[uint64](0), opt.Some[uint64](0), 0},
	} {
		res, _, err := execInTx(t, l, tx, i, c.sql, nil)
		if err != nil {
			t.Fatalf("%s (%q): %v", c.name, c.sql, err)
		}
		checkCounts(t, c.name, res, c.matched, c.changed, c.legacy)
	}
}
