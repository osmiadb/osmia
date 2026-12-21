package queryprocessor

import (
	"context"
	"slices"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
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
// conflicts. A value that DO UPDATE writes to an AUTO_INCREMENT column raises
// its counter, as the value of UPDATE does.
func TestAnUpsertNumbersTheRowsThatItInserts(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step("CREATE TABLE users (id INT64 AUTO_INCREMENT, email STRING, PRIMARY KEY (id), UNIQUE (email))"))
	const upsert = "INSERT INTO users (email) VALUES ($p1) ON CONFLICT (email) DO UPDATE SET email = excluded.email RETURNING id"
	res := batch(t, l,
		step(upsert, str("a")),
		step(upsert, str("a")),
		step("INSERT INTO users (email) VALUES ('b'), ('a') ON CONFLICT (email) DO UPDATE SET email = excluded.email RETURNING id"),
	)
	wantRows(t, "the upsert that inserts", res[0], [][]types.Value{{i64(1)}})
	wantRows(t, "the upsert that changes the row", res[1], [][]types.Value{{i64(1)}})
	wantRows(t, "the upsert with a new row and a conflicting row", res[2], [][]types.Value{{i64(3)}, {i64(1)}})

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
		key, err := codec.Table{TableRef: catalog.TableRef{Def: def}}.RowKey([]types.Value{str(k)})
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
		pr, err := (&plancache.Cache{}).Prepare(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil, boundParamValues(nil))
		p := pr.Plan
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if _, err := exec.Execute(tx, st, p, nil, nil); err != nil {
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
	pr, err := (&plancache.Cache{}).Prepare(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil, boundParamValues(params))
	if err != nil {
		t.Fatalf("prepare %q: %v", sql, err)
	}
	res, err := exec.Execute(tx, st, pr.Plan, pr.Values, l.lead)
	return res, st.Memory(), err
}

func checkCounts(t *testing.T, what string, got exec.Result, wantMatched, wantChanged opt.Val[uint64]) {
	t.Helper()
	if got.MatchedCount != wantMatched || got.ChangedCount != wantChanged {
		t.Errorf("%s: counts = (matched=%v changed=%v), want (matched=%v changed=%v)",
			what, got.MatchedCount, got.ChangedCount,
			wantMatched, wantChanged)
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
	checkCounts(t, "no-op UPDATE JSON key reorder", res, opt.Some[uint64](1), opt.Some[uint64](0))
	if !tx.WroteNothing() || len(tx.Writes()) != 0 || tx.Account().Writes() != 0 || mem != 0 {
		t.Errorf("no-op UPDATE wrote=%v muts=%d writeBytes=%d mem=%d, want nothing and 0", !tx.WroteNothing(), len(tx.Writes()), tx.Account().Writes(), mem)
	}

	// JSON number lexeme difference (1 vs 1.0) counts as a real stored change.
	tx = begin(t, l)
	res, _, err = execInTx(t, l, tx, 0, `UPDATE docs SET j = JSON '{"a": 1.0}' WHERE id = 2`, nil)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "UPDATE JSON 1 -> 1.0", res, opt.Some[uint64](1), opt.Some[uint64](1))
	if tx.WroteNothing() || len(tx.Writes()) != 1 || tx.Account().Writes() == 0 {
		t.Errorf("JSON 1 -> 1.0 UPDATE wrote=%v muts=%d writeBytes=%d, want 1 TablePut", !tx.WroteNothing(), len(tx.Writes()), tx.Account().Writes())
	}

	// Mixed changed/unchanged UPDATE ... ORDER BY ... RETURNING preserves order and returns old/next rows.
	tx = begin(t, l)
	res, _, err = execInTx(t, l, tx, 0, `UPDATE docs SET v = CASE WHEN id = 2 THEN 25 ELSE v END ORDER BY id DESC RETURNING id, v`, nil)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "mixed UPDATE ORDER BY RETURNING", res, opt.Some[uint64](3), opt.Some[uint64](1))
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
	checkCounts(t, "all-optional omitted UPDATE", resOpt, opt.Some[uint64](1), opt.Some[uint64](0))
	if !tx.WroteNothing() || len(tx.Writes()) != 0 {
		t.Errorf("all-optional omitted UPDATE wrote=%v muts=%d, want none", !tx.WroteNothing(), len(tx.Writes()))
	}
	wantRows(t, "all-optional omitted RETURNING", resOpt, [][]types.Value{{i64(1), i64(10)}})

	tx = begin(t, l)
	resOptZero, _, err := execInTx(t, l, tx, 0, "UPDATE docs SET OPTIONAL v = $p1 WHERE id = 999", omitted)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "all-optional omitted UPDATE zero-row", resOptZero, opt.Some[uint64](0), opt.Some[uint64](0))

	// Unchanged UPDATE and DO UPDATE on an AUTO_INCREMENT column skip RaiseOnCommit;
	// tx.WroteNothing covers both row writes and counter raises (counterOrder).
	tx = begin(t, l)
	res, _, err = execInTx(t, l, tx, 0, "UPDATE seqs SET n = 10 WHERE k = 'a'", nil)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "no-op AUTO_INCREMENT UPDATE", res, opt.Some[uint64](1), opt.Some[uint64](0))
	if !tx.WroteNothing() {
		t.Errorf("no-op AUTO_INCREMENT UPDATE wrote=true (muts=%d writeBytes=%d), want no writes or counter raises", len(tx.Writes()), tx.Account().Writes())
	}

	tx = begin(t, l)
	res, _, err = execInTx(t, l, tx, 0, "INSERT INTO seqs (k, n) VALUES ('a', 0) ON CONFLICT (k) DO UPDATE SET n = 10", nil)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "no-op AUTO_INCREMENT DO UPDATE", res, opt.Some[uint64](1), opt.Some[uint64](0))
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
	checkCounts(t, "mixed DO UPDATE", res, opt.Some[uint64](2), opt.Some[uint64](2))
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
	checkCounts(t, "duplicate after unchanged DO UPDATE SKIP", res, opt.Some[uint64](1), opt.Some[uint64](0))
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
	checkCounts(t, "all-optional omitted DO UPDATE", resOptUp, opt.Some[uint64](1), opt.Some[uint64](0))
	if !tx.WroteNothing() || len(tx.Writes()) != 0 {
		t.Errorf("all-optional omitted DO UPDATE wrote=%v muts=%d, want none", !tx.WroteNothing(), len(tx.Writes()))
	}

	tx = begin(t, l)
	resOptUpZero, _, err := execInTx(t, l, tx, 0, "INSERT INTO docs (id, v, j, s) VALUES (1, 10, JSON '{\"a\":1}', STRUCT(1)) ON CONFLICT (id) DO UPDATE SET OPTIONAL v = $p1 WHERE FALSE", omitted)
	if err != nil {
		t.Fatal(err)
	}
	checkCounts(t, "all-optional omitted DO UPDATE WHERE false", resOptUpZero, opt.Some[uint64](0), opt.Some[uint64](0))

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
	checkCounts(t, "no-op DO UPDATE with AUTO_INCREMENT candidate", resAI[0], opt.Some[uint64](1), opt.Some[uint64](0))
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
	checkCounts(t, "no-op UPDATE after DROP COLUMN and DROP FIELD", res, opt.Some[uint64](1), opt.Some[uint64](0))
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
	}{
		{"plain INSERT", "INSERT INTO items (id, v) VALUES (1, 10)", opt.None[uint64](), opt.Some[uint64](1)},
		{"SELECT", "SELECT id FROM items", opt.Some[uint64](1), opt.None[uint64]()},
		{"EXPLAIN", "EXPLAIN SELECT id FROM items", opt.Some[uint64](1), opt.None[uint64]()},
		{"DO NOTHING conflict", "INSERT INTO items (id, v) VALUES (1, 20) ON CONFLICT (id) DO NOTHING", opt.None[uint64](), opt.Some[uint64](0)},
		{"DO NOTHING insert", "INSERT INTO items (id, v) VALUES (2, 20) ON CONFLICT (id) DO NOTHING", opt.None[uint64](), opt.Some[uint64](1)},
		{"DELETE", "DELETE FROM items WHERE id = 2", opt.Some[uint64](1), opt.Some[uint64](1)},
		{"EMIT", "EMIT INTO events (id) VALUES (1)", opt.None[uint64](), opt.Some[uint64](1)},
		{"INSERT dead_letters", "INSERT INTO dead_letters(cg) (id) VALUES (2)", opt.None[uint64](), opt.Some[uint64](1)},
		{"TRIGGER SCHEDULE", "TRIGGER SCHEDULE job", opt.None[uint64](), opt.Some[uint64](1)},
		{"CANCEL NAMED zero-row", "CANCEL ON events NAMED 'missing'", opt.Some[uint64](0), opt.Some[uint64](0)},
		{"REDRIVE zero-row", "REDRIVE FROM dead_letters(cg) LIMIT 0", opt.Some[uint64](0), opt.Some[uint64](0)},
		{"DELETE dead_letters zero-row", "DELETE FROM dead_letters(cg) LIMIT 0", opt.Some[uint64](0), opt.Some[uint64](0)},
	} {
		res, _, err := execInTx(t, l, tx, i, c.sql, nil)
		if err != nil {
			t.Fatalf("%s (%q): %v", c.name, c.sql, err)
		}
		checkCounts(t, c.name, res, c.matched, c.changed)
	}
}

type spyIDsLeader struct {
	exec.Leader
	v7 []uuid.UUID
	v4 []uuid.UUID
}

func (s *spyIDsLeader) NewV7() uuid.UUID {
	u := s.Leader.NewV7()
	s.v7 = append(s.v7, u)
	return u
}

func (s *spyIDsLeader) NewV4() uuid.UUID {
	u := s.Leader.NewV4()
	s.v4 = append(s.v4, u)
	return u
}

type hookTakeAdjudicator struct {
	NumberAllocator
	batchCalls int
	hookBatch  func(call int, ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter)
}

func (h *hookTakeAdjudicator) TakeNumbersIfMatch(ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) (commitrequest.CounterTakeOutcome, error) {
	if len(takes) > 0 {
		if kind, ok := keys.KindOf(takes[0].Mark.Key); ok && kind == keys.AutoIncrement {
			h.batchCalls++
			if h.hookBatch != nil {
				h.hookBatch(h.batchCalls, ctx, takes, snapshot, read)
			}
		}
	}
	return h.NumberAllocator.TakeNumbersIfMatch(ctx, takes, snapshot, read)
}

func execInTxWithLeader(t *testing.T, l *Processor, lead exec.Leader, tx *txn.Tx, seq int, sql string, params ParamMap) (exec.Result, error) {
	t.Helper()
	parsed, err := parse(sql, statements.RpcExecuteTx, tx.Tenant(), nil, false)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	st, err := tx.BeginStatement(seq)
	if err != nil {
		t.Fatalf("BeginStatement %q: %v", sql, err)
	}
	pr, err := (&plancache.Cache{}).Prepare(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil, boundParamValues(params))
	if err != nil {
		t.Fatalf("prepare %q: %v", sql, err)
	}
	return exec.Execute(tx, st, pr.Plan, pr.Values, lead)
}

func TestAutoIncrementExplicitRaiseDoesNotPoisonOnFailedOrSkippedStatements(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l,
		step("CREATE TABLE parents (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE items (k STRING, seq INT64 AUTO_INCREMENT, pid INT64, v INT64, PRIMARY KEY (k), INDEX (pid), CONSTRAINT v_ok CHECK (v >= 0), LINK p (pid) TO parents ENFORCED)"),
	)
	batch(t, l,
		step("INSERT INTO parents (id) VALUES (1)"),
		step("INSERT INTO items (k, seq, pid, v) VALUES ('existing', 1, 1, 10)"),
	)
	nextSeq := func(what string, want int64) {
		t.Helper()
		tx := begin(t, l)
		res, _, err := execInTx(t, l, tx, 0, "INSERT INTO items (k, pid, v) VALUES ('probe', 1, 1) RETURNING seq", nil)
		if err != nil {
			t.Fatalf("%s probe: %v", what, err)
		}
		wantRows(t, what+" next seq", res, [][]types.Value{{i64(want)}})
	}

	// Failed strict INSERT, UPDATE, and UPSERT (CHECK, UNIQUE, deferred LINK ENFORCED) never raise live counter.
	for _, tc := range []struct {
		name string
		sql  string
		want opt.Val[reasons.Error]
	}{
		{"INSERT CHECK failure", "INSERT INTO items (k, seq, pid, v) VALUES ('bad', 100, 1, -1)", opt.Some(reasons.CheckViolation)},
		{"INSERT UNIQUE failure", "INSERT INTO items (k, seq, pid, v) VALUES ('existing', 100, 1, 1)", opt.Some(reasons.UniqueViolation)},
		{"INSERT deferred LINK failure", "INSERT INTO items (k, seq, pid, v) VALUES ('badlink', 100, 999, 1)", opt.Some(reasons.ReferenceViolation)},
		{"UPDATE CHECK failure", "UPDATE items SET seq = 100, v = -1 WHERE k = 'existing'", opt.Some(reasons.CheckViolation)},
		{"UPDATE deferred LINK failure", "UPDATE items SET seq = 100, pid = 999 WHERE k = 'existing'", opt.Some(reasons.ReferenceViolation)},
		{"UPSERT insert CHECK failure", "INSERT INTO items (k, seq, pid, v) VALUES ('bad', 100, 1, -1) ON CONFLICT (k) DO NOTHING", opt.Some(reasons.CheckViolation)},
		{"UPSERT insert deferred LINK failure", "INSERT INTO items (k, seq, pid, v) VALUES ('badlink', 100, 999, 1) ON CONFLICT (k) DO UPDATE SET v = 2", opt.Some(reasons.ReferenceViolation)},
		{"UPSERT DO UPDATE CHECK failure", "INSERT INTO items (k, seq, pid, v) VALUES ('existing', 1, 1, 1) ON CONFLICT (k) DO UPDATE SET seq = 100, v = -1", opt.Some(reasons.CheckViolation)},
		{"UPSERT DO UPDATE deferred LINK failure", "INSERT INTO items (k, seq, pid, v) VALUES ('existing', 1, 1, 1) ON CONFLICT (k) DO UPDATE SET seq = 100, pid = 999", opt.Some(reasons.ReferenceViolation)},
		{"UPSERT DO NOTHING conflict", "INSERT INTO items (k, seq, pid, v) VALUES ('existing', 100, 1, 1) ON CONFLICT (k) DO NOTHING", opt.None[reasons.Error]()},
		{"UPSERT DO UPDATE non-auto conflict", "INSERT INTO items (k, seq, pid, v) VALUES ('existing', 100, 1, 1) ON CONFLICT (k) DO UPDATE SET v = 10", opt.None[reasons.Error]()},
	} {
		tx := begin(t, l)
		_, _, err := execInTx(t, l, tx, 0, tc.sql, nil)
		if want, has := tc.want.Get(); has {
			wantReason(t, tc.name, err, want)
		} else if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if req, _, rerr := tx.Request(); rerr != nil {
			t.Fatalf("%s tx.Request: %v", tc.name, rerr)
		} else if len(req.CounterRaises) != 0 {
			t.Fatalf("%s leaked CounterRaises onto tx: %+v", tc.name, req.CounterRaises)
		}
		if got := query(t, l, "SELECT k FROM items WHERE k = 'probe'"); len(got.Rows) != 0 {
			t.Fatalf("unexpected probe row")
		}
	}
	// Leader counter is 1 (from the committed 'existing' row with seq=1), so probe gets 2.
	nextSeq("after failed and ignored statements", 2)

	// ON ROW ERROR SKIP skips high explicit value without raising live counter, while accepted row raises to 50.
	batch(t, l,
		step("INSERT INTO items (k, seq, pid, v) VALUES ('skip1', 200, 1, -1), ('skip2', 300, 999, 1), ('ok1', 50, 1, 1) ON ROW ERROR SKIP"),
		step("INSERT INTO items (k, seq, pid, v) VALUES ('existing', 1, 1, 1), ('ok1', 1, 1, 1) ON CONFLICT (k) DO UPDATE SET seq = CASE WHEN items.k = 'existing' THEN 400 ELSE 60 END, v = CASE WHEN items.k = 'existing' THEN -1 ELSE 2 END ON ROW ERROR SKIP"),
	)
	nextSeq("after ON ROW ERROR SKIP", 61)
}

func TestStrictMixedUpsertAutoIncrementAndIsolation(t *testing.T) {
	t.Run("uncontended and multi-step floors", func(t *testing.T) {
		l := newEnv(t, true).start(t, &fixedClock{t0})
		batch(t, l, step("CREATE TABLE seqs (k STRING, seq INT64 AUTO_INCREMENT, PRIMARY KEY (k))"))
		batch(t, l, step("INSERT INTO seqs (k, seq) VALUES ('u1', 1), ('u2', 2)"))
		res, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO seqs (k) VALUES ('u1'), ('i1'), ('u2'), ('i2') ON CONFLICT (k) DO UPDATE SET seq = CASE WHEN seqs.k = 'u1' THEN 3 ELSE 10 END RETURNING k, seq"),
		}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		checkCounts(t, "multi-step mixed upsert", res[0], opt.Some[uint64](2), opt.Some[uint64](4))
		wantRows(t, "multi-step mixed upsert RETURNING", res[0], [][]types.Value{
			{str("u1"), i64(3)},
			{str("i1"), i64(4)},
			{str("u2"), i64(10)},
			{str("i2"), i64(11)},
		})
		if !slices.Equal(res[0].ReturnedRowIndices, []uint32{0, 1, 2, 3}) {
			t.Fatalf("ReturnedRowIndices = %v, want [0 1 2 3]", res[0].ReturnedRowIndices)
		}
		after := batch(t, l, step("INSERT INTO seqs (k) VALUES ('after') RETURNING seq"))
		wantRows(t, "next tx after multi-step mixed upsert", after[0], [][]types.Value{{i64(12)}})
	})

	t.Run("failure isolation preserves prior bitmap and live counter", func(t *testing.T) {
		l := newEnv(t, true).start(t, &fixedClock{t0})
		batch(t, l,
			step("CREATE TABLE parents (id INT64, PRIMARY KEY (id))"),
			step("CREATE TABLE seqs (k STRING, seq INT64 AUTO_INCREMENT, tag INT64, pid INT64, v INT64, PRIMARY KEY (k), INDEX (tag), INDEX (pid), CONSTRAINT v_ok CHECK (v >= 0), LINK p (pid) TO parents ENFORCED)"),
		)
		batch(t, l,
			step("INSERT INTO parents (id) VALUES (1)"),
			step("INSERT INTO seqs (k, seq, tag, pid, v) VALUES ('u1', 1, 7, 1, 1)"),
		)

		for _, tc := range []struct {
			name string
			sql  string
			want reasons.Error
		}{
			{
				name: "CHECK failure",
				sql:  "INSERT INTO seqs (k, tag, pid, v) VALUES ('u1', 7, 1, 1), ('auto', 7, 1, 1), ('bad', 7, 1, -1) ON CONFLICT (k) DO UPDATE SET seq = 100",
				want: reasons.CheckViolation,
			},
			{
				name: "deferred LINK ENFORCED failure",
				sql:  "INSERT INTO seqs (k, tag, pid, v) VALUES ('u1', 7, 1, 1), ('auto', 7, 1, 1), ('badlink', 7, 999, 1) ON CONFLICT (k) DO UPDATE SET seq = 100",
				want: reasons.ReferenceViolation,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tx := begin(t, l)
				if _, _, err := execInTx(t, l, tx, 0, "INSERT INTO seqs (k, seq, tag, pid, v) VALUES ('prior', 2, 7, 1, 1)", nil); err != nil {
					t.Fatal(err)
				}
				before, _, err := execInTx(t, l, tx, 1, "SELECT k FROM seqs WHERE tag = 7 ORDER BY k", nil)
				if err != nil {
					t.Fatal(err)
				}
				wantRows(t, "prior bitmap read", before, [][]types.Value{{str("prior")}, {str("u1")}})

				_, _, err = execInTx(t, l, tx, 2, tc.sql, nil)
				wantReason(t, tc.name, err, tc.want)
				if err := tx.Recount(); err != nil {
					t.Fatalf("tx.Recount after rollback: %v", err)
				}
				if req, _, rerr := tx.Request(); rerr != nil {
					t.Fatalf("tx.Request after rollback: %v", rerr)
				} else if len(req.CounterRaises) != 1 || req.CounterRaises[0].Floor != 2 {
					t.Fatalf("mixed upsert failure changed CounterRaises: %+v, want only prior Floor=2", req.CounterRaises)
				}
				after, _, err := execInTx(t, l, tx, 3, "SELECT k FROM seqs WHERE tag = 7 ORDER BY k", nil)
				if err != nil {
					t.Fatal(err)
				}
				wantRows(t, "prior bitmap intact after rollback", after, [][]types.Value{{str("prior")}, {str("u1")}})

				probe := batch(t, l, step("INSERT INTO seqs (k, tag, pid, v) VALUES ('probe', 9, 1, 1) RETURNING seq"))
				want := probe[0].Rows[0][0].AsInt64()
				if want >= 100 {
					t.Fatalf("live counter poisoned: probe got %d, want < 100", want)
				}
				batch(t, l, step("DELETE FROM seqs WHERE k = 'probe'"))
			})
		}
	})

	t.Run("concurrent race replay preserves defaults and prior bitmap", func(t *testing.T) {
		l := newEnv(t, true).start(t, &fixedClock{t0})
		batch(t, l, step("CREATE TABLE seqs (k STRING, seq INT64 AUTO_INCREMENT, tag INT64, u7 UUID DEFAULT uuidv7(), u4 UUID DEFAULT uuidv4(), PRIMARY KEY (k), INDEX (tag))"))
		batch(t, l, step("INSERT INTO seqs (k, seq, tag) VALUES ('u1', 1, 7)"))

		origAdj := l.numbers
		bumped := false
		l.numbers = &hookTakeAdjudicator{
			NumberAllocator: origAdj,
			hookBatch: func(call int, ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) {
				if call == 1 && !bumped {
					if takes[0].Floor != 3 {
						t.Errorf("ConfirmNumbers call 1 slot 0 floor = %d, want 3", takes[0].Floor)
					}
					bumped = true
					for range 7 {
						if _, err := origAdj.TakeNumber(ctx, takes[0].Mark, takes[0].Limit, 0, snapshot, read(takes[0].Mark.Key)); err != nil {
							t.Errorf("concurrent TakeNumber: %v", err)
						}
					}
				}
			},
		}
		defer func() { l.numbers = origAdj }()

		tx := begin(t, l)
		if _, _, err := execInTx(t, l, tx, 0, "INSERT INTO seqs (k, seq, tag) VALUES ('prior', 2, 7)", nil); err != nil {
			t.Fatal(err)
		}
		spy := &spyIDsLeader{Leader: l.lead}
		res, err := execInTxWithLeader(t, l, spy, tx, 1,
			"INSERT INTO seqs (k, tag) VALUES ('u1', 7), ('i1', 7), ('i2', 7) ON CONFLICT (k) DO UPDATE SET seq = 3 RETURNING k, seq, u7, u4",
			nil)
		if err != nil {
			t.Fatalf("race replay mixed upsert: %v", err)
		}
		if !bumped {
			t.Fatal("expected concurrent race hook to fire")
		}
		checkCounts(t, "race replay mixed upsert", res, opt.Some[uint64](1), opt.Some[uint64](3))
		if !slices.Equal(res.ReturnedRowIndices, []uint32{0, 1, 2}) || len(res.RowErrors) != 0 {
			t.Fatalf("RowErrors=%v ReturnedRowIndices=%v, want nil and [0 1 2]", res.RowErrors, res.ReturnedRowIndices)
		}
		// prior took floor 2; u1 candidate took 3; hook took 4..10; replayed real numbers for i1/i2 are 11/12.
		if res.Rows[0][1].AsInt64() != 3 || res.Rows[1][1].AsInt64() != 11 || res.Rows[2][1].AsInt64() != 12 {
			t.Fatalf("race replay seqs = [%d %d %d], want [3 11 12]", res.Rows[0][1].AsInt64(), res.Rows[1][1].AsInt64(), res.Rows[2][1].AsInt64())
		}
		// DEFAULT uuidv7() and uuidv4() must be evaluated exactly once per input row (never re-evaluated on replay).
		if len(spy.v7) != 3 || len(spy.v4) != 3 {
			t.Fatalf("UUID default calls = (v7:%d v4:%d), want (3, 3)", len(spy.v7), len(spy.v4))
		}
		for i, rowIdx := range []int{1, 2} {
			if got := res.Rows[rowIdx][2].AsUUID(); got != spy.v7[i+1] {
				t.Errorf("row %d u7 = %s, want first-eval %s", rowIdx, got, spy.v7[i+1])
			}
			if got := res.Rows[rowIdx][3].AsUUID(); got != spy.v4[i+1] {
				t.Errorf("row %d u4 = %s, want first-eval %s", rowIdx, got, spy.v4[i+1])
			}
		}
		if err := tx.Recount(); err != nil {
			t.Fatalf("tx.Recount after race replay: %v", err)
		}
		got, _, err := execInTx(t, l, tx, 2, "SELECT k FROM seqs WHERE tag = 7 ORDER BY k", nil)
		if err != nil {
			t.Fatal(err)
		}
		wantRows(t, "prior and replayed bitmap entries", got, [][]types.Value{{str("i1")}, {str("i2")}, {str("prior")}, {str("u1")}})
	})

	t.Run("prior SET AUTO_INCREMENT floor and excluded auto_col race", func(t *testing.T) {
		l := newEnv(t, true).start(t, &fixedClock{t0})
		batch(t, l, step("CREATE TABLE seqs (k STRING, seq INT64 AUTO_INCREMENT, PRIMARY KEY (k))"))
		batch(t, l, step("INSERT INTO seqs (k, seq) VALUES ('u1', 1)"))
		res := batch(t, l,
			step("SET AUTO_INCREMENT ON seqs (seq) = 50"),
			step("INSERT INTO seqs (k) VALUES ('u1'), ('i1') ON CONFLICT (k) DO UPDATE SET seq = 3 RETURNING k, seq"),
		)
		// u1 candidate took 51 (above floor 50), so i1 receives 52.
		wantRows(t, "mixed upsert honoring prior SET AUTO_INCREMENT", res[1], [][]types.Value{{str("u1"), i64(3)}, {str("i1"), i64(52)}})

		// Overflow when DO UPDATE raises to MaxInt64 before an auto row leaves counter untouched.
		batch(t, l, step("CREATE TABLE max_seqs (k STRING, seq INT64 AUTO_INCREMENT, PRIMARY KEY (k))"))
		batch(t, l, step("INSERT INTO max_seqs (k, seq) VALUES ('u1', 1)"))
		_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO max_seqs (k) VALUES ('u1'), ('i1') ON CONFLICT (k) DO UPDATE SET seq = 9223372036854775807"),
		}, nil, nil)
		wantReason(t, "mixed upsert overflow", err, reasons.ValueOutOfRange)
		after := batch(t, l, step("INSERT INTO max_seqs (k) VALUES ('ok') RETURNING seq"))
		if after[0].Rows[0][0].AsInt64() >= 100 {
			t.Fatalf("live counter poisoned on overflow: got %d", after[0].Rows[0][0].AsInt64())
		}
	})

	t.Run("replay preserves monotonicity when DO UPDATE reads excluded auto column", func(t *testing.T) {
		l := newEnv(t, true).start(t, &fixedClock{t0})
		batch(t, l, step("CREATE TABLE seqs (k STRING, seq INT64 AUTO_INCREMENT, PRIMARY KEY (k))"))
		batch(t, l, step("INSERT INTO seqs (k, seq) VALUES ('u1', 1), ('u2', 2)"))
		origAdj := l.numbers
		bumped := false
		l.numbers = &hookTakeAdjudicator{
			NumberAllocator: origAdj,
			hookBatch: func(call int, ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) {
				if call == 1 && !bumped {
					if takes[0].Floor != 3 {
						t.Errorf("ConfirmNumbers call 1 slot 0 floor = %d, want 3", takes[0].Floor)
					}
					bumped = true
					for range 5 {
						if _, err := origAdj.TakeNumber(ctx, takes[0].Mark, takes[0].Limit, 0, snapshot, read(takes[0].Mark.Key)); err != nil {
							t.Errorf("concurrent TakeNumber: %v", err)
						}
					}
				}
			},
		}
		defer func() { l.numbers = origAdj }()

		res, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO seqs (k) VALUES ('u1'), ('u2'), ('i1') ON CONFLICT (k) DO UPDATE SET seq = CASE WHEN seqs.k = 'u1' THEN 3 ELSE excluded.seq + 100 END RETURNING k, seq"),
		}, nil, nil)
		if err != nil {
			t.Fatalf("excluded auto replay: %v", err)
		}
		u2Seq := res[0].Rows[1][1].AsInt64()
		i1Seq := res[0].Rows[2][1].AsInt64()
		if i1Seq <= u2Seq {
			t.Fatalf("monotonicity broken on excluded auto replay: i1=%d <= u2=%d (rows=%v)", i1Seq, u2Seq, res[0].Rows)
		}
	})

	t.Run("4-row monotonicity replay under 1 and 2 concurrent bumps", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			bumpCalls map[int]int
		}{
			{name: "1-bump", bumpCalls: map[int]int{1: 5}},
			{name: "2-bump", bumpCalls: map[int]int{1: 5, 2: 5}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				l := newEnv(t, true).start(t, &fixedClock{t0})
				batch(t, l, step("CREATE TABLE seqs (k STRING, seq INT64 AUTO_INCREMENT, PRIMARY KEY (k), UNIQUE (seq))"))
				batch(t, l, step("INSERT INTO seqs (k, seq) VALUES ('u1', 1), ('u2', 2)"))

				origAdj := l.numbers
				fired := map[int]bool{}
				l.numbers = &hookTakeAdjudicator{
					NumberAllocator: origAdj,
					hookBatch: func(call int, ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) {
						bumps, ok := tc.bumpCalls[call]
						if !ok || fired[call] {
							return
						}
						fired[call] = true
						for range bumps {
							if _, err := origAdj.TakeNumber(ctx, takes[0].Mark, takes[0].Limit, 0, snapshot, read(takes[0].Mark.Key)); err != nil {
								t.Errorf("concurrent TakeNumber at call %d: %v", call, err)
							}
						}
					},
				}
				defer func() { l.numbers = origAdj }()

				res, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
					step("INSERT INTO seqs (k) VALUES ('u1'), ('u2'), ('i1'), ('i2') ON CONFLICT (k) DO UPDATE SET seq = CASE WHEN seqs.k = 'u1' THEN 3 ELSE excluded.seq + 1 END RETURNING k, seq"),
				}, nil, nil)
				if err != nil {
					t.Fatalf("%s 4-row excluded auto replay: %v", tc.name, err)
				}
				for call := range tc.bumpCalls {
					if !fired[call] {
						t.Fatalf("%s: expected hook at call %d to fire", tc.name, call)
					}
				}
				u1Seq := res[0].Rows[0][1].AsInt64()
				u2Seq := res[0].Rows[1][1].AsInt64()
				i1Seq := res[0].Rows[2][1].AsInt64()
				i2Seq := res[0].Rows[3][1].AsInt64()
				if u1Seq >= u2Seq || u2Seq >= i1Seq || i1Seq >= i2Seq {
					t.Fatalf("%s monotonicity broken: u1=%d u2=%d i1=%d i2=%d (want u1 < u2 < i1 < i2)", tc.name, u1Seq, u2Seq, i1Seq, i2Seq)
				}
			})
		}
	})

	t.Run("failed replay never poisons live counter", func(t *testing.T) {
		t.Run("later tainted slot floor skipped on early mismatch", func(t *testing.T) {
			l := newEnv(t, true).start(t, &fixedClock{t0})
			batch(t, l, step("CREATE TABLE seqs (k STRING, seq INT64 AUTO_INCREMENT, v INT64, PRIMARY KEY (k), CONSTRAINT v_ok CHECK (v >= 0))"))
			batch(t, l, step("INSERT INTO seqs (k, seq, v) VALUES ('u1', 1, 1), ('u2', 2, 1)"))

			origAdj := l.numbers
			bumped := false
			l.numbers = &hookTakeAdjudicator{
				NumberAllocator: origAdj,
				hookBatch: func(call int, ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) {
					if call == 1 && !bumped {
						bumped = true
						for range 5 {
							if _, err := origAdj.TakeNumber(ctx, takes[0].Mark, takes[0].Limit, 0, snapshot, read(takes[0].Mark.Key)); err != nil {
								t.Errorf("concurrent TakeNumber: %v", err)
							}
						}
					}
				},
			}
			defer func() { l.numbers = origAdj }()

			// Attempt 0 assigns u1=3 (real), u2 prov=4 (raises stmtFloor to 104, v=1), i1 prov=105.
			// ConfirmNumbers mismatches on u2 (live counter moved) and mutates nothing.
			// Attempt 1 runs u2 with excluded.seq=9 -> v=-1 -> CHECK_VIOLATION.
			_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
				step("INSERT INTO seqs (k, v) VALUES ('u1', 1), ('u2', 1), ('i1', 1) ON CONFLICT (k) DO UPDATE SET seq = CASE WHEN seqs.k = 'u1' THEN 3 ELSE 104 END, v = CASE WHEN seqs.k = 'u2' AND excluded.seq > 4 THEN -1 ELSE 1 END"),
			}, nil, nil)
			wantReason(t, "failed replay after mismatch", err, reasons.CheckViolation)
			if !bumped {
				t.Fatal("expected concurrent bump hook to fire")
			}
			probe := batch(t, l, step("INSERT INTO seqs (k, v) VALUES ('probe', 1) RETURNING seq"))
			if got := probe[0].Rows[0][0].AsInt64(); got >= 100 {
				t.Fatalf("live counter poisoned by skipped tainted floor: probe got %d, want < 100", got)
			}
		})

		t.Run("two-counter partial match mismatch never poisons first counter", func(t *testing.T) {
			l := newEnv(t, true).start(t, &fixedClock{t0})
			batch(t, l,
				step("CREATE TABLE seqs (k STRING, seq1 INT64 AUTO_INCREMENT, seq2 INT64 AUTO_INCREMENT, v INT64, PRIMARY KEY (k), CONSTRAINT v_ok CHECK (v >= 0))"),
			)
			batch(t, l,
				step("INSERT INTO seqs (k, seq1, seq2, v) VALUES ('u1', 1, 1, 1), ('u0', 1, 1, 1), ('u2', 2, 2, 1)"),
			)

			origAdj := l.numbers
			bumped := false
			l.numbers = &hookTakeAdjudicator{
				NumberAllocator: origAdj,
				hookBatch: func(call int, ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) {
					if call == 1 && !bumped {
						seq1Key := string(takes[0].Mark.Key)
						var other opt.Val[commitrequest.CounterTake]
						for _, tk := range takes[1:] {
							if string(tk.Mark.Key) != seq1Key {
								other = opt.Some(tk)
								break
							}
						}
						target, ok := other.Get()
						if !ok {
							t.Errorf("expected two distinct counters in ConfirmNumbers batch, got %d slots on one counter", len(takes))
							return
						}
						bumped = true
						// Bump seq2 so seq1 slots (floor=104, want=105/106) match while seq2 mismatches.
						for range 5 {
							if _, err := origAdj.TakeNumber(ctx, target.Mark, target.Limit, 0, snapshot, read(target.Mark.Key)); err != nil {
								t.Errorf("concurrent TakeNumber on seq2: %v", err)
							}
						}
					}
				},
			}
			defer func() { l.numbers = origAdj }()

			_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
				step("INSERT INTO seqs (k, v) VALUES ('u1', 1), ('u0', 1), ('u2', 1), ('i1', 1) ON CONFLICT (k) DO UPDATE SET seq1 = CASE WHEN seqs.k = 'u1' THEN 104 ELSE seqs.seq1 END, seq2 = CASE WHEN seqs.k = 'u0' THEN 4 ELSE seqs.seq2 END, v = CASE WHEN seqs.k = 'u2' AND excluded.seq2 > 5 THEN -1 ELSE 1 END"),
			}, nil, nil)
			wantReason(t, "two-counter failed replay after mismatch", err, reasons.CheckViolation)
			if !bumped {
				t.Fatal("expected concurrent bump hook on seq2 to fire")
			}
			probe := batch(t, l, step("INSERT INTO seqs (k, v) VALUES ('probe', 1) RETURNING seq1"))
			if got := probe[0].Rows[0][0].AsInt64(); got >= 100 {
				t.Fatalf("seq1 live counter poisoned by partial match before seq2 mismatch: probe got %d, want < 100", got)
			}
		})

		t.Run("invalidated replay slot before CHECK and LINK", func(t *testing.T) {
			for _, tc := range []struct {
				name string
				sql  string
				want reasons.Error
			}{
				{
					name: "CHECK failure on replayed invalidated slot",
					sql:  "INSERT INTO seqs (k, pid, v) VALUES ('u1', 1, 1), ('u2', 1, 1), ('i1', 1, 1) ON CONFLICT (k) DO UPDATE SET seq = CASE WHEN seqs.k = 'u1' THEN 3 ELSE excluded.seq + 100 END, v = CASE WHEN seqs.k = 'u2' AND excluded.seq > 4 THEN -1 ELSE 1 END",
					want: reasons.CheckViolation,
				},
				{
					name: "LINK failure on replayed invalidated slot",
					sql:  "INSERT INTO seqs (k, pid, v) VALUES ('u1', 1, 1), ('u2', 1, 1), ('i1', 1, 1) ON CONFLICT (k) DO UPDATE SET seq = CASE WHEN seqs.k = 'u1' THEN 3 ELSE excluded.seq + 100 END, pid = CASE WHEN seqs.k = 'u2' AND excluded.seq > 4 THEN 999 ELSE 1 END",
					want: reasons.ReferenceViolation,
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					l := newEnv(t, true).start(t, &fixedClock{t0})
					batch(t, l,
						step("CREATE TABLE parents (id INT64, PRIMARY KEY (id))"),
						step("CREATE TABLE seqs (k STRING, seq INT64 AUTO_INCREMENT, pid INT64, v INT64, PRIMARY KEY (k), INDEX (pid), CONSTRAINT v_ok CHECK (v >= 0), LINK p (pid) TO parents ENFORCED)"),
					)
					batch(t, l,
						step("INSERT INTO parents (id) VALUES (1)"),
						step("INSERT INTO seqs (k, seq, pid, v) VALUES ('u1', 1, 1, 1), ('u2', 2, 1, 1)"),
					)
					origAdj := l.numbers
					bumped := false
					l.numbers = &hookTakeAdjudicator{
						NumberAllocator: origAdj,
						hookBatch: func(call int, ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) {
							if call == 1 && !bumped {
								bumped = true
								for range 5 {
									if _, err := origAdj.TakeNumber(ctx, takes[0].Mark, takes[0].Limit, 0, snapshot, read(takes[0].Mark.Key)); err != nil {
										t.Errorf("concurrent TakeNumber: %v", err)
									}
								}
							}
						},
					}
					defer func() { l.numbers = origAdj }()

					_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step(tc.sql)}, nil, nil)
					wantReason(t, tc.name, err, tc.want)
					if !bumped {
						t.Fatal("expected concurrent bump hook to fire")
					}
					probe := batch(t, l, step("INSERT INTO seqs (k, pid, v) VALUES ('probe', 1, 1) RETURNING seq"))
					if got := probe[0].Rows[0][0].AsInt64(); got >= 100 {
						t.Fatalf("live counter poisoned on %s: probe got %d, want < 100", tc.name, got)
					}
				})
			}
		})
	})
}

func TestFastPathUpsertAppliesExplicitRaises(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE seqs (k STRING, n INT64 AUTO_INCREMENT, PRIMARY KEY (k))"))
	res := batch(t, l,
		step("INSERT INTO seqs (k, n) VALUES ('a', 100) ON CONFLICT (k) DO NOTHING"),
		step("INSERT INTO seqs (k) VALUES ('b') RETURNING n"),
		step("INSERT INTO seqs (k, n) VALUES ('a', 1) ON CONFLICT (k) DO UPDATE SET n = 200"),
		step("INSERT INTO seqs (k) VALUES ('c') RETURNING n"),
	)
	wantRows(t, "after fast-path DO NOTHING explicit raise", res[1], [][]types.Value{{i64(101)}})
	wantRows(t, "after fast-path DO UPDATE explicit raise", res[3], [][]types.Value{{i64(201)}})
}
