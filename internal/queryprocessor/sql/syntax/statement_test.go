package syntax

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

func TestStatements(t *testing.T) {
	tests := []struct {
		sql, want string
	}{
		// SELECT.
		{"SELECT * FROM t", "(query (select [*] (from t)))"},
		{"select * from t;", "(query (select [*] (from t)))"},
		{"SELECT 1", "(query (select [1]))"},
		{"SELECT a AS x, t.*, s.t.*, b FROM s.t AS u", "(query (select [a as x, t.*, s.t.*, b] (from (s.t as u))))"},
		{"SELECT DISTINCT a FROM t WHERE a > 1 GROUP BY a, b HAVING count(*) > 1", "(query (select distinct [a] (from t) (where (> a 1)) (group-by a b) (having (> (call count *) 1))))"},
		{"SELECT * FROM t ORDER BY a DESC, b ASC, c LIMIT 10", "(query (select [*] (from t)) (order-by a desc, b, c) (limit 10))"},
		{"SELECT a FROM t LIMIT ?", "(query (select [a] (from t)) (limit ?0))"},
		{"SELECT * FROM t ORDER BY a NULLS FIRST, b DESC nulls last, c ASC NULLS LAST", "(query (select [*] (from t)) (order-by a nulls-first, b desc nulls-last, c nulls-last))"},
		{"SELECT a FROM t UNION SELECT b FROM u UNION ALL SELECT c FROM v ORDER BY a", "(query (select [a] (from t)) union (select [b] (from u)) union-all (select [c] (from v)) (order-by a))"},
		{"WITH x AS (SELECT 1), y AS (SELECT a FROM x) SELECT * FROM y", "(query (with x (query (select [1]))) (with y (query (select [a] (from x)))) (select [*] (from y)))"},
		{"SELECT * FROM unnest(tags) AS tag", "(query (select [*] (from (func unnest tags as tag))))"},
		{"SELECT * FROM unnest(?) AS u(a, b)", "(query (select [*] (from (func unnest ?0 as u (a b)))))"},
		{"SELECT * FROM unnest(?) AS u(a workspace_id, b INT64)", "(query (select [*] (from (func unnest ?0 as u ((a (named workspace_id)) (b INT64))))))"},
		{"SELECT * FROM t, UNNEST(t.tags) AS tag", "(query (select [*] (from t (func UNNEST t.tags as tag))))"},
		{"SELECT * FROM dead_letters(email_worker)", "(query (select [*] (from (func dead_letters email_worker))))"},
		{`SELECT "select" FROM "from"`, `(query (select ["select"] (from "from")))`},

		// INSERT.
		{"INSERT INTO t (a, n) VALUES (1, 'a')", "(insert t (columns a n) (values 1 'a'))"},
		{"INSERT INTO t (a, b) VALUES (1, 2), (?, ?)", "(insert t (columns a b) (values 1 2) (values ?0 ?1))"},
		{"INSERT INTO s.t (a) SELECT a FROM u", "(insert s.t (columns a) (query (select [a] (from u))))"},
		{"INSERT INTO t (a, n) SELECT * FROM u", "(insert t (columns a n) (query (select [*] (from u))))"},
		{"INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING", "(insert t (columns a) (values 1) (on-conflict nothing))"},
		{"INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET b = excluded.b, c = 1 WHERE t.c < 5 RETURNING b, *", "(insert t (columns a) (values 1) (on-conflict (a) (set b = excluded.b, c = 1) (where (< t.c 5))) (returning [b, *]))"},
		{"INSERT INTO t (a) SELECT a FROM u ON CONFLICT (a) DO NOTHING IN BACKGROUND", "(insert t (columns a) (query (select [a] (from u))) (on-conflict (a) nothing) in-background)"},

		// UPDATE.
		{"UPDATE t SET a = 1", "(update t (set a = 1))"},
		{"update t set a = a + 1, b = ? where id = ? returning a", "(update t (set a = (+ a 1), b = ?0) (where (= id ?1)) (returning [a]))"},
		{"UPDATE t SET a = 1 WHERE b IS NULL IN BACKGROUND", "(update t (set a = 1) (where (is-null b)) in-background)"},
		{"UPDATE t SET a = 1 WHERE b IN (1) IN BACKGROUND", "(update t (set a = 1) (where (in b 1)) in-background)"},

		// DELETE.
		{"DELETE FROM t", "(delete t)"},
		{"DELETE FROM s.t WHERE a = 1 RETURNING *", "(delete s.t (where (= a 1)) (returning [*]))"},
		{"DELETE FROM t WHERE a < NOW() - INTERVAL '90 days' IN BACKGROUND", "(delete t (where (< a (- (call NOW) (INTERVAL '90 days')))) in-background)"},
		{"DELETE FROM dead_letters(w) WHERE type = 'x' RETURNING id", "(delete (dead-letters w) (where (= type 'x')) (returning [id]))"},
		{"DELETE FROM dead_letters(w) WHERE type = 'x' LIMIT ? RETURNING id", "(delete (dead-letters w) (where (= type 'x')) (limit ?0) (returning [id]))"},
		{"delete from dead_letters(w) limit 100", "(delete (dead-letters w) (limit 100))"},

		// TRUNCATE TABLE and TRUNCATE TRAIL.
		{"TRUNCATE TABLE t", "(truncate-table t)"},
		{"truncate table s.t;", "(truncate-table s.t)"},
		{"TRUNCATE TRAIL audit_events", "(truncate-trail audit_events)"},
		{"truncate trail s.audit_events;", "(truncate-trail s.audit_events)"},

		// PURGE TENANT.
		{"PURGE TENANT", "(purge-tenant)"},
		{"purge tenant force;", "(purge-tenant force)"},
		{"PURGE TENANT 'tenant_42'", "(purge-tenant 'tenant_42')"},
		{"purge tenant ?;", "(purge-tenant ?0)"},

		// CREATE TABLE.
		{"CREATE TABLE t (id INT64, PRIMARY KEY (id))", "(create-table t (column id INT64) (primary-key (id)))"},
		{"CREATE TABLE t (id INT64, plan_id INT64, PRIMARY KEY (id), LINK plan (plan_id) TO plans ENFORCED)", "(create-table t (column id INT64) (column plan_id INT64) (primary-key (id)) (link plan (plan_id) plans enforced))"},
		{"CREATE TABLE t (tenant_id workspace_id, id UUID, PRIMARY KEY (id)) TENANT KEY (tenant_id)", "(create-table t (column tenant_id (named workspace_id)) (column id UUID) (primary-key (id)) (tenant-key tenant_id))"},
		{"CREATE TABLE plans (id plan_id, PRIMARY KEY (id)) SHARED", "(create-table plans (column id (named plan_id)) (primary-key (id)) shared)"},
		{"CREATE TABLE sessions (tenant_id workspace_id, id UUID, expires_at TIMESTAMP, memo Nullable(STRING) TTL (expires_at + INTERVAL '30 days') SET NULL, PRIMARY KEY (id), TTL (expires_at)) TENANT KEY (tenant_id)", "(create-table sessions (column tenant_id (named workspace_id)) (column id UUID) (column expires_at TIMESTAMP) (column memo (NULLABLE STRING) (ttl (+ expires_at (INTERVAL '30 days')) NULL)) (primary-key (id)) (tenant-key tenant_id) (ttl expires_at))"},
		{"CREATE APPEND ONLY TABLE logs (tenant_id workspace_id, ts TIMESTAMP, TIME KEY (ts)) TENANT KEY (tenant_id) WITH (max_age = '180 days')", "(create-append-only-table logs (column tenant_id (named workspace_id)) (column ts TIMESTAMP) (tenant-key tenant_id) (time-key ts) (with (settings max_age = '180 days')))"},
		{"CREATE TRAIL IF NOT EXISTS audit.events (tenant_id workspace_id, recorded_at TIMESTAMP, event_id UUID, user_id UUID, TIME KEY (recorded_at), DEDUP KEY (event_id), SUBJECT KEY (user_id), INDEX (user_id)) TENANT KEY (tenant_id) WITH (max_age = '180 days')", "(create-trail if-not-exists audit.events (column tenant_id (named workspace_id)) (column recorded_at TIMESTAMP) (column event_id UUID) (column user_id UUID) (index user_id) (tenant-key tenant_id) (time-key recorded_at) (dedup-key event_id) (subject-key user_id) (with (settings max_age = '180 days')))"},
		{"CREATE TABLE trail (trail STRING, PRIMARY KEY (trail))", "(create-table trail (column trail STRING) (primary-key (trail)))"},
		{"CREATE APPEND ONLY TABLE logs (tenant_id workspace_id, ts TIMESTAMP, TIME KEY (ts)) TENANT KEY (tenant_id) TTL INTERVAL '30 days'", "(create-append-only-table logs (column tenant_id (named workspace_id)) (column ts TIMESTAMP) (tenant-key tenant_id) (time-key ts) (ttl (INTERVAL '30 days')))"},
		{"CROSS TENANT SELECT * FROM invoices", "(query cross-tenant (select [*] (from invoices)))"},
		{"CROSS TENANT EXCLUDING FENCED SELECT * FROM invoices", "(query cross-tenant excluding-fenced (select [*] (from invoices)))"},
		{"EXPLAIN CROSS TENANT SELECT * FROM invoices", "(explain (query cross-tenant (select [*] (from invoices))))"},
		{"EXPLAIN CROSS TENANT EXCLUDING FENCED SELECT * FROM invoices", "(explain (query cross-tenant excluding-fenced (select [*] (from invoices))))"},
		{"DELETE FROM dead_letters(billing_worker) AS d WHERE d._event_id = $id LIMIT 10", "(delete (dead-letters billing_worker as d) (where (= d._event_id $id)) (limit 10))"},
		{"CREATE TABLE IF NOT EXISTS s.t (a STRING, b BOOL, PRIMARY KEY (a, b))", "(create-table if-not-exists s.t (column a STRING) (column b BOOL) (primary-key (a b)))"},
		{
			"CREATE TABLE t (a UUID DEFAULT uuidv7(), n INT64 AUTO_INCREMENT, c STRING AS (body->>'c') STORED, d Nullable(TIMESTAMP), TENANT KEY (c), CONSTRAINT pk PRIMARY KEY (a), UNIQUE (n), CONSTRAINT positive CHECK (n > 0))",
			"(create-table t (column a UUID (default (call uuidv7))) (column n INT64 auto-increment) (column c STRING (stored (->> body 'c'))) (column d (NULLABLE TIMESTAMP)) (primary-key pk (a)) (unique (n)) (check positive (> n 0)) (tenant-key c))",
		},
		{"CREATE TABLE t (tenant STRING, key INT64, tenant key (tenant), PRIMARY KEY (key))", "(create-table t (column tenant STRING) (column key INT64) (primary-key (key)) (tenant-key tenant))"},
		{"CREATE TABLE t (a STRING, b STRING, TENANT KEY (a), PRIMARY KEY (a), TENANT KEY (b))", "(create-table t (column a STRING) (column b STRING) (primary-key (a)) (tenant-key a) (tenant-key b))"},
		{"CREATE TABLE if (if INT64, PRIMARY KEY (if))", "(create-table if (column if INT64) (primary-key (if)))"},
		{"CREATE TABLE t (id INT64, status STRING, index INT64, PRIMARY KEY (id), INDEX (status), index (index))", "(create-table t (column id INT64) (column status STRING) (column index INT64) (primary-key (id)) (index status) (index index))"},
		{"CREATE TABLE plans (id plan_id, shared BOOL, SHARED, PRIMARY KEY (id))", "(create-table plans (column id (named plan_id)) (column shared BOOL) (primary-key (id)) shared)"},
		{"CREATE TABLE tasks (id task_id, project_id app.project_id, milestone_no Nullable(INT64), link Nullable(STRING), PRIMARY KEY (id), LINK project (project_id) TO app.projects, LINK milestone (project_id, milestone_no) TO milestones)", "(create-table tasks (column id (named task_id)) (column project_id (named app.project_id)) (column milestone_no (NULLABLE INT64)) (column link (NULLABLE STRING)) (primary-key (id)) (link project (project_id) app.projects) (link milestone (project_id milestone_no) milestones))"},
		// CREATE APPEND ONLY TABLE, TIME INDEX, and TTL.
		{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, n INT64, TIME INDEX (at), INDEX (n), CHECK (n > 0))", "(create-append-only-table f (column at TIMESTAMP) (column n INT64) (check (> n 0)) (index n) (time-index at))"},
		{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, eid UUID, uid UUID, tags Array(STRING), TIME KEY (at), DEDUP KEY (eid), SUBJECT KEY (uid), INDEX (tags))", "(create-append-only-table f (column at TIMESTAMP) (column eid UUID) (column uid UUID) (column tags (ARRAY STRING)) (index tags) (time-key at) (dedup-key eid) (subject-key uid))"},
		{"SELECT date_trunc('day', at, 'Asia/Tokyo') AS d, count(*) FILTER (WHERE n > 0) FROM f GROUP BY d FILL FROM ? TO ? STEP '1 day' TIME ZONE 'Asia/Tokyo' ORDER BY d", "(query (select [(call date_trunc 'day' at 'Asia/Tokyo') as d, (call count * (filter (> n 0)))] (from f) (group-by d) (fill ?0 ?1 '1 day' (time-zone 'Asia/Tokyo'))) (order-by d))"},
		{"SELECT id, title FROM tasks WHERE project_id = $project_id AND OPTIONAL (status = $status) AND OPTIONAL (assignee_id IS NOT DISTINCT FROM $assignee_id) ORDER BY SWITCH $sort DEFAULT 'newest' WHEN 'newest' THEN created_at DESC WHEN 'due_soon' THEN due_date ASC NULLS LAST, priority DESC END", "(query (select [id, title] (from tasks) (where (and (= project_id $project_id) (optional (= status $status)) (optional (not-distinct-from assignee_id $assignee_id))))) (order-by-switch $sort (default 'newest') (when 'newest' created_at desc) (when 'due_soon' due_date nulls-last, priority desc)))"},
		{"UPDATE tasks SET OPTIONAL title = $title, OPTIONAL assignee_id = $assignee_id, updated_at = NOW() WHERE id = $id RETURNING id", "(update tasks (set (optional title = $title), (optional assignee_id = $assignee_id), updated_at = (call NOW)) (where (= id $id)) (returning [id]))"},
		{"UPDATE t SET optional = 1 WHERE optional = 2", "(update t (set optional = 1) (where (= optional 2)))"},
		{"SELECT optional, switch FROM t ORDER BY switch ASC", "(query (select [optional, switch] (from t)) (order-by switch))"},
		{"create append only table if not exists s.f (time TIMESTAMP, ttl INT64, time index (time)) ttl time + INTERVAL '1 day'", "(create-append-only-table if-not-exists s.f (column time TIMESTAMP) (column ttl INT64) (time-index time) (ttl (+ time (INTERVAL '1 day'))))"},
		{"CREATE TABLE t (id INT64, at TIMESTAMP, memo STRING TTL at + INTERVAL '30 days' SET '', PRIMARY KEY (id)) TTL at", "(create-table t (column id INT64) (column at TIMESTAMP) (column memo STRING (ttl (+ at (INTERVAL '30 days')) '')) (primary-key (id)) (ttl at))"},

		// DROP TABLE and DROP TRAIL.
		{"DROP TABLE t", "(drop-table t)"},
		{"drop table if exists s.t cascade;", "(drop-table if-exists s.t cascade)"},
		{"DROP TABLE if", "(drop-table if)"},
		{"DROP TRAIL audit_events", "(drop-trail audit_events)"},
		{"drop trail if exists s.audit_events cascade;", "(drop-trail if-exists s.audit_events cascade)"},
		{"CREATE TENANT TYPE IF NOT EXISTS account.customer_id AS UUID", "(create-tenant-type if-not-exists account.customer_id UUID)"},
		{"create tenant type tenant_id as string;", "(create-tenant-type tenant_id STRING)"},
		{"CREATE SCHEMA billing", "(create-schema billing)"},
		{"create schema if not exists billing;", "(create-schema if-not-exists billing)"},
		{"DROP SCHEMA billing", "(drop-schema billing)"},
		{"drop schema if exists billing cascade", "(drop-schema if-exists billing cascade)"},
		{"DROP SCHEMA if", "(drop-schema if)"},

		// EXPLAIN.
		{"EXPLAIN SELECT * FROM t WHERE a = ?", "(explain (query (select [*] (from t) (where (= a ?0)))))"},
		{"EXPLAIN ALTER TABLE t DROP COLUMN a", "(explain (alter-table t (drop-column a)))"},

		// Comments and white space.
		{"-- a comment\nSELECT /* one /* inside */ more */ 1 -- the end", "(query (select [1]))"},
		{"\t\r\n\f\vSELECT\n1\n;\n", "(query (select [1]))"},
	}
	for _, tt := range tests {
		parsed, err := Parse(tt.sql)
		if err != nil {
			t.Errorf("Parse(%q): %v", tt.sql, err)
			continue
		}
		if got := dump(parsed.Statement); got != tt.want {
			t.Errorf("%s:\n got %s\nwant %s", tt.sql, got, tt.want)
		}
	}
}

func TestParams(t *testing.T) {
	parsed, err := Parse("UPDATE t SET a = ? WHERE b = ? AND c IN (?, ?)")
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Params != 4 || parsed.NamedParams {
		t.Errorf("Params = %d NamedParams = %v, want 4 false", parsed.Params, parsed.NamedParams)
	}

	named, err := Parse("SELECT * FROM t WHERE a = $a AND OPTIONAL (b = $b)")
	if err != nil {
		t.Fatal(err)
	}
	if named.Params != 2 || !named.NamedParams {
		t.Errorf("Params = %d NamedParams = %v, want 2 true", named.Params, named.NamedParams)
	}

	for _, bad := range []string{
		"SELECT OPTIONAL (a = $a) FROM t",
		"SELECT * FROM t WHERE NOT OPTIONAL (a = $a)",
		"SELECT * FROM t WHERE OPTIONAL (a = $a) OR b = 1",
		"SELECT * FROM t WHERE (OPTIONAL (a = $a))",
		"SELECT * FROM t WHERE OPTIONAL (OPTIONAL (a = $a))",
		"SELECT * FROM t ORDER BY SWITCH ? WHEN 'a' THEN id END",
		"SELECT * FROM t ORDER BY SWITCH $s WHEN 'a' THEN id ELSE id DESC END",
	} {
		if _, err := Parse(bad); err == nil || err.Reason().Reason() != "SQL_SYNTAX" {
			t.Errorf("Parse(%q) = %v, want SQL_SYNTAX", bad, err)
		}
	}
}

func TestPositions(t *testing.T) {
	const sql = "SELECT a + ? FROM s.t WHERE \"b\" = 'x'"
	parsed, err := Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	q := parsed.Statement.(*Query)
	s := q.Selects[0]
	add := s.Items[0].Expr.(*Fold)
	where := s.Where.(*Binary)
	for _, tt := range []struct {
		node Node
		want string
	}{
		{q, "SELECT"},
		{add, "a + ?"},
		{add.Steps[0].Y, "?"},
		{s.From.First, "s.t"},
		{where.L, `"b"`},
		{where.R, "'x'"},
	} {
		if got := tt.node.Pos(); got < 0 || got+len(tt.want) > len(sql) || sql[got:got+len(tt.want)] != tt.want {
			t.Errorf("%T at %d, want the offset of %q", tt.node, got, tt.want)
		}
	}
}

func TestStatementErrors(t *testing.T) {
	tests := []struct {
		sql     string
		offset  int
		message string
	}{
		{"", 0, "expected a statement, found the end of the statement"},
		{";", 0, "expected a statement, found ';'"},
		{"FOO", 0, "expected a statement, found a name"},
		{"'secret'", 0, "expected a statement, found a string literal"},
		{"CREATE FOO", 7, "expected the kind of the statement, found a name"},
		{"ALTER TOKEN x", 6, "expected the kind of the statement, found a name"},
		{"SELECT", 6, "expected an expression, found the end of the statement"},
		{"SELECT * FROM", 13, "expected the name of a table, found the end of the statement"},
		{"SELECT * FROM t u", 16, "expected the end of the statement, found a name"},
		{"SELECT * FROM a, b", 15, "expected the end of the statement, found ','"},
		{"SELECT * FROM a, unnest", 15, "expected the end of the statement, found ','"},
		{"SELECT * FROM a, f(x)", 15, "expected the end of the statement, found ','"},
		{"SELECT * FROM a JOIN b ON a.x = b.x", 16, "expected the end of the statement, found a reserved word"},
		{"SELECT * FROM a INNER JOIN b ON TRUE", 16, "expected the end of the statement, found a reserved word"},
		{"SELECT * FROM a LEFT JOIN b ON TRUE", 16, "expected the end of the statement, found a reserved word"},
		{"SELECT * FROM a CROSS JOIN b", 16, "expected the end of the statement, found a reserved word"},
		{"SELECT * FROM a, unnest(a.x), unnest(a.y)", 28, "expected the end of the statement, found ','"},
		{"SELECT * FROM a, unnest(ARRAY(SELECT b FROM b))", 17, "unnest after a comma in FROM takes no subquery"},
		{"SELECT * FROM a, unnest((SELECT b FROM b))", 17, "unnest after a comma in FROM takes no subquery"},
		{"SELECT * FROM a, unnest(CASE WHEN EXISTS (SELECT 1) THEN a.x END)", 17, "unnest after a comma in FROM takes no subquery"},
		{"SELECT * FROM a RIGHT JOIN b ON TRUE", 16, "expected the end of the statement, found a name"},
		{"SELECT * FROM a FULL OUTER JOIN b ON TRUE", 16, "expected the end of the statement, found a name"},
		{"CREATE TABLE t (g STRING, PRIMARY KEY (g)) TENANT BY g", 43, "expected the end of the statement, found a name"},
		{"CREATE TABLE t (g STRING, h STRING, TENANT KEY (g, h), PRIMARY KEY (g))", 49, "expected ')', found ','"},
		{"SELECT * FROM t ORDER a", 22, "expected BY, found a name"},
		{"SELECT * FROM t ORDER BY a NULLS", 32, "expected FIRST or LAST, found the end of the statement"},
		{"SELECT * FROM t ORDER BY a NULLS DESC", 33, "expected FIRST or LAST, found a reserved word"},
		{"SELECT * FROM t LIMIT 10 OFFSET 5", 25, "expected the end of the statement, found a reserved word"},
		{"SELECT * FROM t ORDER BY a OFFSET 1", 27, "expected the end of the statement, found a reserved word"},
		{"SELECT * FROM t OFFSET 1", 16, "expected the end of the statement, found a reserved word"},
		{"SELECT (SELECT 1 OFFSET 1)", 17, "expected ')', found a reserved word"},
		{"SELECT * FROM t WHERE a IN (SELECT b FROM u LIMIT 1 OFFSET 1)", 52, "expected ')', found a reserved word"},
		{"SELECT * FROM t WHERE EXISTS (SELECT 1 OFFSET 1)", 39, "expected ')', found a reserved word"},
		{"WITH c AS (SELECT 1 LIMIT 1 OFFSET 1) SELECT * FROM c", 28, "expected ')', found a reserved word"},
		{"SELECT a FROM t OFFSET 1 UNION ALL SELECT b FROM u", 16, "expected the end of the statement, found a reserved word"},
		{"SELECT a FROM t UNION ALL SELECT b FROM u ORDER BY a LIMIT 1 OFFSET 1", 61, "expected the end of the statement, found a reserved word"},
		{"INSERT INTO t (a) SELECT a FROM u LIMIT 1 OFFSET 1", 42, "expected the end of the statement, found a reserved word"},
		{"EXPLAIN SELECT * FROM t LIMIT 1 OFFSET 1", 32, "expected the end of the statement, found a reserved word"},
		{"SELECT offset FROM t", 7, "expected an expression, found a reserved word"},
		{"SELECT 1 AS offset", 12, "expected a name after AS, found a reserved word"},
		{"CREATE TABLE offset (a INT64, PRIMARY KEY (a))", 13, "expected the name of a table, found a reserved word"},
		{"SELECT a b FROM t", 9, "expected the end of the statement, found a name"},
		{"SELECT * FROM (SELECT 1)", 14, "expected the name of a table, found '('"},
		{"WITH x AS (SELECT 1)", 20, "expected SELECT, found the end of the statement"},
		{"INSERT t VALUES (1)", 7, "expected INTO, found a name"},
		{"INSERT INTO t VALUES (1)", 14, "expected the list of the columns that the INSERT writes, found a name; an INSERT names its columns after the name of the table"},
		{"INSERT INTO t SELECT 1", 14, "expected the list of the columns that the INSERT writes, found a reserved word; an INSERT names its columns after the name of the table"},
		{"INSERT INTO t (SELECT 1)", 14, "expected the list of the columns that the INSERT writes, found '('; an INSERT names its columns after the name of the table"},
		{"INSERT INTO t (a)", 17, "expected VALUES or a query, found the end of the statement"},
		{"INSERT INTO t (a) VALUES (1) ON CONFLICT DO SOMETHING", 44, "expected NOTHING or UPDATE, found a name"},
		{"INSERT INTO t (a) VALUES (1) ON DUPLICATE", 32, "expected CONFLICT, found a name"},
		{"UPDATE t a = 1", 9, "expected SET, found a name"},
		{"UPDATE t SET a == 1", 16, "expected an expression, found '='"},
		{"DELETE t", 7, "expected FROM, found a name"},
		{"DELETE FROM other(x)", 17, "expected the end of the statement, found '('"},
		{"DELETE FROM t WHERE a = 1 LIMIT 1", 26, "expected the end of the statement, found a reserved word"},
		{"DELETE FROM dead_letters(w) LIMIT", 33, "expected an expression, found the end of the statement"},
		{"CREATE TABLE t (a INT64 DEFAULT 1 AUTO_INCREMENT)", 34, "expected ')', found a name"},
		{"CREATE TABLE t (a INT64 AS (1))", 30, "expected STORED, found ')'"},
		{"CREATE TABLE t ()", 16, "expected the name of a column or a constraint, found ')'"},
		{"CREATE TABLE t (CONSTRAINT c FOREIGN KEY (a))", 29, "expected PRIMARY KEY, UNIQUE, or CHECK, found a name"},
		{"CREATE TABLE t (PRIMARY (a))", 24, "expected KEY, found '('"},
		{"CREATE TABLE t (a VARCHAR(255))", 18, "expected a type, found a name that is not a type"},
		{"CREATE TABLE prices (id INT64, link VARCHAR(255), PRIMARY KEY (id))", 36, "expected a type, found a name that is not a type"},
		{"CREATE TABLE t (id INT64, PRIMARY KEY (id), LINK array (id) TO t)", 49, "expected the name of a link, found a reserved word"},
		{"CREATE TABLE t (id INT64, PRIMARY KEY (id), LINK parent (offset) TO t)", 57, "expected the name of a column, found a reserved word"},
		{"SELECT * FROM unnest(a) AS u(x INT64, y)", 39, "the columns of unnest have types, all of them or none"},
		{"SELECT * FROM unnest(?) AS u(a INT64), unnest(a)", 37, "expected the end of the statement, found ','"},
		{"SELECT * FROM t, unnest(t.a) AS u(x)", 33, "expected the end of the statement, found '('"},
		{"CREATE TABLE t (a INT64, PRIMARY KEY (a)) TENANT KEY (a) SHARED", 57, "expected the end of the statement, found a name"},
		{"CREATE APPEND ONLY TABLE t (ts TIMESTAMP, TIME KEY (ts)) SHARED", 57, "expected the end of the statement, found a name"},
		{"CREATE TRAIL t (ts TIMESTAMP, TIME KEY (ts)) SHARED", 45, "expected the end of the statement, found a name"},
		{"CREATE TRAIL", 12, "expected the name of a trail, found the end of the statement"},
		{"DROP TRAIL", 10, "expected the name of a trail, found the end of the statement"},
		{"TRUNCATE TRAIL", 14, "expected the name of a trail, found the end of the statement"},
		{"CREATE TABLE t (a INT64, PRIMARY KEY (a)) WITH (max_age = '7 days')", 42, "expected the end of the statement, found a reserved word"},
		{"SELECT (CROSS TENANT SELECT 1)", 8, "expected an expression, found a reserved word"},
		{"CROSS TENANT EXCLUDING SELECT * FROM invoices", 23, "expected FENCED, found a reserved word"},
		{"CREATE OR REPLACE TOKEN ISSUER company_auth (jwks_url = 'x')", 7, "expected the kind of the statement, found a reserved word"},
		{"CREATE TABLE t (a INT64, PRIMARY KEY (a), CONSTRAINT c INDEX (a))", 55, "expected PRIMARY KEY, UNIQUE, or CHECK, found a name"},
		{"CREATE TABLE t (a INT64, b INT64, PRIMARY KEY (a), INDEX (a, b))", 59, "expected ')', found ','"},
		{"CREATE TABLE t (a INT64, b INT64, PRIMARY KEY (a), INDEX (b DESC))", 60, "expected ')', found a reserved word"},
		{"CREATE TABLE t (a INT64, b INT64, PRIMARY KEY (a), INDEX (b ASC))", 60, "expected ')', found a reserved word"},
		{"CREATE TABLE t (a INT64, PRIMARY KEY (a), INDEX ())", 49, "expected the name of a column, found ')'"},
		{"CREATE INDEX i ON t (a)", 7, "expected the kind of the statement, found a name"},
		{"ALTER INDEX i ON t REBUILD", 6, "expected the kind of the statement, found a name"},
		{"DROP INDEX i ON t", 5, "expected the kind of the statement, found a name"},
		{"DROP TABLE", 10, "expected the name of a table, found the end of the statement"},
		{"DROP TABLE t RESTRICT", 13, "expected the end of the statement, found a name"},
		{"CREATE SCHEMA", 13, "expected the name of a namespace, found the end of the statement"},
		{"CREATE SCHEMA a.b", 15, "expected the end of the statement, found '.'"},
		{"CREATE SCHEMA IF EXISTS a", 17, "expected the end of the statement, found a name"},
		{"DROP SCHEMA", 11, "expected the name of a namespace, found the end of the statement"},
		{"DROP SCHEMA a RESTRICT", 14, "expected the end of the statement, found a name"},
		{"TRUNCATE TABLE", 14, "expected the name of a table, found the end of the statement"},
		{"TRUNCATE TABLE t FOR TENANT 'a'", 17, "expected the end of the statement, found a reserved word"},
		{"TRUNCATE TABLE t CASCADE", 17, "expected the end of the statement, found a name"},
		{"PURGE TENANT FORCE 'a'", 19, "expected the end of the statement, found a string literal"},
		{"PURGE TENANT FORCE KEEP OUTBOX DEDUP", 19, "expected the end of the statement, found a name"},
		{"PURGE TENANT 'a' 'b'", 17, "expected the end of the statement, found a string literal"},
	}
	for _, tt := range tests {
		checkError(t, tt.sql, "SQL_SYNTAX", tt.offset, tt.message)
	}
}

func TestMoreThanOneStatement(t *testing.T) {
	checkError(t, "SELECT 1; SELECT 2", "INVALID_REQUEST", 10, "the text has more than one statement; send each statement in its own step")
	checkError(t, "SELECT 1;;", "INVALID_REQUEST", 9, "the text has more than one statement; send each statement in its own step")
	checkError(t, "SELECT 1 SELECT 2", "SQL_SYNTAX", 9, "expected the end of the statement, found a reserved word")
}

func TestStatementKinds(t *testing.T) {
	tests := []struct {
		sql  string
		kind statements.Kind
	}{
		{"SELECT 1", statements.Select},
		{"WITH a AS (SELECT 1) SELECT * FROM a", statements.Select},
		{"EXPLAIN SELECT 1", statements.Explain},
		{"INSERT INTO t (a) VALUES (1)", statements.Insert},
		{"INSERT INTO dead_letters(w) (a) VALUES (1)", statements.Insert},
		{"INSERT INTO dead_letters (a) VALUES (1)", statements.Insert},
		{"UPDATE t SET a = 1", statements.Update},
		{"DELETE FROM t", statements.Delete},
		{"TRUNCATE TABLE t", statements.TruncateTable},
		{"EMIT INTO s TYPE 'a' PAYLOAD ?", statements.Emit},
		{"CANCEL ?", statements.Cancel},
		{"ACK ?", statements.Ack},
		{"NAK ? DELAY INTERVAL '10 minutes'", statements.Nak},
		{"TERM ? REASON 'invalid order'", statements.Term},
		{"REDRIVE CONSUMER w", statements.RedriveConsumer},
		{"DELETE FROM dead_letters(w)", statements.DeleteFromDeadLetters},
		{"DELETE FROM DEAD_LETTERS(w)", statements.DeleteFromDeadLetters},
		{"SEEK CONSUMER w TO EARLIEST", statements.SeekConsumer},
		{"TRUNCATE STREAM s", statements.TruncateStream},
		{"PURGE TENANT 'a'", statements.PurgeTenant},
		{"CREATE SCHEMA billing", statements.CreateSchema},
		{"DROP SCHEMA billing CASCADE", statements.DropSchema},
		{"CREATE TYPE task_id AS UUID", statements.CreateType},
		{"CREATE TENANT TYPE shop.shop_id AS UUID", statements.CreateType},
		{"DROP TYPE task_id", statements.DropType},
		{"CREATE TABLE t (a INT64, PRIMARY KEY (a))", statements.CreateTable},
		{"CREATE APPEND ONLY TABLE t (a TIMESTAMP, TIME INDEX (a))", statements.CreateAppendOnlyTable},
		{"CREATE APPEND ONLY TABLE t (at TIMESTAMP, TIME INDEX (at)) TTL INTERVAL '30 days'", statements.CreateAppendOnlyTable},
		{"CREATE TRAIL t (at TIMESTAMP, TIME KEY (at))", statements.CreateAppendOnlyTable},
		{"ALTER TABLE t DROP COLUMN a", statements.AlterTable},
		{"ALTER TRAIL t SET (max_age = '30 days')", statements.AlterTable},
		{"DROP TABLE t", statements.DropTable},
		{"DROP TRAIL t", statements.DropTable},
		{"TRUNCATE TRAIL t", statements.TruncateTable},
		{"CREATE STREAM s", statements.CreateStream},
		{"ALTER STREAM s SET (max_age = NULL)", statements.AlterStream},
		{"DROP STREAM IF EXISTS s", statements.DropStream},
		{"CREATE CONSUMER c ON s", statements.CreateConsumer},
		{"ALTER CONSUMER c SET (ack_wait = INTERVAL '1 minute')", statements.AlterConsumer},
		{"DROP CONSUMER c", statements.DropConsumer},
		{"CREATE ROLE r", statements.CreateRole},
		{"DROP ROLE r", statements.DropRole},
		{"GRANT SELECT ON t TO r", statements.Grant},
		{"REVOKE SELECT ON t FROM r", statements.Revoke},
		{"CREATE TOKEN app_key FOR ROLE app_server", statements.CreateToken},
		{"CREATE TOKEN issuer FOR ROLE app_server", statements.CreateToken},
		{"CREATE TOKEN app_key WITH (role = 'app_server', sha256 = 'x')", statements.CreateToken},
		{"CREATE TOKEN issuer WITH (role = 'app_server', sha256 = 'x')", statements.CreateToken},
		{"DROP TOKEN app_key", statements.DropToken},
		{"DROP TOKEN issuer", statements.DropToken},
		{"DROP TOKEN issuer;", statements.DropToken},
		{"CREATE TOKEN ISSUER company_auth (jwks_url = 'x')", statements.CreateTokenIssuer},
		{"CREATE TOKEN ISSUER company_auth FOR 'https://auth.example.com' WITH (jwks_url = 'x')", statements.CreateTokenIssuer},
		{"ALTER TOKEN ISSUER company_auth SET (audience = 'x')", statements.AlterTokenIssuer},
		{"DROP TOKEN ISSUER IF EXISTS company_auth", statements.DropTokenIssuer},
		{"PAUSE JOB ?", statements.PauseJob},
		{"RESUME JOB ?", statements.ResumeJob},
		{"KILL JOB ?", statements.KillJob},
		{"PAUSE CONSUMER c", statements.PauseConsumer},
		{"RESUME CONSUMER c", statements.ResumeConsumer},
		{"KILL QUERY ?", statements.KillQuery},
		{"ALTER CLUSTER FINALIZE UPGRADE", statements.AlterCluster},
		{"BEGIN FOR TENANT 'tenant_42'", statements.Begin},
		{"commit", statements.Commit},
		{"ROLLBACK;", statements.Rollback},
	}
	seen := map[statements.Kind]bool{}
	for _, tt := range tests {
		parsed, err := Parse(tt.sql)
		if err != nil {
			t.Errorf("Parse(%q): %v", tt.sql, err)
			continue
		}
		k := parsed.Statement.Kind()
		if k != tt.kind {
			t.Errorf("Parse(%q) has the kind %s, want %s", tt.sql, k, tt.kind)
		}
		seen[k] = true
	}
	for _, k := range statements.All() {
		if !seen[k] {
			t.Errorf("no case has the kind %s", k)
		}
	}
}

// TestNodePositions checks that each kind of expression and statement
// begins at the offset that Pos returns.
func TestNodePositions(t *testing.T) {
	for _, sql := range []string{
		"1", "DATE '2026-01-15'", "?", "a.b", "-a", "NOT a", "a + b", "a AND b", "a IS NULL",
		"a BETWEEN 1 AND 2", "a IN (1)", "a LIKE 'x'", "CASE WHEN a THEN b END", "CAST(a AS INT64)",
		"f(a)", "EXISTS (SELECT 1)", "(SELECT 1)", "ARRAY[1]", "a[1]", "STRUCT(1)", "MAP[1 => 2]",
	} {
		if got := parseExpr(t, sql).Pos(); got != len("SELECT ") {
			t.Errorf("%s begins at %d, want %d", sql, got, len("SELECT "))
		}
	}
	for _, sql := range []string{
		"SELECT 1", "INSERT INTO t (a) VALUES (1)", "UPDATE t SET a = 1", "DELETE FROM t",
		"CREATE TABLE t (a INT64)", "DROP TABLE t", "EXPLAIN SELECT 1", "TRUNCATE TABLE t",
		"PURGE TENANT 'a'",
	} {
		parsed, err := Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		if got := parsed.Statement.Pos(); got != 0 {
			t.Errorf("%s begins at %d, want 0", sql, got)
		}
	}
	parsed, err := Parse("SELECT * FROM s.t, unnest(a) AS u")
	if err != nil {
		t.Fatal(err)
	}
	from := parsed.Statement.(*Query).Selects[0].From
	if from.First.Pos() != 14 || from.Unnest.Pos() != 19 {
		t.Errorf("the tables begin at %d and %d, want 14 and 19", from.First.Pos(), from.Unnest.Pos())
	}
	ct, err := Parse("CREATE TABLE t (a Nullable(INT64))")
	if err != nil {
		t.Fatal(err)
	}
	if typ := ct.Statement.(*CreateTable).Columns[0].Type; typ.Pos() != 18 || typ.Elem.Pos() != 27 {
		t.Errorf("the types begin at %d and %d, want 18 and 27", typ.Pos(), typ.Elem.Pos())
	}
}

// The texts of the expressions of DEFAULT, AS (...) STORED, and CHECK are
// the bytes of the statement from their first token to the end of their
// last token, without the spaces and the comments around them. Each text
// parses with ParseExpression to the same expression.
func TestTheExpressionsOfATableKeepTheirText(t *testing.T) {
	parsed, err := Parse("CREATE TABLE t (a INT64 DEFAULT  1 +  2 , b INT64 AS ( a * \"x\" -- why\n) STORED, CHECK (\n\tcoalesce(a, 0) > 0 /* not */ ), PRIMARY KEY (a))")
	if err != nil {
		t.Fatal(err)
	}
	ct := parsed.Statement.(*CreateTable)
	for _, c := range []struct {
		name string
		x    Expr
		text string
		want string
	}{
		{"DEFAULT", ct.Columns[0].Default, ct.Columns[0].DefaultText, "1 +  2"},
		{"AS (...) STORED", ct.Columns[1].Generated, ct.Columns[1].GeneratedText, `a * "x"`},
		{"CHECK", ct.Constraints[0].Check, ct.Constraints[0].CheckText, "coalesce(a, 0) > 0"},
	} {
		if c.text != c.want {
			t.Errorf("the text of %s is %q, want %q", c.name, c.text, c.want)
		}
		x, err := ParseExpression(c.text)
		if err != nil {
			t.Errorf("ParseExpression(%q): %v", c.text, err)
			continue
		}
		if got, want := dump(x), dump(c.x); got != want {
			t.Errorf("ParseExpression(%q) = %s, want %s", c.text, got, want)
		}
	}
}

// ParseExpression refuses text that is no expression alone, with the
// offset of the error in the text.
func TestParseExpressionRefusesTextThatIsNoExpression(t *testing.T) {
	for _, c := range []struct {
		text    string
		offset  int
		message string
	}{
		{"", 0, "expected an expression, found the end of the statement"},
		{"a > 0)", 5, "expected the end of the expression, found ')'"},
		{"a > 0; SELECT 1", 5, "expected the end of the expression, found ';'"},
		{"a >", 3, "expected an expression, found the end of the statement"},
		{"'\xff'", 1, "the expression has a byte that is not valid UTF-8"},
	} {
		_, err := ParseExpression(c.text)
		if err == nil {
			t.Errorf("ParseExpression(%q): no error", c.text)
			continue
		}
		if off, _ := err.Offset(); err.Reason().Reason() != "SQL_SYNTAX" || off != c.offset || err.Error() != c.message {
			t.Errorf("ParseExpression(%q) failed with %s at %d: %q; want SQL_SYNTAX at %d: %q", c.text, err.Reason().Reason(), off, err.Error(), c.offset, c.message)
		}
	}
	if _, err := ParseExpression(strings.Repeat("1", MaxStatementBytes+1)); err == nil || err.Reason().Reason() != "INVALID_VALUE" {
		t.Errorf("ParseExpression of %d bytes = %v, want INVALID_VALUE", MaxStatementBytes+1, err)
	}
}

func TestCreateAndDropTypeSyntax(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{"CREATE TYPE task_id AS UUID", "(create-type task_id UUID)"},
		{"CREATE TYPE IF NOT EXISTS billing.amount AS DECIMAL(12, 2)", "(create-type if-not-exists billing.amount (DECIMAL 12 2))"},
		{"CREATE TYPE ts AS TIMESTAMP('Asia/Tokyo')", "(create-type ts (TIMESTAMP 'Asia/Tokyo'))"},
		{"CREATE TYPE if AS INT64", "(create-type if INT64)"},
		{"CREATE TYPE b AS a", "(create-type b (named a))"},
		{"DROP TYPE task_id", "(drop-type task_id)"},
		{"DROP TYPE IF EXISTS billing.amount", "(drop-type if-exists billing.amount)"},
		{"DROP TYPE IF EXISTS billing.amount CASCADE", "(drop-type if-exists billing.amount cascade)"},
		{"DROP TYPE if", "(drop-type if)"},
		{"EXPLAIN CREATE TYPE task_id AS UUID", "(explain (create-type task_id UUID))"},
	} {
		parsed, err := Parse(tc.sql)
		if err != nil {
			t.Errorf("Parse(%q): %v", tc.sql, err)
			continue
		}
		if got := dump(parsed.Statement); got != tc.want {
			t.Errorf("Parse(%q) = %s, want %s", tc.sql, got, tc.want)
		}
	}

	for _, bad := range []string{
		"CREATE TYPE",
		"CREATE TYPE task_id",
		"CREATE TYPE task_id AS",
		"CREATE TYPE IF task_id AS INT64",
		"CREATE TYPE task_id INT64",
		"CREATE TYPE task_id AS INT64 EXTRA",
		"DROP TYPE",
		"DROP TYPE IF EXISTS",
		"DROP TYPE task_id RESTRICT",
	} {
		if parsed, err := Parse(bad); err == nil {
			t.Errorf("Parse(%q) = %s, want syntax error", bad, dump(parsed.Statement))
		}
	}
}
