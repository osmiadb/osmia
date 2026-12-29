package syntax

import (
	"slices"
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
		{"SELECT a FROM t LIMIT $p1", "(query (select [a] (from t)) (limit $p1))"},
		{"SELECT * FROM t ORDER BY a NULLS FIRST, b DESC nulls last, c ASC NULLS LAST", "(query (select [*] (from t)) (order-by a nulls-first, b desc nulls-last, c nulls-last))"},
		{"SELECT a FROM t UNION SELECT b FROM u UNION ALL SELECT c FROM v ORDER BY a", "(query (select [a] (from t)) union (select [b] (from u)) union-all (select [c] (from v)) (order-by a))"},
		{"WITH x AS (SELECT 1), y AS (SELECT a FROM x) SELECT * FROM y", "(query (with x (query (select [1]))) (with y (query (select [a] (from x)))) (select [*] (from y)))"},
		{"SELECT * FROM unnest(tags) AS tag", "(query (select [*] (from (func unnest tags as tag))))"},
		{"SELECT * FROM unnest($p1) AS u(a, b)", "(query (select [*] (from (func unnest $p1 as u (a b)))))"},
		{"SELECT * FROM unnest($p1) AS u(a workspace_id, b INT64)", "(query (select [*] (from (func unnest $p1 as u ((a (named workspace_id)) (b INT64))))))"},
		{"SELECT * FROM t, UNNEST(t.tags) AS tag", "(query (select [*] (from t (func UNNEST t.tags as tag))))"},
		{"SELECT * FROM dead_letters(email_worker)", "(query (select [*] (from (func dead_letters email_worker))))"},
		{`SELECT "select" FROM "from"`, `(query (select ["select"] (from "from")))`},

		// INSERT.
		{"INSERT INTO t (a, n) VALUES (1, 'a')", "(insert t (columns a n) (values 1 'a'))"},
		{"INSERT INTO t (a, b) VALUES (1, 2), ($p1, $p2)", "(insert t (columns a b) (values 1 2) (values $p1 $p2))"},
		{"INSERT INTO s.t (a) SELECT a FROM u", "(insert s.t (columns a) (query (select [a] (from u))))"},
		{"INSERT INTO t (a, n) SELECT * FROM u", "(insert t (columns a n) (query (select [*] (from u))))"},
		{"INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING", "(insert t (columns a) (values 1) (on-conflict nothing))"},
		{"INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET b = excluded.b, c = 1 WHERE t.c < 5 RETURNING b, *", "(insert t (columns a) (values 1) (on-conflict (a) (set b = excluded.b, c = 1) (where (< t.c 5))) (returning [b, *]))"},
		{"INSERT INTO t (a) VALUES (1), (2) ON ROW ERROR SKIP RETURNING a", "(insert t (columns a) (values 1) (values 2) on-row-error-skip (returning [a]))"},
		{"INSERT INTO t (a) SELECT u.a FROM unnest($rows) AS u(a INT64) ON CONFLICT (a) DO UPDATE SET a = excluded.a ON ROW ERROR SKIP RETURNING a", "(insert t (columns a) (query (select [u.a] (from (func unnest $rows as u ((a INT64)))))) (on-conflict (a) (set a = excluded.a)) on-row-error-skip (returning [a]))"},
		{"INSERT INTO dead_letters(w) (a) VALUES (1) ON ROW ERROR SKIP RETURNING _event_id", "(insert (dead-letters w) (columns a) (values 1) on-row-error-skip (returning [_event_id]))"},
		{"INSERT INTO row (error, skip) VALUES ($row, $error) ON ROW ERROR SKIP RETURNING skip", "(insert row (columns error skip) (values $row $error) on-row-error-skip (returning [skip]))"},
		{"START JOB INSERT INTO t (a) SELECT a FROM u ON CONFLICT (a) DO NOTHING", "(start-job (insert t (columns a) (query (select [a] (from u))) (on-conflict (a) nothing)))"},

		// UPDATE.
		{"UPDATE t SET a = 1", "(update t (set a = 1))"},
		{"update t set a = a + 1, b = $p1 where id = $p2 returning a", "(update t (set a = (+ a 1), b = $p1) (where (= id $p2)) (returning [a]))"},
		{"START JOB UPDATE t SET a = 1 WHERE b IS NULL", "(start-job (update t (set a = 1) (where (is-null b))))"},
		{"START JOB UPDATE t SET a = 1 WHERE b IN (1)", "(start-job (update t (set a = 1) (where (in b 1))))"},

		// DELETE.
		{"DELETE FROM t", "(delete t)"},
		{"DELETE FROM s.t WHERE a = 1 RETURNING *", "(delete s.t (where (= a 1)) (returning [*]))"},
		{"START JOB DELETE FROM t WHERE a < NOW() - INTERVAL '90 days'", "(start-job (delete t (where (< a (- (call NOW) (INTERVAL '90 days'))))))"},
		{"DELETE FROM dead_letters(w) WHERE type = 'x' RETURNING id", "(delete (dead-letters w) (where (= type 'x')) (returning [id]))"},
		{"DELETE FROM dead_letters(w) WHERE type = 'x' LIMIT $p1 RETURNING id", "(delete (dead-letters w) (where (= type 'x')) (limit $p1) (returning [id]))"},
		{"delete from dead_letters(w) limit 100", "(delete (dead-letters w) (limit 100))"},

		// TRUNCATE TABLE.
		{"TRUNCATE TABLE t", "(truncate-table t)"},
		{"truncate table s.t;", "(truncate-table s.t)"},

		// PURGE TENANT.
		{"PURGE TENANT", "(purge-tenant)"},
		{"purge tenant force;", "(purge-tenant force)"},

		// FENCE TENANT and UNFENCE TENANT.
		{"FENCE TENANT", "(fence-tenant)"},
		{"fence tenant force;", "(fence-tenant force)"},
		{"FENCE TENANT REPLACE $fence_id", "(fence-tenant (replace $fence_id))"},
		{"FENCE TENANT REPLACE CAST('0190d9a0-0000-7000-8000-000000000000' AS UUID)", "(fence-tenant (replace (cast '0190d9a0-0000-7000-8000-000000000000' UUID)))"},
		{"UNFENCE TENANT", "(unfence-tenant)"},
		{"unfence tenant force;", "(unfence-tenant force)"},

		// SET AUTO_INCREMENT.
		{"SET AUTO_INCREMENT ON invoices (id) = 1050", "(set-auto-increment invoices id 1050)"},
		{"set auto_increment on billing.invoices (\"id\") = $last + 1;", "(set-auto-increment billing.invoices \"id\" (+ $last 1))"},
		{"EXPLAIN SET AUTO_INCREMENT ON t (n) = $p1", "(explain (set-auto-increment t n $p1))"},

		// CREATE TABLE.
		{"CREATE TABLE t (id INT64, PRIMARY KEY (id))", "(create-table t (column id INT64) (primary-key (id)))"},
		{"CREATE TABLE t (id INT64, plan_id INT64, PRIMARY KEY (id), LINK plan (plan_id) TO plans ENFORCED)", "(create-table t (column id INT64) (column plan_id INT64) (primary-key (id)) (link plan (plan_id) plans enforced))"},
		{"CREATE TABLE t (tenant_id workspace_id, id UUID, PRIMARY KEY (id)) TENANT KEY (tenant_id)", "(create-table t (column tenant_id (named workspace_id)) (column id UUID) (primary-key (id)) (tenant-key tenant_id))"},
		{"CREATE TABLE plans (id plan_id, PRIMARY KEY (id)) SHARED", "(create-table plans (column id (named plan_id)) (primary-key (id)) shared)"},
		{"CREATE TABLE sessions (tenant_id workspace_id, id UUID, expires_at TIMESTAMP, memo Nullable(STRING) TTL (expires_at + INTERVAL '30 days') SET NULL, PRIMARY KEY (id), TTL (expires_at)) TENANT KEY (tenant_id)", "(create-table sessions (column tenant_id (named workspace_id)) (column id UUID) (column expires_at TIMESTAMP) (column memo (NULLABLE STRING) (ttl (+ expires_at (INTERVAL '30 days')) NULL)) (primary-key (id)) (tenant-key tenant_id) (ttl expires_at))"},
		{"CREATE TABLE attachments (id UUID, bucket STRING, PRIMARY KEY (id), ON DELETE EMIT INTO cleanup, ON DELETE del_blob EMIT INTO audit.blobs (bucket) VALUES (bucket) ORDERING KEY (bucket) HEADERS (MAP['k' => 'v']) WHERE (bucket <> ''))", "(create-table attachments (column id UUID) (column bucket STRING) (primary-key (id)) (on-delete (emit-into cleanup)) (on-delete del_blob (emit-into audit.blobs) (bucket) (values bucket) (ordering-key bucket) (headers (map (=> 'k' 'v'))) (where (!= bucket ''))))"},
		{"CREATE TABLE trail (trail STRING, PRIMARY KEY (trail))", "(create-table trail (column trail STRING) (primary-key (trail)))"},
		{"CROSS TENANT SELECT * FROM invoices", "(query cross-tenant (select [*] (from invoices)))"},
		{"CROSS TENANT EXCLUDING FENCED SELECT * FROM invoices", "(query cross-tenant excluding-fenced (select [*] (from invoices)))"},
		{"EXPLAIN CROSS TENANT SELECT * FROM invoices", "(explain (query cross-tenant (select [*] (from invoices))))"},
		{"EXPLAIN CROSS TENANT EXCLUDING FENCED SELECT * FROM invoices", "(explain (query cross-tenant excluding-fenced (select [*] (from invoices))))"},
		{"DELETE FROM dead_letters(billing_worker) AS d WHERE d._event_id = $id LIMIT 10", "(delete (dead-letters billing_worker as d) (where (= d._event_id $id)) (limit 10))"},
		{"CREATE TABLE IF NOT EXISTS s.t (a STRING, b BOOL, PRIMARY KEY (a, b))", "(create-table if-not-exists s.t (column a STRING) (column b BOOL) (primary-key (a b)))"},
		{
			"CREATE TABLE t (a UUID DEFAULT uuidv7(), n INT64 AUTO_INCREMENT, c STRING AS (body->>'c') STORED, d Nullable(TIMESTAMP), CONSTRAINT pk PRIMARY KEY (a), UNIQUE (n), CONSTRAINT positive CHECK (n > 0)) TENANT KEY (c)",
			"(create-table t (column a UUID (default (call uuidv7))) (column n INT64 auto-increment) (column c STRING (stored (->> body 'c'))) (column d (NULLABLE TIMESTAMP)) (primary-key pk (a)) (unique (n)) (check positive (> n 0)) (tenant-key c))",
		},
		{"CREATE TABLE t (tenant STRING, key INT64, PRIMARY KEY (key)) tenant key (tenant)", "(create-table t (column tenant STRING) (column key INT64) (primary-key (key)) (tenant-key tenant))"},
		{"CREATE TABLE t (tenant STRING, shared INT64, PRIMARY KEY (shared))", "(create-table t (column tenant STRING) (column shared INT64) (primary-key (shared)))"},
		{"CREATE TABLE if (if INT64, PRIMARY KEY (if))", "(create-table if (column if INT64) (primary-key (if)))"},
		{"CREATE TABLE t (id INT64, status STRING, index INT64, PRIMARY KEY (id), INDEX (status), index (index))", "(create-table t (column id INT64) (column status STRING) (column index INT64) (primary-key (id)) (index status) (index index))"},
		{"CREATE TABLE plans (id plan_id, shared BOOL, PRIMARY KEY (id)) shared", "(create-table plans (column id (named plan_id)) (column shared BOOL) (primary-key (id)) shared)"},
		{"CREATE TABLE tasks (id task_id, project_id app.project_id, milestone_no Nullable(INT64), link Nullable(STRING), PRIMARY KEY (id), LINK project (project_id) TO app.projects, LINK milestone (project_id, milestone_no) TO milestones)", "(create-table tasks (column id (named task_id)) (column project_id (named app.project_id)) (column milestone_no (NULLABLE INT64)) (column link (NULLABLE STRING)) (primary-key (id)) (link project (project_id) app.projects) (link milestone (project_id milestone_no) milestones))"},
		{"SELECT date_trunc('day', at, 'Asia/Tokyo') AS d, count(*) FILTER (WHERE n > 0) FROM f GROUP BY d FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 'Asia/Tokyo' ORDER BY d", "(query (select [(call date_trunc 'day' at 'Asia/Tokyo') as d, (call count * (filter (> n 0)))] (from f) (group-by d) (fill $p1 $p2 '1 day' (time-zone 'Asia/Tokyo'))) (order-by d))"},
		{"SELECT id, title FROM tasks WHERE project_id = $project_id AND OPTIONAL (status = $status) AND OPTIONAL (assignee_id IS NOT DISTINCT FROM $assignee_id) ORDER BY SWITCH $sort DEFAULT 'newest' WHEN 'newest' THEN created_at DESC WHEN 'due_soon' THEN due_date ASC NULLS LAST, priority DESC END", "(query (select [id, title] (from tasks) (where (and (= project_id $project_id) (optional (= status $status)) (optional (not-distinct-from assignee_id $assignee_id))))) (order-by-switch $sort (default 'newest') (when 'newest' created_at desc) (when 'due_soon' due_date nulls-last, priority desc)))"},
		{"UPDATE tasks SET OPTIONAL title = $title, OPTIONAL assignee_id = $assignee_id, updated_at = NOW() WHERE id = $id RETURNING id", "(update tasks (set (optional title = $title), (optional assignee_id = $assignee_id), updated_at = (call NOW)) (where (= id $id)) (returning [id]))"},
		{"UPDATE t SET optional = 1 WHERE optional = 2", "(update t (set optional = 1) (where (= optional 2)))"},
		{"SELECT optional, switch FROM t ORDER BY switch ASC", "(query (select [optional, switch] (from t)) (order-by switch))"},

		// DROP TABLE.
		{"DROP TABLE t", "(drop-table t)"},
		{"drop table if exists s.t cascade;", "(drop-table if-exists s.t cascade)"},
		{"DROP TABLE if", "(drop-table if)"},
		{"CREATE TENANT TYPE IF NOT EXISTS account.customer_id AS UUID", "(create-tenant-type if-not-exists account.customer_id UUID)"},
		{"create tenant type tenant_id as string;", "(create-tenant-type tenant_id STRING)"},
		{"CREATE SCHEMA billing", "(create-schema billing)"},
		{"create schema if not exists billing;", "(create-schema if-not-exists billing)"},
		{"DROP SCHEMA billing", "(drop-schema billing)"},
		{"drop schema if exists billing cascade", "(drop-schema if-exists billing cascade)"},
		{"DROP SCHEMA if", "(drop-schema if)"},

		// EXPLAIN.
		{"EXPLAIN SELECT * FROM t WHERE a = $p1", "(explain (query (select [*] (from t) (where (= a $p1)))))"},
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
	parsed, err := Parse("UPDATE t SET a = $p1 WHERE b = $p2 AND c IN ($p3, $p4)")
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Params != 4 || !slices.Equal(parsed.ParamNames, []string{"p1", "p2", "p3", "p4"}) {
		t.Errorf("Params = %d ParamNames = %v, want 4 [p1 p2 p3 p4]", parsed.Params, parsed.ParamNames)
	}

	named, err := Parse("SELECT * FROM t WHERE a = $b AND OPTIONAL (b = $a) AND c = $b")
	if err != nil {
		t.Fatal(err)
	}
	if named.Params != 3 || !slices.Equal(named.ParamNames, []string{"b", "a"}) {
		t.Errorf("Params = %d ParamNames = %v, want 3 [b a]", named.Params, named.ParamNames)
	}

	unparsed, err := Parse("PAUSE JOB $id || $suffix || $id")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(unparsed.ParamNames, []string{"id", "suffix"}) {
		t.Errorf("ParamNames of PAUSE JOB = %v, want [id suffix]", unparsed.ParamNames)
	}

	for _, bad := range []string{
		"SELECT OPTIONAL (a = $a) FROM t",
		"SELECT * FROM t WHERE NOT OPTIONAL (a = $a)",
		"SELECT * FROM t WHERE OPTIONAL (a = $a) OR b = 1",
		"SELECT * FROM t WHERE (OPTIONAL (a = $a))",
		"SELECT * FROM t WHERE OPTIONAL (OPTIONAL (a = $a))",
		"SELECT * FROM t WHERE OPTIONAL (a = $a AND EXISTS (SELECT 1 FROM u WHERE OPTIONAL (b = $b)))",
		"SELECT * FROM t GROUP BY a HAVING OPTIONAL (a IN (SELECT a FROM u GROUP BY a HAVING OPTIONAL (count(*) > $n)))",
		"UPDATE t SET OPTIONAL a = (SELECT max(b) FROM u WHERE OPTIONAL (b = $b)) WHERE c = 1",
		"SELECT * FROM t ORDER BY SWITCH ? WHEN 'a' THEN id END",
		"SELECT * FROM t ORDER BY SWITCH $s WHEN 'a' THEN id ELSE id DESC END",
		"SELECT * FROM t WHERE a = ?",
		"UPDATE t SET a = ? WHERE b = $b",
		"PAUSE JOB ?",
	} {
		if _, err := Parse(bad); err == nil || err.Reason().Reason() != "SQL_SYNTAX" {
			t.Errorf("Parse(%q) = %v, want SQL_SYNTAX", bad, err)
		}
	}
}

func TestPositions(t *testing.T) {
	const sql = "SELECT a + $p1 FROM s.t WHERE \"b\" = 'x'"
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
		{add, "a + $p1"},
		{add.Steps[0].Y, "$p1"},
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
		{"CREATE TABLE t (g STRING, h STRING, PRIMARY KEY (g)) TENANT KEY (g, h)", 66, "expected ')', found ','"},
		{"CREATE TABLE t (g STRING, h STRING, TENANT KEY (g), PRIMARY KEY (g))", 43, "expected a type, found a name that is not a type"},
		{"CREATE TABLE t (g STRING, SHARED, PRIMARY KEY (g))", 32, "expected a type, found ','"},
		{"CREATE TABLE t (g STRING, PRIMARY KEY (g)) TENANT KEY (g) TENANT KEY (g)", 58, "expected the end of the statement, found a name"},
		{"CREATE TABLE t (g STRING, PRIMARY KEY (g)) SHARED SHARED", 50, "expected the end of the statement, found a name"},
		{"CREATE TABLE t (g STRING, PRIMARY KEY (g)) SHARED TENANT KEY (g)", 50, "expected the end of the statement, found a name"},
		{"CREATE STREAM s (g STRING) SHARED", 27, "expected the end of the statement, found a name"},
		{"CREATE STREAM s (g STRING, TENANT KEY (g))", 34, "expected a type, found a name that is not a type"},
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
		{"INSERT INTO t (a) VALUES (1) ON ROW SKIP", 36, "expected ERROR, found a name"},
		{"INSERT INTO t (a) VALUES (1) ON ROW ERROR", 41, "expected SKIP, found the end of the statement"},
		{"INSERT INTO t (a) VALUES (1) ON ROW ERROR SKIP ON CONFLICT DO NOTHING", 47, "expected the end of the statement, found a reserved word"},
		{"UPDATE t a = 1", 9, "expected SET, found a name"},
		{"UPDATE t SET a == 1", 16, "expected an expression, found '='"},
		{"DELETE t", 7, "expected FROM, found a name"},
		{"DELETE FROM other(x)", 17, "expected the end of the statement, found '('"},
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
		{"SELECT * FROM unnest($p1) AS u(a INT64), unnest(a)", 39, "expected the end of the statement, found ','"},
		{"SELECT * FROM t, unnest(t.a) AS u(x)", 33, "expected the end of the statement, found '('"},
		{"CREATE TABLE t (a INT64, PRIMARY KEY (a)) TENANT KEY (a) SHARED", 57, "expected the end of the statement, found a name"},
		{"CREATE TABLE t (a INT64, PRIMARY KEY (a)) WITH (max_age = '7 days')", 42, "expected the end of the statement, found a reserved word"},
		{"CREATE APPEND ONLY TABLE t (ts TIMESTAMP, TIME INDEX (ts))", 7, "expected the kind of the statement, found a name"},
		{"CREATE TABLE t (ts TIMESTAMP, id INT64, PRIMARY KEY (id), TIME INDEX (ts))", 63, "expected a type, found a name that is not a type"},
		{"CREATE TABLE t (ts TIMESTAMP, id INT64, PRIMARY KEY (id), TIME KEY (ts))", 63, "expected a type, found a name that is not a type"},
		{"CREATE TABLE t (eid UUID, PRIMARY KEY (eid), DEDUP KEY (eid))", 51, "expected a type, found a name that is not a type"},
		{"CREATE TABLE t (uid UUID, PRIMARY KEY (uid), SUBJECT KEY (uid))", 53, "expected a type, found a name that is not a type"},
		{"CREATE TABLE t (a INT64, PRIMARY KEY (a)) TTL a", 42, "expected the end of the statement, found a name"},
		{"CREATE TRAIL t (ts TIMESTAMP, TIME KEY (ts))", 7, "expected the kind of the statement, found a name"},
		{"ALTER TRAIL t SET (max_age = '1 day')", 6, "expected the kind of the statement, found a name"},
		{"DROP TRAIL t", 5, "expected the kind of the statement, found a name"},
		{"TRUNCATE TRAIL t", 9, "expected the kind of the statement, found a name"},
		{"CREATE STREAM s (a INT64) WITH (max_age = '1 day') TTL a", 51, "expected the end of the statement, found a name"},
		{"SELECT (CROSS TENANT SELECT 1)", 8, "expected an expression, found a reserved word"},
		{"CROSS TENANT EXCLUDING SELECT * FROM invoices", 23, "expected FENCED, found a reserved word"},
		{"CREATE OR REPLACE TOKEN ISSUER company_auth (jwks_url = 'x')", 7, "expected the kind of the statement, found a reserved word"},
		{"CREATE TABLE t (a INT64, PRIMARY KEY (a), CONSTRAINT c INDEX (a))", 55, "expected PRIMARY KEY, UNIQUE, or CHECK, found a name"},
		{"CREATE TABLE t (a INT64, b INT64, PRIMARY KEY (a), INDEX (a, b))", 59, "expected ')', found ','"},
		{"CREATE TABLE t (a INT64, b INT64, PRIMARY KEY (a), INDEX (b DESC))", 60, "expected ')', found a reserved word"},
		{"CREATE TABLE t (a INT64, b INT64, PRIMARY KEY (a), INDEX (b ASC))", 60, "expected ')', found a reserved word"},
		{"CREATE TABLE t (a INT64, PRIMARY KEY (a), INDEX ())", 49, "expected the name of a column, found ')'"},
		{"CREATE TABLE t (a INT64, b TIMESTAMP('Asia/Tokyo'), PRIMARY KEY (a))", 36, "expected ')', found '('"},
		{"CREATE TYPE ts AS TIMESTAMP('UTC')", 27, "expected the end of the statement, found '('"},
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
		{"PURGE TENANT 'a'", 13, "expected the end of the statement, found a string literal"},
		{"PURGE TENANT $p1", 13, "expected the end of the statement, found a parameter"},
		{"PURGE TENANT tenant_id", 13, "expected the end of the statement, found a name"},
		{"FENCE TENANT REPLACE $p1 FORCE", 25, "expected the end of the statement, found a name"},
		{"FENCE TENANT FORCE REPLACE $p1", 19, "expected the end of the statement, found a name"},
		{"FENCE TENANT REPLACE", 20, "expected an expression, found the end of the statement"},
		{"FENCE TENANT 'a'", 13, "expected the end of the statement, found a string literal"},
		{"FENCE", 5, "expected the kind of the statement, found the end of the statement"},
		{"UNFENCE TENANT REPLACE $p1", 15, "expected the end of the statement, found a name"},
		{"UNFENCE TENANT FORCE 'a'", 21, "expected the end of the statement, found a string literal"},
		{"SET AUTO_INCREMENT invoices (id) = 1", 19, "expected ON, found a name"},
		{"SET AUTO_INCREMENT ON invoices = 1", 31, "expected '(', found '='"},
		{"SET AUTO_INCREMENT ON invoices (id, n) = 1", 34, "expected ')', found ','"},
		{"SET AUTO_INCREMENT ON invoices (id)", 35, "expected '=', found the end of the statement"},
		{"SET AUTO_INCREMENT ON invoices (id) = 1 FOR TENANT 'a'", 40, "expected the end of the statement, found a reserved word"},
		{"SET ROLE r", 4, "expected the kind of the statement, found a name"},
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
		{"INSERT INTO dead_letters(w) (a) VALUES (1)", statements.InsertIntoDeadLetters},
		{"INSERT INTO dead_letters (a) VALUES (1)", statements.Insert},
		{"UPDATE t SET a = 1", statements.Update},
		{"DELETE FROM t", statements.Delete},
		{"TRUNCATE TABLE t", statements.TruncateTable},
		{"EMIT INTO s (p) VALUES ($p1)", statements.Emit},
		{"CANCEL ON s RECEIPT $p1", statements.Cancel},
		{"ACK ON w $p1", statements.Ack},
		{"NAK ON w $p1 DELAY INTERVAL '10 minutes'", statements.Nak},
		{"TERM ON w $p1 REASON 'invalid order'", statements.Term},
		{"REDRIVE FROM dead_letters(w)", statements.RedriveFromDeadLetters},
		{"DELETE FROM dead_letters(w)", statements.DeleteFromDeadLetters},
		{"DELETE FROM DEAD_LETTERS(w)", statements.DeleteFromDeadLetters},
		{"SEEK CONSUMER w TO EARLIEST", statements.SeekConsumer},
		{"TRUNCATE STREAM s", statements.TruncateStream},
		{"PURGE TENANT", statements.PurgeTenant},
		{"FENCE TENANT REPLACE $p1", statements.FenceTenant},
		{"UNFENCE TENANT FORCE", statements.UnfenceTenant},
		{"SET AUTO_INCREMENT ON t (n) = 1", statements.SetAutoIncrement},
		{"CREATE SCHEMA billing", statements.CreateSchema},
		{"DROP SCHEMA billing CASCADE", statements.DropSchema},
		{"CREATE TYPE task_id AS UUID", statements.CreateType},
		{"CREATE TENANT TYPE shop.shop_id AS UUID", statements.CreateType},
		{"DROP TYPE task_id", statements.DropType},
		{"CREATE TABLE t (a INT64, PRIMARY KEY (a))", statements.CreateTable},
		{"ALTER TABLE t DROP COLUMN a", statements.AlterTable},
		{"DROP TABLE t", statements.DropTable},
		{"CREATE STREAM s", statements.CreateStream},
		{"ALTER STREAM s SET (max_age = NULL)", statements.AlterStream},
		{"DROP STREAM IF EXISTS s", statements.DropStream},
		{"CREATE QUEUE q", statements.CreateQueue},
		{"ALTER QUEUE q SET (max_deliver = 5)", statements.AlterQueue},
		{"DROP QUEUE q", statements.DropQueue},
		{"TRUNCATE QUEUE q", statements.TruncateQueue},
		{"TRIGGER SCHEDULE billing.daily_report", statements.TriggerSchedule},
		{"CREATE SCHEDULE s WITH (cron = '0 9 * * *')", statements.CreateSchedule},
		{"ALTER SCHEDULE s SET (max_inflight = 2)", statements.AlterSchedule},
		{"DROP SCHEDULE s", statements.DropSchedule},
		{"CREATE CONSUMER c ON s", statements.CreateConsumer},
		{"ALTER CONSUMER c SET (ack_wait = INTERVAL '1 minute')", statements.AlterConsumer},
		{"DROP CONSUMER c", statements.DropConsumer},
		{"CREATE ROLE r", statements.CreateRole},
		{"DROP ROLE r", statements.DropRole},
		{"GRANT SELECT ON TABLE t TO r", statements.Grant},
		{"REVOKE SELECT ON TABLE t FROM r", statements.Revoke},
		{"CREATE TOKEN app_key WITH (role = 'app_server', sha256 = 'x')", statements.CreateToken},
		{"CREATE TOKEN issuer WITH (role = 'app_server', sha256 = 'x')", statements.CreateToken},
		{"CREATE TOKEN issuer SET role = 'app_server', sha256 = 'x'", statements.CreateToken},
		{"ALTER TOKEN x SET (role = 'r')", statements.AlterToken},
		{"ALTER TOKEN app_key SET (expires_at = 'x')", statements.AlterToken},
		{"ALTER TOKEN issuer SET (role = 'r')", statements.AlterToken},
		{"ALTER TOKEN issuer SET role = 'r'", statements.AlterToken},
		{"DROP TOKEN app_key", statements.DropToken},
		{"DROP TOKEN issuer", statements.DropToken},
		{"DROP TOKEN \"issuer\"", statements.DropToken},
		{"DROP TOKEN issuer;", statements.DropToken},
		{"CREATE TOKEN ISSUER company_auth FOR 'https://auth.example.com' WITH (jwks_url = 'x')", statements.CreateTokenIssuer},
		{"CREATE TOKEN ISSUER set FOR 'https://auth.example.com' WITH (jwks_url = 'x')", statements.CreateTokenIssuer},
		{"CREATE TOKEN ISSUER set FOR 'https://auth.example.com' SET jwks_url = 'x'", statements.CreateTokenIssuer},
		{"ALTER TOKEN ISSUER company_auth SET (audience = 'x')", statements.AlterTokenIssuer},
		{"ALTER TOKEN ISSUER set SET (audience = 'a')", statements.AlterTokenIssuer},
		{"ALTER TOKEN ISSUER set SET audience = 'a'", statements.AlterTokenIssuer},
		{"DROP TOKEN ISSUER IF EXISTS company_auth", statements.DropTokenIssuer},
		{"START JOB UPDATE t SET a = 1", statements.StartJob},
		{"PAUSE JOB $p1", statements.PauseJob},
		{"RESUME JOB $p1", statements.ResumeJob},
		{"KILL JOB $p1", statements.KillJob},
		{"PAUSE CONSUMER c", statements.PauseConsumer},
		{"RESUME CONSUMER c", statements.ResumeConsumer},
		{"PAUSE QUEUE q", statements.PauseQueue},
		{"RESUME QUEUE q", statements.ResumeQueue},
		{"PAUSE SCHEDULE s", statements.PauseSchedule},
		{"RESUME SCHEDULE s", statements.ResumeSchedule},
		{"PAUSE OUTBOX", statements.PauseOutbox},
		{"RESUME OUTBOX", statements.ResumeOutbox},
		{"PAUSE BACKGROUND", statements.PauseBackground},
		{"RESUME BACKGROUND", statements.ResumeBackground},
		{"DROP OUTBOX TO GLOBAL", statements.DropOutbox},
		{"KILL QUERY $p1", statements.KillQuery},
		{"KILL WATCH $p1", statements.KillWatch},
		{"ALTER CLUSTER FINALIZE UPGRADE", statements.AlterCluster},
		{"BEGIN FOR TENANT 'tenant_42'", statements.Begin},
		{"commit", statements.Commit},
		{"ROLLBACK;", statements.Rollback},
		{"DEFER ON w $p1 DELAY INTERVAL '30 seconds'", statements.Defer},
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
		"1", "DATE '2026-01-15'", "$p1", "a.b", "-a", "NOT a", "a + b", "a AND b", "a IS NULL",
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
		"PURGE TENANT", "FENCE TENANT", "UNFENCE TENANT", "SET AUTO_INCREMENT ON t (n) = 1",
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
		{"CREATE TYPE ts AS TIMESTAMP", "(create-type ts TIMESTAMP)"},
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
