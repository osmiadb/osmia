package syntax

import "testing"

// parseExpr parses the expression of SELECT <sql>.
func parseExpr(t *testing.T, sql string) Expr {
	t.Helper()
	parsed, err := Parse("SELECT " + sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	q := parsed.Statement.(*Query)
	return q.Selects[0].Items[0].Expr
}

func TestExpressions(t *testing.T) {
	tests := []struct {
		sql, want string
	}{
		// Literals and operands.
		{"1", "1"},
		{"1.50", "1.50"},
		{".5", ".5"},
		{"1.5e2", "1.5e2"},
		{"2E-3", "2E-3"},
		{"'it''s'", "'it's'"},
		{"''", "''"},
		{`'a\b'`, `'a\b'`},
		{"X'DEADbeef'", "x'DEADbeef'"},
		{"x''", "x''"},
		{"TRUE", "TRUE"},
		{"false", "FALSE"},
		{"null", "NULL"},
		{"$x", "$x"},
		{"a", "a"},
		{"t.a", "t.a"},
		{"s.t.a", "s.t.a"},
		{`"Order"`, `"Order"`},
		{`"a""b"`, `"a\"b"`},
		{"Name", "Name"},
		{"UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", "(UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091')"},
		{"timestamp '2026-01-15T09:00:00+09:00'", "(TIMESTAMP '2026-01-15T09:00:00+09:00')"},
		{"DATE '2026-01-15'", "(DATE '2026-01-15')"},
		{"INTERVAL '30 minutes'", "(INTERVAL '30 minutes')"},
		{`JSON '{"a":1}'`, `(JSON '{"a":1}')`},
		// A type name without a string after it is a column.
		{"date", "date"},
		{"json + 1", "(+ json 1)"},

		// Arithmetic and its levels.
		{"1 + 2 * 3", "(+ 1 (* 2 3))"},
		{"(1 + 2) * 3", "(* (+ 1 2) 3)"},
		{"a - b - c", "(- (- a b) c)"},
		{"a / b % c * d", "(* (% (/ a b) c) d)"},
		{"-a * b", "(* (neg a) b)"},
		{"- -a", "(neg (neg a))"},
		{"-1", "(neg 1)"},
		{"a - -1", "(- a (neg 1))"},
		{"-a[1]", "(neg (index a 1))"},
		{"a || b || c", "(|| a b c)"},
		{"a || b + c", "(|| a (+ b c))"},
		{"(a || b) || c", "(|| (|| a b) c)"},

		// Comparisons, ranges, and NULL.
		{"a = b", "(= a b)"},
		{"a != b", "(!= a b)"},
		{"a <> b", "(!= a b)"},
		{"a <= b + 1", "(<= a (+ b 1))"},
		{"a >= b", "(>= a b)"},
		{"a BETWEEN 1 AND 2", "(between a 1 2)"},
		{"a NOT BETWEEN b + 1 AND c", "(not-between a (+ b 1) c)"},
		{"a BETWEEN 1 AND 2 AND b", "(and (between a 1 2) b)"},
		{"a IN (1, 2, $p1)", "(in a 1 2 $p1)"},
		{"a NOT IN (1)", "(not-in a 1)"},
		{"a IN (SELECT b FROM t)", "(in a (query (select [b] (from t))))"},
		{"(a, b) IN ((1, 2), (3, $p))", "(in (tuple a b) (tuple 1 2) (tuple 3 $p))"},
		{"(a, b) NOT IN (SELECT c, d FROM t)", "(not-in (tuple a b) (query (select [c, d] (from t))))"},
		{"((a, b)) IN ((1, 2))", "(in (tuple a b) (tuple 1 2))"},
		{"(a, (b, c))", "(tuple a (tuple b c))"},
		{"a LIKE 'x%'", "(like a 'x%')"},
		{"a NOT LIKE 'x!%' ESCAPE '!'", "(not-like a 'x!%' '!')"},
		{"a || b LIKE c", "(like (|| a b) c)"},
		{"a IS NULL", "(is-null a)"},
		{"a IS NOT NULL", "(not-is-null a)"},
		{"a IS DISTINCT FROM b", "(distinct-from a b)"},
		{"a IS NOT DISTINCT FROM b + 1", "(not-distinct-from a (+ b 1))"},
		{"a = b IS NULL", "(is-null (= a b))"},
		{"a BETWEEN 1 AND 2 = TRUE", "(= (between a 1 2) TRUE)"},
		{"a IN (1) = b", "(= (in a 1) b)"},

		// Logic. AND and OR chains are one node each.
		{"a AND b AND c", "(and a b c)"},
		{"a OR b OR c", "(or a b c)"},
		{"a AND b OR c AND d", "(or (and a b) (and c d))"},
		{"a OR b AND c", "(or a (and b c))"},
		{"NOT a = b", "(not (= a b))"},
		{"NOT a AND b", "(and (not a) b)"},
		{"NOT NOT a", "(not (not a))"},
		{"a AND NOT b", "(and a (not b))"},
		{"NOT a IS NULL", "(not (is-null a))"},
		{"(a AND b) AND c", "(and (and a b) c)"},
		{"x <> 0 AND 10 / x > 1", "(and (!= x 0) (> (/ 10 x) 1))"},

		// JSON and arrays.
		{"doc->'k'", "(-> doc 'k')"},
		{"doc->>'k'", "(->> doc 'k')"},
		{"doc->'a'->>'b'", "(->> (-> doc 'a') 'b')"},
		{"arr[1][2]", "(index (index arr 1) 2)"},
		{"arr[i + 1]", "(index arr (+ i 1))"},
		{"ARRAY['a', 'b']", "(array 'a' 'b')"},
		{"ARRAY[]", "(array)"},
		{"ARRAY[1][1]", "(index (array 1) 1)"},
		{"STRUCT(1 AS id, 'x' AS name)", "(struct (as 1 id) (as 'x' name))"},
		{"struct(1, a + 1)", "(struct 1 (+ a 1))"},
		{"STRUCT(STRUCT(1 AS a) AS \"order\")", "(struct (as (struct (as 1 a)) \"order\"))"},
		{"MAP['color' => 'red', 'size' => 'L']", "(map (=> 'color' 'red') (=> 'size' 'L'))"},
		{"MAP[]", "(map)"},
		{"MAP[a = 1 => b]", "(map (=> (= a 1) b))"},
		{"MAP[1 => MAP[2 => 3]]", "(map (=> 1 (map (=> 2 3))))"},
		{"MAP['a' => 1]['a']", "(index (map (=> 'a' 1)) 'a')"},

		// Fields of a Struct. Names joined by '.' are one reference, which
		// bind splits into the table, the column, and the fields. After any
		// other operand, .name is a postfix operator.
		{"a.b.c.d.e", "a.b.c.d.e"},
		{"(a).b", "(. a b)"},
		{"(a.b).c.d", "(. (. a.b c) d)"},
		{"arr[1].x", "(. (index arr 1) x)"},
		{"a.b[1].c[2]", "(index (. (index a.b 1) c) 2)"},
		{"STRUCT(1 AS a).a", "(. (struct (as 1 a)) a)"},
		{"f(x).a", "(. (call f x) a)"},
		{"(s).\"order\"", "(. s \"order\")"},
		{"m['k'].a->'j'", "(-> (. (index m 'k') a) 'j')"},
		{"-(s).a", "(neg (. s a))"},
		{"(s).a * 2", "(* (. s a) 2)"},
		{"t.project.(id, name AS title, owner.(id, name))", "(project t.project (id (as name title) owner.(id name)))"},
		{"(s).(a.b, c.(d, e) AS ce).ce", "(. (project s (a.b (as c.(d e) ce))) ce)"},

		// Conditional expressions, casts, and calls.
		{"CASE WHEN x = 0 THEN 0 ELSE 10 / x END", "(case nil (= x 0) 0 (/ 10 x))"},
		{"CASE x WHEN 1 THEN 'a' WHEN 2 THEN 'b' END", "(case x 1 'a' 2 'b' nil)"},
		{"CAST(a AS INT64)", "(cast a INT64)"},
		{"CAST(a AS decimal(12, 2))", "(cast a (DECIMAL 12 2))"},
		{"CAST(a AS Array(STRING))", "(cast a (ARRAY STRING))"},
		{"CAST(a AS Nullable(INT64))", "(cast a (NULLABLE INT64))"},
		{"CAST(a AS TIMESTAMP)", "(cast a TIMESTAMP)"},
		{"CAST(a AS Map(STRING, Array(INT64)))", "(cast a (MAP STRING (ARRAY INT64)))"},
		{"CAST(a AS map(DATE, Struct(\"order\" INT64)))", "(cast a (MAP DATE (STRUCT (order INT64))))"},
		{"CAST(a AS Struct(id INT64, tags Nullable(Struct(date DATE))))", "(cast a (STRUCT (id INT64) (tags (NULLABLE (STRUCT (date DATE))))))"},
		{"CAST(a AS Nullable(Nullable(INT64)))", "(cast a (NULLABLE (NULLABLE INT64)))"},
		{"CAST(a AS workspace_id)", "(cast a (named workspace_id))"},
		{"CAST(a AS Nullable(app.workspace_id))", "(cast a (NULLABLE (named app.workspace_id)))"},
		{"now()", "(call now)"},
		{"count(*)", "(call count *)"},
		{"count(DISTINCT a)", "(call count distinct a)"},
		{"substring(s, 1, 2)", "(call substring s 1 2)"},
		{"COALESCE(a, b)", "(call COALESCE a b)"},
		{"last_insert_value(invoices.id)", "(call last_insert_value invoices.id)"},
		{"EXISTS (SELECT 1)", "(exists (query (select [1])))"},
		{"exists(a)", "(call exists a)"},
		{"(SELECT max(a) FROM t)", "(subquery (query (select [(call max a)] (from t))))"},
		{"ARRAY(SELECT l.n, l.sku FROM lines AS l WHERE l.order_id = o.id ORDER BY l.n)", "(array-query (query (select [l.n, l.sku] (from (lines as l)) (where (= l.order_id o.id))) (order-by l.n)))"},
		{"ARRAY(WITH w AS (SELECT 1) SELECT * FROM w)[1]", "(index (array-query (query (with w (query (select [1]))) (select [*] (from w)))) 1)"},
		{"NOW() - INTERVAL '90 days'", "(- (call NOW) (INTERVAL '90 days'))"},

		// Parameters have names.
		{"$a + $b * $a", "(+ $a (* $b $a))"},
	}
	for _, tt := range tests {
		if got := dump(parseExpr(t, tt.sql)); got != tt.want {
			t.Errorf("%s:\n got %s\nwant %s", tt.sql, got, tt.want)
		}
	}
}

func TestExpressionErrors(t *testing.T) {
	tests := []struct {
		sql     string
		offset  int
		message string
	}{
		{"SELECT a < b < c", 13, "an operator at this place needs parentheses around the expression before it"},
		{"SELECT a = b = c", 13, "an operator at this place needs parentheses around the expression before it"},
		{"SELECT a IS NULL IS NULL", 17, "an operator at this place needs parentheses around the expression before it"},
		{"SELECT a IN (1) IN (2)", 16, "an operator at this place needs parentheses around the expression before it"},
		{"SELECT a BETWEEN 1 AND 2 LIKE c", 25, "an operator at this place needs parentheses around the expression before it"},
		{"SELECT a IS NULL = b", 17, "an operator at this place needs parentheses around the expression before it"},
		{"SELECT -a IS NULL + 1", 18, "an operator at this place needs parentheses around the expression before it"},
		{"SELECT a = NOT b", 11, "NOT at this place needs parentheses around it"},
		{"SELECT +1", 7, "expected an expression, found '+'"},
		{"SELECT a IS TRUE", 12, "expected NULL or DISTINCT FROM, found a reserved word"},
		{"SELECT a IS DISTINCT b", 21, "expected FROM, found a name"},
		{"SELECT a BETWEEN 1 OR 2", 19, "expected AND, found a reserved word"},
		{"SELECT doc->k", 12, "expected a string literal, found a name"},
		{"SELECT (s).", 11, "expected the name of a field, found the end of the statement"},
		{"SELECT (s).*", 11, "expected the name of a field, found '*'"},
		{"SELECT a.b.", 11, "expected a name, found the end of the statement"},
		{"SELECT CASE END", 12, "expected an expression, found a reserved word"},
		{"SELECT CASE WHEN a THEN b", 25, "expected END, found the end of the statement"},
		{"SELECT CAST(a AS VARCHAR(255))", 17, "expected a type, found a name that is not a type"},
		{"SELECT t.project.()", 18, "a projection .(...) has at least one item"},
		{"SELECT t.project.(1)", 18, "expected the name of a field, found an integer literal"},
		{"SELECT CAST(a AS DECIMAL)", 24, "expected '(', found ')'"},
		{"SELECT CAST(a AS DECIMAL(12))", 27, "expected ',', found ')'"},
		{"SELECT CAST(a AS 1)", 17, "expected a type, found an integer literal"},
		{"SELECT CAST(a AS Struct())", 24, "expected the name of a field, found ')'"},
		{"SELECT CAST(a AS Struct(INT64))", 29, "expected a type, found ')'"},
		{"SELECT CAST(a AS Map(STRING))", 27, "expected ',', found ')'"},
		{"SELECT CAST(a AS TIMESTAMP('Asia/Tokyo'))", 26, "expected ')', found '('"},
		{"SELECT f(", 9, "expected an expression, found the end of the statement"},
		{"SELECT (1", 9, "expected ')', found the end of the statement"},
		{"SELECT ARRAY[1", 14, "expected ']', found the end of the statement"},
		{"SELECT ARRAY(1)", 13, "expected a query, found an integer literal"},
		{"SELECT ARRAY(SELECT 1", 21, "expected ')', found the end of the statement"},
		{"SELECT CAST(a AS REF(customers))", 17, "expected a type, found a name that is not a type"},
		{"SELECT a[1", 10, "expected ']', found the end of the statement"},
		{"SELECT 1 2", 9, "expected the end of the statement, found an integer literal"},
		{"SELECT 'secret' 'x'", 16, "expected the end of the statement, found a string literal"},
		{"SELECT a IN ()", 13, "expected an expression, found ')'"},
		{"SELECT STRUCT()", 14, "a STRUCT(...) has at least one field"},
		{"SELECT STRUCT(1 AS a, 2)", 23, "the fields of a STRUCT(...) have names with AS, all of them or none"},
		{"SELECT STRUCT(1, 2 AS b)", 19, "the fields of a STRUCT(...) have names with AS, all of them or none"},
		{"SELECT STRUCT(1 AS 2)", 19, "expected the name of a field, found an integer literal"},
		{"SELECT MAP['a']", 14, "expected '=>', found ']'"},
		{"SELECT MAP['a' => 1 'b' => 2]", 20, "expected ',', found a string literal"},
		{"SELECT MAP['a' => 1,]", 20, "expected an expression, found ']'"},
		{"SELECT MAP('a' => 1)", 10, "expected '[', found '('"},
	}
	for _, tt := range tests {
		checkError(t, tt.sql, "SQL_SYNTAX", tt.offset, tt.message)
	}
}

// checkError checks that Parse fails on sql with the reason, the offset, and
// the message. An offset of -1 says that the error has no position.
func checkError(t *testing.T, sql, reason string, offset int, message string) {
	t.Helper()
	parsed, err := Parse(sql)
	if err == nil {
		t.Errorf("Parse(%q) = %s, want an error", sql, dump(parsed.Statement))
		return
	}
	off, ok := err.Offset()
	if !ok {
		off = -1
	}
	if err.Reason().Reason() != reason || off != offset || err.Error() != message {
		t.Errorf("Parse(%q) failed with %s at %d: %q; want %s at %d: %q", sql, err.Reason().Reason(), off, err.Error(), reason, offset, message)
	}
}
