package syntax

import (
	"strings"
	"testing"
)

// formatExprs are expressions with each kind of node, operator, and
// literal, and with parentheses that the tree needs and that it does not.
var formatExprs = []string{
	"1", "1.5", ".5", "1.5e-3", "30s", "1h30m", "1m0.5s", "64KiB", "1.5GiB", "'it''s'", "X'00ff'", "TRUE", "false", "NULL",
	"DATE '2026-01-15'", "uuid '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", "INTERVAL '1 day'", "JSON '{}'", "TIMESTAMP '2026-01-15T00:00:00Z'",
	"$p1", "$name", "a", `"A b"`, `"q""n"`, "t.a", "ns.t.a.b", `"x".y`,
	"-a", "- -a", "-(-a)", "NOT a", "NOT NOT a", "NOT (a AND b)", "(NOT a) = b", "a = (NOT b)", "-a[1]", "(-a)[1]", "- (a + b)",
	"a = b", "a <> b", "a != b", "a < b", "a <= b", "a > b", "a >= b", "(a < b) < c", "a < (b < c)",
	"a IS DISTINCT FROM b", "a IS NOT DISTINCT FROM b", "(a IS NULL) = b", "a = b IS NULL", "(a IS DISTINCT FROM b) IS NULL",
	"a AND b AND c", "a AND (b AND c)", "(a AND b) AND c", "a OR b AND c", "(a OR b) AND c", "a || b || c", "a || (b || c)",
	"a + b - c", "a + (b - c)", "(a + b) * c", "a * b / c % d", "a * (b / c)", "a - -b", "a + b * c", "-a * b",
	"a[1]", "a[1][2]", "a.b[1].c", "(a).b", "(a.b).c", "a[1].b", "f(x).b", "(1).a", "1 .a", "1.5 .a", "30s .a", "64KiB .a", "$p.a", "'s'.a", "(a, b).c",
	"doc->'a'->>'b'", "(doc->'a') = 'x'", "t.project.(id, name AS title, owner.(id, name))", "x.(a.b, c AS d)",
	"a IS NULL", "a IS NOT NULL", "a BETWEEN 1 AND 2", "a NOT BETWEEN b + 1 AND (c AND d)", "(a BETWEEN 1 AND 2) BETWEEN 3 AND 4",
	"a IN (1, 2)", "a NOT IN (1)", "(a, b) IN ((1, 2), (3, 4))", "a IN (SELECT b FROM u)", "(a IN (1)) IN (TRUE)",
	"a LIKE 'x%'", "a NOT LIKE 'x!%' ESCAPE '!'", "(a LIKE b) LIKE c",
	"CASE WHEN a THEN 1 END", "CASE a WHEN 1 THEN 'x' WHEN 2 THEN 'y' ELSE 'z' END",
	"CAST(a AS STRING)", "CAST(a AS Nullable(DECIMAL(12, 2)))", "CAST(a AS Array(Map(STRING, Struct(x INT64, \"y\" Nullable(BYTES)))))", "CAST(a AS billing.amount)", `CAST(a AS "INT64")`,
	"count(*)", "count(DISTINCT a)", "f()", "f(a, b + 1)", "count(*) FILTER (WHERE n > 0)", "sum(a) FILTER (WHERE a OR b)",
	"EXISTS (SELECT 1)", "exists(1)", "(SELECT 1)", "ARRAY[]", "ARRAY[1, 2][1]", "ARRAY(SELECT a FROM t)",
	"STRUCT(1 AS id, 'x' AS \"N\")", "STRUCT($p1, NULL)", "MAP[]", "MAP['a' => 1, 'b' => ARRAY[1.5e0]]",
	"a IN (WITH x AS (SELECT 1), y AS (SELECT 2) SELECT * FROM x UNION ALL SELECT * FROM y UNION SELECT 3 ORDER BY 1 DESC NULLS LAST LIMIT 10)",
	"(SELECT DISTINCT a, t.*, s.t.*, count(*) AS n FROM s.t AS t, unnest(t.tags) AS u WHERE a BETWEEN $p1 AND 2 GROUP BY a HAVING n > 1 ORDER BY a DESC, b NULLS FIRST LIMIT 10)",
	"(SELECT * FROM unnest($p1) AS t(id task_id, title STRING))",
	"(SELECT * FROM unnest($p1) AS t(id, title))",
	"(SELECT date_trunc('hour', at) AS h FROM f GROUP BY h FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE 'UTC')",
	"(SELECT h FROM f GROUP BY h FILL FROM $p1 TO $p2 STEP '1 hour')",
	"(SELECT id FROM t ORDER BY SWITCH $sort DEFAULT 'newest' WHEN 'newest' THEN id DESC WHEN 'oldest' THEN id END)",
	"(SELECT id FROM t ORDER BY SWITCH $sort WHEN 'newest' THEN id DESC, a END)",
	"(SELECT 1 FROM dead_letters(s.w) AS d WHERE d._redrive_count = 0)",
	"CASE (SELECT a FROM t ORDER BY (switch)) WHEN 1 THEN 2 END",
	"CASE ((SELECT a FROM t ORDER BY Switch)) WHEN 1 THEN 2 END",
	"CASE (1 + (SELECT a FROM t ORDER BY SWITCH)) WHEN 1 THEN 2 END",
	"CASE a WHEN 1 THEN x IN (SELECT b FROM t ORDER BY (switch)) WHEN 2 THEN 3 END",
	"(SELECT a FROM t ORDER BY SWITCH $s WHEN 'x' THEN (SELECT b FROM u ORDER BY (switch)) WHEN 'y' THEN a END)",
	"(SELECT a FROM t ORDER BY switch)", "(SELECT a FROM t ORDER BY switch, b)", "(SELECT a FROM t ORDER BY switch LIMIT $n)",
}

// Formatting an expression gives a text that parses to the same tree.
func TestFormatExprRoundTrips(t *testing.T) {
	for _, text := range formatExprs {
		checkFormatRoundTrip(t, text)
	}
}

// checkFormatRoundTrip checks that FormatExpr of the expression text parses
// to the tree of text, and that formatting that tree again gives the same
// text.
func checkFormatRoundTrip(t *testing.T, text string) {
	t.Helper()
	e, err := ParseExpression(text)
	if err != nil {
		t.Fatalf("ParseExpression(%q): %v", text, err)
	}
	got := FormatExpr(e)
	again, err := ParseExpression(got)
	if err != nil {
		t.Fatalf("FormatExpr of %q is %q, which does not parse: %v", text, got, err)
	}
	if dump(again) != dump(e) {
		t.Fatalf("FormatExpr of %q is %q, which parses to %s, want %s", text, got, dump(again), dump(e))
	}
	if twice := FormatExpr(again); twice != got {
		t.Fatalf("FormatExpr of %q is %q, and of its parse %q", text, got, twice)
	}
}

// The text of an expression has parentheses only where the tree needs them,
// and spaces only where two tokens would merge.
func TestFormatExprText(t *testing.T) {
	for text, want := range map[string]string{
		"((a)) = ((b))":                  "a = b",
		"(a AND b) AND c":                "(a AND b) AND c",
		"a  OR  (b AND c)":               "a OR b AND c",
		"-(-a)":                          "- -a",
		"(a).b":                          "(a).b",
		"((1)).a":                        "1 .a",
		"(a + b) - c":                    "(a + b) - c",
		"a + (b * c)":                    "a + b * c",
		"(a = b) IS NULL":                "a = b IS NULL",
		"(NOT a) = b":                    "(NOT a) = b",
		"x IN ((SELECT 1))":              "x IN ((SELECT 1))",
		"a != b":                         "a <> b",
		"count(*) filter (where x)":      "count(*) FILTER (WHERE x)",
		"cast(a as nullable(int64))":     "CAST(a AS NULLABLE(INT64))",
		"x -- a comment\n = /* c */ 'y'": "x = 'y'",
		"x IN (SELECT a FROM t ORDER BY (switch))":                        "x IN (SELECT a FROM t ORDER BY switch)",
		"CASE ((SELECT a FROM t ORDER BY switch)) WHEN 1 THEN 2 END":      "CASE (SELECT a FROM t ORDER BY switch ASC) WHEN 1 THEN 2 END",
		"CASE (SELECT a FROM t ORDER BY (switch) DESC) WHEN 1 THEN 2 END": "CASE (SELECT a FROM t ORDER BY switch DESC) WHEN 1 THEN 2 END",
	} {
		e, err := ParseExpression(text)
		if err != nil {
			t.Fatalf("ParseExpression(%q): %v", text, err)
		}
		if got := FormatExpr(e); got != want {
			t.Errorf("FormatExpr of %q is %q, want %q", text, got, want)
		}
	}
}

// The text of a deepest expression parses: the formatter adds no level.
func TestFormatExprKeepsTheDepth(t *testing.T) {
	for name, build := range nestings {
		parsed, err := Parse(build(MaxDepth))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		q, ok := parsed.Statement.(*Query)
		if !ok || len(q.Selects[0].Items) != 1 || q.Selects[0].Items[0].Expr == nil {
			continue
		}
		e := q.Selects[0].Items[0].Expr
		again, perr := Parse("SELECT " + FormatExpr(e))
		if perr != nil {
			t.Fatalf("%s: the text of %d levels fails: %v", name, MaxDepth, perr)
		}
		if got := again.Statement.(*Query).Selects[0].Items[0].Expr; dump(got) != dump(e) {
			t.Fatalf("%s: the text parses to another tree", name)
		}
	}
}

func TestFormatNames(t *testing.T) {
	for _, c := range []struct {
		name *ObjectName
		want string
	}{
		{&ObjectName{Name: &Ident{Name: "w"}}, "w"},
		{&ObjectName{Schema: &Ident{Name: "app"}, Name: &Ident{Name: "w"}}, "app.w"},
		{&ObjectName{Schema: &Ident{Name: `a"b`, Quoted: true}, Name: &Ident{Name: "W x", Quoted: true}}, `"a""b"."W x"`},
	} {
		if got := FormatObjectName(c.name); got != c.want {
			t.Errorf("FormatObjectName = %q, want %q", got, c.want)
		}
		back, err := ParseObjectName(c.want)
		if err != nil || dump(back) != dump(c.name) {
			t.Errorf("ParseObjectName(%q) = %s, %v, want %s", c.want, dump(back), err, dump(c.name))
		}
	}
	if got := FormatIdent(&Ident{Name: `"`, Quoted: true}); got != `""""` {
		t.Errorf("FormatIdent of a quote is %q", got)
	}
}

// FuzzFormatExpr checks that the text of each expression that parses
// parses to the same tree.
func FuzzFormatExpr(f *testing.F) {
	for _, text := range formatExprs {
		f.Add(text)
	}
	f.Fuzz(func(t *testing.T, text string) {
		if _, err := ParseExpression(text); err != nil {
			return
		}
		checkFormatRoundTrip(t, text)
	})
}

// A deepest expression whose query orders by the column switch parses, and
// the text that FormatExpr gives for it parses to the same tree: the
// formatter keeps the lookahead of ORDER BY SWITCH apart without a level.
func TestFormatExprKeepsTheDepthOfOrderBySwitch(t *testing.T) {
	text := strings.Repeat("f(", MaxDepth-2) + "CASE (SELECT 1 ORDER BY switch ASC) WHEN 1 THEN 2 END" + strings.Repeat(")", MaxDepth-2)
	e, err := ParseExpression(text)
	if err != nil {
		t.Fatalf("ParseExpression: %v", err)
	}
	formatted := FormatExpr(e)
	again, err := ParseExpression(formatted)
	if err != nil {
		t.Fatalf("ParseExpression of the formatted text: %v", err)
	}
	if dump(again) != dump(e) {
		t.Fatalf("the formatted text parses to another tree")
	}
	parsed, err := Parse("SELECT " + formatted)
	if err != nil {
		t.Fatalf("Parse of the formatted text: %v", err)
	}
	if got := parsed.Statement.(*Query).Selects[0].Items[0].Expr; dump(got) != dump(e) {
		t.Fatalf("the formatted statement parses to another tree")
	}
}
