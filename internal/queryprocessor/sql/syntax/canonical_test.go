package syntax

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func canonicalOf(t *testing.T, sql string) []byte {
	t.Helper()
	parsed, perr := ParseCanonical(sql)
	if perr != nil {
		t.Fatalf("ParseCanonical(%q): %v", sql, perr)
	}
	if parsed.Canonical == nil {
		t.Fatalf("ParseCanonical(%q) gives no canonical token stream", sql)
	}
	if want := reparsedCanonical(t, sql, parsed); !bytes.Equal(parsed.Canonical, want) {
		t.Fatalf("ParseCanonical(%q) gives the canonical token stream %x, and a second parse and lex of the query give %x", sql, parsed.Canonical, want)
	}
	return parsed.Canonical
}

// reparsedCanonical returns the canonical token stream of the query of
// parsed, as a second parse of the query from its offset records identifier
// roles, and a third pass of the lexer gives the tokens.
func reparsedCanonical(t *testing.T, sql string, parsed *Parsed) []byte {
	t.Helper()
	stmt := parsed.Statement
	if ex, ok := stmt.(*Explain); ok {
		stmt = ex.Statement
	}
	q, ok := stmt.(*Query)
	if !ok {
		t.Fatalf("Parse(%q) is %T, want *Query", sql, stmt)
	}
	p := &parser{lex: lexer{src: sql, off: q.Pos()}, record: true}
	if q.CrossTenant {
		p.crossTenantQuery()
	} else {
		p.query()
	}
	lex := lexer{src: sql, off: q.Pos()}
	var out []byte
	for {
		tk := lex.next()
		if tk.kind == tEOF || tk.kind == tSemicolon {
			return out
		}
		text := tk.text
		if tk.kind == tIdent && roleAt(p.roles, tk.pos) != roleName || tk.kind == tBytes {
			text = upperASCII(text)
		}
		out = append(out, byte(tk.kind))
		out = binary.AppendUvarint(out, uint64(len(text)))
		out = append(out, text...)
	}
}

// ParseCanonical gives no canonical token stream to a statement that is
// not a query, and Parse gives none to any statement.
func TestOnlyAQueryOfParseCanonicalHasACanonicalTokenStream(t *testing.T) {
	for _, sql := range []string{"INSERT INTO t (a) VALUES (1)", "EXPLAIN UPDATE t SET a = 1", "DELETE FROM t", "EMIT INTO s (a) VALUES (1)"} {
		parsed, perr := ParseCanonical(sql)
		if perr != nil {
			t.Fatalf("ParseCanonical(%q): %v", sql, perr)
		}
		if parsed.Canonical != nil {
			t.Errorf("ParseCanonical(%q) gives the canonical token stream %x, want none", sql, parsed.Canonical)
		}
	}
	parsed, perr := Parse("SELECT a FROM t")
	if perr != nil {
		t.Fatal(perr)
	}
	if parsed.Canonical != nil {
		t.Errorf("Parse gives the canonical token stream %x, want none", parsed.Canonical)
	}
}

func TestCanonicalTokenStreamNormalization(t *testing.T) {
	same := [][2]string{
		{"SELECT a FROM t ORDER BY id", "select a from t order by id;"},
		{"SELECT a FROM t ORDER BY id", "/* c1 */ SELECT a -- c2\nFROM t ORDER BY id -- tail"},
		{"SELECT a FROM t ORDER BY id", "EXPLAIN SELECT a FROM t ORDER BY id"},
		{"SELECT a FROM t WHERE b BETWEEN 1 AND 2 ORDER BY a NULLS FIRST", "select a from t where b between 1 and 2 order by a nulls first"},
		{"SELECT a FROM t WHERE s LIKE 'a%' ESCAPE '!' ORDER BY a NULLS LAST", "select a from t where s like 'a%' escape '!' order by a nulls last"},
		{"SELECT lower(s), CAST(a AS INT64), STRUCT(a AS x), DATE '2026-01-01', X'0a1B' FROM t WHERE EXISTS (SELECT 1 FROM t) ORDER BY id",
			"select LOWER(s), cast(a as int64), struct(a as x), date '2026-01-01', x'0A1b' from t where exists (select 1 from t) order by id"},
		{"SELECT t.project.(id, name AS label) FROM unnest($p1) AS u(a INT64, b task_id) ORDER BY a",
			"select t.project.(id, name as label) from UNNEST($p1) as u(a int64, b task_id) order by a"},
		{"SELECT a FROM t WHERE a != 1 ORDER BY id", "SELECT a FROM t WHERE a <> 1 ORDER BY id"},
		{"CROSS TENANT EXCLUDING FENCED SELECT a FROM t ORDER BY id", "cross tenant excluding fenced select a from t order by id"},
	}
	for _, pair := range same {
		a, b := canonicalOf(t, pair[0]), canonicalOf(t, pair[1])
		if !bytes.Equal(a, b) {
			t.Errorf("canonical mismatch for equivalent queries:\n  %q\n  %q", pair[0], pair[1])
		}
	}

	diff := [][2]string{
		{"SELECT a FROM t WHERE n = 1 ORDER BY id", "SELECT a FROM t WHERE n = 1.0 ORDER BY id"},
		{"SELECT a FROM t WHERE n = 1.0 ORDER BY id", "SELECT a FROM t WHERE n = 1.00 ORDER BY id"},
		{"SELECT a FROM t WHERE n = 1.0 ORDER BY id", "SELECT a FROM t WHERE n = 1e0 ORDER BY id"},
		{"SELECT a FROM t ORDER BY id", "SELECT A FROM t ORDER BY id"},
		{"SELECT a FROM t ORDER BY id", `SELECT "a" FROM t ORDER BY id`},
		{"SELECT a FROM t WHERE s = 'a' ORDER BY id", "SELECT a FROM t WHERE s = 'A' ORDER BY id"},
		{"SELECT a FROM t ORDER BY id ASC", "SELECT a FROM t ORDER BY id DESC"},
		{"SELECT CAST(a AS task_id) FROM t ORDER BY id", "SELECT CAST(a AS TASK_ID) FROM t ORDER BY id"},
		{"SELECT a FROM unnest($p1) AS u(a task_id) ORDER BY a", "SELECT a FROM unnest($p1) AS u(a TASK_ID) ORDER BY a"},
		{"CROSS TENANT SELECT a FROM t ORDER BY id", "CROSS TENANT EXCLUDING FENCED SELECT a FROM t ORDER BY id"},
		{"SELECT a FROM t WHERE d = 1h30m ORDER BY id", "SELECT a FROM t WHERE d = 90m ORDER BY id"},
		{"SELECT a FROM t WHERE s = 1KiB ORDER BY id", "SELECT a FROM t WHERE s = 1024B ORDER BY id"},
		{"SELECT a FROM t WHERE s = 1KiB ORDER BY id", "SELECT a FROM t WHERE s = 1024 ORDER BY id"},
	}
	for _, pair := range diff {
		a, b := canonicalOf(t, pair[0]), canonicalOf(t, pair[1])
		if bytes.Equal(a, b) {
			t.Errorf("canonical unexpectedly equal for distinct queries:\n  %q\n  %q", pair[0], pair[1])
		}
	}
}

func TestUnitLiteralTokenKindsFollowFatArrow(t *testing.T) {
	if tInterval != tFatArrow+1 || tSize != tFatArrow+2 {
		t.Fatalf("tInterval=%d, tSize=%d; want %d, %d immediately after tFatArrow=%d", tInterval, tSize, tFatArrow+1, tFatArrow+2, tFatArrow)
	}
}
