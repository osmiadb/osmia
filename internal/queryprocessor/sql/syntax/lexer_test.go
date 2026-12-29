package syntax

import (
	"slices"
	"testing"
)

func TestLexerErrors(t *testing.T) {
	tests := []struct {
		sql     string
		offset  int
		message string
	}{
		{"SELECT 'abc", 7, "a string literal has no closing quote"},
		{"SELECT 'it''s", 7, "a string literal has no closing quote"},
		{`SELECT "abc`, 7, "a quoted name has no closing quote"},
		{`SELECT ""`, 7, "a quoted name is empty"},
		{"SELECT X'ab", 7, "a bytes literal has no closing quote"},
		{"SELECT 1 /* a /* b */", 9, "a comment has no closing */"},
		{"SELECT 1abc", 8, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 1.2.3", 10, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 1e", 7, "the exponent of a number has no digits"},
		{"SELECT 1e+", 7, "the exponent of a number has no digits"},
		{"SELECT a # b", 9, "a character that begins no token"},
		{"SELECT a ! b", 9, "a character that begins no token"},
		{"SELECT a | b", 9, "a character that begins no token"},
		{"SELECT a € b", 9, "a character that begins no token"},
		{"SELECT 'a\xffb'", 9, "the statement has a byte that is not valid UTF-8"},
		{"SELECT $", 7, "a parameter has no name after '$'"},
		{"SELECT $1", 7, "a parameter has no name after '$'"},
		{"SELECT a = ?", 11, "a parameter has a name: write $<name>, not ?"},
		{"SELECT 1h2h", 8, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 30m1h", 9, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 30S", 9, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 14D", 9, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 1.5h30m", 10, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT .5s", 9, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 1.s", 9, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 1e3s", 10, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 1e3KiB", 10, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 64MB", 9, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 64mib", 9, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 8EiB", 7, "the exponent of a number has no digits"},
		{"SELECT 64KiB2", 9, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 30s_x", 9, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 30s.a", 9, "a number is followed by a letter, a digit, or '.'"},
		{"SELECT 64KiB.a", 9, "a number is followed by a letter, a digit, or '.'"},
	}
	for _, tt := range tests {
		checkError(t, tt.sql, "SQL_SYNTAX", tt.offset, tt.message)
	}
}

func TestLexerUnitLiterals(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		kind tokenKind
		text string
	}{
		{"0s", tInterval, "0s"},
		{"100us", tInterval, "100us"},
		{"500ms", tInterval, "500ms"},
		{"30s", tInterval, "30s"},
		{"1h30m", tInterval, "1h30m"},
		{"14d", tInterval, "14d"},
		{"1.5s", tInterval, "1.5s"},
		{"1m0.5s", tInterval, "1m0.5s"},
		{"0.1us", tInterval, "0.1us"},
		{"315576000001s", tInterval, "315576000001s"},
		{"0B", tSize, "0B"},
		{"512B", tSize, "512B"},
		{"64KiB", tSize, "64KiB"},
		{"64MiB", tSize, "64MiB"},
		{"4GiB", tSize, "4GiB"},
		{"1.5GiB", tSize, "1.5GiB"},
		{"1TiB", tSize, "1TiB"},
		{"0.5B", tSize, "0.5B"},
	} {
		l := lexer{src: tc.sql}
		tok := l.next()
		if tok.kind != tc.kind || tok.text != tc.text || tok.end != len(tc.sql) {
			t.Errorf("lex(%q) = {kind:%v text:%q end:%d}, want {kind:%v text:%q end:%d}",
				tc.sql, tok.kind, tok.text, tok.end, tc.kind, tc.text, len(tc.sql))
		}
		if eof := l.next(); eof.kind != tEOF {
			t.Errorf("lex(%q) trailing token = %v, want EOF", tc.sql, eof.kind)
		}
	}

	// Whitespace separates a number from an identifier or alias keyword.
	for _, tc := range []struct {
		sql   string
		kinds []tokenKind
	}{
		{"SELECT 10 AS s", []tokenKind{tKeyword, tInt, tKeyword, tIdent, tEOF}},
		{"SELECT 10 s", []tokenKind{tKeyword, tInt, tIdent, tEOF}},
		{"1h+2m", []tokenKind{tInterval, tPlus, tInterval, tEOF}},
		{"64KiB+32KiB", []tokenKind{tSize, tPlus, tSize, tEOF}},
	} {
		l := lexer{src: tc.sql}
		for i, want := range tc.kinds {
			if got := l.next(); got.kind != want {
				t.Errorf("lex(%q)[%d] = %v, want %v", tc.sql, i, got.kind, want)
			}
		}
	}
}

func TestLexerNames(t *testing.T) {
	// A name keeps its case and can hold letters that are not ASCII. The
	// rules for names are checked where a statement defines a name.
	got := dump(parseExpr(t, "Ünïcode_1 + _x"))
	if want := "(+ Ünïcode_1 _x)"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

// ScanParamNames finds each parameter once, in the order of its first
// occurrence, and not in a literal, a quoted name, or a comment. It reads a
// text that does not parse, and stops at text that begins no token.
func TestScanParamNames(t *testing.T) {
	tests := []struct {
		sql  string
		want []string
	}{
		{"SELECT 1", nil},
		{"SELECT $b, $a, $b", []string{"b", "a"}},
		{"SELECT '$x', \"$y\", X'00', $z -- $w\n/* $v /* $u */ */ + $t", []string{"z", "t"}},
		{"SELEC $a FROM WHERE $b", []string{"a", "b"}},
		{"SELECT $a; SELECT $b", []string{"a", "b"}},
		{"SELECT $Ä1, $a_b2", []string{"Ä1", "a_b2"}},
		{"SELECT $a, 'not closed $b", []string{"a"}},
		{"SELECT $a /* $b", []string{"a"}},
		{"SELECT $a, ? , $b", []string{"a"}},
		{"SELECT $a, $", []string{"a"}},
	}
	for _, tt := range tests {
		if got := ScanParamNames(tt.sql); !slices.Equal(got, tt.want) {
			t.Errorf("ScanParamNames(%q) = %q, want %q", tt.sql, got, tt.want)
		}
	}
}
