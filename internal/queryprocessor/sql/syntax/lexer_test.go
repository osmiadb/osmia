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
	}
	for _, tt := range tests {
		checkError(t, tt.sql, "SQL_SYNTAX", tt.offset, tt.message)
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
