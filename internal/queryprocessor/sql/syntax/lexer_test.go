package syntax

import "testing"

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
