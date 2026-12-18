package syntax

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// Each function of the package that reads text gives the syntax error of
// the text as a value, wherever the lexer or the parser finds it: no error
// of the text leaves the package as a panic.
func TestEachReaderGivesTheErrorOfTheTextAsAValue(t *testing.T) {
	for _, text := range []string{
		"SELECT 'open",
		"SELECT ?",
		"SELECT \xff",
		"SELECT 1 FROM",
		"BEGIN FOR TENANT ''",
		"BEGIN READ WRITE",
		"a.b.c",
		"/* open",
		"$",
	} {
		readers := map[string]func() *Error{
			"Parse":           func() *Error { _, err := Parse(text); return err },
			"ParseCanonical":  func() *Error { _, err := ParseCanonical(text); return err },
			"ParseType":       func() *Error { _, err := ParseType(text); return err },
			"ParseExpression": func() *Error { _, err := ParseExpression(text); return err },
			"ParseObjectName": func() *Error { _, err := ParseObjectName(text); return err },
			"ParseTxControl":  func() *Error { _, _, err := ParseTxControl(text); return err },
			"ScanParamNames":  func() *Error { ScanParamNames(text); return nil },
			"SplitScript":     func() *Error { SplitScript(text); return nil },
			"Blank":           func() *Error { Blank(text); return nil },
		}
		failing := "Parse"
		if strings.HasPrefix(text, "BEGIN") {
			failing = "ParseTxControl"
		}
		if readers[failing]() == nil {
			t.Errorf("%s(%q) succeeded", failing, text)
		}
		for name, read := range readers {
			if err := read(); err != nil && err.reason != reasons.SqlSyntax && err.reason != reasons.InvalidRequest {
				t.Errorf("%s(%q) fails with the reason %v, want SQL_SYNTAX or INVALID_REQUEST", name, text, err.reason)
			}
		}
	}
}

// confine gives back the *Error that stops a parse, and lets a panic of
// another value, a defect of the parser, go on.
func TestConfineKeepsOnlyTheErrorsOfTheText(t *testing.T) {
	if err := confine(func() { fail(3, "a syntax error") }); err == nil || err.offset != 3 {
		t.Errorf("confine gives %v, want the error at the offset 3", err)
	}
	if err := confine(func() {}); err != nil {
		t.Errorf("confine of a parse that ends gives %v", err)
	}
	defer func() {
		if r := recover(); r != "a defect" {
			t.Errorf("confine of a defect lets %v go on, want the defect", r)
		}
	}()
	_ = confine(func() { panic("a defect") })
	t.Error("confine of a defect returned")
}
