package typerule

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestParseLiteralSealedVariants(t *testing.T) {
	classify := func(r LiteralResult) string {
		return MatchLiteralResult(r, LiteralResultCases[string]{
			OK:       func(LiteralOK) string { return "ok" },
			ValueErr: func(LiteralValueErr) string { return "valueErr" },
			FatalErr: func(LiteralFatalErr) string { return "fatalErr" },
		})
	}
	intLit := &syntax.Literal{At: 0, Kind: syntax.LiteralInt, Text: syntax.NewLiteralText("42")}
	if got := classify(ParseLiteral(intLit, false, Expect{T: types.Of(types.Int64)})); got != "ok" {
		t.Fatalf("valid INT64 literal classified as %q, want ok", got)
	}
	badDate := &syntax.Literal{At: 0, Kind: syntax.LiteralString, Text: syntax.NewLiteralText("2024-13-01")}
	res := ParseLiteral(badDate, false, Expect{T: types.Of(types.Date)})
	if got := classify(res); got != "valueErr" {
		t.Fatalf("invalid DATE literal classified as %q, want valueErr", got)
	}
	huge := &syntax.Literal{At: 0, Kind: syntax.LiteralInt, Text: syntax.NewLiteralText("99999999999999999999")}
	if got := classify(ParseLiteral(huge, false, Expect{})); got != "fatalErr" {
		t.Fatalf("untyped overflowing int literal classified as %q, want fatalErr", got)
	}
	badHex := &syntax.Literal{At: 0, Kind: syntax.LiteralBytes, Text: syntax.NewLiteralText("ZZ")}
	errRes := ParseLiteral(badHex, false, Expect{})
	if got := classify(errRes); got != "valueErr" {
		t.Fatalf("invalid bytes literal classified as %q, want valueErr", got)
	}
	if got := classify(ParseTextLiteral(3, "2024-13-01", types.Date, Expect{})); got != "valueErr" {
		t.Fatalf("invalid date text literal classified as %q, want valueErr", got)
	}
	err := Mismatch(4, dberr.Sprintf("expected %s", dberr.IdentOf(types.Of(types.Int64))))
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.TypeMismatch {
		t.Fatalf("Mismatch returned %v, want TYPE_MISMATCH", err)
	}
}
