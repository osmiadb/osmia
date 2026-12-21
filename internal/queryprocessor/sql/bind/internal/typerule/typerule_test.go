package typerule

import (
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/dberr/dberrtest"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The error of the value of a literal puts the literal and its offset in
// front of the message, and keeps the reason and the metadata of the error.
func TestLiteralErrorKeepsTheMetadata(t *testing.T) {
	inner := dberr.New(reasons.SizeLimitExceeded, "the value is too large", dberr.Field(reasons.MetadataLimit, "computed_value"))
	err := literalError(inner, 5)
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.SizeLimitExceeded || !strings.HasPrefix(err.Error(), "the literal at the offset 5: ") {
		t.Errorf("the error = %q, want SIZE_LIMIT_EXCEEDED that begins with %q", err, "the literal at the offset 5: ")
	}
	if got := dberrtest.Metadata(t, err); !maps.Equal(got, map[string]string{"limit": "computed_value"}) {
		t.Errorf("the error %q has the metadata %v, want limit=computed_value", err, got)
	}
}

func TestArithParamCandidatesSealedVariants(t *testing.T) {
	classify := func(r ArithParamResult) string {
		return MatchArithParamResult(r, ArithParamResultCases[string]{
			Fixed:     func(ArithParamFixed) string { return "fixed" },
			Ambiguous: func(ArithParamAmbiguous) string { return "ambiguous" },
			None:      func(ArithParamNone) string { return "none" },
		})
	}
	if got := classify(ArithParamCandidates(syntax.OpAdd, types.Of(types.Int64), true)); got != "fixed" {
		t.Fatalf("INT64 + ? classified as %q, want fixed", got)
	}
	if got := classify(ArithParamCandidates(syntax.OpSub, types.Of(types.Timestamp), true)); got != "ambiguous" {
		t.Fatalf("TIMESTAMP - ? classified as %q, want ambiguous", got)
	}
	dec, err := types.DecimalOf(10, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got := classify(ArithParamCandidates(syntax.OpAdd, dec, true)); got != "none" {
		t.Fatalf("DECIMAL + ? classified as %q, want none", got)
	}
}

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
