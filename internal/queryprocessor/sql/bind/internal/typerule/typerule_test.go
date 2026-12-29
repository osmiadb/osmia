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

func TestUnitLiteralRankAndTyping(t *testing.T) {
	classify := func(r LiteralResult) string {
		return MatchLiteralResult(r, LiteralResultCases[string]{
			OK:       func(LiteralOK) string { return "ok" },
			ValueErr: func(LiteralValueErr) string { return "valueErr" },
			FatalErr: func(LiteralFatalErr) string { return "fatalErr" },
		})
	}
	ivLit := &syntax.Literal{At: 0, Kind: syntax.LiteralInterval, Text: syntax.NewLiteralText("1h30m")}
	if got := RankOf(ivLit); got != ZoneOnly {
		t.Fatalf("RankOf(LiteralInterval) = %v, want ZoneOnly", got)
	}
	negIv := &syntax.Unary{At: 0, Op: syntax.OpNeg, X: ivLit}
	if _, ok := NegativeNumber(negIv); ok {
		t.Fatalf("NegativeNumber(-1h30m) = true, want false")
	}
	if got := RankOf(negIv); got != OwnType {
		t.Fatalf("RankOf(-1h30m) = %v, want OwnType", got)
	}
	if l, _ := NumberOf(ivLit); l != nil {
		t.Fatalf("NumberOf(1h30m) != nil, want nil")
	}

	nomIv := types.NominalOf(types.NominalTarget{ID: 1, Schema: "public", Name: "dur"}, types.Of(types.Interval))
	res := ParseLiteral(ivLit, false, Expect{T: nomIv})
	okRes, ok := res.(LiteralOK)
	if !ok || !okRes.Type.Equal(nomIv) || okRes.Value.AsInterval().Micros() != 90*60*1_000_000 {
		t.Fatalf("ParseLiteral(1h30m, nomIv) = %#v, want nominal INTERVAL 90m", res)
	}

	// Fractional byte size literal returns ValueErr for numeric want and FatalErr otherwise.
	fracSize := &syntax.Literal{At: 0, Kind: syntax.LiteralSize, Text: syntax.NewLiteralText("0.5B")}
	if got := RankOf(fracSize); got != TakesAll {
		t.Fatalf("RankOf(LiteralSize) = %v, want TakesAll", got)
	}
	if l, _ := NumberOf(fracSize); l != fracSize {
		t.Fatalf("NumberOf(0.5B) != fracSize")
	}
	if _, ok := NegativeNumber(&syntax.Unary{Op: syntax.OpNeg, X: fracSize}); !ok {
		t.Fatalf("NegativeNumber(-0.5B) = false, want true")
	}
	if got := classify(ParseLiteral(fracSize, false, Expect{T: types.Of(types.Int64)})); got != "valueErr" {
		t.Fatalf("ParseLiteral(0.5B, INT64) = %q, want valueErr", got)
	}
	if got := classify(ParseLiteral(fracSize, false, Expect{T: types.Of(types.Uint64)})); got != "valueErr" {
		t.Fatalf("ParseLiteral(0.5B, UINT64) = %q, want valueErr", got)
	}
	if got := classify(ParseLiteral(fracSize, false, Expect{T: types.Of(types.Float64)})); got != "valueErr" {
		t.Fatalf("ParseLiteral(0.5B, FLOAT64) = %q, want valueErr", got)
	}
	dec, err := types.DecimalOf(10, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got := classify(ParseLiteral(fracSize, false, Expect{T: dec})); got != "valueErr" {
		t.Fatalf("ParseLiteral(0.5B, DECIMAL) = %q, want valueErr", got)
	}
	nomInt := types.NominalOf(types.NominalTarget{ID: 2, Schema: "public", Name: "bytes_n"}, types.Of(types.Int64))
	if r := ParseLiteral(fracSize, false, Expect{T: nomInt}); classify(r) != "valueErr" || !r.(LiteralValueErr).Type.Equal(nomInt) {
		t.Fatalf("ParseLiteral(0.5B, nomInt) = %#v, want ValueErr of nomInt", r)
	}
	if got := classify(ParseLiteral(fracSize, false, Expect{})); got != "fatalErr" {
		t.Fatalf("ParseLiteral(0.5B, untyped) = %q, want fatalErr", got)
	}
	if got := classify(ParseLiteral(fracSize, false, Expect{T: types.Of(types.String)})); got != "fatalErr" {
		t.Fatalf("ParseLiteral(0.5B, STRING) = %q, want fatalErr", got)
	}

	// Exact fractional-mantissa size literal (1.5GiB) yields INT64 1610612736, not DECIMAL.
	halfGiB := &syntax.Literal{At: 0, Kind: syntax.LiteralSize, Text: syntax.NewLiteralText("1.5GiB")}
	okRes, ok = ParseLiteral(halfGiB, false, Expect{}).(LiteralOK)
	if !ok || okRes.Type.Kind() != types.Int64 || okRes.Value.AsInt64() != 1610612736 {
		t.Fatalf("ParseLiteral(1.5GiB, untyped) = %#v, want INT64 1610612736", okRes)
	}
	// Under DECIMAL compare context, 1.5GiB keeps scale 0.
	okRes, ok = ParseLiteral(halfGiB, false, Expect{T: dec, Compare: true}).(LiteralOK)
	if !ok || okRes.Type.Kind() != types.Decimal || okRes.Type.Scale() != 0 {
		t.Fatalf("ParseLiteral(1.5GiB, DECIMAL compare) = %#v, want DECIMAL with scale 0", okRes)
	}
}
