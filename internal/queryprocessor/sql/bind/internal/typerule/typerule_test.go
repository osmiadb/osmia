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

	// Long digit size literals avoid quadratic big.Int work and still check
	// fractional byte remainders before overflow.
	longWhole := strings.Repeat("9", 1000000)
	longSize := &syntax.Literal{At: 0, Kind: syntax.LiteralSize, Text: syntax.NewLiteralText(longWhole + "B")}
	for _, tc := range []struct {
		name string
		want Expect
		kind string
	}{
		{"untyped", Expect{}, "fatalErr"},
		{"INT64", Expect{T: types.Of(types.Int64)}, "valueErr"},
		{"UINT64", Expect{T: types.Of(types.Uint64)}, "valueErr"},
		{"FLOAT64", Expect{T: types.Of(types.Float64)}, "valueErr"},
		{"DECIMAL", Expect{T: dec}, "valueErr"},
		{"DECIMAL compare", Expect{T: dec, Compare: true}, "fatalErr"},
	} {
		r := ParseLiteral(longSize, false, tc.want)
		var err error
		switch v := r.(type) {
		case LiteralValueErr:
			err = v.Err
		case LiteralFatalErr:
			err = v.Err
		}
		if got := classify(r); got != tc.kind {
			t.Errorf("ParseLiteral(1MB B, %s) = %q, want %q (err=%v)", tc.name, got, tc.kind, err)
			continue
		}
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.ValueOutOfRange {
			t.Errorf("ParseLiteral(1MB B, %s) err = %v, want VALUE_OUT_OF_RANGE", tc.name, err)
		}
	}

	longFracOverflow := &syntax.Literal{At: 0, Kind: syntax.LiteralSize, Text: syntax.NewLiteralText(longWhole + ".5B")}
	if r := ParseLiteral(longFracOverflow, false, Expect{T: types.Of(types.Int64)}); classify(r) != "valueErr" {
		t.Errorf("ParseLiteral(1MB.5B, INT64) = %#v, want ValueErr", r)
	} else if de, ok := errors.AsType[*dberr.Error](r.(LiteralValueErr).Err); !ok || de.Reason() != reasons.InvalidValue {
		t.Errorf("ParseLiteral(1MB.5B, INT64) err = %v, want INVALID_VALUE", r.(LiteralValueErr).Err)
	}

	longFracExactOverflow := &syntax.Literal{At: 0, Kind: syntax.LiteralSize, Text: syntax.NewLiteralText(longWhole + ".5KiB")}
	if r := ParseLiteral(longFracExactOverflow, false, Expect{T: types.Of(types.Int64)}); classify(r) != "valueErr" {
		t.Errorf("ParseLiteral(1MB.5KiB, INT64) = %#v, want ValueErr", r)
	} else if de, ok := errors.AsType[*dberr.Error](r.(LiteralValueErr).Err); !ok || de.Reason() != reasons.ValueOutOfRange {
		t.Errorf("ParseLiteral(1MB.5KiB, INT64) err = %v, want VALUE_OUT_OF_RANGE", r.(LiteralValueErr).Err)
	}

	longZerosExact := &syntax.Literal{At: 0, Kind: syntax.LiteralSize, Text: syntax.NewLiteralText(strings.Repeat("0", 100000) + ".5KiB")}
	if okRes, ok = ParseLiteral(longZerosExact, false, Expect{}).(LiteralOK); !ok || okRes.Value.AsInt64() != 512 {
		t.Errorf("ParseLiteral(0..0.5KiB) = %#v, want INT64 512", okRes)
	}

	// Exact 309-digit boundary stays inside big.Int; 310 digits routes to overflow.
	size309 := &syntax.Literal{At: 0, Kind: syntax.LiteralSize, Text: syntax.NewLiteralText("15" + strings.Repeat("0", 307) + "B")}
	if okRes, ok = ParseLiteral(size309, false, Expect{T: types.Of(types.Float64)}).(LiteralOK); !ok || okRes.Value.AsFloat64() != 1.5e308 {
		t.Errorf("ParseLiteral(1.5e308B, FLOAT64) = %#v, want 1.5e308", okRes)
	}
	size310 := &syntax.Literal{At: 0, Kind: syntax.LiteralSize, Text: syntax.NewLiteralText("1" + strings.Repeat("0", 309) + "B")}
	if r := ParseLiteral(size310, false, Expect{T: types.Of(types.Float64)}); classify(r) != "valueErr" {
		t.Errorf("ParseLiteral(1e309B, FLOAT64) = %#v, want ValueErr", r)
	} else if de, ok := errors.AsType[*dberr.Error](r.(LiteralValueErr).Err); !ok || de.Reason() != reasons.ValueOutOfRange {
		t.Errorf("ParseLiteral(1e309B, FLOAT64) err = %v, want VALUE_OUT_OF_RANGE", r.(LiteralValueErr).Err)
	}

	// A malformed LiteralSize token bypassing the lexer is an internal error, not INVALID_VALUE.
	badSize := &syntax.Literal{At: 7, Kind: syntax.LiteralSize, Text: syntax.NewLiteralText("not-a-size")}
	if r := ParseLiteral(badSize, false, Expect{T: types.Of(types.Int64)}); classify(r) != "fatalErr" {
		t.Errorf("ParseLiteral(not-a-size, INT64) = %#v, want FatalErr", r)
	} else if _, isDBErr := errors.AsType[*dberr.Error](r.(LiteralFatalErr).Err); isDBErr {
		t.Errorf("ParseLiteral(not-a-size, INT64) err = %v, want non-dberr internal error", r.(LiteralFatalErr).Err)
	}

	// String literals do not coerce to INTERVAL, and INTERVAL is not a typed literal.
	strIv := &syntax.Literal{At: 0, Kind: syntax.LiteralString, Text: syntax.NewLiteralText("1h30m")}
	if okRes, ok = ParseLiteral(strIv, false, Expect{T: types.Of(types.Interval)}).(LiteralOK); !ok || okRes.Type.Kind() != types.String {
		t.Errorf("ParseLiteral('1h30m', INTERVAL) = %#v, want LiteralOK of STRING", okRes)
	}
	if _, ok := TypedLiteralKind(syntax.TypeInterval); ok {
		t.Errorf("TypedLiteralKind(TypeInterval) reported ok, want false")
	}
}
