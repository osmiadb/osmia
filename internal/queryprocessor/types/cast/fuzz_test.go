package cast_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/cast"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

const castFuzzSentinel = "osmia_cast_fuzz_sentinel_519"

func castFuzzTypes() []types.Type {
	strT := types.Of(types.String)
	intT := types.Of(types.Int64)
	dec10_2 := typestest.Must(types.DecimalOf(10, 2))
	dec38_10 := typestest.Must(types.DecimalOf(38, 10))
	nomInt := types.NominalOf(types.NominalTarget{ID: 1, Schema: "public", Name: "user_id"}, intT)
	nomTenant := types.NominalOf(types.NominalTarget{ID: 2, Schema: "public", Name: "tenant_id", IsTenant: true}, strT)
	row := typestest.Must(types.StructOf([]types.Field{
		{Name: "a", Type: typestest.Nullable(strT)},
		{Name: "b", Type: dec10_2},
	}))
	return []types.Type{
		types.Of(types.Bool),
		intT,
		types.Of(types.Uint64),
		types.Of(types.Float64),
		dec10_2,
		dec38_10,
		strT,
		types.Of(types.Bytes),
		types.Of(types.UUID),
		types.Of(types.Timestamp),
		types.Of(types.Date),
		types.Of(types.Interval),
		types.Of(types.JSON),
		typestest.Nullable(intT),
		typestest.Nullable(types.Of(types.JSON)),
		typestest.Nullable(row),
		nomInt,
		nomTenant,
		typestest.Must(types.ArrayOf(intT)),
		row,
		typestest.Must(types.MapOf(strT, dec10_2)),
	}
}

func assertCastErr(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil {
		return
	}
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("%s returned non-dberr %T: %v", label, err, err)
	}
	if e.Reason() == reasons.Internal {
		t.Fatalf("%s returned INTERNAL: %v", label, err)
	}
	if strings.Contains(e.Error(), castFuzzSentinel) {
		t.Fatalf("%s leaked sentinel into message: %q", label, e.Error())
	}
}

// TestFromJSONRejectsMalformedAndInvalidTypes verifies that malformed JSON
// returns INVALID_VALUE without quoting input bytes and that the zero Type or
// an unresolved Nominal type returns TYPE_MISMATCH.
func TestFromJSONRejectsMalformedAndInvalidTypes(t *testing.T) {
	malformed := []string{
		"",
		"{",
		"[1",
		"[1,}",
		"{1:2}",
		`{"a":1,}`,
		"1 2",
		"\xff" + castFuzzSentinel,
		"}",
		"]",
		`{"a":1`,
		"[true",
		`"` + castFuzzSentinel,
	}
	targets := []types.Type{
		types.Of(types.Int64),
		types.Of(types.JSON),
		typestest.Must(types.ArrayOf(types.Of(types.Int64))),
		typestest.Must(types.StructOf([]types.Field{{Name: "a", Type: types.Of(types.Int64)}})),
		typestest.Must(types.MapOf(types.Of(types.String), types.Of(types.Int64))),
	}
	for _, doc := range malformed {
		for _, typ := range targets {
			_, err := cast.FromJSON(doc, typ)
			e, ok := errors.AsType[*dberr.Error](err)
			if !ok || e.Reason() != reasons.InvalidValue {
				t.Errorf("FromJSON(%q, %s) = %v, want INVALID_VALUE", doc, typ, err)
				continue
			}
			assertCastErr(t, "FromJSON", err)
		}
	}

	unresolved := types.NominalOf(types.NominalTarget{Schema: "public", Name: "ext_id"}, types.Type{})
	for _, tc := range []struct {
		name string
		doc  string
		typ  types.Type
	}{
		{"zero type with number", "1", types.Type{}},
		{"zero type with null", "null", types.Type{}},
		{"unresolved nominal with number", "1", unresolved},
	} {
		_, err := cast.FromJSON(tc.doc, tc.typ)
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != reasons.TypeMismatch {
			t.Errorf("%s: FromJSON(%q, %s) = %v, want TYPE_MISMATCH", tc.name, tc.doc, tc.typ, err)
		}
	}
}

func FuzzFromJSONAndParse(f *testing.F) {
	seeds := []string{
		"",
		"null",
		"true",
		"false",
		"0",
		"-0",
		"1.50",
		"1e309",
		"-9223372036854775808",
		"18446744073709551615",
		`"hello"`,
		`"AP8="`,
		`"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"`,
		`"2026-01-15T09:00:00+09:00"`,
		`"2026-01-15"`,
		`"1 day 2 hours"`,
		`[1,2,3]`,
		`{"a":"x","b":1.25}`,
		`{"a":null,"b":2}`,
		`{"a":1,"a":2}`,
		`{`,
		`[1,}`,
		`1 2`,
		"\xff",
		castFuzzSentinel,
	}
	for i, s := range seeds {
		f.Add(s, uint8(i))
	}

	typs := castFuzzTypes()
	unresolved := types.NominalOf(types.NominalTarget{Schema: "public", Name: "ext_id"}, types.Type{})
	parseTypes := []types.Type{
		types.Of(types.Bool),
		types.Of(types.Int64),
		types.Of(types.Uint64),
		types.Of(types.Float64),
		typestest.Must(types.DecimalOf(18, 4)),
		types.Of(types.String),
		types.Of(types.Bytes),
		types.Of(types.UUID),
		types.Of(types.Timestamp),
		types.Of(types.Date),
		types.Of(types.Interval),
		types.Of(types.JSON),
	}

	f.Fuzz(func(t *testing.T, doc string, typeIdx uint8) {
		typ := typs[int(typeIdx)%len(typs)]
		v, err := cast.FromJSON(doc, typ)
		if err != nil {
			assertCastErr(t, "FromJSON("+typ.String()+")", err)
		} else if backDoc, jerr := cast.ToJSON(v, typ); jerr == nil {
			back, berr := cast.FromJSON(backDoc.Text(), typ)
			if berr != nil {
				t.Fatalf("FromJSON(ToJSON(v, %s), %s) failed: %v", typ, typ, berr)
			}
			if !types.Equal(v, back) {
				t.Fatalf("JSON round-trip mismatch for %s", typ)
			}
		} else {
			assertCastErr(t, "ToJSON("+typ.String()+")", jerr)
		}

		// Always probe zero Type and unresolved Nominal with fuzz input.
		if _, err := cast.FromJSON(doc, types.Type{}); err != nil {
			assertCastErr(t, "FromJSON(zero)", err)
		}
		if _, err := cast.FromJSON(doc, unresolved); err != nil {
			assertCastErr(t, "FromJSON(unresolved)", err)
		}

		// Also probe invalid JSON containing sentinel.
		if _, err := cast.FromJSON("{"+castFuzzSentinel+doc, typ); err != nil {
			assertCastErr(t, "FromJSON(sentinel)", err)
		}

		// Probe cast.Parse / cast.Format round-trip for text-form types.
		pt := parseTypes[int(typeIdx)%len(parseTypes)]
		pv, perr := cast.Parse(doc, pt)
		if perr != nil {
			assertCastErr(t, "Parse("+pt.String()+")", perr)
		} else if pt.Kind() != types.Bytes && !pv.IsNull() {
			text := cast.Format(pv, pt)
			back, berr := cast.Parse(text, pt)
			if berr != nil {
				t.Fatalf("Parse(Format(v, %s), %s) failed: %v", pt, pt, berr)
			}
			if !types.Equal(pv, back) {
				t.Fatalf("Parse/Format round-trip mismatch for %s", pt)
			}
		}
	})
}
