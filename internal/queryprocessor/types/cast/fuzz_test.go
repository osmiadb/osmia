package cast_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/cast"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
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

// TestCompileRejectsInvalidJSONTargets verifies that cast.Compile rejects
// zero, unresolved nominal, and non-string-keyed Map targets with
// TYPE_MISMATCH, and that jsonvalue.Parse rejects malformed JSON without
// quoting input bytes.
func TestCompileRejectsInvalidJSONTargets(t *testing.T) {
	unresolved := types.NominalOf(types.NominalTarget{Schema: "public", Name: "ext_id"}, types.Type{})
	cases := []struct {
		name string
		typ  types.Type
	}{
		{"zero type", types.Type{}},
		{"unresolved nominal", unresolved},
		{"map with INT64 keys", typestest.Must(types.MapOf(types.Of(types.Int64), types.Of(types.Int64)))},
	}
	if arr, err := types.ArrayOf(unresolved); err == nil {
		cases = append(cases, struct {
			name string
			typ  types.Type
		}{"array of unresolved nominal", arr})
	}
	if st, err := types.StructOf([]types.Field{{Name: "a", Type: unresolved}}); err == nil {
		cases = append(cases, struct {
			name string
			typ  types.Type
		}{"struct with unresolved nominal field", st})
	}
	for _, tc := range cases {
		_, _, err := cast.Compile(types.Of(types.JSON), tc.typ)
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != reasons.TypeMismatch {
			t.Errorf("%s: Compile(JSON, %s) = %v, want TYPE_MISMATCH", tc.name, tc.typ, err)
		}
	}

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
	for _, raw := range malformed {
		_, perr := jsonvalue.Parse(raw)
		if perr == nil {
			t.Errorf("jsonvalue.Parse(%q) succeeded, want INVALID_VALUE", raw)
			continue
		}
		err := perr.DBError(dberr.Sprintf("the document"))
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != reasons.InvalidValue {
			t.Errorf("jsonvalue.Parse(%q) = %v, want INVALID_VALUE", raw, err)
			continue
		}
		assertCastErr(t, "jsonvalue.Parse", err)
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

	f.Fuzz(func(t *testing.T, raw string, typeIdx uint8) {
		typ := typs[int(typeIdx)%len(typs)]
		if doc, perr := jsonvalue.Parse(raw); perr != nil {
			assertCastErr(t, "jsonvalue.Parse", perr.DBError(dberr.Sprintf("the document")))
		} else {
			fn, _, err := cast.Compile(types.Of(types.JSON), typ)
			if err != nil {
				t.Fatalf("Compile(JSON, %s) failed: %v", typ, err)
			}
			v, err := fn(types.JSONValue(doc))
			if err != nil {
				assertCastErr(t, "CAST(JSON AS "+typ.String()+")", err)
			} else if backDoc, jerr := cast.ToJSON(v, typ); jerr == nil {
				back, berr := fn(types.JSONValue(backDoc))
				if berr != nil {
					t.Fatalf("CAST(ToJSON(v, %s), %s) failed: %v", typ, typ, berr)
				}
				// CAST(JSON AS STRING/BYTES) returns the raw JSON text form
				// rather than decoding a JSON string or Base64 string.
				if typ.Kind() != types.String && typ.Kind() != types.Bytes && !types.Equal(v, back) {
					t.Fatalf("CAST JSON round-trip mismatch for %s", typ)
				}
			} else {
				assertCastErr(t, "ToJSON("+typ.String()+")", jerr)
			}

			if fv, ferr := cast.FromJSON(doc, typ); ferr != nil {
				assertCastErr(t, "FromJSON("+typ.String()+")", ferr)
			} else if backDoc, jerr := cast.ToJSON(fv, typ); jerr == nil {
				back, berr := cast.FromJSON(backDoc, typ)
				if berr != nil {
					t.Fatalf("FromJSON(ToJSON(v, %s), %s) failed: %v", typ, typ, berr)
				}
				if !types.Equal(fv, back) {
					t.Fatalf("FromJSON round-trip mismatch for %s", typ)
				}
			} else {
				assertCastErr(t, "ToJSON("+typ.String()+")", jerr)
			}
		}

		// Also probe invalid JSON containing sentinel.
		if _, perr := jsonvalue.Parse("{" + castFuzzSentinel + raw); perr != nil {
			assertCastErr(t, "jsonvalue.Parse(sentinel)", perr.DBError(dberr.Sprintf("the document")))
		}

		// Probe cast.Parse / cast.Format round-trip for text-form types.
		pt := parseTypes[int(typeIdx)%len(parseTypes)]
		pv, perr := cast.Parse(raw, pt)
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
