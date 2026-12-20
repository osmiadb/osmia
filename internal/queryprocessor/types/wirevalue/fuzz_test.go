package wirevalue_test

import (
	"errors"
	"math"
	"strings"
	"testing"

	"google.golang.org/genproto/googleapis/type/date"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/wirevalue"
)

const wireFuzzSentinel = "osmia_wire_fuzz_sentinel_841"

func fuzzTypes() []types.Type {
	dec10_2 := typestest.Must(types.DecimalOf(10, 2))
	dec38_10 := typestest.Must(types.DecimalOf(38, 10))
	strT := types.Of(types.String)
	intT := types.Of(types.Int64)
	nomInt := types.NominalOf(types.NominalTarget{ID: 1, Schema: "public", Name: "user_id"}, intT)
	nomUnresolved := types.NominalOf(types.NominalTarget{Schema: "public", Name: "ext_id"}, types.Type{})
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
		typestest.Nullable(nomInt),
		nomInt,
		nomUnresolved,
		nomTenant,
		typestest.Must(types.ArrayOf(intT)),
		typestest.Must(types.ArrayOf(nomTenant)),
		row,
		typestest.Must(types.MapOf(strT, dec10_2)),
	}
}

func assertWireErr(t *testing.T, label string, err error) {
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
	if strings.Contains(e.Error(), wireFuzzSentinel) {
		t.Fatalf("%s leaked sentinel into message: %q", label, e.Error())
	}
}

func checkUntypedRoundTrip(t *testing.T, v *osmiav1.Value) {
	t.Helper()
	got, err := wirevalue.DecodeUntyped(v)
	if err != nil {
		assertWireErr(t, "DecodeUntyped", err)
		return
	}
	vt, err := types.TypeOf(got)
	if err != nil {
		assertWireErr(t, "TypeOf", err)
		return
	}
	enc := wirevalue.Encode(got, vt)
	back, err := wirevalue.DecodeUntyped(enc)
	if err != nil {
		t.Fatalf("DecodeUntyped(Encode(%#v, %s)) failed: %v", got, vt, err)
	}
	if !types.Equal(got, back) {
		t.Fatalf("DecodeUntyped round-trip mismatch for %s", vt)
	}
	// TypeOf on non-NULL values without empty composite parts yields a type
	// accepted by DecodeTyped.
	if vt.Complete() {
		typedBack, err := wirevalue.DecodeTyped(enc, vt)
		if err != nil {
			t.Fatalf("DecodeTyped(Encode(v, %s), %s) failed: %v", vt, vt, err)
		}
		if !types.Equal(got, typedBack) {
			t.Fatalf("DecodeTyped round-trip mismatch for %s", vt)
		}
	}
}

func checkTypedRoundTrip(t *testing.T, v *osmiav1.Value, typ types.Type) {
	t.Helper()
	got, err := wirevalue.DecodeTyped(v, typ)
	if err != nil {
		assertWireErr(t, "DecodeTyped("+typ.String()+")", err)
		return
	}
	if got.IsNull() {
		enc := wirevalue.Encode(got, typ)
		back, err := wirevalue.DecodeTyped(enc, typ)
		if err != nil || !back.IsNull() {
			t.Fatalf("NULL round-trip for %s = (%#v, %v)", typ, back, err)
		}
		return
	}
	// Unresolved Nominal types take any ordered scalar; skip Encode when the
	// underlying type is unknown unless derived from TypeOf.
	encodeType := typ
	if typ.Kind() == types.Nominal {
		if _, ok := typ.BaseType(); !ok {
			var err error
			if encodeType, err = types.TypeOf(got); err != nil {
				t.Fatalf("TypeOf(unresolved nominal value) failed: %v", err)
			}
		}
	}
	enc := wirevalue.Encode(got, encodeType)
	back, err := wirevalue.DecodeTyped(enc, typ)
	if err != nil {
		t.Fatalf("DecodeTyped(Encode(v, %s), %s) failed: %v", encodeType, typ, err)
	}
	if !types.Equal(got, back) {
		t.Fatalf("DecodeTyped round-trip mismatch for %s", typ)
	}
}

func FuzzDecodeAndRoundTrip(f *testing.F) {
	deep := pv(int64(1))
	for range types.MaxDepth + 1 {
		deep = arrayPV(deep)
	}
	seeds := []*osmiav1.Value{
		{},
		pv(nil),
		pv(true),
		pv(false),
		pv(int64(math.MinInt64)),
		pv(int64(math.MaxInt64)),
		pv(uint64(math.MaxUint64)),
		pv(math.Copysign(0, -1)),
		pv(math.NaN()),
		pv(math.Inf(1)),
		pv(math.Inf(-1)),
		decimalPV("0"),
		decimalPV("-12345.67"),
		decimalPV("999999999999999999999999999999999999999"),
		decimalPV(wireFuzzSentinel),
		pv("hello"),
		pv([]byte{0, 0xff}),
		uuidPV("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"),
		uuidPV(wireFuzzSentinel),
		pv(&timestamppb.Timestamp{Seconds: -62135596800, Nanos: 0}),
		pv(&timestamppb.Timestamp{Seconds: -1, Nanos: 999999999}),
		pv(&timestamppb.Timestamp{Seconds: math.MaxInt64, Nanos: 999999999}),
		pv(&date.Date{Year: 1, Month: 1, Day: 1}),
		pv(&date.Date{Year: 2026, Month: 2, Day: 29}),
		pv(&date.Date{Year: 10000, Month: 1, Day: 1}),
		pv(&durationpb.Duration{Seconds: -315576000000}),
		pv(&durationpb.Duration{Seconds: 315576000000}),
		pv(&durationpb.Duration{Seconds: 315576000001}),
		pv(&durationpb.Duration{Seconds: 1, Nanos: -1000}),
		pv(&durationpb.Duration{Nanos: 1}),
		jsonPV(`{"b":1.0,"a":[true,null,"x"]}`),
		jsonPV(`{` + wireFuzzSentinel),
		arrayPV(pv(int64(1)), pv(int64(2))),
		arrayPV(pv(int64(1)), pv("x")),
		arrayPV(pv(nil)),
		structPV(pv("ok"), decimalPV("1.5")),
		structPV(pv(nil), decimalPV("2.00")),
		mapPV(pv("b"), decimalPV("2.5"), pv("a"), decimalPV("1")),
		mapPV(pv("a"), decimalPV("1"), pv("a"), decimalPV("2")),
		mapPV(pv(nil), pv("x")),
		deep,
	}
	for i, s := range seeds {
		b, err := proto.Marshal(s)
		if err != nil {
			f.Fatalf("marshal seed %d: %v", i, err)
		}
		f.Add(b, uint8(i))
	}
	f.Add([]byte{}, uint8(0))
	f.Add([]byte{0xff, 0xff, 0xff}, uint8(1))

	typs := fuzzTypes()
	strT := types.Of(types.String)
	f.Fuzz(func(t *testing.T, data []byte, typeIdx uint8) {
		var v osmiav1.Value
		if proto.Unmarshal(data, &v) == nil {
			checkUntypedRoundTrip(t, &v)
			checkTypedRoundTrip(t, &v, typs[int(typeIdx)%len(typs)])
		}

		// Directly construct invalid UTF-8 strings (bypassing proto.Unmarshal)
		// and sentinel leaves to ensure wirevalue rejects invalid UTF-8 and
		// never leaks values into errors.
		badStr := pv("\xff" + wireFuzzSentinel + string(data))
		for _, label := range []string{"DecodeUntyped", "DecodeTyped"} {
			var err error
			if label == "DecodeUntyped" {
				_, err = wirevalue.DecodeUntyped(badStr)
			} else {
				_, err = wirevalue.DecodeTyped(badStr, strT)
			}
			e, ok := errors.AsType[*dberr.Error](err)
			if !ok || e.Reason() != reasons.InvalidValue {
				t.Fatalf("%s(invalid UTF-8) = %v, want INVALID_VALUE", label, err)
			}
			assertWireErr(t, label+"(invalid UTF-8)", err)
		}

		tainted := wireFuzzSentinel + string(data)
		for _, leaf := range []*osmiav1.Value{
			decimalPV(tainted),
			uuidPV(tainted),
			jsonPV(tainted),
			mapPV(pv(tainted), pv(int64(1)), pv(tainted), pv(int64(2))),
		} {
			checkUntypedRoundTrip(t, leaf)
			checkTypedRoundTrip(t, leaf, typs[int(typeIdx)%len(typs)])
		}
	})
}
