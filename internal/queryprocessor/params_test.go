package queryprocessor

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestValidateParamsRules(t *testing.T) {
	dec52, err := types.DecimalOf(5, 2)
	if err != nil {
		t.Fatal(err)
	}
	nullDec52, err := types.NullableOf(dec52)
	if err != nil {
		t.Fatal(err)
	}
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	arrInt, err := types.ArrayOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	mapSI, err := types.MapOf(types.Of(types.String), types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	nomID := types.NominalOf(types.NominalTarget{ID: 1, Schema: "public", Name: "order_id"}, types.Of(types.Int64))
	nullNomID, err := types.NullableOf(nomID)
	if err != nil {
		t.Fatal(err)
	}

	dFit, err := decimal.Parse("123.45")
	if err != nil {
		t.Fatal(err)
	}
	dOver, err := decimal.Parse("1234.567")
	if err != nil {
		t.Fatal(err)
	}

	// Count mismatch fails with INVALID_REQUEST.
	if _, err := namedParams(paramsOf(types.Int64Value(1)), nil); !hasReason(err, reasons.InvalidRequest) {
		t.Errorf("a parameter that the statement does not have: got %v, want INVALID_REQUEST", err)
	}

	// Nullable param accepts NULL; non-Nullable CAST($x AS T), Array, Map reject NULL with TYPE_MISMATCH + sqlOffset.
	if err := validateOne(types.Null(), bind.ParamSpec{Type: nullInt, Pos: 10}); err != nil {
		t.Errorf("NULL for Nullable(INT64): %v", err)
	}
	for _, spec := range []bind.ParamSpec{
		{Type: types.Of(types.Int64), Exact: true, Pos: 12},
		{Type: arrInt, Pos: 15},
		{Type: mapSI, Pos: 18},
	} {
		err := validateOne(types.Null(), spec)
		if !hasReason(err, reasons.TypeMismatch) {
			t.Errorf("NULL for %s: got %v, want TYPE_MISMATCH", spec.Type, err)
			continue
		}
		if got := errMeta(t, err)["sqlOffset"]; got == "" {
			t.Errorf("NULL for %s: missing sqlOffset metadata", spec.Type)
		}
	}

	// Nominal parameter accepts its unwrapped base wire value, rejects mismatched wire kind.
	if err := validateOne(types.Int64Value(42), bind.ParamSpec{Type: nullNomID, Pos: 7}); err != nil {
		t.Errorf("INT64 wire value for Nullable(public.order_id): %v", err)
	}
	if err := validateOne(types.StringValue("42"), bind.ParamSpec{Type: nullNomID, Pos: 7}); !hasReason(err, reasons.TypeMismatch) {
		t.Errorf("STRING wire value for Nullable(public.order_id): got %v, want TYPE_MISMATCH", err)
	}

	// DECIMAL write/CAST enforces FitsIn -> VALUE_OUT_OF_RANGE.
	if err := validateOne(types.DecimalValue(dFit), bind.ParamSpec{Type: nullDec52, Pos: 7}); err != nil {
		t.Errorf("fitting DECIMAL for write: %v", err)
	}
	if err := validateOne(types.DecimalValue(dOver), bind.ParamSpec{Type: nullDec52, Pos: 7}); !hasReason(err, reasons.ValueOutOfRange) {
		t.Errorf("oversized DECIMAL for write: got %v, want VALUE_OUT_OF_RANGE", err)
	}
}

// A parameter of a tenant type over STRING, also inside Nullable, Array,
// Struct, and Map, takes the values that follow the rule of tenant IDs, and
// fails with INVALID_VALUE for the others.
func TestAParameterOfATenantTypeOverStringFollowsTheRule(t *testing.T) {
	tk := typestest.Tenant(types.Of(types.String))
	arr := typestest.Must(types.ArrayOf(tk))
	str := typestest.Must(types.StructOf([]types.Field{{Name: "o", ID: 1, Type: tk}}))
	mp := typestest.Must(types.MapOf(tk, types.Of(types.Int64)))
	good, bad := types.StringValue("acme-1"), types.StringValue("acme 1")
	mapOf := func(k types.Value) types.Value {
		m, err := types.MapValue([]types.Value{k}, []types.Value{types.Int64Value(1)})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	for _, c := range []struct {
		typ       types.Type
		good, bad types.Value
	}{
		{tk, good, bad},
		{typestest.Nullable(tk), good, bad},
		{arr, types.ArrayValue([]types.Value{good}), types.ArrayValue([]types.Value{good, bad})},
		{str, types.StructValue([]types.Value{good}), types.StructValue([]types.Value{bad})},
		{mp, mapOf(good), mapOf(bad)},
	} {
		if err := validateOne(c.good, bind.ParamSpec{Type: c.typ, Pos: 3}); err != nil {
			t.Errorf("a value of %s that follows the rule: %v", c.typ, err)
		}
		if err := validateOne(c.bad, bind.ParamSpec{Type: c.typ, Pos: 3}); !hasReason(err, reasons.InvalidValue) {
			t.Errorf("a value of %s that breaks the rule: got %v, want INVALID_VALUE", c.typ, err)
		}
	}
}

// validateOne checks the value v of the one parameter $p1 of a statement,
// whose spec is spec, as namedParams checks it.
func validateOne(v types.Value, spec bind.ParamSpec) error {
	_, err := namedParams(paramsOf(v), bind.ParamTable{{Name: "p1", ParamSpec: spec, Required: true}})
	return err
}

type discardRows struct{}

func (discardRows) Columns([]exec.Column) error { return nil }
func (discardRows) Row([]types.Value) error     { return nil }

// End-to-end prepare/ExecuteTx parameter behavior: unresolved non-empty '$p1'
// array fails at bind time with TYPE_MISMATCH + sqlOffset; non-Nullable column
// write with NULL passes parameter validation and fails with NOT_NULL_VIOLATION.
func TestStaticParamPrepareEndToEnd(t *testing.T) {
	l := newEnv(t, true).start(t, clock.Real{})
	var noTenant tenant.Key
	if _, err := executeTx(l, t.Context(), noTenant, []Step{step("CREATE TABLE t (id INT64, d DECIMAL(5, 2), PRIMARY KEY (id))")}, nil, nil); err != nil {
		t.Fatal(err)
	}

	// Non-empty array sent to unresolved '$p1' fails at bind time with TYPE_MISMATCH + sqlOffset.
	nonEmptyArr := types.ArrayValue([]types.Value{types.Int64Value(1), types.Int64Value(2)})
	err := l.Query(t.Context(), noTenant, "SELECT $p1", paramsOf(nonEmptyArr), discardRows{})
	if !hasReason(err, reasons.TypeMismatch) || errMeta(t, err)["sqlOffset"] != "7" {
		t.Errorf("SELECT $p1 with non-empty array: got %v (meta=%v), want TYPE_MISMATCH at sqlOffset 7", err, errMeta(t, err))
	}

	// A required parameter that the request omits fails with INVALID_REQUEST.
	err = l.Query(t.Context(), noTenant, "SELECT id FROM t WHERE id = $p1", nil, discardRows{})
	if !hasReason(err, reasons.InvalidRequest) {
		t.Errorf("WHERE id = $p1 with 0 params: got %v, want INVALID_REQUEST", err)
	}

	// Non-Nullable column write with NULL fails with NOT_NULL_VIOLATION (not TYPE_MISMATCH).
	_, err = executeTx(l, t.Context(), noTenant, []Step{step("INSERT INTO t (id, d) VALUES ($p1, 1.00)", types.Null())}, nil, nil)
	if !hasReason(err, reasons.NotNullViolation) {
		t.Errorf("INSERT NULL into non-null PK: got %v, want NOT_NULL_VIOLATION", err)
	}

	// DECIMAL comparison allows arbitrary precision/scale, while write enforces DECIMAL(5, 2).
	dOver, err := decimal.Parse("1234.567")
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Query(t.Context(), noTenant, "SELECT id FROM t WHERE d > $p1", paramsOf(types.DecimalValue(dOver)), discardRows{}); err != nil {
		t.Errorf("DECIMAL comparison with oversized param: %v", err)
	}
	if _, err := executeTx(l, t.Context(), noTenant, []Step{step("INSERT INTO t (id, d) VALUES (1, $p1)", types.DecimalValue(dOver))}, nil, nil); !hasReason(err, reasons.ValueOutOfRange) {
		t.Errorf("DECIMAL write with oversized param: got %v, want VALUE_OUT_OF_RANGE", err)
	}
}

func hasReason(err error, want reasons.Error) bool {
	e, ok := errors.AsType[*dberr.Error](err)
	return ok && e.Reason() == want
}

func errMeta(t *testing.T, err error) map[string]string {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return nil
	}
	details := e.Wire("t").Details()
	if len(details) == 0 {
		return nil
	}
	d, uerr := connectproto.UnmarshalErrorDetail(details[0])
	if uerr != nil {
		t.Fatal(uerr)
	}
	return d.(*errdetails.ErrorInfo).GetMetadata()
}

// namedParams checks the named parameters of a request against the named
// parameters of its statement, and gives their values by ParamID. A name
// that breaks the rule of the names fails with INVALID_VALUE, and an
// unknown name, a value slot with no value, and an omitted required
// parameter with INVALID_REQUEST. The names are checked in the UTF-8 byte
// order, so the error does not depend on the order of the map. A value
// that does not match its parameter fails with the error of the value, with
// the name of the parameter and without the value.
func TestNamedParamsCheckTheMapOfARequest(t *testing.T) {
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	paramIdent := func(name string) dberr.Ident {
		vn, err := types.ParseName("parameter", name)
		if err != nil {
			t.Fatal(err)
		}
		return dberr.IdentOf(vn)
	}
	table := bind.ParamTable{
		{Name: "x", Ident: paramIdent("x"), ParamSpec: bind.ParamSpec{Type: nullInt, Pos: 7}, Required: true},
		{Name: "y", Ident: paramIdent("y"), ParamSpec: bind.ParamSpec{Type: types.Of(types.String), Exact: true, Pos: 30}, Required: true},
		{Name: "z", Ident: paramIdent("z"), ParamSpec: bind.ParamSpec{Type: nullInt, Pos: 40}},
	}
	value := func(v types.Value) bind.ParamSlot { return bind.ParamSlot{State: bind.ParamValue, Value: v} }
	null := bind.ParamSlot{State: bind.ParamNull}

	got, err := namedParams(ParamMap{"y": value(types.StringValue("a")), "x": null}, table)
	if err != nil || len(got) != 3 || !got[0].IsNull() || got[1].AsString() != "a" || !got[2].IsNull() {
		t.Errorf("namedParams of $x NULL, $y 'a', $z omitted = %v, %v; want [NULL 'a' NULL]", got, err)
	}
	got, err = namedParams(ParamMap{"y": value(types.StringValue("a")), "x": value(types.Int64Value(4)), "z": value(types.Int64Value(5))}, table)
	if err != nil || got[0].AsInt64() != 4 || got[2].AsInt64() != 5 {
		t.Errorf("namedParams of $x 4, $y 'a', $z 5 = %v, %v", got, err)
	}

	const secret = "secret_value_42"
	for _, c := range []struct {
		name string
		m    ParamMap
		want reasons.Error
	}{
		{"an uppercase name", ParamMap{"X": null, "x": null, "y": value(types.StringValue("a"))}, reasons.InvalidValue},
		{"a long name", ParamMap{strings.Repeat("a", types.NameMaxBytes+1): null, "x": null, "y": value(types.StringValue("a"))}, reasons.InvalidValue},
		{"a bad name before an unknown name", ParamMap{"Z": null, "a": null, "x": null, "y": value(types.StringValue("a"))}, reasons.InvalidValue},
		{"an unknown name", ParamMap{"w": null, "x": null, "y": value(types.StringValue("a"))}, reasons.InvalidRequest},
		{"a value slot with no value", ParamMap{"x": {State: bind.ParamValue}, "y": value(types.StringValue("a"))}, reasons.InvalidRequest},
		{"an absent required parameter", ParamMap{"x": null}, reasons.InvalidRequest},
		{"an omitted required parameter", ParamMap{"x": null, "y": {State: bind.ParamOmitted}}, reasons.InvalidRequest},
		{"NULL for a CAST that does not allow NULL", ParamMap{"x": null, "y": null}, reasons.TypeMismatch},
		{"a value of another type", ParamMap{"x": value(types.StringValue(secret)), "y": value(types.StringValue("a"))}, reasons.TypeMismatch},
		{"a STRING that is not UTF-8", ParamMap{"x": null, "y": value(types.StringValue("\xff" + secret))}, reasons.InvalidValue},
	} {
		_, err := namedParams(c.m, table)
		if !hasReason(err, c.want) {
			t.Errorf("%s: namedParams = %v, want %v", c.name, err, c.want.Reason())
			continue
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("%s: the message %q holds the value of a parameter", c.name, err.Error())
		}
	}
	_, err = namedParams(ParamMap{"x": value(types.StringValue(secret)), "y": value(types.StringValue("a"))}, table)
	if !strings.HasPrefix(err.Error(), "the parameter $x: ") || errMeta(t, err)["sqlOffset"] != "7" || errMeta(t, err)["rowIndex"] != "" {
		t.Errorf("the error of the value of $x = %q (%v), want the name $x first, the offset 7, and no rowIndex", err.Error(), errMeta(t, err))
	}
	inRow := slices.Clone(table)
	inRow[0].ValueRow = 2
	_, err = namedParams(ParamMap{"x": value(types.StringValue(secret)), "y": value(types.StringValue("a"))}, inRow)
	if errMeta(t, err)["rowIndex"] != "1" {
		t.Errorf("the error of the value of $x in the row 2 of VALUES = %v (%v), want rowIndex 1", err, errMeta(t, err))
	}
	_, err = namedParams(ParamMap{"x": value(types.Int64Value(1)), "y": null}, inRow)
	if !hasReason(err, reasons.TypeMismatch) || errMeta(t, err)["rowIndex"] != "" {
		t.Errorf("the error of NULL for $y in no row of VALUES = %v (%v), want TYPE_MISMATCH and no rowIndex", err, errMeta(t, err))
	}
}

func TestCheckParamNamesErrorMessages(t *testing.T) {
	parsed, perr := syntax.Parse("PAUSE JOB $foo")
	if perr != nil {
		t.Fatalf("parse: %v", perr)
	}
	err := checkParamNames(ParamMap{"foo": {State: bind.ParamValue}}, parsed.ParamTokens)
	if !hasReason(err, reasons.InvalidRequest) || !strings.Contains(err.Error(), "parameter foo with no value") {
		t.Errorf("null-value error = %v, want message naming \"parameter foo with no value\"", err)
	}
	err = checkParamNames(ParamMap{}, parsed.ParamTokens)
	if !hasReason(err, reasons.InvalidRequest) || !strings.Contains(err.Error(), "the request does not send the parameter foo, which the statement requires") {
		t.Errorf("missing-param error = %v, want message naming \"the request does not send the parameter foo, which the statement requires\"", err)
	}
	err = checkParamKeys(ParamMap{"foo": {State: bind.ParamValue}}, map[string]dberr.Ident{"foo": {}})
	if !hasReason(err, reasons.InvalidRequest) || strings.Contains(err.Error(), "parameter  with") || !strings.Contains(err.Error(), "sorted index 0 (3 bytes)") {
		t.Errorf("empty-ident null-value error = %v, want fallback without empty ident double space", err)
	}
}
