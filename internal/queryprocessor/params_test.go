package queryprocessor

import (
	"errors"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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
	if err := validateParams([]types.Value{types.Int64Value(1)}, nil); !hasReason(err, reasons.InvalidRequest) {
		t.Errorf("count mismatch: got %v, want INVALID_REQUEST", err)
	}

	// Nullable param accepts NULL; non-Nullable CAST(? AS T), Array, Map reject NULL with TYPE_MISMATCH + sqlOffset.
	if err := validateParams([]types.Value{types.Null()}, []bind.ParamSpec{{Type: nullInt, Pos: 10}}); err != nil {
		t.Errorf("NULL for Nullable(INT64): %v", err)
	}
	for _, spec := range []bind.ParamSpec{
		{Type: types.Of(types.Int64), Exact: true, Pos: 12},
		{Type: arrInt, Pos: 15},
		{Type: mapSI, Pos: 18},
	} {
		err := validateParams([]types.Value{types.Null()}, []bind.ParamSpec{spec})
		if !hasReason(err, reasons.TypeMismatch) {
			t.Errorf("NULL for %s: got %v, want TYPE_MISMATCH", spec.Type, err)
			continue
		}
		if got := errMeta(t, err)["sqlOffset"]; got == "" {
			t.Errorf("NULL for %s: missing sqlOffset metadata", spec.Type)
		}
	}

	// Nominal parameter accepts its unwrapped base wire value, rejects mismatched wire kind.
	if err := validateParams([]types.Value{types.Int64Value(42)}, []bind.ParamSpec{{Type: nullNomID, Pos: 7}}); err != nil {
		t.Errorf("INT64 wire value for Nullable(public.order_id): %v", err)
	}
	if err := validateParams([]types.Value{types.StringValue("42")}, []bind.ParamSpec{{Type: nullNomID, Pos: 7}}); !hasReason(err, reasons.TypeMismatch) {
		t.Errorf("STRING wire value for Nullable(public.order_id): got %v, want TYPE_MISMATCH", err)
	}

	// DECIMAL write/CAST enforces FitsIn -> VALUE_OUT_OF_RANGE.
	if err := validateParams([]types.Value{types.DecimalValue(dFit)}, []bind.ParamSpec{{Type: nullDec52, Pos: 7}}); err != nil {
		t.Errorf("fitting DECIMAL for write: %v", err)
	}
	if err := validateParams([]types.Value{types.DecimalValue(dOver)}, []bind.ParamSpec{{Type: nullDec52, Pos: 7}}); !hasReason(err, reasons.ValueOutOfRange) {
		t.Errorf("oversized DECIMAL for write: got %v, want VALUE_OUT_OF_RANGE", err)
	}
}

type discardRows struct{}

func (discardRows) Columns([]exec.Column) error { return nil }
func (discardRows) Row([]types.Value) error     { return nil }

// End-to-end prepare/ExecuteTx parameter behavior: unresolved non-empty '?'
// array fails at bind time with TYPE_MISMATCH + sqlOffset; non-Nullable column
// write with NULL passes parameter validation and fails with NOT_NULL_VIOLATION.
func TestStaticParamPrepareEndToEnd(t *testing.T) {
	l := newEnv(t, true).start(t, clock.Real{})
	var noTenant tenant.ID
	if _, err := l.ExecuteTx(t.Context(), noTenant, []Step{step("CREATE TABLE t (id INT64, d DECIMAL(5, 2), PRIMARY KEY (id))")}, nil, nil); err != nil {
		t.Fatal(err)
	}

	// Non-empty array sent to unresolved '?' fails at bind time with TYPE_MISMATCH + sqlOffset.
	nonEmptyArr := types.ArrayValue([]types.Value{types.Int64Value(1), types.Int64Value(2)})
	err := l.Query(t.Context(), noTenant, "SELECT ?", []types.Value{nonEmptyArr}, discardRows{})
	if !hasReason(err, reasons.TypeMismatch) || errMeta(t, err)["sqlOffset"] != "7" {
		t.Errorf("SELECT ? with non-empty array: got %v (meta=%v), want TYPE_MISMATCH at sqlOffset 7", err, errMeta(t, err))
	}

	// Parameter count mismatch fails with INVALID_REQUEST even on unresolved SQL.
	err = l.Query(t.Context(), noTenant, "SELECT ?", nil, discardRows{})
	if !hasReason(err, reasons.InvalidRequest) {
		t.Errorf("SELECT ? with 0 params: got %v, want INVALID_REQUEST", err)
	}

	// Non-Nullable column write with NULL fails with NOT_NULL_VIOLATION (not TYPE_MISMATCH).
	_, err = l.ExecuteTx(t.Context(), noTenant, []Step{step("INSERT INTO t (id, d) VALUES (?, 1.00)", types.Null())}, nil, nil)
	if !hasReason(err, reasons.NotNullViolation) {
		t.Errorf("INSERT NULL into non-null PK: got %v, want NOT_NULL_VIOLATION", err)
	}

	// DECIMAL comparison allows arbitrary precision/scale, while write enforces DECIMAL(5, 2).
	dOver, err := decimal.Parse("1234.567")
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Query(t.Context(), noTenant, "SELECT id FROM t WHERE d > ?", []types.Value{types.DecimalValue(dOver)}, discardRows{}); err != nil {
		t.Errorf("DECIMAL comparison with oversized param: %v", err)
	}
	if _, err := l.ExecuteTx(t.Context(), noTenant, []Step{step("INSERT INTO t (id, d) VALUES (1, ?)", types.DecimalValue(dOver))}, nil, nil); !hasReason(err, reasons.ValueOutOfRange) {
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
