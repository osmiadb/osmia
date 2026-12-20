package server

import (
	"errors"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

func TestToCatalogStepsRejectsAssertAndStepParamsUpfront(t *testing.T) {
	t.Parallel()
	stepRef := map[string]*osmiav1.StepRef{"x": {Step: 0, Projection: &osmiav1.StepRef_Column{Column: "id"}}}
	for _, tc := range []struct {
		name string
		sts  []*osmiav1.SqlStep
		want string
	}{
		{
			name: "assert rejected before bound decode",
			sts: []*osmiav1.SqlStep{
				{Sql: "CREATE TABLE a (id INT64, PRIMARY KEY (id))"},
				{Sql: "CREATE TABLE b (id INT64, PRIMARY KEY (id))", Assert: &osmiav1.Assertion{}},
			},
			want: "1",
		},
		{
			name: "assert with param bound rejected upfront",
			sts: []*osmiav1.SqlStep{
				{Sql: "CREATE TABLE a (id INT64, PRIMARY KEY (id))", Assert: &osmiav1.Assertion{
					Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Param{Param: "n"}},
				}},
			},
			want: "0",
		},
		{
			name: "step_params rejected before param decode",
			sts: []*osmiav1.SqlStep{
				{Sql: "CREATE TABLE a (id INT64, PRIMARY KEY (id))", Params: map[string]*osmiav1.Value{"bad name": nil}, StepParams: stepRef},
			},
			want: "0",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := toCatalogSteps(tc.sts, "empty")
			e, ok := errors.AsType[*dberr.Error](err)
			if !ok || e.Reason() != reasons.InvalidRequest {
				t.Fatalf("toCatalogSteps = %v, want INVALID_REQUEST", err)
			}
			m, derr := connectproto.UnmarshalErrorDetail(e.Wire("t").Details()[0])
			if derr != nil {
				t.Fatal(derr)
			}
			if got := m.(*errdetails.ErrorInfo).GetMetadata()["stepIndex"]; got != tc.want {
				t.Errorf("stepIndex = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestToStepRejectsStepParamsAndDynamicBounds(t *testing.T) {
	t.Parallel()
	where := dberr.Sprintf("the statement 1")
	good, err := toStep(&osmiav1.SqlStep{
		Sql: "UPDATE t SET x = 1",
		Assert: &osmiav1.Assertion{
			Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Count{Count: 2}},
			Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MIN, Target: &osmiav1.CountBound_Count{Count: 1}},
		},
	}, where)
	if err != nil {
		t.Fatalf("toStep valid: %v", err)
	}
	wantAssert := queryprocessor.Assertion{
		Matched: opt.Some(queryprocessor.CountBound{Op: queryprocessor.BoundEq, N: 2}),
		Changed: opt.Some(queryprocessor.CountBound{Op: queryprocessor.BoundMin, N: 1}),
	}
	if good.Assert != wantAssert {
		t.Errorf("Assert = %+v, want %+v", good.Assert, wantAssert)
	}

	for name, st := range map[string]*osmiav1.SqlStep{
		"step_params": {
			Sql:        "SELECT 1",
			StepParams: map[string]*osmiav1.StepRef{"x": {Step: 0, Projection: &osmiav1.StepRef_Column{Column: "id"}}},
		},
		"empty assertion": {
			Sql:    "SELECT 1",
			Assert: &osmiav1.Assertion{},
		},
		"unspecified op": {
			Sql:    "SELECT 1",
			Assert: &osmiav1.Assertion{Matched: &osmiav1.CountBound{Target: &osmiav1.CountBound_Count{Count: 1}}},
		},
		"out of range op": {
			Sql:    "SELECT 1",
			Assert: &osmiav1.Assertion{Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp(99), Target: &osmiav1.CountBound_Count{Count: 1}}},
		},
		"missing target": {
			Sql:    "SELECT 1",
			Assert: &osmiav1.Assertion{Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MAX}},
		},
		"param target": {
			Sql:    "SELECT 1",
			Assert: &osmiav1.Assertion{Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Param{Param: "n"}}},
		},
		"param_len target": {
			Sql:    "SELECT 1",
			Assert: &osmiav1.Assertion{Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_ParamLen{ParamLen: "ids"}}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := toStep(st, where)
			if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidRequest {
				t.Errorf("toStep(%s) = %v, want INVALID_REQUEST", name, err)
			}
		})
	}
}
