package server

import (
	"errors"
	"strings"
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

func TestToStepDecodesBoundsAndRejectsInvalidOnes(t *testing.T) {
	t.Parallel()
	where := dberr.Sprintf("the statement 1")
	for _, tc := range []struct {
		name string
		a    *osmiav1.Assertion
		want queryprocessor.Assertion
	}{
		{
			name: "fixed bounds",
			a: &osmiav1.Assertion{
				Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Count{Count: 2}},
				Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MIN, Target: &osmiav1.CountBound_Count{Count: 1}},
			},
			want: queryprocessor.Assertion{
				Matched: opt.Some(queryprocessor.CountBound{Op: queryprocessor.BoundEq, Target: queryprocessor.FixedCount(2)}),
				Changed: opt.Some(queryprocessor.CountBound{Op: queryprocessor.BoundMin, Target: queryprocessor.FixedCount(1)}),
			},
		},
		{
			name: "param and param_len bounds",
			a: &osmiav1.Assertion{
				Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MAX, Target: &osmiav1.CountBound_Param{Param: "n"}},
				Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_ParamLen{ParamLen: "ids"}},
			},
			want: queryprocessor.Assertion{
				Matched: opt.Some(queryprocessor.CountBound{Op: queryprocessor.BoundMax, Target: queryprocessor.ParamCount("n")}),
				Changed: opt.Some(queryprocessor.CountBound{Op: queryprocessor.BoundEq, Target: queryprocessor.ParamLenCount("ids")}),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := toStep(&osmiav1.SqlStep{Sql: "UPDATE t SET x = 1", Assert: tc.a}, where)
			if err != nil {
				t.Fatalf("toStep(%s): %v", tc.name, err)
			}
			if got.Assert != tc.want {
				t.Errorf("Assert = %+v, want %+v", got.Assert, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name   string
		st     *osmiav1.SqlStep
		want   reasons.Error
		reject string
	}{
		{
			name: "step_params",
			st: &osmiav1.SqlStep{
				Sql:        "SELECT 1",
				StepParams: map[string]*osmiav1.StepRef{"x": {Step: 0, Projection: &osmiav1.StepRef_Column{Column: "id"}}},
			},
			want: reasons.InvalidRequest,
		},
		{
			name: "empty assertion",
			st:   &osmiav1.SqlStep{Sql: "SELECT 1", Assert: &osmiav1.Assertion{}},
			want: reasons.InvalidRequest,
		},
		{
			name: "unspecified op",
			st:   &osmiav1.SqlStep{Sql: "SELECT 1", Assert: &osmiav1.Assertion{Matched: &osmiav1.CountBound{Target: &osmiav1.CountBound_Count{Count: 1}}}},
			want: reasons.InvalidRequest,
		},
		{
			name: "out of range op",
			st:   &osmiav1.SqlStep{Sql: "SELECT 1", Assert: &osmiav1.Assertion{Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp(99), Target: &osmiav1.CountBound_Count{Count: 1}}}},
			want: reasons.InvalidRequest,
		},
		{
			name: "missing target",
			st:   &osmiav1.SqlStep{Sql: "SELECT 1", Assert: &osmiav1.Assertion{Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MAX}}},
			want: reasons.InvalidRequest,
		},
		{
			name: "empty param name",
			st:   &osmiav1.SqlStep{Sql: "SELECT 1", Assert: &osmiav1.Assertion{Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Param{Param: ""}}}},
			want: reasons.InvalidValue,
		},
		{
			name:   "uppercase param name not echoed",
			st:     &osmiav1.SqlStep{Sql: "SELECT 1", Assert: &osmiav1.Assertion{Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Param{Param: "Bad987654321"}}}},
			want:   reasons.InvalidValue,
			reject: "987654321",
		},
		{
			name:   "leading digit param_len name not echoed",
			st:     &osmiav1.SqlStep{Sql: "SELECT 1", Assert: &osmiav1.Assertion{Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_ParamLen{ParamLen: "987654321abc"}}}},
			want:   reasons.InvalidValue,
			reject: "987654321",
		},
		{
			name:   "invalid byte param name not echoed",
			st:     &osmiav1.SqlStep{Sql: "SELECT 1", Assert: &osmiav1.Assertion{Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Param{Param: "a-987654321"}}}},
			want:   reasons.InvalidValue,
			reject: "987654321",
		},
		{
			name:   "overlong param name not echoed",
			st:     &osmiav1.SqlStep{Sql: "SELECT 1", Assert: &osmiav1.Assertion{Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_ParamLen{ParamLen: "s987654321" + strings.Repeat("a", 55)}}}},
			want:   reasons.InvalidValue,
			reject: "987654321",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := toStep(tc.st, where)
			e, ok := errors.AsType[*dberr.Error](err)
			if !ok || e.Reason() != tc.want {
				t.Fatalf("toStep(%s) = %v, want %s", tc.name, err, tc.want.Reason())
			}
			if tc.reject != "" && strings.Contains(err.Error(), tc.reject) {
				t.Errorf("toStep(%s) error %q leaked wire bytes %q", tc.name, err.Error(), tc.reject)
			}
		})
	}
}

func TestToStepsAndCommitStepsValidateStepParams(t *testing.T) {
	t.Parallel()
	steps, err := toSteps([]*osmiav1.SqlStep{
		{Sql: "SELECT id FROM t"},
		{
			Sql: "SELECT $a, $b",
			StepParams: map[string]*osmiav1.StepRef{
				"a": {Step: 0, Projection: &osmiav1.StepRef_Column{Column: "id"}},
				"b": {Step: 0, Projection: &osmiav1.StepRef_Columns{Columns: &osmiav1.StepColumns{Names: []string{"id", "name"}}}},
			},
		},
	}, "empty")
	if err != nil {
		t.Fatalf("toSteps valid step_params = %v", err)
	}
	if len(steps[1].StepParams) != 2 || steps[1].StepParams["a"].Step != 0 || steps[1].StepParams["b"].Step != 0 {
		t.Fatalf("unexpected decoded step_params: %+v", steps[1].StepParams)
	}
	for _, tc := range []struct {
		name   string
		step   *osmiav1.SqlStep
		want   reasons.Error
		reject string
	}{
		{
			name:   "invalid key not echoed",
			step:   &osmiav1.SqlStep{Sql: "SELECT 1", StepParams: map[string]*osmiav1.StepRef{"Bad987654321": {Step: 0, Projection: &osmiav1.StepRef_Column{Column: "id"}}}},
			want:   reasons.InvalidValue,
			reject: "987654321",
		},
		{
			name:   "collision with params",
			step:   &osmiav1.SqlStep{Sql: "SELECT $x", Params: map[string]*osmiav1.Value{"x": {Kind: &osmiav1.Value_Int64Value{Int64Value: 1}}}, StepParams: map[string]*osmiav1.StepRef{"x": {Step: 0, Projection: &osmiav1.StepRef_Column{Column: "id"}}}},
			want:   reasons.InvalidRequest,
			reject: "",
		},
		{
			name: "nil ref",
			step: &osmiav1.SqlStep{Sql: "SELECT $x", StepParams: map[string]*osmiav1.StepRef{"x": nil}},
			want: reasons.InvalidRequest,
		},
		{
			name: "self reference",
			step: &osmiav1.SqlStep{Sql: "SELECT $x", StepParams: map[string]*osmiav1.StepRef{"x": {Step: 1, Projection: &osmiav1.StepRef_Column{Column: "id"}}}},
			want: reasons.InvalidRequest,
		},
		{
			name: "forward reference",
			step: &osmiav1.SqlStep{Sql: "SELECT $x", StepParams: map[string]*osmiav1.StepRef{"x": {Step: 2, Projection: &osmiav1.StepRef_Column{Column: "id"}}}},
			want: reasons.InvalidRequest,
		},
		{
			name: "unset projection",
			step: &osmiav1.SqlStep{Sql: "SELECT $x", StepParams: map[string]*osmiav1.StepRef{"x": {Step: 0}}},
			want: reasons.InvalidRequest,
		},
		{
			name: "empty column name",
			step: &osmiav1.SqlStep{Sql: "SELECT $x", StepParams: map[string]*osmiav1.StepRef{"x": {Step: 0, Projection: &osmiav1.StepRef_Column{Column: ""}}}},
			want: reasons.InvalidRequest,
		},
		{
			name: "nil columns message",
			step: &osmiav1.SqlStep{Sql: "SELECT $x", StepParams: map[string]*osmiav1.StepRef{"x": {Step: 0, Projection: &osmiav1.StepRef_Columns{Columns: nil}}}},
			want: reasons.InvalidRequest,
		},
		{
			name: "empty columns names",
			step: &osmiav1.SqlStep{Sql: "SELECT $x", StepParams: map[string]*osmiav1.StepRef{"x": {Step: 0, Projection: &osmiav1.StepRef_Columns{Columns: &osmiav1.StepColumns{}}}}},
			want: reasons.InvalidRequest,
		},
		{
			name: "blank column entry",
			step: &osmiav1.SqlStep{Sql: "SELECT $x", StepParams: map[string]*osmiav1.StepRef{"x": {Step: 0, Projection: &osmiav1.StepRef_Columns{Columns: &osmiav1.StepColumns{Names: []string{"id", ""}}}}}},
			want: reasons.InvalidRequest,
		},
		{
			name:   "duplicate column entry not echoed",
			step:   &osmiav1.SqlStep{Sql: "SELECT $x", StepParams: map[string]*osmiav1.StepRef{"x": {Step: 0, Projection: &osmiav1.StepRef_Columns{Columns: &osmiav1.StepColumns{Names: []string{"secret_987654321", "secret_987654321"}}}}}},
			want:   reasons.InvalidRequest,
			reject: "987654321",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := toSteps([]*osmiav1.SqlStep{{Sql: "SELECT 1"}, tc.step}, "empty")
			e, ok := errors.AsType[*dberr.Error](err)
			if !ok || e.Reason() != tc.want {
				t.Fatalf("toSteps(%s) = %v, want %s", tc.name, err, tc.want.Reason())
			}
			if tc.reject != "" && strings.Contains(err.Error(), tc.reject) {
				t.Errorf("toSteps(%s) leaked wire bytes %q: %v", tc.name, tc.reject, err)
			}
		})
	}
}
