package bind

import (
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestBindKillUUIDAndControlOnly(t *testing.T) {
	p, perr := syntax.Parse("KILL QUERY $id")
	if perr != nil {
		t.Fatalf("Parse: %v", perr)
	}
	if _, err := Bind(p, Catalog{}, Request{}); reasonOf(err) != reasons.InvalidRequest {
		t.Fatalf("Bind(KILL QUERY) = %v, want INVALID_REQUEST", err)
	}
	kq := p.Statement.(*syntax.KillQuery)
	expr, params, err := BindKillUUID(p, kq.ID, "KILL QUERY")
	if err != nil {
		t.Fatalf("BindKillUUID($id): %v", err)
	}
	if len(params) != 1 || params[0].Type.ValueType().Kind() != types.UUID {
		t.Fatalf("params = %+v, want single UUID param", params)
	}
	wantID := uuid.MustParse("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091")
	gotID, err := KillUUIDValue(expr, &Env{Params: []types.Value{types.UUIDValue(wantID)}}, "KILL QUERY")
	if err != nil || gotID != wantID {
		t.Fatalf("KillUUIDValue = (%v, %v), want (%v, nil)", gotID, err, wantID)
	}
	if _, err := KillUUIDValue(expr, &Env{Params: []types.Value{types.Null()}}, "KILL QUERY"); reasonOf(err) != reasons.InvalidValue {
		t.Fatalf("KillUUIDValue(NULL param) = %v, want INVALID_VALUE", err)
	}

	for _, tc := range []struct {
		sql  string
		want reasons.Error
	}{
		{"KILL QUERY '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", reasons.Error{}},
		{"KILL QUERY CAST('0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091' AS UUID)", reasons.Error{}},
		{"KILL QUERY 123", reasons.TypeMismatch},
		{"KILL QUERY TRUE", reasons.TypeMismatch},
		{"KILL QUERY NULL", reasons.InvalidValue},
		{"KILL QUERY 'not-a-uuid'", reasons.InvalidValue},
		{"KILL QUERY (SELECT '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091')", reasons.InvalidRequest},
	} {
		parsed, perr := syntax.Parse(tc.sql)
		if perr != nil {
			t.Fatalf("Parse(%q): %v", tc.sql, perr)
		}
		stmt := parsed.Statement.(*syntax.KillQuery)
		_, _, err := BindKillUUID(parsed, stmt.ID, "KILL QUERY")
		if tc.want == (reasons.Error{}) {
			if err != nil {
				t.Errorf("BindKillUUID(%q) = %v, want nil", tc.sql, err)
			}
		} else if got := reasonOf(err); got != tc.want {
			t.Errorf("BindKillUUID(%q) = %v (reason %v), want %v", tc.sql, err, got, tc.want)
		}
	}

	castNull, perr := syntax.Parse("KILL QUERY CAST(NULL AS UUID)")
	if perr != nil {
		t.Fatal(perr)
	}
	e, _, err := BindKillUUID(castNull, castNull.Statement.(*syntax.KillQuery).ID, "KILL QUERY")
	if err != nil {
		t.Fatalf("BindKillUUID(CAST(NULL AS UUID)): %v", err)
	}
	if _, err := KillUUIDValue(e, &Env{}, "KILL QUERY"); reasonOf(err) != reasons.InvalidValue {
		t.Fatalf("KillUUIDValue(CAST(NULL AS UUID)) = %v, want INVALID_VALUE", err)
	}

	kw, perr := syntax.Parse("KILL WATCH $id")
	if perr != nil {
		t.Fatalf("Parse KILL WATCH: %v", perr)
	}
	if _, err := Bind(kw, Catalog{}, Request{}); reasonOf(err) != reasons.InvalidRequest {
		t.Fatalf("Bind(KILL WATCH) = %v, want INVALID_REQUEST", err)
	}
	wexpr, wparams, err := BindKillUUID(kw, kw.Statement.(*syntax.KillWatch).ID, "KILL WATCH")
	if err != nil {
		t.Fatalf("BindKillUUID(KILL WATCH $id): %v", err)
	}
	if len(wparams) != 1 || wparams[0].Type.ValueType().Kind() != types.UUID {
		t.Fatalf("KILL WATCH params = %+v, want single UUID param", wparams)
	}
	if gotID, err := KillUUIDValue(wexpr, &Env{Params: []types.Value{types.UUIDValue(wantID)}}, "KILL WATCH"); err != nil || gotID != wantID {
		t.Fatalf("KillUUIDValue(KILL WATCH) = (%v, %v), want (%v, nil)", gotID, err, wantID)
	}
}
