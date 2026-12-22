package sqlmodel_test

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func mustParse(t *testing.T, sql string) *syntax.Parsed {
	t.Helper()
	p, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	return p
}

func stepTestCatalog(t *testing.T) *sqlmodel.Catalog {
	t.Helper()
	cat := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	nullStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	nullI64, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	tbl := &catalog.Table{
		ID: 1,
		ColumnSchema: catalog.ColumnSchema{
			Columns: []catalog.Column{
				{ID: 1, Name: "k", Type: types.Of(types.Int64)},
				{ID: 2, Name: "w", Type: types.Of(types.String)},
				{ID: 3, Name: "nw", Type: nullStr},
				{ID: 4, Name: "ni", Type: nullI64},
			},
		},
	}
	if err := cat.PutTable("t", tbl); err != nil {
		t.Fatal(err)
	}
	return cat
}

func assertRefusal(t *testing.T, err error, want reasons.Error) {
	t.Helper()
	ref, ok := errors.AsType[*sqlmodel.Refusal](err)
	if !ok || ref.Reason != want {
		t.Fatalf("got err = %v, want *sqlmodel.Refusal(%s)", err, want.Reason())
	}
}

func TestResolveStepParamsValidationAndPasses(t *testing.T) {
	cat := stepTestCatalog(t)
	tbl, _ := cat.Table("t")
	colK, colW, colNW, colNI := tbl.Columns[0], tbl.Columns[1], tbl.Columns[2], tbl.Columns[3]

	// Valid single-column binding preserves private copy (input slice unchanged).
	pSingle := mustParse(t, "UPDATE t SET w = $p1 WHERE k = $p2")
	inParams := []history.Value{history.StringValue("new"), history.OmittedValue()}
	priorOne := []sqlmodel.Result{{
		Columns: []catalog.Column{colK, colW},
		Rows:    [][]history.Value{{history.Int64Value(42), history.StringValue("old")}},
	}}
	got, err := sqlmodel.ResolveStepParams(cat, pSingle, inParams, map[string]history.StepRef{"p2": history.SingleColumnRef(0, "k")}, 1, priorOne)
	if err != nil {
		t.Fatalf("ResolveStepParams single: %v", err)
	}
	if !inParams[1].IsOmitted() {
		t.Errorf("ResolveStepParams mutated caller input params: %+v", inParams)
	}
	if got[1].Int64 == nil || *got[1].Int64 != 42 {
		t.Errorf("resolved p2 = %+v, want int64(42)", got[1])
	}

	// Single-column with 0 or 2 rows yields INVALID_STATE.
	for _, tc := range []struct {
		name string
		rows [][]history.Value
	}{
		{"zero rows", nil},
		{"two rows", [][]history.Value{{history.Int64Value(1)}, {history.Int64Value(2)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prior := []sqlmodel.Result{{Columns: []catalog.Column{colK}, Rows: tc.rows}}
			_, err := sqlmodel.ResolveStepParams(cat, pSingle, inParams, map[string]history.StepRef{"p2": history.SingleColumnRef(0, "k")}, 1, prior)
			assertRefusal(t, err, reasons.InvalidState)
		})
	}

	// Pass 1 errors (missing/ambiguous/deferred/type mismatch) beat Pass 2 INVALID_STATE.
	zeroRows := []sqlmodel.Result{{Columns: []catalog.Column{colK, colW}, Rows: nil}}
	t.Run("missing column", func(t *testing.T) {
		_, err := sqlmodel.ResolveStepParams(cat, pSingle, inParams, map[string]history.StepRef{"p2": history.SingleColumnRef(0, "missing")}, 1, zeroRows)
		assertRefusal(t, err, reasons.InvalidRequest)
	})
	t.Run("ambiguous duplicate column", func(t *testing.T) {
		dup := []sqlmodel.Result{{Columns: []catalog.Column{colK, colK}, Rows: nil}}
		_, err := sqlmodel.ResolveStepParams(cat, pSingle, inParams, map[string]history.StepRef{"p2": history.SingleColumnRef(0, "k")}, 1, dup)
		assertRefusal(t, err, reasons.InvalidRequest)
	})
	t.Run("deferred column", func(t *testing.T) {
		def := []sqlmodel.Result{{Columns: []catalog.Column{colK}, Deferred: []bool{true}, Rows: nil}}
		_, err := sqlmodel.ResolveStepParams(cat, pSingle, inParams, map[string]history.StepRef{"p2": history.SingleColumnRef(0, "k")}, 1, def)
		assertRefusal(t, err, reasons.InvalidRequest)
	})
	t.Run("static type mismatch beats INVALID_STATE", func(t *testing.T) {
		_, err := sqlmodel.ResolveStepParams(cat, pSingle, inParams, map[string]history.StepRef{"p2": history.SingleColumnRef(0, "w")}, 1, zeroRows)
		assertRefusal(t, err, reasons.TypeMismatch)
	})
	t.Run("collision with explicit params", func(t *testing.T) {
		collide := []history.Value{history.StringValue("new"), history.Int64Value(7)}
		_, err := sqlmodel.ResolveStepParams(cat, pSingle, collide, map[string]history.StepRef{"p2": history.SingleColumnRef(0, "k")}, 1, priorOne)
		assertRefusal(t, err, reasons.InvalidRequest)
	})
	t.Run("non-omittable OPTIONAL fully bound", func(t *testing.T) {
		pOpt := mustParse(t, "UPDATE t SET OPTIONAL w = $p1 WHERE k = $p2")
		_, err := sqlmodel.ResolveStepParams(cat, pOpt, []history.Value{history.OmittedValue(), history.Int64Value(1)}, map[string]history.StepRef{"p1": history.SingleColumnRef(0, "w")}, 1, priorOne)
		assertRefusal(t, err, reasons.InvalidRequest)
	})
	t.Run("exact non-null CAST rejects runtime NULL", func(t *testing.T) {
		pCast := mustParse(t, "UPDATE t SET w = $p1 WHERE k = CAST($p2 AS INT64)")
		nullRow := []sqlmodel.Result{{Columns: []catalog.Column{colNI}, Rows: [][]history.Value{{history.NullValue()}}}}
		_, err := sqlmodel.ResolveStepParams(cat, pCast, inParams, map[string]history.StepRef{"p2": history.SingleColumnRef(0, "ni")}, 1, nullRow)
		assertRefusal(t, err, reasons.TypeMismatch)
	})
	t.Run("exact nullable CAST accepts non-null SingleColumn", func(t *testing.T) {
		pCast := mustParse(t, "UPDATE t SET w = $p1 WHERE k = CAST($p2 AS Nullable(INT64))")
		res, err := sqlmodel.ResolveStepParams(cat, pCast, inParams, map[string]history.StepRef{"p2": history.SingleColumnRef(0, "k")}, 1, priorOne)
		if err != nil {
			t.Fatalf("ResolveStepParams non-null into Nullable CAST: %v", err)
		}
		if res[1].Int64 == nil || *res[1].Int64 != 42 {
			t.Errorf("resolved p2 = %+v, want int64(42)", res[1])
		}
	})
	t.Run("exact nullable Struct field accepts non-null RowSetColumns and rejects Nullable into non-null", func(t *testing.T) {
		pCast := mustParse(t, "SELECT k FROM t WHERE CAST($p1 AS Array(Struct(a INT64, b Nullable(INT64)))) IS NOT NULL")
		colK2 := catalog.Column{ID: 5, Name: "k2", Type: types.Of(types.Int64)}
		prior := []sqlmodel.Result{{Columns: []catalog.Column{colK, colK2, colNI}, Rows: [][]history.Value{{history.Int64Value(1), history.Int64Value(2), history.Int64Value(3)}}}}
		if _, err := sqlmodel.ResolveStepParams(cat, pCast, []history.Value{history.OmittedValue()}, map[string]history.StepRef{"p1": history.RowSetColumnsRef(0, "k", "k2")}, 1, prior); err != nil {
			t.Fatalf("ResolveStepParams non-null into Nullable Struct field: %v", err)
		}
		_, err := sqlmodel.ResolveStepParams(cat, pCast, []history.Value{history.OmittedValue()}, map[string]history.StepRef{"p1": history.RowSetColumnsRef(0, "ni", "k")}, 1, prior)
		assertRefusal(t, err, reasons.TypeMismatch)
	})
	t.Run("flat array empty rows yields empty array", func(t *testing.T) {
		pHas := mustParse(t, "UPDATE t SET w = $p1 WHERE has($p2, k)")
		res, err := sqlmodel.ResolveStepParams(cat, pHas, inParams, map[string]history.StepRef{"p2": history.RowSetColumnsRef(0, "k")}, 1, zeroRows)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res[1].Array == nil || len(*res[1].Array) != 0 {
			t.Errorf("resolved empty row set = %+v, want empty array", res[1])
		}
	})
	t.Run("flat array runtime NULL fails with TYPE_MISMATCH", func(t *testing.T) {
		pHas := mustParse(t, "UPDATE t SET w = $p1 WHERE has($p2, k)")
		nullArr := []sqlmodel.Result{{Columns: []catalog.Column{colNI}, Rows: [][]history.Value{{history.Int64Value(1)}, {history.NullValue()}}}}
		_, err := sqlmodel.ResolveStepParams(cat, pHas, inParams, map[string]history.StepRef{"p2": history.RowSetColumnsRef(0, "ni")}, 1, nullArr)
		assertRefusal(t, err, reasons.TypeMismatch)
	})
	t.Run("emit deferred flags mark commit-time columns", func(t *testing.T) {
		ep := mustParse(t, "EMIT INTO s (w) VALUES ($p1) RETURNING _event_id, _seq, _emitted_at, w")
		flags := sqlmodel.EmitDeferredFlags(ep.Statement.(*syntax.Emit), []catalog.Column{{Name: "_event_id"}, {Name: "_seq"}, {Name: "_emitted_at"}, {Name: "w"}})
		want := []bool{false, true, true, false}
		if len(flags) != len(want) {
			t.Fatalf("flags = %v, want %v", flags, want)
		}
		for i := range want {
			if flags[i] != want[i] {
				t.Errorf("flags[%d] = %v, want %v", i, flags[i], want[i])
			}
		}
		_ = colNW
	})
}

func TestResolveAssertDynamicTargetsAndContradictions(t *testing.T) {
	cat := stepTestCatalog(t)
	pUpd := mustParse(t, "UPDATE t SET w = $p1 WHERE has($p2, k) AND k >= $p3")
	params := []history.Value{
		history.StringValue("x"),
		history.ArrayValue(),
		history.Int64Value(0),
	}
	ra, err := sqlmodel.ResolveAssert(pUpd, cat, history.Assert{
		Matched: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.ParamLenTarget{Name: "p2"}}),
		Changed: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.ParamTarget{Name: "p3"}}),
	}, params)
	if err != nil {
		t.Fatalf("ResolveAssert valid empty array + zero: %v", err)
	}
	if ref := ra.Check(opt.Some[uint64](0), opt.Some[uint64](0)); ref != nil {
		t.Errorf("Check(0, 0) = %v, want nil", ref)
	}
	if ref := ra.Check(opt.Some[uint64](1), opt.Some[uint64](0)); ref == nil || ref.Reason != reasons.AssertionFailed {
		t.Errorf("Check(1, 0) = %v, want ASSERTION_FAILED", ref)
	}

	// Omitted -> INVALID_REQUEST; NULL/negative/dynamic contradiction -> INVALID_VALUE; wrong type -> TYPE_MISMATCH.
	omitted := []history.Value{history.StringValue("x"), history.OmittedValue(), history.Int64Value(0)}
	_, err = sqlmodel.ResolveAssert(pUpd, cat, history.Assert{Matched: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.ParamLenTarget{Name: "p2"}})}, omitted)
	assertRefusal(t, err, reasons.InvalidRequest)

	nullArr := []history.Value{history.StringValue("x"), history.NullValue(), history.Int64Value(0)}
	_, err = sqlmodel.ResolveAssert(pUpd, cat, history.Assert{Matched: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.ParamLenTarget{Name: "p2"}})}, nullArr)
	assertRefusal(t, err, reasons.InvalidValue)

	negInt := []history.Value{history.StringValue("x"), history.ArrayValue(), history.Int64Value(-1)}
	_, err = sqlmodel.ResolveAssert(pUpd, cat, history.Assert{Matched: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.ParamTarget{Name: "p3"}})}, negInt)
	assertRefusal(t, err, reasons.InvalidValue)

	// param target on STRING column -> TYPE_MISMATCH.
	_, err = sqlmodel.ResolveAssert(pUpd, cat, history.Assert{Matched: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.ParamTarget{Name: "p1"}})}, params)
	assertRefusal(t, err, reasons.TypeMismatch)

	// Fixed contradiction -> INVALID_REQUEST; dynamic contradiction -> INVALID_VALUE.
	_, err = sqlmodel.ResolveAssert(pUpd, cat, history.Assert{
		Matched: opt.Some(history.CountBound{Op: history.AssertMax, Target: history.CountTarget{N: 0}}),
		Changed: opt.Some(history.CountBound{Op: history.AssertMin, Target: history.CountTarget{N: 1}}),
	}, params)
	assertRefusal(t, err, reasons.InvalidRequest)

	dynContra := []history.Value{history.StringValue("x"), history.ArrayValue(), history.Int64Value(1)}
	_, err = sqlmodel.ResolveAssert(pUpd, cat, history.Assert{
		Matched: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.ParamLenTarget{Name: "p2"}}),
		Changed: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.ParamTarget{Name: "p3"}}),
	}, dynContra)
	assertRefusal(t, err, reasons.InvalidValue)

	// Struct value passed to param_len -> TYPE_MISMATCH.
	structVal := []history.Value{history.StringValue("x"), history.StructValue(history.Int64Value(1)), history.Int64Value(0)}
	_, err = sqlmodel.ResolveAssert(pUpd, nil, history.Assert{Matched: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.ParamLenTarget{Name: "p2"}})}, structVal)
	assertRefusal(t, err, reasons.TypeMismatch)
}
