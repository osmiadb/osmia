package exec

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// oneTable is a catalog with the namespace public and its table t alone.
type oneTable struct{ t *catalog.Table }

func (c oneTable) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	switch {
	case ns == catalog.NoNamespace && name == catalog.PublicName:
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	case ns == catalog.PublicID && name == "t":
		return c.t.Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c oneTable) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if id == c.t.ID {
		return c.t, true, nil
	}
	return nil, false, nil
}

// rangeOf returns the range of the scan of the table t (a INT64, b INT64,
// PRIMARY KEY (a, b)) by the SELECT with the condition where.
func rangeOf(t *testing.T, where string) plan.Range {
	t.Helper()
	tbl := catalog.NewTable(7)
	for _, name := range []string{"a", "b"} {
		if _, err := tbl.AddColumn(name, types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	p, perr := syntax.Parse("SELECT * FROM t WHERE " + where)
	if perr != nil {
		t.Fatal(perr)
	}
	c := oneTable{t: tbl}
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	return plan.Scans(plan.Build(s.Statement))[0].Range
}

// The values of the list of an IN that narrows a scan count in the working
// memory of the statement, by the bytes of the values, until the scan
// releases them: the scan of the list of values that fill the working
// memory runs, and one more byte fails with SIZE_LIMIT_EXCEEDED. A
// condition of one value counts nothing.
func TestTheValuesOfAnInCountInTheWorkingMemoryOfTheScan(t *testing.T) {
	list := []types.Value{types.Int64Value(1), types.Int64Value(2), types.Int64Value(3)}
	size := account.ValuesMemorySize(list)
	r := rangeOf(t, "a IN (1, 2, 3) AND b = 4")
	for _, c := range []struct {
		held int
		ok   bool
	}{
		{account.MemoryMax - size, true},
		{account.MemoryMax - size + 1, false},
	} {
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		if err := acct.Hold(c.held); err != nil {
			t.Fatal(err)
		}
		scope := acct.Scope()
		_, ok, err := values(r, nil, &bind.Env{Work: acct}, func() *account.Statement { return scope }, &rangeBuffer{})
		var e *dberr.Error
		switch {
		case c.ok && (err != nil || !ok || scope.Memory() != int64(size)):
			t.Errorf("the values of the IN with %d bytes held = %v, %v, and the scan holds %d bytes; want the range, and %d bytes", c.held, ok, err, scope.Memory(), size)
		case !c.ok && (!errors.As(err, &e) || e.Reason() != reasons.SizeLimitExceeded):
			t.Errorf("the values of the IN with %d bytes held = %v, want SIZE_LIMIT_EXCEEDED", c.held, err)
		}
		scope.Release()
		if n := acct.Memory(); n != int64(c.held) {
			t.Errorf("the statement holds %d bytes after the scan released its values, want %d", n, c.held)
		}
	}
	_, ok, err := values(rangeOf(t, "a = 1 AND b IN (2)"), nil, &bind.Env{}, func() *account.Statement {
		t.Fatal("the values of conditions of one value count in the working memory")
		return nil
	}, &rangeBuffer{})
	if err != nil || !ok {
		t.Errorf("the values of conditions of one value = %v, %v; want the range", ok, err)
	}
}

// uniqueRangeOf returns the range of the scan of t (a INT64, s Nullable(STRING),
// PRIMARY KEY (a), UNIQUE (s)) for the SELECT with condition where.
func uniqueRangeOf(t *testing.T, where string) plan.Range {
	t.Helper()
	tbl := catalog.NewTable(7)
	nullString, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []catalog.Column{{Name: "a", Type: types.Of(types.Int64)}, {Name: "s", Type: nullString}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("uq_s", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	p, perr := syntax.Parse("SELECT * FROM t WHERE " + where)
	if perr != nil {
		t.Fatal(perr)
	}
	c := oneTable{t: tbl}
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	return plan.Scans(plan.Build(s.Statement))[0].Range
}

// bitmapPlanOf returns the BitmapPlan of the scan of t (a INT64, n INT64,
// s Nullable(STRING), e Array(STRING), PRIMARY KEY (a), INDEX (n), INDEX (s),
// INDEX (e)) for the SELECT with condition where.
func bitmapPlanOf(t *testing.T, where string) *plan.BitmapPlan {
	t.Helper()
	tbl := catalog.NewTable(7)
	nullString, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	arr, err := types.ArrayOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []catalog.Column{
		{Name: "a", Type: types.Of(types.Int64)},
		{Name: "n", Type: types.Of(types.Int64)},
		{Name: "s", Type: nullString},
		{Name: "e", Type: arr},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []catalog.ColumnID{2, 3, 4} {
		if _, err := tbl.AddIndex(id); err != nil {
			t.Fatal(err)
		}
	}
	p, perr := syntax.Parse("SELECT * FROM t WHERE " + where)
	if perr != nil {
		t.Fatal(perr)
	}
	c := oneTable{t: tbl}
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	bp := plan.Scans(plan.Build(s.Statement))[0].Bitmap
	if bp == nil {
		t.Fatalf("expected BitmapPlan for WHERE %s", where)
	}
	return bp
}

// The values of a UNIQUE range leave out the NULL of '=' and of IN, which
// equals no value, and IS NULL takes the NULL of its column.
func TestTheValuesOfARangeFollowTheirConditions(t *testing.T) {
	x, null := types.StringValue("x"), types.Null()
	for _, c := range []struct {
		where string
		ok    bool
		want  [][]types.Value
	}{
		{"s IS NULL", true, [][]types.Value{{null}}},
		{"s = NULL", false, nil},
		{"s IN ('x', NULL)", true, [][]types.Value{{x}}},
		{"s IN (NULL, NULL)", false, nil},
	} {
		r, ok, err := values(uniqueRangeOf(t, c.where), nil, &bind.Env{}, func() *account.Statement {
			return account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		}, &rangeBuffer{})
		var got [][]types.Value
		for _, col := range r.Columns {
			got = append(got, col.Equal...)
		}
		if err != nil || ok != c.ok || len(r.Columns) > 1 || !slices.EqualFunc(got, c.want, func(a, b []types.Value) bool { return slices.EqualFunc(a, b, types.Equal) }) {
			t.Errorf("the values of %s = %v, %v, %v; want %v and %v", c.where, got, ok, err, c.want, c.ok)
		}
	}
}

// evalBitmapExpr preserves NULL elements in IN lists (for 3-valued NOT), maps
// NULL has_any/has_all arguments to opt.None, and falls back to
// access.AllRowsPred when evaluating a fixed expression fails at runtime.
func TestEvalBitmapExprSemanticsAndFallback(t *testing.T) {
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	sc := &tableScanner{
		tx:        nil,
		acct:      acct,
		tables:    nil,
		cursors:   nil,
		fences:    nil,
		semis:     nil,
		wants:     nil,
		lacksLate: nil,
	}
	env := &bind.Env{Work: acct}

	inExpr, err := sc.evalBitmapExpr(bitmapPlanOf(t, "s IN ('x', NULL)").Where, nil, env, func() *account.Statement { return acct }, nil)
	if err != nil {
		t.Fatal(err)
	}
	inPred, ok := inExpr.(access.InPred)
	if !ok || len(inPred.Values) != 2 || !inPred.Values[1].IsNull() {
		t.Fatalf("IN ('x', NULL) = %T (%+v), want access.InPred preserving NULL element", inExpr, inExpr)
	}

	nullAny, err := sc.evalBitmapExpr(bitmapPlanOf(t, "has_any(e, NULL)").Where, nil, env, func() *account.Statement { return acct }, nil)
	if err != nil {
		t.Fatal(err)
	}
	hasAnyPred, ok := nullAny.(access.HasAnyPred)
	if !ok || hasAnyPred.Values.IsSome() {
		t.Fatalf("has_any(e, NULL) = %T (%+v), want access.HasAnyPred with Values=opt.None", nullAny, nullAny)
	}

	// Runtime error (1 / 0) in a leaf falls back to AllRowsPred so per-row
	// WHERE preserves short-circuit error semantics.
	divZero, err := sc.evalBitmapExpr(bitmapPlanOf(t, "n = 1 / 0").Where, nil, env, func() *account.Statement { return acct }, nil)
	if err != nil {
		t.Fatalf("evalBitmapExpr(n = 1 / 0) failed instead of falling back: %v", err)
	}
	if _, ok := divZero.(access.AllRowsPred); !ok {
		t.Fatalf("evalBitmapExpr(n = 1 / 0) = %T, want access.AllRowsPred", divZero)
	}
}

func bitmapPredicateVariants(t *testing.T, dir string) map[string]bool {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	fset := token.NewFileSet()
	variants := map[string]bool{}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", filepath.Join(dir, name), err)
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv == nil || len(fn.Recv.List) != 1 || fn.Name.Name != "bitmapPredicate" {
				continue
			}
			recv := fn.Recv.List[0].Type
			if star, ok := recv.(*ast.StarExpr); ok {
				recv = star.X
			}
			if ident, ok := recv.(*ast.Ident); ok {
				variants[ident.Name] = true
			}
		}
	}
	if len(variants) == 0 {
		t.Fatalf("no BitmapPredicate variants found in %s", dir)
	}
	return variants
}

// plan.BitmapPredicate excludes all executor-only variants, and
// access.BitmapPredicate excludes all planner-only variants.
func TestBitmapPredicateIRSeparation(t *testing.T) {
	planVariants := bitmapPredicateVariants(t, filepath.Join("..", "plan"))
	accessVariants := bitmapPredicateVariants(t, filepath.Join("..", "..", "access"))
	for _, execOnly := range []string{"IsNotNullPred", "AllRowsPred", "IsTruePred"} {
		if !accessVariants[execOnly] {
			t.Errorf("access.BitmapPredicate missing expected executor-only variant %s", execOnly)
		}
		if planVariants[execOnly] {
			t.Errorf("plan.BitmapPredicate contains executor-only variant %s", execOnly)
		}
	}
	for _, planOnly := range []string{"InQueryPred", "NotDistinctPred", "InArrayPred", "TupleInQueryPred", "SemiJoinPred"} {
		if !planVariants[planOnly] {
			t.Errorf("plan.BitmapPredicate missing expected planner-only variant %s", planOnly)
		}
		if accessVariants[planOnly] {
			t.Errorf("access.BitmapPredicate contains planner-only variant %s", planOnly)
		}
	}
}

// EqConstraint distinguishes IS NULL (IsNull: true) from an empty value list
// (IsNull: false, len(Values) == 0) in both equalValues and evalRange3VL.
func TestEqConstraintIsNullVsEmptyValues(t *testing.T) {
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	sc := &tableScanner{
		tx:        nil,
		acct:      acct,
		tables:    nil,
		cursors:   nil,
		fences:    nil,
		semis:     nil,
		wants:     nil,
		lacksLate: nil,
	}
	env := &bind.Env{Work: acct}
	scope := acct.Scope()
	defer scope.Release()

	nullVS, ok, err := equalValues(plan.EqConstraint{IsNull: true}, nil, env, func() *account.Statement { return scope }, &rangeBuffer{})
	if err != nil || !ok || len(nullVS) != 1 || !nullVS[0].IsNull() {
		t.Fatalf("equalValues(IsNull) = %v, %t, %v; want [NULL], true, nil", nullVS, ok, err)
	}
	emptyVS, ok, err := equalValues(plan.EqConstraint{}, nil, env, func() *account.Statement { return scope }, &rangeBuffer{})
	if err != nil || !ok || len(emptyVS) != 0 {
		t.Fatalf("equalValues(empty) = %v, %t, %v; want [], true, nil", emptyVS, ok, err)
	}

	isNullPR := plan.Range{Columns: []plan.Column{{Equal: []plan.EqConstraint{{IsNull: true}}}}}
	krNull, failed, err := sc.evalRange3VL(isNullPR, nil, env, func() *account.Statement { return scope }, true, false)
	if err != nil || failed {
		t.Fatalf("evalRange3VL(IsNull) failed=%t err=%v", failed, err)
	}
	mRange, ok := krNull.match().(access.KeyMatchRange)
	if !ok || len(mRange.Range.Columns) != 1 || len(mRange.Range.Columns[0].Equal) != 1 || len(mRange.Range.Columns[0].Equal[0]) != 1 || !mRange.Range.Columns[0].Equal[0][0].IsNull() {
		t.Fatalf("evalRange3VL(IsNull).match() = %T (%+v), want KeyMatchRange with [NULL]", krNull.match(), krNull.match())
	}

	emptyPR := plan.Range{Columns: []plan.Column{{Equal: []plan.EqConstraint{{Values: []bind.EvalExpr{}}}}}}
	krEmpty, failed, err := sc.evalRange3VL(emptyPR, nil, env, func() *account.Statement { return scope }, true, false)
	if err != nil || failed {
		t.Fatalf("evalRange3VL(empty) failed=%t err=%v", failed, err)
	}
	if _, ok := krEmpty.match().(access.KeyMatchEmptyFalse); !ok {
		t.Fatalf("evalRange3VL(empty).match() = %T, want KeyMatchEmptyFalse", krEmpty.match())
	}

	krPKNull, failed, err := sc.evalRange3VL(isNullPR, nil, env, func() *account.Statement { return scope }, false, false)
	if err != nil || failed {
		t.Fatalf("evalRange3VL(IsNull, allowNullEq=false) failed=%t err=%v", failed, err)
	}
	if _, ok := krPKNull.match().(access.KeyMatchEmptyNullUnknown); !ok {
		t.Fatalf("evalRange3VL(IsNull, allowNullEq=false).match() = %T, want KeyMatchEmptyNullUnknown", krPKNull.match())
	}
}

// The elements of has_any count in the working memory of the statement, as
// the values of IN do: the scan of the elements that fill the working
// memory runs, and one more byte fails with SIZE_LIMIT_EXCEEDED.
func TestTheElementsOfHasAnyCountInTheWorkingMemoryOfTheScan(t *testing.T) {
	list := []types.Value{types.StringValue("x"), types.StringValue("y")}
	size := account.ValuesMemorySize(list)
	bp := bitmapPlanOf(t, "has_any(e, ARRAY['x', 'y'])")
	for _, c := range []struct {
		held int
		ok   bool
	}{
		{account.MemoryMax - size, true},
		{account.MemoryMax - size + 1, false},
	} {
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		if err := acct.Hold(c.held); err != nil {
			t.Fatal(err)
		}
		scope := acct.Scope()
		sc := &tableScanner{
			tx:        nil,
			acct:      acct,
			tables:    nil,
			cursors:   nil,
			fences:    nil,
			semis:     nil,
			wants:     nil,
			lacksLate: nil,
		}
		_, err := sc.evalBitmapExpr(bp.Where, nil, &bind.Env{Work: acct}, func() *account.Statement { return scope }, nil)
		var e *dberr.Error
		switch {
		case c.ok && (err != nil || scope.Memory() != int64(size)):
			t.Errorf("the elements of has_any with %d bytes held = %v, and the scan holds %d bytes; want nil, and %d bytes", c.held, err, scope.Memory(), size)
		case !c.ok && (!errors.As(err, &e) || e.Reason() != reasons.SizeLimitExceeded):
			t.Errorf("the elements of has_any with %d bytes held = %v, want SIZE_LIMIT_EXCEEDED", c.held, err)
		}
		scope.Release()
	}
}

type roguePlanPred struct {
	*plan.EqPred
}

// TestEvalBitmapExprFailsClosed verifies that evalBitmapExprMode,
// evalBitmapExpr, and evalTopLevelBitmap reject nil and unexpected
// plan.BitmapPredicate variants instead of silently returning (nil, nil).
// evalTopLevelBitmap(nil, ...) remains valid because usedWhere returns nil
// when no predicate remains.
func TestEvalBitmapExprFailsClosed(t *testing.T) {
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	sc := &tableScanner{
		tx:        nil,
		acct:      acct,
		tables:    nil,
		cursors:   nil,
		fences:    nil,
		semis:     nil,
		wants:     nil,
		lacksLate: nil,
	}
	env := &bind.Env{Work: acct}
	eq := bitmapPlanOf(t, "s = 'x'").Where.(*plan.EqPred)
	rogue := roguePlanPred{EqPred: eq}

	for _, c := range []struct {
		name string
		call func() (access.BitmapPredicate, error)
		want string
	}{
		{
			name: "evalBitmapExprMode/nil",
			call: func() (access.BitmapPredicate, error) {
				return sc.evalBitmapExprMode(nil, nil, env, func() *account.Statement { return acct }, nil, false)
			},
			want: "nil predicate",
		},
		{
			name: "evalBitmapExpr/nil",
			call: func() (access.BitmapPredicate, error) {
				return sc.evalBitmapExpr(nil, nil, env, func() *account.Statement { return acct }, nil)
			},
			want: "nil predicate",
		},
		{
			name: "evalBitmapExprMode/rogue",
			call: func() (access.BitmapPredicate, error) {
				return sc.evalBitmapExprMode(rogue, nil, env, func() *account.Statement { return acct }, nil, false)
			},
			want: "unexpected predicate",
		},
		{
			name: "evalBitmapExprMode/rogue_under_not",
			call: func() (access.BitmapPredicate, error) {
				return sc.evalBitmapExprMode(rogue, nil, env, func() *account.Statement { return acct }, nil, true)
			},
			want: "unexpected predicate",
		},
		{
			name: "evalBitmapExpr/rogue",
			call: func() (access.BitmapPredicate, error) {
				return sc.evalBitmapExpr(rogue, nil, env, func() *account.Statement { return acct }, nil)
			},
			want: "unexpected predicate",
		},
		{
			name: "evalBitmapExprMode/nested_not_rogue",
			call: func() (access.BitmapPredicate, error) {
				return sc.evalBitmapExprMode(&plan.NotPred{Child: rogue}, nil, env, func() *account.Statement { return acct }, nil, false)
			},
			want: "unexpected predicate",
		},
		{
			name: "evalTopLevelBitmap/rogue",
			call: func() (access.BitmapPredicate, error) {
				local, _, err := sc.evalTopLevelBitmap(rogue, nil, env, func() *account.Statement { return acct }, nil)
				return local, err
			},
			want: "unexpected predicate",
		},
		{
			name: "evalTopLevelBitmap/and_rogue",
			call: func() (access.BitmapPredicate, error) {
				local, _, err := sc.evalTopLevelBitmap(&plan.AndPred{Children: []plan.BitmapPredicate{rogue}}, nil, env, func() *account.Statement { return acct }, nil)
				return local, err
			},
			want: "unexpected predicate",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			out, err := c.call()
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got out=%T err=%v, want error containing %q", out, err, c.want)
			}
		})
	}

	local, semis, err := sc.evalTopLevelBitmap(nil, nil, env, func() *account.Statement { return acct }, nil)
	if err != nil || local != nil || len(semis) != 0 {
		t.Fatalf("evalTopLevelBitmap(nil) = (%T, %d semis, %v), want (nil, 0 semis, nil)", local, len(semis), err)
	}
}
