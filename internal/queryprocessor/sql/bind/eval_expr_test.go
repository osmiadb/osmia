package bind

import (
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestEvalExprFirewallAndMethods(t *testing.T) {
	rt := reflect.TypeFor[EvalExpr]()
	ptrSize := reflect.TypeFor[*Expr]().Size()
	if rt.Size() != ptrSize {
		t.Fatalf("EvalExpr size = %d, want pointer size %d", rt.Size(), ptrSize)
	}
	for i := range rt.NumField() {
		if rt.Field(i).IsExported() {
			t.Errorf("EvalExpr exposes field %s", rt.Field(i).Name)
		}
	}
	wantMethods := []string{
		"Batched",
		"Deps",
		"Eval",
		"Prefetches",
		"Queries",
		"Type",
		"Values",
		"ValuesWithNull",
		"Volatile",
	}
	var gotMethods []string
	for i := range rt.NumMethod() {
		gotMethods = append(gotMethods, rt.Method(i).Name)
	}
	slices.Sort(gotMethods)
	if !slices.Equal(gotMethods, wantMethods) {
		t.Fatalf("EvalExpr methods = %v, want %v", gotMethods, wantMethods)
	}

	var nilExpr *Expr
	if nilExpr.AsOptEval().IsSome() {
		t.Errorf("(*Expr)(nil).AsOptEval().IsSome() = true, want false")
	}
	panicked := false
	func() {
		defer func() {
			if recover() != nil {
				panicked = true
			}
		}()
		_ = nilExpr.AsEval()
	}()
	if !panicked {
		t.Errorf("(*Expr)(nil).AsEval() did not panic")
	}
}

func TestEvalExprRuntimeAndBatchCompilation(t *testing.T) {
	tbl := catalog.NewTable(1)
	if _, err := tbl.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	cat := oneTable{t: tbl, reads: new(int)}
	parsed, perr := syntax.Parse("SELECT id + 1 FROM t WHERE id > 5")
	if perr != nil {
		t.Fatal(perr)
	}
	b, err := Bind(parsed, Catalog{Uses: cat, Reads: cat}, Request{})
	if err != nil {
		t.Fatal(err)
	}
	sel := b.Statement.(*Select)
	item := sel.Items[0].AsEval()
	where := sel.Where.AsOptEval()
	w, ok := where.Get()
	if !ok {
		t.Fatal("AsOptEval on non-nil Where returned None")
	}
	if got := AsEvalSlice(sel.Items); len(got) != 1 || got[0] != item {
		t.Fatalf("AsEvalSlice mismatch: got %v", got)
	}

	env := &Env{}
	row := []types.Value{types.Int64Value(10)}
	v, err := item.Eval(row, env)
	if err != nil || v.AsInt64() != 11 {
		t.Fatalf("item.Eval = (%v, %v), want 11", v, err)
	}
	cond, err := w.Eval(row, env)
	if err != nil || !cond.AsBool() {
		t.Fatalf("where.Eval = (%v, %v), want true", cond, err)
	}
	if bf := CompileBatchFilter(w, env, func(slot int) bool { return slot == 0 }, nil); bf == nil {
		t.Fatal("CompileBatchFilter returned nil for id > 5")
	}
	if bv := CompileBatchValue(item, env, func(slot int) bool { return slot == 0 }); bv == nil {
		t.Fatal("CompileBatchValue returned nil for id + 1")
	}
}

func TestEvalExprValuesAndValuesWithNull(t *testing.T) {
	tbl := catalog.NewTable(1)
	if _, err := tbl.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("x", nullInt); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	cat := oneTable{t: tbl, reads: new(int)}
	parsed, perr := syntax.Parse("SELECT id FROM t WHERE id IN (SELECT x FROM t)")
	if perr != nil {
		t.Fatal(perr)
	}
	b, err := Bind(parsed, Catalog{Uses: cat, Reads: cat}, Request{})
	if err != nil {
		t.Fatal(err)
	}
	sel := b.Statement.(*Select)
	w := sel.Where.AsEval()
	runner := &oneScan{
		rows:       [][]types.Value{{types.Int64Value(7)}, {types.Null()}},
		subqueries: sel.Subqueries,
		runs:       map[int]int{},
	}
	env := &Env{Queries: runner}
	vals, err := w.Values(env)
	if err != nil || len(vals) != 1 || vals[0].AsInt64() != 7 {
		t.Fatalf("Values = (%v, %v), want [7]", vals, err)
	}
	vals2, hasNull, err := w.ValuesWithNull(env)
	if err != nil || !hasNull || len(vals2) != 1 || vals2[0].AsInt64() != 7 {
		t.Fatalf("ValuesWithNull = (%v, %v, %v), want ([7], true, nil)", vals2, hasNull, err)
	}
}

func findForbiddenTypes(root reflect.Type, forbidden, stopAt []reflect.Type) []string {
	var hits []string
	var walk func(path string, rt reflect.Type, seen map[reflect.Type]bool)
	walk = func(path string, rt reflect.Type, seen map[reflect.Type]bool) {
		if slices.Contains(stopAt, rt) {
			return
		}
		if slices.Contains(forbidden, rt) {
			hits = append(hits, path+" has forbidden type "+rt.String())
			return
		}
		k := rt.Kind()
		if k == reflect.Pointer || k == reflect.Slice || k == reflect.Array {
			walk(path, rt.Elem(), seen)
			return
		}
		if k == reflect.Map {
			walk(path+"<key>", rt.Key(), seen)
			walk(path+"<val>", rt.Elem(), seen)
			return
		}
		if k != reflect.Struct {
			return
		}
		if seen[rt] {
			return
		}
		seen[rt] = true
		for i := range rt.NumField() {
			f := rt.Field(i)
			walk(path+"."+f.Name, f.Type, seen)
		}
	}
	walk(root.String(), root, map[reflect.Type]bool{})
	return hits
}

func TestSubqueryAndPathRefsCarryNoQueryOrExpr(t *testing.T) {
	forbidden := []reflect.Type{
		reflect.TypeFor[Query](),
		reflect.TypeFor[Expr](),
		reflect.TypeFor[BoundSubquery](),
		reflect.TypeFor[Nested](),
		reflect.TypeFor[SemiJoin](),
		reflect.TypeFor[OrderSwitch](),
	}
	stopAt := []reflect.Type{
		reflect.TypeFor[EvalExpr](),
		reflect.TypeFor[Path](),
	}

	t.Run("negative", func(t *testing.T) {
		type badSlice struct{ Xs []*Expr }
		type badOpt struct{ V opt.Val[*Expr] }
		type badMapKey struct{ M map[*Query]int }
		type okWrapper struct {
			E opt.Val[EvalExpr]
			P *Path
		}
		for _, tc := range []struct {
			name string
			rt   reflect.Type
			want bool
		}{
			{name: "slice_of_expr_ptr", rt: reflect.TypeFor[badSlice](), want: true},
			{name: "opt_of_expr_ptr", rt: reflect.TypeFor[badOpt](), want: true},
			{name: "map_key_query_ptr", rt: reflect.TypeFor[badMapKey](), want: true},
			{name: "allowed_eval_and_path", rt: reflect.TypeFor[okWrapper](), want: false},
		} {
			hits := findForbiddenTypes(tc.rt, forbidden, stopAt)
			if (len(hits) > 0) != tc.want {
				t.Errorf("%s: hits=%v, wantHit=%t", tc.name, hits, tc.want)
			}
		}
	})

	for _, rt := range []reflect.Type{
		reflect.TypeFor[SubqueryRef](),
		reflect.TypeFor[PathRef](),
		reflect.TypeFor[SubqueryMeta](),
		reflect.TypeFor[SemiJoinRef](),
	} {
		for _, hit := range findForbiddenTypes(rt, forbidden, stopAt) {
			t.Error(hit)
		}
	}

	qr := reflect.TypeFor[QueryRunner]()
	checkParam := func(method string, want reflect.Type) {
		m, ok := qr.MethodByName(method)
		if !ok {
			t.Fatalf("QueryRunner missing method %s", method)
		}
		if got := m.Type.In(0); got != want {
			t.Errorf("QueryRunner.%s param 0 = %s, want %s", method, got, want)
		}
	}
	checkParam("Run", reflect.TypeFor[SubqueryRef]())
	checkParam("Follow", reflect.TypeFor[PathRef]())
	checkParam("SemiMode", reflect.TypeFor[SemiJoinID]())
	checkParam("ProbeSemi", reflect.TypeFor[SemiJoinRef]())
}
