package stepbind

import (
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func newStmtAcct(t *testing.T) *account.Statement {
	t.Helper()
	req := account.NewRequest(t.Context(), tenant.Key{}, account.User)
	return req.Transaction(func() error { return nil }).Statement()
}

func paramEntry(name string, spec bind.ParamSpec) bind.ParamEntry {
	return bind.ParamEntry{
		Name:      name,
		Ident:     dberr.IdentOf(&syntax.Param{Name: name}),
		ParamSpec: spec,
		Required:  true,
	}
}

func mustNullable(t *testing.T, inner types.Type) types.Type {
	t.Helper()
	n, err := types.NullableOf(inner)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func mustArray(t *testing.T, elem types.Type) types.Type {
	t.Helper()
	a, err := types.ArrayOf(elem)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func mustStruct(t *testing.T, fields ...types.Field) types.Type {
	t.Helper()
	s, err := types.StructOf(fields)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func wantErrReason(t *testing.T, name string, err error, want reasons.Error) *dberr.Error {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != want {
		t.Fatalf("%s = %v, want %s", name, err, want.Reason())
	}
	return de
}

func TestProjectionCopiesSlices(t *testing.T) {
	in := []string{"a", "b"}
	p := RowSetColumns(in)
	in[0] = "mutated"
	got := p.Match(ProjectionCases[[]string]{
		SingleColumn:  func(string) []string { return nil },
		RowSetColumns: func(names []string) []string { return names },
	})
	if got[0] != "a" || got[1] != "b" {
		t.Fatalf("RowSetColumns retained caller slice: %v", got)
	}
	got[0] = "changed"
	again := p.Match(ProjectionCases[[]string]{
		SingleColumn:  func(string) []string { return nil },
		RowSetColumns: func(names []string) []string { return names },
	})
	if again[0] != "a" {
		t.Fatalf("Match leaked internal slice: %v", again)
	}
}

func TestSingleColumnChecksAndCardinality(t *testing.T) {
	nullInt := mustNullable(t, types.Of(types.Int64))
	table := bind.ParamTable{paramEntry("x", bind.ParamSpec{Type: nullInt, Pos: 12})}
	acct := newStmtAcct(t)

	// Static error (type mismatch) beats 0-row INVALID_STATE deterministically.
	r := New([]map[string]Ref{nil, {"x": {Step: 0, Projection: SingleColumn("s")}}})
	_, err := r.Resolve(1, nil, map[string]Ref{"x": {Step: 0, Projection: SingleColumn("s")}},
		[]exec.Result{{Columns: []exec.Column{{Name: "s", Type: types.Of(types.String)}}}},
		table, nil, acct)
	de := wantErrReason(t, "type mismatch on 0 rows", err, reasons.TypeMismatch)
	if off, ok := de.Value(reasons.MetadataSqlOffset); !ok || off != "12" {
		t.Errorf("sqlOffset = (%q, %v), want 12", off, ok)
	}

	// Unknown, ambiguous, deferred, and column-less errors beat 0-row INVALID_STATE.
	for _, tc := range []struct {
		name string
		src  exec.Result
		col  string
	}{
		{"no columns", exec.Result{}, "id"},
		{"unknown col", exec.Result{Columns: []exec.Column{{Name: "id", Type: types.Of(types.Int64)}}}, "ID"},
		{"ambiguous col", exec.Result{Columns: []exec.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "id", Type: types.Of(types.Int64)}}}, "id"},
		{"deferred col", exec.Result{Columns: []exec.Column{{Name: "_seq", Type: types.Of(types.Uint64)}}, Deferred: []bool{true}}, "_seq"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := New(nil)
			_, err := r.Resolve(1, nil, map[string]Ref{"x": {Step: 0, Projection: SingleColumn(tc.col)}}, []exec.Result{tc.src}, table, nil, newStmtAcct(t))
			_ = wantErrReason(t, tc.name, err, reasons.InvalidRequest)
		})
	}

	// 0 and 2 rows fail with INVALID_STATE without leaking cell values.
	for _, tc := range []struct {
		name string
		rows [][]types.Value
	}{
		{"0 rows", nil},
		{"2 rows", [][]types.Value{{types.Int64Value(987654321)}, {types.Int64Value(123456789)}}},
	} {
		r := New(nil)
		_, err := r.Resolve(1, nil, map[string]Ref{"x": {Step: 0, Projection: SingleColumn("id")}},
			[]exec.Result{{Columns: []exec.Column{{Name: "id", Type: types.Of(types.Int64)}}, Rows: tc.rows}},
			table, nil, newStmtAcct(t))
		_ = wantErrReason(t, tc.name, err, reasons.InvalidState)
		if strings.Contains(err.Error(), "987654321") || strings.Contains(err.Error(), "123456789") {
			t.Errorf("%s leaked cell value: %v", tc.name, err)
		}
	}

	// Nullable(INT64) source into exact non-null CAST($x AS INT64) passes ParamNull
	// when the runtime cell is NULL and ParamValue when non-null.
	exactTable := bind.ParamTable{paramEntry("x", bind.ParamSpec{Type: types.Of(types.Int64), Exact: true, Pos: 5})}
	merged, err := New(nil).Resolve(1, nil, map[string]Ref{"x": {Step: 0, Projection: SingleColumn("id")}},
		[]exec.Result{{Columns: []exec.Column{{Name: "id", Type: nullInt}}, Rows: [][]types.Value{{types.Null()}}}},
		exactTable, nil, newStmtAcct(t))
	if err != nil || merged["x"].State != bind.ParamNull {
		t.Fatalf("NULL cell into exact slot = %+v, %v; want ParamNull, nil", merged["x"], err)
	}
	merged, err = New(nil).Resolve(1, nil, map[string]Ref{"x": {Step: 0, Projection: SingleColumn("id")}},
		[]exec.Result{{Columns: []exec.Column{{Name: "id", Type: nullInt}}, Rows: [][]types.Value{{types.Int64Value(7)}}}},
		exactTable, nil, newStmtAcct(t))
	if err != nil || merged["x"].State != bind.ParamValue || merged["x"].Value.AsInt64() != 7 {
		t.Fatalf("non-null cell into exact slot = %+v, %v; want 7", merged["x"], err)
	}
}

func TestDeadOptionalCheck(t *testing.T) {
	nullInt := mustNullable(t, types.Of(types.Int64))
	table := bind.ParamTable{
		paramEntry("a", bind.ParamSpec{Type: nullInt, Pos: 1}),
		paramEntry("b", bind.ParamSpec{Type: nullInt, Pos: 10}),
	}
	src := []exec.Result{{Columns: []exec.Column{{Name: "id", Type: types.Of(types.Int64)}}, Rows: [][]types.Value{{types.Int64Value(1)}}}}
	opts := []bind.OptionalItem{{Pos: 20, Controls: []int{0, 1}}}

	// Both controls bound via step_params -> INVALID_REQUEST.
	_, err := New(nil).Resolve(1, nil, map[string]Ref{
		"a": {Step: 0, Projection: SingleColumn("id")},
		"b": {Step: 0, Projection: SingleColumn("id")},
	}, src, table, opts, newStmtAcct(t))
	_ = wantErrReason(t, "all controls bound", err, reasons.InvalidRequest)

	// One control in params, one in step_params -> allowed.
	if _, err := New(nil).Resolve(1, map[string]bind.ParamSlot{"a": {State: bind.ParamValue, Value: types.Int64Value(2)}},
		map[string]Ref{"b": {Step: 0, Projection: SingleColumn("id")}}, src, table, opts, newStmtAcct(t)); err != nil {
		t.Fatalf("partial step_params on OPTIONAL = %v, want nil", err)
	}

	// ORDER BY SWITCH ... DEFAULT (Switch: true) -> allowed.
	switchOpts := []bind.OptionalItem{{Pos: 20, Controls: []int{0}, Switch: true}}
	if _, err := New(nil).Resolve(1, nil, map[string]Ref{"a": {Step: 0, Projection: SingleColumn("id")}}, src, table, switchOpts, newStmtAcct(t)); err != nil {
		t.Fatalf("SWITCH DEFAULT bound by step_params = %v, want nil", err)
	}
}

func TestCacheSeparationValidationOnHitAndLifetimeRelease(t *testing.T) {
	nullInt := mustNullable(t, types.Of(types.Int64))
	sStruct := mustStruct(t, types.Field{Name: "k", Type: types.Of(types.Int64)})
	wrapNull := mustStruct(t, types.Field{Name: "v", Type: nullInt})
	wrapNonNull := mustStruct(t, types.Field{Name: "v", Type: types.Of(types.Int64)})
	pairNull := mustStruct(t, types.Field{Name: "a", Type: types.Of(types.Int64)}, types.Field{Name: "b", Type: nullInt})
	pairNonNull := mustStruct(t, types.Field{Name: "a", Type: types.Of(types.Int64)}, types.Field{Name: "b", Type: types.Of(types.Int64)})

	// 1. Single-use projection skips cache completely.
	refSingle := Ref{Step: 0, Projection: RowSetColumns([]string{"x"})}
	r := New([]map[string]Ref{nil, {"p": refSingle}})
	src := []exec.Result{{Columns: []exec.Column{{Name: "x", Type: nullInt}}, Rows: [][]types.Value{{types.Int64Value(5)}}}}
	if _, err := r.Resolve(1, nil, map[string]Ref{"p": refSingle}, src, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, types.Of(types.Int64))})}, nil, newStmtAcct(t)); err != nil {
		t.Fatalf("single-use flat resolve = %v", err)
	}
	if r.Skips() != 1 || r.Misses() != 0 || r.CachedEntries() != 0 {
		t.Fatalf("single-use stats: skips=%d misses=%d cached=%d, want 1/0/0", r.Skips(), r.Misses(), r.CachedEntries())
	}

	// 2. FlatArray vs Wrapped1 stay separate in cache; legal Wrapped1 with NULL
	// followed by FlatArray misses cache and fails with TYPE_MISMATCH.
	refX := Ref{Step: 0, Projection: RowSetColumns([]string{"x"})}
	r2 := New([]map[string]Ref{nil, {"p": refX}, {"p": refX}})
	srcNull := []exec.Result{{Columns: []exec.Column{{Name: "x", Type: nullInt}}, Rows: [][]types.Value{{types.Null()}}}}
	if _, err := r2.Resolve(1, nil, map[string]Ref{"p": refX}, srcNull, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, wrapNull)})}, nil, newStmtAcct(t)); err != nil {
		t.Fatalf("wrapped1 with NULL = %v", err)
	}
	if r2.CachedEntries() != 1 || r2.Misses() != 1 {
		t.Fatalf("after step 1 stats: cached=%d misses=%d, want 1/1", r2.CachedEntries(), r2.Misses())
	}
	_, err := r2.Resolve(2, nil, map[string]Ref{"p": refX}, srcNull, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, types.Of(types.Int64)), Pos: 9, RowIndexed: true})}, nil, newStmtAcct(t))
	de := wantErrReason(t, "flat array after wrapped1 with NULL", err, reasons.TypeMismatch)
	if ri, ok := de.Value(reasons.MetadataRowIndex); !ok || ri != "0" {
		t.Errorf("rowIndex = (%q, %v), want 0", ri, ok)
	}
	if r2.Hits() != 0 {
		t.Errorf("FlatArray hit Wrapped1 cache entry: hits=%d", r2.Hits())
	}

	// 3. Flat Struct match beats 1-field Struct wrap.
	srcStruct := []exec.Result{{Columns: []exec.Column{{Name: "s", Type: sStruct}}, Rows: [][]types.Value{{types.StructValue([]types.Value{types.Int64Value(3)})}}}}
	merged, err := New(nil).Resolve(1, nil, map[string]Ref{"p": {Step: 0, Projection: RowSetColumns([]string{"s"})}}, srcStruct, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, sStruct)})}, nil, newStmtAcct(t))
	if err != nil {
		t.Fatalf("flat struct match = %v", err)
	}
	if elem := merged["p"].Value.Elems()[0]; elem.Kind() != types.Struct || len(elem.Fields()) != 1 || elem.Fields()[0].Kind() != types.Int64 {
		t.Fatalf("flat struct was unexpectedly wrapped: %+v", elem)
	}

	// 4. Legal then illegal cache-hit validation (Wrapped1 and StructArray) + release on last consumer.
	refPair := Ref{Step: 0, Projection: RowSetColumns([]string{"a", "b"})}
	r3 := New([]map[string]Ref{nil, {"p": refPair}, {"p": refPair}})
	srcPair := []exec.Result{{
		Columns: []exec.Column{{Name: "a", Type: types.Of(types.Int64)}, {Name: "b", Type: nullInt}},
		Rows:    [][]types.Value{{types.Int64Value(1), types.Int64Value(2)}},
	}}
	if _, err := r3.Resolve(1, nil, map[string]Ref{"p": refPair}, srcPair, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, pairNull)})}, nil, newStmtAcct(t)); err != nil {
		t.Fatalf("step 1 legal pairNull = %v", err)
	}
	_, err = r3.Resolve(2, nil, map[string]Ref{"p": refPair}, srcPair, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, pairNonNull), Pos: 7})}, nil, newStmtAcct(t))
	_ = wantErrReason(t, "step 2 illegal pairNonNull on cache hit", err, reasons.TypeMismatch)

	r4 := New([]map[string]Ref{nil, {"p": refX}, {"p": refX}})
	if _, err := r4.Resolve(1, nil, map[string]Ref{"p": refX}, src, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, wrapNull)})}, nil, newStmtAcct(t)); err != nil {
		t.Fatalf("step 1 legal wrapNull = %v", err)
	}
	_, err = r4.Resolve(2, nil, map[string]Ref{"p": refX}, src, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, wrapNonNull), Pos: 7})}, nil, newStmtAcct(t))
	_ = wantErrReason(t, "step 2 illegal wrapNonNull on cache hit", err, reasons.TypeMismatch)

	// 5. Multi-use cache hit charges statement_memory and releases after last consumer.
	bigStr := strings.Repeat("z", 1024)
	srcBig := []exec.Result{{
		Columns: []exec.Column{{Name: "s", Type: types.Of(types.String)}},
		Rows:    [][]types.Value{{types.StringValue(bigStr)}},
	}}
	refBig := Ref{Step: 0, Projection: RowSetColumns([]string{"s"})}
	r5 := New([]map[string]Ref{nil, {"p": refBig}, {"p": refBig}})
	tblStr := bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, types.Of(types.String))})}
	a1, a2 := newStmtAcct(t), newStmtAcct(t)
	if _, err := r5.Resolve(1, nil, map[string]Ref{"p": refBig}, srcBig, tblStr, nil, a1); err != nil {
		t.Fatalf("step 1 big = %v", err)
	}
	if a1.Memory() == 0 || r5.CachedEntries() != 1 {
		t.Fatalf("after step 1: mem=%d cached=%d", a1.Memory(), r5.CachedEntries())
	}
	if _, err := r5.Resolve(2, nil, map[string]Ref{"p": refBig}, srcBig, tblStr, nil, a2); err != nil {
		t.Fatalf("step 2 big cache hit = %v", err)
	}
	if a2.Memory() != a1.Memory() || r5.Hits() != 1 || r5.Releases() != 1 || r5.CachedEntries() != 0 {
		t.Fatalf("after step 2: mem=%d want %d, hits=%d releases=%d cached=%d", a2.Memory(), a1.Memory(), r5.Hits(), r5.Releases(), r5.CachedEntries())
	}

	// 6. Over-limit memory check fails BEFORE allocating slice and charges nothing.
	aFull := newStmtAcct(t)
	if err := aFull.Hold(account.MemoryMax - 10); err != nil {
		t.Fatal(err)
	}
	_, err = New(nil).Resolve(1, nil, map[string]Ref{"p": refBig}, srcBig, tblStr, nil, aFull)
	de = wantErrReason(t, "statement_memory exceeded", err, reasons.SizeLimitExceeded)
	if lim, _ := de.Value(reasons.MetadataLimit); lim != "statement_memory" {
		t.Errorf("limit = %q, want statement_memory", lim)
	}
	if aFull.Memory() != account.MemoryMax-10 {
		t.Errorf("failed hold changed memory to %d", aFull.Memory())
	}
}
