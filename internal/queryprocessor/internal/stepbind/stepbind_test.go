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

func TestTwoPassResolveAndValueRow(t *testing.T) {
	// Multi-key 0-row source: key "a" would hit INVALID_STATE on 0 rows, while
	// key "b" has a deferred column or static TYPE_MISMATCH. Pass 1 must reject
	// "b" before Pass 2 runs "a" or mutates cache/refcounts.
	zeroSrc := []exec.Result{{
		Columns: []exec.Column{
			{Name: "v", Type: types.Of(types.Int64)},
			{Name: "s", Type: types.Of(types.String)},
			{Name: "_seq", Type: types.Of(types.Uint64)},
		},
		Deferred: []bool{false, false, true},
	}}
	for _, tc := range []struct {
		name string
		refs map[string]Ref
		tbl  bind.ParamTable
		want reasons.Error
	}{
		{
			name: "deferred beats 0-row INVALID_STATE",
			refs: map[string]Ref{
				"a": {Step: 0, Projection: SingleColumn("v")},
				"b": {Step: 0, Projection: SingleColumn("_seq")},
			},
			tbl: bind.ParamTable{
				paramEntry("a", bind.ParamSpec{Type: types.Of(types.Int64), Pos: 1}),
				paramEntry("b", bind.ParamSpec{Type: types.Of(types.Uint64), Pos: 8}),
			},
			want: reasons.InvalidRequest,
		},
		{
			name: "static TYPE_MISMATCH beats 0-row INVALID_STATE",
			refs: map[string]Ref{
				"a": {Step: 0, Projection: SingleColumn("v")},
				"b": {Step: 0, Projection: SingleColumn("s")},
			},
			tbl: bind.ParamTable{
				paramEntry("a", bind.ParamSpec{Type: types.Of(types.Int64), Pos: 1}),
				paramEntry("b", bind.ParamSpec{Type: types.Of(types.Int64), Pos: 8}),
			},
			want: reasons.TypeMismatch,
		},
		{
			name: "static TYPE_MISMATCH leaves reusable row-set cache untouched",
			refs: map[string]Ref{
				"a": {Step: 0, Projection: RowSetColumns([]string{"v"})},
				"b": {Step: 0, Projection: SingleColumn("s")},
			},
			tbl: bind.ParamTable{
				paramEntry("a", bind.ParamSpec{Type: mustArray(t, types.Of(types.Int64)), Pos: 1}),
				paramEntry("b", bind.ParamSpec{Type: types.Of(types.Int64), Pos: 8}),
			},
			want: reasons.TypeMismatch,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := New([]map[string]Ref{nil, tc.refs, {"a": {Step: 0, Projection: RowSetColumns([]string{"v"})}}})
			_, err := r.Resolve(1, nil, tc.refs, zeroSrc, tc.tbl, nil, newStmtAcct(t))
			_ = wantErrReason(t, tc.name, err, tc.want)
			if r.CachedEntries() != 0 || r.Misses() != 0 || r.Skips() != 0 || r.Hits() != 0 {
				t.Errorf("Pass 1 failure mutated resolver stats: cached=%d misses=%d skips=%d hits=%d", r.CachedEntries(), r.Misses(), r.Skips(), r.Hits())
			}
		})
	}

	// Multi-row VALUES attaches rowIndex = ValueRow - 1 on TYPE_MISMATCH, while
	// RowIndexed preserves the element index.
	nullInt := mustNullable(t, types.Of(types.Int64))
	pairInt := mustStruct(t, types.Field{Name: "a", Type: types.Of(types.Int64)}, types.Field{Name: "b", Type: types.Of(types.Int64)})
	srcInt := []exec.Result{{Columns: []exec.Column{{Name: "id", Type: types.Of(types.Int64)}}, Rows: [][]types.Value{{types.Int64Value(1)}}}}
	srcNull := []exec.Result{{Columns: []exec.Column{{Name: "id", Type: nullInt}}, Rows: [][]types.Value{{types.Int64Value(1)}, {types.Null()}}}}
	for _, tc := range []struct {
		name    string
		ref     Ref
		src     []exec.Result
		spec    bind.ParamSpec
		wantRow string
	}{
		{"single column VALUES row 2", Ref{Step: 0, Projection: SingleColumn("id")}, srcInt, bind.ParamSpec{Type: types.Of(types.String), Pos: 30, ValueRow: 2}, "1"},
		{"row set non-Array VALUES row 2", Ref{Step: 0, Projection: RowSetColumns([]string{"id"})}, srcInt, bind.ParamSpec{Type: types.Of(types.Int64), Pos: 30, ValueRow: 2}, "1"},
		{"row set shape mismatch VALUES row 2", Ref{Step: 0, Projection: RowSetColumns([]string{"id"})}, srcInt, bind.ParamSpec{Type: mustArray(t, pairInt), Pos: 30, ValueRow: 2}, "1"},
		{"flat array runtime NULL VALUES row 2", Ref{Step: 0, Projection: RowSetColumns([]string{"id"})}, srcNull, bind.ParamSpec{Type: mustArray(t, types.Of(types.Int64)), Pos: 30, ValueRow: 2}, "1"},
		{"flat array runtime NULL RowIndexed wins over ValueRow", Ref{Step: 0, Projection: RowSetColumns([]string{"id"})}, srcNull, bind.ParamSpec{Type: mustArray(t, types.Of(types.Int64)), Pos: 30, ValueRow: 3, RowIndexed: true}, "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(nil).Resolve(1, nil, map[string]Ref{"bad": tc.ref}, tc.src, bind.ParamTable{paramEntry("bad", tc.spec)}, nil, newStmtAcct(t))
			de := wantErrReason(t, tc.name, err, reasons.TypeMismatch)
			if off, ok := de.Value(reasons.MetadataSqlOffset); !ok || off != "30" {
				t.Errorf("sqlOffset = (%q, %v), want 30", off, ok)
			}
			if ri, ok := de.Value(reasons.MetadataRowIndex); !ok || ri != tc.wantRow {
				t.Errorf("rowIndex = (%q, %v), want %s", ri, ok, tc.wantRow)
			}
		})
	}
}

func TestJSONArrayCacheSeparationAndNominalFlatArray(t *testing.T) {
	// 1. 1-col Wrapped1 for Nullable(JSON): Array(JSON) is disallowed by the
	// type system, so 1-col JSON wraps into Struct, caches under ShapeWrapped1,
	// hits for a matching wrapper, and rejects a non-null wrapper on hit.
	nullJSON := mustNullable(t, types.Of(types.JSON))
	wrapNullJSON := mustStruct(t, types.Field{Name: "j", Type: nullJSON})
	wrapJSON := mustStruct(t, types.Field{Name: "j", Type: types.Of(types.JSON)})
	refJ := Ref{Step: 0, Projection: RowSetColumns([]string{"j"})}
	rJSON := New([]map[string]Ref{nil, {"p": refJ}, {"p": refJ}, {"p": refJ}})
	srcJSON := []exec.Result{{Columns: []exec.Column{{Name: "j", Type: nullJSON}}, Rows: [][]types.Value{{types.Null()}}}}
	wrappedJSON, err := rJSON.Resolve(1, nil, map[string]Ref{"p": refJ}, srcJSON, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, wrapNullJSON)})}, nil, newStmtAcct(t))
	if err != nil {
		t.Fatalf("wrapped1 Nullable(JSON) = %v", err)
	}
	if elem := wrappedJSON["p"].Value.Elems()[0]; elem.Kind() != types.Struct || !elem.Fields()[0].IsNull() {
		t.Fatalf("wrapped1 Nullable(JSON) elem = %+v, want Struct([NULL])", elem)
	}
	_, err = rJSON.Resolve(2, nil, map[string]Ref{"p": refJ}, srcJSON, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, wrapJSON), Pos: 4})}, nil, newStmtAcct(t))
	_ = wantErrReason(t, "non-null wrapped1 JSON after Nullable(JSON)", err, reasons.TypeMismatch)
	if rJSON.Hits() != 0 || rJSON.CachedEntries() != 1 {
		t.Errorf("after rejected wrapped1 JSON: hits=%d cached=%d, want 0/1", rJSON.Hits(), rJSON.CachedEntries())
	}
	if _, err := rJSON.Resolve(3, nil, map[string]Ref{"p": refJ}, srcJSON, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, wrapNullJSON)})}, nil, newStmtAcct(t)); err != nil {
		t.Fatalf("step 3 wrapped1 Nullable(JSON) cache hit = %v", err)
	}
	if rJSON.Hits() != 1 {
		t.Errorf("wrapped1 JSON hits = %d, want 1", rJSON.Hits())
	}

	// 2. 1-col Wrapped1 for Array(INT64): Array(Array(INT64)) is disallowed by
	// the type system, so 1-col Array(INT64) wraps into Struct and caches hit.
	arrInt := mustArray(t, types.Of(types.Int64))
	wrapArr := mustStruct(t, types.Field{Name: "a", Type: arrInt})
	refA := Ref{Step: 0, Projection: RowSetColumns([]string{"a"})}
	rArr := New([]map[string]Ref{nil, {"p": refA}, {"p": refA}})
	srcArr := []exec.Result{{Columns: []exec.Column{{Name: "a", Type: arrInt}}, Rows: [][]types.Value{{types.ArrayValue([]types.Value{types.Int64Value(42)})}}}}
	wrappedRes, err := rArr.Resolve(1, nil, map[string]Ref{"p": refA}, srcArr, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, wrapArr)})}, nil, newStmtAcct(t))
	if err != nil {
		t.Fatalf("wrapped1 Array = %v", err)
	}
	if elem := wrappedRes["p"].Value.Elems()[0]; elem.Kind() != types.Struct || elem.Fields()[0].Kind() != types.Array {
		t.Fatalf("wrapped1 Array elem = %+v, want Struct([Array])", elem)
	}
	if _, err := rArr.Resolve(2, nil, map[string]Ref{"p": refA}, srcArr, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, wrapArr)})}, nil, newStmtAcct(t)); err != nil {
		t.Fatalf("wrapped1 Array cache hit = %v", err)
	}
	if rArr.Hits() != 1 || rArr.Misses() != 1 || rArr.Releases() != 1 || rArr.CachedEntries() != 0 {
		t.Errorf("wrapped1 Array stats: hits=%d misses=%d releases=%d cached=%d, want 1/1/1/0", rArr.Hits(), rArr.Misses(), rArr.Releases(), rArr.CachedEntries())
	}

	// 3. 1-col Struct FlatArray vs Wrapped1 stay separate in cache.
	innerStruct := mustStruct(t, types.Field{Name: "k", Type: types.Of(types.Int64)})
	outerStruct := mustStruct(t, types.Field{Name: "inner", Type: innerStruct})
	refS := Ref{Step: 0, Projection: RowSetColumns([]string{"s"})}
	rStruct := New([]map[string]Ref{nil, {"p": refS}, {"p": refS}})
	srcS := []exec.Result{{Columns: []exec.Column{{Name: "s", Type: innerStruct}}, Rows: [][]types.Value{{types.StructValue([]types.Value{types.Int64Value(9)})}}}}
	flatS, err := rStruct.Resolve(1, nil, map[string]Ref{"p": refS}, srcS, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, innerStruct)})}, nil, newStmtAcct(t))
	if err != nil {
		t.Fatalf("flat Struct = %v", err)
	}
	wrapS, err := rStruct.Resolve(2, nil, map[string]Ref{"p": refS}, srcS, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, outerStruct)})}, nil, newStmtAcct(t))
	if err != nil {
		t.Fatalf("wrapped1 Struct = %v", err)
	}
	if rStruct.Hits() != 0 || rStruct.Misses() != 1 || rStruct.Skips() != 1 {
		t.Errorf("Struct cache separation stats: hits=%d misses=%d skips=%d, want 0/1/1", rStruct.Hits(), rStruct.Misses(), rStruct.Skips())
	}
	if flatS["p"].Value.Elems()[0].Fields()[0].Kind() != types.Int64 || wrapS["p"].Value.Elems()[0].Fields()[0].Kind() != types.Struct {
		t.Errorf("Struct shapes collided: flat=%v wrapped=%v", flatS["p"].Value.Elems()[0].Fields()[0].Kind(), wrapS["p"].Value.Elems()[0].Fields()[0].Kind())
	}

	// 4. Legal FlatArray cached, followed by illegal nominal FlatArray rejected
	// without cache hit or mutation, then a second legal FlatArray hits cache.
	accID := types.NominalOf(types.NominalTarget{ID: 7, Schema: "public", Name: "acc_id"}, types.Of(types.Int64))
	refX := Ref{Step: 0, Projection: RowSetColumns([]string{"x"})}
	rNom := New([]map[string]Ref{nil, {"p": refX}, {"p": refX}, {"p": refX}})
	srcX := []exec.Result{{Columns: []exec.Column{{Name: "x", Type: types.Of(types.Int64)}}, Rows: [][]types.Value{{types.Int64Value(7)}}}}
	if _, err := rNom.Resolve(1, nil, map[string]Ref{"p": refX}, srcX, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: arrInt})}, nil, newStmtAcct(t)); err != nil {
		t.Fatalf("step 1 legal FlatArray = %v", err)
	}
	_, err = rNom.Resolve(2, nil, map[string]Ref{"p": refX}, srcX, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: mustArray(t, accID), Pos: 6})}, nil, newStmtAcct(t))
	_ = wantErrReason(t, "step 2 nominal FlatArray mismatch", err, reasons.TypeMismatch)
	if rNom.Hits() != 0 || rNom.CachedEntries() != 1 {
		t.Errorf("after nominal rejection: hits=%d cached=%d, want 0/1", rNom.Hits(), rNom.CachedEntries())
	}
	if _, err := rNom.Resolve(3, nil, map[string]Ref{"p": refX}, srcX, bind.ParamTable{paramEntry("p", bind.ParamSpec{Type: arrInt})}, nil, newStmtAcct(t)); err != nil {
		t.Fatalf("step 3 legal FlatArray cache hit = %v", err)
	}
	if rNom.Hits() != 1 {
		t.Errorf("step 3 hits = %d, want 1", rNom.Hits())
	}
}
