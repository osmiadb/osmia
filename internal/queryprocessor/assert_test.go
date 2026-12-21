package queryprocessor

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TestAnAssertionChecksTheCountsOfItsStatement checks each condition on both
// matched_count and changed_count, axis applicability including INSERT vs
// INSERT ... ON CONFLICT DO UPDATE, ASSERTION_FAILED metadata, and EL-1
// non-leakage of resolved target integers.
func TestAnAssertionChecksTheCountsOfItsStatement(t *testing.T) {
	mustParse := func(sql string) syntax.Statement {
		t.Helper()
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		return p.Statement
	}
	updateStmt := mustParse("UPDATE t SET name = 'a'")
	selectStmt := mustParse("SELECT * FROM t")
	insertStmt := mustParse("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)")
	doNothingStmt := mustParse("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL) ON CONFLICT (id) DO NOTHING")
	upsertStmt := mustParse("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL) ON CONFLICT (id) DO UPDATE SET name = excluded.name")
	createStmt := mustParse(createT)
	emitStmt := mustParse("EMIT INTO s (a) VALUES (1)")
	dlqInsertStmt := mustParse("INSERT INTO dead_letters(c) (a, _deliver_count) VALUES (1, 1)")

	eq := func(n uint64) opt.Val[CountBound] {
		return opt.Some(CountBound{Op: BoundEq, Target: FixedCount(n)})
	}
	minB := func(n uint64) opt.Val[CountBound] {
		return opt.Some(CountBound{Op: BoundMin, Target: FixedCount(n)})
	}
	maxB := func(n uint64) opt.Val[CountBound] {
		return opt.Some(CountBound{Op: BoundMax, Target: FixedCount(n)})
	}
	mc := func(m, c uint64) exec.Result {
		return exec.Result{MatchedCount: opt.Some(m), ChangedCount: opt.Some(c)}
	}
	onlyM := func(m uint64) exec.Result { return exec.Result{MatchedCount: opt.Some(m)} }
	onlyC := func(c uint64) exec.Result { return exec.Result{ChangedCount: opt.Some(c)} }

	for _, c := range []struct {
		name        string
		a           Assertion
		stmt        syntax.Statement
		res         exec.Result
		want        reasons.Error
		wantMatched string
		hasMatched  bool
		wantChanged string
		hasChanged  bool
		wantInErr   string
		rejectInErr string
	}{
		{"empty on create", Assertion{}, createStmt, exec.Result{}, reasons.Error{}, "", false, "", false, "", ""},
		{"empty on update", Assertion{}, updateStmt, mc(3, 1), reasons.Error{}, "", false, "", false, "", ""},
		{"matched eq fail", Assertion{Matched: eq(2)}, updateStmt, mc(1, 0), reasons.AssertionFailed, "1", true, "0", true, "", ""},
		{"matched eq ok", Assertion{Matched: eq(2)}, updateStmt, mc(2, 0), reasons.Error{}, "", false, "", false, "", ""},
		{"matched min fail", Assertion{Matched: minB(2)}, updateStmt, mc(1, 1), reasons.AssertionFailed, "1", true, "1", true, "", ""},
		{"matched max fail", Assertion{Matched: maxB(2)}, updateStmt, mc(3, 2), reasons.AssertionFailed, "3", true, "2", true, "", ""},
		{"changed eq fail", Assertion{Changed: eq(1)}, updateStmt, mc(2, 0), reasons.AssertionFailed, "2", true, "0", true, "", ""},
		{"both ok", Assertion{Matched: eq(2), Changed: minB(1)}, updateStmt, mc(2, 1), reasons.Error{}, "", false, "", false, "", ""},
		{"both fail reports matched first", Assertion{Matched: eq(2), Changed: eq(2)}, updateStmt, mc(1, 0), reasons.AssertionFailed, "1", true, "0", true, "matched_count", "changed_count"},
		{"matched fails on select omits changedCount", Assertion{Matched: eq(2)}, selectStmt, onlyM(1), reasons.AssertionFailed, "1", true, "", false, "", ""},
		{"changed rejected on select", Assertion{Changed: eq(0)}, selectStmt, onlyM(0), reasons.InvalidRequest, "", false, "", false, "", ""},
		{"matched rejected on plain insert", Assertion{Matched: eq(0)}, insertStmt, onlyC(1), reasons.InvalidRequest, "", false, "", false, "", ""},
		{"changed checked on plain insert omits matchedCount", Assertion{Changed: eq(2)}, insertStmt, onlyC(1), reasons.AssertionFailed, "", false, "1", true, "", ""},
		{"matched rejected on do nothing", Assertion{Matched: eq(0)}, doNothingStmt, onlyC(0), reasons.InvalidRequest, "", false, "", false, "", ""},
		{"matched allowed on do update", Assertion{Matched: eq(1), Changed: eq(0)}, upsertStmt, mc(1, 0), reasons.Error{}, "", false, "", false, "", ""},
		{"do update allows changed greater than matched", Assertion{Matched: eq(0), Changed: eq(1)}, upsertStmt, mc(0, 1), reasons.Error{}, "", false, "", false, "", ""},
		{"matched rejected on emit", Assertion{Matched: eq(0)}, emitStmt, onlyC(1), reasons.InvalidRequest, "", false, "", false, "", ""},
		{"matched rejected on dlq insert", Assertion{Matched: eq(0)}, dlqInsertStmt, onlyC(1), reasons.InvalidRequest, "", false, "", false, "", ""},
		{"matched rejected on create", Assertion{Matched: eq(0)}, createStmt, exec.Result{}, reasons.InvalidRequest, "", false, "", false, "", ""},
		{"changed rejected on create", Assertion{Changed: maxB(0)}, createStmt, exec.Result{}, reasons.InvalidRequest, "", false, "", false, "", ""},
		{"invalid axis wins over failed bound", Assertion{Matched: eq(9), Changed: eq(0)}, selectStmt, onlyM(1), reasons.InvalidRequest, "", false, "", false, "", ""},
		{"target integer not leaked in error message", Assertion{Matched: eq(987654321)}, selectStmt, onlyM(1), reasons.AssertionFailed, "1", true, "", false, "", "987654321"},
	} {
		t.Run(c.name, func(t *testing.T) {
			resolved, ready, err := c.a.resolve(c.stmt, nil, nil)
			if err == nil && !ready {
				t.Fatalf("resolve returned ready=false for fixed bounds %+v", c.a)
			}
			if err == nil {
				err = resolved.check(c.res)
			}
			if c.want == (reasons.Error{}) {
				if err != nil {
					t.Errorf("%+v = %v, want nil", c.a, err)
				}
				return
			}
			wantReason(t, "check", err, c.want)
			if c.want == reasons.AssertionFailed {
				de, ok := errors.AsType[*dberr.Error](err)
				md := errMetadata(t, de, ok)
				if got, ok := md["matchedCount"]; ok != c.hasMatched || got != c.wantMatched {
					t.Errorf("matchedCount = (%q, %v), want (%q, %v)", got, ok, c.wantMatched, c.hasMatched)
				}
				if got, ok := md["changedCount"]; ok != c.hasChanged || got != c.wantChanged {
					t.Errorf("changedCount = (%q, %v), want (%q, %v)", got, ok, c.wantChanged, c.hasChanged)
				}
				if c.wantInErr != "" && !strings.Contains(err.Error(), c.wantInErr) {
					t.Errorf("error = %q, want substring %q", err.Error(), c.wantInErr)
				}
				if c.rejectInErr != "" && strings.Contains(err.Error(), c.rejectInErr) {
					t.Errorf("error = %q, must not contain %q", err.Error(), c.rejectInErr)
				}
			}
		})
	}
}

// TestCrossAxisContradiction checks all nine EQ/MIN/MAX combinations for
// constant vs dynamic targets across statements where changed_count <=
// matched_count holds, and confirms INSERT ... ON CONFLICT DO UPDATE is exempt.
func TestCrossAxisContradiction(t *testing.T) {
	mustParse := func(sql string) syntax.Statement {
		t.Helper()
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		return p.Statement
	}
	constrained := []struct {
		name string
		stmt syntax.Statement
	}{
		{"UPDATE", mustParse("UPDATE t SET name = 'a'")},
		{"DELETE", mustParse("DELETE FROM t")},
		{"CANCEL", mustParse("CANCEL ON s NAMED 'r'")},
		{"REDRIVE", mustParse("REDRIVE FROM dead_letters(c) LIMIT 1")},
		{"DELETE_DLQ", mustParse("DELETE FROM dead_letters(c) LIMIT 1")},
	}
	upsertStmt := mustParse("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL) ON CONFLICT (id) DO UPDATE SET name = excluded.name")

	intTable := bind.ParamTable{
		{Name: "m", Ident: dberr.IdentOf(mustParseParam("m")), ParamSpec: bind.ParamSpec{Type: types.Of(types.Int64), Pos: 0}},
		{Name: "c", Ident: dberr.IdentOf(mustParseParam("c")), ParamSpec: bind.ParamSpec{Type: types.Of(types.Int64), Pos: 0}},
	}
	arrTable := bind.ParamTable{
		{Name: "m", Ident: dberr.IdentOf(mustParseParam("m")), ParamSpec: bind.ParamSpec{Type: types.Of(types.Int64), Pos: 0}},
		{Name: "ids", Ident: dberr.IdentOf(mustParseParam("ids")), ParamSpec: bind.ParamSpec{Type: mustArrayType(t, types.Of(types.Int64)), Pos: 0}},
	}
	dynParams := ParamMap{
		"m":   ParamSlot{State: ParamValue, Value: types.Int64Value(1)},
		"c":   ParamSlot{State: ParamValue, Value: types.Int64Value(2)},
		"ids": ParamSlot{State: ParamValue, Value: types.ArrayValue([]types.Value{types.Int64Value(10), types.Int64Value(20)})},
	}

	combos := []struct {
		opM        BoundOp
		opC        BoundOp
		impossible bool
	}{
		{BoundEq, BoundEq, true},
		{BoundEq, BoundMin, true},
		{BoundEq, BoundMax, false},
		{BoundMin, BoundEq, false},
		{BoundMin, BoundMin, false},
		{BoundMin, BoundMax, false},
		{BoundMax, BoundEq, true},
		{BoundMax, BoundMin, true},
		{BoundMax, BoundMax, false},
	}

	for _, st := range constrained {
		for _, cb := range combos {
			for _, mode := range []struct {
				name    string
				matched BoundTarget
				changed BoundTarget
				table   bind.ParamTable
				params  ParamMap
				wantErr reasons.Error
			}{
				{"fixed_fixed", FixedCount(1), FixedCount(2), nil, nil, reasons.InvalidRequest},
				{"fixed_param", FixedCount(1), ParamCount("c"), intTable, dynParams, reasons.InvalidValue},
				{"param_fixed", ParamCount("m"), FixedCount(2), intTable, dynParams, reasons.InvalidValue},
				{"param_paramlen", ParamCount("m"), ParamLenCount("ids"), arrTable, dynParams, reasons.InvalidValue},
			} {
				a := Assertion{
					Matched: opt.Some(CountBound{Op: cb.opM, Target: mode.matched}),
					Changed: opt.Some(CountBound{Op: cb.opC, Target: mode.changed}),
				}
				_, _, err := a.resolve(st.stmt, mode.table, mode.params)
				if cb.impossible {
					wantReason(t, st.name+"/"+mode.name, err, mode.wantErr)
				} else if err != nil {
					t.Errorf("%s/%s opM=%d opC=%d = %v, want nil", st.name, mode.name, cb.opM, cb.opC, err)
				}
			}
		}
	}

	upsertAssert := Assertion{
		Matched: opt.Some(CountBound{Op: BoundEq, Target: FixedCount(0)}),
		Changed: opt.Some(CountBound{Op: BoundEq, Target: FixedCount(1)}),
	}
	if _, _, err := upsertAssert.resolve(upsertStmt, nil, nil); err != nil {
		t.Errorf("upsert matched_eq=0 changed_eq=1 = %v, want nil", err)
	}
	dynUpsert := Assertion{
		Matched: opt.Some(CountBound{Op: BoundMax, Target: ParamCount("m")}),
		Changed: opt.Some(CountBound{Op: BoundMin, Target: ParamCount("c")}),
	}
	if _, _, err := dynUpsert.resolve(upsertStmt, intTable, dynParams); err != nil {
		t.Errorf("upsert dynamic matched_max=1 changed_min=2 = %v, want nil", err)
	}
	if _, _, err := (Assertion{
		Matched: opt.Some(CountBound{Op: BoundMax, Target: FixedCount(math.MaxUint64)}),
		Changed: opt.Some(CountBound{Op: BoundMin, Target: FixedCount(math.MaxUint64)}),
	}).resolve(constrained[0].stmt, nil, nil); err != nil {
		t.Errorf("UPDATE max=MaxUint64 min=MaxUint64 = %v, want nil", err)
	}
	wantReason(t, "UPDATE max=MaxUint64-1 min=MaxUint64", func() error {
		_, _, err := (Assertion{
			Matched: opt.Some(CountBound{Op: BoundMax, Target: FixedCount(math.MaxUint64 - 1)}),
			Changed: opt.Some(CountBound{Op: BoundMin, Target: FixedCount(math.MaxUint64)}),
		}).resolve(constrained[0].stmt, nil, nil)
		return err
	}(), reasons.InvalidRequest)
}

func mustParseParam(name string) *syntax.Param {
	return &syntax.Param{Name: name}
}

func mustArrayType(t *testing.T, elem types.Type) types.Type {
	t.Helper()
	at, err := types.ArrayOf(elem)
	if err != nil {
		t.Fatal(err)
	}
	return at
}

// TestDynamicCountBoundExecution exercises param and param_len resolution
// through ExecuteTx with real bound statements, verifying Map.Entries(),
// Array lengths, ParamOmitted vs ParamNull (including exact CAST and unnest),
// supplied OPTIONAL and DEFAULT switch parameters, Nominal rejection,
// uint64 boundaries, prepared.params exposure, and EL-1 non-leakage.
func TestDynamicCountBoundExecution(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l,
		step("CREATE TYPE doc_id AS INT64"),
		step("CREATE TABLE items (id INT64, tag doc_id, m Map(STRING, INT64), PRIMARY KEY (id))"),
	)
	batch(t, l,
		step("INSERT INTO items (id, tag, m) VALUES (1, 10, MAP['a' => 1, 'b' => 2]), (2, 20, MAP['c' => 3])"),
	)

	// Verify prepared.Params is populated by plancache.Cache.Prepare.
	tx := begin(t, l)
	parsed, perr := syntax.Parse("SELECT id FROM items LIMIT $n")
	if perr != nil {
		t.Fatal(perr.DBError())
	}
	pr, err := (&plancache.Cache{}).Prepare(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil, boundParamValues(ParamMap{"n": {State: ParamValue, Value: types.Int64Value(1)}}))
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if len(pr.Params) != 1 || pr.Params[0].Name != "n" {
		t.Fatalf("prepared.params = %+v, want [n]", pr.Params)
	}

	// Map param_len must resolve to Entries() (2), NOT Len() (4).
	mapVal, err := types.MapValue(
		[]types.Value{types.StringValue("a"), types.StringValue("b")},
		[]types.Value{types.Int64Value(1), types.Int64Value(2)},
	)
	if err != nil {
		t.Fatal(err)
	}
	if mapVal.Entries() != 2 || mapVal.Len() != 4 {
		t.Fatalf("precondition: map Entries=%d Len=%d", mapVal.Entries(), mapVal.Len())
	}
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items WHERE m = $m",
		Params: ParamMap{"m": {State: ParamValue, Value: mapVal}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamLenCount("m")})},
	}}, nil, nil)
	wantReason(t, "Map param_len uses Entries(2) not Len(4)", err, reasons.AssertionFailed)
	de, ok := errors.AsType[*dberr.Error](err)
	if md := errMetadata(t, de, ok); md["matchedCount"] != "1" {
		t.Errorf("matchedCount = %q, want 1", md["matchedCount"])
	}
	if _, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items WHERE m = $m OR id = 2",
		Params: ParamMap{"m": {State: ParamValue, Value: mapVal}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamLenCount("m")})},
	}}, nil, nil); err != nil {
		t.Errorf("Map param_len matching 2 rows failed: %v", err)
	}

	// Array param_len with 0 and 2 elements.
	if _, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "INSERT INTO items (id, tag, m) SELECT id, CAST(1 AS doc_id), MAP['x' => 1] FROM unnest($ids) AS u(id)",
		Params: ParamMap{"ids": {State: ParamValue, Value: types.ArrayValue(nil)}},
		Assert: Assertion{Changed: opt.Some(CountBound{Op: BoundEq, Target: ParamLenCount("ids")})},
	}}, nil, nil); err != nil {
		t.Errorf("empty Array param_len = %v, want nil", err)
	}
	if _, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "INSERT INTO items (id, tag, m) SELECT id, CAST(1 AS doc_id), MAP['x' => 1] FROM unnest($ids) AS u(id)",
		Params: ParamMap{"ids": {State: ParamValue, Value: types.ArrayValue([]types.Value{types.Int64Value(10), types.Int64Value(11)})}},
		Assert: Assertion{Changed: opt.Some(CountBound{Op: BoundEq, Target: ParamLenCount("ids")})},
	}}, nil, nil); err != nil {
		t.Errorf("2-elem Array param_len = %v, want nil", err)
	}

	// ParamOmitted on OPTIONAL and ORDER BY SWITCH ... DEFAULT -> INVALID_REQUEST.
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items WHERE OPTIONAL (id = $n)",
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("n")})},
	}}, nil, nil)
	wantReason(t, "omitted OPTIONAL param", err, reasons.InvalidRequest)

	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items ORDER BY SWITCH $s DEFAULT 'asc' WHEN 'asc' THEN id END",
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("s")})},
	}}, nil, nil)
	wantReason(t, "omitted ORDER BY SWITCH DEFAULT param", err, reasons.InvalidRequest)

	// Supplied OPTIONAL control succeeds at runtime.
	if _, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items WHERE OPTIONAL (id = $n)",
		Params: ParamMap{"n": {State: ParamValue, Value: types.Int64Value(1)}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("n")})},
	}}, nil, nil); err != nil {
		t.Errorf("supplied OPTIONAL param = %v, want nil", err)
	}

	// Supplied DEFAULT switch is NOT rejected as omissible; it hits static type check (TYPE_MISMATCH).
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items ORDER BY SWITCH $s DEFAULT 'asc' WHEN 'asc' THEN id END",
		Params: ParamMap{"s": {State: ParamValue, Value: types.StringValue("asc")}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("s")})},
	}}, nil, nil)
	wantReason(t, "supplied ORDER BY SWITCH DEFAULT hits TYPE_MISMATCH", err, reasons.TypeMismatch)

	// ParamNull on type-compatible slots (including exact CAST and unnest) -> INVALID_VALUE.
	for _, tc := range []struct {
		name    string
		sql     string
		param   string
		target  BoundTarget
		changed bool
	}{
		{"Nullable INT64", "SELECT id FROM items WHERE id = $n", "n", ParamCount("n"), false},
		{"exact CAST INT64", "SELECT id FROM items LIMIT CAST($n AS INT64)", "n", ParamCount("n"), false},
		{"unnest Array", "INSERT INTO items (id, tag, m) SELECT id, CAST(1 AS doc_id), MAP['x' => 1] FROM unnest($ids) AS u(id)", "ids", ParamLenCount("ids"), true},
		{"exact CAST Array", "SELECT id FROM items WHERE CAST($ids AS Array(INT64)) = ARRAY[1, 2]", "ids", ParamLenCount("ids"), false},
		{"exact CAST Map", "SELECT id FROM items WHERE m = CAST($m AS Map(STRING, INT64))", "m", ParamLenCount("m"), false},
	} {
		t.Run("ParamNull "+tc.name, func(t *testing.T) {
			a := Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: tc.target})}
			if tc.changed {
				a = Assertion{Changed: opt.Some(CountBound{Op: BoundEq, Target: tc.target})}
			}
			_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{{
				SQL:    tc.sql,
				Params: ParamMap{tc.param: {State: ParamNull, Value: types.Null()}},
				Assert: a,
			}}, nil, nil)
			wantReason(t, tc.name, err, reasons.InvalidValue)
		})
	}

	// Negative INT64 -> INVALID_VALUE without leaking sentinel.
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items WHERE id = $n",
		Params: ParamMap{"n": {State: ParamValue, Value: types.Int64Value(-987654321)}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("n")})},
	}}, nil, nil)
	wantReason(t, "negative INT64", err, reasons.InvalidValue)
	if strings.Contains(err.Error(), "987654321") {
		t.Errorf("negative INT64 leaked sentinel: %v", err)
	}

	// UINT64 0 and math.MaxUint64.
	if _, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items WHERE CAST(id AS UINT64) = $n",
		Params: ParamMap{"n": {State: ParamValue, Value: types.Uint64Value(0)}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("n")})},
	}}, nil, nil); err != nil {
		t.Errorf("UINT64 0 = %v, want nil", err)
	}
	if _, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items WHERE CAST(id AS UINT64) = $n",
		Params: ParamMap{"n": {State: ParamValue, Value: types.Uint64Value(math.MaxUint64)}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundMax, Target: ParamCount("n")})},
	}}, nil, nil); err != nil {
		t.Errorf("UINT64 MaxUint64 max = %v, want nil", err)
	}
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items WHERE CAST(id AS UINT64) = $n",
		Params: ParamMap{"n": {State: ParamValue, Value: types.Uint64Value(math.MaxUint64)}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("n")})},
	}}, nil, nil)
	wantReason(t, "UINT64 MaxUint64 eq fail", err, reasons.AssertionFailed)
	if strings.Contains(err.Error(), "18446744073709551615") {
		t.Errorf("MaxUint64 leaked in error message: %v", err)
	}

	// Nominal over INT64 -> TYPE_MISMATCH with sqlOffset.
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items WHERE tag = $tag",
		Params: ParamMap{"tag": {State: ParamValue, Value: types.Int64Value(10)}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("tag")})},
	}}, nil, nil)
	wantReason(t, "Nominal over INT64", err, reasons.TypeMismatch)
	de, ok = errors.AsType[*dberr.Error](err)
	if md := errMetadata(t, de, ok); md["sqlOffset"] == "" {
		t.Errorf("Nominal TYPE_MISMATCH missing sqlOffset: %v", md)
	}

	// Missing parameter name is not echoed (EL-1).
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items",
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("secret_missing_987654321")})},
	}}, nil, nil)
	wantReason(t, "missing param", err, reasons.InvalidRequest)
	if strings.Contains(err.Error(), "secret_missing_987654321") || strings.Contains(err.Error(), "987654321") {
		t.Errorf("missing param echoed raw name: %v", err)
	}

	// Sentinel parameter integer 987654321 not leaked in ASSERTION_FAILED.
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items LIMIT $n",
		Params: ParamMap{"n": {State: ParamValue, Value: types.Int64Value(987654321)}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("n")})},
	}}, nil, nil)
	wantReason(t, "sentinel ASSERTION_FAILED", err, reasons.AssertionFailed)
	if strings.Contains(err.Error(), "987654321") {
		t.Errorf("ASSERTION_FAILED leaked sentinel 987654321: %v", err)
	}

	// Invalid runtime value type on asserted INT64 slot still reports TYPE_MISMATCH via values().
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items WHERE id = $n",
		Params: ParamMap{"n": {State: ParamValue, Value: types.StringValue("wrong")}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("n")})},
	}}, nil, nil)
	wantReason(t, "wrong runtime value type on asserted slot", err, reasons.TypeMismatch)

	// INT64 0 is valid for ParamCount (distinguishes n < 0 from n <= 0).
	if _, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items WHERE id = $n",
		Params: ParamMap{"n": {State: ParamValue, Value: types.Int64Value(0)}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("n")})},
	}}, nil, nil); err != nil {
		t.Errorf("INT64 0 = %v, want nil", err)
	}

	// Empty 0-entry Map is valid for ParamLenCount and resolves to 0.
	emptyMapVal, err := types.MapValue(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if emptyMapVal.Entries() != 0 {
		t.Fatalf("precondition: emptyMap Entries=%d, want 0", emptyMapVal.Entries())
	}
	if _, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items WHERE m = $m",
		Params: ParamMap{"m": {State: ParamValue, Value: emptyMapVal}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamLenCount("m")})},
	}}, nil, nil); err != nil {
		t.Errorf("empty Map param_len matching 0 rows = %v, want nil", err)
	}
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    "SELECT id FROM items WHERE m = $m OR id = 1",
		Params: ParamMap{"m": {State: ParamValue, Value: emptyMapVal}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamLenCount("m")})},
	}}, nil, nil)
	wantReason(t, "empty Map param_len mismatch", err, reasons.AssertionFailed)
	de, ok = errors.AsType[*dberr.Error](err)
	if md := errMetadata(t, de, ok); md["matchedCount"] != "1" {
		t.Errorf("empty Map mismatch matchedCount = %q, want 1", md["matchedCount"])
	}

	// param_len on static STRING and INT64 -> TYPE_MISMATCH with exact sqlOffset.
	for _, tc := range []struct {
		name  string
		sql   string
		param string
		val   types.Value
	}{
		{"STRING", "SELECT id FROM items WHERE CAST(id AS STRING) = $s", "s", types.StringValue("1")},
		{"INT64", "SELECT id FROM items WHERE id = $n", "n", types.Int64Value(1)},
	} {
		t.Run("param_len static "+tc.name, func(t *testing.T) {
			_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{{
				SQL:    tc.sql,
				Params: ParamMap{tc.param: {State: ParamValue, Value: tc.val}},
				Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamLenCount(tc.param)})},
			}}, nil, nil)
			wantReason(t, "param_len static "+tc.name, err, reasons.TypeMismatch)
			de, ok := errors.AsType[*dberr.Error](err)
			wantOff := strconv.Itoa(strings.Index(tc.sql, "$"+tc.param))
			if md := errMetadata(t, de, ok); md["sqlOffset"] != wantOff {
				t.Errorf("param_len static %s sqlOffset = %q, want %q", tc.name, md["sqlOffset"], wantOff)
			}
		})
	}

	// param_len with mismatched runtime wire value on Array/Map defers to
	// values() and returns TYPE_MISMATCH without panicking.
	for _, tc := range []struct {
		name    string
		sql     string
		param   string
		val     types.Value
		changed bool
	}{
		{
			name:    "INT64 for Array",
			sql:     "INSERT INTO items (id, tag, m) SELECT id, CAST(1 AS doc_id), MAP['x' => 1] FROM unnest($ids) AS u(id)",
			param:   "ids",
			val:     types.Int64Value(42),
			changed: true,
		},
		{
			name:  "INT64 for Map",
			sql:   "SELECT id FROM items WHERE m = $m",
			param: "m",
			val:   types.Int64Value(42),
		},
	} {
		t.Run("param_len runtime "+tc.name, func(t *testing.T) {
			a := Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamLenCount(tc.param)})}
			if tc.changed {
				a = Assertion{Changed: opt.Some(CountBound{Op: BoundEq, Target: ParamLenCount(tc.param)})}
			}
			_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{{
				SQL:    tc.sql,
				Params: ParamMap{tc.param: {State: ParamValue, Value: tc.val}},
				Assert: a,
			}}, nil, nil)
			wantReason(t, "param_len runtime "+tc.name, err, reasons.TypeMismatch)
		})
	}

	// INSERT ... ON CONFLICT DO UPDATE with matched_eq=0, changed_eq=1 passes on fresh insert.
	if _, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL: "INSERT INTO items (id, tag, m) VALUES (99, CAST(1 AS doc_id), MAP['a' => 1]) ON CONFLICT (id) DO UPDATE SET tag = excluded.tag",
		Assert: Assertion{
			Matched: opt.Some(CountBound{Op: BoundEq, Target: FixedCount(0)}),
			Changed: opt.Some(CountBound{Op: BoundEq, Target: FixedCount(1)}),
		},
	}}, nil, nil); err != nil {
		t.Errorf("upsert fresh insert matched=0 changed=1 = %v, want nil", err)
	}
}

// TestAssertPreExecutionOrdering verifies that bind errors win over invalid
// assertions and that pre-execution assertion rejections win over
// execution-time errors.
func TestAssertPreExecutionOrdering(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l,
		step("CREATE TYPE doc_id AS INT64"),
		step("CREATE TABLE items (id INT64, tag doc_id, m Map(STRING, INT64), PRIMARY KEY (id))"),
	)
	batch(t, l,
		step("INSERT INTO items (id, tag, m) VALUES (1, 10, MAP['a' => 1])"),
	)

	// Bind error (OBJECT_NOT_FOUND) beats invalid assertions (wrong axis or missing param).
	for _, tc := range []struct {
		name   string
		assert Assertion
	}{
		{"invalid axis on missing table", Assertion{Changed: opt.Some(CountBound{Op: BoundEq, Target: FixedCount(0)})}},
		{"missing param on missing table", Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("missing")})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{{
				SQL:    "SELECT * FROM gone",
				Assert: tc.assert,
			}}, nil, nil)
			wantReason(t, tc.name, err, reasons.ObjectNotFound)
		})
	}

	// Pre-execution controls confirm execution really hits UNIQUE_VIOLATION and DIVISION_BY_ZERO.
	const dupInsert = "INSERT INTO items (id, tag, m) VALUES (1, CAST(10 AS doc_id), MAP['a' => 1])"
	const divUpdate = "UPDATE items SET tag = CAST(1 AS doc_id) WHERE 1 / (id - id) = 0"
	const paramDivUpdate = "UPDATE items SET tag = CAST(1 AS doc_id) WHERE id = $m AND 1 / (id - id) = 0"

	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    dupInsert,
		Assert: Assertion{Changed: opt.Some(CountBound{Op: BoundEq, Target: FixedCount(1)})},
	}}, nil, nil)
	wantReason(t, "duplicate insert control", err, reasons.UniqueViolation)

	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    divUpdate,
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundMin, Target: FixedCount(0)})},
	}}, nil, nil)
	wantReason(t, "div-by-zero UPDATE control", err, reasons.DivisionByZero)

	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    paramDivUpdate,
		Params: ParamMap{"m": {State: ParamValue, Value: types.Int64Value(1)}},
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundMin, Target: FixedCount(0)})},
	}}, nil, nil)
	wantReason(t, "parameterized div-by-zero UPDATE control", err, reasons.DivisionByZero)

	// Pre-execution assertion errors beat execution-time errors.
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    dupInsert,
		Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: FixedCount(0)})},
	}}, nil, nil)
	wantReason(t, "invalid Matched axis beats UNIQUE_VIOLATION", err, reasons.InvalidRequest)

	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL: divUpdate,
		Assert: Assertion{
			Matched: opt.Some(CountBound{Op: BoundMax, Target: FixedCount(1)}),
			Changed: opt.Some(CountBound{Op: BoundMin, Target: FixedCount(2)}),
		},
	}}, nil, nil)
	wantReason(t, "fixed cross-axis contradiction beats DIVISION_BY_ZERO", err, reasons.InvalidRequest)

	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{{
		SQL:    paramDivUpdate,
		Params: ParamMap{"m": {State: ParamValue, Value: types.Int64Value(1)}},
		Assert: Assertion{
			Matched: opt.Some(CountBound{Op: BoundMax, Target: ParamCount("m")}),
			Changed: opt.Some(CountBound{Op: BoundMin, Target: FixedCount(2)}),
		},
	}}, nil, nil)
	wantReason(t, "dynamic cross-axis contradiction beats DIVISION_BY_ZERO", err, reasons.InvalidValue)

	res := query(t, l, "SELECT id FROM items")
	if res.MatchedCount != opt.Some[uint64](1) || len(res.Rows) != 1 || len(res.Rows[0]) != 1 || res.Rows[0][0].AsInt64() != 1 {
		t.Errorf("items after rejected batches = %+v, want single row with id=1", res)
	}
}

// TestAFailedFitCommitsNothing runs a batch whose fit fails. The batch
// commits nothing, and ExecuteTx returns the error of fit.
func TestAFailedFitCommitsNothing(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createT))
	before := e.log.CommittedLSN()
	refused := dberr.New(reasons.SizeLimitExceeded, "the response is too large")
	var got []exec.Result
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)"), step("SELECT * FROM t")}, func(res []exec.Result) error {
		got = res
		return refused
	}, nil)

	if !errors.Is(err, refused) {
		t.Errorf("ExecuteTx = %v, want the error of fit", err)
	}
	if len(got) != 2 || got[0].ChangedCount != opt.Some[uint64](1) || got[1].MatchedCount != opt.Some[uint64](1) {
		t.Errorf("fit got the results %+v, want changed_count 1 of INSERT and matched_count 1 of SELECT", got)
	}
	if after := e.log.CommittedLSN(); after != before {
		t.Errorf("the batch committed the entries from LSN %d up to LSN %d, want none", before+1, after)
	}
	checkRows(t, "SELECT after the refused batch", query(t, l, "SELECT * FROM t"), [][]types.Value{})
}

// TestTheErrorOfAStatementHasItsIndex checks that the error of a statement
// that fails, in the parse, in the run, or in its assertion, has the index
// of the statement in its batch. An error of fit has no index.
func TestTheErrorOfAStatementHasItsIndex(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createT))
	failing := Step{SQL: "SELECT * FROM t", Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, Target: FixedCount(1)})}}
	for _, c := range []struct {
		name  string
		steps []Step
		fit   func([]exec.Result) error
		want  string
	}{
		{"a syntax error", []Step{step("SELECT * FROM t"), step("SELEC")}, nil, "1"},
		{"a missing table", []Step{step("SELECT * FROM t"), step("SELECT * FROM t"), step("SELECT * FROM missing")}, nil, "2"},
		{"a failed assertion", []Step{failing}, nil, "0"},
		{"a failed fit", []Step{step("SELECT * FROM t")}, func([]exec.Result) error {
			return dberr.New(reasons.SizeLimitExceeded, "the response is too large")
		}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := executeTx(l, t.Context(), tenant.Key{}, c.steps, c.fit, nil)
			e, ok := errors.AsType[*dberr.Error](err)
			if !ok {
				t.Fatalf("ExecuteTx = %v, want an error of the list", err)
			}
			if got := stepIndex(t, e); got != c.want {
				t.Errorf("ExecuteTx = %v with stepIndex %q, want %q", err, got, c.want)
			}
		})
	}
}

// errMetadata returns the metadata of e.
func errMetadata(t *testing.T, e *dberr.Error, ok bool) map[string]string {
	t.Helper()
	if !ok {
		t.Fatal("expected *dberr.Error")
	}
	ce := e.Wire("t")
	if len(ce.Details()) != 1 {
		t.Fatalf("the error %v has %d details, want 1", e, len(ce.Details()))
	}
	m, err := connectproto.UnmarshalErrorDetail(ce.Details()[0])
	if err != nil {
		t.Fatal(err)
	}
	return m.(*errdetails.ErrorInfo).GetMetadata()
}

// stepIndex returns the stepIndex of the metadata of e, or "" when e has
// none.
func stepIndex(t *testing.T, e *dberr.Error) string {
	t.Helper()
	return errMetadata(t, e, true)["stepIndex"]
}
