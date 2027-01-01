package sqlmodel

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/history"
)

func tsVal(t time.Time) Value {
	return history.TimestampValue(t.Unix(), int32(t.Nanosecond()))
}

func mustNullable(t *testing.T, inner types.Type) types.Type {
	t.Helper()
	got, err := types.NullableOf(inner)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func mustArray(t *testing.T, elem types.Type) types.Type {
	t.Helper()
	got, err := types.ArrayOf(elem)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func mustInterval(t *testing.T, s string) Value {
	t.Helper()
	iv, err := timeval.ParseInterval(s)
	if err != nil {
		t.Fatal(err)
	}
	return IntervalValue(iv)
}

func mustPut(t *testing.T, s *State, id catalog.ObjectID, row []Value) {
	t.Helper()
	if err := s.Put(id, row); err != nil {
		t.Fatal(err)
	}
}

func TestTTLMultiHopLinksPrecedenceGeneratedDeltas(t *testing.T) {
	const (
		idPlans      ids.ObjectID = 1
		idWorkspaces ids.ObjectID = 2
		idUsage      ids.ObjectID = 3
	)
	wsTenantType := ids.TenantTypeID(TenantType)
	wsType := types.NominalOf(
		types.NominalTarget{ID: ids.ObjectID(TenantType), Schema: catalog.PublicName, Name: TenantTypeName, IsTenant: true},
		types.Of(types.String),
	)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	// SHARED plans table.
	plans := &catalog.Table{
		ID: idPlans, Shared: true, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns: []catalog.Column{
			{ID: 1, Name: "code", Type: types.Of(types.String)},
			{ID: 2, Name: "keep_for", Type: mustNullable(t, types.Of(types.Interval))},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk_plans", Columns: []catalog.ColumnID{1}},
	}
	// Tenant workspaces table with default non-enforced LINK to SHARED plans.
	workspaces := &catalog.Table{
		ID: idWorkspaces, KeyVersion: catalog.KeyVersion1, MaxColumnID: 4, MaxConstraintID: 1, MaxLinkID: 1,
		TenantColumn: 1, TenantType: wsTenantType,
		Columns: []catalog.Column{
			{ID: 1, Name: "workspace_id", Type: wsType},
			{ID: 2, Name: "plan_code", Type: types.Of(types.String)},
			{ID: 3, Name: "override_on", Type: types.Of(types.Bool)},
			{ID: 4, Name: "custom_keep", Type: mustNullable(t, types.Of(types.Interval))},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk_ws", Columns: []catalog.ColumnID{1}},
		Links: []catalog.Link{
			{ID: 1, Name: "plan", Columns: []catalog.ColumnID{2}, TargetTable: idPlans, TargetSchema: "public", TargetName: "plans", Enforced: false},
		},
	}
	// usage table with ENFORCED link to workspaces (2-hop to SHARED plans),
	// row TTL, scalar index, array index, and UNIQUE.
	usage := &catalog.Table{
		ID: idUsage, KeyVersion: catalog.KeyVersion1, MaxColumnID: 7, MaxConstraintID: 2, MaxIndexID: 2, MaxLinkID: 1,
		TenantColumn: 1, TenantType: wsTenantType,
		Columns: []catalog.Column{
			{ID: 1, Name: "workspace_id", Type: wsType},
			{ID: 2, Name: "charge_id", Type: types.Of(types.Int64)},
			{ID: 3, Name: "received_at", Type: types.Of(types.Timestamp)},
			{ID: 4, Name: "secret", Type: mustNullable(t, types.Of(types.String))},
			{
				ID: 5, Name: "secret_len", Type: mustNullable(t, types.Of(types.Int64)),
				Generated: &catalog.Expression{SQL: "byte_length(secret)"},
			},
			{ID: 6, Name: "tag", Type: mustNullable(t, types.Of(types.String))},
			{ID: 7, Name: "labels", Type: mustArray(t, types.Of(types.String))},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk_usage", Columns: []catalog.ColumnID{2}},
		Indexes: []catalog.Index{
			{ID: 1, Column: 4, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StagePublic},
			{ID: 2, Column: 7, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StagePublic},
		},
		Uniques: []catalog.Unique{
			{ID: 2, Name: "uq_secret", Columns: []catalog.ColumnID{4}, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StagePublic},
		},
		Links: []catalog.Link{
			{ID: 1, Name: "ws", Columns: []catalog.ColumnID{1}, TargetTable: idWorkspaces, TargetSchema: "public", TargetName: "workspaces", Enforced: true},
		},
		RowTTL: opt.Some(catalog.TableTTLSpec{
			Expr: catalog.Expression{SQL: "received_at + CASE WHEN ws.override_on THEN ws.custom_keep ELSE ws.plan.keep_for END"},
		}),
	}

	cat := NewCatalog(DefaultTenantLayout())
	for name, tbl := range map[string]*catalog.Table{"plans": plans, "workspaces": workspaces, "usage": usage} {
		if err := cat.PutTable(name, tbl); err != nil {
			t.Fatal(err)
		}
	}
	st := NewState(cat)
	mustPut(t, st, idPlans, []Value{history.StringValue("short"), mustInterval(t, "2h")})
	mustPut(t, st, idPlans, []Value{history.StringValue("nullplan"), history.NullValue()})
	mustPut(t, st, idWorkspaces, []Value{history.StringValue("ws1"), history.StringValue("short"), history.BoolValue(false), history.NullValue()})
	mustPut(t, st, idWorkspaces, []Value{history.StringValue("ws_missing_plan"), history.StringValue("deleted"), history.BoolValue(false), history.NullValue()})
	mustPut(t, st, idWorkspaces, []Value{history.StringValue("ws_null_plan"), history.StringValue("nullplan"), history.BoolValue(false), history.NullValue()})
	mustPut(t, st, idWorkspaces, []Value{history.StringValue("ws_overflow"), history.StringValue("short"), history.BoolValue(true), mustInterval(t, "3650000d")})

	bt, err := BindTTL(cat, idUsage)
	if err != nil {
		t.Fatalf("BindTTL: %v", err)
	}

	// 1. Row expired (multi-hop ws -> SHARED plan = 2h).
	rowExpire := []Value{
		history.StringValue("ws1"), history.Int64Value(1), tsVal(base),
		history.StringValue("abc"), history.Int64Value(3), history.StringValue("emit"),
		history.ArrayValue(history.StringValue("a"), history.StringValue("a"), history.StringValue("b")),
	}
	res, err := bt.EvalRow(st, rowExpire, base.Add(2*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	del, ok := res.(TTLDelete)
	if !ok {
		t.Fatalf("row expire result = %T (%+v), want TTLDelete", res, res)
	}
	if len(del.IndexDeltas) != 2 || len(del.IndexDeltas[1].Removed) != 2 {
		t.Fatalf("delete IndexDeltas = %+v, want scalar + distinct 2-elem array removal", del.IndexDeltas)
	}
	if len(del.UniqueDeltas) != 1 || len(del.UniqueDeltas[0].Removed) != 1 {
		t.Fatalf("delete UniqueDeltas = %+v, want 1 unique removal", del.UniqueDeltas)
	}

	// 2. Row expired with empty array skips the array index delta.
	rowNoEmit := []Value{
		history.StringValue("ws1"), history.Int64Value(2), tsVal(base),
		history.StringValue("xyz"), history.Int64Value(3), history.StringValue("skip"),
		history.ArrayValue(),
	}
	res, err = bt.EvalRow(st, rowNoEmit, base.Add(2*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if d, ok := res.(TTLDelete); !ok || len(d.IndexDeltas) != 1 {
		t.Fatalf("row expire empty array = %T (%+v), want TTLDelete with 1 index delta (empty array skipped)", res, res)
	}

	// 3. Before deadline (2h - 1us): row is unchanged.
	rowBefore := []Value{
		history.StringValue("ws1"), history.Int64Value(3), tsVal(base),
		history.StringValue("mask"), history.Int64Value(4), history.StringValue("emit"),
		history.ArrayValue(history.StringValue("z")),
	}
	res, err = bt.EvalRow(st, rowBefore, base.Add(2*time.Hour-time.Microsecond))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res.(TTLNoChange); !ok {
		t.Fatalf("before deadline result = %T (%+v), want TTLNoChange", res, res)
	}

	// 4. Missing non-enforced link target & NULL deadline -> never expires row!
	for _, wsID := range []string{"ws_missing_plan", "ws_null_plan"} {
		row := []Value{
			history.StringValue(wsID), history.Int64Value(4), tsVal(base),
			history.NullValue(), history.NullValue(), history.NullValue(), history.ArrayValue(),
		}
		res, err = bt.EvalRow(st, row, base.Add(24*365*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := res.(TTLNoChange); !ok {
			t.Fatalf("%s = %T (%+v), want TTLNoChange (never expires)", wsID, res, res)
		}
	}

	// 5. Evaluation error (TIMESTAMP + huge INTERVAL overflow) -> TTLSkip with typed reason!
	rowOverflow := []Value{
		history.StringValue("ws_overflow"), history.Int64Value(5), tsVal(base),
		history.StringValue("keep"), history.Int64Value(4), history.NullValue(), history.ArrayValue(),
	}
	res, err = bt.EvalRow(st, rowOverflow, base.Add(24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	skip, ok := res.(TTLSkip)
	if !ok || skip.Fails&FailRange == 0 {
		t.Fatalf("overflow = %T (%+v), want TTLSkip FailRange", res, res)
	}
	if sr, serr := skip.SkipReason(); serr != nil || sr != TTLSkipValueOutOfRange {
		t.Fatalf("overflow SkipReason = (%q, %v), want %q", sr, serr, TTLSkipValueOutOfRange)
	}

	// 6. Missing ENFORCED link target returns an error instead of TTLSkip.
	rowMissingEnforced := []Value{
		history.StringValue("ws_nonexistent"), history.Int64Value(6), tsVal(base),
		history.StringValue("keep"), history.Int64Value(4), history.NullValue(), history.ArrayValue(),
	}
	if res, err = bt.EvalRow(st, rowMissingEnforced, base.Add(24*time.Hour)); err == nil {
		t.Fatalf("missing enforced link = %T (%+v), want error", res, res)
	}

	// 7. Exact microsecond boundary: leaderTime with sub-microsecond nanos does not expire next microsecond.
	subMicroRow := []Value{
		history.StringValue("ws1"), history.Int64Value(7), tsVal(base.Add(time.Microsecond)),
		history.NullValue(), history.NullValue(), history.NullValue(), history.ArrayValue(),
	}
	res, err = bt.EvalRow(st, subMicroRow, base.Add(2*time.Hour+999*time.Nanosecond))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res.(TTLNoChange); !ok {
		t.Fatalf("sub-microsecond boundary = %T (%+v), want TTLNoChange", res, res)
	}
}

func TestTTLDependentsEitherDeleteOnlyAndBranches(t *testing.T) {
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	const tblID ids.ObjectID = 40
	newEnv := func(t *testing.T, editTbl func(*catalog.Table)) (*Catalog, *State) {
		t.Helper()
		tbl := &catalog.Table{
			ID: tblID, Shared: true, KeyVersion: catalog.KeyVersion1, MaxColumnID: 3, MaxConstraintID: 3, MaxIndexID: 2, MaxLinkID: 2,
			Columns: []catalog.Column{
				{ID: 1, Name: "id", Type: types.Of(types.Int64)},
				{ID: 2, Name: "at", Type: types.Of(types.Timestamp)},
				{ID: 3, Name: "tok", Type: mustNullable(t, types.Of(types.String))},
			},
			PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
		}
		if editTbl != nil {
			editTbl(tbl)
		}
		cat := NewCatalog(DefaultTenantLayout())
		if err := cat.PutTable("t", tbl); err != nil {
			t.Fatal(err)
		}
		return cat, NewState(cat)
	}
	stdRow := func() []Value {
		return []Value{history.Int64Value(1), tsVal(base), history.StringValue("x")}
	}
	rowTTLExpired := func(tbl *catalog.Table) {
		tbl.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: "at"}})
	}
	requireSkip := func(t *testing.T, res TTLRowResult, want TTLSkipReason) TTLSkip {
		t.Helper()
		s, ok := res.(TTLSkip)
		if !ok {
			t.Fatalf("result = %T (%+v), want TTLSkip %q", res, res, want)
		}
		got, err := s.SkipReason()
		if err != nil || got != want {
			t.Fatalf("SkipReason = (%q, %v), want %q (fails=%s)", got, err, want, s.Fails)
		}
		return s
	}

	t.Run("either_outcome_preserves_may_fail", func(t *testing.T) {
		cat, st := newEnv(t, func(tbl *catalog.Table) {
			tbl.RowTTL = opt.Some(catalog.TableTTLSpec{
				Expr: catalog.Expression{SQL: "CASE WHEN id IN (1, 1 / (id - 1)) THEN at ELSE NULL END"},
			})
		})
		mustPut(t, st, tblID, stdRow())
		res, err := EvalTTLRow(cat, st, tblID, stdRow(), base.Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		d, ok := res.(TTLDelete)
		if !ok || d.MayFail&FailZero == 0 {
			t.Fatalf("either delete = %T (%+v), want TTLDelete with MayFail FailZero", res, res)
		}
		// Future deadline with possible division_by_zero keeps MayFail on TTLNoChange.
		res, err = EvalTTLRow(cat, st, tblID, stdRow(), base.Add(-time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		nc, ok := res.(TTLNoChange)
		if !ok || nc.MayFail&FailZero == 0 {
			t.Fatalf("either no-change = %T (%+v), want TTLNoChange with MayFail FailZero", res, res)
		}
	})

	t.Run("stage_delete_only_index_and_unique", func(t *testing.T) {
		cat, st := newEnv(t, func(tbl *catalog.Table) {
			rowTTLExpired(tbl)
			tbl.Indexes = []catalog.Index{{ID: 1, Column: 3, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StageDeleteOnly}}
			tbl.Uniques = []catalog.Unique{{ID: 2, Name: "uq", Columns: []catalog.ColumnID{3}, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StageDeleteOnly}}
		})
		mustPut(t, st, tblID, stdRow())
		res, err := EvalTTLRow(cat, st, tblID, stdRow(), base.Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		d, ok := res.(TTLDelete)
		if !ok || len(d.IndexDeltas) != 1 || len(d.IndexDeltas[0].Removed) != 1 {
			t.Fatalf("delete-only TTLDelete IndexDeltas = %+v, want 1 removal", res)
		}
		if len(d.UniqueDeltas) != 1 || len(d.UniqueDeltas[0].Removed) != 1 {
			t.Fatalf("delete-only TTLDelete UniqueDeltas = %+v, want 1 removal", res)
		}
	})

	t.Run("row_ttl_skips", func(t *testing.T) {
		cases := []struct {
			name   string
			expr   string
			evalAt time.Time
			want   TTLSkipReason
		}{
			{
				name:   "row_ttl_div_zero",
				expr:   "CASE WHEN 1 / (id - 1) = 0 THEN at ELSE at END",
				evalAt: base.Add(2 * time.Hour),
				want:   TTLSkipDivisionByZero,
			},
			{
				name:   "row_ttl_not_null",
				expr:   "non_null(opt_at)",
				evalAt: base.Add(2 * time.Hour),
				want:   TTLSkipNotNullViolation,
			},
			{
				name:   "row_ttl_invalid_value",
				expr:   "CASE WHEN CAST('bad' AS INT64) = 0 THEN at ELSE at END",
				evalAt: base.Add(2 * time.Hour),
				want:   TTLSkipInvalidValue,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cat, st := newEnv(t, func(tbl *catalog.Table) {
					tbl.MaxColumnID = 4
					tbl.Columns = append(tbl.Columns, catalog.Column{ID: 4, Name: "opt_at", Type: mustNullable(t, types.Of(types.Timestamp))})
					tbl.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: tc.expr}})
				})
				row := append(stdRow(), history.NullValue())
				mustPut(t, st, tblID, row)
				res, err := EvalTTLRow(cat, st, tblID, row, tc.evalAt)
				if err != nil {
					t.Fatalf("EvalTTLRow: %v", err)
				}
				requireSkip(t, res, tc.want)
			})
		}
	})

	t.Run("skip_reason_closed_set", func(t *testing.T) {
		for _, r := range AllTTLSkipReasons() {
			if !r.Valid() {
				t.Errorf("%q should be Valid()", r)
			}
		}
		for _, removed := range []TTLSkipReason{"reference_violation", "check_violation", "unique_violation", "dependents_exist", "shared_data_size", "buffer_full"} {
			if removed.Valid() {
				t.Errorf("%q must not be in closed TTLSkipReason set", removed)
			}
		}
		for _, bad := range []Failures{0, FailReference, FailCheck, FailUnique, FailDependents, FailType, FailSize, FailRange | FailReference} {
			if got, err := (TTLSkip{Fails: bad}).SkipReason(); err == nil {
				t.Errorf("SkipReason(%s) = %q, want error", bad, got)
			}
		}
		rs, err := (TTLSkip{Fails: FailRange | FailZero}).SkipReasons()
		if err != nil || len(rs) != 2 || rs[0] != TTLSkipValueOutOfRange || rs[1] != TTLSkipDivisionByZero {
			t.Fatalf("SkipReasons(FailRange|FailZero) = (%v, %v), want [value_out_of_range division_by_zero]", rs, err)
		}
	})
}
