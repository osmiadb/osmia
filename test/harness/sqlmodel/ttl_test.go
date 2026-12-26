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

func TestTTLMultiHopLinksPrecedenceGeneratedDeltasAndHooks(t *testing.T) {
	const (
		idPlans      ids.ObjectID = 1
		idWorkspaces ids.ObjectID = 2
		idUsage      ids.ObjectID = 3
		idAuditQ     ids.ObjectID = 4
		idStagingQ   ids.ObjectID = 5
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
	// Queue for PUBLIC ON DELETE hook and another Queue for non-PUBLIC hook.
	auditQ := EventTable(idAuditQ, catalog.EventSchema{
		MaxColumnID: 3, TenantColumn: 1, TenantType: wsTenantType,
		Columns: []catalog.Column{
			{ID: 1, Name: "workspace_id", Type: wsType},
			{ID: 2, Name: "charge_id", Type: types.Of(types.Int64)},
			{ID: 3, Name: "note", Type: types.Of(types.String), Default: &catalog.Expression{SQL: "'expired'"}},
		},
	})
	stagingQ := EventTable(idStagingQ, catalog.EventSchema{
		MaxColumnID: 2, TenantColumn: 1, TenantType: wsTenantType,
		Columns: []catalog.Column{
			{ID: 1, Name: "workspace_id", Type: wsType},
			{ID: 2, Name: "charge_id", Type: types.Of(types.Int64)},
		},
	})
	// usage table with ENFORCED link to workspaces (2-hop to SHARED plans),
	// row TTL, column TTL, GENERATED column, scalar index, array index, UNIQUE,
	// and PUBLIC + non-PUBLIC ON DELETE hooks.
	usage := &catalog.Table{
		ID: idUsage, KeyVersion: catalog.KeyVersion1, MaxColumnID: 7, MaxConstraintID: 2, MaxIndexID: 2, MaxLinkID: 1,
		TenantColumn: 1, TenantType: wsTenantType,
		Columns: []catalog.Column{
			{ID: 1, Name: "workspace_id", Type: wsType},
			{ID: 2, Name: "charge_id", Type: types.Of(types.Int64)},
			{ID: 3, Name: "received_at", Type: types.Of(types.Timestamp)},
			{
				ID: 4, Name: "secret", Type: mustNullable(t, types.Of(types.String)),
				TTL: opt.Some(catalog.ColumnTTLSpec{
					Expr:    catalog.Expression{SQL: "received_at + INTERVAL '1 hour'"},
					SetExpr: catalog.Expression{SQL: "NULL"},
				}),
			},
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
		OnDeleteEmits: []catalog.OnDeleteEmit{
			{
				ID: 1, Name: "pub_audit", Target: catalog.QueueTarget{ID: idAuditQ},
				TargetColumnIDs: []catalog.ColumnID{2},
				Values:          []catalog.Expression{{SQL: "charge_id"}},
				Where:           opt.Some(catalog.Expression{SQL: "tag = 'emit'"}),
				Stage:           catalog.StagePublic,
			},
			{
				ID: 2, Name: "wo_staging", Target: catalog.QueueTarget{ID: idStagingQ},
				TargetColumnIDs: []catalog.ColumnID{2},
				Values:          []catalog.Expression{{SQL: "charge_id"}},
				Stage:           catalog.StageWriteOnly,
			},
		},
	}

	cat := NewCatalog(DefaultTenantLayout())
	for name, tbl := range map[string]*catalog.Table{"plans": plans, "workspaces": workspaces, "usage": usage} {
		if err := cat.PutTable(name, tbl); err != nil {
			t.Fatal(err)
		}
	}
	if err := cat.PutEvents("audit_q", auditQ); err != nil {
		t.Fatal(err)
	}
	if err := cat.PutEvents("staging_q", stagingQ); err != nil {
		t.Fatal(err)
	}
	st := NewState(cat)
	mustPut(t, st, idPlans, []Value{history.StringValue("short"), mustInterval(t, "2 hours")})
	mustPut(t, st, idPlans, []Value{history.StringValue("nullplan"), history.NullValue()})
	mustPut(t, st, idWorkspaces, []Value{history.StringValue("ws1"), history.StringValue("short"), history.BoolValue(false), history.NullValue()})
	mustPut(t, st, idWorkspaces, []Value{history.StringValue("ws_missing_plan"), history.StringValue("deleted"), history.BoolValue(false), history.NullValue()})
	mustPut(t, st, idWorkspaces, []Value{history.StringValue("ws_null_plan"), history.StringValue("nullplan"), history.BoolValue(false), history.NullValue()})
	mustPut(t, st, idWorkspaces, []Value{history.StringValue("ws_overflow"), history.StringValue("short"), history.BoolValue(true), mustInterval(t, "3650000 days")})

	bt, err := BindTTL(cat, idUsage)
	if err != nil {
		t.Fatalf("BindTTL: %v", err)
	}

	// 1. Row expired (multi-hop ws -> SHARED plan = 2h) WINS over column TTL (1h);
	// PUBLIC hook with WHERE true emits once (with target DEFAULT), non-PUBLIC hook does NOT emit.
	rowExpire := []Value{
		history.StringValue("ws1"), history.Int64Value(1), tsVal(base),
		history.StringValue("abc"), history.Int64Value(3), history.StringValue("emit"),
		history.ArrayValue(history.StringValue("a"), history.StringValue("a"), history.StringValue("b")),
	}
	res, err := bt.EvalRow(st, rowExpire, base.Add(2*time.Hour), TTLOptions{})
	if err != nil {
		t.Fatal(err)
	}
	del, ok := res.(TTLDelete)
	if !ok {
		t.Fatalf("row expire result = %T (%+v), want TTLDelete", res, res)
	}
	if len(del.Emits) != 1 || del.Emits[0].HookName != "pub_audit" || *del.Emits[0].Row[2].String != "expired" {
		t.Fatalf("Emits = %+v, want 1 pub_audit emit with default 'expired'", del.Emits)
	}
	if len(del.IndexDeltas) != 2 || len(del.IndexDeltas[1].Removed) != 2 {
		t.Fatalf("delete IndexDeltas = %+v, want scalar + distinct 2-elem array removal", del.IndexDeltas)
	}
	if len(del.UniqueDeltas) != 1 || len(del.UniqueDeltas[0].Removed) != 1 {
		t.Fatalf("delete UniqueDeltas = %+v, want 1 unique removal", del.UniqueDeltas)
	}

	// 2. Row expired with WHERE false emits 0 events.
	rowNoEmit := []Value{
		history.StringValue("ws1"), history.Int64Value(2), tsVal(base),
		history.StringValue("xyz"), history.Int64Value(3), history.StringValue("skip"),
		history.ArrayValue(),
	}
	res, err = bt.EvalRow(st, rowNoEmit, base.Add(2*time.Hour), TTLOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if d, ok := res.(TTLDelete); !ok || len(d.Emits) != 0 || len(d.IndexDeltas) != 1 {
		t.Fatalf("row expire WHERE false = %T (%+v), want TTLDelete with 0 emits and 1 index delta (empty array skipped)", res, res)
	}

	// 3. Before deadline (2h - 1us): row NOT deleted, column TTL (1h) expires,
	// GENERATED secret_len recomputed to NULL, index + unique updated, NO emits!
	rowColExpire := []Value{
		history.StringValue("ws1"), history.Int64Value(3), tsVal(base),
		history.StringValue("mask"), history.Int64Value(4), history.StringValue("emit"),
		history.ArrayValue(history.StringValue("z")),
	}
	res, err = bt.EvalRow(st, rowColExpire, base.Add(2*time.Hour-time.Microsecond), TTLOptions{})
	if err != nil {
		t.Fatal(err)
	}
	upd, ok := res.(TTLUpdate)
	if !ok {
		t.Fatalf("col expire result = %T (%+v), want TTLUpdate", res, res)
	}
	if !upd.NewRow[3].IsNull() || !upd.NewRow[4].IsNull() {
		t.Fatalf("NewRow secret/secret_len = (%v, %v), want (NULL, NULL)", upd.NewRow[3], upd.NewRow[4])
	}
	if len(upd.ExpiredColumns) != 1 || upd.ExpiredColumns[0] != 4 || len(upd.RecomputedColumns) != 1 || upd.RecomputedColumns[0] != 5 {
		t.Fatalf("Expired/Recomputed = (%v, %v), want ([4], [5])", upd.ExpiredColumns, upd.RecomputedColumns)
	}
	if len(upd.IndexDeltas) != 1 || len(upd.IndexDeltas[0].Removed) != 1 || len(upd.IndexDeltas[0].Added) != 1 || !upd.IndexDeltas[0].Added[0].IsNull() {
		t.Fatalf("update IndexDeltas = %+v, want removed 'mask' + added NULL", upd.IndexDeltas)
	}
	if len(upd.UniqueDeltas) != 1 || len(upd.UniqueDeltas[0].Removed) != 1 || len(upd.UniqueDeltas[0].Added) != 0 {
		t.Fatalf("update UniqueDeltas = %+v, want removed unique tuple only", upd.UniqueDeltas)
	}

	// 4. Already masked to replacement value (and generated column matches) -> TTLNoChange.
	res, err = bt.EvalRow(st, upd.NewRow, base.Add(90*time.Minute), TTLOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res.(TTLNoChange); !ok {
		t.Fatalf("already-replaced row = %T (%+v), want TTLNoChange", res, res)
	}

	// 5. Missing non-enforced link target & NULL deadline -> never expires row!
	for _, wsID := range []string{"ws_missing_plan", "ws_null_plan"} {
		row := []Value{
			history.StringValue(wsID), history.Int64Value(4), tsVal(base),
			history.NullValue(), history.NullValue(), history.NullValue(), history.ArrayValue(),
		}
		res, err = bt.EvalRow(st, row, base.Add(24*365*time.Hour), TTLOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := res.(TTLNoChange); !ok {
			t.Fatalf("%s = %T (%+v), want TTLNoChange (never expires)", wsID, res, res)
		}
	}

	// 6. Evaluation error (TIMESTAMP + huge INTERVAL overflow) -> TTLSkip with typed reason!
	rowOverflow := []Value{
		history.StringValue("ws_overflow"), history.Int64Value(5), tsVal(base),
		history.StringValue("keep"), history.Int64Value(4), history.NullValue(), history.ArrayValue(),
	}
	res, err = bt.EvalRow(st, rowOverflow, base.Add(24*time.Hour), TTLOptions{})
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

	// 7. Missing ENFORCED link target returns an error instead of TTLSkip.
	rowMissingEnforced := []Value{
		history.StringValue("ws_nonexistent"), history.Int64Value(6), tsVal(base),
		history.StringValue("keep"), history.Int64Value(4), history.NullValue(), history.ArrayValue(),
	}
	if res, err = bt.EvalRow(st, rowMissingEnforced, base.Add(24*time.Hour), TTLOptions{}); err == nil {
		t.Fatalf("missing enforced link = %T (%+v), want error", res, res)
	}

	// 8. Column TTL replacement violating UNIQUE constraint -> TTLSkip FailUnique.
	const idDupTbl ids.ObjectID = 9
	dupTbl := &catalog.Table{
		ID: idDupTbl, Shared: true, KeyVersion: catalog.KeyVersion1, MaxColumnID: 3, MaxConstraintID: 2,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64)},
			{ID: 2, Name: "received_at", Type: types.Of(types.Timestamp)},
			{
				ID: 3, Name: "tok", Type: types.Of(types.String),
				TTL: opt.Some(catalog.ColumnTTLSpec{
					Expr:    catalog.Expression{SQL: "received_at + INTERVAL '1 hour'"},
					SetExpr: catalog.Expression{SQL: "'redacted'"},
				}),
			},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk_dup", Columns: []catalog.ColumnID{1}},
		Uniques:    []catalog.Unique{{ID: 2, Name: "uq_tok", Columns: []catalog.ColumnID{3}, KeyVersion: catalog.NewEntryKeyVersion}},
	}
	if err := cat.PutTable("dup", dupTbl); err != nil {
		t.Fatal(err)
	}
	mustPut(t, st, idDupTbl, []Value{history.Int64Value(1), tsVal(base), history.StringValue("redacted")})
	mustPut(t, st, idDupTbl, []Value{history.Int64Value(2), tsVal(base), history.StringValue("live")})
	res, err = EvalTTLRow(cat, st, idDupTbl, []Value{history.Int64Value(2), tsVal(base), history.StringValue("live")}, base.Add(2*time.Hour), TTLOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := res.(TTLSkip); !ok {
		t.Fatalf("unique collision = %T (%+v), want TTLSkip", res, res)
	} else if sr, serr := s.SkipReason(); serr != nil || sr != TTLSkipUniqueViolation {
		t.Fatalf("unique collision SkipReason = (%q, %v), want %q", sr, serr, TTLSkipUniqueViolation)
	}

	// 9. Exact microsecond boundary: leaderTime with sub-microsecond nanos does not expire next microsecond.
	subMicroRow := []Value{
		history.StringValue("ws1"), history.Int64Value(7), tsVal(base.Add(time.Microsecond)),
		history.NullValue(), history.NullValue(), history.NullValue(), history.ArrayValue(),
	}
	res, err = bt.EvalRow(st, subMicroRow, base.Add(2*time.Hour+999*time.Nanosecond), TTLOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res.(TTLNoChange); !ok {
		t.Fatalf("sub-microsecond boundary = %T (%+v), want TTLNoChange", res, res)
	}
}

func TestTTLHooksDependentsEitherDeleteOnlyAndBranches(t *testing.T) {
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	const (
		tblID    ids.ObjectID = 40
		targetID ids.ObjectID = 41
		childID  ids.ObjectID = 42
	)
	newEnv := func(t *testing.T, editTbl func(*catalog.Table), editTarget func(*catalog.EventSchema)) (*Catalog, *State) {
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
		es := catalog.EventSchema{
			MaxColumnID: 2,
			Columns: []catalog.Column{
				{ID: 1, Name: "note", Type: types.Of(types.String)},
			},
		}
		if editTarget != nil {
			editTarget(&es)
		}
		cat := NewCatalog(DefaultTenantLayout())
		if err := cat.PutEvents("ev", EventTable(targetID, es)); err != nil {
			t.Fatal(err)
		}
		if err := cat.PutTable("t", tbl); err != nil {
			t.Fatal(err)
		}
		return cat, NewState(cat)
	}
	stdRow := func() []Value {
		return []Value{history.Int64Value(1), tsVal(base), history.StringValue("x")}
	}
	colTTLNull := func(tbl *catalog.Table) {
		tbl.Columns[2].TTL = opt.Some(catalog.ColumnTTLSpec{
			Expr:    catalog.Expression{SQL: "at + INTERVAL '1 hour'"},
			SetExpr: catalog.Expression{SQL: "NULL"},
		})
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

	t.Run("column_ttl_dependents_exist", func(t *testing.T) {
		cat, st := newEnv(t, func(tbl *catalog.Table) {
			colTTLNull(tbl)
			tbl.Uniques = []catalog.Unique{{ID: 2, Name: "uq", Columns: []catalog.ColumnID{3}, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StagePublic}}
		}, nil)
		child := &catalog.Table{
			ID: childID, Shared: true, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1, MaxLinkID: 1,
			Columns: []catalog.Column{
				{ID: 1, Name: "id", Type: types.Of(types.Int64)},
				{ID: 2, Name: "ptok", Type: types.Of(types.String)},
			},
			PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "cpk", Columns: []catalog.ColumnID{1}},
			Links:      []catalog.Link{{ID: 1, Name: "par", Columns: []catalog.ColumnID{2}, TargetTable: tblID, TargetSchema: "public", TargetName: "t", TargetUnique: 2, Enforced: true}},
		}
		if err := cat.PutTable("c", child); err != nil {
			t.Fatal(err)
		}
		mustPut(t, st, tblID, stdRow())
		mustPut(t, st, childID, []Value{history.Int64Value(7), history.StringValue("x")})
		res, err := EvalTTLRow(cat, st, tblID, stdRow(), base.Add(2*time.Hour), TTLOptions{})
		if err != nil {
			t.Fatal(err)
		}
		requireSkip(t, res, TTLSkipDependentsExist)
	})

	t.Run("column_ttl_on_delete_hook_trial", func(t *testing.T) {
		cat, st := newEnv(t, func(tbl *catalog.Table) {
			colTTLNull(tbl)
			tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
				ID: 1, Name: "h", Target: catalog.StreamTarget{ID: targetID},
				TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
				Stage: catalog.StagePublic,
			}}
		}, nil)
		mustPut(t, st, tblID, stdRow())
		res, err := EvalTTLRow(cat, st, tblID, stdRow(), base.Add(2*time.Hour), TTLOptions{})
		if err != nil {
			t.Fatal(err)
		}
		requireSkip(t, res, TTLSkipNotNullViolation)

		// StageWriteOnly hook failing on write-time trial skips column TTL.
		catWO, stWO := newEnv(t, func(tbl *catalog.Table) {
			colTTLNull(tbl)
			tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
				ID: 1, Name: "h_wo", Target: catalog.StreamTarget{ID: targetID},
				TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
				Stage: catalog.StageWriteOnly,
			}}
		}, nil)
		mustPut(t, stWO, tblID, stdRow())
		res, err = EvalTTLRow(catWO, stWO, tblID, stdRow(), base.Add(2*time.Hour), TTLOptions{})
		if err != nil {
			t.Fatal(err)
		}
		requireSkip(t, res, TTLSkipNotNullViolation)

		// StageDeleteOnly hook is ignored by column TTL write-time trial.
		catDO, stDO := newEnv(t, func(tbl *catalog.Table) {
			colTTLNull(tbl)
			tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
				ID: 1, Name: "h_do", Target: catalog.StreamTarget{ID: targetID},
				TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
				Stage: catalog.StageDeleteOnly,
			}}
		}, nil)
		mustPut(t, stDO, tblID, stdRow())
		res, err = EvalTTLRow(catDO, stDO, tblID, stdRow(), base.Add(2*time.Hour), TTLOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if u, ok := res.(TTLUpdate); !ok {
			t.Fatalf("StageDeleteOnly hook trial = %T (%+v), want TTLUpdate", res, res)
		} else if len(u.ExpiredColumns) != 1 || u.ExpiredColumns[0] != 3 {
			t.Fatalf("StageDeleteOnly ExpiredColumns = %v, want [3]", u.ExpiredColumns)
		}

		// When the hook trial succeeds, column TTL updates and emits nothing.
		catOK, stOK := newEnv(t, func(tbl *catalog.Table) {
			colTTLNull(tbl)
			tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
				ID: 1, Name: "h", Target: catalog.StreamTarget{ID: targetID},
				TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "COALESCE(tok, 'cleared')"}},
				Stage: catalog.StagePublic,
			}}
		}, nil)
		mustPut(t, stOK, tblID, stdRow())
		res, err = EvalTTLRow(catOK, stOK, tblID, stdRow(), base.Add(2*time.Hour), TTLOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := res.(TTLUpdate); !ok {
			t.Fatalf("passing hook trial = %T (%+v), want TTLUpdate", res, res)
		}
	})

	t.Run("row_ttl_delete_hook_stages", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			stage     catalog.SchemaStage
			wantEmits int
		}{
			{"public_emits", catalog.StagePublic, 1},
			{"write_only_no_emit", catalog.StageWriteOnly, 0},
			{"delete_only_no_emit", catalog.StageDeleteOnly, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cat, st := newEnv(t, func(tbl *catalog.Table) {
					rowTTLExpired(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h", Target: catalog.StreamTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
						Stage: tc.stage,
					}}
				}, nil)
				mustPut(t, st, tblID, stdRow())
				res, err := EvalTTLRow(cat, st, tblID, stdRow(), base.Add(time.Hour), TTLOptions{})
				if err != nil {
					t.Fatal(err)
				}
				d, ok := res.(TTLDelete)
				if !ok || len(d.Emits) != tc.wantEmits {
					t.Fatalf("%s = %T (%+v), want TTLDelete with %d emits", tc.name, res, res, tc.wantEmits)
				}
			})
		}
	})

	t.Run("stream_target_ordering_key_and_headers", func(t *testing.T) {
		cat, st := newEnv(t, func(tbl *catalog.Table) {
			rowTTLExpired(tbl)
			tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
				ID: 1, Name: "h", Target: catalog.StreamTarget{ID: targetID},
				TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
				OrderingKey: opt.Some(catalog.Expression{SQL: "CASE WHEN id = 1 THEN tok ELSE NULL END"}),
				Headers:     opt.Some(catalog.Expression{SQL: "MAP['src' => 'svc']"}),
				Stage:       catalog.StagePublic,
			}}
		}, nil)
		mustPut(t, st, tblID, stdRow())
		res, err := EvalTTLRow(cat, st, tblID, stdRow(), base.Add(time.Hour), TTLOptions{})
		if err != nil {
			t.Fatal(err)
		}
		d, ok := res.(TTLDelete)
		if !ok || len(d.Emits) != 1 || !d.Emits[0].OrderingKey.IsSome() || !d.Emits[0].Headers.IsSome() {
			t.Fatalf("stream hook emit = %T (%+v), want TTLDelete with ordering key and headers", res, res)
		}
		if _, ok := d.Emits[0].Target.(catalog.StreamTarget); !ok {
			t.Fatalf("target = %T, want StreamTarget", d.Emits[0].Target)
		}
		// NULL ORDERING KEY stays absent.
		rowNullOrd := []Value{history.Int64Value(2), tsVal(base), history.StringValue("y")}
		mustPut(t, st, tblID, rowNullOrd)
		res, err = EvalTTLRow(cat, st, tblID, rowNullOrd, base.Add(time.Hour), TTLOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if d, ok := res.(TTLDelete); !ok || len(d.Emits) != 1 || d.Emits[0].OrderingKey.IsSome() || !d.Emits[0].Headers.IsSome() {
			t.Fatalf("null ordering key = %T (%+v), want absent OrderingKey and present Headers", res, res)
		}

		// NULL HEADERS -> INVALID_VALUE skip.
		catNullHdr, stNullHdr := newEnv(t, func(tbl *catalog.Table) {
			rowTTLExpired(tbl)
			tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
				ID: 1, Name: "h", Target: catalog.QueueTarget{ID: targetID},
				TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
				Headers: opt.Some(catalog.Expression{SQL: "CASE WHEN id = 1 THEN NULL ELSE MAP['a' => 'b'] END"}),
				Stage:   catalog.StagePublic,
			}}
		}, nil)
		mustPut(t, stNullHdr, tblID, stdRow())
		res, err = EvalTTLRow(catNullHdr, stNullHdr, tblID, stdRow(), base.Add(time.Hour), TTLOptions{})
		if err != nil {
			t.Fatal(err)
		}
		requireSkip(t, res, TTLSkipInvalidValue)
	})

	t.Run("either_outcome_preserves_may_fail", func(t *testing.T) {
		cat, st := newEnv(t, func(tbl *catalog.Table) {
			tbl.RowTTL = opt.Some(catalog.TableTTLSpec{
				Expr: catalog.Expression{SQL: "CASE WHEN id IN (1, 1 / (id - 1)) THEN at ELSE NULL END"},
			})
		}, nil)
		mustPut(t, st, tblID, stdRow())
		res, err := EvalTTLRow(cat, st, tblID, stdRow(), base.Add(time.Hour), TTLOptions{})
		if err != nil {
			t.Fatal(err)
		}
		d, ok := res.(TTLDelete)
		if !ok || d.MayFail&FailZero == 0 {
			t.Fatalf("either delete = %T (%+v), want TTLDelete with MayFail FailZero", res, res)
		}
		// Future deadline with possible division_by_zero keeps MayFail on TTLNoChange.
		res, err = EvalTTLRow(cat, st, tblID, stdRow(), base.Add(-time.Hour), TTLOptions{})
		if err != nil {
			t.Fatal(err)
		}
		nc, ok := res.(TTLNoChange)
		if !ok || nc.MayFail&FailZero == 0 {
			t.Fatalf("either no-change = %T (%+v), want TTLNoChange with MayFail FailZero", res, res)
		}

		// Column TTL deadline, column TTL SET, and column TTL hook trial preserve MayFail on TTLUpdate.
		updateCases := []struct {
			name    string
			editTbl func(*catalog.Table)
		}{
			{
				name: "column_ttl_deadline",
				editTbl: func(tbl *catalog.Table) {
					tbl.Columns[2].TTL = opt.Some(catalog.ColumnTTLSpec{
						Expr:    catalog.Expression{SQL: "CASE WHEN id IN (1, 1 / (id - 1)) THEN at + INTERVAL '1 hour' ELSE NULL END"},
						SetExpr: catalog.Expression{SQL: "'masked'"},
					})
				},
			},
			{
				name: "column_ttl_set_expr",
				editTbl: func(tbl *catalog.Table) {
					tbl.Columns[2].TTL = opt.Some(catalog.ColumnTTLSpec{
						Expr:    catalog.Expression{SQL: "at + INTERVAL '1 hour'"},
						SetExpr: catalog.Expression{SQL: "CASE WHEN 1 IN (1, 1 / 0) THEN 'masked' ELSE 'other' END"},
					})
				},
			},
			{
				name: "column_ttl_hook_trial",
				editTbl: func(tbl *catalog.Table) {
					colTTLNull(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h_wo", Target: catalog.StreamTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1},
						Values:          []catalog.Expression{{SQL: "CASE WHEN 1 IN (1, 1 / (id - 1)) THEN COALESCE(tok, 'cleared') ELSE 'other' END"}},
						Stage:           catalog.StageWriteOnly,
					}}
				},
			},
		}
		for _, tc := range updateCases {
			t.Run(tc.name, func(t *testing.T) {
				uCat, uSt := newEnv(t, tc.editTbl, nil)
				mustPut(t, uSt, tblID, stdRow())
				got, uerr := EvalTTLRow(uCat, uSt, tblID, stdRow(), base.Add(2*time.Hour), TTLOptions{})
				if uerr != nil {
					t.Fatalf("EvalTTLRow: %v", uerr)
				}
				u, ok := got.(TTLUpdate)
				if !ok || u.MayFail&FailZero == 0 {
					t.Fatalf("%s = %T (%+v), want TTLUpdate with MayFail FailZero", tc.name, got, got)
				}
			})
		}

		// Row TTL delete hook WHERE, VALUES, target DEFAULT, ORDERING KEY, and HEADERS preserve MayFail on TTLDelete.
		deleteCases := []struct {
			name       string
			editTbl    func(*catalog.Table)
			editTarget func(*catalog.EventSchema)
		}{
			{
				name: "hook_where",
				editTbl: func(tbl *catalog.Table) {
					rowTTLExpired(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h", Target: catalog.QueueTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
						Where: opt.Some(catalog.Expression{SQL: "1 IN (1, 1 / (id - 1))"}), Stage: catalog.StagePublic,
					}}
				},
			},
			{
				name: "hook_values",
				editTbl: func(tbl *catalog.Table) {
					rowTTLExpired(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h", Target: catalog.QueueTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1},
						Values:          []catalog.Expression{{SQL: "CASE WHEN 1 IN (1, 1 / (id - 1)) THEN tok ELSE tok END"}},
						Stage:           catalog.StagePublic,
					}}
				},
			},
			{
				name: "hook_target_default",
				editTbl: func(tbl *catalog.Table) {
					rowTTLExpired(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h", Target: catalog.QueueTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
						Stage: catalog.StagePublic,
					}}
				},
				editTarget: func(es *catalog.EventSchema) {
					es.Columns = append(es.Columns, catalog.Column{ID: 2, Name: "d", Type: types.Of(types.Int64), Default: &catalog.Expression{SQL: "CASE WHEN 1 IN (1, 1 / 0) THEN 1 ELSE 0 END"}})
				},
			},
			{
				name: "hook_ordering_key",
				editTbl: func(tbl *catalog.Table) {
					rowTTLExpired(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h", Target: catalog.StreamTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
						OrderingKey: opt.Some(catalog.Expression{SQL: "CASE WHEN 1 IN (1, 1 / (id - 1)) THEN tok ELSE NULL END"}),
						Stage:       catalog.StagePublic,
					}}
				},
			},
			{
				name: "hook_headers",
				editTbl: func(tbl *catalog.Table) {
					rowTTLExpired(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h", Target: catalog.QueueTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
						Headers: opt.Some(catalog.Expression{SQL: "MAP['k' => CASE WHEN 1 IN (1, 1 / (id - 1)) THEN 'a' ELSE 'b' END]"}),
						Stage:   catalog.StagePublic,
					}}
				},
			},
		}
		for _, tc := range deleteCases {
			t.Run(tc.name, func(t *testing.T) {
				dCat, dSt := newEnv(t, tc.editTbl, tc.editTarget)
				mustPut(t, dSt, tblID, stdRow())
				got, derr := EvalTTLRow(dCat, dSt, tblID, stdRow(), base.Add(time.Hour), TTLOptions{})
				if derr != nil {
					t.Fatalf("EvalTTLRow: %v", derr)
				}
				del, ok := got.(TTLDelete)
				if !ok || del.MayFail&FailZero == 0 || len(del.Emits) != 1 {
					t.Fatalf("%s = %T (%+v), want TTLDelete with 1 emit and MayFail FailZero", tc.name, got, got)
				}
			})
		}
	})

	t.Run("stage_delete_only_index_and_unique", func(t *testing.T) {
		cat, st := newEnv(t, func(tbl *catalog.Table) {
			rowTTLExpired(tbl)
			tbl.Indexes = []catalog.Index{{ID: 1, Column: 3, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StageDeleteOnly}}
			tbl.Uniques = []catalog.Unique{{ID: 2, Name: "uq", Columns: []catalog.ColumnID{3}, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StageDeleteOnly}}
		}, nil)
		mustPut(t, st, tblID, stdRow())
		res, err := EvalTTLRow(cat, st, tblID, stdRow(), base.Add(time.Hour), TTLOptions{})
		if err != nil {
			t.Fatal(err)
		}
		d, ok := res.(TTLDelete)
		if !ok || len(d.IndexDeltas) != 1 || len(d.IndexDeltas[0].Removed) != 1 || len(d.IndexDeltas[0].Added) != 0 {
			t.Fatalf("delete-only TTLDelete IndexDeltas = %+v, want 1 removal and 0 additions", res)
		}
		if len(d.UniqueDeltas) != 1 || len(d.UniqueDeltas[0].Removed) != 1 || len(d.UniqueDeltas[0].Added) != 0 {
			t.Fatalf("delete-only TTLDelete UniqueDeltas = %+v, want 1 removal and 0 additions", res)
		}

		catUpd, stUpd := newEnv(t, func(tbl *catalog.Table) {
			tbl.Columns[2].TTL = opt.Some(catalog.ColumnTTLSpec{
				Expr:    catalog.Expression{SQL: "at + INTERVAL '1 hour'"},
				SetExpr: catalog.Expression{SQL: "'masked'"},
			})
			tbl.Indexes = []catalog.Index{{ID: 1, Column: 3, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StageDeleteOnly}}
			tbl.Uniques = []catalog.Unique{{ID: 2, Name: "uq", Columns: []catalog.ColumnID{3}, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StageDeleteOnly}}
		}, nil)
		mustPut(t, stUpd, tblID, stdRow())
		res, err = EvalTTLRow(catUpd, stUpd, tblID, stdRow(), base.Add(2*time.Hour), TTLOptions{})
		if err != nil {
			t.Fatal(err)
		}
		u, ok := res.(TTLUpdate)
		if !ok || len(u.IndexDeltas) != 1 || len(u.IndexDeltas[0].Removed) != 1 || len(u.IndexDeltas[0].Added) != 0 {
			t.Fatalf("delete-only TTLUpdate IndexDeltas = %+v, want 1 removal and 0 additions", res)
		}
		if len(u.UniqueDeltas) != 1 || len(u.UniqueDeltas[0].Removed) != 1 || len(u.UniqueDeltas[0].Added) != 0 {
			t.Fatalf("delete-only TTLUpdate UniqueDeltas = %+v, want 1 removal and 0 additions", res)
		}
	})

	t.Run("hook_failures_and_table_rule_skips", func(t *testing.T) {
		cases := []struct {
			name       string
			editTbl    func(*catalog.Table)
			editTarget func(*catalog.EventSchema)
			evalAt     time.Time
			want       TTLSkipReason
		}{
			{
				name: "hook_where_div_zero", evalAt: base.Add(time.Hour), want: TTLSkipDivisionByZero,
				editTbl: func(tbl *catalog.Table) {
					rowTTLExpired(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h", Target: catalog.QueueTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
						Where: opt.Some(catalog.Expression{SQL: "1 / (id - 1) = 0"}), Stage: catalog.StagePublic,
					}}
				},
			},
			{
				name: "hook_value_div_zero", evalAt: base.Add(time.Hour), want: TTLSkipDivisionByZero,
				editTbl: func(tbl *catalog.Table) {
					rowTTLExpired(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h", Target: catalog.QueueTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "CASE WHEN 1 / (id - 1) = 0 THEN tok ELSE tok END"}},
						Stage: catalog.StagePublic,
					}}
				},
			},
			{
				name: "hook_target_default_div_zero", evalAt: base.Add(time.Hour), want: TTLSkipDivisionByZero,
				editTbl: func(tbl *catalog.Table) {
					rowTTLExpired(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h", Target: catalog.QueueTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
						Stage: catalog.StagePublic,
					}}
				},
				editTarget: func(es *catalog.EventSchema) {
					es.Columns = append(es.Columns, catalog.Column{ID: 2, Name: "d", Type: types.Of(types.Int64), Default: &catalog.Expression{SQL: "1 / 0"}})
				},
			},
			{
				name: "hook_target_generated_div_zero", evalAt: base.Add(time.Hour), want: TTLSkipDivisionByZero,
				editTbl: func(tbl *catalog.Table) {
					rowTTLExpired(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h", Target: catalog.QueueTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
						Stage: catalog.StagePublic,
					}}
				},
				editTarget: func(es *catalog.EventSchema) {
					es.Columns = append(es.Columns, catalog.Column{ID: 2, Name: "g", Type: types.Of(types.Int64), Generated: &catalog.Expression{SQL: "1 / 0"}})
				},
			},
			{
				name: "hook_target_check_violation", evalAt: base.Add(time.Hour), want: TTLSkipCheckViolation,
				editTbl: func(tbl *catalog.Table) {
					rowTTLExpired(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h", Target: catalog.QueueTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
						Stage: catalog.StagePublic,
					}}
				},
				editTarget: func(es *catalog.EventSchema) {
					es.Checks = []catalog.Check{{ID: 1, Name: "ck", Condition: catalog.Expression{SQL: "note <> 'x'"}}}
				},
			},
			{
				name: "hook_ordering_key_div_zero", evalAt: base.Add(time.Hour), want: TTLSkipDivisionByZero,
				editTbl: func(tbl *catalog.Table) {
					rowTTLExpired(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h", Target: catalog.QueueTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
						OrderingKey: opt.Some(catalog.Expression{SQL: "CASE WHEN 1 / (id - 1) = 0 THEN tok ELSE tok END"}), Stage: catalog.StagePublic,
					}}
				},
			},
			{
				name: "hook_headers_div_zero", evalAt: base.Add(time.Hour), want: TTLSkipDivisionByZero,
				editTbl: func(tbl *catalog.Table) {
					rowTTLExpired(tbl)
					tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
						ID: 1, Name: "h", Target: catalog.QueueTarget{ID: targetID},
						TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "tok"}},
						Headers: opt.Some(catalog.Expression{SQL: "MAP['k' => CASE WHEN 1 / (id - 1) = 0 THEN 'a' ELSE 'b' END]"}), Stage: catalog.StagePublic,
					}}
				},
			},
			{
				name: "table_generated_div_zero", evalAt: base.Add(2 * time.Hour), want: TTLSkipDivisionByZero,
				editTbl: func(tbl *catalog.Table) {
					colTTLNull(tbl)
					tbl.MaxColumnID = 4
					tbl.Columns = append(tbl.Columns, catalog.Column{ID: 4, Name: "g", Type: mustNullable(t, types.Of(types.Int64)), Generated: &catalog.Expression{SQL: "1 / (id - 1)"}})
				},
			},
			{
				name: "table_check_violation", evalAt: base.Add(2 * time.Hour), want: TTLSkipCheckViolation,
				editTbl: func(tbl *catalog.Table) {
					colTTLNull(tbl)
					tbl.Checks = []catalog.Check{{ID: 2, Name: "ck", Condition: catalog.Expression{SQL: "tok IS NOT NULL OR id <> 1"}}}
				},
			},
			{
				name: "column_ttl_deadline_div_zero", evalAt: base.Add(2 * time.Hour), want: TTLSkipDivisionByZero,
				editTbl: func(tbl *catalog.Table) {
					tbl.Columns[2].TTL = opt.Some(catalog.ColumnTTLSpec{
						Expr:    catalog.Expression{SQL: "CASE WHEN 1 / (id - 1) = 0 THEN at ELSE at END"},
						SetExpr: catalog.Expression{SQL: "NULL"},
					})
				},
			},
			{
				name: "column_ttl_set_expr_div_zero", evalAt: base.Add(2 * time.Hour), want: TTLSkipDivisionByZero,
				editTbl: func(tbl *catalog.Table) {
					tbl.Columns[2].TTL = opt.Some(catalog.ColumnTTLSpec{
						Expr:    catalog.Expression{SQL: "at + INTERVAL '1 hour'"},
						SetExpr: catalog.Expression{SQL: "CASE WHEN 1 / 0 = 0 THEN 'a' ELSE 'b' END"},
					})
				},
			},
			{
				name: "column_ttl_set_expr_not_null", evalAt: base.Add(2 * time.Hour), want: TTLSkipNotNullViolation,
				editTbl: func(tbl *catalog.Table) {
					tbl.Columns[2].Type = types.Of(types.String)
					tbl.Columns[2].TTL = opt.Some(catalog.ColumnTTLSpec{
						Expr:    catalog.Expression{SQL: "at + INTERVAL '1 hour'"},
						SetExpr: catalog.Expression{SQL: "NULL"},
					})
				},
			},
			{
				name: "self_link_enforced_dependents_exist", evalAt: base.Add(2 * time.Hour), want: TTLSkipDependentsExist,
				editTbl: func(tbl *catalog.Table) {
					colTTLNull(tbl)
					tbl.MaxColumnID = 4
					tbl.Columns = append(tbl.Columns, catalog.Column{ID: 4, Name: "ref", Type: mustNullable(t, types.Of(types.String))})
					tbl.Uniques = []catalog.Unique{{ID: 2, Name: "uq", Columns: []catalog.ColumnID{3}, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StagePublic}}
					tbl.Links = []catalog.Link{{ID: 1, Name: "self", Columns: []catalog.ColumnID{4}, TargetTable: tblID, TargetSchema: "public", TargetName: "t", TargetUnique: 2, Enforced: true}}
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cat, st := newEnv(t, tc.editTbl, tc.editTarget)
				tbl, _, _ := cat.TableByID(tblID)
				row := stdRow()
				if len(tbl.Columns) == 4 {
					if tbl.Columns[3].Name == "ref" {
						// Separate child row referencing row 1 via the ENFORCED self-link.
						row = append(row, history.NullValue())
						mustPut(t, st, tblID, []Value{history.Int64Value(2), tsVal(base), history.StringValue("other"), history.StringValue("x")})
					} else {
						row = append(row, history.NullValue())
					}
				}
				mustPut(t, st, tblID, row)
				res, err := EvalTTLRow(cat, st, tblID, row, tc.evalAt, TTLOptions{})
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
		if TTLSkipReason("reference_violation").Valid() {
			t.Error("reference_violation must not be in closed TTLSkipReason set")
		}
		for _, bad := range []Failures{0, FailReference, FailType, FailSize, FailRange | FailReference} {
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
