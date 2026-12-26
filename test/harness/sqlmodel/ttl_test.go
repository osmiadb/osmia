package sqlmodel

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
	if !ok || skip.Fails&FailRange == 0 || skip.Reason() != reasons.ValueOutOfRange.Reason() {
		t.Fatalf("overflow = %T (%+v), want TTLSkip value_out_of_range", res, res)
	}

	// 7. Missing ENFORCED link target -> TTLSkip FailReference (never expires).
	rowMissingEnforced := []Value{
		history.StringValue("ws_nonexistent"), history.Int64Value(6), tsVal(base),
		history.StringValue("keep"), history.Int64Value(4), history.NullValue(), history.ArrayValue(),
	}
	res, err = bt.EvalRow(st, rowMissingEnforced, base.Add(24*time.Hour), TTLOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := res.(TTLSkip); !ok || s.Fails&FailReference == 0 {
		t.Fatalf("missing enforced link = %T (%+v), want TTLSkip FailReference", res, res)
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
	if s, ok := res.(TTLSkip); !ok || s.Reason() != reasons.UniqueViolation.Reason() {
		t.Fatalf("unique collision = %T (%+v), want TTLSkip unique_violation", res, res)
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
