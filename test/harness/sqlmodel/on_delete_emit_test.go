package sqlmodel

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/test/harness/history"
)

func optExpr(sql string) opt.Val[catalog.Expression] {
	return opt.Some(catalog.Expression{SQL: sql})
}

func execModelSQL(t *testing.T, tx *Tx, cat *Catalog, sql string, params ...Value) (*Result, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	b, err := Bind(cat, p.Statement, params)
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	return tx.Run(b)
}

func hasFail(err error, want Failures) bool {
	fe, ok := errors.AsType[*FailError](err)
	return ok && fe.Fails&want != 0
}

func TestModelOnDeleteEmitValidationAndForegroundDelete(t *testing.T) {
	cat := NewCatalog(DefaultTenantLayout())
	nullStr := mustNullable(t, types.Of(types.String))
	tbl := &catalog.Table{
		ID: 1, KeyVersion: catalog.KeyVersion1, MaxColumnID: 4, MaxConstraintID: 1,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
			{ID: 2, Name: "v", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
			{ID: 3, Name: "note", Type: nullStr, Stage: catalog.StagePublic},
			{ID: 4, Name: "active", Type: types.Of(types.Bool), Stage: catalog.StagePublic},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "_pkey", Columns: []catalog.ColumnID{1}},
		OnDeleteEmits: []catalog.OnDeleteEmit{
			{
				ID:              1,
				Name:            "h_pub",
				Target:          catalog.QueueTarget{ID: 2},
				TargetColumnIDs: []catalog.ColumnID{1, 2},
				Values:          []catalog.Expression{{SQL: "id"}, {SQL: "100 / v"}},
				OrderingKey:     optExpr("'ord'"),
				Headers:         optExpr("MAP['k' => 'v']"),
				Where:           optExpr("active"),
				Stage:           catalog.StagePublic,
			},
			{
				ID:              2,
				Name:            "h_wo",
				Target:          catalog.StreamTarget{ID: 3},
				TargetColumnIDs: []catalog.ColumnID{1, 2},
				Values:          []catalog.Expression{{SQL: "id"}, {SQL: "note"}},
				Where:           optExpr("active"),
				Stage:           catalog.StageWriteOnly,
			},
		},
	}
	if err := cat.PutTable("items", tbl); err != nil {
		t.Fatal(err)
	}
	qPub := EventTable(2, catalog.EventSchema{
		MaxColumnID: 2,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
			{ID: 2, Name: "inv", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
		},
	})
	if err := cat.PutEvents("q_pub", qPub); err != nil {
		t.Fatal(err)
	}
	sWO := EventTable(3, catalog.EventSchema{
		MaxColumnID: 2,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
			{ID: 2, Name: "req", Type: types.Of(types.String), Stage: catalog.StagePublic},
		},
	})
	if err := cat.PutEvents("s_wo", sWO); err != nil {
		t.Fatal(err)
	}

	st := NewState(cat)
	tx := NewTx(st, "", DefaultTenantLayout(), TxOptions{})

	// WHERE == FALSE skips both StagePublic division-by-zero and StageWriteOnly NOT NULL check.
	if _, err := execModelSQL(t, tx, cat, "INSERT INTO items (id, v, note, active) VALUES (1, 0, NULL, FALSE)"); err != nil {
		t.Fatalf("INSERT with active=FALSE failed: %v", err)
	}
	// INSERT with active=TRUE catches StagePublic division-by-zero and StageWriteOnly NOT NULL.
	if _, err := execModelSQL(t, tx, cat, "INSERT INTO items (id, v, note, active) VALUES (2, 0, 'ok', TRUE)"); !hasFail(err, FailZero) {
		t.Fatalf("INSERT with v=0 active=TRUE = %v, want FailZero", err)
	}
	if _, err := execModelSQL(t, tx, cat, "INSERT INTO items (id, v, note, active) VALUES (2, 2, NULL, TRUE)"); !hasFail(err, FailNotNull) {
		t.Fatalf("INSERT with note=NULL active=TRUE (WRITE_ONLY) = %v, want FailNotNull", err)
	}
	// ON ROW ERROR SKIP catches hook validation failures per row.
	res, err := execModelSQL(t, tx, cat, "INSERT INTO items (id, v, note, active) VALUES (2, 2, 'ok', TRUE), (3, 0, 'ok', TRUE), (4, 4, NULL, TRUE) ON ROW ERROR SKIP")
	if err != nil {
		t.Fatalf("INSERT ON ROW ERROR SKIP: %v", err)
	}
	if res.Outcomes == nil || res.Outcomes.Failed[1]&FailZero == 0 || res.Outcomes.Failed[2]&FailNotNull == 0 {
		t.Fatalf("ON ROW ERROR SKIP outcomes = %+v, want row 1 FailZero and row 2 FailNotNull", res.Outcomes)
	}
	// UPDATE and ON CONFLICT DO UPDATE validate hooks.
	if _, err := execModelSQL(t, tx, cat, "UPDATE items SET note = NULL WHERE id = 2"); !hasFail(err, FailNotNull) {
		t.Fatalf("UPDATE setting note=NULL on WRITE_ONLY hook = %v, want FailNotNull", err)
	}
	if _, err := execModelSQL(t, tx, cat, "INSERT INTO items (id, v, note, active) VALUES (2, 5, 'x', TRUE) ON CONFLICT (id) DO UPDATE SET v = 0"); !hasFail(err, FailZero) {
		t.Fatalf("DO UPDATE setting v=0 on PUBLIC hook = %v, want FailZero", err)
	}
	// Foreground DELETE emits ONLY StagePublic hooks where WHERE == TRUE, never StageWriteOnly.
	delRes, err := execModelSQL(t, tx, cat, "DELETE FROM items ORDER BY id")
	if err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	if len(delRes.Emits) != 1 || delRes.Emits[0].HookName != "h_pub" {
		t.Fatalf("DELETE Emits = %+v, want single h_pub event", delRes.Emits)
	}
	if !SameValue(delRes.Emits[0].Row[0], history.Int64Value(2)) || !SameValue(delRes.Emits[0].Row[1], history.Int64Value(50)) {
		t.Fatalf("DELETE Emit row = %+v, want [2, 50]", delRes.Emits[0].Row)
	}
}

func TestModelOnDeleteEmitParityRulesAndPrecedence(t *testing.T) {
	// 1. DEPENDENTS_EXIST from incoming ENFORCED link takes precedence over failing hook.
	t.Run("dependents_exist_before_hook", func(t *testing.T) {
		cat := NewCatalog(DefaultTenantLayout())
		parent := &catalog.Table{
			ID: 1, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
			Columns: []catalog.Column{
				{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
				{ID: 2, Name: "v", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
			},
			PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "_pkey", Columns: []catalog.ColumnID{1}},
			IncomingTableLinks: []catalog.IncomingTableLink{
				{ChildKind: catalog.KindTable, Table: 2, Link: 1, TableName: "public.child", LinkName: "p", Enforced: true, Stage: catalog.StagePublic},
			},
			OnDeleteEmits: []catalog.OnDeleteEmit{{
				ID: 1, Name: "h", Target: catalog.QueueTarget{ID: 3},
				TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "1 / v"}},
				Stage: catalog.StagePublic,
			}},
		}
		child := &catalog.Table{
			ID: 2, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1, MaxLinkID: 1,
			Columns: []catalog.Column{
				{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
				{ID: 2, Name: "pid", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
			},
			PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "_pkey", Columns: []catalog.ColumnID{1}},
			Links: []catalog.Link{{
				ID: 1, Name: "p", Columns: []catalog.ColumnID{2}, TargetTable: 1,
				TargetSchema: "public", TargetName: "parent", Enforced: true, Stage: catalog.StagePublic,
			}},
		}
		q := EventTable(3, catalog.EventSchema{
			MaxColumnID: 1,
			Columns:     []catalog.Column{{ID: 1, Name: "x", Type: types.Of(types.Int64), Stage: catalog.StagePublic}},
		})
		if err := cat.PutTable("parent", parent); err != nil {
			t.Fatal(err)
		}
		if err := cat.PutTable("child", child); err != nil {
			t.Fatal(err)
		}
		if err := cat.PutEvents("q", q); err != nil {
			t.Fatal(err)
		}
		// Seed row directly in state because INSERT rejects v=0 via the hook.
		st := NewState(cat)
		rk, err := RowKey(parent, []Value{history.Int64Value(1), history.Int64Value(0)})
		if err != nil {
			t.Fatal(err)
		}
		st.rows[1] = map[string][]Value{rk: {history.Int64Value(1), history.Int64Value(0)}}
		crk, err := RowKey(child, []Value{history.Int64Value(10), history.Int64Value(1)})
		if err != nil {
			t.Fatal(err)
		}
		st.rows[2] = map[string][]Value{crk: {history.Int64Value(10), history.Int64Value(1)}}
		tx := NewTx(st, "", DefaultTenantLayout(), TxOptions{})
		_, err = execModelSQL(t, tx, cat, "DELETE FROM parent WHERE id = 1")
		if !hasFail(err, FailDependents) {
			t.Fatalf("DELETE with dependent and failing hook = %v, want FailDependents", err)
		}
	})

	// 2. ORDERING KEY validation rules.
	t.Run("ordering_key_rules", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			val  string
		}{
			{"empty", ""},
			{"too_long", strings.Repeat("a", 256)},
			{"control_char", "abc\ndef"},
			{"invalid_utf8", "bad\xffkey"},
		} {
			cat := NewCatalog(DefaultTenantLayout())
			tbl := &catalog.Table{
				ID: 1, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
				Columns: []catalog.Column{
					{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
					{ID: 2, Name: "k", Type: types.Of(types.String), Stage: catalog.StagePublic},
				},
				PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "_pkey", Columns: []catalog.ColumnID{1}},
				OnDeleteEmits: []catalog.OnDeleteEmit{{
					ID: 1, Name: "h", Target: catalog.QueueTarget{ID: 2},
					TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "id"}},
					OrderingKey: optExpr("k"), Stage: catalog.StagePublic,
				}},
			}
			_ = cat.PutTable("items", tbl)
			_ = cat.PutEvents("q", EventTable(2, catalog.EventSchema{
				MaxColumnID: 1,
				Columns:     []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic}},
			}))
			tx := NewTx(NewState(cat), "", DefaultTenantLayout(), TxOptions{})
			if _, err := execModelSQL(t, tx, cat, "INSERT INTO items (id, k) VALUES (1, $p1)", history.StringValue(tc.val)); !hasFail(err, FailInvalid) {
				t.Errorf("%s: INSERT = %v, want FailInvalid", tc.name, err)
			}
		}
	})

	// 3. HEADERS validation rules.
	t.Run("headers_rules", func(t *testing.T) {
		tooMany := make([]history.MapEntry, 65)
		for i := range tooMany {
			tooMany[i] = history.MapEntry{Key: history.StringValue(fmt.Sprintf("k%d", i)), Value: history.StringValue("v")}
		}
		for _, tc := range []struct {
			name string
			val  Value
		}{
			{"empty_name", history.MapValue(history.MapEntry{Key: history.StringValue(""), Value: history.StringValue("v")})},
			{"long_name", history.MapValue(history.MapEntry{Key: history.StringValue(strings.Repeat("a", 65)), Value: history.StringValue("v")})},
			{"uppercase_name", history.MapValue(history.MapEntry{Key: history.StringValue("Bad"), Value: history.StringValue("v")})},
			{"invalid_utf8_value", history.MapValue(history.MapEntry{Key: history.StringValue("ok"), Value: history.StringValue("\xff")})},
			{"too_many_headers", history.MapValue(tooMany...)},
			{"headers_over_16kib", history.MapValue(history.MapEntry{Key: history.StringValue("ok"), Value: history.StringValue(strings.Repeat("x", 16<<10))})},
		} {
			cat := NewCatalog(DefaultTenantLayout())
			hdrType, err := types.MapOf(types.Of(types.String), types.Of(types.String))
			if err != nil {
				t.Fatal(err)
			}
			tbl := &catalog.Table{
				ID: 1, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
				Columns: []catalog.Column{
					{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
					{ID: 2, Name: "h", Type: hdrType, Stage: catalog.StagePublic},
				},
				PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "_pkey", Columns: []catalog.ColumnID{1}},
				OnDeleteEmits: []catalog.OnDeleteEmit{{
					ID: 1, Name: "h1", Target: catalog.QueueTarget{ID: 2},
					TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "id"}},
					Headers: optExpr("h"), Stage: catalog.StagePublic,
				}},
			}
			_ = cat.PutTable("items", tbl)
			_ = cat.PutEvents("q", EventTable(2, catalog.EventSchema{
				MaxColumnID: 1,
				Columns:     []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic}},
			}))
			tx := NewTx(NewState(cat), "", DefaultTenantLayout(), TxOptions{})
			if _, err := execModelSQL(t, tx, cat, "INSERT INTO items (id, h) VALUES (1, $p1)", tc.val); !hasFail(err, FailInvalid) {
				t.Errorf("%s: INSERT = %v, want FailInvalid", tc.name, err)
			}
		}
	})

	// 4. Explicit target tenant-column mismatch returns errNotRun.
	t.Run("explicit_tenant_mismatch_not_run", func(t *testing.T) {
		layout := DefaultTenantLayout()
		wsType := typestest.Tenant(types.Of(types.String))
		cat := NewCatalog(layout)
		tbl := &catalog.Table{
			ID: 1, KeyVersion: catalog.KeyVersion1, MaxColumnID: 3, MaxConstraintID: 1,
			TenantColumn: 1, TenantType: ids.TenantTypeID(TenantType),
			Columns: []catalog.Column{
				{ID: 1, Name: "ws", Type: wsType, Stage: catalog.StagePublic},
				{ID: 2, Name: "other_ws", Type: wsType, Stage: catalog.StagePublic},
				{ID: 3, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
			},
			PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "_pkey", Columns: []catalog.ColumnID{3}},
			OnDeleteEmits: []catalog.OnDeleteEmit{{
				ID: 1, Name: "h_tn", Target: catalog.QueueTarget{ID: 2},
				TargetColumnIDs: []catalog.ColumnID{1, 2}, Values: []catalog.Expression{{SQL: "other_ws"}, {SQL: "id"}},
				Stage: catalog.StagePublic,
			}},
		}
		q := EventTable(2, catalog.EventSchema{
			MaxColumnID: 2, TenantColumn: 1, TenantType: ids.TenantTypeID(TenantType),
			Columns: []catalog.Column{
				{ID: 1, Name: "ws", Type: wsType, Stage: catalog.StagePublic},
				{ID: 2, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
			},
		})
		_ = cat.PutTable("items", tbl)
		_ = cat.PutEvents("q", q)
		tx := NewTx(NewState(cat), "t1", layout, TxOptions{})
		_, err := execModelSQL(t, tx, cat, "INSERT INTO items (other_ws, id) VALUES ('t2', 1)")
		if !NotRun(err) {
			t.Fatalf("explicit tenant mismatch = %v, want NotRun(err)", err)
		}
	})

	// 5. 1 MiB event cap and 64 MiB row_delete_writes cap return errNotRun.
	t.Run("size_caps_not_run", func(t *testing.T) {
		cat := NewCatalog(DefaultTenantLayout())
		tbl := &catalog.Table{
			ID: 1, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
			Columns: []catalog.Column{
				{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
				{ID: 2, Name: "pad", Type: types.Of(types.String), Stage: catalog.StagePublic},
			},
			PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "_pkey", Columns: []catalog.ColumnID{1}},
			OnDeleteEmits: []catalog.OnDeleteEmit{{
				ID: 1, Name: "h0", Target: catalog.QueueTarget{ID: 2},
				TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "pad"}},
				Stage: catalog.StagePublic,
			}},
		}
		_ = cat.PutTable("big", tbl)
		_ = cat.PutEvents("q", EventTable(2, catalog.EventSchema{
			MaxColumnID: 1,
			Columns:     []catalog.Column{{ID: 1, Name: "pad", Type: types.Of(types.String), Stage: catalog.StagePublic}},
		}))
		tx := NewTx(NewState(cat), "", DefaultTenantLayout(), TxOptions{})
		if _, err := execModelSQL(t, tx, cat, "INSERT INTO big (id, pad) VALUES (1, 'ok')"); err != nil {
			t.Errorf("small normal event = %v, want nil", err)
		}
		for _, tc := range []struct {
			name string
			size int
		}{
			{"exact_1MiB", 1 << 20},
			{"over_1MiB", (1 << 20) + 10},
		} {
			tx := NewTx(NewState(cat), "", DefaultTenantLayout(), TxOptions{})
			if _, err := execModelSQL(t, tx, cat, "INSERT INTO big (id, pad) VALUES (1, $p1)", history.StringValue(strings.Repeat("x", tc.size))); !NotRun(err) || !strings.Contains(err.Error(), "1 MiB") {
				t.Errorf("%s event = %v, want NotRun(err) for 1 MiB cap", tc.name, err)
			}
		}

		// 64 hooks × 950 KiB stays below the per-event NotRun threshold while
		// crossing the conservative 64 MiB row_delete_writes NotRun threshold.
		cat64 := NewCatalog(DefaultTenantLayout())
		tbl64 := &catalog.Table{
			ID: 1, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
			Columns: []catalog.Column{
				{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
				{ID: 2, Name: "pad", Type: types.Of(types.String), Stage: catalog.StagePublic},
			},
			PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "_pkey", Columns: []catalog.ColumnID{1}},
		}
		for i := range 64 {
			tbl64.OnDeleteEmits = append(tbl64.OnDeleteEmits, catalog.OnDeleteEmit{
				ID: ids.DeleteHookID(i + 1), Name: fmt.Sprintf("h%d", i), Target: catalog.QueueTarget{ID: 2},
				TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "pad"}},
				Stage: catalog.StagePublic,
			})
		}
		_ = cat64.PutTable("big64", tbl64)
		_ = cat64.PutEvents("q", EventTable(2, catalog.EventSchema{
			MaxColumnID: 1,
			Columns:     []catalog.Column{{ID: 1, Name: "pad", Type: types.Of(types.String), Stage: catalog.StagePublic}},
		}))
		tx64 := NewTx(NewState(cat64), "", DefaultTenantLayout(), TxOptions{})
		if _, err := execModelSQL(t, tx64, cat64, "INSERT INTO big64 (id, pad) VALUES (1, $p1)", history.StringValue(strings.Repeat("x", 950<<10))); !NotRun(err) || !strings.Contains(err.Error(), "64 MiB") {
			t.Errorf("near-cap 64 MiB row_delete_writes = %v, want NotRun(err) for 64 MiB cap", err)
		}
	})
}
