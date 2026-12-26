package sqlmodel

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
