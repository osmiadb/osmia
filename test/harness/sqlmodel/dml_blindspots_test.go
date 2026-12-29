package sqlmodel_test

import (
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

const (
	idAutoSeq   catalog.ObjectID = 400
	idMapDocs   catalog.ObjectID = 401
	idTenUpsert catalog.ObjectID = 402
)

func autoSeqState(t *testing.T, colType types.Type) *sqlmodel.State {
	t.Helper()
	tbl := catalog.NewTable(idAutoSeq)
	k := must(tbl.AddColumn("k", types.Of(types.String)))
	n := must(tbl.AddColumn("n", colType))
	tbl.Columns[1].AutoIncrement = true
	must(tbl.AddColumn("v", nullable(t, types.Of(types.Int64))))
	if err := tbl.SetPrimaryKey("seq_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	must(tbl.AddUnique("seq_n", []catalog.ColumnID{n}))
	must(tbl.AddCheck("seq_v_ok", catalog.Expression{SQL: "v IS NULL OR v >= 0"}))
	c := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	if err := c.PutTable("seqs", tbl); err != nil {
		t.Fatal(err)
	}
	return sqlmodel.NewState(c)
}

func mapDocsState(t *testing.T) *sqlmodel.State {
	t.Helper()
	tbl := catalog.NewTable(idMapDocs)
	k := must(tbl.AddColumn("k", types.Of(types.Int64)))
	mapT := must(types.MapOf(types.Of(types.String), types.Of(types.Int64)))
	must(tbl.AddColumn("m", mapT))
	stT := must(types.StructOf([]types.Field{
		{Name: "label", Type: types.Of(types.String)},
		{Name: "attrs", Type: mapT},
	}))
	must(tbl.AddColumn("st", stT))
	if err := tbl.SetPrimaryKey("docs_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	c := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	if err := c.PutTable("docs", tbl); err != nil {
		t.Fatal(err)
	}
	return sqlmodel.NewState(c)
}

func tenantUpsertState(t *testing.T) *sqlmodel.State {
	t.Helper()
	tbl := catalog.NewTable(idTenUpsert)
	tenantType := types.NominalOf(
		types.NominalTarget{ID: ids.ObjectID(sqlmodel.TenantType), Schema: catalog.PublicName, Name: sqlmodel.TenantTypeName, IsTenant: true},
		types.Of(types.String),
	)
	g := must(tbl.AddColumn("g", tenantType))
	k := must(tbl.AddColumn("k", types.Of(types.Int64)))
	must(tbl.AddColumn("v", nullable(t, types.Of(types.Int64))))
	if err := tbl.SetPrimaryKey("tup_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	tbl.TenantColumn, tbl.TenantType = g, ids.TenantTypeID(sqlmodel.TenantType)
	c := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	if err := c.PutTable("tup", tbl); err != nil {
		t.Fatal(err)
	}
	return sqlmodel.NewState(c)
}

func TestDoUpdateAutoIncrementAndFloorInteractions(t *testing.T) {
	str, i64 := history.StringValue, history.Int64Value

	t.Run("changed DO UPDATE raises floor and detects low server number", func(t *testing.T) {
		st := autoSeqState(t, types.Of(types.Int64))
		if err := st.Put(idAutoSeq, []sqlmodel.Value{str("u1"), i64(1), i64(10)}); err != nil {
			t.Fatal(err)
		}
		seq := int64(1)
		tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{
			Number: func(_ *catalog.Table, _ int, _ []sqlmodel.Value) (sqlmodel.Value, bool, error) {
				seq++
				return i64(seq), true, nil
			},
		})
		// u1 takes candidate 2 (unused), updates n to 10 (raises floor to 10),
		// then i1 receives 3 from the buggy Number callback (<= floor 10).
		if _, err := exec(t, tx, st, "INSERT INTO seqs (k) VALUES ('u1'), ('i1') ON CONFLICT (k) DO UPDATE SET n = 10 RETURNING k, n"); err != nil {
			t.Fatalf("run: %v", err)
		}
		if len(tx.Wrong()) == 0 {
			t.Fatal("expected tx.Wrong to flag number 3 at or below raised DO UPDATE floor 10")
		}
	})

	t.Run("unchanged and failed DO UPDATE do not raise floor", func(t *testing.T) {
		st := autoSeqState(t, types.Of(types.Int64))
		if err := st.Put(idAutoSeq, []sqlmodel.Value{str("u1"), i64(10), i64(1)}); err != nil {
			t.Fatal(err)
		}
		seq := int64(1)
		tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{
			Number: func(_ *catalog.Table, _ int, _ []sqlmodel.Value) (sqlmodel.Value, bool, error) {
				seq++
				return i64(seq), true, nil
			},
		})
		// Unchanged DO UPDATE (n already 10) must not raise floor above 10.
		if _, err := exec(t, tx, st, "INSERT INTO seqs (k) VALUES ('u1'), ('i1') ON CONFLICT (k) DO UPDATE SET n = 10"); err != nil {
			t.Fatalf("unchanged DO UPDATE: %v", err)
		}
		if len(tx.Wrong()) != 0 {
			t.Fatalf("unchanged DO UPDATE wrongly flagged %v", tx.Wrong())
		}
		// Failed DO UPDATE (CHECK violation) in ON ROW ERROR SKIP must not raise floor.
		res, err := exec(t, tx, st, "INSERT INTO seqs (k) VALUES ('u1'), ('i2') ON CONFLICT (k) DO UPDATE SET n = 500, v = -1 ON ROW ERROR SKIP")
		if err != nil {
			t.Fatalf("skip failed DO UPDATE: %v", err)
		}
		if res.Outcomes.Failed[0] != sqlmodel.FailCheck {
			t.Fatalf("expected row 0 CHECK_VIOLATION, got %+v", res.Outcomes.Failed)
		}
		if len(tx.Wrong()) != 0 {
			t.Fatalf("failed DO UPDATE wrongly flagged %v", tx.Wrong())
		}
	})

	t.Run("MaxInt64 floor fails next auto row and leaves tx floor untouched on failure", func(t *testing.T) {
		st := autoSeqState(t, types.Of(types.Int64))
		if err := st.Put(idAutoSeq, []sqlmodel.Value{str("u1"), i64(1), i64(1)}); err != nil {
			t.Fatal(err)
		}
		tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
		if _, err := exec(t, tx, st, "INSERT INTO seqs (k) VALUES ('u1'), ('i1') ON CONFLICT (k) DO UPDATE SET n = $p1", i64(math.MaxInt64)); failsOf(err)&sqlmodel.FailRange == 0 {
			t.Fatalf("DO UPDATE to MaxInt64 followed by auto insert = %v, want VALUE_OUT_OF_RANGE", err)
		}
		if _, err := exec(t, tx, st, "INSERT INTO seqs (k) VALUES ('ok')"); err != nil {
			t.Fatalf("insert after failed MaxInt64 DO UPDATE should succeed: %v", err)
		}
	})

	t.Run("UINT64 MaxUint64 floor fails next auto row", func(t *testing.T) {
		st := autoSeqState(t, types.Of(types.Uint64))
		if err := st.Put(idAutoSeq, []sqlmodel.Value{str("u1"), history.Uint64Value(1), i64(1)}); err != nil {
			t.Fatal(err)
		}
		tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
		if _, err := exec(t, tx, st, "INSERT INTO seqs (k) VALUES ('u1'), ('i1') ON CONFLICT (k) DO UPDATE SET n = $p1", history.Uint64Value(math.MaxUint64)); failsOf(err)&sqlmodel.FailRange == 0 {
			t.Fatalf("UINT64 DO UPDATE to MaxUint64 followed by auto insert = %v, want VALUE_OUT_OF_RANGE", err)
		}
	})

	t.Run("UPDATE explicit raise persists floor across statements", func(t *testing.T) {
		st := autoSeqState(t, types.Of(types.Int64))
		if err := st.Put(idAutoSeq, []sqlmodel.Value{str("u1"), i64(1), i64(1)}); err != nil {
			t.Fatal(err)
		}
		tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
		if _, err := exec(t, tx, st, "UPDATE seqs SET n = $p1 WHERE k = 'u1'", i64(math.MaxInt64)); err != nil {
			t.Fatalf("UPDATE to MaxInt64: %v", err)
		}
		if _, err := exec(t, tx, st, "INSERT INTO seqs (k) VALUES ('after')"); failsOf(err)&sqlmodel.FailRange == 0 {
			t.Fatalf("insert after UPDATE to MaxInt64 = %v, want VALUE_OUT_OF_RANGE", err)
		}
	})

	t.Run("explicit zero does not raise floor", func(t *testing.T) {
		st := autoSeqState(t, types.Of(types.Int64))
		if err := st.Put(idAutoSeq, []sqlmodel.Value{str("u1"), i64(5), i64(1)}); err != nil {
			t.Fatal(err)
		}
		seq := int64(0)
		tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{
			Number: func(_ *catalog.Table, _ int, _ []sqlmodel.Value) (sqlmodel.Value, bool, error) {
				seq++
				return i64(seq), true, nil
			},
		})
		if _, err := exec(t, tx, st, "INSERT INTO seqs (k) VALUES ('u1'), ('i1') ON CONFLICT (k) DO UPDATE SET n = 0"); err != nil {
			t.Fatalf("DO UPDATE to 0: %v", err)
		}
		if len(tx.Wrong()) != 0 {
			t.Fatalf("DO UPDATE to 0 wrongly flagged %v", tx.Wrong())
		}
	})

	t.Run("DO UPDATE rejects tenant column", func(t *testing.T) {
		st := tenantUpsertState(t)
		_, err := sqlmodel.Bind(st.Catalog(), parse(t, "INSERT INTO tup (g, k) VALUES ('a', 1) ON CONFLICT (k) DO UPDATE SET g = 'b'"), nil)
		if !sqlmodel.NotRun(err) {
			t.Fatalf("Bind DO UPDATE SET tenant col = %v, want NotRunForm", err)
		}
	})

	t.Run("DO UPDATE moving a non-PK UNIQUE column succeeds", func(t *testing.T) {
		st := autoSeqState(t, types.Of(types.Int64))
		if err := st.Put(idAutoSeq, []sqlmodel.Value{str("u1"), i64(1), i64(1)}); err != nil {
			t.Fatal(err)
		}
		tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
		res, err := exec(t, tx, st, "INSERT INTO seqs (k, n) VALUES ('u1', 1) ON CONFLICT (n) DO UPDATE SET n = 42 RETURNING k, n")
		if err != nil {
			t.Fatalf("DO UPDATE moving UNIQUE col: %v", err)
		}
		if want := [][]sqlmodel.Value{{str("u1"), i64(42)}}; !reflect.DeepEqual(res.Rows, want) {
			t.Fatalf("RETURNING = %v, want %v", res.Rows, want)
		}
	})
}

func TestDoUpdateOptionalAssignmentsAndWhere(t *testing.T) {
	st := rulesState(t)
	i64, om, null := history.Int64Value, history.OmittedValue(), history.NullValue()
	if err := st.Put(idW, []sqlmodel.Value{i64(1), i64(10), i64(5), i64(20), null}); err != nil {
		t.Fatal(err)
	}

	// All OPTIONAL assignments omitted: matched=1, changed=0, zero writes, RETURNING old row.
	tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	res, err := exec(t, tx, st,
		"INSERT INTO w (k, x) VALUES ($p1, $p2) ON CONFLICT (k) DO UPDATE SET OPTIONAL x = $p3, OPTIONAL n = $p4 RETURNING k, x, n",
		i64(1), i64(99), om, om)
	if err != nil {
		t.Fatalf("all optional omitted: %v", err)
	}
	if res.MatchedCount != opt.Some[uint64](1) || res.ChangedCount != opt.Some[uint64](0) || len(res.Writes) != 0 {
		t.Fatalf("counts/writes = (m=%v c=%v w=%d), want (Some(1) Some(0) 0)", res.MatchedCount, res.ChangedCount, len(res.Writes))
	}
	if want := [][]sqlmodel.Value{{i64(1), i64(10), i64(5)}}; !reflect.DeepEqual(res.Rows, want) {
		t.Fatalf("RETURNING = %v, want %v", res.Rows, want)
	}

	// Duplicate target after all-optional omitted fails strict mode and skips in ON ROW ERROR SKIP.
	if _, err := exec(t, tx, st,
		"INSERT INTO w (k, x) VALUES (1, 10), (1, 20) ON CONFLICT (k) DO UPDATE SET OPTIONAL x = $p1", om); failsOf(err)&sqlmodel.FailRequest == 0 {
		t.Fatalf("duplicate after all-optional omitted strict = %v, want INVALID_REQUEST", err)
	}
	skip, err := exec(t, tx, st,
		"INSERT INTO w (k, x) VALUES (1, 10), (1, 20) ON CONFLICT (k) DO UPDATE SET OPTIONAL x = $p1 ON ROW ERROR SKIP RETURNING k", om)
	if err != nil {
		t.Fatalf("skip duplicate: %v", err)
	}
	if skip.Outcomes.Failed[1] != sqlmodel.FailUnique || skip.MatchedCount != opt.Some[uint64](1) || skip.ChangedCount != opt.Some[uint64](0) {
		t.Fatalf("skip outcomes = %+v", skip.Outcomes)
	}

	// All OPTIONAL omitted with WHERE FALSE: matched=0, changed=0.
	zero, err := exec(t, tx, st,
		"INSERT INTO w (k, x) VALUES (1, 10) ON CONFLICT (k) DO UPDATE SET OPTIONAL x = $p1 WHERE FALSE", om)
	if err != nil {
		t.Fatalf("all optional omitted WHERE false: %v", err)
	}
	if zero.MatchedCount != opt.Some[uint64](0) || zero.ChangedCount != opt.Some[uint64](0) {
		t.Fatalf("WHERE false counts = (m=%v c=%v), want (Some(0) Some(0))", zero.MatchedCount, zero.ChangedCount)
	}

	// Explicit NULL is NOT omitted: clears nullable column n.
	cleared, err := exec(t, tx, st,
		"INSERT INTO w (k, x) VALUES (1, 10) ON CONFLICT (k) DO UPDATE SET OPTIONAL n = $p1 RETURNING n", null)
	if err != nil {
		t.Fatalf("explicit NULL optional: %v", err)
	}
	if cleared.MatchedCount != opt.Some[uint64](1) || cleared.ChangedCount != opt.Some[uint64](1) || len(cleared.Writes) != 1 || !cleared.Rows[0][0].IsNull() {
		t.Fatalf("explicit NULL result = %+v rows=%v", cleared, cleared.Rows)
	}

	// Shared control param across WHERE and SET keeps both when given and omits both when absent.
	b := must(sqlmodel.Bind(st.Catalog(), parse(t,
		"INSERT INTO w (k, x) VALUES (1, 10) ON CONFLICT (k) DO UPDATE SET OPTIONAL x = $p1 WHERE OPTIONAL (w.x <> $p1)"), []sqlmodel.Value{i64(42)}))
	text, err := sqlmodel.Unparse(b, st.Catalog())
	if err != nil {
		t.Fatalf("Unparse: %v", err)
	}
	if text == "" {
		t.Fatal("empty Unparse")
	}
	applied, err := tx.Run(b)
	if err != nil {
		t.Fatalf("shared optional given: %v", err)
	}
	if applied.ChangedCount != opt.Some[uint64](1) {
		t.Fatalf("shared optional given changed = %v, want Some(1)", applied.ChangedCount)
	}

	// Resolving before Bind must clear Assignment.Optional so a shared control
	// parameter across SET OPTIONAL and WHERE OPTIONAL stays bindable and
	// unparses without OPTIONAL (matching both DO UPDATE and UPDATE paths).
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"do update resolve then bind", "INSERT INTO w (k, x) VALUES (1, 10) ON CONFLICT (k) DO UPDATE SET OPTIONAL x = $p1 WHERE OPTIONAL (w.x <> $p1)"},
		{"update resolve then bind", "UPDATE w SET OPTIONAL x = $p1 WHERE OPTIONAL (w.x <> $p1)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := []sqlmodel.Value{i64(42)}
			resolved, rerr := sqlmodel.Resolve(parse(t, tc.sql), params)
			if rerr != nil {
				t.Fatalf("Resolve: %v", rerr)
			}
			rb, berr := sqlmodel.Bind(st.Catalog(), resolved, params)
			if berr != nil {
				t.Fatalf("Bind after Resolve: %v", berr)
			}
			ut, uerr := sqlmodel.Unparse(rb, st.Catalog())
			if uerr != nil {
				t.Fatalf("Unparse: %v", uerr)
			}
			if strings.Contains(ut, "OPTIONAL") {
				t.Fatalf("Unparse retained OPTIONAL after Resolve: %q", ut)
			}
		})
	}

	// Control param validation: required param reused inside OPTIONAL and partial control group fail with INVALID_REQUEST.
	for _, tc := range []struct {
		name   string
		sql    string
		params []sqlmodel.Value
	}{
		{"required param in optional set", "INSERT INTO w (k, x) VALUES ($p1, 1) ON CONFLICT (k) DO UPDATE SET OPTIONAL x = $p1", []sqlmodel.Value{i64(1)}},
		{"partial control group", "INSERT INTO w (k, x) VALUES (1, 1) ON CONFLICT (k) DO UPDATE SET OPTIONAL x = $p1 + $p2", []sqlmodel.Value{i64(1), om}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sqlmodel.Bind(st.Catalog(), parse(t, tc.sql), tc.params)
			assertRefusal(t, err, reasons.InvalidRequest)
		})
	}
}

func TestWriteOrderBySwitchRefusedWithInvalidRequest(t *testing.T) {
	st := rulesState(t)
	for _, sql := range []string{
		"UPDATE w SET x = 1 ORDER BY SWITCH $p1 WHEN 'a' THEN k END",
		"DELETE FROM w ORDER BY SWITCH $p1 WHEN 'a' THEN k END",
	} {
		_, err := sqlmodel.Bind(st.Catalog(), parse(t, sql), []sqlmodel.Value{history.StringValue("a")})
		assertRefusal(t, err, reasons.InvalidRequest)
	}
}

func TestOrderByExpressionOutsideSelectList(t *testing.T) {
	snap := snapshot(t)
	st := state(t, snap)
	b := must(sqlmodel.Bind(snap, parse(t, "SELECT v FROM t ORDER BY k + 1 DESC"), nil))
	res, err := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	want := [][]sqlmodel.Value{{history.Int64Value(30)}, {history.NullValue()}, {history.Int64Value(10)}}
	if !reflect.DeepEqual(res.Rows, want) {
		t.Fatalf("rows = %v, want %v", res.Rows, want)
	}
}

func TestEmptyMapLiteralInTypedContexts(t *testing.T) {
	st := mapDocsState(t)
	tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	i64, str := history.Int64Value, history.StringValue
	stA := history.StructValue(str("a"), history.MapValue())
	stB := history.StructValue(str("b"), history.MapValue(history.MapEntry{Key: str("y"), Value: i64(9)}))

	if _, err := exec(t, tx, st, "INSERT INTO docs (k, m, st) VALUES (1, MAP[], $p1), (2, MAP['x' => 7], $p2)", stA, stB); err != nil {
		t.Fatalf("INSERT empty MAP[]: %v", err)
	}
	if _, err := exec(t, tx, st, "UPDATE docs SET m = MAP[] WHERE k = 2"); err != nil {
		t.Fatalf("UPDATE empty MAP[]: %v", err)
	}
	res, err := exec(t, tx, st, "SELECT k, m, CAST(MAP[] AS Map(STRING, INT64)) AS cm, CASE WHEN k = 1 THEN MAP[] ELSE MAP['z' => 1] END AS km FROM docs ORDER BY k")
	if err != nil {
		t.Fatalf("SELECT empty MAP[]: %v", err)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("got %d rows, want 2", len(res.Rows))
	}
	for i := range res.Rows {
		if res.Rows[i][1].Map == nil || len(*res.Rows[i][1].Map) != 0 {
			t.Errorf("row %d m = %+v, want empty map", i, res.Rows[i][1])
		}
		if res.Rows[i][2].Map == nil || len(*res.Rows[i][2].Map) != 0 {
			t.Errorf("row %d cm = %+v, want empty map", i, res.Rows[i][2])
		}
	}
	if res.Rows[0][3].Map == nil || len(*res.Rows[0][3].Map) != 0 {
		t.Errorf("row 0 CASE empty map = %+v, want empty map", res.Rows[0][3])
	}
	if res.Rows[1][3].Map == nil || len(*res.Rows[1][3].Map) != 1 || *(*res.Rows[1][3].Map)[0].Key.String != "z" {
		t.Errorf("row 1 CASE map = %+v, want {z:1}", res.Rows[1][3])
	}

	// Empty MAP[] in COALESCE and Nullable CAST.
	cRes, err := exec(t, tx, st, "SELECT COALESCE(NULL, MAP['a' => 1], MAP[]) AS c1, CAST(MAP[] AS Nullable(Map(STRING, INT64))) AS c2 FROM docs WHERE k = 1")
	if err != nil {
		t.Fatalf("COALESCE / Nullable CAST MAP[]: %v", err)
	}
	if cRes.Columns[1].Type.Kind() != types.Map || !cRes.Columns[1].Type.Nullable() {
		t.Fatalf("Nullable CAST column type = %s, want Nullable(Map(STRING, INT64))", cRes.Columns[1].Type)
	}
	if cRes.Rows[0][1].Map == nil || len(*cRes.Rows[0][1].Map) != 0 {
		t.Fatalf("Nullable CAST value = %+v, want empty map", cRes.Rows[0][1])
	}

	// DO UPDATE SET m = MAP[] works and detects no-op when already empty.
	up, err := exec(t, tx, st, "INSERT INTO docs (k, m, st) VALUES (1, MAP['a' => 1], $p1) ON CONFLICT (k) DO UPDATE SET m = MAP[]", stA)
	if err != nil {
		t.Fatalf("DO UPDATE empty MAP[]: %v", err)
	}
	if up.MatchedCount != opt.Some[uint64](1) || up.ChangedCount != opt.Some[uint64](0) {
		t.Fatalf("no-op DO UPDATE empty MAP[] counts = (m=%v c=%v), want (Some(1) Some(0))", up.MatchedCount, up.ChangedCount)
	}

	// Empty MAP[] compares symmetrically on both sides of IS [NOT] DISTINCT FROM, =, and <>.
	if _, err := exec(t, tx, st, "UPDATE docs SET m = MAP['x' => 7] WHERE k = 2"); err != nil {
		t.Fatalf("restore row 2 non-empty map: %v", err)
	}
	cmpRes, err := exec(t, tx, st,
		"SELECT k, MAP[] IS DISTINCT FROM m AS ld, m IS DISTINCT FROM MAP[] AS rd, MAP[] IS NOT DISTINCT FROM m AS ln, m IS NOT DISTINCT FROM MAP[] AS rn, MAP[] = m AS le, m = MAP[] AS re, MAP[] <> m AS lne, m <> MAP[] AS rne FROM docs ORDER BY k")
	if err != nil {
		t.Fatalf("symmetric empty MAP[] comparisons: %v", err)
	}
	// Row 1 (k=1) has m = MAP[]; Row 2 (k=2) has m = MAP['x' => 7].
	wantCmp := [][]sqlmodel.Value{
		{i64(1), history.BoolValue(false), history.BoolValue(false), history.BoolValue(true), history.BoolValue(true), history.BoolValue(true), history.BoolValue(true), history.BoolValue(false), history.BoolValue(false)},
		{i64(2), history.BoolValue(true), history.BoolValue(true), history.BoolValue(false), history.BoolValue(false), history.BoolValue(false), history.BoolValue(false), history.BoolValue(true), history.BoolValue(true)},
	}
	if !reflect.DeepEqual(cmpRes.Rows, wantCmp) {
		t.Fatalf("symmetric empty MAP[] comparisons = %v, want %v", cmpRes.Rows, wantCmp)
	}
}

func TestTypeOfPropagatesErrNotRun(t *testing.T) {
	st := mapDocsState(t)
	// Untyped empty MAP[] in SELECT list must propagate errNotRun instead of
	// silently leaving column type zero.
	if _, err := sqlmodel.Bind(st.Catalog(), parse(t, "SELECT MAP[] FROM docs"), nil); !sqlmodel.NotRun(err) {
		t.Fatalf("Bind untyped SELECT MAP[] = %v, want NotRunForm", err)
	}
	// Untyped empty MAP[] in GROUP BY key must propagate errNotRun through
	// typeOf's grouping-key loop instead of silently swallowing it.
	if _, err := sqlmodel.Bind(st.Catalog(), parse(t, "SELECT count(*) FROM docs GROUP BY MAP[]"), nil); !sqlmodel.NotRun(err) {
		t.Fatalf("Bind GROUP BY untyped MAP[] = %v, want NotRunForm", err)
	}
	// Same for unsupported cast inside GROUP BY key alongside a grouped item.
	if _, err := sqlmodel.Bind(st.Catalog(), parse(t, "SELECT count(*) FROM docs GROUP BY CAST(k AS STRING)"), nil); !sqlmodel.NotRun(err) {
		t.Fatalf("Bind GROUP BY unsupported CAST = %v, want NotRunForm", err)
	}
	// Typing ARRAY[...] and MAP[...] over column refs uses a nullFrame, so
	// binding must return their static types without failing on dummy NULLs.
	b, err := sqlmodel.Bind(st.Catalog(), parse(t, "SELECT ARRAY[k] AS a, MAP[st.label => k] AS m FROM docs"), nil)
	if err != nil {
		t.Fatalf("Bind ARRAY/MAP over columns: %v", err)
	}
	if got := b.Columns(); got[0].Type.Kind() != types.Array || got[1].Type.Kind() != types.Map {
		t.Fatalf("Bind ARRAY/MAP column types = %v, want Array and Map", got)
	}
}

func TestCastNominalType(t *testing.T) {
	cat := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	cat.PutType(sqlmodel.TenantTypeName, &catalog.NominalType{ID: ids.ObjectID(sqlmodel.TenantType), Base: types.Of(types.String), IsTenant: true})
	cat.PutType("other_s", &catalog.NominalType{ID: ids.ObjectID(sqlmodel.TenantType + 1), Base: types.Of(types.String)})
	dec41 := must(types.DecimalOf(4, 1))
	cat.PutType("nom_dec_4_1", &catalog.NominalType{ID: ids.ObjectID(sqlmodel.TenantType + 2), Base: dec41})
	tbl := catalog.NewTable(403)
	k := must(tbl.AddColumn("k", types.Of(types.Int64)))
	must(tbl.AddColumn("s", types.Of(types.String)))
	if err := tbl.SetPrimaryKey("nc_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	if err := cat.PutTable("nc", tbl); err != nil {
		t.Fatal(err)
	}
	st := sqlmodel.NewState(cat)
	if err := st.Put(403, []sqlmodel.Value{history.Int64Value(1), history.StringValue("ok-tenant")}); err != nil {
		t.Fatal(err)
	}
	if err := st.Put(403, []sqlmodel.Value{history.Int64Value(2), history.StringValue("BAD TENANT!")}); err != nil {
		t.Fatal(err)
	}
	tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	res, err := exec(t, tx, st, "SELECT CAST(s AS h_tenant) AS g FROM nc WHERE k = 1")
	if err != nil {
		t.Fatalf("valid CAST to h_tenant: %v", err)
	}
	if res.Columns[0].Type.Kind() != types.Nominal || *res.Rows[0][0].String != "ok-tenant" {
		t.Fatalf("got col=%s rows=%v, want nominal h_tenant 'ok-tenant'", res.Columns[0].Type, res.Rows)
	}
	if _, err := exec(t, tx, st, "SELECT CAST(s AS h_tenant) AS g FROM nc WHERE k = 2"); failsOf(err)&sqlmodel.FailInvalid == 0 {
		t.Fatalf("invalid tenant ID CAST = %v, want INVALID_VALUE", err)
	}
	// Parameter CAST to nominal tenant type must produce nominal type and validate tenant ID.
	pRes, err := exec(t, tx, st, "SELECT CAST($p1 AS h_tenant) AS g FROM nc WHERE k = 1", history.StringValue("ok-param"))
	if err != nil {
		t.Fatalf("valid param CAST to h_tenant: %v", err)
	}
	if pRes.Columns[0].Type.Kind() != types.Nominal || *pRes.Rows[0][0].String != "ok-param" {
		t.Fatalf("param CAST got col=%s rows=%v, want nominal h_tenant 'ok-param'", pRes.Columns[0].Type, pRes.Rows)
	}
	if _, err := exec(t, tx, st, "SELECT CAST($p1 AS h_tenant) AS g FROM nc WHERE k = 1", history.StringValue("BAD PARAM!")); failsOf(err)&sqlmodel.FailInvalid == 0 {
		t.Fatalf("invalid param tenant ID CAST = %v, want INVALID_VALUE", err)
	}
	// DECIMAL-backed nominal CAST must enforce base precision and scale.
	dRes, err := exec(t, tx, st, "SELECT CAST(123.4 AS nom_dec_4_1) AS d FROM nc WHERE k = 1")
	if err != nil {
		t.Fatalf("valid CAST to nom_dec_4_1: %v", err)
	}
	if dRes.Columns[0].Type.Kind() != types.Nominal || *dRes.Rows[0][0].Decimal != "123.4" {
		t.Fatalf("got col=%s rows=%v, want nominal nom_dec_4_1 123.4", dRes.Columns[0].Type, dRes.Rows)
	}
	if _, err := exec(t, tx, st, "SELECT CAST(12345.6 AS nom_dec_4_1) AS d FROM nc WHERE k = 1"); failsOf(err)&sqlmodel.FailRange == 0 {
		t.Fatalf("overflow precision CAST to nom_dec_4_1 = %v, want VALUE_OUT_OF_RANGE", err)
	}
	if _, err := exec(t, tx, st, "SELECT CAST(12.34 AS nom_dec_4_1) AS d FROM nc WHERE k = 1"); failsOf(err)&sqlmodel.FailRange == 0 {
		t.Fatalf("overflow scale CAST to nom_dec_4_1 = %v, want VALUE_OUT_OF_RANGE", err)
	}
	if _, err := sqlmodel.Bind(cat, parse(t, "SELECT CAST(CAST(s AS other_s) AS h_tenant) FROM nc"), nil); !sqlmodel.NotRun(err) {
		t.Fatalf("mismatched nominal CAST = %v, want NotRunForm", err)
	}
	if _, err := sqlmodel.Bind(cat, parse(t, "SELECT CAST(k AS h_tenant) FROM nc"), nil); !sqlmodel.NotRun(err) {
		t.Fatalf("mismatched base nominal CAST = %v, want NotRunForm", err)
	}
}

func twoAutoState(t *testing.T) *sqlmodel.State {
	t.Helper()
	const idTwo catalog.ObjectID = 404
	tbl := catalog.NewTable(idTwo)
	k := must(tbl.AddColumn("k", types.Of(types.String)))
	must(tbl.AddColumn("a", types.Of(types.Int64)))
	tbl.Columns[1].AutoIncrement = true
	must(tbl.AddColumn("b", types.Of(types.Int64)))
	tbl.Columns[2].AutoIncrement = true
	if err := tbl.SetPrimaryKey("two_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	c := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	if err := c.PutTable("two", tbl); err != nil {
		t.Fatal(err)
	}
	return sqlmodel.NewState(c)
}

func TestMultiAutoIncrementFloorsAndGapCounting(t *testing.T) {
	i64 := history.Int64Value

	t.Run("explicit column B raises floor even when column A is numbered", func(t *testing.T) {
		st := twoAutoState(t)
		tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
		if _, err := exec(t, tx, st, "INSERT INTO two (k, b) VALUES ('x', $p1)", i64(math.MaxInt64)); err != nil {
			t.Fatalf("insert explicit MaxInt64 on b: %v", err)
		}
		if _, err := exec(t, tx, st, "INSERT INTO two (k, a) VALUES ('y', 5)"); failsOf(err)&sqlmodel.FailRange == 0 {
			t.Fatalf("insert omitting b after b=MaxInt64 = %v, want VALUE_OUT_OF_RANGE", err)
		}
	})

	t.Run("FailRange on column B keeps column A taken number in gap count", func(t *testing.T) {
		st := twoAutoState(t)
		seqA, seqB := int64(10), int64(10)
		var unusedCols []int
		tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{
			Number: func(_ *catalog.Table, pos int, _ []sqlmodel.Value) (sqlmodel.Value, bool, error) {
				if pos == 1 {
					seqA++
					return i64(seqA), true, nil
				}
				seqB++
				return i64(seqB), true, nil
			},
			Unused: func(_ *catalog.Table, pos int, _ []sqlmodel.Value) {
				unusedCols = append(unusedCols, pos)
			},
		})
		if _, err := exec(t, tx, st, "INSERT INTO two (k, a, b) VALUES ('u', 1, 1)"); err != nil {
			t.Fatalf("seed u: %v", err)
		}
		// Single statement: row 0 writes 'first' (a=11, HasLast=true), row 1 conflicts on 'u'
		// (takes a=12 unused -> Gaps=1, takes b=12 unused, updates b=MaxInt64 -> raises stmtFloors[b]),
		// row 2 omits both (takes a=13 unused -> Gaps=2, hits FailRange on b without numbering b).
		sRes, err := exec(t, tx, st,
			"INSERT INTO two (k) VALUES ('first'), ('u'), ('y') ON CONFLICT (k) DO UPDATE SET b = $p1 ON ROW ERROR SKIP", i64(math.MaxInt64))
		if err != nil {
			t.Fatalf("single-stmt multi-auto skip: %v", err)
		}
		if sRes.Outcomes.Failed[2] != sqlmodel.FailRange {
			t.Fatalf("row 2 outcome = %+v, want FailRange", sRes.Outcomes.Failed)
		}
		// Row 1 ('u') took unused numbers on both columns a and b before conflicting;
		// row 2 ('y') took an unused number only on column a before hitting FailRange on b.
		if !slices.Equal(unusedCols, []int{1, 2, 1}) {
			t.Fatalf("unused cols = %v, want [1 2 1]", unusedCols)
		}
		var gapA, gapB sqlmodel.NumberGap
		for c, g := range tx.Gaps() {
			if c.Column == 2 {
				gapA = g
			}
			if c.Column == 3 {
				gapB = g
			}
		}
		if !gapA.HasLast || *gapA.Last.Int64 != 11 || gapA.Gaps != 2 || gapB.Gaps != 1 {
			t.Fatalf("gaps = (a:%+v b:%+v), want (a.HasLast=true a.Last=11 a.Gaps=2 b.Gaps=1)", gapA, gapB)
		}
		if len(tx.Wrong()) != 0 {
			t.Fatalf("unexpected wrong: %v", tx.Wrong())
		}
	})
}

func TestNumberBelowRaisedFloorFlagsWrong(t *testing.T) {
	i64 := history.Int64Value

	t.Run("cross-statement plain INSERT equal to tx floor", func(t *testing.T) {
		st := twoAutoState(t)
		tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{
			Number: func(_ *catalog.Table, pos int, _ []sqlmodel.Value) (sqlmodel.Value, bool, error) {
				if pos == 1 {
					return i64(10), true, nil
				}
				return i64(1), true, nil
			},
		})
		if _, err := exec(t, tx, st, "INSERT INTO two (k, a, b) VALUES ('a', 10, 1)"); err != nil {
			t.Fatalf("explicit insert raising floor to 10: %v", err)
		}
		if _, err := exec(t, tx, st, "INSERT INTO two (k, b) VALUES ('b', 2)"); err != nil {
			t.Fatalf("auto insert: %v", err)
		}
		if len(tx.Wrong()) == 0 {
			t.Fatal("expected tx.Wrong to flag cross-statement number 10 equal to raised floor 10")
		}
	})

	t.Run("intra-statement DO UPDATE below stmt floor", func(t *testing.T) {
		st := autoSeqState(t, types.Of(types.Int64))
		if err := st.Put(idAutoSeq, []sqlmodel.Value{history.StringValue("u1"), i64(1), i64(1)}); err != nil {
			t.Fatal(err)
		}
		calls := 0
		tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{
			Number: func(_ *catalog.Table, _ int, _ []sqlmodel.Value) (sqlmodel.Value, bool, error) {
				calls++
				if calls == 1 {
					return i64(2), true, nil
				}
				return i64(9), true, nil
			},
		})
		if _, err := exec(t, tx, st, "INSERT INTO seqs (k) VALUES ('u1'), ('i1') ON CONFLICT (k) DO UPDATE SET n = 10"); err != nil {
			t.Fatalf("do update + auto insert: %v", err)
		}
		if len(tx.Wrong()) == 0 {
			t.Fatal("expected tx.Wrong to flag intra-statement number 9 below raised stmtFloor 10")
		}
	})

	t.Run("intra-statement DO UPDATE equal to stmt floor", func(t *testing.T) {
		st := twoAutoState(t)
		if err := st.Put(404, []sqlmodel.Value{history.StringValue("u1"), i64(1), i64(1)}); err != nil {
			t.Fatal(err)
		}
		calls := 0
		tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{
			Number: func(_ *catalog.Table, pos int, _ []sqlmodel.Value) (sqlmodel.Value, bool, error) {
				if pos == 1 {
					calls++
					if calls == 1 {
						return i64(2), true, nil
					}
					return i64(10), true, nil
				}
				return i64(1), true, nil
			},
		})
		if _, err := exec(t, tx, st, "INSERT INTO two (k) VALUES ('u1'), ('i1') ON CONFLICT (k) DO UPDATE SET a = 10"); err != nil {
			t.Fatalf("do update + auto insert: %v", err)
		}
		if len(tx.Wrong()) == 0 {
			t.Fatal("expected tx.Wrong to flag intra-statement number 10 equal to raised stmtFloor 10")
		}
	})
}

func TestSharedComparatorsNaNNegZeroCollationAndTuples(t *testing.T) {
	negZero := history.Float64Value(math.Copysign(0, -1))
	posZero := history.Float64Value(0)
	nan := history.Float64Value(math.NaN())
	null := history.NullValue()

	// -0.0 and 0.0 compare equal and have equal SortOrder and SameStoredValue.
	if c, err := sqlmodel.SortOrder(negZero, posZero, false, false); err != nil || c != 0 {
		t.Fatalf("SortOrder(-0.0, 0.0) = %d, %v, want 0", c, err)
	}
	if !sqlmodel.SameStoredValue(negZero, posZero) {
		t.Fatal("SameStoredValue(-0.0, 0.0) = false, want true")
	}

	// NaN orders deterministically via cmp.Compare: NaN == NaN, NaN < -Inf < 0.
	if c, err := sqlmodel.SortOrder(nan, nan, false, false); err != nil || c != 0 {
		t.Fatalf("SortOrder(NaN, NaN) = %d, %v, want 0", c, err)
	}
	if c, err := sqlmodel.SortOrder(nan, history.Float64Value(math.Inf(-1)), false, false); err != nil || c >= 0 {
		t.Fatalf("SortOrder(NaN, -Inf) = %d, %v, want < 0", c, err)
	}
	if c, err := sqlmodel.SortOrder(nan, history.Float64Value(math.Inf(-1)), true, false); err != nil || c <= 0 {
		t.Fatalf("SortOrder(NaN, -Inf, desc) = %d, %v, want > 0", c, err)
	}

	// NULL placement works in both directions.
	if c, err := sqlmodel.SortOrder(null, posZero, false, true); err != nil || c >= 0 {
		t.Fatalf("NULLS FIRST = %d, %v, want < 0", c, err)
	}
	if c, err := sqlmodel.SortOrder(null, posZero, true, false); err != nil || c <= 0 {
		t.Fatalf("NULLS LAST desc = %d, %v, want > 0", c, err)
	}

	// String collation uses UTF-8 byte order (uppercase before lowercase, prefix before NUL-extended).
	if c, err := sqlmodel.SortOrder(history.StringValue("B"), history.StringValue("a"), false, false); err != nil || c >= 0 {
		t.Fatalf("SortOrder(\"B\", \"a\") = %d, %v, want < 0", c, err)
	}
	if c, err := sqlmodel.SortOrder(history.StringValue("b"), history.StringValue("b\x00"), false, false); err != nil || c >= 0 {
		t.Fatalf("SortOrder(\"b\", \"b\\x00\") = %d, %v, want < 0", c, err)
	}
	if c, err := sqlmodel.SortOrder(history.StringValue("b"), history.StringValue("b\x00"), true, false); err != nil || c <= 0 {
		t.Fatalf("SortOrder(\"b\", \"b\\x00\", desc) = %d, %v, want > 0", c, err)
	}

	// CompareTuples orders lexicographically with NULL placement and length tiebreak.
	a := []sqlmodel.Value{history.StringValue("a"), null}
	b := []sqlmodel.Value{history.StringValue("a"), history.Int64Value(1)}
	if c, err := sqlmodel.CompareTuples(a, b, false, true); err != nil || c >= 0 {
		t.Fatalf("CompareTuples nullsFirst = %d, %v, want < 0", c, err)
	}
	if c, err := sqlmodel.CompareTuples(a, b, false, false); err != nil || c <= 0 {
		t.Fatalf("CompareTuples nullsLast = %d, %v, want > 0", c, err)
	}
	if c, err := sqlmodel.CompareTuples([]sqlmodel.Value{history.StringValue("a")}, a, false, true); err != nil || c >= 0 {
		t.Fatalf("CompareTuples prefix length = %d, %v, want < 0", c, err)
	}

	// SameStoredValues enforces length and JSON text distinction.
	j1, j10 := history.JSONValue(`{"a":1}`), history.JSONValue(`{"a":1.0}`)
	if sqlmodel.SameStoredValues([]sqlmodel.Value{j1}, []sqlmodel.Value{j10}) {
		t.Fatal("SameStoredValues treated JSON 1 and 1.0 as equal")
	}
	if !sqlmodel.SameStoredValues([]sqlmodel.Value{negZero, j1}, []sqlmodel.Value{posZero, history.JSONValue(`{"a": 1}`)}) {
		t.Fatal("SameStoredValues rejected equivalent (-0.0, whitespace-normalized JSON)")
	}
	if sqlmodel.SameStoredValues([]sqlmodel.Value{posZero}, []sqlmodel.Value{posZero, posZero}) {
		t.Fatal("SameStoredValues accepted tuples of different lengths")
	}

	// ResultSet normalizes -0.0 and sorts unordered rows canonically.
	r1 := sqlmodel.ResultSet([][]sqlmodel.Value{{history.StringValue("b\x00"), negZero}, {history.StringValue("b"), posZero}})
	r2 := sqlmodel.ResultSet([][]sqlmodel.Value{{history.StringValue("b"), negZero}, {history.StringValue("b\x00"), posZero}})
	if !slices.Equal(r1, r2) {
		t.Fatalf("ResultSet mismatch: %v vs %v", r1, r2)
	}
	if _, err := sqlmodel.CompareTuples([]sqlmodel.Value{j1}, []sqlmodel.Value{j10}, false, true); err == nil {
		t.Fatal("CompareTuples accepted unordered JSON values")
	}
}

func analyticsProbeState(t *testing.T) *sqlmodel.State {
	t.Helper()
	tbl := catalog.NewTable(405)
	id := must(tbl.AddColumn("id", types.Of(types.Int64)))
	must(tbl.AddColumn("at", types.Of(types.Timestamp)))
	must(tbl.AddColumn("n", types.Of(types.Int64)))
	must(tbl.AddColumn("f", types.Of(types.Float64)))
	if err := tbl.SetPrimaryKey("an_probe_pk", []catalog.ColumnID{id}); err != nil {
		t.Fatal(err)
	}
	c := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	if err := c.PutTable("an_probe", tbl); err != nil {
		t.Fatal(err)
	}
	st := sqlmodel.NewState(c)
	if err := st.Put(405, []sqlmodel.Value{
		history.Int64Value(1),
		history.TimestampValue(1774483200, 0),
		history.Int64Value(5),
		history.Float64Value(2.5),
	}); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestTypeOfSkipsRuntimeValidationForRefusalProbes(t *testing.T) {
	st := analyticsProbeState(t)
	from := history.TimestampValue(1774483200, 0)
	to := history.TimestampValue(1774483200+86400, 0)
	iv30m := sqlmodel.IntervalValue(must(timeval.ParseInterval("30 minutes")))
	sel := "SELECT date_trunc('hour', e.at, 'UTC') AS b, count(*) AS c FROM an_probe AS e GROUP BY b FILL FROM $p1 TO $p2 "
	tb := "SELECT time_bucket(INTERVAL '1 hour', e.at) AS b, count(*) AS c FROM an_probe AS e GROUP BY b FILL FROM $p1 TO $p2 "

	// Every request(...) refusal shape from analytics_load.go binds cleanly and
	// is refused by sqlmodel.Fill with INVALID_REQUEST.
	for _, tc := range []struct {
		name   string
		sql    string
		params []sqlmodel.Value
	}{
		{"mismatched step unit", sel + "STEP '1 day' TIME ZONE 'UTC'", []sqlmodel.Value{from, to}},
		{"missing fill time zone", sel + "STEP '1 hour'", []sqlmodel.Value{from, to}},
		{"mismatched fill time zone", sel + "STEP '1 hour' TIME ZONE 'Europe/London'", []sqlmodel.Value{from, to}},
		{"time_bucket with time zone", tb + "STEP '1 hour' TIME ZONE 'UTC'", []sqlmodel.Value{from, to}},
		{"time_bucket unit step with time zone", tb + "STEP 1h TIME ZONE 'UTC'", []sqlmodel.Value{from, to}},
		{"time_bucket mismatched width", "SELECT time_bucket($p3, e.at) AS b, count(*) AS c FROM an_probe AS e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour'", []sqlmodel.Value{from, to, iv30m}},
		{"fill without trunc or bucket", "SELECT e.at AS b, count(*) AS c FROM an_probe AS e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour'", []sqlmodel.Value{from, to}},
	} {
		t.Run("request/"+tc.name, func(t *testing.T) {
			stmt := parse(t, tc.sql)
			if _, err := sqlmodel.Bind(st.Catalog(), stmt, tc.params); err != nil {
				t.Fatalf("Bind failed: %v", err)
			}
			fails, ok, err := sqlmodel.Fill(stmt.(*syntax.Query).Selects[0], tc.params)
			if err != nil || ok || fails&sqlmodel.FailRequest == 0 {
				t.Fatalf("Fill = (fails=%s ok=%t err=%v), want FailRequest", fails, ok, err)
			}
		})
	}

	// Every query(...) refusal shape from analytics_load.go binds cleanly (no
	// NotRunForm during typeOf) and fails Run with the expected reason.
	for _, tc := range []struct {
		name   string
		sql    string
		params []sqlmodel.Value
		want   sqlmodel.Failures
	}{
		{"step 2 hours", sel + "STEP '2 hours' TIME ZONE 'UTC'", []sqlmodel.Value{from, to}, sqlmodel.FailInvalid},
		{"to before from", sel + "STEP '1 hour' TIME ZONE 'UTC'", []sqlmodel.Value{to, from}, sqlmodel.FailInvalid},
		{"null from", sel + "STEP '1 hour' TIME ZONE 'UTC'", []sqlmodel.Value{history.NullValue(), to}, sqlmodel.FailInvalid},
		{"invalid zone param", "SELECT date_trunc('hour', e.at, $p3) AS b, count(*) AS c FROM an_probe AS e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE $p3", []sqlmodel.Value{from, to, history.StringValue("Mars/Olympus_Mons")}, sqlmodel.FailInvalid},
		{"null zone param", "SELECT date_trunc('hour', e.at, $p3) AS b, count(*) AS c FROM an_probe AS e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE $p3", []sqlmodel.Value{from, to, history.NullValue()}, sqlmodel.FailInvalid},
		{"negative step", tb + "STEP '-1 hour'", []sqlmodel.Value{from, to}, sqlmodel.FailInvalid},
		{"negative unit step", tb + "STEP -1h", []sqlmodel.Value{from, to}, sqlmodel.FailInvalid},
		{"zero unit step", tb + "STEP 0s", []sqlmodel.Value{from, to}, sqlmodel.FailInvalid},
		{"sub-microsecond unit step", tb + "STEP 0.1us", []sqlmodel.Value{from, to}, sqlmodel.FailInvalid},
		{"overflow unit step", tb + "STEP 315576000001s", []sqlmodel.Value{from, to}, sqlmodel.FailRange},
		{"underflow unit step", tb + "STEP -315576000001s", []sqlmodel.Value{from, to}, sqlmodel.FailRange},
		{"overflow string step", tb + "STEP '315576000001 seconds'", []sqlmodel.Value{from, to}, sqlmodel.FailRange},
		{"approx_percentile above 1", "SELECT approx_percentile(e.f, 1.5) AS q FROM an_probe AS e", nil, sqlmodel.FailRange},
		{"approx_percentile below 0", "SELECT approx_percentile(e.f, -0.1) AS q FROM an_probe AS e", nil, sqlmodel.FailRange},
		{"approx_percentile size fractional byte", "SELECT approx_percentile(e.f, 0.5B) AS q FROM an_probe AS e", nil, sqlmodel.FailInvalid},
		{"approx_percentile size above 1", "SELECT approx_percentile(e.f, 2B) AS q FROM an_probe AS e", nil, sqlmodel.FailRange},
		{"coalesce invalid zone fill", "SELECT COALESCE(date_trunc('hour', e.at, $p3), e.at) AS b, count(*) AS c FROM an_probe AS e GROUP BY date_trunc('hour', e.at, $p3) FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE $p3", []sqlmodel.Value{from, to, history.StringValue("Mars/Olympus_Mons")}, sqlmodel.FailInvalid},
		{"coalesce approx_percentile above 1", "SELECT COALESCE(approx_percentile(e.f, 1.5), 0.5) AS q FROM an_probe AS e", nil, sqlmodel.FailRange},
	} {
		t.Run("query/"+tc.name, func(t *testing.T) {
			b, err := sqlmodel.Bind(st.Catalog(), parse(t, tc.sql), tc.params)
			if err != nil {
				t.Fatalf("Bind failed: %v", err)
			}
			_, err = sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b)
			if failsOf(err)&tc.want == 0 {
				t.Fatalf("Run = %v, want %s", err, tc.want)
			}
		})
	}

	// Time and percentile functions infer their static result types without
	// failing or panicking on runtime-invalid arguments during Bind; runtime
	// execution still reports NotRunForm where the model does not run them.
	for _, tc := range []struct {
		name   string
		sql    string
		params []sqlmodel.Value
		want   types.Kind
	}{
		{"date_trunc literal invalid zone", "SELECT date_trunc('hour', TIMESTAMP '2026-01-01T00:00:00Z', 'Mars/Olympus_Mons') FROM an_probe AS e", nil, types.Timestamp},
		{"date_trunc literal with param invalid zone", "SELECT date_trunc('hour', TIMESTAMP '2026-01-01T00:00:00Z', $p1) FROM an_probe AS e", []sqlmodel.Value{history.StringValue("Mars/Olympus_Mons")}, types.Timestamp},
		{"date_part literal with param invalid zone", "SELECT date_part('hour', TIMESTAMP '2026-01-01T00:00:00Z', $p1) FROM an_probe AS e", []sqlmodel.Value{history.StringValue("Mars/Olympus_Mons")}, types.Int64},
		{"date_trunc col with null zone", "SELECT date_trunc('hour', e.at, $p1) FROM an_probe AS e", []sqlmodel.Value{history.NullValue()}, types.Timestamp},
		{"to_date literal invalid zone", "SELECT to_date(TIMESTAMP '2026-01-01T00:00:00Z', 'Mars/Olympus_Mons') FROM an_probe AS e", nil, types.Date},
		{"to_timestamp skipped midnight", "SELECT to_timestamp(DATE '2011-12-30', 'Pacific/Apia') FROM an_probe AS e", nil, types.Timestamp},
		{"parse_timestamp year 0000", "SELECT parse_timestamp('0000-01-01', 'UTC') FROM an_probe AS e", nil, types.Timestamp},
		{"parse_timestamp invalid zone", "SELECT parse_timestamp('2026-01-01', 'Mars/Olympus_Mons') FROM an_probe AS e", nil, types.Timestamp},
		{"percentile out of range", "SELECT percentile(e.n, 1.5) FROM an_probe AS e", nil, types.Float64},
	} {
		t.Run("typing/"+tc.name, func(t *testing.T) {
			b, err := sqlmodel.Bind(st.Catalog(), parse(t, tc.sql), tc.params)
			if err != nil {
				t.Fatalf("Bind failed: %v", err)
			}
			if got := b.Columns()[0].Type.Kind(); got != tc.want {
				t.Fatalf("column kind = %s, want %s", got, tc.want)
			}
			if _, err := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b); !sqlmodel.NotRun(err) {
				t.Fatalf("Run = %v, want NotRunForm", err)
			}
		})
	}
	// time_bucket with a negative literal interval binds to TIMESTAMP and fails Run with FailInvalid.
	tbBind, err := sqlmodel.Bind(st.Catalog(), parse(t, "SELECT time_bucket(INTERVAL '-1 hour', TIMESTAMP '2026-01-01T00:00:00Z') FROM an_probe AS e"), nil)
	if err != nil {
		t.Fatalf("Bind negative time_bucket failed: %v", err)
	}
	if got := tbBind.Columns()[0].Type.Kind(); got != types.Timestamp {
		t.Fatalf("time_bucket column kind = %s, want TIMESTAMP", got)
	}
	if _, err := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(tbBind); failsOf(err)&sqlmodel.FailInvalid == 0 {
		t.Fatalf("Run negative time_bucket = %v, want %s", err, sqlmodel.FailInvalid)
	}

	// Unsupported STEP forms return NotRunForm even when TIME ZONE is also present.
	for _, tc := range []struct {
		name   string
		step   string
		params []sqlmodel.Value
	}{
		{"param step with time zone", "STEP $p3 TIME ZONE 'UTC'", []sqlmodel.Value{from, to, history.StringValue("1 hour")}},
		{"int step with time zone", "STEP 1 TIME ZONE 'UTC'", []sqlmodel.Value{from, to}},
	} {
		t.Run("fill/"+tc.name, func(t *testing.T) {
			stmt := parse(t, tb+tc.step)
			if _, _, err := sqlmodel.Fill(stmt.(*syntax.Query).Selects[0], tc.params); !sqlmodel.NotRun(err) {
				t.Fatalf("Fill(%s) err = %v, want NotRunForm", tc.step, err)
			}
		})
	}

	// Both percentile and approx_percentile accept LiteralSize arguments.
	for _, tc := range []struct {
		name string
		sql  string
		want float64
	}{
		{"percentile 1B", "SELECT percentile(e.n, 1B) AS q FROM an_probe AS e", 5},
		{"approx_percentile 1B", "SELECT approx_percentile(e.f, 1B) AS q FROM an_probe AS e", 2.5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := sqlmodel.Bind(st.Catalog(), parse(t, tc.sql), nil)
			if err != nil {
				t.Fatalf("Bind(%s) failed: %v", tc.sql, err)
			}
			res, err := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b)
			if err != nil {
				t.Fatalf("Run(%s) failed: %v", tc.sql, err)
			}
			if got := *res.Rows[0][0].Float64; got != tc.want {
				t.Fatalf("%s = %v, want %v", tc.sql, got, tc.want)
			}
		})
	}
}

func TestTypeOfDoesNotShortCircuitLaterArms(t *testing.T) {
	st := analyticsProbeState(t)
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"case date_trunc date", "SELECT CASE WHEN date_trunc('month', DATE '2026-01-01') = DATE '2026-01-02' THEN 1 WHEN date_part('millennium', e.at, 'UTC') = 1 THEN 2 ELSE 3 END FROM an_probe AS e"},
		{"case date_trunc timestamp", "SELECT CASE WHEN date_trunc('hour', e.at, 'UTC') = TIMESTAMP '2026-01-01T00:00:00Z' THEN 1 WHEN date_part('millennium', e.at, 'UTC') = 1 THEN 2 ELSE 3 END FROM an_probe AS e"},
		{"case date_part", "SELECT CASE WHEN date_part('hour', e.at, 'UTC') = 0 THEN 1 WHEN date_part('millennium', e.at, 'UTC') = 1 THEN 2 ELSE 3 END FROM an_probe AS e"},
		{"case to_date", "SELECT CASE WHEN to_date(e.at, 'UTC') = DATE '2026-01-01' THEN 1 WHEN date_part('millennium', e.at, 'UTC') = 1 THEN 2 ELSE 3 END FROM an_probe AS e"},
		{"case to_timestamp", "SELECT CASE WHEN to_timestamp(DATE '2026-01-01', 'UTC') = TIMESTAMP '2026-01-01T00:00:00Z' THEN 1 WHEN date_part('millennium', e.at, 'UTC') = 1 THEN 2 ELSE 3 END FROM an_probe AS e"},
		{"case parse_timestamp", "SELECT CASE WHEN parse_timestamp('2026-01-01', 'UTC') = TIMESTAMP '2026-01-01T00:00:00Z' THEN 1 WHEN date_part('millennium', e.at, 'UTC') = 1 THEN 2 ELSE 3 END FROM an_probe AS e"},
		{"case add_months", "SELECT CASE WHEN add_months(DATE '2026-01-01', 1) = DATE '2026-02-01' THEN 1 WHEN date_part('millennium', e.at, 'UTC') = 1 THEN 2 ELSE 3 END FROM an_probe AS e"},
		{"case time_bucket", "SELECT CASE WHEN time_bucket(INTERVAL '1 hour', e.at) = TIMESTAMP '2026-01-01T00:00:00Z' THEN 1 WHEN date_part('millennium', e.at, 'UTC') = 1 THEN 2 ELSE 3 END FROM an_probe AS e"},
		{"case coalesce percentile", "SELECT CASE WHEN COALESCE(percentile(e.n, 0.5), 1.5) = 0.0 THEN 1 WHEN date_part('millennium', e.at, 'UTC') = 1 THEN 2 ELSE 3 END FROM an_probe AS e"},
		{"case in approx_percentile", "SELECT CASE WHEN approx_percentile(e.f, 0.5) IN (0.0, 1.0) THEN 1 WHEN date_part('millennium', e.at, 'UTC') = 1 THEN 2 ELSE 3 END FROM an_probe AS e"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sqlmodel.Bind(st.Catalog(), parse(t, tc.sql), nil)
			if !sqlmodel.NotRun(err) || !strings.Contains(err.Error(), "millennium") {
				t.Fatalf("Bind(%s) = %v, want NotRunForm for millennium", tc.sql, err)
			}
		})
	}
}
