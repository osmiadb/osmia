package sqlmodel_test

import (
	"math"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
	c := sqlmodel.NewCatalog()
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
	c := sqlmodel.NewCatalog()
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
	c := sqlmodel.NewCatalog()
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
		tx := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{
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
		tx := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{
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
		tx := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{})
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
		tx := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{})
		if _, err := exec(t, tx, st, "INSERT INTO seqs (k) VALUES ('u1'), ('i1') ON CONFLICT (k) DO UPDATE SET n = $p1", history.Uint64Value(math.MaxUint64)); failsOf(err)&sqlmodel.FailRange == 0 {
			t.Fatalf("UINT64 DO UPDATE to MaxUint64 followed by auto insert = %v, want VALUE_OUT_OF_RANGE", err)
		}
	})

	t.Run("UPDATE explicit raise persists floor across statements", func(t *testing.T) {
		st := autoSeqState(t, types.Of(types.Int64))
		if err := st.Put(idAutoSeq, []sqlmodel.Value{str("u1"), i64(1), i64(1)}); err != nil {
			t.Fatal(err)
		}
		tx := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{})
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
		tx := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{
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
		tx := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{})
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
	tx := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{})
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
	res, err := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{}).Run(b)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	want := [][]sqlmodel.Value{{history.Int64Value(30)}, {history.NullValue()}, {history.Int64Value(10)}}
	if !reflect.DeepEqual(res.Rows, want) {
		t.Fatalf("rows = %v, want %v", res.Rows, want)
	}
	// Bound.Order reports an error that is NOT errNotRun when ORDER BY refers
	// to an expression outside the result columns.
	if _, err := b.Order(); err == nil || sqlmodel.NotRun(err) {
		t.Fatalf("b.Order() = %v, want non-NotRun error", err)
	}
}

func TestEmptyMapLiteralInTypedContexts(t *testing.T) {
	st := mapDocsState(t)
	tx := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{})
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
	cat := sqlmodel.NewCatalog()
	cat.PutType(sqlmodel.TenantTypeName, &catalog.NominalType{ID: ids.ObjectID(sqlmodel.TenantType), Base: types.Of(types.String), IsTenant: true})
	cat.PutType("other_s", &catalog.NominalType{ID: ids.ObjectID(sqlmodel.TenantType + 1), Base: types.Of(types.String)})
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
	tx := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{})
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
	if _, err := sqlmodel.Bind(cat, parse(t, "SELECT CAST(CAST(s AS other_s) AS h_tenant) FROM nc"), nil); !sqlmodel.NotRun(err) {
		t.Fatalf("mismatched nominal CAST = %v, want NotRunForm", err)
	}
	if _, err := sqlmodel.Bind(cat, parse(t, "SELECT CAST(k AS h_tenant) FROM nc"), nil); !sqlmodel.NotRun(err) {
		t.Fatalf("mismatched base nominal CAST = %v, want NotRunForm", err)
	}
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
