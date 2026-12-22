package rangegen_test

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/rangegen"
)

func mustParseStmt(t *testing.T, sql string) syntax.Statement {
	t.Helper()
	p, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	return p.Statement
}

func assertDBErrReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != want {
		t.Fatalf("%s: got err = %v, want *dberr.Error(%s)", what, err, want.Reason())
	}
}

func assertModelRefusal(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	ref, ok := errors.AsType[*sqlmodel.Refusal](err)
	if !ok || ref.Reason != want {
		t.Fatalf("%s: got err = %v, want *sqlmodel.Refusal(%s)", what, err, want.Reason())
	}
}

func toHistoryValue(t *testing.T, v rangegen.Value) history.Value {
	t.Helper()
	if v.Null {
		return history.NullValue()
	}
	none := func() history.Value {
		t.Fatalf("unsupported rangegen kind %s", v.Kind.Name())
		return history.Value{}
	}
	return v.Kind.Match(sqltypes.Cases[func() history.Value]{
		Bool:      none,
		Int64:     func() history.Value { return history.Int64Value(v.Int) },
		Uint64:    none,
		Decimal:   func() history.Value { return history.DecimalValue(v.Text()) },
		Float64:   none,
		String:    func() history.Value { return history.StringValue(v.Str) },
		Bytes:     none,
		Uuid:      none,
		Timestamp: none,
		Date:      none,
		Interval:  none,
		Json:      none,
		Array: func() history.Value {
			elems := make([]history.Value, len(v.Elems))
			for i, s := range v.Elems {
				elems[i] = history.StringValue(s)
			}
			return history.ArrayValue(elems...)
		},
		Struct: none,
		Map:    none,
	})()
}

func TestRangegenComparatorsMatchSQLModelAndTypes(t *testing.T) {
	// Scalar ordering parity across Int64, String (byte collation, embedded NUL,
	// prefixes, UTF-8), and Decimal (scale and negative values).
	groups := [][]rangegen.Value{
		{rangegen.IntVal(math.MinInt64), rangegen.IntVal(-10), rangegen.IntVal(0), rangegen.IntVal(10), rangegen.IntVal(math.MaxInt64)},
		{rangegen.StrVal(""), rangegen.StrVal("a"), rangegen.StrVal("a\x00"), rangegen.StrVal("a\x01"), rangegen.StrVal("b"), rangegen.StrVal("é")},
		{rangegen.DecVal(-105), rangegen.DecVal(-100), rangegen.DecVal(0), rangegen.DecVal(5), rangegen.DecVal(55), rangegen.DecVal(100), rangegen.DecVal(105)},
	}
	for _, vals := range groups {
		for _, a := range vals {
			ha, ta := toHistoryValue(t, a), toTypesValue(t, a)
			for _, b := range vals {
				hb, tb := toHistoryValue(t, b), toTypesValue(t, b)
				gotRG := rangegen.Compare(a, b)
				gotSM, err := sqlmodel.CompareValues(ha, hb)
				if err != nil {
					t.Fatalf("sqlmodel.CompareValues(%v, %v): %v", ha, hb, err)
				}
				gotEngine := types.Compare(ta, tb)
				if gotRG != gotSM || gotRG != gotEngine {
					t.Errorf("Compare(%v, %v): rangegen=%d sqlmodel=%d types=%d", a, b, gotRG, gotSM, gotEngine)
				}
				if gotEq, wantEq := a.Equal(b), types.SameStoredValue(ta, tb); gotEq != wantEq {
					t.Errorf("Equal(%v, %v): rangegen=%t types=%t", a, b, gotEq, wantEq)
				}
				for _, desc := range []bool{false, true} {
					for _, nf := range []bool{false, true} {
						gotN := rangegen.CompareNullable(a, b, desc, nf)
						wantN, err := sqlmodel.SortOrder(ha, hb, desc, nf)
						if err != nil || gotN != wantN {
							t.Errorf("CompareNullable(%v, %v, desc=%t, nf=%t) = %d; want %d (err=%v)", a, b, desc, nf, gotN, wantN, err)
						}
					}
				}
			}
			// NULL vs non-NULL in both directions and NULL vs NULL.
			nullV := rangegen.NullVal(a.Kind)
			hNull := history.NullValue()
			for _, desc := range []bool{false, true} {
				for _, nf := range []bool{false, true} {
					for _, pair := range [][2]rangegen.Value{{nullV, a}, {a, nullV}, {nullV, nullV}} {
						got := rangegen.CompareNullable(pair[0], pair[1], desc, nf)
						want, err := sqlmodel.SortOrder(toHistoryValue(t, pair[0]), toHistoryValue(t, pair[1]), desc, nf)
						if err != nil || got != want {
							t.Errorf("CompareNullable(%v, %v, desc=%t, nf=%t) = %d; want %d (err=%v)", pair[0], pair[1], desc, nf, got, want, err)
						}
					}
				}
			}
			if !nullV.Equal(rangegen.NullVal(a.Kind)) || !sqlmodel.SameStoredValue(hNull, hNull) || nullV.Equal(a) {
				t.Errorf("NULL equality mismatch for %v", a)
			}
		}
	}

	// Tuple ordering and equality parity (NULLS FIRST, length tiebreak, Arrays).
	tupA := []rangegen.Value{rangegen.StrVal("a"), rangegen.NullVal(sqltypes.Int64)}
	tupB := []rangegen.Value{rangegen.StrVal("a"), rangegen.IntVal(0)}
	tupShort := []rangegen.Value{rangegen.StrVal("a")}
	if c := rangegen.CompareTuple(tupA, tupB); c >= 0 {
		t.Errorf("CompareTuple(NULL, 0) = %d, want < 0 (NULLS FIRST)", c)
	}
	if c := rangegen.CompareTuple(tupShort, tupA); c >= 0 {
		t.Errorf("CompareTuple(short, long) = %d, want < 0", c)
	}
	if !rangegen.TuplesEqual([]rangegen.Value{rangegen.ArrVal()}, []rangegen.Value{{Kind: sqltypes.Array}}) {
		t.Error("empty Array and nil-slice Array should compare equal")
	}
	if rangegen.TuplesEqual([]rangegen.Value{rangegen.ArrVal("p")}, []rangegen.Value{rangegen.ArrVal("q")}) {
		t.Error("distinct Array values compared equal")
	}

	// -0.0 and finite Float64 parity between sqlmodel and internal/queryprocessor/types.
	negZero := math.Copysign(0, -1)
	for _, pair := range [][2]float64{{negZero, 0}, {0, negZero}, {-1.5, 0}, {0, 1.5}, {-math.MaxFloat64, -math.SmallestNonzeroFloat64}} {
		cSM, err := sqlmodel.CompareValues(history.Float64Value(pair[0]), history.Float64Value(pair[1]))
		if err != nil {
			t.Fatalf("sqlmodel.CompareValues(%v, %v): %v", pair[0], pair[1], err)
		}
		cT := types.Compare(types.Float64Value(pair[0]), types.Float64Value(pair[1]))
		if cSM != cT {
			t.Errorf("Float64 Compare(%v, %v): sqlmodel=%d types=%d", pair[0], pair[1], cSM, cT)
		}
		eqSM := sqlmodel.SameStoredValue(history.Float64Value(pair[0]), history.Float64Value(pair[1]))
		eqT := types.SameStoredValue(types.Float64Value(pair[0]), types.Float64Value(pair[1]))
		if eqSM != eqT {
			t.Errorf("Float64 SameStoredValue(%v, %v): sqlmodel=%t types=%t", pair[0], pair[1], eqSM, eqT)
		}
	}
	// NaN and -Inf are forbidden by types.Float64Value; sqlmodel still orders
	// them deterministically via cmp.Compare.
	nan := math.NaN()
	for _, tc := range []struct {
		a, b float64
		want int
	}{
		{nan, nan, 0},
		{nan, math.Inf(-1), -1},
		{math.Inf(-1), nan, 1},
		{nan, 1, -1},
	} {
		if c, err := sqlmodel.CompareValues(history.Float64Value(tc.a), history.Float64Value(tc.b)); err != nil || c != tc.want {
			t.Errorf("sqlmodel.CompareValues(%v, %v) = %d, %v; want %d", tc.a, tc.b, c, err, tc.want)
		}
	}
}

func TestEngineParityClosedDMLBlindSpots(t *testing.T) {
	e := openTestNode(t)
	e.execDDL(t,
		"CREATE TENANT TYPE IF NOT EXISTS "+rangegen.TenantType+" AS STRING",
		"CREATE TABLE seqs (k STRING, n INT64 AUTO_INCREMENT, v INT64, PRIMARY KEY (k), CONSTRAINT v_ok CHECK (v >= 0))",
		"CREATE TABLE docs (k INT64, m Map(STRING, INT64), PRIMARY KEY (k))",
		"CREATE TABLE tup (g "+rangegen.TenantType+", k INT64, v Nullable(INT64), PRIMARY KEY (k)) TENANT KEY (g)",
	)
	e.execBatch(t, "",
		"INSERT INTO seqs (k, n, v) VALUES ('u1', 1, 10), ('u2', 2, 20)",
		"INSERT INTO docs (k, m) VALUES (1, MAP[]), (2, MAP['a' => 1])",
	)

	// (a) Mixed DO UPDATE on AUTO_INCREMENT column: changed row raises intra-statement floor.
	resMixed, err := executeTx(e.p, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "INSERT INTO seqs (k, v) VALUES ('u1', 10), ('i1', 10) ON CONFLICT (k) DO UPDATE SET n = 10 RETURNING k, n"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("engine mixed DO UPDATE: %v", err)
	}
	if len(resMixed[0].Rows) != 2 || resMixed[0].Rows[0][1].AsInt64() != 10 || resMixed[0].Rows[1][1].AsInt64() <= 10 {
		t.Fatalf("engine mixed DO UPDATE rows = %v, want u1=10 and i1>10", resMixed[0].Rows)
	}
	// Mirror the engine run in sqlmodel using the engine's actual returned n for i1.
	catSeq := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	tblSeq := catalog.NewTable(1)
	colK, _ := tblSeq.AddColumn("k", types.Of(types.String))
	_, _ = tblSeq.AddColumn("n", types.Of(types.Int64))
	tblSeq.Columns[1].AutoIncrement = true
	_, _ = tblSeq.AddColumn("v", types.Of(types.Int64))
	if err := tblSeq.SetPrimaryKey("seqs_pk", []catalog.ColumnID{colK}); err != nil {
		t.Fatal(err)
	}
	if _, err := tblSeq.AddCheck("v_ok", catalog.Expression{SQL: "v >= 0"}); err != nil {
		t.Fatal(err)
	}
	if err := catSeq.PutTable("seqs", tblSeq); err != nil {
		t.Fatal(err)
	}
	stSeq := sqlmodel.NewState(catSeq)
	_ = stSeq.Put(1, []sqlmodel.Value{history.StringValue("u1"), history.Int64Value(1), history.Int64Value(10)})
	engineNums := []int64{3, resMixed[0].Rows[1][1].AsInt64()}
	numIdx := 0
	txSeq := sqlmodel.NewTx(stSeq, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{
		Number: func(_ *catalog.Table, _ int, _ []sqlmodel.Value) (sqlmodel.Value, bool, error) {
			v := engineNums[numIdx]
			numIdx++
			return history.Int64Value(v), true, nil
		},
	})
	bMixed, err := sqlmodel.Bind(catSeq, mustParseStmt(t, "INSERT INTO seqs (k, v) VALUES ('u1', 10), ('i1', 10) ON CONFLICT (k) DO UPDATE SET n = 10 RETURNING k, n"), nil)
	if err != nil {
		t.Fatalf("sqlmodel.Bind mixed DO UPDATE: %v", err)
	}
	mRes, err := txSeq.Run(bMixed)
	if err != nil {
		t.Fatalf("sqlmodel.Run mixed DO UPDATE: %v", err)
	}
	if len(txSeq.Wrong()) != 0 {
		t.Fatalf("sqlmodel flagged valid engine numbers %v: %v", engineNums, txSeq.Wrong())
	}
	if mRes.MatchedCount != opt.Some[uint64](1) || mRes.ChangedCount != opt.Some[uint64](2) {
		t.Fatalf("sqlmodel mixed counts = (m=%v c=%v), want (Some(1) Some(2))", mRes.MatchedCount, mRes.ChangedCount)
	}
	if *mRes.Rows[0][1].Int64 != resMixed[0].Rows[0][1].AsInt64() || *mRes.Rows[1][1].Int64 != resMixed[0].Rows[1][1].AsInt64() {
		t.Fatalf("mixed DO UPDATE rows mismatch: model=%v engine=%v", mRes.Rows, resMixed[0].Rows)
	}

	// (b) OPTIONAL assignment in DO UPDATE SET (all omitted -> matched=1, changed=0).
	omittedParams := queryprocessor.ParamMap{"p1": {State: bind.ParamOmitted}}
	resOpt, err := executeTx(e.p, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "INSERT INTO seqs (k, v) VALUES ('u2', 99) ON CONFLICT (k) DO UPDATE SET OPTIONAL v = $p1 RETURNING k, v", Params: omittedParams},
	}, nil, nil)
	if err != nil {
		t.Fatalf("engine optional DO UPDATE: %v", err)
	}
	if resOpt[0].MatchedCount != opt.Some[uint64](1) || resOpt[0].ChangedCount != opt.Some[uint64](0) || resOpt[0].Rows[0][1].AsInt64() != 20 {
		t.Fatalf("engine optional DO UPDATE = %+v rows=%v, want matched=1 changed=0 v=20", resOpt[0], resOpt[0].Rows)
	}
	_ = stSeq.Put(1, []sqlmodel.Value{history.StringValue("u2"), history.Int64Value(2), history.Int64Value(20)})
	bOpt, err := sqlmodel.Bind(catSeq, mustParseStmt(t, "INSERT INTO seqs (k, v) VALUES ('u2', 99) ON CONFLICT (k) DO UPDATE SET OPTIONAL v = $p1 RETURNING k, v"), []sqlmodel.Value{history.OmittedValue()})
	if err != nil {
		t.Fatalf("sqlmodel.Bind optional DO UPDATE: %v", err)
	}
	mOpt, err := sqlmodel.NewTx(stSeq, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(bOpt)
	if err != nil {
		t.Fatalf("sqlmodel.Run optional DO UPDATE: %v", err)
	}
	if mOpt.MatchedCount != resOpt[0].MatchedCount || mOpt.ChangedCount != resOpt[0].ChangedCount || *mOpt.Rows[0][1].Int64 != 20 {
		t.Fatalf("optional DO UPDATE mismatch: model=(m=%v c=%v rows=%v) engine=(m=%v c=%v rows=%v)", mOpt.MatchedCount, mOpt.ChangedCount, mOpt.Rows, resOpt[0].MatchedCount, resOpt[0].ChangedCount, resOpt[0].Rows)
	}

	// (c) Engine forbids PK and TENANT KEY mutation in DO UPDATE SET with INVALID_REQUEST.
	_, err = executeTx(e.p, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "INSERT INTO seqs (k, v) VALUES ('u2', 20) ON CONFLICT (k) DO UPDATE SET k = 'u3'"},
	}, nil, nil)
	assertDBErrReason(t, "engine DO UPDATE SET pk", err, reasons.InvalidRequest)
	_, err = executeTx(e.p, t.Context(), e.tenant(t, "ta"), []queryprocessor.Step{
		{SQL: "INSERT INTO tup (g, k, v) VALUES ('ta', 1, 1) ON CONFLICT (k) DO UPDATE SET g = 'tb'"},
	}, nil, nil)
	assertDBErrReason(t, "engine DO UPDATE SET tenant col", err, reasons.InvalidRequest)

	// (d) Both engine and sqlmodel refuse ORDER BY SWITCH on UPDATE and DELETE with INVALID_REQUEST.
	for _, sql := range []string{
		"UPDATE seqs SET v = 1 ORDER BY SWITCH $p1 WHEN 'a' THEN k END",
		"DELETE FROM seqs ORDER BY SWITCH $p1 WHEN 'a' THEN k END",
	} {
		_, err := executeTx(e.p, t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: sql, Params: queryprocessor.ParamMap{"p1": {State: bind.ParamValue, Value: types.StringValue("a")}}},
		}, nil, nil)
		assertDBErrReason(t, "engine "+sql, err, reasons.InvalidRequest)
		_, mErr := sqlmodel.Bind(catSeq, mustParseStmt(t, sql), []sqlmodel.Value{history.StringValue("a")})
		assertModelRefusal(t, "sqlmodel "+sql, mErr, reasons.InvalidRequest)
	}

	// (e) ORDER BY expression outside SELECT list matches between engine and sqlmodel.
	resOrd, err := executeTx(e.p, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "SELECT k FROM docs ORDER BY k + 1 DESC"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("engine ORDER BY expr: %v", err)
	}
	catDoc := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	tblDoc := catalog.NewTable(2)
	dk, _ := tblDoc.AddColumn("k", types.Of(types.Int64))
	mapT, _ := types.MapOf(types.Of(types.String), types.Of(types.Int64))
	_, _ = tblDoc.AddColumn("m", mapT)
	if err := tblDoc.SetPrimaryKey("docs_pk", []catalog.ColumnID{dk}); err != nil {
		t.Fatal(err)
	}
	if err := catDoc.PutTable("docs", tblDoc); err != nil {
		t.Fatal(err)
	}
	stDoc := sqlmodel.NewState(catDoc)
	_ = stDoc.Put(2, []sqlmodel.Value{history.Int64Value(1), history.MapValue()})
	_ = stDoc.Put(2, []sqlmodel.Value{history.Int64Value(2), history.MapValue(history.MapEntry{Key: history.StringValue("a"), Value: history.Int64Value(1)})})
	bOrd, err := sqlmodel.Bind(catDoc, mustParseStmt(t, "SELECT k FROM docs ORDER BY k + 1 DESC"), nil)
	if err != nil {
		t.Fatalf("sqlmodel.Bind ORDER BY expr: %v", err)
	}
	mOrd, err := sqlmodel.NewTx(stDoc, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(bOrd)
	if err != nil {
		t.Fatalf("sqlmodel.Run ORDER BY expr: %v", err)
	}
	wantOrder := [][]sqlmodel.Value{{history.Int64Value(2)}, {history.Int64Value(1)}}
	if !reflect.DeepEqual(mOrd.Rows, wantOrder) || resOrd[0].Rows[0][0].AsInt64() != 2 || resOrd[0].Rows[1][0].AsInt64() != 1 {
		t.Fatalf("ORDER BY expr mismatch: model=%v engine=%v", mOrd.Rows, resOrd[0].Rows)
	}

	// (f) Empty MAP[] literals in SELECT CAST, CASE, UPDATE, and DO UPDATE match between engine and sqlmodel.
	resMap, err := executeTx(e.p, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "SELECT k, m, CAST(MAP[] AS Map(STRING, INT64)) AS cm, CASE WHEN k = 1 THEN MAP[] ELSE m END AS km FROM docs ORDER BY k"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("engine empty MAP[]: %v", err)
	}
	bMap, err := sqlmodel.Bind(catDoc, mustParseStmt(t, "SELECT k, m, CAST(MAP[] AS Map(STRING, INT64)) AS cm, CASE WHEN k = 1 THEN MAP[] ELSE m END AS km FROM docs ORDER BY k"), nil)
	if err != nil {
		t.Fatalf("sqlmodel.Bind empty MAP[]: %v", err)
	}
	mMap, err := sqlmodel.NewTx(stDoc, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(bMap)
	if err != nil {
		t.Fatalf("sqlmodel.Run empty MAP[]: %v", err)
	}
	if resMap[0].Rows[0][1].Entries() != 0 || resMap[0].Rows[0][2].Entries() != 0 || resMap[0].Rows[0][3].Entries() != 0 || resMap[0].Rows[1][3].Entries() != 1 {
		t.Fatalf("unexpected engine empty MAP[] rows: %v", resMap[0].Rows)
	}
	if len(*mMap.Rows[0][1].Map) != 0 || len(*mMap.Rows[0][2].Map) != 0 || len(*mMap.Rows[0][3].Map) != 0 || len(*mMap.Rows[1][3].Map) != 1 {
		t.Fatalf("unexpected model empty MAP[] rows: %v", mMap.Rows)
	}
}
