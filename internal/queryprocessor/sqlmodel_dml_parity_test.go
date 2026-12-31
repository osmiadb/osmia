package queryprocessor

import (
	"errors"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestEngineParityClosedDMLBlindSpots(t *testing.T) {
	const tenantType = "parity_tenant"
	p := newEnv(t, true).start(t, &fixedClock{t0})

	assertDBErr := func(what string, err error, want reasons.Error) {
		t.Helper()
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != want {
			t.Fatalf("%s: got err = %v, want *dberr.Error(%s)", what, err, want.Reason())
		}
	}
	assertRefusal := func(what string, err error, want reasons.Error) {
		t.Helper()
		ref, ok := errors.AsType[*sqlmodel.Refusal](err)
		if !ok || ref.Reason != want {
			t.Fatalf("%s: got err = %v, want *sqlmodel.Refusal(%s)", what, err, want.Reason())
		}
	}
	parseStmt := func(sql string) syntax.Statement {
		t.Helper()
		parsed, err := syntax.Parse(sql)
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		return parsed.Statement
	}

	batch(t, p,
		step("CREATE TENANT TYPE IF NOT EXISTS "+tenantType+" AS STRING"),
		step("CREATE TABLE seqs (k STRING, n INT64 AUTO_INCREMENT, v INT64, PRIMARY KEY (k), CONSTRAINT v_ok CHECK (v >= 0))"),
		step("CREATE TABLE docs (k INT64, m Map(STRING, INT64), PRIMARY KEY (k))"),
		step("CREATE TABLE tup (g "+tenantType+", k INT64, v Nullable(INT64), PRIMARY KEY (k)) TENANT KEY (g)"),
	)
	batch(t, p,
		step("INSERT INTO seqs (k, n, v) VALUES ('u1', 1, 10), ('u2', 2, 20)"),
		step("INSERT INTO docs (k, m) VALUES (1, MAP[]), (2, MAP['a' => 1])"),
	)

	// (a) Mixed DO UPDATE on AUTO_INCREMENT column: changed row raises intra-statement floor.
	resMixed, err := executeTx(p, t.Context(), tenant.Key{}, []Step{
		{SQL: "INSERT INTO seqs (k, v) VALUES ('u1', 10), ('i1', 10) ON CONFLICT (k) DO UPDATE SET n = 10 RETURNING k, n"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("engine mixed DO UPDATE: %v", err)
	}
	if len(resMixed[0].Rows) != 2 || resMixed[0].Rows[0][1].AsInt64() != 10 || resMixed[0].Rows[1][1].AsInt64() <= 10 {
		t.Fatalf("engine mixed DO UPDATE rows = %v, want u1=10 and i1>10", resMixed[0].Rows)
	}
	catSeq := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	tblSeq := catalog.NewTable(1)
	colK, err := tblSeq.AddColumn("k", types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tblSeq.AddColumn("n", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	tblSeq.Columns[1].AutoIncrement = true
	if _, err := tblSeq.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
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
	if err := stSeq.Put(1, []sqlmodel.Value{history.StringValue("u1"), history.Int64Value(1), history.Int64Value(10)}); err != nil {
		t.Fatal(err)
	}
	engineNums := []int64{3, resMixed[0].Rows[1][1].AsInt64()}
	numIdx := 0
	txSeq := sqlmodel.NewTx(stSeq, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{
		Number: func(_ *catalog.Table, _ int, _ []sqlmodel.Value) (sqlmodel.Value, bool, error) {
			v := engineNums[numIdx]
			numIdx++
			return history.Int64Value(v), true, nil
		},
	})
	bMixed, err := sqlmodel.Bind(catSeq, parseStmt("INSERT INTO seqs (k, v) VALUES ('u1', 10), ('i1', 10) ON CONFLICT (k) DO UPDATE SET n = 10 RETURNING k, n"), nil)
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
	omittedParams := ParamMap{"p1": {State: bind.ParamOmitted}}
	resOpt, err := executeTx(p, t.Context(), tenant.Key{}, []Step{
		{SQL: "INSERT INTO seqs (k, v) VALUES ('u2', 99) ON CONFLICT (k) DO UPDATE SET OPTIONAL v = $p1 RETURNING k, v", Params: omittedParams},
	}, nil, nil)
	if err != nil {
		t.Fatalf("engine optional DO UPDATE: %v", err)
	}
	if resOpt[0].MatchedCount != opt.Some[uint64](1) || resOpt[0].ChangedCount != opt.Some[uint64](0) || resOpt[0].Rows[0][1].AsInt64() != 20 {
		t.Fatalf("engine optional DO UPDATE = %+v rows=%v, want matched=1 changed=0 v=20", resOpt[0], resOpt[0].Rows)
	}
	if err := stSeq.Put(1, []sqlmodel.Value{history.StringValue("u2"), history.Int64Value(2), history.Int64Value(20)}); err != nil {
		t.Fatal(err)
	}
	bOpt, err := sqlmodel.Bind(catSeq, parseStmt("INSERT INTO seqs (k, v) VALUES ('u2', 99) ON CONFLICT (k) DO UPDATE SET OPTIONAL v = $p1 RETURNING k, v"), []sqlmodel.Value{history.OmittedValue()})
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
	_, err = executeTx(p, t.Context(), tenant.Key{}, []Step{
		{SQL: "INSERT INTO seqs (k, v) VALUES ('u2', 20) ON CONFLICT (k) DO UPDATE SET k = 'u3'"},
	}, nil, nil)
	assertDBErr("engine DO UPDATE SET pk", err, reasons.InvalidRequest)
	ta, err := p.ResolveTenant(t.Context(), tenantType, "ta", dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatalf("ResolveTenant: %v", err)
	}
	_, err = executeTx(p, t.Context(), ta, []Step{
		{SQL: "INSERT INTO tup (g, k, v) VALUES ('ta', 1, 1) ON CONFLICT (k) DO UPDATE SET g = 'tb'"},
	}, nil, nil)
	assertDBErr("engine DO UPDATE SET tenant col", err, reasons.InvalidRequest)

	// (d) Both engine and sqlmodel refuse ORDER BY SWITCH on UPDATE and DELETE with INVALID_REQUEST.
	for _, sql := range []string{
		"UPDATE seqs SET v = 1 ORDER BY SWITCH $p1 WHEN 'a' THEN k END",
		"DELETE FROM seqs ORDER BY SWITCH $p1 WHEN 'a' THEN k END",
	} {
		_, err := executeTx(p, t.Context(), tenant.Key{}, []Step{
			{SQL: sql, Params: ParamMap{"p1": {State: bind.ParamValue, Value: types.StringValue("a")}}},
		}, nil, nil)
		assertDBErr("engine "+sql, err, reasons.InvalidRequest)
		_, mErr := sqlmodel.Bind(catSeq, parseStmt(sql), []sqlmodel.Value{history.StringValue("a")})
		assertRefusal("sqlmodel "+sql, mErr, reasons.InvalidRequest)
	}

	// (e) ORDER BY expression outside SELECT list matches between engine and sqlmodel.
	resOrd, err := executeTx(p, t.Context(), tenant.Key{}, []Step{
		{SQL: "SELECT k FROM docs ORDER BY k + 1 DESC"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("engine ORDER BY expr: %v", err)
	}
	catDoc := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	tblDoc := catalog.NewTable(2)
	dk, err := tblDoc.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	mapT, err := types.MapOf(types.Of(types.String), types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tblDoc.AddColumn("m", mapT); err != nil {
		t.Fatal(err)
	}
	if err := tblDoc.SetPrimaryKey("docs_pk", []catalog.ColumnID{dk}); err != nil {
		t.Fatal(err)
	}
	if err := catDoc.PutTable("docs", tblDoc); err != nil {
		t.Fatal(err)
	}
	stDoc := sqlmodel.NewState(catDoc)
	if err := stDoc.Put(2, []sqlmodel.Value{history.Int64Value(1), history.MapValue()}); err != nil {
		t.Fatal(err)
	}
	if err := stDoc.Put(2, []sqlmodel.Value{history.Int64Value(2), history.MapValue(history.MapEntry{Key: history.StringValue("a"), Value: history.Int64Value(1)})}); err != nil {
		t.Fatal(err)
	}
	bOrd, err := sqlmodel.Bind(catDoc, parseStmt("SELECT k FROM docs ORDER BY k + 1 DESC"), nil)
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
	resMap, err := executeTx(p, t.Context(), tenant.Key{}, []Step{
		{SQL: "SELECT k, m, CAST(MAP[] AS Map(STRING, INT64)) AS cm, CASE WHEN k = 1 THEN MAP[] ELSE m END AS km FROM docs ORDER BY k"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("engine empty MAP[]: %v", err)
	}
	bMap, err := sqlmodel.Bind(catDoc, parseStmt("SELECT k, m, CAST(MAP[] AS Map(STRING, INT64)) AS cm, CASE WHEN k = 1 THEN MAP[] ELSE m END AS km FROM docs ORDER BY k"), nil)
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
	// Also cover empty MAP[] in UPDATE and DO UPDATE.
	resUpd, err := executeTx(p, t.Context(), tenant.Key{}, []Step{
		{SQL: "UPDATE docs SET m = MAP[] WHERE k = 2 RETURNING k, m"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("engine UPDATE empty MAP[]: %v", err)
	}
	if resUpd[0].Rows[0][1].Entries() != 0 {
		t.Fatalf("engine UPDATE empty MAP[] entries = %d, want 0", resUpd[0].Rows[0][1].Entries())
	}
	bUpd, err := sqlmodel.Bind(catDoc, parseStmt("UPDATE docs SET m = MAP[] WHERE k = 2 RETURNING k, m"), nil)
	if err != nil {
		t.Fatalf("sqlmodel.Bind UPDATE empty MAP[]: %v", err)
	}
	mUpd, err := sqlmodel.NewTx(stDoc, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(bUpd)
	if err != nil {
		t.Fatalf("sqlmodel.Run UPDATE empty MAP[]: %v", err)
	}
	if len(*mUpd.Rows[0][1].Map) != 0 {
		t.Fatalf("model UPDATE empty MAP[] entries = %d, want 0", len(*mUpd.Rows[0][1].Map))
	}
	resDoUpd, err := executeTx(p, t.Context(), tenant.Key{}, []Step{
		{SQL: "INSERT INTO docs (k, m) VALUES (1, MAP['b' => 2]) ON CONFLICT (k) DO UPDATE SET m = MAP[] RETURNING k, m"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("engine DO UPDATE empty MAP[]: %v", err)
	}
	if resDoUpd[0].Rows[0][1].Entries() != 0 {
		t.Fatalf("engine DO UPDATE empty MAP[] entries = %d, want 0", resDoUpd[0].Rows[0][1].Entries())
	}
	bDoUpd, err := sqlmodel.Bind(catDoc, parseStmt("INSERT INTO docs (k, m) VALUES (1, MAP['b' => 2]) ON CONFLICT (k) DO UPDATE SET m = MAP[] RETURNING k, m"), nil)
	if err != nil {
		t.Fatalf("sqlmodel.Bind DO UPDATE empty MAP[]: %v", err)
	}
	mDoUpd, err := sqlmodel.NewTx(stDoc, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(bDoUpd)
	if err != nil {
		t.Fatalf("sqlmodel.Run DO UPDATE empty MAP[]: %v", err)
	}
	if len(*mDoUpd.Rows[0][1].Map) != 0 {
		t.Fatalf("model DO UPDATE empty MAP[] entries = %d, want 0", len(*mDoUpd.Rows[0][1].Map))
	}
}
