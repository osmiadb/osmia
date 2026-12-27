package conformance

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func isValNull(v *osmiav1.Value) bool {
	if v == nil {
		return true
	}
	_, ok := v.GetKind().(*osmiav1.Value_Null)
	return ok
}

func startStatsControlledServer(t *testing.T, dir string) (*osmiaServer, func(string) map[string]any) {
	t.Helper()
	recordServerConfig(t, configSingleNode)
	p, ask := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	ask(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	ask(`{"op":"resume"}`)
	return awaitServer(t, p), ask
}

func TestStatementStatsAuthAndAll20Columns(t *testing.T) {
	parallel(t)
	e := newAuthMatrixEnv(t, false)
	assertOK(t, "create schema and tables", execCatalogErr(t, e.admin,
		"CREATE SCHEMA ss",
		"CREATE TABLE ss.items (id INT64, val INT64, note STRING, PRIMARY KEY (id))",
		"CREATE STREAM ss.ev (kind STRING, val INT64)",
		"CREATE QUEUE ss.q (id INT64)",
	))

	readAll := e.newRoleClient(t, "ss_ra", "GRANT read_all TO %s")
	monitor := e.newRoleClient(t, "ss_mon", "GRANT monitor TO %s")
	selectStats := e.newRoleClient(t, "ss_sel", "GRANT SELECT ON TABLE system.statement_stats TO %s")

	// Category 2: read_all rejected, explicit SELECT / monitor / admin allowed.
	assertPermDenied(t, "read_all system.statement_stats", drainQueryErr(t, readAll, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.statement_stats"}))
	wantCols := viewColumns(systemviews.StatementStats)
	if len(wantCols) != 20 {
		t.Fatalf("system.statement_stats column count = %d, want 20", len(wantCols))
	}
	for label, cl := range map[string]*client{"select": selectStats, "monitor": monitor, "admin": e.admin} {
		cols, _ := queryRowsMap(t, cl, "SELECT * FROM system.statement_stats")
		if len(cols) != 20 {
			t.Fatalf("%s got %d columns, want 20", label, len(cols))
		}
		for i := range cols {
			if cols[i].GetName() != wantCols[i].GetName() || cols[i].GetType() != wantCols[i].GetType() {
				t.Errorf("%s col %d = (%s, %s), want (%s, %s)", label, i, cols[i].GetName(), cols[i].GetType(), wantCols[i].GetName(), wantCols[i].GetType())
			}
		}
	}

	// INSERT/EMIT ... VALUES folding (#1107) and ON ROW ERROR SKIP row_error_count (#1358).
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tag: "ss.insert_fold",
		Steps: []*osmiav1.SqlStep{
			sqlStep("INSERT INTO ss.items (id, val, note) VALUES (1, 10, 'a'), (2, 20, 'b')"),
			sqlStep("INSERT INTO ss.items (id, val, note) VALUES (3, 30, 'c'), (4, 40, 'd'), (5, 50, 'e')"),
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tag:   "ss.emit_fold",
		Steps: []*osmiav1.SqlStep{sqlStep("EMIT INTO ss.ev (kind, val) VALUES ('k1', 1), ('k2', 2), ('k3', 3)")},
	}); err != nil {
		t.Fatal(err)
	}
	// $param preservation in statement shape.
	if got, _ := e.admin.query(t, &osmiav1.QueryRequest{
		Tag:    "ss.param",
		Sql:    "SELECT id FROM ss.items WHERE id = $id",
		Params: map[string]*osmiav1.Value{"id": int64Value(1)},
	}); got.code != 0 {
		t.Fatalf("param query 1 failed: %v", got)
	}
	if got, _ := e.admin.query(t, &osmiav1.QueryRequest{
		Tag:    "ss.param",
		Sql:    "SELECT id FROM ss.items WHERE id = $id",
		Params: map[string]*osmiav1.Value{"id": int64Value(2)},
	}); got.code != 0 {
		t.Fatalf("param query 2 failed: %v", got)
	}

	// ON ROW ERROR SKIP: id=1 collides (duplicate PK), id=6 succeeds.
	res, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tag:   "ss.row_skip",
		Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO ss.items (id, val, note) VALUES (1, 100, 'dup'), (6, 60, 'ok') ON ROW ERROR SKIP")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.GetResults()) != 1 || len(res.GetResults()[0].GetRowErrors()) != 1 {
		t.Fatalf("expected 1 skipped row error, got %+v", res.GetResults())
	}

	// Paginated SELECT peaks (#741) with correlated subquery verifying PageScannedBytes().
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tag: "ss.seed_page",
		Steps: []*osmiav1.SqlStep{
			sqlStep("INSERT INTO ss.items (id, val, note) VALUES (10, 100, 'p1'), (11, 110, 'p2'), (12, 120, 'p3')"),
		},
	}); err != nil {
		t.Fatal(err)
	}
	if got, _ := e.admin.query(t, &osmiav1.QueryRequest{
		Tag:      "ss.paged",
		Sql:      "SELECT id, note FROM ss.items ORDER BY val DESC, id ASC",
		PageSize: 2,
	}); got.code != 0 {
		t.Fatalf("paged query failed: %v", got)
	}

	// > 4 KiB untruncated fingerprint distinction.
	padCols := make([]string, 0, 500)
	for i := range 500 {
		padCols = append(padCols, fmt.Sprintf("id AS c%04d", i))
	}
	longBase := "SELECT " + strings.Join(padCols, ", ") + " FROM ss.items WHERE id = 1"
	if len(longBase) <= 4096 {
		t.Fatalf("longBase length = %d, want > 4096", len(longBase))
	}
	if got, _ := e.admin.query(t, &osmiav1.QueryRequest{Tag: "ss.long", Sql: longBase + " AND val = 1"}); got.code != 0 {
		t.Fatalf("longSQLA failed: %v", got)
	}
	if got, _ := e.admin.query(t, &osmiav1.QueryRequest{Tag: "ss.long", Sql: longBase + " AND note = 'z'"}); got.code != 0 {
		t.Fatalf("longSQLB failed: %v", got)
	}

	// Interactive transaction: 1 successful INSERT and 1 duplicate-PK execution error.
	itx := e.admin.begin(t, &osmiav1.BeginTx{Tag: "ss.interactive"})
	itx.run(t, sqlStep("INSERT INTO ss.items (id, val, note) VALUES (20, 200, 'tx_ok')"))
	itxErr, _ := itx.execute(t, sqlStep("INSERT INTO ss.items (id, val, note) VALUES (1, 999, 'tx_dup')"))
	if itxErr.code != connect.CodeAlreadyExists || itxErr.reason != "UNIQUE_VIOLATION" {
		t.Fatalf("interactive duplicate PK = %v, want ALREADY_EXISTS/UNIQUE_VIOLATION", itxErr)
	}
	itx.call(t, "RollbackTx", rollbackMessage)

	// StartJob is recorded on its executing shard with UNIMPLEMENTED and reason = NULL.
	_, jobErr := e.admin.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Tag: "ss.start_job",
		Sql: "START JOB ALTER TABLE ss.items ADD ON DELETE EMIT INTO ss.q (id) VALUES (id)",
	})
	if connect.CodeOf(jobErr) != connect.CodeUnimplemented {
		t.Fatalf("StartJob err = %v, want UNIMPLEMENTED", jobErr)
	}
	// ControlJob and Control (KILL QUERY) are excluded.
	_, _ = e.admin.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Sql: "PAUSE JOB 'j1'",
	})
	_, _ = e.admin.db.Control(t.Context(), &osmiav1.ControlRequest{
		Sql: "KILL QUERY 'q1'",
	})

	_, rows := queryRowsMap(t, monitor, "SELECT * FROM system.statement_stats")
	var (
		insertFold, emitFold, paramRow, rowSkip, paged, startJob, txOK, txErr map[string]*osmiav1.Value
		longFPs                                                               = map[string]bool{}
	)
	for _, r := range rows {
		stmtUpper := strings.ToUpper(r["statement"].GetStringValue())
		if strings.HasPrefix(stmtUpper, "PAUSE JOB") {
			t.Errorf("ControlJob must be excluded from system.statement_stats: %+v", r)
		}
		if strings.HasPrefix(stmtUpper, "KILL QUERY") {
			t.Errorf("Control (KILL QUERY) must be excluded from system.statement_stats: %+v", r)
		}
		tag := r["tag"].GetStringValue()
		switch tag {
		case "ss.insert_fold":
			insertFold = r
		case "ss.emit_fold":
			emitFold = r
		case "ss.param":
			paramRow = r
		case "ss.row_skip":
			rowSkip = r
		case "ss.paged":
			paged = r
		case "ss.start_job":
			startJob = r
		case "ss.interactive":
			if r["grpc_code"].GetStringValue() == "OK" {
				txOK = r
			} else {
				txErr = r
			}
		case "ss.long":
			if !r["statement_truncated"].GetBoolValue() {
				t.Errorf("ss.long statement_truncated = false, want true")
			}
			if n := len(r["statement"].GetStringValue()); n > 4096 {
				t.Errorf("ss.long statement len = %d, want <= 4096", n)
			}
			longFPs[r["fingerprint"].GetStringValue()] = true
		}
	}
	if insertFold == nil {
		t.Fatal("missing ss.insert_fold row")
	}
	if insertFold["execution_count"].GetUint64Value() != 2 {
		t.Errorf("ss.insert_fold execution_count = %d, want 2", insertFold["execution_count"].GetUint64Value())
	}
	if !strings.Contains(insertFold["statement"].GetStringValue(), "...") {
		t.Errorf("ss.insert_fold statement = %q, want ... folding", insertFold["statement"].GetStringValue())
	}
	if !isValNull(insertFold["reason"]) {
		t.Errorf("OK row ss.insert_fold reason = %v, want NULL", insertFold["reason"])
	}
	if insertFold["max_write_bytes"].GetUint64Value() == 0 || insertFold["max_read_record_bytes"].GetUint64Value() == 0 {
		t.Errorf("ss.insert_fold write/read_record bytes = (%d, %d), want both > 0",
			insertFold["max_write_bytes"].GetUint64Value(), insertFold["max_read_record_bytes"].GetUint64Value())
	}
	if emitFold == nil || !strings.Contains(emitFold["statement"].GetStringValue(), "...") {
		t.Errorf("ss.emit_fold row = %+v, want EMIT VALUES ... folding", emitFold)
	}
	if paramRow == nil || paramRow["execution_count"].GetUint64Value() != 2 || !strings.Contains(paramRow["statement"].GetStringValue(), "$id") {
		t.Errorf("ss.param row = %+v, want execution_count=2 and $id preserved", paramRow)
	}
	if rowSkip == nil {
		t.Fatal("missing ss.row_skip row")
	}
	if rowSkip["row_error_count"].GetUint64Value() != 1 || rowSkip["total_changed_count"].GetUint64Value() != 1 || !isValNull(rowSkip["reason"]) {
		t.Errorf("ss.row_skip = %+v, want row_error_count=1, total_changed_count=1, reason=NULL", rowSkip)
	}
	if paged == nil {
		t.Fatal("missing ss.paged row")
	}
	if paged["max_scan_bytes"].GetUint64Value() == 0 || paged["max_page_order_key_bytes"].GetUint64Value() == 0 {
		t.Errorf("ss.paged peaks = (scan=%d, orderKey=%d), want both > 0",
			paged["max_scan_bytes"].GetUint64Value(), paged["max_page_order_key_bytes"].GetUint64Value())
	}
	if len(longFPs) != 2 {
		t.Errorf("ss.long produced %d distinct fingerprints, want 2", len(longFPs))
	}
	if startJob == nil {
		t.Fatal("missing ss.start_job row")
	}
	if startJob["grpc_code"].GetStringValue() != "UNIMPLEMENTED" || !isValNull(startJob["reason"]) {
		t.Errorf("ss.start_job = (code=%q, reason=%v), want UNIMPLEMENTED and NULL",
			startJob["grpc_code"].GetStringValue(), startJob["reason"])
	}
	if txOK == nil {
		t.Fatal("missing ss.interactive OK row")
	}
	if txOK["execution_count"].GetUint64Value() != 1 || !isValNull(txOK["reason"]) {
		t.Errorf("ss.interactive OK = (execs=%d, reason=%v), want 1 and NULL",
			txOK["execution_count"].GetUint64Value(), txOK["reason"])
	}
	if txErr == nil {
		t.Fatal("missing ss.interactive error row")
	}
	if txErr["execution_count"].GetUint64Value() != 1 || txErr["grpc_code"].GetStringValue() != "ALREADY_EXISTS" || txErr["reason"].GetStringValue() != "UNIQUE_VIOLATION" {
		t.Errorf("ss.interactive error = (execs=%d, code=%q, reason=%q), want 1, ALREADY_EXISTS, UNIQUE_VIOLATION",
			txErr["execution_count"].GetUint64Value(), txErr["grpc_code"].GetStringValue(), txErr["reason"].GetStringValue())
	}
}

func TestStatementStatsRestartRetention(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	s, ask := startStatsControlledServer(t, dir)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t, sqlStep("CREATE TABLE sr (id INT64, PRIMARY KEY (id))"))
	if _, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tag:   "ss.persist_tag",
		Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO sr (id) VALUES (1)")},
	}); err != nil {
		t.Fatal(err)
	}
	if !procrunner.Until(processLimit, func() bool {
		ask(`{"op":"clock","name":"` + faultOSClock + `","advance":"` + (30 * time.Second).String() + `"}`)
		n, _ := ask(`{"op":"scene","name":"statement_stats_flushed"}`)["count"].(float64)
		return n >= 1
	}) {
		t.Fatal("statement_stats_flushed scene did not fire")
	}
	stopDiskServer(t, s)

	s2, _ := startStatsControlledServer(t, dir)
	cl2 := newClient(t, s2, entryGRPC)
	_, rows := queryRowsMap(t, cl2, "SELECT * FROM system.statement_stats")
	found := false
	for _, r := range rows {
		if r["tag"].GetStringValue() == "ss.persist_tag" && r["execution_count"].GetUint64Value() == 1 {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("persisted ss.persist_tag row missing after restart; rows=%v", rows)
	}
}

func TestStatementStatsOverflowOther(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	s, ask := startStatsControlledServer(t, dir)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t, sqlStep("CREATE TABLE ov (id INT64, PRIMARY KEY (id))"))
	// Run 5,002 distinct tagged queries in one period -> last ones overflow into "other".
	for i := range 5002 {
		if got, _ := cl.query(t, &osmiav1.QueryRequest{
			Tag: fmt.Sprintf("ov.t%d", i),
			Sql: "SELECT id FROM ov LIMIT 0",
		}); got.code != 0 {
			t.Fatalf("query %d failed: %v", i, got)
		}
	}
	if n, _ := ask(`{"op":"scene","name":"statement_stats_overflow_other"}`)["count"].(float64); n < 1 {
		t.Fatalf("statement_stats_overflow_other count = %v, want >= 1", n)
	}
	_, rows := queryRowsMap(t, cl, "SELECT * FROM system.statement_stats")
	var otherRows []map[string]*osmiav1.Value
	for _, r := range rows {
		if isValNull(r["tag"]) && isValNull(r["fingerprint"]) && isValNull(r["statement"]) {
			if r["statement_truncated"].GetBoolValue() {
				t.Errorf("other row statement_truncated = true, want false")
			}
			otherRows = append(otherRows, r)
		}
	}
	if len(otherRows) == 0 {
		t.Fatalf("expected at least one overflow other row, saw %d total rows", len(rows))
	}
	var otherExecs uint64
	for _, r := range otherRows {
		otherExecs += r["execution_count"].GetUint64Value()
	}
	if otherExecs < 2 {
		t.Errorf("overflow other execution_count sum = %d, want >= 2", otherExecs)
	}
}
