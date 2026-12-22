package conformance

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func TestDiskFullAdmissionAndRecovery(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)
	p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id), INDEX (v))"),
		sqlStep("CREATE STREAM s (id INT64)"),
		sqlStep("CREATE CONSUMER c ON s"),
		sqlStep("CREATE SCHEDULE sc WITH (cron = '* * * * *')"),
	)
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (1, 10)")},
	}); out.code != 0 {
		t.Fatalf("seed INSERT: %s", out)
	}
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("EMIT INTO s (id) VALUES (1)")},
	}); out.code != 0 {
		t.Fatalf("seed EMIT: %s", out)
	}
	// Seed pending outbox events while paused so DROP OUTBOX runs under DISK_FULL.
	if out := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE OUTBOX"}); out.code != 0 {
		t.Fatalf("seed PAUSE OUTBOX: %s", out)
	}
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{
			sqlStep("EMIT ASYNC INTO s (id) VALUES (10)"),
			sqlStep("EMIT ASYNC INTO s (id) VALUES (11)"),
		},
	}); out.code != 0 {
		t.Fatalf("seed EMIT ASYNC: %s", out)
	}

	// Consume one event so we have an active receipt to Extend during DISK_FULL.
	cs := cl.consume(t, "c")
	cs.credit(t, 1)
	got := cs.take(t, 1)
	if len(got) != 1 {
		t.Fatalf("expected 1 delivered event, got %d", len(got))
	}
	receipt := got[0].GetReceipt()

	// Enter DISK_FULL.
	stopBytes := uint64(gauge(t, s, "osmia_disk_write_stop_bytes"))
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0 on durable server")
	}
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes/2))

	// Non-exempt writes fail with DISK_FULL.
	for name, req := range map[string]*osmiav1.ExecuteTxRequest{
		"insert":            {Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (2, 20)")}},
		"same_value_update": {Steps: []*osmiav1.SqlStep{sqlStep("UPDATE t SET v = v WHERE id = 1")}},
		"delete_limit":      {Steps: []*osmiav1.SqlStep{sqlStep("DELETE FROM t AS a WHERE a.id = 1 ORDER BY a.id LIMIT 1")}},
		"ttl_over_1h":       {IdempotencyKey: "k-long", IdempotencyTtl: durationpb.New(2 * time.Hour), Steps: []*osmiav1.SqlStep{sqlStep("TRUNCATE TABLE t")}},
	} {
		out := cl.executeTx(t, req)
		if out.reason != "DISK_FULL" {
			t.Errorf("%s during DISK_FULL: %s, want DISK_FULL", name, out)
		}
	}

	// CREATE ... IF NOT EXISTS no-op fails; DROP ... IF EXISTS no-op succeeds; ALTER ... DROP INDEX fails.
	execCat := func(stmt string) outcome {
		res, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
			Statements: []*osmiav1.SqlStep{sqlStep(stmt)},
		})
		return outcomeOf(t, "ExecuteCatalogTx", res, err)
	}
	if out := execCat("CREATE TABLE IF NOT EXISTS t (id INT64, PRIMARY KEY (id))"); out.reason != "DISK_FULL" {
		t.Errorf("CREATE TABLE IF NOT EXISTS during DISK_FULL: %s, want DISK_FULL", out)
	}
	if out := execCat("DROP TABLE IF EXISTS missing_tbl"); out.code != 0 {
		t.Errorf("DROP TABLE IF EXISTS missing during DISK_FULL failed: %s", out)
	}
	if out := execCat("ALTER TABLE t DROP INDEX (v)"); out.reason != "DISK_FULL" {
		t.Errorf("ALTER TABLE DROP INDEX during DISK_FULL: %s, want DISK_FULL", out)
	}

	// Control: PAUSE admitted, RESUME (including no-op) rejected, DROP OUTBOX admitted.
	if out := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE OUTBOX"}); out.code != 0 {
		t.Errorf("PAUSE OUTBOX during DISK_FULL failed: %s", out)
	}
	if out := cl.control(t, &osmiav1.ControlRequest{Sql: "RESUME OUTBOX"}); out.reason != "DISK_FULL" {
		t.Errorf("RESUME OUTBOX during DISK_FULL: %s, want DISK_FULL", out)
	}
	dropRes, dropErr := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "DROP OUTBOX FROM GLOBAL"})
	if dropOut := record(t, "Control", dropRes, dropErr); dropOut.code != 0 || dropRes.GetCount() != 2 {
		t.Errorf("DROP OUTBOX FROM GLOBAL during DISK_FULL = (%s, count=%d), want (ok, count=2)", dropOut, dropRes.GetCount())
	}

	// Extend stays admitted during DISK_FULL.
	if out := cl.extend(t, &osmiav1.ExtendRequest{
		Target:  &osmiav1.ExtendRequest_Delivery{Delivery: "c"},
		Receipt: receipt,
	}); out.code != 0 {
		t.Errorf("Extend during DISK_FULL failed: %s", out)
	}

	// Advance past 3 schedule minutes during DISK_FULL and confirm blocked_reason = 'DISK_FULL' with 0 skips.
	advanceClock(control, 3*time.Minute)
	if !procrunner.Until(processLimit, func() bool {
		advanceClock(control, time.Second)
		rows := cl.queryNotRecorded(t, "", "SELECT blocked_reason, skipped_count FROM system.schedule_stats WHERE schedule_name = 'sc'")
		if len(rows) == 1 && rows[0].GetValues()[0].GetStringValue() == "DISK_FULL" {
			return rows[0].GetValues()[1].GetUint64Value() == 0
		}
		procrunner.WaitWallClockAdvance(t, 100*time.Millisecond)
		return false
	}) {
		t.Fatal("schedule did not enter blocked_reason = 'DISK_FULL' with 0 skips")
	}

	// Clear DISK_FULL and verify schedule fires once and counts earlier due minutes MISSED.
	control(`{"op":"space","name":"disk_space","mode":"clear"}`)
	if !procrunner.Until(processLimit, func() bool {
		rows := cl.queryNotRecorded(t, "", "SELECT blocked_reason, skipped_count FROM system.schedule_stats WHERE schedule_name = 'sc'")
		if len(rows) == 1 {
			if _, isNull := rows[0].GetValues()[0].GetKind().(*osmiav1.Value_Null); isNull && rows[0].GetValues()[1].GetUint64Value() >= 2 {
				return true
			}
		}
		procrunner.WaitWallClockAdvance(t, 100*time.Millisecond)
		return false
	}) {
		rows := cl.queryNotRecorded(t, "", "SELECT blocked_reason, skipped_count FROM system.schedule_stats WHERE schedule_name = 'sc'")
		t.Fatalf("schedule did not clear DISK_FULL and record MISSED skips after recovery: %v", rows)
	}

	cs.close(t)
	if code := s.stop(t); code != 0 {
		t.Fatalf("server exited with %d, want 0", code)
	}
}

func TestDiskFullAuthFenceNineStagePrecedence(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)
	p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--auth"})
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("server exited with %d, want 0", code)
		}
	}()

	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	newAuth := func(token string) *client {
		var protocols http.Protocols
		protocols.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &protocols}
		t.Cleanup(tr.CloseIdleConnections)
		hc := &http.Client{Transport: headerTransport{
			base:   tr,
			header: http.Header{"Authorization": {"Bearer " + token}},
		}}
		cc := connect.NewClient(connecthttp.NewTransport(hc, s.baseURL(), connecthttp.WithGRPC(), connecthttp.WithReadMaxBytes(clientReadMaxBytes)))
		return &client{db: osmiav1connect.NewDatabaseServiceClient(cc), srv: s, mode: sendBatch}
	}
	admin := newAuth(string(rawAdmin))
	selTok, selSum := makeBearerToken(t)
	wriTok, wriSum := makeBearerToken(t)
	badTok, _ := makeBearerToken(t)

	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TENANT TYPE tk_string AS STRING"),
			sqlStep("CREATE TABLE t (tn tk_string, id INT64, v INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
			sqlStep("CREATE ROLE app_select"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO app_select"),
			sqlStep("GRANT SELECT ON TABLE public.t TO app_select"),
			sqlStep("CREATE ROLE app_writer"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO app_writer"),
			sqlStep("GRANT SELECT, INSERT ON TABLE public.t TO app_writer"),
			sqlStep("CREATE TOKEN sel_tok WITH (role = 'app_select', sha256 = '" + selSum + "')"),
			sqlStep("CREATE TOKEN wri_tok WITH (role = 'app_writer', sha256 = '" + wriSum + "')"),
		},
	}); err != nil {
		t.Fatalf("admin setup ExecuteCatalogTx: %v", err)
	}

	unauth := newClient(t, s, entryGRPC)
	badAuth := newAuth(badTok)
	reader := newAuth(selTok)
	writer := newAuth(wriTok)

	// Seed rows and long-TTL idempotency records before DISK_FULL.
	for _, tn := range []string{"fenced", "open"} {
		if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
			Tenant: tenantKey(tn),
			Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (1, 10)")},
		}); out.code != 0 {
			t.Fatalf("seed tenant %s: %s", tn, out)
		}
	}
	batchReplayReq := &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("open"),
		IdempotencyKey: "k-batch-replay",
		IdempotencyTtl: durationpb.New(2 * time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (2, 20)")},
	}
	if out := writer.executeTx(t, batchReplayReq); out.code != 0 {
		t.Fatalf("seed batch replay record: %s", out)
	}
	txReplayBegin := &osmiav1.BeginTx{
		Tenant:         tenantKey("open"),
		IdempotencyKey: "k-tx-replay",
		IdempotencyTtl: durationpb.New(2 * time.Hour),
	}
	txSeed := writer.begin(t, txReplayBegin)
	if out, _ := txSeed.call(t, "Execute", executeMessage(sqlStep("INSERT INTO t (id, v) VALUES (3, 30)"))); out.code != 0 {
		t.Fatalf("seed interactive replay Execute: %s", out)
	}
	if out, _ := txSeed.call(t, "Commit", commitMessage); out.code != 0 {
		t.Fatalf("seed interactive replay Commit: %s", out)
	}
	if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("fenced"),
		FenceToken: fenceToken("fenced"),
		Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
	}); out.code != 0 {
		t.Fatalf("fence tenant: %s", out)
	}

	// Enter DISK_FULL (authenticate /metrics scrape with admin bearer token).
	mReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	mReq.Header.Set("Authorization", "Bearer "+string(rawAdmin))
	mResp, err := http.DefaultClient.Do(mReq)
	if err != nil {
		t.Fatal(err)
	}
	if mResp.StatusCode != http.StatusOK {
		_ = mResp.Body.Close()
		t.Fatalf("GET /metrics = %d, want 200", mResp.StatusCode)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(mResp.Body)
	if cerr := mResp.Body.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if err != nil {
		t.Fatalf("parse /metrics: %v", err)
	}
	stopSeries := families["osmia_disk_write_stop_bytes"].GetMetric()
	if len(stopSeries) != 1 || stopSeries[0].GetGauge() == nil {
		t.Fatalf("/metrics has %d series of osmia_disk_write_stop_bytes, want one gauge", len(stopSeries))
	}
	stopBytes := uint64(stopSeries[0].GetGauge().GetValue())
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0 on durable server")
	}
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes/2))

	// 1. Unauthenticated (missing and invalid bearer) beats TENANT_FENCED and DISK_FULL.
	for name, cl := range map[string]*client{"missing_auth": unauth, "bad_bearer": badAuth} {
		_, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
			Tenant: tenantKey("fenced"),
			Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (10, 100)")},
		})
		if connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Errorf("%s ExecuteTx on fenced+DISK_FULL = %v, want Unauthenticated", name, err)
		}
		tx := cl.transaction(t)
		if out, _ := tx.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{Tenant: tenantKey("fenced")})); out.code != connect.CodeUnauthenticated {
			t.Errorf("%s Transaction on fenced+DISK_FULL = %s, want Unauthenticated", name, out)
		}
	}

	// 2. PERMISSION_DENIED beats TENANT_FENCED and DISK_FULL (batch, interactive, catalog TTL>1h).
	for name, req := range map[string]*osmiav1.ExecuteTxRequest{
		"fenced_insert": {
			Tenant: tenantKey("fenced"),
			Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (11, 110)")},
		},
		"fenced_insert_ttl_over_1h": {
			Tenant:         tenantKey("fenced"),
			IdempotencyKey: "k-denied-long",
			IdempotencyTtl: durationpb.New(2 * time.Hour),
			Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (12, 120)")},
		},
	} {
		if out := reader.executeTx(t, req); out.code != connect.CodePermissionDenied {
			t.Errorf("reader ExecuteTx %s = %s, want PermissionDenied", name, out)
		}
	}
	txDenied := reader.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("fenced")})
	if out, _ := txDenied.call(t, "Execute", executeMessage(sqlStep("INSERT INTO t (id, v) VALUES (13, 130)"))); out.code != connect.CodePermissionDenied {
		t.Errorf("reader Transaction Execute on fenced+DISK_FULL = %s, want PermissionDenied", out)
	}
	catRes, catErr := reader.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		IdempotencyKey: "k-cat-denied-long",
		IdempotencyTtl: durationpb.New(2 * time.Hour),
		Statements:     []*osmiav1.SqlStep{sqlStep("CREATE TABLE public.denied_x (id INT64, PRIMARY KEY (id))")},
	})
	if out := outcomeOf(t, "ExecuteCatalogTx", catRes, catErr); out.code != connect.CodePermissionDenied {
		t.Errorf("reader ExecuteCatalogTx with TTL>1h under DISK_FULL = %s, want PermissionDenied", out)
	}

	// 3. Authorized caller on fenced tenant gets TENANT_FENCED ahead of DISK_FULL.
	if out := writer.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant: tenantKey("fenced"),
		Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (14, 140)")},
	}); out.reason != "TENANT_FENCED" {
		t.Errorf("writer ExecuteTx on fenced+DISK_FULL = %s, want TENANT_FENCED", out)
	}
	if out := writer.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("fenced"),
		IdempotencyKey: "k-fenced-writer-long",
		IdempotencyTtl: durationpb.New(2 * time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (14, 140)")},
	}); out.reason != "TENANT_FENCED" {
		t.Errorf("writer ExecuteTx on fenced+DISK_FULL with TTL>1h = %s, want TENANT_FENCED", out)
	}
	txFenced := writer.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("fenced")})
	if out, _ := txFenced.call(t, "Execute", executeMessage(sqlStep("INSERT INTO t (id, v) VALUES (15, 150)"))); out.reason != "TENANT_FENCED" {
		t.Errorf("writer Transaction Execute on fenced+DISK_FULL = %s, want TENANT_FENCED", out)
	}
	txFencedLong := writer.begin(t, &osmiav1.BeginTx{
		Tenant:         tenantKey("fenced"),
		IdempotencyKey: "k-fenced-tx-writer-long",
		IdempotencyTtl: durationpb.New(2 * time.Hour),
	})
	if out, _ := txFencedLong.call(t, "Execute", executeMessage(sqlStep("INSERT INTO t (id, v) VALUES (15, 150)"))); out.reason != "TENANT_FENCED" {
		t.Errorf("writer Transaction Execute on fenced+DISK_FULL with TTL>1h = %s, want TENANT_FENCED", out)
	}

	// 4. Authorized caller on unfenced tenant gets DISK_FULL ahead of step_params and Assert.resolve.
	if out := writer.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant: tenantKey("open"),
		Steps: []*osmiav1.SqlStep{
			sqlStep("SELECT id FROM t WHERE id = 1"),
			{
				Sql:        "INSERT INTO t (id, v) VALUES ($x, 1)",
				StepParams: map[string]*osmiav1.StepRef{"x": refCol(0, "no_such_col")},
			},
		},
	}); out.reason != "DISK_FULL" {
		t.Errorf("writer ExecuteTx bad step_params under DISK_FULL = %s, want DISK_FULL", out)
	}
	badAssertStep := &osmiav1.SqlStep{
		Sql: "INSERT INTO t (id, v) VALUES (16, 160)",
		Assert: &osmiav1.Assertion{
			Changed: &osmiav1.CountBound{
				Op:     osmiav1.BoundOp_BOUND_OP_EQ,
				Target: &osmiav1.CountBound_Param{Param: "missing_param"},
			},
		},
	}
	if out := writer.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant: tenantKey("open"),
		Steps:  []*osmiav1.SqlStep{badAssertStep},
	}); out.reason != "DISK_FULL" {
		t.Errorf("writer ExecuteTx bad Assert.resolve under DISK_FULL = %s, want DISK_FULL", out)
	}
	txAssert := writer.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("open")})
	if out, _ := txAssert.call(t, "Execute", executeMessage(badAssertStep)); out.reason != "DISK_FULL" {
		t.Errorf("writer Transaction Execute bad Assert.resolve under DISK_FULL = %s, want DISK_FULL", out)
	}

	// 5. Cached idempotency replay (TTL > 1h) still wins ahead of DISK_FULL.
	if out, res := writer.executeTxResponse(t, batchReplayReq); out.code != 0 || !res.GetReplayed() {
		t.Errorf("batch replay with TTL>1h under DISK_FULL = (%s, replayed=%v), want OK with replayed=true", out, res.GetReplayed())
	}
	txReplay := writer.transaction(t)
	if out, res := txReplay.call(t, "BeginTx", beginMessage(txReplayBegin)); out.code != 0 || !res.GetCommitted().GetReplayed() {
		t.Errorf("interactive replay with TTL>1h under DISK_FULL = (%s, replayed=%v), want OK with replayed=true", out, res.GetCommitted().GetReplayed())
	}

	// 6. Unauthorized replay probe under DISK_FULL returns PERMISSION_DENIED (never IDEMPOTENCY_KEY_REUSED or DISK_FULL).
	if out := reader.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("open"),
		IdempotencyKey: "k-batch-replay",
		IdempotencyTtl: durationpb.New(2 * time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (99, 990)")},
	}); out.code != connect.CodePermissionDenied {
		t.Errorf("unauthorized replay probe under DISK_FULL = %s, want PermissionDenied", out)
	}
}
