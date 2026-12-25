package conformance

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func scrapeMetrics(t *testing.T, s *osmiaServer, bearer string) map[string]*dto.MetricFamily {
	t.Helper()
	if bearer == "" {
		return endpointsScrape(t, s)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+bearer)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", res.StatusCode)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	fams, err := parser.TextToMetricFamilies(res.Body)
	if err != nil {
		t.Fatalf("parse /metrics: %v", err)
	}
	return fams
}

func watchMetricSum(t *testing.T, s *osmiaServer, bearer, name, shardID string) float64 {
	t.Helper()
	var sum float64
	for _, m := range scrapeMetrics(t, s, bearer)[name].GetMetric() {
		if endpointsLabels(m)["shard_id"] != shardID {
			continue
		}
		switch {
		case m.GetGauge() != nil:
			sum += m.GetGauge().GetValue()
		case m.GetCounter() != nil:
			sum += m.GetCounter().GetValue()
		}
	}
	return sum
}

func watchEventCounter(t *testing.T, s *osmiaServer, bearer, shardID, outcome string) float64 {
	t.Helper()
	for _, m := range scrapeMetrics(t, s, bearer)["osmia_watch_events_total"].GetMetric() {
		lbl := endpointsLabels(m)
		if lbl["shard_id"] == shardID && lbl["outcome"] == outcome {
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

func findWatchRow(t *testing.T, cl *client, pred func(map[string]*osmiav1.Value) bool) map[string]*osmiav1.Value {
	t.Helper()
	var found map[string]*osmiav1.Value
	ok := procrunner.Until(5*time.Second, func() bool {
		_, rows := queryRowsMap(t, cl, "SELECT * FROM system.watches")
		for _, r := range rows {
			if pred(r) {
				found = r
				return true
			}
		}
		return false
	})
	if !ok {
		_, rows := queryRowsMap(t, cl, "SELECT * FROM system.watches")
		t.Fatalf("did not find expected row in system.watches; got %v", rows)
	}
	return found
}

func TestSystemWatchesAndKillWatch(t *testing.T) {
	parallel(t)
	e := newAuthMatrixEnv(t, false)
	assertOK(t, "create schema and tenant type", execCatalogErr(t, e.admin,
		"CREATE SCHEMA s1",
		"CREATE TENANT TYPE tk_string AS STRING",
	))
	assertOK(t, "create tables", execCatalogErr(t, e.admin,
		"CREATE TABLE s1.sw_tbl (id INT64, note STRING, PRIMARY KEY (id))",
		"CREATE TABLE s1.sw_shared (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
		"CREATE TABLE s1.sw_ten (tn tk_string, id INT64, v STRING, PRIMARY KEY (id)) TENANT KEY (tn)",
	))
	assertOK(t, "seed rows", func() error {
		if out := e.admin.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
			sqlStep("INSERT INTO s1.sw_tbl (id, note) VALUES (42, 'super-secret-literal')"),
			sqlStep("INSERT INTO s1.sw_shared (id, lim) VALUES (1, 10)"),
		}}); out.code != 0 {
			return fmt.Errorf("seed global: %s", out)
		}
		if out := e.admin.executeTx(t, &osmiav1.ExecuteTxRequest{
			Tenant: tenantKey("t1"),
			Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO s1.sw_ten (id, v) VALUES (1, 'ta')")},
		}); out.code != 0 {
			return fmt.Errorf("seed tenant: %s", out)
		}
		return nil
	}())

	staticClient := createRoleWithToken(t, e.s, e.admin, "sw_role", "tok_sw_static",
		"GRANT SELECT ON TABLE s1.sw_tbl TO sw_role",
		"GRANT SELECT ON TABLE s1.sw_shared TO sw_role",
		"GRANT SELECT ON TABLE s1.sw_ten TO sw_role",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO sw_role",
	)
	readAll := e.newRoleClient(t, "sw_ra", "GRANT read_all TO %s")
	monitor := e.newRoleClient(t, "sw_mon", "GRANT monitor TO %s")
	selectWatches := e.newRoleClient(t, "sw_sel", "GRANT SELECT ON TABLE system.watches TO %s")

	key, jwk := makeSigningJWK("sw-kid")
	jwksSrv := startJWKSServer(t, false, mustEncodeJWKS(t, jwk))
	assertOK(t, "create issuers", execCatalogErr(t, e.admin,
		fmt.Sprintf("CREATE TOKEN ISSUER sw_iss FOR 'https://sw.example.invalid' WITH (jwks_url = '%s', audience = 'osmia', roles = ARRAY['sw_role'], role_claim = 'roles')", jwksSrv.URL()),
		fmt.Sprintf("CREATE TOKEN ISSUER sw_bound_iss FOR 'https://sw-bound.example.invalid' WITH (jwks_url = '%s', audience = 'osmia', roles = ARRAY['admin'], tenant_type = 'tk_string', tenant_claim = 'tenant_id')", jwksSrv.URL()),
	))
	unboundJWT := mustSignJWT(t, key, "ES256", "sw-kid", map[string]any{
		"iss":   "https://sw.example.invalid",
		"aud":   "osmia",
		"sub":   "watch-jwt-user",
		"roles": []string{"sw_role", "unconfigured_ext_role"},
		"exp":   (clock.Real{}).Now().Add(time.Hour).Unix(),
	})
	boundJWT := mustSignJWT(t, key, "ES256", "sw-kid", map[string]any{
		"iss":       "https://sw-bound.example.invalid",
		"aud":       "osmia",
		"sub":       "tenant-admin",
		"tenant_id": "t1",
		"exp":       (clock.Real{}).Now().Add(time.Hour).Unix(),
	})
	jwtClient := newBearerClient(t, e.s, unboundJWT)
	boundAdmin := newBearerClient(t, e.s, boundJWT)

	// 1. Category 2 auth & mode matrix for system.watches.
	invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
	e.admin.queryFailsIn(t, "t1", "SELECT * FROM system.watches", invalid)
	boundAdmin.queryFailsIn(t, "t1", "SELECT * FROM system.watches", invalid)
	for _, cl := range []*client{monitor, selectWatches, readAll} {
		assertPermDenied(t, "non-admin mode1 system.watches", drainQueryErr(t, cl, &osmiav1.QueryRequest{Tenant: tenantKey("t1"), Sql: "SELECT * FROM system.watches"}))
	}
	for _, cl := range []*client{e.admin, monitor, selectWatches, readAll} {
		cl.queryFailsIn(t, "", "CROSS TENANT SELECT * FROM system.watches", invalid)
	}
	assertPermDenied(t, "tenant-bound JWT mode3 system.watches", drainQueryErr(t, boundAdmin, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM system.watches"}))
	assertPermDenied(t, "tenant-bound JWT mode2 system.watches", drainQueryErr(t, boundAdmin, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.watches"}))
	assertPermDenied(t, "read_all mode2 system.watches", drainQueryErr(t, readAll, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.watches"}))

	wantCols := viewColumns(systemviews.Watches)
	if len(wantCols) != 16 {
		t.Fatalf("system.watches column count = %d, want 16", len(wantCols))
	}
	for label, cl := range map[string]*client{"select_watches": selectWatches, "monitor": monitor, "admin": e.admin} {
		cols, _ := queryRowsMap(t, cl, "SELECT * FROM system.watches")
		if len(cols) != 16 {
			t.Fatalf("%s got %d columns, want 16", label, len(cols))
		}
		for i := range cols {
			if cols[i].GetName() != wantCols[i].GetName() || cols[i].GetType() != wantCols[i].GetType() {
				t.Errorf("%s col %d = (%s, %s), want (%s, %s)", label, i, cols[i].GetName(), cols[i].GetType(), wantCols[i].GetName(), wantCols[i].GetType())
			}
		}
	}

	// 2. KILL WATCH checks unbound admin BEFORE evaluating <expr>.
	for label, cl := range map[string]*client{"monitor": monitor, "read_all": readAll, "select_watches": selectWatches, "tenant_bound_admin_jwt": boundAdmin} {
		for _, badSQL := range []string{"KILL WATCH 123", "KILL WATCH NULL"} {
			_, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: badSQL})
			assertPermDenied(t, label+" "+badSQL, err)
		}
	}
	checkFailure(t, "admin KILL WATCH 123", e.admin.control(t, &osmiav1.ControlRequest{Sql: "KILL WATCH 123"}),
		failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "11"}})
	checkFailure(t, "admin KILL WATCH NULL", e.admin.control(t, &osmiav1.ControlRequest{Sql: "KILL WATCH NULL"}),
		failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"})
	checkFailure(t, "admin KILL WATCH $id=NULL", e.admin.control(t, &osmiav1.ControlRequest{
		Sql:    "KILL WATCH $id",
		Params: map[string]*osmiav1.Value{"id": nullValue()},
	}), failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"})

	auditsBeforeMissing := len(auditEventsFromLines(t, e.s.p.logLines()))
	for _, idLit := range []string{"00000000-0000-0000-0000-000000000000", "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8099"} {
		res, err := e.admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "KILL WATCH '" + idLit + "'"})
		if err != nil || res.GetCount() != 0 || res.GetChanged() {
			t.Fatalf("missing KILL WATCH %s = (%v, %v), want Count=0 Changed=false", idLit, res, err)
		}
	}
	if got := len(auditEventsFromLines(t, e.s.p.logLines())); got != auditsBeforeMissing {
		t.Fatalf("missing/zero KILL WATCH emitted %d audit lines, want 0", got-auditsBeforeMissing)
	}

	// Obtain a real watermark to verify after_watermark never leaks into statement/fingerprint.
	wSeed, stSeed := openWatch(t, t.Context(), staticClient, &osmiav1.WatchRequest{Sql: "SELECT id FROM s1.sw_tbl WHERE id = 42"})
	wmSeed := wSeed.GetWatermark()
	if wmSeed == "" {
		_ = stSeed.Close()
		t.Fatal("seed Watch returned empty watermark")
	}
	changedBefore := watchEventCounter(t, e.s, e.adminTok, "global", "changed")
	if out := e.admin.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep("UPDATE s1.sw_tbl SET note = 'seed-updated' WHERE id = 42")}}); out.code != 0 {
		_ = stSeed.Close()
		t.Fatalf("trigger seed watch change: %s", out)
	}
	lastSeed, seedOut := awaitWatchEnd(t, stSeed)
	if seedOut.code != 0 || lastSeed.GetState() != osmiav1.WatchState_WATCH_STATE_CHANGED {
		t.Fatalf("seed watch end = (%+v, %s), want OK CHANGED", lastSeed, seedOut)
	}
	if got := watchEventCounter(t, e.s, e.adminTok, "global", "changed"); got != changedBefore+1 {
		t.Fatalf(`osmia_watch_events_total{shard_id="global",outcome="changed"} = %v, want %v`, got, changedBefore+1)
	}

	// 3. Open 3 concurrent Watches:
	//    (a) static token with literals and parameter
	//    (b) unbound JWT on tenant table referencing SHARED table + after_watermark
	//    (c) > 4 KiB normalized SQL to verify statement_truncated = TRUE
	var aliasParts []string
	for i := range 160 {
		aliasParts = append(aliasParts, fmt.Sprintf("id AS watch_trunc_alias_%04d_extra", i))
	}
	longSQL := "SELECT " + strings.Join(aliasParts, ", ") + " FROM s1.sw_tbl WHERE id = 42"

	wStatic, stStatic := openWatch(t, t.Context(), staticClient, &osmiav1.WatchRequest{
		Sql:            "SELECT id FROM s1.sw_tbl WHERE id = 42 AND note = $p1",
		Params:         map[string]*osmiav1.Value{"p1": stringValue("super-secret-param")},
		AfterWatermark: lastSeed.GetWatermark(),
	})
	defer func() { _ = stStatic.Close() }()
	if wStatic.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
		t.Fatalf("static Watch initial = %+v, want WATCHING", wStatic)
	}
	wJWT, stJWT := openWatch(t, t.Context(), jwtClient, &osmiav1.WatchRequest{
		Tenant: tenantKey("t1"),
		Sql:    "SELECT id FROM s1.sw_ten WHERE EXISTS (SELECT 1 FROM s1.sw_shared WHERE id = 1)",
	})
	defer func() { _ = stJWT.Close() }()
	if wJWT.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
		t.Fatalf("jwt Watch initial = %+v, want WATCHING", wJWT)
	}
	wLong, stLong := openWatch(t, t.Context(), staticClient, &osmiav1.WatchRequest{Sql: longSQL})
	defer func() { _ = stLong.Close() }()
	if wLong.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
		t.Fatalf("long Watch initial = %+v, want WATCHING", wLong)
	}

	// Verify active and read_record_bytes gauges for global shard (static + long watches).
	if got := watchMetricSum(t, e.s, e.adminTok, "osmia_watches_active", "global"); got != 2 {
		t.Fatalf(`osmia_watches_active{shard_id="global"} = %v, want 2`, got)
	}
	if got := watchMetricSum(t, e.s, e.adminTok, "osmia_watch_read_record_bytes", "global"); got <= 0 {
		t.Fatalf(`osmia_watch_read_record_bytes{shard_id="global"} = %v, want > 0`, got)
	}

	// Verify all 16 columns on static token row.
	staticRow := findWatchRow(t, monitor, func(r map[string]*osmiav1.Value) bool {
		return r["token_name"].GetStringValue() == "tok_sw_static" && !r["statement_truncated"].GetBoolValue()
	})
	if staticRow["id"].GetUuidValue() == "" || staticRow["id"].GetUuidValue() == "00000000-0000-0000-0000-000000000000" {
		t.Fatalf("static watch id = %v, want non-zero UUID", staticRow["id"])
	}
	if got := staticRow["node_id"].GetStringValue(); got != "local" {
		t.Fatalf("static watch node_id = %q, want local", got)
	}
	if got := staticRow["shard_id"].GetStringValue(); got != "global" {
		t.Fatalf("static watch shard_id = %q, want global", got)
	}
	if _, ok := staticRow["tenant_type"].GetKind().(*osmiav1.Value_Null); !ok {
		t.Fatalf("static watch tenant_type = %v, want NULL", staticRow["tenant_type"])
	}
	if _, ok := staticRow["tenant"].GetKind().(*osmiav1.Value_Null); !ok {
		t.Fatalf("static watch tenant = %v, want NULL", staticRow["tenant"])
	}
	if _, ok := staticRow["tag"].GetKind().(*osmiav1.Value_Null); !ok {
		t.Fatalf("static watch tag = %v, want NULL", staticRow["tag"])
	}
	if roles := staticRow["role_names"].GetArrayValue().GetValues(); len(roles) != 1 || roles[0].GetStringValue() != "sw_role" {
		t.Fatalf("static watch role_names = %v, want [sw_role]", roles)
	}
	if _, ok := staticRow["token_issuer_name"].GetKind().(*osmiav1.Value_Null); !ok {
		t.Fatalf("static watch token_issuer_name = %v, want NULL", staticRow["token_issuer_name"])
	}
	if _, ok := staticRow["subject"].GetKind().(*osmiav1.Value_Null); !ok {
		t.Fatalf("static watch subject = %v, want NULL", staticRow["subject"])
	}
	if staticRow["started_at"].GetTimestampValue().AsTime().IsZero() {
		t.Fatalf("static watch started_at is zero")
	}
	if fp := staticRow["fingerprint"].GetStringValue(); len(fp) != 64 {
		t.Fatalf("static watch fingerprint = %q, want 64-char hex", fp)
	}
	staticStmt := staticRow["statement"].GetStringValue()
	if staticStmt != "SELECT id FROM s1.sw_tbl WHERE id = ? AND note = $p1" {
		t.Fatalf("static watch statement = %q", staticStmt)
	}
	for _, secret := range []string{"42", "super-secret-param", "super-secret-literal", wmSeed, lastSeed.GetWatermark()} {
		if strings.Contains(staticStmt, secret) || strings.Contains(staticRow["fingerprint"].GetStringValue(), secret) {
			t.Fatalf("static watch leaked %q into statement/fingerprint: %q", secret, staticStmt)
		}
	}
	if staticRow["read_record_bytes"].GetUint64Value() == 0 {
		t.Fatalf("static watch read_record_bytes = 0, want > 0")
	}
	if staticRow["reads_shared"].GetBoolValue() {
		t.Fatalf("static watch reads_shared = true, want false")
	}

	// Verify all 16 columns on JWT row (including DB-existing direct role filtering and watermark redaction).
	jwtRow := findWatchRow(t, monitor, func(r map[string]*osmiav1.Value) bool {
		return r["token_issuer_name"].GetStringValue() == "sw_iss"
	})
	if got := jwtRow["tenant_type"].GetStringValue(); got != "public.tk_string" {
		t.Fatalf("jwt watch tenant_type = %q, want public.tk_string", got)
	}
	if got := jwtRow["tenant"].GetStringValue(); got != "t1" {
		t.Fatalf("jwt watch tenant = %q, want t1", got)
	}
	if _, ok := jwtRow["tag"].GetKind().(*osmiav1.Value_Null); !ok {
		t.Fatalf("jwt watch tag = %v, want NULL", jwtRow["tag"])
	}
	if _, ok := jwtRow["token_name"].GetKind().(*osmiav1.Value_Null); !ok {
		t.Fatalf("jwt watch token_name = %v, want NULL", jwtRow["token_name"])
	}
	if got := jwtRow["subject"].GetStringValue(); got != "watch-jwt-user" {
		t.Fatalf("jwt watch subject = %q, want watch-jwt-user", got)
	}
	if roles := jwtRow["role_names"].GetArrayValue().GetValues(); len(roles) != 1 || roles[0].GetStringValue() != "sw_role" {
		t.Fatalf("jwt watch role_names = %v, want [sw_role] only", roles)
	}
	jwtStmt := jwtRow["statement"].GetStringValue()
	if jwtStmt != "SELECT id FROM s1.sw_ten WHERE EXISTS (SELECT ? FROM s1.sw_shared WHERE id = ?)" {
		t.Fatalf("jwt watch statement = %q", jwtStmt)
	}
	if !jwtRow["reads_shared"].GetBoolValue() {
		t.Fatalf("jwt watch reads_shared = false, want true")
	}
	jwtShard := jwtRow["shard_id"].GetStringValue()
	if !strings.HasPrefix(jwtShard, "shard_") {
		t.Fatalf("jwt watch shard_id = %q, want shard_*", jwtShard)
	}
	if got := watchMetricSum(t, e.s, e.adminTok, "osmia_watches_active", jwtShard); got != 1 {
		t.Fatalf("osmia_watches_active{shard_id=%q} = %v, want 1", jwtShard, got)
	}
	if got := watchMetricSum(t, e.s, e.adminTok, "osmia_watch_read_record_bytes", jwtShard); got <= 0 {
		t.Fatalf("osmia_watch_read_record_bytes{shard_id=%q} = %v, want > 0", jwtShard, got)
	}

	// Verify 4 KiB statement truncation.
	longRow := findWatchRow(t, monitor, func(r map[string]*osmiav1.Value) bool {
		return r["statement_truncated"].GetBoolValue()
	})
	const maxNormalizedSQLBytes = 4096
	if got := len(longRow["statement"].GetStringValue()); got != maxNormalizedSQLBytes {
		t.Fatalf("truncated statement length = %d, want %d", got, maxNormalizedSQLBytes)
	}

	// Verify rows are sorted by (started_at, id).
	_, allRows := queryRowsMap(t, monitor, "SELECT * FROM system.watches")
	for i := 1; i < len(allRows); i++ {
		prevT := allRows[i-1]["started_at"].GetTimestampValue().AsTime()
		curT := allRows[i]["started_at"].GetTimestampValue().AsTime()
		if curT.Before(prevT) || (curT.Equal(prevT) && allRows[i]["id"].GetUuidValue() < allRows[i-1]["id"].GetUuidValue()) {
			t.Fatalf("system.watches rows not sorted by (started_at, id): %v before %v", allRows[i-1], allRows[i])
		}
	}

	// 4. Lowercase `kill watch $id` terminates static Watch with QUERY_KILLED and emits 1 normalized audit event with watch_id.
	staticID := staticRow["id"].GetUuidValue()
	killRes, err := e.admin.db.Control(t.Context(), &osmiav1.ControlRequest{
		Sql:    "kill watch $id",
		Params: map[string]*osmiav1.Value{"id": uuidValue(staticID)},
	})
	if err != nil || killRes.GetCount() != 0 || !killRes.GetChanged() {
		t.Fatalf("KILL WATCH live = (%v, %v), want Count=0 Changed=true", killRes, err)
	}
	_, killedOut := awaitWatchEnd(t, stStatic)
	checkFailure(t, "killed Watch", killedOut, failure{code: connect.CodeCanceled, reason: "QUERY_KILLED"})

	lines := awaitLogLines(t, e.s.p, 1, func(l outputLine) bool {
		return l.fields["event"] == "audit" && l.fields["watch_id"] == staticID
	})
	if len(lines) != 1 || lines[0].fields["statement"] != "KILL WATCH $id" {
		t.Fatalf("unexpected KILL WATCH audit line: %+v", lines)
	}

	// Repeating KILL WATCH returns Changed=false and emits no extra audit line.
	auditsAfterKill := len(auditEventsFromLines(t, e.s.p.logLines()))
	againRes, err := e.admin.db.Control(t.Context(), &osmiav1.ControlRequest{
		Sql:    "KILL WATCH $id",
		Params: map[string]*osmiav1.Value{"id": uuidValue(staticID)},
	})
	if err != nil || againRes.GetCount() != 0 || againRes.GetChanged() {
		t.Fatalf("repeat KILL WATCH = (%v, %v), want Count=0 Changed=false", againRes, err)
	}
	if got := len(auditEventsFromLines(t, e.s.p.logLines())); got != auditsAfterKill {
		t.Fatalf("repeat KILL WATCH emitted %d audit lines, want 0", got-auditsAfterKill)
	}

	// 5. Trigger catalog_changed event metric via DROP TABLE on s1.sw_tbl (wakes longWatch).
	catChangedBefore := watchEventCounter(t, e.s, e.adminTok, "global", "catalog_changed")
	if err := execCatalogErr(t, e.admin, "DROP TABLE s1.sw_tbl"); err != nil {
		t.Fatalf("drop watched table failed: %v", err)
	}
	lastLong, longOut := awaitWatchEnd(t, stLong)
	if longOut.code != 0 || lastLong.GetState() != osmiav1.WatchState_WATCH_STATE_CHANGED {
		t.Fatalf("long watch after DDL = (%+v, %s), want OK CHANGED", lastLong, longOut)
	}
	if got := watchEventCounter(t, e.s, e.adminTok, "global", "catalog_changed"); got != catChangedBefore+1 {
		t.Fatalf(`osmia_watch_events_total{shard_id="global",outcome="catalog_changed"} = %v, want %v`, got, catChangedBefore+1)
	}

	// Kill remaining JWT Watch and verify active gauge returns to 0.
	jwtID := jwtRow["id"].GetUuidValue()
	if res, err := e.admin.db.Control(t.Context(), &osmiav1.ControlRequest{
		Sql:    "KILL WATCH $id",
		Params: map[string]*osmiav1.Value{"id": uuidValue(jwtID)},
	}); err != nil || !res.GetChanged() {
		t.Fatalf("KILL WATCH jwt = (%v, %v), want Changed=true", res, err)
	}
	_, jwtEnd := awaitWatchEnd(t, stJWT)
	checkFailure(t, "killed jwt Watch", jwtEnd, failure{code: connect.CodeCanceled, reason: "QUERY_KILLED"})
	if !procrunner.Until(5*time.Second, func() bool {
		return watchMetricSum(t, e.s, e.adminTok, "osmia_watches_active", "global") == 0 &&
			watchMetricSum(t, e.s, e.adminTok, "osmia_watches_active", jwtShard) == 0
	}) {
		t.Fatalf("osmia_watches_active did not return to 0 (global=%v, %s=%v)",
			watchMetricSum(t, e.s, e.adminTok, "osmia_watches_active", "global"),
			jwtShard,
			watchMetricSum(t, e.s, e.adminTok, "osmia_watches_active", jwtShard))
	}

	// Concurrent reads of system.watches remain leak-free.
	if err := testworkers.Each(8, func(int) error {
		_, _ = queryRowsMap(t, monitor, "SELECT * FROM system.watches")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestKillWatchDuringDiskFullAndZeroWindowStalledClient(t *testing.T) {
	parallel(t)
	// Subcase A: Watch + KILL WATCH succeed during DISK_FULL.
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)
	p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t, sqlStep("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"))
	cl.batch(t, sqlStep("INSERT INTO items (id, v) VALUES (1, 'a')"))

	stopBytes := uint64(gauge(t, s, "osmia_disk_write_stop_bytes"))
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0")
	}
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes/2))

	w, st := openWatch(t, t.Context(), cl, &osmiav1.WatchRequest{Sql: "SELECT id, v FROM items WHERE id = 1"})
	if w.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
		t.Fatalf("Watch under DISK_FULL = %+v, want WATCHING", w)
	}
	row := findWatchRow(t, cl, func(r map[string]*osmiav1.Value) bool {
		return r["statement"].GetStringValue() == "SELECT id, v FROM items WHERE id = ?"
	})
	wid := row["id"].GetUuidValue()
	killRes, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{
		Sql:    "KILL WATCH $id",
		Params: map[string]*osmiav1.Value{"id": uuidValue(wid)},
	})
	if err != nil || killRes.GetCount() != 0 || !killRes.GetChanged() {
		t.Fatalf("KILL WATCH under DISK_FULL = (%v, %v), want Count=0 Changed=true", killRes, err)
	}
	_, endOut := awaitWatchEnd(t, st)
	checkFailure(t, "Watch killed under DISK_FULL", endOut, failure{code: connect.CodeCanceled, reason: "QUERY_KILLED"})
	dfLines := awaitLogLines(t, p, 1, func(l outputLine) bool {
		return l.fields["event"] == "audit" && l.fields["watch_id"] == wid
	})
	if len(dfLines) != 1 {
		t.Fatalf("DISK_FULL KILL WATCH audit lines = %+v, want 1", dfLines)
	}
	control(`{"op":"space","name":"disk_space","mode":"clear"}`)

	// Subcase B: Zero-window stalled client Watch is evicted promptly by KILL WATCH.
	conn, err := dialPostDequeueStalledWatch(s.addr, "SELECT id, v FROM items WHERE id = 1")
	if err != nil {
		t.Fatalf("dialPostDequeueStalledWatch: %v", err)
	}
	defer func() { _ = conn.Close() }()
	stalledRow := findWatchRow(t, cl, func(r map[string]*osmiav1.Value) bool {
		return r["statement"].GetStringValue() == "SELECT id, v FROM items WHERE id = ?"
	})
	stalledID := stalledRow["id"].GetUuidValue()
	stalledRes, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{
		Sql:    "KILL WATCH $id",
		Params: map[string]*osmiav1.Value{"id": uuidValue(stalledID)},
	})
	if err != nil || !stalledRes.GetChanged() {
		t.Fatalf("KILL WATCH stalled = (%v, %v), want Changed=true", stalledRes, err)
	}
	if !procrunner.Until(5*time.Second, func() bool { return watchMetricSum(t, s, "", "osmia_watches_active", "global") == 0 }) {
		t.Fatalf("stalled Watch did not leave osmia_watches_active; got %v", watchMetricSum(t, s, "", "osmia_watches_active", "global"))
	}
}
