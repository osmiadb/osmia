package conformance

import (
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"net/http"
	"strconv"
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

func watchOutcomeSum(t *testing.T, s *osmiaServer, bearer, outcome string) float64 {
	t.Helper()
	var sum float64
	for _, m := range scrapeMetrics(t, s, bearer)["osmia_watch_events_total"].GetMetric() {
		if endpointsLabels(m)["outcome"] == outcome {
			sum += m.GetCounter().GetValue()
		}
	}
	return sum
}

func watchAllEventsSum(t *testing.T, s *osmiaServer, bearer string) float64 {
	t.Helper()
	var sum float64
	for _, m := range scrapeMetrics(t, s, bearer)["osmia_watch_events_total"].GetMetric() {
		if m.GetCounter() != nil {
			sum += m.GetCounter().GetValue()
		}
	}
	return sum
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

func assertWatchStartedBetween(t *testing.T, label string, row map[string]*osmiav1.Value, before, after time.Time) {
	t.Helper()
	got := row["started_at"].GetTimestampValue().AsTime()
	if got.Before(before) || got.After(after) {
		t.Fatalf("%s started_at = %s, want within [%s, %s]", label, got, before, after)
	}
}

func assertWatchFingerprintHex(t *testing.T, label, fp string) {
	t.Helper()
	if len(fp) != 64 {
		t.Fatalf("%s fingerprint = %q (len %d), want 64-char hex", label, fp, len(fp))
	}
	if _, err := hex.DecodeString(fp); err != nil {
		t.Fatalf("%s fingerprint = %q is not valid hex: %v", label, fp, err)
	}
}

func TestSystemWatchesAndKillWatch(t *testing.T) {
	parallel(t)
	for _, ep := range entryPoints {
		t.Run(string(ep), func(t *testing.T) {
			e := newAuthMatrixEnv(t, false)
			bearerClient := func(tok string) *client {
				if ep == entryHTTPJSON {
					return newBearerJSONClient(t, e.s, tok)
				}
				return newBearerClient(t, e.s, tok)
			}
			admin := bearerClient(e.adminTok)
			roleSeq := 0
			newRole := func(prefix string, grants ...string) *client {
				roleSeq++
				role := fmt.Sprintf("r_%s_%d", prefix, roleSeq)
				tok := fmt.Sprintf("t_%s_%d", prefix, roleSeq)
				rawTok, shaHex := makeBearerToken(t)
				stmts := make([]string, 0, len(grants)+2)
				stmts = append(stmts, "CREATE ROLE "+role)
				for _, g := range grants {
					if strings.Contains(g, "%s") {
						g = fmt.Sprintf(g, role)
					}
					stmts = append(stmts, g)
				}
				stmts = append(stmts, "CREATE TOKEN "+tok+" SET role = '"+role+"', sha256 = '"+shaHex+"'")
				if err := execCatalogErr(t, admin, stmts...); err != nil {
					t.Fatalf("newRole(%s): %v", prefix, err)
				}
				return bearerClient(rawTok)
			}
			createNamedRole := func(role, tokName string, grants ...string) *client {
				rawTok, shaHex := makeBearerToken(t)
				stmts := make([]string, 0, len(grants)+2)
				stmts = append(stmts, "CREATE ROLE "+role)
				stmts = append(stmts, grants...)
				stmts = append(stmts, "CREATE TOKEN "+tokName+" SET role = '"+role+"', sha256 = '"+shaHex+"'")
				if err := execCatalogErr(t, admin, stmts...); err != nil {
					t.Fatalf("createNamedRole(%s): %v", role, err)
				}
				return bearerClient(rawTok)
			}

			assertOK(t, "create schema and tenant type", execCatalogErr(t, admin,
				"CREATE SCHEMA s1",
				"CREATE TENANT TYPE tk_string AS STRING",
			))
			assertOK(t, "create tables", execCatalogErr(t, admin,
				"CREATE TABLE s1.sw_tbl (id INT64, note STRING, PRIMARY KEY (id))",
				"CREATE TABLE s1.sw_shared (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
				"CREATE TABLE s1.sw_ten (tn tk_string, id INT64, v STRING, PRIMARY KEY (id)) TENANT KEY (tn)",
			))
			assertOK(t, "seed rows", func() error {
				if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
					sqlStep("INSERT INTO s1.sw_tbl (id, note) VALUES (42, 'super-secret-literal')"),
					sqlStep("INSERT INTO s1.sw_shared (id, lim) VALUES (1, 10)"),
				}}); out.code != 0 {
					return fmt.Errorf("seed global: %s", out)
				}
				if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
					Tenant: tenantKey("t1"),
					Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO s1.sw_ten (id, v) VALUES (1, 'ta')")},
				}); out.code != 0 {
					return fmt.Errorf("seed tenant: %s", out)
				}
				return nil
			}())

			staticClient := createNamedRole("sw_role", "tok_sw_static",
				"GRANT SELECT ON TABLE s1.sw_tbl TO sw_role",
				"GRANT SELECT ON TABLE s1.sw_shared TO sw_role",
				"GRANT SELECT ON TABLE s1.sw_ten TO sw_role",
				"GRANT ANY TENANT ON TENANT TYPE tk_string TO sw_role",
			)
			readAll := newRole("sw_ra", "GRANT read_all TO %s")
			monitor := newRole("sw_mon", "GRANT monitor TO %s")
			selectWatches := newRole("sw_sel", "GRANT SELECT ON TABLE system.watches TO %s")

			key, jwk := makeSigningJWK("sw-kid")
			jwksSrv := startJWKSServer(t, false, mustEncodeJWKS(t, jwk))
			assertOK(t, "create issuers", execCatalogErr(t, admin,
				fmt.Sprintf("CREATE TOKEN ISSUER sw_iss FOR 'https://sw.example.invalid' SET jwks_url = '%s', audience = 'osmia', roles = ARRAY['sw_role'], role_claim = 'roles'", jwksSrv.URL()),
				fmt.Sprintf("CREATE TOKEN ISSUER sw_bound_iss FOR 'https://sw-bound.example.invalid' SET jwks_url = '%s', audience = 'osmia', roles = ARRAY['admin'], tenant_type = 'tk_string', tenant_claim = 'tenant_id'", jwksSrv.URL()),
			))
			unboundJWT := mustSignJWT(t, key, "ES256", "sw-kid", map[string]any{
				"iss":   "https://sw.example.invalid",
				"aud":   "osmia",
				"sub":   "watch-jwt-user",
				"roles": []string{"sw_role", "unconfigured_ext_role"},
				"exp":   (clock.Real{}).WallNow().Time().Add(time.Hour).Unix(),
			})
			boundJWT := mustSignJWT(t, key, "ES256", "sw-kid", map[string]any{
				"iss":       "https://sw-bound.example.invalid",
				"aud":       "osmia",
				"sub":       "tenant-admin",
				"tenant_id": "t1",
				"exp":       (clock.Real{}).WallNow().Time().Add(time.Hour).Unix(),
			})
			jwtClient := bearerClient(unboundJWT)
			boundAdmin := bearerClient(boundJWT)

			// 1. Category 2 auth & mode matrix for system.watches.
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			admin.queryFailsIn(t, "t1", "SELECT * FROM system.watches", invalid)
			boundAdmin.queryFailsIn(t, "t1", "SELECT * FROM system.watches", invalid)
			for _, cl := range []*client{monitor, selectWatches, readAll} {
				assertPermDenied(t, "non-admin mode1 system.watches", drainQueryErr(t, cl, &osmiav1.QueryRequest{Tenant: tenantKey("t1"), Sql: "SELECT * FROM system.watches"}))
			}
			for _, cl := range []*client{admin, monitor, selectWatches, readAll} {
				cl.queryFailsIn(t, "", "CROSS TENANT SELECT * FROM system.watches", invalid)
			}
			assertPermDenied(t, "tenant-bound JWT mode3 system.watches", drainQueryErr(t, boundAdmin, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM system.watches"}))
			assertPermDenied(t, "tenant-bound JWT mode2 system.watches", drainQueryErr(t, boundAdmin, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.watches"}))
			assertPermDenied(t, "read_all mode2 system.watches", drainQueryErr(t, readAll, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.watches"}))

			wantCols := viewColumns(systemviews.Watches)
			if len(wantCols) != 16 {
				t.Fatalf("system.watches column count = %d, want 16", len(wantCols))
			}
			for label, cl := range map[string]*client{"select_watches": selectWatches, "monitor": monitor, "admin": admin} {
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
			checkFailure(t, "admin KILL WATCH 123", admin.control(t, &osmiav1.ControlRequest{Sql: "KILL WATCH 123"}),
				failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "11"}})
			checkFailure(t, "admin KILL WATCH NULL", admin.control(t, &osmiav1.ControlRequest{Sql: "KILL WATCH NULL"}),
				failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"})
			checkFailure(t, "admin KILL WATCH $id=NULL", admin.control(t, &osmiav1.ControlRequest{
				Sql:    "KILL WATCH $id",
				Params: map[string]*osmiav1.Value{"id": nullValue()},
			}), failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"})

			const wantAuditsBeforeMissing = 22
			auditsBeforeMissing := len(awaitLogLines(t, e.s.p, wantAuditsBeforeMissing, eventLine("audit")))
			if auditsBeforeMissing != wantAuditsBeforeMissing {
				t.Fatalf("audit count before missing KILL WATCH = %d, want %d", auditsBeforeMissing, wantAuditsBeforeMissing)
			}
			for _, idLit := range []string{"00000000-0000-0000-0000-000000000000", "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8099"} {
				res, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "KILL WATCH '" + idLit + "'"})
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
			if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep("UPDATE s1.sw_tbl SET note = 'seed-updated' WHERE id = 42")}}); out.code != 0 {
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

			// 3. Open 4 concurrent Watches:
			//    (a) static token with literals, parameter, and after_watermark
			//    (b) second static token with same query shape and different literal
			//    (c) unbound JWT on tenant table referencing SHARED table
			//    (d) > 4 KiB normalized SQL to verify statement_truncated = TRUE
			var aliasParts []string
			for i := range 160 {
				aliasParts = append(aliasParts, fmt.Sprintf("id AS watch_trunc_alias_%04d_extra", i))
			}
			longSQL := "SELECT " + strings.Join(aliasParts, ", ") + " FROM s1.sw_tbl WHERE id = 42"

			beforeStatic := (clock.Real{}).WallNow().Time().Truncate(time.Microsecond)
			wStatic, stStatic := openWatch(t, t.Context(), staticClient, &osmiav1.WatchRequest{
				Sql:            "SELECT id FROM s1.sw_tbl WHERE id = 42 AND note = $p1",
				Params:         map[string]*osmiav1.Value{"p1": stringValue("super-secret-param")},
				AfterWatermark: lastSeed.GetWatermark(),
			})
			afterStatic := (clock.Real{}).WallNow().Time().Truncate(time.Microsecond)
			defer func() { _ = stStatic.Close() }()
			if wStatic.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				t.Fatalf("static Watch initial = %+v, want WATCHING", wStatic)
			}

			// Verify all 16 columns on static token row before opening the sibling literal watch.
			staticRow := findWatchRow(t, monitor, func(r map[string]*osmiav1.Value) bool {
				return r["token_name"].GetStringValue() == "tok_sw_static" && !r["statement_truncated"].GetBoolValue()
			})
			staticID := staticRow["id"].GetUuidValue()

			beforeStatic2 := (clock.Real{}).WallNow().Time().Truncate(time.Microsecond)
			wStatic2, stStatic2 := openWatch(t, t.Context(), staticClient, &osmiav1.WatchRequest{
				Sql:    "SELECT id FROM s1.sw_tbl WHERE id = 99 AND note = $p1",
				Params: map[string]*osmiav1.Value{"p1": stringValue("super-secret-param")},
			})
			afterStatic2 := (clock.Real{}).WallNow().Time().Truncate(time.Microsecond)
			defer func() { _ = stStatic2.Close() }()
			if wStatic2.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				t.Fatalf("static2 Watch initial = %+v, want WATCHING", wStatic2)
			}

			beforeJWT := (clock.Real{}).WallNow().Time().Truncate(time.Microsecond)
			wJWT, stJWT := openWatch(t, t.Context(), jwtClient, &osmiav1.WatchRequest{
				Tenant: tenantKey("t1"),
				Sql:    "SELECT id FROM s1.sw_ten WHERE EXISTS (SELECT 1 FROM s1.sw_shared WHERE id = 1)",
			})
			afterJWT := (clock.Real{}).WallNow().Time().Truncate(time.Microsecond)
			defer func() { _ = stJWT.Close() }()
			if wJWT.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				t.Fatalf("jwt Watch initial = %+v, want WATCHING", wJWT)
			}

			beforeLong := (clock.Real{}).WallNow().Time().Truncate(time.Microsecond)
			wLong, stLong := openWatch(t, t.Context(), staticClient, &osmiav1.WatchRequest{Sql: longSQL})
			afterLong := (clock.Real{}).WallNow().Time().Truncate(time.Microsecond)
			defer func() { _ = stLong.Close() }()
			if wLong.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				t.Fatalf("long Watch initial = %+v, want WATCHING", wLong)
			}

			if staticID == "" || staticID == "00000000-0000-0000-0000-000000000000" {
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
			assertWatchStartedBetween(t, "static watch", staticRow, beforeStatic, afterStatic)
			staticFP := staticRow["fingerprint"].GetStringValue()
			assertWatchFingerprintHex(t, "static watch", staticFP)
			staticStmt := staticRow["statement"].GetStringValue()
			if staticStmt != "SELECT id FROM s1.sw_tbl WHERE id = ? AND note = $p1" {
				t.Fatalf("static watch statement = %q", staticStmt)
			}
			for _, secret := range []string{"42", "super-secret-param", "super-secret-literal", wmSeed, lastSeed.GetWatermark()} {
				if strings.Contains(staticStmt, secret) || strings.Contains(staticFP, secret) {
					t.Fatalf("static watch leaked %q into statement/fingerprint: %q", secret, staticStmt)
				}
			}
			if staticRow["read_record_bytes"].GetUint64Value() == 0 {
				t.Fatalf("static watch read_record_bytes = 0, want > 0")
			}
			if staticRow["reads_shared"].GetBoolValue() {
				t.Fatalf("static watch reads_shared = true, want false")
			}

			// Verify same statement shape with a different literal yields the exact same fingerprint.
			static2Row := findWatchRow(t, monitor, func(r map[string]*osmiav1.Value) bool {
				return r["token_name"].GetStringValue() == "tok_sw_static" &&
					!r["statement_truncated"].GetBoolValue() &&
					r["id"].GetUuidValue() != staticID
			})
			static2ID := static2Row["id"].GetUuidValue()
			assertWatchStartedBetween(t, "static2 watch", static2Row, beforeStatic2, afterStatic2)
			static2FP := static2Row["fingerprint"].GetStringValue()
			assertWatchFingerprintHex(t, "static2 watch", static2FP)
			if static2FP != staticFP {
				t.Fatalf("same-shape watches with different literals have different fingerprints: %q != %q", static2FP, staticFP)
			}
			if got := static2Row["statement"].GetStringValue(); got != staticStmt {
				t.Fatalf("static2 watch statement = %q, want %q", got, staticStmt)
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
			assertWatchStartedBetween(t, "jwt watch", jwtRow, beforeJWT, afterJWT)
			jwtFP := jwtRow["fingerprint"].GetStringValue()
			assertWatchFingerprintHex(t, "jwt watch", jwtFP)
			if jwtFP == staticFP {
				t.Fatalf("distinct statement shapes share fingerprint %q", jwtFP)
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

			// Verify 4 KiB statement truncation and distinct fingerprint.
			longRow := findWatchRow(t, monitor, func(r map[string]*osmiav1.Value) bool {
				return r["statement_truncated"].GetBoolValue()
			})
			assertWatchStartedBetween(t, "long watch", longRow, beforeLong, afterLong)
			longFP := longRow["fingerprint"].GetStringValue()
			assertWatchFingerprintHex(t, "long watch", longFP)
			if longFP == staticFP {
				t.Fatalf("long watch shares fingerprint %q with static watch", longFP)
			}
			const maxNormalizedSQLBytes = 4096
			if got := len(longRow["statement"].GetStringValue()); got != maxNormalizedSQLBytes {
				t.Fatalf("truncated statement length = %d, want %d", got, maxNormalizedSQLBytes)
			}

			// Verify active and read_record_bytes gauges match the exact sum of system.watches rows per shard.
			_, allRows := queryRowsMap(t, monitor, "SELECT * FROM system.watches")
			if len(allRows) != 4 {
				t.Fatalf("system.watches row count = %d, want 4", len(allRows))
			}
			bytesByShard := make(map[string]uint64)
			for _, r := range allRows {
				bytesByShard[r["shard_id"].GetStringValue()] += r["read_record_bytes"].GetUint64Value()
			}
			if bytesByShard["global"] == 0 || bytesByShard[jwtShard] == 0 {
				t.Fatalf("expected non-zero read_record_bytes sums per shard, got %v", bytesByShard)
			}
			if got := watchMetricSum(t, e.s, e.adminTok, "osmia_watches_active", "global"); got != 3 {
				t.Fatalf(`osmia_watches_active{shard_id="global"} = %v, want 3`, got)
			}
			if got := watchMetricSum(t, e.s, e.adminTok, "osmia_watch_read_record_bytes", "global"); got != float64(bytesByShard["global"]) {
				t.Fatalf(`osmia_watch_read_record_bytes{shard_id="global"} = %v, want %d`, got, bytesByShard["global"])
			}
			if got := watchMetricSum(t, e.s, e.adminTok, "osmia_watches_active", jwtShard); got != 1 {
				t.Fatalf("osmia_watches_active{shard_id=%q} = %v, want 1", jwtShard, got)
			}
			if got := watchMetricSum(t, e.s, e.adminTok, "osmia_watch_read_record_bytes", jwtShard); got != float64(bytesByShard[jwtShard]) {
				t.Fatalf("osmia_watch_read_record_bytes{shard_id=%q} = %v, want %d", jwtShard, got, bytesByShard[jwtShard])
			}

			// 4. Lowercase `kill watch $id` terminates static Watches with QUERY_KILLED,
			//    emits 1 normalized audit event with watch_id, and leaves osmia_watch_events_total unchanged.
			eventsBeforeKill := watchAllEventsSum(t, e.s, e.adminTok)
			killRes, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{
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
			auditsAfterKill := len(awaitLogLines(t, e.s.p, auditsBeforeMissing+1, eventLine("audit")))
			if auditsAfterKill != auditsBeforeMissing+1 {
				t.Fatalf("audit count after KILL WATCH = %d, want %d", auditsAfterKill, auditsBeforeMissing+1)
			}
			againRes, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{
				Sql:    "KILL WATCH $id",
				Params: map[string]*osmiav1.Value{"id": uuidValue(staticID)},
			})
			if err != nil || againRes.GetCount() != 0 || againRes.GetChanged() {
				t.Fatalf("repeat KILL WATCH = (%v, %v), want Count=0 Changed=false", againRes, err)
			}
			if got := len(auditEventsFromLines(t, e.s.p.logLines())); got != auditsAfterKill {
				t.Fatalf("repeat KILL WATCH emitted %d audit lines, want 0", got-auditsAfterKill)
			}

			kill2Res, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{
				Sql:    "KILL WATCH $id",
				Params: map[string]*osmiav1.Value{"id": uuidValue(static2ID)},
			})
			if err != nil || kill2Res.GetCount() != 0 || !kill2Res.GetChanged() {
				t.Fatalf("KILL WATCH static2 = (%v, %v), want Count=0 Changed=true", kill2Res, err)
			}
			_, killed2Out := awaitWatchEnd(t, stStatic2)
			checkFailure(t, "killed static2 Watch", killed2Out, failure{code: connect.CodeCanceled, reason: "QUERY_KILLED"})
			if got := watchAllEventsSum(t, e.s, e.adminTok); got != eventsBeforeKill {
				t.Fatalf("osmia_watch_events_total after KILL WATCH = %v, want %v", got, eventsBeforeKill)
			}

			// 5. Trigger catalog_changed event metric via DROP TABLE on s1.sw_tbl (wakes longWatch).
			catChangedBefore := watchEventCounter(t, e.s, e.adminTok, "global", "catalog_changed")
			if err := execCatalogErr(t, admin, "DROP TABLE s1.sw_tbl"); err != nil {
				t.Fatalf("drop watched table failed: %v", err)
			}
			lastLong, longOut := awaitWatchEnd(t, stLong)
			if longOut.code != 0 || lastLong.GetState() != osmiav1.WatchState_WATCH_STATE_CHANGED {
				t.Fatalf("long watch after DDL = (%+v, %s), want OK CHANGED", lastLong, longOut)
			}
			if got := watchEventCounter(t, e.s, e.adminTok, "global", "catalog_changed"); got != catChangedBefore+1 {
				t.Fatalf(`osmia_watch_events_total{shard_id="global",outcome="catalog_changed"} = %v, want %v`, got, catChangedBefore+1)
			}

			// Kill remaining JWT Watch and verify active and read_record_bytes gauges return to 0 on both shards.
			eventsBeforeJWTKill := watchAllEventsSum(t, e.s, e.adminTok)
			jwtID := jwtRow["id"].GetUuidValue()
			if res, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{
				Sql:    "KILL WATCH $id",
				Params: map[string]*osmiav1.Value{"id": uuidValue(jwtID)},
			}); err != nil || res.GetCount() != 0 || !res.GetChanged() {
				t.Fatalf("KILL WATCH jwt = (%v, %v), want Count=0 Changed=true", res, err)
			}
			_, jwtEnd := awaitWatchEnd(t, stJWT)
			checkFailure(t, "killed jwt Watch", jwtEnd, failure{code: connect.CodeCanceled, reason: "QUERY_KILLED"})
			if got := watchAllEventsSum(t, e.s, e.adminTok); got != eventsBeforeJWTKill {
				t.Fatalf("osmia_watch_events_total after jwt KILL WATCH = %v, want %v", got, eventsBeforeJWTKill)
			}
			if !procrunner.Until(5*time.Second, func() bool {
				return watchMetricSum(t, e.s, e.adminTok, "osmia_watches_active", "global") == 0 &&
					watchMetricSum(t, e.s, e.adminTok, "osmia_watches_active", jwtShard) == 0 &&
					watchMetricSum(t, e.s, e.adminTok, "osmia_watch_read_record_bytes", "global") == 0 &&
					watchMetricSum(t, e.s, e.adminTok, "osmia_watch_read_record_bytes", jwtShard) == 0
			}) {
				t.Fatalf("watch gauges did not return to 0 (active global=%v %s=%v, read_bytes global=%v %s=%v)",
					watchMetricSum(t, e.s, e.adminTok, "osmia_watches_active", "global"),
					jwtShard, watchMetricSum(t, e.s, e.adminTok, "osmia_watches_active", jwtShard),
					watchMetricSum(t, e.s, e.adminTok, "osmia_watch_read_record_bytes", "global"),
					jwtShard, watchMetricSum(t, e.s, e.adminTok, "osmia_watch_read_record_bytes", jwtShard))
			}

			// Concurrent reads of system.watches remain leak-free.
			if err := testworkers.Each(8, func(int) error {
				_, _ = queryRowsMap(t, monitor, "SELECT * FROM system.watches")
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestKillWatchDuringDiskFullAndZeroWindowStalledClient(t *testing.T) {
	parallel(t)
	for _, ep := range entryPoints {
		t.Run(string(ep), func(t *testing.T) {
			// Subcase A: Watch + system.watches + KILL WATCH succeed during DISK_FULL.
			dir := t.TempDir()
			recordServerConfig(t, configSingleNode)
			p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
			control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
			control(`{"op":"resume"}`)
			s := awaitServer(t, p)
			cl := newClient(t, s, ep)

			cl.execDDL(t, sqlStep("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO items (id, v) VALUES (1, 'a')"))

			stopBytes := uint64(gauge(t, s, "osmia_disk_write_stop_bytes"))
			if stopBytes == 0 {
				t.Fatal("osmia_disk_write_stop_bytes = 0")
			}
			control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes/2))

			w, st := openWatch(t, t.Context(), cl, &osmiav1.WatchRequest{Sql: "SELECT id, v FROM items WHERE id = 1"})
			defer func() { _ = st.Close() }()
			if w.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				t.Fatalf("Watch under DISK_FULL = %+v, want WATCHING", w)
			}
			row := findWatchRow(t, cl, func(r map[string]*osmiav1.Value) bool {
				return r["statement"].GetStringValue() == "SELECT id, v FROM items WHERE id = ?"
			})
			wid := row["id"].GetUuidValue()
			eventsBeforeDFKill := watchEventsTotal(t, s)
			killRes, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{
				Sql:    "KILL WATCH $id",
				Params: map[string]*osmiav1.Value{"id": uuidValue(wid)},
			})
			if err != nil || killRes.GetCount() != 0 || !killRes.GetChanged() {
				t.Fatalf("KILL WATCH under DISK_FULL = (%v, %v), want Count=0 Changed=true", killRes, err)
			}
			_, endOut := awaitWatchEnd(t, st)
			checkFailure(t, "Watch killed under DISK_FULL", endOut, failure{code: connect.CodeCanceled, reason: "QUERY_KILLED"})
			if got := watchEventsTotal(t, s); got != eventsBeforeDFKill {
				t.Fatalf("osmia_watch_events_total after DISK_FULL KILL WATCH = %v, want %v", got, eventsBeforeDFKill)
			}
			dfLines := awaitLogLines(t, p, 1, func(l outputLine) bool {
				return l.fields["event"] == "audit" && l.fields["watch_id"] == wid
			})
			if len(dfLines) != 1 {
				t.Fatalf("DISK_FULL KILL WATCH audit lines = %+v, want 1", dfLines)
			}
			if !procrunner.Until(5*time.Second, func() bool {
				return watchMetricSum(t, s, "", "osmia_watches_active", "global") == 0 &&
					watchMetricSum(t, s, "", "osmia_watch_read_record_bytes", "global") == 0
			}) {
				t.Fatalf("DISK_FULL Watch gauges did not return to 0 (active=%v, read_bytes=%v)",
					watchMetricSum(t, s, "", "osmia_watches_active", "global"),
					watchMetricSum(t, s, "", "osmia_watch_read_record_bytes", "global"))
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
			stalledBytes := stalledRow["read_record_bytes"].GetUint64Value()
			if stalledBytes == 0 {
				t.Fatal("stalled Watch read_record_bytes = 0, want > 0")
			}
			if got := watchMetricSum(t, s, "", "osmia_watch_read_record_bytes", "global"); got != float64(stalledBytes) {
				t.Fatalf(`osmia_watch_read_record_bytes{shard_id="global"} = %v, want %d`, got, stalledBytes)
			}
			canceledBefore := watchRPCCodeCount(t, s, "CANCELLED")
			eventsBeforeStalledKill := watchEventsTotal(t, s)
			stalledID := stalledRow["id"].GetUuidValue()
			stalledRes, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{
				Sql:    "KILL WATCH $id",
				Params: map[string]*osmiav1.Value{"id": uuidValue(stalledID)},
			})
			if err != nil || stalledRes.GetCount() != 0 || !stalledRes.GetChanged() {
				t.Fatalf("KILL WATCH stalled = (%v, %v), want Count=0 Changed=true", stalledRes, err)
			}
			if !procrunner.Until(5*time.Second, func() bool {
				return watchRPCCodeCount(t, s, "CANCELLED") == canceledBefore+1 &&
					watchMetricSum(t, s, "", "osmia_watches_active", "global") == 0 &&
					watchMetricSum(t, s, "", "osmia_watch_read_record_bytes", "global") == 0
			}) {
				t.Fatalf("stalled Watch was not evicted promptly (canceled=%v want %v, active=%v, read_bytes=%v)",
					watchRPCCodeCount(t, s, "CANCELLED"), canceledBefore+1,
					watchMetricSum(t, s, "", "osmia_watches_active", "global"),
					watchMetricSum(t, s, "", "osmia_watch_read_record_bytes", "global"))
			}
			if got := watchEventsTotal(t, s); got != eventsBeforeStalledKill {
				t.Fatalf("osmia_watch_events_total after stalled KILL WATCH = %v, want %v", got, eventsBeforeStalledKill)
			}
		})
	}
}

func TestSystemWatchesBypassAtMaxInProgress(t *testing.T) {
	parallel(t)
	s, control := startControlledIn(t, configInMemory)
	admin := newClient(t, s, entryGRPC)
	admin.execDDL(t, sqlStep("CREATE TABLE watched_t (id INT64, PRIMARY KEY (id))"))
	watchCtx, cancelWatch := context.WithCancel(t.Context())
	defer cancelWatch()
	w, st := openWatch(t, watchCtx, admin, &osmiav1.WatchRequest{Sql: "SELECT id FROM watched_t"})
	defer func() {
		cancelWatch()
		_ = st.Close()
	}()
	if w.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
		t.Fatalf("initial Watch = %+v, want WATCHING", w)
	}

	// Hold 1,000 no-op ExecuteCatalogTx batches so Meta's slotgate reaches
	// MaxInProgress, forcing every non-bypass query to fail with SERVER_BUSY
	// before binding or routing to Global.
	control(`{"op":"fault","kind":"disk","name":"` + faultBatchHoldAll + `","on":true}`)
	errs := make([]error, maxInProgress)
	calls := testworkers.Start(maxInProgress, func(i int) error {
		_, errs[i] = admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
			Statements: []*osmiav1.SqlStep{sqlStep("DROP TABLE IF EXISTS no_such_table")},
		})
		return nil
	})
	control(`{"op":"stalled","kind":"disk","name":"` + faultBatchHoldAll + `","count":` + strconv.Itoa(maxInProgress) + `}`)
	if n, ok := inProgress(endpointsScrape(t, s), "BATCH_TX"); n != maxInProgress {
		control(`{"op":"fault","kind":"disk","name":"` + faultBatchHoldAll + `","on":false}`)
		_ = calls.Wait()
		t.Fatalf("osmia_queries_active{kind=\"BATCH_TX\"} = %v (present %t), want %d", n, ok, maxInProgress)
	}

	busy := map[string]string{"limit": "transactions_in_progress"}
	for _, ep := range entryPoints {
		cl := newClient(t, s, ep)
		if got, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.watches"}); got.code != 0 || len(rows.GetRows()) != 1 {
			t.Errorf("%s system.watches under saturation = (%s, %d rows), want OK with 1 row", ep, got, len(rows.GetRows()))
		}
		if got, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM system.queries UNION ALL SELECT id FROM system.watches"}); got.code != 0 || len(rows.GetRows()) < 1 {
			t.Errorf("%s system.queries UNION ALL system.watches under saturation = (%s, %d rows), want OK with >= 1 row", ep, got, len(rows.GetRows()))
		}
		for label, sql := range map[string]string{
			"user table":                       "SELECT * FROM watched_t",
			"system.watches union user table":  "SELECT id FROM system.watches UNION ALL SELECT id FROM watched_t",
			"system.watches exists user table": "SELECT * FROM system.watches WHERE EXISTS (SELECT 1 FROM watched_t)",
			"system.watches union sys.tables":  "SELECT * FROM system.watches UNION ALL SELECT * FROM system.tables",
			"system.watches exists sys.tables": "SELECT * FROM system.watches WHERE EXISTS (SELECT 1 FROM system.tables)",
		} {
			if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql}); got.code != connect.CodeResourceExhausted || got.reason != "SERVER_BUSY" || !maps.Equal(got.metadata, busy) {
				t.Errorf("%s %s under saturation = %s, want RESOURCE_EXHAUSTED SERVER_BUSY limit=transactions_in_progress", ep, label, got)
			}
		}
	}

	control(`{"op":"fault","kind":"disk","name":"` + faultBatchHoldAll + `","on":false}`)
	if err := calls.Wait(); err != nil {
		t.Fatalf("held batches Wait: %v", err)
	}
	for i := range maxInProgress {
		if errs[i] != nil {
			t.Fatalf("held catalog batch %d = %v, want nil", i, errs[i])
		}
	}
	if n, _ := inProgress(endpointsScrape(t, s), "BATCH_TX"); n != 0 {
		t.Errorf("osmia_queries_active{kind=\"BATCH_TX\"} = %v after release, want 0", n)
	}
}
