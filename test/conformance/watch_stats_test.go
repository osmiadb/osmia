package conformance

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

const faultWatchPhase1Hold = "watch_phase1_hold"

func startWatchStatsAuthServer(t *testing.T) (*osmiaServer, func(string) map[string]any, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	recordServerConfig(t, configSingleNode)
	p, ask := startAsked(t, []string{"--in-memory", "--listen", listenAnyPort, "--data-dir", dir, "--auth"})
	ask(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	ask(`{"op":"resume"}`)
	s := awaitServer(t, p)
	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	return s, ask, string(rawAdmin)
}

func findQueryRow(t *testing.T, cl *client, pred func(map[string]*osmiav1.Value) bool) map[string]*osmiav1.Value {
	t.Helper()
	var found map[string]*osmiav1.Value
	ok := procrunner.Until(5*time.Second, func() bool {
		_, rows := queryRowsMap(t, cl, "SELECT * FROM system.queries")
		for _, r := range rows {
			if pred(r) {
				found = r
				return true
			}
		}
		return false
	})
	if !ok {
		_, rows := queryRowsMap(t, cl, "SELECT * FROM system.queries")
		t.Fatalf("did not find expected row in system.queries; got %v", rows)
	}
	return found
}

func findStatementStatsRow(t *testing.T, cl *client, tag string) (map[string]*osmiav1.Value, bool) {
	t.Helper()
	_, rows := queryRowsMap(t, cl, "SELECT * FROM system.statement_stats")
	for _, r := range rows {
		if r["tag"].GetStringValue() == tag {
			return r, true
		}
	}
	return nil, false
}

func TestWatchStatsTagInFlightKillQueryAndCompletedEvents(t *testing.T) {
	parallel(t)
	for _, ep := range entryPoints {
		t.Run(string(ep), func(t *testing.T) {
			s, ask, adminTok := startWatchStatsAuthServer(t)
			bearerClient := func(tok string) *client {
				if ep == entryHTTPJSON {
					return newBearerJSONClient(t, s, tok)
				}
				return newBearerClient(t, s, tok)
			}
			admin := bearerClient(adminTok)
			createRole := func(role, tokName string, grants ...string) *client {
				rawTok, shaHex := makeBearerToken(t)
				stmts := make([]string, 0, len(grants)+2)
				stmts = append(stmts, "CREATE ROLE "+role)
				stmts = append(stmts, grants...)
				stmts = append(stmts, "CREATE TOKEN "+tokName+" WITH (role = '"+role+"', sha256 = '"+shaHex+"')")
				if err := execCatalogErr(t, admin, stmts...); err != nil {
					t.Fatalf("createRole(%s): %v", role, err)
				}
				return bearerClient(rawTok)
			}

			assertOK(t, "create schema and objects", execCatalogErr(t, admin,
				"CREATE SCHEMA ws",
				"CREATE TENANT TYPE ws.org_id AS STRING",
				"CREATE TABLE ws.g_items (id INT64, note STRING, PRIMARY KEY (id))",
				"CREATE TABLE ws.shared_cfg (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
				"CREATE TABLE ws.t_items (org ws.org_id, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (org)",
				"CREATE STREAM ws.ev (kind STRING)",
				"CREATE CONSUMER ws.ev_c ON ws.ev WITH (max_deliver = 3, ack_wait = '1 second')",
				"CREATE QUEUE ws.q (kind STRING) WITH (max_deliver = 3, ack_wait = '1 second')",
				"CREATE SCHEDULE ws.sc WITH (cron = '0 0 1 1 *', time_zone = 'UTC', max_deliver = 2)",
			))

			tkWatch := &osmiav1.TenantKey{Type: "ws.org_id", Id: "org-watch"}
			tkSharedOnly := &osmiav1.TenantKey{Type: "ws.org_id", Id: "org-shared-only"}
			tkPurge := &osmiav1.TenantKey{Type: "ws.org_id", Id: "org-purge"}
			tkFenced := &osmiav1.TenantKey{Type: "ws.org_id", Id: "org-fenced"}

			if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{
					sqlStep("INSERT INTO ws.g_items (id, note) VALUES (1, 'g1'), (2, 'g2')"),
					sqlStep("INSERT INTO ws.shared_cfg (id, lim) VALUES (1, 100)"),
				},
			}); out.code != 0 {
				t.Fatalf("seed global/shared: %s", out)
			}
			for _, tk := range []*osmiav1.TenantKey{tkWatch, tkPurge} {
				if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
					Tenant: tk,
					Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO ws.t_items (id, note) VALUES (1, 't1'), (2, 't2')")},
				}); out.code != 0 {
					t.Fatalf("seed tenant %s: %s", tk.GetId(), out)
				}
			}
			if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tkFenced,
				FenceToken: fenceToken("ws-fence-tok"),
				Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
			}); out.code != 0 {
				t.Fatalf("fence org-fenced: %s", out)
			}

			monitor := createRole("ws_mon", "tok_ws_mon", "GRANT monitor TO ws_mon")
			noCE := createRole("ws_no_ce", "tok_ws_no_ce",
				"GRANT SELECT ON TABLE ws.g_items TO ws_no_ce",
				"GRANT ANY TENANT ON TENANT TYPE ws.org_id TO ws_no_ce",
			)
			withCE := createRole("ws_with_ce", "tok_ws_with_ce",
				"GRANT SELECT ON CONSUMER ws.ev_c TO ws_with_ce",
				"GRANT SELECT ON QUEUE ws.q TO ws_with_ce",
				"GRANT SELECT ON SCHEDULE ws.sc TO ws_with_ce",
			)
			revClient := createRole("ws_rev", "tok_ws_rev", "GRANT SELECT ON TABLE ws.g_items TO ws_rev")

			// 1. Invalid WatchRequest.tag returns INVALID_VALUE without echoing raw bytes.
			const badTag = "SECRET_BAD_WATCH_TAG"
			badTagOut := watchOutcome(t, admin, &osmiav1.WatchRequest{Sql: "SELECT id FROM ws.g_items", Tag: badTag})
			if badTagOut.code != connect.CodeInvalidArgument || badTagOut.reason != "INVALID_VALUE" {
				t.Fatalf("Watch(invalid tag) = %s, want INVALID_ARGUMENT/INVALID_VALUE", badTagOut)
			}
			if strings.Contains(badTagOut.message, badTag) {
				t.Fatalf("Watch(invalid tag) echoed raw bytes: %q", badTagOut.message)
			}

			// Baseline tenant_stats before Watch Phase 1 runs.
			_, baseTS := queryRowsMap(t, monitor, "CROSS TENANT SELECT * FROM system.tenant_stats")
			orgWatchBefore, _ := sumTenantStatsRow(baseTS, func(r map[string]*osmiav1.Value) bool {
				return r["tenant_type"].GetStringValue() == "ws.org_id" && r["tenant"].GetStringValue() == "org-watch" && !r["is_other"].GetBoolValue()
			})

			// 2. Phase 1 system.queries (kind='WATCH', tag) -> Phase 2 system.watches handoff with identical id
			//    and strict mutual exclusion, plus statement_stats verification.
			ask(`{"op":"fault","kind":"clock","name":"` + faultWatchPhase1Hold + `","on":true}`)
			var (
				handoffFirst *osmiav1.WatchResponse
				handoffSt    osmiav1connect.DatabaseServiceWatchClientStream
				handoffOpen  error
			)
			openHandoff := testworkers.Start(1, func(int) error {
				st, err := admin.db.Watch(t.Context(), &osmiav1.WatchRequest{
					Tenant:   tkWatch,
					Tag:      "ws.handoff",
					Sql:      "SELECT id, note FROM ws.t_items WHERE EXISTS (SELECT 1 FROM ws.shared_cfg WHERE id = 1) ORDER BY note, id",
					PageSize: 1,
				})
				if err != nil {
					handoffOpen = err
					return nil
				}
				handoffSt = st
				msg, rerr := st.Receive()
				if rerr != nil {
					handoffOpen = rerr
					return nil
				}
				handoffFirst = msg
				return nil
			})
			ask(`{"op":"stalled","kind":"clock","name":"` + faultWatchPhase1Hold + `","count":1}`)

			qRow := findQueryRow(t, monitor, func(r map[string]*osmiav1.Value) bool {
				return r["kind"].GetStringValue() == "WATCH" && r["tag"].GetStringValue() == "ws.handoff"
			})
			handoffID := qRow["id"].GetUuidValue()
			if handoffID == "" || handoffID == "00000000-0000-0000-0000-000000000000" {
				t.Fatalf("Phase 1 system.queries id = %q, want non-zero UUID", handoffID)
			}
			if qRow["tenant_type"].GetStringValue() != "ws.org_id" || qRow["tenant"].GetStringValue() != "org-watch" || qRow["state"].GetStringValue() != "RUNNING" {
				t.Fatalf("Phase 1 system.queries row = %v", qRow)
			}
			_, wsDuringP1 := queryRowsMap(t, monitor, "SELECT * FROM system.watches")
			for _, r := range wsDuringP1 {
				if r["id"].GetUuidValue() == handoffID {
					t.Fatalf("Watch %s appeared in both system.queries and system.watches during Phase 1", handoffID)
				}
			}

			ask(`{"op":"fault","kind":"clock","name":"` + faultWatchPhase1Hold + `","on":false}`)
			if err := openHandoff.Wait(); err != nil {
				t.Fatal(err)
			}
			if handoffOpen != nil || handoffFirst.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				t.Fatalf("handoff Watch open = (%+v, %v), want WATCHING", handoffFirst, handoffOpen)
			}
			defer func() { _ = handoffSt.Close() }()

			wRow := findWatchRow(t, monitor, func(r map[string]*osmiav1.Value) bool {
				return r["id"].GetUuidValue() == handoffID
			})
			if wRow["tag"].GetStringValue() != "ws.handoff" ||
				wRow["tenant_type"].GetStringValue() != "ws.org_id" ||
				wRow["tenant"].GetStringValue() != "org-watch" ||
				!wRow["reads_shared"].GetBoolValue() {
				t.Fatalf("Phase 2 system.watches row = %v", wRow)
			}
			_, qDuringP2 := queryRowsMap(t, monitor, "SELECT * FROM system.queries")
			for _, r := range qDuringP2 {
				if r["id"].GetUuidValue() == handoffID {
					t.Fatalf("Watch %s appeared in both system.queries and system.watches during Phase 2", handoffID)
				}
			}

			// Advance clock during Phase 2 wait and verify KILL WATCH leaves statement_stats untouched.
			ask(`{"op":"clock","name":"` + faultOSClock + `","advance":"` + (10 * time.Second).String() + `"}`)
			ssBeforeKill, ok := findStatementStatsRow(t, monitor, "ws.handoff")
			if !ok {
				t.Fatalf("missing system.statement_stats row for tag ws.handoff")
			}
			if ssBeforeKill["execution_count"].GetUint64Value() != 1 ||
				ssBeforeKill["grpc_code"].GetStringValue() != "OK" ||
				!isValNull(ssBeforeKill["reason"]) ||
				ssBeforeKill["total_matched_count"].GetUint64Value() != 0 ||
				ssBeforeKill["total_changed_count"].GetUint64Value() != 0 ||
				ssBeforeKill["row_error_count"].GetUint64Value() != 0 ||
				ssBeforeKill["max_write_bytes"].GetUint64Value() != 0 ||
				ssBeforeKill["max_read_record_bytes"].GetUint64Value() != 0 ||
				ssBeforeKill["max_scan_bytes"].GetUint64Value() == 0 ||
				ssBeforeKill["max_page_order_key_bytes"].GetUint64Value() == 0 {
				t.Fatalf("unexpected ws.handoff statement_stats before KILL WATCH: %v", ssBeforeKill)
			}
			wantTimeUs := ssBeforeKill["total_time_us"].GetUint64Value()
			if wantTimeUs >= uint64((10 * time.Second).Microseconds()) {
				t.Fatalf("Phase 2 wait leaked into ws.handoff total_time_us = %d", wantTimeUs)
			}
			killWRes, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{
				Sql:    "KILL WATCH $id",
				Params: map[string]*osmiav1.Value{"id": uuidValue(handoffID)},
			})
			if err != nil || !killWRes.GetChanged() {
				t.Fatalf("KILL WATCH handoff = (%v, %v), want Changed=true", killWRes, err)
			}
			_, killWOut := awaitWatchEnd(t, handoffSt)
			checkFailure(t, "KILL WATCH handoff", killWOut, failure{code: connect.CodeCanceled, reason: "QUERY_KILLED"})

			ssAfterKill, ok := findStatementStatsRow(t, monitor, "ws.handoff")
			if !ok || ssAfterKill["execution_count"].GetUint64Value() != 1 ||
				ssAfterKill["total_time_us"].GetUint64Value() != wantTimeUs ||
				ssAfterKill["grpc_code"].GetStringValue() != "OK" ||
				!isValNull(ssAfterKill["reason"]) {
				t.Fatalf("KILL WATCH altered ws.handoff statement_stats: before=%v after=%v", ssBeforeKill, ssAfterKill)
			}

			// org-watch tenant_stats: query_count unchanged (+0), scan_bytes increased.
			_, afterHandoffTS := queryRowsMap(t, monitor, "CROSS TENANT SELECT * FROM system.tenant_stats")
			orgWatchAfter, _ := sumTenantStatsRow(afterHandoffTS, func(r map[string]*osmiav1.Value) bool {
				return r["tenant_type"].GetStringValue() == "ws.org_id" && r["tenant"].GetStringValue() == "org-watch" && !r["is_other"].GetBoolValue()
			})
			if orgWatchAfter["query_count"] != orgWatchBefore["query_count"] {
				t.Fatalf("Watch Phase 1 changed org-watch query_count: before=%d after=%d", orgWatchBefore["query_count"], orgWatchAfter["query_count"])
			}
			if orgWatchAfter["scan_bytes"] <= orgWatchBefore["scan_bytes"] {
				t.Fatalf("Watch Phase 1 did not increase org-watch scan_bytes: before=%d after=%d", orgWatchBefore["scan_bytes"], orgWatchAfter["scan_bytes"])
			}

			// 3. Mode 1 Watch reading only a SHARED table attributes scan_bytes to that tenant with query_count = 0.
			wShared, stShared := openWatch(t, t.Context(), admin, &osmiav1.WatchRequest{
				Tenant: tkSharedOnly,
				Tag:    "ws.shared_only",
				Sql:    "SELECT id, lim FROM ws.shared_cfg",
			})
			if wShared.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				_ = stShared.Close()
				t.Fatalf("shared-only Watch = %+v, want WATCHING", wShared)
			}
			sharedRow := findWatchRow(t, monitor, func(r map[string]*osmiav1.Value) bool {
				return r["tag"].GetStringValue() == "ws.shared_only"
			})
			_, _ = admin.db.Control(t.Context(), &osmiav1.ControlRequest{
				Sql:    "KILL WATCH $id",
				Params: map[string]*osmiav1.Value{"id": uuidValue(sharedRow["id"].GetUuidValue())},
			})
			_, _ = awaitWatchEnd(t, stShared)
			_, sharedTS := queryRowsMap(t, monitor, "CROSS TENANT SELECT * FROM system.tenant_stats")
			soRow, nSO := sumTenantStatsRow(sharedTS, func(r map[string]*osmiav1.Value) bool {
				return r["tenant_type"].GetStringValue() == "ws.org_id" && r["tenant"].GetStringValue() == "org-shared-only" && !r["is_other"].GetBoolValue()
			})
			if nSO == 0 || soRow["query_count"] != 0 || soRow["tx_commit_count"] != 0 || soRow["tx_abort_count"] != 0 || soRow["scan_bytes"] == 0 {
				t.Fatalf("org-shared-only tenant_stats = %+v (n=%d), want query=0 commit=0 abort=0 scan_bytes>0", soRow, nSO)
			}

			// 4. Phase 1 KILL QUERY aborts stalled Watch promptly with QUERY_KILLED (changed=true).
			ask(`{"op":"fault","kind":"clock","name":"` + faultWatchPhase1Hold + `","on":true}`)
			killP1Ctx, cancelKillP1 := context.WithCancel(t.Context())
			var killP1Out outcome
			killP1Worker := testworkers.Start(1, func(int) error {
				killP1Out = watchOutcomeCtx(t, killP1Ctx, admin, &osmiav1.WatchRequest{
					Tag: "ws.kill_p1",
					Sql: "SELECT id FROM ws.g_items ORDER BY id",
				})
				return nil
			})
			t.Cleanup(func() {
				cancelKillP1()
				_ = killP1Worker.Wait()
			})
			ask(`{"op":"stalled","kind":"clock","name":"` + faultWatchPhase1Hold + `","count":1}`)
			kp1Row := findQueryRow(t, monitor, func(r map[string]*osmiav1.Value) bool {
				return r["kind"].GetStringValue() == "WATCH" && r["tag"].GetStringValue() == "ws.kill_p1"
			})
			kp1ID := kp1Row["id"].GetUuidValue()
			_, wsDuringKP1 := queryRowsMap(t, monitor, "SELECT * FROM system.watches")
			for _, r := range wsDuringKP1 {
				if r["id"].GetUuidValue() == kp1ID {
					t.Fatalf("killed-in-P1 Watch %s appeared in system.watches during Phase 1", kp1ID)
				}
			}
			killQRes, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{
				Sql:    "KILL QUERY $id",
				Params: map[string]*osmiav1.Value{"id": uuidValue(kp1ID)},
			})
			if err != nil || !killQRes.GetChanged() || killQRes.GetCount() != 0 {
				ask(`{"op":"fault","kind":"clock","name":"` + faultWatchPhase1Hold + `","on":false}`)
				_ = killP1Worker.Wait()
				t.Fatalf("KILL QUERY Watch Phase 1 = (%v, %v), want Changed=true Count=0", killQRes, err)
			}
			if err := killP1Worker.Wait(); err != nil {
				t.Fatal(err)
			}
			ask(`{"op":"fault","kind":"clock","name":"` + faultWatchPhase1Hold + `","on":false}`)
			checkFailure(t, "Watch killed in Phase 1", killP1Out, failure{code: connect.CodeCanceled, reason: "QUERY_KILLED"})
			_, qAfterKP1 := queryRowsMap(t, monitor, "SELECT * FROM system.queries")
			for _, r := range qAfterKP1 {
				if r["id"].GetUuidValue() == kp1ID {
					t.Fatalf("killed-in-P1 Watch %s remained in system.queries", kp1ID)
				}
			}
			_, wsAfterKP1 := queryRowsMap(t, monitor, "SELECT * FROM system.watches")
			for _, r := range wsAfterKP1 {
				if r["id"].GetUuidValue() == kp1ID {
					t.Fatalf("killed-in-P1 Watch %s leaked into system.watches", kp1ID)
				}
			}
			ssKP1, ok := findStatementStatsRow(t, monitor, "ws.kill_p1")
			if !ok || ssKP1["execution_count"].GetUint64Value() != 1 ||
				ssKP1["grpc_code"].GetStringValue() != "CANCELLED" ||
				ssKP1["reason"].GetStringValue() != "QUERY_KILLED" ||
				ssKP1["total_matched_count"].GetUint64Value() != 0 ||
				ssKP1["total_changed_count"].GetUint64Value() != 0 {
				t.Fatalf("ws.kill_p1 statement_stats = %v (found=%t), want 1 CANCELLED/QUERY_KILLED", ssKP1, ok)
			}

			// 5. Mode 2 Global Watch attributes scan_bytes to (NULL, NULL, FALSE) with query_count unchanged,
			//    and Phase 2 REVOKE / FENCE TENANT leave statement_stats OK.
			_, beforeGlobalTS := queryRowsMap(t, monitor, "CROSS TENANT SELECT * FROM system.tenant_stats")
			gBefore, _ := sumTenantStatsRow(beforeGlobalTS, func(r map[string]*osmiav1.Value) bool {
				return isValNull(r["tenant_type"]) && isValNull(r["tenant"]) && !r["is_other"].GetBoolValue()
			})
			wRev, stRev := openWatch(t, t.Context(), revClient, &osmiav1.WatchRequest{
				Tag: "ws.rev_p2",
				Sql: "SELECT id FROM ws.g_items",
			})
			if wRev.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				_ = stRev.Close()
				t.Fatalf("rev Watch = %+v, want WATCHING", wRev)
			}
			_, afterGlobalTS := queryRowsMap(t, monitor, "CROSS TENANT SELECT * FROM system.tenant_stats")
			gAfter, _ := sumTenantStatsRow(afterGlobalTS, func(r map[string]*osmiav1.Value) bool {
				return isValNull(r["tenant_type"]) && isValNull(r["tenant"]) && !r["is_other"].GetBoolValue()
			})
			if gAfter["query_count"] != gBefore["query_count"]+1 {
				// Only the monitor query that read beforeGlobalTS incremented query_count by 1;
				// the Global Watch itself must contribute +0.
				t.Fatalf("Global Watch changed query_count by %d (before=%d after=%d), want +1 from baseline read only (+0 from Watch)", gAfter["query_count"]-gBefore["query_count"], gBefore["query_count"], gAfter["query_count"])
			}
			if gAfter["scan_bytes"] <= gBefore["scan_bytes"] {
				t.Fatalf("Global Watch did not increase global scan_bytes: before=%d after=%d", gBefore["scan_bytes"], gAfter["scan_bytes"])
			}
			if err := execCatalogErr(t, admin, "REVOKE SELECT ON TABLE ws.g_items FROM ws_rev"); err != nil {
				t.Fatal(err)
			}
			_, revOut := awaitWatchEnd(t, stRev)
			wantError(t, "Watch revoked in Phase 2", revOut, connect.CodePermissionDenied, "", nil)
			ssRev, ok := findStatementStatsRow(t, monitor, "ws.rev_p2")
			if !ok || ssRev["execution_count"].GetUint64Value() != 1 ||
				ssRev["grpc_code"].GetStringValue() != "OK" ||
				!isValNull(ssRev["reason"]) ||
				ssRev["max_scan_bytes"].GetUint64Value() != 0 ||
				ssRev["max_page_order_key_bytes"].GetUint64Value() != 0 {
				t.Fatalf("ws.rev_p2 statement_stats = %v (found=%t), want 1 OK unpaginated", ssRev, ok)
			}

			wFence, stFence := openWatch(t, t.Context(), admin, &osmiav1.WatchRequest{
				Tenant: tkWatch,
				Tag:    "ws.fence_p2",
				Sql:    "SELECT id FROM ws.t_items",
			})
			if wFence.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				_ = stFence.Close()
				t.Fatalf("fence Watch = %+v, want WATCHING", wFence)
			}
			if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tkWatch,
				FenceToken: fenceToken("ws-watch-fence"),
				Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
			}); out.code != 0 {
				t.Fatalf("fence org-watch: %s", out)
			}
			_, fenceOut := awaitWatchEnd(t, stFence)
			if fenceOut.code != connect.CodeFailedPrecondition || fenceOut.reason != "TENANT_FENCED" ||
				fenceOut.metadata["tenantType"] != "ws.org_id" || fenceOut.metadata["tenant"] != "org-watch" || fenceOut.metadata["fenceId"] == "" {
				t.Fatalf("Watch fenced in Phase 2 = %s, want FAILED_PRECONDITION/TENANT_FENCED for ws.org_id/org-watch with fenceId", fenceOut)
			}
			ssFence, ok := findStatementStatsRow(t, monitor, "ws.fence_p2")
			if !ok || ssFence["execution_count"].GetUint64Value() != 1 ||
				ssFence["grpc_code"].GetStringValue() != "OK" ||
				!isValNull(ssFence["reason"]) {
				t.Fatalf("ws.fence_p2 statement_stats = %v (found=%t), want 1 OK", ssFence, ok)
			}

			// 6. Pre-snapshot rejections are excluded from statement_stats and tenant_stats.
			_ = watchOutcome(t, admin, &osmiav1.WatchRequest{Tag: "ws.bad_sql", Sql: "SELEC BROKEN"})
			wantError(t, "unauthorized Watch", watchOutcome(t, noCE, &osmiav1.WatchRequest{Tenant: tkWatch, Tag: "ws.denied", Sql: "SELECT id FROM ws.t_items"}), connect.CodePermissionDenied, "", nil)
			fencedPreOut := watchOutcome(t, admin, &osmiav1.WatchRequest{Tenant: tkFenced, Tag: "ws.fenced_pre", Sql: "SELECT id FROM ws.t_items"})
			if fencedPreOut.code != connect.CodeFailedPrecondition || fencedPreOut.reason != "TENANT_FENCED" ||
				fencedPreOut.metadata["tenantType"] != "ws.org_id" || fencedPreOut.metadata["tenant"] != "org-fenced" || fencedPreOut.metadata["fenceId"] == "" {
				t.Fatalf("fenced pre-snapshot Watch = %s, want FAILED_PRECONDITION/TENANT_FENCED for ws.org_id/org-fenced with fenceId", fencedPreOut)
			}
			for _, excluded := range []string{"ws.bad_sql", "ws.denied", "ws.fenced_pre"} {
				if row, found := findStatementStatsRow(t, monitor, excluded); found {
					t.Fatalf("pre-snapshot rejected Watch %q leaked into statement_stats: %v", excluded, row)
				}
			}

			// 7. Pre-PURGE TENANT Watch Phase 1 spanning PURGE TENANT FORCE must not revive the tenant.
			ask(`{"op":"fault","kind":"clock","name":"` + faultWatchPhase1Hold + `","on":true}`)
			var purgeWatchDone atomic.Bool
			purgeWatch := testworkers.Start(1, func(int) error {
				defer purgeWatchDone.Store(true)
				_ = watchOutcome(t, admin, &osmiav1.WatchRequest{
					Tenant: tkPurge,
					Tag:    "ws.pre_purge",
					Sql:    "SELECT id FROM ws.t_items",
				})
				return nil
			})
			ask(`{"op":"stalled","kind":"clock","name":"` + faultWatchPhase1Hold + `","count":1}`)
			if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant: tkPurge,
				Steps:  []*osmiav1.SqlStep{sqlStep("PURGE TENANT FORCE")},
			}); out.code != 0 {
				ask(`{"op":"fault","kind":"clock","name":"` + faultWatchPhase1Hold + `","on":false}`)
				_ = purgeWatch.Wait()
				t.Fatalf("PURGE TENANT FORCE org-purge: %s", out)
			}
			ask(`{"op":"fault","kind":"clock","name":"` + faultWatchPhase1Hold + `","on":false}`)
			_ = procrunner.Until(5*time.Second, func() bool {
				if purgeWatchDone.Load() {
					return true
				}
				_, rows := queryRowsMap(t, monitor, "SELECT * FROM system.watches")
				for _, r := range rows {
					if r["tag"].GetStringValue() == "ws.pre_purge" {
						_, _ = admin.db.Control(t.Context(), &osmiav1.ControlRequest{
							Sql:    "KILL WATCH $id",
							Params: map[string]*osmiav1.Value{"id": uuidValue(r["id"].GetUuidValue())},
						})
						return true
					}
				}
				return false
			})
			if err := purgeWatch.Wait(); err != nil {
				t.Fatal(err)
			}
			_, postPurgeTS := queryRowsMap(t, monitor, "CROSS TENANT SELECT * FROM system.tenant_stats")
			for _, r := range postPurgeTS {
				if r["tenant"].GetStringValue() == "org-purge" {
					t.Fatalf("pre-purge Watch Phase 1 revived purged tenant org-purge: %v", r)
				}
			}

			// 8. Live completed_events() Watch rejection: PERMISSION_DENIED wins over INVALID_REQUEST.
			for name, sql := range map[string]string{
				"consumer": "SELECT _event_id FROM completed_events(ws.ev_c)",
				"queue":    "SELECT _event_id FROM completed_events(ws.q)",
				"schedule": "SELECT _event_id FROM completed_events(ws.sc)",
			} {
				unauth := watchOutcome(t, noCE, &osmiav1.WatchRequest{Sql: sql})
				wantError(t, "unauthorized completed_events "+name, unauth, connect.CodePermissionDenied, "", nil)
				authOut := watchOutcome(t, withCE, &osmiav1.WatchRequest{Sql: sql})
				wantError(t, "authorized completed_events "+name, authOut, connect.CodeInvalidArgument, "INVALID_REQUEST", nil)
			}
		})
	}
}
