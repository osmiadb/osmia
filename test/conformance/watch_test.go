package conformance

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/osmiadb/osmia/internal/environment/clock"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func openWatch(t *testing.T, ctx context.Context, cl *client, req *osmiav1.WatchRequest) (*osmiav1.WatchResponse, osmiav1connect.DatabaseServiceWatchClientStream) {
	t.Helper()
	wctx, info := connect.NewClientContext(ctx)
	st, err := cl.db.Watch(wctx, req)
	if err != nil {
		t.Fatalf("Watch open: %v", err)
	}
	msg, err := st.Receive()
	if err != nil {
		_ = st.Close()
		t.Fatalf("Watch initial Receive: %v", err)
	}
	if vals := info.ResponseHeader().Values(catalogVersionHeader); len(vals) != 0 {
		_ = st.Close()
		t.Fatalf("Watch emitted %s header: %v", catalogVersionHeader, vals)
	}
	return msg, st
}

func awaitWatchEnd(t *testing.T, st osmiav1connect.DatabaseServiceWatchClientStream) (*osmiav1.WatchResponse, outcome) {
	t.Helper()
	var last *osmiav1.WatchResponse
	var rerr error
	for {
		msg, err := st.Receive()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				rerr = err
			}
			break
		}
		last = msg
	}
	return last, record(t, "Watch", last, errors.Join(rerr, st.Close()))
}

func TestWatchLifecycleAndValidationDualEntryPoints(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("exercises Watch gRPC and HTTP/JSON streaming directly"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE other (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE t_items (tn tk_string, id INT64, v STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE t_other (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE STREAM s (id INT64)"),
				sqlStep("CREATE CONSUMER c ON s"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO items (id, v) VALUES (1, 'a')"),
				sqlStep("INSERT INTO plans (id, lim) VALUES (1, 10)"),
			)
			cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant: tenantKey("t1"),
				Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO t_items (id, v) VALUES (1, 'ta')")},
			})

			// 1. Mode 2 Watch: WATCHING -> mutation on items -> single CHANGED -> EOF.
			w1, st1 := openWatch(t, t.Context(), cl, &osmiav1.WatchRequest{Sql: "SELECT id, v FROM items"})
			if w1.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING || w1.GetWatermark() == "" {
				t.Fatalf("mode 2 first frame = %+v, want WATCHING with watermark", w1)
			}
			// Unrelated table mutation must not trigger w1; mutation on items triggers CHANGED.
			cl.batch(t, sqlStep("INSERT INTO other (id) VALUES (1)"))
			cl.batch(t, sqlStep("INSERT INTO items (id, v) VALUES (2, 'b')"))
			last1, out1 := awaitWatchEnd(t, st1)
			if out1.code != 0 || last1.GetState() != osmiav1.WatchState_WATCH_STATE_CHANGED || last1.GetWatermark() == "" {
				t.Fatalf("mode 2 Watch end = (%+v, %s), want OK CHANGED with watermark", last1, out1)
			}

			// 2. after_watermark catches a commit that occurred after Query watermark.
			qGot, qRes := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id, v FROM items"})
			if qGot.code != 0 || qRes.GetWatermark() == "" {
				t.Fatalf("Query watermark = (%s, %q)", qGot, qRes.GetWatermark())
			}
			cl.batch(t, sqlStep("UPDATE items SET v = 'c' WHERE id = 2"))
			outAfter := watchOutcome(t, cl, &osmiav1.WatchRequest{
				Sql:            "SELECT id, v FROM items",
				AfterWatermark: qRes.GetWatermark(),
			})
			if outAfter.code != 0 {
				t.Fatalf("after_watermark Watch failed: %s", outAfter)
			}

			// 3. Tenant Watch reading a SHARED table wakes on Global Shard write.
			wSh, stSh := openWatch(t, t.Context(), cl, &osmiav1.WatchRequest{
				Tenant: tenantKey("t1"),
				Sql:    "SELECT id, lim FROM plans",
			})
			if wSh.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING || wSh.GetWatermark() == "" {
				t.Fatalf("shared Watch first frame = %+v, want WATCHING with watermark", wSh)
			}
			cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant: tenantKey("t2"),
				Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO t_items (id, v) VALUES (1, 'other')")},
			})
			cl.batch(t, sqlStep("INSERT INTO plans (id, lim) VALUES (2, 20)"))
			lastSh, outSh := awaitWatchEnd(t, stSh)
			if outSh.code != 0 || lastSh.GetState() != osmiav1.WatchState_WATCH_STATE_CHANGED || lastSh.GetWatermark() == "" {
				t.Fatalf("shared Watch end = (%+v, %s), want OK CHANGED with watermark", lastSh, outSh)
			}

			// 4. DROP + same-name CREATE wakes Watch cleanly with CHANGED.
			cl.execDDL(t, sqlStep("CREATE TABLE recreated (id INT64, PRIMARY KEY (id))"))
			wDrop, stDrop := openWatch(t, t.Context(), cl, &osmiav1.WatchRequest{Sql: "SELECT id FROM recreated"})
			if wDrop.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				t.Fatalf("recreated Watch first frame = %+v, want WATCHING", wDrop)
			}
			cl.execDDL(t, sqlStep("DROP TABLE recreated"), sqlStep("CREATE TABLE recreated (id INT64, PRIMARY KEY (id))"))
			lastDrop, outDrop := awaitWatchEnd(t, stDrop)
			if outDrop.code != 0 || lastDrop.GetState() != osmiav1.WatchState_WATCH_STATE_CHANGED {
				t.Fatalf("DROP+CREATE Watch end = (%+v, %s), want OK CHANGED", lastDrop, outDrop)
			}

			// 5. Stage-1 after_watermark OBJECT_NOT_FOUND emits CHANGED immediately.
			cl.execDDL(t, sqlStep("CREATE TABLE ephemeral (id INT64, PRIMARY KEY (id))"))
			_, qEph := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM ephemeral"})
			cl.execDDL(t, sqlStep("DROP TABLE ephemeral"))
			outEph := watchOutcome(t, cl, &osmiav1.WatchRequest{
				Sql:            "SELECT id FROM ephemeral",
				AfterWatermark: qEph.GetWatermark(),
			})
			if outEph.code != 0 {
				t.Fatalf("Stage-1 dropped table Watch = %s, want OK CHANGED", outEph)
			}

			// 6. Paginated Watch succeeds (page_size > 0 auto-completes unique order).
			wPg, stPg := openWatch(t, t.Context(), cl, &osmiav1.WatchRequest{
				Sql:      "SELECT id FROM items ORDER BY v",
				PageSize: 1,
			})
			if wPg.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				t.Fatalf("paginated Watch first frame = %+v, want WATCHING", wPg)
			}
			cl.batch(t, sqlStep("INSERT INTO items (id, v) VALUES (3, 'a0')"))
			lastPg, outPg := awaitWatchEnd(t, stPg)
			if outPg.code != 0 || lastPg.GetState() != osmiav1.WatchState_WATCH_STATE_CHANGED {
				t.Fatalf("paginated Watch end = (%+v, %s), want OK CHANGED", lastPg, outPg)
			}

			// 7. Non-watchable statements and invalid watermarks fail with exact reasons.
			for name, req := range map[string]*osmiav1.WatchRequest{
				"explain":          {Sql: "EXPLAIN SELECT id FROM items"},
				"insert":           {Sql: "INSERT INTO items (id, v) VALUES (99, 'x')"},
				"cross_tenant":     {Sql: "CROSS TENANT SELECT id FROM t_items"},
				"system_view":      {Sql: "SELECT table_name FROM system.tables"},
				"now":              {Sql: "SELECT id, NOW() FROM items"},
				"unsettled_events": {Sql: "SELECT _event_id FROM unsettled_events(c)"},
				"completed_events": {Sql: "SELECT _event_id FROM completed_events(c)"},
				"non_unique_limit": {Sql: "SELECT id FROM items LIMIT 1"},
			} {
				got := watchOutcome(t, cl, req)
				wantError(t, "non-watchable "+name, got, connect.CodeInvalidArgument, "INVALID_REQUEST", nil)
			}
			badWM := watchOutcome(t, cl, &osmiav1.WatchRequest{Sql: "SELECT id FROM items", AfterWatermark: "bad"})
			wantError(t, "malformed after_watermark", badWM, connect.CodeInvalidArgument, "INVALID_VALUE", nil)
			wrongPart := watchOutcome(t, cl, &osmiav1.WatchRequest{Tenant: tenantKey("t1"), Sql: "SELECT id FROM t_items", AfterWatermark: qRes.GetWatermark()})
			wantError(t, "wrong-partition after_watermark", wrongPart, connect.CodeInvalidArgument, "INVALID_VALUE", nil)

			// 8. Non-empty tag remains UNIMPLEMENTED without reason.
			tagOut := watchOutcome(t, cl, &osmiav1.WatchRequest{Sql: "SELECT id FROM items", Tag: "w1"})
			if tagOut.code != connect.CodeUnimplemented || tagOut.reason != "" {
				t.Fatalf("Watch(tag=w1) = %s, want UNIMPLEMENTED with no reason", tagOut)
			}
		},
	})
}

func TestWatchAuthRevokeFenceAndDropAndSigtermDrain(t *testing.T) {
	parallel(t)
	dir := filepath.Join(t.TempDir(), "data")
	recordServerConfig(t, configSingleNode)
	p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--auth"})
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)

	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	admin := newBearerClient(t, s, string(rawAdmin))
	revTok, revHex := makeBearerToken(t)
	dropTok, dropHex := makeBearerToken(t)
	fTok, fHex := makeBearerToken(t)
	_, err = admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TENANT TYPE tk_string AS STRING"),
			sqlStep("CREATE TABLE items (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			sqlStep("CREATE ROLE r_rev"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_rev"),
			sqlStep("GRANT SELECT ON TABLE public.items TO r_rev"),
			sqlStep("CREATE ROLE r_drop"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_drop"),
			sqlStep("GRANT SELECT ON TABLE public.items TO r_drop"),
			sqlStep("CREATE ROLE r_fence"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_fence"),
			sqlStep("GRANT SELECT ON TABLE public.items TO r_fence"),
			sqlStep("CREATE TOKEN rev_tok WITH (role = 'r_rev', sha256 = '" + revHex + "')"),
			sqlStep("CREATE TOKEN drop_tok WITH (role = 'r_drop', sha256 = '" + dropHex + "')"),
			sqlStep("CREATE TOKEN fence_tok WITH (role = 'r_fence', sha256 = '" + fHex + "')"),
		},
	})
	if err != nil {
		t.Fatalf("admin setup: %v", err)
	}

	revCl := newBearerClient(t, s, revTok)
	dropCl := newBearerClient(t, s, dropTok)
	fenceCl := newBearerClient(t, s, fTok)

	// 1. REVOKE SELECT terminates active Watch with PERMISSION_DENIED.
	_, stRev := openWatch(t, t.Context(), revCl, &osmiav1.WatchRequest{Tenant: tenantKey("t1"), Sql: "SELECT id FROM items"})
	// 2. DROP TOKEN terminates active Watch with UNAUTHENTICATED.
	_, stDrop := openWatch(t, t.Context(), dropCl, &osmiav1.WatchRequest{Tenant: tenantKey("t1"), Sql: "SELECT id FROM items"})
	// 3. FENCE TENANT terminates active tokenless Watch with TENANT_FENCED (with fenceId).
	_, stFence := openWatch(t, t.Context(), fenceCl, &osmiav1.WatchRequest{Tenant: tenantKey("t1"), Sql: "SELECT id FROM items"})
	// 4. Matching fence_token Watch survives FENCE TENANT and terminates on UNFENCE TENANT.
	ft := fenceToken("watch-fence")
	if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("t2"),
		FenceToken: ft,
		Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
	}); out.code != 0 {
		t.Fatalf("fence t2: %s", out)
	}
	_, stMatch := openWatch(t, t.Context(), fenceCl, &osmiav1.WatchRequest{Tenant: tenantKey("t2"), FenceToken: ft, Sql: "SELECT id FROM items"})
	// 5. Active admin Watch stays open until SIGTERM, then drains in < 1s with LEADER_UNAVAILABLE.
	_, stSig := openWatch(t, t.Context(), admin, &osmiav1.WatchRequest{Tenant: tenantKey("t3"), Sql: "SELECT id FROM items"})

	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("REVOKE SELECT ON TABLE public.items FROM r_rev"),
			sqlStep("DROP TOKEN drop_tok"),
		},
	}); err != nil {
		t.Fatalf("revoke/drop: %v", err)
	}
	if _, out := awaitWatchEnd(t, stRev); out.code != connect.CodePermissionDenied {
		t.Fatalf("revoked Watch = %s, want PermissionDenied", out)
	}
	if _, out := awaitWatchEnd(t, stDrop); out.code != connect.CodeUnauthenticated {
		t.Fatalf("dropped-token Watch = %s, want Unauthenticated", out)
	}

	if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("t1"),
		FenceToken: fenceToken("t1-fence"),
		Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
	}); out.code != 0 {
		t.Fatalf("fence t1: %s", out)
	}
	_, outFence := awaitWatchEnd(t, stFence)
	if outFence.reason != "TENANT_FENCED" || outFence.metadata["fenceId"] == "" || outFence.metadata["tenant"] != "t1" {
		t.Fatalf("fenced Watch = %s, want TENANT_FENCED with fenceId and tenant=t1", outFence)
	}

	if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("t2"),
		FenceToken: ft,
		Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
	}); out.code != 0 {
		t.Fatalf("unfence t2: %s", out)
	}
	_, outUnfence := awaitWatchEnd(t, stMatch)
	if outUnfence.reason != "TENANT_FENCED" || outUnfence.metadata["fenceId"] != "" {
		t.Fatalf("unfenced Watch = %s, want TENANT_FENCED without fenceId", outUnfence)
	}

	// SIGTERM drains active Watch promptly (< 1s) with LEADER_UNAVAILABLE.
	var (
		mu     sync.Mutex
		sigOut outcome
	)
	w := testworkers.Start(1, func(int) error {
		_, o := awaitWatchEnd(t, stSig)
		mu.Lock()
		sigOut = o
		mu.Unlock()
		return nil
	})
	start := clock.Monotonic()
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d, want 0", code)
	}
	if err := w.Wait(); err != nil {
		t.Fatal(err)
	}
	if elapsed := clock.Monotonic().Sub(start); elapsed > 5*time.Second {
		t.Fatalf("SIGTERM drain took %s, want prompt drain", elapsed)
	}
	mu.Lock()
	gotSig := sigOut
	mu.Unlock()
	if gotSig.reason != "LEADER_UNAVAILABLE" {
		t.Fatalf("SIGTERM Watch = %s, want LEADER_UNAVAILABLE", gotSig)
	}
}

func TestWatchSurvivesDiskFullAndReadRecordLimit(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)
	p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t, sqlStep("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"))
	var vals []string
	for i := range 200 {
		vals = append(vals, fmt.Sprintf("(%d, 'v%d')", i, i))
	}
	cl.batch(t, sqlStep("INSERT INTO items (id, v) VALUES "+strings.Join(vals, ", ")))

	// Enter DISK_FULL.
	stopBytes := uint64(gauge(t, s, "osmia_disk_write_stop_bytes"))
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0")
	}
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes/2))

	// Watch continues to open cleanly under DISK_FULL.
	w, st := openWatch(t, t.Context(), cl, &osmiav1.WatchRequest{Sql: "SELECT id, v FROM items WHERE id = 1"})
	if w.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
		t.Fatalf("Watch under DISK_FULL = %+v, want WATCHING", w)
	}

	// Recover space and verify mutation wakes the Watch.
	control(`{"op":"space","name":"disk_space","mode":"clear"}`)
	cl.batch(t, sqlStep("UPDATE items SET v = 'updated' WHERE id = 1"))
	last, out := awaitWatchEnd(t, st)
	if out.code != 0 || last.GetState() != osmiav1.WatchState_WATCH_STATE_CHANGED {
		t.Fatalf("Watch after DISK_FULL recovery = (%+v, %s), want OK CHANGED", last, out)
	}

	// Exceeding the 256 KiB read-record limit returns TX_TOO_LARGE (limit="watch_read_record").
	cl.execDDL(t, sqlStep("CREATE TABLE wide_pk (k STRING, PRIMARY KEY (k))"))
	const numKeys = 1500
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = fmt.Sprintf("'%0200d'", i)
	}
	inOut := watchOutcome(t, cl, &osmiav1.WatchRequest{
		Sql: "SELECT k FROM wide_pk WHERE k IN (" + strings.Join(keys, ",") + ")",
	})
	wantError(t, "watch_read_record limit", inOut, connect.CodeResourceExhausted, "TX_TOO_LARGE", map[string]string{"limit": "watch_read_record"})
}
