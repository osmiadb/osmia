package conformance

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

func newBearerClient(t *testing.T, s *osmiaServer, token string) *client {
	t.Helper()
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

func metricsStatusWithBearer(t *testing.T, s *osmiaServer, token string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	_ = res.Body.Close()
	return res.StatusCode
}

func TestAuthStreamsRPCMetricsControlConsumeExtend(t *testing.T) {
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
	admin := newBearerClient(t, s, string(rawAdmin))
	monTok, monHex := makeBearerToken(t)
	readTok, readHex := makeBearerToken(t)
	pauseTok, pauseHex := makeBearerToken(t)
	anyTok, anyHex := makeBearerToken(t)
	purgeTok, purgeHex := makeBearerToken(t)
	dropTok, dropHex := makeBearerToken(t)
	consumeTok, consumeHex := makeBearerToken(t)
	emitTok, emitHex := makeBearerToken(t)
	allConsTok, allConsHex := makeBearerToken(t)

	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TENANT TYPE tk_string AS STRING"),
			sqlStep("CREATE STREAM s (kind STRING, payload BYTES)"),
			sqlStep("CREATE CONSUMER c ON s WITH (ack_wait = '10 seconds', max_deliver = 3)"),
			sqlStep("CREATE QUEUE q (kind STRING, payload BYTES) WITH (ack_wait = '10 seconds', max_deliver = 3)"),
			sqlStep("CREATE SCHEDULE sc WITH (cron = '0 * * * *', ack_wait = '10 seconds', max_deliver = 3)"),
			sqlStep("CREATE STREAM ts (tn tk_string, kind STRING, payload BYTES) TENANT KEY (tn)"),
			sqlStep("CREATE CONSUMER tc ON ts WITH (ack_wait = '10 seconds', max_deliver = 3)"),
			sqlStep("CREATE ROLE r_pause"),
			sqlStep("GRANT PAUSE ON CONSUMER public.c TO r_pause"),
			sqlStep("GRANT PAUSE ON QUEUE public.q TO r_pause"),
			sqlStep("GRANT PAUSE ON SCHEDULE public.sc TO r_pause"),
			sqlStep("CREATE ROLE r_any"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_any"),
			sqlStep("CREATE ROLE r_purge"),
			sqlStep("GRANT PURGE ON TENANT TYPE tk_string TO r_purge"),
			sqlStep("CREATE ROLE r_drop"),
			sqlStep("GRANT ANY TENANT, PURGE ON TENANT TYPE tk_string TO r_drop"),
			sqlStep("CREATE ROLE r_consume"),
			sqlStep("GRANT CONSUME ON CONSUMER public.c TO r_consume"),
			sqlStep("GRANT CONSUME ON QUEUE public.q TO r_consume"),
			sqlStep("GRANT CONSUME ON SCHEDULE public.sc TO r_consume"),
			sqlStep("GRANT CONSUME ON CONSUMER public.tc TO r_consume"),
			sqlStep("CREATE ROLE r_emit"),
			sqlStep("GRANT EMIT ON STREAM public.s TO r_emit"),
			sqlStep("GRANT EMIT ON QUEUE public.q TO r_emit"),
			sqlStep("CREATE ROLE r_all_consume"),
			sqlStep("GRANT r_consume TO r_all_consume"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_all_consume"),
			sqlStep("CREATE TOKEN mon_tok WITH (role = 'monitor', sha256 = '" + monHex + "')"),
			sqlStep("CREATE TOKEN read_tok WITH (role = 'read_all', sha256 = '" + readHex + "')"),
			sqlStep("CREATE TOKEN pause_tok WITH (role = 'r_pause', sha256 = '" + pauseHex + "')"),
			sqlStep("CREATE TOKEN any_tok WITH (role = 'r_any', sha256 = '" + anyHex + "')"),
			sqlStep("CREATE TOKEN purge_tok WITH (role = 'r_purge', sha256 = '" + purgeHex + "')"),
			sqlStep("CREATE TOKEN drop_tok WITH (role = 'r_drop', sha256 = '" + dropHex + "')"),
			sqlStep("CREATE TOKEN cons_tok WITH (role = 'r_consume', sha256 = '" + consumeHex + "')"),
			sqlStep("CREATE TOKEN emit_tok WITH (role = 'r_emit', sha256 = '" + emitHex + "')"),
			sqlStep("CREATE TOKEN all_cons_tok WITH (role = 'r_all_consume', sha256 = '" + allConsHex + "')"),
		},
	}); err != nil {
		t.Fatalf("admin setup: %v", err)
	}

	// /metrics: 403 for non-admin/non-monitor, 200 for monitor and admin.
	if got := metricsStatusWithBearer(t, s, readTok); got != http.StatusForbidden {
		t.Fatalf("read_all /metrics = %d, want 403", got)
	}
	if got := metricsStatusWithBearer(t, s, consumeTok); got != http.StatusForbidden {
		t.Fatalf("consume_role /metrics = %d, want 403", got)
	}
	if got := metricsStatusWithBearer(t, s, monTok); got != http.StatusOK {
		t.Fatalf("monitor /metrics = %d, want 200", got)
	}
	if got := metricsStatusWithBearer(t, s, string(rawAdmin)); got != http.StatusOK {
		t.Fatalf("admin /metrics = %d, want 200", got)
	}

	pauser := newBearerClient(t, s, pauseTok)
	anyOnly := newBearerClient(t, s, anyTok)
	purgeOnly := newBearerClient(t, s, purgeTok)
	dropper := newBearerClient(t, s, dropTok)
	consumer := newBearerClient(t, s, consumeTok)
	emitter := newBearerClient(t, s, emitTok)
	allConsumer := newBearerClient(t, s, allConsTok)

	// Control: PAUSE/RESUME on Consumer, Queue, Schedule.
	for _, stmt := range []string{
		"PAUSE CONSUMER c", "RESUME CONSUMER c",
		"PAUSE QUEUE q", "RESUME QUEUE q",
		"PAUSE SCHEDULE sc", "RESUME SCHEDULE sc",
	} {
		if _, err := consumer.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: stmt}); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Errorf("unauthorized Control(%q) = %v, want PermissionDenied", stmt, err)
		}
		if _, err := pauser.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: stmt}); err != nil {
			t.Errorf("authorized Control(%q): %v", stmt, err)
		}
	}

	// Control: PAUSE/RESUME OUTBOX and DROP OUTBOX GLOBAL require admin.
	for _, stmt := range []string{"PAUSE OUTBOX", "RESUME OUTBOX", "DROP OUTBOX FROM GLOBAL", "DROP OUTBOX TO GLOBAL"} {
		if _, err := dropper.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: stmt}); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Errorf("non-admin Control(%q) = %v, want PermissionDenied", stmt, err)
		}
		if _, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: stmt}); err != nil {
			t.Errorf("admin Control(%q): %v", stmt, err)
		}
	}

	// Control: DROP OUTBOX TENANT requires admin or (ANY TENANT + PURGE).
	for _, stmt := range []string{"DROP OUTBOX FROM TENANT tk_string 'a'", "DROP OUTBOX TO TENANT tk_string 'a'"} {
		if _, err := anyOnly.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: stmt}); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Errorf("anyOnly Control(%q) = %v, want PermissionDenied", stmt, err)
		}
		if _, err := purgeOnly.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: stmt}); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Errorf("purgeOnly Control(%q) = %v, want PermissionDenied", stmt, err)
		}
		if _, err := dropper.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: stmt}); err != nil {
			t.Errorf("dropper Control(%q): %v", stmt, err)
		}
	}

	// Seed deliveries and scheduled events for Consumer, Queue, Schedule, and Stream.
	res := admin.batch(t,
		sqlStep("EMIT INTO s (kind, payload) VALUES ('now', X'01')"),
		sqlStep("EMIT INTO s (kind, payload) VALUES ('later', X'02') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt"),
		sqlStep("EMIT INTO q (kind, payload) VALUES ('qnow', X'03')"),
		sqlStep("EMIT INTO q (kind, payload) VALUES ('qlater', X'04') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt"),
		sqlStep("TRIGGER SCHEDULE sc"),
	)
	sSchedRec := receiptOf(t, res[1]).GetStringValue()
	qSchedRec := receiptOf(t, res[3]).GetStringValue()

	csC := consumer.consume(t, "c")
	csC.credit(t, 1)
	cRec := csC.next(t).GetReceipt()
	csQ := consumer.consume(t, "q")
	csQ.credit(t, 1)
	qRec := csQ.next(t).GetReceipt()
	csSC := consumer.consume(t, "sc")
	csSC.credit(t, 1)
	scRec := csSC.next(t).GetReceipt()

	// Unscoped Consume on tenanted Consumer requires ANY TENANT in addition to CONSUME.
	if err := consumer.consume(t, "tc").end(t); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("unscoped Consume(tc) without ANY TENANT = %v, want PermissionDenied", err)
	}
	allTC := allConsumer.consume(t, "tc")
	allTC.awaitSubscribed(t)
	allTC.credit(t, 1)
	allTC.quiet(t)

	// Extend delivery requires CONSUME; Extend scheduled requires EMIT.
	for _, tc := range []struct {
		name string
		req  *osmiav1.ExtendRequest
		ok   *client
		deny *client
	}{
		{"consumer delivery", &osmiav1.ExtendRequest{Receipt: cRec, Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}}, consumer, emitter},
		{"queue delivery", &osmiav1.ExtendRequest{Receipt: qRec, Target: &osmiav1.ExtendRequest_Delivery{Delivery: "q"}}, consumer, emitter},
		{"schedule delivery", &osmiav1.ExtendRequest{Receipt: scRec, Target: &osmiav1.ExtendRequest_Delivery{Delivery: "sc"}}, consumer, emitter},
		{"stream scheduled", &osmiav1.ExtendRequest{Receipt: sSchedRec, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "s"}}, emitter, consumer},
		{"queue scheduled", &osmiav1.ExtendRequest{Receipt: qSchedRec, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "q"}}, emitter, consumer},
	} {
		if _, err := tc.deny.db.Extend(t.Context(), tc.req); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Errorf("unauthorized Extend %s = %v, want PermissionDenied", tc.name, err)
		}
		if _, err := tc.ok.db.Extend(t.Context(), tc.req); err != nil {
			t.Errorf("authorized Extend %s: %v", tc.name, err)
		}
	}

	// Verify unauthorized Consume leaves osmia_delivery_workers unchanged at 1 for public.c.
	workerCount := func() float64 {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+"/metrics", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+string(rawAdmin))
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET /metrics: %v", err)
		}
		body, rerr := io.ReadAll(res.Body)
		_ = res.Body.Close()
		if rerr != nil || res.StatusCode != http.StatusOK {
			t.Fatalf("GET /metrics = %d, err=%v", res.StatusCode, rerr)
		}
		parser := expfmt.NewTextParser(model.LegacyValidation)
		families, err := parser.TextToMetricFamilies(strings.NewReader(string(body)))
		if err != nil {
			t.Fatalf("parse /metrics: %v", err)
		}
		series := consumerSeries(families, "osmia_delivery_workers", map[string]string{"object_type": "CONSUMER", "schema_name": "public", "object_name": "c"})
		return series[""]
	}
	if before := workerCount(); before != 1 {
		t.Fatalf("osmia_delivery_workers(public.c) before unauthorized Consume = %v, want 1", before)
	}
	if err := emitter.consume(t, "c").end(t); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("emitter Consume(c) = %v, want PermissionDenied", err)
	}
	if after := workerCount(); after != 1 {
		t.Fatalf("osmia_delivery_workers(public.c) after unauthorized Consume = %v, want 1", after)
	}
}
