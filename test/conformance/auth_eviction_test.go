package conformance

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

func diskStopBytesWithBearer(t *testing.T, s *osmiaServer, adminToken string) uint64 {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+adminToken)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		_ = res.Body.Close()
		t.Fatalf("GET /metrics = %d, want 200", res.StatusCode)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	fams, err := parser.TextToMetricFamilies(res.Body)
	if cerr := res.Body.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if err != nil {
		t.Fatalf("parse /metrics: %v", err)
	}
	series := fams["osmia_disk_write_stop_bytes"].GetMetric()
	if len(series) != 1 || series[0].GetGauge() == nil {
		t.Fatalf("osmia_disk_write_stop_bytes series count = %d, want 1", len(series))
	}
	stop := uint64(series[0].GetGauge().GetValue())
	if stop == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0")
	}
	return stop
}

func TestAuthEvictionAlterDropRevokeExpiryAndHeldStreams(t *testing.T) {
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
	adminTok := string(rawAdmin)
	admin := newBearerClient(t, s, adminTok)

	altTok, altHex := makeBearerToken(t)
	_, altNewHex := makeBearerToken(t)
	dropTok, dropHex := makeBearerToken(t)
	revTok, revHex := makeBearerToken(t)
	fenceRevTok, fenceRevHex := makeBearerToken(t)
	diskRevTok, diskRevHex := makeBearerToken(t)
	expTok, expHex := makeBearerToken(t)

	startTime, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	expAt := startTime.Add(10 * time.Minute).UTC().Format(time.RFC3339)

	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TENANT TYPE tk_string AS STRING"),
			sqlStep("CREATE STREAM s (kind STRING, payload BYTES)"),
			sqlStep("CREATE CONSUMER c ON s"),
			sqlStep("CREATE CONSUMER c_disk ON s"),
			sqlStep("CREATE STREAM ts (tn tk_string, kind STRING, payload BYTES) TENANT KEY (tn)"),
			sqlStep("CREATE CONSUMER tc ON ts"),
			sqlStep("CREATE ROLE r_alt"),
			sqlStep("GRANT CONSUME ON CONSUMER public.c TO r_alt"),
			sqlStep("CREATE ROLE r_drop"),
			sqlStep("GRANT CONSUME ON CONSUMER public.c TO r_drop"),
			sqlStep("CREATE ROLE r_rev"),
			sqlStep("GRANT CONSUME ON CONSUMER public.c TO r_rev"),
			sqlStep("CREATE ROLE r_fence_rev"),
			sqlStep("GRANT CONSUME ON CONSUMER public.tc TO r_fence_rev"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_fence_rev"),
			sqlStep("CREATE ROLE r_disk_rev"),
			sqlStep("GRANT CONSUME ON CONSUMER public.c_disk TO r_disk_rev"),
			sqlStep("CREATE ROLE r_exp"),
			sqlStep("GRANT CONSUME ON CONSUMER public.c TO r_exp"),
			sqlStep("CREATE TOKEN alt_tok WITH (role = 'r_alt', sha256 = '" + altHex + "')"),
			sqlStep("CREATE TOKEN drop_tok WITH (role = 'r_drop', sha256 = '" + dropHex + "')"),
			sqlStep("CREATE TOKEN rev_tok WITH (role = 'r_rev', sha256 = '" + revHex + "')"),
			sqlStep("CREATE TOKEN fence_rev_tok WITH (role = 'r_fence_rev', sha256 = '" + fenceRevHex + "')"),
			sqlStep("CREATE TOKEN disk_rev_tok WITH (role = 'r_disk_rev', sha256 = '" + diskRevHex + "')"),
			sqlStep("CREATE TOKEN exp_tok WITH (role = 'r_exp', sha256 = '" + expHex + "', expires_at = '" + expAt + "')"),
		},
	}); err != nil {
		t.Fatalf("admin setup: %v", err)
	}

	// 1. ALTER TOKEN evicts active Consume with UNAUTHENTICATED.
	csAlt := newBearerClient(t, s, altTok).consume(t, "c")
	csAlt.awaitSubscribed(t)
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("ALTER TOKEN alt_tok SET (sha256 = '" + altNewHex + "')")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := csAlt.end(t); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("ALTER TOKEN Consume = %v, want Unauthenticated", err)
	}

	// 2. DROP TOKEN evicts active Consume with UNAUTHENTICATED.
	csDrop := newBearerClient(t, s, dropTok).consume(t, "c")
	csDrop.awaitSubscribed(t)
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("DROP TOKEN drop_tok")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := csDrop.end(t); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("DROP TOKEN Consume = %v, want Unauthenticated", err)
	}

	// 3. REVOKE CONSUME evicts active Consume with PERMISSION_DENIED.
	csRev := newBearerClient(t, s, revTok).consume(t, "c")
	csRev.awaitSubscribed(t)
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("REVOKE CONSUME ON CONSUMER public.c FROM r_rev")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := csRev.end(t); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("REVOKE CONSUME = %v, want PermissionDenied", err)
	}

	// 4. Held stream under FENCE TENANT: REVOKE ANY TENANT terminates immediately and UNFENCE never revives it.
	csFence := newBearerClient(t, s, fenceRevTok).consumeFor(t, "tc", "acme")
	csFence.awaitSubscribed(t)
	tok := fenceToken("acme")
	admin.fenceOf(t, "FENCE TENANT", "acme", tok, sqlStep("FENCE TENANT"))
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("REVOKE ANY TENANT ON TENANT TYPE tk_string FROM r_fence_rev")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := csFence.end(t); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("REVOKE under FENCE TENANT = %v, want PermissionDenied", err)
	}
	admin.fenceOf(t, "UNFENCE TENANT", "acme", tok, sqlStep("UNFENCE TENANT"))
	admin.emitIn(t, "acme", sqlStep("EMIT INTO ts (kind, payload) VALUES ('after-unfence', X'01')"))
	if err := csFence.end(t); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("revoked fenced stream revived after UNFENCE: %v", err)
	}

	// 5. Held streams under DISK_FULL: SubscribeResult succeeds; REVOKE is
	// rejected with RESOURCE_EXHAUSTED (DISK_FULL); DROP CONSUMER terminates its
	// held stream immediately with OBJECT_NOT_FOUND; clock expiry terminates a
	// held stream with UNAUTHENTICATED; disk recovery never revives either.
	stopBytes := diskStopBytesWithBearer(t, s, adminTok)
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes/2))
	csDisk := newBearerClient(t, s, diskRevTok).consume(t, "c_disk")
	csDisk.awaitSubscribed(t)
	csDisk.credit(t, 1)
	csExp := newBearerClient(t, s, expTok).consume(t, "c")
	csExp.awaitSubscribed(t)
	csExp.credit(t, 1)
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("REVOKE CONSUME ON CONSUMER public.c_disk FROM r_disk_rev")},
	}); connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("REVOKE under DISK_FULL = %v, want ResourceExhausted", err)
	}
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("DROP CONSUMER public.c_disk")},
	}); err != nil {
		t.Fatalf("DROP CONSUMER under DISK_FULL: %v", err)
	}
	if err := csDisk.end(t); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("DROP CONSUMER under DISK_FULL = %v, want NotFound", err)
	}
	control(fmt.Sprintf(`{"op":"clock","name":"%s","set":"%s"}`, faultOSClock, expAt))
	if err := csExp.end(t); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("expired Consume under DISK_FULL = %v, want Unauthenticated", err)
	}
	control(`{"op":"space","name":"disk_space","mode":"clear"}`)
	admin.batch(t, sqlStep("EMIT INTO s (kind, payload) VALUES ('after-disk-clear', X'02')"))
	if err := csDisk.end(t); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("dropped disk-held stream revived after disk recovery: %v", err)
	}
	if err := csExp.end(t); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("expired disk-held stream revived after disk recovery: %v", err)
	}
	csFresh := admin.consume(t, "c")
	csFresh.awaitSubscribed(t)
	csFresh.credit(t, 1)
	if got := csFresh.next(t); got.GetValues()[0].GetStringValue() != "after-disk-clear" {
		t.Fatalf("fresh stream after disk recovery got %v, want after-disk-clear", got.GetValues())
	}
}
