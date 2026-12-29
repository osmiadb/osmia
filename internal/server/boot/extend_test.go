package boot

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/server"
)

// consumeOne opens a stream of Consume on the target for the tenant tn, or
// for every tenant when tn is nil, takes one delivery, and returns it with
// the stream, which the caller closes.
func consumeOne(t *testing.T, env *testServerEnv, target string, tn *osmiav1.TenantKey) (*osmiav1.DeliveredMessage, osmiav1connect.DatabaseServiceConsumeClientStream) {
	t.Helper()
	stream, err := env.client.Consume(t.Context())
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if err := stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: target, Tenant: tn}}}); err != nil {
		t.Fatalf("send SubscribeInit: %v", err)
	}
	subRes, err := stream.Receive()
	if err != nil || subRes.GetSubscribed() == nil {
		t.Fatalf("receive SubscribeResult of %s = %v, %v", target, subRes, err)
	}
	if err := stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 1}}}); err != nil {
		t.Fatalf("send PullCredit: %v", err)
	}
	env.runBackground()
	res, err := stream.Receive()
	if err != nil {
		t.Fatalf("receive a delivery of %s: %v", target, err)
	}
	return res.GetMessage(), stream
}

// postJSON sends the request body of the procedure of DatabaseService over
// HTTP/JSON, and returns the status and the body of the response.
func postJSON(t *testing.T, env *testServerEnv, procedure, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://pipe/osmia.v1.DatabaseService/"+procedure, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := (&http.Client{Transport: env.tr}).Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", procedure, err)
	}
	defer func() { _ = res.Body.Close() }()
	var out bytes.Buffer
	if _, err := out.ReadFrom(res.Body); err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, out.String()
}

// Extend serves gRPC and HTTP/JSON: it extends the deadline of a delivery in
// progress, and fails with RECEIPT_INVALID on a receipt that names no
// deadline. It checks the request before the target, and the target before the
// receipt: an empty receipt fails with INVALID_VALUE, a request with no
// target with INVALID_REQUEST, and a target that does not exist with
// OBJECT_NOT_FOUND.
func TestExtendServesGRPCAndHTTP(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := startTestServer(t, nil)
		defer func() {
			if err := env.stop(); err != nil {
				t.Errorf("stop server: %v", err)
			}
		}()
		mustCatalogTx(t, env.client, "CREATE STREAM s (kind STRING, payload BYTES)", "CREATE CONSUMER c ON s")
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: "EMIT INTO s (kind, payload) VALUES ('e', X'01')"}}})
		msg, stream := consumeOne(t, env, "c", nil)
		defer func() { _ = stream.Close() }()

		if _, err := env.client.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: msg.GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}}); err != nil {
			t.Fatalf("Extend over gRPC: %v", err)
		}
		body, err := json.Marshal(map[string]string{"delivery": "public.c", "receipt": msg.GetReceipt()})
		if err != nil {
			t.Fatal(err)
		}
		if code, res := postJSON(t, env, "Extend", string(body)); code != http.StatusOK || res != "{}" {
			t.Fatalf("Extend over HTTP/JSON = %d %s, want 200 {}", code, res)
		}
		for _, c := range []struct {
			name string
			req  *osmiav1.ExtendRequest
			want reasons.Error
		}{
			{"an empty receipt", &osmiav1.ExtendRequest{Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}}, reasons.InvalidValue},
			{"no target", &osmiav1.ExtendRequest{Receipt: msg.GetReceipt()}, reasons.InvalidRequest},
			{"a target that does not exist", &osmiav1.ExtendRequest{Receipt: "nope", Target: &osmiav1.ExtendRequest_Delivery{Delivery: "missing"}}, reasons.ObjectNotFound},
			{"a receipt of a delivery as a scheduled event", &osmiav1.ExtendRequest{Receipt: msg.GetReceipt(), Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "s"}}, reasons.ReceiptInvalid},
			{"a receipt that names no deadline", &osmiav1.ExtendRequest{Receipt: "nope", Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}}, reasons.ReceiptInvalid},
		} {
			_, err := env.client.Extend(t.Context(), c.req)
			if got := connectErrorReason(t, err); got != c.want.Reason() {
				t.Errorf("Extend with %s = %v, want %s", c.name, err, c.want.Reason())
			}
		}
		if code, res := postJSON(t, env, "Extend", `{"delivery":"c","receipt":"nope"}`); code == http.StatusOK || !strings.Contains(res, reasons.ReceiptInvalid.Reason()) {
			t.Fatalf("Extend over HTTP/JSON with a receipt that names no deadline = %d %s, want RECEIPT_INVALID", code, res)
		}
	})
}

// The node opens at most MaxConsumeStreams streams of Consume: the next
// stream fails at once with SERVER_BUSY and the limit
// consume_streams_in_progress, and osmia_consume_streams_active shows the
// open streams. The end of a stream frees its place.
func TestConsumeStreamsPastTheLimitFailWithServerBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := startTestServerWith(t, nil, func(d *server.Deps) { d.MaxConsumeStreams = 2 }, nil)
		defer func() {
			if err := env.stop(); err != nil {
				t.Errorf("stop server: %v", err)
			}
		}()
		open := func() osmiav1connect.DatabaseServiceConsumeClientStream {
			t.Helper()
			stream, err := env.client.Consume(t.Context())
			if err != nil {
				t.Fatalf("Consume: %v", err)
			}
			if err := stream.SendHeaders(); err != nil {
				t.Fatalf("SendHeaders: %v", err)
			}
			synctest.Wait()
			return stream
		}
		first, second := open(), open()
		defer func() { _ = second.Close() }()
		if got := scrapeMetric(t, env, "osmia_consume_streams_active"); got != "osmia_consume_streams_active 2" {
			t.Fatalf("with two open streams /metrics has %q, want 2", got)
		}
		third := open()
		_, err := third.Receive()
		if ce, ok := errors.AsType[*connect.Error](err); !ok || ce.Code() != connect.CodeResourceExhausted {
			t.Fatalf("the third stream = %v, want resource_exhausted", err)
		}
		if got := connectErrorReason(t, err); got != reasons.ServerBusy.Reason() {
			t.Fatalf("the third stream fails with %q, want SERVER_BUSY", got)
		}
		if got := connectErrorMetadata(t, err)[reasons.MetadataLimit.Name()]; got != "consume_streams_in_progress" {
			t.Fatalf("the limit of the third stream is %q, want consume_streams_in_progress", got)
		}
		_ = third.Close()
		_ = first.CloseSend()
		if _, err := first.Receive(); connectErrorReason(t, err) != reasons.InvalidRequest.Reason() {
			t.Fatalf("the first stream ended before SubscribeInit = %v, want INVALID_REQUEST", err)
		}
		synctest.Wait()
		if got := scrapeMetric(t, env, "osmia_consume_streams_active"); got != "osmia_consume_streams_active 1" {
			t.Fatalf("after the first stream ended /metrics has %q, want 1", got)
		}
		fourth := open()
		defer func() { _ = fourth.Close() }()
		if got := scrapeMetric(t, env, "osmia_consume_streams_active"); got != "osmia_consume_streams_active 2" {
			t.Fatalf("with the stream that took the free place /metrics has %q, want 2", got)
		}
	})
}

// scrapeMetric returns the line of /metrics of env that begins with name.
func scrapeMetric(t *testing.T, env *testServerEnv, name string) string {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://pipe/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := (&http.Client{Transport: env.tr}).Do(req)
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	var out bytes.Buffer
	if _, err := out.ReadFrom(res.Body); err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(out.String(), "\n") {
		if strings.HasPrefix(line, name+" ") {
			return line
		}
	}
	return ""
}

// connectErrorMetadata returns the metadata of the ErrorInfo of err.
func connectErrorMetadata(t *testing.T, err error) map[string]string {
	t.Helper()
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("error %v is not a *connect.Error", err)
	}
	for _, det := range ce.Details() {
		if msg, uerr := connectproto.UnmarshalErrorDetail(det); uerr == nil {
			if info, ok := msg.(*errdetails.ErrorInfo); ok {
				return info.GetMetadata()
			}
		}
	}
	return nil
}

// Extend of a deadline of a fenced tenant fails with TENANT_FENCED, with the
// tenant type, the tenant, and the fence ID in its metadata, before its
// receipt: the receipt of a delivery and a receipt that names no scheduled
// event fail the same way. The fence gives back the delivery, so after
// UNFENCE TENANT the receipt names no delivery in progress, and the
// delivery after it extends again.
func TestExtendOfAFencedTenantFailsWithTenantFenced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := startTestServer(t, nil)
		defer func() {
			if err := env.stop(); err != nil {
				t.Errorf("stop server: %v", err)
			}
		}()
		mustCatalogTx(t, env.client, "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE STREAM s (tn tk_string, kind STRING) TENANT KEY (tn)", "CREATE CONSUMER c ON s")
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("a"), Steps: []*osmiav1.SqlStep{{Sql: "EMIT INTO s (tn, kind) VALUES ('a', 'e')"}}})
		msg, stream := consumeOne(t, env, "c", tenantKey("a"))
		defer func() { _ = stream.Close() }()
		raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{1}, 32)))
		if err != nil {
			t.Fatal(err)
		}
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("a"), FenceToken: raw, Steps: []*osmiav1.SqlStep{{Sql: "FENCE TENANT"}}})
		_, err = env.client.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tenantKey("a"), Steps: []*osmiav1.SqlStep{{Sql: "SELECT 1"}}})
		fenceID := connectErrorMetadata(t, err)["fenceId"]
		if fenceID == "" {
			t.Fatalf("a transaction without the token = %v, want TENANT_FENCED with the fence ID", err)
		}
		for _, c := range []struct {
			name string
			req  *osmiav1.ExtendRequest
		}{
			{"the delivery", &osmiav1.ExtendRequest{Tenant: tenantKey("a"), Receipt: msg.GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}}},
			{"a receipt that names no delivery", &osmiav1.ExtendRequest{Tenant: tenantKey("a"), Receipt: "nope", Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}}},
			{"a receipt that names no scheduled event", &osmiav1.ExtendRequest{Tenant: tenantKey("a"), Receipt: "nope", Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "s"}}},
		} {
			_, err := env.client.Extend(t.Context(), c.req)
			if got := connectErrorReason(t, err); got != reasons.TenantFenced.Reason() {
				t.Fatalf("Extend of %s of a fenced tenant = %v, want TENANT_FENCED", c.name, err)
			}
			md := connectErrorMetadata(t, err)
			if md["tenantType"] != "public.tk_string" || md["tenant"] != "a" || md["fenceId"] != fenceID {
				t.Fatalf("Extend of %s of a fenced tenant has the metadata %v, want the tenant and the fence ID %s", c.name, md, fenceID)
			}
		}
		if _, err := env.client.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: tenantKey("b"), Receipt: "nope", Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}}); connectErrorReason(t, err) != reasons.ReceiptInvalid.Reason() {
			t.Fatalf("Extend of another tenant = %v, want RECEIPT_INVALID", err)
		}
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("a"), FenceToken: raw, Steps: []*osmiav1.SqlStep{{Sql: "UNFENCE TENANT"}}})
		_, err = env.client.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: tenantKey("a"), Receipt: msg.GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}})
		if connectErrorReason(t, err) != reasons.ReceiptInvalid.Reason() {
			t.Fatalf("Extend of the delivery before the fence = %v, want RECEIPT_INVALID", err)
		}
		if err := stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 1}}}); err != nil {
			t.Fatal(err)
		}
		env.runBackground()
		res, err := stream.Receive()
		if err != nil {
			t.Fatalf("receive the delivery after UNFENCE TENANT: %v", err)
		}
		again := res.GetMessage()
		if again.GetEventId() != msg.GetEventId() || again.GetDeliverCount() != 1 {
			t.Fatalf("the delivery after UNFENCE TENANT is %v, want the event again with one delivery", again)
		}
		if _, err := env.client.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: tenantKey("a"), Receipt: again.GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}}); err != nil {
			t.Fatalf("Extend of the delivery after UNFENCE TENANT: %v", err)
		}
	})
}
