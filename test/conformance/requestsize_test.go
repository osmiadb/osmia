package conformance

import (
	"io"
	"maps"
	"net/http"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"
	"google.golang.org/protobuf/proto"
)

// requestMaxBytes is the limit of the size of a request, counted in the
// bytes of its Protobuf encoding.
const requestMaxBytes = 64 << 20

// statementPadBytes is the number of the spaces after the SQL of each
// statement of sizedRequest. It keeps each statement below the limit of the
// size of a statement.
const statementPadBytes = 1<<20 - 1<<10

// sizedRequest returns a request whose Protobuf encoding has n bytes: a
// batch of statements that read the table accounts, each with spaces after
// its SQL.
func sizedRequest(t *testing.T, n int) *osmiav1.ExecuteTxRequest {
	t.Helper()
	const sql = "SELECT * FROM accounts"
	req := &osmiav1.ExecuteTxRequest{}
	for proto.Size(req) < n {
		req.Statements = append(req.Statements, &osmiav1.SqlStep{Sql: sql + strings.Repeat(" ", statementPadBytes)})
	}
	last := req.Statements[len(req.Statements)-1]
	for size := proto.Size(req); size != n; size = proto.Size(req) {
		pad := len(last.Sql) - len(sql) - (size - n)
		if pad < 0 {
			t.Fatalf("no request of %d bytes: the last statement cannot lose %d bytes", n, size-n)
		}
		last.Sql = sql + strings.Repeat(" ", pad)
	}
	return req
}

// A request whose Protobuf encoding has exactly 64 MiB runs. One with a
// byte more fails with SIZE_LIMIT_EXCEEDED and limit=request, on both entry
// points, as both count the Protobuf encoding. The server then serves the
// next request.
func TestARequestOverTheSizeLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it checks the limit of the size of the request of ExecuteTx, which holds every statement"),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{{Sql: createAccounts}}}); got.code != 0 {
				t.Fatalf("ExecuteTx of CREATE TABLE = %v, want a response", got)
			}
			at := sizedRequest(t, requestMaxBytes)
			got, res := cl.executeTxResponse(t, at)
			if got.code != 0 || len(res.GetResults()) != len(at.GetStatements()) {
				t.Errorf("ExecuteTx of %d bytes = %v, want a result for each of its %d statements", requestMaxBytes, got, len(at.GetStatements()))
			}
			got = cl.executeTx(t, sizedRequest(t, requestMaxBytes+1))
			if got.code != connect.CodeResourceExhausted || got.reason != "SIZE_LIMIT_EXCEEDED" || !maps.Equal(got.metadata, map[string]string{"limit": "request"}) {
				t.Errorf("ExecuteTx of %d bytes = %v, want RESOURCE_EXHAUSTED with SIZE_LIMIT_EXCEEDED and limit=request", requestMaxBytes+1, got)
			}
			if got := cl.getServerInfo(t); got.code != 0 {
				t.Errorf("GetServerInfo after the large request = %v, want a response", got)
			}
		},
	})
}

// httpBodyMaxBytes is the limit of the bytes of the body of an HTTP/JSON
// request, which the server reads before it decodes the message.
const httpBodyMaxBytes = 256 << 20

// paddedBody is an http.RoundTripper that sends, in place of the body of
// each request, the JSON object {} and spaces after it: n bytes in all. The
// body comes from a reader, so the client does not hold it in memory.
type paddedBody struct {
	base http.RoundTripper
	n    int64
}

func (p paddedBody) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		if err := r.Body.Close(); err != nil {
			return nil, err
		}
	}
	r = r.Clone(r.Context())
	r.Body = io.NopCloser(io.MultiReader(strings.NewReader("{}"), io.LimitReader(spaces{}, p.n-2)))
	r.GetBody = nil
	r.ContentLength = p.n
	return p.base.RoundTrip(r)
}

// spaces is a reader of spaces that never ends.
type spaces struct{}

func (spaces) Read(b []byte) (int, error) {
	for i := range b {
		b[i] = ' '
	}
	return len(b), nil
}

// paddedClient returns a client of HTTP/JSON on s whose requests have a
// body of n bytes, as paddedBody sends them.
func paddedClient(t *testing.T, s *osmiaServer, n int64) *client {
	t.Helper()
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	tr := &http.Transport{Protocols: &protocols}
	t.Cleanup(tr.CloseIdleConnections)
	hc := &http.Client{Transport: paddedBody{base: tr, n: n}}
	cc := newConnectClientWith(t, connecthttp.NewTransport(hc, s.baseURL(), connecthttp.WithProtoJSON()), auditInterceptor(t, entryHTTPJSON, true))
	return &client{db: osmiav1connect.NewDatabaseServiceClient(cc), test: osmiav1connect.NewTestServiceClient(cc), srv: s, mode: modeOf(t)}
}

// The server reads up to 256 MiB of the body of an HTTP/JSON request before
// it decodes the message. A body of exactly 256 MiB runs: a small message
// with spaces after it. A body of one byte more fails with
// SIZE_LIMIT_EXCEEDED and limit=request, before the server decodes it. The
// server then serves the next request.
func TestAnHTTPJSONBodyOverItsLimitFailsBeforeItIsDecoded(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  HTTPJSONOnly("tests the 256 MiB HTTP/JSON raw body size limit"),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo only"),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			if got := paddedClient(t, s, httpBodyMaxBytes).getServerInfo(t); got.code != 0 {
				t.Errorf("GetServerInfo with a body of %d bytes = %v, want a response", httpBodyMaxBytes, got)
			}
			got := paddedClient(t, s, httpBodyMaxBytes+1).getServerInfo(t)
			wantError(t, "GetServerInfo with a body of 256 MiB and one byte", got, connect.CodeResourceExhausted, "SIZE_LIMIT_EXCEEDED", map[string]string{"limit": "request"})
			if got := newClient(t, s, c.entryPoint).getServerInfo(t); got.code != 0 {
				t.Errorf("GetServerInfo after the large body = %v, want a response", got)
			}
		},
	})
}
