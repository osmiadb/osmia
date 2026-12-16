package conformance

import (
	"errors"
	"net/http"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/proto"
)

// The tests in this file give the server secrets and data values, as marker
// values, and check that none of them appears in an error or a log line. The
// output check also looks for the markers in the output of every test.

// secretsCheckLines fails the test for each marker in the lines that p wrote.
func secretsCheckLines(t *testing.T, p *process) {
	t.Helper()
	for _, l := range p.stdoutLines() {
		for _, v := range outputLeaks("a log line", l.text) {
			t.Error(v)
		}
	}
	for _, l := range p.stderrLines() {
		for _, v := range outputLeaks("a line of stderr", l.text) {
			t.Error(v)
		}
	}
}

func TestSecretsAdminTokenStaysOutOfTheLog(t *testing.T) {
	parallel(t)
	base := []string{"--in-memory", "--listen", listenAnyPort}
	cases := map[string]struct {
		args []string
		env  []string
		file string
	}{
		"flag":                         {args: []string{"--admin-token=" + markerAdminToken}},
		"flag and a separate value":    {args: []string{"--admin-token", markerAdminToken}},
		"flag given twice":             {args: []string{"--admin-token=" + markerAdminToken, "--admin-token=" + markerAdminToken}},
		"flag and an invalid setting":  {args: []string{"--admin-token=" + markerAdminToken, "--log-level=loud"}},
		"environment variable":         {env: []string{"OSMIA_ADMIN_TOKEN=" + markerAdminToken}},
		"configuration file":           {file: `admin_token = "` + markerAdminToken + `"` + "\n"},
		"configuration file not TOML":  {file: `admin_token = "` + markerAdminToken + "\n"},
		"configuration file bare word": {file: `admin_token = ` + markerAdminToken + "\n"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			args := append(append([]string{}, base...), tc.args...)
			if tc.file != "" {
				args = append(args, "--config", configFile(t, tc.file))
			}
			p := startOsmia(t, args, tc.env)
			if code := p.wait(t); code != 3 {
				t.Errorf("osmia exited with %d, want 3", code)
			}
			lines := p.logLines()
			if len(lines) == 0 || lines[len(lines)-1].fields["event"] != "startup_failed" {
				t.Fatalf("the last log line is not startup_failed: %q", lines)
			}
			secretsCheckLines(t, p)
		})
	}
}

// secretsClient returns a client of the entry point e of s, as newClient
// does. Each request has header. When body is not nil, the client sends
// body in place of each request message.
func secretsClient(t *testing.T, s *osmiaServer, e entryPoint, header http.Header, body []byte) *client {
	t.Helper()
	var protocols http.Protocols
	var opts []connecthttp.Option
	switch e {
	case entryGRPC:
		protocols.SetUnencryptedHTTP2(true)
		opts = append(opts, connecthttp.WithGRPC())
		if body != nil {
			opts = append(opts, connecthttp.WithCodecs(malformedCodec{connectproto.NewBinaryCodec(), body}))
		}
	case entryHTTPJSON:
		protocols.SetHTTP1(true)
		opts = append(opts, connecthttp.WithProtoJSON())
		if body != nil {
			opts = append(opts, connecthttp.WithCodecs(malformedCodec{connectproto.NewJSONCodec(), body}))
		}
	default:
		t.Fatalf("no client for the entry point %q", e)
	}
	tr := &http.Transport{Protocols: &protocols}
	t.Cleanup(tr.CloseIdleConnections)
	hc := &http.Client{Transport: headerTransport{base: tr, header: header}}
	cc := newConnectClientWith(t, connecthttp.NewTransport(hc, s.baseURL(), opts...), auditInterceptor(t, e, true))
	return &client{db: osmiav1connect.NewDatabaseServiceClient(cc), test: osmiav1connect.NewTestServiceClient(cc), srv: s, mode: modeOf(t)}
}

// secretsCall records the outcome of a call of method, and fails the test
// for each marker in the error that the call returned.
func secretsCall(t *testing.T, method string, res proto.Message, err error) outcome {
	t.Helper()
	o := record(t, method, res, err)
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return o
	}
	for _, v := range outputLeaks("the message of the error of "+method, ce.Message()) {
		t.Error(v)
	}
	for _, d := range ce.Details() {
		if m, err := connectproto.UnmarshalErrorDetail(d); err == nil {
			if info, ok := m.(*errdetails.ErrorInfo); ok {
				for k, v := range info.GetMetadata() {
					for _, x := range outputLeaks("the metadata of the error of "+method, k+"="+v) {
						t.Error(x)
					}
				}
			}
		}
	}
	return o
}

// secretsMalformedBodies are request messages that cannot be decoded and
// that carry a data value, for each entry point.
var secretsMalformedBodies = map[entryPoint][]byte{
	// Field 1 has the length 127, and fewer bytes follow it.
	entryGRPC:     append([]byte{0x0a, 0x7f}, markerRequestBody...),
	entryHTTPJSON: []byte(`{"value":"` + markerRequestBody + `"`),
}

func TestSecretsAndDataValuesStayOutOfErrorsAndLogs(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("sends a crafted raw ExecuteTx request carrying secret markers across all batch fields"),
		run: func(t *testing.T, c combination) {
			// At the level debug, the server writes a line for each request.
			// The rule covers every level.
			s := startIn(t, c.configuration, "--log-level", "debug")
			header := http.Header{"Authorization": {"Bearer " + markerAuthorization}}
			cl := secretsClient(t, s, c.entryPoint, header, nil)
			sql := "INSERT INTO public.users (email) VALUES ('" + markerSQLLiteral + "')"
			params := []*osmiav1.Value{
				{Kind: &osmiav1.Value_StringValue{StringValue: markerParameter}},
				{Kind: &osmiav1.Value_BytesValue{BytesValue: []byte(markerPayload)}},
			}

			if o := cl.getServerInfo(t); o.code != 0 {
				t.Errorf("GetServerInfo with an Authorization header = %v, want a response", o)
			}
			cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"))
			txRes, txErr := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{
				IdempotencyKey: markerIdempotencyKey,
				Steps: []*osmiav1.SqlStep{
					{Sql: sql, Params: paramsOf(params...)},
					sqlStep("EMIT INTO orders (type, payload) VALUES ('order_created', $p3) ORDERING KEY $p1 HEADERS MAP['source' => $p2] VISIBLE AFTER INTERVAL '1 minute' NAMED $p4",
						stringValue(markerOrderingKey), stringValue(markerHeaderValue), bytesValue([]byte(markerPayload)...), stringValue(markerEventName)),
					sqlStep("ACK ON w $p1", stringValue(markerReceipt)),
				},
			})
			jobRes, jobErr := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: "START JOB DELETE FROM public.users WHERE email = $p1", Params: paramsOf(params[0])})
			jobControlRes, jobControlErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB $p1", Params: paramsOf(params[0])})
			extendRes, extendErr := cl.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: markerReceipt, Target: &osmiav1.ExtendRequest_Delivery{Delivery: "w"}})
			controlRes, controlErr := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: sql, Params: paramsOf(params...)})
			bad := secretsClient(t, s, c.entryPoint, header, secretsMalformedBodies[c.entryPoint])
			infoRes, infoErr := bad.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
			for _, o := range []outcome{
				secretsCall(t, "ExecuteTx", txRes, txErr),
				secretsCall(t, "StartJob", jobRes, jobErr),
				secretsCall(t, "ControlJob", jobControlRes, jobControlErr),
				secretsCall(t, "Control", controlRes, controlErr),
				secretsCall(t, "GetServerInfo", infoRes, infoErr),
			} {
				if o.code == 0 {
					t.Errorf("%v, want an error", o)
				}
			}
			// The marker is no receipt, so Extend fails with
			// RECEIPT_INVALID, and its message holds no part of the marker.
			if o := secretsCall(t, "Extend", extendRes, extendErr); o.reason != "RECEIPT_INVALID" {
				t.Errorf("Extend of a marker = %v, want RECEIPT_INVALID", o)
			}

			secretsFenceTokens(t, s, c.entryPoint, header)

			if code := s.stop(t); code != 0 {
				t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
			}
			debug := 0
			for _, l := range s.p.logLines() {
				if l.fields["level"] == "debug" {
					debug++
				}
			}
			if debug == 0 {
				t.Errorf("osmia wrote no debug line at the level debug: %q", s.p.logLines())
			}
			secretsCheckLines(t, s.p)
		},
	})
}

// secretsFenceTokens sends each RPC with a fence_token, a fence token in its
// canonical form and a fence_token that is not one, to s through the entry
// point e, with the header header, and through gRPC for the streams of
// Transaction. The canonical token passes the format and fails at the fence
// of the tenant, which is not fenced; the other fails with INVALID_VALUE. No
// error holds either token.
func secretsFenceTokens(t *testing.T, s *osmiaServer, e entryPoint, header http.Header) {
	t.Helper()
	cl := secretsClient(t, s, e, header, nil)
	g := secretsClient(t, s, entryGRPC, header, nil)
	cl.execDDL(t, sqlStep(createTKString))
	for _, tc := range []struct{ token, want string }{{markerFenceToken, "TENANT_FENCED"}, {markerMalformedFenceToken, "INVALID_VALUE"}} {
		token, want := tc.token, tc.want
		txRes, txErr := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tenantKey("a"), FenceToken: token, Steps: []*osmiav1.SqlStep{sqlStep("SELECT 1")}})
		queryOut, _ := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("a"), FenceToken: token, Sql: "SELECT 1"})
		jobRes, jobErr := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: tenantKey("a"), FenceToken: token, Sql: "START JOB DELETE FROM public.users"})
		controlRes, controlErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Tenant: tenantKey("a"), FenceToken: token, Sql: "RESUME JOB 'j'"})
		begin, _ := g.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{Tenant: tenantKey("a"), FenceToken: token, ReadOnly: true}))
		for _, o := range []outcome{
			secretsCall(t, "ExecuteTx", txRes, txErr),
			queryOut,
			secretsCall(t, "StartJob", jobRes, jobErr),
			secretsCall(t, "ControlJob", controlRes, controlErr),
			begin,
		} {
			if o.reason != want {
				t.Errorf("%v with a fence_token, want %s", o, want)
			}
			for k, v := range o.metadata {
				for _, x := range outputLeaks("the metadata of the error of "+o.method, k+"="+v) {
					t.Error(x)
				}
			}
		}
	}
}
