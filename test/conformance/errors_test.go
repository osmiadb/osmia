package conformance

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The tests in this file check how the server returns errors. A request whose
// message cannot be decoded causes INVALID_REQUEST. The defect switch
// internal_error of the test-only build causes INTERNAL.

// internalErrorDefect names the defect switch that makes each request fail
// with INTERNAL.
const internalErrorDefect = "internal_error"

// malformedCodec is a codec that sends body in place of each request message.
// It decodes responses with the codec that it embeds.
type malformedCodec struct {
	connect.Codec
	body []byte
}

func (c malformedCodec) MarshalWrite(_ context.Context, dst io.Writer, _ any) error {
	_, err := dst.Write(c.body)
	return err
}

// headerTransport adds header to each request.
type headerTransport struct {
	base   http.RoundTripper
	header http.Header
}

func (h headerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	for k, vs := range h.header {
		r.Header[k] = vs
	}
	return h.base.RoundTrip(r)
}

// malformedClient returns a client of DatabaseService on the entry point e
// whose request messages cannot be decoded. Each request has header.
func malformedClient(t *testing.T, s *osmiaServer, e entryPoint, header http.Header) osmiav1connect.DatabaseServiceClient {
	t.Helper()
	var protocols http.Protocols
	var opts []connecthttp.Option
	switch e {
	case entryGRPC:
		protocols.SetUnencryptedHTTP2(true)
		// The length of field 1 is 5, and no bytes follow it.
		opts = append(opts, connecthttp.WithGRPC(),
			connecthttp.WithCodecs(malformedCodec{connectproto.NewBinaryCodec(), []byte{0x0a, 0x05}}))
	case entryHTTPJSON:
		protocols.SetHTTP1(true)
		opts = append(opts, connecthttp.WithProtoJSON(),
			connecthttp.WithCodecs(malformedCodec{connectproto.NewJSONCodec(), []byte("not json")}))
	default:
		t.Fatalf("no client for the entry point %q", e)
	}
	tr := &http.Transport{Protocols: &protocols}
	t.Cleanup(tr.CloseIdleConnections)
	hc := &http.Client{Transport: headerTransport{base: tr, header: header}}
	return osmiav1connect.NewDatabaseServiceClient(newConnectClientWith(t, connecthttp.NewTransport(hc, s.baseURL(), opts...), auditInterceptor(t, e, true)))
}

// wireError is an error as the client got it.
type wireError struct {
	code    connect.Code
	message string
	// infos are the details that are google.rpc.ErrorInfo, and others is the
	// number of the other details.
	infos  []*errdetails.ErrorInfo
	others int
}

// decodeError returns err as the client got it. It fails the test when err
// is not an error of the RPC protocol.
func decodeError(t *testing.T, err error) wireError {
	t.Helper()
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("the call did not fail with an error of the RPC protocol: %v", err)
	}
	w := wireError{code: ce.Code(), message: ce.Message()}
	for _, d := range ce.Details() {
		m, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			t.Fatalf("decode a detail of the error: %v", err)
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			w.infos = append(w.infos, info)
		} else {
			w.others++
		}
	}
	return w
}

// checkListed checks that w is the error want of the list, as the list says
// that the server sends it.
func checkListed(t *testing.T, w wireError, want reasons.Error) {
	t.Helper()
	if w.code != want.Code() {
		t.Errorf("code = %v, want %v, the code of the list for %q", w.code, want.Code(), want.Reason())
	}
	if want.Reason() == "" {
		if len(w.infos) != 0 || w.others != 0 {
			t.Errorf("the error of %v has %d ErrorInfo and %d other details, want none, because its row has no reason",
				w.code, len(w.infos), w.others)
		}
		return
	}
	if len(w.infos) != 1 || w.others != 0 {
		t.Fatalf("the error has %d ErrorInfo and %d other details, want exactly one ErrorInfo", len(w.infos), w.others)
	}
	info := w.infos[0]
	if info.GetReason() != want.Reason() {
		t.Errorf("reason = %q, want %q", info.GetReason(), want.Reason())
	}
	if info.GetDomain() != "osmiadb" {
		t.Errorf("domain = %q, want osmiadb", info.GetDomain())
	}
	allowed := map[string]bool{}
	for _, f := range want.Metadata() {
		allowed[f.Name()] = true
	}
	for k := range info.GetMetadata() {
		if !allowed[k] {
			t.Errorf("the metadata has the key %q, which the list does not give to %s", k, want.Reason())
		}
	}
}

func TestErrorsUndecodableRequestIsInvalidRequest(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("sends malformed GetServerInfo only"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			_, err := malformedClient(t, s, c.entryPoint, nil).GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
			checkListed(t, decodeError(t, err), reasons.InvalidRequest)
		},
	})
}

func TestErrorsDefectFailsTheRequestWithInternal(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo only"),
		run: func(t *testing.T, c combination) {
			s, control := startInWithDefect(t, c.configuration, internalErrorDefect)
			cl := newClient(t, s, c.entryPoint)
			_, err := cl.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
			got := decodeError(t, err)
			checkListed(t, got, reasons.Internal)

			// The server keeps running, and the next request does not fail
			// with INTERNAL when the defect is off.
			control(`{"op":"defect","name":"` + internalErrorDefect + `","on":false}`)
			if o := cl.getServerInfo(t); o.code == connect.CodeInternal {
				t.Errorf("GetServerInfo after the defect is off = %+v, want no INTERNAL", o)
			}

			if code := s.stop(t); code != 0 {
				t.Errorf("osmia exited with %d after SIGTERM, want 0", code)
			}
			var lines []outputLine
			for _, l := range s.p.logLines() {
				if l.fields["event"] == "internal_error" {
					lines = append(lines, l)
				}
			}
			if len(lines) != 1 {
				t.Fatalf("osmia wrote %d lines of internal_error, want 1: %q", len(lines), s.p.logLines())
			}
			f := lines[0].fields
			if f["level"] != "error" || f["method"] != "GetServerInfo" {
				t.Errorf("the line of internal_error is %q, want the level error and the method GetServerInfo", lines[0].text)
			}
			if e, _ := f["error"].(string); e == "" {
				t.Errorf("the line of internal_error has no error: %q", lines[0].text)
			}
		},
	})
}

// connectHTTPStatus is the HTTP status of each gRPC code, from the table of
// the Connect protocol (https://connectrpc.com/docs/protocol#error-codes).
var connectHTTPStatus = map[string]int{
	"canceled":            499,
	"unknown":             500,
	"invalid_argument":    400,
	"deadline_exceeded":   504,
	"not_found":           404,
	"already_exists":      409,
	"permission_denied":   403,
	"resource_exhausted":  429,
	"failed_precondition": 400,
	"aborted":             409,
	"out_of_range":        400,
	"unimplemented":       501,
	"internal":            500,
	"unavailable":         503,
	"data_loss":           500,
	"unauthenticated":     401,
}

// postJSON sends body to the method of DatabaseService on s over HTTP/JSON,
// and returns the HTTP status and the code in the error of the response.
func postJSON(t *testing.T, s *osmiaServer, method, body string) (status int, code string) {
	t.Helper()
	recordEntryPointTraffic(t, entryHTTPJSON, "/osmia.v1.DatabaseService/"+method)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		s.baseURL()+"/osmia.v1.DatabaseService/"+method, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", method, err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	var e struct {
		Code string `json:"code"`
	}
	if err := json.UnmarshalRead(res.Body, &e); err != nil {
		t.Fatalf("decode the error of %s: %v", method, err)
	}
	return res.StatusCode, e.Code
}

func TestErrorsHTTPStatusFollowsTheConnectTable(t *testing.T) {
	parallel(t)
	t.Run("invalid_argument", func(t *testing.T) {
		s := startServer(t)
		status, code := postJSON(t, s, "GetServerInfo", "not json")
		if code != "invalid_argument" || status != connectHTTPStatus[code] {
			t.Errorf("the response has the status %d and the code %q, want %d and invalid_argument",
				status, code, connectHTTPStatus["invalid_argument"])
		}
	})
	t.Run("internal", func(t *testing.T) {
		s, _ := startServerWithDefect(t, internalErrorDefect)
		status, code := postJSON(t, s, "GetServerInfo", "{}")
		if code != "internal" || status != connectHTTPStatus[code] {
			t.Errorf("the response has the status %d and the code %q, want %d and internal",
				status, code, connectHTTPStatus["internal"])
		}
	})
}

func TestErrorsMessageDoesNotDependOnTheLanguage(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("sends malformed GetServerInfo only"),
		run: func(t *testing.T, c combination) {
			messages := make([]string, 2)
			for i, lang := range []string{"", "ja_JP.UTF-8"} {
				var env []string
				header := http.Header{}
				if lang != "" {
					env = []string{"LANG=" + lang, "LC_ALL=" + lang, "LC_MESSAGES=" + lang}
					header.Set("Accept-Language", "ja")
				}
				s := startInWithEnv(t, c.configuration, env)
				_, err := malformedClient(t, s, c.entryPoint, header).GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
				messages[i] = decodeError(t, err).message
				if code := s.stop(t); code != 0 {
					t.Errorf("osmia exited with %d after SIGTERM, want 0", code)
				}
			}
			if messages[0] != messages[1] {
				t.Errorf("the message with LANG and Accept-Language of Japanese differs from the message without them")
			}
			for _, r := range messages[0] {
				if r < 0x20 || r > 0x7e {
					t.Errorf("the message has the character %q, which is not printable ASCII", r)
					break
				}
			}
		},
	})
}

// startServerWithEnv starts the osmia binary as startServer does, with the
// environment env.
func startServerWithEnv(t *testing.T, env []string) *osmiaServer {
	t.Helper()
	recordStartServerCall(t)
	return awaitServer(t, startOsmia(t, []string{"--in-memory", "--listen", listenAnyPort}, env))
}

// startInWithEnv starts the osmia binary for configuration cf with environment env.
func startInWithEnv(t *testing.T, cf configuration, env []string, args ...string) *osmiaServer {
	t.Helper()
	recordServerConfig(t, cf)
	switch cf {
	case configInMemory:
		return awaitServer(t, startOsmia(t, append([]string{"--in-memory", "--listen", listenAnyPort}, args...), env))
	case configSingleNode:
		dir := t.TempDir()
		s := startDiskServer(t, append([]string{"--data-dir", dir}, args...), env)
		s.dataDir, s.args = dir, args
		return s
	case configHighAvailability:
	}
	t.Fatalf("startInWithEnv has no server for the configuration %q", cf)
	return nil
}

// startServerWithDefect starts the test-only osmia binary as startServer
// starts the release binary, with the defect switch defect on. It returns the
// server, and a function that sends a request on the control connection and
// fails the test when the request fails.
func startServerWithDefect(t *testing.T, defect string) (*osmiaServer, func(req string)) {
	t.Helper()
	recordStartServerCall(t)
	p, control := startControlled(t, []string{"--in-memory", "--listen", listenAnyPort})
	control(`{"op":"defect","name":"` + defect + `","on":true}`)
	control(`{"op":"resume"}`)
	return awaitServer(t, p), control
}

// startInWithDefect starts the test-only osmia binary for configuration cf with
// the defect switch defect on.
func startInWithDefect(t *testing.T, cf configuration, defect string) (*osmiaServer, func(req string)) {
	t.Helper()
	recordServerConfig(t, cf)
	args := []string{"--listen", listenAnyPort}
	switch cf {
	case configInMemory:
		args = append(args, "--in-memory")
	case configSingleNode:
		args = append(args, "--data-dir", t.TempDir())
	case configHighAvailability:
		t.Fatalf("startInWithDefect has no server for the configuration %q", cf)
	}
	p, control := startControlled(t, args)
	control(`{"op":"defect","name":"` + defect + `","on":true}`)
	control(`{"op":"resume"}`)
	return awaitServer(t, p), control
}

// startControlled starts the test-only osmia binary with args, and accepts
// its control connection. The process waits for the resume request. It
// returns the process, and a function that sends a request on the control
// connection and fails the test when the request fails.
func startControlled(t *testing.T, args []string) (*process, func(req string)) {
	t.Helper()
	p, ask := startAsked(t, args)
	return p, func(req string) {
		t.Helper()
		ask(req)
	}
}

// startAsked starts the test-only osmia binary as startControlled does. Its
// function also returns the response to the request.
func startAsked(t *testing.T, args []string, env ...string) (*process, func(req string) map[string]any) {
	t.Helper()
	if slices.Contains(args, "--in-memory") {
		recordServerConfig(t, configInMemory)
	} else if slices.Contains(args, "--data-dir") {
		recordServerConfig(t, configSingleNode)
	}
	ln, path := listenControl(t)
	childEnv := append(slices.Clone(env), controlEnv+"="+path)
	p := startOsmiaTest(t, args, childEnv)
	conn := acceptFrom(t, ln, p)
	t.Cleanup(func() {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) && !errors.Is(err, syscall.EPIPE) {
			t.Error(err)
		}
	})
	r := bufio.NewScanner(conn)
	control := func(req string) map[string]any {
		t.Helper()
		if _, err := conn.Write([]byte(req + "\n")); err != nil {
			t.Fatalf("send %s: %v", req, err)
		}
		if !r.Scan() {
			t.Fatalf("no response to %s: %v", req, r.Err())
		}
		var resp map[string]any
		if err := json.Unmarshal(r.Bytes(), &resp); err != nil {
			t.Fatalf("decode the response to %s: %v", req, err)
		}
		if resp["error"] != nil {
			t.Fatalf("%s failed: %v", req, resp["error"])
		}
		return resp
	}
	return p, control
}

// atRow returns f with the metadata rowIndex of the input row n of the
// statement, counted from 0.
func atRow(f failure, n int) failure {
	m := maps.Clone(f.metadata)
	m["rowIndex"] = strconv.Itoa(n)
	f.metadata = m
	return f
}

// An error names its object by objectType, in UPPER_SNAKE_CASE, and
// objectName, in the canonical form: <namespace>.<name> for a table and
// <namespace>.<table>.<name> for a column, a link, an index, or a
// constraint. The violation of a constraint of a table names the table, and
// no key table. A NULL of non_null() is no violation of a column, and names
// nothing. An error of one input row of a VALUES with two or more rows, or of
// one element of the array of a direct FROM unnest(<parameter>) of an
// INSERT or an EMIT, has the position of the row in rowIndex, counted from
// 0; a VALUES of one row, and an INSERT ... SELECT with WHERE, have none.
func TestErrorsNameTheObjectAndTheInputRow(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE SCHEMA app"),
				sqlStep("CREATE TABLE app.parents (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE app.items (id INT64, name STRING, qty INT64, parent Nullable(INT64), PRIMARY KEY (id), CHECK (qty > 0), LINK parent_link (parent) TO app.parents ENFORCED, INDEX (parent))"),
				sqlStep("CREATE STREAM app.ev (type STRING, payload Nullable(BYTES))"),
			)
			cl.batch(t, sqlStep("INSERT INTO app.parents (id) VALUES (1)"))
			table := map[string]string{"objectType": "TABLE", "objectName": "app.items"}
			with := func(reason string, code connect.Code, kv ...string) failure {
				m := maps.Clone(table)
				for i := 0; i < len(kv); i += 2 {
					m[kv[i]] = kv[i+1]
				}
				return failure{code: code, reason: reason, metadata: m}
			}
			notNull := with("NOT_NULL_VIOLATION", connect.CodeFailedPrecondition, "column", "name")
			check := with("CHECK_VIOLATION", connect.CodeFailedPrecondition, "constraint", "_qty_check")
			unique := with("UNIQUE_VIOLATION", connect.CodeAlreadyExists, "constraint", "_pkey")
			reference := with("REFERENCE_VIOLATION", connect.CodeFailedPrecondition, "link", "parent_link")
			rows := func(vs ...*osmiav1.Value) []*osmiav1.Value { return []*osmiav1.Value{arrayValue(vs...)} }
			item := func(id int64, name string, qty int64) *osmiav1.Value {
				return structValue(int64Value(id), stringValue(name), int64Value(qty))
			}
			const unnest = "INSERT INTO app.items (id, name, qty) SELECT u.id, u.name, u.qty FROM unnest($p1) AS u(id INT64, name STRING, qty INT64)"
			for _, tc := range []struct {
				sql    string
				params []*osmiav1.Value
				want   failure
			}{
				{"INSERT INTO app.items (id, name, qty) VALUES (1, NULL, 1)", nil, notNull},
				{"INSERT INTO app.items (id, name, qty) VALUES (1, 'a', 1), (2, NULL, 1)", nil, atRow(notNull, 1)},
				{"INSERT INTO app.items (id, name, qty) VALUES (1, 'a', 1), (2, 'b', 0), (3, 'c', 1)", nil, atRow(check, 1)},
				{"INSERT INTO app.items (id, name, qty) VALUES (1, 'a', 1), (2, 'b', 1), (1, 'c', 1)", nil, atRow(unique, 2)},
				{"INSERT INTO app.items (id, name, qty, parent) VALUES (1, 'a', 1, 1), (2, 'b', 1, 9), (3, 'c', 1, 1)", nil, atRow(reference, 1)},
				{unnest, rows(item(1, "a", 1), item(2, "b", 1), item(3, "c", 0)), atRow(check, 2)},
				{unnest, rows(item(1, "a", 1), item(1, "b", 1)), atRow(unique, 1)},
				{unnest + " WHERE u.id > 0", rows(item(1, "a", 1), item(2, "b", 0)), check},
				{unnest + " ON CONFLICT (id) DO NOTHING", rows(item(1, "a", 1), item(2, "b", 1), item(3, "c", 0)), atRow(check, 2)},
				{"INSERT INTO app.items (id, name, qty) VALUES (1, 'a', 1), (2, 'b', 0) ON CONFLICT (id) DO NOTHING", nil, atRow(check, 1)},
				{unnest, rows(item(1, "a", 1), structValue(int64Value(2), int64Value(2), int64Value(1))), atRow(failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "77"}}, 1)},
				{"SELECT non_null(CAST(NULL AS Nullable(INT64))) AS v", nil, failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{}}},
				{"SELECT nope FROM app.items", nil, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "COLUMN", "objectName": "app.items.nope"}}},
				{"WITH w AS (SELECT id FROM app.items) SELECT w.nope FROM w", nil, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "COLUMN", "sqlOffset": "46"}}},
				{"WITH w AS (SELECT id FROM app.items) SELECT nope FROM w", nil, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "COLUMN", "sqlOffset": "44"}}},
				{"SELECT missing.* FROM app.items", nil, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.missing"}}},
				{"EMIT INTO app.ev (type, payload) VALUES (u.t, X'') FROM unnest($p1) AS u(t Nullable(STRING), n INT64)", rows(structValue(stringValue("a"), int64Value(1)), structValue(nullValue(), int64Value(2))), failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"objectType": "STREAM", "objectName": "app.ev", "column": "type", "rowIndex": "1"}}},
			} {
				cl.fails(t, tc.want, sqlStep(tc.sql, tc.params...))
			}
			cl.execDDLFails(t, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "INDEX", "objectName": "app.items.name"}},
				sqlStep("ALTER TABLE app.items DROP INDEX (name)"))
			cl.execDDLFails(t, failure{code: connect.CodeFailedPrecondition, reason: "DEPENDENTS_EXIST", metadata: map[string]string{"objectType": "LINK", "objectName": "app.items.parent_link"}},
				sqlStep("ALTER TABLE app.items DROP COLUMN parent"))
		},
	})
}
