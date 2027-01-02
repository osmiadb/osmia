package conformance

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// clientReadMaxBytes is the limit of the size of a response message that a
// client reads. A response of ExecuteTx has up to 64 MiB in Protobuf, and its
// JSON takes more bytes.
const clientReadMaxBytes = 256 << 20

// client is a client of one entry point of a server.
type client struct {
	db   osmiav1connect.DatabaseServiceClient
	test osmiav1connect.TestServiceClient
	srv  *osmiaServer
	// mode is how the client sends a transaction. It is empty in a
	// scenario that sends no transaction.
	mode sendMode
	// leases holds the lease of each receipt that a stream of Consume of
	// the client received, by the receipt.
	leases sync.Map
}

// newClient returns a client that sends requests to s through the entry
// point e. gRPC uses HTTP/2 without TLS. HTTP/JSON uses the Connect protocol
// with JSON over HTTP/1.1. The client reads a response message of up to
// clientReadMaxBytes. It sends a transaction in the send mode of the
// combination that t runs, or as a batch when t runs no scenario.
func newClient(t *testing.T, s *osmiaServer, e entryPoint) *client {
	t.Helper()
	return newClientWith(t, s, e, func(*http.Transport) {})
}

// newClientWith returns a client as newClient does, after configure changed
// the transport of the client.
func newClientWith(t *testing.T, s *osmiaServer, e entryPoint, configure func(*http.Transport)) *client {
	t.Helper()
	var protocols http.Protocols
	opts := []connecthttp.Option{connecthttp.WithReadMaxBytes(clientReadMaxBytes)}
	switch e {
	case entryGRPC:
		protocols.SetUnencryptedHTTP2(true)
		opts = append(opts, connecthttp.WithGRPC())
	case entryHTTPJSON:
		protocols.SetHTTP1(true)
		opts = append(opts, connecthttp.WithProtoJSON())
	default:
		t.Fatalf("no client for the entry point %q", e)
	}
	tr := &http.Transport{Protocols: &protocols}
	configure(tr)
	t.Cleanup(tr.CloseIdleConnections)
	cc := newConnectClientWith(t, connecthttp.NewTransport(&http.Client{Transport: tr}, s.baseURL(), opts...), auditInterceptor(t, e, true))
	return &client{db: osmiav1connect.NewDatabaseServiceClient(cc), test: osmiav1connect.NewTestServiceClient(cc), srv: s, mode: modeOf(t)}
}

// clientModes holds the send mode of each running combination of a
// scenario, by the name of its test.
var clientModes = &byTest[sendMode]{values: map[string]sendMode{}}

// modeOf returns the send mode of the combination that t, or the test that
// t is a subtest of, runs. It returns the batch mode when t runs no
// combination.
func modeOf(t *testing.T) sendMode {
	if m, ok := clientModes.nearest(t); ok {
		return m
	}
	return sendBatch
}

// byTest holds a value for each running test that has one, by the name of
// the test. A value goes away when its test ends.
type byTest[V any] struct {
	mu     sync.Mutex
	values map[string]V
}

// set gives t the value v until t ends.
func (b *byTest[V]) set(t *testing.T, v V) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.values[t.Name()] = v
	t.Cleanup(func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		delete(b.values, t.Name())
	})
}

// nearest returns the value of t, or of the nearest test that t is a
// subtest of and that has a value. It reports false when no such test has
// one.
func (b *byTest[V]) nearest(t *testing.T) (V, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for name := t.Name(); ; {
		if v, ok := b.values[name]; ok {
			return v, true
		}
		i := strings.LastIndex(name, "/")
		if i < 0 {
			var none V
			return none, false
		}
		name = name[:i]
	}
}

// outcome is the result of one call, in a form that does not depend on the
// entry point. Two entry points that behave the same give equal outcomes.
type outcome struct {
	// method is the name of the RPC.
	method string
	// response is the response in the canonical form: compact Protobuf JSON.
	// It is "" when the call failed.
	response string
	// code is the code of the error, or 0 when the call succeeded.
	code connect.Code
	// message is the Connect error message, or "" when the call succeeded.
	message string
	// reason and metadata are from the google.rpc.ErrorInfo of the error.
	// They are empty when the error has none.
	reason   string
	metadata map[string]string
}

// record returns the outcome of a call of method that returned res and err.
// When t runs in a combination of a scenario, record also adds the outcome to
// the outcomes of that combination. It fails the test when err is not an
// error of the RPC protocol.
func record(t *testing.T, method string, res proto.Message, err error) outcome {
	t.Helper()
	o := outcomeOf(t, method, res, err)
	outcomes.add(t, o)
	return o
}

// outcomeOf returns the outcome of a call of method that returned res and
// err.
func outcomeOf(t *testing.T, method string, res proto.Message, err error) outcome {
	t.Helper()
	o := outcome{method: method}
	if err == nil {
		norm := normalizeOpaqueTokens(t, method, res)
		b, err := protojson.Marshal(norm)
		if err != nil {
			t.Fatalf("encode the response of %s: %v", method, err)
		}
		v := jsontext.Value(b)
		if err := v.Compact(); err != nil {
			t.Fatalf("compact the response of %s: %v", method, err)
		}
		o.response = string(v)
		return o
	}
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("%s failed outside the RPC protocol: %v", method, err)
	}
	outputCheck.checkError(t, method, ce)
	o.code = ce.Code()
	o.message = ce.Message()
	for _, d := range ce.Details() {
		m, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			t.Fatalf("decode a detail of the error of %s: %v", method, err)
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			o.reason = info.GetReason()
			o.metadata = info.GetMetadata()
		}
	}
	return o
}

func normalizeOpaqueTokens(t *testing.T, method string, res proto.Message) proto.Message {
	t.Helper()
	hasStepPageToken := func(sr *osmiav1.StepResult) bool {
		return sr != nil && (sr.GetNextPageToken() != "" || sr.GetPrevPageToken() != "")
	}
	clearStepPageToken := func(sr *osmiav1.StepResult) {
		if sr.GetNextPageToken() != "" {
			sr.NextPageToken = "<page_token>"
		}
		if sr.GetPrevPageToken() != "" {
			sr.PrevPageToken = "<page_token>"
		}
	}
	switch r := res.(type) {
	case *osmiav1.ExecuteTxResponse:
		anyPage := false
		for _, sr := range r.GetResults() {
			if hasStepPageToken(sr) {
				anyPage = true
				break
			}
		}
		if r.GetWatermark() == "" && r.GetStamp() == "" && !anyPage {
			return res
		}
		c := proto.CloneOf(r)
		if c.GetWatermark() != "" {
			checkOpaqueWatermark(t, method, c.GetWatermark())
			c.Watermark = "<watermark>"
		}
		if c.GetStamp() != "" {
			checkOpaqueStamp(t, method, c.GetStamp())
			c.Stamp = "<stamp>"
		}
		for _, sr := range c.GetResults() {
			clearStepPageToken(sr)
		}
		return c
	case *osmiav1.QueryResponse:
		if r.GetWatermark() == "" && r.GetStamp() == "" && r.GetNextPageToken() == "" && r.GetPrevPageToken() == "" {
			return res
		}
		c := proto.CloneOf(r)
		if c.GetWatermark() != "" {
			checkOpaqueWatermark(t, method, c.GetWatermark())
			c.Watermark = "<watermark>"
		}
		if c.GetStamp() != "" {
			checkOpaqueStamp(t, method, c.GetStamp())
			c.Stamp = "<stamp>"
		}
		if c.GetNextPageToken() != "" {
			c.NextPageToken = "<page_token>"
		}
		if c.GetPrevPageToken() != "" {
			c.PrevPageToken = "<page_token>"
		}
		return c
	case *osmiav1.WatchResponse:
		if r.GetWatermark() == "" {
			return res
		}
		checkOpaqueWatermark(t, method, r.GetWatermark())
		c := proto.CloneOf(r)
		c.Watermark = "<watermark>"
		return c
	case *osmiav1.TransactionResponse:
		hasWM := r.GetCommitted() != nil && r.GetCommitted().GetWatermark() != ""
		hasStamp := r.GetCommitted() != nil && r.GetCommitted().GetStamp() != ""
		hasPage := hasStepPageToken(r.GetStep())
		if !hasWM && !hasStamp && !hasPage {
			return res
		}
		c := proto.CloneOf(r)
		if hasWM {
			checkOpaqueWatermark(t, method, c.GetCommitted().GetWatermark())
			c.GetCommitted().Watermark = "<watermark>"
		}
		if hasStamp {
			checkOpaqueStamp(t, method, c.GetCommitted().GetStamp())
			c.GetCommitted().Stamp = "<stamp>"
		}
		if hasPage {
			clearStepPageToken(c.GetStep())
		}
		return c
	}
	return res
}

func checkOpaqueStamp(t *testing.T, method, s string) {
	t.Helper()
	if len(s) <= 83 {
		t.Errorf("%s returned stamp of length %d, want > 83", method, len(s))
		return
	}
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			t.Errorf("%s returned stamp with non-printable ASCII byte 0x%02x at position %d", method, s[i], i)
			return
		}
	}
}

func checkOpaqueWatermark(t *testing.T, method, wm string) {
	t.Helper()
	if len(wm) < 106 || len(wm) > 288 {
		t.Errorf("%s returned watermark of length %d, want 106..288", method, len(wm))
		return
	}
	for i := range len(wm) {
		c := wm[i]
		if (c < 'A' || c > 'Z') && (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '_' {
			t.Errorf("%s returned watermark with non-base64url byte at position %d", method, i)
			return
		}
	}
}

// equal reports whether o and p are the same outcome.
func (o outcome) equal(p outcome) bool {
	return o.method == p.method && o.response == p.response && o.code == p.code &&
		o.reason == p.reason && maps.Equal(o.metadata, p.metadata)
}

// String returns the outcome in a form for the messages of the tests.
func (o outcome) String() string {
	if o.code == 0 {
		return fmt.Sprintf("%s: %s", o.method, o.response)
	}
	return fmt.Sprintf("%s: code %s, reason %q, metadata %v", o.method, o.code, o.reason, o.metadata)
}

// outcomes holds the outcomes that the running combinations of scenarios
// record, by the name of the subtest of each combination.
var outcomes = &outcomeRecords{byTest: byTest[*outcomeList]{values: map[string]*outcomeList{}}}

// outcomeRecords holds the outcomes of each running combination.
type outcomeRecords struct {
	byTest byTest[*outcomeList]
}

// outcomeList is the outcomes of one combination, in the order of the calls.
type outcomeList struct {
	mu   sync.Mutex
	list []outcome
}

// collect starts to collect the outcomes that t and its subtests record. It
// returns the list that the outcomes go to. The collection stops when t
// ends.
func (r *outcomeRecords) collect(t *testing.T) *outcomeList {
	t.Helper()
	got := &outcomeList{}
	r.byTest.set(t, got)
	return got
}

// add adds o to the outcomes of the nearest test that collects outcomes: t,
// or the test that t is a subtest of. It does nothing when no such test
// collects outcomes.
func (r *outcomeRecords) add(t *testing.T, o outcome) {
	if got, ok := r.byTest.nearest(t); ok {
		got.mu.Lock()
		defer got.mu.Unlock()
		got.list = append(got.list, o)
	}
}

// comparison compares the outcomes of the combinations of one scenario that
// differ only in the entry point or the send mode. It fails the test of the
// scenario when two such combinations give different outcomes.
type comparison struct {
	mu      sync.Mutex
	results map[combination]comparedResult
}

// comparedResult is what one combination of a scenario recorded.
type comparedResult struct {
	outcomes []outcome
	skipped  bool
}

// compareCombinations returns a comparison for the scenario that t runs.
// It compares the outcomes when t ends, after every subtest of t has ended.
func compareCombinations(t *testing.T) *comparison {
	t.Helper()
	cc := &comparison{results: map[combination]comparedResult{}}
	t.Cleanup(func() { cc.check(t) })
	return cc
}

// track collects the outcomes that t records while it runs the combination
// c. It does nothing when neither the entry point axis nor the send mode
// axis applies to c.
func (cc *comparison) track(t *testing.T, c combination) {
	t.Helper()
	if c.entryPoint == "" && c.sendMode == "" {
		return
	}
	got := outcomes.collect(t)
	t.Cleanup(func() {
		got.mu.Lock()
		defer got.mu.Unlock()
		cc.mu.Lock()
		defer cc.mu.Unlock()
		cc.results[c] = comparedResult{outcomes: slices.Clone(got.list), skipped: t.Skipped()}
	})
}

// check fails t when two combinations that differ only in the entry point
// or the send mode gave different outcomes. It compares each combination
// with the first one, in the order of sendModes and then of entryPoints. It
// does not compare a combination that was skipped.
func (cc *comparison) check(t *testing.T) {
	t.Helper()
	cc.mu.Lock()
	defer cc.mu.Unlock()
	groups := map[combination][]combination{}
	for c, r := range cc.results {
		if r.skipped {
			continue
		}
		key := combination{configuration: c.configuration}
		groups[key] = append(groups[key], c)
	}
	for _, key := range slices.SortedFunc(maps.Keys(groups), byName) {
		g := groups[key]
		slices.SortFunc(g, func(a, b combination) int {
			if d := slices.Index(sendModes, a.sendMode) - slices.Index(sendModes, b.sendMode); d != 0 {
				return d
			}
			return slices.Index(entryPoints, a.entryPoint) - slices.Index(entryPoints, b.entryPoint)
		})
		for _, c := range g[1:] {
			if diff := outcomeDiff(cc.results[g[0]].outcomes, cc.results[c].outcomes); diff != "" {
				t.Errorf("%s and %s give different outcomes: %s", g[0].name(), c.name(), diff)
			}
		}
	}
}

// byName orders combinations by their names.
func byName(a, b combination) int { return strings.Compare(a.name(), b.name()) }

// outcomeDiff describes the first difference between the outcomes a and b.
// It returns "" when they are the same.
func outcomeDiff(a, b []outcome) string {
	for i := range min(len(a), len(b)) {
		if !a[i].equal(b[i]) {
			return fmt.Sprintf("call %d is {%v} and {%v}", i+1, a[i], b[i])
		}
	}
	if len(a) != len(b) {
		return fmt.Sprintf("%d calls and %d calls", len(a), len(b))
	}
	return ""
}

// getServerInfo calls GetServerInfo.
func (c *client) getServerInfo(t *testing.T) outcome {
	t.Helper()
	res, err := c.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
	return record(t, "GetServerInfo", res, err)
}

// executeTx sends req as one transaction in the send mode of c, and returns
// the outcome.
func (c *client) executeTx(t *testing.T, req *osmiav1.ExecuteTxRequest) outcome {
	t.Helper()
	got, _ := c.executeTxResponse(t, req)
	return got
}

// executeTxResponse sends req as one transaction in the send mode of c, and
// returns the outcome and the response. The response is nil when the
// transaction failed.
func (c *client) executeTxResponse(t *testing.T, req *osmiav1.ExecuteTxRequest) (outcome, *osmiav1.ExecuteTxResponse) {
	t.Helper()
	res, err := c.send(t.Context(), req)
	return record(t, "ExecuteTx", res, err), res
}

// query calls Query with req, and reads every part of its result. The
// outcome and the response hold the parts as one QueryResponse: the columns
// of the first part, and the rows of every part, in order. When the call
// fails, the outcome has the error, and the response has the parts before
// the error.
func (c *client) query(t *testing.T, req *osmiav1.QueryRequest) (outcome, *osmiav1.QueryResponse) {
	t.Helper()
	all := &osmiav1.QueryResponse{}
	stream, err := c.db.Query(t.Context(), req)
	if err != nil {
		return record(t, "Query", nil, err), all
	}
	var lastWM, lastStamp string
	for first := true; ; first = false {
		part, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if cerr := stream.Close(); cerr != nil {
				t.Fatalf("close the stream of Query: %v", cerr)
			}
			return record(t, "Query", nil, err), all
		}
		if first {
			all.Columns = part.GetColumns()
		}
		if lastWM != "" {
			t.Errorf("Query emitted watermark on an intermediate frame before the final frame")
		}
		if lastStamp != "" {
			t.Errorf("Query emitted stamp on an intermediate frame before the final frame")
		}
		lastWM = part.GetWatermark()
		lastStamp = part.GetStamp()
		all.Rows = append(all.Rows, part.GetRows()...)
	}
	all.Watermark = lastWM
	all.Stamp = lastStamp
	if err := stream.Close(); err != nil {
		t.Fatalf("close the stream of Query: %v", err)
	}
	return record(t, "Query", all, nil), all
}

// extend calls Extend with req.
func (c *client) extend(t *testing.T, req *osmiav1.ExtendRequest) outcome {
	t.Helper()
	res, err := c.db.Extend(t.Context(), req)
	return record(t, "Extend", res, err)
}

// control calls Control with req.
func (c *client) control(t *testing.T, req *osmiav1.ControlRequest) outcome {
	t.Helper()
	res, err := c.db.Control(t.Context(), req)
	return record(t, "Control", res, err)
}

// tenantKey returns the tenant of a request with the tenant id, or nil for
// an empty id: the request then has no tenant. id is a tenant ID of the
// tenant type tk_string, the tenant type of most tables with a tenant column
// that the tests create, or <type>/<tenant ID>, which ofType gives, for
// another tenant type: no tenant ID has a '/'.
func tenantKey(id string) *osmiav1.TenantKey {
	if typ, tn, ok := strings.Cut(id, "/"); ok {
		return typedTenantKey(typ, tn)
	}
	return typedTenantKey("tk_string", id)
}

// ofType returns the tenant of the tenant ID id of the tenant type typ, in
// the form that tenantKey and the helpers that take a tenant take.
func ofType(typ, id string) string { return typ + "/" + id }

// typedTenantKey returns the tenant of a request with the tenant ID id of the
// tenant type typ, or nil for an empty id.
func typedTenantKey(typ, id string) *osmiav1.TenantKey {
	if id == "" {
		return nil
	}
	return &osmiav1.TenantKey{Type: typ, Id: id}
}
