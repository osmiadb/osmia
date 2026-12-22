package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"

	"github.com/osmiadb/osmia/internal/cli"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
)

// The run of osmia dlq redrive in a life without load of a run on a server,
// after the reads of the life (serverLife.dlqCLI). The harness runs the
// command in the process, against a front server of the harness: the front
// server passes the Query of the summary of the command to the server, and
// sends each chunk of the command, the ExecuteTx of one REDRIVE, as a batch
// of the history with its marker, whose result it gives back without the
// result of the marker. So the checks of the history check each chunk, as
// they check the REDRIVEs of the load.
//
// The command REDRIVEs the DLQ of c_fan with REDRIVE FROM dead_letters(), in
// one chunk for each tenant with events in the DLQ. It reads the summary with
// Queries of system.consumers and system.streams, which say that c_fan is of
// a Stream with TENANT KEY and name its column, and one CROSS TENANT Query of
// dead_letters(), whose rows name the tenants with events in the DLQ. When
// the summary of the first run, which the front server passes, has two
// tenants or more, the first run gets an interrupt, through its hook of the
// interrupts (cli.IO.NotifyInterrupt), in the handler of its first chunk,
// after the chunk committed. The handler still
// gives the result of the chunk. The interrupt comes before the command gets
// that result, so the command sends no other chunk: the front server sends
// each chunk that still reaches it to the server, and the harness reports
// it. The run ends with the exit code 1. A second run of the command then
// REDRIVEs the rest, and ends with the exit code 0.

// dlqCLIWorker is the worker of the history of the chunks of the command,
// and dlqCLIMarkers the marker of its first batch, above the markers of the
// workers of the Consumers. dlqCLIMarkerSpan is the span of the markers of
// one life.
const (
	dlqCLIWorker     = 1 << 20
	dlqCLIMarkers    = consumerMarkers + 16*consumerMarkerSpan
	dlqCLIMarkerSpan = 1 << 16
)

// dlqFront is the front server of a run of osmia dlq redrive.
type dlqFront struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	ctx    context.Context
	client *serverClient
	rec    *recorder
	life   int
	mu     sync.Mutex
	// markers is the marker of the last chunk, tenants the tenant IDs of the
	// summary of the run, chunks the number of the chunks that reached the
	// front server, first the count of the first chunk, late the number of
	// the chunks that reached it after the interrupt, and err the failure of
	// the harness while it passed the summary or sent a chunk.
	markers int64
	tenants map[string]bool
	chunks  int
	first   uint64
	late    int
	err     error
	// interrupt, when it is not nil, interrupts the command after its first
	// chunk, when the summary has two tenants or more, and interrupted says
	// that it did.
	interrupt   context.CancelFunc
	interrupted bool
}

// Query passes the Query req of the command to the server, and records the
// tenants of its summary: the tenant ID of each row of the CROSS TENANT
// Query of the summary, whose first column is the tenant ID. The Queries of
// the system views, which read the scope of the target, add none.
func (f *dlqFront) Query(ctx context.Context, req *osmiav1.QueryRequest, out osmiav1connect.DatabaseServiceQueryServerStream) error {
	in, err := f.client.db.Query(ctx, req)
	if err != nil {
		return err
	}
	p, perr := syntax.Parse(req.GetSql())
	q, isQ := (*syntax.Query)(nil), false
	if perr == nil {
		q, isQ = p.Statement.(*syntax.Query)
	}
	summary := isQ && q.CrossTenant
	for {
		res, err := in.Receive()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if summary {
			f.mu.Lock()
			for _, row := range res.GetRows() {
				if v := row.GetValues(); len(v) > 0 {
					f.tenants[v[0].GetStringValue()] = true
				}
			}
			f.mu.Unlock()
		}
		if err := out.Send(res); err != nil {
			return err
		}
	}
}

// dlqTenantRef returns the tenant ref (TenantLayout.Ref) of the tenant k of a
// request of the command, which names its tenant type with its namespace,
// or "" for no tenant.
func dlqTenantRef(k *osmiav1.TenantKey) string {
	if k == nil {
		return ""
	}
	name := strings.TrimPrefix(k.GetType(), "public.")
	if name == sqlmodel.TenantTypeName {
		return k.GetId()
	}
	return name + sqlmodel.TenantRefSep + k.GetId()
}

// ExecuteTx sends the chunk req of the command to the server as a batch of
// the history, with its marker, and counts it when it came after the
// interrupt. It interrupts the command after its first chunk committed,
// before the command gets the result.
func (f *dlqFront) ExecuteTx(_ context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.chunks++
	if f.interrupted {
		f.late++
	}
	steps := make([]history.Step, 0, len(req.GetSteps())+1)
	for _, st := range req.GetSteps() {
		// A Step names its parameters $p1, $p2, and so on, by the order of
		// its values: the parameters of the command take these names in
		// the order of their own names.
		sql := st.GetSql()
		var params []history.Value
		for _, name := range slices.Sorted(maps.Keys(st.GetParams())) {
			v, err := sqlmodel.ValueOfProto(st.GetParams()[name])
			if err != nil {
				f.err = errors.Join(f.err, err)
				return nil, connect.NewError(connect.CodeInternal, err.Error())
			}
			sql = regexp.MustCompile(`\$`+regexp.QuoteMeta(name)+`\b`).ReplaceAllLiteralString(sql, workload.Mark(len(params)))
			params = append(params, v)
		}
		steps = append(steps, history.Step{SQL: sql, Params: params})
	}
	f.markers++
	tn := dlqTenantRef(req.GetTenant())
	op := workload.ExecuteTxOp(tn, append(steps, workload.MarkerStepIn(tn, f.markers))...)
	o, _, res, err := f.client.sendOp(f.ctx, f.life, dlqCLIWorker, op, "", f.rec)
	if err != nil {
		f.err = errors.Join(f.err, err)
		return nil, connect.NewError(connect.CodeInternal, err.Error())
	}
	if o != history.OK || res == nil || len(res.Results) != len(op.Steps()) {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Sprintf("the chunk ended with the outcome %s", o))
	}
	if f.chunks == 1 {
		f.first = res.Results[0].ChangedCount
		if f.interrupt != nil && len(f.tenants) > 1 {
			f.interrupt()
			f.interrupted = true
		}
	}
	out := &osmiav1.ExecuteTxResponse{}
	for _, r := range res.Results[:len(steps)] {
		out.Results = append(out.Results, &osmiav1.StepResult{MatchedCount: r.MatchedCount, ChangedCount: r.ChangedCount})
	}
	return out, nil
}

// requireFrontAuth rejects requests to a CLI front server when expected is
// non-empty and the Authorization header does not match it, without including
// the token value in the response.
func requireFrontAuth(expected string, next http.Handler) http.Handler {
	if expected == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != expected {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"code":"unauthenticated","message":"missing or invalid Authorization header"}`)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// runDLQCLI runs osmia dlq redrive of c_fan twice against the server at
// addr in the life life, through a front server that records its chunks in
// rec. It returns whether the first run got its interrupt after a chunk that
// REDRIVEd events committed, sent no chunk after it, and ended with the exit
// code 1, and the second run ended with the exit code 0. It returns the
// violations of the chunks after the interrupt and of the exit codes, and an
// error when the harness failed.
func runDLQCLI(ctx context.Context, addr string, auth authIdentity, rec *recorder, life int) (interrupted bool, vs []history.Violation, err error) {
	client, err := newServerClient(addr, history.EntryGRPC, auth)
	if err != nil {
		return false, nil, err
	}
	defer client.close()
	front := &dlqFront{ctx: ctx, client: client, rec: rec, life: life, markers: dlqCLIMarkers + int64(life)*dlqCLIMarkerSpan, tenants: map[string]bool{}}
	rpc := connect.NewServer()
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, front)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, rpc)
	srv := httptest.NewUnstartedServer(requireFrontAuth(auth.header(), mux))
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	srv.Config.Protocols = &protocols
	srv.Start()
	defer srv.Close()
	args := []string{"dlq", "redrive", workload.CwFanName, "--addr", srv.Listener.Addr().String(), "--yes", "--format", "json"}
	if tok, ok := auth.bearerRaw(); ok {
		args = append(args, "--token", tok)
	}
	run := func(notify func(context.Context) (context.Context, context.CancelFunc)) (clidefs.ExitCode, string) {
		var stdout, stderr bytes.Buffer
		code := cli.Run(ctx, args, cli.IO{
			Stdin: strings.NewReader(""), Stdout: &stdout, Stderr: &stderr,
			LookupEnv: func(string) (string, bool) { return "", false }, ReadFile: os.ReadFile, NotifyInterrupt: notify,
		})
		return code, strings.TrimSpace(stderr.String())
	}
	first, firstErr := run(func(parent context.Context) (context.Context, context.CancelFunc) {
		c, cancel := context.WithCancel(parent)
		front.mu.Lock()
		front.interrupt = cancel
		front.mu.Unlock()
		return c, cancel
	})
	front.mu.Lock()
	cut, late, committed, ferr := front.interrupted, front.late, front.first, front.err
	front.interrupt, front.interrupted, front.tenants, front.chunks, front.late = nil, false, map[string]bool{}, 0, 0
	front.mu.Unlock()
	if ferr != nil {
		return false, nil, ferr
	}
	add := func(format string, args ...any) {
		vs = append(vs, history.Violation{Check: history.CheckNameHistory, Invariant: "TX-3", Message: fmt.Sprintf(format, args...)})
	}
	if late > 0 {
		add("osmia dlq redrive got an interrupt after its first chunk committed, and sent %d chunks after it", late)
	}
	switch {
	case cut && first != clidefs.ExitCode1:
		add("osmia dlq redrive got an interrupt after its first chunk, and exited with the code %d, want 1 (stderr: %q)", first.Code(), firstErr)
	case !cut && first != clidefs.ExitCode0:
		add("osmia dlq redrive with no interrupt exited with the code %d, want 0 (stderr: %q)", first.Code(), firstErr)
	}
	if !cut {
		return false, vs, nil
	}
	second, secondErr := run(nil)
	front.mu.Lock()
	ferr = front.err
	front.mu.Unlock()
	if ferr != nil {
		return false, nil, ferr
	}
	if second != clidefs.ExitCode0 {
		add("osmia dlq redrive after a run that an interrupt stopped exited with the code %d, want 0 (stderr: %q)", second.Code(), secondErr)
	}
	return len(vs) == 0 && committed > 0, vs, nil
}
