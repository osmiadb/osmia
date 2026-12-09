package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"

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
// The command REDRIVEs the DLQ of c_fan, in one chunk for each tenant with
// events in the DLQ. The first run gets an interrupt, through its hook of
// the interrupts (cli.IO.NotifyInterrupt), when its second chunk reaches
// the front server, after the first chunk committed: the front server does
// not send that chunk. The run ends with the exit code 1. A second run of the
// command then REDRIVEs the rest, and ends with the exit code 0.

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
	// markers is the marker of the last chunk, chunks the number of the
	// chunks that reached the front server, first the count of the first
	// chunk, and err the failure of the harness while it sent a chunk.
	markers int64
	chunks  int
	first   uint64
	err     error
	// interrupt, when it is not nil, interrupts the command at its second
	// chunk.
	interrupt context.CancelFunc
}

// Query passes the Query req of the command to the server.
func (f *dlqFront) Query(ctx context.Context, req *osmiav1.QueryRequest, out osmiav1connect.DatabaseServiceQueryServerStream) error {
	in, err := f.client.db.Query(ctx, req)
	if err != nil {
		return err
	}
	for {
		res, err := in.Receive()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := out.Send(res); err != nil {
			return err
		}
	}
}

// ExecuteTx sends the chunk req of the command to the server as a batch of
// the history, with its marker, or interrupts the command at its second
// chunk.
func (f *dlqFront) ExecuteTx(_ context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.chunks++
	if f.interrupt != nil && f.chunks == 2 {
		f.interrupt()
		return nil, connect.NewError(connect.CodeCanceled, "the harness interrupted osmia dlq before its second chunk")
	}
	steps := make([]Step, 0, len(req.GetStatements())+1)
	for _, st := range req.GetStatements() {
		var params []Value
		for _, p := range st.GetParams() {
			v, err := valueOfProto(p)
			if err != nil {
				f.err = errors.Join(f.err, err)
				return nil, connect.NewError(connect.CodeInternal, err.Error())
			}
			params = append(params, v)
		}
		steps = append(steps, Step{SQL: st.GetSql(), Params: params})
	}
	f.markers++
	op := txOp{method: MethodExecuteTx, tenant: req.GetTenant(), steps: append(steps, markerStepIn(req.GetTenant(), f.markers))}
	o, _, res, err := f.client.sendOp(f.ctx, f.life, dlqCLIWorker, op, f.rec)
	if err != nil {
		f.err = errors.Join(f.err, err)
		return nil, connect.NewError(connect.CodeInternal, err.Error())
	}
	if o != OK || res == nil || len(res.Results) != len(op.steps) {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Sprintf("the chunk ended with the outcome %s", o))
	}
	if f.chunks == 1 {
		f.first = res.Results[0].Count
	}
	out := &osmiav1.ExecuteTxResponse{}
	for _, r := range res.Results[:len(steps)] {
		out.Results = append(out.Results, &osmiav1.StepResult{Count: r.Count})
	}
	return out, nil
}

// runDLQCLI runs osmia dlq redrive of c_fan twice against the server at
// addr in the life life, through a front server that records its chunks in
// rec. It returns whether the first run got its interrupt after a chunk that
// REDRIVEd events committed, and the second run ended with the exit code 0,
// and the violations of the exit codes. It returns an error when the
// harness failed.
func runDLQCLI(ctx context.Context, addr string, rec *recorder, life int) (interrupted bool, vs []Violation, err error) {
	client, err := newServerClient(addr, EntryGRPC)
	if err != nil {
		return false, nil, err
	}
	defer client.close()
	front := &dlqFront{ctx: ctx, client: client, rec: rec, life: life, markers: dlqCLIMarkers + int64(life)*dlqCLIMarkerSpan}
	rpc := connect.NewServer()
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, front)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, rpc)
	srv := httptest.NewUnstartedServer(mux)
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	srv.Config.Protocols = &protocols
	srv.Start()
	defer srv.Close()
	args := []string{"dlq", "redrive", cwFanName, "--addr", srv.Listener.Addr().String(), "--yes", "--format", "json"}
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
	cut, committed, ferr := front.chunks >= 2, front.first, front.err
	front.interrupt, front.chunks = nil, 0
	front.mu.Unlock()
	if ferr != nil {
		return false, nil, ferr
	}
	add := func(format string, args ...any) {
		vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-3", Message: fmt.Sprintf(format, args...)})
	}
	switch {
	case cut && first != clidefs.ExitCode1:
		add("osmia dlq redrive got an interrupt after its first chunk, and exited with the code %d, want 1 (stderr: %q)", first.Code(), firstErr)
	case !cut && first != clidefs.ExitCode0:
		add("osmia dlq redrive with at most one chunk exited with the code %d, want 0 (stderr: %q)", first.Code(), firstErr)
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
