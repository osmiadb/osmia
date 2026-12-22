package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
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

	"github.com/osmiadb/osmia/internal/cli"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
)

// The run of osmia sql with ON ROW ERROR SKIP in a life without load of a
// run on a server (serverLife.sqlSkipCLI). The harness runs the command in
// the process, against a front server of the harness, as it runs osmia dlq
// redrive (dlqcli.go). The command sends each of its statements as an
// ExecuteTx of one statement: the front server sends it to the server as a
// batch of the history with its marker, and gives back its result without
// the result of the marker: the count and the RowErrors. So the checks of
// the history check each statement, as they check the statements of the
// load.
//
// The statements, with a tenant of the load, insert rows into a table of
// the data, emit events to ev_keep, and put events in the DLQ of c_fan, each
// with ON ROW ERROR SKIP, and each with an input row that it writes and one
// that it skips. The run checks that the command exited with the code 0, and wrote
// on its standard error the RowErrors of each statement that the server
// answered, one JSON line for each, in their order.

// sqlSkipCLIWorker is the worker of the history of the statements of the
// command, and sqlSkipCLIMarkers the marker of its first batch, above the
// markers of the chunks of osmia dlq redrive. sqlSkipCLIMarkerSpan is the
// span of the markers of one life.
const (
	sqlSkipCLIWorker     = dlqCLIWorker + 1
	sqlSkipCLIMarkers    = dlqCLIMarkers + 1<<23
	sqlSkipCLIMarkerSpan = 1 << 8
)

// sqlFront is the front server of a run of osmia sql.
type sqlFront struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	ctx    context.Context
	client *serverClient
	rec    *recorder
	life   int
	mu     sync.Mutex
	// markers is the marker of the last statement, errs the RowErrors of
	// each statement that the server answered, in their order, and err the
	// failure of the harness while it sent a statement.
	markers int64
	errs    [][]history.RowError
	err     error
}

// ExecuteTx sends the statement req of the command to the server as a batch
// of the history, with its marker, and gives back its count and its
// RowErrors.
func (f *sqlFront) ExecuteTx(_ context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	steps := make([]history.Step, 0, len(req.GetSteps())+1)
	for _, st := range req.GetSteps() {
		steps = append(steps, history.Step{SQL: st.GetSql()})
	}
	f.markers++
	tn := dlqTenantRef(req.GetTenant())
	op := workload.ExecuteTxOp(tn, append(steps, workload.MarkerStepIn(tn, f.markers))...)
	o, reason, res, err := f.client.sendOp(f.ctx, f.life, sqlSkipCLIWorker, op, "", f.rec)
	if err != nil {
		f.err = errors.Join(f.err, err)
		return nil, connect.NewError(connect.CodeInternal, err.Error())
	}
	if o != history.OK || res == nil || len(res.Results) != len(op.Steps()) {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Sprintf("the statement ended with the outcome %s and the reason %q", o, reason))
	}
	out := &osmiav1.ExecuteTxResponse{}
	for _, r := range res.Results[:len(steps)] {
		sr := &osmiav1.StepResult{MatchedCount: r.MatchedCount, ChangedCount: r.ChangedCount}
		for _, re := range r.RowErrors {
			sr.RowErrors = append(sr.RowErrors, &osmiav1.RowError{RowIndex: re.RowIndex, Reason: re.Reason, Message: re.Message, Metadata: re.Metadata})
		}
		f.errs = append(f.errs, r.RowErrors)
		out.Results = append(out.Results, sr)
	}
	return out, nil
}

// sqlSkipStatements returns the statements of osmia sql, whose batches have
// the markers after base. Each writes the row of its first input row, and
// skips its second input row: a row of a table of the data, at a key of its
// batch alone, whose n is NULL, and events whose n breaks the CHECK
// constraint of their Stream. Their values are literals, which the serial
// run sends as they are: the table has no AUTO_INCREMENT column.
func sqlSkipStatements(base int64, table string) []string {
	w := func(k int64) string { return *workload.WriterValue(base + k).String }
	key := func(k int64, row int) int64 { return workload.UniqueKeys + (base+k)*workload.RowsPerBatch + int64(row) }
	payload := func(k int64, n int) string {
		return fmt.Sprintf("X'%x'", workload.EventTag(base+k, n)+"cli")
	}
	return []string{
		fmt.Sprintf("INSERT INTO %s %s VALUES (%d, '%s', NULL, %d), (%d, '%s', NULL, NULL) ON ROW ERROR SKIP", table, workload.InsertColumns, key(1, 0), w(1), workload.StartAmount, key(1, 1), w(1)),
		fmt.Sprintf("EMIT INTO ev_keep (type, payload, n) VALUES ('%s', %s, 1), ('%s', %s, -1) ON ROW ERROR SKIP", workload.EventTypes[0], payload(2, 0), workload.EventTypes[0], payload(2, 1)),
		fmt.Sprintf("INSERT INTO dead_letters(%s) (type, payload, n) VALUES ('%s', %s, 1), ('%s', %s, -1) ON ROW ERROR SKIP", workload.CwFanName, workload.CwJobType, payload(3, 0), workload.CwJobType, payload(3, 1)),
	}
}

// cliRowError is a line of the RowErrors that osmia sql writes with the
// format json.
type cliRowError struct {
	RowIndex uint32            `json:"row_index"`
	Reason   string            `json:"reason"`
	Message  string            `json:"message"`
	Metadata map[string]string `json:"metadata"`
}

// runSQLSkipCLI runs osmia sql with the statements of sqlSkipStatements and
// a tenant of plan against the server at addr in the life life, through a
// front server that records its statements in rec. It returns whether the
// command wrote a RowError, the violations of its exit code and of the
// lines of its standard error, and an error when the harness failed.
func runSQLSkipCLI(ctx context.Context, addr string, auth authIdentity, plan workload.TxLoad, rec *recorder, life int) (wrote bool, vs []history.Violation, err error) {
	client, err := newServerClient(addr, history.EntryGRPC, auth)
	if err != nil {
		return false, nil, err
	}
	defer client.close()
	base := sqlSkipCLIMarkers + int64(life)*sqlSkipCLIMarkerSpan
	front := &sqlFront{ctx: ctx, client: client, rec: rec, life: life, markers: base}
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
	args := []string{"sql", "--addr", srv.Listener.Addr().String(), "--format", "json", "--tenant", sqlmodel.TenantTypeName + ":" + plan.Tenants[0], "-c", strings.Join(sqlSkipStatements(base, plan.TenantTables[0]), "; ")}
	if tok, ok := auth.bearerRaw(); ok {
		args = append(args, "--token", tok)
	}
	var stdout, stderr bytes.Buffer
	code := cli.Run(ctx, args, cli.IO{
		Stdin: strings.NewReader(""), Stdout: &stdout, Stderr: &stderr,
		LookupEnv: func(string) (string, bool) { return "", false }, ReadFile: os.ReadFile,
	})
	front.mu.Lock()
	errs, ferr := front.errs, front.err
	front.mu.Unlock()
	if ferr != nil {
		return false, nil, ferr
	}
	add := func(format string, args ...any) {
		vs = append(vs, history.Violation{Check: history.CheckNameHistory, Invariant: "TX-3", Message: fmt.Sprintf(format, args...)})
	}
	if code != clidefs.ExitCode0 {
		add("osmia sql with ON ROW ERROR SKIP exited with the code %d, want 0 (stderr: %q)", code.Code(), strings.TrimSpace(stderr.String()))
		return false, vs, nil
	}
	var want []history.RowError
	for _, es := range errs {
		want = append(want, es...)
	}
	var got []history.RowError
	for line := range strings.Lines(stderr.String()) {
		var re cliRowError
		if err := json.Unmarshal([]byte(line), &re); err != nil {
			add("osmia sql with ON ROW ERROR SKIP wrote a line on its standard error that is no RowError: %q: %v", strings.TrimSpace(line), err)
			return false, vs, nil
		}
		got = append(got, history.RowError(re))
	}
	if !slices.EqualFunc(got, want, func(a, b history.RowError) bool {
		return a.RowIndex == b.RowIndex && a.Reason == b.Reason && a.Message == b.Message && maps.Equal(a.Metadata, b.Metadata)
	}) {
		add("osmia sql with ON ROW ERROR SKIP wrote the RowErrors %+v on its standard error, and the server answered the RowErrors %+v", got, want)
	}
	return len(got) > 0, vs, nil
}
