package conformance

import (
	"errors"
	"io"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func watchOutcome(t *testing.T, cl *client, req *osmiav1.WatchRequest) outcome {
	t.Helper()
	st, err := cl.db.Watch(t.Context(), req)
	if err != nil {
		return record(t, "Watch", (*osmiav1.WatchResponse)(nil), err)
	}
	var last *osmiav1.WatchResponse
	var rerr error
	for {
		msg, err := st.Receive()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				rerr = err
			}
			break
		}
		last = msg
	}
	return record(t, "Watch", last, errors.Join(rerr, st.Close()))
}

// A request of a feature that the server does not build fails with
// UNIMPLEMENTED. The error has no reason, so it has no google.rpc.ErrorInfo,
// and /metrics counts it with the gRPC code and an empty reason.
func TestRPCThatTheServerDoesNotBuildFailsWithUnimplemented(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("creates table t via ExecuteCatalogTx and calls Control, StartJob, and ControlJob"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			startJob, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: "START JOB CROSS TENANT DELETE FROM t"})
			jobStarted := record(t, "StartJob", startJob, err)
			controlJob, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB 'j'"})
			jobControlled := record(t, "ControlJob", controlJob, err)
			for _, got := range []outcome{
				cl.control(t, &osmiav1.ControlRequest{Sql: "ALTER CLUSTER"}),
				jobStarted,
				jobControlled,
				watchOutcome(t, cl, &osmiav1.WatchRequest{Sql: "SELECT id FROM t"}),
			} {
				if got.code != connect.CodeUnimplemented || got.reason != "" || len(got.metadata) != 0 {
					t.Errorf("%s = %+v, want UNIMPLEMENTED without google.rpc.ErrorInfo", got.method, got)
				}
				if n := rpcCount(t, s, got.method, "UNIMPLEMENTED", ""); n != 1 {
					t.Errorf("osmia_rpc_requests_total counts %v requests of %s with UNIMPLEMENTED and no reason, want 1", n, got.method)
				}
			}
		},
	})
}

// A request that sets a field whose feature the server does not build fails
// with UNIMPLEMENTED, and commits nothing: the field is not ignored.
func TestAFieldThatTheServerDoesNotBuildFailsWithUnimplemented(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
		check := func(what string, got outcome) {
			t.Helper()
			if got.code != connect.CodeUnimplemented || got.reason != "" {
				t.Errorf("%s = %v, want UNIMPLEMENTED with no reason", what, got)
			}
		}

		job, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: "START JOB DELETE FROM t", DryRun: true})
		check("StartJobRequest.dry_run", record(t, "StartJob", job, err))
		got, _ := cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{Tag: "t"}))
		check("BeginTx.tag", got)
		got, _ = cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{MinWatermark: "wm"}))
		check("BeginTx.min_watermark", got)
		qGot, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM t", MinWatermark: "wm"})
		check("QueryRequest.min_watermark", qGot)
		txRes, txErr := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep("SELECT id FROM t")}, MinWatermark: "wm"})
		check("ExecuteTxRequest.min_watermark", record(t, "ExecuteTx", txRes, txErr))

		wantIDs(t, "after the requests that failed", cl)
		cl.execDDL(t, sqlStep("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
	}))
}
