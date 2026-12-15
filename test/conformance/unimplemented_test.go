package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// A request of a feature that the server does not build fails with
// UNIMPLEMENTED. The error has no reason, so it has no google.rpc.ErrorInfo,
// and /metrics counts it with the gRPC code and an empty reason.
func TestRPCThatTheServerDoesNotBuildFailsWithUnimplemented(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls Control, StartJob, and ControlJob only"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			startJob, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: "START JOB CROSS TENANT DELETE FROM t"})
			jobStarted := record(t, "StartJob", startJob, err)
			controlJob, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB 'j'"})
			jobControlled := record(t, "ControlJob", controlJob, err)
			for _, got := range []outcome{
				cl.control(t, &osmiav1.ControlRequest{Sql: "ALTER CLUSTER"}),
				jobStarted,
				jobControlled,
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

		const token = "osmia_fence_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
		check("ExecuteTxRequest.fence_token", cl.executeTx(t, &osmiav1.ExecuteTxRequest{
			Steps:      []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (1)")},
			FenceToken: token,
		}))
		got, _ = cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM t", FenceToken: token})
		check("QueryRequest.fence_token", got)
		got, _ = cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{FenceToken: token}))
		check("BeginTx.fence_token", got)
		job, err = cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: "START JOB DELETE FROM missing", FenceToken: token})
		check("StartJobRequest.fence_token", record(t, "StartJob", job, err))
		control, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "SELECT id FROM t", FenceToken: token})
		check("ControlJobRequest.fence_token", record(t, "ControlJob", control, err))

		wantIDs(t, "after the requests that failed", cl)
		cl.execDDL(t, sqlStep("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
	}))
}
