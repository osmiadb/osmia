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
				cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER c"}),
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
		insert := []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (1)")}
		check := func(what string, got outcome) {
			t.Helper()
			if got.code != connect.CodeUnimplemented || got.reason != "" {
				t.Errorf("%s = %v, want UNIMPLEMENTED with no reason", what, got)
			}
		}

		check("ExecuteTxRequest.read_only", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: insert, ReadOnly: true}))
		check("ExecuteTxRequest.dry_run", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: insert, DryRun: true}))
		res, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("CREATE TABLE u (id INT64, PRIMARY KEY (id))")}, DryRun: true})
		check("ExecuteCatalogTxRequest.dry_run", record(t, "ExecuteCatalogTx", res, err))
		job, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: "START JOB DELETE FROM t", DryRun: true})
		check("StartJobRequest.dry_run", record(t, "StartJob", job, err))
		got, _ := cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{ReadOnly: true}))
		check("BeginTx.read_only", got)
		got, _ = cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{IdempotencyKey: "k", IdempotencyFingerprint: []byte("f")}))
		check("BeginTx.idempotency_fingerprint", got)
		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (2)"))
		got, _ = tx.call(t, "CommitTx", &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{Steps: insert}}})
		check("CommitTx.steps", got)

		wantIDs(t, "after the requests that failed", cl)
		cl.execDDL(t, sqlStep("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
	}))
}
