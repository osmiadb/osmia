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
