package conformance

import (
	"context"
	"errors"
	"io"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func watchOutcome(t *testing.T, cl *client, req *osmiav1.WatchRequest) outcome {
	t.Helper()
	return watchOutcomeCtx(t, t.Context(), cl, req)
}

func watchOutcomeCtx(t *testing.T, ctx context.Context, cl *client, req *osmiav1.WatchRequest) outcome {
	t.Helper()
	st, err := cl.db.Watch(ctx, req)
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
		send:   NoTransactions("creates table t via ExecuteCatalogTx and calls Control and StartJob"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE QUEUE uq (id INT64)"))
			startJob, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: "START JOB ALTER TABLE t ADD ON DELETE EMIT INTO uq (id) VALUES (id)"})
			jobStarted := record(t, "StartJob", startJob, err)
			for _, got := range []outcome{
				cl.control(t, &osmiav1.ControlRequest{Sql: "ALTER CLUSTER"}),
				jobStarted,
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

// A request that sets a field or job form whose feature the server does not
// build fails with UNIMPLEMENTED, and commits nothing: the field is not ignored.
func TestAFieldThatTheServerDoesNotBuildFailsWithUnimplemented(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE QUEUE uq (id INT64)"))
		check := func(what string, got outcome) {
			t.Helper()
			if got.code != connect.CodeUnimplemented || got.reason != "" {
				t.Errorf("%s = %v, want UNIMPLEMENTED with no reason", what, got)
			}
		}

		job, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: "START JOB ALTER TABLE t ADD ON DELETE EMIT INTO uq (id) VALUES (id)", DryRun: true})
		check("StartJobRequest (START JOB ALTER TABLE ADD ON DELETE)", record(t, "StartJob", job, err))

		wantIDs(t, "after the requests that failed", cl)
		cl.execDDL(t, sqlStep("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
	}))
}
