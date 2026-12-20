package conformance

import (
	"fmt"
	"maps"
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	dto "github.com/prometheus/client_model/go"

	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// maxInProgress is the limit of the transactions and the queries in
// progress, for the whole instance.
const maxInProgress = 1000

// faultBatchHoldAll is the disk fault that holds every batch between its
// reads and the check of its conflicts.
const faultBatchHoldAll = "batch_hold_all"

// inProgress returns the value of osmia_queries_active of the kind kind in
// families, and false when it has no such series.
func inProgress(families map[string]*dto.MetricFamily, kind string) (float64, bool) {
	for _, m := range families["osmia_queries_active"].GetMetric() {
		if endpointsLabels(m)["kind"] == kind {
			return m.GetGauge().GetValue(), true
		}
	}
	return 0, false
}

// The test holds maxInProgress batches at the hold point, so that the
// server has the limit of the transactions in progress. Each one writes a
// row. The next ExecuteTx and the next Query fail with SERVER_BUSY and
// limit=transactions_in_progress, and the metric shows the batches in
// progress. After the release, the held batches commit, and the refused
// batch wrote nothing.
func TestTheTransactionsInProgressHaveALimit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			// The held batches go through gRPC, whose connections carry many
			// calls at the same time. They are batches in each send mode,
			// because the hold point is on the path of a batch.
			held := newClient(t, s, entryGRPC)
			control(`{"op":"fault","kind":"disk","name":"` + faultBatchHoldAll + `","on":true}`)
			res := make([]*osmiav1.ExecuteTxResponse, maxInProgress)
			errs := make([]error, maxInProgress)
			calls := testworkers.Start(maxInProgress, func(i int) error {
				res[i], errs[i] = held.rawTx(t.Context(), sqlBatch(fmt.Sprintf("INSERT INTO t (id) VALUES (%d)", i)))
				return nil
			})
			control(`{"op":"stalled","kind":"disk","name":"` + faultBatchHoldAll + `","count":` + strconv.Itoa(maxInProgress) + `}`)
			if n, ok := inProgress(endpointsScrape(t, s), "BATCH_TX"); n != maxInProgress {
				t.Errorf("osmia_queries_active{kind=\"BATCH_TX\"} = %v (present %t) with %d batches held, want %d", n, ok, maxInProgress, maxInProgress)
			}

			// A batch or a query that the server does not refuse must not
			// wait at the hold point, or the test would wait for ever. A
			// Query does not wait there. The refused batch has a condition
			// that fails when it runs, before the hold point.
			busy := map[string]string{"limit": "transactions_in_progress"}
			if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM t"}); got.code != connect.CodeResourceExhausted || got.reason != "SERVER_BUSY" || !maps.Equal(got.metadata, busy) {
				t.Errorf("Query with %d batches in progress = %v, want RESOURCE_EXHAUSTED with SERVER_BUSY and limit=transactions_in_progress", maxInProgress, got)
			}
			refused := &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO t (id) VALUES (-1)", Assert: changedEq(2)}}}
			if got := cl.executeTx(t, refused); got.code != connect.CodeResourceExhausted || got.reason != "SERVER_BUSY" || !maps.Equal(got.metadata, busy) {
				t.Errorf("ExecuteTx with %d batches in progress = %v, want RESOURCE_EXHAUSTED with SERVER_BUSY and limit=transactions_in_progress", maxInProgress, got)
			}

			control(`{"op":"fault","kind":"disk","name":"` + faultBatchHoldAll + `","on":false}`)
			if err := calls.Wait(); err != nil {
				t.Fatalf("the calls of the held batches: %v", err)
			}
			for i := range maxInProgress {
				if got := outcomeOf(t, "ExecuteTx", res[i], errs[i]); got.code != 0 {
					t.Fatalf("held batch %d = %v, want its results", i, got)
				}
			}
			if got, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM t WHERE id < 0"}); got.code != 0 || len(rows.GetRows()) != 0 {
				t.Errorf("the query of the row of the refused batch = %v with %d rows, want no row", got, len(rows.GetRows()))
			}
			if got := cl.executeTx(t, sqlBatch("INSERT INTO t (id) VALUES (1000)")); got.code != 0 {
				t.Fatalf("a batch after the release = %v, want its results", got)
			}
			if n, _ := inProgress(endpointsScrape(t, s), "BATCH_TX"); n != 0 {
				t.Errorf("osmia_queries_active{kind=\"BATCH_TX\"} = %v after every batch ended, want 0", n)
			}
		},
	})
}
