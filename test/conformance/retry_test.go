package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"

	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The tests in this file make a batch conflict in a chosen number of its
// runs. Batch A waits at the hold point of the test-only build in each of
// its runs at the same time as the other batches. While it waits, batch B
// commits a write into the row that A read. Then the pass request lets A go
// on to its commit, which conflicts, and leaves the hold point on, so that
// the next run of A waits there again.

// concurrentRuns is the number of the runs of a batch at the same time as
// the other batches, before the server runs it alone or fails it with
// TX_CONFLICT. The server chooses this number.
const concurrentRuns = 3

// faultShortBatchLimit is the clock fault that makes the limit of the time
// of a short batch pass at once, so that each batch counts as long.
const faultShortBatchLimit = "short_batch_limit"

// sceneBatchSerialized is the scene of a batch that the server runs alone,
// because it conflicted in each of its runs at the same time as the others.
const sceneBatchSerialized = "batch_serialized"

// sceneBatchRetried is the scene of a batch that the server runs again at
// the same time as the other batches, because its run before conflicted.
const sceneBatchRetried = "batch_retried"

// The batches of the tests: A adds 1 to the row of w, and B adds 10.
var (
	addOne = sqlBatch("UPDATE w SET n = n + 1 WHERE id = 1")
	addTen = sqlBatch("UPDATE w SET n = n + 10 WHERE id = 1")
)

// retryServer is a server of the test-only build with the table w of one
// row, and a client of it.
type retryServer struct {
	s   *osmiaServer
	cl  *client
	ask func(req string) map[string]any
}

// startRetryServer starts the server for the combination c, and creates the
// table w with the row (1, 0).
func startRetryServer(t *testing.T, c combination) *retryServer {
	t.Helper()
	s, ask := startAskedIn(t, c.configuration)
	r := &retryServer{s: s, cl: newClient(t, s, c.entryPoint), ask: ask}
	r.cl.execDDL(t, sqlStep("CREATE TABLE w (id INT64, n INT64, PRIMARY KEY (id))"))
	r.cl.batch(t, sqlStep("INSERT INTO w (id, n) VALUES (1, 0)"))
	return r
}

// control sends a request on the control connection.
func (r *retryServer) control(req string) { r.ask(req) }

// counts returns the number of the conflicts of batches that the metrics
// count, the count of the scene of a batch that runs alone, and the count
// of the scene of a batch that runs again at the same time as the others.
func (r *retryServer) counts(t *testing.T) (conflicts, serialized, retried float64) {
	t.Helper()
	return batchTxCounts(t, r.s).conflicts, r.scene(t, sceneBatchSerialized), r.scene(t, sceneBatchRetried)
}

// scene returns the count of the scene name.
func (r *retryServer) scene(t *testing.T, name string) float64 {
	t.Helper()
	n, ok := r.ask(`{"op":"scene","name":"` + name + `"}`)["count"].(float64)
	if !ok {
		t.Fatalf("the scene request for %s got no count", name)
	}
	return n
}

// wantN checks that the row of w has the value n.
func (r *retryServer) wantN(t *testing.T, n int64) {
	t.Helper()
	got, res := r.cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT n FROM w"})
	if got.code != 0 || len(res.GetRows()) != 1 || res.GetRows()[0].GetValues()[0].GetInt64Value() != n {
		t.Errorf("SELECT n FROM w = %v with the rows %v, want the row %d", got, res.GetRows(), n)
	}
}

// conflictEachRun runs batch a with the hold point on. In each of the runs
// of a at the same time as the other batches, it waits until the run waits
// at the hold point, commits batch b, and lets the run go on, so that the
// run conflicts. Then it turns the hold point off, and returns the outcome
// and the response of a.
func (r *retryServer) conflictEachRun(t *testing.T, a, b *osmiav1.ExecuteTxRequest) (outcome, *osmiav1.ExecuteTxResponse) {
	t.Helper()
	return r.conflictEachRunWith(t, a, func(int) *osmiav1.ExecuteTxRequest { return b })
}

// conflictEachRunWith runs batch a as conflictEachRun does, and commits the
// batch b(i) in the run i of a.
func (r *retryServer) conflictEachRunWith(t *testing.T, a *osmiav1.ExecuteTxRequest, b func(i int) *osmiav1.ExecuteTxRequest) (outcome, *osmiav1.ExecuteTxResponse) {
	t.Helper()
	hold := `"kind":"disk","name":"` + faultBatchHold + `"`
	r.control(`{"op":"fault",` + hold + `,"on":true}`)
	var (
		res *osmiav1.ExecuteTxResponse
		err error
	)
	calls := testworkers.Start(1, func(int) error {
		res, err = r.cl.db.ExecuteTx(t.Context(), a)
		return nil
	})
	for i := range concurrentRuns {
		r.control(`{"op":"stalled",` + hold + `}`)
		if got := r.cl.executeTx(t, b(i)); got.code != 0 {
			t.Fatalf("batch B in the run %d of A = %v, want its results", i, got)
		}
		r.control(`{"op":"pass",` + hold + `}`)
	}
	r.control(`{"op":"fault",` + hold + `,"on":false}`)
	if werr := calls.Wait(); werr != nil {
		t.Fatalf("the call of batch A: %v", werr)
	}
	return record(t, "ExecuteTx", res, err), res
}

// wantCount checks that batch A committed, and that its UPDATE counts one
// row.
func wantCount(t *testing.T, what string, got outcome, res *osmiav1.ExecuteTxResponse) {
	t.Helper()
	if got.code != 0 || len(res.GetResults()) != 1 || res.GetResults()[0].GetCount() != 1 {
		t.Errorf("%s = %v, want its UPDATE with the count 1", what, got)
	}
}

// A batch that conflicts runs again at the same time as the other batches,
// on the state with the commit that it conflicted with, and commits. It
// does not run alone, and the metrics count the conflict.
func TestABatchThatConflictsCommitsWhenItRunsAgain(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the server runs a batch again after a conflict, and an interactive transaction gets TX_CONFLICT"),
		run: func(t *testing.T, c combination) {
			r := startRetryServer(t, c)
			got, res := heldBatch(t, r.cl, r.control, addOne, func() {
				if got := r.cl.executeTx(t, addTen); got.code != 0 {
					t.Fatalf("batch B = %v, want its results", got)
				}
			})
			wantCount(t, "batch A", got, res)
			r.wantN(t, 11)
			if conflicts, serialized, retried := r.counts(t); conflicts != 1 || serialized != 0 || retried != 1 {
				t.Errorf("the metrics count %v conflicts, the scene %s has the count %v, and the scene %s %v; want 1 conflict, no run alone, and 1 run again", conflicts, sceneBatchSerialized, serialized, sceneBatchRetried, retried)
			}
		},
	})
}

// A short batch that conflicts in each of its runs at the same time as the
// other batches runs alone, and commits on the state with each commit that
// it conflicted with. The metrics count each conflict.
func TestAShortBatchThatKeepsConflictingRunsAloneAndCommits(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the server runs a batch again after a conflict, and an interactive transaction gets TX_CONFLICT"),
		run: func(t *testing.T, c combination) {
			r := startRetryServer(t, c)
			got, res := r.conflictEachRun(t, addOne, addTen)
			wantCount(t, "batch A", got, res)
			r.wantN(t, 10*concurrentRuns+1)
			if conflicts, serialized, retried := r.counts(t); conflicts != concurrentRuns || serialized != 1 || retried != concurrentRuns-1 {
				t.Errorf("the metrics count %v conflicts, the scene %s has the count %v, and the scene %s %v; want %d conflicts, one run alone, and %d runs again", conflicts, sceneBatchSerialized, serialized, sceneBatchRetried, retried, concurrentRuns, concurrentRuns-1)
			}
		},
	})
}

// A long batch that conflicts once commits when it runs again. A long batch
// that conflicts in each of its runs gets TX_CONFLICT, writes nothing, and
// does not run alone. The metrics count each conflict.
func TestALongBatchThatKeepsConflictingGetsTxConflict(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the server runs a batch again after a conflict, and an interactive transaction gets TX_CONFLICT"),
		run: func(t *testing.T, c combination) {
			r := startRetryServer(t, c)
			r.control(`{"op":"fault","kind":"clock","name":"` + faultShortBatchLimit + `","on":true}`)
			got, res := heldBatch(t, r.cl, r.control, addOne, func() {
				if got := r.cl.executeTx(t, addTen); got.code != 0 {
					t.Fatalf("batch B = %v, want its results", got)
				}
			})
			wantCount(t, "the long batch A that conflicts once", got, res)
			r.wantN(t, 11)

			got, _ = r.conflictEachRun(t, addOne, addTen)
			if got.code != connect.CodeAborted || got.reason != "TX_CONFLICT" {
				t.Fatalf("the long batch A that keeps conflicting = %v, want %s with the reason TX_CONFLICT", got, connect.CodeAborted)
			}
			r.wantN(t, 11+10*concurrentRuns)
			// The batch that conflicts once runs again once, and the batch
			// that keeps conflicting runs again after each run but its last.
			if conflicts, serialized, retried := r.counts(t); conflicts != 1+concurrentRuns || serialized != 0 || retried != concurrentRuns {
				t.Errorf("the metrics count %v conflicts, the scene %s has the count %v, and the scene %s %v; want %d conflicts, no run alone, and %d runs again", conflicts, sceneBatchSerialized, serialized, sceneBatchRetried, retried, 1+concurrentRuns, concurrentRuns)
			}
		},
	})
}
