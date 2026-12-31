package queryprocessor

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func commitTx(ctx context.Context, l *Processor, tx *txn.Tx, send send) error {
	_, err := l.commitCatalog(ctx, tx, send, commitrequest.DiskFullRejectClient, nil, commitEffects{})
	return err
}

// idleLeader returns a leader that runs nothing, with no transaction in
// progress: enough for begin, end, and Drain.
func idleLeader() *Processor {
	return &Processor{
		metrics: noMetrics{},
		sharedRefs: sharedrefs.NewCoordinator(sharedrefs.Deps{
			Role:              sharedrefs.SingleShard(),
			Snapshots:         nil,
			Catalogs:          nil,
			Now:               nil,
			MonoNow:           nil,
			ReadLSN:           nil,
			ConfirmedSnapshot: nil,
			SnapshotAt:        nil,
			CatchUpCatalog:    nil,
			MinCatalogVersion: nil,
		}),
		slots: slotgate.New(func(slotgate.Kind, int) {}),
	}
}

// startWith starts a leader on a new env, with the metrics m.
func startWith(t *testing.T, m testMetrics) *Processor {
	t.Helper()
	e := newEnv(t, true)
	l, err := startOn(t.Context(), e.log, e.machine.Views(), &fixedClock{t0}, m)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return l
}

// wantLimit checks that err is the error want with the metadata limit.
func wantLimit(t *testing.T, what string, err error, want reasons.Error, limit string) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Fatalf("%s = %v, want the error %s", what, err, want.Reason())
	}
	m, err := connectproto.UnmarshalErrorDetail(e.Wire("t").Details()[0])
	if err != nil {
		t.Fatal(err)
	}
	if got := m.(*errdetails.ErrorInfo).GetMetadata(); !maps.Equal(got, map[string]string{"limit": limit}) {
		t.Errorf("%s has the metadata %v, want limit=%s", what, got, limit)
	}
}

// checkIDs checks that the result res has the rows of one INT64 each, with
// the values ids.
func checkIDs(t *testing.T, what string, res exec.Result, ids ...int64) {
	t.Helper()
	want := make([][]types.Value, len(ids))
	for i, id := range ids {
		want[i] = []types.Value{i64(id)}
	}
	if !reflect.DeepEqual(res.Rows, want) {
		t.Errorf("%s has the rows %v, want %v", what, res.Rows, want)
	}
}

// TestTheTransactionsAndQueriesInProgressHaveALimit takes the transactions
// and the queries in progress to their limit with begin. ExecuteTx and Query
// then fail with SERVER_BUSY before they run, and the batch writes nothing.
// After one end, the next batch runs.
func TestTheTransactionsAndQueriesInProgressHaveALimit(t *testing.T) {
	m := newRecordedMetrics()
	l := startWith(t, m)
	batch(t, l, step("CREATE TABLE n (id INT64, PRIMARY KEY (id))"))
	kinds := []slotgate.Kind{slotgate.KindBatch, slotgate.KindQuery}
	for i := range slotgate.MaxInProgress {
		if err := l.slots.Begin(kinds[i%2]); err != nil {
			t.Fatalf("begin %d of %d: %v", i+1, slotgate.MaxInProgress, err)
		}
	}
	want := map[string]int{kindBatch: slotgate.MaxInProgress / 2, kindQuery: slotgate.MaxInProgress / 2}
	if !maps.Equal(m.inProgress, want) {
		t.Errorf("the metrics have %v in progress at the limit, want %v", m.inProgress, want)
	}
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO n (id) VALUES (1)")}, nil, nil)
	wantLimit(t, "ExecuteTx at the limit", err, reasons.ServerBusy, "transactions_in_progress")
	err = l.Query(t.Context(), tenant.Key{}, "SELECT * FROM n", nil, &queryRows{})
	wantLimit(t, "Query at the limit", err, reasons.ServerBusy, "transactions_in_progress")
	if !maps.Equal(m.inProgress, want) {
		t.Errorf("the metrics have %v in progress after the refusals, want %v", m.inProgress, want)
	}

	l.slots.End(slotgate.KindQuery)
	batch(t, l, step("INSERT INTO n (id) VALUES (2)"))
	for i := range slotgate.MaxInProgress {
		if i != 1 {
			l.slots.End(kinds[i%2])
		}
	}
	checkIDs(t, "n after the batches", query(t, l, "SELECT * FROM n"), 2)
	if want := map[string]int{kindBatch: 0, kindQuery: 0}; !maps.Equal(m.inProgress, want) {
		t.Errorf("the metrics have %v in progress at the end, want %v", m.inProgress, want)
	}
}

// A batch that the Adjudicator aborts because its history dropped an entry
// after the snapshot at its budget runs again, and commits there. Both
// metrics of the conflicts count it. A reader sends no request, so it
// commits. The test answers the commit of the batch itself, as the
// Adjudicator answers at its budget.
func TestABatchAbortedAtTheBudgetOfTheHistoryRunsAgain(t *testing.T) {
	m := newRecordedMetrics()
	l := startWith(t, m)
	batch(t, l, step("CREATE TABLE x (id INT64, PRIMARY KEY (id))"))
	a := begin(t, l)
	runIn(t, a, step("INSERT INTO x (id) VALUES (1)"))
	r := begin(t, l)
	runIn(t, r, step("SELECT * FROM x"))
	if err := commitTx(t.Context(), l, r, l.adj.Commit); err != nil {
		t.Errorf("the commit of the reader R = %v, want nil", err)
	}
	limit := func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
		return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.HistoryLimit, LSN: mustReadLSN(t, l.journal)}, nil
	}
	err := commitTx(t.Context(), l, a, limit)
	if !errors.Is(err, errHistoryLimit) || !errors.Is(err, errConflict) {
		t.Fatalf("the commit of A at the budget of the history = %v, want errHistoryLimit, which is a conflict", err)
	}
	writes := []Step{step("INSERT INTO x (id) VALUES (1)")}
	if _, err := l.runConcurrent(t.Context(), &batchRun{plans: &plancache.Cache{}, req: newRequest(t.Context(), tenant.Key{}), parsed: parseSteps(t, writes), steps: writes, limited: true, runs: 1, auth: DataBatch(internalcap.MintLoopbackDataTx())}, ""); err != nil {
		t.Fatalf("the run of A again: %v", err)
	}
	if m.conflicts[kindBatch] != 1 || m.limited[kindBatch] != 1 {
		t.Errorf("the metrics count %d conflicts and %d conflicts of the limit, want 1 and 1", m.conflicts[kindBatch], m.limited[kindBatch])
	}
	checkIDs(t, "x after A", query(t, l, "SELECT * FROM x"), 1)
}
