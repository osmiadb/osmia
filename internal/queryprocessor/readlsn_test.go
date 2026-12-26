package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A node that cannot confirm with a quorum that it is the leader, such as an
// old leader that a partition cut off, reads nothing: a query, a batch, and
// an interactive transaction fail with LEADER_UNAVAILABLE, and no entry is
// appended. Its state can miss a commit of a new leader.
func TestARequestOfANodeThatCannotConfirmItsLeadershipReadsNothing(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))
	batch(t, l, step(insert1))
	entries := len(e.log.entries)

	e.log.readErr = fmt.Errorf("a partition cut the node off: %w", journal.ErrNotLeader)
	res := &queryRows{}
	wantReason(t, "a query", l.Query(t.Context(), tenant.Key{}, "SELECT id FROM t", nil, res), reasons.LeaderUnavailable)
	if len(res.Rows) != 0 {
		t.Fatalf("a query of a node that cannot confirm its leadership read %d rows, want none", len(res.Rows))
	}
	_, err := l.QueryPage(t.Context(), tenant.Key{}, "SELECT id FROM t", nil, 10, "", &queryRows{})
	wantReason(t, "a query of a page", err, reasons.LeaderUnavailable)
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{step(insert2)}, nil, nil)
	wantReason(t, "a batch", err, reasons.LeaderUnavailable)
	ran := false
	err = l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
		ran = true
		return Commit, nil
	})
	wantReason(t, "an interactive transaction", err, reasons.LeaderUnavailable)
	if ran {
		t.Fatal("an interactive transaction began on a node that cannot confirm its leadership")
	}
	if n := len(e.log.entries); n != entries {
		t.Fatalf("the log took %d entries, want none", n-entries)
	}

	e.log.readErr = nil
	if got := query(t, l, "SELECT id FROM t"); len(got.Rows) != 1 {
		t.Fatalf("a query after the leadership is confirmed read %d rows, want 1", len(got.Rows))
	}
}

// A query across the tenants reads each shard only after the Journal of the
// shard confirms the leadership: one shard whose node cannot confirm it
// fails the query with LEADER_UNAVAILABLE.
func TestAScatterReadFailsWhenOneShardCannotConfirmItsLeadership(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE users (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)
	id := int64(0)
	for _, tns := range byShard {
		for _, tn := range tns {
			id++
			e.execTenant(tn, step("INSERT INTO users (id) VALUES ($p1)", types.Int64Value(id)))
		}
	}
	cut := e.router.dataShards[len(e.router.dataShards)-1]
	cut.log.readErr = fmt.Errorf("a partition cut the node off: %w", journal.ErrNotLeader)
	_, err := runQueryResult(t.Context(), e.query, tenant.Key{}, "CROSS TENANT SELECT id FROM users")
	wantReason(t, "a query across the tenants", err, reasons.LeaderUnavailable)

	cut.log.readErr = nil
	got, err := runQueryResult(t.Context(), e.query, tenant.Key{}, "CROSS TENANT SELECT id FROM users")
	if err != nil || int64(len(got.Rows)) != id {
		t.Fatalf("a query across the tenants after the leadership is confirmed got %d rows, %v, want %d rows", len(got.Rows), err, id)
	}
}

// failedRead is a Journal whose ReadLSN fails with err.
type failedRead struct{ err error }

func (f failedRead) ReadLSN(context.Context) (logentry.LSN, error) { return 0, f.err }

// readLSN fails with the error of the context when the context ended, and
// with LEADER_UNAVAILABLE for any other failure of the Journal.
func TestReadLSNTellsTheEndOfTheContextFromALostLeadership(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := snapshots.ReadLSN(ctx, failedRead{err: fmt.Errorf("confirm the leadership: %w", ctx.Err())})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("readLSN whose context ended = %v, want the end of the context", err)
	}
	if _, ok := errors.AsType[*dberr.Error](err); ok {
		t.Fatalf("readLSN whose context ended = %v, want no error of the DB", err)
	}
	for _, cause := range []error{journal.ErrNotLeader, journal.ErrClosed, errors.New("the replicas did not answer")} {
		_, err := snapshots.ReadLSN(t.Context(), failedRead{err: cause})
		wantReason(t, fmt.Sprintf("readLSN that failed with %v", cause), err, reasons.LeaderUnavailable)
	}
}

// A batch whose entry a new leader replaced gets LEADER_UNAVAILABLE: it did
// not commit, so the client runs it again on the new leader, and it commits
// once. A batch whose entry the Journal cannot tell about gets
// COMMIT_RESULT_UNKNOWN, and does not run again.
func TestABatchTellsALostEntryFromAnUnknownOne(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))

	e.log.lose = true
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step(insert1)}, nil, nil)
	wantReason(t, "a batch whose entry is lost", err, reasons.LeaderUnavailable)
	e.log.lose = false
	// A new term starts a new leader on the committed state.
	l = e.start(t, &fixedClock{t0})
	if got := query(t, l, "SELECT id FROM t"); len(got.Rows) != 0 {
		t.Fatalf("the lost batch left %d rows, want none", len(got.Rows))
	}
	batch(t, l, step(insert1))
	if got := query(t, l, "SELECT id FROM t"); len(got.Rows) != 1 {
		t.Fatalf("the batch run again after the loss left %d rows, want 1", len(got.Rows))
	}

	entries := len(e.log.entries)
	e.log.waitErr = fmt.Errorf("the node lost the leadership: %w", journal.ErrCommitUnknown)
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{step(insert2)}, nil, nil)
	wantReason(t, "a batch whose entry the journal cannot tell about", err, reasons.CommitResultUnknown)
	if n := len(e.log.entries) - entries; n != 1 {
		t.Fatalf("the batch whose entry the journal cannot tell about appended %d entries, want 1", n)
	}
	e.log.waitErr = nil
}

// RecountIdempotencyRecords makes the count of the removal in progress
// void: the count keeps its value with the changes of the commits, and the
// next removal counts the records again.
func TestRecountIdempotencyRecordsVoidsTheCountInProgress(t *testing.T) {
	metrics := newRecordedMetrics()
	e := newEnv(t, true)
	l, err := startOn(t.Context(), e.log, e.machine.Views(), &fixedClock{t0}, metrics)
	if err != nil {
		t.Fatal(err)
	}
	l.records.Change(2, 20)
	l.records.Begin()
	l.records.Change(1, 10)
	l.RecountIdempotencyRecords()
	l.records.Counted(7, 70)
	wantRecords(t, metrics, 3, 30)

	l.records.Begin()
	l.records.Counted(7, 70)
	wantRecords(t, metrics, 7, 70)

	l.RecountIdempotencyRecords()
	l.records.Begin()
	l.records.Counted(5, 50)
	wantRecords(t, metrics, 5, 50)
}

// viewCount is the State Machine as the Query Processor asks it, and counts
// the views that it opens.
type viewCount struct {
	Storage
	views int
}

func (c *viewCount) View() (View, error) {
	c.views++
	return c.Storage.View()
}

// The reads after a conflict, a BuildAgain, and the snapshot of a run alone
// confirm the leadership too: on a node that cannot confirm it, each fails
// with LEADER_UNAVAILABLE and opens no view.
func TestTheReadsAfterAConflictConfirmTheLeadership(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))
	batch(t, l, step(insert1))
	tx := begin(t, l)
	defer func() {
		if err := tx.Close(); err != nil {
			t.Error(err)
		}
	}()
	seen := mustReadLSN(t, l.journal)
	views := &viewCount{Storage: l.storage}
	l.storage = views
	e.log.readErr = fmt.Errorf("a partition cut the node off: %w", journal.ErrNotLeader)

	b := &batchRun{req: newRequest(t.Context(), tenant.Key{}), seen: seen, auth: DataBatch(internalcap.MintLoopbackDataTx())}
	_, err := l.runAloneBatch(t.Context(), b)
	wantReason(t, "a run alone", err, reasons.LeaderUnavailable)
	wantReason(t, "the failure of a long batch", l.failLong(t.Context(), b, shortBatch, shortBatch), reasons.LeaderUnavailable)
	wantReason(t, "the failure of a batch that conflicted in its runs alone", l.failAloneConflict(t.Context(), b), reasons.LeaderUnavailable)
	wantReason(t, "the recheck of an interactive transaction that conflicted", l.conflicted(t.Context(), nil, conflictError{last: seen}, nil), reasons.LeaderUnavailable)
	_, err = l.buildAgain(t.Context(), tx, commitrequest.Request{}, seen)
	wantReason(t, "a BuildAgain", err, reasons.LeaderUnavailable)
	if views.views != 0 {
		t.Fatalf("the reads of a node that cannot confirm its leadership opened %d views, want none", views.views)
	}
}

// A removal step that cannot confirm the leadership leaves the count of the
// records as it was, and the commits after it change that count.
func TestARemovalThatFailsKeepsTheCountOfTheRecords(t *testing.T) {
	metrics := newRecordedMetrics()
	e := newEnv(t, true)
	l, err := startOn(t.Context(), e.log, e.machine.Views(), &fixedClock{t0}, metrics)
	if err != nil {
		t.Fatal(err)
	}
	batch(t, l, step(createIDs))
	k, _ := interactiveKey("k1", "r")
	if err := commitWith(t, l, k, step(insert1)); err != nil {
		t.Fatal(err)
	}
	key1, err := idempotency.RecordKey(tenant.Key{}, "k1")
	if err != nil {
		t.Fatal(err)
	}
	privBytes := objectPrivBytes(t, e, "t", idempotency.PrivTargetTable, authz.PrivInsert)
	size1 := idempotency.RecordSize(key1, []byte("r"), fencetoken.Digest{}, privBytes)
	wantRecords(t, metrics, 1, size1)

	e.log.readErr = fmt.Errorf("a partition cut the node off: %w", journal.ErrNotLeader)
	if _, err := l.Removal(func() {}).Step(t.Context()); err != nil {
		t.Fatalf("a removal step that cannot confirm the leadership = %v, want nil", err)
	}
	wantRecords(t, metrics, 1, size1)

	e.log.readErr = nil
	k, _ = interactiveKey("k2", "r")
	if err := commitWith(t, l, k, step(insert2)); err != nil {
		t.Fatal(err)
	}
	key2, err := idempotency.RecordKey(tenant.Key{}, "k2")
	if err != nil {
		t.Fatal(err)
	}
	wantRecords(t, metrics, 2, size1+idempotency.RecordSize(key2, []byte("r"), fencetoken.Digest{}, privBytes))
}
