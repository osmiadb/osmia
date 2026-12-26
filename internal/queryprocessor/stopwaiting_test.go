package queryprocessor

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// batchKey marks the context of a batch, so that the test finds it among
// the contexts that StopWaiting returns.
type batchKey struct{}

// TestStopWaitingEndsTheWaitsForTheLogLayer holds the sync of the WAL for
// the entry of a batch. StopWaiting returns the context of the batch, and
// the batch returns COMMIT_RESULT_UNKNOWN. A batch that hands its entry to
// the Journal after StopWaiting returns COMMIT_RESULT_UNKNOWN too, while
// the sync still waits. When the sync returns, both entries are committed:
// the Journal took them, so their results were unknown.
func TestStopWaitingEndsTheWaitsForTheLogLayer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := newGatedFS()
		ex := backgroundtest.New(t, clock.Real{})
		cl, err := commitlog.Open(fsys, "wal", commitlog.Options{Executor: ex, Gate: gate.New(gate.Config{})})
		if err != nil {
			t.Fatal(err)
		}
		log, err := cl.Shard(shardmap.GlobalID)
		if err != nil {
			_ = cl.Close()
			t.Fatal(err)
		}
		m, err := openStateMachine(vfs.NewMem(), "state", clock.Real{}, ex)
		if err != nil {
			t.Fatal(err)
		}
		run := journaltest.Start(t.Context(), log, journaltest.WithoutSnapshots(m))
		defer func() {
			if err := log.Close(); err != nil {
				t.Errorf("close the log layer: %v", err)
			}
			if err := cl.Close(); err != nil {
				t.Errorf("close the CommitLog: %v", err)
			}
			if err := run.Wait(t.Context()); err == nil {
				t.Error("the run of the log layer ended with no error after the close")
			}
			if err := m.Close(); err != nil {
				t.Errorf("close the state machine: %v", err)
			}
		}()
		l, err := startOn(t.Context(), log, m.Views(), &fixedClock{t0}, nil)
		if err != nil {
			t.Fatal(err)
		}
		batch(t, l, step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))

		fsys.shut()
		done := make(chan error, 1)
		go func() {
			ctx := context.WithValue(t.Context(), batchKey{}, "the first batch")
			_, err := executeTx(l, ctx, tenant.Key{}, []Step{step("INSERT INTO t (id) VALUES (1)")}, nil, nil)
			done <- err
		}()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("the batch returned before the sync of its entry")
		}
		ctxs := l.StopWaiting()
		if len(ctxs) != 1 || ctxs[0].Value(batchKey{}) != "the first batch" {
			t.Errorf("StopWaiting returned %d contexts, want the one of the batch that waits", len(ctxs))
		}
		wantReason(t, "the batch that waits for the sync", <-done, reasons.CommitResultUnknown)
		_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO t (id) VALUES (2)")}, nil, nil)
		wantReason(t, "a batch after StopWaiting", err, reasons.CommitResultUnknown)

		fsys.release()
		synctest.Wait()
		got := query(t, l, "SELECT * FROM t")
		if want := [][]types.Value{row(i64(1)), row(i64(2))}; !reflect.DeepEqual(got.Rows, want) {
			t.Errorf("t has the rows %v after the sync, want %v", got.Rows, want)
		}
	})
}

// TestStopWaitingDoesNotWaitForTheStateMachine commits a batch whose entry
// the State Machine does not apply, because the run of the Journal
// stopped. The batch waits for the apply. StopWaiting ends that wait, and
// the batch returns its results: its entry is committed.
func TestStopWaitingDoesNotWaitForTheStateMachine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, true)
		l := e.start(t, &fixedClock{t0})
		batch(t, l, step(createT))
		if err := e.run.Stop(); !errors.Is(err, context.Canceled) {
			t.Fatalf("the run of the log layer ended with %v, want the end of its context", err)
		}
		e.run = nil

		done := make(chan error, 1)
		go func() {
			_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)")}, nil, nil)
			done <- err
		}()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("the batch returned before the State Machine applied its entry")
		}
		if ctxs := l.StopWaiting(); len(ctxs) != 1 {
			t.Errorf("StopWaiting returned %d contexts, want the one of the batch that waits", len(ctxs))
		}
		if err := <-done; err != nil {
			t.Errorf("the batch whose entry is committed = %v, want its results", err)
		}
	})
}

// TestStopWaitingWithNoCommitReturnsNoContext calls StopWaiting while no
// commit waits.
func TestStopWaitingWithNoCommitReturnsNoContext(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step(createT))
	if ctxs := l.StopWaiting(); len(ctxs) != 0 {
		t.Errorf("StopWaiting returned %d contexts while no commit waits, want none", len(ctxs))
	}
}
