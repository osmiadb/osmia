//go:build osmiatest

package node

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A signal that a shard can deliver more during a request keeps the shard
// ready after the request finds nothing: the signal can come from an entry
// after the decision of the request. The hook emits the event after the
// request.
func TestASignalDuringARequestKeepsTheShardReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		var hookErr error
		emitted := false
		hook := func(sh *shardUnit, _ commitrequest.Answer) {
			if sh != n.global || emitted {
				return
			}
			emitted = true
			op := commitrequest.StreamEmit{Stream: logentry.StreamID(def.ID), Event: logentry.StreamEvent{EventID: [16]byte{9}, Payload: logentry.NewEventBytes(eventPayload(t, def.Schema, "", []byte("late")))}}
			ans, err := sh.adj.Load().Commit(t.Context(), commitrequest.Request{Snapshot: sh.log.CommittedLSN(), StreamOps: []commitrequest.StreamOp{op}, BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion())})
			if err == nil && ans.Kind == commitrequest.Committed {
				sh.adj.Load().Release(ans.Ticket)
			} else {
				hookErr = fmt.Errorf("emit in the hook = %+v: %w", ans, err)
			}
		}
		n.hooks.afterConsumerDeliver.Store(&hook)
		t.Cleanup(func() { n.hooks.afterConsumerDeliver.Store(nil) })
		w, err := n.Delivery().Subscribe(t.Context(), "w", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		queued := w.Queued()
		if queued != 1 || hookErr != nil {
			t.Fatalf("when the node is idle, the worker has %d deliveries, %v, want the event of the hook", queued, hookErr)
		}
		if d, err := w.Next(t.Context()); err != nil || string(payloadOf(d)) != "late" {
			t.Fatalf("the worker got %+v, %v, want the event of the hook", d, err)
		}
	})
}

// A RESUME whose caller stops waiting before the Data Shard applies the
// change wakes the worker when the shard applies it. The RESUME that the
// client sends again changes nothing and syncs nothing, and no new event and
// no new credit comes, so only the apply can wake the worker.
func TestResumeWakesTheWorkerAfterItsCallerStoppedWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, lead, codes, _ := openMemNodeOn(t, vfs.NewMem(), manualExecutor)
		defer func() {
			if err := n.Close(context.Background(), false); err != nil {
				t.Error(err)
			}
			if len(*codes) != 0 {
				t.Errorf("halt codes: %v", *codes)
			}
		}()
		execSQLTenant(t, lead, "",
			"CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))",
			"CREATE CONSUMER c ON s",
		)
		w, err := n.Delivery().Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(10); err != nil {
			t.Fatal(err)
		}
		if res, err := lead.Control(t.Context(), "PAUSE CONSUMER c", nil); err != nil || !res.Changed {
			t.Fatalf("PAUSE CONSUMER = %+v, %v, want a change", res, err)
		}
		execSQLTenant(t, lead, "", "EMIT INTO s (type) VALUES ('first')", "EMIT INTO s (type) VALUES ('second')")
		n.o.Executor.RunUntilQuiet()
		if got := queuedOf(w); got != 0 {
			t.Fatalf("while the consumer is paused the worker has %d deliveries, want 0", got)
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release := make(chan struct{})
		hook := func(sh *shardUnit, _ logentry.LSN) {
			if sh != n.meta {
				cancel()
				<-release
			}
		}
		n.hooks.beforeApply.Store(&hook)
		if res, err := lead.Control(ctx, "RESUME CONSUMER c", nil); err == nil {
			t.Fatalf("RESUME CONSUMER whose caller stopped waiting = %+v, want an error", res)
		}
		n.hooks.beforeApply.Store(nil)
		close(release)
		if res, err := lead.Control(t.Context(), "RESUME CONSUMER c", nil); err != nil || res.Changed {
			t.Fatalf("RESUME CONSUMER sent again = %+v, %v, want no change", res, err)
		}
		n.o.Executor.RunUntilQuiet()
		if got := queuedOf(w); got != 2 {
			t.Fatalf("after the RESUME the worker has %d deliveries, want 2: the events that waited", got)
		}
		for _, want := range []string{"first", "second"} {
			d, err := w.Next(t.Context())
			if err != nil || typeOf(d) != want {
				t.Fatalf("the worker got %q, %v, want %q", typeOf(d), err, want)
			}
		}
	})
}
