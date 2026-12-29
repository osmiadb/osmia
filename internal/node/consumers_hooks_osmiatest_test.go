//go:build osmiatest

package node

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
		n.consumerUpkeep.SetAfterDeliverHook(func(shID ids.ShardID, _ commitrequest.Answer) {
			if shID != n.global.id || emitted {
				return
			}
			emitted = true
			sh := n.byID[shID]
			op := commitrequest.StreamEmit{Stream: logentry.StreamID(def.ID), Event: logentry.StreamEvent{EventID: [16]byte{9}, Payload: logentry.NewEventBytes(eventPayload(t, def.Schema, "", []byte("late")))}}
			ans, err := sh.currentAdj().Commit(t.Context(), commitrequest.Request{Snapshot: sh.log.CommittedLSN(), StreamOps: []commitrequest.StreamOp{op}, BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), DiskFullPolicy: commitrequest.DiskFullAllowInternal})
			if err == nil && ans.Kind == commitrequest.Committed {
				sh.currentAdj().Release(ans.Ticket)
			} else {
				hookErr = fmt.Errorf("emit in the hook = %+v: %w", ans, err)
			}
		})
		t.Cleanup(func() { n.consumerUpkeep.SetAfterDeliverHook(nil) })
		w, err := n.Delivery().Subscribe(t.Context(), "w", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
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
		w, err := n.Delivery().Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(10); err != nil {
			t.Fatal(err)
		}
		if res, err := lead.Control(t.Context(), "PAUSE CONSUMER c", nil, internalcap.MintLoopbackControl()); err != nil || !res.Changed {
			t.Fatalf("PAUSE CONSUMER = %+v, %v, want a change", res, err)
		}
		execSQLTenant(t, lead, "", "EMIT INTO s (type) VALUES ('first')", "EMIT INTO s (type) VALUES ('second')")
		n.o.Executor.RunUntilQuiet()
		if got := queuedOf(w); got != 0 {
			t.Fatalf("while the consumer is paused the worker has %d deliveries, want 0", got)
		}
		if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
			t.Fatal(err)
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
		if res, err := lead.Control(ctx, "RESUME CONSUMER c", nil, internalcap.MintLoopbackControl()); err == nil {
			t.Fatalf("RESUME CONSUMER whose caller stopped waiting = %+v, want an error", res)
		}
		n.hooks.beforeApply.Store(nil)
		close(release)
		if res, err := lead.Control(t.Context(), "RESUME CONSUMER c", nil, internalcap.MintLoopbackControl()); err != nil || res.Changed {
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

// TestPostApplyRenameRacingWithSubscribeNewName forces Subscribe("public.q2")
// to execute after ALTER QUEUE q RENAME TO q2 has applied on Meta and unlocked
// applyMu, before detachInvalidSubscriptions runs. Detaching the stale
// public.q binding must end wOld with OBJECT_NOT_FOUND (QUEUE) while leaving
// wNew (same ObjectID, new name public.q2) attached and receiving events.
func TestPostApplyRenameRacingWithSubscribeNewName(t *testing.T) {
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
		execSQLTenant(t, lead, "", "CREATE QUEUE q (type Nullable(STRING), payload Nullable(BYTES)) WITH (max_deliver = 7)")
		wOld, err := n.Delivery().Subscribe(t.Context(), "q", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer wOld.Close()

		paused := make(chan struct{})
		release := make(chan struct{})
		once := false
		hook := func(sh *shardUnit, _ logentry.LSN) {
			if sh == n.meta && !once {
				once = true
				close(paused)
				<-release
			}
		}
		n.hooks.beforeDetachInvalid.Store(&hook)
		defer n.hooks.beforeDetachInvalid.Store(nil)

		renameDone := make(chan error, 1)
		go func() {
			_, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{{SQL: "ALTER QUEUE q RENAME TO q2"}}, nil, nil)
			renameDone <- err
		}()
		<-paused
		wNew, err := n.Delivery().Subscribe(t.Context(), "public.q2", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			close(release)
			t.Fatalf("Subscribe(public.q2) during post-apply rename window: %v", err)
		}
		defer wNew.Close()
		close(release)
		if err := <-renameDone; err != nil {
			t.Fatalf("ALTER QUEUE q RENAME TO q2: %v", err)
		}

		_, err = wOld.Next(t.Context())
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.ObjectNotFound || !hasValue(de, reasons.MetadataObjectType, catalog.ObjectQueue) || !hasValue(de, reasons.MetadataObjectName, "public.q") {
			t.Fatalf("wOld.Next() = %v, want OBJECT_NOT_FOUND of QUEUE public.q", err)
		}
		if wNew.Closed() {
			t.Fatal("wNew (public.q2) was detached when public.q was invalidated")
		}
		if got := wNew.Info(); got != (delivery.SubscribeInfo{Target: "public.q2", MaxDeliver: 7}) {
			t.Fatalf("wNew.Info() = %+v, want {public.q2 7}", got)
		}
		execSQLTenant(t, lead, "", "EMIT INTO q2 (type) VALUES ('after-rename')")
		if err := wNew.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		d, err := wNew.Next(t.Context())
		if err != nil || typeOf(d) != "after-rename" || d.MaxDeliver != 7 {
			t.Fatalf("wNew delivery = %+v, %v, want after-rename max_deliver=7", d, err)
		}
	})
}
