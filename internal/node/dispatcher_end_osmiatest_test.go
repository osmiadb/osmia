//go:build osmiatest

package node

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// freeLeadNode leads a node whose tasks run on goroutines, so that the other
// tasks run while a hook holds the step of one.
func freeLeadNode(t *testing.T) *Node {
	t.Helper()
	ex := background.New(background.Options{Clock: clock.Real{}})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Error(err)
		}
	})
	return leadNode(t, Options{InMemory: true, Clock: clock.Real{}, Executor: ex})
}

// The last step of the dispatcher of a dropped queue takes nothing from the
// queue that a CREATE QUEUE gives the same name, and gives nothing to its
// worker, whose dispatcher runs at the same time. The hook holds the step
// before the commit of its ConsumerDeliver, and after it.
func TestTheLastStepOfADroppedQueueLeavesTheNextQueueOfItsNameAlone(t *testing.T) {
	for name, before := range map[string]bool{"held before the commit": true, "held after the commit": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := freeLeadNode(t)
				mustSQL(t, n, "CREATE QUEUE q (id INT64)")
				if err := execOn(t.Context(), n.leader, tenant.Key{}, "EMIT INTO q (id) VALUES (1)"); err != nil {
					t.Fatal(err)
				}
				entered, held := make(chan struct{}), make(chan struct{})
				release := sync.OnceFunc(func() { close(held) })
				defer release()
				var once sync.Once
				hold := func() {
					once.Do(func() {
						close(entered)
						<-held
					})
				}
				if before {
					t.Cleanup(func() { n.consumerUpkeep.SetBeforeCommitHook(nil) })
					n.consumerUpkeep.SetBeforeCommitHook(func(_ ids.ShardID, req *commitrequest.Request) {
						if _, ok := req.StreamOps[0].(commitrequest.ConsumerDeliver); ok {
							hold()
						}
					})
				} else {
					t.Cleanup(func() { n.consumerUpkeep.SetAfterDeliverHook(nil) })
					n.consumerUpkeep.SetAfterDeliverHook(func(_ ids.ShardID, ans commitrequest.Answer) {
						if len(ans.Deliveries) > 0 {
							hold()
						}
					})
				}
				subscribe := func() *delivery.Worker {
					w, err := n.Delivery().Subscribe(t.Context(), "q", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
					if err != nil {
						t.Fatal(err)
					}
					if err := w.AddCredits(2); err != nil {
						t.Fatal(err)
					}
					return w
				}
				old := subscribe()
				defer old.Close()
				<-entered
				n.consumerUpkeep.SetBeforeCommitHook(nil)
				n.consumerUpkeep.SetAfterDeliverHook(nil)
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				for _, sql := range []string{"DROP QUEUE q", "CREATE QUEUE q (id INT64)"} {
					if err := ddlOn(ctx, n.leader, sql); err != nil {
						t.Fatalf("%s while the step runs: %v", sql, err)
					}
				}
				if err := execOn(t.Context(), n.leader, tenant.Key{}, "EMIT INTO q (id) VALUES (2)"); err != nil {
					t.Fatal(err)
				}
				next := subscribe()
				defer next.Close()
				release()
				synctest.Wait()
				if _, err := old.Next(t.Context()); reasonOf(err) != reasons.ObjectNotFound || old.Queued() != 0 {
					t.Errorf("the worker of the dropped queue gets %v and has %d events, want OBJECT_NOT_FOUND and 0", err, old.Queued())
				}
				d, err := next.Next(t.Context())
				if err != nil || d.DeliverCount != 1 || d.Values[0].AsInt64() != 2 || next.Queued() != 0 {
					t.Errorf("the worker of the next queue gets %+v, %v, and has %d more events, want the event 2 at its first delivery and 0", d, err, next.Queued())
				}
			})
		})
	}
}

// The install of a snapshot of Meta does not wait for the step of a
// dispatcher that the snapshot ended. The snapshot is of another node, whose
// Meta is at a later entry and has no queue.
func TestAnInstallOfASnapshotDoesNotWaitForTheStepOfADispatcher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, other := freeLeadNode(t), freeLeadNode(t)
		for _, sql := range []string{"CREATE ROLE a", "CREATE ROLE b"} {
			mustSQL(t, other, sql)
		}
		snap, err := shardApplier{other, other.meta}.TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = snap.Close() }()
		mustSQL(t, n, "CREATE QUEUE q (id INT64)")
		if err := execOn(t.Context(), n.leader, tenant.Key{}, "EMIT INTO q (id) VALUES (1)"); err != nil {
			t.Fatal(err)
		}
		entered, held := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(held) })
		defer release()
		var once sync.Once
		t.Cleanup(func() { n.consumerUpkeep.SetAfterDeliverHook(nil) })
		n.consumerUpkeep.SetAfterDeliverHook(func(_ ids.ShardID, ans commitrequest.Answer) {
			if len(ans.Deliveries) > 0 {
				once.Do(func() {
					close(entered)
					<-held
				})
			}
		})
		w, err := n.Delivery().Subscribe(t.Context(), "q", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		<-entered
		installed := make(chan error, 1)
		go func() { installed <- shardApplier{n, n.meta}.InstallSnapshot(snap) }()
		synctest.Wait()
		if len(installed) == 0 {
			t.Error("the install of the snapshot waits for the step of the dispatcher that it ended")
		}
		release()
		if err := <-installed; err != nil {
			t.Error(err)
		}
		if _, err := w.Next(t.Context()); reasonOf(err) != reasons.ObjectNotFound {
			t.Errorf("Next of the worker = %v, want OBJECT_NOT_FOUND", err)
		}
	})
}
