package node

import (
	"bytes"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// createQueue creates the global Queue q with the name name in the
// namespace public, and returns its ID.
func createQueue(t *testing.T, n *Node, name string, q catalog.Queue) catalog.ObjectID {
	t.Helper()
	id, err := n.metaAdj.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	q.ID = catalog.ObjectID(id)
	target, err := catalog.EncodeNameTarget(q.Object())
	if err != nil {
		t.Fatal(err)
	}
	desc, err := catalog.EncodeDescriptor(&q)
	if err != nil {
		t.Fatal(err)
	}
	changeCatalog(t, n, []logentry.Mutation{
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, name), Value: target},
		logentry.TablePut{Key: catalog.DescriptorKey(q.ID), Value: desc},
	}, []commitrequest.Mark{{Key: catalog.IDCounterKey(), Prefix: catalog.IDCounterPrefix(), Value: commitrequest.HighestObjectID}})
	return q.ID
}

// testQueueDef returns a global Queue with a max_bytes of 1 MiB.
func testQueueDef() catalog.Queue {
	return catalog.Queue{
		Schema:         withPayload(catalog.EventSchema{}),
		MaxSize:        opt.Some[uint64](catalog.StreamMaxSizeMinBytes),
		DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](16), AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000},
	}
}

// emitQueue commits an EMIT of an event of size bytes to the global Queue
// q, and returns its error.
func emitQueue(t *testing.T, n *Node, q catalog.Queue, b byte, size int) error {
	t.Helper()
	sh := n.global
	ans, err := sh.currentAdj().Commit(t.Context(), commitrequest.Request{
		Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{
			Stream: logentry.StreamID(q.ID),
			Limits: consumerupkeep.AdjudicatorLimits(q.Limits()),
			Event:  logentry.StreamEvent{EventID: [16]byte{0x07, 15: b}, Payload: logentry.NewEventBytes(eventPayload(t, q.Schema, "", bytes.Repeat([]byte{b}, size)))},
		}},
	})
	if err != nil {
		return err
	}
	if ans.Kind != commitrequest.Committed {
		t.Fatalf("the EMIT to the queue = %+v", ans)
	}
	sh.currentAdj().Release(ans.Ticket)
	return n.waitShardAppliedLSN(t.Context(), sh, ans.LSN)
}

// keysOf returns the number of the keys of the state of the Global Shard in
// span, after the shard applied its committed entries.
func keysOf(t *testing.T, n *Node, span keyspace.Span) int {
	t.Helper()
	if err := n.waitShardApplied(t.Context(), n.global); err != nil {
		t.Fatal(err)
	}
	v, err := n.global.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	count := 0
	if err := v.Scan(span.Start, span.End, func(_, _ []byte) error { count++; return nil }); err != nil {
		t.Fatal(err)
	}
	return count
}

// A worker subscribes to a Queue by its name and gets its events, which go
// straight to the Queue and to no visible index of a Stream. Its ACK takes
// the event out of the Queue at once: its bytes leave the max_bytes of the
// Queue, so an EMIT that did not fit fits after it.
func TestAWorkerOfAQueueGetsItsEventsAndAnACKFreesItsRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		q := testQueueDef()
		q.ID = createQueue(t, n, "jobs", q)
		if err := emitQueue(t, n, q, 1, 700<<10); err != nil {
			t.Fatal(err)
		}
		if err := emitQueue(t, n, q, 2, 700<<10); reasonOf(err) != reasons.BufferFull {
			t.Fatalf("an EMIT over the max_bytes of the queue = %v, want BUFFER_FULL", err)
		}
		if got := keysOf(t, n, streamkey.StreamEventGroupSpan(q.ID)); got != 1 {
			t.Fatalf("the Stream of the queue has %d keys, want the counts of the events alone", got)
		}
		w, err := n.Delivery().Subscribe(t.Context(), "jobs", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		d, err := w.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if d.EventID != ([16]byte{0x07, 15: 1}) || d.DeliverCount != 1 || len(payloadOf(d)) != 700<<10 {
			t.Fatalf("the delivery of the queue is %x with %d deliveries and %d bytes, want the event", d.EventID, d.DeliverCount, len(payloadOf(d)))
		}
		if err := settleSQL(t, n, "ACK ON jobs $p1", d.Receipt, tenant.Key{}); err != nil {
			t.Fatalf("the ACK of the delivery of the queue = %v", err)
		}
		if got := keysOf(t, n, streamkey.StreamEventGroupSpan(q.ID)); got != 0 {
			t.Fatalf("after the ACK the Stream of the queue has %d keys, want none", got)
		}
		if err := emitQueue(t, n, q, 2, 700<<10); err != nil {
			t.Fatalf("an EMIT after the ACK = %v, want room for it", err)
		}
	})
}

// The drop of a Queue detaches its workers with OBJECT_NOT_FOUND, and the
// sync of the catalog deletes the keys of its events and of its state on
// the shard.
func TestTheDropOfAQueueDetachesItsWorkersAndDeletesItsState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		q := testQueueDef()
		q.ID = createQueue(t, n, "jobs", q)
		if err := emitQueue(t, n, q, 1, 10); err != nil {
			t.Fatal(err)
		}
		w, err := n.Delivery().Subscribe(t.Context(), "jobs", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if got := keysOf(t, n, consumerkey.ConsumerStateGroupSpan(q.ID)); got == 0 {
			t.Fatal("the queue has no state on the shard before its drop")
		}
		changeCatalog(t, n, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "jobs")},
			logentry.TableDelete{Key: catalog.DescriptorKey(q.ID)},
		}, nil)
		_, err = w.Next(t.Context())
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.ObjectNotFound || !hasValue(e, reasons.MetadataObjectType, catalog.ObjectQueue) || !hasValue(e, reasons.MetadataObjectName, "public.jobs") {
			t.Fatalf("the worker of a dropped queue gets %v, want OBJECT_NOT_FOUND of QUEUE public.jobs", err)
		}
		for name, span := range map[string]keyspace.Span{
			"events": streamkey.StreamEventGroupSpan(q.ID), "counts": streamkey.StreamMetaGroupSpan(q.ID),
			"state": consumerkey.ConsumerStateGroupSpan(q.ID),
		} {
			if got := keysOf(t, n, span); got != 0 {
				t.Errorf("after the drop of the queue its %s have %d keys, want none", name, got)
			}
		}
		if _, err := n.Delivery().Subscribe(t.Context(), "jobs", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {})); reasonOf(err) != reasons.ObjectNotFound {
			t.Fatalf("a subscription to the dropped queue = %v, want OBJECT_NOT_FOUND", err)
		}
	})
}

// A rename of a Queue detaches workers bound to the old name with
// OBJECT_NOT_FOUND (QUEUE), including when the same commit recreates a Queue
// under the old name. A same-tx rename-and-back keeps the worker attached,
// while two separate commits detach at the first commit.
func TestQueueRenameDetachesOldNameAndHandlesRenameBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		q := testQueueDef()
		q.ID = createQueue(t, n, "q", q)

		wSame, err := n.Delivery().Subscribe(t.Context(), "q", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer wSame.Close()
		// Same-tx RENAME q -> q2 -> q leaves public.q -> q.ID unchanged.
		target, err := catalog.EncodeNameTarget(q.Object())
		if err != nil {
			t.Fatal(err)
		}
		changeCatalog(t, n, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "q")},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "q2"), Value: target},
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "q2")},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "q"), Value: target},
		}, nil)
		if wSame.Closed() {
			t.Fatal("same-tx rename q -> q2 -> q unexpectedly detached public.q")
		}

		// Two-commit rename detaches public.q on the first commit.
		changeCatalog(t, n, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "q")},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "q2"), Value: target},
		}, nil)
		_, err = wSame.Next(t.Context())
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.ObjectNotFound || !hasValue(e, reasons.MetadataObjectType, catalog.ObjectQueue) || !hasValue(e, reasons.MetadataObjectName, "public.q") {
			t.Fatalf("after rename q -> q2, worker got %v, want OBJECT_NOT_FOUND of QUEUE public.q", err)
		}

		// Rename q2 -> q3 and create a new Queue named q2 in one commit.
		wOld, err := n.Delivery().Subscribe(t.Context(), "public.q2", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer wOld.Close()
		qNewID, err := n.metaAdj.NewObjectID()
		if err != nil {
			t.Fatal(err)
		}
		qNew := testQueueDef()
		qNew.ID = catalog.ObjectID(qNewID)
		newTarget, err := catalog.EncodeNameTarget(qNew.Object())
		if err != nil {
			t.Fatal(err)
		}
		newDesc, err := catalog.EncodeDescriptor(&qNew)
		if err != nil {
			t.Fatal(err)
		}
		changeCatalog(t, n, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "q2")},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "q3"), Value: target},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "q2"), Value: newTarget},
			logentry.TablePut{Key: catalog.DescriptorKey(qNew.ID), Value: newDesc},
		}, []commitrequest.Mark{{Key: catalog.IDCounterKey(), Prefix: catalog.IDCounterPrefix(), Value: commitrequest.HighestObjectID}})
		_, err = wOld.Next(t.Context())
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.ObjectNotFound || !hasValue(e, reasons.MetadataObjectType, catalog.ObjectQueue) || !hasValue(e, reasons.MetadataObjectName, "public.q2") {
			t.Fatalf("after rename q2 -> q3 + create q2, old worker got %v, want OBJECT_NOT_FOUND of QUEUE public.q2", err)
		}
	})
}
