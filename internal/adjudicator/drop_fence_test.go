package adjudicator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

func setupDroppablePair(t *testing.T, tenantCount int) (e *consumerEnv, keep, drop Consumer, lastTenant string) {
	t.Helper()
	keep, drop = fencedConsumer(10), fencedConsumer(11)
	drop.MaxInflight = 10 * maxConsumerChanges
	drop.AckWaitMicros = ids.DurationMicros(time.Minute / time.Microsecond)
	e = newConsumerEnv(newTestSet().add(keep).add(drop))
	var lastKey []byte
	for i := 0; i < tenantCount; i += 50 {
		var ops []commitrequest.StreamOp
		for j := i; j < min(i+50, tenantCount); j++ {
			name := fmt.Sprintf("t-%05d", j)
			ops = append(ops, e.event(1, name, ""))
			key, err := consumerkey.ConsumerTenantStatsKey(drop.ID, tenantKey(name))
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Compare(key, lastKey) > 0 {
				lastKey = key
				lastTenant = name
			}
		}
		e.mustCommit(t, ops...)
	}
	return e, keep, drop, lastTenant
}

func deliverOneTenant(t *testing.T, e *consumerEnv, c Consumer, tenant string) commitrequest.Delivery {
	t.Helper()
	for range 64 {
		ans, err := e.a.Commit(t.Context(), Request{
			Snapshot:           e.j.last,
			StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Tenant: tenantKey(tenant), Max: 1}},
			BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
		})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("deliver tenant %q for consumer %d = (%+v, %v), want Committed", tenant, c.ID, ans, err)
		}
		if ans.LSN != 0 {
			e.a.Release(ans.Ticket)
		}
		if len(ans.Deliveries) == 1 {
			return ans.Deliveries[0]
		}
		if !ans.More {
			t.Fatalf("deliver tenant %q for consumer %d returned %d deliveries with More=false", tenant, c.ID, len(ans.Deliveries))
		}
	}
	t.Fatalf("deliver tenant %q for consumer %d did not complete loader walk", tenant, c.ID)
	return commitrequest.Delivery{}
}

func activeRecord(t *testing.T, e *consumerEnv, c Consumer, d commitrequest.Delivery) (consumerkey.ConsumerInflight, bool) {
	t.Helper()
	key, err := consumerkey.ConsumerActiveKey(c.ID, d.Tenant, consumerkey.BandInStream, d.EventID)
	if err != nil {
		t.Fatal(err)
	}
	e.cs.mu.Lock()
	defer e.cs.mu.Unlock()
	e.cs.applyLocked()
	v, ok := e.cs.chunks[string(key)]
	if !ok {
		return consumerkey.ConsumerInflight{}, false
	}
	rec, err := consumerkey.DecodeConsumerInflight(v)
	if err != nil {
		t.Fatal(err)
	}
	return rec, true
}

func spanCount(e *consumerEnv, span keyspace.Span) int {
	e.cs.mu.Lock()
	defer e.cs.mu.Unlock()
	e.cs.applyLocked()
	n := 0
	for _, k := range e.cs.keys {
		if span.Contains([]byte(k)) {
			n++
		}
	}
	return n
}

func TestDropFenceBlocksConcurrentOpsBetweenChunkedEntries(t *testing.T) {
	e, keep, drop, lastTenant := setupDroppablePair(t, maxConsumerChanges+1)
	d := deliverOneTenant(t, e, drop, lastTenant)
	recBefore, ok := activeRecord(t, e, drop, d)
	if !ok || !recBefore.Delivering() {
		t.Fatalf("active record before drop: ok=%v rec=%+v, want Delivering", ok, recBefore)
	}
	kd := deliverOneTenant(t, e, keep, lastTenant)
	if err := e.settle(t, keep, kd, commitrequest.SettleAck, 0, false); err != nil {
		t.Fatalf("ack keep delivery for %q: %v", lastTenant, err)
	}

	if s := e.a.streams.cons.scheds[drop.ID]; s == nil || s.dropFence.Active() {
		t.Fatalf("dropFence active before DROP CONSUMER began: %+v", s)
	}

	yields, inner := 0, false
	e.a.afterRetry = func(ctx context.Context) {
		if inner {
			return
		}
		inner = true
		defer func() { inner = false }()
		yields++

		s := e.a.streams.cons.scheds[drop.ID]
		if s == nil || !s.dropFence.Active() {
			t.Fatalf("dropFence inactive between chunked DROP CONSUMER entries")
		}

		// Deliver must return nothing while fenced.
		ans, err := e.a.Commit(ctx, Request{
			Snapshot:           e.j.last,
			StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerDeliver{Stream: drop.Stream, Consumer: drop.ID, Max: 5}},
			BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
		})
		if err != nil {
			t.Fatalf("deliver during drop failed: %v", err)
		}
		if ans.LSN != 0 {
			e.a.Release(ans.Ticket)
		}
		if len(ans.Deliveries) != 0 {
			t.Errorf("deliver during drop returned %d events, want 0", len(ans.Deliveries))
		}

		// Settle must reject the in-flight receipt with RECEIPT_INVALID.
		if err := e.settle(t, drop, d, commitrequest.SettleAck, 0, false); !hasReason(err, reasons.ReceiptInvalid) {
			t.Errorf("settle during drop = %v, want RECEIPT_INVALID", err)
		}

		// TenantPurge with RequireDrained must skip the fenced dropping consumer
		// instead of reading its half-deleted state as TENANT_NOT_DRAINED.
		ans, err = e.a.Commit(ctx, Request{
			Snapshot:           e.j.last,
			StreamOps:          []commitrequest.StreamOp{purgeOf(tenantKey(lastTenant), true)},
			BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
		})
		if err != nil || ans.Kind != Committed {
			t.Errorf("purge during drop = (%+v, %v), want Committed skipping fenced consumer", ans, err)
		}
		if ans.LSN != 0 {
			e.a.Release(ans.Ticket)
		}

		// Route must deliver a newly visible event to keep and skip drop.
		e.mustCommit(t, e.event(1, "routed-during-drop", ""))
		keepSpan, err := consumerkey.ConsumerTenantStateSpan(keep.ID, tenantKey("routed-during-drop"))
		if err != nil {
			t.Fatal(err)
		}
		dropSpan, err := consumerkey.ConsumerTenantStateSpan(drop.ID, tenantKey("routed-during-drop"))
		if err != nil {
			t.Fatal(err)
		}
		if spanCount(e, keepSpan) == 0 {
			t.Error("route during drop did not enqueue new event for keep")
		}
		if n := spanCount(e, dropSpan); n != 0 {
			t.Errorf("route during drop created %d keys for drop, want 0", n)
		}

		// Expire must leave drop's in-flight delivery untouched even past AckWait.
		e.clk.add(time.Hour)
		before := e.j.last
		ans, err = e.a.Commit(ctx, Request{
			Snapshot:           e.j.last,
			StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerExpire{Stream: drop.Stream, Consumer: drop.ID}},
			BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
		})
		if err != nil || ans.Kind != Committed || e.j.last != before {
			t.Errorf("expire during drop = (%+v, %v), last=%d want %d", ans, err, e.j.last, before)
		}
		if rec, ok := activeRecord(t, e, drop, d); !ok || !rec.Delivering() || rec.Token != recBefore.Token {
			t.Errorf("expire during drop altered active record: ok=%v rec=%+v", ok, rec)
		}

		// Fence must skip the fenced dropping consumer and leave its in-flight
		// delivery untouched.
		e.fenceTx(t, lastTenant, fenceToken(t, 1), fenceStepPlain)
		if rec, ok := activeRecord(t, e, drop, d); !ok || !rec.Delivering() || rec.Token != recBefore.Token {
			t.Errorf("fence during drop altered active record: ok=%v rec=%+v", ok, rec)
		}
	}

	span := consumerkey.ConsumerStateGroupSpan(drop.ID)
	e.changeCatalog(t, newTestSet().add(keep), logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	e.a.afterRetry = nil
	if yields == 0 {
		t.Fatal("DROP CONSUMER completed without yielding between chunked entries")
	}
	if n := e.stateKeys(drop); n != 0 {
		t.Errorf("after drop, consumer has %d keys, want 0", n)
	}
}

func TestDropFenceBlocksBackfill(t *testing.T) {
	keep, drop := fencedConsumer(10), fencedConsumer(11)
	drop.Start = ConsumerStartEarliest
	e := newConsumerEnv(newTestSet().add(keep))
	e.mustCommit(t, e.event(1, "pre-drop", ""))

	e.changeCatalog(t, newTestSet().add(keep).add(drop))
	for i := 0; i < maxConsumerChanges+1; i += 50 {
		var ops []commitrequest.StreamOp
		for j := i; j < min(i+50, maxConsumerChanges+1); j++ {
			ops = append(ops, e.event(1, fmt.Sprintf("t-%05d", j), ""))
		}
		e.mustCommit(t, ops...)
	}
	preDropSpan, err := consumerkey.ConsumerTenantStateSpan(drop.ID, tenantKey("pre-drop"))
	if err != nil {
		t.Fatal(err)
	}
	if n := spanCount(e, preDropSpan); n != 0 {
		t.Fatalf("drop already has %d keys for pre-drop tenant before backfill", n)
	}
	metaKey := consumerkey.ConsumerShardMetaKey(drop.ID)
	readBackfillDone := func() (done, exists bool) {
		e.cs.mu.Lock()
		defer e.cs.mu.Unlock()
		e.cs.applyLocked()
		v, ok := e.cs.chunks[string(metaKey)]
		if !ok {
			return false, false
		}
		m, err := consumerkey.DecodeConsumerShardMeta(v)
		if err != nil {
			t.Fatal(err)
		}
		return m.BackfillDone, true
	}
	if done, ok := readBackfillDone(); !ok || done {
		t.Fatalf("drop meta before chunked drop: ok=%v BackfillDone=%v, want ok=true BackfillDone=false", ok, done)
	}

	yields, inner := 0, false
	e.a.afterRetry = func(ctx context.Context) {
		if inner {
			return
		}
		inner = true
		defer func() { inner = false }()
		yields++

		s := e.a.streams.cons.scheds[drop.ID]
		if s == nil || !s.dropFence.Active() {
			t.Fatalf("dropFence inactive between chunked DROP CONSUMER entries")
		}
		before := e.j.last
		ans, err := e.a.Commit(ctx, Request{
			Snapshot:           e.j.last,
			StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerBackfill{Stream: drop.Stream, Consumer: drop.ID}},
			BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
		})
		if err != nil || ans.Kind != Committed || e.j.last != before {
			t.Errorf("backfill during drop = (%+v, %v), last=%d want %d", ans, err, e.j.last, before)
		}
		if n := spanCount(e, preDropSpan); n != 0 {
			t.Errorf("backfill during drop created %d keys for pre-drop tenant, want 0", n)
		}
		if done, _ := readBackfillDone(); done {
			t.Error("backfill during drop marked BackfillDone=true")
		}
	}

	span := consumerkey.ConsumerStateGroupSpan(drop.ID)
	e.changeCatalog(t, newTestSet().add(keep), logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	e.a.afterRetry = nil
	if yields == 0 {
		t.Fatal("DROP CONSUMER completed without yielding between chunked entries")
	}
	if n := e.stateKeys(drop); n != 0 {
		t.Errorf("after drop, consumer has %d keys, want 0", n)
	}
}

func TestDropFenceReleasesOnTermChangeAndCancel(t *testing.T) {
	t.Run("term change on append", func(t *testing.T) {
		e, _, drop, lastTenant := setupDroppablePair(t, maxConsumerChanges+1)
		inner := false
		e.a.afterRetry = func(context.Context) {
			if inner {
				return
			}
			inner = true
			if s := e.a.streams.cons.scheds[drop.ID]; s == nil || !s.dropFence.Active() {
				t.Error("dropFence inactive during chunked drop yield")
			}
			e.j.appendErr = errNotLeader
		}
		span := consumerkey.ConsumerStateGroupSpan(drop.ID)
		_, err := e.a.Commit(t.Context(), Request{
			Snapshot:           e.j.last,
			Mutations:          []logentry.Mutation{logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}},
			BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
			CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(e.a.catalog + 1))}),
		})
		e.a.afterRetry = nil
		e.j.appendErr = nil
		if !errors.Is(err, errNotLeader) {
			t.Fatalf("drop error = %v, want errNotLeader", err)
		}
		if s := e.a.streams.cons.scheds[drop.ID]; s == nil || s.dropFence.Active() {
			t.Fatalf("dropFence remained active after term change: %+v", s)
		}
		_ = deliverOneTenant(t, e, drop, lastTenant)
	})

	t.Run("context cancel between chunks", func(t *testing.T) {
		e, _, drop, lastTenant := setupDroppablePair(t, maxConsumerChanges+1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		inner := false
		e.a.afterRetry = func(context.Context) {
			if inner {
				return
			}
			inner = true
			if s := e.a.streams.cons.scheds[drop.ID]; s == nil || !s.dropFence.Active() {
				t.Error("dropFence inactive during chunked drop yield")
			}
			cancel()
		}
		span := consumerkey.ConsumerStateGroupSpan(drop.ID)
		_, err := e.a.Commit(ctx, Request{
			Snapshot:           e.j.last,
			Mutations:          []logentry.Mutation{logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}},
			BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
			CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(e.a.catalog + 1))}),
		})
		e.a.afterRetry = nil
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("drop error = %v, want context.Canceled", err)
		}
		if s := e.a.streams.cons.scheds[drop.ID]; s == nil || s.dropFence.Active() {
			t.Fatalf("dropFence remained active after cancel: %+v", s)
		}
		_ = deliverOneTenant(t, e, drop, lastTenant)
	})
}

func TestDropFenceOverlappingDropKeepsOuterFence(t *testing.T) {
	e, keep, drop, _ := setupDroppablePair(t, 2*maxConsumerChanges+5)
	span := consumerkey.ConsumerStateGroupSpan(drop.ID)
	readFail := errors.New("inner drop read failed")
	stage := 0
	var innerErr error
	e.a.afterRetry = func(ctx context.Context) {
		switch stage {
		case 0:
			stage = 1
			if s := e.a.streams.cons.scheds[drop.ID]; s == nil || !s.dropFence.Active() {
				t.Error("outer dropFence inactive before overlapping drop")
			}
			_, innerErr = e.a.Commit(ctx, Request{
				Snapshot:           e.j.last,
				Mutations:          []logentry.Mutation{logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}},
				BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
				CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(e.a.catalog + 1))}),
			})
			e.cs.readErr = nil
			if !errors.Is(innerErr, readFail) {
				t.Errorf("overlapping inner drop err = %v, want %v", innerErr, readFail)
			}
			if s := e.a.streams.cons.scheds[drop.ID]; s == nil || !s.dropFence.Active() {
				t.Error("overlapping inner drop failure prematurely released outer dropFence")
			}
			ans, err := e.a.Commit(ctx, Request{
				Snapshot:           e.j.last,
				StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerDeliver{Stream: drop.Stream, Consumer: drop.ID, Max: 5}},
				BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
			})
			if err != nil {
				t.Fatalf("deliver after overlapping inner failure: %v", err)
			}
			if ans.LSN != 0 {
				e.a.Release(ans.Ticket)
			}
			if len(ans.Deliveries) != 0 {
				t.Errorf("consumer delivered %d events while outer dropFence should remain active", len(ans.Deliveries))
			}
			stage = 2
		case 1:
			e.cs.readErr = readFail
			stage = 2
		}
	}
	e.changeCatalog(t, newTestSet().add(keep), logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	e.a.afterRetry = nil
	if stage != 2 {
		t.Fatalf("overlapping drop test reached stage %d, want 2", stage)
	}
	if n := e.stateKeys(drop); n != 0 {
		t.Errorf("after outer drop, consumer has %d keys, want 0", n)
	}
}
