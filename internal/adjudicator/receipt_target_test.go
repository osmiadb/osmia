package adjudicator

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

func mustReceiptTarget(t *testing.T, kind commitrequest.ReceiptObjectKind, schema, name string) commitrequest.ReceiptTarget {
	t.Helper()
	target, err := commitrequest.NewReceiptTarget(kind, dberr.Qualified(testTargetIdent(schema), testTargetIdent(name)))
	if err != nil {
		t.Fatalf("NewReceiptTarget(%d, %s.%s): %v", kind, schema, name, err)
	}
	return target
}

func assertReceiptInvalidTarget(t *testing.T, what string, err error, wantType, wantName string) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.ReceiptInvalid {
		t.Fatalf("%s = %v, want RECEIPT_INVALID", what, err)
	}
	if got, has := de.Value(reasons.MetadataObjectType); !has || got != wantType {
		t.Errorf("%s objectType = (%q, %v), want (%q, true)", what, got, has, wantType)
	}
	if got, has := de.Value(reasons.MetadataObjectName); !has || got != wantName {
		t.Errorf("%s objectName = (%q, %v), want (%q, true)", what, got, has, wantName)
	}
}

func TestReceiptInvalidMetadataAcrossObjectKinds(t *testing.T) {
	t.Run("consumer", func(t *testing.T) {
		c := testConsumer(10, 1)
		e := newConsumerEnv(newTestSet().add(c))
		e.mustCommit(t, e.event(1, "a", ""))
		d := e.deliver(t, c, 1)[0]
		if err := e.settle(t, c, d, commitrequest.SettleAck, 0, false); err != nil {
			t.Fatalf("first ACK: %v", err)
		}
		err := e.settle(t, c, d, commitrequest.SettleAck, 0, false)
		assertReceiptInvalidTarget(t, "stale consumer ACK", err, "CONSUMER", fmt.Sprintf("public.c%d", c.ID))
	})

	t.Run("queue", func(t *testing.T) {
		q := testQueue(20, commitrequest.StreamLimits{})
		e := newConsumerEnv(newTestSet().add(q))
		ev := after(e.emit(20, "a", 16, q.Limits), time.Hour, 7)
		e.mustCommit(t, ev)
		target := mustReceiptTarget(t, commitrequest.ReceiptObjectQueue, "public", "q20")
		cancel := commitrequest.StreamCancel{Stream: 20, Tenant: tenantKey("a"), EventID: ev.Event.EventID, Token: ev.Schedule.Token, Target: target}
		e.mustCommit(t, cancel)
		_, err := e.commitOps(t, cancel)
		assertReceiptInvalidTarget(t, "repeat queue CANCEL", err, "QUEUE", "public.q20")
		_, err = e.commitOps(t, commitrequest.StreamExtend{Stream: 20, Tenant: tenantKey("a"), EventID: ev.Event.EventID, Token: ev.Schedule.Token, LatestMicros: latestMicros, Target: target})
		assertReceiptInvalidTarget(t, "canceled queue EXTEND", err, "QUEUE", "public.q20")

		e.mustCommit(t, e.queueEvent(q, "a"))
		d := e.deliver(t, q, 1)[0]
		if err := e.settle(t, q, d, commitrequest.SettleAck, 0, false); err != nil {
			t.Fatalf("first queue ACK: %v", err)
		}
		err = e.settle(t, q, d, commitrequest.SettleAck, 0, false)
		assertReceiptInvalidTarget(t, "stale queue ACK", err, "QUEUE", "public.q20")
	})

	t.Run("schedule", func(t *testing.T) {
		s := testSchedule(t, 30, "*/5 * * * *", 1024)
		e := newConsumerEnv(newTestSet().add(s))
		e.mustCommit(t, commitrequest.StreamEmit{
			Stream: s.Stream, Name: dberr.Qualified(testTargetIdent("public"), testTargetIdent("sch30")),
			Limits: s.Limits,
			Event:  logentry.StreamEvent{EventID: [16]byte{30}, HasTick: true, ScheduledAt: t0.UnixMicro(), Trigger: logentry.TickManual},
		})
		d := e.deliver(t, s, 1)[0]
		if err := e.settle(t, s, d, commitrequest.SettleAck, 0, false); err != nil {
			t.Fatalf("first schedule ACK: %v", err)
		}
		err := e.settle(t, s, d, commitrequest.SettleAck, 0, false)
		assertReceiptInvalidTarget(t, "stale schedule ACK", err, "SCHEDULE", fmt.Sprintf("public.sch%d", s.ID))
	})

	t.Run("stream", func(t *testing.T) {
		e := newStreamEnv(0)
		ev := at(e.emit(1, "a", 16, commitrequest.StreamLimits{}), t0.Add(time.Hour).UnixMicro(), 11)
		e.mustCommit(t, ev)
		target := mustReceiptTarget(t, commitrequest.ReceiptObjectStream, "public", "ev")
		_, err := e.commitOps(t, commitrequest.StreamExtend{
			Stream: ev.Stream, Tenant: tenantKey("a"), EventID: ev.Event.EventID, Token: ev.Schedule.Token, LatestMicros: latestMicros, Target: target,
		})
		assertReceiptInvalidTarget(t, "VISIBLE AT stream EXTEND", err, "STREAM", "public.ev")
		_, err = e.commitOps(t, commitrequest.StreamCancel{
			Stream: ev.Stream, Tenant: tenantKey("a"), EventID: ev.Event.EventID, Token: ev.Schedule.Token + 1, Target: target,
		})
		assertReceiptInvalidTarget(t, "wrong-token stream CANCEL", err, "STREAM", "public.ev")
	})

	t.Run("dropped consumer", func(t *testing.T) {
		c := testConsumer(40, 1)
		e := newConsumerEnv(newTestSet().add(c))
		e.mustCommit(t, e.event(1, "a", ""))
		d := e.deliver(t, c, 1)[0]
		e.changeCatalog(t, newTestSet())
		err := e.settle(t, c, d, commitrequest.SettleAck, 0, false)
		assertReceiptInvalidTarget(t, "dropped consumer ACK", err, "CONSUMER", fmt.Sprintf("public.c%d", c.ID))
	})

	t.Run("quiesced delivery stays valid past ack_wait", func(t *testing.T) {
		c := testConsumer(50, 1)
		e := newConsumerEnv(newTestSet().add(c))
		e.mustCommit(t, e.event(1, "a", ""))
		d := e.deliver(t, c, 1)[0]
		paused := e.set.add(c)
		paused.backgroundPaused = true
		e.changeCatalog(t, paused)
		e.clk.add(time.Hour)
		e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
		if err := e.settle(t, c, d, commitrequest.SettleAck, 0, false); err != nil {
			t.Fatalf("ACK of quiesced delivery past ack_wait = %v, want nil", err)
		}
		err := e.settle(t, c, d, commitrequest.SettleAck, 0, false)
		assertReceiptInvalidTarget(t, "second ACK after quiesced settle", err, "CONSUMER", fmt.Sprintf("public.c%d", c.ID))
	})

	t.Run("zero target returns internal on failure only", func(t *testing.T) {
		c := testConsumer(60, 1)
		e := newConsumerEnv(newTestSet().add(c))
		e.mustCommit(t, e.event(1, "a", ""))
		d := e.deliver(t, c, 1)[0]
		r, err := streamkey.DecodeReceipt(d.Receipt)
		if err != nil {
			t.Fatal(err)
		}
		ack := commitrequest.ConsumerSettle{
			Stream: c.Stream, Consumer: c.ID, Tenant: d.Tenant,
			EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
			Action: commitrequest.SettleAck,
		}
		if _, err := e.commitOps(t, ack); err != nil {
			t.Fatalf("valid ACK with zero Target = %v, want nil", err)
		}
		if _, err := e.commitOps(t, ack); !hasReason(err, reasons.Internal) {
			t.Fatalf("failing ACK with zero Target = %v, want INTERNAL", err)
		}
		ev := after(e.emit(1, "a", 16, commitrequest.StreamLimits{}), time.Hour, 9)
		e.mustCommit(t, ev)
		ext := commitrequest.StreamExtend{
			Stream: 1, Tenant: tenantKey("a"), EventID: ev.Event.EventID, Token: ev.Schedule.Token, LatestMicros: latestMicros,
		}
		if _, err := e.commitOps(t, ext); err != nil {
			t.Fatalf("valid StreamExtend with zero Target = %v, want nil", err)
		}
		cancel := commitrequest.StreamCancel{Stream: 1, Tenant: tenantKey("a"), EventID: ev.Event.EventID, Token: ev.Schedule.Token}
		if _, err := e.commitOps(t, cancel); err != nil {
			t.Fatalf("valid StreamCancel with zero Target = %v, want nil", err)
		}
		if _, err := e.commitOps(t, cancel); !hasReason(err, reasons.Internal) {
			t.Fatalf("failing StreamCancel with zero Target = %v, want INTERNAL", err)
		}
		if _, err := e.commitOps(t, ext); !hasReason(err, reasons.Internal) {
			t.Fatalf("failing StreamExtend with zero Target = %v, want INTERNAL", err)
		}
	})
}
