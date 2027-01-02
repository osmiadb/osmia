package txn

import (
	"context"
	"errors"
	"maps"
	"math"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type causedByCatalog struct {
	stream   *catalog.Stream
	consumer *catalog.Consumer
	schedule *catalog.Schedule
}

func (c causedByCatalog) Name(catalog.ObjectID, string) (catalog.NameTarget, bool, error) {
	return catalog.NameTarget{}, false, nil
}

func (c causedByCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	switch id {
	case c.stream.ID:
		return c.stream, true, nil
	case c.consumer.ID:
		return c.consumer, true, nil
	case c.schedule.ID:
		return c.schedule, true, nil
	default:
		return nil, false, nil
	}
}

func newCausedByFixture(t *testing.T) (*Tx, causedByCatalog, keyspace.Tenant, DeadLetterOwner) {
	t.Helper()
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	cat := causedByCatalog{
		stream:   catalog.NewStream(3),
		consumer: &catalog.Consumer{ID: 9, Stream: 3},
		schedule: &catalog.Schedule{ID: 4},
	}
	tx := New(newSnapshot(7), &counter{}, request(t))
	owner := DeadLetterOwner{ID: 9, Stream: 3, Kind: catalog.KindConsumer, Name: "public.c", NameIdent: qualifiedIdent("public.c")}
	return tx, cat, kt, owner
}

func settleOf(id byte, consumer uint64, kt keyspace.Tenant, action commitrequest.SettleAction, token uint64) commitrequest.ConsumerSettle {
	return commitrequest.ConsumerSettle{
		Stream:   3,
		Consumer: catalog.ObjectID(consumer),
		Tenant:   kt,
		EventID:  [16]byte{id},
		Token:    token,
		Action:   action,
	}
}

func TestCausedByWireBytesMatchesProtoEncoding(t *testing.T) {
	id1, id2 := [16]byte{1, 15: 0xa}, [16]byte{2, 15: 0xb}
	ev0, err := logentry.EncodeStreamEvent(logentry.StreamEvent{EventID: [16]byte{9}})
	if err != nil {
		t.Fatal(err)
	}
	ev2, err := logentry.EncodeStreamEvent(logentry.StreamEvent{EventID: [16]byte{9}, CausedBy: [][16]byte{id1, id2}})
	if err != nil {
		t.Fatal(err)
	}
	if got := len(ev2) - len(ev0); got != 2*causedByWireBytes {
		t.Fatalf("StreamEvent caused_by wire delta = %d, want %d", got, 2*causedByWireBytes)
	}
	ob0, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{EventID: [16]byte{9}, OriginShardID: "s1"})
	if err != nil {
		t.Fatal(err)
	}
	ob2, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{EventID: [16]byte{9}, OriginShardID: "s1", CausedBy: [][16]byte{id1, id2}})
	if err != nil {
		t.Fatal(err)
	}
	if got := len(ob2) - len(ob0); got != 2*causedByWireBytes {
		t.Fatalf("OutboxPayload caused_by wire delta = %d, want %d", got, 2*causedByWireBytes)
	}
}

func TestCausedByOrderIndependenceActionFilterAndDedup(t *testing.T) {
	idA, idB, idC, idD := [16]byte{0x0a}, [16]byte{0x0b}, [16]byte{0x0c}, [16]byte{0x0d}
	want := [][16]byte{idB, idA, idD, idC}

	run := func(t *testing.T, emitsFirst bool) {
		t.Helper()
		tx, cat, kt, owner := newCausedByFixture(t)
		emitAll := func() {
			if _, err := tx.Emit(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{0x11}}, commitrequest.Schedule{}, 10); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Trigger(4, "public.sch", qualifiedIdent("public.sch"), logentry.StreamEvent{EventID: [16]byte{0x12}, HasTick: true}, false, 10); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.EmitAsync(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), nameIdent("schema", "public"), nameIdent("object", "s"), kt, logentry.StreamEvent{EventID: [16]byte{0x13}, Payload: logentry.NewEventBytes([]byte("p"))}); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.InsertDeadLetter(owner, commitrequest.ConsumerInsertDLQ{Stream: 3, Consumer: 9, Event: logentry.StreamEvent{EventID: [16]byte{0x14}, HasTenant: true, TenantTypeID: typestest.TenantTypeID, Tenant: "acme"}}); err != nil {
				t.Fatal(err)
			}
		}
		settleAll := func() {
			// Non-causal operations must be excluded.
			rc := streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: 3, EventID: [16]byte{0x91}, Token: streamkey.NewReceiptToken(1), Tenant: kt}
			target, err := commitrequest.NewReceiptTarget(commitrequest.ReceiptObjectStream, qualifiedIdent("public.s"))
			if err != nil {
				t.Fatal(err)
			}
			if err := tx.Cancel(rc, target); err != nil {
				t.Fatal(err)
			}
			take, err := tx.TakeDeadLetters(owner, true)
			if err != nil {
				t.Fatal(err)
			}
			if err := take.Take(commitrequest.DeadLetter{EventID: [16]byte{0x92}}); err != nil {
				t.Fatal(err)
			}
			if err := tx.Settle(settleOf(0x93, 9, kt, commitrequest.SettleExtend, 1)); err != nil {
				t.Fatal(err)
			}
			// Causal settlements: ACK, NAK, duplicate ACK on another consumer, DEFER, TERM, duplicate TERM.
			for _, s := range []commitrequest.ConsumerSettle{
				settleOf(0x0b, 9, kt, commitrequest.SettleAck, 2),
				settleOf(0x0a, 9, kt, commitrequest.SettleNak, 3),
				settleOf(0x0b, 10, kt, commitrequest.SettleAck, 4),
				settleOf(0x0d, 9, kt, commitrequest.SettleDefer, 5),
				settleOf(0x0c, 9, kt, commitrequest.SettleTerm, 6),
				settleOf(0x0a, 10, kt, commitrequest.SettleTerm, 7),
			} {
				if err := tx.Settle(s); err != nil {
					t.Fatal(err)
				}
			}
		}

		if emitsFirst {
			emitAll()
			settleAll()
		} else {
			settleAll()
			emitAll()
		}
		if err := tx.Recount(); err != nil {
			t.Fatal(err)
		}
		var finCausedBy [][16]byte
		tx.CompleteEmits(func(_ context.Context, _ commitrequest.AssignedEmits, cb [][16]byte) error {
			finCausedBy = cb
			return nil
		}, nil)
		ops, _, _, derived, err := tx.buildStreamOps(tx.snaps.PostStep(), cat, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(derived, want) {
			t.Fatalf("derived caused_by = %x, want %x", derived, want)
		}
		req := commitrequest.Request{StreamOps: ops}
		if err := tx.addRecord(&req, derived); err != nil {
			t.Fatal(err)
		}
		ec, hasEC := req.EmitCompletion.Get()
		if !hasEC {
			t.Fatal("addRecord did not set EmitCompletion for CompleteEmits with emitting ops")
		}
		callErr, matched := ec.Match(commitrequest.EmitCompletionCases[error]{
			Results: func(fn func(context.Context, commitrequest.AssignedEmits) error) error {
				return fn(t.Context(), commitrequest.AssignedEmits{CommitPos: commitrequest.CommitPos{}, Emits: []commitrequest.AssignedEmit{{Seq: 1}, {Seq: 2}, {Seq: 3}, {Seq: 4}}})
			},
			Record: func(commitrequest.Mark, func(context.Context, commitrequest.AssignedEmits) ([]byte, error)) error {
				return errors.New("unexpected CompleteEmitRecord variant")
			},
		})
		if !matched || callErr != nil {
			t.Fatalf("EmitCompletion = (matched=%v, err=%v), want (true, nil)", matched, callErr)
		}
		if &finCausedBy[0] != &derived[0] {
			t.Fatalf("CompleteEmits callback received a different caused_by backing array than buildStreamOps")
		}
		if got := tx.Account().Writes() - tx.events.bytes; got != int64(len(want)*4*causedByWireBytes) {
			t.Fatalf("caused_by delta = %d, want %d (events.bytes must hold base bytes only)", got, len(want)*4*causedByWireBytes)
		}
		var checked int
		for _, op := range ops {
			switch o := op.(type) {
			case commitrequest.StreamEmit:
				checked++
				if !reflect.DeepEqual(o.Event.CausedBy, want) || &o.Event.CausedBy[0] != &derived[0] {
					t.Fatalf("StreamEmit(%x) CausedBy = %x, want %x sharing derived backing array", o.Event.EventID, o.Event.CausedBy, want)
				}
			case commitrequest.OutboxEmit:
				checked++
				if !reflect.DeepEqual(o.Payload.CausedBy, want) || &o.Payload.CausedBy[0] != &derived[0] {
					t.Fatalf("OutboxEmit(%x) CausedBy = %x, want %x sharing derived backing array", o.Payload.EventID, o.Payload.CausedBy, want)
				}
			case commitrequest.ConsumerInsertDLQ:
				checked++
				if !reflect.DeepEqual(o.Event.CausedBy, want) || &o.Event.CausedBy[0] != &derived[0] {
					t.Fatalf("ConsumerInsertDLQ(%x) CausedBy = %x, want %x sharing derived backing array", o.Event.EventID, o.Event.CausedBy, want)
				}
			}
		}
		if checked != 4 {
			t.Fatalf("checked %d emit ops, want 4", checked)
		}
		// Underlying op structs in tx.events.ops must remain unmutated.
		for _, op := range tx.events.ops {
			switch o := op.(type) {
			case *opEmit:
				if len(o.event.CausedBy) != 0 {
					t.Fatalf("opEmit mutated with CausedBy = %x", o.event.CausedBy)
				}
			case *opEmitAsync:
				if len(o.event.CausedBy) != 0 {
					t.Fatalf("opEmitAsync mutated with CausedBy = %x", o.event.CausedBy)
				}
			case *opInsertDLQ:
				if len(o.insertDLQ.Event.CausedBy) != 0 {
					t.Fatalf("opInsertDLQ mutated with CausedBy = %x", o.insertDLQ.Event.CausedBy)
				}
			}
		}
	}

	t.Run("emits_before_settles", func(t *testing.T) { run(t, true) })
	t.Run("settles_before_emits", func(t *testing.T) { run(t, false) })
}

func TestCausedBySavepointRollback(t *testing.T) {
	t.Run("prior_settle_preserved_duplicate_and_new_rolled_back", func(t *testing.T) {
		tx, cat, kt, owner := newCausedByFixture(t)
		if err := tx.Settle(settleOf(0x01, 9, kt, commitrequest.SettleAck, 1)); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Emit(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{0x10}}, commitrequest.Schedule{}, 10); err != nil {
			t.Fatal(err)
		}
		preBytes := tx.Account().Writes()
		preEventsBytes := tx.events.bytes
		preSeen := maps.Clone(tx.events.caused.settledSeen)

		sp, err := tx.Savepoint()
		if err != nil {
			t.Fatal(err)
		}
		// Duplicate settle of 0x01 must NOT cause rollback to delete 0x01 from settledSeen.
		if err := tx.Settle(settleOf(0x01, 10, kt, commitrequest.SettleAck, 2)); err != nil {
			t.Fatal(err)
		}
		if err := tx.Settle(settleOf(0x02, 9, kt, commitrequest.SettleTerm, 3)); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Emit(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{0x11}}, commitrequest.Schedule{}, 10); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Trigger(4, "public.sch", qualifiedIdent("public.sch"), logentry.StreamEvent{EventID: [16]byte{0x12}, HasTick: true}, false, 10); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.EmitAsync(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), nameIdent("schema", "public"), nameIdent("object", "s"), kt, logentry.StreamEvent{EventID: [16]byte{0x13}, Payload: logentry.NewEventBytes([]byte("p"))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.InsertDeadLetter(owner, commitrequest.ConsumerInsertDLQ{Stream: 3, Consumer: 9, Event: logentry.StreamEvent{EventID: [16]byte{0x14}, HasTenant: true, TenantTypeID: typestest.TenantTypeID, Tenant: "acme"}}); err != nil {
			t.Fatal(err)
		}
		sp.Rollback()

		if err := tx.Recount(); err != nil {
			t.Fatal(err)
		}
		if tx.Account().Writes() != preBytes || tx.events.bytes != preEventsBytes {
			t.Fatalf("bytes after rollback = (%d, %d), want (%d, %d)", tx.Account().Writes(), tx.events.bytes, preBytes, preEventsBytes)
		}
		if !maps.Equal(tx.events.caused.settledSeen, preSeen) || tx.events.emits != 1 {
			t.Fatalf("tracker after rollback = %+v emits=%d, want seen=%v emits=1", tx.events.caused, tx.events.emits, preSeen)
		}
		want := [][16]byte{{0x01}}
		ops, _, _, derived, err := tx.buildStreamOps(tx.snaps.PostStep(), cat, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(derived, want) {
			t.Fatalf("derived caused_by after rollback = %x, want %x", derived, want)
		}
		// Settling 0x01 again must still be recognized as already seen (0 extra caused_by bytes).
		ack := settleOf(0x01, 11, kt, commitrequest.SettleAck, 4)
		ackSize, err := ack.MaxWrites()
		if err != nil {
			t.Fatal(err)
		}
		beforeDup := tx.Account().Writes()
		if err := tx.Settle(ack); err != nil {
			t.Fatal(err)
		}
		if delta := tx.Account().Writes() - beforeDup; delta != int64(ackSize) {
			t.Fatalf("duplicate settle of pre-savepoint event charged %d bytes, want %d (0 caused_by delta)", delta, ackSize)
		}
		if se := ops[1].(commitrequest.StreamEmit); !reflect.DeepEqual(se.Event.CausedBy, want) {
			t.Fatalf("StreamEmit CausedBy = %x, want %x", se.Event.CausedBy, want)
		}
	})

	t.Run("emit_before_rolled_back_settle_leaves_zero_residue", func(t *testing.T) {
		tx, cat, kt, _ := newCausedByFixture(t)
		if _, err := tx.Emit(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{0x10}}, commitrequest.Schedule{}, 10); err != nil {
			t.Fatal(err)
		}
		preBytes := tx.Account().Writes()

		sp, err := tx.Savepoint()
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Settle(settleOf(0x05, 9, kt, commitrequest.SettleAck, 1)); err != nil {
			t.Fatal(err)
		}
		if tx.Account().Writes() <= preBytes {
			t.Fatal("settle inside savepoint did not charge bytes")
		}
		sp.Rollback()

		if err := tx.Recount(); err != nil {
			t.Fatal(err)
		}
		if tx.Account().Writes() != preBytes || len(tx.events.caused.settledSeen) != 0 || tx.events.emits != 1 {
			t.Fatalf("after rollback: writes=%d/%d tracker=%+v emits=%d", tx.Account().Writes(), preBytes, tx.events.caused, tx.events.emits)
		}
		ops, _, _, derived, err := tx.buildStreamOps(tx.snaps.PostStep(), cat, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		if derived != nil {
			t.Fatalf("derived caused_by after rollback = %x, want nil", derived)
		}
		if se := ops[0].(commitrequest.StreamEmit); len(se.Event.CausedBy) != 0 {
			t.Fatalf("StreamEmit CausedBy = %x, want empty", se.Event.CausedBy)
		}
		// Re-settling 0x05 after rollback must treat it as newly distinct and charge 18 bytes.
		ack := settleOf(0x05, 9, kt, commitrequest.SettleAck, 2)
		ackSize, err := ack.MaxWrites()
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Settle(ack); err != nil {
			t.Fatal(err)
		}
		if delta := tx.Account().Writes() - preBytes; delta != int64(ackSize+causedByWireBytes) {
			t.Fatalf("re-settled event after rollback charged %d, want %d", delta, ackSize+causedByWireBytes)
		}
	})
}

func TestCausedByWritesMaxQuadraticAccounting(t *testing.T) {
	wantWritesLimit := func(t *testing.T, what string, err error) {
		t.Helper()
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != reasons.TxTooLarge {
			t.Fatalf("%s: err = %v, want TX_TOO_LARGE", what, err)
		}
		if lim, _ := e.Value(reasons.MetadataLimit); lim != "writes" {
			t.Fatalf("%s: limit metadata = %q, want writes", what, lim)
		}
	}

	const nSettles, nEmits = 100, 100
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	sampleSettle := settleOf(1, 9, kt, commitrequest.SettleAck, 1)
	settleBase, err := sampleSettle.MaxWrites()
	if err != nil {
		t.Fatal(err)
	}
	wantTotal := func(base int64) int64 {
		return base + int64(nSettles*nEmits*causedByWireBytes)
	}

	t.Run("settles_then_emits_exact_and_over", func(t *testing.T) {
		for _, over := range []int{0, 1} {
			tx := New(newSnapshot(7), &counter{}, request(t))
			var base int64
			for i := range nSettles {
				if err := tx.Settle(settleOf(byte(i+1), 9, kt, commitrequest.SettleAck, uint64(i+1))); err != nil {
					t.Fatal(err)
				}
				base += int64(settleBase)
			}
			// Duplicate settle adds only base bytes, zero caused_by bytes.
			if err := tx.Settle(settleOf(1, 10, kt, commitrequest.SettleAck, 999)); err != nil {
				t.Fatal(err)
			}
			base += int64(settleBase)

			for range nEmits - 1 {
				if _, err := tx.Emit(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{}, commitrequest.Schedule{}, 10); err != nil {
					t.Fatal(err)
				}
				base += 10
			}
			finalSize := int(int64(account.WritesMax) + int64(over) - (base + int64(nSettles*nEmits*causedByWireBytes)))
			_, err := tx.Emit(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{}, commitrequest.Schedule{}, finalSize)
			if over == 0 {
				if err != nil {
					t.Fatalf("exact fit Emit failed: %v", err)
				}
				if got := tx.Account().Writes(); got != wantTotal(base+int64(finalSize)) || got != account.WritesMax {
					t.Fatalf("Writes() = %d, want %d", got, account.WritesMax)
				}
				if err := tx.Recount(); err != nil {
					t.Fatal(err)
				}
				continue
			}
			wantWritesLimit(t, "emit over quadratic WritesMax", err)
			if tx.events.emits != nEmits-1 || len(tx.events.ops) != nSettles+1+nEmits-1 {
				t.Fatalf("failed emit mutated state: emits=%d ops=%d", tx.events.emits, len(tx.events.ops))
			}
		}
	})

	t.Run("emits_then_settles_exact_and_over", func(t *testing.T) {
		for _, over := range []int{0, 1} {
			tx := New(newSnapshot(7), &counter{}, request(t))
			var base int64
			for range nEmits {
				if _, err := tx.Emit(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{}, commitrequest.Schedule{}, 10); err != nil {
					t.Fatal(err)
				}
				base += 10
			}
			for i := range nSettles - 1 {
				if err := tx.Settle(settleOf(byte(i+1), 9, kt, commitrequest.SettleAck, uint64(i+1))); err != nil {
					t.Fatal(err)
				}
				base += int64(settleBase)
			}
			pad := int(int64(account.WritesMax) + int64(over) - (base + int64(settleBase) + int64(nSettles*nEmits*causedByWireBytes)))
			if err := tx.Put([]byte("p"), make([]byte, pad-1)); err != nil {
				t.Fatal(err)
			}
			base += int64(pad)
			err := tx.Settle(settleOf(byte(nSettles), 9, kt, commitrequest.SettleAck, uint64(nSettles)))
			if over == 0 {
				if err != nil {
					t.Fatalf("exact fit Settle failed: %v", err)
				}
				if got := tx.Account().Writes(); got != account.WritesMax {
					t.Fatalf("Writes() = %d, want %d", got, account.WritesMax)
				}
				if err := tx.Recount(); err != nil {
					t.Fatal(err)
				}
				continue
			}
			wantWritesLimit(t, "settle over quadratic WritesMax", err)
			if len(tx.events.caused.settledSeen) != nSettles-1 {
				t.Fatalf("failed settle mutated tracker: %+v", tx.events.caused)
			}
		}
	})

	t.Run("all_emit_paths_charge_caused_by", func(t *testing.T) {
		tx, _, kt, owner := newCausedByFixture(t)
		const settled = 5
		for i := range settled {
			if err := tx.Settle(settleOf(byte(i+1), 9, kt, commitrequest.SettleAck, uint64(i+1))); err != nil {
				t.Fatal(err)
			}
		}
		extra := int64(settled * causedByWireBytes)

		before := tx.Account().Writes()
		if _, err := tx.Trigger(4, "public.sch", qualifiedIdent("public.sch"), logentry.StreamEvent{EventID: [16]byte{0x21}, HasTick: true}, false, 12); err != nil {
			t.Fatal(err)
		}
		if got := tx.Account().Writes() - before; got != 12+extra {
			t.Fatalf("Trigger charged %d, want %d", got, 12+extra)
		}

		dlqOp := commitrequest.ConsumerInsertDLQ{Stream: 3, Consumer: 9, Event: logentry.StreamEvent{EventID: [16]byte{0x22}, HasTenant: true, TenantTypeID: typestest.TenantTypeID, Tenant: "acme"}}
		dlqBase, err := dlqOp.MaxWrites()
		if err != nil {
			t.Fatal(err)
		}
		before = tx.Account().Writes()
		if _, err := tx.InsertDeadLetter(owner, dlqOp); err != nil {
			t.Fatal(err)
		}
		if got := tx.Account().Writes() - before; got != int64(dlqBase)+extra {
			t.Fatalf("InsertDeadLetter charged %d, want %d", got, int64(dlqBase)+extra)
		}

		ev := logentry.StreamEvent{EventID: [16]byte{0x23}, Payload: logentry.NewEventBytes([]byte("p"))}
		obEmit := outboxEmit(&opEmitAsync{stream: 3, objectKind: catalog.KindStream, event: ev, src: KeyTenant(tenant.Key{}), dst: kt, schemaIdent: nameIdent("schema", "public"), objectIdent: nameIdent("object", "s")}, 0)
		obBase, err := obEmit.MaxWrites(KeyTenant(tenant.Key{}))
		if err != nil {
			t.Fatal(err)
		}
		before = tx.Account().Writes()
		if _, err := tx.EmitAsync(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), nameIdent("schema", "public"), nameIdent("object", "s"), kt, ev); err != nil {
			t.Fatal(err)
		}
		if got := tx.Account().Writes() - before; got != int64(obBase)+extra {
			t.Fatalf("EmitAsync charged %d, want %d", got, int64(obBase)+extra)
		}
		if err := tx.Recount(); err != nil {
			t.Fatal(err)
		}
		// Dropping one 18-byte caused_by charge must be caught by Recount.
		tx.Account().UnwriteOfSize(nil, causedByWireBytes)
		if err := tx.Recount(); err == nil {
			t.Fatal("Recount passed after dropping 18-byte caused_by charge")
		}
	})
}

func TestCausedByChargeClampsWithoutOverflow(t *testing.T) {
	const overLimit = account.WritesMax + 1
	cases := []struct {
		name       string
		base       int
		otherCount int
		want       int
	}{
		{"exact_writes_max", account.WritesMax - causedByWireBytes, 1, account.WritesMax},
		{"one_over_writes_max", account.WritesMax - causedByWireBytes + 1, 1, overLimit},
		{"zero_other_keeps_base", 123, 0, 123},
		{"max_int_other_clamps", 10, math.MaxInt, overLimit},
		{"max_int_base_clamps", math.MaxInt, 1, overLimit},
		{"max_int_base_zero_other_clamps", math.MaxInt, 0, overLimit},
	}
	for _, tc := range cases {
		if got := causedByCharge(tc.base, tc.otherCount); got != tc.want {
			t.Errorf("%s: causedByCharge(%d, %d) = %d, want %d", tc.name, tc.base, tc.otherCount, got, tc.want)
		}
	}

	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	for _, name := range []string{"settle_max_int_emits", "emit_max_int_base"} {
		t.Run(name, func(t *testing.T) {
			tx := New(newSnapshot(7), &counter{}, request(t))
			if err := tx.Put([]byte("k"), []byte("v")); err != nil {
				t.Fatal(err)
			}
			var err error
			if name == "settle_max_int_emits" {
				err = tx.events.caused.chargeSettle(tx.acct, tx.sp, settleOf(1, 9, kt, commitrequest.SettleAck, 1), 10, math.MaxInt)
			} else {
				err = tx.events.caused.chargeEmit(tx.acct, math.MaxInt)
			}
			e, ok := errors.AsType[*dberr.Error](err)
			if !ok || e.Reason() != reasons.TxTooLarge {
				t.Fatalf("err = %v, want TX_TOO_LARGE", err)
			}
			if lim, _ := e.Value(reasons.MetadataLimit); lim != "writes" {
				t.Fatalf("limit metadata = %q, want writes", lim)
			}
			if got := tx.Account().Writes(); got != 2 {
				t.Fatalf("Writes() mutated to %d after rejected charge, want 2", got)
			}
		})
	}
}

func TestCausedByZeroAllocWithoutCausalSettles(t *testing.T) {
	tx, cat, _, _ := newCausedByFixture(t)
	if err := tx.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	view := tx.snaps.PostStep()
	var catReader catalog.Reader = cat
	allocs := testing.AllocsPerRun(100, func() {
		ops, _, _, cb, err := tx.buildStreamOps(view, catReader, 0, nil)
		if err != nil || ops != nil || cb != nil {
			t.Fatalf("unexpected result: ops=%v cb=%v err=%v", ops, cb, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("buildStreamOps with no stream ops allocated %v times, want 0", allocs)
	}

	if _, err := tx.Emit(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{1}}, commitrequest.Schedule{}, 10); err != nil {
		t.Fatal(err)
	}
	allocs = testing.AllocsPerRun(100, func() {
		if cb := tx.events.caused.derive(tx.events.ops); cb != nil {
			t.Fatalf("unexpected caused_by %x with no causal settlements", cb)
		}
	})
	if allocs != 0 {
		t.Fatalf("derive with no causal settlements allocated %v times, want 0", allocs)
	}
}
