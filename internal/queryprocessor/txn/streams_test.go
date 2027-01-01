package txn

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// The events of a transaction count in its writes: an event that takes the
// writes over their limit fails with TX_TOO_LARGE, the transaction fails,
// and it keeps no operation of the event. The account counts the events
// that it keeps.
func TestTheEventsOfATransactionCountInItsWrites(t *testing.T) {
	tx := New(newSnapshot(7), &counter{}, request(t))
	e := logentry.StreamEvent{}
	half := account.WritesMax / 2
	if got, err := tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), e, commitrequest.Schedule{}, half); err != nil || got != (Emitted{Index: 0}) {
		t.Fatalf("the first event = %+v, %v, want the index 0", got, err)
	}
	if got, err := tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), e, commitrequest.Schedule{}, half); err != nil || got != (Emitted{Index: 1}) {
		t.Fatalf("the second event = %+v, %v, want the index 1", got, err)
	}
	if err := tx.Recount(); err != nil {
		t.Errorf("after two events: %v", err)
	}
	_, err := tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), e, commitrequest.Schedule{}, 1)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.TxTooLarge {
		t.Fatalf("an event over the limit = %v, want TX_TOO_LARGE", err)
	}
	if tx.Emits() != 2 {
		t.Errorf("the transaction has %d events, want the 2 under the limit", tx.Emits())
	}
	if err := tx.CheckLive(); err == nil {
		t.Error("the transaction did not fail")
	}
}

// A read of the events of a Stream, of one tenant or of every tenant, has the
// kind stream_event and the ID of the Stream as its object, so that the
// reads of a request say which Streams they read.
func TestAReadOfTheEventsOfAStreamNamesTheStream(t *testing.T) {
	const stream = 0x1234
	bySeq, err := streamkey.StreamBySeqSpan(stream, keyspace.ForTenant(typestest.TenantTypeID, "tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	name, err := streamkey.StreamSchedByNameKey(stream, keyspace.NoTenant(), "n")
	if err != nil {
		t.Fatal(err)
	}
	every := streamkey.StreamEventGroupSpan(stream)
	for _, r := range []Read{
		spanRead(0, 0, bySeq.Start, bySeq.End),
		spanRead(0, 0, every.Start, every.End),
		pointRead(0, 0, name),
	} {
		if r.Kind != keys.StreamEvent || r.Object != stream {
			t.Errorf("the read of %x has the kind %s and the object %d, want stream_event and %d", r.Lower, r.Kind.Name(), r.Object, stream)
		}
	}
	if r := spanRead(0, 0, keys.StreamEvent.Tag(), keys.StreamEvent.End()); r.Object != 0 {
		t.Errorf("the read of every Stream has the object %d, want 0", r.Object)
	}
}

// scheduled returns the schedule of an event that becomes visible 1 µs after
// the commit, with the token token, which ignores a conflict of its name
// when ignore is true.
func scheduled(token uint64, ignore bool) commitrequest.Schedule {
	conflict := commitrequest.NameConflictFail
	if ignore {
		conflict = commitrequest.NameConflictIgnore
	}
	return commitrequest.Schedule{Kind: commitrequest.ScheduleAfter, AfterMicros: 1, Token: token, NameConflict: conflict}
}

// An EMIT finds a name taken when the scheduled event of the snapshot with
// the name, or an earlier event of its transaction with the name, holds it,
// and a CANCEL of the transaction releases the name of the event that it
// names. A taken name fails with NAMED_EVENT_EXISTS, or the transaction
// ignores the event, and keeps no operation of it. The check reads the key
// of the name, named as the read of an event name of the Stream, once for
// each EMIT that the events of the transaction do not decide. The receipt of an event holds its Stream, its
// ID, and its token.
func TestANameIsTakenAsTheTransactionSeesIt(t *testing.T) {
	const stream = 1
	key, err := streamkey.StreamSchedByNameKey(stream, keyspace.NoTenant(), "held")
	if err != nil {
		t.Fatal(err)
	}
	held := [16]byte{0xff}
	tx := New(newSnapshot(7, string(key), string(streamkey.EncodeStreamEventIDValue(held))), &counter{}, request(t))
	emit := func(name string, id byte, ignore bool) (Emitted, error) {
		e := logentry.StreamEvent{EventID: [16]byte{id}, HasName: true, Name: logentry.NewEventText(name)}
		return tx.Emit(stream, catalog.KindStream, "public.s", qualifiedIdent("public.s"), e, scheduled(uint64(id), ignore), 10)
	}
	exists := func(what string, err error) {
		t.Helper()
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.NamedEventExists {
			t.Errorf("%s = %v, want NAMED_EVENT_EXISTS", what, err)
		}
	}
	emitted := func(what string, got Emitted, err error, index int, id byte) {
		t.Helper()
		if err != nil || got.Ignored || got.Index != index {
			t.Fatalf("%s = %+v, %v, want the event %d", what, got, err, index)
		}
		r, err := streamkey.DecodeReceipt(got.Receipt)
		if err != nil || r != (streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: stream, EventID: [16]byte{id}, Token: streamkey.NewReceiptToken(uint64(id))}) {
			t.Errorf("%s has the receipt %+v, %v, want the receipt of the event %d", what, r, err, id)
		}
	}
	cancel := func(id [16]byte, token uint64) {
		t.Helper()
		target, err := commitrequest.NewReceiptTarget(commitrequest.ReceiptObjectStream, qualifiedIdent("public.s"))
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Cancel(streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: stream, EventID: id, Token: streamkey.NewReceiptToken(token)}, target); err != nil {
			t.Fatal(err)
		}
	}
	_, err = emit("held", 1, false)
	exists("the name of the snapshot", err)
	if got, err := emit("held", 1, true); err != nil || got != (Emitted{Ignored: true}) {
		t.Errorf("the name of the snapshot with the conflict ignored = %+v, %v, want Ignored", got, err)
	}
	cancel(held, 99)
	got, err := emit("held", 2, false)
	emitted("the name of a canceled event of the snapshot", got, err, 0, 2)
	_, err = emit("held", 3, false)
	exists("the name of an event of the transaction", err)
	cancel([16]byte{2}, 2)
	got, err = emit("held", 4, false)
	emitted("the name of a canceled event of the transaction", got, err, 1, 4)
	got, err = emit("free", 5, false)
	emitted("a free name", got, err, 2, 5)
	if tx.Emits() != 3 {
		t.Errorf("the transaction has %d events, want 3", tx.Emits())
	}
	reads := 0
	want := catalog.ReadName{ObjectType: catalog.ObjectStream, Schema: "public", Object: "s", FullIdent: qualifiedIdent("public.s"), KeyType: KeyTypeEventName}
	for _, r := range tx.Reads() {
		if name, ok := tx.occ.reads.named(r); r.Kind != keys.StreamEvent || r.Object != stream || !ok || !reflect.DeepEqual(name, want) {
			t.Errorf("the read of %x has the kind %s, the object %d, and the name %+v, want a read of an event name of the Stream", r.Lower, r.Kind.Name(), r.Object, name)
		}
		reads++
	}
	// The EMITs of the events 1, 1, 2, 4, and 5 read the key of their
	// name; the one of the event 3 found the name of the event 2.
	if reads != 5 {
		t.Errorf("the transaction read %d keys, want 5", reads)
	}
	if err := tx.Recount(); err != nil {
		t.Error(err)
	}
	ops, _, err := tx.buildStreamOps(tx.snaps.PostStep(), catalog.Get(tx.snaps.PostStep().Get), 0, nil)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.ObjectNotFound {
		t.Fatalf("the operations of events of a Stream that the catalog does not have = %v, %v, want OBJECT_NOT_FOUND", ops, err)
	}
}

// A CANCEL counts in the writes of its transaction, as an event does. The
// operations of the CANCELs need no definition of their Stream.
func TestTheCancelsOfATransaction(t *testing.T) {
	tx := New(newSnapshot(7), &counter{}, request(t))
	r := streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: 3, EventID: [16]byte{1}, Token: streamkey.NewReceiptToken(5), Tenant: keyspace.ForTenant(typestest.TenantTypeID, "acme")}
	target, err := commitrequest.NewReceiptTarget(commitrequest.ReceiptObjectStream, qualifiedIdent("public.s"))
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Cancel(r, target); err != nil {
		t.Fatal(err)
	}
	other := r
	other.Token = streamkey.NewReceiptToken(other.Token.Raw() + 1)
	if err := tx.Cancel(other, target); err != nil {
		t.Fatal(err)
	}
	if err := tx.Recount(); err != nil {
		t.Error(err)
	}
	ops, _, err := tx.buildStreamOps(tx.snaps.PostStep(), catalog.Get(tx.snaps.PostStep().Get), 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []commitrequest.StreamOp{
		commitrequest.StreamCancel{Stream: 3, Tenant: keyspace.ForTenant(ids.TenantTypeID(typestest.TenantTypeID), "acme"), EventID: [16]byte{1}, Token: 5, Target: target},
		commitrequest.StreamCancel{Stream: 3, Tenant: keyspace.ForTenant(ids.TenantTypeID(typestest.TenantTypeID), "acme"), EventID: [16]byte{1}, Token: 6, Target: target},
	}
	if len(ops) != len(want) || ops[0] != want[0] || ops[1] != want[1] {
		t.Errorf("the operations are %+v, want %+v", ops, want)
	}
	full := New(newSnapshot(7), &counter{}, request(t))
	if _, err := full.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{}, commitrequest.Schedule{}, account.WritesMax); err != nil {
		t.Fatal(err)
	}
	err = full.Cancel(r, target)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.TxTooLarge || len(full.events.ops) != 1 {
		t.Errorf("a CANCEL over the limit of the writes = %v with %d operations, want TX_TOO_LARGE and the one event", err, len(full.events.ops))
	}
}

// The transaction owns the scheduled-event name conflict decision, so
// buildStreamOps translates NameConflictIgnore on named events to
// NameConflictInvariant before any request reaches the Adjudicator.
func TestBuildStreamOpsTranslatesNameConflictIgnoreToInvariant(t *testing.T) {
	st := catalog.NewStream(1)
	raw, err := catalog.EncodeDescriptor(st)
	if err != nil {
		t.Fatal(err)
	}
	tx := New(newSnapshot(7, string(catalog.DescriptorKey(1)), string(raw)), &counter{}, request(t))
	if _, err := tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{1}, HasName: true, Name: logentry.NewEventText("ignored-ok")}, scheduled(1, true), 10); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{2}, HasName: true, Name: logentry.NewEventText("fail-ok")}, scheduled(2, false), 10); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{3}}, scheduled(3, true), 10); err != nil {
		t.Fatal(err)
	}
	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request = (%v, %v)", failure, err)
	}
	if len(req.StreamOps) != 3 {
		t.Fatalf("StreamOps len = %d, want 3", len(req.StreamOps))
	}
	wantConflicts := []commitrequest.NameConflict{
		commitrequest.NameConflictInvariant,
		commitrequest.NameConflictFail,
		commitrequest.NameConflictIgnore,
	}
	for i, want := range wantConflicts {
		em, ok := req.StreamOps[i].(commitrequest.StreamEmit)
		if !ok {
			t.Fatalf("StreamOps[%d] = %T, want StreamEmit", i, req.StreamOps[i])
		}
		if em.Schedule.NameConflict != want {
			t.Errorf("StreamOps[%d].Schedule.NameConflict = %d, want %d", i, em.Schedule.NameConflict, want)
		}
	}
	if req.EmitCompletion.IsSome() || req.Finalize != nil {
		t.Fatalf("plain EMIT without CompleteEmits set EmitCompletion=%v Finalize=%v, want none", req.EmitCompletion.IsSome(), req.Finalize != nil)
	}
	again, err := tx.BuildAgain(req, newSnapshot(8, string(catalog.DescriptorKey(1)), string(raw)), catalog.NewVersions().Take(2), noopEventBuilder{})
	if err != nil {
		t.Fatalf("BuildAgain: %v", err)
	}
	em0, ok := again.StreamOps[0].(commitrequest.StreamEmit)
	if !ok || em0.Schedule.NameConflict != commitrequest.NameConflictInvariant {
		t.Fatalf("BuildAgain StreamOps[0] = %#v, want NameConflictInvariant", again.StreamOps[0])
	}
}

type noopEventBuilder struct{ Builder }

func TestEmitCompletionAttachmentRules(t *testing.T) {
	st := catalog.NewStream(1)
	raw, err := catalog.EncodeDescriptor(st)
	if err != nil {
		t.Fatal(err)
	}
	recMark := commitrequest.Mark{Key: []byte("\x05\x00k"), Value: commitrequest.MarkCommitPos, Suffix: []byte("pre")}

	t.Run("keyed_emit_without_CompleteEmits_uses_Marks", func(t *testing.T) {
		tx := New(newSnapshot(7, string(catalog.DescriptorKey(1)), string(raw)), &counter{}, request(t))
		if _, err := tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{1}}, commitrequest.Schedule{}, 10); err != nil {
			t.Fatal(err)
		}
		if err := tx.Record(recMark); err != nil {
			t.Fatal(err)
		}
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request = (%v, %v)", failure, err)
		}
		if req.EmitCompletion.IsSome() || req.Finalize != nil {
			t.Fatalf("EmitCompletion=%v Finalize=%v, want none", req.EmitCompletion.IsSome(), req.Finalize != nil)
		}
		if len(req.Marks) != 1 || string(req.Marks[0].Key) != string(recMark.Key) {
			t.Fatalf("Marks = %+v, want [%+v]", req.Marks, recMark)
		}
		if len(req.Writes) != 1 || string(req.Writes[0].Lower) != string(recMark.Key) {
			t.Fatalf("Writes = %+v, want point(%q)", req.Writes, recMark.Key)
		}
	})

	t.Run("unkeyed_emit_with_CompleteEmits_uses_CompleteEmitResults", func(t *testing.T) {
		tx := New(newSnapshot(7, string(catalog.DescriptorKey(1)), string(raw)), &counter{}, request(t))
		if _, err := tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{1}}, commitrequest.Schedule{}, 10); err != nil {
			t.Fatal(err)
		}
		var called bool
		tx.CompleteEmits(func(context.Context, commitrequest.AssignedEmits, [][16]byte) error {
			called = true
			return nil
		}, nil)
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request = (%v, %v)", failure, err)
		}
		ec, ok := req.EmitCompletion.Get()
		if !ok {
			t.Fatal("EmitCompletion = None, want CompleteEmitResults")
		}
		callErr, matched := ec.Match(commitrequest.EmitCompletionCases[error]{
			Results: func(fn func(context.Context, commitrequest.AssignedEmits) error) error {
				return fn(t.Context(), commitrequest.AssignedEmits{CommitPos: commitrequest.CommitPos{}, Emits: nil})
			},
			Record: func(commitrequest.Mark, func(context.Context, commitrequest.AssignedEmits) ([]byte, error)) error {
				return errors.New("unexpected CompleteEmitRecord")
			},
		})
		if !matched || callErr != nil || !called {
			t.Fatalf("matched=%v err=%v called=%v, want true/nil/true", matched, callErr, called)
		}
	})

	t.Run("keyed_emit_with_CompleteEmits_uses_CompleteEmitRecord", func(t *testing.T) {
		tx := New(newSnapshot(7, string(catalog.DescriptorKey(1)), string(raw)), &counter{}, request(t))
		if _, err := tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{1}}, commitrequest.Schedule{}, 10); err != nil {
			t.Fatal(err)
		}
		if err := tx.Record(recMark); err != nil {
			t.Fatal(err)
		}
		var called bool
		tx.CompleteEmits(func(context.Context, commitrequest.AssignedEmits, [][16]byte) error {
			called = true
			return nil
		}, func() ([]byte, error) {
			return []byte("post"), nil
		})
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request = (%v, %v)", failure, err)
		}
		if len(req.Marks) != 0 {
			t.Fatalf("Marks = %+v, want empty when CompleteEmitRecord is used", req.Marks)
		}
		if len(req.Writes) != 1 || string(req.Writes[0].Lower) != string(recMark.Key) {
			t.Fatalf("Writes = %+v, want point(%q)", req.Writes, recMark.Key)
		}
		ec, ok := req.EmitCompletion.Get()
		if !ok {
			t.Fatal("EmitCompletion = None, want CompleteEmitRecord")
		}
		got, matched := ec.Match(commitrequest.EmitCompletionCases[string]{
			Results: func(func(context.Context, commitrequest.AssignedEmits) error) string { return "results" },
			Record: func(m commitrequest.Mark, fn func(context.Context, commitrequest.AssignedEmits) ([]byte, error)) string {
				b, rerr := fn(t.Context(), commitrequest.AssignedEmits{CommitPos: commitrequest.CommitPos{}, Emits: nil})
				if rerr != nil || string(m.Key) != string(recMark.Key) {
					return fmt.Sprintf("err=%v key=%q", rerr, m.Key)
				}
				return string(b)
			},
		})
		if !matched || !called || got != "post" {
			t.Fatalf("matched=%v called=%v got=%q, want true/true/post", matched, called, got)
		}
	})

	t.Run("non_emitting_op_with_CompleteEmits_leaves_EmitCompletion_none", func(t *testing.T) {
		target, err := commitrequest.NewReceiptTarget(commitrequest.ReceiptObjectStream, qualifiedIdent("public.s"))
		if err != nil {
			t.Fatal(err)
		}
		cancelReceipt := streamkey.Receipt{
			Kind:     streamkey.ReceiptScheduled,
			ObjectID: 1,
			EventID:  [16]byte{7},
			Token:    streamkey.NewReceiptToken(1),
		}
		for _, tc := range []struct {
			name  string
			keyed bool
		}{
			{name: "unkeyed", keyed: false},
			{name: "keyed", keyed: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tx := New(newSnapshot(7, string(catalog.DescriptorKey(1)), string(raw)), &counter{}, request(t))
				if err := tx.Cancel(cancelReceipt, target); err != nil {
					t.Fatal(err)
				}
				if tc.keyed {
					if err := tx.Record(recMark); err != nil {
						t.Fatal(err)
					}
				}
				tx.CompleteEmits(func(context.Context, commitrequest.AssignedEmits, [][16]byte) error {
					return errors.New("unexpected completion call")
				}, nil)
				req, failure, err := tx.Request()
				if err != nil || failure != nil {
					t.Fatalf("Request = (%v, %v)", failure, err)
				}
				if req.EmitCompletion.IsSome() {
					t.Fatalf("EmitCompletion = Some, want None when no StreamOp assigns an emit (ops=%+v)", req.StreamOps)
				}
				if tc.keyed {
					if len(req.Marks) != 1 || string(req.Marks[0].Key) != string(recMark.Key) {
						t.Fatalf("Marks = %+v, want [%+v]", req.Marks, recMark)
					}
					if len(req.Writes) != 1 || string(req.Writes[0].Lower) != string(recMark.Key) {
						t.Fatalf("Writes = %+v, want point(%q)", req.Writes, recMark.Key)
					}
				} else if len(req.Marks) != 0 {
					t.Fatalf("Marks = %+v, want empty", req.Marks)
				}
			})
		}
	})

	t.Run("missing_complete_callback_rejected_by_Request", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			emit  bool
			keyed bool
		}{
			{name: "record_only", emit: false, keyed: true},
			{name: "unkeyed_emit", emit: true, keyed: false},
			{name: "keyed_emit", emit: true, keyed: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tx := New(newSnapshot(7, string(catalog.DescriptorKey(1)), string(raw)), &counter{}, request(t))
				if tc.emit {
					if _, err := tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{1}}, commitrequest.Schedule{}, 10); err != nil {
						t.Fatal(err)
					}
				}
				if tc.keyed {
					if err := tx.Record(recMark); err != nil {
						t.Fatal(err)
					}
				}
				tx.CompleteEmits(nil, nil)
				_, _, err := tx.Request()
				if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.Internal {
					t.Fatalf("Request() err = %v, want INTERNAL *dberr.Error", err)
				}
			})
		}
	})

	t.Run("keyed_emit_with_missing_response_callback_rejected_by_Request", func(t *testing.T) {
		tx := New(newSnapshot(7, string(catalog.DescriptorKey(1)), string(raw)), &counter{}, request(t))
		if _, err := tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{1}}, commitrequest.Schedule{}, 10); err != nil {
			t.Fatal(err)
		}
		if err := tx.Record(recMark); err != nil {
			t.Fatal(err)
		}
		tx.CompleteEmits(func(context.Context, commitrequest.AssignedEmits, [][16]byte) error {
			return nil
		}, nil)
		_, _, err := tx.Request()
		if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.Internal {
			t.Fatalf("Request() err = %v, want INTERNAL *dberr.Error", err)
		}
	})
}

// An event of the transaction holds its name only when it can still be
// scheduled at the commit. The commit time is not before the transaction
// time, so an event whose VISIBLE AT is not after the transaction time, or
// whose VISIBLE AFTER is 0 or less, is visible at the commit, and a later
// EMIT of the transaction finds its name free.
func TestOnlyAnEventThatCanStayScheduledHoldsItsName(t *testing.T) {
	tx := New(newSnapshot(7), &counter{}, request(t))
	now := tx.Time().UnixMicro()
	for i, c := range []struct {
		sch   commitrequest.Schedule
		holds bool
	}{
		{commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: ids.EpochMicros(now - 1)}, false},
		{commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: ids.EpochMicros(now)}, false},
		{commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: ids.EpochMicros(now + 1)}, true},
		{commitrequest.Schedule{Kind: commitrequest.ScheduleAfter, AfterMicros: -1}, false},
		{commitrequest.Schedule{Kind: commitrequest.ScheduleAfter}, false},
		{commitrequest.Schedule{Kind: commitrequest.ScheduleAfter, AfterMicros: 1}, true},
	} {
		name := fmt.Sprintf("n%d", i)
		if _, err := tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{byte(2 * i)}, HasName: true, Name: logentry.NewEventText(name)}, c.sch, 10); err != nil {
			t.Fatal(err)
		}
		got, err := tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{EventID: [16]byte{byte(2*i + 1)}, HasName: true, Name: logentry.NewEventText(name)}, scheduled(1, true), 10)
		if err != nil || got.Ignored != c.holds {
			t.Errorf("an EMIT of the name of an event with the schedule %+v = %+v, %v, want Ignored %t", c.sch, got, err, c.holds)
		}
	}
}

// eventSnapshot is a memSnapshot that holds events.
type eventSnapshot struct {
	*memSnapshot
	events map[logentry.StreamID]map[uint64][]byte
}

func (s eventSnapshot) StreamEvent(id logentry.StreamID, pos uint64) ([]byte, error) {
	if e, ok := s.events[id][pos]; ok {
		return e, nil
	}
	return nil, fmt.Errorf("no event at position %d of stream %d", pos, id)
}

// StreamEventAt reads the event of the Stream at the position on the
// snapshot of the transaction, which reads one shard, and fails at once
// after the transaction failed.
func TestStreamEventAtReadsTheEventOfTheSnapshot(t *testing.T) {
	snap := eventSnapshot{memSnapshot: newSnapshot(7), events: map[logentry.StreamID]map[uint64][]byte{3: {5: []byte("e")}}}
	tx := New(snap, &counter{}, request(t))
	key, err := consumerkey.ConsumerDLQByIDKey(9, keyspace.ForTenant(typestest.TenantTypeID, "a"), [16]byte{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := tx.StreamEventAt(3, key, 5); err != nil || string(got) != "e" {
		t.Fatalf("StreamEventAt = %q, %v, want the event", got, err)
	}
	if _, err := tx.StreamEventAt(3, key, 6); err == nil {
		t.Fatal("StreamEventAt of a position with no event returned no error")
	}
	_, _ = tx.Emit(1, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{}, commitrequest.Schedule{}, account.WritesMax+1)
	if _, err := tx.StreamEventAt(3, key, 5); err == nil {
		t.Fatal("StreamEventAt after the transaction failed returned no error")
	}
}
