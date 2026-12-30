package check

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/schedulecheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const dlqTestConsumer = 77

func dlqTestConsumerDef(id catalog.ObjectID) *catalog.Consumer {
	return &catalog.Consumer{
		ID:                   id,
		Start:                catalog.StartEarliest{},
		DeliveryPolicy:       catalog.DeliveryPolicy{AckWait: ids.DurationMicros(1e6), MaxDeliver: 3, MaxDefer: catalog.ConsumerMaxDeferDefault, DeadLetterMaxSize: opt.Some[uint64](1 << 20)},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
	}
}

func dlqTestEventID(n byte) [16]byte { return [16]byte{0: 1, 15: n} }

func dlqTestEvent(n byte) consumerkey.ConsumerEvent {
	return consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(n), Size: 100}, Seq: ids.StreamSeq(n), VisibleAt: ids.EpochMicros(n)}
}

func dlqTestTenant(tn string) keyspace.Tenant {
	return keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn)
}

func dlqTestEventBytes(typ, payload string) []byte {
	data, err := codec.EncodeEventColumns(workload.EventDecodeColumns, []types.Value{types.StringValue(typ), types.BytesValue(payload)})
	if err != nil {
		panic(err)
	}
	return data
}

func dlqTestEventSchema() catalog.EventSchema {
	return catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: slices.Clone(workload.EventDecodeColumns), MaxColumnID: 3}}
}

func dlqTestOp(t *testing.T, id, n int) history.Op {
	t.Helper()
	workload.ConsumerSpecs = append(workload.ConsumerSpecs, workload.ConsumerSpec{Name: "c_test", Stream: "ev_test"})
	t.Cleanup(func() { workload.ConsumerSpecs = workload.ConsumerSpecs[:len(workload.ConsumerSpecs)-1] })
	return history.Op{ID: id, Request: &history.Request{Tenant: opt.Some("a"), Body: history.ExecuteTxRequest{Steps: []history.Step{
		{SQL: "INSERT INTO dead_letters(c_test) (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue("t"), history.BytesValue(fmt.Appendf(nil, "e%d.0;", n))}},
	}}}, Outcome: history.OK}
}

func dlqTestRedriveOp(id int, tn, sql string, count uint64) history.Op {
	return history.Op{
		ID: id, Request: &history.Request{Tenant: opt.Some(tn), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: sql}}}}, Outcome: history.OK,
		Response: &history.Response{Results: []history.StepResult{{ChangedCount: count}}},
	}
}

type dlqTestHarness struct {
	t   *testing.T
	c   *TxChecker
	lsn logentry.LSN
	now int64
}

func newDLQTestHarness(t *testing.T, ops ...history.Op) *dlqTestHarness {
	t.Helper()
	c := &TxChecker{
		ops:       ops,
		model:     txmodel.NewModel(sqlmodel.DefaultTenantLayout()),
		ddl:       ddlcheck.NewChecker(),
		probes:    probecheck.NewChecker(len(ops)),
		idem:      idempotency.NewTracker(len(ops)),
		streams:   streamcheck.NewChecker(),
		consumers: consumercheck.NewChecker(),
		fences:    fencecheck.NewChecker(sqlmodel.DefaultTenantLayout()),
		schedules: schedulecheck.NewChecker(),
		shardOf:   map[logentry.LSN]ids.ShardID{},
	}
	c.idem.Index().Group = make([]int, len(ops))
	for i := range ops {
		c.idem.Index().Group[i] = -1
	}
	if err := c.probes.ReadRequests(ops, c.idem.Index(), &c.findings, func(*history.Request, []syntax.Statement) (string, string) { return "", "" }); err != nil {
		t.Fatal(err)
	}
	if err := c.streams.Apply(c.streamEnv(), 0, -1, streamcheck.ApplyChanges{
		StreamNames: map[string]catalog.ObjectID{"ev_test": 1},
		Streams:     map[catalog.ObjectID]*catalog.Stream{1: {ID: 1, Schema: dlqTestEventSchema()}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.consumers.Apply(c.consumerEnv(), 0, -1, consumercheck.ApplyChanges{
		ConsumerNames: map[string]catalog.ObjectID{"c_test": dlqTestConsumer},
		Consumers:     map[catalog.ObjectID]*catalog.Consumer{dlqTestConsumer: dlqTestConsumerDef(dlqTestConsumer)},
	}); err != nil {
		t.Fatal(err)
	}
	return &dlqTestHarness{t: t, c: c, now: 10e6}
}

func (h *dlqTestHarness) dlq(tn string, n byte, size uint32, reason consumerkey.DeadLetterReason) logentry.TablePut {
	h.t.Helper()
	k, err := consumerkey.ConsumerDLQKey(dlqTestConsumer, dlqTestTenant(tn), ids.EpochMicros(h.now), dlqTestEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	ev := dlqTestEvent(n)
	ev.Size = size
	return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{Event: ev, Reason: reason, DeliverCount: 1})}
}

func (h *dlqTestHarness) delDLQ(tn string, n byte, deadAt int64) logentry.TableDelete {
	h.t.Helper()
	k, err := consumerkey.ConsumerDLQKey(dlqTestConsumer, dlqTestTenant(tn), ids.EpochMicros(deadAt), dlqTestEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TableDelete{Key: k}
}

func (h *dlqTestHarness) redriven(tn string, n byte, at int64, count uint64) logentry.TablePut {
	h.t.Helper()
	ev := dlqTestEvent(n)
	k, err := consumerkey.ConsumerPendingKey(dlqTestConsumer, dlqTestTenant(tn), consumerkey.BandInStream, consumerkey.ConsumerQueuePos{QueuedAt: ids.EpochMicros(at), EnqueueSeq: consumerkey.EnqueueSeq(ev.Seq)}, dlqTestEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev, RedriveCount: count, FromRedrive: true})}
}

func (h *dlqTestHarness) insertEntry(op int, n byte, more []logentry.Mutation, muts ...logentry.Mutation) {
	h.insertEntryBytes(op, n, dlqTestEventBytes("t", fmt.Sprintf("e%d.0;", n)), more, muts...)
}

func (h *dlqTestHarness) insertEntryBytes(op int, n byte, payload []byte, more []logentry.Mutation, muts ...logentry.Mutation) {
	h.t.Helper()
	e := logentry.StreamEvent{
		EventID: dlqTestEventID(n), Seq: ids.StreamSeq(n), EmittedAt: ids.EpochMicros(h.now), VisibleAt: ids.EpochMicros(h.now), HasTenant: true, TenantTypeID: ids.TenantTypeID(sqlmodel.TenantType), Tenant: "a",
		Payload: logentry.NewEventBytes(payload),
	}
	data, err := logentry.EncodeStreamEvent(e)
	if err != nil {
		h.t.Fatal(err)
	}
	events := append([]logentry.Mutation{logentry.StreamAppend{Stream: 1, Events: [][]byte{data}}}, more...)
	h.lsn++
	h.c.idem.RecordCommit(h.lsn, opt.Some(idempotency.NewCommitClock(time.UnixMicro(h.now), ids.StampOf(time.UnixMicro(h.now)))))
	h.c.shardOf[h.lsn] = shardA
	h.c.idem.RecordMarkerCommit(h.c.ops, h.lsn, op)
	if h.lsn == 1 {
		h.c.streams.ReadExtends(nil)
		h.c.consumers.ReadSettlements(h.c.historyIndex(), nil)
	}
	ch := txmodel.NewEntryChanges()
	ch.Events, ch.CState = events, muts
	if err := h.c.streams.Apply(h.c.streamEnv(), h.lsn, op, streamcheck.ApplyChanges{Events: ch.Events}); err != nil {
		h.t.Fatal(err)
	}
	if err := h.c.consumers.Apply(h.c.consumerEnv(), h.lsn, op, consumercheck.ApplyChanges{CState: ch.CState}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *dlqTestHarness) entry(op int, muts ...logentry.Mutation) {
	h.t.Helper()
	h.lsn++
	h.c.idem.RecordCommit(h.lsn, opt.Some(idempotency.NewCommitClock(time.UnixMicro(h.now), ids.StampOf(time.UnixMicro(h.now)))))
	h.c.shardOf[h.lsn] = shardA
	if op >= 0 {
		h.c.idem.RecordMarkerCommit(h.c.ops, h.lsn, op)
	}
	if err := h.c.consumers.Apply(h.c.consumerEnv(), h.lsn, op, consumercheck.ApplyChanges{CState: muts}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *dlqTestHarness) violations() []history.Violation {
	h.c.streams.CheckExtends(h.c.streamEnv())
	h.c.consumers.CheckEnds(h.c.consumerEnv())
	return h.c.findings.Violations()
}

func expectDLQViolationOnly(t *testing.T, vs []history.Violation, invariant, substr string) {
	t.Helper()
	if len(vs) == 0 {
		t.Fatalf("got no violations, want %s containing %q", invariant, substr)
	}
	var matched bool
	for _, v := range vs {
		if v.Invariant != invariant {
			t.Errorf("got unexpected violation %s: %s", v.Invariant, v.Message)
			continue
		}
		if strings.Contains(v.Message, substr) {
			matched = true
		}
	}
	if !matched {
		t.Errorf("got %v, want %s containing %q", vs, invariant, substr)
	}
}

// An event that INSERT INTO dead_letters() puts in a DLQ is not a part of
// its Stream: an entry that writes its key of the index by sequence number
// breaks TX-2.
func TestTheChecksOfTheConsumersReportAnInsertIntoTheDLQThatMakesTheEventVisible(t *testing.T) {
	for _, visible := range []bool{false, true} {
		h := newDLQTestHarness(t, dlqTestOp(t, 0, 1))
		var more []logentry.Mutation
		if visible {
			e := logentry.StreamEvent{EventID: dlqTestEventID(1), Seq: 1, EmittedAt: ids.EpochMicros(h.now), VisibleAt: ids.EpochMicros(h.now), HasTenant: true, TenantTypeID: ids.TenantTypeID(sqlmodel.TenantType), Tenant: "a", Payload: logentry.NewEventBytes(dlqTestEventBytes("t", "e1.0;"))}
			more = append(more, visiblePut(t, streamEventOf{1, e}, 0))
		}
		h.insertEntry(0, 1, more, h.dlq("a", 1, 100, consumerkey.DeadLetterTerm))
		vs := h.violations()
		if !visible && len(vs) > 0 {
			t.Errorf("the checks report %v for an INSERT INTO dead_letters() that keeps its event out of its Stream", vs)
		}
		if visible {
			expectDLQViolationOnly(t, vs, "TX-2", "puts the event e1.0 in the DLQ of c_test with INSERT INTO dead_letters(), and writes its key of the index of its Stream")
		}
	}
}

// An event that INSERT INTO dead_letters() puts in the DLQ of a Consumer
// does not come to another Consumer in the same entry (EV-3), whatever the
// order of the IDs of the Consumers.
func TestTheChecksOfTheConsumersReportASiblingOfAnInsertIntoTheDLQInItsEntry(t *testing.T) {
	const sibling = dlqTestConsumer - 7
	for _, deliver := range []bool{false, true} {
		h := newDLQTestHarness(t, dlqTestOp(t, 0, 1))
		if err := h.c.consumers.Apply(h.c.consumerEnv(), 0, -1, consumercheck.ApplyChanges{
			ConsumerNames: map[string]catalog.ObjectID{"c_sibling": sibling},
			Consumers:     map[catalog.ObjectID]*catalog.Consumer{sibling: dlqTestConsumerDef(sibling)},
		}); err != nil {
			t.Fatal(err)
		}
		muts := []logentry.Mutation{h.dlq("a", 1, 100, consumerkey.DeadLetterTerm)}
		if deliver {
			ev := dlqTestEvent(1)
			k, err := consumerkey.ConsumerPendingKey(sibling, dlqTestTenant("a"), consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev), dlqTestEventID(1))
			if err != nil {
				t.Fatal(err)
			}
			muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev})})
		}
		h.insertEntry(0, 1, nil, muts...)
		vs := h.violations()
		if !deliver && len(vs) > 0 {
			t.Errorf("the checks report %v for an INSERT INTO dead_letters() alone", vs)
		}
		if deliver {
			expectDLQViolationOnly(t, vs, "EV-3", "for the Consumer c_sibling, and INSERT INTO dead_letters() put the event in the DLQ of c_test alone")
		}
	}
}

// An event that INSERT INTO dead_letters() puts in a DLQ with a
// redrive_count keeps it, and a REDRIVE counts one more.
func TestTheChecksOfTheConsumersFollowTheRedriveCountOfAnInsertIntoTheDLQ(t *testing.T) {
	op := dlqTestOp(t, 0, 1)
	op.Request.Steps()[0] = history.Step{SQL: "INSERT INTO dead_letters(c_test) (type, payload, _redrive_count) VALUES ($p1, $p2, $p3)", Params: append(op.Request.Steps()[0].Params, history.Uint64Value(2))}
	h := newDLQTestHarness(t, op, dlqTestRedriveOp(1, "a", "REDRIVE FROM dead_letters(c_test)", 1))
	dlq := h.dlq("a", 1, 100, consumerkey.DeadLetterTerm)
	v, err := consumerkey.DecodeConsumerDeadLetter(dlq.Value)
	if err != nil {
		t.Fatal(err)
	}
	v.RedriveCount = 2
	dlq.Value = consumerkey.EncodeConsumerDeadLetter(v)
	dead := h.now
	h.insertEntry(0, 1, nil, dlq)
	h.now++
	h.entry(1, h.delDLQ("a", 1, dead), h.redriven("a", 1, h.now, 3))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks report %v for a REDRIVE of an event that an INSERT INTO dead_letters() put in the DLQ with a redrive_count", vs)
	}
}

// The DLQ deletes its oldest events when an event that INSERT INTO
// dead_letters() puts in it passes its dead_letter_max_bytes, and not
// otherwise.
func TestTheChecksOfTheConsumersTakeAnInsertIntoTheDLQThatPassesItsMaxSize(t *testing.T) {
	for _, size := range []uint32{600 << 10, 100} {
		emitOp := history.Op{ID: 1, Request: &history.Request{Tenant: opt.Some("a"), Body: history.ExecuteTxRequest{Steps: []history.Step{
			{SQL: "EMIT INTO ev_test (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue("t"), history.BytesValue([]byte("e1.0;"))}},
		}}}, Outcome: history.OK}
		h := newDLQTestHarness(t, dlqTestOp(t, 0, 2), emitOp)
		r, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptDelivery, ObjectID: dlqTestConsumer, EventID: dlqTestEventID(1), Token: streamkey.NewReceiptToken(11), Tenant: dlqTestTenant("a")})
		if err != nil {
			t.Fatal(err)
		}
		h.c.streams.ReadExtends([]history.ConsumeRecord{{
			Index: 0, Kind: history.ConsumeSettle, Consumer: "c_test",
			Settle: &history.SettleRecord{Actions: []history.Settlement{{Receipt: r, Action: history.SettleTerm}}, Outcome: history.OK, Reasons: []string{""}},
		}})
		h.c.consumers.ReadSettlements(h.c.historyIndex(), []history.ConsumeRecord{{
			Index: 0, Kind: history.ConsumeSettle, Consumer: "c_test",
			Settle: &history.SettleRecord{Actions: []history.Settlement{{Receipt: r, Action: history.SettleTerm}}, Outcome: history.OK, Reasons: []string{""}},
		}})
		ev1 := dlqTestEvent(1)
		ev1.Size = size
		pk, err := consumerkey.ConsumerPendingKey(dlqTestConsumer, dlqTestTenant("a"), consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev1), dlqTestEventID(1))
		if err != nil {
			t.Fatal(err)
		}
		ik, err := consumerkey.ConsumerInflightKey(dlqTestConsumer, dlqTestTenant("a"), dlqTestEventID(1))
		if err != nil {
			t.Fatal(err)
		}
		e1 := logentry.StreamEvent{EventID: dlqTestEventID(1), Seq: 1, EmittedAt: ids.EpochMicros(h.now), VisibleAt: ids.EpochMicros(h.now), HasTenant: true, TenantTypeID: ids.TenantTypeID(sqlmodel.TenantType), Tenant: "a", Payload: logentry.NewEventBytes(dlqTestEventBytes("t", "e1.0;"))}
		e1Data, err := logentry.EncodeStreamEvent(e1)
		if err != nil {
			t.Fatal(err)
		}
		h.lsn++
		h.c.idem.RecordCommit(h.lsn, opt.Some(idempotency.NewCommitClock(time.UnixMicro(h.now), ids.StampOf(time.UnixMicro(h.now)))))
		h.c.shardOf[h.lsn] = shardA
		ch1 := txmodel.NewEntryChanges()
		ch1.Events = []logentry.Mutation{logentry.StreamAppend{Stream: 1, Events: [][]byte{e1Data}}, visiblePut(t, streamEventOf{1, e1}, 0)}
		ch1.CState = []logentry.Mutation{logentry.TablePut{Key: pk, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev1})}}
		if err := h.c.streams.Apply(h.c.streamEnv(), h.lsn, 1, streamcheck.ApplyChanges{Events: ch1.Events}); err != nil {
			t.Fatal(err)
		}
		if err := h.c.consumers.Apply(h.c.consumerEnv(), h.lsn, 1, consumercheck.ApplyChanges{CState: ch1.CState}); err != nil {
			t.Fatal(err)
		}
		h.entry(-1,
			logentry.TableDelete{Key: pk},
			logentry.TablePut{Key: ik, Value: consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{Event: ev1, State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(h.now + 1e6), AckWaitMicros: 1e6, Token: 11, DeliverCount: 1})},
		)
		dead := h.now
		h.entry(-1, logentry.TableDelete{Key: ik}, h.dlq("a", 1, size, consumerkey.DeadLetterTerm))
		h.now++
		h.insertEntry(0, 2, nil, h.delDLQ("a", 1, dead), h.dlq("a", 2, size, consumerkey.DeadLetterTerm))
		vs := h.violations()
		if size > 100 && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a DLQ that an INSERT INTO dead_letters() passes", vs)
		}
		if size == 100 {
			expectDLQViolationOnly(t, vs, "EV-2", "no limit of the DLQ that it passes")
		}
	}
}

// An INSERT INTO dead_letters() puts its event in the DLQ with the values
// that its statement gives.
func TestTheChecksOfTheConsumersFollowAnInsertIntoTheDLQ(t *testing.T) {
	for _, reason := range []consumerkey.DeadLetterReason{consumerkey.DeadLetterTerm, consumerkey.DeadLetterMaxDeliver} {
		h := newDLQTestHarness(t, dlqTestOp(t, 0, 1))
		g, err := types.NullableOf(types.Of(types.String))
		if err != nil {
			t.Fatal(err)
		}
		schema := catalog.EventSchema{
			ColumnSchema: catalog.ColumnSchema{
				Columns: []catalog.Column{
					{ID: 1, Name: "g", Type: g}, {ID: 2, Name: "type", Type: types.Of(types.String)}, {ID: 3, Name: "payload", Type: types.Of(types.Bytes)},
				},
			},
		}
		if err := h.c.streams.Apply(h.c.streamEnv(), 0, -1, streamcheck.ApplyChanges{
			StreamNames: map[string]catalog.ObjectID{"ev_test": 1},
			Streams:     map[catalog.ObjectID]*catalog.Stream{1: {ID: 1, Schema: schema}},
		}); err != nil {
			t.Fatal(err)
		}
		payload, err := codec.EncodeEventColumns(schema.Columns, []types.Value{types.Null(), types.StringValue("t"), types.BytesValue("e1.0;")})
		if err != nil {
			t.Fatal(err)
		}
		h.insertEntryBytes(0, 1, payload, nil, h.dlq("a", 1, 100, reason))
		vs := h.violations()
		if reason == consumerkey.DeadLetterTerm && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for an INSERT INTO dead_letters() that keeps its values", vs)
		}
		if reason != consumerkey.DeadLetterTerm {
			expectDLQViolationOnly(t, vs, "TX-2", "with the reason MAX_DELIVER")
		}
	}
}

// An INSERT INTO dead_letters() with ON ROW ERROR SKIP skips each row whose
// _deliver_count is 0, with INVALID_VALUE, and puts the other rows in the
// DLQ, with VALUES and from unnest of a parameter: the checks agree with an
// answer that skips that row, and report an answer that writes it.
func TestDLQInsertsWithOnRowErrorSkipSkipTheRowsThatFail(t *testing.T) {
	c := &TxChecker{model: txmodel.NewModel(sqlmodel.DefaultTenantLayout()), ddl: ddlcheck.NewChecker(), streams: streamcheck.NewChecker(), consumers: consumercheck.NewChecker(), fences: fencecheck.NewChecker(sqlmodel.DefaultTenantLayout()), schedules: schedulecheck.NewChecker()}
	spec, ok := workload.ConsumerSpecOf(workload.CwFanName)
	if !ok {
		t.Fatalf("the load has no Consumer %s", workload.CwFanName)
	}
	if err := c.streams.Apply(c.streamEnv(), 0, -1, streamcheck.ApplyChanges{
		StreamNames: map[string]catalog.ObjectID{spec.Stream: 1},
		Streams:     map[catalog.ObjectID]*catalog.Stream{1: {ID: 1, Schema: dlqTestEventSchema()}},
	}); err != nil {
		t.Fatal(err)
	}
	job, b := history.StringValue(workload.CwJobType), func(s string) history.Value { return history.BytesValue([]byte(s)) }
	head := "INSERT INTO dead_letters(" + workload.CwFanName + ") (type, payload, _deliver_count) "
	for _, st := range []history.Step{
		{SQL: head + "VALUES ($p1, $p2, $p3), ($p4, $p5, $p6), ($p7, $p8, $p9) ON ROW ERROR SKIP RETURNING type", Params: []history.Value{
			job, b(workload.EventTag(1, 0)), history.Uint64Value(1), job, b(workload.EventTag(1, 1)), history.Uint64Value(0), job, b(workload.EventTag(1, 2)), history.Uint64Value(2),
		}},
		{SQL: head + "SELECT u.t, u.p, u.c FROM unnest($p1) AS u(t STRING, p BYTES, c UINT64) ON ROW ERROR SKIP RETURNING type", Params: []history.Value{history.ArrayValue(
			history.StructValue(job, b(workload.EventTag(1, 0)), history.Uint64Value(1)), history.StructValue(job, b(workload.EventTag(1, 1)), history.Uint64Value(0)), history.StructValue(job, b(workload.EventTag(1, 2)), history.Uint64Value(2)),
		)}},
	} {
		p, perr := syntax.Parse(st.SQL)
		if perr != nil {
			t.Fatal(perr)
		}
		out, err := c.consumers.DLQFails(c.consumerEnv(), p.Statement.(*syntax.Insert), st.Params, "a")
		if err != nil {
			t.Fatal(err)
		}
		good := history.StepResult{ChangedCount: 2, Rows: [][]history.Value{{job}, {job}}, ReturnedRowIndices: []uint32{0, 2}, RowErrors: []history.RowError{{RowIndex: 1, Reason: "INVALID_VALUE", Message: "the _deliver_count is 0"}}}
		if why := out.Diff(good); why != "" {
			t.Errorf("%s: the answer that skips the row 1 %s", st.SQL, why)
		}
		bad := history.StepResult{ChangedCount: 3, Rows: [][]history.Value{{job}, {job}, {job}}, ReturnedRowIndices: []uint32{0, 1, 2}}
		if why := out.Diff(bad); !strings.Contains(why, "writes the input row 1, which fails with INVALID_VALUE") {
			t.Errorf("%s: the answer that writes the row 1 gives %q, want a write of the input row 1, which fails with INVALID_VALUE", st.SQL, why)
		}
	}
}
