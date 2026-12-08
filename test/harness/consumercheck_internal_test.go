package harness

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The tests of the checks of the Consumers give the checks committed entries
// of the state of one Consumer that they write by hand, and the settlements
// of Settle that succeeded. Each test breaks one rule of a history that
// keeps them all, and expects the violation of the invariant of the rule.

// The Consumer of the tests and its definition.
const testConsumer uint64 = 77

func testConsumerDef() *catalog.Consumer {
	return &catalog.Consumer{
		ID: catalog.ObjectID(testConsumer), Filter: "#", StartAt: catalog.StartEarliest, MaxInflightPerTenant: 2,
		AckWaitMicros: 1e6, MaxDeliver: 3, HasDeadLetterMaxSize: true, DeadLetterMaxSize: 1 << 20,
	}
}

// consumerHistory is a history of the state of testConsumer that a test
// writes, one entry at a time, on shardA.
type consumerHistory struct {
	t   *testing.T
	c   *txChecker
	lsn logentry.LSN
	// now is the leader time of the next entry, in microseconds.
	now int64
}

func newConsumerHistory(t *testing.T, ops ...Op) *consumerHistory {
	c := &txChecker{
		ops: ops, model: newTxModel(), committed: map[int][]logentry.LSN{}, commitOp: map[logentry.LSN]int{}, shardOf: map[logentry.LSN]string{},
		leaderTime: map[logentry.LSN]time.Time{}, streams: newStreamChecker(), consumers: newConsumerChecker(), scenes: Scenes{},
	}
	for _, op := range ops {
		var stmts []syntax.Statement
		for _, s := range op.Request.Steps {
			p, err := syntax.Parse(s.SQL)
			if err != nil {
				t.Fatal(err)
			}
			stmts = append(stmts, p.Statement)
		}
		c.statements = append(c.statements, stmts)
	}
	c.consumers.defs[testConsumer] = testConsumerDef()
	c.consumers.names[testConsumer] = "c_test"
	return &consumerHistory{t: t, c: c, now: 10e6}
}

// settled records an action of Settle that succeeded on the delivery of
// receipt.
func (h *consumerHistory) settled(receipt, action string) {
	h.c.consumes = append(h.c.consumes, ConsumeRecord{Index: len(h.c.consumes), Kind: ConsumeSettle, Consumer: "c_test", Settle: &SettleRecord{
		Actions: []Settlement{{Receipt: receipt, Action: action}}, Outcome: OK, Reasons: []string{""},
	}})
}

// entry applies a committed entry of the batch of operation op, or of no
// batch for -1, with the mutations of the state of the Consumer muts.
func (h *consumerHistory) entry(op int, muts ...logentry.Mutation) {
	h.t.Helper()
	h.lsn++
	h.c.shardOf[h.lsn], h.c.leaderTime[h.lsn] = shardA, time.UnixMicro(h.now)
	if op >= 0 {
		h.c.committed[op] = append(h.c.committed[op], h.lsn)
		h.c.commitOp[h.lsn] = op
	}
	if h.lsn == 1 {
		h.c.readSettlements(h.c.consumes)
	}
	if err := h.c.applyConsumers(h.lsn, op, &entryChanges{cstate: muts}); err != nil {
		h.t.Fatal(err)
	}
}

// consumerEventID returns the event ID of the event n of a test.
func consumerEventID(n byte) [16]byte { return [16]byte{0: 1, 15: n} }

// testEvent is the event n of the tenant tn of a test, with the ordering
// key key, or none for "", visible at the time n.
func testEvent(n byte, key string) keyspace.ConsumerEvent {
	return keyspace.ConsumerEvent{StreamEventRef: keyspace.StreamEventRef{Pos: uint64(n), Size: 100}, Seq: uint64(n), VisibleAt: int64(n), Type: "t", HasOrderingKey: key != "", OrderingKey: key}
}

func tenantOfTest(tn string) keyspace.Tenant {
	if tn == "" {
		return keyspace.NoTenant()
	}
	return keyspace.ForTenant(tn)
}

// streamEvent makes the event n of the tenant tn with the ordering key key,
// as testEvent gives it, an event that the first entry appended to its
// Stream, and that the Stream holds as visible from that entry.
func (h *consumerHistory) streamEvent(tn string, n byte, key string) {
	id := consumerEventID(n)
	if h.c.streams.byID[id] != nil {
		return
	}
	ev := testEvent(n, key)
	h.c.streams.byID[id] = &committedEvent{
		event: logentry.StreamEvent{
			EventID: id, Seq: ev.Seq, VisibleAt: ev.VisibleAt, Type: ev.Type, HasTenant: tn != "", Tenant: tn,
			HasOrderingKey: key != "", OrderingKey: key, Payload: []byte(fmt.Sprintf("e%d.0;", n)),
		},
		lsn: 1, heldAt: 1,
	}
}

func (h *consumerHistory) pending(tn string, n byte, key string) logentry.TablePut {
	h.t.Helper()
	h.streamEvent(tn, n, key)
	ev := testEvent(n, key)
	k, err := keyspace.ConsumerPendingKey(testConsumer, tenantOfTest(tn), keyspace.VisibleQueuePos(ev), consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: keyspace.EncodeConsumerPending(keyspace.ConsumerPending{Event: ev})}
}

func (h *consumerHistory) delPending(tn string, n byte) logentry.TableDelete {
	h.t.Helper()
	ev := testEvent(n, "")
	k, err := keyspace.ConsumerPendingKey(testConsumer, tenantOfTest(tn), keyspace.VisibleQueuePos(ev), consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TableDelete{Key: k}
}

// inflight returns the write of the delivery count of the event n of the
// tenant tn with the token token, due at dueAt, waiting for a redelivery
// with retry.
func (h *consumerHistory) inflight(tn string, n byte, key string, count uint64, token uint64, dueAt int64, retry bool) logentry.TablePut {
	h.t.Helper()
	h.streamEvent(tn, n, key)
	k, err := keyspace.ConsumerInflightKey(testConsumer, tenantOfTest(tn), consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	f := keyspace.ConsumerInflight{Event: testEvent(n, key), DueAt: dueAt, RetryWaiting: retry, AckWaitMicros: 1e6, Token: token, DeliverCount: count}
	return logentry.TablePut{Key: k, Value: keyspace.EncodeConsumerInflight(f)}
}

func (h *consumerHistory) delInflight(tn string, n byte) logentry.TableDelete {
	h.t.Helper()
	k, err := keyspace.ConsumerInflightKey(testConsumer, tenantOfTest(tn), consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TableDelete{Key: k}
}

func (h *consumerHistory) lock(tn, key string, n byte) logentry.TablePut {
	h.t.Helper()
	k, err := keyspace.ConsumerOrderingKey(testConsumer, tenantOfTest(tn), key)
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: keyspace.EncodeStreamEventIDValue(consumerEventID(n))}
}

func (h *consumerHistory) unlock(tn, key string) logentry.TableDelete {
	h.t.Helper()
	k, err := keyspace.ConsumerOrderingKey(testConsumer, tenantOfTest(tn), key)
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TableDelete{Key: k}
}

// dlq returns the write of the event n of the tenant tn into the DLQ, with
// the size size and the reason reason.
func (h *consumerHistory) dlq(tn string, n byte, size uint32, reason keyspace.DeadLetterReason) logentry.TablePut {
	h.t.Helper()
	k, err := keyspace.ConsumerDLQKey(testConsumer, tenantOfTest(tn), h.now, consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	ev := testEvent(n, "")
	ev.Size = size
	return logentry.TablePut{Key: k, Value: keyspace.EncodeConsumerDeadLetter(keyspace.ConsumerDeadLetter{Event: ev, Reason: reason, DeliverCount: 1})}
}

// receiptOf returns the receipt of the delivery of the event n of the tenant
// tn with the token token.
func (h *consumerHistory) receiptOf(tn string, n byte, token uint64) string {
	h.t.Helper()
	r, err := keyspace.EncodeReceipt(keyspace.Receipt{Kind: keyspace.ReceiptDelivery, ObjectID: testConsumer, EventID: consumerEventID(n), Token: token, Tenant: tenantOfTest(tn)})
	if err != nil {
		h.t.Fatal(err)
	}
	return r
}

// violations returns the violations of the checks of the Consumers so far,
// with those that need every commit.
func (h *consumerHistory) violations() []Violation {
	h.c.checkConsumerEnds()
	return h.c.violations
}

// expectOnly fails the test unless each violation is of the invariant, and
// one holds want.
func expectOnly(t *testing.T, vs []Violation, invariant, want string) {
	t.Helper()
	if len(vs) == 0 {
		t.Fatalf("the checks of the Consumers found no violation; want one of %s that says %q", invariant, want)
	}
	for _, v := range vs {
		if v.Invariant != invariant {
			t.Errorf("violation %v is not of %s", v, invariant)
		}
	}
	if !slices.ContainsFunc(vs, func(v Violation) bool { return strings.Contains(v.Message, want) }) {
		t.Errorf("no violation says %q: %v", want, vs)
	}
}

// keepRules writes a history that keeps the rules: two events wait, the
// older is delivered first, the newer next, the first is ACKed with Settle,
// the delivery of the second expires and comes again, and a TERM moves it
// to the DLQ.
func keepRules(t *testing.T) *consumerHistory {
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 1, 11), SettleAck)
	h.settled(h.receiptOf("a", 2, 13), SettleTerm)
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", 1))
	h.now += 2e6
	h.entry(-1, h.inflight("a", 2, "", 1, 12, h.now-1e6, true))
	h.entry(-1, h.inflight("a", 2, "", 2, 13, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", 2), h.dlq("a", 2, 100, keyspace.DeadLetterTerm))
	return h
}

func TestTheChecksOfTheConsumersFindNoViolationInAHistoryThatKeepsTheirRules(t *testing.T) {
	h := keepRules(t)
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers found violations in a history that keeps their rules: %v", vs)
	}
	h.c.countConsumerScenes()
	if n := h.c.scenes[SceneRedeliveredAfterExpiry]; n != 1 {
		t.Errorf("the history has %d scenes of %s, want 1", n, SceneRedeliveredAfterExpiry)
	}
}

func TestTheChecksOfTheConsumersReportADeliveryThatEndsWithNoACK(t *testing.T) {
	h := newConsumerHistory(t)
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.now += 2e6
	h.entry(-1, h.delInflight("a", 1))
	expectOnly(t, h.violations(), "EV-2", "with no ACK and no move to the DLQ")
}

func TestTheChecksOfTheConsumersReportAnACKAfterWhichTheEventWaits(t *testing.T) {
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 1, 11), SettleAck)
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now, true))
	expectOnly(t, h.violations(), "EV-3", "keeps the event waiting for a redelivery")
}

func TestTheChecksOfTheConsumersReportADeliveryAfterItsACK(t *testing.T) {
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 1, 11), SettleAck)
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", 1))
	h.entry(-1, h.inflight("a", 1, "", 2, 12, h.now+1e6, false))
	expectOnly(t, h.violations(), "EV-3", "for the Consumer again")
}

func TestTheChecksOfTheConsumersReportASettlementAfterTheDeadline(t *testing.T) {
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 1, 11), SettleAck)
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.now += 1e6
	h.entry(-1, h.delInflight("a", 1))
	expectOnly(t, h.violations(), "EV-4", "and the ack_wait of the delivery passed")
}

func TestTheChecksOfTheConsumersReportASettleWithNoEffect(t *testing.T) {
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 1, 11), SettleAck)
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	expectOnly(t, h.violations(), "EV-4", "and no committed entry settles that delivery")
}

func TestTheChecksOfTheConsumersReportADeliveryOutOfOrder(t *testing.T) {
	h := newConsumerHistory(t)
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""))
	h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
	expectOnly(t, h.violations(), "EV-5", "and the older event")
}

func TestTheChecksOfTheConsumersTakeAHeldOrderingKeyForAReasonToWait(t *testing.T) {
	h := newConsumerHistory(t)
	h.entry(-1, h.pending("a", 1, "k"), h.pending("a", 2, "k"), h.pending("a", 3, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "k", 1, 11, h.now+1e6, false), h.lock("a", "k", 1))
	h.entry(-1, h.delPending("a", 3), h.inflight("a", 3, "", 1, 13, h.now+1e6, false))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("an event whose ordering key an event in process holds waits, and the checks report %v", vs)
	}
}

func TestTheChecksOfTheConsumersReportTwoEventsOfAnOrderingKeyInProcess(t *testing.T) {
	h := newConsumerHistory(t)
	h.entry(-1, h.pending("a", 1, "k"), h.pending("a", 2, "k"))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "k", 1, 11, h.now+1e6, false), h.lock("a", "k", 1))
	h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "k", 1, 12, h.now+1e6, false), h.lock("a", "k", 2))
	expectOnly(t, h.violations(), "EV-6", "events of one ordering key")
}

func TestTheChecksOfTheConsumersReportATenantOverMaxInflight(t *testing.T) {
	h := newConsumerHistory(t)
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""), h.pending("a", 3, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false),
		h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false),
		h.delPending("a", 3), h.inflight("a", 3, "", 1, 13, h.now+1e6, false))
	expectOnly(t, h.violations(), "EV-7", "more than its max_inflight_per_tenant of 2")
}

func TestTheChecksOfTheConsumersReportATenantThatTheDeliveriesPass(t *testing.T) {
	h := newConsumerHistory(t)
	h.c.consumers.defs[testConsumer].MaxInflightPerTenant = 100
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""), h.pending("a", 3, ""), h.pending("a", 4, ""), h.pending("b", 5, ""), h.pending("b", 6, ""))
	for n := byte(1); n <= 3; n++ {
		h.entry(-1, h.delPending("a", n), h.inflight("a", n, "", 1, uint64(10+n), h.now+1e6, false))
	}
	expectOnly(t, h.violations(), "EV-8", "no order of these deliveries keeps the difference at most 1")
}

func TestTheChecksOfTheConsumersReportADLQOverItsMaxSize(t *testing.T) {
	h := newConsumerHistory(t)
	h.entry(-1, h.dlq("a", 1, 600<<10, keyspace.DeadLetterTerm), h.dlq("a", 2, 600<<10, keyspace.DeadLetterTerm))
	expectOnly(t, h.violations(), "EV-9", "more than its dead_letter_max_size")
}

func TestTheChecksOfTheConsumersReportAPurgeThatKeepsTheStateOfItsTenant(t *testing.T) {
	purge := Op{ID: 0, Request: &Request{Method: MethodExecuteTx, Tenant: "a", Steps: []Step{{SQL: "PURGE TENANT ?", Params: []Value{StringValue("a")}}}}, Outcome: OK}
	h := newConsumerHistory(t, purge)
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(0)
	expectOnly(t, h.violations(), "TN-2", "still has events of the tenant a")
}

func TestTheScenesOfTheConsumersCountTheMovesOfTheOrderingKeys(t *testing.T) {
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 1, 11), SettleNak)
	h.settled(h.receiptOf("a", 1, 12), SettleTerm)
	h.entry(-1, h.pending("a", 1, "k"), h.pending("a", 2, "k"), h.pending("a", 3, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "k", 1, 11, h.now+1e6, false), h.lock("a", "k", 1),
		h.delPending("a", 3), h.inflight("a", 3, "", 1, 13, h.now+1e6, false))
	h.entry(-1, h.inflight("a", 1, "k", 1, 11, h.now, true))
	h.entry(-1, h.inflight("a", 1, "k", 2, 12, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", 1), h.unlock("a", "k"), h.dlq("a", 1, 100, keyspace.DeadLetterTerm))
	h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "k", 1, 14, h.now+1e6, false), h.lock("a", "k", 2))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers found violations in a history that keeps their rules: %v", vs)
	}
	for name, want := range map[string]uint64{SceneOrderingKeyBlockedByNak: 1, SceneOrderingKeyResumedAfterDLQ: 1, SceneTenantAtMaxInflight: 1} {
		if n := h.c.consumers.scenes[name]; n != want {
			t.Errorf("the history has %d scenes of %s, want %d", n, name, want)
		}
	}
}

func TestTheScenesOfTheConsumersCountTheRecordOfTheConsumers(t *testing.T) {
	h := keepRules(t)
	h.c.consumes = append(h.c.consumes,
		ConsumeRecord{Kind: ConsumeDelivery, Worker: 5, Conn: 0, Delivery: &DeliveryRecord{Tenant: "a"}},
		ConsumeRecord{Kind: ConsumeDelivery, Worker: 5, Conn: 0, Delivery: &DeliveryRecord{}},
		ConsumeRecord{Kind: ConsumeDelivery, Worker: 5, Conn: 0, Delivery: &DeliveryRecord{}},
		ConsumeRecord{Kind: ConsumeDisconnect, Worker: 5, Conn: 0, Unsettled: 2},
		ConsumeRecord{Kind: ConsumeDisconnect, Worker: 5, Conn: 1},
		ConsumeRecord{Kind: ConsumeSettle, Settle: &SettleRecord{Actions: []Settlement{{Receipt: h.receiptOf("a", 2, 12), Action: SettleAck}}, Outcome: OK, Reasons: []string{"RECEIPT_INVALID"}}},
	)
	h.c.countConsumerScenes()
	for name, want := range map[string]uint64{SceneTenantAndNoTenant: 1, SceneConsumeCut: 1, SceneStaleSettleRejected: 1} {
		if n := h.c.scenes[name]; n != want {
			t.Errorf("the record has %d scenes of %s, want %d", n, name, want)
		}
	}
}

func TestTheChecksOfTheConsumersReportAnEffectThatAppearsTwice(t *testing.T) {
	h := newConsumerHistory(t)
	const table catalog.ObjectID = 90
	h.c.model.names[cwTable] = table
	h.c.model.rows[table] = map[string]storedRow{
		"r1": {values: []Value{StringValue(effectKey("c_test", "e1", 1))}},
		"r2": {values: []Value{StringValue(effectKey("c_test", "e1", 2))}},
		"r3": {values: []Value{StringValue(effectKey("c_test", "e2", 1))}},
	}
	expectOnly(t, h.violations(), "EV-3", "hold 2 rows of the event with the event ID e1")
}

// A Settle whose outcome is unknown, as after a kill, can have settled its
// delivery, and need not have.
func TestTheChecksOfTheConsumersTakeASettleOfAnUnknownOutcomeForACause(t *testing.T) {
	h := newConsumerHistory(t)
	for _, n := range []byte{1, 2} {
		h.c.consumes = append(h.c.consumes, ConsumeRecord{Index: len(h.c.consumes), Kind: ConsumeSettle, Consumer: "c_test", Settle: &SettleRecord{
			Actions: []Settlement{{Receipt: h.receiptOf("a", n, uint64(10+n)), Action: SettleAck}}, Outcome: Unknown,
		}})
	}
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false), h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", 1))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v, and a Settle of an unknown outcome ACKed the first event, and did not run for the second", vs)
	}
}

// A Settle of an ACK whose outcome is unknown does not explain the end of a
// delivery whose deadline passed, which then waits for a redelivery.
func TestTheChecksOfTheConsumersTakeAnExpiryOverAnACKOfAnUnknownOutcome(t *testing.T) {
	h := newConsumerHistory(t)
	h.c.consumes = append(h.c.consumes, ConsumeRecord{Kind: ConsumeSettle, Consumer: "c_test", Settle: &SettleRecord{
		Actions: []Settlement{{Receipt: h.receiptOf("a", 1, 11), Action: SettleAck}}, Outcome: Unknown,
	}})
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.now += 2e6
	h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now-1e6, true))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for a delivery whose deadline passed, and an ACK of an unknown outcome", vs)
	}
}

// A Settle of a NAK whose outcome is unknown does not explain the end of a
// delivery whose deadline passed either.
func TestTheChecksOfTheConsumersTakeAnExpiryOverANAKOfAnUnknownOutcome(t *testing.T) {
	h := newConsumerHistory(t)
	h.c.consumes = append(h.c.consumes, ConsumeRecord{Kind: ConsumeSettle, Consumer: "c_test", Settle: &SettleRecord{
		Actions: []Settlement{{Receipt: h.receiptOf("a", 1, 11), Action: SettleNak}}, Outcome: Unknown,
	}})
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.now += 2e6
	h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now-1e6, true))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for a delivery whose deadline passed, and a NAK of an unknown outcome", vs)
	}
}

// A range of the state of a tenant, as PURGE TENANT deletes it, ends a
// delivery whose ACK of an unknown outcome never ran.
func TestTheChecksOfTheConsumersTakeARangeOverAnACKOfAnUnknownOutcome(t *testing.T) {
	h := newConsumerHistory(t)
	h.c.consumes = append(h.c.consumes, ConsumeRecord{Kind: ConsumeSettle, Consumer: "c_test", Settle: &SettleRecord{
		Actions: []Settlement{{Receipt: h.receiptOf("a", 1, 11), Action: SettleAck}}, Outcome: Unknown,
	}})
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.now += 2e6
	span, err := keyspace.ConsumerTenantStateSpan(testConsumer, tenantOfTest("a"))
	if err != nil {
		t.Fatal(err)
	}
	h.entry(-1, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for a delivery that a range of its tenant ended", vs)
	}
}

// Two events that enter the DLQ in one entry pass its dead_letter_max_size
// together, and the DLQ deletes the older at once: the expiry at the last
// delivery explains the end of that event, with the TERM of the other.
func TestTheChecksOfTheConsumersTakeTheEventsThatEnterTheDLQTogether(t *testing.T) {
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 2, 12), SettleTerm)
	big := func(put logentry.TablePut) logentry.TablePut {
		f, err := keyspace.DecodeConsumerInflight(put.Value)
		if err != nil {
			t.Fatal(err)
		}
		f.Event.Size = 600 << 10
		return logentry.TablePut{Key: put.Key, Value: keyspace.EncodeConsumerInflight(f)}
	}
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""))
	h.entry(-1, h.delPending("a", 1), big(h.inflight("a", 1, "", 3, 11, h.now+1e6, false)), h.delPending("a", 2), big(h.inflight("a", 2, "", 1, 12, h.now+5e6, false)))
	h.now += 2e6
	h.entry(-1, h.delInflight("a", 1), h.delInflight("a", 2), h.dlq("a", 2, 600<<10, keyspace.DeadLetterTerm))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for an event that the DLQ deleted for the event that entered it with it", vs)
	}
}

// delivered records a delivery that a worker got of the event n of the
// tenant tn with the ordering key key, as the committed event has it, with
// the deliver_count count and the token token.
func (h *consumerHistory) delivered(tn string, n byte, key string, count, token uint64) *DeliveryRecord {
	h.t.Helper()
	d := &DeliveryRecord{
		Receipt: h.receiptOf(tn, n, token), EventID: eventIDText(consumerEventID(n)), Seq: uint64(n), Type: "t", Tenant: tn,
		OrderingKey: key, DeliverCount: count, AckWaitMicros: 1e6, Tag: fmt.Sprintf("e%d.0", n),
	}
	h.c.consumes = append(h.c.consumes, ConsumeRecord{Index: len(h.c.consumes), Kind: ConsumeDelivery, Consumer: "c_test", Delivery: d})
	return d
}

func TestTheChecksOfTheConsumersTakeTheDeliveriesThatTheEntriesStarted(t *testing.T) {
	h := keepRules(t)
	h.delivered("a", 1, "", 1, 11)
	h.delivered("a", 2, "", 1, 12)
	h.delivered("a", 2, "", 2, 13)
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for the deliveries that the committed entries started", vs)
	}
}

func TestTheChecksOfTheConsumersReportADeliveryThatNoEntryStarted(t *testing.T) {
	h := keepRules(t)
	h.delivered("a", 1, "", 1, 99)
	expectOnly(t, h.violations(), "EV-4", "no committed entry started the delivery that its receipt names")
}

func TestTheChecksOfTheConsumersReportADeliveryWithAnotherDeliverCount(t *testing.T) {
	h := keepRules(t)
	h.delivered("a", 2, "", 1, 13)
	expectOnly(t, h.violations(), "EV-4", "with the deliver_count 1 and the ack_wait of 1000000 microseconds")
}

func TestTheChecksOfTheConsumersReportADeliveryThatDiffersFromItsEvent(t *testing.T) {
	h := keepRules(t)
	d := h.delivered("a", 1, "", 1, 11)
	d.Seq, d.Tag = d.Seq+7, "tampered"
	expectOnly(t, h.violations(), "EV-1", "the sequence number 8 in place of 1, the tag of the payload tampered in place of e1.0")
}

func TestTheChecksOfTheConsumersReportADeliveryWithTheReceiptOfAnotherEvent(t *testing.T) {
	h := keepRules(t)
	d := h.delivered("a", 1, "", 1, 11)
	d.EventID = eventIDText(consumerEventID(2))
	expectOnly(t, h.violations(), "EV-4", "its receipt does not name a delivery of that event")
}

// After its ACK commits, an event gets no delivery: a delivery after it has
// a receipt that no committed entry started.
func TestTheChecksOfTheConsumersReportADeliveryRecordAfterTheACK(t *testing.T) {
	h := keepRules(t)
	h.delivered("a", 1, "", 2, 21)
	expectOnly(t, h.violations(), "EV-4", "no committed entry started the delivery")
}

// An event that a TERM moved to the DLQ, and that the DLQ then deleted, is
// not delivered again.
func TestTheChecksOfTheConsumersReportADeliveryAfterTheDLQDeletedTheEvent(t *testing.T) {
	h := keepRules(t)
	k, err := keyspace.ConsumerDLQKey(testConsumer, tenantOfTest("a"), h.now, consumerEventID(2))
	if err != nil {
		t.Fatal(err)
	}
	h.entry(-1, logentry.TableDelete{Key: k})
	h.entry(-1, h.inflight("a", 2, "", 3, 31, h.now+1e6, false))
	expectOnly(t, h.violations(), "EV-3", "went to the DLQ of the Consumer c_test")
}

// After a PURGE TENANT, no event of the tenant from before it comes back.
func TestTheChecksOfTheConsumersReportAnEventOfAPurgedTenantDeliveredAfterThePurge(t *testing.T) {
	purge := Op{ID: 0, Request: &Request{Method: MethodExecuteTx, Tenant: "a", Steps: []Step{{SQL: "PURGE TENANT ?", Params: []Value{StringValue("a")}}}}, Outcome: OK}
	h := newConsumerHistory(t, purge)
	h.entry(-1, h.pending("a", 1, ""))
	span, err := keyspace.ConsumerTenantStateSpan(testConsumer, tenantOfTest("a"))
	if err != nil {
		t.Fatal(err)
	}
	h.entry(0, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.delivered("a", 1, "", 1, 11)
	expectOnly(t, h.violations(), "TN-2", "the PURGE TENANT of the tenant a committed at LSN 2")
}

// pendingAt returns the write of the event n of the tenant tn, waiting for
// a delivery, with the visible_at at.
func (h *consumerHistory) pendingAt(tn string, n byte, at int64) (logentry.TablePut, keyspace.ConsumerEvent) {
	h.t.Helper()
	h.streamEvent(tn, n, "")
	ev := testEvent(n, "")
	ev.VisibleAt = at
	k, err := keyspace.ConsumerPendingKey(testConsumer, tenantOfTest(tn), keyspace.VisibleQueuePos(ev), consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: keyspace.EncodeConsumerPending(keyspace.ConsumerPending{Event: ev})}, ev
}

func TestTheChecksOfTheConsumersReportAnEventBeforeItsVisibleAt(t *testing.T) {
	h := newConsumerHistory(t)
	put, ev := h.pendingAt("a", 1, h.now+5e6)
	h.entry(-1, put)
	k, err := keyspace.ConsumerInflightKey(testConsumer, tenantOfTest("a"), consumerEventID(1))
	if err != nil {
		t.Fatal(err)
	}
	f := keyspace.ConsumerInflight{Event: ev, DueAt: h.now + 1e6, AckWaitMicros: 1e6, Token: 11, DeliverCount: 1}
	h.entry(-1, logentry.TableDelete{Key: put.Key}, logentry.TablePut{Key: k, Value: keyspace.EncodeConsumerInflight(f)})
	vs := h.violations()
	expectOnly(t, vs, "EV-5", "before its visible_at")
	if n := len(vs); n != 2 {
		t.Errorf("the checks report %d violations, want one for the wait and one for the delivery: %v", n, vs)
	}
}

func TestTheChecksOfTheConsumersReportAnEventThatItsStreamDoesNotShow(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*committedEvent)
		want string
	}{
		{"scheduled", func(ce *committedEvent) { ce.heldAt = 0 }, "its Stream does not hold it as visible"},
		{"canceled", func(ce *committedEvent) { ce.heldAt, ce.canceledAt = 0, 1 }, "its CANCEL committed at LSN 1"},
		{"unknown", nil, "no committed entry appended it"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newConsumerHistory(t)
			put := h.pending("a", 1, "")
			if tc.set == nil {
				delete(h.c.streams.byID, consumerEventID(1))
			} else {
				tc.set(h.c.streams.byID[consumerEventID(1)])
			}
			h.entry(-1, put)
			expectOnly(t, h.violations(), "EV-5", tc.want)
		})
	}
}

// One entry that delivers three events of a tenant, and none of another
// that can take one, breaks EV-8, also when the first tenant can take no
// more after it.
func TestTheChecksOfTheConsumersReportAnEntryThatDeliversToOneTenantOnly(t *testing.T) {
	h := newConsumerHistory(t)
	h.c.consumers.defs[testConsumer].MaxInflightPerTenant = 3
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""), h.pending("a", 3, ""), h.pending("a", 4, ""), h.pending("b", 5, ""), h.pending("b", 6, ""))
	var muts []logentry.Mutation
	for n := byte(1); n <= 3; n++ {
		muts = append(muts, h.delPending("a", n), h.inflight("a", n, "", 1, uint64(10+n), h.now+1e6, false))
	}
	h.entry(-1, muts...)
	expectOnly(t, h.violations(), "EV-8", "delivers 3 events of the tenant a and 0 events of the tenant b")
}

// An entry whose deliveries can alternate between two tenants keeps EV-8.
func TestTheChecksOfTheConsumersTakeAnEntryWhoseDeliveriesCanAlternate(t *testing.T) {
	h := newConsumerHistory(t)
	h.c.consumers.defs[testConsumer].MaxInflightPerTenant = 3
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""), h.pending("a", 3, ""), h.pending("b", 5, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false), h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false),
		h.delPending("b", 5), h.inflight("b", 5, "", 1, 15, h.now+1e6, false))
	h.entry(-1, h.delPending("a", 3), h.inflight("a", 3, "", 1, 13, h.now+1e6, false))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for deliveries that can alternate", vs)
	}
}

func TestFairOrders(t *testing.T) {
	for _, tc := range []struct {
		d0, ca, cb, da, db int
		want               bool
	}{
		{0, 3, 1, 3, 0, false},
		{0, 2, 1, 2, 0, false},
		{0, 1, 1, 1, 0, true},
		{0, 3, 2, 2, 1, true},
		{1, 3, 3, 1, 0, false},
		{1, 3, 3, 0, 2, true},
		{0, 2, 5, 2, 0, false},
		{0, 1, 5, 2, 0, true},
		{-1, 4, 4, 3, 2, true},
	} {
		if got := fairOrderExists(tc.d0, tc.ca, tc.cb, tc.da, tc.db); got != tc.want {
			t.Errorf("fairOrderExists(%d, %d, %d, %d, %d) = %v, want %v", tc.d0, tc.ca, tc.cb, tc.da, tc.db, got, tc.want)
		}
	}
}

// A read of a DLQ that returns an event twice breaks the read.
func TestTheChecksOfTheConsumersReportAnEventThatAReadOfTheDLQReturnsTwice(t *testing.T) {
	id := eventIDText(consumerEventID(1))
	read := Op{
		ID: 0, Request: &Request{Method: MethodQuery, Life: 1, Steps: []Step{{SQL: "SELECT * FROM dead_letters(c_test)"}}}, Outcome: OK, Ended: 2,
		Response: &Response{Results: []StepResult{{Columns: []Column{{Name: "event_id"}}, Rows: [][]Value{{{UUID: &id}}, {{UUID: &id}}}}}},
	}
	h := newConsumerHistory(t, read)
	h.entry(-1, h.dlq("a", 1, 100, keyspace.DeadLetterTerm))
	h.c.streams.lastLSN = h.lsn
	h.c.checkConsumerReads()
	expectOnly(t, h.c.violations, "TX-2", "of the Consumer c_test in 2 rows")
}

// A stream of Consume of one worker that has the same number in two lives
// is two streams.
func TestTheScenesOfTheConsumersTellTheStreamsOfTwoLivesApart(t *testing.T) {
	h := keepRules(t)
	h.c.consumes = append(h.c.consumes,
		ConsumeRecord{Kind: ConsumeDelivery, Life: 0, Worker: 5, Conn: 0, Delivery: &DeliveryRecord{Tenant: "a"}},
		ConsumeRecord{Kind: ConsumeDelivery, Life: 1, Worker: 5, Conn: 0, Delivery: &DeliveryRecord{}},
	)
	h.c.countConsumerScenes()
	if n := h.c.scenes[SceneTenantAndNoTenant]; n != 0 {
		t.Errorf("the record has %d scenes of %s, want 0", n, SceneTenantAndNoTenant)
	}
}

// A kill counts for a delivery that was in process at the last commit of a
// batch of its life, before its deadline: not for one whose ack_wait passed,
// nor for one that ended.
func TestTheScenesOfTheConsumersCountAKillWhileADeliveryIsInProcess(t *testing.T) {
	batch := Op{ID: 0, Request: &Request{Method: MethodExecuteTx, Steps: []Step{{SQL: "SELECT 1"}}}, Outcome: OK}
	h := newConsumerHistory(t, batch)
	h.c.consumers.defs[testConsumer].MaxInflightPerTenant = 3
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""), h.pending("a", 3, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.entry(-1, h.delPending("a", 3), h.inflight("a", 3, "", 1, 13, h.now+5e6, false))
	h.entry(-1, h.inflight("a", 3, "", 1, 13, h.now, true))
	h.now += 2e6
	h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
	h.entry(0)
	for l := logentry.LSN(1); l <= h.lsn; l++ {
		h.c.lsns = append(h.c.lsns, l)
	}
	h.delivered("a", 1, "", 1, 11)
	h.delivered("a", 2, "", 1, 12)
	h.delivered("a", 3, "", 1, 13)
	if n := countLifeConsumerScenes(h.c, lifeEnds{killed: []int{0}})[SceneKillAfterDelivery]; n != 1 {
		t.Errorf("the kill has %d scenes of %s, want 1", n, SceneKillAfterDelivery)
	}
}
