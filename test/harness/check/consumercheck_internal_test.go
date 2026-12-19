package check

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The tests of the checks of the Consumers give the checks committed entries
// of the state of one Consumer that they write by hand, and the settlements
// of lone settlements that succeeded. Each test breaks one rule of a history that
// keeps them all, and expects the violation of the invariant of the rule.

// The Consumer of the tests and its definition.
const testConsumer = 77

func testConsumerDef() *catalog.Consumer {
	return &catalog.Consumer{
		ID:                   catalog.ObjectID(testConsumer),
		StartAt:              catalog.StartEarliest,
		DeliveryPolicy:       catalog.DeliveryPolicy{AckWait: ids.DurationMicros(1e6), MaxDeliver: 3, MaxDefer: catalog.ConsumerMaxDeferDefault, DeadLetterMaxSize: opt.Some[uint64](1 << 20)},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
	}
}

// consumerHistory is a history of the state of testConsumer that a test
// writes, one entry at a time, on shardA.
type consumerHistory struct {
	t   *testing.T
	c   *TxChecker
	lsn logentry.LSN
	// now is the leader time of the next entry, in microseconds.
	now int64
}

func newConsumerHistory(t *testing.T, ops ...history.Op) *consumerHistory {
	c := &TxChecker{
		ops: ops, model: newTxModel(), committed: map[int][]logentry.LSN{}, commitOp: map[logentry.LSN]int{}, shardOf: map[logentry.LSN]ids.ShardID{},
		leaderTime: map[logentry.LSN]time.Time{}, streams: newStreamChecker(), consumers: newConsumerChecker(),
		idem: checkcore.IdempotencyIndex{ByMarker: map[int64]int{}, Marker: make([]int64, len(ops))}, multiAssigned: map[logentry.LSN]bool{}, sendsOf: map[logentry.LSN][]int{},
	}
	if err := c.readRequests(); err != nil {
		t.Fatal(err)
	}
	c.consumers.defs[testConsumer] = testConsumerDef()
	c.consumers.names[testConsumer] = "c_test"
	return &consumerHistory{t: t, c: c, now: 10e6}
}

// addOp adds the operation op to the history, after the entries that it
// has, and reads the requests of the history again.
func (h *consumerHistory) addOp(op history.Op) {
	h.t.Helper()
	h.c.ops = append(h.c.ops, op)
	h.c.idem.ByMarker, h.c.idem.Marker, h.c.idem.Groups = map[int64]int{}, make([]int64, len(h.c.ops)), nil
	if err := h.c.readRequests(); err != nil {
		h.t.Fatal(err)
	}
}

// settled records a lone settlement that succeeded on the delivery of
// receipt.
func (h *consumerHistory) settled(receipt, action string) {
	h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Index: len(h.c.consumes), Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
		Actions: []history.Settlement{{Receipt: receipt, Action: action}}, Outcome: history.OK, Reasons: []string{""},
	}})
}

// entry applies a committed entry of the batch of operation op, or of no
// batch for -1, with the mutations of the state of the Consumer muts. The
// entry of a batch with an idempotency key is a commit of each send of the
// key, as apply makes it.
func (h *consumerHistory) entry(op int, muts ...logentry.Mutation) {
	h.t.Helper()
	h.entryOn(shardA, op, muts...)
}

// entryOn applies a committed entry as entry does, on the shard shard.
func (h *consumerHistory) entryOn(shard string, op int, muts ...logentry.Mutation) {
	h.t.Helper()
	h.lsn++
	h.c.lsns = append(h.c.lsns, h.lsn)
	h.c.shardOf[h.lsn], h.c.leaderTime[h.lsn] = ids.ShardID(shard), time.UnixMicro(h.now)
	if op >= 0 {
		for _, j := range h.c.sends(op) {
			h.c.committed[j] = append(h.c.committed[j], h.lsn)
		}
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
func testEvent(n byte, key string) consumerkey.ConsumerEvent {
	return consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: uint64(n), Size: 100}, Seq: uint64(n), VisibleAt: ids.EpochMicros(n), OrderingKey: optWhen(key != "", key)}
}

func tenantOfTest(tn string) keyspace.Tenant {
	if tn == "" {
		return keyspace.NoTenant()
	}
	return keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn)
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
			EventID: id, Seq: ev.Seq, VisibleAt: int64(ev.VisibleAt), HasTenant: tn != "", TenantTypeID: sqlmodel.TenantType, Tenant: tn,
			HasOrderingKey: key != "", OrderingKey: key, Payload: loadEventBytes("t", fmt.Sprintf("e%d.0;", n)),
		},
		lsn: 1, heldAt: 1,
	}
}

func (h *consumerHistory) pending(tn string, n byte, key string) logentry.TablePut {
	h.t.Helper()
	h.streamEvent(tn, n, key)
	ev := testEvent(n, key)
	k, err := consumerkey.ConsumerPendingKey(testConsumer, tenantOfTest(tn), consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev), consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev})}
}

func (h *consumerHistory) delPending(tn string, n byte) logentry.TableDelete {
	h.t.Helper()
	ev := testEvent(n, "")
	k, err := consumerkey.ConsumerPendingKey(testConsumer, tenantOfTest(tn), consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev), consumerEventID(n))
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
	k, err := consumerkey.ConsumerInflightKey(testConsumer, tenantOfTest(tn), consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	f := consumerkey.ConsumerInflight{Event: testEvent(n, key), State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(dueAt), AckWaitMicros: 1e6, Token: token, DeliverCount: count}
	if retry {
		f.State = consumerkey.StateRetryWaiting
	}
	return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerInflight(f)}
}

func (h *consumerHistory) delInflight(tn string, n byte) logentry.TableDelete {
	h.t.Helper()
	k, err := consumerkey.ConsumerInflightKey(testConsumer, tenantOfTest(tn), consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TableDelete{Key: k}
}

func (h *consumerHistory) lock(tn, key string, n byte) logentry.TablePut {
	h.t.Helper()
	k, err := consumerkey.ConsumerOrderingKey(testConsumer, tenantOfTest(tn), consumerkey.BandInStream, key)
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: streamkey.EncodeStreamEventIDValue(consumerEventID(n))}
}

func (h *consumerHistory) unlock(tn, key string) logentry.TableDelete {
	h.t.Helper()
	k, err := consumerkey.ConsumerOrderingKey(testConsumer, tenantOfTest(tn), consumerkey.BandInStream, key)
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TableDelete{Key: k}
}

// dlq returns the write of the event n of the tenant tn into the DLQ, with
// the size size and the reason reason.
func (h *consumerHistory) dlq(tn string, n byte, size uint32, reason consumerkey.DeadLetterReason) logentry.TablePut {
	h.t.Helper()
	k, err := consumerkey.ConsumerDLQKey(testConsumer, tenantOfTest(tn), ids.EpochMicros(h.now), consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	ev := testEvent(n, "")
	ev.Size = size
	return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{Event: ev, Reason: reason, DeliverCount: 1})}
}

// receiptOf returns the receipt of the delivery of the event n of the tenant
// tn with the token token.
func (h *consumerHistory) receiptOf(tn string, n byte, token uint64) string {
	h.t.Helper()
	r, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptDelivery, ObjectID: testConsumer, EventID: consumerEventID(n), Token: token, Tenant: tenantOfTest(tn)})
	if err != nil {
		h.t.Fatal(err)
	}
	return r
}

// violations returns the violations of the checks of the Consumers so far,
// with those that need every commit.
func (h *consumerHistory) violations() []history.Violation {
	h.c.checkConsumerEnds()
	return h.c.Violations()
}

// expectOnly fails the test unless each violation is of the invariant, and
// one holds want.
func expectOnly(t *testing.T, vs []history.Violation, invariant, want string) {
	t.Helper()
	if len(vs) == 0 {
		t.Fatalf("the checks of the Consumers found no violation; want one of %s that says %q", invariant, want)
	}
	for _, v := range vs {
		if v.Invariant != invariant {
			t.Errorf("violation %v is not of %s", v, invariant)
		}
	}
	if !slices.ContainsFunc(vs, func(v history.Violation) bool { return strings.Contains(v.Message, want) }) {
		t.Errorf("no violation says %q: %v", want, vs)
	}
}

// keepRules writes a history that keeps the rules: two events wait, the
// older is delivered first, the newer next, the first is ACKed in a batch of its own,
// the delivery of the second expires and comes again, and a TERM moves it
// to the DLQ.
func keepRules(t *testing.T) *consumerHistory {
	h := newConsumerHistory(t)
	h.settleKeepRules()
	h.keepRules()
	return h
}

// settleKeepRules records the lone settlements of keepRules. They come
// before the first entry of the history.
func (h *consumerHistory) settleKeepRules() {
	h.settled(h.receiptOf("a", 1, 11), history.SettleAck)
	h.settled(h.receiptOf("a", 2, 13), history.SettleTerm)
}

// keepRules applies the entries of keepRules to h, after settleKeepRules.
func (h *consumerHistory) keepRules() {
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", 1))
	h.now += 2e6
	h.entry(-1, h.inflight("a", 2, "", 1, 12, h.now, true))
	h.entry(-1, h.inflight("a", 2, "", 2, 13, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", 2), h.dlq("a", 2, 100, consumerkey.DeadLetterTerm))
}

func TestTheChecksOfTheConsumersFindNoViolationInAHistoryThatKeepsTheirRules(t *testing.T) {
	h := keepRules(t)
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers found violations in a history that keeps their rules: %v", vs)
	}
	h.c.countConsumerScenes()
	if n := h.c.Scenes()[SceneRedeliveredAfterExpiry]; n != 1 {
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
	h.settled(h.receiptOf("a", 1, 11), history.SettleAck)
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now, true))
	expectOnly(t, h.violations(), "EV-3", "keeps the event waiting for a redelivery")
}

func TestTheChecksOfTheConsumersReportADeliveryAfterItsACK(t *testing.T) {
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 1, 11), history.SettleAck)
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", 1))
	h.entry(-1, h.inflight("a", 1, "", 1, 12, h.now+1e6, false))
	expectOnly(t, h.violations(), "EV-3", "for the Consumer again")
}

func TestTheChecksOfTheConsumersReportASettlementAfterTheDeadline(t *testing.T) {
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 1, 11), history.SettleAck)
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.now += 1e6
	h.entry(-1, h.delInflight("a", 1))
	expectOnly(t, h.violations(), "EV-4", "and the ack_wait of the delivery passed")
}

func TestTheChecksOfTheConsumersReportASettleWithNoEffect(t *testing.T) {
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 1, 11), history.SettleAck)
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
	h.c.consumers.defs[testConsumer].MaxInflightPerTenant = opt.Some[uint64](100)
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""), h.pending("a", 3, ""), h.pending("a", 4, ""), h.pending("b", 5, ""), h.pending("b", 6, ""))
	for n := byte(1); n <= 3; n++ {
		h.entry(-1, h.delPending("a", n), h.inflight("a", n, "", 1, uint64(10+n), h.now+1e6, false))
	}
	expectOnly(t, h.violations(), "EV-8", "no order of these deliveries keeps the difference at most 1")
}

func TestTheChecksOfTheConsumersReportADLQOverItsMaxSize(t *testing.T) {
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 1, 11), history.SettleTerm)
	h.settled(h.receiptOf("a", 2, 12), history.SettleTerm)
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false), h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", 1), h.dlq("a", 1, 600<<10, consumerkey.DeadLetterTerm), h.delInflight("a", 2), h.dlq("a", 2, 600<<10, consumerkey.DeadLetterTerm))
	expectOnly(t, h.violations(), "EV-9", "more than its dead_letter_max_size")
}

func TestTheChecksOfTheConsumersReportAPurgeThatKeepsTheStateOfItsTenant(t *testing.T) {
	purge := history.Op{ID: 0, Request: &history.Request{Tenant: opt.Some("a"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "PURGE TENANT"}}}}, Outcome: history.OK}
	h := newConsumerHistory(t, purge)
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(0)
	expectOnly(t, h.violations(), "TN-2", "still has events of the tenant a")
}

// purgeWrites returns the writes of the state of the Consumer id that the
// entry of a PURGE TENANT of the tenant tn makes with the keys of waits
// earliest waiting events of the tenant: the range of the tenant, the state
// of the Consumer on the shard, and the keys of the tenant among the oldest
// events of the DLQs, the earliest waiting events, and the tenants whose
// SEEK goes on.
func purgeWrites(t *testing.T, id uint64, tn keyspace.Tenant, waits int) []logentry.Mutation {
	t.Helper()
	span, err := consumerkey.ConsumerTenantStateSpan(ids.ObjectID(id), tn)
	if err != nil {
		t.Fatal(err)
	}
	age, err := consumerkey.ConsumerDLQAgeKey(ids.ObjectID(id), 5, tn)
	if err != nil {
		t.Fatal(err)
	}
	seek, err := consumerkey.ConsumerSeekKey(ids.ObjectID(id), tn)
	if err != nil {
		t.Fatal(err)
	}
	muts := []logentry.Mutation{
		logentry.TableDeleteRange{Lower: span.Start, Upper: span.End},
		logentry.TablePut{Key: consumerkey.ConsumerShardMetaKey(ids.ObjectID(id)), Value: []byte{}},
		logentry.TableDelete{Key: age},
		logentry.TableDelete{Key: seek},
	}
	for n := range waits {
		wait, err := consumerkey.ConsumerWaitDueKey(ids.ObjectID(id), ids.EpochMicros(int64(n+1)), tn)
		if err != nil {
			t.Fatal(err)
		}
		muts = append(muts, logentry.TableDelete{Key: wait})
	}
	return muts
}

// purgeOfConsumers makes a history of the Consumers idList whose entry of the
// PURGE TENANT of the tenant a makes the writes that purgeWrites gives, with
// waits[i] earliest waiting events for idList[i]. Before it, each Consumer has a
// key of the tenant in the range of the tenant.
func purgeOfConsumers(t *testing.T, idList []uint64, waits []int) *consumerHistory {
	t.Helper()
	purge := history.Op{ID: 0, Request: &history.Request{Tenant: opt.Some("a"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "PURGE TENANT"}}}}, Outcome: history.OK}
	h := newConsumerHistory(t, purge)
	tn := tenantOfTest("a")
	var before, muts []logentry.Mutation
	for i, id := range idList {
		h.c.consumers.names[ids.ObjectID(id)] = fmt.Sprintf("c%d", id)
		held, err := consumerkey.ConsumerHeldPosKey(ids.ObjectID(id), tn, consumerkey.HeldByDLQ, 1)
		if err != nil {
			t.Fatal(err)
		}
		before = append(before, logentry.TablePut{Key: held, Value: []byte{}})
		muts = append(muts, purgeWrites(t, id, tn, waits[i])...)
	}
	h.entry(-1, before...)
	h.entry(0, muts...)
	return h
}

func TestTheChecksOfTheConsumersCountThePurgeWritesOfEachConsumerApart(t *testing.T) {
	h := purgeOfConsumers(t, []uint64{1, 2, 3, 4}, []int{1, 1, 1, 1})
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers found violations in a PURGE TENANT that writes 5 keys of each of 4 Consumers: %v", vs)
	}
}

func TestTheChecksOfTheConsumersReportAPurgeThatWritesTooManyKeysOfAConsumer(t *testing.T) {
	h := purgeOfConsumers(t, []uint64{1, 2, 3}, []int{1, 3, 1})
	expectOnly(t, h.violations(), "TN-2", "writes 7 keys of the state of the Consumer c2")
}

func TestTheScenesOfTheConsumersCountTheMovesOfTheOrderingKeys(t *testing.T) {
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 1, 11), history.SettleNak)
	h.settled(h.receiptOf("a", 1, 12), history.SettleTerm)
	h.entry(-1, h.pending("a", 1, "k"), h.pending("a", 2, "k"), h.pending("a", 3, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "k", 1, 11, h.now+1e6, false), h.lock("a", "k", 1),
		h.delPending("a", 3), h.inflight("a", 3, "", 1, 13, h.now+1e6, false))
	h.entry(-1, h.inflight("a", 1, "k", 1, 11, h.now, true))
	h.entry(-1, h.inflight("a", 1, "k", 2, 12, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", 1), h.unlock("a", "k"), h.dlq("a", 1, 100, consumerkey.DeadLetterTerm))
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
		history.ConsumeRecord{Kind: history.ConsumeDisconnect, Worker: 5, Conn: 0, Unsettled: 2},
		history.ConsumeRecord{Kind: history.ConsumeDisconnect, Worker: 5, Conn: 1},
		history.ConsumeRecord{Kind: history.ConsumeSettle, Settle: &history.SettleRecord{Actions: []history.Settlement{{Receipt: h.receiptOf("a", 2, 12), Action: history.SettleAck}}, Outcome: history.OK, Reasons: []string{"RECEIPT_INVALID"}}},
	)
	h.c.countConsumerScenes()
	for name, want := range map[string]uint64{SceneConsumeCut: 1, SceneStaleSettleRejected: 1} {
		if n := h.c.Scenes()[name]; n != want {
			t.Errorf("the record has %d scenes of %s, want %d", n, name, want)
		}
	}
}

func TestTheChecksOfTheConsumersReportAnEffectThatAppearsTwice(t *testing.T) {
	h := newConsumerHistory(t)
	const table catalog.ObjectID = 90
	h.c.model.names[workload.CwTable] = table
	h.c.model.rows[table] = map[string]storedRow{
		"r1": {values: []history.Value{history.StringValue(workload.EffectKey("c_test", "e1", 1))}},
		"r2": {values: []history.Value{history.StringValue(workload.EffectKey("c_test", "e1", 2))}},
		"r3": {values: []history.Value{history.StringValue(workload.EffectKey("c_test", "e2", 1))}},
	}
	expectOnly(t, h.violations(), "EV-3", "hold 2 rows of the event with the event ID e1")
}

// A lone settlement whose outcome is unknown, as after a kill, can have settled its
// delivery, and need not have.
func TestTheChecksOfTheConsumersTakeASettleOfAnUnknownOutcomeForACause(t *testing.T) {
	h := newConsumerHistory(t)
	for _, n := range []byte{1, 2} {
		h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Index: len(h.c.consumes), Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
			Actions: []history.Settlement{{Receipt: h.receiptOf("a", n, uint64(10+n)), Action: history.SettleAck}}, Outcome: history.Unknown,
		}})
	}
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false), h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", 1))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v, and a lone settlement of an unknown outcome ACKed the first event, and did not run for the second", vs)
	}
}

// A lone ACK whose outcome is unknown does not explain the end of a
// delivery whose deadline passed, which then waits for a redelivery.
func TestTheChecksOfTheConsumersTakeAnExpiryOverAnACKOfAnUnknownOutcome(t *testing.T) {
	h := newConsumerHistory(t)
	h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
		Actions: []history.Settlement{{Receipt: h.receiptOf("a", 1, 11), Action: history.SettleAck}}, Outcome: history.Unknown,
	}})
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.now += 2e6
	h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now, true))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for a delivery whose deadline passed, and an ACK of an unknown outcome", vs)
	}
}

// A lone NAK whose outcome is unknown does not explain the end of a
// delivery whose deadline passed either.
func TestTheChecksOfTheConsumersTakeAnExpiryOverANAKOfAnUnknownOutcome(t *testing.T) {
	h := newConsumerHistory(t)
	h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
		Actions: []history.Settlement{{Receipt: h.receiptOf("a", 1, 11), Action: history.SettleNak}}, Outcome: history.Unknown,
	}})
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.now += 2e6
	h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now, true))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for a delivery whose deadline passed, and a NAK of an unknown outcome", vs)
	}
}

// A range of the state of a tenant, as PURGE TENANT deletes it, ends a
// delivery whose ACK of an unknown outcome never ran.
func TestTheChecksOfTheConsumersTakeARangeOverAnACKOfAnUnknownOutcome(t *testing.T) {
	h := newConsumerHistory(t)
	h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
		Actions: []history.Settlement{{Receipt: h.receiptOf("a", 1, 11), Action: history.SettleAck}}, Outcome: history.Unknown,
	}})
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.now += 2e6
	span, err := consumerkey.ConsumerTenantStateSpan(testConsumer, tenantOfTest("a"))
	if err != nil {
		t.Fatal(err)
	}
	h.entry(-1, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for a delivery that a range of its tenant ended", vs)
	}
}

// A SEEK ends a delivery whose ACK of an unknown outcome never ran, and
// gives its event to wait for a delivery again in the same entry, after the
// deadline of the delivery passed.
func TestTheChecksOfTheConsumersTakeASeekOverAnACKOfAnUnknownOutcome(t *testing.T) {
	h := newConsumerHistory(t, dlqOp(0, "a", "SEEK CONSUMER c_test TO EARLIEST", 0))
	h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
		Actions: []history.Settlement{{Receipt: h.receiptOf("a", 1, 11), Action: history.SettleAck}}, Outcome: history.Unknown,
	}})
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.now += 2e6
	span, err := consumerkey.ConsumerTransientSpan(testConsumer, tenantOfTest("a"))
	if err != nil {
		t.Fatal(err)
	}
	h.entry(0, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}, h.stats("a", 1), h.pending("a", 1, ""))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for a delivery that a SEEK ended, and an ACK of an unknown outcome", vs)
	}
}

// Two events that enter the DLQ in one entry pass its dead_letter_max_size
// together, and the DLQ deletes the older at once: the expiry at the last
// delivery explains the end of that event, with the TERM of the other.
func TestTheChecksOfTheConsumersTakeTheEventsThatEnterTheDLQTogether(t *testing.T) {
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 2, 12), history.SettleTerm)
	big := func(put logentry.TablePut) logentry.TablePut {
		f, err := consumerkey.DecodeConsumerInflight(put.Value)
		if err != nil {
			t.Fatal(err)
		}
		f.Event.Size = 600 << 10
		return logentry.TablePut{Key: put.Key, Value: consumerkey.EncodeConsumerInflight(f)}
	}
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""))
	h.entry(-1, h.delPending("a", 1), big(h.inflight("a", 1, "", 2, 10, h.now, true)))
	h.entry(-1, big(h.inflight("a", 1, "", 3, 11, h.now+1e6, false)), h.delPending("a", 2), big(h.inflight("a", 2, "", 1, 12, h.now+5e6, false)))
	h.now += 2e6
	h.entry(-1, h.delInflight("a", 1), h.delInflight("a", 2), h.dlq("a", 2, 600<<10, consumerkey.DeadLetterTerm))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for an event that the DLQ deleted for the event that entered it with it", vs)
	}
}

// delivered records a delivery that a worker got of the event n of the
// tenant tn with the ordering key key, as the committed event has it, with
// the deliver_count count and the token token.
func (h *consumerHistory) delivered(tn string, n byte, key string, count, token uint64) *history.DeliveryRecord {
	h.t.Helper()
	d := &history.DeliveryRecord{
		Receipt: h.receiptOf(tn, n, token), EventID: EventIDText(consumerEventID(n)), Seq: uint64(n), Type: "t", Tenant: tn,
		OrderingKey: key, DeliverCount: count, AckWaitMicros: 1e6, Tag: fmt.Sprintf("e%d.0", n),
	}
	h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Index: len(h.c.consumes), Kind: history.ConsumeDelivery, Consumer: "c_test", Delivery: d})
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
	d.EventID = EventIDText(consumerEventID(2))
	expectOnly(t, h.violations(), "EV-4", "its receipt does not name a delivery of that event")
}

// After its ACK commits, an event gets no delivery: a delivery after it has
// a receipt that no committed entry started.
func TestTheChecksOfTheConsumersReportADeliveryRecordAfterTheACK(t *testing.T) {
	h := keepRules(t)
	h.delivered("a", 1, "", 2, 21)
	expectOnly(t, h.violations(), "EV-4", "no committed entry started the delivery")
}

// An event that a TERM moved to the DLQ, and that the DLQ then deleted for
// its dead_letter_max_age, is not delivered again.
func TestTheChecksOfTheConsumersReportADeliveryAfterTheDLQDeletedTheEvent(t *testing.T) {
	h := keepRules(t)
	d := h.c.consumers.defs[testConsumer]
	d.DeadLetterMaxAge = opt.Some[ids.DurationMicros](1e6)
	k, err := consumerkey.ConsumerDLQKey(testConsumer, tenantOfTest("a"), ids.EpochMicros(h.now), consumerEventID(2))
	if err != nil {
		t.Fatal(err)
	}
	h.now += 1e6
	h.entry(-1, logentry.TableDelete{Key: k})
	h.entry(-1, h.inflight("a", 2, "", 1, 31, h.now+1e6, false))
	expectOnly(t, h.violations(), "EV-3", "went to the DLQ of the Consumer c_test")
}

// After a PURGE TENANT, no event of the tenant from before it comes back.
func TestTheChecksOfTheConsumersReportAnEventOfAPurgedTenantDeliveredAfterThePurge(t *testing.T) {
	purge := history.Op{ID: 0, Request: &history.Request{Tenant: opt.Some("a"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "PURGE TENANT"}}}}, Outcome: history.OK}
	h := newConsumerHistory(t, purge)
	h.entry(-1, h.pending("a", 1, ""))
	span, err := consumerkey.ConsumerTenantStateSpan(testConsumer, tenantOfTest("a"))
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
func (h *consumerHistory) pendingAt(tn string, n byte, at int64) (logentry.TablePut, consumerkey.ConsumerEvent) {
	h.t.Helper()
	h.streamEvent(tn, n, "")
	ev := testEvent(n, "")
	ev.VisibleAt = ids.EpochMicros(at)
	k, err := consumerkey.ConsumerPendingKey(testConsumer, tenantOfTest(tn), consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev), consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev})}, ev
}

func TestTheChecksOfTheConsumersReportAnEventBeforeItsVisibleAt(t *testing.T) {
	h := newConsumerHistory(t)
	put, ev := h.pendingAt("a", 1, h.now+5e6)
	h.entry(-1, put)
	k, err := consumerkey.ConsumerInflightKey(testConsumer, tenantOfTest("a"), consumerEventID(1))
	if err != nil {
		t.Fatal(err)
	}
	f := consumerkey.ConsumerInflight{State: consumerkey.StateDelivering, Event: ev, DueAt: ids.EpochMicros(h.now + 1e6), AckWaitMicros: 1e6, Token: 11, DeliverCount: 1}
	h.entry(-1, logentry.TableDelete{Key: put.Key}, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerInflight(f)})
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
	h.c.consumers.defs[testConsumer].MaxInflightPerTenant = opt.Some[uint64](3)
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
	h.c.consumers.defs[testConsumer].MaxInflightPerTenant = opt.Some[uint64](3)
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
	id := EventIDText(consumerEventID(1))
	read := history.Op{
		ID: 0, Request: &history.Request{Life: 1, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT * FROM dead_letters(c_test)"}}}, Outcome: history.OK, Ended: 2,
		Response: &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "_event_id"}}, Rows: [][]history.Value{{{UUID: &id}}, {{UUID: &id}}}}}},
	}
	h := newConsumerHistory(t, read)
	h.entry(-1, h.dlq("a", 1, 100, consumerkey.DeadLetterTerm))
	h.c.streams.lastLSN = h.lsn
	h.c.checkConsumerReads()
	expectOnly(t, h.c.Violations(), "TX-2", "of the Consumer c_test in 2 rows")
}

// A kill counts for a delivery that was in process at the last commit of a
// batch of its life, before its deadline: not for one whose ack_wait passed,
// nor for one that ended.
func TestTheScenesOfTheConsumersCountAKillWhileADeliveryIsInProcess(t *testing.T) {
	batch := history.Op{ID: 0, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "SELECT 1"}}}}, Outcome: history.OK}
	h := newConsumerHistory(t, batch)
	h.c.consumers.defs[testConsumer].MaxInflightPerTenant = opt.Some[uint64](3)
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
	if n := CountLifeConsumerScenes(h.c, workload.LifeEnds{Killed: []int{0}})[SceneKillAfterDelivery]; n != 1 {
		t.Errorf("the kill has %d scenes of %s, want 1", n, SceneKillAfterDelivery)
	}
}

// The tests below check the checks of REDRIVE, of the deletes from a DLQ,
// and of SEEK. The batches of their statements are the operations of the
// history, in the order of their IDs.

// dlqOp returns operation id: a committed batch of the tenant tn with the
// statement sql, whose result counts count.
func dlqOp(id int, tn, sql string, count uint64) history.Op {
	var tnOpt opt.Val[string]
	if tn != "" {
		tnOpt = opt.Some(tn)
	}
	return history.Op{
		ID: id, Request: &history.Request{Tenant: tnOpt, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: sql}}}}, Outcome: history.OK,
		Response: &history.Response{Results: []history.StepResult{{Count: count}}},
	}
}

// delDLQ returns the delete of the event n of the tenant tn from the DLQ,
// which it entered at deadAt.
func (h *consumerHistory) delDLQ(tn string, n byte, deadAt int64) logentry.TableDelete {
	h.t.Helper()
	k, err := consumerkey.ConsumerDLQKey(testConsumer, tenantOfTest(tn), ids.EpochMicros(deadAt), consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TableDelete{Key: k}
}

// redriven returns the write of the event n of the tenant tn that a REDRIVE
// moved back from the DLQ, at the place of the queue at, gen, with the
// redrive_count count.
func (h *consumerHistory) redriven(tn string, n byte, at int64, gen, count uint64) logentry.TablePut {
	h.t.Helper()
	ev := testEvent(n, "")
	k, err := consumerkey.ConsumerPendingKey(testConsumer, tenantOfTest(tn), consumerkey.BandInStream, consumerkey.ConsumerQueuePos{QueuedAt: ids.EpochMicros(at), EnqueueSeq: ev.Seq}, consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev, RedriveCount: count, FromRedrive: true})}
}

// delRedriven returns the delete of the key of redriven.
func (h *consumerHistory) delRedriven(tn string, n byte, at int64, gen uint64) logentry.TableDelete {
	return logentry.TableDelete{Key: h.redriven(tn, n, at, gen, 0).Key}
}

// inflightWith returns the write of the record f of the event n of the
// tenant tn in process, as inflight does, with f its record.
func (h *consumerHistory) inflightWith(tn string, n byte, f consumerkey.ConsumerInflight) logentry.TablePut {
	h.t.Helper()
	h.streamEvent(tn, n, "")
	k, err := consumerkey.ConsumerInflightKey(testConsumer, tenantOfTest(tn), consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	f.Event, f.AckWaitMicros = testEvent(n, ""), 1e6
	return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerInflight(f)}
}

// stats returns the write of the counts of the tenant tn with the SEEK epoch
// epoch.
func (h *consumerHistory) stats(tn string, epoch uint64) logentry.TablePut {
	h.t.Helper()
	k, err := consumerkey.ConsumerTenantStatsKey(testConsumer, tenantOfTest(tn))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{SeekEpoch: epoch})}
}

// redriveRules is keepRules after which a REDRIVE (operation 0) moves the
// event 2 back from the DLQ, and a delivery with the redrive_count 1 takes
// it.
func redriveRules(t *testing.T, redrive history.Op) *consumerHistory {
	h := newConsumerHistory(t, redrive)
	keep := keepRules(t)
	h.c.consumes, h.c.consumers, h.c.streams, h.lsn, h.now = keep.c.consumes, keep.c.consumers, keep.c.streams, keep.lsn, keep.now
	for l := logentry.LSN(1); l <= h.lsn; l++ {
		h.c.shardOf[l], h.c.leaderTime[l] = shardA, keep.c.leaderTime[l]
	}
	return h
}

func TestTheChecksOfTheConsumersTakeARedriveAndTheDeliveryAfterIt(t *testing.T) {
	h := redriveRules(t, dlqOp(0, "a", "REDRIVE FROM dead_letters(c_test) WHERE type = 't' LIMIT 1", 1))
	dead := h.now
	h.now++
	h.entry(0, h.delDLQ("a", 2, dead), h.redriven("a", 2, h.now, 1, 1))
	h.entry(-1, h.delRedriven("a", 2, h.now, 1), h.inflightWith("a", 2, consumerkey.ConsumerInflight{State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(h.now + 1e6), Token: 21, DeliverCount: 1, RedriveCount: 1, FromRedrive: true}))
	d := h.delivered("a", 2, "", 1, 21)
	d.RedriveCount = 1
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for a REDRIVE and the delivery after it", vs)
	}
}

func TestTheChecksOfTheConsumersReportARedriveThatKeepsTheRedriveCount(t *testing.T) {
	h := redriveRules(t, dlqOp(0, "a", "REDRIVE FROM dead_letters(c_test)", 1))
	dead := h.now
	h.entry(0, h.delDLQ("a", 2, dead), h.redriven("a", 2, h.now, 1, 0))
	expectOnly(t, h.violations(), "EV-1", "of a REDRIVE moves the event e2.0 back from the DLQ of the Consumer c_test with the redrive_count 0")
}

func TestTheChecksOfTheConsumersReportADeliveryThatLosesTheRedriveCount(t *testing.T) {
	h := redriveRules(t, dlqOp(0, "a", "REDRIVE FROM dead_letters(c_test)", 1))
	dead := h.now
	h.entry(0, h.delDLQ("a", 2, dead), h.redriven("a", 2, h.now, 1, 1))
	h.entry(-1, h.delRedriven("a", 2, h.now, 1), h.inflightWith("a", 2, consumerkey.ConsumerInflight{State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(h.now + 1e6), Token: 21, DeliverCount: 1, FromRedrive: true}))
	expectOnly(t, h.violations(), "EV-1", "with the redrive_count 0, and the event had 1 while it waited")
}

func TestTheChecksOfTheConsumersReportAnEventThatLeavesTheDLQWithNoRedrive(t *testing.T) {
	h := redriveRules(t, dlqOp(0, "a", "SELECT 1", 0))
	dead := h.now
	h.entry(-1, h.delDLQ("a", 2, dead), h.redriven("a", 2, h.now, 1, 1))
	expectOnly(t, h.violations(), "EV-3", "in the DLQ of the Consumer c_test, waiting for a delivery with no REDRIVE")
}

func TestTheChecksOfTheConsumersReportARedriveWithAnotherCount(t *testing.T) {
	h := redriveRules(t, dlqOp(0, "a", "REDRIVE FROM dead_letters(c_test)", 2))
	dead := h.now
	h.entry(0, h.delDLQ("a", 2, dead), h.redriven("a", 2, h.now, 1, 1))
	expectOnly(t, h.violations(), "TX-3", "takes 1 events from the DLQ, and the statement returned the count 2")
}

// keyRedriveRules is a history in which the REDRIVE of the idempotency key
// k of the tenant a commits twice. Operation 0 REDRIVEs the empty DLQ and
// gets the count 0. Operation 1 purges the tenant, which removes the record
// of the key. Then the entries of keepRules move the event 2 to the DLQ, and
// operation 2, a twin of operation 0 that started after the purge, runs the
// REDRIVE again, moves the event 2 back from the DLQ, and gets the count
// count. Each entry of the key is of the batch of operation 0, as apply
// finds the batch of an entry by its marker.
func keyRedriveRules(t *testing.T, count uint64) *consumerHistory {
	t.Helper()
	redrive := func(id int, count uint64) history.Op {
		return history.Op{
			ID: id, Request: &history.Request{Tenant: opt.Some("a"), Body: history.ExecuteTxRequest{Key: opt.Some("k"), Steps: []history.Step{{SQL: "REDRIVE FROM dead_letters(c_test)"}, workload.MarkerStepIn("a", 1)}}},
			Outcome: history.OK, Invoked: 2 * id, Ended: 2*id + 1, Response: &history.Response{Results: []history.StepResult{{Count: count}, {Count: 1}}},
		}
	}
	purge := history.Op{
		ID: 1, Request: &history.Request{Tenant: opt.Some("a"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "PURGE TENANT"}, workload.MarkerStepIn("a", 2)}}},
		Outcome: history.OK, Invoked: 2, Ended: 3, Response: &history.Response{Results: []history.StepResult{{Count: 0}, {Count: 1}}},
	}
	h := newConsumerHistory(t, redrive(0, 0), purge, redrive(2, count))
	h.settleKeepRules()
	h.entry(0)
	h.entry(1)
	h.keepRules()
	dead := h.now
	h.now++
	h.entry(0, h.delDLQ("a", 2, dead), h.redriven("a", 2, h.now, 1, 1))
	h.c.assignMultiCommitOps()
	return h
}

// The sends of an idempotency key share the marker of their batch, so the
// key that commits again after PURGE TENANT has two commits of one marker.
// Each commit has the count of the send that made it: the second, of the
// twin, took one event from the DLQ, and the twin got the count 1.
func TestTheChecksOfTheConsumersTakeTheCountOfTheSendThatMadeTheCommit(t *testing.T) {
	h := keyRedriveRules(t, 1)
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for a REDRIVE of a key that committed again after PURGE TENANT", vs)
	}
}

// The count of the commit of the twin is the count that the twin got: a
// twin that got another count breaks TX-3.
func TestTheChecksOfTheConsumersReportACountOfTheSendThatMadeTheCommit(t *testing.T) {
	h := keyRedriveRules(t, 2)
	expectOnly(t, h.violations(), "TX-3", "the REDRIVE of the Consumer c_test of operation 2 of the tenant a takes 1 events from the DLQ, and the statement returned the count 2")
}

// A REDRIVE with LIMIT 1 moves the oldest event of the DLQ that it selects.
func TestTheChecksOfTheConsumersReportARedriveThatSkipsTheOldestEvent(t *testing.T) {
	h := redriveRules(t, dlqOp(0, "a", "REDRIVE FROM dead_letters(c_test) WHERE type = 't' LIMIT 1", 1))
	h.now++
	if d, ok := deliveryOf(h.receiptOf("a", 3, 31)); ok {
		h.c.consumers.settles[d] = append(h.c.consumers.settles[d], &settleAct{action: history.SettleTerm, ev: d.ev, token: d.token})
	}
	h.entry(-1, h.pending("a", 3, ""))
	h.entry(-1, h.delPending("a", 3), h.inflight("a", 3, "", 1, 31, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", 3), h.dlq("a", 3, 100, consumerkey.DeadLetterTerm))
	newer := h.now
	h.now++
	h.entry(0, h.delDLQ("a", 3, newer), h.redriven("a", 3, h.now, 1, 1))
	expectOnly(t, h.violations(), "TX-3", "leaves the event e2.0 in the DLQ, which it selects")
}

// A REDRIVE puts its events after each event that waits: an event that
// waits before them breaks the order of the queue.
func TestTheChecksOfTheConsumersReportARedriveBeforeAWaitingEvent(t *testing.T) {
	h := redriveRules(t, dlqOp(0, "a", "REDRIVE FROM dead_letters(c_test)", 1))
	h.entry(-1, h.pending("a", 5, ""))
	dead := h.now - 0
	h.entry(0, h.delDLQ("a", 2, dead), h.redriven("a", 2, 0, 1, 1))
	expectOnly(t, h.violations(), "EV-6", "puts the event e2.0 before the event e5.0, which waited before it")
}

// The queue orders an event that a REDRIVE moved back by the place that the
// REDRIVE gave it, not by its visible_at: an event that became visible
// after it, but waited before the REDRIVE, goes first.
func TestTheChecksOfTheConsumersReportARedrivenEventDeliveredBeforeAnOlderPlace(t *testing.T) {
	h := redriveRules(t, dlqOp(0, "a", "REDRIVE FROM dead_letters(c_test)", 1))
	h.entry(-1, h.pending("a", 5, ""))
	dead := h.now
	h.entry(0, h.delDLQ("a", 2, dead), h.redriven("a", 2, h.now, 1, 1))
	h.entry(-1, h.delRedriven("a", 2, h.now, 1), h.inflightWith("a", 2, consumerkey.ConsumerInflight{State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(h.now + 1e6), Token: 21, DeliverCount: 1, RedriveCount: 1, FromRedrive: true}))
	expectOnly(t, h.violations(), "EV-5", "delivers the event e2.0 of the tenant a to the Consumer c_test first, and the older event e5.0 waits")
}

// A delete from the DLQ takes its event out of the state of the Consumer,
// and only a SEEK of its tenant gives it again.
func TestTheChecksOfTheConsumersTakeAnEventThatASeekGivesAfterADeleteFromTheDLQ(t *testing.T) {
	ops := []history.Op{
		dlqOp(0, "a", "DELETE FROM dead_letters(c_test) WHERE dead_letter_reason = 'TERM'", 1),
		dlqOp(1, "a", "SEEK CONSUMER c_test TO EARLIEST", 0),
	}
	for _, seek := range []bool{true, false} {
		h := redriveRules(t, ops[0])
		h.addOp(ops[1])
		dead := h.now
		h.entry(0, h.delDLQ("a", 2, dead))
		op := -1
		if seek {
			op = 1
		}
		h.entry(op, h.stats("a", 1), h.pending("a", 1, ""), h.pending("a", 2, ""))
		vs := h.violations()
		if seek && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for an event that a SEEK gives again after a delete from the DLQ", vs)
		}
		if !seek {
			expectOnly(t, vs, "EV-3", "again with no REDRIVE, and with no SEEK of its tenant after it left the DLQ")
		}
		h.c.countConsumerScenes()
		if n := h.c.Scenes()[SceneDLQLimitDeleted]; n != 0 {
			t.Errorf("the delete from the DLQ counts %d scenes of %s, want 0", n, SceneDLQLimitDeleted)
		}
	}
}

// redriveSeekRules is redriveRules after which a delivery takes the event 2
// with the redrive_count 1, and a SEEK TO SEQ 2 (operation 1) gives the
// event 2 again with the redrive_count count.
func redriveSeekRules(t *testing.T, count uint64) *consumerHistory {
	t.Helper()
	ops := []history.Op{
		dlqOp(0, "a", "REDRIVE FROM dead_letters(c_test)", 1),
		dlqOp(1, "a", "SEEK CONSUMER c_test TO SEQ 2", 0),
	}
	h := redriveRules(t, ops[0])
	h.addOp(ops[1])
	dead := h.now
	h.now++
	h.entry(0, h.delDLQ("a", 2, dead), h.redriven("a", 2, h.now, 1, 1))
	h.entry(-1, h.delRedriven("a", 2, h.now, 1), h.inflightWith("a", 2, consumerkey.ConsumerInflight{State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(h.now + 1e6), Token: 21, DeliverCount: 1, RedriveCount: 1, FromRedrive: true}))
	span, kerr := consumerkey.ConsumerTransientSpan(testConsumer, tenantOfTest("a"))
	if kerr != nil {
		t.Fatal(kerr)
	}
	again := h.pending("a", 2, "")
	again.Value = consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: testEvent(2, ""), RedriveCount: count})
	h.entry(1, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}, h.stats("a", 1), again)
	return h
}

// A SEEK gives an event that came back from the DLQ again with the
// redrive_count 0, and the deliveries after it count the REDRIVEs from 0.
func TestTheChecksOfTheConsumersTakeASeekThatResetsTheRedriveCount(t *testing.T) {
	h := redriveSeekRules(t, 0)
	h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 22, h.now+1e6, false))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for a SEEK that gives a redriven event with the redrive_count 0", vs)
	}
}

func TestTheChecksOfTheConsumersReportASeekThatKeepsTheRedriveCount(t *testing.T) {
	h := redriveSeekRules(t, 1)
	expectOnly(t, h.violations(), "EV-1", "gives the event e2.0 with the redrive_count 1 for the Consumer c_test, and 0 committed REDRIVEs")
}

// seekHistory returns a history whose operation 0 is a SEEK of the tenant a
// with the statement sql, after the event 1 was delivered and ACKed.
func seekHistory(t *testing.T, sql string) *consumerHistory {
	h := newConsumerHistory(t, dlqOp(0, "a", sql, 0))
	h.settled(h.receiptOf("a", 1, 11), history.SettleAck)
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", 1))
	return h
}

func TestTheChecksOfTheConsumersTakeAnAckedEventThatASeekGivesAgain(t *testing.T) {
	h := seekHistory(t, "SEEK CONSUMER c_test TO EARLIEST")
	span, err := consumerkey.ConsumerTransientSpan(testConsumer, tenantOfTest("a"))
	if err != nil {
		t.Fatal(err)
	}
	h.entry(0, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}, h.stats("a", 1), h.pending("a", 1, ""), h.pending("a", 2, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 21, h.now+1e6, false))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for an event that a SEEK gives again after its ACK", vs)
	}
}

func TestTheChecksOfTheConsumersReportASeekThatGivesAnEventBeforeItsPlace(t *testing.T) {
	h := seekHistory(t, "SEEK CONSUMER c_test TO SEQ 2")
	h.entry(0, h.stats("a", 1), h.pending("a", 1, ""), h.pending("a", 2, ""))
	expectOnly(t, h.violations(), "EV-3", "the SEEK TO SEQ 2 of its tenant at LSN 4 does not take it")
}

func TestTheChecksOfTheConsumersReportASeekThatGivesAnEventOfTheDLQ(t *testing.T) {
	h := redriveRules(t, dlqOp(0, "a", "SEEK CONSUMER c_test TO EARLIEST", 0))
	h.entry(0, h.stats("a", 1), h.pending("a", 1, ""), h.pending("a", 2, ""))
	expectOnly(t, h.violations(), "EV-3", "is in the DLQ of the Consumer c_test and waiting for a delivery too, with no REDRIVE")
}

// A SEEK ends the deliveries of its tenant: a settlement of a delivery from
// before it breaks EV-4, and a settlement that fails with RECEIPT_INVALID
// counts the scene.
func TestTheChecksOfTheConsumersReportASettlementOfADeliveryFromBeforeASeek(t *testing.T) {
	h := newConsumerHistory(t, dlqOp(0, "a", "SEEK CONSUMER c_test TO LATEST", 0))
	h.settled(h.receiptOf("a", 1, 11), history.SettleAck)
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.entry(0, h.stats("a", 1))
	h.entry(-1, h.delInflight("a", 1))
	expectOnly(t, h.violations(), "EV-4", "the delivery started at LSN 2, before the SEEK of its tenant at LSN 3")
}

func TestTheScenesOfTheConsumersCountASettlementThatASeekRejected(t *testing.T) {
	h := newConsumerHistory(t, dlqOp(0, "a", "SEEK CONSUMER c_test TO LATEST", 0))
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	span, err := consumerkey.ConsumerTransientSpan(testConsumer, tenantOfTest("a"))
	if err != nil {
		t.Fatal(err)
	}
	h.entry(0, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}, h.stats("a", 1))
	h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
		Actions: []history.Settlement{{Receipt: h.receiptOf("a", 1, 11), Action: history.SettleAck}}, Outcome: history.OK, Reasons: []string{"RECEIPT_INVALID"},
	}})
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for a SEEK that ends a delivery", vs)
	}
	h.c.countConsumerScenes()
	if n := h.c.Scenes()[SceneSeekStaleSettleRejected]; n != 1 {
		t.Errorf("the record has %d scenes of %s, want 1", n, SceneSeekStaleSettleRejected)
	}
}

func TestTheChecksOfTheConsumersReportAReceiptOfAnotherSeekEpoch(t *testing.T) {
	h := newConsumerHistory(t)
	h.entry(-1, h.pending("a", 1, ""), h.stats("a", 1))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false), h.stats("a", 1))
	h.delivered("a", 1, "", 1, 11)
	expectOnly(t, h.violations(), "EV-4", "whose receipt names the SEEK epoch 0 of its tenant, and the tenant had the epoch 1")
}

func TestTheChecksOfTheConsumersReportARedeliveryThatSkipsADeliverCount(t *testing.T) {
	h := newConsumerHistory(t)
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.now += 2e6
	h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now, true))
	h.entry(-1, h.inflight("a", 1, "", 3, 12, h.now+1e6, false))
	expectOnly(t, h.violations(), "EV-1", "again with the deliver_count 3, the redrive_count 0, and 0 DEFERs, after the delivery 1")
}

// deferred returns the write of the event n of the tenant tn in process,
// deferred after the delivery with the deliver_count count and the token
// token, with defers DEFERs, until dueAt.
func (h *consumerHistory) deferred(tn string, n byte, count, token, defers uint64, dueAt int64) logentry.TablePut {
	h.t.Helper()
	return h.inflightWith(tn, n, consumerkey.ConsumerInflight{State: consumerkey.StateDeferred, DueAt: ids.EpochMicros(dueAt), Token: token, DeliverCount: count, DeferCount: defers})
}

// A DEFER that commits makes the event wait in the state deferred with one
// more DEFER and the same deliver_count and redrive_count, below max_defer,
// and the delivery after it keeps the deliver_count. A DEFER that leaves the
// event waiting for a redelivery, or that comes at max_defer, breaks EV-4. A
// DEFER that changes the deliver_count or the redrive_count, and a delivery
// after a DEFER that counts one more delivery, break EV-1.
func TestTheChecksOfTheConsumersFollowADefer(t *testing.T) {
	for _, tc := range []struct {
		name string
		// defers is the number of the DEFERs of the delivery 1 with the
		// token 11, and maxDefer the max_defer of the Consumer, or the
		// default for 0.
		defers, maxDefer uint64
		// after is the event after the DEFER of the delivery 1 with the
		// token 11, and again its delivery after it.
		after, again func(h *consumerHistory) logentry.TablePut
		check, want  string
	}{
		{
			name:  "a DEFER that counts one more delivery",
			after: func(h *consumerHistory) logentry.TablePut { return h.deferred("a", 1, 2, 11, 1, h.now) },
			check: "EV-1", want: "defers the event e1.0 for the Consumer c_test with the deliver_count 2, the redrive_count 0, and 1 DEFERs",
		},
		{
			name: "a DEFER that changes the redrive_count",
			after: func(h *consumerHistory) logentry.TablePut {
				return h.inflightWith("a", 1, consumerkey.ConsumerInflight{State: consumerkey.StateDeferred, DueAt: ids.EpochMicros(h.now), Token: 11, DeliverCount: 1, DeferCount: 1, RedriveCount: 1})
			},
			check: "EV-1", want: "defers the event e1.0 for the Consumer c_test with the deliver_count 1, the redrive_count 1, and 1 DEFERs",
		},
		{
			name:   "a DEFER below max_defer",
			defers: 1, maxDefer: 2,
			after: func(h *consumerHistory) logentry.TablePut { return h.deferred("a", 1, 1, 11, 2, h.now) },
		},
		{
			name:   "a DEFER at max_defer",
			defers: 2, maxDefer: 2,
			after: func(h *consumerHistory) logentry.TablePut { return h.deferred("a", 1, 1, 11, 3, h.now) },
			check: "EV-4", want: "after 2 DEFERs, and max_defer is 2, so the DEFER moves it to the DLQ",
		},
		{
			name:  "a DEFER and a delivery that keeps the deliver_count",
			after: func(h *consumerHistory) logentry.TablePut { return h.deferred("a", 1, 1, 11, 1, h.now) },
			again: func(h *consumerHistory) logentry.TablePut {
				return h.inflightWith("a", 1, consumerkey.ConsumerInflight{State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(h.now + 1e6), Token: 12, DeliverCount: 1, DeferCount: 1})
			},
		},
		{
			name:  "a delivery after a DEFER that counts one more",
			after: func(h *consumerHistory) logentry.TablePut { return h.deferred("a", 1, 1, 11, 1, h.now) },
			again: func(h *consumerHistory) logentry.TablePut {
				return h.inflightWith("a", 1, consumerkey.ConsumerInflight{State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(h.now + 1e6), Token: 12, DeliverCount: 2, DeferCount: 1})
			},
			check: "EV-1", want: "again with the deliver_count 2, the redrive_count 0, and 1 DEFERs, after the delivery 1 in the state 3",
		},
		{
			name:  "a DEFER that leaves the event waiting for a redelivery",
			after: func(h *consumerHistory) logentry.TablePut { return h.inflight("a", 1, "", 1, 11, h.now, true) },
			check: "EV-4", want: "the DEFER of the event e1.0 to the Consumer c_test commits at LSN 3",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newConsumerHistory(t)
			if tc.maxDefer != 0 {
				h.c.consumers.defs[testConsumer].MaxDefer = tc.maxDefer
			}
			h.settled(h.receiptOf("a", 1, 11), history.SettleDefer)
			h.entry(-1, h.pending("a", 1, ""))
			h.entry(-1, h.delPending("a", 1), h.inflightWith("a", 1, consumerkey.ConsumerInflight{State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(h.now + 1e6), Token: 11, DeliverCount: 1, DeferCount: tc.defers}))
			h.entry(-1, tc.after(h))
			if tc.again != nil {
				h.entry(-1, tc.again(h))
			}
			if tc.check == "" {
				if vs := h.violations(); len(vs) > 0 {
					t.Fatalf("the checks of the Consumers report %v", vs)
				}
				return
			}
			expectOnly(t, h.violations(), tc.check, tc.want)
		})
	}
}

// A REDRIVE that moves events while the Consumer has an event in delivery
// counts the scene.
func TestTheScenesOfTheConsumersCountARedriveWhileDelivering(t *testing.T) {
	h := redriveRules(t, dlqOp(0, "a", "REDRIVE FROM dead_letters(c_test)", 1))
	h.entry(-1, h.pending("b", 5, ""))
	h.entry(-1, h.delPending("b", 5), h.inflight("b", 5, "", 1, 51, h.now+1e6, false))
	dead := h.now
	h.entry(0, h.delDLQ("a", 2, dead), h.redriven("a", 2, h.now, 1, 1))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v", vs)
	}
	if n := h.c.consumers.scenes[SceneRedriveWhileDelivering]; n != 1 {
		t.Errorf("the history has %d scenes of %s, want 1", n, SceneRedriveWhileDelivering)
	}
}

// A probe of the REDRIVE near the limit of the writes that failed with
// TX_TOO_LARGE counts the scene once the REDRIVEs with a LIMIT after it
// moved events, and then none.
func TestTheScenesOfTheConsumersCountTheRedrivesWithALimitAfterAProbe(t *testing.T) {
	probe := dlqOp(0, "a", "REDRIVE FROM dead_letters(c_test)", 0)
	ex, _ := probe.Request.ExecuteTx()
	ex.RedriveProbe = true
	probe.Request.Body = ex
	probe.Outcome, probe.Reason, probe.ErrorLimit, probe.Response = history.Fail, "TX_TOO_LARGE", "writes", nil
	for _, tc := range []struct {
		counts []uint64
		want   uint64
	}{
		{[]uint64{2, 1, 0}, 1},
		{[]uint64{0}, 0},
		{[]uint64{2, 2}, 0},
	} {
		ops := []history.Op{probe}
		for k, n := range tc.counts {
			ops = append(ops, dlqOp(k+1, "a", "REDRIVE FROM dead_letters(c_test) LIMIT 2", n))
		}
		h := newConsumerHistory(t, ops...)
		if got := h.c.redriveDrains(); got != tc.want {
			t.Errorf("the REDRIVEs with the counts %v after the probe count %d scenes, want %d", tc.counts, got, tc.want)
		}
	}
}

// transient returns the range of the state of the tenant tn that a SEEK
// replaces.
func (h *consumerHistory) transient(tn string) logentry.TableDeleteRange {
	h.t.Helper()
	span, err := consumerkey.ConsumerTransientSpan(testConsumer, tenantOfTest(tn))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}
}

// seekGoesOn returns the write of the key that says that the SEEK of the
// tenant tn gives events in later entries.
func (h *consumerHistory) seekGoesOn(tn string) logentry.TablePut {
	h.t.Helper()
	k, err := consumerkey.ConsumerSeekKey(testConsumer, tenantOfTest(tn))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: []byte{}}
}

// A SEEK gives each event of its tenant that its Stream holds as visible and
// that its place takes, also an event that it gives in no later entry, as a
// SEEK TO SEQ with no backfill would leave.
func TestTheChecksOfTheConsumersReportASeekThatDoesNotGiveAnEvent(t *testing.T) {
	h := seekHistory(t, "SEEK CONSUMER c_test TO SEQ 1")
	h.entry(0, h.transient("a"), h.stats("a", 1), h.pending("a", 2, ""))
	expectOnly(t, h.violations(), "EV-2", "the SEEK TO SEQ 1 of the Consumer c_test of the tenant a committed at LSN 4, and the event e1.0, which its Stream held as visible then and which the SEEK takes, did not wait for a delivery after it")
}

// A SEEK whose key among the tenants whose SEEK goes on stays gives the rest
// of its events in later entries, which the run did not reach.
func TestTheChecksOfTheConsumersTakeASeekThatGoesOn(t *testing.T) {
	h := seekHistory(t, "SEEK CONSUMER c_test TO EARLIEST")
	h.entry(0, h.transient("a"), h.stats("a", 1), h.seekGoesOn("a"))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for a SEEK that gives its events in later entries", vs)
	}
}

// An event that a delete took out of the DLQ is an event that a later SEEK
// gives again, as an event that a SEEK keeps in the DLQ is not.
func TestTheChecksOfTheConsumersReportASeekThatDoesNotGiveAnEventDeletedFromTheDLQ(t *testing.T) {
	h := redriveRules(t, dlqOp(0, "a", "DELETE FROM dead_letters(c_test)", 1))
	h.addOp(dlqOp(1, "a", "SEEK CONSUMER c_test TO EARLIEST", 0))
	h.entry(0, h.delDLQ("a", 2, h.now))
	h.entry(1, h.transient("a"), h.stats("a", 1), h.pending("a", 1, ""))
	expectOnly(t, h.violations(), "EV-2", "and the event e2.0, which its Stream held as visible then and which the SEEK takes, did not wait for a delivery after it")
}

// An event leaves the DLQ only with a cause: a SEEK that deletes it, with a
// key or with a range that keeps the counts of its tenant, breaks EV-2.
func TestTheChecksOfTheConsumersReportADepartureFromTheDLQInASeek(t *testing.T) {
	for _, ranged := range []bool{false, true} {
		h := redriveRules(t, dlqOp(0, "a", "SEEK CONSUMER c_test TO EARLIEST", 0))
		var del logentry.Mutation = h.delDLQ("a", 2, h.now)
		if ranged {
			span, err := consumerkey.ConsumerDLQSpan(testConsumer, tenantOfTest("a"))
			if err != nil {
				t.Fatal(err)
			}
			del = logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}
		}
		h.entry(0, h.transient("a"), h.stats("a", 1), h.pending("a", 1, ""), del)
		expectOnly(t, h.violations(), "EV-2", "deletes the event e2.0 from the DLQ of the Consumer c_test with no delete from the DLQ of its tenant, no deletion of the state of its tenant, and no limit of the DLQ that it passes")
	}
}

// A SEEK whose backfill gives its events in a later entry, and whose key
// among the tenants whose SEEK goes on that entry deletes, counts the scene.
// A SEEK whose entry gives each of its events, and a backfill that a later
// SEEK of the tenant replaces, count none.
func TestTheScenesOfTheConsumersCountASeekWhoseBackfillEnds(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(h *consumerHistory, ended logentry.TableDelete)
		want uint64
	}{
		{"backfill", func(h *consumerHistory, ended logentry.TableDelete) {
			h.entry(0, h.transient("a"), h.stats("a", 1), h.pending("a", 1, ""), h.seekGoesOn("a"))
			h.entry(-1, h.pending("a", 2, ""), ended)
		}, 1},
		{"one entry", func(h *consumerHistory, _ logentry.TableDelete) {
			h.entry(0, h.transient("a"), h.stats("a", 1), h.pending("a", 1, ""), h.pending("a", 2, ""))
		}, 0},
		{"replaced", func(h *consumerHistory, ended logentry.TableDelete) {
			h.entry(0, h.transient("a"), h.stats("a", 1), h.pending("a", 1, ""), h.seekGoesOn("a"))
			h.entry(-1, h.pending("a", 2, ""))
			h.entry(1, h.transient("a"), h.stats("a", 2), ended)
		}, 0},
	} {
		h := seekHistory(t, "SEEK CONSUMER c_test TO EARLIEST")
		h.addOp(dlqOp(1, "a", "SEEK CONSUMER c_test TO LATEST", 0))
		key, kerr := consumerkey.ConsumerSeekKey(testConsumer, tenantOfTest("a"))
		if kerr != nil {
			t.Fatal(kerr)
		}
		tc.run(h, logentry.TableDelete{Key: key})
		if vs := h.violations(); len(vs) > 0 {
			t.Fatalf("%s: the checks of the Consumers report %v", tc.name, vs)
		}
		h.c.countConsumerScenes()
		if n := h.c.Scenes()[SceneSeekBackfilled]; n != tc.want {
			t.Errorf("%s: the history has %d scenes of %s, want %d", tc.name, n, SceneSeekBackfilled, tc.want)
		}
	}
}

// The counts of a tenant are on the shard of the tenant: an entry of another
// shard that writes the state of the Consumer there, under the prefix of no
// tenant, keeps the SEEK of the events with no tenant, whose backfill then
// gives an ACKed event again.
func TestTheChecksOfTheConsumersKeepASeekOfNoTenantAcrossAnEntryOfAnotherShard(t *testing.T) {
	h := newConsumerHistory(t, dlqOp(0, "", "SEEK CONSUMER c_test TO EARLIEST", 0))
	h.settled(h.receiptOf("", 1, 11), history.SettleAck)
	h.entry(-1, h.pending("", 1, ""), h.pending("", 2, ""))
	h.entry(-1, h.delPending("", 1), h.inflight("", 1, "", 1, 11, h.now+1e6, false))
	h.entry(-1, h.delInflight("", 1))
	h.entry(0, h.transient(""), h.stats("", 1), h.pending("", 2, ""), h.seekGoesOn(""))
	h.entryOn("shard_2", -1, logentry.TablePut{Key: consumerkey.ConsumerShardMetaKey(testConsumer), Value: []byte{}})
	key, err := consumerkey.ConsumerSeekKey(testConsumer, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	h.entry(-1, h.pending("", 1, ""), logentry.TableDelete{Key: key})
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v", vs)
	}
	h.c.countConsumerScenes()
	if n := h.c.Scenes()[SceneSeekBackfilled]; n != 1 {
		t.Errorf("the history has %d scenes of %s, want 1", n, SceneSeekBackfilled)
	}
}

// While the backfill of a SEEK of a tenant goes on, the events that wait
// after its cursor take no delivery, so an entry that delivers to another
// tenant only keeps EV-8. Without the backfill, the tenant could take one.
func TestTheChecksOfTheConsumersTakeTheEventsAfterTheCursorOfABackfillForWaiting(t *testing.T) {
	for _, backfill := range []bool{true, false} {
		h := newConsumerHistory(t)
		h.c.consumers.defs[testConsumer].MaxInflightPerTenant = opt.Some[uint64](3)
		k, err := consumerkey.ConsumerTenantStatsKey(testConsumer, tenantOfTest("b"))
		if err != nil {
			t.Fatal(err)
		}
		stats := consumerkey.ConsumerTenantStats{SeekEpoch: 1, SeekBackfill: optWhen(backfill, consumerkey.ConsumerSeekBackfill{At: 4, Seq: 4, Until: 10})}
		h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""), h.pending("a", 3, ""), h.pending("b", 5, ""), h.pending("b", 6, ""),
			logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerTenantStats(stats)})
		var muts []logentry.Mutation
		for n := byte(1); n <= 3; n++ {
			muts = append(muts, h.delPending("a", n), h.inflight("a", n, "", 1, uint64(10+n), h.now+1e6, false))
		}
		h.entry(-1, muts...)
		vs := h.violations()
		if backfill && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a tenant whose events wait after the cursor of a backfill", vs)
		}
		if !backfill {
			expectOnly(t, vs, "EV-8", "delivers 3 events of the tenant a and 0 events of the tenant b")
		}
	}
}

// asQueue makes testConsumer a Queue with the limits size and perTenant in
// bytes, or none for 0, and the limit max of the events in process of its
// events of no tenant.
func (h *consumerHistory) asQueue(size, perTenant, max uint64) {
	q := &catalog.Queue{
		ID:                    catalog.ObjectID(testConsumer),
		HasMaxSize:            size > 0,
		MaxSizeBytes:          size,
		HasMaxSizePerTenant:   perTenant > 0,
		MaxSizePerTenantBytes: perTenant,
		DeliveryPolicy:        catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](max), AckWait: ids.DurationMicros(1e6), MaxDeliver: 3, MaxDefer: 2},
		TenantDeliveryLimits:  catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
	}
	h.c.consumers.queues[testConsumer], h.c.consumers.defs[testConsumer] = q, queueAsConsumer(q)
}

// queueEvent makes the event n of the tenant tn an event of the Queue that
// the entry at lsn appended, visible at its commit.
func (h *consumerHistory) queueEvent(tn string, n byte, lsn logentry.LSN) {
	ev := testEvent(n, "")
	h.c.streams.byID[consumerEventID(n)] = &committedEvent{
		event:  logentry.StreamEvent{EventID: consumerEventID(n), Seq: ev.Seq, VisibleAt: int64(ev.VisibleAt), HasTenant: tn != "", TenantTypeID: sqlmodel.TenantType, Tenant: tn, Payload: loadEventBytes("t", fmt.Sprintf("e%d.0;", n))},
		stream: logentry.StreamID(testConsumer), lsn: lsn,
	}
}

// An event of a Queue waits for a delivery from the entry that appends it
// visible, and not from a later entry: the Queue has no index of the
// visible events that would hold it.
func TestTheChecksOfTheQueuesReportAnEventThatWaitsAfterItsEntry(t *testing.T) {
	for _, late := range []bool{false, true} {
		h := newConsumerHistory(t)
		h.asQueue(0, 0, 0)
		h.queueEvent("a", 1, 1)
		if late {
			h.entry(-1)
		}
		h.entry(-1, h.pending("a", 1, ""))
		vs := h.violations()
		if !late && len(vs) > 0 {
			t.Errorf("the checks of the Queues report %v for an event that waits from its own entry", vs)
		}
		if late {
			expectOnly(t, vs, "EV-5", "for the Queue c_test, and does not make the event visible")
		}
	}
}

// The events of a Queue that are not settled count in its max_size and
// its max_size_per_tenant.
func TestTheChecksOfTheQueuesReportAQueueOverItsLimits(t *testing.T) {
	for _, perTenant := range []bool{false, true} {
		h := newConsumerHistory(t)
		if perTenant {
			h.asQueue(0, 150, 0)
		} else {
			h.asQueue(150, 0, 0)
		}
		h.queueEvent("a", 1, 1)
		h.queueEvent("a", 2, 1)
		h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""))
		want := "more than its max_size of 150 bytes"
		if perTenant {
			want = "more than its max_size_per_tenant of 150 bytes"
		}
		expectOnly(t, h.violations(), "EV-9", want)
	}
}

// A Queue without TENANT KEY delivers first at most max_inflight events.
func TestTheChecksOfTheQueuesReportAGlobalQueueOverMaxInflight(t *testing.T) {
	for _, max := range []uint64{2, 1} {
		h := newConsumerHistory(t)
		h.asQueue(0, 0, max)
		h.queueEvent("", 1, 1)
		h.queueEvent("", 2, 1)
		h.entry(-1, h.pending("", 1, ""), h.pending("", 2, ""))
		h.entry(-1, h.delPending("", 1), h.inflight("", 1, "", 1, 11, h.now+1e6, false), h.delPending("", 2), h.inflight("", 2, "", 1, 12, h.now+1e6, false))
		vs := h.violations()
		if max == 2 && len(vs) > 0 {
			t.Errorf("the checks of the Queues report %v for two events in process under max_inflight 2", vs)
		}
		if max == 1 {
			expectOnly(t, vs, "EV-7", "more than its max_inflight of 1")
		}
	}
}

// An event that an INSERT INTO dead_letters() put in the DLQ of another
// Consumer is not delivered (EV-3), and an event enters a DLQ from no state
// only by such an INSERT (TX-2).
func TestTheChecksOfTheConsumersReportAnEventOfTheDLQOfAnotherConsumer(t *testing.T) {
	h := newConsumerHistory(t)
	h.streamEvent("a", 1, "")
	h.c.streams.byID[consumerEventID(1)].dlqOf = "c_other"
	h.entry(-1, h.pending("a", 1, ""))
	expectOnly(t, h.violations(), "EV-3", "put the event in the DLQ of c_other alone")

	h = newConsumerHistory(t)
	h.streamEvent("a", 1, "")
	h.entry(-1, h.dlq("a", 1, 100, consumerkey.DeadLetterTerm))
	expectOnly(t, h.violations(), "TX-2", "and no INSERT INTO dead_letters() of its batch emits it in that entry")
}

// An INSERT INTO dead_letters() puts its event in the DLQ with the values
// that its statement gives.
func TestTheChecksOfTheConsumersFollowAnInsertIntoTheDLQ(t *testing.T) {
	for _, reason := range []consumerkey.DeadLetterReason{consumerkey.DeadLetterTerm, consumerkey.DeadLetterMaxDeliver} {
		op := history.Op{ID: 0, Request: &history.Request{Tenant: opt.Some("a"), Body: history.ExecuteTxRequest{Steps: []history.Step{
			{SQL: "INSERT INTO dead_letters(c_test) (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue("t"), history.BytesValue([]byte("e1.0;"))}},
		}}}, Outcome: history.OK}
		h := newConsumerHistory(t, op)
		g, err := types.NullableOf(types.Of(types.String))
		if err != nil {
			t.Fatal(err)
		}
		h.c.streams.tables["ev_test"] = sqlmodel.EventTable(1, catalog.EventSchema{
			ColumnSchema: catalog.ColumnSchema{
				Columns: []catalog.Column{
					{ID: 1, Name: "g", Type: g}, {ID: 2, Name: "type", Type: types.Of(types.String)}, {ID: 3, Name: "payload", Type: types.Of(types.Bytes)},
				},
			},
		})
		workload.ConsumerSpecs = append(workload.ConsumerSpecs, workload.ConsumerSpec{Name: "c_test", Stream: "ev_test"})
		t.Cleanup(func() { workload.ConsumerSpecs = workload.ConsumerSpecs[:len(workload.ConsumerSpecs)-1] })
		h.streamEvent("a", 1, "")
		h.c.streams.byID[consumerEventID(1)].lsn = 1
		h.entry(0, h.dlq("a", 1, 100, reason))
		vs := h.violations()
		if reason == consumerkey.DeadLetterTerm && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for an INSERT INTO dead_letters() that keeps its values", vs)
		}
		if reason != consumerkey.DeadLetterTerm {
			expectOnly(t, vs, "TX-2", "with the reason MAX_DELIVER")
		}
	}
}

// A SEEK keeps the events that a REDRIVE moved back out of the Stream.
func TestTheChecksOfTheConsumersReportASeekThatDeletesAnEventOutOfTheStream(t *testing.T) {
	for _, out := range []bool{false, true} {
		h := newConsumerHistory(t, dlqOp(0, "a", "SEEK CONSUMER c_test TO EARLIEST", 0))
		band := consumerkey.BandInStream
		if out {
			band = consumerkey.BandOutOfStream
		}
		h.streamEvent("a", 1, "")
		ev := testEvent(1, "")
		k, err := consumerkey.ConsumerPendingKey(testConsumer, tenantOfTest("a"), band, consumerkey.VisibleQueuePos(ev), consumerEventID(1))
		if err != nil {
			t.Fatal(err)
		}
		h.entry(-1, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev})})
		h.entry(0, logentry.TableDeleteRange{Lower: k, Upper: append(slices.Clone(k), 0)}, h.stats("a", 1))
		vs := slices.DeleteFunc(h.violations(), func(v history.Violation) bool {
			return v.Invariant == "EV-2" && strings.Contains(v.Message, "did not wait for a delivery after it")
		})
		if !out && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a SEEK that deletes an event of the band in the Stream", vs)
		}
		if out {
			expectOnly(t, vs, "EV-2", "which a REDRIVE moved back out of its Stream, and a SEEK keeps such events")
		}
	}
}

// An event whose ack_wait passed waits from retry_delay_min up to
// retry_delay_max for its redelivery.
func TestTheChecksOfTheConsumersReportABackoffOutOfItsBounds(t *testing.T) {
	for _, wait := range []int64{5e3, 1e3, 30e3} {
		h := newConsumerHistory(t)
		d := testConsumerDef()
		d.RetryDelayMin, d.RetryDelayMax = 5e3, 20e3
		h.c.consumers.defs[testConsumer] = d
		h.entry(-1, h.pending("a", 1, ""))
		h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
		h.now += 2e6
		h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now+wait, true))
		vs := h.violations()
		if wait == 5e3 && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a backoff of %d microseconds", vs, wait)
		}
		if wait != 5e3 {
			expectOnly(t, vs, "EV-2", "out of retry_delay_min 5000 and retry_delay_max 20000")
		}
	}
}

// A stream of Consume of one tenant gets the events of that tenant alone.
func TestTheChecksOfTheConsumersReportADeliveryOfAnotherTenantToAStreamOfOneTenant(t *testing.T) {
	for _, tenant := range []string{"a", "b"} {
		h := newConsumerHistory(t)
		h.entry(-1, h.pending("a", 1, ""))
		h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
		h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Index: 0, Kind: history.ConsumeDelivery, Consumer: "c_test", OneTenant: tenant, Delivery: &history.DeliveryRecord{
			Receipt: h.receiptOf("a", 1, 11), EventID: EventIDText(consumerEventID(1)), Seq: 1, Type: "t", Tenant: "a", DeliverCount: 1, AckWaitMicros: 1e6, Tag: "e1.0",
		}})
		vs := h.violations()
		if tenant == "a" && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a delivery of the tenant of the stream", vs)
		}
		if tenant == "b" {
			expectOnly(t, vs, "TN-1", "to a stream of Consume of the tenant b alone")
		}
	}
}

// A step of the probes of the limits fails with its reason and the
// objectType and the objectName of its object, or succeeds.
func TestTheChecksOfTheConsumersReportAProbeOfTheLimitsThatDiffers(t *testing.T) {
	for _, tc := range []struct {
		name string
		got  history.ProbeRecord
		want string
	}{
		{"matched", history.ProbeRecord{Outcome: history.Fail, Reason: "BUFFER_FULL", ObjectType: "QUEUE", ObjectName: "public.ev_qcap"}, ""},
		{"other type", history.ProbeRecord{Outcome: history.Fail, Reason: "BUFFER_FULL", ObjectType: "STREAM", ObjectName: "public.ev_qcap"}, `the objectType "STREAM"`},
		{"other reason", history.ProbeRecord{Outcome: history.Fail, Reason: "TENANT_QUOTA_EXCEEDED", ObjectType: "QUEUE", ObjectName: "public.ev_qcap"}, "fails with TENANT_QUOTA_EXCEEDED"},
		{"success", history.ProbeRecord{Outcome: history.OK}, "fails with , the objectType"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newConsumerHistory(t)
			p := tc.got
			p.Step, p.Want, p.WantType, p.WantName = workload.ProbeQueueFull, "BUFFER_FULL", "QUEUE", "public.ev_qcap"
			h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Kind: history.ConsumeProbe, Probe: &p})
			vs := h.violations()
			if tc.want == "" {
				if len(vs) > 0 {
					t.Errorf("the checks report %v for a probe that the server answered as it says", vs)
				}
				if n := h.c.consumers.scenes[workload.ProbeQueueFull]; n != 1 {
					t.Errorf("the probe counts %d scenes, want 1", n)
				}
				return
			}
			expectOnly(t, vs, "EV-9", tc.want)
		})
	}
}

// A SEEK leaves the deliveries of the events that a REDRIVE moved back out
// of the Stream, so their settlements after it are valid, and makes the
// receipts of the deliveries of the events of the Stream invalid.
func TestTheChecksOfTheConsumersTakeASettlementOutOfTheStreamAfterASeek(t *testing.T) {
	for _, band := range []consumerkey.ConsumerBand{consumerkey.BandOutOfStream, consumerkey.BandInStream} {
		h := newConsumerHistory(t, dlqOp(0, "a", "SEEK CONSUMER c_test TO LATEST", 0))
		h.settled(h.receiptOf("a", 1, 11), history.SettleAck)
		h.streamEvent("a", 1, "")
		ev := testEvent(1, "")
		pk, err := consumerkey.ConsumerPendingKey(testConsumer, tenantOfTest("a"), band, consumerkey.VisibleQueuePos(ev), consumerEventID(1))
		if err != nil {
			t.Fatal(err)
		}
		ak, err := consumerkey.ConsumerActiveKey(testConsumer, tenantOfTest("a"), band, consumerEventID(1))
		if err != nil {
			t.Fatal(err)
		}
		f := consumerkey.ConsumerInflight{Event: ev, State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(h.now + 1e6), AckWaitMicros: 1e6, Token: 11, DeliverCount: 1}
		h.entry(-1, logentry.TablePut{Key: pk, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev})})
		h.entry(-1, logentry.TableDelete{Key: pk}, logentry.TablePut{Key: ak, Value: consumerkey.EncodeConsumerInflight(f)})
		h.entry(0, h.stats("a", 1))
		h.entry(-1, logentry.TableDelete{Key: ak})
		vs := h.violations()
		if band == consumerkey.BandOutOfStream && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a settlement of an event out of the Stream after a SEEK", vs)
		}
		if band == consumerkey.BandInStream {
			expectOnly(t, vs, "EV-4", "before the SEEK of its tenant at LSN 3 made its receipt invalid")
		}
	}
}

// An Extend of a scheduled event with VISIBLE AFTER succeeds: one that the
// server answers with RECEIPT_INVALID breaks EV-5, and one with VISIBLE AT
// fails with RECEIPT_INVALID.
func TestTheChecksOfTheConsumersReportAnExtendOfAScheduledEventThatFails(t *testing.T) {
	invalid := reasons.ReceiptInvalid.Reason()
	for _, tc := range []struct {
		name   string
		record *history.ProbeRecord
		want   string
	}{
		{"scheduled", workload.ExtendProbeRecord(workload.ProbeExtendScheduled, history.OK, ""), ""},
		{"scheduled invalid", workload.ExtendProbeRecord(workload.ProbeExtendScheduled, history.OK, invalid), "fails with RECEIPT_INVALID, and the step succeeds"},
		{"scheduled invalid record", &history.ProbeRecord{Step: workload.ProbeExtendScheduled, Outcome: history.OK, Reason: invalid}, "fails with RECEIPT_INVALID, and the step succeeds"},
		{"visible at", workload.ExtendProbeRecord(workload.ProbeExtendVisibleAt, history.OK, invalid), ""},
		{"visible at extended", workload.ExtendProbeRecord(workload.ProbeExtendVisibleAt, history.OK, ""), "and the step fails with RECEIPT_INVALID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newConsumerHistory(t)
			h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Kind: history.ConsumeProbe, Probe: tc.record})
			vs := h.violations()
			if tc.want == "" {
				if len(vs) > 0 {
					t.Errorf("the checks report %v for an Extend that the server answered as the step says", vs)
				}
				return
			}
			expectOnly(t, vs, "EV-5", tc.want)
		})
	}
}

// A step of the probes of the limits whose failure says nothing of the
// limits, as a fault causes it, is of an unknown outcome and no violation,
// and a step that fails with another reason is a violation.
func TestTheChecksOfTheConsumersTakeAProbeOfTheLimitsThatAFaultEnds(t *testing.T) {
	quota := reasons.TenantQuotaExceeded.Reason()
	transient := []string{"", reasons.LeaderUnavailable.Reason(), reasons.CommitResultUnknown.Reason()}
	type probeCase struct {
		name   string
		record *history.ProbeRecord
		want   string
	}
	var cases []probeCase
	for _, r := range append(transient, reasons.TxConflict.Reason()) {
		cases = append(cases,
			probeCase{"step " + r, workload.StepProbeRecord(workload.ProbeQueueReclaimAck, history.EndRequestEvent{Outcome: history.Fail, Reason: opt.Some(r)}), ""},
			probeCase{"fail " + r, &history.ProbeRecord{Step: workload.ProbeQueueTenantQuota, Want: quota, WantType: "QUEUE", WantName: "public.ev_qcap", Outcome: workload.ProbeOutcome(history.Fail, r, true), Reason: r}, ""},
		)
	}
	for _, r := range transient {
		cases = append(cases, probeCase{"extend " + r, workload.ExtendProbeRecord(workload.ProbeExtendScheduled, history.Fail, r), ""})
	}
	cases = append(cases,
		probeCase{"step other", workload.StepProbeRecord(workload.ProbeQueueReclaimAck, history.EndRequestEvent{Outcome: history.Fail, Reason: opt.Some(quota)}), "fails with TENANT_QUOTA_EXCEEDED, and the step succeeds"},
		probeCase{"fail other", &history.ProbeRecord{Step: workload.ProbeQueueTenantQuota, Want: quota, WantType: "QUEUE", WantName: "public.ev_qcap", Outcome: workload.ProbeOutcome(history.Fail, reasons.BufferFull.Reason(), true), Reason: reasons.BufferFull.Reason()}, "fails with BUFFER_FULL"},
		probeCase{"extend conflict", workload.ExtendProbeRecord(workload.ProbeExtendScheduled, history.Fail, reasons.TxConflict.Reason()), "fails with TX_CONFLICT, and the step succeeds"},
	)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newConsumerHistory(t)
			h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Kind: history.ConsumeProbe, Probe: tc.record})
			vs := h.violations()
			if tc.want == "" {
				if tc.record.Outcome != history.Unknown || len(vs) > 0 {
					t.Errorf("the probe has the outcome %s and the checks report %v for a failure that says nothing of the limits", tc.record.Outcome, vs)
				}
				return
			}
			invariant := "EV-9"
			if tc.record.Step == workload.ProbeExtendScheduled {
				invariant = "EV-5"
			}
			expectOnly(t, vs, invariant, tc.want)
		})
	}
}

// scheduleQueueEvent makes the event n of the tenant tn of payload bytes an
// event of the Queue that the next entry appends and schedules.
func (h *consumerHistory) scheduleQueueEvent(tn string, n byte, payload int) {
	lsn := h.lsn + 1
	ce := &committedEvent{
		event:  logentry.StreamEvent{EventID: consumerEventID(n), Seq: uint64(n), HasTenant: tn != "", TenantTypeID: sqlmodel.TenantType, Tenant: tn, Payload: make([]byte, payload)},
		stream: logentry.StreamID(testConsumer), shard: shardA, lsn: lsn, schedAt: lsn, removedBy: -1, unschedBy: -1, canceledBy: -1,
	}
	h.c.streams.byID[ce.event.EventID] = ce
	h.c.streams.appended[lsn] = append(h.c.streams.appended[lsn], ce)
	if h.c.streams.sched[shardA] == nil {
		h.c.streams.sched[shardA] = map[string]*committedEvent{}
	}
	h.c.streams.sched[shardA][fmt.Sprint(n)] = ce
}

// The scheduled events of a Queue count in its limits, also after an entry
// that schedules an event and changes no state of a Consumer.
func TestTheChecksOfTheQueuesReportAScheduledEventOverTheLimits(t *testing.T) {
	for _, payload := range []int{100, 101} {
		h := newConsumerHistory(t)
		h.asQueue(0, 200, 0)
		h.queueEvent("a", 1, 1)
		h.entry(-1, h.pending("a", 1, ""))
		h.scheduleQueueEvent("a", 2, payload)
		h.entry(-1)
		vs := h.violations()
		if payload == 100 && len(vs) > 0 {
			t.Errorf("the checks of the Queues report %v for a Queue at its max_size_per_tenant", vs)
		}
		if payload == 101 {
			expectOnly(t, vs, "EV-9", "holds 201 bytes of events of the tenant a that are not settled, more than its max_size_per_tenant of 200 bytes")
		}
	}
}

// insertOp is an INSERT INTO dead_letters(c_test) of the event n of the
// tenant a, which the tests of the DLQ of c_test make the Consumer of the
// Stream ev_test.
func insertOp(t *testing.T, id, n int) history.Op {
	t.Helper()
	workload.ConsumerSpecs = append(workload.ConsumerSpecs, workload.ConsumerSpec{Name: "c_test", Stream: "ev_test"})
	t.Cleanup(func() { workload.ConsumerSpecs = workload.ConsumerSpecs[:len(workload.ConsumerSpecs)-1] })
	return history.Op{ID: id, Request: &history.Request{Tenant: opt.Some("a"), Body: history.ExecuteTxRequest{Steps: []history.Step{
		{SQL: "INSERT INTO dead_letters(c_test) (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue("t"), history.BytesValue(fmt.Appendf(nil, "e%d.0;", n))}},
	}}}, Outcome: history.OK}
}

// withTestStream gives the checks the Stream ev_test of c_test, with the
// columns type and payload.
func (h *consumerHistory) withTestStream() {
	h.c.streams.names[1], h.c.streams.ids["ev_test"] = "ev_test", 1
	h.c.streams.tables["ev_test"] = testEventTable(1)
}

// termed puts the event n of the tenant a of size bytes in the DLQ of
// c_test with a TERM of its delivery with the token 10+n, at the leader
// time that it returns.
func (h *consumerHistory) termed(n byte, size uint32) int64 {
	h.t.Helper()
	token := 10 + uint64(n)
	if d, ok := deliveryOf(h.receiptOf("a", n, token)); ok {
		h.c.consumers.settles[d] = append(h.c.consumers.settles[d], &settleAct{action: history.SettleTerm, ev: d.ev, token: d.token})
	}
	h.entry(-1, h.pending("a", n, ""))
	h.entry(-1, h.delPending("a", n), h.inflight("a", n, "", 1, token, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", n), h.dlq("a", n, size, consumerkey.DeadLetterTerm))
	return h.now
}

// The DLQ deletes its oldest events when an event that INSERT INTO
// dead_letters() puts in it passes its dead_letter_max_size, and not
// otherwise.
func TestTheChecksOfTheConsumersTakeAnInsertIntoTheDLQThatPassesItsMaxSize(t *testing.T) {
	for _, size := range []uint32{600 << 10, 100} {
		h := newConsumerHistory(t, insertOp(t, 0, 2))
		h.withTestStream()
		dead := h.termed(1, size)
		h.now++
		h.streamEvent("a", 2, "")
		h.c.streams.byID[consumerEventID(2)].lsn = h.lsn + 1
		h.entry(0, h.delDLQ("a", 1, dead), h.dlq("a", 2, size, consumerkey.DeadLetterTerm))
		vs := h.violations()
		if size > 100 && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a DLQ that an INSERT INTO dead_letters() passes", vs)
		}
		if size == 100 {
			expectOnly(t, vs, "EV-2", "no limit of the DLQ that it passes")
		}
	}
}

// The events that a REDRIVE moved back out of the Stream count in the DLQ:
// a move to the DLQ that passes dead_letter_max_size with them deletes the
// oldest events of the DLQ.
func TestTheChecksOfTheConsumersTakeTheEventsOutOfTheStreamInTheMaxSizeOfTheDLQ(t *testing.T) {
	// The DLQ and the event out of the Stream hold 1048500 bytes, under the
	// limit of 1 MiB, and the event that moves to the DLQ passes it.
	for _, size := range []uint32{524250, 100} {
		h := newConsumerHistory(t)
		dead := h.termed(1, 524250)
		h.streamEvent("a", 3, "")
		ev := testEvent(3, "")
		ev.Size = size
		k, err := consumerkey.ConsumerPendingKey(testConsumer, tenantOfTest("a"), consumerkey.BandOutOfStream, consumerkey.VisibleQueuePos(ev), consumerEventID(3))
		if err != nil {
			t.Fatal(err)
		}
		h.entry(-1, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev})})
		if d, ok := deliveryOf(h.receiptOf("a", 2, 12)); ok {
			h.c.consumers.settles[d] = append(h.c.consumers.settles[d], &settleAct{action: history.SettleTerm, ev: d.ev, token: d.token})
		}
		h.entry(-1, h.pending("a", 2, ""))
		h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
		h.now++
		h.entry(-1, h.delInflight("a", 2), h.dlq("a", 2, 100, consumerkey.DeadLetterTerm), h.delDLQ("a", 1, dead))
		vs := h.violations()
		if size > 100 && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a DLQ that passes its max_size with an event out of the Stream", vs)
		}
		if size == 100 {
			expectOnly(t, vs, "EV-2", "no limit of the DLQ that it passes")
		}
	}
}

// The events of a Consumer that a REDRIVE moved back while the Stream had
// them count in its DLQ too: a move to the DLQ that passes
// dead_letter_max_size with them deletes the oldest events of the DLQ.
func TestTheChecksOfTheConsumersTakeTheRedrivenEventsInTheStreamInTheMaxSizeOfTheDLQ(t *testing.T) {
	for _, size := range []uint32{524250, 100} {
		h := newConsumerHistory(t)
		dead := h.termed(1, 524250)
		h.streamEvent("a", 3, "")
		ev := testEvent(3, "")
		ev.Size = size
		k, err := consumerkey.ConsumerPendingKey(testConsumer, tenantOfTest("a"), consumerkey.BandInStream, consumerkey.ConsumerQueuePos{QueuedAt: ids.EpochMicros(h.now), EnqueueSeq: 1}, consumerEventID(3))
		if err != nil {
			t.Fatal(err)
		}
		h.entry(-1, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev, RedriveCount: 1, FromRedrive: true})})
		if d, ok := deliveryOf(h.receiptOf("a", 2, 12)); ok {
			h.c.consumers.settles[d] = append(h.c.consumers.settles[d], &settleAct{action: history.SettleTerm, ev: d.ev, token: d.token})
		}
		h.entry(-1, h.pending("a", 2, ""))
		h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
		h.now++
		h.entry(-1, h.delInflight("a", 2), h.dlq("a", 2, 100, consumerkey.DeadLetterTerm), h.delDLQ("a", 1, dead))
		vs := h.violations()
		if size > 100 && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a DLQ that passes its max_size with a redriven event in the Stream", vs)
		}
		if size == 100 {
			expectOnly(t, vs, "EV-2", "no limit of the DLQ that it passes")
		}
	}
}

// dead_letter_max_size_per_tenant counts the DLQ of each tenant apart: a
// move to the DLQ that passes it deletes the oldest events of the tenant,
// and a DLQ of a tenant above it is a violation of EV-9, unless the bound of
// the bytes of each tenant that the shard records is above the limit, as
// after an ALTER that lowered it.
func TestTheChecksOfTheConsumersTakeTheTenantLimitOfTheDLQ(t *testing.T) {
	// The first event holds 1048500 bytes, under the limit of 1 MiB, and the
	// event that moves to the DLQ passes it.
	for _, size := range []uint32{1048500, 100} {
		h := newConsumerHistory(t)
		d := h.c.consumers.defs[testConsumer]
		d.DeadLetterMaxSize, d.DeadLetterMaxSizePerTenant = opt.Some[uint64](4<<20), opt.Some[uint64](1<<20)
		dead := h.termed(1, size)
		if d, ok := deliveryOf(h.receiptOf("a", 2, 12)); ok {
			h.c.consumers.settles[d] = append(h.c.consumers.settles[d], &settleAct{action: history.SettleTerm, ev: d.ev, token: d.token})
		}
		h.entry(-1, h.pending("a", 2, ""))
		h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
		h.now++
		h.entry(-1, h.delInflight("a", 2), h.dlq("a", 2, 100, consumerkey.DeadLetterTerm), h.delDLQ("a", 1, dead))
		vs := h.violations()
		if size > 100 && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a DLQ of a tenant that passes its limit", vs)
		}
		if size == 100 {
			expectOnly(t, vs, "EV-2", "no limit of the DLQ that it passes")
		}
	}
	for _, converging := range []bool{false, true} {
		h := newConsumerHistory(t)
		d := h.c.consumers.defs[testConsumer]
		d.DeadLetterMaxSize, d.DeadLetterMaxSizePerTenant = opt.Some[uint64](4<<20), opt.Some[uint64](1<<20)
		if converging {
			meta := consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{ConvergedPerTenantBytes: 2 << 20})
			h.entry(-1, logentry.TablePut{Key: consumerkey.ConsumerShardMetaKey(testConsumer), Value: meta})
		}
		h.termed(1, 600<<10)
		h.now++
		h.termed(2, 600<<10)
		vs := h.violations()
		if converging && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a DLQ of a tenant above its limit while the walk of the tenants goes on", vs)
		}
		if !converging {
			expectOnly(t, vs, "EV-9", "more than its dead_letter_max_size_per_tenant")
		}
	}
}

// EV-8 holds for the streams of Consume of every tenant: the deliveries of
// a Consumer that a stream of one tenant takes need not be fair.
func TestTheChecksOfTheConsumersTakeAnUnfairConsumerOfAStreamOfOneTenant(t *testing.T) {
	for _, one := range []string{"", "a"} {
		h := newConsumerHistory(t)
		h.c.consumers.defs[testConsumer].MaxInflightPerTenant = opt.Some[uint64](100)
		h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Kind: history.ConsumeDelivery, Consumer: "c_test", OneTenant: one, Delivery: &history.DeliveryRecord{
			Receipt: h.receiptOf("a", 1, 11), EventID: EventIDText(consumerEventID(1)), Seq: 1, Type: "t", Tenant: "a", DeliverCount: 1, AckWaitMicros: 1e6, Tag: "e1.0",
		}})
		h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""), h.pending("a", 3, ""), h.pending("a", 4, ""), h.pending("b", 5, ""), h.pending("b", 6, ""))
		for n := byte(1); n <= 3; n++ {
			h.entry(-1, h.delPending("a", n), h.inflight("a", n, "", 1, uint64(10+n), h.now+1e6, false))
		}
		vs := h.violations()
		if one != "" && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a Consumer that a stream of one tenant takes", vs)
		}
		if one == "" {
			expectOnly(t, vs, "EV-8", "no order of these deliveries keeps the difference at most 1")
		}
	}
}

// insertEntry applies the committed entry of the INSERT INTO
// dead_letters(c_test) of operation op, which appends the event n of the
// tenant a to ev_test, with the other mutations of its Stream more and the
// mutations of the state of the Consumers muts.
func (h *consumerHistory) insertEntry(op int, n byte, more []logentry.Mutation, muts ...logentry.Mutation) {
	h.t.Helper()
	e := logentry.StreamEvent{
		EventID: consumerEventID(n), Seq: uint64(n), EmittedAt: h.now, VisibleAt: h.now, HasTenant: true, TenantTypeID: sqlmodel.TenantType, Tenant: "a",
		Payload: loadEventBytes("t", fmt.Sprintf("e%d.0;", n)),
	}
	data, err := logentry.EncodeStreamEvent(e)
	if err != nil {
		h.t.Fatal(err)
	}
	events := append([]logentry.Mutation{logentry.StreamAppend{Stream: 1, Events: [][]byte{data}}}, more...)
	h.lsn++
	h.c.lsns = append(h.c.lsns, h.lsn)
	h.c.shardOf[h.lsn], h.c.leaderTime[h.lsn] = shardA, time.UnixMicro(h.now)
	for _, j := range h.c.sends(op) {
		h.c.committed[j] = append(h.c.committed[j], h.lsn)
	}
	h.c.commitOp[h.lsn] = op
	if h.lsn == 1 {
		h.c.readSettlements(h.c.consumes)
	}
	ch := &entryChanges{events: events, cstate: muts}
	if err := h.c.applyEvents(h.lsn, op, ch); err != nil {
		h.t.Fatal(err)
	}
	if err := h.c.applyConsumers(h.lsn, op, ch); err != nil {
		h.t.Fatal(err)
	}
}

// An event that INSERT INTO dead_letters() puts in a DLQ is not a part of
// its Stream: an entry that writes its key of the index by sequence number
// breaks TX-2.
func TestTheChecksOfTheConsumersReportAnInsertIntoTheDLQThatMakesTheEventVisible(t *testing.T) {
	for _, visible := range []bool{false, true} {
		h := newConsumerHistory(t, insertOp(t, 0, 1))
		h.withTestStream()
		var more []logentry.Mutation
		if visible {
			e := logentry.StreamEvent{EventID: consumerEventID(1), Seq: 1, EmittedAt: h.now, VisibleAt: h.now, HasTenant: true, TenantTypeID: sqlmodel.TenantType, Tenant: "a", Payload: loadEventBytes("t", "e1.0;")}
			more = append(more, visiblePut(t, streamEventOf{1, e}, 0))
		}
		h.insertEntry(0, 1, more, h.dlq("a", 1, 100, consumerkey.DeadLetterTerm))
		vs := h.violations()
		if !visible && len(vs) > 0 {
			t.Errorf("the checks report %v for an INSERT INTO dead_letters() that keeps its event out of its Stream", vs)
		}
		if visible {
			expectOnly(t, vs, "TX-2", "puts the event e1.0 in the DLQ of c_test with INSERT INTO dead_letters(), and writes its key of the index of its Stream")
		}
	}
}

// An event that INSERT INTO dead_letters() puts in the DLQ of a Consumer
// does not come to another Consumer in the same entry (EV-3), whatever the
// order of the IDs of the Consumers.
func TestTheChecksOfTheConsumersReportASiblingOfAnInsertIntoTheDLQInItsEntry(t *testing.T) {
	const sibling = testConsumer - 7
	for _, deliver := range []bool{false, true} {
		h := newConsumerHistory(t, insertOp(t, 0, 1))
		h.withTestStream()
		d := testConsumerDef()
		d.ID = catalog.ObjectID(sibling)
		h.c.consumers.defs[sibling], h.c.consumers.names[sibling] = d, "c_sibling"
		muts := []logentry.Mutation{h.dlq("a", 1, 100, consumerkey.DeadLetterTerm)}
		if deliver {
			ev := testEvent(1, "")
			k, err := consumerkey.ConsumerPendingKey(sibling, tenantOfTest("a"), consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev), consumerEventID(1))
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
			expectOnly(t, vs, "EV-3", "for the Consumer c_sibling, and INSERT INTO dead_letters() put the event in the DLQ of c_test alone")
		}
	}
}

// An event that INSERT INTO dead_letters() puts in a DLQ with a
// redrive_count keeps it, and a REDRIVE counts one more.
func TestTheChecksOfTheConsumersFollowTheRedriveCountOfAnInsertIntoTheDLQ(t *testing.T) {
	op := insertOp(t, 0, 1)
	op.Request.Steps()[0] = history.Step{SQL: "INSERT INTO dead_letters(c_test) (type, payload, _redrive_count) VALUES ($p1, $p2, $p3)", Params: append(op.Request.Steps()[0].Params, history.Uint64Value(2))}
	h := newConsumerHistory(t, op, dlqOp(1, "a", "REDRIVE FROM dead_letters(c_test)", 1))
	h.withTestStream()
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
	h.entry(1, h.delDLQ("a", 1, dead), h.redriven("a", 1, h.now, 1, 3))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks report %v for a REDRIVE of an event that an INSERT INTO dead_letters() put in the DLQ with a redrive_count", vs)
	}
}

// pauseHistory is a history of the pauses of c_test that a test writes: the
// records of the Consumers, each one event of the history after the record
// before it, and the operations between them.
type pauseHistory struct {
	*consumerHistory
	events int
	// commits are the commits of the batches that emitted, which the checks
	// get after the operations, as reading the operations again resets
	// them.
	commits map[logentry.LSN]int
}

func newPauseHistory(t *testing.T) *pauseHistory {
	return &pauseHistory{consumerHistory: newConsumerHistory(t), events: 100, commits: map[logentry.LSN]int{}}
}

// record adds rc to the record of the Consumers after the next event.
func (h *pauseHistory) record(rc history.ConsumeRecord) {
	h.events++
	rc.Index, rc.At = len(h.c.consumes), h.events
	h.c.consumes = append(h.c.consumes, rc)
}

// control records action of c_test, which the controller sent at the next
// event, and which ended with o and changed.
func (h *pauseHistory) control(action string, o history.Outcome, changed bool) {
	h.events++
	h.record(history.ConsumeRecord{Kind: history.ConsumeControl, Consumer: "c_test", Control: &history.ControlRecord{
		Action: action, Kind: workload.KindConsumer, Invoked: h.events, Before: len(h.c.consumes), Outcome: o, Changed: changed,
	}})
}

// delivered records the delivery count of the event n of the tenant a with
// the token token, which the stream conn of the worker worker of the
// tenant oneTenant, or of every tenant for "", got.
func (h *pauseHistory) delivered(worker, conn int, oneTenant string, n byte, token, count uint64) {
	h.record(history.ConsumeRecord{Worker: worker, Kind: history.ConsumeDelivery, Consumer: "c_test", Conn: conn, OneTenant: oneTenant, Delivery: &history.DeliveryRecord{
		Receipt: h.receiptOf("a", n, token), EventID: fmt.Sprint(n), Tenant: "a", Tag: fmt.Sprintf("e%d.0;", n), DeliverCount: count,
	}})
}

// ended records the end of the stream conn of the worker worker.
func (h *pauseHistory) ended(worker, conn int, oneTenant string) {
	h.record(history.ConsumeRecord{Worker: worker, Kind: history.ConsumeDisconnect, Consumer: "c_test", Conn: conn, OneTenant: oneTenant})
}

// op adds an operation that sent steps from the next event to the event
// after it, and answered results, in the life life.
func (h *pauseHistory) op(life int, steps []history.Step, results ...history.StepResult) int {
	h.t.Helper()
	i := len(h.c.ops)
	h.addOp(history.Op{ID: i, Request: &history.Request{Life: life, Tenant: opt.Some("a"), Body: history.ExecuteTxRequest{Steps: steps}}, Outcome: history.OK, Response: &history.Response{Results: results}, Invoked: h.events + 1, Ended: h.events + 2})
	h.events += 2
	return i
}

// emitted adds a batch that appended the event n of the tenant a, as op
// adds it.
func (h *pauseHistory) emitted(n byte) {
	h.t.Helper()
	i := h.op(0, []history.Step{{SQL: "SELECT 1"}}, history.StepResult{})
	h.streamEvent("a", n, "")
	lsn := logentry.LSN(1000 + i)
	h.c.streams.byID[consumerEventID(n)].lsn, h.commits[lsn] = lsn, i
}

// read adds a read of the state of c_test in the life life, which
// returned state and pausedAt.
func (h *pauseHistory) read(life int, state string, pausedAt history.Value) {
	h.t.Helper()
	h.op(life, []history.Step{{SQL: workload.PauseStatsSQL(workload.KindConsumer, "c_test")}}, history.StepResult{Rows: [][]history.Value{{history.StringValue(state), pausedAt}}})
}

// pauseViolations returns the violations of the checks of the pauses.
func (h *pauseHistory) pauseViolations() []history.Violation {
	maps.Copy(h.c.commitOp, h.commits)
	h.c.checkPauses()
	return h.c.Violations()
}

// keepPauseRules writes a history that keeps the rules of the pauses: two
// workers share c_test and get deliveries, a PAUSE answers, the workers
// get the deliveries of their credits from before it, a second PAUSE finds
// c_test paused, the reads of its state return PAUSED, an event emitted in
// the window waits, and the RESUME delivers it.
func keepPauseRules(t *testing.T) *pauseHistory {
	h := newPauseHistory(t)
	paused := history.TimestampValue(1_800_000_000, 0)
	h.read(0, stateActive, history.NullValue())
	h.delivered(1, 0, "", 1, 11, 1)
	h.control(workload.ActionPause, history.OK, true)
	h.read(0, StatePaused, paused)
	h.emitted(20)
	for n := range byte(workload.ConsumerWindow + 1) {
		h.delivered(1, 0, "", 2+n, 12, 1)
	}
	for n := range byte(workload.ConsumerWindow - 1) {
		h.delivered(2, 0, "", 7+n, 13, 1)
	}
	h.control(workload.ActionPause, history.OK, false)
	h.read(0, StatePaused, paused)
	h.control(workload.ActionResume, history.OK, true)
	h.read(0, stateActive, history.NullValue())
	h.delivered(2, 0, "", 20, 14, 1)
	h.delivered(1, 0, "", 1, 15, 2)
	return h
}

func TestTheChecksOfTheConsumersFindNoViolationInPausesThatKeepTheirRules(t *testing.T) {
	h := keepPauseRules(t)
	if vs := h.pauseViolations(); len(vs) > 0 {
		t.Fatalf("the checks of the pauses found violations in a history that keeps their rules: %v", vs)
	}
	for _, name := range []string{ScenePauseUnchanged, ScenePauseHeld, SceneRedeliveredAfterPause} {
		if h.c.consumers.scenes[name] == 0 {
			t.Errorf("the history has no scene of %s", name)
		}
	}
}

// The controls of the outbox hold no delivery of a Consumer or a Queue: a
// PAUSE OUTBOX, a second one that changes nothing, and a DROP OUTBOX that
// discards events, in a history that keeps the rules of the pauses, add no
// violation of EV-10.
func TestTheChecksOfThePausesLeaveTheControlsOfTheOutboxOut(t *testing.T) {
	h := keepPauseRules(t)
	for _, c := range []struct {
		action  string
		count   uint64
		changed bool
	}{{workload.ActionPause, 0, true}, {workload.ActionPause, 0, true}, {"DROP", 2, true}, {workload.ActionResume, 0, false}} {
		h.events++
		h.record(history.ConsumeRecord{Kind: history.ConsumeControl, Control: &history.ControlRecord{
			Action: c.action, Kind: workload.KindOutbox, Invoked: h.events, Before: len(h.c.consumes), Outcome: history.OK, Count: c.count, Changed: c.changed,
		}})
	}
	if vs := h.pauseViolations(); len(vs) > 0 {
		t.Fatalf("the checks of the pauses found violations in the controls of the outbox: %v", vs)
	}
}

func TestTheChecksOfTheConsumersReportMoreDeliveriesInAPauseThanTheCredits(t *testing.T) {
	h := newPauseHistory(t)
	h.delivered(1, 0, "", 1, 11, 1)
	h.control(workload.ActionPause, history.OK, true)
	for n := range byte(workload.ConsumerWindow + 2) {
		h.delivered(1, 0, "", 2+n, 12, 1)
	}
	expectOnly(t, h.pauseViolations(), "EV-10", "sent at most 5 credits before the PAUSE answered")
}

// A stream that a worker opened after the PAUSE answered sent no credit
// before it, while one that it opened before sent consumerWindow.
func TestTheChecksOfTheConsumersReportADeliveryInAPauseOnAStreamOpenedAfterIt(t *testing.T) {
	for _, endFirst := range []bool{true, false} {
		h := newPauseHistory(t)
		if endFirst {
			h.ended(1, 0, "")
		}
		h.control(workload.ActionPause, history.OK, true)
		if !endFirst {
			h.ended(1, 0, "")
		}
		for n := range byte(workload.ConsumerWindow + 1) {
			h.delivered(1, 1, "", 1+n, 11, 1)
		}
		vs := h.pauseViolations()
		if endFirst {
			if len(vs) > 0 {
				t.Errorf("the checks of the pauses found %v for a stream that the worker opened before the PAUSE", vs)
			}
			continue
		}
		expectOnly(t, vs, "EV-10", "sent at most 4 credits")
	}
}

// A stream of one tenant shares no decision with the streams of every
// tenant, so the credits of these streams do not count for it.
func TestTheChecksOfTheConsumersReportADeliveryInAPauseOfAStreamOfOneTenant(t *testing.T) {
	h := newPauseHistory(t)
	h.ended(1, 0, "")
	h.control(workload.ActionPause, history.OK, true)
	for n := range byte(workload.ConsumerWindow + 1) {
		h.delivered(2, 0, "a", 1+n, 11, 1)
	}
	expectOnly(t, h.pauseViolations(), "EV-10", "of the tenant a")
}

func TestTheChecksOfTheConsumersReportADeliveryInAPauseOfAnEventEmittedAfterIt(t *testing.T) {
	h := newPauseHistory(t)
	h.control(workload.ActionPause, history.OK, true)
	h.emitted(1)
	h.delivered(1, 0, "", 1, 11, 1)
	expectOnly(t, h.pauseViolations(), "EV-10", "every send of the batch of the event started after the PAUSE answered")
}

func TestTheChecksOfTheConsumersReportAPauseWithTheWrongChanged(t *testing.T) {
	h := newPauseHistory(t)
	h.control(workload.ActionPause, history.OK, false)
	expectOnly(t, h.pauseViolations(), "EV-10", "succeeded with changed false, and the target was ACTIVE before it")
}

func TestTheChecksOfTheConsumersReportAPauseWithACount(t *testing.T) {
	h := newPauseHistory(t)
	h.control(workload.ActionPause, history.OK, true)
	h.c.consumes[0].Control.Count = 1
	expectOnly(t, h.pauseViolations(), "EV-10", "with the count 1")
}

// After a RESUME whose outcome is unknown, the state of the target is not
// known, and the next PAUSE can answer either changed.
func TestTheChecksOfTheConsumersTakeNoStateAfterAnUnknownResume(t *testing.T) {
	for _, changed := range []bool{false, true} {
		h := newPauseHistory(t)
		h.control(workload.ActionPause, history.OK, true)
		h.control(workload.ActionResume, history.Unknown, false)
		h.read(0, StatePaused, history.TimestampValue(1, 0))
		h.control(workload.ActionPause, history.OK, changed)
		if vs := h.pauseViolations(); len(vs) > 0 {
			t.Errorf("with changed %t, the checks of the pauses found %v", changed, vs)
		}
	}
}

// A RESUME that did not run keeps the window of the PAUSE before it, and
// a read in a later life of the server finds the target paused.
func TestTheChecksOfTheConsumersKeepAPauseThroughAResumeThatDidNotRun(t *testing.T) {
	h := newPauseHistory(t)
	h.control(workload.ActionPause, history.OK, true)
	h.read(0, StatePaused, history.TimestampValue(1, 0))
	h.control(workload.ActionResume, history.Fail, false)
	h.emitted(1)
	h.delivered(1, 0, "", 1, 11, 1)
	h.read(1, StatePaused, history.TimestampValue(2, 0))
	vs := h.pauseViolations()
	expectOnly(t, vs, "EV-10", "every send of the batch of the event started after the PAUSE answered")
	expectOnly(t, vs, "EV-10", "in the same paused window")
	if n := h.c.consumers.scenes[ScenePausedAcrossRestart]; n != 1 {
		t.Errorf("the history has %d scenes of %s, want 1", n, ScenePausedAcrossRestart)
	}
}

func TestTheChecksOfTheConsumersReportAReadOfAPausedTargetAsActive(t *testing.T) {
	h := newPauseHistory(t)
	h.control(workload.ActionPause, history.OK, true)
	h.read(0, stateActive, history.NullValue())
	expectOnly(t, h.pauseViolations(), "EV-10", "which was PAUSED")
}

func TestTheChecksOfTheConsumersReportAPauseThatMovesPausedAt(t *testing.T) {
	h := newPauseHistory(t)
	h.control(workload.ActionPause, history.OK, true)
	h.read(0, StatePaused, history.TimestampValue(1, 0))
	h.control(workload.ActionPause, history.OK, false)
	h.read(0, StatePaused, history.TimestampValue(2, 0))
	expectOnly(t, h.pauseViolations(), "EV-10", "in the same paused window")
}

func TestTheScenesOfTheConsumersCountTheRequestsOfAPausedTarget(t *testing.T) {
	h := newPauseHistory(t)
	h.delivered(1, 0, "", 1, 11, 1)
	h.control(workload.ActionPause, history.OK, true)
	h.record(history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
		Invoked: h.events + 1, Actions: []history.Settlement{{Receipt: h.receiptOf("a", 1, 11), Action: history.SettleExtend}}, Outcome: history.OK, Reasons: []string{""},
	}})
	h.op(0, []history.Step{{SQL: "REDRIVE FROM dead_letters(c_test) WHERE type = 'cw.job'"}}, history.StepResult{Count: 1})
	h.read(1, StatePaused, history.TimestampValue(1, 0))
	if vs := h.pauseViolations(); len(vs) > 0 {
		t.Fatalf("the checks of the pauses found %v", vs)
	}
	for _, name := range []string{SceneSettleWhilePaused, SceneRedriveWhilePaused, ScenePausedAcrossRestart} {
		if n := h.c.consumers.scenes[name]; n != 1 {
			t.Errorf("the history has %d scenes of %s, want 1", n, name)
		}
	}
}

// An INSERT INTO dead_letters() with ON ROW ERROR SKIP skips each row whose
// _deliver_count is 0, with INVALID_VALUE, and puts the other rows in the
// DLQ, with VALUES and from unnest of a parameter: the checks agree with an
// answer that skips that row, and report an answer that writes it.
func TestDLQInsertsWithOnRowErrorSkipSkipTheRowsThatFail(t *testing.T) {
	c := &TxChecker{model: newTxModel(), streams: newStreamChecker()}
	spec, ok := workload.ConsumerSpecOf(workload.CwFanName)
	if !ok {
		t.Fatalf("the load has no Consumer %s", workload.CwFanName)
	}
	c.streams.tables[spec.Stream] = testEventTable(keepID)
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
		out, err := c.dlqFails(p.Statement.(*syntax.Insert), st.Params, "a")
		if err != nil {
			t.Fatal(err)
		}
		good := history.StepResult{Count: 2, Rows: [][]history.Value{{job}, {job}}, ReturnedRowIndices: []uint32{0, 2}, RowErrors: []history.RowError{{RowIndex: 1, Reason: "INVALID_VALUE", Message: "the _deliver_count is 0"}}}
		if why := out.Diff(good); why != "" {
			t.Errorf("%s: the answer that skips the row 1 %s", st.SQL, why)
		}
		bad := history.StepResult{Count: 3, Rows: [][]history.Value{{job}, {job}, {job}}, ReturnedRowIndices: []uint32{0, 1, 2}}
		if why := out.Diff(bad); !strings.Contains(why, "writes the input row 1, which fails with INVALID_VALUE") {
			t.Errorf("%s: the answer that writes the row 1 gives %q, want a write of the input row 1, which fails with INVALID_VALUE", st.SQL, why)
		}
	}
}

// fence returns the write of the fence of the tenant tn of a test, with a
// digest of its own, as the entry of FENCE TENANT writes it.
func (h *consumerHistory) fence(tn string) logentry.TablePut {
	h.t.Helper()
	k, err := keyspace.TenantFenceKey(tenantOfTest(tn))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: keyspace.EncodeTenantFence(keyspace.TenantFence{FenceID: [16]byte{1}, TokenDigest: [32]byte{2}})}
}

// fenceEntry applies an entry of no batch with the mutations muts of the
// state of the Consumer, which writes the fence of the tenant tn.
func (h *consumerHistory) fenceEntry(tn string, muts ...logentry.Mutation) {
	h.t.Helper()
	h.lsn++
	h.c.lsns = append(h.c.lsns, h.lsn)
	h.c.shardOf[h.lsn], h.c.leaderTime[h.lsn] = shardA, time.UnixMicro(h.now)
	ch := &entryChanges{cstate: muts}
	f := h.fence(tn)
	ch.fences = []fenceWrite{{key: string(f.Key), value: f.Value}}
	h.c.beginFences(ch)
	if err := h.c.applyConsumers(h.lsn, -1, ch); err != nil {
		h.t.Fatal(err)
	}
	h.c.fences.log[tn] = append(h.c.fences.log[tn], fenceAt{lsn: h.lsn, fence: &keyspace.TenantFence{FenceID: [16]byte{1}, TokenDigest: [32]byte{2}}})
	clear(h.c.fences.setting)
}

// givenBack returns the write of the event n of the tenant tn, waiting for
// a delivery again with the deliver_count count of the deliveries before.
func (h *consumerHistory) givenBack(tn string, n byte, count uint64) logentry.TablePut {
	h.t.Helper()
	ev := testEvent(n, "")
	k, err := consumerkey.ConsumerPendingKey(testConsumer, tenantOfTest(tn), consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev), consumerEventID(n))
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev, DeliverCount: count})}
}

// The entry of a new fence of a tenant gives each delivery of the tenant
// back with one delivery less, and the next delivery after the fence counts
// on from there. Without the fence, the same move is a delivery that ends
// with no settlement (EV-2), a delivery to a fenced tenant breaks TN-4, a
// give back that keeps the deliver_count breaks EV-1, and a fence that
// leaves a delivery of the tenant in process breaks TN-4.
func TestTheChecksOfTheConsumersFollowTheGiveBackOfAFence(t *testing.T) {
	start := func() *consumerHistory {
		h := newConsumerHistory(t)
		h.entry(-1, h.pending("a", 1, ""))
		h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
		return h
	}
	h := start()
	h.fenceEntry("a", h.delInflight("a", 1), h.givenBack("a", 1, 0))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v on a give back of a fence", vs)
	}
	if h.c.consumers.scenes[SceneFenceGaveBack] != 1 {
		t.Errorf("the give back of a fence counts %d scenes %s, want 1", h.c.consumers.scenes[SceneFenceGaveBack], SceneFenceGaveBack)
	}
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 12, h.now+1e6, false))
	expectOnly(t, h.violations(), "TN-4", "which has a fence")

	h = start()
	h.entry(-1, h.delInflight("a", 1), h.givenBack("a", 1, 0))
	expectOnly(t, h.violations(), "EV-2", "no new fence of its tenant")

	h = start()
	h.fenceEntry("a", h.delInflight("a", 1), h.givenBack("a", 1, 1))
	expectOnly(t, h.violations(), "EV-1", "gives back the delivery 1")

	h = start()
	h.fenceEntry("a")
	expectOnly(t, h.violations(), "TN-4", "in process with a delivery")

	h = start()
	h.entry(-1, h.pending("a", 2, ""))
	h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
	h.fenceEntry("a", h.delInflight("a", 1), h.givenBack("a", 1, 0))
	expectOnly(t, h.violations(), "TN-4", "in process with a delivery")
}

// A first delivery of an event that a fence gave back counts on from the
// deliver_count of the deliveries before the fence.
func TestTheChecksOfTheConsumersCountTheDeliveriesAfterAGiveBack(t *testing.T) {
	h := newConsumerHistory(t)
	h.streamEvent("a", 1, "")
	h.entry(-1, h.givenBack("a", 1, 2))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 3, 11, h.now+1e6, false))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v on the delivery 3 after two before a fence", vs)
	}
	h = newConsumerHistory(t)
	h.streamEvent("a", 1, "")
	h.entry(-1, h.givenBack("a", 1, 2))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	expectOnly(t, h.violations(), "EV-1", "waited with the deliver_count 2")
}
