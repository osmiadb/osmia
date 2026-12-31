package consumercheck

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
		Start:                catalog.StartEarliest{},
		DeliveryPolicy:       catalog.DeliveryPolicy{AckWait: ids.DurationMicros(1e6), MaxDeliver: 3, MaxDefer: catalog.ConsumerMaxDeferDefault, DeadLetterMaxSize: opt.Some[uint64](1 << 20)},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
	}
}

// consumerHistory is a history of the state of testConsumer that a test
// writes, one entry at a time, on shardA.
type consumerHistory struct {
	t        *testing.T
	cc       Checker
	hi       *checkcore.HistoryIndex
	idem     *checkcore.IdempotencyIndex
	model    *fakeModelView
	streams  *fakeStreamView
	fences   *fakeFenceView
	f        checkcore.Findings
	consumes []history.ConsumeRecord
	lsn      logentry.LSN
	// now is the leader time of the next entry, in microseconds.
	now                    int64
	wallClockMovedFromLife opt.Val[int]
}

var _ Hooks = (*consumerHistory)(nil)

func (h *consumerHistory) LoadEmits(int, int, checkcore.WantEvent, *syntax.Emit, []history.Value) ([]checkcore.WantEvent, error) {
	return nil, nil
}

func (h *consumerHistory) QuietWindows() func(i int) (lo, hi logentry.LSN, ok bool) {
	return func(i int) (logentry.LSN, logentry.LSN, bool) {
		if h.streams.lastLSN > 0 && i >= 0 && i < len(h.hi.Ops) && h.hi.Ops[i].Request != nil && h.hi.Ops[i].Request.Life > 0 {
			return h.streams.lastLSN, h.streams.lastLSN, true
		}
		return 0, 0, false
	}
}

func (h *consumerHistory) CommitResults(lsn logentry.LSN, op int) (int, []history.StepResult, bool) {
	if sends := h.hi.SendsOf[lsn]; len(sends) == 1 {
		op = sends[0]
	}
	if op < 0 || op >= len(h.hi.Ops) || h.hi.Ops[op].Response == nil {
		return op, nil, false
	}
	return op, h.hi.Ops[op].Response.Results, true
}

func (h *consumerHistory) env() Env {
	return Env{
		History:                h.hi,
		Idem:                   h.idem,
		Model:                  h.model,
		EventSchema:            h.streams,
		Streams:                h.streams,
		Fences:                 h.fences,
		Findings:               &h.f,
		Consumes:               h.consumes,
		Hooks:                  h,
		WallClockMovedFromLife: h.wallClockMovedFromLife,
		CanSnapshotExpire:      nil,
	}
}

func (h *consumerHistory) parseStatements() {
	h.t.Helper()
	h.hi.Statements = make([][]syntax.Statement, len(h.hi.Ops))
	h.idem.Group = make([]int, len(h.hi.Ops))
	h.idem.Marker = make([]int64, len(h.hi.Ops))
	for i, op := range h.hi.Ops {
		h.idem.Group[i] = -1
		if op.Request == nil {
			continue
		}
		for _, st := range op.Request.Steps() {
			p, err := syntax.Parse(st.SQL)
			if err != nil {
				h.t.Fatal(err)
			}
			h.hi.Statements[i] = append(h.hi.Statements[i], p.Statement)
		}
	}
}

func newConsumerHistory(t *testing.T, ops ...history.Op) *consumerHistory {
	h := &consumerHistory{
		t:       t,
		cc:      NewChecker(),
		hi:      &checkcore.HistoryIndex{Ops: ops, Committed: map[int][]logentry.LSN{}, CommitOp: map[logentry.LSN]int{}, ShardOf: map[logentry.LSN]ids.ShardID{}, LeaderTime: map[logentry.LSN]time.Time{}, MultiAssigned: map[logentry.LSN]bool{}, SendsOf: map[logentry.LSN][]int{}},
		idem:    &checkcore.IdempotencyIndex{ByMarker: map[int64]int{}, Marker: make([]int64, len(ops))},
		model:   newFakeModelView(),
		streams: newFakeStreamView(),
		fences:  newFakeFenceView(),
		now:     10e6,
	}
	h.parseStatements()
	h.cc.defs[testConsumer] = testConsumerDef()
	h.cc.names[testConsumer] = "c_test"
	return h
}

// addOp adds the operation op to the history, after the entries that it
// has, and reads the requests of the history again.
func (h *consumerHistory) addOp(op history.Op) {
	h.t.Helper()
	h.hi.Ops = append(h.hi.Ops, op)
	h.parseStatements()
}

// settled records a lone settlement that succeeded on the delivery of
// receipt.
func (h *consumerHistory) settled(receipt, action string) {
	h.consumes = append(h.consumes, history.ConsumeRecord{Index: len(h.consumes), Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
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
	h.hi.LSNs = append(h.hi.LSNs, h.lsn)
	h.hi.ShardOf[h.lsn], h.hi.LeaderTime[h.lsn] = ids.ShardID(shard), time.UnixMicro(h.now)
	if op >= 0 {
		for _, j := range h.idem.Sends(h.hi.Ops, op) {
			h.hi.Committed[j] = append(h.hi.Committed[j], h.lsn)
		}
		h.hi.CommitOp[h.lsn] = op
	}
	if h.lsn == 1 {
		h.cc.ReadSettlements(h.hi, h.consumes)
	}
	if err := h.cc.Apply(h.env(), h.lsn, op, ApplyChanges{CState: muts}); err != nil {
		h.t.Fatal(err)
	}
}

// consumerEventID returns the event ID of the event n of a test.
func consumerEventID(n byte) [16]byte { return [16]byte{0: 1, 15: n} }

// testEvent is the event n of the tenant tn of a test, with the ordering
// key key, or none for "", visible at the time n.
func testEvent(n byte, key string) consumerkey.ConsumerEvent {
	return consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(n), Size: 100}, Seq: ids.StreamSeq(n), VisibleAt: ids.EpochMicros(n), OrderingKey: optWhen(key != "", key)}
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
	if _, ok := h.streams.byID[id]; ok {
		return
	}
	ev := testEvent(n, key)
	raw := logentry.StreamEvent{
		EventID: id, Seq: ev.Seq, VisibleAt: ev.VisibleAt, HasTenant: tn != "", TenantTypeID: ids.TenantTypeID(sqlmodel.TenantType), Tenant: tn,
		HasOrderingKey: key != "", OrderingKey: logentry.NewEventText(key), Payload: logentry.NewEventBytes(loadEventBytes("t", fmt.Sprintf("e%d.0;", n))),
	}
	h.streams.raw[id] = raw
	h.streams.byID[id] = checkcore.StreamEventView{
		ID: id, Seq: uint64(ev.Seq), VisibleAt: int64(ev.VisibleAt), Size: checkcore.EventSize(raw),
		Tenant: optWhen(tn != "", tn), OrderingKey: optWhen(key != "", key),
		LSN: 1, HeldAt: opt.Some(logentry.LSN(1)),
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
	r, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptDelivery, ObjectID: testConsumer, EventID: consumerEventID(n), Token: streamkey.NewReceiptToken(token), Tenant: tenantOfTest(tn)})
	if err != nil {
		h.t.Fatal(err)
	}
	return r
}

// violations returns the violations of the checks of the Consumers so far,
// with those that need every commit.
func (h *consumerHistory) violations() []history.Violation {
	h.cc.CheckEnds(h.env())
	return h.f.Violations()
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
	h.cc.CountScenes(h.env())
	if n := h.f.Scenes()[SceneRedeliveredAfterExpiry]; n != 1 {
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
	// Settling an INFLIGHT delivery after DueAt elapsed (before expiry
	// commits) is valid.
	valid := newConsumerHistory(t)
	valid.settled(valid.receiptOf("a", 1, 11), history.SettleAck)
	valid.entry(-1, valid.pending("a", 1, ""))
	valid.entry(-1, valid.delPending("a", 1), valid.inflight("a", 1, "", 1, 11, valid.now+1e6, false))
	valid.now += 1e6
	valid.entry(-1, valid.delInflight("a", 1))
	if vs := valid.violations(); len(vs) > 0 {
		t.Fatalf("settling an INFLIGHT delivery past DueAt before expiry committed reported %v", vs)
	}

	// Settling a delivery already transitioned to retry waiting is EV-4.
	h := newConsumerHistory(t)
	h.settled(h.receiptOf("a", 1, 11), history.SettleAck)
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.now += 1e6
	h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now, true))
	h.entry(-1, h.delInflight("a", 1))
	expectOnly(t, h.violations(), "EV-4", "not INFLIGHT")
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
	expectOnly(t, h.violations(), "EV-7", "more than its max_delivering_per_tenant of 2")
}

func TestTheChecksOfTheConsumersReportATenantThatTheDeliveriesPass(t *testing.T) {
	h := newConsumerHistory(t)
	h.cc.defs[testConsumer].MaxInflightPerTenant = opt.Some[uint64](100)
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
	expectOnly(t, h.violations(), "EV-9", "more than its dead_letter_max_bytes")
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
		h.cc.names[ids.ObjectID(id)] = fmt.Sprintf("c%d", id)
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
		if n := h.cc.scenes[name]; n != want {
			t.Errorf("the history has %d scenes of %s, want %d", n, name, want)
		}
	}
}

func TestTheScenesOfTheConsumersCountTheRecordOfTheConsumers(t *testing.T) {
	h := keepRules(t)
	h.consumes = append(h.consumes,
		history.ConsumeRecord{Kind: history.ConsumeDisconnect, Worker: 5, Conn: 0, Unsettled: 2},
		history.ConsumeRecord{Kind: history.ConsumeDisconnect, Worker: 5, Conn: 1},
		history.ConsumeRecord{Kind: history.ConsumeSettle, Settle: &history.SettleRecord{Actions: []history.Settlement{{Receipt: h.receiptOf("a", 2, 12), Action: history.SettleAck}}, Outcome: history.OK, Reasons: []string{"RECEIPT_INVALID"}}},
	)
	h.cc.CountScenes(h.env())
	for name, want := range map[string]uint64{SceneConsumeCut: 1, SceneStaleSettleRejected: 1} {
		if n := h.f.Scenes()[name]; n != want {
			t.Errorf("the record has %d scenes of %s, want %d", n, name, want)
		}
	}
}

func TestTheChecksOfTheConsumersReportAnEffectThatAppearsTwice(t *testing.T) {
	h := newConsumerHistory(t)
	h.hi.LSNs = []logentry.LSN{1}
	h.model.rows[workload.CwTable] = [][]history.Value{
		{history.StringValue(workload.EffectKey("c_test", "e1", 1))},
		{history.StringValue(workload.EffectKey("c_test", "e1", 2))},
		{history.StringValue(workload.EffectKey("c_test", "e2", 1))},
	}
	expectOnly(t, h.violations(), "EV-3", "hold 2 rows of the event with the event ID e1")
}

// A lone settlement whose outcome is unknown, as after a kill, can have settled its
// delivery, and need not have.
func TestTheChecksOfTheConsumersTakeASettleOfAnUnknownOutcomeForACause(t *testing.T) {
	h := newConsumerHistory(t)
	for _, n := range []byte{1, 2} {
		h.consumes = append(h.consumes, history.ConsumeRecord{Index: len(h.consumes), Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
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
	h.consumes = append(h.consumes, history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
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
	h.consumes = append(h.consumes, history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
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

// Under committed-state receipt validity, an unknown-outcome NAK with DELAY 0
// can commit after DueAt; it must not trigger EV-2 retry backoff bounds, while
// an expiry with no unknown NAK violating retry_delay_min still reports EV-2.
func TestTheChecksOfTheConsumersSkipBackoffForUnknownNakPastDueAt(t *testing.T) {
	delayZero := int64(0)
	h := newConsumerHistory(t)
	h.cc.defs[testConsumer].RetryDelayMin = 5_000
	h.cc.defs[testConsumer].RetryDelayMax = 50_000
	h.consumes = append(h.consumes, history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
		Actions: []history.Settlement{{Receipt: h.receiptOf("a", 1, 11), Action: history.SettleNak, DelayMicros: &delayZero}}, Outcome: history.Unknown,
	}})
	h.entry(-1, h.pending("a", 1, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.now += 2e6
	h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now, true))
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("unknown NAK DELAY 0 committing past DueAt reported %v, want no violation", vs)
	}

	exp := newConsumerHistory(t)
	exp.cc.defs[testConsumer].RetryDelayMin = 5_000
	exp.cc.defs[testConsumer].RetryDelayMax = 50_000
	exp.entry(-1, exp.pending("a", 1, ""))
	exp.entry(-1, exp.delPending("a", 1), exp.inflight("a", 1, "", 1, 11, exp.now+1e6, false))
	exp.now += 2e6
	exp.entry(-1, exp.inflight("a", 1, "", 1, 11, exp.now, true))
	expectOnly(t, exp.violations(), "EV-2", "out of retry_delay_min 5000 and retry_delay_max 50000")
}

// A range of the state of a tenant, as PURGE TENANT deletes it, ends a
// delivery whose ACK of an unknown outcome never ran.
func TestTheChecksOfTheConsumersTakeARangeOverAnACKOfAnUnknownOutcome(t *testing.T) {
	h := newConsumerHistory(t)
	h.consumes = append(h.consumes, history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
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
	h.consumes = append(h.consumes, history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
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

// Two events that enter the DLQ in one entry pass its dead_letter_max_bytes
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
		Receipt: h.receiptOf(tn, n, token), EventID: checkcore.EventIDText(consumerEventID(n)), Seq: uint64(n), Type: "t", Tenant: tn,
		OrderingKey: key, DeliverCount: count, AckWaitMicros: 1e6, MaxDeliver: 3, Tag: fmt.Sprintf("e%d.0", n),
	}
	h.consumes = append(h.consumes, history.ConsumeRecord{Index: len(h.consumes), Kind: history.ConsumeDelivery, Consumer: "c_test", Delivery: d})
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
	d.EventID = checkcore.EventIDText(consumerEventID(2))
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
	d := h.cc.defs[testConsumer]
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
		set  func(*checkcore.StreamEventView)
		want string
	}{
		{"scheduled", func(ce *checkcore.StreamEventView) { ce.HeldAt = opt.None[logentry.LSN]() }, "its Stream does not hold it as visible"},
		{"canceled", func(ce *checkcore.StreamEventView) {
			ce.HeldAt = opt.None[logentry.LSN]()
			ce.CanceledAt = opt.Some(logentry.LSN(1))
		}, "its CANCEL committed at LSN 1"},
		{"unknown", nil, "no committed entry appended it"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newConsumerHistory(t)
			put := h.pending("a", 1, "")
			if tc.set == nil {
				delete(h.streams.byID, consumerEventID(1))
			} else {
				ce := h.streams.byID[consumerEventID(1)]
				tc.set(&ce)
				h.streams.byID[consumerEventID(1)] = ce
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
	h.cc.defs[testConsumer].MaxInflightPerTenant = opt.Some[uint64](3)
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
	h.cc.defs[testConsumer].MaxInflightPerTenant = opt.Some[uint64](3)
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
	id := checkcore.EventIDText(consumerEventID(1))
	read := history.Op{
		ID: 0, Request: &history.Request{Life: 1, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT * FROM dead_letters(c_test)"}}}, Outcome: history.OK, Ended: 2,
		Response: &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "_event_id"}}, Rows: [][]history.Value{{{UUID: &id}}, {{UUID: &id}}}}}},
	}
	h := newConsumerHistory(t, read)
	h.entry(-1, h.dlq("a", 1, 100, consumerkey.DeadLetterTerm))
	h.streams.lastLSN = h.lsn
	h.cc.CheckReads(h.env())
	expectOnly(t, h.f.Violations(), "TX-2", "of the Consumer c_test in 2 rows")
}

// A kill counts for a delivery that was in process at the last commit of a
// batch of its life, before its deadline: not for one whose ack_wait passed,
// nor for one that ended.
func TestTheScenesOfTheConsumersCountAKillWhileADeliveryIsInProcess(t *testing.T) {
	batch := history.Op{ID: 0, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "SELECT 1"}}}}, Outcome: history.OK}
	h := newConsumerHistory(t, batch)
	h.cc.defs[testConsumer].MaxInflightPerTenant = opt.Some[uint64](3)
	h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""), h.pending("a", 3, ""))
	h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	h.entry(-1, h.delPending("a", 3), h.inflight("a", 3, "", 1, 13, h.now+5e6, false))
	h.entry(-1, h.inflight("a", 3, "", 1, 13, h.now, true))
	h.now += 2e6
	h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
	h.entry(0)
	for l := logentry.LSN(1); l <= h.lsn; l++ {
		h.hi.LSNs = append(h.hi.LSNs, l)
	}
	h.delivered("a", 1, "", 1, 11)
	h.delivered("a", 2, "", 1, 12)
	h.delivered("a", 3, "", 1, 13)
	if n := h.cc.CountLifeConsumerScenes(h.env(), workload.LifeEnds{Killed: []int{0}})[SceneKillAfterDelivery]; n != 1 {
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
		Response: &history.Response{Results: []history.StepResult{{MatchedCount: count, ChangedCount: count}}},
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
	k, err := consumerkey.ConsumerPendingKey(testConsumer, tenantOfTest(tn), consumerkey.BandInStream, consumerkey.ConsumerQueuePos{QueuedAt: ids.EpochMicros(at), EnqueueSeq: consumerkey.EnqueueSeq(ev.Seq)}, consumerEventID(n))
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
	return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{SeekEpoch: streamkey.SeekEpoch(epoch)})}
}

// redriveRules is keepRules after which a REDRIVE (operation 0) moves the
// event 2 back from the DLQ, and a delivery with the redrive_count 1 takes
// it.
func redriveRules(t *testing.T, redrive history.Op) *consumerHistory {
	h := newConsumerHistory(t, redrive)
	keep := keepRules(t)
	h.consumes, h.cc, h.streams, h.lsn, h.now = keep.consumes, keep.cc, keep.streams, keep.lsn, keep.now
	h.hi.LSNs = slices.Clone(keep.hi.LSNs)
	for l := logentry.LSN(1); l <= h.lsn; l++ {
		h.hi.ShardOf[l], h.hi.LeaderTime[l] = shardA, keep.hi.LeaderTime[l]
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
	expectOnly(t, h.violations(), "TX-3", "takes 1 events from the DLQ, and the statement returned changed_count 2")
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
			Outcome: history.OK, Invoked: 2 * id, Ended: 2*id + 1, Response: &history.Response{Results: []history.StepResult{{MatchedCount: count, ChangedCount: count}, {ChangedCount: 1}}},
		}
	}
	purge := history.Op{
		ID: 1, Request: &history.Request{Tenant: opt.Some("a"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "PURGE TENANT"}, workload.MarkerStepIn("a", 2)}}},
		Outcome: history.OK, Invoked: 2, Ended: 3, Response: &history.Response{Results: []history.StepResult{{}, {ChangedCount: 1}}},
	}
	h := newConsumerHistory(t, redrive(0, 0), purge, redrive(2, count))
	h.settleKeepRules()
	h.entry(0)
	h.entry(1)
	h.keepRules()
	dead := h.now
	h.now++
	h.entry(0, h.delDLQ("a", 2, dead), h.redriven("a", 2, h.now, 1, 1))
	h.hi.SendsOf[h.lsn] = []int{2}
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
	expectOnly(t, h.violations(), "TX-3", "the REDRIVE of the Consumer c_test of operation 2 of the tenant a takes 1 events from the DLQ, and the statement returned changed_count 2")
}

// A REDRIVE with LIMIT 1 moves the oldest event of the DLQ that it selects.
func TestTheChecksOfTheConsumersReportARedriveThatSkipsTheOldestEvent(t *testing.T) {
	h := redriveRules(t, dlqOp(0, "a", "REDRIVE FROM dead_letters(c_test) WHERE type = 't' LIMIT 1", 1))
	h.now++
	if d, ok := deliveryOf(h.receiptOf("a", 3, 31)); ok {
		h.cc.settles[d] = append(h.cc.settles[d], &settleAct{action: history.SettleTerm, ev: d.ev, token: d.token})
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
		h.cc.CountScenes(h.env())
		if n := h.f.Scenes()[SceneDLQLimitDeleted]; n != 0 {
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
	h.consumes = append(h.consumes, history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
		Actions: []history.Settlement{{Receipt: h.receiptOf("a", 1, 11), Action: history.SettleAck}}, Outcome: history.OK, Reasons: []string{"RECEIPT_INVALID"},
	}})
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks of the Consumers report %v for a SEEK that ends a delivery", vs)
	}
	h.cc.CountScenes(h.env())
	if n := h.f.Scenes()[SceneSeekStaleSettleRejected]; n != 1 {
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
				h.cc.defs[testConsumer].MaxDefer = tc.maxDefer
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
	if n := h.cc.scenes[SceneRedriveWhileDelivering]; n != 1 {
		t.Errorf("the history has %d scenes of %s, want 1", n, SceneRedriveWhileDelivering)
	}
}

// A probe of the REDRIVE near the limit of the writes that failed with
// TX_TOO_LARGE counts the scene once the REDRIVEs with a LIMIT after it
// moved events, and then none.
func TestTheScenesOfTheConsumersCountTheRedrivesWithALimitAfterAProbe(t *testing.T) {
	probe := dlqOp(0, "a", "REDRIVE FROM dead_letters(c_test)", 0)
	ex, _ := probe.Request.ExecuteTx()
	ex.Probe = opt.Some(history.RedriveExecuteTxProbe())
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
		if got := h.cc.redriveDrains(h.env()); got != tc.want {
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
		h.cc.CountScenes(h.env())
		if n := h.f.Scenes()[SceneSeekBackfilled]; n != tc.want {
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
	h.cc.CountScenes(h.env())
	if n := h.f.Scenes()[SceneSeekBackfilled]; n != 1 {
		t.Errorf("the history has %d scenes of %s, want 1", n, SceneSeekBackfilled)
	}
}

// While the backfill of a SEEK of a tenant goes on, the events that wait
// after its cursor take no delivery, so an entry that delivers to another
// tenant only keeps EV-8. Without the backfill, the tenant could take one.
func TestTheChecksOfTheConsumersTakeTheEventsAfterTheCursorOfABackfillForWaiting(t *testing.T) {
	for _, backfill := range []bool{true, false} {
		h := newConsumerHistory(t)
		h.cc.defs[testConsumer].MaxInflightPerTenant = opt.Some[uint64](3)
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
	var maxSize, maxPerTenant opt.Val[uint64]
	if size > 0 {
		maxSize = opt.Some(size)
	}
	if perTenant > 0 {
		maxPerTenant = opt.Some(perTenant)
	}
	q := &catalog.Queue{
		ID:                   catalog.ObjectID(testConsumer),
		MaxSize:              maxSize,
		MaxSizePerTenant:     maxPerTenant,
		DeliveryPolicy:       catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](max), AckWait: ids.DurationMicros(1e6), MaxDeliver: 3, MaxDefer: 2},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
	}
	h.cc.queues[testConsumer], h.cc.defs[testConsumer] = q, queueAsConsumer(q)
}

// queueEvent makes the event n of the tenant tn an event of the Queue that
// the entry at lsn appended, visible at its commit.
func (h *consumerHistory) queueEvent(tn string, n byte, lsn logentry.LSN) {
	id := consumerEventID(n)
	ev := testEvent(n, "")
	raw := logentry.StreamEvent{EventID: id, Seq: ev.Seq, VisibleAt: ev.VisibleAt, HasTenant: tn != "", TenantTypeID: ids.TenantTypeID(sqlmodel.TenantType), Tenant: tn, Payload: logentry.NewEventBytes(loadEventBytes("t", fmt.Sprintf("e%d.0;", n)))}
	h.streams.raw[id] = raw
	h.streams.byID[id] = checkcore.StreamEventView{
		ID: id, Seq: uint64(ev.Seq), VisibleAt: int64(ev.VisibleAt), Size: checkcore.EventSize(raw),
		Tenant: optWhen(tn != "", tn), Stream: logentry.StreamID(testConsumer), LSN: lsn,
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

// The events of a Queue that are not settled count in its max_bytes and
// its max_bytes_per_tenant.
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
		want := "more than its max_bytes of 150 bytes"
		if perTenant {
			want = "more than its max_bytes_per_tenant of 150 bytes"
		}
		expectOnly(t, h.violations(), "EV-9", want)
	}
}

// A Queue without TENANT KEY delivers first at most max_delivering events.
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
			t.Errorf("the checks of the Queues report %v for two events in process under max_delivering 2", vs)
		}
		if max == 1 {
			expectOnly(t, vs, "EV-7", "more than its max_delivering of 1")
		}
	}
}

// An event that an INSERT INTO dead_letters() put in the DLQ of another
// Consumer is not delivered (EV-3), and an event enters a DLQ from no state
// only by such an INSERT (TX-2).
func TestTheChecksOfTheConsumersReportAnEventOfTheDLQOfAnotherConsumer(t *testing.T) {
	h := newConsumerHistory(t)
	h.streamEvent("a", 1, "")
	ev := h.streams.byID[consumerEventID(1)]
	ev.DLQOf = opt.Some("c_other")
	h.streams.byID[consumerEventID(1)] = ev
	h.entry(-1, h.pending("a", 1, ""))
	expectOnly(t, h.violations(), "EV-3", "put the event in the DLQ of c_other alone")

	h = newConsumerHistory(t)
	h.streamEvent("a", 1, "")
	h.entry(-1, h.dlq("a", 1, 100, consumerkey.DeadLetterTerm))
	expectOnly(t, h.violations(), "TX-2", "and no INSERT INTO dead_letters() of its batch emits it in that entry")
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
		h.cc.defs[testConsumer] = d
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
		h.consumes = append(h.consumes, history.ConsumeRecord{Index: 0, Kind: history.ConsumeDelivery, Consumer: "c_test", OneTenant: tenant, Delivery: &history.DeliveryRecord{
			Receipt: h.receiptOf("a", 1, 11), EventID: checkcore.EventIDText(consumerEventID(1)), Seq: 1, Type: "t", Tenant: "a", DeliverCount: 1, AckWaitMicros: 1e6, MaxDeliver: 3, Tag: "e1.0",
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
			h.consumes = append(h.consumes, history.ConsumeRecord{Kind: history.ConsumeProbe, Probe: &p})
			vs := h.violations()
			if tc.want == "" {
				if len(vs) > 0 {
					t.Errorf("the checks report %v for a probe that the server answered as it says", vs)
				}
				if n := h.cc.scenes[workload.ProbeQueueFull]; n != 1 {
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
		{"scheduled", workload.ExtendProbeRecord(workload.ProbeExtendScheduled, 0, history.OK, "", "", ""), ""},
		{"scheduled invalid", workload.ExtendProbeRecord(workload.ProbeExtendScheduled, 0, history.OK, invalid, "STREAM", "public."+workload.CapStream), "fails with RECEIPT_INVALID, and the step succeeds"},
		{"scheduled invalid record", &history.ProbeRecord{Step: workload.ProbeExtendScheduled, Outcome: history.OK, Reason: invalid}, "fails with RECEIPT_INVALID, and the step succeeds"},
		{"visible at", workload.ExtendProbeRecord(workload.ProbeExtendVisibleAt, 0, history.OK, invalid, "STREAM", "public."+workload.CapStream), ""},
		{"visible at wrong type", workload.ExtendProbeRecord(workload.ProbeExtendVisibleAt, 0, history.OK, invalid, "QUEUE", "public."+workload.CapStream), `the objectType "QUEUE", and the objectName "public.` + workload.CapStream + `"`},
		{"visible at wrong name", workload.ExtendProbeRecord(workload.ProbeExtendVisibleAt, 0, history.OK, invalid, "STREAM", "public.other"), `the objectType "STREAM", and the objectName "public.other"`},
		{"visible at missing object", workload.ExtendProbeRecord(workload.ProbeExtendVisibleAt, 0, history.OK, invalid, "", ""), `the objectType "", and the objectName ""`},
		{"visible at extended", workload.ExtendProbeRecord(workload.ProbeExtendVisibleAt, 0, history.OK, "", "", ""), "and the step fails with RECEIPT_INVALID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newConsumerHistory(t)
			h.consumes = append(h.consumes, history.ConsumeRecord{Kind: history.ConsumeProbe, Probe: tc.record})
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
			probeCase{"step " + r, workload.StepProbeRecord(workload.ProbeQueueReclaimAck, 0, history.EndRequestEvent{Outcome: history.Fail, Reason: opt.Some(r)}), ""},
			probeCase{"fail " + r, &history.ProbeRecord{Step: workload.ProbeQueueTenantQuota, Want: quota, WantType: "QUEUE", WantName: "public.ev_qcap", Outcome: workload.ProbeOutcome(history.Fail, r, true), Reason: r}, ""},
		)
	}
	for _, r := range transient {
		cases = append(cases, probeCase{"extend " + r, workload.ExtendProbeRecord(workload.ProbeExtendScheduled, 0, history.Fail, r, "", ""), ""})
	}
	cases = append(cases,
		probeCase{"step other", workload.StepProbeRecord(workload.ProbeQueueReclaimAck, 0, history.EndRequestEvent{Outcome: history.Fail, Reason: opt.Some(quota)}), "fails with TENANT_QUOTA_EXCEEDED, and the step succeeds"},
		probeCase{"fail other", &history.ProbeRecord{Step: workload.ProbeQueueTenantQuota, Want: quota, WantType: "QUEUE", WantName: "public.ev_qcap", Outcome: workload.ProbeOutcome(history.Fail, reasons.BufferFull.Reason(), true), Reason: reasons.BufferFull.Reason()}, "fails with BUFFER_FULL"},
		probeCase{"extend conflict", workload.ExtendProbeRecord(workload.ProbeExtendScheduled, 0, history.Fail, reasons.TxConflict.Reason(), "", ""), "fails with TX_CONFLICT, and the step succeeds"},
	)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newConsumerHistory(t)
			h.consumes = append(h.consumes, history.ConsumeRecord{Kind: history.ConsumeProbe, Probe: tc.record})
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
	id := consumerEventID(n)
	raw := logentry.StreamEvent{EventID: id, Seq: ids.StreamSeq(n), HasTenant: tn != "", TenantTypeID: ids.TenantTypeID(sqlmodel.TenantType), Tenant: tn, Payload: logentry.NewEventBytes(make([]byte, payload))}
	ce := checkcore.StreamEventView{
		ID: id, Seq: uint64(n), Size: checkcore.EventSize(raw),
		Tenant: optWhen(tn != "", tn), Stream: logentry.StreamID(testConsumer), Shard: shardA,
		LSN: lsn, SchedAt: opt.Some(lsn),
	}
	h.streams.raw[id] = raw
	h.streams.byID[id] = ce
	h.streams.appended[lsn] = append(h.streams.appended[lsn], ce)
	if h.streams.sched[shardA] == nil {
		h.streams.sched[shardA] = map[string]checkcore.StreamEventView{}
	}
	h.streams.sched[shardA][fmt.Sprint(n)] = ce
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
			t.Errorf("the checks of the Queues report %v for a Queue at its max_bytes_per_tenant", vs)
		}
		if payload == 101 {
			expectOnly(t, vs, "EV-9", "holds 201 bytes of events of the tenant a that are not settled, more than its max_bytes_per_tenant of 200 bytes")
		}
	}
}

// termed puts the event n of the tenant a of size bytes in the DLQ of
// c_test with a TERM of its delivery with the token 10+n, at the leader
// time that it returns.
func (h *consumerHistory) termed(n byte, size uint32) int64 {
	h.t.Helper()
	token := 10 + uint64(n)
	if d, ok := deliveryOf(h.receiptOf("a", n, token)); ok {
		h.cc.settles[d] = append(h.cc.settles[d], &settleAct{action: history.SettleTerm, ev: d.ev, token: d.token})
	}
	h.entry(-1, h.pending("a", n, ""))
	h.entry(-1, h.delPending("a", n), h.inflight("a", n, "", 1, token, h.now+1e6, false))
	h.entry(-1, h.delInflight("a", n), h.dlq("a", n, size, consumerkey.DeadLetterTerm))
	return h.now
}

// The events that a REDRIVE moved back out of the Stream count in the DLQ:
// a move to the DLQ that passes dead_letter_max_bytes with them deletes the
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
			h.cc.settles[d] = append(h.cc.settles[d], &settleAct{action: history.SettleTerm, ev: d.ev, token: d.token})
		}
		h.entry(-1, h.pending("a", 2, ""))
		h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
		h.now++
		h.entry(-1, h.delInflight("a", 2), h.dlq("a", 2, 100, consumerkey.DeadLetterTerm), h.delDLQ("a", 1, dead))
		vs := h.violations()
		if size > 100 && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a DLQ that passes its max_bytes with an event out of the Stream", vs)
		}
		if size == 100 {
			expectOnly(t, vs, "EV-2", "no limit of the DLQ that it passes")
		}
	}
}

// The events of a Consumer that a REDRIVE moved back while the Stream had
// them count in its DLQ too: a move to the DLQ that passes
// dead_letter_max_bytes with them deletes the oldest events of the DLQ.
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
			h.cc.settles[d] = append(h.cc.settles[d], &settleAct{action: history.SettleTerm, ev: d.ev, token: d.token})
		}
		h.entry(-1, h.pending("a", 2, ""))
		h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
		h.now++
		h.entry(-1, h.delInflight("a", 2), h.dlq("a", 2, 100, consumerkey.DeadLetterTerm), h.delDLQ("a", 1, dead))
		vs := h.violations()
		if size > 100 && len(vs) > 0 {
			t.Errorf("the checks of the Consumers report %v for a DLQ that passes its max_bytes with a redriven event in the Stream", vs)
		}
		if size == 100 {
			expectOnly(t, vs, "EV-2", "no limit of the DLQ that it passes")
		}
	}
}

// dead_letter_max_bytes_per_tenant counts the DLQ of each tenant apart: a
// move to the DLQ that passes it deletes the oldest events of the tenant,
// and a DLQ of a tenant above it is a violation of EV-9, unless the bound of
// the bytes of each tenant that the shard records is above the limit, as
// after an ALTER that lowered it.
func TestTheChecksOfTheConsumersTakeTheTenantLimitOfTheDLQ(t *testing.T) {
	// The first event holds 1048500 bytes, under the limit of 1 MiB, and the
	// event that moves to the DLQ passes it.
	for _, size := range []uint32{1048500, 100} {
		h := newConsumerHistory(t)
		d := h.cc.defs[testConsumer]
		d.DeadLetterMaxSize, d.DeadLetterMaxSizePerTenant = opt.Some[uint64](4<<20), opt.Some[uint64](1<<20)
		dead := h.termed(1, size)
		if d, ok := deliveryOf(h.receiptOf("a", 2, 12)); ok {
			h.cc.settles[d] = append(h.cc.settles[d], &settleAct{action: history.SettleTerm, ev: d.ev, token: d.token})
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
		d := h.cc.defs[testConsumer]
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
			expectOnly(t, vs, "EV-9", "more than its dead_letter_max_bytes_per_tenant")
		}
	}
}

// EV-8 holds for the streams of Consume of every tenant: the deliveries of
// a Consumer that a stream of one tenant takes need not be fair.
func TestTheChecksOfTheConsumersTakeAnUnfairConsumerOfAStreamOfOneTenant(t *testing.T) {
	for _, one := range []string{"", "a"} {
		h := newConsumerHistory(t)
		h.cc.defs[testConsumer].MaxInflightPerTenant = opt.Some[uint64](100)
		h.consumes = append(h.consumes, history.ConsumeRecord{Kind: history.ConsumeDelivery, Consumer: "c_test", OneTenant: one, Delivery: &history.DeliveryRecord{
			Receipt: h.receiptOf("a", 1, 11), EventID: checkcore.EventIDText(consumerEventID(1)), Seq: 1, Type: "t", Tenant: "a", DeliverCount: 1, AckWaitMicros: 1e6, MaxDeliver: 3, Tag: "e1.0",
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
	rc.Index, rc.At = len(h.consumes), h.events
	h.consumes = append(h.consumes, rc)
}

// control records action of c_test, which the controller sent at the next
// event, and which ended with o and changed.
func (h *pauseHistory) control(action string, o history.Outcome, changed bool) {
	h.events++
	h.record(history.ConsumeRecord{Kind: history.ConsumeControl, Consumer: "c_test", Control: &history.ControlRecord{
		Action: action, Kind: workload.KindConsumer, Invoked: h.events, Before: len(h.consumes), Outcome: o, Changed: changed,
	}})
}

// delivered records the delivery count of the event n of the tenant a with
// the token token, which the stream conn of the worker worker of the
// tenant oneTenant, or of every tenant for "", got.
func (h *pauseHistory) delivered(worker, conn int, oneTenant string, n byte, token, count uint64) {
	h.record(history.ConsumeRecord{Worker: worker, Kind: history.ConsumeDelivery, Consumer: "c_test", Conn: conn, OneTenant: oneTenant, Delivery: &history.DeliveryRecord{
		Receipt: h.receiptOf("a", n, token), EventID: fmt.Sprint(n), Tenant: "a", Tag: fmt.Sprintf("e%d.0;", n), DeliverCount: count, MaxDeliver: 3,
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
	i := len(h.hi.Ops)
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
	ev := h.streams.byID[consumerEventID(n)]
	ev.LSN = lsn
	h.streams.byID[consumerEventID(n)] = ev
	h.commits[lsn] = i
}

// read adds a read of the state of c_test in the life life, which
// returned state and pausedAt.
func (h *pauseHistory) read(life int, state string, pausedAt history.Value) {
	h.t.Helper()
	h.op(life, []history.Step{{SQL: workload.PauseStatsSQL(workload.KindConsumer, "c_test")}}, history.StepResult{Rows: [][]history.Value{{history.StringValue(state), pausedAt}}})
}

// pauseViolations returns the violations of the checks of the pauses.
func (h *pauseHistory) pauseViolations() []history.Violation {
	maps.Copy(h.hi.CommitOp, h.commits)
	h.cc.checkPauses(h.env())
	return h.f.Violations()
}

// keepPauseRules writes a history that keeps the rules of the pauses: two
// workers share c_test and get deliveries, a PAUSE answers, the workers
// get the deliveries of their credits from before it, a second PAUSE finds
// c_test paused, the reads of its state return PAUSED, an event emitted in
// the window waits, and the RESUME delivers it.
func keepPauseRules(t *testing.T) *pauseHistory {
	h := newPauseHistory(t)
	paused := history.TimestampValue(1_800_000_000, 0)
	h.read(0, checkcore.StateActive, history.NullValue())
	h.delivered(1, 0, "", 1, 11, 1)
	h.control(workload.ActionPause, history.OK, true)
	h.read(0, checkcore.StatePaused, paused)
	h.emitted(20)
	for n := range byte(workload.ConsumerWindow + 1) {
		h.delivered(1, 0, "", 2+n, 12, 1)
	}
	for n := range byte(workload.ConsumerWindow - 1) {
		h.delivered(2, 0, "", 7+n, 13, 1)
	}
	h.control(workload.ActionPause, history.OK, false)
	h.read(0, checkcore.StatePaused, paused)
	h.control(workload.ActionResume, history.OK, true)
	h.read(0, checkcore.StateActive, history.NullValue())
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
		if h.cc.scenes[name] == 0 {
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
			Action: c.action, Kind: workload.KindOutbox, Invoked: h.events, Before: len(h.consumes), Outcome: history.OK, Count: c.count, Changed: c.changed,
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
	h.consumes[0].Control.Count = 1
	expectOnly(t, h.pauseViolations(), "EV-10", "with the count 1")
}

// After a RESUME whose outcome is unknown, the state of the target is not
// known, and the next PAUSE can answer either changed.
func TestTheChecksOfTheConsumersTakeNoStateAfterAnUnknownResume(t *testing.T) {
	for _, changed := range []bool{false, true} {
		h := newPauseHistory(t)
		h.control(workload.ActionPause, history.OK, true)
		h.control(workload.ActionResume, history.Unknown, false)
		h.read(0, checkcore.StatePaused, history.TimestampValue(1, 0))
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
	h.read(0, checkcore.StatePaused, history.TimestampValue(1, 0))
	h.control(workload.ActionResume, history.Fail, false)
	h.emitted(1)
	h.delivered(1, 0, "", 1, 11, 1)
	h.read(1, checkcore.StatePaused, history.TimestampValue(2, 0))
	vs := h.pauseViolations()
	expectOnly(t, vs, "EV-10", "every send of the batch of the event started after the PAUSE answered")
	expectOnly(t, vs, "EV-10", "in the same paused window")
	if n := h.cc.scenes[ScenePausedAcrossRestart]; n != 1 {
		t.Errorf("the history has %d scenes of %s, want 1", n, ScenePausedAcrossRestart)
	}
}

func TestTheChecksOfTheConsumersReportAReadOfAPausedTargetAsActive(t *testing.T) {
	h := newPauseHistory(t)
	h.control(workload.ActionPause, history.OK, true)
	h.read(0, checkcore.StateActive, history.NullValue())
	expectOnly(t, h.pauseViolations(), "EV-10", "which was PAUSED")
}

func TestTheChecksOfTheConsumersReportAPauseThatMovesPausedAt(t *testing.T) {
	h := newPauseHistory(t)
	h.control(workload.ActionPause, history.OK, true)
	h.read(0, checkcore.StatePaused, history.TimestampValue(1, 0))
	h.control(workload.ActionPause, history.OK, false)
	h.read(0, checkcore.StatePaused, history.TimestampValue(2, 0))
	expectOnly(t, h.pauseViolations(), "EV-10", "in the same paused window")
}

func TestTheScenesOfTheConsumersCountTheRequestsOfAPausedTarget(t *testing.T) {
	h := newPauseHistory(t)
	h.delivered(1, 0, "", 1, 11, 1)
	h.control(workload.ActionPause, history.OK, true)
	h.record(history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
		Invoked: h.events + 1, Actions: []history.Settlement{{Receipt: h.receiptOf("a", 1, 11), Action: history.SettleExtend}}, Outcome: history.OK, Reasons: []string{""},
	}})
	h.op(0, []history.Step{{SQL: "REDRIVE FROM dead_letters(c_test) WHERE type = 'cw.job'"}}, history.StepResult{MatchedCount: 1, ChangedCount: 1})
	h.read(1, checkcore.StatePaused, history.TimestampValue(1, 0))
	if vs := h.pauseViolations(); len(vs) > 0 {
		t.Fatalf("the checks of the pauses found %v", vs)
	}
	for _, name := range []string{SceneSettleWhilePaused, SceneRedriveWhilePaused, ScenePausedAcrossRestart} {
		if n := h.cc.scenes[name]; n != 1 {
			t.Errorf("the history has %d scenes of %s, want 1", n, name)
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
	h.hi.LSNs = append(h.hi.LSNs, h.lsn)
	h.hi.ShardOf[h.lsn], h.hi.LeaderTime[h.lsn] = shardA, time.UnixMicro(h.now)
	f := h.fence(tn)
	h.fences.setting[tn] = true
	if err := h.cc.Apply(h.env(), h.lsn, -1, ApplyChanges{CState: muts}); err != nil {
		h.t.Fatal(err)
	}
	delete(h.fences.setting, tn)
	tf, err := keyspace.DecodeTenantFence(f.Value)
	if err != nil {
		h.t.Fatal(err)
	}
	h.fences.current[tn] = tf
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
	if h.cc.scenes[checkcore.SceneFenceGaveBack] != 1 {
		t.Errorf("the give back of a fence counts %d scenes %s, want 1", h.cc.scenes[checkcore.SceneFenceGaveBack], checkcore.SceneFenceGaveBack)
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

// applyCatalog applies a catalog mutation entry at op with the given consumer,
// queue, or schedule definitions and names.
func (h *consumerHistory) applyCatalog(op int, ch ApplyChanges) {
	h.t.Helper()
	h.lsn++
	h.hi.LSNs = append(h.hi.LSNs, h.lsn)
	h.hi.ShardOf[h.lsn], h.hi.LeaderTime[h.lsn] = shardA, time.UnixMicro(h.now)
	if op >= 0 {
		h.hi.CommitOp[h.lsn] = op
	}
	if err := h.cc.Apply(h.env(), h.lsn, op, ch); err != nil {
		h.t.Fatal(err)
	}
}

func makePolicyOp(id, invoked, ended int, outcome history.Outcome) history.Op {
	return history.Op{
		ID:      id,
		Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "SELECT 1"}}}},
		Outcome: outcome,
		Invoked: invoked,
		Ended:   ended,
	}
}

func TestCheckSubscriptionsValidatesHandshakeAndTimeAwarePolicies(t *testing.T) {
	newTimeline := func(t *testing.T) *consumerHistory {
		t.Helper()
		ops := []history.Op{
			makePolicyOp(0, 0, 1, history.OK),
			makePolicyOp(1, 10, 12, history.OK),
			makePolicyOp(2, 30, 32, history.OK),
		}
		h := newConsumerHistory(t, ops...)
		d3 := testConsumerDef()
		d3.MaxDeliver = 3
		h.applyCatalog(0, ApplyChanges{
			ConsumerNames: map[string]catalog.ObjectID{"c_test": testConsumer},
			Consumers:     map[catalog.ObjectID]*catalog.Consumer{testConsumer: d3},
		})
		d7 := testConsumerDef()
		d7.MaxDeliver = 7
		h.applyCatalog(1, ApplyChanges{
			Consumers: map[catalog.ObjectID]*catalog.Consumer{testConsumer: d7},
		})
		d2 := testConsumerDef()
		d2.MaxDeliver = 2
		h.applyCatalog(2, ApplyChanges{
			Consumers: map[catalog.ObjectID]*catalog.Consumer{testConsumer: d2},
		})
		return h
	}

	for _, tc := range []struct {
		name     string
		consumer string
		target   string
		md       uint64
		invoked  int
		at       int
		want     string
	}{
		{"idle before first alter", "c_test", "public.c_test", 3, 2, 5, ""},
		{"future value before first alter", "c_test", "public.c_test", 7, 2, 5, "matches no reachable committed catalog policy"},
		{"overlap alter accepts old", "c_test", "public.c_test", 3, 9, 11, ""},
		{"overlap alter accepts new", "c_test", "public.c_test", 7, 9, 11, ""},
		{"overlap alter rejects unrelated", "c_test", "public.c_test", 2, 9, 11, "matches no reachable committed catalog policy"},
		{"between alters accepts current", "public.c_test", "public.c_test", 7, 15, 20, ""},
		{"between alters rejects stale", "c_test", "public.c_test", 3, 15, 20, "matches no reachable committed catalog policy"},
		{"between alters rejects future", "c_test", "public.c_test", 2, 15, 20, "matches no reachable committed catalog policy"},
		{"after second alter accepts latest", "public.c_test", "public.c_test", 2, 40, 45, ""},
		{"after second alter rejects stale", "c_test", "public.c_test", 7, 40, 45, "matches no reachable committed catalog policy"},
		{"bare non-canonical target rejected", "c_test", "c_test", 3, 2, 5, `returned target "c_test" instead of "public.c_test"`},
		{"wrong target rejected", "c_test", "public.c_other", 3, 2, 5, `returned target "public.c_other" instead of "public.c_test"`},
		{"zero max_deliver rejected", "c_test", "public.c_test", 0, 2, 5, "outside [1, 1000]"},
		{"over-limit max_deliver rejected", "c_test", "public.c_test", 1001, 2, 5, "outside [1, 1000]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTimeline(t)
			h.consumes = append(h.consumes, history.ConsumeRecord{
				Index: 0, At: tc.at, Worker: 1, Life: 0, Conn: 0,
				Kind: history.ConsumeSubscribed, Consumer: tc.consumer,
				Subscribed: &history.SubscribeRecord{
					SubscribedTarget:     tc.target,
					SubscribedMaxDeliver: tc.md,
					Invoked:              tc.invoked,
				},
			})
			vs := h.violations()
			if tc.want == "" {
				if len(vs) > 0 {
					t.Fatalf("unexpected violations: %v", vs)
				}
				return
			}
			expectOnly(t, vs, "EV-4", tc.want)
		})
	}

	t.Run("unknown alter keeps old and new reachable", func(t *testing.T) {
		ops := []history.Op{
			makePolicyOp(0, 0, 1, history.OK),
			makePolicyOp(1, 10, -1, history.Unknown),
		}
		h := newConsumerHistory(t, ops...)
		d3 := testConsumerDef()
		d3.MaxDeliver = 3
		h.applyCatalog(0, ApplyChanges{
			ConsumerNames: map[string]catalog.ObjectID{"c_test": testConsumer},
			Consumers:     map[catalog.ObjectID]*catalog.Consumer{testConsumer: d3},
		})
		d8 := testConsumerDef()
		d8.MaxDeliver = 8
		h.applyCatalog(1, ApplyChanges{
			Consumers: map[catalog.ObjectID]*catalog.Consumer{testConsumer: d8},
		})
		for _, md := range []uint64{3, 8} {
			h.consumes = []history.ConsumeRecord{{
				Index: 0, At: 20, Worker: 1, Life: 0, Conn: 0,
				Kind: history.ConsumeSubscribed, Consumer: "c_test",
				Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.c_test", SubscribedMaxDeliver: md, Invoked: 15},
			}}
			h.f = checkcore.Findings{}
			if vs := h.violations(); len(vs) > 0 {
				t.Errorf("max_deliver %d: unexpected violations: %v", md, vs)
			}
		}
	})

	t.Run("duplicate handshake rejected", func(t *testing.T) {
		h := newTimeline(t)
		sub := history.ConsumeRecord{
			Index: 0, At: 5, Worker: 1, Life: 0, Conn: 0,
			Kind: history.ConsumeSubscribed, Consumer: "c_test",
			Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.c_test", SubscribedMaxDeliver: 3, Invoked: 2},
		}
		dup := sub
		dup.Index = 1
		h.consumes = append(h.consumes, sub, dup)
		expectOnly(t, h.violations(), "EV-4", "duplicate SubscribeResult handshake")
	})

	t.Run("nil handshake payload rejected", func(t *testing.T) {
		h := newTimeline(t)
		h.consumes = append(h.consumes, history.ConsumeRecord{
			Index: 0, At: 5, Worker: 1, Life: 0, Conn: 0,
			Kind: history.ConsumeSubscribed, Consumer: "c_test",
		})
		expectOnly(t, h.violations(), "EV-4", "no details")
	})

	t.Run("delivery before handshake rejected", func(t *testing.T) {
		h := newTimeline(t)
		h.entry(-1, h.pending("a", 1, ""))
		h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
		h.delivered("a", 1, "", 1, 11)
		h.consumes = append(h.consumes, history.ConsumeRecord{
			Index: 1, At: 5, Worker: 0, Life: 0, Conn: 0,
			Kind: history.ConsumeSubscribed, Consumer: "c_test",
			Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.c_test", SubscribedMaxDeliver: 3, Invoked: 2},
		})
		expectOnly(t, h.violations(), "EV-4", "before its SubscribeResult handshake")
	})

	t.Run("delivery without handshake rejected when policies exist", func(t *testing.T) {
		h := newTimeline(t)
		h.entry(-1, h.pending("a", 1, ""))
		h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
		h.delivered("a", 1, "", 1, 11)
		expectOnly(t, h.violations(), "EV-4", "no preceding SubscribeResult handshake")
	})
}

func TestCheckDeliveriesTracksPerDeliveryMaxDeliverAcrossAlterAndRename(t *testing.T) {
	t.Run("online alter updates expected delivery max_deliver", func(t *testing.T) {
		ops := []history.Op{
			makePolicyOp(0, 0, 1, history.OK),
			makePolicyOp(1, 10, 12, history.OK),
			makePolicyOp(2, 30, 32, history.OK),
		}
		h := newConsumerHistory(t, ops...)
		d3 := testConsumerDef()
		d3.MaxDeliver, d3.MaxInflightPerTenant = 3, opt.Some[uint64](3)
		h.applyCatalog(0, ApplyChanges{
			ConsumerNames: map[string]catalog.ObjectID{"c_test": testConsumer},
			Consumers:     map[catalog.ObjectID]*catalog.Consumer{testConsumer: d3},
		})
		h.entry(-1, h.pending("a", 1, ""), h.pending("a", 2, ""), h.pending("a", 3, ""))
		h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
		d5 := testConsumerDef()
		d5.MaxDeliver, d5.MaxInflightPerTenant = 5, opt.Some[uint64](3)
		h.applyCatalog(1, ApplyChanges{
			Consumers: map[catalog.ObjectID]*catalog.Consumer{testConsumer: d5},
		})
		h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
		d2 := testConsumerDef()
		d2.MaxDeliver, d2.MaxInflightPerTenant = 2, opt.Some[uint64](3)
		h.applyCatalog(2, ApplyChanges{
			Consumers: map[catalog.ObjectID]*catalog.Consumer{testConsumer: d2},
		})
		h.entry(-1, h.delPending("a", 3), h.inflight("a", 3, "", 1, 13, h.now+1e6, false))

		h.consumes = append(h.consumes, history.ConsumeRecord{
			Index: 0, At: 5, Worker: 0, Life: 0, Conn: 0,
			Kind: history.ConsumeSubscribed, Consumer: "c_test",
			Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.c_test", SubscribedMaxDeliver: 3, Invoked: 2},
		})
		d := h.delivered("a", 1, "", 1, 11)
		d.MaxDeliver = 3
		d = h.delivered("a", 2, "", 1, 12)
		d.MaxDeliver = 5
		d = h.delivered("a", 3, "", 1, 13)
		d.MaxDeliver = 2
		if vs := h.violations(); len(vs) > 0 {
			t.Fatalf("unexpected violations across alter transitions: %v", vs)
		}

		h.f = checkcore.Findings{}
		h.consumes[2].Delivery.MaxDeliver = 3
		expectOnly(t, h.violations(), "EV-4", "with the max_deliver 3, and the committed entry at LSN")

		h.f = checkcore.Findings{}
		h.consumes[2].Delivery.MaxDeliver = 0
		expectOnly(t, h.violations(), "EV-4", "outside [1, 1000]")
	})

	t.Run("queue rename and recreate tracks ids and policies separately", func(t *testing.T) {
		const (
			oldID = ids.ObjectID(101)
			newID = ids.ObjectID(202)
		)
		ops := []history.Op{
			makePolicyOp(0, 0, 1, history.OK),
			makePolicyOp(1, 10, 12, history.OK),
		}
		h := newConsumerHistory(t, ops...)
		qOld := &catalog.Queue{
			ID: oldID,
			DeliveryPolicy: catalog.DeliveryPolicy{
				AckWait:    ids.DurationMicros(1e6),
				MaxDeliver: 3,
				MaxDefer:   catalog.ConsumerMaxDeferDefault,
			},
			TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
		}
		qNew := &catalog.Queue{
			ID: newID,
			DeliveryPolicy: catalog.DeliveryPolicy{
				AckWait:    ids.DurationMicros(1e6),
				MaxDeliver: 9,
				MaxDefer:   catalog.ConsumerMaxDeferDefault,
			},
			TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
		}
		h.applyCatalog(0, ApplyChanges{
			StreamNames: map[string]catalog.ObjectID{"q_rn": oldID},
			Queues:      map[catalog.ObjectID]*catalog.Queue{oldID: qOld},
		})
		h.applyCatalog(1, ApplyChanges{
			StreamNames: map[string]catalog.ObjectID{"q_rn2": oldID, "q_rn": newID},
			Queues:      map[catalog.ObjectID]*catalog.Queue{newID: qNew},
		})
		h.consumes = append(h.consumes,
			history.ConsumeRecord{
				Index: 0, At: 20, Worker: 1, Life: 0, Conn: 0,
				Kind: history.ConsumeSubscribed, Consumer: "q_rn",
				Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.q_rn", SubscribedMaxDeliver: 9, Invoked: 15},
			},
			history.ConsumeRecord{
				Index: 1, At: 20, Worker: 2, Life: 0, Conn: 0,
				Kind: history.ConsumeSubscribed, Consumer: "public.q_rn2",
				Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.q_rn2", SubscribedMaxDeliver: 3, Invoked: 15},
			},
		)
		if vs := h.violations(); len(vs) > 0 {
			t.Fatalf("unexpected violations for renamed and recreated queues: %v", vs)
		}

		h.f = checkcore.Findings{}
		h.consumes[0].Subscribed.SubscribedMaxDeliver = 3
		expectOnly(t, h.violations(), "EV-4", "matches no reachable committed catalog policy")

		h.f = checkcore.Findings{}
		h.consumes[0].Subscribed.SubscribedMaxDeliver = 9
		h.consumes[1].Subscribed.SubscribedMaxDeliver = 9
		expectOnly(t, h.violations(), "EV-4", "matches no reachable committed catalog policy")
	})

	t.Run("delivery receipt resolves renamed queue by start LSN", func(t *testing.T) {
		const (
			oldID = ids.ObjectID(101)
			newID = ids.ObjectID(202)
		)
		ops := []history.Op{
			makePolicyOp(0, 0, 1, history.OK),
			makePolicyOp(1, 10, 12, history.OK),
		}
		h := newConsumerHistory(t, ops...)
		qOld := &catalog.Queue{
			ID: oldID,
			DeliveryPolicy: catalog.DeliveryPolicy{
				AckWait:    ids.DurationMicros(1e6),
				MaxDeliver: 3,
				MaxDefer:   catalog.ConsumerMaxDeferDefault,
			},
			TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
		}
		qNew := &catalog.Queue{
			ID: newID,
			DeliveryPolicy: catalog.DeliveryPolicy{
				AckWait:    ids.DurationMicros(1e6),
				MaxDeliver: 9,
				MaxDefer:   catalog.ConsumerMaxDeferDefault,
			},
			TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
		}
		h.applyCatalog(0, ApplyChanges{
			StreamNames: map[string]catalog.ObjectID{"q_rn": oldID},
			Queues:      map[catalog.ObjectID]*catalog.Queue{oldID: qOld},
		})
		evOld := consumerEventID(1)
		h.streamEvent("a", 1, "")
		ceOld := h.streams.byID[evOld]
		ceOld.Stream = logentry.StreamID(oldID)
		ceOld.LSN = h.lsn + 1
		h.streams.byID[evOld] = ceOld
		ev := testEvent(1, "")
		pkOld, err := consumerkey.ConsumerPendingKey(oldID, tenantOfTest("a"), consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev), evOld)
		if err != nil {
			t.Fatal(err)
		}
		ikOld, err := consumerkey.ConsumerInflightKey(oldID, tenantOfTest("a"), evOld)
		if err != nil {
			t.Fatal(err)
		}
		fOld := consumerkey.ConsumerInflight{Event: ev, State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(h.now + 1e6), AckWaitMicros: 1e6, Token: 41, DeliverCount: 1}
		h.entry(-1, logentry.TablePut{Key: pkOld, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev})})
		h.entry(-1, logentry.TableDelete{Key: pkOld}, logentry.TablePut{Key: ikOld, Value: consumerkey.EncodeConsumerInflight(fOld)})

		h.applyCatalog(1, ApplyChanges{
			StreamNames: map[string]catalog.ObjectID{"q_rn2": oldID, "q_rn": newID},
			Queues:      map[catalog.ObjectID]*catalog.Queue{newID: qNew},
		})
		evNew := consumerEventID(2)
		h.streamEvent("a", 2, "")
		ceNew := h.streams.byID[evNew]
		ceNew.Stream = logentry.StreamID(newID)
		ceNew.LSN = h.lsn + 1
		h.streams.byID[evNew] = ceNew
		ev2 := testEvent(2, "")
		pkNew, err := consumerkey.ConsumerPendingKey(newID, tenantOfTest("a"), consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev2), evNew)
		if err != nil {
			t.Fatal(err)
		}
		ikNew, err := consumerkey.ConsumerInflightKey(newID, tenantOfTest("a"), evNew)
		if err != nil {
			t.Fatal(err)
		}
		fNew := consumerkey.ConsumerInflight{Event: ev2, State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(h.now + 1e6), AckWaitMicros: 1e6, Token: 42, DeliverCount: 1}
		h.entry(-1, logentry.TablePut{Key: pkNew, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev2})})
		h.entry(-1, logentry.TableDelete{Key: pkNew}, logentry.TablePut{Key: ikNew, Value: consumerkey.EncodeConsumerInflight(fNew)})

		rOld, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptDelivery, ObjectID: oldID, EventID: evOld, Token: streamkey.NewReceiptToken(41), Tenant: tenantOfTest("a")})
		if err != nil {
			t.Fatal(err)
		}
		rNew, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptDelivery, ObjectID: newID, EventID: evNew, Token: streamkey.NewReceiptToken(42), Tenant: tenantOfTest("a")})
		if err != nil {
			t.Fatal(err)
		}
		h.consumes = append(h.consumes,
			history.ConsumeRecord{
				Index: 0, At: 5, Worker: 1, Life: 0, Conn: 0,
				Kind: history.ConsumeSubscribed, Consumer: "q_rn",
				Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.q_rn", SubscribedMaxDeliver: 3, Invoked: 2},
			},
			history.ConsumeRecord{
				Index: 1, At: 6, Worker: 1, Life: 0, Conn: 0,
				Kind: history.ConsumeDelivery, Consumer: "q_rn",
				Delivery: &history.DeliveryRecord{
					Receipt: rOld, EventID: checkcore.EventIDText(evOld), Seq: 1, Type: "t", Tenant: "a",
					DeliverCount: 1, AckWaitMicros: 1e6, MaxDeliver: 3, Tag: "e1.0",
				},
			},
			history.ConsumeRecord{
				Index: 2, At: 20, Worker: 2, Life: 0, Conn: 0,
				Kind: history.ConsumeSubscribed, Consumer: "q_rn",
				Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.q_rn", SubscribedMaxDeliver: 9, Invoked: 15},
			},
			history.ConsumeRecord{
				Index: 3, At: 21, Worker: 2, Life: 0, Conn: 0,
				Kind: history.ConsumeDelivery, Consumer: "q_rn",
				Delivery: &history.DeliveryRecord{
					Receipt: rNew, EventID: checkcore.EventIDText(evNew), Seq: 2, Type: "t", Tenant: "a",
					DeliverCount: 1, AckWaitMicros: 1e6, MaxDeliver: 9, Tag: "e2.0",
				},
			},
		)
		if vs := h.violations(); len(vs) > 0 {
			t.Fatalf("unexpected violations for pre- and post-rename deliveries: %v", vs)
		}
	})

	t.Run("rename only unbinds old target name", func(t *testing.T) {
		const qID = ids.ObjectID(101)
		ops := []history.Op{
			makePolicyOp(0, 0, 1, history.OK),
			makePolicyOp(1, 10, 12, history.OK),
		}
		h := newConsumerHistory(t, ops...)
		q := &catalog.Queue{
			ID: qID,
			DeliveryPolicy: catalog.DeliveryPolicy{
				AckWait:    ids.DurationMicros(1e6),
				MaxDeliver: 3,
				MaxDefer:   catalog.ConsumerMaxDeferDefault,
			},
			TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
		}
		h.applyCatalog(0, ApplyChanges{
			StreamNames: map[string]catalog.ObjectID{"q_rn": qID},
			Queues:      map[catalog.ObjectID]*catalog.Queue{qID: q},
		})
		h.applyCatalog(1, ApplyChanges{
			StreamNames: map[string]catalog.ObjectID{"q_rn2": qID},
		})
		ev := testEvent(1, "")
		evID := consumerEventID(1)
		h.streamEvent("a", 1, "")
		ce := h.streams.byID[evID]
		ce.Stream = logentry.StreamID(qID)
		ce.LSN = h.lsn + 1
		h.streams.byID[evID] = ce
		pk, err := consumerkey.ConsumerPendingKey(qID, tenantOfTest("a"), consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev), evID)
		if err != nil {
			t.Fatal(err)
		}
		ik, err := consumerkey.ConsumerInflightKey(qID, tenantOfTest("a"), evID)
		if err != nil {
			t.Fatal(err)
		}
		f := consumerkey.ConsumerInflight{Event: ev, State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(h.now + 1e6), AckWaitMicros: 1e6, Token: 51, DeliverCount: 1}
		h.entry(-1, logentry.TablePut{Key: pk, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev})})
		h.entry(-1, logentry.TableDelete{Key: pk}, logentry.TablePut{Key: ik, Value: consumerkey.EncodeConsumerInflight(f)})
		receipt, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptDelivery, ObjectID: qID, EventID: evID, Token: streamkey.NewReceiptToken(51), Tenant: tenantOfTest("a")})
		if err != nil {
			t.Fatal(err)
		}

		// SubscribeResult overlapping the rename still sees the pre-rename policy.
		h.consumes = []history.ConsumeRecord{{
			Index: 0, At: 11, Worker: 1, Life: 0, Conn: 0,
			Kind: history.ConsumeSubscribed, Consumer: "q_rn",
			Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.q_rn", SubscribedMaxDeliver: 3, Invoked: 9},
		}}
		if vs := h.violations(); len(vs) > 0 {
			t.Fatalf("unexpected violation for overlapping pre-rename subscribe: %v", vs)
		}

		// Post-rename SubscribeResult on the old name is rejected.
		h.f = checkcore.Findings{}
		h.consumes = []history.ConsumeRecord{{
			Index: 0, At: 20, Worker: 1, Life: 0, Conn: 0,
			Kind: history.ConsumeSubscribed, Consumer: "q_rn",
			Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.q_rn", SubscribedMaxDeliver: 3, Invoked: 15},
		}}
		expectOnly(t, h.violations(), "EV-4", "matches no reachable committed catalog policy")

		// Post-rename delivery of the old ID on the old name is rejected.
		h.f = checkcore.Findings{}
		h.consumes = []history.ConsumeRecord{
			{
				Index: 0, At: 11, Worker: 1, Life: 0, Conn: 0,
				Kind: history.ConsumeSubscribed, Consumer: "q_rn",
				Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.q_rn", SubscribedMaxDeliver: 3, Invoked: 9},
			},
			{
				Index: 1, At: 21, Worker: 1, Life: 0, Conn: 0,
				Kind: history.ConsumeDelivery, Consumer: "q_rn",
				Delivery: &history.DeliveryRecord{
					Receipt: receipt, EventID: checkcore.EventIDText(evID), Seq: 1, Type: "t", Tenant: "a",
					DeliverCount: 1, AckWaitMicros: 1e6, MaxDeliver: 3, Tag: "e1.0",
				},
			},
		}
		expectOnly(t, h.violations(), "EV-4", "does not name a delivery of that event of that tenant to that Consumer")
	})

	t.Run("rename then later recreate rejects old id and old policy across gap", func(t *testing.T) {
		const (
			oldID = ids.ObjectID(101)
			newID = ids.ObjectID(202)
		)
		ops := []history.Op{
			makePolicyOp(0, 0, 1, history.OK),
			makePolicyOp(1, 10, 12, history.OK),
			makePolicyOp(2, 30, 32, history.OK),
		}
		h := newConsumerHistory(t, ops...)
		qOld := &catalog.Queue{
			ID: oldID,
			DeliveryPolicy: catalog.DeliveryPolicy{
				AckWait:    ids.DurationMicros(1e6),
				MaxDeliver: 3,
				MaxDefer:   catalog.ConsumerMaxDeferDefault,
			},
			TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
		}
		qNew := &catalog.Queue{
			ID: newID,
			DeliveryPolicy: catalog.DeliveryPolicy{
				AckWait:    ids.DurationMicros(1e6),
				MaxDeliver: 9,
				MaxDefer:   catalog.ConsumerMaxDeferDefault,
			},
			TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
		}
		h.applyCatalog(0, ApplyChanges{
			StreamNames: map[string]catalog.ObjectID{"q_rn": oldID},
			Queues:      map[catalog.ObjectID]*catalog.Queue{oldID: qOld},
		})
		h.applyCatalog(1, ApplyChanges{
			StreamNames: map[string]catalog.ObjectID{"q_rn2": oldID},
		})
		// Delivery of oldID started during the unbound gap between rename and recreate.
		evGap := consumerEventID(1)
		h.streamEvent("a", 1, "")
		ceGap := h.streams.byID[evGap]
		ceGap.Stream = logentry.StreamID(oldID)
		ceGap.LSN = h.lsn + 1
		h.streams.byID[evGap] = ceGap
		ev := testEvent(1, "")
		pkGap, err := consumerkey.ConsumerPendingKey(oldID, tenantOfTest("a"), consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev), evGap)
		if err != nil {
			t.Fatal(err)
		}
		ikGap, err := consumerkey.ConsumerInflightKey(oldID, tenantOfTest("a"), evGap)
		if err != nil {
			t.Fatal(err)
		}
		fGap := consumerkey.ConsumerInflight{Event: ev, State: consumerkey.StateDelivering, DueAt: ids.EpochMicros(h.now + 1e6), AckWaitMicros: 1e6, Token: 61, DeliverCount: 1}
		h.entry(-1, logentry.TablePut{Key: pkGap, Value: consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev})})
		h.entry(-1, logentry.TableDelete{Key: pkGap}, logentry.TablePut{Key: ikGap, Value: consumerkey.EncodeConsumerInflight(fGap)})
		rGap, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptDelivery, ObjectID: oldID, EventID: evGap, Token: streamkey.NewReceiptToken(61), Tenant: tenantOfTest("a")})
		if err != nil {
			t.Fatal(err)
		}

		h.applyCatalog(2, ApplyChanges{
			StreamNames: map[string]catalog.ObjectID{"q_rn": newID},
			Queues:      map[catalog.ObjectID]*catalog.Queue{newID: qNew},
		})

		// Gap subscribe on the old name is rejected even after later recreate.
		h.consumes = []history.ConsumeRecord{{
			Index: 0, At: 20, Worker: 1, Life: 0, Conn: 0,
			Kind: history.ConsumeSubscribed, Consumer: "q_rn",
			Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.q_rn", SubscribedMaxDeliver: 3, Invoked: 15},
		}}
		expectOnly(t, h.violations(), "EV-4", "matches no reachable committed catalog policy")

		// Gap delivery of oldID on the old name is rejected.
		h.f = checkcore.Findings{}
		h.consumes = []history.ConsumeRecord{
			{
				Index: 0, At: 11, Worker: 1, Life: 0, Conn: 0,
				Kind: history.ConsumeSubscribed, Consumer: "q_rn",
				Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.q_rn", SubscribedMaxDeliver: 3, Invoked: 9},
			},
			{
				Index: 1, At: 21, Worker: 1, Life: 0, Conn: 0,
				Kind: history.ConsumeDelivery, Consumer: "q_rn",
				Delivery: &history.DeliveryRecord{
					Receipt: rGap, EventID: checkcore.EventIDText(evGap), Seq: 1, Type: "t", Tenant: "a",
					DeliverCount: 1, AckWaitMicros: 1e6, MaxDeliver: 3, Tag: "e1.0",
				},
			},
		}
		expectOnly(t, h.violations(), "EV-4", "does not name a delivery of that event of that tenant to that Consumer")

		// Subscribe overlapping recreate accepts only the new policy, not the old one.
		h.f = checkcore.Findings{}
		h.consumes = []history.ConsumeRecord{{
			Index: 0, At: 31, Worker: 2, Life: 0, Conn: 0,
			Kind: history.ConsumeSubscribed, Consumer: "q_rn",
			Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.q_rn", SubscribedMaxDeliver: 9, Invoked: 29},
		}}
		if vs := h.violations(); len(vs) > 0 {
			t.Fatalf("unexpected violation for recreate-overlapping subscribe: %v", vs)
		}
		h.f = checkcore.Findings{}
		h.consumes[0].Subscribed.SubscribedMaxDeliver = 3
		expectOnly(t, h.violations(), "EV-4", "matches no reachable committed catalog policy")
	})

	t.Run("rename away and rename back keeps gap unbound and restores binding", func(t *testing.T) {
		const qID = ids.ObjectID(101)
		ops := []history.Op{
			makePolicyOp(0, 0, 1, history.OK),
			makePolicyOp(1, 10, 12, history.OK),
			makePolicyOp(2, 30, 32, history.OK),
		}
		h := newConsumerHistory(t, ops...)
		q := &catalog.Queue{
			ID: qID,
			DeliveryPolicy: catalog.DeliveryPolicy{
				AckWait:    ids.DurationMicros(1e6),
				MaxDeliver: 3,
				MaxDefer:   catalog.ConsumerMaxDeferDefault,
			},
			TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
		}
		h.applyCatalog(0, ApplyChanges{
			StreamNames: map[string]catalog.ObjectID{"q_rn": qID},
			Queues:      map[catalog.ObjectID]*catalog.Queue{qID: q},
		})
		h.applyCatalog(1, ApplyChanges{
			StreamNames: map[string]catalog.ObjectID{"q_rn2": qID},
		})
		h.applyCatalog(2, ApplyChanges{
			StreamNames: map[string]catalog.ObjectID{"q_rn": qID},
		})

		// Gap subscribe on q_rn is rejected.
		h.consumes = []history.ConsumeRecord{{
			Index: 0, At: 20, Worker: 1, Life: 0, Conn: 0,
			Kind: history.ConsumeSubscribed, Consumer: "q_rn",
			Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.q_rn", SubscribedMaxDeliver: 3, Invoked: 15},
		}}
		expectOnly(t, h.violations(), "EV-4", "matches no reachable committed catalog policy")

		// After rename back, q_rn accepts max_deliver=3 and q_rn2 is unbound.
		h.f = checkcore.Findings{}
		h.consumes = []history.ConsumeRecord{{
			Index: 0, At: 40, Worker: 1, Life: 0, Conn: 0,
			Kind: history.ConsumeSubscribed, Consumer: "q_rn",
			Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.q_rn", SubscribedMaxDeliver: 3, Invoked: 35},
		}}
		if vs := h.violations(); len(vs) > 0 {
			t.Fatalf("unexpected violation after rename back: %v", vs)
		}
		h.f = checkcore.Findings{}
		h.consumes = []history.ConsumeRecord{{
			Index: 0, At: 40, Worker: 1, Life: 0, Conn: 0,
			Kind: history.ConsumeSubscribed, Consumer: "q_rn2",
			Subscribed: &history.SubscribeRecord{SubscribedTarget: "public.q_rn2", SubscribedMaxDeliver: 3, Invoked: 35},
		}}
		expectOnly(t, h.violations(), "EV-4", "matches no reachable committed catalog policy")
	})
}

func TestCheckGiveBackUsesHistoryTenantLayout(t *testing.T) {
	for _, tc := range []struct {
		name      string
		layout    sqlmodel.TenantLayout
		wrong     sqlmodel.TenantLayout
		tenantRef string
	}{
		{"default", sqlmodel.DefaultTenantLayout(), sqlmodel.AuthTenantLayout(), "tenant-4"},
		{"auth", sqlmodel.AuthTenantLayout(), sqlmodel.DefaultTenantLayout(), "tenant-4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fences := newFakeFenceView()
			fences.setting[tc.tenantRef] = true
			cc := NewChecker()
			cc.names[1] = "c_test"
			var f checkcore.Findings
			env := Env{
				History:  &checkcore.HistoryIndex{TenantLayout: tc.layout},
				Streams:  newFakeStreamView(),
				Fences:   fences,
				Findings: &f,
			}
			g := cgroup{consumer: 1, tenant: keyspace.ForTenant(tc.layout.Base(), tc.tenantRef)}
			ev := cevent{consumer: 1, id: consumerEventID(1)}
			cc.checkGiveBack(env, 1, g, ev, consumerkey.ConsumerInflight{DeliverCount: 2}, consumerkey.ConsumerPending{DeliverCount: 1})
			if vs := f.Violations(); len(vs) != 0 {
				t.Fatalf("checkGiveBack with matching %s layout reported %v, want none", tc.name, vs)
			}

			var wrongF checkcore.Findings
			env.History = &checkcore.HistoryIndex{TenantLayout: tc.wrong}
			env.Findings = &wrongF
			cc.checkGiveBack(env, 1, g, ev, consumerkey.ConsumerInflight{DeliverCount: 2}, consumerkey.ConsumerPending{DeliverCount: 1})
			expectOnly(t, wrongF.Violations(), "EV-2", "no new fence of its tenant")
		})
	}
}

func TestWallClockMovedSkipsOnlyDeadlineTimeComparison(t *testing.T) {
	t.Run("without wall clock move reports EV-4 before DueAt", func(t *testing.T) {
		h := newConsumerHistory(t)
		h.entry(-1, h.pending("a", 1, ""))
		h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
		h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now, true))
		expectOnly(t, h.violations(), "EV-4", "before its deadline")
	})

	t.Run("with wall clock move skips only DueAt comparison", func(t *testing.T) {
		h := newConsumerHistory(t)
		h.wallClockMovedFromLife = opt.Some(0)
		h.entry(-1, h.pending("a", 1, ""))
		h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
		h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now, true))
		if vs := h.violations(); len(vs) != 0 {
			t.Fatalf("with WallClockMovedFromLife=Some(0), violations = %v, want none", vs)
		}

		// Other EV-4 checks (such as settling after SEEK) stay active.
		h2 := newConsumerHistory(t, dlqOp(0, "a", "SEEK CONSUMER c_test TO LATEST", 0))
		h2.wallClockMovedFromLife = opt.Some(0)
		h2.settled(h2.receiptOf("a", 1, 11), history.SettleAck)
		h2.entry(-1, h2.pending("a", 1, ""))
		h2.entry(-1, h2.delPending("a", 1), h2.inflight("a", 1, "", 1, 11, h2.now+1e6, false))
		h2.entry(0, h2.stats("a", 1))
		h2.entry(-1, h2.delInflight("a", 1))
		expectOnly(t, h2.violations(), "EV-4", "before the SEEK of its tenant at LSN 3 made its receipt invalid")
	})
}

func TestWallClockMovedStillReportsWaitingEventLoss(t *testing.T) {
	for _, fromLife := range []opt.Val[int]{opt.None[int](), opt.Some(0)} {
		h := newConsumerHistory(t)
		h.wallClockMovedFromLife = fromLife
		h.termed(1, 524250)
		h.cc.defs[testConsumer].DeadLetterMaxSize = opt.Some[uint64](1)
		h.entry(-1, h.pending("a", 2, ""))
		h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+3600e6, true))
		before := len(h.violations())
		h.entry(-1, h.delInflight("a", 2))
		vs := h.violations()[before:]
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "EV-2" && strings.Contains(v.Message, "deletes the event")
		}) {
			t.Fatalf("fromLife=%v: loss of a waiting event did not report EV-2, got %v", fromLife, vs)
		}
	}
}

func TestWallClockMovedFromLifeAppliesOnlyFromMovedLifeOnward(t *testing.T) {
	lifeOp := func(id, life int) history.Op {
		return history.Op{ID: id, Outcome: history.OK, Request: &history.Request{Life: life, Body: history.ExecuteTxRequest{}}}
	}
	h := newConsumerHistory(t, lifeOp(0, 0), lifeOp(1, 1), lifeOp(2, 2))
	h.wallClockMovedFromLife = opt.Some(1)

	// Life 0 op (strictly before moved life 1): premature expiry reports EV-4.
	h.entry(0, h.pending("a", 1, ""))
	h.entry(0, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
	before := len(h.violations())
	h.entry(0, h.inflight("a", 1, "", 1, 11, h.now, true))
	expectOnly(t, h.violations()[before:], "EV-4", "before its deadline")

	// Autonomous entry in life 0 (before any life 1 op): still reports EV-4.
	h.entry(-1, h.pending("a", 2, ""))
	h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 1, 12, h.now+1e6, false))
	before = len(h.violations())
	h.entry(-1, h.inflight("a", 2, "", 1, 12, h.now, true))
	expectOnly(t, h.violations()[before:], "EV-4", "before its deadline")

	// Life 1 (at moved life): delivering DueAt comparison is relaxed.
	h.entry(1, h.pending("a", 3, ""))
	h.entry(1, h.delPending("a", 3), h.inflight("a", 3, "", 1, 13, h.now+1e6, false))
	before = len(h.violations())
	h.entry(1, h.inflight("a", 3, "", 1, 13, h.now, true))
	if vs := h.violations()[before:]; len(vs) != 0 {
		t.Fatalf("life 1 (at WallClockMovedFromLife=1): violations = %v, want none", vs)
	}

	// Life 2 (after moved life): delivering DueAt comparison stays relaxed,
	// while deleting a waiting event before DueAt still reports EV-2.
	h.entry(2, h.pending("a", 4, ""))
	h.entry(2, h.delPending("a", 4), h.inflight("a", 4, "", 1, 14, h.now+1e6, false))
	before = len(h.violations())
	h.entry(2, h.inflight("a", 4, "", 1, 14, h.now, true))
	if vs := h.violations()[before:]; len(vs) != 0 {
		t.Fatalf("life 2 (after WallClockMovedFromLife=1): violations = %v, want none", vs)
	}

	h.termed(10, 524250)
	h.cc.defs[testConsumer].DeadLetterMaxSize = opt.Some[uint64](1)
	h.entry(2, h.pending("a", 5, ""))
	h.entry(2, h.delPending("a", 5), h.inflight("a", 5, "", 1, 15, h.now+3600e6, true))
	before = len(h.violations())
	h.entry(2, h.delInflight("a", 5))
	if vs := h.violations()[before:]; !slices.ContainsFunc(vs, func(v history.Violation) bool {
		return v.Invariant == "EV-2" && strings.Contains(v.Message, "deletes the event")
	}) {
		t.Fatalf("life 2: loss of a waiting event did not report EV-2, got %v", vs)
	}
}

func TestWallClockMovedKeepsAckEV3AndExpiryBoundaries(t *testing.T) {
	t.Run("moved life with succeeded ACK and kept waiting reports EV-3", func(t *testing.T) {
		h := newConsumerHistory(t)
		h.wallClockMovedFromLife = opt.Some(0)
		h.settled(h.receiptOf("a", 1, 11), history.SettleAck)
		h.entry(-1, h.pending("a", 1, ""))
		h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
		h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now, true))
		expectOnly(t, h.violations(), "EV-3", "keeps the event waiting for a redelivery")
	})

	t.Run("moved life with unknown lone ACK and kept waiting prefers expiry", func(t *testing.T) {
		h := newConsumerHistory(t)
		h.wallClockMovedFromLife = opt.Some(0)
		h.consumes = append(h.consumes, history.ConsumeRecord{Kind: history.ConsumeSettle, Consumer: "c_test", Settle: &history.SettleRecord{
			Actions: []history.Settlement{{Receipt: h.receiptOf("a", 1, 11), Action: history.SettleAck}}, Outcome: history.Unknown,
		}})
		h.entry(-1, h.pending("a", 1, ""))
		h.entry(-1, h.delPending("a", 1), h.inflight("a", 1, "", 1, 11, h.now+1e6, false))
		h.entry(-1, h.inflight("a", 1, "", 1, 11, h.now, true))
		if vs := h.violations(); len(vs) != 0 {
			t.Fatalf("moved life with unknown lone ACK before DueAt: violations = %v, want none", vs)
		}
	})

	t.Run("moved life with full DLQ allows maxed expiry eviction and rejects non-maxed delete", func(t *testing.T) {
		h := newConsumerHistory(t)
		h.wallClockMovedFromLife = opt.Some(0)
		h.termed(1, 524250)
		h.cc.defs[testConsumer].DeadLetterMaxSize = opt.Some[uint64](524250)
		h.entry(-1, h.pending("a", 2, ""))
		h.entry(-1, h.delPending("a", 2), h.inflight("a", 2, "", 3, 12, h.now+1e6, false))
		before := len(h.violations())
		h.entry(-1, h.delInflight("a", 2))
		if vs := h.violations()[before:]; len(vs) != 0 {
			t.Fatalf("maxed expiry into full DLQ under moved wall clock: violations = %v, want none", vs)
		}

		h.entry(-1, h.pending("a", 3, ""))
		h.entry(-1, h.delPending("a", 3), h.inflight("a", 3, "", 1, 13, h.now+1e6, false))
		before = len(h.violations())
		h.entry(-1, h.delInflight("a", 3))
		expectOnly(t, h.violations()[before:], "EV-2", "with no ACK and no move to the DLQ")
	})
}

func TestAddSeeksChecksSavedFloorKind(t *testing.T) {
	run := func(targetOffset time.Duration, floor consumerkey.ConsumerSeekFloor, wantViolation bool) {
		t.Helper()
		h := newConsumerHistory(t)
		leader := time.UnixMicro(h.now).UTC()
		target := leader.Add(targetOffset)
		key, err := consumerkey.ConsumerTenantStatsKey(testConsumer, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		g := cgroup{consumer: testConsumer, tenant: keyspace.NoTenant()}
		s := &cshard{kv: map[string]*cval{
			string(key): {stats: consumerkey.ConsumerTenantStats{
				SeekFloor:   floor,
				SeekFloorAt: ids.EpochMicrosOf(target),
			}},
		}}
		env := Env{
			History:  &checkcore.HistoryIndex{LeaderTime: map[logentry.LSN]time.Time{1: leader}},
			Streams:  h.streams,
			Findings: checkcore.NewFindings(nil, nil),
		}
		stmts := entryDLQStmts{
			seeks: []dlqStmt{{group: g, seek: &syntax.SeekConsumer{To: syntax.SeekTimestamp}}},
		}
		h.cc.addSeeks(env, 1, 0, s, stmts, nil, func(cgroup, [16]byte) bool { return false })
		vs := env.Findings.Violations()
		if wantViolation {
			if len(vs) == 0 || !strings.Contains(vs[0].Message, "saved SeekFloor") {
				t.Fatalf("offset=%v floor=%d: violations = %v, want saved SeekFloor violation", targetOffset, floor, vs)
			}
			return
		}
		for _, v := range vs {
			if strings.Contains(v.Message, "saved SeekFloor") {
				t.Fatalf("offset=%v floor=%d: unexpected saved SeekFloor violation: %v", targetOffset, floor, v)
			}
		}
	}

	run(-time.Second, consumerkey.SeekFloorTimePast, false)
	run(0, consumerkey.SeekFloorTimePast, false)
	run(time.Second, consumerkey.SeekFloorTime, false)
	run(-time.Second, consumerkey.SeekFloorTime, true)
	run(0, consumerkey.SeekFloorTime, true)
	run(time.Second, consumerkey.SeekFloorTimePast, true)

	t.Run("future target allowed only in backward clock life", func(t *testing.T) {
		mk := func(clockBack bool, floor consumerkey.ConsumerSeekFloor) []history.Violation {
			h := newConsumerHistory(t)
			leader := time.UnixMicro(h.now).UTC()
			target := leader.Add(time.Second)
			key, err := consumerkey.ConsumerTenantStatsKey(testConsumer, keyspace.NoTenant())
			if err != nil {
				t.Fatal(err)
			}
			g := cgroup{consumer: testConsumer, tenant: keyspace.NoTenant()}
			s := &cshard{kv: map[string]*cval{
				string(key): {stats: consumerkey.ConsumerTenantStats{
					SeekFloor:   floor,
					SeekFloorAt: ids.EpochMicrosOf(target),
				}},
			}}
			env := Env{
				History: &checkcore.HistoryIndex{
					LeaderTime:         map[logentry.LSN]time.Time{1: leader},
					WallClockBackLives: map[int]bool{0: clockBack},
				},
				Streams:  h.streams,
				Findings: checkcore.NewFindings(nil, nil),
			}
			stmts := entryDLQStmts{
				seeks: []dlqStmt{{group: g, seek: &syntax.SeekConsumer{To: syntax.SeekTimestamp}}},
			}
			h.cc.addSeeks(env, 1, 0, s, stmts, nil, func(cgroup, [16]byte) bool { return false })
			return env.Findings.Violations()
		}
		if vs := mk(false, consumerkey.SeekFloorTime); len(vs) != 1 || !strings.Contains(vs[0].Message, "after its leader time") {
			t.Fatalf("clockBack=false future target: violations = %v, want after its leader time", vs)
		}
		if vs := mk(true, consumerkey.SeekFloorTime); len(vs) != 0 {
			t.Fatalf("clockBack=true future target: violations = %v, want none", vs)
		}
		if vs := mk(true, consumerkey.SeekFloorTimePast); len(vs) != 1 || !strings.Contains(vs[0].Message, "saved SeekFloor") {
			t.Fatalf("clockBack=true mismatched floor: violations = %v, want saved SeekFloor", vs)
		}
	})
}

// A SNAPSHOT_EXPIRED of a step of the probes of the limits is a violation
// only when no snapshot can have expired during the step.
func TestTheChecksOfTheConsumersAllowAProbeWhoseSnapshotCanExpire(t *testing.T) {
	const life, sent = 0, 3
	for _, tc := range []struct {
		name    string
		invoked opt.Val[int]
		can     bool
		want    bool
	}{
		{"can expire", opt.Some(sent), true, false},
		{"cannot expire", opt.Some(sent), false, true},
		{"no window", opt.None[int](), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newConsumerHistory(t)
			p := workload.StepProbeRecord(workload.ProbeQueueReclaimAck, sent, history.EndRequestEvent{Outcome: history.Fail, Reason: opt.Some(reasons.SnapshotExpired.Reason())})
			p.Invoked = tc.invoked
			h.consumes = append(h.consumes, history.ConsumeRecord{Life: life, At: sent + 2, Kind: history.ConsumeProbe, Probe: p})
			env := h.env()
			env.CanSnapshotExpire = func(gotLife, gotSent, recorded int) bool {
				if gotLife != life || gotSent != sent || recorded != sent+2 {
					t.Errorf("the window is (%d, %d, %d), want (%d, %d, %d)", gotLife, gotSent, recorded, life, sent, sent+2)
				}
				return tc.can
			}
			h.cc.checkProbes(env)
			vs := h.f.Violations()
			if !tc.want {
				if len(vs) != 0 {
					t.Errorf("got %v, want none", vs)
				}
				return
			}
			expectOnly(t, vs, "EV-9", "SNAPSHOT_EXPIRED")
		})
	}
}
