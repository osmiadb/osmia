package harness

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The workers of the Consumers of a run on a server. Each attaches to one
// Consumer of consumerWorkerOf with a stream of Consume, through gRPC, while
// the workers of the load run, and settles each delivery that it gets, by
// the type of its event (consumerload.go):
//
//   - it processes an event of cw.job or cw.paid.card: in one transaction,
//     a batch or a Transaction, it inserts the row of the effect into the
//     table of the effects, emits an event to the Stream ev_out, and ACKs
//     the delivery, with an ACK statement or a structured Settlement. Some
//     of these Transactions end with RollbackTx, so the delivery stays in
//     process. It ACKs other deliveries in a batch of their own, at once or
//     after other deliveries, sometimes after an Extend, DEFERs some, NAKs
//     some, and keeps some without settling them, so that their ack_wait
//     passes,
//   - it NAKs an event of cw.nak, until the event moves to the DLQ, and
//     TERMs an event of cw.term or cw.big, in a batch with other writes or
//     in a batch of its own,
//   - it processes an event that a REDRIVE moved back from a DLQ, as an
//     event of cw.job, whatever its type: the cause of its failure was
//     fixed before the REDRIVE.
//
// A worker counts its ACKs of each event for each SEEK of the tenant of the
// event, by the epoch that the receipt names: after the SEEK, the worker
// processes the event again.
//
// In one run on a server in redriveProbeOneIn, one worker of c_fan
// (consumerProbeWorker), in the first life, REDRIVEs the DLQ of a tenant
// whose events it TERMed, once the DLQ holds at least redriveProbeEvents
// events: first in a batch whose writes before the
// REDRIVE are just under the limit of the writes of a transaction, which the
// REDRIVE passes, so that the batch fails with TX_TOO_LARGE, and then with
// REDRIVEs of redriveProbeLimit events each until one moves no event, as an
// operator drains a DLQ. The batch near the limit deletes the rows of its
// writes after the REDRIVE, so that it commits nothing large when the
// REDRIVE moves no event.
//
// A worker ends its stream of Consume now and then while it keeps
// deliveries that it did not settle, and opens another. It keeps its first
// delivery to its end, and settles a kept delivery whose ack_wait passed on
// its clock. After the workers of the load end, it waits until no delivery
// comes for consumerQuiet. In a life with jumps of the clock of the server,
// a worker that kept a delivery then moves that clock forward by
// consumerJump, past the ack_wait of each delivery in process, and settles
// each delivery that it kept at once, before the server ends the expired
// deliveries: these are the probes of a stale receipt. It sends
// a Query, whose snapshot makes the server end the expired deliveries when
// the server knows their deadlines, and waits for a redelivery, up to
// consumerJumpWait, by which the next pass of the server over the times of
// its Consumers ends them. In another life, it settles each delivery that it
// kept at its end.
//
// The worker records each delivery, each settlement and Extend that it
// sends on its own, and each end of a stream in
// the record of the Consumers of the run (ConsumeRecord), at its place in
// the history. Its batches and Transactions go to the history as the other
// requests do.

// consumerWorkerOf are the Consumers of the workers of the Consumers: one
// worker takes c_work, and two share c_fan.
var consumerWorkerOf = []string{cwWorkName, cwFanName, cwFanName}

// The kinds of the records of the Consumers.
const (
	ConsumeDelivery   = "delivery"
	ConsumeSettle     = "settle"
	ConsumeDisconnect = "disconnect"
)

// ConsumeRecord is one record of the Consumers: a delivery that a worker of
// the Consumers got, a settlement or an Extend that it sent in a request of
// its own (a lone settlement), or an end of a stream of Consume that it
// made.
type ConsumeRecord struct {
	// Index is the place of the record in the record of the Consumers, and
	// At the number of the events of the history when the worker recorded
	// it: the record is after event At-1 and before event At.
	Index int `json:"index"`
	At    int `json:"at"`
	// Worker is the worker of the history of the worker of the Consumers,
	// Life its life, Consumer its Consumer, and Conn the number of its
	// stream of Consume.
	Worker   int    `json:"worker"`
	Life     int    `json:"life"`
	Kind     string `json:"kind"`
	Consumer string `json:"consumer"`
	Conn     int    `json:"conn"`
	// Delivery is the delivery of a record of a delivery.
	Delivery *DeliveryRecord `json:"delivery,omitempty"`
	// Settle is the lone settlement of its record.
	Settle *SettleRecord `json:"settle,omitempty"`
	// Unsettled is the number of the deliveries of the stream that the
	// worker had not settled when it ended the stream.
	Unsettled int `json:"unsettled,omitempty"`
}

// DeliveryRecord is a delivery of an event, as the server sent it. Tenant is
// "" for an event of no tenant.
type DeliveryRecord struct {
	Receipt       string `json:"receipt"`
	EventID       string `json:"event_id"`
	Seq           uint64 `json:"seq"`
	Type          string `json:"type"`
	Tenant        string `json:"tenant,omitempty"`
	OrderingKey   string `json:"ordering_key,omitempty"`
	DeliverCount  uint64 `json:"deliver_count"`
	RedriveCount  uint64 `json:"redrive_count,omitempty"`
	AckWaitMicros int64  `json:"ack_wait_micros"`
	// Tag is the tag at the start of the payload of the event.
	Tag string `json:"tag"`
}

// SettleRecord is a lone settlement that a worker sent: its action, where
// it started in the history, and its answer. Reasons holds the reason of the
// failure of the receipt of the action, RECEIPT_INVALID, of a request that
// ran, or "" for an action that succeeded.
type SettleRecord struct {
	Invoked int          `json:"invoked"`
	Actions []Settlement `json:"actions"`
	Outcome Outcome      `json:"outcome"`
	Reasons []string     `json:"reasons,omitempty"`
	Reason  string       `json:"reason,omitempty"`
	Error   string       `json:"error,omitempty"`
}

// consume records rc in the record of the Consumers, at its place in the
// history, and returns its index.
func (r *recorder) consume(rc ConsumeRecord) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	rc.Index, rc.At = len(r.consumes), len(r.events)
	r.consumes = append(r.consumes, rc)
	return rc.Index
}

// position returns the number of the events of the history so far.
func (r *recorder) position() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.events)
}

// consumeHistory returns the records of the Consumers so far.
func (r *recorder) consumeHistory() []ConsumeRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.consumes)
}

// The pace of the workers of the Consumers. consumerWindow is the number of
// the credits that a stream of Consume has at its start, and the worker
// adds one after each delivery. consumerPoll is the wait between two looks
// for a delivery, and consumerQuiet the time without a delivery after which
// a worker ends once the workers of the load ended. consumerMaxDeliveries is
// the most deliveries that a worker takes, and consumerReopens the most
// streams that it opens again, so that a worker ends with a server that
// delivers without end.
const (
	consumerWindow = 4
	consumerPoll   = time.Millisecond
	consumerQuiet  = 25 * time.Millisecond
	// consumerJump is the move of the clock of the server forward after the
	// workers of the load, which passes each ack_wait of the Consumers,
	// consumerJumpQuiet the time without a delivery after a redelivery after
	// which a worker ends after it, and consumerJumpWait the longest time for
	// which it waits after it.
	consumerJump          = 3 * time.Second
	consumerJumpQuiet     = 100 * time.Millisecond
	consumerJumpWait      = 1200 * time.Millisecond
	consumerMaxDeliveries = 400
	consumerReopens       = 20
	// consumerMarkers is the marker of the first batch of the workers of
	// the Consumers. Worker k takes the markers from consumerMarkers + k
	// times consumerMarkerSpan. No batch of the load has a marker as high.
	consumerMarkers    = 1 << 37
	consumerMarkerSpan = 1 << 24
)

// consumeConn is a stream of Consume, and the deliveries that its reader got
// and the worker did not take yet.
type consumeConn struct {
	n      int
	stream osmiav1connect.DatabaseServiceConsumeClientStream
	cancel context.CancelFunc
	reader *testworkers.Calls
	mu     sync.Mutex
	got    []*osmiav1.DeliveredMessage
	ended  bool
}

// openConsume opens the stream number n of a worker of the Consumer consumer
// through db, with consumerWindow credits, and starts its reader. The stream
// ends at once when the server does not answer.
func openConsume(ctx context.Context, db osmiav1connect.DatabaseServiceClient, consumer string, n int) (*consumeConn, error) {
	ctx, cancel := context.WithCancel(ctx)
	stream, err := db.Consume(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	c := &consumeConn{n: n, stream: stream, cancel: cancel}
	init := &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: consumer}}}
	if err := stream.Send(init); err == nil {
		c.credit(consumerWindow)
	}
	c.reader = testworkers.Start(1, func(int) error {
		for {
			res, err := stream.Receive()
			c.mu.Lock()
			if err != nil {
				c.ended = true
				c.mu.Unlock()
				return nil
			}
			c.got = append(c.got, res.GetMessage())
			c.mu.Unlock()
		}
	})
	return c, nil
}

// credit adds n credits to the stream. A stream that ended takes none, and
// its reader sees the end.
func (c *consumeConn) credit(n uint32) {
	_ = c.stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: n}}})
}

// take returns the next delivery that the reader got, if any, and whether
// the stream ended.
func (c *consumeConn) take() (msg *osmiav1.DeliveredMessage, ok, ended bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.got) > 0 {
		msg, c.got = c.got[0], c.got[1:]
		return msg, true, false
	}
	return nil, false, c.ended
}

// close ends the stream from the client, waits for its reader, and returns
// the deliveries that the reader got and the worker did not take.
func (c *consumeConn) close() ([]*osmiav1.DeliveredMessage, error) {
	c.cancel()
	_ = c.stream.Close()
	err := c.reader.Wait()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.got, err
}

// keptDelivery is a delivery that a worker of the Consumers keeps to settle
// it later: deadline is when its ack_wait passes on the clock of the worker,
// and late says that the worker settles it only at its end.
type keptDelivery struct {
	msg      *osmiav1.DeliveredMessage
	conn     int
	deadline time.Time
	late     bool
}

// consumerWorker is a worker of a Consumer of the load.
type consumerWorker struct {
	w, k     int
	consumer string
	rng      *rand.Rand
	life     int
	rec      *recorder
	client   *serverClient
	conn     *consumeConn
	conns    int
	markers  int64
	kept     []keptDelivery
	// acked holds the number of the times that the worker processed each
	// event with an ACK, for each SEEK of its tenant (ackKey), so that a
	// worker that gets an event again after its ACK processes it once more,
	// and not without end.
	acked map[string]int
	taken int
	// termed holds the number of the TERMs of the worker that succeeded, by
	// the tenant of the event, probe says that the worker sends the probe of
	// the REDRIVE, probeLooks is the number of its reads of the DLQ of
	// c_fan, and probed says that the worker sent it.
	termed     map[string]int
	probe      bool
	probeLooks int
	probed     bool
}

// runLoadWorkers runs the workers of the load and the workers of the
// Consumers against the server at addr, in the life life, and waits for
// them. A worker of the Consumers ends after the workers of the load end.
// The workers of the load are workers 0 to len(workers)-1 of the history,
// and the workers of the Consumers come after the driver.
//
// forward, when it is not nil, moves the clock of the server forward by
// consumerJump, once whatever the number of its calls.
func runLoadWorkers(ctx context.Context, addr string, life int, workers []txWorker, seed Seed, rec *recorder, forward func()) error {
	errs := make([]error, len(workers)+len(consumerWorkerOf))
	begin := make(chan struct{})
	var left atomic.Int64
	left.Store(int64(len(workers)))
	var stop atomic.Bool
	calls := testworkers.Start(len(errs), func(i int) error {
		<-begin
		if i < len(workers) {
			errs[i] = sendAll(ctx, addr, workers[i].entry, life, i, workers[i].ops, rec)
			if left.Add(-1) == 0 {
				stop.Store(true)
			}
			return nil
		}
		k := i - len(workers)
		errs[i] = runConsumerWorker(ctx, addr, life, len(workers)+1+k, k, seed, rec, &stop, forward)
		return nil
	})
	close(begin)
	return errors.Join(append(errs, calls.Wait())...)
}

// runConsumerWorker runs worker k of the Consumers, the worker w of the
// history, until stop is set and no delivery came for consumerQuiet.
func runConsumerWorker(ctx context.Context, addr string, life, w, k int, seed Seed, rec *recorder, stop *atomic.Bool, forward func()) error {
	client, err := newServerClient(addr, EntryGRPC)
	if err != nil {
		return err
	}
	defer client.close()
	cw := &consumerWorker{
		w: w, k: k, consumer: consumerWorkerOf[k], rng: seed.Rand(streamConsumerWorkers + uint64(k)), life: life, rec: rec, client: client,
		markers: consumerMarkers + int64(k)*consumerMarkerSpan, acked: map[string]int{}, termed: map[string]int{},
		probe: k == consumerProbeWorker && life == 0 && seed.Rand(streamRedriveProbe).IntN(redriveProbeOneIn) == 0,
	}
	if err := cw.open(ctx); err != nil {
		return err
	}
	var quiet time.Duration
	reopens := 0
	// jumped is when the worker moved the clock forward, and redelivered
	// says that a delivery came again after it.
	var jumped time.Time
	redelivered := false
	for cw.taken < consumerMaxDeliveries {
		msg, ok, ended := cw.conn.take()
		if ok {
			quiet = 0
			redelivered = redelivered || !jumped.IsZero() && msg.GetDeliverCount() > 1
			if err := cw.handle(ctx, msg); err != nil {
				return errors.Join(err, cw.closeConn())
			}
			if err := cw.probeRedrive(ctx); err != nil {
				return errors.Join(err, cw.closeConn())
			}
			cw.conn.credit(1)
			if len(cw.kept) > 0 && cw.rng.IntN(30) == 0 {
				if err := cw.reopen(ctx); err != nil {
					return err
				}
			}
			continue
		}
		if ended {
			// The server ended the stream: it stops, or a kill ended it.
			if stop.Load() || reopens == consumerReopens {
				break
			}
			reopens++
			if err := cw.reopen(ctx); err != nil {
				return err
			}
			continue
		}
		if err := cw.settleDue(ctx); err != nil {
			return errors.Join(err, cw.closeConn())
		}
		now := clock.Real{}.Now()
		switch {
		case !stop.Load():
		case !jumped.IsZero():
			if redelivered && quiet >= consumerJumpQuiet || now.Sub(jumped) >= consumerJumpWait {
				return cw.end(ctx)
			}
		case quiet >= consumerQuiet:
			if forward == nil || len(cw.kept) == 0 {
				return cw.end(ctx)
			}
			forward()
			if err := cw.settleKept(ctx); err != nil {
				return errors.Join(err, cw.closeConn())
			}
			if err := cw.wake(ctx); err != nil {
				return errors.Join(err, cw.closeConn())
			}
			jumped, quiet = clock.Real{}.Now(), 0
			continue
		}
		quiet += consumerPoll
		<-clock.NewTimer(clock.Real{}, consumerPoll).C()
	}
	return cw.end(ctx)
}

// end ends the stream of Consume of the worker, and settles each delivery
// that it kept.
func (cw *consumerWorker) end(ctx context.Context) error {
	if err := cw.closeConn(); err != nil {
		return err
	}
	return cw.settleKept(ctx)
}

// wake sends a Query, whose snapshot makes the server run the changes of its
// Consumers that the time made due.
func (cw *consumerWorker) wake(ctx context.Context) error {
	op := txOp{method: MethodQuery, steps: []Step{{SQL: "CROSS TENANT SELECT _seq FROM " + cwOutStream + " WHERE _seq < 1"}}}
	_, _, _, err := cw.client.sendOp(ctx, cw.life, cw.w, op, cw.rec)
	return err
}

// open opens a new stream of Consume of the worker.
func (cw *consumerWorker) open(ctx context.Context) error {
	c, err := openConsume(ctx, cw.client.db, cw.consumer, cw.conns)
	if err != nil {
		return fmt.Errorf("worker %d: open a stream of Consume: %w", cw.w, err)
	}
	cw.conn = c
	cw.conns++
	return nil
}

// closeConn ends the stream of Consume of the worker, and records the end
// with the deliveries of the stream that the worker did not settle. The
// deliveries that the reader got and the worker did not take are among
// them, and the worker keeps them.
func (cw *consumerWorker) closeConn() error {
	if cw.conn == nil {
		return nil
	}
	left, err := cw.conn.close()
	for _, msg := range left {
		cw.record(msg)
		cw.kept = append(cw.kept, keptDelivery{msg: msg, conn: cw.conn.n, deadline: deadlineOf(msg), late: true})
	}
	unsettled := 0
	for _, kd := range cw.kept {
		if kd.conn == cw.conn.n {
			unsettled++
		}
	}
	cw.rec.consume(ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: ConsumeDisconnect, Consumer: cw.consumer, Conn: cw.conn.n, Unsettled: unsettled})
	cw.conn = nil
	return err
}

// reopen ends the stream of the worker and opens another.
func (cw *consumerWorker) reopen(ctx context.Context) error {
	if err := cw.closeConn(); err != nil {
		return err
	}
	return cw.open(ctx)
}

// deadlineOf returns when the ack_wait of the delivery msg passes on the
// clock of the worker.
func deadlineOf(msg *osmiav1.DeliveredMessage) time.Time {
	return clock.Real{}.Now().Add(msg.GetAckWait().AsDuration())
}

// deliveredValue returns the value of the column name of the delivery msg,
// or nil when it has no such column.
func deliveredValue(msg *osmiav1.DeliveredMessage, name string) *osmiav1.Value {
	for i, c := range msg.GetColumns() {
		if c.GetName() == name && i < len(msg.GetValues()) {
			return msg.GetValues()[i]
		}
	}
	return nil
}

// deliveredType returns the column type of the delivery msg of an event of
// the load.
func deliveredType(msg *osmiav1.DeliveredMessage) string {
	return deliveredValue(msg, "type").GetStringValue()
}

// deliveredPayload returns the column payload of the delivery msg of an
// event of the load.
func deliveredPayload(msg *osmiav1.DeliveredMessage) []byte {
	return deliveredValue(msg, "payload").GetBytesValue()
}

// record records the delivery msg.
func (cw *consumerWorker) record(msg *osmiav1.DeliveredMessage) {
	d := &DeliveryRecord{
		Receipt: msg.GetReceipt(), EventID: msg.GetEventId(), Seq: msg.GetSeq(), Type: deliveredType(msg), Tenant: msg.GetTenant().GetId(),
		OrderingKey: msg.GetOrderingKey(), DeliverCount: msg.GetDeliverCount(), RedriveCount: msg.GetRedriveCount(),
		AckWaitMicros: msg.GetAckWait().AsDuration().Microseconds(), Tag: payloadTag(deliveredPayload(msg)),
	}
	cw.rec.consume(ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: ConsumeDelivery, Consumer: cw.consumer, Conn: cw.conn.n, Delivery: d})
}

// handle records the delivery msg and settles it, or keeps it.
func (cw *consumerWorker) handle(ctx context.Context, msg *osmiav1.DeliveredMessage) error {
	cw.taken++
	cw.record(msg)
	keep := func(late bool) {
		cw.kept = append(cw.kept, keptDelivery{msg: msg, conn: cw.conn.n, deadline: deadlineOf(msg), late: late})
	}
	if cw.taken == 1 {
		keep(true)
		return nil
	}
	receipt := msg.GetReceipt()
	typ := deliveredType(msg)
	if msg.GetRedriveCount() > 0 {
		typ = cwJobType
	}
	switch typ {
	case cwBigType:
		return cw.settle(ctx, msg, Settlement{Receipt: receipt, Action: SettleTerm})
	case cwTermType:
		if cw.rng.IntN(2) == 0 {
			return cw.settleBatch(ctx, msg, SettleTerm, MethodExecuteTx, false)
		}
		return cw.settle(ctx, msg, Settlement{Receipt: receipt, Action: SettleTerm})
	case cwNakType:
		if cw.rng.IntN(2) == 0 {
			return cw.settleBatch(ctx, msg, SettleNak, MethodExecuteTx, false)
		}
		return cw.settle(ctx, msg, cw.nak(receipt))
	}
	if cw.acked[ackKey(receipt)] > 1 {
		// The worker processed the event twice: it leaves it.
		keep(true)
		return nil
	}
	switch k := cw.rng.IntN(100); {
	case k < 40:
		return cw.settleBatch(ctx, msg, SettleAck, MethodExecuteTx, false)
	case k < 50:
		return cw.settleBatch(ctx, msg, SettleAck, MethodTransaction, false)
	case k < 55:
		// The transaction aborts: the delivery stays in process until its
		// ack_wait passes.
		if err := cw.settleBatch(ctx, msg, SettleAck, MethodTransaction, true); err != nil {
			return err
		}
		keep(true)
		return nil
	case k < 70:
		return cw.settle(ctx, msg, Settlement{Receipt: receipt, Action: SettleAck})
	case k < 75:
		if err := cw.settle(ctx, msg, Settlement{Receipt: receipt, Action: SettleExtend}); err != nil {
			return err
		}
		keep(false)
		return nil
	case k < 79:
		if cw.rng.IntN(2) == 0 {
			return cw.settleBatch(ctx, msg, SettleDefer, MethodExecuteTx, false)
		}
		return cw.settle(ctx, msg, cw.deferOf(receipt))
	case k < 83:
		return cw.settle(ctx, msg, cw.nak(receipt))
	case k < 95:
		keep(false)
		return cw.settleOneKept(ctx)
	}
	keep(true)
	return nil
}

// nak returns a NAK of the delivery of receipt: with no DELAY, or a DELAY
// of 0 or of a few milliseconds.
func (cw *consumerWorker) nak(receipt string) Settlement {
	s := Settlement{Receipt: receipt, Action: SettleNak, Target: cw.consumer}
	if k := cw.rng.IntN(3); k > 0 {
		d := int64(k-1) * (3 * time.Millisecond).Microseconds()
		s.DelayMicros = &d
	}
	return s
}

// deferOf returns a DEFER of the delivery of receipt, with a DELAY of 0 or
// of a few milliseconds.
func (cw *consumerWorker) deferOf(receipt string) Settlement {
	d := int64(cw.rng.IntN(2)) * (3 * time.Millisecond).Microseconds()
	return Settlement{Receipt: receipt, Action: SettleDefer, Target: cw.consumer, DelayMicros: &d}
}

// settleOneKept settles one kept delivery that the worker does not keep to
// its end, with an ACK, in about one call in three, so that the worker
// settles the deliveries out of their order.
func (cw *consumerWorker) settleOneKept(ctx context.Context) error {
	var early []int
	for i, kd := range cw.kept {
		if !kd.late {
			early = append(early, i)
		}
	}
	if len(early) == 0 || cw.rng.IntN(3) > 0 {
		return nil
	}
	i := early[cw.rng.IntN(len(early))]
	kd := cw.kept[i]
	cw.kept = slices.Delete(cw.kept, i, i+1)
	return cw.settle(ctx, kd.msg, Settlement{Receipt: kd.msg.GetReceipt(), Action: SettleAck})
}

// settleDue settles each kept delivery whose ack_wait passed on the clock
// of the worker, with an ACK: a probe of a stale receipt.
func (cw *consumerWorker) settleDue(ctx context.Context) error {
	now := clock.Real{}.Now()
	for i := 0; i < len(cw.kept); {
		kd := cw.kept[i]
		if now.Before(kd.deadline) {
			i++
			continue
		}
		cw.kept = slices.Delete(cw.kept, i, i+1)
		if err := cw.settle(ctx, kd.msg, Settlement{Receipt: kd.msg.GetReceipt(), Action: SettleAck}); err != nil {
			return err
		}
	}
	return nil
}

// settleKept settles each kept delivery with an ACK, at the end of the
// worker.
func (cw *consumerWorker) settleKept(ctx context.Context) error {
	for _, kd := range cw.kept {
		if err := cw.settle(ctx, kd.msg, Settlement{Receipt: kd.msg.GetReceipt(), Action: SettleAck}); err != nil {
			return err
		}
	}
	cw.kept = nil
	return nil
}

// settle sends the settlement or the extension s of the delivery msg on
// its own, in the partition of msg, with the Consumer of the worker as its
// target, and records it. A failure that the request answers for s alone,
// such as RECEIPT_INVALID, is the reason of s in the record, as the answer
// of a request that ran.
func (cw *consumerWorker) settle(ctx context.Context, msg *osmiav1.DeliveredMessage, s Settlement) error {
	s.Target, s.Tenant = cw.consumer, deliveryTenant(msg)
	rec := &SettleRecord{Invoked: cw.rec.position(), Actions: []Settlement{s}}
	sendErr := sendSettlement(ctx, cw.client.db, s)
	o, reason, err := settlementOutcome(sendErr)
	if err != nil {
		return fmt.Errorf("worker %d: %s: %w", cw.w, s.Action, err)
	}
	rec.Outcome = o
	if sendErr != nil {
		rec.Error = sendErr.Error()
	}
	if o == OK {
		rec.Reasons = []string{reason}
		if reason == "" {
			switch s.Action {
			case SettleAck:
				cw.acked[ackKey(s.Receipt)]++
			case SettleTerm:
				cw.termed[tenantOfReceipt(s.Receipt)]++
			}
		}
	} else {
		rec.Reason = reason
	}
	cw.rec.consume(ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: ConsumeSettle, Consumer: cw.consumer, Settle: rec})
	return nil
}

// settlementOutcome returns the outcome of a settlement or an extension
// that a worker sent on its own, which failed with err, or nil when it took
// effect. A failure of the receipt alone, RECEIPT_INVALID, is the outcome
// OK with that reason: the request ran, and the receipt named no delivery
// in progress.
func settlementOutcome(err error) (Outcome, string, error) {
	if ce, ok := errors.AsType[*connect.Error](err); ok && ce.IsRemote() {
		reason, rerr := reasonOf(ce)
		if rerr != nil {
			return "", "", rerr
		}
		if reason == reasons.ReceiptInvalid.Reason() {
			return OK, reason, nil
		}
	}
	o, _, reason, err := outcomeOf(err)
	return o, reason, err
}

// ackKey returns the event ID of a receipt with the epoch of the SEEKs of
// its tenant that it names, or the receipt when it does not decode, as the
// key of the events that a worker ACKed.
func ackKey(receipt string) string {
	r, err := keyspace.DecodeReceipt(receipt)
	if err != nil {
		return receipt
	}
	return fmt.Sprintf("%s/%d", eventIDText(r.EventID), r.SeekEpoch)
}

// tenantOfReceipt returns the tenant ID of the event of a receipt, or "" for
// an event of no tenant or a receipt that does not decode.
func tenantOfReceipt(receipt string) string {
	r, err := keyspace.DecodeReceipt(receipt)
	if err != nil {
		return ""
	}
	tn, _ := r.Tenant.ID()
	return tn
}

// settleBatch settles the delivery msg in a transaction of the method
// method, with the action action, and with the marker of the next batch of
// the worker. An ACK also inserts the row of the effect, and emits an event
// to ev_out. A Transaction with rollback ends with RollbackTx.
func (cw *consumerWorker) settleBatch(ctx context.Context, msg *osmiav1.DeliveredMessage, action, method string, rollback bool) error {
	cw.markers++
	m := cw.markers
	tn := msg.GetTenant().GetId()
	receipt := StringValue(msg.GetReceipt())
	var steps []Step
	var settlements []Settlement
	structured := method == MethodExecuteTx && cw.rng.IntN(3) == 0
	switch action {
	case SettleAck:
		sql := "INSERT INTO " + cwTable + " (k) VALUES ($p1)"
		if tn != "" {
			sql = "INSERT INTO " + cwTenantTable + " (k) VALUES ($p1)"
		}
		steps = append(steps,
			Step{SQL: sql, Params: []Value{StringValue(effectKey(cw.consumer, msg.GetEventId(), msg.GetDeliverCount()))}},
			Step{SQL: "EMIT INTO " + cwOutStream + " (type, payload) VALUES ($p1, $p2)", Params: []Value{StringValue("cw.done"), BytesValue([]byte(eventTag(m, 0)))}},
		)
		if structured {
			settlements = append(settlements, Settlement{Receipt: msg.GetReceipt(), Action: SettleAck, Target: cw.consumer})
		} else {
			steps = append(steps, Step{SQL: "ACK ON " + cw.consumer + " $p1", Params: []Value{receipt}})
		}
	case SettleNak:
		s := cw.nak(msg.GetReceipt())
		switch {
		case structured:
			settlements = append(settlements, s)
		case s.DelayMicros != nil:
			iv, _ := timeval.IntervalFromMicros(*s.DelayMicros)
			steps = append(steps, Step{SQL: "NAK ON " + cw.consumer + " $p1 DELAY $p2", Params: []Value{receipt, IntervalValue(iv)}})
		default:
			steps = append(steps, Step{SQL: "NAK ON " + cw.consumer + " $p1 REASON $p2", Params: []Value{receipt, StringValue("retry later")}})
		}
	case SettleDefer:
		s := cw.deferOf(msg.GetReceipt())
		if structured {
			settlements = append(settlements, s)
		} else {
			iv, _ := timeval.IntervalFromMicros(*s.DelayMicros)
			steps = append(steps, Step{SQL: "DEFER ON " + cw.consumer + " $p1 DELAY $p2 REASON $p3", Params: []Value{receipt, IntervalValue(iv), StringValue("rate limited")}})
		}
	case SettleTerm:
		if structured {
			settlements = append(settlements, Settlement{Receipt: msg.GetReceipt(), Action: SettleTerm, Target: cw.consumer})
		} else {
			steps = append(steps, Step{SQL: "TERM ON " + cw.consumer + " $p1 REASON $p2", Params: []Value{receipt, StringValue("poison")}})
		}
	}
	steps = append(steps, markerStepIn(tn, m))
	op := txOp{method: method, tenant: tn, steps: steps, settlements: settlements, rollback: rollback}
	o, _, _, err := cw.client.sendOp(ctx, cw.life, cw.w, op, cw.rec)
	if err != nil {
		return err
	}
	switch {
	case o != OK || rollback:
	case action == SettleAck:
		cw.acked[ackKey(msg.GetReceipt())]++
	case action == SettleTerm:
		cw.termed[tn]++
	}
	return nil
}

// The probe of the REDRIVE near the limit of the writes of a transaction.
// One run on a server in redriveProbeOneIn sends it: the probe takes a few
// seconds of a server with the race detector. consumerProbeWorker is the
// worker of the Consumers that sends it, and
// redriveProbeEvents the fewest events in the DLQ of the tenant with which
// it sends it, after redriveProbeTerms TERMs of events of the tenant, and
// after at most redriveProbeLooks reads of the DLQ. The REDRIVE counts about
// 2 KiB in the writes of its transaction at its first event, more than
// redriveProbeRoom, the room that the writes before the REDRIVE leave under
// the limit. A row of cwPadTable with a value of about 1 MiB writes its
// value, padRowBytes, and the bytes of the tenant ID. The rows have at most padRowMax bytes each,
// under the limit of a row, and a statement inserts or deletes
// padRowsPerInsert rows, under the limit of the working memory of a
// statement. The REDRIVEs after the probe move redriveProbeLimit events
// each, at most redriveProbeDrains times.
const (
	redriveProbeOneIn   = 8
	consumerProbeWorker = 2
	redriveProbeEvents  = 2
	redriveProbeTerms   = 2
	redriveProbeLooks   = 8
	txWritesMax         = 64 << 20
	redriveProbeRoom    = 1 << 10
	padRowBytes         = 17
	padRowMax           = 1000 << 10
	padRowsPerInsert    = 4
	padBuiltRows        = 2
	padRepeat           = 16
	redriveProbeLimit   = 2
	redriveProbeDrains  = 24
)

// probeRedrive sends the probe of the REDRIVE near the limit of the writes
// of a transaction, and the REDRIVEs with a LIMIT after it, when the worker
// sends the probe, did not send it yet, and TERMed enough events of a tenant
// whose DLQ in c_fan holds enough events.
func (cw *consumerWorker) probeRedrive(ctx context.Context) error {
	if !cw.probe || cw.probed || cw.probeLooks == redriveProbeLooks {
		return nil
	}
	tn := ""
	for _, t := range slices.Sorted(maps.Keys(cw.termed)) {
		if t != "" && cw.termed[t] >= redriveProbeTerms {
			tn = t
			break
		}
	}
	if tn == "" {
		return nil
	}
	cw.probeLooks++
	look := txOp{method: MethodQuery, tenant: tn, steps: []Step{{SQL: "SELECT count(*) AS n FROM dead_letters(" + cwFanName + ")"}}}
	o, _, res, err := cw.client.sendOp(ctx, cw.life, cw.w, look, cw.rec)
	if err != nil || o != OK || len(res.Results) != 1 || len(res.Results[0].Rows) != 1 || res.Results[0].Rows[0][0].Int64 == nil {
		return err
	}
	if *res.Results[0].Rows[0][0].Int64 < redriveProbeEvents {
		cw.termed[tn] = 0
		return nil
	}
	cw.probed = true
	if _, _, _, err := cw.client.sendOp(ctx, cw.life, cw.w, cw.redriveProbeOp(tn), cw.rec); err != nil {
		return err
	}
	for range redriveProbeDrains {
		cw.markers++
		drain := txOp{method: MethodExecuteTx, tenant: tn, steps: []Step{
			{SQL: fmt.Sprintf("REDRIVE FROM dead_letters(%s) LIMIT %d", cwFanName, redriveProbeLimit)}, markerStepIn(tn, cw.markers),
		}}
		o, _, res, err := cw.client.sendOp(ctx, cw.life, cw.w, drain, cw.rec)
		if err != nil {
			return err
		}
		if o == OK && len(res.Results) > 0 && res.Results[0].Count == 0 {
			return nil
		}
	}
	return nil
}

// redriveProbeOp returns the batch of the tenant tn of the probe of the
// REDRIVE near the limit of the writes of a transaction: the inserts of
// rows into cwPadTable whose writes leave redriveProbeRoom bytes under the
// limit, the REDRIVE of c_fan, the deletes of the rows, and the marker. The
// first padBuiltRows rows get their values from an UPDATE that repeats a
// value padRepeat times, so that the request stays under the limit of a
// request, whose statements and parameters take more bytes than the rows
// add to the values.
func (cw *consumerWorker) redriveProbeOp(tn string) txOp {
	perRow := padRowBytes + len(tn)
	total := txWritesMax - redriveProbeRoom
	rows := (total + padRowMax - 1) / padRowMax
	values := make([]int, rows)
	for j := range values {
		values[j] = total/rows - perRow
	}
	for j := range padBuiltRows {
		extra := values[j] % padRepeat
		values[j] -= extra
		values[rows-1] += extra
	}
	values[rows-1] += total - rows*(total/rows)
	var steps, built, deletes []Step
	for i := 0; i < rows; i += padRowsPerInsert {
		var tuples []string
		var params []Value
		for j := i; j < min(rows, i+padRowsPerInsert); j++ {
			n := values[j]
			if j < padBuiltRows {
				n /= padRepeat
				built = append(built, Step{SQL: "UPDATE " + cwPadTable + " SET v = v" + strings.Repeat(" || v", padRepeat-1) + " WHERE id = $p1", Params: []Value{Int64Value(int64(j))}})
			}
			tuples = append(tuples, "("+paramMarks(len(params), 2)+")")
			params = append(params, Int64Value(int64(j)), BytesValue(make([]byte, n)))
		}
		steps = append(steps, Step{SQL: "INSERT INTO " + cwPadTable + " (id, v) VALUES " + strings.Join(tuples, ", "), Params: params})
		deletes = append(deletes, Step{SQL: "DELETE FROM " + cwPadTable + " WHERE id >= $p1 AND id < $p2", Params: []Value{Int64Value(int64(i)), Int64Value(int64(i + padRowsPerInsert))}})
	}
	cw.markers++
	steps = append(append(steps, built...), Step{SQL: "REDRIVE FROM dead_letters(" + cwFanName + ")"})
	steps = append(append(steps, deletes...), markerStepIn(tn, cw.markers))
	return txOp{method: MethodExecuteTx, tenant: tn, steps: steps, redriveProbe: true}
}
