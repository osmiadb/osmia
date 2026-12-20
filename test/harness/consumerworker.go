package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The workers of the Consumers of a run on a server. Each attaches to one
// Consumer or Queue of consumerWorkerOf with a stream of Consume, through
// gRPC, while the workers of the load run, for every tenant or for the one
// tenant of SubscribeInit.tenant, and settles each delivery that it gets, by
// the type of its event (consumerload.go). Two workers share ev_q, as
// workers that compete for its events:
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
//   - it NAKs an event of cw.nak, until the event moves to the DLQ, DEFERs
//     an event of cw.defer, until max_defer moves it to the DLQ, and TERMs
//     an event of cw.term or cw.big, in a batch with other writes, in a
//     Transaction whose settlement goes in CommitTx.steps, or on its own,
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
// One worker sends the probes of the limits of a Queue and a Stream instead
// (limitProbe), and one the probes of the unsettled events
// (unsettledProbe, unsettledload.go).
//
// The worker records each delivery, each settlement and Extend that it
// sends on its own, and each end of a stream in
// the record of the Consumers of the run (ConsumeRecord), at its place in
// the history. Its batches and Transactions go to the history as the other
// requests do.

// consumerWorkerSpec is a worker of the Consumers: the Consumer or the
// Queue target that it takes, and the tenant ref of SubscribeInit.tenant of
// its streams of Consume, or "" for every tenant. limits says that the
// worker sends the probes of the limits (limitProbe) and takes nothing else,
// and unsettled that it sends the probes of the unsettled events
// (unsettledProbe) and takes nothing.
type consumerWorkerSpec struct {
	target, oneTenant string
	limits, unsettled bool
}

// consumerWorkerOf are the workers of the Consumers: one worker takes
// c_work, two share c_fan, two share ev_q, one of them for the first tenant
// of the load alone, one takes ev_gq, one takes the events of the first
// tenant of h_org of ev_qo alone, one sends the probes of the limits, and
// one the probes of the unsettled events. The first tenant of the load is
// workload.FirstTenant.
var consumerWorkerOf = []consumerWorkerSpec{
	{target: workload.CwWorkName}, {target: workload.CwFanName}, {target: workload.CwFanName},
	{target: workload.QueueName}, {target: workload.QueueName, oneTenant: workload.FirstTenant},
	{target: workload.GqueueName}, {target: workload.OrgQueueName, oneTenant: "h_org" + sqlmodel.TenantRefSep + workload.FirstTenant},
	{target: workload.CapQueue, limits: true}, {unsettled: true},
}

// consume records rc in the record of the Consumers, at its place in the
// history, and returns its index.
func (r *recorder) consume(rc history.ConsumeRecord) int {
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

// consumeCount returns the number of the records of the Consumers so far.
func (r *recorder) consumeCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.consumes)
}

// consumeHistory returns the records of the Consumers so far.
func (r *recorder) consumeHistory() []history.ConsumeRecord {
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
	consumerPoll  = time.Millisecond
	consumerQuiet = 25 * time.Millisecond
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

// consumeTerm preserves the terminal receive error of a Consume stream as a
// sealed set of variants so closing and canceling the client context cannot
// hide framing violations or remote error metadata.
type consumeTerm interface {
	isConsumeTerm()
}

type consumeFrameError struct {
	err error
}

func (consumeFrameError) isConsumeTerm() {}

type consumeRemoteError struct {
	err        error
	reason     string
	objectType string
	objectName string
}

func (consumeRemoteError) isConsumeTerm() {}

type consumeLocalError struct {
	err error
}

func (consumeLocalError) isConsumeTerm() {}

func extractConsumeError(err error) consumeTerm {
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok || !ce.IsRemote() {
		return consumeLocalError{err: err}
	}
	re := consumeRemoteError{err: err}
	for _, d := range ce.Details() {
		m, derr := connectproto.UnmarshalErrorDetail(d)
		if derr != nil {
			re.err = errors.Join(re.err, fmt.Errorf("decode detail of consume error: %w", derr))
			continue
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			re.reason = info.GetReason()
			if md := info.GetMetadata(); md != nil {
				re.objectType = md["objectType"]
				re.objectName = md["objectName"]
			}
		}
	}
	return re
}

// consumeConn is a stream of Consume, and the deliveries that its reader got
// and the worker did not take yet.
type consumeConn struct {
	n            int
	stream       osmiav1connect.DatabaseServiceConsumeClientStream
	cancel       context.CancelFunc
	reader       *testworkers.Calls
	mu           sync.Mutex
	got          []*osmiav1.DeliveredMessage
	ended        bool
	clientClosed bool
	term         consumeTerm
}

// openConsume opens the stream number n of a worker of the Consumer or the
// Queue consumer through db, for the tenant ref oneTenant alone, or for
// every tenant for "", with consumerWindow credits, and starts its reader.
// The stream ends at once when the server does not answer.
func openConsume(ctx context.Context, db osmiav1connect.DatabaseServiceClient, consumer, oneTenant string, n int) (*consumeConn, error) {
	return openConsumeWith(ctx, db, consumer, oneTenant, n, workload.ConsumerWindow, nil)
}

// openConsumeWith opens a stream of Consume as openConsume does, with
// credits credits in place of consumerWindow, validates SubscribeResult
// framing strictly, and invokes onSub once when SubscribeResult arrives.
func openConsumeWith(ctx context.Context, db osmiav1connect.DatabaseServiceClient, consumer, oneTenant string, n int, credits uint32, onSub func(*osmiav1.SubscribeResult)) (*consumeConn, error) {
	ctx, cancel := context.WithCancel(ctx)
	stream, err := db.Consume(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	c := &consumeConn{n: n, stream: stream, cancel: cancel}
	init := &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: consumer, Tenant: check.RequestTenant(oneTenant)}}}
	if err := stream.Send(init); err == nil && credits > 0 {
		c.credit(credits)
	}
	c.reader = testworkers.Start(1, func(int) error {
		failFrame := func(msg string) error {
			ferr := fmt.Errorf("consume stream %s (conn %d): %s", consumer, n, msg)
			c.mu.Lock()
			c.ended = true
			if c.term == nil {
				c.term = consumeFrameError{err: ferr}
			}
			c.mu.Unlock()
			c.cancel()
			return ferr
		}
		sawSub := false
		for {
			res, err := stream.Receive()
			if err != nil {
				te := extractConsumeError(err)
				remote := false
				switch te.(type) {
				case consumeRemoteError:
					remote = true
				case consumeFrameError, consumeLocalError:
				}
				c.mu.Lock()
				if !sawSub && errors.Is(err, io.EOF) && !c.clientClosed {
					ferr := fmt.Errorf("consume stream %s (conn %d): stream ended with EOF before SubscribeResult", consumer, n)
					c.ended = true
					if c.term == nil {
						c.term = consumeFrameError{err: ferr}
					}
					c.mu.Unlock()
					c.cancel()
					return ferr
				}
				c.ended = true
				if c.term == nil && (!c.clientClosed || remote) {
					c.term = te
				}
				c.mu.Unlock()
				return nil
			}
			if res == nil || res.GetResult() == nil {
				return failFrame("received empty ConsumeResponse oneof")
			}
			switch r := res.GetResult().(type) {
			case *osmiav1.ConsumeResponse_Subscribed:
				if r.Subscribed == nil {
					return failFrame("received nil SubscribeResult")
				}
				if sawSub {
					return failFrame("received duplicate SubscribeResult")
				}
				sawSub = true
				if onSub != nil {
					onSub(r.Subscribed)
				}
			case *osmiav1.ConsumeResponse_Message:
				if !sawSub {
					return failFrame("received DeliveredMessage before SubscribeResult")
				}
				if r.Message == nil {
					return failFrame("received nil DeliveredMessage")
				}
				c.mu.Lock()
				c.got = append(c.got, r.Message)
				c.mu.Unlock()
			default:
				return failFrame(fmt.Sprintf("received unexpected ConsumeResponse result %T", r))
			}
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
	c.mu.Lock()
	c.clientClosed = true
	c.mu.Unlock()
	c.cancel()
	_ = c.stream.Close()
	err := c.reader.Wait()
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		switch te := c.term.(type) {
		case consumeFrameError:
			err = te.err
		case consumeRemoteError, consumeLocalError, nil:
		}
	}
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
	w, k      int
	consumer  string
	oneTenant string
	rng       *rand.Rand
	life      int
	rec       *recorder
	client    *serverClient
	conn      *consumeConn
	conns     int
	markers   int64
	kept      []keptDelivery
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
	// settled says that the last lone settlement of the worker took effect.
	settled bool
}

// runLoadWorkers runs the workers of the load, the workers of the
// Consumers, and the controller of the pauses (consumercontrol.go) against
// the server at addr, in the life life, and waits for them, and then reads
// the counts of the unsettled events (reconcileUnsettled). A worker of the
// Consumers ends after the controller, which ends after the workers of the
// load, resumed what it paused. The workers of the load are workers 0 to
// len(workers)-1 of the history, and the workers of the Consumers and then
// the controller come after the driver.
//
// forward, when it is not nil, moves the clock of the server forward by
// consumerJump, once whatever the number of its calls.
func runLoadWorkers(ctx context.Context, addr string, life int, workers []workload.TxWorker, seed Seed, rec *recorder, forward func()) error {
	errs := make([]error, len(workers)+len(consumerWorkerOf)+1)
	begin := make(chan struct{})
	var left atomic.Int64
	left.Store(int64(len(workers)))
	var loadDone, stop atomic.Bool
	calls := testworkers.Start(len(errs), func(i int) error {
		<-begin
		switch k := i - len(workers); {
		case k < 0:
			errs[i] = sendAll(ctx, addr, workers[i].Entry, life, i, workers[i].Ops, rec)
			if left.Add(-1) == 0 {
				loadDone.Store(true)
			}
		case k == len(consumerWorkerOf):
			errs[i] = runPauseController(ctx, addr, life, len(workers)+1+k, seed, rec, &loadDone)
			stop.Store(true)
		default:
			errs[i] = runConsumerWorker(ctx, addr, life, len(workers)+1+k, k, seed, rec, &stop, forward)
		}
		return nil
	})
	close(begin)
	if err := errors.Join(append(errs, calls.Wait())...); err != nil {
		return err
	}
	return reconcileUnsettled(ctx, addr, life, len(workers)+1+slices.IndexFunc(consumerWorkerOf, func(s consumerWorkerSpec) bool { return s.unsettled }), rec)
}

// runConsumerWorker runs worker k of the Consumers, the worker w of the
// history, until stop is set and no delivery came for consumerQuiet.
func runConsumerWorker(ctx context.Context, addr string, life, w, k int, seed Seed, rec *recorder, stop *atomic.Bool, forward func()) error {
	client, err := newServerClient(addr, history.EntryGRPC)
	if err != nil {
		return err
	}
	defer client.close()
	cw := &consumerWorker{
		w: w, k: k, consumer: consumerWorkerOf[k].target, oneTenant: consumerWorkerOf[k].oneTenant, rng: seed.Rand(workload.StreamConsumerWorkers + uint64(k)), life: life, rec: rec, client: client,
		markers: consumerMarkers + int64(k)*consumerMarkerSpan, acked: map[string]int{}, termed: map[string]int{},
		probe: k == consumerProbeWorker && life == 0 && seed.Rand(workload.StreamRedriveProbe).IntN(redriveProbeOneIn) == 0,
	}
	if consumerWorkerOf[k].limits {
		if life > 0 {
			return nil
		}
		return cw.limitProbe(ctx)
	}
	if consumerWorkerOf[k].unsettled {
		return cw.unsettledProbe(ctx, stop)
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
	op := workload.TxOp{Method: history.MethodQuery, Steps: []history.Step{{SQL: "CROSS TENANT SELECT _seq FROM " + workload.CwOutStream + " WHERE _seq < 1"}}}
	_, _, _, err := cw.client.sendOp(ctx, cw.life, cw.w, op, cw.rec)
	return err
}

// open opens a new stream of Consume of the worker.
func (cw *consumerWorker) open(ctx context.Context) error {
	return cw.openWith(ctx, workload.ConsumerWindow)
}

// openWith opens a new stream of Consume of the worker with credits initial
// credits and records its SubscribeResult handshake.
func (cw *consumerWorker) openWith(ctx context.Context, credits uint32) error {
	connN := cw.conns
	invoked := cw.rec.position()
	c, err := openConsumeWith(ctx, cw.client.db, cw.consumer, cw.oneTenant, connN, credits, func(sub *osmiav1.SubscribeResult) {
		cw.rec.consume(history.ConsumeRecord{
			Worker: cw.w, Life: cw.life, Kind: history.ConsumeSubscribed, Consumer: cw.consumer, Conn: connN, OneTenant: cw.oneTenant,
			Subscribed: &history.SubscribeRecord{
				SubscribedTarget:     sub.GetTarget(),
				SubscribedMaxDeliver: sub.GetMaxDeliver(),
				Invoked:              invoked,
			},
		})
	})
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
	cw.rec.consume(history.ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: history.ConsumeDisconnect, Consumer: cw.consumer, Conn: cw.conn.n, Unsettled: unsettled, OneTenant: cw.oneTenant})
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
	d := &history.DeliveryRecord{
		Receipt: msg.GetReceipt(), EventID: msg.GetEventId(), Seq: msg.GetSeq(), Type: deliveredType(msg), Tenant: deliveryTenant(msg),
		OrderingKey: msg.GetOrderingKey(), DeliverCount: msg.GetDeliverCount(), RedriveCount: msg.GetRedriveCount(),
		AckWaitMicros: msg.GetAckWait().AsDuration().Microseconds(), MaxDeliver: msg.GetMaxDeliver(), Tag: check.PayloadTag(deliveredPayload(msg)),
	}
	if msg.GetTrigger() != "" {
		d.Tag, d.Trigger, d.ScheduledAt = check.TickTag(msg.GetEventId()), msg.GetTrigger(), msg.GetScheduledAt().AsTime().UnixMicro()
	}
	cw.rec.consume(history.ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: history.ConsumeDelivery, Consumer: cw.consumer, Conn: cw.conn.n, Delivery: d, OneTenant: cw.oneTenant})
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
		typ = workload.CwJobType
	}
	switch typ {
	case workload.CwDeferType:
		// A DEFER at each delivery, until the DEFER at max_defer moves the
		// event to the DLQ.
		switch cw.rng.IntN(3) {
		case 0:
			return cw.settleBatch(ctx, msg, history.SettleDefer, history.MethodExecuteTx, false)
		case 1:
			return cw.settleCommit(ctx, msg, history.SettleDefer)
		}
		return cw.settle(ctx, msg, cw.deferOf(receipt))
	case workload.CwBigType:
		return cw.settle(ctx, msg, history.Settlement{Receipt: receipt, Action: history.SettleTerm})
	case workload.CwTermType:
		switch cw.rng.IntN(3) {
		case 0:
			return cw.settleBatch(ctx, msg, history.SettleTerm, history.MethodExecuteTx, false)
		case 1:
			return cw.settleCommit(ctx, msg, history.SettleTerm)
		}
		return cw.settle(ctx, msg, history.Settlement{Receipt: receipt, Action: history.SettleTerm})
	case workload.CwNakType:
		switch cw.rng.IntN(3) {
		case 0:
			return cw.settleBatch(ctx, msg, history.SettleNak, history.MethodExecuteTx, false)
		case 1:
			return cw.settleCommit(ctx, msg, history.SettleNak)
		}
		return cw.settle(ctx, msg, cw.nak(receipt))
	}
	if cw.acked[ackKey(receipt)] > 1 {
		// The worker processed the event twice: it leaves it.
		keep(true)
		return nil
	}
	switch k := cw.rng.IntN(100); {
	case k < 32:
		return cw.settleBatch(ctx, msg, history.SettleAck, history.MethodExecuteTx, false)
	case k < 40:
		return cw.settleCommit(ctx, msg, history.SettleAck)
	case k < 50:
		return cw.settleBatch(ctx, msg, history.SettleAck, history.MethodTransaction, false)
	case k < 55:
		// The transaction aborts: the delivery stays in process until its
		// ack_wait passes.
		if err := cw.settleBatch(ctx, msg, history.SettleAck, history.MethodTransaction, true); err != nil {
			return err
		}
		keep(true)
		return nil
	case k < 70:
		return cw.settle(ctx, msg, history.Settlement{Receipt: receipt, Action: history.SettleAck})
	case k < 75:
		if err := cw.settle(ctx, msg, history.Settlement{Receipt: receipt, Action: history.SettleExtend}); err != nil {
			return err
		}
		keep(false)
		return nil
	case k < 79:
		if cw.rng.IntN(2) == 0 {
			return cw.settleBatch(ctx, msg, history.SettleDefer, history.MethodExecuteTx, false)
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
func (cw *consumerWorker) nak(receipt string) history.Settlement {
	s := history.Settlement{Receipt: receipt, Action: history.SettleNak, Target: cw.consumer}
	if k := cw.rng.IntN(3); k > 0 {
		d := int64(k-1) * (3 * time.Millisecond).Microseconds()
		s.DelayMicros = &d
	}
	return s
}

// deferOf returns a DEFER of the delivery of receipt, with a DELAY of 0 or
// of a few milliseconds.
func (cw *consumerWorker) deferOf(receipt string) history.Settlement {
	d := int64(cw.rng.IntN(2)) * (3 * time.Millisecond).Microseconds()
	return history.Settlement{Receipt: receipt, Action: history.SettleDefer, Target: cw.consumer, DelayMicros: &d}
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
	return cw.settle(ctx, kd.msg, history.Settlement{Receipt: kd.msg.GetReceipt(), Action: history.SettleAck})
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
		if err := cw.settle(ctx, kd.msg, history.Settlement{Receipt: kd.msg.GetReceipt(), Action: history.SettleAck}); err != nil {
			return err
		}
	}
	return nil
}

// settleKept settles each kept delivery with an ACK, at the end of the
// worker.
func (cw *consumerWorker) settleKept(ctx context.Context) error {
	for _, kd := range cw.kept {
		if err := cw.settle(ctx, kd.msg, history.Settlement{Receipt: kd.msg.GetReceipt(), Action: history.SettleAck}); err != nil {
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
func (cw *consumerWorker) settle(ctx context.Context, msg *osmiav1.DeliveredMessage, s history.Settlement) error {
	s.Target, s.Tenant = cw.consumer, deliveryTenant(msg)
	rec := &history.SettleRecord{Invoked: cw.rec.position(), Actions: []history.Settlement{s}}
	sendErr := sendSettlement(ctx, cw.client.db, s)
	o, reason, err := settlementOutcome(sendErr)
	if err != nil {
		return fmt.Errorf("worker %d: %s: %w", cw.w, s.Action, err)
	}
	rec.Outcome = o
	if sendErr != nil {
		rec.Error = sendErr.Error()
	}
	cw.settled = o == history.OK && reason == ""
	if o == history.OK {
		rec.Reasons = []string{reason}
		if reason == "" {
			switch s.Action {
			case history.SettleAck:
				cw.acked[ackKey(s.Receipt)]++
			case history.SettleTerm:
				cw.termed[tenantOfReceipt(s.Receipt)]++
			}
		}
	} else {
		rec.Reason = reason
	}
	cw.rec.consume(history.ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: history.ConsumeSettle, Consumer: cw.consumer, Settle: rec})
	return nil
}

// settlementOutcome returns the outcome of a settlement or an extension
// that a worker sent on its own, which failed with err, or nil when it took
// effect. A failure of the receipt alone, RECEIPT_INVALID, is the outcome
// OK with that reason: the request ran, and the receipt named no delivery
// in progress.
func settlementOutcome(err error) (history.Outcome, string, error) {
	if ce, ok := errors.AsType[*connect.Error](err); ok && ce.IsRemote() {
		reason, rerr := reasonOf(ce)
		if rerr != nil {
			return "", "", rerr
		}
		if reason == reasons.ReceiptInvalid.Reason() {
			return history.OK, reason, nil
		}
	}
	o, _, reason, err := outcomeOf(err)
	return o, reason, err
}

// ackKey returns the event ID of a receipt with the epoch of the SEEKs of
// its tenant that it names, or the receipt when it does not decode, as the
// key of the events that a worker ACKed.
func ackKey(receipt string) string {
	r, err := streamkey.DecodeReceipt(receipt)
	if err != nil {
		return receipt
	}
	return fmt.Sprintf("%s/%d", check.EventIDText(r.EventID), r.SeekEpoch)
}

// tenantOfReceipt returns the tenant ID of the event of a receipt, or "" for
// an event of no tenant or a receipt that does not decode.
func tenantOfReceipt(receipt string) string {
	r, err := streamkey.DecodeReceipt(receipt)
	if err != nil {
		return ""
	}
	tn, has := r.Tenant.ID()
	if !has {
		return ""
	}
	return sqlmodel.TenantRef(uint64(r.Tenant.TypeID()), tn)
}

// settleBatch settles the delivery msg in a transaction of the method
// method, with the action action, and with the marker of the next batch of
// the worker. An ACK also inserts the row of the effect, and emits an event
// to ev_out. A Transaction with rollback ends with RollbackTx.
func (cw *consumerWorker) settleBatch(ctx context.Context, msg *osmiav1.DeliveredMessage, action, method string, rollback bool) error {
	return cw.sendSettleOp(ctx, msg, action, cw.settleOp(msg, action, method, rollback))
}

// settleCommit settles the delivery msg with the action action in a
// Transaction whose settlement statement and marker go in CommitTx.steps,
// after the effect of an ACK.
func (cw *consumerWorker) settleCommit(ctx context.Context, msg *osmiav1.DeliveredMessage, action string) error {
	op := cw.settleOp(msg, action, history.MethodTransaction, false)
	op.CommitSteps = 2
	return cw.sendSettleOp(ctx, msg, action, op)
}

// sendSettleOp sends op, which settles the delivery msg with the action
// action, and counts its ACK or its TERM when it commits.
func (cw *consumerWorker) sendSettleOp(ctx context.Context, msg *osmiav1.DeliveredMessage, action string, op workload.TxOp) error {
	o, _, _, err := cw.client.sendOp(ctx, cw.life, cw.w, op, cw.rec)
	if err != nil {
		return err
	}
	switch {
	case o != history.OK || op.Rollback:
	case action == history.SettleAck:
		cw.acked[ackKey(msg.GetReceipt())]++
	case action == history.SettleTerm:
		cw.termed[op.Tenant]++
	}
	return nil
}

// effectSteps returns the statements of the effect of the processing of
// the delivery msg of the tenant ref tn in the batch with the marker m: the
// insert of the row of the effect into the table of the effects of its
// tenant type, and an EMIT to a Stream of that tenant type. An event of
// h_org has no table of the effects.
func (cw *consumerWorker) effectSteps(msg *osmiav1.DeliveredMessage, tn string, m int64) []history.Step {
	key := []history.Value{history.StringValue(workload.EffectKey(cw.consumer, msg.GetEventId(), msg.GetDeliverCount()))}
	done := []history.Value{history.StringValue("cw.done"), history.BytesValue([]byte(workload.EventTag(m, 0)))}
	switch workload.RefTypeName(tn) {
	case sqlmodel.TenantTypeName:
		if tn == "" {
			return []history.Step{
				{SQL: "INSERT INTO " + workload.CwTable + " (k) VALUES ($p1)", Params: key},
				{SQL: "EMIT INTO " + workload.GlobalKeepStream + " (type, payload) VALUES ($p1, $p2)", Params: done},
			}
		}
		return []history.Step{
			{SQL: "INSERT INTO " + workload.CwTenantTable + " (k) VALUES ($p1)", Params: key},
			{SQL: "EMIT INTO " + workload.CwOutStream + " (type, payload) VALUES ($p1, $p2)", Params: done},
		}
	}
	return []history.Step{{SQL: "EMIT INTO " + workload.OrgStream + " (type, payload) VALUES ($p1, $p2)", Params: done}}
}

// settleOp returns the transaction of the method method that settles the
// delivery msg with the action action, with the marker of the next batch of
// the worker. An ACK also writes the effect (effectSteps). A Transaction
// with rollback ends with RollbackTx.
func (cw *consumerWorker) settleOp(msg *osmiav1.DeliveredMessage, action, method string, rollback bool) workload.TxOp {
	cw.markers++
	m := cw.markers
	tn := deliveryTenant(msg)
	receipt := history.StringValue(msg.GetReceipt())
	var steps []history.Step
	var settlements []history.Settlement
	structured := method == history.MethodExecuteTx && cw.rng.IntN(3) == 0
	switch action {
	case history.SettleAck:
		steps = append(steps, cw.effectSteps(msg, tn, m)...)
		if structured {
			settlements = append(settlements, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleAck, Target: cw.consumer})
		} else {
			steps = append(steps, history.Step{SQL: "ACK ON " + cw.consumer + " $p1", Params: []history.Value{receipt}})
		}
	case history.SettleNak:
		s := cw.nak(msg.GetReceipt())
		switch {
		case structured:
			settlements = append(settlements, s)
		case s.DelayMicros != nil:
			iv, _ := timeval.IntervalFromMicros(*s.DelayMicros)
			steps = append(steps, history.Step{SQL: "NAK ON " + cw.consumer + " $p1 DELAY $p2", Params: []history.Value{receipt, sqlmodel.IntervalValue(iv)}})
		default:
			steps = append(steps, history.Step{SQL: "NAK ON " + cw.consumer + " $p1 REASON $p2", Params: []history.Value{receipt, history.StringValue("retry later")}})
		}
	case history.SettleDefer:
		s := cw.deferOf(msg.GetReceipt())
		if structured {
			settlements = append(settlements, s)
		} else {
			iv, _ := timeval.IntervalFromMicros(*s.DelayMicros)
			steps = append(steps, history.Step{SQL: "DEFER ON " + cw.consumer + " $p1 DELAY $p2 REASON $p3", Params: []history.Value{receipt, sqlmodel.IntervalValue(iv), history.StringValue("rate limited")}})
		}
	case history.SettleTerm:
		if structured {
			settlements = append(settlements, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleTerm, Target: cw.consumer})
		} else {
			steps = append(steps, history.Step{SQL: "TERM ON " + cw.consumer + " $p1 REASON $p2", Params: []history.Value{receipt, history.StringValue("poison")}})
		}
	}
	steps = append(steps, workload.MarkerStepIn(tn, m))
	return workload.TxOp{Method: method, Tenant: tn, Steps: steps, Settlements: settlements, Rollback: rollback}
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
	look := workload.TxOp{Method: history.MethodQuery, Tenant: tn, Steps: []history.Step{{SQL: "SELECT count(*) AS n FROM dead_letters(" + workload.CwFanName + ")"}}}
	o, _, res, err := cw.client.sendOp(ctx, cw.life, cw.w, look, cw.rec)
	if err != nil || o != history.OK || len(res.Results) != 1 || len(res.Results[0].Rows) != 1 || res.Results[0].Rows[0][0].Int64 == nil {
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
		drain := workload.TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: []history.Step{
			{SQL: fmt.Sprintf("REDRIVE FROM dead_letters(%s) LIMIT %d", workload.CwFanName, redriveProbeLimit)}, workload.MarkerStepIn(tn, cw.markers),
		}}
		o, _, res, err := cw.client.sendOp(ctx, cw.life, cw.w, drain, cw.rec)
		if err != nil {
			return err
		}
		if o == history.OK && len(res.Results) > 0 && res.Results[0].ChangedCount == 0 {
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
func (cw *consumerWorker) redriveProbeOp(tn string) workload.TxOp {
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
	var steps, built, deletes []history.Step
	for i := 0; i < rows; i += padRowsPerInsert {
		var tuples []string
		var params []history.Value
		for j := i; j < min(rows, i+padRowsPerInsert); j++ {
			n := values[j]
			if j < padBuiltRows {
				n /= padRepeat
				built = append(built, history.Step{SQL: "UPDATE " + workload.CwPadTable + " SET v = v" + strings.Repeat(" || v", padRepeat-1) + " WHERE id = $p1", Params: []history.Value{history.Int64Value(int64(j))}})
			}
			tuples = append(tuples, "("+workload.ParamMarks(len(params), 2)+")")
			params = append(params, history.Int64Value(int64(j)), history.BytesValue(make([]byte, n)))
		}
		steps = append(steps, history.Step{SQL: "INSERT INTO " + workload.CwPadTable + " (id, v) VALUES " + strings.Join(tuples, ", "), Params: params})
		deletes = append(deletes, history.Step{SQL: "DELETE FROM " + workload.CwPadTable + " WHERE id >= $p1 AND id < $p2", Params: []history.Value{history.Int64Value(int64(i)), history.Int64Value(int64(i + padRowsPerInsert))}})
	}
	cw.markers++
	steps = append(append(steps, built...), history.Step{SQL: "REDRIVE FROM dead_letters(" + workload.CwFanName + ")"})
	steps = append(append(steps, deletes...), workload.MarkerStepIn(tn, cw.markers))
	return workload.TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: steps, RedriveProbe: true}
}

// The steps of the probes of the limits, which name their scenes.
const (
	ProbeQueueReclaimDLQ    = "probe_queue_reclaimed_on_dlq"
	ProbeRedriveTenantQuota = "probe_queue_redrive_tenant_quota_rejected"
	ProbeRedriveFull        = "probe_queue_redrive_full_rejected"
	ProbeStreamTenantQuota  = "probe_stream_tenant_quota_rejected"
	ProbeStreamFull         = "probe_stream_full_rejected"
)

// LimitProbeSceneNames are the steps of the probes of the limits, each a
// scene when the server answered as the step says. Each run on a server
// without a fault reaches each of them.
var LimitProbeSceneNames = []string{
	workload.ProbeQueueTenantQuota, workload.ProbeQueueFull, workload.ProbeQueueReclaimAck, ProbeQueueReclaimDLQ, ProbeRedriveTenantQuota, ProbeRedriveFull,
	ProbeStreamTenantQuota, ProbeStreamFull, workload.ProbeExtendScheduled, workload.ProbeExtendVisibleAt,
}

// The probes of the limits. probePad is the length of the payload of an
// event of the probes that fills a limit: two such events of a tenant pass
// the max_size_per_tenant of 1 MiB of ev_qcap and ev_scap, and three of
// three tenants their max_size of 1536 KiB, and probeWait is the longest
// wait for a delivery of a probe.
const (
	probePad  = 540 << 10
	probeWait = 3 * time.Second
)

// publicName returns the name of the object name of the namespace public
// with its namespace, as the metadata of an error names it.
func publicName(name string) string { return "public." + name }

// probeTenants returns three tenants on one shard, which no other request
// of a run names: the tenants of the probes of the limits.
func probeTenants() [3]string {
	sm := shardmap.Default()
	var out [3]string
	shard := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), "cap-0")
	n := 0
	for i := 0; n < len(out); i++ {
		if tn := fmt.Sprintf("cap-%d", i); sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn) == shard {
			out[n] = tn
			n++
		}
	}
	return out
}

// limitProbe sends the probes of the limits of ev_qcap and ev_scap, with
// the tenants a, b, and c of probeTenants on one shard, in the first life
// of a run, and records each step (ProbeRecord): an EMIT of a that passes
// max_size_per_tenant, and one of c that passes max_size, after b filled
// the shard, fail with TENANT_QUOTA_EXCEEDED and BUFFER_FULL of the Queue,
// and with the objectType QUEUE and the objectName ev_qcap. An ACK and a
// TERM of the delivery of an event of a, which the worker takes with a
// stream of Consume of a alone, make room for an EMIT of a at once (EV-9).
// A REDRIVE of the DLQ of a then passes max_size_per_tenant, and after the
// events of a and b leave, and b and c fill the shard again, max_size: the
// REDRIVEs fail with the same reasons. The same EMITs to ev_scap fail with
// the objectType STREAM. Extend of a scheduled event of ev_scap with VISIBLE
// AFTER succeeds, twice, and of one with VISIBLE AT fails with
// RECEIPT_INVALID. A step whose failure says nothing of the limits
// (workload.ProbeOutcome), as when a fault cuts the connection, ends the probes.
// The worker then deletes the events of the probes.
func (cw *consumerWorker) limitProbe(ctx context.Context) error {
	ts := probeTenants()
	a, b, c := ts[0], ts[1], ts[2]
	pad := strings.Repeat("p", probePad)
	emit := func(target string) history.Step {
		cw.markers++
		return history.Step{SQL: "EMIT INTO " + target + " (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue("cw.cap"), history.BytesValue([]byte(workload.EventTag(cw.markers, 0) + pad))}}
	}
	quotaFail, fullFail := reasons.TenantQuotaExceeded.Reason(), reasons.BufferFull.Reason()
	steps := []func() (bool, error){
		func() (bool, error) { return cw.probeStep(ctx, "", a, emit(workload.CapQueue)) },
		func() (bool, error) {
			return cw.probeFail(ctx, workload.ProbeQueueTenantQuota, a, emit(workload.CapQueue), quotaFail, "QUEUE", publicName(workload.CapQueue))
		},
		func() (bool, error) { return cw.probeStep(ctx, "", b, emit(workload.CapQueue)) },
		func() (bool, error) {
			return cw.probeFail(ctx, workload.ProbeQueueFull, c, emit(workload.CapQueue), fullFail, "QUEUE", publicName(workload.CapQueue))
		},
		func() (bool, error) { return cw.probeTake(ctx, a, history.SettleAck) },
		func() (bool, error) {
			return cw.probeStep(ctx, workload.ProbeQueueReclaimAck, a, emit(workload.CapQueue))
		},
		func() (bool, error) { return cw.probeTake(ctx, a, history.SettleTerm) },
		func() (bool, error) { return cw.probeStep(ctx, ProbeQueueReclaimDLQ, a, emit(workload.CapQueue)) },
		func() (bool, error) { return cw.probeTake(ctx, b, history.SettleAck) },
		func() (bool, error) {
			return cw.probeFail(ctx, ProbeRedriveTenantQuota, a, history.Step{SQL: "REDRIVE FROM dead_letters(" + workload.CapQueue + ")"}, quotaFail, "QUEUE", publicName(workload.CapQueue))
		},
		func() (bool, error) { return cw.probeTake(ctx, a, history.SettleAck) },
		func() (bool, error) { return cw.probeStep(ctx, "", b, emit(workload.CapQueue)) },
		func() (bool, error) { return cw.probeStep(ctx, "", c, emit(workload.CapQueue)) },
		func() (bool, error) {
			return cw.probeFail(ctx, ProbeRedriveFull, a, history.Step{SQL: "REDRIVE FROM dead_letters(" + workload.CapQueue + ")"}, fullFail, "QUEUE", publicName(workload.CapQueue))
		},
		func() (bool, error) { return cw.probeTake(ctx, b, history.SettleAck) },
		func() (bool, error) { return cw.probeTake(ctx, c, history.SettleAck) },
		func() (bool, error) {
			return cw.probeStep(ctx, "", a, history.Step{SQL: "DELETE FROM dead_letters(" + workload.CapQueue + ")"})
		},
		func() (bool, error) { return cw.probeStep(ctx, "", a, emit(workload.CapStream)) },
		func() (bool, error) {
			return cw.probeFail(ctx, ProbeStreamTenantQuota, a, emit(workload.CapStream), quotaFail, "STREAM", publicName(workload.CapStream))
		},
		func() (bool, error) { return cw.probeStep(ctx, "", b, emit(workload.CapStream)) },
		func() (bool, error) {
			return cw.probeFail(ctx, ProbeStreamFull, c, emit(workload.CapStream), fullFail, "STREAM", publicName(workload.CapStream))
		},
		func() (bool, error) {
			return cw.probeStep(ctx, "", a, history.Step{SQL: "TRUNCATE STREAM " + workload.CapStream})
		},
		func() (bool, error) {
			return cw.probeStep(ctx, "", b, history.Step{SQL: "TRUNCATE STREAM " + workload.CapStream})
		},
		func() (bool, error) { return cw.probeExtend(ctx, a) },
	}
	for _, step := range steps {
		if ok, err := step(); err != nil || !ok {
			return err
		}
	}
	return nil
}

// probeStep sends the statement st of the probes of the limits in a batch
// of the tenant tn with the next marker of the worker, which succeeds, and
// records it as the step step, unless step is "". It returns false when the
// batch did not succeed.
func (cw *consumerWorker) probeStep(ctx context.Context, step, tn string, st history.Step) (bool, error) {
	cw.markers++
	op := workload.TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: []history.Step{st, workload.MarkerStepIn(tn, cw.markers)}}
	end, _, err := cw.client.sendOpEnd(ctx, cw.life, cw.w, op, cw.rec)
	if err != nil {
		return false, err
	}
	pr := workload.StepProbeRecord(step, end)
	if step != "" {
		cw.rec.consume(history.ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: history.ConsumeProbe, Consumer: cw.consumer, Probe: pr})
	}
	return pr.Outcome == history.OK, nil
}

// probeFail sends the statement st of the probes of the limits in a batch
// of the tenant tn with the next marker of the worker, which fails with the
// reason want, with the objectType typ and the objectName name in its
// metadata, and records it as the step step. The batch is not in the
// history: when it commits, the checks find a marker that no request of the
// history inserts. It returns false when the server did not answer it with
// an error that has a reason.
func (cw *consumerWorker) probeFail(ctx context.Context, step, tn string, st history.Step, want, typ, name string) (bool, error) {
	cw.markers++
	var steps []*osmiav1.SqlStep
	for _, s := range []history.Step{st, workload.MarkerStepIn(tn, cw.markers)} {
		p, err := protoStep(s)
		if err != nil {
			return false, err
		}
		steps = append(steps, p)
	}
	rec := &history.ProbeRecord{Step: step, Want: want, WantType: typ, WantName: name, Outcome: history.OK}
	_, err := cw.client.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{Tenant: check.RequestTenant(tn), Steps: steps})
	if ce, ok := errors.AsType[*connect.Error](err); ok && ce.IsRemote() {
		rec.Outcome = history.Fail
		for _, d := range ce.Details() {
			m, derr := connectproto.UnmarshalErrorDetail(d)
			if derr != nil {
				return false, derr
			}
			if info, ok := m.(*errdetails.ErrorInfo); ok {
				rec.Reason, rec.ObjectType, rec.ObjectName = info.GetReason(), info.GetMetadata()["objectType"], info.GetMetadata()["objectName"]
			}
		}
	}
	if err != nil {
		rec.Outcome = workload.ProbeOutcome(history.Fail, rec.Reason, true)
	}
	cw.rec.consume(history.ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: history.ConsumeProbe, Consumer: cw.consumer, Probe: rec})
	return rec.Outcome != history.Unknown, nil
}

// probeTake takes the delivery of the one event of the tenant tn of
// ev_qcap with a stream of Consume of the tenant alone, and settles it with
// the action action on its own. It returns false when no delivery came
// within probeWait, or when the settlement did not take effect.
func (cw *consumerWorker) probeTake(ctx context.Context, tn, action string) (bool, error) {
	cw.oneTenant = tn
	if err := cw.open(ctx); err != nil {
		return false, err
	}
	wall := clock.Real{}
	deadline := wall.Now().Add(probeWait)
	for wall.Now().Before(deadline) {
		msg, ok, ended := cw.conn.take()
		if ended {
			break
		}
		if !ok {
			<-clock.NewTimer(clock.Real{}, consumerPoll).C()
			continue
		}
		cw.record(msg)
		if err := cw.settle(ctx, msg, history.Settlement{Receipt: msg.GetReceipt(), Action: action}); err != nil {
			return false, errors.Join(err, cw.closeConn())
		}
		return cw.settled, cw.closeConn()
	}
	return false, cw.closeConn()
}

// probeExtend emits two scheduled events of the tenant tn to ev_scap, one
// VISIBLE AFTER an hour and one VISIBLE AT a time a day after the clock of
// the worker, and extends each with Extend: the first twice, which
// succeeds, and the second once, which fails with RECEIPT_INVALID.
func (cw *consumerWorker) probeExtend(ctx context.Context, tn string) (bool, error) {
	at := clock.Real{}.Now().Add(24 * time.Hour)
	for _, vis := range []struct {
		clause string
		param  history.Value
		step   string
		times  int
	}{
		{" VISIBLE AFTER $p3", workload.PeriodValue(time.Hour), workload.ProbeExtendScheduled, 2},
		{" VISIBLE AT $p3", history.TimestampValue(at.Unix(), int32(at.Nanosecond())), workload.ProbeExtendVisibleAt, 1},
	} {
		cw.markers++
		st := history.Step{SQL: "EMIT INTO " + workload.CapStream + " (type, payload) VALUES ($p1, $p2)" + vis.clause + " RETURNING _receipt", Params: []history.Value{history.StringValue("cw.cap"), history.BytesValue([]byte(workload.EventTag(cw.markers, 0))), vis.param}}
		op := workload.TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: []history.Step{st, workload.MarkerStepIn(tn, cw.markers)}}
		o, _, res, err := cw.client.sendOp(ctx, cw.life, cw.w, op, cw.rec)
		if err != nil || o != history.OK {
			return false, err
		}
		receipt, ok := workload.FirstReceipt(res.Results[:1])
		if !ok {
			return false, fmt.Errorf("worker %d: the EMIT of a scheduled event of the probes returned no receipt", cw.w)
		}
		for range vis.times {
			s := history.Settlement{Receipt: receipt, Action: history.SettleExtendScheduled, Target: workload.CapStream, Tenant: tn}
			sendErr := sendSettlement(ctx, cw.client.db, s)
			o, reason, err := settlementOutcome(sendErr)
			if err != nil {
				return false, err
			}
			rec := &history.SettleRecord{Invoked: cw.rec.position(), Actions: []history.Settlement{s}, Outcome: o, Reasons: []string{reason}}
			cw.rec.consume(history.ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: history.ConsumeSettle, Consumer: workload.CapStream, Settle: rec})
			pr := workload.ExtendProbeRecord(vis.step, o, reason)
			cw.rec.consume(history.ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: history.ConsumeProbe, Consumer: workload.CapStream, Probe: pr})
			if pr.Outcome == history.Unknown {
				return false, nil
			}
		}
	}
	return true, nil
}
