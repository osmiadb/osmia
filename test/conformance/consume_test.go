package conformance

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The tests in this file attach workers to Consumers with Consume, settle
// the deliveries with ACK, NAK, and TERM ON the Consumer, and extend them
// with Extend. Consume is a gRPC stream, so these tests
// run on the gRPC entry point. The deliveries come when the server sends
// them, so a reader holds each stream, and a test waits for the deliveries
// on real time.

// consumePatience is how long a test waits for the next delivery, and
// consumeQuiet how long it waits to see that no delivery comes. A test that
// waits for many deliveries waits as long as they keep coming, so the time
// it waits does not grow with their number or with the speed of the
// machine.
const (
	consumePatience = 20 * time.Second
	consumeQuiet    = 300 * time.Millisecond
)

// consumeStream is a stream of Consume and what its reader received.
type consumeStream struct {
	stream osmiav1connect.DatabaseServiceConsumeClientStream
	// target is the target of SubscribeInit, which the reader records as
	// the lease of each receipt in leases.
	target        string
	leases        *sync.Map
	mu            sync.Mutex
	subscribed    *osmiav1.SubscribeResult
	subscribedCnt int
	msgBeforeSub  bool
	got           []*osmiav1.DeliveredMessage
	err           error
	ended         bool
	// reader is the call of the reader. Its Wait returns when the reader
	// returned.
	reader *testworkers.Calls
}

// close ends the stream from the client, and waits for its reader.
func (s *consumeStream) close(t *testing.T) {
	t.Helper()
	if err := s.stream.Close(); err != nil {
		t.Errorf("close the stream of Consume: %v", err)
	}
	if err := s.reader.Wait(); err != nil {
		t.Error(err)
	}
}

// consume opens a stream of Consume through c, and subscribes it to the
// Consumer or the Queue name. The stream closes at the end of the test.
func (c *client) consume(t *testing.T, name string) *consumeStream {
	t.Helper()
	return c.consumeFor(t, name, "")
}

// consumeFor opens a stream of Consume as consume does, for the events of
// the tenant alone, or of every tenant when tenant is empty.
func (c *client) consumeFor(t *testing.T, name, tenant string) *consumeStream {
	t.Helper()
	s := c.openConsume(t)
	s.mu.Lock()
	s.target = name
	s.mu.Unlock()
	s.send(t, &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: name, Tenant: tenantKey(tenant)}}})
	return s
}

// openConsume opens a stream of Consume through c with nothing sent, and
// starts its reader.
func (c *client) openConsume(t *testing.T) *consumeStream {
	t.Helper()
	return c.openConsumeIn(t, t.Context())
}

// openConsumeIn opens a stream of Consume as openConsume does, with the
// headers of the request of ctx.
//
// The stream has a context of its own, which takes the values of ctx but
// not its end, so the stream does not end at the end of the context of the
// test. Its cleanup ends it in a fixed order: the end of its context ends
// the request, the close then waits for no response, and the reader then
// returns. A close before the end of the context would wait for the
// headers of a response, which the server sends with its first delivery.
func (c *client) openConsumeIn(t *testing.T, ctx context.Context) *consumeStream {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stream, err := c.db.Consume(ctx)
	if err != nil {
		cancel()
		t.Fatalf("open a stream of Consume: %v", err)
	}
	s := &consumeStream{stream: stream, leases: &c.leases}
	// The server sends the deliveries outside the test, so a reader holds
	// the stream.
	s.reader = testworkers.Start(1, func(int) error {
		for {
			res, err := stream.Receive()
			s.mu.Lock()
			if err != nil {
				s.err, s.ended = err, true
				s.mu.Unlock()
				return nil
			}
			switch r := res.GetResult().(type) {
			case *osmiav1.ConsumeResponse_Subscribed:
				s.subscribed = r.Subscribed
				s.subscribedCnt++
			case *osmiav1.ConsumeResponse_Message:
				if s.subscribedCnt == 0 {
					s.msgBeforeSub = true
				}
				msg := r.Message
				s.got = append(s.got, msg)
				s.leases.Store(msg.GetReceipt(), lease{target: s.target, tenant: msg.GetTenant()})
			}
			s.mu.Unlock()
		}
	})
	t.Cleanup(func() {
		cancel()
		if err := stream.Close(); err != nil {
			t.Errorf("close the stream of Consume: %v", err)
		}
		if err := s.reader.Wait(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func (s *consumeStream) send(t *testing.T, msg *osmiav1.ConsumeRequest) {
	t.Helper()
	if err := s.stream.Send(msg); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("send %v on the stream of Consume: %v", msg, err)
	}
}

// credit adds n credits to the stream.
func (s *consumeStream) credit(t *testing.T, n uint32) {
	t.Helper()
	s.send(t, &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: n}}})
}

// awaitSubscribed waits for the single SubscribeResult handshake frame and
// fails if the stream ended first, received more than one handshake, or
// delivered a message before SubscribeResult.
func (s *consumeStream) awaitSubscribed(t *testing.T) *osmiav1.SubscribeResult {
	t.Helper()
	done := procrunner.Until(consumePatience, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.subscribedCnt > 0 || s.ended
	})
	if !done {
		t.Fatalf("the stream of Consume did not send SubscribeResult in %s", consumePatience)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended && s.subscribedCnt == 0 {
		t.Fatalf("the stream of Consume ended with %v before SubscribeResult", s.err)
	}
	if s.subscribedCnt != 1 || s.msgBeforeSub {
		t.Fatalf("Consume handshake saw subscribedCnt=%d msgBeforeSub=%v, want 1 and false", s.subscribedCnt, s.msgBeforeSub)
	}
	return s.subscribed
}

// next waits for the next delivery of the stream, and returns it.
func (s *consumeStream) next(t *testing.T) *osmiav1.DeliveredMessage {
	t.Helper()
	return s.take(t, 1)[0]
}

// take waits for the next n deliveries of the stream, and returns them. It
// fails when consumePatience passes with no new delivery.
func (s *consumeStream) take(t *testing.T, n int) []*osmiav1.DeliveredMessage {
	t.Helper()
	seen := 0
	for {
		// The wait ends at each new delivery, so its patience starts again.
		moved := procrunner.Until(consumePatience, func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			return len(s.got) >= n || len(s.got) > seen || s.ended
		})
		s.mu.Lock()
		if len(s.got) >= n {
			out := slices.Clone(s.got[:n])
			s.got = s.got[n:]
			s.mu.Unlock()
			return out
		}
		got, err, ended := len(s.got), s.err, s.ended
		s.mu.Unlock()
		if ended {
			t.Fatalf("the stream of Consume ended with %v after %d of %d deliveries", err, got, n)
		}
		if !moved {
			t.Fatalf("the stream of Consume got %d of %d deliveries, and no delivery for %s", got, n, consumePatience)
		}
		seen = got
	}
}

// quiet checks that the stream gets no delivery for consumeQuiet.
func (s *consumeStream) quiet(t *testing.T) {
	t.Helper()
	procrunner.AssertQuietFor(t, consumeQuiet, "the stream of Consume got a delivery, want none", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.got) == 0
	})
}

// end waits for the end of the stream, and returns the error that ended it.
func (s *consumeStream) end(t *testing.T) error {
	t.Helper()
	ended := procrunner.Until(consumePatience, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.ended
	})
	if !ended {
		t.Fatalf("the stream of Consume did not end in %s", consumePatience)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// lease names the target and the partition of a receipt.
type lease struct {
	target string
	tenant *osmiav1.TenantKey
}

// settleAction is one settlement, CANCEL, or extension of a receipt, which
// settleReasons sends in a request of its own.
type settleAction struct {
	// kind is "ACK", "NAK", "TERM", "CANCEL", or "EXTEND".
	kind    string
	receipt string
	delay   *durationpb.Duration
	reason  string
	// on is the lease of the receipt when the test names it, and nil for
	// the lease that a stream of Consume of the client received. scheduled
	// says that an EXTEND extends a scheduled event, not a delivery.
	on        *lease
	scheduled bool
}

func ackAction(receipt string) *settleAction { return &settleAction{kind: "ACK", receipt: receipt} }

func nakAction(receipt string, delay *durationpb.Duration, reason string) *settleAction {
	return &settleAction{kind: "NAK", receipt: receipt, delay: delay, reason: reason}
}

func termAction(receipt, reason string) *settleAction {
	return &settleAction{kind: "TERM", receipt: receipt, reason: reason}
}

func extendAction(receipt string) *settleAction {
	return &settleAction{kind: "EXTEND", receipt: receipt}
}

// cancelAction returns the CANCEL of the scheduled event of the receipt, of
// the Stream or the Queue target, with the tenant.
func cancelAction(receipt, target, tenant string) *settleAction {
	return &settleAction{kind: "CANCEL", receipt: receipt, on: &lease{target: target, tenant: tenantKey(tenant)}}
}

// extendScheduled returns the extension of the scheduled event of the
// receipt, of the Stream or the Queue target, with the tenant.
func extendScheduled(receipt, target, tenant string) *settleAction {
	return &settleAction{kind: "EXTEND", receipt: receipt, on: &lease{target: target, tenant: tenantKey(tenant)}, scheduled: true}
}

// onLease returns a with the lease of the target and the tenant, for a
// receipt that no stream of Consume of the client received.
func (a *settleAction) onLease(target, tenant string) *settleAction {
	a.on = &lease{target: target, tenant: tenantKey(tenant)}
	return a
}

// settleReasons sends each action in a request of its own, and returns the
// reason of the failure of each, or "" for an action that took effect: an
// ACK, a NAK, a TERM, or a CANCEL in a batch of the partition of its
// receipt, which names the target, and an EXTEND with Extend.
func (c *client) settleReasons(t *testing.T, actions ...*settleAction) []string {
	t.Helper()
	out := make([]string, len(actions))
	for i, a := range actions {
		l := a.on
		if l == nil {
			v, ok := c.leases.Load(a.receipt)
			if !ok {
				t.Fatalf("the action %d names a receipt that no stream of Consume of the client received; name its lease", i)
			}
			got := v.(lease)
			l = &got
		}
		var err error
		switch a.kind {
		case "EXTEND":
			req := &osmiav1.ExtendRequest{Tenant: l.tenant, Receipt: a.receipt, Target: &osmiav1.ExtendRequest_Delivery{Delivery: l.target}}
			if a.scheduled {
				req.Target = &osmiav1.ExtendRequest_Scheduled{Scheduled: l.target}
			}
			_, err = c.db.Extend(t.Context(), req)
		case "CANCEL":
			_, err = c.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: l.tenant, Steps: []*osmiav1.SqlStep{sqlStep("CANCEL ON "+l.target+" RECEIPT $p1", stringValue(a.receipt))}})
		default:
			sql, params := a.kind+" ON "+l.target+" $p1", []*osmiav1.Value{stringValue(a.receipt)}
			if a.delay != nil {
				sql += " DELAY $p2"
				params = append(params, intervalValue(a.delay.GetSeconds(), a.delay.GetNanos()))
			}
			if a.reason != "" {
				sql += fmt.Sprintf(" REASON $p%d", len(params)+1)
				params = append(params, stringValue(a.reason))
			}
			_, err = c.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: l.tenant, Steps: []*osmiav1.SqlStep{sqlStep(sql, params...)}})
		}
		if err != nil {
			out[i] = outcomeOf(t, a.kind, nil, err).reason
		}
	}
	return out
}

// settleOK sends the actions as settleReasons does, and fails the test
// unless each takes effect.
func (c *client) settleOK(t *testing.T, actions ...*settleAction) {
	t.Helper()
	for i, r := range c.settleReasons(t, actions...) {
		if r != "" {
			t.Fatalf("the action %d, %s, failed with %s, want success", i, actions[i].kind, r)
		}
	}
}

// consumeScenario is the scenario of a test of Consume: the gRPC entry point,
// and the configurations cfg.
func consumeScenario(cfg ConfigAxis, run func(t *testing.T, cl *client)) scenario {
	return scenario{
		entry:  GRPCOnly("Consume requires bidirectional streaming over gRPC"),
		config: cfg,
		send:   BatchOnly("the tests of Consume send their transactions as batches; the send mode does not change a delivery"),
		run: func(t *testing.T, c combination) {
			run(t, newClient(t, startIn(t, c.configuration), c.entryPoint))
		},
	}
}

// consumeClockScenario is like consumeScenario with a stopped clock that the
// test advances on every configuration (via AdvanceClock on --in-memory and
// os_clock on disk).
func consumeClockScenario(run func(t *testing.T, cl *client, advance func(time.Duration) time.Time)) scenario {
	return scenario{
		entry:  GRPCOnly("Consume requires bidirectional streaming over gRPC"),
		config: AllConfigs(),
		send:   BatchOnly("the tests of Consume send their transactions as batches; the send mode does not change a delivery"),
		run: func(t *testing.T, c combination) {
			s, _, adv := startClockControlledIn(t, c.configuration)
			run(t, newClient(t, s, c.entryPoint), adv)
		},
	}
}

// A worker that subscribes and sends credits receives the events of its
// Consumer that become visible after the Consumer was created, with their
// parts and a receipt. An ACK completes an event, so it does not come again.
func TestConsumeDeliversTheEventsAndAckCompletesThem(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"))
		cl.batch(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('before', X'00')"))
		cl.execDDL(t, sqlStep("CREATE CONSUMER w ON jobs WITH (ack_wait = '10 seconds')"))
		cl.batch(t,
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('a.b', X'01') ORDERING KEY 'k' HEADERS MAP['h' => 'v']"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('c', X'02')"),
		)
		cs := cl.consume(t, "w")
		cs.credit(t, 2)
		got := cs.take(t, 2)
		first, second := got[0], got[1]
		if typeOf(first) != "a.b" || string(payloadOf(first)) != "\x01" || first.GetHeaders()["h"] != "v" || first.GetOrderingKey() != "k" {
			t.Errorf("the first delivery = %v, want the event of the TYPE a.b", first)
		}
		if typeOf(second) != "c" || second.GetOrderingKey() != "" {
			t.Errorf("the second delivery = %v, want the event of the TYPE c", second)
		}
		for _, m := range got {
			if m.GetDeliverCount() != 1 || m.GetReceipt() == "" || m.GetAckWait().AsDuration() != 10*time.Second || m.GetTenant().GetId() != "" || m.GetEventId() == "" {
				t.Errorf("a delivery = %v, want the first delivery with a receipt and the ack_wait of 10 seconds", m)
			}
		}
		if first.GetSeq() >= second.GetSeq() {
			t.Errorf("the deliveries have the seq %d and %d, want them in the order of the events", first.GetSeq(), second.GetSeq())
		}
		cl.settleOK(t, ackAction(first.GetReceipt()), ackAction(second.GetReceipt()))
		if got := cl.settleReasons(t, ackAction(first.GetReceipt())); got[0] != "RECEIPT_INVALID" {
			t.Errorf("a second ACK of a receipt = %s, want RECEIPT_INVALID", got[0])
		}
		cs.credit(t, 1)
		cs.quiet(t)
	}))
}

// emitN emits n events of the TYPE typ, with the tenant ID tenant or no
// tenant for "", to the Stream stream, in one transaction.
func (c *client) emitN(t *testing.T, tenant, stream, typ string, n int) {
	t.Helper()
	steps := make([]*osmiav1.SqlStep, n)
	for i := range steps {
		steps[i] = sqlStep(fmt.Sprintf("EMIT INTO %s (type, payload) VALUES ('%s', X'%02x')", stream, typ, i%256))
	}
	c.batchIn(t, tenant, steps...)
}

// deliveredValue returns the value of the column name of the delivery m,
// or nil when m has no such column.
func deliveredValue(m *osmiav1.DeliveredMessage, name string) *osmiav1.Value {
	for i, c := range m.GetColumns() {
		if c.GetName() == name {
			return m.GetValues()[i]
		}
	}
	return nil
}

// typeOf returns the value of the column type of the delivery m.
func typeOf(m *osmiav1.DeliveredMessage) string {
	return deliveredValue(m, "type").GetStringValue()
}

// payloadOf returns the value of the column payload of the delivery m.
func payloadOf(m *osmiav1.DeliveredMessage) []byte {
	return deliveredValue(m, "payload").GetBytesValue()
}

// eventTypes returns the column type of each delivery.
func eventTypes(ms []*osmiav1.DeliveredMessage) []string {
	out := make([]string, len(ms))
	for i, m := range ms {
		out[i] = typeOf(m)
	}
	return out
}

// failsWith checks that err is the error of the gRPC code code and the
// reason reason.
func failsWith(t *testing.T, what string, err error, code connect.Code, reason string) {
	t.Helper()
	if err == nil {
		t.Errorf("%s ended with no error, want %s with %s", what, code, reason)
		return
	}
	got := outcomeOf(t, what, nil, err)
	if got.code != code || got.reason != reason {
		t.Errorf("%s = %+v, want %s with %s", what, got, code, reason)
	}
}

// A stream of Consume begins with SubscribeInit, which names a Consumer that
// exists. A first message of another kind, a second SubscribeInit, and a
// message with no action end the stream with INVALID_REQUEST. A Consumer
// that does not exist ends it with OBJECT_NOT_FOUND.
func TestConsumeRefusesAStreamThatBreaksItsForm(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"))
		credit := &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 1}}}
		first := cl.openConsume(t)
		first.send(t, credit)
		failsWith(t, "a stream that begins with PullCredit", first.end(t), connect.CodeInvalidArgument, "INVALID_REQUEST")

		second := cl.consume(t, "w")
		second.send(t, &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "w"}}})
		failsWith(t, "a stream with two SubscribeInit", second.end(t), connect.CodeInvalidArgument, "INVALID_REQUEST")

		empty := cl.consume(t, "w")
		empty.send(t, &osmiav1.ConsumeRequest{})
		failsWith(t, "a stream with a message with no action", empty.end(t), connect.CodeInvalidArgument, "INVALID_REQUEST")

		missing := cl.consume(t, "nope")
		err := missing.end(t)
		if err == nil {
			t.Fatal("a stream of a Consumer that does not exist ended with no error")
		}
		if got := outcomeOf(t, "Consume", nil, err); got.code != connect.CodeNotFound || got.reason != "OBJECT_NOT_FOUND" || got.metadata["objectType"] != "CONSUMER" || got.metadata["objectName"] != "public.nope" {
			t.Errorf("a stream of a Consumer that does not exist = %+v, want OBJECT_NOT_FOUND of the consumer public.nope", got)
		}
	}))
}

// A Consumer with START AT LATEST takes the events that become visible
// after it is created, one with EARLIEST every event that the Stream keeps,
// and one with a time the events whose _visible_at is at that time or after
// it. A Consumer takes every event of its Stream.
func TestAConsumerTakesTheEventsFromItsStart(t *testing.T) {
	parallel(t)
	runScenario(t, consumeClockScenario(func(t *testing.T, cl *client, adv func(time.Duration) time.Time) {
		cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
		cl.batch(t, sqlStep("EMIT INTO ev (type, payload) VALUES ('old', X'00')"))
		mid := adv(time.Hour)
		cl.batch(t, sqlStep("EMIT INTO ev (type, payload) VALUES ('mid', X'00')"))
		cl.execDDL(t,
			sqlStep("CREATE CONSUMER latest ON ev"),
			sqlStep("CREATE CONSUMER earliest ON ev START AT EARLIEST"),
			sqlStep("CREATE CONSUMER since ON ev START AT TIMESTAMP '"+mid.UTC().Truncate(time.Second).Format(time.RFC3339)+"'"),
		)
		cl.batch(t,
			sqlStep("EMIT INTO ev (type, payload) VALUES ('new', X'00')"),
			sqlStep("EMIT INTO ev (type, payload) VALUES ('email', X'00')"),
			sqlStep("EMIT INTO ev (type, payload) VALUES ('email.send', X'00')"),
			sqlStep("EMIT INTO ev (type, payload) VALUES ('email.send.welcome', X'00')"),
		)
		for _, c := range []struct {
			name string
			want []string
		}{
			{"latest", []string{"new", "email", "email.send", "email.send.welcome"}},
			{"earliest", []string{"old", "mid", "new", "email", "email.send", "email.send.welcome"}},
			{"since", []string{"mid", "new", "email", "email.send", "email.send.welcome"}},
		} {
			cs := cl.consume(t, c.name)
			cs.credit(t, uint32(len(c.want)+1))
			if got := eventTypes(cs.take(t, len(c.want))); !slices.Equal(got, c.want) {
				t.Errorf("the Consumer %s got the events %q, want %q", c.name, got, c.want)
			}
			cs.quiet(t)
		}
	}))
}

// The workers of one Consumer share its events by their credits: each gets
// as many events as it gave credits. A credit of one gets an event from any
// shard that has one.
func TestTheWorkersOfAConsumerShareItsEventsByTheirCredits(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents), sqlStep("CREATE CONSUMER w ON jobs"))
		tenants := probeDistinctTenants(t, cl.srv, cl, 4)
		for _, tn := range tenants {
			cl.emitN(t, tn, "jobs", "of."+tn, 2)
		}
		one, two := cl.consume(t, "w"), cl.consume(t, "w")
		one.credit(t, 3)
		two.credit(t, 5)
		got := append(one.take(t, 3), two.take(t, 5)...)
		one.quiet(t)
		two.quiet(t)
		count := map[string]int{}
		for _, m := range got {
			count[typeOf(m)]++
		}
		if len(count) != 4 {
			t.Errorf("the workers got the events %v, want the 8 events of the shards", count)
		}
		for i := range 2 {
			if m := cl.consume(t, "w"); true {
				m.credit(t, 1)
				m.quiet(t)
				_ = i
			}
		}
	}))
}

// The tenants of one Data Shard get their events in turn: while two tenants
// have events to deliver, the numbers of their deliveries differ by one at
// most. Within a tenant, the events come in the order in which they became
// visible.
func TestTheTenantsOfAShardGetTheirEventsInTurn(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents), sqlStep("CREATE CONSUMER w ON jobs WITH (max_inflight_per_tenant = 100)"))
		ts := probeSameShardTenants(t, cl.srv, cl, 3)
		cl.emitN(t, ts[0], "jobs", ts[0], 12)
		cl.emitN(t, ts[1], "jobs", ts[1], 6)
		cl.emitN(t, ts[2], "jobs", ts[2], 3)
		cs := cl.consume(t, "w")
		count := map[string]int{}
		last := map[string]uint64{}
		for range 21 {
			cs.credit(t, 1)
			m := cs.next(t)
			count[m.GetTenant().GetId()]++
			if m.GetSeq() <= last[m.GetTenant().GetId()] {
				t.Errorf("the tenant %s got seq %d after %d", m.GetTenant(), m.GetSeq(), last[m.GetTenant().GetId()])
			}
			last[m.GetTenant().GetId()] = m.GetSeq()
			var open []int
			for i, tn := range ts {
				if count[tn] < []int{12, 6, 3}[i] {
					open = append(open, count[tn])
				}
			}
			if len(open) > 1 && slices.Max(open)-slices.Min(open) > 1 {
				t.Fatalf("the tenants with events to deliver have %v deliveries, want a difference of 1 at most", open)
			}
		}
		if count[ts[0]] != 12 || count[ts[1]] != 6 || count[ts[2]] != 3 {
			t.Errorf("the tenants got %v deliveries, want all their events", count)
		}
	}))
}

// max_inflight_per_tenant bounds the events of a tenant in delivery or
// waiting for a redelivery: a further event waits until one settles. It
// does not bound the events of the other tenants.
func TestMaxInflightPerTenantBoundsTheEventsOfATenantInProcess(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents), sqlStep("CREATE CONSUMER w ON jobs WITH (max_inflight_per_tenant = 2)"))
		ts := probeDistinctTenants(t, cl.srv, cl, 2)
		tn := ts[0]
		cl.emitN(t, tn, "jobs", "t", 3)
		cl.emitN(t, ts[1], "jobs", "other", 2)
		cs := cl.consume(t, "w")
		cs.credit(t, 10)
		got := cs.take(t, 4)
		cs.quiet(t)
		var tenant []*osmiav1.DeliveredMessage
		for _, m := range got {
			if m.GetTenant().GetId() == tn {
				tenant = append(tenant, m)
			}
		}
		if len(tenant) != 2 {
			t.Fatalf("the tenant got %d events in process, want 2", len(tenant))
		}
		cl.settleOK(t, nakAction(tenant[0].GetReceipt(), durationpb.New(time.Hour), ""))
		cs.quiet(t)
		cl.settleOK(t, ackAction(tenant[1].GetReceipt()))
		if m := cs.next(t); m.GetTenant().GetId() != tn || m.GetDeliverCount() != 1 {
			t.Errorf("after an ACK, the stream got %v, want the third event of the tenant", m)
		}
	}))
}

// The events of one ordering key are in process one at a time, in the order
// in which they became visible. A NAK holds the key, and a move to the DLQ
// lets the next event of the key go. The events of other keys go on.
func TestTheEventsOfAnOrderingKeyAreInProcessOneAtATime(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"))
		cl.batch(t,
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('k1.a', X'') ORDERING KEY 'k1'"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('k1.b', X'') ORDERING KEY 'k1'"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('k2.a', X'') ORDERING KEY 'k2'"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('none', X'')"),
		)
		cs := cl.consume(t, "w")
		cs.credit(t, 10)
		got := cs.take(t, 3)
		if !slices.Equal(eventTypes(got), []string{"k1.a", "k2.a", "none"}) {
			t.Fatalf("the stream got %q, want the first event of each key and the event with no key", eventTypes(got))
		}
		cs.quiet(t)
		cl.settleOK(t, nakAction(got[0].GetReceipt(), durationpb.New(0), "again"))
		again := cs.next(t)
		if typeOf(again) != "k1.a" || again.GetDeliverCount() != 2 {
			t.Fatalf("after a NAK, the stream got %v, want k1.a again", again)
		}
		cs.quiet(t)
		cl.settleOK(t, termAction(again.GetReceipt(), "give up"))
		if m := cs.next(t); typeOf(m) != "k1.b" {
			t.Errorf("after a TERM, the stream got %q, want k1.b", typeOf(m))
		}
	}))
}

// A delivery whose ack_wait passes comes again after the backoff of
// retry_delay_min, with a new receipt.
// A settlement with the receipt of the delivery that expired fails with
// RECEIPT_INVALID. A worker that ends its stream leaves its deliveries in
// process until their ack_wait passes.
func TestAnExpiredDeliveryComesAgainAndItsReceiptIsInvalid(t *testing.T) {
	parallel(t)
	runScenario(t, consumeClockScenario(func(t *testing.T, cl *client, adv func(time.Duration) time.Time) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs WITH (ack_wait = '10 seconds', max_deliver = 3)"))
		cl.batch(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('e', X'')"))
		gone := cl.consume(t, "w")
		gone.credit(t, 1)
		first := gone.next(t)
		gone.close(t)
		cs := cl.consume(t, "w")
		cs.credit(t, 10)
		cs.quiet(t)
		adv(9 * time.Second)
		cs.quiet(t)
		adv(time.Second)
		cs.quiet(t)
		adv(1250 * time.Millisecond)
		second := cs.next(t)
		if second.GetDeliverCount() != 2 || second.GetReceipt() == first.GetReceipt() || second.GetEventId() != first.GetEventId() {
			t.Fatalf("after ack_wait, the stream got %v, want the second delivery of %v", second, first)
		}
		if got := cl.settleReasons(t, ackAction(first.GetReceipt()), extendAction(first.GetReceipt())); !slices.Equal(got, []string{"RECEIPT_INVALID", "RECEIPT_INVALID"}) {
			t.Errorf("the settlements of an expired delivery = %q, want RECEIPT_INVALID", got)
		}
		adv(10 * time.Second)
		cs.quiet(t)
		adv(2500 * time.Millisecond)
		third := cs.next(t)
		adv(10 * time.Second)
		cs.quiet(t)
		if got := cl.settleReasons(t, ackAction(third.GetReceipt())); got[0] != "RECEIPT_INVALID" {
			t.Errorf("an ACK after the last delivery expired = %s, want RECEIPT_INVALID", got[0])
		}
	}))
}

// A NAK with a delay makes the event come again after the delay. A NAK with
// no delay waits from retry_delay_min, doubled with each delivery up to
// retry_delay_max, with a jitter of a quarter of the wait around it.
func TestANakDelaysTheRedelivery(t *testing.T) {
	parallel(t)
	runScenario(t, consumeClockScenario(func(t *testing.T, cl *client, adv func(time.Duration) time.Time) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs WITH (retry_delay_min = '4 seconds', retry_delay_max = '8 seconds', max_deliver = 10)"))
		cl.batch(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('e', X'')"))
		cs := cl.consume(t, "w")
		cs.credit(t, 10)
		m := cs.next(t)
		for _, w := range []struct{ lo, hi time.Duration }{
			{4 * time.Second, 5 * time.Second},
			{6 * time.Second, 8 * time.Second},
			{6 * time.Second, 8 * time.Second},
		} {
			cl.settleOK(t, nakAction(m.GetReceipt(), nil, ""))
			adv(w.lo - time.Millisecond)
			cs.quiet(t)
			adv(w.hi - w.lo + time.Millisecond)
			m = cs.next(t)
		}
		cl.settleOK(t, nakAction(m.GetReceipt(), durationpb.New(20*time.Second), ""))
		adv(19 * time.Second)
		cs.quiet(t)
		adv(time.Second)
		_ = cs.next(t)
	}))
}

// The ack_wait of a delivery is the one of the Consumer when it delivered
// the event: ALTER CONSUMER changes the deliveries after it. EXTEND moves
// the deadline by the ack_wait of the delivery from the time of the EXTEND,
// as often as a worker asks.
func TestTheAckWaitOfADeliveryIsTheOneOfItsDelivery(t *testing.T) {
	parallel(t)
	runScenario(t, consumeClockScenario(func(t *testing.T, cl *client, adv func(time.Duration) time.Time) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs WITH (ack_wait = '10 seconds')"))
		cl.batch(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('e', X'')"))
		cs := cl.consume(t, "w")
		cs.credit(t, 10)
		first := cs.next(t)
		cl.execDDL(t, sqlStep("ALTER CONSUMER w SET (ack_wait = '1 minute')"))
		adv(8 * time.Second)
		cl.settleOK(t, extendAction(first.GetReceipt()))
		adv(8 * time.Second)
		cl.settleOK(t, extendAction(first.GetReceipt()))
		adv(9 * time.Second)
		cs.quiet(t)
		adv(2 * time.Second)
		cs.quiet(t)
		adv(1250 * time.Millisecond)
		second := cs.next(t)
		if second.GetAckWait().AsDuration() != time.Minute || second.GetDeliverCount() != 2 {
			t.Errorf("the delivery after the ALTER = %v, want the ack_wait of 1 minute", second)
		}
	}))
}

// A delivery that reaches max_deliver with a NAK or an expiry moves to the
// DLQ, and comes no more.
func TestADeliveryThatReachesMaxDeliverComesNoMore(t *testing.T) {
	parallel(t)
	runScenario(t, consumeClockScenario(func(t *testing.T, cl *client, adv func(time.Duration) time.Time) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs WITH (ack_wait = '10 seconds', max_deliver = 2)"))
		cl.batch(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('nak', X'')"), sqlStep("EMIT INTO jobs (type, payload) VALUES ('expire', X'')"))
		cs := cl.consume(t, "w")
		cs.credit(t, 10)
		for _, m := range cs.take(t, 2) {
			if typeOf(m) == "nak" {
				cl.settleOK(t, nakAction(m.GetReceipt(), durationpb.New(0), ""))
			}
		}
		again := cs.next(t)
		cl.settleOK(t, nakAction(again.GetReceipt(), durationpb.New(0), ""))
		adv(10 * time.Second)
		cs.quiet(t)
		// The expired delivery waits for the backoff of retry_delay_min, 1
		// second, with a jitter of a quarter of it.
		adv(1250 * time.Millisecond)
		last := cs.next(t)
		if typeOf(last) != "expire" || last.GetDeliverCount() != 2 {
			t.Fatalf("after ack_wait, the stream got %v, want the second delivery of expire", last)
		}
		adv(10 * time.Second)
		cs.quiet(t)
	}))
}

// Extend of the receipt of a scheduled event of VISIBLE AFTER moves its
// visible_at to the time of the Extend plus its period, both for a global
// Stream and for a Stream with TENANT KEY. Extend of a scheduled receipt of
// a tenant on a global target without a tenant fails with TENANT_MISMATCH.
// An event of VISIBLE AT has no period, so Extend of its receipt fails with
// RECEIPT_INVALID. CANCEL ON the Stream with the receipt deletes the event.
// A receipt of a scheduled event does not settle, and the extension of a
// delivery does not take it.
func TestExtendAndCancelOfScheduledEvents(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test sends its transactions as batches"),
		run: func(t *testing.T, c combination) {
			s, now, adv := startClockControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON ev"),
				sqlStep("CREATE STREAM tev "+tenantEvents))
			res := cl.sendNotRecorded(t, inTenant("",
				sqlStep("EMIT INTO ev (type, payload) VALUES ('after', X'') VISIBLE AFTER INTERVAL '10 seconds' RETURNING _receipt"),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('at', X'') VISIBLE AT $p1 RETURNING _receipt", timestampValue(now.Add(time.Hour).Unix(), 0)),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('cancel', X'') VISIBLE AFTER INTERVAL '10 seconds' RETURNING _receipt"),
			)).GetResults()
			after, at, cancel := receiptOf(t, res[0]).GetStringValue(), receiptOf(t, res[1]).GetStringValue(), receiptOf(t, res[2]).GetStringValue()
			tres := cl.sendNotRecorded(t, inTenant("acme",
				sqlStep("EMIT INTO tev (type, payload) VALUES ('tafter', X'') VISIBLE AFTER INTERVAL '10 seconds' RETURNING _receipt"),
			)).GetResults()
			ofAcme := receiptOf(t, tres[0]).GetStringValue()
			checkFailure(t, "Extend of a scheduled receipt of a tenant without a tenant",
				cl.extend(t, &osmiav1.ExtendRequest{Receipt: ofAcme, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "ev"}}),
				failure{connect.CodeInvalidArgument, "TENANT_MISMATCH", map[string]string{}})
			adv(5 * time.Second)
			got := cl.settleReasons(t, extendScheduled(after, "ev", ""), extendScheduled(ofAcme, "public.tev", "acme"), extendScheduled(at, "ev", ""), cancelAction(cancel, "ev", ""),
				ackAction(after).onLease("w", ""), nakAction(at, nil, "").onLease("w", ""), extendAction(after).onLease("w", ""))
			if want := []string{"", "", "RECEIPT_INVALID", "", "RECEIPT_INVALID", "RECEIPT_INVALID", "RECEIPT_INVALID"}; !slices.Equal(got, want) {
				t.Errorf("the leases of the scheduled events = %q, want %q", got, want)
			}
			adv(6 * time.Second)
			cl.checkTx(t, "", "SELECT type FROM ev ORDER BY _seq", []*osmiav1.Column{{Name: "type", Type: "Nullable(STRING)"}}, nil, true)
			cl.checkTx(t, "acme", "SELECT type FROM tev ORDER BY _seq", []*osmiav1.Column{{Name: "type", Type: "Nullable(STRING)"}}, nil, true)
			adv(5 * time.Second)
			checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY _seq", []*osmiav1.Column{{Name: "type", Type: "Nullable(STRING)"}}, typeRows("after"))
			checkAfterAdvance(t, c.configuration, cl, "acme", "SELECT type FROM tev ORDER BY _seq", typeRows("tafter"))
			if got := cl.settleReasons(t, extendScheduled(after, "ev", ""), extendScheduled(ofAcme, "public.tev", "acme"), cancelAction(cancel, "ev", "")); !slices.Equal(got, []string{"RECEIPT_INVALID", "RECEIPT_INVALID", "RECEIPT_INVALID"}) {
				t.Errorf("Extend and CANCEL of an event that is visible or canceled = %q, want RECEIPT_INVALID", got)
			}
		},
	})
}

// Extend checks the request and its target before its receipt. An empty
// receipt fails with INVALID_VALUE, and a request with no target with
// INVALID_REQUEST. A target that is no Consumer and no Queue for a
// delivery, or no Stream and no Queue for a scheduled event, fails with
// OBJECT_NOT_FOUND, and a tenant that is not in the partition of the
// target with INVALID_REQUEST: a tenant of its tenant type for a target
// with TENANT KEY, and none for a global typed target. Then a string that
// is not a receipt fails with RECEIPT_INVALID.
func TestExtendRefusesARequestThatBreaksItsForm(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the scenario sends DDL alone"),
		run: func(t *testing.T, c combination) {
			cl := newClient(t, startIn(t, c.configuration), c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createTKInt64), sqlStep("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON s"),
				sqlStep("CREATE QUEUE tq (ws tk_string, a INT64) TENANT KEY (ws)"), sqlStep("CREATE QUEUE gq (a INT64)"), sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			delivery := func(target string) *osmiav1.ExtendRequest_Delivery {
				return &osmiav1.ExtendRequest_Delivery{Delivery: target}
			}
			scheduled := func(target string) *osmiav1.ExtendRequest_Scheduled {
				return &osmiav1.ExtendRequest_Scheduled{Scheduled: target}
			}
			for _, tc := range []struct {
				name     string
				req      *osmiav1.ExtendRequest
				code     connect.Code
				want     string
				metadata map[string]string
			}{
				{"no field", &osmiav1.ExtendRequest{}, connect.CodeInvalidArgument, "INVALID_VALUE", nil},
				{"an empty receipt", &osmiav1.ExtendRequest{Target: delivery("w")}, connect.CodeInvalidArgument, "INVALID_VALUE", nil},
				{"no target", &osmiav1.ExtendRequest{Receipt: "x"}, connect.CodeInvalidArgument, "INVALID_REQUEST", nil},
				{"a delivery of no object", &osmiav1.ExtendRequest{Receipt: "x", Target: delivery("missing")}, connect.CodeNotFound, "OBJECT_NOT_FOUND", nil},
				{"a delivery of a Stream", &osmiav1.ExtendRequest{Receipt: "x", Target: delivery("s")}, connect.CodeNotFound, "OBJECT_NOT_FOUND", nil},
				{"a delivery of a table", &osmiav1.ExtendRequest{Receipt: "x", Target: delivery("t")}, connect.CodeNotFound, "OBJECT_NOT_FOUND", nil},
				{"a scheduled event of a Consumer", &osmiav1.ExtendRequest{Receipt: "x", Target: scheduled("w")}, connect.CodeNotFound, "OBJECT_NOT_FOUND", nil},
				{"a Queue with TENANT KEY without a tenant", &osmiav1.ExtendRequest{Receipt: "x", Target: delivery("tq")}, connect.CodeInvalidArgument, "INVALID_REQUEST", nil},
				{"a Queue with TENANT KEY with another tenant type", &osmiav1.ExtendRequest{Tenant: tenantKey(ofType("tk_int64", "1")), Receipt: "x", Target: scheduled("tq")}, connect.CodeInvalidArgument, "INVALID_REQUEST", nil},
				{"a global Queue with a tenant", &osmiav1.ExtendRequest{Tenant: tenantKey("acme"), Receipt: "x", Target: delivery("gq")}, connect.CodeInvalidArgument, "INVALID_REQUEST", nil},
				{"a string that is no receipt", &osmiav1.ExtendRequest{Receipt: "x", Target: delivery("w")}, connect.CodeFailedPrecondition, "RECEIPT_INVALID", map[string]string{"objectType": "CONSUMER", "objectName": "public.w"}},
				{"a string that is no receipt on a Queue", &osmiav1.ExtendRequest{Tenant: tenantKey("acme"), Receipt: "x", Target: delivery("public.tq")}, connect.CodeFailedPrecondition, "RECEIPT_INVALID", map[string]string{"objectType": "QUEUE", "objectName": "public.tq"}},
				{"a string that is no receipt of a scheduled event", &osmiav1.ExtendRequest{Receipt: "x", Target: scheduled("gq")}, connect.CodeFailedPrecondition, "RECEIPT_INVALID", map[string]string{"objectType": "QUEUE", "objectName": "public.gq"}},
			} {
				got := cl.extend(t, tc.req)
				if got.code != tc.code || got.reason != tc.want {
					t.Errorf("Extend with %s = %+v, want %s", tc.name, got, tc.want)
				}
				if tc.metadata != nil && !maps.Equal(got.metadata, tc.metadata) {
					t.Errorf("Extend with %s metadata = %v, want %v", tc.name, got.metadata, tc.metadata)
				}
			}
			if got := cl.settleReasons(t, ackAction("not a receipt").onLease("w", ""), cancelAction("", "s", "")); !slices.Equal(got, []string{"RECEIPT_INVALID", "RECEIPT_INVALID"}) {
				t.Errorf("an ACK and a CANCEL of strings that are no receipts = %q, want RECEIPT_INVALID", got)
			}
		},
	})
}

// TRUNCATE STREAM, PURGE TENANT, and DROP CONSUMER end the deliveries of the
// events that they delete: their receipts are no longer valid, and the
// events come no more.
func TestTheDeletionOfAnEventEndsItsDelivery(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents), sqlStep("CREATE CONSUMER w ON jobs"))
		ts := probeDistinctTenants(t, cl.srv, cl, 3)
		cl.emitN(t, ts[2], "jobs", "kept", 2)
		cl.emitN(t, ts[0], "jobs", "truncated", 2)
		cl.emitN(t, ts[1], "jobs", "purged", 2)
		cs := cl.consume(t, "w")
		cs.credit(t, 3)
		got := cs.take(t, 3)
		byType := map[string]string{}
		for _, m := range got {
			byType[typeOf(m)] = m.GetReceipt()
		}
		if len(byType) != 3 {
			t.Fatalf("the stream got %q, want one event of each tenant", eventTypes(got))
		}
		cl.batchIn(t, ts[0], sqlStep("TRUNCATE STREAM jobs"))
		cl.batchIn(t, ts[1], sqlStep("PURGE TENANT FORCE"))
		if r := cl.settleReasons(t, ackAction(byType["truncated"]), ackAction(byType["purged"])); !slices.Equal(r, []string{"RECEIPT_INVALID", "RECEIPT_INVALID"}) {
			t.Errorf("ACK after TRUNCATE STREAM and PURGE TENANT = %q, want RECEIPT_INVALID", r)
		}
		cs.credit(t, 10)
		if m := cs.next(t); typeOf(m) != "kept" {
			t.Errorf("after the deletions, the stream got %q, want only the events of the tenant that kept them", typeOf(m))
		}
		cs.quiet(t)
		cl.execDDL(t, sqlStep("DROP CONSUMER w"), sqlStep("CREATE CONSUMER w ON jobs"))
		if r := cl.settleReasons(t, ackAction(byType["kept"])); r[0] != "RECEIPT_INVALID" {
			t.Errorf("ACK after DROP CONSUMER on a new Consumer of its name = %s, want RECEIPT_INVALID", r[0])
		}
	}))
}

// SIGTERM ends the streams of Consume with LEADER_UNAVAILABLE after the other
// requests in progress, and the server exits at once with the code 0.
func TestSIGTERMEndsTheStreamsOfConsume(t *testing.T) {
	parallel(t)
	s := startServer(t)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"))
	cs := cl.consume(t, "w")
	cs.credit(t, 1)
	cs.quiet(t)
	start := osClock.Now()
	if err := s.p.proc.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM to osmia: %v", err)
	}
	failsWith(t, "the stream of Consume after SIGTERM", cs.end(t), connect.CodeUnavailable, "LEADER_UNAVAILABLE")
	if code := s.p.wait(t); code != 0 {
		t.Errorf("osmia exited with %d after SIGTERM, want 0", code)
	}
	if took := osClock.Now().Sub(start); took > 10*time.Second {
		t.Errorf("osmia took %s to stop with a stream of Consume, want less than the wait for the requests in progress", took)
	}
}

// A Consumer has at most 10,000 events of one shard in delivery or waiting
// for a redelivery, also with a max_inflight of 10,000: a further event waits
// without an error until one settles. A redelivery takes no new place, so a
// NAK at the limit still comes again. The Consumer has the longest
// ack_wait, so no delivery of the test goes back to waiting while the
// test takes the 10,000 deliveries, however long that takes.
func TestAConsumerHasAtMostTenThousandEventsInProcessOnAShard(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		const limit = 10_000
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs WITH (ack_wait = '1 hour', max_inflight = 10000)"), sqlStep("CREATE TABLE ids (id INT64, PRIMARY KEY (id))"))
		var sql strings.Builder
		sql.WriteString("INSERT INTO ids (id) VALUES ")
		for i := range limit + 1 {
			if i > 0 {
				sql.WriteString(", ")
			}
			fmt.Fprintf(&sql, "(%d)", i)
		}
		cl.batch(t, sqlStep(sql.String()))
		cl.batch(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('e', X'') FROM ids ORDER BY id"))
		cs := cl.consume(t, "w")
		cs.credit(t, limit+1)
		got := cs.take(t, limit)
		cs.quiet(t)
		cl.settleOK(t, nakAction(got[0].GetReceipt(), durationpb.New(0), ""))
		if m := cs.next(t); m.GetEventId() != got[0].GetEventId() || m.GetDeliverCount() != 2 {
			t.Fatalf("after a NAK at the limit, the stream got %v, want the event of the NAK again", m)
		}
		cs.credit(t, 1)
		cs.quiet(t)
		cl.settleOK(t, ackAction(got[1].GetReceipt()))
		if m := cs.next(t); m.GetDeliverCount() != 1 || m.GetSeq() <= got[limit-1].GetSeq() {
			t.Errorf("after an ACK at the limit, the stream got %v, want the event after the limit", m)
		}
	}))
}

// forgedReceipt returns a receipt with a valid checksum that the DB never
// issues: of the kind kind, naming the object obj, with the tenant ID
// tenant, or no tenant for "".
func forgedReceipt(kind byte, obj uint64, tenant string) string {
	b := []byte{1, kind}
	b = binary.BigEndian.AppendUint64(b, obj)
	b = append(b, make([]byte, 16)...)
	b = binary.BigEndian.AppendUint64(b, 0)
	b = binary.BigEndian.AppendUint64(b, 1)
	if tenant != "" {
		b = append(append(b, 1), tenant...)
	} else {
		b = append(b, 0)
	}
	b = binary.BigEndian.AppendUint32(b, crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli)))
	return base64.RawURLEncoding.EncodeToString(b)
}

// A settlement, a CANCEL, or an Extend with a receipt that the DB never
// issues, though its checksum is right, fails with RECEIPT_INVALID: a
// receipt of the object 0, and a receipt whose tenant ID breaks the rule of
// tenant IDs. The settlements of valid receipts around them take effect.
func TestAForgedReceiptFailsWithReceiptInvalid(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test sends its transactions as batches"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl, worker := newClient(t, s, c.entryPoint), newClient(t, s, entryGRPC)
			cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"))
			cl.batch(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('e', X'')"), sqlStep("EMIT INTO jobs (type, payload) VALUES ('e', X'')"))
			cs := worker.consume(t, "w")
			cs.credit(t, 2)
			ms := cs.take(t, 2)
			got := cl.settleReasons(t,
				ackAction(ms[0].GetReceipt()).onLease("w", ""),
				cancelAction(forgedReceipt(1, 0, ""), "jobs", ""),
				ackAction(forgedReceipt(2, 0, "")).onLease("w", ""),
				extendAction(forgedReceipt(2, 1, "a\x00b")).onLease("w", ""),
				extendAction(forgedReceipt(1, 1, "\x00")).onLease("w", ""),
				extendAction(forgedReceipt(2, 1, strings.Repeat("t", 129))).onLease("w", ""),
				ackAction(ms[1].GetReceipt()).onLease("w", ""),
			)
			if want := []string{"", "RECEIPT_INVALID", "RECEIPT_INVALID", "RECEIPT_INVALID", "RECEIPT_INVALID", "RECEIPT_INVALID", ""}; !slices.Equal(got, want) {
				t.Errorf("the leases of forged receipts among valid ACKs = %q, want %q", got, want)
			}
			if got := cl.settleReasons(t, ackAction(ms[0].GetReceipt()).onLease("w", "")); got[0] != "RECEIPT_INVALID" {
				t.Errorf("a second ACK of a receipt = %s, want RECEIPT_INVALID: the first took effect", got[0])
			}
		},
	})
}

// SIGTERM ends a stream of Consume that has not sent SubscribeInit yet with
// LEADER_UNAVAILABLE as soon as the other requests ended, and the server
// exits at once with the code 0.
func TestSIGTERMEndsAStreamOfConsumeBeforeItsSubscribeInit(t *testing.T) {
	parallel(t)
	s := startServer(t)
	cs := newClient(t, s, entryGRPC).openConsume(t)
	if err := cs.stream.SendHeaders(); err != nil {
		t.Fatalf("send the headers of a stream of Consume: %v", err)
	}
	// The server gets the headers of the stream on its own time, and shows
	// no sign of them.
	procrunner.WaitWallClockAdvance(t, consumeQuiet)
	start := osClock.Now()
	if err := s.p.proc.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM to osmia: %v", err)
	}
	failsWith(t, "a stream of Consume with no message after SIGTERM", cs.end(t), connect.CodeUnavailable, "LEADER_UNAVAILABLE")
	if code := s.p.wait(t); code != 0 {
		t.Errorf("osmia exited with %d after SIGTERM, want 0", code)
	}
	if took := osClock.Now().Sub(start); took > 10*time.Second {
		t.Errorf("osmia took %s to stop with a stream of Consume before its SubscribeInit, want less than the wait for the requests in progress", took)
	}
}

// Consume takes x-osmia-min-catalog-version: a version that the catalog has,
// such as the version of the CREATE CONSUMER, subscribes, and a version after
// the catalog, or a value that is not a version, ends the stream with
// INVALID_VALUE.
func TestConsumeTakesTheMinimumCatalogVersion(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		_, _, versions := cl.execTxWithHeaders(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs")}})
		if len(versions) != 1 {
			t.Fatalf("the DDL returned the catalog versions %q, want one", versions)
		}
		withVersion := func(v string) context.Context {
			ctx, info := connect.NewClientContext(t.Context())
			info.RequestHeader().Set(minCatalogVersionHeader, v)
			return ctx
		}
		cs := cl.openConsumeIn(t, withVersion(versions[0]))
		cs.send(t, &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "w"}}})
		cs.credit(t, 1)
		cl.batch(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('e', X'')"))
		if m := cs.next(t); typeOf(m) != "e" {
			t.Errorf("the stream with the catalog version of the DDL got %v, want the event", m)
		}
		for _, v := range []string{"abc", "18446744073709551615"} {
			bad := cl.openConsumeIn(t, withVersion(v))
			bad.send(t, &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "w"}}})
			failsWith(t, "a stream of Consume with x-osmia-min-catalog-version "+v, bad.end(t), connect.CodeInvalidArgument, "INVALID_VALUE")
		}
	}))
}

// Dropping a Consumer (directly with DROP CONSUMER or transitively with
// DROP STREAM ... CASCADE) ends active Consume streams subscribed to it with
// OBJECT_NOT_FOUND and consumer metadata. Recreating the Consumer with the
// same name delivers new events cleanly to newly connected streams.
func TestDropConsumerAndDropStreamCascadeEndActiveConsumeStreams(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume requires bidirectional streaming over gRPC"),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			admin := newClient(t, s, c.entryPoint)
			worker := newClient(t, s, c.entryPoint)

			// 1. DROP CONSUMER ends an active waiting Consume stream with OBJECT_NOT_FOUND.
			admin.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"))
			cs1 := worker.consume(t, "w")
			cs1.credit(t, 2)
			admin.batch(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('e1', X'01')"))
			m1 := cs1.next(t)
			if typeOf(m1) != "e1" || string(payloadOf(m1)) != "\x01" {
				t.Fatalf("first delivery = %v, want e1", m1)
			}
			worker.settleOK(t, ackAction(m1.GetReceipt()))

			admin.execDDL(t, sqlStep("DROP CONSUMER w"))
			wantError(t, "Consume stream after DROP CONSUMER", outcomeOf(t, "Consume stream after DROP CONSUMER", nil, cs1.end(t)),
				connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "CONSUMER", "objectName": "public.w"})

			// Recreate Consumer with the same name and verify clean delivery.
			admin.execDDL(t, sqlStep("CREATE CONSUMER w ON jobs"), sqlStep("CREATE CONSUMER w2 ON jobs"))
			cs2 := worker.consume(t, "w")
			cs2.credit(t, 2)
			cs3 := worker.consume(t, "w2")
			cs3.credit(t, 2)
			admin.batch(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('e2', X'02')"))
			m2 := cs2.next(t)
			m2b := cs3.next(t)
			if typeOf(m2) != "e2" || typeOf(m2b) != "e2" {
				t.Fatalf("deliveries after recreate = %v, %v, want e2", m2, m2b)
			}
			worker.settleOK(t, ackAction(m2.GetReceipt()), ackAction(m2b.GetReceipt()))

			// 2. DROP STREAM ... CASCADE ends all active waiting Consume streams on that Stream.
			admin.execDDL(t, sqlStep("DROP STREAM jobs CASCADE"))
			wantError(t, "Consume stream w after DROP STREAM CASCADE", outcomeOf(t, "Consume stream w after DROP STREAM CASCADE", nil, cs2.end(t)),
				connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "CONSUMER", "objectName": "public.w"})
			wantError(t, "Consume stream w2 after DROP STREAM CASCADE", outcomeOf(t, "Consume stream w2 after DROP STREAM CASCADE", nil, cs3.end(t)),
				connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "CONSUMER", "objectName": "public.w2"})

			// Recreate Stream and Consumer with the same names and verify clean delivery.
			admin.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"))
			cs4 := worker.consume(t, "w")
			cs4.credit(t, 1)
			admin.batch(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('e3', X'03')"))
			m3 := cs4.next(t)
			if typeOf(m3) != "e3" || string(payloadOf(m3)) != "\x03" {
				t.Fatalf("delivery after DROP STREAM CASCADE recreate = %v, want e3", m3)
			}
			worker.settleOK(t, ackAction(m3.GetReceipt()))
		},
	})
}

// Consume sends one SubscribeResult { target, max_deliver } handshake frame
// with 0 credits and no x-osmia-catalog-version header across Consumer, Queue,
// and Schedule, succeeds while SubscribeInit.tenant is fenced (holding
// deliveries until UNFENCE TENANT), and supports pipelined SubscribeInit +
// PullCredit + CloseSend.
func TestConsumeSubscribeResultHandshakeAndNoCatalogVersionHeader(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t,
			sqlStep(createTKString),
			sqlStep("CREATE SCHEMA s"),
			sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"),
			sqlStep("CREATE CONSUMER work ON jobs WITH (max_deliver = 1)"),
			sqlStep("CREATE STREAM s.jobs (type Nullable(STRING), payload Nullable(BYTES))"),
			sqlStep("CREATE CONSUMER s.work ON s.jobs WITH (max_deliver = 7)"),
			sqlStep("CREATE QUEUE q (type Nullable(STRING), payload Nullable(BYTES)) WITH (max_deliver = 1000)"),
			sqlStep("CREATE SCHEDULE tick WITH (cron = '* * * * *', max_deliver = 5)"),
			sqlStep("CREATE STREAM tjobs "+tenantEvents),
			sqlStep("CREATE CONSUMER tw ON tjobs WITH (max_deliver = 12)"),
		)
		for _, tc := range []struct {
			target     string
			wantTarget string
			wantMax    uint64
		}{
			{"work", "public.work", 1},
			{"s.work", "s.work", 7},
			{"q", "public.q", 1000},
			{"tick", "public.tick", 5},
		} {
			ctx, info := connect.NewClientContext(t.Context())
			cs := cl.openConsumeIn(t, ctx)
			cs.mu.Lock()
			cs.target = tc.target
			cs.mu.Unlock()
			cs.send(t, &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: tc.target}}})
			sub := cs.awaitSubscribed(t)
			if sub.GetTarget() != tc.wantTarget || sub.GetMaxDeliver() != tc.wantMax {
				t.Errorf("SubscribeResult(%q) = {target:%q max_deliver:%d}, want {%q %d}", tc.target, sub.GetTarget(), sub.GetMaxDeliver(), tc.wantTarget, tc.wantMax)
			}
			if hdrs := info.ResponseHeader().Values(catalogVersionHeader); len(hdrs) != 0 {
				t.Errorf("Consume(%q) unexpectedly returned %s=%q", tc.target, catalogVersionHeader, hdrs)
			}
			cs.quiet(t)
		}

		// Non-public schema subscription stays valid across unrelated DDL.
		custom := cl.consume(t, "s.work")
		if sub := custom.awaitSubscribed(t); sub.GetTarget() != "s.work" || sub.GetMaxDeliver() != 7 {
			t.Fatalf("custom schema SubscribeResult = %+v, want s.work max_deliver=7", sub)
		}
		cl.execDDL(t, sqlStep("CREATE TABLE s.unrelated (id INT64, PRIMARY KEY (id))"))
		cl.batch(t, sqlStep("EMIT INTO s.jobs (type, payload) VALUES ('custom', X'01')"))
		custom.credit(t, 1)
		if m := custom.next(t); typeOf(m) != "custom" || m.GetMaxDeliver() != 7 {
			t.Fatalf("custom schema delivery after unrelated DDL = %+v, want custom max_deliver=7", m)
		}

		// FENCE TENANT: handshake succeeds with 0 credits, deliveries wait until UNFENCE TENANT.
		cl.emitN(t, "acme", "tjobs", "after-unfence", 1)
		if _, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tenantKey("acme"), FenceToken: fenceToken("acme"), Steps: []*osmiav1.SqlStep{sqlStep("FENCE TENANT")}}); err != nil {
			t.Fatalf("FENCE TENANT: %v", err)
		}
		fenced := cl.consumeFor(t, "tw", "acme")
		sub := fenced.awaitSubscribed(t)
		if sub.GetTarget() != "public.tw" || sub.GetMaxDeliver() != 12 {
			t.Fatalf("fenced SubscribeResult = %+v, want public.tw max_deliver=12", sub)
		}
		fenced.credit(t, 1)
		fenced.quiet(t)
		if _, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tenantKey("acme"), FenceToken: fenceToken("acme"), Steps: []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")}}); err != nil {
			t.Fatalf("UNFENCE TENANT: %v", err)
		}
		if m := fenced.next(t); typeOf(m) != "after-unfence" || m.GetMaxDeliver() != 12 {
			t.Fatalf("delivery after UNFENCE TENANT = %+v, want after-unfence max_deliver=12", m)
		}

		// Pipelined SubscribeInit + PullCredit + CloseSend.
		cl.batch(t, sqlStep("EMIT INTO q (type, payload) VALUES ('pipe', X'01')"))
		piped := cl.openConsume(t)
		piped.mu.Lock()
		piped.target = "q"
		piped.mu.Unlock()
		piped.send(t, &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "q"}}})
		piped.credit(t, 1)
		if err := piped.stream.CloseSend(); err != nil {
			t.Fatalf("CloseSend: %v", err)
		}
		if sub := piped.awaitSubscribed(t); sub.GetTarget() != "public.q" || sub.GetMaxDeliver() != 1000 {
			t.Fatalf("pipelined SubscribeResult = %+v, want public.q max_deliver=1000", sub)
		}
		if m := piped.next(t); typeOf(m) != "pipe" || m.GetMaxDeliver() != 1000 {
			t.Fatalf("pipelined delivery = %+v, want pipe max_deliver=1000", m)
		}
	}))
}

// DeliveredMessage.max_deliver reflects online ALTER {CONSUMER|QUEUE|SCHEDULE}
// SET (max_deliver = ...) across initial delivery, NAK, ack_wait timeout,
// DEFER, and reconnect.
func TestConsumePropagatesPerDeliveryMaxDeliverAcrossAlter(t *testing.T) {
	parallel(t)
	runScenario(t, consumeClockScenario(func(t *testing.T, cl *client, adv func(time.Duration) time.Time) {
		cl.execDDL(t,
			sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"),
			sqlStep("CREATE CONSUMER w ON jobs WITH (ack_wait = '10 seconds', retry_delay_min = '1 second', max_deliver = 1000)"),
			sqlStep("CREATE QUEUE q (type Nullable(STRING), payload Nullable(BYTES)) WITH (ack_wait = '10 seconds', retry_delay_min = '1 second', max_deliver = 10)"),
			sqlStep("CREATE SCHEDULE tick WITH (cron = '* * * * *', ack_wait = '10 seconds', retry_delay_min = '1 second', max_deliver = 20)"),
		)

		// Consumer: 1000 -> NAK -> 5 -> timeout -> DEFER -> 1 (reconnect).
		cl.batch(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('e', X'01')"))
		cs := cl.consume(t, "w")
		if sub := cs.awaitSubscribed(t); sub.GetMaxDeliver() != 1000 {
			t.Fatalf("consumer initial SubscribeResult.max_deliver = %d, want 1000", sub.GetMaxDeliver())
		}
		cs.credit(t, 10)
		m1 := cs.next(t)
		if m1.GetMaxDeliver() != 1000 || m1.GetDeliverCount() != 1 {
			t.Fatalf("consumer m1 = max_deliver:%d deliver_count:%d, want 1000/1", m1.GetMaxDeliver(), m1.GetDeliverCount())
		}
		cl.execDDL(t, sqlStep("ALTER CONSUMER w SET (max_deliver = 5)"))
		cl.settleOK(t, nakAction(m1.GetReceipt(), durationpb.New(0), "retry"))
		m2 := cs.next(t)
		if m2.GetMaxDeliver() != 5 || m2.GetDeliverCount() != 2 {
			t.Fatalf("consumer m2 after NAK = max_deliver:%d deliver_count:%d, want 5/2", m2.GetMaxDeliver(), m2.GetDeliverCount())
		}
		cl.execDDL(t, sqlStep("ALTER CONSUMER w SET (max_deliver = 4)"))
		adv(10 * time.Second)
		cs.quiet(t)
		adv(2500 * time.Millisecond)
		m3 := cs.next(t)
		if m3.GetMaxDeliver() != 4 || m3.GetDeliverCount() != 3 {
			t.Fatalf("consumer m3 after timeout = max_deliver:%d deliver_count:%d, want 4/3", m3.GetMaxDeliver(), m3.GetDeliverCount())
		}
		cl.execDDL(t, sqlStep("ALTER CONSUMER w SET (max_deliver = 6)"))
		cl.batch(t, sqlStep("DEFER ON w $p1 DELAY INTERVAL '0 seconds'", stringValue(m3.GetReceipt())))
		m4 := cs.next(t)
		if m4.GetMaxDeliver() != 6 || m4.GetDeferCount() != 1 {
			t.Fatalf("consumer m4 after DEFER = max_deliver:%d defer_count:%d, want 6/1", m4.GetMaxDeliver(), m4.GetDeferCount())
		}
		cl.settleOK(t, ackAction(m4.GetReceipt()))
		cs.close(t)
		cl.execDDL(t, sqlStep("ALTER CONSUMER w SET (max_deliver = 1)"))
		cs2 := cl.consume(t, "w")
		if sub := cs2.awaitSubscribed(t); sub.GetMaxDeliver() != 1 {
			t.Fatalf("consumer reconnect SubscribeResult.max_deliver = %d, want 1", sub.GetMaxDeliver())
		}
		cl.batch(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('e2', X'02')"))
		cs2.credit(t, 1)
		if m := cs2.next(t); m.GetMaxDeliver() != 1 {
			t.Fatalf("consumer reconnect delivery max_deliver = %d, want 1", m.GetMaxDeliver())
		}

		// Queue: 10 -> ALTER 3.
		cl.batch(t, sqlStep("EMIT INTO q (type, payload) VALUES ('q1', X'01')"))
		qs := cl.consume(t, "q")
		if sub := qs.awaitSubscribed(t); sub.GetMaxDeliver() != 10 {
			t.Fatalf("queue initial SubscribeResult.max_deliver = %d, want 10", sub.GetMaxDeliver())
		}
		qs.credit(t, 2)
		qm1 := qs.next(t)
		if qm1.GetMaxDeliver() != 10 {
			t.Fatalf("queue m1 max_deliver = %d, want 10", qm1.GetMaxDeliver())
		}
		cl.execDDL(t, sqlStep("ALTER QUEUE q SET (max_deliver = 3)"))
		cl.settleOK(t, nakAction(qm1.GetReceipt(), durationpb.New(0), "retry"))
		if qm2 := qs.next(t); qm2.GetMaxDeliver() != 3 || qm2.GetDeliverCount() != 2 {
			t.Fatalf("queue m2 = max_deliver:%d deliver_count:%d, want 3/2", qm2.GetMaxDeliver(), qm2.GetDeliverCount())
		}

		// Schedule: 20 -> ALTER 2.
		cl.batch(t, sqlStep("TRIGGER SCHEDULE tick"))
		ss := cl.consume(t, "tick")
		if sub := ss.awaitSubscribed(t); sub.GetMaxDeliver() != 20 {
			t.Fatalf("schedule initial SubscribeResult.max_deliver = %d, want 20", sub.GetMaxDeliver())
		}
		ss.credit(t, 2)
		sm1 := ss.next(t)
		if sm1.GetMaxDeliver() != 20 {
			t.Fatalf("schedule m1 max_deliver = %d, want 20", sm1.GetMaxDeliver())
		}
		cl.execDDL(t, sqlStep("ALTER SCHEDULE tick SET (max_deliver = 2)"))
		cl.settleOK(t, nakAction(sm1.GetReceipt(), durationpb.New(0), "retry"))
		if sm2 := ss.next(t); sm2.GetMaxDeliver() != 2 || sm2.GetDeliverCount() != 2 {
			t.Fatalf("schedule m2 = max_deliver:%d deliver_count:%d, want 2/2", sm2.GetMaxDeliver(), sm2.GetDeliverCount())
		}
	}))
}

// Active Consume streams detach with exact OBJECT_NOT_FOUND objectType across
// DROP CONSUMER, DROP QUEUE, DROP SCHEDULE, ALTER QUEUE ... RENAME TO,
// RENAME + CREATE in one ExecuteCatalogTx, and two-commit rename-back, while
// same-tx rename-and-back keeps the stream attached.
func TestConsumeDetachesWithExactObjectTypeOnDropAndQueueRename(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume requires bidirectional streaming over gRPC"),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			cl := newClient(t, startIn(t, c.configuration), c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE CONSUMER w ON jobs"),
				sqlStep("CREATE QUEUE q (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE QUEUE qd (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE QUEUE r (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE SCHEDULE tick WITH (cron = '* * * * *')"),
			)

			// Exact objectType on DROP across Consumer, Queue, and Schedule.
			cw := cl.consume(t, "w")
			cw.awaitSubscribed(t)
			cqd := cl.consume(t, "qd")
			cqd.awaitSubscribed(t)
			ct := cl.consume(t, "tick")
			ct.awaitSubscribed(t)
			cl.execDDL(t, sqlStep("DROP CONSUMER w"), sqlStep("DROP QUEUE qd"), sqlStep("DROP SCHEDULE tick"))
			wantError(t, "DROP CONSUMER", outcomeOf(t, "DROP CONSUMER", nil, cw.end(t)), connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "CONSUMER", "objectName": "public.w"})
			wantError(t, "DROP QUEUE", outcomeOf(t, "DROP QUEUE", nil, cqd.end(t)), connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "QUEUE", "objectName": "public.qd"})
			wantError(t, "DROP SCHEDULE", outcomeOf(t, "DROP SCHEDULE", nil, ct.end(t)), connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "SCHEDULE", "objectName": "public.tick"})

			// ALTER QUEUE q RENAME TO q2 detaches q, while q2 delivers cleanly.
			cq := cl.consume(t, "q")
			cq.awaitSubscribed(t)
			cl.execDDL(t, sqlStep("ALTER QUEUE q RENAME TO q2"))
			wantError(t, "ALTER QUEUE q RENAME TO q2", outcomeOf(t, "RENAME q", nil, cq.end(t)), connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "QUEUE", "objectName": "public.q"})
			cq2 := cl.consume(t, "q2")
			if sub := cq2.awaitSubscribed(t); sub.GetTarget() != "public.q2" {
				t.Fatalf("q2 target = %q, want public.q2", sub.GetTarget())
			}

			// RENAME + CREATE under old name in one ExecuteCatalogTx detaches old q2 stream.
			cl.execDDL(t, sqlStep("ALTER QUEUE q2 RENAME TO q3"), sqlStep("CREATE QUEUE q2 (type Nullable(STRING), payload Nullable(BYTES))"))
			wantError(t, "RENAME q2 + CREATE q2", outcomeOf(t, "RENAME+CREATE q2", nil, cq2.end(t)), connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "QUEUE", "objectName": "public.q2"})
			cq2New := cl.consume(t, "q2")
			cq2New.awaitSubscribed(t)
			cq2New.credit(t, 1)
			cl.batch(t, sqlStep("EMIT INTO q3 (type, payload) VALUES ('to-q3', X'01')"), sqlStep("EMIT INTO q2 (type, payload) VALUES ('to-new-q2', X'02')"))
			if m := cq2New.next(t); typeOf(m) != "to-new-q2" {
				t.Fatalf("new q2 got %q, want to-new-q2", typeOf(m))
			}

			// Same-tx RENAME r -> r2 -> r stays attached; two-commit rename detaches at first commit.
			cr := cl.consume(t, "r")
			cr.awaitSubscribed(t)
			cl.execDDL(t, sqlStep("ALTER QUEUE r RENAME TO r2"), sqlStep("ALTER QUEUE r2 RENAME TO r"))
			cr.credit(t, 1)
			cl.batch(t, sqlStep("EMIT INTO r (type, payload) VALUES ('same-tx', X'03')"))
			if m := cr.next(t); typeOf(m) != "same-tx" {
				t.Fatalf("same-tx rename-back stream got %q, want same-tx", typeOf(m))
			}
			cl.execDDL(t, sqlStep("ALTER QUEUE r RENAME TO r2"))
			cl.execDDL(t, sqlStep("ALTER QUEUE r2 RENAME TO r"))
			wantError(t, "two-commit rename", outcomeOf(t, "two-commit rename", nil, cr.end(t)), connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "QUEUE", "objectName": "public.r"})
		},
	})
}
