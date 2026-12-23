package server

import (
	"context"
	"errors"
	"io"
	"uuid"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/wirevalue"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/session"
)

// Consume attaches the stream to a Consumer, a Queue, or a Schedule as a
// worker. The client sends SubscribeInit first, with the name of the target
// and optionally a tenant, receives one SubscribeResult frame carrying the
// canonical qualified target name and current max_deliver, and then sends
// PullCredit messages, each of which adds credits: the server sends one event
// for each credit. With a tenant, the stream takes only the events of that
// tenant. A tick of a Schedule has its scheduled time and its trigger. A first
// message that is not SubscribeInit, a second SubscribeInit, a message with no
// action, credits whose sum passes the largest uint64, and a tenant of a
// target whose events are not in its partition, such as any tenant of a
// Schedule, fail with INVALID_REQUEST. A target that is no Consumer, no Queue,
// and no Schedule fails with OBJECT_NOT_FOUND. The end of the stream leaves
// the deliveries in progress until their ack_wait passes. When the server
// stops, it ends the stream with LEADER_UNAVAILABLE after the requests that
// are not Consume streams ended, also a stream that has not sent SubscribeInit
// yet.
//
// The node has at most Deps.MaxConsumeStreams streams of Consume open (10,000
// when 0 or less). A stream past the limit fails at once with SERVER_BUSY,
// before it reads a message.
func (s *databaseService) Consume(ctx context.Context, stream osmiav1connect.DatabaseServiceConsumeServerStream) error {
	slot, err := s.cg.Open()
	if err != nil {
		return err
	}
	defer slot.Close()
	ctx, cs, stopped, derr := s.conns.AttachConsume(ctx, errStopsConsume)
	defer cs.Cancel(nil)
	if derr != nil {
		return s.d.Halt.Stop(ctx, derr)
	}
	unreg, err := s.registerStream(ctx, session.StreamConsume, cs, nil, nil)
	if err != nil {
		return err
	}
	defer func() { unreg() }()
	msg, err := stream.Receive()
	switch {
	case err != nil:
		if cause := s.evictErr(cs); cause != nil {
			return cause
		}
		if isClosed(stopped) {
			return errStopsConsume
		}
		if errors.Is(err, io.EOF) {
			return dberr.New(reasons.InvalidRequest, "the client ended the stream before SubscribeInit; a stream of Consume begins with SubscribeInit")
		}
		return err
	}
	init := msg.GetInit()
	if init == nil {
		return dberr.New(reasons.InvalidRequest, "the first message of the stream is not SubscribeInit; a stream of Consume begins with SubscribeInit")
	}
	minVer, _, err := parseMinCatalogVersion(ctx)
	if err != nil {
		return err
	}
	l, err := s.gate.Leader()
	if err != nil {
		return err
	}
	n, err := s.gate.Delivery()
	if err != nil {
		return err
	}
	tn, lpOpt, err := s.resolveTenantWithScope(ctx, l, init.GetTenant(), "SubscribeInit")
	if err != nil {
		if _, isAF := errors.AsType[*auth.AuthFailureError](err); isAF {
			return err
		}
		if _, isDBErr := errors.AsType[*dberr.Error](err); !isDBErr {
			if cause := s.evictErr(cs); cause != nil {
				return cause
			}
		}
		return err
	}
	cc, err := s.consumeCapFrom(lpOpt, tn)
	if err != nil {
		return err
	}
	var unregTarget func()
	var regErr error
	defer func() {
		if unregTarget != nil {
			unregTarget()
		}
	}()
	evict := s.evictStream(cs, nil)
	binding := delivery.LoopbackBinding(evict)
	if lpOpt.IsSome() {
		binding = delivery.RegisteredBinding(func(fail func(error), recheck func(auth.LivePrincipal) error) (func(), error) {
			u, rerr := s.registerStream(ctx, session.StreamConsume, cs, fail, recheck)
			if rerr != nil {
				regErr = rerr
				return nil, rerr
			}
			unregTarget = u
			unreg()
			unreg = func() {}
			return u, nil
		}, evict)
	}
	w, err := n.Subscribe(ctx, init.GetTarget(), tn, delivery.LSN(minVer), cc, binding)
	if err != nil {
		if regErr != nil && errors.Is(err, regErr) {
			return err
		}
		if _, isAF := errors.AsType[*auth.AuthFailureError](err); isAF {
			return s.recordIfAuthFailure(err)
		}
		if _, isDBErr := errors.AsType[*dberr.Error](err); !isDBErr {
			if cause := s.evictErr(cs); cause != nil {
				return cause
			}
			if cause := context.Cause(ctx); cause != nil {
				return s.recordIfAuthFailure(cause)
			}
		}
		return s.recordIfAuthFailure(err)
	}
	defer w.Close()
	info := w.Info()
	if err := s.sendConsume(ctx, cs, stream, stopped, &osmiav1.ConsumeResponse{Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: info.Target, MaxDeliver: info.MaxDeliver}}}); err != nil {
		if s.d.Halt.Stopping() {
			return err
		}
		if werr := w.Err(); werr != nil {
			return s.recordIfAuthFailure(werr)
		}
		return s.recordIfAuthFailure(err)
	}
	if !s.cg.StartReader(func() {
		if err := receiveCredits(cs, stream, w, stopped); err != nil {
			cs.Cancel(err)
		}
	}) {
		if werr := w.Err(); werr != nil {
			return s.recordIfAuthFailure(werr)
		}
		if cause := s.evictErr(cs); cause != nil {
			return cause
		}
		return errStopsConsume
	}
	for {
		if err := w.Err(); err != nil {
			return s.recordIfAuthFailure(err)
		}
		d, err := w.Next(ctx)
		if err != nil {
			if werr := w.Err(); werr != nil {
				return s.recordIfAuthFailure(werr)
			}
			if cause := s.evictErr(cs); cause != nil {
				return cause
			}
			if cause := context.Cause(ctx); cause != nil {
				return s.recordIfAuthFailure(cause)
			}
			return s.recordIfAuthFailure(err)
		}
		if err := s.sendConsume(ctx, cs, stream, stopped, &osmiav1.ConsumeResponse{Result: &osmiav1.ConsumeResponse_Message{Message: deliveredMessage(d)}}); err != nil {
			if s.d.Halt.Stopping() {
				return err
			}
			if werr := w.Err(); werr != nil {
				return s.recordIfAuthFailure(werr)
			}
			return s.recordIfAuthFailure(err)
		}
	}
}

func (s *databaseService) sendConsume(ctx context.Context, cs *conns.Stream, stream osmiav1connect.DatabaseServiceConsumeServerStream, stopped <-chan struct{}, msg *osmiav1.ConsumeResponse) error {
	if err := cs.BeginSend(); err != nil {
		return err
	}
	err := stream.Send(msg)
	if s.beforeEndSend != nil {
		s.beforeEndSend()
	}
	if derr := cs.EndSend(err); derr != nil {
		return s.d.Halt.Stop(ctx, derr)
	}
	if err != nil {
		if cause := cs.EvictErr(); cause != nil {
			return cause
		}
		if isClosed(stopped) {
			return errStopsConsume
		}
		return err
	}
	return nil
}

// errStopsConsume ends a stream of Consume when the server stops.
var errStopsConsume = dberr.New(reasons.LeaderUnavailable, "the server is stopping, so it ends the stream of Consume; connect again")

// isClosed reports whether the channel c is closed.
func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// receiveCredits reads the messages of the stream after SubscribeInit, and
// adds the credits of each PullCredit to w. It returns the error that ends
// the stream, or nil when the client ended its messages. A read that the
// stop of the server ended, after stopped closed, ends the stream with
// LEADER_UNAVAILABLE.
func receiveCredits(cs *conns.Stream, stream osmiav1connect.DatabaseServiceConsumeServerStream, w *delivery.Worker, stopped <-chan struct{}) error {
	for {
		msg, err := stream.Receive()
		if err != nil {
			if cause := cs.EvictErr(); cause != nil {
				return cause
			}
			if isClosed(stopped) {
				return errStopsConsume
			}
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		switch a := msg.GetAction().(type) {
		case *osmiav1.ConsumeRequest_Credit:
			if err := w.AddCredits(uint64(a.Credit.GetCount())); err != nil {
				return err
			}
		case *osmiav1.ConsumeRequest_Init:
			return dberr.New(reasons.InvalidRequest, "the stream has a second SubscribeInit; a stream of Consume subscribes once, with its first message")
		default:
			return dberr.New(reasons.InvalidRequest, "a message of the stream has no action; set one of init and credit")
		}
	}
}

// deliveredMessage returns the delivery d as the stream sends it.
func deliveredMessage(d delivery.Delivered) *osmiav1.DeliveredMessage {
	m := &osmiav1.DeliveredMessage{
		Receipt:      d.Receipt,
		EventId:      uuid.UUID(d.EventID).String(),
		Seq:          uint64(d.Seq),
		EmittedAt:    timestamppb.New(d.EmittedAt),
		DeliverCount: d.DeliverCount,
		DeferCount:   d.DeferCount,
		OrderingKey:  d.OrderingKey,
		RedriveCount: d.RedriveCount,
		AckWait:      durationpb.New(d.AckWait),
		MaxDeliver:   d.MaxDeliver,
		Columns:      make([]*osmiav1.Column, len(d.Columns)),
		Values:       make([]*osmiav1.Value, len(d.Columns)),
		CausedBy:     make([]string, len(d.CausedBy)),
	}
	for i, c := range d.Columns {
		m.Columns[i] = &osmiav1.Column{Name: c.Name, Type: c.Type.String()}
		m.Values[i] = wirevalue.Encode(d.Values[i], c.Type)
	}
	for i, id := range d.CausedBy {
		m.CausedBy[i] = uuid.UUID(id).String()
	}
	if dt, ok := d.Tenant.Get(); ok {
		m.Tenant = &osmiav1.TenantKey{Type: dt.TypeName, Id: dt.ID}
	}
	if tk, ok := d.Tick.Get(); ok {
		trigger := "cron"
		if tk.Trigger == delivery.TickManual {
			trigger = "manual"
		}
		m.ScheduledAt, m.Trigger = timestamppb.New(tk.ScheduledAt), &trigger
	}
	if len(d.Headers) > 0 {
		m.Headers = make(map[string]string, len(d.Headers))
		for _, h := range d.Headers {
			m.Headers[h.Name] = h.Value.Raw()
		}
	}
	return m
}
