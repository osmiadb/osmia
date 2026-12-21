package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"uuid"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/wirevalue"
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
// The node has at most maxConsumeStreams streams of Consume open. A stream
// past them fails at once with SERVER_BUSY, before it reads a message.
func (s *databaseService) Consume(ctx context.Context, stream osmiav1connect.DatabaseServiceConsumeServerStream) error {
	if err := s.openConsumeStream(); err != nil {
		return err
	}
	defer s.consumeStreams.Add(-1)
	stopped := s.conns.consume(ctx)
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	//detcheck:allow the watch of the stop for a Consume stream, which ends with the stream
	go func() {
		select {
		case <-stopped:
			cancel(errStopsConsume)
		case <-ctx.Done():
		}
	}()
	msg, err := stream.Receive()
	switch {
	case err != nil && isClosed(stopped):
		return errStopsConsume
	case errors.Is(err, io.EOF):
		return dberr.New(reasons.InvalidRequest, "the client ended the stream before SubscribeInit; a stream of Consume begins with SubscribeInit")
	case err != nil:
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
	l, err := s.running()
	if err != nil {
		return err
	}
	n, err := s.consumers()
	if err != nil {
		return err
	}
	tn, err := requestTenant(ctx, l, init.GetTenant(), "SubscribeInit")
	if err != nil {
		return err
	}
	w, err := n.Subscribe(ctx, init.GetTarget(), tn, delivery.LSN(minVer))
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		return err
	}
	defer w.Close()
	info := w.Info()
	if !s.conns.beginConsumeSend(ctx) {
		return errStopsConsume
	}
	err = stream.Send(&osmiav1.ConsumeResponse{Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: info.Target, MaxDeliver: info.MaxDeliver}}})
	s.conns.endConsumeSend(ctx)
	if err != nil {
		if isClosed(stopped) {
			return errStopsConsume
		}
		return err
	}
	if !s.creditReaders.start(func() {
		if err := receiveCredits(stream, w, stopped); err != nil {
			cancel(err)
		}
	}) {
		return errStopsConsume
	}
	for {
		d, err := w.Next(ctx)
		if err != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return err
		}
		if !s.conns.beginConsumeSend(ctx) {
			return errStopsConsume
		}
		err = stream.Send(&osmiav1.ConsumeResponse{Result: &osmiav1.ConsumeResponse_Message{Message: deliveredMessage(d)}})
		s.conns.endConsumeSend(ctx)
		if err != nil {
			if isClosed(stopped) {
				return errStopsConsume
			}
			return err
		}
	}
}

// openConsumeStream counts a new stream of Consume among the open streams of
// the node. It fails with SERVER_BUSY, and counts nothing, when the node has
// maxConsumeStreams open. The end of the stream takes it from the count.
func (s *databaseService) openConsumeStream() error {
	for {
		open := s.consumeStreams.Load()
		if open >= int64(s.maxConsumeStreams) {
			return dberr.New(reasons.ServerBusy, fmt.Sprintf("the server did not open the stream of Consume, because %d streams of Consume are open on the node, at the limit of %d; retry later or connect to another node", open, s.maxConsumeStreams),
				dberr.Field(reasons.MetadataLimit, "consume_streams_in_progress"))
		}
		if s.consumeStreams.CompareAndSwap(open, open+1) {
			return nil
		}
	}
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
func receiveCredits(stream osmiav1connect.DatabaseServiceConsumeServerStream, w *delivery.Worker, stopped <-chan struct{}) error {
	for {
		msg, err := stream.Receive()
		switch {
		case err != nil && isClosed(stopped):
			return errStopsConsume
		case errors.Is(err, io.EOF):
			return nil
		case err != nil:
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
