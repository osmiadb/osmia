package server

import (
	"context"
	"errors"
	"io"
	"uuid"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Consume attaches the stream to a Consumer as a worker. The client sends
// SubscribeInit first, with the name of the Consumer, and then PullCredit
// messages, each of which adds credits: the server sends one event for each
// credit. A first message that is not SubscribeInit, a second SubscribeInit,
// a message with no action, and credits whose sum passes the largest uint64
// fail with INVALID_REQUEST. A Consumer that does not exist fails with
// OBJECT_NOT_FOUND. The end of the stream leaves the deliveries in progress
// until their ack_wait passes. When the server stops, it ends the stream
// with LEADER_UNAVAILABLE after the requests that are not Consume streams
// ended, also a stream that has not sent SubscribeInit yet.
func (s *databaseService) Consume(ctx context.Context, stream osmiav1connect.DatabaseServiceConsumeServerStream) error {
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
	n, err := s.consumers()
	if err != nil {
		return err
	}
	minVer, _, err := parseMinCatalogVersion(ctx)
	if err != nil {
		return err
	}
	w, err := n.Subscribe(ctx, init.GetConsumer(), logentry.LSN(minVer))
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		return err
	}
	defer w.Close()
	//detcheck:allow the receive of the credits of a Consume stream, which ends with the stream
	go func() {
		if err := receiveCredits(stream, w, stopped); err != nil {
			cancel(err)
		}
	}()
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
		err = stream.Send(&osmiav1.ConsumeResponse{Message: deliveredMessage(d)})
		s.conns.endConsumeSend(ctx)
		if err != nil {
			if isClosed(stopped) {
				return errStopsConsume
			}
			return err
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
func receiveCredits(stream osmiav1connect.DatabaseServiceConsumeServerStream, w *node.Worker, stopped <-chan struct{}) error {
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
func deliveredMessage(d node.Delivered) *osmiav1.DeliveredMessage {
	m := &osmiav1.DeliveredMessage{
		Receipt:      d.Receipt,
		EventId:      uuid.UUID(d.EventID).String(),
		Seq:          d.Seq,
		EmittedAt:    timestamppb.New(d.EmittedAt),
		Type:         d.Type,
		DeliverCount: d.DeliverCount,
		Payload:      d.Payload,
		OrderingKey:  d.OrderingKey,
		RedriveCount: d.RedriveCount,
		AckWait:      durationpb.New(d.AckWait),
	}
	if d.HasTenant {
		// The bootstrap tenant type is the only tenant type.
		m.Tenant = &osmiav1.TenantKey{Type: tenant.BootstrapTypeName, Id: d.Tenant}
	}
	if len(d.Headers) > 0 {
		m.Headers = make(map[string]string, len(d.Headers))
		for _, h := range d.Headers {
			m.Headers[h.Name] = h.Value
		}
	}
	return m
}
