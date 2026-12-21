// Package conns tracks the connections of the HTTP server and the requests in
// progress on each.
//
// # Invariants
//
//   - ended is nil until Stop runs and non-nil afterward. While ended is
//     non-nil, every arriving request is marked requestRefused and is excluded
//     from accepted. ended closes once accepted reaches 0 after Stop.
//   - consumes closes at most once in EndConsumes (guarded by consumesDone).
//     EndConsumes closes consumes before expiring deadlines and before calling
//     per-stream stop callbacks (after releasing mu), so every unblocked
//     Receive, Send, or Worker.Next observes consumes closed without lock
//     inversion.
//   - While consumesDone is true, BeginConsumeSend returns false without
//     marking the request sending or expiring its write deadline, and
//     AttachConsume expires the read deadline and cancels the consume context
//     with stopCause before returning.
//   - EndConsumeSend clears sending without resetting the write deadline, so an
//     expired write deadline continues to unblock buffered HTTP/2 DATA bytes.
package conns

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"
)

// Conns tracks HTTP connections, active non-Consume requests, and active
// Consume streams. Its methods are safe for concurrent use.
type Conns struct {
	mu   sync.Mutex
	open map[net.Conn]*connection
	// accepted counts the requests in progress that came before Stop,
	// except the streams of Consume.
	accepted int
	// ended is nil before Stop, and is closed when accepted reaches 0 after
	// Stop.
	ended chan struct{}
	// consumes is closed when the server ends the streams of Consume, and
	// consumeReqs holds the streams of Consume in progress.
	consumes     chan struct{}
	consumesDone bool
	consumeReqs  map[*request]struct{}
}

// connection is a connection of the HTTP server.
type connection struct {
	// requests holds the requests in progress on the connection.
	requests map[*request]struct{}
	// closed is closed when the connection closed.
	closed chan struct{}
}

type requestKind uint8

const (
	requestNormal requestKind = iota
	requestRefused
	requestConsume
)

// request is a request in progress.
type request struct {
	// cancel ends the context of the request.
	cancel context.CancelFunc
	rc     *http.ResponseController
	kind   requestKind
	// sending is true while a stream of Consume is inside stream.Send.
	sending bool
	// stopConsume cancels the Consume context with its stop cause when
	// EndConsumes runs.
	stopConsume func()
}

// The keys of the values that Conns puts in the contexts of a connection
// and of a request.
type (
	connKey    struct{}
	requestKey struct{}
)

type connRef struct {
	conn net.Conn
}

// New returns an empty Conns tracker.
func New() *Conns {
	return &Conns{
		open:        map[net.Conn]*connection{},
		consumes:    make(chan struct{}),
		consumeReqs: map[*request]struct{}{},
	}
}

// ConnContext is the ConnContext of the HTTP server. It puts the connection
// c in the context of each request on c.
func (*Conns) ConnContext(ctx context.Context, c net.Conn) context.Context {
	return context.WithValue(ctx, connKey{}, &connRef{conn: c})
}

// ConnState is the ConnState of the HTTP server. The server reports each
// connection as new before it reads a request on it.
func (cs *Conns) ConnState(c net.Conn, s http.ConnState) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	switch s {
	case http.StateNew:
		cs.open[c] = &connection{requests: map[*request]struct{}{}, closed: make(chan struct{})}
	case http.StateClosed, http.StateHijacked:
		if cn, ok := cs.open[c]; ok {
			close(cn.closed)
			delete(cs.open, c)
		}
	case http.StateActive, http.StateIdle:
	}
}

// Handler returns next with the record of each request in progress. The
// context of each request has the record.
func (cs *Conns) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		req := &request{cancel: cancel, rc: http.NewResponseController(w)}
		var c net.Conn
		if ref, ok := ctx.Value(connKey{}).(*connRef); ok {
			c = ref.conn
		}
		cs.add(c, req)
		defer cs.remove(c, req)
		next.ServeHTTP(w, r.WithContext(context.WithValue(ctx, requestKey{}, req)))
	})
}

func (cs *Conns) add(c net.Conn, req *request) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.ended != nil {
		req.kind = requestRefused
	} else {
		cs.accepted++
	}
	if cn, ok := cs.open[c]; ok {
		cn.requests[req] = struct{}{}
	}
}

func (cs *Conns) remove(c net.Conn, req *request) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if req.kind == requestNormal {
		cs.accepted--
		if cs.accepted == 0 && cs.ended != nil {
			close(cs.ended)
		}
	}
	delete(cs.consumeReqs, req)
	if cn, ok := cs.open[c]; ok {
		delete(cn.requests, req)
	}
}

// Stop marks each request that comes from now on as refused. It returns a
// channel that is closed when the requests in progress, which came before,
// have ended.
func (cs *Conns) Stop() <-chan struct{} {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.ended == nil {
		cs.ended = make(chan struct{})
		if cs.accepted == 0 {
			close(cs.ended)
		}
	}
	return cs.ended
}

// AttachConsume records that the request of ctx is a stream of Consume: Stop
// does not wait for it. It returns a derived context canceled with stopCause
// when EndConsumes ends Consume streams, a CancelCauseFunc that the caller
// defers with nil (and may call with a stream error), and a channel closed
// when EndConsumes runs. A stream ended by EndConsumes also gets an expired
// read deadline so that a read of a message that the client does not send
// returns.
func (cs *Conns) AttachConsume(ctx context.Context, stopCause error) (consumeCtx context.Context, cancel context.CancelCauseFunc, stopped <-chan struct{}) {
	consumeCtx, rawCancel := context.WithCancelCause(ctx)
	var (
		req         *request
		registered  bool
		alreadyDone bool
	)
	cs.mu.Lock()
	alreadyDone = cs.consumesDone
	if r, ok := ctx.Value(requestKey{}).(*request); ok && r.kind == requestNormal {
		req = r
		registered = true
		req.kind = requestConsume
		cs.consumeReqs[req] = struct{}{}
		cs.accepted--
		if cs.accepted == 0 && cs.ended != nil {
			close(cs.ended)
		}
		if cs.consumesDone {
			_ = req.rc.SetReadDeadline(past)
		} else {
			req.stopConsume = func() { rawCancel(stopCause) }
		}
	}
	cs.mu.Unlock()
	if alreadyDone {
		rawCancel(stopCause)
	}
	cancel = func(cause error) {
		if registered {
			cs.mu.Lock()
			req.stopConsume = nil
			cs.mu.Unlock()
		}
		rawCancel(cause)
	}
	return consumeCtx, cancel, cs.consumes
}

// BeginConsumeSend records that the stream of Consume of ctx is entering
// stream.Send. It returns false when EndConsumes has already ended the
// streams of Consume, so the caller returns LEADER_UNAVAILABLE without
// starting a write or expiring the write deadline of the stream.
func (cs *Conns) BeginConsumeSend(ctx context.Context) bool {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.consumesDone {
		return false
	}
	if req, ok := ctx.Value(requestKey{}).(*request); ok && req.kind == requestConsume {
		req.sending = true
	}
	return true
}

// EndConsumeSend clears the sending state set by BeginConsumeSend. It does not
// reset SetWriteDeadline: if EndConsumes expired the write deadline while
// stream.Send was blocked in HTTP/2 flow control, keeping it expired prevents
// handlerDone from stalling on buffered DATA bytes.
func (cs *Conns) EndConsumeSend(ctx context.Context) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if req, ok := ctx.Value(requestKey{}).(*request); ok {
		req.sending = false
	}
}

// EndConsumes ends the streams of Consume: it closes the channel returned by
// AttachConsume, expires the reads of each stream, expires the writes only of
// streams currently inside stream.Send so streams blocked in HTTP/2 flow
// control unblock without breaking LEADER_UNAVAILABLE trailers on idle or
// pre-SubscribeInit streams, and cancels each registered Consume context.
func (cs *Conns) EndConsumes() error {
	cs.mu.Lock()
	if cs.consumesDone {
		cs.mu.Unlock()
		return nil
	}
	cs.consumesDone = true
	close(cs.consumes)
	var (
		errs  []error
		stops []func()
	)
	for req := range cs.consumeReqs {
		if err := req.rc.SetReadDeadline(past); err != nil {
			errs = append(errs, fmt.Errorf("end the reads of a stream of Consume: %w", err))
		}
		if req.sending {
			if err := req.rc.SetWriteDeadline(past); err != nil {
				errs = append(errs, fmt.Errorf("end the writes of a stream of Consume: %w", err))
			}
		}
		if req.stopConsume != nil {
			stops = append(stops, req.stopConsume)
			req.stopConsume = nil
		}
	}
	cs.mu.Unlock()
	for _, stop := range stops {
		stop()
	}
	return errors.Join(errs...)
}

// Refused reports whether the request of ctx came after Stop.
func (*Conns) Refused(ctx context.Context) bool {
	req, ok := ctx.Value(requestKey{}).(*request)
	return ok && req.kind == requestRefused
}

// past is a deadline that has passed. A read or a write with it ends at
// once.
var past = time.Unix(1, 0)

// CloseAfter closes each connection that the HTTP server tracks, except the
// connections of the requests whose contexts are in answers. A request in
// answers still sends its answer. Its connection closes by itself after the
// answer: HTTP/1.1 closes the connection after each response while the
// server stops, and HTTP/2 closes it after the last stream, because the
// server sent GOAWAY. CloseAfter ends the other requests on such a
// connection: it ends their contexts, and their reads and writes. Then it
// waits until the connections of answers closed.
//
// The caller has begun Shutdown of the HTTP server, so no new connection
// comes, and a connection takes no new request after its answer.
func (cs *Conns) CloseAfter(answers []context.Context) error {
	keepConn := map[net.Conn]bool{}
	keepReq := map[*request]bool{}
	for _, ctx := range answers {
		if ref, ok := ctx.Value(connKey{}).(*connRef); ok {
			keepConn[ref.conn] = true
		}
		if req, ok := ctx.Value(requestKey{}).(*request); ok {
			keepReq[req] = true
		}
	}
	var (
		errs []error
		wait []chan struct{}
	)
	cs.mu.Lock()
	for c, cn := range cs.open {
		if !keepConn[c] {
			if err := c.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				errs = append(errs, fmt.Errorf("close the connection from %s: %w", c.RemoteAddr(), err))
			}
			continue
		}
		for req := range cn.requests {
			if !keepReq[req] {
				errs = append(errs, req.end())
			}
		}
		wait = append(wait, cn.closed)
	}
	cs.mu.Unlock()
	for _, closed := range wait {
		<-closed
	}
	return errors.Join(errs...)
}

// end ends the request req: its context, and its reads and writes.
func (req *request) end() error {
	req.cancel()
	err := req.rc.SetReadDeadline(past)
	if werr := req.rc.SetWriteDeadline(past); werr != nil {
		err = errors.Join(err, werr)
	}
	if err != nil {
		return fmt.Errorf("end a request on a connection that carries an answer: %w", err)
	}
	return nil
}
