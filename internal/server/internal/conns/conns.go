// Package conns tracks the connections of the HTTP server and the requests in
// progress on each.
//
// # Invariants
//
//   - request.state is guarded by mu and holds one of normalState,
//     refusedState, or *consumeState (assigned once in add and optionally
//     transitioned from normalState to *consumeState in AttachConsume).
//   - ended is nil until Stop runs and non-nil afterward. While ended is
//     non-nil, every arriving request is assigned refusedState and is excluded
//     from accepted. ended closes once accepted reaches 0 after Stop.
//   - consumes closes at most once in EndConsumes (guarded by consumesDone).
//     consumeReqs holds every active *consumeState registered before
//     EndConsumes; EndConsumes closes consumes, expires deadlines, snapshots
//     cancellation callbacks, clears consumeReqs, and invokes the callbacks
//     after releasing mu, so every unblocked Receive, Send, or Worker.Next
//     observes consumes closed without lock inversion.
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
	// consumeReqs holds the streams of Consume in progress before EndConsumes.
	consumes     chan struct{}
	consumesDone bool
	consumeReqs  map[*request]*consumeState
}

// connection is a connection of the HTTP server.
type connection struct {
	// requests holds the requests in progress on the connection.
	requests map[*request]struct{}
	// closed is closed when the connection closed.
	closed chan struct{}
}

// requestState is the sealed state of one tracked HTTP request. Reads and
// transitions of request.state happen under Conns.mu.
type requestState interface {
	isRequestState()
}

type normalState struct{}

func (normalState) isRequestState() {}

type refusedState struct{}

func (refusedState) isRequestState() {}

type consumeState struct {
	// sending is true while a stream of Consume is inside stream.Send.
	sending bool
	// stop cancels the Consume context with stopCause when EndConsumes runs.
	stop      context.CancelCauseFunc
	stopCause error
}

func (*consumeState) isRequestState() {}

// request is a request in progress.
type request struct {
	// cancel ends the context of the request.
	cancel context.CancelFunc
	rc     *http.ResponseController
	state  requestState
}

// The keys of the values that Conns puts in the contexts of a connection
// and of a request.
type (
	connKey    struct{}
	requestKey struct{}
)

// New returns an empty Conns tracker.
func New() *Conns {
	return &Conns{
		open:        map[net.Conn]*connection{},
		consumes:    make(chan struct{}),
		consumeReqs: map[*request]*consumeState{},
	}
}

// ConnContext is the ConnContext of the HTTP server. It puts the connection
// c in the context of each request on c.
func (*Conns) ConnContext(ctx context.Context, c net.Conn) context.Context {
	return context.WithValue(ctx, connKey{}, c)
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
		c, _ := ctx.Value(connKey{}).(net.Conn)
		cs.add(c, req)
		defer cs.remove(c, req)
		next.ServeHTTP(w, r.WithContext(context.WithValue(ctx, requestKey{}, req)))
	})
}

func (cs *Conns) add(c net.Conn, req *request) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.ended != nil {
		req.state = refusedState{}
	} else {
		req.state = normalState{}
		cs.accepted++
	}
	if cn, ok := cs.open[c]; ok {
		cn.requests[req] = struct{}{}
	}
}

func (cs *Conns) remove(c net.Conn, req *request) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if _, isNormal := req.state.(normalState); isNormal {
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
	cs.mu.Lock()
	alreadyDone := cs.consumesDone
	if req, ok := ctx.Value(requestKey{}).(*request); ok {
		if _, isNormal := req.state.(normalState); isNormal {
			st := &consumeState{stop: rawCancel, stopCause: stopCause}
			req.state = st
			cs.accepted--
			if cs.accepted == 0 && cs.ended != nil {
				close(cs.ended)
			}
			if cs.consumesDone {
				_ = req.rc.SetReadDeadline(past)
			} else {
				cs.consumeReqs[req] = st
			}
		}
	}
	cs.mu.Unlock()
	if alreadyDone {
		rawCancel(stopCause)
	}
	return consumeCtx, rawCancel, cs.consumes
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
	if req, ok := ctx.Value(requestKey{}).(*request); ok {
		if st, isConsume := req.state.(*consumeState); isConsume {
			st.sending = true
		}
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
		if st, isConsume := req.state.(*consumeState); isConsume {
			st.sending = false
		}
	}
}

// EndConsumes ends the streams of Consume: it closes the channel returned by
// AttachConsume, expires the reads of each stream, expires the writes only of
// streams currently inside stream.Send so streams blocked in HTTP/2 flow
// control unblock without breaking LEADER_UNAVAILABLE trailers on idle or
// pre-SubscribeInit streams, and cancels each registered Consume context.
func (cs *Conns) EndConsumes() error {
	type consumeStop struct {
		cancel context.CancelCauseFunc
		cause  error
	}
	cs.mu.Lock()
	if cs.consumesDone {
		cs.mu.Unlock()
		return nil
	}
	cs.consumesDone = true
	close(cs.consumes)
	var (
		errs  []error
		stops []consumeStop
	)
	for req, st := range cs.consumeReqs {
		if err := req.rc.SetReadDeadline(past); err != nil {
			errs = append(errs, fmt.Errorf("end the reads of a stream of Consume: %w", err))
		}
		if st.sending {
			if err := req.rc.SetWriteDeadline(past); err != nil {
				errs = append(errs, fmt.Errorf("end the writes of a stream of Consume: %w", err))
			}
		}
		stops = append(stops, consumeStop{cancel: st.stop, cause: st.stopCause})
	}
	clear(cs.consumeReqs)
	cs.mu.Unlock()
	for _, stop := range stops {
		stop.cancel(stop.cause)
	}
	return errors.Join(errs...)
}

// Refused reports whether the request of ctx came after Stop.
func (cs *Conns) Refused(ctx context.Context) bool {
	req, ok := ctx.Value(requestKey{}).(*request)
	if !ok {
		return false
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	_, refused := req.state.(refusedState)
	return refused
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
		if c, ok := ctx.Value(connKey{}).(net.Conn); ok {
			keepConn[c] = true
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
