package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"
)

// conns tracks the connections of the HTTP server and the requests in
// progress on each. When the server begins to stop, conns tells the requests
// that came before from the new ones, which the server refuses, and lets the
// server wait for the requests that came before. At the limit of that wait,
// it lets the server close the connections one by one. Its methods are safe
// for concurrent use.
type conns struct {
	mu   sync.Mutex
	open map[net.Conn]*connection
	// stopped is true after stop. A request that comes then is refused.
	stopped bool
	// accepted counts the requests in progress that came before stop,
	// except the streams of Consume.
	accepted int
	// ended is closed when accepted reaches 0 after stop.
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

// request is a request in progress.
type request struct {
	// cancel ends the context of the request.
	cancel context.CancelFunc
	rc     *http.ResponseController
	// refused is true when the request came after stop, consume is true
	// for a stream of Consume, which the stop does not wait for, and
	// sending is true while a stream of Consume is inside stream.Send.
	refused bool
	consume bool
	sending bool
}

// The keys of the values that conns puts in the contexts of a connection
// and of a request.
type (
	connKey    struct{}
	requestKey struct{}
)

func newConns() *conns {
	return &conns{open: map[net.Conn]*connection{}, consumes: make(chan struct{}), consumeReqs: map[*request]struct{}{}}
}

// connContext is the ConnContext of the HTTP server. It puts the connection
// c in the context of each request on c.
func (*conns) connContext(ctx context.Context, c net.Conn) context.Context {
	return context.WithValue(ctx, connKey{}, c)
}

// connState is the ConnState of the HTTP server. The server reports each
// connection as new before it reads a request on it.
func (cs *conns) connState(c net.Conn, s http.ConnState) {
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

// handler returns next with the record of each request in progress. The
// context of each request has the record.
func (cs *conns) handler(next http.Handler) http.Handler {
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

func (cs *conns) add(c net.Conn, req *request) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	req.refused = cs.stopped
	if !req.refused {
		cs.accepted++
	}
	if cn, ok := cs.open[c]; ok {
		cn.requests[req] = struct{}{}
	}
}

func (cs *conns) remove(c net.Conn, req *request) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if !req.refused && !req.consume {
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

// stop marks each request that comes from now on as refused. It returns a
// channel that is closed when the requests in progress, which came before,
// have ended.
func (cs *conns) stop() <-chan struct{} {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.stopped = true
	cs.ended = make(chan struct{})
	if cs.accepted == 0 {
		close(cs.ended)
	}
	return cs.ended
}

// consume records that the request of ctx is a stream of Consume: the stop
// does not wait for it. It returns a channel that is closed when the server
// ends the streams of Consume, after the other requests in progress. A
// stream that the server ends then gets the end of its reads, so that a
// read of a message that the client does not send returns.
func (cs *conns) consume(ctx context.Context) <-chan struct{} {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	req, ok := ctx.Value(requestKey{}).(*request)
	if ok && !req.refused && !req.consume {
		req.consume = true
		cs.consumeReqs[req] = struct{}{}
		cs.accepted--
		if cs.accepted == 0 && cs.ended != nil {
			close(cs.ended)
		}
		if cs.consumesDone {
			_ = req.rc.SetReadDeadline(past)
		}
	}
	return cs.consumes
}

// beginConsumeSend records that the stream of Consume of ctx is entering
// stream.Send. It returns false when endConsumes has already ended the
// streams of Consume, so the caller returns LEADER_UNAVAILABLE without
// starting a write or expiring the write deadline of the stream.
func (cs *conns) beginConsumeSend(ctx context.Context) bool {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.consumesDone {
		return false
	}
	if req, ok := ctx.Value(requestKey{}).(*request); ok && req.consume {
		req.sending = true
	}
	return true
}

// endConsumeSend clears the sending state set by beginConsumeSend. Do not
// reset SetWriteDeadline here: if endConsumes expired the write deadline
// while stream.Send was blocked in HTTP/2 flow control, keeping it expired
// prevents handlerDone from stalling on buffered DATA bytes.
func (cs *conns) endConsumeSend(ctx context.Context) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if req, ok := ctx.Value(requestKey{}).(*request); ok {
		req.sending = false
	}
}

// endConsumes ends the streams of Consume: it closes the channel of consume,
// ends the reads of each stream, and ends the writes only of streams currently
// inside stream.Send so streams blocked in HTTP/2 flow control unblock without
// breaking LEADER_UNAVAILABLE trailers on idle or pre-SubscribeInit streams.
func (cs *conns) endConsumes() error {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.consumesDone {
		return nil
	}
	cs.consumesDone = true
	close(cs.consumes)
	var errs []error
	for req := range cs.consumeReqs {
		if err := req.rc.SetReadDeadline(past); err != nil {
			errs = append(errs, fmt.Errorf("end the reads of a stream of Consume: %w", err))
		}
		if req.sending {
			if err := req.rc.SetWriteDeadline(past); err != nil {
				errs = append(errs, fmt.Errorf("end the writes of a stream of Consume: %w", err))
			}
		}
	}
	return errors.Join(errs...)
}

// refused reports whether the request of ctx came after stop.
func (*conns) refused(ctx context.Context) bool {
	req, ok := ctx.Value(requestKey{}).(*request)
	return ok && req.refused
}

// past is a deadline that has passed. A read or a write with it ends at
// once.
var past = time.Unix(1, 0)

// closeAfter closes each connection that the HTTP server tracks, except the
// connections of the requests whose contexts are in answers. A request in
// answers still sends its answer. Its connection closes by itself after the
// answer: HTTP/1.1 closes the connection after each response while the
// server stops, and HTTP/2 closes it after the last stream, because the
// server sent GOAWAY. closeAfter ends the other requests on such a
// connection: it ends their contexts, and their reads and writes. Then it
// waits until the connections of answers closed.
//
// The caller has begun Shutdown of the HTTP server, so no new connection
// comes, and a connection takes no new request after its answer.
func (cs *conns) closeAfter(answers []context.Context) error {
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
