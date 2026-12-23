// Package conns tracks the connections of the HTTP server and the requests in
// progress on each.
//
// # Lock order
//
// Locks across session, delivery, and connection tracking are acquired in the
// strict order session.Registry.mu -> delivery.Service.mu -> conns.Conns.mu.
// Locks are never inverted and never held across stream.Send or Receive.
//
// # Invariants
//
//   - request.state is guarded by mu and holds one of normalState,
//     refusedState, *txState, or *consumeState (assigned once in add and
//     optionally transitioned from normalState to *txState in AttachTx or to
//     *consumeState in AttachConsume).
//   - *txState remains counted in accepted so Stop waits for active
//     Transaction streams, whereas *consumeState leaves accepted so Stop skips
//     Consume streams.
//   - consumes closes at most once in EndConsumes (guarded by consumesDone).
//     consumeReqs holds every active *consumeState registered before
//     EndConsumes; EndConsumes closes consumes, expires read deadlines, arms
//     bounded future write deadlines via Stream.armWriteDeadlineLocked while
//     sending, records stopCause on streams not already evicted, clears
//     consumeReqs, and invokes cancellation callbacks after releasing mu, so
//     every unblocked Receive, Send, or Worker.Next observes consumes closed
//     without lock inversion.
//   - request.done becomes true under mu in remove before ServeHTTP returns.
//     Stream.Evict and AttachConsume skip ResponseController deadline calls
//     once request.done is true so HTTP/2 never dereferences a cleared writer
//     state and HTTP/1.1 never touches a reused connection.
//   - Stream.Evict records the first non-nil eviction error monotonically
//     under mu, expires the stream read deadline immediately, arms a bounded
//     future write deadline of EvictWriteGrace via armWriteDeadlineLocked
//     when !request.done, cancels the stream context after releasing mu, and
//     returns any joined deadline error. Both Stream.Evict and
//     Conns.EndConsumes share armWriteDeadlineLocked so neither overwrites
//     an already-armed deadline and neither passes a past write deadline,
//     avoiding Go HTTP/2's synchronous RST_STREAM(INTERNAL_ERROR) when firing
//     between stream.Send returning nil and EndSend.
//   - Stream.kind holds the sealed *txState or *consumeState variant, keeping
//     Consume stopCause solely on *consumeState. Stream.BeginSend refuses to
//     start a send after eviction (or after EndConsumes for a *consumeState)
//     without setting sending or setting a write deadline. Stream.EndSend
//     clears sending; when sendErr is nil and Evict or EndConsumes armed the
//     write deadline while sending was true, EndSend clears the write deadline
//     so trailing gRPC status frames are delivered cleanly, whereas a non-nil
//     sendErr leaves the write deadline armed so stalled HTTP/2 DATA bytes
//     still unblock.
package conns

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// Conns tracks HTTP connections, active non-Consume requests, and active
// Consume streams. Its methods are safe for concurrent use.
type Conns struct {
	mu   sync.Mutex
	now  func() time.Time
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

// streamKind is the sealed kind of a Stream, implemented only by *txState and
// *consumeState so Consume-only stopCause lives solely on *consumeState.
type streamKind interface {
	isStreamKind()
	stopErr(consumesDone bool) error
}

type txState struct {
	stream *Stream
}

func (*txState) isRequestState()    {}
func (*txState) isStreamKind()      {}
func (*txState) stopErr(bool) error { return nil }

type consumeState struct {
	stream    *Stream
	stopCause error
}

func (*consumeState) isRequestState() {}
func (*consumeState) isStreamKind()   {}
func (c *consumeState) stopErr(consumesDone bool) error {
	if consumesDone {
		return c.stopCause
	}
	return nil
}

// Stream tracks one Transaction or Consume stream for deadline-backed eviction
// and monotonic error reporting. All fields are unexported and guarded by
// cs.mu.
type Stream struct {
	cs               *Conns
	req              *request
	cancel           context.CancelCauseFunc
	kind             streamKind
	sending          bool
	writeDeadlineSet bool
	evictErr         error
}

// Cancel cancels the stream context with err without marking an eviction.
func (s *Stream) Cancel(err error) {
	s.cancel(err)
}

// EvictWriteGrace is the delay after Stream.Evict or Conns.EndConsumes before
// an active stream.Send hits its write deadline and resets the HTTP/2 stream.
// Using a bounded future deadline outlives the in-process gap between
// stream.Send returning nil and EndSend clearing the deadline, avoiding Go
// HTTP/2's synchronous RST_STREAM(INTERNAL_ERROR) on past write deadlines,
// while still unblocking flow-stalled evictions and SIGTERM drains promptly.
const EvictWriteGrace = 50 * time.Millisecond

// armWriteDeadlineLocked schedules a bounded future write deadline once while
// s is actively sending on an unfinished HTTP request. Callers must hold
// s.cs.mu. It never overwrites an already-armed deadline and never sets a past
// deadline.
func (s *Stream) armWriteDeadlineLocked(label string) error {
	if !s.sending || s.req == nil || s.req.done || s.writeDeadlineSet {
		return nil
	}
	if werr := s.req.rc.SetWriteDeadline(s.cs.now().Add(EvictWriteGrace)); werr != nil {
		return fmt.Errorf("%s: %w", label, werr)
	}
	s.writeDeadlineSet = true
	return nil
}

// Evict records err monotonically if no eviction or stop error is already set,
// expires the stream read deadline immediately (and schedules a future write
// deadline of EvictWriteGrace while inside Send) if the HTTP handler has not
// returned, cancels the stream context outside Conns.mu, and returns any
// deadline error.
func (s *Stream) Evict(err error) error {
	if err == nil {
		return nil
	}
	var derr error
	s.cs.mu.Lock()
	if s.evictErr != nil {
		s.cs.mu.Unlock()
		return nil
	}
	s.evictErr = err
	if s.req != nil && !s.req.done {
		if rerr := s.req.rc.SetReadDeadline(past); rerr != nil {
			derr = errors.Join(derr, fmt.Errorf("evict the reads of a stream: %w", rerr))
		}
		if werr := s.armWriteDeadlineLocked("evict the writes of a stream"); werr != nil {
			derr = errors.Join(derr, werr)
		}
	}
	s.cs.mu.Unlock()
	s.cancel(err)
	return derr
}

// EvictErr returns the first eviction or stop error recorded on s, or nil.
func (s *Stream) EvictErr() error {
	s.cs.mu.Lock()
	err := s.evictErr
	s.cs.mu.Unlock()
	return err
}

// BeginSend marks s as entering stream.Send. If s was already evicted (or
// EndConsumes has already run for a Consume stream), BeginSend returns that
// error without marking s sending or expiring its write deadline.
func (s *Stream) BeginSend() error {
	s.cs.mu.Lock()
	defer s.cs.mu.Unlock()
	if s.evictErr != nil {
		return s.evictErr
	}
	if err := s.kind.stopErr(s.cs.consumesDone); err != nil {
		return err
	}
	s.sending = true
	return nil
}

// EndSend clears the sending state set by BeginSend. When sendErr is nil and
// Evict or EndConsumes armed the write deadline while sending was true,
// EndSend clears the write deadline so trailing status frames can be written
// instead of aborting the HTTP/2 stream with INTERNAL_ERROR. When sendErr is
// non-nil, the armed write deadline stays set so flow-stalled HTTP/2 DATA
// bytes unblock when EvictWriteGrace elapses.
func (s *Stream) EndSend(sendErr error) error {
	s.cs.mu.Lock()
	s.sending = false
	var derr error
	if sendErr == nil && s.writeDeadlineSet && s.req != nil && !s.req.done {
		s.writeDeadlineSet = false
		if werr := s.req.rc.SetWriteDeadline(time.Time{}); werr != nil {
			derr = fmt.Errorf("clear the write deadline of a stream: %w", werr)
		}
	}
	s.cs.mu.Unlock()
	return derr
}

// request is a request in progress.
type request struct {
	// cancel ends the context of the request.
	cancel context.CancelFunc
	rc     *http.ResponseController
	state  requestState
	done   bool
}

// The keys of the values that Conns puts in the contexts of a connection
// and of a request.
type (
	connKey    struct{}
	requestKey struct{}
)

// New returns an empty Conns tracker that reads monotonic time via now when
// scheduling EvictWriteGrace write deadlines. If now is nil, New uses
// clock.Monotonic.
func New(now func() time.Time) *Conns {
	if now == nil {
		now = clock.Monotonic
	}
	return &Conns{
		now:         now,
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
	req.done = true
	switch req.state.(type) {
	case normalState, *txState:
		cs.accepted--
		if cs.accepted == 0 && cs.ended != nil {
			close(cs.ended)
		}
	case refusedState, *consumeState:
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

// AttachTx records that the request of ctx is an interactive Transaction
// stream. Unlike Consume streams, Stop continues to wait for active
// Transaction streams. It returns a derived context canceled on eviction and
// the Stream handle for deadline-backed eviction and send tracking.
func (cs *Conns) AttachTx(ctx context.Context) (txCtx context.Context, stream *Stream) {
	txCtx, rawCancel := context.WithCancelCause(ctx)
	req, _ := ctx.Value(requestKey{}).(*request)
	tst := &txState{}
	st := &Stream{cs: cs, req: req, cancel: rawCancel, kind: tst}
	tst.stream = st
	cs.mu.Lock()
	if req != nil {
		if _, isNormal := req.state.(normalState); isNormal {
			req.state = tst
		}
	}
	cs.mu.Unlock()
	return txCtx, st
}

// AttachConsume records that the request of ctx is a stream of Consume: Stop
// does not wait for it. It returns a derived context canceled with stopCause
// when EndConsumes ends Consume streams (or with the eviction error if Evict
// fires first), the Stream handle for eviction and send tracking, a channel
// closed when EndConsumes runs, and any deadline error if EndConsumes had
// already run before AttachConsume.
func (cs *Conns) AttachConsume(ctx context.Context, stopCause error) (consumeCtx context.Context, stream *Stream, stopped <-chan struct{}, deadlineErr error) {
	consumeCtx, rawCancel := context.WithCancelCause(ctx)
	req, _ := ctx.Value(requestKey{}).(*request)
	cst := &consumeState{stopCause: stopCause}
	st := &Stream{
		cs:     cs,
		req:    req,
		cancel: rawCancel,
		kind:   cst,
	}
	cst.stream = st
	cs.mu.Lock()
	alreadyDone := cs.consumesDone
	if alreadyDone {
		st.evictErr = stopCause
	}
	if req != nil {
		if _, isNormal := req.state.(normalState); isNormal {
			req.state = cst
			cs.accepted--
			if cs.accepted == 0 && cs.ended != nil {
				close(cs.ended)
			}
			if alreadyDone {
				if !req.done {
					if rerr := req.rc.SetReadDeadline(past); rerr != nil {
						deadlineErr = fmt.Errorf("end the reads of a late stream of Consume: %w", rerr)
					}
				}
			} else {
				cs.consumeReqs[req] = cst
			}
		}
	}
	cs.mu.Unlock()
	if alreadyDone {
		rawCancel(stopCause)
	}
	return consumeCtx, st, cs.consumes, deadlineErr
}

// EndConsumes ends the streams of Consume: it closes the channel returned by
// AttachConsume, expires the reads of each stream, schedules a bounded future
// write deadline of EvictWriteGrace (without overwriting an already-armed
// deadline) only for streams currently inside stream.Send so streams blocked
// in HTTP/2 flow control unblock without breaking LEADER_UNAVAILABLE trailers
// on idle streams, pre-SubscribeInit streams, or streams whose Send just
// returned nil, and cancels each Consume context that was not already evicted.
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
		s := st.stream
		if err := req.rc.SetReadDeadline(past); err != nil {
			errs = append(errs, fmt.Errorf("end the reads of a stream of Consume: %w", err))
		}
		if err := s.armWriteDeadlineLocked("end the writes of a stream of Consume"); err != nil {
			errs = append(errs, err)
		}
		if s.evictErr == nil {
			s.evictErr = st.stopCause
			stops = append(stops, consumeStop{cancel: s.cancel, cause: st.stopCause})
		}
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
