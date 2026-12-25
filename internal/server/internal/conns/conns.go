// Package conns tracks the connections of the HTTP server and the requests in
// progress on each.
//
// # Lock order
//
// Locks across session, delivery, and connection tracking are acquired in the
// strict order session.Registry.mu -> delivery.Service.mu -> conns.Conns.mu.
// watchreg.mu is a leaf lock and is never held across session or conns calls.
// Locks are never inverted and never held across stream.Send or Receive.
//
// # Invariants
//
//   - request.state is guarded by mu and holds one of normalState,
//     refusedState, *txState, *consumeState, *cloneState, or *watchState
//     (assigned once in add and optionally transitioned from normalState in
//     AttachTx, AttachConsume, AttachClone, or AttachWatch).
//   - *txState remains counted in accepted so Stop waits for active
//     Transaction streams, whereas *consumeState, *cloneState, and *watchState
//     leave accepted so Stop skips them.
//   - consumes, clones, and watches each close at most once in EndConsumes,
//     EndClones, and EndWatches (guarded by consumesDone, clonesDone, and
//     watchesDone). consumeReqs holds every active *consumeState registered
//     before EndConsumes, cloneReqs holds every active *cloneState registered
//     before EndClones, and watchReqs holds every active *watchState
//     registered before EndWatches. Each end helper closes its channel,
//     expires read deadlines, arms bounded future write deadlines via
//     Stream.armWriteDeadlineLocked while sending, records stopCause on
//     streams not already evicted, clears its map, and invokes cancellation
//     callbacks after releasing mu.
//   - request.done becomes true under mu in remove before ServeHTTP returns.
//     Stream.Evict, AttachConsume, AttachClone, and AttachWatch skip
//     ResponseController deadline calls once request.done is true so HTTP/2
//     never dereferences a cleared writer state and HTTP/1.1 never touches a
//     reused connection.
//   - Stream.Evict records the first non-nil eviction error monotonically
//     under mu, expires the stream read deadline immediately (skipping
//     SetReadDeadline(past) on HTTP/1.1 for server-streaming *cloneState and
//     *watchState streams so net/http's background read does not cancel the
//     connection-level context and poison keep-alive connections), arms a
//     bounded future write deadline of EvictWriteGrace via
//     armWriteDeadlineLocked when !request.done, cancels the stream context
//     after releasing mu, and returns any joined deadline error.
//     Stream.armWriteDeadlineLocked tightens writeDeadline if an earlier
//     deadline is requested (for example Evict tightening a longer send
//     timeout down to EvictWriteGrace) and never loosens an already-armed
//     deadline or passes a past deadline.
//   - Handler wraps each request's ResponseWriter in flushErrWriter so errors
//     returned by FlushError (such as HTTP/2 write timeouts) are preserved
//     even when callers invoke http.Flusher.Flush or
//     http.ResponseController.Flush; Stream.TakeFlushErr returns and clears
//     the joined recorded errors, joining ErrWriteDeadlineExceeded when a
//     non-timeout flush error is taken while writeDeadline is armed and has
//     elapsed.
//   - Stream.kind holds the sealed *txState, *consumeState, *cloneState, or
//     *watchState variant, keeping stopCause solely on *consumeState,
//     *cloneState, and *watchState. Stream.BeginSend (and BeginSendWithTimeout)
//     refuses to start a send after eviction (or after EndConsumes, EndClones,
//     or EndWatches for the matching stream kind) without setting sending or
//     setting a write deadline. Stream.EndSend clears sending; when sendErr is
//     nil and a write deadline was armed while sending was true, EndSend
//     clears the write deadline so trailing gRPC status frames are delivered
//     cleanly, whereas a non-nil sendErr leaves the write deadline armed so
//     stalled HTTP/2 DATA bytes still unblock.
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
	"github.com/osmiadb/osmia/internal/opt"
)

// Conns tracks HTTP connections, active non-Consume/non-Clone/non-Watch
// requests, active Consume streams, active Clone streams, and active Watch
// streams. Its methods are safe for concurrent use.
type Conns struct {
	mu   sync.Mutex
	now  func() time.Time
	open map[net.Conn]*connection
	// accepted counts the requests in progress that came before Stop,
	// except Consume, Clone, and Watch streams.
	accepted int
	// ended is nil before Stop, and is closed when accepted reaches 0 after
	// Stop.
	ended chan struct{}
	// consumes is closed when the server ends the streams of Consume, and
	// consumeReqs holds the streams of Consume in progress before EndConsumes.
	consumes     chan struct{}
	consumesDone bool
	consumeReqs  map[*request]*consumeState
	// clones is closed when the server ends online Clone streams, and
	// cloneReqs holds active Clone streams registered before EndClones.
	clones     chan struct{}
	clonesDone bool
	cloneReqs  map[*request]*cloneState
	// watches is closed when the server ends Watch streams, and
	// watchReqs holds active Watch streams registered before EndWatches.
	watches     chan struct{}
	watchesDone bool
	watchReqs   map[*request]*watchState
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

// streamKind is the sealed kind of a Stream, implemented only by *txState,
// *consumeState, *cloneState, and *watchState.
type streamKind interface {
	isStreamKind()
	stopErr(consumesDone, clonesDone, watchesDone bool) error
	readsBodyAfterAttach() bool
}

type txState struct {
	stream *Stream
}

func (*txState) isRequestState()                {}
func (*txState) isStreamKind()                  {}
func (*txState) stopErr(bool, bool, bool) error { return nil }
func (*txState) readsBodyAfterAttach() bool     { return true }

type stopGroupState struct {
	stream    *Stream
	stopCause error
}

type stoppableState interface {
	requestState
	streamKind
	stopGroup() *stopGroupState
}

type consumeState struct {
	stopGroupState
}

func (*consumeState) isRequestState()              {}
func (*consumeState) isStreamKind()                {}
func (s *consumeState) stopGroup() *stopGroupState { return &s.stopGroupState }
func (s *consumeState) stopErr(consumesDone, _, _ bool) error {
	if consumesDone {
		return s.stopCause
	}
	return nil
}
func (*consumeState) readsBodyAfterAttach() bool { return true }

type cloneState struct {
	stopGroupState
}

func (*cloneState) isRequestState()              {}
func (*cloneState) isStreamKind()                {}
func (s *cloneState) stopGroup() *stopGroupState { return &s.stopGroupState }
func (s *cloneState) stopErr(_, clonesDone, _ bool) error {
	if clonesDone {
		return s.stopCause
	}
	return nil
}
func (*cloneState) readsBodyAfterAttach() bool { return false }

type watchState struct {
	stopGroupState
}

func (*watchState) isRequestState()              {}
func (*watchState) isStreamKind()                {}
func (s *watchState) stopGroup() *stopGroupState { return &s.stopGroupState }
func (s *watchState) stopErr(_, _, watchesDone bool) error {
	if watchesDone {
		return s.stopCause
	}
	return nil
}
func (*watchState) readsBodyAfterAttach() bool { return false }

// Stream tracks one Transaction, Consume, Clone, or Watch stream for
// deadline-backed eviction and monotonic error reporting. All fields are
// unexported and guarded by cs.mu.
type Stream struct {
	cs            *Conns
	req           *request
	cancel        context.CancelCauseFunc
	kind          streamKind
	sending       bool
	writeDeadline opt.Val[time.Time]
	evictErr      error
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

// armWriteDeadlineLocked schedules a bounded future write deadline while s is
// actively sending on an unfinished HTTP request. Callers must hold s.cs.mu.
// It tightens an already-armed deadline when grace yields an earlier timestamp
// and never loosens an earlier deadline or sets a past deadline.
func (s *Stream) armWriteDeadlineLocked(label string, grace time.Duration) error {
	if !s.sending || s.req == nil || s.req.done {
		return nil
	}
	target := s.cs.now().Add(grace)
	if cur, ok := s.writeDeadline.Get(); ok && !target.Before(cur) {
		return nil
	}
	if werr := s.req.rc.SetWriteDeadline(target); werr != nil {
		return fmt.Errorf("%s: %w", label, werr)
	}
	s.writeDeadline = opt.Some(target)
	return nil
}

// Evict records err monotonically if no eviction or stop error is already set.
// If the HTTP handler has not returned, it expires the stream read deadline
// immediately (except for HTTP/1.x Watch and Clone server-streaming streams,
// whose unary request body is already read) and schedules a future write
// deadline of EvictWriteGrace while inside Send. It then cancels the stream
// context outside Conns.mu and returns any deadline error.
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
		if s.req.protoMajor >= 2 || s.kind.readsBodyAfterAttach() {
			if rerr := s.req.rc.SetReadDeadline(past); rerr != nil {
				derr = errors.Join(derr, fmt.Errorf("evict the reads of a stream: %w", rerr))
			}
		}
		if werr := s.armWriteDeadlineLocked("evict the writes of a stream", EvictWriteGrace); werr != nil {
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
// EndConsumes, EndClones, or EndWatches has already run for the matching
// stream kind), BeginSend returns that error without marking s sending or
// expiring its write deadline.
func (s *Stream) BeginSend() error {
	return s.BeginSendWithTimeout(0)
}

// BeginSendWithTimeout behaves like BeginSend and, when timeout > 0, arms a
// write deadline of now + timeout for the duration of the send. A concurrent
// Evict or stop tightens the deadline to EvictWriteGrace.
func (s *Stream) BeginSendWithTimeout(timeout time.Duration) error {
	s.cs.mu.Lock()
	defer s.cs.mu.Unlock()
	if s.evictErr != nil {
		return s.evictErr
	}
	if err := s.kind.stopErr(s.cs.consumesDone, s.cs.clonesDone, s.cs.watchesDone); err != nil {
		return err
	}
	s.sending = true
	if timeout > 0 {
		if err := s.armWriteDeadlineLocked("arm the write deadline of a stream", timeout); err != nil {
			s.sending = false
			return err
		}
	}
	return nil
}

// EndSend clears the sending state set by BeginSend. When sendErr is nil and
// Evict, stop, or BeginSendWithTimeout armed the write deadline while sending
// was true, EndSend clears the write deadline so trailing status frames can be
// written instead of aborting the HTTP/2 stream with INTERNAL_ERROR. When
// sendErr is non-nil, the armed write deadline stays set so flow-stalled
// HTTP/2 DATA bytes unblock when the deadline elapses.
func (s *Stream) EndSend(sendErr error) error {
	s.cs.mu.Lock()
	s.sending = false
	var derr error
	if sendErr == nil && s.writeDeadline.IsSome() && s.req != nil && !s.req.done {
		s.writeDeadline = opt.None[time.Time]()
		if werr := s.req.rc.SetWriteDeadline(time.Time{}); werr != nil {
			derr = fmt.Errorf("clear the write deadline of a stream: %w", werr)
		}
	}
	s.cs.mu.Unlock()
	return derr
}

// ErrWriteDeadlineExceeded marks a flush error taken at or after a stream's
// armed write deadline when the transport error does not already report a
// net.Error timeout.
var ErrWriteDeadlineExceeded error = writeDeadlineExceededError{}

type writeDeadlineExceededError struct{}

func (writeDeadlineExceededError) Error() string   { return "write deadline exceeded" }
func (writeDeadlineExceededError) Timeout() bool   { return true }
func (writeDeadlineExceededError) Temporary() bool { return true }

// TakeFlushErr returns and clears the joined FlushError values captured by
// Handler's ResponseWriter wrapper for s's request. Callers invoke it before
// EndSend clears writeDeadline: when a flush error was recorded, writeDeadline
// is armed, and s.cs.now() has reached or passed that deadline without the
// error already reporting a net.Error timeout, TakeFlushErr joins
// ErrWriteDeadlineExceeded so transport stream-closed races at timeout are
// attributed to the write deadline.
func (s *Stream) TakeFlushErr() error {
	if s.req == nil {
		return nil
	}
	s.cs.mu.Lock()
	err := s.req.flushErr
	s.req.flushErr = nil
	if err != nil && !isTimeoutError(err) {
		if deadline, ok := s.writeDeadline.Get(); ok && !s.cs.now().Before(deadline) {
			err = errors.Join(err, ErrWriteDeadlineExceeded)
		}
	}
	s.cs.mu.Unlock()
	return err
}

func isTimeoutError(err error) bool {
	ne, ok := errors.AsType[net.Error](err)
	return ok && ne.Timeout()
}

// request is a request in progress.
type request struct {
	// cancel ends the context of the request.
	cancel     context.CancelFunc
	rc         *http.ResponseController
	protoMajor int
	state      requestState
	flushErr   error
	done       bool
}

type flushErrWriter struct {
	http.ResponseWriter
	cs  *Conns
	req *request
}

func (w *flushErrWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *flushErrWriter) FlushError() error {
	err := w.req.rc.Flush()
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		w.cs.mu.Lock()
		w.req.flushErr = errors.Join(w.req.flushErr, err)
		w.cs.mu.Unlock()
	}
	return err
}

func (w *flushErrWriter) Flush() {
	_ = w.FlushError()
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
		clones:      make(chan struct{}),
		cloneReqs:   map[*request]*cloneState{},
		watches:     make(chan struct{}),
		watchReqs:   map[*request]*watchState{},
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
		req := &request{cancel: cancel, rc: http.NewResponseController(w), protoMajor: r.ProtoMajor}
		c, _ := ctx.Value(connKey{}).(net.Conn)
		cs.add(c, req)
		defer cs.remove(c, req)
		next.ServeHTTP(&flushErrWriter{ResponseWriter: w, cs: cs, req: req}, r.WithContext(context.WithValue(ctx, requestKey{}, req)))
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
	case refusedState, *consumeState, *cloneState, *watchState:
	}
	delete(cs.consumeReqs, req)
	delete(cs.cloneReqs, req)
	delete(cs.watchReqs, req)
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

func (cs *Conns) attachStoppable(
	ctx context.Context,
	sst stoppableState,
	ch chan struct{},
	done *bool,
	lateLabel string,
	insert func(*request),
) (streamCtx context.Context, stream *Stream, stopped <-chan struct{}, deadlineErr error) {
	streamCtx, rawCancel := context.WithCancelCause(ctx)
	req, _ := ctx.Value(requestKey{}).(*request)
	gs := sst.stopGroup()
	st := &Stream{
		cs:     cs,
		req:    req,
		cancel: rawCancel,
		kind:   sst,
	}
	gs.stream = st
	cs.mu.Lock()
	alreadyDone := *done
	if alreadyDone {
		st.evictErr = gs.stopCause
	}
	if req != nil && !req.done {
		if _, isNormal := req.state.(normalState); isNormal {
			req.state = sst
			cs.accepted--
			if cs.accepted == 0 && cs.ended != nil {
				close(cs.ended)
			}
			if alreadyDone {
				if rerr := req.rc.SetReadDeadline(past); rerr != nil {
					deadlineErr = fmt.Errorf("%s: %w", lateLabel, rerr)
				}
			} else {
				insert(req)
			}
		}
	}
	cs.mu.Unlock()
	if alreadyDone {
		rawCancel(gs.stopCause)
	}
	return streamCtx, st, ch, deadlineErr
}

// AttachConsume records that the request of ctx is a stream of Consume: Stop
// does not wait for it. It returns a derived context canceled with stopCause
// when EndConsumes ends Consume streams (or with the eviction error if Evict
// fires first), the Stream handle for eviction and send tracking, a channel
// closed when EndConsumes runs, and any deadline error if EndConsumes had
// already run before AttachConsume.
func (cs *Conns) AttachConsume(ctx context.Context, stopCause error) (consumeCtx context.Context, stream *Stream, stopped <-chan struct{}, deadlineErr error) {
	sst := &consumeState{stopGroupState: stopGroupState{stopCause: stopCause}}
	return cs.attachStoppable(ctx, sst, cs.consumes, &cs.consumesDone, "end the reads of a late stream of Consume", func(req *request) {
		cs.consumeReqs[req] = sst
	})
}

// AttachClone records that the request of ctx is an online Clone stream: Stop
// does not wait for it, and EndClones ends it immediately on SIGTERM.
func (cs *Conns) AttachClone(ctx context.Context, stopCause error) (cloneCtx context.Context, stream *Stream, stopped <-chan struct{}, deadlineErr error) {
	sst := &cloneState{stopGroupState: stopGroupState{stopCause: stopCause}}
	return cs.attachStoppable(ctx, sst, cs.clones, &cs.clonesDone, "end the reads of a late stream of Clone", func(req *request) {
		cs.cloneReqs[req] = sst
	})
}

// AttachWatch records that the request of ctx is a Watch stream: Stop does
// not wait for it, and EndWatches ends it immediately when shutdown begins.
// A late attach after EndWatches returns a canceled watchCtx and nil
// stopCause error; stream.EvictErr and BeginSend report stopCause, and
// deadlineErr reports any failure expiring the request read deadline.
func (cs *Conns) AttachWatch(ctx context.Context, stopCause error) (watchCtx context.Context, stream *Stream, stopped <-chan struct{}, deadlineErr error) {
	sst := &watchState{stopCause: stopCause}
	return cs.attachStoppable(ctx, sst, cs.watches, &cs.watchesDone, "end the reads of a late stream of Watch", func(req *request) {
		cs.watchReqs[req] = sst
	})
}

type pendingStop struct {
	req   *request
	state *stopGroupState
}

func (cs *Conns) endStoppable(done *bool, ch chan struct{}, readLabel, writeLabel string, drain func() []pendingStop) error {
	type streamStop struct {
		cancel context.CancelCauseFunc
		cause  error
	}
	cs.mu.Lock()
	if *done {
		cs.mu.Unlock()
		return nil
	}
	*done = true
	close(ch)
	pending := drain()
	var (
		errs  []error
		stops []streamStop
	)
	for _, p := range pending {
		s := p.state.stream
		if err := p.req.rc.SetReadDeadline(past); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", readLabel, err))
		}
		if err := s.armWriteDeadlineLocked(writeLabel, EvictWriteGrace); err != nil {
			errs = append(errs, err)
		}
		if s.evictErr == nil {
			s.evictErr = p.state.stopCause
			stops = append(stops, streamStop{cancel: s.cancel, cause: p.state.stopCause})
		}
	}
	cs.mu.Unlock()
	for _, stop := range stops {
		stop.cancel(stop.cause)
	}
	return errors.Join(errs...)
}

// EndConsumes ends the streams of Consume: it closes the channel returned by
// AttachConsume, expires the reads of each stream, schedules a bounded future
// write deadline of EvictWriteGrace (without overwriting an already-armed
// deadline) only for streams currently inside stream.Send so streams blocked
// in HTTP/2 flow control unblock without breaking LEADER_UNAVAILABLE trailers
// on idle streams, pre-SubscribeInit streams, or streams whose Send just
// returned nil, and cancels each Consume context that was not already evicted.
func (cs *Conns) EndConsumes() error {
	return cs.endStoppable(&cs.consumesDone, cs.consumes, "end the reads of a stream of Consume", "end the writes of a stream of Consume", func() []pendingStop {
		out := make([]pendingStop, 0, len(cs.consumeReqs))
		for req, st := range cs.consumeReqs {
			out = append(out, pendingStop{req: req, state: &st.stopGroupState})
		}
		clear(cs.consumeReqs)
		return out
	})
}

// EndClones ends active online Clone streams immediately, expiring reads and
// tightening any active Send write deadline to EvictWriteGrace.
func (cs *Conns) EndClones() error {
	return cs.endStoppable(&cs.clonesDone, cs.clones, "end the reads of a stream of Clone", "end the writes of a stream of Clone", func() []pendingStop {
		out := make([]pendingStop, 0, len(cs.cloneReqs))
		for req, st := range cs.cloneReqs {
			out = append(out, pendingStop{req: req, state: &st.stopGroupState})
		}
		clear(cs.cloneReqs)
		return out
	})
}

// EndWatches ends active Watch streams immediately, expiring reads and
// tightening any active Send write deadline to EvictWriteGrace.
func (cs *Conns) EndWatches() error {
	return cs.endStoppable(&cs.watchesDone, cs.watches, "end the reads of a stream of Watch", "end the writes of a stream of Watch", func() []pendingStop {
		out := make([]pendingStop, 0, len(cs.watchReqs))
		for req, st := range cs.watchReqs {
			out = append(out, pendingStop{req: req, state: &st.stopGroupState})
		}
		clear(cs.watchReqs)
		return out
	})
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
