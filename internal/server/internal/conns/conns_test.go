package conns

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
)

// connsAnswer is what the handler of /answer writes.
const connsAnswer = "the answer"

// connsResult is the body of a response, or the error that ended the
// request.
type connsResult struct {
	body string
	err  error
}

// connsGet sends GET p with tr, and sends its result to results.
func connsGet(tr *http.Transport, p string, results chan<- connsResult) {
	req, err := http.NewRequest(http.MethodGet, "http://pipe"+p, nil)
	if err != nil {
		results <- connsResult{err: err}
		return
	}
	res, err := tr.RoundTrip(req)
	if err != nil {
		results <- connsResult{err: err}
		return
	}
	b, err := io.ReadAll(res.Body)
	results <- connsResult{body: string(b), err: errors.Join(err, res.Body.Close())}
}

func testNow() clock.Mono { return clock.MonoFromElapsed(1000 * time.Second) }

// TestCloseAfterClosesAConnectionOfAnAnswerAfterTheAnswer runs three
// requests at the limit of the wait after SIGTERM. An HTTP/2 connection
// carries the request that answers, and another request. An HTTP/1.1
// connection carries a third request. CloseAfter closes the HTTP/1.1
// connection at once, and ends the other request on the HTTP/2 connection.
// The answer still reaches the client, and CloseAfter returns after the
// HTTP/2 connection closed.
func TestCloseAfterClosesAConnectionOfAnAnswerAfterTheAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := New(testNow)
		answers := make(chan context.Context, 1)
		release := make(chan struct{})
		mux := http.NewServeMux()
		mux.HandleFunc("GET /answer", func(w http.ResponseWriter, r *http.Request) {
			answers <- r.Context()
			<-release
			if _, err := io.WriteString(w, connsAnswer); err != nil {
				t.Errorf("write the answer: %v", err)
			}
		})
		mux.HandleFunc("GET /other", func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		hs := &http.Server{Handler: cs.Handler(mux), Protocols: &protocols, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()

		dial := func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }
		var h2, h1 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		h1.SetHTTP1(true)
		trH2 := &http.Transport{Protocols: &h2, DialContext: dial}
		trH1 := &http.Transport{Protocols: &h1, DialContext: dial}
		defer trH2.CloseIdleConnections()
		defer trH1.CloseIdleConnections()
		otherH2, answer, otherH1 := make(chan connsResult, 1), make(chan connsResult, 1), make(chan connsResult, 1)
		go connsGet(trH2, "/other", otherH2)
		synctest.Wait()
		// The transport has its connection, so the answer comes on it.
		go connsGet(trH2, "/answer", answer)
		go connsGet(trH1, "/other", otherH1)
		answerCtx := <-answers
		synctest.Wait()

		// The limit passed: Shutdown has begun.
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := hs.Shutdown(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Shutdown with an ended context = %v, want the end of the context", err)
		}
		closed := make(chan error, 1)
		go func() { closed <- cs.CloseAfter([]context.Context{answerCtx}) }()
		synctest.Wait()
		if got := <-otherH1; got.err == nil {
			t.Errorf("the request on the HTTP/1.1 connection got %q, want the end of the connection", got.body)
		}
		if len(otherH2) != 1 {
			t.Error("the other request on the HTTP/2 connection of the answer did not end")
		}
		if len(closed) != 0 {
			t.Fatal("CloseAfter returned before the answer")
		}

		close(release)
		if got := <-answer; got.err != nil || got.body != connsAnswer {
			t.Errorf("the request that answers got %q and the error %v, want %q", got.body, got.err, connsAnswer)
		}
		if err := <-closed; err != nil {
			t.Errorf("CloseAfter = %v, want nil", err)
		}
		if err := hs.Close(); err != nil {
			t.Errorf("close the server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve returned %v, want %v", err, http.ErrServerClosed)
		}
	})
}

// TestBeginSendReturnsErrorAfterEndConsumes verifies that Stream.BeginSend
// returns stopCause without setting sending or expiring the write deadline
// once EndConsumes has already ended Consume streams (SIGTERM before
// SubscribeResult send), and that Stream.EndSend clears sending so a
// subsequent EndConsumes leaves the write deadline intact.
func TestBeginSendReturnsErrorAfterEndConsumes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := New(testNow)
		entered := make(chan struct{})
		release := make(chan struct{})
		stopCause := errors.New("stop consume")
		mux := http.NewServeMux()
		mux.HandleFunc("GET /consume", func(w http.ResponseWriter, r *http.Request) {
			consumeCtx, stream, stopped, derr := cs.AttachConsume(r.Context(), stopCause)
			if derr != nil {
				t.Errorf("AttachConsume: %v", derr)
			}
			defer stream.Cancel(nil)
			req, ok := r.Context().Value(requestKey{}).(*request)
			if !ok {
				t.Errorf("request missing from context")
				return
			}
			isSending := func() bool {
				cs.mu.Lock()
				st, ok := req.state.(*consumeState)
				cs.mu.Unlock()
				if !ok {
					return false
				}
				st.stream.req.ioMu.Lock()
				defer st.stream.req.ioMu.Unlock()
				return st.stream.sending
			}
			if err := stream.BeginSend(); err != nil {
				t.Errorf("BeginSend before EndConsumes = %v, want nil", err)
				return
			}
			if !isSending() {
				t.Errorf("stream.sending after BeginSend = false, want true")
			}
			if err := stream.EndSend(nil); err != nil {
				t.Errorf("EndSend: %v", err)
				return
			}
			if isSending() {
				t.Errorf("stream.sending after EndSend = true, want false")
			}
			close(entered)
			<-release
			select {
			case <-stopped:
			default:
				t.Errorf("stopped channel is open after EndConsumes")
			}
			if !errors.Is(context.Cause(consumeCtx), stopCause) {
				t.Errorf("consumeCtx cause after EndConsumes = %v, want %v", context.Cause(consumeCtx), stopCause)
			}
			if err := stream.BeginSend(); !errors.Is(err, stopCause) {
				t.Errorf("BeginSend after EndConsumes = %v, want %v", err, stopCause)
			}
			if isSending() {
				t.Errorf("stream.sending after rejected BeginSend = true, want false")
			}
			if _, err := io.WriteString(w, connsAnswer); err != nil {
				t.Errorf("write response after rejected BeginSend: %v", err)
			}
		})
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		hs := &http.Server{Handler: cs.Handler(mux), Protocols: &protocols, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()

		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &h2, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }}
		defer tr.CloseIdleConnections()

		resCh := make(chan connsResult, 1)
		go connsGet(tr, "/consume", resCh)
		<-entered
		synctest.Wait()

		cs.Stop()
		if err := cs.EndConsumes(); err != nil {
			t.Fatalf("EndConsumes = %v, want nil", err)
		}
		close(release)

		if got := <-resCh; got.err != nil || got.body != connsAnswer {
			t.Fatalf("response after rejected BeginConsumeSend = %+v, want %q and nil err", got, connsAnswer)
		}
		if err := hs.Close(); err != nil {
			t.Errorf("close the server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve returned %v, want %v", err, http.ErrServerClosed)
		}
	})
}

// TestStopWaitsForNormalRequestsAndSkipsConsume verifies that Stop waits for
// normal requests, unblocks as soon as the only remaining request promotes to
// a Consume stream, marks subsequent requests as Refused, and that
// AttachConsume called after EndConsumes immediately cancels its context.
func TestStopWaitsForNormalRequestsAndSkipsConsume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := New(testNow)
		stopCause := errors.New("stop consume")
		promote := make(chan struct{})
		releaseConsume := make(chan struct{})
		inHandler := make(chan struct{})
		mux := http.NewServeMux()
		mux.HandleFunc("GET /stream", func(_ http.ResponseWriter, r *http.Request) {
			close(inHandler)
			<-promote
			consumeCtx, stream, _, derr := cs.AttachConsume(r.Context(), stopCause)
			if derr != nil {
				t.Errorf("AttachConsume: %v", derr)
			}
			defer stream.Cancel(nil)
			<-consumeCtx.Done()
			if !errors.Is(context.Cause(consumeCtx), stopCause) {
				t.Errorf("consumeCtx cause = %v, want %v", context.Cause(consumeCtx), stopCause)
			}
			<-releaseConsume
		})
		mux.HandleFunc("GET /late", func(_ http.ResponseWriter, r *http.Request) {
			if !cs.Refused(r.Context()) {
				t.Errorf("request after Stop was not marked Refused")
			}
			consumeCtx, stream, stopped, derr := cs.AttachConsume(r.Context(), stopCause)
			if derr != nil {
				t.Errorf("AttachConsume: %v", derr)
			}
			defer stream.Cancel(nil)
			select {
			case <-stopped:
			default:
				t.Errorf("stopped channel is open for late AttachConsume")
			}
			if !errors.Is(context.Cause(consumeCtx), stopCause) {
				t.Errorf("late consumeCtx cause = %v, want %v", context.Cause(consumeCtx), stopCause)
			}
		})
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		hs := &http.Server{Handler: cs.Handler(mux), Protocols: &protocols, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()
		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &h2, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }}
		defer tr.CloseIdleConnections()

		streamRes := make(chan connsResult, 1)
		go connsGet(tr, "/stream", streamRes)
		<-inHandler
		synctest.Wait()

		ended := cs.Stop()
		select {
		case <-ended:
			t.Fatal("ended closed while a normal request was still active")
		default:
		}
		// Calling Stop a second time returns the same ended channel.
		if again := cs.Stop(); again != ended {
			t.Fatal("second Stop returned a different ended channel")
		}

		close(promote)
		synctest.Wait()
		select {
		case <-ended:
		default:
			t.Fatal("ended stayed open after the active request promoted to Consume")
		}

		if err := cs.EndConsumes(); err != nil {
			t.Fatalf("EndConsumes = %v, want nil", err)
		}
		// Calling EndConsumes a second time is a no-op.
		if err := cs.EndConsumes(); err != nil {
			t.Fatalf("second EndConsumes = %v, want nil", err)
		}
		lateRes := make(chan connsResult, 1)
		go connsGet(tr, "/late", lateRes)
		if got := <-lateRes; got.err != nil {
			t.Fatalf("late request failed: %v", got.err)
		}

		close(releaseConsume)
		if got := <-streamRes; got.err != nil {
			t.Fatalf("stream request failed: %v", got.err)
		}
		if err := hs.Close(); err != nil {
			t.Errorf("close the server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve returned %v, want %v", err, http.ErrServerClosed)
		}
	})
}

// TestStopWaitsUntilNormalRequestReturns verifies that remove decrements
// accepted and closes the channel returned by Stop once an in-flight normal
// request returns.
func TestStopWaitsUntilNormalRequestReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := New(testNow)
		entered := make(chan struct{})
		release := make(chan struct{})
		mux := http.NewServeMux()
		mux.HandleFunc("GET /normal", func(w http.ResponseWriter, _ *http.Request) {
			close(entered)
			<-release
			if _, err := io.WriteString(w, connsAnswer); err != nil {
				t.Errorf("write normal response: %v", err)
			}
		})
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		hs := &http.Server{Handler: cs.Handler(mux), Protocols: &protocols, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()
		closed := false
		defer func() {
			if !closed {
				if err := hs.Close(); err != nil {
					t.Errorf("close the server: %v", err)
				}
				if err := <-served; !errors.Is(err, http.ErrServerClosed) {
					t.Errorf("Serve returned %v, want %v", err, http.ErrServerClosed)
				}
			}
		}()

		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &h2, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }}
		defer tr.CloseIdleConnections()

		resCh := make(chan connsResult, 1)
		go connsGet(tr, "/normal", resCh)
		<-entered
		synctest.Wait()

		ended := cs.Stop()
		select {
		case <-ended:
			t.Fatal("ended closed while a normal request was still active")
		default:
		}

		close(release)
		if got := <-resCh; got.err != nil || got.body != connsAnswer {
			t.Fatalf("normal request = %+v, want %q and nil err", got, connsAnswer)
		}
		synctest.Wait()
		select {
		case <-ended:
		default:
			t.Fatal("ended stayed open after the normal request returned")
		}
		closed = true
		if err := hs.Close(); err != nil {
			t.Errorf("close the server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve returned %v, want %v", err, http.ErrServerClosed)
		}
	})
}

func TestTxStreamEvictionAndStopWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := New(testNow)
		evictCause := errors.New("token revoked")
		secondCause := errors.New("later error")
		entered := make(chan struct{})
		release := make(chan struct{})
		var streamHandle *Stream
		mux := http.NewServeMux()
		mux.HandleFunc("GET /tx", func(w http.ResponseWriter, r *http.Request) {
			txCtx, st := cs.AttachTx(r.Context())
			defer st.Cancel(nil)
			streamHandle = st
			if err := st.BeginSend(); err != nil {
				t.Errorf("BeginSend before Evict = %v, want nil", err)
			}
			if err := st.EndSend(nil); err != nil {
				t.Errorf("EndSend: %v", err)
			}
			close(entered)
			<-txCtx.Done()
			if !errors.Is(context.Cause(txCtx), evictCause) {
				t.Errorf("txCtx cause = %v, want %v", context.Cause(txCtx), evictCause)
			}
			if !errors.Is(st.EvictErr(), evictCause) {
				t.Errorf("EvictErr = %v, want %v", st.EvictErr(), evictCause)
			}
			if err := st.BeginSend(); !errors.Is(err, evictCause) {
				t.Errorf("BeginSend after Evict = %v, want %v", err, evictCause)
			}
			<-release
			if _, err := io.WriteString(w, connsAnswer); err != nil {
				t.Errorf("write response after idle Evict: %v", err)
			}
		})
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		hs := &http.Server{Handler: cs.Handler(mux), Protocols: &protocols, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()
		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &h2, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }}
		defer tr.CloseIdleConnections()

		resCh := make(chan connsResult, 1)
		go connsGet(tr, "/tx", resCh)
		<-entered
		synctest.Wait()

		// Stop waits for active Transaction streams.
		ended := cs.Stop()
		select {
		case <-ended:
			t.Fatal("Stop did not wait for active Transaction stream")
		default:
		}

		// Evict is monotonic and does not expire write deadline while idle.
		if err := streamHandle.Evict(evictCause); err != nil {
			t.Fatalf("first Evict: %v", err)
		}
		if err := streamHandle.Evict(secondCause); err != nil {
			t.Fatalf("second Evict: %v", err)
		}
		if !errors.Is(streamHandle.EvictErr(), evictCause) {
			t.Fatalf("second Evict overwrote cause: got %v, want %v", streamHandle.EvictErr(), evictCause)
		}
		close(release)
		if got := <-resCh; got.err != nil || got.body != connsAnswer {
			t.Fatalf("idle evicted tx response = %+v, want %q and nil err", got, connsAnswer)
		}
		synctest.Wait()
		select {
		case <-ended:
		default:
			t.Fatal("ended did not close after Transaction stream returned")
		}
		if err := hs.Close(); err != nil {
			t.Errorf("close the server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve returned %v, want %v", err, http.ErrServerClosed)
		}
	})
}

func TestConsumeEvictBeforeEndConsumesWins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := New(testNow)
		stopCause := errors.New("server stopping")
		evictCause := errors.New("token expired")
		var st *Stream
		entered := make(chan struct{})
		release := make(chan struct{})
		mux := http.NewServeMux()
		mux.HandleFunc("GET /consume", func(_ http.ResponseWriter, r *http.Request) {
			_, stream, _, derr := cs.AttachConsume(r.Context(), stopCause)
			if derr != nil {
				t.Errorf("AttachConsume: %v", derr)
			}
			defer stream.Cancel(nil)
			st = stream
			close(entered)
			<-release
		})
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		hs := &http.Server{Handler: cs.Handler(mux), Protocols: &protocols, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()
		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &h2, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }}
		defer tr.CloseIdleConnections()

		resCh := make(chan connsResult, 1)
		go connsGet(tr, "/consume", resCh)
		<-entered
		synctest.Wait()

		if err := st.Evict(evictCause); err != nil {
			t.Fatalf("Evict: %v", err)
		}
		if err := cs.EndConsumes(); err != nil {
			t.Fatalf("EndConsumes: %v", err)
		}
		if !errors.Is(st.EvictErr(), evictCause) {
			t.Fatalf("EvictErr after Evict then EndConsumes = %v, want %v", st.EvictErr(), evictCause)
		}
		if err := st.BeginSend(); !errors.Is(err, evictCause) {
			t.Fatalf("BeginSend after Evict then EndConsumes = %v, want %v", err, evictCause)
		}
		close(release)
		<-resCh
		if err := hs.Close(); err != nil {
			t.Errorf("close the server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve returned %v, want %v", err, http.ErrServerClosed)
		}
	})
}

func TestEvictAfterHTTP2ServeHTTPReturnsDoesNotPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := New(testNow)
		streamCh := make(chan *Stream, 1)
		mux := http.NewServeMux()
		mux.HandleFunc("GET /tx", func(w http.ResponseWriter, r *http.Request) {
			_, st := cs.AttachTx(r.Context())
			defer st.Cancel(nil)
			streamCh <- st
			if _, err := io.WriteString(w, connsAnswer); err != nil {
				t.Errorf("write response: %v", err)
			}
		})
		var protocols http.Protocols
		protocols.SetUnencryptedHTTP2(true)
		hs := &http.Server{Handler: cs.Handler(mux), Protocols: &protocols, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()

		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &h2, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }}
		defer tr.CloseIdleConnections()

		resCh := make(chan connsResult, 1)
		go connsGet(tr, "/tx", resCh)
		st := <-streamCh
		if got := <-resCh; got.err != nil || got.body != connsAnswer {
			t.Fatalf("GET /tx = %+v, want %q and nil err", got, connsAnswer)
		}
		// Ensure ServeHTTP and http2.responseWriter.handlerDone have completed.
		synctest.Wait()

		evictCause := errors.New("late eviction")
		if err := st.Evict(evictCause); err != nil {
			t.Fatalf("post-return Evict = %v, want nil", err)
		}
		if !errors.Is(st.EvictErr(), evictCause) {
			t.Fatalf("post-return EvictErr = %v, want %v", st.EvictErr(), evictCause)
		}
		if err := hs.Close(); err != nil {
			t.Errorf("close the server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve returned %v, want %v", err, http.ErrServerClosed)
		}
	})
}

type failingDeadlineWriter struct {
	header         http.Header
	readErr        error
	writeErr       error
	writeClearErr  error
	reads          int
	writes         int
	writeDeadlines []time.Time
}

func (w *failingDeadlineWriter) Header() http.Header         { return w.header }
func (w *failingDeadlineWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *failingDeadlineWriter) WriteHeader(int)             {}
func (w *failingDeadlineWriter) SetReadDeadline(time.Time) error {
	w.reads++
	return w.readErr
}
func (w *failingDeadlineWriter) SetWriteDeadline(t time.Time) error {
	w.writes++
	w.writeDeadlines = append(w.writeDeadlines, t)
	if t.IsZero() && w.writeClearErr != nil {
		return w.writeClearErr
	}
	return w.writeErr
}

func TestEndSendClearsWriteDeadlineOnlyOnNilSendErr(t *testing.T) {
	evictCause := errors.New("token expired")
	sendErr := errors.New("stream blocked")
	clearErr := errors.New("clear write deadline failed")

	// Nil sendErr after Evict armed the grace write deadline clears it back to zero.
	{
		cs := New(testNow)
		fw := &failingDeadlineWriter{header: http.Header{}}
		var derr error
		before := testNow()
		cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, st := cs.AttachTx(r.Context())
			defer st.Cancel(nil)
			if err := st.BeginSend(); err != nil {
				t.Errorf("BeginSend: %v", err)
				return
			}
			if err := st.Evict(evictCause); err != nil {
				t.Errorf("Evict: %v", err)
				return
			}
			derr = st.EndSend(nil)
		})).ServeHTTP(fw, httptestRequest(t))
		if derr != nil {
			t.Fatalf("EndSend(nil) = %v, want nil", derr)
		}
		if len(fw.writeDeadlines) != 2 || fw.writeDeadlines[0].Before(clock.Deadline(before.Add(EvictWriteGrace))) || !fw.writeDeadlines[1].IsZero() {
			t.Fatalf("write deadlines = %v, want [>= %v, zero]", fw.writeDeadlines, clock.Deadline(before.Add(EvictWriteGrace)))
		}
	}

	// Non-nil sendErr leaves the grace write deadline armed so stalled HTTP/2
	// DATA bytes unblock when the grace window expires.
	{
		cs := New(testNow)
		fw := &failingDeadlineWriter{header: http.Header{}}
		var derr error
		before := testNow()
		cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, st := cs.AttachTx(r.Context())
			defer st.Cancel(nil)
			if err := st.BeginSend(); err != nil {
				t.Errorf("BeginSend: %v", err)
				return
			}
			if err := st.Evict(evictCause); err != nil {
				t.Errorf("Evict: %v", err)
				return
			}
			derr = st.EndSend(sendErr)
		})).ServeHTTP(fw, httptestRequest(t))
		if derr != nil {
			t.Fatalf("EndSend(sendErr) = %v, want nil", derr)
		}
		if len(fw.writeDeadlines) != 1 || fw.writeDeadlines[0].Before(clock.Deadline(before.Add(EvictWriteGrace))) {
			t.Fatalf("write deadlines = %v, want [>= %v] only", fw.writeDeadlines, clock.Deadline(before.Add(EvictWriteGrace)))
		}
	}

	// Clear error is returned to the caller.
	{
		cs := New(testNow)
		fw := &failingDeadlineWriter{header: http.Header{}, writeClearErr: clearErr}
		var derr error
		cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, st := cs.AttachTx(r.Context())
			defer st.Cancel(nil)
			if err := st.BeginSend(); err != nil {
				t.Errorf("BeginSend: %v", err)
				return
			}
			if err := st.Evict(evictCause); err != nil {
				t.Errorf("Evict: %v", err)
				return
			}
			derr = st.EndSend(nil)
		})).ServeHTTP(fw, httptestRequest(t))
		if !errors.Is(derr, clearErr) {
			t.Fatalf("EndSend(nil) error = %v, want %v", derr, clearErr)
		}
	}

	// After ServeHTTP completes (req.done == true), EndSend(nil) skips clearing.
	{
		cs := New(testNow)
		fw := &failingDeadlineWriter{header: http.Header{}}
		var st *Stream
		before := testNow()
		cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, st = cs.AttachTx(r.Context())
			if err := st.BeginSend(); err != nil {
				t.Errorf("BeginSend: %v", err)
				return
			}
			if err := st.Evict(evictCause); err != nil {
				t.Errorf("Evict: %v", err)
			}
		})).ServeHTTP(fw, httptestRequest(t))
		defer st.Cancel(nil)
		if derr := st.EndSend(nil); derr != nil {
			t.Fatalf("post-done EndSend(nil) = %v, want nil", derr)
		}
		if len(fw.writeDeadlines) != 1 || fw.writeDeadlines[0].Before(clock.Deadline(before.Add(EvictWriteGrace))) {
			t.Fatalf("post-done write deadlines = %v, want [>= %v] only", fw.writeDeadlines, clock.Deadline(before.Add(EvictWriteGrace)))
		}
	}
}

func TestEvictReturnsDeadlineErrorAndSkipsAfterDone(t *testing.T) {
	cs := New(testNow)
	readErr := errors.New("read deadline failed")
	writeErr := errors.New("write deadline failed")
	evictCause := errors.New("token revoked")

	fw := &failingDeadlineWriter{header: http.Header{}, readErr: readErr, writeErr: writeErr}
	var gotEvictErr error
	h := cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, st := cs.AttachTx(r.Context())
		defer st.Cancel(nil)
		if err := st.BeginSend(); err != nil {
			t.Errorf("BeginSend: %v", err)
			return
		}
		gotEvictErr = st.Evict(evictCause)
	}))
	h.ServeHTTP(fw, httptestRequest(t))
	if !errors.Is(gotEvictErr, readErr) || !errors.Is(gotEvictErr, writeErr) {
		t.Fatalf("Evict error = %v, want both %v and %v", gotEvictErr, readErr, writeErr)
	}
	if fw.reads != 1 || fw.writes != 1 {
		t.Fatalf("deadline calls = (read=%d, write=%d), want (1, 1)", fw.reads, fw.writes)
	}

	fw2 := &failingDeadlineWriter{header: http.Header{}, readErr: readErr, writeErr: writeErr}
	var lateStream *Stream
	h2 := cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, lateStream = cs.AttachTx(r.Context())
	}))
	h2.ServeHTTP(fw2, httptestRequest(t))
	defer lateStream.Cancel(nil)
	if err := lateStream.Evict(evictCause); err != nil {
		t.Fatalf("post-return Evict = %v, want nil", err)
	}
	if fw2.reads != 0 || fw2.writes != 0 {
		t.Fatalf("post-return deadline calls = (read=%d, write=%d), want (0, 0)", fw2.reads, fw2.writes)
	}
}

func TestAttachConsumeAfterEndConsumesReturnsDeadlineError(t *testing.T) {
	cs := New(testNow)
	if err := cs.EndConsumes(); err != nil {
		t.Fatalf("EndConsumes: %v", err)
	}
	readErr := errors.New("late consume read deadline failed")
	stopCause := errors.New("stop consume")
	fw := &failingDeadlineWriter{header: http.Header{}, readErr: readErr}
	var (
		gotErr error
		gotCtx context.Context
	)
	h := cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		var st *Stream
		gotCtx, st, _, gotErr = cs.AttachConsume(r.Context(), stopCause)
		defer st.Cancel(nil)
	}))
	h.ServeHTTP(fw, httptestRequest(t))
	if !errors.Is(gotErr, readErr) {
		t.Fatalf("AttachConsume deadlineErr = %v, want %v", gotErr, readErr)
	}
	if !errors.Is(context.Cause(gotCtx), stopCause) {
		t.Fatalf("AttachConsume ctx cause = %v, want %v", context.Cause(gotCtx), stopCause)
	}
	if fw.reads != 1 {
		t.Fatalf("SetReadDeadline calls = %d, want 1", fw.reads)
	}
}

func TestNewNilUsesMonotonicClock(t *testing.T) {
	cs := New(nil)
	fw := &failingDeadlineWriter{header: http.Header{}}
	evictCause := errors.New("token expired")
	var (
		before clock.Mono
		after  clock.Mono
		evErr  error
	)
	cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, st := cs.AttachTx(r.Context())
		defer st.Cancel(nil)
		if err := st.BeginSend(); err != nil {
			t.Errorf("BeginSend: %v", err)
			return
		}
		before = clock.Monotonic()
		evErr = st.Evict(evictCause)
		after = clock.Monotonic()
	})).ServeHTTP(fw, httptestRequest(t))
	if evErr != nil {
		t.Fatalf("Evict with New(nil) = %v, want nil", evErr)
	}
	if len(fw.writeDeadlines) != 1 {
		t.Fatalf("write deadlines = %v, want 1 entry", fw.writeDeadlines)
	}
	got := fw.writeDeadlines[0]
	wantMin, wantMax := clock.Deadline(before.Add(EvictWriteGrace)), clock.Deadline(after.Add(EvictWriteGrace))
	if got.Before(wantMin) || got.After(wantMax) {
		t.Fatalf("write deadline = %v, want within [%v, %v]", got, wantMin, wantMax)
	}
}

func TestEndConsumesWriteDeadlinePreservesArmedAndClearsOnNilSendErr(t *testing.T) {
	stopCause := errors.New("server stopping")
	evictCause := errors.New("token expired")
	sendErr := errors.New("stream blocked")

	// Evict followed by EndConsumes keeps the already-armed write deadline.
	{
		cs := New(testNow)
		fw := &failingDeadlineWriter{header: http.Header{}}
		before := testNow()
		var endErr error
		cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, st, _, derr := cs.AttachConsume(r.Context(), stopCause)
			if derr != nil {
				t.Errorf("AttachConsume: %v", derr)
				return
			}
			defer st.Cancel(nil)
			if err := st.BeginSend(); err != nil {
				t.Errorf("BeginSend: %v", err)
				return
			}
			if err := st.Evict(evictCause); err != nil {
				t.Errorf("Evict: %v", err)
				return
			}
			endErr = cs.EndConsumes()
		})).ServeHTTP(fw, httptestRequest(t))
		if endErr != nil {
			t.Fatalf("EndConsumes = %v, want nil", endErr)
		}
		if len(fw.writeDeadlines) != 1 || fw.writeDeadlines[0].Before(clock.Deadline(before.Add(EvictWriteGrace))) {
			t.Fatalf("write deadlines after Evict then EndConsumes = %v, want 1 entry >= %v", fw.writeDeadlines, clock.Deadline(before.Add(EvictWriteGrace)))
		}
	}

	// EndConsumes while sending arms a future deadline that EndSend(nil) clears.
	{
		cs := New(testNow)
		fw := &failingDeadlineWriter{header: http.Header{}}
		before := testNow()
		var clearErr error
		cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, st, _, derr := cs.AttachConsume(r.Context(), stopCause)
			if derr != nil {
				t.Errorf("AttachConsume: %v", derr)
				return
			}
			defer st.Cancel(nil)
			if err := st.BeginSend(); err != nil {
				t.Errorf("BeginSend: %v", err)
				return
			}
			if err := cs.EndConsumes(); err != nil {
				t.Errorf("EndConsumes: %v", err)
				return
			}
			clearErr = st.EndSend(nil)
		})).ServeHTTP(fw, httptestRequest(t))
		if clearErr != nil {
			t.Fatalf("EndSend(nil) = %v, want nil", clearErr)
		}
		if len(fw.writeDeadlines) != 2 || fw.writeDeadlines[0].Before(clock.Deadline(before.Add(EvictWriteGrace))) || !fw.writeDeadlines[1].IsZero() {
			t.Fatalf("write deadlines after EndConsumes then EndSend(nil) = %v, want [>= %v, zero]", fw.writeDeadlines, clock.Deadline(before.Add(EvictWriteGrace)))
		}
	}

	// EndConsumes while sending leaves the deadline armed when EndSend gets an error.
	{
		cs := New(testNow)
		fw := &failingDeadlineWriter{header: http.Header{}}
		before := testNow()
		var clearErr error
		cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, st, _, derr := cs.AttachConsume(r.Context(), stopCause)
			if derr != nil {
				t.Errorf("AttachConsume: %v", derr)
				return
			}
			defer st.Cancel(nil)
			if err := st.BeginSend(); err != nil {
				t.Errorf("BeginSend: %v", err)
				return
			}
			if err := cs.EndConsumes(); err != nil {
				t.Errorf("EndConsumes: %v", err)
				return
			}
			clearErr = st.EndSend(sendErr)
		})).ServeHTTP(fw, httptestRequest(t))
		if clearErr != nil {
			t.Fatalf("EndSend(sendErr) = %v, want nil", clearErr)
		}
		if len(fw.writeDeadlines) != 1 || fw.writeDeadlines[0].Before(clock.Deadline(before.Add(EvictWriteGrace))) {
			t.Fatalf("write deadlines after EndConsumes then EndSend(sendErr) = %v, want [>= %v] only", fw.writeDeadlines, clock.Deadline(before.Add(EvictWriteGrace)))
		}
	}
}

func TestAttachCloneAndEndClones(t *testing.T) {
	now := clock.MonoFromElapsed(2000 * time.Second)
	clockNow := func() clock.Mono { return now }
	stopClone := errors.New("stop clone")
	stopConsume := errors.New("stop consume")
	evictErr := errors.New("evict clone")

	cs := New(clockNow)
	fw := &failingDeadlineWriter{header: http.Header{}}
	var (
		ended       <-chan struct{}
		cloneCtx    context.Context
		cloneStream *Stream
		stopped     <-chan struct{}
	)
	cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		var derr error
		cloneCtx, cloneStream, stopped, derr = cs.AttachClone(r.Context(), stopClone)
		if derr != nil {
			t.Errorf("AttachClone: %v", derr)
			return
		}
		defer cloneStream.Cancel(nil)
		// Stop must not block on active Clone streams.
		ended = cs.Stop()
		select {
		case <-ended:
		default:
			t.Errorf("Stop did not close ended while only a Clone stream was active")
		}
		// Arm a 60s send deadline, then verify EndClones tightens it to EvictWriteGrace.
		if err := cloneStream.BeginSendWithTimeout(60 * time.Second); err != nil {
			t.Errorf("BeginSendWithTimeout: %v", err)
			return
		}
		if err := cs.EndConsumes(); err != nil {
			t.Errorf("EndConsumes: %v", err)
			return
		}
		select {
		case <-stopped:
			t.Errorf("EndConsumes unexpectedly ended Clone stream")
		default:
		}
		if err := cs.EndClones(); err != nil {
			t.Errorf("EndClones: %v", err)
			return
		}
		select {
		case <-stopped:
		default:
			t.Errorf("Clone stopped channel remained open after EndClones")
		}
		if !errors.Is(context.Cause(cloneCtx), stopClone) {
			t.Errorf("clone context cause = %v, want %v", context.Cause(cloneCtx), stopClone)
		}
		if err := cloneStream.EndSend(nil); err != nil {
			t.Errorf("EndSend(nil): %v", err)
		}
	})).ServeHTTP(fw, httptestRequest(t))
	if len(fw.writeDeadlines) != 3 {
		t.Fatalf("write deadlines = %v, want [now+60s, now+EvictWriteGrace, zero]", fw.writeDeadlines)
	}
	if !fw.writeDeadlines[0].Equal(clock.Deadline(now.Add(60*time.Second))) || !fw.writeDeadlines[1].Equal(clock.Deadline(now.Add(EvictWriteGrace))) || !fw.writeDeadlines[2].IsZero() {
		t.Fatalf("write deadlines = %v, want [%v, %v, zero]", fw.writeDeadlines, clock.Deadline(now.Add(60*time.Second)), clock.Deadline(now.Add(EvictWriteGrace)))
	}

	// Evict also tightens a long send deadline down to EvictWriteGrace.
	cs2 := New(clockNow)
	fw2 := &failingDeadlineWriter{header: http.Header{}}
	cs2.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx, st, _, derr := cs2.AttachClone(r.Context(), stopClone)
		if derr != nil {
			t.Errorf("AttachClone: %v", derr)
			return
		}
		defer st.Cancel(nil)
		if err := st.BeginSendWithTimeout(60 * time.Second); err != nil {
			t.Errorf("BeginSendWithTimeout: %v", err)
			return
		}
		if err := st.Evict(evictErr); err != nil {
			t.Errorf("Evict: %v", err)
			return
		}
		if !errors.Is(context.Cause(ctx), evictErr) {
			t.Errorf("clone context cause = %v, want %v", context.Cause(ctx), evictErr)
		}
		if err := st.EndSend(nil); err != nil {
			t.Errorf("EndSend(nil): %v", err)
		}
	})).ServeHTTP(fw2, httptestRequest(t))
	if len(fw2.writeDeadlines) != 3 || !fw2.writeDeadlines[1].Equal(clock.Deadline(now.Add(EvictWriteGrace))) || !fw2.writeDeadlines[2].IsZero() {
		t.Fatalf("Evict tighten deadlines = %v, want [now+60s, now+EvictWriteGrace, zero]", fw2.writeDeadlines)
	}

	// Late AttachClone after EndClones fails immediately.
	cs3 := New(clockNow)
	_ = cs3.EndClones()
	fw3 := &failingDeadlineWriter{header: http.Header{}}
	cs3.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx, st, ch, _ := cs3.AttachClone(r.Context(), stopClone)
		defer st.Cancel(nil)
		select {
		case <-ch:
		default:
			t.Errorf("late AttachClone channel was open")
		}
		if !errors.Is(context.Cause(ctx), stopClone) {
			t.Errorf("late AttachClone cause = %v, want %v", context.Cause(ctx), stopClone)
		}
		if err := st.BeginSend(); !errors.Is(err, stopClone) {
			t.Errorf("late AttachClone BeginSend = %v, want %v", err, stopClone)
		}
		// Ensure Consume stop is independent.
		_, cst, _, _ := cs3.AttachConsume(r.Context(), stopConsume)
		defer cst.Cancel(nil)
	})).ServeHTTP(fw3, httptestRequest(t))
}

func httptestRequest(t *testing.T) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://pipe/tx", nil)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func TestAttachWatchAndEndWatches(t *testing.T) {
	now := clock.MonoFromElapsed(3000 * time.Second)
	clockNow := func() clock.Mono { return now }
	stopWatch := errors.New("stop watch")
	stopConsume := errors.New("stop consume")
	stopClone := errors.New("stop clone")
	evictErr := errors.New("evict watch")

	cs := New(clockNow)
	fw := &failingDeadlineWriter{header: http.Header{}}
	var (
		ended       <-chan struct{}
		watchCtx    context.Context
		watchStream *Stream
		stopped     <-chan struct{}
	)
	cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		var derr error
		watchCtx, watchStream, stopped, derr = cs.AttachWatch(r.Context(), stopWatch)
		if derr != nil {
			t.Errorf("AttachWatch: %v", derr)
			return
		}
		defer watchStream.Cancel(nil)
		// Stop must not wait for active Watch streams.
		ended = cs.Stop()
		select {
		case <-ended:
		default:
			t.Errorf("Stop did not close ended while only a Watch stream was active")
		}
		// Arm a 60s send deadline; EndConsumes and EndClones must leave Watch open.
		if err := watchStream.BeginSendWithTimeout(60 * time.Second); err != nil {
			t.Errorf("BeginSendWithTimeout: %v", err)
			return
		}
		if err := cs.EndConsumes(); err != nil {
			t.Errorf("EndConsumes: %v", err)
			return
		}
		if err := cs.EndClones(); err != nil {
			t.Errorf("EndClones: %v", err)
			return
		}
		select {
		case <-stopped:
			t.Errorf("EndConsumes or EndClones unexpectedly ended Watch stream")
		default:
		}
		// EndWatches closes stopped, cancels context with stopWatch, and tightens deadline.
		if err := cs.EndWatches(); err != nil {
			t.Errorf("EndWatches: %v", err)
			return
		}
		// Second EndWatches is a no-op.
		if err := cs.EndWatches(); err != nil {
			t.Errorf("second EndWatches: %v", err)
			return
		}
		select {
		case <-stopped:
		default:
			t.Errorf("Watch stopped channel remained open after EndWatches")
		}
		if !errors.Is(context.Cause(watchCtx), stopWatch) {
			t.Errorf("watch context cause = %v, want %v", context.Cause(watchCtx), stopWatch)
		}
		if err := watchStream.EndSend(nil); err != nil {
			t.Errorf("EndSend(nil): %v", err)
		}
		if err := watchStream.BeginSend(); !errors.Is(err, stopWatch) {
			t.Errorf("BeginSend after EndWatches = %v, want %v", err, stopWatch)
		}
		// Consume and Clone stops remain independent after EndWatches.
		_, cst, cch, _ := cs.AttachConsume(r.Context(), stopConsume)
		defer cst.Cancel(nil)
		if err := cst.BeginSend(); !errors.Is(err, stopConsume) {
			t.Errorf("stopped Consume BeginSend = %v, want %v", err, stopConsume)
		}
		select {
		case <-cch:
		default:
			t.Errorf("Consume channel open after EndConsumes")
		}
		_, clst, clch, _ := cs.AttachClone(r.Context(), stopClone)
		defer clst.Cancel(nil)
		select {
		case <-clch:
		default:
			t.Errorf("Clone channel open after EndClones")
		}
	})).ServeHTTP(fw, httptestRequest(t))
	if len(fw.writeDeadlines) != 3 {
		t.Fatalf("write deadlines = %v, want [now+60s, now+EvictWriteGrace, zero]", fw.writeDeadlines)
	}
	if !fw.writeDeadlines[0].Equal(clock.Deadline(now.Add(60*time.Second))) || !fw.writeDeadlines[1].Equal(clock.Deadline(now.Add(EvictWriteGrace))) || !fw.writeDeadlines[2].IsZero() {
		t.Fatalf("write deadlines = %v, want [%v, %v, zero]", fw.writeDeadlines, clock.Deadline(now.Add(60*time.Second)), clock.Deadline(now.Add(EvictWriteGrace)))
	}
	cs.mu.Lock()
	remainingWatches := len(cs.watchReqs)
	cs.mu.Unlock()
	if remainingWatches != 0 {
		t.Fatalf("watchReqs after handler exit = %d, want 0", remainingWatches)
	}

	// Evict before EndWatches keeps the first error monotonically.
	csEv := New(clockNow)
	fwEv := &failingDeadlineWriter{header: http.Header{}}
	csEv.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx, st, _, derr := csEv.AttachWatch(r.Context(), stopWatch)
		if derr != nil {
			t.Errorf("AttachWatch: %v", derr)
			return
		}
		defer st.Cancel(nil)
		if err := st.Evict(evictErr); err != nil {
			t.Errorf("Evict: %v", err)
			return
		}
		if err := csEv.EndWatches(); err != nil {
			t.Errorf("EndWatches: %v", err)
			return
		}
		if !errors.Is(context.Cause(ctx), evictErr) || !errors.Is(st.EvictErr(), evictErr) {
			t.Errorf("cause/EvictErr = (%v, %v), want %v", context.Cause(ctx), st.EvictErr(), evictErr)
		}
		if err := st.BeginSend(); !errors.Is(err, evictErr) {
			t.Errorf("BeginSend after Evict then EndWatches = %v, want %v", err, evictErr)
		}
	})).ServeHTTP(fwEv, httptestRequest(t))

	// EndWatches must not affect active Consume or Clone streams.
	csIndep := New(clockNow)
	fwC := &failingDeadlineWriter{header: http.Header{}}
	csIndep.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, st, ch, derr := csIndep.AttachConsume(r.Context(), stopConsume)
		if derr != nil {
			t.Errorf("AttachConsume: %v", derr)
			return
		}
		defer st.Cancel(nil)
		if err := csIndep.EndWatches(); err != nil {
			t.Errorf("EndWatches: %v", err)
			return
		}
		select {
		case <-ch:
			t.Errorf("EndWatches unexpectedly ended Consume stream")
		default:
		}
		if err := st.BeginSend(); err != nil {
			t.Errorf("Consume BeginSend after EndWatches = %v, want nil", err)
		}
	})).ServeHTTP(fwC, httptestRequest(t))

	// Late AttachWatch after EndWatches returns nil deadlineErr (not stopCause),
	// cancels watchCtx, and reports stopCause via EvictErr and BeginSend.
	csLate := New(clockNow)
	if err := csLate.EndWatches(); err != nil {
		t.Fatalf("EndWatches: %v", err)
	}
	fwLate := &failingDeadlineWriter{header: http.Header{}}
	csLate.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx, st, ch, derr := csLate.AttachWatch(r.Context(), stopWatch)
		defer st.Cancel(nil)
		if derr != nil {
			t.Errorf("late AttachWatch deadlineErr = %v, want nil", derr)
		}
		select {
		case <-ch:
		default:
			t.Errorf("late AttachWatch stopped channel was open")
		}
		if !errors.Is(context.Cause(ctx), stopWatch) {
			t.Errorf("late AttachWatch cause = %v, want %v", context.Cause(ctx), stopWatch)
		}
		if !errors.Is(st.EvictErr(), stopWatch) {
			t.Errorf("late AttachWatch EvictErr = %v, want %v", st.EvictErr(), stopWatch)
		}
		if err := st.BeginSend(); !errors.Is(err, stopWatch) {
			t.Errorf("late AttachWatch BeginSend = %v, want %v", err, stopWatch)
		}
	})).ServeHTTP(fwLate, httptestRequest(t))

	// Late AttachWatch returns any SetReadDeadline failure in deadlineErr.
	readErr := errors.New("late watch read deadline failed")
	fwLateErr := &failingDeadlineWriter{header: http.Header{}, readErr: readErr}
	csLate.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, st, _, derr := csLate.AttachWatch(r.Context(), stopWatch)
		defer st.Cancel(nil)
		if !errors.Is(derr, readErr) {
			t.Errorf("late AttachWatch deadlineErr = %v, want %v", derr, readErr)
		}
	})).ServeHTTP(fwLateErr, httptestRequest(t))

	// Each streamKind.stopErr responds solely to its own group's done flag.
	tx := &txState{}
	csKind := &consumeState{stopCause: stopConsume}
	clKind := &cloneState{stopCause: stopClone}
	wKind := &watchState{stopCause: stopWatch}
	for _, tc := range []struct {
		consumesDone, clonesDone, watchesDone bool
		wantConsume, wantClone, wantWatch     error
	}{
		{false, false, false, nil, nil, nil},
		{true, false, false, stopConsume, nil, nil},
		{false, true, false, nil, stopClone, nil},
		{false, false, true, nil, nil, stopWatch},
		{true, true, true, stopConsume, stopClone, stopWatch},
	} {
		if got := tx.stopErr(tc.consumesDone, tc.clonesDone, tc.watchesDone); got != nil {
			t.Errorf("tx.stopErr(%t,%t,%t) = %v, want nil", tc.consumesDone, tc.clonesDone, tc.watchesDone, got)
		}
		if got := csKind.stopErr(tc.consumesDone, tc.clonesDone, tc.watchesDone); !errors.Is(got, tc.wantConsume) {
			t.Errorf("consume.stopErr(%t,%t,%t) = %v, want %v", tc.consumesDone, tc.clonesDone, tc.watchesDone, got, tc.wantConsume)
		}
		if got := clKind.stopErr(tc.consumesDone, tc.clonesDone, tc.watchesDone); !errors.Is(got, tc.wantClone) {
			t.Errorf("clone.stopErr(%t,%t,%t) = %v, want %v", tc.consumesDone, tc.clonesDone, tc.watchesDone, got, tc.wantClone)
		}
		if got := wKind.stopErr(tc.consumesDone, tc.clonesDone, tc.watchesDone); !errors.Is(got, tc.wantWatch) {
			t.Errorf("watch.stopErr(%t,%t,%t) = %v, want %v", tc.consumesDone, tc.clonesDone, tc.watchesDone, got, tc.wantWatch)
		}
	}
}

// blockedDeadlineWriter simulates a flow-controlled zero-window ResponseWriter
// whose Write blocks until the write deadline armed via SetWriteDeadline fires.
type blockedDeadlineWriter struct {
	mu        sync.Mutex
	header    http.Header
	deadline  time.Time
	unblocked bool
	done      chan struct{}
	cleared   []time.Time
}

func newBlockedDeadlineWriter() *blockedDeadlineWriter {
	return &blockedDeadlineWriter{
		header: http.Header{},
		done:   make(chan struct{}),
	}
}

func (w *blockedDeadlineWriter) Header() http.Header           { return w.header }
func (w *blockedDeadlineWriter) WriteHeader(int)               {}
func (*blockedDeadlineWriter) SetReadDeadline(time.Time) error { return nil }

func (w *blockedDeadlineWriter) SetWriteDeadline(t time.Time) error {
	w.mu.Lock()
	w.deadline = t
	w.cleared = append(w.cleared, t)
	w.mu.Unlock()
	return nil
}

func (w *blockedDeadlineWriter) expire(now time.Time) {
	w.mu.Lock()
	if !w.deadline.IsZero() && !now.Before(w.deadline) && !w.unblocked {
		w.unblocked = true
		close(w.done)
	}
	w.mu.Unlock()
}

func (w *blockedDeadlineWriter) Write([]byte) (int, error) {
	<-w.done
	return 0, os.ErrDeadlineExceeded
}

func TestWatchBeginSendWithTimeoutUnblocksBlockedWriter(t *testing.T) {
	const sendTimeout = 200 * time.Millisecond
	stopWatch := errors.New("stop watch")

	runBlocked := func(t *testing.T, initialTimeout time.Duration, tightenWithEndWatches bool) (deadlines []time.Time) {
		t.Helper()
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			cs := New(clk.MonoNow)
			bw := newBlockedDeadlineWriter()
			advance := func(d time.Duration) {
				if _, err := clk.Advance(d); err != nil {
					t.Fatalf("Advance(%v): %v", d, err)
				}
				bw.expire(clock.Deadline(clk.MonoNow()))
			}
			writeDone := make(chan error, 1)
			started := make(chan struct{})

			go cs.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, st, _, derr := cs.AttachWatch(r.Context(), stopWatch)
				if derr != nil {
					writeDone <- derr
					return
				}
				defer st.Cancel(nil)
				if err := st.BeginSendWithTimeout(initialTimeout); err != nil {
					writeDone <- err
					return
				}
				close(started)
				_, sendErr := w.Write([]byte("watch-frame"))
				if endErr := st.EndSend(sendErr); endErr != nil {
					writeDone <- endErr
					return
				}
				writeDone <- sendErr
			})).ServeHTTP(bw, httptestRequest(t))

			<-started
			if tightenWithEndWatches {
				advance(10 * time.Millisecond)
				if err := cs.EndWatches(); err != nil {
					t.Fatalf("EndWatches: %v", err)
				}
				advance(EvictWriteGrace - time.Millisecond)
			} else {
				advance(initialTimeout - time.Millisecond)
			}
			synctest.Wait()
			select {
			case err := <-writeDone:
				t.Fatalf("blocked Write returned early: %v", err)
			default:
			}
			advance(time.Millisecond)
			if err := <-writeDone; !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("blocked Write returned %v, want %v", err, os.ErrDeadlineExceeded)
			}
			bw.mu.Lock()
			deadlines = append([]time.Time(nil), bw.cleared...)
			bw.mu.Unlock()
		})
		return deadlines
	}

	// Subcase A: BeginSendWithTimeout unblocks a zero-window blocked Write at timeout.
	// Non-nil sendErr leaves the armed deadline in place (no zero clear).
	deadlines := runBlocked(t, sendTimeout, false)
	if len(deadlines) != 1 || deadlines[0].IsZero() {
		t.Fatalf("write deadlines = %v, want single non-zero deadline", deadlines)
	}

	// Subcase B: EndWatches tightens a longer BeginSendWithTimeout down to EvictWriteGrace.
	tightened := runBlocked(t, 60*time.Second, true)
	if len(tightened) != 2 || !tightened[1].Before(tightened[0]) {
		t.Fatalf("tightened write deadlines = %v, want [initial, earlier]", tightened)
	}

	// Subcase C: BeginSendWithTimeout followed by a successful write clears the deadline on EndSend(nil).
	cs := New(testNow)
	fw := &failingDeadlineWriter{header: http.Header{}}
	cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, st, _, derr := cs.AttachWatch(r.Context(), stopWatch)
		if derr != nil {
			t.Errorf("AttachWatch: %v", derr)
			return
		}
		defer st.Cancel(nil)
		if err := st.BeginSendWithTimeout(sendTimeout); err != nil {
			t.Errorf("BeginSendWithTimeout: %v", err)
			return
		}
		if err := st.EndSend(nil); err != nil {
			t.Errorf("EndSend(nil): %v", err)
		}
	})).ServeHTTP(fw, httptestRequest(t))
	if len(fw.writeDeadlines) != 2 || fw.writeDeadlines[0].IsZero() || !fw.writeDeadlines[1].IsZero() {
		t.Fatalf("write deadlines after nil EndSend = %v, want [non-zero, zero]", fw.writeDeadlines)
	}
}

func TestAttachWatchAfterRemoveSkipsRegistrationAndDeadlines(t *testing.T) {
	stopWatch := errors.New("stop watch")

	// Before EndWatches: post-remove AttachWatch must not underflow accepted,
	// insert into watchReqs, or let EndWatches expire deadlines on the finished req.
	cs := New(testNow)
	fw := &failingDeadlineWriter{header: http.Header{}}
	var postCtx context.Context
	cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		postCtx = r.Context()
	})).ServeHTTP(fw, httptestRequest(t))
	_, st, _, derr := cs.AttachWatch(postCtx, stopWatch)
	defer st.Cancel(nil)
	if derr != nil {
		t.Fatalf("post-remove AttachWatch deadlineErr = %v, want nil", derr)
	}
	cs.mu.Lock()
	accepted := cs.accepted
	watchLen := len(cs.watchReqs)
	cs.mu.Unlock()
	if accepted != 0 || watchLen != 0 {
		t.Errorf("after post-remove AttachWatch: accepted=%d watchReqs=%d, want (0, 0)", accepted, watchLen)
	}
	if err := cs.EndWatches(); err != nil {
		t.Fatalf("EndWatches = %v, want nil", err)
	}
	if fw.reads != 0 || fw.writes != 0 {
		t.Fatalf("EndWatches deadline calls on finished req = (read=%d, write=%d), want (0, 0)", fw.reads, fw.writes)
	}

	// After EndWatches: post-remove AttachWatch still closes stopped and records
	// stopCause without underflowing accepted or calling SetReadDeadline.
	// Handler cancels lateCtx on return, so watchCtx carries context.Canceled.
	csLate := New(testNow)
	if err := csLate.EndWatches(); err != nil {
		t.Fatalf("EndWatches = %v, want nil", err)
	}
	fwLate := &failingDeadlineWriter{header: http.Header{}, readErr: errors.New("unexpected deadline call")}
	var lateCtx context.Context
	csLate.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		lateCtx = r.Context()
	})).ServeHTTP(fwLate, httptestRequest(t))
	watchCtx, stLate, stopped, derr := csLate.AttachWatch(lateCtx, stopWatch)
	defer stLate.Cancel(nil)
	if derr != nil {
		t.Fatalf("late post-remove AttachWatch deadlineErr = %v, want nil", derr)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("late post-remove AttachWatch stopped channel was open")
	}
	if !errors.Is(context.Cause(watchCtx), context.Canceled) {
		t.Fatalf("late post-remove watchCtx cause = %v, want %v", context.Cause(watchCtx), context.Canceled)
	}
	if !errors.Is(stLate.EvictErr(), stopWatch) {
		t.Fatalf("late post-remove EvictErr = %v, want %v", stLate.EvictErr(), stopWatch)
	}
	if err := stLate.BeginSend(); !errors.Is(err, stopWatch) {
		t.Fatalf("late post-remove BeginSend = %v, want %v", err, stopWatch)
	}
	csLate.mu.Lock()
	lateAccepted := csLate.accepted
	lateWatchLen := len(csLate.watchReqs)
	csLate.mu.Unlock()
	if lateAccepted != 0 || lateWatchLen != 0 {
		t.Fatalf("after late post-remove AttachWatch: accepted=%d watchReqs=%d, want (0, 0)", lateAccepted, lateWatchLen)
	}
	if fwLate.reads != 0 || fwLate.writes != 0 {
		t.Fatalf("late post-remove deadline calls = (read=%d, write=%d), want (0, 0)", fwLate.reads, fwLate.writes)
	}
}

func TestWatchExitWithoutEndWatchesCleansWatchReqs(t *testing.T) {
	cs := New(testNow)
	stopWatch := errors.New("stop watch")
	fw := &failingDeadlineWriter{header: http.Header{}}
	var derr error
	cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, st, _, err := cs.AttachWatch(r.Context(), stopWatch)
		derr = err
		defer st.Cancel(nil)
	})).ServeHTTP(fw, httptestRequest(t))
	if derr != nil {
		t.Fatalf("AttachWatch: %v", derr)
	}
	cs.mu.Lock()
	accepted := cs.accepted
	watchLen := len(cs.watchReqs)
	cs.mu.Unlock()
	if watchLen != 0 || accepted != 0 {
		t.Fatalf("after Watch exit without EndWatches: watchReqs=%d accepted=%d, want (0, 0)", watchLen, accepted)
	}
}

func TestStopWaitsForNormalRequestAfterWatchExits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := New(testNow)
		stopWatch := errors.New("stop watch")
		normalEntered := make(chan struct{})
		releaseNormal := make(chan struct{})
		normalDone := make(chan struct{})
		watchEntered := make(chan struct{})
		releaseWatch := make(chan struct{})
		watchDone := make(chan struct{})
		var watchErr error
		releaseWatchOnce := sync.OnceFunc(func() { close(releaseWatch) })
		releaseNormalOnce := sync.OnceFunc(func() { close(releaseNormal) })
		defer func() {
			releaseWatchOnce()
			releaseNormalOnce()
			<-watchDone
			<-normalDone
		}()

		go func() {
			cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
				close(normalEntered)
				<-releaseNormal
			})).ServeHTTP(&failingDeadlineWriter{header: http.Header{}}, httptestRequest(t))
			close(normalDone)
		}()
		go func() {
			cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				_, st, _, err := cs.AttachWatch(r.Context(), stopWatch)
				watchErr = err
				if err != nil {
					close(watchEntered)
					return
				}
				defer st.Cancel(nil)
				close(watchEntered)
				<-releaseWatch
			})).ServeHTTP(&failingDeadlineWriter{header: http.Header{}}, httptestRequest(t))
			close(watchDone)
		}()

		<-normalEntered
		<-watchEntered
		synctest.Wait()

		ended := cs.Stop()
		select {
		case <-ended:
			t.Fatal("ended closed while normal request and Watch stream were active")
		default:
		}

		releaseWatchOnce()
		<-watchDone
		if watchErr != nil {
			t.Fatalf("AttachWatch: %v", watchErr)
		}
		synctest.Wait()

		select {
		case <-ended:
			t.Fatal("ended closed when Watch stream exited while normal request was still active")
		default:
		}
		cs.mu.Lock()
		accepted := cs.accepted
		watchLen := len(cs.watchReqs)
		cs.mu.Unlock()
		if accepted != 1 || watchLen != 0 {
			t.Fatalf("after Watch exit with normal active: accepted=%d watchReqs=%d, want (1, 0)", accepted, watchLen)
		}

		releaseNormalOnce()
		<-normalDone
		synctest.Wait()

		select {
		case <-ended:
		default:
			t.Fatal("ended stayed open after normal request exited")
		}
		cs.mu.Lock()
		accepted = cs.accepted
		cs.mu.Unlock()
		if accepted != 0 {
			t.Fatalf("after normal exit: accepted=%d, want 0", accepted)
		}
	})
}

type failingFlushWriter struct {
	http.ResponseWriter
	errs []error
}

func (w *failingFlushWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *failingFlushWriter) FlushError() error {
	if len(w.errs) == 0 {
		return nil
	}
	err := w.errs[0]
	w.errs = w.errs[1:]
	return err
}

func TestFlushErrWriterCapturesAndClearsFirstError(t *testing.T) {
	first := os.ErrDeadlineExceeded
	second := errors.New("later flush error")
	base := &failingFlushWriter{
		ResponseWriter: &failingDeadlineWriter{header: http.Header{}},
		errs:           []error{first, second},
	}
	cs := New(testNow)
	var got1, got2 error
	cs.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, st, _, err := cs.AttachWatch(r.Context(), errors.New("stop"))
		if err != nil {
			t.Errorf("AttachWatch: %v", err)
			return
		}
		defer st.Cancel(nil)
		fl, ok := w.(http.Flusher)
		if !ok {
			t.Error("Handler ResponseWriter does not implement http.Flusher")
			return
		}
		fl.Flush()
		fl.Flush()
		got1 = st.TakeFlushErr()
		got2 = st.TakeFlushErr()
	})).ServeHTTP(base, httptestRequest(t))
	if !errors.Is(got1, first) || !errors.Is(got1, second) {
		t.Fatalf("first TakeFlushErr = %v, want errors.Join(%v, %v)", got1, first, second)
	}
	if got2 != nil {
		t.Fatalf("second TakeFlushErr = %v, want nil", got2)
	}
}

func TestFlushErrWriterImplementsFlushError(t *testing.T) {
	want := os.ErrDeadlineExceeded
	base := &failingFlushWriter{
		ResponseWriter: &failingDeadlineWriter{header: http.Header{}},
		errs:           []error{want},
	}
	cs := New(testNow)
	var gotRC, gotTaken error
	cs.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, st, _, err := cs.AttachWatch(r.Context(), errors.New("stop"))
		if err != nil {
			t.Errorf("AttachWatch: %v", err)
			return
		}
		defer st.Cancel(nil)
		gotRC = http.NewResponseController(w).Flush()
		gotTaken = st.TakeFlushErr()
	})).ServeHTTP(base, httptestRequest(t))
	if !errors.Is(gotRC, want) {
		t.Fatalf("ResponseController.Flush() = %v, want %v", gotRC, want)
	}
	if !errors.Is(gotTaken, want) {
		t.Fatalf("TakeFlushErr() = %v, want %v", gotTaken, want)
	}
}

func TestTakeFlushErrArmedWriteDeadlineAttribution(t *testing.T) {
	streamClosed := errors.New("http2: stream closed")
	tests := []struct {
		name        string
		timeout     time.Duration
		advance     time.Duration
		clearFirst  bool
		flushErr    error
		wantTimeout bool
		wantJoined  bool
		wantExact   bool
	}{
		{
			name:        "before_deadline_keeps_non_timeout_error",
			timeout:     10 * time.Second,
			advance:     10*time.Second - time.Nanosecond,
			flushErr:    streamClosed,
			wantTimeout: false,
			wantJoined:  false,
		},
		{
			name:        "at_deadline_joins_write_deadline_exceeded",
			timeout:     10 * time.Second,
			advance:     10 * time.Second,
			flushErr:    streamClosed,
			wantTimeout: true,
			wantJoined:  true,
		},
		{
			name:        "unarmed_deadline_keeps_non_timeout_error",
			timeout:     0,
			advance:     10 * time.Second,
			flushErr:    streamClosed,
			wantTimeout: false,
			wantJoined:  false,
		},
		{
			name:        "after_end_send_clears_deadline",
			timeout:     10 * time.Second,
			advance:     10 * time.Second,
			clearFirst:  true,
			flushErr:    streamClosed,
			wantTimeout: false,
			wantJoined:  false,
		},
		{
			name:        "already_deadline_exceeded_not_wrapped_twice",
			timeout:     10 * time.Second,
			advance:     10 * time.Second,
			flushErr:    os.ErrDeadlineExceeded,
			wantTimeout: true,
			wantJoined:  false,
			wantExact:   true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			now := testNow()
			cs := New(func() clock.Mono { return now })
			base := &failingFlushWriter{
				ResponseWriter: &failingDeadlineWriter{header: http.Header{}},
				errs:           []error{tc.flushErr},
			}
			var got error
			cs.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, st, _, err := cs.AttachWatch(r.Context(), errors.New("stop"))
				if err != nil {
					t.Errorf("AttachWatch: %v", err)
					return
				}
				defer st.Cancel(nil)
				if err := st.BeginSendWithTimeout(tc.timeout); err != nil {
					t.Errorf("BeginSendWithTimeout: %v", err)
					return
				}
				now = now.Add(tc.advance)
				if tc.clearFirst {
					if err := st.EndSend(nil); err != nil {
						t.Errorf("EndSend: %v", err)
						return
					}
				}
				w.(http.Flusher).Flush()
				got = st.TakeFlushErr()
			})).ServeHTTP(base, httptestRequest(t))
			if !errors.Is(got, tc.flushErr) {
				t.Fatalf("TakeFlushErr() = %v, want %v", got, tc.flushErr)
			}
			if gotTimeout := isTimeoutError(got); gotTimeout != tc.wantTimeout {
				t.Fatalf("isTimeoutError(TakeFlushErr()) = %v, want %v (err=%v)", gotTimeout, tc.wantTimeout, got)
			}
			if gotJoined := errors.Is(got, ErrWriteDeadlineExceeded); gotJoined != tc.wantJoined {
				t.Fatalf("errors.Is(TakeFlushErr(), ErrWriteDeadlineExceeded) = %v, want %v (err=%v)", gotJoined, tc.wantJoined, got)
			}
			if tc.wantExact && got.Error() != tc.flushErr.Error() {
				t.Fatalf("TakeFlushErr() = %q, want single %q", got.Error(), tc.flushErr.Error())
			}
		})
	}
}

func TestEvictServerStreamingPreservesHTTP1KeepAlive(t *testing.T) {
	cases := []struct {
		name   string
		attach func(cs *Conns, ctx context.Context, stop error) (context.Context, *Stream, <-chan struct{}, error)
	}{
		{"watch", (*Conns).AttachWatch},
		{"clone", (*Conns).AttachClone},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cs := New(testNow)
				var connCount atomic.Int32
				evictCause := errors.New("evicted")
				started := make(chan *Stream, 1)
				release := make(chan struct{})
				closeRelease := sync.OnceFunc(func() { close(release) })
				mux := http.NewServeMux()
				mux.HandleFunc("POST /stream", func(w http.ResponseWriter, r *http.Request) {
					stCtx, st, _, derr := tc.attach(cs, r.Context(), errors.New("stop"))
					if derr != nil {
						t.Errorf("attach: %v", derr)
						return
					}
					defer st.Cancel(nil)
					if _, err := io.WriteString(w, "watching\n"); err != nil {
						t.Errorf("write initial frame: %v", err)
						return
					}
					if err := http.NewResponseController(w).Flush(); err != nil {
						t.Errorf("flush initial frame: %v", err)
						return
					}
					started <- st
					<-stCtx.Done()
					// Hold the handler open until the test waits for net/http's
					// background read to observe any expired read deadline.
					<-release
					if !errors.Is(context.Cause(stCtx), evictCause) {
						t.Errorf("stream cause = %v, want %v", context.Cause(stCtx), evictCause)
					}
					if _, err := io.WriteString(w, "done\n"); err != nil {
						t.Errorf("write final frame: %v", err)
					}
				})
				mux.HandleFunc("GET /check", func(w http.ResponseWriter, r *http.Request) {
					if err := r.Context().Err(); err != nil {
						http.Error(w, err.Error(), http.StatusInternalServerError)
						return
					}
					if _, err := io.WriteString(w, "ok"); err != nil {
						t.Errorf("write check response: %v", err)
					}
				})

				var h1 http.Protocols
				h1.SetHTTP1(true)
				hs := &http.Server{
					Handler:     cs.Handler(mux),
					Protocols:   &h1,
					ConnContext: cs.ConnContext,
					ConnState: func(c net.Conn, s http.ConnState) {
						cs.ConnState(c, s)
						if s == http.StateNew {
							connCount.Add(1)
						}
					},
				}
				ln := pipelistener.New()
				tr := &http.Transport{
					Protocols:   &h1,
					DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) },
				}
				defer tr.CloseIdleConnections()

				var wg sync.WaitGroup
				defer wg.Wait()
				served := make(chan error, 1)
				wg.Go(func() { served <- hs.Serve(ln) })
				defer func() {
					if err := hs.Close(); err != nil {
						t.Errorf("close server: %v", err)
					}
					if err := <-served; !errors.Is(err, http.ErrServerClosed) {
						t.Errorf("Serve = %v, want ErrServerClosed", err)
					}
				}()
				defer closeRelease()

				streamRes := make(chan connsResult, 1)
				wg.Go(func() {
					req, err := http.NewRequest(http.MethodPost, "http://pipe/stream", http.NoBody)
					if err != nil {
						streamRes <- connsResult{err: err}
						return
					}
					res, err := tr.RoundTrip(req)
					if err != nil {
						streamRes <- connsResult{err: err}
						return
					}
					defer func() { _ = res.Body.Close() }()
					body, err := io.ReadAll(res.Body)
					if err == nil && res.StatusCode != http.StatusOK {
						err = errors.New(res.Status)
					}
					streamRes <- connsResult{body: string(body), err: err}
				})

				st := <-started
				synctest.Wait()
				if err := st.Evict(evictCause); err != nil {
					t.Fatalf("Evict: %v", err)
				}
				synctest.Wait()
				closeRelease()

				gotStream := <-streamRes
				if gotStream.err != nil || gotStream.body != "watching\ndone\n" {
					t.Fatalf("stream result = (%q, %v), want (%q, nil)", gotStream.body, gotStream.err, "watching\ndone\n")
				}

				checkRes := make(chan connsResult, 1)
				wg.Go(func() { connsGet(tr, "/check", checkRes) })
				gotCheck := <-checkRes
				if gotCheck.err != nil || gotCheck.body != "ok" {
					t.Fatalf("follow-up HTTP/1.1 keep-alive GET /check = (%q, %v), want (%q, nil)", gotCheck.body, gotCheck.err, "ok")
				}
				if got := connCount.Load(); got != 1 {
					t.Fatalf("accepted connections = %d, want 1 (follow-up request must reuse keep-alive conn)", got)
				}
			})
		})
	}
}

func TestEvictReadDeadlineByKindAndProtoMajor(t *testing.T) {
	cases := []struct {
		name       string
		protoMajor int
		attach     func(cs *Conns, ctx context.Context) *Stream
		wantReads  int
	}{
		{"tx_http1", 1, func(cs *Conns, ctx context.Context) *Stream { _, st := cs.AttachTx(ctx); return st }, 1},
		{"tx_http2", 2, func(cs *Conns, ctx context.Context) *Stream { _, st := cs.AttachTx(ctx); return st }, 1},
		{"consume_http1", 1, func(cs *Conns, ctx context.Context) *Stream {
			_, st, _, _ := cs.AttachConsume(ctx, errors.New("stop"))
			return st
		}, 1},
		{"consume_http2", 2, func(cs *Conns, ctx context.Context) *Stream {
			_, st, _, _ := cs.AttachConsume(ctx, errors.New("stop"))
			return st
		}, 1},
		{"clone_http1", 1, func(cs *Conns, ctx context.Context) *Stream {
			_, st, _, _ := cs.AttachClone(ctx, errors.New("stop"))
			return st
		}, 0},
		{"clone_http2", 2, func(cs *Conns, ctx context.Context) *Stream {
			_, st, _, _ := cs.AttachClone(ctx, errors.New("stop"))
			return st
		}, 1},
		{"watch_http1", 1, func(cs *Conns, ctx context.Context) *Stream {
			_, st, _, _ := cs.AttachWatch(ctx, errors.New("stop"))
			return st
		}, 0},
		{"watch_http2", 2, func(cs *Conns, ctx context.Context) *Stream {
			_, st, _, _ := cs.AttachWatch(ctx, errors.New("stop"))
			return st
		}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cs := New(testNow)
			fw := &failingDeadlineWriter{header: http.Header{}}
			req := httptestRequest(t)
			req.ProtoMajor = tc.protoMajor
			cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				st := tc.attach(cs, r.Context())
				defer st.Cancel(nil)
				if err := st.Evict(errors.New("evicted")); err != nil {
					t.Errorf("Evict: %v", err)
				}
			})).ServeHTTP(fw, req)
			if fw.reads != tc.wantReads {
				t.Fatalf("SetReadDeadline calls = %d, want %d", fw.reads, tc.wantReads)
			}
		})
	}
}

type stubCloseConn struct {
	net.Conn
	closes atomic.Int32
}

func (c *stubCloseConn) Close() error {
	c.closes.Add(1)
	return nil
}

type lockCheckDeadlineWriter struct {
	header     http.Header
	cs         *Conns
	onRead     func()
	onWrite    func(time.Time)
	mu         sync.Mutex
	reads      int
	writes     []time.Time
	csMuHeld   atomic.Bool
	writeClear error
	checkConns bool
}

func (w *lockCheckDeadlineWriter) Header() http.Header         { return w.header }
func (w *lockCheckDeadlineWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *lockCheckDeadlineWriter) WriteHeader(int)             {}

func (w *lockCheckDeadlineWriter) assertConnsMuFree() {
	if !w.checkConns {
		return
	}
	if !w.cs.mu.TryLock() {
		w.csMuHeld.Store(true)
		return
	}
	w.cs.mu.Unlock()
}

func (w *lockCheckDeadlineWriter) SetReadDeadline(time.Time) error {
	w.assertConnsMuFree()
	if w.onRead != nil {
		w.onRead()
	}
	w.mu.Lock()
	w.reads++
	w.mu.Unlock()
	return nil
}

func (w *lockCheckDeadlineWriter) SetWriteDeadline(t time.Time) error {
	w.assertConnsMuFree()
	if w.onWrite != nil {
		w.onWrite(t)
	}
	w.mu.Lock()
	w.writes = append(w.writes, t)
	w.mu.Unlock()
	if t.IsZero() && w.writeClear != nil {
		return w.writeClear
	}
	return nil
}

func (w *lockCheckDeadlineWriter) counts() (reads, writes int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.reads, len(w.writes)
}

func (w *lockCheckDeadlineWriter) deadlines() []time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]time.Time, len(w.writes))
	copy(out, w.writes)
	return out
}

// TestSetWriteDeadlineDoesNotBlockConnStateOrNewRequests verifies that deadline
// calls never hold Conns.mu and that ConnState(StateActive/StateIdle) takes no
// lock, breaking the HTTP/2 serve-loop AB-BA deadlock.
func TestSetWriteDeadlineDoesNotBlockConnStateOrNewRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := New(testNow)
		c1 := &stubCloseConn{}
		c2 := &stubCloseConn{}
		c3 := &stubCloseConn{}
		cs.ConnState(c1, http.StateNew)

		enteredWrite := make(chan struct{})
		releaseWrite := make(chan struct{})
		releaseOnce := sync.OnceFunc(func() { close(releaseWrite) })
		var enteredOnce sync.Once
		w1 := &lockCheckDeadlineWriter{
			header:     http.Header{},
			cs:         cs,
			checkConns: true,
			onWrite: func(time.Time) {
				enteredOnce.Do(func() { close(enteredWrite) })
				<-releaseWrite
			},
		}

		var wg sync.WaitGroup
		defer wg.Wait()
		defer releaseOnce()
		wg.Go(func() {
			req := httptestRequest(t)
			req = req.WithContext(cs.ConnContext(req.Context(), c1))
			cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				_, st, _, derr := cs.AttachWatch(r.Context(), errors.New("stop"))
				if derr != nil {
					t.Errorf("AttachWatch: %v", derr)
					return
				}
				defer st.Cancel(nil)
				if err := st.BeginSendWithTimeout(time.Second); err != nil {
					t.Errorf("BeginSendWithTimeout: %v", err)
					return
				}
				if err := st.EndSend(nil); err != nil {
					t.Errorf("EndSend: %v", err)
				}
			})).ServeHTTP(w1, req)
		})

		<-enteredWrite
		if w1.csMuHeld.Load() {
			releaseOnce()
			t.Fatal("SetWriteDeadline ran while Conns.mu was held")
		}

		// While w1's SetWriteDeadline is blocked, StateIdle, StateNew, a new
		// request on c2, and SetReadDeadline on c2 must all proceed freely.
		cs.ConnState(c1, http.StateActive)
		cs.ConnState(c1, http.StateIdle)
		cs.ConnState(c2, http.StateNew)

		w2 := &lockCheckDeadlineWriter{
			header:     http.Header{},
			cs:         cs,
			checkConns: true,
		}
		req2 := httptestRequest(t)
		req2.ProtoMajor = 2
		req2 = req2.WithContext(cs.ConnContext(req2.Context(), c2))
		cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, st, _, derr := cs.AttachWatch(r.Context(), errors.New("stop"))
			if derr != nil {
				t.Errorf("AttachWatch on c2: %v", derr)
				return
			}
			defer st.Cancel(nil)
			if err := st.Evict(errors.New("evict c2")); err != nil {
				t.Errorf("Evict on c2: %v", err)
			}
		})).ServeHTTP(w2, req2)
		if w2.csMuHeld.Load() {
			releaseOnce()
			t.Fatal("SetReadDeadline on c2 ran while Conns.mu was held")
		}
		if r2, _ := w2.counts(); r2 != 1 {
			t.Fatalf("c2 SetReadDeadline calls = %d, want 1", r2)
		}

		releaseOnce()
		wg.Wait()
		if w1.csMuHeld.Load() {
			t.Fatal("SetWriteDeadline held Conns.mu")
		}

		// Lock-free ConnState(StateActive/StateIdle) must complete while Conns.mu is held.
		cs.mu.Lock()
		stateDone := make(chan struct{})
		go func() {
			cs.ConnState(c1, http.StateActive)
			cs.ConnState(c1, http.StateIdle)
			close(stateDone)
		}()
		<-stateDone
		cs.mu.Unlock()

		// StateNew after Stop must not close the connection so Refused(ctx) stays true.
		cs.Stop()
		cs.ConnState(c3, http.StateNew)
		if got := c3.closes.Load(); got != 0 {
			t.Fatalf("StateNew after Stop closed connection %d times, want 0", got)
		}
		var refused bool
		req3 := httptestRequest(t)
		req3 = req3.WithContext(cs.ConnContext(req3.Context(), c3))
		cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			refused = cs.Refused(r.Context())
		})).ServeHTTP(&lockCheckDeadlineWriter{header: http.Header{}, cs: cs}, req3)
		if !refused {
			t.Fatal("request on connection opened after Stop was not marked Refused")
		}
	})
}

type blockedFlushWriter struct {
	header         http.Header
	cs             *Conns
	flushErr       error
	flushEntered   chan struct{}
	flushUnblock   chan struct{}
	enteredOnce    sync.Once
	unblockOnce    sync.Once
	csMuHeld       atomic.Bool
	mu             sync.Mutex
	writeDeadlines []time.Time
}

func (w *blockedFlushWriter) Header() http.Header         { return w.header }
func (w *blockedFlushWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *blockedFlushWriter) WriteHeader(int)             {}

func (w *blockedFlushWriter) checkMu() {
	if !w.cs.mu.TryLock() {
		w.csMuHeld.Store(true)
		return
	}
	w.cs.mu.Unlock()
}

func (w *blockedFlushWriter) SetReadDeadline(time.Time) error {
	w.checkMu()
	return nil
}

func (w *blockedFlushWriter) SetWriteDeadline(t time.Time) error {
	w.checkMu()
	w.mu.Lock()
	w.writeDeadlines = append(w.writeDeadlines, t)
	w.mu.Unlock()
	if !t.IsZero() {
		w.unblockOnce.Do(func() { close(w.flushUnblock) })
	}
	return nil
}

func (w *blockedFlushWriter) FlushError() error {
	w.enteredOnce.Do(func() { close(w.flushEntered) })
	<-w.flushUnblock
	return w.flushErr
}

// TestEvictDuringBlockedFlush verifies that ResponseController.Flush executes
// outside both Conns.mu and request.ioMu so Evict arms EvictWriteGrace,
// unblocks the flush, and TakeFlushErr attributes the elapsed write deadline.
func TestEvictDuringBlockedFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		start := clk.MonoNow()
		cs := New(clk.MonoNow)
		streamClosed := errors.New("http2: stream closed")
		evictCause := errors.New("token revoked")
		bw := &blockedFlushWriter{
			header:       http.Header{},
			cs:           cs,
			flushErr:     streamClosed,
			flushEntered: make(chan struct{}),
			flushUnblock: make(chan struct{}),
		}
		streamCh := make(chan *Stream, 1)
		advanceDone := make(chan struct{})
		var (
			takenFlushErr error
			endErr        error
		)

		var wg sync.WaitGroup
		wg.Go(func() {
			cs.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, st, _, derr := cs.AttachWatch(r.Context(), errors.New("stop"))
				if derr != nil {
					t.Errorf("AttachWatch: %v", derr)
					return
				}
				defer st.Cancel(nil)
				if err := st.BeginSend(); err != nil {
					t.Errorf("BeginSend: %v", err)
					return
				}
				streamCh <- st
				ferr := http.NewResponseController(w).Flush()
				<-advanceDone
				takenFlushErr = st.TakeFlushErr()
				endErr = st.EndSend(ferr)
			})).ServeHTTP(bw, httptestRequest(t))
		})

		st := <-streamCh
		<-bw.flushEntered
		if err := st.Evict(evictCause); err != nil {
			t.Fatalf("Evict during blocked Flush: %v", err)
		}
		if _, err := clk.Advance(EvictWriteGrace); err != nil {
			t.Fatalf("Advance: %v", err)
		}
		close(advanceDone)
		wg.Wait()

		if bw.csMuHeld.Load() {
			t.Fatal("deadline call ran while Conns.mu was held")
		}
		if endErr != nil {
			t.Fatalf("EndSend(flushErr) = %v, want nil", endErr)
		}
		if !errors.Is(st.EvictErr(), evictCause) {
			t.Fatalf("EvictErr = %v, want %v", st.EvictErr(), evictCause)
		}
		if !errors.Is(takenFlushErr, streamClosed) || !errors.Is(takenFlushErr, ErrWriteDeadlineExceeded) || !isTimeoutError(takenFlushErr) {
			t.Fatalf("TakeFlushErr = %v, want joined %v and %v", takenFlushErr, streamClosed, ErrWriteDeadlineExceeded)
		}
		bw.mu.Lock()
		gotDeadlines := append([]time.Time(nil), bw.writeDeadlines...)
		bw.mu.Unlock()
		want := clock.Deadline(start.Add(EvictWriteGrace))
		if len(gotDeadlines) != 1 || !gotDeadlines[0].Equal(want) {
			t.Fatalf("write deadlines = %v, want [%v]", gotDeadlines, want)
		}
	})
}

// TestEvictVsEndSendNilBothOrders verifies trailer-safety across both forced
// orderings of Evict and EndSend(nil): EndSend(nil) clears any armed write
// deadline even when evictErr is already set, returns only any clear error
// (never evictErr), and preserves EvictErr().
func TestEvictVsEndSendNilBothOrders(t *testing.T) {
	evictCause := errors.New("token expired")
	clearErr := errors.New("clear deadline failed")

	t.Run("evict_before_end_send", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cs := New(testNow)
			w := &lockCheckDeadlineWriter{header: http.Header{}, cs: cs, checkConns: true}
			streamCh := make(chan *Stream, 1)
			evictDone := make(chan struct{})
			var (
				endErr   error
				evictErr error
			)
			var wg sync.WaitGroup
			wg.Go(func() {
				cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
					_, st, _, derr := cs.AttachWatch(r.Context(), errors.New("stop"))
					if derr != nil {
						t.Errorf("AttachWatch: %v", derr)
						return
					}
					defer st.Cancel(nil)
					if err := st.BeginSendWithTimeout(60 * time.Second); err != nil {
						t.Errorf("BeginSendWithTimeout: %v", err)
						return
					}
					streamCh <- st
					<-evictDone
					endErr = st.EndSend(nil)
				})).ServeHTTP(w, httptestRequest(t))
			})

			st := <-streamCh
			evictErr = st.Evict(evictCause)
			close(evictDone)
			wg.Wait()

			if evictErr != nil {
				t.Fatalf("Evict = %v, want nil", evictErr)
			}
			if endErr != nil {
				t.Fatalf("EndSend(nil) = %v, want nil (must never return evictErr)", endErr)
			}
			if !errors.Is(st.EvictErr(), evictCause) {
				t.Fatalf("EvictErr = %v, want %v", st.EvictErr(), evictCause)
			}
			if w.csMuHeld.Load() {
				t.Fatal("deadline call ran while Conns.mu was held")
			}
			got := w.deadlines()
			if len(got) != 3 || !got[0].Equal(clock.Deadline(testNow().Add(60*time.Second))) || !got[1].Equal(clock.Deadline(testNow().Add(EvictWriteGrace))) || !got[2].IsZero() {
				t.Fatalf("write deadlines = %v, want [now+60s, now+EvictWriteGrace, zero]", got)
			}
		})
	})

	t.Run("evict_before_end_send_returns_only_clear_err", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cs := New(testNow)
			w := &lockCheckDeadlineWriter{header: http.Header{}, cs: cs, checkConns: true, writeClear: clearErr}
			var endErr error
			var evErr error
			var recorded error
			cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				_, st, _, derr := cs.AttachWatch(r.Context(), errors.New("stop"))
				if derr != nil {
					t.Errorf("AttachWatch: %v", derr)
					return
				}
				defer st.Cancel(nil)
				if err := st.BeginSend(); err != nil {
					t.Errorf("BeginSend: %v", err)
					return
				}
				evErr = st.Evict(evictCause)
				endErr = st.EndSend(nil)
				recorded = st.EvictErr()
			})).ServeHTTP(w, httptestRequest(t))

			if evErr != nil {
				t.Fatalf("Evict = %v, want nil", evErr)
			}
			if !errors.Is(endErr, clearErr) || errors.Is(endErr, evictCause) {
				t.Fatalf("EndSend(nil) = %v, want %v and not %v", endErr, clearErr, evictCause)
			}
			if !errors.Is(recorded, evictCause) {
				t.Fatalf("EvictErr = %v, want %v", recorded, evictCause)
			}
			got := w.deadlines()
			if len(got) != 2 || !got[0].Equal(clock.Deadline(testNow().Add(EvictWriteGrace))) || !got[1].IsZero() {
				t.Fatalf("write deadlines = %v, want [now+EvictWriteGrace, zero]", got)
			}
		})
	})

	t.Run("end_send_before_evict", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cs := New(testNow)
			w := &lockCheckDeadlineWriter{header: http.Header{}, cs: cs, checkConns: true}
			streamCh := make(chan *Stream, 1)
			endDone := make(chan struct{})
			evictDone := make(chan struct{})
			var (
				endErr   error
				evictErr error
			)
			var wg sync.WaitGroup
			wg.Go(func() {
				cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
					_, st, _, derr := cs.AttachWatch(r.Context(), errors.New("stop"))
					if derr != nil {
						t.Errorf("AttachWatch: %v", derr)
						return
					}
					defer st.Cancel(nil)
					if err := st.BeginSendWithTimeout(60 * time.Second); err != nil {
						t.Errorf("BeginSendWithTimeout: %v", err)
						return
					}
					streamCh <- st
					endErr = st.EndSend(nil)
					close(endDone)
					<-evictDone
				})).ServeHTTP(w, httptestRequest(t))
			})

			st := <-streamCh
			<-endDone
			evictErr = st.Evict(evictCause)
			close(evictDone)
			wg.Wait()

			if endErr != nil {
				t.Fatalf("EndSend(nil) = %v, want nil", endErr)
			}
			if evictErr != nil {
				t.Fatalf("Evict = %v, want nil", evictErr)
			}
			if !errors.Is(st.EvictErr(), evictCause) {
				t.Fatalf("EvictErr = %v, want %v", st.EvictErr(), evictCause)
			}
			if w.csMuHeld.Load() {
				t.Fatal("deadline call ran while Conns.mu was held")
			}
			got := w.deadlines()
			if len(got) != 2 || !got[0].Equal(clock.Deadline(testNow().Add(60*time.Second))) || !got[1].IsZero() {
				t.Fatalf("write deadlines = %v, want [now+60s, zero]", got)
			}
		})
	})
}

// TestRemoveTeardownBarrier verifies that SetWriteDeadline holds request.ioMu,
// remove waits on request.ioMu before marking request.done and returning from
// ServeHTTP, and post-return Evict, EndWatches, and CloseAfter perform zero
// deadline calls.
func TestRemoveTeardownBarrier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := New(testNow)
		c := &stubCloseConn{}
		cs.ConnState(c, http.StateNew)

		enteredWrite := make(chan struct{})
		releaseWrite := make(chan struct{})
		releaseOnce := sync.OnceFunc(func() { close(releaseWrite) })
		allowReturn := make(chan struct{})
		allowReturnOnce := sync.OnceFunc(func() { close(allowReturn) })
		serveDone := make(chan struct{})
		sendDone := make(chan struct{})
		var (
			enteredOnce    sync.Once
			reqPtr         atomic.Pointer[request]
			ioMuWasFree    atomic.Bool
			doneWhileBusy  atomic.Bool
			st             *Stream
			streamRecorded = make(chan struct{})
		)
		w := &lockCheckDeadlineWriter{
			header:     http.Header{},
			cs:         cs,
			checkConns: true,
			onWrite: func(time.Time) {
				enteredOnce.Do(func() {
					if r := reqPtr.Load(); r != nil && r.ioMu.TryLock() {
						ioMuWasFree.Store(true)
						r.ioMu.Unlock()
					}
					close(enteredWrite)
				})
				<-releaseWrite
				if r := reqPtr.Load(); r != nil && r.done {
					doneWhileBusy.Store(true)
				}
			},
		}

		var wg sync.WaitGroup
		defer wg.Wait()
		defer releaseOnce()
		defer allowReturnOnce()
		wg.Go(func() {
			defer close(serveDone)
			httpReq := httptestRequest(t)
			httpReq = httpReq.WithContext(cs.ConnContext(httpReq.Context(), c))
			cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				rawReq, ok := r.Context().Value(requestKey{}).(*request)
				if !ok {
					t.Errorf("request missing from context")
					close(streamRecorded)
					return
				}
				reqPtr.Store(rawReq)
				_, attached, _, derr := cs.AttachWatch(r.Context(), errors.New("stop"))
				if derr != nil {
					t.Errorf("AttachWatch: %v", derr)
					close(streamRecorded)
					return
				}
				st = attached
				close(streamRecorded)
				<-allowReturn
			})).ServeHTTP(w, httpReq)
		})

		<-streamRecorded
		if st == nil {
			t.Fatal("stream was not attached")
		}
		defer st.Cancel(nil)

		wg.Go(func() {
			defer close(sendDone)
			if err := st.BeginSendWithTimeout(time.Second); err != nil {
				t.Errorf("BeginSendWithTimeout: %v", err)
			}
		})

		<-enteredWrite
		if ioMuWasFree.Load() {
			t.Fatal("SetWriteDeadline ran without holding request.ioMu")
		}
		if w.csMuHeld.Load() {
			t.Fatal("SetWriteDeadline ran while Conns.mu was held")
		}

		// Enter ServeHTTP return (remove) while SetWriteDeadline still holds request.ioMu.
		// Yield instead of calling synctest.Wait because waiting on a contended
		// sync.Mutex is not durably blocking.
		allowReturnOnce()
		for range 100 {
			runtime.Gosched()
			select {
			case <-serveDone:
				t.Fatal("ServeHTTP returned while SetWriteDeadline was still in flight")
			default:
			}
		}

		releaseOnce()
		<-sendDone
		<-serveDone
		if doneWhileBusy.Load() {
			t.Fatal("request.done became true while SetWriteDeadline was still in flight")
		}

		readsAfter, writesAfter := w.counts()
		if err := st.Evict(errors.New("post-remove evict")); err != nil {
			t.Fatalf("post-remove Evict = %v, want nil", err)
		}
		if err := cs.EndWatches(); err != nil {
			t.Fatalf("post-remove EndWatches = %v, want nil", err)
		}
		cs.mu.Lock()
		reqCount := len(cs.open[c].requests)
		cs.mu.Unlock()
		if reqCount != 0 {
			t.Fatalf("connection requests after remove = %d, want 0", reqCount)
		}
		if err := cs.CloseAfter(nil); err != nil {
			t.Fatalf("post-remove CloseAfter = %v, want nil", err)
		}
		if err := reqPtr.Load().end(); err != nil {
			t.Fatalf("post-remove req.end() = %v, want nil", err)
		}
		gotReads, gotWrites := w.counts()
		if gotReads != readsAfter || gotWrites != writesAfter {
			t.Fatalf("post-remove deadline calls = (read=%d, write=%d), want (%d, %d)", gotReads, gotWrites, readsAfter, writesAfter)
		}
	})
}

// TestEndWatchesScalingNoConnsMuAcrossDeadlines proves EndWatches invokes
// SetReadDeadline and SetWriteDeadline once per attached sending Watch stream
// (1 and 64) and never holds Conns.mu during any deadline call.
func TestEndWatchesScalingNoConnsMuAcrossDeadlines(t *testing.T) {
	for _, n := range []int{1, 64} {
		name := "1_stream"
		if n == 64 {
			name = "64_streams"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				start := clk.MonoNow()
				cs := New(clk.MonoNow)
				var (
					readCalls  atomic.Int64
					writeCalls atomic.Int64
					csMuHeld   atomic.Bool
				)
				ready := make(chan struct{}, n)
				stopWatch := errors.New("stop watch")
				var wg sync.WaitGroup
				for range n {
					wg.Go(func() {
						w := &lockCheckDeadlineWriter{
							header:     http.Header{},
							cs:         cs,
							checkConns: true,
							onRead:     func() { readCalls.Add(1) },
							onWrite: func(deadline time.Time) {
								writeCalls.Add(1)
								if !deadline.Equal(clock.Deadline(start.Add(EvictWriteGrace))) {
									t.Errorf("write deadline = %v, want %v", deadline, clock.Deadline(start.Add(EvictWriteGrace)))
								}
							},
						}
						req := httptestRequest(t)
						req.ProtoMajor = 2
						cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
							ctx, st, _, derr := cs.AttachWatch(r.Context(), stopWatch)
							if derr != nil {
								t.Errorf("AttachWatch: %v", derr)
								ready <- struct{}{}
								return
							}
							defer st.Cancel(nil)
							if err := st.BeginSend(); err != nil {
								t.Errorf("BeginSend: %v", err)
								ready <- struct{}{}
								return
							}
							ready <- struct{}{}
							<-ctx.Done()
							if w.csMuHeld.Load() {
								csMuHeld.Store(true)
							}
						})).ServeHTTP(w, req)
					})
				}
				for range n {
					<-ready
				}
				if err := cs.EndWatches(); err != nil {
					t.Fatalf("EndWatches(%d): %v", n, err)
				}
				wg.Wait()
				if csMuHeld.Load() {
					t.Fatalf("EndWatches(%d) held Conns.mu during a deadline call", n)
				}
				if got := readCalls.Load(); got != int64(n) {
					t.Fatalf("EndWatches(%d) SetReadDeadline calls = %d, want %d", n, got, n)
				}
				if got := writeCalls.Load(); got != int64(n) {
					t.Fatalf("EndWatches(%d) SetWriteDeadline calls = %d, want %d", n, got, n)
				}
			})
		})
	}
}

func TestAttachBareContextBindsDoneRequest(t *testing.T) {
	evictCause := errors.New("evicted")
	stopWatch := errors.New("stop watch")
	for _, tc := range []struct {
		name   string
		attach func(*Conns, context.Context) (context.Context, *Stream)
	}{
		{"tx", (*Conns).AttachTx},
		{"watch", func(cs *Conns, ctx context.Context) (context.Context, *Stream) {
			sctx, st, _, err := cs.AttachWatch(ctx, stopWatch)
			if err != nil {
				t.Fatalf("AttachWatch: %v", err)
			}
			return sctx, st
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cs := New(testNow)
			ctx, st := tc.attach(cs, t.Context())
			defer st.Cancel(nil)
			if st.req == nil || !st.req.done || st.req.rc != nil {
				t.Fatalf("bare context bound req = %+v, want non-nil done request with nil rc", st.req)
			}
			if err := st.BeginSendWithTimeout(time.Second); err != nil {
				t.Fatalf("BeginSendWithTimeout = %v, want nil", err)
			}
			if err := st.TakeFlushErr(); err != nil {
				t.Fatalf("TakeFlushErr = %v, want nil", err)
			}
			if err := st.EndSend(nil); err != nil {
				t.Fatalf("EndSend(nil) = %v, want nil", err)
			}
			if err := st.Evict(evictCause); err != nil {
				t.Fatalf("Evict = %v, want nil", err)
			}
			if !errors.Is(context.Cause(ctx), evictCause) || !errors.Is(st.EvictErr(), evictCause) {
				t.Fatalf("cause/EvictErr = (%v, %v), want %v", context.Cause(ctx), st.EvictErr(), evictCause)
			}
			if err := st.BeginSend(); !errors.Is(err, evictCause) {
				t.Fatalf("BeginSend after Evict = %v, want %v", err, evictCause)
			}
		})
	}
}

type lockCheckCloseConn struct {
	net.Conn
	cs       *Conns
	closes   atomic.Int32
	csMuHeld atomic.Bool
}

func (c *lockCheckCloseConn) Close() error {
	c.closes.Add(1)
	if !c.cs.mu.TryLock() {
		c.csMuHeld.Store(true)
		return nil
	}
	c.cs.mu.Unlock()
	return nil
}

// TestEndWatchesSkipsRequestRemovedAfterDrain verifies that if one drained
// Watch stream returns from ServeHTTP while EndWatches is running deadline
// calls on another stream, EndWatches skips SetReadDeadline and
// SetWriteDeadline for the removed request.
func TestEndWatchesSkipsRequestRemovedAfterDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := New(testNow)
		first := make(chan int, 2)
		release := make(chan struct{})
		ready := make(chan struct{}, 2)
		ret := []chan struct{}{make(chan struct{}), make(chan struct{})}
		served := []chan struct{}{make(chan struct{}), make(chan struct{})}
		ws := make([]*lockCheckDeadlineWriter, 2)
		var (
			wg     sync.WaitGroup
			endErr error
		)
		for i := range 2 {
			ws[i] = &lockCheckDeadlineWriter{
				header:     http.Header{},
				cs:         cs,
				checkConns: true,
				onRead: func() {
					first <- i
					<-release
				},
			}
			wg.Go(func() {
				defer close(served[i])
				req := httptestRequest(t)
				req.ProtoMajor = 2
				cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
					_, st, _, derr := cs.AttachWatch(r.Context(), errors.New("stop"))
					if derr != nil {
						t.Errorf("AttachWatch(%d): %v", i, derr)
						ready <- struct{}{}
						return
					}
					defer st.Cancel(nil)
					if err := st.BeginSend(); err != nil {
						t.Errorf("BeginSend(%d): %v", i, err)
						ready <- struct{}{}
						return
					}
					ready <- struct{}{}
					<-ret[i]
				})).ServeHTTP(ws[i], req)
			})
		}
		<-ready
		<-ready
		wg.Go(func() { endErr = cs.EndWatches() })
		i := <-first
		other := 1 - i
		close(ret[other])
		<-served[other]
		close(release)
		close(ret[i])
		wg.Wait()

		if endErr != nil {
			t.Fatalf("EndWatches = %v, want nil", endErr)
		}
		if ws[i].csMuHeld.Load() || ws[other].csMuHeld.Load() {
			t.Fatalf("Conns.mu held during deadline calls: first=%t, other=%t", ws[i].csMuHeld.Load(), ws[other].csMuHeld.Load())
		}
		if r, wr := ws[i].counts(); r != 1 || wr != 1 {
			t.Fatalf("first stream deadline calls = (read=%d, write=%d), want (1, 1)", r, wr)
		}
		if r, wr := ws[other].counts(); r != 0 || wr != 0 {
			t.Fatalf("removed stream deadline calls = (read=%d, write=%d), want (0, 0)", r, wr)
		}
	})
}

// TestLateAttachDeadlineOutsideConnsMu verifies that a late AttachWatch after
// EndWatches calls SetReadDeadline without holding Conns.mu.
func TestLateAttachDeadlineOutsideConnsMu(t *testing.T) {
	cs := New(testNow)
	if err := cs.EndWatches(); err != nil {
		t.Fatalf("EndWatches: %v", err)
	}
	w := &lockCheckDeadlineWriter{header: http.Header{}, cs: cs, checkConns: true}
	var derr error
	cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, st, _, err := cs.AttachWatch(r.Context(), errors.New("stop"))
		derr = err
		st.Cancel(nil)
	})).ServeHTTP(w, httptestRequest(t))
	if derr != nil {
		t.Fatalf("AttachWatch deadline error = %v, want nil", derr)
	}
	if r, wr := w.counts(); r != 1 || wr != 0 {
		t.Fatalf("deadline calls = (read=%d, write=%d), want (1, 0)", r, wr)
	}
	if w.csMuHeld.Load() {
		t.Fatal("late attach held Conns.mu across SetReadDeadline")
	}
}

// TestCloseAfterOutsideConnsMu verifies that CloseAfter calls net.Conn.Close
// and request.end deadline calls without holding Conns.mu.
func TestCloseAfterOutsideConnsMu(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := New(testNow)
		drop := &lockCheckCloseConn{cs: cs}
		keep := &lockCheckCloseConn{cs: cs}
		cs.ConnState(drop, http.StateNew)
		cs.ConnState(keep, http.StateNew)
		w := &lockCheckDeadlineWriter{header: http.Header{}, cs: cs, checkConns: true}
		started := make(chan struct{})
		ret := make(chan struct{})
		var (
			wg       sync.WaitGroup
			closeErr error
		)
		wg.Go(func() {
			r := httptestRequest(t)
			cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
				close(started)
				<-ret
			})).ServeHTTP(w, r.WithContext(cs.ConnContext(r.Context(), keep)))
		})
		<-started
		answer := cs.ConnContext(t.Context(), keep)
		wg.Go(func() { closeErr = cs.CloseAfter([]context.Context{answer}) })
		synctest.Wait()
		cs.ConnState(keep, http.StateClosed)
		close(ret)
		wg.Wait()

		if closeErr != nil {
			t.Fatalf("CloseAfter = %v, want nil", closeErr)
		}
		if got := drop.closes.Load(); got != 1 {
			t.Fatalf("drop Close calls = %d, want 1", got)
		}
		if got := keep.closes.Load(); got != 0 {
			t.Fatalf("keep Close calls = %d, want 0", got)
		}
		if r, wr := w.counts(); r != 1 || wr != 1 {
			t.Fatalf("deadline calls = (read=%d, write=%d), want (1, 1)", r, wr)
		}
		if drop.csMuHeld.Load() || w.csMuHeld.Load() {
			t.Fatalf("Conns.mu held: Close=%t, Set*Deadline=%t", drop.csMuHeld.Load(), w.csMuHeld.Load())
		}
	})
}
