package server

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"testing/synctest"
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

// TestCloseAfterClosesAConnectionOfAnAnswerAfterTheAnswer runs three
// requests at the limit of the wait after SIGTERM. An HTTP/2 connection
// carries the request that answers, and another request. An HTTP/1.1
// connection carries a third request. closeAfter closes the HTTP/1.1
// connection at once, and ends the other request on the HTTP/2 connection.
// The answer still reaches the client, and closeAfter returns after the
// HTTP/2 connection closed.
func TestCloseAfterClosesAConnectionOfAnAnswerAfterTheAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := newConns()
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
		hs := &http.Server{Handler: cs.handler(mux), Protocols: &protocols, ConnContext: cs.connContext, ConnState: cs.connState}
		ln := newPipeListener()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()

		dial := func(context.Context, string, string) (net.Conn, error) { return ln.dial(), nil }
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
		go func() { closed <- cs.closeAfter([]context.Context{answerCtx}) }()
		synctest.Wait()
		if got := <-otherH1; got.err == nil {
			t.Errorf("the request on the HTTP/1.1 connection got %q, want the end of the connection", got.body)
		}
		if len(otherH2) != 1 {
			t.Error("the other request on the HTTP/2 connection of the answer did not end")
		}
		if len(closed) != 0 {
			t.Fatal("closeAfter returned before the answer")
		}

		close(release)
		if got := <-answer; got.err != nil || got.body != connsAnswer {
			t.Errorf("the request that answers got %q and the error %v, want %q", got.body, got.err, connsAnswer)
		}
		if err := <-closed; err != nil {
			t.Errorf("closeAfter = %v, want nil", err)
		}
		if err := hs.Close(); err != nil {
			t.Errorf("close the server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve returned %v, want %v", err, http.ErrServerClosed)
		}
	})
}

// TestBeginConsumeSendReturnsFalseAfterEndConsumes verifies that
// beginConsumeSend returns false without setting req.sending or expiring the
// write deadline once endConsumes has already ended Consume streams (SIGTERM
// before SubscribeResult send), and that endConsumeSend clears req.sending so
// a subsequent endConsumes leaves the write deadline intact.
func TestBeginConsumeSendReturnsFalseAfterEndConsumes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := newConns()
		entered := make(chan struct{})
		release := make(chan struct{})
		mux := http.NewServeMux()
		mux.HandleFunc("GET /consume", func(w http.ResponseWriter, r *http.Request) {
			cs.consume(r.Context())
			req, ok := r.Context().Value(requestKey{}).(*request)
			if !ok {
				t.Errorf("request missing from context")
				return
			}
			if !cs.beginConsumeSend(r.Context()) {
				t.Errorf("beginConsumeSend before endConsumes = false, want true")
				return
			}
			if !req.sending {
				t.Errorf("req.sending after beginConsumeSend = false, want true")
			}
			cs.endConsumeSend(r.Context())
			if req.sending {
				t.Errorf("req.sending after endConsumeSend = true, want false")
			}
			close(entered)
			<-release
			if cs.beginConsumeSend(r.Context()) {
				t.Errorf("beginConsumeSend after endConsumes = true, want false")
			}
			if req.sending {
				t.Errorf("req.sending after rejected beginConsumeSend = true, want false")
			}
			if _, err := io.WriteString(w, connsAnswer); err != nil {
				t.Errorf("write response after rejected beginConsumeSend: %v", err)
			}
		})
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		hs := &http.Server{Handler: cs.handler(mux), Protocols: &protocols, ConnContext: cs.connContext, ConnState: cs.connState}
		ln := newPipeListener()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()

		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &h2, DialContext: func(context.Context, string, string) (net.Conn, error) { return ln.dial(), nil }}
		defer tr.CloseIdleConnections()

		resCh := make(chan connsResult, 1)
		go connsGet(tr, "/consume", resCh)
		<-entered
		synctest.Wait()

		cs.stop()
		if err := cs.endConsumes(); err != nil {
			t.Fatalf("endConsumes = %v, want nil", err)
		}
		close(release)

		if got := <-resCh; got.err != nil || got.body != connsAnswer {
			t.Fatalf("response after rejected beginConsumeSend = %+v, want %q and nil err", got, connsAnswer)
		}
		if err := hs.Close(); err != nil {
			t.Errorf("close the server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve returned %v, want %v", err, http.ErrServerClosed)
		}
	})
}
