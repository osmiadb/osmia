package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
)

type stubTransitioner struct {
	calls int
}

func (s *stubTransitioner) AdvanceTransitions(context.Context, time.Time) error {
	s.calls++
	return nil
}

// pipeListener is an in-memory net.Listener backed by net.Pipe connections.
//
// mu guards closed and queue. ready is buffered 1 and is never closed; callers
// signal it on enqueue and close, and Accept re-signals it when closed is true
// or more connections remain queued, so concurrent waiters cannot strand and
// dial can never send on a closed channel. Every queued server end is handed
// to either Accept or Close once.
type pipeListener struct {
	mu     sync.Mutex
	closed bool
	queue  []net.Conn
	ready  chan struct{}
}

func newPipeListener() *pipeListener {
	return &pipeListener{ready: make(chan struct{}, 1)}
}

func (l *pipeListener) signal() {
	select {
	case l.ready <- struct{}{}:
	default:
	}
}

func (l *pipeListener) dial(ctx context.Context) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil, net.ErrClosed
	}
	client, srv := net.Pipe()
	l.queue = append(l.queue, srv)
	l.signal()
	l.mu.Unlock()
	return client, nil
}

func (l *pipeListener) Accept() (net.Conn, error) {
	for {
		l.mu.Lock()
		if l.closed {
			l.signal()
			l.mu.Unlock()
			return nil, net.ErrClosed
		}
		if len(l.queue) > 0 {
			conn := l.queue[0]
			l.queue[0] = nil
			l.queue = l.queue[1:]
			if len(l.queue) == 0 {
				l.queue = nil
			} else {
				l.signal()
			}
			l.mu.Unlock()
			return conn, nil
		}
		l.mu.Unlock()

		<-l.ready
	}
}

func (l *pipeListener) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	queued := l.queue
	l.queue = nil
	l.signal()
	l.mu.Unlock()

	var errs []error
	for _, conn := range queued {
		if err := conn.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (l *pipeListener) Addr() net.Addr { return pipeAddr{} }

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "127.0.0.1:0" }

func newTestHalter() (*halt.Halter, *[]int) {
	var buf bytes.Buffer
	var codes []int
	return halt.New(logging.New(&buf, slog.LevelInfo), func(code int) { codes = append(codes, code) }), &codes
}

func TestAttachmentsLifecycle(t *testing.T) {
	cs := conns.New()
	h, _ := newTestHalter()
	gate := NewPhaseGate(PhaseDeps{
		Config: config.Config{Listen: "127.0.0.1:0", InMemory: false},
		Logger: logging.New(&bytes.Buffer{}, slog.LevelInfo),
		Halt:   h,
		Conns:  cs,
	})

	if _, err := gate.Leader(); err == nil {
		t.Fatal("Leader before Attach = nil err, want LEADER_UNAVAILABLE")
	} else if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.LeaderUnavailable {
		t.Fatalf("Leader before Attach = %v, want LEADER_UNAVAILABLE", err)
	}
	if _, err := gate.Delivery(); err == nil {
		t.Fatal("Delivery before Attach = nil err, want LEADER_UNAVAILABLE")
	} else if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.LeaderUnavailable {
		t.Fatalf("Delivery before Attach = %v, want LEADER_UNAVAILABLE", err)
	}
	if _, ok := gate.Transitions(); ok {
		t.Fatal("Transitions before Attach = true, want false")
	}

	lead := &queryprocessor.Processor{}
	del := &delivery.Service{}
	tr := &stubTransitioner{}
	gate.Attach(lead, del, tr)

	gotLead, err := gate.Leader()
	if err != nil || gotLead != lead {
		t.Fatalf("Leader after Attach = (%p, %v), want (%p, nil)", gotLead, err, lead)
	}
	gotDel, err := gate.Delivery()
	if err != nil || gotDel != del {
		t.Fatalf("Delivery after Attach = (%p, %v), want (%p, nil)", gotDel, err, del)
	}
	gotTr, ok := gate.Transitions()
	if !ok || gotTr != tr {
		t.Fatalf("Transitions after Attach = (%v, %v), want (%v, true)", gotTr, ok, tr)
	}

	// Attach replaces the full snapshot atomically; nil tr clears Transitions.
	gate.Attach(lead, del, nil)
	if gotTr, ok = gate.Transitions(); ok || gotTr != nil {
		t.Fatalf("Transitions after nil Attach = (%v, %v), want (nil, false)", gotTr, ok)
	}
}

func TestDoubleServingHaltsAndReportsBug(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := conns.New()
		h, codes := newTestHalter()
		gate := NewPhaseGate(PhaseDeps{
			Config: config.Config{Listen: "127.0.0.1:0", InMemory: false},
			Logger: logging.New(&bytes.Buffer{}, slog.LevelInfo),
			Halt:   h,
			Conns:  cs,
		})
		gate.Serving(t.Context(), "127.0.0.1:0")
		gate.Serving(t.Context(), "127.0.0.1:0")
		if len(*codes) != 1 || (*codes)[0] != 1 {
			t.Fatalf("exit codes after double Serving = %v, want [1]", *codes)
		}
		select {
		case err := <-gate.bugs:
			if err == nil {
				t.Fatal("bugs channel received nil error")
			}
		default:
			t.Fatal("bugs channel did not receive double-serving defect error")
		}
	})
}

func TestServeDrainsNormalRequestsBeforeEndingConsumes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := conns.New()
		h, codes := newTestHalter()
		gate := NewPhaseGate(PhaseDeps{
			Config: config.Config{Listen: "127.0.0.1:0", InMemory: false},
			Logger: logging.New(&bytes.Buffer{}, slog.LevelInfo),
			Halt:   h,
			Conns:  cs,
		})
		stopCause := errors.New("stop consume")
		normalEntered := make(chan struct{})
		releaseNormal := make(chan struct{})
		consumeEntered := make(chan struct{})
		consumeCanceled := make(chan struct{})
		mux := http.NewServeMux()
		mux.HandleFunc("GET /normal", func(http.ResponseWriter, *http.Request) {
			close(normalEntered)
			<-releaseNormal
		})
		mux.HandleFunc("GET /consume", func(_ http.ResponseWriter, r *http.Request) {
			consumeCtx, cancelConsume, _ := cs.AttachConsume(r.Context(), stopCause)
			defer cancelConsume(nil)
			close(consumeEntered)
			<-consumeCtx.Done()
			close(consumeCanceled)
		})
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		hs := &http.Server{Handler: cs.Handler(mux), Protocols: &protocols, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
		lc := New(Deps{Phase: gate, HTTP: hs})
		ln := newPipeListener()
		lc.Start(ln)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		served := make(chan error, 1)
		go func() { served <- lc.Serve(ctx, nil, func() []context.Context { return nil }) }()
		<-gate.Started()

		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &h2, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.dial(ctx) }}
		defer tr.CloseIdleConnections()

		normalDone := make(chan error, 1)
		consumeDone := make(chan error, 1)
		go func() {
			req, err := http.NewRequest(http.MethodGet, "http://pipe/normal", nil)
			if err != nil {
				normalDone <- err
				return
			}
			res, err := tr.RoundTrip(req)
			if err != nil {
				normalDone <- err
				return
			}
			normalDone <- res.Body.Close()
		}()
		go func() {
			req, err := http.NewRequest(http.MethodGet, "http://pipe/consume", nil)
			if err != nil {
				consumeDone <- err
				return
			}
			res, err := tr.RoundTrip(req)
			if err != nil {
				consumeDone <- err
				return
			}
			consumeDone <- res.Body.Close()
		}()
		<-normalEntered
		<-consumeEntered

		cancel()
		synctest.Wait()
		// While the normal request is still running, Consume must remain open.
		select {
		case <-consumeCanceled:
			t.Fatal("Consume stream ended before normal request finished")
		default:
		}

		close(releaseNormal)
		<-consumeCanceled
		if err := <-normalDone; err != nil {
			t.Fatalf("normal request: %v", err)
		}
		if err := <-consumeDone; err != nil {
			t.Fatalf("consume request: %v", err)
		}
		if err := <-served; err != nil {
			t.Fatalf("Serve = %v, want nil", err)
		}
		if len(*codes) != 0 {
			t.Fatalf("unexpected exit codes: %v", *codes)
		}
	})
}

func TestPipeListenerLifecycle(t *testing.T) {
	t.Run("DialAfterCloseReturnsErrClosed", func(t *testing.T) {
		ln := newPipeListener()
		if err := ln.Close(); err != nil {
			t.Fatalf("Close = %v, want nil", err)
		}
		if err := ln.Close(); err != nil {
			t.Fatalf("second Close = %v, want nil", err)
		}
		conn, err := ln.dial(t.Context())
		if !errors.Is(err, net.ErrClosed) || conn != nil {
			t.Fatalf("dial after Close = (%v, %v), want (nil, net.ErrClosed)", conn, err)
		}
		acc, err := ln.Accept()
		if !errors.Is(err, net.ErrClosed) || acc != nil {
			t.Fatalf("Accept after Close = (%v, %v), want (nil, net.ErrClosed)", acc, err)
		}
	})

	t.Run("DialCanceledContext", func(t *testing.T) {
		ln := newPipeListener()
		defer func() { _ = ln.Close() }()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		conn, err := ln.dial(ctx)
		if !errors.Is(err, context.Canceled) || conn != nil {
			t.Fatalf("dial with canceled context = (%v, %v), want (nil, context.Canceled)", conn, err)
		}
	})

	t.Run("CloseDrainsQueuedConnsWithoutClosingAccepted", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := newPipeListener()
			acceptedClient, err := ln.dial(t.Context())
			if err != nil {
				t.Fatalf("first dial = %v, want nil", err)
			}
			defer func() { _ = acceptedClient.Close() }()

			acceptedSrv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept = %v, want nil", err)
			}
			defer func() { _ = acceptedSrv.Close() }()

			// Queue two unaccepted connections (more than the former buffer of 1)
			// and close the listener while a second dial runs concurrently.
			queued1, err := ln.dial(t.Context())
			if err != nil {
				t.Fatalf("second dial = %v, want nil", err)
			}
			defer func() { _ = queued1.Close() }()

			dialErr := make(chan error, 1)
			dialConn := make(chan net.Conn, 1)
			go func() {
				c, derr := ln.dial(t.Context())
				dialConn <- c
				dialErr <- derr
			}()
			synctest.Wait()

			if err := ln.Close(); err != nil {
				t.Fatalf("Close = %v, want nil", err)
			}
			if derr := <-dialErr; derr != nil {
				t.Fatalf("concurrent dial = %v, want nil", derr)
			}
			queued2 := <-dialConn
			defer func() { _ = queued2.Close() }()

			for i, c := range []net.Conn{queued1, queued2} {
				var buf [1]byte
				if n, rerr := c.Read(buf[:]); n != 0 || !errors.Is(rerr, io.EOF) {
					t.Fatalf("queued[%d].Read = (%d, %v), want (0, io.EOF)", i, n, rerr)
				}
			}

			// The connection accepted before Close stays open.
			writeErr := make(chan error, 1)
			go func() {
				_, werr := acceptedSrv.Write([]byte("ok"))
				writeErr <- werr
			}()
			var got [2]byte
			if _, rerr := io.ReadFull(acceptedClient, got[:]); rerr != nil {
				t.Fatalf("acceptedClient.ReadFull = %v, want nil", rerr)
			}
			if werr := <-writeErr; werr != nil {
				t.Fatalf("acceptedSrv.Write = %v, want nil", werr)
			}
			if string(got[:]) != "ok" {
				t.Fatalf("acceptedClient got %q, want %q", string(got[:]), "ok")
			}
		})
	})

	t.Run("CloseUnblocksAllAcceptWaiters", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := newPipeListener()
			errs := make(chan error, 2)
			var wg sync.WaitGroup
			for range 2 {
				wg.Go(func() {
					_, err := ln.Accept()
					errs <- err
				})
			}
			synctest.Wait()

			if err := ln.Close(); err != nil {
				t.Fatalf("Close = %v, want nil", err)
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				if !errors.Is(err, net.ErrClosed) {
					t.Fatalf("Accept error after Close = %v, want net.ErrClosed", err)
				}
			}
		})
	})

	t.Run("AcceptWakesOnDialAndServesFIFO", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := newPipeListener()
			defer func() { _ = ln.Close() }()

			firstSrv := make(chan net.Conn, 1)
			firstErr := make(chan error, 1)
			go func() {
				srv, err := ln.Accept()
				firstSrv <- srv
				firstErr <- err
			}()
			synctest.Wait()

			c1, err := ln.dial(t.Context())
			if err != nil {
				t.Fatalf("dial 1 = %v, want nil", err)
			}
			defer func() { _ = c1.Close() }()
			c2, err := ln.dial(t.Context())
			if err != nil {
				t.Fatalf("dial 2 = %v, want nil", err)
			}
			defer func() { _ = c2.Close() }()

			if err := <-firstErr; err != nil {
				t.Fatalf("first Accept = %v, want nil", err)
			}
			s1 := <-firstSrv
			defer func() { _ = s1.Close() }()

			s2, err := ln.Accept()
			if err != nil {
				t.Fatalf("second Accept = %v, want nil", err)
			}
			defer func() { _ = s2.Close() }()

			var wg sync.WaitGroup
			writeErrs := make(chan error, 2)
			for _, pair := range []struct {
				srv net.Conn
				msg string
			}{{s1, "1"}, {s2, "2"}} {
				wg.Go(func() {
					_, werr := pair.srv.Write([]byte(pair.msg))
					writeErrs <- werr
				})
			}

			var b1, b2 [1]byte
			if _, rerr := io.ReadFull(c1, b1[:]); rerr != nil {
				t.Fatalf("c1.ReadFull = %v, want nil", rerr)
			}
			if _, rerr := io.ReadFull(c2, b2[:]); rerr != nil {
				t.Fatalf("c2.ReadFull = %v, want nil", rerr)
			}
			wg.Wait()
			close(writeErrs)
			for werr := range writeErrs {
				if werr != nil {
					t.Fatalf("write err = %v, want nil", werr)
				}
			}
			if string(b1[:]) != "1" || string(b2[:]) != "2" {
				t.Fatalf("received (%q, %q), want (\"1\", \"2\")", string(b1[:]), string(b2[:]))
			}
		})
	})
}
