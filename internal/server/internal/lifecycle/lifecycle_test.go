package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
)

type stubTransitioner struct {
	calls int
}

func (s *stubTransitioner) AdvanceTransitions(context.Context, time.Time) error {
	s.calls++
	return nil
}

func newTestHalter() (*halt.Halter, *[]int) {
	var buf bytes.Buffer
	var codes []int
	return halt.New(logging.New(&buf, slog.LevelInfo), func(code int) { codes = append(codes, code) }), &codes
}

func TestAttachmentsLifecycle(t *testing.T) {
	cs := conns.New(func() clock.Mono { return clock.MonoFromElapsed(1000 * time.Second) })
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
	gate.Attach(lead, del, tr, nil, nil)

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
	gate.Attach(lead, del, nil, nil, nil)
	if gotTr, ok = gate.Transitions(); ok || gotTr != nil {
		t.Fatalf("Transitions after nil Attach = (%v, %v), want (nil, false)", gotTr, ok)
	}
	if _, err := gate.CloneSource(); err == nil {
		t.Fatal("CloneSource before attaching source = nil, want LEADER_UNAVAILABLE")
	} else if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.LeaderUnavailable {
		t.Fatalf("CloneSource before attach = %v, want LEADER_UNAVAILABLE", err)
	}
	var src CloneSource = stubCloneSource{}
	gate.Attach(lead, del, nil, nil, src)
	if got, err := gate.CloneSource(); err != nil || got == nil {
		t.Fatalf("CloneSource after attach = (%v, %v), want non-nil nil error", got, err)
	}
}

// TestLastSendEndsWithinTheGracePeriod counts the bound of the last send from
// the start of the stop, and not from its own start.
func TestLastSendEndsWithinTheGracePeriod(t *testing.T) {
	for _, waited := range []time.Duration{0, stopWaitLimit} {
		synctest.Test(t, func(t *testing.T) {
			gate := NewPhaseGate(PhaseDeps{Config: config.Config{}, Logger: logging.New(&bytes.Buffer{}, slog.LevelInfo), Halt: nil, Conns: nil})
			gate.stopping(t.Context())
			<-clock.NewElapsedTimer(waited).C()
			ctx, cancel := gate.LastSend(t.Context())
			defer cancel()
			began := clock.Monotonic()
			<-ctx.Done()
			if got, want := clock.Monotonic().Sub(began), lastSendLimit-waited; got != want {
				t.Errorf("after a wait of %s, the last send ends after %s, want %s", waited, got, want)
			}
		})
	}
}

type stubCloneSource struct{}

func (stubCloneSource) StreamClone(context.Context, func(*osmiav1.CloneResponse) error) error {
	return nil
}

func TestDoubleServingHaltsAndReportsBug(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := conns.New(func() clock.Mono { return clock.MonoFromElapsed(1000 * time.Second) })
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
		cs := conns.New(func() clock.Mono { return clock.MonoFromElapsed(1000 * time.Second) })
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
			consumeCtx, stream, _, derr := cs.AttachConsume(r.Context(), stopCause)
			if derr != nil {
				t.Errorf("AttachConsume: %v", derr)
			}
			defer stream.Cancel(nil)
			close(consumeEntered)
			<-consumeCtx.Done()
			close(consumeCanceled)
		})
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		hs := &http.Server{Handler: cs.Handler(mux), Protocols: &protocols, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
		lc := New(Deps{Phase: gate, HTTP: hs})
		ln := pipelistener.New()
		lc.Start(ln)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		served := make(chan error, 1)
		go func() { served <- lc.Serve(ctx, nil, func() []context.Context { return nil }) }()
		<-gate.Started()

		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &h2, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }}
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

func TestServeEndsWatchesImmediatelyBeforeWaitingOnNormalTxAndConsume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := conns.New(func() clock.Mono { return clock.MonoFromElapsed(1000 * time.Second) })
		h, codes := newTestHalter()
		gate := NewPhaseGate(PhaseDeps{
			Config: config.Config{Listen: "127.0.0.1:0", InMemory: false},
			Logger: logging.New(&bytes.Buffer{}, slog.LevelInfo),
			Halt:   h,
			Conns:  cs,
		})
		stopWatch := errors.New("stop watch")
		stopConsume := errors.New("stop consume")
		normalEntered := make(chan struct{})
		releaseNormal := make(chan struct{})
		txEntered := make(chan struct{})
		releaseTx := make(chan struct{})
		consumeEntered := make(chan struct{})
		consumeCanceled := make(chan struct{})
		watchEntered := make(chan struct{})
		watchCanceled := make(chan struct{})
		mux := http.NewServeMux()
		mux.HandleFunc("GET /normal", func(http.ResponseWriter, *http.Request) {
			close(normalEntered)
			<-releaseNormal
		})
		mux.HandleFunc("GET /tx", func(_ http.ResponseWriter, r *http.Request) {
			_, stream := cs.AttachTx(r.Context())
			defer stream.Cancel(nil)
			close(txEntered)
			<-releaseTx
		})
		mux.HandleFunc("GET /consume", func(_ http.ResponseWriter, r *http.Request) {
			consumeCtx, stream, _, derr := cs.AttachConsume(r.Context(), stopConsume)
			if derr != nil {
				t.Errorf("AttachConsume: %v", derr)
			}
			defer stream.Cancel(nil)
			close(consumeEntered)
			<-consumeCtx.Done()
			close(consumeCanceled)
		})
		mux.HandleFunc("GET /watch", func(_ http.ResponseWriter, r *http.Request) {
			watchCtx, stream, _, derr := cs.AttachWatch(r.Context(), stopWatch)
			if derr != nil {
				t.Errorf("AttachWatch: %v", derr)
			}
			defer stream.Cancel(nil)
			close(watchEntered)
			<-watchCtx.Done()
			if !errors.Is(context.Cause(watchCtx), stopWatch) {
				t.Errorf("watchCtx cause = %v, want %v", context.Cause(watchCtx), stopWatch)
			}
			close(watchCanceled)
		})
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		hs := &http.Server{Handler: cs.Handler(mux), Protocols: &protocols, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
		lc := New(Deps{Phase: gate, HTTP: hs})
		ln := pipelistener.New()
		lc.Start(ln)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		served := make(chan error, 1)
		go func() { served <- lc.Serve(ctx, nil, func() []context.Context { return nil }) }()
		<-gate.Started()

		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &h2, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }}
		defer tr.CloseIdleConnections()

		startReq := func(path string) chan error {
			done := make(chan error, 1)
			go func() {
				req, err := http.NewRequest(http.MethodGet, "http://pipe"+path, nil)
				if err != nil {
					done <- err
					return
				}
				res, err := tr.RoundTrip(req)
				if err != nil {
					done <- err
					return
				}
				done <- res.Body.Close()
			}()
			return done
		}
		normalDone := startReq("/normal")
		txDone := startReq("/tx")
		consumeDone := startReq("/consume")
		watchDone := startReq("/watch")
		<-normalEntered
		<-txEntered
		<-consumeEntered
		<-watchEntered

		cancel()
		synctest.Wait()
		// Watch ends immediately when shutdown begins.
		select {
		case <-watchCanceled:
		default:
			t.Fatal("Watch stream did not end immediately on Stop")
		}
		if err := <-watchDone; err != nil {
			t.Fatalf("watch request: %v", err)
		}
		// normal and tx keep waitCtx waiting up to StopWait (25s), and Consume
		// stays open until after waitCtx.
		waitTimer := clock.NewTimer(clock.Real{}, stopWaitLimit-time.Second)
		<-waitTimer.C()
		synctest.Wait()
		select {
		case <-consumeCanceled:
			t.Fatal("Consume stream ended before StopWait while normal and tx were active")
		default:
		}
		close(releaseNormal)
		synctest.Wait()
		if err := <-normalDone; err != nil {
			t.Fatalf("normal request: %v", err)
		}
		// Active *txState alone still keeps waitCtx waiting before EndConsumes.
		select {
		case <-consumeCanceled:
			t.Fatal("Consume stream ended while active Transaction stream was still running")
		default:
		}
		close(releaseTx)
		<-consumeCanceled
		if err := <-txDone; err != nil {
			t.Fatalf("tx request: %v", err)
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

type failingReadDeadlineWriter struct {
	header  http.Header
	readErr error
}

func (w *failingReadDeadlineWriter) Header() http.Header             { return w.header }
func (w *failingReadDeadlineWriter) Write(p []byte) (int, error)     { return len(p), nil }
func (w *failingReadDeadlineWriter) WriteHeader(int)                 {}
func (w *failingReadDeadlineWriter) SetReadDeadline(time.Time) error { return w.readErr }

func TestServeReportsEndWatchesErrorAsBug(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := conns.New(func() clock.Mono { return clock.MonoFromElapsed(1000 * time.Second) })
		h, codes := newTestHalter()
		gate := NewPhaseGate(PhaseDeps{
			Config: config.Config{Listen: "127.0.0.1:0", InMemory: false},
			Logger: logging.New(&bytes.Buffer{}, slog.LevelInfo),
			Halt:   h,
			Conns:  cs,
		})
		readErr := errors.New("watch read deadline boom")
		entered := make(chan struct{})
		release := make(chan struct{})
		watchReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://pipe/watch", nil)
		if err != nil {
			t.Fatal(err)
		}
		go cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, st, _, derr := cs.AttachWatch(r.Context(), errors.New("stop watch"))
			if derr != nil {
				t.Errorf("AttachWatch: %v", derr)
				return
			}
			defer st.Cancel(nil)
			close(entered)
			<-release
		})).ServeHTTP(&failingReadDeadlineWriter{header: http.Header{}, readErr: readErr}, watchReq)
		<-entered

		var protocols http.Protocols
		protocols.SetHTTP1(true)
		hs := &http.Server{Handler: cs.Handler(http.NewServeMux()), Protocols: &protocols, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
		lc := New(Deps{Phase: gate, HTTP: hs})
		ln := pipelistener.New()
		lc.Start(ln)
		ctx, cancel := context.WithCancel(t.Context())
		served := make(chan error, 1)
		go func() { served <- lc.Serve(ctx, nil, func() []context.Context { return nil }) }()
		<-gate.Started()

		cancel()
		err = <-served
		close(release)
		synctest.Wait()
		if !errors.Is(err, readErr) {
			t.Fatalf("Serve error = %v, want %v", err, readErr)
		}
		if len(*codes) != 1 || (*codes)[0] != 1 {
			t.Fatalf("exit codes = %v, want [1]", *codes)
		}
	})
}
