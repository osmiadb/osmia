package lifecycle

import (
	"bytes"
	"context"
	"errors"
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

type pipeListener struct {
	queue chan net.Conn
	once  sync.Once
}

func newPipeListener() *pipeListener { return &pipeListener{queue: make(chan net.Conn, 1)} }

func (l *pipeListener) dial() net.Conn {
	client, srv := net.Pipe()
	l.queue <- srv
	return client
}

func (l *pipeListener) Accept() (net.Conn, error) {
	conn, ok := <-l.queue
	if !ok {
		return nil, net.ErrClosed
	}
	return conn, nil
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.queue) })
	return nil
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
		tr := &http.Transport{Protocols: &h2, DialContext: func(context.Context, string, string) (net.Conn, error) { return ln.dial(), nil }}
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
