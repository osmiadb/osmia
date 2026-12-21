package boot

import (
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/server"
)

// heldBody is the body of a request. A read that began before hold, and
// returns after it, waits for the close of release before it returns. A
// read that begins after hold does not wait.
type heldBody struct {
	io.ReadCloser
	hold    atomic.Bool
	release <-chan struct{}
}

func (b *heldBody) Read(p []byte) (int, error) {
	before := !b.hold.Load()
	n, err := b.ReadCloser.Read(p)
	if before && b.hold.Load() {
		<-b.release
	}
	return n, err
}

// TestTheStopWaitsForTheReaderOfCreditsOfAnEndedConsume ends a stream of
// Consume from the server, with a DROP CONSUMER, while the client keeps the
// stream open. The read of the credits of the stream, which ends after the
// handler, then waits on a held body. The stop of the server waits for that
// reader, and ends when the read returns.
func TestTheStopWaitsForTheReaderOfCreditsOfAnEndedConsume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var body atomic.Pointer[heldBody]
		env := startTestServerWith(t, nil, nil, func(h http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/Consume") {
					b := &heldBody{ReadCloser: r.Body, release: release}
					body.Store(b)
					r.Body = b
				}
				h.ServeHTTP(w, r)
			})
		})
		mustCatalogTx(t, env.client, "CREATE STREAM s (kind STRING, payload BYTES)", "CREATE CONSUMER c ON s")
		stream, err := env.client.Consume(t.Context())
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
		defer func() { _ = stream.Close() }()
		if err := stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c"}}}); err != nil {
			t.Fatalf("send SubscribeInit: %v", err)
		}
		res, err := stream.Receive()
		if err != nil || res.GetSubscribed() == nil {
			t.Fatalf("receive SubscribeResult = %v, %v", res, err)
		}
		if err := stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 1}}}); err != nil {
			t.Fatalf("send PullCredit: %v", err)
		}
		env.runBackground()
		body.Load().hold.Store(true)
		mustCatalogTx(t, env.client, "DROP CONSUMER c")
		env.runBackground()
		if _, err := stream.Receive(); err == nil {
			t.Fatal("the stream of Consume of a dropped Consumer received a message, want its end")
		}

		stopped := make(chan error, 1)
		go func() { stopped <- env.stop() }()
		// The stop ends the requests by the limit of its wait at the latest.
		sleepBubble(server.StopWait() + time.Second)
		if len(stopped) != 0 {
			t.Error("the server stopped while the reader of the credits of an ended stream of Consume ran")
		}
		close(release)
		if err := <-stopped; err != nil {
			t.Errorf("stop: %v", err)
		}
		if len(*env.codes) != 0 {
			t.Errorf("the process stopped with the exit codes %v", *env.codes)
		}
	})
}

// orderedBody blocks a Read that began before hold until handlerDone closes,
// signals afterHandler, and then waits until releaseReader closes before
// recording reader_released in the shared event log.
type orderedBody struct {
	io.ReadCloser
	hold          atomic.Bool
	blockedOnce   atomic.Bool
	blocked       chan struct{}
	handlerDone   <-chan struct{}
	afterHandler  chan struct{}
	releaseReader <-chan struct{}
	record        func(string)
}

func (b *orderedBody) Read(p []byte) (int, error) {
	before := !b.hold.Load()
	n, err := b.ReadCloser.Read(p)
	if before && b.hold.Load() {
		if b.blockedOnce.CompareAndSwap(false, true) {
			b.record("reader_blocked")
			close(b.blocked)
		}
		<-b.handlerDone
		if b.blockedOnce.Load() {
			select {
			case <-b.afterHandler:
			default:
				close(b.afterHandler)
			}
		}
		<-b.releaseReader
		b.record("reader_released")
	}
	return n, err
}

// TestShutdownDrainsQueueRenameHandlerBeforeCreditReaders forces a Consume
// stream detached by ALTER QUEUE ... RENAME TO (OBJECT_NOT_FOUND) to wait in
// its HTTP handler wrapper before closing handlerDone while its credit reader
// waits on handlerDone and then on releaseReader. Shutdown must not complete
// until the handler returns, unblocking the credit reader, and Finish waits
// for the credit reader to return after releaseReader closes.
func TestShutdownDrainsQueueRenameHandlerBeforeCreditReaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var events []string
		record := func(ev string) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		}

		handlerExiting := make(chan struct{})
		releaseHandler := make(chan struct{})
		handlerDone := make(chan struct{})
		readerBlocked := make(chan struct{})
		readerAfterHandler := make(chan struct{})
		releaseReader := make(chan struct{})
		closeHandler := sync.OnceFunc(func() { close(releaseHandler) })
		closeReader := sync.OnceFunc(func() { close(releaseReader) })
		defer func() {
			closeHandler()
			closeReader()
		}()
		var body atomic.Pointer[orderedBody]

		env := startTestServerWith(t, nil, nil, func(h http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/Consume") {
					b := &orderedBody{
						ReadCloser:    r.Body,
						blocked:       readerBlocked,
						handlerDone:   handlerDone,
						afterHandler:  readerAfterHandler,
						releaseReader: releaseReader,
						record:        record,
					}
					body.Store(b)
					r.Body = b
					defer func() {
						record("handler_exiting")
						close(handlerExiting)
						<-releaseHandler
						record("handler_done")
						close(handlerDone)
					}()
				}
				h.ServeHTTP(w, r)
			})
		})

		mustCatalogTx(t, env.client, "CREATE QUEUE q (kind STRING, payload BYTES)")
		stream, err := env.client.Consume(t.Context())
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
		defer func() { _ = stream.Close() }()
		if err := stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "q"}}}); err != nil {
			t.Fatalf("send SubscribeInit: %v", err)
		}
		res, err := stream.Receive()
		if err != nil || res.GetSubscribed() == nil || res.GetSubscribed().GetTarget() != "public.q" {
			t.Fatalf("receive SubscribeResult = %v, %v, want public.q", res, err)
		}
		if err := stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 1}}}); err != nil {
			t.Fatalf("send PullCredit: %v", err)
		}
		env.runBackground()

		recvErr := make(chan error, 1)
		body.Load().hold.Store(true)
		mustCatalogTx(t, env.client, "ALTER QUEUE q RENAME TO q2")
		env.runBackground()
		go func() {
			_, rerr := stream.Receive()
			recvErr <- rerr
		}()
		<-handlerExiting

		// CloseSend makes the credit reader's Read return EOF while the HTTP
		// handler wrapper is still open, so orderedBody blocks on handlerDone.
		if err := stream.CloseSend(); err != nil {
			t.Fatalf("CloseSend: %v", err)
		}
		<-readerBlocked

		stopped := make(chan error, 1)
		go func() {
			err := env.stop()
			record("stop_returned")
			stopped <- err
		}()
		synctest.Wait()
		if len(stopped) != 0 {
			t.Fatal("server stopped before active Consume handler returned")
		}
		select {
		case <-handlerDone:
			t.Fatal("handlerDone closed before releaseHandler")
		default:
		}

		closeHandler()
		if got := connectErrorReason(t, <-recvErr); got != reasons.ObjectNotFound.Reason() {
			t.Fatalf("detached Queue stream reason = %q, want %q", got, reasons.ObjectNotFound.Reason())
		}
		<-readerAfterHandler
		sleepBubble(server.StopWait() + time.Second)
		if len(stopped) != 0 {
			closeReader()
			if err := <-stopped; err != nil {
				t.Errorf("stop during cleanup: %v", err)
			}
			t.Fatal("server stopped while credit reader was still running after handler returned")
		}
		closeReader()
		if err := <-stopped; err != nil {
			t.Fatalf("stop: %v", err)
		}
		if len(*env.codes) != 0 {
			t.Fatalf("unexpected Halter exit codes: %v", *env.codes)
		}
		mu.Lock()
		gotEvents := slices.Clone(events)
		mu.Unlock()
		wantEvents := []string{"handler_exiting", "reader_blocked", "handler_done", "reader_released", "stop_returned"}
		// handler_exiting and reader_blocked can interleave before releaseHandler,
		// so verify handler_done strictly precedes reader_released and stop_returned.
		doneIdx := slices.Index(gotEvents, "handler_done")
		relIdx := slices.Index(gotEvents, "reader_released")
		stopIdx := slices.Index(gotEvents, "stop_returned")
		if len(gotEvents) != len(wantEvents) || doneIdx < 0 || relIdx < 0 || stopIdx < 0 || doneIdx >= relIdx || relIdx >= stopIdx {
			t.Fatalf("shutdown event order = %v, want handler_done < reader_released < stop_returned (all 5 events)", gotEvents)
		}
	})
}
