package boot

import (
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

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
