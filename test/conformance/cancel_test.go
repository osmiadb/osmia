package conformance

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The tests in this file end a request before the server answers it. The
// client never gets the answer, so the tests observe the end of the request
// in osmia_rpc_requests_total of /metrics.

// cancelDeadline is the deadline that the client gives a held request.
// cancelPastDeadline is how long the client keeps the request after the
// server has it, before it ends the request. It is longer than the deadline,
// so the deadline has passed when the request ends.
const (
	cancelDeadline     = 100 * time.Millisecond
	cancelPastDeadline = 500 * time.Millisecond
)

// cancelPatience is how long a test waits for /metrics to count a request
// that ended.
const cancelPatience = 10 * time.Second

// rpcCount returns the value of osmia_rpc_requests_total for the method, the
// gRPC code, and the reason on s. It returns 0 when /metrics has no such
// series.
func rpcCount(t *testing.T, s *osmiaServer, method, code, reason string) float64 {
	t.Helper()
	f, ok := endpointsScrape(t, s)["osmia_rpc_requests_total"]
	if !ok {
		return 0
	}
	for _, m := range f.GetMetric() {
		l := endpointsLabels(m)
		if l["method"] == method && l["grpc_code"] == code && l["reason"] == reason {
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

// awaitRPCCount waits until /metrics of s counts one request of GetServerInfo
// that ended with the gRPC code and no reason.
func awaitRPCCount(t *testing.T, s *osmiaServer, code string) {
	t.Helper()
	deadline := osClock.Now().Add(cancelPatience)
	for {
		n := rpcCount(t, s, "GetServerInfo", code, "")
		if n == 1 {
			return
		}
		if n > 1 || osClock.Now().After(deadline) {
			t.Fatalf("osmia_rpc_requests_total counts %v requests of GetServerInfo with %s and no reason, want 1", n, code)
		}
		pause(t, 10*time.Millisecond)
	}
}

// holdRequest starts a request of GetServerInfo on s through e. The client
// sends the head of the request, and never sends its body, so the request
// stays in progress. When timeout is not 0, the request has that deadline.
// holdRequest returns after the server has the request, and returns the
// function that ends the request from the client side.
func holdRequest(t *testing.T, s *osmiaServer, e entryPoint, timeout time.Duration) (end func()) {
	t.Helper()
	switch e {
	case entryHTTPJSON:
		return holdConnectRequest(t, s, timeout)
	case entryGRPC:
		return holdGRPCRequest(t, s, timeout)
	}
	t.Fatalf("no held request for the entry point %q", e)
	return nil
}

// holdConnectRequest holds a request over HTTP/JSON. The head asks for 100
// Continue, and the server answers 100 when the handler begins to read the
// body. The request ends when the client closes the connection.
func holdConnectRequest(t *testing.T, s *osmiaServer, timeout time.Duration) func() {
	t.Helper()
	var d net.Dialer
	conn, err := d.DialContext(t.Context(), "tcp", s.addr)
	if err != nil {
		t.Fatalf("connect to %s: %v", s.addr, err)
	}
	head := shutdownHeldRequest
	if timeout != 0 {
		head = strings.Replace(head, "Expect:", "Connect-Timeout-Ms: "+strconv.FormatInt(timeout.Milliseconds(), 10)+"\r\nExpect:", 1)
	}
	if _, err := conn.Write([]byte(head)); err != nil {
		t.Fatalf("send the head of a request: %v", err)
	}
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("read the answer to the head of the request: %v", err)
	}
	if err := res.Body.Close(); err != nil {
		t.Fatalf("close the body of the answer to the head of the request: %v", err)
	}
	if res.StatusCode != http.StatusContinue {
		t.Fatalf("the answer to the head of the request is %d, want 100", res.StatusCode)
	}
	return func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close the connection of the held request: %v", err)
		}
	}
}

// holdGRPCRequest holds a request over gRPC on HTTP/2 without TLS. The
// request ends when the client cancels it, which resets its HTTP/2 stream.
// HTTP/2 gives no sign that the server has the request, so the function
// waits for cancelPastDeadline before it returns.
func holdGRPCRequest(t *testing.T, s *osmiaServer, timeout time.Duration) func() {
	t.Helper()
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	tr := &http.Transport{Protocols: &protocols}
	t.Cleanup(tr.CloseIdleConnections)
	ctx, cancel := context.WithCancel(t.Context())
	body, w := io.Pipe()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.baseURL()+"/osmia.v1.DatabaseService/GetServerInfo", body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("Te", "trailers")
	if timeout != 0 {
		req.Header.Set("Grpc-Timeout", strconv.FormatInt(timeout.Milliseconds(), 10)+"m")
	}
	done := make(chan error, 1)
	//testcheck:allow the request does not return until the test ends it
	go func() {
		res, err := (&http.Client{Transport: tr}).Do(req)
		if err == nil {
			_, err = io.Copy(io.Discard, res.Body)
			err = errors.Join(err, res.Body.Close())
		}
		done <- err
	}()
	pause(t, cancelPastDeadline)
	return func() {
		cancel()
		if err := <-done; err == nil {
			t.Errorf("the held request got a whole response, want the end of the request by the client")
		}
		if err := w.Close(); err != nil {
			t.Error(err)
		}
	}
}

// A request that the client cancels before the server answers it ends with
// CANCELLED.
func TestRequestThatTheClientCancelsEndsWithCancelled(t *testing.T) {
	parallel(t)
	for _, e := range entryPoints {
		t.Run(string(e), func(t *testing.T) {
			s := startServer(t)
			end := holdRequest(t, s, e, 0)
			end()
			awaitRPCCount(t, s, "CANCELLED")
		})
	}
}

// A request whose deadline passes before the server answers it ends with
// DEADLINE_EXCEEDED.
func TestRequestPastItsDeadlineEndsWithDeadlineExceeded(t *testing.T) {
	parallel(t)
	for _, e := range entryPoints {
		t.Run(string(e), func(t *testing.T) {
			s := startServer(t)
			end := holdRequest(t, s, e, cancelDeadline)
			pause(t, cancelPastDeadline)
			end()
			awaitRPCCount(t, s, "DEADLINE_EXCEEDED")
		})
	}
}
