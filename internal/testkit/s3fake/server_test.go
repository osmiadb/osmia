package s3fake_test

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/s3fake"
)

func TestRoutingModesAndConditionalCreate(t *testing.T) {
	srv := s3fake.New(s3fake.Options{Bucket: "bk"})
	t.Cleanup(srv.Close)

	client := &http.Client{Transport: srv.Transport()}

	doPut := func(url, body, ifNoneMatch string) int {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, url, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if ifNoneMatch != "" {
			req.Header.Set("If-None-Match", ifNoneMatch)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}

	// Path-style create succeeds, second conditional create returns 412.
	if got := doPut(srv.URL()+"/bk/marker", "one", "*"); got != http.StatusOK {
		t.Fatalf("first PUT = %d, want 200", got)
	}
	if got := doPut(srv.URL()+"/bk/marker", "two", "*"); got != http.StatusPreconditionFailed {
		t.Fatalf("412 mode PUT = %d, want 412", got)
	}

	// Virtual-hosted addressing routes to the same object store.
	srv.SetConditionalMode(s3fake.Conditional409)
	if got := doPut("http://bk.example.test/marker", "two", "*"); got != http.StatusConflict {
		t.Fatalf("409 mode virtual-hosted PUT = %d, want 409", got)
	}

	srv.SetConditionalMode(s3fake.Conditional501)
	if got := doPut("http://bk.example.test/other", "x", "*"); got != http.StatusNotImplemented {
		t.Fatalf("501 mode PUT = %d, want 501", got)
	}

	srv.SetConditionalMode(s3fake.ConditionalIgnore)
	if got := doPut("http://bk.example.test/marker", "overwritten", "*"); got != http.StatusOK {
		t.Fatalf("ignore mode PUT = %d, want 200", got)
	}
	got, ok := srv.RawObject("marker")
	if !ok || !bytes.Equal(got, []byte("overwritten")) {
		t.Fatalf("object = %q (ok=%t), want overwritten", got, ok)
	}

	reqs := srv.Requests()
	if reqs[0].Routing != s3fake.RoutingPathStyle || reqs[2].Routing != s3fake.RoutingVirtualHosted {
		t.Fatalf("recorded routings = %v, %v; want path, virtual-hosted", reqs[0].Routing, reqs[2].Routing)
	}

	// Wrong bucket returns 404.
	if got := doPut(srv.URL()+"/wrong/marker", "x", ""); got != http.StatusNotFound {
		t.Fatalf("wrong bucket PUT = %d, want 404", got)
	}
}

func TestDynamicFaultInjectionCloseConnAndStatus(t *testing.T) {
	srv := s3fake.New(s3fake.Options{Bucket: "bk"})
	t.Cleanup(srv.Close)

	client := &http.Client{Transport: srv.Transport()}
	srv.SetFault(func(*http.Request) s3fake.FaultAction {
		return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "busy"}
	})
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL()+"/bk/marker", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status fault = %d, want 503", resp.StatusCode)
	}

	srv.SetFault(func(*http.Request) s3fake.FaultAction {
		return s3fake.FaultAction{CloseConn: true}
	})
	req2, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL()+"/bk/marker", nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp2, err := client.Do(req2); err == nil {
		_ = resp2.Body.Close()
		t.Fatal("CloseConn fault unexpectedly succeeded")
	}
	if err := srv.CloseErr(); err != nil {
		t.Fatalf("CloseErr = %v", err)
	}
}
