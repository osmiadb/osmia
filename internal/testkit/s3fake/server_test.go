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

func TestTearBodyBytesDeletedKeysAndRecordedStatus(t *testing.T) {
	srv := s3fake.New(s3fake.Options{Bucket: "bk", ConditionalMode: s3fake.Conditional412})
	t.Cleanup(srv.Close)
	client := &http.Client{Transport: srv.Transport()}

	// Torn PUT closes mid-body without storing the object.
	srv.SetFault(func(r *http.Request) s3fake.FaultAction {
		if r.Method == http.MethodPut {
			return s3fake.FaultAction{CloseConn: true, TearBodyBytes: 8}
		}
		return s3fake.FaultAction{}
	})
	tornReq, err := http.NewRequestWithContext(t.Context(), http.MethodPut, srv.URL()+"/bk/obj", strings.NewReader(strings.Repeat("x", 1024)))
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := client.Do(tornReq); err == nil {
		_ = resp.Body.Close()
		t.Fatal("torn PUT unexpectedly succeeded")
	}
	if _, ok := srv.RawObject("obj"); ok {
		t.Fatal("torn PUT stored partial object")
	}
	srv.SetFault(nil)
	srv.ClearRequests()

	putReq, err := http.NewRequestWithContext(t.Context(), http.MethodPut, srv.URL()+"/bk/obj", strings.NewReader("complete"))
	if err != nil {
		t.Fatal(err)
	}
	putReq.Header.Set("If-None-Match", "*")
	resp, err := client.Do(putReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("retry PUT = %d, want 200", resp.StatusCode)
	}

	dupReq, err := http.NewRequestWithContext(t.Context(), http.MethodPut, srv.URL()+"/bk/obj", strings.NewReader("dup"))
	if err != nil {
		t.Fatal(err)
	}
	dupReq.Header.Set("If-None-Match", "*")
	respDup, err := client.Do(dupReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = respDup.Body.Close()
	if respDup.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("duplicate PUT = %d, want 412", respDup.StatusCode)
	}

	delMiss, err := http.NewRequestWithContext(t.Context(), http.MethodDelete, srv.URL()+"/bk/missing", nil)
	if err != nil {
		t.Fatal(err)
	}
	respMiss, err := client.Do(delMiss)
	if err != nil {
		t.Fatal(err)
	}
	_ = respMiss.Body.Close()

	delHit, err := http.NewRequestWithContext(t.Context(), http.MethodDelete, srv.URL()+"/bk/obj", nil)
	if err != nil {
		t.Fatal(err)
	}
	respHit, err := client.Do(delHit)
	if err != nil {
		t.Fatal(err)
	}
	_ = respHit.Body.Close()

	if got := srv.DeletedKeys(); len(got) != 1 || got[0] != "obj" {
		t.Fatalf("DeletedKeys = %v, want [obj]", got)
	}
	reqs := srv.Requests()
	if len(reqs) != 4 || reqs[0].Status != http.StatusOK || reqs[1].Status != http.StatusPreconditionFailed || reqs[2].Status != http.StatusNoContent || reqs[3].Status != http.StatusNoContent {
		t.Fatalf("recorded statuses = %+v, want [200 412 204 204]", reqs)
	}
	if err := srv.CloseErr(); err != nil {
		t.Fatalf("CloseErr = %v", err)
	}
}

func TestLargeGetRecordedStatusVisibleImmediately(t *testing.T) {
	srv := s3fake.New(s3fake.Options{Bucket: "bk"})
	t.Cleanup(srv.Close)
	client := &http.Client{Transport: srv.Transport()}

	payload := bytes.Repeat([]byte("0123456789abcdef"), 256<<10)
	putReq, err := http.NewRequestWithContext(t.Context(), http.MethodPut, srv.URL()+"/bk/large", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	putResp, err := client.Do(putReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT = %d, want 200", putResp.StatusCode)
	}

	for i := range 32 {
		srv.ClearRequests()
		getReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL()+"/bk/large", nil)
		if err != nil {
			t.Fatal(err)
		}
		getResp, err := client.Do(getReq)
		if err != nil {
			t.Fatal(err)
		}
		got, rerr := io.ReadAll(getResp.Body)
		_ = getResp.Body.Close()
		if rerr != nil {
			t.Fatalf("iter %d ReadAll: %v", i, rerr)
		}
		if len(got) != len(payload) {
			t.Fatalf("iter %d len = %d, want %d", i, len(got), len(payload))
		}
		reqs := srv.Requests()
		if len(reqs) != 1 || reqs[0].Status != http.StatusOK {
			t.Fatalf("iter %d Requests = %+v, want single request with status 200", i, reqs)
		}
	}
}
