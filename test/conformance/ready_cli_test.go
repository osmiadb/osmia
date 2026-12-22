package conformance

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestReadyCLIAndSQLRemoteAuthAndTLS(t *testing.T) {
	parallel(t)

	// Stopped server -> exit 1 on stderr.
	r := runCLI(t, []string{"ready", "--addr", closedAddress}, nil, "")
	r.wantExit(t, 1)
	if r.stdout != "" || r.stderr == "" {
		t.Fatalf("ready stopped = (out=%q, err=%q), want empty stdout and stderr message", r.stdout, r.stderr)
	}

	// Starting (503) server -> exit 1 on stderr.
	var sawAuth, sawTag atomic.Bool
	probeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Authorization") != "" {
			sawAuth.Store(true)
		}
		if req.Header.Get("Tag") != "" || req.Header.Get("X-Osmia-Tag") != "" {
			sawTag.Store(true)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(probeSrv.Close)
	r = runCLI(t, []string{"ready", "--addr", probeSrv.Listener.Addr().String(), "--token", markerAuthorization, "--tag", "probe"}, []string{"OSMIA_TOKEN=" + markerAuthorization, "OSMIA_TAG=env"}, "")
	r.wantExit(t, 1)
	if r.stdout != "" || r.stderr == "" || strings.Contains(r.stderr, markerAuthorization) {
		t.Fatalf("ready 503 = (out=%q, err=%q)", r.stdout, r.stderr)
	}
	if sawAuth.Load() || sawTag.Load() {
		t.Fatalf("ready sent credential or tag header: auth=%t tag=%t", sawAuth.Load(), sawTag.Load())
	}

	// Invalid arguments -> exit 3.
	for name, tc := range map[string]struct {
		args []string
		env  []string
	}{
		"tenant flag":         {args: []string{"--tenant", "acme"}},
		"tenant env":          {env: []string{"OSMIA_TENANT=acme"}},
		"fence-token flag":    {args: []string{"--fence-token", markerFenceToken}},
		"fence-token env":     {env: []string{"OSMIA_FENCE_TOKEN=" + markerFenceToken}},
		"tls-ca and insecure": {args: []string{"--tls-ca", "ca.pem", "--insecure"}},
		"positional arg":      {args: []string{"extra"}},
		"unknown flag":        {args: []string{"--verbose"}},
	} {
		t.Run(name, func(t *testing.T) {
			r := runCLI(t, append([]string{"ready", "--addr", closedAddress}, tc.args...), tc.env, "")
			r.wantExit(t, 3)
			if r.stdout != "" || r.stderr == "" {
				t.Fatalf("ready invalid args = (out=%q, err=%q), want empty stdout and stderr message", r.stdout, r.stderr)
			}
		})
	}

	// Auth + TLS server: ready succeeds without credentials and sql authenticates with --token/--tls-ca.
	dir := filepath.Join(t.TempDir(), "tlsdata")
	certPath, keyPath, _ := writeSelfSignedPair(t, t.TempDir())
	s := &osmiaServer{p: startOsmia(t, []string{"--in-memory", "--data-dir", dir, "--listen", listenAnyPort, "--auth", "--tls-cert", certPath, "--tls-key", keyPath}, nil)}
	s.addr = s.p.awaitStarted(t)
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("osmia exited with %d, want 0", code)
		}
	}()

	r = runCLI(t, []string{"ready", "--addr", s.addr, "--tls-ca", certPath, "--format", "json", "--token", markerAuthorization, "--tag", "health"}, nil, "")
	r.wantExit(t, 0)
	if r.stdout != "" || r.stderr != "" {
		t.Fatalf("ready 200 TLS = (out=%q, err=%q), want 0 bytes on stdout and stderr", r.stdout, r.stderr)
	}

	raw, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	adminTok := string(raw)

	// Unauthenticated sql fails with exit 1.
	r = runCLI(t, []string{"sql", "--addr", s.addr, "--tls-ca", certPath, "-c", "SELECT 1"}, nil, "")
	r.wantExit(t, 1)

	// Wrong token never leaks into stderr.
	r = runCLI(t, []string{"sql", "--addr", s.addr, "--tls-ca", certPath, "--token", markerAuthorization, "-c", "SELECT 1"}, nil, "")
	r.wantExit(t, 1)
	if strings.Contains(r.stdout+r.stderr, markerAuthorization) {
		t.Fatalf("sql leaked --token in output: out=%q err=%q", r.stdout, r.stderr)
	}

	// Authenticated sql succeeds over TLS h2 with --token and OSMIA_TOKEN.
	r = runCLI(t, []string{"sql", "--addr", s.addr, "--tls-ca", certPath, "--token", adminTok, "--format", "json", "-c", "SELECT 1 AS ok"}, nil, "")
	r.wantExit(t, 0)
	if recs := r.jsonRecords(t); len(recs) != 1 || recs[0]["ok"] != float64(1) {
		t.Fatalf("sql TLS --token records = %v, want [{ok:1}]", recs)
	}
	r = runCLI(t, []string{"sql", "--addr", s.addr, "--tls-ca", certPath, "--format", "json", "-c", "SELECT 2 AS ok"}, []string{"OSMIA_TOKEN=" + adminTok}, "")
	r.wantExit(t, 0)
	if recs := r.jsonRecords(t); len(recs) != 1 || recs[0]["ok"] != float64(2) {
		t.Fatalf("sql TLS OSMIA_TOKEN records = %v, want [{ok:2}]", recs)
	}
}
