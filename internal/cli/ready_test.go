package cli

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
)

func testCertPair(t *testing.T) (caPEM []byte, serverCert tls.Certificate) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := (clock.Real{}).WallNow().Time()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "osmia-cli-test"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	pair, err := tls.X509KeyPair(caPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return caPEM, pair
}

func TestIsLoopbackHostAndTLSMatrix(t *testing.T) {
	for _, tc := range []struct {
		host string
		want bool
	}{
		{"localhost", true},
		{"LOCALHOST", true},
		{"LocalHost", true},
		{"127.0.0.1", true},
		{"127.255.255.254", true},
		{"::1", true},
		{"localho\u017ft", false},
		{"::ffff:127.0.0.1", false},
		{"10.0.0.11", false},
		{"db.example.com", false},
		{"localhost.", false},
	} {
		if got := isLoopbackHost(tc.host); got != tc.want {
			t.Errorf("isLoopbackHost(%q) = %t, want %t", tc.host, got, tc.want)
		}
	}

	caPEM, _ := testCertPair(t)
	readCA := func(path string) ([]byte, error) {
		if path == "ca.pem" {
			return caPEM, nil
		}
		if path == "bad.pem" {
			return []byte("not pem"), nil
		}
		return nil, errors.New("missing")
	}
	wantSuites := []uint16{
		tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
		tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
		tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
		tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
		tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
		tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
	}
	for _, tc := range []struct {
		name     string
		opts     remoteOptions
		wantURL  string
		wantTLS  bool
		wantRoot bool
	}{
		{"loopback default", remoteOptions{addr: "127.0.0.1:7600"}, "http", false, false},
		{"LOCALHOST default", remoteOptions{addr: "LOCALHOST:7600"}, "http", false, false},
		{"ipv6 loopback default", remoteOptions{addr: "[::1]:7600"}, "http", false, false},
		{"loopback with ca", remoteOptions{addr: "127.0.0.1:7600", tlsCA: opt.Some("ca.pem")}, "https", true, true},
		{"non-loopback default", remoteOptions{addr: "10.0.0.11:7600"}, "https", true, false},
		{"non-loopback with ca", remoteOptions{addr: "db.example.com:7600", tlsCA: opt.Some("ca.pem")}, "https", true, true},
		{"non-loopback insecure", remoteOptions{addr: "10.0.0.11:7600", insecure: true}, "http", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme, cfg, err := resolveTransport(tc.opts, readCA, []string{"h2"})
			if err != nil {
				t.Fatalf("resolveTransport: %v", err)
			}
			if scheme != tc.wantURL || (cfg != nil) != tc.wantTLS {
				t.Fatalf("resolveTransport = (%q, tls=%t), want (%q, tls=%t)", scheme, cfg != nil, tc.wantURL, tc.wantTLS)
			}
			if cfg != nil {
				if cfg.MinVersion != tls.VersionTLS12 || !slices.Equal(cfg.CipherSuites, wantSuites) {
					t.Fatalf("unexpected TLS config: min=%#x suites=%#x", cfg.MinVersion, cfg.CipherSuites)
				}
				if (cfg.RootCAs != nil) != tc.wantRoot {
					t.Fatalf("RootCAs set = %t, want %t", cfg.RootCAs != nil, tc.wantRoot)
				}
			}
		})
	}
	if _, _, err := resolveTransport(remoteOptions{addr: "127.0.0.1:7600", tlsCA: opt.Some("bad.pem")}, readCA, []string{"h2"}); err == nil {
		t.Fatal("expected invalid CA error")
	}
	if _, _, err := resolveTransport(remoteOptions{addr: "127.0.0.1:7600", tlsCA: opt.Some("missing.pem")}, readCA, []string{"h2"}); err == nil {
		t.Fatal("expected missing CA error")
	}
	if _, _, err := resolveTransport(remoteOptions{addr: "127.0.0.1:7600", tlsCA: opt.Some("")}, readCA, []string{"h2"}); err == nil {
		t.Fatal("expected empty CA path error instead of plaintext fallback")
	}
}

func TestReadyCLIProbesWithoutCredentials(t *testing.T) {
	var (
		status    atomic.Int32
		gotAuth   atomic.Bool
		gotTag    atomic.Bool
		hitTarget atomic.Bool
	)
	status.Store(http.StatusOK)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hitTarget.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(target.Close)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" || r.Method != http.MethodGet {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Header.Get("Authorization") != "" {
			gotAuth.Store(true)
		}
		if r.Header.Get("X-Osmia-Tag") != "" || r.Header.Get("Tag") != "" {
			gotTag.Store(true)
		}
		code := int(status.Load())
		if code == http.StatusFound {
			w.Header().Set("Location", target.URL+"/readyz")
		}
		w.WriteHeader(code)
	}))
	t.Cleanup(srv.Close)
	addr := srv.Listener.Addr().String()

	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"ready", "--addr", addr, "--format", "json", "--token", "osmia_tok_secret", "--tag", "health"}, IO{
		Stdout: &stdout,
		Stderr: &stderr,
		LookupEnv: func(k string) (string, bool) {
			if k == "OSMIA_TOKEN" || k == "OSMIA_TAG" {
				return "env-val", true
			}
			return "", false
		},
	})
	if code != clidefs.ExitCode0 || stdout.Len() != 0 || stderr.Len() != 0 {
		t.Fatalf("ready 200 = (code=%d, out=%q, err=%q), want (0, \"\", \"\")", code.Code(), stdout.String(), stderr.String())
	}
	if gotAuth.Load() || gotTag.Load() {
		t.Fatalf("ready leaked credentials or tag: auth=%t tag=%t", gotAuth.Load(), gotTag.Load())
	}

	for _, st := range []int{http.StatusServiceUnavailable, http.StatusFound} {
		status.Store(int32(st))
		stdout.Reset()
		stderr.Reset()
		code = Run(t.Context(), []string{"ready", "--addr", addr}, IO{Stdout: &stdout, Stderr: &stderr, LookupEnv: noEnv})
		if code != clidefs.ExitCode1 || stdout.Len() != 0 || stderr.Len() == 0 {
			t.Fatalf("ready %d = (code=%d, out=%q, err=%q), want (1, \"\", non-empty)", st, code.Code(), stdout.String(), stderr.String())
		}
	}
	if hitTarget.Load() {
		t.Fatal("ready followed a 302 redirect")
	}

	// TLS with matching CA succeeds; wrong CA fails with exit 1.
	caPEM, serverCert := testCertPair(t)
	otherCA, _ := testCertPair(t)
	tlsSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	tlsSrv.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{serverCert}, NextProtos: []string{"h2", "http/1.1"}}
	tlsSrv.StartTLS()
	t.Cleanup(tlsSrv.Close)
	readCA := func(name string) ([]byte, error) {
		if name == "ca.pem" {
			return caPEM, nil
		}
		return otherCA, nil
	}
	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"ready", "--addr", tlsSrv.Listener.Addr().String(), "--tls-ca", "ca.pem"}, IO{
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: noEnv,
		ReadFile:  readCA,
	})
	if code != clidefs.ExitCode0 || stdout.Len() != 0 || stderr.Len() != 0 {
		t.Fatalf("ready TLS valid CA = (code=%d, out=%q, err=%q), want 0 empty", code.Code(), stdout.String(), stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"ready", "--addr", tlsSrv.Listener.Addr().String(), "--tls-ca", "other.pem"}, IO{
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: noEnv,
		ReadFile:  readCA,
	})
	if code != clidefs.ExitCode1 || stdout.Len() != 0 || stderr.Len() == 0 {
		t.Fatalf("ready TLS wrong CA = (code=%d, out=%q, err=%q), want 1 on stderr", code.Code(), stdout.String(), stderr.String())
	}
}

func TestReadyCLIRefusesInvalidArguments(t *testing.T) {
	for _, tc := range []struct {
		args []string
		env  map[string]string
	}{
		{args: []string{"--tenant", "acme"}},
		{args: []string{"--tenant", ""}},
		{env: map[string]string{"OSMIA_TENANT": "acme"}},
		{env: map[string]string{"OSMIA_TENANT": ""}},
		{args: []string{"--fence-token", testFenceToken}},
		{args: []string{"--fence-token", ""}},
		{env: map[string]string{"OSMIA_FENCE_TOKEN": testFenceToken}},
		{env: map[string]string{"OSMIA_FENCE_TOKEN": ""}},
		{args: []string{"--tls-ca", "ca.pem", "--insecure"}},
		{args: []string{"--tls-ca", "ca.pem"}, env: map[string]string{"OSMIA_INSECURE": "true"}},
		{args: []string{"--tls-ca", ""}},
		{env: map[string]string{"OSMIA_TLS_CA": ""}},
		{args: []string{"--token", "bad\ntoken"}},
		{args: []string{"--unknown"}},
		{args: []string{"extra"}},
		{args: []string{"--addr", ":7600"}},
		{args: []string{"--addr", "db.example.com/x:7600"}},
		{args: []string{"--addr", "user@host:7600"}},
		{args: []string{"--addr", "host#frag:7600"}},
		{args: []string{"--addr", "host?q:7600"}},
		{args: []string{"--addr", "host name:7600"}},
		{args: []string{"--addr", "host\n:7600"}},
		{args: []string{"--addr", "host%2f:7600"}},
		{args: []string{"--addr", "host\\x:7600"}},
		{args: []string{"--addr", "host\x01x:7600"}},
	} {
		var stdout, stderr bytes.Buffer
		args := append([]string{"ready"}, tc.args...)
		code := Run(t.Context(), args, IO{
			Stdout: &stdout,
			Stderr: &stderr,
			LookupEnv: func(k string) (string, bool) {
				v, ok := tc.env[k]
				return v, ok
			},
		})
		if code != clidefs.ExitCode3 || stdout.Len() != 0 || stderr.Len() == 0 {
			t.Errorf("ready %v env %v = (code=%d, out=%q, err=%q), want (3, \"\", non-empty)", tc.args, tc.env, code.Code(), stdout.String(), stderr.String())
		}
		if strings.Contains(stderr.String(), "bad\ntoken") {
			t.Errorf("ready leaked token bytes in stderr: %q", stderr.String())
		}
	}
}

func TestReadyCLIIgnoresInvalidTagFlagAndEnv(t *testing.T) {
	const secret = "Team/Checkout"
	for _, tc := range []struct {
		name string
		args []string
		env  map[string]string
	}{
		{"invalid flag", []string{"--tag", "Bad"}, nil},
		{"invalid env", nil, map[string]string{"OSMIA_TAG": secret}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			var probed atomic.Bool
			args := append([]string{"--addr", "127.0.0.1:1"}, tc.args...)
			code := runReadyWithTransport(t.Context(), args, IO{
				Stdout: &stdout,
				Stderr: &stderr,
				LookupEnv: func(k string) (string, bool) {
					v, ok := tc.env[k]
					return v, ok
				},
			}, roundTripperFunc(func(*http.Request) (*http.Response, error) {
				probed.Store(true)
				return nil, errors.New("probe reached")
			}))
			if !probed.Load() || code != clidefs.ExitCode1 || stdout.Len() != 0 || strings.Contains(stderr.String(), secret) {
				t.Fatalf("ready %v env %v = (probed=%t code=%d out=%q err=%q), want probed=true exit 1 without secret", tc.args, tc.env, probed.Load(), code.Code(), stdout.String(), stderr.String())
			}
		})
	}
}

func TestDatabaseClientSendsBearerTokenOverTLSAndH2C(t *testing.T) {
	caPEM, serverCert := testCertPair(t)
	tok, _, err := fencetoken.GenerateStaticToken(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var gotAuth atomic.Value
	rpc := connect.NewServer()
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, &recordingDB{})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, rpc)
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("Authorization"))
		mux.ServeHTTP(w, r)
	})
	srv := httptest.NewUnstartedServer(wrapped)
	var protocols http.Protocols
	protocols.SetHTTP2(true)
	srv.Config.Protocols = &protocols
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{serverCert}, NextProtos: []string{"h2"}}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"sql", "--addr", srv.Listener.Addr().String(), "--tls-ca", "ca.pem", "--token", tok, "-c", "SELECT 1"}, IO{
		Stdin:     strings.NewReader(""),
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: noEnv,
		ReadFile:  func(string) ([]byte, error) { return caPEM, nil },
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("sql TLS exited %d: %s", code.Code(), stderr.String())
	}
	if got, _ := gotAuth.Load().(string); got != "Bearer "+tok {
		t.Fatalf("server received Authorization = %q, want Bearer token", got)
	}
}

func TestDatabaseClientRefusesRedirects(t *testing.T) {
	caPEM, serverCert := testCertPair(t)
	tok, _, err := fencetoken.GenerateStaticToken(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var targetHits atomic.Int32
	target := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	var targetProtocols http.Protocols
	targetProtocols.SetHTTP2(true)
	target.Config.Protocols = &targetProtocols
	target.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{serverCert}, NextProtos: []string{"h2"}}
	target.StartTLS()
	t.Cleanup(target.Close)

	var status atomic.Int32
	redirectSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", target.URL+r.URL.Path)
		w.WriteHeader(int(status.Load()))
	}))
	var redirProtocols http.Protocols
	redirProtocols.SetHTTP2(true)
	redirectSrv.Config.Protocols = &redirProtocols
	redirectSrv.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{serverCert}, NextProtos: []string{"h2"}}
	redirectSrv.StartTLS()
	t.Cleanup(redirectSrv.Close)

	for _, code := range []int{http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		status.Store(int32(code))
		for _, sqlText := range []string{"SELECT 1", "INSERT INTO t (id) VALUES (1)"} {
			var stdout, stderr bytes.Buffer
			exit := Run(t.Context(), []string{"sql", "--addr", redirectSrv.Listener.Addr().String(), "--tls-ca", "ca.pem", "--token", tok, "-c", sqlText}, IO{
				Stdin:     strings.NewReader(""),
				Stdout:    &stdout,
				Stderr:    &stderr,
				LookupEnv: noEnv,
				ReadFile:  func(string) ([]byte, error) { return caPEM, nil },
			})
			if exit != clidefs.ExitCode1 || stderr.Len() == 0 {
				t.Errorf("sql %q on HTTP %d = (code=%d, err=%q), want exit 1 with stderr", sqlText, code, exit.Code(), stderr.String())
			}
			if strings.Contains(stderr.String(), tok) {
				t.Errorf("sql %q on HTTP %d leaked bearer token in stderr", sqlText, code)
			}
		}
	}
	if hits := targetHits.Load(); hits != 0 {
		t.Fatalf("redirect target received %d requests, want 0", hits)
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type stalledBody struct {
	ctx context.Context
}

func (b stalledBody) Read(_ []byte) (int, error) {
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (stalledBody) Close() error { return nil }

func TestReadyCLIStalledBodyAndTimeout(t *testing.T) {
	t.Run("stalled_200_times_out_at_5s", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.Real{}
			start := clk.MonoNow()
			var stdout, stderr bytes.Buffer
			code := runReadyWithTransport(t.Context(), []string{"--addr", "127.0.0.1:7600"}, IO{
				Stdout:    &stdout,
				Stderr:    &stderr,
				LookupEnv: noEnv,
			}, roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       stalledBody{ctx: req.Context()},
					Header:     make(http.Header),
					Request:    req,
				}, nil
			}))
			elapsed := clk.MonoNow().Sub(start)
			if code != clidefs.ExitCode1 || stdout.Len() != 0 || stderr.Len() == 0 {
				t.Fatalf("stalled 200 body = (code=%d, out=%q, err=%q), want (1, \"\", non-empty)", code.Code(), stdout.String(), stderr.String())
			}
			if elapsed != 5*time.Second {
				t.Fatalf("stalled 200 body elapsed = %v, want 5s", elapsed)
			}
		})
	})

	t.Run("truncated_200_body", func(t *testing.T) {
		truncated := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hj, ok := w.(http.Hijacker)
			if !ok {
				http.Error(w, "no hijack", http.StatusInternalServerError)
				return
			}
			conn, buf, err := hj.Hijack()
			if err != nil {
				return
			}
			_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 64\r\n\r\nhi")
			_ = buf.Flush()
			_ = conn.Close()
		}))
		t.Cleanup(truncated.Close)

		var stdout, stderr bytes.Buffer
		code := Run(t.Context(), []string{"ready", "--addr", truncated.Listener.Addr().String()}, IO{
			Stdout:    &stdout,
			Stderr:    &stderr,
			LookupEnv: noEnv,
		})
		if code != clidefs.ExitCode1 || stdout.Len() != 0 || stderr.Len() == 0 {
			t.Fatalf("truncated 200 body = (code=%d, out=%q, err=%q), want (1, \"\", non-empty)", code.Code(), stdout.String(), stderr.String())
		}
	})
}

func TestSQLRejectsEmptyTLSCAPathAndBadAddr(t *testing.T) {
	for _, tc := range []struct {
		args []string
		env  map[string]string
	}{
		{args: []string{"--addr", "127.0.0.1:7600", "--tls-ca", ""}},
		{args: []string{"--addr", "127.0.0.1:7600"}, env: map[string]string{"OSMIA_TLS_CA": ""}},
		{args: []string{"--addr", "db.example.com/x:7600"}},
		{args: []string{"--addr", "user@host:7600"}},
		{args: []string{"--addr", "host#frag:7600"}},
	} {
		var stdout, stderr bytes.Buffer
		args := append([]string{"sql", "-c", "SELECT 1"}, tc.args...)
		code := Run(t.Context(), args, IO{
			Stdin:  strings.NewReader(""),
			Stdout: &stdout,
			Stderr: &stderr,
			LookupEnv: func(k string) (string, bool) {
				v, ok := tc.env[k]
				return v, ok
			},
		})
		if code != clidefs.ExitCode3 || stdout.Len() != 0 || stderr.Len() == 0 {
			t.Errorf("sql %v env %v = (code=%d, out=%q, err=%q), want (3, \"\", non-empty)", tc.args, tc.env, code.Code(), stdout.String(), stderr.String())
		}
	}
}

func TestBaseURLHandlesIPv6Zone(t *testing.T) {
	const addr = "[fe80::1%lo]:7600"
	if err := checkAddr(addr); err != nil {
		t.Fatalf("checkAddr(%q) = %v, want nil", addr, err)
	}
	for _, tc := range []struct {
		scheme string
		path   string
		want   string
	}{
		{"http", "/readyz", "http://[fe80::1%25lo]:7600/readyz"},
		{"https", "", "https://[fe80::1%25lo]:7600"},
	} {
		got := baseURL(tc.scheme, addr, tc.path)
		if got != tc.want {
			t.Fatalf("baseURL(%q, %q, %q) = %q, want %q", tc.scheme, addr, tc.path, got, tc.want)
		}
		parsed, err := url.Parse(got)
		if err != nil || parsed.String() != tc.want {
			t.Fatalf("url.Parse(%q) = (%v, %v), want %q", got, parsed, err, tc.want)
		}
	}

	stop := errors.New("stop transport")
	var readyURL string
	var stdout, stderr bytes.Buffer
	code := runReadyWithTransport(t.Context(), []string{"--addr", addr, "--insecure"}, IO{
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: noEnv,
	}, roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		readyURL = req.URL.String()
		return nil, stop
	}))
	if code != clidefs.ExitCode1 || readyURL != "http://[fe80::1%25lo]:7600/readyz" {
		t.Fatalf("ready IPv6 zone = (code=%d, url=%q, err=%q), want (1, http://[fe80::1%%25lo]:7600/readyz)", code.Code(), readyURL, stderr.String())
	}

	var sqlURL string
	db, closeIdle, err := newDatabaseClientWithTransport(remoteOptions{addr: addr, insecure: true}, nil, roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		sqlURL = req.URL.String()
		return nil, stop
	}))
	if err != nil {
		t.Fatalf("newDatabaseClientWithTransport: %v", err)
	}
	defer closeIdle()
	_, _ = db.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT 1"})
	if !strings.HasPrefix(sqlURL, "http://[fe80::1%25lo]:7600/") {
		t.Fatalf("sql client URL = %q, want prefix http://[fe80::1%%25lo]:7600/", sqlURL)
	}
}
