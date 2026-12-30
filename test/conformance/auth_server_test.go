package conformance

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

func writeSelfSignedPair(t *testing.T, dir string) (certPath, keyPath string, cert *x509.Certificate) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "osmia-conformance"},
		NotBefore:    (clock.Real{}).WallNow().Time().Add(-time.Hour),
		NotAfter:     (clock.Real{}).WallNow().Time().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	cert, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	certPath = filepath.Join(dir, "server.crt")
	keyPath = filepath.Join(dir, "server.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath, cert
}

func TestAuthServerStartupMatrix(t *testing.T) {
	parallel(t)
	certPath, keyPath, _ := writeSelfSignedPair(t, t.TempDir())
	cases := map[string][]string{
		"cert without key":              {"--in-memory", "--listen", listenAnyPort, "--tls-cert", certPath},
		"key without cert":              {"--in-memory", "--listen", listenAnyPort, "--tls-key", keyPath},
		"insecure with cert and key":    {"--in-memory", "--listen", listenAnyPort, "--insecure", "--tls-cert", certPath, "--tls-key", keyPath},
		"insecure with raft-ca":         {"--in-memory", "--listen", listenAnyPort, "--insecure", "--raft-ca", certPath},
		"non-loopback without tls":      {"--in-memory", "--listen", "0.0.0.0:0"},
		"invalid admin token":           {"--in-memory", "--listen", listenAnyPort, "--admin-token", "not-canonical"},
		"missing tls files":             {"--in-memory", "--listen", listenAnyPort, "--tls-cert", filepath.Join(t.TempDir(), "missing.crt"), "--tls-key", keyPath},
		"invalid admin token with auth": {"--in-memory", "--listen", listenAnyPort, "--auth", "--admin-token", "short"},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			configRefused(t, args, nil)
		})
	}
}

func TestAuthServerBootstrapAndMetricsAndTLS(t *testing.T) {
	parallel(t)
	dir := filepath.Join(t.TempDir(), "memdata")
	certPath, keyPath, cert := writeSelfSignedPair(t, t.TempDir())
	s := &osmiaServer{p: startOsmia(t, []string{"--in-memory", "--data-dir", dir, "--listen", listenAnyPort, "--auth", "--tls-cert", certPath, "--tls-key", keyPath}, nil)}
	s.addr = s.p.awaitStarted(t)
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("osmia exited with %d, want 0", code)
		}
	}()

	tokPath := filepath.Join(dir, "admin-token")
	info, err := os.Stat(tokPath)
	if err != nil {
		t.Fatalf("stat %s: %v", tokPath, err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("admin-token mode = %o, want 0600", info.Mode().Perm())
	}
	raw, err := os.ReadFile(tokPath)
	if err != nil {
		t.Fatal(err)
	}
	adminTok := string(raw)
	for _, l := range s.p.logLines() {
		if strings.Contains(l.text, adminTok) {
			t.Fatal("server log leaked admin token")
		}
	}

	roots := x509.NewCertPool()
	roots.AddCert(cert)
	var h2 http.Protocols
	h2.SetHTTP1(true)
	h2.SetHTTP2(true)
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, NextProtos: []string{"h2", "http/1.1"}},
		Protocols:       &h2,
	}
	defer tr.CloseIdleConnections()
	hc := &http.Client{Transport: tr}

	// /healthz and /readyz remain unauthenticated.
	for _, p := range []string{"/healthz", "/readyz"} {
		res, err := hc.Get("https://" + s.addr + p)
		if err != nil {
			t.Fatalf("GET %s: %v", p, err)
		}
		_ = res.Body.Close()
		if res.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", p, res.StatusCode)
		}
	}

	// /metrics requires Bearer auth (401 + WWW-Authenticate: Bearer).
	res, err := hc.Get("https://" + s.addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized || res.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("unauthenticated /metrics = (%d, %q), want 401 Bearer", res.StatusCode, res.Header.Get("WWW-Authenticate"))
	}

	// /metrics succeeds with bootstrapped admin token.
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+s.addr+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+adminTok)
	res, err = hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("authenticated /metrics = %d, want 200", res.StatusCode)
	}

	// Unauthenticated RPC fails with UNAUTHENTICATED.
	unauth := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(hc, "https://"+s.addr, connecthttp.WithGRPC())))
	if _, err := unauth.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("unauthenticated GetServerInfo = %v, want UNAUTHENTICATED", err)
	}

	// Authenticated RPC succeeds over TLS h2 gRPC.
	authClient := &http.Client{Transport: headerTransport{base: tr, header: http.Header{"Authorization": {"Bearer " + adminTok}}}}
	cl := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(authClient, "https://"+s.addr, connecthttp.WithGRPC())))
	if _, err := cl.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
		t.Fatalf("authenticated GetServerInfo over TLS h2: %v", err)
	}
}

func TestAuthServerNonLoopbackInsecureEnablesAuth(t *testing.T) {
	parallel(t)
	dir := filepath.Join(t.TempDir(), "insecuredata")
	s := &osmiaServer{p: startOsmia(t, []string{"--in-memory", "--data-dir", dir, "--listen", "0.0.0.0:0", "--insecure", "--auth=false"}, nil)}
	s.addr = s.p.awaitStarted(t)
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("osmia exited with %d, want 0", code)
		}
	}()
	_, port, err := net.SplitHostPort(s.addr)
	if err != nil {
		t.Fatal(err)
	}
	baseURL := "http://127.0.0.1:" + port
	res, err := http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized || res.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("non-loopback --insecure --auth=false /metrics = (%d, %q), want 401 Bearer", res.StatusCode, res.Header.Get("WWW-Authenticate"))
	}
}
