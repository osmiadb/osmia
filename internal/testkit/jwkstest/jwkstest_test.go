package jwkstest

import (
	"bufio"
	"bytes"
	"context"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestServerHTTPAndTLSAndFaults(t *testing.T) {
	t.Parallel()
	jwks1, err := EncodeJWKS(RSA2048().WithKID("k1").PublicJWK())
	if err != nil {
		t.Fatalf("EncodeJWKS 1: %v", err)
	}
	jwks2, err := EncodeJWKS(P256().WithKID("k2").PublicJWK())
	if err != nil {
		t.Fatalf("EncodeJWKS 2: %v", err)
	}

	srv, err := NewServer(jwks1)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Errorf("srv.Close: %v", err)
		}
	})

	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	t.Cleanup(client.CloseIdleConnections)
	get := func(ctx context.Context, url string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		return client.Do(req)
	}

	// OK + atomic key rotation.
	resp, err := get(t.Context(), srv.URL())
	if err != nil {
		t.Fatalf("GET OK: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	if cerr := resp.Body.Close(); cerr != nil {
		t.Fatalf("close body: %v", cerr)
	}
	if err != nil || resp.StatusCode != http.StatusOK || string(body) != string(jwks1) {
		t.Fatalf("OK mismatch: status=%d err=%v body=%q", resp.StatusCode, err, body)
	}
	srv.SetJWKS(jwks2)
	resp, err = get(t.Context(), srv.URL())
	if err != nil {
		t.Fatalf("GET rotated: %v", err)
	}
	body, err = io.ReadAll(resp.Body)
	if cerr := resp.Body.Close(); cerr != nil {
		t.Fatalf("close body: %v", cerr)
	}
	if err != nil || string(body) != string(jwks2) {
		t.Fatalf("rotated mismatch: err=%v body=%q", err, body)
	}

	// Status(500).
	srv.SetFault(Status(http.StatusInternalServerError))
	resp, err = get(t.Context(), srv.URL())
	if err != nil {
		t.Fatalf("GET 500: %v", err)
	}
	if cerr := resp.Body.Close(); cerr != nil {
		t.Fatalf("close body: %v", cerr)
	}
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", resp.StatusCode)
	}

	// Redirect.
	srv.SetFault(Redirect("https://other.example/jwks"))
	resp, err = get(t.Context(), srv.URL())
	if err != nil {
		t.Fatalf("GET redirect: %v", err)
	}
	if cerr := resp.Body.Close(); cerr != nil {
		t.Fatalf("close body: %v", cerr)
	}
	if resp.StatusCode != http.StatusFound || resp.Header.Get("Location") != "https://other.example/jwks" {
		t.Fatalf("redirect mismatch: status=%d loc=%q", resp.StatusCode, resp.Header.Get("Location"))
	}

	// DisconnectMidBody.
	srv.SetFault(DisconnectMidBody())
	resp, err = get(t.Context(), srv.URL())
	if err != nil {
		t.Fatalf("GET disconnect: %v", err)
	}
	_, readErr := io.ReadAll(resp.Body)
	if cerr := resp.Body.Close(); cerr != nil {
		t.Fatalf("close body: %v", cerr)
	}
	if readErr == nil {
		t.Fatal("DisconnectMidBody returned complete body, want read error")
	}

	// OversizeBody.
	const oversize = (1 << 20) + 1
	srv.SetFault(OversizeBody(oversize))
	resp, err = get(t.Context(), srv.URL())
	if err != nil {
		t.Fatalf("GET oversize: %v", err)
	}
	body, err = io.ReadAll(resp.Body)
	if cerr := resp.Body.Close(); cerr != nil {
		t.Fatalf("close body: %v", cerr)
	}
	if err != nil || len(body) != oversize {
		t.Fatalf("oversize len = %d err=%v, want %d", len(body), err, oversize)
	}

	// RawBody.
	srv.SetFault(RawBody([]byte("not-json")))
	resp, err = get(t.Context(), srv.URL())
	if err != nil {
		t.Fatalf("GET raw: %v", err)
	}
	body, err = io.ReadAll(resp.Body)
	if cerr := resp.Body.Close(); cerr != nil {
		t.Fatalf("close body: %v", cerr)
	}
	if err != nil || string(body) != "not-json" {
		t.Fatalf("raw body = %q err=%v", body, err)
	}

	if srv.Requests() < 6 || srv.WitnessedFaults() < 5 {
		t.Fatalf("counters too low: requests=%d witnessed=%d", srv.Requests(), srv.WitnessedFaults())
	}

	// TLS server with ephemeral CA.
	tlsSrv, err := NewTLSServer(jwks1)
	if err != nil {
		t.Fatalf("NewTLSServer: %v", err)
	}
	if tlsSrv.CAPool() == nil || len(tlsSrv.CACertPEM()) == 0 {
		t.Fatal("TLS server missing ephemeral CA")
	}
	tlsClient := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS12,
				RootCAs:    tlsSrv.CAPool(),
			},
		},
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, tlsSrv.URL(), nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	resp, err = tlsClient.Do(req)
	if err != nil {
		t.Fatalf("TLS GET: %v", err)
	}
	body, err = io.ReadAll(resp.Body)
	if cerr := resp.Body.Close(); cerr != nil {
		t.Fatalf("close TLS body: %v", cerr)
	}
	tlsClient.CloseIdleConnections()
	if err != nil || string(body) != string(jwks1) {
		t.Fatalf("TLS body mismatch: err=%v body=%q", err, body)
	}
	// DisconnectMidBody works over TLS (HTTP/2 disabled).
	tlsSrv.SetFault(DisconnectMidBody())
	reqDC, err := http.NewRequestWithContext(t.Context(), http.MethodGet, tlsSrv.URL(), nil)
	if err != nil {
		t.Fatalf("NewRequest TLS disconnect: %v", err)
	}
	respDC, err := tlsClient.Do(reqDC)
	if err != nil {
		t.Fatalf("TLS GET disconnect: %v", err)
	}
	_, dcReadErr := io.ReadAll(respDC.Body)
	if cerr := respDC.Body.Close(); cerr != nil {
		t.Fatalf("close TLS disconnect body: %v", cerr)
	}
	if dcReadErr == nil {
		t.Fatal("TLS DisconnectMidBody returned complete body, want read error")
	}
	if err := tlsSrv.Close(); err != nil {
		t.Fatalf("tlsSrv.Close: %v", err)
	}
	// Untrusted default pool rejects the ephemeral CA.
	if _, err := x509.SystemCertPool(); err == nil {
		badClient := &http.Client{}
		t.Cleanup(badClient.CloseIdleConnections)
		tlsSrv2, err := NewTLSServer(jwks1)
		if err != nil {
			t.Fatalf("NewTLSServer 2: %v", err)
		}
		req2, err := http.NewRequestWithContext(t.Context(), http.MethodGet, tlsSrv2.URL(), nil)
		if err != nil {
			t.Fatalf("NewRequest 2: %v", err)
		}
		if resp2, err := badClient.Do(req2); err == nil {
			_ = resp2.Body.Close()
			t.Fatal("default cert pool trusted ephemeral CA")
		}
		if err := tlsSrv2.Close(); err != nil {
			t.Fatalf("tlsSrv2.Close: %v", err)
		}
	}
	// Second Close call is idempotent.
	if err := tlsSrv.Close(); err != nil {
		t.Fatalf("second tlsSrv.Close: %v", err)
	}
}

func TestOversizeBodyEarlyClientClose(t *testing.T) {
	t.Parallel()
	jwks, err := EncodeJWKS(RSA2048().WithKID("k1").PublicJWK())
	if err != nil {
		t.Fatalf("EncodeJWKS: %v", err)
	}
	srv, err := NewServer(jwks)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	srv.SetFault(OversizeBody(32 << 20))

	client := &http.Client{}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL(), nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET oversize: %v", err)
	}
	const readLimit = (1 << 20) + 1
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, readLimit))
	closeBodyErr := resp.Body.Close()
	client.CloseIdleConnections()
	if readErr != nil || len(body) != readLimit {
		t.Fatalf("ReadAll(LimitReader): len=%d err=%v, want %d", len(body), readErr, readLimit)
	}
	if closeBodyErr != nil {
		t.Fatalf("resp.Body.Close: %v", closeBodyErr)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("srv.Close after early client close returned error: %v", err)
	}
}

type errCloseConn struct {
	net.Conn
	closeErr error
}

func (c errCloseConn) Close() error { return c.closeErr }

type hijackResponseWriter struct {
	header   http.Header
	conn     net.Conn
	hijacked bool
}

func (w *hijackResponseWriter) Header() http.Header         { return w.header }
func (w *hijackResponseWriter) WriteHeader(int)             {}
func (w *hijackResponseWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *hijackResponseWriter) Flush()                      {}
func (w *hijackResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	w.hijacked = true
	return w.conn, bufio.NewReadWriter(bufio.NewReader(strings.NewReader("")), bufio.NewWriter(io.Discard)), nil
}

func TestDisconnectMidBodyIgnoresClosedConnOnClose(t *testing.T) {
	t.Parallel()
	jwks, err := EncodeJWKS(RSA2048().WithKID("k1").PublicJWK())
	if err != nil {
		t.Fatalf("EncodeJWKS: %v", err)
	}
	srv, err := NewServer(jwks)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL(), nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}

	wClosed := &hijackResponseWriter{
		header: make(http.Header),
		conn:   errCloseConn{closeErr: net.ErrClosed},
	}
	(faultDisconnectMidBody{}).serve(wClosed, req, srv)
	if !wClosed.hijacked {
		t.Fatal("expected faultDisconnectMidBody to hijack response writer")
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("srv.Close after conn.Close() returned net.ErrClosed: %v", err)
	}
	if len(srv.errs) != 0 {
		t.Fatalf("srv.errs = %v, want empty", srv.errs)
	}

	// Non-disconnect close errors are still recorded.
	srv2, err := NewServer(jwks)
	if err != nil {
		t.Fatalf("NewServer 2: %v", err)
	}
	req2, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv2.URL(), nil)
	if err != nil {
		t.Fatalf("NewRequest 2: %v", err)
	}
	wantErr := errors.New("unexpected close failure")
	wErr := &hijackResponseWriter{
		header: make(http.Header),
		conn:   errCloseConn{closeErr: wantErr},
	}
	(faultDisconnectMidBody{}).serve(wErr, req2, srv2)
	if err := srv2.Close(); !errors.Is(err, wantErr) {
		t.Fatalf("srv2.Close err = %v, want %v", err, wantErr)
	}
}

func TestHangUntilCancelRealHTTP(t *testing.T) {
	t.Parallel()
	jwks, err := EncodeJWKS(RSA2048().WithKID("k1").PublicJWK())
	if err != nil {
		t.Fatalf("EncodeJWKS: %v", err)
	}

	t.Run("ClientCancel", func(t *testing.T) {
		t.Parallel()
		srv, err := NewServer(jwks)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		t.Cleanup(func() {
			if err := srv.Close(); err != nil {
				t.Errorf("srv.Close: %v", err)
			}
		})
		srv.SetFault(HangUntilCancel())

		client := &http.Client{}
		t.Cleanup(client.CloseIdleConnections)
		hangCtx, hangCancel := context.WithCancel(t.Context())
		defer hangCancel()
		req, err := http.NewRequestWithContext(hangCtx, http.MethodGet, srv.URL(), nil)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}

		calls := testworkers.Start(1, func(int) error {
			resp, doErr := client.Do(req)
			if doErr == nil {
				_ = resp.Body.Close()
				return fmt.Errorf("HangUntilCancel returned HTTP %d instead of blocking until cancel", resp.StatusCode)
			}
			if !errors.Is(doErr, context.Canceled) {
				return fmt.Errorf("client.Do err = %w, want context.Canceled", doErr)
			}
			return nil
		})
		for srv.WitnessedFaults() < 1 {
			runtime.Gosched()
		}
		hangCancel()
		if err := calls.Wait(); err != nil {
			t.Fatalf("client cancel check failed: %v", err)
		}
		if srv.WitnessedFaults() != 1 {
			t.Fatalf("WitnessedFaults = %d, want 1", srv.WitnessedFaults())
		}
	})

	t.Run("ServerClose", func(t *testing.T) {
		t.Parallel()
		srv, err := NewServer(jwks)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		srv.SetFault(HangUntilCancel())

		client := &http.Client{}
		t.Cleanup(client.CloseIdleConnections)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL(), nil)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}

		calls := testworkers.Start(1, func(int) error {
			resp, doErr := client.Do(req)
			if doErr == nil {
				_ = resp.Body.Close()
				return fmt.Errorf("HangUntilCancel returned HTTP %d instead of blocking until Server.Close", resp.StatusCode)
			}
			return nil
		})
		for srv.WitnessedFaults() < 1 {
			runtime.Gosched()
		}
		if err := srv.Close(); err != nil {
			t.Fatalf("srv.Close: %v", err)
		}
		if err := calls.Wait(); err != nil {
			t.Fatalf("server close check failed: %v", err)
		}
		if srv.WitnessedFaults() != 1 {
			t.Fatalf("WitnessedFaults = %d, want 1", srv.WitnessedFaults())
		}
	})

	t.Run("ServerCloseUnreadBody", func(t *testing.T) {
		t.Parallel()
		srv, err := NewServer(jwks)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		srv.SetFault(HangUntilCancel())

		client := &http.Client{}
		t.Cleanup(client.CloseIdleConnections)
		// With an unread request body, net/http does not start its background
		// read, so unblocking HangUntilCancel requires Server.Close to cancel
		// the server base context.
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL(), strings.NewReader("x"))
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}

		calls := testworkers.Start(1, func(int) error {
			resp, doErr := client.Do(req)
			if doErr == nil {
				_ = resp.Body.Close()
				return fmt.Errorf("HangUntilCancel returned HTTP %d instead of blocking until Server.Close", resp.StatusCode)
			}
			return nil
		})
		for srv.WitnessedFaults() < 1 {
			runtime.Gosched()
		}
		if err := srv.Close(); err != nil {
			t.Fatalf("srv.Close: %v", err)
		}
		if err := calls.Wait(); err != nil {
			t.Fatalf("server close unread body check failed: %v", err)
		}
		if srv.WitnessedFaults() != 1 {
			t.Fatalf("WitnessedFaults = %d, want 1", srv.WitnessedFaults())
		}
	})
}

func TestFixturesAndMintHelpers(t *testing.T) {
	t.Parallel()
	if RSA1024().rsa.N.BitLen() != 1024 {
		t.Fatal("RSA1024 bitlen mismatch")
	}
	if RSA2048().rsa.N.BitLen() != 2048 || RSA2048Alt().rsa.N.BitLen() != 2048 {
		t.Fatal("RSA2048 bitlen mismatch")
	}
	if RSA2048().rsa.N.Cmp(RSA2048Alt().rsa.N) == 0 {
		t.Fatal("RSA2048 and RSA2048Alt must differ")
	}
	if RSA3072().rsa.N.BitLen() != 3072 || RSA4096().rsa.N.BitLen() != 4096 {
		t.Fatal("RSA3072/4096 bitlen mismatch")
	}
	if P256().ec.Curve != elliptic.P256() || P384().ec.Curve != elliptic.P384() || P521().ec.Curve != elliptic.P521() {
		t.Fatal("EC curve mismatch")
	}
	if P384Alt().ec.Curve != elliptic.P384() || P521Alt().ec.Curve != elliptic.P521() {
		t.Fatal("EC alt curve mismatch")
	}
	p1, err := P256().ec.PublicKey.Bytes()
	if err != nil {
		t.Fatalf("P256 Bytes: %v", err)
	}
	p2, err := P256Alt().ec.PublicKey.Bytes()
	if err != nil {
		t.Fatalf("P256Alt Bytes: %v", err)
	}
	if bytes.Equal(p1, p2) {
		t.Fatal("P256 and P256Alt must differ")
	}
	p384a, err := P384().ec.PublicKey.Bytes()
	if err != nil {
		t.Fatalf("P384 Bytes: %v", err)
	}
	p384b, err := P384Alt().ec.PublicKey.Bytes()
	if err != nil {
		t.Fatalf("P384Alt Bytes: %v", err)
	}
	if bytes.Equal(p384a, p384b) {
		t.Fatal("P384 and P384Alt must differ")
	}
	p521a, err := P521().ec.PublicKey.Bytes()
	if err != nil {
		t.Fatalf("P521 Bytes: %v", err)
	}
	p521b, err := P521Alt().ec.PublicKey.Bytes()
	if err != nil {
		t.Fatalf("P521Alt Bytes: %v", err)
	}
	if bytes.Equal(p521a, p521b) {
		t.Fatal("P521 and P521Alt must differ")
	}

	tok, err := MintJWT(P256(), "ES256", opt.Some("k"), map[string]any{"iss": "i"})
	if err != nil {
		t.Fatalf("MintJWT: %v", err)
	}
	if strings.Count(tok, ".") != 2 {
		t.Fatalf("unexpected JWT segments: %q", tok)
	}
}
