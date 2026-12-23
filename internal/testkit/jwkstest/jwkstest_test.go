package jwkstest

import (
	"bytes"
	"context"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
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

	// HangUntilCancel increments witnessed faults and unblocks on context cancellation.
	srv.SetFault(HangUntilCancel())
	hangCtx, hangCancel := context.WithCancel(t.Context())
	hangCancel()
	hangReq, err := http.NewRequestWithContext(hangCtx, http.MethodGet, srv.URL(), nil)
	if err != nil {
		t.Fatalf("NewRequest hang: %v", err)
	}
	beforeHang := srv.WitnessedFaults()
	srv.serveHTTP(nil, hangReq)
	if srv.WitnessedFaults() != beforeHang+1 {
		t.Fatalf("HangUntilCancel did not increment witnessed faults: got %d, want %d", srv.WitnessedFaults(), beforeHang+1)
	}

	if srv.Requests() < 7 || srv.WitnessedFaults() < 6 {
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

	tok, err := MintJWT(P256(), "ES256", opt.Some("k"), map[string]any{"iss": "i"})
	if err != nil {
		t.Fatalf("MintJWT: %v", err)
	}
	if strings.Count(tok, ".") != 2 {
		t.Fatalf("unexpected JWT segments: %q", tok)
	}
}
