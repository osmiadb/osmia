// Package jwkstest provides a parent-process HTTP/TLS fake JWKS server and
// deterministic RSA/ECDSA key fixtures and JWT minting helpers for tests.
//
// It imports only the Go standard library and foundation packages so
// black-box conformance suites can use it without pulling in server or auth
// packages.
//
// # Invariants
//
//   - Each Server listens on its own loopback 127.0.0.1:0 socket and owns its
//     ephemeral CA certificate (for TLS servers).
//   - SetJWKS and SetFault swap immutable snapshots atomically so key rotation
//     and fault switching are race-free across concurrent requests.
//   - Close closes the HTTP server before canceling active request contexts (so
//     a released HangUntilCancel handler cannot write HTTP 200), joins the
//     Serve goroutine and all active handler calls, and returns any unexpected
//     close or serve errors so callers pass leakcheck cleanly.
package jwkstest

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
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// Fault describes the response behavior of a Server for incoming requests.
type Fault interface {
	sealedFault()
	serve(w http.ResponseWriter, r *http.Request, s *Server)
}

type faultOK struct{}

func (faultOK) sealedFault() {}
func (faultOK) serve(w http.ResponseWriter, r *http.Request, s *Server) {
	doc := s.jwks.Load()
	var body []byte
	if doc != nil {
		body = doc.body
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(body); err != nil {
		s.recordWriteErr(r, err)
	}
}

type faultStatus struct{ code int }

func (faultStatus) sealedFault() {}
func (f faultStatus) serve(w http.ResponseWriter, _ *http.Request, s *Server) {
	s.witnessedFaults.Add(1)
	w.WriteHeader(f.code)
}

type faultRedirect struct{ targetURL string }

func (faultRedirect) sealedFault() {}
func (f faultRedirect) serve(w http.ResponseWriter, _ *http.Request, s *Server) {
	s.witnessedFaults.Add(1)
	w.Header().Set("Location", f.targetURL)
	w.WriteHeader(http.StatusFound)
}

type faultHangUntilCancel struct{}

func (faultHangUntilCancel) sealedFault() {}
func (faultHangUntilCancel) serve(_ http.ResponseWriter, r *http.Request, s *Server) {
	s.witnessedFaults.Add(1)
	<-r.Context().Done()
}

type faultDisconnectMidBody struct{}

func (faultDisconnectMidBody) sealedFault() {}
func (faultDisconnectMidBody) serve(w http.ResponseWriter, r *http.Request, s *Server) {
	s.witnessedFaults.Add(1)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", "256")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte(`{"keys":[{"kty":`)); err != nil {
		s.recordWriteErr(r, err)
		return
	}
	rc := http.NewResponseController(w)
	if err := rc.Flush(); err != nil {
		s.recordWriteErr(r, err)
		return
	}
	conn, _, err := rc.Hijack()
	if err != nil {
		s.recordErr(err)
		return
	}
	if err := conn.Close(); err != nil {
		s.recordWriteErr(r, err)
	}
}

type faultOversizeBody struct{ size int }

func (faultOversizeBody) sealedFault() {}
func (f faultOversizeBody) serve(w http.ResponseWriter, r *http.Request, s *Server) {
	s.witnessedFaults.Add(1)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	n := max(f.size, 0)
	const prefix = `{"keys":[`
	const suffix = `]}`
	if n < len(prefix)+len(suffix) {
		if _, err := w.Write(bytes.Repeat([]byte{' '}, n)); err != nil {
			s.recordWriteErr(r, err)
		}
		return
	}
	if _, err := w.Write([]byte(prefix)); err != nil {
		s.recordWriteErr(r, err)
		return
	}
	rem := n - len(prefix) - len(suffix)
	chunk := bytes.Repeat([]byte{' '}, min(rem, 32<<10))
	for rem > 0 {
		step := min(rem, len(chunk))
		if _, err := w.Write(chunk[:step]); err != nil {
			s.recordWriteErr(r, err)
			return
		}
		rem -= step
	}
	if _, err := w.Write([]byte(suffix)); err != nil {
		s.recordWriteErr(r, err)
	}
}

type faultRawBody struct{ body []byte }

func (faultRawBody) sealedFault() {}
func (f faultRawBody) serve(w http.ResponseWriter, r *http.Request, s *Server) {
	s.witnessedFaults.Add(1)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(f.body); err != nil {
		s.recordWriteErr(r, err)
	}
}

// OK serves the current JWKS JSON body with HTTP 200.
func OK() Fault { return faultOK{} }

// Status responds with the given HTTP status code.
func Status(code int) Fault { return faultStatus{code: code} }

// Redirect responds with HTTP 302 Found pointing to targetURL.
func Redirect(targetURL string) Fault { return faultRedirect{targetURL: targetURL} }

// HangUntilCancel blocks until the request context is canceled or Server.Close
// is called.
func HangUntilCancel() Fault { return faultHangUntilCancel{} }

// DisconnectMidBody writes partial response headers and body, flushes, and
// closes the underlying TCP connection abruptly.
func DisconnectMidBody() Fault { return faultDisconnectMidBody{} }

// OversizeBody writes an HTTP 200 JSON-like response of exact length size.
func OversizeBody(size int) Fault { return faultOversizeBody{size: size} }

// RawBody writes body verbatim with HTTP 200 and Content-Type application/json.
func RawBody(body []byte) Fault { return faultRawBody{body: bytes.Clone(body)} }

type jwksDoc struct{ body []byte }
type faultBox struct{ fault Fault }

// Server is a per-instance loopback HTTP or HTTPS fake JWKS endpoint.
type Server struct {
	url       string
	caPool    *x509.CertPool
	caCertPEM []byte

	srv        *http.Server
	baseCtx    context.Context
	baseCancel context.CancelFunc

	jwks            atomic.Pointer[jwksDoc]
	fault           atomic.Pointer[faultBox]
	requests        atomic.Int64
	witnessedFaults atomic.Int64

	serveWG   sync.WaitGroup
	handlerWG sync.WaitGroup

	closeOnce sync.Once
	closeErr  error

	mu     sync.Mutex
	closed bool
	errs   []error
}

// NewServer starts a plain HTTP fake JWKS server on 127.0.0.1:0 serving
// initialJWKS.
func NewServer(initialJWKS []byte) (*Server, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	return startServer(ln, "http://"+ln.Addr().String()+"/jwks.json", nil, nil, initialJWKS), nil
}

// NewTLSServer starts an HTTPS fake JWKS server on 127.0.0.1:0 backed by a
// freshly generated ephemeral CA and loopback leaf certificate.
func NewTLSServer(initialJWKS []byte) (*Server, error) {
	caPool, caPEM, leafCert, err := generateEphemeralTLS()
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{leafCert},
	}
	tlsLn := tls.NewListener(ln, tlsCfg)
	return startServer(tlsLn, "https://"+ln.Addr().String()+"/jwks.json", caPool, caPEM, initialJWKS), nil
}

func startServer(ln net.Listener, url string, caPool *x509.CertPool, caPEM []byte, initialJWKS []byte) *Server {
	baseCtx, baseCancel := context.WithCancel(context.Background())
	s := &Server{
		url:        url,
		caPool:     caPool,
		caCertPEM:  bytes.Clone(caPEM),
		baseCtx:    baseCtx,
		baseCancel: baseCancel,
	}
	s.SetJWKS(initialJWKS)
	s.SetFault(OK())
	s.srv = &http.Server{
		Handler:           http.HandlerFunc(s.serveHTTP),
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
		// Disable HTTP/2 so ResponseController.Hijack works deterministically
		// for DisconnectMidBody on TLS listeners.
		TLSNextProto: make(map[string]func(*http.Server, *tls.Conn, http.Handler)),
	}
	//detcheck:allow the fake JWKS HTTP server runs beside the test, and Close joins its Serve goroutine
	s.serveWG.Go(func() {
		if err := s.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.recordErr(err)
		}
	})
	return s
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.handlerWG.Add(1)
	s.mu.Unlock()
	defer s.handlerWG.Done()

	s.requests.Add(1)
	fb := s.fault.Load()
	if fb == nil || fb.fault == nil {
		(faultOK{}).serve(w, r, s)
		return
	}
	fb.fault.serve(w, r, s)
}

func (s *Server) recordErr(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	s.errs = append(s.errs, err)
	s.mu.Unlock()
}

func (s *Server) recordWriteErr(r *http.Request, err error) {
	if err == nil {
		return
	}
	if errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET) ||
		r.Context().Err() != nil ||
		s.baseCtx.Err() != nil {
		return
	}
	s.recordErr(err)
}

// URL returns the full JWKS endpoint URL of s.
func (s *Server) URL() string { return s.url }

// CAPool returns the ephemeral CA certificate pool for TLS servers, or nil for
// plain HTTP servers.
func (s *Server) CAPool() *x509.CertPool { return s.caPool }

// CACertPEM returns a copy of the ephemeral CA certificate in PEM form, or nil
// for plain HTTP servers.
func (s *Server) CACertPEM() []byte { return bytes.Clone(s.caCertPEM) }

// SetJWKS atomically replaces the JWKS document served in OK mode.
func (s *Server) SetJWKS(body []byte) {
	s.jwks.Store(&jwksDoc{body: bytes.Clone(body)})
}

// SetFault atomically replaces the fault mode applied to subsequent requests.
func (s *Server) SetFault(f Fault) {
	if f == nil {
		f = OK()
	}
	s.fault.Store(&faultBox{fault: f})
}

// Requests returns the total number of HTTP requests received by s.
func (s *Server) Requests() int64 { return s.requests.Load() }

// WitnessedFaults returns the number of requests handled by a non-OK fault.
func (s *Server) WitnessedFaults() int64 { return s.witnessedFaults.Load() }

// Close closes the listener and server before canceling active request contexts
// (so a released HangUntilCancel handler cannot write HTTP 200), joins the
// Serve goroutine and active handlers, and returns any close or handler
// errors. Calling Close more than once returns the same result.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		closeErr := s.srv.Close()
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		s.baseCancel()
		s.serveWG.Wait()
		s.handlerWG.Wait()
		s.mu.Lock()
		all := make([]error, 0, len(s.errs)+1)
		if closeErr != nil {
			all = append(all, closeErr)
		}
		all = append(all, s.errs...)
		s.mu.Unlock()
		s.closeErr = errors.Join(all...)
	})
	return s.closeErr
}

func generateEphemeralTLS() (*x509.CertPool, []byte, tls.Certificate, error) {
	now := (clock.Real{}).Now()
	//detcheck:allow Go stdlib ignores custom readers for ECDSA key generation
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, tls.Certificate{}, err
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "jwkstest-ephemeral-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	//detcheck:allow Go stdlib requires crypto/rand.Reader for X.509 certificate signing
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, nil, tls.Certificate{}, err
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return nil, nil, tls.Certificate{}, err
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPool := x509.NewCertPool()
	caPool.AddCert(caCert)

	//detcheck:allow Go stdlib ignores custom readers for ECDSA key generation
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, tls.Certificate{}, err
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		DNSNames:     []string{"localhost"},
	}
	//detcheck:allow Go stdlib requires crypto/rand.Reader for X.509 certificate signing
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		return nil, nil, tls.Certificate{}, err
	}
	leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		return nil, nil, tls.Certificate{}, err
	}
	leafKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER})
	leafTLSCert, err := tls.X509KeyPair(leafPEM, leafKeyPEM)
	if err != nil {
		return nil, nil, tls.Certificate{}, err
	}
	return caPool, caPEM, leafTLSCert, nil
}
