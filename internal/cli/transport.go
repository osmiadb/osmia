package cli

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/url"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

const maxCABytes = 4 << 20

// resolveTransport chooses the URL scheme and optional TLS 1.2+ AEAD config
// for opts according to the loopback vs non-loopback policy:
//   - Loopback (ASCII localhost, 127.0.0.0/8, ::1): plaintext by default, TLS
//     when --tls-ca is set.
//   - Non-loopback: TLS by default (--tls-ca pool or OS roots), plaintext only
//     when --insecure is true.
func resolveTransport(opts remoteOptions, readFile func(string) ([]byte, error), nextProtos []string) (scheme string, tlsCfg *tls.Config, err error) {
	host, _, err := net.SplitHostPort(opts.addr)
	if err != nil {
		return "", nil, usagef("the address %q is not a host and a port", opts.addr)
	}
	loopback := isLoopbackHost(host)
	caPath, hasCA := opts.tlsCA.Get()
	useTLS := hasCA || (!loopback && !opts.insecure)
	if !useTLS {
		return "http", nil, nil
	}
	var roots *x509.CertPool
	if hasCA {
		roots, err = loadCAPool(caPath, readFile)
		if err != nil {
			return "", nil, err
		}
	}
	return "https", clientTLSConfig(roots, nextProtos), nil
}

func loadCAPool(path string, readFile func(string) ([]byte, error)) (*x509.CertPool, error) {
	if readFile == nil {
		return nil, usagef("cannot read --tls-ca file %s", path)
	}
	data, err := readFile(path)
	if err != nil {
		return nil, usagef("read --tls-ca file %s: %v", path, err)
	}
	if len(data) > maxCABytes {
		return nil, usagef("--tls-ca file %s exceeds %d bytes", path, maxCABytes)
	}
	pool := x509.NewCertPool()
	if len(data) == 0 || !pool.AppendCertsFromPEM(data) {
		return nil, usagef("--tls-ca file %s contains no valid PEM certificate", path)
	}
	return pool, nil
}

func clientTLSConfig(rootCAs *x509.CertPool, nextProtos []string) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		CipherSuites: []uint16{
			tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
			tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
			tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
			tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
			tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
			tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
		},
		RootCAs:    rootCAs,
		NextProtos: nextProtos,
	}
}

type bearerRoundTripper struct {
	base  http.RoundTripper
	token fencetoken.BearerSecret
}

func (t bearerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if raw := t.token.Raw(); raw != "" {
		clone := req.Clone(req.Context())
		clone.Header.Set("Authorization", "Bearer "+raw)
		req = clone
	}
	return t.base.RoundTrip(req)
}

func noRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

// baseURL builds a URL string from scheme, host:port addr, and path so IPv6
// zone identifiers such as %lo are percent-encoded as %25lo.
func baseURL(scheme, addr, path string) string {
	return (&url.URL{Scheme: scheme, Host: addr, Path: path}).String()
}

// newDatabaseClient returns a gRPC client configured for opts, its idle
// connection cleanup function, or a usageError when TLS settings are invalid.
func newDatabaseClient(opts remoteOptions, readFile func(string) ([]byte, error)) (osmiav1connect.DatabaseServiceClient, func(), error) {
	return newDatabaseClientWithTransport(opts, readFile, nil)
}

func newDatabaseClientWithTransport(opts remoteOptions, readFile func(string) ([]byte, error), base http.RoundTripper) (osmiav1connect.DatabaseServiceClient, func(), error) {
	scheme, tlsCfg, err := resolveTransport(opts, readFile, []string{"h2"})
	if err != nil {
		return nil, nil, err
	}
	closeIdle := func() {}
	rt := base
	if rt == nil {
		var protocols http.Protocols
		if tlsCfg != nil {
			protocols.SetHTTP2(true)
		} else {
			protocols.SetUnencryptedHTTP2(true)
		}
		tr := &http.Transport{
			TLSClientConfig: tlsCfg,
			Protocols:       &protocols,
		}
		rt = tr
		closeIdle = tr.CloseIdleConnections
	}
	if opts.token.Raw() != "" {
		rt = bearerRoundTripper{base: rt, token: opts.token}
	}
	hc := &http.Client{
		Transport:     rt,
		CheckRedirect: noRedirect,
	}
	cc := connect.NewClient(connecthttp.NewTransport(hc, baseURL(scheme, opts.addr, ""), connecthttp.WithGRPC()))
	return osmiav1connect.NewDatabaseServiceClient(cc), closeIdle, nil
}
