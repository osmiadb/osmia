package jwks

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"syscall"
	"time"
)

type urlScheme uint8

const (
	schemeInvalid urlScheme = iota
	schemeHTTP
	schemeHTTPS
)

type schemeCtxKey struct{}

var (
	errBlockedAddress = errors.New("jwks dial address is blocked")
	prefixThisNetwork = netip.MustParsePrefix("0.0.0.0/8")
	ipv4Broadcast     = netip.AddrFrom4([4]byte{255, 255, 255, 255})
)

func withURLScheme(ctx context.Context, s urlScheme) context.Context {
	return context.WithValue(ctx, schemeCtxKey{}, s)
}

func urlSchemeFromContext(ctx context.Context) urlScheme {
	if s, ok := ctx.Value(schemeCtxKey{}).(urlScheme); ok {
		return s
	}
	return schemeInvalid
}

func parseURLScheme(rawURL string) (urlScheme, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return schemeInvalid, errors.New("jwks url is invalid")
	}
	switch u.Scheme {
	case "http":
		return schemeHTTP, nil
	case "https":
		return schemeHTTPS, nil
	default:
		return schemeInvalid, errors.New("jwks url scheme is not allowed")
	}
}

func newHTTPClient(rootCAs *x509.CertPool, resolver *net.Resolver) *http.Client {
	return &http.Client{
		Transport: newTransport(rootCAs, resolver),
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func newTransport(rootCAs *x509.CertPool, resolver *net.Resolver) *http.Transport {
	return &http.Transport{
		Proxy: nil,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    rootCAs,
		},
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			scheme := urlSchemeFromContext(ctx)
			if scheme != schemeHTTP && scheme != schemeHTTPS {
				return nil, errBlockedAddress
			}
			switch network {
			case "tcp", "tcp4", "tcp6":
			default:
				return nil, errBlockedAddress
			}
			d := net.Dialer{
				Timeout:   FetchTimeout,
				KeepAlive: 30 * time.Second,
				Resolver:  resolver,
				Control: func(_, address string, _ syscall.RawConn) error {
					return checkDialAddress(scheme, address)
				},
			}
			return d.DialContext(ctx, network, addr)
		},
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   2,
		MaxConnsPerHost:       2,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   FetchTimeout,
		ResponseHeaderTimeout: FetchTimeout,
	}
}

func checkDialAddress(scheme urlScheme, address string) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return errBlockedAddress
	}
	return checkDialIP(scheme, ap.Addr())
}

func checkDialIP(scheme urlScheme, rawIP netip.Addr) error {
	if !rawIP.IsValid() || rawIP.Zone() != "" {
		return errBlockedAddress
	}
	if scheme != schemeHTTP && scheme != schemeHTTPS {
		return errBlockedAddress
	}
	ip := rawIP.Unmap()
	if ip.IsUnspecified() ||
		prefixThisNetwork.Contains(ip) ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip == ipv4Broadcast {
		return errBlockedAddress
	}
	if scheme == schemeHTTP && !ip.IsLoopback() {
		return errBlockedAddress
	}
	return nil
}
