package jwks

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
)

func TestCheckDialIP(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		scheme urlScheme
		ip     string
		wantOK bool
	}{
		{"invalid addr", schemeHTTPS, "", false},
		{"invalid scheme", schemeInvalid, "127.0.0.1", false},
		{"https unspecified v4", schemeHTTPS, "0.0.0.0", false},
		{"https unspecified v6", schemeHTTPS, "::", false},
		{"https this-network", schemeHTTPS, "0.1.2.3", false},
		{"https this-network mapped", schemeHTTPS, "::ffff:0.1.2.3", false},
		{"https imds", schemeHTTPS, "169.254.169.254", false},
		{"https imds mapped", schemeHTTPS, "::ffff:169.254.169.254", false},
		{"https link-local v6", schemeHTTPS, "fe80::1", false},
		{"https link-local v6 zoned", schemeHTTPS, "fe80::1%eth0", false},
		{"https loopback v6 zoned", schemeHTTPS, "::1%lo0", false},
		{"https link-local mcast v4", schemeHTTPS, "224.0.0.1", false},
		{"https link-local mcast v6", schemeHTTPS, "ff02::1", false},
		{"https mcast v4", schemeHTTPS, "239.0.0.1", false},
		{"https mcast v6", schemeHTTPS, "ff05::1", false},
		{"https broadcast", schemeHTTPS, "255.255.255.255", false},
		{"https broadcast mapped", schemeHTTPS, "::ffff:255.255.255.255", false},
		{"https public v4", schemeHTTPS, "93.184.216.34", true},
		{"https private 10", schemeHTTPS, "10.0.0.5", true},
		{"https private 172", schemeHTTPS, "172.16.0.5", true},
		{"https private 192", schemeHTTPS, "192.168.1.5", true},
		{"https ula fc00", schemeHTTPS, "fc00::1", true},
		{"https ula fd00", schemeHTTPS, "fd12::1", true},
		{"https loopback v4", schemeHTTPS, "127.0.0.1", true},
		{"https loopback v6", schemeHTTPS, "::1", true},
		{"https mapped private", schemeHTTPS, "::ffff:10.0.0.5", true},
		{"http loopback v4", schemeHTTP, "127.0.0.1", true},
		{"http loopback v4 alt", schemeHTTP, "127.0.0.2", true},
		{"http loopback v6", schemeHTTP, "::1", true},
		{"http loopback mapped", schemeHTTP, "::ffff:127.0.0.1", true},
		{"http public rebind", schemeHTTP, "93.184.216.34", false},
		{"http private 10 rebind", schemeHTTP, "10.0.0.5", false},
		{"http private 172 rebind", schemeHTTP, "172.16.0.5", false},
		{"http private 192 rebind", schemeHTTP, "192.168.1.5", false},
		{"http ula rebind", schemeHTTP, "fc00::1", false},
		{"http imds", schemeHTTP, "169.254.169.254", false},
		{"http unspecified", schemeHTTP, "0.0.0.0", false},
		{"http this-network", schemeHTTP, "0.1.2.3", false},
		{"http mapped imds", schemeHTTP, "::ffff:169.254.169.254", false},
		{"http broadcast", schemeHTTP, "255.255.255.255", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var addr netip.Addr
			if tc.ip != "" {
				var err error
				addr, err = netip.ParseAddr(tc.ip)
				if err != nil {
					t.Fatalf("ParseAddr(%q): %v", tc.ip, err)
				}
			}
			err := checkDialIP(tc.scheme, addr)
			if tc.wantOK && err != nil {
				t.Fatalf("checkDialIP(%v, %q) = %v, want nil", tc.scheme, tc.ip, err)
			}
			if !tc.wantOK && !errors.Is(err, errBlockedAddress) {
				t.Fatalf("checkDialIP(%v, %q) = %v, want errBlockedAddress", tc.scheme, tc.ip, err)
			}
		})
	}
}

func TestTransportSettingsAndTLSMinVersion(t *testing.T) {
	t.Parallel()
	tr := newTransport(nil, nil)
	if tr.Proxy != nil {
		t.Fatal("transport.Proxy must be nil so proxies cannot bypass dial checks")
	}
	if tr.TLSClientConfig == nil || tr.TLSClientConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("TLS MinVersion = %+v, want TLS 1.2", tr.TLSClientConfig)
	}
	if tr.TLSClientConfig.RootCAs != nil {
		t.Fatal("default RootCAs must be nil to use OS root CAs")
	}
	// Missing URL scheme fails closed before dialing.
	if _, err := tr.DialContext(t.Context(), "tcp", "127.0.0.1:443"); !errors.Is(err, errBlockedAddress) {
		t.Fatalf("DialContext without scheme = %v, want errBlockedAddress", err)
	}
	// Non-TCP network fails closed.
	if _, err := tr.DialContext(withURLScheme(t.Context(), schemeHTTPS), "udp", "127.0.0.1:443"); !errors.Is(err, errBlockedAddress) {
		t.Fatalf("DialContext udp = %v, want errBlockedAddress", err)
	}
	// Default client rejects untrusted ephemeral CA certificate.
	jwksJSON, err := jwkstest.EncodeJWKS(jwkstest.P256().WithKID("k1").WithAlg("ES256").PublicJWK())
	if err != nil {
		t.Fatalf("EncodeJWKS: %v", err)
	}
	srv, err := jwkstest.NewTLSServer(jwksJSON)
	if err != nil {
		t.Fatalf("NewTLSServer: %v", err)
	}
	defer func() {
		if cerr := srv.Close(); cerr != nil {
			t.Errorf("srv.Close: %v", cerr)
		}
	}()
	client := newHTTPClient(nil, nil)
	req, err := http.NewRequestWithContext(withURLScheme(t.Context(), schemeHTTPS), http.MethodGet, srv.URL(), nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if resp, err := client.Do(req); err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected TLS failure with untrusted ephemeral CA")
	}
}

func TestDialTimeDNSRebindingBlocked(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		scheme urlScheme
		url    string
		answer netip.Addr
	}{
		{"http non-loopback public IP", schemeHTTP, "http://rebind.example:8080/jwks.json", netip.MustParseAddr("93.184.216.34")},
		{"http non-loopback private IP", schemeHTTP, "http://rebind.example:8080/jwks.json", netip.MustParseAddr("10.0.0.9")},
		{"https rebound to IMDS", schemeHTTPS, "https://idp.example:443/jwks.json", netip.MustParseAddr("169.254.169.254")},
		{"https rebound to mapped IMDS", schemeHTTPS, "https://idp.example:443/jwks.json", netip.MustParseAddr("::ffff:169.254.169.254")},
		{"https rebound to 0.0.0.0/8", schemeHTTPS, "https://idp.example:443/jwks.json", netip.MustParseAddr("0.1.2.3")},
		{"https rebound to link-local v6", schemeHTTPS, "https://idp.example:443/jwks.json", netip.MustParseAddr("fe80::1")},
		{"https rebound to multicast", schemeHTTPS, "https://idp.example:443/jwks.json", netip.MustParseAddr("224.0.0.1")},
		{"https rebound to broadcast", schemeHTTPS, "https://idp.example:443/jwks.json", netip.MustParseAddr("255.255.255.255")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resolver := &net.Resolver{
				PreferGo: true,
				Dial: func(context.Context, string, string) (net.Conn, error) {
					return &fakeDNSConn{answer: tc.answer}, nil
				},
			}
			client := newHTTPClient(nil, resolver)
			req, err := http.NewRequestWithContext(withURLScheme(t.Context(), tc.scheme), http.MethodGet, tc.url, nil)
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}
			resp, err := client.Do(req)
			if err == nil {
				_ = resp.Body.Close()
				t.Fatalf("expected dial-time SSRF block for %s -> %s", tc.url, tc.answer)
			}
			if !errors.Is(err, errBlockedAddress) {
				t.Fatalf("err = %v, want errors.Is(errBlockedAddress)", err)
			}
		})
	}
}

// fakeDNSConn is a synchronous, goroutine-free net.PacketConn and net.Conn
// serving one canned A or AAAA DNS answer for each UDP query written to it.
// Implementing net.PacketConn prevents net.Resolver from using TCP 2-byte length
// framing.
type fakeDNSConn struct {
	answer netip.Addr
	resp   bytes.Reader
}

func (c *fakeDNSConn) Write(p []byte) (int, error) {
	c.resp.Reset(buildDNSResponse(p, c.answer))
	return len(p), nil
}

func (c *fakeDNSConn) WriteTo(p []byte, _ net.Addr) (int, error) { return c.Write(p) }
func (c *fakeDNSConn) Read(p []byte) (int, error)                { return c.resp.Read(p) }
func (c *fakeDNSConn) ReadFrom(p []byte) (int, net.Addr, error) {
	n, err := c.resp.Read(p)
	return n, fakeAddr{}, err
}
func (c *fakeDNSConn) Close() error                     { return nil }
func (c *fakeDNSConn) LocalAddr() net.Addr              { return fakeAddr{} }
func (c *fakeDNSConn) RemoteAddr() net.Addr             { return fakeAddr{} }
func (c *fakeDNSConn) SetDeadline(time.Time) error      { return nil }
func (c *fakeDNSConn) SetReadDeadline(time.Time) error  { return nil }
func (c *fakeDNSConn) SetWriteDeadline(time.Time) error { return nil }

type fakeAddr struct{}

func (fakeAddr) Network() string { return "udp" }
func (fakeAddr) String() string  { return "127.0.0.1:53" }

func buildDNSResponse(query []byte, answer netip.Addr) []byte {
	if len(query) < 12 {
		return nil
	}
	// Parse end of single question section.
	i := 12
	for i < len(query) && query[i] != 0 {
		i += int(query[i]) + 1
	}
	if i+5 > len(query) {
		return nil
	}
	qtype := binary.BigEndian.Uint16(query[i+1 : i+3])
	questionEnd := i + 5

	var buf bytes.Buffer
	buf.Write(query[:2]) // transaction ID
	// Flags: response, recursion desired + available, NOERROR.
	buf.Write([]byte{0x81, 0x80})
	buf.Write([]byte{0x00, 0x01}) // QDCOUNT = 1

	wantV4 := answer.Is4()
	wantV6 := answer.Is6()
	emitAnswer := (qtype == 1 && wantV4) || (qtype == 28 && wantV6)
	if emitAnswer {
		buf.Write([]byte{0x00, 0x01}) // ANCOUNT = 1
	} else {
		buf.Write([]byte{0x00, 0x00}) // ANCOUNT = 0
	}
	buf.Write([]byte{0x00, 0x00, 0x00, 0x00}) // NSCOUNT, ARCOUNT
	buf.Write(query[12:questionEnd])
	if emitAnswer {
		buf.Write([]byte{0xc0, 0x0c}) // pointer to question name
		buf.Write(query[i+1 : i+5])   // TYPE + CLASS
		buf.Write([]byte{0x00, 0x00, 0x00, 0x3c})
		if wantV4 {
			a := answer.As4()
			buf.Write([]byte{0x00, 0x04})
			buf.Write(a[:])
		} else {
			a := answer.As16()
			buf.Write([]byte{0x00, 0x10})
			buf.Write(a[:])
		}
	}
	return buf.Bytes()
}
