package server

import (
	"crypto/tls"
	"net/http"
	"time"

	"github.com/osmiadb/osmia/internal/server/internal/conns"
)

// Internal transport bounds of the HTTP/1.1 and HTTP/2 server. The server
// sets no ReadTimeout or WriteTimeout because those bound the entire
// lifetime of a request or response and would cut active streaming RPCs
// (Transaction, Query, Consume).
const (
	defaultReadHeaderTimeout = 15 * time.Second
	defaultMaxHeaderBytes    = 64 << 10
	defaultIdleTimeout       = 2 * time.Minute

	defaultHTTP2MaxConcurrentStreams = 256
	defaultHTTP2SendPingTimeout      = 30 * time.Second
	defaultHTTP2PingTimeout          = 15 * time.Second
	defaultHTTP2WriteByteTimeout     = 60 * time.Second
)

// transportConfig holds the defensive HTTP/1.1 and HTTP/2 bounds of an
// *http.Server.
type transportConfig struct {
	readHeaderTimeout         time.Duration
	maxHeaderBytes            int
	idleTimeout               time.Duration
	http2MaxConcurrentStreams int
	http2SendPingTimeout      time.Duration
	http2PingTimeout          time.Duration
	http2WriteByteTimeout     time.Duration
}

// defaultTransportConfig returns the transport bounds that newHTTPServer
// applies.
func defaultTransportConfig() transportConfig {
	return transportConfig{
		readHeaderTimeout:         defaultReadHeaderTimeout,
		maxHeaderBytes:            defaultMaxHeaderBytes,
		idleTimeout:               defaultIdleTimeout,
		http2MaxConcurrentStreams: defaultHTTP2MaxConcurrentStreams,
		http2SendPingTimeout:      defaultHTTP2SendPingTimeout,
		http2PingTimeout:          defaultHTTP2PingTimeout,
		http2WriteByteTimeout:     defaultHTTP2WriteByteTimeout,
	}
}

// server returns an *http.Server serving handler over HTTP/1.1 and encrypted
// HTTP/2 when tlsCfg is non-nil (or unencrypted HTTP/2 when tlsCfg is nil),
// tracking connections in cs and enforcing the bounds of c.
func (c transportConfig) server(cs *conns.Conns, handler http.Handler, tlsCfg *tls.Config) *http.Server {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	if tlsCfg != nil {
		protocols.SetHTTP2(true)
	} else {
		protocols.SetUnencryptedHTTP2(true)
	}
	return &http.Server{
		Handler:           cs.Handler(handler),
		Protocols:         &protocols,
		TLSConfig:         tlsCfg,
		ConnContext:       cs.ConnContext,
		ConnState:         cs.ConnState,
		ReadHeaderTimeout: c.readHeaderTimeout,
		MaxHeaderBytes:    c.maxHeaderBytes,
		IdleTimeout:       c.idleTimeout,
		HTTP2: &http.HTTP2Config{
			MaxConcurrentStreams: c.http2MaxConcurrentStreams,
			SendPingTimeout:      c.http2SendPingTimeout,
			PingTimeout:          c.http2PingTimeout,
			WriteByteTimeout:     c.http2WriteByteTimeout,
		},
	}
}
