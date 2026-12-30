package main

import (
	"cmp"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

const (
	http2ClientPreface    = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
	h2FrameHeaderLen      = 9
	h2FrameTypeRSTStream  = 0x03
	h2RSTStreamPayloadLen = 4
	h2ErrCodeInternal     = 0x02
	tcpClosePeerGrace     = 5 * time.Second
)

type trackedListener struct {
	*net.TCPListener
	onBeforeWrite func([]byte)
}

func (l trackedListener) Accept() (net.Conn, error) {
	c, err := l.AcceptTCP()
	if err != nil {
		return nil, err
	}
	tc := newTrackedConn(c)
	tc.onBeforeWrite = l.onBeforeWrite
	return tc, nil
}

type h2ScanState uint8

const (
	h2ScanHeader h2ScanState = iota
	h2ScanRSTPayload
	h2ScanSkip
)

// h2FrameScanner tracks outbound HTTP/2 frame boundaries from byte 0 of server
// output. While holding is enabled, it buffers incomplete frame headers and
// 4-byte RST_STREAM frames so a split RST_STREAM(ErrCodeInternal) barrier can
// be intercepted without corrupting non-internal RST_STREAM or other frames.
type h2FrameScanner struct {
	state   h2ScanState
	hdr     [h2FrameHeaderLen]byte
	hdrLen  int
	hdrHeld bool
	rst     [h2RSTStreamPayloadLen]byte
	rstLen  int
	skipRem uint32
}

func h2FrameLength(hdr [h2FrameHeaderLen]byte) uint32 {
	return uint32(hdr[0])<<16 | uint32(hdr[1])<<8 | uint32(hdr[2])
}

func (s *h2FrameScanner) advance(buf []byte) {
	_, _ = s.feed(buf, false)
}

func (s *h2FrameScanner) scan(buf []byte) (chunks [][]byte, sawInternalRST bool) {
	return s.feed(buf, true)
}

func (s *h2FrameScanner) feed(buf []byte, hold bool) (chunks [][]byte, sawInternalRST bool) {
	for len(buf) > 0 {
		switch s.state {
		case h2ScanHeader:
			if hold && s.hdrLen == 0 {
				s.hdrHeld = true
			}
			take := min(h2FrameHeaderLen-s.hdrLen, len(buf))
			copy(s.hdr[s.hdrLen:], buf[:take])
			if hold && !s.hdrHeld {
				// Bytes of this frame header were already written before arming.
				chunks = append(chunks, buf[:take])
			}
			s.hdrLen += take
			buf = buf[take:]
			if s.hdrLen < h2FrameHeaderLen {
				return chunks, sawInternalRST
			}
			length := h2FrameLength(s.hdr)
			ftype := s.hdr[3]
			held := s.hdrHeld
			s.hdrLen = 0
			s.hdrHeld = false
			if hold && held && ftype == h2FrameTypeRSTStream && length == h2RSTStreamPayloadLen {
				s.rstLen = 0
				s.state = h2ScanRSTPayload
				continue
			}
			if hold && held {
				hdrCopy := s.hdr
				chunks = append(chunks, hdrCopy[:])
			}
			if length > 0 {
				s.skipRem = length
				s.state = h2ScanSkip
			}
		case h2ScanRSTPayload:
			take := min(h2RSTStreamPayloadLen-s.rstLen, len(buf))
			copy(s.rst[s.rstLen:], buf[:take])
			s.rstLen += take
			buf = buf[take:]
			if s.rstLen < h2RSTStreamPayloadLen {
				return chunks, sawInternalRST
			}
			errCode := binary.BigEndian.Uint32(s.rst[:])
			s.rstLen = 0
			s.state = h2ScanHeader
			if errCode == h2ErrCodeInternal {
				sawInternalRST = true
				continue
			}
			var frame [h2FrameHeaderLen + h2RSTStreamPayloadLen]byte
			copy(frame[:], s.hdr[:])
			copy(frame[h2FrameHeaderLen:], s.rst[:])
			chunks = append(chunks, frame[:])
		case h2ScanSkip:
			take := min(s.skipRem, uint32(len(buf)))
			if hold {
				chunks = append(chunks, buf[:take])
			}
			buf = buf[take:]
			s.skipRem -= take
			if s.skipRem == 0 {
				s.state = h2ScanHeader
			}
		}
	}
	return chunks, sawInternalRST
}

// trackedConn wraps a TCP connection for ordered HTTP/2 TCP_CLOSE handling.
//
// Lock discipline:
//   - mu guards only in-memory preface and frame-scanner state and is never
//     held across socket I/O (Read, Write, CloseWrite, SetReadDeadline, or
//     Close) or onBeforeWrite.
//   - Close sets closed and writeShut and closes the raw socket without taking
//     mu so a blocked Read or Write unblocks immediately.
//
// FIFO handlerPanicRST ordering barrier:
//   - Every stream Send returns from net/http's HTTP/2 writeDataFromHandler
//     only after all DATA frames for that send have been written into the
//     connection's single FIFO bufio.Writer (or already flushed to conn).
//   - net/http's serverConn.writeFrame drops handlerPanicRST when the stream
//     is already closed (for example, after a client RST_STREAM(CANCEL)); only
//     StreamError bypasses stateClosed.
//   - For DISCONNECT_MODE_TCP_CLOSE on HTTP/2:
//   - When no HTTP/2 response headers or data frames were started/buffered on
//     the stream (including unary RPCs) or ctx is already canceled, the handler
//     calls shutdownWriteOnce directly (sending FIN and setting a bounded read
//     deadline without setting tcpCloseArmed) and panics with
//     http.ErrAbortHandler.
//   - When HTTP/2 response headers or at least one data frame were
//     started/buffered on the stream and ctx is not canceled, the handler calls
//     armTCPClose (setting tcpCloseArmed and setting a bounded read deadline
//     immediately so the connection still closes even if a client cancel
//     arrives before handlerPanicRST) and panics with http.ErrAbortHandler.
//   - While tcpCloseArmed is true, Write scans the entire slice p, drops every
//     RST_STREAM(ErrCodeInternal) frame, keeps all other frames (including
//     DATA frames of this stream that follow a sibling's
//     RST_STREAM(ErrCodeInternal) in the same Write), writes all kept bytes
//     without holding mu, and if any RST_STREAM(ErrCodeInternal) was seen
//     calls shutdownWriteOnce to send FIN and return (len(p), nil). Subsequent
//     writes are swallowed while the HTTP/2 serve loop drains until peer EOF
//     instead of sending TCP RST.
//   - Non-internal RST_STREAM frames (such as ErrCodeNo from a sibling stream
//     completing normally) pass through untouched.
//   - For DISCONNECT_MODE_HTTP2_RST_STREAM, tcpCloseArmed stays false so
//     RST_STREAM(ErrCodeInternal) goes directly onto the wire.
type trackedConn struct {
	conn          *net.TCPConn
	peerGrace     time.Duration
	onBeforeWrite func([]byte)

	tcpCloseArmed atomic.Bool
	writeShut     atomic.Bool
	closed        atomic.Bool

	mu          sync.Mutex
	prefaceDone bool
	prefaceBuf  []byte
	isHTTP2     bool
	scanner     h2FrameScanner
}

func newTrackedConn(c *net.TCPConn) *trackedConn {
	return &trackedConn{
		conn:      c,
		peerGrace: tcpClosePeerGrace,
	}
}

func (tc *trackedConn) armTCPClose() error {
	tc.tcpCloseArmed.Store(true)
	return tc.setReadDeadlineGrace()
}

func (tc *trackedConn) isHTTP2Connection() bool {
	tc.mu.Lock()
	isHTTP2 := tc.isHTTP2
	tc.mu.Unlock()
	return isHTTP2
}

func (tc *trackedConn) Read(p []byte) (int, error) {
	n, err := tc.conn.Read(p)
	if n > 0 {
		tc.mu.Lock()
		if !tc.prefaceDone {
			need := len(http2ClientPreface) - len(tc.prefaceBuf)
			take := min(need, n)
			tc.prefaceBuf = append(tc.prefaceBuf, p[:take]...)
			if len(tc.prefaceBuf) == len(http2ClientPreface) {
				tc.isHTTP2 = string(tc.prefaceBuf) == http2ClientPreface
				tc.prefaceDone = true
				tc.prefaceBuf = nil
			}
		}
		tc.mu.Unlock()
	}
	return n, err
}

func (tc *trackedConn) Write(p []byte) (int, error) {
	if tc.closed.Load() {
		return 0, net.ErrClosed
	}
	if tc.writeShut.Load() {
		// Swallow post-CloseWrite writes so the HTTP/2 serve loop keeps
		// draining client frames until peer EOF instead of calling Close() and
		// triggering a Linux TCP RST.
		return len(p), nil
	}
	if len(p) == 0 {
		return tc.conn.Write(p)
	}
	if tc.onBeforeWrite != nil {
		tc.onBeforeWrite(p)
	}
	if !tc.tcpCloseArmed.Load() || !tc.isHTTP2Connection() {
		n, err := tc.conn.Write(p)
		if n > 0 {
			tc.mu.Lock()
			if tc.isHTTP2 {
				tc.scanner.advance(p[:n])
			}
			tc.mu.Unlock()
		}
		return n, err
	}

	tc.mu.Lock()
	chunks, sawInternalRST := tc.scanner.scan(p)
	tc.mu.Unlock()
	if len(chunks) > 0 {
		bufs := net.Buffers(chunks)
		if n, err := bufs.WriteTo(tc.conn); err != nil {
			return int(min(n, int64(len(p)))), err
		}
	}
	if sawInternalRST {
		if err := tc.shutdownWriteOnce(); err != nil {
			return 0, err
		}
	}
	return len(p), nil
}

func (tc *trackedConn) setReadDeadlineGrace() error {
	grace := cmp.Or(tc.peerGrace, tcpClosePeerGrace)
	if err := tc.conn.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(grace))); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

func (tc *trackedConn) shutdownWriteOnce() error {
	if tc.writeShut.Swap(true) {
		if tc.closed.Load() {
			return net.ErrClosed
		}
		return nil
	}
	if err := tc.conn.CloseWrite(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return tc.setReadDeadlineGrace()
}

func (tc *trackedConn) Close() error {
	tc.closed.Store(true)
	tc.writeShut.Store(true)
	return tc.conn.Close()
}

func (tc *trackedConn) LocalAddr() net.Addr                { return tc.conn.LocalAddr() }
func (tc *trackedConn) RemoteAddr() net.Addr               { return tc.conn.RemoteAddr() }
func (tc *trackedConn) SetDeadline(t time.Time) error      { return tc.conn.SetDeadline(t) }
func (tc *trackedConn) SetReadDeadline(t time.Time) error  { return tc.conn.SetReadDeadline(t) }
func (tc *trackedConn) SetWriteDeadline(t time.Time) error { return tc.conn.SetWriteDeadline(t) }
