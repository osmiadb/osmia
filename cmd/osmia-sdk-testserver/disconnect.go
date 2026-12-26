package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

const (
	http2ClientPreface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
	h2FrameHeaderLen   = 9
	h2FrameTypeData    = 0x00
	h2FlagPadded       = 0x08
	envHeaderLen       = 5
	envFlagCompressed  = 0x01
	tcpCloseFlushGrace = 5 * time.Second
	tcpClosePeerGrace  = 5 * time.Second
)

type trackedListener struct {
	*net.TCPListener
}

func (l trackedListener) Accept() (net.Conn, error) {
	c, err := l.AcceptTCP()
	if err != nil {
		return nil, err
	}
	return newTrackedConn(c), nil
}

type flushWaiter struct {
	want proto.Message
	done chan struct{}
	ok   bool
}

func newFlushWaiter(msg proto.Message) *flushWaiter {
	return &flushWaiter{
		want: proto.Clone(msg),
		done: make(chan struct{}),
	}
}

func (w *flushWaiter) match(raw []byte) bool {
	if w.ok {
		return true
	}
	got := w.want.ProtoReflect().New().Interface()
	if err := proto.Unmarshal(raw, got); err != nil {
		return false
	}
	if !proto.Equal(got, w.want) {
		return false
	}
	w.ok = true
	close(w.done)
	return true
}

type envAccum struct {
	hdr    [envHeaderLen]byte
	hdrLen int
	flag   byte
	rem    uint32
	body   []byte
	skip   bool
}

func (a *envAccum) feed(data []byte, onEnvelope func(flag byte, body []byte)) {
	for len(data) > 0 {
		if a.hdrLen < envHeaderLen {
			take := min(envHeaderLen-a.hdrLen, len(data))
			copy(a.hdr[a.hdrLen:], data[:take])
			a.hdrLen += take
			data = data[take:]
			if a.hdrLen < envHeaderLen {
				continue
			}
			a.flag = a.hdr[0]
			a.rem = binary.BigEndian.Uint32(a.hdr[1:5])
			a.skip = a.rem > readMaxBytes
			if !a.skip {
				a.body = make([]byte, 0, min(a.rem, 4096))
			} else {
				a.body = nil
			}
			if a.rem == 0 {
				body := a.body
				flag := a.flag
				a.hdrLen = 0
				a.body = nil
				onEnvelope(flag, body)
			}
			continue
		}
		take := min(a.rem, uint32(len(data)))
		if !a.skip {
			a.body = append(a.body, data[:take]...)
		}
		data = data[take:]
		a.rem -= take
		if a.rem == 0 {
			body := a.body
			flag := a.flag
			skip := a.skip
			a.hdrLen = 0
			a.body = nil
			a.skip = false
			if !skip {
				onEnvelope(flag, body)
			}
		}
	}
}

func decodeEnvelopeBody(flag byte, body []byte) ([]byte, bool) {
	if flag == 0 {
		return body, true
	}
	if flag != envFlagCompressed {
		return nil, false
	}
	gr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, false
	}
	raw, readErr := io.ReadAll(io.LimitReader(gr, readMaxBytes+1))
	closeErr := gr.Close()
	if readErr != nil || closeErr != nil || len(raw) > readMaxBytes {
		return nil, false
	}
	return raw, true
}

type h2ParseState uint8

const (
	h2ParseHeader h2ParseState = iota
	h2ParsePadLen
	h2ParseData
	h2ParseSkip
)

// h2DataParser tracks HTTP/2 outbound frame boundaries on the server side so
// flush waiters only inspect DATA frame payloads.
type h2DataParser struct {
	state    h2ParseState
	hdr      [h2FrameHeaderLen]byte
	hdrLen   int
	ftype    byte
	flags    byte
	streamID uint32
	frameRem uint32
	dataRem  uint32
	skipRem  uint32
}

func (p *h2DataParser) feed(buf []byte, onData func(streamID uint32, data []byte)) {
	for len(buf) > 0 {
		switch p.state {
		case h2ParseHeader:
			take := min(h2FrameHeaderLen-p.hdrLen, len(buf))
			copy(p.hdr[p.hdrLen:], buf[:take])
			p.hdrLen += take
			buf = buf[take:]
			if p.hdrLen < h2FrameHeaderLen {
				continue
			}
			p.hdrLen = 0
			p.frameRem = uint32(p.hdr[0])<<16 | uint32(p.hdr[1])<<8 | uint32(p.hdr[2])
			p.ftype = p.hdr[3]
			p.flags = p.hdr[4]
			p.streamID = binary.BigEndian.Uint32(p.hdr[5:9]) & 0x7fffffff
			if p.frameRem == 0 {
				continue
			}
			if p.ftype != h2FrameTypeData {
				p.skipRem = p.frameRem
				p.state = h2ParseSkip
				continue
			}
			if p.flags&h2FlagPadded != 0 {
				p.state = h2ParsePadLen
				continue
			}
			p.dataRem = p.frameRem
			p.state = h2ParseData
		case h2ParsePadLen:
			padLen := uint32(buf[0])
			buf = buf[1:]
			rem := p.frameRem - 1
			if padLen >= rem {
				p.skipRem = rem
				p.state = h2ParseSkip
				continue
			}
			p.dataRem = rem - padLen
			p.skipRem = padLen
			p.state = h2ParseData
		case h2ParseData:
			take := min(p.dataRem, uint32(len(buf)))
			if onData != nil && take > 0 {
				onData(p.streamID, buf[:take])
			}
			buf = buf[take:]
			p.dataRem -= take
			if p.dataRem == 0 {
				if p.skipRem > 0 {
					p.state = h2ParseSkip
				} else {
					p.state = h2ParseHeader
				}
			}
		case h2ParseSkip:
			take := min(p.skipRem, uint32(len(buf)))
			buf = buf[take:]
			p.skipRem -= take
			if p.skipRem == 0 {
				p.state = h2ParseHeader
			}
		}
	}
}

type trackedConn struct {
	conn *net.TCPConn

	mu          sync.Mutex
	prefaceDone bool
	prefaceBuf  []byte
	isHTTP2     bool
	parser      h2DataParser
	accums      map[uint32]*envAccum
	waiters     []*flushWaiter
	writeShut   bool
	closed      bool

	peerOnce sync.Once
	peerDone chan struct{}
}

func newTrackedConn(c *net.TCPConn) *trackedConn {
	return &trackedConn{
		conn:     c,
		peerDone: make(chan struct{}),
	}
}

func (tc *trackedConn) markPeerDone() {
	tc.peerOnce.Do(func() {
		close(tc.peerDone)
	})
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
	if err != nil {
		tc.markPeerDone()
	}
	return n, err
}

func (tc *trackedConn) Write(p []byte) (int, error) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	if tc.writeShut {
		if tc.closed {
			return 0, net.ErrClosed
		}
		// Swallow post-CloseWrite HTTP/2 control frames (such as RST_STREAM
		// emitted when a handler panics with http.ErrAbortHandler) so the
		// HTTP/2 serve loop keeps draining unread client frames until FIN
		// instead of calling Close() and triggering a Linux TCP RST.
		return len(p), nil
	}
	n, err := tc.conn.Write(p)
	if n > 0 && tc.isHTTP2 {
		if len(tc.waiters) > 0 {
			tc.parser.feed(p[:n], tc.onDataLocked)
		} else {
			tc.parser.feed(p[:n], nil)
		}
	}
	return n, err
}

func (tc *trackedConn) onDataLocked(streamID uint32, data []byte) {
	if tc.accums == nil {
		tc.accums = map[uint32]*envAccum{}
	}
	acc := tc.accums[streamID]
	if acc == nil {
		acc = &envAccum{}
		tc.accums[streamID] = acc
	}
	acc.feed(data, func(flag byte, body []byte) {
		raw, ok := decodeEnvelopeBody(flag, body)
		if !ok {
			return
		}
		for i, w := range tc.waiters {
			if w.match(raw) {
				tc.waiters = append(tc.waiters[:i], tc.waiters[i+1:]...)
				break
			}
		}
		if len(tc.waiters) == 0 {
			clear(tc.accums)
		}
	})
}

func (tc *trackedConn) Close() error {
	tc.mu.Lock()
	tc.closed = true
	tc.writeShut = true
	clear(tc.waiters)
	tc.waiters = nil
	clear(tc.accums)
	tc.mu.Unlock()
	tc.markPeerDone()
	return tc.conn.Close()
}

func (tc *trackedConn) LocalAddr() net.Addr                { return tc.conn.LocalAddr() }
func (tc *trackedConn) RemoteAddr() net.Addr               { return tc.conn.RemoteAddr() }
func (tc *trackedConn) SetDeadline(t time.Time) error      { return tc.conn.SetDeadline(t) }
func (tc *trackedConn) SetReadDeadline(t time.Time) error  { return tc.conn.SetReadDeadline(t) }
func (tc *trackedConn) SetWriteDeadline(t time.Time) error { return tc.conn.SetWriteDeadline(t) }

func (tc *trackedConn) registerFrameWaiter(msg proto.Message) (*flushWaiter, error) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	if !tc.isHTTP2 || tc.writeShut || tc.closed {
		return nil, nil
	}
	w := newFlushWaiter(msg)
	tc.waiters = append(tc.waiters, w)
	return w, nil
}

func (tc *trackedConn) removeWaiter(target *flushWaiter) {
	if target == nil {
		return
	}
	tc.mu.Lock()
	defer tc.mu.Unlock()
	dst := tc.waiters[:0]
	for _, w := range tc.waiters {
		if w != target {
			dst = append(dst, w)
		}
	}
	clear(tc.waiters[len(dst):])
	tc.waiters = dst
	if len(tc.waiters) == 0 {
		clear(tc.accums)
	}
}

func (tc *trackedConn) waitFramesFlushed(ctx context.Context, waiters []*flushWaiter) error {
	for _, w := range waiters {
		if w == nil {
			continue
		}
		timer := clock.NewElapsedTimer(tcpCloseFlushGrace)
		select {
		case <-w.done:
			timer.Stop()
		case <-tc.peerDone:
			timer.Stop()
			tc.removeWaiter(w)
		case <-ctx.Done():
			timer.Stop()
			tc.removeWaiter(w)
			return ctx.Err()
		case <-timer.C():
			tc.removeWaiter(w)
			return errors.New("timed out waiting for HTTP/2 frame flush before TCP close")
		}
	}
	return nil
}

// gracefulTCPClose shuts down the write half after all pending HTTP/2 DATA
// frames have been written to the socket, then waits for the peer to finish
// reading and close its side before closing the file descriptor. Sending an
// ordered FIN and draining until peer EOF avoids both truncating Go's buffered
// HTTP/2 writer and triggering a Linux TCP RST on unread client control frames.
func (tc *trackedConn) gracefulTCPClose(ctx context.Context, waiters []*flushWaiter) error {
	if err := tc.waitFramesFlushed(ctx, waiters); err != nil {
		return err
	}
	tc.mu.Lock()
	isHTTP2 := tc.isHTTP2
	alreadyClosed := tc.closed
	var cwErr error
	if !tc.writeShut {
		tc.writeShut = true
		cwErr = tc.conn.CloseWrite()
	}
	tc.mu.Unlock()
	if cwErr != nil && !errors.Is(cwErr, net.ErrClosed) {
		return cwErr
	}
	if isHTTP2 && !alreadyClosed {
		timer := clock.NewElapsedTimer(tcpClosePeerGrace)
		select {
		case <-tc.peerDone:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C():
		}
	}
	if err := tc.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}
