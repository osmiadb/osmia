package main

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	http2ClientPreface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
	h2FrameHeaderLen   = 9
	h2FrameTypeData    = 0x00
	h2FlagPadded       = 0x08
	tcpCloseFlushGrace = 5 * time.Second
	tcpClosePeerGrace  = 5 * time.Second
)

type dataByteCount uint64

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

type dataFlushWaiter struct {
	target dataByteCount
	done   chan struct{}
}

type h2ParseState uint8

const (
	h2ParseHeader h2ParseState = iota
	h2ParsePadLen
	h2ParseData
	h2ParseSkip
)

// h2DataParser tracks outbound HTTP/2 frame boundaries and strips optional
// padding so trackedConn counts exact HTTP/2 DATA payload bytes written to the
// underlying socket.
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

// trackedConn wraps a TCP connection for ordered HTTP/2 TCP_CLOSE handling.
//
// Lock discipline:
//   - mu guards only in-memory fields and is never held across socket I/O
//     (Read, Write, CloseWrite, or Close).
//   - Close sets closed and writeShut and closes the raw socket before taking
//     mu so a blocked Read or Write unblocks immediately.
//
// FIFO flush-tracking invariant:
//   - Every stream writes response bytes through countingResponseWriter, which
//     adds len(p) to enqueuedDataBytes before calling ResponseWriter.Write
//     (and subtracts len(p)-n if a write is short).
//   - Go's HTTP/2 server appends flushed DATA frames from all streams into a
//     single connection-wide FIFO writer before calling trackedConn.Write.
//   - Therefore, once a stream's send calls return, snapshotting
//     enqueuedDataBytes yields a target that includes this stream's bytes and
//     every stream whose DATA bytes can reach trackedConn.Write ahead of it;
//     flushedDataBytes >= target cannot complete prematurely from another
//     stream's frame.
type trackedConn struct {
	conn *net.TCPConn

	writeShut atomic.Bool
	closed    atomic.Bool

	mu                sync.Mutex
	prefaceDone       bool
	prefaceBuf        []byte
	isHTTP2           bool
	parser            h2DataParser
	enqueuedDataBytes dataByteCount
	flushedDataBytes  dataByteCount
	waiters           []*dataFlushWaiter

	peerDone     chan struct{}
	markPeerDone func()
}

func newTrackedConn(c *net.TCPConn) *trackedConn {
	peerDone := make(chan struct{})
	return &trackedConn{
		conn:     c,
		peerDone: peerDone,
		markPeerDone: sync.OnceFunc(func() {
			close(peerDone)
		}),
	}
}

func (tc *trackedConn) addEnqueuedData(n dataByteCount) {
	tc.mu.Lock()
	tc.enqueuedDataBytes += n
	tc.mu.Unlock()
}

func (tc *trackedConn) subEnqueuedData(n dataByteCount) {
	tc.mu.Lock()
	tc.enqueuedDataBytes -= min(n, tc.enqueuedDataBytes)
	tc.mu.Unlock()
}

func (tc *trackedConn) enqueuedData() dataByteCount {
	tc.mu.Lock()
	n := tc.enqueuedDataBytes
	tc.mu.Unlock()
	return n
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
	if tc.closed.Load() {
		return 0, net.ErrClosed
	}
	if tc.writeShut.Load() {
		// Swallow post-CloseWrite HTTP/2 control frames (such as RST_STREAM
		// emitted when a handler panics with http.ErrAbortHandler) so the
		// HTTP/2 serve loop keeps draining unread client frames until FIN
		// instead of calling Close() and triggering a Linux TCP RST.
		return len(p), nil
	}
	n, err := tc.conn.Write(p)
	if err != nil && tc.writeShut.Load() && !tc.closed.Load() {
		return len(p), nil
	}
	if n > 0 {
		tc.mu.Lock()
		if tc.isHTTP2 {
			tc.parser.feed(p[:n], func(_ uint32, data []byte) {
				tc.flushedDataBytes += dataByteCount(len(data))
			})
			tc.wakeWaitersLocked()
		}
		tc.mu.Unlock()
	}
	return n, err
}

func (tc *trackedConn) wakeWaitersLocked() {
	dst := tc.waiters[:0]
	for _, w := range tc.waiters {
		if tc.flushedDataBytes >= w.target {
			close(w.done)
		} else {
			dst = append(dst, w)
		}
	}
	clear(tc.waiters[len(dst):])
	tc.waiters = dst
}

func (tc *trackedConn) Close() error {
	tc.closed.Store(true)
	tc.writeShut.Store(true)
	err := tc.conn.Close()
	tc.markPeerDone()
	tc.mu.Lock()
	clear(tc.waiters)
	tc.waiters = nil
	tc.mu.Unlock()
	return err
}

func (tc *trackedConn) LocalAddr() net.Addr                { return tc.conn.LocalAddr() }
func (tc *trackedConn) RemoteAddr() net.Addr               { return tc.conn.RemoteAddr() }
func (tc *trackedConn) SetDeadline(t time.Time) error      { return tc.conn.SetDeadline(t) }
func (tc *trackedConn) SetReadDeadline(t time.Time) error  { return tc.conn.SetReadDeadline(t) }
func (tc *trackedConn) SetWriteDeadline(t time.Time) error { return tc.conn.SetWriteDeadline(t) }

func (tc *trackedConn) removeWaiter(target *dataFlushWaiter) {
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
}

func (tc *trackedConn) waitDataFlushed(ctx context.Context, target dataByteCount) error {
	tc.mu.Lock()
	if !tc.isHTTP2 || tc.flushedDataBytes >= target || tc.closed.Load() {
		tc.mu.Unlock()
		return nil
	}
	w := &dataFlushWaiter{
		target: target,
		done:   make(chan struct{}),
	}
	tc.waiters = append(tc.waiters, w)
	tc.mu.Unlock()

	timer := clock.NewElapsedTimer(tcpCloseFlushGrace)
	select {
	case <-w.done:
		timer.Stop()
		return nil
	case <-tc.peerDone:
		timer.Stop()
		tc.removeWaiter(w)
		return nil
	case <-ctx.Done():
		timer.Stop()
		tc.removeWaiter(w)
		return ctx.Err()
	case <-timer.C():
		tc.removeWaiter(w)
		return errors.New("timed out waiting for HTTP/2 DATA flush before TCP close")
	}
}

// gracefulTCPClose shuts down the write half after all queued HTTP/2 DATA
// payload bytes up to target have been written to the socket, then waits for
// the peer to finish reading and close its side before closing the file
// descriptor. Sending an ordered FIN and draining until peer EOF avoids both
// truncating Go's buffered HTTP/2 writer and triggering a Linux TCP RST on
// unread client control frames.
func (tc *trackedConn) gracefulTCPClose(ctx context.Context, target opt.Val[dataByteCount]) error {
	if want, ok := target.Get(); ok {
		if err := tc.waitDataFlushed(ctx, want); err != nil {
			return err
		}
	}
	alreadyShut := tc.writeShut.Swap(true)
	if !alreadyShut {
		if err := tc.conn.CloseWrite(); err != nil && !errors.Is(err, net.ErrClosed) {
			return err
		}
	}
	tc.mu.Lock()
	isHTTP2 := tc.isHTTP2
	tc.mu.Unlock()
	if isHTTP2 && !tc.closed.Load() {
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
