// Package pipelistener provides an in-memory net.Listener backed by net.Pipe
// connections for tests.
//
// Invariants:
//   - mu guards closed and queue; cond is bound to mu so state changes and
//     waiter wake-ups share one lock without a missed-wakeup window.
//   - Dial appends a server end and calls cond.Signal while holding mu.
//   - Accept waits on cond while open and queue is empty, then pops FIFO or
//     returns net.ErrClosed once closed is true.
//   - Close sets closed, detaches queue, calls cond.Broadcast while holding mu,
//     and closes the detached server ends after releasing mu.
//   - Every queued server connection is handed to either Accept or Close once.
//   - Use New to create a Listener; the zero value does not bind cond to mu.
package pipelistener

import (
	"context"
	"errors"
	"net"
	"sync"
)

var _ net.Listener = (*Listener)(nil)

// Listener is a close-safe in-memory net.Listener backed by net.Pipe.
type Listener struct {
	mu     sync.Mutex
	cond   sync.Cond
	closed bool
	queue  []net.Conn
}

// New returns an open Listener ready for Dial and Accept.
func New() *Listener {
	l := &Listener{}
	l.cond.L = &l.mu
	return l
}

// Dial creates a connected net.Pipe pair, queues the server end for Accept,
// and returns the client end. It returns ctx.Err() if ctx is already done,
// or net.ErrClosed if the listener is closed.
func (l *Listener) Dial(ctx context.Context) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil, net.ErrClosed
	}
	client, srv := net.Pipe()
	l.queue = append(l.queue, srv)
	l.cond.Signal()
	l.mu.Unlock()
	return client, nil
}

// Accept waits for and returns the next queued server connection in FIFO
// order, or returns net.ErrClosed once Close has run.
func (l *Listener) Accept() (net.Conn, error) {
	l.mu.Lock()
	for !l.closed && len(l.queue) == 0 {
		l.cond.Wait()
	}
	if l.closed {
		l.mu.Unlock()
		return nil, net.ErrClosed
	}
	conn := l.queue[0]
	l.queue[0] = nil
	l.queue = l.queue[1:]
	if len(l.queue) == 0 {
		l.queue = nil
	}
	l.mu.Unlock()
	return conn, nil
}

// Close marks the listener closed, wakes all waiting Accept calls, and closes
// every server connection that Accept has not taken. Connections already
// returned by Accept remain open. Calling Close again returns nil.
func (l *Listener) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	queued := l.queue
	l.queue = nil
	l.cond.Broadcast()
	l.mu.Unlock()

	var errs []error
	for _, conn := range queued {
		if err := conn.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Addr returns the listener's synthetic in-memory address.
func (l *Listener) Addr() net.Addr { return addr{} }

type addr struct{}

func (addr) Network() string { return "pipe" }
func (addr) String() string  { return "127.0.0.1:0" }
