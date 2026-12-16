// Package adjtest provides deterministic interleaving controls for Adjudicator
// package tests. It pauses tagged Commit workers at Window W1 (after preload
// finishes and before taking serial) and Window W2 (after decide returns
// retry=true and releases serial), letting tests interleave concurrent commits
// or Alone runs that advance cache floors before resuming.
package adjtest

import (
	"context"
	"sync"

	"github.com/osmiadb/osmia/internal/commitrequest"
)

// Window identifies a deterministic pause point inside Adjudicator.Commit.
type Window uint8

const (
	// WindowW1 pauses right after preload finishes and before taking serial.
	WindowW1 Window = iota + 1
	// WindowW2 pauses right after decide returns retry=true (including after
	// promoteDue or detachDropped appended WAL entries) and releases serial.
	WindowW2
)

type workerKey struct{}

type gateKey struct {
	worker string
	win    Window
}

// Pause is an armed pause point for one worker at one Window.
type Pause struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

// Entered returns a channel that closes when the worker reaches the armed Window.
func (p *Pause) Entered() <-chan struct{} { return p.entered }

// Release unblocks the paused worker. It is safe to call more than once.
func (p *Pause) Release() {
	p.once.Do(func() { close(p.release) })
}

// WindowController coordinates deterministic pauses for tagged Commit workers.
type WindowController struct {
	mu     sync.Mutex
	gates  map[gateKey][]*Pause
	counts map[gateKey]int
}

// NewWindowController returns a new WindowController.
func NewWindowController() *WindowController {
	return &WindowController{
		gates:  map[gateKey][]*Pause{},
		counts: map[gateKey]int{},
	}
}

// Tag attaches workerID to ctx so the WindowController recognizes calls made
// by that worker.
func (c *WindowController) Tag(ctx context.Context, workerID string) context.Context {
	return context.WithValue(ctx, workerKey{}, workerID)
}

// Arm queues a Pause for the next time workerID reaches win. Multiple Arm calls
// for the same (workerID, win) fire in FIFO order.
func (c *WindowController) Arm(workerID string, win Window) *Pause {
	p := &Pause{entered: make(chan struct{}), release: make(chan struct{})}
	c.mu.Lock()
	defer c.mu.Unlock()
	k := gateKey{worker: workerID, win: win}
	c.gates[k] = append(c.gates[k], p)
	return p
}

// Count returns the number of times workerID passed through win.
func (c *WindowController) Count(workerID string, win Window) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[gateKey{worker: workerID, win: win}]
}

// AfterPreload is the hook invoked by Adjudicator.Commit at Window W1.
func (c *WindowController) AfterPreload(ctx context.Context) {
	c.hit(ctx, WindowW1)
}

// AfterRetry is the hook invoked by Adjudicator.Commit at Window W2.
func (c *WindowController) AfterRetry(ctx context.Context) {
	c.hit(ctx, WindowW2)
}

func (c *WindowController) hit(ctx context.Context, win Window) {
	worker, ok := ctx.Value(workerKey{}).(string)
	if !ok || worker == "" {
		return
	}
	k := gateKey{worker: worker, win: win}
	c.mu.Lock()
	c.counts[k]++
	q := c.gates[k]
	if len(q) == 0 {
		c.mu.Unlock()
		return
	}
	p := q[0]
	if len(q) == 1 {
		delete(c.gates, k)
	} else {
		c.gates[k] = q[1:]
	}
	c.mu.Unlock()

	close(p.entered)
	//detcheck:allow the gate holds the worker until the test releases it or ctx ends, and either end lets the worker go on
	select {
	case <-p.release:
	case <-ctx.Done():
	}
}

// PendingCommit represents a Commit call running in a background worker goroutine.
type PendingCommit struct {
	done chan struct{}
	ans  commitrequest.Answer
	err  error
}

// StartCommit launches fn in a goroutine with ctx tagged for workerID.
func (c *WindowController) StartCommit(ctx context.Context, workerID string, fn func(context.Context) (commitrequest.Answer, error)) *PendingCommit {
	p := &PendingCommit{done: make(chan struct{})}
	tagged := c.Tag(ctx, workerID)
	//detcheck:allow the commit runs beside the test, which waits for it with Done
	go func() {
		defer close(p.done)
		p.ans, p.err = fn(tagged)
	}()
	return p
}

// Done returns a channel closed when the commit finishes.
func (p *PendingCommit) Done() <-chan struct{} { return p.done }

// Wait blocks until the commit finishes and returns its Answer and error.
func (p *PendingCommit) Wait() (commitrequest.Answer, error) {
	<-p.done
	return p.ans, p.err
}
