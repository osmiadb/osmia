// Package nilchannel has a wait for a State Machine that reads a channel
// while another goroutine sets it to nil. The wait is in the test file.
package nilchannel

import (
	"context"
	"sync"
)

// collector is a State Machine that closes reached when it has the entries up
// to target.
type collector struct {
	mu      sync.Mutex
	target  int
	applied int
	reached chan struct{}
}

func (c *collector) Apply(lsn int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.applied = lsn
	if c.applied >= c.target && c.reached != nil {
		close(c.reached)
		c.reached = nil
	}
	return nil
}

// log is a Journal that passes its committed entries, and then waits for
// the end of its context.
type log struct{ committed int }

func (l *log) Run(ctx context.Context, c *collector) error {
	for lsn := 1; lsn <= l.committed; lsn++ {
		if err := c.Apply(lsn); err != nil {
			return err
		}
	}
	<-ctx.Done()
	return ctx.Err()
}
