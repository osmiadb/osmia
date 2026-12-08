package nilchannel

import (
	"context"
	"errors"
	"testing"
	"time"
)

// collect runs l until the collector has every committed entry.
//
// The goroutine of Run sets c.reached to nil when it closes the channel. The
// select reads c.reached without the lock. When it reads nil, the first case
// never gets ready, and collect waits until the time limit.
func collect(t *testing.T, l *log) error {
	c := &collector{target: l.committed, reached: make(chan struct{})}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second) // want `gives no context a time limit`
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx, c) }() // want `starts no goroutine`
	select {                              // want `no select with two or more channel cases`
	case <-c.reached:
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			return err
		}
	case err := <-done:
		return err
	}
	return nil
}

func TestCollect(t *testing.T) {
	if err := collect(t, &log{committed: 3}); err != nil {
		t.Fatal(err)
	}
}
