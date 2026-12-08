package bothready

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// runTo runs l until the State Machine has the entries up to target.
//
// Run passes the entry after target at once, and returns the refusal of the
// State Machine. Then reached is closed and done has the error of Run. The
// select takes one of the two ready cases at random, so runTo reports at
// times that Run returned before the target, although the State Machine has
// every entry.
func runTo(ctx context.Context, l *log, target int) error {
	s := &tracked{target: target, reached: make(chan struct{})}
	reached := s.reached
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second) // want `gives no context a time limit`
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx, s) }() // want `starts no goroutine`
	select {                              // want `no select with two or more channel cases`
	case <-reached:
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) && !errors.Is(err, errPastTarget) {
			return fmt.Errorf("Run returned after the state machine reached LSN %d: %w", target, err)
		}
	case err := <-done:
		return fmt.Errorf("Run returned before the state machine reached LSN %d: %w", target, err)
	}
	return nil
}

func TestRunTo(t *testing.T) {
	if err := runTo(t.Context(), &log{committed: 4}, 3); err != nil {
		t.Fatal(err)
	}
}
