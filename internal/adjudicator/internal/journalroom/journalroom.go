// Package journalroom waits for room in the Journal gate without holding
// Journal or caller locks across the wait.
//
// Invariants:
//   - Wait captures Signals.DiskChanged before checking Signals.TermDone,
//     ctx.Err(), and Signals.CheckDiskFull and before blocking so a DISK_FULL
//     transition, cancel, or term end racing with try or CheckDiskFull cannot
//     be missed.
//   - A DISK_FULL transition for an allowed operation re-captures DiskChanged
//     and continues waiting for Opened without issuing an extra append attempt.
//   - Append returns at most wakeups + 1 calls to try, where wakeups counts
//     times Opened closed while ctx and the term stayed active.
package journalroom

import (
	"context"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// Signals supplies the leadership, disk-admission, and clock signals observed
// while waiting for a full Journal gate to open.
type Signals struct {
	// TermDone closes when the leader term ends. A nil channel never closes.
	TermDone <-chan struct{}
	// DiskChanged returns a channel that closes on the next DISK_FULL
	// transition. Wait calls it before checking CheckDiskFull and after each
	// disk-change wake-up for an allowed write. Nil disables disk-change
	// wake-ups.
	DiskChanged func() <-chan struct{}
	// CheckDiskFull reports whether the write must fail immediately with
	// DISK_FULL. Nil disables disk-full rejection.
	CheckDiskFull func() error
	// Now returns the current clock reading used to measure wait duration.
	// Nil disables wait timing (returned duration is 0).
	Now func() time.Time
}

func captureDiskChanged(sig Signals) <-chan struct{} {
	if sig.DiskChanged == nil {
		return nil
	}
	return sig.DiskChanged()
}

// Append calls try until it accepts an entry or fails. When try returns
// logentry.Full, Append waits in Wait until room may be available and then
// retries, returning the total time spent waiting. Append does not check
// TermDone before calling try, so callers whose Journal accepts entries
// without waiting keep their StopWaiting semantics while gated waits end
// immediately with LEADER_UNAVAILABLE.
func Append(ctx context.Context, sig Signals, try func(context.Context) (logentry.Appended, error)) (logentry.Accepted, time.Duration, error) {
	var waited time.Duration
	for {
		if err := ctx.Err(); err != nil {
			return logentry.Accepted{}, waited, err
		}
		res, err := try(ctx)
		if err != nil {
			return logentry.Accepted{}, waited, err
		}
		switch v := res.(type) {
		case logentry.Accepted:
			return v, waited, nil
		case logentry.Full:
			d, err := Wait(ctx, sig, v.Opened)
			waited += d
			if err != nil {
				return logentry.Accepted{}, waited, err
			}
		default:
			return logentry.Accepted{}, waited, fmt.Errorf("append an entry: unexpected journal append result %T", res)
		}
	}
}

// Wait blocks until opened closes, ctx ends, sig.TermDone closes, or
// sig.CheckDiskFull returns a non-nil error, returning the elapsed wait
// duration when sig.Now is non-nil.
func Wait(ctx context.Context, sig Signals, opened <-chan struct{}) (waited time.Duration, err error) {
	if opened == nil {
		return 0, fmt.Errorf("wait for room in the journal: full gate returned a nil channel")
	}
	if sig.Now != nil {
		start := sig.Now()
		defer func() {
			if d := sig.Now().Sub(start); d > 0 {
				waited = d
			}
		}()
	}
	diskChanged := captureDiskChanged(sig)
	for {
		if err := termError(sig.TermDone); err != nil {
			return 0, err
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if sig.CheckDiskFull != nil {
			if err := sig.CheckDiskFull(); err != nil {
				return 0, err
			}
		}
		//detcheck:allow waits for Journal gate room, context cancellation, term end, or disk-full transition
		select {
		case <-opened:
			if err := termError(sig.TermDone); err != nil {
				return 0, err
			}
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			if sig.CheckDiskFull != nil {
				if err := sig.CheckDiskFull(); err != nil {
					return 0, err
				}
			}
			return 0, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-sig.TermDone:
			return 0, leaderEndedErr()
		case <-diskChanged:
			diskChanged = captureDiskChanged(sig)
		}
	}
}

func termError(termDone <-chan struct{}) error {
	if termDone == nil {
		return nil
	}
	select {
	case <-termDone:
		return leaderEndedErr()
	default:
		return nil
	}
}

func leaderEndedErr() error {
	return dberr.New(reasons.LeaderUnavailable, "the term of the leader ended while waiting for room in the journal, so the transaction did not commit")
}
