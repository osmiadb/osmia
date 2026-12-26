// Package journalroom waits for room in the Journal gate without holding
// Journal or caller locks across the wait.
//
// Invariants:
//   - Append captures Signals.DiskChanged before each try call, and Wait checks
//     Signals.TermDone, ctx.Err(), and Signals.CheckDiskFull before blocking
//     so a DISK_FULL transition, cancel, or term end racing with try cannot be
//     missed.
//   - A DISK_FULL transition for an allowed operation re-captures DiskChanged
//     and continues waiting for Opened without issuing an extra append attempt.
//   - Append returns at most wakeups + 1 calls to try, where wakeups counts
//     times Opened closed while ctx and the term stayed active.
package journalroom

import (
	"context"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// Signals supplies the leadership and disk-admission signals observed while
// waiting for a full Journal gate to open.
type Signals struct {
	// TermDone closes when the leader term ends. A nil channel never closes.
	TermDone <-chan struct{}
	// DiskChanged returns a channel that closes on the next DISK_FULL
	// transition. It is called before each append attempt and after each
	// disk-change wake-up for an allowed write. Nil disables disk-change
	// wake-ups.
	DiskChanged func() <-chan struct{}
	// CheckDiskFull reports whether the write must fail immediately with
	// DISK_FULL. Nil disables disk-full rejection.
	CheckDiskFull func() error
}

// Ticket holds the disk-change signal captured before a non-blocking append
// attempt so a DISK_FULL transition racing with the attempt cannot be missed.
type Ticket struct {
	diskChanged <-chan struct{}
}

// Capture returns a Ticket holding sig.DiskChanged() when configured. Call it
// before invoking a non-blocking append attempt.
func Capture(sig Signals) Ticket {
	if sig.DiskChanged == nil {
		return Ticket{}
	}
	return Ticket{diskChanged: sig.DiskChanged()}
}

// Append calls try until it accepts an entry or fails. When try returns
// logentry.Full, Append waits in Wait until room may be available and then
// retries. DiskChanged is captured before each try call. Append does not
// check TermDone before calling try, so callers whose Journal accepts entries
// without waiting keep their StopWaiting semantics while gated waits end
// immediately with LEADER_UNAVAILABLE.
func Append(ctx context.Context, sig Signals, try func(context.Context) (logentry.Appended, error)) (logentry.Accepted, error) {
	for {
		if err := ctx.Err(); err != nil {
			return logentry.Accepted{}, err
		}
		ticket := Capture(sig)
		res, err := try(ctx)
		if err != nil {
			return logentry.Accepted{}, err
		}
		switch v := res.(type) {
		case logentry.Accepted:
			return v, nil
		case logentry.Full:
			if err := Wait(ctx, sig, v.Opened, ticket); err != nil {
				return logentry.Accepted{}, err
			}
		default:
			return logentry.Accepted{}, fmt.Errorf("append an entry: unexpected journal append result %T", res)
		}
	}
}

// Wait blocks until opened closes, ctx ends, sig.TermDone closes, or
// sig.CheckDiskFull returns a non-nil error. Pass the Ticket captured via
// Capture before the append attempt that returned Full.
func Wait(ctx context.Context, sig Signals, opened <-chan struct{}, ticket Ticket) error {
	if opened == nil {
		return fmt.Errorf("wait for room in the journal: full gate returned a nil channel")
	}
	diskChanged := ticket.diskChanged
	if diskChanged == nil && sig.DiskChanged != nil {
		diskChanged = sig.DiskChanged()
	}
	for {
		if err := termError(sig.TermDone); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if sig.CheckDiskFull != nil {
			if err := sig.CheckDiskFull(); err != nil {
				return err
			}
		}
		//detcheck:allow waits for Journal gate room, context cancellation, term end, or disk-full transition
		select {
		case <-opened:
			if err := termError(sig.TermDone); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if sig.CheckDiskFull != nil {
				if err := sig.CheckDiskFull(); err != nil {
					return err
				}
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-sig.TermDone:
			return leaderEndedErr()
		case <-diskChanged:
			diskChanged = Capture(sig).diskChanged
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
