package journalroom

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func wantReason(t *testing.T, err error, want reasons.Error) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != want {
		t.Fatalf("err = %v, want reason %v", err, want)
	}
}

func diskFullErr() error {
	return dberr.New(reasons.DiskFull, "disk is full")
}

// Wake-up 1: Opened closed by Gate.Free retries Append and succeeds.
func TestAppendWakesOnGateFreeAndBoundsRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		opened := make(chan struct{})
		fullCount := 2
		attempts := 0
		wakeups := 0
		wantTicket := logentry.NewTicket(1, 7)

		w := testworkers.Start(1, func(int) error {
			acc, _, err := Append(t.Context(), Signals{}, func(context.Context) (logentry.Appended, error) {
				mu.Lock()
				attempts++
				if fullCount > 0 {
					fullCount--
					ch := opened
					mu.Unlock()
					return logentry.Full{Opened: ch}, nil
				}
				mu.Unlock()
				return logentry.Accepted{Ticket: wantTicket}, nil
			})
			if err != nil {
				return err
			}
			if acc.Ticket != wantTicket {
				t.Errorf("ticket = %+v, want %+v", acc.Ticket, wantTicket)
			}
			return nil
		})

		for range 2 {
			synctest.Wait()
			mu.Lock()
			prev := opened
			opened = make(chan struct{})
			mu.Unlock()
			wakeups++
			close(prev)
		}
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if attempts != wakeups+1 {
			t.Fatalf("attempts = %d, want %d (wakeups=%d + 1)", attempts, wakeups+1, wakeups)
		}
	})
}

// Wake-up 2: Opened closed by Gate.Close retries Append and returns the
// closed/broken log error immediately.
func TestAppendWakesOnGateCloseAndReturnsJournalError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logErr := errors.New("journal closed")
		opened := make(chan struct{})
		var closed atomic.Bool
		var attempts atomic.Int32

		errCh := make(chan error, 1)
		w := testworkers.Start(1, func(int) error {
			_, _, err := Append(t.Context(), Signals{}, func(context.Context) (logentry.Appended, error) {
				attempts.Add(1)
				if closed.Load() {
					return nil, logErr
				}
				return logentry.Full{Opened: opened}, nil
			})
			errCh <- err
			return nil
		})

		synctest.Wait()
		if len(errCh) != 0 {
			t.Fatalf("Append returned before gate closed: %v", <-errCh)
		}
		closed.Store(true)
		close(opened)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-errCh; !errors.Is(err, logErr) {
			t.Fatalf("Append err = %v, want %v", err, logErr)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("attempts = %d, want 2 (1 full + 1 wakeup retry)", got)
		}
	})
}

// Wake-up 3: ctx cancellation ends the wait immediately without retrying.
func TestAppendWakesOnContextCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		opened := make(chan struct{})
		var attempts atomic.Int32

		errCh := make(chan error, 1)
		w := testworkers.Start(1, func(int) error {
			_, _, err := Append(ctx, Signals{}, func(context.Context) (logentry.Appended, error) {
				attempts.Add(1)
				return logentry.Full{Opened: opened}, nil
			})
			errCh <- err
			return nil
		})

		synctest.Wait()
		if len(errCh) != 0 {
			t.Fatalf("Append returned before cancel: %v", <-errCh)
		}
		cancel()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-errCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("Append err = %v, want context.Canceled", err)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts = %d, want 1", got)
		}
	})
}

// Wake-up 4: term end returns LEADER_UNAVAILABLE immediately without retrying.
func TestAppendWakesOnTermEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		termDone := make(chan struct{})
		opened := make(chan struct{})
		var attempts atomic.Int32

		errCh := make(chan error, 1)
		w := testworkers.Start(1, func(int) error {
			_, _, err := Append(t.Context(), Signals{TermDone: termDone}, func(context.Context) (logentry.Appended, error) {
				attempts.Add(1)
				return logentry.Full{Opened: opened}, nil
			})
			errCh <- err
			return nil
		})

		synctest.Wait()
		if len(errCh) != 0 {
			t.Fatalf("Append returned before term end: %v", <-errCh)
		}
		close(termDone)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		wantReason(t, <-errCh, reasons.LeaderUnavailable)
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts = %d, want 1", got)
		}
	})
}

// Wake-up 5: DISK_FULL rejecting a write wakes immediately both while waiting
// in select and when the transition races between Append and select.
func TestAppendWakesOnDiskFullReject(t *testing.T) {
	t.Run("while_waiting", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var mu sync.Mutex
			full := false
			changed := make(chan struct{})
			opened := make(chan struct{})
			var attempts atomic.Int32

			sig := Signals{
				DiskChanged: func() <-chan struct{} {
					mu.Lock()
					ch := changed
					mu.Unlock()
					return ch
				},
				CheckDiskFull: func() error {
					mu.Lock()
					isFull := full
					mu.Unlock()
					if isFull {
						return diskFullErr()
					}
					return nil
				},
			}

			errCh := make(chan error, 1)
			w := testworkers.Start(1, func(int) error {
				_, _, err := Append(t.Context(), sig, func(context.Context) (logentry.Appended, error) {
					attempts.Add(1)
					return logentry.Full{Opened: opened}, nil
				})
				errCh <- err
				return nil
			})

			synctest.Wait()
			if len(errCh) != 0 {
				t.Fatalf("Append returned before DISK_FULL: %v", <-errCh)
			}
			mu.Lock()
			full = true
			close(changed)
			changed = make(chan struct{})
			mu.Unlock()

			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			wantReason(t, <-errCh, reasons.DiskFull)
			if got := attempts.Load(); got != 1 {
				t.Fatalf("attempts = %d, want 1", got)
			}
		})
	})

	t.Run("between_append_and_select", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var mu sync.Mutex
			full := false
			changed := make(chan struct{})
			opened := make(chan struct{})
			var attempts atomic.Int32

			flipFull := func() {
				mu.Lock()
				full = true
				close(changed)
				changed = make(chan struct{})
				mu.Unlock()
			}

			sig := Signals{
				DiskChanged: func() <-chan struct{} {
					mu.Lock()
					ch := changed
					mu.Unlock()
					return ch
				},
				CheckDiskFull: func() error {
					mu.Lock()
					isFull := full
					mu.Unlock()
					if isFull {
						return diskFullErr()
					}
					return nil
				},
			}

			// Flip DISK_FULL right inside try before returning Full: Wait
			// captures DiskChanged and re-checks CheckDiskFull before select,
			// so the transition cannot be lost.
			_, _, err := Append(t.Context(), sig, func(context.Context) (logentry.Appended, error) {
				attempts.Add(1)
				flipFull()
				return logentry.Full{Opened: opened}, nil
			})
			wantReason(t, err, reasons.DiskFull)
			if got := attempts.Load(); got != 1 {
				t.Fatalf("attempts = %d, want 1", got)
			}
		})
	})

	t.Run("between_check_and_select", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var mu sync.Mutex
			full := false
			changed := make(chan struct{})
			opened := make(chan struct{})
			var checks atomic.Int32
			var attempts atomic.Int32

			sig := Signals{
				DiskChanged: func() <-chan struct{} {
					mu.Lock()
					ch := changed
					mu.Unlock()
					return ch
				},
				CheckDiskFull: func() error {
					// Flip DISK_FULL immediately after the first check returns
					// nil, before select executes. Capturing DiskChanged after
					// CheckDiskFull would miss this transition and deadlock.
					n := checks.Add(1)
					mu.Lock()
					isFull := full
					if n == 1 {
						full = true
						close(changed)
						changed = make(chan struct{})
					}
					mu.Unlock()
					if isFull {
						return diskFullErr()
					}
					return nil
				},
			}

			_, _, err := Append(t.Context(), sig, func(context.Context) (logentry.Appended, error) {
				attempts.Add(1)
				return logentry.Full{Opened: opened}, nil
			})
			wantReason(t, err, reasons.DiskFull)
			if got := attempts.Load(); got != 1 {
				t.Fatalf("attempts = %d, want 1", got)
			}
			if got := checks.Load(); got != 2 {
				t.Fatalf("CheckDiskFull calls = %d, want 2", got)
			}
		})
	})
}

// Wake-up 6: DISK_FULL for an allowed op re-captures DiskChanged and keeps
// waiting for Opened without retrying Append until the gate frees.
func TestAppendAllowedOpContinuesWaitingAcrossDiskTransitions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		changed := make(chan struct{})
		opened := make(chan struct{})
		var gateOpen atomic.Bool
		var attempts atomic.Int32
		wantTicket := logentry.NewTicket(1, 3)

		sig := Signals{
			DiskChanged: func() <-chan struct{} {
				mu.Lock()
				ch := changed
				mu.Unlock()
				return ch
			},
			CheckDiskFull: func() error { return nil },
		}

		done := make(chan logentry.Accepted, 1)
		w := testworkers.Start(1, func(int) error {
			acc, _, err := Append(t.Context(), sig, func(context.Context) (logentry.Appended, error) {
				attempts.Add(1)
				if gateOpen.Load() {
					return logentry.Accepted{Ticket: wantTicket}, nil
				}
				return logentry.Full{Opened: opened}, nil
			})
			if err != nil {
				return err
			}
			done <- acc
			return nil
		})

		synctest.Wait()
		// Fire two disk transitions (into and out of DISK_FULL). Neither may
		// trigger a retry or end the wait.
		for range 2 {
			mu.Lock()
			prev := changed
			changed = make(chan struct{})
			mu.Unlock()
			close(prev)
			synctest.Wait()
			if len(done) != 0 {
				t.Fatal("allowed op stopped waiting on disk transition")
			}
			if got := attempts.Load(); got != 1 {
				t.Fatalf("attempts after disk transition = %d, want 1 (no spin/retry)", got)
			}
		}

		gateOpen.Store(true)
		close(opened)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if got := (<-done).Ticket; got != wantTicket {
			t.Fatalf("ticket = %+v, want %+v", got, wantTicket)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("attempts = %d, want 2 (1 full + 1 gate wakeup)", got)
		}
	})
}

func TestWaitRejectsNilOpened(t *testing.T) {
	if _, err := Wait(t.Context(), Signals{}, nil); err == nil {
		t.Fatal("Wait(nil opened) succeeded, want error")
	}
}

// When opened closes simultaneously with DISK_FULL, TermDone, or ctx
// cancellation before select executes, the re-checks in the opened arm must
// return the exact error without retrying try.
func TestOpenedArmRechecksSignals(t *testing.T) {
	t.Run("disk_full", func(t *testing.T) {
		for _, directWait := range []bool{false, true} {
			name := "append"
			if directWait {
				name = "wait"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					opened, attempts, full := make(chan struct{}), 0, false
					sig := Signals{CheckDiskFull: func() error {
						if full {
							return diskFullErr()
						}
						full = true
						close(opened)
						return nil
					}}
					var err error
					if directWait {
						_, err = Wait(t.Context(), sig, opened)
					} else {
						_, _, err = Append(t.Context(), sig, func(context.Context) (logentry.Appended, error) {
							if attempts++; attempts > 1 {
								return logentry.Accepted{Ticket: logentry.NewTicket(1, 1)}, nil
							}
							return logentry.Full{Opened: opened}, nil
						})
					}
					wantReason(t, err, reasons.DiskFull)
					if !directWait && attempts != 1 {
						t.Fatalf("attempts = %d, want 1", attempts)
					}
				})
			})
		}
	})

	for _, tc := range []struct {
		name string
		term bool
	}{
		{name: "term_done", term: true},
		{name: "ctx_canceled", term: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, directWait := range []bool{false, true} {
				mode := "append"
				if directWait {
					mode = "wait"
				}
				t.Run(mode, func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						for i := range 128 {
							opened, done, attempts := make(chan struct{}), make(chan struct{}), 0
							ctx, cancel := context.WithCancel(t.Context())
							fired := false
							sig := Signals{TermDone: done, CheckDiskFull: func() error {
								if !fired {
									fired = true
									close(opened)
									if tc.term {
										close(done)
									} else {
										cancel()
									}
								}
								return nil
							}}
							var err error
							if directWait {
								_, err = Wait(ctx, sig, opened)
							} else {
								_, _, err = Append(ctx, sig, func(context.Context) (logentry.Appended, error) {
									if attempts++; attempts > 1 {
										return logentry.Accepted{Ticket: logentry.NewTicket(1, 1)}, nil
									}
									return logentry.Full{Opened: opened}, nil
								})
							}
							cancel()
							if tc.term {
								wantReason(t, err, reasons.LeaderUnavailable)
							} else if !errors.Is(err, context.Canceled) {
								t.Fatalf("run %d: err = %v, want context.Canceled", i, err)
							}
							if !directWait && attempts != 1 {
								t.Fatalf("run %d: attempts = %d, want 1", i, attempts)
							}
						}
					})
				})
			}
		})
	}
}

func TestAppendAndWaitMeasureElapsedDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.Real{}
		opened := make(chan struct{})
		attempts := 0
		var waited time.Duration
		var appendErr error
		w := testworkers.Start(1, func(int) error {
			_, waited, appendErr = Append(t.Context(), Signals{MonoNow: clk.MonoNow}, func(context.Context) (logentry.Appended, error) {
				attempts++
				if attempts == 1 {
					return logentry.Full{Opened: opened}, nil
				}
				return logentry.Accepted{Ticket: logentry.NewTicket(1, 9)}, nil
			})
			return nil
		})
		synctest.Wait()
		<-clock.NewTimer(clk, 3*time.Second).C()
		close(opened)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if appendErr != nil {
			t.Fatalf("Append: %v", appendErr)
		}
		if waited != 3*time.Second {
			t.Fatalf("waited = %s, want 3s", waited)
		}
	})
}
