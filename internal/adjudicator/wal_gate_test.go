package adjudicator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type gatedJournal struct {
	mu      sync.Mutex
	full    bool
	opened  chan struct{}
	entered chan struct{}
	last    logentry.LSN
	entries []logentry.Entry
	onFull  func()
}

func newGatedJournal() *gatedJournal {
	return &gatedJournal{
		opened:  make(chan struct{}),
		entered: make(chan struct{}),
	}
}

func (j *gatedJournal) setFull(full bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.full == full {
		return
	}
	j.full = full
	if !full {
		close(j.opened)
		j.opened = make(chan struct{})
	}
}

func (j *gatedJournal) Append(_ context.Context, data []byte) (logentry.Appended, error) {
	j.mu.Lock()
	if j.full {
		ch := j.opened
		cb := j.onFull
		j.mu.Unlock()
		if cb != nil {
			cb()
		}
		select {
		case j.entered <- struct{}{}:
		default:
		}
		return logentry.Full{Opened: ch}, nil
	}
	j.last++
	lsn := j.last
	e, err := logentry.DecodeEntry(lsn, data)
	if err != nil {
		j.mu.Unlock()
		return nil, err
	}
	j.entries = append(j.entries, e)
	j.mu.Unlock()
	return logentry.Accepted{Ticket: logentry.NewTicket(1, lsn)}, nil
}

func (j *gatedJournal) WaitCommitted(context.Context, logentry.Ticket) error {
	return nil
}

// Cancel-behind-waiter: endUnlocked with a promoted ticket (and no drop
// fences) must not acquire the Adjudicator commit token, so a canceled request
// behind a writer waiting at the Journal gate returns immediately.
func TestEndUnlockedWithPromotedTicketDoesNotWaitForGatedWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newGatedJournal()
		a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})

		// First commit takes serial and blocks waiting at the full gate.
		j.setFull(true)
		writerDone := make(chan error, 1)
		w := testworkers.Start(1, func(int) error {
			_, err := a.Commit(t.Context(), write(0, "gated"))
			writerDone <- err
			return nil
		})
		<-j.entered
		synctest.Wait()

		// Record a promoted ticket as waits.handing / byTicket holds it, and
		// call endUnlocked with no drop fences while serial is held by the
		// gated writer.
		promoted := logentry.NewTicket(1, 99)
		a.appender.waits.handOver(t.Context())
		a.appender.waits.handedOver(promoted, true)

		pre := preloaded{promoted: promoted}
		endDone := make(chan struct{})
		wEnd := testworkers.Start(1, func(int) error {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			a.endUnlocked(ctx, &pre)
			close(endDone)
			return nil
		})
		synctest.Wait()
		select {
		case <-endDone:
		default:
			t.Fatal("endUnlocked blocked on commit token held by gated writer when only promoted ticket needed release")
		}
		if err := wEnd.Wait(); err != nil {
			t.Fatal(err)
		}
		a.appender.waits.mu.Lock()
		_, stillTracked := a.appender.waits.byTicket[promoted]
		a.appender.waits.mu.Unlock()
		if stillTracked {
			t.Fatal("endUnlocked did not clear promoted ticket from waits.byTicket")
		}

		// Releasing the gate lets the gated writer finish cleanly.
		j.setFull(false)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-writerDone; err != nil {
			t.Fatalf("gated writer err = %v, want nil", err)
		}
	})
}

// Counter overflow batch (len(distinct) > MaxHeldCounters) releases
// counters.mu while waiting at the full Journal gate so single-counter takes
// succeed meanwhile, even for a counter in the batch, and restarts from the
// first check after the gate opens so no number is issued twice.
func TestCounterOverflowBatchReleasesMutexDuringGateWait(t *testing.T) {
	t.Run("concurrent_take_causes_mismatch_never_duplicates", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			j := newGatedJournal()
			stored := map[string]uint64{}
			a := Start(Config{
				Journal:         j,
				Clock:           fixedClock{},
				MaxHeldCounters: 4,
				FlushCounters:   2,
				DeletableUpTo:   func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) },
			})
			readOf := func(key []byte) commitrequest.ReadCounter {
				k := string(key)
				return func(logentry.LSN) (uint64, logentry.LSN, error) {
					return stored[k], j.last, nil
				}
			}
			markOf := func(name string) commitrequest.Mark {
				return commitrequest.Mark{Key: []byte(name), Value: commitrequest.Counter}
			}

			// Allocate number 1 from k0 so k0 is held in cs.held.
			first, err := a.TakeNumber(t.Context(), markOf("k0"), 100, 0, 0, readOf([]byte("k0")))
			if err != nil || first != 1 {
				t.Fatalf("initial TakeNumber(k0) = (%d, %v), want (1, nil)", first, err)
			}

			// Build an overflow batch over 5 distinct counters including held k0.
			// Before the concurrent take, k0=1 matches Want=2 and k1..k4=0 match Want=1.
			takes := make([]commitrequest.CounterTake, 5)
			takes[0] = commitrequest.CounterTake{Mark: markOf("k0"), Limit: 100, Want: 2}
			for i := 1; i < len(takes); i++ {
				takes[i] = commitrequest.CounterTake{
					Mark:  markOf(fmt.Sprintf("k%d", i)),
					Limit: 100,
					Want:  1,
				}
			}

			j.setFull(true)
			batchDone := make(chan commitrequest.CounterTakeOutcome, 1)
			batchErr := make(chan error, 1)
			w := testworkers.Start(1, func(int) error {
				out, err := a.TakeNumbersIfMatch(t.Context(), takes, 0, readOf)
				batchErr <- err
				batchDone <- out
				return nil
			})
			<-j.entered
			synctest.Wait()

			// Single-counter take on k0 (which is IN the waiting batch) must
			// return immediately without waiting for the gate!
			takeDone := make(chan uint64, 1)
			wTake := testworkers.Start(1, func(int) error {
				n, err := a.TakeNumber(t.Context(), markOf("k0"), 100, 0, 0, readOf([]byte("k0")))
				if err != nil {
					return err
				}
				takeDone <- n
				return nil
			})
			synctest.Wait()
			var concurrentNum uint64
			select {
			case concurrentNum = <-takeDone:
			default:
				t.Fatal("TakeNumber(k0) blocked while overflow batch waited at gate (counters.mu held across wait)")
			}
			if err := wTake.Wait(); err != nil {
				t.Fatal(err)
			}
			if concurrentNum != 2 {
				t.Fatalf("concurrent TakeNumber(k0) = %d, want 2", concurrentNum)
			}

			// Open gate: overflow batch must restart its loop from the first
			// check, observe k0=2, and return CounterTakesMismatch without
			// issuing 2 twice or appending any stale mutation.
			j.setFull(false)
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if err := <-batchErr; err != nil {
				t.Fatalf("overflow batch err = %v, want nil", err)
			}
			mismatch, ok := (<-batchDone).(commitrequest.CounterTakesMismatch)
			if !ok {
				t.Fatalf("overflow batch outcome = %T, want CounterTakesMismatch", mismatch)
			}
			if mismatch.Observed[0] != 2 {
				t.Fatalf("mismatch Observed[0] = %d, want 2", mismatch.Observed[0])
			}
			if j.last != 0 {
				t.Fatalf("mismatched overflow batch appended %d entries, want 0", j.last)
			}
			// Next TakeNumber(k0) must yield 3.
			next, err := a.TakeNumber(t.Context(), markOf("k0"), 100, 0, 0, readOf([]byte("k0")))
			if err != nil || next != 3 {
				t.Fatalf("TakeNumber(k0) after mismatch = (%d, %v), want (3, nil)", next, err)
			}
		})
	})

	t.Run("floor_match_commits_after_concurrent_take", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			j := newGatedJournal()
			a := Start(Config{
				Journal:         j,
				Clock:           fixedClock{},
				MaxHeldCounters: 4,
				FlushCounters:   2,
				DeletableUpTo:   func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) },
			})
			readOf := func([]byte) commitrequest.ReadCounter {
				return func(logentry.LSN) (uint64, logentry.LSN, error) {
					return 0, j.last, nil
				}
			}
			markOf := func(name string) commitrequest.Mark {
				return commitrequest.Mark{Key: []byte(name), Value: commitrequest.Counter}
			}
			first, err := a.TakeNumber(t.Context(), markOf("k0"), 100, 0, 0, readOf([]byte("k0")))
			if err != nil || first != 1 {
				t.Fatalf("initial TakeNumber(k0) = (%d, %v), want (1, nil)", first, err)
			}
			// Floor 5, Want 6 still matches even after k0 advances from 1 to 2.
			takes := make([]commitrequest.CounterTake, 5)
			takes[0] = commitrequest.CounterTake{Mark: markOf("k0"), Limit: 100, Floor: 5, Want: 6}
			for i := 1; i < len(takes); i++ {
				takes[i] = commitrequest.CounterTake{
					Mark:  markOf(fmt.Sprintf("k%d", i)),
					Limit: 100,
					Want:  1,
				}
			}

			j.setFull(true)
			batchDone := make(chan commitrequest.CounterTakeOutcome, 1)
			batchErr := make(chan error, 1)
			w := testworkers.Start(1, func(int) error {
				out, err := a.TakeNumbersIfMatch(t.Context(), takes, 0, readOf)
				batchErr <- err
				batchDone <- out
				return nil
			})
			<-j.entered
			synctest.Wait()

			n, err := a.TakeNumber(t.Context(), markOf("k0"), 100, 0, 0, readOf([]byte("k0")))
			if err != nil || n != 2 {
				t.Fatalf("concurrent TakeNumber(k0) = (%d, %v), want (2, nil)", n, err)
			}

			j.setFull(false)
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if err := <-batchErr; err != nil {
				t.Fatalf("overflow batch err = %v, want nil", err)
			}
			matched, ok := (<-batchDone).(commitrequest.CounterTakesMatched)
			if !ok {
				t.Fatalf("overflow batch outcome = %T, want CounterTakesMatched", matched)
			}
			if matched.Values["k0"] != 6 {
				t.Fatalf("matched k0 = %d, want 6", matched.Values["k0"])
			}
			next, err := a.TakeNumber(t.Context(), markOf("k0"), 100, 0, 0, readOf([]byte("k0")))
			if err != nil || next != 7 {
				t.Fatalf("TakeNumber(k0) after overflow match = (%d, %v), want (7, nil)", next, err)
			}
		})
	})

	// Also cover term end waking a waiting overflow batch without deadlock.
	t.Run("term_end_while_waiting", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			j := newGatedJournal()
			a := Start(Config{
				Journal:         j,
				Clock:           fixedClock{},
				MaxHeldCounters: 4,
				FlushCounters:   2,
				DeletableUpTo:   func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) },
			})
			readOf := func([]byte) commitrequest.ReadCounter {
				return func(logentry.LSN) (uint64, logentry.LSN, error) {
					return 0, j.last, nil
				}
			}
			takes := make([]commitrequest.CounterTake, 5)
			for i := range takes {
				takes[i] = commitrequest.CounterTake{
					Mark:  commitrequest.Mark{Key: []byte(fmt.Sprintf("k%d", i)), Value: commitrequest.Counter},
					Limit: 100,
					Want:  1,
				}
			}
			var gotErr atomic.Pointer[error]
			j.setFull(true)
			w := testworkers.Start(1, func(int) error {
				_, err := a.TakeNumbersIfMatch(t.Context(), takes, 0, readOf)
				gotErr.Store(&err)
				return nil
			})
			<-j.entered
			synctest.Wait()
			stopped := a.StopWaiting()
			if len(stopped) != 1 {
				t.Fatalf("StopWaiting returned %d contexts, want 1", len(stopped))
			}
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			err := *gotErr.Load()
			de, ok := errors.AsType[*dberr.Error](err)
			if !ok || de.Reason() != reasons.LeaderUnavailable {
				t.Fatalf("overflow batch after StopWaiting err = %v, want LEADER_UNAVAILABLE", err)
			}
			// Verify counters.mu is unlocked after error exit.
			n, terr := a.TakeNumber(t.Context(), commitrequest.Mark{Key: []byte("k0"), Value: commitrequest.Counter}, 100, 0, 0, readOf([]byte("k0")))
			if terr != nil || n != 1 {
				t.Fatalf("TakeNumber after StopWaiting = (%d, %v), want (1, nil)", n, terr)
			}
		})
	})
}

type recordingMetrics struct {
	noMetrics
	mu     sync.Mutex
	stalls []time.Duration
}

func (m *recordingMetrics) WriteStalled(d time.Duration) {
	m.mu.Lock()
	m.stalls = append(m.stalls, d)
	m.mu.Unlock()
}

func (m *recordingMetrics) recorded() []time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]time.Duration, len(m.stalls))
	copy(out, m.stalls)
	return out
}

func TestWriteStalledRecordsWaitDuration(t *testing.T) {
	for _, path := range []string{"append", "waitRoom"} {
		for _, tc := range []struct {
			name string
			wait time.Duration
		}{
			{"success", 250 * time.Millisecond},
			{"cancel", 120 * time.Millisecond},
			{"term_end", 180 * time.Millisecond},
			{"disk_full", 90 * time.Millisecond},
		} {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					clk := clock.NewVirtual(clock.Real{})
					clk.Freeze()
					var (
						diskFull atomic.Bool
						mu       sync.Mutex
						diskCh   = make(chan struct{})
					)
					setDiskFull := func(v bool) {
						mu.Lock()
						diskFull.Store(v)
						close(diskCh)
						diskCh = make(chan struct{})
						mu.Unlock()
					}
					diskChanged := func() <-chan struct{} {
						mu.Lock()
						defer mu.Unlock()
						return diskCh
					}
					j := newGatedJournal()
					metrics := &recordingMetrics{}
					a := Start(Config{
						Journal:       j,
						Clock:         clk,
						Metrics:       metrics,
						IsDiskFull:    diskFull.Load,
						DiskChanged:   diskChanged,
						DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
					})
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					j.setFull(true)
					errCh := make(chan error, 1)
					var w *testworkers.Calls
					if path == "append" {
						w = testworkers.Start(1, func(int) error {
							req := write(0, "stalled")
							req.DiskFullPolicy = commitrequest.DiskFullRejectClient
							_, err := a.Commit(ctx, req)
							errCh <- err
							return nil
						})
						<-j.entered
					} else {
						j.mu.Lock()
						opened := j.opened
						j.mu.Unlock()
						w = testworkers.Start(1, func(int) error {
							errCh <- a.appender.waitRoom(ctx, commitrequest.DiskFullRejectClient, opened, 1)
							return nil
						})
					}
					synctest.Wait()
					if _, err := clk.Advance(tc.wait); err != nil {
						t.Fatal(err)
					}
					switch tc.name {
					case "success":
						j.setFull(false)
					case "cancel":
						cancel()
					case "term_end":
						a.StopWaiting()
					case "disk_full":
						setDiskFull(true)
					}
					if err := w.Wait(); err != nil {
						t.Fatal(err)
					}
					err := <-errCh
					switch tc.name {
					case "success":
						if err != nil {
							t.Fatalf("%s success err = %v, want nil", path, err)
						}
					case "cancel":
						if !errors.Is(err, context.Canceled) {
							t.Fatalf("%s cancel err = %v, want context.Canceled", path, err)
						}
					case "term_end":
						if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.LeaderUnavailable {
							t.Fatalf("%s term_end err = %v, want LEADER_UNAVAILABLE", path, err)
						}
					case "disk_full":
						if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.DiskFull {
							t.Fatalf("%s disk_full err = %v, want DISK_FULL", path, err)
						}
					}
					got := metrics.recorded()
					if len(got) != 1 || got[0] != tc.wait {
						t.Fatalf("%s/%s WriteStalled = %v, want [%v]", path, tc.name, got, tc.wait)
					}
				})
			})
		}
	}
}
