package journaltest_test

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
)

type gateSM struct {
	applied   atomic.Uint64
	installed atomic.Uint64
}

func (s *gateSM) AppliedLSN() logentry.LSN { return logentry.LSN(s.applied.Load()) }

func (s *gateSM) Apply(ticket logentry.Ticket, _ []byte) error {
	s.applied.Store(uint64(ticket.LSN()))
	return nil
}

func (s *gateSM) TakeSnapshot() (journal.Snapshot, error) {
	return nil, errors.New("take snapshot not supported")
}

func (s *gateSM) InstallSnapshot(snap journal.Snapshot) error {
	s.installed.Store(uint64(snap.LSN()))
	s.applied.Store(uint64(snap.LSN()))
	return nil
}

type stubSnap struct {
	lsn    logentry.LSN
	closed atomic.Bool
}

func (s *stubSnap) LSN() logentry.LSN                      { return s.lsn }
func (s *stubSnap) Files() []journal.SnapshotFile          { return nil }
func (s *stubSnap) Open(string) (*io.SectionReader, error) { return nil, errors.New("no files") }
func (s *stubSnap) Close() error                           { s.closed.Store(true); return nil }

type snapFeedLog struct {
	journal.Log
	snaps []*stubSnap
}

func (l *snapFeedLog) Run(_ context.Context, sm journal.StateMachine) error {
	for _, snap := range l.snaps {
		err := sm.InstallSnapshot(snap)
		_ = snap.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func appendEntry(t *testing.T, l journal.Log, b byte) {
	t.Helper()
	ticket := journaltest.MustAppend(t, t.Context(), l, []byte{b})
	if err := l.WaitCommitted(t.Context(), ticket); err != nil {
		t.Fatalf("WaitCommitted: %v", err)
	}
}

func TestApplyGateHoldsAdvancesAndReleasesEntries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := journaltest.NewApplyGate()
		if gate.Limit().IsSome() {
			t.Fatalf("initial Limit = %v, want None", gate.Limit())
		}
		raw := mem.New()
		t.Cleanup(func() {
			if err := raw.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		})
		gated := gate.Log(raw)
		sm := &gateSM{}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			done <- gated.Run(ctx, sm)
		}()

		appendEntry(t, gated, 1)
		synctest.Wait()
		if got := sm.AppliedLSN(); got != 1 {
			t.Fatalf("open gate applied %d, want 1", got)
		}

		gate.HoldAfter(1)
		if got, ok := gate.Limit().Get(); !ok || got != 1 {
			t.Fatalf("Limit = (%d, %v), want (1, true)", got, ok)
		}
		appendEntry(t, gated, 2)
		appendEntry(t, gated, 3)
		synctest.Wait()
		if got := sm.AppliedLSN(); got != 1 {
			t.Fatalf("held after 1: applied %d, want 1 (committed=%d)", got, gated.CommittedLSN())
		}

		gate.HoldAfter(2)
		synctest.Wait()
		if got := sm.AppliedLSN(); got != 2 {
			t.Fatalf("held after 2: applied %d, want 2", got)
		}

		gate.Release()
		if gate.Limit().IsSome() {
			t.Fatalf("Limit after Release = %v, want None", gate.Limit())
		}
		synctest.Wait()
		if got := sm.AppliedLSN(); got != 3 {
			t.Fatalf("after Release: applied %d, want 3", got)
		}

		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("Run returned %v, want context.Canceled", err)
		}
	})
}

func TestApplyGateHoldsAndReleasesSnapshots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := journaltest.NewApplyGate()
		gate.HoldAfter(3)
		snap3 := &stubSnap{lsn: 3}
		snap5 := &stubSnap{lsn: 5}
		gated := gate.Log(&snapFeedLog{snaps: []*stubSnap{snap3, snap5}})
		sm := &gateSM{}
		done := make(chan error, 1)
		go func() {
			done <- gated.Run(t.Context(), sm)
		}()

		synctest.Wait()
		if got := sm.installed.Load(); got != 3 {
			t.Fatalf("held after 3: installed snapshot LSN %d, want 3", got)
		}
		if !snap3.closed.Load() {
			t.Fatal("snap3 was not closed after install")
		}
		if snap5.closed.Load() {
			t.Fatal("snap5 was closed while held")
		}

		gate.Release()
		if err := <-done; err != nil {
			t.Fatalf("Run returned %v, want nil", err)
		}
		if got := sm.installed.Load(); got != 5 {
			t.Fatalf("after Release: installed snapshot LSN %d, want 5", got)
		}
		if !snap5.closed.Load() {
			t.Fatal("snap5 was not closed after Release")
		}
	})
}

func TestApplyGateCancelWhileHeldDoesNotApply(t *testing.T) {
	t.Run("entry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			gate := journaltest.NewApplyGate()
			gate.HoldAfter(1)
			raw := mem.New()
			t.Cleanup(func() {
				if err := raw.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			})
			gated := gate.Log(raw)
			sm := &gateSM{}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() {
				done <- gated.Run(ctx, sm)
			}()

			appendEntry(t, gated, 1)
			appendEntry(t, gated, 2)
			synctest.Wait()
			if got := sm.AppliedLSN(); got != 1 {
				t.Fatalf("before cancel: applied %d, want 1", got)
			}

			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("Run returned %v, want context.Canceled", err)
			}
			if got := sm.AppliedLSN(); got != 1 {
				t.Fatalf("after cancel: applied %d, want 1", got)
			}
		})
	})

	t.Run("snapshot", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			gate := journaltest.NewApplyGate()
			gate.HoldAfter(1)
			snap5 := &stubSnap{lsn: 5}
			gated := gate.Log(&snapFeedLog{snaps: []*stubSnap{snap5}})
			sm := &gateSM{}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() {
				done <- gated.Run(ctx, sm)
			}()

			synctest.Wait()
			if got := sm.installed.Load(); got != 0 {
				t.Fatalf("before cancel: installed %d, want 0", got)
			}

			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("Run returned %v, want context.Canceled", err)
			}
			if got := sm.installed.Load(); got != 0 {
				t.Fatalf("after cancel: installed %d, want 0", got)
			}
		})
	})
}

// registeringCtx counts the AfterFunc registrations that are still active.
type registeringCtx struct {
	context.Context
	done   chan struct{}
	active int
}

func (c *registeringCtx) Done() <-chan struct{} { return c.done }

func (c *registeringCtx) AfterFunc(func()) func() bool {
	c.active++
	return func() bool {
		c.active--
		return true
	}
}

func TestApplyGateRunUnregistersCancelCallback(t *testing.T) {
	ctx := &registeringCtx{Context: t.Context(), done: make(chan struct{})}
	gated := journaltest.NewApplyGate().Log(&snapFeedLog{snaps: []*stubSnap{{lsn: 1}}})
	if err := gated.Run(ctx, &gateSM{}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if ctx.active != 0 {
		t.Fatalf("Run left %d cancel callbacks registered, want 0", ctx.active)
	}
}

func TestApplyGateIndependentPerShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gateA := journaltest.NewApplyGate()
		gateB := journaltest.NewApplyGate()
		rawA := mem.New()
		rawB := mem.New()
		t.Cleanup(func() {
			if err := rawA.Close(); err != nil {
				t.Errorf("close rawA: %v", err)
			}
			if err := rawB.Close(); err != nil {
				t.Errorf("close rawB: %v", err)
			}
		})
		logA := gateA.Log(rawA)
		logB := gateB.Log(rawB)
		smA := &gateSM{}
		smB := &gateSM{}
		ctx, cancel := context.WithCancel(t.Context())
		doneA := make(chan error, 1)
		doneB := make(chan error, 1)
		go func() { doneA <- logA.Run(ctx, smA) }()
		go func() { doneB <- logB.Run(ctx, smB) }()

		gateA.HoldAfter(1)
		appendEntry(t, logA, 1)
		appendEntry(t, logA, 2)
		appendEntry(t, logB, 1)
		appendEntry(t, logB, 2)
		synctest.Wait()

		if got := smA.AppliedLSN(); got != 1 {
			t.Fatalf("shard A applied %d, want 1", got)
		}
		if got := smB.AppliedLSN(); got != 2 {
			t.Fatalf("shard B applied %d, want 2", got)
		}

		gateA.Release()
		synctest.Wait()
		if got := smA.AppliedLSN(); got != 2 {
			t.Fatalf("shard A after Release applied %d, want 2", got)
		}

		cancel()
		if err := <-doneA; !errors.Is(err, context.Canceled) {
			t.Fatalf("shard A Run returned %v, want context.Canceled", err)
		}
		if err := <-doneB; !errors.Is(err, context.Canceled) {
			t.Fatalf("shard B Run returned %v, want context.Canceled", err)
		}
	})
}
