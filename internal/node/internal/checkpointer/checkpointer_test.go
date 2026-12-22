package checkpointer

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

func openTestMachine(t *testing.T, clk clock.Clock, ex *background.Executor, name string) *statemachine.Machine {
	t.Helper()
	pool := kv.NewPool(kv.PoolOptions{})
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("close pool: %v", err)
		}
	})
	m, err := statemachine.Open(vfs.NewMem(), name, statemachine.Options{
		Tables:      kv.Options{OnBroken: func(error) {}, Clock: clk, Pool: pool, Executor: ex},
		Streams:     stream.Options{OnBroken: func(error) {}, Files: pool.Files()},
		Columnar:    columnar.Options{Cache: columnar.NewChunkCache(0), OnCorrupt: func(error) {}, OnFatalIO: func(error) {}, Files: pool.Files()},
		CatalogOnly: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Errorf("close machine: %v", err)
		}
	})
	return m
}

type testApplyGuard struct {
	mu    *sync.Mutex
	saved *logentry.LSN
}

func (g testApplyGuard) Saved() logentry.LSN       { return *g.saved }
func (g testApplyGuard) SetSaved(lsn logentry.LSN) { *g.saved = lsn }
func (g testApplyGuard) Unlock()                   { g.mu.Unlock() }

func TestSetDueAndCheckpointReArmsWhenCommittedAheadOfSaved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex, "global")
		var mu sync.Mutex
		var saved logentry.LSN
		var committed logentry.LSN = 2
		var refFlushed int
		var cpCalls []logentry.LSN
		cp := New(Config{
			Clock:        clk,
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return 42 },
			SaveUptime:   func() error { return nil },
			FlushRef: func() error {
				refFlushed++
				return nil
			},
			Shards: []Shard{{
				ID:           ids.ShardID("global"),
				IsGlobal:     true,
				Machine:      m,
				CommittedLSN: func() logentry.LSN { return committed },
				Checkpointed: func(lsn logentry.LSN) error {
					cpCalls = append(cpCalls, lsn)
					return nil
				},
				LockApply: func() ApplyGuard {
					mu.Lock()
					return testApplyGuard{mu: &mu, saved: &saved}
				},
			}},
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
		})
		t.Cleanup(func() {
			if err := cp.Close(); err != nil {
				t.Error(err)
			}
		})

		if !cp.due().IsZero() {
			t.Fatalf("initial due = %v, want zero", cp.due())
		}
		if err := cp.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if got, want := cp.due(), clk.Now().Add(30*time.Minute); !got.Equal(want) {
			t.Fatalf("due after checkpoint with committed>saved = %v, want %v", got, want)
		}
		// Second SetDue does not push deadline forward.
		if _, err := clk.Advance(time.Minute); err != nil {
			t.Fatal(err)
		}
		want := cp.due()
		cp.SetDue()
		if !cp.due().Equal(want) {
			t.Fatalf("SetDue overwrote armed deadline: got %v, want %v", cp.due(), want)
		}
		if refFlushed != 0 || len(cpCalls) != 0 {
			t.Fatalf("empty machine flushed ref %d times and checkpointed %v, want 0 and []", refFlushed, cpCalls)
		}
		// Clearing committed <= saved leaves due zero after the next checkpoint.
		committed = 0
		if err := cp.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if !cp.due().IsZero() {
			t.Fatalf("due after checkpoint with committed==saved = %v, want zero", cp.due())
		}
	})
}

func TestAfterApplyTriggersCheckpointAtAmount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		var pending int64
		cp := New(Config{
			Clock:         clk,
			Executor:      ex,
			Amount:        100,
			Interval:      30 * time.Minute,
			PendingBytes:  func() int64 { return pending },
			SaveUptime:    func() error { return nil },
			FlushRef:      func() error { return nil },
			Shards:        nil,
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
		})
		t.Cleanup(func() {
			if err := cp.Close(); err != nil {
				t.Error(err)
			}
		})

		// Below threshold: arms due without running checkpoint.
		pending = 99
		if err := cp.AfterApply(100); err != nil {
			t.Fatal(err)
		}
		if cp.due().IsZero() {
			t.Fatal("AfterApply below threshold did not arm due")
		}
		// pendingBefore below threshold: keeps due armed without running checkpoint.
		pending = 120
		if err := cp.AfterApply(99); err != nil {
			t.Fatal(err)
		}
		if cp.due().IsZero() {
			t.Fatal("AfterApply with pendingBefore below threshold unexpectedly ran checkpoint")
		}
		// Both pendingBefore and current pending at threshold: runs checkpoint and clears due.
		if err := cp.AfterApply(100); err != nil {
			t.Fatal(err)
		}
		if !cp.due().IsZero() {
			t.Fatalf("AfterApply at threshold left due = %v, want zero", cp.due())
		}
	})
}

func TestSetDueImmediatelyAfterNewWakesTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		cp := New(Config{
			Clock:         clk,
			Executor:      ex,
			Amount:        100,
			Interval:      time.Minute,
			PendingBytes:  func() int64 { return 0 },
			SaveUptime:    func() error { return nil },
			FlushRef:      func() error { return nil },
			Shards:        nil,
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
		})
		t.Cleanup(func() {
			if err := cp.Close(); err != nil {
				t.Error(err)
			}
		})

		cp.SetDue()
		if got, want := cp.due(), clk.Now().Add(time.Minute); !got.Equal(want) {
			t.Fatalf("due = %v, want %v", got, want)
		}
		ex.RunUntilQuiet()
		if _, err := clk.Advance(time.Minute); err != nil {
			t.Fatal(err)
		}
		if steps := ex.RunUntilQuiet()[taskName]; steps == 0 {
			t.Fatalf("SetDue immediately after New did not wake %q task", taskName)
		}
		if !cp.due().IsZero() {
			t.Fatalf("due after scheduled checkpoint = %v, want zero", cp.due())
		}
	})
}

func TestAcquireSerializesWithCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		cp := New(Config{
			Clock:         clk,
			Executor:      ex,
			Amount:        100,
			Interval:      30 * time.Minute,
			PendingBytes:  func() int64 { return 0 },
			SaveUptime:    func() error { return nil },
			FlushRef:      func() error { return nil },
			Shards:        nil,
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
		})
		t.Cleanup(func() {
			if err := cp.Close(); err != nil {
				t.Error(err)
			}
		})
		release := cp.Acquire()
		done := make(chan error, 1)
		go func() { done <- cp.Checkpoint() }()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatalf("Checkpoint finished while Acquire held turn")
		}
		release()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
