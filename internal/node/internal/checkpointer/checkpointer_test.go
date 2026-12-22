package checkpointer

import (
	"errors"
	"slices"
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
			WakeDisk: func() {},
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
			WakeDisk:      func() {},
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
		if err := cp.AfterApply(ids.ShardID("global"), 1, 100); err != nil {
			t.Fatal(err)
		}
		if cp.due().IsZero() {
			t.Fatal("AfterApply below threshold did not arm due")
		}
		// pendingBefore below threshold: keeps due armed without running checkpoint.
		pending = 120
		if err := cp.AfterApply(ids.ShardID("global"), 2, 99); err != nil {
			t.Fatal(err)
		}
		if cp.due().IsZero() {
			t.Fatal("AfterApply with pendingBefore below threshold unexpectedly ran checkpoint")
		}
		// Both pendingBefore and current pending at threshold: runs checkpoint and clears due.
		if err := cp.AfterApply(ids.ShardID("global"), 3, 100); err != nil {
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
			WakeDisk:      func() {},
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
			WakeDisk:      func() {},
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

func TestCheckpointSavesUptimeBeforeFlushAndAbortsOnError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex, "global")
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: clk.Now(),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("k"), Value: []byte("v")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(1, data); err != nil {
			t.Fatal(err)
		}

		wantErr := errors.New("uptime disk full")
		var mu sync.Mutex
		var saved logentry.LSN
		var order []string
		var cpCalls []logentry.LSN
		saveErr := wantErr
		var wakeDiskCalls int
		cp := New(Config{
			Clock:        clk,
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return 1 },
			SaveUptime: func() error {
				order = append(order, "saveUptime")
				return saveErr
			},
			FlushRef: func() error {
				order = append(order, "flushRef")
				return nil
			},
			WakeDisk: func() { wakeDiskCalls++ },
			Shards: []Shard{{
				ID:           ids.ShardID("global"),
				IsGlobal:     true,
				Machine:      m,
				CommittedLSN: func() logentry.LSN { return 1 },
				Checkpointed: func(lsn logentry.LSN) error {
					order = append(order, "checkpointed")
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

		cp.SetDue()
		if err := cp.Checkpoint(); !errors.Is(err, wantErr) {
			t.Fatalf("Checkpoint err = %v, want wrapping %v", err, wantErr)
		}
		if !m.Unflushed() {
			t.Fatal("SaveUptime error did not abort Checkpoint before flushing shard")
		}
		if len(order) != 1 || order[0] != "saveUptime" || len(cpCalls) != 0 {
			t.Fatalf("order = %v cpCalls = %v after SaveUptime error, want [saveUptime] and []", order, cpCalls)
		}
		if !cp.due().IsZero() {
			t.Fatalf("due = %v after aborted Checkpoint, want zero", cp.due())
		}

		order = nil
		saveErr = nil
		if err := cp.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		wantOrder := []string{"saveUptime", "flushRef", "checkpointed"}
		if !slices.Equal(order, wantOrder) {
			t.Fatalf("Checkpoint order = %v, want %v", order, wantOrder)
		}
		if !slices.Equal(cpCalls, []logentry.LSN{1}) {
			t.Fatalf("cpCalls = %v, want [1]", cpCalls)
		}
		if wakeDiskCalls != 1 {
			t.Fatalf("wakeDiskCalls = %d, want 1", wakeDiskCalls)
		}
	})
}

func TestWALRecoveryAfterFlushBeforeCheckpointed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex, "global")
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: clk.Now(),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("k"), Value: []byte("v")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(1, data); err != nil {
			t.Fatal(err)
		}
		if err := m.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		// Simulate restart after State Machine flush succeeded but before
		// ShardLog.Checkpointed ran: saved starts at m.AppliedLSN() == 1 and
		// m.Unflushed() is false, with zero post-restart writes.
		var mu sync.Mutex
		saved := m.AppliedLSN()
		var cpCalls []logentry.LSN
		cp := New(Config{
			Clock:        clk,
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return 10 },
			SaveUptime:   func() error { return nil },
			FlushRef:     func() error { return nil },
			WakeDisk:     func() {},
			Shards: []Shard{{
				ID:           ids.ShardID("global"),
				IsGlobal:     true,
				Machine:      m,
				CommittedLSN: func() logentry.LSN { return 1 },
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
		if err := cp.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(cpCalls, []logentry.LSN{1}) {
			t.Fatalf("cpCalls = %v, want [1] after restart with flushed machine and zero writes", cpCalls)
		}
	})
}

func TestTriggerAfterReplayWaitsUntilAllShardsReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m1 := openTestMachine(t, clk, ex, "global")
		m2 := openTestMachine(t, clk, ex, "shard_1")
		var mu1, mu2 sync.Mutex
		var saved1, saved2 logentry.LSN
		var cpCalls1, cpCalls2 []logentry.LSN
		cp := New(Config{
			Clock:        clk,
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return 10 },
			SaveUptime:   func() error { return nil },
			FlushRef:     func() error { return nil },
			WakeDisk:     func() {},
			Shards: []Shard{
				{
					ID:           ids.ShardID("global"),
					IsGlobal:     true,
					Machine:      m1,
					CommittedLSN: func() logentry.LSN { return 2 },
					Checkpointed: func(lsn logentry.LSN) error {
						cpCalls1 = append(cpCalls1, lsn)
						return nil
					},
					LockApply: func() ApplyGuard {
						mu1.Lock()
						return testApplyGuard{mu: &mu1, saved: &saved1}
					},
				},
				{
					ID:           ids.ShardID("shard_1"),
					IsGlobal:     false,
					Machine:      m2,
					CommittedLSN: func() logentry.LSN { return 1 },
					Checkpointed: func(lsn logentry.LSN) error {
						cpCalls2 = append(cpCalls2, lsn)
						return nil
					},
					LockApply: func() ApplyGuard {
						mu2.Lock()
						return testApplyGuard{mu: &mu2, saved: &saved2}
					},
				},
			},
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
		})
		t.Cleanup(func() {
			if err := cp.Close(); err != nil {
				t.Error(err)
			}
		})

		cp.TriggerAfterReplay()
		ex.RunUntilQuiet()
		if !cp.due().IsZero() || len(cpCalls1) != 0 || len(cpCalls2) != 0 {
			t.Fatalf("startup checkpoint ran before replay: due=%v cp1=%v cp2=%v", cp.due(), cpCalls1, cpCalls2)
		}

		// Even if an unrelated checkpoint fires before replay finishes,
		// TriggerAfterReplay stays armed until every shard reaches its target.
		if err := cp.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if got, want := cp.due(), clk.Now().Add(30*time.Minute); !got.Equal(want) {
			t.Fatalf("due after premature checkpoint = %v, want %v", got, want)
		}

		encode := func(k string) []byte {
			data, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: clk.Now(),
				Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte(k), Value: []byte("v")}},
			})
			if err != nil {
				t.Fatal(err)
			}
			return data
		}
		// Partial replay on global (LSN 1 of 2) keeps 30m timer.
		if err := m1.Apply(1, encode("a")); err != nil {
			t.Fatal(err)
		}
		if err := cp.AfterApply(ids.ShardID("global"), 1, 10); err != nil {
			t.Fatal(err)
		}
		if got, want := cp.due(), clk.Now().Add(30*time.Minute); !got.Equal(want) {
			t.Fatalf("due after partial replay = %v, want %v", got, want)
		}
		// Global finishes LSN 2, but shard_1 is still at 0 of 1.
		if err := m1.Apply(2, encode("b")); err != nil {
			t.Fatal(err)
		}
		if err := cp.AfterApply(ids.ShardID("global"), 2, 10); err != nil {
			t.Fatal(err)
		}
		if got, want := cp.due(), clk.Now().Add(30*time.Minute); !got.Equal(want) {
			t.Fatalf("due while shard_1 still lags = %v, want %v", got, want)
		}
		// shard_1 satisfies its target via MarkSnapshotInstalled -> TriggerNow fires immediately.
		rel := cp.Acquire()
		cp.MarkSnapshotInstalled(ids.ShardID("shard_1"))
		rel()
		if got := cp.due(); !got.Equal(clk.Now()) {
			t.Fatalf("due after all shards caught up = %v, want %v", got, clk.Now())
		}
		ex.RunUntilQuiet()
		if !slices.Equal(cpCalls1, []logentry.LSN{2}) {
			t.Fatalf("cpCalls1 = %v, want [2]", cpCalls1)
		}
	})
}
