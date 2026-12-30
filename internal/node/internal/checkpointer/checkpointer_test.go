package checkpointer

import (
	"errors"
	"slices"
	"sync"
	"sync/atomic"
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
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return 42 },
			Cut:          func() error { return nil },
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
				WaitApplied:  func(logentry.LSN) <-chan struct{} { return closedChan },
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
		cp.Start()
		t.Cleanup(func() {
			if err := cp.Close(); err != nil {
				t.Error(err)
			}
		})

		if cp.due().IsSome() {
			t.Fatalf("initial due = %v, want None", cp.due())
		}
		if err := cp.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if got, ok := cp.due().Get(); !ok || got != ex.Elapsed()+30*time.Minute {
			t.Fatalf("due after checkpoint with committed>saved = (%v, %t), want %v", got, ok, ex.Elapsed()+30*time.Minute)
		}
		// Second SetDue does not push deadline forward.
		if _, err := clk.Advance(time.Minute); err != nil {
			t.Fatal(err)
		}
		want := cp.due()
		cp.SetDue()
		if cp.due() != want {
			t.Fatalf("SetDue overwrote armed deadline: got %v, want %v", cp.due(), want)
		}
		if refFlushed != 0 || len(cpCalls) != 0 {
			t.Fatalf("empty machine flushed ref %d times and checkpointed %v, want 0 and []", refFlushed, cpCalls)
		}
		// Clearing committed <= saved leaves due None after the next checkpoint.
		committed = 0
		if err := cp.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if cp.due().IsSome() {
			t.Fatalf("due after checkpoint with committed==saved = %v, want None", cp.due())
		}
	})
}

// amountCheckpointer returns a Checkpointer of no shard with the amount 100,
// whose pending bytes are *pending. Each checkpoint adds one to *made, sets
// *pending to left, and flushes nothing.
func amountCheckpointer(t *testing.T, ex *background.Executor, pending *atomic.Int64, left int64, made *atomic.Int64) *Checkpointer {
	t.Helper()
	cp := New(Config{
		Executor:     ex,
		Amount:       100,
		Interval:     30 * time.Minute,
		PendingBytes: pending.Load,
		Cut:          func() error { return nil },
		SaveUptime: func() error {
			made.Add(1)
			pending.Store(left)
			return nil
		},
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
	return cp
}

// An apply at the amount wakes the stage and makes no checkpoint inline. The
// stage makes it before the deadline of the time.
func TestAfterApplyWakesTheTaskAtTheAmount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		var pending atomic.Int64
		var made atomic.Int64
		cp := amountCheckpointer(t, ex, &pending, 0, &made)
		cp.Start()
		for _, c := range []struct {
			name    string
			pending int64
			want    int64
		}{
			{"under the amount", 99, 0},
			{"at the amount", 100, 1},
			{"at three times the amount", 3 * 100, 2},
		} {
			pending.Store(c.pending)
			before := made.Load()
			// Hold turn across AfterApply so any inline checkpoint would block.
			release := cp.Acquire()
			cp.AfterApply(ids.ShardID("global"), 1)
			if made.Load() != before {
				t.Fatalf("%s: AfterApply made a checkpoint", c.name)
			}
			if !cp.due().IsSome() {
				t.Fatalf("%s: AfterApply did not arm the deadline", c.name)
			}
			release()
			ex.RunUntilQuiet()
			if got := made.Load(); got != c.want {
				t.Fatalf("%s: %d checkpoints are made, want %d", c.name, got, c.want)
			}
		}
		if cp.due().IsSome() {
			t.Fatalf("due = %v after the last checkpoint, want None", cp.due())
		}
	})
}

// A checkpoint that leaves the pending bytes at the amount runs again only
// after another apply: the stage does not run without an end.
func TestTheTaskWaitsForAnApplyWhenACheckpointLeavesTheAmount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		var pending atomic.Int64
		pending.Store(150)
		var made atomic.Int64
		cp := amountCheckpointer(t, ex, &pending, 150, &made)
		cp.Start()
		for want := int64(1); want <= 2; want++ {
			cp.AfterApply(ids.ShardID("global"), logentry.LSN(want))
			ex.RunUntilQuiet()
			if got := made.Load(); got != want {
				t.Fatalf("after %d applies, %d checkpoints are made, want %d", want, got, want)
			}
		}
	})
}

// When a shard has a committed entry that is not applied yet and pending bytes
// remain at or above the amount, the background task re-arms due without
// waking itself in a tight loop.
func TestTheTaskDoesNotSpinWhenCommittedEntryKeepsPendingAtAmount(t *testing.T) {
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
		var made atomic.Int64
		cp := New(Config{
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return 150 },
			Cut:          func() error { return nil },
			SaveUptime:   func() error { made.Add(1); return nil },
			FlushRef:     func() error { return nil },
			WakeDisk:     func() {},
			Shards: []Shard{{
				ID:           ids.ShardID("global"),
				IsGlobal:     true,
				Machine:      m,
				CommittedLSN: func() logentry.LSN { return 1 },
				WaitApplied:  func(logentry.LSN) <-chan struct{} { return closedChan },
				Checkpointed: func(logentry.LSN) error { return nil },
				LockApply: func() ApplyGuard {
					mu.Lock()
					return testApplyGuard{mu: &mu, saved: &saved}
				},
			}},
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
		})
		cp.Start()
		t.Cleanup(func() {
			if err := cp.Close(); err != nil {
				t.Error(err)
			}
		})

		cp.AfterApply(ids.ShardID("global"), 0)
		ex.RunUntilQuiet()
		if got := made.Load(); got != 1 {
			t.Fatalf("after stage checkpoint with committed>saved and pending>=amount, made = %d, want 1", got)
		}
		if got, ok := cp.due().Get(); !ok || got != ex.Elapsed()+30*time.Minute {
			t.Fatalf("due = (%v, %t), want %v", got, ok, ex.Elapsed()+30*time.Minute)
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
			Executor:      ex,
			Amount:        100,
			Interval:      time.Minute,
			PendingBytes:  func() int64 { return 0 },
			Cut:           func() error { return nil },
			SaveUptime:    func() error { return nil },
			FlushRef:      func() error { return nil },
			WakeDisk:      func() {},
			Shards:        nil,
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
		})
		cp.Start()
		t.Cleanup(func() {
			if err := cp.Close(); err != nil {
				t.Error(err)
			}
		})

		cp.SetDue()
		if got, ok := cp.due().Get(); !ok || got != ex.Elapsed()+time.Minute {
			t.Fatalf("due = (%v, %t), want %v", got, ok, ex.Elapsed()+time.Minute)
		}
		ex.RunUntilQuiet()
		if _, err := clk.Advance(time.Minute); err != nil {
			t.Fatal(err)
		}
		if steps := ex.RunUntilQuiet()[taskName]; steps == 0 {
			t.Fatalf("SetDue immediately after New did not wake %q task", taskName)
		}
		if cp.due().IsSome() {
			t.Fatalf("due after scheduled checkpoint = %v, want None", cp.due())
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
			Executor:      ex,
			Amount:        100,
			Interval:      30 * time.Minute,
			PendingBytes:  func() int64 { return 0 },
			Cut:           func() error { return nil },
			SaveUptime:    func() error { return nil },
			FlushRef:      func() error { return nil },
			WakeDisk:      func() {},
			Shards:        nil,
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
		})
		cp.Start()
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
			LeaderTime: ids.StampOf(clk.WallNow().Time()),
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
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return 1 },
			Cut:          func() error { return nil },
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
				WaitApplied:  func(logentry.LSN) <-chan struct{} { return closedChan },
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
		cp.Start()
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
		if cp.due().IsSome() {
			t.Fatalf("due = %v after aborted Checkpoint, want None", cp.due())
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
			LeaderTime: ids.StampOf(clk.WallNow().Time()),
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
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return 10 },
			Cut:          func() error { return nil },
			SaveUptime:   func() error { return nil },
			FlushRef:     func() error { return nil },
			WakeDisk:     func() {},
			Shards: []Shard{{
				ID:           ids.ShardID("global"),
				IsGlobal:     true,
				Machine:      m,
				CommittedLSN: func() logentry.LSN { return 1 },
				WaitApplied:  func(logentry.LSN) <-chan struct{} { return closedChan },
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
		cp.Start()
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
		var cpMu sync.Mutex
		var cpCalls1, cpCalls2 []logentry.LSN
		cp := New(Config{
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return 10 },
			Cut:          func() error { return nil },
			SaveUptime:   func() error { return nil },
			FlushRef:     func() error { return nil },
			WakeDisk:     func() {},
			Shards: []Shard{
				{
					ID:           ids.ShardID("global"),
					IsGlobal:     true,
					Machine:      m1,
					CommittedLSN: func() logentry.LSN { return 2 },
					WaitApplied:  func(logentry.LSN) <-chan struct{} { return closedChan },
					Checkpointed: func(lsn logentry.LSN) error {
						cpMu.Lock()
						cpCalls1 = append(cpCalls1, lsn)
						cpMu.Unlock()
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
					WaitApplied:  func(logentry.LSN) <-chan struct{} { return closedChan },
					Checkpointed: func(lsn logentry.LSN) error {
						cpMu.Lock()
						cpCalls2 = append(cpCalls2, lsn)
						cpMu.Unlock()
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
		cp.Start()
		t.Cleanup(func() {
			if err := cp.Close(); err != nil {
				t.Error(err)
			}
		})

		cp.TriggerAfterReplay()
		ex.RunUntilQuiet()
		if cp.due().IsSome() || len(cpCalls1) != 0 || len(cpCalls2) != 0 {
			t.Fatalf("startup checkpoint ran before replay: due=%v cp1=%v cp2=%v", cp.due(), cpCalls1, cpCalls2)
		}

		// Even if an unrelated checkpoint fires before replay finishes,
		// TriggerAfterReplay stays armed until every shard reaches its target.
		if err := cp.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if got, ok := cp.due().Get(); !ok || got != ex.Elapsed()+30*time.Minute {
			t.Fatalf("due after premature checkpoint = (%v, %t), want %v", got, ok, ex.Elapsed()+30*time.Minute)
		}

		nextStamp := ids.StampOf(clk.WallNow().Time())
		encode := func(k string) []byte {
			stamp := nextStamp
			nextStamp = nextStamp.Next()
			data, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: stamp,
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
		cp.AfterApply(ids.ShardID("global"), 1)
		if got, ok := cp.due().Get(); !ok || got != ex.Elapsed()+30*time.Minute {
			t.Fatalf("due after partial replay = (%v, %t), want %v", got, ok, ex.Elapsed()+30*time.Minute)
		}
		// Global finishes LSN 2, but shard_1 is still at 0 of 1.
		if err := m1.Apply(2, encode("b")); err != nil {
			t.Fatal(err)
		}
		cp.AfterApply(ids.ShardID("global"), 2)
		if got, ok := cp.due().Get(); !ok || got != ex.Elapsed()+30*time.Minute {
			t.Fatalf("due while shard_1 still lags = (%v, %t), want %v", got, ok, ex.Elapsed()+30*time.Minute)
		}
		// shard_1 satisfies its target via MarkSnapshotInstalled -> TriggerNow fires immediately.
		rel := cp.Acquire()
		cp.MarkSnapshotInstalled(ids.ShardID("shard_1"))
		rel()
		if got, ok := cp.due().Get(); !ok || got != ex.Elapsed() {
			t.Fatalf("due after all shards caught up = (%v, %t), want %v", got, ok, ex.Elapsed())
		}
		ex.RunUntilQuiet()
		if !slices.Equal(cpCalls1, []logentry.LSN{2}) {
			t.Fatalf("cpCalls1 = %v, want [2]", cpCalls1)
		}
	})
}

// During startup replay and afterward, AfterApply never waits for the
// checkpoint turn even when pending bytes exceed three times the amount; the
// replay completion trigger schedules one checkpoint on the stage.
func TestTheStartupReplayWaitsForNoCheckpoint(t *testing.T) {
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
		made := 0
		cp := New(Config{
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return 3 * 100 },
			Cut:          func() error { return nil },
			SaveUptime:   func() error { made++; return nil },
			FlushRef:     func() error { return nil },
			WakeDisk:     func() {},
			Shards: []Shard{{
				ID:           ids.ShardID("global"),
				IsGlobal:     true,
				Machine:      m,
				CommittedLSN: func() logentry.LSN { return 3 },
				WaitApplied:  func(logentry.LSN) <-chan struct{} { return closedChan },
				Checkpointed: func(logentry.LSN) error { return nil },
				LockApply: func() ApplyGuard {
					mu.Lock()
					return testApplyGuard{mu: &mu, saved: &saved}
				},
			}},
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
		})
		cp.Start()
		t.Cleanup(func() {
			if err := cp.Close(); err != nil {
				t.Error(err)
			}
		})
		cp.TriggerAfterReplay()
		release := cp.Acquire()
		for lsn := logentry.LSN(1); lsn <= 3; lsn++ {
			cp.AfterApply(ids.ShardID("global"), lsn)
		}
		if made != 0 {
			t.Fatalf("AfterApply ran %d inline checkpoints while turn was held, want 0", made)
		}
		release()
		ex.RunUntilQuiet()
		if made != 1 {
			t.Fatalf("the stage made %d checkpoints after replay completed, want 1", made)
		}
	})
}

// A Checkpoint called outside the background task must wake the task when it
// re-arms dueAt from zero so an idle task learns of the new deadline.
func TestCheckpointOutsideTaskWakesTaskForRearmedDeadline(t *testing.T) {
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
		var made atomic.Int64
		cp := New(Config{
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return 1 },
			Cut:          func() error { return nil },
			SaveUptime:   func() error { made.Add(1); return nil },
			FlushRef:     func() error { return nil },
			WakeDisk:     func() {},
			Shards: []Shard{{
				ID:           ids.ShardID("global"),
				IsGlobal:     true,
				Machine:      m,
				CommittedLSN: func() logentry.LSN { return 1 },
				WaitApplied:  func(logentry.LSN) <-chan struct{} { return closedChan },
				Checkpointed: func(logentry.LSN) error { return nil },
				LockApply: func() ApplyGuard {
					mu.Lock()
					return testApplyGuard{mu: &mu, saved: &saved}
				},
			}},
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
		})
		cp.Start()
		t.Cleanup(func() {
			if err := cp.Close(); err != nil {
				t.Error(err)
			}
		})

		if err := cp.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		cp.AfterApply(ids.ShardID("global"), 1)
		ex.RunUntilQuiet()
		if _, err := clk.Advance(31 * time.Minute); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := made.Load(); got != 2 {
			t.Fatalf("%d checkpoints are made after the deadline, want 2: the task never learned of the deadline", got)
		}
	})
}

// Checkpoint must clear amountDue so a stale amount request does not survive
// to the next apply when pending bytes are below the amount.
func TestCheckpointClearsStaleAmountDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		var pending atomic.Int64
		pending.Store(100)
		var made atomic.Int64
		cp := amountCheckpointer(t, ex, &pending, 0, &made)

		cp.AfterApply(ids.ShardID("global"), 1)
		if err := cp.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		cp.Start()
		pending.Store(99)
		cp.AfterApply(ids.ShardID("global"), 2)
		ex.RunUntilQuiet()
		if got := made.Load(); got != 1 {
			t.Fatalf("after Checkpoint cleared pending and next apply had pending=99 (<100), made = %d checkpoints, want 1", got)
		}
	})
}

func TestCheckpointedFailureRollsBackSavedAndRetries(t *testing.T) {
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
			LeaderTime: ids.StampOf(clk.WallNow().Time()),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("k"), Value: []byte("v")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(1, data); err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		var saved logentry.LSN
		wantErr := errors.New("checkpointed failed")
		failOnce := true
		var calls []logentry.LSN
		cp := New(Config{
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return 10 },
			Cut:          func() error { return nil },
			SaveUptime:   func() error { return nil },
			FlushRef:     func() error { return nil },
			WakeDisk:     func() {},
			Shards: []Shard{{
				ID:           ids.ShardID("global"),
				IsGlobal:     true,
				Machine:      m,
				CommittedLSN: func() logentry.LSN { return 1 },
				WaitApplied:  func(logentry.LSN) <-chan struct{} { return closedChan },
				Checkpointed: func(lsn logentry.LSN) error {
					calls = append(calls, lsn)
					if failOnce {
						failOnce = false
						return wantErr
					}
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
		if err := cp.Checkpoint(); !errors.Is(err, wantErr) {
			t.Fatalf("first Checkpoint err = %v, want %v", err, wantErr)
		}
		if saved != 0 {
			t.Fatalf("saved after failed Checkpointed = %d, want 0", saved)
		}
		if err := cp.Checkpoint(); err != nil {
			t.Fatalf("second Checkpoint err = %v", err)
		}
		if saved != 1 || !slices.Equal(calls, []logentry.LSN{1, 1}) {
			t.Fatalf("after retry: saved=%d calls=%v, want saved=1 calls=[1 1]", saved, calls)
		}
	})
}

func TestStageRemainsBusyAcrossPendingBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex, "global")

		enteredPending := make(chan struct{})
		releasePending := make(chan struct{})
		enterOnce := sync.OnceFunc(func() { close(enteredPending) })
		releaseOnce := sync.OnceFunc(func() { close(releasePending) })

		var mu sync.Mutex
		var saved logentry.LSN
		var cutCalls atomic.Int32
		var pauseNext atomic.Bool
		var pendingVal atomic.Int64
		pendingVal.Store(100)
		cp := New(Config{
			Executor: ex,
			Amount:   100,
			Interval: 30 * time.Minute,
			PendingBytes: func() int64 {
				if pauseNext.CompareAndSwap(true, false) {
					enterOnce()
					<-releasePending
				}
				return pendingVal.Load()
			},
			Cut: func() error {
				cutCalls.Add(1)
				return nil
			},
			SaveUptime: func() error { return nil },
			FlushRef:   func() error { return nil },
			WakeDisk:   func() {},
			Shards: []Shard{{
				ID:           ids.ShardID("global"),
				IsGlobal:     true,
				Machine:      m,
				CommittedLSN: func() logentry.LSN { return 0 },
				WaitApplied:  func(logentry.LSN) <-chan struct{} { return closedChan },
				Checkpointed: func(logentry.LSN) error { return nil },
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
		// Register releaseOnce last so LIFO cleanup unblocks PendingBytes before Close.
		t.Cleanup(releaseOnce)

		pauseNext.Store(true)
		cp.Start()
		cp.requestAmount()
		<-enteredPending

		// Direct Checkpoint calls consumeTriggers while loop() is paused inside
		// PendingBytes and still committed to running runStageCycle.
		if err := cp.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		select {
		case <-cp.caughtUp():
			t.Fatal("caughtUp reported idle while loop was paused in PendingBytes before running its cycle")
		default:
		}

		releaseOnce()
		ex.RunUntilQuiet()
		if got := cutCalls.Load(); got != 2 {
			t.Fatalf("cutCalls = %d, want 2 (direct Checkpoint plus stage cycle)", got)
		}
		select {
		case <-cp.caughtUp():
		default:
			t.Fatal("caughtUp did not report idle after stage cycle completed")
		}

		// When PendingBytes drops below Amount, loop() clears running and
		// reports idle again without running another cycle.
		pendingVal.Store(0)
		cp.requestAmount()
		ex.RunUntilQuiet()
		if got := cutCalls.Load(); got != 2 {
			t.Fatalf("cutCalls after below-amount trigger = %d, want 2", got)
		}
		select {
		case <-cp.caughtUp():
		default:
			t.Fatal("caughtUp did not report idle after below-amount check skipped cycle")
		}
	})
}

func TestCheckpointedCapsAtCutTarget(t *testing.T) {
	for _, tc := range []struct {
		name  string
		stage bool
	}{
		{name: "stage_cycle", stage: true},
		{name: "direct_checkpoint", stage: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				ex := background.New(background.Options{Clock: clk, Stepped: true})
				t.Cleanup(func() {
					if err := ex.Close(); err != nil {
						t.Error(err)
					}
				})
				m := openTestMachine(t, clk, ex, "global")
				nextStamp := ids.StampOf(clk.WallNow().Time())
				encode := func(k string) []byte {
					stamp := nextStamp
					nextStamp = nextStamp.Next()
					data, err := logentry.EncodeEntry(logentry.Entry{
						LeaderTime: stamp,
						Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte(k), Value: []byte("v")}},
					})
					if err != nil {
						t.Fatal(err)
					}
					return data
				}
				if err := m.Apply(1, encode("k1")); err != nil {
					t.Fatal(err)
				}

				var mu sync.Mutex
				var saved logentry.LSN
				var committed atomic.Uint64
				committed.Store(1)
				var pendingVal atomic.Int64
				pendingVal.Store(100)
				var injected atomic.Bool
				var cpCalls []logentry.LSN

				cp := New(Config{
					Executor:     ex,
					Amount:       100,
					Interval:     30 * time.Minute,
					PendingBytes: func() int64 { return pendingVal.Load() },
					Cut: func() error {
						// Commit and apply LSN 2 after readTargets captured LSN 1
						// so LSN 2 is outside this Cut boundary.
						if injected.CompareAndSwap(false, true) {
							if err := m.Apply(2, encode("k2")); err != nil {
								return err
							}
							committed.Store(2)
						}
						return nil
					},
					SaveUptime: func() error { return nil },
					FlushRef:   func() error { return nil },
					WakeDisk:   func() {},
					Shards: []Shard{{
						ID:           ids.ShardID("global"),
						IsGlobal:     true,
						Machine:      m,
						CommittedLSN: func() logentry.LSN { return logentry.LSN(committed.Load()) },
						WaitApplied:  func(logentry.LSN) <-chan struct{} { return closedChan },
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

				if tc.stage {
					cp.Start()
					cp.requestAmount()
					ex.RunUntilQuiet()
				} else {
					if err := cp.Checkpoint(); err != nil {
						t.Fatalf("Checkpoint: %v", err)
					}
				}
				if len(cpCalls) != 1 || cpCalls[0] != 1 {
					t.Fatalf("first Checkpointed calls = %v, want [1] (capped at Cut target)", cpCalls)
				}
				mu.Lock()
				gotSaved := saved
				mu.Unlock()
				if gotSaved != 1 {
					t.Fatalf("saved after first checkpoint = %d, want 1", gotSaved)
				}

				if err := cp.Checkpoint(); err != nil {
					t.Fatalf("second Checkpoint: %v", err)
				}
				if len(cpCalls) != 2 || cpCalls[1] != 2 {
					t.Fatalf("Checkpointed calls after second checkpoint = %v, want [1 2]", cpCalls)
				}
			})
		})
	}
}

type wallJumpClock struct {
	*clock.Virtual
	wallOffset atomic.Int64
}

func (c *wallJumpClock) WallNow() clock.Wall {
	return c.Virtual.WallNow().Add(time.Duration(c.wallOffset.Load()))
}

func TestPeriodicCheckpointIgnoresBackwardWallJump(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		clk := &wallJumpClock{Virtual: v}
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		var pending atomic.Int64
		var made atomic.Int64
		cp := amountCheckpointer(t, ex, &pending, 0, &made)
		cp.Start()
		const period = 30 * time.Minute

		cp.SetDue()
		ex.RunUntilQuiet()
		clk.wallOffset.Store(-int64(time.Hour))

		// First period runs checkpoint 1; arm again and run second period.
		if _, err := v.Advance(period); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := made.Load(); got != 1 {
			t.Fatalf("checkpoints after 1 period with -1h wall jump = %d, want 1", got)
		}
		cp.SetDue()
		ex.RunUntilQuiet()
		if _, err := v.Advance(period); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := made.Load(); got != 2 {
			t.Fatalf("checkpoints after 2 periods with -1h wall jump = %d, want 2", got)
		}
	})
}

func TestTimerStepReturnsUntilDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: v, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		var pending atomic.Int64
		var made atomic.Int64
		cp := amountCheckpointer(t, ex, &pending, 0, &made)
		cp.Start()
		const period = 30 * time.Minute

		cp.SetDue()
		due, ok := cp.due().Get()
		if !ok {
			t.Fatal("due is None after SetDue")
		}
		next, err := cp.timerStep(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		got, hasUntil := next.Until.Get()
		if !hasUntil || got != due || next.After != 0 || next.More {
			t.Fatalf("timerStep() = %+v, want Until=%s with After=0 and More=false", next, due)
		}
		if _, err := v.Advance(period); err != nil {
			t.Fatal(err)
		}
		next, err = cp.timerStep(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if next.More || next.After != 0 || next.Until.IsSome() {
			t.Fatalf("timerStep() at due = %+v, want idle Next", next)
		}
		ex.RunUntilQuiet()
		if got := made.Load(); got != 1 {
			t.Fatalf("checkpoints after due elapsed = %d, want 1", got)
		}
	})
}
