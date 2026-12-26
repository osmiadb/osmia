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
			Clock:        clk,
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

// amountCheckpointer returns a Checkpointer of no shard with the amount 100,
// whose pending bytes are *pending. Each checkpoint adds one to *made, sets
// *pending to left, and flushes nothing.
func amountCheckpointer(t *testing.T, ex *background.Executor, clk clock.Clock, pending *atomic.Int64, left int64, made *atomic.Int64) *Checkpointer {
	t.Helper()
	cp := New(Config{
		Clock:        clk,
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
		cp := amountCheckpointer(t, ex, clk, &pending, 0, &made)
		cp.Start()
		for _, c := range []struct {
			name            string
			before, pending int64
			want            int64
		}{
			{"both under the amount", 98, 99, 0},
			{"the bytes before the apply under the amount", 99, 120, 0},
			{"the bytes now under the amount", 100, 99, 0},
			{"both at the amount", 100, 100, 1},
			{"both one byte under the limit", limitAmounts*100 - 1, limitAmounts*100 - 1, 2},
		} {
			pending.Store(c.pending)
			before := made.Load()
			// Hold turn across AfterApply so any inline checkpoint would block.
			release := cp.Acquire()
			if err := cp.AfterApply(ids.ShardID("global"), 1, c.before); err != nil {
				t.Fatal(err)
			}
			if made.Load() != before {
				t.Fatalf("%s: AfterApply made a checkpoint", c.name)
			}
			if cp.due().IsZero() {
				t.Fatalf("%s: AfterApply did not arm the deadline", c.name)
			}
			release()
			ex.RunUntilQuiet()
			if got := made.Load(); got != c.want {
				t.Fatalf("%s: %d checkpoints are made, want %d", c.name, got, c.want)
			}
		}
		if !cp.due().IsZero() {
			t.Fatalf("due = %v after the last checkpoint, want zero", cp.due())
		}
	})
}

// An apply at limitAmounts times the amount makes the checkpoint itself: the
// stage does not run here.
func TestAfterApplyMakesTheCheckpointAtTheLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		var pending atomic.Int64
		pending.Store(limitAmounts * 100)
		var made atomic.Int64
		cp := amountCheckpointer(t, ex, clk, &pending, 0, &made)
		if err := cp.AfterApply(ids.ShardID("global"), 1, pending.Load()); err != nil {
			t.Fatal(err)
		}
		if got := made.Load(); got != 1 {
			t.Fatalf("AfterApply at the limit made %d checkpoints, want 1", got)
		}
		cp.Start()
		ex.RunUntilQuiet()
		if got := made.Load(); got != 1 {
			t.Fatalf("the stage made %d checkpoints after the one of the apply, want none", got-1)
		}
	})
}

// The applies of several shards reach the limit while one checkpoint holds
// the turn. That checkpoint takes the pending bytes under the limit, so none
// of them makes another one.
func TestTheAppliesThatWaitedForACheckpointMakeNoOther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		var pending atomic.Int64
		pending.Store(limitAmounts * 100)
		var made atomic.Int64
		cp := amountCheckpointer(t, ex, clk, &pending, 0, &made)
		release := cp.Acquire()
		done := make(chan error, 3)
		for i := range cap(done) {
			go func() { done <- cp.AfterApply(ids.ShardID("global"), logentry.LSN(i+1), limitAmounts*100) }()
		}
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("an apply at the limit did not wait for the turn")
		}
		pending.Store(limitAmounts*100 - 1)
		release()
		for range cap(done) {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		if got := made.Load(); got != 0 {
			t.Fatalf("the applies made %d checkpoints after the turn, want none", got)
		}
		cp.Start()
		ex.RunUntilQuiet()
		if got := made.Load(); got != 1 {
			t.Fatalf("the stage made %d checkpoints for the remaining bytes above amount, want 1", got)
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
		cp := amountCheckpointer(t, ex, clk, &pending, 150, &made)
		cp.Start()
		for want := int64(1); want <= 2; want++ {
			if err := cp.AfterApply(ids.ShardID("global"), logentry.LSN(want), pending.Load()); err != nil {
				t.Fatal(err)
			}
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
			Clock:        clk,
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

		if err := cp.AfterApply(ids.ShardID("global"), 0, 150); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := made.Load(); got != 1 {
			t.Fatalf("after stage checkpoint with committed>saved and pending>=amount, made = %d, want 1", got)
		}
		if got, want := cp.due(), clk.Now().Add(30*time.Minute); !got.Equal(want) {
			t.Fatalf("due = %v, want %v", got, want)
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
			Clock:        clk,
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

// While the startup replay runs, an apply at the limit of the pending bytes
// does not wait for the turn: a checkpoint at each replayed entry would free
// no segment. The last apply of the replay and the ones after it wait.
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
			Clock:        clk,
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return limitAmounts * 100 },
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
		t.Cleanup(func() {
			if err := cp.Close(); err != nil {
				t.Error(err)
			}
		})
		cp.TriggerAfterReplay()
		release := cp.Acquire()
		done := make(chan error, 1)
		for lsn := logentry.LSN(1); lsn <= 3; lsn++ {
			go func() { done <- cp.AfterApply(ids.ShardID("global"), lsn, limitAmounts*100) }()
			synctest.Wait()
			if waits := len(done) == 0; waits != (lsn == 3) {
				t.Fatalf("the apply of LSN %d of a replay up to LSN 3 waits for the turn: %v", lsn, waits)
			}
			if lsn < 3 {
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}
		}
		release()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if made != 1 {
			t.Fatalf("the applies made %d checkpoints, want the one after the replay", made)
		}
	})
}

// On the first apply after startup or after a checkpoint (when dueAt is zero),
// pendingBefore < amount and pendingBytes >= amount must not trigger an
// amount-driven checkpoint because the timer-arm wake from SetDue is not an
// amount request.
func TestFirstApplyAfterCheckpointHonorsPendingBeforeSample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		var pending atomic.Int64
		pending.Store(120)
		var made atomic.Int64
		cp := amountCheckpointer(t, ex, clk, &pending, 0, &made)
		cp.Start()

		if err := cp.AfterApply(ids.ShardID("global"), 1, 99); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := made.Load(); got != 0 {
			t.Fatalf("AfterApply with pendingBefore=99 (<100) and dueAt=0 triggered %d checkpoint(s), want 0", got)
		}
	})
}

// When an in-flight Checkpoint lowers pendingBytes from >= limitAmounts*amount
// into [amount, limitAmounts*amount) while dueAt is already armed, an
// AfterApply that waited on Acquire must wake the task so the remaining bytes
// are checkpointed without waiting for the time-driven deadline.
func TestAfterApplyAtLimitWakesTaskWhenPendingDropsBetweenAmountAndLimit(t *testing.T) {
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
		var pending atomic.Int64
		pending.Store(50)
		var made atomic.Int64
		inSave := make(chan struct{})
		releaseSave := make(chan struct{})
		holdFirst := true

		cp := New(Config{
			Clock:        clk,
			Executor:     ex,
			Amount:       100,
			Interval:     25 * time.Minute,
			PendingBytes: pending.Load,
			Cut:          func() error { return nil },
			SaveUptime: func() error {
				made.Add(1)
				if holdFirst {
					holdFirst = false
					close(inSave)
					<-releaseSave
					pending.Add(-60)
				}
				return nil
			},
			FlushRef: func() error { return nil },
			WakeDisk: func() {},
			Shards: []Shard{{
				ID:           ids.ShardID("global"),
				IsGlobal:     true,
				Machine:      m,
				CommittedLSN: func() logentry.LSN { return 2 },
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

		cpDone := make(chan error, 1)
		go func() { cpDone <- cp.Checkpoint() }()
		<-inSave

		// A small apply while pending < amount arms dueAt and leaves the stage
		// sleeping until the time-driven deadline.
		if err := cp.AfterApply(ids.ShardID("global"), 1, 50); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()

		// Concurrent commits push pending to 410 (>= limitAmounts*100 = 400).
		pending.Store(410)
		applyDone := make(chan error, 1)
		go func() { applyDone <- cp.AfterApply(ids.ShardID("global"), 2, 410) }()
		synctest.Wait()
		if len(applyDone) != 0 {
			t.Fatal("AfterApply at limit did not wait for in-flight Checkpoint")
		}

		// In-flight Checkpoint drops pending from 410 to 350 (in [amount, limit)).
		close(releaseSave)
		if err := <-cpDone; err != nil {
			t.Fatal(err)
		}
		if err := <-applyDone; err != nil {
			t.Fatal(err)
		}

		ex.RunUntilQuiet()
		if got := made.Load(); got != 2 {
			t.Fatalf("after Checkpoint left pending=%d (>= amount=100) and AfterApply returned, made = %d checkpoints, want 2 (task asleep until %v)", pending.Load(), got, cp.due())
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
			Clock:        clk,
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
		if err := cp.AfterApply(ids.ShardID("global"), 1, 1); err != nil {
			t.Fatal(err)
		}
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
// and bypass pendingBefore on the next apply.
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
		cp := amountCheckpointer(t, ex, clk, &pending, 0, &made)

		if err := cp.AfterApply(ids.ShardID("global"), 1, 100); err != nil {
			t.Fatal(err)
		}
		if err := cp.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		cp.Start()
		pending.Store(120)
		if err := cp.AfterApply(ids.ShardID("global"), 2, 99); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := made.Load(); got != 1 {
			t.Fatalf("after Checkpoint cleared pending and next apply had pendingBefore=99 (<100), made = %d checkpoints, want 1", got)
		}
	})
}

// When an inline checkpoint in AfterApply re-arms dueAt after the task went
// idle on a zero deadline, AfterApply must wake the task so the new deadline
// is not lost.
func TestAfterApplyInlineCheckpointWakesTaskForRearmedDeadline(t *testing.T) {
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
		var committedMu sync.Mutex
		var committed logentry.LSN
		var pending atomic.Int64
		var made atomic.Int64
		inFirstSave := make(chan struct{})
		releaseFirstSave := make(chan struct{})

		cp := New(Config{
			Clock:        clk,
			Executor:     ex,
			Amount:       100,
			Interval:     30 * time.Minute,
			PendingBytes: pending.Load,
			Cut:          func() error { return nil },
			SaveUptime: func() error {
				switch made.Add(1) {
				case 1:
					close(inFirstSave)
					<-releaseFirstSave
				case 2:
					committedMu.Lock()
					committed = 1
					committedMu.Unlock()
					pending.Store(0)
				}
				return nil
			},
			FlushRef: func() error { return nil },
			WakeDisk: func() {},
			Shards: []Shard{{
				ID:       ids.ShardID("global"),
				IsGlobal: true,
				Machine:  m,
				CommittedLSN: func() logentry.LSN {
					committedMu.Lock()
					defer committedMu.Unlock()
					return committed
				},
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

		release := cp.Acquire()
		cpDone := make(chan error, 1)
		go func() { cpDone <- cp.Checkpoint() }()
		synctest.Wait()
		if len(cpDone) != 0 {
			t.Fatal("Checkpoint did not wait for Acquire")
		}

		pending.Store(limitAmounts * 100)
		applyDone := make(chan error, 1)
		go func() { applyDone <- cp.AfterApply(ids.ShardID("global"), 1, limitAmounts*100) }()
		synctest.Wait()
		if len(applyDone) != 0 {
			t.Fatal("AfterApply at limit did not wait for Acquire")
		}
		if cp.due().IsZero() {
			t.Fatal("AfterApply did not arm dueAt before waiting for Acquire")
		}

		// Releasing turn lets the queued Checkpoint run first; it clears dueAt
		// and pauses in SaveUptime while the timer task steps and goes idle.
		release()
		<-inFirstSave
		if steps := ex.RunUntilQuiet()[taskName]; steps == 0 {
			t.Fatal("checkpoint task did not step while first checkpoint held SaveUptime")
		}

		close(releaseFirstSave)
		if err := <-cpDone; err != nil {
			t.Fatal(err)
		}
		if err := <-applyDone; err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := made.Load(); got != 2 {
			t.Fatalf("after queued Checkpoint and inline AfterApply checkpoint, made = %d, want 2", got)
		}
		if cp.due().IsZero() {
			t.Fatal("inline AfterApply checkpoint did not re-arm dueAt when CommittedLSN rose")
		}

		if _, err := clk.Advance(31 * time.Minute); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := made.Load(); got != 3 {
			t.Fatalf("%d checkpoints are made after the deadline, want 3: inline AfterApply checkpoint did not wake the task", got)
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
			LeaderTime: clk.Now(),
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
			Clock:        clk,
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
			Clock:    clk,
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
