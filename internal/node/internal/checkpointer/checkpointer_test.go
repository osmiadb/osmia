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
			Interval:     30 * time.Minute,
			PendingBytes: func() int64 { return 42 },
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
				LockApply: func() func() {
					mu.Lock()
					return mu.Unlock
				},
				Saved:    func() logentry.LSN { return saved },
				SetSaved: func(lsn logentry.LSN) { saved = lsn },
			}},
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
		})
		cp.Start()
		t.Cleanup(func() {
			if err := cp.Close(); err != nil {
				t.Error(err)
			}
		})

		if !cp.Due().IsZero() {
			t.Fatalf("initial Due = %v, want zero", cp.Due())
		}
		if err := cp.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if got, want := cp.Due(), clk.Now().Add(30*time.Minute); !got.Equal(want) {
			t.Fatalf("Due after checkpoint with committed>saved = %v, want %v", got, want)
		}
		// Second SetDue does not push deadline forward.
		if _, err := clk.Advance(time.Minute); err != nil {
			t.Fatal(err)
		}
		want := cp.Due()
		cp.SetDue()
		if !cp.Due().Equal(want) {
			t.Fatalf("SetDue overwrote armed deadline: got %v, want %v", cp.Due(), want)
		}
		if refFlushed != 0 || len(cpCalls) != 0 {
			t.Fatalf("empty machine flushed ref %d times and checkpointed %v, want 0 and []", refFlushed, cpCalls)
		}
		// Clearing committed <= saved leaves Due zero after the next checkpoint.
		committed = 0
		if err := cp.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if !cp.Due().IsZero() {
			t.Fatalf("Due after checkpoint with committed==saved = %v, want zero", cp.Due())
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
			Interval:      30 * time.Minute,
			PendingBytes:  func() int64 { return 0 },
			FlushRef:      func() error { return nil },
			Shards:        nil,
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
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
