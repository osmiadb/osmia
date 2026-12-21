package colbuild

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestRewriteCandidateOrdering(t *testing.T) {
	now := time.Unix(1_000_000, 0).UTC()
	markedHigh := statemachine.ColumnarPart{
		Meta:             &internalv1.ColumnarPartMeta{RowCount: 100, MarkedRows: 20},
		OldestMarkMicros: ids.EpochMicrosOf(now),
	}
	markedOld := statemachine.ColumnarPart{
		Meta:             &internalv1.ColumnarPartMeta{RowCount: 100, MarkedRows: 1},
		OldestMarkMicros: ids.EpochMicrosOf(now.Add(-MarkRewriteAge)),
	}
	deleted := statemachine.ColumnarPart{
		Meta:             &internalv1.ColumnarPartMeta{RowCount: 100, OldestDeletedAtMicros: 1},
		OldestMarkMicros: ids.EpochMicrosOf(now),
	}
	markedLow := statemachine.ColumnarPart{
		Meta:             &internalv1.ColumnarPartMeta{RowCount: 100, MarkedRows: 19},
		OldestMarkMicros: ids.EpochMicrosOf(now.Add(-MarkRewriteAge + time.Second)),
	}

	if _, ok := rewriteCandidate([]statemachine.ColumnarPart{markedLow}, now); ok {
		t.Fatal("rewriteCandidate selected part below ratio and age thresholds")
	}
	if p, ok := rewriteCandidate([]statemachine.ColumnarPart{markedLow, markedHigh}, now); !ok || p.Meta.GetMarkedRows() != 20 {
		t.Fatalf("rewriteCandidate(markedHigh) = (%+v, %v), want MarkedRows=20", p, ok)
	}
	if p, ok := rewriteCandidate([]statemachine.ColumnarPart{markedLow, markedOld}, now); !ok || p.Meta.GetMarkedRows() != 1 {
		t.Fatalf("rewriteCandidate(markedOld) = (%+v, %v), want MarkedRows=1", p, ok)
	}
	if p, ok := rewriteCandidate([]statemachine.ColumnarPart{markedHigh, deleted}, now); !ok || p.Meta.GetOldestDeletedAtMicros() != 1 {
		t.Fatalf("rewriteCandidate(deleted) = (%+v, %v), want deleted part first", p, ok)
	}
}

func TestIgnoreStale(t *testing.T) {
	if err := ignoreStale(statemachine.ErrProjectionStale); err != nil {
		t.Fatalf("ignoreStale(ErrProjectionStale) = %v, want nil", err)
	}
	other := errors.New("io failed")
	if !errors.Is(ignoreStale(other), other) {
		t.Fatalf("ignoreStale(other) = %v, want %v", ignoreStale(other), other)
	}
}

func TestAcquireShardSerializesTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vc := clock.NewVirtual(clock.Real{})
		exec := background.New(background.Options{Clock: vc})
		defer func() {
			if err := exec.Close(); err != nil {
				t.Error(err)
			}
		}()
		pool := kv.NewPool(kv.PoolOptions{})
		defer func() {
			if err := pool.Close(); err != nil {
				t.Error(err)
			}
		}()
		r := New(Config{
			Clock:    vc,
			Executor: exec,
			Pool:     pool,
			Cache:    columnar.NewChunkCache(0),
			DataShards: []Shard{{
				ID:        "shard_1",
				Machine:   nil,
				LockApply: nil,
				FreeSpace: func() (opt.Val[uint64], error) { return opt.None[uint64](), nil },
			}},
			AllMachines:   nil,
			Checkpoint:    func() error { return nil },
			SetDue:        func() {},
			StopOnFailure: func(error) {},
		})

		release1 := r.AcquireShard("shard_1")
		entered := make(chan struct{})
		w := testworkers.Start(1, func(int) error {
			release2 := r.AcquireShard("shard_1")
			close(entered)
			release2()
			return nil
		})
		synctest.Wait()
		select {
		case <-entered:
			release1()
			_ = w.Wait()
			t.Fatal("second AcquireShard did not block while first turn was held")
		default:
		}
		release1()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		default:
			t.Fatal("second AcquireShard did not proceed after release")
		}
		// Non-data shards return a no-op release.
		r.AcquireShard("meta")()
	})
}

func TestAMarkThatComesDueDuringAPassKeepsTheTaskAwake(t *testing.T) {
	vc := clock.NewVirtual(clock.Real{})
	exec := background.New(background.Options{Clock: vc})
	defer func() {
		if err := exec.Close(); err != nil {
			t.Error(err)
		}
	}()
	pool := kv.NewPool(kv.PoolOptions{})
	defer func() {
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	}()
	sm, err := statemachine.Open(vfs.NewMem(), "global", statemachine.Options{
		Tables: kv.Options{Clock: vc, Pool: pool, Executor: exec},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := sm.Close(); cerr != nil {
			t.Error(cerr)
		}
	}()
	r := New(Config{
		Clock:    vc,
		Executor: exec,
		Pool:     pool,
		Cache:    columnar.NewChunkCache(0),
		DataShards: []Shard{{
			ID:      "global",
			Machine: sm,
			LockApply: func() func() {
				return func() {}
			},
			FreeSpace: func() (opt.Val[uint64], error) { return opt.None[uint64](), nil },
		}},
		AllMachines:   []*statemachine.Machine{sm},
		Checkpoint:    func() error { return nil },
		SetDue:        func() {},
		StopOnFailure: func(error) {},
	})
	r.Start()
	defer func() {
		if cerr := r.Close(); cerr != nil {
			t.Error(cerr)
		}
	}()
	r.inPass, r.busy, r.shard = true, false, 0
	r.armed.Store(false)
	r.due = vc.Now()
	next, err := r.step(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if r.inPass || !next.More {
		t.Fatalf("after a pass with a due mark Step returned %+v (inPass=%v), want More=true and inPass=false", next, r.inPass)
	}
}

func TestDiskFullUsesFreeSpace(t *testing.T) {
	var r Runner
	ioErr := errors.New("statfs failed")
	for _, tc := range []struct {
		name      string
		freeSpace func() (opt.Val[uint64], error)
		wantFull  bool
		wantErr   bool
	}{
		{"none", func() (opt.Val[uint64], error) { return opt.None[uint64](), nil }, false, false},
		{"below_threshold", func() (opt.Val[uint64], error) { return opt.Some[uint64](SealRoomBytes - 1), nil }, true, false},
		{"at_threshold", func() (opt.Val[uint64], error) { return opt.Some[uint64](SealRoomBytes), nil }, false, false},
		{"error", func() (opt.Val[uint64], error) { return opt.None[uint64](), ioErr }, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sh := Shard{ID: "shard_1", Machine: nil, LockApply: nil, FreeSpace: tc.freeSpace}
			full, err := r.diskFull(sh)
			if tc.wantErr {
				if !errors.Is(err, ioErr) || !errors.Is(err, diskerr.ErrDataCorrupted) {
					t.Fatalf("diskFull err = %v, want ErrDataCorrupted wrapping %v", err, ioErr)
				}
				return
			}
			if err != nil || full != tc.wantFull {
				t.Fatalf("diskFull = (%v, %v), want (%v, nil)", full, err, tc.wantFull)
			}
		})
	}
}
