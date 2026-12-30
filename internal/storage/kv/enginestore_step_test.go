package kv

import (
	"bytes"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
)

func TestEngineStoreStepReturnsUntilDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		ex := background.New(background.Options{Clock: v})
		ex.Pause(background.Maintenance)

		f := base.LoadFixed(0)
		f.DataFileSizeTarget = 1 << 10
		f.DataBlockSizeTarget = 256
		f.BackgroundSpeed = 1 << 20
		f.MemtableSize = 64 << 10
		f.Level0MergeRuns = 2

		pool := NewPoolWith(f)
		s, err := OpenWith(vfs.NewMem(), "kv", Options{
			Clock:    v,
			Group:    keyspace.Group,
			Executor: ex,
			Pool:     pool,
		}, &f)
		if err != nil {
			_ = pool.Close()
			_ = ex.Close()
			t.Fatalf("OpenWith: %v", err)
		}
		other := pool.Turn(func() {})
		t.Cleanup(func() {
			s.pace.end.Store(0)
			other.Leave()
			if err := s.Close(); err != nil {
				t.Errorf("s.Close: %v", err)
			}
			if err := pool.Close(); err != nil {
				t.Errorf("pool.Close: %v", err)
			}
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})

		writeRun := func(first int) {
			for i := first; i < first+50; i++ {
				var b Batch
				b.Set(fmt.Appendf(nil, "key %05d", i), bytes.Repeat([]byte{'v'}, 40))
				b.SetApplied(fmt.Appendf(nil, "batch %d", i))
				if err := s.Write(&b); err != nil {
					t.Fatalf("Write: %v", err)
				}
			}
			if err := s.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
		}
		writeRun(0)
		writeRun(25)

		p, err := s.e.Plan()
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		if p.Frozen || p.Kind == engine.StepNone || p.Urgent {
			t.Fatalf("Plan = %+v, want non-frozen non-urgent pending step", p)
		}

		if _, err := v.Advance(3 * time.Second); err != nil {
			t.Fatal(err)
		}
		now := ex.Elapsed()

		wantPace := now + 5*time.Second
		s.pace.end.Store(int64(wantPace))
		next, err := s.step(t.Context())
		if err != nil {
			t.Fatalf("paced step: %v", err)
		}
		if next != background.Until(wantPace) {
			t.Fatalf("paced step() = %+v, want Until(%s)", next, wantPace)
		}

		s.pace.end.Store(0)
		ok, _ := other.Claim(now)
		if !ok {
			t.Fatal("other.Claim failed on idle pool")
		}
		other.Done(now, 4<<20)
		wantTurn := now + 4*time.Second
		next, err = s.step(t.Context())
		if err != nil {
			t.Fatalf("turn-paced step: %v", err)
		}
		if next != background.Until(wantTurn) {
			t.Fatalf("turn-paced step() = %+v, want Until(%s)", next, wantTurn)
		}
	})
}
