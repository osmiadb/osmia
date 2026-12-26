package kv

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func TestPoolStepGateDirectPriorityOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newPoolStepGate()
		holder, ok := g.tryAcquire()
		if !ok {
			t.Fatal("tryAcquire failed on idle gate")
		}

		var urgentWoken, normalWoken atomic.Bool
		urgentW := &stepWaiter{wake: func() { urgentWoken.Store(true) }}
		normalW := &stepWaiter{wake: func() { normalWoken.Store(true) }}
		if _, ok := g.claimTask(urgentW, stepPrioUrgent); ok {
			t.Fatal("urgent waiter unexpectedly acquired busy gate")
		}
		if _, ok := g.claimTask(normalW, stepPrioNormal); ok {
			t.Fatal("normal waiter unexpectedly acquired busy gate")
		}

		// Queue flush waiter AFTER urgent and normal waiters are already queued.
		flushRes := make(chan *stepLease, 1)
		go func() {
			l, ok := g.waitFlush(t.Context(), nil)
			if !ok {
				flushRes <- nil
				return
			}
			flushRes <- l
		}()
		synctest.Wait()

		holder.release()
		synctest.Wait()
		if urgentWoken.Load() || normalWoken.Load() {
			t.Fatalf("lower-priority waiter woken ahead of flush: urgent=%t normal=%t", urgentWoken.Load(), normalWoken.Load())
		}
		flushLease := <-flushRes
		if flushLease == nil {
			t.Fatal("flush waiter did not receive lease")
		}

		// Releasing flush hands off to urgent ahead of normal.
		flushLease.release()
		if !urgentWoken.Load() || normalWoken.Load() {
			t.Fatalf("expected urgent woken before normal: urgent=%t normal=%t", urgentWoken.Load(), normalWoken.Load())
		}
		urgentLease, ok := g.claimTask(urgentW, stepPrioUrgent)
		if !ok {
			t.Fatal("urgent waiter could not claim handed-off lease")
		}

		// Releasing urgent hands off to normal.
		urgentLease.release()
		if !normalWoken.Load() {
			t.Fatal("expected normal waiter woken after urgent released")
		}
		normalLease, ok := g.claimTask(normalW, stepPrioNormal)
		if !ok {
			t.Fatal("normal waiter could not claim handed-off lease")
		}
		normalLease.release()

		// Context and brokenCtx cancellation both unblock waitFlush without leaking the waiter.
		holder2, ok := g.tryAcquire()
		if !ok {
			t.Fatal("tryAcquire failed after all releases")
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancelDone := make(chan bool, 1)
		go func() {
			_, got := g.waitFlush(ctx, nil)
			cancelDone <- got
		}()
		synctest.Wait()
		cancel()
		if got := <-cancelDone; got {
			t.Fatal("canceled waitFlush returned acquired=true")
		}

		brokenCtx, cancelBroken := context.WithCancel(t.Context())
		brokenDone := make(chan bool, 1)
		go func() {
			_, got := g.waitFlush(t.Context(), brokenCtx)
			brokenDone <- got
		}()
		synctest.Wait()
		cancelBroken()
		if got := <-brokenDone; got {
			t.Fatal("broken waitFlush returned acquired=true")
		}
		holder2.release()
	})
}

// TestPoolStepGateFlushDoesNotWaitForUnscheduledTask verifies that releasing
// the gate to a queued task waiter leaves the gate acquirable by waitFlush
// until the task actually runs, and that leaveTask wakes the next waiter.
func TestPoolStepGateFlushDoesNotWaitForUnscheduledTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newPoolStepGate()
		holder, ok := g.tryAcquire()
		if !ok {
			t.Fatal("tryAcquire failed on idle gate")
		}
		var urgentWakes, normalWakes atomic.Int32
		urgentW := &stepWaiter{wake: func() { urgentWakes.Add(1) }}
		normalW := &stepWaiter{wake: func() { normalWakes.Add(1) }}
		if _, ok := g.claimTask(urgentW, stepPrioUrgent); ok {
			t.Fatal("urgent waiter unexpectedly acquired busy gate")
		}
		if _, ok := g.claimTask(normalW, stepPrioNormal); ok {
			t.Fatal("normal waiter unexpectedly acquired busy gate")
		}

		// Releasing holder wakes urgentW without reserving the gate for it.
		holder.release()
		if got := urgentWakes.Load(); got != 1 {
			t.Fatalf("urgentWakes = %d, want 1", got)
		}
		if got := normalWakes.Load(); got != 0 {
			t.Fatalf("normalWakes = %d, want 0", got)
		}

		// Before urgentW runs (as in stepped mode or while Maintenance is
		// paused), waitFlush must acquire the gate immediately instead of
		// blocking behind the unscheduled task.
		flushDone := make(chan *stepLease, 1)
		go func() {
			l, ok := g.waitFlush(t.Context(), nil)
			if !ok {
				flushDone <- nil
				return
			}
			flushDone <- l
		}()
		synctest.Wait()
		select {
		case flushLease := <-flushDone:
			if flushLease == nil {
				t.Fatal("waitFlush failed while only an unscheduled task waited")
			}
			flushLease.release()
		default:
			t.Fatal("waitFlush blocked behind unscheduled task waiter")
		}
		// Releasing flush wakes urgentW again because urgentW stayed queued.
		if got := urgentWakes.Load(); got != 2 {
			t.Fatalf("urgentWakes after flush release = %d, want 2", got)
		}

		// Leaving the head task waiter while idle wakes normalW.
		g.leaveTask(urgentW)
		if got := normalWakes.Load(); got != 1 {
			t.Fatalf("normalWakes after urgent leaveTask = %d, want 1", got)
		}
		normalLease, ok := g.claimTask(normalW, stepPrioNormal)
		if !ok {
			t.Fatal("normalW could not acquire idle gate after urgentW left")
		}
		normalLease.release()
	})
}

func TestEngineHelpReleasesStepSlotBeforeAfterFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := base.LoadFixed(0)
		f.DataFileSizeTarget = 512
		f.DataBlockSizeTarget = 128
		f.MemtableSize = 32 << 10
		f.BlockCacheSize = 8 << 10
		f.OpenFilesMax = 4
		f.BackgroundSpeed = 0
		pool := newPool(f, func() int64 { return 1 }, nil)
		t.Cleanup(func() { _ = pool.Close() })
		v := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, v)

		afterEntered, afterRelease := make(chan struct{}), make(chan struct{})
		afterOnce := sync.OnceFunc(func() { close(afterRelease) })
		probeEntered := make(chan struct{})
		probeOnce := sync.OnceFunc(func() { close(probeEntered) })

		open := func(dir string, before func() error, after func(uint64)) *EngineStore {
			s, err := Open(vfs.NewMem(), dir, Options{
				Clock: v, Group: keyspace.Group, Pool: pool, Executor: ex,
				BeforeFlush: before, AfterFlush: after, fixed: &f,
			})
			if err != nil {
				t.Fatalf("Open(%s): %v", dir, err)
			}
			t.Cleanup(func() { _ = s.Close() })
			return s
		}

		sVictim := open("victim", nil, func(uint64) {
			close(afterEntered)
			<-afterRelease
		})
		sWriter := open("writer", nil, nil)
		sProbe := open("probe", func() error {
			probeOnce()
			return nil
		}, nil)
		// LIFO cleanup unblocks sVictim's AfterFlush before Close runs.
		t.Cleanup(afterOnce)

		// Put bytes in sVictim without freezing so sWriter's Write invokes Engine.help on sVictim.
		var vb Batch
		vb.Set([]byte("k"), []byte("v"))
		if err := sVictim.Write(&vb); err != nil {
			t.Fatal(err)
		}

		writeDone := make(chan error, 1)
		go func() {
			var wb Batch
			wb.Set([]byte("w"), []byte("x"))
			writeDone <- sWriter.Write(&wb)
		}()
		<-afterEntered

		// While sVictim's Engine.help flush is blocked in AfterFlush, the Pool step
		// slot must already be released so sProbe enters BeforeFlush immediately.
		var pb Batch
		pb.Set([]byte("p"), []byte("q"))
		if err := sProbe.Write(&pb); err != nil {
			t.Fatal(err)
		}
		if err := sProbe.Freeze(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case <-probeEntered:
		default:
			t.Fatal("Engine.help did not release the step slot before AfterFlush")
		}

		afterOnce()
		if err := <-writeDone; err != nil {
			t.Fatalf("sWriter.Write: %v", err)
		}
	})
}
