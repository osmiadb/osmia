package kv_test

import (
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func TestPoolStepGateEnforcesSingleSlotFlushPriorityAndReleasesBeforeAfterFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := poolTestFixed()
		f.BackgroundSpeed = 0
		pool := kv.NewPoolWith(f)
		t.Cleanup(func() { _ = pool.Close() })
		v := clock.NewVirtual(clock.Real{})
		start := v.Freeze().Now.Time()
		ex := background.New(background.Options{Clock: v, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		tl := kv.LiveTimeline{
			ID:  kv.TimelineID{1},
			Now: func() time.Duration { return max(0, v.WallNow().Time().Sub(start)) },
		}

		var mu sync.Mutex
		var order []string
		aEntered, aRelease := make(chan struct{}), make(chan struct{})
		aOnce := sync.OnceFunc(func() { close(aRelease) })
		aAfterEntered, aAfterRelease := make(chan struct{}), make(chan struct{})
		aAfterOnce := sync.OnceFunc(func() { close(aAfterRelease) })

		var holdA, aAfterSeen bool
		open := func(dir string, before func() error, after func(uint64)) *kv.EngineStore {
			s, err := kv.OpenWith(vfs.NewMem(), dir, kv.Options{
				Clock: v, Timeline: tl, Group: keyspace.Group, Pool: pool, Executor: ex,
				BeforeFlush: before, AfterFlush: after,
			}, &f)
			if err != nil {
				t.Fatalf("Open(%s): %v", dir, err)
			}
			t.Cleanup(func() { _ = s.Close() })
			return s
		}

		sA := open("a", func() error {
			mu.Lock()
			hold := holdA
			holdA = false
			mu.Unlock()
			if hold {
				close(aEntered)
				<-aRelease
			}
			return nil
		}, func(uint64) {
			mu.Lock()
			first := !aAfterSeen
			aAfterSeen = true
			mu.Unlock()
			if first {
				close(aAfterEntered)
				<-aAfterRelease
			}
		})
		sFlush := open("flush", func() error {
			mu.Lock()
			order = append(order, "flush")
			mu.Unlock()
			return nil
		}, nil)
		sUrgent := open("urgent", nil, nil)
		// Register releases last so LIFO cleanup unblocks sA before Close.
		t.Cleanup(func() { aOnce(); aAfterOnce() })

		// Prepare urgent rewrite on sUrgent.
		writeKeys(t, sUrgent, 0, 100)
		flush(t, sUrgent)
		var delB kv.Batch
		delB.DeleteRange([]byte("key 00010"), []byte("key 00012"))
		write(t, sUrgent, &delB)
		flush(t, sUrgent)

		// Hold sA in BeforeFlush holding the single Pool step slot.
		mu.Lock()
		holdA = true
		mu.Unlock()
		writeKeys(t, sA, 0, 1)
		if err := sA.Freeze(); err != nil {
			t.Fatal(err)
		}
		<-aEntered

		// Queue urgent rewrite (sUrgent) in the gate BEFORE flush (sFlush) arrives.
		if _, err := v.Advance(f.RewriteUrgentAge); err != nil {
			t.Fatal(err)
		}
		for {
			if _, ok := ex.Step(); !ok {
				break
			}
		}
		writeKeys(t, sFlush, 0, 1)
		if err := sFlush.Freeze(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		// Release sA from BeforeFlush; sFlush must win the slot ahead of sUrgent
		// AND run while sA is blocked in AfterFlush (slot released before AfterFlush).
		aOnce()
		<-aAfterEntered
		synctest.Wait()
		if err := sFlush.WaitFlushed(1); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		gotOrder := slices.Clone(order)
		mu.Unlock()
		if len(gotOrder) == 0 || gotOrder[0] != "flush" {
			t.Fatalf("expected flush to run while sA blocked in AfterFlush, got %v", gotOrder)
		}
		if st := stats(t, sUrgent); st.DeletedDataFiles != 1 {
			t.Fatalf("expected urgent rewrite to wait behind flush, got %+v", st)
		}
		aAfterOnce()
		ex.RunUntilQuiet()
		if st := stats(t, sUrgent); st.DeletedDataFiles != 0 {
			t.Fatalf("expected urgent rewrite to complete after flush, got %+v", st)
		}
	})
}

func TestEngineStoreCloseAcquiresStepSlotPerFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := poolTestFixed()
		f.BackgroundSpeed = 0
		pool := kv.NewPoolWith(f)
		t.Cleanup(func() { _ = pool.Close() })
		v := clock.NewVirtual(clock.Real{})
		start := v.Freeze().Now.Time()
		ex := backgroundtest.New(t, v)
		tl := kv.LiveTimeline{
			ID:  kv.TimelineID{1},
			Now: func() time.Duration { return max(0, v.WallNow().Time().Sub(start)) },
		}

		var mu sync.Mutex
		aBeforeCalls := 0
		aAfterEntered, aAfterRelease := make(chan struct{}), make(chan struct{})
		aAfterOnce := sync.OnceFunc(func() { close(aAfterRelease) })
		bEntered, bRelease := make(chan struct{}), make(chan struct{})
		bOnce := sync.OnceFunc(func() { close(bRelease) })
		cEntered, cRelease := make(chan struct{}), make(chan struct{})
		cOnce := sync.OnceFunc(func() { close(cRelease) })

		open := func(dir string, before func() error, after func(uint64)) *kv.EngineStore {
			s, err := kv.OpenWith(vfs.NewMem(), dir, kv.Options{
				Clock: v, Timeline: tl, Group: keyspace.Group, Pool: pool, Executor: ex,
				BeforeFlush: before, AfterFlush: after,
			}, &f)
			if err != nil {
				t.Fatalf("Open(%s): %v", dir, err)
			}
			return s
		}

		sA := open("a", func() error {
			mu.Lock()
			aBeforeCalls++
			mu.Unlock()
			return nil
		}, func(uint64) {
			mu.Lock()
			first := aBeforeCalls == 1
			mu.Unlock()
			if first {
				close(aAfterEntered)
				<-aAfterRelease
			}
		})
		sB := open("b", func() error {
			close(bEntered)
			<-bRelease
			return nil
		}, nil)
		sC := open("c", func() error {
			close(cEntered)
			<-cRelease
			return nil
		}, nil)
		t.Cleanup(func() {
			aAfterOnce()
			bOnce()
			cOnce()
			_ = sB.Close()
			_ = sC.Close()
		})

		// Hold the Pool step slot with sC so sA keeps both a frozen and an active memtable.
		writeKeys(t, sC, 0, 1)
		if err := sC.Freeze(); err != nil {
			t.Fatal(err)
		}
		<-cEntered
		writeKeys(t, sA, 0, 1)
		if err := sA.Freeze(); err != nil {
			t.Fatal(err)
		}
		writeKeys(t, sA, 1, 2)
		synctest.Wait()

		closeDone := make(chan error, 1)
		go func() { closeDone <- sA.Close() }()
		synctest.Wait()
		// Release sC: sA.Close runs flush #1, releases slot before AfterFlush #1, and pauses there.
		cOnce()
		<-aAfterEntered

		// sB acquires the Pool step slot and holds it in BeforeFlush.
		writeKeys(t, sB, 0, 1)
		if err := sB.Freeze(); err != nil {
			t.Fatal(err)
		}
		<-bEntered

		// Resume sA.Close; flush #2 must NOT enter BeforeFlush while sB holds the slot.
		aAfterOnce()
		synctest.Wait()
		mu.Lock()
		gotCalls := aBeforeCalls
		mu.Unlock()
		if gotCalls != 1 {
			t.Fatalf("sA entered BeforeFlush %d times while sB held Pool step slot, want 1", gotCalls)
		}

		// Release sB; sA.Close finishes flush #2 cleanly.
		bOnce()
		if err := <-closeDone; err != nil {
			t.Fatalf("sA.Close: %v", err)
		}
		mu.Lock()
		gotCalls = aBeforeCalls
		mu.Unlock()
		if gotCalls != 2 {
			t.Fatalf("sA entered BeforeFlush %d times after close, want 2", gotCalls)
		}
	})
}

func TestOwnStepSlotIsolatesGateWhileSharingResources(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := poolTestFixed()
		f.BackgroundSpeed = 0
		pool := kv.NewPoolWith(f)
		t.Cleanup(func() { _ = pool.Close() })
		v := clock.NewVirtual(clock.Real{})
		start := v.Freeze().Now.Time()
		ex := backgroundtest.New(t, v)
		tl := kv.LiveTimeline{
			ID:  kv.TimelineID{1},
			Now: func() time.Duration { return max(0, v.WallNow().Time().Sub(start)) },
		}
		entered, release := make(chan struct{}), make(chan struct{})
		releaseOnce := sync.OnceFunc(func() { close(release) })

		shared, err := kv.OpenWith(vfs.NewMem(), "shared", kv.Options{
			Clock: v, Timeline: tl, Group: keyspace.Group, Pool: pool, Executor: ex,
			BeforeFlush: func() error {
				close(entered)
				<-release
				return nil
			},
		}, &f)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = shared.Close() })
		// Register release after shared.Close so LIFO cleanup unblocks BeforeFlush first.
		t.Cleanup(releaseOnce)

		ref, err := kv.OpenWith(vfs.NewMem(), "ref", kv.Options{
			Clock: v, Timeline: tl, OwnStepSlot: true, Group: keyspace.Group, Pool: pool, Executor: ex,
		}, &f)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ref.Close() })

		writeKeys(t, shared, 0, 1)
		if err := shared.Freeze(); err != nil {
			t.Fatal(err)
		}
		<-entered

		// RefKV flushes freely on its private step slot while shared holds the Pool slot.
		writeKeys(t, ref, 0, 1)
		flush(t, ref)
		if _, durable := ref.Batches(); durable == 0 {
			t.Fatalf("expected OwnStepSlot store to flush durably while shared slot held")
		}
		if st := stats(t, ref); st.Level0Runs != 1 {
			t.Fatalf("expected OwnStepSlot store to have 1 L0 run while shared slot held, got %+v", st)
		}
		releaseOnce()
		ex.RunUntilQuiet()
		if st := stats(t, ref); st.StepBytes[0] == 0 {
			t.Fatalf("expected OwnStepSlot store to record flush step bytes, got %+v", st)
		}
	})
}

func TestLiveTimelineConvertsRewriteDeadlineInSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := ownerFixed()
		f.Level0MergeRuns = 3
		v := clock.NewVirtual(clock.Real{})
		start := v.Freeze().Now.Time()
		ex := backgroundtest.New(t, v)

		tl := kv.LiveTimeline{
			ID:  kv.TimelineID{1},
			Now: func() time.Duration { return max(0, v.WallNow().Time().Sub(start)) },
		}
		s, err := kv.OpenWith(vfs.NewMem(), "kv", kv.Options{
			Clock: v, Timeline: tl, Group: keyspace.Group, Executor: ex,
		}, &f)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })

		writeKeys(t, s, 0, 100)
		flush(t, s)
		ex.RunUntilQuiet()
		// Advance to OldVersionRewriteStartAge and verify rewrite runs.
		backgroundtest.RunFor(t, ex, v, f.OldVersionRewriteStartAge-time.Second)
		if st := stats(t, s); st.StepBytes[3] != 0 {
			t.Fatalf("rewrite ran before OldVersionRewriteStartAge: %+v", st)
		}
		backgroundtest.RunFor(t, ex, v, 2*time.Second)
		if st := stats(t, s); st.StepBytes[3] == 0 {
			t.Fatalf("rewrite did not run at OldVersionRewriteStartAge: %+v", st)
		}
	})
}

func TestFrozenVirtualDoesNotSpinNearRewriteDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := ownerFixed()
		f.Level0MergeRuns = 3
		v := clock.NewVirtual(clock.Real{})
		start := v.Freeze().Now.Time()
		ex := background.New(background.Options{Clock: v})
		tl := kv.LiveTimeline{
			ID:  kv.TimelineID{1},
			Now: func() time.Duration { return max(0, v.WallNow().Time().Sub(start)) },
		}
		s, err := kv.OpenWith(vfs.NewMem(), "kv", kv.Options{
			Clock: v, Timeline: tl, Group: keyspace.Group, Executor: ex,
		}, &f)
		if err != nil {
			_ = ex.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if cerr := s.Close(); cerr != nil {
				t.Error(cerr)
			}
			if cerr := ex.Close(); cerr != nil {
				t.Error(cerr)
			}
		})

		writeKeys(t, s, 0, 100)
		flush(t, s)
		synctest.Wait()
		// Drain initial steps so the counter covers only the frozen window.
		ex.RunUntilQuiet()
		if _, err := v.Advance(f.OldVersionRewriteStartAge - time.Microsecond); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		<-clock.NewElapsedTimer(100 * time.Millisecond).C()
		synctest.Wait()
		if frozen := ex.RunUntilQuiet(); frozen["kv store kv"] > 20 {
			t.Fatalf("kv store kv ran %d steps while frozen 1us before OldVersionRewriteStartAge, want <= 20", frozen["kv store kv"])
		}
		if st := stats(t, s); st.StepBytes[3] != 0 {
			t.Fatalf("rewrite ran while frozen 1us before OldVersionRewriteStartAge: %+v", st)
		}
		// Advancing Virtual by 1us wakes the task immediately so the rewrite runs.
		if _, err := v.Advance(time.Microsecond); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if st := stats(t, s); st.StepBytes[3] == 0 {
			t.Fatalf("rewrite did not run after Advance(1us): %+v", st)
		}
	})
}

func TestEngineStoreStatsReportsUnverifiedOldestAge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := ownerFixed()
		mem := vfs.NewMem()
		v := clock.NewVirtual(clock.Real{})
		start := v.Freeze().Now.Time()
		ex := backgroundtest.New(t, v)
		tl := kv.LiveTimeline{
			ID:  kv.TimelineID{1},
			Now: func() time.Duration { return max(0, v.WallNow().Time().Sub(start)) },
		}
		s, err := kv.OpenWith(mem, "kv", kv.Options{Clock: v, Timeline: tl, Group: keyspace.Group, Executor: ex}, &f)
		if err != nil {
			t.Fatal(err)
		}
		writeKeys(t, s, 0, 10)
		flush(t, s)
		if _, err := v.Advance(3 * time.Hour); err != nil {
			t.Fatal(err)
		}
		if st := stats(t, s); st.UnverifiedOldestAge != 3*time.Hour {
			t.Fatalf("UnverifiedOldestAge = %s, want 3h", st.UnverifiedOldestAge)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		// InspectMode reports 0 UnverifiedOldestAge and does not rewrite.
		is, err := kv.OpenWith(mem, "kv", kv.Options{Clock: v, Timeline: kv.InspectMode{}, Group: keyspace.Group, Executor: ex}, &f)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = is.Close() }()
		if st := stats(t, is); st.UnverifiedOldestAge != 0 {
			t.Fatalf("InspectMode UnverifiedOldestAge = %s, want 0", st.UnverifiedOldestAge)
		}
	})
}
