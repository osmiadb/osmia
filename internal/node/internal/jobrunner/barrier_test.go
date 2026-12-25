package jobrunner

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

func TestAwaitStopBarrierCancelsStaleChunksSyncsAndRequestsSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)
		r.cfg.Store(&cfg)

		jid := testJobID(1)
		otherJob := testJobID(2)
		staleCtx, doneStale := r.chunks.begin(t.Context(), jid, 0)
		freshCtx, doneFresh := r.chunks.begin(t.Context(), jid, 2)
		otherCtx, doneOther := r.chunks.begin(t.Context(), otherJob, 0)
		defer doneFresh()
		defer doneOther()

		released := false
		barrierErr := make(chan error, 1)
		go func() {
			barrierErr <- r.AwaitStopBarrier(t.Context(), queryprocessor.StopOneJob{JobID: jid, StopSeq: 1}, 42)
		}()
		synctest.Wait()
		if staleCtx.Err() == nil {
			t.Fatal("expected stale chunk (stopSeq=0 < 1) context to be canceled")
		}
		if freshCtx.Err() != nil {
			t.Fatal("fresh chunk (stopSeq=2 >= 1) must not be canceled")
		}
		if otherCtx.Err() != nil {
			t.Fatal("unrelated job chunk must not be canceled")
		}
		select {
		case err := <-barrierErr:
			t.Fatalf("AwaitStopBarrier returned before stale chunk exited: %v", err)
		default:
		}
		released = true
		doneStale()
		synctest.Wait()
		if err := <-barrierErr; err != nil {
			t.Fatalf("AwaitStopBarrier = %v, want nil", err)
		}
		if !released || len(f.syncCalls) != 1 || f.syncCalls[0] != 42 {
			t.Fatalf("syncCalls = %v, want [42]", f.syncCalls)
		}

		// Terminal barrier (MaxUint64) cancels even fresh chunks and sets sweepNeeded on every shard.
		for _, wkr := range r.workers {
			wkr.sweepNeeded.Store(false)
		}
		termErr := make(chan error, 1)
		go func() {
			termErr <- r.AwaitStopBarrier(t.Context(), queryprocessor.StopOneJob{JobID: jid, StopSeq: math.MaxUint64}, 55)
		}()
		synctest.Wait()
		if freshCtx.Err() == nil {
			t.Fatal("terminal barrier must cancel all chunks of jobID")
		}
		doneFresh()
		synctest.Wait()
		if err := <-termErr; err != nil {
			t.Fatalf("terminal AwaitStopBarrier = %v, want nil", err)
		}
		for _, wkr := range r.workers {
			if !wkr.sweepNeeded.Load() {
				t.Fatalf("shard %s sweepNeeded = false after terminal barrier, want true", wkr.shardID)
			}
		}

		// SyncAllTo error propagates.
		wantErr := errors.New("sync failed")
		f.syncFn = func(logentry.LSN) error { return wantErr }
		if err := r.AwaitStopBarrier(t.Context(), queryprocessor.StopOneJob{JobID: jid, StopSeq: 1}, 99); !errors.Is(err, wantErr) {
			t.Fatalf("AwaitStopBarrier sync error = %v, want %v", err, wantErr)
		}
		// Context cancellation while waiting for a stale chunk exits promptly.
		_, doneCancel := r.chunks.begin(t.Context(), jid, 0)
		defer doneCancel()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := r.AwaitStopBarrier(ctx, queryprocessor.StopOneJob{JobID: jid, StopSeq: math.MaxUint64}, 99); !errors.Is(err, context.Canceled) {
			t.Fatalf("AwaitStopBarrier canceled = %v, want context.Canceled", err)
		}
	})
}

func TestAwaitStopBarrierAllJobsCancelsEveryJobSyncsAndRequestsSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)
		r.cfg.Store(&cfg)
		for _, wkr := range r.workers {
			wkr.sweepNeeded.Store(false)
		}

		ctx1, done1 := r.chunks.begin(t.Context(), testJobID(1), 0)
		ctx2, done2 := r.chunks.begin(t.Context(), testJobID(2), 7)
		defer done1()
		defer done2()

		barrierErr := make(chan error, 1)
		go func() {
			barrierErr <- r.AwaitStopBarrier(t.Context(), queryprocessor.StopAllJobs{}, 42)
		}()
		synctest.Wait()
		if ctx1.Err() == nil || ctx2.Err() == nil {
			t.Fatalf("chunk contexts = (%v, %v), want both canceled", ctx1.Err(), ctx2.Err())
		}
		done1()
		synctest.Wait()
		select {
		case err := <-barrierErr:
			t.Fatalf("barrier returned before the chunk of the second job exited: %v", err)
		default:
		}
		done2()
		synctest.Wait()
		if err := <-barrierErr; err != nil {
			t.Fatalf("AwaitStopBarrier = %v, want nil", err)
		}
		if len(f.syncCalls) != 1 || f.syncCalls[0] != 42 {
			t.Fatalf("syncCalls = %v, want [42]", f.syncCalls)
		}
		for _, wkr := range r.workers {
			if !wkr.sweepNeeded.Load() {
				t.Fatalf("shard %s sweepNeeded = false, want true", wkr.shardID)
			}
		}
	})
}

func TestAwaitStopBarrierOneJobWithoutIDFailsClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)
		r.cfg.Store(&cfg)
		for _, wkr := range r.workers {
			wkr.sweepNeeded.Store(false)
		}
		chunkCtx, done := r.chunks.begin(t.Context(), testJobID(1), 0)
		defer done()

		barrierErr := make(chan error, 1)
		go func() {
			barrierErr <- r.AwaitStopBarrier(t.Context(), queryprocessor.StopOneJob{JobID: ids.JobID{}, StopSeq: math.MaxUint64}, 42)
		}()
		synctest.Wait()
		if chunkCtx.Err() != nil {
			t.Error("a barrier without a job ID canceled a running chunk")
		}
		done()
		synctest.Wait()
		err := <-barrierErr
		if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.Internal {
			t.Fatalf("AwaitStopBarrier = %v, want the reason %v", err, reasons.Internal)
		}
		if len(f.syncCalls) != 0 {
			t.Fatalf("syncCalls = %v, want none", f.syncCalls)
		}
		for _, wkr := range r.workers {
			if wkr.sweepNeeded.Load() {
				t.Fatalf("shard %s sweepNeeded = true, want false", wkr.shardID)
			}
		}
	})
}
