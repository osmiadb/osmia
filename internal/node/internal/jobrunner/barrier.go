package jobrunner

import (
	"context"
	"math"
	"sync"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

type activeChunk struct {
	id      uint64
	stopSeq uint64
	cancel  context.CancelFunc
	done    chan struct{}
}

type chunkTracker struct {
	mu     sync.Mutex
	nextID uint64
	byJob  map[ids.JobID][]activeChunk
}

func (t *chunkTracker) begin(parent context.Context, jobID ids.JobID, stopSeq uint64) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	t.mu.Lock()
	t.nextID++
	id := t.nextID
	if t.byJob == nil {
		t.byJob = map[ids.JobID][]activeChunk{}
	}
	t.byJob[jobID] = append(t.byJob[jobID], activeChunk{
		id:      id,
		stopSeq: stopSeq,
		cancel:  cancel,
		done:    done,
	})
	t.mu.Unlock()
	var once sync.Once
	return ctx, func() {
		once.Do(func() {
			cancel()
			t.mu.Lock()
			list := t.byJob[jobID]
			for i, c := range list {
				if c.id == id {
					list = append(list[:i], list[i+1:]...)
					break
				}
			}
			if len(list) == 0 {
				delete(t.byJob, jobID)
			} else {
				t.byJob[jobID] = list
			}
			t.mu.Unlock()
			close(done)
		})
	}
}

func (t *chunkTracker) cancelAndWait(ctx context.Context, jobID ids.JobID, stopSeq uint64) error {
	t.mu.Lock()
	var waits []chan struct{}
	if jobID.IsZero() {
		for _, list := range t.byJob {
			for _, c := range list {
				if c.stopSeq < stopSeq {
					c.cancel()
					waits = append(waits, c.done)
				}
			}
		}
	} else {
		for _, c := range t.byJob[jobID] {
			if c.stopSeq < stopSeq {
				c.cancel()
				waits = append(waits, c.done)
			}
		}
	}
	t.mu.Unlock()
	for _, done := range waits {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// AwaitStopBarrier cancels all local in-flight chunk executions for jobID
// whose StopSeq is strictly less than stopSeq (or across all jobs when jobID
// is zero, as on DROP CASCADE replay), awaits SyncAllTo at commitLSN, cancels
// and awaits any straggler chunk that began against pre-commitLSN state, and
// requests orphan 0x27 cleanup on every Data Shard when stopSeq is
// math.MaxUint64 (terminal KILL JOB or DROP CASCADE).
func (r *Runner) AwaitStopBarrier(ctx context.Context, jobID ids.JobID, stopSeq uint64, commitLSN logentry.LSN) error {
	if r == nil {
		return nil
	}
	if err := r.chunks.cancelAndWait(ctx, jobID, stopSeq); err != nil {
		return err
	}
	if cfg := r.cfg.Load(); cfg != nil && commitLSN > 0 {
		if err := cfg.SyncAllTo(ctx, commitLSN); err != nil {
			return err
		}
	}
	if err := r.chunks.cancelAndWait(ctx, jobID, stopSeq); err != nil {
		return err
	}
	if stopSeq == math.MaxUint64 {
		for _, sid := range r.dataShardIDs {
			r.WakeShard(sid, true)
		}
	}
	return nil
}
