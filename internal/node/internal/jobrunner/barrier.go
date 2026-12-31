package jobrunner

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

var errChunkStopped = errors.New("chunk stopped by barrier")

type activeChunk struct {
	id      uint64
	tenant  opt.Val[keyspace.Tenant]
	stopSeq uint64
	cancel  context.CancelCauseFunc
	done    chan struct{}
}

type chunkTracker struct {
	mu     sync.Mutex
	nextID uint64
	byJob  map[ids.JobID][]activeChunk
}

func (t *chunkTracker) begin(parent context.Context, jobID ids.JobID, tenant opt.Val[keyspace.Tenant], stopSeq uint64) (context.Context, func()) {
	ctx, _, done := t.beginTracked(parent, jobID, tenant, stopSeq)
	return ctx, done
}

func (t *chunkTracker) beginWithTenant(parent context.Context, jobID ids.JobID, stopSeq uint64) (context.Context, func(keyspace.Tenant), func()) {
	return t.beginTracked(parent, jobID, opt.None[keyspace.Tenant](), stopSeq)
}

func (t *chunkTracker) beginTracked(parent context.Context, jobID ids.JobID, tenant opt.Val[keyspace.Tenant], stopSeq uint64) (context.Context, func(keyspace.Tenant), func()) {
	ctx, cancel := context.WithCancelCause(parent)
	done := make(chan struct{})
	t.mu.Lock()
	t.nextID++
	id := t.nextID
	if t.byJob == nil {
		t.byJob = map[ids.JobID][]activeChunk{}
	}
	t.byJob[jobID] = append(t.byJob[jobID], activeChunk{
		id:      id,
		tenant:  tenant,
		stopSeq: stopSeq,
		cancel:  cancel,
		done:    done,
	})
	t.mu.Unlock()
	attach := func(tn keyspace.Tenant) {
		t.mu.Lock()
		list := t.byJob[jobID]
		for i := range list {
			if list[i].id == id {
				list[i].tenant = opt.Some(tn)
				break
			}
		}
		t.mu.Unlock()
	}
	var once sync.Once
	return ctx, attach, func() {
		once.Do(func() {
			cancel(nil)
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

// cancelJob cancels the chunks of jobID whose StopSeq is below stopSeq (or all
// chunks of jobID when stopSeq is math.MaxUint64), and returns a channel for
// each that closes when the chunk ends.
func (t *chunkTracker) cancelJob(jobID ids.JobID, stopSeq uint64) []<-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	var waits []<-chan struct{}
	for _, c := range t.byJob[jobID] {
		if c.stopSeq < stopSeq || stopSeq == math.MaxUint64 {
			c.cancel(errChunkStopped)
			waits = append(waits, c.done)
		}
	}
	return waits
}

// cancelTenant cancels the chunks belonging to tn, and returns a channel for
// each that closes when the chunk ends.
func (t *chunkTracker) cancelTenant(tn keyspace.Tenant) []<-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	var waits []<-chan struct{}
	for _, list := range t.byJob {
		for _, c := range list {
			if ct, ok := c.tenant.Get(); ok && ct == tn {
				c.cancel(errChunkStopped)
				waits = append(waits, c.done)
			}
		}
	}
	return waits
}

// cancelAll cancels the chunks of every job, and returns a channel for each
// that closes when the chunk ends.
func (t *chunkTracker) cancelAll() []<-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	var waits []<-chan struct{}
	for _, list := range t.byJob {
		for _, c := range list {
			c.cancel(errChunkStopped)
			waits = append(waits, c.done)
		}
	}
	return waits
}

func awaitChunks(ctx context.Context, waits []<-chan struct{}) error {
	for _, done := range waits {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// AwaitStopBarrier cancels the local in-flight chunk executions that target
// names, awaits SyncAllTo at commitLSN (when commitLSN > 0), cancels and awaits
// any straggler chunk that began against pre-commitLSN state, and requests
// orphan 0x27 cleanup on every Data Shard when the target ends its jobs
// (StopAllJobs, or StopOneJob with the StopSeq math.MaxUint64). A StopOneJob
// with a zero JobID or a StopTenantJobs with no tenant is an error, and
// cancels nothing.
func (r *Runner) AwaitStopBarrier(ctx context.Context, target queryprocessor.StopBarrierTarget, commitLSN logentry.LSN) error {
	if r == nil {
		return nil
	}
	var (
		cancel func() []<-chan struct{}
		ends   bool
	)
	switch t := target.(type) {
	case queryprocessor.StopOneJob:
		if t.JobID.IsZero() {
			return dberr.Internal(errors.New("the stop barrier of one job has no job ID"))
		}
		cancel = func() []<-chan struct{} { return r.chunks.cancelJob(t.JobID, t.StopSeq) }
		ends = t.StopSeq == math.MaxUint64
	case queryprocessor.StopTenantJobs:
		if !t.Tenant.HasTenant() {
			return dberr.Internal(errors.New("the stop barrier of tenant jobs has no tenant"))
		}
		cancel = func() []<-chan struct{} { return r.chunks.cancelTenant(t.Tenant) }
	case queryprocessor.StopAllJobs:
		cancel = r.chunks.cancelAll
		ends = true
	default:
		return dberr.Internal(fmt.Errorf("unknown stop barrier target %T", target))
	}
	if err := awaitChunks(ctx, cancel()); err != nil {
		return err
	}
	if cfg := r.cfg.Load(); cfg != nil && commitLSN > 0 {
		if err := cfg.SyncAllTo(ctx, commitLSN); err != nil {
			return err
		}
	}
	if err := awaitChunks(ctx, cancel()); err != nil {
		return err
	}
	if ends {
		for _, sid := range r.dataShardIDs {
			r.WakeShard(sid, true)
		}
	}
	if testport.Enabled {
		testport.Scene(testport.JobStopBarrierAcked)
	}
	return nil
}
