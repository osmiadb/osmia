package kv

import (
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
)

// urgentPace owns the per-store pace deadline set by urgent steps and routes
// unheld non-urgent steps to the shared Pool pacer.
type urgentPace struct {
	speed int64
	pool  *pacer
	// end is the Executor.Elapsed reading at which the pace of the last
	// urgent step ends, in nanoseconds.
	end atomic.Int64
}

func newUrgentPace(speed int64, pool *pacer) urgentPace {
	return urgentPace{speed: speed, pool: pool}
}

// remaining returns how long a non-urgent step must still wait at now.
func (p *urgentPace) remaining(now time.Duration) time.Duration {
	if rest := time.Duration(p.end.Load()) - now; rest > 0 {
		return rest
	}
	return 0
}

// record updates pacing after step r completed at now. Urgent steps pace this
// store's next non-urgent step; non-urgent steps run without the turn charge
// the Pool pacer.
func (p *urgentPace) record(now time.Duration, r engine.Result, held bool) {
	switch {
	case stepWasUrgent(r):
		p.end.Store(int64(addPace(now, paceOf(r.Read+r.Written, p.speed))))
	case !held:
		p.pool.charge(now, r.Read+r.Written)
	}
}

// storeMetrics owns write-stall duration and per-kind written byte counters
// for one EngineStore.
type storeMetrics struct {
	clock clock.Clock
	// stalled is the time in nanoseconds for which Writes waited for a flush.
	stalled   atomic.Int64
	stepBytes [stepKinds]atomic.Uint64
}

func newStoreMetrics(clk clock.Clock) storeMetrics {
	return storeMetrics{clock: clk}
}

// startStall captures the start time of a write stall and returns a callback
// that records its elapsed duration.
func (m *storeMetrics) startStall() func() {
	start := m.clock.Now()
	return func() { m.stalled.Add(int64(m.clock.Now().Sub(start))) }
}

// recordStep adds the written bytes of r under its step kind counter.
func (m *storeMetrics) recordStep(r engine.Result) {
	if k, ok := kindIndex(r.Kind); ok {
		m.stepBytes[k].Add(r.Written)
	}
}

// applyTo populates the stall and per-kind step-byte metrics in out.
func (m *storeMetrics) applyTo(out *EngineStats) {
	out.WriteStall = time.Duration(m.stalled.Load())
	for i := range out.StepBytes {
		out.StepBytes[i] = m.stepBytes[i].Load()
	}
}
