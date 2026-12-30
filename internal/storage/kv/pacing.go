package kv

import (
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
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

// until returns the Executor.Elapsed deadline at which a non-urgent step may
// run, or None when no urgent pace is active at now.
func (p *urgentPace) until(now time.Duration) opt.Val[time.Duration] {
	if end := time.Duration(p.end.Load()); now < end {
		return opt.Some(end)
	}
	return opt.None[time.Duration]()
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
