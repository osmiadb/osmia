package kv

import (
	"sync/atomic"
	"time"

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
