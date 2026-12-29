//go:build osmiatest

package streamupkeep

import (
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// SweepIntervalDuration returns the longest interval between starts of two
// transition passes.
func SweepIntervalDuration() time.Duration { return sweepInterval }

// TransitionsName returns the executor task name of the stream transitions pass.
func (r *Runner) TransitionsName() string { return r.transitions.name }

// TransitionsStarted returns the monotonic start reading of the most recent transition pass.
func (r *Runner) TransitionsStarted() clock.Mono { return r.transitions.started }

// TransitionsAfter returns interval after the monotonic start of the most recent transition pass.
func (r *Runner) TransitionsAfter(interval time.Duration) clock.Mono {
	return r.transitions.after(interval)
}

// TransitionsFinished reports whether the current transition shard step finished w.
func (r *Runner) TransitionsFinished(w Work) bool { return r.transitions.Finished(w) }

// NextTransition returns the last computed transition deadline for shardID, or
// None if no transition is scheduled or shardID is unknown.
func (r *Runner) NextTransition(shardID ids.ShardID) opt.Val[ids.EpochMicros] {
	st := r.byID[shardID]
	if st == nil {
		return opt.None[ids.EpochMicros]()
	}
	at := st.nextTransition.Load()
	if at == noTransition {
		return opt.None[ids.EpochMicros]()
	}
	return opt.Some(ids.EpochMicros(at))
}
