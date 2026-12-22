package kv

import (
	"time"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
)

// TimelineID uniquely identifies one cumulative-uptime timeline on a node.
type TimelineID = base.TimelineID

// TimelineMode selects how an EngineStore interprets, re-bases, and persists
// erasure timestamps (RangeDeleted, Verified, and newest).
type TimelineMode interface {
	engineMode() engine.TimelineMode
}

// InspectMode opens a store for read-only inspection: it schedules zero
// rewrites, writes zero manifest bytes, and accepts any valid Verified
// timestamp. A nil TimelineMode behaves as InspectMode.
type InspectMode struct{}

func (InspectMode) engineMode() engine.TimelineMode { return engine.InspectMode{} }

// LiveTimeline binds an EngineStore to a node's cumulative-uptime timeline.
type LiveTimeline struct {
	ID     TimelineID
	Now    func() time.Duration
	WakeAt func(remaining time.Duration) time.Time
}

func (l LiveTimeline) engineMode() engine.TimelineMode {
	return engine.LiveTimeline{ID: l.ID, Now: l.Now, WakeAt: l.WakeAt}
}
