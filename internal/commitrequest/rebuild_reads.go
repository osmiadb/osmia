package commitrequest

import "github.com/osmiadb/osmia/internal/format/logentry"

// RebuildReads holds same-shard conflict-checked reads gathered during
// BuildAgain against the state at Snapshot (L1).
type RebuildReads struct {
	Snapshot logentry.LSN
	Ranges   []Range
}

// Empty reports whether r holds no rebuild reads.
func (r RebuildReads) Empty() bool {
	return len(r.Ranges) == 0
}
