package logstate

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal/gate"
)

// EnqueueResult is the sealed outcome of Enqueue.
//
//sumtype:decl
type EnqueueResult interface {
	enqueueResult()
}

// Enqueued reports that Enqueue accepted the entry and assigned LSN.
type Enqueued struct{ LSN logentry.LSN }

func (Enqueued) enqueueResult() {}

// EnqueueFull reports that Gate rejected the entry because a limit is reached.
type EnqueueFull struct{ Opened <-chan struct{} }

func (EnqueueFull) enqueueResult() {}

// EnqueueClosed reports that the CommitLog is already closed.
type EnqueueClosed struct{}

func (EnqueueClosed) enqueueResult() {}

// EnqueueFailed reports that the CommitLog has already failed with Err.
type EnqueueFailed struct{ Err error }

func (EnqueueFailed) enqueueResult() {}

func (s *State) initGateLocked(g *gate.Gate, segments []SegmentInit) {
	if g == nil {
		panic("logstate.New: gate must not be nil")
	}
	s.gate = g
	first := s.firstUncheckpointedSegmentLocked()
	if first < 0 {
		return
	}
	var seed int64
	for i := first; i < len(s.segments); i++ {
		s.segments[i].pendingEntryBytes = segments[i].EntryBytes
		seed += segments[i].EntryBytes
	}
	if seed > 0 {
		s.gate.Seed(seed)
	}
}

func (s *State) firstUncheckpointedSegmentLocked() int {
	for i, seg := range s.segments {
		if !s.allCheckpointedLocked(seg) {
			return i
		}
	}
	return -1
}

func (s *State) recordCommittedBytesLocked(last *segmentEntry, entryBytes int64) {
	s.unwrittenEntryBytes -= entryBytes
	last.pendingEntryBytes += entryBytes
}

func (s *State) freeCheckpointedPrefixLocked() {
	var freed int64
	for i := range s.segments {
		if !s.allCheckpointedLocked(s.segments[i]) {
			break
		}
		freed += s.segments[i].pendingEntryBytes
		s.segments[i].pendingEntryBytes = 0
	}
	if freed > 0 {
		s.gate.Free(freed)
	}
}
