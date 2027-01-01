// Package completedcheck independently validates EV-11 (ordered deduplicated
// _caused_by across Stream, Queue, Schedule, Outbox, and DLQ including
// interactive Transaction StepEvents, zero-settlement batches, Outbox
// destination preservation, and crash-truncated histories).
//
// Invariants:
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
//   - Pre-send settlement and emit intents recorded on InvokeRequestEvent and
//     StepEvent are validated even when a crash truncates the history before
//     EndRequestEvent.
package completedcheck

import (
	"errors"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Scene names owned by completedcheck.
const (
	SceneCausedByUnmappedEmitCommit = "caused_by_unmapped_emit_commit"
)

// SceneNames returns a fresh copy of the scene names tracked by completedcheck.
func SceneNames() []string {
	return []string{
		SceneCausedByUnmappedEmitCommit,
	}
}

// consumer_state mark byte for DLQ entries used when matching DLQ emits from
// committed WAL frames.
const (
	consumerMarkDLQ byte = 0x0A
)

// ObjectConfig maps an object ID to its name for resolving causal targets.
type ObjectConfig struct {
	ID   ids.ObjectID
	Name string
}

// Input configures one independent EV-11 causal-link verification.
type Input struct {
	CommitsByShard map[ids.ShardID][]history.Commit
	Ops            []history.Op
	CommitOps      map[checkcore.CommitRef]int
	Objects        []ObjectConfig
	Markers        map[int64]int
	Findings       *checkcore.Findings
}

// Check runs EV-11 causal-link verification and appends violations and scene
// counts to in.Findings.
func Check(in Input) error {
	if in.Findings == nil {
		return errors.New("completedcheck: Findings is nil")
	}
	in.Findings.EnsureScenes(SceneNames()...)
	checkCausedBy(in)
	return nil
}
