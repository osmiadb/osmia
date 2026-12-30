// Package completedcheck independently validates EV-12 (exact 1-record
// completed_event presence under normal and DISK_FULL operation, justified
// oldest-first eviction, and justified range deletes), extended EV-9 (0x02
// byte recomputation, 0x00/0x01/0x03/0x10/0x11 consistency, zero tenant bytes
// in 0x10/0x11, completed_max_bytes bound, and SH-1 shard isolation), extended
// EV-11 (ordered deduplicated _caused_by across Stream, Queue, Schedule,
// Outbox, and DLQ including interactive Transaction StepEvents, zero-settlement
// batches, Outbox destination preservation, and crash-truncated histories), SE-8
// (post-purge and post-compaction zero-tenant-byte erasure with post-purge
// reuse excluded), and completed_events() read outputs and authorization
// transitions.
//
// Invariants:
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
//   - DISK_FULL never exempts a committed terminal settlement from recording
//     its 0x02+0x03 completed_event entry when completed_max_age > 0.
//   - Pre-send settlement and emit intents recorded on InvokeRequestEvent and
//     StepEvent are validated even when a crash truncates the history before
//     EndRequestEvent.
package completedcheck

import (
	"bytes"
	"errors"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Scene names owned by completedcheck.
const (
	SceneCompletedEventRecorded         = testport.CompletedEventRecorded
	SceneCompletedEventRecordedDiskFull = "completed_event_recorded_disk_full"
	SceneCompletedEventEvictedSize      = testport.CompletedEventEvictedSize
	SceneCompletedEventEvictedAge       = testport.CompletedEventEvictedAge
	SceneCompletedEventsReadOK          = "completed_events_read_ok"
	SceneCausedByUnmappedEmitCommit     = "caused_by_unmapped_emit_commit"
)

// SceneNames returns a fresh copy of the completed_event scene names tracked
// by completedcheck.
func SceneNames() []string {
	return []string{
		SceneCompletedEventRecorded,
		SceneCompletedEventRecordedDiskFull,
		SceneCompletedEventEvictedSize,
		SceneCompletedEventEvictedAge,
		SceneCompletedEventsReadOK,
		SceneCausedByUnmappedEmitCommit,
	}
}

// consumer_state mark bytes for active inflight and DLQ entries used when
// deriving terminal settlements from committed WAL frames.
const (
	consumerMarkInStreamActive    byte = 0x03
	consumerMarkInStreamPending   byte = 0x02
	consumerMarkOutOfStreamActive byte = 0x11
	consumerMarkOutOfStreamPend   byte = 0x10
	consumerMarkDLQ               byte = 0x0A
)

// ObjectKind identifies whether an ObjectConfig describes a Consumer, Queue,
// or Schedule.
type ObjectKind uint8

const (
	ObjectKindUnknown ObjectKind = iota
	ObjectKindConsumer
	ObjectKindQueue
	ObjectKindSchedule
)

// ObjectConfig supplies initial metadata for a Consumer, Queue, or Schedule
// when descriptor puts are absent from the inspected WAL prefix.
type ObjectConfig struct {
	ID                    ids.ObjectID
	Name                  string
	Kind                  ObjectKind
	StreamID              ids.ObjectID
	TenantType            ids.TenantTypeID
	CompletedMaxAgeMicros ids.DurationMicros
	CompletedMaxSizeBytes uint64
	Dropped               bool
}

func effectiveKind(cfg ObjectConfig) ObjectKind {
	if cfg.Kind != ObjectKindUnknown {
		return cfg.Kind
	}
	switch cfg.StreamID {
	case 0:
		return ObjectKindSchedule
	case cfg.ID:
		return ObjectKindQueue
	default:
		return ObjectKindConsumer
	}
}

// ExpectedOutcome states one terminal delivery outcome that must yield a
// completed_event record unless disabled, cleared, evicted, or replaced after
// REDRIVE.
type ExpectedOutcome struct {
	ObjectID  ids.ObjectID
	Tenant    keyspace.Tenant
	EventID   [16]byte
	Outcome   consumerkey.CompletedOutcome
	CommitLSN logentry.LSN
	ShardID   ids.ShardID
}

// PurgedTenantSpec identifies a purged tenant and its shard for SE-8
// zero-tenant-byte verification. When PurgeLSN is absent, purge LSNs are derived
// strictly from WAL TableDeleteRange entries covering the tenant's 0x26 span.
// PrePurgeMarkers holds sentinel byte sequences that must never remain in
// CompactedRawBytes even after legitimate post-purge tenant reuse.
type PurgedTenantSpec struct {
	Tenant          keyspace.Tenant
	TenantID        string
	ShardID         ids.ShardID
	PurgeLSN        opt.Val[logentry.LSN]
	PurgeOp         opt.Val[int]
	PrePurgeMarkers [][]byte
}

// CompletedReadCheck pairs one completed_events() operation with its caller
// target, credential observation, and expected authorization decision.
type CompletedReadCheck struct {
	Op           history.Op
	ObjectID     ids.ObjectID
	Tenant       keyspace.Tenant
	CrossTenant  bool
	TenantColumn string
	Auth         checkcore.AuthObservation
	Allows       bool
	// Modelled is true only when the caller explicitly modeled the privilege
	// outcome; unmodelled completed_events() reads never credit verified
	// privilege scenes.
	Modelled bool
}

// Input configures one independent EV-12 / EV-9 / EV-11 / SE-8 verification.
type Input struct {
	ShardMap          shardmap.Map
	LayersByShard     map[ids.ShardID]history.Model
	CommitsByShard    map[ids.ShardID][]history.Commit
	Ops               []history.Op
	CommitOps         map[checkcore.CommitRef]int
	Objects           []ObjectConfig
	Markers           map[int64]int
	ExpectedOutcomes  []ExpectedOutcome
	PurgedTenants     []PurgedTenantSpec
	CompactedRawBytes map[ids.ShardID][]byte
	SpaceWindows      []history.DiskSpaceWindow
	Findings          *checkcore.Findings
	Reads             []CompletedReadCheck
}

type recordKey struct {
	objID   ids.ObjectID
	tenant  keyspace.Tenant
	eventID [16]byte
}

type tenantKey struct {
	objID  ids.ObjectID
	tenant keyspace.Tenant
}

type bucketKey struct {
	objID  ids.ObjectID
	bucket uint16
}

type shardObjKey struct {
	sid   ids.ShardID
	objID ids.ObjectID
}

// Check runs all completedcheck invariants and appends violations and scene
// counts to in.Findings.
func Check(in Input) error {
	if in.Findings == nil {
		return errors.New("completedcheck: Findings is nil")
	}
	in.Findings.EnsureScenes(SceneNames()...)
	sm := in.ShardMap
	if len(sm.Ranges) == 0 && len(sm.Pins) == 0 {
		sm = shardmap.Default()
	}

	// Start strictly from caller-supplied pre-WAL Objects; never pre-scan
	// final WAL descriptors into initial state.
	initialCfgs := make(map[ids.ObjectID]ObjectConfig, len(in.Objects))
	for _, cfg := range in.Objects {
		initialCfgs[cfg.ID] = cfg
	}

	wal := checkWALAndEV12(sm, in, initialCfgs)
	liveRecs := checkLayers(sm, in.LayersByShard, initialCfgs, wal.finalCfgs, wal.sizeExempt, in.Findings)
	checkCausedBy(in)
	checkPurgedErasure(in.LayersByShard, in.PurgedTenants, wal.purges, wal.latestPutLSN, wal.latestPutByTimeLSN, wal.latestPutByTenant, wal.latestTenantWrite, in.CompactedRawBytes, in.Findings)
	checkCompletedReads(in.Reads, in.Ops, in.CommitOps, initialCfgs, wal.finalCfgs, liveRecs, wal.walOutcomes, wal.latestPutLSN, in.PurgedTenants, wal.purges, in.Findings)
	return nil
}

func compareRecordKey(a, b recordKey) int {
	if a.objID != b.objID {
		if a.objID < b.objID {
			return -1
		}
		return 1
	}
	if a.tenant != b.tenant {
		return checkcore.CompareTenant(a.tenant, b.tenant)
	}
	return bytes.Compare(a.eventID[:], b.eventID[:])
}

func compareTenantKey(a, b tenantKey) int {
	if a.objID != b.objID {
		if a.objID < b.objID {
			return -1
		}
		return 1
	}
	return checkcore.CompareTenant(a.tenant, b.tenant)
}

func compareBucketKey(a, b bucketKey) int {
	if a.objID != b.objID {
		if a.objID < b.objID {
			return -1
		}
		return 1
	}
	if a.bucket < b.bucket {
		return -1
	}
	if a.bucket > b.bucket {
		return 1
	}
	return 0
}
