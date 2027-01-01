package queryprocessor

import (
	"context"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// WatchHistoryResult classifies a Watch gap check against applied commit history.
type WatchHistoryResult uint8

const (
	WatchHistoryClean WatchHistoryResult = iota
	WatchHistoryChanged
	WatchHistoryTrimmed
)

// WatchPos captures the applied position of a shard (and optionally RefKV)
// along with its catalog version and ShardMap epoch.
type WatchPos struct {
	LSN            logentry.LSN
	RefLSN         opt.Val[logentry.LSN]
	CatalogVersion ids.CatalogVersion
	ShardMapEpoch  ids.ShardMapEpoch
}

// WatchOutcome is the sealed reason a Watch entry woke from the registry.
//
//sumtype:decl
type WatchOutcome interface {
	watchOutcome()
}

type WatchOutcomeChanged struct{}

func (WatchOutcomeChanged) watchOutcome() {}

type WatchOutcomeCatalogChanged struct{}

func (WatchOutcomeCatalogChanged) watchOutcome() {}

type WatchOutcomeHistoryOverflow struct{}

func (WatchOutcomeHistoryOverflow) watchOutcome() {}

type WatchOutcomeSnapshotRestored struct{}

func (WatchOutcomeSnapshotRestored) watchOutcome() {}

type WatchOutcomeFenced struct {
	Tenant  tenant.Key
	Fenced  bool
	FenceID opt.Val[fencetoken.FenceID]
}

func (WatchOutcomeFenced) watchOutcome() {}

type WatchOutcomeKilled struct{}

func (WatchOutcomeKilled) watchOutcome() {}

type WatchOutcomeClosed struct{}

func (WatchOutcomeClosed) watchOutcome() {}

// WatchWakeEvent carries the terminal outcome and applied position of a Watch.
type WatchWakeEvent struct {
	Outcome WatchOutcome
	Pos     WatchPos
}

// WatchWaitResult is the sealed result of waiting for a Watch wake event, a
// heartbeat timer tick, or context cancellation.
//
//sumtype:decl
type WatchWaitResult interface {
	watchWaitResult()
}

type WatchWaitWake struct {
	Event WatchWakeEvent
}

func (WatchWaitWake) watchWaitResult() {}

type WatchWaitHeartbeat struct{}

func (WatchWaitHeartbeat) watchWaitResult() {}

type WatchWaitDone struct {
	Err error
}

func (WatchWaitDone) watchWaitResult() {}

// WatchTenantSpec identifies the tenant and fence token digest of a tenanted
// Watch.
type WatchTenantSpec struct {
	Key        tenant.Key
	TypeName   dberr.Ident
	FenceKey   keyspace.Tenant
	FenceToken fencetoken.Digest
}

// WatchSpec holds the immutable registration inputs for WatchRegistry.
type WatchSpec struct {
	ID                 ids.WatchID
	ShardID            ids.ShardID
	BasePos            WatchPos
	ReadsShared        bool
	LocalReads         []commitrequest.Range
	SharedReads        []commitrequest.Range
	ReadRecordBytes    int64
	Tenant             opt.Val[WatchTenantSpec]
	Principal          authz.Principal
	Tag                opt.Val[ids.Tag]
	StartedAt          time.Time
	Fingerprint        string
	Statement          string
	StatementTruncated bool
	Evict              func(error)
}

// WatchHandle is the caller-side handle for one registered Watch.
type WatchHandle interface {
	ID() ids.WatchID
	Promote() bool
	Close()
	TryWake() (WatchWakeEvent, bool)
	Wait(ctx context.Context, hb <-chan time.Time) WatchWaitResult
}

// WatchRegistry is the narrow caller-side contract backing node-wide Watch
// admission, registration, applied-history gap checks, and event metrics.
type WatchRegistry interface {
	ReserveSlot() (release func(), err error)
	RegisterProvisional(ctx context.Context, spec WatchSpec) (WatchHandle, WatchPos, error)
	CheckLocalHistory(shardID ids.ShardID, baseLSN logentry.LSN, reads []commitrequest.Range) WatchHistoryResult
	CheckRefHistory(baseRefLSN logentry.LSN, reads []commitrequest.Range) WatchHistoryResult
	RecordEvent(shardID ids.ShardID, outcome WatchOutcome)
	Kill(id ids.WatchID) bool
}

// WatchSurvivingTargets holds the object IDs (and any non-schema-scoped
// privileges) checked against the live AuthSnapshot for surviving-object
// SELECT re-authorization.
type WatchSurvivingTargets struct {
	ObjectIDs       []ids.ObjectID
	ExtraPrivileges []authz.RequiredPrivilege
}

// WatchFrameState identifies the state of a streamed WatchResponse frame.
type WatchFrameState uint8

const (
	WatchStateWatching WatchFrameState = iota + 1
	WatchStateHeartbeat
	WatchStateChanged
)

// WatchFrame carries one response frame emitted by RunWatch.
type WatchFrame struct {
	State     WatchFrameState
	Watermark string
}

// WatchRequest holds the validated inputs and callbacks for RunWatch.
type WatchRequest struct {
	Tenant         tenant.Key
	Fence          fencetoken.Digest
	SQL            string
	PageSize       uint32
	PageToken      string
	AfterWatermark string
	Cap            auth.QueryCap
	// CheckLiveAuth re-verifies the caller's live credential against the
	// latest AuthSnapshot when authentication is enabled.
	CheckLiveAuth func() (opt.Val[auth.LivePrincipal], error)
	// EvictErr reports the first eviction or stop error recorded on the stream.
	EvictErr func() error
	// Evict cancels the stream when WatchRegistry evicts the watch (for
	// example on FENCE TENANT or KILL WATCH).
	Evict func(error)
	// OnRegistered registers the watch with session tracking once the gap
	// check passed clean and before Promote and WATCH_STATE_WATCHING.
	OnRegistered func(WatchSurvivingTargets) (unregister func(), err error)
	// Send writes one response frame to the client stream.
	Send func(WatchFrame) error
}
