package queryprocessor

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type minCatalogVersionKey struct{}

// WithMinCatalogVersion attaches the requested minimum catalog version from
// x-osmia-min-catalog-version to ctx so Processor waits for catalog catch-up
// before opening snapshots.
func WithMinCatalogVersion(ctx context.Context, v uint64) context.Context {
	return context.WithValue(ctx, minCatalogVersionKey{}, logentry.LSN(v))
}

func minCatalogVersion(ctx context.Context) (logentry.LSN, bool) {
	v, ok := ctx.Value(minCatalogVersionKey{}).(logentry.LSN)
	return v, ok
}

// Shard is a single shard (Meta, Shard 0, or a tenant Data Shard).
type Shard interface {
	ID() ids.ShardID
	Storage() Storage
	Journal() Journal
	LeaderTime() time.Time
	MonoNow() clock.Mono
	BeginInFlight(mode SlotAdmission) (release func(), err error)
	Processor() (*Processor, bool)
}

// ShardRouter routes shard lookups and catalog catch-up across Meta, Shard 0,
// and tenant Data Shards.
type ShardRouter interface {
	Meta() Shard
	Global() Shard
	DataShards() []Shard
	ShardForTenant(typeID ids.TenantTypeID, tenantID string) (Shard, error)
	MetaCatalogVersion(ctx context.Context) (logentry.LSN, error)
	CatchUpCatalog(ctx context.Context, minVersion logentry.LSN, shardIDs ...ids.ShardID) error
	CatchUpCatalogFor(ctx context.Context, minVersion logentry.LSN, subject dberr.ConstMsg, shardIDs ...ids.ShardID) error
	DatabaseHistory() opt.Val[ids.DatabaseHistory]
	SignStamp(ids.Stamp) (string, error)
	VerifyStamp(stamp.Parsed) (ids.Stamp, error)
	ShardMapEpoch() ids.ShardMapEpoch
	Watches() (WatchRegistry, bool)
	DropOutbox(ctx context.Context, d OutboxDrop) ([]ShardDiscardCount, error)
	AwaitJobStopBarrier(ctx context.Context, target StopBarrierTarget, commitLSN logentry.LSN) error
}

// StopBarrierTarget names the chunk executions that a job stop barrier stops.
// It is StopOneJob, StopTenantJobs, or StopAllJobs.
//
//sumtype:decl
type StopBarrierTarget interface{ stopBarrierTarget() }

// StopOneJob stops the active chunks of JobID that run with a StopSeq below
// StopSeq. When StopSeq is math.MaxUint64, it stops every active chunk of
// JobID (including chunks at equal StopSeq) and ends the job. JobID must not
// be zero.
type StopOneJob struct {
	JobID   ids.JobID
	StopSeq uint64
}

// StopTenantJobs stops every local chunk of every job belonging to Tenant.
// Tenant must name a tenant (HasTenant is true).
type StopTenantJobs struct {
	Tenant keyspace.Tenant
}

// StopAllJobs stops every chunk of every job and requests the cleanup of the
// orphan progress keys, for a caller that does not know which jobs ended.
type StopAllJobs struct{}

func (StopOneJob) stopBarrierTarget()     {}
func (StopTenantJobs) stopBarrierTarget() {}
func (StopAllJobs) stopBarrierTarget()    {}

// OutboxDrop describes what DROP OUTBOX discards and the DISK_FULL policy
// stamped on its commit requests.
type OutboxDrop struct {
	To             bool
	Tenant         keyspace.Tenant
	TenantKey      tenant.Key
	Target         opt.Val[ids.ObjectID]
	DiskFullPolicy commitrequest.DiskFullPolicy
	// OnUnknownDiscard, when non-nil, is registered with the target shard's
	// pending-audit queue when a discard request returns Unknown with a
	// non-zero Ticket and OutboxDiscarded > 0, and runs only if that entry
	// applies in the issuing term.
	OnUnknownDiscard func(shardID ids.ShardID, count uint64)
}

// ShardDiscardCount is the number of events discarded on one shard.
type ShardDiscardCount struct {
	ShardID ids.ShardID
	Count   uint64
}

type singleShard struct {
	reader *reader
}

func (s singleShard) ID() ids.ShardID                             { return shardmap.GlobalID }
func (s singleShard) Storage() Storage                            { return s.reader.storage }
func (s singleShard) Journal() Journal                            { return s.reader.journal }
func (s singleShard) LeaderTime() time.Time                       { return s.reader.now() }
func (s singleShard) MonoNow() clock.Mono                         { return s.reader.monoNow() }
func (s singleShard) BeginInFlight(SlotAdmission) (func(), error) { return func() {}, nil }
func (s singleShard) Processor() (*Processor, bool)               { return nil, false }

type singleShardRouter struct {
	shard    singleShard
	identity opt.Val[stamp.Identity]
}

func (r singleShardRouter) Meta() Shard         { return r.shard }
func (r singleShardRouter) Global() Shard       { return r.shard }
func (r singleShardRouter) DataShards() []Shard { return []Shard{r.shard} }
func (r singleShardRouter) DatabaseHistory() opt.Val[ids.DatabaseHistory] {
	return identityHistory(r.identity)
}
func (r singleShardRouter) SignStamp(st ids.Stamp) (string, error) {
	return signStampWith(r.identity, st)
}
func (r singleShardRouter) VerifyStamp(p stamp.Parsed) (ids.Stamp, error) {
	return verifyStampWith(r.identity, p)
}
func (r singleShardRouter) ShardMapEpoch() ids.ShardMapEpoch { return shardmap.Default().Epoch }

func identityHistory(idOpt opt.Val[stamp.Identity]) opt.Val[ids.DatabaseHistory] {
	if id, ok := idOpt.Get(); ok {
		return opt.Some(id.History())
	}
	return opt.None[ids.DatabaseHistory]()
}

func signStampWith(idOpt opt.Val[stamp.Identity], st ids.Stamp) (string, error) {
	id, ok := idOpt.Get()
	if !ok {
		return "", errors.New("sign stamp: database identity and signing key are not set")
	}
	return id.Sign(st)
}

func verifyStampWith(idOpt opt.Val[stamp.Identity], p stamp.Parsed) (ids.Stamp, error) {
	id, ok := idOpt.Get()
	if !ok {
		return 0, errors.New("verify stamp: database identity and signing key are not set")
	}
	st, err := id.Verify(p)
	switch {
	case err == nil:
		return st, nil
	case errors.Is(err, stamp.ErrHistoryMismatch):
		return 0, dberr.New(reasons.WatermarkInvalid, "stamp database history does not match this database")
	case errors.Is(err, stamp.ErrInvalidStamp):
		return 0, dberr.New(reasons.InvalidValue, "stamp token is invalid")
	case errors.Is(err, stamp.ErrSignatureMismatch):
		return 0, dberr.New(reasons.InvalidValue, "stamp signature is invalid")
	default:
		return 0, err
	}
}

func randomStampIdentity(dh ids.DatabaseHistory) (stamp.Identity, error) {
	sk, err := stamp.GenerateSigningKey(rand.Reader, opt.None[stamp.SigningKey]())
	if err != nil {
		return stamp.Identity{}, err
	}
	return stamp.NewIdentity(dh, sk)
}
func (r singleShardRouter) Watches() (WatchRegistry, bool) { return nil, false }
func (r singleShardRouter) ShardForTenant(ids.TenantTypeID, string) (Shard, error) {
	return r.shard, nil
}

func (r singleShardRouter) MetaCatalogVersion(ctx context.Context) (logentry.LSN, error) {
	lsn, err := r.shard.reader.readLSN(ctx)
	if err != nil {
		return 0, err
	}
	if err := r.shard.reader.waitApplied(ctx, lsn); err != nil {
		return 0, err
	}
	v, err := r.shard.reader.storage.View()
	if err != nil {
		return 0, snapshots.StateStopped()
	}
	ver := v.CatalogVersion()
	if cerr := v.Close(); cerr != nil {
		return 0, cerr
	}
	return ver, nil
}

func (r singleShardRouter) CatchUpCatalog(ctx context.Context, minVersion logentry.LSN, shardIDs ...ids.ShardID) error {
	return r.CatchUpCatalogFor(ctx, minVersion, "x-osmia-min-catalog-version", shardIDs...)
}

func (r singleShardRouter) CatchUpCatalogFor(ctx context.Context, minVersion logentry.LSN, subject dberr.ConstMsg, _ ...ids.ShardID) error {
	committed, err := r.MetaCatalogVersion(ctx)
	if err != nil {
		return err
	}
	if minVersion > committed {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the requested %s %d exceeds the committed catalog version %d", dberr.Const(subject), uint64(minVersion), uint64(committed)))
	}
	return nil
}

func (singleShardRouter) DropOutbox(context.Context, OutboxDrop) ([]ShardDiscardCount, error) {
	return nil, dberr.New(reasons.Unimplemented, "this server runs DROP OUTBOX only with the shards of a node")
}

func (singleShardRouter) AwaitJobStopBarrier(context.Context, StopBarrierTarget, logentry.LSN) error {
	return nil
}

// mvShardAdapter narrows Shard to multiview.Shard without exposing *Processor
// or slotgate.Admission to internal/multiview.
//
//exhaustruct:enforce
type mvShardAdapter struct {
	sh        Shard
	admission slotgate.Admission
}

func (a mvShardAdapter) ID() ids.ShardID            { return a.sh.ID() }
func (a mvShardAdapter) Storage() snapshots.Storage { return a.sh.Storage() }
func (a mvShardAdapter) Journal() snapshots.Journal { return a.sh.Journal() }
func (a mvShardAdapter) LeaderTime() time.Time      { return a.sh.LeaderTime() }
func (a mvShardAdapter) MonoNow() clock.Mono        { return a.sh.MonoNow() }
func (a mvShardAdapter) BeginInFlight() (func(), error) {
	return a.sh.BeginInFlight(a.admission)
}
func (a mvShardAdapter) Snapshots() (*snapshots.Registry, bool) {
	sp, ok := a.sh.Processor()
	if !ok {
		return nil, false
	}
	return sp.snapshots, true
}
func (a mvShardAdapter) WaitAllRefTickets(ctx context.Context) error {
	sp, ok := a.sh.Processor()
	if !ok {
		return nil
	}
	return sp.sharedRefs.WaitAllRefTickets(ctx)
}

//exhaustruct:enforce
type mvRouterAdapter struct {
	r         ShardRouter
	admission slotgate.Admission
}

func (a mvRouterAdapter) Meta() multiview.Shard {
	return mvShardAdapter{sh: a.r.Meta(), admission: a.admission}
}
func (a mvRouterAdapter) Global() multiview.Shard {
	return mvShardAdapter{sh: a.r.Global(), admission: a.admission}
}
func (a mvRouterAdapter) DataShards() []multiview.Shard {
	src := a.r.DataShards()
	out := make([]multiview.Shard, len(src))
	for i, sh := range src {
		out[i] = mvShardAdapter{sh: sh, admission: a.admission}
	}
	return out
}
func (a mvRouterAdapter) ShardForTenant(typeID ids.TenantTypeID, tenantID string) (multiview.Shard, error) {
	sh, err := a.r.ShardForTenant(typeID, tenantID)
	if err != nil {
		return nil, err
	}
	return mvShardAdapter{sh: sh, admission: a.admission}, nil
}
func (a mvRouterAdapter) MetaCatalogVersion(ctx context.Context) (logentry.LSN, error) {
	return a.r.MetaCatalogVersion(ctx)
}
func (a mvRouterAdapter) CatchUpCatalog(ctx context.Context, minVersion logentry.LSN, shardIDs ...ids.ShardID) error {
	return a.r.CatchUpCatalog(ctx, minVersion, shardIDs...)
}

func (p *Processor) catchUpCatalog(ctx context.Context, shardIDs ...ids.ShardID) error {
	minVer, set := minCatalogVersion(ctx)
	if !set && !p.sharedRefs.IsMultiShard() {
		return nil
	}
	if !set && len(shardIDs) == 1 && shardIDs[0] == shardmap.MetaID {
		return nil
	}
	return p.router.CatchUpCatalog(ctx, minVer, shardIDs...)
}

func crossTenant(s syntax.Statement) bool {
	if e, ok := s.(*syntax.Explain); ok {
		s = e.Statement
	}
	q, ok := s.(*syntax.Query)
	return ok && q.CrossTenant
}
