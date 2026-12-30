// Package consumerupkeep builds and caches per-shard ConsumerSet views from
// catalog state, executes consumer commit requests with catalog catch-up and
// retry handling, and drives consumer backfill/expiry and schedule firing steps
// inside streamupkeep's transition pass.
//
// Invariants:
//   - Immutable ConsumerSet values are shared across Data Shards with the same
//     global flag in a bounded version cache (up to maxCachedConsumerSets
//     versions per flag, evicting the oldest entry when full). ResetShard clears
//     that flag's shared version cache after a snapshot install. Runner.Source
//     returns a cached set without calling WaitCatalogApplied when a positive
//     wantVer matches an entry in the cache.
//   - CommitOf catches the target shard up with Meta's catalog before building
//     its request and retries via shardcommit.CommitRetry only when BuildAgain
//     waits for a newer catalog version.
//   - Runner.RunConsumers finishes a consumer work item only when the commit
//     answer has More=false; after ConsumerExpire finishes it notifies
//     ConsumersReady so delivery resumes.
//   - For each Consumer that it reaches, Runner.RunConsumers pends the earliest
//     indexed wait-due time after now, also when an overdue key is ahead of
//     it, and pends no wait-due time at or before now.
//   - Runner.RunSchedules fires each due schedule at most once per pass on the
//     global shard, recording NextDue on the pass cursor so subsequent firings
//     are not lost behind concurrent triggers or settlements.
//   - While DiskFull reports true, RunConsumers holds ConsumerBackfill (also
//     finishing only the pass item on mid-flight DISK_FULL) and RunSchedules
//     holds schedules marked BlockedDiskFull; when disk space recovers, the
//     transition pass wakes and resumes them.
package consumerupkeep

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cron"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// ConsumerSet holds the Consumers, Queues, Schedules (global shard only), and
// tenant type names decoded from one catalog version of a Data Shard.
type ConsumerSet struct {
	catalog              logentry.LSN
	streams              map[logentry.StreamID]*setStream
	consumers            map[ids.ObjectID]adjudicator.Consumer
	tenantTypes          map[ids.TenantTypeID]dberr.Ident
	ofTenantType         map[ids.TenantTypeID][]ids.ObjectID
	schedules            []ids.ObjectID
	outboxPaused         bool
	backgroundPaused     bool
	scheduleResumeMicros opt.Val[ids.EpochMicros]
}

type setStream struct {
	consumers []ids.ObjectID
	columns   []catalog.Column
}

var _ adjudicator.ConsumerSet = (*ConsumerSet)(nil)

func (s *ConsumerSet) Catalog() logentry.LSN { return s.catalog }

func (s *ConsumerSet) Stream(id logentry.StreamID) ([]ids.ObjectID, bool) {
	st, ok := s.streams[id]
	if !ok {
		return nil, false
	}
	return st.consumers, true
}

func (s *ConsumerSet) Consumer(id ids.ObjectID) (adjudicator.Consumer, bool) {
	c, ok := s.consumers[id]
	return c, ok
}

func (s *ConsumerSet) OfTenantType(typeID ids.TenantTypeID) []ids.ObjectID {
	return s.ofTenantType[typeID]
}

func (s *ConsumerSet) OutboxPaused() bool { return s.outboxPaused }

func (s *ConsumerSet) BackgroundPaused() bool { return s.backgroundPaused }

func (s *ConsumerSet) ScheduleResumeMicros() opt.Val[ids.EpochMicros] {
	return s.scheduleResumeMicros
}

// TenantTypeName returns the formatted tenant type name for id.
func (s *ConsumerSet) TenantTypeName(id ids.TenantTypeID) (string, bool) {
	name, ok := s.tenantTypes[id]
	return name.String(), ok
}

// StreamColumns returns the event schema columns for stream id.
func (s *ConsumerSet) StreamColumns(id logentry.StreamID) ([]catalog.Column, bool) {
	st, ok := s.streams[id]
	if !ok {
		return nil, false
	}
	return st.columns, true
}

// buildConsumerSet decodes the ConsumerSet of v in a single namespace scan,
// avoiding full descriptor scans over unrelated tables. When global is true,
// it also includes Schedules.
func buildConsumerSet(v *statemachine.View, global bool) (*ConsumerSet, error) {
	scan := catalog.Scan(v.Scan)
	get := catalog.Get(v.Get)
	control, err := get.ControlState()
	if err != nil {
		return nil, err
	}
	set := &ConsumerSet{
		catalog:              v.CatalogVersion(),
		streams:              map[logentry.StreamID]*setStream{},
		consumers:            map[ids.ObjectID]adjudicator.Consumer{},
		tenantTypes:          map[ids.TenantTypeID]dberr.Ident{},
		outboxPaused:         control.OutboxPaused,
		backgroundPaused:     control.BackgroundPaused,
		scheduleResumeMicros: control.ScheduleResumeMicros,
	}
	err = scan.Names(catalog.NoNamespace, func(namespace string, ns catalog.NameTarget) error {
		if ns.Kind != catalog.KindNamespace {
			return nil
		}
		return scan.Names(ns.ID, func(name string, target catalog.NameTarget) error {
			switch target.Kind {
			case catalog.KindStream:
				d, found, err := get.Descriptor(target.ID)
				if err != nil {
					return err
				}
				st, ok := d.(*catalog.Stream)
				if !found || !ok {
					return fmt.Errorf("the name of the %s %d names no definition of a %s", target.Kind, target.ID, target.Kind)
				}
				sst := &setStream{columns: st.Schema.Columns}
				for _, a := range st.Consumers {
					desc, found, err := get.Descriptor(a.ID)
					if err != nil {
						return err
					}
					c, ok := desc.(*catalog.Consumer)
					if !found || !ok {
						return fmt.Errorf("the stream %d has the consumer %d, which has no definition of a consumer", st.ID, a.ID)
					}
					ac, err := adjudicatorConsumer(c)
					if err != nil {
						return err
					}
					ac.TenantType = st.Schema.TenantType
					set.consumers[a.ID] = ac
					sst.consumers = append(sst.consumers, a.ID)
				}
				set.streams[logentry.StreamID(st.ID)] = sst
			case catalog.KindQueue:
				d, found, err := get.Descriptor(target.ID)
				if err != nil {
					return err
				}
				q, ok := d.(*catalog.Queue)
				if !found || !ok {
					return fmt.Errorf("the name of the %s %d names no definition of a %s", target.Kind, target.ID, target.Kind)
				}
				nameIdent, err := catalog.QualifiedName(namespace, "object", name)
				if err != nil {
					return err
				}
				set.consumers[q.ID] = adjudicatorQueue(q, nameIdent)
				set.streams[q.ID] = &setStream{consumers: []ids.ObjectID{q.ID}, columns: q.Schema.Columns}
			case catalog.KindSchedule:
				if !global {
					return nil
				}
				d, found, err := get.Descriptor(target.ID)
				if err != nil {
					return err
				}
				sch, ok := d.(*catalog.Schedule)
				if !found || !ok {
					return fmt.Errorf("the name of the %s %d names no definition of a %s", target.Kind, target.ID, target.Kind)
				}
				nameIdent, err := catalog.QualifiedName(namespace, "object", name)
				if err != nil {
					return err
				}
				c, err := adjudicatorSchedule(sch, nameIdent)
				if err != nil {
					return err
				}
				set.consumers[sch.ID] = c
				set.streams[sch.ID] = &setStream{consumers: []ids.ObjectID{sch.ID}}
				set.schedules = append(set.schedules, sch.ID)
			case catalog.KindType:
				raw, found, err := v.Get(catalog.DescriptorKey(target.ID))
				if err != nil || !found {
					return err
				}
				isTenant, err := catalog.IsTenantTypeDescriptor(raw)
				if err != nil || !isTenant {
					return err
				}
				nameIdent, err := catalog.QualifiedName(namespace, "type", name)
				if err != nil {
					return err
				}
				set.tenantTypes[ids.TenantTypeID(target.ID)] = nameIdent
			case catalog.KindNamespace, catalog.KindTable, catalog.KindConsumer:
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	set.ofTenantType = map[ids.TenantTypeID][]ids.ObjectID{}
	for _, id := range slices.Sorted(maps.Keys(set.consumers)) {
		if tt := set.consumers[id].TenantType; tt != 0 {
			set.ofTenantType[tt] = append(set.ofTenantType[tt], id)
		}
	}
	if global {
		slices.Sort(set.schedules)
	}
	return set, nil
}

// AdjudicatorLimits converts catalog limits into commitrequest.StreamLimits.
func AdjudicatorLimits(l catalog.Limits) commitrequest.StreamLimits {
	return commitrequest.StreamLimits{
		MaxAge:           l.MaxAge,
		MaxSize:          l.MaxSize,
		MaxSizePerTenant: l.MaxSizePerTenant,
		DropOldest:       l.DropOldest,
		IsQueue:          l.IsQueue,
		IsSchedule:       l.IsSchedule,
	}
}

func adjudicatorSchedule(d *catalog.Schedule, name dberr.Ident) (adjudicator.Consumer, error) {
	rule, err := cron.Parse(d.Cron, d.TimeZone)
	if err != nil {
		return adjudicator.Consumer{}, fmt.Errorf("the schedule %d has the cron expression %q in the time zone %q: %w", d.ID, d.Cron, d.TimeZone, err)
	}
	anchor, err := d.CommittedAnchor()
	if err != nil {
		return adjudicator.Consumer{}, err
	}
	return withDelivery(adjudicator.Consumer{
		ID:      d.ID,
		Stream:  d.ID,
		Start:   adjudicator.ConsumerStartLatest,
		IsQueue: true,
		Name:    name,
		Limits:  AdjudicatorLimits(d.Limits()),
		Firing:  adjudicator.ScheduleFiring{Cron: rule, Paused: d.PausedAt.IsSome(), AnchorMicros: anchor},
	}, d.DeliveryPolicy, catalog.TenantDeliveryLimits{}, catalog.ScheduleCompletedMaxAgeDefaultMicros), nil
}

func withDelivery(c adjudicator.Consumer, p catalog.DeliveryPolicy, l catalog.TenantDeliveryLimits, defaultCompletedAge ids.DurationMicros) adjudicator.Consumer {
	c.MaxInflightPerTenant, _ = l.MaxInflightPerTenant.Get()
	c.MaxInflight, _ = p.MaxInflight.Get()
	c.AckWaitMicros, c.MaxDeliver, c.MaxDefer = p.AckWait, p.MaxDeliver, p.MaxDefer
	c.RetryDelayMinMicros, c.RetryDelayMaxMicros = p.RetryDelayMin, p.RetryDelayMax
	c.DeadLetterMaxAge = p.DeadLetterMaxAge
	c.DeadLetterMaxSize = p.DeadLetterMaxSize
	c.DeadLetterMaxSizePerTenant = l.DeadLetterMaxSizePerTenant
	c.CompletedMaxAgeMicros = p.CompletedMaxAgeOr(defaultCompletedAge)
	c.CompletedMaxSizeBytes = p.EffectiveCompletedMaxSize()
	return c
}

func adjudicatorQueue(q *catalog.Queue, name dberr.Ident) adjudicator.Consumer {
	return withDelivery(adjudicator.Consumer{
		ID:         q.ID,
		Stream:     q.ID,
		TenantType: q.Schema.TenantType,
		Start:      adjudicator.ConsumerStartLatest,
		IsQueue:    true,
		Name:       name,
		Limits:     AdjudicatorLimits(q.Limits()),
		Paused:     q.PausedAt.IsSome(),
	}, q.DeliveryPolicy, q.TenantDeliveryLimits, catalog.ConsumerCompletedMaxAgeDefaultMicros)
}

func adjudicatorConsumer(c *catalog.Consumer) (adjudicator.Consumer, error) {
	out := withDelivery(adjudicator.Consumer{
		ID:     c.ID,
		Stream: c.Stream,
		Paused: c.PausedAt.IsSome(),
	}, c.DeliveryPolicy, c.TenantDeliveryLimits, catalog.ConsumerCompletedMaxAgeDefaultMicros)
	var convErr error
	catalog.MatchConsumerStart(c.Start, catalog.ConsumerStartCases[struct{}]{
		Earliest: func(catalog.StartEarliest) struct{} {
			out.Start = adjudicator.ConsumerStartEarliest
			return struct{}{}
		},
		Latest: func(catalog.StartLatest) struct{} {
			out.Start = adjudicator.ConsumerStartLatest
			return struct{}{}
		},
		Time: func(catalog.StartTime) struct{} {
			at, takesLater, err := c.CommittedStartTime()
			if err != nil {
				convErr = err
				return struct{}{}
			}
			out.Start = adjudicator.ConsumerStartTime
			out.StartAtMicros = at
			out.StartTakesLater = takesLater
			return struct{}{}
		},
	})
	if convErr != nil {
		return adjudicator.Consumer{}, convErr
	}
	return out, nil
}

const maxCachedConsumerSets = 4

type versionCache struct {
	global bool
	mu     sync.Mutex
	sets   []*ConsumerSet
}

func (c *versionCache) get(ver logentry.LSN) (*ConsumerSet, bool) {
	if ver == 0 {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range c.sets {
		if s.catalog == ver {
			return s, true
		}
	}
	return nil, false
}

func (c *versionCache) at(v *statemachine.View) (*ConsumerSet, error) {
	ver := v.CatalogVersion()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range c.sets {
		if s.catalog == ver {
			return s, nil
		}
	}
	set, err := buildConsumerSet(v, c.global)
	if err != nil {
		return nil, err
	}
	if len(c.sets) == maxCachedConsumerSets {
		copy(c.sets, c.sets[1:])
		c.sets[len(c.sets)-1] = set
	} else {
		c.sets = append(c.sets, set)
	}
	return set, nil
}

func (c *versionCache) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.sets)
	c.sets = c.sets[:0]
}

// Shard exposes the per-shard operations that Runner needs.
//
//exhaustruct:enforce
type Shard struct {
	ID                 ids.ShardID
	IsGlobal           bool
	Machine            *statemachine.Machine
	CommittedLSN       func() logentry.LSN
	CatalogVersion     func() logentry.LSN
	Leading            func() (shardcommit.Leader, error)
	ConsumerState      func(ctx context.Context, id ids.ObjectID) (adjudicator.ConsumerState, error)
	WaitCatalogApplied func(ctx context.Context) error
}

// Config configures a Runner. Every field is required.
//
//exhaustruct:enforce
type Config struct {
	DataShards      []Shard
	CatchUpCatalog  func(ctx context.Context, shardID ids.ShardID) error
	ConsumersReady  func(shardID ids.ShardID, consumers []ids.ObjectID)
	DiskFull        func() bool
	OnScheduleFired func(shardID ids.ShardID, origin logentry.LSN, commitTime time.Time, count uint64)
}

// Runner owns shared ConsumerSet caches, consumer commit execution, and
// consumer/schedule transition steps.
type Runner struct {
	shards          map[ids.ShardID]Shard
	catalogs        map[ids.ShardID]*versionCache
	catchUpCatalog  func(ctx context.Context, shardID ids.ShardID) error
	consumersReady  func(shardID ids.ShardID, consumers []ids.ObjectID)
	diskFull        func() bool
	onScheduleFired func(shardID ids.ShardID, origin logentry.LSN, commitTime time.Time, count uint64)
	hooks           faultHooks
}

// New constructs a Runner for cfg.DataShards.
func New(cfg Config) *Runner {
	globalCache := &versionCache{global: true}
	tenantCache := &versionCache{global: false}
	shards := make(map[ids.ShardID]Shard, len(cfg.DataShards))
	catalogs := make(map[ids.ShardID]*versionCache, len(cfg.DataShards))
	for _, sh := range cfg.DataShards {
		shards[sh.ID] = sh
		shared := tenantCache
		if sh.IsGlobal {
			shared = globalCache
		}
		catalogs[sh.ID] = shared
	}
	return &Runner{
		shards:          shards,
		catalogs:        catalogs,
		catchUpCatalog:  cfg.CatchUpCatalog,
		consumersReady:  cfg.ConsumersReady,
		diskFull:        cfg.DiskFull,
		onScheduleFired: cfg.OnScheduleFired,
	}
}

func (r *Runner) isDiskFull() bool {
	return r.diskFull != nil && r.diskFull()
}

func shardMsg(id ids.ShardID) dberr.Msg {
	if sn, ok := shardmap.ShardNameOf(id); ok {
		return dberr.Sprintf("%q", dberr.IdentOf(sn))
	}
	return dberr.Sprintf("unknown")
}

// ResetShard clears the cached ConsumerSet for shardID after snapshot install.
func (r *Runner) ResetShard(shardID ids.ShardID) {
	if c := r.catalogs[shardID]; c != nil {
		c.reset()
	}
}

// SetAt returns the cached or freshly built ConsumerSet for v on shardID.
func (r *Runner) SetAt(shardID ids.ShardID, v *statemachine.View) (*ConsumerSet, error) {
	c := r.catalogs[shardID]
	if c == nil {
		return nil, fmt.Errorf("shard %q has no consumer catalog cache", shardID)
	}
	return c.at(v)
}

// Source returns the adjudicator.ConsumerSource for shardID.
func (r *Runner) Source(shardID ids.ShardID) adjudicator.ConsumerSource {
	sh, shOK := r.shards[shardID]
	cat, catOK := r.catalogs[shardID]
	return func(ctx context.Context, wantVer logentry.LSN) (adjudicator.ConsumerSet, error) {
		if !shOK || !catOK {
			return nil, fmt.Errorf("shard %q is not open on this node", shardID)
		}
		if set, ok := cat.get(wantVer); ok {
			return set, nil
		}
		if err := sh.WaitCatalogApplied(ctx); err != nil {
			return nil, err
		}
		v, err := sh.Machine.Views().View()
		if err != nil {
			return nil, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server reads no consumer")
		}
		set, err := cat.at(v)
		return set, errors.Join(err, v.Close())
	}
}

// Stream returns the Stream ID backing Consumer id in the catalog of shardID,
// or None when id is absent.
func (r *Runner) Stream(shardID ids.ShardID, id ids.ObjectID) (opt.Val[logentry.StreamID], error) {
	sh, shOK := r.shards[shardID]
	cat, catOK := r.catalogs[shardID]
	if !shOK || !catOK {
		return opt.None[logentry.StreamID](), fmt.Errorf("shard %q is not open on this node", shardID)
	}
	v, err := sh.Machine.Views().View()
	if err != nil {
		return opt.None[logentry.StreamID](), dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server settles no event")
	}
	set, err := cat.at(v)
	if err = errors.Join(err, v.Close()); err != nil {
		return opt.None[logentry.StreamID](), err
	}
	c, ok := set.Consumer(id)
	if !ok {
		return opt.None[logentry.StreamID](), nil
	}
	return opt.Some(c.Stream), nil
}

// CommitOf commits a consumer operation for tenant tn (or no tenant for
// NoTenant) on shardID with policy after catching up its catalog with Meta.
func (r *Runner) CommitOf(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, tn keyspace.Tenant, policy commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
	sh, ok := r.shards[shardID]
	if !ok {
		return commitrequest.Answer{}, fmt.Errorf("shard %q is not open on this node", shardID)
	}
	if err := r.catchUpCatalog(ctx, shardID); err != nil {
		return commitrequest.Answer{}, err
	}
	ans, err := shardcommit.Committer{
		Leading: sh.Leading,
		Build: func(context.Context) (commitrequest.Request, error) {
			req := commitrequest.Request{
				Snapshot:           sh.CommittedLSN(),
				StreamOps:          []commitrequest.StreamOp{op},
				BaseCatalogVersion: ids.CatalogVersion(sh.CatalogVersion()),
				DiskFullPolicy:     policy,
			}
			if tn.HasTenant() {
				req.Tenant, req.FencePrecondition = tn, &commitrequest.FencePrecondition{}
			}
			return req, nil
		},
		Committed:    shardcommit.CommittedOnly,
		Unknown:      shardcommit.UnknownErr,
		BeforeCommit: r.hooks.beforeCommitHook(shardID),
	}.CommitRetry(ctx, shardcommit.RetryLoop{
		OnAborted: func(commitrequest.Answer) (shardcommit.Outcome, error) {
			return shardcommit.Stop, dberr.NewMsg(reasons.LeaderUnavailable, dberr.Sprintf("the leader of shard %s aborted a request of a consumer; send the request again", shardMsg(shardID)))
		},
		OnBuildAgain: func(ctx context.Context, _ commitrequest.Answer) (shardcommit.Outcome, error) {
			if err := sh.WaitCatalogApplied(ctx); err != nil {
				return shardcommit.Stop, err
			}
			return shardcommit.Again, nil
		},
	})
	if _, isDeliver := op.(commitrequest.ConsumerDeliver); isDeliver {
		r.hooks.onAfterDeliver(shardID, ans)
	}
	return ans, err
}

// RunConsumers runs the first due consumer backfill or expiry step on sh.
// now is leader wall clock time (used for waitWork); deletable is
// DeletableUpTo() (used for dead_letter_max_age and completed_max_age).
func (r *Runner) RunConsumers(ctx context.Context, sh streamupkeep.Shard, v *statemachine.View, now, deletable ids.EpochMicros, p *streamupkeep.Pass) (bool, error) {
	cs, shOK := r.shards[sh.ID]
	cat, catOK := r.catalogs[sh.ID]
	if !shOK || !catOK {
		return false, fmt.Errorf("shard %q is not open on this node", sh.ID)
	}
	set, err := cat.at(v)
	if err != nil {
		return false, err
	}
	if set.BackgroundPaused() && !defectOn(defectBackgroundPausedIgnored) {
		return false, nil
	}
	for _, id := range slices.Sorted(maps.Keys(set.consumers)) {
		c := set.consumers[id]
		metaOpt, err := consumerMeta(v, id)
		if err != nil {
			return false, err
		}
		meta, found := metaOpt.Get()
		seekKey, err := streamupkeep.FirstKey(v, consumerkey.ConsumerSeekSpan(id))
		if err != nil {
			return false, err
		}
		seeking := seekKey.IsSome()
		if w := (streamupkeep.Work{Kind: streamupkeep.BackfillWork, ID: id}); !p.Finished(w) && (seeking || (c.Start != adjudicator.ConsumerStartLatest && (!found || !meta.BackfillDone))) && !r.isDiskFull() {
			return true, r.consumerOp(ctx, sh.ID, commitrequest.ConsumerBackfill{Stream: c.Stream, Consumer: id}, w, p, commitrequest.DiskFullRejectClient)
		}
		if !found {
			continue
		}
		var st adjudicator.ConsumerState
		if meta.ShardDeliveringCount > 0 {
			if st, err = cs.ConsumerState(ctx, id); err != nil {
				return false, err
			}
		}
		dlqAt, due, err := dlqDue(v, c, meta, deletable)
		if err != nil {
			return false, err
		}
		p.PendDue(st.NextDue)
		if at, ok := dlqAt.Get(); ok && at > deletable {
			p.PendDelete(at)
		}
		compAt, compDue, err := completedDue(v, c, deletable)
		if err != nil {
			return false, err
		}
		if at, ok := compAt.Get(); ok && at > deletable {
			p.PendDelete(at)
		}
		ready, nextWait, err := waitWork(v, id, now)
		if err != nil {
			return false, err
		}
		if ready {
			r.consumersReady(sh.ID, []ids.ObjectID{id})
		}
		if at, ok := nextWait.Get(); ok {
			p.Pend(at)
		}
		coldInflight := !st.Loaded && meta.ShardDeliveringCount > 0 && !defectOn(defectConsumerColdStartIgnoresInflight)
		w := streamupkeep.Work{Kind: streamupkeep.ConsumerExpireWork, ID: id}
		if p.Finished(w) && st.Due {
			p.RetryMono()
		}
		if !p.Finished(w) && (st.Due || due || compDue || coldInflight) {
			return true, r.consumerOp(ctx, sh.ID, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: id}, w, p, commitrequest.DiskFullAllowInternal)
		}
	}
	return false, nil
}

func (r *Runner) consumerOp(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, w streamupkeep.Work, p *streamupkeep.Pass, policy commitrequest.DiskFullPolicy) error {
	ans, err := r.CommitOf(ctx, shardID, op, keyspace.NoTenant(), policy)
	if policy == commitrequest.DiskFullRejectClient {
		if de, ok := errors.AsType[*dberr.Error](err); ok && de.Reason() == reasons.DiskFull {
			p.Finish(w)
			return nil
		}
	}
	if err != nil {
		return err
	}
	p.PendDue(ans.NextDue)
	if ans.More {
		return nil
	}
	p.Finish(w)
	if w.Kind == streamupkeep.ConsumerExpireWork {
		r.consumersReady(shardID, []ids.ObjectID{w.ID})
	}
	return nil
}

// RunSchedules fires the first due schedule on the global shard within p.
func (r *Runner) RunSchedules(ctx context.Context, sh streamupkeep.Shard, v *statemachine.View, now ids.EpochMicros, p *streamupkeep.Pass) (bool, error) {
	if !sh.IsGlobal {
		return false, nil
	}
	cat, ok := r.catalogs[sh.ID]
	if !ok {
		return false, fmt.Errorf("shard %q has no consumer catalog cache", sh.ID)
	}
	set, err := cat.at(v)
	if err != nil {
		return false, err
	}
	if set.BackgroundPaused() && !defectOn(defectBackgroundPausedIgnored) {
		return false, nil
	}
	for _, id := range set.schedules {
		c := set.consumers[id]
		if c.Firing.Paused && !defectOn(defectScheduleFiresWhilePaused) {
			continue
		}
		st, err := readScheduleState(v, id)
		if err != nil {
			return false, err
		}
		next, reset, ok := c.Firing.NextAt(st, set.ScheduleResumeMicros(), now)
		switch {
		case !ok:
		case next > now && !reset && !defectOn(defectScheduleFiresBeforeScheduledAt):
			p.Pend(next)
		default:
			if r.isDiskFull() && !reset && st.BlockedReason == streamkey.BlockedDiskFull && !defectOn(defectScheduleSkipsWhenDiskFull) {
				continue
			}
			if w := (streamupkeep.Work{Kind: streamupkeep.ScheduleFireWork, ID: id}); !p.Finished(w) {
				return true, r.fireSchedule(ctx, sh.ID, id, w, p)
			}
		}
	}
	return false, nil
}

func (r *Runner) fireSchedule(ctx context.Context, shardID ids.ShardID, id ids.ObjectID, w streamupkeep.Work, p *streamupkeep.Pass) error {
	p.Finish(w)
	ans, err := r.CommitOf(ctx, shardID, commitrequest.ScheduleFire{Schedule: id}, keyspace.NoTenant(), commitrequest.DiskFullAllowInternal)
	if err != nil {
		return err
	}
	if len(ans.Emits) > 0 && r.onScheduleFired != nil {
		r.onScheduleFired(shardID, ans.LSN, ans.CommitTime, uint64(len(ans.Emits)))
	}
	p.PendDue(ans.NextDue)
	return nil
}

func consumerMeta(v *statemachine.View, id ids.ObjectID) (opt.Val[consumerkey.ConsumerShardMeta], error) {
	raw, found, err := v.Get(consumerkey.ConsumerShardMetaKey(id))
	if err != nil || !found {
		return opt.None[consumerkey.ConsumerShardMeta](), err
	}
	m, err := consumerkey.DecodeConsumerShardMeta(raw)
	if err != nil {
		return opt.None[consumerkey.ConsumerShardMeta](), err
	}
	return opt.Some(m), nil
}

type keyScanner interface {
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
}

// firstWaitDue returns the time of the first wait-due key in span.
func firstWaitDue(s keyScanner, span keyspace.Span) (opt.Val[ids.EpochMicros], error) {
	first, err := streamupkeep.FirstKey(s, span)
	if err != nil {
		return opt.None[ids.EpochMicros](), err
	}
	key, ok := first.Get()
	if !ok {
		return opt.None[ids.EpochMicros](), nil
	}
	_, at, _, err := consumerkey.DecodeConsumerWaitDueKey(key)
	if err != nil {
		return opt.None[ids.EpochMicros](), err
	}
	return opt.Some(at), nil
}

// waitWork reports whether a waiting event of the Consumer id is due at now,
// and returns the earliest indexed time after now at which one is due.
func waitWork(s keyScanner, id ids.ObjectID, now ids.EpochMicros) (ready bool, next opt.Val[ids.EpochMicros], err error) {
	first, err := firstWaitDue(s, consumerkey.ConsumerWaitDueSpan(id))
	if err != nil {
		return false, opt.None[ids.EpochMicros](), err
	}
	at, ok := first.Get()
	if !ok {
		return false, opt.None[ids.EpochMicros](), nil
	}
	if at > now {
		return false, opt.Some(at), nil
	}
	next, err = firstWaitDue(s, consumerkey.ConsumerWaitDueAfterSpan(id, now))
	if err != nil {
		return false, opt.None[ids.EpochMicros](), err
	}
	return true, next, nil
}

// dlqDue returns when the oldest DLQ event of c passes dead_letter_max_age (if
// any) and whether any DLQ size or age limit is due at now.
func dlqDue(v *statemachine.View, c adjudicator.Consumer, meta consumerkey.ConsumerShardMeta, now ids.EpochMicros) (at opt.Val[ids.EpochMicros], due bool, err error) {
	if meta.ShardDLQCount == 0 {
		return opt.None[ids.EpochMicros](), false, nil
	}
	if most, ok := c.DeadLetterMaxSize.Get(); ok && meta.HeldBytes() > most {
		due = true
	}
	if most, ok := c.DeadLetterMaxSizePerTenant.Get(); ok && meta.ConvergedPerTenantBytes > most {
		due = true
	}
	maxAge, ok := c.DeadLetterMaxAge.Get()
	if !ok {
		return opt.None[ids.EpochMicros](), due, nil
	}
	first, err := streamupkeep.FirstKey(v, consumerkey.ConsumerDLQAgeSpan(c.ID))
	if err != nil {
		return opt.None[ids.EpochMicros](), false, err
	}
	key, ok := first.Get()
	if !ok {
		return opt.None[ids.EpochMicros](), due, nil
	}
	_, oldest, _, err := consumerkey.DecodeConsumerDLQAgeKey(key)
	if err != nil {
		return opt.None[ids.EpochMicros](), false, err
	}
	if oldest > ids.EpochMicros(math.MaxInt64).Sub(maxAge) {
		return opt.None[ids.EpochMicros](), due, nil
	}
	ageAt := oldest.Add(maxAge)
	return opt.Some(ageAt), due || ageAt <= now, nil
}

// completedDue returns when the oldest 0x26 completed_event record of c passes
// completed_max_age (if any) and whether completed_max_age or
// completed_max_bytes work is due at now.
func completedDue(v *statemachine.View, c adjudicator.Consumer, now ids.EpochMicros) (at opt.Val[ids.EpochMicros], due bool, err error) {
	raw, found, err := v.Get(consumerkey.CompletedShardCountsKey(c.ID))
	if err != nil || !found {
		return opt.None[ids.EpochMicros](), false, err
	}
	cs, err := consumerkey.DecodeCompletedCounts(raw)
	if err != nil {
		return opt.None[ids.EpochMicros](), false, err
	}
	if cs.Count == 0 {
		return opt.None[ids.EpochMicros](), false, nil
	}
	if c.CompletedMaxAgeMicros == 0 {
		return opt.None[ids.EpochMicros](), true, nil
	}
	due = cs.SizeBytes > c.CompletedMaxSizeBytes
	oldest, ok := cs.OldestCompletedAt.Get()
	if !ok || oldest > ids.EpochMicros(math.MaxInt64).Sub(c.CompletedMaxAgeMicros) {
		return opt.None[ids.EpochMicros](), due, nil
	}
	ageAt := oldest.Add(c.CompletedMaxAgeMicros)
	return opt.Some(ageAt), due || ageAt <= now, nil
}

func readScheduleState(v *statemachine.View, id ids.ObjectID) (streamkey.ScheduleState, error) {
	value, found, err := v.Get(streamkey.ScheduleStateKey(id))
	if err != nil || !found {
		return streamkey.ScheduleState{}, err
	}
	return streamkey.DecodeScheduleState(value)
}

// ScheduleOverdue returns how long Schedule d has waited past its next
// scheduled firing time at now.
func ScheduleOverdue(d *catalog.Schedule, name dberr.Ident, v *statemachine.View, now ids.EpochMicros) (time.Duration, error) {
	control, err := catalog.Get(v.Get).ControlState()
	if err != nil {
		return 0, err
	}
	if control.BackgroundPaused {
		return 0, nil
	}
	c, err := adjudicatorSchedule(d, name)
	if err != nil {
		return 0, err
	}
	st, err := readScheduleState(v, d.ID)
	if err != nil {
		return 0, err
	}
	if c.Firing.Paused {
		return 0, nil
	}
	next, ok := c.Firing.Next(st, control.ScheduleResumeMicros, now)
	if !ok {
		return 0, nil
	}
	age, ok := now.DelaySince(next).Duration()
	if !ok {
		return time.Duration(math.MaxInt64), nil
	}
	return age, nil
}
