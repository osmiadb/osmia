// Package queryprocessor runs the requests of the clients on the leader: the
// batch transactions of ExecuteTx, the interactive transactions of
// Transaction, and the reads of Query.
//
// A request reads a snapshot: the state at one LSN, which the State Machine
// gives. Before each snapshot, the Journal of the shard confirms with a
// quorum that the node is the leader, and gives the LSN of the last
// committed entry. A node that cannot confirm it reads nothing, and the
// request fails with LEADER_UNAVAILABLE: its state can miss a commit of a
// new leader. A query reads its snapshot, and ends. A batch runs its
// statements in a transaction over its snapshot, and sends the commit request
// of the transaction to the Adjudicator. The Adjudicator decides the commits
// one at a time, so the transactions are serializable in the order of the
// LSNs of their entries. A batch that conflicts runs again from a new
// snapshot. A short batch that keeps conflicting then runs alone, from its
// snapshot to the append of its entry, so it commits. A long batch that keeps
// conflicting fails with TX_CONFLICT.
//
// An interactive transaction lives across the messages of its client. The
// server calls Transaction with the begin, and a function that reads the
// messages. Transaction counts the transaction in progress, takes its
// snapshot, and calls the function with an Interactive. The function runs
// each statement as it arrives with Execute, which runs it as a statement of
// a batch, and returns Commit or Rollback. Transaction then commits or rolls
// back. A failed statement aborts the transaction, and a conflict at the
// commit fails it with TX_CONFLICT: the server does not run the statements of
// the client again. While the function waits for the next message, the end of
// the context of the request aborts the transaction at once, and the commit
// of another transaction aborts it when it held its snapshot past the
// snapshot hold limit. Whatever ends the transaction, it ends once, and then
// releases its snapshot and its count in progress.
//
// A commit returns after the State Machine applied its entry. So a
// transaction or a query that starts after the commit returned reads the
// writes.
//
// A batch runs its structured Emits after its statements, in the same
// transaction. The commit gives the events of a transaction their seq and
// their times, so the results that show them are complete only at the commit:
// the request of the commit completes the rows of RETURNING of each EMIT, the
// events of the structured Emits, and the events of an interactive
// transaction, when the Adjudicator decided it, and then writes the record of
// the idempotency key with the completed response. An interactive transaction
// returns the result of a statement before its commit, so its RETURNING
// cannot read those values.
//
// A batch with an idempotency key holds its key on the leader while it is in
// progress, so a second request with the key waits for it. Each run reads the
// record of the key before its statements. A valid record ends the batch with
// the first response, or with IDEMPOTENCY_KEY_REUSED. Otherwise the commit
// writes the record in the entry of the batch: the hash of the request, the
// commit time, the expiry time, and the response. The leader removes the
// expired records periodically with ordinary deletes, and counts the records.
// The internal/idempotency package owns the record codec, in-progress key
// waits, record counter, and removal task.
//
// A snapshot gives its catalog version with its data. The statements read the
// names and the definitions that they use from the decoded catalog of that
// version, which package catalog keeps, so a statement on an object whose
// definition did not change decodes no definition.
//
// The Query Processor caches bound and planned statements in
// internal/plancache, keyed by the catalog version, the TenantScope of the
// request, the kind of the request, and the text of the statement. A plan
// holds no tenant ID and nothing of the principal of the request. A new
// catalog version is a new key, so a request never takes a plan of an older
// catalog. The cache keeps no plan of DDL, authentication, job, or control
// statements, and no plan of a transaction that wrote the catalog. It evicts
// the plans used least recently in the caller's goroutine when a shard passes
// its bound.
//
// A request of a tenant on a Tenant Shard reads SHARED tables from a snapshot
// of the projection of the Global Shard that the node keeps (Ref). The
// internal/sharedrefs package determines whether a statement can read a
// SHARED table and coordinates RefKV ticket barriers and aligned snapshots.
//
// A CROSS TENANT read-only Query runs over internal/multiview, which opens
// linearizable snapshots in parallel across only the shards needed by the
// bound query, fans out range scans in bounded chunks with a key-ordered
// k-way merge, and routes point reads and REF path hops in O(1) to the owning
// shard.
//
// A query only reads. internal/multiview provides SingleView (implementing
// exec.SnapshotContext) and MultiView (implementing
// exec.ShardedSnapshotContext), using Snapshot-prefixed read methods with no
// uncommitted-write overlay, no OCC read-set recording, and no write methods.
//
// The Adjudicator is segregated into narrow caller-side role interfaces
// (ObjectIDAllocator, NumberAllocator, NumberSaver, Committer, SerialRunner,
// CommitWaiter, ClockSource, SharedRefBarrier, and FenceReader) composed by
// Adjudicator for wiring at Start. Processor holds one Adjudicator so commits,
// releases, and serial runs stay bound to the same instance, while internal
// subsystems accept only the narrow role interfaces they call.
//
// The packages under internal/ own the stateful subsystems:
//   - internal/holdcounter: batch_hold and batch_hold_all test-port stalling
//     flag shared across shards or owned privately.
//   - internal/snapshots: View/Storage/Journal contracts, live snapshot
//     registry, Handle lifecycle, and the stale-view defect switch.
//   - internal/slotgate: in-flight slot accounting and drain coordination.
//   - internal/plancache: sharded bounded LRU cache of bound plans.
//   - internal/idempotency: record codec, key wait registry, record counter,
//     response finalization, and background expired-record removal.
//   - internal/sharedrefs: sealed shard topology roles, static SHARED-table
//     reachability analysis, RefKV ticket barriers, and aligned shared
//     snapshot opening.
//   - internal/multiview: single-shard and multi-shard snapshot views,
//     chunked scans, merge heaps, key routing, and columnar wrappers.
//   - internal/interactive: interactive session lifecycle, cancellation hook,
//     fence admission/rechecks, and lazy SHARED-table pinning.
//   - internal/keyroute and internal/stepbind: key placement and step-result
//     parameter binding.
//   - internal/tableproj: shard-local incremental projection of catalog tables
//     and live names.
//
// The sibling packages under this one hold the SQL layers: sql runs the
// statements, txn holds a transaction over its snapshot, catalog encodes and
// decodes the catalog, account counts what a request holds and checks its
// time, and types holds the types of SQL and their values.
package queryprocessor

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/holdcounter"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/tableproj"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Storage is the State Machine as the Query Processor asks it for snapshots.
type Storage = snapshots.Storage

// View is the state at one LSN. The caller closes it.
type View = snapshots.View

// Journal is the Journal as a read asks it for the LSN that the read must see.
type Journal = snapshots.Journal

// Snapshots is the registry of the live snapshots.
type Snapshots = snapshots.Registry

// Ref is the projection of the SHARED tables of the Global Shard on the node.
type Ref = sharedrefs.Ref

// ObjectIDAllocator allocates globally unique object IDs.
type ObjectIDAllocator interface {
	// NewObjectID returns an object ID that the instance never gave.
	NewObjectID() (uint64, error)
}

// NumberAllocator allocates AUTO_INCREMENT and row ID counter numbers.
type NumberAllocator interface {
	// TakeNumber returns the next number of the counter of an
	// AUTO_INCREMENT column that the mark m writes, or 0 when the counter
	// gave limit, to a transaction whose snapshot is at snapshot.
	TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error)
	// TakeNumbersIfMatch atomically checks and commits every slot of takes,
	// mutating no counter if any slot overflows its limit or mismatches Want.
	TakeNumbersIfMatch(ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) (commitrequest.CounterTakeOutcome, error)
}

// NumberSaver persists allocated AUTO_INCREMENT numbers before an interactive
// statement returns its result.
type NumberSaver interface {
	// SaveNumbers returns when a committed entry holds each counter at or
	// above the saved number.
	SaveNumbers(ctx context.Context, saves []commitrequest.Save) error
}

// Committer decides commit requests.
type Committer interface {
	// Commit decides req and answers it. It returns an error when the
	// request did not run.
	Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error)
}

// SerialRunner begins exclusive commit runs.
type SerialRunner interface {
	// Alone begins a run alone: until it ends, the Adjudicator decides no
	// other request.
	Alone(ctx context.Context) (Alone, error)
}

// CommitWaiter coordinates waiting for committed entries and stopping waits on
// shutdown.
type CommitWaiter interface {
	// Release records that the caller no longer waits for ticket's entry.
	Release(ticket logentry.Ticket)
	// StopWaiting ends the waits of commits for the Journal and returns
	// their contexts.
	StopWaiting() []context.Context
	// Stopped returns a channel that closes when StopWaiting is called.
	Stopped() <-chan struct{}
	// StoppedFor returns a channel that closes when the given term stops
	// waiting. If the receiver no longer serves term, StoppedFor returns a
	// closed channel.
	StoppedFor(term logentry.Term) <-chan struct{}
}

// ClockSource supplies the commit date of the leader.
type ClockSource interface {
	// LeaderTime returns the current leader date. It may go back when the
	// machine clock steps back.
	LeaderTime() time.Time
}

// SharedRefBarrier waits for in-flight RefKV commit checks on a Tenant Shard.
type SharedRefBarrier interface {
	// WaitRefTickets waits until each commit of tn whose reads of SHARED
	// tables the node began to check before the call ended or applied.
	WaitRefTickets(ctx context.Context, tn keyspace.Tenant) error
	// WaitAllRefTickets waits as WaitRefTickets does for every tenant.
	WaitAllRefTickets(ctx context.Context) error
}

// FenceReader reads the latest tenant fence from the Adjudicator.
type FenceReader interface {
	// TenantFence returns the fence of t as of the last appended entry and
	// whether t is fenced.
	TenantFence(t keyspace.Tenant) (keyspace.TenantFence, bool, error)
}

// Adjudicator composes the narrow leader roles backed by the Adjudicator.
// Internal subsystems accept only the narrow role interfaces they call.
type Adjudicator interface {
	ObjectIDAllocator
	NumberAllocator
	NumberSaver
	Committer
	SerialRunner
	CommitWaiter
	ClockSource
	SharedRefBarrier
	FenceReader
	// NewV7 returns a UUID of version 7 on the stamp.
	NewV7() uuid.UUID
}

// Alone is a run alone.
type Alone interface {
	NumberAllocator
	// LSN returns the LSN of the last entry before the run. The run reads
	// the state at it.
	LSN() logentry.LSN
	// Commit decides the request of the run, and ends the run.
	Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error)
	// End ends the run. A call after the end does nothing.
	End()
}

// Config is what the Query Processor runs on.
type Config struct {
	// Storage gives the snapshots.
	Storage Storage
	// Journal gives the LSN that a request must read.
	Journal Journal
	// Adjudicator decides the commits. The node starts it on the term, with
	// the highest object ID that HighestObjectID returns.
	Adjudicator Adjudicator
	// Clock is the clock with which the Query Processor measures the time
	// of the batches and the commits.
	Clock clock.Clock
	// Metrics records the metrics of the transactions. It is nil when no
	// metric is recorded.
	Metrics Metrics
	// Server is the state of the server, which system.server shows.
	Server sysview.Server
	// Router routes shard lookups and catalog catch-up across Meta, the Global Shard,
	// and Data Shards. When nil, Processor uses a single-shard adapter.
	Router ShardRouter
	// Catalogs is the shared catalog version cache across shards. When nil,
	// Processor allocates its own cache.
	Catalogs *catalog.Versions
	// ShardID is the canonical shard ID of this Processor when part of a
	// multi-shard node.
	ShardID ids.ShardID
	// SkipBootstrap skips bootstrapping the empty catalog in Start (used by
	// Data Shards that receive their catalog from Meta via CatalogSyncer).
	SkipBootstrap bool
	// Holding, when non-nil, shares the batch_hold active flag across shards
	// so holding one batch does not block other shards.
	Holding *atomic.Bool
	// Ref is the projection of the SHARED tables, from which Meta and Tenant
	// Shards read them. Multi-shard Meta and Tenant Shards require a non-nil
	// Ref.
	Ref Ref
	// Logger carries the node's structured logger, or nil when none is
	// configured. Start does not read this field.
	Logger *logging.Logger
	// PendingAudits receives audit lines for commits whose caller received
	// Unknown before the State Machine applied the entry. Required; Start
	// returns an error when nil.
	PendingAudits *PendingAudits
	// DiskFull reports whether free disk space is currently below
	// disk_write_stop_bytes. Start normalizes nil to a predicate returning
	// false.
	DiskFull func() bool
	// InFlight shares the node-wide running-query registry across shards.
	// When nil, Start allocates a private registry.
	InFlight *InFlightRegistry
	// Stats, when non-nil, receives one StatementSample per executed SQL
	// statement on this shard.
	Stats StatsRecorder
	// Seats shares the node-wide FIFO heavy-statement seat pool across shards.
	// When nil, Start allocates a private pool with max(1, GOMAXPROCS/2) seats.
	Seats *seats.Pool
	// Budget, when non-nil, receives estimated cached plan bytes under its
	// PlanCache account.
	Budget *memlimit.Budget
	// OnClientWrite, when non-nil, runs after commit authorization passes and
	// precondition checks hold, directly before a client-initiated write is
	// sent to the Adjudicator.
	OnClientWrite func() error
	// DeletableUpTo returns the cutoff up to which age-based deletions and
	// idempotency-key expirations may proceed (min(W, D)). Required; Start
	// returns an error when nil.
	DeletableUpTo func() ids.EpochMicros
	// WakeJobLease, when non-nil, wakes the shard's background worker to
	// settle table_job_lease (0x29) state after dirty transitions.
	WakeJobLease func()
}

// Processor wires requests on the leader to the domain subsystems owning
// snapshots, slots, plan caching, idempotency, shared refs, multi-shard views,
// hold coordination, and interactive sessions. Its methods are safe for
// concurrent use.
type Processor struct {
	*reader
	adj           Adjudicator
	wall          clock.Clock
	deletableUpTo func() ids.EpochMicros
	metrics       Metrics
	router        ShardRouter
	sharedRefs    *sharedrefs.Coordinator
	batchHold     *holdcounter.Counter
	inProgress    idempotency.Keys
	records       *idempotency.Counter
	slots         *slotgate.Gate
	inFlight      *InFlightRegistry
	seats         *seats.Pool
	auth          authorizer
	logger        *logging.Logger
	pendingAudits *PendingAudits
	leases        *joblease.Tracker
	diskFull      func() bool
	stats         StatsRecorder
	onClientWrite func() error
}

func shardRoleOf(multiShard bool, shardID ids.ShardID, barrier sharedrefs.Barrier, ref sharedrefs.Ref) (sharedrefs.ShardRole, error) {
	switch {
	case !multiShard:
		return sharedrefs.SingleShard(), nil
	case shardID == "":
		return nil, errors.New("multi-shard processor requires non-empty shard ID")
	case shardID == shardmap.MetaID:
		return sharedrefs.MetaShard(ref)
	case shardID == shardmap.GlobalID:
		return sharedrefs.GlobalShard(), nil
	default:
		return sharedrefs.TenantShard(sharedrefs.TenantAccess{
			ShardID: shardID,
			Barrier: barrier,
			Ref:     ref,
		})
	}
}

// Start starts the Query Processor of a leader. The State Machine must have
// applied every entry that the Journal committed. When the state has no
// catalog, Start commits the entry that starts it.
func Start(ctx context.Context, c Config) (*Processor, error) {
	committed, err := snapshots.ReadLSN(ctx, c.Journal)
	if err != nil {
		return nil, fmt.Errorf("start the leader: %w", err)
	}
	applied, err := c.Storage.Applied()
	if err != nil {
		return nil, fmt.Errorf("start the leader: %w", err)
	}
	if applied < committed {
		return nil, fmt.Errorf("start the leader: the state machine applied the entries up to LSN %d, and the log layer committed the entries up to LSN %d", applied, committed)
	}
	_, catVer, found, err := idCounter(c.Storage)
	if err != nil {
		return nil, fmt.Errorf("start the leader: %w", err)
	}
	catalogs := c.Catalogs
	if catalogs == nil {
		catalogs = catalog.NewVersions()
	}
	metrics := c.Metrics
	if metrics == nil {
		metrics = noMetrics{}
	}
	adj := c.Adjudicator
	multiShard := c.Router != nil
	role, err := shardRoleOf(multiShard, c.ShardID, adj, c.Ref)
	if err != nil {
		return nil, fmt.Errorf("start the leader: %w", err)
	}
	if c.PendingAudits == nil {
		return nil, errors.New("start the leader: PendingAudits is required")
	}
	baseDiskFull := diskfull.Normalize(c.DiskFull)
	inFlight := c.InFlight
	if inFlight == nil {
		inFlight = NewInFlightRegistry()
	}
	seatPool := c.Seats
	if seatPool == nil {
		seatPool = seats.NewPool(c.Clock, max(1, runtime.GOMAXPROCS(0)/2))
	}
	srv := c.Server
	if srv.Queries == nil {
		srv.Queries = sysviewQueries(inFlight)
	}
	if c.DeletableUpTo == nil {
		return nil, errors.New("start the leader: DeletableUpTo is required")
	}
	p := &Processor{
		adj:           adj,
		wall:          c.Clock,
		deletableUpTo: c.DeletableUpTo,
		metrics:       metrics,
		router:        c.Router,
		batchHold:     holdcounter.New(c.Holding),
		records:       idempotency.NewCounter(metrics.IdempotencyRecords),
		slots:         slotgate.New(func(k slotgate.Kind, n int) { metrics.InProgress(k.String(), n) }),
		inFlight:      inFlight,
		seats:         seatPool,
		logger:        c.Logger,
		pendingAudits: c.PendingAudits,
		diskFull: func() bool {
			if defectOn(defectDiskFullAllowsWrites) {
				return false
			}
			return baseDiskFull()
		},
		stats:         c.Stats,
		onClientWrite: c.OnClientWrite,
	}
	p.reader = newReader(c.Journal, c.Storage, adj.LeaderTime, c.Clock.MonoNow, services{
		v7:     adj.NewV7,
		server: srv,
		sysLookup: func(ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.LookupFunc {
			return multiview.SystemLookupFunc(mvRouterAdapter{r: p.router, admission: slotgate.Counted}, ctx, tn, localLook, yield)
		},
		sysShard: func(ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.ShardLookupFunc {
			return multiview.SystemShardLookupFunc(mvRouterAdapter{r: p.router, admission: slotgate.Counted}, ctx, tn, localLook, yield)
		},
		sysJobs: func(ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.JobsLookupFunc {
			return multiview.SystemJobsLookupFunc(mvRouterAdapter{r: p.router, admission: slotgate.Counted}, ctx, tn, localLook, yield)
		},
	}, c.Budget)
	p.catalogs = catalogs
	if p.router == nil {
		dbID, err := ids.NewDatabaseID(rand.Reader)
		if err != nil {
			return nil, fmt.Errorf("start the leader: %w", err)
		}
		histID, err := ids.NewHistoryID(rand.Reader)
		if err != nil {
			return nil, fmt.Errorf("start the leader: %w", err)
		}
		dh, err := ids.NewDatabaseHistory(dbID, 1, histID)
		if err != nil {
			return nil, fmt.Errorf("start the leader: %w", err)
		}
		sk, err := randomStampSigningKey()
		if err != nil {
			return nil, fmt.Errorf("start the leader: %w", err)
		}
		p.router = singleShardRouter{shard: singleShard{reader: p.reader}, dbHistory: opt.Some(dh), stampKey: opt.Some(sk)}
	}
	p.auth = authorizer{
		clock:    c.Clock,
		router:   p.router,
		catalogs: p.catalogs,
	}
	p.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
		Role:              role,
		Snapshots:         p.snapshots,
		Catalogs:          p.catalogs,
		Now:               p.now,
		MonoNow:           p.monoNow,
		ReadLSN:           p.readLSN,
		ConfirmedSnapshot: p.confirmedSnapshot,
		SnapshotAt:        p.snapshot,
		CatchUpCatalog:    p.router.CatchUpCatalog,
		MinCatalogVersion: minCatalogVersion,
	})
	if c.Router != nil && c.ShardID != "" && c.ShardID != shardmap.MetaID {
		p.leases = joblease.NewTracker(c.ShardID, c.ShardID == shardmap.GlobalID, metaLeaseClient{router: p.router}, openLeaseView(p), c.WakeJobLease)
	}
	if !found && !c.SkipBootstrap {
		if err := p.bootstrap(ctx, committed, catVer); err != nil {
			return nil, fmt.Errorf("start the leader: %w", err)
		}
	}
	return p, nil
}

// HighestObjectID returns the highest object ID that the instance gave, from
// the last state of s. When the state has no catalog, it returns the ID that
// the entry that starts the catalog gives.
func HighestObjectID(s Storage) (ids.ObjectID, error) {
	highest, _, found, err := idCounter(s)
	if err != nil {
		return 0, err
	}
	if !found {
		highest = catalog.PublicID
	}
	return highest, nil
}

func idCounter(s Storage) (catalog.ObjectID, ids.CatalogVersion, bool, error) {
	view, err := s.View()
	if err != nil {
		return 0, 0, false, err
	}
	catVer := ids.CatalogVersion(view.CatalogVersion())
	value, found, err := view.Get(catalog.IDCounterKey())
	err = errors.Join(err, view.Close())
	if err != nil || !found {
		return 0, catVer, false, err
	}
	highest, err := catalog.DecodeIDCounter(value)
	return highest, catVer, err == nil, err
}

func (p *Processor) bootstrap(ctx context.Context, lsn logentry.LSN, catVer ids.CatalogVersion) error {
	mutations, err := catalog.Bootstrap()
	if err != nil {
		return err
	}
	writes := make([]commitrequest.Range, 0, len(mutations))
	for _, m := range mutations {
		if put, ok := m.(logentry.TablePut); ok {
			writes = append(writes, commitrequest.Point(put.Key))
		}
	}
	ans, err := p.adj.Commit(ctx, commitrequest.Request{Snapshot: lsn, Writes: writes, Mutations: mutations, BaseCatalogVersion: catVer, CatalogChange: opt.Some(commitrequest.CatalogChange{}), DiskFullPolicy: commitrequest.DiskFullAllowInternal})
	switch {
	case err != nil:
		return err
	case ans.Kind == commitrequest.Unknown:
		return ans.Err
	case ans.Kind != commitrequest.Committed:
		return fmt.Errorf("the entry that starts the catalog got the answer %d, and a request that reads nothing on the empty state commits", ans.Kind)
	}
	return p.applied(ctx, ans.Ticket)
}

// Snapshots returns the registry of the live snapshots.
func (p *Processor) Snapshots() *Snapshots { return p.snapshots }

// CatalogVersions returns the number of the catalog versions whose decoded
// catalog the Query Processor keeps.
func (p *Processor) CatalogVersions() int { return p.catalogs.Len() }

// CatalogBytes returns the size of the catalog of the last state that the
// State Machine applied.
func (p *Processor) CatalogBytes() (int64, error) {
	view, err := p.storage.View()
	if err != nil {
		return 0, snapshots.StateStopped()
	}
	v := p.catalogs.Take(view.CatalogVersion())
	n, err := v.Bytes(view.Scan)
	p.catalogs.Release(v)
	return n, errors.Join(err, view.Close())
}

// RecountIdempotencyRecords tells p that its state changed in a way that its
// commits do not track, invalidating any in-progress removal scan count.
func (p *Processor) RecountIdempotencyRecords() { p.records.Invalidate() }

// Removal returns the background expired-record removal task across all shards
// of p. wake wakes the executor that drives Step.
func (p *Processor) Removal(wake func()) *idempotency.Removal {
	return idempotency.NewRemoval(idempotency.RemovalDeps{
		Shards: func() []idempotency.RemovalShard {
			procs := p.allShardProcessors()
			out := make([]idempotency.RemovalShard, len(procs))
			for i, sp := range procs {
				out[i] = idempotency.RemovalShard{
					DeletableUpTo: sp.deletableUpTo,
					Committer:     sp.adj,
					Keys:          &sp.inProgress,
					Records:       sp.records,
					ReadLSN:       sp.readLSN,
					ViewAt:        sp.view,
					Applied:       sp.applied,
				}
			}
			return out
		},
		Wake: wake,
	})
}

func (p *Processor) newTxWithShared(s, shared *snapshots.Handle, req *account.Request) *txn.Tx {
	if shared == nil {
		return txn.New(s, p.txLeader(nil), req)
	}
	return txn.NewWithShared(s, shared, p.txLeader(nil), req)
}

func (p *Processor) txLeader(alone Alone) leader {
	return leader{
		ids:         p.adj,
		num:         p.adj,
		alone:       alone,
		waitApplied: p.waitApplied,
		storage:     p.storage,
	}
}

type requestTagKey struct{}

// WithRequestTag returns ctx carrying the validated optional request tag so
// request accounts record it without widening Processor or Node entry points.
func WithRequestTag(ctx context.Context, tag opt.Val[ids.Tag]) context.Context {
	if !tag.IsSome() {
		return ctx
	}
	return context.WithValue(ctx, requestTagKey{}, tag)
}

func requestTag(ctx context.Context) opt.Val[ids.Tag] {
	tag, _ := ctx.Value(requestTagKey{}).(opt.Val[ids.Tag])
	return tag
}

func requestTraceID(ctx context.Context) ids.TraceID {
	id, _ := logging.TraceID(ctx)
	return ids.TraceID(id)
}

func newRequest(ctx context.Context, tn tenant.Key) *account.Request {
	req := account.NewRequest(ctx, tn, account.User)
	req.Tag = requestTag(ctx)
	req.TraceID = requestTraceID(ctx)
	observeRequest(ctx, req)
	return req
}

// reader takes snapshots of storage at LSNs committed by journal without
// touching the Adjudicator.
type reader struct {
	journal   Journal
	storage   Storage
	now       func() time.Time
	monoNow   func() clock.Mono
	lead      exec.Leader
	snapshots *snapshots.Registry
	catalogs  *catalog.Versions
	stale     snapshots.StaleDefect
	plans     *plancache.Cache
	tableProj *tableproj.Projection
	held      int
}

func (r *reader) statement(tx *account.Transaction) (*account.Statement, error) {
	tx.ResetTurn()
	st := tx.Statement()
	if r.held > 0 {
		if err := st.Hold(r.held); err != nil {
			return nil, err
		}
	}
	return st, nil
}

func newReader(journal Journal, storage Storage, now func() time.Time, monoNow func() clock.Mono, lead exec.Leader, budget *memlimit.Budget) *reader {
	return &reader{
		journal:   journal,
		storage:   storage,
		now:       now,
		monoNow:   monoNow,
		lead:      lead,
		snapshots: snapshots.NewRegistry(monoNow),
		catalogs:  catalog.NewVersions(),
		plans:     plancache.New(budget),
		tableProj: tableproj.New(),
	}
}

type services struct {
	v7        func() uuid.UUID
	server    sysview.Server
	sysLookup func(ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.LookupFunc
	sysShard  func(ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.ShardLookupFunc
	sysJobs   func(ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.JobsLookupFunc
}

func (s services) NewV7() uuid.UUID       { return s.v7() }
func (services) NewV4() uuid.UUID         { return uuid.NewV4() }
func (s services) Server() sysview.Server { return s.server }

func (s services) SystemLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.LookupFunc {
	if s.sysLookup == nil {
		return nil
	}
	return s.sysLookup(ctx, tn, localLook, yield)
}

func (s services) SystemShardLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.ShardLookupFunc {
	if s.sysShard == nil {
		return nil
	}
	return s.sysShard(ctx, tn, localLook, yield)
}

func (s services) SystemJobsLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.JobsLookupFunc {
	if s.sysJobs == nil {
		return nil
	}
	return s.sysJobs(ctx, tn, localLook, yield)
}

func (r *reader) snapshot(ctx context.Context, lsn logentry.LSN, alone bool) (*snapshots.Handle, error) {
	view, err := r.view(ctx, lsn)
	if err != nil {
		return nil, err
	}
	if !alone {
		view = r.stale.Apply(r.storage, view)
	}
	return snapshots.OpenHandle(view, r.snapshots, r.now(), r.monoNow(), r.catalogs), nil
}

func (r *reader) readLSN(ctx context.Context) (logentry.LSN, error) {
	return snapshots.ReadLSN(ctx, r.journal)
}

func (r *reader) confirmedSnapshot(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) {
	lsn, err := r.readLSN(ctx)
	if err != nil {
		return nil, err
	}
	return r.snapshot(ctx, max(lsn, minLSN), false)
}

func (r *reader) view(ctx context.Context, lsn logentry.LSN) (View, error) {
	if err := r.waitApplied(ctx, lsn); err != nil {
		return nil, err
	}
	view, err := r.storage.View()
	if err != nil {
		return nil, snapshots.StateStopped()
	}
	return view, nil
}

func (r *reader) waitApplied(ctx context.Context, lsn logentry.LSN) error {
	select {
	case <-r.storage.Wait(lsn):
	case <-ctx.Done():
		return ctx.Err()
	}
	if _, err := r.storage.Applied(); err != nil {
		return snapshots.StateStopped()
	}
	return nil
}

func checkPageStatement(parsed *syntax.Parsed, pageSize uint32, pageToken string) error {
	if pageSize == 0 {
		if pageToken != "" {
			return dberr.New(reasons.InvalidRequest, "page_token is set while page_size is 0; set page_size to a positive integer to paginate")
		}
		return nil
	}
	inner := parsed.Statement
	if ex, ok := inner.(*syntax.Explain); ok {
		inner = ex.Statement
	}
	if _, ok := inner.(*syntax.Query); !ok {
		return dberr.New(reasons.InvalidRequest, "pagination is only supported for SELECT and EXPLAIN SELECT statements")
	}
	return nil
}

func buildPageRequest(r ShardRouter, parsed *syntax.Parsed, params ParamMap, tn tenant.Key, pageSize uint32, pageToken string) (exec.PageRequest, error) {
	if err := checkPageStatement(parsed, pageSize, pageToken); err != nil {
		return exec.PageRequest{}, err
	}
	if pageSize == 0 {
		return exec.PageRequest{}, nil
	}
	dh, err := requireDatabaseID(r)
	if err != nil {
		return exec.PageRequest{}, err
	}
	return exec.PageRequest{
		Size:        pageSize,
		Token:       pageToken,
		Fingerprint: exec.QueryFingerprint(dh, parsed, params, tn),
	}, nil
}

// ResolveTenant resolves typ and id in Meta's catalog after Meta applied its
// committed entries.
func (p *Processor) ResolveTenant(ctx context.Context, typ, id string, of dberr.Msg) (tenant.Key, error) {
	if typ == "" && id == "" {
		return tenant.Key{}, nil
	}
	if _, err := p.router.MetaCatalogVersion(ctx); err != nil {
		return tenant.Key{}, err
	}
	v, err := p.router.Meta().Storage().View()
	if err != nil {
		return tenant.Key{}, snapshots.StateStopped()
	}
	cv := p.catalogs.Take(v.CatalogVersion())
	k, err := tenant.Resolve(catalogTypes{c: cv.Reader(v.Get), v: cv, scan: v.Scan}, typ, id, of)
	p.catalogs.Release(cv)
	if cerr := v.Close(); cerr != nil {
		return tenant.Key{}, errors.Join(err, cerr)
	}
	return k, err
}

type catalogTypes struct {
	c    catalog.Reader
	v    *catalog.Version
	scan catalog.Scan
}

func (t catalogTypes) OnlyTenantType() (tenant.Type, int, error) {
	ids, err := t.v.TenantTypeIDs(t.scan)
	if err != nil || len(ids) != 1 {
		return tenant.Type{}, len(ids), err
	}
	d, found, err := t.c.Descriptor(ids[0])
	if err != nil {
		return tenant.Type{}, 0, err
	}
	nt, ok := d.(*catalog.NominalType)
	if !found || !ok {
		return tenant.Type{}, 0, fmt.Errorf("the tenant type %d has no definition of a nominal type", ids[0])
	}
	return tenant.Type{ID: nt.ID, Tenant: nt.IsTenant, Base: nt.Base.Kind()}, 1, nil
}

func (t catalogTypes) Type(schema, name types.ValidName) (tenant.Type, error) {
	ns, found, err := t.c.Name(catalog.NoNamespace, schema.String())
	if err != nil {
		return tenant.Type{}, err
	}
	if !found || ns.Kind != catalog.KindNamespace {
		return tenant.Type{}, catalog.NotFound(catalog.ObjectSchema, dberr.IdentOf(schema))
	}
	target, found, err := t.c.Name(ns.ID, name.String())
	if err != nil {
		return tenant.Type{}, err
	}
	if !found || target.Kind != catalog.KindType {
		return tenant.Type{}, catalog.NotFound(catalog.ObjectNominalType, dberr.Qualified(dberr.IdentOf(schema), dberr.IdentOf(name)))
	}
	d, found, err := t.c.Descriptor(target.ID)
	if err != nil {
		return tenant.Type{}, err
	}
	nt, ok := d.(*catalog.NominalType)
	if !found || !ok {
		return tenant.Type{}, fmt.Errorf("the name of the type %d names no definition of a nominal type", target.ID)
	}
	return tenant.Type{ID: nt.ID, Tenant: nt.IsTenant, Base: nt.Base.Kind()}, nil
}
