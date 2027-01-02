package multiview

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Shard is the narrow per-shard interface consumed by MultiView.
type Shard interface {
	ID() ids.ShardID
	Storage() snapshots.Storage
	Journal() snapshots.Journal
	LeaderTime() time.Time
	MonoNow() clock.Mono
	BeginInFlight() (release func(), err error)
	Snapshots() (*snapshots.Registry, bool)
	WaitAllRefTickets(ctx context.Context) error
}

// Router routes shard lookups and catalog catch-up across Meta, Global, and
// tenant Data Shards.
type Router interface {
	Meta() Shard
	Global() Shard
	DataShards() []Shard
	ShardForTenant(typeID ids.TenantTypeID, tenantID string) (Shard, error)
	MetaCatalogVersion(ctx context.Context) (logentry.LSN, error)
	CatchUpCatalog(ctx context.Context, minVersion logentry.LSN, shardIDs ...ids.ShardID) error
}

// QueryScope selects which shard groups a scatter query reads. Only
// TenantScope, GlobalScope, and CrossScope construct valid values.
//
//sumtype:decl
type QueryScope interface {
	sealedQueryScope()
	isCross() bool
}

type tenantScope struct{}
type globalScope struct{}
type crossScope struct{ ref sharedrefs.RefAccess }

func (tenantScope) sealedQueryScope() {}
func (tenantScope) isCross() bool     { return false }
func (globalScope) sealedQueryScope() {}
func (globalScope) isCross() bool     { return false }
func (crossScope) sealedQueryScope()  {}
func (crossScope) isCross() bool      { return true }

// TenantScope selects a single tenant's Data Shard (and Global when SHARED
// tables are read).
func TenantScope() QueryScope { return tenantScope{} }

// GlobalScope selects the Global Shard (and all Data Shards when needed).
func GlobalScope() QueryScope { return globalScope{} }

// CrossScope selects every Data Shard for a CROSS TENANT query, reading SHARED
// tables from ref.
func CrossScope(ref sharedrefs.RefAccess) QueryScope { return crossScope{ref: ref} }

// shardSnap holds the open linearizable snapshot of a single shard inside
// MultiView. Each shardSnap has its own lock so scans across different shards
// run concurrently without blocking one another.
type shardSnap struct {
	shard           Shard
	id              ids.ShardID
	monoNow         func() clock.Mono
	view            snapshots.View
	lsn             logentry.LSN
	catVer          logentry.LSN
	leaderTime      opt.Val[ids.Stamp]
	taken           time.Time
	takenMono       clock.Mono
	releaseInFlight func()

	mu       sync.RWMutex
	closed   bool
	err      error
	closeErr error
	cursors  []*shardCursorEntry

	cv atomic.Pointer[viewColumnar]
}

type shardCursorEntry struct {
	c      cursor.RangeCursor
	closed bool
}

// ID returns the shard identifier for s.
func (s *shardSnap) ID() ids.ShardID { return s.id }

// CloseView closes s's view, any open cursors, and its in-flight slot.
func (s *shardSnap) CloseView(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLocked(err)
}

func (s *shardSnap) read(fn func(v snapshots.View) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return s.err
	}
	return fn(s.view)
}

func (s *shardSnap) decode(fn func(v snapshots.View) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return s.err
	}
	return fn(s.view)
}

func (s *shardSnap) columnar() (*viewColumnar, bool, error) {
	if cv := s.cv.Load(); cv != nil {
		return cv, true, nil
	}
	var (
		state colpart.State
		ok    bool
	)
	if err := s.read(func(v snapshots.View) error {
		state, ok = v.Columnar()
		return nil
	}); err != nil || !ok {
		return nil, false, err
	}
	s.cv.CompareAndSwap(nil, &viewColumnar{state: state, read: s.read, decode: s.decode})
	return s.cv.Load(), true, nil
}

func (s *shardSnap) closeLocked(err error) {
	if s.closed {
		return
	}
	var errs []error
	for _, entry := range s.cursors {
		if !entry.closed && entry.c != nil {
			errs = append(errs, entry.c.Close())
			entry.closed = true
		}
	}
	s.cursors = nil
	if s.view != nil {
		errs = append(errs, s.view.Close())
		s.view = nil
	}
	if s.releaseInFlight != nil {
		s.releaseInFlight()
		s.releaseInFlight = nil
	}
	s.closeErr = errors.Join(errs...)
	s.closed = true
	s.err = err
}

// openShardSnapshot acquires an in-flight slot on sh, confirms leadership,
// waits for max(ReadLSN, minLSN) to apply, and opens a snapshot view.
func openShardSnapshot(ctx context.Context, sh Shard, minLSN logentry.LSN) (*shardSnap, error) {
	release, err := sh.BeginInFlight()
	if err != nil {
		return nil, err
	}
	lsn, err := readLSN(ctx, sh.Journal())
	if err != nil {
		release()
		return nil, err
	}
	target := max(lsn, minLSN)
	select {
	case <-sh.Storage().Wait(target):
	case <-ctx.Done():
		release()
		return nil, context.Cause(ctx)
	}
	if ctx.Err() != nil {
		release()
		return nil, context.Cause(ctx)
	}
	if _, err := sh.Storage().Applied(); err != nil {
		release()
		return nil, snapshots.StateStopped()
	}
	view, err := sh.Storage().View()
	if err != nil {
		release()
		return nil, snapshots.StateStopped()
	}
	return &shardSnap{
		shard:           sh,
		id:              sh.ID(),
		monoNow:         sh.MonoNow,
		view:            view,
		lsn:             view.LSN(),
		catVer:          view.CatalogVersion(),
		leaderTime:      view.LeaderTime(),
		taken:           sh.LeaderTime(),
		takenMono:       sh.MonoNow(),
		releaseInFlight: release,
	}, nil
}

// MultiView is the exec.ShardedSnapshotContext and sysview lookup
// implementation of a query spanning multiple shards.
type MultiView struct {
	router Router
	ctx    context.Context
	cancel context.CancelCauseFunc

	meta       *shardSnap
	global     *shardSnap
	shared     *shardSnap
	dataShards []*shardSnap
	only       *shardSnap
	cross      bool
	byID       map[ids.ShardID]*shardSnap
	all        []*shardSnap
	leaderTime opt.Val[ids.Stamp]
	taken      time.Time

	snapshots *snapshots.Registry
	snapEntry *snapshots.Snapshot
	catalog   *catalog.Version
	catalogs  *catalog.Versions
	tableType map[catalog.ObjectID]ids.TenantTypeID

	acct         *account.Transaction
	shardEntries []shardEntry

	expMu      sync.Mutex
	expiredErr error
}

var _ exec.ShardedSnapshotContext = (*MultiView)(nil)

// Close releases all snapshot registry entries, the catalog version, any held
// heavy-statement seat, and all underlying shard views.
func (mv *MultiView) Close() error {
	if mv.acct != nil {
		mv.acct.ReleaseTurn()
	}
	mv.cancel(errQueryEnded)
	if mv.snapEntry != nil {
		mv.snapshots.Release(mv.snapEntry)
	}
	for _, se := range mv.shardEntries {
		se.snapshots.Release(se.entry)
	}
	if mv.catalog != nil {
		mv.catalogs.Release(mv.catalog)
		mv.catalog = nil
	}
	var errs []error
	for _, sn := range mv.all {
		sn.CloseView(errQueryEnded)
		if sn.closeErr != nil {
			errs = append(errs, sn.closeErr)
		}
	}
	return errors.Join(errs...)
}

// ShardViews returns one restricted MultiView per Data Shard for a CROSS TENANT
// query reading at least two Data Shards, and nil otherwise.
func (mv *MultiView) ShardViews() []exec.ShardView {
	if !mv.cross || mv.only != nil || len(mv.dataShards) < 2 {
		return nil
	}
	views := make([]exec.ShardView, len(mv.dataShards))
	for i, sn := range mv.dataShards {
		acct := mv.acct.Part(mv.checkExpired)
		views[i] = exec.ShardView{Account: acct, Txn: &MultiView{
			router: mv.router, ctx: mv.ctx, cancel: mv.cancel,
			meta: mv.meta, global: mv.global, shared: mv.shared,
			dataShards: []*shardSnap{sn}, only: sn, cross: mv.cross,
			byID: mv.byID, all: mv.all, leaderTime: mv.leaderTime, taken: mv.taken,
			snapshots: mv.snapshots, catalog: mv.catalog, catalogs: mv.catalogs,
			tableType: maps.Clone(mv.tableType),
			acct:      acct,
		}}
	}
	return views
}

// PreparedScatter holds the bound plan and execution callback supplied by the
// query coordinator to Scatter.
//
//exhaustruct:enforce
type PreparedScatter struct {
	Plan       plan.Plan
	NeedGlobal bool
	OnGlobal   func(lsn, catVer logentry.LSN) error
	Stream     func(mv *MultiView, st *account.Statement, lead exec.Leader) (exec.PageTokens, error)
}

// ScatterDeps supplies the narrow dependencies needed by Scatter.
//
//exhaustruct:enforce
type ScatterDeps struct {
	Cap                  auth.QueryCap
	Router               Router
	Snapshots            *snapshots.Registry
	Catalogs             *catalog.Versions
	MonoNow              func() clock.Mono
	Lead                 exec.Leader
	Prepare              func(tx *MetaBindView) (PreparedScatter, error)
	NewStatement         func(tx *account.Transaction) (*account.Statement, error)
	EnableSeats          func(tx *account.Transaction)
	MinCatalogVersion    func(ctx context.Context) (logentry.LSN, bool)
	ReportCatalogVersion func(ctx context.Context, ver logentry.LSN)
}

// FutureCatalogVersionError reports a requested min catalog version beyond
// Meta's committed catalog version.
func FutureCatalogVersionError(requested, committed logentry.LSN) error {
	return dberr.New(reasons.InvalidValue, fmt.Sprintf("the requested x-osmia-min-catalog-version %d exceeds the committed catalog version %d", requested, committed))
}

// Scatter runs a read-only query across the shards required by its bound plan.
func Scatter(ctx context.Context, deps ScatterDeps, req *account.Request, scope QueryScope) (exec.PageTokens, error) {
	if err := deps.Cap.CheckTenant(req.Tenant()); err != nil {
		return exec.PageTokens{}, err
	}
	if minVer, set := deps.MinCatalogVersion(ctx); set {
		committed, err := deps.Router.MetaCatalogVersion(ctx)
		if err != nil {
			return exec.PageTokens{}, err
		}
		if minVer > committed {
			return exec.PageTokens{}, FutureCatalogVersionError(minVer, committed)
		}
	}

	var minMetaLSN logentry.LSN
	for {
		if err := ctx.Err(); err != nil {
			return exec.PageTokens{}, err
		}

		metaSnap, err := openShardSnapshot(ctx, deps.Router.Meta(), minMetaLSN)
		if err != nil {
			return exec.PageTokens{}, err
		}
		metaCatVer := metaSnap.catVer
		deps.ReportCatalogVersion(ctx, metaCatVer)
		catVer := deps.Catalogs.Take(metaCatVer)
		releaseMeta := func() {
			deps.Catalogs.Release(catVer)
			metaSnap.CloseView(errQueryEnded)
		}

		qctx, qcancel := context.WithCancelCause(ctx)
		mv := &MultiView{
			router:    deps.Router,
			ctx:       qctx,
			cancel:    qcancel,
			meta:      metaSnap,
			byID:      map[ids.ShardID]*shardSnap{metaSnap.id: metaSnap},
			all:       []*shardSnap{metaSnap},
			taken:     metaSnap.taken,
			snapshots: deps.Snapshots,
			catalog:   catVer,
			catalogs:  deps.Catalogs,
			tableType: map[catalog.ObjectID]ids.TenantTypeID{},
			cross:     scope.isCross(),
		}
		mv.acct = req.Transaction(mv.checkExpired)

		bindTx := &MetaBindView{mv: mv, globalIsMeta: deps.Router.Global().ID() == metaSnap.id}
		ps, err := deps.Prepare(bindTx)
		if err != nil {
			qcancel(errQueryEnded)
			releaseMeta()
			return exec.PageTokens{}, err
		}
		if bindTx.reopen {
			if bindTx.globalIsMeta {
				minMetaLSN = max(minMetaLSN, bindTx.minGlobalLSN)
			}
			qcancel(errQueryEnded)
			releaseMeta()
			continue
		}
		minGlobalLSN, minWMCatVer := bindTx.minGlobalLSN, bindTx.minWMCatVer
		pl := ps.Plan
		needs := planNeeds(pl)

		var targetShards []Shard
		var tenantShard Shard
		var crossRef sharedrefs.RefAccess
		var shared bool
		tn := req.Tenant()
		switch sc := scope.(type) {
		case tenantScope:
			id, _ := tn.Get()
			if needs.dataShards {
				sh, serr := deps.Router.ShardForTenant(tn.TypeID(), id)
				if serr != nil {
					qcancel(errQueryEnded)
					releaseMeta()
					return exec.PageTokens{}, serr
				}
				tenantShard = sh
				targetShards = append(targetShards, sh)
			}
			if needs.global && deps.Router.Global().ID() != metaSnap.id {
				targetShards = append(targetShards, deps.Router.Global())
			}
		case globalScope:
			if (!needs.catalogOnly || ps.NeedGlobal) && deps.Router.Global().ID() != metaSnap.id {
				targetShards = append(targetShards, deps.Router.Global())
			}
			if needs.allShards {
				for _, sh := range deps.Router.DataShards() {
					if sh.ID() != metaSnap.id {
						targetShards = append(targetShards, sh)
					}
				}
			}
		case crossScope:
			if needs.dataShards {
				for _, sh := range deps.Router.DataShards() {
					if sh.ID() != metaSnap.id {
						targetShards = append(targetShards, sh)
					}
				}
			}
			if needs.globalShard && deps.Router.Global().ID() != metaSnap.id && !slices.ContainsFunc(targetShards, func(sh Shard) bool { return sh.ID() == deps.Router.Global().ID() }) {
				targetShards = append(targetShards, deps.Router.Global())
			}
			crossRef = sc.ref
			shared = needs.global
		}

		minVer, set := deps.MinCatalogVersion(ctx)
		minVer = max(minVer, minWMCatVer)
		if set || minWMCatVer > 0 || len(targetShards) > 0 || shared {
			shardIDs := make([]ids.ShardID, 0, len(targetShards)+1)
			for _, sh := range targetShards {
				shardIDs = append(shardIDs, sh.ID())
			}
			if shared {
				shardIDs = append(shardIDs, shardmap.GlobalID)
			}
			if len(shardIDs) == 0 {
				shardIDs = []ids.ShardID{shardmap.MetaID}
			}
			if err := deps.Router.CatchUpCatalog(ctx, minVer, shardIDs...); err != nil {
				qcancel(errQueryEnded)
				releaseMeta()
				return exec.PageTokens{}, err
			}
		}

		var opened []*shardSnap
		var ref *shardSnap
		if shared {
			ref, opened, err = openCrossShards(ctx, crossRef, deps.MonoNow, targetShards, sharedTables(pl), metaCatVer)
		} else if scope.isCross() && len(targetShards) > 0 {
			opened, err = openTenantShards(ctx, targetShards)
		} else if len(targetShards) > 0 {
			opened, err = openShardsParallel(ctx, targetShards, deps.Router.Global().ID(), minGlobalLSN)
		}
		if err != nil {
			qcancel(errQueryEnded)
			releaseMeta()
			if errors.Is(err, errCatalogAdvanced) {
				continue
			}
			return exec.PageTokens{}, err
		}
		advanced := false
		for _, snap := range opened {
			if snap.catVer > metaCatVer {
				advanced = true
				break
			}
		}
		if advanced {
			for _, snap := range append(opened, ref) {
				if snap != nil {
					snap.CloseView(errQueryEnded)
				}
			}
			qcancel(errQueryEnded)
			releaseMeta()
			continue
		}
		for _, snap := range opened {
			mv.byID[snap.id] = snap
			mv.all = append(mv.all, snap)
		}
		if ref != nil {
			mv.all = append(mv.all, ref)
			mv.shared = ref
		}
		for _, snap := range mv.all {
			if snap.taken.After(mv.taken) {
				mv.taken = snap.taken
			}
			if lt, ok := snap.leaderTime.Get(); ok {
				if cur, has := mv.leaderTime.Get(); !has || lt > cur {
					mv.leaderTime = opt.Some(lt)
				}
			}
		}
		if global, ok := mv.byID[deps.Router.Global().ID()]; ok {
			mv.global = global
			if mv.shared == nil {
				mv.shared = global
			}
		}
		switch {
		case tenantShard != nil:
			mv.dataShards = []*shardSnap{mv.byID[tenantShard.ID()]}
		case scope.isCross(), needs.allShards:
			for _, sh := range deps.Router.DataShards() {
				if snap, ok := mv.byID[sh.ID()]; ok {
					mv.dataShards = append(mv.dataShards, snap)
				}
			}
		}
		for _, s := range plan.Scans(pl) {
			mv.tableType[s.Table.Def.ID] = s.Table.Def.TenantTypeID()
		}
		for _, path := range plan.Paths(pl) {
			mv.tableType[path.Target.Def.ID] = path.Target.Def.TenantTypeID()
		}

		mv.snapEntry = deps.Snapshots.Track(metaSnap.lsn, metaSnap.taken, metaSnap.takenMono, snapshots.HolderQuery, mv.expire)
		mv.watchShards()

		if deps.EnableSeats != nil {
			deps.EnableSeats(mv.acct)
		}
		st, err := deps.NewStatement(mv.acct)
		var tokens exec.PageTokens
		if err == nil {
			tokens, err = ps.Stream(mv, st, viewLeader{Leader: deps.Lead, mv: mv})
		}
		if err == nil && ps.OnGlobal != nil && mv.global != nil {
			err = ps.OnGlobal(mv.global.lsn, mv.global.catVer)
		}
		if cerr := mv.Close(); cerr != nil {
			return exec.PageTokens{}, errors.Join(err, cerr)
		}
		return tokens, err
	}
}

var errCatalogAdvanced = errors.New("the projection of the SHARED tables has a later catalog than the query")

func openCrossShards(ctx context.Context, ref sharedrefs.RefAccess, monoNow func() clock.Mono, shards []Shard, tables []ids.ObjectID, catVer logentry.LSN) (*shardSnap, []*shardSnap, error) {
	reads := make([]commitrequest.Range, 0, 4*len(tables))
	for _, id := range tables {
		for _, sp := range catalog.SharedSpans(id) {
			reads = append(reads, commitrequest.Range{Lower: sp.Start, Upper: sp.End})
		}
	}
	if _, err := ref.Ref().ReadIndex(ctx); err != nil {
		return nil, nil, err
	}
	for {
		g1, err := ref.RefSnapshot()
		if err != nil {
			return nil, nil, err
		}
		if g1.CatalogVersion() > catVer {
			return nil, nil, errors.Join(errCatalogAdvanced, g1.Close())
		}
		opened, err := openTenantShards(ctx, shards)
		if err != nil {
			return nil, nil, errors.Join(err, g1.Close())
		}
		if _, err := ref.Ref().ReadIndex(ctx); err != nil {
			for _, sn := range opened {
				sn.CloseView(errQueryEnded)
			}
			return nil, nil, errors.Join(err, g1.Close())
		}
		if _, _, moved := ref.Ref().Check(g1.LSN(), reads); !moved {
			snap := &shardSnap{id: "ref", monoNow: monoNow, view: snapshots.HandleView{Handle: g1}, lsn: g1.LSN(), catVer: g1.CatalogVersion(), leaderTime: g1.LeaderTime(), taken: g1.Taken(), takenMono: g1.TakenMono()}
			return snap, opened, nil
		}
		for _, sn := range opened {
			sn.CloseView(errQueryEnded)
		}
		if err := g1.Close(); err != nil {
			return nil, nil, err
		}
	}
}

func openTenantShards(ctx context.Context, shards []Shard) ([]*shardSnap, error) {
	for _, sh := range shards {
		if sh == nil {
			continue
		}
		if err := sh.WaitAllRefTickets(ctx); err != nil {
			return nil, err
		}
	}
	return openShardsParallel(ctx, shards, "", 0)
}

func openShardsParallel(ctx context.Context, shards []Shard, minShardID ids.ShardID, minShardLSN logentry.LSN) ([]*shardSnap, error) {
	openCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	snaps := make([]*shardSnap, len(shards))
	errs := make([]error, len(shards))
	background.ForkJoin(len(shards), func(i int) {
		var minLSN logentry.LSN
		if minShardLSN > 0 && shards[i].ID() == minShardID {
			minLSN = minShardLSN
		}
		sn, err := openShardSnapshot(openCtx, shards[i], minLSN)
		if err != nil {
			errs[i] = err
			cancel(err)
			return
		}
		snaps[i] = sn
	})

	var firstErr, cancelErr error
	for _, err := range errs {
		if err == nil {
			continue
		}
		if errors.Is(err, context.Canceled) && ctx.Err() == nil {
			if cancelErr == nil {
				cancelErr = err
			}
			continue
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	if firstErr == nil {
		firstErr = cancelErr
	}
	if firstErr != nil {
		for _, sn := range snaps {
			if sn != nil {
				sn.CloseView(firstErr)
			}
		}
		return nil, firstErr
	}
	return snaps, nil
}

// MetaBindView exposes only Meta's catalog and key lookup during query bind.
type MetaBindView struct {
	mv           *MultiView
	globalIsMeta bool
	minGlobalLSN logentry.LSN
	minWMCatVer  logentry.LSN
	reopen       bool
}

// AdmitBeforeOpen runs beforeOpen after authorization and sysview checks on
// MetaBindView, recording the returned barriers for Scatter. It returns
// reopen=true when Meta's open snapshot lags minCatVer or (when needGlobal is
// true and Global shares Meta) minGlobalLSN.
func (b *MetaBindView) AdmitBeforeOpen(ctx context.Context, needGlobal bool, beforeOpen func(context.Context) (minGlobalLSN, minCatVer logentry.LSN, err error)) (bool, error) {
	minGlobalLSN, minCatVer, err := beforeOpen(ctx)
	if err != nil {
		return false, err
	}
	b.minGlobalLSN = minGlobalLSN
	b.minWMCatVer = minCatVer
	if b.mv.meta.catVer < minCatVer || (needGlobal && b.globalIsMeta && b.mv.meta.lsn < minGlobalLSN) {
		b.reopen = true
		return true, nil
	}
	return false, nil
}

func (b *MetaBindView) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return b.mv.metaGet(key)
}

// LookupRange scans [lower, upper) over Meta's snapshot without recording reads.
func (b *MetaBindView) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return b.mv.scanSingle(b.mv.meta, lower, upper, fn)
}
func (b *MetaBindView) AuthSnapshot() (catalog.AuthSnapshot, error) {
	return b.mv.catalog.Auth(b.mv.meta.view.Scan)
}
func (b *MetaBindView) Catalog() catalog.Reader         { return b.mv.Catalog() }
func (b *MetaBindView) SnapshotCatalog() catalog.Reader { return b.mv.Catalog() }
func (b *MetaBindView) Tenant() tenant.Key              { return b.mv.Tenant() }
func (b *MetaBindView) CatalogVersion() logentry.LSN    { return b.mv.catalog.Version() }
func (b *MetaBindView) WroteCatalog() bool              { return false }

func (mv *MultiView) checkExpired() error {
	mv.expMu.Lock()
	err := mv.expiredErr
	mv.expMu.Unlock()
	if err != nil {
		return err
	}
	for _, sn := range mv.all {
		if held := sn.monoNow().Sub(sn.takenMono); held > snapshots.HoldMax {
			return snapshots.ExpiredError(snapshots.HolderQuery, held)
		}
	}
	return nil
}

func (mv *MultiView) expire(err error) {
	mv.expMu.Lock()
	if mv.expiredErr == nil {
		mv.expiredErr = err
	}
	cause := mv.expiredErr
	mv.expMu.Unlock()
	mv.cancel(cause)
	for _, sn := range mv.all {
		if !sn.mu.TryLock() {
			continue
		}
		sn.closeLocked(cause)
		sn.mu.Unlock()
	}
}

type shardEntry struct {
	snapshots *snapshots.Registry
	entry     *snapshots.Snapshot
}

func (mv *MultiView) watchShards() {
	for _, sn := range mv.all {
		if sn.shard == nil {
			continue
		}
		subReg, ok := sn.shard.Snapshots()
		if !ok || subReg == mv.snapshots {
			continue
		}
		e := subReg.Track(sn.lsn, sn.taken, sn.takenMono, snapshots.HolderQuery, mv.expire)
		mv.shardEntries = append(mv.shardEntries, shardEntry{subReg, e})
	}
}

func (mv *MultiView) metaGet(key []byte) (value []byte, found bool, err error) {
	if err := mv.acct.Check(); err != nil {
		return nil, false, err
	}
	err = mv.meta.read(func(v snapshots.View) error {
		value, found, err = v.Get(key)
		return err
	})
	return value, found, err
}

func (mv *MultiView) tenantType(id catalog.ObjectID) (ids.TenantTypeID, error) {
	if typ, ok := mv.tableType[id]; ok {
		return typ, nil
	}
	d, found, err := mv.Catalog().Descriptor(id)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, fmt.Errorf("missing table descriptor %d during shard routing", id)
	}
	t, ok := d.(*catalog.Table)
	if !ok {
		return 0, fmt.Errorf("descriptor %d is not a table", id)
	}
	typ := t.TenantTypeID()
	mv.tableType[id] = typ
	return typ, nil
}

func noSingleTenant([]byte, ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
	return keyspace.Tenant{}, keyspace.Span{}, false
}

type singleTenantDecoder func(lower []byte, typeID ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool)

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var singleTenantDecoders = keys.NewTable(keys.Cases[singleTenantDecoder]{
	TableRow: func(lower []byte, typeID ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		id, kt, _, err := tablekey.DecodeTableRowPrefix(lower, typeID)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := tablekey.TableRowSpan(id, kt.Scope())
		return kt, span, err == nil
	},
	RowCell: func(lower []byte, typeID ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		id, kt, _, err := tablekey.DecodeRowCellPrefix(lower, typeID)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := tablekey.RowCellSpan(id, kt.Scope())
		return kt, span, err == nil
	},
	IndexEntry: func(lower []byte, typeID ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		tableID, indexID, kt, _, err := tablekey.DecodeIndexEntryPrefix(lower, typeID)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := tablekey.IndexEntrySpan(tableID, indexID, kt.Scope())
		return kt, span, err == nil
	},
	UniqueEntry: func(lower []byte, typeID ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		tableID, constraintID, kt, _, err := tablekey.DecodeUniqueEntryPrefix(lower, typeID)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := tablekey.UniqueEntrySpan(tableID, constraintID, kt.Scope())
		return kt, span, err == nil
	},
	AutoIncrement: func(lower []byte, typeID ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		tableID, colID, kt, err := tablekey.DecodeAutoIncrementKey(lower, typeID)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := tablekey.AutoIncrementSpan(tableID, colID, kt.Scope())
		return kt, span, err == nil
	},
	RowIdCounter: func(lower []byte, typeID ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		tableID, kt, err := tablekey.DecodeRowIdCounterKey(lower, typeID)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := tablekey.RowIdCounterSpan(tableID, kt.Scope())
		return kt, span, err == nil
	},
	RowIdMap: func(lower []byte, typeID ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		tableID, kt, _, err := tablekey.DecodeRowIdMapPrefix(lower, typeID)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := tablekey.RowIdMapSpan(tableID, kt.Scope())
		return kt, span, err == nil
	},
	ColumnarWatermark: func(lower []byte, typeID ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		tableID, kt, err := tablekey.DecodeColumnarWatermarkKey(lower, typeID)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := tablekey.ColumnarWatermarkSpan(tableID, kt.Scope())
		return kt, span, err == nil
	},
	ColumnarMark: func(lower []byte, typeID ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		tableID, kt, _, err := tablekey.DecodeColumnarMarkPrefix(lower, typeID)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := tablekey.ColumnarMarkSpan(tableID, kt.Scope())
		return kt, span, err == nil
	},
	StreamEvent: func(lower []byte, _ ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		streamID, kt, _, err := streamkey.DecodeStreamEventPrefix(lower)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := streamkey.StreamEventSpan(streamID, kt.Scope())
		return kt, span, err == nil
	},
	EventEntry: func(lower []byte, _ ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		eventID, kt, _, err := eventkey.DecodeEventEntryPrefix(lower)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := eventkey.EventEntrySpan(eventID, kt.Scope())
		return kt, span, err == nil
	},
	ConsumerState: func(lower []byte, _ ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		consumerID, kt, _, err := consumerkey.DecodeConsumerStatePrefix(lower)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := consumerkey.ConsumerStateSpan(consumerID, kt.Scope())
		return kt, span, err == nil
	},
	TenantFence: func(lower []byte, _ ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		kt, err := keyspace.DecodeTenantFenceKey(lower)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := keyspace.TenantFenceSpan(kt.Scope())
		return kt, span, err == nil
	},
	TenantStats: func(lower []byte, _ ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		kt, _, err := keyspace.DecodeTenantStatsPrefix(lower)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := keyspace.TenantStatsSpan(kt.Scope())
		return kt, span, err == nil
	},
	IdempotencyKey:  noSingleTenant,
	Job:             noSingleTenant,
	StatementStats:  noSingleTenant,
	Descriptor:      noSingleTenant,
	Name:            noSingleTenant,
	IdCounter:       noSingleTenant,
	Role:            noSingleTenant,
	Grant:           noSingleTenant,
	Token:           noSingleTenant,
	Issuer:          noSingleTenant,
	TokenHash:       noSingleTenant,
	ClusterState:    noSingleTenant,
	StreamEnd:       noSingleTenant,
	ColumnarPart:    noSingleTenant,
	ShardMap:        noSingleTenant,
	StreamMeta:      noSingleTenant,
	ScheduleState:   noSingleTenant,
	OutboxMeta:      noSingleTenant,
	OutboxPayload:   noSingleTenant,
	InboxDedup:      noSingleTenant,
	RetiredDedup:    noSingleTenant,
	ControlState:    noSingleTenant,
	DatabaseId:      noSingleTenant,
	StampSigningKey: noSingleTenant,
	EventMeta:       noSingleTenant,
	TenantJob: func(lower []byte, _ ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		kt, _, err := keyspace.DecodeTenantJobPrefix(lower)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := keyspace.TenantJobSpan(kt.Scope())
		return kt, span, err == nil
	},
	ActiveDmlJob: func(lower []byte, _ ids.TenantTypeID) (keyspace.Tenant, keyspace.Span, bool) {
		kt, _, err := keyspace.DecodeActiveDmlJobPrefix(lower)
		if err != nil || !kt.HasTenant() {
			return keyspace.Tenant{}, keyspace.Span{}, false
		}
		span, err := keyspace.ActiveDmlJobSpan(kt.Scope())
		return kt, span, err == nil
	},
	JobData:       noSingleTenant,
	TableJobLease: noSingleTenant,
	JobProgress:   noSingleTenant,
})

func singleTenantRange(k keys.Kind, lower, upper []byte, typeID ids.TenantTypeID) (keyspace.Tenant, bool) {
	if upper == nil {
		return keyspace.Tenant{}, false
	}
	kt, span, ok := singleTenantDecoders.Get(k)(lower, typeID)
	if !ok || !kt.HasTenant() {
		return keyspace.Tenant{}, false
	}
	if bytes.Compare(lower, span.Start) >= 0 && bytes.Compare(upper, span.End) <= 0 {
		return kt, true
	}
	return keyspace.Tenant{}, false
}

// SnapshotLookup returns the value at key, routing in O(1) to the owning shard.
func (mv *MultiView) SnapshotLookup(key []byte) ([]byte, bool, error) { return mv.get(key) }

func (mv *MultiView) get(key []byte) (value []byte, found bool, err error) {
	if err := mv.acct.Check(); err != nil {
		return nil, false, err
	}
	sn, err := mv.shardForKey(key)
	if err != nil || sn == nil {
		return nil, false, err
	}
	err = sn.read(func(v snapshots.View) error {
		value, found, err = v.Get(key)
		return err
	})
	return value, found, err
}

func (mv *MultiView) Catalog() catalog.Reader         { return mv.catalog.Reader(mv.metaGet) }
func (mv *MultiView) SnapshotCatalog() catalog.Reader { return mv.Catalog() }
func (mv *MultiView) Tenant() tenant.Key              { return mv.acct.Request().Tenant() }
func (mv *MultiView) Time() time.Time                 { return mv.taken }
func (mv *MultiView) LeaderTime() opt.Val[ids.Stamp]  { return mv.leaderTime }

// StreamEvent returns the bytes of the event at pos of the stream named by key.
func (mv *MultiView) StreamEvent(key []byte, pos uint64) ([]byte, error) {
	if err := mv.acct.Check(); err != nil {
		return nil, err
	}
	id, _, _, err := streamkey.DecodeStreamEventPrefix(key)
	if err != nil {
		return nil, err
	}
	sn, err := mv.eventShard(keys.StreamEvent, key)
	if err != nil {
		return nil, err
	}
	var data []byte
	err = sn.read(func(v snapshots.View) error {
		var err error
		data, err = v.StreamEvent(logentry.StreamID(id), pos)
		return err
	})
	return data, err
}

// StreamEventAt returns the bytes of the event at pos of streamID on the shard
// owning key.
func (mv *MultiView) StreamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error) {
	if err := mv.acct.Check(); err != nil {
		return nil, err
	}
	kind, _ := keys.KindOf(key)
	sn, err := mv.eventShard(kind, key)
	if err != nil {
		return nil, err
	}
	var data []byte
	err = sn.read(func(v snapshots.View) error {
		var err error
		data, err = v.StreamEvent(streamID, pos)
		return err
	})
	return data, err
}

type shardNeeds struct {
	global      bool
	dataShards  bool
	allShards   bool
	globalShard bool
	catalogOnly bool
}

func planNeeds(p plan.Plan) shardNeeds {
	if _, ok := p.(*plan.Explain); ok {
		return shardNeeds{catalogOnly: true}
	}
	var needs shardNeeds
	for _, s := range plan.Scans(p) {
		if s.Table.Def.HasTenant() {
			needs.dataShards = true
		} else {
			needs.global = true
		}
	}
	for _, path := range plan.Paths(p) {
		if path.Target.Def.HasTenant() {
			needs.dataShards = true
		} else {
			needs.global = true
		}
	}
	if len(plan.StreamScans(p)) > 0 || len(plan.EventScans(p)) > 0 {
		needs.dataShards = true
	}
	views, shardViews := 0, 0
	var roots []plan.Node
	if sel, ok := p.(*plan.Select); ok {
		for _, r := range sel.Runs() {
			roots = append(roots, r.Root)
		}
	}
	roots = append(roots, plan.Subqueries(p)...)
	plan.Walk(func(n plan.Node) {
		switch n := n.(type) {
		case *plan.SystemView:
			views++
			if viewNeeds(n, &needs) {
				shardViews++
			}
		case *plan.DeadLetterScan, *plan.UnsettledScan:
			needs.dataShards = true
		}
	}, roots...)
	needs.catalogOnly = views > 0 && shardViews == 0 && !needs.global && !needs.dataShards
	return needs
}

func viewNeeds(n *plan.SystemView, needs *shardNeeds) bool {
	switch catalog.SystemViewSpecOf(n.View).Source {
	case catalog.SourceAllShards:
		needs.allShards = true
	case catalog.SourceTenantShards:
		needs.dataShards = true
	case catalog.SourceDualPartition:
		switch n.Mode {
		case catalog.ModeTenant:
			needs.dataShards = true
		case catalog.ModeNoTenant:
			needs.globalShard = true
		case catalog.ModeCrossTenant:
			needs.dataShards, needs.globalShard = true, true
		}
	case catalog.SourceMetaOnly, catalog.SourceNode:
		return false
	}
	return true
}

func sharedTables(p plan.Plan) []ids.ObjectID {
	var tables []ids.ObjectID
	add := func(t *catalog.Table) {
		if !t.HasTenant() && !slices.Contains(tables, t.ID) {
			tables = append(tables, t.ID)
		}
	}
	for _, s := range plan.Scans(p) {
		add(s.Table.Def)
	}
	for _, path := range plan.Paths(p) {
		add(path.Target.Def)
	}
	return tables
}
