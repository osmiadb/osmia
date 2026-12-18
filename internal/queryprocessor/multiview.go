package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// shardSnap holds the open linearizable snapshot of a single shard inside
// MultiView. Each shardSnap has its own mutex so scans across different shards
// run concurrently without blocking one another.
type shardSnap struct {
	// shard is the shard of the snapshot, or nil for the snapshot of the
	// projection of the SHARED tables.
	shard Shard
	// id names the snapshot in the errors, and now gives the leader time
	// that its hold counts in.
	id   ids.ShardID
	now  func() time.Time
	view View
	// lsn is the LSN of view, which stays after an expiry closed view.
	lsn             logentry.LSN
	taken           time.Time
	releaseInFlight func()

	// mu guards the fields below. A read of the view holds it, and a decode
	// of the values of the files holds its read lock (viewColumnar).
	mu       sync.RWMutex
	closed   bool
	err      error
	closeErr error
	cursors  []*shardCursorEntry

	// cv is the columnar projection of the view, which columnar makes once.
	cv atomic.Pointer[viewColumnar]
}

type shardCursorEntry struct {
	c      cursor.RangeCursor
	closed bool
}

func (s *shardSnap) read(fn func(v View) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return s.err
	}
	return fn(s.view)
}

// decode calls fn with the view under the read lock of s, which other
// decodes share.
func (s *shardSnap) decode(fn func(v View) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return s.err
	}
	return fn(s.view)
}

// columnar returns the columnar projection of the view of s.
func (s *shardSnap) columnar() *viewColumnar {
	if cv := s.cv.Load(); cv != nil {
		return cv
	}
	s.cv.CompareAndSwap(nil, &viewColumnar{read: s.read, decode: s.decode})
	return s.cv.Load()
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

func (s *shardSnap) closeView(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLocked(err)
}

func openShardSnapshot(ctx context.Context, sh Shard) (*shardSnap, error) {
	release, err := sh.BeginInFlight()
	if err != nil {
		return nil, err
	}
	lsn, err := readLSN(ctx, sh.Journal())
	if err != nil {
		release()
		return nil, err
	}
	select {
	case <-sh.Storage().Wait(lsn):
	case <-ctx.Done():
		release()
		return nil, ctx.Err()
	}
	if _, err := sh.Storage().Applied(); err != nil {
		release()
		return nil, stateStopped()
	}
	view, err := sh.Storage().View()
	if err != nil {
		release()
		return nil, stateStopped()
	}
	return &shardSnap{
		shard:           sh,
		id:              sh.ID(),
		now:             sh.LeaderTime,
		view:            view,
		lsn:             view.LSN(),
		taken:           sh.LeaderTime(),
		releaseInFlight: release,
	}, nil
}

// MultiView is the exec.Txn and sysview lookup implementation of a Query over
// several shards: a CROSS TENANT query over Meta, the Data Shards, and the
// projection of the SHARED tables, and a Query with a tenant, or without
// one, whose shard has no Processor of its own, over Meta and the shards of
// its scope. It routes each key to its shard, without SQL AST rewriting.
type MultiView struct {
	router ShardRouter
	ctx    context.Context
	cancel context.CancelFunc

	meta   *shardSnap
	global *shardSnap
	// shared is the snapshot that holds the tables without a tenant column:
	// the projection of the SHARED tables for a CROSS TENANT query, and
	// global otherwise.
	shared     *shardSnap
	dataShards []*shardSnap
	// only is the Data Shard of a view that ShardViews returns, which reads
	// the keys of the tenants of that shard alone, and nil otherwise.
	only *shardSnap
	// cross is true for a CROSS TENANT query, which reads no event with no
	// tenant.
	cross bool
	byID  map[ids.ShardID]*shardSnap
	all   []*shardSnap
	// taken is the time of the query: the latest leader time that a
	// snapshot of all was taken at. Each shard reads its leader time after
	// it opens its view, so taken is at or after the time of each commit
	// and of each visible event that the query reads.
	taken time.Time

	snapshots *Snapshots
	snapEntry *Snapshot
	catalog   *catalog.Version
	catalogs  *catalog.Versions
	// tableType holds the tenant type ID of the keys of each table that
	// the query reads, or 0 for a table without a tenant column.
	tableType map[catalog.ObjectID]ids.TenantTypeID

	acct *account.Transaction

	// shardEntries holds the entries of the snapshots of the other shards
	// in the registries of their Processors, so that the end of a term of
	// one of them ends mv.
	shardEntries []shardEntry

	expMu      sync.Mutex
	expiredErr error

	// ReadOnly gives the methods of exec.Txn that write, and keeps the
	// error of a write of the executor.
	exec.ReadOnly
}

var (
	_ exec.Txn        = (*MultiView)(nil)
	_ exec.ShardedTxn = (*MultiView)(nil)
)

// ShardViews returns a view of each Data Shard of a CROSS TENANT query that
// reads several, in the order of mv.dataShards, and nil otherwise. A view is
// a MultiView over the snapshots of mv: it reads the keys of the tenants of
// its shard alone, and the other keys as mv does. Each view has its own
// account of the transaction and its own record of the tenant types of the
// tables, so the views run at one time, while mv waits for them. The
// account checks the snapshots of mv, which the end of mv ends.
func (mv *MultiView) ShardViews() []exec.ShardView {
	if !mv.cross || mv.only != nil || len(mv.dataShards) < 2 {
		return nil
	}
	views := make([]exec.ShardView, len(mv.dataShards))
	for i, sn := range mv.dataShards {
		acct := mv.acct.Request().Transaction(mv.checkExpired)
		views[i] = exec.ShardView{Account: acct, Txn: &MultiView{
			router: mv.router, ctx: mv.ctx, cancel: mv.cancel,
			meta: mv.meta, global: mv.global, shared: mv.shared,
			dataShards: []*shardSnap{sn}, only: sn, cross: mv.cross,
			byID: mv.byID, all: mv.all, taken: mv.taken,
			snapshots: mv.snapshots, catalog: mv.catalog, catalogs: mv.catalogs,
			tableType: maps.Clone(mv.tableType),
			acct:      acct,
		}}
	}
	return views
}

// queryScatterPage runs the Query parsed over the shards that its scope
// reads, from the Processor of Meta: the Data Shard of the tenant of req
// and the Global Shard for scopeTenant, the Global Shard for scopeGlobal,
// and every Data Shard for scopeCross, whose SHARED tables it reads from the
// projection with openCrossShards.
func (p *Processor) queryScatterPage(ctx context.Context, req *account.Request, parsed *syntax.Parsed, params ParamMap, scope queryScope, page exec.PageRequest, out exec.Rows) (exec.PageTokens, error) {
	if minVer, set := minCatalogVersion(ctx); set {
		committed, err := p.router.MetaCatalogVersion(ctx)
		if err != nil {
			return exec.PageTokens{}, err
		}
		if minVer > committed {
			return exec.PageTokens{}, futureCatalogVersionError(minVer, committed)
		}
	}

	for {
		if err := ctx.Err(); err != nil {
			return exec.PageTokens{}, err
		}

		metaSnap, err := openShardSnapshot(ctx, p.router.Meta())
		if err != nil {
			return exec.PageTokens{}, err
		}
		metaCatVer := metaSnap.view.CatalogVersion()
		reportCatalogVersion(ctx, metaCatVer)
		catVer := p.catalogs.Take(metaCatVer)
		releaseMeta := func() {
			p.catalogs.Release(catVer)
			metaSnap.closeView(errQueryEnded)
		}

		qctx, qcancel := context.WithCancel(ctx)
		mv := &MultiView{
			router:    p.router,
			ctx:       qctx,
			cancel:    qcancel,
			meta:      metaSnap,
			byID:      map[ids.ShardID]*shardSnap{metaSnap.id: metaSnap},
			all:       []*shardSnap{metaSnap},
			taken:     metaSnap.taken,
			snapshots: p.snapshots,
			catalog:   catVer,
			catalogs:  p.catalogs,
			tableType: map[catalog.ObjectID]ids.TenantTypeID{},
			cross:     scope == scopeCross,
		}
		mv.acct = req.Transaction(mv.checkExpired)

		bindTx := &metaBindView{mv: mv}
		pr, err := p.plans.prepare(bindTx, parsed, params, true, true, page.Size > 0, nil)
		pl, values := pr.plan, pr.values
		if err != nil {
			qcancel()
			releaseMeta()
			return exec.PageTokens{}, err
		}
		needs := planNeeds(pl)

		var targetShards []Shard
		var tenantShard Shard
		switch tn := req.Tenant(); scope {
		case scopeTenant:
			id, _ := tn.Get()
			if needs.dataShards {
				sh, serr := p.router.ShardForTenant(tn.TypeID(), id)
				if serr != nil {
					qcancel()
					releaseMeta()
					return exec.PageTokens{}, serr
				}
				tenantShard = sh
				targetShards = append(targetShards, sh)
			}
			if needs.global && p.router.Global().ID() != metaSnap.id {
				targetShards = append(targetShards, p.router.Global())
			}
		case scopeGlobal:
			if !needs.catalogOnly && p.router.Global().ID() != metaSnap.id {
				targetShards = append(targetShards, p.router.Global())
			}
			if needs.allShards {
				for _, sh := range p.router.DataShards() {
					if sh.ID() != metaSnap.id {
						targetShards = append(targetShards, sh)
					}
				}
			}
		case scopeCross:
			if needs.dataShards {
				for _, sh := range p.router.DataShards() {
					if sh.ID() != metaSnap.id {
						targetShards = append(targetShards, sh)
					}
				}
			}
			if needs.globalShard && p.router.Global().ID() != metaSnap.id {
				targetShards = append(targetShards, p.router.Global())
			}
		}
		shared := scope == scopeCross && needs.global

		minVer, set := minCatalogVersion(ctx)
		if set || (p.multiShard && len(targetShards) > 0) || shared {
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
			if err := p.router.CatchUpCatalog(ctx, minVer, shardIDs...); err != nil {
				qcancel()
				releaseMeta()
				return exec.PageTokens{}, err
			}
		}

		var opened []*shardSnap
		var ref *shardSnap
		if shared {
			ref, opened, err = p.openCrossShards(ctx, targetShards, sharedTables(pl), metaCatVer)
		} else if scope == scopeCross && len(targetShards) > 0 {
			opened, err = openTenantShards(ctx, targetShards)
		} else if len(targetShards) > 0 {
			opened, err = openShardsParallel(ctx, targetShards)
		}
		if err != nil {
			qcancel()
			releaseMeta()
			if errors.Is(err, errCatalogAdvanced) {
				continue
			}
			return exec.PageTokens{}, err
		}
		advanced := false
		for _, snap := range opened {
			if snap.view.CatalogVersion() > metaCatVer {
				advanced = true
				break
			}
		}
		if advanced {
			for _, snap := range append(opened, ref) {
				if snap != nil {
					snap.closeView(errQueryEnded)
				}
			}
			qcancel()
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
		}
		if global, ok := mv.byID[p.router.Global().ID()]; ok {
			mv.global = global
			if mv.shared == nil {
				mv.shared = global
			}
		}
		switch {
		case tenantShard != nil:
			mv.dataShards = []*shardSnap{mv.byID[tenantShard.ID()]}
		case scope == scopeCross, needs.allShards:
			for _, sh := range p.router.DataShards() {
				if snap, ok := mv.byID[sh.ID()]; ok {
					mv.dataShards = append(mv.dataShards, snap)
				}
			}
		}
		for _, s := range plan.Scans(pl) {
			mv.tableType[s.Table.Def.ID] = ids.TenantTypeID(s.Table.Def.TenantTypeID())
		}
		for _, path := range plan.Paths(pl) {
			mv.tableType[path.Target.Def.ID] = ids.TenantTypeID(path.Target.Def.TenantTypeID())
		}

		mv.snapEntry = p.snapshots.add(metaSnap.lsn, metaSnap.taken)
		p.snapshots.watch(mv.snapEntry, holderQuery, mv.expire)
		mv.watchShards()

		st, err := p.statement(mv.acct)
		var tokens exec.PageTokens
		if err == nil {
			tokens, err = exec.StreamPage(mv, st, pl, values, p.lead, page, out)
		}
		if werr := mv.WriteErr(); err == nil {
			err = werr
		}
		if cerr := mv.close(); cerr != nil {
			return exec.PageTokens{}, errors.Join(err, cerr)
		}
		return tokens, err
	}
}

// errCatalogAdvanced is the error of openCrossShards when the projection of
// the SHARED tables has a later catalog than the catalog of the query: the
// query then binds again.
var errCatalogAdvanced = errors.New("the projection of the SHARED tables has a later catalog than the query")

// openCrossShards opens the snapshots of a CROSS TENANT query that reads the
// SHARED tables tables: a snapshot g_1 of the projection of the SHARED tables
// on the node, then the snapshot d_i of each Data Shard of shards, after the
// commits of its tenants whose reads of SHARED tables the node was checking
// when it took g_1, and then the position g_2 of the projection. When the
// Global Shard committed a write of one of the tables between g_1 and g_2,
// it takes all of them again from g_2 on. The snapshots that it returns
// then existed at one time, so a commit that one of them holds and that
// read a SHARED table never follows a write of the table that g_1 lacks.
// It fails with errCatalogAdvanced when the catalog of g_1 is past catVer,
// the catalog of the query.
func (p *Processor) openCrossShards(ctx context.Context, shards []Shard, tables []ids.ObjectID, catVer logentry.LSN) (*shardSnap, []*shardSnap, error) {
	reads := make([]commitrequest.Range, 0, 4*len(tables))
	for _, id := range tables {
		for _, sp := range []keyspace.Span{tablekey.TableRowGroupSpan(id), tablekey.IndexEntryGroupSpan(id), tablekey.UniqueEntryGroupSpan(id), tablekey.RowIdMapGroupSpan(id)} {
			reads = append(reads, commitrequest.Range{Lower: sp.Start, Upper: sp.End})
		}
	}
	if _, err := p.ref.ReadIndex(ctx); err != nil {
		return nil, nil, err
	}
	for {
		g1, err := p.refSnapshot()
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
		if _, err := p.ref.ReadIndex(ctx); err != nil {
			for _, sn := range opened {
				sn.closeView(errQueryEnded)
			}
			return nil, nil, errors.Join(err, g1.Close())
		}
		if _, _, moved := p.ref.Check(g1.LSN(), reads); !moved {
			ref := &shardSnap{id: "ref", now: p.now, view: g1, lsn: g1.LSN(), taken: g1.Taken()}
			return ref, opened, nil
		}
		for _, sn := range opened {
			sn.closeView(errQueryEnded)
		}
		if err := g1.Close(); err != nil {
			return nil, nil, err
		}
	}
}

// openTenantShards opens the snapshots of the Data Shards shards of a CROSS
// TENANT query. Before it takes the snapshot of a shard, it waits for each
// commit of the shard whose reads of SHARED tables the node was checking,
// of every tenant: so a snapshot holds the entry of each such commit that
// read a state of the SHARED tables before a later write of the Global
// Shard. It talks to no other shard.
func openTenantShards(ctx context.Context, shards []Shard) ([]*shardSnap, error) {
	for _, sh := range shards {
		if sp, ok := sh.(ShardProcessor); ok && sp.Processor() != nil {
			if err := sp.Processor().adj.WaitAllRefTickets(ctx); err != nil {
				return nil, err
			}
		}
	}
	return openShardsParallel(ctx, shards)
}

func openShardsParallel(ctx context.Context, shards []Shard) ([]*shardSnap, error) {
	openCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	snaps := make([]*shardSnap, len(shards))
	errs := make([]error, len(shards))
	background.ForkJoin(len(shards), func(i int) {
		sn, err := openShardSnapshot(openCtx, shards[i])
		if err != nil {
			errs[i] = err
			cancel()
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
				sn.closeView(firstErr)
			}
		}
		return nil, firstErr
	}
	return snaps, nil
}

// metaBindView is the bindSource of a query over several shards: it binds
// the query in the catalog of Meta before the snapshots of the other shards
// open, and its reads of keys read Meta alone.
type metaBindView struct {
	mv *MultiView
}

func (b *metaBindView) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return b.mv.metaGet(key)
}
func (b *metaBindView) Catalog() catalog.Reader         { return b.mv.Catalog() }
func (b *metaBindView) SnapshotCatalog() catalog.Reader { return b.mv.Catalog() }
func (b *metaBindView) Tenant() tenant.Key              { return b.mv.Tenant() }
func (b *metaBindView) CatalogVersion() logentry.LSN    { return b.mv.catalog.Version() }
func (b *metaBindView) WroteCatalog() bool              { return false }

func (mv *MultiView) checkExpired() error {
	mv.expMu.Lock()
	err := mv.expiredErr
	mv.expMu.Unlock()
	if err != nil {
		return err
	}
	for _, sn := range mv.all {
		if held := sn.now().Sub(sn.taken); held > snapshotHoldMax {
			return snapshotExpired(holderQuery, held)
		}
	}
	return nil
}

func (mv *MultiView) expire(err error) {
	mv.expMu.Lock()
	if mv.expiredErr == nil {
		mv.expiredErr = err
	}
	mv.expMu.Unlock()
	mv.cancel()
	for _, sn := range mv.all {
		if !sn.mu.TryLock() {
			continue
		}
		sn.closeLocked(err)
		sn.mu.Unlock()
	}
}

// shardEntry is a snapshot of a MultiView in the registry of the Processor
// of its shard.
type shardEntry struct {
	snapshots *Snapshots
	entry     *Snapshot
}

// watchShards registers the snapshot of each shard of mv whose Processor is
// not the one of mv in the registry of that Processor, with expire, so that
// the Processor ends mv when its shard stops leading.
func (mv *MultiView) watchShards() {
	for _, sn := range mv.all {
		sp, ok := sn.shard.(ShardProcessor)
		if !ok || sn.shard == nil {
			continue
		}
		sub := sp.Processor()
		if sub == nil || sub.snapshots == mv.snapshots {
			continue
		}
		e := sub.snapshots.add(sn.lsn, sn.taken)
		mv.shardEntries = append(mv.shardEntries, shardEntry{sub.snapshots, e})
		sub.snapshots.watch(e, holderQuery, mv.expire)
	}
}

func (mv *MultiView) close() error {
	mv.cancel()
	if mv.snapEntry != nil {
		mv.snapshots.release(mv.snapEntry)
	}
	for _, se := range mv.shardEntries {
		se.snapshots.release(se.entry)
	}
	if mv.catalog != nil {
		mv.catalogs.Release(mv.catalog)
		mv.catalog = nil
	}
	var errs []error
	for _, sn := range mv.all {
		sn.closeView(errQueryEnded)
		if sn.closeErr != nil {
			errs = append(errs, sn.closeErr)
		}
	}
	return errors.Join(errs...)
}

func (mv *MultiView) metaGet(key []byte) (value []byte, found bool, err error) {
	if err := mv.acct.Check(); err != nil {
		return nil, false, err
	}
	err = mv.meta.read(func(v View) error {
		value, found, err = v.Get(key)
		return err
	})
	return value, found, err
}

// tenantType returns the tenant type ID of the keys of the table id, or 0
// for a table without a tenant column.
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
	typ := ids.TenantTypeID(t.TenantTypeID())
	mv.tableType[id] = typ
	return typ, nil
}

func isMetaKind(k keys.Kind) bool {
	if k.Catalog() {
		return true
	}
	switch k {
	case keys.ShardMap, keys.ClusterState, keys.Job:
		return true
	}
	return false
}

func isTableDataKind(k keys.Kind) bool {
	switch k {
	case keys.TableRow, keys.IndexEntry, keys.UniqueEntry, keys.AutoIncrement, keys.RowIdCounter, keys.RowIdMap,
		keys.ColumnarWatermark, keys.ColumnarMark:
		return true
	}
	return false
}

// isStreamKind reports whether the keys of k hold the events of a Stream, or
// the state of a Consumer of them. The keys of the events of a tenant, and
// of the state of a Consumer for the tenant, are on the Data Shard of the
// tenant, and the keys of the events with no tenant are on Shard 0. Each of
// these shards has its own stream_meta keys, for the events that it holds,
// and its own keys of the state of a Consumer on the shard, under the
// prefix of no tenant.
func isStreamKind(k keys.Kind) bool {
	return k == keys.StreamEvent || k == keys.StreamMeta || k == keys.ConsumerState
}

// isOutboxKind reports whether the keys of k hold the events of EMIT ASYNC
// INTO. Each key has a party: the sender of an outbox_meta key of a sender
// or of an outbox_payload key, and the receiver of an inbox_dedup or a
// retired_dedup key. The keys of a tenant are on the Data Shard of the
// tenant, and the keys with no tenant on the Global Shard, but for the
// outbox_meta keys of the state of the delivery, which each shard has
// under the same bytes (keyspace.OutboxShardMetaSpan). A read of those
// reads each shard on its own, with SystemShardLookup.
func isOutboxKind(k keys.Kind) bool {
	return k == keys.OutboxMeta || k == keys.OutboxPayload || k == keys.InboxDedup || k == keys.RetiredDedup
}

// outboxParty returns the party of key, a key of the kind k of EMIT ASYNC
// INTO, and the range of the keys of that party in the kind: the keys of a
// sender, for the outbox_meta keys, and the keys of the hour of key, for
// the outbox_payload and the retired_dedup keys. It fails for a key of the
// state of the delivery on a shard.
func outboxParty(k keys.Kind, key []byte) (keyspace.Tenant, keyspace.Span, error) {
	var (
		kt   keyspace.Tenant
		hour uint64
		err  error
	)
	switch k {
	case keys.OutboxMeta:
		if outboxkey.OutboxShardMetaSpan().Contains(key) {
			return keyspace.Tenant{}, keyspace.Span{}, errOutboxShardState
		}
		if kt, _, err = outboxkey.DecodeOutboxMetaPrefix(key); err != nil {
			return keyspace.Tenant{}, keyspace.Span{}, err
		}
		span, err := outboxkey.OutboxSenderMetaSpan(kt.Scope())
		return kt, span, err
	case keys.OutboxPayload:
		if hour, kt, _, err = outboxkey.DecodeOutboxPayloadPrefix(key); err != nil {
			return keyspace.Tenant{}, keyspace.Span{}, err
		}
		span, err := outboxkey.OutboxPayloadSpan(hour, kt.Scope())
		return kt, span, err
	case keys.InboxDedup:
		if kt, _, err = outboxkey.DecodeInboxDedupPrefix(key); err != nil {
			return keyspace.Tenant{}, keyspace.Span{}, err
		}
		span, err := outboxkey.InboxDedupSpan(kt.Scope())
		return kt, span, err
	}
	if hour, kt, _, err = outboxkey.DecodeRetiredDedupPrefix(key); err != nil {
		return keyspace.Tenant{}, keyspace.Span{}, err
	}
	span, err := outboxkey.RetiredDedupSpan(hour, kt.Scope())
	return kt, span, err
}

// errOutboxShardState is the error of a read of the outbox_meta keys of the
// state of the delivery on a shard through the routing of a key to one
// shard.
var errOutboxShardState = errors.New("the outbox_meta keys of the state of the delivery belong to each shard, so a read of them through one view has no shard")

// outboxShard returns the shard of the party kt of a key of EMIT ASYNC
// INTO: the Data Shard of a tenant, or nil for a view of ShardViews whose
// shard is another, and the Global Shard for no tenant.
func (mv *MultiView) outboxShard(kt keyspace.Tenant) (*shardSnap, error) {
	if kt.HasTenant() {
		return mv.viewShard(kt)
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the keys of EMIT ASYNC INTO with no tenant", mv.router.Global().ID())
	}
	return mv.global, nil
}

// outboxShards returns the shards that hold the keys of the kind k of EMIT
// ASYNC INTO in [lower, upper): the shard of one party when the range is
// in the range of its keys, and the Global Shard and every Data Shard
// otherwise. It fails when the range reaches the keys of the state of the
// delivery on a shard.
func (mv *MultiView) outboxShards(k keys.Kind, lower, upper []byte) ([]*shardSnap, error) {
	if band := outboxkey.OutboxShardMetaSpan(); k == keys.OutboxMeta && bytes.Compare(lower, band.End) < 0 && (upper == nil || bytes.Compare(upper, band.Start) > 0) {
		return nil, errOutboxShardState
	}
	if kt, span, err := outboxParty(k, lower); err == nil && upper != nil && bytes.Compare(upper, span.End) <= 0 {
		sn, err := mv.outboxShard(kt)
		if err != nil || sn == nil {
			return nil, err
		}
		return []*shardSnap{sn}, nil
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the keys of EMIT ASYNC INTO with no tenant", mv.router.Global().ID())
	}
	shards := []*shardSnap{mv.global}
	for _, sn := range mv.dataShards {
		if sn != mv.global {
			shards = append(shards, sn)
		}
	}
	return shards, nil
}

// isCounterKind reports whether the keys of k are the counters of a table.
// The counters of a table without a tenant column are on the Global Shard
// alone: the projection of the SHARED tables holds their rows, and no
// counter.
func isCounterKind(k keys.Kind) bool {
	return k == keys.AutoIncrement || k == keys.RowIdCounter
}

// noTenantShard returns the snapshot that holds the keys of the kind k of
// the table tableID, which has no tenant column: the Global Shard for its
// counters when the view has it, and shared otherwise.
func (mv *MultiView) noTenantShard(k keys.Kind, tableID ids.ObjectID) (*shardSnap, error) {
	if isCounterKind(k) && mv.global != nil {
		return mv.global, nil
	}
	if mv.shared == nil {
		return nil, fmt.Errorf("no snapshot was opened for the table %d without a tenant column", tableID)
	}
	return mv.shared, nil
}

// fenceShard returns the shard of key, the key of the fence of a tenant:
// the Data Shard of the tenant, or nil for a view of ShardViews whose shard
// is another. Every key of a fence has a tenant.
func (mv *MultiView) fenceShard(key []byte) (*shardSnap, error) {
	kt, err := keyspace.DecodeTenantFenceKey(key)
	if err != nil {
		return nil, err
	}
	if !kt.HasTenant() {
		return nil, fmt.Errorf("a key of the kind %s has no tenant ID", keys.TenantFence.Name())
	}
	return mv.viewShard(kt)
}

// singleTenantRange checks whether [lower, upper) falls strictly within one
// tenant's span of a TENANT KEY table of the tenant type typeID, of a
// Stream, or of the fences, returning that tenant in O(1). typeID is 0 for
// the keys of a Stream and of the fences, which hold their tenant type.
func singleTenantRange(k keys.Kind, lower, upper []byte, typeID ids.TenantTypeID) (keyspace.Tenant, bool) {
	if upper == nil {
		return keyspace.Tenant{}, false
	}
	var (
		kt   keyspace.Tenant
		span keyspace.Span
		err  error
	)
	switch k {
	case keys.TableRow:
		var tableID ids.ObjectID
		tableID, kt, _, err = tablekey.DecodeTableRowPrefix(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = tablekey.TableRowSpan(tableID, kt.Scope())
		}
	case keys.IndexEntry:
		var tableID ids.ObjectID
		var indexID ids.IndexID
		tableID, indexID, kt, _, err = tablekey.DecodeIndexEntryPrefix(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = tablekey.IndexEntrySpan(tableID, indexID, kt.Scope())
		}
	case keys.UniqueEntry:
		var tableID ids.ObjectID
		var constraintID ids.ConstraintID
		tableID, constraintID, kt, _, err = tablekey.DecodeUniqueEntryPrefix(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = tablekey.UniqueEntrySpan(tableID, constraintID, kt.Scope())
		}
	case keys.AutoIncrement:
		var tableID ids.ObjectID
		var colID ids.ColumnID
		tableID, colID, kt, err = tablekey.DecodeAutoIncrementKey(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = tablekey.AutoIncrementSpan(tableID, colID, kt.Scope())
		}
	case keys.RowIdCounter:
		var tableID ids.ObjectID
		tableID, kt, err = tablekey.DecodeRowIdCounterKey(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = tablekey.RowIdCounterSpan(tableID, kt.Scope())
		}
	case keys.RowIdMap:
		var tableID ids.ObjectID
		tableID, kt, _, err = tablekey.DecodeRowIdMapPrefix(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = tablekey.RowIdMapSpan(tableID, kt.Scope())
		}
	case keys.ColumnarWatermark:
		var tableID ids.ObjectID
		tableID, kt, err = tablekey.DecodeColumnarWatermarkKey(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = tablekey.ColumnarWatermarkSpan(tableID, kt.Scope())
		}
	case keys.ColumnarMark:
		var tableID ids.ObjectID
		tableID, kt, _, err = tablekey.DecodeColumnarMarkPrefix(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = tablekey.ColumnarMarkSpan(tableID, kt.Scope())
		}
	case keys.StreamEvent:
		var streamID ids.ObjectID
		streamID, kt, _, err = streamkey.DecodeStreamEventPrefix(lower)
		if err == nil && kt.HasTenant() {
			span, err = streamkey.StreamEventSpan(streamID, kt.Scope())
		}
	case keys.ConsumerState:
		var consumerID ids.ObjectID
		consumerID, kt, _, err = consumerkey.DecodeConsumerStatePrefix(lower)
		if err == nil && kt.HasTenant() {
			span, err = consumerkey.ConsumerStateSpan(consumerID, kt.Scope())
		}
	case keys.TenantFence:
		kt, err = keyspace.DecodeTenantFenceKey(lower)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.TenantFenceSpan(kt.Scope())
		}
	default:
		return keyspace.Tenant{}, false
	}
	if err != nil || !kt.HasTenant() {
		return keyspace.Tenant{}, false
	}
	if bytes.Compare(lower, span.Start) >= 0 && bytes.Compare(upper, span.End) <= 0 {
		return kt, true
	}
	return keyspace.Tenant{}, false
}

// noTenantStreamRange reports whether [lower, upper) falls within the span
// of the events with no tenant of one Stream.
func noTenantStreamRange(lower, upper []byte) bool {
	if upper == nil {
		return false
	}
	streamID, kt, _, err := streamkey.DecodeStreamEventPrefix(lower)
	if err != nil || kt.HasTenant() {
		return false
	}
	span, err := streamkey.StreamEventSpan(streamID, kt.Scope())
	return err == nil && bytes.Compare(upper, span.End) <= 0
}

// noTenantConsumerRange reports whether [lower, upper) falls within the span
// of the per-tenant Consumer state keys (keyspace.ConsumerTenantStateSpan,
// without the keys of the state of the shard) of one Consumer with no
// tenant, which live exclusively on Shard 0.
func noTenantConsumerRange(lower, upper []byte) bool {
	if upper == nil {
		return false
	}
	consumerID, kt, _, err := consumerkey.DecodeConsumerStatePrefix(lower)
	if err != nil || kt.HasTenant() {
		return false
	}
	span, err := consumerkey.ConsumerTenantStateSpan(consumerID, kt)
	return err == nil && bytes.Compare(lower, span.Start) >= 0 && bytes.Compare(upper, span.End) <= 0
}

// streamShards returns the shards that hold the keys of the kind k of a
// Stream in [lower, upper): the Data Shard of one tenant when the range is
// in the span of that tenant, the Data Shards for a CROSS TENANT query,
// which reads no event with no tenant, Shard 0 when it is in the span of
// the events with no tenant or in the per-tenant state of a Consumer with
// no tenant, and Shard 0 and every Data Shard otherwise (including the keys
// of the state of the shard of a Consumer). Each shard is once in the
// result.
func (mv *MultiView) streamShards(k keys.Kind, lower, upper []byte) ([]*shardSnap, error) {
	if k == keys.StreamEvent || k == keys.ConsumerState {
		if kt, single := singleTenantRange(k, lower, upper, 0); single {
			sn, err := mv.tenantShard(kt)
			if err != nil {
				return nil, err
			}
			return []*shardSnap{sn}, nil
		}
	}
	if mv.cross {
		// A CROSS TENANT query reads the keys of the tenants alone, which
		// are on the Data Shards.
		return mv.dataShards, nil
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the events with no tenant", mv.router.Global().ID())
	}
	if k == keys.StreamEvent && noTenantStreamRange(lower, upper) {
		return []*shardSnap{mv.global}, nil
	}
	if k == keys.ConsumerState && noTenantConsumerRange(lower, upper) {
		return []*shardSnap{mv.global}, nil
	}
	shards := []*shardSnap{mv.global}
	for _, sn := range mv.dataShards {
		if sn != mv.global {
			shards = append(shards, sn)
		}
	}
	return shards, nil
}

// tenantShard returns the snapshot of the Data Shard of the tenant kt.
func (mv *MultiView) tenantShard(kt keyspace.Tenant) (*shardSnap, error) {
	id, _ := kt.ID()
	sh, err := mv.router.ShardForTenant(uint64(kt.TypeID()), id)
	if err != nil {
		return nil, err
	}
	sn, ok := mv.byID[sh.ID()]
	if !ok {
		return nil, fmt.Errorf("shard %q snapshot was not opened for tenant %q", sh.ID(), id)
	}
	return sn, nil
}

// streamShardForKey returns the shard of key, a key of the kind k of a
// Stream: the Data Shard of the tenant of a stream_event or a consumer_state
// key, or Shard 0 for one with no tenant. A stream_meta key belongs to each
// shard, so a read of one key has no shard.
func (mv *MultiView) streamShardForKey(k keys.Kind, key []byte) (*shardSnap, error) {
	var (
		kt  keyspace.Tenant
		err error
	)
	switch k {
	case keys.StreamMeta:
		return nil, fmt.Errorf("a key of the kind %s belongs to each shard, so a read of one such key has no shard", k.Name())
	case keys.ConsumerState:
		_, kt, _, err = consumerkey.DecodeConsumerStatePrefix(key)
	default:
		_, kt, _, err = streamkey.DecodeStreamEventPrefix(key)
	}
	if err != nil {
		return nil, err
	}
	if kt.HasTenant() {
		return mv.tenantShard(kt)
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the events with no tenant", mv.router.Global().ID())
	}
	return mv.global, nil
}

func (mv *MultiView) shardForKey(key []byte) (*shardSnap, error) {
	kind, ok := keys.KindOf(key)
	if !ok || isMetaKind(kind) {
		return mv.meta, nil
	}
	if isStreamKind(kind) {
		return mv.streamShardForKey(kind, key)
	}
	if kind == keys.TenantFence {
		return mv.fenceShard(key)
	}
	if isOutboxKind(kind) {
		kt, _, err := outboxParty(kind, key)
		if err != nil {
			return nil, err
		}
		return mv.outboxShard(kt)
	}
	if !isTableDataKind(kind) {
		if mv.global != nil {
			return mv.global, nil
		}
		return mv.meta, nil
	}
	_, group, ok := keyspace.GroupID(key)
	tableID := ids.ObjectID(group)
	if !ok {
		return nil, fmt.Errorf("cannot route malformed key of kind %s", kind.Name())
	}
	typ, err := mv.tenantType(tableID)
	if err != nil {
		return nil, err
	}
	if typ == 0 {
		return mv.noTenantShard(kind, tableID)
	}
	var kt keyspace.Tenant
	switch kind {
	case keys.TableRow:
		_, kt, _, err = tablekey.DecodeTableRowPrefix(key, typ)
	case keys.IndexEntry:
		_, _, kt, _, err = tablekey.DecodeIndexEntryPrefix(key, typ)
	case keys.UniqueEntry:
		_, _, kt, _, err = tablekey.DecodeUniqueEntryPrefix(key, typ)
	case keys.AutoIncrement:
		_, _, kt, err = tablekey.DecodeAutoIncrementKey(key, typ)
	case keys.RowIdCounter:
		_, kt, err = tablekey.DecodeRowIdCounterKey(key, typ)
	case keys.RowIdMap:
		_, kt, _, err = tablekey.DecodeRowIdMapKey(key, typ)
	case keys.ColumnarWatermark:
		_, kt, err = tablekey.DecodeColumnarWatermarkKey(key, typ)
	case keys.ColumnarMark:
		_, kt, _, err = tablekey.DecodeColumnarMarkKey(key, typ)
	}
	if err != nil {
		return nil, err
	}
	if !kt.HasTenant() {
		return nil, fmt.Errorf("table %d key has no tenant ID", tableID)
	}
	return mv.viewShard(kt)
}

// viewShard returns the snapshot of the Data Shard of the tenant kt, which
// holds the keys of the tenant in tables, or nil for a view of ShardViews
// whose shard is another: the view reads no key of the tenant.
func (mv *MultiView) viewShard(kt keyspace.Tenant) (*shardSnap, error) {
	sn, err := mv.tenantShard(kt)
	if err != nil || mv.only == nil || sn == mv.only {
		return sn, err
	}
	return nil, nil
}

// Get returns the value at key, routing in O(1) to the single owning shard.
func (mv *MultiView) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return mv.get(key)
}

func (mv *MultiView) get(key []byte) (value []byte, found bool, err error) {
	if err := mv.acct.Check(); err != nil {
		return nil, false, err
	}
	sn, err := mv.shardForKey(key)
	if err != nil || sn == nil {
		return nil, false, err
	}
	err = sn.read(func(v View) error {
		value, found, err = v.Get(key)
		return err
	})
	return value, found, err
}

func (mv *MultiView) Lookup(key []byte) ([]byte, bool, error) { return mv.get(key) }

func (mv *MultiView) Catalog() catalog.Reader { return mv.catalog.Reader(mv.metaGet) }

func (mv *MultiView) SnapshotCatalog() catalog.Reader { return mv.Catalog() }

func (mv *MultiView) Tenant() tenant.Key { return mv.acct.Request().Tenant() }
func (mv *MultiView) Time() time.Time    { return mv.taken }

// StreamEvent returns the bytes of the event at the position pos of the
// Stream of key, a key of an index of the Stream, from the snapshot of the
// shard of key: the Data Shard of its tenant, or Shard 0 for an event with
// no tenant.
func (mv *MultiView) StreamEvent(key []byte, pos uint64) ([]byte, error) {
	if err := mv.acct.Check(); err != nil {
		return nil, err
	}
	id, _, _, err := streamkey.DecodeStreamEventPrefix(key)
	if err != nil {
		return nil, err
	}
	sn, err := mv.streamShardForKey(keys.StreamEvent, key)
	if err != nil {
		return nil, err
	}
	var data []byte
	err = sn.read(func(v View) error {
		var err error
		data, err = v.StreamEvent(logentry.StreamID(id), pos)
		return err
	})
	return data, err
}

// StreamEventAt returns the bytes of the event at the position pos of the
// Stream streamID, from the snapshot of the shard of key: the Data Shard of
// the tenant of key, a key of the state of a Consumer or of the events of a
// Stream, or Shard 0 for a key with no tenant.
func (mv *MultiView) StreamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error) {
	if err := mv.acct.Check(); err != nil {
		return nil, err
	}
	var kt keyspace.Tenant
	var err error
	switch kind, _ := keys.KindOf(key); kind {
	case keys.ConsumerState:
		_, kt, _, err = consumerkey.DecodeConsumerStatePrefix(key)
	default:
		_, kt, _, err = streamkey.DecodeStreamEventPrefix(key)
	}
	if err != nil {
		return nil, err
	}
	sn := mv.global
	if kt.HasTenant() {
		if sn, err = mv.tenantShard(kt); err != nil {
			return nil, err
		}
	}
	if sn == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the events with no tenant", mv.router.Global().ID())
	}
	var data []byte
	err = sn.read(func(v View) error {
		var err error
		data, err = v.StreamEvent(streamID, pos)
		return err
	})
	return data, err
}
