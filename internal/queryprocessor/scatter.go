package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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

// Shard is a single shard (Meta, Shard 0, or a tenant Data Shard) as the
// Query Processor reads snapshots from it and accounts in-flight slots on it.
type Shard interface {
	// ID returns the canonical shard ID ("meta", "global", or "shard_1"..).
	ID() string
	// Storage returns the State Machine view source of this shard.
	Storage() Storage
	// Journal returns the Journal of this shard.
	Journal() Journal
	// LeaderTime returns the current leader time on this shard.
	LeaderTime() time.Time
	// BeginInFlight acquires one in-flight query/transaction slot on this
	// shard, returning a release function to call when done.
	BeginInFlight() (release func(), err error)
}

// ShardProcessor is an optional interface implemented by Shards that own
// an independent per-shard Processor for direct batch, interactive, and
// single-tenant query execution.
type ShardProcessor interface {
	Shard
	Processor() *Processor
}

// ShardRouter routes shard lookups and catalog catch-up across Meta, Shard 0,
// and tenant Data Shards.
type ShardRouter interface {
	// Meta returns the Meta shard holding the catalog, auth, and ShardMap.
	Meta() Shard
	// Global returns the Global Shard ("global") holding shared untenantable tables.
	Global() Shard
	// DataShards returns all tenant Data Shards ("shard_1".."shard_8").
	DataShards() []Shard
	// ShardForTenant returns the Data Shard that owns the tenant ID tenantID
	// of the tenant type typeID.
	ShardForTenant(typeID uint64, tenantID string) (Shard, error)
	// MetaCatalogVersion returns Meta's current committed catalog version.
	MetaCatalogVersion(ctx context.Context) (logentry.LSN, error)
	// CatchUpCatalog validates minVersion against Meta's committed catalog
	// version (returning INVALID_VALUE if minVersion is greater) and ensures
	// the named shards have caught up to at least minVersion.
	CatchUpCatalog(ctx context.Context, minVersion logentry.LSN, shardIDs ...string) error
}

// singleShard is the default 1-shard adapter backing Processor when Config.Router
// is nil.
type singleShard struct {
	reader *reader
}

func (s singleShard) ID() string                     { return shardmap.GlobalID }
func (s singleShard) Storage() Storage               { return s.reader.storage }
func (s singleShard) Journal() Journal               { return s.reader.journal }
func (s singleShard) LeaderTime() time.Time          { return s.reader.now() }
func (s singleShard) BeginInFlight() (func(), error) { return func() {}, nil }

type singleShardRouter struct {
	shard singleShard
}

func (r singleShardRouter) Meta() Shard                                  { return r.shard }
func (r singleShardRouter) Global() Shard                                { return r.shard }
func (r singleShardRouter) DataShards() []Shard                          { return []Shard{r.shard} }
func (r singleShardRouter) ShardForTenant(uint64, string) (Shard, error) { return r.shard, nil }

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
		return 0, stateStopped()
	}
	ver := v.CatalogVersion()
	if cerr := v.Close(); cerr != nil {
		return 0, cerr
	}
	return ver, nil
}

func (r singleShardRouter) CatchUpCatalog(ctx context.Context, minVersion logentry.LSN, _ ...string) error {
	committed, err := r.MetaCatalogVersion(ctx)
	if err != nil {
		return err
	}
	if minVersion > committed {
		return futureCatalogVersionError(minVersion, committed)
	}
	return nil
}

func futureCatalogVersionError(requested, committed logentry.LSN) error {
	return dberr.New(reasons.InvalidValue, fmt.Sprintf("the requested x-osmia-min-catalog-version %d exceeds the committed catalog version %d", requested, committed))
}

func (p *Processor) catchUpCatalog(ctx context.Context, shardIDs ...string) error {
	minVer, set := minCatalogVersion(ctx)
	if !set && !p.multiShard {
		return nil
	}
	if !set && len(shardIDs) == 1 && shardIDs[0] == shardmap.MetaID {
		return nil
	}
	return p.router.CatchUpCatalog(ctx, minVer, shardIDs...)
}

// queryScope is the mode of a Query, which decides the shards that it reads.
type queryScope int

const (
	// scopeTenant is a Query with a tenant: it reads the Data Shard of the
	// tenant, and the SHARED tables.
	scopeTenant queryScope = iota
	// scopeGlobal is a Query without a tenant and without CROSS TENANT: it
	// reads the tables, the Streams, and the DLQs of the Global Shard alone.
	// A view of the namespace system of totals reads every Data Shard too,
	// and a Query that reads only views of the catalog or of the node opens
	// no Data Shard.
	scopeGlobal
	// scopeCross is a CROSS TENANT query: it reads every Data Shard, and the
	// SHARED tables from the projection of the node.
	scopeCross
)

// crossTenant reports whether the statement s is a CROSS TENANT query, or
// an EXPLAIN of one.
func crossTenant(s syntax.Statement) bool {
	if e, ok := s.(*syntax.Explain); ok {
		s = e.Statement
	}
	q, ok := s.(*syntax.Query)
	return ok && q.CrossTenant
}

// shardNeeds describes which shard groups a bound query plan accesses:
// the Data Shards, for the rows and the events of the tenants, and the
// shard of the tables without a tenant column.
type shardNeeds struct {
	global     bool
	dataShards bool
	// allShards is true when the plan reads a view of the namespace system
	// of totals, which sums the Global Shard and every Tenant Shard.
	allShards bool
	// globalShard is true when the plan reads the rows without a tenant of
	// a view of the namespace system, which are on the Global Shard, also
	// in a CROSS TENANT query.
	globalShard bool
	// catalogOnly is true when the plan reads views of the namespace system
	// that read no shard, and nothing else, or is an EXPLAIN: it opens no
	// Data Shard.
	catalogOnly bool
}

// planNeeds returns the shards that the plan p reads. An EXPLAIN reads the
// catalog alone: it shows the reads of its statement, and runs none of them.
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
	if len(plan.StreamScans(p)) > 0 {
		needs.dataShards = true
	}
	views, shardViews := 0, 0
	seen := map[plan.Node]bool{}
	var walk func(n plan.Node)
	walk = func(n plan.Node) {
		if n == nil || seen[n] {
			return
		}
		seen[n] = true
		switch n := n.(type) {
		case *plan.SystemView:
			views++
			if viewNeeds(n, &needs) {
				shardViews++
			}
		case *plan.DeadLetterScan, *plan.UnsettledScan:
			needs.dataShards = true
		}
		for _, in := range n.Inputs() {
			walk(in)
		}
	}
	if sel, ok := p.(*plan.Select); ok {
		for _, r := range sel.Runs() {
			walk(r.Root)
		}
	}
	for _, sub := range plan.Subqueries(p) {
		walk(sub)
	}
	needs.catalogOnly = views > 0 && shardViews == 0 && !needs.global && !needs.dataShards
	return needs
}

// viewNeeds adds to needs the shards that the view n reads in its mode, as
// catalog.SystemViewSpecOf gives its source. It reports whether the view
// reads a shard.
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

// sharedTables returns the object IDs of the tables without a tenant column
// that the plan p reads, each once.
func sharedTables(p plan.Plan) []uint64 {
	var ids []uint64
	add := func(t *catalog.Table) {
		if !t.HasTenant() && !slices.Contains(ids, uint64(t.ID)) {
			ids = append(ids, uint64(t.ID))
		}
	}
	for _, s := range plan.Scans(p) {
		add(s.Table.Def)
	}
	for _, path := range plan.Paths(p) {
		add(path.Target.Def)
	}
	return ids
}

// shardSnap holds the open linearizable snapshot of a single shard inside
// MultiView. Each shardSnap has its own mutex so scans across different shards
// run concurrently without blocking one another.
type shardSnap struct {
	// shard is the shard of the snapshot, or nil for the snapshot of the
	// projection of the SHARED tables.
	shard Shard
	// id names the snapshot in the errors, and now gives the leader time
	// that its hold counts in.
	id   string
	now  func() time.Time
	view View
	// lsn is the LSN of view, which stays after an expiry closed view.
	lsn             logentry.LSN
	taken           time.Time
	releaseInFlight func()

	mu       sync.Mutex
	closed   bool
	err      error
	closeErr error
	cursors  []*shardCursorEntry
}

type shardCursorEntry struct {
	c      txn.Cursor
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
	byID  map[string]*shardSnap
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
	tableType map[catalog.ObjectID]uint64

	acct *account.Transaction

	// shardEntries holds the entries of the snapshots of the other shards
	// in the registries of their Processors, so that the end of a term of
	// one of them ends mv.
	shardEntries []shardEntry

	expMu      sync.Mutex
	expiredErr error
	writeMu    sync.Mutex
	writeErr   error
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
			byID:      map[string]*shardSnap{metaSnap.id: metaSnap},
			all:       []*shardSnap{metaSnap},
			taken:     metaSnap.taken,
			snapshots: p.snapshots,
			catalog:   catVer,
			catalogs:  p.catalogs,
			tableType: map[catalog.ObjectID]uint64{},
			cross:     scope == scopeCross,
		}
		mv.acct = req.Transaction(mv.checkExpired)

		bindTx := &metaBindView{mv: mv}
		pl, values, err := prepare(bindTx, parsed, params, true, true, page.Size > 0)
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
			ids := make([]string, 0, len(targetShards)+1)
			for _, sh := range targetShards {
				ids = append(ids, sh.ID())
			}
			if shared {
				ids = append(ids, shardmap.GlobalID)
			}
			if len(ids) == 0 {
				ids = []string{shardmap.MetaID}
			}
			if err := p.router.CatchUpCatalog(ctx, minVer, ids...); err != nil {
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
			mv.tableType[s.Table.Def.ID] = s.Table.Def.TenantTypeID()
		}
		for _, path := range plan.Paths(pl) {
			mv.tableType[path.Target.Def.ID] = path.Target.Def.TenantTypeID()
		}

		mv.snapEntry = p.snapshots.add(metaSnap.lsn, metaSnap.taken)
		p.snapshots.watch(mv.snapEntry, holderQuery, mv.expire)
		mv.watchShards()

		st, err := p.statement(mv.acct)
		var tokens exec.PageTokens
		if err == nil {
			tokens, err = exec.StreamPage(mv, st, pl, values, p.lead, page, out)
		}
		if werr := mv.wrote(); err == nil {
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
func (p *Processor) openCrossShards(ctx context.Context, shards []Shard, tables []uint64, catVer logentry.LSN) (*shardSnap, []*shardSnap, error) {
	reads := make([]commitrequest.Range, 0, 4*len(tables))
	for _, id := range tables {
		for _, sp := range []keyspace.Span{keyspace.TableRowGroupSpan(id), keyspace.IndexEntryGroupSpan(id), keyspace.UniqueEntryGroupSpan(id), keyspace.RowIdMapGroupSpan(id)} {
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

// metaBindView is a minimal statementTx used during bind/plan over Meta before
// data shard snapshots are opened.
type metaBindView struct {
	mv *MultiView
}

func (b *metaBindView) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return b.mv.metaGet(key)
}
func (b *metaBindView) Lookup(key []byte) ([]byte, bool, error) { return b.mv.metaGet(key) }
func (b *metaBindView) Catalog() catalog.Reader                 { return b.mv.Catalog() }
func (b *metaBindView) SnapshotCatalog() catalog.Reader         { return b.mv.Catalog() }
func (b *metaBindView) Tenant() tenant.Key                      { return b.mv.Tenant() }
func (b *metaBindView) Time() time.Time                         { return b.mv.Time() }
func (b *metaBindView) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return b.mv.scanSingle(b.mv.meta, lower, upper, fn)
}
func (b *metaBindView) ScanReverse(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return b.mv.scanSingleReverse(b.mv.meta, lower, upper, fn)
}
func (b *metaBindView) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return b.Scan(nil, lower, upper, fn)
}
func (b *metaBindView) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return b.ScanReverse(nil, lower, upper, fn)
}
func (b *metaBindView) RecordReadRange(catalog.ReadSource, []byte, []byte) error { return nil }
func (b *metaBindView) RecordReadKey(catalog.ReadSource, []byte) error           { return nil }
func (b *metaBindView) Cursor() (txn.ReadCursor, error)                          { return b.mv.Cursor() }
func (b *metaBindView) Put([]byte, []byte)                                       { b.mv.wroteOnce() }
func (b *metaBindView) Delete([]byte)                                            { b.mv.wroteOnce() }
func (b *metaBindView) PutRow([]byte, []byte, txn.Rows)                          { b.mv.wroteOnce() }
func (b *metaBindView) DeleteRow([]byte, txn.Rows)                               { b.mv.wroteOnce() }
func (b *metaBindView) DeleteRange([]byte, []byte)                               { b.mv.wroteOnce() }
func (b *metaBindView) DeleteRanges(txn.Ranges) error                            { b.mv.wroteOnce(); return b.mv.wrote() }
func (b *metaBindView) Wrote([]byte) bool                                        { return false }
func (b *metaBindView) Require(txn.Precondition)                                 { b.mv.wroteOnce() }
func (b *metaBindView) Truncated(*catalog.Table, tenant.Key)                     { b.mv.wroteOnce() }
func (b *metaBindView) HasTruncated(catalog.ObjectID, tenant.Key) bool           { return false }
func (b *metaBindView) CatalogBytes() (int64, error)                             { b.mv.wroteOnce(); return 0, b.mv.wrote() }
func (b *metaBindView) TenantTypes() (int, error)                                { b.mv.wroteOnce(); return 0, b.mv.wrote() }

// PutOnCommit does not write, as Put does not.
func (b *metaBindView) PutOnCommit([]byte, []byte, func(time.Time) ([]byte, error)) {
	b.mv.wroteOnce()
}
func (b *metaBindView) NewObjectID() (catalog.ObjectID, error) {
	b.mv.wroteOnce()
	return 0, b.mv.wrote()
}
func (b *metaBindView) TakeNumber(commitrequest.Mark, uint64) (uint64, error) {
	b.mv.wroteOnce()
	return 0, b.mv.wrote()
}
func (b *metaBindView) RaiseCounter(commitrequest.Mark, uint64, uint64) error {
	b.mv.wroteOnce()
	return b.mv.wrote()
}
func (b *metaBindView) Inserted(*catalog.Table, []types.Value) { b.mv.wroteOnce() }
func (b *metaBindView) LastInserted(catalog.ObjectID) (*catalog.Table, []types.Value, bool) {
	return nil, nil, false
}
func (b *metaBindView) UseTable(catalog.ObjectID, string, string)                {}
func (b *metaBindView) UseType(catalog.ObjectID, string, string)                 {}
func (b *metaBindView) UseLink(catalog.ObjectID, catalog.LinkID, string, string) {}
func (b *metaBindView) DeferDDLCheck(func(catalog.Reader) error)                 {}
func (b *metaBindView) UseColumns(*catalog.Table, string, string, txn.ColumnUse) {
}
func (b *metaBindView) UseEventColumns(catalog.ObjectID, *catalog.EventSchema, string, string, txn.ColumnUse) {
}
func (b *metaBindView) UseStream(catalog.ObjectID, string, string)   {}
func (b *metaBindView) UseQueue(catalog.ObjectID, string, string)    {}
func (b *metaBindView) UseSchedule(catalog.ObjectID, string, string) {}
func (b *metaBindView) StreamEvent([]byte, uint64) ([]byte, error) {
	return nil, errors.New("the bind of a query reads no event")
}
func (b *metaBindView) StreamEventAt(logentry.StreamID, []byte, uint64) ([]byte, error) {
	return nil, errors.New("the bind of a query reads no event")
}
func (b *metaBindView) Emit(catalog.ObjectID, string, string, logentry.StreamEvent, commitrequest.Schedule, int) (txn.Emitted, error) {
	b.mv.wroteOnce()
	return txn.Emitted{}, b.mv.wrote()
}
func (b *metaBindView) Trigger(catalog.ObjectID, string, logentry.StreamEvent, bool, int) (txn.Emitted, error) {
	b.mv.wroteOnce()
	return txn.Emitted{}, b.mv.wrote()
}
func (b *metaBindView) NameReceipt(keyspace.Receipt) error {
	b.mv.wroteOnce()
	return b.mv.wrote()
}
func (b *metaBindView) Cancel(keyspace.Receipt) error {
	b.mv.wroteOnce()
	return b.mv.wrote()
}
func (b *metaBindView) CancelNamed(catalog.ObjectID, string, string, keyspace.Tenant, string) (bool, error) {
	b.mv.wroteOnce()
	return false, b.mv.wrote()
}
func (b *metaBindView) Settle(commitrequest.ConsumerSettle) error {
	b.mv.wroteOnce()
	return b.mv.wrote()
}
func (b *metaBindView) TakeDeadLetters(txn.DeadLetterOwner, bool) (*txn.DeadLetterTake, error) {
	b.mv.wroteOnce()
	return nil, b.mv.wrote()
}
func (b *metaBindView) InsertDeadLetter(txn.DeadLetterOwner, commitrequest.ConsumerInsertDLQ) (int, error) {
	b.mv.wroteOnce()
	return 0, b.mv.wrote()
}
func (b *metaBindView) Seek(commitrequest.ConsumerSeek, string) error {
	b.mv.wroteOnce()
	return b.mv.wrote()
}
func (b *metaBindView) Emits() int                                          { return 0 }
func (b *metaBindView) TruncateStream(catalog.ObjectID, string, tenant.Key) { b.mv.wroteOnce() }
func (b *metaBindView) TruncateQueue(catalog.ObjectID, string, tenant.Key)  { b.mv.wroteOnce() }
func (b *metaBindView) PurgeStreams(tenant.Key)                             { b.mv.wroteOnce() }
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
func (mv *MultiView) tenantType(id catalog.ObjectID) (uint64, error) {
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
	mv.tableType[id] = t.TenantTypeID()
	return t.TenantTypeID(), nil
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

// singleTenantRange checks whether [lower, upper) falls strictly within one
// tenant's span of a TENANT KEY table of the tenant type typeID or of a
// Stream, returning that tenant in O(1). typeID is 0 for the keys of a
// Stream, which hold their tenant type.
func singleTenantRange(k keys.Kind, lower, upper []byte, typeID uint64) (keyspace.Tenant, bool) {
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
		var tableID uint64
		tableID, kt, _, err = keyspace.DecodeTableRowPrefix(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.TableRowSpan(tableID, kt.Scope())
		}
	case keys.IndexEntry:
		var tableID, indexID uint64
		tableID, indexID, kt, _, err = keyspace.DecodeIndexEntryPrefix(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.IndexEntrySpan(tableID, indexID, kt.Scope())
		}
	case keys.UniqueEntry:
		var tableID, constraintID uint64
		tableID, constraintID, kt, _, err = keyspace.DecodeUniqueEntryPrefix(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.UniqueEntrySpan(tableID, constraintID, kt.Scope())
		}
	case keys.AutoIncrement:
		var tableID, colID uint64
		tableID, colID, kt, err = keyspace.DecodeAutoIncrementKey(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.AutoIncrementSpan(tableID, colID, kt.Scope())
		}
	case keys.RowIdCounter:
		var tableID uint64
		tableID, kt, err = keyspace.DecodeRowIdCounterKey(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.RowIdCounterSpan(tableID, kt.Scope())
		}
	case keys.RowIdMap:
		var tableID uint64
		tableID, kt, _, err = keyspace.DecodeRowIdMapPrefix(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.RowIdMapSpan(tableID, kt.Scope())
		}
	case keys.ColumnarWatermark:
		var tableID uint64
		tableID, kt, err = keyspace.DecodeColumnarWatermarkKey(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.ColumnarWatermarkSpan(tableID, kt.Scope())
		}
	case keys.ColumnarMark:
		var tableID uint64
		tableID, kt, _, err = keyspace.DecodeColumnarMarkPrefix(lower, typeID)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.ColumnarMarkSpan(tableID, kt.Scope())
		}
	case keys.StreamEvent:
		var streamID uint64
		streamID, kt, _, err = keyspace.DecodeStreamEventPrefix(lower)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.StreamEventSpan(streamID, kt.Scope())
		}
	case keys.ConsumerState:
		var consumerID uint64
		consumerID, kt, _, err = keyspace.DecodeConsumerStatePrefix(lower)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.ConsumerStateSpan(consumerID, kt.Scope())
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
	streamID, kt, _, err := keyspace.DecodeStreamEventPrefix(lower)
	if err != nil || kt.HasTenant() {
		return false
	}
	span, err := keyspace.StreamEventSpan(streamID, kt.Scope())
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
	consumerID, kt, _, err := keyspace.DecodeConsumerStatePrefix(lower)
	if err != nil || kt.HasTenant() {
		return false
	}
	span, err := keyspace.ConsumerTenantStateSpan(consumerID, kt)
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
	sh, err := mv.router.ShardForTenant(kt.TypeID(), id)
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
		_, kt, _, err = keyspace.DecodeConsumerStatePrefix(key)
	default:
		_, kt, _, err = keyspace.DecodeStreamEventPrefix(key)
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
	if !isTableDataKind(kind) {
		if mv.global != nil {
			return mv.global, nil
		}
		return mv.meta, nil
	}
	_, tableID, ok := keyspace.GroupID(key)
	if !ok {
		return nil, fmt.Errorf("cannot route malformed key of kind %s", kind.Name())
	}
	typ, err := mv.tenantType(catalog.ObjectID(tableID))
	if err != nil {
		return nil, err
	}
	if typ == 0 {
		if mv.shared == nil {
			return nil, fmt.Errorf("no snapshot was opened for the table %d without a tenant column", tableID)
		}
		return mv.shared, nil
	}
	var kt keyspace.Tenant
	switch kind {
	case keys.TableRow:
		_, kt, _, err = keyspace.DecodeTableRowPrefix(key, typ)
	case keys.IndexEntry:
		_, _, kt, _, err = keyspace.DecodeIndexEntryPrefix(key, typ)
	case keys.UniqueEntry:
		_, _, kt, _, err = keyspace.DecodeUniqueEntryPrefix(key, typ)
	case keys.AutoIncrement:
		_, _, kt, err = keyspace.DecodeAutoIncrementKey(key, typ)
	case keys.RowIdCounter:
		_, kt, err = keyspace.DecodeRowIdCounterKey(key, typ)
	case keys.RowIdMap:
		_, kt, _, err = keyspace.DecodeRowIdMapKey(key, typ)
	case keys.ColumnarWatermark:
		_, kt, err = keyspace.DecodeColumnarWatermarkKey(key, typ)
	case keys.ColumnarMark:
		_, kt, _, err = keyspace.DecodeColumnarMarkKey(key, typ)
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

// ColumnarView returns the columnar projection of the snapshot that holds
// the rows of the tenant kt of the table tableID, or nil when the snapshot
// has none, or mv reads no row of the tenant.
func (mv *MultiView) ColumnarView(tableID uint64, kt keyspace.Tenant) (txn.ColumnarView, error) {
	sn := mv.shared
	if kt.HasTenant() {
		var err error
		if sn, err = mv.viewShard(kt); err != nil {
			return nil, err
		}
	}
	if sn == nil {
		return nil, nil
	}
	var has bool
	if err := sn.read(func(v View) error {
		_, has = v.(txn.ColumnarView)
		return nil
	}); err != nil || !has {
		return nil, err
	}
	return viewColumnar{read: sn.read}, nil
}

// Projected reports whether the projection of a snapshot of mv that holds
// rows of the table tableID holds a file of the table.
func (mv *MultiView) Projected(tableID uint64) (bool, error) {
	snaps := mv.dataShards
	if mv.only != nil {
		snaps = []*shardSnap{mv.only}
	}
	for _, sn := range append(slices.Clip(snaps), mv.shared) {
		if sn == nil {
			continue
		}
		found := false
		if err := sn.read(func(v View) error {
			if cv, ok := v.(txn.ColumnarView); ok {
				proj := cv.TableProjection(tableID)
				found = proj != nil && len(proj.Parts()) > 0
			}
			return nil
		}); err != nil {
			return false, err
		}
		if found {
			return true, nil
		}
	}
	return false, nil
}

// Written calls fn with no key: a MultiView writes nothing.
func (mv *MultiView) Written([]byte, []byte, func([]byte, bool) error) (bool, error) {
	return false, nil
}

// viewColumnar is the columnar projection of a view that read reads: the
// snapshot of a shard of a MultiView, or the view of a Query. Each of its
// reads runs under the lock of the view, as the reads of the keys do, so
// the end of the view does not release the files during a read.
type viewColumnar struct {
	read func(fn func(v View) error) error
}

func (s viewColumnar) TableProjection(tableID uint64) colpart.TableProjection {
	var out shardProjection
	if err := s.read(func(v View) error {
		p := v.(txn.ColumnarView).TableProjection(tableID)
		if p == nil {
			return nil
		}
		if f, ok := p.(txn.FailedProjection); ok {
			return f.Err
		}
		parts := p.Parts()
		out = make(shardProjection, len(parts))
		for i, pv := range parts {
			out[i] = shardPart{PartView: pv, read: s.read}
		}
		return nil
	}); err != nil {
		return txn.FailedProjection{Err: err}
	}
	if out == nil {
		return nil
	}
	return out
}

func (s viewColumnar) ColumnarWatermark(tableID uint64, tn keyspace.Tenant) (wm *internalv1.ColumnarWatermark, err error) {
	err = s.read(func(v View) error {
		wm, err = v.(txn.ColumnarView).ColumnarWatermark(tableID, tn)
		return err
	})
	return wm, err
}

func (s viewColumnar) ColumnarMarks(tableID uint64, tn keyspace.Tenant) (marks *bitmap.RoaringBitmap, err error) {
	err = s.read(func(v View) error {
		marks, err = v.(txn.ColumnarView).ColumnarMarks(tableID, tn)
		return err
	})
	return marks, err
}

// shardProjection is the files of a table of a viewColumnar.
type shardProjection []colpart.PartView

func (p shardProjection) Parts() []colpart.PartView { return p }

// shardPart is a file of a viewColumnar, whose reads run under the lock of
// the view.
type shardPart struct {
	colpart.PartView
	read func(fn func(v View) error) error
}

func (p shardPart) RowGroup(rg int) (r colpart.RowGroupReader, err error) {
	err = p.read(func(View) error {
		r, err = p.PartView.RowGroup(rg)
		return err
	})
	if err != nil {
		return nil, err
	}
	return shardRowGroup{RowGroupReader: r, read: p.read}, nil
}

// shardRowGroup is a Row Group of a file of a viewColumnar.
type shardRowGroup struct {
	colpart.RowGroupReader
	read func(fn func(v View) error) error
}

func (r shardRowGroup) Read(dst *colpart.ColBatch, start, n int, cols []uint64) error {
	return r.read(func(View) error { return r.RowGroupReader.Read(dst, start, n, cols) })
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

func (mv *MultiView) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.Scan(nil, lower, upper, fn)
}

func (mv *MultiView) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.ScanReverse(nil, lower, upper, fn)
}

func (mv *MultiView) RecordReadRange(catalog.ReadSource, []byte, []byte) error { return nil }

func (mv *MultiView) RecordReadKey(catalog.ReadSource, []byte) error { return nil }

func (mv *MultiView) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.scanWith(lower, upper, fn, func(sn *shardSnap) (scanner, error) {
		return sn.view, nil
	})
}

func (mv *MultiView) ScanReverse(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.scanReverseWith(lower, upper, fn, func(sn *shardSnap) (reverseScanner, error) {
		return sn.view, nil
	})
}

func (mv *MultiView) scanWith(lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (scanner, error)) error {
	if err := mv.acct.Check(); err != nil {
		return err
	}
	kind, ok := keys.KindOf(lower)
	if !ok || isMetaKind(kind) {
		return mv.scanSingleWith(mv.meta, lower, upper, fn, getScanner)
	}
	if isStreamKind(kind) {
		shards, err := mv.streamShards(kind, lower, upper)
		if err != nil {
			return err
		}
		return mv.scanMerged(shards, lower, upper, fn, getScanner)
	}
	if !isTableDataKind(kind) {
		if mv.global != nil {
			return mv.scanSingleWith(mv.global, lower, upper, fn, getScanner)
		}
		return mv.scanSingleWith(mv.meta, lower, upper, fn, getScanner)
	}
	_, tableID, ok := keyspace.GroupID(lower)
	if !ok {
		return fmt.Errorf("cannot route scan range for kind %s", kind.Name())
	}
	typ, err := mv.tenantType(catalog.ObjectID(tableID))
	if err != nil {
		return err
	}
	if typ == 0 {
		if mv.shared == nil {
			return fmt.Errorf("no snapshot was opened for the table %d without a tenant column", tableID)
		}
		return mv.scanSingleWith(mv.shared, lower, upper, fn, getScanner)
	}
	if kt, single := singleTenantRange(kind, lower, upper, typ); single {
		sn, err := mv.viewShard(kt)
		if err != nil || sn == nil {
			return err
		}
		return mv.scanSingleWith(sn, lower, upper, fn, getScanner)
	}
	return mv.scanMerged(mv.dataShards, lower, upper, fn, getScanner)
}

func (mv *MultiView) scanSingle(sn *shardSnap, lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.scanSingleWith(sn, lower, upper, fn, func(s *shardSnap) (scanner, error) {
		return s.view, nil
	})
}

func (mv *MultiView) scanSingleReverse(sn *shardSnap, lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.scanSingleReverseWith(sn, lower, upper, fn, func(s *shardSnap) (reverseScanner, error) {
		return s.view, nil
	})
}

func (mv *MultiView) scanReverseWith(lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (reverseScanner, error)) error {
	if err := mv.acct.Check(); err != nil {
		return err
	}
	kind, ok := keys.KindOf(lower)
	if !ok || isMetaKind(kind) {
		return mv.scanSingleReverseWith(mv.meta, lower, upper, fn, getScanner)
	}
	if isStreamKind(kind) {
		shards, err := mv.streamShards(kind, lower, upper)
		if err != nil {
			return err
		}
		if len(shards) != 1 {
			return fmt.Errorf("reverse scan across %d shards is unsupported", len(shards))
		}
		return mv.scanSingleReverseWith(shards[0], lower, upper, fn, getScanner)
	}
	if !isTableDataKind(kind) {
		if mv.global != nil {
			return mv.scanSingleReverseWith(mv.global, lower, upper, fn, getScanner)
		}
		return mv.scanSingleReverseWith(mv.meta, lower, upper, fn, getScanner)
	}
	_, tableID, ok := keyspace.GroupID(lower)
	if !ok {
		return fmt.Errorf("cannot route reverse scan range for kind %s", kind.Name())
	}
	typ, err := mv.tenantType(catalog.ObjectID(tableID))
	if err != nil {
		return err
	}
	if typ == 0 {
		if mv.shared == nil {
			return fmt.Errorf("no snapshot was opened for the table %d without a tenant column", tableID)
		}
		return mv.scanSingleReverseWith(mv.shared, lower, upper, fn, getScanner)
	}
	if kt, single := singleTenantRange(kind, lower, upper, typ); single {
		sn, err := mv.viewShard(kt)
		if err != nil || sn == nil {
			return err
		}
		return mv.scanSingleReverseWith(sn, lower, upper, fn, getScanner)
	}
	if len(mv.dataShards) == 1 {
		return mv.scanSingleReverseWith(mv.dataShards[0], lower, upper, fn, getScanner)
	}
	return fmt.Errorf("reverse scan across %d data shards is unsupported", len(mv.dataShards))
}

func (mv *MultiView) scanSingleReverseWith(sn *shardSnap, lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (reverseScanner, error)) error {
	for {
		if err := mv.acct.Check(); err != nil {
			return err
		}
		chunk, more, err := scanReverseChunkFromSnap(mv.ctx, sn, lower, upper, getScanner)
		if err != nil {
			return err
		}
		var lastKey []byte
		start := 0
		for i := 0; i < len(chunk.ends); i += 2 {
			key := chunk.buf[start:chunk.ends[i]:chunk.ends[i]]
			val := chunk.buf[chunk.ends[i]:chunk.ends[i+1]:chunk.ends[i+1]]
			start = chunk.ends[i+1]
			lastKey = key
			if err := fn(key, val); err != nil {
				return err
			}
		}
		if !more {
			return nil
		}
		upper = lastKey
	}
}

func scanReverseChunkFromSnap(ctx context.Context, sn *shardSnap, lower, upper []byte, getScanner func(*shardSnap) (reverseScanner, error)) (scanChunk, bool, error) {
	var chunk scanChunk
	var more bool
	err := sn.read(func(View) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		sc, err := getScanner(sn)
		if err != nil {
			return err
		}
		err = sc.ScanReverse(lower, upper, func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if len(chunk.ends) > 0 && (len(chunk.ends) == 2*queryChunkKeys || len(chunk.buf)+len(key)+len(value) > queryChunkBytes) {
				more = true
				return errChunkFull
			}
			chunk.buf = append(chunk.buf, key...)
			chunk.ends = append(chunk.ends, len(chunk.buf))
			chunk.buf = append(chunk.buf, value...)
			chunk.ends = append(chunk.ends, len(chunk.buf))
			return nil
		})
		if errors.Is(err, errChunkFull) {
			return nil
		}
		return err
	})
	return chunk, more, err
}

func (mv *MultiView) scanSingleWith(sn *shardSnap, lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (scanner, error)) error {
	return emitChunks(mv.ctx, mv.acct.Check, sn, lower, upper, getScanner, fn)
}

func emitChunks(ctx context.Context, check func() error, sn *shardSnap, lower, upper []byte, getScanner func(*shardSnap) (scanner, error), fn func(key, value []byte) error) error {
	for {
		if check != nil {
			if err := check(); err != nil {
				return err
			}
		}
		chunk, err := scanChunkFromSnap(ctx, sn, lower, upper, false, getScanner)
		if err != nil {
			return err
		}
		start := 0
		for i := 0; i < len(chunk.ends); i += 2 {
			key := chunk.buf[start:chunk.ends[i]:chunk.ends[i]]
			val := chunk.buf[chunk.ends[i]:chunk.ends[i+1]:chunk.ends[i+1]]
			start = chunk.ends[i+1]
			if err := fn(key, val); err != nil {
				return err
			}
		}
		if chunk.next == nil {
			return nil
		}
		lower = chunk.next
	}
}

type scanChunk struct {
	buf  []byte
	ends []int
	next []byte
	lazy bool
	err  error
}

// scanChunkFromSnap reads up to queryChunkKeys keys and queryChunkBytes bytes
// from sn in [lower, upper). When deferLarge is true and the first key+value
// exceeds queryChunkBytes, only the key is buffered (chunk.lazy = true) so
// multi-shard merge heaps do not retain multiple large values simultaneously;
// the value is loaded on demand when that key reaches the head of the merge.
func scanChunkFromSnap(ctx context.Context, sn *shardSnap, lower, upper []byte, deferLarge bool, getScanner func(*shardSnap) (scanner, error)) (scanChunk, error) {
	var chunk scanChunk
	err := sn.read(func(View) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		sc, err := getScanner(sn)
		if err != nil {
			return err
		}
		err = sc.Scan(lower, upper, func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if len(chunk.ends) > 0 && (len(chunk.ends) == 2*queryChunkKeys || chunk.lazy || len(chunk.buf)+len(key)+len(value) > queryChunkBytes) {
				chunk.next = append([]byte(nil), key...)
				return errChunkFull
			}
			if deferLarge && len(key)+len(value) > queryChunkBytes {
				chunk.buf = append(chunk.buf, key...)
				chunk.ends = append(chunk.ends, len(chunk.buf), len(chunk.buf))
				chunk.lazy = true
				return nil
			}
			chunk.buf = append(chunk.buf, key...)
			chunk.ends = append(chunk.ends, len(chunk.buf))
			chunk.buf = append(chunk.buf, value...)
			chunk.ends = append(chunk.ends, len(chunk.buf))
			return nil
		})
		if errors.Is(err, errChunkFull) {
			return nil
		}
		return err
	})
	return chunk, err
}

// shardStream is one shard's cursor in the k-way key-ordered merge heap.
type shardStream struct {
	sn    *shardSnap
	chunk scanChunk
	idx   int
	start int
}

func (s *shardStream) key() []byte {
	return s.chunk.buf[s.start:s.chunk.ends[s.idx]:s.chunk.ends[s.idx]]
}

func (s *shardStream) value() []byte {
	return s.chunk.buf[s.chunk.ends[s.idx]:s.chunk.ends[s.idx+1]:s.chunk.ends[s.idx+1]]
}

func (s *shardStream) advance(ctx context.Context, upper []byte, getScanner func(*shardSnap) (scanner, error)) (bool, error) {
	s.start = s.chunk.ends[s.idx+1]
	s.idx += 2
	if s.idx < len(s.chunk.ends) {
		return true, nil
	}
	next := s.chunk.next
	s.chunk = scanChunk{}
	if next == nil {
		return false, nil
	}
	for next != nil {
		chunk, err := scanChunkFromSnap(ctx, s.sn, next, upper, true, getScanner)
		if err != nil {
			return false, err
		}
		if len(chunk.ends) > 0 {
			s.chunk, s.idx, s.start = chunk, 0, 0
			return true, nil
		}
		next = chunk.next
	}
	return false, nil
}

func siftDown(h []*shardStream, i int) {
	for {
		left := 2*i + 1
		if left >= len(h) {
			break
		}
		smallest := left
		if right := left + 1; right < len(h) && bytes.Compare(h[right].key(), h[left].key()) < 0 {
			smallest = right
		}
		if bytes.Compare(h[i].key(), h[smallest].key()) <= 0 {
			break
		}
		h[i], h[smallest] = h[smallest], h[i]
		i = smallest
	}
}

// scanMerged fetches the initial bounded chunk from each shard in parallel and
// merges results in exact key order via a binary min-heap in O(N log S),
// refilling each shard on demand so at most one chunk per shard is live and
// large values (> queryChunkBytes) are materialized only at the merge head.
func (mv *MultiView) scanMerged(shards []*shardSnap, lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (scanner, error)) error {
	if len(shards) == 0 {
		return nil
	}
	if len(shards) == 1 {
		return mv.scanSingleWith(shards[0], lower, upper, fn, getScanner)
	}

	scanCtx, cancelScan := context.WithCancel(mv.ctx)
	defer cancelScan()

	initChunks := make([]scanChunk, len(shards))
	background.ForkJoin(len(shards), func(i int) {
		chunk, err := scanChunkFromSnap(scanCtx, shards[i], lower, upper, true, getScanner)
		if err != nil {
			chunk.err = err
			cancelScan()
		}
		initChunks[i] = chunk
	})

	heap := make([]*shardStream, 0, len(shards))
	for i, chunk := range initChunks {
		if err := mv.acct.Check(); err != nil {
			return err
		}
		if chunk.err != nil {
			if aerr := mv.acct.Check(); aerr != nil {
				return aerr
			}
			return chunk.err
		}
		if len(chunk.ends) == 0 {
			continue
		}
		heap = append(heap, &shardStream{sn: shards[i], chunk: chunk})
	}
	for i := len(heap)/2 - 1; i >= 0; i-- {
		siftDown(heap, i)
	}

	for len(heap) > 0 {
		if err := mv.acct.Check(); err != nil {
			return err
		}
		top := heap[0]
		key := top.key()
		var val []byte
		if top.chunk.lazy {
			var found bool
			var gerr error
			if err := top.sn.read(func(v View) error {
				val, found, gerr = v.Get(key)
				return gerr
			}); err != nil {
				if aerr := mv.acct.Check(); aerr != nil {
					return aerr
				}
				return err
			}
			if !found {
				return fmt.Errorf("merged scan key disappeared from snapshot of shard %q", top.sn.id)
			}
		} else {
			val = top.value()
		}
		if err := fn(key, val); err != nil {
			if aerr := mv.acct.Check(); aerr != nil {
				return aerr
			}
			return err
		}
		ok, err := top.advance(scanCtx, upper, getScanner)
		if err != nil {
			if aerr := mv.acct.Check(); aerr != nil {
				return aerr
			}
			return err
		}
		if ok {
			siftDown(heap, 0)
		} else {
			last := len(heap) - 1
			heap[0] = heap[last]
			heap[last] = nil
			heap = heap[:last]
			if len(heap) > 0 {
				siftDown(heap, 0)
			}
		}
	}
	return nil
}

// Cursor returns a multi-shard ReadCursor that lazily opens per-shard cursors
// on demand and closes all of them on Close or snapshot expiry.
func (mv *MultiView) Cursor() (txn.ReadCursor, error) {
	if err := mv.acct.Check(); err != nil {
		return nil, err
	}
	return &multiCursor{mv: mv, entries: map[*shardSnap]*shardCursorEntry{}}, nil
}

type multiCursor struct {
	mv      *MultiView
	mu      sync.Mutex
	closed  bool
	entries map[*shardSnap]*shardCursorEntry
}

func (mc *multiCursor) scannerFor(sn *shardSnap) (scanner, error) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	if mc.closed {
		return nil, errQueryEnded
	}
	if entry, ok := mc.entries[sn]; ok {
		if entry.closed {
			return nil, sn.err
		}
		return entry.c, nil
	}
	if sn.closed {
		return nil, sn.err
	}
	vc, err := sn.view.Cursor()
	if err != nil {
		return nil, err
	}
	entry := &shardCursorEntry{c: vc}
	sn.cursors = append(sn.cursors, entry)
	mc.entries[sn] = entry
	return vc, nil
}

func (mc *multiCursor) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return mc.mv.scanWith(lower, upper, fn, mc.scannerFor)
}

func (mc *multiCursor) ScanReverse(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return mc.mv.scanReverseWith(lower, upper, fn, func(sn *shardSnap) (reverseScanner, error) {
		sc, err := mc.scannerFor(sn)
		if err != nil {
			return nil, err
		}
		return sc.(reverseScanner), nil
	})
}

func (mc *multiCursor) Close() error {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	if mc.closed {
		return nil
	}
	mc.closed = true
	var errs []error
	for sn, entry := range mc.entries {
		sn.mu.Lock()
		if !entry.closed && entry.c != nil {
			errs = append(errs, entry.c.Close())
			entry.closed = true
		}
		sn.mu.Unlock()
	}
	mc.entries = nil
	return errors.Join(errs...)
}

// SystemLookup scans the data keys of t across the owning shards ("global"
// for the tables without a tenant column, "shard_1".."shard_8" for TENANT
// KEY tables), or of the events of the Streams on every shard for a nil t,
// without recording conflict reads. The views of the namespace system that
// read every shard read through it: the views of totals of a Query without
// a tenant.
func (mv *MultiView) SystemLookup(t *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error {
	switch {
	case t == nil:
		if err := mv.lookupGlobal(lower, upper, fn); err != nil {
			return err
		}
		return mv.lookupDataShards(lower, upper, fn, mv.router.Global().ID())
	case !t.HasTenant():
		return mv.lookupGlobal(lower, upper, fn)
	}
	return mv.lookupDataShards(lower, upper, fn, "")
}

// lookupGlobal scans [lower, upper) on the Global Shard, as SystemLookup
// does.
func (mv *MultiView) lookupGlobal(lower, upper []byte, fn func(key, value []byte) error) error {
	if mv.global != nil {
		return mv.scanSingle(mv.global, lower, upper, fn)
	}
	return scanTempShard(mv.ctx, mv.acct, mv.router.Global(), lower, upper, fn)
}

// lookupDataShards scans [lower, upper) on each Data Shard but the shard
// skip, one after another, as SystemLookup does.
func (mv *MultiView) lookupDataShards(lower, upper []byte, fn func(key, value []byte) error, skip string) error {
	if len(mv.dataShards) == len(mv.router.DataShards()) {
		for _, sn := range mv.dataShards {
			if sn.id == skip {
				continue
			}
			if err := mv.scanSingle(sn, lower, upper, fn); err != nil {
				return err
			}
		}
		return nil
	}
	for _, sh := range mv.router.DataShards() {
		if sh.ID() == skip {
			continue
		}
		if sn, ok := mv.byID[sh.ID()]; ok {
			if err := mv.scanSingle(sn, lower, upper, fn); err != nil {
				return err
			}
			continue
		}
		if err := scanTempShard(mv.ctx, mv.acct, sh, lower, upper, fn); err != nil {
			return err
		}
	}
	return nil
}

func scanTempShard(ctx context.Context, acct *account.Transaction, sh Shard, lower, upper []byte, fn func(key, value []byte) error) error {
	var check func() error
	if acct != nil {
		check = acct.Check
		if err := check(); err != nil {
			return err
		}
	}
	sn, err := openTempShardSnapshot(ctx, sh)
	if err != nil {
		return err
	}
	defer sn.closeView(errQueryEnded)
	return emitChunks(ctx, check, sn, lower, upper, func(s *shardSnap) (scanner, error) {
		return s.view, nil
	}, fn)
}

func openTempShardSnapshot(ctx context.Context, sh Shard) (*shardSnap, error) {
	lsn, err := readLSN(ctx, sh.Journal())
	if err != nil {
		return nil, err
	}
	select {
	case <-sh.Storage().Wait(lsn):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if _, err := sh.Storage().Applied(); err != nil {
		return nil, stateStopped()
	}
	view, err := sh.Storage().View()
	if err != nil {
		return nil, stateStopped()
	}
	return &shardSnap{shard: sh, view: view, taken: sh.LeaderTime()}, nil
}

// systemLookup returns a sysview.LookupFunc for single-shard transactions and
// queries so system.tables aggregates table sizes across all relevant shards
// without recording conflict reads.
func (p *Processor) systemLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan) sysview.LookupFunc {
	localID := p.router.Global().ID()
	if id, ok := tn.Get(); ok {
		if sh, err := p.router.ShardForTenant(tn.TypeID(), id); err == nil {
			localID = sh.ID()
		}
	}
	return func(t *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error {
		var targets []Shard
		switch {
		case t == nil:
			targets = append([]Shard{p.router.Global()}, p.router.DataShards()...)
		case !t.HasTenant():
			targets = []Shard{p.router.Global()}
		default:
			targets = p.router.DataShards()
		}
		seen := map[string]bool{}
		for _, sh := range targets {
			if seen[sh.ID()] {
				continue
			}
			seen[sh.ID()] = true
			if sh.ID() == localID {
				if err := localLook(lower, upper, fn); err != nil {
					return err
				}
				continue
			}
			if err := scanTempShard(ctx, nil, sh, lower, upper, fn); err != nil {
				return err
			}
		}
		return nil
	}
}

func (mv *MultiView) Put([]byte, []byte)                     { mv.wroteOnce() }
func (mv *MultiView) Delete([]byte)                          { mv.wroteOnce() }
func (mv *MultiView) PutRow([]byte, []byte, txn.Rows)        { mv.wroteOnce() }
func (mv *MultiView) DeleteRow([]byte, txn.Rows)             { mv.wroteOnce() }
func (mv *MultiView) DeleteRange([]byte, []byte)             { mv.wroteOnce() }
func (mv *MultiView) DeleteRanges(txn.Ranges) error          { mv.wroteOnce(); return mv.wrote() }
func (mv *MultiView) CatalogBytes() (int64, error)           { mv.wroteOnce(); return 0, mv.wrote() }
func (mv *MultiView) TenantTypes() (int, error)              { mv.wroteOnce(); return 0, mv.wrote() }
func (mv *MultiView) Wrote([]byte) bool                      { return false }
func (mv *MultiView) NewObjectID() (catalog.ObjectID, error) { mv.wroteOnce(); return 0, mv.wrote() }
func (mv *MultiView) TakeNumber(commitrequest.Mark, uint64) (uint64, error) {
	mv.wroteOnce()
	return 0, mv.wrote()
}
func (mv *MultiView) RaiseCounter(commitrequest.Mark, uint64, uint64) error {
	mv.wroteOnce()
	return mv.wrote()
}
func (mv *MultiView) Inserted(*catalog.Table, []types.Value) { mv.wroteOnce() }
func (mv *MultiView) LastInserted(catalog.ObjectID) (*catalog.Table, []types.Value, bool) {
	return nil, nil, false
}
func (mv *MultiView) Require(txn.Precondition)             { mv.wroteOnce() }
func (mv *MultiView) Truncated(*catalog.Table, tenant.Key) { mv.wroteOnce() }
func (mv *MultiView) HasTruncated(catalog.ObjectID, tenant.Key) bool {
	return false
}
func (mv *MultiView) Tenant() tenant.Key                                       { return mv.acct.Request().Tenant() }
func (mv *MultiView) Time() time.Time                                          { return mv.taken }
func (mv *MultiView) UseTable(catalog.ObjectID, string, string)                {}
func (mv *MultiView) UseType(catalog.ObjectID, string, string)                 {}
func (mv *MultiView) UseLink(catalog.ObjectID, catalog.LinkID, string, string) {}
func (mv *MultiView) DeferDDLCheck(func(catalog.Reader) error)                 {}

// PutOnCommit does not write, as Put does not.
func (mv *MultiView) PutOnCommit([]byte, []byte, func(time.Time) ([]byte, error)) { mv.wroteOnce() }

// UseColumns records nothing: a query does not commit.
func (mv *MultiView) UseColumns(*catalog.Table, string, string, txn.ColumnUse) {
}

// UseEventColumns records nothing, as UseColumns.
func (mv *MultiView) UseEventColumns(catalog.ObjectID, *catalog.EventSchema, string, string, txn.ColumnUse) {
}
func (mv *MultiView) UseStream(catalog.ObjectID, string, string)   {}
func (mv *MultiView) UseQueue(catalog.ObjectID, string, string)    {}
func (mv *MultiView) UseSchedule(catalog.ObjectID, string, string) {}
func (mv *MultiView) Emit(catalog.ObjectID, string, string, logentry.StreamEvent, commitrequest.Schedule, int) (txn.Emitted, error) {
	mv.wroteOnce()
	return txn.Emitted{}, mv.wrote()
}
func (mv *MultiView) Trigger(catalog.ObjectID, string, logentry.StreamEvent, bool, int) (txn.Emitted, error) {
	mv.wroteOnce()
	return txn.Emitted{}, mv.wrote()
}
func (mv *MultiView) NameReceipt(keyspace.Receipt) error {
	mv.wroteOnce()
	return mv.wrote()
}
func (mv *MultiView) Cancel(keyspace.Receipt) error {
	mv.wroteOnce()
	return mv.wrote()
}
func (mv *MultiView) CancelNamed(catalog.ObjectID, string, string, keyspace.Tenant, string) (bool, error) {
	mv.wroteOnce()
	return false, mv.wrote()
}
func (mv *MultiView) Settle(commitrequest.ConsumerSettle) error {
	mv.wroteOnce()
	return mv.wrote()
}
func (mv *MultiView) TakeDeadLetters(txn.DeadLetterOwner, bool) (*txn.DeadLetterTake, error) {
	mv.wroteOnce()
	return nil, mv.wrote()
}
func (mv *MultiView) InsertDeadLetter(txn.DeadLetterOwner, commitrequest.ConsumerInsertDLQ) (int, error) {
	mv.wroteOnce()
	return 0, mv.wrote()
}
func (mv *MultiView) Seek(commitrequest.ConsumerSeek, string) error {
	mv.wroteOnce()
	return mv.wrote()
}
func (mv *MultiView) Emits() int                                          { return 0 }
func (mv *MultiView) TruncateStream(catalog.ObjectID, string, tenant.Key) { mv.wroteOnce() }
func (mv *MultiView) TruncateQueue(catalog.ObjectID, string, tenant.Key)  { mv.wroteOnce() }
func (mv *MultiView) PurgeStreams(tenant.Key)                             { mv.wroteOnce() }

// StreamEvent returns the bytes of the event at the position pos of the
// Stream of key, a key of an index of the Stream, from the snapshot of the
// shard of key: the Data Shard of its tenant, or Shard 0 for an event with
// no tenant.
func (mv *MultiView) StreamEvent(key []byte, pos uint64) ([]byte, error) {
	if err := mv.acct.Check(); err != nil {
		return nil, err
	}
	id, _, _, err := keyspace.DecodeStreamEventPrefix(key)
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
		_, kt, _, err = keyspace.DecodeConsumerStatePrefix(key)
	default:
		_, kt, _, err = keyspace.DecodeStreamEventPrefix(key)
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

func (mv *MultiView) wroteOnce() {
	mv.writeMu.Lock()
	defer mv.writeMu.Unlock()
	if mv.writeErr == nil {
		mv.writeErr = errors.New("the executor wrote in a query, and a query only reads")
	}
}

func (mv *MultiView) wrote() error {
	mv.writeMu.Lock()
	defer mv.writeMu.Unlock()
	return mv.writeErr
}
