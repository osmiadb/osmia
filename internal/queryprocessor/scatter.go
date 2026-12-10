package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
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
	// ID returns the canonical shard ID ("meta", "shard_0", or "shard_1"..).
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
	// Global returns Shard 0 ("shard_0") holding shared untenantable tables.
	Global() Shard
	// DataShards returns all tenant Data Shards ("shard_1".."shard_8").
	DataShards() []Shard
	// ShardForTenant returns the Data Shard that owns tenantID.
	ShardForTenant(tenantID string) (Shard, error)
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

func (r singleShardRouter) Meta() Shard                          { return r.shard }
func (r singleShardRouter) Global() Shard                        { return r.shard }
func (r singleShardRouter) DataShards() []Shard                  { return []Shard{r.shard} }
func (r singleShardRouter) ShardForTenant(string) (Shard, error) { return r.shard, nil }

func (r singleShardRouter) MetaCatalogVersion(ctx context.Context) (logentry.LSN, error) {
	if err := r.shard.reader.waitApplied(ctx, r.shard.reader.journal.CommittedLSN()); err != nil {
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

// shardNeeds describes which shard groups a bound query plan accesses.
type shardNeeds struct {
	global     bool
	dataShards bool
}

func planNeeds(p plan.Plan) shardNeeds {
	if _, ok := p.(*plan.Explain); ok {
		return shardNeeds{}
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
	for _, s := range plan.StreamScans(p) {
		switch {
		case !s.Stream.Every:
			// A read of one tenant reads the Data Shard of the tenant.
			needs.dataShards = true
		case s.Pinned && s.TenantNull:
			needs.global = true
		default:
			// The value of a tenant is known only when the scan runs, and a
			// value that does not evaluate makes it read every tenant.
			needs.global, needs.dataShards = true, true
		}
	}
	seen := map[plan.Node]bool{}
	var walk func(n plan.Node)
	walk = func(n plan.Node) {
		if n == nil || seen[n] {
			return
		}
		seen[n] = true
		switch n := n.(type) {
		case *plan.SystemView:
			switch n.View {
			case systemviews.TableTenants:
				needs.dataShards = true
			case systemviews.StreamTenants, systemviews.ConsumerTenants, systemviews.Inflight:
				needs.global, needs.dataShards = true, true
			}
		case *plan.DeadLetterScan:
			switch {
			case !n.Source.Every:
				needs.dataShards = true
			case n.Pinned && n.TenantNull:
				needs.global = true
			default:
				needs.global, needs.dataShards = true, true
			}
		}
		for _, in := range n.Inputs() {
			walk(in)
		}
	}
	if sel, ok := p.(*plan.Select); ok {
		walk(sel.Root)
	}
	for _, sub := range plan.Subqueries(p) {
		walk(sub)
	}
	return needs
}

// pinnedStreamPage reports whether the plan p is a paginated SELECT of the
// events of a Stream or of a DLQ whose WHERE gives the read one tenant. The
// value of the tenant is known only when the scan runs, so the Query opens
// every shard that a read of every tenant opens, and the scan reads one.
func pinnedStreamPage(p plan.Plan) bool {
	sel, ok := p.(*plan.Select)
	if !ok || sel.Page == nil {
		return false
	}
	switch {
	case sel.Page.Stream != nil:
		return sel.Page.Stream.Scan.Pinned
	case sel.Page.DeadLetters != nil:
		return sel.Page.DeadLetters.Scan.Pinned
	}
	return false
}

// shardSnap holds the open linearizable snapshot of a single shard inside
// MultiView. Each shardSnap has its own mutex so scans across different shards
// run concurrently without blocking one another.
type shardSnap struct {
	shard           Shard
	view            View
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
	lsn := sh.Journal().CommittedLSN()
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
		view:            view,
		taken:           sh.LeaderTime(),
		releaseInFlight: release,
	}, nil
}

// MultiView is the exec.Txn and sysview lookup implementation for CROSS TENANT
// read-only Query execution (and multi-shard single-tenant Query execution)
// over Meta, Shard 0, and Data Shards without SQL AST rewriting.
type MultiView struct {
	router ShardRouter
	ctx    context.Context
	cancel context.CancelFunc

	meta       *shardSnap
	global     *shardSnap
	dataShards []*shardSnap
	byID       map[string]*shardSnap
	all        []*shardSnap

	snapshots   *Snapshots
	snapEntry   *Snapshot
	catalog     *catalog.Version
	catalogs    *catalog.Versions
	tableTenant map[catalog.ObjectID]bool

	acct *account.Transaction

	expMu      sync.Mutex
	expiredErr error
	writeMu    sync.Mutex
	writeErr   error
}

var _ exec.Txn = (*MultiView)(nil)

func (p *Processor) queryMultiPage(ctx context.Context, req *account.Request, parsed *syntax.Parsed, params []types.Value, page exec.PageRequest, out exec.Rows) (exec.PageTokens, error) {
	return p.queryScatterPage(ctx, req, parsed, params, tenant.ID{}, page, out)
}

func (p *Processor) querySingleTenantPage(ctx context.Context, req *account.Request, parsed *syntax.Parsed, params []types.Value, tn tenant.ID, page exec.PageRequest, out exec.Rows) (exec.PageTokens, error) {
	return p.queryScatterPage(ctx, req, parsed, params, tn, page, out)
}

func (p *Processor) queryScatterPage(ctx context.Context, req *account.Request, parsed *syntax.Parsed, params []types.Value, singleTenant tenant.ID, page exec.PageRequest, out exec.Rows) (exec.PageTokens, error) {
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
		catVer := p.catalogs.Take(metaCatVer)
		releaseMeta := func() {
			p.catalogs.Release(catVer)
			metaSnap.closeView(errQueryEnded)
		}

		qctx, qcancel := context.WithCancel(ctx)
		mv := &MultiView{
			router:      p.router,
			ctx:         qctx,
			cancel:      qcancel,
			meta:        metaSnap,
			byID:        map[string]*shardSnap{metaSnap.shard.ID(): metaSnap},
			all:         []*shardSnap{metaSnap},
			snapshots:   p.snapshots,
			catalog:     catVer,
			catalogs:    p.catalogs,
			tableTenant: map[catalog.ObjectID]bool{},
		}
		mv.acct = req.Transaction(mv.checkExpired)

		bindTx := &metaBindView{mv: mv}
		pl, err := preparePage(bindTx, parsed, params, true, page.Size > 0)
		if err != nil {
			qcancel()
			releaseMeta()
			return exec.PageTokens{}, err
		}

		var targetShards []Shard
		var tenantShard Shard
		if id, ok := singleTenant.Get(); ok {
			needs := planNeeds(pl)
			if needs.dataShards {
				sh, serr := p.router.ShardForTenant(id)
				if serr != nil {
					qcancel()
					releaseMeta()
					return exec.PageTokens{}, serr
				}
				tenantShard = sh
				targetShards = append(targetShards, sh)
			}
			if needs.global && p.router.Global().ID() != metaSnap.shard.ID() {
				targetShards = append(targetShards, p.router.Global())
			}
		} else {
			needs := planNeeds(pl)
			if page.Size > 0 && needs.dataShards && !pinnedStreamPage(pl) {
				qcancel()
				releaseMeta()
				return exec.PageTokens{}, dberr.New(reasons.InvalidRequest, "a paginated SELECT cannot read across tenants; specify a tenant ID on the request")
			}
			if needs.global && p.router.Global().ID() != metaSnap.shard.ID() {
				targetShards = append(targetShards, p.router.Global())
			}
			if needs.dataShards {
				for _, sh := range p.router.DataShards() {
					if sh.ID() != metaSnap.shard.ID() {
						targetShards = append(targetShards, sh)
					}
				}
			}
		}

		minVer, set := minCatalogVersion(ctx)
		if set || (p.multiShard && len(targetShards) > 0) {
			ids := make([]string, len(targetShards))
			for i, sh := range targetShards {
				ids[i] = sh.ID()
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
		if len(targetShards) > 0 {
			opened, err = openShardsParallel(ctx, targetShards)
			if err != nil {
				qcancel()
				releaseMeta()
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
				for _, snap := range opened {
					snap.closeView(errQueryEnded)
				}
				qcancel()
				releaseMeta()
				continue
			}
			for _, snap := range opened {
				mv.byID[snap.shard.ID()] = snap
				mv.all = append(mv.all, snap)
			}
		}
		if global, ok := mv.byID[p.router.Global().ID()]; ok {
			mv.global = global
		}
		if tenantShard != nil {
			mv.dataShards = []*shardSnap{mv.byID[tenantShard.ID()]}
		} else if needs := planNeeds(pl); needs.dataShards {
			for _, sh := range p.router.DataShards() {
				if snap, ok := mv.byID[sh.ID()]; ok {
					mv.dataShards = append(mv.dataShards, snap)
				}
			}
		}
		for _, s := range plan.Scans(pl) {
			mv.tableTenant[s.Table.Def.ID] = s.Table.Def.HasTenant()
		}
		for _, path := range plan.Paths(pl) {
			mv.tableTenant[path.Target.Def.ID] = path.Target.Def.HasTenant()
		}

		mv.snapEntry = p.snapshots.add(metaSnap.view.LSN(), metaSnap.taken)
		p.snapshots.watch(mv.snapEntry, holderQuery, mv.expire)

		st, err := p.statement(mv.acct)
		var tokens exec.PageTokens
		if err == nil {
			tokens, err = exec.StreamPage(mv, st, pl, params, p.lead, page, out)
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

func openShardsParallel(ctx context.Context, shards []Shard) ([]*shardSnap, error) {
	openCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	snaps := make([]*shardSnap, len(shards))
	errs := make([]error, len(shards))
	var wg sync.WaitGroup
	for i, sh := range shards {
		wg.Add(1)
		go func(idx int, s Shard) {
			defer wg.Done()
			sn, err := openShardSnapshot(openCtx, s)
			if err != nil {
				errs[idx] = err
				cancel()
				return
			}
			snaps[idx] = sn
		}(i, sh)
	}
	wg.Wait()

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

func (b *metaBindView) Get(_ txn.Source, key []byte) ([]byte, bool, error) {
	return b.mv.metaGet(key)
}
func (b *metaBindView) Lookup(key []byte) ([]byte, bool, error) { return b.mv.metaGet(key) }
func (b *metaBindView) Catalog() catalog.Reader                 { return b.mv.Catalog() }
func (b *metaBindView) SnapshotCatalog() catalog.Reader         { return b.mv.Catalog() }
func (b *metaBindView) Tenant() tenant.ID                       { return b.mv.Tenant() }
func (b *metaBindView) Time() time.Time                         { return b.mv.Time() }
func (b *metaBindView) Scan(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	return b.mv.scanSingle(b.mv.meta, lower, upper, fn)
}
func (b *metaBindView) ScanReverse(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	return b.mv.scanSingleReverse(b.mv.meta, lower, upper, fn)
}
func (b *metaBindView) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return b.Scan(nil, lower, upper, fn)
}
func (b *metaBindView) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return b.ScanReverse(nil, lower, upper, fn)
}
func (b *metaBindView) RecordReadRange(txn.Source, []byte, []byte) error { return nil }
func (b *metaBindView) RecordReadKey(txn.Source, []byte) error           { return nil }
func (b *metaBindView) Cursor() (txn.ReadCursor, error)                  { return b.mv.Cursor() }
func (b *metaBindView) Put([]byte, []byte)                               { b.mv.wroteOnce() }
func (b *metaBindView) Delete([]byte)                                    { b.mv.wroteOnce() }
func (b *metaBindView) PutRow([]byte, []byte, txn.Rows)                  { b.mv.wroteOnce() }
func (b *metaBindView) DeleteRow([]byte, txn.Rows)                       { b.mv.wroteOnce() }
func (b *metaBindView) DeleteRange([]byte, []byte)                       { b.mv.wroteOnce() }
func (b *metaBindView) DeleteRanges(txn.Ranges) error                    { b.mv.wroteOnce(); return b.mv.wrote() }
func (b *metaBindView) Wrote([]byte) bool                                { return false }
func (b *metaBindView) Require(txn.Precondition)                         { b.mv.wroteOnce() }
func (b *metaBindView) Truncated(*catalog.Table, tenant.ID)              { b.mv.wroteOnce() }
func (b *metaBindView) HasTruncated(catalog.ObjectID, tenant.ID) bool    { return false }
func (b *metaBindView) CatalogBytes() (int64, error)                     { b.mv.wroteOnce(); return 0, b.mv.wrote() }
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
func (b *metaBindView) UseStream(catalog.ObjectID, string, string) {}
func (b *metaBindView) StreamEvent([]byte, uint64) ([]byte, error) {
	return nil, errors.New("the bind of a query reads no event")
}
func (b *metaBindView) StreamEventAt(logentry.StreamID, []byte, uint64) ([]byte, error) {
	return nil, errors.New("the bind of a query reads no event")
}
func (b *metaBindView) Emit(catalog.ObjectID, string, logentry.StreamEvent, commitrequest.Schedule, int) (txn.Emitted, error) {
	b.mv.wroteOnce()
	return txn.Emitted{}, b.mv.wrote()
}
func (b *metaBindView) Cancel(keyspace.Receipt) error {
	b.mv.wroteOnce()
	return b.mv.wrote()
}
func (b *metaBindView) CancelNamed(catalog.ObjectID, string, keyspace.Tenant, string) (bool, error) {
	b.mv.wroteOnce()
	return false, b.mv.wrote()
}
func (b *metaBindView) Settle(commitrequest.ConsumerSettle, bool) error {
	b.mv.wroteOnce()
	return b.mv.wrote()
}
func (b *metaBindView) TakeDeadLetters(catalog.ObjectID, catalog.ObjectID, string, bool) (*txn.DeadLetterTake, error) {
	b.mv.wroteOnce()
	return nil, b.mv.wrote()
}
func (b *metaBindView) Seek(commitrequest.ConsumerSeek, string) error {
	b.mv.wroteOnce()
	return b.mv.wrote()
}
func (b *metaBindView) Emits() int                                            { return 0 }
func (b *metaBindView) TruncateStream(catalog.ObjectID, string, bool, string) { b.mv.wroteOnce() }
func (b *metaBindView) PurgeStreams(string)                                   { b.mv.wroteOnce() }
func (b *metaBindView) Append(*catalog.Table, []txn.Appended) error {
	b.mv.wroteOnce()
	return b.mv.wrote()
}
func (b *metaBindView) TruncateColumnar(*catalog.Table, tenant.ID) error {
	b.mv.wroteOnce()
	return b.mv.wrote()
}
func (b *metaBindView) PurgeColumnar(tenant.ID) error {
	b.mv.wroteOnce()
	return b.mv.wrote()
}

// ScanColumnar fails: the bind and the plan of a query read definitions,
// and no row of an Append-Only table.
func (b *metaBindView) ScanColumnar(def *catalog.Table, _ txn.ColumnarScan, _ func(txn.ColumnarBatch) error) error {
	return fmt.Errorf("the bind of a query read the rows of the Append-Only table %d, and it reads no row", def.ID)
}

func (mv *MultiView) checkExpired() error {
	mv.expMu.Lock()
	err := mv.expiredErr
	mv.expMu.Unlock()
	if err != nil {
		return err
	}
	for _, sn := range mv.all {
		if held := sn.shard.LeaderTime().Sub(sn.taken); held > snapshotHoldMax {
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

func (mv *MultiView) close() error {
	mv.cancel()
	if mv.snapEntry != nil {
		mv.snapshots.release(mv.snapEntry)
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

func (mv *MultiView) tableHasTenant(id catalog.ObjectID) (bool, error) {
	if has, ok := mv.tableTenant[id]; ok {
		return has, nil
	}
	d, found, err := mv.Catalog().Descriptor(id)
	if err != nil {
		return false, err
	}
	if !found {
		return false, fmt.Errorf("missing table descriptor %d during shard routing", id)
	}
	t, ok := d.(*catalog.Table)
	if !ok {
		return false, fmt.Errorf("descriptor %d is not a table", id)
	}
	has := t.HasTenant()
	mv.tableTenant[id] = has
	return has, nil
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
		keys.ColumnarPart, keys.ColumnarTombstone, keys.ColumnarSeq, keys.ColumnarTable:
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
// tenant's span of a TENANT KEY table or of a Stream, returning that tenant
// ID in O(1).
func singleTenantRange(k keys.Kind, lower, upper []byte) (string, bool) {
	if upper == nil {
		return "", false
	}
	var (
		kt   keyspace.Tenant
		span keyspace.Span
		err  error
	)
	switch k {
	case keys.TableRow:
		var tableID uint64
		tableID, kt, _, err = keyspace.DecodeTableRowPrefix(lower, true)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.TableRowSpan(tableID, kt.Scope())
		}
	case keys.IndexEntry:
		var tableID, indexID uint64
		tableID, indexID, kt, _, err = keyspace.DecodeIndexEntryPrefix(lower, true)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.IndexEntrySpan(tableID, indexID, kt.Scope())
		}
	case keys.UniqueEntry:
		var tableID, constraintID uint64
		tableID, constraintID, kt, _, err = keyspace.DecodeUniqueEntryPrefix(lower, true)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.UniqueEntrySpan(tableID, constraintID, kt.Scope())
		}
	case keys.AutoIncrement:
		var tableID, colID uint64
		tableID, colID, kt, err = keyspace.DecodeAutoIncrementKey(lower, true)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.AutoIncrementSpan(tableID, colID, kt.Scope())
		}
	case keys.RowIdCounter:
		var tableID uint64
		tableID, kt, err = keyspace.DecodeRowIdCounterKey(lower, true)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.RowIdCounterSpan(tableID, kt.Scope())
		}
	case keys.RowIdMap:
		var tableID uint64
		tableID, kt, _, err = keyspace.DecodeRowIdMapPrefix(lower, true)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.RowIdMapSpan(tableID, kt.Scope())
		}
	case keys.ColumnarTombstone:
		var tableID uint64
		tableID, kt, _, err = keyspace.DecodeColumnarTombstoneTenant(lower)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.ColumnarTombstoneSpan(tableID, kt.Scope())
		}
	case keys.ColumnarSeq:
		var tableID uint64
		tableID, kt, err = keyspace.DecodeColumnarSeqKey(lower, true)
		if err == nil && kt.HasTenant() {
			span, err = keyspace.ColumnarSeqSpan(tableID, kt.Scope())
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
		return "", false
	}
	if err != nil || !kt.HasTenant() {
		return "", false
	}
	if bytes.Compare(lower, span.Start) >= 0 && bytes.Compare(upper, span.End) <= 0 {
		id, _ := kt.ID()
		return id, true
	}
	return "", false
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
// in the span of that tenant, Shard 0 when it is in the span of the events
// with no tenant or in the per-tenant state of a Consumer with no tenant,
// and Shard 0 and every Data Shard otherwise (including the keys of the
// state of the shard of a Consumer). Each shard is once in the result.
func (mv *MultiView) streamShards(k keys.Kind, lower, upper []byte) ([]*shardSnap, error) {
	if k == keys.StreamEvent || k == keys.ConsumerState {
		if tid, single := singleTenantRange(k, lower, upper); single {
			sn, err := mv.tenantShard(tid)
			if err != nil {
				return nil, err
			}
			return []*shardSnap{sn}, nil
		}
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

// tenantShard returns the snapshot of the Data Shard of the tenant tid.
func (mv *MultiView) tenantShard(tid string) (*shardSnap, error) {
	sh, err := mv.router.ShardForTenant(tid)
	if err != nil {
		return nil, err
	}
	sn, ok := mv.byID[sh.ID()]
	if !ok {
		return nil, fmt.Errorf("shard %q snapshot was not opened for tenant %q", sh.ID(), tid)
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
	if id, ok := kt.ID(); ok {
		return mv.tenantShard(id)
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
	hasTenant, err := mv.tableHasTenant(catalog.ObjectID(tableID))
	if err != nil {
		return nil, err
	}
	if !hasTenant {
		if mv.global == nil {
			return nil, fmt.Errorf("shard %q snapshot was not opened for shared table %d", mv.router.Global().ID(), tableID)
		}
		return mv.global, nil
	}
	var kt keyspace.Tenant
	switch kind {
	case keys.TableRow:
		_, kt, _, err = keyspace.DecodeTableRowPrefix(key, true)
	case keys.IndexEntry:
		_, _, kt, _, err = keyspace.DecodeIndexEntryPrefix(key, true)
	case keys.UniqueEntry:
		_, _, kt, _, err = keyspace.DecodeUniqueEntryPrefix(key, true)
	case keys.AutoIncrement:
		_, _, kt, err = keyspace.DecodeAutoIncrementKey(key, true)
	case keys.RowIdCounter:
		_, kt, err = keyspace.DecodeRowIdCounterKey(key, true)
	case keys.RowIdMap:
		_, kt, _, err = keyspace.DecodeRowIdMapKey(key, true)
	case keys.ColumnarTombstone:
		_, kt, _, err = keyspace.DecodeColumnarTombstoneKey(key)
	case keys.ColumnarSeq:
		_, kt, err = keyspace.DecodeColumnarSeqKey(key, true)
	}
	if err != nil {
		return nil, err
	}
	// A columnar_part key, a columnar_table key, and the key of a tombstone
	// of the whole table, have no tenant: each Data Shard has its own.
	id, ok := kt.ID()
	if !ok {
		return nil, fmt.Errorf("table %d key has no tenant ID", tableID)
	}
	sh, err := mv.router.ShardForTenant(id)
	if err != nil {
		return nil, err
	}
	sn, ok := mv.byID[sh.ID()]
	if !ok {
		return nil, fmt.Errorf("shard %q snapshot was not opened for tenant %q", sh.ID(), id)
	}
	return sn, nil
}

// Get returns the value at key, routing in O(1) to the single owning shard.
func (mv *MultiView) Get(_ txn.Source, key []byte) ([]byte, bool, error) {
	return mv.get(key)
}

func (mv *MultiView) get(key []byte) (value []byte, found bool, err error) {
	if err := mv.acct.Check(); err != nil {
		return nil, false, err
	}
	sn, err := mv.shardForKey(key)
	if err != nil {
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

func (mv *MultiView) RecordReadRange(txn.Source, []byte, []byte) error { return nil }

func (mv *MultiView) RecordReadKey(txn.Source, []byte) error { return nil }

func (mv *MultiView) Scan(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.scanWith(lower, upper, fn, func(sn *shardSnap) (scanner, error) {
		return sn.view, nil
	})
}

func (mv *MultiView) ScanReverse(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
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
	hasTenant, err := mv.tableHasTenant(catalog.ObjectID(tableID))
	if err != nil {
		return err
	}
	if !hasTenant {
		if mv.global == nil {
			return fmt.Errorf("shard %q snapshot was not opened for shared table %d", mv.router.Global().ID(), tableID)
		}
		return mv.scanSingleWith(mv.global, lower, upper, fn, getScanner)
	}
	if tid, single := singleTenantRange(kind, lower, upper); single {
		sh, err := mv.router.ShardForTenant(tid)
		if err != nil {
			return err
		}
		sn, ok := mv.byID[sh.ID()]
		if !ok {
			return fmt.Errorf("shard %q snapshot was not opened for tenant %q", sh.ID(), tid)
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
	hasTenant, err := mv.tableHasTenant(catalog.ObjectID(tableID))
	if err != nil {
		return err
	}
	if !hasTenant {
		if mv.global == nil {
			return fmt.Errorf("shard %q snapshot was not opened for shared table %d", mv.router.Global().ID(), tableID)
		}
		return mv.scanSingleReverseWith(mv.global, lower, upper, fn, getScanner)
	}
	if tid, single := singleTenantRange(kind, lower, upper); single {
		sh, err := mv.router.ShardForTenant(tid)
		if err != nil {
			return err
		}
		sn, ok := mv.byID[sh.ID()]
		if !ok {
			return fmt.Errorf("shard %q snapshot was not opened for tenant %q", sh.ID(), tid)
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
	var wg sync.WaitGroup
	for i, sn := range shards {
		wg.Add(1)
		go func(idx int, s *shardSnap) {
			defer wg.Done()
			chunk, err := scanChunkFromSnap(scanCtx, s, lower, upper, true, getScanner)
			if err != nil {
				chunk.err = err
				cancelScan()
			}
			initChunks[idx] = chunk
		}(i, sn)
	}
	wg.Wait()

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
				return fmt.Errorf("merged scan key disappeared from snapshot of shard %q", top.sn.shard.ID())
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

func (mc *multiCursor) Scan(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	return mc.mv.scanWith(lower, upper, fn, mc.scannerFor)
}

func (mc *multiCursor) ScanReverse(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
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

// SystemLookup scans the data keys of t across the owning shards ("shard_0"
// for shared tables, "shard_1".."shard_8" for TENANT KEY tables) without
// recording conflict reads.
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

// lookupGlobal scans [lower, upper) on Shard 0, as SystemLookup does.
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
			if sn.shard.ID() == skip {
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
	lsn := sh.Journal().CommittedLSN()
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

// SystemColumnar calls fn with each row of the Append-Only table t across
// the shards that hold its rows, as SystemLookup reads the keys of a table.
func (mv *MultiView) SystemColumnar(t *catalog.Table, fn func(txn.ColumnarRow) error) error {
	targets := []Shard{mv.router.Global()}
	if t.HasTenant() {
		targets = mv.router.DataShards()
	}
	for _, sh := range targets {
		if sn, ok := mv.byID[sh.ID()]; ok {
			read := func(f func(txn.ColumnarSnapshot) error) error {
				if err := mv.checkExpired(); err != nil {
					return err
				}
				return sn.read(func(v View) error { return f(v) })
			}
			if err := scanColumnarChunks(read, t, fullColumnarScan, txn.EachColumnarRow(fn)); err != nil {
				return err
			}
			continue
		}
		if err := scanColumnarTempShard(mv.ctx, mv.acct, sh, t, fn); err != nil {
			return err
		}
	}
	return nil
}

// fullColumnarScan is the scan of every row of an Append-Only table.
var fullColumnarScan = txn.ColumnarScan{TimeMin: math.MinInt64, TimeMax: math.MaxInt64}

// scanColumnarTempShard calls fn with each row of the Append-Only table t on
// the shard sh, from a snapshot of the shard that it opens and closes, as
// scanTempShard reads keys.
func scanColumnarTempShard(ctx context.Context, acct *account.Transaction, sh Shard, t *catalog.Table, fn func(txn.ColumnarRow) error) error {
	if acct != nil {
		if err := acct.Check(); err != nil {
			return err
		}
	}
	sn, err := openTempShardSnapshot(ctx, sh)
	if err != nil {
		return err
	}
	defer sn.closeView(errQueryEnded)
	read := func(f func(txn.ColumnarSnapshot) error) error {
		if acct != nil {
			if err := acct.Check(); err != nil {
				return err
			}
		}
		return sn.read(func(v View) error { return f(v) })
	}
	return scanColumnarChunks(read, t, fullColumnarScan, txn.EachColumnarRow(fn))
}

// systemColumnar returns the sysview.ColumnarLookupFunc of a transaction or
// a query with the tenant ID tn, as systemLookup returns the lookup of the
// keys: it reads the rows of the shard of the statement through local, and
// the rows of the other shards from snapshots that it opens.
func (p *Processor) systemColumnar(ctx context.Context, tn tenant.ID, local access.ColumnarTxn) sysview.ColumnarLookupFunc {
	localID := p.router.Global().ID()
	if id, ok := tn.Get(); ok {
		if sh, err := p.router.ShardForTenant(id); err == nil {
			localID = sh.ID()
		}
	}
	return func(t *catalog.Table, fn func(txn.ColumnarRow) error) error {
		targets := []Shard{p.router.Global()}
		if t.HasTenant() {
			targets = p.router.DataShards()
		}
		for _, sh := range targets {
			if sh.ID() == localID {
				if err := local.ScanColumnar(t, fullColumnarScan, txn.EachColumnarRow(fn)); err != nil {
					return err
				}
				continue
			}
			if err := scanColumnarTempShard(ctx, nil, sh, t, fn); err != nil {
				return err
			}
		}
		return nil
	}
}

// systemLookup returns a sysview.LookupFunc for single-shard transactions and
// queries so system.tables aggregates table sizes across all relevant shards
// without recording conflict reads.
func (p *Processor) systemLookup(ctx context.Context, tn tenant.ID, localLook catalog.Scan) sysview.LookupFunc {
	localID := p.router.Global().ID()
	if id, ok := tn.Get(); ok {
		if sh, err := p.router.ShardForTenant(id); err == nil {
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
func (mv *MultiView) Require(txn.Precondition)            { mv.wroteOnce() }
func (mv *MultiView) Truncated(*catalog.Table, tenant.ID) { mv.wroteOnce() }
func (mv *MultiView) HasTruncated(catalog.ObjectID, tenant.ID) bool {
	return false
}
func (mv *MultiView) Append(*catalog.Table, []txn.Appended) error {
	mv.wroteOnce()
	return mv.wrote()
}
func (mv *MultiView) TruncateColumnar(*catalog.Table, tenant.ID) error {
	mv.wroteOnce()
	return mv.wrote()
}
func (mv *MultiView) PurgeColumnar(tenant.ID) error {
	mv.wroteOnce()
	return mv.wrote()
}

// ScanColumnar calls fn with each row of the Append-Only table def in the
// range of o, in batches, as queryRead.ScanColumnar does. The rows of a table
// with no tenant column are on Shard 0. The rows of a table with a tenant
// column are on the Data Shard of their tenant: the scan of one tenant reads
// its shard, and the scan of every tenant reads each Data Shard of the
// query, one after another.
func (mv *MultiView) ScanColumnar(def *catalog.Table, o txn.ColumnarScan, fn func(txn.ColumnarBatch) error) error {
	shards := mv.dataShards
	if !def.HasTenant() {
		if mv.global == nil {
			return fmt.Errorf("the query reads the shared Append-Only table %d, and holds no snapshot of Shard 0", def.ID)
		}
		shards = []*shardSnap{mv.global}
	}
	for _, sn := range shards {
		read := func(f func(txn.ColumnarSnapshot) error) error {
			if err := mv.checkExpired(); err != nil {
				return err
			}
			return sn.read(func(v View) error { return f(v) })
		}
		if err := scanColumnarChunks(read, def, o, fn); err != nil {
			return err
		}
	}
	return nil
}

func (mv *MultiView) Tenant() tenant.ID                         { return mv.acct.Request().Tenant() }
func (mv *MultiView) Time() time.Time                           { return mv.meta.taken }
func (mv *MultiView) UseTable(catalog.ObjectID, string, string)                {}
func (mv *MultiView) UseType(catalog.ObjectID, string, string)                 {}
func (mv *MultiView) UseLink(catalog.ObjectID, catalog.LinkID, string, string) {}
func (mv *MultiView) DeferDDLCheck(func(catalog.Reader) error)                 {}

// UseColumns records nothing: a query does not commit.
func (mv *MultiView) UseColumns(*catalog.Table, string, string, txn.ColumnUse) {
}
func (mv *MultiView) UseStream(catalog.ObjectID, string, string) {}
func (mv *MultiView) Emit(catalog.ObjectID, string, logentry.StreamEvent, commitrequest.Schedule, int) (txn.Emitted, error) {
	mv.wroteOnce()
	return txn.Emitted{}, mv.wrote()
}
func (mv *MultiView) Cancel(keyspace.Receipt) error {
	mv.wroteOnce()
	return mv.wrote()
}
func (mv *MultiView) CancelNamed(catalog.ObjectID, string, keyspace.Tenant, string) (bool, error) {
	mv.wroteOnce()
	return false, mv.wrote()
}
func (mv *MultiView) Settle(commitrequest.ConsumerSettle, bool) error {
	mv.wroteOnce()
	return mv.wrote()
}
func (mv *MultiView) TakeDeadLetters(catalog.ObjectID, catalog.ObjectID, string, bool) (*txn.DeadLetterTake, error) {
	mv.wroteOnce()
	return nil, mv.wrote()
}
func (mv *MultiView) Seek(commitrequest.ConsumerSeek, string) error {
	mv.wroteOnce()
	return mv.wrote()
}
func (mv *MultiView) Emits() int                                            { return 0 }
func (mv *MultiView) TruncateStream(catalog.ObjectID, string, bool, string) { mv.wroteOnce() }
func (mv *MultiView) PurgeStreams(string)                                   { mv.wroteOnce() }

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
	if id, ok := kt.ID(); ok {
		if sn, err = mv.tenantShard(id); err != nil {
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
