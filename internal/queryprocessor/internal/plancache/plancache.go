// Package plancache caches bound and planned statements keyed by catalog
// version, tenant scope, request kind, and SQL text, with per-shard bounded LRU
// eviction in the caller's goroutine.
//
// # Invariants
//
//   - Cache keys include catalog version, tenant type, request flags, and SQL
//     text, and never hold a tenant ID, principal, or parameter value.
//   - Bound plans are immutable after insertion and shared safely across
//     tenants of the same key.
//   - Non-cacheable statements (DDL, auth, job, control, or text longer than
//     MaxText) and transactions that wrote the catalog bypass both lookup and
//     insertion and bind directly against the transaction's catalog reads.
//   - Each shard independently keeps len(entries) <= Entries/shards and
//     bytes <= bytesBound/shards via LRU eviction under its own mutex, starting
//     no goroutine. memlimit.Account.mu is acquired only beneath planShard.mu.
//   - Even when LookupPlan or LookupPlanWithScan returns a bind error, the
//     returned Cached.Bound still carries every authorization requirement
//     collected so far; callers must authorize those requirements before
//     returning the bind error.
package plancache

import (
	"container/list"
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The bounds of the cache of plans. The cache evicts the entry used least
// recently of a shard when the shard passes its part of a bound, so no
// request fails at a bound. A statement whose text is longer than MaxText bytes
// binds at each run and stays out of the cache.
const (
	shards     = 16
	Entries    = 4096
	bytesBound = 32 << 20
	MaxText    = 16 << 10
)

// defectCrossesTenants makes the cache keep the tenant of the request that
// filled an entry and flag hits to run in that tenant.
const defectCrossesTenants = "plan_cache_crosses_tenants"

// cacheKey is what decides the result of a bind besides the catalog. It holds
// no tenant ID, principal, or parameter value.
type cacheKey struct {
	catalogVersion logentry.LSN
	tenantType     opt.Val[ids.TenantTypeID]
	query          bool
	readOnly       bool
	paginated      bool
	sql            string
}

// Bound is a statement after bind and the planner, shared across every tenant
// of its cacheKey's TenantScope. No stage changes it.
type Bound struct {
	Params        bind.ParamTable
	Optionals     []bind.OptionalItem
	Plan          plan.Plan
	Shape         syntax.Shape
	Privileges    []authz.RequiredPrivilege
	Sysviews      []bind.SysviewReq
	RequiresAdmin bool
	DiskFullClass bind.DiskFullClass
	Watchability  bind.Watchability
	CatalogRefs   []bind.CatalogRef
}

// BindSource is what bind reads of the transaction or snapshot in which a
// statement runs.
type BindSource interface {
	Get(src catalog.ReadSource, key []byte) (value []byte, found bool, err error)
	LookupRange(lower, upper []byte, fn func(key, value []byte) error) error
	Catalog() catalog.Reader
	SnapshotCatalog() catalog.Reader
	CatalogVersion() logentry.LSN
	WroteCatalog() bool
	Tenant() tenant.Key
}

// Cached is the plan of a statement for one run: the Bound result, whether the
// cache keeps it, and test-only tenant-crossing metadata under
// defectCrossesTenants.
type Cached struct {
	Bound   *Bound
	Cached  bool
	Crossed bool
	Filler  tenant.Key
}

// Prepared is a statement ready for one run: its plan, bound parameter table,
// resolved parameter values, and test-only tenant-crossing metadata.
type Prepared struct {
	Plan    plan.Plan
	Params  bind.ParamTable
	Values  *bind.ParamValues
	Crossed bool
	Filler  tenant.Key
}

// Reused keeps the plan of a step of a batch from its previous run alongside
// the catalog version of that run's snapshot.
type Reused struct {
	version logentry.LSN
	cp      Cached
}

// Cache keeps Bound statements by cacheKey across shards independently locked
// LRU shards. It starts no goroutine. Its zero value is an empty Cache with no
// memory account; New attaches the PlanCache account of a Budget.
type Cache struct {
	acct   *memlimit.Account
	shards [shards]planShard
	hits   atomic.Uint64
	misses atomic.Uint64
	bypass atomic.Uint64
	reuses atomic.Uint64
}

// New returns an empty Cache reporting estimated entry bytes to the PlanCache
// account of budget.
func New(budget *memlimit.Budget) *Cache {
	return &Cache{acct: budget.Account(memlimit.PlanCache)}
}

// Clear drops every cached entry across all shards and releases their bytes
// from the memory account.
func (c *Cache) Clear() {
	if c == nil {
		return
	}
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		if sh.bytes != 0 {
			c.acct.Add(-int64(sh.bytes))
			sh.bytes = 0
		}
		sh.entries = nil
		sh.order.Init()
		sh.mu.Unlock()
	}
}

// Close clears c and releases its memory account. Calling Close on a nil Cache
// or more than once is a no-op.
func (c *Cache) Close() {
	if c == nil {
		return
	}
	c.Clear()
	c.acct.Close()
}

type planShard struct {
	mu      sync.Mutex
	entries map[cacheKey]*list.Element
	order   list.List
	bytes   int
}

type planEntry struct {
	key    cacheKey
	bound  *Bound
	size   int
	filler tenant.Key
}

// requiredPrivilegeBytes, sysviewReqBytes, catalogRefBytes, and
// watchabilityBytes estimate the per-entry heap footprint of Bound metadata
// slices and sealed values (LinkPath and CatalogRef name string bytes are
// added separately).
const (
	requiredPrivilegeBytes = 128
	sysviewReqBytes        = 88
	catalogRefBytes        = 32
	watchabilityBytes      = 48
)

func planEntryBytes(sql string, b *Bound) int {
	size := 1<<10 + 32*len(sql) + 1
	if b != nil {
		size += len(b.Shape.Statement.String())
		size += requiredPrivilegeBytes*len(b.Privileges) + sysviewReqBytes*len(b.Sysviews)
		for _, p := range b.Privileges {
			if lp, ok := p.LinkPath.Get(); ok {
				size += len(lp.String())
			}
		}
		size += catalogRefBytes*len(b.CatalogRefs) + watchabilityBytes + b.Watchability.MsgBytes()
		for _, ref := range b.CatalogRefs {
			size += ref.NameLen()
		}
	}
	return size
}

// cacheable reports whether the cache keeps the plan of parsed: a statement of
// a class that ExecuteTx sends, whose text is at most MaxText bytes.
func cacheable(parsed *syntax.Parsed) bool {
	return len(parsed.Text) <= MaxText && parsed.Statement.Kind().Class().Sends(statements.RpcExecuteTx)
}

// bindCatalog returns the catalog in which parsed binds in tx. Statements that
// change definitions read the catalog through tx; cacheable statements bind
// without recording transaction reads so hits and misses read the same keys.
func bindCatalog(tx BindSource, scan catalog.Scan, parsed *syntax.Parsed) bind.Catalog {
	c := bind.Catalog{Uses: tx.Catalog(), Snapshot: tx.SnapshotCatalog(), Scan: scan}
	if !cacheable(parsed) {
		c.Reads = catalog.Get(func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) })
	}
	return c
}

// lookup returns the plan of parsed in tx with request req, from the cache on
// hit or by binding and planning in tx on miss. Non-cacheable statements and
// transactions that wrote the catalog bind without reading or filling the
// cache.
func (c *Cache) lookup(tx BindSource, scan catalog.Scan, parsed *syntax.Parsed, req bind.Request) (Cached, error) {
	if !cacheable(parsed) || tx.WroteCatalog() {
		c.bypass.Add(1)
		b, err := bindStatement(tx, scan, parsed, req)
		return Cached{Bound: b}, err
	}
	key := cacheKey{
		catalogVersion: tx.CatalogVersion(),
		tenantType:     req.Scope.TenantType,
		query:          req.Query,
		readOnly:       req.ReadOnly,
		paginated:      req.Paginated,
		sql:            parsed.Text,
	}
	sh := c.shard(key)
	if e, ok := sh.get(key); ok {
		c.hits.Add(1)
		return Cached{
			Bound:   e.bound,
			Cached:  true,
			Crossed: e.filler != tenant.Key{} && testport.Enabled && testport.Defect(defectCrossesTenants),
			Filler:  e.filler,
		}, nil
	}
	c.misses.Add(1)
	b, err := bindStatement(tx, scan, parsed, req)
	if err != nil {
		return Cached{Bound: b}, err
	}
	e := planEntry{key: key, bound: b, size: planEntryBytes(key.sql, b)}
	if testport.Enabled && testport.Defect(defectCrossesTenants) {
		e.filler = tx.Tenant()
	}
	sh.put(e, c.acct)
	return Cached{Bound: b, Cached: true}, nil
}

// LookupPlan returns the Cached plan for parsed in tx, reusing reuse when tx
// has the same catalog version and has not written the catalog. It supplies
// tx.LookupRange (an unrecorded catalog range scan) to bind so callers cannot
// omit the scanner. On a bind error, the returned Cached still holds collected
// authorization requirements.
func (c *Cache) LookupPlan(tx BindSource, parsed *syntax.Parsed, req bind.Request, reuse *Reused) (Cached, error) {
	return c.LookupPlanWithScan(tx, tx.LookupRange, parsed, req, reuse)
}

// LookupPlanWithScan behaves like LookupPlan and supplies an explicit scan to
// bind (for example, a recorded tx.Scan for statements that bypass the plan
// cache such as DROP SCHEMA CASCADE).
func (c *Cache) LookupPlanWithScan(tx BindSource, scan catalog.Scan, parsed *syntax.Parsed, req bind.Request, reuse *Reused) (Cached, error) {
	if reuse != nil && reuse.cp.Cached && reuse.version == tx.CatalogVersion() && !tx.WroteCatalog() {
		c.reuses.Add(1)
		return reuse.cp, nil
	}
	cp, err := c.lookup(tx, scan, parsed, req)
	if err != nil {
		return cp, err
	}
	if reuse != nil {
		*reuse = Reused{version: tx.CatalogVersion(), cp: cp}
	}
	return cp, nil
}

// Prepare looks up or binds parsed via LookupPlan and resolves parameter values
// using resolveParams.
func (c *Cache) Prepare(
	tx BindSource,
	parsed *syntax.Parsed,
	req bind.Request,
	reuse *Reused,
	resolveParams func(bind.ParamTable, []bind.OptionalItem) (*bind.ParamValues, error),
) (Prepared, error) {
	cp, err := c.LookupPlan(tx, parsed, req, reuse)
	if err != nil {
		return Prepared{}, err
	}
	values, err := resolveParams(cp.Bound.Params, cp.Bound.Optionals)
	if err != nil {
		return Prepared{}, err
	}
	return Prepared{
		Plan:    cp.Bound.Plan,
		Params:  cp.Bound.Params,
		Values:  values,
		Crossed: cp.Crossed,
		Filler:  cp.Filler,
	}, nil
}

func (c *Cache) shard(k cacheKey) *planShard {
	h := xxhash.Sum64String(k.sql) ^ uint64(k.catalogVersion)
	return &c.shards[h%shards]
}

func (s *planShard) get(k cacheKey) (planEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	el, ok := s.entries[k]
	if !ok {
		return planEntry{}, false
	}
	s.order.MoveToFront(el)
	return *el.Value.(*planEntry), true
}

func (s *planShard) put(e planEntry, acct *memlimit.Account) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = map[cacheKey]*list.Element{}
	}
	if _, ok := s.entries[e.key]; ok {
		return
	}
	s.entries[e.key] = s.order.PushFront(&e)
	s.bytes += e.size
	acct.Add(int64(e.size))
	for len(s.entries) > Entries/shards || s.bytes > bytesBound/shards {
		last := s.order.Back()
		old := s.order.Remove(last).(*planEntry)
		delete(s.entries, old.key)
		s.bytes -= old.size
		acct.Add(-int64(old.size))
	}
}

func bindStatement(tx BindSource, scan catalog.Scan, parsed *syntax.Parsed, req bind.Request) (*Bound, error) {
	shape := syntax.StatementShapeOf(parsed)
	cat := bindCatalog(tx, scan, parsed)
	var refs bind.CatalogRefRecorder
	cat.Uses = refs.Wrap(cat.Uses)
	cat.Reads = refs.Wrap(cat.Reads)
	cat.Snapshot = refs.Wrap(cat.Snapshot)
	bound, err := bind.Bind(parsed, cat, req)
	if err != nil {
		return &Bound{
			Shape:         shape,
			Privileges:    bound.Privileges,
			Sysviews:      bound.Sysviews,
			RequiresAdmin: bound.RequiresAdmin,
			Watchability:  bound.Watchability,
			CatalogRefs:   refs.Refs(),
		}, err
	}
	return &Bound{
		Params:        bound.Params,
		Optionals:     bound.Optionals,
		Plan:          plan.Build(bound.Statement),
		Shape:         shape,
		Privileges:    bound.Privileges,
		Sysviews:      bound.Sysviews,
		RequiresAdmin: bound.RequiresAdmin,
		DiskFullClass: bound.DiskFullClass,
		Watchability:  bound.Watchability,
		CatalogRefs:   refs.Refs(),
	}, nil
}
