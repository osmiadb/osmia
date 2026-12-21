package queryprocessor

import (
	"container/list"
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The bounds of the cache of plans. The cache evicts the entry used least
// recently of a shard when the shard passes its part of a bound, so no
// request fails at a bound. A statement whose text is longer than
// planCacheMaxText bytes binds at each run, and stays out of the cache.
const (
	planCacheShards  = 16
	planCacheEntries = 4096
	planCacheBytes   = 32 << 20
	planCacheMaxText = 16 << 10
)

// defectCrossesTenants makes the cache of plans keep the tenant of the
// request that filled an entry, and run each statement that takes the
// entry in that tenant, as a cache that kept the tables of a bind with
// their tenant would. A request of another tenant of the same tenant type
// then reads and writes the rows and the events of that tenant.
const defectCrossesTenants = "plan_cache_crosses_tenants"

// PlanCacheKey is what decides the result of a bind besides the catalog: a
// bind of the same text, in the same catalog version, with the same
// TenantScope and the same kind of request, gives the same plan. It has no
// tenant ID and nothing of the principal of the request, and no parameter:
// the plan holds the types of the parameters, which the text and the
// catalog decide.
type PlanCacheKey struct {
	CatalogVersion logentry.LSN
	TenantType     opt.Val[ids.TenantTypeID]
	Query          bool
	ReadOnly       bool
	Paginated      bool
	SQL            string
}

// CachedBound is a statement after bind and the planner, which the cache
// of plans keeps and the runs of every tenant of the TenantScope of its key
// share. No stage changes it. It holds no tenant ID and nothing of the
// principal of a request: what a run needs of the request, it takes in
// values, on a hit and on a miss alike.
type CachedBound struct {
	Params    bind.ParamTable
	Optionals []bind.OptionalItem
	Plan      plan.Plan
}

// values checks the named parameters params of a request against the
// parameters of c, and returns the values of the parameters by their
// ParamIDs, with the OPTIONAL items that params omit. A request that sends
// a part of the parameters that control one OPTIONAL item fails with
// INVALID_REQUEST before the statement runs. Each check of a request
// against a bound statement is here, so that a statement from the cache
// passes the same checks as one that its request bound.
func (c *CachedBound) values(params ParamMap) (*bind.ParamValues, error) {
	values, err := namedParams(params, c.Params)
	if err != nil {
		return nil, err
	}
	omitted, err := bind.MaskOf(c.Optionals, c.Params, func(id int) bool { return params[c.Params[id].Name].State == bind.ParamOmitted })
	if err != nil {
		return nil, err
	}
	return &bind.ParamValues{Values: values, Omitted: omitted}, nil
}

// planCache keeps the CachedBound of the statements that the requests bound,
// by their PlanCacheKey. Its shards each have their own lock, so the
// requests of different statements take different locks. A put evicts in
// the goroutine of its request: the cache starts no goroutine.
type planCache struct {
	shards [planCacheShards]planShard
	// hits, misses, bypasses, and reuses count the statements that took
	// their plan from the cache, that bound and filled an entry, that
	// bound and stayed out of the cache, and that a batch ran again with
	// the plan of its run before.
	hits, misses, bypasses, reuses atomic.Uint64
}

// planShard is one shard of a planCache: its entries by their keys, and in
// the order of their last use, the most recent first.
type planShard struct {
	mu      sync.Mutex
	entries map[PlanCacheKey]*list.Element
	order   list.List
	bytes   int
}

// planEntry is an entry of a planShard. size is the estimate of its bytes.
// filler is the tenant of the request that filled it with the defect
// defectCrossesTenants, and the zero Key otherwise.
type planEntry struct {
	key    PlanCacheKey
	bound  *CachedBound
	size   int
	filler tenant.Key
}

// cachedPlan is the plan of a statement for one run: the CachedBound, and
// whether the cache keeps it. A run with crossed true runs in the tenant
// filler, as the defect defectCrossesTenants says.
type cachedPlan struct {
	bound   *CachedBound
	cached  bool
	crossed bool
	filler  tenant.Key
}

// planEntryBytes returns the estimate of the bytes of the entry of a
// statement with the text sql. The plan of a statement grows with its
// text: each token gives a node or an expression of a few hundred bytes.
func planEntryBytes(sql string) int { return 1<<10 + 32*len(sql) }

// cacheable reports whether the cache keeps the plan of the statement
// parsed: a statement of a class that ExecuteTx sends, whose text is at
// most planCacheMaxText bytes. DDL, the statements of authentication, the
// jobs, and the control statements bind at each run.
func cacheable(parsed *syntax.Parsed) bool {
	return len(parsed.Text) <= planCacheMaxText && parsed.Statement.Kind().Class().Sends(statements.RpcExecuteTx)
}

// lookup returns the plan of the statement parsed in tx, with the request
// req: from the cache when it has the plan, and else from a bind in tx,
// which fills the cache. A statement that the cache does not keep, and a
// statement of a transaction that wrote the catalog, bind and stay out of
// the cache. A bind that fails fills nothing.
func (c *planCache) lookup(tx bindSource, parsed *syntax.Parsed, req bind.Request) (cachedPlan, error) {
	if !cacheable(parsed) || tx.WroteCatalog() {
		c.bypasses.Add(1)
		b, err := bindStatement(tx, parsed, req)
		return cachedPlan{bound: b}, err
	}
	key := PlanCacheKey{
		CatalogVersion: tx.CatalogVersion(),
		TenantType:     req.Scope.TenantType,
		Query:          req.Query,
		ReadOnly:       req.ReadOnly,
		Paginated:      req.Paginated,
		SQL:            parsed.Text,
	}
	sh := c.shard(key)
	if e, ok := sh.get(key); ok {
		c.hits.Add(1)
		return cachedPlan{bound: e.bound, cached: true, crossed: e.filler != tenant.Key{} && defectOn(defectCrossesTenants), filler: e.filler}, nil
	}
	c.misses.Add(1)
	b, err := bindStatement(tx, parsed, req)
	if err != nil {
		return cachedPlan{}, err
	}
	e := planEntry{key: key, bound: b, size: planEntryBytes(key.SQL)}
	if defectOn(defectCrossesTenants) {
		e.filler = tx.Tenant()
	}
	sh.put(e)
	return cachedPlan{bound: b, cached: true}, nil
}

// shard returns the shard of the key k.
func (c *planCache) shard(k PlanCacheKey) *planShard {
	h := xxhash.Sum64String(k.SQL) ^ uint64(k.CatalogVersion)
	return &c.shards[h%planCacheShards]
}

// get returns the entry of the key k, which becomes the entry used most
// recently, and false when the shard has none.
func (s *planShard) get(k PlanCacheKey) (planEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	el, ok := s.entries[k]
	if !ok {
		return planEntry{}, false
	}
	s.order.MoveToFront(el)
	return *el.Value.(*planEntry), true
}

// put adds the entry e, and then evicts the entries used least recently
// while the shard has more than its part of planCacheEntries or of
// planCacheBytes. An entry that a request of the same key added meanwhile
// stays: the two plans are equal.
func (s *planShard) put(e planEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = map[PlanCacheKey]*list.Element{}
	}
	if _, ok := s.entries[e.key]; ok {
		return
	}
	s.entries[e.key] = s.order.PushFront(&e)
	s.bytes += e.size
	for len(s.entries) > planCacheEntries/planCacheShards || s.bytes > planCacheBytes/planCacheShards {
		last := s.order.Back()
		old := s.order.Remove(last).(*planEntry)
		delete(s.entries, old.key)
		s.bytes -= old.size
	}
}

// bindStatement binds the statement parsed in the catalog of tx, with the
// request req, and plans it.
func bindStatement(tx bindSource, parsed *syntax.Parsed, req bind.Request) (*CachedBound, error) {
	bound, err := bind.Bind(parsed, bindCatalog(tx, parsed), req)
	if err != nil {
		return nil, err
	}
	return &CachedBound{Params: bound.Params, Optionals: bound.Optionals, Plan: plan.Build(bound.Statement)}, nil
}

// bindCatalog returns the catalog in which the statement parsed binds in tx.
// The statements that change the definitions read the catalog through the
// transaction, and those reads have no source. A statement that the cache
// keeps has no such reads: a hit of the cache binds nothing, so a bind
// that recorded a read would make a miss and a hit read other keys.
func bindCatalog(tx bindSource, parsed *syntax.Parsed) bind.Catalog {
	c := bind.Catalog{Uses: tx.Catalog(), Snapshot: tx.SnapshotCatalog()}
	if !cacheable(parsed) {
		c.Reads = catalog.Get(func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) })
	}
	return c
}

// crossedTx is the transaction tx of a batch that runs a statement in the
// tenant tn, as the defect defectCrossesTenants says.
type crossedTx struct {
	*txn.Tx
	tn tenant.Key
}

func (c crossedTx) Tenant() tenant.Key { return c.tn }

// crossedRead is the read of a query that runs its statement in the tenant
// tn, as the defect defectCrossesTenants says.
type crossedRead struct {
	*queryRead
	tn tenant.Key
}

func (c crossedRead) Tenant() tenant.Key { return c.tn }

var (
	_ exec.Txn             = crossedTx{}
	_ exec.SnapshotContext = crossedRead{}
)
