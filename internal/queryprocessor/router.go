package queryprocessor

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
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
	ID() ids.ShardID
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
	CatchUpCatalog(ctx context.Context, minVersion logentry.LSN, shardIDs ...ids.ShardID) error
	// DropOutbox discards the undelivered events of EMIT ASYNC INTO that
	// d names, on each Data Shard that holds such events, and returns the
	// number of the events that it discarded on each shard where it
	// discarded any. A failure before it changed a shard returns the error
	// of that shard, such as LEADER_UNAVAILABLE, and a failure after it
	// returns COMMIT_RESULT_UNKNOWN.
	DropOutbox(ctx context.Context, d OutboxDrop) ([]ShardDiscardCount, error)
}

// OutboxDrop is what a DROP OUTBOX discards: the undelivered events of
// EMIT ASYNC INTO of the sender Tenant for FROM, or for the receiver Tenant
// for TO (To is true), and only those to the Stream or the Queue Target
// when HasTarget is true. keyspace.NoTenant is the Global Shard as a
// sender, and the Streams and the Queues without TENANT KEY as a receiver.
type OutboxDrop struct {
	To        bool
	Tenant    keyspace.Tenant
	HasTarget bool
	Target    uint64
}

// ShardDiscardCount is the number of the events that a DROP OUTBOX
// discarded on one shard.
type ShardDiscardCount struct {
	ShardID ids.ShardID
	Count   uint64
}

// singleShard is the default 1-shard adapter backing Processor when Config.Router
// is nil.
type singleShard struct {
	reader *reader
}

func (s singleShard) ID() ids.ShardID                { return shardmap.GlobalID }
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

func (r singleShardRouter) CatchUpCatalog(ctx context.Context, minVersion logentry.LSN, _ ...ids.ShardID) error {
	committed, err := r.MetaCatalogVersion(ctx)
	if err != nil {
		return err
	}
	if minVersion > committed {
		return futureCatalogVersionError(minVersion, committed)
	}
	return nil
}

// DropOutbox fails with UNIMPLEMENTED: a Processor without a router of
// shards sends no event of EMIT ASYNC INTO to another shard.
func (singleShardRouter) DropOutbox(context.Context, OutboxDrop) ([]ShardDiscardCount, error) {
	return nil, dberr.New(reasons.Unimplemented, "this server runs DROP OUTBOX only with the shards of a node")
}

func futureCatalogVersionError(requested, committed logentry.LSN) error {
	return dberr.New(reasons.InvalidValue, fmt.Sprintf("the requested x-osmia-min-catalog-version %d exceeds the committed catalog version %d", requested, committed))
}

func (p *Processor) catchUpCatalog(ctx context.Context, shardIDs ...ids.ShardID) error {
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
