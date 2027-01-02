package catalog

import (
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// SystemViewSource is where a system view reads its rows.
type SystemViewSource uint8

// The sources of the system views.
const (
	// SourceMetaOnly is a view of the definitions of the catalog. It reads
	// the catalog of the Meta Shard alone, and opens no Data Shard.
	SourceMetaOnly SystemViewSource = iota + 1
	// SourceNode is a view of the state of the node that answers, or of
	// the cluster as the node knows it. It reads no shard.
	SourceNode
	// SourceAllShards is a view of totals: it sums what the Global Shard
	// and every Tenant Shard hold.
	SourceAllShards
	// SourceTenantShards is a view with a row for each tenant. It reads
	// the Tenant Shards alone, and has no row without a tenant.
	SourceTenantShards
	// SourceDualPartition is a view with the rows of the tenants on the
	// Tenant Shards and the rows without a tenant on the Global Shard.
	SourceDualPartition
)

// QueryMode is the mode of a Query, which decides the rows of the tenants
// that it reads.
type QueryMode uint8

// The modes of a Query.
const (
	// ModeTenant is the mode 1: a Query with a tenant, which reads the rows
	// of its tenant.
	ModeTenant QueryMode = iota + 1
	// ModeNoTenant is the mode 2: a Query without a tenant and without
	// CROSS TENANT, which reads the rows without a tenant.
	ModeNoTenant
	// ModeCrossTenant is the mode 3: a CROSS TENANT query, which reads the
	// rows of every tenant.
	ModeCrossTenant
)

// SystemViewSpec is how a statement reads a system view: where the view
// reads its rows, and in which modes of a Query a statement can name it.
type SystemViewSpec struct {
	// Built is false for a view that this server does not read. A
	// statement that names it fails with UNIMPLEMENTED before it runs.
	Built bool
	// Category classifies the view for authorization checks across modes.
	Category authz.SystemViewCategory
	// Source is where the view reads its rows.
	Source SystemViewSource
	// AllowMode1, AllowMode2, and AllowMode3 tell in which modes a Query
	// reads the view. In another mode, the statement fails with
	// INVALID_REQUEST.
	AllowMode1, AllowMode2, AllowMode3 bool
	// AllowReadOnlyTx tells whether a statement of a read-only transaction
	// reads the view, besides Query, in the modes of a Query that the view
	// allows without CROSS TENANT. The view then reads the snapshot of the
	// one shard of the transaction alone.
	AllowReadOnlyTx bool
}

// Allows reports whether a Query of the mode m reads the view.
func (s SystemViewSpec) Allows(m QueryMode) bool {
	switch m {
	case ModeTenant:
		return s.AllowMode1
	case ModeNoTenant:
		return s.AllowMode2
	case ModeCrossTenant:
		return s.AllowMode3
	}
	return false
}

// The specs of the system views by their kind.
var (
	metaOnly       = SystemViewSpec{Built: true, Source: SourceMetaOnly, AllowMode2: true}
	nodeState      = SystemViewSpec{Built: true, Source: SourceNode, AllowMode2: true}
	totals         = SystemViewSpec{Built: true, Source: SourceAllShards, AllowMode2: true}
	tenantRows     = SystemViewSpec{Built: true, Source: SourceTenantShards, AllowMode1: true, AllowMode3: true}
	dualPartitions = SystemViewSpec{Built: true, Source: SourceDualPartition, AllowMode1: true, AllowMode2: true, AllowMode3: true}
	// crossTenantOnly are the views of the operation of every tenant, which
	// only a CROSS TENANT query reads.
	crossTenantOnly = SystemViewSpec{Built: true, Source: SourceTenantShards, AllowMode3: true}
)

// notBuilt returns s for a view that this server does not read.
func notBuilt(s SystemViewSpec) SystemViewSpec {
	s.Built = false
	return s
}

func withCategory(s SystemViewSpec, cat authz.SystemViewCategory) SystemViewSpec {
	s.Category = cat
	return s
}

// systemViewSpecs is the one table of how each view is read: the binder
// checks the modes against it, and the Query over shards opens the shards
// that its Source names.
var systemViewSpecs = systemviews.NewTable(systemviews.Cases[SystemViewSpec]{
	Server:           withCategory(nodeState, authz.Category2),
	Cluster:          withCategory(notBuilt(nodeState), authz.Category2),
	Shards:           withCategory(notBuilt(nodeState), authz.Category2),
	Settings:         withCategory(notBuilt(nodeState), authz.Category2),
	Schemas:          withCategory(metaOnly, authz.Category1A),
	Types:            withCategory(metaOnly, authz.Category1A),
	Tables:           withCategory(metaOnly, authz.Category1A),
	TableStats:       withCategory(totals, authz.Category2),
	TableTenants:     withCategory(tenantRows, authz.Category3A),
	TenantFences:     withCategory(crossTenantOnly, authz.Category3B),
	Columns:          withCategory(metaOnly, authz.Category1A),
	AutoIncrements:   withCategory(withReadOnlyTx(dualPartitions), authz.Category4),
	Indexes:          withCategory(metaOnly, authz.Category1A),
	Links:            withCategory(metaOnly, authz.Category1A),
	Constraints:      withCategory(metaOnly, authz.Category1A),
	Events:           withCategory(metaOnly, authz.Category1A),
	EventStats:       withCategory(totals, authz.Category2),
	EventTenants:     withCategory(tenantRows, authz.Category3A),
	Streams:          withCategory(metaOnly, authz.Category1A),
	StreamStats:      withCategory(totals, authz.Category2),
	StreamTenants:    withCategory(tenantRows, authz.Category3A),
	Queues:           withCategory(metaOnly, authz.Category1A),
	QueueStats:       withCategory(totals, authz.Category2),
	QueueTenants:     withCategory(tenantRows, authz.Category3A),
	Consumers:        withCategory(metaOnly, authz.Category1A),
	ConsumerStats:    withCategory(totals, authz.Category2),
	ConsumerTenants:  withCategory(tenantRows, authz.Category3A),
	Outbox:           withCategory(withSource(crossTenantOnly, SourceDualPartition), authz.Category3B),
	Schedules:        withCategory(metaOnly, authz.Category1A),
	ScheduleStats:    withCategory(totals, authz.Category2),
	Jobs:             withCategory(dualPartitions, authz.Category4),
	Queries:          withCategory(nodeState, authz.Category2),
	Watches:          withCategory(nodeState, authz.Category2),
	StatementStats:   withCategory(nodeState, authz.Category2),
	TenantStats:      withCategory(withSource(crossTenantOnly, SourceDualPartition), authz.Category3B),
	Tokens:           withCategory(metaOnly, authz.Category1B),
	TokenIssuers:     withCategory(metaOnly, authz.Category1B),
	TokenIssuerStats: withCategory(nodeState, authz.Category2),
	Roles:            withCategory(metaOnly, authz.Category1B),
	Grants:           withCategory(metaOnly, authz.Category1B),
})

// withReadOnlyTx returns s for a view that a read-only transaction also
// reads.
func withReadOnlyTx(s SystemViewSpec) SystemViewSpec {
	s.AllowReadOnlyTx = true
	return s
}

// withSource returns s for a view that reads its rows from source.
func withSource(s SystemViewSpec, source SystemViewSource) SystemViewSpec {
	s.Source = source
	return s
}

// SystemViewSpecOf returns the spec of the system view v.
func SystemViewSpecOf(v systemviews.View) SystemViewSpec { return systemViewSpecs.Get(v) }

// SystemViewValidName returns the validated identifier name of system view v.
func SystemViewValidName(v systemviews.View) (types.ValidName, error) {
	return types.ParseName("system view", v.Name())
}
