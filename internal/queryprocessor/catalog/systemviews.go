package catalog

import "github.com/osmiadb/osmia/internal/gen/defs/systemviews"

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

// SystemViewSpecOf returns the spec of the system view v. It is the one
// table of how each view is read: the binder checks the modes against it,
// and the Query over shards opens the shards that its Source names.
func SystemViewSpecOf(v systemviews.View) SystemViewSpec {
	switch v {
	case systemviews.Schemas, systemviews.Types, systemviews.Tables,
		systemviews.Columns, systemviews.Indexes, systemviews.Links, systemviews.Constraints,
		systemviews.Streams, systemviews.Queues, systemviews.Consumers, systemviews.Schedules:
		return metaOnly
	case systemviews.Roles, systemviews.Grants, systemviews.Tokens, systemviews.TokenIssuers:
		return notBuilt(metaOnly)
	case systemviews.Server:
		return nodeState
	case systemviews.Settings, systemviews.Cluster, systemviews.Shards,
		systemviews.StatementStats, systemviews.Queries:
		return notBuilt(nodeState)
	case systemviews.TableStats, systemviews.StreamStats, systemviews.QueueStats, systemviews.ConsumerStats, systemviews.ScheduleStats:
		return totals
	case systemviews.TableTenants, systemviews.StreamTenants, systemviews.QueueTenants, systemviews.ConsumerTenants:
		return tenantRows
	case systemviews.AutoIncrements:
		s := dualPartitions
		s.AllowReadOnlyTx = true
		return s
	case systemviews.Jobs:
		return notBuilt(dualPartitions)
	case systemviews.TenantFences:
		return crossTenantOnly
	case systemviews.Outbox:
		s := crossTenantOnly
		s.Source = SourceDualPartition
		return notBuilt(s)
	}
	return SystemViewSpec{}
}
