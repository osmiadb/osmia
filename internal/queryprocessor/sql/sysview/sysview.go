// Package sysview reads the system views: the read-only virtual tables of
// the namespace system. The list of the views, their columns, and the rule
// of who reads each view are in the generated package systemviews. This
// package holds what reads each view, and the frame around the readers.
//
// The type handlers has one method for each view of the list, which returns
// the reader of the view, or nil for a view that this server does not
// build. A view added to the list does not compile until its method exists.
// catalog.SystemViewSpecOf is the one table of how a statement reads each
// view: whether the server builds it, in which modes of a Query a statement
// names it, and where it reads its rows. Bind checks the modes, and a Query
// over shards opens the shards that the source of the view names. The views
// that it builds are the views that have a reader here.
//
// A reader reads in a Context: the catalog and the keys as the statement
// reads them, at the snapshot of its Query. What a statement reads of a view
// is no read of a transaction: it decides no conflict, and EXPLAIN shows no
// row for it.
//
// The views of the definitions read the catalog alone. The views of totals
// (system.table_stats, system.stream_stats, system.queue_stats,
// system.consumer_stats) read the keys of every shard through
// SystemLookup, and sum them. The views of the tenants
// (system.table_tenants, system.stream_tenants, system.queue_tenants,
// system.consumer_tenants) read the tenant of the Query in the mode 1, and
// every tenant in the mode 3; they have no row without a tenant, and give
// the tenant type of each row.
//
// Each tenant view reader (system.table_tenants, system.stream_tenants,
// system.queue_tenants, system.consumer_tenants, and system.auto_increments)
// restricts its reads in the mode 1 to objects of the tenant type of the
// Query and to the tenant of the Query.
//
// Each key that a reader reads passes its turn through the account of the
// statement, so a read that grows with the catalog or with the data stops
// when the request is canceled, or the Query holds its snapshot past its
// limit. A reader holds no row: it passes each row on as it makes it.
//
// The view of the fences (system.tenant_fences) reads the fence of every
// fenced tenant, in the mode 3 alone. The view of the outboxes
// (system.outbox) reads the groups of the events of EMIT ASYNC INTO of
// every shard, in the mode 3 alone.
//
// The view of the counters of the AUTO_INCREMENT columns
// (system.auto_increments) reads the counters of the tenant of the Query in
// the mode 1, the counters without a tenant in the mode 2, and both, with
// every tenant, in the mode 3. It is the one view that a read-only
// transaction reads too, in the modes 1 and 2: the counters are keys of the
// one shard of the transaction, so the view reads them at its snapshot.
//
// The view of the jobs (system.jobs) reads the job records (0x06, 0x2a, 0x28,
// and auxiliary 0x2b statements and cursors) of the target Tenant Shard in
// the mode 1, of the Meta Shard and the Global Shard in the mode 2 (without
// reading any Tenant Shard), and of the Meta Shard, the Global Shard, and
// every Tenant Shard in the mode 3.
//
// The readers are in files by area: server.go reads system.server,
// definitions.go the views of the namespaces, the types, the tables, and
// the columns, indexes, links, and constraints of the tables, the Streams,
// and the Queues, streams.go the views of the Streams, queues.go the views
// of the Queues, consumers.go the views of the Consumers, schedules.go the
// views of the Schedules, tenant_fences.go the view of the fences,
// auto_increments.go the view of the counters, outbox.go the view of
// the outboxes, and jobs.go the view of the jobs.
package sysview

import (
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// LookupFunc scans the data keys of t in [lower, upper) across all shards
// that hold rows of t without recording conflict reads. With a nil t, it
// scans the keys on the Global Shard and on every Tenant Shard, which hold
// the events of the Streams, one shard after another.
type LookupFunc func(t *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error

// ShardLookupFunc scans the data keys in [lower, upper) on the Global Shard
// and then on each Data Shard, one shard after another, without recording
// conflict reads, and passes each key with the ID of its shard. It reads
// the keys that each shard holds under the same bytes, such as the state of
// the delivery of the events of EMIT ASYNC INTO on the shard.
type ShardLookupFunc func(lower, upper []byte, fn func(shardID ids.ShardID, key, value []byte) error) error

// JobsLookupFunc reads each shard selected by mode from a single consistent
// snapshot per shard without recording conflict reads: the single target
// Tenant Shard in ModeTenant, the Meta Shard and the Global Shard in
// ModeNoTenant (with no Tenant Shard access), and the Meta Shard, the Global
// Shard, and every Tenant Shard in ModeCrossTenant, each shard at most once.
type JobsLookupFunc func(mode catalog.QueryMode, fn func(shardID ids.ShardID, scan catalog.Scan) error) error

// Context is what a reader of a view reads, in one run of a statement.
type Context struct {
	// Catalog reads the definitions, and Look reads the keys, as the
	// statement reads them: at the snapshot of its Query. Neither records
	// a read.
	Catalog catalog.Reader
	Look    catalog.Scan
	// SystemLookup, when non-nil, reads the keys across every shard that
	// holds them, for the views of totals.
	SystemLookup LookupFunc
	// SystemShardLookup, when non-nil, reads the keys of each shard with
	// the ID of the shard.
	SystemShardLookup ShardLookupFunc
	// SystemJobsLookup, when non-nil, reads the job records of the shards
	// selected by the QueryMode.
	SystemJobsLookup JobsLookupFunc
	// Mode is the mode of the Query.
	Mode catalog.QueryMode
	// Tenant is the tenant of the Query, or the zero Key when it has none.
	Tenant tenant.Key
	// Acct is the account of the statement.
	Acct *account.Statement
	// Server is the state of the server.
	Server Server
	// Now is the time of the snapshot of the statement.
	Now time.Time

	// tenantTypes holds the name of each tenant type, as <schema>.<type>,
	// by its ID, once a reader asked for one.
	tenantTypes map[ids.TenantTypeID]string
}

// tenantTypeName returns the name of the tenant type id as <schema>.<type>.
// The first call reads the names of every type of the catalog.
func (c *Context) tenantTypeName(id ids.TenantTypeID) (string, error) {
	if c.tenantTypes == nil {
		names := map[ids.TenantTypeID]string{}
		err := eachNamespace(c, func(schema string, ns catalog.ObjectID) error {
			return c.names().Names(ns, func(name string, target catalog.NameTarget) error {
				if target.Kind != catalog.KindType {
					return nil
				}
				d, found, err := c.Catalog.Descriptor(target.ID)
				if err != nil {
					return err
				}
				if nt, ok := d.(*catalog.NominalType); found && ok && nt.IsTenant {
					names[ids.TenantTypeID(target.ID)] = schema + "." + name
				}
				return nil
			})
		})
		if err != nil {
			return "", err
		}
		c.tenantTypes = names
	}
	name, ok := c.tenantTypes[id]
	if !ok {
		return "", fmt.Errorf("the tenant type %d of a key has no name in the catalog", id)
	}
	return name, nil
}

// all reports whether the reader of a view of the tenants reads every
// tenant: in the mode 3. It reads the tenant of the Query otherwise.
func (c *Context) all() bool { return c.Mode == catalog.ModeCrossTenant }

// names returns a Scan of the keys of c, which passes each key through the
// account of c.
func (c *Context) names() catalog.Scan {
	return func(lower, upper []byte, fn func(key, value []byte) error) error {
		return c.Look(lower, upper, func(key, value []byte) error {
			if err := c.Acct.Pass(len(key) + len(value)); err != nil {
				return err
			}
			return fn(key, value)
		})
	}
}

// BackupHaltReason identifies why backup shipping and retention stopped
// permanently for system.server.backup_halt_reason.
type BackupHaltReason uint8

const (
	// BackupHaltHistoryConflict formats as "HISTORY_CONFLICT".
	BackupHaltHistoryConflict BackupHaltReason = iota + 1
	// BackupHaltDestinationMissing formats as "DESTINATION_MISSING".
	BackupHaltDestinationMissing
	// BackupHaltDestinationInUse formats as "DESTINATION_IN_USE".
	BackupHaltDestinationInUse
)

// BackupStats holds the backup status exposed by system.server.
type BackupStats struct {
	PendingWALBytes uint64
	Lag             opt.Val[time.Duration]
	HaltReason      opt.Val[BackupHaltReason]
	RestorableFrom  opt.Val[time.Time]
	RestorableTo    opt.Val[time.Time]
}

// Server is the state of the server that system.server shows, beyond the
// versions of the build.
type Server struct {
	// DatabaseHistory returns the database and history identity of this
	// instance, or None before initialization. readServer populates
	// database_id, history_number, and history_id from it.
	DatabaseHistory func() opt.Val[ids.DatabaseHistory]
	// InMemory is true when the server started with --in-memory.
	InMemory bool
	// MemoryLimit is the memory limit of the Go runtime, in bytes. 0 and
	// math.MaxInt64 mean no limit.
	MemoryLimit int64
	// DiskFree returns the free space of the disk of the data directory,
	// in bytes, or None when the server has no data directory or Statfs is
	// unsupported. It is nil for a server in memory.
	DiskFree func() (opt.Val[uint64], error)
	// DiskWriteStopBytes returns the threshold at which the server refuses
	// writes, in bytes. It is nil when no monitor is attached (0).
	DiskWriteStopBytes func() uint64
	// DiskSpaceLow reports whether the 72h/76h disk-space forecast is active.
	// It is nil when no monitor is attached (false).
	DiskSpaceLow func() bool
	// BackupStats returns the backup shipping status, halt reason, and
	// restorable range. It is nil when no backup destination is configured.
	BackupStats func() BackupStats
	// ConsumerWorkers returns the number of the Consume streams that are
	// connected to the Consumer or the Queue id. It is nil for a server
	// that connects none.
	ConsumerWorkers func(id catalog.ObjectID) uint64
	// OutboxLastError returns the reason of the error of the last try of
	// the delivery of the group g of the events of EMIT ASYNC INTO of the
	// shard shardID, when the try waits for an error. It is nil for a
	// server that sends no such event.
	OutboxLastError func(shardID ids.ShardID, g outboxkey.OutboxGroup) (reason string, ok bool)
	// TokenLastUsed returns the node-local last_used_at timestamp recorded for
	// static token id, if any. It is nil when token usage tracking is absent.
	TokenLastUsed func(id ids.ObjectID) (time.Time, bool)
	// TokenIssuerStats returns the node-local JWKS fetch status rows for
	// registered token issuers. It is nil when no JWKS manager is attached.
	TokenIssuerStats func() []TokenIssuerStat
	// Queries returns the node-local running queries and transactions for
	// system.queries, already ordered by (started_at, id). It is nil when no
	// registry is attached.
	Queries func() []QueryStat
	// Watches returns the node-local waiting Watch streams for system.watches,
	// already ordered by (started_at, id). It is nil when no registry is
	// attached.
	Watches func() []WatchStat
	// StatementStatsStreams opens ordered per-shard streams of visible
	// statement_stats (0x07) entries merged with unsaved leader deltas. It is
	// nil when statement statistics collection is disabled.
	StatementStatsStreams func() ([]StatementStatsStream, error)
	// TenantStatsStreams opens ordered per-shard streams of visible
	// tenant_stats (0x25) entries merged with unsaved leader deltas and
	// filtered by a single ShardMap epoch. It is nil when tenant statistics
	// collection is disabled.
	TenantStatsStreams func() ([]TenantStatsStream, error)
}

// WithYield returns a copy of s whose non-nil callbacks invoke yield before
// running so a heavy statement releases its seat before waiting on node locks
// or opening shard snapshots.
func (s Server) WithYield(yield func()) Server {
	if yield == nil {
		return s
	}
	if s.DiskFree != nil {
		fn := s.DiskFree
		s.DiskFree = func() (opt.Val[uint64], error) { yield(); return fn() }
	}
	if s.DiskWriteStopBytes != nil {
		fn := s.DiskWriteStopBytes
		s.DiskWriteStopBytes = func() uint64 { yield(); return fn() }
	}
	if s.DiskSpaceLow != nil {
		fn := s.DiskSpaceLow
		s.DiskSpaceLow = func() bool { yield(); return fn() }
	}
	if s.DatabaseHistory != nil {
		fn := s.DatabaseHistory
		s.DatabaseHistory = func() opt.Val[ids.DatabaseHistory] { yield(); return fn() }
	}
	if s.BackupStats != nil {
		fn := s.BackupStats
		s.BackupStats = func() BackupStats { yield(); return fn() }
	}
	if s.ConsumerWorkers != nil {
		fn := s.ConsumerWorkers
		s.ConsumerWorkers = func(id catalog.ObjectID) uint64 { yield(); return fn(id) }
	}
	if s.OutboxLastError != nil {
		fn := s.OutboxLastError
		s.OutboxLastError = func(shardID ids.ShardID, g outboxkey.OutboxGroup) (string, bool) {
			yield()
			return fn(shardID, g)
		}
	}
	if s.TokenLastUsed != nil {
		fn := s.TokenLastUsed
		s.TokenLastUsed = func(id catalog.ObjectID) (time.Time, bool) { yield(); return fn(id) }
	}
	if s.TokenIssuerStats != nil {
		fn := s.TokenIssuerStats
		s.TokenIssuerStats = func() []TokenIssuerStat { yield(); return fn() }
	}
	if s.Queries != nil {
		fn := s.Queries
		s.Queries = func() []QueryStat { yield(); return fn() }
	}
	if s.Watches != nil {
		fn := s.Watches
		s.Watches = func() []WatchStat { yield(); return fn() }
	}
	if s.StatementStatsStreams != nil {
		fn := s.StatementStatsStreams
		s.StatementStatsStreams = func() ([]StatementStatsStream, error) { yield(); return fn() }
	}
	if s.TenantStatsStreams != nil {
		fn := s.TenantStatsStreams
		s.TenantStatsStreams = func() ([]TenantStatsStream, error) { yield(); return fn() }
	}
	return s
}

// QueryTenant pairs a tenant key with the snapshot tenant type name recorded
// when the query started.
type QueryTenant struct {
	Key      tenant.Key
	TypeName string
}

// QueryStat is one node-local running query or transaction row for
// system.queries.
type QueryStat struct {
	ID                 uuid.UUID
	Kind               string
	Tenant             opt.Val[QueryTenant]
	Tag                opt.Val[ids.Tag]
	RoleNames          []string
	TokenName          opt.Val[string]
	TokenIssuerName    opt.Val[string]
	Subject            opt.Val[string]
	StartedAt          time.Time
	State              string
	Statement          opt.Val[string]
	StatementTruncated bool
}

// WatchStat is one node-local waiting Watch row for system.watches.
type WatchStat struct {
	ID                 uuid.UUID
	NodeID             string
	ShardID            ids.ShardID
	Tenant             opt.Val[QueryTenant]
	Tag                opt.Val[ids.Tag]
	RoleNames          []string
	TokenName          opt.Val[string]
	TokenIssuerName    opt.Val[string]
	Subject            opt.Val[string]
	StartedAt          time.Time
	Fingerprint        string
	Statement          string
	StatementTruncated bool
	ReadRecordBytes    uint64
	ReadsShared        bool
}

// TokenIssuerStat is one node-local JWKS fetch status row for
// system.token_issuer_stats.
type TokenIssuerStat struct {
	Name             string
	NodeID           string
	JwksFetchFailing bool
	JwksFetchedAt    opt.Val[time.Time]
}

// Reader reads the rows of a view in a Context, each as its values in the
// order of the columns of the view.
type Reader = systemviews.Reader[*Context, []types.Value]

// views holds the reader of each view.
var views = systemviews.NewReaders[*Context, types.Value](handlers{})

// Read calls yield with each row of the view v that the context c sees, as
// its values in the order of the columns of v. It stops at the first error
// of yield, and returns it. v is a view that catalog.SystemViewSpecOf
// reports as built.
func Read(v systemviews.View, c *Context, yield func(row []types.Value) error) error {
	r := views.Of(v)
	if r == nil {
		return errors.New("read the view " + v.String() + ", which this server does not build")
	}
	return r(c, yield)
}

// handlers has the reader of each view. A method that returns nil is a
// view that this server does not build.
type handlers struct{}

func (handlers) Server(systemviews.View) systemviews.Reader[*Context, systemviews.ServerRow[types.Value]] {
	return readServer
}

func (handlers) Schemas(systemviews.View) systemviews.Reader[*Context, systemviews.SchemasRow[types.Value]] {
	return readSchemas
}

func (handlers) Types(systemviews.View) systemviews.Reader[*Context, systemviews.TypesRow[types.Value]] {
	return readTypes
}

func (handlers) Tables(systemviews.View) systemviews.Reader[*Context, systemviews.TablesRow[types.Value]] {
	return readTables
}

func (handlers) TableStats(systemviews.View) systemviews.Reader[*Context, systemviews.TableStatsRow[types.Value]] {
	return readTableStats
}

func (handlers) TableTenants(systemviews.View) systemviews.Reader[*Context, systemviews.TableTenantsRow[types.Value]] {
	return readTableTenants
}

func (handlers) TenantFences(systemviews.View) systemviews.Reader[*Context, systemviews.TenantFencesRow[types.Value]] {
	return readTenantFences
}

func (handlers) Columns(systemviews.View) systemviews.Reader[*Context, systemviews.ColumnsRow[types.Value]] {
	return readColumns
}

func (handlers) AutoIncrements(systemviews.View) systemviews.Reader[*Context, systemviews.AutoIncrementsRow[types.Value]] {
	return readAutoIncrements
}

func (handlers) Indexes(systemviews.View) systemviews.Reader[*Context, systemviews.IndexesRow[types.Value]] {
	return readIndexes
}

func (handlers) Links(systemviews.View) systemviews.Reader[*Context, systemviews.LinksRow[types.Value]] {
	return readLinks
}

func (handlers) Constraints(systemviews.View) systemviews.Reader[*Context, systemviews.ConstraintsRow[types.Value]] {
	return readConstraints
}

func (handlers) Cluster(systemviews.View) systemviews.Reader[*Context, systemviews.ClusterRow[types.Value]] {
	return nil
}

func (handlers) Shards(systemviews.View) systemviews.Reader[*Context, systemviews.ShardsRow[types.Value]] {
	return nil
}

func (handlers) Settings(systemviews.View) systemviews.Reader[*Context, systemviews.SettingsRow[types.Value]] {
	return nil
}

func (handlers) Events(systemviews.View) systemviews.Reader[*Context, systemviews.EventsRow[types.Value]] {
	return readEvents
}

func (handlers) EventStats(systemviews.View) systemviews.Reader[*Context, systemviews.EventStatsRow[types.Value]] {
	return readEventStats
}

func (handlers) EventTenants(systemviews.View) systemviews.Reader[*Context, systemviews.EventTenantsRow[types.Value]] {
	return readEventTenants
}

func (handlers) Streams(systemviews.View) systemviews.Reader[*Context, systemviews.StreamsRow[types.Value]] {
	return readStreams
}

func (handlers) StreamStats(systemviews.View) systemviews.Reader[*Context, systemviews.StreamStatsRow[types.Value]] {
	return readStreamStats
}

func (handlers) StreamTenants(systemviews.View) systemviews.Reader[*Context, systemviews.StreamTenantsRow[types.Value]] {
	return readStreamTenants
}

func (handlers) Queues(systemviews.View) systemviews.Reader[*Context, systemviews.QueuesRow[types.Value]] {
	return readQueues
}

func (handlers) QueueStats(systemviews.View) systemviews.Reader[*Context, systemviews.QueueStatsRow[types.Value]] {
	return readQueueStats
}

func (handlers) QueueTenants(systemviews.View) systemviews.Reader[*Context, systemviews.QueueTenantsRow[types.Value]] {
	return readQueueTenants
}

func (handlers) Consumers(systemviews.View) systemviews.Reader[*Context, systemviews.ConsumersRow[types.Value]] {
	return readConsumers
}

func (handlers) ConsumerStats(systemviews.View) systemviews.Reader[*Context, systemviews.ConsumerStatsRow[types.Value]] {
	return readConsumerStats
}

func (handlers) ConsumerTenants(systemviews.View) systemviews.Reader[*Context, systemviews.ConsumerTenantsRow[types.Value]] {
	return readConsumerTenants
}

func (handlers) Outbox(systemviews.View) systemviews.Reader[*Context, systemviews.OutboxRow[types.Value]] {
	return readOutbox
}

func (handlers) Schedules(systemviews.View) systemviews.Reader[*Context, systemviews.SchedulesRow[types.Value]] {
	return readSchedules
}

func (handlers) ScheduleStats(systemviews.View) systemviews.Reader[*Context, systemviews.ScheduleStatsRow[types.Value]] {
	return readScheduleStats
}

func (handlers) Jobs(systemviews.View) systemviews.Reader[*Context, systemviews.JobsRow[types.Value]] {
	return readJobs
}

func (handlers) Queries(systemviews.View) systemviews.Reader[*Context, systemviews.QueriesRow[types.Value]] {
	return readQueries
}

func (handlers) Watches(systemviews.View) systemviews.Reader[*Context, systemviews.WatchesRow[types.Value]] {
	return readWatches
}

func (handlers) StatementStats(systemviews.View) systemviews.Reader[*Context, systemviews.StatementStatsRow[types.Value]] {
	return readStatementStats
}

func (handlers) TenantStats(systemviews.View) systemviews.Reader[*Context, systemviews.TenantStatsRow[types.Value]] {
	return readTenantStats
}

func (handlers) Tokens(systemviews.View) systemviews.Reader[*Context, systemviews.TokensRow[types.Value]] {
	return readTokens
}

func (handlers) TokenIssuers(systemviews.View) systemviews.Reader[*Context, systemviews.TokenIssuersRow[types.Value]] {
	return readTokenIssuers
}

func (handlers) TokenIssuerStats(systemviews.View) systemviews.Reader[*Context, systemviews.TokenIssuerStatsRow[types.Value]] {
	return readTokenIssuerStats
}

func (handlers) Roles(systemviews.View) systemviews.Reader[*Context, systemviews.RolesRow[types.Value]] {
	return readRoles
}

func (handlers) Grants(systemviews.View) systemviews.Reader[*Context, systemviews.GrantsRow[types.Value]] {
	return readGrants
}
