// Package keyroute holds what the Query Processor knows of each kind of key
// of the KV Store to route a read of it: the shard that holds the keys of
// the kind, which also says whether they are the data of the rows of a
// table, and whether they begin with the ID of an object. A kind with the
// placement ShardOwned has no such shard, and a read of several shards fails
// closed on it.
//
// One table gives these facts for every kind of the list of keys. exhaustruct
// in golangci-lint (not the Go compiler) fails on a new kind until the table
// gives its facts, so no code routes a kind by a fallback that it did not
// choose.
package keyroute

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// Placement is the shard that holds the keys of a kind, in a read of
// several shards.
type Placement uint8

// The placements of the kinds.
const (
	// Meta is the Meta Shard: the catalog, the ShardMap, the state of the
	// cluster, and the table job leases.
	Meta Placement = iota + 1
	// Global is the Global Shard, or the Meta Shard for a read without the
	// Global Shard.
	Global
	// PerShard marks a kind whose keys live independently on each shard (the
	// Meta Shard, the Global Shard, and each Data Shard) under overlapping
	// bytes, so a point read has no single owning shard and a scan reads every
	// shard.
	PerShard
	// Stream is the Data Shard of the tenant of the key, or the Global Shard
	// for a key with no tenant: the events of a Stream and the state of a
	// Consumer. Each shard has its own stream_meta keys and its own keys of
	// the state of a Consumer on the shard, under the prefix of no tenant.
	Stream
	// Fence is the Data Shard of the tenant of the key, which every key of
	// the kind has.
	Fence
	// TenantOnly is the Data Shard of the tenant of the key, which every key
	// of the kind has (for example tenant_job).
	TenantOnly
	// TenantOrGlobal is the Data Shard of the tenant of the key, or the
	// Global Shard for a key with no tenant.
	TenantOrGlobal
	// Outbox is the shard of the party of the key: the Data Shard of a
	// tenant, or the Global Shard for no tenant. The outbox_meta keys of the
	// state of the delivery are on each shard under the same bytes.
	Outbox
	// RowData is the Data Shard of the tenant of the key, or the shard of
	// the tables without a tenant column for a table without one: the data
	// of the rows of a table, which are its rows, its row ID map, its row
	// cells, and the entries of its indexes and of its unique constraints.
	// The projection of the SHARED tables holds these keys of each SHARED
	// table.
	RowData
	// Table is the Data Shard of the tenant of the key, or the shard of the
	// tables without a tenant column for a table without one: the other
	// keys of a table but its counters.
	Table
	// TableCounter is the Data Shard of the tenant of the key, or the Global
	// Shard for a table without a tenant column: the projection of the
	// SHARED tables holds no counter.
	TableCounter
	// ShardOwned marks a kind whose owning shard is not uniquely routable
	// through MultiView from key bytes alone because writers and replicas
	// access it on shard-specific Storage.View()s. A key-routed read through
	// MultiView (SnapshotLookup* or SnapshotCursor) returns an error.
	// MultiView.SystemJobsLookup, which gives system.jobs the job records, is
	// a per-shard read: it scans each shard directly, without key routing.
	ShardOwned
)

// Route is what the Query Processor knows of the keys of one kind.
type Route struct {
	Placement Placement
	// Object is true when the keys begin with the ID of an object: the
	// table of a row or of an entry, the Stream of an event, the object of
	// a descriptor, or the namespace of a name.
	Object bool
}

// RowData reports whether the keys are the data of the rows of a table.
func (r Route) RowData() bool { return r.Placement == RowData }

var (
	meta           = Route{Placement: Meta}
	metaObject     = Route{Placement: Meta, Object: true}
	global         = Route{Placement: Global}
	perShard       = Route{Placement: PerShard}
	stream         = Route{Placement: Stream}
	tenantOnly     = Route{Placement: TenantOnly}
	tenantOrGlobal = Route{Placement: TenantOrGlobal}
	outbox         = Route{Placement: Outbox}
	table          = Route{Placement: Table}
	tableCounter   = Route{Placement: TableCounter}
	rowData        = Route{Placement: RowData, Object: true}
	shardOwned     = Route{Placement: ShardOwned}
)

var routes = keys.NewTable(keys.Cases[Route]{
	TableRow:          rowData,
	IndexEntry:        rowData,
	UniqueEntry:       rowData,
	AutoIncrement:     tableCounter,
	IdempotencyKey:    shardOwned,
	Job:               shardOwned,
	StatementStats:    perShard,
	Descriptor:        metaObject,
	Name:              metaObject,
	IdCounter:         meta,
	ConsumerState:     stream,
	Role:              meta,
	Grant:             meta,
	Token:             meta,
	Issuer:            meta,
	TokenHash:         meta,
	ClusterState:      meta,
	StreamEnd:         shardOwned,
	ColumnarPart:      shardOwned,
	ColumnarWatermark: table,
	ShardMap:          meta,
	RowIdCounter:      tableCounter,
	RowIdMap:          rowData,
	ColumnarMark:      table,
	StreamEvent:       Route{Placement: Stream, Object: true},
	StreamMeta:        stream,
	ScheduleState:     global,
	TenantFence:       Route{Placement: Fence},
	OutboxMeta:        outbox,
	OutboxPayload:     outbox,
	InboxDedup:        outbox,
	RetiredDedup:      outbox,
	ControlState:      meta,
	DatabaseId:        meta,
	TenantStats:       stream,
	JobProgress:       shardOwned,
	TenantJob:         tenantOnly,
	TableJobLease:     meta,
	ActiveDmlJob:      tenantOrGlobal,
	JobData:           shardOwned,
	RowCell:           rowData,
	StampSigningKey:   meta,
	EventEntry:        Route{Placement: Stream, Object: true},
	EventMeta:         stream,
})

// Of returns the route of the keys of the kind k, or the zero Route for
// the zero Kind.
func Of(k keys.Kind) Route { return routes.Get(k) }

// Key returns the kind of key and its route. found is false when no tag
// begins key.
func Key(key []byte) (k keys.Kind, r Route, found bool) {
	k, found = keys.KindOf(key)
	if !found {
		return keys.Kind{}, Route{}, false
	}
	return k, routes.Get(k), true
}

// Object returns the kind of key, and the ID of the object at its start. The
// ID is 0 when the keys of the kind do not begin with the ID of an object,
// and when key ends before the ID.
func Object(key []byte) (keys.Kind, ids.ObjectID) {
	kind, id, ok := keyspace.GroupID(key)
	if ok && routes.Get(kind).Object {
		return kind, ids.ObjectID(id)
	}
	return kind, 0
}

// RowDataTable returns the table of key when key is of the data of the rows
// of a table, and false otherwise.
func RowDataTable(key []byte) (ids.ObjectID, bool) {
	kind, id, ok := keyspace.GroupID(key)
	if !ok || !routes.Get(kind).RowData() {
		return 0, false
	}
	return ids.ObjectID(id), true
}
