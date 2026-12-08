// Package sysview reads the system views: the read-only virtual tables of
// the namespace system. The list of the views, their columns, and the rule
// of who reads each view are in the generated package systemviews. This
// package holds what reads each view, and the frame around the readers.
//
// The type handlers has one method for each view of the list, which returns
// the reader of the view, or nil for a view that this server does not
// build. A view added to the list does not compile until its method exists.
// Built tells bind whether a statement can name a view, so a statement on a
// view that the server does not build fails with UNIMPLEMENTED before it
// runs.
//
// A reader reads in a Context: the catalog and the keys as the statement
// reads them, at the snapshot of its transaction, with the writes of the
// transaction over it. So a definition that the transaction changed shows
// in the views of its later statements. What a statement reads of a view
// is no read of its transaction: it decides no conflict, and EXPLAIN shows
// no row for it. When SystemLookup is set, system.tables reads the data keys
// of each table through SystemLookup instead of Look so table sizes aggregate
// across all shards without recording conflicts. The rows of an Append-Only
// table are in the Columnar Store, and system.tables and
// system.table_tenants measure them through ColumnarLookup and Columnar in
// the same way.
//
// Read applies the rule of the view to the rows of its reader. A view of
// the rule AccessTenant has the column tenant, and a transaction with a
// tenant ID sees only the rows of its tenant: Read drops each other row,
// whatever the reader passes. A reader can still narrow what it reads to
// the tenant of the context.
//
// Each key that a reader reads passes its turn through the account of the
// statement, so a read that grows with the catalog or with the data stops
// when the request is canceled, or the transaction holds its snapshot past
// its limit. A reader holds no row: it passes each row on as it makes it.
// The reader of system.table_tenants holds the size of each tenant of an
// Append-Only table until it read the table, in the working memory of the
// statement: the rows of the tenants are in no order of their tenants.
//
// The readers are in files by area: server.go reads system.server,
// definitions.go the views of the namespaces, the tables, and their
// columns, indexes, and constraints, streams.go the views of the Streams,
// and consumers.go the views of the Consumers.
package sysview

import (
	"errors"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// LookupFunc scans the data keys of t in [lower, upper) across all shards
// that hold rows of t without recording conflict reads. With a nil t, it
// scans the keys on Shard 0 and on every Data Shard, which hold the events
// of the Streams, one shard after another.
type LookupFunc func(t *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error

// ColumnarLookupFunc calls fn with each row of the Append-Only table t, of
// every tenant, across the shards that hold its rows, without recording
// conflict reads.
type ColumnarLookupFunc func(t *catalog.Table, fn func(txn.ColumnarRow) error) error

// Context is what a reader of a view reads, in one run of a statement.
type Context struct {
	// Catalog reads the definitions, and Look reads the keys, as the
	// statement reads them: at the snapshot of its transaction, with the
	// writes of the transaction over it. Neither records a read of the
	// transaction.
	Catalog catalog.Reader
	Look    catalog.Scan
	// SystemLookup, when non-nil, reads table data keys for system.tables
	// across all relevant shards without recording conflict reads.
	SystemLookup LookupFunc
	// Columnar reads the rows of the Append-Only tables as the statement
	// reads them, and records no read. ColumnarLookup, when non-nil, reads
	// the rows of an Append-Only table for system.tables across all the
	// shards that hold them, as SystemLookup reads the keys of a table.
	Columnar       access.ColumnarTxn
	ColumnarLookup ColumnarLookupFunc
	// Tenant is the tenant ID of the transaction, or the zero ID when it
	// has none.
	Tenant tenant.ID
	// Acct is the account of the statement.
	Acct *account.Statement
	// Server is the state of the server.
	Server Server
	// Now is the transaction time of the statement.
	Now time.Time
}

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

// Server is the state of the server that system.server shows, beyond the
// versions of the build.
type Server struct {
	// InMemory is true when the server started with --in-memory.
	InMemory bool
	// MemoryLimit is the memory limit of the Go runtime, in bytes. 0 and
	// math.MaxInt64 mean no limit.
	MemoryLimit int64
	// DiskFree returns the free space of the disk of the data directory,
	// in bytes. It is nil for a server in memory, which has no data
	// directory.
	DiskFree func() (uint64, error)
	// ConsumerWorkers returns the number of the Consume streams that are
	// connected to the Consumer id. It is nil for a server that connects
	// none.
	ConsumerWorkers func(id catalog.ObjectID) uint64
}

// Reader reads the rows of a view in a Context, each as its values in the
// order of the columns of the view.
type Reader = systemviews.Reader[*Context, []types.Value]

// views holds the reader of each view.
var views = systemviews.NewTable[*Context, types.Value](handlers{})

// Built reports whether this server reads the view v.
func Built(v systemviews.View) bool { return views.Of(v) != nil }

// Read calls yield with each row of the view v that the context c sees, as
// its values in the order of the columns of v. It stops at the first error
// of yield, and returns it. v is a view that Built reports.
func Read(v systemviews.View, c *Context, yield func(row []types.Value) error) error {
	r := views.Of(v)
	if r == nil {
		return errors.New("read the view " + v.String() + ", which this server does not build")
	}
	seen, err := visible(v, c.Tenant, yield)
	if err != nil {
		return err
	}
	return r(c, seen)
}

// visible returns the function that passes to yield each row of the view v
// that a transaction with the tenant ID tn sees, and drops the other rows.
// A view of the rule AccessTenant shows a transaction with a tenant ID only
// the rows whose column tenant has that ID. Every other transaction, and
// every other view, sees each row.
func visible(v systemviews.View, tn tenant.ID, yield func(row []types.Value) error) (func(row []types.Value) error, error) {
	s, ok := tn.Get()
	if v.Access() != systemviews.AccessTenant || !ok {
		return yield, nil
	}
	at := slices.IndexFunc(v.Columns(), func(col systemviews.Column) bool { return col.Name() == "tenant" })
	if at < 0 {
		return nil, errors.New("the view " + v.String() + " is read per tenant, and has no column tenant")
	}
	return func(row []types.Value) error {
		if t := row[at]; t.IsNull() || t.AsString() != s {
			return nil
		}
		return yield(row)
	}, nil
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

func (handlers) TableTenants(systemviews.View) systemviews.Reader[*Context, systemviews.TableTenantsRow[types.Value]] {
	return readTableTenants
}

func (handlers) Columns(systemviews.View) systemviews.Reader[*Context, systemviews.ColumnsRow[types.Value]] {
	return readColumns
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

func (handlers) Streams(systemviews.View) systemviews.Reader[*Context, systemviews.StreamsRow[types.Value]] {
	return readStreams
}

func (handlers) StreamTenants(systemviews.View) systemviews.Reader[*Context, systemviews.StreamTenantsRow[types.Value]] {
	return readStreamTenants
}

func (handlers) Consumers(systemviews.View) systemviews.Reader[*Context, systemviews.ConsumersRow[types.Value]] {
	return readConsumers
}

func (handlers) ConsumerTenants(systemviews.View) systemviews.Reader[*Context, systemviews.ConsumerTenantsRow[types.Value]] {
	return readConsumerTenants
}

func (handlers) Inflight(systemviews.View) systemviews.Reader[*Context, systemviews.InflightRow[types.Value]] {
	return readInflight
}

func (handlers) Jobs(systemviews.View) systemviews.Reader[*Context, systemviews.JobsRow[types.Value]] {
	return nil
}

func (handlers) Queries(systemviews.View) systemviews.Reader[*Context, systemviews.QueriesRow[types.Value]] {
	return nil
}

func (handlers) StatementStats(systemviews.View) systemviews.Reader[*Context, systemviews.StatementStatsRow[types.Value]] {
	return nil
}

func (handlers) Tokens(systemviews.View) systemviews.Reader[*Context, systemviews.TokensRow[types.Value]] {
	return nil
}

func (handlers) TokenIssuers(systemviews.View) systemviews.Reader[*Context, systemviews.TokenIssuersRow[types.Value]] {
	return nil
}

func (handlers) Roles(systemviews.View) systemviews.Reader[*Context, systemviews.RolesRow[types.Value]] {
	return nil
}

func (handlers) Grants(systemviews.View) systemviews.Reader[*Context, systemviews.GrantsRow[types.Value]] {
	return nil
}
