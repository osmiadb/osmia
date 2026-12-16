// Package queryprocessor runs the requests of the clients on the leader: the
// batch transactions of ExecuteTx, the interactive transactions of
// Transaction, and the reads of Query.
//
// A request reads a snapshot: the state at one LSN, which the State Machine
// gives. Before each snapshot, the Journal of the shard confirms with a
// quorum that the node is the leader, and gives the LSN of the last
// committed entry. A node that cannot confirm it reads nothing, and the
// request fails with LEADER_UNAVAILABLE: its state can miss a commit of a
// new leader. A query reads its snapshot, and ends. A batch runs its statements in
// a transaction over its snapshot, and sends the commit request of the
// transaction to the Adjudicator. The Adjudicator decides the commits one at
// a time, so the transactions are serializable in the order of the LSNs of
// their entries. A batch that conflicts runs again from a new snapshot. A
// short batch that keeps conflicting then runs alone, from its snapshot to
// the append of its entry, so it commits. A long batch that keeps
// conflicting fails with TX_CONFLICT.
//
// An interactive transaction lives across the messages of its client. The
// server calls Transaction with the begin, and a function that reads the
// messages. Transaction counts the transaction in progress, takes its
// snapshot, and calls the function with an Interactive. The function runs
// each statement as it arrives with Execute, which runs it as a statement
// of a batch, and returns Commit or Rollback. Transaction then commits or
// rolls back. So the API has no begin of a transaction in progress, and no
// statement after the commit: the server refuses such messages. A failed
// statement aborts the transaction, and a conflict at the commit fails it
// with TX_CONFLICT: the server does not run the statements of the client
// again. While the function waits for the next message, the end of the
// context of the request aborts the transaction at once, and the commit of
// another transaction aborts it when it held its snapshot past
// snapshotHoldMax. Whatever ends the transaction, it ends once, and then
// releases its snapshot and its count in progress.
//
// A commit returns after the State Machine applied its entry. So a
// transaction or a query that starts after the commit returned reads the
// writes.
//
// A batch runs its structured Emits after its statements, in the same
// transaction. The commit gives the events of a transaction their seq and
// their times, so the results that show them are complete only at the
// commit: the request of the commit completes the rows of RETURNING of each
// EMIT, the events of the structured Emits, and the events of an
// interactive transaction, when the Adjudicator decided it, and then writes
// the record of the idempotency key with the completed response. An
// interactive transaction returns the result of a statement before its
// commit, so its RETURNING cannot read those values.
//
// A batch with an idempotency key holds its key on the leader while it is in
// progress, so a second request with the key waits for it. Each run reads the
// record of the key before its statements. A valid record ends the batch
// with the first response, or with IDEMPOTENCY_KEY_REUSED. Otherwise the
// commit writes the record in the entry of the batch: the hash of the
// request, the commit time, the expiry time, and the response. The leader
// removes the expired records every removalInterval, with ordinary deletes,
// and counts the records. idempotency.go has the bytes of a record.
//
// A snapshot gives its catalog version with its data. The statements read
// the names and the definitions that they use from the decoded catalog of
// that version, which the package catalog keeps, so a statement on an object
// whose definition did not change decodes no definition.
//
// A request of a tenant on a Tenant Shard reads the SHARED tables on a
// snapshot of the projection of the Global Shard that the node keeps (Ref).
// Each snapshot of a tenant on a Tenant Shard first waits for the commits of
// the tenant whose reads of SHARED tables the node was checking. A Query and
// a batch pin the snapshot of the projection first, after the projection
// caught up with the Global Shard, then wait for those commits, and then pin
// the snapshot of the Tenant Shard at or after its last committed entry. A
// tenant write that read a SHARED row before a write of the Global Shard
// comes before that write, so a request that reads the write of the Global
// Shard reads the tenant write too. An interactive transaction records the
// LSN of the projection when it begins, and pins the snapshot of the
// projection at its first read of a SHARED table, as lazyShared says. A
// request that reads no SHARED table pins no snapshot of the projection.
//
// The Query Processor of the Global Shard gives each commit request the
// change of the bytes of the data of the SHARED tables that its mutations
// make, and the Adjudicator keeps their limit with it.
//
// A CROSS TENANT read-only Query (tenant == "") runs over MultiView, which
// opens linearizable snapshots in parallel across only the shards needed by
// the bound query (Meta for the catalog, Shard 0 for shared tables, and the
// Data Shards for TENANT KEY tables or system.table_tenants), fans out range
// scans in bounded chunks with a key-ordered k-way merge, and routes point
// reads and REF path hops in O(1) to the owning shard. router.go holds the
// routing of the shards, the catch-up of the catalog to
// min_catalog_version, and the shards that a plan reads. multiview.go holds
// the lifecycle of the snapshots of MultiView, opened in parallel, and the
// routing of each key to its shard. multiscan.go holds the scans over
// several shards: a heap merge of the forward scans, and a reverse scan in
// chunks. multicol.go holds the columnar projection over the shards.
//
// A query only reads. queryRead and MultiView give the reads of exec.Txn
// themselves, and embed exec.ReadOnly for its methods that write, so a
// write of the executor in a query fails the query. bind reads a narrower
// bindSource, so the bind of a query over several shards reads the catalog
// of Meta through metaBindView before the other snapshots open.
//
// Each batch, interactive transaction, and query has the account of its
// request, of the class account.User. Each run of a batch, an interactive
// transaction, and the read of a query, has the account of a transaction in
// it, which ends the run when it holds its snapshot past snapshotHoldMax.
//
// The packages under this one hold the parts of the Query Processor, each
// above the next: sql runs the statements, txn holds a transaction over its
// snapshot, catalog encodes and decodes the catalog, account counts what a
// request holds and checks its time, and types holds the types of SQL and
// their values.
package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Storage is the State Machine as the Query Processor asks it for
// snapshots: the state at an LSN. The node passes it.
type Storage interface {
	// View returns a view of the last state that the State Machine applied.
	// It fails after the State Machine stopped.
	View() (View, error)
	// Wait returns a channel that closes when the State Machine applied the
	// entry at lsn, or stopped.
	Wait(lsn logentry.LSN) <-chan struct{}
	// Applied returns the LSN of the last entry that the State Machine
	// applied. It fails after the State Machine stopped.
	Applied() (logentry.LSN, error)
}

// View is the state at one LSN. The caller closes it.
type View interface {
	// Get returns the value at key.
	Get(key []byte) (value []byte, found bool, err error)
	// Scan calls fn with each key from lower up to upper and its value, in
	// the order of the keys. A nil upper is after every key.
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
	// ScanReverse calls fn with each key from lower up to upper and its
	// value, in the reverse order of the keys. A nil upper is after every
	// key.
	ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error
	// Cursor returns a Cursor of the state. The caller closes it before the
	// view.
	Cursor() (txn.Cursor, error)
	// StreamEvent returns the bytes of the event at the position pos of the
	// Stream id in the state.
	StreamEvent(id logentry.StreamID, pos uint64) ([]byte, error)
	// LSN returns the LSN of the state.
	LSN() logentry.LSN
	// CatalogVersion returns the catalog version of the state: the LSN of
	// the last entry up to LSN that wrote or deleted a key of a kind of the
	// catalog. The view reads it with LSN, from the state that it reads, so
	// two views with one catalog version read the same catalog.
	CatalogVersion() logentry.LSN
	// Close ends the view.
	Close() error
}

// Journal is the Journal as a read asks it: for the LSN that the read must
// see. The node passes it.
type Journal interface {
	// ReadLSN confirms with a quorum that the node is the leader, and
	// returns the LSN of the last committed entry. A request reads the
	// state at it or after it, so it reads every commit that returned
	// before it started. It fails when the node cannot confirm the
	// leadership, and the request must not read then.
	ReadLSN(ctx context.Context) (logentry.LSN, error)
}

// Adjudicator is the Adjudicator as a batch asks it: for an object ID, a
// commit, and a run alone. The node passes it.
type Adjudicator interface {
	// NewObjectID returns an object ID that the instance never gave.
	NewObjectID() (uint64, error)
	// TakeNumber returns the next number of the counter of an
	// AUTO_INCREMENT column that the mark m writes, a number that the
	// counter never gave, or 0 when the counter gave limit, its highest
	// number, to a transaction whose snapshot is at the LSN snapshot. The
	// number is above floor, the number to which the transaction raises the
	// counter at its commit. It fails with commitrequest.CounterDeleted
	// when an entry after snapshot deleted the counter. It reads a counter
	// that it does not hold with read. A statement of a run alone takes its
	// numbers through the run.
	TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error)
	// RaiseCounter raises the counter of the mark m to n, when the counter
	// gave no number as high as n. It reads the counter as TakeNumber does.
	RaiseCounter(ctx context.Context, m commitrequest.Mark, limit, n uint64, read commitrequest.ReadCounter) error
	// SaveNumbers returns when a committed entry holds the counter of each
	// save at the number of the save or above it, so that no later term
	// gives the number again.
	SaveNumbers(ctx context.Context, saves []commitrequest.Save) error
	// Commit decides the request, and answers it. It returns an error when
	// the request did not run.
	Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error)
	// Alone begins a run alone: until it ends, the Adjudicator decides no
	// other request.
	Alone(ctx context.Context) (Alone, error)
	// Release records that the caller of the commit of the entry of ticket
	// no longer waits for the entry.
	Release(ticket logentry.Ticket)
	// StopWaiting ends the waits of the commits for the Journal, and
	// returns the contexts of the commits that wait.
	StopWaiting() []context.Context
	// Stopped returns a channel that closes when StopWaiting is called.
	Stopped() <-chan struct{}
	// LeaderTime returns the leader time now. It does not go back.
	LeaderTime() time.Time
	// NewV7 returns a UUID of version 7 on the leader time. It is greater
	// than every UUID that NewV7 returned before, and every UUID that a
	// committed transaction of an earlier term wrote.
	NewV7() uuid.UUID
	// WaitRefTickets waits until each commit of the tenant tn whose reads
	// of SHARED tables the node began to check before the call ended, or
	// the State Machine applied its entry. It fails when ctx ends first.
	WaitRefTickets(ctx context.Context, tn keyspace.Tenant) error
	// WaitAllRefTickets waits as WaitRefTickets does, for the commits of
	// every tenant.
	WaitAllRefTickets(ctx context.Context) error
	// TenantFence returns the fence of the tenant t as of the last entry
	// that the Adjudicator appended, and whether t is fenced. It fails with
	// LEADER_UNAVAILABLE when the node does not lead the shard.
	TenantFence(t keyspace.Tenant) (keyspace.TenantFence, bool, error)
}

// Ref is the projection of the SHARED tables of the Global Shard on the
// node, from which a Tenant Shard reads them. The node passes it.
type Ref interface {
	// ReadIndex confirms the leadership of the Global Shard, waits until
	// the projection holds every entry that the Global Shard committed
	// before the call, and returns the LSN that it then holds.
	ReadIndex(ctx context.Context) (logentry.LSN, error)
	// View returns a view of the last state of the projection.
	View() (View, error)
	// PublishedLSN returns the LSN of the last entry of the Global Shard
	// that the projection holds. It does not wait.
	PublishedLSN() logentry.LSN
	// Wait waits until the projection holds the entry at lsn.
	Wait(ctx context.Context, lsn logentry.LSN) error
	// Check checks reads of the state of the projection at snapshot
	// against the writes of the SHARED tables after it, as the
	// CommitHistory of the Adjudicator does.
	Check(snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool)
}

// Alone is a run alone.
type Alone interface {
	// LSN returns the LSN of the last entry before the run. The run reads
	// the state at it.
	LSN() logentry.LSN
	// Commit decides the request of the run, and ends the run.
	Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error)
	// TakeNumber and RaiseCounter are those of the Adjudicator, for a
	// statement of the run.
	TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error)
	RaiseCounter(ctx context.Context, m commitrequest.Mark, limit, n uint64, read commitrequest.ReadCounter) error
	// End ends the run. A call after the end does nothing.
	End()
}

// Config is what the Query Processor runs on.
type Config struct {
	// Storage gives the snapshots.
	Storage Storage
	// Journal gives the LSN that a request must read.
	Journal Journal
	// Adjudicator decides the commits. The node starts it on the term, with
	// the highest object ID that HighestObjectID returns.
	Adjudicator Adjudicator
	// Clock is the clock with which the Query Processor measures the time
	// of the batches and the commits.
	Clock clock.Clock
	// Metrics records the metrics of the transactions. It is nil when no
	// metric is recorded.
	Metrics Metrics
	// Server is the state of the server, which system.server shows.
	Server sysview.Server
	// Router routes shard lookups and catalog catch-up across Meta, the Global Shard,
	// and Data Shards. When nil, Processor uses a single-shard adapter.
	Router ShardRouter
	// Catalogs is the shared catalog version cache across shards. When nil,
	// Processor allocates its own cache.
	Catalogs *catalog.Versions
	// ShardID is the canonical shard ID of this Processor when part of a
	// multi-shard node.
	ShardID string
	// SkipBootstrap skips bootstrapping the empty catalog in Start (used by
	// Data Shards that receive their catalog from Meta via CatalogSyncer).
	SkipBootstrap bool
	// Holding, when non-nil, shares the batch_hold active flag across shards
	// so holding one batch does not block other shards.
	Holding *atomic.Bool
	// Ref is the projection of the SHARED tables, from which a Tenant Shard
	// reads them. Only a Tenant Shard has it.
	Ref Ref
}

// Processor runs the batches and the queries. Its methods are safe for
// concurrent use.
type Processor struct {
	// reader takes the snapshots. A query uses only it.
	*reader
	// adj decides the commits of the batches.
	adj        Adjudicator
	wall       clock.Clock
	metrics    Metrics
	router     ShardRouter
	shardID    string
	multiShard bool
	// ref is the projection of the SHARED tables, or nil.
	ref Ref
	// holding points to the active batch_hold flag (either ownHolding or shared).
	holding    *atomic.Bool
	ownHolding atomic.Bool
	// inProgress holds the keys of the records of the idempotency keys in
	// progress.
	inProgress keysInProgress
	// records counts the records of the idempotency keys.
	records *recordCount

	// mu guards the fields of the drain.
	mu sync.Mutex
	// active counts the transactions and the queries in progress.
	active int
	// kinds counts the transactions and the queries in progress of each
	// kind of the metrics.
	kinds map[string]int
	// draining is true after Drain began. The Query Processor then starts
	// no new transaction and no new query.
	draining bool
	// idle closes when active reaches 0 while Drain waits.
	idle chan struct{}
}

// Start starts the Query Processor of a leader. The State Machine must have
// applied every entry that the Journal committed. When the state has no
// catalog, Start commits the entry that starts it.
func Start(ctx context.Context, c Config) (*Processor, error) {
	committed, err := readLSN(ctx, c.Journal)
	if err != nil {
		return nil, fmt.Errorf("start the leader: %w", err)
	}
	applied, err := c.Storage.Applied()
	if err != nil {
		return nil, fmt.Errorf("start the leader: %w", err)
	}
	if applied < committed {
		return nil, fmt.Errorf("start the leader: the state machine applied the entries up to LSN %d, and the log layer committed the entries up to LSN %d", applied, committed)
	}
	_, found, err := idCounter(c.Storage)
	if err != nil {
		return nil, fmt.Errorf("start the leader: %w", err)
	}
	catalogs := c.Catalogs
	if catalogs == nil {
		catalogs = catalog.NewVersions()
	}
	p := &Processor{
		adj:        c.Adjudicator,
		wall:       c.Clock,
		metrics:    c.Metrics,
		router:     c.Router,
		shardID:    c.ShardID,
		multiShard: c.Router != nil,
		ref:        c.Ref,
		holding:    c.Holding,
		kinds:      map[string]int{},
	}
	if p.holding == nil {
		p.holding = &p.ownHolding
	}
	p.reader = newReader(c.Journal, c.Storage, c.Adjudicator.LeaderTime, services{
		v7:        c.Adjudicator.NewV7,
		server:    c.Server,
		sysLookup: p.systemLookup,
		sysShard:  p.systemShardLookup,
	})
	p.catalogs = catalogs
	if p.router == nil {
		p.router = singleShardRouter{shard: singleShard{reader: p.reader}}
	}
	if p.metrics == nil {
		p.metrics = noMetrics{}
	}
	p.records = &recordCount{metrics: p.metrics}
	if !found && !c.SkipBootstrap {
		if err := p.bootstrap(ctx, committed); err != nil {
			return nil, fmt.Errorf("start the leader: %w", err)
		}
	}
	return p, nil
}

// HighestObjectID returns the highest object ID that the instance gave, from
// the last state of s. When the state has no catalog, it returns the ID that
// the entry that starts the catalog gives. The Adjudicator of a term starts
// at it.
func HighestObjectID(s Storage) (uint64, error) {
	highest, found, err := idCounter(s)
	if err != nil {
		return 0, err
	}
	if !found {
		highest = catalog.PublicID
	}
	return uint64(highest), nil
}

// idCounter returns the highest object ID that the id_counter key of the last
// state holds, and false when the state has no such key.
func idCounter(s Storage) (catalog.ObjectID, bool, error) {
	view, err := s.View()
	if err != nil {
		return 0, false, err
	}
	value, found, err := view.Get(catalog.IDCounterKey())
	if cerr := view.Close(); err == nil {
		err = cerr
	}
	if err != nil || !found {
		return 0, false, err
	}
	highest, err := catalog.DecodeIDCounter(value)
	return highest, err == nil, err
}

// bootstrap commits the entry that starts the catalog, on the empty state at
// lsn, and waits until the State Machine applied it. The entry writes the
// counter of the object IDs at catalog.PublicID, which HighestObjectID gives
// for the empty state.
func (p *Processor) bootstrap(ctx context.Context, lsn logentry.LSN) error {
	mutations, err := catalog.Bootstrap()
	if err != nil {
		return err
	}
	writes := make([]commitrequest.Range, 0, len(mutations))
	for _, m := range mutations {
		if put, ok := m.(logentry.TablePut); ok {
			writes = append(writes, commitrequest.Point(put.Key))
		}
	}
	ans, err := p.adj.Commit(ctx, commitrequest.Request{Snapshot: lsn, Writes: writes, Mutations: mutations, Catalog: lsn, ChangesCatalog: true})
	switch {
	case err != nil:
		return err
	case ans.Kind == commitrequest.Unknown:
		return ans.Err
	case ans.Kind != commitrequest.Committed:
		return fmt.Errorf("the entry that starts the catalog got the answer %d, and a request that reads nothing on the empty state commits", ans.Kind)
	}
	return p.applied(ctx, ans.Ticket)
}

// Snapshots returns the registry of the live snapshots.
func (p *Processor) Snapshots() *Snapshots { return p.snapshots }

// CatalogVersions returns the number of the catalog versions whose decoded
// catalog the Query Processor keeps: the newest version that a snapshot
// took, and each version that a live snapshot holds.
func (p *Processor) CatalogVersions() int { return p.catalogs.Len() }

// CatalogBytes returns the size of the catalog of the last state that the
// State Machine applied: the sum of the sizes of the encoded definitions of
// its objects. It reads every definition once for each catalog version, and
// gives the size that it read before for a version that it read before.
func (p *Processor) CatalogBytes() (int64, error) {
	view, err := p.storage.View()
	if err != nil {
		return 0, stateStopped()
	}
	v := p.catalogs.Take(view.CatalogVersion())
	n, err := v.Bytes(view.Scan)
	p.catalogs.Release(v)
	return n, errors.Join(err, view.Close())
}

// newTx returns the transaction of the request req that reads s.
func (p *Processor) newTx(s *snapshot, req *account.Request) *txn.Tx {
	return txn.New(s, leader{p: p}, req)
}

// newTxWithShared returns the transaction of the request req that reads Data
// Shard keys from s and SHARED-table keys from shared (when non-nil).
func (p *Processor) newTxWithShared(s, shared *snapshot, req *account.Request) *txn.Tx {
	if shared == nil {
		return txn.New(s, leader{p: p}, req)
	}
	return txn.NewWithShared(s, shared, leader{p: p}, req)
}

// isTenantShard reports whether p is a multi-shard Tenant Shard (neither
// Meta nor the Global Shard), which reads SHARED tables from the projection.
func (p *Processor) isTenantShard() bool {
	return p.multiShard && p.shardID != "" && p.shardID != shardmap.GlobalID && p.shardID != shardmap.MetaID
}

// refTenant returns the tenant of the keys of tn.
func refTenant(tn tenant.Key) keyspace.Tenant {
	if id, ok := tn.Get(); ok {
		return keyspace.ForTenant(tn.TypeID(), id)
	}
	return keyspace.NoTenant()
}

// tenantSnapshot returns the snapshot of a request of the tenant tn, as
// confirmedSnapshot does. On a Tenant Shard, it first waits for each commit
// of tn whose reads of SHARED tables the node was checking, so that the
// snapshot holds the entry of each such commit that read a state of the
// SHARED tables before a later write of the Global Shard. It talks to no
// other shard.
func (p *Processor) tenantSnapshot(ctx context.Context, tn tenant.Key, minLSN logentry.LSN) (*snapshot, error) {
	if p.isTenantShard() {
		if err := p.adj.WaitRefTickets(ctx, refTenant(tn)); err != nil {
			return nil, err
		}
	}
	return p.confirmedSnapshot(ctx, minLSN)
}

// openRefSnapshot catches the projection of the SHARED tables up with the
// Global Shard, and returns a snapshot of it, in the registry of the live
// snapshots of p.
func (p *Processor) openRefSnapshot(ctx context.Context) (*snapshot, error) {
	if _, err := p.ref.ReadIndex(ctx); err != nil {
		return nil, err
	}
	return p.refSnapshot()
}

// refSnapshot returns a snapshot of the last state of the projection of the
// SHARED tables, in the registry of the live snapshots of p.
func (p *Processor) refSnapshot() (*snapshot, error) {
	view, err := p.ref.View()
	if err != nil {
		return nil, stateStopped()
	}
	return &snapshot{
		View:      view,
		entry:     p.snapshots.add(view.LSN(), p.now()),
		snapshots: p.snapshots,
		catalog:   p.catalogs.Take(view.CatalogVersion()),
		catalogs:  p.catalogs,
	}, nil
}

// alignSharedSnapshot returns the snapshots of a request of the tenant tn
// on a Tenant Shard that s pinned: the snapshot of the Tenant Shard, and
// the snapshot of the projection of the SHARED tables when need(s) returns
// true. When need(s) returns false, it reads no SHARED table, and returns
// s. Otherwise it pins the snapshot of the projection first, and then the
// snapshot of the Tenant Shard with afterShared, with the catalog_version
// of the snapshot that need decided on, respecting min_catalog_version and
// catching up whichever shard lags. When the catalog_versions differ, it
// pins both again, and need decides again. minLSN is the LSN that the
// snapshot of the Tenant Shard must be at or after. On error, s is closed.
func (p *Processor) alignSharedSnapshot(ctx context.Context, tn tenant.Key, s *snapshot, minLSN logentry.LSN, need func(*snapshot) (bool, error)) (*snapshot, *snapshot, error) {
	if !p.isTenantShard() {
		return s, nil, nil
	}
	for {
		ok, err := need(s)
		if err != nil {
			return nil, nil, errors.Join(err, s.Close())
		}
		if !ok {
			return s, nil, nil
		}
		sVer := s.CatalogVersion()
		minVer, _ := minCatalogVersion(ctx)
		targetVer := max(minVer, sVer)
		if err := p.router.CatchUpCatalog(ctx, targetVer, shardmap.GlobalID); err != nil {
			return nil, nil, errors.Join(err, s.Close())
		}
		shared, err := p.openRefSnapshot(ctx)
		if err != nil {
			return nil, nil, errors.Join(err, s.Close())
		}
		s, err = p.afterShared(ctx, tn, s, minLSN)
		if err != nil {
			return nil, nil, errors.Join(err, shared.Close())
		}
		// need decided on the catalog at sVer, which both snapshots must have.
		gVer, dVer := shared.CatalogVersion(), s.CatalogVersion()
		if gVer == sVer && dVer == sVer {
			return s, shared, nil
		}
		target := max(targetVer, sVer, gVer, dVer)
		if cerr := errors.Join(s.Close(), shared.Close()); cerr != nil {
			return nil, nil, cerr
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if err := p.router.CatchUpCatalog(ctx, target, p.shardID, shardmap.GlobalID); err != nil {
			return nil, nil, err
		}
		s, err = p.tenantSnapshot(ctx, tn, minLSN)
		if err != nil {
			return nil, nil, err
		}
	}
}

// afterShared returns the snapshot of the Tenant Shard of a request of the
// tenant tn that pinned its snapshot of the projection before the call: it
// waits for the commits of tn whose reads of SHARED tables the node was
// checking, and returns a snapshot at or after minLSN and the last
// committed entry. It returns s when s is at or after them, and closes s
// otherwise. On error, s is closed.
func (p *Processor) afterShared(ctx context.Context, tn tenant.Key, s *snapshot, minLSN logentry.LSN) (*snapshot, error) {
	if err := p.adj.WaitRefTickets(ctx, refTenant(tn)); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	committed, err := p.readLSN(ctx)
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	lsn := max(committed, minLSN)
	if s.LSN() >= lsn {
		return s, nil
	}
	if err := s.Close(); err != nil {
		return nil, err
	}
	return p.snapshot(ctx, lsn, false)
}

// stmtReferencesShared reports whether stmt references any SHARED table in s's
// catalog, by its name or by a LINK of a table that it names. It
// short-circuits via catalog.Version.HasSharedTables so requests in schemas
// without SHARED tables avoid walking the AST.
func stmtReferencesShared(stmt syntax.Statement, s *snapshot) (bool, error) {
	has, err := s.Catalog().HasSharedTables(s.Scan)
	if err != nil || !has {
		return false, err
	}
	return walkStmtForShared(stmt, s.Catalog().Reader(s.Get))
}

// batchReferencesShared reports whether any statement in b references a SHARED
// table in s's catalog.
func batchReferencesShared(b *batchRun, s *snapshot) (bool, error) {
	if len(b.parsed) == 0 {
		return false, nil
	}
	has, err := s.Catalog().HasSharedTables(s.Scan)
	if err != nil || !has {
		return false, err
	}
	cat := s.Catalog().Reader(s.Get)
	for _, ps := range b.parsed {
		ok, err := walkStmtForShared(ps.Statement, cat)
		if err != nil || ok {
			return ok, err
		}
	}
	return false, nil
}

func walkStmtForShared(stmt syntax.Statement, cat catalog.Reader) (bool, error) {
	switch s := stmt.(type) {
	case *syntax.Explain:
		return false, nil
	case *syntax.Query:
		return walkQueryForShared(s, cat)
	case *syntax.Insert:
		if ok, err := isSharedTableName(s.Table, cat); err != nil || ok {
			return ok, err
		}
		if ok, err := isSharedObjectArg(s.DeadLetters, cat); err != nil || ok {
			return ok, err
		}
		for _, row := range s.Values {
			for _, e := range row {
				if ok, err := walkExprForShared(e, cat); err != nil || ok {
					return ok, err
				}
			}
		}
		if s.Query != nil {
			if ok, err := walkQueryForShared(s.Query, cat); err != nil || ok {
				return ok, err
			}
		}
		if s.OnConflict != nil {
			for _, a := range s.OnConflict.Set {
				if ok, err := walkExprForShared(a.Value, cat); err != nil || ok {
					return ok, err
				}
			}
			if ok, err := walkExprForShared(s.OnConflict.Where, cat); err != nil || ok {
				return ok, err
			}
		}
		return walkSelectItemsForShared(s.Returning, cat)
	case *syntax.Update:
		if ok, err := isSharedTableName(s.Table, cat); err != nil || ok {
			return ok, err
		}
		for _, a := range s.Set {
			if ok, err := walkExprForShared(a.Value, cat); err != nil || ok {
				return ok, err
			}
		}
		if ok, err := walkExprForShared(s.Where, cat); err != nil || ok {
			return ok, err
		}
		return walkSelectItemsForShared(s.Returning, cat)
	case *syntax.Delete:
		if ok, err := isSharedTableName(s.Table, cat); err != nil || ok {
			return ok, err
		}
		if ok, err := isSharedObjectArg(s.DeadLetters, cat); err != nil || ok {
			return ok, err
		}
		for _, e := range []syntax.Expr{s.DeadLetters, s.Where, s.Limit} {
			if ok, err := walkExprForShared(e, cat); err != nil || ok {
				return ok, err
			}
		}
		return walkSelectItemsForShared(s.Returning, cat)
	case *syntax.Redrive:
		if ok, err := isSharedObjectArg(s.DeadLetters, cat); err != nil || ok {
			return ok, err
		}
		for _, e := range []syntax.Expr{s.DeadLetters, s.Where, s.Limit} {
			if ok, err := walkExprForShared(e, cat); err != nil || ok {
				return ok, err
			}
		}
		return walkSelectItemsForShared(s.Returning, cat)
	case *syntax.Emit:
		if ok, err := isSharedTableName(s.Stream, cat); err != nil || ok {
			return ok, err
		}
		for _, row := range s.Values {
			for _, e := range row {
				if ok, err := walkExprForShared(e, cat); err != nil || ok {
					return ok, err
				}
			}
		}
		for _, e := range []syntax.Expr{s.OrderingKey, s.Headers, s.Where} {
			if ok, err := walkExprForShared(e, cat); err != nil || ok {
				return ok, err
			}
		}
		if s.Visibility != nil {
			for _, e := range []syntax.Expr{s.Visibility.Time, s.Visibility.Named} {
				if ok, err := walkExprForShared(e, cat); err != nil || ok {
					return ok, err
				}
			}
		}
		if ok, err := walkFromForShared(s.From, cat); err != nil || ok {
			return ok, err
		}
		if ok, err := walkOrderForShared(s.OrderBy, s.OrderSwitch, cat); err != nil || ok {
			return ok, err
		}
		return walkSelectItemsForShared(s.Returning, cat)
	case *syntax.Cancel:
		if ok, err := walkExprForShared(s.Receipt, cat); err != nil || ok {
			return ok, err
		}
		return walkExprForShared(s.Name, cat)
	case *syntax.Settle:
		for _, e := range []syntax.Expr{s.Receipt, s.Delay, s.Reason} {
			if ok, err := walkExprForShared(e, cat); err != nil || ok {
				return ok, err
			}
		}
	}
	return false, nil
}

func walkQueryForShared(q *syntax.Query, cat catalog.Reader) (bool, error) {
	if q == nil {
		return false, nil
	}
	for _, cte := range q.With {
		if ok, err := walkQueryForShared(cte.Query, cat); err != nil || ok {
			return ok, err
		}
	}
	for _, sel := range q.Selects {
		if ok, err := walkFromForShared(sel.From, cat); err != nil || ok {
			return ok, err
		}
		if ok, err := walkSelectItemsForShared(sel.Items, cat); err != nil || ok {
			return ok, err
		}
		if ok, err := walkExprForShared(sel.Where, cat); err != nil || ok {
			return ok, err
		}
		for _, g := range sel.GroupBy {
			if ok, err := walkExprForShared(g, cat); err != nil || ok {
				return ok, err
			}
		}
		if f := sel.Fill; f != nil {
			for _, x := range []syntax.Expr{f.From, f.To, f.Step, f.TimeZone} {
				if ok, err := walkExprForShared(x, cat); err != nil || ok {
					return ok, err
				}
			}
		}
		if ok, err := walkExprForShared(sel.Having, cat); err != nil || ok {
			return ok, err
		}
	}
	if ok, err := walkOrderForShared(q.OrderBy, q.OrderSwitch, cat); err != nil || ok {
		return ok, err
	}
	return walkExprForShared(q.Limit, cat)
}

func walkOrderForShared(order []*syntax.OrderItem, sw *syntax.OrderSwitch, cat catalog.Reader) (bool, error) {
	for _, o := range order {
		if ok, err := walkExprForShared(o.Expr, cat); err != nil || ok {
			return ok, err
		}
	}
	if sw != nil {
		for _, br := range sw.Branches {
			for _, o := range br.OrderBy {
				if ok, err := walkExprForShared(o.Expr, cat); err != nil || ok {
					return ok, err
				}
			}
		}
	}
	return false, nil
}

func walkSelectItemsForShared(items []*syntax.SelectItem, cat catalog.Reader) (bool, error) {
	for _, it := range items {
		if ok, err := walkExprForShared(it.Expr, cat); err != nil || ok {
			return ok, err
		}
	}
	return false, nil
}

func walkFromForShared(f *syntax.From, cat catalog.Reader) (bool, error) {
	if f == nil {
		return false, nil
	}
	switch ref := f.First.(type) {
	case *syntax.TableName:
		if ok, err := isSharedTableName(ref.Name, cat); err != nil || ok {
			return ok, err
		}
	case *syntax.TableFunc:
		for _, a := range ref.Args {
			if ok, err := walkExprForShared(a, cat); err != nil || ok {
				return ok, err
			}
			if ok, err := isSharedObjectArg(a, cat); err != nil || ok {
				return ok, err
			}
		}
	}
	if f.Unnest != nil {
		for _, a := range f.Unnest.Args {
			if ok, err := walkExprForShared(a, cat); err != nil || ok {
				return ok, err
			}
		}
	}
	return false, nil
}

func walkExprForShared(expr syntax.Expr, cat catalog.Reader) (bool, error) {
	if expr == nil {
		return false, nil
	}
	switch e := expr.(type) {
	case *syntax.Unary:
		return walkExprForShared(e.X, cat)
	case *syntax.Binary:
		if ok, err := walkExprForShared(e.L, cat); err != nil || ok {
			return ok, err
		}
		return walkExprForShared(e.R, cat)
	case *syntax.Chain:
		for _, t := range e.Terms {
			if ok, err := walkExprForShared(t, cat); err != nil || ok {
				return ok, err
			}
		}
	case *syntax.Fold:
		if ok, err := walkExprForShared(e.First, cat); err != nil || ok {
			return ok, err
		}
		for _, st := range e.Steps {
			if ok, err := walkExprForShared(st.Y, cat); err != nil || ok {
				return ok, err
			}
		}
	case *syntax.IsNull:
		return walkExprForShared(e.X, cat)
	case *syntax.Between:
		for _, x := range []syntax.Expr{e.X, e.Low, e.High} {
			if ok, err := walkExprForShared(x, cat); err != nil || ok {
				return ok, err
			}
		}
	case *syntax.In:
		if ok, err := walkExprForShared(e.X, cat); err != nil || ok {
			return ok, err
		}
		for _, x := range e.List {
			if ok, err := walkExprForShared(x, cat); err != nil || ok {
				return ok, err
			}
		}
		return walkQueryForShared(e.Query, cat)
	case *syntax.Like:
		for _, x := range []syntax.Expr{e.X, e.Pattern, e.Escape} {
			if ok, err := walkExprForShared(x, cat); err != nil || ok {
				return ok, err
			}
		}
	case *syntax.Case:
		if ok, err := walkExprForShared(e.Operand, cat); err != nil || ok {
			return ok, err
		}
		for _, w := range e.Whens {
			if ok, err := walkExprForShared(w.Cond, cat); err != nil || ok {
				return ok, err
			}
			if ok, err := walkExprForShared(w.Then, cat); err != nil || ok {
				return ok, err
			}
		}
		return walkExprForShared(e.Else, cat)
	case *syntax.Cast:
		return walkExprForShared(e.X, cat)
	case *syntax.Call:
		for _, a := range e.Args {
			if ok, err := walkExprForShared(a, cat); err != nil || ok {
				return ok, err
			}
		}
		return walkExprForShared(e.Filter, cat)
	case *syntax.Optional:
		return walkExprForShared(e.Cond, cat)
	case *syntax.Exists:
		return walkQueryForShared(e.Query, cat)
	case *syntax.Subquery:
		return walkQueryForShared(e.Query, cat)
	case *syntax.ArrayLit:
		for _, el := range e.Elems {
			if ok, err := walkExprForShared(el, cat); err != nil || ok {
				return ok, err
			}
		}
	case *syntax.ArrayQuery:
		return walkQueryForShared(e.Query, cat)
	case *syntax.StructLit:
		for _, f := range e.Fields {
			if ok, err := walkExprForShared(f.X, cat); err != nil || ok {
				return ok, err
			}
		}
	case *syntax.MapLit:
		for _, k := range e.Keys {
			if ok, err := walkExprForShared(k, cat); err != nil || ok {
				return ok, err
			}
		}
		for _, v := range e.Values {
			if ok, err := walkExprForShared(v, cat); err != nil || ok {
				return ok, err
			}
		}
	}
	return false, nil
}

// isSharedObjectArg reports whether the argument a of scheduled_events() or
// dead_letters() names a Stream, a Queue, or a Consumer whose events have
// LINKs that reach a SHARED table.
func isSharedObjectArg(a syntax.Expr, cat catalog.Reader) (bool, error) {
	c, ok := a.(*syntax.ColumnRef)
	if !ok || len(c.Parts) > 2 {
		return false, nil
	}
	name := &syntax.ObjectName{Name: c.Parts[len(c.Parts)-1]}
	if len(c.Parts) == 2 {
		name.Schema = c.Parts[0]
	}
	return isSharedTableName(name, cat)
}

// isSharedTableName reports whether name names a table, a Stream, a Queue,
// or a Consumer whose rows or events reachesShared says read a SHARED
// table: a Consumer reads the events of its Stream.
func isSharedTableName(name *syntax.ObjectName, cat catalog.Reader) (bool, error) {
	if name == nil || name.Name == nil {
		return false, nil
	}
	schema := catalog.PublicName
	if name.Schema != nil {
		schema = name.Schema.Name
	}
	if schema == catalog.SystemName {
		return false, nil
	}
	ns, found, err := cat.Name(catalog.NoNamespace, schema)
	if err != nil || !found || ns.Kind != catalog.KindNamespace {
		return false, err
	}
	target, found, err := cat.Name(ns.ID, name.Name.Name)
	if err != nil || !found {
		return false, err
	}
	switch target.Kind {
	case catalog.KindTable, catalog.KindStream, catalog.KindQueue:
		return reachesShared(target.ID, cat)
	case catalog.KindConsumer:
		desc, found, err := cat.Descriptor(target.ID)
		if err != nil || !found {
			return false, err
		}
		if c, ok := desc.(*catalog.Consumer); ok {
			return reachesShared(c.Stream, cat)
		}
	case catalog.KindNamespace, catalog.KindType, catalog.KindSchedule:
	}
	return false, nil
}

// reachesShared reports whether the table id is SHARED, or the LINKs of the
// table, the Stream, or the Queue id lead to a SHARED table: a statement
// that names the object can follow them and read the SHARED table without
// naming it. It reads each object once.
func reachesShared(id catalog.ObjectID, cat catalog.Reader) (bool, error) {
	seen := map[catalog.ObjectID]bool{}
	for next := []catalog.ObjectID{id}; len(next) > 0; {
		id := next[len(next)-1]
		next = next[:len(next)-1]
		if seen[id] {
			continue
		}
		seen[id] = true
		desc, found, err := cat.Descriptor(id)
		if err != nil || !found {
			return false, err
		}
		var links []catalog.Link
		switch d := desc.(type) {
		case *catalog.Table:
			if d.Shared {
				return true, nil
			}
			links = d.Links
		case *catalog.Stream:
			links = d.Schema.Links
		case *catalog.Queue:
			links = d.Schema.Links
		}
		for _, l := range links {
			next = append(next, l.TargetTable)
		}
	}
	return false, nil
}

// newRequest returns the account of a request of a client with the tenant
// ID tn, which ctx cancels.
func newRequest(ctx context.Context, tn tenant.Key) *account.Request {
	return account.NewRequest(ctx, tn, account.User)
}

// stateStopped is the error of a transaction or a query that cannot read
// the state, because the State Machine stopped after a failed write or
// closed.
// readLSN returns the LSN of the last committed entry of j, after j
// confirmed with a quorum that the node is the leader. It fails with the
// error of ctx when ctx ends first, and with LEADER_UNAVAILABLE when j
// cannot confirm the leadership: a read on the state of the node then can
// miss a commit of another leader, so the request reads nothing.
func readLSN(ctx context.Context, j Journal) (logentry.LSN, error) {
	lsn, err := j.ReadLSN(ctx)
	switch {
	case err == nil:
		return lsn, nil
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		return 0, err
	}
	return 0, dberr.New(reasons.LeaderUnavailable, "the node could not confirm with a quorum that it is the leader, so it reads no state that can miss a commit")
}

func stateStopped() error {
	return dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server runs no transaction and no query")
}

// reader takes the snapshots that the requests read: the state of the State
// Machine at an LSN that the Journal committed. It does not use the
// Adjudicator, so a query runs without it.
type reader struct {
	journal Journal
	storage Storage
	// now gives the leader time of the snapshots.
	now func() time.Time
	// lead gives the UUIDs of uuidv7() and uuidv4(), and the state of the
	// server, to the statements of the leader: the statements of every
	// transaction and every query.
	lead      exec.Leader
	snapshots *Snapshots
	// catalogs keeps the decoded catalog of the catalog versions of the
	// snapshots.
	catalogs *catalog.Versions
	// stale is the view that a defect of the test-only build gives to the
	// next snapshot, or nil. staleMu guards it.
	staleMu sync.Mutex
	stale   View
	// held is the working memory in bytes that each statement of a query
	// holds from its start. It is 0 in the server. A test of the package
	// sets it, so that a query reaches the limit of the working memory with
	// small rows.
	held int
}

// statement returns the account of the statement of a query in tx, which
// holds r.held bytes of working memory from its start.
func (r *reader) statement(tx *account.Transaction) (*account.Statement, error) {
	st := tx.Statement()
	if r.held > 0 {
		if err := st.Hold(r.held); err != nil {
			return nil, err
		}
	}
	return st, nil
}

// newReader returns the reader of the snapshots of storage at the LSNs that
// journal committed, which measures the limit of a snapshot in the leader
// time that now gives. Its statements take their UUIDs and the state of
// the server from lead.
func newReader(journal Journal, storage Storage, now func() time.Time, lead exec.Leader) *reader {
	return &reader{journal: journal, storage: storage, now: now, lead: lead, snapshots: newSnapshots(now), catalogs: catalog.NewVersions()}
}

// services is what the leader gives the statements: the UUIDs of version 7
// from v7, those of version 4 from the random bytes of the operating
// system, and the state of the server.
type services struct {
	v7        func() uuid.UUID
	server    sysview.Server
	sysLookup func(ctx context.Context, tn tenant.Key, localLook catalog.Scan) sysview.LookupFunc
	sysShard  func(ctx context.Context, tn tenant.Key, localLook catalog.Scan) sysview.ShardLookupFunc
}

func (s services) NewV7() uuid.UUID { return s.v7() }

func (services) NewV4() uuid.UUID { return uuid.NewV4() }

func (s services) Server() sysview.Server { return s.server }

func (s services) SystemLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan) sysview.LookupFunc {
	if s.sysLookup == nil {
		return nil
	}
	return s.sysLookup(ctx, tn, localLook)
}

func (s services) SystemShardLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan) sysview.ShardLookupFunc {
	if s.sysShard == nil {
		return nil
	}
	return s.sysShard(ctx, tn, localLook)
}

// snapshot is a view of the state at one LSN, its entry in the registry of
// the live snapshots, and the decoded catalog of its catalog version, which
// it holds. It is the txn.Snapshot of a transaction.
type snapshot struct {
	View
	entry     *Snapshot
	snapshots *Snapshots
	catalog   *catalog.Version
	catalogs  *catalog.Versions
}

// Taken returns the leader time at which the leader took the snapshot.
func (s *snapshot) Taken() time.Time { return s.entry.Taken }

// Catalog returns the decoded catalog of the catalog version of the state.
func (s *snapshot) Catalog() *catalog.Version { return s.catalog }

// Check returns SNAPSHOT_EXPIRED when the transaction held the snapshot past
// its limit.
func (s *snapshot) Check() error { return s.snapshots.check(s.entry, holderTransaction) }

var _ txn.Snapshot = (*snapshot)(nil)

// Columnar returns the columnar projection of the state of the view of s,
// or nil when the view has none.
func (s *snapshot) Columnar() txn.ColumnarView {
	cv, _ := s.View.(txn.ColumnarView)
	return cv
}

// Close removes the snapshot from the registry, releases its catalog, and
// closes its view.
func (s *snapshot) Close() error {
	s.snapshots.release(s.entry)
	s.catalogs.Release(s.catalog)
	return s.View.Close()
}

// snapshot waits until the State Machine applied the entries up to lsn, and
// returns a view of the state with its entry in the registry. alone is true
// for the snapshot of a run alone. The caller closes the snapshot.
func (r *reader) snapshot(ctx context.Context, lsn logentry.LSN, alone bool) (*snapshot, error) {
	view, err := r.view(ctx, lsn)
	if err != nil {
		return nil, err
	}
	if !alone {
		view = r.staleView(view)
	}
	return &snapshot{
		View:      view,
		entry:     r.snapshots.add(view.LSN(), r.now()),
		snapshots: r.snapshots,
		catalog:   r.catalogs.Take(view.CatalogVersion()),
		catalogs:  r.catalogs,
	}, nil
}

// readLSN returns the LSN of the last committed entry, which the Journal
// confirmed with a quorum, as readLSN of the Journal of r does.
func (r *reader) readLSN(ctx context.Context) (logentry.LSN, error) { return readLSN(ctx, r.journal) }

// confirmedSnapshot confirms the leadership with readLSN, and returns a
// snapshot at the LSN that readLSN gives, or at minLSN when it is later. It
// opens no snapshot when readLSN fails.
func (r *reader) confirmedSnapshot(ctx context.Context, minLSN logentry.LSN) (*snapshot, error) {
	lsn, err := r.readLSN(ctx)
	if err != nil {
		return nil, err
	}
	return r.snapshot(ctx, max(lsn, minLSN), false)
}

// view waits until the State Machine applied the entries up to lsn, and
// returns a view of the state. The view is not a snapshot of a transaction
// or a query: it has no entry in the registry of the live snapshots, and no
// limit. The caller closes it.
func (r *reader) view(ctx context.Context, lsn logentry.LSN) (View, error) {
	if err := r.waitApplied(ctx, lsn); err != nil {
		return nil, err
	}
	view, err := r.storage.View()
	if err != nil {
		return nil, stateStopped()
	}
	return view, nil
}

// waitApplied waits until the State Machine applied the entries up to lsn.
// It fails when ctx ends first, and when the State Machine stopped.
func (r *reader) waitApplied(ctx context.Context, lsn logentry.LSN) error {
	select {
	case <-r.storage.Wait(lsn):
	case <-ctx.Done():
		return ctx.Err()
	}
	if _, err := r.storage.Applied(); err != nil {
		return stateStopped()
	}
	return nil
}

// buildPageRequest validates request-level pagination parameters and computes
// the query fingerprint when pageSize > 0.
func buildPageRequest(sql string, parsed *syntax.Parsed, params ParamMap, tn tenant.Key, pageSize uint32, pageToken string) (exec.PageRequest, error) {
	if pageSize == 0 {
		if pageToken != "" {
			return exec.PageRequest{}, dberr.New(reasons.InvalidRequest, "page_token is set while page_size is 0; set page_size to a positive integer to paginate")
		}
		return exec.PageRequest{}, nil
	}
	inner := parsed.Statement
	if ex, ok := inner.(*syntax.Explain); ok {
		inner = ex.Statement
	}
	if _, ok := inner.(*syntax.Query); !ok {
		return exec.PageRequest{}, dberr.New(reasons.InvalidRequest, "pagination is only supported for SELECT and EXPLAIN SELECT statements")
	}
	return exec.PageRequest{
		Size:        pageSize,
		Token:       pageToken,
		Fingerprint: exec.QueryFingerprint(sql, parsed, params, tn),
	}, nil
}

// ResolveTenant returns the tenant that a request names with the name of a
// tenant type typ and the tenant ID id, as tenant.Resolve does: the zero
// Key when both are empty. It finds the tenant type in the catalog of Meta,
// after Meta applied each entry that it committed before the call. of names
// the field of the request in the messages.
func (p *Processor) ResolveTenant(ctx context.Context, typ, id, of string) (tenant.Key, error) {
	if typ == "" && id == "" {
		return tenant.Key{}, nil
	}
	if _, err := p.router.MetaCatalogVersion(ctx); err != nil {
		return tenant.Key{}, err
	}
	v, err := p.router.Meta().Storage().View()
	if err != nil {
		return tenant.Key{}, stateStopped()
	}
	k, err := tenant.Resolve(catalogTypes{catalog.Get(v.Get)}, typ, id, of)
	if cerr := v.Close(); cerr != nil {
		return tenant.Key{}, errors.Join(err, cerr)
	}
	return k, err
}

// catalogTypes finds the types of the catalog c for tenant.Resolve.
type catalogTypes struct{ c catalog.Reader }

// Type returns the type name in the namespace schema.
func (t catalogTypes) Type(schema, name string) (tenant.Type, error) {
	ns, found, err := t.c.Name(catalog.NoNamespace, schema)
	if err != nil {
		return tenant.Type{}, err
	}
	if !found || ns.Kind != catalog.KindNamespace {
		return tenant.Type{}, catalog.NotFound(catalog.ObjectSchema, schema)
	}
	full := schema + "." + name
	target, found, err := t.c.Name(ns.ID, name)
	if err != nil {
		return tenant.Type{}, err
	}
	if !found || target.Kind != catalog.KindType {
		return tenant.Type{}, catalog.NotFound(catalog.ObjectNominalType, full)
	}
	d, found, err := t.c.Descriptor(target.ID)
	if err != nil {
		return tenant.Type{}, err
	}
	nt, ok := d.(*catalog.NominalType)
	if !found || !ok {
		return tenant.Type{}, fmt.Errorf("the name of the type %d names no definition of a nominal type", target.ID)
	}
	return tenant.Type{ID: uint64(nt.ID), Tenant: nt.IsTenant, Base: nt.Base.Kind()}, nil
}
