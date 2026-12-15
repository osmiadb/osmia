package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The load of a server sends batches and queries from a seed through the
// public entries. Each batch that writes also inserts one row into the table
// markerTable, whose key is the marker of the batch. No two batches have the
// same marker, so the marker in a committed entry names the batch of the
// entry. A batch that only reads, and a Query, write nothing and have no
// entry.
//
// The data of the load is in the tables of txLoad.tables and txLoad.dropped,
// which all have the columns of dataColumns, and in the tables of
// txLoad.tenantTables, which have the tenant column g and the columns of
// dataColumns. The names of the tables with a tenant column, and only
// theirs, begin with tenantTablePrefix. Most writes are on a few hot keys,
// which the workers contend for. Each tenant has its own rows at the hot
// keys of a table with a tenant column. In a contended load, which the seed
// chooses, more workers write one hot key of the first table, so that some
// batches conflict in each of their runs at the same time as the others,
// and the server runs them alone or fails them with TX_CONFLICT.
//
// About half of the requests that do not change a table definition have a
// tenant ID of the load: the reads of a table with a tenant column then see
// only the rows of the tenant, and the inserts into such a table leave out
// the tenant column, which the server fills with the tenant ID. A request
// without a tenant ID reads the rows of every tenant, and its inserts give
// the tenant column a tenant ID of the load. The load sends these requests:
//
//   - a batch that writes rows: it inserts rows, at hot keys and at keys of
//     the batch alone; or it moves an amount of n from one row to another;
//     or it adds an amount, which can be negative, to n of a row; or it sets
//     n of a row to NULL, which the column does not allow, so that the
//     server refuses the batch when the row exists; or it deletes a row. The
//     setup inserts a row at each hot key of the tables of txLoad.tables
//     that it creates, and a row of each tenant at each hot key of the
//     tables with a tenant column that it creates,
//   - a batch that reads a whole table, or a range of its keys, with or
//     without a marker,
//   - a batch that reads, and then writes rows,
//   - a Query that reads a whole table, or a range of its keys,
//   - a batch that truncates a table that no batch drops, and sometimes
//     inserts rows into it after the truncate.
//     With a tenant ID, it truncates only the rows of the tenant of a table
//     with a tenant column,
//   - a batch that purges a tenant, its own with a tenant ID, and sometimes
//     inserts rows into a table after the purge,
//   - a batch that creates a table of txLoad.tables or of
//     txLoad.tenantTables, sometimes with IF NOT EXISTS, and sometimes
//     inserts rows into it. The tables that the setup does not create are
//     created this way, while other batches write to them,
//   - a batch that drops a table of txLoad.dropped, sometimes with IF
//     EXISTS; or that creates it, sometimes with IF NOT EXISTS, and
//     sometimes inserts rows into it; or that drops it with IF EXISTS,
//     creates it again, and inserts rows into it. Other batches insert rows
//     into these tables at the same time, and two batches can create one of
//     them at the same time,
//   - between these requests, a request on the tables of the types, which
//     have a column of every type and a primary key of every type that a key
//     can have (typeload.go), a request with expressions of the operators
//     and the functions, NOW(), and uuidv7() (exprload.go), and a request
//     with queries of more than one table: subqueries, WITH, UNION,
//     LIMIT, GROUP BY, the aggregate functions, DISTINCT, INSERT ... SELECT,
//     and RETURNING (queryload.go), and a request on the tables of the rules
//     of the tables: unique constraints, CHECK constraints, generated
//     columns, AUTO_INCREMENT keys, indexes, and links, with paths,
//     ARRAY(<query>), and IN (<query>) (tableload.go), a request on the
//     tables whose definitions ALTER TABLE changes (alterload.go), and a
//     request on the Streams of the Consumers (consumerload.go).
//
// One more worker, the worker of the changes, changes the definitions of
// those tables while the other workers run (alterload.go). The workers of
// the Consumers take the events of the Consumers with Consume, and settle
// them, while the other workers run (consumerworker.go).
//
// About a third of the batches go as an interactive transaction instead
// (interactive.go): the same statements, one at a time on a stream of
// Transaction, or statements that the client decides from the rows that it
// read before them. Some transactions have an idempotency key, and their
// clients send them again with the key (keys.go). A transaction of either
// kind sends its reads before its writes, and a transaction that writes ends
// with the insert of its marker.
// Some of the interactive transactions end with RollbackTx, and change
// nothing.
//
// A batch with a marker reads any table, and writes to the tables of
// txLoad.dropped only with INSERT. A drop of a table conflicts with each
// batch that read the table and writes, so such a batch does not commit
// after a drop of the table that came after its snapshot: the run of the
// batches one at a time in the commit order would fail at the read. A batch
// that inserts rows into a dropped table fails with OBJECT_NOT_FOUND, so it
// does not commit after the drop either.

// markerTable holds the marker of each shared batch that writes, and
// tenantMarkerTable holds the marker of each tenant batch that writes.
const (
	markerTable             = "marker"
	tenantMarkerTable       = "tn_marker"
	ddlMarkerPrefix         = "ddl-m-"
	createMarkerTable       = "CREATE TABLE " + markerTable + " (id INT64, PRIMARY KEY (id))"
	createTenantMarkerTable = "CREATE TABLE " + tenantMarkerTable + " (g h_tenant, id INT64, PRIMARY KEY (id)) TENANT KEY (g)"
)

// createTenantType creates h_tenant, the tenant type of the tenant column g
// of each table of the loads with TENANT KEY.
const createTenantType = "CREATE TENANT TYPE IF NOT EXISTS h_tenant AS STRING"

// dataColumns are the columns of each unindexed table of the data of the load:
// the key, the marker of the batch that wrote the row last, a value that can
// be NULL, and an amount that the batches move between the rows.
// indexedDataColumns adds single-column bitmap indexes on b and n.
const (
	dataColumns              = "(k INT64, w STRING, b Nullable(BOOL), n INT64, PRIMARY KEY (k))"
	indexedDataColumns       = "(k INT64, w STRING, b Nullable(BOOL), n INT64, PRIMARY KEY (k), INDEX (b), INDEX (n))"
	tenantDataColumns        = "(g h_tenant, k INT64, w STRING, b Nullable(BOOL), n INT64, PRIMARY KEY (k)) TENANT KEY (g)"
	tenantIndexedDataColumns = "(g h_tenant, k INT64, w STRING, b Nullable(BOOL), n INT64, PRIMARY KEY (k), INDEX (b), INDEX (n)) TENANT KEY (g)"
)

// tenantTablePrefix begins the names of the tables of the data with a tenant
// column, and no other name of a table of the load.
const tenantTablePrefix = "tn"

// isTenantTable reports whether the table name of the load has a tenant
// column.
func isTenantTable(name string) bool {
	return strings.HasPrefix(name, tenantTablePrefix) || slices.Contains(ruleTenantTables, name)
}

// insertColumns are the columns that an insert of the load writes, and
// tenantInsertColumns those of an insert into a table with a tenant column
// in a batch without a tenant ID.
const (
	insertColumns       = "(k, w, b, n)"
	tenantInsertColumns = "(g, k, w, b, n)"
)

// setupTenantTables is the number of the tables with a tenant column that the
// setup creates. Batches of the load create the others.
const setupTenantTables = 2

// startAmount is the amount n of a new row.
const startAmount = 100

// uniqueKeys is the first key of the rows that only one batch writes. The
// keys below it are the hot keys.
const uniqueKeys = 1 << 20

// rowsPerBatch is the most rows that one batch inserts.
const rowsPerBatch = 4

// In about one load in contendedOneIn, which the seed chooses, the load has
// contendedWorkers workers, and its batches write the one hot key of the
// first table.
const (
	contendedOneIn   = 4
	contendedWorkers = 16
)

// txLoad is the load of a run on a server. The seed decides it.
type txLoad struct {
	// types is the load of the tables of the types.
	types *typeLoad
	// tables are the names of the tables of the data that no batch drops.
	// The setup creates the first of them, and batches of the load create
	// the others. dropped are the names of the tables that batches of the
	// load drop and create again. The setup creates them. tenantTables are
	// the names of the tables of the data with a tenant column, which no
	// batch drops. tenants are the tenant IDs of the load.
	tables, dropped, tenantTables, tenants []string
	// setup are the batches that create the tables and populate initial rows
	// before the workers start.
	setup []txOp
	// workers holds the entry point and the requests of each worker.
	workers []txWorker
	// aged are the requests that wait for the max_age of a Stream, which a
	// run without a fault sends (withAged), or none.
	aged []txOp
}

// txWorker is one worker of the load. It sends its requests one after the
// other, through one entry point.
type txWorker struct {
	entry string
	ops   []txOp
}

// txOp is one request of the load.
type txOp struct {
	method string
	// tenant is the tenant of the request as a tenant ref (tenantRef), or ""
	// for none.
	tenant string
	// steps are the statements of a batch, the one statement of a Query, or
	// the first statements of a Transaction.
	steps []Step
	// decide, when it is not nil, gives the statements of a Transaction
	// after its first statements, from their results, and says whether the
	// client then ends the transaction with RollbackTx. A Transaction whose
	// statement fails does not decide.
	decide func(results []StepResult) (steps []Step, rollback bool)
	// rollback says that a Transaction ends with RollbackTx after its
	// statements, and not with CommitTx.
	rollback bool
	// limit, when it is not 0, is the time after which the client gives up
	// on a batch or a Query, so that its outcome is unknown.
	limit time.Duration
	// cut, when it is not nil, is where the client cuts its connection.
	cut *txCut
	// key, when it is not "", is the idempotency key of a batch or a
	// Transaction, and ttlSeconds its TTL in seconds, or 0 to leave the TTL
	// out. The client sends a request with a key again, with the same key,
	// while its outcome is unknown (keys.go).
	key        string
	ttlSeconds int64
	// fingerprint is the idempotency_fingerprint of the BeginTx of a
	// Transaction with a key, or "" for none.
	fingerprint string
	// wait is the time for which the client waits before it sends the
	// request.
	wait time.Duration
	// probe says that the request is an intentional boundary test that
	// expects INVALID_REQUEST. refusal says that the request breaks a rule
	// that refuses it with INVALID_REQUEST before it runs, whose answer
	// the checks judge (staticRefusal), so that its client records a
	// success as it records any other.
	probe   bool
	refusal bool
	// pageProbe says that the request is an intentional invalid/mismatched
	// page_token test that expects INVALID_VALUE.
	pageProbe bool
	// bitmapMemProbe says that the request intentionally exercises bitmap
	// combination over the 64 MiB statement_memory limit.
	bitmapMemProbe bool
	// awaitParts, when it is not 0, is the number of the live .cpart files
	// of the server that the client waits for before it sends the request
	// (awaitColumnarParts).
	awaitParts int
	// limitProbe, when it is not "", is the limit of the error
	// SIZE_LIMIT_EXCEEDED with which a Query of the load of the projection
	// fails by its plan (columnar_load.go).
	limitProbe string
	// pageChain identifies a multi-request Query pagination walk, or 0.
	pageChain int
	// pageWalk, when non-nil, executes a multi-page forward/backward walk.
	pageWalk *pageWalk
	// readOnly says that a batch or a Transaction is read_only: it reads
	// one snapshot, and records no read. dryRun says that a batch has
	// dry_run: it commits nothing.
	readOnly bool
	dryRun   bool
	// commitSteps is the number of the last statements of a Transaction
	// that go in CommitTx.steps, or 0 for none. commitOnly says that they
	// go nowhere else: a cut of the connection in a statement comes before
	// them.
	commitSteps int
	commitOnly  bool
	// forced is the kind of a Transaction whose between batch commits while
	// it runs (Request.Forced), or "".
	forced string
	// redriveProbe says that a batch REDRIVEs the events of a DLQ after
	// writes just under the limit of the writes of a transaction, which the
	// REDRIVE passes (consumerworker.go).
	redriveProbe bool
	// emits are the structured EmitMutations of a batch, and settlements
	// its structured Settlements.
	emits       []Emit
	settlements []Settlement
	// sched, when it is not nil, is what the client sets in the request at
	// its send, and keeps of its answer (schedload.go).
	sched *schedFill
	// minLatestCatalog asks the worker to attach the latest catalog version
	// seen from a prior DDL response via x-osmia-min-catalog-version.
	minLatestCatalog  bool
	minCatalogVersion string
	// planned says that the request is one of the worker of the changes of
	// the definitions (alterload.go), whose client neither cuts it nor gives
	// it an idempotency key. straddle is the kind of a Transaction across a
	// change of a definition, and between is the request that its client
	// sends after the first statements of the Transaction and before the
	// statements that it decides: the change, or another such Transaction.
	planned     bool
	straddle    string
	between     *txOp
	betweenMore []txOp
	// failsWith is the reason of the error with which a planned request
	// fails by its plan, as the batch whose second ALTER TABLE names a
	// column that the table does not have, or "".
	failsWith string
}

// pageWalk describes a multi-page forward and optional backward paginated read
// executed across Query, ExecuteTx, or interactive Transaction.
type pageWalk struct {
	chainID         int
	backward        bool
	maxPages        int
	yield           bool
	trailing        []Step
	invalidProbeSQL string
	useMarkerToken  bool
	// labelProbe, when it is not nil, holds the parameters of the first
	// statement with a label of ORDER BY SWITCH that no branch has, which a
	// Query sends after the walk, and which the server refuses with
	// INVALID_VALUE.
	labelProbe []Value
	// between, when non-nil, is executed once after page 0 succeeds and before
	// page 1 resumes with NextPageToken (or right after the forward loop if
	// page 0 returned no NextPageToken).
	between *txOp
}

// planner makes the requests of the load. It gives each batch that writes
// the next marker.
type planner struct {
	tables, dropped []string
	// tenantTables are the names of the tables of the data with a tenant
	// column, and tenants the tenant IDs of the load.
	tenantTables, tenants []string
	// created is the number of the tables of tables that the setup
	// creates.
	created int
	// hot is the number of the hot keys.
	hot int
	// contended says that the batches write the hot keys of one table.
	contended bool
	markers   int64
	// types is the load of the tables of the types, and typeKeyMarker and
	// typeKeyRow the marker and the number of the rows that the next batch
	// inserts into tyTable at the keys of the batch alone.
	types         *typeLoad
	typeKeyMarker int64
	typeKeyRow    int64
	// exKeyMarker and exKeyRow are the marker and the number of the rows
	// that the next batch inserts into exTable at the keys of the batch
	// alone.
	exKeyMarker int64
	exKeyRow    int64
	// rules is the shape of the load of the rules of the tables.
	rules *ruleLoad
	// pageChains assigns unique IDs to multi-request Query pagination walks.
	pageChains int
}

// newTxLoad returns the load that seed decides.
func newTxLoad(seed Seed) txLoad {
	l, _ := newTxLoadWithPlanner(seed)
	return l
}

// newTxLoadWithPlanner builds the load that seed decides and returns the
// planner so compact scenarios such as newCrashTxLoad can append unique
// markers and DDL keys without colliding with existing operations.
func newTxLoadWithPlanner(seed Seed) (txLoad, *planner) {
	shape := seed.Rand(streamShape)
	tables := 2 + shape.IntN(4)
	created := 1 + shape.IntN(tables)
	workers := 2 + shape.IntN(5)
	opsPerWorker := 10 + shape.IntN(31)
	p := &planner{hot: 2 + shape.IntN(4), created: created}
	if seed.Rand(streamContention).IntN(contendedOneIn) == 0 {
		// Many workers write one hot row, so that some batches conflict in
		// each of their runs at the same time as the others.
		p.hot, p.contended, workers = 1, true, contendedWorkers
	}
	for i := range tables {
		p.tables = append(p.tables, fmt.Sprintf("t%d", i))
	}
	for i := range 1 + shape.IntN(2) {
		p.dropped = append(p.dropped, fmt.Sprintf("d%d", i))
	}
	tr := seed.Rand(streamTenants)
	for i := range setupTenantTables + tr.IntN(2) {
		p.tenantTables = append(p.tenantTables, fmt.Sprintf("%s%d", tenantTablePrefix, i))
	}
	wantTenants := 2 + tr.IntN(3)
	seenShards := map[string]bool{}
	for idx := 0; len(p.tenants) < wantTenants; idx++ {
		cand := fmt.Sprintf("tenant-%d", idx)
		sid := shardmap.Default().ShardForTenant(tenantType, cand)
		if seenShards[sid] {
			continue
		}
		seenShards[sid] = true
		p.tenants = append(p.tenants, cand)
	}
	typeShape := seed.Rand(streamTypeShape)
	p.types = newTypeLoad(typeShape, p.hot)
	p.rules = newRuleLoad(seed.Rand(streamRuleShape), p.contended)
	l := txLoad{tables: p.tables, dropped: p.dropped, tenantTables: p.tenantTables, tenants: p.tenants, types: p.types}
	ddlSteps := slices.Concat(tenantTypeCreateSteps(), []Step{{SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: createFlipTable}, {SQL: createOptTable}})
	for _, name := range slices.Concat(p.tables[:created], p.tenantTables[:setupTenantTables], p.dropped) {
		ddlSteps = append(ddlSteps, Step{SQL: createDataForLoad(name, false)})
	}
	ddlSteps = append(ddlSteps, p.types.createSteps()...)
	ddlSteps = append(ddlSteps, exprCreateSteps()...)
	ddlSteps = append(ddlSteps, ruleCreateSteps()...)
	ddlSteps = append(ddlSteps, createStreamSteps()...)
	ddlSteps = append(ddlSteps, consumerCreateSteps()...)
	ddlSteps = append(ddlSteps, alterCreateSteps()...)
	ddlSteps = append(ddlSteps, ktCreateSteps()...)
	ddlSteps = append(ddlSteps, analyticsCreateSteps()...)
	ddlSteps = append(ddlSteps, columnarCreateSteps()...)
	ddlSteps = append(ddlSteps, unsettledCreateSteps()...)

	var sharedSteps []Step
	for _, name := range p.tables[:created] {
		sharedSteps = append(sharedSteps, p.hotRows(name, ""))
	}
	sharedSteps = append(sharedSteps, p.types.insertSteps(typeShape)...)
	sharedSteps = append(sharedSteps, flipSetupStep())
	sharedSteps = append(sharedSteps, exprInsertSteps(seed.Rand(streamExprShape))...)
	sharedSteps = append(sharedSteps, p.ruleSharedSetup()...)
	alterShape := seed.Rand(streamAlterShape)
	sharedSteps = append(sharedSteps, p.alterSetupSteps(alterShape)...)
	sharedSteps = append(sharedSteps, p.ktSharedSetup()...)
	anShape := seed.Rand(streamAnalyticsShape)
	sharedSteps = append(sharedSteps, p.analyticsSharedSetup(anShape)...)

	l.setup = []txOp{
		p.ddlOp(ddlSteps),
		{method: MethodExecuteTx, steps: p.marked(sharedSteps), minLatestCatalog: true},
	}
	for _, tn := range p.tenants {
		var tenantSteps []Step
		for _, name := range p.tenantTables[:setupTenantTables] {
			tenantSteps = append(tenantSteps, p.hotRows(name, tn))
		}
		tenantSteps = append(tenantSteps, p.ruleTenantSetup(tn)...)
		tenantSteps = append(tenantSteps, p.alterTenantSetupSteps(alterShape)...)
		tenantSteps, tenantEmits := p.setupEvents(tn, tenantSteps)
		l.setup = append(l.setup, txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, tenantSteps), emits: tenantEmits, minLatestCatalog: true})
	}
	l.setup = append(l.setup, p.ktTenantSetup()...)
	l.setup = append(l.setup, p.analyticsTenantSetup(anShape)...)
	for w := range workers {
		rng := seed.Rand(streamWorker + uint64(w))
		modes := seed.Rand(streamSendModes + uint64(w))
		typed := seed.Rand(streamTypes + uint64(w))
		exprs := seed.Rand(streamExprs + uint64(w))
		queries := seed.Rand(streamQueries + uint64(w))
		rules := seed.Rand(streamRules + uint64(w))
		pages := seed.Rand(streamPages + uint64(w))
		events := seed.Rand(streamEvents + uint64(w))
		sched := seed.Rand(streamScheduled + uint64(w))
		alters := seed.Rand(streamAlters + uint64(w))
		cons := seed.Rand(streamConsumers + uint64(w))
		dyn := seed.Rand(streamDynamic + uint64(w))
		kt := seed.Rand(streamTenantTypes + uint64(w))
		an := seed.Rand(streamAnalytics + uint64(w))
		tw := txWorker{entry: EntryGRPC}
		if rng.IntN(2) == 1 {
			tw.entry = EntryHTTPJSON
		}
		for range opsPerWorker {
			if typed.IntN(typeOpOneIn) == 0 {
				op := p.typeOp(typed)
				if typed.IntN(100) < 3 {
					op.limit = time.Duration(1 + typed.Int64N(int64(2*time.Millisecond)))
				}
				tw.ops = append(tw.ops, op)
			}
			if exprs.IntN(exprOpOneIn) == 0 {
				op := p.exprOp(exprs)
				if exprs.IntN(100) < 3 {
					op.limit = time.Duration(1 + exprs.Int64N(int64(2*time.Millisecond)))
				}
				tw.ops = append(tw.ops, op)
			}
			if queries.IntN(queryOpOneIn) == 0 {
				op := p.queryOp(queries)
				if queries.IntN(100) < 3 {
					op.limit = time.Duration(1 + queries.Int64N(int64(2*time.Millisecond)))
				}
				tw.ops = append(tw.ops, op)
			}
			if rules.IntN(tableOpOneIn) == 0 {
				op := p.ruleOp(rules)
				if rules.IntN(100) < 3 {
					op.limit = time.Duration(1 + rules.Int64N(int64(2*time.Millisecond)))
				}
				tw.ops = append(tw.ops, op)
			}
			if pages.IntN(pageOpOneIn) == 0 {
				tw.ops = append(tw.ops, p.pageOp(pages))
			}
			if events.IntN(streamOpOneIn) == 0 {
				tw.ops = append(tw.ops, p.streamOp(events))
			}
			if sched.IntN(schedOpOneIn) == 0 {
				tw.ops = append(tw.ops, p.schedOp(sched)...)
			}
			if alters.IntN(altOpOneIn) == 0 {
				tw.ops = append(tw.ops, p.altOp(alters))
			}
			if cons.IntN(consumerOpOneIn) == 0 {
				tw.ops = append(tw.ops, p.consumerOp(cons))
			}
			if dyn.IntN(dynamicOpOneIn) == 0 {
				tw.ops = append(tw.ops, p.dynamicOp(dyn))
			}
			if dyn.IntN(forcedOptionalOneIn) == 0 {
				tw.ops = append(tw.ops, p.forcedOptional(dyn)...)
			}
			if kt.IntN(tenantTypeOpOneIn) == 0 {
				tw.ops = append(tw.ops, p.tenantTypeOp(kt)...)
			}
			if an.IntN(analyticsOpOneIn) == 0 {
				tw.ops = append(tw.ops, p.analyticsOp(an)...)
			}
			op := p.next(rng, created)
			if rng.IntN(100) < 3 {
				op.limit = time.Duration(1 + rng.Int64N(int64(2*time.Millisecond)))
			}
			tw.ops = append(tw.ops, p.sendMode(modes, op))
			if follow, ok := p.postDDLFollowUp(rng, op); ok {
				tw.ops = append(tw.ops, follow)
			}
		}
		l.workers = append(l.workers, tw)
	}
	p.addSkipMixOps(seed.Rand(streamSkipMix), &l)
	if len(l.workers) >= 2 && len(p.tenants) > 0 {
		// Pair concurrent composite-LINK parent delete vs child insert and
		// cross-link ORDER BY pagination vs concurrent mutations across workers
		// 0 and 1 on the same tenant after connection warm-up so both races
		// overlap reliably across seeds.
		hotTn := p.tenants[0]
		makeCCWalk := func() txOp {
			p.pageChains++
			return txOp{
				method: MethodQuery,
				tenant: hotTn,
				steps: []Step{{
					SQL:      "SELECT s.id, s.l1.rank, s.w FROM " + ccTable + " AS s ORDER BY s.l1.rank ASC NULLS LAST",
					PageSize: 1,
					PageDir:  PageForward,
				}},
				pageWalk: &pageWalk{
					chainID:  p.pageChains,
					backward: true,
					maxPages: 10,
					yield:    true,
				},
			}
		}
		makeDelCP := func(b int64) txOp {
			return txOp{
				method: MethodExecuteTx,
				tenant: hotTn,
				steps:  p.markedIn(hotTn, []Step{{SQL: "DELETE FROM " + cpTable + " WHERE a = $p1 AND b = $p2", Params: []Value{Int64Value(0), Int64Value(b)}}}),
			}
		}
		makeInsCC := func(b int64) txOp {
			return txOp{
				method: MethodExecuteTx,
				tenant: hotTn,
				steps: p.markedIn(hotTn, []Step{{
					SQL:    "INSERT INTO " + ccTable + " (id, a, b, c, w) VALUES ($p1, $p2, $p3, $p4, $p5)",
					Params: []Value{p.newKey(0), Int64Value(0), Int64Value(b), Int64Value(b), p.writer()},
				}}),
			}
		}
		makeUpdCP := func(rank int64) txOp {
			return txOp{
				method: MethodExecuteTx,
				tenant: hotTn,
				steps: p.markedIn(hotTn, []Step{
					{SQL: "UPDATE " + cpTable + " SET rank = $p1, w = $p2 WHERE a = $p3 AND b = $p4", Params: []Value{Int64Value(rank), p.writer(), Int64Value(0), Int64Value(0)}},
					{SQL: "INSERT INTO " + ccPKTable + " (a, b, seq, w) VALUES ($p1, $p2, $p3, $p4)", Params: []Value{Int64Value(0), Int64Value(1), p.newKey(0), p.writer()}},
				}),
			}
		}
		at0 := min(2, len(l.workers[0].ops))
		at1 := min(2, len(l.workers[1].ops))
		l.workers[0].ops = slices.Insert(l.workers[0].ops, at0, makeDelCP(1), makeDelCP(0), makeCCWalk(), makeDelCP(1))
		l.workers[1].ops = slices.Insert(l.workers[1].ops, at1, makeInsCC(1), makeUpdCP(15), makeInsCC(0), makeUpdCP(25), makeInsCC(1))
	}
	l.workers = append(l.workers, txWorker{entry: EntryGRPC, ops: p.alterPlan(seed.Rand(streamAlterPlan))})
	l.workers = append(l.workers, txWorker{entry: EntryGRPC, ops: p.columnarPlan(seed.Rand(streamColumnarPlan))})
	p.addStreamOps(seed.Rand(streamStreamShape), &l)
	p.addSchedOps(seed.Rand(streamScheduledShape), &l)
	p.addConsumerOps(seed.Rand(streamConsumerShape), &l)
	if len(l.workers) >= 2 && seed.Rand(streamBitmapMemProbe).IntN(bitmapMemProbeOneIn) == 0 {
		// Place the bitmap working-memory probe mid-stream on worker 0 so it
		// overlaps concurrent worker requests cleanly without stalling TestShortRun.
		mid := len(l.workers[0].ops) / 2
		l.workers[0].ops = slices.Insert(l.workers[0].ops, mid, bitmapMemProbeOp())
	}
	p.addKeys(seed, &l)
	return l, p
}

// newCrashTxLoad builds a compact multi-worker load for server VFS crash-point
// sweeps and store-fault runs. It covers regular worker DML, atomic writes of
// the rows of a table and of an event of a Stream, arithmetic-minimal
// stream segment rotation (3 events filling seg 0 + 4th starting
// seg 1 under smallSegmentSize) and a surviving scheduled event, PURGE
// TENANT, CREATE/EMIT/DROP STREAM, and online ALTER TABLE (tenanted and DROP
// COLUMN straddle).
func newCrashTxLoad(seed Seed) txLoad {
	l, _ := newCrashTxLoadWithTail(seed)
	return l
}

// newCrashTxLoadWithTail builds the crash load together with sequential tail
// operations (CREATE/EMIT/DROP STREAM followed by a tenant-shard write that
// pushes Meta's checkpoint ahead of shard_0 without syncing shard_0).
func newCrashTxLoadWithTail(seed Seed) (txLoad, []txOp) {
	l, p := newTxLoadWithPlanner(seed)
	rng := seed.Rand(streamAlterPlan + 1)
	modes := seed.Rand(streamSendModes + 99)

	// keepNonWorkQueue takes up to n regular ops that do not touch cwWorkStream
	// so segment 0 of ev_cw holds exactly the 3 compaction-target events.
	keepNonWorkQueue := func(ops []txOp, n int) []txOp {
		var out []txOp
		for _, op := range ops {
			if len(out) == n {
				break
			}
			touches := false
			for _, st := range op.steps {
				if strings.Contains(st.SQL, cwWorkStream) {
					touches = true
					break
				}
			}
			for _, em := range op.emits {
				if em.Stream == cwWorkStream {
					touches = true
					break
				}
			}
			if !touches {
				out = append(out, op)
			}
		}
		return out
	}

	// Regular worker 0: first 2 ops + an atomic table and Stream op + 4
	// events rotating ev_cw seg 0 -> seg 1 (3 in seg 0, 1 in seg 1) + 1
	// scheduled event on ev_sched. The first two events of seg 0 are of
	// compactTruncatedTenant, which streamCompactTruncateOp truncates, and the
	// others, and a fifth event, of compactTenant, on the same shard, so
	// that the drive of the compaction acks two and leaves one in process.
	var w0 txWorker
	if len(l.workers) > 0 {
		w0 = l.workers[0]
		w0.ops = keepNonWorkQueue(w0.ops, 2)
	}
	wqMarker := p.markers + 1
	wqEvents := make([]loadEvent, 0, 6)
	for k := range 5 {
		tag := eventTag(wqMarker, k)
		pad := max(0, 230-len(tag))
		payload := append([]byte(tag), slices.Repeat([]byte{byte('a' + k)}, pad)...)
		wqEvents = append(wqEvents, loadEvent{
			stream:  cwWorkStream,
			typ:     cwJobType,
			payload: payload,
		})
	}
	wqEvents = append(wqEvents, loadEvent{
		stream:  schedStream,
		typ:     eventTypes[0],
		payload: []byte(eventTag(wqMarker, 5) + "crash-sched"),
		vis:     visibility{kind: visAfter, after: 5 * time.Second},
	})
	w0Tenant, truncated := compactTenant, compactTruncatedTenant()
	truncatedSteps, _ := p.emitSteps(truncated, wqEvents[:2])
	wqSteps, _ := p.emitSteps(w0Tenant, wqEvents[2:])
	w0.ops = append(w0.ops,
		p.rowsAndEventOp(rng, modes, w0Tenant),
		txOp{method: MethodExecuteTx, steps: p.marked([]Step{
			{SQL: "UPDATE " + shCfgTable + " SET v = v + 1, tag = $p1, w = $p2 WHERE k = $p3", Params: []Value{StringValue("crash"), p.writer(), Int64Value(0)}},
			{SQL: "INSERT INTO " + nomTable + " (id, code, uid, w) VALUES ($p1, $p2, $p3, $p4)", Params: []Value{p.newKey(0), StringValue("crash"), UUIDValue("01900000-0000-7000-8000-00000000c0de"), p.writer()}},
		})},
		txOp{method: MethodExecuteTx, tenant: truncated, steps: p.markedIn(truncated, truncatedSteps)},
		txOp{method: MethodExecuteTx, tenant: w0Tenant, steps: p.markedIn(w0Tenant, wqSteps)},
		p.ddlOp([]Step{{SQL: crashStreamSpec.create()}}),
		txOp{
			method:           MethodExecuteTx,
			minLatestCatalog: true,
			steps: p.marked([]Step{{
				SQL:    "EMIT INTO " + crashStream + " (type, payload) VALUES ($p1, $p2)",
				Params: []Value{StringValue("order.created"), BytesValue([]byte(eventTag(p.markers+1, 0)))},
			}}),
		},
		p.ddlOp([]Step{{SQL: "DROP STREAM " + crashStream}}),
	)

	// Regular worker 1: first 2 ops + Data Shard atomic table and Stream op +
	// a combined transaction of ON ROW ERROR SKIP, sent twice with its key +
	// PURGE TENANT of a tenant with a row on the same Data Shard.
	var w1 txWorker
	if len(l.workers) > 1 {
		w1 = l.workers[1]
		w1.ops = keepNonWorkQueue(w1.ops, 2)
	}
	tn := p.tenants[0]
	w1.ops = append(w1.ops, p.rowsAndEventOp(rng, modes, tn))
	w1.ops = append(w1.ops, p.skipMixOp(rng, skipMixKeyed)...)
	w1.ops = append(w1.ops,
		txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{
			{SQL: "INSERT INTO " + tnShOutTable + " (k, cfg_k, seen_v, w) SELECT $p1, k, v, $p2 FROM " + shCfgTable + " WHERE k = $p3", Params: []Value{p.newKey(0), p.writer(), Int64Value(0)}},
			{SQL: "INSERT INTO " + ccTable + " (id, a, b, c, w) VALUES ($p1, 0, NULL, 0, $p2)", Params: []Value{p.newKey(1), p.writer()}},
		})},
	)
	purgeTn := tenantOnShardOf(tn, "crash-purge-tenant")
	w1.ops = append(w1.ops,
		txOp{method: MethodExecuteTx, tenant: purgeTn, steps: p.markedIn(purgeTn, []Step{p.hotRows(p.tenantTables[0], purgeTn)})},
		txOp{method: MethodExecuteTx, tenant: purgeTn, steps: p.markedIn(purgeTn, []Step{{SQL: "PURGE TENANT"}})},
	)
	// Worker 2: compact online ALTER TABLE plan (tenanted standard and DROP
	// COLUMN interactive straddle).
	w2 := txWorker{entry: EntryGRPC, ops: p.crashAlterPlan()}

	// Sequential tail: CREATE/EMIT/DROP STREAM ev_crash on shard_0 followed by
	// a 4.5 KiB write on tn's Data Shard (not shard_0), forcing a checkpoint
	// where Meta has checkpointed DROP STREAM ev_crash while shard_0 still
	// holds ev_crash's state at an older catalog version, and a follow-up
	// barrier write on the same tenant shard so tn's Run loop finishes the
	// synchronous checkpoint before SIGTERM runs Close's SyncAllTo.
	tailTable := p.tenantTables[0]
	tailOps := []txOp{
		p.ddlOp([]Step{{SQL: crashStreamSpec.create()}}),
		{
			method:           MethodExecuteTx,
			minLatestCatalog: true,
			steps: p.marked([]Step{{
				SQL:    "EMIT INTO " + crashStream + " (type, payload) VALUES ($p1, $p2)",
				Params: []Value{StringValue("order.created"), BytesValue([]byte(eventTag(p.markers+1, 0)))},
			}}),
		},
		p.ddlOp([]Step{{SQL: "DROP STREAM " + crashStream}}),
		{
			method: MethodExecuteTx,
			tenant: tn,
			steps: p.markedIn(tn, []Step{{
				SQL:    "INSERT INTO " + tailTable + " " + insertColumns + " VALUES ($p1, $p2, NULL, $p3)",
				Params: []Value{p.newKey(0), StringValue(fmt.Sprintf("m%d.%s", p.markers+1, strings.Repeat("x", 4500))), Int64Value(startAmount)},
			}}),
		},
		{
			method: MethodExecuteTx,
			tenant: tn,
			steps: p.markedIn(tn, []Step{{
				SQL:    "INSERT INTO " + tailTable + " " + insertColumns + " VALUES ($p1, $p2, NULL, $p3)",
				Params: []Value{p.newKey(0), p.writer(), Int64Value(startAmount)},
			}}),
		},
	}

	l.workers = []txWorker{w0, w1, w2}
	return l, tailOps
}

// analyticsOpOneIn says how often a step of a worker sends requests of the
// load of the analytic queries (analyticsOp).
const analyticsOpOneIn = 3

// bitmapMemProbeOneIn says how often a seed schedules a bitmap working-memory
// limit probe alongside concurrent worker requests.
const bitmapMemProbeOneIn = 4

// bitmapMemProbeOp builds a fast in-statement working-memory pressure query
// whose two UNION rows consume just under 64 MiB (MemoryMax - 14 bytes) so
// that the UNION ALL branch combining single-column bitmap indexes on bmTable
// crosses the 64 MiB statement_memory limit inside access.EvalBitmap while
// sending ~33 KiB over the wire and returning no rows.
func bitmapMemProbeOp() txOp {
	const sql = "WITH " +
		"b0 AS (SELECT CAST($p1 AS STRING) AS s), " +
		"b1 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b0), " +
		"b2 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b1), " +
		"b3 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b2), " +
		"b4 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b3), " +
		"b5 AS (SELECT s || s || s || s || s || s || s || s AS s FROM b4), " +
		"u AS (" +
		"SELECT '1' || s || $p2 AS x FROM b5 " +
		"UNION " +
		"SELECT '2' || s || $p3 AS x FROM b5 " +
		"UNION ALL " +
		"SELECT w AS x FROM " + bmTable + " WHERE (cat = 0 OR cat = 1) AND (flag = true OR has(tags, 'a'))" +
		") SELECT count(*) FROM u"
	seedStr := StringValue(strings.Repeat("a", 1023))
	padStr := StringValue(strings.Repeat("b", 32408))
	return txOp{
		method:         MethodQuery,
		steps:          []Step{{SQL: sql, Params: []Value{seedStr, padStr, padStr}}},
		bitmapMemProbe: true,
	}
}

// createData returns the statement that creates the unindexed table name of the data.
func createData(name string, ifNotExists bool) string {
	columns := dataColumns
	if isTenantTable(name) {
		columns = tenantDataColumns
	}
	if ifNotExists {
		return "CREATE TABLE IF NOT EXISTS " + name + " " + columns
	}
	return "CREATE TABLE " + name + " " + columns
}

// isIndexedDataTable reports whether the load table name carries single-column
// bitmap indexes on b and n. t0 and tn0 remain unindexed so every run verifies
// the row IDs of tables without an index alongside multi-indexed data tables.
func isIndexedDataTable(name string) bool {
	return name != "t0" && name != tenantTablePrefix+"0"
}

// createDataForLoad returns the CREATE TABLE statement for a data table in
// newTxLoad, declaring single-column bitmap indexes on b and n for all tables
// except t0 and tn0.
func createDataForLoad(name string, ifNotExists bool) string {
	if !isIndexedDataTable(name) {
		return createData(name, ifNotExists)
	}
	columns := indexedDataColumns
	if isTenantTable(name) {
		columns = tenantIndexedDataColumns
	}
	if ifNotExists {
		return "CREATE TABLE IF NOT EXISTS " + name + " " + columns
	}
	return "CREATE TABLE " + name + " " + columns
}

// dropData returns the statement that drops the table name of the data.
func dropData(name string, ifExists bool) Step {
	if ifExists {
		return Step{SQL: "DROP TABLE IF EXISTS " + name}
	}
	return Step{SQL: "DROP TABLE " + name}
}

// selectAll returns the statement that reads every row of the table name.
func selectAll(name string) Step { return Step{SQL: "SELECT * FROM " + name} }

// next returns the next request of a worker, which reads its random numbers
// from rng. created is the number of the tables that the setup creates.
func (p *planner) next(rng *rand.Rand, created int) txOp {
	k := rng.IntN(100)
	// A batch that runs DDL has no tenant ID.
	tn := ""
	if k < 91 && rng.IntN(2) == 0 {
		tn = p.tenants[rng.IntN(len(p.tenants))]
	}
	batch := func(steps []Step) txOp { return txOp{method: MethodExecuteTx, tenant: tn, steps: steps} }
	scope := p.tablesFor(tn)
	switch {
	case k < 50:
		return batch(p.markedIn(tn, p.writes(rng, tn)))
	case k < 62:
		if rng.IntN(4) == 0 {
			return batch(p.reads(rng, scope))
		}
		return batch(p.markedIn(tn, p.reads(rng, scope)))
	case k < 72:
		return batch(p.markedIn(tn, append(p.reads(rng, scope), p.writes(rng, tn)...)))
	case k < 86:
		readScope := p.tenantTables
		if tn == "" && rng.IntN(2) == 0 {
			readScope = p.all()
		}
		step := p.read(rng, readScope)
		// A Query without a tenant reads a table with a tenant column
		// across the tenants.
		if tn == "" && slices.ContainsFunc(p.tenantTables, func(name string) bool {
			return strings.HasPrefix(step.SQL, "SELECT * FROM "+name+" ") || step.SQL == "SELECT * FROM "+name
		}) {
			step.SQL = "CROSS TENANT " + step.SQL
		}
		return txOp{method: MethodQuery, tenant: tn, steps: []Step{step}}
	case k < 91:
		return batch(p.markedIn(tn, p.removal(rng, tn)))
	case k < 93:
		// Probe boundary rejections without a marker: alternating DDL+DML mix
		// and tenant access to a shared table.
		if rng.IntN(2) == 0 {
			s, _ := p.insert(rng, p.tables[0], 0, "")
			return txOp{method: MethodExecuteTx, steps: []Step{{SQL: createDataForLoad(p.dropped[0], true)}, s}, probe: true}
		}
		return txOp{method: MethodExecuteTx, tenant: p.tenants[rng.IntN(len(p.tenants))], steps: []Step{selectAll(p.tables[0])}, probe: true}
	case k < 96:
		// A table that the setup does not create, or the last table that it
		// creates, so that some of the creates find the name taken.
		name := p.tables[created-1+rng.IntN(len(p.tables)-created+1)]
		if rng.IntN(3) == 0 {
			name = p.tenantTables[setupTenantTables-1+rng.IntN(len(p.tenantTables)-setupTenantTables+1)]
		}
		return p.ddlOp([]Step{{SQL: createDataForLoad(name, rng.IntN(2) == 0)}})
	}
	return p.ddlOp(p.dropOrCreate(rng))
}

// postDDLFollowUp returns an immediate follow-up Query or ExecuteTx on a
// newly created permanent table so post-DDL reads and writes are exercised both
// with and without x-osmia-min-catalog-version.
func (p *planner) postDDLFollowUp(rng *rand.Rand, op txOp) (txOp, bool) {
	if op.method != MethodExecuteTx || len(op.steps) != 1 || !strings.HasPrefix(op.steps[0].SQL, "CREATE TABLE ") {
		return txOp{}, false
	}
	name := createdTable(op.steps[0].SQL)
	if name == "" || slices.Contains(p.dropped, name) {
		return txOp{}, false
	}
	tn := ""
	if isTenantTable(name) {
		tn = p.tenants[rng.IntN(len(p.tenants))]
	}
	minLatest := rng.IntN(2) == 0
	if rng.IntN(2) == 0 {
		return txOp{
			method:           MethodQuery,
			tenant:           tn,
			steps:            []Step{{SQL: "SELECT * FROM " + name + " WHERE k = $p1", Params: []Value{p.hotKey(rng)}}},
			minLatestCatalog: minLatest,
		}, true
	}
	ins, _ := p.insert(rng, name, 0, tn)
	return txOp{
		method:           MethodExecuteTx,
		tenant:           tn,
		steps:            p.markedIn(tn, []Step{ins}),
		minLatestCatalog: minLatest,
	}, true
}

// removal returns statements that remove rows in a batch with the tenant ID
// tn, or with none when tn is "": a truncate of a table in scope, or a purge
// of tn when tn is non-empty. An insert into the same table sometimes follows.
func (p *planner) removal(rng *rand.Rand, tn string) []Step {
	if tn == "" {
		name := p.tables[rng.IntN(len(p.tables))]
		steps := []Step{{SQL: "TRUNCATE TABLE " + name}}
		if rng.IntN(2) == 0 {
			s, _ := p.insert(rng, name, 0, "")
			steps = append(steps, s)
		}
		return steps
	}
	name := p.tenantTables[rng.IntN(len(p.tenantTables))]
	var steps []Step
	if rng.IntN(2) == 0 {
		steps = []Step{{SQL: "PURGE TENANT"}}
	} else {
		steps = []Step{{SQL: "TRUNCATE TABLE " + name}}
	}
	if rng.IntN(2) == 0 {
		s, _ := p.insert(rng, name, 0, tn)
		steps = append(steps, s)
	}
	return steps
}

// dropOrCreate returns pure DDL statements that drop or create a table of
// p.dropped.
func (p *planner) dropOrCreate(rng *rand.Rand) []Step {
	name := p.dropped[rng.IntN(len(p.dropped))]
	switch k := rng.IntN(100); {
	case k < 35:
		return []Step{dropData(name, rng.IntN(2) == 0)}
	case k < 75:
		return []Step{{SQL: createDataForLoad(name, rng.IntN(2) == 0)}}
	}
	return []Step{dropData(name, true), {SQL: createDataForLoad(name, false)}}
}

// tablesFor returns the data tables in the scope of tn: tenantTables when tn
// is non-empty, or shared tables when tn is "".
func (p *planner) tablesFor(tn string) []string {
	if tn != "" {
		return p.tenantTables
	}
	return slices.Concat(p.tables, p.dropped)
}

// tableFor returns a permanent data table in the scope of tn. In a contended
// load, it returns the first table of that scope.
func (p *planner) tableFor(rng *rand.Rand, tn string) string {
	names := p.tables
	if tn != "" {
		names = p.tenantTables
	}
	if p.contended {
		return names[0]
	}
	return names[rng.IntN(len(names))]
}

// all returns every table of the data.
func (p *planner) all() []string { return slices.Concat(p.tables, p.dropped, p.tenantTables) }

// hotKey returns a hot key.
func (p *planner) hotKey(rng *rand.Rand) Value { return Int64Value(int64(rng.IntN(p.hot))) }

// writer returns the value of the column w that the next batch writes.
func (p *planner) writer() Value { return writerValue(p.markers + 1) }

// writerValue returns the value of the column w that the transaction with
// the marker m writes: "m" and the marker, which writerMarker reads back.
func writerValue(m int64) Value {
	if m%longWriterEvery != 0 {
		return StringValue(fmt.Sprintf("m%d", m))
	}
	return StringValue(fmt.Sprintf("m%d.%s", m, strings.Repeat("w", longWriterBytes)))
}

// writerMarker returns the marker of the batch that wrote the value w of the
// column w, which writer returned. ok is false for another value.
func writerMarker(w string) (int64, bool) {
	text, ok := strings.CutPrefix(w, "m")
	if !ok {
		return 0, false
	}
	text, _, _ = strings.Cut(text, ".")
	m, err := strconv.ParseInt(text, 10, 64)
	return m, err == nil
}

// The batches of each longWriterEvery markers write a column w of
// longWriterBytes more bytes, so that the rows are large values of the
// storage engine with the small thresholds, and the engine moves them into
// value files.
const (
	longWriterEvery = 3
	longWriterBytes = 300
)

// reads returns one or two statements that read tables of names.
func (p *planner) reads(rng *rand.Rand, names []string) []Step {
	steps := []Step{p.read(rng, names)}
	if rng.IntN(3) == 0 {
		steps = append(steps, p.read(rng, names))
	}
	return steps
}

// read returns a statement that reads a whole table of names, or a range of
// the keys of such a table: of the hot keys, or of the keys of the batches
// alone.
func (p *planner) read(rng *rand.Rand, names []string) Step {
	name := names[rng.IntN(len(names))]
	if rng.IntN(2) == 0 {
		return selectAll(name)
	}
	lo := int64(rng.IntN(p.hot))
	hi := lo + 1 + int64(rng.IntN(p.hot))
	if rng.IntN(3) == 0 {
		lo = uniqueKeys + int64(rng.IntN(int(p.markers+1)*rowsPerBatch))
		hi = lo + 4*rowsPerBatch
	}
	return Step{SQL: "SELECT * FROM " + name + " WHERE k >= $p1 AND k < $p2", Params: []Value{Int64Value(lo), Int64Value(hi)}}
}

// writes returns statements that write rows in a batch with the tenant ID
// tn, or with none when tn is "": one or two inserts into any table, or, in
// a table that no batch drops, a move of an amount from one hot row to
// another, an addition to the amount of a hot row, a write of NULL to the
// amount of a hot row, or a delete of a hot row. Without a tenant ID, the
// statements on a hot key of a table with a tenant column write the row of
// each tenant at that key.
func (p *planner) writes(rng *rand.Rand, tn string) []Step {
	name := p.tableFor(rng, tn)
	switch k := rng.IntN(100); {
	case k < 50:
		var steps []Step
		row := 0
		all := p.tablesFor(tn)
		for range 1 + rng.IntN(2) {
			s, n := p.insert(rng, all[rng.IntN(len(all))], row, tn)
			row += n
			steps = append(steps, s)
		}
		return steps
	case k < 75:
		amount := Int64Value(int64(1 + rng.IntN(10)))
		return []Step{
			{SQL: "UPDATE " + name + " SET n = n - $p1, w = $p2 WHERE k = $p3", Params: []Value{amount, p.writer(), p.hotKey(rng)}},
			{SQL: "UPDATE " + name + " SET n = n + $p1, w = $p2 WHERE k = $p3", Params: []Value{amount, p.writer(), p.hotKey(rng)}},
		}
	case k < 88:
		amount := Int64Value(int64(rng.IntN(11) - 5))
		if rng.IntN(3) == 0 {
			return []Step{{SQL: "UPDATE " + name + " SET b = $p1, n = n + $p2, w = $p3 WHERE k = $p4", Params: []Value{bmFlag(rng), amount, p.writer(), p.hotKey(rng)}}}
		}
		return []Step{{SQL: "UPDATE " + name + " SET n = n + $p1, w = $p2 WHERE k = $p3", Params: []Value{amount, p.writer(), p.hotKey(rng)}}}
	case k < 92:
		return []Step{{SQL: "UPDATE " + name + " SET n = $p1, w = $p2 WHERE k = $p3", Params: []Value{NullValue(), p.writer(), p.hotKey(rng)}}}
	}
	return []Step{{SQL: "DELETE FROM " + name + " WHERE k = $p1", Params: []Value{p.hotKey(rng)}}}
}

// hotRows returns a statement that inserts a row at each hot key into name,
// scoped to tn when non-empty.
func (p *planner) hotRows(name, _ string) Step {
	var tuples []string
	var params []Value
	for k := range p.hot {
		tuples = append(tuples, "("+paramMarks(len(params), 4)+")")
		params = append(params, Int64Value(int64(k)), p.writer(), NullValue(), Int64Value(startAmount))
	}
	return Step{SQL: "INSERT INTO " + name + " " + insertColumns + " VALUES " + strings.Join(tuples, ", "), Params: params}
}

// insert returns a statement that inserts one or two rows into the table
// name, in a batch with the tenant ID tn, or with none when tn is "", and
// the number of its rows. The rows of the batch before it are row. The
// marker of the batch is the next marker, which marked gives to the batch.
// In a batch with a tenant ID, an insert into a table with a tenant column
// leaves out the tenant column, which the server fills. Without one, each
// row gets a tenant ID of the load.
func (p *planner) insert(rng *rand.Rand, name string, row int, tn string) (Step, int) {
	n := 1 + rng.IntN(2)
	marker := p.markers + 1
	columns := insertColumns
	withTenant := isTenantTable(name) && tn == ""
	if withTenant {
		columns = tenantInsertColumns
	}
	var tuples []string
	var params []Value
	for j := range n {
		k := Int64Value(int64(uniqueKeys) + marker*rowsPerBatch + int64(row+j))
		if rng.IntN(4) == 0 {
			k = p.hotKey(rng)
		}
		b := NullValue()
		if v := rng.IntN(3); v > 0 {
			b = BoolValue(v == 1)
		}
		if withTenant {
			tuples = append(tuples, "("+paramMarks(len(params), 5)+")")
			params = append(params, StringValue(p.tenants[rng.IntN(len(p.tenants))]))
		} else {
			tuples = append(tuples, "("+paramMarks(len(params), 4)+")")
		}
		params = append(params, k, p.writer(), b, Int64Value(startAmount))
	}
	return Step{SQL: "INSERT INTO " + name + " " + columns + " VALUES " + strings.Join(tuples, ", "), Params: params}, n
}

// ddlMarkerKey returns the idempotency key that carries the marker m of a
// DDL batch.
func ddlMarkerKey(m int64) string {
	return fmt.Sprintf("%s%d", ddlMarkerPrefix, m)
}

// parseDDLMarker returns the marker of the idempotency key key when it has
// ddlMarkerPrefix.
func parseDDLMarker(key string) (int64, bool) {
	rest, ok := strings.CutPrefix(key, ddlMarkerPrefix)
	if !ok {
		return 0, false
	}
	m, err := strconv.ParseInt(rest, 10, 64)
	if err != nil || m <= 0 {
		return 0, false
	}
	return m, true
}

// markerStep returns the statement that inserts the marker m into markerTable.
func markerStep(m int64) Step {
	return Step{SQL: "INSERT INTO " + markerTable + " (id) VALUES ($p1)", Params: []Value{Int64Value(m)}}
}

// markerStepIn returns the statement that inserts the marker m into the
// marker table of the tenant ref tn (tenantMarkerTableOf) when tn is
// non-empty, or into markerTable otherwise.
func markerStepIn(tn string, m int64) Step {
	if tn != "" {
		return Step{SQL: "INSERT INTO " + tenantMarkerTableOf(tn) + " (id) VALUES ($p1)", Params: []Value{Int64Value(m)}}
	}
	return markerStep(m)
}

// tenantMarkerTableOf returns the table of the markers of the batches with
// the tenant ref tn: tenantMarkerTable for h_tenant, and the marker table of
// the tenant type of tn in the load of the tenant types for another type.
// Each has the columns of tenantMarkerTable.
func tenantMarkerTableOf(tn string) string {
	name := refTypeName(tn)
	if name == tenantTypeName {
		return tenantMarkerTable
	}
	return ktMarkerPrefix + strings.TrimPrefix(name, "h_")
}

// tenantMarkerTables returns the tables of the markers of the batches with a
// tenant, of each tenant type of tenantTypes.
func tenantMarkerTables() []string {
	out := make([]string, 0, len(tenantTypes))
	for _, tt := range tenantTypes {
		out = append(out, tenantMarkerTableOf(tt.name+tenantRefSep))
	}
	return out
}

// isMarkerTable reports whether name is markerTable or a table of
// tenantMarkerTables.
func isMarkerTable(name string) bool {
	return name == markerTable || slices.Contains(tenantMarkerTables(), name)
}

// isMarkerInsert reports whether the statement sql inserts a marker.
func isMarkerInsert(sql string) bool {
	rest, ok := strings.CutPrefix(sql, "INSERT INTO ")
	if !ok {
		return false
	}
	name, _, _ := strings.Cut(rest, " ")
	return isMarkerTable(name)
}

// marked returns steps with the insert of the next marker at the end.
func (p *planner) marked(steps []Step) []Step {
	p.markers++
	return append(steps, markerStep(p.markers))
}

// markedIn returns steps with the insert of the next marker at the end in
// the scope of tn.
func (p *planner) markedIn(tn string, steps []Step) []Step {
	p.markers++
	return append(steps, markerStepIn(tn, p.markers))
}

// ddlOp returns an ExecuteTx request for pure DDL steps, identified by a
// DDL marker idempotency key.
func (p *planner) ddlOp(steps []Step) txOp {
	p.markers++
	return txOp{method: MethodExecuteTx, steps: steps, key: ddlMarkerKey(p.markers)}
}

// finalReads returns the requests that read every table of the load after
// the load: a Query of each table of the data, of markerTable,
// tenantMarkerTable, and flipTable, of each table of the types, in the order of its key,
// and of the tables of the expressions, with the Query of uuidv7() and NOW().
// The Query of a table with a tenant column is a CROSS TENANT query.
func (l txLoad) finalReads() []txOp {
	var ops []txOp
	for _, name := range slices.Concat([]string{markerTable}, l.tables, l.dropped) {
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{selectAll(name)}})
	}
	for _, name := range slices.Concat([]string{tenantMarkerTable}, l.tenantTables) {
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{{SQL: "CROSS TENANT " + selectAll(name).SQL}}})
	}
	return slices.Concat(ops, []txOp{flipFinalRead()}, l.types.finalReads(), exprFinalReads(), ruleFinalReads(), streamFinalReads(l.tenants), altFinalReads(), consumerFinalReads(consumerTenants(l.tenants)), ktFinalReads(), columnarFinalReads())
}

// serverClient sends the requests of the load to a server through one entry
// point. It keeps each connection that it opens, so that it can cut them.
type serverClient struct {
	entry, addr string
	db          osmiav1connect.DatabaseServiceClient
	tr          *http.Transport

	mu    sync.Mutex
	conns []net.Conn
}

// newServerClient returns a client of the server at the address addr,
// through the entry point entry.
func newServerClient(addr, entry string) (*serverClient, error) {
	c := &serverClient{entry: entry, addr: addr}
	if err := c.connect(); err != nil {
		return nil, err
	}
	return c, nil
}

// connect gives the client a new transport, which has no connection yet.
func (c *serverClient) connect() error {
	var protocols http.Protocols
	var opts []connecthttp.Option
	switch c.entry {
	case EntryGRPC:
		protocols.SetUnencryptedHTTP2(true)
		opts = append(opts, connecthttp.WithGRPC())
	case EntryHTTPJSON:
		protocols.SetHTTP1(true)
		opts = append(opts, connecthttp.WithProtoJSON())
	default:
		return fmt.Errorf("the harness has no client for the entry point %q", c.entry)
	}
	var d net.Dialer
	tr := &http.Transport{Protocols: &protocols, DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := d.DialContext(ctx, network, addr)
		if err == nil {
			c.mu.Lock()
			c.conns = append(c.conns, conn)
			c.mu.Unlock()
		}
		return conn, err
	}}
	cc := connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: tr}, "http://"+c.addr, opts...))
	c.db, c.tr = osmiav1connect.NewDatabaseServiceClient(cc), tr
	return nil
}

// close closes the connections of the client.
func (c *serverClient) close() { c.tr.CloseIdleConnections() }

// cut closes each connection that the client opened, as a client that goes
// away does: the requests in flight on them end, and the server sees the
// connection end. It is safe to call while a request runs.
func (c *serverClient) cut() error {
	c.mu.Lock()
	conns := c.conns
	c.conns = nil
	c.mu.Unlock()
	var errs []error
	for _, conn := range conns {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = append(errs, fmt.Errorf("cut a connection of the client: %w", err))
		}
	}
	return errors.Join(errs...)
}

// reconnect gives a client that cut its connections a new transport, so that
// its next request opens a new connection, and does not find a cut one.
func (c *serverClient) reconnect() error {
	c.close()
	return c.connect()
}

// executeTx sends in with ExecuteTx, or with ExecuteCatalogTx when it is a
// transaction of the catalog, as catalogRequest says, and returns the
// response as a response of ExecuteTx.
func (c *serverClient) executeTx(ctx context.Context, in *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	if !catalogRequest(in) {
		return c.db.ExecuteTx(ctx, in)
	}
	out, err := c.db.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{
		Statements:     in.GetSteps(),
		IdempotencyKey: in.GetIdempotencyKey(),
		IdempotencyTtl: in.GetIdempotencyTtl(),
		Tag:            in.GetTag(),
	})
	if err != nil {
		return nil, err
	}
	return &osmiav1.ExecuteTxResponse{Results: out.GetResults(), Replayed: out.GetReplayed()}, nil
}

// catalogRequest reports whether in is a transaction of the catalog: one
// with no tenant ID whose first statement begins with CREATE, ALTER, DROP,
// GRANT, or REVOKE, other than ALTER CLUSTER. Each statement that begins
// with these words is DDL or a statement of authentication, but ALTER
// CLUSTER, so the first words decide the RPC, as a client of the server
// decides it with no read of the catalog.
func catalogRequest(in *osmiav1.ExecuteTxRequest) bool {
	if in.GetTenant() != nil || len(in.GetSteps()) == 0 {
		return false
	}
	words := strings.Fields(strings.ToUpper(in.GetSteps()[0].GetSql()))
	if len(words) < 2 || words[0] == "ALTER" && words[1] == "CLUSTER" {
		return false
	}
	switch words[0] {
	case "CREATE", "ALTER", "DROP", "GRANT", "REVOKE":
		return true
	}
	return false
}

// send sends req, and returns the response. It sends a Transaction with the
// statements of req, the last CommitSteps of them in CommitTx.steps, and
// commits it.
func (c *serverClient) send(ctx context.Context, req *Request) (*Response, error) {
	switch req.Method {
	case MethodTransaction:
		tx := txOp{tenant: req.Tenant, steps: req.Steps, key: req.Key, ttlSeconds: req.TTLSeconds, readOnly: req.ReadOnly, commitSteps: req.CommitSteps}
		if req.Key != "" {
			// A fingerprint without a key is no request of the API: a
			// send without the key, as the serial run makes, has none.
			tx.fingerprint = req.Fingerprint
		}
		run, err := c.transact(ctx, tx, nil, nil)
		if err != nil {
			return nil, err
		}
		if run.err != nil {
			return nil, run.err
		}
		return &Response{Results: run.results, Replayed: run.replayed}, nil
	case MethodExecuteTx:
		settlements, err := settlementSteps(req.Settlements)
		if err != nil {
			return nil, err
		}
		in := &osmiav1.ExecuteTxRequest{Tenant: requestTenant(req.Tenant), IdempotencyKey: req.Key, IdempotencyTtl: protoTTL(req.TTLSeconds), ReadOnly: req.ReadOnly, DryRun: req.DryRun}
		for _, s := range req.Steps {
			step, err := protoStep(s)
			if err != nil {
				return nil, err
			}
			in.Steps = append(in.Steps, step)
		}
		in.Steps = append(append(in.Steps, emitSteps(req.Emits)...), settlements...)
		callCtx, info := connect.NewClientContext(ctx)
		if req.MinCatalogVersion != "" {
			info.RequestHeader().Set("x-osmia-min-catalog-version", req.MinCatalogVersion)
		}
		out, err := c.executeTx(callCtx, in)
		if err != nil {
			return nil, err
		}
		res := &Response{Replayed: out.GetReplayed()}
		if vals := info.ResponseHeader().Values("x-osmia-catalog-version"); len(vals) > 0 {
			res.CatalogVersion = vals[0]
		}
		results := out.GetResults()
		if !out.GetReplayed() && len(results) != len(in.GetSteps()) {
			return nil, fmt.Errorf("the batch of %d statements got %d results", len(in.GetSteps()), len(results))
		}
		if len(results) == len(in.GetSteps()) {
			for _, r := range results[len(req.Steps) : len(req.Steps)+len(req.Emits)] {
				res.Emits = append(res.Emits, emitResultOf(r))
			}
			results = results[:len(req.Steps)]
		}
		for _, r := range results {
			sr, err := stepResultOf(r)
			if err != nil {
				return nil, err
			}
			res.Results = append(res.Results, sr)
		}
		return res, nil
	case MethodQuery:
		if len(req.Steps) != 1 {
			return nil, fmt.Errorf("a Query has %d statements, and the harness sends a Query with one", len(req.Steps))
		}
		params, err := protoParams(req.Steps[0].Params)
		if err != nil {
			return nil, err
		}
		callCtx, info := connect.NewClientContext(ctx)
		if req.MinCatalogVersion != "" {
			info.RequestHeader().Set("x-osmia-min-catalog-version", req.MinCatalogVersion)
		}
		stream, err := c.db.Query(callCtx, &osmiav1.QueryRequest{
			Sql:       req.Steps[0].SQL,
			Params:    params,
			Tenant:    requestTenant(req.Tenant),
			PageSize:  req.Steps[0].PageSize,
			PageToken: req.Steps[0].PageToken,
		})
		if err != nil {
			return nil, err
		}
		var cols []*osmiav1.Column
		var rows []*osmiav1.Row
		var nextTok, prevTok string
		for first := true; ; first = false {
			part, err := stream.Receive()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, errors.Join(err, stream.Close())
			}
			if first {
				cols = part.GetColumns()
			}
			rows = append(rows, part.GetRows()...)
			nextTok = part.GetNextPageToken()
			prevTok = part.GetPrevPageToken()
		}
		if err := stream.Close(); err != nil {
			return nil, err
		}
		sr, err := resultOf(0, cols, rows)
		if err != nil {
			return nil, err
		}
		sr.NextPageToken = nextTok
		sr.PrevPageToken = prevTok
		return &Response{Results: []StepResult{sr}}, nil
	}
	return nil, fmt.Errorf("the harness has no request with the method %q", req.Method)
}

// protoTTL returns the idempotency_ttl of seconds seconds, or nil for 0.
func protoTTL(seconds int64) *durationpb.Duration {
	if seconds == 0 {
		return nil
	}
	return durationpb.New(time.Duration(seconds) * time.Second)
}

// notRun holds the reasons of the errors that say that a request of the
// load did not run, and so changed nothing.
var notRun = map[string]bool{
	reasons.UniqueViolation.Reason():     true,
	reasons.NotNullViolation.Reason():    true,
	reasons.CheckViolation.Reason():      true,
	reasons.ReferenceViolation.Reason():  true,
	reasons.DependentsExist.Reason():     true,
	reasons.ObjectNotFound.Reason():      true,
	reasons.ObjectAlreadyExists.Reason(): true,
	reasons.TxConflict.Reason():          true,
	reasons.LeaderUnavailable.Reason():   true,
	// An assert of a statement whose count does not pass, which
	// checkAsserts checks.
	reasons.AssertionFailed.Reason(): true,
	// The load never sends another request with a key that it used in a
	// tenant, and the check of TX-6 reports this error.
	reasons.IdempotencyKeyReused.Reason(): true,
	// The limits of the Streams, which reject an EMIT and abort its
	// transaction.
	reasons.BufferFull.Reason():          true,
	reasons.TenantQuotaExceeded.Reason(): true,
	// The scheduled events: a name that a scheduled event holds, and a
	// receipt that names no scheduled event. A CANCEL of a receipt of an
	// event of another tenant than the transaction fails with
	// TENANT_MISMATCH, which only an event of the wrong tenant causes, and
	// the checks of the events report that event (TN-1).
	reasons.NamedEventExists.Reason(): true,
	reasons.ReceiptInvalid.Reason():   true,
	reasons.TenantMismatch.Reason():   true,
	// The errors of the expressions, whose reasons checkErrors checks.
	reasons.ValueOutOfRange.Reason(): true,
	reasons.DivisionByZero.Reason():  true,
	reasons.InvalidValue.Reason():    true,
	// A Struct of another shape than its column, which a worker writes
	// without knowing what the changes of the fields did so far, and which
	// checkErrors checks on the states that its request can have read. A
	// statement of the worker of the changes or of a Transaction across a
	// change gets it only from a server that runs it on the definition
	// before a change, which the check of the online changes reports.
	reasons.TypeMismatch.Reason(): true,
}

// errUnexpected says that the server answered with an error that the load
// does not cause. It is a defect in the load, or in the server.
var errUnexpected = errors.New("the server answered with an error that the load does not cause")

// codeInternal is the code of an error of a defect in the DB.
var codeInternal = connect.CodeInternal.String()

// outcomeOf returns the outcome of a request that ended with err, and the
// code and the reason of the error. An error with the code INTERNAL has an
// unknown outcome: the checkers report it. outcomeOf returns an error that
// wraps errUnexpected for an error that the load does not cause.
func outcomeOf(err error) (o Outcome, code, reason string, _ error) {
	if err == nil {
		return OK, "", "", nil
	}
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok || !ce.IsRemote() {
		// The client made the error without an answer of the server: an
		// error of the transport, the limit of the request, or a response
		// that ends in the middle because the server process ended. The
		// request can have run.
		return Unknown, "", "", nil
	}
	reason, rerr := reasonOf(ce)
	if rerr != nil {
		return "", "", "", rerr
	}
	code = ce.Code().String()
	switch {
	case notRun[reason]:
		return Fail, code, reason, nil
	case reason == reasons.CommitResultUnknown.Reason():
		return Unknown, code, reason, nil
	case reason != "" || ce.Code() == connect.CodeUnimplemented || ce.Code() == connect.CodeInvalidArgument:
		return "", "", "", fmt.Errorf("%w: %w", errUnexpected, err)
	}
	// An error with no reason comes from the transport, from the limit of
	// the request, or from a defect of the server. The request can have
	// run.
	return Unknown, code, "", nil
}

// reasonAndLimitOf returns the reason and metadata "limit" field of the error
// ce, or "" when absent.
func reasonAndLimitOf(ce *connect.Error) (reason, limit string, err error) {
	for _, d := range ce.Details() {
		m, derr := connectproto.UnmarshalErrorDetail(d)
		if derr != nil {
			return "", "", fmt.Errorf("decode a detail of the error %w: %w", ce, derr)
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			reason = info.GetReason()
			if md := info.GetMetadata(); md != nil {
				limit = md["limit"]
			}
		}
	}
	return reason, limit, nil
}

// reasonOf returns the reason of the error ce, or "" when it has none.
func reasonOf(ce *connect.Error) (string, error) {
	r, _, err := reasonAndLimitOf(ce)
	return r, err
}

// sendAll sends the requests ops to the server at addr through the entry
// point entry, one after the other, as worker w of the life life, and
// records each in rec. A Transaction goes through gRPC, the only entry point
// with streams in both directions. A request with an idempotency key whose
// outcome is unknown goes again with the same key, up to maxResends times,
// as a client that does not know whether it committed does. sendAll returns
// an error only when it cannot send or record a request, which is a defect
// in the harness, or when the server answers with an error that the load
// does not cause.
func sendAll(ctx context.Context, addr, entry string, life, w int, ops []txOp, rec *recorder) (err error) {
	clients := map[string]*serverClient{}
	defer func() {
		for _, c := range clients {
			c.close()
		}
	}()
	var lastCatalogVersion string
	receipts := receiptKeeper{}
	for _, p := range ops {
		e := entry
		if p.method == MethodTransaction {
			e = EntryGRPC
		}
		c, ok := clients[e]
		if !ok {
			if c, err = newServerClient(addr, e); err != nil {
				return err
			}
			clients[e] = c
		}
		if p.wait > 0 {
			<-clock.NewTimer(clock.Real{}, p.wait).C()
		}
		if p.awaitParts > 0 {
			if err := awaitColumnarParts(ctx, addr, p.awaitParts); err != nil {
				return fmt.Errorf("worker %d: %w", w, err)
			}
		}
		if p.minLatestCatalog && lastCatalogVersion != "" {
			p.minCatalogVersion = lastCatalogVersion
		}
		if p.pageWalk != nil && p.method != MethodTransaction {
			ver, err := c.sendPageWalk(ctx, life, w, p, rec)
			if err != nil {
				return err
			}
			if ver != "" {
				lastCatalogVersion = ver
			}
			continue
		}
		p = receipts.fill(p)
		o, ver, res, err := c.sendOp(ctx, life, w, p, rec)
		if err != nil {
			return err
		}
		receipts.keep(p, res)
		if ver != "" {
			lastCatalogVersion = ver
		}
		again := p
		again.cut, again.wait = nil, 0
		for n := 0; o == Unknown && p.key != "" && n < maxResends; n++ {
			if p.minLatestCatalog && lastCatalogVersion != "" {
				again.minCatalogVersion = lastCatalogVersion
			}
			var rver string
			if o, rver, _, err = c.sendOp(ctx, life, w, again, rec); err != nil {
				return err
			}
			if rver != "" {
				lastCatalogVersion = rver
			}
		}
	}
	return nil
}

// sendOp sends the request p as worker w of the life life, records it in
// rec, as sendAll does, and returns its outcome, catalog version header, and
// response (if any). A Transaction has no catalog version header, and
// returns the one of the request that its client sent between its
// statements. After a cut of its connections, the client connects again for
// its next request.
func (c *serverClient) sendOp(ctx context.Context, life, w int, p txOp, rec *recorder) (Outcome, string, *Response, error) {
	end, ver, err := c.sendOpEnd(ctx, life, w, p, rec)
	return Outcome(end.Type), ver, end.Response, err
}

// sendOpEnd sends the request p as sendOp does, and returns the end of the
// request that it records, with the reason of its error, and the catalog
// version header.
func (c *serverClient) sendOpEnd(ctx context.Context, life, w int, p txOp, rec *recorder) (Event, string, error) {
	req := &Request{
		Method:            p.method,
		EntryPoint:        c.entry,
		Life:              life,
		Tenant:            p.tenant,
		Key:               p.key,
		TTLSeconds:        p.ttlSeconds,
		Fingerprint:       p.fingerprint,
		MinCatalogVersion: p.minCatalogVersion,
		PageChain:         p.pageChain,
		PageProbe:         p.pageProbe,
		BitmapMemProbe:    p.bitmapMemProbe,
		RedriveProbe:      p.redriveProbe,
		Emits:             p.emits,
		Settlements:       p.settlements,
		Straddle:          p.straddle,
		ReadOnly:          p.readOnly,
		DryRun:            p.dryRun,
		Forced:            p.forced,
		Planned:           p.planned && p.straddle == "",
		FailsWith:         p.failsWith,
	}
	if p.method != MethodTransaction {
		req.Steps = p.steps
	}
	op, err := rec.request(w, req)
	if err != nil {
		return Event{}, "", fmt.Errorf("worker %d: record the start of a request: %w", w, err)
	}
	var end Event
	var ver string
	if p.method == MethodTransaction {
		between := func() error { return nil }
		if p.between != nil {
			between = func() error {
				seq := append([]txOp{*p.between}, p.betweenMore...)
				for _, b := range seq {
					if b.minLatestCatalog {
						b.minCatalogVersion = p.minCatalogVersion
					}
					if b.wait > 0 {
						<-clock.NewTimer(clock.Real{}, b.wait).C()
					}
					var err error
					_, ver, _, err = c.sendOp(ctx, life, w, b, rec)
					if err != nil {
						return err
					}
				}
				return nil
			}
		}
		end, err = c.sendTransaction(ctx, op, w, p, rec, between)
	} else {
		end, err = c.sendRequest(ctx, req, p)
	}
	if err != nil {
		return Event{}, "", fmt.Errorf("worker %d, operation %d: %w", w, op, err)
	}
	rec.answer(op, w, end)
	if end.Cut {
		if err := c.reconnect(); err != nil {
			return Event{}, "", fmt.Errorf("worker %d, operation %d: %w", w, op, err)
		}
	}
	if end.Response != nil && end.Response.CatalogVersion != "" {
		ver = end.Response.CatalogVersion
	}
	return end, ver, nil
}

// sendPageWalk executes a multi-page Query walk or a multi-step paginated
// ExecuteTx, recording each request in rec.
func (c *serverClient) sendPageWalk(ctx context.Context, life, w int, p txOp, rec *recorder) (string, error) {
	pw := p.pageWalk
	base := p.steps[0]
	maxPages := pw.maxPages
	if maxPages <= 0 {
		maxPages = 8
	}
	latestVer := p.minCatalogVersion
	if p.method == MethodQuery {
		step := base
		step.PageDir = PageForward
		var lastPrev, sampleTok string
		betweenRan := false
		runBetween := func() error {
			if pw.between == nil || betweenRan {
				return nil
			}
			betweenRan = true
			bop := *pw.between
			if bop.minLatestCatalog && latestVer != "" {
				bop.minCatalogVersion = latestVer
			}
			_, bver, _, err := c.sendOp(ctx, life, w, bop, rec)
			if err != nil {
				return err
			}
			if bver != "" {
				latestVer = bver
			}
			return nil
		}
		for page := 0; page < maxPages; page++ {
			if page > 0 && pw.yield {
				runtime.Gosched()
			}
			cur := txOp{
				method:            MethodQuery,
				tenant:            p.tenant,
				planned:           p.planned,
				minCatalogVersion: latestVer,
				steps:             []Step{step},
				pageChain:         pw.chainID,
			}
			o, ver, res, err := c.sendOp(ctx, life, w, cur, rec)
			if err != nil {
				return latestVer, err
			}
			if ver != "" {
				latestVer = ver
			}
			if o != OK || res == nil || len(res.Results) != 1 {
				if err := runBetween(); err != nil {
					return latestVer, err
				}
				return latestVer, nil
			}
			sr := res.Results[0]
			if sr.NextPageToken != "" && sampleTok == "" {
				sampleTok = sr.NextPageToken
			}
			lastPrev = sr.PrevPageToken
			if page == 0 && sr.NextPageToken != "" && pw.between != nil {
				if err := runBetween(); err != nil {
					return latestVer, err
				}
			}
			if sr.NextPageToken == "" {
				break
			}
			step.PageToken = sr.NextPageToken
			step.PageDir = PageForward
		}
		if err := runBetween(); err != nil {
			return latestVer, err
		}
		if pw.backward && lastPrev != "" {
			step := base
			step.PageToken = lastPrev
			step.PageDir = PageBackward
			for page := 0; page < maxPages; page++ {
				if pw.yield {
					runtime.Gosched()
				}
				cur := txOp{
					method:            MethodQuery,
					tenant:            p.tenant,
					planned:           p.planned,
					minCatalogVersion: latestVer,
					steps:             []Step{step},
					pageChain:         pw.chainID,
				}
				o, ver, res, err := c.sendOp(ctx, life, w, cur, rec)
				if err != nil {
					return latestVer, err
				}
				if ver != "" {
					latestVer = ver
				}
				if o != OK || res == nil || len(res.Results) != 1 {
					return latestVer, nil
				}
				sr := res.Results[0]
				if sr.PrevPageToken == "" {
					break
				}
				step.PageToken = sr.PrevPageToken
			}
		}
		if pw.useMarkerToken {
			probeStep := base
			probeStep.PageToken = pageTokenMarker
			probeStep.PageDir = PageForward
			if _, _, _, err := c.sendOp(ctx, life, w, txOp{
				method:    MethodQuery,
				tenant:    p.tenant,
				steps:     []Step{probeStep},
				pageProbe: true,
			}, rec); err != nil {
				return latestVer, err
			}
		} else if pw.labelProbe != nil {
			probeStep := Step{SQL: base.SQL, Params: pw.labelProbe, PageSize: base.PageSize, PageDir: PageForward}
			if _, _, _, err := c.sendOp(ctx, life, w, txOp{
				method:    MethodQuery,
				tenant:    p.tenant,
				steps:     []Step{probeStep},
				pageProbe: true,
			}, rec); err != nil {
				return latestVer, err
			}
		} else if pw.invalidProbeSQL != "" && sampleTok != "" {
			probeStep := Step{
				SQL:       pw.invalidProbeSQL,
				Params:    base.Params,
				PageSize:  base.PageSize,
				PageToken: sampleTok,
				PageDir:   PageForward,
			}
			if _, _, _, err := c.sendOp(ctx, life, w, txOp{
				method:    MethodQuery,
				tenant:    p.tenant,
				steps:     []Step{probeStep},
				pageProbe: true,
			}, rec); err != nil {
				return latestVer, err
			}
		}
		return latestVer, nil
	}
	// Multi-step paginated ExecuteTx: fetch a seed page (and optional second
	// page for prev_page_token) via Query, then send multiple paginated SqlSteps
	// in one ExecuteTx on a single snapshot.
	seed1 := base
	seed1.PageDir = PageForward
	o, _, res1, err := c.sendOp(ctx, life, w, txOp{method: MethodQuery, tenant: p.tenant, steps: []Step{seed1}}, rec)
	if err != nil {
		return latestVer, err
	}
	steps := []Step{seed1}
	if o == OK && res1 != nil && len(res1.Results) == 1 && res1.Results[0].NextPageToken != "" {
		tok1 := res1.Results[0].NextPageToken
		step2 := base
		step2.PageToken = tok1
		step2.PageDir = PageForward
		steps = append(steps, step2)
		if pw.backward {
			o2, _, res2, err := c.sendOp(ctx, life, w, txOp{method: MethodQuery, tenant: p.tenant, steps: []Step{step2}}, rec)
			if err != nil {
				return latestVer, err
			}
			if o2 == OK && res2 != nil && len(res2.Results) == 1 && res2.Results[0].PrevPageToken != "" {
				step3 := base
				step3.PageToken = res2.Results[0].PrevPageToken
				step3.PageDir = PageBackward
				steps = append(steps, step3)
			}
		}
	}
	steps = append(steps, pw.trailing...)
	_, ver, _, err := c.sendOp(ctx, life, w, txOp{
		method:   MethodExecuteTx,
		tenant:   p.tenant,
		steps:    steps,
		cut:      p.cut,
		readOnly: p.readOnly,
	}, rec)
	if ver != "" {
		latestVer = ver
	}
	return latestVer, err
}

// hasPagedStep reports whether any step in steps has pagination enabled.
func hasPagedStep(steps []Step) bool {
	for _, s := range steps {
		if s.PageSize > 0 {
			return true
		}
	}
	return false
}

// sendRequest sends the batch or the Query req of p, and returns the end of
// its operation. With the cut of p, it cuts the connections of the client
// after the delay of the cut, when the request has not ended then.
func (c *serverClient) sendRequest(ctx context.Context, req *Request, p txOp) (Event, error) {
	opCtx, cancel := ctx, context.CancelFunc(func() {})
	if p.limit > 0 {
		//testcheck:allow the client gives up on the request at its limit, as a client of the DB does, so that the outcome is unknown
		opCtx, cancel = context.WithTimeout(ctx, p.limit)
	}
	defer cancel()
	tenantPaged := req.Tenant != "" && hasPagedStep(req.Steps)
	if p.cut == nil {
		res, sendErr := c.send(opCtx, req)
		if end, ok, err := expectedFailureEnd(sendErr, false, req); ok || err != nil {
			return end, err
		}
		return requestEnd(res, sendErr, false, p.probe, p.refusal, p.pageProbe, p.sizeLimit(), tenantPaged)
	}
	//testcheck:allow the client cuts its connection at a time in the middle of the request, as a client that goes away does
	at, stopAt := context.WithTimeout(context.Background(), p.cut.delay)
	defer stopAt()
	cutErr := make(chan error, 1)
	stop := context.AfterFunc(at, func() { cutErr <- c.cut() })
	res, sendErr := c.send(opCtx, req)
	cut := !stop()
	if cut {
		if err := <-cutErr; err != nil {
			return Event{}, err
		}
	}
	if end, ok, err := expectedFailureEnd(sendErr, cut, req); ok || err != nil {
		return end, err
	}
	return requestEnd(res, sendErr, cut, p.probe, p.refusal, p.pageProbe, p.sizeLimit(), tenantPaged)
}

// sizeLimit returns the limit of the error SIZE_LIMIT_EXCEEDED with which
// the request p can fail by its plan, or "" for none.
func (p txOp) sizeLimit() string {
	if p.bitmapMemProbe {
		return "statement_memory"
	}
	return p.limitProbe
}

// requestEnd returns the end of the operation of a batch or a Query that
// ended with the response res or the error sendErr. cut says that the client
// cut its connection while the request ran. sizeLimit, when it is not "",
// is the limit of the error SIZE_LIMIT_EXCEEDED with which the request can
// fail by its plan.
func requestEnd(res *Response, sendErr error, cut, probe, refusal, pageProbe bool, sizeLimit string, tenantPaged bool) (Event, error) {
	if sizeLimit != "" {
		if ce, ok := errors.AsType[*connect.Error](sendErr); ok && ce.IsRemote() {
			if r, lim, rerr := reasonAndLimitOf(ce); rerr == nil && r == reasons.SizeLimitExceeded.Reason() && lim == sizeLimit {
				return Event{Type: string(Fail), Code: ce.Code().String(), Reason: r, ErrorLimit: lim, Cut: cut, Error: sendErr.Error()}, nil
			}
		}
	}
	o, code, reason, err := outcomeOf(sendErr)
	if refusal {
		if ce, ok := errors.AsType[*connect.Error](sendErr); ok && ce.IsRemote() {
			if r, rerr := reasonOf(ce); rerr == nil && r == reasons.InvalidRequest.Reason() {
				return Event{Type: string(Fail), Code: ce.Code().String(), Reason: r, Cut: cut, Error: sendErr.Error()}, nil
			}
		}
	}
	if probe {
		if ce, ok := errors.AsType[*connect.Error](sendErr); ok {
			if r, rerr := reasonOf(ce); rerr == nil && r == reasons.InvalidRequest.Reason() {
				return Event{Type: string(Fail), Code: ce.Code().String(), Reason: r, Cut: cut, Error: sendErr.Error()}, nil
			}
		}
		if o == OK {
			return Event{}, fmt.Errorf("a boundary probe succeeded instead of failing with INVALID_REQUEST")
		}
	}
	if tenantPaged {
		// A tenant-scoped paginated request rejected with INVALID_REQUEST is
		// recorded as Fail so the checker can report TN-1 rather than aborting
		// the worker when a defect drops the tenant ID from the statement.
		if ce, ok := errors.AsType[*connect.Error](sendErr); ok && ce.IsRemote() {
			if r, rerr := reasonOf(ce); rerr == nil && r == reasons.InvalidRequest.Reason() {
				return Event{Type: string(Fail), Code: ce.Code().String(), Reason: r, Cut: cut, Error: sendErr.Error()}, nil
			}
		}
	}
	if pageProbe && o == OK {
		return Event{}, fmt.Errorf("a page token probe succeeded instead of failing with INVALID_VALUE")
	}
	if err != nil {
		return Event{}, err
	}
	end := Event{Type: string(o), Response: res, Code: code, Reason: reason, Cut: cut}
	if sendErr != nil {
		end.Error = sendErr.Error()
	}
	return end, nil
}

// rowsAndEventOp returns a single transaction that atomically writes the
// rows of a table and an event of a Stream on one shard, with the tenant ID
// tn, or with none when tn is "". When it has no EmitMutation, it also runs
// as an interactive Transaction (including rollbacks) via sendMode.
func (p *planner) rowsAndEventOp(rng *rand.Rand, modes *rand.Rand, tn string) txOp {
	steps := p.writes(rng, tn)
	events := p.events(rng, tn, 1, false)
	events[0].stream = keepStream
	if rng.IntN(2) == 0 {
		events[0].structured = false
	}
	emitSQL, emits := p.emitSteps(tn, events)
	steps = append(steps, emitSQL...)
	op := txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps), emits: emits}
	if len(emits) == 0 {
		return p.sendMode(modes, op)
	}
	return op
}

// expectedFailureEnd returns the end of the operation of a request that
// expects a failure, when it ended with that failure: a batch of a REDRIVE
// near the limit of the writes that failed with TX_TOO_LARGE and
// limit=writes. ok is false for another end, which the checks then compare
// with what the request expects.
func expectedFailureEnd(sendErr error, cut bool, req *Request) (end Event, ok bool, err error) {
	if !req.RedriveProbe {
		return Event{}, false, nil
	}
	ce, isConnect := errors.AsType[*connect.Error](sendErr)
	if !isConnect || !ce.IsRemote() {
		return Event{}, false, nil
	}
	reason, limit, err := reasonAndLimitOf(ce)
	if err != nil || reason != reasons.TxTooLarge.Reason() || limit != "writes" {
		return Event{}, false, err
	}
	return Event{Type: string(Fail), Code: ce.Code().String(), Reason: reason, ErrorLimit: limit, Cut: cut, Error: sendErr.Error()}, true, nil
}

// tenantOnShardOf returns the first tenant ID prefix-0, prefix-1, and so on
// that the default shard map places on the Data Shard of the tenant tn.
func tenantOnShardOf(tn, prefix string) string {
	shard := shardmap.Default().ShardForTenant(tenantType, tn)
	for i := 0; ; i++ {
		if cand := fmt.Sprintf("%s-%d", prefix, i); shardmap.Default().ShardForTenant(tenantType, cand) == shard {
			return cand
		}
	}
}

// The requests of the dynamic SQL of the load: OPTIONAL terms of WHERE and
// items of SET, whose parameters the request gives, gives as NULL, or leaves
// out, on the tables of the data, which have bitmap indexes on b and n but
// for the first tables (isIndexedDataTable). The statements have a fixed
// text: only the parameters change. About one step of a worker in
// dynamicOpOneIn sends one, and a parameter of an OPTIONAL part is left out
// in about one request in optionalOmitted.
const (
	dynamicOpOneIn  = 3
	optionalOmitted = 2
)

// optionalSearches are the reads of the dynamic SQL, of the columns of the
// data, with %s for the name of the table. The first has only OPTIONAL
// terms, with a parameter twice in one term; the second has a required range
// of the key, and an OPTIONAL term with a required parameter, whose control
// parameter is the other one; the third puts has() under NOT.
var optionalSearches = [3]string{
	"SELECT k, w, b, n FROM %s WHERE OPTIONAL (k >= $p1 AND k < $p2) AND OPTIONAL (b IS NOT DISTINCT FROM $p3) AND OPTIONAL (has($p4, n)) AND OPTIONAL (n >= $p5 AND n <= $p5 + 15)",
	"SELECT k, w, b, n FROM %s WHERE k >= $p1 AND k < $p2 AND OPTIONAL (b IS NOT DISTINCT FROM $p3 AND k >= $p1) AND OPTIONAL (n >= $p4 AND n < $p4 + 20)",
	"SELECT k, w, b, n FROM %s WHERE OPTIONAL (NOT has($p1, n)) AND OPTIONAL (b IS NOT DISTINCT FROM $p2)",
}

// optionalUpdate is the partial UPDATE of the dynamic SQL, with %s for the
// name of the table. Each item of SET is OPTIONAL, so that a request that
// leaves out each of their parameters writes nothing, and returns the row
// that its WHERE matches.
const optionalUpdate = "UPDATE %s SET OPTIONAL n = n + $p1, OPTIONAL b = $p2, OPTIONAL w = $p3 WHERE k = $p4 AND OPTIONAL (b IS NOT DISTINCT FROM $p5) RETURNING k, w, b, n"

// omitOr returns the parameter that the request leaves out, in about one
// call in optionalOmitted, and v otherwise.
func omitOr(rng *rand.Rand, v Value) Value {
	if rng.IntN(optionalOmitted) == 0 {
		return OmittedValue()
	}
	return v
}

// flagParam returns a value of b in each of the three states of a parameter:
// left out, NULL, or a BOOL.
func flagParam(rng *rand.Rand) Value {
	switch rng.IntN(4) {
	case 0, 1:
		return OmittedValue()
	case 2:
		return NullValue()
	}
	return BoolValue(rng.IntN(2) == 0)
}

// amountsParam returns an Array(INT64) of amounts for has(), which is NULL,
// empty, or holds amounts near startAmount.
func amountsParam(rng *rand.Rand) Value {
	switch rng.IntN(6) {
	case 0:
		return NullValue()
	case 1:
		return ArrayValue([]Value{}...)
	}
	var vs []Value
	for range 1 + rng.IntN(3) {
		vs = append(vs, Int64Value(int64(startAmount-10+rng.IntN(21))))
	}
	return ArrayValue(vs...)
}

// keyRange returns the bounds of a range of keys, as read does.
func (p *planner) keyRange(rng *rand.Rand) (Value, Value) {
	lo := int64(rng.IntN(p.hot))
	hi := lo + 1 + int64(rng.IntN(p.hot))
	if rng.IntN(3) == 0 {
		lo = uniqueKeys + int64(rng.IntN(int(p.markers+1)*rowsPerBatch))
		hi = lo + 4*rowsPerBatch
	}
	return Int64Value(lo), Int64Value(hi)
}

// optionalSearch returns a read of the table name of the dynamic SQL. A
// part of OPTIONAL has all of its control parameters or none of them,
// unless partial, which leaves out one of the two parameters of the first
// range, so that the server refuses the request with INVALID_REQUEST.
func (p *planner) optionalSearch(rng *rand.Rand, name string, partial bool) Step {
	form := rng.IntN(len(optionalSearches))
	if partial {
		form = 0
	}
	sql := fmt.Sprintf(optionalSearches[form], name)
	lo, hi := p.keyRange(rng)
	n := Int64Value(int64(startAmount - 15 + rng.IntN(31)))
	switch form {
	case 0:
		params := []Value{lo, hi, flagParam(rng), omitOr(rng, amountsParam(rng)), omitOr(rng, n)}
		if rng.IntN(optionalOmitted) == 0 {
			params[0], params[1] = OmittedValue(), OmittedValue()
		}
		if partial {
			params[0], params[1] = lo, OmittedValue()
		}
		return Step{SQL: sql, Params: params}
	case 1:
		return Step{SQL: sql, Params: []Value{lo, hi, flagParam(rng), omitOr(rng, n)}}
	}
	return Step{SQL: sql, Params: []Value{omitOr(rng, amountsParam(rng)), flagParam(rng)}}
}

// optionalUpdateStep returns the partial UPDATE of a hot row of the table
// name. In about one call in three, it leaves out every item of SET. About
// half of them have an assert on the count of the rows that they match,
// which fails the batch with ASSERTION_FAILED when the count does not pass.
func (p *planner) optionalUpdateStep(rng *rand.Rand, name string) Step {
	params := []Value{
		omitOr(rng, Int64Value(int64(rng.IntN(11)-5))),
		flagParam(rng),
		omitOr(rng, p.writer()),
		p.hotKey(rng),
		flagParam(rng),
	}
	if rng.IntN(3) == 0 {
		params[0], params[1], params[2] = OmittedValue(), OmittedValue(), OmittedValue()
	}
	st := Step{SQL: fmt.Sprintf(optionalUpdate, name), Params: params}
	switch rng.IntN(6) {
	case 0, 1:
		st.Assert = &Assert{Kind: AssertEq, N: 1}
	case 2:
		st.Assert = &Assert{Kind: AssertMax, N: 0}
	case 3:
		st.Assert = &Assert{Kind: AssertMin, N: 1}
	}
	return st
}

// dynamicOp returns a request of the dynamic SQL: a read of OPTIONAL terms
// in a batch, with or without a marker, or in a Query; a batch of partial
// UPDATEs, which also goes as a Transaction (sendMode); or a request whose
// OPTIONAL term has only one of its two control parameters, which the
// server refuses with INVALID_REQUEST.
func (p *planner) dynamicOp(rng *rand.Rand) txOp {
	tn := ""
	if rng.IntN(2) == 0 {
		tn = p.tenants[rng.IntN(len(p.tenants))]
	}
	scope := p.tablesFor(tn)
	pick := func() string { return scope[rng.IntN(len(scope))] }
	switch k := rng.IntN(100); {
	case k < 20:
		return txOp{method: MethodQuery, tenant: tn, steps: []Step{p.optionalSearch(rng, pick(), false)}}
	case k < 35:
		steps := []Step{p.optionalSearch(rng, pick(), false)}
		if rng.IntN(2) == 0 {
			return txOp{method: MethodExecuteTx, tenant: tn, steps: steps}
		}
		return p.sendMode(rng, txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)})
	case k < 93:
		name := p.tableFor(rng, tn)
		var steps []Step
		if rng.IntN(3) == 0 {
			steps = append(steps, p.optionalSearch(rng, name, false))
		}
		for range 1 + rng.IntN(2) {
			steps = append(steps, p.optionalUpdateStep(rng, name))
		}
		return p.sendMode(rng, txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)})
	case k < 97:
		return txOp{method: MethodQuery, tenant: tn, steps: []Step{p.optionalSearch(rng, pick(), true)}, probe: true}
	}
	return txOp{method: MethodExecuteTx, tenant: tn, steps: []Step{p.optionalSearch(rng, pick(), true)}, probe: true}
}

// The kinds of the Transactions whose client sends a batch of the same
// worker after their first statement, on optTable. The rows of each such
// Transaction are its own: no other request writes them.
//
//   - ForcedOptionalOmitted reads a range of its keys with an OPTIONAL term
//     on the indexed column n that the request leaves out. The batch then
//     changes n and b of another of its rows, outside the range. The
//     Transaction commits: the term that the request left out reads no
//     index, and records no read.
//   - ForcedOptionalActive reads the rows whose n has a value, with an
//     OPTIONAL term that the request gives. The batch then gives that value
//     to n of another of its rows. The Transaction fails with TX_CONFLICT:
//     the row would be in its read, in the commit order.
//
// Both then update the row that they read, and insert their marker.
const (
	ForcedOptionalOmitted = "optional_omitted"
	ForcedOptionalActive  = "optional_active"
)

// optTable is the table of the Transactions of ForcedOptionalOmitted and
// ForcedOptionalActive, with bitmap indexes on b and n.
const (
	optTable       = "opt"
	createOptTable = "CREATE TABLE " + optTable + " (k INT64, w STRING, b Nullable(BOOL), n INT64, PRIMARY KEY (k), INDEX (b), INDEX (n))"
)

// About one step of a worker in forcedOptionalOneIn sends the requests of a
// Transaction of ForcedOptionalOmitted or ForcedOptionalActive. Each has
// optRows rows, and the values of n of its rows begin at optAmounts plus
// optRows times its marker.
const (
	forcedOptionalOneIn = 12
	optRows             = 6
	optAmounts          = 1 << 30
)

// forcedOptional returns the requests of a Transaction of a kind of
// Request.Forced: the batch that inserts its rows, and the Transaction with
// its batch.
func (p *planner) forcedOptional(rng *rand.Rand) []txOp {
	base := int64(p.markers+1) * optRows
	amount := func(i int64) Value { return Int64Value(optAmounts + base + i) }
	var tuples []string
	var params []Value
	for i := range int64(optRows) {
		tuples = append(tuples, "("+paramMarks(len(params), 4)+")")
		params = append(params, Int64Value(base+i), p.writer(), bmFlag(rng), amount(i))
	}
	insert := txOp{method: MethodExecuteTx, steps: p.marked([]Step{{
		SQL: "INSERT INTO " + optTable + " " + insertColumns + " VALUES " + strings.Join(tuples, ", "), Params: params,
	}})}
	other := Int64Value(base + optRows - 1)
	tx := txOp{method: MethodTransaction}
	var change Value
	if rng.IntN(2) == 0 {
		tx.forced = ForcedOptionalOmitted
		tx.steps = []Step{{
			SQL:    "SELECT k, w, b, n FROM " + optTable + " WHERE k >= $p1 AND k < $p2 AND OPTIONAL (n = $p3 AND b IS NOT DISTINCT FROM $p4)",
			Params: []Value{Int64Value(base), Int64Value(base + 2), OmittedValue(), OmittedValue()},
		}}
		change = Int64Value(optAmounts + base + optRows + int64(rng.IntN(optRows)))
	} else {
		tx.forced = ForcedOptionalActive
		tx.steps = []Step{{
			SQL:    "SELECT k, w, b, n FROM " + optTable + " WHERE OPTIONAL (n = $p1)",
			Params: []Value{amount(0)},
		}}
		change = amount(0)
	}
	between := txOp{method: MethodExecuteTx, steps: p.marked([]Step{{
		SQL:    "UPDATE " + optTable + " SET n = $p1, b = $p2, w = $p3 WHERE k = $p4",
		Params: []Value{change, bmFlag(rng), p.writer(), other},
	}})}
	tx.between = &between
	rest := p.marked([]Step{{
		SQL:    "UPDATE " + optTable + " SET w = $p1 WHERE k = $p2",
		Params: []Value{p.writer(), Int64Value(base)},
	}})
	tx.decide = func([]StepResult) ([]Step, bool) { return rest, false }
	return []txOp{insert, tx}
}

// skipMixOps is the number of the combined requests of ON ROW ERROR SKIP
// (skipMixOp) that each load has.
const skipMixOps = 6

// The ways in which the load sends a combined request of ON ROW ERROR SKIP.
const (
	// skipMixKeyed is a batch with an idempotency key, which its worker
	// sends twice, so that the second send gets the answer of the first.
	skipMixKeyed = iota
	// skipMixCommitSteps is a Transaction whose last statements go in
	// CommitTx.steps.
	skipMixCommitSteps
	// skipMixDryRun is a batch with dry_run and without a marker.
	skipMixDryRun
	// skipMixAborted is a batch whose assert on the INSERT into apTable
	// fails it with ASSERTION_FAILED, or a Transaction that ends with
	// RollbackTx.
	skipMixAborted
	skipMixModes
)

// addSkipMixOps adds skipMixOps combined requests of ON ROW ERROR SKIP to
// the workers of l, with the random numbers of rng: in the ways of
// skipMixModes in turn, at a random place among the requests of a worker.
func (p *planner) addSkipMixOps(rng *rand.Rand, l *txLoad) {
	for k := range skipMixOps {
		w := k % len(l.workers)
		ops := l.workers[w].ops
		l.workers[w].ops = slices.Insert(ops, rng.IntN(len(ops)+1), p.skipMixOp(rng, k%skipMixModes)...)
	}
}

// skipMixOp returns the requests of one combined transaction of ON ROW ERROR
// SKIP with a tenant of the load, sent in the way mode, with the random
// numbers of rng. The transaction inserts rows into apTable, emits events
// to a Stream of loadStreams or to the Queue ev_q, and puts events in the
// DLQ of c_fan or of ev_q, each with ON ROW ERROR SKIP and RETURNING, and
// each with an input row that it writes and one that it skips. Then, at
// times, it inserts into acTable a child of the last row that the INSERT
// into apTable wrote, through last_insert_value(). At times, it ends with
// an EMIT with ON ROW ERROR SKIP to altEvTenant, whose definition the worker
// of the changes changes, of an event and of one whose k is a CAST of the
// marker of the names of the events, which fails with INVALID_VALUE.
func (p *planner) skipMixOp(rng *rand.Rand, mode int) []txOp {
	tn := p.tenants[rng.IntN(len(p.tenants))]
	m := p.markers + 1
	w := p.writer()
	steps := []Step{p.skipMixTable(rng, w, mode)}
	if rng.IntN(2) == 0 {
		steps = append(steps, Step{SQL: "INSERT INTO " + acTable + " (p, k, w) VALUES (last_insert_value(" + apTable + ".id), $p1, $p2)", Params: []Value{p.newKey(0), w}})
	}
	steps = append(steps, skipMixEmit(rng, m, mode == skipMixKeyed || mode == skipMixCommitSteps), skipMixDLQ(rng, m))
	if rng.IntN(2) == 0 {
		steps = append(steps, Step{
			SQL:    "EMIT INTO " + altEvTenant + " (k, w) VALUES ($p1, $p2), (CAST(lower($p3) AS INT64), $p4) ON ROW ERROR SKIP",
			Params: []Value{Int64Value(int64(rng.IntN(1000))), w, StringValue(markerEventName + "-k"), w},
		})
	}
	switch mode {
	case skipMixDryRun:
		return []txOp{{method: MethodExecuteTx, tenant: tn, steps: steps, dryRun: true}}
	case skipMixCommitSteps:
		steps = p.markedIn(tn, steps)
		return []txOp{{method: MethodTransaction, tenant: tn, steps: steps, commitSteps: len(steps) - rng.IntN(2)}}
	case skipMixAborted:
		if rng.IntN(2) == 0 {
			steps[0].Assert = nil
			return []txOp{{method: MethodTransaction, tenant: tn, steps: p.markedIn(tn, steps), rollback: true}}
		}
		return []txOp{{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)}}
	}
	steps = p.markedIn(tn, steps)
	op := txOp{method: MethodExecuteTx, tenant: tn, steps: steps, key: fmt.Sprintf("key-skip-%d", p.markers), ttlSeconds: longTTLSeconds}
	return []txOp{op, op}
}

// skipMixTable returns an INSERT into apTable with ON ROW ERROR SKIP and
// RETURNING of two or three rows with the writer w, for a request sent in
// the way mode: the first with the amount startAmount, the second with an
// amount that breaks a CHECK constraint after the row took its number, and
// the third with either. For skipMixAborted, it has an assert that its count
// is the number of its rows, which the skipped row fails. For skipMixDryRun,
// it does not return the key, whose number the checks read from the
// committed entries.
func (p *planner) skipMixTable(rng *rand.Rand, w Value, mode int) Step {
	amounts := []int64{startAmount, -1}
	if rng.IntN(2) == 0 {
		amounts[1] = apMaxAmount + 1
	}
	if rng.IntN(2) == 0 {
		amounts = append(amounts, []int64{startAmount, -1}[rng.IntN(2)])
	}
	var ts tuples
	for _, a := range amounts {
		ts.add(Int64Value(a), w)
	}
	st := ts.step("INSERT INTO " + apTable + " (n, w)")
	switch mode {
	case skipMixDryRun:
		st.SQL += " ON ROW ERROR SKIP RETURNING n, d"
	case skipMixAborted:
		st.SQL += " ON ROW ERROR SKIP RETURNING id, n, d"
		st.Assert = &Assert{Kind: AssertEq, N: uint64(len(amounts))}
	default:
		st.SQL += " ON ROW ERROR SKIP RETURNING id, n, d"
	}
	return st
}

// skipMixEmit returns an EMIT with ON ROW ERROR SKIP and RETURNING of two
// or three events with the tags of the marker m, to a Stream of loadStreams
// or to the Queue ev_q, with the random numbers of rng. With room, the
// Stream is one that makes room for its events, so that the EMIT does not
// fail for want of room, and the load does not drop it. The first event has
// a value of n that the CHECK constraint of the Stream allows, the second
// one that it does not allow, or a CAST of the marker of the names of the
// events, which fails with INVALID_VALUE, and the third either.
func skipMixEmit(rng *rand.Rand, m int64, room bool) Step {
	target, typ := queueName, queueTypes[rng.IntN(len(queueTypes))]
	if rng.IntN(2) == 0 {
		streams := loadStreams
		if room {
			streams = slices.DeleteFunc(slices.Clone(loadStreams), func(s streamSpec) bool { return !s.dropOldest })
		}
		target, typ = streams[rng.IntN(len(streams))].name, eventTypes[rng.IntN(len(eventTypes))]
	}
	amounts := []string{fmt.Sprint(rng.IntN(10)), "-1"}
	if rng.IntN(2) == 0 {
		amounts[1] = markerEventName + "-n"
	}
	if rng.IntN(2) == 0 {
		amounts = append(amounts, []string{"1", "-1"}[rng.IntN(2)])
	}
	var params []Value
	add := func(v Value) string {
		params = append(params, v)
		return mark(len(params) - 1)
	}
	tuples := make([]string, len(amounts))
	for k, a := range amounts {
		tuples[k] = "(" + add(StringValue(typ)) + ", " + add(BytesValue([]byte(eventTag(m, k)+"mix"))) + ", CAST(lower(" + add(StringValue(a)) + ") AS INT64))"
	}
	return Step{SQL: "EMIT INTO " + target + " (type, payload, n) VALUES " + strings.Join(tuples, ", ") + " ON ROW ERROR SKIP RETURNING _receipt", Params: params}
}

// skipMixDLQ returns an INSERT INTO dead_letters() with ON ROW ERROR SKIP
// and RETURNING of two or three events of the type cw.job with the tags of
// the marker m, into the DLQ of c_fan or of ev_q, with the random numbers of
// rng: from VALUES, or from unnest of a parameter. The first event has a
// _deliver_count of 1 or more, the second one of 0, which fails its row with
// INVALID_VALUE, and the third either.
func skipMixDLQ(rng *rand.Rand, m int64) Step {
	target := cwFanName
	if rng.IntN(2) == 0 {
		target = queueName
	}
	counts := []uint64{uint64(1 + rng.IntN(2)), 0}
	if rng.IntN(2) == 0 {
		counts = append(counts, uint64(rng.IntN(2)))
	}
	head := "INSERT INTO dead_letters(" + target + ") (type, payload, _deliver_count)"
	var st Step
	if rng.IntN(2) == 0 {
		elems := make([]Value, len(counts))
		for k, c := range counts {
			elems[k] = StructValue(StringValue(cwJobType), BytesValue([]byte(eventTag(m, len(counts)+k)+"dlq")), Uint64Value(c))
		}
		st = Step{SQL: head + " SELECT u.t, u.p, u.c FROM unnest($p1) AS u(t STRING, p BYTES, c UINT64)", Params: []Value{ArrayValue(elems...)}}
	} else {
		var ts tuples
		for k, c := range counts {
			ts.add(StringValue(cwJobType), BytesValue([]byte(eventTag(m, len(counts)+k)+"dlq")), Uint64Value(c))
		}
		st = ts.step(head)
	}
	st.SQL += " ON ROW ERROR SKIP RETURNING type"
	return st
}
