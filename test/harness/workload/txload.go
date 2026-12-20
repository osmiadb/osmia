package workload

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
)

// The load of a server sends batches and queries from a seed through the
// public entries. Each batch that writes also inserts one row into the table
// markerTable, whose key is the marker of the batch. No two batches have the
// same marker, so the marker in a committed entry names the batch of the
// entry. A batch that only reads, and a Query, write nothing and have no
// entry.
//
// The data of the load is in the tables of txLoad.tables and txLoad.dropped,
// which all have the columns of DataColumns, and in the tables of
// txLoad.tenantTables, which have the tenant column g and the columns of
// DataColumns. The names of the tables with a tenant column, and only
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
	CreateMarkerTable       = "CREATE TABLE " + MarkerTable + " (id INT64, PRIMARY KEY (id))"
	CreateTenantMarkerTable = "CREATE TABLE " + TenantMarkerTable + " (g h_tenant, id INT64, PRIMARY KEY (id)) TENANT KEY (g)"
)

// createTenantType creates h_tenant, the tenant type of the tenant column g
// of each table of the loads with TENANT KEY.
const CreateTenantType = "CREATE TENANT TYPE IF NOT EXISTS h_tenant AS STRING"

// DataColumns are the columns of each unindexed table of the data of the load:
// the key, the marker of the batch that wrote the row last, a value that can
// be NULL, and an amount that the batches move between the rows.
// indexedDataColumns adds single-column bitmap indexes on b and n.
const (
	indexedDataColumns       = "(k INT64, w STRING, b Nullable(BOOL), n INT64, PRIMARY KEY (k), INDEX (b), INDEX (n))"
	tenantIndexedDataColumns = "(g h_tenant, k INT64, w STRING, b Nullable(BOOL), n INT64, PRIMARY KEY (k), INDEX (b), INDEX (n)) TENANT KEY (g)"
)

// insertColumns are the columns that an insert of the load writes, and
// tenantInsertColumns those of an insert into a table with a tenant column
// in a batch without a tenant ID.
const (
	InsertColumns       = "(k, w, b, n)"
	TenantInsertColumns = "(g, k, w, b, n)"
)

// setupTenantTables is the number of the tables with a tenant column that the
// setup creates. Batches of the load create the others.
const SetupTenantTables = 2

// startAmount is the amount n of a new row.
const StartAmount = 100

// uniqueKeys is the first key of the rows that only one batch writes. The
// keys below it are the hot keys.
const UniqueKeys = 1 << 20

// rowsPerBatch is the most rows that one batch inserts.
const RowsPerBatch = 4

// In about one load in contendedOneIn, which the seed chooses, the load has
// contendedWorkers workers, and its batches write the one hot key of the
// first table.
const (
	contendedOneIn   = 4
	contendedWorkers = 16
)

// txLoad is the load of a run on a server. The seed decides it.
type TxLoad struct {
	// types is the load of the tables of the types.
	Types *TypeLoad
	// tables are the names of the tables of the data that no batch drops.
	// The setup creates the first of them, and batches of the load create
	// the others. dropped are the names of the tables that batches of the
	// load drop and create again. The setup creates them. tenantTables are
	// the names of the tables of the data with a tenant column, which no
	// batch drops. tenants are the tenant IDs of the load.
	Tables, Dropped, TenantTables, Tenants []string
	// setup are the batches that create the tables and populate initial rows
	// before the workers start.
	Setup []TxOp
	// workers holds the entry point and the requests of each worker.
	Workers []TxWorker
	// aged are the requests that wait for the max_age of a Stream, which a
	// run without a fault sends (withAged), or none.
	Aged []TxOp
}

// txWorker is one worker of the load. It sends its requests one after the
// other, through one entry point.
type TxWorker struct {
	Entry string
	Ops   []TxOp
}

// txOp is one request of the load.
type TxOp struct {
	Method string
	// tenant is the tenant of the request as a tenant ref (sqlmodel.TenantRef), or ""
	// for none.
	Tenant string
	// fenceToken is the fence_token of the request, or "" for none, and
	// fenceRace the kind of a Transaction whose between request changes
	// the fence of its tenant (history.Request.FenceRace).
	FenceToken string
	FenceRace  string
	// steps are the statements of a batch, the one statement of a Query, or
	// the first statements of a Transaction.
	Steps []history.Step
	// decide, when it is not nil, gives the statements of a Transaction
	// after its first statements, from their results, and says whether the
	// client then ends the transaction with RollbackTx. A Transaction whose
	// statement fails does not decide.
	Decide func(results []history.StepResult) (steps []history.Step, rollback bool)
	// rollback says that a Transaction ends with RollbackTx after its
	// statements, and not with CommitTx.
	Rollback bool
	// limit, when it is not 0, is the time after which the client gives up
	// on a batch or a Query, so that its outcome is unknown.
	Limit time.Duration
	// cut, when it is not nil, is where the client cuts its connection.
	Cut *TxCut
	// key, when it is not "", is the idempotency key of a batch or a
	// Transaction, and ttlSeconds its TTL in seconds, or 0 to leave the TTL
	// out. The client sends a request with a key again, with the same key,
	// while its outcome is unknown (keys.go).
	Key        string
	TTLSeconds int64
	// fingerprint is the idempotency_fingerprint of the BeginTx of a
	// Transaction with a key, or "" for none.
	Fingerprint string
	// wait is the time for which the client waits before it sends the
	// request.
	Wait time.Duration
	// probe says that the request is an intentional boundary test that
	// expects INVALID_REQUEST. refusal says that the request breaks a rule
	// that refuses it with INVALID_REQUEST before it runs, whose answer
	// the checks judge (staticRefusal), so that its client records a
	// success as it records any other. stepRefusal says that the request
	// exercises intentional step_params or dynamic CountBound refusal
	// semantics (INVALID_STATE, INVALID_REQUEST, TYPE_MISMATCH,
	// INVALID_VALUE, or ASSERTION_FAILED).
	Probe       bool
	Refusal     bool
	StepRefusal bool
	// pageProbe says that the request is an intentional invalid/mismatched
	// page_token test that expects INVALID_VALUE.
	PageProbe bool
	// bitmapMemProbe says that the request intentionally exercises bitmap
	// combination over the 64 MiB statement_memory limit.
	BitmapMemProbe bool
	// awaitParts, when it is not 0, is the number of the live .cpart files
	// of the server that the client waits for before it sends the request
	// (awaitColumnarParts).
	AwaitParts int
	// limitProbe, when it is not "", is the limit of the error
	// SIZE_LIMIT_EXCEEDED with which a Query of the load of the projection
	// fails by its plan (columnar_load.go).
	LimitProbe string
	// pageChain identifies a multi-request Query pagination walk, or 0.
	PageChain int
	// pageWalk, when non-nil, executes a multi-page forward/backward walk.
	PageWalk *PageWalk
	// readOnly says that a batch or a Transaction is read_only: it reads
	// one snapshot, and records no read. dryRun says that a batch has
	// dry_run: it commits nothing.
	ReadOnly bool
	DryRun   bool
	// commitSteps is the number of the last statements of a Transaction
	// that go in CommitTx.steps, or 0 for none. commitOnly says that they
	// go nowhere else: a cut of the connection in a statement comes before
	// them.
	CommitSteps int
	CommitOnly  bool
	// forced is the kind of a Transaction whose between batch commits while
	// it runs (Request.Forced), or "".
	Forced string
	// redriveProbe says that a batch REDRIVEs the events of a DLQ after
	// writes just under the limit of the writes of a transaction, which the
	// REDRIVE passes (consumerworker.go).
	RedriveProbe bool
	// emits are the structured EmitMutations of a batch, and settlements
	// its structured Settlements.
	Emits       []history.Emit
	Settlements []history.Settlement
	// sched, when it is not nil, is what the client sets in the request at
	// its send, and keeps of its answer (schedload.go).
	Sched *SchedFill
	// minLatestCatalog asks the worker to attach the latest catalog version
	// seen from a prior DDL response via x-osmia-min-catalog-version.
	MinLatestCatalog  bool
	MinCatalogVersion string
	// planned says that the request is one of the worker of the changes of
	// the definitions (alterload.go), whose client neither cuts it nor gives
	// it an idempotency key. straddle is the kind of a Transaction across a
	// change of a definition, and between is the request that its client
	// sends after the first statements of the Transaction and before the
	// statements that it decides: the change, or another such Transaction.
	Planned     bool
	Straddle    string
	Between     *TxOp
	BetweenMore []TxOp
	// failsWith is the reason of the error with which a planned request
	// fails by its plan, as the batch whose second ALTER TABLE names a
	// column that the table does not have, or "".
	FailsWith string
}

// pageWalk describes a multi-page forward and optional backward paginated read
// executed across Query, ExecuteTx, or interactive Transaction.
type PageWalk struct {
	ChainID         int
	Backward        bool
	MaxPages        int
	Yield           bool
	Trailing        []history.Step
	InvalidProbeSQL string
	UseMarkerToken  bool
	// labelProbe, when it is not nil, holds the parameters of the first
	// statement with a label of ORDER BY SWITCH that no branch has, which a
	// Query sends after the walk, and which the server refuses with
	// INVALID_VALUE.
	LabelProbe []history.Value
	// between, when non-nil, is executed once after page 0 succeeds and before
	// page 1 resumes with NextPageToken (or right after the forward loop if
	// page 0 returned no NextPageToken).
	Between *TxOp
}

// planner makes the requests of the load. It gives each batch that writes
// the next marker.
type Planner struct {
	Tables, Dropped []string
	// tenantTables are the names of the tables of the data with a tenant
	// column, and tenants the tenant IDs of the load.
	TenantTables, Tenants []string
	// created is the number of the tables of tables that the setup
	// creates.
	Created int
	// hot is the number of the hot keys.
	Hot int
	// contended says that the batches write the hot keys of one table.
	Contended bool
	Markers   int64
	// types is the load of the tables of the types, and typeKeyMarker and
	// typeKeyRow the marker and the number of the rows that the next batch
	// inserts into tyTable at the keys of the batch alone.
	Types         *TypeLoad
	TypeKeyMarker int64
	TypeKeyRow    int64
	// exKeyMarker and exKeyRow are the marker and the number of the rows
	// that the next batch inserts into exTable at the keys of the batch
	// alone.
	ExKeyMarker int64
	ExKeyRow    int64
	// rules is the shape of the load of the rules of the tables.
	Rules *ruleLoad
	// pageChains assigns unique IDs to multi-request Query pagination walks.
	PageChains int
}

// newTxLoad returns the load that seed decides.
func NewTxLoad(seed uint64) TxLoad {
	l, _ := NewTxLoadWithPlanner(seed)
	return l
}

// newTxLoadWithPlanner builds the load that seed decides and returns the
// planner so compact scenarios such as newCrashTxLoad can append unique
// markers and DDL keys without colliding with existing operations.
func NewTxLoadWithPlanner(seed uint64) (TxLoad, *Planner) {
	shape := seedRand(seed, StreamShape)
	tables := 2 + shape.IntN(4)
	created := 1 + shape.IntN(tables)
	workers := 2 + shape.IntN(5)
	opsPerWorker := 10 + shape.IntN(31)
	p := &Planner{Hot: 2 + shape.IntN(4), Created: created}
	if seedRand(seed, StreamContention).IntN(contendedOneIn) == 0 {
		// Many workers write one hot row, so that some batches conflict in
		// each of their runs at the same time as the others.
		p.Hot, p.Contended, workers = 1, true, contendedWorkers
	}
	for i := range tables {
		p.Tables = append(p.Tables, fmt.Sprintf("t%d", i))
	}
	for i := range 1 + shape.IntN(2) {
		p.Dropped = append(p.Dropped, fmt.Sprintf("d%d", i))
	}
	tr := seedRand(seed, StreamTenants)
	for i := range SetupTenantTables + tr.IntN(2) {
		p.TenantTables = append(p.TenantTables, fmt.Sprintf("%s%d", TenantTablePrefix, i))
	}
	wantTenants := 2 + tr.IntN(3)
	seenShards := map[ids.ShardID]bool{}
	for idx := 0; len(p.Tenants) < wantTenants; idx++ {
		cand := fmt.Sprintf("tenant-%d", idx)
		sid := shardmap.Default().ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), cand)
		if seenShards[sid] {
			continue
		}
		seenShards[sid] = true
		p.Tenants = append(p.Tenants, cand)
	}
	typeShape := seedRand(seed, StreamTypeShape)
	p.Types = newTypeLoad(typeShape, p.Hot)
	p.Rules = newRuleLoad(seedRand(seed, StreamRuleShape), p.Contended)
	l := TxLoad{Tables: p.Tables, Dropped: p.Dropped, TenantTables: p.TenantTables, Tenants: p.Tenants, Types: p.Types}
	ddlSteps := slices.Concat(TenantTypeCreateSteps(), []history.Step{{SQL: CreateMarkerTable}, {SQL: CreateTenantMarkerTable}, {SQL: CreateFlipTable}, {SQL: CreateOptTable}})
	for _, name := range slices.Concat(p.Tables[:created], p.TenantTables[:SetupTenantTables], p.Dropped) {
		ddlSteps = append(ddlSteps, history.Step{SQL: CreateDataForLoad(name, false)})
	}
	ddlSteps = append(ddlSteps, p.Types.CreateSteps()...)
	ddlSteps = append(ddlSteps, ExprCreateSteps()...)
	ddlSteps = append(ddlSteps, RuleCreateSteps()...)
	ddlSteps = append(ddlSteps, createStreamSteps()...)
	ddlSteps = append(ddlSteps, consumerCreateSteps()...)
	ddlSteps = append(ddlSteps, alterCreateSteps()...)
	ddlSteps = append(ddlSteps, KTCreateSteps()...)
	ddlSteps = append(ddlSteps, AnalyticsCreateSteps()...)
	ddlSteps = append(ddlSteps, ColumnarCreateSteps()...)
	ddlSteps = append(ddlSteps, UnsettledCreateSteps()...)

	var sharedSteps []history.Step
	for _, name := range p.Tables[:created] {
		sharedSteps = append(sharedSteps, p.HotRows(name, ""))
	}
	sharedSteps = append(sharedSteps, p.Types.InsertSteps(typeShape)...)
	sharedSteps = append(sharedSteps, FlipSetupStep())
	sharedSteps = append(sharedSteps, ExprInsertSteps(seedRand(seed, StreamExprShape))...)
	sharedSteps = append(sharedSteps, p.ruleSharedSetup()...)
	alterShape := seedRand(seed, StreamAlterShape)
	sharedSteps = append(sharedSteps, p.AlterSetupSteps(alterShape)...)
	sharedSteps = append(sharedSteps, p.ktSharedSetup()...)
	anShape := seedRand(seed, StreamAnalyticsShape)
	sharedSteps = append(sharedSteps, p.AnalyticsSharedSetup(anShape)...)

	l.Setup = []TxOp{
		p.DDLOp(ddlSteps),
		{Method: history.MethodExecuteTx, Steps: p.Marked(sharedSteps), MinLatestCatalog: true},
	}
	for _, tn := range p.Tenants {
		var tenantSteps []history.Step
		for _, name := range p.TenantTables[:SetupTenantTables] {
			tenantSteps = append(tenantSteps, p.HotRows(name, tn))
		}
		tenantSteps = append(tenantSteps, p.ruleTenantSetup(tn)...)
		tenantSteps = append(tenantSteps, p.AlterTenantSetupSteps(alterShape)...)
		tenantSteps, tenantEmits := p.setupEvents(tn, tenantSteps)
		l.Setup = append(l.Setup, TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: p.MarkedIn(tn, tenantSteps), Emits: tenantEmits, MinLatestCatalog: true})
	}
	l.Setup = append(l.Setup, p.ktTenantSetup()...)
	l.Setup = append(l.Setup, p.AnalyticsTenantSetup(anShape)...)
	for w := range workers {
		rng := seedRand(seed, StreamWorker+uint64(w))
		modes := seedRand(seed, StreamSendModes+uint64(w))
		typed := seedRand(seed, StreamTypes+uint64(w))
		exprs := seedRand(seed, StreamExprs+uint64(w))
		queries := seedRand(seed, StreamQueries+uint64(w))
		rules := seedRand(seed, StreamRules+uint64(w))
		pages := seedRand(seed, StreamPages+uint64(w))
		events := seedRand(seed, StreamEvents+uint64(w))
		sched := seedRand(seed, StreamScheduled+uint64(w))
		alters := seedRand(seed, StreamAlters+uint64(w))
		cons := seedRand(seed, StreamConsumers+uint64(w))
		dyn := seedRand(seed, StreamDynamic+uint64(w))
		kt := seedRand(seed, StreamTenantTypes+uint64(w))
		an := seedRand(seed, StreamAnalytics+uint64(w))
		tw := TxWorker{Entry: history.EntryGRPC}
		if rng.IntN(2) == 1 {
			tw.Entry = history.EntryHTTPJSON
		}
		for range opsPerWorker {
			if typed.IntN(typeOpOneIn) == 0 {
				op := p.TypeOp(typed)
				if typed.IntN(100) < 3 {
					op.Limit = time.Duration(1 + typed.Int64N(int64(2*time.Millisecond)))
				}
				tw.Ops = append(tw.Ops, op)
			}
			if exprs.IntN(exprOpOneIn) == 0 {
				op := p.ExprOp(exprs)
				if exprs.IntN(100) < 3 {
					op.Limit = time.Duration(1 + exprs.Int64N(int64(2*time.Millisecond)))
				}
				tw.Ops = append(tw.Ops, op)
			}
			if queries.IntN(queryOpOneIn) == 0 {
				op := p.QueryOp(queries)
				if queries.IntN(100) < 3 {
					op.Limit = time.Duration(1 + queries.Int64N(int64(2*time.Millisecond)))
				}
				tw.Ops = append(tw.Ops, op)
			}
			if rules.IntN(tableOpOneIn) == 0 {
				op := p.RuleOp(rules)
				if rules.IntN(100) < 3 {
					op.Limit = time.Duration(1 + rules.Int64N(int64(2*time.Millisecond)))
				}
				tw.Ops = append(tw.Ops, op)
			}
			if pages.IntN(pageOpOneIn) == 0 {
				tw.Ops = append(tw.Ops, p.PageOp(pages))
			}
			if events.IntN(streamOpOneIn) == 0 {
				tw.Ops = append(tw.Ops, p.StreamOp(events))
			}
			if sched.IntN(schedOpOneIn) == 0 {
				tw.Ops = append(tw.Ops, p.SchedOp(sched)...)
			}
			if alters.IntN(altOpOneIn) == 0 {
				tw.Ops = append(tw.Ops, p.altOp(alters))
			}
			if cons.IntN(consumerOpOneIn) == 0 {
				tw.Ops = append(tw.Ops, p.ConsumerOp(cons))
			}
			if dyn.IntN(dynamicOpOneIn) == 0 {
				tw.Ops = append(tw.Ops, p.DynamicOp(dyn))
			}
			if dyn.IntN(forcedOptionalOneIn) == 0 {
				tw.Ops = append(tw.Ops, p.ForcedOptional(dyn)...)
			}
			if kt.IntN(tenantTypeOpOneIn) == 0 {
				tw.Ops = append(tw.Ops, p.TenantTypeOp(kt)...)
			}
			if an.IntN(analyticsOpOneIn) == 0 {
				tw.Ops = append(tw.Ops, p.AnalyticsOp(an)...)
			}
			op := p.Next(rng, created)
			if rng.IntN(100) < 3 {
				op.Limit = time.Duration(1 + rng.Int64N(int64(2*time.Millisecond)))
			}
			tw.Ops = append(tw.Ops, p.SendMode(modes, op))
			if follow, ok := p.postDDLFollowUp(rng, op); ok {
				tw.Ops = append(tw.Ops, follow)
			}
		}
		l.Workers = append(l.Workers, tw)
	}
	p.AddSkipMixOps(seedRand(seed, StreamSkipMix), &l)
	if len(l.Workers) >= 2 && len(p.Tenants) > 0 {
		// Pair concurrent composite-LINK parent delete vs child insert and
		// cross-link ORDER BY pagination vs concurrent mutations across workers
		// 0 and 1 on the same tenant after connection warm-up so both races
		// overlap reliably across seeds.
		hotTn := p.Tenants[0]
		makeCCWalk := func() TxOp {
			p.PageChains++
			return TxOp{
				Method: history.MethodQuery,
				Tenant: hotTn,
				Steps: []history.Step{{
					SQL:      "SELECT s.id, s.l1.rank, s.w FROM " + CcTable + " AS s ORDER BY s.l1.rank ASC NULLS LAST",
					PageSize: 1,
					PageDir:  history.PageForward,
				}},
				PageWalk: &PageWalk{
					ChainID:  p.PageChains,
					Backward: true,
					MaxPages: 10,
					Yield:    true,
				},
			}
		}
		makeDelCP := func(b int64) TxOp {
			return TxOp{
				Method: history.MethodExecuteTx,
				Tenant: hotTn,
				Steps:  p.MarkedIn(hotTn, []history.Step{{SQL: "DELETE FROM " + CpTable + " WHERE a = $p1 AND b = $p2", Params: []history.Value{history.Int64Value(0), history.Int64Value(b)}}}),
			}
		}
		makeInsCC := func(b int64) TxOp {
			return TxOp{
				Method: history.MethodExecuteTx,
				Tenant: hotTn,
				Steps: p.MarkedIn(hotTn, []history.Step{{
					SQL:    "INSERT INTO " + CcTable + " (id, a, b, c, w) VALUES ($p1, $p2, $p3, $p4, $p5)",
					Params: []history.Value{p.NewKey(0), history.Int64Value(0), history.Int64Value(b), history.Int64Value(b), p.Writer()},
				}}),
			}
		}
		makeUpdCP := func(rank int64) TxOp {
			return TxOp{
				Method: history.MethodExecuteTx,
				Tenant: hotTn,
				Steps: p.MarkedIn(hotTn, []history.Step{
					{SQL: "UPDATE " + CpTable + " SET rank = $p1, w = $p2 WHERE a = $p3 AND b = $p4", Params: []history.Value{history.Int64Value(rank), p.Writer(), history.Int64Value(0), history.Int64Value(0)}},
					{SQL: "INSERT INTO " + CcPKTable + " (a, b, seq, w) VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(0), history.Int64Value(1), p.NewKey(0), p.Writer()}},
				}),
			}
		}
		at0 := min(2, len(l.Workers[0].Ops))
		at1 := min(2, len(l.Workers[1].Ops))
		l.Workers[0].Ops = slices.Insert(l.Workers[0].Ops, at0, makeDelCP(1), makeDelCP(0), makeCCWalk(), makeDelCP(1))
		l.Workers[1].Ops = slices.Insert(l.Workers[1].Ops, at1, makeInsCC(1), makeUpdCP(15), makeInsCC(0), makeUpdCP(25), makeInsCC(1))
	}
	l.Workers = append(l.Workers, TxWorker{Entry: history.EntryGRPC, Ops: p.AlterPlan(seedRand(seed, StreamAlterPlan))})
	l.Workers = append(l.Workers, TxWorker{Entry: history.EntryGRPC, Ops: p.ColumnarPlan(seedRand(seed, StreamColumnarPlan))})
	p.AddStreamOps(seedRand(seed, StreamStreamShape), &l)
	p.AddSchedOps(seedRand(seed, StreamScheduledShape), &l)
	p.AddConsumerOps(seedRand(seed, StreamConsumerShape), &l)
	if len(l.Workers) >= 2 && seedRand(seed, StreamBitmapMemProbe).IntN(bitmapMemProbeOneIn) == 0 {
		// Place the bitmap working-memory probe mid-stream on worker 0 so it
		// overlaps concurrent worker requests cleanly without stalling TestShortRun.
		mid := len(l.Workers[0].Ops) / 2
		l.Workers[0].Ops = slices.Insert(l.Workers[0].Ops, mid, BitmapMemProbeOp())
	}
	p.AddKeys(seed, &l)
	return l, p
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
func BitmapMemProbeOp() TxOp {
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
		"SELECT w AS x FROM " + BmTable + " WHERE (cat = 0 OR cat = 1) AND (flag = true OR has(tags, 'a'))" +
		") SELECT count(*) FROM u"
	seedStr := history.StringValue(strings.Repeat("a", 1023))
	padStr := history.StringValue(strings.Repeat("b", 32408))
	return TxOp{
		Method:         history.MethodQuery,
		Steps:          []history.Step{{SQL: sql, Params: []history.Value{seedStr, padStr, padStr}}},
		BitmapMemProbe: true,
	}
}

// isIndexedDataTable reports whether the load table name carries single-column
// bitmap indexes on b and n. t0 and tn0 remain unindexed so every run verifies
// the row IDs of tables without an index alongside multi-indexed data tables.
func IsIndexedDataTable(name string) bool {
	return name != "t0" && name != TenantTablePrefix+"0"
}

// createDataForLoad returns the CREATE TABLE statement for a data table in
// newTxLoad, declaring single-column bitmap indexes on b and n for all tables
// except t0 and tn0.
func CreateDataForLoad(name string, ifNotExists bool) string {
	if !IsIndexedDataTable(name) {
		return CreateData(name, ifNotExists)
	}
	columns := indexedDataColumns
	if IsTenantTable(name) {
		columns = tenantIndexedDataColumns
	}
	if ifNotExists {
		return "CREATE TABLE IF NOT EXISTS " + name + " " + columns
	}
	return "CREATE TABLE " + name + " " + columns
}

// dropData returns the statement that drops the table name of the data.
func DropData(name string, ifExists bool) history.Step {
	if ifExists {
		return history.Step{SQL: "DROP TABLE IF EXISTS " + name}
	}
	return history.Step{SQL: "DROP TABLE " + name}
}

// selectAll returns the statement that reads every row of the table name.
func SelectAll(name string) history.Step { return history.Step{SQL: "SELECT * FROM " + name} }

// next returns the next request of a worker, which reads its random numbers
// from rng. created is the number of the tables that the setup creates.
func (p *Planner) Next(rng *rand.Rand, created int) TxOp {
	k := rng.IntN(100)
	// A batch that runs DDL has no tenant ID.
	tn := ""
	if k < 91 && rng.IntN(2) == 0 {
		tn = p.Tenants[rng.IntN(len(p.Tenants))]
	}
	batch := func(steps []history.Step) TxOp {
		return TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: steps}
	}
	scope := p.TablesFor(tn)
	switch {
	case k < 50:
		return batch(p.MarkedIn(tn, p.Writes(rng, tn)))
	case k < 62:
		if rng.IntN(4) == 0 {
			return batch(p.Reads(rng, scope))
		}
		return batch(p.MarkedIn(tn, p.Reads(rng, scope)))
	case k < 72:
		return batch(p.MarkedIn(tn, append(p.Reads(rng, scope), p.Writes(rng, tn)...)))
	case k < 86:
		readScope := p.TenantTables
		if tn == "" && rng.IntN(2) == 0 {
			readScope = p.All()
		}
		name := readScope[rng.IntN(len(readScope))]
		step := p.readTable(rng, name)
		// A Query without a tenant reads a table with a tenant column
		// across the tenants.
		if tn == "" && slices.Contains(p.TenantTables, name) {
			step.SQL = "CROSS TENANT " + step.SQL
		}
		return TxOp{Method: history.MethodQuery, Tenant: tn, Steps: []history.Step{step}}
	case k < 91:
		return batch(p.MarkedIn(tn, p.Removal(rng, tn)))
	case k < 93:
		// Probe boundary rejections without a marker: alternating DDL+DML mix
		// and tenant access to a shared table.
		if rng.IntN(2) == 0 {
			s, _ := p.Insert(rng, p.Tables[0], 0, "")
			return TxOp{Method: history.MethodExecuteTx, Steps: []history.Step{{SQL: CreateDataForLoad(p.Dropped[0], true)}, s}, Probe: true}
		}
		return TxOp{Method: history.MethodExecuteTx, Tenant: p.Tenants[rng.IntN(len(p.Tenants))], Steps: []history.Step{SelectAll(p.Tables[0])}, Probe: true}
	case k < 96:
		// A table that the setup does not create, or the last table that it
		// creates, so that some of the creates find the name taken.
		name := p.Tables[created-1+rng.IntN(len(p.Tables)-created+1)]
		if rng.IntN(3) == 0 {
			name = p.TenantTables[SetupTenantTables-1+rng.IntN(len(p.TenantTables)-SetupTenantTables+1)]
		}
		return p.DDLOp([]history.Step{{SQL: CreateDataForLoad(name, rng.IntN(2) == 0)}})
	}
	return p.DDLOp(p.dropOrCreate(rng))
}

// postDDLFollowUp returns an immediate follow-up Query or ExecuteTx on a
// newly created permanent table so post-DDL reads and writes are exercised both
// with and without x-osmia-min-catalog-version.
func (p *Planner) postDDLFollowUp(rng *rand.Rand, op TxOp) (TxOp, bool) {
	if _, isDDL := ParseDDLMarker(op.Key); !isDDL || op.Method != history.MethodExecuteTx || len(op.Steps) != 1 {
		return TxOp{}, false
	}
	name := CreatedTable(op.Steps[0].SQL)
	if name == "" || slices.Contains(p.Dropped, name) {
		return TxOp{}, false
	}
	tn := ""
	if IsTenantTable(name) {
		tn = p.Tenants[rng.IntN(len(p.Tenants))]
	}
	minLatest := rng.IntN(2) == 0
	if rng.IntN(2) == 0 {
		return TxOp{
			Method:           history.MethodQuery,
			Tenant:           tn,
			Steps:            []history.Step{{SQL: "SELECT * FROM " + name + " WHERE k = $p1", Params: []history.Value{p.HotKey(rng)}}},
			MinLatestCatalog: minLatest,
		}, true
	}
	ins, _ := p.Insert(rng, name, 0, tn)
	return TxOp{
		Method:           history.MethodExecuteTx,
		Tenant:           tn,
		Steps:            p.MarkedIn(tn, []history.Step{ins}),
		MinLatestCatalog: minLatest,
	}, true
}

// removal returns statements that remove rows in a batch with the tenant ID
// tn, or with none when tn is "": a truncate of a table in scope, or a purge
// of tn when tn is non-empty. An insert into the same table sometimes follows.
func (p *Planner) Removal(rng *rand.Rand, tn string) []history.Step {
	if tn == "" {
		name := p.Tables[rng.IntN(len(p.Tables))]
		steps := []history.Step{{SQL: "TRUNCATE TABLE " + name}}
		if rng.IntN(2) == 0 {
			s, _ := p.Insert(rng, name, 0, "")
			steps = append(steps, s)
		}
		return steps
	}
	name := p.TenantTables[rng.IntN(len(p.TenantTables))]
	var steps []history.Step
	if rng.IntN(2) == 0 {
		steps = []history.Step{{SQL: "PURGE TENANT FORCE"}}
	} else {
		steps = []history.Step{{SQL: "TRUNCATE TABLE " + name}}
	}
	if rng.IntN(2) == 0 {
		s, _ := p.Insert(rng, name, 0, tn)
		steps = append(steps, s)
	}
	return steps
}

// dropOrCreate returns pure DDL statements that drop or create a table of
// p.dropped.
func (p *Planner) dropOrCreate(rng *rand.Rand) []history.Step {
	name := p.Dropped[rng.IntN(len(p.Dropped))]
	switch k := rng.IntN(100); {
	case k < 35:
		return []history.Step{DropData(name, rng.IntN(2) == 0)}
	case k < 75:
		return []history.Step{{SQL: CreateDataForLoad(name, rng.IntN(2) == 0)}}
	}
	return []history.Step{DropData(name, true), {SQL: CreateDataForLoad(name, false)}}
}

// tablesFor returns the data tables in the scope of tn: tenantTables when tn
// is non-empty, or shared tables when tn is "".
func (p *Planner) TablesFor(tn string) []string {
	if tn != "" {
		return p.TenantTables
	}
	return slices.Concat(p.Tables, p.Dropped)
}

// tableFor returns a permanent data table in the scope of tn. In a contended
// load, it returns the first table of that scope.
func (p *Planner) TableFor(rng *rand.Rand, tn string) string {
	names := p.Tables
	if tn != "" {
		names = p.TenantTables
	}
	if p.Contended {
		return names[0]
	}
	return names[rng.IntN(len(names))]
}

// all returns every table of the data.
func (p *Planner) All() []string { return slices.Concat(p.Tables, p.Dropped, p.TenantTables) }

// hotKey returns a hot key.
func (p *Planner) HotKey(rng *rand.Rand) history.Value {
	return history.Int64Value(int64(rng.IntN(p.Hot)))
}

// writer returns the value of the column w that the next batch writes.
func (p *Planner) Writer() history.Value { return WriterValue(p.Markers + 1) }

// writerValue returns the value of the column w that the transaction with
// the marker m writes: "m" and the marker, which writerMarker reads back.
func WriterValue(m int64) history.Value {
	if m%longWriterEvery != 0 {
		return history.StringValue(fmt.Sprintf("m%d", m))
	}
	return history.StringValue(fmt.Sprintf("m%d.%s", m, strings.Repeat("w", LongWriterBytes)))
}

// The batches of each longWriterEvery markers write a column w of
// longWriterBytes more bytes, so that the rows are large values of the
// storage engine with the small thresholds, and the engine moves them into
// value files.
const (
	longWriterEvery = 3
	LongWriterBytes = 300
)

// reads returns one or two statements that read tables of names.
func (p *Planner) Reads(rng *rand.Rand, names []string) []history.Step {
	steps := []history.Step{p.Read(rng, names)}
	if rng.IntN(3) == 0 {
		steps = append(steps, p.Read(rng, names))
	}
	return steps
}

// read returns a statement that reads a whole table of names, or a range of
// the keys of such a table: of the hot keys, or of the keys of the batches
// alone.
func (p *Planner) Read(rng *rand.Rand, names []string) history.Step {
	return p.readTable(rng, names[rng.IntN(len(names))])
}

func (p *Planner) readTable(rng *rand.Rand, name string) history.Step {
	if rng.IntN(2) == 0 {
		return SelectAll(name)
	}
	lo := int64(rng.IntN(p.Hot))
	hi := lo + 1 + int64(rng.IntN(p.Hot))
	if rng.IntN(3) == 0 {
		lo = UniqueKeys + int64(rng.IntN(int(p.Markers+1)*RowsPerBatch))
		hi = lo + 4*RowsPerBatch
	}
	return history.Step{SQL: "SELECT * FROM " + name + " WHERE k >= $p1 AND k < $p2", Params: []history.Value{history.Int64Value(lo), history.Int64Value(hi)}}
}

// writes returns statements that write rows in a batch with the tenant ID
// tn, or with none when tn is "": one or two inserts into any table, or, in
// a table that no batch drops, a move of an amount from one hot row to
// another, an addition to the amount of a hot row, a write of NULL to the
// amount of a hot row, or a delete of a hot row. Without a tenant ID, the
// statements on a hot key of a table with a tenant column write the row of
// each tenant at that key.
func (p *Planner) Writes(rng *rand.Rand, tn string) []history.Step {
	name := p.TableFor(rng, tn)
	switch k := rng.IntN(100); {
	case k < 50:
		var steps []history.Step
		row := 0
		all := p.TablesFor(tn)
		for range 1 + rng.IntN(2) {
			s, n := p.Insert(rng, all[rng.IntN(len(all))], row, tn)
			row += n
			steps = append(steps, s)
		}
		return steps
	case k < 75:
		amount := history.Int64Value(int64(1 + rng.IntN(10)))
		return []history.Step{
			{SQL: "UPDATE " + name + " SET n = n - $p1, w = $p2 WHERE k = $p3", Params: []history.Value{amount, p.Writer(), p.HotKey(rng)}},
			{SQL: "UPDATE " + name + " SET n = n + $p1, w = $p2 WHERE k = $p3", Params: []history.Value{amount, p.Writer(), p.HotKey(rng)}},
		}
	case k < 88:
		amount := history.Int64Value(int64(rng.IntN(11) - 5))
		if rng.IntN(3) == 0 {
			return []history.Step{{SQL: "UPDATE " + name + " SET b = $p1, n = n + $p2, w = $p3 WHERE k = $p4", Params: []history.Value{BmFlag(rng), amount, p.Writer(), p.HotKey(rng)}}}
		}
		return []history.Step{{SQL: "UPDATE " + name + " SET n = n + $p1, w = $p2 WHERE k = $p3", Params: []history.Value{amount, p.Writer(), p.HotKey(rng)}}}
	case k < 92:
		return []history.Step{{SQL: "UPDATE " + name + " SET n = $p1, w = $p2 WHERE k = $p3", Params: []history.Value{history.NullValue(), p.Writer(), p.HotKey(rng)}}}
	}
	return []history.Step{{SQL: "DELETE FROM " + name + " WHERE k = $p1", Params: []history.Value{p.HotKey(rng)}}}
}

// hotRows returns a statement that inserts a row at each hot key into name,
// scoped to tn when non-empty.
func (p *Planner) HotRows(name, _ string) history.Step {
	var tuples []string
	var params []history.Value
	for k := range p.Hot {
		tuples = append(tuples, "("+ParamMarks(len(params), 4)+")")
		params = append(params, history.Int64Value(int64(k)), p.Writer(), history.NullValue(), history.Int64Value(StartAmount))
	}
	return history.Step{SQL: "INSERT INTO " + name + " " + InsertColumns + " VALUES " + strings.Join(tuples, ", "), Params: params}
}

// insert returns a statement that inserts one or two rows into the table
// name, in a batch with the tenant ID tn, or with none when tn is "", and
// the number of its rows. The rows of the batch before it are row. The
// marker of the batch is the next marker, which marked gives to the batch.
// In a batch with a tenant ID, an insert into a table with a tenant column
// leaves out the tenant column, which the server fills. Without one, each
// row gets a tenant ID of the load.
func (p *Planner) Insert(rng *rand.Rand, name string, row int, tn string) (history.Step, int) {
	n := 1 + rng.IntN(2)
	marker := p.Markers + 1
	columns := InsertColumns
	withTenant := IsTenantTable(name) && tn == ""
	if withTenant {
		columns = TenantInsertColumns
	}
	var tuples []string
	var params []history.Value
	for j := range n {
		k := history.Int64Value(int64(UniqueKeys) + marker*RowsPerBatch + int64(row+j))
		if rng.IntN(4) == 0 {
			k = p.HotKey(rng)
		}
		b := history.NullValue()
		if v := rng.IntN(3); v > 0 {
			b = history.BoolValue(v == 1)
		}
		if withTenant {
			tuples = append(tuples, "("+ParamMarks(len(params), 5)+")")
			params = append(params, history.StringValue(p.Tenants[rng.IntN(len(p.Tenants))]))
		} else {
			tuples = append(tuples, "("+ParamMarks(len(params), 4)+")")
		}
		params = append(params, k, p.Writer(), b, history.Int64Value(StartAmount))
	}
	return history.Step{SQL: "INSERT INTO " + name + " " + columns + " VALUES " + strings.Join(tuples, ", "), Params: params}, n
}

// ddlMarkerKey returns the idempotency key that carries the marker m of a
// DDL batch.
func DDLMarkerKey(m int64) string {
	return fmt.Sprintf("%s%d", DdlMarkerPrefix, m)
}

// marked returns steps with the insert of the next marker at the end.
func (p *Planner) Marked(steps []history.Step) []history.Step {
	p.Markers++
	return append(steps, MarkerStep(p.Markers))
}

// markedIn returns steps with the insert of the next marker at the end in
// the scope of tn.
func (p *Planner) MarkedIn(tn string, steps []history.Step) []history.Step {
	p.Markers++
	return append(steps, MarkerStepIn(tn, p.Markers))
}

// ddlOp returns an ExecuteTx request for pure DDL steps, identified by a
// DDL marker idempotency key.
func (p *Planner) DDLOp(steps []history.Step) TxOp {
	p.Markers++
	return TxOp{Method: history.MethodExecuteTx, Steps: steps, Key: DDLMarkerKey(p.Markers)}
}

// finalReads returns the requests that read every table of the load after
// the load: a Query of each table of the data, of markerTable,
// tenantMarkerTable, and flipTable, of each table of the types, in the order of its key,
// and of the tables of the expressions, with the Query of uuidv7() and NOW().
// The Query of a table with a tenant column is a CROSS TENANT query.
func (l TxLoad) FinalReads() []TxOp {
	var ops []TxOp
	for _, name := range slices.Concat([]string{MarkerTable}, l.Tables, l.Dropped) {
		ops = append(ops, TxOp{Method: history.MethodQuery, Steps: []history.Step{SelectAll(name)}})
	}
	for _, name := range slices.Concat([]string{TenantMarkerTable}, l.TenantTables) {
		ops = append(ops, TxOp{Method: history.MethodQuery, Steps: []history.Step{{SQL: "CROSS TENANT " + SelectAll(name).SQL}}})
	}
	return slices.Concat(ops, []TxOp{FlipFinalRead()}, l.Types.FinalReads(), ExprFinalReads(), ruleFinalReads(), StreamFinalReads(l.Tenants), AltFinalReads(), ConsumerFinalReads(ConsumerTenants(l.Tenants)), KTFinalReads(), ColumnarFinalReads())
}

// tenantOnShardOf returns the first tenant ID prefix-0, prefix-1, and so on
// that the default shard map places on the Data Shard of the tenant tn.
func TenantOnShardOf(tn, prefix string) string {
	shard := shardmap.Default().ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn)
	for i := 0; ; i++ {
		if cand := fmt.Sprintf("%s-%d", prefix, i); shardmap.Default().ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), cand) == shard {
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
var OptionalSearches = [3]string{
	"SELECT k, w, b, n FROM %s WHERE OPTIONAL (k >= $p1 AND k < $p2) AND OPTIONAL (b IS NOT DISTINCT FROM $p3) AND OPTIONAL (has($p4, n)) AND OPTIONAL (n >= $p5 AND n <= $p5 + 15)",
	"SELECT k, w, b, n FROM %s WHERE k >= $p1 AND k < $p2 AND OPTIONAL (b IS NOT DISTINCT FROM $p3 AND k >= $p1) AND OPTIONAL (n >= $p4 AND n < $p4 + 20)",
	"SELECT k, w, b, n FROM %s WHERE OPTIONAL (NOT has($p1, n)) AND OPTIONAL (b IS NOT DISTINCT FROM $p2)",
}

// optionalUpdate is the partial UPDATE of the dynamic SQL, with %s for the
// name of the table. Each item of SET is OPTIONAL, so that a request that
// leaves out each of their parameters writes nothing, and returns the row
// that its WHERE matches.
const OptionalUpdate = "UPDATE %s SET OPTIONAL n = n + $p1, OPTIONAL b = $p2, OPTIONAL w = $p3 WHERE k = $p4 AND OPTIONAL (b IS NOT DISTINCT FROM $p5) RETURNING k, w, b, n"

// omitOr returns the parameter that the request leaves out, in about one
// call in optionalOmitted, and v otherwise.
func omitOr(rng *rand.Rand, v history.Value) history.Value {
	if rng.IntN(optionalOmitted) == 0 {
		return history.OmittedValue()
	}
	return v
}

// flagParam returns a value of b in each of the three states of a parameter:
// left out, NULL, or a BOOL.
func flagParam(rng *rand.Rand) history.Value {
	switch rng.IntN(4) {
	case 0, 1:
		return history.OmittedValue()
	case 2:
		return history.NullValue()
	}
	return history.BoolValue(rng.IntN(2) == 0)
}

// amountsParam returns an Array(INT64) of amounts for has(), which is NULL,
// empty, or holds amounts near startAmount.
func amountsParam(rng *rand.Rand) history.Value {
	switch rng.IntN(6) {
	case 0:
		return history.NullValue()
	case 1:
		return history.ArrayValue([]history.Value{}...)
	}
	var vs []history.Value
	for range 1 + rng.IntN(3) {
		vs = append(vs, history.Int64Value(int64(StartAmount-10+rng.IntN(21))))
	}
	return history.ArrayValue(vs...)
}

// keyRange returns the bounds of a range of keys, as read does.
func (p *Planner) keyRange(rng *rand.Rand) (history.Value, history.Value) {
	lo := int64(rng.IntN(p.Hot))
	hi := lo + 1 + int64(rng.IntN(p.Hot))
	if rng.IntN(3) == 0 {
		lo = UniqueKeys + int64(rng.IntN(int(p.Markers+1)*RowsPerBatch))
		hi = lo + 4*RowsPerBatch
	}
	return history.Int64Value(lo), history.Int64Value(hi)
}

// optionalSearch returns a read of the table name of the dynamic SQL. A
// part of OPTIONAL has all of its control parameters or none of them,
// unless partial, which leaves out one of the two parameters of the first
// range, so that the server refuses the request with INVALID_REQUEST.
func (p *Planner) optionalSearch(rng *rand.Rand, name string, partial bool) history.Step {
	form := rng.IntN(len(OptionalSearches))
	if partial {
		form = 0
	}
	sql := fmt.Sprintf(OptionalSearches[form], name)
	lo, hi := p.keyRange(rng)
	n := history.Int64Value(int64(StartAmount - 15 + rng.IntN(31)))
	switch form {
	case 0:
		params := []history.Value{lo, hi, flagParam(rng), omitOr(rng, amountsParam(rng)), omitOr(rng, n)}
		if rng.IntN(optionalOmitted) == 0 {
			params[0], params[1] = history.OmittedValue(), history.OmittedValue()
		}
		if partial {
			params[0], params[1] = lo, history.OmittedValue()
		}
		return history.Step{SQL: sql, Params: params}
	case 1:
		return history.Step{SQL: sql, Params: []history.Value{lo, hi, flagParam(rng), omitOr(rng, n)}}
	}
	return history.Step{SQL: sql, Params: []history.Value{omitOr(rng, amountsParam(rng)), flagParam(rng)}}
}

// optionalUpdateStep returns the partial UPDATE of a hot row of the table
// name. In about one call in three, it leaves out every item of SET. About
// half of them have an assert on the count of the rows that they match,
// which fails the batch with ASSERTION_FAILED when the count does not pass.
func (p *Planner) optionalUpdateStep(rng *rand.Rand, name string) history.Step {
	params := []history.Value{
		omitOr(rng, history.Int64Value(int64(rng.IntN(11)-5))),
		flagParam(rng),
		omitOr(rng, p.Writer()),
		p.HotKey(rng),
		flagParam(rng),
	}
	if rng.IntN(3) == 0 {
		params[0], params[1], params[2] = history.OmittedValue(), history.OmittedValue(), history.OmittedValue()
	}
	st := history.Step{SQL: fmt.Sprintf(OptionalUpdate, name), Params: params}
	switch rng.IntN(6) {
	case 0, 1:
		st.Assert = history.MatchedBound(history.AssertEq, 1)
	case 2:
		st.Assert = history.MatchedBound(history.AssertMax, 0)
	case 3:
		st.Assert = history.MatchedBound(history.AssertMin, 1)
	}
	return st
}

// dynamicOp returns a request of the dynamic SQL: a read of OPTIONAL terms
// in a batch, with or without a marker, or in a Query; a batch of partial
// UPDATEs, which also goes as a Transaction (sendMode); or a request whose
// OPTIONAL term has only one of its two control parameters, which the
// server refuses with INVALID_REQUEST.
func (p *Planner) DynamicOp(rng *rand.Rand) TxOp {
	tn := ""
	if rng.IntN(2) == 0 {
		tn = p.Tenants[rng.IntN(len(p.Tenants))]
	}
	scope := p.TablesFor(tn)
	pick := func() string { return scope[rng.IntN(len(scope))] }
	switch k := rng.IntN(100); {
	case k < 20:
		return TxOp{Method: history.MethodQuery, Tenant: tn, Steps: []history.Step{p.optionalSearch(rng, pick(), false)}}
	case k < 35:
		steps := []history.Step{p.optionalSearch(rng, pick(), false)}
		if rng.IntN(2) == 0 {
			return TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: steps}
		}
		return p.SendMode(rng, TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: p.MarkedIn(tn, steps)})
	case k < 50:
		// Same-value UPDATE witness exercising physical no-op elision and
		// 2-axis counts (matched_count > changed_count) across faults.
		name := p.TableFor(rng, tn)
		st := history.Step{
			SQL:    "UPDATE " + name + " SET n = n, w = w WHERE k = $p1 RETURNING k, w, b, n",
			Params: []history.Value{p.HotKey(rng)},
		}
		if rng.IntN(2) == 0 {
			st.Assert = history.ChangedBound(history.AssertEq, 0)
		}
		return p.SendMode(rng, TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: p.MarkedIn(tn, []history.Step{st})})
	case k < 62:
		// Lean step_params + dynamic CountBound witness reusing existing tables.
		name := p.TableFor(rng, tn)
		if rng.IntN(2) == 0 {
			steps := p.MarkedIn(tn, []history.Step{
				{SQL: "SELECT k, w, n FROM " + name + " WHERE k = $p1", Params: []history.Value{p.HotKey(rng)}},
				{
					SQL:        "UPDATE " + name + " SET w = $p1 WHERE k = $p2 RETURNING k, w, n",
					Params:     []history.Value{p.Writer(), history.OmittedValue()},
					StepParams: map[string]history.StepRef{"p2": history.SingleColumnRef(0, "k")},
					Assert:     history.MatchedBound(history.AssertEq, 1),
				},
			})
			return TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: steps, StepRefusal: true}
		}
		lo, hi := p.keyRange(rng)
		steps := p.MarkedIn(tn, []history.Step{
			{SQL: "SELECT k FROM " + name + " WHERE k >= $p1 AND k < $p2", Params: []history.Value{lo, hi}},
			{
				SQL:        "UPDATE " + name + " SET w = $p1 WHERE has($p2, k) RETURNING k, w, n",
				Params:     []history.Value{p.Writer(), history.OmittedValue()},
				StepParams: map[string]history.StepRef{"p2": history.RowSetColumnsRef(0, "k")},
				Assert:     history.MatchedParamLenBound(history.AssertEq, "p2"),
			},
		})
		return TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: steps, StepRefusal: true}
	case k < 93:
		name := p.TableFor(rng, tn)
		var steps []history.Step
		if rng.IntN(3) == 0 {
			steps = append(steps, p.optionalSearch(rng, name, false))
		}
		for range 1 + rng.IntN(2) {
			steps = append(steps, p.optionalUpdateStep(rng, name))
		}
		return p.SendMode(rng, TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: p.MarkedIn(tn, steps)})
	case k < 97:
		return TxOp{Method: history.MethodQuery, Tenant: tn, Steps: []history.Step{p.optionalSearch(rng, pick(), true)}, Probe: true}
	}
	return TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: []history.Step{p.optionalSearch(rng, pick(), true)}, Probe: true}
}

// optTable is the table of the Transactions of ForcedOptionalOmitted and
// ForcedOptionalActive, with bitmap indexes on b and n.
const (
	optTable       = "opt"
	CreateOptTable = "CREATE TABLE " + optTable + " (k INT64, w STRING, b Nullable(BOOL), n INT64, PRIMARY KEY (k), INDEX (b), INDEX (n))"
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
func (p *Planner) ForcedOptional(rng *rand.Rand) []TxOp {
	base := int64(p.Markers+1) * optRows
	amount := func(i int64) history.Value { return history.Int64Value(optAmounts + base + i) }
	var tuples []string
	var params []history.Value
	for i := range int64(optRows) {
		tuples = append(tuples, "("+ParamMarks(len(params), 4)+")")
		params = append(params, history.Int64Value(base+i), p.Writer(), BmFlag(rng), amount(i))
	}
	insert := TxOp{Method: history.MethodExecuteTx, Steps: p.Marked([]history.Step{{
		SQL: "INSERT INTO " + optTable + " " + InsertColumns + " VALUES " + strings.Join(tuples, ", "), Params: params,
	}})}
	other := history.Int64Value(base + optRows - 1)
	tx := TxOp{Method: history.MethodTransaction}
	var change history.Value
	if rng.IntN(2) == 0 {
		tx.Forced = ForcedOptionalOmitted
		tx.Steps = []history.Step{{
			SQL:    "SELECT k, w, b, n FROM " + optTable + " WHERE k >= $p1 AND k < $p2 AND OPTIONAL (n = $p3 AND b IS NOT DISTINCT FROM $p4)",
			Params: []history.Value{history.Int64Value(base), history.Int64Value(base + 2), history.OmittedValue(), history.OmittedValue()},
		}}
		change = history.Int64Value(optAmounts + base + optRows + int64(rng.IntN(optRows)))
	} else {
		tx.Forced = ForcedOptionalActive
		tx.Steps = []history.Step{{
			SQL:    "SELECT k, w, b, n FROM " + optTable + " WHERE OPTIONAL (n = $p1)",
			Params: []history.Value{amount(0)},
		}}
		change = amount(0)
	}
	between := TxOp{Method: history.MethodExecuteTx, Steps: p.Marked([]history.Step{{
		SQL:    "UPDATE " + optTable + " SET n = $p1, b = $p2, w = $p3 WHERE k = $p4",
		Params: []history.Value{change, BmFlag(rng), p.Writer(), other},
	}})}
	tx.Between = &between
	rest := p.Marked([]history.Step{{
		SQL:    "UPDATE " + optTable + " SET w = $p1 WHERE k = $p2",
		Params: []history.Value{p.Writer(), history.Int64Value(base)},
	}})
	tx.Decide = func([]history.StepResult) ([]history.Step, bool) { return rest, false }
	return []TxOp{insert, tx}
}

// SkipMixOps is the number of the combined requests of ON ROW ERROR SKIP
// (skipMixOp) that each load has.
const SkipMixOps = 6

// The ways in which the load sends a combined request of ON ROW ERROR SKIP.
const (
	// skipMixKeyed is a batch with an idempotency key, which its worker
	// sends twice, so that the second send gets the answer of the first.
	SkipMixKeyed = iota
	// skipMixCommitSteps is a Transaction whose last statements go in
	// CommitTx.steps.
	SkipMixCommitSteps
	// skipMixDryRun is a batch with dry_run and without a marker.
	SkipMixDryRun
	// skipMixAborted is a batch whose assert on the INSERT into apTable
	// fails it with ASSERTION_FAILED, or a Transaction that ends with
	// RollbackTx.
	SkipMixAborted
	SkipMixModes
)

// AddSkipMixOps adds SkipMixOps combined requests of ON ROW ERROR SKIP to
// the workers of l, with the random numbers of rng: in the ways of
// skipMixModes in turn, at a random place among the requests of a worker.
func (p *Planner) AddSkipMixOps(rng *rand.Rand, l *TxLoad) {
	for k := range SkipMixOps {
		w := k % len(l.Workers)
		ops := l.Workers[w].Ops
		l.Workers[w].Ops = slices.Insert(ops, rng.IntN(len(ops)+1), p.SkipMixOp(rng, k%SkipMixModes)...)
	}
}

// skipMixOp returns the requests of one combined transaction of ON ROW ERROR
// SKIP with a tenant of the load, sent in the way mode, with the random
// numbers of rng. The transaction inserts rows into apTable, emits events
// to a Stream of loadStreams or to the Queue ev_q, and puts events in the
// DLQ of c_fan or of ev_q, each with ON ROW ERROR SKIP and RETURNING, and
// each with an input row that it writes and one that it skips. Outside
// SkipMixDryRun and the rollback branch of SkipMixAborted, it inserts into
// acTable one child per accepted apTable row through RETURNING id and
// step_params at times. At times, it ends with an EMIT with ON ROW ERROR
// SKIP to altEvTenant, whose definition the worker of the changes changes,
// of an event and of one whose k is a CAST of the marker of the names of
// the events, which fails with INVALID_VALUE.
func (p *Planner) SkipMixOp(rng *rand.Rand, mode int) []TxOp {
	tn := p.Tenants[rng.IntN(len(p.Tenants))]
	m := p.Markers + 1
	w := p.Writer()
	steps := []history.Step{p.skipMixTable(rng, w, mode)}
	wantChild := rng.IntN(2) == 0
	isRollback := mode == SkipMixAborted && rng.IntN(2) == 0
	if wantChild && mode != SkipMixDryRun && !isRollback {
		steps = append(steps, history.Step{
			SQL:        "INSERT INTO " + AcTable + " (p, k, w) SELECT u.id, $p1, $p2 FROM unnest($p3) AS u(id INT64)",
			Params:     []history.Value{p.NewKey(0), w, history.OmittedValue()},
			StepParams: map[string]history.StepRef{"p3": history.RowSetColumnsRef(0, "id")},
		})
	}
	steps = append(steps, SkipMixEmit(rng, m, mode == SkipMixKeyed || mode == SkipMixCommitSteps), SkipMixDLQ(rng, m))
	if rng.IntN(2) == 0 {
		steps = append(steps, history.Step{
			SQL:    "EMIT INTO " + altEvTenant + " (k, w) VALUES ($p1, $p2), (CAST(lower($p3) AS INT64), $p4) ON ROW ERROR SKIP",
			Params: []history.Value{history.Int64Value(int64(rng.IntN(1000))), w, history.StringValue(MarkerEventName + "-k"), w},
		})
	}
	switch mode {
	case SkipMixDryRun:
		return []TxOp{{Method: history.MethodExecuteTx, Tenant: tn, Steps: steps, DryRun: true}}
	case SkipMixCommitSteps:
		hasChild := HasStepParams(steps)
		steps = p.MarkedIn(tn, steps)
		if hasChild {
			return []TxOp{{Method: history.MethodTransaction, Tenant: tn, Steps: steps, CommitSteps: len(steps), CommitOnly: true}}
		}
		return []TxOp{{Method: history.MethodTransaction, Tenant: tn, Steps: steps, CommitSteps: len(steps) - rng.IntN(2)}}
	case SkipMixAborted:
		if isRollback {
			steps[0].Assert = opt.None[history.Assert]()
			return []TxOp{{Method: history.MethodTransaction, Tenant: tn, Steps: p.MarkedIn(tn, steps), Rollback: true}}
		}
		return []TxOp{{Method: history.MethodExecuteTx, Tenant: tn, Steps: p.MarkedIn(tn, steps)}}
	}
	steps = p.MarkedIn(tn, steps)
	op := TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: steps, Key: fmt.Sprintf("key-skip-%d", p.Markers), TTLSeconds: LongTTLSeconds}
	return []TxOp{op, op}
}

// skipMixTable returns an INSERT into apTable with ON ROW ERROR SKIP and
// RETURNING of two or three rows with the writer w, for a request sent in
// the way mode: the first with the amount startAmount, the second with an
// amount that breaks a CHECK constraint after the row took its number, and
// the third with either. For skipMixAborted, it has an assert that its count
// is the number of its rows, which the skipped row fails. For skipMixDryRun,
// it does not return the key, whose number the checks read from the
// committed entries.
func (p *Planner) skipMixTable(rng *rand.Rand, w history.Value, mode int) history.Step {
	amounts := []int64{StartAmount, -1}
	if rng.IntN(2) == 0 {
		amounts[1] = apMaxAmount + 1
	}
	if rng.IntN(2) == 0 {
		amounts = append(amounts, []int64{StartAmount, -1}[rng.IntN(2)])
	}
	var ts tuples
	for _, a := range amounts {
		ts.add(history.Int64Value(a), w)
	}
	st := ts.step("INSERT INTO " + ApTable + " (n, w)")
	switch mode {
	case SkipMixDryRun:
		st.SQL += " ON ROW ERROR SKIP RETURNING n, d"
	case SkipMixAborted:
		st.SQL += " ON ROW ERROR SKIP RETURNING id, n, d"
		st.Assert = history.ChangedBound(history.AssertEq, uint64(len(amounts)))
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
func SkipMixEmit(rng *rand.Rand, m int64, room bool) history.Step {
	target, typ := QueueName, QueueTypes[rng.IntN(len(QueueTypes))]
	if rng.IntN(2) == 0 {
		streams := LoadStreams
		if room {
			streams = slices.DeleteFunc(slices.Clone(LoadStreams), func(s StreamSpec) bool { return !s.DropOldest })
		}
		target, typ = streams[rng.IntN(len(streams))].Name, EventTypes[rng.IntN(len(EventTypes))]
	}
	amounts := []string{fmt.Sprint(rng.IntN(10)), "-1"}
	if rng.IntN(2) == 0 {
		amounts[1] = MarkerEventName + "-n"
	}
	if rng.IntN(2) == 0 {
		amounts = append(amounts, []string{"1", "-1"}[rng.IntN(2)])
	}
	var params []history.Value
	add := func(v history.Value) string {
		params = append(params, v)
		return Mark(len(params) - 1)
	}
	tuples := make([]string, len(amounts))
	for k, a := range amounts {
		tuples[k] = "(" + add(history.StringValue(typ)) + ", " + add(history.BytesValue([]byte(EventTag(m, k)+"mix"))) + ", CAST(lower(" + add(history.StringValue(a)) + ") AS INT64))"
	}
	return history.Step{SQL: "EMIT INTO " + target + " (type, payload, n) VALUES " + strings.Join(tuples, ", ") + " ON ROW ERROR SKIP RETURNING _receipt", Params: params}
}

// skipMixDLQ returns an INSERT INTO dead_letters() with ON ROW ERROR SKIP
// and RETURNING of two or three events of the type cw.job with the tags of
// the marker m, into the DLQ of c_fan or of ev_q, with the random numbers of
// rng: from VALUES, or from unnest of a parameter. The first event has a
// _deliver_count of 1 or more, the second one of 0, which fails its row with
// INVALID_VALUE, and the third either.
func SkipMixDLQ(rng *rand.Rand, m int64) history.Step {
	target := CwFanName
	if rng.IntN(2) == 0 {
		target = QueueName
	}
	counts := []uint64{uint64(1 + rng.IntN(2)), 0}
	if rng.IntN(2) == 0 {
		counts = append(counts, uint64(rng.IntN(2)))
	}
	head := "INSERT INTO dead_letters(" + target + ") (type, payload, _deliver_count)"
	var st history.Step
	if rng.IntN(2) == 0 {
		elems := make([]history.Value, len(counts))
		for k, c := range counts {
			elems[k] = history.StructValue(history.StringValue(CwJobType), history.BytesValue([]byte(EventTag(m, len(counts)+k)+"dlq")), history.Uint64Value(c))
		}
		st = history.Step{SQL: head + " SELECT u.t, u.p, u.c FROM unnest($p1) AS u(t STRING, p BYTES, c UINT64)", Params: []history.Value{history.ArrayValue(elems...)}}
	} else {
		var ts tuples
		for k, c := range counts {
			ts.add(history.StringValue(CwJobType), history.BytesValue([]byte(EventTag(m, len(counts)+k)+"dlq")), history.Uint64Value(c))
		}
		st = ts.step(head)
	}
	st.SQL += " ON ROW ERROR SKIP RETURNING type"
	return st
}

// FillerMarkers is the marker of the first filler batch. No batch of the load
// has a marker that large.
const FillerMarkers = 1 << 40

// FillerOp returns filler batch i, which writes only its marker.
func FillerOp(i int) TxOp {
	return TxOp{Method: history.MethodExecuteTx, Steps: []history.Step{{SQL: "INSERT INTO " + MarkerTable + " (id) VALUES ($p1)", Params: []history.Value{history.Int64Value(FillerMarkers + int64(i))}}}}
}
