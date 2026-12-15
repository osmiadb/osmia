// Package harness is the verification harness. It runs a load that a seed
// decides against the DB, records the history of the operations and their
// responses, and checks the invariants on the history, on the committed
// entries, and on the state.
//
// Run and RunProcess run the load in the process, at the boundary between
// the Journal and the State Machine: a leader appends encoded entries to a
// journal.Log, and the Journal passes the committed entries to a
// statemachine.Machine. The harness runs on any Journal that a LogLayer
// opens.
//
// RunServer runs the load through the public entries of a server: batches of
// ExecuteTx and queries of Query, through gRPC and HTTP/JSON. The server runs
// in child processes of the test binary, and keeps its data in a data
// directory, from which the harness reads the committed entries.
//
// RunFaults injects each fault both ways: into the runs at the boundary, and
// into the server processes of runs on a server.
//
// The harness starts a child process or a server process only when the flag
// -processes of the test binary is set. Without the flag, such a start fails
// with an error that names the flag, and NeedProcesses skips a test that
// starts processes. So the test binary without the flag runs only the tests
// that start no process.
//
// The checkers are functions of the record of a run, so that a test can give
// each checker a record that breaks its invariant:
//
//   - CheckHistory checks TX-1 and TX-2 at the unit of an entry.
//   - CheckTransactions checks TX-1 and TX-2 at the unit of a transaction,
//     and TX-4, on the history of the requests to a server. It also checks
//     the writes of each committed batch against its statements, which run
//     on the state before its entry, with the rows of its reads and of its
//     RETURNING, and the order of the rows of each read with ORDER BY
//     (TX-3), the rows that each committed entry writes
//     (TX-5), the rows that a batch or a Query with a tenant reads and
//     writes (TN-1), and the rows that a read returns after a PURGE TENANT
//     (TN-2). A tenant is a tenant type and a tenant ID, so that the same ID
//     of two tenant types names two tenants (tenantRef). The rules of the
//     three modes of a request and of the primary key (staticRefusal) give
//     the requests that the server refuses before they run: their success
//     breaks TN-1 or TX-3. A Transaction with a tenant whose client sent a
//     batch that wrote only a GLOBAL table while it ran does not fail with
//     TX_CONFLICT (TX-3). It computes the values of every type and every expression
//     that the statements write and read, and the rows of the queries with
//     subqueries, WITH, UNION, LIMIT, GROUP BY, the aggregate
//     functions, DISTINCT, paths, and ARRAY(<query>), from the rules of the
//     types, of the expressions, and of the queries, and not with the code
//     of the server, so that a fault of that code is a violation. It runs
//     the rules of the tables on the writes: the generated columns, the
//     CHECK constraints, the unique constraints, and the links, and checks
//     the entries of the indexes and the counters of the AUTO_INCREMENT
//     columns that each committed entry writes (TX-2), and that a counter
//     gives no number twice. It runs the input rows of each INSERT, EMIT,
//     and INSERT INTO dead_letters() with ON ROW ERROR SKIP one at a time,
//     and checks the rows that the statement skips, with their reasons
//     and metadata, and the input row of each row of its RETURNING, against
//     the result (TX-3); a skipped row writes nothing, and its number of an
//     AUTO_INCREMENT column no row has. A replay of a key gives the
//     RowErrors of the first response (TX-6), and a batch with dry_run the
//     results of its statements on a state that it can have read (TX-4).
//     A request that failed with the error of an
//     expression or of a rule of the tables gives that error on a state that
//     it can read (TX-4). The values of NOW() and uuidv7(), which it cannot
//     compute, keep the order that their rules promise (TX-7 for NOW()). It
//     follows the events of the Streams through the committed entries: the
//     entry of a batch appends the events of its EMIT statements and its
//     EmitMutations with the rows of the batch (TX-2), the event IDs are
//     unique and the sequence numbers grow in the commit order (EV-1), a
//     Stream holds no more bytes than its limits (EV-9), and the events and
//     the reads of the Streams keep the rules of the tenants (TN-1, TN-2).
//     It follows the scheduled events through the scheduled index: no entry
//     makes an event visible before its visible_at, and no read returns an
//     event before an entry made it visible; a CANCEL that commits removes a
//     scheduled event, which never becomes visible then, and a receipt of
//     an event that became visible, that a CANCEL canceled, or that an
//     entry deleted, makes its CANCEL fail; at most one scheduled event of a
//     Stream and a tenant holds a name (EV-5).
//     It runs ALTER TABLE: the entry of each change writes the definition
//     that its statement gives the table, with the IDs of the columns and of
//     the fields of each Struct, and the value of the rows from before an
//     added column (TX-2), and the rows of the table follow the change by
//     those IDs. A transaction that ran across a rename commits with the
//     names of its snapshot (TX-3).
//     It follows the state of each Consumer on each shard through the
//     committed entries, with the record of the Consumers of the run
//     (ConsumeRecord), and finds the cause of each move of an event: an
//     event leaves a Consumer only with an ACK, a move to the DLQ, or a
//     deletion of the event or of its tenant (EV-2); an event whose ACK
//     committed, or that is in the DLQ, is not delivered again, and a
//     transaction that ACKs an event, and writes its effect, commits once
//     for it (EV-3); each settlement that commits names a delivery in
//     process before its deadline (EV-4); a first delivery leaves no older
//     event of its tenant waiting with a free ordering key (EV-5); at most
//     one event of an ordering key is in process (EV-6); a first delivery
//     keeps max_inflight_per_tenant (EV-7); two tenants of a shard that can
//     take deliveries get them in turn (EV-8); a DLQ holds at most its
//     dead_letter_max_size (EV-9); and PURGE TENANT deletes the state of the
//     Consumers for its tenant, with writes that do not grow with its
//     events (TN-2). A read of dead_letters() after the load returns what
//     the entries hold (TX-2).
//   - CheckSerial and CheckSerialState check TX-3 on a serial run: the
//     batches of a run on a server, sent again one at a time, in the commit
//     order, to a new server, with the values of NOW() and uuidv7(), and the
//     numbers of the AUTO_INCREMENT columns, that the run recorded.
//   - CheckState checks TX-5 on a committed state: the primary keys, NULL,
//     the unique constraints, the CHECK constraints, the links, and the
//     entries of the indexes.
//   - CheckRemovedKeys checks TX-2 on a committed state: no key remains of
//     a dropped table, or of a range that a committed entry deleted.
//   - CheckRefKV checks OP-3 on the projection of the SHARED tables (RefKV)
//     that a server keeps at its stop: at the position of the Global Shard,
//     it holds the catalog and the SHARED tables of the Global Shard, byte
//     for byte.
//   - CheckModel checks TX-2 at the unit of an entry, without a State
//     Machine: it compares the two layers with a model of the committed
//     entries. A run on a server checks the layers of each shard.
//   - CheckOnlineChanges checks OP-1 on a run on a server: the entries of an
//     immediate ALTER TABLE, on Meta and in the sync of the catalog to each
//     Data Shard, rewrite no row, and a transaction that ran across a DROP
//     COLUMN and touched no dropped column does not fail with a conflict.
//   - CheckReplay checks that a replay of the committed entries builds the
//     state of the run, from the empty state and from a checkpoint. The
//     digest of a state leaves out the keys of the columnar projection, so
//     the replay from the empty state, with no .cpart file, has the digest
//     of a state with its files (CL-2).
//   - CheckAnalytics checks the queries of FILL, of the sketches, and of the
//     links that the server folds for each tenant (TX-3, TX-4, TX-5).
//   - checkColumnarShard checks the columnar projection of the state that a
//     server kept for each shard at its stop, with the .cpart files of its
//     Columnar Store: a reader of the files and of the KV Store reads the
//     rows of the KV Store (CL-1), the name of each file is the digest of
//     its bytes, and a new encode of its rows gives its bytes (CL-3), and no
//     file leaks, nor holds rows that a purge, a truncate, or a drop deleted
//     without the time of the deletion (CL-4).
//   - CheckLeaderTime checks TX-7 on the committed entries.
//   - CheckStop checks EL-3 on a recorded stop. A stop after the storage
//     engine of the test-only build found a violation of one of its
//     invariants (SE-3, SE-4, SE-5, SE-7, SE-11) is a violation of it.
//   - CheckOutputLeaks checks EL-1 on errors and server log lines so no
//     page_token, receipt, or name of an event of the load appears in
//     either.
//   - CheckOpened checks SE-1 on the Table / State layer that a start opens
//     after a crash, and CheckViews checks SE-2 on the views that a life
//     held while it applied later entries.
//   - A run of a fault on a server checks SE-6 after a changed bit of a data
//     file of the storage engine, and SE-10 after a failed write to a file
//     of the engine.
//
// MeasureConsumerMemory and MeasureConsumerDisk measure the memory and the
// disk of the Consumers for the scale checks (consumerscale.go).
//
// A run that finds a violation keeps its seed, its history, and its data
// directory.
//
// A run fails with an error when a child process wrote a report of the race
// detector to its stderr, also when a kill ended the process. The error
// names the life, and the run keeps that stderr in its directory.
package harness

import (
	"fmt"
	"math/rand/v2"
	"strconv"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// Seed decides the load of a run and the plan of its faults. Two runs with
// the same seed run the same operations. The order in which concurrent
// workers reach the Journal is not part of the seed.
type Seed uint64

// String returns the seed in decimal.
func (s Seed) String() string { return strconv.FormatUint(uint64(s), 10) }

// ParseSeed parses a seed in decimal.
func ParseSeed(text string) (Seed, error) {
	v, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse the seed %q: a seed is an unsigned decimal integer of 64 bits: %w", text, err)
	}
	return Seed(v), nil
}

// The streams of random numbers that a seed gives. Each part of a run reads
// its own stream, so that a change to one part does not change the others.
const (
	// streamShape decides the shape of the load.
	streamShape uint64 = iota
	// streamClock moves the clock of the leader.
	streamClock
	// StreamFaults is the stream for the plan of the faults.
	StreamFaults
	// streamWorker is the stream of worker 0. Worker w reads streamWorker + w.
	streamWorker
)

// The streams that decide how a run on a server makes its batches conflict.
// Their numbers are far from the streams of the workers.
const (
	// streamLongBatches decides whether the batches of a run on a server
	// count as long.
	streamLongBatches uint64 = 1<<32 + iota
	// streamContention decides whether many workers write one hot row.
	streamContention
	// streamTenants decides the tables with a tenant column of a run on a
	// server, and the tenants of its load.
	streamTenants
	// streamCuts decides which requests of a run on a server cut their
	// connections, and where.
	streamCuts
	// streamKeys decides the idempotency keys of the load of a run on a
	// server, and how the clients send them again.
	streamKeys
)

// streamSendModes is the stream that decides how worker 0 of a run on a
// server sends its batches: as batches, or as interactive transactions.
// Worker w reads streamSendModes + w, so that the choice leaves the stream
// of the worker as it is.
const streamSendModes uint64 = 1 << 33

// The streams of the load of the types of a run on a server. streamTypeShape
// decides the hot keys of the tables of the types and the rows that the
// setup inserts. streamTypes is the stream of the requests of worker 0 on
// the tables of the types: worker w reads streamTypes + w, so that these
// requests leave the stream of the worker as it is.
const (
	streamTypeShape uint64 = 1 << 34
	streamTypes     uint64 = 1<<34 + 1
)

// The streams of the load of the expressions of a run on a server.
// streamExprShape decides the rows that the setup inserts into exTable.
// streamExprs is the stream of the requests of worker 0 with expressions:
// worker w reads streamExprs + w, so that these requests leave the other
// streams of the worker as they are.
const (
	streamExprShape uint64 = 1 << 35
	streamExprs     uint64 = 1<<35 + 1
)

// streamQueries is the stream of the requests of worker 0 of a run on a
// server with queries: worker w reads streamQueries + w, so that these
// requests leave the other streams of the worker as they are.
const streamQueries uint64 = 1 << 36

// The streams of the load of the rules of the tables of a run on a server.
// streamRuleShape decides the number of the hot rows of its tables.
// streamRules is the stream of the requests of worker 0 on these tables:
// worker w reads streamRules + w, so that these requests leave the other
// streams of the worker as they are.
const (
	streamRuleShape uint64 = 1 << 37
	streamRules     uint64 = 1<<37 + 1
)

// streamPages is the stream of the paginated requests of worker 0 of a run
// on a server: worker w reads streamPages + w, so that these requests leave
// the other streams of the worker as they are.
const streamPages uint64 = 1 << 38

// streamBitmapMemProbe decides whether a run on a server schedules a bitmap
// working-memory limit probe alongside concurrent worker traffic.
const streamBitmapMemProbe uint64 = 1 << 39

// streamSkipMix decides the combined requests of ON ROW ERROR SKIP of the
// load of a run on a server (addSkipMixOps).
const streamSkipMix uint64 = 1 << 42

// streamEvents is the stream of the requests of worker 0 of a run on a
// server on the Streams: worker w reads streamEvents + w, so that these
// requests leave the other streams of the worker as they are.
const streamEvents uint64 = 1 << 40

// streamStreamShape decides the requests on the Streams that each load of a
// run on a server has: its burst, its purge of a tenant, and whether it
// waits for the max_age of a Stream.
const streamStreamShape uint64 = 1 << 41

// streamScheduled is the stream of the requests of worker 0 of a run on a
// server on the scheduled events: worker w reads streamScheduled + w, so that
// these requests leave the other streams of the worker as they are.
// streamScheduledShape decides the requests on the scheduled events that
// each load has: its drop of a Stream.
const (
	streamScheduled      uint64 = 1 << 46
	streamScheduledShape uint64 = 1 << 47
)

// The streams of the load of the changes of the definitions of a run on a
// server (alterload.go). streamAlterShape decides the rows that the setup
// inserts into the tables of the changes, and streamAlterPlan the requests
// of the worker of the changes. streamAlters is the stream of the requests
// of worker 0 on those tables: worker w reads streamAlters + w, so that
// these requests leave the other streams of the worker as they are.
const (
	streamAlterShape uint64 = 1 << 49
	streamAlterPlan  uint64 = 1<<49 + 1
	streamAlters     uint64 = 1 << 50
)

// The streams of the load of the Consumers of a run on a server
// (consumerload.go). streamConsumers is the stream of the requests of worker
// 0 on the Streams of the Consumers: worker w reads streamConsumers + w, so
// that these requests leave the other streams of the worker as they are.
// streamConsumerShape decides the requests on the Consumers that each load
// has, and streamConsumerWorkers is the stream of worker 0 of the Consumers:
// worker k reads streamConsumerWorkers + k.
const (
	streamConsumers       uint64 = 1 << 51
	streamConsumerShape   uint64 = 1 << 52
	streamConsumerWorkers uint64 = 1<<52 + 1
)

// streamRedriveProbe decides whether a run on a server sends the probe of
// the REDRIVE near the limit of the writes of a transaction
// (consumerworker.go).
const streamRedriveProbe uint64 = 1 << 53

// streamDynamic is the stream of the requests of the dynamic SQL of worker
// 0 of a run on a server: worker w reads streamDynamic + w, so that these
// requests leave the random numbers of the other requests as they are
// (txload.go).
const streamDynamic uint64 = 1 << 54

// The streams of the loads of the analytic queries and of the columnar
// projection of a run on a server (analytics_load.go, columnar_load.go).
// streamAnalyticsShape decides the rows that the setup inserts into the
// tables of the analytic queries, and streamColumnarPlan the requests of the
// worker of the projection. streamAnalytics is the stream of the analytic
// requests of worker 0: worker w reads streamAnalytics + w, so that these
// requests leave the other streams of the worker as they are.
const (
	streamAnalyticsShape uint64 = 1 << 56
	streamColumnarPlan   uint64 = 1<<56 + 1
	streamAnalytics      uint64 = 1 << 57
)

// Rand returns the stream of random numbers with the number stream.
func (s Seed) Rand(stream uint64) *rand.Rand {
	return rand.New(rand.NewPCG(uint64(s), stream))
}

// fixedSeeds are the seeds that the short run always runs. A seed that found
// a violation stays in this list after the fix, with a comment that names the
// violation.
var fixedSeeds = []Seed{
	1,
	2,
	3,
	// The faults: after a change of a bit of a data file that no read of
	// the life read, the stop that SIGTERM began read the bit, and stopped
	// with data_corrupted after the line of server_stopping. The stop check
	// took that stop as a stop by itself.
	0x5eed,
	20261130,
	0xdeadbeefcafe,
	// The cuts of connections: the history check ordered the values of
	// uuidv7() and NOW() of a batch whose outcome was unknown before those of
	// the next request, and the server ran the batch after the client gave up.
	// The faults: after a change of a bit of a data file, the check of SE-6
	// compared the rows of a Query of uuidv7() and NOW() with those of the
	// life before. After a failed sync in a merge, the check of SE-10 took a
	// remove of another goroutine that reached the disk before the break of
	// the storage engine as a violation.
	11,
	2025349402783862722,
	// The rules of the tables: an INSERT whose snapshot was before a PURGE
	// TENANT of the tenant of its row took a number of the counter that the
	// purge deleted, and failed with UNIQUE_VIOLATION on a row of its
	// snapshot.
	37,
	// The history check of TX-2: a same-batch INSERT and DELETE on a tenanted
	// bitmap-indexed table allocated and deleted a transient row ID whose
	// number already existed in another tenant, and takeTransientRowID masked
	// it because existing row IDs were not keyed by tenant.
	3190760469506628503,
	// The serial run of TX-3: a Transaction whose UPDATE matched no row set a
	// column that a RENAME COLUMN renamed before its commit. The history check
	// resolved the columns of SET only for the rows that it updated, so it
	// kept the old name, which the serial run sent and which failed with
	// OBJECT_NOT_FOUND.
	5944225260548622135,
	// The cuts of connections after CommitTx, in the history check of TX-6:
	// a probe with another idempotency_fingerprint committed after its base
	// failed, and its resend got its own first response replayed. The resend
	// sent no marker, so the check did not tie the commit to it.
	14564343830398365475,
}

// FixedSeeds returns the fixed seeds, in the order of the list.
func FixedSeeds() []Seed { return append([]Seed(nil), fixedSeeds...) }

// NewSeed returns a seed that the fixed seeds do not decide. It comes from a
// random source that the process seeds.
func NewSeed() Seed { return Seed(rand.Uint64()) }

// Commit is one committed entry, as the Journal passed it to a State
// Machine.
type Commit struct {
	LSN  logentry.LSN
	Data []byte
}

// State is a state of the State Machine, as its digest shows it.
type State struct {
	// LSN is the LSN of the last entry in the state.
	LSN logentry.LSN
	// Digest is the state digest.
	Digest statemachine.Digest
}

func (s State) String() string { return fmt.Sprintf("LSN %d, digest %s", s.LSN, s.Digest) }

// stateOf returns the state of m.
func stateOf(m *statemachine.Machine) (State, error) {
	d, err := m.Digest()
	if err != nil {
		return State{}, err
	}
	return State{LSN: m.AppliedLSN(), Digest: d}, nil
}

// machine is a Machine with its two layers, so that the harness can read
// the layers without the Machine, and the directory dir of disk that holds
// it.
type machine struct {
	*statemachine.Machine
	tables  kv.Store
	streams *stream.Store
	disk    vfs.FS
	dir     string
}

// newMachine returns a Machine on new empty layers in memory. The checkers
// compare the states of Machines by their digests and by the content of
// their layers, so the layers need no disk, and the faults of a run do not
// reach them.
func newMachine() (*machine, error) {
	return openMachine(vfs.NewMem(), "state", nil)
}

// openMachine opens the Machine in the directory dir on disk with
// statemachine.Open, so that its state starts at its last checkpoint, and
// keeps its two layers. The Table / State layer calls onBroken when it
// breaks. onBroken can be nil.
func openMachine(disk vfs.FS, dir string, onBroken func(err error)) (*machine, error) {
	m, err := statemachine.Open(disk, dir, statemachine.Options{Tables: kv.Options{OnBroken: onBroken, Clock: clock.Real{}}})
	if err != nil {
		return nil, err
	}
	tables, streams := m.Layers()
	return &machine{Machine: m, tables: tables, streams: streams, disk: disk, dir: dir}, nil
}

// layers returns the content of the layers of m.
func (m *machine) layers() (Model, error) { return ReadMachine(m.Machine) }

// The checks that report violations.
const (
	CheckNameHistory = "history"
	CheckNameReplay  = "replay"
	CheckNameState   = "state"
	CheckNameStop    = "stop"
)

// Violation is one violation that a checker found.
type Violation struct {
	// Check is the check that found the violation.
	Check string `json:"check"`
	// Invariant is the invariant that the violation breaks. It is empty for
	// a stop that the design does not define, and for an error with the code
	// INTERNAL, which count as violations of no single invariant, and for a
	// promise that no invariant names, such as the order of the values of
	// uuidv7().
	Invariant string `json:"invariant,omitempty"`
	// Message says what the checker found.
	Message string `json:"message"`
}

func (v Violation) String() string {
	if v.Invariant == "" {
		return fmt.Sprintf("%s check: %s", v.Check, v.Message)
	}
	return fmt.Sprintf("%s check, %s: %s", v.Check, v.Invariant, v.Message)
}
