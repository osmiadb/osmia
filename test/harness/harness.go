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
// The record of a run is data of test/harness/history: the history of the
// operations, the committed entries, and the content of the layers. The
// checkers are functions of that record in test/harness/check, so that a
// test can give each checker a record that breaks its invariant, and they
// run the statements of the load with the model of SQL of
// test/harness/sqlmodel. tools/archcheck keeps the three packages away from
// a live server: only this package starts the server processes, runs the
// load, and injects the faults, and it calls the checkers on the record. A
// serial run (checkSerial) sends the plan of the checkers (SerialPlan) to a
// new server, and gives the checkers its answers.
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
