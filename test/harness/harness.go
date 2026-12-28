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
// test/harness/sqlmodel, and the workload schemas, DDL builders, and
// black-box load generators live in test/harness/workload. tools/archcheck
// keeps the four packages away from a live server: only this package starts
// the server processes, runs the load, and injects the faults, and it calls
// the checkers on the record. A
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

	"github.com/osmiadb/osmia/test/harness/workload"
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

// StreamFaults is the stream for the plan of the faults. Other per-subsystem
// stream numbers live in test/harness/workload.
const StreamFaults = workload.StreamFaults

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
	// OP-4 during backup_destination faults: RESUME BACKGROUND on Meta woke
	// Data Shard workers before catalog sync replicated control_state, and
	// Data Shard executors checked Meta's background_paused instead of their
	// own commit snapshot.
	13847116774120166211,
	// Completion-run fault seed whose kill run i=6980 (variant 5, child seed
	// 12126280137188665709) triggered TX-2 for an external row_cell: an UPDATE
	// that grew an inline column into an external cell followed by a DELETE of
	// the same row in one transaction emitted a delete for a row_cell key that
	// did not exist at the transaction baseline. Short runs draw i=0..14 and
	// do not reach i=6980; the SQL regression test guards that sequence.
	16300968776566945862,
}

// FixedSeeds returns the fixed seeds, in the order of the list.
func FixedSeeds() []Seed { return append([]Seed(nil), fixedSeeds...) }

// NewSeed returns a seed that the fixed seeds do not decide. It comes from a
// random source that the process seeds.
func NewSeed() Seed { return Seed(rand.Uint64()) }
