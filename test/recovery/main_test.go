// Package recovery holds the tests of recovery on the WAL and the State
// Machine together: a restart of the State Machine from its checkpoint, and a
// crash at each write and each sync of a node that makes checkpoints. Each
// recovery must start every store at one LSN, and build the state digest of
// a replay of every committed entry from the empty state.
package recovery_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// t0 is the leader time of the first entry.
var t0 = time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)

// entries returns n entries. They put and delete keys, delete a range of
// keys, append to three streams, append rows to an Append-Only table, delete
// the rows of its tenants, expire a day of it, and move the leader time, so
// that their state depends on their order. An entry that deletes the range
// writes a key in it again after the delete.
//
// The rows of the tenants a and b alternate, except in the entries from 7 to
// 12, which append rows of b alone. So a checkpoint at 6 flushes a part of
// both tenants, and a checkpoint at 12 a part of b alone. The entry at 9
// deletes the rows of a, which leaves a tombstone for the part of both, and
// the entry at 15 deletes the rows of b, which drops the parts of b alone.
func entries(t testing.TB, n int) [][]byte {
	t.Helper()
	lengths := map[logentry.StreamID]uint64{}
	seqs := map[string]uint64{}
	var out [][]byte
	for i := 1; i <= n; i++ {
		key := []byte(fmt.Sprintf("k%d", i%7))
		mutations := []logentry.Mutation{logentry.TablePut{Key: key, Value: fmt.Appendf(nil, "v%d", i)}}
		if i%3 == 0 {
			mutations = append(mutations, logentry.TableDelete{Key: []byte(fmt.Sprintf("k%d", (i+2)%7))})
		}
		if i%5 == 0 {
			mutations = append(mutations,
				logentry.TableDeleteRange{Lower: []byte("k2"), Upper: []byte("k5")},
				logentry.TablePut{Key: []byte("k3"), Value: fmt.Appendf(nil, "r%d", i)})
		}
		if i%2 == 1 {
			s := logentry.StreamID(1 + i%3)
			events := [][]byte{fmt.Appendf(nil, "e%d.0", i), fmt.Appendf(nil, "e%d.1", i)}
			mutations = append(mutations, logentry.StreamAppend{Stream: s, Position: lengths[s], Events: events})
			lengths[s] += uint64(len(events))
		}
		switch i {
		case 9:
			mutations = append(mutations, logentry.ColumnarDelete{TableID: rowsTable, HasTenant: true, Tenant: "a"})
		case 15:
			mutations = append(mutations, logentry.ColumnarDelete{TableID: rowsTable, HasTenant: true, Tenant: "b"})
		case 17:
			at := t0.Add(13 * time.Second).UnixMicro()
			mutations = append(mutations, logentry.ExpireColumnarParts{TableID: rowsTable, Partitions: []logentry.ExpiredPartition{{PartitionDay: logentry.PartitionDayOf(at), MaxTimestamp: at}}})
		}
		tenant := "a"
		if i%2 == 0 || (i >= 7 && i <= 12) {
			tenant = "b"
		}
		mutations = append(mutations, rowsOf(i, tenant, seqs[tenant]+1))
		seqs[tenant] += 2
		data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: t0.Add(time.Duration(i/2) * time.Millisecond), Mutations: mutations})
		if err != nil {
			t.Fatalf("EncodeEntry: %v", err)
		}
		out = append(out, data)
	}
	return out
}

// rowsTable is the ID of the Append-Only table of the entries.
const rowsTable = 7

// rowsOf returns the append of two rows of the entry i to rowsTable, of the
// tenant, from the sequence number first: a time index value, and a STRING
// that names the entry.
func rowsOf(i int, tenant string, first uint64) logentry.ColumnarAppend {
	a := logentry.ColumnarAppend{
		TableID: rowsTable, HasTenant: true, Tenant: tenant, TimeIndexColumnID: 1, FirstSeq: first,
		Columns: []logentry.ColumnarColumnSpec{
			{ColumnID: 1, Kind: uint8(internalv1.TypeKind_TYPE_KIND_TIMESTAMP)},
			{ColumnID: 2, Kind: uint8(internalv1.TypeKind_TYPE_KIND_STRING), Nullable: true},
		},
	}
	for j := range 2 {
		at := t0.Add(time.Duration(i)*time.Second + time.Duration(j)*time.Millisecond).UnixMicro()
		a.PartitionDay = logentry.PartitionDayOf(at)
		a.Timestamps = append(a.Timestamps, at)
		row := field(nil, 1, binary.AppendVarint(nil, at))
		a.Rows = append(a.Rows, field(row, 2, fmt.Appendf(nil, "row %d.%d", i, j)))
	}
	return a
}

// field appends the field of the column id with payload to the value of a
// row b.
func field(b []byte, id uint64, payload []byte) []byte {
	b = binary.AppendUvarint(b, id)
	b = binary.AppendUvarint(b, uint64(len(payload))+1)
	return append(b, payload...)
}

// appendCommitted appends the entries to l, and waits until each one is
// committed.
func appendCommitted(t testing.TB, l journal.Log, entries ...[]byte) {
	t.Helper()
	for _, data := range entries {
		lsn, err := l.Append(t.Context(), data)
		if err != nil {
			t.Fatalf("Append: %v", err)
		}
		if err := l.WaitCommitted(t.Context(), lsn); err != nil {
			t.Fatalf("WaitCommitted(%d): %v", lsn, err)
		}
	}
}

// runTo runs l on m until m has the entries up to target, and no entry after
// it.
func runTo(t testing.TB, l journal.Log, m *statemachine.Machine, target logentry.LSN) {
	t.Helper()
	if err := tryRunTo(t.Context(), l, m, target); err != nil {
		t.Fatal(err)
	}
}

// tryRunTo is runTo that returns its error.
func tryRunTo(ctx context.Context, l journal.Log, m *statemachine.Machine, target logentry.LSN) error {
	return journaltest.RunTo(ctx, l, m, target)
}

// openMachine opens the Machine in dir on disk, on a new executor of
// backgroundtest. The test closes the Machine.
func openMachine(t testing.TB, disk vfs.FS, dir string) *statemachine.Machine {
	t.Helper()
	m, err := openMachineOn(disk, dir, clock.Real{}, backgroundtest.New(t, clock.Real{}))
	if err != nil {
		t.Fatalf("Open the state machine in %s: %v", dir, err)
	}
	return m
}

// openMachineOn opens the Machine in dir on disk, with its Table / State
// layer on the clock c and on the executor ex, which runs on c too.
func openMachineOn(disk vfs.FS, dir string, c clock.Clock, ex *background.Executor) (*statemachine.Machine, error) {
	return statemachine.Open(disk, dir, statemachine.Options{Tables: kv.Options{Clock: c, Executor: ex}})
}

// recordingBackgroundTime is how long a recording runs the background work
// of its Machines after each part of its entries and after each checkpoint,
// on their virtual clock: long enough for each step that the writes left, at
// the pace of the background work, and far shorter than the age at which the
// stores rewrite their files.
const recordingBackgroundTime = time.Second

// runStores runs the background work of the stores on ex for
// recordingBackgroundTime of v, and returns the number of the steps of the
// KV Stores that ran.
func runStores(t testing.TB, ex *background.Executor, v *clock.Virtual) int {
	t.Helper()
	n := 0
	for name, steps := range backgroundtest.RunFor(t, ex, v, recordingBackgroundTime) {
		if strings.HasPrefix(name, "kv store ") {
			n += steps
		}
	}
	return n
}

// closeMachine closes m, and fails the test on an error.
func closeMachine(t testing.TB, m *statemachine.Machine) {
	t.Helper()
	if err := m.Close(); err != nil {
		t.Fatalf("Close the state machine: %v", err)
	}
}

// digestOf returns the state digest of m.
func digestOf(t testing.TB, m *statemachine.Machine) statemachine.Digest {
	t.Helper()
	d, err := m.Digest()
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	return d
}
