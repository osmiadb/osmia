package statemachine_test

import (
	"encoding/binary"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// field appends the field of the column id with payload to the value of a
// row b.
func field(b []byte, id uint64, payload []byte) []byte {
	b = binary.AppendUvarint(b, id)
	b = binary.AppendUvarint(b, uint64(len(payload))+1)
	return append(b, payload...)
}

// rowsDay is the UTC day of the rows of the tests.
var rowsDay = logentry.PartitionDayOf(t0.UnixMicro())

// appendRows returns the append of one row to the table of the tenant, with
// the sequence number seq, at the second sec of the day of t0.
func appendRows(table uint64, tenant string, seq uint64, sec int64) logentry.ColumnarAppend {
	at := int64(rowsDay)*logentry.MicrosPerDay + sec*1_000_000
	return logentry.ColumnarAppend{
		TableID: table, PartitionDay: rowsDay, HasTenant: tenant != "", Tenant: tenant, TimeIndexColumnID: 1, FirstSeq: seq,
		Columns: []logentry.ColumnarColumnSpec{
			{ColumnID: 1, Kind: uint8(internalv1.TypeKind_TYPE_KIND_TIMESTAMP)},
			{ColumnID: 2, Kind: uint8(internalv1.TypeKind_TYPE_KIND_STRING), Nullable: true},
		},
		Timestamps: []int64{at},
		Rows:       [][]byte{field(field(nil, 1, binary.AppendVarint(nil, at)), 2, fmt.Appendf(nil, "%s %d", tenant, seq))},
	}
}

// badTimeAppend returns an append whose row has another time index value
// than the append gives for it.
func badTimeAppend() logentry.ColumnarAppend {
	a := appendRows(7, "a", 1, 0)
	a.Timestamps = []int64{a.Timestamps[0] + 1}
	return a
}

// otherKindAppend returns an append to the table of appendRows whose second
// column has another kind.
func otherKindAppend() logentry.ColumnarAppend {
	a := appendRows(7, "a", 2, 1)
	a.Columns = slices.Clone(a.Columns)
	a.Columns[1].Kind = uint8(internalv1.TypeKind_TYPE_KIND_BYTES)
	return a
}

// rowsAt returns the rows of the table that a View of m reads, as
// "tenant seq" strings, and closes the View.
func rowsAt(t *testing.T, v *statemachine.View, table uint64) []string {
	t.Helper()
	var out []string
	if err := v.Columnar().Scan(table, columnar.ScanOptions{}, func(r columnar.Row) error {
		out = append(out, fmt.Sprintf("%s %d", r.Tenant, r.Seq))
		return nil
	}); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return out
}

// TestAViewReadsTheRowsOfTheColumnarStoreAtItsLSN applies appends and
// deletions, and takes a View after each entry. Each View reads the rows of
// the entries up to its LSN, also after the later entries, a checkpoint that
// flushes the MemParts, and the steps of the Columnar Store.
func TestAViewReadsTheRowsOfTheColumnarStoreAtItsLSN(t *testing.T) {
	m := newMachine(t)
	entries := []entry{
		{t0, []logentry.Mutation{appendRows(7, "a", 1, 1)}},
		{t0, []logentry.Mutation{appendRows(7, "b", 1, 2)}},
		{t0, []logentry.Mutation{appendRows(7, "a", 2, 3)}},
		{t0, []logentry.Mutation{logentry.ColumnarDelete{TableID: 7, HasTenant: true, Tenant: "a"}, appendRows(7, "a", 3, 4)}},
		{t0, []logentry.Mutation{logentry.ColumnarDelete{TableID: 7}}},
		{t0, []logentry.Mutation{appendRows(7, "b", 2, 5)}},
	}
	want := [][]string{
		nil,
		{"a 1"},
		{"a 1", "b 1"},
		{"a 1", "a 2", "b 1"},
		{"a 3", "b 1"},
		nil,
		{"b 2"},
	}
	views := []*statemachine.View{view(t, m)}
	for i, e := range entries {
		applyAll(t, m, e)
		if i == 2 {
			if err := m.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
		}
		views = append(views, view(t, m))
	}
	if err := m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	for i, v := range views {
		if got := rowsAt(t, v, 7); !slices.Equal(got, want[i]) {
			t.Errorf("the View at LSN %d reads %q, want %q", v.LSN(), got, want[i])
		}
		closeView(t, v)
	}
}

// TestTheEntryAtLSN1FlushesItsRows checks that the entry at LSN 1 writes the
// rows that it appends into a part, so that the durable state has no
// columnar flushed LSN of 0, which a record of an older build gives.
func TestTheEntryAtLSN1FlushesItsRows(t *testing.T) {
	m := build(t, entry{t0, []logentry.Mutation{appendRows(7, "a", 1, 1)}})
	if st := m.Columnar().Stats(); st.Parts != 1 {
		t.Errorf("after the entry at LSN 1, the columnar store has %d parts, want 1", st.Parts)
	}
	applyAll(t, m, entry{t0, []logentry.Mutation{appendRows(7, "a", 2, 2)}})
	if st := m.Columnar().Stats(); st.Parts != 1 {
		t.Errorf("after the entry at LSN 2, the columnar store has %d parts, want 1", st.Parts)
	}
}

// TestACheckpointMakesTheRowsDurable applies appends, makes a checkpoint,
// and opens the Machine again on the disk: it starts at the LSN of the
// checkpoint, with the same digest, and CheckpointLSN names it.
func TestACheckpointMakesTheRowsDurable(t *testing.T) {
	fsys := vfs.NewMem()
	m := openMachine(t, fsys, 0)
	applyAll(t, m, entry{t0, nil}, entry{t0, []logentry.Mutation{appendRows(7, "a", 1, 1), appendRows(8, "", 1, 2)}}, entry{t0, []logentry.Mutation{appendRows(7, "b", 1, 3)}})
	if lsn, err := m.CheckpointLSN(); err != nil || lsn != 0 {
		t.Errorf("before the checkpoint, CheckpointLSN = %d, %v, want 0", lsn, err)
	}
	if err := m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if lsn, err := m.CheckpointLSN(); err != nil || lsn != 3 {
		t.Errorf("after the checkpoint, CheckpointLSN = %d, %v, want 3", lsn, err)
	}
	want := digest(t, m)
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	m = openMachine(t, fsys, 0)
	if m.AppliedLSN() != 3 {
		t.Errorf("the Machine starts at LSN %d, want 3", m.AppliedLSN())
	}
	if got := digest(t, m); got != want {
		t.Errorf("the Machine starts with the digest %s, want %s", got, want)
	}
}

// TestTheDigestHashesTheRowsAndNotTheParts applies the same entries to two
// Machines. One makes checkpoints after each entry and runs the steps of
// the Columnar Store, so its rows are in other parts than the rows of the
// other. Their digests are the same, and a deletion that hides a row
// changes the digest.
func TestTheDigestHashesTheRowsAndNotTheParts(t *testing.T) {
	var entries []entry
	for i := range 12 {
		entries = append(entries, entry{t0, []logentry.Mutation{appendRows(7, []string{"a", "b"}[i%2], uint64(i/2+1), int64(i))}})
	}
	entries = append(entries, entry{t0, []logentry.Mutation{logentry.ColumnarDelete{TableID: 7, HasTenant: true, Tenant: "a"}}})
	plain := build(t, entries...)
	busy := newMachine(t)
	for _, e := range entries {
		applyAll(t, busy, e)
		if err := busy.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		for {
			st, err := busy.PlanColumnarStep()
			if err != nil {
				t.Fatalf("PlanColumnarStep: %v", err)
			}
			if st == nil {
				break
			}
			err = st.Run()
			if err == nil {
				err = busy.CommitColumnarStep(st)
			}
			st.Release()
			if err != nil {
				t.Fatalf("a step: %v", err)
			}
		}
	}
	if a, b := plain.Columnar().Stats(), busy.Columnar().Stats(); a.Parts == b.Parts {
		t.Fatalf("both Machines have %d parts, so the test shows nothing", a.Parts)
	}
	if got, want := digest(t, busy), digest(t, plain); got != want {
		t.Errorf("the Machine with the steps has the digest %s, want %s", got, want)
	}
	before := digest(t, plain)
	applyAll(t, plain, entry{t0, []logentry.Mutation{logentry.ColumnarDelete{TableID: 7, HasTenant: true, Tenant: "b"}}})
	applyAll(t, busy, entry{t0, nil})
	if digest(t, plain) == before || digest(t, plain) == digest(t, busy) {
		t.Errorf("a deletion of rows does not change the digest")
	}
}
