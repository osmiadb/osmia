package columnar

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// smallLimits are limits that make a few rows reach each bound.
func smallLimits() limits {
	return limits{
		rowGroupRows: 4, rowGroupBytes: 1 << 10, flushBytes: 2 << 10,
		mergeParts: 2, priorityParts: 4, stallParts: 6,
		targetBytes: 4 << 10, tenantBytes: 1 << 10,
	}
}

// newSmallEnv returns an env whose Store has the small limits.
func newSmallEnv(t testing.TB) *env {
	e := newEnv(t, vfs.NewMem())
	e.s.lim = smallLimits()
	return e
}

// reopenSmall closes the Store and opens it again on the durable state,
// with the small limits.
func (e *env) reopenSmall() {
	e.t.Helper()
	e.close()
	e.open()
	e.s.lim = smallLimits()
}

// op is one random operation of the model test.
type op struct {
	name string
	muts []logentry.Mutation
}

// randomOps returns n random operations on the tables 1 (with tenants) and
// 2 (with no tenant), and the sequence numbers that they give. With alters,
// a quarter of the operations change the columns of a table: they add a
// column, whose rows from before it hold a value or NULL, drop a column, or
// drop the index of a column, and the appends after them have the columns
// of their table.
func randomOps(r *rand.Rand, n int, alters bool) []op {
	seqs := map[string]uint64{}
	tenants := []string{"a", "b", "c"}
	schemas := map[uint64]*testSchema{1: newTestSchema(), 2: newTestSchema()}
	var ops []op
	for range n {
		if alters && r.IntN(4) == 0 {
			table := uint64(1 + r.IntN(2))
			ops = append(ops, op{"alter", []logentry.Mutation{schemas[table].alter(r, table)}})
			continue
		}
		switch k := r.IntN(20); {
		case k < 11:
			table, tenant := uint64(1), tenants[r.IntN(len(tenants))]
			if r.IntN(3) == 0 {
				table, tenant = 2, ""
			}
			day := int32(20000 + r.IntN(3))
			key := fmt.Sprint(table, tenant)
			var rows []testRow
			for range 1 + r.IntN(12) {
				rows = append(rows, testRow{time: micros(day, int64(r.IntN(86400))), n: int64(r.IntN(100)) - 50, s: fmt.Sprint("s", r.IntN(5)), f: float64(r.IntN(1000)) / 10, null: r.IntN(5) == 0, uuidID: byte(r.IntN(8))})
			}
			a := appendOf(table, tenant, seqs[key]+1, rows...)
			if alters {
				schemas[table].shape(r, &a)
			}
			ops = append(ops, op{"append", []logentry.Mutation{a}})
			seqs[key] += uint64(len(rows))
		case k < 13:
			ops = append(ops, op{"delete tenant", []logentry.Mutation{logentry.ColumnarDelete{TableID: 1, HasTenant: true, Tenant: tenants[r.IntN(len(tenants))]}}})
		case k < 14:
			ops = append(ops, op{"truncate", []logentry.Mutation{logentry.ColumnarDelete{TableID: 2}}})
		case k < 15:
			day := int32(20000 + r.IntN(3))
			ops = append(ops, op{"expire", []logentry.Mutation{logentry.ExpireColumnarParts{TableID: 1, Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: micros(day, int64(r.IntN(86400)))}}}}})
		case k < 17:
			ops = append(ops, op{name: "checkpoint"})
		case k < 19:
			ops = append(ops, op{name: "step"})
		default:
			ops = append(ops, op{name: "reopen"})
		}
	}
	return ops
}

// testSchema is the columns of a test table as the changes of its columns
// leave them.
type testSchema struct {
	cols []logentry.ColumnarAlterColumn
	// nullable holds the columns that allow NULL, and next is the ID of the
	// next column.
	nullable map[uint32]bool
	next     uint32
}

func newTestSchema() *testSchema {
	ts := &testSchema{nullable: map[uint32]bool{}, next: 8}
	for _, c := range testColumns {
		ts.cols = append(ts.cols, logentry.ColumnarAlterColumn{ColumnID: c.ColumnID, Kind: c.Kind, Scale: c.Scale, Indexed: c.Indexed})
		ts.nullable[c.ColumnID] = c.Nullable
	}
	return ts
}

// alter changes the columns of ts at random, and returns the change of the
// table.
func (ts *testSchema) alter(r *rand.Rand, table uint64) logentry.ColumnarAlterTable {
	a := logentry.ColumnarAlterTable{TableID: table}
	switch k := r.IntN(5); {
	case k < 2 || len(ts.cols) == 1:
		c := logentry.ColumnarAlterColumn{ColumnID: ts.next}
		switch r.IntN(3) {
		case 0:
			c.Kind = kindInt64
		case 1:
			c.Kind = kindString
		default:
			c.Kind, c.Scale = kindDecimal, 2
		}
		if r.IntN(3) > 0 {
			c.HasOriginDefault, c.OriginDefault = true, testPayload(r, c.Kind)
		}
		ts.next++
		ts.cols = append(ts.cols, c)
		ts.nullable[c.ColumnID] = true
	case k < 4:
		i := 1 + r.IntN(len(ts.cols)-1)
		a.DroppedColumnIDs = []uint32{ts.cols[i].ColumnID}
		ts.cols = slices.Delete(ts.cols, i, i+1)
	default:
		for i := range ts.cols {
			ts.cols[i].Indexed = false
		}
	}
	a.Columns = slices.Clone(ts.cols)
	return a
}

// shape gives the append a the columns of ts: it drops the values of the
// columns that ts does not have, and gives the columns that ts added random
// values or NULL.
func (ts *testSchema) shape(r *rand.Rand, a *logentry.ColumnarAppend) {
	a.Columns = nil
	for _, c := range ts.cols {
		a.Columns = append(a.Columns, logentry.ColumnarColumnSpec{ColumnID: c.ColumnID, Kind: c.Kind, Nullable: ts.nullable[c.ColumnID], Scale: c.Scale, Indexed: c.Indexed})
	}
	for i, v := range a.Rows {
		fields := map[uint32][]byte{}
		for rest := v; len(rest) > 0; {
			f, next, _, _ := nextField(rest)
			fields[f.column] = f.payload
			rest = next
		}
		var out []byte
		for _, c := range ts.cols {
			p, ok := fields[c.ColumnID]
			if !ok && c.ColumnID >= 8 && r.IntN(3) > 0 {
				p, ok = testPayload(r, c.Kind), true
			}
			if ok {
				out = appendField(out, c.ColumnID, p)
			}
		}
		a.Rows[i] = out
	}
}

// testPayload returns the canonical payload of a random value of the kind,
// one of INT64, STRING, and DECIMAL.
func testPayload(r *rand.Rand, kind uint8) []byte {
	switch kind {
	case kindInt64:
		return binary.AppendVarint(nil, int64(r.IntN(1000))-500)
	case kindString:
		return []byte(fmt.Sprint("v", r.IntN(4)))
	}
	d := decimal16(binary.BigEndian.AppendUint64(nil, uint64(r.IntN(1000))))
	return decimalPayload(d[:])
}

// run runs ops on e, checks each state against the model, and returns the
// names of the live parts after each operation.
func run(t *testing.T, e *env, ops []op, check bool) [][]string {
	md := newModel()
	type held struct {
		sn   *Snapshot
		want map[uint64][]Row
	}
	var snaps []held
	var names [][]string
	for i, o := range ops {
		switch o.name {
		case "checkpoint":
			e.checkpoint()
		case "step":
			e.step()
		case "reopen":
			e.checkpoint()
			for _, h := range snaps {
				h.sn.Close()
			}
			snaps = nil
			e.reopenSmall()
		default:
			e.mustApply(o.muts...)
			md.apply(t, e.lsn, o.muts...)
		}
		names = append(names, e.liveNames())
		if !check {
			continue
		}
		sn := e.snapshot()
		want := map[uint64][]Row{}
		for _, table := range []uint64{1, 2} {
			want[table] = md.sorted(table)
			if diff := sameRows(scanAll(t, sn, table, ScanOptions{}), want[table]); diff != "" {
				t.Fatalf("after operation %d (%s) at LSN %d, table %d has %s", i, o.name, e.lsn, table, diff)
			}
		}
		if i%7 == 0 {
			snaps = append(snaps, held{sn, want})
		} else {
			sn.Close()
		}
	}
	for _, h := range snaps {
		for _, table := range []uint64{1, 2} {
			if diff := sameRows(scanAll(t, h.sn, table, ScanOptions{}), h.want[table]); diff != "" {
				t.Fatalf("a snapshot at LSN %d reads table %d with %s after the flushes, merges, and rewrites after it", h.sn.LSN(), table, diff)
			}
		}
		h.sn.Close()
	}
	return names
}

// TestAStoreReadsTheRowsOfTheEntriesAcrossFlushesMergesAndRewrites runs
// random appends, deletions of tenants and of tables, expiries, checkpoints,
// steps, and restarts, and checks after each one that a snapshot reads the
// rows that the entries define, as a model without a Store applies them.
// Snapshots that stay open across later flushes, merges, and rewrites read
// the same rows at the end (CL-2).
func TestAStoreReadsTheRowsOfTheEntriesAcrossFlushesMergesAndRewrites(t *testing.T) {
	for seed := range uint64(6) {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			e := newSmallEnv(t)
			defer func() { e.close() }()
			run(t, e, randomOps(rand.New(rand.NewPCG(seed, 7)), 150, false), true)
			e.checkpoint()
			e.steps()
			e.checkpoint()
			if got, want := partFiles(e.files()), e.liveNames(); !slices.Equal(got, want) {
				t.Errorf("the directory holds the parts %v, and the KV Store names %v", got, want)
			}
		})
	}
}

// partFiles returns the names of the part files of names.
func partFiles(names []string) []string {
	var out []string
	for _, n := range names {
		if isPart(n) {
			out = append(out, n)
		}
	}
	return out
}

// TestTheSameEntriesGiveTheSameParts runs the same operations on two Stores,
// and checks that the names of their live parts, the hashes of their bytes,
// are the same after each operation (CL-3).
func TestTheSameEntriesGiveTheSameParts(t *testing.T) {
	ops := randomOps(rand.New(rand.NewPCG(11, 3)), 200, false)
	a := run(t, newSmallEnv(t), ops, false)
	b := run(t, newSmallEnv(t), ops, false)
	for i := range a {
		if !slices.Equal(a[i], b[i]) {
			t.Fatalf("after operation %d (%s), the parts are %v and %v", i, ops[i].name, a[i], b[i])
		}
	}
	if len(a[len(a)-1]) == 0 {
		t.Fatalf("the operations leave no part, so the check shows nothing")
	}
}

// TestAFlushComesAtTheBytesOfAFlush appends rows until the MemParts reach
// the bytes of a flush, and checks that the entry that reaches them writes
// parts, and no entry before it does.
func TestAFlushComesAtTheBytesOfAFlush(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	for i := range 100 {
		before := e.s.head.memBytes
		a := appendOf(1, "a", uint64(i)+1, testRow{time: micros(20000, int64(i)), n: int64(i), s: "x"})
		ca, err := CheckAppend(0, 1, a)
		if err != nil {
			t.Fatal(err)
		}
		e.mustApply(a)
		flushed := len(e.liveNames()) > 0
		if want := before+ca.Rows[0].size() >= e.s.lim.flushBytes; flushed != want {
			t.Fatalf("after the entry at LSN %d with %d bytes before it, a flush is %t, want %t", e.lsn, before, flushed, want)
		}
		if flushed {
			if e.s.head.memRows != 0 {
				t.Fatalf("after the flush, the MemParts hold %d rows", e.s.head.memRows)
			}
			return
		}
	}
	t.Fatalf("the rows never reached the bytes of a flush")
}

// TestADeletionOfATenantDropsItsOwnPartsAndRewritesTheOthers merges the
// rows of three tenants, where one has the rows of a tenant of its own, and
// deletes tenants. The deletion of the large tenant drops its parts with no
// tombstone. The deletion of a small tenant writes a tombstone, which hides
// its rows until a rewrite drops them, and leaves with the rewrite.
func TestADeletionOfATenantDropsItsOwnPartsAndRewritesTheOthers(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	md := newModel()
	day := int32(20000)
	apply := func(muts ...logentry.Mutation) {
		e.mustApply(muts...)
		md.apply(t, e.lsn, muts...)
	}
	seq := map[string]uint64{}
	for i := range 40 {
		tenant := "big"
		if i%4 == 0 {
			tenant = []string{"a", "b"}[i/4%2]
		}
		apply(appendOf(1, tenant, seq[tenant]+1, testRow{time: micros(day, int64(i)), n: int64(i), s: "some text"}))
		seq[tenant]++
	}
	e.checkpoint()
	e.steps()
	solo, mixed := 0, 0
	for _, p := range e.s.head.parts[dayKey{1, day}] {
		switch {
		case p.singleTenant("big"):
			solo++
		case p.TenantMin != p.TenantMax:
			mixed++
		}
	}
	if solo == 0 || mixed == 0 {
		t.Fatalf("the merge gives %d parts of the large tenant alone and %d mixed parts, want both", solo, mixed)
	}
	before := len(e.liveNames())
	apply(logentry.ColumnarDelete{TableID: 1, HasTenant: true, Tenant: "big"})
	if got := len(e.liveNames()); got != before-solo {
		t.Errorf("the deletion of the large tenant leaves %d parts of %d, want %d", got, before, before-solo)
	}
	if n := len(e.s.head.tombs[1]); n != 0 {
		t.Errorf("the deletion of the large tenant leaves %d tombstones, want 0", n)
	}
	apply(logentry.ColumnarDelete{TableID: 1, HasTenant: true, Tenant: "a"})
	if n := len(e.s.head.tombs[1]); n != 1 {
		t.Fatalf("the deletion of a small tenant leaves %d tombstones, want 1", n)
	}
	sn := e.snapshot()
	if diff := sameRows(scanAll(t, sn, 1, ScanOptions{}), md.sorted(1)); diff != "" {
		t.Errorf("before the rewrite, the table has %s", diff)
	}
	sn.Close()
	if st := e.s.Stats(); st.DeletedDataParts == 0 || !st.DeletedDataOldest.Equal(e.at) {
		t.Errorf("the stats give %d parts with deleted data, the oldest at %v, want some at %v", st.DeletedDataParts, st.DeletedDataOldest, e.at)
	}
	if e.steps() == 0 {
		t.Fatalf("no rewrite ran")
	}
	if n := len(e.s.head.tombs[1]); n != 0 {
		t.Errorf("after the rewrite, the table has %d tombstones, want 0", n)
	}
	if st := e.s.Stats(); st.DeletedDataParts != 0 {
		t.Errorf("after the rewrite, the stats give %d parts with deleted data", st.DeletedDataParts)
	}
	sn = e.snapshot()
	defer sn.Close()
	if diff := sameRows(scanAll(t, sn, 1, ScanOptions{}), md.sorted(1)); diff != "" {
		t.Errorf("after the rewrite, the table has %s", diff)
	}
}

// TestAnExpiryDropsWholePartsAndHidesTheRestOfItsDay flushes two parts of
// one day, one with an early and one with a late row, and expires the day
// up to a time between them. The part of the early rows leaves at once, the
// other part keeps its late row, and a tombstone of the expiry hides its
// early rows until a rewrite.
func TestAnExpiryDropsWholePartsAndHidesTheRestOfItsDay(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	md := newModel()
	day := int32(20000)
	apply := func(muts ...logentry.Mutation) {
		e.mustApply(muts...)
		md.apply(t, e.lsn, muts...)
	}
	apply(appendOf(1, "a", 1, testRow{time: micros(day, 10)}, testRow{time: micros(day, 20)}))
	e.checkpoint()
	apply(appendOf(1, "a", 3, testRow{time: micros(day, 15)}, testRow{time: micros(day, 50000)}))
	e.checkpoint()
	apply(appendOf(1, "a", 5, testRow{time: micros(day, 16)}))
	if n := len(e.liveNames()); n != 2 {
		t.Fatalf("the test has %d parts, want 2", n)
	}
	apply(logentry.ExpireColumnarParts{TableID: 1, Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: micros(day, 100)}}})
	if n := len(e.liveNames()); n != 1 {
		t.Errorf("after the expiry, %d parts are live, want 1", n)
	}
	if got := e.s.Stats().ExpiredParts; got != 1 {
		t.Errorf("the stats count %d expired parts, want 1", got)
	}
	sn := e.snapshot()
	if diff := sameRows(scanAll(t, sn, 1, ScanOptions{}), md.sorted(1)); diff != "" {
		t.Errorf("after the expiry, the table has %s", diff)
	}
	sn.Close()
	e.steps()
	sn = e.snapshot()
	defer sn.Close()
	if diff := sameRows(scanAll(t, sn, 1, ScanOptions{}), md.sorted(1)); diff != "" {
		t.Errorf("after the rewrite, the table has %s", diff)
	}
	if len(md.rows[1]) != 1 || len(e.s.head.tombs[1]) != 0 {
		t.Errorf("after the rewrite, the table has %d rows and %d tombstones, want 1 and 0", len(md.rows[1]), len(e.s.head.tombs[1]))
	}
}

// TestAPartLeavesTheDiskWhenNoStateNamesItAndNoSnapshotHoldsIt drops a part
// with an open snapshot, and checks that the file stays until the durable
// state of the KV Store no longer names it and the snapshot closes.
func TestAPartLeavesTheDiskWhenNoStateNamesItAndNoSnapshotHoldsIt(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	e.mustApply(appendOf(2, "", 1, testRow{time: micros(20000, 1)}))
	e.checkpoint()
	name := e.liveNames()[0]
	sn := e.snapshot()
	e.mustApply(logentry.ColumnarDelete{TableID: 2})
	onDisk := func() bool { return slices.Contains(e.files(), name) }
	if !onDisk() {
		t.Fatalf("the part left the disk before the durable state dropped it")
	}
	e.flushKV()
	if !onDisk() {
		t.Fatalf("the part left the disk while a snapshot holds it")
	}
	if got := scanAll(t, sn, 2, ScanOptions{}); len(got) != 1 {
		t.Errorf("the snapshot before the deletion reads %d rows, want 1", len(got))
	}
	sn.Close()
	if onDisk() {
		t.Errorf("the part stays on the disk after the durable state dropped it and the snapshot closed")
	}

	// With no snapshot open, a part stays until the durable state drops it,
	// also when a snapshot closes, which tries the removal.
	e.mustApply(appendOf(2, "", 2, testRow{time: micros(20000, 2)}))
	e.checkpoint()
	name = e.liveNames()[0]
	e.mustApply(logentry.ColumnarDelete{TableID: 2})
	e.snapshot().Close()
	if !onDisk() {
		t.Fatalf("the part left the disk before the durable state dropped it")
	}
	e.flushKV()
	if onDisk() {
		t.Errorf("the part stays on the disk after the durable state dropped it")
	}
}

// TestOpenRemovesTheFilesThatNoStateNames writes a flush that no durable
// state names, and opens the Store again on the durable state: the part of
// the flush leaves, and the part of the durable state stays.
func TestOpenRemovesTheFilesThatNoStateNames(t *testing.T) {
	e := newSmallEnv(t)
	e.mustApply(appendOf(2, "", 1, testRow{time: micros(20000, 1)}))
	e.checkpoint()
	kept := e.liveNames()
	e.mustApply(appendOf(2, "", 2, testRow{time: micros(20000, 2)}))
	txn := e.s.Begin(e.lsn, e.at, false)
	if err := txn.Finish(true); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	e.commit(txn)
	if err := e.s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if n := len(partFiles(e.files())); n != 2 {
		t.Fatalf("the directory holds %d parts, want 2", n)
	}
	e.reopenSmall()
	defer e.close()
	if got := partFiles(e.files()); !slices.Equal(got, kept) {
		t.Errorf("after Open, the directory holds %v, want %v", got, kept)
	}
}

// TestOpenFailsWhenANamedPartIsMissingOrCut opens the Store on a durable
// state whose part is missing, and whose part is cut: each is corrupted
// data.
func TestOpenFailsWhenANamedPartIsMissingOrCut(t *testing.T) {
	for _, damage := range []string{"missing", "cut"} {
		t.Run(damage, func(t *testing.T) {
			e := newSmallEnv(t)
			e.mustApply(appendOf(2, "", 1, testRow{time: micros(20000, 1)}))
			e.checkpoint()
			e.close()
			path := "cols/" + e.liveNames()[0]
			switch damage {
			case "missing":
				if err := e.fs.Remove(path); err != nil {
					t.Fatal(err)
				}
			case "cut":
				f, err := e.fs.OpenReadWrite(path)
				if err != nil {
					t.Fatal(err)
				}
				info, _ := f.Stat()
				if err := f.Truncate(info.Size() - 1); err != nil {
					t.Fatal(err)
				}
				_ = f.Close()
			}
			_, err := Open(e.fs, "cols", e.durable, Options{Pool: e.pool})
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Errorf("Open = %v, want corrupted data", err)
			}
		})
	}
}

// TestACorruptedChunkStopsTheReadAndTheStore flips a byte of a chunk of a
// part, and checks that a scan fails with corrupted data, gives no row of
// the part, breaks the Store, and calls OnBroken.
func TestACorruptedChunkStopsTheReadAndTheStore(t *testing.T) {
	e := newSmallEnv(t)
	var broken []error
	e.close()
	s, err := Open(e.fs, "cols", e.durable, Options{Pool: e.pool, OnBroken: func(err error) { broken = append(broken, err) }})
	if err != nil {
		t.Fatal(err)
	}
	e.s = s
	e.s.lim = smallLimits()
	e.mustApply(appendOf(2, "", 1, testRow{time: micros(20000, 1), s: "a value"}, testRow{time: micros(20000, 2), s: "another"}))
	e.checkpoint()
	f, err := e.fs.OpenReadWrite("cols/" + e.liveNames()[0])
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 1)
	at := int64(headerSize(len(testColumns)) + 2)
	if _, err := f.ReadAt(b, at); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b, at); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	sn := e.snapshot()
	defer sn.Close()
	n := 0
	err = sn.Scan(2, ScanOptions{}, func(Row) error { n++; return nil })
	if !errors.Is(err, diskerr.ErrDataCorrupted) || n != 0 {
		t.Errorf("Scan = %v with %d rows, want corrupted data and no row", err, n)
	}
	if len(broken) != 1 || !errors.Is(broken[0], diskerr.ErrDataCorrupted) {
		t.Errorf("OnBroken got %v, want one call with corrupted data", broken)
	}
	e.mustApply(appendOf(2, "", 3, testRow{time: micros(20000, 3)}))
	txn := e.s.Begin(e.lsn, e.at, false)
	if err := txn.Finish(true); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Errorf("a flush of the broken Store = %v, want the error that broke it", err)
	}
}

// TestAppendsStallAtTheUnmergedPartsOfADay flushes parts of one day until
// the Store reports the stall, and checks that a merge ends it.
func TestAppendsStallAtTheUnmergedPartsOfADay(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	e.s.lim.mergeParts = 100
	for i := range e.s.lim.stallParts {
		if stalled, _ := e.s.Stalled(); stalled {
			t.Fatalf("the Store stalls at %d parts, before %d", i, e.s.lim.stallParts)
		}
		_, changed := e.s.Stalled()
		e.mustApply(appendOf(1, "a", uint64(i)+1, testRow{time: micros(20000, int64(i))}))
		e.checkpoint()
		select {
		case <-changed:
		default:
			t.Fatalf("the number of unmerged parts changed with no signal")
		}
	}
	stalled, changed := e.s.Stalled()
	if !stalled {
		t.Fatalf("the Store does not stall at %d unmerged parts", e.s.lim.stallParts)
	}
	st, err := e.s.Plan(e.lsn)
	if err != nil || st == nil || !st.Urgent {
		t.Fatalf("Plan = %v, %v, want an urgent merge", st, err)
	}
	st.Release()
	e.steps()
	if stalled, _ := e.s.Stalled(); stalled {
		t.Errorf("the Store stalls after the merge")
	}
	select {
	case <-changed:
	default:
		t.Errorf("the merge ended the stall with no signal")
	}
}

// TestThePoolMakesAppendsWaitAtItsMemory fills the memory of the MemParts
// of a Store to the limit of its Pool, and checks that WaitRoom waits, with
// no flush, until an entry of the Store reaches the bytes of its own flush,
// which frees the memory.
func TestThePoolMakesAppendsWaitAtItsMemory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newSmallEnv(t)
		defer e.close()
		e.mustApply(appendOf(2, "", 1, testRow{time: micros(20000, 1)}))
		e.pool.memLimit = e.pool.Stats().MemoryBytes
		done := make(chan error)
		go func() { done <- e.pool.WaitRoom(t.Context()) }()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("WaitRoom returned %v at the limit", err)
		default:
		}
		if n := e.s.Stats().Parts; n != 0 {
			t.Fatalf("the wait at the limit flushed %d parts", n)
		}
		<-clock.NewTimer(clock.Real{}, time.Second).C()
		e.mustApply(appendOf(2, "", 2, testRow{time: micros(20000, 2), s: string(make([]byte, 3000))}))
		if err := <-done; err != nil {
			t.Fatalf("WaitRoom: %v", err)
		}
		if n := e.s.Stats().Parts; n != 1 {
			t.Errorf("the entry at the bytes of a flush wrote %d parts, want 1", n)
		}
		if got := e.pool.Stats().WriteStall; got != time.Second {
			t.Errorf("the stall is %v, want 1s", got)
		}
	})
}

// TestAppendsOfATableMustAgree checks that the Store refuses an append to a
// table whose MemPart has another tenant column or another kind of a
// column.
func TestAppendsOfATableMustAgree(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	e.mustApply(appendOf(1, "a", 1, testRow{time: micros(20000, 1)}))
	if err := e.apply(appendOf(1, "", 2, testRow{time: micros(20000, 2)})); err == nil {
		t.Errorf("the Store took an append with no tenant to a table with a tenant column")
	}
	other := appendOf(1, "a", 2, testRow{time: micros(20000, 2), null: true})
	other.Columns = slices.Clone(other.Columns)
	other.Columns[1].Kind = kindUint64
	if err := e.apply(other); err == nil {
		t.Errorf("the Store took an append with another kind of a column")
	}
}

// TestAScanSkipsRowGroupsByTheirZoneMapsAndFilters reads a part with an
// equality on an indexed column and on a column with a zone map, and checks
// that the scan decodes only the row groups that can hold the values, and
// returns the same rows as a scan with no hint.
func TestAScanSkipsRowGroupsByTheirZoneMapsAndFilters(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	var rows []testRow
	for i := range 16 {
		rows = append(rows, testRow{time: micros(20000, int64(i)), n: int64(i), s: "v", uuidID: byte(i / 4)})
	}
	e.mustApply(appendOf(2, "", 1, rows...))
	e.checkpoint()
	sn := e.snapshot()
	defer sn.Close()
	u := make([]byte, 16)
	u[15] = 2
	for _, eq := range []EqualFilter{
		{Column: 6, Payloads: [][]byte{u}},
		{Column: 2, Payloads: [][]byte{appendVarint(9)}},
	} {
		src := newPartSource(sn, e.s.head.parts[dayKey{2, 20000}][0], &ScanOptions{Equal: []EqualFilter{eq}}, nil, nil, nil, nil, nil, nil)
		read := 0
		for {
			_, ready, ok := src.head()
			if !ok {
				break
			}
			if ready {
				src.rows = nil
				continue
			}
			opened := src.m != nil
			if err := src.fill(); err != nil {
				t.Fatal(err)
			}
			if opened {
				read++
			}
		}
		src.close()
		if read != 1 {
			t.Errorf("the scan with an equality on column %d reads %d of 4 row groups, want 1", eq.Column, read)
		}
	}
}

// appendVarint returns the canonical payload of the INT64 v.
func appendVarint(v int64) []byte { return timePayload(v) }

// TestASnapshotAroundTheWriteOfAnEntryReadsOneState applies entries that
// append, delete, expire, change the columns, and flush, and takes
// snapshots at the two points
// around the write of the batch of each entry: the version before the
// write with the view of the KV Store before it, and the same version with
// the view after it. The first reads the state before the entry, and the
// second the state after it, as a reader that takes its view and its
// version under the lock of the owner can see them.
func TestASnapshotAroundTheWriteOfAnEntryReadsOneState(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	md := newModel()
	day := int32(20000)
	five := int64(5)
	entries := [][]logentry.Mutation{
		{appendOf(1, "a", 1, testRow{time: micros(day, 1), s: "dropped"}, testRow{time: micros(day, 2)})},
		{appendOf(1, "b", 1, testRow{time: micros(day, 3), s: "dropped"})},
		{alterOf(1, []uint32{3}, map[uint32]bool{6: true}, int64Column(8, &five))},
		{alterOf(1, []uint32{3, 4}, map[uint32]bool{6: true}, int64Column(8, &five), logentry.ColumnarAlterColumn{ColumnID: 9, Kind: kindString, HasOriginDefault: true, OriginDefault: nil})},
		{logentry.ColumnarDelete{TableID: 1, HasTenant: true, Tenant: "a"}, appendOf(1, "a", 3, testRow{time: micros(day, 4)})},
		{logentry.ExpireColumnarParts{TableID: 1, Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: micros(day, 3)}}}},
		{appendOf(1, "c", 1, testRow{time: micros(day, 5), s: string(make([]byte, 3000))})},
		{logentry.ColumnarDelete{TableID: 1}},
	}
	for _, muts := range entries {
		before := md.sorted(1)
		e.lsn++
		md.apply(t, e.lsn, muts...)
		after := md.sorted(1)
		txn := e.s.Begin(e.lsn, e.at, false)
		for i, m := range muts {
			switch m := m.(type) {
			case logentry.ColumnarAppend:
				a, err := CheckAppend(i, len(muts), m)
				if err != nil {
					t.Fatal(err)
				}
				txn.Append(a)
			case logentry.ColumnarDelete:
				txn.Delete(m)
			case logentry.ExpireColumnarParts:
				txn.Expire(m)
			case logentry.ColumnarAlterTable:
				txn.Alter(m)
			}
		}
		if err := txn.Finish(false); err != nil {
			t.Fatal(err)
		}
		txn.PublishBefore()
		check := func(kv *memKV, lsn uint64, want []Row, when string) {
			sn, err := e.s.Snapshot(kv, lsn)
			if err != nil {
				t.Fatal(err)
			}
			defer sn.Close()
			if diff := sameRows(scanAll(t, sn, 1, ScanOptions{}), want); diff != "" {
				t.Fatalf("at LSN %d, a snapshot %s the write has %s", e.lsn, when, diff)
			}
		}
		check(e.kv.clone(), e.lsn-1, before, "before")
		txn.Write(e.kv)
		e.batch++
		check(e.kv.clone(), e.lsn, after, "after")
		txn.PublishAfter(e.batch)
		check(e.kv.clone(), e.lsn, after, "after the version after")
	}
	if e.s.Stats().Parts != 0 || len(md.rows[1]) != 0 {
		t.Fatalf("the entries leave rows, so the last check showed nothing")
	}
}

// TestAStepThatFailsToCommitKeepsAFileThatAnEntryRemoved plans a rewrite of
// a part that holds no row of the tombstone of its plan, so its output has
// the rows, the bytes, and the name of its input. An entry then drops the
// input, with a snapshot of the state before it open, so the commit of the
// step finds its input gone and drops its output. The file stays on the
// disk while the durable state names it and the snapshot reads it, and a
// start on the durable state finds it. It leaves when neither holds it.
func TestAStepThatFailsToCommitKeepsAFileThatAnEntryRemoved(t *testing.T) {
	e := newSmallEnv(t)
	day := int32(20000)
	e.mustApply(
		appendOf(1, "a", 1, testRow{time: micros(day, 1), s: "x"}, testRow{time: micros(day, 2), s: "y"}),
		appendOf(1, "c", 1, testRow{time: micros(day, 3), s: "x"}, testRow{time: micros(day, 4), s: "y"}),
	)
	e.checkpoint()
	name := e.liveNames()[0]
	e.mustApply(logentry.ColumnarDelete{TableID: 1, HasTenant: true, Tenant: "b"})
	e.checkpoint()
	st, err := e.s.Plan(e.lsn)
	if err != nil || st == nil {
		t.Fatalf("Plan = %v, %v, want a rewrite", st, err)
	}
	if err := st.Run(); err != nil {
		t.Fatal(err)
	}
	if len(st.outputs) != 1 || st.outputs[0].Name() != name {
		t.Fatalf("the rewrite writes %v, want one part with the name %s of its input", st.outputs, name)
	}
	old := e.snapshot()
	e.mustApply(logentry.ColumnarDelete{TableID: 1})
	if ok, err := e.s.Commit(st, e.kv); err != nil || ok {
		t.Fatalf("Commit = %t, %v, want a commit that drops its outputs", ok, err)
	}
	st.Release()
	onDisk := func() bool { return slices.Contains(e.files(), name) }
	if !onDisk() {
		t.Fatalf("the file left the disk while the durable state names it and a snapshot reads it")
	}
	if got := scanAll(t, old, 1, ScanOptions{}); len(got) != 4 {
		t.Errorf("the snapshot before the deletion reads %d rows, want 4", len(got))
	}
	old.Close()
	if !onDisk() {
		t.Fatalf("the file left the disk while the durable state names it")
	}
	e.reopenSmall()
	if !onDisk() {
		t.Fatalf("a start on the durable state removed the part that it names")
	}
	e.mustApply(logentry.ColumnarDelete{TableID: 1})
	e.flushKV()
	if onDisk() {
		t.Errorf("the file stays on the disk after no state and no snapshot holds it")
	}
	e.close()
}

// TestTwoExpiriesOfATableInOneEntryHideTheRowsOfBoth applies one entry with
// two expiries of one table, of two days and of one day twice, each with a
// part that keeps a later row. The tombstone of the entry hides the rows
// that each expiry deletes, until a rewrite drops them.
func TestTwoExpiriesOfATableInOneEntryHideTheRowsOfBoth(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	md := newModel()
	apply := func(muts ...logentry.Mutation) {
		e.mustApply(muts...)
		md.apply(t, e.lsn, muts...)
	}
	a, b := int32(20000), int32(20001)
	apply(appendOf(1, "a", 1, testRow{time: micros(a, 10)}, testRow{time: micros(a, 20)}, testRow{time: micros(a, 50000)}))
	apply(appendOf(1, "a", 4, testRow{time: micros(b, 10)}, testRow{time: micros(b, 50000)}))
	e.checkpoint()
	expire := func(day int32, sec int64) logentry.ExpireColumnarParts {
		return logentry.ExpireColumnarParts{TableID: 1, Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: micros(day, sec)}}}
	}
	apply(expire(a, 15), expire(b, 100), expire(a, 30))
	check := func(when string) {
		sn := e.snapshot()
		defer sn.Close()
		if diff := sameRows(scanAll(t, sn, 1, ScanOptions{}), md.sorted(1)); diff != "" {
			t.Errorf("%s, the table has %s", when, diff)
		}
	}
	check("after the expiries")
	e.checkpoint()
	e.reopenSmall()
	check("after a start")
	e.steps()
	check("after the rewrites")
	if len(md.rows[1]) != 2 || len(e.s.head.tombs[1]) != 0 {
		t.Errorf("after the rewrites, the table has %d rows and %d tombstones, want 2 and 0", len(md.rows[1]), len(e.s.head.tombs[1]))
	}
}

// TestAStoreReadsTheRowsOfTheEntriesAcrossChangesOfTheColumns runs the
// random operations with changes of the columns of the tables, and checks
// after each one that a snapshot reads the rows that the entries define: a
// row from before a column holds the value of the rows from before it, a
// NULL that an append wrote stays NULL, and a dropped column has no value.
// Snapshots that stay open across the later changes, flushes, merges, and
// rewrites read the same rows at the end (CL-2). After the last steps, no
// tombstone of a drop is left, and no part holds a dropped column.
func TestAStoreReadsTheRowsOfTheEntriesAcrossChangesOfTheColumns(t *testing.T) {
	for seed := range uint64(8) {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			e := newSmallEnv(t)
			defer func() { e.close() }()
			run(t, e, randomOps(rand.New(rand.NewPCG(seed, 9)), 200, true), true)
			e.checkpoint()
			e.steps()
			e.checkpoint()
			for table, tombs := range e.s.head.tombs {
				for _, tb := range tombs {
					if len(tb.Columns) > 0 {
						t.Errorf("after the steps, the table %d keeps the tombstone of the drop of the columns %v at LSN %d", table, tb.Columns, tb.LSN)
					}
				}
			}
			if got, want := partFiles(e.files()), e.liveNames(); !slices.Equal(got, want) {
				t.Errorf("the directory holds the parts %v, and the KV Store names %v", got, want)
			}
		})
	}
}

// TestTheSameEntriesGiveTheSamePartsAcrossChangesOfTheColumns runs the same
// operations with changes of the columns on two Stores, and checks that
// their live parts have the same names after each operation (CL-3).
func TestTheSameEntriesGiveTheSamePartsAcrossChangesOfTheColumns(t *testing.T) {
	ops := randomOps(rand.New(rand.NewPCG(13, 5)), 250, true)
	a := run(t, newSmallEnv(t), ops, false)
	b := run(t, newSmallEnv(t), ops, false)
	for i := range a {
		if !slices.Equal(a[i], b[i]) {
			t.Fatalf("after operation %d (%s), the parts are %v and %v", i, ops[i].name, a[i], b[i])
		}
	}
	if len(a[len(a)-1]) == 0 {
		t.Fatalf("the operations leave no part, so the check shows nothing")
	}
}

// TestPublishAfterUnlinksWhenAfterFlushArrivesFirst forces AfterFlush(batch) to
// run before PublishAfter(batch) and checks that dropped part files do not leak
// on disk when the Store becomes idle.
func TestPublishAfterUnlinksWhenAfterFlushArrivesFirst(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	e.mustApply(appendOf(2, "", 1, testRow{time: micros(20000, 1)}))
	e.checkpoint()
	if got := partFiles(e.files()); len(got) != 1 {
		t.Fatalf("part files before delete = %v, want 1", got)
	}

	e.lsn++
	e.at = e.at.Add(time.Second)
	txn := e.s.Begin(e.lsn, e.at, false)
	txn.Delete(logentry.ColumnarDelete{TableID: 2})
	if err := txn.Finish(false); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	txn.PublishBefore()
	txn.Write(e.kv)
	e.batch++

	// Simulate an automatic KV flush completing before PublishAfter runs.
	e.flushKV()

	txn.PublishAfter(e.batch)

	if got := partFiles(e.files()); len(got) != 0 {
		t.Errorf("part files left on disk after PublishAfter = %v, want none", got)
	}
	e.s.mu.Lock()
	pending := len(e.s.pending)
	e.s.mu.Unlock()
	if pending != 0 {
		t.Errorf("pending removals left after PublishAfter = %d, want 0", pending)
	}
}

// TestUnreserveUnlinksPendingPartWhenLastReservationEnds checks that releasing
// the final reservation on a pending dropped part unlinks it immediately when
// durable already covers its batch.
func TestUnreserveUnlinksPendingPartWhenLastReservationEnds(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	e.mustApply(appendOf(2, "", 1, testRow{time: micros(20000, 1)}))
	e.checkpoint()
	parts := e.s.head.parts[dayKey{2, 20000}]
	if len(parts) != 1 {
		t.Fatalf("live parts = %d, want 1", len(parts))
	}
	p := parts[0]

	// Hold a reservation while the part is dropped and flushed.
	e.s.mu.Lock()
	e.s.reserved[p.Name()]++
	e.s.mu.Unlock()

	e.mustApply(logentry.ColumnarDelete{TableID: 2})
	e.flushKV()
	if got := partFiles(e.files()); len(got) != 1 {
		t.Fatalf("part files while reserved = %v, want 1", got)
	}

	e.s.unreserve([]PartInfo{p})
	if got := partFiles(e.files()); len(got) != 0 {
		t.Errorf("part files left on disk after unreserve = %v, want none", got)
	}
	e.s.mu.Lock()
	pending := len(e.s.pending)
	e.s.mu.Unlock()
	if pending != 0 {
		t.Errorf("pending removals left after unreserve = %d, want 0", pending)
	}
}
