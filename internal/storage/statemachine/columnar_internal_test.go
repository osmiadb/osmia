package statemachine

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// The table of the internal tests of the projection: a table with the
// tenant type 100, whose rows have one INT64 column.
const (
	itTable = 9
	itType  = 100
)

// itMachine is a Machine of the internal tests of the projection, and the
// leader time of its next entry.
type itMachine struct {
	t  *testing.T
	m  *Machine
	at time.Time
}

// newItMachine opens a Machine with the definition of the table, and closes
// it at the end of the test.
func newItMachine(t *testing.T) *itMachine {
	t.Helper()
	it := openItMachine(t, vfs.NewMem())
	t.Cleanup(func() {
		if err := it.m.Close(); err != nil {
			t.Error(err)
		}
	})
	return it
}

// openItMachine opens a Machine on fsys with the definition of the table.
// The test closes it.
func openItMachine(t *testing.T, fsys vfs.FS) *itMachine {
	t.Helper()
	m, err := Open(fsys, "state", Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}})
	if err != nil {
		t.Fatal(err)
	}
	it := &itMachine{t: t, m: m, at: time.UnixMicro(1_700_000_000_000_000)}
	desc, err := proto.Marshal(&internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: &internalv1.TableDescriptor{TenantTypeId: itType}}})
	if err != nil {
		t.Fatal(err)
	}
	it.apply(logentry.TablePut{Key: keyspace.DescriptorKey(itTable), Value: desc})
	return it
}

// apply applies one entry with the mutations.
func (it *itMachine) apply(muts ...logentry.Mutation) {
	it.t.Helper()
	it.at = it.at.Add(time.Second)
	data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(it.at), Mutations: muts})
	if err != nil {
		it.t.Fatal(err)
	}
	if err := it.m.Apply(it.m.AppliedLSN()+1, data); err != nil {
		it.t.Fatal(err)
	}
}

var itTenant = keyspace.ForTenant(itType, "a")

// itRowKey returns the key of the row pk, and itMapKey the key of the row
// ID map of rowID.
func itRowKey(t *testing.T, pk string) []byte {
	t.Helper()
	prefix, err := tablekey.TableRowPrefix(itTable, itTenant)
	if err != nil {
		t.Fatal(err)
	}
	return append(prefix, pk...)
}

func itMapKey(t *testing.T, rowID uint64) []byte {
	t.Helper()
	key, err := tablekey.RowIdMapKey(itTable, itTenant, ids.RowID(rowID))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// itValue returns the value of a row with the Row ID and the value v.
func itValue(rowID uint64, v int64) []byte {
	return binary.BigEndian.AppendUint64(binary.AppendUvarint([]byte{0}, rowID), uint64(v))
}

// itInsert returns the mutations of an insert of the row pk with rowID.
func itInsert(t *testing.T, pk string, rowID uint64, v int64) []logentry.Mutation {
	return []logentry.Mutation{logentry.TablePut{Key: itMapKey(t, rowID), Value: []byte(pk)}, logentry.TablePut{Key: itRowKey(t, pk), Value: itValue(rowID, v)}}
}

// seal seals the rows of the tenant up to the Row ID upTo.
func (it *itMachine) seal(upTo uint64) {
	it.t.Helper()
	if ok, err := it.m.TrackProjection(itTable, itType); err != nil || !ok {
		it.t.Fatalf("TrackProjection = %t, %v, want the table tracked", ok, err)
	}
	v, err := it.m.Views().View()
	if err != nil {
		it.t.Fatal(err)
	}
	b, err := v.BuildSeal(itTable, itType, []SealTarget{{Tenant: itTenant, RowID: ids.RowID(upTo)}}, []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}, func(r *colpart.Row, _, value []byte) (bool, error) {
		r.KVBytes = uint32(len(value))
		r.Values = append(r.Values[:0], colpart.Value{Int64: int64(binary.BigEndian.Uint64(value[len(value)-8:]))})
		return true, nil
	})
	if err == nil {
		_, err = it.m.InstallProjection(b)
	}
	err = errors.Join(err, v.Close())
	if err != nil {
		it.t.Fatal(err)
	}
}

// countingReader counts the reads of the keys of rows, and of all keys.
type countingReader struct {
	kv.Reader
	rowGets, gets int
}

func (r *countingReader) Get(key []byte) ([]byte, bool, error) {
	r.gets++
	if kind, _, ok := keyspace.GroupID(key); ok && kind == keys.TableRow {
		r.rowGets++
	}
	return r.Reader.Get(key)
}

// marksOf runs the mutations of one entry at the next LSN through the
// changes of the projection, as Apply does, with a reader that counts its
// reads, and returns the reader and the Row IDs that the entry marks.
func (it *itMachine) marksOf(muts ...logentry.Mutation) (*countingReader, []uint64) {
	it.t.Helper()
	// The changes count the marks in the manifest records in memory: the
	// entry runs through them again in Apply, so they go back after.
	t := it.m.col.tables[itTable]
	saved := map[*colPart]colPart{}
	for _, p := range t.parts {
		saved[p] = colPart{meta: proto.Clone(p.meta).(*internalv1.ColumnarPartMeta), oldestMark: p.oldestMark}
	}
	defer func() {
		for p, s := range saved {
			p.meta, p.oldestMark = s.meta, s.oldestMark
		}
	}()
	before := it.marked()
	r := &countingReader{Reader: it.m.tables}
	x := it.m.col.beginTx(r, it.m.applied+1, ids.EpochMicros(it.at.Add(time.Second).UnixMicro()))
	for _, mut := range muts {
		var err error
		switch mut := mut.(type) {
		case logentry.TablePut:
			err = x.write(mut.Key, mut.Value)
		case logentry.TableDelete:
			err = x.write(mut.Key, nil)
		default:
			err = fmt.Errorf("the mutation %T is not a write of a key", mut)
		}
		if err != nil {
			it.t.Fatal(err)
		}
	}
	var out []uint64
	for _, key := range slices.Sorted(maps.Keys(x.marks)) {
		_, _, chunkID, err := tablekey.DecodeColumnarMarkKey([]byte(key), itType)
		if err != nil {
			it.t.Fatal(err)
		}
		x.marks[key].chunk.ForEach(func(off uint16) bool {
			if id := uint64(tablekey.BitmapRowID(chunkID, off)); !slices.Contains(before, id) {
				out = append(out, id)
			}
			return true
		})
	}
	slices.Sort(out)
	return r, out
}

// marked returns the marked Row IDs of the tenant.
func (it *itMachine) marked() []uint64 {
	it.t.Helper()
	v, err := it.m.Views().View()
	if err != nil {
		it.t.Fatal(err)
	}
	defer func() {
		if err := v.Close(); err != nil {
			it.t.Error(err)
		}
	}()
	marks, err := v.ColumnarMarks(itTable, itTenant)
	if err != nil {
		it.t.Fatal(err)
	}
	return slices.Collect(marks.All())
}

// TestApplyReadsNoRowToMarkTheProjection writes rows of a sealed table, and
// checks that the changes of the projection of each entry read no key of a
// row: an insert of the hot tail reads no key at all, and an update, a
// delete, a change of the primary key, and a late insert of a sealed Row ID
// mark the Row ID that the row ID map or the value of the row names.
func TestApplyReadsNoRowToMarkTheProjection(t *testing.T) {
	it := newItMachine(t)
	var muts []logentry.Mutation
	for i := range 40 {
		if i == 9 {
			// The Row ID 10 comes late.
			continue
		}
		muts = append(muts, itInsert(t, fmt.Sprintf("r%02d", i), uint64(i+1), int64(i))...)
	}
	it.apply(muts...)
	it.seal(40)

	cases := []struct {
		name  string
		muts  []logentry.Mutation
		marks []uint64
		// noRead is true when the entry reads no key at all.
		noRead bool
	}{
		{"an insert of the hot tail", itInsert(t, "hot", 41, 1), nil, true},
		{"an update of the hot tail", []logentry.Mutation{logentry.TablePut{Key: itRowKey(t, "hot"), Value: itValue(41, 2)}}, nil, true},
		{"a delete of the hot tail", []logentry.Mutation{logentry.TableDelete{Key: itRowKey(t, "hot")}, logentry.TableDelete{Key: itMapKey(t, 41)}}, nil, true},
		{"an update of a sealed row", []logentry.Mutation{logentry.TablePut{Key: itRowKey(t, "r03"), Value: itValue(4, 7)}}, []uint64{4}, false},
		{"a delete of a sealed row", []logentry.Mutation{logentry.TableDelete{Key: itRowKey(t, "r05")}, logentry.TableDelete{Key: itMapKey(t, 6)}}, []uint64{6}, false},
		{"a change of the primary key of a sealed row", []logentry.Mutation{logentry.TableDelete{Key: itRowKey(t, "r07")}, logentry.TablePut{Key: itMapKey(t, 8), Value: []byte("moved")}, logentry.TablePut{Key: itRowKey(t, "moved"), Value: itValue(8, 7)}}, []uint64{8}, false},
		{"a late insert of a sealed Row ID", itInsert(t, "late", 10, 9), []uint64{10}, false},
	}
	for _, c := range cases {
		r, marks := it.marksOf(c.muts...)
		if r.rowGets != 0 {
			t.Errorf("%s: the changes of the projection read %d keys of rows, want none", c.name, r.rowGets)
		}
		if c.noRead && r.gets != 0 {
			t.Errorf("%s: the changes of the projection read %d keys, want none", c.name, r.gets)
		}
		if !slices.Equal(marks, c.marks) {
			t.Errorf("%s: the entry marks the Row IDs %v, want %v", c.name, marks, c.marks)
		}
		it.apply(c.muts...)
	}
	if got := it.marked(); !slices.Equal(got, []uint64{4, 6, 8, 10}) {
		t.Errorf("after the entries the state marks the Row IDs %v, want [4 6 8 10]", got)
	}
	var counted uint64
	for _, p := range it.m.ColumnarParts() {
		counted += p.Meta.GetMarkedRows()
	}
	if counted != 4 {
		t.Errorf("the file counts %d marked rows, want 4: the claim of the file holds the late Row ID", counted)
	}
}

var itOther = keyspace.ForTenant(itType, "b")

// touchChunks returns the mutations of the row ID map of the tenant tn that
// write n chunks of Row IDs, one Row ID of each from the chunk first.
func touchChunks(t *testing.T, tn keyspace.Tenant, first uint64, n int) []logentry.Mutation {
	t.Helper()
	var muts []logentry.Mutation
	for i := range uint64(n) {
		key, err := tablekey.RowIdMapKey(itTable, tn, tablekey.BitmapRowID(ids.ChunkID(first+i), 1))
		if err != nil {
			t.Fatal(err)
		}
		muts = append(muts, logentry.TablePut{Key: key, Value: []byte("pk")})
	}
	return muts
}

// itFill fills a row of a build from the value of its row.
func itFill(r *colpart.Row, _, value []byte) (bool, error) {
	r.KVBytes = uint32(len(value))
	r.Values = append(r.Values[:0], colpart.Value{Int64: int64(binary.BigEndian.Uint64(value[len(value)-8:]))})
	return true, nil
}

// TestTheChangedChunksStayBounded writes, after a seal, the rows of more
// chunks than the record of the written chunks holds, with no install
// after them: the record never holds more than maxChangedChunks chunks, and
// tracks the writes from a later entry instead.
func TestTheChangedChunksStayBounded(t *testing.T) {
	it := newItMachine(t)
	var muts []logentry.Mutation
	for i := range 40 {
		muts = append(muts, itInsert(t, fmt.Sprintf("r%02d", i), uint64(i+1), int64(i))...)
	}
	it.apply(muts...)
	it.seal(40)
	tbl := it.m.col.tables[itTable]
	since := tbl.since
	const perEntry = 1000
	for k := range uint64(3 * maxChangedChunks / perEntry) {
		it.apply(touchChunks(t, itOther, 1+k*perEntry, perEntry)...)
		if n := len(tbl.changed); n > maxChangedChunks {
			t.Fatalf("after %d entries the record holds %d chunks, want at most %d", k+1, n, maxChangedChunks)
		}
	}
	if tbl.since <= since {
		t.Fatalf("after the writes of %d chunks the table is tracked from LSN %d, want after LSN %d", 3*maxChangedChunks, tbl.since, since)
	}
}

// TestAPurgeForgetsTheChangedChunksOfTheTenant writes rows of two tenants of
// a sealed table and purges one: the record of the written chunks keeps
// only the chunks of the other tenant.
func TestAPurgeForgetsTheChangedChunksOfTheTenant(t *testing.T) {
	it := newItMachine(t)
	it.apply(itInsert(t, "r00", 1, 0)...)
	it.seal(1)
	it.apply(append(touchChunks(t, itOther, 1, 50), touchChunks(t, itTenant, 1, 5)...)...)
	tbl := it.m.col.tables[itTable]
	other, err := tbl.encTenant(itOther)
	if err != nil {
		t.Fatal(err)
	}
	count := func() (int, int) {
		var a, b int
		for ref := range tbl.changed {
			if ref.enc == other {
				b++
			} else {
				a++
			}
		}
		return a, b
	}
	if a, b := count(); a != 5 || b != 50 {
		t.Fatalf("before the purge the record holds %d and %d chunks of the tenants, want 5 and 50", a, b)
	}
	rows, err := tablekey.TableRowSpan(itTable, itOther.Scope())
	if err != nil {
		t.Fatal(err)
	}
	it.apply(logentry.TableDeleteRange{Lower: rows.Start, Upper: rows.End})
	if a, b := count(); a != 5 || b != 0 {
		t.Fatalf("after the purge the record holds %d and %d chunks of the tenants, want 5 and none of the purged tenant", a, b)
	}
}

// TestAnInstallAfterAFullRecordReadsEachRow changes a row after the View of
// a seal and after the View of a rewrite, and then writes more chunks than
// the record of the written chunks holds, which forgets the change: the
// install still finds the row that changed, marks it for a seal, and keeps
// its mark for a rewrite.
func TestAnInstallAfterAFullRecordReadsEachRow(t *testing.T) {
	setup := func(t *testing.T) *itMachine {
		it := newItMachine(t)
		var muts []logentry.Mutation
		for i := range 40 {
			muts = append(muts, itInsert(t, fmt.Sprintf("r%02d", i), uint64(i+1), int64(i))...)
		}
		it.apply(muts...)
		return it
	}
	cols := []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}
	install := func(t *testing.T, it *itMachine, v *View, b *ProjectionBuild, err error) {
		t.Helper()
		if err == nil {
			// A row of a sealed chunk changes, and then the writes of
			// other chunks fill the record.
			it.apply(logentry.TablePut{Key: itRowKey(t, "r03"), Value: itValue(4, 99)})
			it.apply(touchChunks(t, itOther, 1, maxChangedChunks+1)...)
			if since := it.m.col.tables[itTable].since; since <= v.LSN() {
				t.Fatalf("the table is tracked from LSN %d, want after the View at LSN %d", since, v.LSN())
			}
			_, err = it.m.InstallProjection(b)
		}
		err = errors.Join(err, v.Close())
		if err != nil {
			t.Fatal(err)
		}
		if got := it.marked(); !slices.Equal(got, []uint64{4}) {
			t.Fatalf("after the install the state marks the Row IDs %v, want [4]: the row changed after the View", got)
		}
	}
	t.Run("seal", func(t *testing.T) {
		it := setup(t)
		if ok, err := it.m.TrackProjection(itTable, itType); err != nil || !ok {
			t.Fatalf("TrackProjection = %t, %v", ok, err)
		}
		v, err := it.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		b, err := v.BuildSeal(itTable, itType, []SealTarget{{Tenant: itTenant, RowID: 40}}, cols, itFill)
		install(t, it, v, b, err)
	})
	t.Run("rewrite", func(t *testing.T) {
		it := setup(t)
		it.seal(40)
		it.apply(logentry.TablePut{Key: itRowKey(t, "r03"), Value: itValue(4, 50)})
		v, err := it.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		b, err := v.BuildRewrite(itTable, itType, it.m.ColumnarParts()[0].Hash, cols, itFill)
		install(t, it, v, b, err)
	})
}

// TestTrackingADroppedTableKeepsNothing tracks the projection of a table
// whose definition an entry deleted: the Machine keeps no projection of it.
func TestTrackingADroppedTableKeepsNothing(t *testing.T) {
	it := newItMachine(t)
	it.apply(logentry.TableDelete{Key: keyspace.DescriptorKey(itTable)})
	ok, err := it.m.TrackProjection(itTable, itType)
	if err != nil || ok {
		t.Fatalf("TrackProjection of a dropped table = %t, %v, want false", ok, err)
	}
	if tbl := it.m.col.tables[itTable]; tbl != nil {
		t.Fatal("the Machine keeps a projection of a dropped table")
	}
}

// TestDropTableDeletesEveryColumnarCopyKind checks that dropTable deletes a
// span covering every table key kind classified as ContentColumnarCopy for the
// dropped table, without touching adjacent tables.
func TestDropTableDeletesEveryColumnarCopyKind(t *testing.T) {
	it := newItMachine(t)
	it.apply(itInsert(t, "r00", 1, 0)...)
	it.seal(1)
	tbl := it.m.col.tables[itTable]
	if tbl == nil {
		t.Fatal("table is not tracked")
	}
	x := it.m.col.beginTx(it.m.tables, it.m.applied+1, ids.EpochMicros(it.at.Add(time.Second).UnixMicro()))
	x.dropTable(tbl)

	var checked int
	for _, k := range keys.Kinds() {
		if !tablekey.IsColumnarCopyKind(k) {
			continue
		}
		checked++
		// itTable (9) and itTable+1 (10) each encode as one byte.
		sample := append(k.Tag(), byte(itTable))
		other := append(k.Tag(), byte(itTable+1))
		if !slices.ContainsFunc(x.deletes, func(sp keyspace.Span) bool { return sp.Contains(sample) }) {
			t.Errorf("dropTable deletes %v do not cover %s key %x of table %d", x.deletes, k.Name(), sample, itTable)
		}
		if slices.ContainsFunc(x.deletes, func(sp keyspace.Span) bool { return sp.Contains(other) }) {
			t.Errorf("dropTable deletes %v unexpectedly cover %s key %x of table %d", x.deletes, k.Name(), other, itTable+1)
		}
	}
	if checked == 0 {
		t.Fatal("no columnar copy kinds found")
	}
}
