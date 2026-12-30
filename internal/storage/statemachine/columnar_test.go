package statemachine_test

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The table of the tests of the Columnar Store: a table with a tenant
// column of the tenant type colType, whose rows have one INT64 column with
// the ID 1.
const (
	colTable = 7
	colType  = 100
)

// colCols are the columns of the files of the tests.
var colCols = []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}

// colModel is the rows of the table of the tests, by tenant and by primary
// key, and the highest Row ID that each tenant gave.
type colModel struct {
	t       *testing.T
	m       *statemachine.Machine
	ex      *background.Executor
	at      time.Time
	rows    map[string]map[string]colRow
	counter map[string]uint64
}

// colRow is a row of the table: its Row ID and its value.
type colRow struct {
	rowID uint64
	value int64
}

// tenantOf returns the keyspace tenant of the tenant ID id.
func tenantOf(id string) keyspace.Tenant { return keyspace.ForTenant(colType, id) }

// newColModel returns a Machine on new layers in fsys with the descriptor of
// the table of the tests.
func newColModel(t *testing.T, fsys vfs.FS) *colModel {
	t.Helper()
	return newColModelOn(t, fsys, nil)
}

// newColModelOn is newColModel with the Table / State layer on pool, when it
// is not nil.
func newColModelOn(t *testing.T, fsys vfs.FS, pool *kv.Pool) *colModel {
	t.Helper()
	ex := backgroundtest.New(t, clock.Real{})
	m, err := statemachine.Open(fsys, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: ex, Pool: pool}})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	c := &colModel{t: t, m: m, ex: ex, at: t0, rows: map[string]map[string]colRow{}, counter: map[string]uint64{}}
	t.Cleanup(func() {
		if err := c.m.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	desc := &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: &internalv1.TableDescriptor{TenantTypeId: colType}}}
	c.apply(logentry.TablePut{Key: keyspace.DescriptorKey(colTable), Value: marshal(t, desc)})
	return c
}

// apply applies one entry with the mutations to the Machine.
func (c *colModel) apply(mutations ...logentry.Mutation) {
	c.t.Helper()
	c.at = c.at.Add(time.Second)
	lsn := c.m.AppliedLSN() + 1
	if err := c.m.Apply(lsn, mustEncode(c.t, logentry.Entry{LeaderTime: ids.StampOf(c.at), Mutations: mutations})); err != nil {
		c.t.Fatalf("Apply the entry at LSN %d: %v", lsn, err)
	}
}

// colRowKey returns the key of the row pk of the tenant.
func colRowKey(t *testing.T, tenant, pk string) []byte {
	t.Helper()
	prefix, err := tablekey.TableRowPrefix(colTable, tenantOf(tenant))
	if err != nil {
		t.Fatal(err)
	}
	return append(prefix, pk...)
}

// rowValue returns the value of a row with the Row ID and the value.
func rowValue(rowID uint64, value int64) []byte {
	b := binary.AppendUvarint([]byte{0}, rowID)
	return binary.BigEndian.AppendUint64(b, uint64(value))
}

// put writes the rows pks of the tenant with the value, in one entry: a new
// row gets the next Row ID of the tenant, and a row that exists keeps its
// Row ID.
func (c *colModel) put(tenant string, value int64, pks ...string) {
	c.t.Helper()
	if c.rows[tenant] == nil {
		c.rows[tenant] = map[string]colRow{}
	}
	var muts []logentry.Mutation
	for _, pk := range pks {
		r, ok := c.rows[tenant][pk]
		if !ok {
			c.counter[tenant]++
			r.rowID = c.counter[tenant]
			key, err := tablekey.RowIdMapKey(colTable, tenantOf(tenant), ids.RowID(r.rowID))
			if err != nil {
				c.t.Fatal(err)
			}
			muts = append(muts, logentry.TablePut{Key: key, Value: []byte(pk)})
		}
		r.value = value
		c.rows[tenant][pk] = r
		muts = append(muts, logentry.TablePut{Key: colRowKey(c.t, tenant, pk), Value: rowValue(r.rowID, value)})
	}
	counter, err := tablekey.RowIdCounterKey(colTable, tenantOf(tenant))
	if err != nil {
		c.t.Fatal(err)
	}
	muts = append(muts, logentry.TablePut{Key: counter, Value: marshal(c.t, &internalv1.RowIdCounter{HighestRowId: c.counter[tenant]})})
	c.apply(muts...)
}

// del deletes the rows pks of the tenant in one entry.
func (c *colModel) del(tenant string, pks ...string) {
	c.t.Helper()
	var muts []logentry.Mutation
	for _, pk := range pks {
		r := c.rows[tenant][pk]
		key, err := tablekey.RowIdMapKey(colTable, tenantOf(tenant), ids.RowID(r.rowID))
		if err != nil {
			c.t.Fatal(err)
		}
		muts = append(muts, logentry.TableDelete{Key: colRowKey(c.t, tenant, pk)}, logentry.TableDelete{Key: key})
		delete(c.rows[tenant], pk)
	}
	c.apply(muts...)
}

// purge deletes the rows and the counter of the tenant, as PURGE TENANT
// does.
func (c *colModel) purge(tenant string) {
	c.t.Helper()
	c.apply(c.purgeMutations(tenant)...)
	delete(c.rows, tenant)
	delete(c.counter, tenant)
}

// purgeMutations returns the mutations of purge.
func (c *colModel) purgeMutations(tenant string) []logentry.Mutation {
	c.t.Helper()
	rows, err := tablekey.TableRowSpan(colTable, tenantOf(tenant).Scope())
	if err != nil {
		c.t.Fatal(err)
	}
	ids, err := tablekey.RowIdMapSpan(colTable, tenantOf(tenant).Scope())
	if err != nil {
		c.t.Fatal(err)
	}
	counter, err := tablekey.RowIdCounterKey(colTable, tenantOf(tenant))
	if err != nil {
		c.t.Fatal(err)
	}
	return []logentry.Mutation{logentry.TableDeleteRange{Lower: rows.Start, Upper: rows.End}, logentry.TableDeleteRange{Lower: ids.Start, Upper: ids.End}, logentry.TableDelete{Key: counter}}
}

// drop deletes every row of the table, as DROP TABLE does.
func (c *colModel) drop() {
	c.t.Helper()
	c.apply(dropMutations()...)
	c.rows = map[string]map[string]colRow{}
}

// dropMutations returns the mutations of drop.
func dropMutations() []logentry.Mutation {
	rows := tablekey.TableRowGroupSpan(colTable)
	ids := tablekey.RowIdMapGroupSpan(colTable)
	return []logentry.Mutation{logentry.TableDeleteRange{Lower: rows.Start, Upper: rows.End}, logentry.TableDeleteRange{Lower: ids.Start, Upper: ids.End}}
}

// pks returns the primary keys from "<prefix>0000" up to n-1.
func pks(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%04d", prefix, i)
	}
	return out
}

// colStep is a seal or a rewrite of the tests: its View, the targets of a
// seal or the file of a rewrite, and its build once it built.
type colStep struct {
	v       *statemachine.View
	targets []statemachine.SealTarget
	old     [sha256.Size]byte
	b       *statemachine.ProjectionBuild
}

// targets returns the targets of a seal of each tenant up to its highest
// Row ID.
func (c *colModel) targets(tenants ...string) []statemachine.SealTarget {
	var targets []statemachine.SealTarget
	for _, tn := range tenants {
		targets = append(targets, statemachine.SealTarget{Tenant: tenantOf(tn), RowID: ids.RowID(c.counter[tn])})
	}
	return targets
}

// view returns a View of the state.
func (c *colModel) view() *statemachine.View {
	c.t.Helper()
	v, err := c.m.Views().View()
	if err != nil {
		c.t.Fatal(err)
	}
	return v
}

// beginSeal tracks the projection of the table, and takes the View of a seal
// of each tenant up to its highest Row ID.
func (c *colModel) beginSeal(tenants ...string) *colStep {
	c.t.Helper()
	if ok, err := c.m.TrackProjection(colTable, colType); err != nil || !ok {
		c.t.Fatalf("TrackProjection = %t, %v, want the table tracked", ok, err)
	}
	return &colStep{v: c.view(), targets: c.targets(tenants...)}
}

// fill fills a row of a build of the tests from its value.
func fill(r *colpart.Row, _, value []byte) (bool, error) {
	if id := rowIDOfValue(value); ids.RowID(id) != r.RowID {
		return false, fmt.Errorf("the row has the Row ID %d, and the build names %d", id, r.RowID)
	}
	r.KVBytes = uint32(len(value))
	r.Values = append(r.Values[:0], colpart.Value{Int64: valueOf(value)})
	return true, nil
}

// buildSeal builds the files of the seal s from its View, and returns them.
func (c *colModel) buildSeal(s *colStep) []columnar.PartInfo {
	c.t.Helper()
	b, err := s.v.BuildSeal(colTable, colType, s.targets, colCols, fill)
	if err != nil {
		c.t.Fatalf("BuildSeal: %v", err)
	}
	s.b = b
	return b.Parts()
}

// install installs the build of s, and closes its View.
func (c *colModel) install(s *colStep) error {
	_, err := c.m.InstallProjection(s.b)
	return errors.Join(err, s.v.Close())
}

// abort drops the build of s, and closes its View.
func (c *colModel) abort(s *colStep) error {
	var err error
	if s.b != nil {
		err = s.b.Discard()
	}
	return errors.Join(err, s.v.Close())
}

// seal seals the rows of the tenants up to the highest Row ID of each.
func (c *colModel) seal(tenants ...string) {
	c.t.Helper()
	s := c.beginSeal(tenants...)
	c.buildSeal(s)
	if err := c.install(s); err != nil {
		c.t.Fatalf("Install the seal: %v", err)
	}
}

// valueOf returns the value of the column of the value of a row.
func valueOf(value []byte) int64 {
	_, n := binary.Uvarint(value[1:])
	return int64(binary.BigEndian.Uint64(value[1+n:]))
}

// tenantByEnc returns the tenant ID of the tenant part enc.
func tenantByEnc(enc []byte) string {
	_, tn, _, err := tablekey.DecodeTableRowPrefix(append(slices.Clone(tablekey.TableRowGroupSpan(colTable).Start), enc...), colType)
	if err != nil {
		return "?"
	}
	id, _ := tn.ID()
	return id
}

// beginRewrite takes the View of a rewrite of the file h.
func (c *colModel) beginRewrite(h [sha256.Size]byte) *colStep {
	c.t.Helper()
	return &colStep{v: c.view(), old: h}
}

// buildRewrite builds the files of the rewrite s from its View, and returns
// them.
func (c *colModel) buildRewrite(s *colStep) []columnar.PartInfo {
	c.t.Helper()
	b, err := s.v.BuildRewrite(colTable, colType, s.old, colCols, fill)
	if err != nil {
		c.t.Fatalf("BuildRewrite: %v", err)
	}
	s.b = b
	return b.Parts()
}

// rowIDOfValue returns the Row ID of the value of a row.
func rowIDOfValue(value []byte) uint64 {
	id, _ := binary.Uvarint(value[1:])
	return id
}

// rewrite rewrites the file h.
func (c *colModel) rewrite(h [sha256.Size]byte) {
	c.t.Helper()
	s := c.beginRewrite(h)
	c.buildRewrite(s)
	if err := c.install(s); err != nil {
		c.t.Fatalf("Install the rewrite: %v", err)
	}
}

// projRow is a row of the projection as a reader of a View reads it: the
// rows of the files with no mark and above the purged watermark, and the
// rows of the KV Store above the sealed watermark or with a mark.
type projRow struct {
	tenant string
	rowID  uint64
	value  int64
}

// readProjection returns the rows of the table as a reader of the
// projection in a View of the state reads them, in the order of the tenants
// and the Row IDs, and the rows that the files hold.
func (c *colModel) readProjection() (merged, files []projRow) {
	c.t.Helper()
	v, err := c.m.Views().View()
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() {
		if err := v.Close(); err != nil {
			c.t.Fatal(err)
		}
	}()
	files = readFiles(c.t, v)
	wms := map[string]*internalv1.ColumnarWatermark{}
	marks := map[string]*bitmap.RoaringBitmap{}
	state := func(tn string) (*internalv1.ColumnarWatermark, *bitmap.RoaringBitmap) {
		if wms[tn] == nil {
			wms[tn], err = v.ColumnarWatermark(colTable, tenantOf(tn))
			if err == nil {
				marks[tn], err = v.ColumnarMarks(colTable, tenantOf(tn))
			}
			if err != nil {
				c.t.Fatal(err)
			}
		}
		return wms[tn], marks[tn]
	}
	for _, r := range files {
		wm, mk := state(r.tenant)
		if r.rowID > wm.GetPurgedUpToRowId() && !mk.Contains(r.rowID) {
			merged = append(merged, r)
		}
	}
	rows := tablekey.TableRowGroupSpan(colTable)
	err = v.Scan(rows.Start, rows.End, func(key, value []byte) error {
		tn := tenantByEnc(key[len(rows.Start):])
		wm, mk := state(tn)
		if id := rowIDOfValue(value); id > wm.GetSealedRowId() || mk.Contains(id) {
			merged = append(merged, projRow{tenant: tn, rowID: id, value: valueOf(value)})
		}
		return nil
	})
	if err != nil {
		c.t.Fatal(err)
	}
	slices.SortFunc(merged, compareProj)
	return merged, files
}

func compareProj(a, b projRow) int {
	if c := cmp.Compare(a.tenant, b.tenant); c != 0 {
		return c
	}
	return cmp.Compare(a.rowID, b.rowID)
}

// readFiles returns the rows of the files of the table in the View v.
func readFiles(t *testing.T, v *statemachine.View) []projRow {
	t.Helper()
	var out []projRow
	var b colpart.ColBatch
	for _, p := range v.TableProjection(colTable).Parts() {
		for rg := range p.RowGroups() {
			r, err := p.RowGroup(rg)
			if err != nil {
				t.Fatal(err)
			}
			tenants := p.Tenants(rg)
			for start := 0; start < r.Rows(); start += colpart.MaxBatchRows {
				n := min(colpart.MaxBatchRows, r.Rows()-start)
				if err := r.Read(&b, start, n, []ids.ColumnID{1}, colpart.SysAll); err != nil {
					t.Fatal(err)
				}
				for i := range n {
					row := uint32(start + i)
					span := tenants[slices.IndexFunc(tenants, func(s colpart.TenantSpan) bool { return row >= s.StartRow && row < s.StartRow+s.RowCount })]
					out = append(out, projRow{tenant: tenantByEnc(span.EncTenant), rowID: uint64(b.RowIDs[i]), value: b.Cols[0].Int64s[i]})
				}
			}
		}
	}
	return out
}

// want returns the rows of the model.
func (c *colModel) want() []projRow {
	var out []projRow
	for _, tn := range slices.Sorted(maps.Keys(c.rows)) {
		for _, r := range c.rows[tn] {
			out = append(out, projRow{tenant: tn, rowID: r.rowID, value: r.value})
		}
	}
	slices.SortFunc(out, compareProj)
	return out
}

// check fails the test when a reader of the projection does not read the
// rows of the model.
func (c *colModel) check(what string) {
	c.t.Helper()
	got, _ := c.readProjection()
	if want := c.want(); !slices.Equal(got, want) {
		c.t.Fatalf("%s: the projection reads %d rows %v, want %d rows %v", what, len(got), head(got), len(want), head(want))
	}
}

// head returns the first rows of rows, for a message.
func head(rows []projRow) []projRow { return rows[:min(len(rows), 6)] }

// parts returns the live files of the table.
func (c *colModel) parts() []statemachine.ColumnarPart {
	var out []statemachine.ColumnarPart
	for _, p := range c.m.ColumnarParts() {
		if p.TableID == colTable {
			out = append(out, p)
		}
	}
	return out
}

// markedRows returns the sum of the marked rows of the files.
func (c *colModel) markedRows() uint64 {
	var n uint64
	for _, p := range c.parts() {
		n += p.Meta.GetMarkedRows()
	}
	return n
}

// marks returns the number of the marks of the tenant in the state.
func (c *colModel) marks(tenant string) uint64 {
	c.t.Helper()
	v, err := c.m.Views().View()
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() {
		if err := v.Close(); err != nil {
			c.t.Error(err)
		}
	}()
	b, err := v.ColumnarMarks(colTable, tenantOf(tenant))
	if err != nil {
		c.t.Fatal(err)
	}
	return b.Cardinality()
}

// fileExists reports whether the .cpart file h is on the disk fsys.
func fileExists(t *testing.T, fsys vfs.FS, h [sha256.Size]byte) bool {
	t.Helper()
	_, err := fsys.Stat(path.Join("state", "columnar", fmt.Sprintf("%x.cpart", h)))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return err == nil
}

// TestASealCopiesTheRowsAndAWriteMarksThem seals the rows of two tenants,
// and checks that a reader of the projection reads the rows of the model
// after each later write: an update and a delete of a sealed row mark it,
// a write of a row of the hot tail marks nothing, and a write during the
// seal, after its View, marks the row too, and counts in the new file.
func TestASealCopiesTheRowsAndAWriteMarksThem(t *testing.T) {
	c := newColModel(t, vfs.NewMem())
	c.put("a", 1, pks("r", 50)...)
	c.put("b", 2, pks("r", 30)...)
	c.check("before a seal")

	step := c.beginSeal("a", "b")
	// The writes come after the View of the seal, which copies the old
	// values of the rows.
	c.put("a", 10, "r0003")
	c.del("b", "r0007")
	c.buildSeal(step)
	if err := c.install(step); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got := c.markedRows(); got != 2 {
		t.Fatalf("after writes during the seal the files have %d marked rows, want 2", got)
	}
	_, files := c.readProjection()
	if len(files) != 80 {
		t.Fatalf("the files hold %d rows, want 80", len(files))
	}
	c.check("after the seal")

	c.put("a", 11, "r0004")
	c.del("b", "r0010")
	c.put("a", 12, "new0")
	if got, want := c.markedRows(), uint64(4); got != want {
		t.Fatalf("after an update and a delete of sealed rows the files have %d marked rows, want %d", got, want)
	}
	if got := c.marks("a"); got != 2 {
		t.Errorf("the tenant a has %d marks, want 2: a row of the hot tail has no mark", got)
	}
	c.check("after writes of sealed rows")

	// A write of a row that is marked already counts once.
	c.put("a", 13, "r0004")
	if got := c.markedRows(); got != 4 {
		t.Errorf("after a second write of a marked row the files have %d marked rows, want 4", got)
	}
	c.check("after a second write of a marked row")
}

// TestARewriteKeepsTheMarksOfTheWritesAfterItsView rewrites a file with
// marked rows, with a write of a marked row and a write of an unmarked row
// after the View of the rewrite. The rewrite clears the marks of the rows
// that it read again, but not of the rows that a write marked after its
// View, and the new file counts them. The old file stays on the disk until
// the rewrite is durable.
func TestARewriteKeepsTheMarksOfTheWritesAfterItsView(t *testing.T) {
	fsys := vfs.NewMem()
	c := newColModel(t, fsys)
	c.put("a", 1, pks("r", 40)...)
	c.seal("a")
	c.put("a", 2, pks("r", 10)...)
	c.del("a", "r0010", "r0011")
	if got := c.markedRows(); got != 12 {
		t.Fatalf("the file has %d marked rows, want 12", got)
	}
	old := c.parts()[0].Hash
	step := c.beginRewrite(old)
	c.put("a", 3, "r0001") // marked before the View
	c.put("a", 4, "r0020") // not marked before the View
	c.buildRewrite(step)
	if err := c.install(step); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got := len(c.parts()); got != 1 || c.parts()[0].Hash == old {
		t.Fatalf("after the rewrite the table has %d files, want one new file", got)
	}
	if got := c.parts()[0].Meta.GetRowCount(); got != 38 {
		t.Errorf("the new file has %d rows, want the 38 live rows", got)
	}
	if got := c.markedRows(); got != 2 {
		t.Errorf("the new file has %d marked rows, want the 2 rows written after the View", got)
	}
	if got := c.marks("a"); got != 2 {
		t.Errorf("the tenant has %d marks after the rewrite, want 2", got)
	}
	c.check("after the rewrite")
	if !fileExists(t, fsys, old) {
		t.Fatal("the old file is gone before the batch that retired it is durable")
	}
	if err := c.m.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if fileExists(t, fsys, old) {
		t.Error("the old file stays after the rewrite is durable")
	}
}

// TestAPurgeRetiresAndRewritesTheFilesOfItsTenant seals two tenants into a
// file of both and the tenant b into a file of its own, purges b, inserts
// rows of b again from the Row ID 1, and rewrites the file of both. The
// purge retires the file of b at once, flags the file of both, and the
// rewrite removes every row of b from it, so the watermark of b goes and
// its new rows are rows of the hot tail.
func TestAPurgeRetiresAndRewritesTheFilesOfItsTenant(t *testing.T) {
	fsys := vfs.NewMem()
	c := newColModel(t, fsys)
	c.put("a", 1, pks("r", 20)...)
	c.put("b", 2, pks("r", 20)...)
	c.seal("a", "b")
	c.put("b", 3, pks("s", 30)...)
	c.seal("b")
	c.put("a", 4, "r0002")
	if got := len(c.parts()); got != 2 {
		t.Fatalf("the table has %d files, want 2", got)
	}
	var mixed, single [sha256.Size]byte
	for _, p := range c.parts() {
		if p.Meta.GetSingleTenant() {
			single = p.Hash
		} else {
			mixed = p.Hash
		}
	}
	scenes := testport.SceneCount("cpart_single_tenant_unlinked")

	c.purge("b")
	if got := testport.SceneCount("cpart_single_tenant_unlinked") - scenes; testport.Enabled && got != 1 {
		t.Errorf("the scene cpart_single_tenant_unlinked happened %d times, want 1", got)
	}
	ps := c.parts()
	if len(ps) != 1 || ps[0].Hash != mixed || ps[0].Meta.GetOldestDeletedAtMicros() != c.at.UnixMicro() {
		t.Fatalf("after the purge the files are %v, want the file of both tenants, flagged at the purge", ps)
	}
	if st := c.m.ColumnarStats(); st.DeletedDataParts != 1 {
		t.Errorf("after the purge the stats are %+v, want one file with deleted data", st)
	}
	if err := c.m.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if fileExists(t, fsys, single) {
		t.Fatal("the file of b stays after the purge is durable")
	}
	c.check("after the purge")

	// The purge deleted the counter, so the rows of b start at the Row ID
	// 1 again, below the Row IDs of its rows in the file.
	c.put("b", 5, pks("t", 5)...)
	if got := c.marks("b"); got != 0 {
		t.Errorf("the new rows of b have %d marks, want none", got)
	}
	c.check("after new rows of the purged tenant")
	v := c.view()
	_, err := v.BuildSeal(colTable, colType, []statemachine.SealTarget{{Tenant: tenantOf("b"), RowID: 5}}, colCols, fill)
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(err, statemachine.ErrProjectionStale) {
		t.Fatalf("BuildSeal of a tenant whose purged rows a file holds = %v, want ErrProjectionStale", err)
	}

	c.rewrite(mixed)
	ps = c.parts()
	if len(ps) != 1 || ps[0].Meta.GetOldestDeletedAtMicros() != 0 || !ps[0].Meta.GetSingleTenant() || ps[0].Meta.GetRowCount() != 20 {
		t.Fatalf("after the rewrite the files are %v, want one file of the 20 rows of a", ps)
	}
	if st := c.m.ColumnarStats(); st.DeletedDataParts != 0 {
		t.Errorf("after the rewrite the stats are %+v, want no file with deleted data", st)
	}
	v = c.view()
	wm, err := v.ColumnarWatermark(colTable, tenantOf("b"))
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range readFiles(t, v) {
		if r.tenant == "b" {
			t.Fatalf("a file holds the row %d of b after the rewrite", r.rowID)
		}
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	if wm.GetSealedRowId() != 0 || wm.GetPurgedUpToRowId() != 0 || wm.GetPurgedAtMicros() != 0 {
		t.Errorf("after the rewrite the watermark of b is %v, want none", wm)
	}
	if got := c.marks("a"); got != 0 {
		t.Errorf("after the rewrite a has %d marks, want none", got)
	}
	c.check("after the rewrite")

	c.seal("b")
	c.check("after a seal of the new rows of b")
}

// TestADropRetiresTheFilesAfterTheViewsAndTheCheckpoint drops the table
// while a View is open: its keys go at once, and its files stay on the disk
// until the View closes and the drop is durable.
func TestADropRetiresTheFilesAfterTheViewsAndTheCheckpoint(t *testing.T) {
	fsys := vfs.NewMem()
	c := newColModel(t, fsys)
	c.put("a", 1, pks("r", 20)...)
	c.seal("a")
	h := c.parts()[0].Hash
	v, err := c.m.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	c.drop()
	if got := c.m.ColumnarParts(); len(got) != 0 {
		t.Fatalf("after the drop the table has the files %v", got)
	}
	if err := c.m.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if !fileExists(t, fsys, h) {
		t.Fatal("the file is gone while a View reads it")
	}
	if got := readFiles(t, v); len(got) != 20 {
		t.Errorf("the View reads %d rows of the files, want 20", len(got))
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	if fileExists(t, fsys, h) {
		t.Error("the file stays after the last View closed")
	}
	v, err = c.m.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := v.Close(); err != nil {
			t.Error(err)
		}
	}()
	var keys int
	for _, kind := range [][]byte{tablekey.ColumnarPartGroupSpan(colTable).Start, tablekey.ColumnarWatermarkGroupSpan(colTable).Start, tablekey.ColumnarMarkGroupSpan(colTable).Start} {
		if err := v.Scan(kind, append(slices.Clone(kind), 0xff), func([]byte, []byte) error { keys++; return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if keys != 0 {
		t.Errorf("after the drop the state has %d keys of the projection, want none", keys)
	}
}

// TestAStepIsStaleAfterAPurgeOfItsTable purges a tenant during a seal and
// during a rewrite: the install of each fails with ErrProjectionStale, and
// leaves no file on the disk.
func TestAStepIsStaleAfterAPurgeOfItsTable(t *testing.T) {
	fsys := vfs.NewMem()
	c := newColModel(t, fsys)
	c.put("a", 1, pks("r", 20)...)
	c.put("b", 2, pks("r", 20)...)
	step := c.beginSeal("a", "b")
	parts := c.buildSeal(step)
	c.purge("b")
	if err := c.install(step); !errors.Is(err, statemachine.ErrProjectionStale) {
		t.Fatalf("Install after a purge = %v, want ErrProjectionStale", err)
	}
	for _, p := range parts {
		if fileExists(t, fsys, p.Hash) {
			t.Errorf("the file %x of a stale seal stays", p.Hash)
		}
	}
	if got := c.m.ColumnarParts(); len(got) != 0 {
		t.Errorf("after a stale seal the table has the files %v", got)
	}
	c.check("after a stale seal")

	c.seal("a")
	old := c.parts()[0].Hash
	c.put("a", 2, pks("r", 10)...)
	step = c.beginRewrite(old)
	c.buildRewrite(step)
	c.purge("c")
	if err := c.install(step); !errors.Is(err, statemachine.ErrProjectionStale) {
		t.Fatalf("Install of a rewrite after a purge = %v, want ErrProjectionStale", err)
	}
	if got := c.parts(); len(got) != 1 || got[0].Hash != old {
		t.Errorf("after a stale rewrite the files are %v, want the old file", got)
	}
	c.check("after a stale rewrite")
}

// TestTheProjectionOpensAgain closes a Machine with a sealed table and
// opens it again: the files, their manifest records, and the marks are the
// same, and the next write marks a sealed row.
func TestTheProjectionOpensAgain(t *testing.T) {
	fsys := vfs.NewMem()
	c := newColModel(t, fsys)
	c.put("a", 1, pks("r", 30)...)
	c.put("b", 1, pks("r", 30)...)
	c.seal("a", "b")
	c.put("a", 2, "r0001")
	before := c.m.ColumnarParts()
	want, _ := c.readProjection()
	if err := c.m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err := statemachine.Open(fsys, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: c.ex}})
	if err != nil {
		t.Fatalf("Open again: %v", err)
	}
	c.m = m
	after := c.m.ColumnarParts()
	if len(after) != len(before) || after[0].Hash != before[0].Hash || after[0].Meta.GetMarkedRows() != 1 || after[0].OldestMarkMicros != before[0].OldestMarkMicros {
		t.Fatalf("after an open the files are %v, want %v", after, before)
	}
	got, _ := c.readProjection()
	if !slices.Equal(got, want) {
		t.Fatalf("after an open the projection reads %v, want %v", head(got), head(want))
	}
	c.put("b", 3, "r0002")
	if got := c.markedRows(); got != 2 {
		t.Errorf("after an open a write of a sealed row leaves %d marked rows, want 2", got)
	}
	c.check("after an open")
}

// TestAWriteOfATableWithNoProjectionReadsNoKeyOfIt writes rows of a table
// with no projection: the state has no key of the projection, and the
// digest is the one of a Machine that never had a Columnar Store key.
func TestAWriteOfATableWithNoProjectionWritesNoKeyOfIt(t *testing.T) {
	c := newColModel(t, vfs.NewMem())
	c.put("a", 1, pks("r", 10)...)
	c.put("a", 2, pks("r", 5)...)
	c.del("a", "r0001")
	tables, _ := c.m.Layers()
	var n int
	if err := tables.Scan(nil, nil, func(key, _ []byte) error {
		if kind, _, ok := keyspace.GroupID(key); ok && (kind.Name() == "columnar_part" || kind.Name() == "columnar_watermark" || kind.Name() == "columnar_mark") {
			n++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("a table with no projection has %d keys of the projection", n)
	}
}

// TestASnapshotCarriesTheFilesOfTheColumnarStore takes a snapshot of a
// Machine with sealed rows, rewrites the file of the source while a View of
// the source and the snapshot are open, and installs the snapshot into
// another Machine. The install gives the files that the state of the
// snapshot names, and a reader of the projection of the target reads the
// rows of the source at the snapshot. The file that the rewrite retired
// stays on the disk of the source until the View and the snapshot close.
func TestASnapshotCarriesTheFilesOfTheColumnarStore(t *testing.T) {
	srcFS := vfs.NewMem()
	src := newColModel(t, srcFS)
	src.put("a", 1, pks("r", 30)...)
	src.put("b", 2, pks("r", 30)...)
	src.seal("a", "b")
	src.put("a", 3, pks("r", 10)...)
	want, _ := src.readProjection()
	old := src.parts()[0].Hash
	snap, err := src.m.TakeSnapshot()
	if err != nil {
		t.Fatalf("TakeSnapshot: %v", err)
	}
	var cpart int
	for _, f := range snap.Files() {
		if strings.HasPrefix(f.Path, "columnar/") {
			cpart++
			if f.Path != fmt.Sprintf("columnar/%x.cpart", old) {
				t.Errorf("the snapshot has the file %s, want the file %x", f.Path, old)
			}
		}
	}
	if cpart != 1 {
		t.Fatalf("the snapshot has %d .cpart files, want 1", cpart)
	}

	v, err := src.m.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	scenes := testport.SceneCount("cpart_step_with_open_view")
	src.rewrite(old)
	if got := testport.SceneCount("cpart_step_with_open_view") - scenes; testport.Enabled && got != 1 {
		t.Errorf("the scene cpart_step_with_open_view happened %d times, want 1", got)
	}
	if err := src.m.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if !fileExists(t, srcFS, old) {
		t.Fatal("the retired file is gone while a View and a snapshot hold it")
	}
	if got := readFiles(t, v); len(got) != 60 {
		t.Errorf("the View reads %d rows of the retired file, want 60", len(got))
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	if !fileExists(t, srcFS, old) {
		t.Fatal("the retired file is gone while a snapshot holds it")
	}

	dstFS := vfs.NewMem()
	dst := newColModel(t, dstFS)
	if err := dst.m.InstallSnapshot(snap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if fileExists(t, srcFS, old) {
		t.Error("the retired file stays after the snapshot closed")
	}
	if got := dst.parts(); len(got) != 1 || got[0].Hash != old || got[0].Meta.GetMarkedRows() != 10 {
		t.Fatalf("after the install the target has the files %v, want the file %x with 10 marked rows", got, old)
	}
	if !fileExists(t, dstFS, old) {
		t.Fatal("the target has no file of the snapshot on its disk")
	}
	got, _ := dst.readProjection()
	if !slices.Equal(got, want) {
		t.Errorf("after the install the projection reads %v, want %v", head(got), head(want))
	}
	dst.rows, dst.counter, dst.at = src.rows, src.counter, src.at
	dst.put("b", 4, "r0001")
	if got := dst.markedRows(); got != 11 {
		t.Errorf("after the install a write of a sealed row leaves %d marked rows, want 11", got)
	}
	dst.check("after a write after the install")
}

// reopen closes the Machine and opens it again on the same disk.
func (c *colModel) reopen(fsys vfs.FS) {
	c.t.Helper()
	if err := c.m.Close(); err != nil {
		c.t.Fatalf("Close: %v", err)
	}
	m, err := statemachine.Open(fsys, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: c.ex}})
	if err != nil {
		c.t.Fatalf("Open again: %v", err)
	}
	c.m = m
}

// markKeys returns the number of the columnar_mark keys in the state.
func (c *colModel) markKeys() int {
	c.t.Helper()
	tables, _ := c.m.Layers()
	var n int
	if err := tables.Scan(nil, nil, func(key, _ []byte) error {
		if kind, _, ok := keyspace.GroupID(key); ok && kind.Name() == "columnar_mark" {
			n++
		}
		return nil
	}); err != nil {
		c.t.Fatal(err)
	}
	return n
}

// TestAWriteDuringAFirstSealMarksTheRowAtItsInstall updates and deletes rows
// of a table with no projection after the View of its first seal. The
// writes set no mark: neither a snapshot during the seal nor an open after
// an abort of the seal finds a mark of a table with no projection. The
// install of a seal sets the marks of such writes, and counts them in its
// file.
func TestAWriteDuringAFirstSealMarksTheRowAtItsInstall(t *testing.T) {
	fsys := vfs.NewMem()
	c := newColModel(t, fsys)
	c.put("a", 1, pks("r", 20)...)
	step := c.beginSeal("a")
	c.put("a", 2, "r0003")
	c.del("a", "r0005")

	snap, err := c.m.TakeSnapshot()
	if err != nil {
		t.Fatalf("TakeSnapshot: %v", err)
	}
	dst := newColModel(t, vfs.NewMem())
	err = dst.m.InstallSnapshot(snap)
	err = errors.Join(err, snap.Close())
	if err != nil {
		t.Fatalf("InstallSnapshot of a snapshot during a first seal: %v", err)
	}
	dst.rows, dst.counter, dst.at = c.rows, c.counter, c.at
	dst.check("after the install of a snapshot during a first seal")

	if err := c.abort(step); err != nil {
		t.Fatal(err)
	}
	c.reopen(fsys)
	if n := c.markKeys(); n != 0 {
		t.Fatalf("after an aborted first seal the state has %d columnar_mark keys, want none", n)
	}
	c.check("after an aborted first seal")

	step = c.beginSeal("a")
	c.put("a", 3, "r0004")
	c.del("a", "r0006")
	if n := c.markKeys(); n != 0 {
		t.Fatalf("during a first seal the state has %d columnar_mark keys, want none", n)
	}
	c.buildSeal(step)
	if err := c.install(step); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got, marked := c.marks("a"), c.markedRows(); got != 2 || marked != 2 {
		t.Fatalf("after the install the tenant has %d marks and the file %d marked rows, want 2 and 2", got, marked)
	}
	c.reopen(fsys)
	if got := c.markedRows(); got != 2 {
		t.Errorf("after an open the file has %d marked rows, want 2", got)
	}
	c.check("after the install of a seal with writes after its View")
}

// TestASealOfAStateThatChangedIsStale builds a seal from a View, and changes
// the state before the install: a drop of the table, a purge of a tenant
// with no file and with a file, and a truncate of another table delete a
// range of rows, so the install fails with ErrProjectionStale, and the
// projection stays as it was. A change of the definition of the table and
// an insert do not make the seal stale.
func TestASealOfAStateThatChangedIsStale(t *testing.T) {
	changes := []struct {
		name   string
		sealed bool
		stale  bool
		change func(c *colModel)
	}{
		{"a drop of the table", false, true, func(c *colModel) {
			c.drop()
			c.apply(logentry.TableDelete{Key: keyspace.DescriptorKey(colTable)})
		}},
		{"a purge of a tenant with no file", false, true, func(c *colModel) { c.purge("a") }},
		{"a purge of a tenant with a file", true, true, func(c *colModel) { c.purge("a") }},
		{"a truncate of another table", false, true, func(c *colModel) {
			rows := tablekey.TableRowGroupSpan(colTable + 1)
			c.apply(logentry.TableDeleteRange{Lower: rows.Start, Upper: rows.End})
		}},
		{"a change of the definition", false, false, func(c *colModel) {
			desc := &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: &internalv1.TableDescriptor{TenantTypeId: colType, MaxColumnId: 2}}}
			c.apply(logentry.TablePut{Key: keyspace.DescriptorKey(colTable), Value: marshal(c.t, desc)})
		}},
		{"an insert", false, false, func(c *colModel) { c.put("b", 2, pks("s", 5)...) }},
	}
	for _, ch := range changes {
		t.Run(ch.name, func(t *testing.T) {
			fsys := vfs.NewMem()
			c := newColModel(t, fsys)
			c.put("a", 1, pks("r", 20)...)
			if ch.sealed {
				// A file of two tenants keeps the purged rows of a.
				c.put("b", 1, pks("r", 20)...)
				c.seal("a", "b")
				c.put("a", 2, pks("s", 10)...)
			}
			parts := c.parts()
			step := c.beginSeal("a")
			built := c.buildSeal(step)
			ch.change(c)
			err := c.install(step)
			switch {
			case ch.stale && !errors.Is(err, statemachine.ErrProjectionStale):
				t.Fatalf("Install after %s = %v, want ErrProjectionStale", ch.name, err)
			case !ch.stale && err != nil:
				t.Fatalf("Install after %s: %v", ch.name, err)
			}
			if ch.stale {
				if got := c.parts(); len(got) > len(parts) {
					t.Fatalf("after a stale install the table has the files %v, want at most %v", got, parts)
				}
				for _, p := range built {
					if fileExists(t, fsys, p.Hash) {
						t.Errorf("the file %x of a stale seal stays", p.Hash)
					}
				}
			}
			c.reopen(fsys)
			c.check("after the install")
		})
	}
}

// reserve takes the next Row ID of the tenant, as a statement takes it when
// it runs, before its entry. The row comes later with insertAt.
func (c *colModel) reserve(tenant string) uint64 {
	c.counter[tenant]++
	return c.counter[tenant]
}

// insertAt inserts the row pk of the tenant with the Row ID rowID that
// reserve took, in one entry.
func (c *colModel) insertAt(tenant, pk string, rowID uint64, value int64) {
	c.t.Helper()
	if c.rows[tenant] == nil {
		c.rows[tenant] = map[string]colRow{}
	}
	c.rows[tenant][pk] = colRow{rowID: rowID, value: value}
	key, err := tablekey.RowIdMapKey(colTable, tenantOf(tenant), ids.RowID(rowID))
	if err != nil {
		c.t.Fatal(err)
	}
	c.apply(logentry.TablePut{Key: key, Value: []byte(pk)}, logentry.TablePut{Key: colRowKey(c.t, tenant, pk), Value: rowValue(rowID, value)})
}

// checkNoRewriteDue fails the test when the files have marked rows other
// than marked, or a file has an oldest mark with no marked row.
func (c *colModel) checkNoRewriteDue(what string, marked uint64) {
	c.t.Helper()
	if got := c.markedRows(); got != marked {
		c.t.Fatalf("%s: the files have %d marked rows, want %d", what, got, marked)
	}
	for _, p := range c.parts() {
		if p.Meta.GetMarkedRows() == 0 && p.OldestMarkMicros != 0 {
			c.t.Fatalf("%s: the file %x has no marked row and the oldest mark %d", what, p.Hash, p.OldestMarkMicros)
		}
	}
}

// fileRows returns the number of the rows of the files of the tenant.
func (c *colModel) fileRows(tenant string) int {
	c.t.Helper()
	_, files := c.readProjection()
	n := 0
	for _, r := range files {
		if r.tenant == tenant {
			n++
		}
	}
	return n
}

// TestALateInsertOfASealedRowIDIsAbsorbedByARewrite inserts rows whose Row
// IDs statements took before the rows that a seal then copied: one below
// the rows of the file, and one among them. The claim of the file holds
// each Row ID, but the file holds no row of it. The insert marks the Row
// ID, so a reader reads the row from the Table / State layer, and the file
// counts the mark. A rewrite of the file copies the late rows into the new
// file, and clears their marks, but the mark of a late row that a write
// changed after the View of the rewrite.
func TestALateInsertOfASealedRowIDIsAbsorbedByARewrite(t *testing.T) {
	fsys := vfs.NewMem()
	c := newColModel(t, fsys)
	first := c.reserve("a")
	c.put("a", 1, pks("r", 20)...)
	late := c.reserve("a")
	c.put("a", 1, pks("s", 10)...)
	c.seal("a")
	if got := c.fileRows("a"); got != 30 {
		t.Fatalf("the file holds %d rows, want 30", got)
	}
	c.insertAt("a", "first", first, 4)
	c.insertAt("a", "late", late, 5)
	if got := c.marks("a"); got != 2 {
		t.Fatalf("after the late inserts the tenant has %d marks, want 2", got)
	}
	c.checkNoRewriteDue("after the late inserts", 2)
	c.check("after the late inserts")

	step := c.beginRewrite(c.parts()[0].Hash)
	c.put("a", 6, "late")
	c.buildRewrite(step)
	if err := c.install(step); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got := c.marks("a"); got != 1 {
		t.Fatalf("after a rewrite with a write of a late row after its View the tenant has %d marks, want 1", got)
	}
	if got := c.fileRows("a"); got != 32 {
		t.Fatalf("after the rewrite the file holds %d rows, want the 32 rows with the late rows", got)
	}
	c.checkNoRewriteDue("after a rewrite", 1)
	c.check("after a rewrite")

	c.rewrite(c.parts()[0].Hash)
	if got := c.marks("a"); got != 0 {
		t.Fatalf("after a second rewrite the tenant has %d marks, want none", got)
	}
	c.checkNoRewriteDue("after a second rewrite", 0)
	c.check("after a second rewrite")

	c.reopen(fsys)
	c.checkNoRewriteDue("after an open", 0)
	c.check("after an open")
}

// TestALateInsertDuringAFirstSealMarksTheRowAtItsInstall inserts a row
// whose Row ID a statement took before the rows of a first seal, after the
// View of the seal, and updates it and a copied row. The install sets the
// marks of both rows, and counts them in its file. The projection keeps the
// digest of a Machine that never sealed, and a rewrite clears both marks.
func TestALateInsertDuringAFirstSealMarksTheRowAtItsInstall(t *testing.T) {
	fsys := vfs.NewMem()
	c := newColModel(t, fsys)
	plain := newColModel(t, vfs.NewMem())
	var late uint64
	for _, m := range []*colModel{c, plain} {
		m.put("a", 1, pks("r", 20)...)
		late = m.reserve("a")
		m.put("a", 1, pks("s", 10)...)
	}
	step := c.beginSeal("a")
	for _, m := range []*colModel{c, plain} {
		m.insertAt("a", "late", late, 5)
		m.put("a", 7, "late")
		m.put("a", 3, "r0004")
	}
	if n := c.markKeys(); n != 0 {
		t.Fatalf("during a first seal the state has %d columnar_mark keys, want none", n)
	}
	c.buildSeal(step)
	if err := c.install(step); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got := c.marks("a"); got != 2 {
		t.Fatalf("after the install the tenant has %d marks, want 2", got)
	}
	c.checkNoRewriteDue("after the install", 2)
	c.check("after the install")
	got, err := c.m.Digest()
	if err != nil {
		t.Fatal(err)
	}
	want, err := plain.m.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("after the install the digest is %v, want %v of a Machine that never sealed", got, want)
	}

	c.reopen(fsys)
	c.checkNoRewriteDue("after an open", 2)
	c.check("after an open")

	c.rewrite(c.parts()[0].Hash)
	if got := c.marks("a"); got != 0 {
		t.Fatalf("after a rewrite the tenant has %d marks, want none", got)
	}
	c.reopen(fsys)
	c.checkNoRewriteDue("after a rewrite and an open", 0)
	c.check("after a rewrite and an open")
}

// TestBuildsAndReadsRunWithApply runs, at once, the owner of a Machine,
// which applies entries, installs builds, and makes checkpoints, a builder
// that seals and rewrites from Views, and a reader of Views and of
// ColumnarStats. Each View holds its files, the builds install or are
// stale, and after the run the projection reads the rows of the model.
func TestBuildsAndReadsRunWithApply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newColModel(t, vfs.NewMem())
		c.put("a", 1, pks("r", 40)...)
		if ok, err := c.m.TrackProjection(colTable, colType); err != nil || !ok {
			t.Fatalf("TrackProjection = %t, %v, want the table tracked", ok, err)
		}
		builds := make(chan *colStep)
		stop := make(chan struct{})
		const buildCount = 12
		workers := testworkers.Start(2, func(i int) error {
			if i == 0 {
				defer close(builds)
				for k := range buildCount {
					s, err := buildFromView(c.m, k%3 == 2)
					if err != nil {
						return err
					}
					if s != nil {
						builds <- s
					}
				}
				return nil
			}
			for {
				select {
				case <-stop:
					return nil
				default:
				}
				v, err := c.m.Views().View()
				if err != nil {
					return err
				}
				for _, p := range v.TableProjection(colTable).Parts() {
					if _, err := p.RowGroup(0); err != nil {
						return errors.Join(err, v.Close())
					}
				}
				_ = c.m.ColumnarStats()
				if err := v.Close(); err != nil {
					return err
				}
			}
		})
		installed, stale := 0, 0
		round := 0
		for s := range builds {
			round++
			c.put("a", int64(round), pks(fmt.Sprintf("n%02d", round), 8)...)
			c.put("a", int64(-round), fmt.Sprintf("r%04d", round%40))
			if round%5 == 0 {
				c.del("a", fmt.Sprintf("r%04d", (round+20)%40))
			}
			err := c.install(s)
			switch {
			case errors.Is(err, statemachine.ErrProjectionStale):
				stale++
			case err != nil:
				t.Fatalf("Install: %v", err)
			default:
				installed++
			}
			if round%4 == 0 {
				if err := c.m.Checkpoint(); err != nil {
					t.Fatal(err)
				}
			}
		}
		close(stop)
		if err := workers.Wait(); err != nil {
			t.Fatal(err)
		}
		if installed == 0 {
			t.Fatalf("no build of %d installed, and %d were stale", buildCount, stale)
		}
		c.check("after the run")
	})
}

// buildFromView builds a seal of the tenant a up to its highest Row ID, or a
// rewrite of its first file when rewrite is true, from a new View of m, and
// returns it with its View, or nil when there is nothing to build.
func buildFromView(m *statemachine.Machine, rewrite bool) (*colStep, error) {
	v, err := m.Views().View()
	if err != nil {
		return nil, err
	}
	s := &colStep{v: v}
	if rewrite {
		ps := v.TableProjection(colTable).Parts()
		if len(ps) == 0 {
			return nil, v.Close()
		}
		s.old = ps[0].Hash()
		s.b, err = v.BuildRewrite(colTable, colType, s.old, colCols, fill)
	} else {
		key, kerr := tablekey.RowIdCounterKey(colTable, tenantOf("a"))
		if kerr != nil {
			return nil, errors.Join(kerr, v.Close())
		}
		value, _, gerr := v.Get(key)
		counter := &internalv1.RowIdCounter{}
		if gerr == nil {
			gerr = proto.Unmarshal(value, counter)
		}
		if gerr != nil {
			return nil, errors.Join(gerr, v.Close())
		}
		s.b, err = v.BuildSeal(colTable, colType, []statemachine.SealTarget{{Tenant: tenantOf("a"), RowID: ids.RowID(counter.GetHighestRowId())}}, colCols, fill)
	}
	if err != nil {
		return nil, errors.Join(err, v.Close())
	}
	return s, nil
}

func TestColumnarDirtyPartsTransitions(t *testing.T) {
	c := newColModel(t, vfs.NewMem())
	if got := c.m.TakeColumnarChanges(); !got.Empty() {
		t.Fatalf("initial TakeColumnarChanges = %+v, want empty", got)
	}
	c.put("a", 1, pks("a", 20)...)
	c.put("b", 1, pks("b", 20)...)
	if got := c.m.TakeColumnarChanges(); !got.Empty() {
		t.Fatalf("unsealed puts reported changes %+v", got)
	}
	c.seal("a", "b")
	if got := c.m.TakeColumnarChanges(); !got.Empty() {
		t.Fatalf("clean seal reported changes %+v", got)
	}
	abParts := c.m.ColumnarParts()
	if len(abParts) != 1 {
		t.Fatalf("expected 1 sealed part for a+b, got %d", len(abParts))
	}
	abHash := abParts[0].Hash

	// First mark on a clean part emits it without HasDeleted; draining twice
	// returns empty, and a second mark on the already-marked part emits nothing.
	c.put("a", 2, "a0000")
	got := c.m.TakeColumnarChanges()
	want := []statemachine.ColumnarDirtyPart{{Hash: abHash, HasDeleted: false}}
	if !slices.Equal(got.Dirty, want) || len(got.Retired) != 0 {
		t.Fatalf("first mark TakeColumnarChanges = %+v, want dirty=%+v", got, want)
	}
	if got := c.m.TakeColumnarChanges(); !got.Empty() {
		t.Fatalf("second drain returned %+v, want empty", got)
	}
	c.put("a", 3, "a0001")
	if got := c.m.TakeColumnarChanges(); !got.Empty() {
		t.Fatalf("second mark on dirty part reported %+v, want empty", got)
	}

	// Purge setting OldestDeletedAtMicros on an already-marked mixed part emits
	// it with HasDeleted=true; a subsequent mark emits nothing.
	c.purge("b")
	got = c.m.TakeColumnarChanges()
	want = []statemachine.ColumnarDirtyPart{{Hash: abHash, HasDeleted: true}}
	if !slices.Equal(got.Dirty, want) || len(got.Retired) != 0 {
		t.Fatalf("purge on mixed part TakeColumnarChanges = %+v, want dirty=%+v", got, want)
	}
	c.put("a", 4, "a0002")
	if got := c.m.TakeColumnarChanges(); !got.Empty() {
		t.Fatalf("mark on already-deleted part reported %+v, want empty", got)
	}

	// A seal with a write after its View installs a part with a mark, and
	// reports the part.
	c.put("c", 1, pks("c", 10)...)
	step := c.beginSeal("c")
	c.put("c", 2, "c0000")
	c.buildSeal(step)
	if err := c.install(step); err != nil {
		t.Fatalf("Install dirty seal: %v", err)
	}
	var cHash [sha256.Size]byte
	for _, p := range c.m.ColumnarParts() {
		if p.Hash != abHash {
			cHash = p.Hash
		}
	}
	if cHash == ([sha256.Size]byte{}) {
		t.Fatal("failed to find sealed part for tenant c")
	}
	got = c.m.TakeColumnarChanges()
	want = []statemachine.ColumnarDirtyPart{{Hash: cHash, HasDeleted: false}}
	if !slices.Equal(got.Dirty, want) || len(got.Retired) != 0 {
		t.Fatalf("install of seal with post-View mark TakeColumnarChanges = %+v, want dirty=%+v", got, want)
	}

	// Mark a clean single-tenant part, leave it undrained, and rewrite it
	// clean; the old hash must be retired and not remain pending dirty.
	c.put("d", 1, pks("d", 10)...)
	c.seal("d")
	var dHash [sha256.Size]byte
	for _, p := range c.m.ColumnarParts() {
		if p.Hash != abHash && p.Hash != cHash {
			dHash = p.Hash
		}
	}
	if dHash == ([sha256.Size]byte{}) {
		t.Fatal("failed to find sealed part for tenant d")
	}
	c.put("d", 2, "d0000")
	rw := c.beginRewrite(dHash)
	c.buildRewrite(rw)
	if err := c.install(rw); err != nil {
		t.Fatalf("Install clean rewrite: %v", err)
	}
	if got := c.m.TakeColumnarChanges(); len(got.Dirty) != 0 || !slices.Equal(got.Retired, [][sha256.Size]byte{dHash}) {
		t.Fatalf("clean rewrite TakeColumnarChanges = %+v, want retired=[%x] only", got, dHash)
	}

	// Marking a clean single-tenant part and purging it in the next entry
	// without draining must remove the retired part from pending dirty and
	// report it in Retired.
	var dNewHash [sha256.Size]byte
	for _, p := range c.m.ColumnarParts() {
		if p.Hash != abHash && p.Hash != cHash {
			dNewHash = p.Hash
		}
	}
	c.put("d", 3, "d0001")
	c.purge("d")
	if got := c.m.TakeColumnarChanges(); len(got.Dirty) != 0 || !slices.Equal(got.Retired, [][sha256.Size]byte{dNewHash}) {
		t.Fatalf("purge retiring dirty single-tenant part %x gave %+v, want retired only", dNewHash, got)
	}
}

// TestColumnarDirtyPartsBetweenDrains leaves dirty parts undrained across
// entries, a retirement, and a snapshot install, and drains once.
func TestColumnarDirtyPartsBetweenDrains(t *testing.T) {
	t.Run("a deletion after a mark", func(t *testing.T) {
		c := newColModel(t, vfs.NewMem())
		c.put("a", 1, pks("a", 10)...)
		c.put("b", 1, pks("b", 10)...)
		c.seal("a", "b")
		hash := c.parts()[0].Hash
		c.put("a", 2, "a0000")
		c.purge("b")
		got := c.m.TakeColumnarChanges()
		want := []statemachine.ColumnarDirtyPart{{Hash: hash, HasDeleted: true}}
		if !slices.Equal(got.Dirty, want) || len(got.Retired) != 0 {
			t.Fatalf("TakeColumnarChanges = %+v, want dirty=%+v", got, want)
		}
	})

	retirements := []struct {
		name      string
		mutations func(c *colModel) []logentry.Mutation
	}{
		{"a mark and a purge of the tenant in one entry", func(c *colModel) []logentry.Mutation { return c.purgeMutations("a") }},
		{"a mark and a drop of the table in one entry", func(*colModel) []logentry.Mutation { return dropMutations() }},
	}
	for _, r := range retirements {
		t.Run(r.name, func(t *testing.T) {
			c := newColModel(t, vfs.NewMem())
			c.put("a", 1, pks("a", 10)...)
			c.seal("a")
			hash := c.parts()[0].Hash
			row := c.rows["a"]["a0000"]
			write := logentry.TablePut{Key: colRowKey(t, "a", "a0000"), Value: rowValue(row.rowID, 2)}
			c.apply(append([]logentry.Mutation{write}, r.mutations(c)...)...)
			if n := len(c.parts()); n != 0 {
				t.Fatalf("the table has %d files, want none", n)
			}
			if got := c.m.TakeColumnarChanges(); len(got.Dirty) != 0 || !slices.Equal(got.Retired, [][sha256.Size]byte{hash}) {
				t.Fatalf("TakeColumnarChanges = %+v, want retired=[%x] only", got, hash)
			}
		})
	}

	t.Run("a snapshot install after a mark", func(t *testing.T) {
		src := newColModel(t, vfs.NewMem())
		src.put("b", 1, pks("b", 10)...)
		src.put("b", 2, pks("b", 10)...)
		src.put("b", 3, pks("b", 10)...)
		c := newColModel(t, vfs.NewMem())
		c.put("a", 1, pks("a", 10)...)
		c.seal("a")
		c.put("a", 2, "a0000")
		snap, err := src.m.TakeSnapshot()
		if err != nil {
			t.Fatalf("TakeSnapshot: %v", err)
		}
		err = c.m.InstallSnapshot(snap)
		if err := errors.Join(err, snap.Close()); err != nil {
			t.Fatalf("InstallSnapshot: %v", err)
		}
		if got := c.m.TakeColumnarChanges(); !got.Empty() {
			t.Fatalf("TakeColumnarChanges = %+v, want empty", got)
		}
	})

	t.Run("the order of four parts", func(t *testing.T) {
		c := newColModel(t, vfs.NewMem())
		tenants := []string{"a", "b", "c", "d"}
		for _, tn := range tenants {
			c.put(tn, 1, pks(tn, 10)...)
			c.seal(tn)
		}
		for _, tn := range tenants {
			c.put(tn, 2, tn+"0000")
		}
		got := c.m.TakeColumnarChanges()
		if len(got.Dirty) != len(tenants) || len(got.Retired) != 0 {
			t.Fatalf("TakeColumnarChanges = %+v, want %d dirty parts", got, len(tenants))
		}
		for i := 1; i < len(got.Dirty); i++ {
			if bytes.Compare(got.Dirty[i-1].Hash[:], got.Dirty[i].Hash[:]) >= 0 {
				t.Fatalf("TakeColumnarChanges = %+v, want increasing hashes", got)
			}
		}
	})
}
