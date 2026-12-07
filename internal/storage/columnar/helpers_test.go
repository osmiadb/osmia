package columnar

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// memKV is a KV Store in memory for the tests: a map of the keys, read in
// the order of the keys.
type memKV struct{ m map[string][]byte }

func newMemKV() *memKV { return &memKV{m: map[string][]byte{}} }

func (k *memKV) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	for _, key := range slices.Sorted(maps.Keys(k.m)) {
		if key < string(lower) || (upper != nil && key >= string(upper)) {
			continue
		}
		if err := fn([]byte(key), k.m[key]); err != nil {
			return err
		}
	}
	return nil
}

func (k *memKV) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	keys := slices.Sorted(maps.Keys(k.m))
	for i := len(keys) - 1; i >= 0; i-- {
		key := keys[i]
		if key < string(lower) || (upper != nil && key >= string(upper)) {
			continue
		}
		if err := fn([]byte(key), k.m[key]); err != nil {
			return err
		}
	}
	return nil
}

func (k *memKV) Set(key, value []byte) { k.m[string(key)] = bytes.Clone(value) }
func (k *memKV) Delete(key []byte)     { delete(k.m, string(key)) }

// clone returns a copy of k, as a view of the KV Store at this point.
func (k *memKV) clone() *memKV { return &memKV{m: maps.Clone(k.m)} }

// env runs a Store as the State Machine does, on a KV Store in memory: each
// entry is one batch, a checkpoint makes the batches durable, and the
// durable state is a copy of the KV Store.
type env struct {
	t     testing.TB
	fs    vfs.FS
	pool  *Pool
	kv    *memKV
	s     *Store
	lsn   uint64
	at    time.Time
	batch uint64
	// durable is the KV Store at the last checkpoint, and durableBatch its
	// number of batches.
	durable      *memKV
	durableBatch uint64
}

// t0 is the leader time of the first entry.
var t0 = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

func newEnv(t testing.TB, fsys vfs.FS) *env {
	t.Helper()
	e := &env{t: t, fs: fsys, pool: NewPool(PoolOptions{Clock: clock.Real{}}), kv: newMemKV(), at: t0}
	e.durable = e.kv.clone()
	e.open()
	return e
}

// open opens the Store on the durable state.
func (e *env) open() {
	e.t.Helper()
	s, err := Open(e.fs, "cols", e.durable, Options{Pool: e.pool})
	if err != nil {
		e.t.Fatalf("Open: %v", err)
	}
	e.s, e.kv, e.batch = s, e.durable.clone(), 0
}

// close closes the Store, and fails the test on an error.
func (e *env) close() {
	e.t.Helper()
	if err := e.s.Close(); err != nil {
		e.t.Fatalf("Close: %v", err)
	}
}

// apply applies the mutations as the entry at the next LSN, and returns
// the error of the checks or of the flush.
func (e *env) apply(muts ...logentry.Mutation) error {
	e.t.Helper()
	e.lsn++
	e.at = e.at.Add(time.Second)
	apps := make([]*Append, len(muts))
	var checked []*Append
	for i, m := range muts {
		switch m := m.(type) {
		case logentry.ColumnarAppend:
			ca, err := CheckAppend(i, len(muts), m)
			if err != nil {
				e.lsn--
				return err
			}
			apps[i] = ca
			checked = append(checked, ca)
		case logentry.ColumnarAlterTable:
			if err := CheckAlter(i, len(muts), m); err != nil {
				e.lsn--
				return err
			}
		}
	}
	if err := e.s.CheckAppends(checked); err != nil {
		e.lsn--
		return err
	}
	txn := e.s.Begin(e.lsn, e.at, false)
	for i, m := range muts {
		switch m := m.(type) {
		case logentry.ColumnarAppend:
			txn.Append(apps[i])
		case logentry.ColumnarDelete:
			txn.Delete(m)
		case logentry.ExpireColumnarParts:
			txn.Expire(m)
		case logentry.ColumnarAlterTable:
			txn.Alter(m)
		}
	}
	if err := txn.Finish(false); err != nil {
		return err
	}
	e.commit(txn)
	return nil
}

// mustApply applies the mutations, and fails the test on an error.
func (e *env) mustApply(muts ...logentry.Mutation) {
	e.t.Helper()
	if err := e.apply(muts...); err != nil {
		e.t.Fatalf("apply the entry at LSN %d: %v", e.lsn, err)
	}
}

// commit writes the batch of txn and publishes its versions.
func (e *env) commit(txn *Txn) {
	if txn.Changed() {
		txn.PublishBefore()
	}
	txn.Write(e.kv)
	e.batch++
	if txn.Changed() {
		txn.PublishAfter(e.batch)
	}
}

// checkpoint flushes the MemParts, syncs the Store, and makes the KV Store
// durable.
func (e *env) checkpoint() {
	e.t.Helper()
	txn := e.s.Begin(e.lsn, e.at, false)
	if err := txn.Finish(true); err != nil {
		e.t.Fatalf("flush at LSN %d: %v", e.lsn, err)
	}
	e.commit(txn)
	e.flushKV()
}

// flushKV syncs the Store and makes the batches of the KV Store durable.
func (e *env) flushKV() {
	e.t.Helper()
	if err := e.s.Sync(); err != nil {
		e.t.Fatalf("Sync: %v", err)
	}
	e.durable, e.durableBatch = e.kv.clone(), e.batch
	e.s.AfterFlush(e.batch)
}

// snapshot returns a snapshot of the current state.
func (e *env) snapshot() *Snapshot {
	e.t.Helper()
	sn, err := e.s.Snapshot(e.kv.clone(), e.lsn)
	if err != nil {
		e.t.Fatalf("Snapshot: %v", err)
	}
	return sn
}

// step runs the next step, and reports whether there was one.
func (e *env) step() bool {
	e.t.Helper()
	st, err := e.s.Plan(e.lsn)
	if err != nil {
		e.t.Fatalf("Plan: %v", err)
	}
	if st == nil {
		return false
	}
	defer st.Release()
	if err := st.Run(); err != nil {
		e.t.Fatalf("Run: %v", err)
	}
	ok, err := e.s.Commit(st, e.kv)
	if err != nil {
		e.t.Fatalf("Commit: %v", err)
	}
	if ok {
		e.batch++
		e.s.AfterCommit(st, e.batch)
	}
	return true
}

// steps runs the steps until there is none, and returns their number.
func (e *env) steps() int {
	n := 0
	for e.step() {
		n++
		if n > 1000 {
			e.t.Fatalf("the steps do not end")
		}
	}
	return n
}

// files returns the names of the parts in the directory of the Store.
func (e *env) files() []string {
	e.t.Helper()
	names, err := e.fs.List("cols")
	if err != nil {
		e.t.Fatalf("List: %v", err)
	}
	return names
}

// liveNames returns the names of the parts that the KV Store names.
func (e *env) liveNames() []string {
	var out []string
	for k, v := range e.kv.m {
		p, err := DecodePart([]byte(k), v)
		if err == nil {
			out = append(out, p.Name())
		}
	}
	slices.Sort(out)
	return out
}

// The columns of the test table: the time index, an INT64, a STRING, a
// FLOAT64, a DECIMAL, and an indexed UUID, each other than the time index
// allowing NULL.
var testColumns = []logentry.ColumnarColumnSpec{
	{ColumnID: 1, Kind: kindTimestamp},
	{ColumnID: 2, Kind: kindInt64, Nullable: true},
	{ColumnID: 3, Kind: kindString, Nullable: true},
	{ColumnID: 4, Kind: kindFloat64, Nullable: true},
	{ColumnID: 5, Kind: kindDecimal, Nullable: true, Scale: 2},
	{ColumnID: 6, Kind: kindUUID, Nullable: true, Indexed: true},
	{ColumnID: 7, Kind: kindBool, Nullable: true},
}

// testRow is a row of the test table, from which rowValue builds the value.
type testRow struct {
	time   int64
	n      int64
	s      string
	f      float64
	null   bool
	uuidID byte
}

// rowValue returns the value of r in the encoding of the value of a row.
func rowValue(r testRow) []byte {
	var b []byte
	b = appendField(b, 1, timePayload(r.time))
	if r.null {
		return b
	}
	b = appendField(b, 2, binary.AppendVarint(nil, r.n))
	b = appendField(b, 3, []byte(r.s))
	b = appendField(b, 4, binary.BigEndian.AppendUint64(nil, math.Float64bits(r.f)))
	d := decimal16(binary.BigEndian.AppendUint64(nil, uint64(r.n*7)))
	b = appendField(b, 5, decimalPayload(d[:]))
	u := make([]byte, 16)
	u[15] = r.uuidID
	b = appendField(b, 6, u)
	b = appendField(b, 7, []byte{byte(r.n & 1)})
	return b
}

// appendOf returns the ColumnarAppend of rows to the table of the tenant,
// from the sequence number first. All the rows are in one day.
func appendOf(table uint64, tenant string, first uint64, rows ...testRow) logentry.ColumnarAppend {
	a := logentry.ColumnarAppend{
		TableID: table, PartitionDay: logentry.PartitionDayOf(rows[0].time), HasTenant: tenant != "", Tenant: tenant,
		TimeIndexColumnID: 1, Columns: testColumns, FirstSeq: first,
	}
	for _, r := range rows {
		a.Timestamps = append(a.Timestamps, r.time)
		a.Rows = append(a.Rows, rowValue(r))
	}
	return a
}

// micros returns the microseconds of the day d plus the seconds sec.
func micros(d int32, sec int64) int64 { return int64(d)*logentry.MicrosPerDay + sec*1_000_000 }

// model is the rows of the Columnar Store as the entries define them,
// without a Store.
type model struct {
	rows map[uint64][]modelRow
}

// modelRow is a row of the model, with the columns that its table had at
// the last append or change of the columns of the row.
type modelRow struct {
	Row
	cols map[uint32]bool
}

func newModel() *model { return &model{rows: map[uint64][]modelRow{}} }

// apply applies the mutations of the entry at lsn to m.
func (m *model) apply(t testing.TB, lsn uint64, muts ...logentry.Mutation) {
	t.Helper()
	for i, mu := range muts {
		switch mu := mu.(type) {
		case logentry.ColumnarAppend:
			a, err := CheckAppend(i, len(muts), mu)
			if err != nil {
				t.Fatalf("CheckAppend: %v", err)
			}
			cols := map[uint32]bool{}
			for _, c := range mu.Columns {
				cols[c.ColumnID] = true
			}
			for _, r := range a.Rows {
				r.LSN = lsn
				m.rows[mu.TableID] = append(m.rows[mu.TableID], modelRow{r, cols})
			}
		case logentry.ColumnarDelete:
			m.rows[mu.TableID] = slices.DeleteFunc(m.rows[mu.TableID], func(r modelRow) bool {
				return r.LSN < lsn && (!mu.HasTenant || r.Tenant == mu.Tenant)
			})
		case logentry.ExpireColumnarParts:
			for _, p := range mu.Partitions {
				m.rows[mu.TableID] = slices.DeleteFunc(m.rows[mu.TableID], func(r modelRow) bool {
					return r.LSN < lsn && logentry.PartitionDayOf(r.Time) == p.PartitionDay && r.Time <= p.MaxTimestamp
				})
			}
		case logentry.ColumnarAlterTable:
			// A row loses the values of the dropped columns, and holds the
			// value of the rows from before each column that it lacks.
			cols := map[uint32]bool{}
			for _, c := range mu.Columns {
				cols[c.ColumnID] = true
			}
			rows := m.rows[mu.TableID]
			for j := range rows {
				fields := map[uint32][]byte{}
				for rest := rows[j].Value; len(rest) > 0; {
					f, next, _, err := nextField(rest)
					if err != nil {
						t.Fatalf("the model holds a row that is not valid: %v", err)
					}
					fields[f.column] = f.payload
					rest = next
				}
				var v []byte
				for _, c := range mu.Columns {
					if p, ok := fields[c.ColumnID]; ok {
						v = appendField(v, c.ColumnID, p)
					} else if c.HasOriginDefault && !rows[j].cols[c.ColumnID] {
						v = appendField(v, c.ColumnID, c.OriginDefault)
					}
				}
				rows[j].Value, rows[j].cols = v, cols
			}
		}
	}
}

// sorted returns the rows of the table in the order of a scan: by day, and
// in each day in the order of a part.
func (m *model) sorted(table uint64) []Row {
	var out []Row
	for _, r := range m.rows[table] {
		out = append(out, r.Row)
	}
	slices.SortFunc(out, func(a, b Row) int {
		if c := cmp.Compare(logentry.PartitionDayOf(a.Time), logentry.PartitionDayOf(b.Time)); c != 0 {
			return c
		}
		return compareRows(&a, &b)
	})
	return out
}

// scanAll returns the rows of the table in sn, with every column.
func scanAll(t testing.TB, sn *Snapshot, table uint64, o ScanOptions) []Row {
	t.Helper()
	var out []Row
	if err := sn.Scan(table, o, func(r Row) error {
		out = append(out, r)
		return nil
	}); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return out
}

// sameRows reports how got differs from want, or "".
func sameRows(got, want []Row) string {
	if len(got) != len(want) {
		return fmt.Sprintf("%d rows, want %d", len(got), len(want))
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.Tenant != w.Tenant || g.Time != w.Time || g.Seq != w.Seq || g.LSN != w.LSN || !bytes.Equal(g.Value, w.Value) {
			return fmt.Sprintf("row %d is %+v, want %+v", i, g, w)
		}
	}
	return ""
}
