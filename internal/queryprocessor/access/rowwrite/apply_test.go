package rowwrite

import (
	"bytes"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// writeCounter is a TableWriter with no row. It counts puts and deletes, and
// hands out row IDs in order.
type writeCounter struct{ puts, deletes, rowIDs int }

func (w *writeCounter) TakeRowID(catalog.ObjectID, keyspace.Tenant) (uint64, error) {
	w.rowIDs++
	return uint64(w.rowIDs), nil
}

func (w *writeCounter) Get(catalog.ReadSource, []byte) ([]byte, bool, error) { return nil, false, nil }
func (w *writeCounter) Lookup([]byte) ([]byte, bool, error)                  { return nil, false, nil }
func (w *writeCounter) RecordReadKey(catalog.ReadSource, []byte) error       { return nil }
func (w *writeCounter) Scan(catalog.ReadSource, []byte, []byte, func(key, value []byte) error) error {
	return nil
}
func (w *writeCounter) Put(_, _ []byte) error                     { w.puts++; return nil }
func (w *writeCounter) Delete([]byte) error                       { w.deletes++; return nil }
func (w *writeCounter) PutRow(_, _ []byte, _ txn.Rows) error      { w.puts++; return nil }
func (w *writeCounter) DeleteRow(_ []byte, _ txn.Rows) error      { w.deletes++; return nil }
func (w *writeCounter) DeleteRange([]byte, opt.Val[[]byte]) error { return nil }
func (w *writeCounter) SetBitmapBit([]byte, uint16) error         { return nil }
func (w *writeCounter) ClearBitmapBit([]byte, uint16) error       { return nil }
func (w *writeCounter) Wrote([]byte) bool                         { return false }
func (w *writeCounter) Require(txn.Precondition)                  {}
func (w *writeCounter) Truncated(*catalog.Table, tenant.Key)      {}
func (w *writeCounter) HasTruncated(catalog.ObjectID, tenant.Key) bool {
	return false
}

// recordingBitmapMemTxn wraps bitmapMemTxn and records point reads so tests
// can verify which keys decided a failure.
type recordingBitmapMemTxn struct {
	*bitmapMemTxn
	readKeys [][]byte
}

func newRecordingBitmapMemTxn() *recordingBitmapMemTxn {
	return &recordingBitmapMemTxn{bitmapMemTxn: newBitmapMemTxn()}
}

func (m *recordingBitmapMemTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	m.readKeys = append(m.readKeys, bytes.Clone(key))
	return m.bitmapMemTxn.Get(src, key)
}

func (m *recordingBitmapMemTxn) RecordReadKey(src catalog.ReadSource, key []byte) error {
	m.readKeys = append(m.readKeys, bytes.Clone(key))
	return m.bitmapMemTxn.RecordReadKey(src, key)
}

func (m *recordingBitmapMemTxn) TakeRowID(tableID catalog.ObjectID, ten keyspace.Tenant) (uint64, error) {
	key, err := tablekey.RowIdCounterKey(tableID, ten)
	if err != nil {
		return 0, err
	}
	next := m.counters[string(key)] + 1
	m.counters[string(key)] = next
	return next, nil
}

func (m *recordingBitmapMemTxn) resetCounters() {
	m.readKeys = nil
	m.bitmapMemTxn.resetCounters()
}

func (m *recordingBitmapMemTxn) readKey(key []byte) bool {
	for _, k := range m.readKeys {
		if bytes.Equal(k, key) {
			return true
		}
	}
	return false
}

// The loops of Apply pass each write through the account of the statement.
// When the transaction ended, Apply stops at the first check, after 1024
// writes of small rows, and returns the error of the end.
func TestApplyStopsAtTheEndOfItsTransaction(t *testing.T) {
	tbl := accounts(t, 9)
	rows := make([]codec.Row, 3000)
	checkedRows := make([]CheckedRow, 3000)
	for i := range rows {
		vals := []types.Value{types.Int64Value(int64(i)), types.StringValue("o"), types.Int64Value(0), types.BoolValue(true), types.Null()}
		cr := checked(t, tbl, vals)
		c, _ := cr.Get()
		checkedRows[i] = c
		rows[i] = c.Row().WithRowID(ids.RowID(i + 1))
	}
	for _, c := range []struct {
		name   string
		change func(i int) Change
		writes func(w *writeCounter) int
	}{
		{"inserts", func(i int) Change { return Change{New: opt.Some(checkedRows[i]), N: i} }, func(w *writeCounter) int { return w.puts }},
		{"removals", func(i int) Change { return Change{Old: opt.Some(kvOf(t, tbl, rows[i])), N: i} }, func(w *writeCounter) int { return w.deletes }},
	} {
		end := errors.New("the snapshot ended")
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return end }).Statement()
		changes := make([]Change, len(rows))
		for i := range changes {
			changes[i] = c.change(i)
		}
		w := &writeCounter{}
		err := Apply(w, acct, &tbl, "the rows", changes...)
		if !errors.Is(err, end) || c.writes(w) != 1024 {
			t.Errorf("Apply of %d %s = %v after %d writes, want the end after 1024", len(rows), c.name, err, c.writes(w))
		}
	}
}

// selfLinked returns a table with a unique constraint, a bitmap index, and
// an ENFORCED link to itself:
//
//	id INT64 (1), code STRING (2), name STRING (3), parent Nullable(INT64) (4),
//	PRIMARY KEY (id), UNIQUE (code), INDEX (name), INDEX (parent),
//	LINK p (parent) TO the table itself ENFORCED
func selfLinked(t *testing.T) codec.Table {
	t.Helper()
	def := catalog.NewTable(30)
	for _, c := range []catalog.Column{{Name: "id", Type: int64Type}, {Name: "code", Type: stringType}, {Name: "name", Type: stringType}, {Name: "parent", Type: nullInt64}} {
		if _, err := def.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddUnique("code_key", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	for _, col := range []catalog.ColumnID{3, 4} {
		if _, err := def.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := def.AddLink(catalog.Link{Name: "p", Columns: []catalog.ColumnID{4}, TargetTable: 30, TargetSchema: "public", TargetName: "nodes", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	return codec.Prepare(catalog.TableRef{Def: def, Name: "public.nodes", Links: &catalog.Links{
		TableTargets: []catalog.TableTarget{{Def: def, Name: "public.nodes", Link: def.Links[0], Columns: []int{3}}},
	}})
}

// node returns the row of selfLinked with the values, and no parent for a
// parent of 0.
func node(t *testing.T, tbl codec.Table, id int64, code, name string, parent int64) opt.Val[CheckedRow] {
	p := types.Null()
	if parent != 0 {
		p = types.Int64Value(parent)
	}
	return checked(t, tbl, []types.Value{types.Int64Value(id), types.StringValue(code), types.StringValue(name), p})
}

// ApplyRow checks the row before it writes it. A row that fails a check of
// its primary key, of its unique constraint, of the size of a key of its
// index or of its constraint, or of its link leaves every key, every bit of
// the bitmaps, and the row ID counter as they were, and the row is not
// half written. The reads that decided the failure stay reads of the
// transaction. A row whose link names the row itself, or a row that an
// earlier call wrote, passes.
func TestApplyRowWritesNothingForARowThatFails(t *testing.T) {
	tbl := selfLinked(t)
	m := newRecordingBitmapMemTxn()
	acct := statement(t)
	if err := ApplyRow(m, acct, &tbl, "VALUES", Change{New: node(t, tbl, 1, "a", "n", 0)}); err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("x", codec.KeyMaxBytes)
	key1, _ := node(t, tbl, 1, "b", "n", 0).Get()
	key9, _ := node(t, tbl, 9, "z", "n", 0).Get()
	for _, c := range []struct {
		name string
		row  opt.Val[CheckedRow]
		want reasons.Error
		read []byte
	}{
		{"the primary key of another row", node(t, tbl, 1, "b", "n", 0), reasons.UniqueViolation, key1.Key()},
		{"the code of another row", node(t, tbl, 2, "a", "n", 0), reasons.UniqueViolation, nil},
		{"a code over the limit of a key", node(t, tbl, 2, long, "n", 0), reasons.InvalidValue, nil},
		{"a name over the limit of a key", node(t, tbl, 2, "b", long, 0), reasons.InvalidValue, nil},
		{"a parent that does not exist", node(t, tbl, 2, "b", "n", 9), reasons.ReferenceViolation, key9.Key()},
	} {
		keys, counters := maps.Clone(m.keys), maps.Clone(m.counters)
		m.resetCounters()
		err := ApplyRow(m, acct, &tbl, "VALUES", Change{New: c.row, N: 3})
		wantReason(t, c.name, err, c.want)
		if !maps.EqualFunc(keys, m.keys, bytes.Equal) || !maps.Equal(counters, m.counters) || len(m.puts) != 0 || len(m.bitmapOps) != 0 {
			t.Errorf("%s: ApplyRow wrote %d keys and %d bits, and the counters went from %v to %v", c.name, len(m.puts), len(m.bitmapOps), counters, m.counters)
		}
		if c.read != nil && !m.readKey(c.read) {
			t.Errorf("%s: the transaction did not read the key %x that decided the failure", c.name, c.read)
		}
	}
	// A change of a row that would take the code of another row leaves the
	// row with its entries and its bits.
	if err := ApplyRow(m, acct, &tbl, "VALUES", Change{New: node(t, tbl, 2, "b", "n", 0)}); err != nil {
		t.Fatal(err)
	}
	keys := maps.Clone(m.keys)
	m.resetCounters()
	old := storedRow(t, m, tbl, func() []types.Value { r, _ := node(t, tbl, 2, "b", "n", 0).Get(); return r.Values() }())
	wantReason(t, "a change to the code of another row", ApplyRow(m, acct, &tbl, "VALUES", Change{Old: opt.Some(old), New: node(t, tbl, 2, "a", "m", 0)}), reasons.UniqueViolation)
	if !maps.EqualFunc(keys, m.keys, bytes.Equal) || len(m.bitmapOps) != 0 {
		t.Errorf("a change that failed edited %d bits, and the keys changed: %v", len(m.bitmapOps), !maps.EqualFunc(keys, m.keys, bytes.Equal))
	}
	for _, c := range []struct {
		name string
		row  opt.Val[CheckedRow]
	}{
		{"a row that names itself", node(t, tbl, 5, "e", "n", 5)},
		{"a row that names an earlier row", node(t, tbl, 6, "f", "n", 1)},
	} {
		if err := ApplyRow(m, acct, &tbl, "VALUES", Change{New: c.row}); err != nil {
			t.Errorf("%s: ApplyRow = %v, want nil", c.name, err)
		}
	}
	if got := m.counters; len(got) != 1 || slices.Collect(maps.Values(got))[0] != 4 {
		t.Errorf("the row ID counter is %v after 4 rows that passed, want 4", got)
	}
}
