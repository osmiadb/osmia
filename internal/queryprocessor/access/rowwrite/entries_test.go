package rowwrite

import (
	"errors"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// docs returns a table with the ID id with unique constraints over a column
// that allows NULL and a second column, with a tenant column when tenanted is
// true:
//
//	id INT64 (1), s Nullable(STRING) (2), n INT64 (3), tags Array(STRING) (4),
//	[tn tk_string (5),] PRIMARY KEY (id), [TENANT KEY (tn)]
//	UNIQUE (n, s) (2), UNIQUE (s) (3)
func docs(t testing.TB, id catalog.ObjectID, tenanted bool) codec.Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	cols := []catalog.Column{{Name: "id", Type: int64Type}, {Name: "s", Type: nullString}, {Name: "n", Type: int64Type}, {Name: "tags", Type: arrayOf(stringType)}}
	if tenanted {
		cols = append(cols, catalog.Column{Name: "tn", Type: typestest.Tenant(stringType)})
	}
	for _, c := range cols {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if tenanted {
		tbl.TenantColumn, tbl.TenantType = 5, typestest.TenantTypeID
	}
	if _, err := tbl.AddUnique("_n_s_key", []catalog.ColumnID{3, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.EncodeDescriptor(tbl); err != nil {
		t.Fatal(err)
	}
	return codec.Table{TableRef: catalog.TableRef{Def: tbl, Name: "public.docs"}}
}

// docRow returns a row of docs from r, with values from small sets, so that
// rows share values and the Arrays repeat their elements.
func docRow(r *rand.Rand, tbl codec.Table, id int64) []types.Value {
	s := types.Null()
	if k := r.IntN(4); k > 0 {
		s = types.StringValue([]string{"", "a", "b"}[k-1])
	}
	tags := make([]types.Value, r.IntN(4))
	for i := range tags {
		tags[i] = types.StringValue([]string{"x", "y", "z"}[r.IntN(3)])
	}
	row := []types.Value{types.Int64Value(id), s, types.Int64Value(int64(r.IntN(3) - 1)), types.ArrayValue(tags)}
	if tbl.Def.HasTenant() {
		row = append(row, types.StringValue([]string{"t1", "t2"}[r.IntN(2)]))
	}
	return row
}

// docRowAmong returns a row of docs from r, as docRow does, that keeps the
// unique constraint (n, s) with the rows of others except the row id: its
// s is NULL, or no other row has its n and s, in any tenant.
func docRowAmong(r *rand.Rand, tbl codec.Table, id int64, others map[int64][]types.Value) []types.Value {
	for {
		row := docRow(r, tbl, id)
		if row[1].IsNull() || !slices.ContainsFunc(slices.Collect(maps.Keys(others)), func(k int64) bool {
			o := others[k]
			return k != id && !o[1].IsNull() && o[1].AsString() == row[1].AsString() && o[2].AsInt64() == row[2].AsInt64()
		}) {
			return row
		}
	}
}

// allowAllCheck is a no-op CheckFunc for rowwrite tests that exercise non-CHECK behavior.
func allowAllCheck([]types.Value) error { return nil }

// checked encodes and validates values for tbl using a no-op CheckFunc.
func checked(t *testing.T, tbl codec.Table, values []types.Value) opt.Val[CheckedRow] {
	t.Helper()
	row, err := NewCheckedRow(tbl, values, nil, allowAllCheck)
	if err != nil {
		t.Fatalf("NewCheckedRow(%v): %v", values, err)
	}
	return opt.Some(row)
}

// encoded returns the row of tbl with the values values, as Encode gives
// it.
func encoded(t *testing.T, tbl codec.Table, values []types.Value) *codec.Row {
	t.Helper()
	row, err := codec.Encode(tbl, values)
	if err != nil {
		t.Fatalf("Encode(%v): %v", values, err)
	}
	return &row
}

// stored returns the value of the row r with the row ID id, as a table with
// row IDs stores it.
func stored(r *codec.Row, id uint64) []byte { return codec.PrependRowID(r.Value(), ids.RowID(id)) }

// kvOf decodes a Row back into a KVRow for test fixtures.
func kvOf(t *testing.T, tbl codec.Table, r codec.Row) codec.KVRow {
	t.Helper()
	val := r.Value()
	if r.RowID() != 0 {
		val = codec.PrependRowID(val, r.RowID())
	}
	st, err := tbl.DecodeStored(r.Key(), val)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := st.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	return kv
}

// storedRow returns the row of tbl with the values values as tx stores it,
// with its row ID, as a scan gives it.
func storedRow(t *testing.T, tx TableWriter, tbl codec.Table, values []types.Value) codec.KVRow {
	t.Helper()
	r := encoded(t, tbl, values)
	v, found, err := tx.Get(nil, r.Key())
	if err != nil || !found {
		t.Fatalf("the row %x is not stored: %v", r.Key(), err)
	}
	st, err := tbl.DecodeStored(r.Key(), v)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := st.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	return kv
}

// statement returns the account of a statement of a transaction that does
// not end.
func statement(t *testing.T) *account.Statement {
	return account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
}

// entryKeysIn returns the keys of the unique entries of the table tbl in m.
func entryKeysIn(m *memTxn, tbl codec.Table) []string {
	var out []string
	s := tablekey.UniqueEntryGroupSpan(tbl.Def.ID)
	for k := range m.keys {
		if s.Contains([]byte(k)) {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

// derivedKeys returns the keys of the unique entries of the rows rows of tbl,
// as UniqueKeys gives them.
func derivedKeys(t *testing.T, tbl codec.Table, rows map[int64][]types.Value) []string {
	t.Helper()
	var out []string
	for _, row := range rows {
		keys, err := tbl.UniqueKeys(row)
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range keys {
			out = append(out, string(k))
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// After random inserts, updates that keep or move the primary key, swaps
// of rows, and deletes, each in its own statement or several in one, the
// entries of the indexes and of the unique constraint are the entries that
// the rows give: no entry of an old row stays, and no entry of a row is
// missing. A swap gives a row the key and the values that another row of the
// same statement leaves, so its entries are the entries that the other row
// removes.
func TestTheEntriesAreTheEntriesOfTheRows(t *testing.T) {
	for _, tenanted := range []bool{false, true} {
		r := rand.New(rand.NewPCG(seed, 7))
		tbl := docs(t, 9, tenanted)
		m := &memTxn{keys: map[string][]byte{}}
		rows := map[int64][]types.Value{}
		// free returns a primary key that no row has. The steps keep at
		// most 16 rows of the 24 keys.
		free := func() int64 {
			for {
				if id := int64(r.IntN(24)); rows[id] == nil {
					return id
				}
			}
		}
		some := func() int64 {
			ids := slices.Sorted(maps.Keys(rows))
			return ids[r.IntN(len(ids))]
		}
		for step := range 600 {
			var changes []Change
			next := maps.Clone(rows)
			op := r.IntN(10)
			if len(rows) >= 16 && op < 3 {
				op = 3
			}
			switch {
			case len(rows) < 2 || op < 3:
				id := free()
				next[id] = docRowAmong(r, tbl, id, next)
				changes = append(changes, Change{New: checked(t, tbl, next[id])})
				if id2 := free(); id2 != id && op == 0 {
					next[id2] = docRowAmong(r, tbl, id2, next)
					changes = append(changes, Change{New: checked(t, tbl, next[id2]), N: 1})
				}
			case op < 5:
				id := some()
				delete(next, id)
				changes = append(changes, Change{Old: opt.Some(storedRow(t, m, tbl, rows[id]))})
			case op < 8:
				id, to := some(), some()
				if to != id {
					delete(next, id)
					to = free()
				}
				next[to] = docRowAmong(r, tbl, to, next)
				if tenanted {
					next[to][4] = rows[id][4]
				}
				changes = append(changes, Change{Old: opt.Some(storedRow(t, m, tbl, rows[id])), New: checked(t, tbl, next[to])})
			default:
				a, b := some(), some()
				if a == b {
					continue
				}
				// a takes the key and the values of b, and b takes the key
				// of a with new values.
				next[b] = rows[b]
				next[a] = docRowAmong(r, tbl, a, next)
				changes = append(changes,
					Change{Old: opt.Some(storedRow(t, m, tbl, rows[a])), New: checked(t, tbl, rows[b])},
					Change{Old: opt.Some(storedRow(t, m, tbl, rows[b])), New: checked(t, tbl, next[a]), N: 1})
			}
			if err := Apply(m, statement(t), &tbl, "the rows", changes...); err != nil {
				t.Fatalf("tenanted %v, step %d: Apply = %v", tenanted, step, err)
			}
			rows = next
			if got, want := entryKeysIn(m, tbl), derivedKeys(t, tbl, rows); !slices.Equal(got, want) {
				t.Fatalf("tenanted %v, step %d: the entries are\n%x\nwant the entries of the rows\n%x", tenanted, step, got, want)
			}
		}
	}
}

// The entries of a row hold the values of the columns of each unique
// constraint with the primary key, including NULL as NULL.
func TestTheEntriesOfARowHoldItsValuesAndItsPrimaryKey(t *testing.T) {
	tbl := docs(t, 9, false)
	unique := func(values ...tablekey.EntryValue) string {
		k, err := tablekey.UniqueEntryKey(9, 2, keyspace.NoTenant(), values, []tablekey.Value{tablekey.Int64(7)})
		if err != nil {
			t.Fatal(err)
		}
		return string(k)
	}
	n := tablekey.EntryOf(tablekey.Int64(2), false)
	keys, err := tbl.UniqueKeys([]types.Value{types.Int64Value(7), types.Null(), types.Int64Value(2), types.ArrayValue(nil)})
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, len(keys))
	for i, k := range keys {
		got[i] = string(k)
	}
	want := []string{unique(n, tablekey.EntryNull(false))}
	if !slices.Equal(got, want) {
		t.Errorf("the unique entries are\n%x\nwant\n%x", got, want)
	}
}

// writeRecorder is a memTxn that records the keys of its puts and deletes.
type writeRecorder struct {
	memTxn
	wrote []string
}

func (w *writeRecorder) Put(key, value []byte) error {
	w.wrote = append(w.wrote, string(key))
	return w.memTxn.Put(key, value)
}

func (w *writeRecorder) Delete(key []byte) error {
	w.wrote = append(w.wrote, string(key))
	return w.memTxn.Delete(key)
}

func (w *writeRecorder) PutRow(key, value []byte, _ txn.Rows) error { return w.Put(key, value) }
func (w *writeRecorder) DeleteRow(key []byte, _ txn.Rows) error     { return w.Delete(key) }

// A change of a row writes the unique entries that it changes and no other: a
// unique constraint whose columns keep their values gets no write, so the
// change does not conflict with the reads of that constraint.
func TestAChangeWritesOnlyTheEntriesThatItChanges(t *testing.T) {
	tbl := docs(t, 9, false)
	if _, err := tbl.Def.AddUnique("_s_key", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	w := &writeRecorder{memTxn: memTxn{keys: map[string][]byte{}}}
	old := []types.Value{types.Int64Value(1), types.StringValue("a"), types.Int64Value(0), types.ArrayValue([]types.Value{types.StringValue("x")})}
	if err := Apply(w, statement(t), &tbl, "the rows", Change{New: checked(t, tbl, old)}); err != nil {
		t.Fatal(err)
	}
	w.wrote = nil
	next := slices.Clone(old)
	next[2] = types.Int64Value(1)
	if err := Apply(w, statement(t), &tbl, "the rows", Change{Old: opt.Some(storedRow(t, w, tbl, old)), New: checked(t, tbl, next)}); err != nil {
		t.Fatal(err)
	}
	byUnique := func(id uint64) keyspace.Span {
		s, err := tablekey.UniqueEntrySpan(9, ids.ConstraintID(id), keyspace.NoTenant().Scope())
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	counts := map[string]int{}
	for _, k := range w.wrote {
		for name, s := range map[string]keyspace.Span{"_n_s_key": byUnique(2), "_s_key": byUnique(3)} {
			if s.Contains([]byte(k)) {
				counts[name]++
			}
		}
	}
	// n is in _n_s_key alone: it removes one entry and writes one; _s_key is untouched.
	if want := map[string]int{"_n_s_key": 2}; !maps.Equal(counts, want) {
		t.Errorf("the writes of the change of n are %v, want %v", counts, want)
	}
}

// A row whose unique entry has a key over 4 KiB fails with INVALID_VALUE. A
// key of exactly 4 KiB is written.
func TestAnEntryOverTheLimitOfAKeyFails(t *testing.T) {
	tbl := docs(t, 9, false)
	// at returns the row whose unique entry has exactly size bytes.
	at := func(size int) []types.Value {
		for n := size; n > 0; n-- {
			row := []types.Value{types.Int64Value(1), types.StringValue(strings.Repeat("k", n)), types.Int64Value(0), types.ArrayValue(nil)}
			keys, err := tbl.UniqueKeys(row)
			if err != nil {
				t.Fatal(err)
			}
			if len(keys[0]) == size {
				return row
			}
		}
		t.Fatalf("no row has an entry of %d bytes", size)
		return nil
	}
	m := &memTxn{keys: map[string][]byte{}}
	if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: checked(t, tbl, at(codec.KeyMaxBytes))}); err != nil {
		t.Errorf("Apply of a row with an entry of %d bytes = %v", codec.KeyMaxBytes, err)
	}
	over := at(codec.KeyMaxBytes + 1)
	m = &memTxn{keys: map[string][]byte{}}
	err := Apply(m, statement(t), &tbl, "VALUES", Change{New: checked(t, tbl, over)})
	wantReason(t, "Apply of a row with an entry over the limit", err, reasons.InvalidValue)
}

// The check of a set gets each entry that the changes of a statement add to
// the set, after the statement wrote every change, so it reads the entries
// of every row of the statement. An entry that the change keeps is not
// checked again. The failure of the check fails the statement.
func TestTheCheckOfASetGetsTheEntriesAfterEveryChange(t *testing.T) {
	tbl := docs(t, 9, false)
	sets, err := uniqueEntrySets(tbl.Def)
	if err != nil {
		t.Fatal(err)
	}
	unique := len(sets) - 1
	m := &memTxn{keys: map[string][]byte{}}
	both := map[int64][]types.Value{1: rowsOf(1), 2: rowsOf(2)}
	all := len(derivedKeys(t, tbl, both))
	var checkedEntries []string
	sets[unique].verify = func(tx TableWriter, _ *account.Statement, _ codec.Table, e writtenEntry) error {
		checkedEntries = append(checkedEntries, string(e.key))
		if got := len(entryKeysIn(m, tbl)); got != all {
			t.Errorf("the check of %x ran when the table had %d entries, want the %d entries of both rows", e.key, got, all)
		}
		return nil
	}
	changes := []Change{{New: checked(t, tbl, rowsOf(1))}, {New: checked(t, tbl, rowsOf(2)), N: 1}}
	if err := apply(m, statement(t), &tbl, "VALUES", sets, changes); err != nil {
		t.Fatal(err)
	}
	want := derivedKeys(t, tbl, both)
	slices.Sort(checkedEntries)
	if !slices.Equal(checkedEntries, want) {
		t.Errorf("the check got the entries\n%x\nwant the entries of the unique constraint of both rows\n%x", checkedEntries, want)
	}

	checkedEntries = nil
	moved := rowsOf(1)
	moved[3] = types.ArrayValue(nil)
	if err := apply(m, statement(t), &tbl, "the rows", sets, []Change{{Old: opt.Some(storedRow(t, m, tbl, rowsOf(1))), New: checked(t, tbl, moved)}}); err != nil {
		t.Fatal(err)
	}
	if len(checkedEntries) != 0 {
		t.Errorf("a change that keeps the entry of the unique constraint has it checked again: %x", checkedEntries)
	}

	refused := errors.New("refused")
	sets[unique].verify = func(TableWriter, *account.Statement, codec.Table, writtenEntry) error { return refused }
	err = apply(m, statement(t), &tbl, "VALUES", sets, []Change{{New: checked(t, tbl, rowsOf(3))}})
	if !errors.Is(err, refused) {
		t.Errorf("apply with a check that fails = %v, want the failure of the check", err)
	}
}

// rowsOf returns the row of docs, without a tenant column, with the primary
// key id.
func rowsOf(id int64) []types.Value {
	return []types.Value{types.Int64Value(id), types.StringValue("s"), types.Int64Value(id), types.ArrayValue([]types.Value{types.StringValue("x")})}
}
