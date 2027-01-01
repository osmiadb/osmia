package rowwrite

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// wantReason fails the test when err is not the error want of the list.
func wantReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Errorf("%s = %v, want the error %s", what, err, want.Reason())
	}
}

// sink is a txn.RowWriter that keeps what a Builder writes.
type sink struct {
	puts    map[string][]byte
	deleted map[string]bool
	origins map[string][]byte
	edits   map[string][2][]uint16
	dropped func([]byte) bool
	touched map[catalog.ObjectID]bool
}

func newSink() *sink {
	return &sink{puts: map[string][]byte{}, deleted: map[string]bool{}, origins: map[string][]byte{}, edits: map[string][2][]uint16{}}
}

func (s *sink) Put(key, value []byte) error {
	s.puts[string(key)] = value
	delete(s.deleted, string(key))
	return nil
}

func (s *sink) Delete(key []byte) error {
	delete(s.puts, string(key))
	s.deleted[string(key)] = true
	return nil
}

func (s *sink) PutRow(key, value []byte, r txn.Rows) error {
	if err := s.Put(key, value); err != nil {
		return err
	}
	s.origins[string(key)] = r.From()
	return nil
}

func (s *sink) DeleteRow(key []byte, r txn.Rows) error {
	if err := s.Delete(key); err != nil {
		return err
	}
	s.origins[string(key)] = r.From()
	return nil
}

func (s *sink) SetBitmapBit(key []byte, offset uint16) error {
	e := s.edits[string(key)]
	e[0] = append(e[0], offset)
	s.edits[string(key)] = e
	return nil
}

func (s *sink) ClearBitmapBit(key []byte, offset uint16) error {
	e := s.edits[string(key)]
	e[1] = append(e[1], offset)
	s.edits[string(key)] = e
	return nil
}

func (s *sink) RecordRebuildRead(catalog.ReadSource, commitrequest.Range, opt.Val[int]) error {
	return nil
}

func (s *sink) IsDropped(key []byte) bool {
	return s.dropped != nil && s.dropped(key)
}

func (s *sink) TouchesTable(id catalog.ObjectID) bool {
	return s.touched[id]
}

// pkOf returns the bytes of the primary key of the row r of tbl, as the row
// ID map holds them.
func pkOf(t *testing.T, tbl codec.Table, r *codec.Row) []byte {
	t.Helper()
	_, _, pk, err := tablekey.DecodeTableRowPrefix(r.Key(), tbl.Def.TenantTypeID())
	if err != nil {
		t.Fatal(err)
	}
	return pk
}

// buildRows builds the changes of rows of tbl again with the definition
// def through a Builder whose DEFAULT is 8 for each column, on the state
// before, and returns what it wrote. It fails the test when the build
// fails.
func buildRows(t *testing.T, tbl codec.Table, def *catalog.Table, before map[string][]byte, changes ...txn.RowChange) *sink {
	t.Helper()
	s, err := buildRowsErr(tbl, def, before, changes...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// buildRowsErr is buildRows, and returns the failure of the build.
func buildRowsErr(tbl codec.Table, def *catalog.Table, before map[string][]byte, changes ...txn.RowChange) (*sink, error) {
	s := newSink()
	b := Builder{Default: func(_ *catalog.Table, c catalog.Column) (types.Value, error) {
		if c.Default == nil {
			return types.Null(), nil
		}
		return types.Int64Value(8), nil
	}}
	get := func(key []byte) ([]byte, bool, error) {
		v, ok := before[string(key)]
		return v, ok, nil
	}
	return s, b.Rows(&rows{t: &tbl}, def, changes, get, s)
}

// originOf returns the bytes of the value v of the column c of the rows
// before ADD COLUMN added it, as the catalog keeps them.
func originOf(t testing.TB, c catalog.Column, v types.Value) []byte {
	t.Helper()
	if v.IsNull() {
		return nil
	}
	b, err := codec.OriginDefaultIdent(catalog.KindTable, "public.t", identOf("public", "t"), c, v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// withAdded returns a copy of the definition of tbl without its column note
// (ID 5), and with the column extra (ID 6) of the type typ, which ADD COLUMN
// added with the value origin of the rows before it and a DEFAULT.
func withAdded(t testing.TB, tbl codec.Table, typ types.Type, origin types.Value) *catalog.Table {
	t.Helper()
	def := tbl.Def.Clone()
	def.Columns = def.Columns[:4]
	c := catalog.Column{ID: 6, Name: "extra", Type: typ, Default: &catalog.Expression{SQL: "8"}, HasOriginDefault: true}
	c.OriginDefault = originOf(t, c, origin)
	def.Columns = append(def.Columns, c)
	def.MaxColumnID = 6
	return def
}

// A row built again with a new definition keeps the values of its columns
// by their IDs. A column that the definition added has the value of the
// rows before it in a row that an UPDATE wrote, and its DEFAULT in a row
// that an INSERT wrote. A delete of a row before the transaction, and of a
// row that the transaction inserted, stays a delete. The origin of each
// write stays.
func TestBuilderBuildsEachRowWithTheDefinitionOfTheCommit(t *testing.T) {
	tbl := accounts(t, 9)
	row := func(id int64, owner string) []types.Value {
		return []types.Value{types.Int64Value(id), types.StringValue(owner), types.Int64Value(10), types.BoolValue(true), types.StringValue("n")}
	}
	before := map[string][]byte{}
	for _, id := range []int64{1, 3} {
		r := encoded(t, tbl, row(id, "before"))
		before[string(r.Key())] = stored(r, uint64(id))
	}
	updated := encoded(t, tbl, row(1, "updated"))
	inserted := encoded(t, tbl, row(2, "inserted"))
	removed := encoded(t, tbl, row(3, "before"))
	gone := encoded(t, tbl, row(4, "gone"))
	def := withAdded(t, tbl, nullInt64, types.Int64Value(7))
	got := buildRows(t, tbl, def, before,
		txn.RowChange{Key: updated.Key(), Value: stored(updated, 1), Origin: updated.Key()},
		txn.RowChange{Key: inserted.Key(), Value: stored(inserted, 2)},
		txn.RowChange{Key: removed.Key(), Deleted: true, Origin: removed.Key()},
		txn.RowChange{Key: gone.Key(), Deleted: true},
	)
	next := codec.Table{TableRef: catalog.TableRef{Def: def, Name: tbl.Name}}
	mapKey := func(rowID uint64) string {
		k, err := tablekey.RowIdMapKey(tbl.Def.ID, keyspace.NoTenant(), ids.RowID(rowID))
		if err != nil {
			t.Fatal(err)
		}
		return string(k)
	}
	want := map[string][]byte{
		string(updated.Key()):  stored(encoded(t, next, append(row(1, "updated")[:4], types.Int64Value(7))), 1),
		string(inserted.Key()): stored(encoded(t, next, append(row(2, "inserted")[:4], types.Int64Value(8))), 2),
		mapKey(2):              pkOf(t, tbl, inserted),
	}
	if !maps.EqualFunc(got.puts, want, bytes.Equal) {
		t.Errorf("the puts are %x, want %x", got.puts, want)
	}
	if !got.deleted[string(removed.Key())] || !got.deleted[string(gone.Key())] || !got.deleted[mapKey(3)] || len(got.deleted) != 3 {
		t.Errorf("the deletes are %v, want the keys of the rows 3 and 4, and the row ID map entry of the row 3", got.deleted)
	}
	if !bytes.Equal(got.origins[string(updated.Key())], updated.Key()) || got.origins[string(inserted.Key())] != nil || !bytes.Equal(got.origins[string(removed.Key())], removed.Key()) {
		t.Errorf("the origins are %x, want the key of the update and of the delete, and none for the insert", got.origins)
	}

	strict := withAdded(t, tbl, int64Type, types.Int64Value(7))
	strict.Columns[4].Default = nil
	_, err := buildRowsErr(tbl, strict, before, txn.RowChange{Key: inserted.Key(), Value: stored(inserted, 2)})
	wantReason(t, "an INSERT with no value of an added column that does not allow NULL", err, reasons.NotNullViolation)
	if _, err := buildRowsErr(tbl, strict, before, txn.RowChange{Key: updated.Key(), Value: stored(updated, 1), Origin: updated.Key()}); err != nil {
		t.Errorf("an UPDATE takes the value of the rows before the column: %v", err)
	}
}

// A row that ADD COLUMN did not see reads the value of the rows before the
// column, and an explicit NULL of the column stays NULL.
func TestARowWithoutAFieldOfAnAddedColumnReadsTheValueOfTheRowsBeforeIt(t *testing.T) {
	tbl := accounts(t, 9)
	values := []types.Value{types.Int64Value(1), types.StringValue("o"), types.Int64Value(10), types.BoolValue(true), types.StringValue("n")}
	row := encoded(t, tbl, values)
	for _, c := range []struct {
		name   string
		typ    types.Type
		origin types.Value
	}{
		{"a value", int64Type, types.Int64Value(7)},
		{"NULL", nullInt64, types.Null()},
		{"an empty STRING", nullString, types.StringValue("")},
	} {
		next := codec.Prepare(catalog.TableRef{Def: withAdded(t, tbl, c.typ, c.origin), Name: tbl.Name})
		st, err := next.DecodeStored(row.Key(), row.Value())
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		kv, err := st.Row(nil, codec.Every())
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		got := kv.Values()
		if !types.Equal(got[4], c.origin) || got[4].IsNull() != c.origin.IsNull() {
			t.Errorf("%s: the added column reads %v, want %v", c.name, got[4], c.origin)
		}
	}
	next := codec.Table{TableRef: catalog.TableRef{Def: withAdded(t, tbl, nullInt64, types.Int64Value(7)), Name: tbl.Name}}
	explicit := encoded(t, next, append(values[:4:4], types.Null()))
	stExp, err := next.DecodeStored(explicit.Key(), explicit.Value())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := stExp.Row(nil, codec.Every()); err != nil || !got.Values()[4].IsNull() {
		t.Errorf("a row with an explicit NULL reads %v, %v, want NULL", got.Values(), err)
	}
	broken := withAdded(t, tbl, int64Type, types.Int64Value(7))
	broken.Columns[4].OriginDefault = []byte{3, 1}
	if _, err := (codec.Table{TableRef: catalog.TableRef{Def: broken}}).DecodeStored(row.Key(), row.Value()); err == nil {
		t.Error("DecodeStored with broken bytes of the rows before a column: no error")
	}
}

// A Struct of a row built again takes the fields of the type at the commit
// by their IDs: a dropped field is gone, a renamed field keeps its value,
// and an added field is NULL, also inside an Array.
func TestBuilderProjectsAStructByTheIDsOfItsFields(t *testing.T) {
	address := typestest.Must(types.StructOf([]types.Field{{Name: "city", Type: stringType}, {Name: "zip", Type: nullString}}))
	typ, last, err := typestest.Must(types.ArrayOf(address)).GiveFieldIDs(0)
	if err != nil {
		t.Fatal(err)
	}
	def := catalog.NewTable(12)
	for _, c := range []catalog.Column{{Name: "id", Type: int64Type}, {Name: "places", Type: typ}} {
		if _, err := def.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tbl := codec.Table{TableRef: catalog.TableRef{Def: def, Name: "public.places"}}
	place := func(fields ...types.Value) types.Value {
		return types.ArrayValue([]types.Value{types.StructValue(fields)})
	}
	row := encoded(t, tbl, []types.Value{types.Int64Value(1), place(types.StringValue("Kyoto"), types.StringValue("600"))})

	evolved := def.Clone()
	next, err := evolved.Columns[1].Type.DropStructField([]string{"zip"})
	if err != nil {
		t.Fatal(err)
	}
	if next, err = next.RenameStructField([]string{"city"}, "town"); err != nil {
		t.Fatal(err)
	}
	if next, last, err = next.AddStructField([]string{"zip"}, nullString, last); err != nil {
		t.Fatal(err)
	}
	evolved.Columns[1].Type, evolved.Columns[1].MaxFieldID = next, last
	got := buildRows(t, tbl, evolved, map[string][]byte{string(row.Key()): stored(row, 1)}, txn.RowChange{Key: row.Key(), Value: stored(row, 1), Origin: row.Key()})
	want := stored(encoded(t, codec.Table{TableRef: catalog.TableRef{Def: evolved, Name: tbl.Name}}, []types.Value{types.Int64Value(1), place(types.StringValue("Kyoto"), types.Null())}), 1)
	if v := got.puts[string(row.Key())]; !bytes.Equal(v, want) {
		t.Errorf("the row builds %x, want %x: the city by its ID, and no value of the dropped zip in the new zip", v, want)
	}
}

// items returns a table with the ID 15, two bitmap indexes, and a unique
// constraint:
//
//	id INT64 (1), status Nullable(STRING) (2), score Nullable(INT64) (3),
//	code Nullable(STRING) (4), note Nullable(STRING) (5), PRIMARY KEY (id),
//	INDEX (status), INDEX (score), UNIQUE (code)
func items(t *testing.T) codec.Table {
	t.Helper()
	def := catalog.NewTable(15)
	for _, c := range []catalog.Column{{Name: "id", Type: int64Type}, {Name: "status", Type: nullString}, {Name: "score", Type: nullInt64}, {Name: "code", Type: nullString}, {Name: "note", Type: nullString}} {
		if _, err := def.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, col := range []catalog.ColumnID{2, 3} {
		if _, err := def.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := def.AddUnique("code_key", []catalog.ColumnID{4}); err != nil {
		t.Fatal(err)
	}
	return codec.Prepare(catalog.TableRef{Def: def, Name: "public.items"})
}

// itemRow returns a row of items with the ID id and values from r.
func itemRow(r *rand.Rand, id int64) []types.Value {
	pick := func(vs ...string) types.Value {
		if i := r.IntN(len(vs) + 1); i < len(vs) {
			return types.StringValue(vs[i])
		}
		return types.Null()
	}
	score := types.Null()
	if r.IntN(4) > 0 {
		score = types.Int64Value(r.Int64N(4))
	}
	return []types.Value{types.Int64Value(id), pick("open", "closed", "held"), score, types.StringValue(fmt.Sprintf("c%d-%d", id, r.IntN(1000))), pick("a", "b")}
}

// run is a run of statements on items in one transaction: what the run
// changes, and the requests of its commit.
type run struct {
	tbl  codec.Table
	base map[string][]byte
	lead *accessTestLeader
	tx   *txn.Tx
	// ids are the IDs of the rows as the transaction reads them.
	ids map[int64]bool
}

// newWrites returns a run on a state with the rows of the IDs ids of tbl.
func newWrites(t *testing.T, tbl codec.Table, r *rand.Rand, ids ...int64) *run {
	t.Helper()
	w := &run{tbl: tbl, base: map[string][]byte{}, lead: &accessTestLeader{counters: map[string]uint64{}}}
	w.begin(t)
	for _, id := range ids {
		w.apply(t, Change{New: checked(t, tbl, itemRow(r, id))})
	}
	req, failure, err := w.tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request: %v, %v", failure, err)
	}
	applyRequest(w.base, req)
	w.base[string(catalog.DescriptorKey(tbl.Def.ID))] = encodedDefinition(t, tbl.Def)
	w.begin(t)
	return w
}

// begin begins the transaction of the run on the state of the run.
func (w *run) begin(t *testing.T) {
	snap := &accessTestSnap{values: maps.Clone(w.base), lsn: 1, taken: time.Unix(0, 0)}
	w.tx = txn.New(snap, w.lead, account.NewRequest(t.Context(), tenant.Key{}, account.User))
	w.ids = map[int64]bool{}
	for k, v := range w.base {
		if bytes.HasPrefix([]byte(k), tablekey.TableRowGroupSpan(w.tbl.Def.ID).Start) {
			st, err := w.tbl.DecodeStored([]byte(k), v)
			if err != nil {
				t.Fatal(err)
			}
			pos, _ := w.tbl.Def.ColumnIndex(w.tbl.Def.PrimaryKey.Columns[0])
			kv, err := st.Row(nil, codec.NewNeed(len(w.tbl.Def.Columns)).Value(int(pos)).Build())
			if err != nil {
				t.Fatal(err)
			}
			w.ids[kv.Values()[pos].AsInt64()] = true
		}
	}
}

// apply writes the change c as one statement.
func (w *run) apply(t *testing.T, c Change) {
	t.Helper()
	stmt, err := w.tx.BeginStatement(0)
	if err != nil {
		t.Fatal(err)
	}
	if err := Apply(w.tx, stmt, &w.tbl, "VALUES", c); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if old, ok := c.Old.Get(); ok {
		delete(w.ids, old.Values()[0].AsInt64())
	}
	if next, ok := c.New.Get(); ok {
		w.ids[next.Values()[0].AsInt64()] = true
	}
}

// current returns the row with the ID id as the transaction reads it.
func (w *run) current(t *testing.T, id int64) codec.KVRow {
	t.Helper()
	key, err := w.tbl.RowKey([]types.Value{types.Int64Value(id)})
	if err != nil {
		t.Fatal(err)
	}
	v, found, err := w.tx.Lookup(key)
	if err != nil || !found {
		t.Fatalf("Lookup of the row %d: %v, %v", id, found, err)
	}
	st, err := w.tbl.DecodeStored(key, v)
	if err != nil {
		t.Fatal(err)
	}
	row, err := st.Row(tableWriterLookup{w: w.tx}, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	return row
}

// statement writes the changes as one statement.
func (w *run) statement(t *testing.T, changes ...Change) {
	t.Helper()
	stmt, err := w.tx.BeginStatement(0)
	if err != nil {
		t.Fatal(err)
	}
	if err := Apply(w.tx, stmt, &w.tbl, "VALUES", changes...); err != nil {
		t.Fatalf("Apply: %v", err)
	}
}

// random writes n statements that each change one row of the rows of the
// run, from r: an INSERT, an UPDATE, an UPDATE of the primary key, or a
// DELETE. With once, each statement changes a row that no statement of the
// run changed before.
func (w *run) random(t *testing.T, r *rand.Rand, n int, once bool) {
	t.Helper()
	touched := map[int64]bool{}
	next := int64(1000)
	for range n {
		var ids []int64
		for id := range w.ids {
			if !once || !touched[id] {
				ids = append(ids, id)
			}
		}
		slices.Sort(ids)
		op := r.IntN(4)
		if len(ids) == 0 {
			op = 0
		}
		next++
		switch op {
		case 0:
			w.apply(t, Change{New: checked(t, w.tbl, itemRow(r, next))})
			touched[next] = true
		case 1, 2:
			id := ids[r.IntN(len(ids))]
			old := w.current(t, id)
			to := id
			if op == 2 {
				to = next
			}
			values := itemRow(r, to)
			values[3] = old.Values()[3]
			if r.IntN(2) == 0 {
				values[3] = types.StringValue(fmt.Sprintf("u%d", next))
			}
			w.apply(t, Change{Old: opt.Some(old), New: checked(t, w.tbl, values)})
			touched[id], touched[to] = true, true
		case 3:
			id := ids[r.IntN(len(ids))]
			w.apply(t, Change{Old: opt.Some(w.current(t, id))})
			touched[id] = true
		}
	}
}

// commit returns the request of the commit of the run, and the request that
// BuildAgain builds again on the state of the run with def as the
// definition of the table and the definitions extra.
func (w *run) commit(t *testing.T, def *catalog.Table, extra ...*catalog.Table) (commitrequest.Request, commitrequest.Request, error) {
	t.Helper()
	req, failure, err := w.tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request: %v, %v", failure, err)
	}
	state := maps.Clone(w.base)
	for _, d := range append([]*catalog.Table{def}, extra...) {
		state[string(catalog.DescriptorKey(d.ID))] = encodedDefinition(t, d)
	}
	b := Builder{Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Int64Value(8), nil }}
	again, err := w.tx.BuildAgain(req, &accessTestSnap{values: state, lsn: 2}, catalog.NewVersions().Take(2), b)
	return req, again, err
}

// applyRequest applies the mutations and the bitmap edits of req to state.
func applyRequest(state map[string][]byte, req commitrequest.Request) {
	for _, m := range req.Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			state[string(m.Key)] = m.Value
		case logentry.TableDelete:
			delete(state, string(m.Key))
		case logentry.TableDeleteRange:
			for k := range state {
				if k >= string(m.Lower) && k < string(m.Upper) {
					delete(state, k)
				}
			}
		}
	}
	for _, e := range req.BitmapEdits {
		chunk, err := bitmap.ApplyChunk(state[string(e.Key)], e.Set, e.Clear)
		if err != nil {
			panic(err)
		}
		if len(chunk) == 0 {
			delete(state, string(e.Key))
		} else {
			state[string(e.Key)] = chunk
		}
	}
}

// after returns the state of the run after the commit of req.
func (w *run) after(req commitrequest.Request) map[string][]byte {
	state := maps.Clone(w.base)
	applyRequest(state, req)
	return state
}

// renamed returns a copy of def with another name of its column note: a
// change of the definition that changes no write.
func renamed(def *catalog.Table) *catalog.Table {
	d := def.Clone()
	d.Columns[4].Name = "remark"
	return d
}

// The writes that a commit builds again with a definition that changes no
// write give the state that the writes of the statements give: the rows,
// the entries of the unique constraint, the bits and the reverse entries of
// the indexes, and the row ID map. When each statement changes a row that
// no statement changed before, they are the same mutations and bitmap
// edits, byte for byte. A row that several statements changed gives the
// same state from fewer writes: the change of the row from before the
// transaction to its last write.
func TestBuildAgainWithAnEquivalentDefinitionGivesTheWritesOfTheStatements(t *testing.T) {
	for seed := range uint64(20) {
		for _, once := range []bool{true, false} {
			r := rand.New(rand.NewPCG(seed, 0x726562))
			tbl := items(t)
			w := newWrites(t, tbl, r, 1, 2, 3, 4, 5, 6, 7, 8)
			w.random(t, r, 12, once)
			req, again, err := w.commit(t, renamed(tbl.Def))
			if err != nil {
				t.Fatalf("seed %d, once %v: BuildAgain: %v", seed, once, err)
			}
			if !maps.EqualFunc(w.after(again), w.after(req), bytes.Equal) {
				t.Errorf("seed %d, once %v: the state after the writes built again differs from the state after the writes of the statements", seed, once)
			}
			if !once {
				continue
			}
			if !slices.EqualFunc(again.Mutations, req.Mutations, sameMutation) {
				t.Errorf("seed %d: the mutations built again are\n%v\nwant\n%v", seed, again.Mutations, req.Mutations)
			}
			if !slices.EqualFunc(again.BitmapEdits, req.BitmapEdits, func(a, b commitrequest.BitmapEdit) bool {
				return bytes.Equal(a.Key, b.Key) && slices.Equal(a.Set, b.Set) && slices.Equal(a.Clear, b.Clear)
			}) {
				t.Errorf("seed %d: the bitmap edits built again are %v, want %v", seed, again.BitmapEdits, req.BitmapEdits)
			}
		}
	}
}

// sameMutation reports whether a and b are the same put, delete, or delete
// of a range.
func sameMutation(a, b logentry.Mutation) bool {
	switch a := a.(type) {
	case logentry.TableDeleteRange:
		b, ok := b.(logentry.TableDeleteRange)
		return ok && bytes.Equal(a.Lower, b.Lower) && bytes.Equal(a.Upper, b.Upper)
	case logentry.TablePut:
		b, ok := b.(logentry.TablePut)
		return ok && bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value)
	case logentry.TableDelete:
		b, ok := b.(logentry.TableDelete)
		return ok && bytes.Equal(a.Key, b.Key)
	}
	return false
}

// writtenIn reports whether req writes a key in span: a mutation, or a
// bitmap edit.
func writtenIn(req commitrequest.Request, span keyspace.Span) bool {
	for _, m := range req.Mutations {
		var key []byte
		switch m := m.(type) {
		case logentry.TablePut:
			key = m.Key
		case logentry.TableDelete:
			key = m.Key
		}
		if key != nil && span.Contains(key) {
			return true
		}
	}
	return slices.ContainsFunc(req.BitmapEdits, func(e commitrequest.BitmapEdit) bool { return span.Contains(e.Key) })
}

// A commit whose definition dropped an index, a unique constraint, or every
// bitmap index writes no entry of what it dropped: the DDL deleted those
// keys. A table that is not SHARED keeps its row IDs without an index. A
// SHARED table with no bitmap index left stores its rows without a row ID,
// writes no row ID map, and keeps no mark of the counter of the row IDs.
// The writes of what the definition keeps give the state that the writes of
// the statements give.
func TestBuildAgainWritesNoEntryOfWhatTheDefinitionDropped(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 0x726562))
	tbl := items(t)
	id := tbl.Def.ID
	indexSpan := func(ix catalog.IndexID) keyspace.Span {
		s, err := tablekey.IndexEntrySpan(id, ix, keyspace.AllTenants())
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	status, score := indexSpan(tbl.Def.Indexes[0].ID), indexSpan(tbl.Def.Indexes[1].ID)
	noStatus := tbl.Def.Clone()
	noStatus.Indexes = noStatus.Indexes[1:]
	noUnique := tbl.Def.Clone()
	noUnique.Uniques = nil
	noIndex := tbl.Def.Clone()
	noIndex.Indexes = nil
	shared := tbl
	shared.Def = tbl.Def.Clone()
	shared.Def.Shared = true
	sharedNoIndex := noIndex.Clone()
	sharedNoIndex.Shared = true
	for _, c := range []struct {
		name string
		tbl  codec.Table
		def  *catalog.Table
		// gone are the spans that the commit does not write, and kept the
		// spans that it writes.
		gone, kept []keyspace.Span
	}{
		{"DROP INDEX (status)", tbl, noStatus, []keyspace.Span{status}, []keyspace.Span{score, tablekey.UniqueEntryGroupSpan(id), tablekey.RowIdMapGroupSpan(id)}},
		{"DROP CONSTRAINT code_key", tbl, noUnique, []keyspace.Span{tablekey.UniqueEntryGroupSpan(id)}, []keyspace.Span{status, score}},
		{"the last bitmap index", tbl, noIndex, []keyspace.Span{status, score}, []keyspace.Span{tablekey.UniqueEntryGroupSpan(id), tablekey.RowIdMapGroupSpan(id)}},
		{"the last bitmap index of a SHARED table", shared, sharedNoIndex, []keyspace.Span{status, score, tablekey.RowIdMapGroupSpan(id)}, []keyspace.Span{tablekey.UniqueEntryGroupSpan(id)}},
	} {
		w := newWrites(t, c.tbl, r, 1, 2, 3, 4)
		w.random(t, r, 8, true)
		w.apply(t, Change{New: checked(t, c.tbl, itemRow(r, 50))})
		w.apply(t, Change{Old: opt.Some(w.current(t, slices.Min(slices.Collect(maps.Keys(w.ids)))))})
		req, again, err := w.commit(t, c.def)
		if err != nil {
			t.Fatalf("%s: BuildAgain: %v", c.name, err)
		}
		for _, s := range c.gone {
			if writtenIn(again, s) {
				t.Errorf("%s: the commit writes in the span %x of what the definition dropped", c.name, s.Start)
			}
		}
		for _, s := range c.kept {
			if !writtenIn(again, s) {
				t.Errorf("%s: the commit writes nothing in the span %x of what the definition keeps", c.name, s.Start)
			}
		}
		without := func(state map[string][]byte) map[string][]byte {
			out := map[string][]byte{}
			for k, v := range state {
				if !slices.ContainsFunc(c.gone, func(s keyspace.Span) bool { return s.Contains([]byte(k)) }) {
					out[k] = v
				}
			}
			return out
		}
		if c.def == sharedNoIndex {
			for _, m := range again.Mutations {
				if p, ok := m.(logentry.TablePut); ok && tablekey.TableRowGroupSpan(id).Contains(p.Key) && len(p.Value) > 0 && p.Value[0] == 0 {
					t.Errorf("%s: the row %x has a row ID", c.name, p.Key)
				}
			}
			for _, mk := range again.Marks {
				if tablekey.RowIdCounterGroupSpan(id).Contains(mk.Key) {
					t.Errorf("%s: the commit keeps the mark of the counter of the row IDs", c.name)
				}
			}
			continue
		}
		if !maps.EqualFunc(without(w.after(again)), without(w.after(req)), bytes.Equal) {
			t.Errorf("%s: the state after the writes built again differs from the state of the statements in what the definition keeps", c.name)
		}
	}
}

// A commit whose definition added a column gives the column the value of
// the rows before it in a row that an UPDATE wrote, also after a move of
// the row to another key, and its DEFAULT in a row that an INSERT wrote.
// A dropped column is gone from each row that the commit writes.
func TestBuildAgainFillsAnAddedColumnByWhetherTheRowWasInserted(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 0x726562))
	tbl := items(t)
	w := newWrites(t, tbl, r, 1, 2)
	old1 := w.current(t, 1)
	moved := slices.Clone(old1.Values())
	moved[0] = types.Int64Value(11)
	w.apply(t, Change{Old: opt.Some(old1), New: checked(t, tbl, moved)})
	updated := w.current(t, 2)
	w.apply(t, Change{Old: opt.Some(updated), New: checked(t, tbl, updated.Values())})
	inserted := itemRow(r, 3)
	w.apply(t, Change{New: checked(t, tbl, inserted)})

	def := tbl.Def.Clone()
	def.Columns = def.Columns[:4]
	extra := catalog.Column{ID: 6, Name: "extra", Type: nullInt64, Default: &catalog.Expression{SQL: "8"}, HasOriginDefault: true}
	extra.OriginDefault = originOf(t, extra, types.Int64Value(7))
	def.Columns = append(def.Columns, extra)
	def.MaxColumnID = 6
	_, again, err := w.commit(t, def)
	if err != nil {
		t.Fatal(err)
	}
	next := codec.Prepare(catalog.TableRef{Def: def, Name: tbl.Name})
	state := w.after(again)
	for id, want := range map[int64]types.Value{11: types.Int64Value(7), 2: types.Int64Value(7), 3: types.Int64Value(8)} {
		key, err := next.RowKey([]types.Value{types.Int64Value(id)})
		if err != nil {
			t.Fatal(err)
		}
		st, err := next.DecodeStored(key, state[string(key)])
		if err != nil {
			t.Fatalf("the row %d: %v", id, err)
		}
		kv, err := st.Row(nil, codec.Every())
		if err != nil {
			t.Fatalf("the row %d: %v", id, err)
		}
		values := kv.Values()
		if !types.Equal(values[4], want) {
			t.Errorf("the row %d has %v in the added column, want %v", id, values[4], want)
		}
		if bytes.Contains(state[string(key)], []byte{5, byte(len("a") + 1), 'a'}) || bytes.Contains(state[string(key)], []byte{5, byte(len("b") + 1), 'b'}) {
			t.Errorf("the row %d keeps the value of the dropped column note", id)
		}
	}
}

// linked returns a definition of items with a link of the table 16 that
// points to it, ENFORCED when enforced is true.
func linked(def *catalog.Table, enforced bool) *catalog.Table {
	return linkedTo(def, enforced, 0)
}

// linkedTo is linked with a link that names the key unique of items: the
// primary key when unique is 0, and a UNIQUE constraint otherwise.
func linkedTo(def *catalog.Table, enforced bool, unique catalog.ConstraintID) *catalog.Table {
	d := def.Clone()
	d.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: 16, Link: 1, TableName: "public.orders", LinkName: "item", Enforced: enforced, TargetUnique: unique})
	return d
}

// An ENFORCED link that the definition of the commit adds to a table is a
// rule on the rows of the table that a delete and a change of the primary
// key check with a read. A commit of a transaction that removed a key of
// the table conflicts on the definition, with the first statement that used
// the table. A transaction that only inserted and updated rows commits, and
// so does one that removed a key when the new link is a default LINK, which
// puts no rule on the rows that it points to.
func TestANewLinkConflictsWithTheRemovalOfAKey(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 0x726562))
	tbl := items(t)
	w := newWrites(t, tbl, r, 1, 2)
	if _, err := w.tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	w.tx.UseTable(tbl.Def.ID, "public", "items", identOf("public", "items"))
	w.apply(t, Change{Old: opt.Some(w.current(t, 1))})
	_, _, err := w.commit(t, linked(tbl.Def, true))
	d, ok := errors.AsType[txn.DefinitionChanged](err)
	if !ok || !d.Read.Named || !d.Read.Name.Definition || d.Read.Name.Object != "items" || d.Read.Step != 0 {
		t.Errorf("BuildAgain after a delete = %v, want DefinitionChanged on the definition of items at the statement 0", err)
	}

	w = newWrites(t, tbl, r, 1, 2)
	if _, err := w.tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	w.tx.UseTable(tbl.Def.ID, "public", "items", identOf("public", "items"))
	w.apply(t, Change{Old: opt.Some(w.current(t, 1))})
	if _, _, err := w.commit(t, linked(tbl.Def, false)); err != nil {
		t.Errorf("BuildAgain after a delete and a new default link: %v", err)
	}

	w = newWrites(t, tbl, r, 1, 2)
	old := w.current(t, 1)
	w.apply(t, Change{Old: opt.Some(old), New: checked(t, tbl, old.Values())})
	w.apply(t, Change{New: checked(t, tbl, itemRow(r, 9))})
	if _, _, err := w.commit(t, linked(tbl.Def, true)); err != nil {
		t.Errorf("BuildAgain after an INSERT and an UPDATE of the key: %v", err)
	}
}

// An ENFORCED link to a UNIQUE constraint that the definition of the commit
// adds is a rule on the tuples of the constraint. A commit of a transaction
// that took a tuple away conflicts on the definition: a change of a column of
// the tuple, also to NULL, or a delete of the row, which keep the primary
// key or not. A change of another column, a change of the tuple when the new
// link names the primary key, and a new default LINK commit.
func TestANewLinkToAUniqueConstraintConflictsWithAChangeOfItsTuple(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 0x756e71))
	tbl := items(t)
	uid := tbl.Def.Uniques[0].ID
	with := func(old codec.KVRow, col int, v types.Value) opt.Val[CheckedRow] {
		values := slices.Clone(old.Values())
		values[col] = v
		return checked(t, tbl, values)
	}
	for _, c := range []struct {
		name     string
		change   func(old codec.KVRow) Change
		def      *catalog.Table
		conflict bool
	}{
		{"a change of the tuple", func(old codec.KVRow) Change {
			return Change{Old: opt.Some(old), New: with(old, 3, types.StringValue("z"))}
		}, linkedTo(tbl.Def, true, uid), true},
		{"a change of the tuple to NULL", func(old codec.KVRow) Change { return Change{Old: opt.Some(old), New: with(old, 3, types.Null())} }, linkedTo(tbl.Def, true, uid), true},
		{"a delete", func(old codec.KVRow) Change { return Change{Old: opt.Some(old)} }, linkedTo(tbl.Def, true, uid), true},
		{"a change of another column", func(old codec.KVRow) Change {
			return Change{Old: opt.Some(old), New: with(old, 4, types.StringValue("z"))}
		}, linkedTo(tbl.Def, true, uid), false},
		{"a change of the tuple and a link to the primary key", func(old codec.KVRow) Change {
			return Change{Old: opt.Some(old), New: with(old, 3, types.StringValue("z"))}
		}, linkedTo(tbl.Def, true, 0), false},
		{"a change of the tuple and a default link", func(old codec.KVRow) Change {
			return Change{Old: opt.Some(old), New: with(old, 3, types.StringValue("z"))}
		}, linkedTo(tbl.Def, false, uid), false},
	} {
		w := newWrites(t, tbl, r, 1, 2)
		if _, err := w.tx.BeginStatement(0); err != nil {
			t.Fatal(err)
		}
		w.tx.UseTable(tbl.Def.ID, "public", "items", identOf("public", "items"))
		w.apply(t, c.change(w.current(t, 1)))
		_, _, err := w.commit(t, c.def)
		if _, ok := errors.AsType[txn.DefinitionChanged](err); c.conflict != ok || !c.conflict && err != nil {
			t.Errorf("%s: BuildAgain = %v, want a conflict: %v", c.name, err, c.conflict)
		}
	}
}

// A truncation checked the links that point to its table in the definition
// at its snapshot. Truncation fails with txn.ErrNewRule for a definition
// with an ENFORCED link that that definition does not have, and passes a
// definition with the same links, fewer, or a new default LINK.
func TestTruncationFailsOnALinkThatTheTruncationDidNotCheck(t *testing.T) {
	def := items(t).Def
	fewer := linked(def, true)
	fewer.IncomingTableLinks = nil
	for _, c := range []struct {
		name     string
		old, def *catalog.Table
		want     error
	}{
		{"the same links", def, renamed(def), nil},
		{"a new link", def, linked(def, true), txn.ErrNewRule},
		{"a new default link", def, linked(def, false), nil},
		{"a dropped link", linked(def, true), fewer, nil},
	} {
		if err := (Builder{}).Truncation(c.old, c.def); !errors.Is(err, c.want) || (err == nil) != (c.want == nil) {
			t.Errorf("%s: Truncation = %v, want %v", c.name, err, c.want)
		}
	}
}

// Counter keeps the counter of an AUTO_INCREMENT column that the definition
// has, and the counter of the row IDs of a table with row IDs: a table that
// is not SHARED, or a SHARED table with a bitmap index.
func TestBuilderKeepsTheCountersThatTheDefinitionUses(t *testing.T) {
	def := indexed(t, 9)
	auto, err := tablekey.AutoIncrementKey(9, 4, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	rowIDs, err := tablekey.RowIdCounterKey(9, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	noAuto := def.Clone()
	noAuto.Columns = noAuto.Columns[:3]
	noIndex := def.Clone()
	noIndex.Indexes = nil
	sharedNoIndex := noIndex.Clone()
	sharedNoIndex.Shared = true
	for _, c := range []struct {
		name string
		def  *catalog.Table
		key  []byte
		want bool
	}{
		{"an AUTO_INCREMENT column", def, auto, true},
		{"a dropped AUTO_INCREMENT column", noAuto, auto, false},
		{"a table with a bitmap index", def, rowIDs, true},
		{"a table with no bitmap index", noIndex, rowIDs, true},
		{"a SHARED table with no bitmap index", sharedNoIndex, rowIDs, false},
		{"another key", noIndex, catalog.IDCounterKey(), true},
	} {
		got, err := Builder{}.Counter(c.def, c.key)
		if err != nil || got != c.want {
			t.Errorf("%s: Counter = %v, %v; want %v", c.name, got, err, c.want)
		}
	}
}

// The writes of a transaction build again with the definition of their table
// in a later catalog, and keep the tenant of each row.
func TestARowOfATenantBuildsAgainInItsTenant(t *testing.T) {
	tbl := codec.Table{TableRef: catalog.TableRef{Def: tenanted(t, 11, types.String, false).Def, Name: "public.tenanted"}, Tenant: tenantID(t, "a")}
	row, err := codec.Encode(tbl, []types.Value{types.StringValue("a"), types.Int64Value(1), types.StringValue("n")})
	if err != nil {
		t.Fatal(err)
	}
	renamed := tbl.Def.Clone()
	renamed.Columns[2].Name = "renamed"
	value := stored(&row, 1)
	got := buildRows(t, tbl, renamed, nil, txn.RowChange{Key: row.Key(), Value: value})
	if v, ok := got.puts[string(row.Key())]; !ok || !bytes.Equal(v, value) {
		t.Errorf("the put builds %x at %x, want %x", v, row.Key(), value)
	}
}

// wantSameState fails the test when the writes that BuildAgain builds again
// with def give another state than the writes of the statements, and returns
// that state.
func (w *run) wantSameState(t *testing.T, def *catalog.Table) map[string][]byte {
	t.Helper()
	req, again, err := w.commit(t, def)
	if err != nil {
		t.Fatalf("BuildAgain: %v", err)
	}
	got, want := w.after(again), w.after(req)
	if !maps.EqualFunc(got, want, bytes.Equal) {
		for k, v := range want {
			if !bytes.Equal(got[k], v) {
				t.Errorf("key %x = %x, want %x", k, got[k], v)
			}
		}
		for k, v := range got {
			if _, ok := want[k]; !ok {
				t.Errorf("key %x = %x, want none", k, v)
			}
		}
	}
	return got
}

// One statement that moves rows among their primary keys gives several puts
// one origin, and BuildAgain still builds the state of the statements.
func TestBuildAgainOfAPrimaryKeySwapInOneStatement(t *testing.T) {
	for _, c := range []struct {
		name string
		// to holds the new ID of the row of each old ID, from 1.
		to []int64
	}{
		{name: "swap", to: []int64{2, 1}},
		{name: "rotation", to: []int64{2, 3, 1}},
		{name: "reverse rotation", to: []int64{3, 1, 2}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := rand.New(rand.NewPCG(1, 2))
			tbl := items(t)
			var ids []int64
			for i := range c.to {
				ids = append(ids, int64(i+1))
			}
			w := newWrites(t, tbl, r, ids...)
			var changes []Change
			for i, to := range c.to {
				old := w.current(t, int64(i+1))
				values := slices.Clone(old.Values())
				values[0] = types.Int64Value(to)
				changes = append(changes, Change{Old: opt.Some(old), New: checked(t, tbl, values), N: i})
			}
			w.statement(t, changes...)
			w.wantSameState(t, renamed(tbl.Def))
		})
	}
}

// A row that moves to another tenant takes a row ID from the counter of that
// tenant, which can be the row ID that it had, and BuildAgain builds the row
// ID map, the bits, and the reverse entry of each tenant.
func TestBuildAgainOfAMoveToAnotherTenantAndBack(t *testing.T) {
	def := catalog.NewTable(16)
	for _, c := range []catalog.Column{{Name: "tn", Type: typestest.Tenant(types.Of(types.String))}, {Name: "id", Type: int64Type}, {Name: "code", Type: nullString}} {
		if _, err := def.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	def.TenantColumn = 1
	def.TenantType = typestest.TenantTypeID
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddUnique("code_key", []catalog.ColumnID{3}); err != nil {
		t.Fatal(err)
	}
	tblA := codec.Prepare(catalog.TableRef{Def: def, Name: "public.moved"})
	tblA.Tenant = tenantID(t, "a")
	tblB := tblA
	tblB.Tenant = tenantID(t, "b")
	row := func(tbl codec.Table, tn string) *codec.Row {
		return encoded(t, tbl, []types.Value{types.StringValue(tn), types.Int64Value(1), types.StringValue("c")})
	}
	renamed := def.Clone()
	renamed.Columns[2].Name = "renamed"

	for _, c := range []struct {
		name string
		back bool
	}{{name: "move"}, {name: "move and back", back: true}} {
		t.Run(c.name, func(t *testing.T) {
			w := &run{tbl: tblA, base: map[string][]byte{}, lead: &accessTestLeader{counters: map[string]uint64{}}}
			w.begin(t)
			w.statement(t, Change{New: opt.Some(CheckedRow{row: *row(tblA, "a"), valid: true})})
			req, failure, err := w.tx.Request()
			if err != nil || failure != nil {
				t.Fatalf("Request: %v, %v", failure, err)
			}
			applyRequest(w.base, req)
			w.base[string(catalog.DescriptorKey(def.ID))] = encodedDefinition(t, def)
			w.begin(t)

			current := func(tbl codec.Table, key []byte) codec.KVRow {
				v, found, err := w.tx.Lookup(key)
				if err != nil || !found {
					t.Fatalf("Lookup of the row: %v, %v", found, err)
				}
				st, err := tbl.DecodeStored(key, v)
				if err != nil {
					t.Fatal(err)
				}
				kv, err := st.Row(nil, codec.Every())
				if err != nil {
					t.Fatal(err)
				}
				return kv
			}
			a, b := row(tblA, "a"), row(tblB, "b")
			w.tbl = tblB
			w.statement(t, Change{Old: opt.Some(current(tblA, a.Key())), New: opt.Some(CheckedRow{row: *b, valid: true})})
			if c.back {
				w.tbl = tblA
				w.statement(t, Change{Old: opt.Some(current(tblB, b.Key())), New: opt.Some(CheckedRow{row: *row(tblA, "a"), valid: true})})
			}
			w.wantSameState(t, renamed)
		})
	}
}

// The claim of an old row is for a change whose row has its row ID.
func TestSameRowID(t *testing.T) {
	ids7, ids8 := codec.PrependRowID(nil, 7), codec.PrependRowID(nil, 8)
	// none holds a field and no row ID, and bad holds a row ID prefix that
	// does not decode.
	none, bad := []byte{1, 0}, []byte{0}
	withIDs := items(t).Def
	shared := withIDs.Clone()
	shared.Shared = true
	for _, c := range []struct {
		name     string
		def      *catalog.Table
		old, new []byte
		want     bool
		wantErr  bool
	}{
		{name: "one row ID", def: withIDs, old: ids7, new: ids7, want: true},
		{name: "another row ID", def: withIDs, old: ids7, new: ids8},
		{name: "no new row ID", def: withIDs, old: ids7, new: none, want: true},
		{name: "no old row ID", def: withIDs, old: none, new: ids7},
		{name: "a shared table", def: shared, old: ids7, new: ids8, want: true},
		{name: "an old value that does not decode", def: withIDs, old: bad, new: ids7, wantErr: true},
		{name: "a new value that does not decode", def: withIDs, old: ids7, new: bad, wantErr: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := sameRowID(c.def, c.old, c.new)
			if got != c.want || (err != nil) != c.wantErr {
				t.Errorf("sameRowID = %v, %v; want %v, error %v", got, err, c.want, c.wantErr)
			}
		})
	}
}
