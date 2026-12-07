package txn

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// fromRows is a table in a test whose put replaces the row at from.
type fromRows struct {
	def  *catalog.Table
	from []byte
}

func (r fromRows) Def() *catalog.Table { return r.def }
func (r fromRows) From() []byte        { return r.from }

// changeRecorder is a Builder that keeps the changes of the rows of each table
// that it builds, and writes nothing.
type changeRecorder struct {
	changes map[catalog.ObjectID][]RowChange
}

func (r *changeRecorder) Rows(_ Rows, def *catalog.Table, changes []RowChange, _ func([]byte) ([]byte, bool, error), _ RowWriter) error {
	if r.changes == nil {
		r.changes = map[catalog.ObjectID][]RowChange{}
	}
	r.changes[def.ID] = changes
	return nil
}

func (*changeRecorder) Append(_, _ *catalog.Table, _ string, value []byte) ([]byte, error) {
	return value, nil
}

func (*changeRecorder) Counter(*catalog.Table, []byte) (bool, error) { return true, nil }

func (*changeRecorder) Truncation(_, _ *catalog.Table) error { return nil }

// withoutColumn returns the definition of the table id with the n INT64
// columns of definition, without the column of the ID col, as after DROP
// COLUMN.
func withoutColumn(t *testing.T, id catalog.ObjectID, n int, col catalog.ColumnID) []string {
	t.Helper()
	d := tableOf(t, id, n).Clone()
	d.Columns = slices.DeleteFunc(d.Columns, func(c catalog.Column) bool { return c.ID == col })
	value, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	return []string{string(catalog.DescriptorKey(id)), string(value)}
}

// The origin of the write of a row is the key at the snapshot of the row
// that it comes from: the row that an UPDATE changed, also after it moved
// the row, and through more UPDATEs, or the row that a DELETE removed. A row
// that the transaction inserted has none, also after it moved. BuildAgain
// gives the Builder the last write of each key with its origin, and only for
// a table whose definition changed.
func TestBuildAgainGivesTheBuilderTheOriginOfEachRow(t *testing.T) {
	old := tableOf(t, 7, 1)
	other := tableOf(t, 8, 1)
	tx := New(newSnapshot(3, append(definition(t, 7, 1), definition(t, 8, 1)...)...), &counter{}, request(t))
	key := func(name string) []byte { return []byte("\x7f" + name) }
	tx.PutRow(key("a"), []byte("updated"), fromRows{def: old, from: key("a")})
	tx.PutRow(key("c"), []byte("inserted"), fromRows{def: old})
	tx.DeleteRow(key("b"), fromRows{def: old})
	tx.DeleteRow(key("a"), fromRows{def: old})
	tx.PutRow(key("d"), []byte("moved"), fromRows{def: old, from: key("a")})
	tx.PutRow(key("d"), []byte("moved and updated"), fromRows{def: old, from: key("d")})
	tx.PutRow(key("e"), []byte("inserted"), fromRows{def: old})
	tx.DeleteRow(key("e"), fromRows{def: old})
	tx.PutRow(key("f"), []byte("inserted and moved"), fromRows{def: old, from: key("e")})
	tx.PutRow(key("x"), []byte("other"), fromRows{def: other})
	req, _, err := tx.Request()
	if err != nil {
		t.Fatal(err)
	}
	b := &changeRecorder{}
	if _, err := tx.BuildAgain(req, newSnapshot(9, append(definition(t, 7, 2), definition(t, 8, 1)...)...), catalog.NewVersions().Take(6), b); err != nil {
		t.Fatal(err)
	}
	want := []RowChange{
		{Key: key("a"), Deleted: true, Origin: key("a")},
		{Key: key("b"), Deleted: true, Origin: key("b")},
		{Key: key("c"), Value: []byte("inserted")},
		{Key: key("d"), Value: []byte("moved and updated"), Origin: key("a")},
		{Key: key("e"), Deleted: true},
		{Key: key("f"), Value: []byte("inserted and moved")},
	}
	if !slices.EqualFunc(b.changes[7], want, func(a, b RowChange) bool {
		return bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value) && a.Deleted == b.Deleted && bytes.Equal(a.Origin, b.Origin)
	}) {
		t.Errorf("the changes of the table 7 are %+v, want %+v", b.changes[7], want)
	}
	if _, ok := b.changes[8]; ok {
		t.Error("BuildAgain built the rows of the table 8, whose definition did not change")
	}
}

// wroteTable is the WriteCondition of the table id in a test: it holds when
// the state has a definition of the table.
type wroteTable struct{ id catalog.ObjectID }

func (c wroteTable) Table() catalog.ObjectID { return c.id }

func (c wroteTable) Check(state State) error {
	if _, found, err := state.Get(catalog.DescriptorKey(c.id)); err != nil || !found {
		return errors.Join(err, catalog.NotFound("table", "public.t"))
	}
	return nil
}

// A statement that wrote a column of a table whose rows the transaction
// wrote requires that the table still has it: the condition of the write of
// the table requires the column too, and a commit after a drop of the column
// fails with OBJECT_NOT_FOUND, which names the column, in BuildAgain and in
// the check of the preconditions after a conflict alike. A column that no
// statement wrote can go.
func TestACommitAfterTheDropOfAColumnThatItWroteFails(t *testing.T) {
	def := tableOf(t, 7, 3)
	tx := New(newSnapshot(3, definition(t, 7, 3)...), &counter{}, request(t))
	tx.Statement(0)
	tx.UseTable(7, "public", "t")
	tx.UseColumns(def, "public", "t", nil, []catalog.ColumnID{1, 2})
	tx.PutRow([]byte("\x7fr"), []byte("v"), fromRows{def: def})
	tx.Require(wroteTable{id: 7})
	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request: %v, %v", failure, err)
	}
	if _, err := tx.BuildAgain(req, newSnapshot(9, withoutColumn(t, 7, 3, 3)...), catalog.NewVersions().Take(6), &changeRecorder{}); err != nil {
		t.Errorf("BuildAgain after the drop of a column that no statement wrote: %v", err)
	}
	dropped := newSnapshot(9, withoutColumn(t, 7, 3, 2)...)
	_, err = tx.BuildAgain(req, dropped, catalog.NewVersions().Take(6), &changeRecorder{})
	wantReason(t, "BuildAgain after the drop of a written column", err, reasons.ObjectNotFound)
	if err == nil || !bytes.Contains([]byte(err.Error()), []byte("t.c2")) {
		t.Errorf("the error %v does not name the column t.c2", err)
	}
	if len(tx.Preconditions()) != 1 {
		t.Errorf("the transaction has %d conditions, want the one of the write of the table", len(tx.Preconditions()))
	}
	var recheck error
	for _, p := range tx.Preconditions() {
		if recheck = p.Check(dropped); recheck != nil {
			break
		}
	}
	wantReason(t, "the preconditions after the drop of a written column", recheck, reasons.ObjectNotFound)
}

// A transaction that read a column, which a drop removed after its
// snapshot, and that wrote, conflicts on the definition of the table at its
// commit, with the statement that read the column. A drop of a column that
// it did not read is no conflict.
func TestACommitAfterTheDropOfAColumnThatItReadConflicts(t *testing.T) {
	def := tableOf(t, 7, 3)
	tx := New(newSnapshot(3, definition(t, 7, 3)...), &counter{}, request(t))
	tx.Statement(0)
	tx.UseTable(7, "public", "t")
	tx.UseColumns(def, "public", "t", []catalog.ColumnID{1}, nil)
	tx.Statement(1)
	tx.UseTable(7, "public", "t")
	tx.UseColumns(def, "public", "t", []catalog.ColumnID{1, 2}, nil)
	tx.Put([]byte("\x7felsewhere"), []byte("v"))
	req, _, err := tx.Request()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.BuildAgain(req, newSnapshot(9, withoutColumn(t, 7, 3, 3)...), catalog.NewVersions().Take(6), &changeRecorder{}); err != nil {
		t.Errorf("BuildAgain after the drop of a column that no statement read: %v", err)
	}
	_, err = tx.BuildAgain(req, newSnapshot(9, withoutColumn(t, 7, 3, 2)...), catalog.NewVersions().Take(6), &changeRecorder{})
	d, ok := errors.AsType[DefinitionChanged](err)
	if !ok {
		t.Fatalf("BuildAgain after the drop of a read column = %v, want DefinitionChanged", err)
	}
	want := Conflicted{Step: 1, InStep: true, Name: ReadName{Definition: true, Schema: "public", Object: "t"}, Named: true}
	if d.Read.Step != want.Step || !d.Read.InStep || d.Read.Name.Schema != "public" || d.Read.Name.Object != "t" || !d.Read.Name.Definition || !d.Read.Named {
		t.Errorf("the conflict names %+v, want %+v", d.Read, want)
	}
}

// The commit keeps the mark of a counter only when the catalog of the
// commit keeps the counter: a counter of a table that the Builder drops, or
// that the catalog does not have, has no mark. The other marks stay.
func TestBuildAgainKeepsTheMarksOfTheCountersThatTheCatalogKeeps(t *testing.T) {
	tx := New(newSnapshot(3, append(definition(t, 7, 2), definition(t, 8, 2)...)...), &counter{}, request(t))
	mark := func(table catalog.ObjectID) commitrequest.Mark {
		key, err := keyspace.AutoIncrementKey(uint64(table), 2, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		return commitrequest.Mark{Key: key, Value: commitrequest.Counter}
	}
	for _, table := range []catalog.ObjectID{7, 8, 9} {
		if _, err := tx.TakeNumber(mark(table), 100); err != nil {
			t.Fatal(err)
		}
	}
	tx.Put([]byte("\x7fr"), []byte("v"))
	if _, err := tx.NewObjectID(); err != nil {
		t.Fatal(err)
	}
	req, _, err := tx.Request()
	if err != nil {
		t.Fatal(err)
	}
	again, err := tx.BuildAgain(req, newSnapshot(9, append(definition(t, 7, 2), definition(t, 8, 2)...)...), catalog.NewVersions().Take(6), shapes{drop: 7})
	if err != nil {
		t.Fatal(err)
	}
	var keys [][]byte
	for _, m := range again.Marks {
		keys = append(keys, m.Key)
	}
	want := [][]byte{catalog.IDCounterKey(), mark(8).Key}
	if !slices.EqualFunc(keys, want, bytes.Equal) {
		t.Errorf("the marks built again are of the keys %x, want %x", keys, want)
	}
}

// withLink returns the definition of the table id with the n INT64 columns
// of definition, and a link of the table 8 that points to it.
func withLink(t *testing.T, id catalog.ObjectID, n int) []string {
	t.Helper()
	d := tableOf(t, id, n).Clone()
	d.AddIncomingLink(catalog.IncomingLink{Table: 8, Column: 1, TableName: "public.u"})
	value, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	return []string{string(catalog.DescriptorKey(id)), string(value)}
}

// A truncation checked the links that pointed to its table at the snapshot.
// A link that the definition of the commit adds is a rule that the commit
// checks only with reads, so the commit conflicts on the definition of the
// table, with the statement that truncated it, also after the transaction
// wrote a row of the table again, and also when it wrote no row of a table.
// A change of the definition that adds no link is no conflict.
func TestACommitAfterANewLinkOnATruncatedTableConflicts(t *testing.T) {
	def := tableOf(t, 7, 2)
	for _, again := range []bool{false, true} {
		tx := New(newSnapshot(3, definition(t, 7, 2)...), &counter{}, request(t))
		tx.Statement(0)
		tx.UseTable(7, "public", "t")
		tx.Truncated(def, tenant.ID{})
		rows := keyspace.TableRowGroupSpan(7)
		tx.DeleteRange(rows.Start, rows.End)
		if again {
			tx.Statement(1)
			tx.PutRow(append(slices.Clone(rows.Start), 1), []byte("v"), fromRows{def: def})
			if tx.HasTruncated(7, tenant.ID{}) {
				t.Fatal("HasTruncated after a write of a row of the table: true")
			}
		}
		req, _, err := tx.Request()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.BuildAgain(req, newSnapshot(9, definition(t, 7, 3)...), catalog.NewVersions().Take(6), shapes{}); err != nil {
			t.Errorf("again %v: BuildAgain after a change of the definition with no new link: %v", again, err)
		}
		_, err = tx.BuildAgain(req, newSnapshot(9, withLink(t, 7, 2)...), catalog.NewVersions().Take(6), shapes{})
		d, ok := errors.AsType[DefinitionChanged](err)
		if !ok || d.Read.Step != 0 || !d.Read.Named || d.Read.Name.Object != "t" || !d.Read.Name.Definition {
			t.Errorf("again %v: BuildAgain after a new link on the truncated table = %v, want DefinitionChanged on the definition of t at the statement 0", again, err)
		}
	}
}
