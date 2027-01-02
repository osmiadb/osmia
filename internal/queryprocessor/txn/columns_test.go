package txn

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func nameIdent(kind dberr.ConstMsg, s string) dberr.Ident {
	vn, err := types.ParseName(kind, s)
	if err != nil {
		panic(err)
	}
	return dberr.IdentOf(vn)
}

func qualifiedIdent(full string) dberr.Ident {
	var out dberr.Ident
	first := true
	for seg := range strings.SplitSeq(full, ".") {
		if first {
			out = nameIdent("schema", seg)
			first = false
			continue
		}
		out = dberr.Qualified(out, nameIdent("object", seg))
	}
	return out
}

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
	if def == nil {
		return fmt.Errorf("build the rows again: the catalog of the commit has no such table")
	}
	if r.changes == nil {
		r.changes = map[catalog.ObjectID][]RowChange{}
	}
	r.changes[def.ID] = changes
	return nil
}

func (*changeRecorder) Counter(*catalog.Table, []byte) (bool, error) { return true, nil }

func (*changeRecorder) Truncation(_, _ *catalog.Table) error { return nil }

func (*changeRecorder) Event(_ *catalog.EventSchema, _ catalog.StreamRef, e logentry.StreamEvent) (logentry.StreamEvent, error) {
	return e, nil
}

func (*changeRecorder) EventLog(_ *catalog.Event, _ catalog.EventRef, e logentry.StreamEvent) (logentry.StreamEvent, error) {
	return e, nil
}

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
	if err := tx.PutRow(key("a"), []byte("updated"), fromRows{def: old, from: key("a")}); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutRow(key("c"), []byte("inserted"), fromRows{def: old}); err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteRow(key("b"), fromRows{def: old}); err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteRow(key("a"), fromRows{def: old}); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutRow(key("d"), []byte("moved"), fromRows{def: old, from: key("a")}); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutRow(key("d"), []byte("moved and updated"), fromRows{def: old, from: key("d")}); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutRow(key("e"), []byte("inserted"), fromRows{def: old}); err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteRow(key("e"), fromRows{def: old}); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutRow(key("f"), []byte("inserted and moved"), fromRows{def: old, from: key("e")}); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutRow(key("x"), []byte("other"), fromRows{def: other}); err != nil {
		t.Fatal(err)
	}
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

func (wroteTable) precondition() {}

func (c wroteTable) Object() catalog.ObjectID { return c.id }

func (c wroteTable) Check(state State) error {
	if _, found, err := state.Get(catalog.DescriptorKey(c.id)); err != nil || !found {
		return errors.Join(err, catalog.NotFound(catalog.ObjectTable, qualifiedIdent("public.t")))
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
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	tx.UseTable(7, "public", "t", qualifiedIdent("public.t"))
	tx.UseColumns(def, "public", "t", qualifiedIdent("public.t"), ColumnUse{Written: []catalog.ColumnID{1, 2}})
	if err := tx.PutRow([]byte("\x7fr"), []byte("v"), fromRows{def: def}); err != nil {
		t.Fatal(err)
	}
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
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	tx.UseTable(7, "public", "t", qualifiedIdent("public.t"))
	tx.UseColumns(def, "public", "t", qualifiedIdent("public.t"), ColumnUse{Read: []catalog.ColumnID{1}})
	if _, err := tx.BeginStatement(1); err != nil {
		t.Fatal(err)
	}
	tx.UseTable(7, "public", "t", qualifiedIdent("public.t"))
	tx.UseColumns(def, "public", "t", qualifiedIdent("public.t"), ColumnUse{Read: []catalog.ColumnID{1, 2}})
	if err := tx.Put([]byte("\x7felsewhere"), []byte("v")); err != nil {
		t.Fatal(err)
	}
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
	want := Conflicted{Step: 1, InStep: true, Name: catalog.ReadName{Definition: true, Schema: "public", Object: "t"}, Named: true}
	if d.Read.Step != want.Step || !d.Read.InStep || d.Read.Name.Schema != "public" || d.Read.Name.Object != "t" || !d.Read.Name.Definition || !d.Read.Named {
		t.Errorf("the conflict names %+v, want %+v", d.Read, want)
	}
}

// partsTable returns the definition of the table 7 with the columns c1
// INT64, its key, c2 STRING DEFAULT 'x', c3 INT64 AS (c1 * 2) STORED, c4
// DECIMAL(12, 2), c5 Struct(a INT64, b Nullable(STRING)), and c6
// Nullable(DECIMAL(12, 2)), as edit changes it.
func partsTable(t *testing.T, edit func(d *catalog.Table) error) *catalog.Table {
	t.Helper()
	amount, err := types.DecimalOf(12, 2)
	if err != nil {
		t.Fatal(err)
	}
	nullString, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	shape, err := types.StructOf([]types.Field{{Name: "a", Type: types.Of(types.Int64)}, {Name: "b", Type: nullString}})
	if err != nil {
		t.Fatal(err)
	}
	nullAmount, err := types.NullableOf(amount)
	if err != nil {
		t.Fatal(err)
	}
	d := catalog.NewTable(7)
	for i, typ := range []types.Type{types.Of(types.Int64), types.Of(types.String), types.Of(types.Int64), amount, shape, nullAmount} {
		if _, err := d.AddColumn(fmt.Sprintf("c%d", i+1), typ); err != nil {
			t.Fatal(err)
		}
	}
	d.Columns[1].Default = &catalog.Expression{SQL: "'x'"}
	d.Columns[2].Generated = &catalog.Expression{SQL: "c1 * 2"}
	if err := d.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if err := edit(d); err != nil {
		t.Fatal(err)
	}
	return d
}

// descriptorOf returns the key and the value of the definition d.
func descriptorOf(t *testing.T, d *catalog.Table) []string {
	t.Helper()
	value, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	return []string{string(catalog.DescriptorKey(d.ID)), string(value)}
}

// usesParts returns a transaction on the table of partsTable that used,
// in its statements 0 to 3, the DEFAULT of c2 and of c6, the expression of
// c3, the column c4, which it read, and the column c5, which it wrote by its
// name, and that wrote elsewhere, with its request.
func usesParts(t *testing.T) (*Tx, commitrequest.Request) {
	t.Helper()
	def := partsTable(t, func(*catalog.Table) error { return nil })
	tx := New(newSnapshot(3, descriptorOf(t, def)...), &counter{}, request(t))
	for step, use := range []ColumnUse{
		{Defaults: []catalog.ColumnID{2, 6}},
		{Generated: []catalog.ColumnID{3}},
		{Read: []catalog.ColumnID{4}},
		{Written: []catalog.ColumnID{5}},
	} {
		if _, err := tx.BeginStatement(step); err != nil {
			t.Fatal(err)
		}
		tx.UseTable(7, "public", "t", qualifiedIdent("public.t"))
		tx.UseColumns(def, "public", "t", qualifiedIdent("public.t"), use)
	}
	if err := tx.Put([]byte("\x7felsewhere"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	req, _, err := tx.Request()
	if err != nil {
		t.Fatal(err)
	}
	return tx, req
}

// A transaction that wrote conflicts at its commit on the definition of a
// table, with the first statement whose use the change breaks, when a
// change after its snapshot changed a part of the definition of a column
// that a statement used: the DEFAULT of a column that it left out, the
// expression of a generated column of the rows that it wrote, and the type
// of each column that it used, with the digits of a DECIMAL and the fields
// of a Struct. A change of a part that no statement used is no conflict, and so
// is a rename, which changes the text of a generated expression and keeps
// what it computes, the drop of a column whose DEFAULT alone a statement
// used, and a change of the type of a column with no DEFAULT that a
// statement left out, which gets NULL in each type.
func TestACommitAfterAChangeOfAPartOfAColumnThatItUsedConflicts(t *testing.T) {
	nullString, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		edit func(d *catalog.Table) error
		// step is the statement of the conflict, or -1 for no conflict.
		step int
	}{
		{"a new DEFAULT of a column that no statement left out", func(d *catalog.Table) error {
			d.Columns[3].Default = &catalog.Expression{SQL: "0"}
			return nil
		}, -1},
		{"a rename of the column that a generated expression reads", func(d *catalog.Table) error {
			d.Columns[0].Name = "k"
			d.Columns[2].Generated = &catalog.Expression{SQL: "k * 2"}
			return nil
		}, -1},
		{"a drop of the column whose DEFAULT a statement used", func(d *catalog.Table) error {
			d.Columns = slices.Delete(d.Columns, 1, 2)
			return nil
		}, -1},
		{"a type of a column with no DEFAULT that a statement left out", func(d *catalog.Table) error {
			d.Columns[5].Type = typestest.Nullable(typestest.Must(types.DecimalOf(18, 2)))
			return nil
		}, -1},
		{"a DEFAULT of a column with none that a statement left out", func(d *catalog.Table) error {
			d.Columns[5].Default = &catalog.Expression{SQL: "1.5"}
			return nil
		}, 0},
		{"SET DEFAULT", func(d *catalog.Table) error {
			d.Columns[1].Default = &catalog.Expression{SQL: "'y'"}
			return nil
		}, 0},
		{"DROP DEFAULT", func(d *catalog.Table) error {
			d.Columns[1].Default = nil
			return nil
		}, 0},
		{"a type of the column whose DEFAULT a statement used", func(d *catalog.Table) error {
			d.Columns[1].Type = nullString
			return nil
		}, 0},
		{"DROP EXPRESSION", func(d *catalog.Table) error {
			d.Columns[2].Generated = nil
			return nil
		}, 1},
		{"a type of a column that a statement read", func(d *catalog.Table) error {
			d.Columns[3].Type = typestest.Must(types.DecimalOf(18, 2))
			return nil
		}, 2},
		{"a drop of a column that a statement read", func(d *catalog.Table) error {
			d.Columns = slices.Delete(d.Columns, 3, 4)
			return nil
		}, 2},
		{"RENAME FIELD of a column that a statement wrote", func(d *catalog.Table) (err error) {
			d.Columns[4].Type, err = d.Columns[4].Type.RenameStructField([]string{"b"}, "bb")
			return err
		}, 3},
		{"DROP FIELD of a column that a statement wrote", func(d *catalog.Table) (err error) {
			d.Columns[4].Type, err = d.Columns[4].Type.DropStructField([]string{"b"})
			return err
		}, 3},
		{"DROP FIELD and ADD FIELD of the same name and type", func(d *catalog.Table) (err error) {
			c := &d.Columns[4]
			if c.Type, err = c.Type.DropStructField([]string{"b"}); err != nil {
				return err
			}
			c.Type, c.MaxFieldID, err = c.Type.AddStructField([]string{"b"}, nullString, c.MaxFieldID)
			return err
		}, 3},
	} {
		tx, req := usesParts(t)
		after := newSnapshot(9, descriptorOf(t, partsTable(t, c.edit))...)
		_, err := tx.BuildAgain(req, after, catalog.NewVersions().Take(6), &changeRecorder{})
		if c.step < 0 {
			if err != nil {
				t.Errorf("BuildAgain after %s: %v", c.name, err)
			}
			continue
		}
		d, ok := errors.AsType[DefinitionChanged](err)
		if !ok || d.Read.Step != c.step || !d.Read.InStep || !d.Read.Named || !d.Read.Name.Definition || d.Read.Name.Schema != "public" || d.Read.Name.Object != "t" {
			t.Errorf("BuildAgain after %s = %v, want DefinitionChanged on the definition of public.t at the statement %d", c.name, err, c.step)
		}
	}
}

// A transaction that wrote nothing but the record of its idempotency key
// completes on its snapshot, as a transaction that wrote nothing does: a
// change of a part of a column that it read, and the drop of the column,
// are no conflict, and the request has the catalog version of the commit.
func TestACommitOfATransactionThatWroteOnlyItsRecordFollowsNoChange(t *testing.T) {
	def := partsTable(t, func(*catalog.Table) error { return nil })
	for _, edit := range []func(d *catalog.Table) error{
		func(d *catalog.Table) error {
			d.Columns[3].Type = typestest.Must(types.DecimalOf(18, 2))
			return nil
		},
		func(d *catalog.Table) error {
			d.Columns = slices.Delete(d.Columns, 3, 4)
			return nil
		},
	} {
		tx := New(newSnapshot(3, descriptorOf(t, def)...), &counter{}, request(t))
		if _, err := tx.BeginStatement(0); err != nil {
			t.Fatal(err)
		}
		tx.UseTable(7, "public", "t", qualifiedIdent("public.t"))
		tx.UseColumns(def, "public", "t", qualifiedIdent("public.t"), ColumnUse{Read: []catalog.ColumnID{4}})
		if err := tx.Record(commitrequest.Mark{Key: []byte("\x05\x00k"), Value: commitrequest.LeaderTime}); err != nil {
			t.Fatal(err)
		}
		req, _, err := tx.Request()
		if err != nil {
			t.Fatal(err)
		}
		again, err := tx.BuildAgain(req, newSnapshot(9, descriptorOf(t, partsTable(t, edit))...), catalog.NewVersions().Take(6), &changeRecorder{})
		if err != nil {
			t.Fatalf("BuildAgain of a transaction that wrote only its record: %v", err)
		}
		if again.BaseCatalogVersion != 6 || len(again.Marks) != 1 || len(again.Mutations) != 0 {
			t.Errorf("the request built again has the catalog %d, %d marks, and %d mutations; want 6, the mark of the record, and none", again.BaseCatalogVersion, len(again.Marks), len(again.Mutations))
		}
	}
}

// The commit keeps the mark of a counter only when the catalog of the
// commit keeps the counter: a counter of a table that the Builder drops, or
// that the catalog does not have, has no mark. The other marks stay.
func TestBuildAgainKeepsTheMarksOfTheCountersThatTheCatalogKeeps(t *testing.T) {
	tx := New(newSnapshot(3, append(definition(t, 7, 2), definition(t, 8, 2)...)...), &counter{}, request(t))
	mark := func(table catalog.ObjectID) commitrequest.Mark {
		key, err := tablekey.AutoIncrementKey(table, 2, keyspace.NoTenant())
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
	if err := tx.Put([]byte("\x7fr"), []byte("v")); err != nil {
		t.Fatal(err)
	}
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
	d.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: 8, Link: 1, TableName: "public.u", LinkName: "t", Enforced: true})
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
		if _, err := tx.BeginStatement(0); err != nil {
			t.Fatal(err)
		}
		tx.UseTable(7, "public", "t", qualifiedIdent("public.t"))
		tx.Truncated(def, tenant.Key{})
		rows := tablekey.TableRowGroupSpan(7)
		deleteRange(t, tx, rows.Start, rows.End)
		if again {
			if _, err := tx.BeginStatement(1); err != nil {
				t.Fatal(err)
			}
			if err := tx.PutRow(append(slices.Clone(rows.Start), 1), []byte("v"), fromRows{def: def}); err != nil {
				t.Fatal(err)
			}
			if tx.HasTruncated(7, tenant.Key{}) {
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

type stepEchoBuilder struct {
	changes []RowChange
}

func (b *stepEchoBuilder) Rows(_ Rows, def *catalog.Table, changes []RowChange, _ func([]byte) ([]byte, bool, error), w RowWriter) error {
	b.changes = slices.Clone(changes)
	for _, ch := range changes {
		if err := w.RecordRebuildRead(nil, commitrequest.Point(ch.Key), ch.Step); err != nil {
			return err
		}
		var err error
		if ch.Deleted {
			err = w.DeleteRow(ch.Key, fromRows{def: def, from: ch.Origin})
		} else {
			err = w.PutRow(ch.Key, ch.Value, fromRows{def: def, from: ch.Origin})
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (*stepEchoBuilder) Counter(*catalog.Table, []byte) (bool, error) { return true, nil }
func (*stepEchoBuilder) Truncation(*catalog.Table, *catalog.Table) error {
	return nil
}
func (*stepEchoBuilder) Event(_ *catalog.EventSchema, _ catalog.StreamRef, e logentry.StreamEvent) (logentry.StreamEvent, error) {
	return e, nil
}
func (*stepEchoBuilder) EventLog(_ *catalog.Event, _ catalog.EventRef, e logentry.StreamEvent) (logentry.StreamEvent, error) {
	return e, nil
}

func TestRowChangeStepPreservedAcrossBuildAgainAndOmittedForInteractive(t *testing.T) {
	oldDef := tableOf(t, 7, 1)
	keyPut := []byte("\x7fa")
	keyDel := []byte("\x7fb")

	// Batch transaction records Step=0/1 and preserves both across two BuildAgain rounds.
	tx := New(newSnapshot(3, definition(t, 7, 1)...), &counter{}, request(t))
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutRow(keyPut, []byte("v1"), fromRows{def: oldDef}); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.BeginStatement(1); err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteRow(keyDel, fromRows{def: oldDef}); err != nil {
		t.Fatal(err)
	}
	req, _, err := tx.Request()
	if err != nil {
		t.Fatal(err)
	}
	b1 := &stepEchoBuilder{}
	req, err = tx.BuildAgain(req, newSnapshot(5, definition(t, 7, 2)...), catalog.NewVersions().Take(5), b1)
	if err != nil {
		t.Fatalf("1st BuildAgain: %v", err)
	}
	b2 := &stepEchoBuilder{}
	if _, err := tx.BuildAgain(req, newSnapshot(7, definition(t, 7, 3)...), catalog.NewVersions().Take(7), b2); err != nil {
		t.Fatalf("2nd BuildAgain: %v", err)
	}
	for round, got := range [][]RowChange{b1.changes, b2.changes} {
		if len(got) != 2 || got[0].Step != opt.Some(0) || got[1].Step != opt.Some(1) {
			t.Fatalf("round %d steps = %+v, want [Some(0), Some(1)]", round+1, got)
		}
	}
	if c := tx.Conflicted(len(req.Reads) + 1); !c.InStep || c.Step != 1 {
		t.Fatalf("Conflicted for rebuild read 1 = %+v, want Step=1 InStep=true", c)
	}

	// Interactive transaction omits Step even after BeginStatement(0).
	itx := NewInteractiveWithShared(newSnapshot(3, definition(t, 7, 1)...), nil, &counter{}, request(t))
	if _, err := itx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	if err := itx.PutRow(keyPut, []byte("v1"), fromRows{def: oldDef}); err != nil {
		t.Fatal(err)
	}
	ireq, _, err := itx.Request()
	if err != nil {
		t.Fatal(err)
	}
	bi := &stepEchoBuilder{}
	if _, err := itx.BuildAgain(ireq, newSnapshot(5, definition(t, 7, 2)...), catalog.NewVersions().Take(5), bi); err != nil {
		t.Fatalf("interactive BuildAgain: %v", err)
	}
	if len(bi.changes) != 1 || bi.changes[0].Step.IsSome() {
		t.Fatalf("interactive RowChange.Step = %+v, want None", bi.changes)
	}
	if c := itx.Conflicted(len(ireq.Reads)); c.InStep {
		t.Fatalf("interactive Conflicted for rebuild read = %+v, want InStep=false", c)
	}
}
