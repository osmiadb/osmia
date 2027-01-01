package rowwrite

import (
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// linkedPair returns a parent table with the ID 70 and a child table with the
// ID 71 whose ENFORCED link l names the key of the parent: its primary key
// for a zero unique, and its UNIQUE constraint on code otherwise.
//
//	parent: id INT64 (1), code Nullable(STRING) (2), PRIMARY KEY (id), UNIQUE (code)
//	child:  id INT64 (1), p Nullable(INT64) (2), c Nullable(STRING) (3),
//	        PRIMARY KEY (id), INDEX (p), INDEX (c)
func linkedPair(t *testing.T, unique bool) (parent, child codec.Table) {
	t.Helper()
	pdef := catalog.NewTable(70)
	for _, c := range []catalog.Column{{Name: "id", Type: int64Type}, {Name: "code", Type: nullString}} {
		if _, err := pdef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := pdef.SetPrimaryKey("parent_pk", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	uid, err := pdef.AddUnique("code_key", []catalog.ColumnID{2})
	if err != nil {
		t.Fatal(err)
	}
	cdef := catalog.NewTable(71)
	for _, c := range []catalog.Column{{Name: "id", Type: int64Type}, {Name: "p", Type: nullInt64}, {Name: "c", Type: nullString}} {
		if _, err := cdef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := cdef.SetPrimaryKey("child_pk", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, col := range []catalog.ColumnID{2, 3} {
		if _, err := cdef.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	l := catalog.Link{Name: "l", Columns: []catalog.ColumnID{2}, TargetTable: 70, TargetSchema: "public", TargetName: "parents", Enforced: true}
	cols, key := []int{1}, []int{0}
	if unique {
		l.Columns, l.TargetUnique, cols, key = []catalog.ColumnID{3}, uid, []int{2}, []int{1}
	}
	if l.ID, err = cdef.AddLink(l); err != nil {
		t.Fatal(err)
	}
	parent = codec.Table{TableRef: catalog.TableRef{Def: pdef, Name: "public.parents", Links: &catalog.Links{
		TableIncoming: []catalog.TableIncoming{{Def: cdef, Name: "public.children", Link: l, Columns: cols, Key: key}},
	}}}
	child = codec.Table{TableRef: catalog.TableRef{Def: cdef, Name: "public.children", Links: &catalog.Links{
		TableTargets: []catalog.TableTarget{{Link: l, Columns: cols, Def: pdef, Name: "public.parents"}},
	}}}
	return parent, child
}

// The checks of the rows that one statement removes read the rows that point
// to each removed key through one source for each read name of the link, so
// the sources of a statement do not grow with its rows.
func TestTheChecksOfOneStatementShareTheSourcesOfTheirReads(t *testing.T) {
	for _, unique := range []bool{false, true} {
		sources := func(n int) int {
			m := newBitmapMemTxn()
			parent, _ := linkedPair(t, unique)
			olds := make([]Change, n)
			for i := range n {
				row := encoded(t, parent, []types.Value{types.Int64Value(int64(i)), types.StringValue(fmt.Sprintf("c%d", i))})
				if err := Apply(m, statement(t), &parent, "VALUES", Change{New: opt.Some(CheckedRow{row: *row, valid: true})}); err != nil {
					t.Fatal(err)
				}
				olds[i] = Change{Old: opt.Some(storedRow(t, m, parent, row.Values)), N: i}
			}
			m.resetCounters()
			if err := Apply(m, statement(t), &parent, "DELETE", olds...); err != nil {
				t.Fatalf("DELETE of %d rows: %v", n, err)
			}
			distinct := map[catalog.ReadSource]bool{}
			for _, src := range m.readSources {
				distinct[src] = true
			}
			return len(distinct)
		}
		few, many := sources(50), sources(5000)
		if few != many || many > 3 {
			t.Errorf("unique %t: the DELETE of 50 rows reads through %d sources, and of 5000 rows through %d, want the same few", unique, few, many)
		}
	}
}

// A link to a UNIQUE constraint needs a row with the values of its tuple, and
// a statement that takes a tuple away from its row needs no row that names
// it at the end of the statement: a swap of the tuples of two rows takes
// none away. A tuple with a NULL is the target of no row, so its removal
// reads no row of the child.
func TestTheChecksOfALinkToAUniqueConstraintSeeTheEndOfTheStatement(t *testing.T) {
	m := newBitmapMemTxn()
	parent, child := linkedPair(t, true)
	prow := func(id int64, code types.Value) *codec.Row {
		return encoded(t, parent, []types.Value{types.Int64Value(id), code})
	}
	crow := func(id int64, code types.Value) *codec.Row {
		return encoded(t, child, []types.Value{types.Int64Value(id), types.Null(), code})
	}
	a, b, n := prow(1, types.StringValue("A")), prow(2, types.StringValue("B")), prow(3, types.Null())
	if err := Apply(m, statement(t), &parent, "VALUES", Change{New: opt.Some(CheckedRow{row: *a, valid: true})}, Change{New: opt.Some(CheckedRow{row: *b, valid: true}), N: 1}, Change{New: opt.Some(CheckedRow{row: *n, valid: true}), N: 2}); err != nil {
		t.Fatal(err)
	}
	oldA, oldB, oldN := storedRow(t, m, parent, a.Values), storedRow(t, m, parent, b.Values), storedRow(t, m, parent, n.Values)
	if err := Apply(m, statement(t), &child, "VALUES", Change{New: opt.Some(CheckedRow{row: *crow(10, types.StringValue("A")), valid: true})}, Change{New: opt.Some(CheckedRow{row: *crow(11, types.StringValue("B")), valid: true}), N: 1}); err != nil {
		t.Fatalf("INSERT of rows that name the tuples of rows: %v", err)
	}
	err := Apply(m, statement(t), &child, "VALUES", Change{New: opt.Some(CheckedRow{row: *crow(12, types.StringValue("Z")), valid: true})})
	wantReason(t, "INSERT of a row that names no tuple", err, reasons.ReferenceViolation)

	err = Apply(m, statement(t), &parent, "UPDATE", Change{Old: opt.Some(oldA), New: opt.Some(CheckedRow{row: *prow(1, types.StringValue("Q")), valid: true})})
	wantReason(t, "UPDATE of a tuple that a row names", err, reasons.DependentsExist)
	err = Apply(m, statement(t), &parent, "DELETE", Change{Old: opt.Some(oldB)})
	wantReason(t, "DELETE of a row whose tuple a row names", err, reasons.DependentsExist)
	a2, b2 := prow(1, types.StringValue("B")), prow(2, types.StringValue("A"))
	if err := Apply(m, statement(t), &parent, "UPDATE", Change{Old: opt.Some(oldA), New: opt.Some(CheckedRow{row: *a2, valid: true})}, Change{Old: opt.Some(oldB), New: opt.Some(CheckedRow{row: *b2, valid: true}), N: 1}); err != nil {
		t.Fatalf("UPDATE that swaps the tuples of two rows: %v", err)
	}

	m.resetCounters()
	if err := Apply(m, statement(t), &parent, "DELETE", Change{Old: opt.Some(oldN)}); err != nil {
		t.Fatalf("DELETE of a row whose tuple holds a NULL: %v", err)
	}
	for _, src := range m.readSources {
		if _, ok := src.(tableIncomingSource); ok {
			t.Errorf("the DELETE of a row whose tuple holds a NULL reads the rows of the child through %v", src.ReadName())
		}
	}
}

// ApplyRow checks a change that takes a tuple away before it writes the row:
// a row of the child that names the tuple fails it, and so does the new row
// when it still names the tuple of its old row, while the old row that names
// its own tuple does not.
func TestApplyRowChecksTheTupleThatAChangeTakesAway(t *testing.T) {
	m := newBitmapMemTxn()
	pdef := catalog.NewTable(72)
	for _, c := range []catalog.Column{{Name: "id", Type: int64Type}, {Name: "code", Type: stringType}, {Name: "up", Type: nullString}} {
		if _, err := pdef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := pdef.SetPrimaryKey("cats_pk", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	uid, err := pdef.AddUnique("code_key", []catalog.ColumnID{2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pdef.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	l := catalog.Link{Name: "up", Columns: []catalog.ColumnID{3}, TargetTable: 72, TargetSchema: "public", TargetName: "cats", Enforced: true, TargetUnique: uid}
	if l.ID, err = pdef.AddLink(l); err != nil {
		t.Fatal(err)
	}
	cats := codec.Table{TableRef: catalog.TableRef{Def: pdef, Name: "public.cats", Links: &catalog.Links{
		TableTargets:  []catalog.TableTarget{{Link: l, Columns: []int{2}, Def: pdef, Name: "public.cats"}},
		TableIncoming: []catalog.TableIncoming{{Def: pdef, Name: "public.cats", Link: l, Columns: []int{2}, Key: []int{1}}},
	}}}
	row := func(id int64, code string, up types.Value) *codec.Row {
		return encoded(t, cats, []types.Value{types.Int64Value(id), types.StringValue(code), up})
	}
	self, root, kid := row(1, "self", types.StringValue("self")), row(2, "root", types.Null()), row(3, "kid", types.StringValue("root"))
	for i, r := range []*codec.Row{self, root, kid} {
		if err := ApplyRow(m, statement(t), &cats, "VALUES", Change{New: opt.Some(CheckedRow{row: *r, valid: true}), N: i}); err != nil {
			t.Fatalf("ApplyRow of the row %d: %v", i, err)
		}
	}
	me := row(1, "me", types.StringValue("me"))
	if err := ApplyRow(m, statement(t), &cats, "VALUES", Change{Old: opt.Some(storedRow(t, m, cats, self.Values)), New: opt.Some(CheckedRow{row: *me, valid: true})}); err != nil {
		t.Fatalf("ApplyRow of a row that names its own tuple and changes both: %v", err)
	}
	err = ApplyRow(m, statement(t), &cats, "VALUES", Change{Old: opt.Some(storedRow(t, m, cats, root.Values)), New: opt.Some(CheckedRow{row: *row(2, "top", types.Null()), valid: true})})
	wantReason(t, "ApplyRow of a tuple that another row names", err, reasons.DependentsExist)
	err = ApplyRow(m, statement(t), &cats, "VALUES", Change{Old: opt.Some(storedRow(t, m, cats, me.Values)), New: opt.Some(CheckedRow{row: *row(1, "new", types.StringValue("me")), valid: true})})
	wantReason(t, "ApplyRow of a row that keeps naming the tuple that it gives up", err, reasons.DependentsExist)
}

// The checks that ApplyRow makes for the tuples that several rows take
// away read the child through one source: the source of a read of a link
// is a value, so the sources of a statement do not grow with its rows.
func TestTheChecksOfApplyRowShareOneSourceForEachReadOfALink(t *testing.T) {
	m := newBitmapMemTxn()
	parent, _ := linkedPair(t, true)
	prow := func(id int64, code string) *codec.Row {
		return encoded(t, parent, []types.Value{types.Int64Value(id), types.StringValue(code)})
	}
	codes := []string{"A", "B", "C"}
	var old []*codec.Row
	for i, code := range codes {
		r := prow(int64(i+1), code)
		if err := ApplyRow(m, statement(t), &parent, "VALUES", Change{New: opt.Some(CheckedRow{row: *r, valid: true}), N: i}); err != nil {
			t.Fatal(err)
		}
		old = append(old, r)
	}
	m.resetCounters()
	acct := statement(t)
	for i, r := range old {
		if err := ApplyRow(m, acct, &parent, "UPDATE", Change{Old: opt.Some(storedRow(t, m, parent, r.Values)), New: opt.Some(CheckedRow{row: *prow(int64(i+1), codes[i]+"2"), valid: true}), N: i}); err != nil {
			t.Fatal(err)
		}
	}
	var sources []catalog.ReadSource
	for _, src := range m.readSources {
		if _, ok := src.(tableIncomingSource); ok && !slices.Contains(sources, src) {
			sources = append(sources, src)
		}
	}
	if len(sources) != 1 {
		t.Errorf("the checks of 3 rows read the child through %d sources, want 1", len(sources))
	}
}
