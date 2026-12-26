package bind

import (
	"errors"
	"maps"
	"slices"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// schema is a catalog of tables in the namespace public that the tests
// build with CREATE TABLE, as the commit of each would leave it.
type schema struct {
	t    *testing.T
	tabs tables
	next catalog.ObjectID
}

// newSchema returns a schema with the tables that the CREATE TABLE
// statements ddl create, in their order.
func newSchema(t *testing.T, ddl ...string) *schema {
	t.Helper()
	s := &schema{t: t, tabs: tables{}, next: 20}
	for _, sql := range ddl {
		s.create(sql)
	}
	return s
}

// create binds the CREATE TABLE sql in s, and adds the table, with its
// table-level LINKs recorded in the definitions of their targets.
func (s *schema) create(sql string) *catalog.Table {
	s.t.Helper()
	st, err := bindIn(s.t, sql, s.tabs, s.tabs)
	if err != nil {
		s.t.Fatalf("%s: %v", sql, err)
	}
	c := st.(*CreateTable)
	c.Def.SetID(s.next)
	s.next++
	for _, lnk := range c.Def.Links {
		if lnk.TargetTable != c.Def.ID {
			target := s.byID(lnk.TargetTable)
			target.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: c.Def.ID, Link: lnk.ID, TableName: c.Full, LinkName: lnk.Name, Enforced: lnk.Enforced})
		}
	}
	s.tabs[c.Name] = c.Def
	return c.Def
}

// byID returns the table id of s.
func (s *schema) byID(id catalog.ObjectID) *catalog.Table {
	for _, t := range s.tabs {
		if t.ID == id {
			return t
		}
	}
	s.t.Fatalf("no table %d", id)
	return nil
}

// alter binds the ALTER TABLE sql in s, whose tables all existed at the
// snapshot of the transaction, and checks that it reads nothing through
// the catalog of the uses.
func (s *schema) alter(sql string) (*AlterTable, error) {
	s.t.Helper()
	return s.alterIn(sql, s.tabs)
}

// alterIn binds the ALTER TABLE sql in s, with the tables of snapshot at
// the snapshot of the transaction.
func (s *schema) alterIn(sql string, snapshot catalog.Reader) (*AlterTable, error) {
	s.t.Helper()
	st, err := bindAlter(s.t, sql, s.tabs, s.tabs, snapshot)
	if err != nil {
		return nil, err
	}
	return st.(*AlterTable), nil
}

// must binds the ALTER TABLE sql in s, as alter does, and fails the test
// when it fails.
func (s *schema) must(sql string) *AlterTable {
	s.t.Helper()
	a, err := s.alter(sql)
	if err != nil {
		s.t.Fatalf("%s: %v", sql, err)
	}
	return a
}

// peer returns the definition of the table id that a writes, or nil.
func peer(a *AlterTable, id catalog.ObjectID) *catalog.Table {
	if i := slices.IndexFunc(a.Peers, func(p catalog.TableDefinition) bool { return p.Def.ID == id }); i >= 0 {
		return a.Peers[i].Def
	}
	return nil
}

// wantError fails the test when err does not have the reason want and the
// metadata meta, when meta is not nil.
func wantError(t *testing.T, what string, err error, want reasons.Error, meta map[string]string) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Errorf("%s: %v, want %v", what, err, want)
		return
	}
	if meta == nil {
		return
	}
	got := map[string]string{}
	if d := e.Wire("").Details(); len(d) > 0 {
		detail, err := connectproto.UnmarshalErrorDetail(d[0])
		if err != nil {
			t.Fatal(err)
		}
		got = detail.(*errdetails.ErrorInfo).GetMetadata()
	}
	if !maps.Equal(got, meta) {
		t.Errorf("%s: metadata %v, want %v", what, got, meta)
	}
}

// columnNamed returns the column name of def, or fails the test.
func columnNamed(t *testing.T, def *catalog.Table, name string) catalog.Column {
	t.Helper()
	pos, found := def.ColumnIndexByName(name)
	if !found {
		t.Fatalf("the table %d has no column %s: %v", def.ID, name, def.Columns)
	}
	return def.Columns[pos]
}

const createItems = "CREATE TABLE items (id INT64, name STRING, qty INT64, PRIMARY KEY (id))"

// ADD COLUMN that the rows take at once adds the column last, with an ID
// that no column had, and with the DEFAULT that the statement evaluates for
// the rows that are there: none for a column that allows NULL without a
// DEFAULT, and a constant or now() otherwise.
func TestAddColumnOfAValueForEveryRowAppliesAtOnce(t *testing.T) {
	s := newSchema(t, createItems)
	items := s.tabs["items"]
	items.MaxColumnID = 7
	for _, c := range []struct {
		sql      string
		typ      string
		origin   bool
		nullable bool
	}{
		{"ALTER TABLE items ADD COLUMN note Nullable(STRING)", "Nullable(STRING)", false, true},
		{"ALTER TABLE items ADD COLUMN note Nullable(STRING) DEFAULT 'x'", "Nullable(STRING)", true, true},
		{"ALTER TABLE items ADD COLUMN note INT64 DEFAULT 5", "INT64", true, false},
		{"ALTER TABLE items ADD COLUMN note TIMESTAMP DEFAULT now()", "TIMESTAMP", true, false},
		{"ALTER TABLE items ADD COLUMN note TIMESTAMP DEFAULT now() + INTERVAL '1 day'", "TIMESTAMP", true, false},
	} {
		a := s.must(c.sql)
		n := len(a.Def.Columns)
		col := a.Def.Columns[n-1]
		if n != 4 || col.Name != "note" || col.ID != 8 || a.Def.MaxColumnID != 8 || !col.HasOriginDefault || col.Type.String() != c.typ {
			t.Errorf("%s: the columns are %+v, want note last with the ID 8, the type %s, and a value of the rows before it", c.sql, a.Def.Columns, c.typ)
		}
		if got := a.Origin != nil; got != c.origin || (got && a.Origin.Pos != n-1) {
			t.Errorf("%s: Origin %+v, want one at the position %d: %v", c.sql, a.Origin, n-1, c.origin)
		}
		if len(items.Columns) != 3 {
			t.Fatalf("%s changed the definition that the catalog keeps", c.sql)
		}
	}
}

// ADD COLUMN of a column that does not allow NULL and has no DEFAULT gives
// no value to the rows that are there, and fails with INVALID_REQUEST on a
// table that existed before the transaction. A table that the transaction
// created has no rows, and takes it. The other rules of a column of CREATE
// TABLE hold.
func TestAddColumnKeepsTheRulesOfAColumn(t *testing.T) {
	s := newSchema(t, createItems)
	none := tables{}
	for _, c := range []struct {
		sql      string
		snapshot catalog.Reader
		want     reasons.Error
		meta     map[string]string
	}{
		{"ALTER TABLE items ADD COLUMN note STRING", s.tabs, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN note STRING DEFAULT NULL", s.tabs, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN name Nullable(STRING)", s.tabs, reasons.ObjectAlreadyExists, map[string]string{"objectType": "COLUMN", "objectName": "public.items.name"}},
		{"ALTER TABLE items ADD COLUMN _note Nullable(STRING)", s.tabs, reasons.InvalidValue, nil},
		{"ALTER TABLE items ADD COLUMN Note Nullable(STRING)", s.tabs, reasons.InvalidValue, nil},
		{"ALTER TABLE items ADD COLUMN note Nullable(STRING) TTL (now()) SET NULL", s.tabs, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN note INT64 DEFAULT 'x'", s.tabs, reasons.TypeMismatch, nil},
		{"ALTER TABLE items ADD COLUMN note INT64 DEFAULT qty", s.tabs, reasons.InvalidRequest, nil},
		{"START JOB ALTER TABLE items ADD COLUMN note Nullable(INT64)", s.tabs, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN n STRING AUTO_INCREMENT", none, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN g INT64 AS (qty + uuidv7()) STORED", none, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN tags Nullable(Array(STRING))", s.tabs, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN attrs Nullable(Map(STRING, INT64))", none, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN st Nullable(Struct(a Nullable(Array(INT64))))", s.tabs, reasons.InvalidRequest, nil},
	} {
		_, err := s.alterIn(c.sql, c.snapshot)
		wantError(t, c.sql, err, c.want, c.meta)
	}
	const add = "ALTER TABLE items ADD COLUMN note STRING"
	a, err := s.alterIn(add, none)
	if err != nil {
		t.Fatalf("%s on a table that the transaction created: %v", add, err)
	}
	if c := a.Def.Columns[len(a.Def.Columns)-1]; c.Name != "note" || a.Origin != nil {
		t.Errorf("%s added the column %q with Origin %+v, want note without Origin", add, c.Name, a.Origin)
	}
}

// ADD COLUMN whose values the DB computes for each row runs in a job on a
// table that existed: without START JOB it fails with INVALID_REQUEST, and
// with it binds to a DDLJobPlan with BackfillColumnJobOp. On a table that
// the transaction created, which has no rows, it applies at once, with the
// rules of CREATE TABLE.
func TestAddColumnOfAValueForEachRowAppliesAtOnceOnlyOnANewTable(t *testing.T) {
	s := newSchema(t, createItems, "CREATE TABLE tags (id INT64, label STRING, PRIMARY KEY (id))")
	for _, sql := range []string{
		"ALTER TABLE items ADD COLUMN g INT64 AS (qty * 2) STORED",
		"ALTER TABLE items ADD COLUMN n INT64 AUTO_INCREMENT",
		"ALTER TABLE items ADD COLUMN u UUID DEFAULT uuidv7()",
		"ALTER TABLE items ADD COLUMN u Nullable(UUID) DEFAULT uuidv4()",
	} {
		_, err := s.alter(sql)
		wantError(t, sql, err, reasons.InvalidRequest, nil)
		st, err := bindAlter(t, "START JOB "+sql, s.tabs, s.tabs, s.tabs)
		if err != nil {
			t.Fatalf("START JOB %s: %v", sql, err)
		}
		jp, ok := st.(*DDLJobPlan)
		if !ok {
			t.Fatalf("START JOB %s: got %T, want *DDLJobPlan", sql, st)
		}
		if _, ok := jp.Op.(BackfillColumnJobOp); !ok {
			t.Fatalf("START JOB %s: got op %T, want BackfillColumnJobOp", sql, jp.Op)
		}
		new := tables{"tags": s.tabs["tags"]}
		if _, err := s.alterIn(sql, new); err != nil {
			t.Errorf("%s on a new table: %v", sql, err)
		}
	}
	new := tables{"tags": s.tabs["tags"]}
	a, err := s.alterIn("ALTER TABLE items ADD COLUMN g INT64 AS (qty * 2) STORED", new)
	if err != nil {
		t.Fatal(err)
	}
	if g := a.Def.Columns[3]; g.Generated == nil || g.Generated.SQL != "qty * 2" || a.Origin != nil {
		t.Errorf("the generated column is %+v with Origin %v, want its expression and no Origin", g, a.Origin)
	}
	a, err = s.alterIn("ALTER TABLE items ADD COLUMN n INT64 AUTO_INCREMENT", new)
	if err != nil || !a.Def.Columns[3].AutoIncrement {
		t.Errorf("the AUTO_INCREMENT column is %+v (%v), want AUTO_INCREMENT", a, err)
	}
}

// An ENFORCED LINK that does not allow NULL closes no cycle of such links: to
// its own table, or back through other tables. A LINK with a Nullable column
// can, and so can a default LINK.
func TestAddLinkClosesNoCycleOfLinksThatDoNotAllowNull(t *testing.T) {
	s := newSchema(t,
		"CREATE TABLE a (id INT64, c_id INT64, c_opt Nullable(INT64), self_id INT64, self_opt Nullable(INT64), PRIMARY KEY (id), INDEX (c_id), INDEX (c_opt), INDEX (self_id), INDEX (self_opt))",
		"CREATE TABLE b (id INT64, a_id INT64, PRIMARY KEY (id), LINK a (a_id) TO a ENFORCED, INDEX (a_id))",
		"CREATE TABLE c (id INT64, b_id INT64, a_id INT64, PRIMARY KEY (id), LINK b (b_id) TO b ENFORCED, INDEX (b_id), INDEX (a_id))")
	none := tables{}
	for _, c := range []struct {
		sql  string
		want reasons.Error
	}{
		{"ALTER TABLE a ADD LINK c (c_id) TO c ENFORCED", reasons.InvalidRequest},
		{"ALTER TABLE a ADD LINK self (self_id) TO a ENFORCED", reasons.InvalidRequest},
		{"ALTER TABLE a ADD LINK c (c_id) TO c", reasons.Error{}},
		{"ALTER TABLE a ADD LINK self (self_id) TO a", reasons.Error{}},
		{"ALTER TABLE a ADD LINK c (c_opt) TO c ENFORCED", reasons.Error{}},
		{"ALTER TABLE a ADD LINK self (self_opt) TO a ENFORCED", reasons.Error{}},
		{"ALTER TABLE c ADD LINK a (a_id) TO a ENFORCED", reasons.Error{}},
	} {
		_, err := s.alterIn(c.sql, none)
		if got := reasonOf(err); got != c.want {
			t.Errorf("%s: %v, want the reason %v", c.sql, err, c.want)
		}
	}
	a, err := s.alterIn("ALTER TABLE a ADD LINK self (self_opt) TO a", none)
	if err != nil {
		t.Fatal(err)
	}
	lnk, ok := a.Def.LinkByName("self")
	if !ok || len(a.Peers) != 0 || !slices.Contains(a.Def.IncomingTableLinks, catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: a.Def.ID, Link: lnk.ID, TableName: "public.a", LinkName: "self"}) {
		t.Errorf("a link to its own table gives the peers %v and the links %v, want the link in the table itself", a.Peers, a.Def.IncomingTableLinks)
	}
}

// DROP COLUMN takes the column away with its index, while a column referenced
// by a constraint, generated column, or LINK fails with DEPENDENTS_EXIST.
// DROP LINK removes the link and the target's incoming entry, and keeps the
// index of its column.
func TestDropColumnTakesItsIndexAndLinkAndKeepsWhatOthersRead(t *testing.T) {
	s := newSchema(t,
		"CREATE TABLE tags (id INT64, org tk_string, PRIMARY KEY (id)) TENANT KEY (org)",
		`CREATE TABLE items (
			id INT64, org tk_string, name STRING, qty INT64, code STRING, total INT64 AS (qty * 2) STORED,
			tag_id Nullable(INT64), note STRING, label STRING, parent_id Nullable(INT64), PRIMARY KEY (id), INDEX (note), INDEX (tag_id),
			LINK tag (tag_id) TO tags, LINK parent (parent_id) TO items,
			CONSTRAINT code_key UNIQUE (code), CONSTRAINT name_ok CHECK (items.name <> '')) TENANT KEY (org)`)
	items := s.tabs["items"]
	for _, c := range []struct {
		sql  string
		want reasons.Error
		meta map[string]string
	}{
		{"ALTER TABLE items DROP COLUMN nope", reasons.ObjectNotFound, map[string]string{"objectType": "COLUMN", "objectName": "public.items.nope"}},
		{"ALTER TABLE items DROP COLUMN id", reasons.InvalidRequest, nil},
		{"ALTER TABLE items DROP COLUMN org", reasons.InvalidRequest, nil},
		{"ALTER TABLE items DROP COLUMN code", reasons.DependentsExist, map[string]string{"objectType": "CONSTRAINT", "objectName": "public.items.code_key"}},
		{"ALTER TABLE items DROP COLUMN name", reasons.DependentsExist, map[string]string{"objectType": "CONSTRAINT", "objectName": "public.items.name_ok"}},
		{"ALTER TABLE items DROP COLUMN qty", reasons.DependentsExist, map[string]string{"objectType": "COLUMN", "objectName": "public.items.total"}},
		{"ALTER TABLE items DROP COLUMN tag_id", reasons.DependentsExist, map[string]string{"objectType": "LINK", "objectName": "public.items.tag"}},
	} {
		_, err := s.alter(c.sql)
		wantError(t, c.sql, err, c.want, c.meta)
	}
	a := s.must("ALTER TABLE items DROP COLUMN total")
	if _, found := a.Def.ColumnIndexByName("total"); found || len(a.Def.Columns) != len(items.Columns)-1 || a.Def.MaxColumnID != items.MaxColumnID {
		t.Errorf("DROP COLUMN of a generated column gives the columns %v, want them without total and the same highest ID", a.Def.Columns)
	}
	note := columnNamed(t, items, "note")
	a = s.must("ALTER TABLE items DROP COLUMN note")
	if _, ok := a.Def.IndexOf(note.ID); ok {
		t.Errorf("the index of the dropped column stays")
	}
	tagID := columnNamed(t, items, "tag_id")
	a = s.must("ALTER TABLE items DROP LINK tag")
	if _, has := a.Def.IndexOf(tagID.ID); !has {
		t.Errorf("DROP LINK drops the index of its column: %v", a.Def.Indexes)
	}
	if tags := peer(a, s.tabs["tags"].ID); tags == nil || len(tags.IncomingTableLinks) != 0 || len(s.tabs["tags"].IncomingTableLinks) != 1 {
		t.Errorf("DROP LINK gives the target %+v, want it without the link", tags)
	}
	parentLnk, _ := items.LinkByName("parent")
	a = s.must("ALTER TABLE items DROP LINK parent")
	if len(a.Peers) != 0 || slices.ContainsFunc(a.Def.IncomingTableLinks, func(l catalog.IncomingTableLink) bool { return l.Link == parentLnk.ID }) {
		t.Errorf("DROP LINK to its own table gives the peers %v and the links %v, want neither", a.Peers, a.Def.IncomingTableLinks)
	}
}

// RENAME TO moves the name in its namespace, writes the new name into the
// links in both directions, and into a CHECK constraint that writes the
// name of the table in front of a column.
func TestRenameTableMovesTheNameAndTheNamesOfTheLinks(t *testing.T) {
	s := newSchema(t,
		"CREATE TABLE tags (id INT64, PRIMARY KEY (id))",
		`CREATE TABLE items (id INT64, qty INT64, tag_id Nullable(INT64), parent_id Nullable(INT64), PRIMARY KEY (id),
			LINK tag (tag_id) TO tags, LINK parent (parent_id) TO items,
			CONSTRAINT qty_ok CHECK (items.qty > 0 AND public.items.qty < 10 AND 'items' <> ''))`,
		"CREATE TABLE lines (id INT64, item_id INT64, PRIMARY KEY (id), LINK item (item_id) TO items)")
	for _, c := range []struct {
		sql  string
		want reasons.Error
		meta map[string]string
	}{
		{"ALTER TABLE items RENAME TO Goods", reasons.InvalidValue, nil},
		{"ALTER TABLE items RENAME TO lines", reasons.ObjectAlreadyExists, map[string]string{"objectType": "TABLE", "objectName": "public.lines"}},
		{"ALTER TABLE items RENAME TO items", reasons.ObjectAlreadyExists, map[string]string{"objectType": "TABLE", "objectName": "public.items"}},
	} {
		_, err := s.alter(c.sql)
		wantError(t, c.sql, err, c.want, c.meta)
	}
	items := s.tabs["items"]
	a := s.must("ALTER TABLE items RENAME TO goods")
	if a.Rename == nil || *a.Rename != (Rename{Namespace: catalog.PublicID, From: "items", To: "goods"}) {
		t.Errorf("Rename = %+v, want items to goods in public", a.Rename)
	}
	if got, want := a.Def.Checks[0].Condition.SQL, "goods.qty > 0 AND public.goods.qty < 10 AND 'items' <> ''"; got != want {
		t.Errorf("the CHECK constraint is %q, want %q", got, want)
	}
	if items.Checks[0].Condition.SQL == a.Def.Checks[0].Condition.SQL {
		t.Errorf("RENAME TO changed the definition that the catalog keeps")
	}
	parentLnk, ok := a.Def.LinkByName("parent")
	if !ok || parentLnk.TargetName != "goods" {
		t.Errorf("the link to its own table names %+v, want target goods", parentLnk)
	}
	tags := peer(a, s.tabs["tags"].ID)
	if tags == nil || tags.IncomingTableLinks[0].TableName != "public.goods" {
		t.Errorf("the target of a link of the table is %+v, want its link with the name public.goods", tags)
	}
	lines := peer(a, s.tabs["lines"].ID)
	itemLnk, ok := lines.LinkByName("item")
	if lines == nil || !ok || itemLnk.TargetName != "goods" {
		t.Errorf("the table of a link to the table is %+v, want its link to goods", lines)
	}
	for _, l := range a.Def.IncomingTableLinks {
		if want := map[catalog.ObjectID]string{a.Def.ID: "public.goods", s.tabs["lines"].ID: "public.lines"}[l.Table]; l.TableName != want {
			t.Errorf("the link %+v that points to the table has the name %s, want %s", l, l.TableName, want)
		}
	}
}

// RENAME COLUMN takes any column, and writes the new name into each
// expression that reads the column: in the table, by the name alone or
// after the name of the table. Other text that only looks the same stays.
func TestRenameColumnWritesTheNewNameIntoTheExpressions(t *testing.T) {
	s := newSchema(t,
		`CREATE TABLE items (id INT64, qty INT64, total INT64 AS (qty * "qty" + 1) STORED,
			s Struct(qty INT64), up INT64 AS (s.qty + id) STORED, PRIMARY KEY (id),
			CONSTRAINT qty_ok CHECK (items.qty > 0 AND 'qty' <> '' AND public.items.qty < 10))`)
	for _, c := range []struct {
		sql  string
		want reasons.Error
		meta map[string]string
	}{
		{"ALTER TABLE items RENAME COLUMN nope TO n", reasons.ObjectNotFound, map[string]string{"objectType": "COLUMN", "objectName": "public.items.nope"}},
		{"ALTER TABLE items RENAME COLUMN qty TO total", reasons.ObjectAlreadyExists, map[string]string{"objectType": "COLUMN", "objectName": "public.items.total"}},
		{"ALTER TABLE items RENAME COLUMN qty TO _qty", reasons.InvalidValue, nil},
	} {
		_, err := s.alter(c.sql)
		wantError(t, c.sql, err, c.want, c.meta)
	}
	a := s.must("ALTER TABLE items RENAME COLUMN qty TO amount")
	for _, c := range []struct{ got, want string }{
		{columnNamed(t, a.Def, "total").Generated.SQL, "amount * amount + 1"},
		{columnNamed(t, a.Def, "up").Generated.SQL, "s.qty + id"},
		{a.Def.Checks[0].Condition.SQL, "items.amount > 0 AND 'qty' <> '' AND public.items.amount < 10"},
	} {
		if c.got != c.want {
			t.Errorf("after RENAME COLUMN qty TO amount, an expression is %q, want %q", c.got, c.want)
		}
	}
	if len(a.Peers) != 0 {
		t.Errorf("RENAME COLUMN of a column outside the primary key changes the tables %v", a.Peers)
	}
	a = s.must(`ALTER TABLE items RENAME COLUMN id TO "select"`)
	if got, want := columnNamed(t, a.Def, "up").Generated.SQL, `s.qty + "select"`; got != want {
		t.Errorf("after RENAME COLUMN of the primary key, the expression of the table is %q, want %q", got, want)
	}
	a = s.must("ALTER TABLE items RENAME COLUMN s TO t")
	if got, want := columnNamed(t, a.Def, "up").Generated.SQL, "t.qty + id"; got != want {
		t.Errorf("after RENAME COLUMN of a Struct, the expression is %q, want %q", got, want)
	}
}

// RENAME COLUMN that would make an expression read another name fails with
// the error of the expression: a column with the name of the table makes
// the name in front of a column of a CHECK constraint name both.
func TestRenameColumnFailsWhenAnExpressionWouldNoLongerBind(t *testing.T) {
	s := newSchema(t, "CREATE TABLE items (id INT64, qty INT64, PRIMARY KEY (id), CHECK (items.qty > 0))")
	_, err := s.alter("ALTER TABLE items RENAME COLUMN id TO items")
	wantError(t, "RENAME COLUMN id TO items", err, reasons.InvalidRequest, nil)
}

// SET DEFAULT and DROP DEFAULT change the DEFAULT of later rows, and keep
// the value of the rows that were there when ADD COLUMN added the column.
// A generated column and an AUTO_INCREMENT column take no DEFAULT.
func TestSetAndDropDefaultKeepTheValueOfTheRowsBeforeTheColumn(t *testing.T) {
	s := newSchema(t, "CREATE TABLE items (id INT64, qty INT64, total INT64 AS (qty) STORED, n INT64 AUTO_INCREMENT, PRIMARY KEY (id))")
	items := s.tabs["items"]
	items.Columns[1].HasOriginDefault, items.Columns[1].OriginDefault = true, []byte{2, 10}
	a := s.must("ALTER TABLE items ALTER COLUMN qty SET DEFAULT 7")
	if c := a.Def.Columns[1]; c.Default == nil || c.Default.SQL != "7" || !c.HasOriginDefault || !slices.Equal(c.OriginDefault, []byte{2, 10}) {
		t.Errorf("SET DEFAULT gives the column %+v, want the DEFAULT 7 and the same value of the rows before it", c)
	}
	a = s.must("ALTER TABLE items ALTER COLUMN qty DROP DEFAULT")
	if c := a.Def.Columns[1]; c.Default != nil || !slices.Equal(c.OriginDefault, []byte{2, 10}) {
		t.Errorf("DROP DEFAULT gives the column %+v, want no DEFAULT and the same value of the rows before it", c)
	}
	for _, c := range []struct {
		sql  string
		want reasons.Error
	}{
		{"ALTER TABLE items ALTER COLUMN total SET DEFAULT 1", reasons.InvalidRequest},
		{"ALTER TABLE items ALTER COLUMN total DROP DEFAULT", reasons.InvalidRequest},
		{"ALTER TABLE items ALTER COLUMN n SET DEFAULT 1", reasons.InvalidRequest},
		{"ALTER TABLE items ALTER COLUMN qty SET DEFAULT NULL", reasons.InvalidRequest},
		{"ALTER TABLE items ALTER COLUMN qty SET DEFAULT 'x'", reasons.TypeMismatch},
		{"ALTER TABLE items ALTER COLUMN nope SET DEFAULT 1", reasons.ObjectNotFound},
	} {
		_, err := s.alter(c.sql)
		wantError(t, c.sql, err, c.want, nil)
	}
}

// DROP INDEX and DROP CONSTRAINT take away the index of a column and a
// unique or CHECK constraint, or fail with OBJECT_NOT_FOUND. The primary
// key stays.
func TestDropIndexAndConstraintTakeAwayWhatTheyName(t *testing.T) {
	s := newSchema(t,
		"CREATE TABLE tags (id INT64, PRIMARY KEY (id))",
		"CREATE TABLE items (id INT64, name STRING, code STRING, tag_id INT64, PRIMARY KEY (id), INDEX (name), LINK tag (tag_id) TO tags, CONSTRAINT code_key UNIQUE (code), CONSTRAINT name_ok CHECK (name <> ''))")
	for _, c := range []struct {
		sql  string
		want reasons.Error
		meta map[string]string
	}{
		{"ALTER TABLE items DROP INDEX (code)", reasons.ObjectNotFound, map[string]string{"objectType": "INDEX", "objectName": "public.items.code"}},
		{"ALTER TABLE items DROP INDEX (tag_id)", reasons.ObjectNotFound, map[string]string{"objectType": "INDEX", "objectName": "public.items.tag_id"}},
		{"ALTER TABLE items DROP INDEX (nope)", reasons.ObjectNotFound, map[string]string{"objectType": "INDEX", "objectName": "public.items.nope"}},
		{"ALTER TABLE items DROP CONSTRAINT nope", reasons.ObjectNotFound, map[string]string{"objectType": "CONSTRAINT", "objectName": "public.items.nope"}},
		{"ALTER TABLE items DROP CONSTRAINT _pkey", reasons.InvalidRequest, nil},
	} {
		_, err := s.alter(c.sql)
		wantError(t, c.sql, err, c.want, c.meta)
	}
	if a := s.must("ALTER TABLE items DROP INDEX (name)"); len(a.Def.Indexes) != 0 {
		t.Errorf("DROP INDEX gives the indexes %v, want none: a link adds no index", a.Def.Indexes)
	}
	if a := s.must("ALTER TABLE items DROP CONSTRAINT code_key"); len(a.Def.Uniques) != 0 || len(a.Def.Checks) != 1 {
		t.Errorf("DROP CONSTRAINT of a unique constraint gives %v and %v", a.Def.Uniques, a.Def.Checks)
	}
	if a := s.must("ALTER TABLE items DROP CONSTRAINT name_ok"); len(a.Def.Checks) != 0 || len(a.Def.Uniques) != 1 {
		t.Errorf("DROP CONSTRAINT of a CHECK constraint gives %v and %v", a.Def.Uniques, a.Def.Checks)
	}
	if len(s.tabs["items"].Indexes) != 1 || len(s.tabs["items"].Uniques) != 1 || len(s.tabs["items"].Checks) != 1 {
		t.Errorf("the drops changed the definition that the catalog keeps")
	}
}

// renameIn writes a name in quotes after a quoted name, in place of the
// whole quoted name with its doubled quotes.
func TestRenameInReplacesQuotedNames(t *testing.T) {
	const sql = `"a""b" + a`
	use := nameUse{table: 1, column: 2}
	names := []namedAt{
		{n: &syntax.Ident{At: 0, Name: `a"b`, Quoted: true}, use: use},
		{n: &syntax.Ident{At: 9, Name: "a"}, use: nameUse{table: 1, column: 3}},
	}
	if got, want := renameIn(sql, names, use, "c"), "c + a"; got != want {
		t.Errorf("renameIn = %q, want %q", got, want)
	}
}
