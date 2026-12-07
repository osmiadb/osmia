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
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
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

// create binds the CREATE TABLE sql in s, and adds the table, with the
// links of its REF columns in the definitions of their targets.
func (s *schema) create(sql string) *catalog.Table {
	s.t.Helper()
	st, err := bindIn(s.t, sql, s.tabs, s.tabs)
	if err != nil {
		s.t.Fatalf("%s: %v", sql, err)
	}
	c := st.(*CreateTable)
	c.Def.SetID(s.next)
	s.next++
	for _, col := range c.Def.Columns {
		if col.IsLink() && catalog.ObjectID(col.Type.Target().ID) != c.Def.ID {
			target := s.byID(catalog.ObjectID(col.Type.Target().ID))
			target.AddIncomingLink(catalog.IncomingLink{Table: c.Def.ID, Column: col.ID, TableName: c.Full})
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
	if i := slices.IndexFunc(a.Peers, func(p access.Definition) bool { return p.Def.ID == id }); i >= 0 {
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
// no value to the rows that are there, and fails with INVALID_REQUEST, also
// on a table that the transaction created. The other rules of a column of
// CREATE TABLE hold.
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
		{"ALTER TABLE items ADD COLUMN note STRING", none, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN note STRING DEFAULT NULL", s.tabs, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN name Nullable(STRING)", s.tabs, reasons.ObjectAlreadyExists, map[string]string{"objectType": "column", "objectName": "items.name"}},
		{"ALTER TABLE items ADD COLUMN _note Nullable(STRING)", s.tabs, reasons.InvalidValue, nil},
		{"ALTER TABLE items ADD COLUMN Note Nullable(STRING)", s.tabs, reasons.InvalidValue, nil},
		{"ALTER TABLE items ADD COLUMN note Nullable(STRING) TTL now() SET NULL", s.tabs, reasons.Unimplemented, nil},
		{"ALTER TABLE items ADD COLUMN note INT64 DEFAULT 'x'", s.tabs, reasons.TypeMismatch, nil},
		{"ALTER TABLE items ADD COLUMN note INT64 DEFAULT qty", s.tabs, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN note Nullable(INT64) IN BACKGROUND", s.tabs, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN n STRING AUTO_INCREMENT", none, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN r Nullable(REF(nowhere))", none, reasons.ObjectNotFound, nil},
		{"ALTER TABLE items ADD COLUMN r Array(REF(items))", none, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN r Nullable(REF(items)) AS (id) STORED", none, reasons.InvalidRequest, nil},
		{"ALTER TABLE items ADD COLUMN g INT64 AS (qty + uuidv7()) STORED", none, reasons.InvalidRequest, nil},
	} {
		_, err := s.alterIn(c.sql, c.snapshot)
		wantError(t, c.sql, err, c.want, c.meta)
	}
}

// ADD COLUMN whose values the DB computes for each row runs in a job on a
// table that existed: without IN BACKGROUND it fails with INVALID_REQUEST,
// and with it with UNIMPLEMENTED. On a table that the transaction created,
// which has no rows, it applies at once, with the rules of CREATE TABLE.
func TestAddColumnOfAValueForEachRowAppliesAtOnceOnlyOnANewTable(t *testing.T) {
	s := newSchema(t, createItems, "CREATE TABLE tags (id INT64, label STRING, PRIMARY KEY (id))")
	for _, sql := range []string{
		"ALTER TABLE items ADD COLUMN g INT64 AS (qty * 2) STORED",
		"ALTER TABLE items ADD COLUMN n INT64 AUTO_INCREMENT",
		"ALTER TABLE items ADD COLUMN u UUID DEFAULT uuidv7()",
		"ALTER TABLE items ADD COLUMN u Nullable(UUID) DEFAULT uuidv4()",
		"ALTER TABLE items ADD COLUMN tag Nullable(REF(tags))",
	} {
		_, err := s.alter(sql)
		wantError(t, sql, err, reasons.InvalidRequest, nil)
		_, err = s.alter(sql + " IN BACKGROUND")
		wantError(t, sql+" IN BACKGROUND", err, reasons.Unimplemented, nil)
		new := tables{"tags": s.tabs["tags"]}
		if _, err := s.alterIn(sql, new); err != nil {
			t.Errorf("%s on a new table: %v", sql, err)
		}
		_, err = s.alterIn(sql+" IN BACKGROUND", new)
		wantError(t, sql+" IN BACKGROUND on a new table", err, reasons.InvalidRequest, nil)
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
	a, err = s.alterIn("ALTER TABLE items ADD COLUMN tag Nullable(REF(tags))", new)
	if err != nil {
		t.Fatal(err)
	}
	tags := peer(a, s.tabs["tags"].ID)
	tag := a.Def.Columns[3]
	if _, has := a.Def.RefKeyOf(tag.ID); !has || tags == nil || !slices.Equal(tags.IncomingLinks, []catalog.IncomingLink{{Table: a.Def.ID, Column: tag.ID, TableName: "public.items"}}) {
		t.Errorf("the link gives the key %v and the target %+v, want a key and the link in the target", a.Def.RefKeys, tags)
	}
	if len(s.tabs["tags"].IncomingLinks) != 0 {
		t.Errorf("ADD COLUMN of a link changed the definition of the target that the catalog keeps")
	}
}

// A link that does not allow NULL closes no cycle of such links: to its own
// table, or back through other tables. A link that allows NULL can.
func TestAddColumnOfALinkClosesNoCycleOfLinksThatDoNotAllowNull(t *testing.T) {
	s := newSchema(t,
		"CREATE TABLE a (id INT64, PRIMARY KEY (id))",
		"CREATE TABLE b (id INT64, a REF(a), PRIMARY KEY (id))",
		"CREATE TABLE c (id INT64, b REF(b), PRIMARY KEY (id))")
	none := tables{}
	for _, c := range []struct {
		sql  string
		want reasons.Error
	}{
		{"ALTER TABLE a ADD COLUMN c REF(c) DEFAULT 1", reasons.InvalidRequest},
		{"ALTER TABLE a ADD COLUMN self REF(a) DEFAULT 1", reasons.InvalidRequest},
		{"ALTER TABLE a ADD COLUMN c Nullable(REF(c))", reasons.Error{}},
		{"ALTER TABLE a ADD COLUMN self Nullable(REF(a))", reasons.Error{}},
		{"ALTER TABLE c ADD COLUMN a REF(a) DEFAULT 1", reasons.Error{}},
	} {
		_, err := s.alterIn(c.sql, none)
		if got := reasonOf(err); got != c.want {
			t.Errorf("%s: %v, want the reason %v", c.sql, err, c.want)
		}
	}
	a, err := s.alterIn("ALTER TABLE a ADD COLUMN self Nullable(REF(a))", none)
	if err != nil {
		t.Fatal(err)
	}
	self := a.Def.Columns[1]
	if len(a.Peers) != 0 || !slices.Contains(a.Def.IncomingLinks, catalog.IncomingLink{Table: a.Def.ID, Column: self.ID, TableName: "public.a"}) {
		t.Errorf("a link to its own table gives the peers %v and the links %v, want the link in the table itself", a.Peers, a.Def.IncomingLinks)
	}
}

// DROP COLUMN takes the column away with its index and the key of its link,
// and the target of the link loses the link. The columns of the keys stay,
// and so does a column that a constraint or another expression reads, with
// DEPENDENTS_EXIST and the object that reads it.
func TestDropColumnTakesItsIndexAndLinkAndKeepsWhatOthersRead(t *testing.T) {
	s := newSchema(t,
		"CREATE TABLE tags (id INT64, org STRING, TENANT KEY (org), PRIMARY KEY (id))",
		`CREATE TABLE items (
			id INT64, org STRING, name STRING, qty INT64, code STRING, total INT64 AS (qty * 2) STORED,
			tag Nullable(REF(tags)), note STRING, label STRING, parent Nullable(REF(items)),
			TENANT KEY (org), PRIMARY KEY (id), INDEX (note),
			CONSTRAINT code_key UNIQUE (code), CONSTRAINT name_ok CHECK (items.name <> ''))`)
	items := s.tabs["items"]
	for _, c := range []struct {
		sql  string
		want reasons.Error
		meta map[string]string
	}{
		{"ALTER TABLE items DROP COLUMN nope", reasons.ObjectNotFound, map[string]string{"objectType": "column", "objectName": "items.nope"}},
		{"ALTER TABLE items DROP COLUMN id", reasons.InvalidRequest, nil},
		{"ALTER TABLE items DROP COLUMN org", reasons.InvalidRequest, nil},
		{"ALTER TABLE items DROP COLUMN code", reasons.DependentsExist, map[string]string{"objectType": "constraint", "objectName": "items.code_key"}},
		{"ALTER TABLE items DROP COLUMN name", reasons.DependentsExist, map[string]string{"objectType": "constraint", "objectName": "items.name_ok"}},
		{"ALTER TABLE items DROP COLUMN qty", reasons.DependentsExist, map[string]string{"objectType": "column", "objectName": "items.total"}},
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
	if len(a.Def.Indexes) != 0 || len(items.Indexes) != 1 {
		t.Errorf("DROP COLUMN of an indexed column gives the indexes %v, want none (the catalog keeps %v)", a.Def.Indexes, items.Indexes)
	}
	if _, ok := a.Def.IndexOf(note.ID); ok {
		t.Errorf("the index of the dropped column stays")
	}
	tag := columnNamed(t, items, "tag")
	a = s.must("ALTER TABLE items DROP COLUMN tag")
	if _, has := a.Def.RefKeyOf(tag.ID); has {
		t.Errorf("DROP COLUMN of a link keeps its key %v", a.Def.RefKeys)
	}
	if tags := peer(a, s.tabs["tags"].ID); tags == nil || len(tags.IncomingLinks) != 0 || len(s.tabs["tags"].IncomingLinks) != 1 {
		t.Errorf("DROP COLUMN of a link gives the target %+v, want it without the link", tags)
	}
	parent := columnNamed(t, items, "parent")
	a = s.must("ALTER TABLE items DROP COLUMN parent")
	if len(a.Peers) != 0 || slices.ContainsFunc(a.Def.IncomingLinks, func(l catalog.IncomingLink) bool { return l.Column == parent.ID }) {
		t.Errorf("DROP COLUMN of a link to its own table gives the peers %v and the links %v, want neither", a.Peers, a.Def.IncomingLinks)
	}
}

// RENAME TO moves the name in its namespace, writes the new name into the
// links in both directions, and into a CHECK constraint that writes the
// name of the table in front of a column.
func TestRenameTableMovesTheNameAndTheNamesOfTheLinks(t *testing.T) {
	s := newSchema(t,
		"CREATE TABLE tags (id INT64, PRIMARY KEY (id))",
		`CREATE TABLE items (id INT64, qty INT64, tag Nullable(REF(tags)), parent Nullable(REF(items)), PRIMARY KEY (id),
			CONSTRAINT qty_ok CHECK (items.qty > 0 AND public.items.qty < 10 AND 'items' <> ''))`,
		"CREATE TABLE lines (id INT64, item REF(items), PRIMARY KEY (id))")
	for _, c := range []struct {
		sql  string
		want reasons.Error
		meta map[string]string
	}{
		{"ALTER TABLE items RENAME TO Goods", reasons.InvalidValue, nil},
		{"ALTER TABLE items RENAME TO lines", reasons.ObjectAlreadyExists, map[string]string{"objectType": "table", "objectName": "public.lines"}},
		{"ALTER TABLE items RENAME TO items", reasons.ObjectAlreadyExists, map[string]string{"objectType": "table", "objectName": "public.items"}},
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
	if got := columnNamed(t, a.Def, "parent").Type.Target().Name; got != "public.goods" {
		t.Errorf("the link to its own table names %s, want public.goods", got)
	}
	tags := peer(a, s.tabs["tags"].ID)
	if tags == nil || tags.IncomingLinks[0].TableName != "public.goods" {
		t.Errorf("the target of a link of the table is %+v, want its link with the name public.goods", tags)
	}
	lines := peer(a, s.tabs["lines"].ID)
	if lines == nil || columnNamed(t, lines, "item").Type.Target().Name != "public.goods" {
		t.Errorf("the table of a link to the table is %+v, want its link to public.goods", lines)
	}
	for _, l := range a.Def.IncomingLinks {
		if want := map[catalog.ObjectID]string{a.Def.ID: "public.goods", s.tabs["lines"].ID: "public.lines"}[l.Table]; l.TableName != want {
			t.Errorf("the link %+v that points to the table has the name %s, want %s", l, l.TableName, want)
		}
	}
}

// RENAME COLUMN takes any column, and writes the new name into each
// expression that reads the column: in the table, by the name alone or
// after the name of the table, and after the name of a link to the table
// when the column is its primary key, also in the other tables. Other text
// that only looks the same stays.
func TestRenameColumnWritesTheNewNameIntoTheExpressions(t *testing.T) {
	s := newSchema(t,
		`CREATE TABLE items (id INT64, qty INT64, total INT64 AS (qty * "qty" + 1) STORED, parent Nullable(REF(items)),
			s Struct(qty INT64), up INT64, PRIMARY KEY (id),
			CONSTRAINT qty_ok CHECK (items.qty > 0 AND 'qty' <> '' AND public.items.qty < 10))`,
		"CREATE TABLE lines (id INT64, item REF(items), key INT64 AS (item.id * 10) STORED, PRIMARY KEY (id), CONSTRAINT item_ok CHECK (item.id > 0))")
	// CREATE TABLE binds a path through a link to its own table before the
	// table has its ID, so the test gives the expression to the table that
	// exists.
	items := s.tabs["items"]
	items.Columns[5].Generated = &catalog.Expression{SQL: "s.qty + parent.id"}
	for _, c := range []struct {
		sql  string
		want reasons.Error
		meta map[string]string
	}{
		{"ALTER TABLE items RENAME COLUMN nope TO n", reasons.ObjectNotFound, map[string]string{"objectType": "column", "objectName": "items.nope"}},
		{"ALTER TABLE items RENAME COLUMN qty TO total", reasons.ObjectAlreadyExists, map[string]string{"objectType": "column", "objectName": "items.total"}},
		{"ALTER TABLE items RENAME COLUMN qty TO _qty", reasons.InvalidValue, nil},
	} {
		_, err := s.alter(c.sql)
		wantError(t, c.sql, err, c.want, c.meta)
	}
	a := s.must("ALTER TABLE items RENAME COLUMN qty TO amount")
	for _, c := range []struct{ got, want string }{
		{columnNamed(t, a.Def, "total").Generated.SQL, "amount * amount + 1"},
		{columnNamed(t, a.Def, "up").Generated.SQL, "s.qty + parent.id"},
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
	if got, want := columnNamed(t, a.Def, "up").Generated.SQL, `s.qty + parent."select"`; got != want {
		t.Errorf("after RENAME COLUMN of the primary key, the expression of the table is %q, want %q", got, want)
	}
	lines := peer(a, s.tabs["lines"].ID)
	if lines == nil {
		t.Fatalf("RENAME COLUMN of the primary key changes the tables %v, want lines", a.Peers)
	}
	if got, want := columnNamed(t, lines, "key").Generated.SQL, `item."select" * 10`; got != want {
		t.Errorf("the generated column of the table of the link is %q, want %q", got, want)
	}
	if got, want := lines.Checks[0].Condition.SQL, `item."select" > 0`; got != want {
		t.Errorf("the CHECK constraint of the table of the link is %q, want %q", got, want)
	}
	if columnNamed(t, s.tabs["lines"], "key").Generated.SQL != "item.id * 10" {
		t.Errorf("RENAME COLUMN changed the definition of the table of the link that the catalog keeps")
	}
	a = s.must("ALTER TABLE items RENAME COLUMN s TO t")
	if got, want := columnNamed(t, a.Def, "up").Generated.SQL, "t.qty + parent.id"; got != want {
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
		"CREATE TABLE items (id INT64, name STRING, code STRING, tag REF(tags), PRIMARY KEY (id), INDEX (name), CONSTRAINT code_key UNIQUE (code), CONSTRAINT name_ok CHECK (name <> ''))")
	for _, c := range []struct {
		sql  string
		want reasons.Error
		meta map[string]string
	}{
		{"ALTER TABLE items DROP INDEX (code)", reasons.ObjectNotFound, map[string]string{"objectType": "index", "objectName": "items.code"}},
		{"ALTER TABLE items DROP INDEX (tag)", reasons.ObjectNotFound, map[string]string{"objectType": "index", "objectName": "items.tag"}},
		{"ALTER TABLE items DROP INDEX (nope)", reasons.ObjectNotFound, map[string]string{"objectType": "index", "objectName": "items.nope"}},
		{"ALTER TABLE items DROP CONSTRAINT nope", reasons.ObjectNotFound, map[string]string{"objectType": "constraint", "objectName": "items.nope"}},
		{"ALTER TABLE items DROP CONSTRAINT _pkey", reasons.InvalidRequest, nil},
	} {
		_, err := s.alter(c.sql)
		wantError(t, c.sql, err, c.want, c.meta)
	}
	if a := s.must("ALTER TABLE items DROP INDEX (name)"); len(a.Def.Indexes) != 0 || len(a.Def.RefKeys) != 1 {
		t.Errorf("DROP INDEX gives the indexes %v and the keys %v, want no index and the key of the link", a.Def.Indexes, a.Def.RefKeys)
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
