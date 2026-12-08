package bind

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ddlCatalog is the catalog of a DDL transaction: the namespace public and
// the tables that CREATE TABLE statements define. The tables of old are in
// the snapshot of the transaction, and the transaction created the others.
type ddlCatalog struct {
	tables tables
	old    tables
	next   catalog.ObjectID
}

// newDDL returns the catalog of a transaction whose snapshot has the tables
// of the statements existing.
func newDDL(t *testing.T, existing ...string) *ddlCatalog {
	t.Helper()
	c := &ddlCatalog{tables: tables{}, old: tables{}, next: 10}
	for _, sql := range existing {
		c.create(t, sql)
	}
	maps.Copy(c.old, c.tables)
	return c
}

// create binds the CREATE TABLE sql, and adds the table with the next
// object ID, and its links to their targets, as the statement writes them.
func (c *ddlCatalog) create(t *testing.T, sql string) {
	t.Helper()
	st, err := c.bind(t, sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	ct := st.(*CreateTable)
	c.next++
	ct.Def.SetID(c.next)
	for _, col := range ct.Def.Columns {
		if col.IsLink() && col.Type.Target().ID != uint64(c.next) {
			target := c.byID(catalog.ObjectID(col.Type.Target().ID))
			target.AddIncomingLink(catalog.IncomingLink{Table: c.next, Column: col.ID, TableName: ct.Full})
		}
	}
	c.tables[ct.Name] = ct.Def
}

// byID returns a copy of the table id that the catalog keeps in its place.
func (c *ddlCatalog) byID(id catalog.ObjectID) *catalog.Table {
	for name, def := range c.tables {
		if def.ID == id {
			def = def.Clone()
			c.tables[name] = def
			return def
		}
	}
	return nil
}

func (c *ddlCatalog) bind(t *testing.T, sql string) (Statement, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	b, err := Bind(p, Catalog{Uses: c.tables, Reads: c.tables, Snapshot: c.old}, Request{})
	return b.Statement, err
}

// alter binds the ALTER TABLE sql. Each definition that it writes encodes.
func (c *ddlCatalog) alter(t *testing.T, sql string) (*AlterTable, error) {
	t.Helper()
	st, err := c.bind(t, sql)
	if err != nil {
		return nil, err
	}
	a := st.(*AlterTable)
	for _, d := range append([]access.Definition{{Def: a.Def, Name: a.Full}}, a.Peers...) {
		if _, err := catalog.EncodeDescriptor(d.Def); err != nil {
			t.Fatalf("%s writes the definition of %s, which does not encode: %v", sql, d.Name, err)
		}
	}
	return a, nil
}

// apply binds the ALTER TABLE sql, which succeeds, and puts the definitions
// that it writes in the catalog.
func (c *ddlCatalog) apply(t *testing.T, sql string) *AlterTable {
	t.Helper()
	a, err := c.alter(t, sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	for _, d := range append([]access.Definition{{Def: a.Def}}, a.Peers...) {
		*c.byID(d.Def.ID) = *d.Def
	}
	return a
}

// column returns the column name of the table table in the catalog.
func (c *ddlCatalog) column(t *testing.T, table, name string) catalog.Column {
	t.Helper()
	def := c.tables[table]
	pos, ok := def.ColumnIndexByName(name)
	if !ok {
		t.Fatalf("the table %s has no column %s", table, name)
	}
	return def.Columns[pos]
}

// failsWith checks that err has the reason want and, when meta is not nil,
// the metadata meta.
func failsWith(t *testing.T, what string, err error, want reasons.Error, meta map[string]string) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Errorf("%s: %v, want %v", what, err, want)
		return
	}
	if meta == nil {
		return
	}
	detail, derr := connectproto.UnmarshalErrorDetail(e.Wire("").Details()[0])
	if derr != nil {
		t.Fatal(derr)
	}
	if got := detail.(*errdetails.ErrorInfo).GetMetadata(); !maps.Equal(got, meta) {
		t.Errorf("%s: the metadata is %v, want %v", what, got, meta)
	}
}

// SET DATA TYPE ends at once for each change that keeps the stored bytes:
// NULL allowed, more digits of a DECIMAL with its scale, another time zone,
// a REF to the type of its key, and a change of several of them. A change
// that allows NULL keeps the IDs of the fields. Each other change fails with
// INVALID_REQUEST, and so does IN BACKGROUND.
func TestSetDataTypeChangesATypeThatKeepsItsBytes(t *testing.T) {
	c := newDDL(t,
		"CREATE TABLE parents (id INT64, PRIMARY KEY (id))",
		"CREATE TABLE t (id INT64, d DECIMAL(12, 2), at TIMESTAMP('Asia/Tokyo'), s STRUCT(a INT64, b STRING), p REF(parents), q Nullable(REF(parents)), PRIMARY KEY (id))")
	for _, tc := range []struct {
		sql, column, want string
	}{
		{"ALTER TABLE t ALTER COLUMN d SET DATA TYPE Nullable(DECIMAL(12, 2))", "d", "Nullable(DECIMAL(12, 2))"},
		{"ALTER TABLE t ALTER COLUMN d SET DATA TYPE DECIMAL(18, 2)", "d", "DECIMAL(18, 2)"},
		{"ALTER TABLE t ALTER COLUMN d SET DATA TYPE Nullable(DECIMAL(38, 2))", "d", "Nullable(DECIMAL(38, 2))"},
		{"ALTER TABLE t ALTER COLUMN d SET DATA TYPE DECIMAL(12, 2)", "d", "DECIMAL(12, 2)"},
		{"ALTER TABLE t ALTER COLUMN at SET DATA TYPE TIMESTAMP", "at", "TIMESTAMP"},
		{"ALTER TABLE t ALTER COLUMN at SET DATA TYPE Nullable(TIMESTAMP('Europe/Paris'))", "at", "Nullable(TIMESTAMP('Europe/Paris'))"},
		{"ALTER TABLE t ALTER COLUMN s SET DATA TYPE Nullable(STRUCT(a INT64, b STRING))", "s", "Nullable(Struct(a INT64, b STRING))"},
		{"ALTER TABLE t ALTER COLUMN p SET DATA TYPE INT64", "p", "INT64"},
		{"ALTER TABLE t ALTER COLUMN p SET DATA TYPE Nullable(INT64)", "p", "Nullable(INT64)"},
		{"ALTER TABLE t ALTER COLUMN q SET DATA TYPE Nullable(INT64)", "q", "Nullable(INT64)"},
	} {
		a, err := c.alter(t, tc.sql)
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		pos, _ := a.Def.ColumnIndexByName(tc.column)
		if got := a.Def.Columns[pos].Type.String(); got != tc.want {
			t.Errorf("%s: the column has the type %s, want %s", tc.sql, got, tc.want)
		}
	}
	a, err := c.alter(t, "ALTER TABLE t ALTER COLUMN s SET DATA TYPE Nullable(STRUCT(a INT64, b STRING))")
	if err != nil {
		t.Fatal(err)
	}
	pos, _ := a.Def.ColumnIndexByName("s")
	if got, want := a.Def.Columns[pos].Type.NonNull().Fields(), c.column(t, "t", "s").Type.Fields(); !slices.EqualFunc(got, want, func(x, y types.Field) bool { return x.Name == y.Name && x.ID == y.ID }) {
		t.Errorf("the fields after Nullable are %+v, want %+v with their IDs", got, want)
	}
	for _, sql := range []string{
		"ALTER TABLE t ALTER COLUMN d SET DATA TYPE DECIMAL(10, 2)",
		"ALTER TABLE t ALTER COLUMN d SET DATA TYPE DECIMAL(18, 3)",
		"ALTER TABLE t ALTER COLUMN d SET DATA TYPE FLOAT64",
		"ALTER TABLE t ALTER COLUMN id SET DATA TYPE UINT64",
		"ALTER TABLE t ALTER COLUMN s SET DATA TYPE STRUCT(a INT64, b STRING, c STRING)",
		"ALTER TABLE t ALTER COLUMN s SET DATA TYPE STRUCT(a INT64, b Nullable(STRING))",
		"ALTER TABLE t ALTER COLUMN p SET DATA TYPE STRING",
		"ALTER TABLE t ALTER COLUMN p SET DATA TYPE REF(t)",
		"ALTER TABLE t ALTER COLUMN d SET DATA TYPE DECIMAL(18, 2) IN BACKGROUND",
		"ALTER TABLE t ALTER COLUMN id SET DATA TYPE Nullable(INT64)",
		"ALTER TABLE t ALTER COLUMN s SET DATA TYPE Array(REF(parents))",
	} {
		_, err := c.alter(t, sql)
		failsWith(t, sql, err, reasons.InvalidRequest, nil)
	}
	_, err = c.alter(t, "ALTER TABLE t ALTER COLUMN nope SET DATA TYPE INT64")
	failsWith(t, "SET DATA TYPE of a column that the table does not have", err, reasons.ObjectNotFound, map[string]string{"objectType": "column", "objectName": "t.nope"})
}

// A column of the primary key, of TENANT KEY, of TIME INDEX, or with
// AUTO_INCREMENT does not come to allow NULL. The test gives the statement
// on an Append-Only table to setDataType itself, past the rules of the
// actions of an Append-Only table.
func TestSetDataTypeKeepsTheColumnsThatHoldNoNull(t *testing.T) {
	c := newDDL(t, "CREATE TABLE t (tenant STRING, id INT64, n INT64 AUTO_INCREMENT, TENANT KEY (tenant), PRIMARY KEY (id))")
	for _, column := range []string{"tenant", "id", "n"} {
		sql := fmt.Sprintf("ALTER TABLE t ALTER COLUMN %s SET DATA TYPE Nullable(%s)", column, c.column(t, "t", column).Type)
		_, err := c.alter(t, sql)
		failsWith(t, sql, err, reasons.InvalidRequest, nil)
	}
	ao := newDDL(t, "CREATE APPEND ONLY TABLE f (at TIMESTAMP, n INT64, TIME INDEX (at))")
	b := &binder{catalog: Catalog{Uses: ao.tables, Reads: ao.tables, Snapshot: ao.old}}
	for column, want := range map[string]reasons.Error{"at": reasons.InvalidRequest, "n": {}} {
		sql := fmt.Sprintf("ALTER TABLE f ALTER COLUMN %s SET DATA TYPE Nullable(%s)", column, ao.column(t, "f", column).Type)
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		def := ao.tables["f"]
		err := b.setDataType(p.Statement.(*syntax.AlterTable), &AlterTable{Full: "public.f", Old: def, Def: def.Clone()})
		if got := reasonOf(err); got != want {
			t.Errorf("%s: %v, want %v", sql, err, want)
		}
	}
}

// A REF that turns into the type of its key loses its key, and its target
// no longer lists it; the other link of the same table to that target
// stays. A REF of a table to itself leaves its own list.
func TestSetDataTypeRemovesTheLinkOfARef(t *testing.T) {
	c := newDDL(t,
		"CREATE TABLE parents (id INT64, PRIMARY KEY (id))",
		"CREATE TABLE t (id INT64, p REF(parents), q Nullable(REF(parents)), up Nullable(REF(t)), PRIMARY KEY (id))")
	p, q := c.column(t, "t", "p"), c.column(t, "t", "q")
	a := c.apply(t, "ALTER TABLE t ALTER COLUMN p SET DATA TYPE INT64")
	if _, has := a.Def.RefKeyOf(p.ID); has || len(a.Def.RefKeys) != 2 {
		t.Errorf("the keys of the REF columns are %+v, want those of q and up", a.Def.RefKeys)
	}
	if len(a.Peers) != 1 || a.Peers[0].Name != "public.parents" {
		t.Fatalf("the statement writes %+v, want the definition of parents", a.Peers)
	}
	if got, want := c.tables["parents"].IncomingLinks, []catalog.IncomingLink{{Table: a.Def.ID, Column: q.ID, TableName: "public.t"}}; !slices.Equal(got, want) {
		t.Errorf("the links to parents are %+v, want %+v", got, want)
	}
	a = c.apply(t, "ALTER TABLE t ALTER COLUMN up SET DATA TYPE Nullable(INT64)")
	if len(a.Peers) != 0 || len(a.Def.IncomingLinks) != 0 {
		t.Errorf("the links to t are %+v with the peers %+v, want none", a.Def.IncomingLinks, a.Peers)
	}
}

// The column of the primary key that a REF points to keeps its type: a
// change fails with DEPENDENTS_EXIST that names the REF, also when the key
// is a REF that turns into the type of its own key.
func TestSetDataTypeKeepsTheKeyThatARefPointsTo(t *testing.T) {
	c := newDDL(t,
		"CREATE TABLE parents (id DECIMAL(12, 2), at TIMESTAMP, PRIMARY KEY (id))",
		"CREATE TABLE kids (id INT64, parent REF(parents), PRIMARY KEY (id))",
		"CREATE TABLE heirs (id REF(parents), PRIMARY KEY (id))",
		"CREATE TABLE wills (id INT64, heir REF(heirs), PRIMARY KEY (id))")
	meta := map[string]string{"objectType": "column", "objectName": "kids.parent"}
	_, err := c.alter(t, "ALTER TABLE parents ALTER COLUMN id SET DATA TYPE DECIMAL(18, 2)")
	failsWith(t, "a wider key", err, reasons.DependentsExist, meta)
	_, err = c.alter(t, "ALTER TABLE heirs ALTER COLUMN id SET DATA TYPE DECIMAL(12, 2)")
	failsWith(t, "a key REF that turns into the type of its key", err, reasons.DependentsExist, map[string]string{"objectType": "column", "objectName": "wills.heir"})
	if _, err := c.alter(t, "ALTER TABLE parents ALTER COLUMN at SET DATA TYPE TIMESTAMP('Asia/Tokyo')"); err != nil {
		t.Errorf("another column of the table: %v", err)
	}
}

// After a change, each DEFAULT, generated column, and CHECK constraint
// binds again, and each index takes the new type: the first that does not
// fails with DEPENDENTS_EXIST that names it.
func TestSetDataTypeFailsWhenADependentBreaks(t *testing.T) {
	c := newDDL(t, "CREATE TABLE parents (id INT64, PRIMARY KEY (id))")
	c.create(t, "CREATE TABLE t (id INT64, n Nullable(INT64) DEFAULT NULL, k INT64, g INT64 AS (k * 2) STORED, at TIMESTAMP('Asia/Tokyo'), j INT64, PRIMARY KEY (id), INDEX (j), CHECK (at > '2026-01-01T00:00:00'))")
	for _, tc := range []struct {
		sql  string
		meta map[string]string
	}{
		{"ALTER TABLE t ALTER COLUMN n SET DATA TYPE INT64", map[string]string{"objectType": "column", "objectName": "t.n"}},
		{"ALTER TABLE t ALTER COLUMN k SET DATA TYPE REF(parents)", map[string]string{"objectType": "column", "objectName": "t.g"}},
		{"ALTER TABLE t ALTER COLUMN at SET DATA TYPE TIMESTAMP", map[string]string{"objectType": "constraint", "objectName": "t._at_check"}},
		{"ALTER TABLE t ALTER COLUMN j SET DATA TYPE REF(parents)", map[string]string{"objectType": "index", "objectName": "t.j"}},
	} {
		_, err := c.alter(t, tc.sql)
		failsWith(t, tc.sql, err, reasons.DependentsExist, tc.meta)
	}
}

// A change of the time zone of a column fails with DEPENDENTS_EXIST when a
// generated column or a CHECK constraint reads the zone: a CAST to STRING
// or DATE, a CAST to JSON of an Array, a Struct, or a Map that holds the
// value, a function that turns the value into JSON, date_trunc and
// date_part without a zone, and a text without an offset that takes the
// type of the column: in a comparison, BETWEEN, IN, CASE, COALESCE,
// NULLIF, the first argument of has(), and the value of the column
// itself. The operations of instants pass: comparisons, INTERVAL, the
// difference, a text with an offset or that takes another zone, the
// functions with a zone, and a CAST to another zone first.
func TestATimeZoneChangeFailsWhenAnExpressionReadsTheZone(t *testing.T) {
	const columns = "id INT64, at TIMESTAMP('Asia/Tokyo'), other TIMESTAMP('Europe/Paris'), n INT64, PRIMARY KEY (id)"
	for _, tc := range []struct {
		check string
		reads bool
	}{
		{"CAST(at AS STRING) <> ''", true},
		{"CAST(at AS DATE) > DATE '2026-01-01'", true},
		{"CAST(at + INTERVAL '1 hour' AS STRING) <> ''", true},
		{"json_object('k', at) IS NOT NULL", true},
		{"json_array(n, at) IS NOT NULL", true},
		{"json_set(JSON '{}', '$.a', at) IS NOT NULL", true},
		{"date_trunc('day', at) > other", true},
		{"date_part('hour', at) < 20", true},
		{"at > '2026-01-01T00:00:00'", true},
		{"'2026-01-01T00:00:00' < at", true},
		{"at > TIMESTAMP '2026-01-01T00:00:00'", true},
		{"at BETWEEN '2026-01-01T00:00:00' AND '2027-01-01T00:00:00Z'", true},
		{"at IN ('2026-01-01T00:00:00', '2027-01-01T00:00:00Z')", true},
		{"CASE WHEN n > 0 THEN at ELSE '2026-01-01T00:00:00' END > other", true},
		{"CASE at WHEN '2026-01-01T00:00:00' THEN 1 ELSE 0 END = 0", true},
		{"COALESCE(at, '2026-01-01T00:00:00') > other", true},
		{"NULLIF(at, '2026-01-01T00:00:00') IS NOT NULL", true},
		{"has(ARRAY['2026-01-01T00:00:00'], at)", true},
		{"at < '9999-12-31T13:00:00'", true},
		{"CAST(ARRAY[at] AS Array(TIMESTAMP('UTC'))) IS NOT NULL", false},
		{"CAST(ARRAY[at] AS JSON) IS NOT NULL", true},
		{"CAST(STRUCT(n AS a, at AS b) AS JSON) IS NOT NULL", true},
		{"CAST(MAP['k' => at] AS JSON) IS NOT NULL", true},
		{"json_object('k', ARRAY[at]) IS NOT NULL", true},
		{"has(ARRAY[at, '2026-01-01T00:00:00'], other)", false},
		{"has(ARRAY[at], other)", false},
		{"CAST(ARRAY[CAST(at AS TIMESTAMP('UTC'))] AS JSON) IS NOT NULL", false},
		{"CAST(ARRAY[other] AS JSON) IS NOT NULL", false},
		{"at = CAST('2026-01-01T00:00:00' AS TIMESTAMP)", false},
		{"at < other", false},
		{"at = other", false},
		{"at + INTERVAL '1 day' > other", false},
		{"at - other < INTERVAL '1 day'", false},
		{"at > '2026-01-01T00:00:00+09:00'", false},
		{"at > TIMESTAMP '2026-01-01T00:00:00Z'", false},
		{"date_trunc('day', at, 'UTC') > other", false},
		{"date_part('hour', at, 'Asia/Tokyo') < 20", false},
		{"CAST(CAST(at AS TIMESTAMP('UTC')) AS STRING) <> ''", false},
		{"CAST(other AS STRING) <> ''", false},
		{"other > '2026-01-01T00:00:00'", false},
		{"CAST(COALESCE(at, other) AS STRING) <> ''", false},
		{"time_bucket(INTERVAL '1 hour', at) > other", false},
		{"json_object('k', n) IS NOT NULL", false},
	} {
		c := newDDL(t, fmt.Sprintf("CREATE TABLE t (%s, CONSTRAINT c CHECK (%s))", columns, tc.check))
		_, err := c.alter(t, "ALTER TABLE t ALTER COLUMN at SET DATA TYPE TIMESTAMP('America/New_York')")
		if !tc.reads {
			if err != nil {
				t.Errorf("CHECK (%s): %v, want the change", tc.check, err)
			}
			continue
		}
		failsWith(t, "CHECK ("+tc.check+")", err, reasons.DependentsExist, map[string]string{"objectType": "constraint", "objectName": "t.c"})
	}
	for _, tc := range []struct {
		column, alter string
		reads         bool
	}{
		{"g STRING AS (CAST(at AS STRING)) STORED", "at", true},
		{"g TIMESTAMP AS (at + INTERVAL '1 hour') STORED", "at", false},
		{"g TIMESTAMP('Asia/Tokyo') AS ('2026-01-01T00:00:00') STORED", "g", true},
		{"g TIMESTAMP('Asia/Tokyo') AS (other) STORED", "g", false},
		{"g STRING AS (CAST(other AS STRING)) STORED", "other", true},
		{"g JSON AS (CAST(ARRAY[at] AS JSON)) STORED", "at", true},
		{"g Array(TIMESTAMP('Asia/Tokyo')) AS (ARRAY[at, '2026-01-01T00:00:00']) STORED", "at", false},
	} {
		c := newDDL(t, fmt.Sprintf("CREATE TABLE t (%s, %s)", columns, tc.column))
		_, err := c.alter(t, fmt.Sprintf("ALTER TABLE t ALTER COLUMN %s SET DATA TYPE TIMESTAMP('America/New_York')", tc.alter))
		if !tc.reads {
			if err != nil {
				t.Errorf("%s: %v, want the change", tc.column, err)
			}
			continue
		}
		failsWith(t, tc.column, err, reasons.DependentsExist, map[string]string{"objectType": "column", "objectName": "t.g"})
	}
}

// DROP EXPRESSION turns a generated column into a column with no
// expression and no DEFAULT. A column that is not generated fails with
// INVALID_REQUEST, and so does IN BACKGROUND.
func TestDropExpressionKeepsTheColumnWithoutItsExpression(t *testing.T) {
	c := newDDL(t, "CREATE TABLE t (id INT64, n INT64 DEFAULT 1, g INT64 AS (n * 2) STORED, PRIMARY KEY (id))")
	a, err := c.alter(t, "ALTER TABLE t ALTER COLUMN g DROP EXPRESSION")
	if err != nil {
		t.Fatal(err)
	}
	if pos, _ := a.Def.ColumnIndexByName("g"); a.Def.Columns[pos].Generated != nil || a.Def.Columns[pos].Default != nil {
		t.Errorf("the column is %+v, want no expression and no DEFAULT", a.Def.Columns[pos])
	}
	for _, sql := range []string{"ALTER TABLE t ALTER COLUMN n DROP EXPRESSION", "ALTER TABLE t ALTER COLUMN g DROP EXPRESSION IN BACKGROUND"} {
		_, err := c.alter(t, sql)
		failsWith(t, sql, err, reasons.InvalidRequest, nil)
	}
}

// ADD FIELD adds a field that allows NULL, with a new ID, to a Struct of the
// column, through Nullable, the elements of an Array, and the values of a
// Map. RENAME FIELD keeps the ID, and DROP FIELD removes the field; a field
// of the same name that ADD FIELD adds again gets a new ID.
func TestTheFieldActionsChangeTheStructWithTheIDsOfItsFields(t *testing.T) {
	c := newDDL(t, "CREATE TABLE t (id INT64, s Nullable(STRUCT(a INT64, b STRUCT(c STRING))), xs Array(STRUCT(x INT64)), m Map(STRING, STRUCT(y INT64)), PRIMARY KEY (id))")
	s := c.column(t, "t", "s")
	for _, tc := range []struct {
		sql, column, want string
	}{
		{"ALTER TABLE t ALTER COLUMN s ADD FIELD b.d Nullable(INT64)", "s", "Nullable(Struct(a INT64, b Struct(c STRING, d Nullable(INT64))))"},
		{"ALTER TABLE t ALTER COLUMN s ADD FIELD e Nullable(STRING)", "s", "Nullable(Struct(a INT64, b Struct(c STRING), e Nullable(STRING)))"},
		{"ALTER TABLE t ALTER COLUMN xs ADD FIELD z Nullable(STRING)", "xs", "Array(Struct(x INT64, z Nullable(STRING)))"},
		{"ALTER TABLE t ALTER COLUMN m ADD FIELD z Nullable(STRING)", "m", "Map(STRING, Struct(y INT64, z Nullable(STRING)))"},
		{"ALTER TABLE t ALTER COLUMN s RENAME FIELD b.c TO cc", "s", "Nullable(Struct(a INT64, b Struct(cc STRING)))"},
		{"ALTER TABLE t ALTER COLUMN s DROP FIELD a", "s", "Nullable(Struct(b Struct(c STRING)))"},
	} {
		a, err := c.alter(t, tc.sql)
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		pos, _ := a.Def.ColumnIndexByName(tc.column)
		if got := a.Def.Columns[pos].Type.String(); got != tc.want {
			t.Errorf("%s: the column has the type %s, want %s", tc.sql, got, tc.want)
		}
	}
	c.apply(t, "ALTER TABLE t ALTER COLUMN s RENAME FIELD a TO aa")
	c.apply(t, "ALTER TABLE t ALTER COLUMN s DROP FIELD aa")
	c.apply(t, "ALTER TABLE t ALTER COLUMN s ADD FIELD a Nullable(INT64)")
	after := c.column(t, "t", "s")
	fields := after.Type.NonNull().Fields()
	if fields[0].Name != "b" || fields[0].ID != s.Type.NonNull().Fields()[1].ID {
		t.Errorf("the field b is %+v, want the ID %d", fields[0], s.Type.NonNull().Fields()[1].ID)
	}
	if fields[1].Name != "a" || fields[1].ID <= s.MaxFieldID || after.MaxFieldID != fields[1].ID {
		t.Errorf("the field a added again is %+v with the highest ID %d, want an ID above %d", fields[1], after.MaxFieldID, s.MaxFieldID)
	}
}

// The field actions keep the rules of the fields: a new field allows NULL
// and has a free name that follows the rule of the names, a Struct keeps
// one field at least, at most types.MaxFields fields, and at most
// types.MaxDepth levels, and the path names a field.
func TestTheFieldActionsKeepTheRulesOfTheFields(t *testing.T) {
	fields := make([]string, types.MaxFields)
	for i := range fields {
		fields[i] = fmt.Sprintf("f%d INT64", i)
	}
	deep, inner := "INT64", "w"
	for range types.MaxDepth {
		deep = "STRUCT(v " + deep + ")"
	}
	for range types.MaxDepth - 1 {
		inner = "v." + inner
	}
	c := newDDL(t, fmt.Sprintf("CREATE TABLE t (id INT64, s STRUCT(a INT64), n INT64, full STRUCT(%s), deep %s, PRIMARY KEY (id))", strings.Join(fields, ", "), deep))
	for _, tc := range []struct {
		sql  string
		want reasons.Error
	}{
		{"ALTER TABLE t ALTER COLUMN s ADD FIELD b INT64", reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN s ADD FIELD a Nullable(INT64)", reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN s ADD FIELD \"Bad Name\" Nullable(INT64)", reasons.InvalidValue},
		{"ALTER TABLE t ALTER COLUMN s ADD FIELD nope.b Nullable(INT64)", reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN n ADD FIELD b Nullable(INT64)", reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN s ADD FIELD r Nullable(REF(t))", reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN full ADD FIELD more Nullable(INT64)", reasons.InvalidValue},
		{"ALTER TABLE t ALTER COLUMN deep ADD FIELD " + inner + " Nullable(STRUCT(x INT64))", reasons.InvalidValue},
		{"ALTER TABLE t ALTER COLUMN s DROP FIELD a", reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN s DROP FIELD b", reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN s RENAME FIELD b TO c", reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN full RENAME FIELD f0 TO f1", reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN s RENAME FIELD a TO \"A\"", reasons.InvalidValue},
		{"ALTER TABLE t ALTER COLUMN s ADD FIELD b Nullable(INT64) IN BACKGROUND", reasons.InvalidRequest},
	} {
		_, err := c.alter(t, tc.sql)
		failsWith(t, tc.sql, err, tc.want, nil)
	}
	if _, err := c.alter(t, "ALTER TABLE t ALTER COLUMN deep ADD FIELD "+inner+" Nullable(INT64)"); err != nil {
		t.Errorf("a field at the deepest level: %v", err)
	}
}

// RENAME FIELD renames the field in the generated columns and the CHECK
// constraints that select it, after the column or after the name of the
// table, through '.', the elements of an Array, and the values of a Map. A
// name that is a reserved word gets double quotes. A field of the same name
// in another column or another Struct keeps its name.
func TestRenameFieldRenamesItInTheExpressions(t *testing.T) {
	c := newDDL(t, `CREATE TABLE t (
		id INT64,
		s STRUCT(a INT64, b STRUCT(a INT64)),
		o STRUCT(a INT64),
		xs Array(STRUCT(a INT64)),
		m Map(STRING, STRUCT(a INT64)),
		g INT64 AS (s.a + s.b.a + o.a) STORED,
		PRIMARY KEY (id),
		CONSTRAINT c1 CHECK (t.s.a > 0 AND s."a" < 10),
		CONSTRAINT c2 CHECK (xs[1].a > 0 AND m['k'].a > 0)
	)`)
	for _, tc := range []struct {
		sql, g, c1, c2 string
	}{
		{"ALTER TABLE t ALTER COLUMN s RENAME FIELD a TO zz", "s.zz + s.b.a + o.a", `t.s.zz > 0 AND s.zz < 10`, "xs[1].a > 0 AND m['k'].a > 0"},
		{"ALTER TABLE t ALTER COLUMN s RENAME FIELD b.a TO z", "s.a + s.b.z + o.a", `t.s.a > 0 AND s."a" < 10`, "xs[1].a > 0 AND m['k'].a > 0"},
		{"ALTER TABLE t ALTER COLUMN xs RENAME FIELD a TO z", "s.a + s.b.a + o.a", `t.s.a > 0 AND s."a" < 10`, "xs[1].z > 0 AND m['k'].a > 0"},
		{"ALTER TABLE t ALTER COLUMN m RENAME FIELD a TO z", "s.a + s.b.a + o.a", `t.s.a > 0 AND s."a" < 10`, "xs[1].a > 0 AND m['k'].z > 0"},
		{"ALTER TABLE t ALTER COLUMN o RENAME FIELD a TO \"select\"", `s.a + s.b.a + o."select"`, `t.s.a > 0 AND s."a" < 10`, "xs[1].a > 0 AND m['k'].a > 0"},
	} {
		a, err := c.alter(t, tc.sql)
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		pos, _ := a.Def.ColumnIndexByName("g")
		if got := a.Def.Columns[pos].Generated.SQL; got != tc.g {
			t.Errorf("%s: the generated column is %s, want %s", tc.sql, got, tc.g)
		}
		if got := []string{a.Def.Checks[0].Condition.SQL, a.Def.Checks[1].Condition.SQL}; !slices.Equal(got, []string{tc.c1, tc.c2}) {
			t.Errorf("%s: the CHECK constraints are %q, want %q and %q", tc.sql, got, tc.c1, tc.c2)
		}
	}
}

// DROP FIELD of a field that a generated column or a CHECK constraint
// reads fails with DEPENDENTS_EXIST, and so does ADD FIELD to a column
// whose DEFAULT or expression gives a value of the Struct before.
func TestTheFieldActionsFailWhenADependentBreaks(t *testing.T) {
	c := newDDL(t, `CREATE TABLE t (
		id INT64,
		s STRUCT(a INT64, b INT64),
		d STRUCT(a INT64) DEFAULT STRUCT(1 AS a),
		x STRUCT(a INT64, b INT64),
		g INT64 AS (s.a) STORED,
		PRIMARY KEY (id),
		CONSTRAINT c CHECK (x.b > 0)
	)`)
	for _, tc := range []struct {
		sql  string
		meta map[string]string
	}{
		{"ALTER TABLE t ALTER COLUMN s DROP FIELD a", map[string]string{"objectType": "column", "objectName": "t.g"}},
		{"ALTER TABLE t ALTER COLUMN x DROP FIELD b", map[string]string{"objectType": "constraint", "objectName": "t.c"}},
		{"ALTER TABLE t ALTER COLUMN d ADD FIELD z Nullable(INT64)", map[string]string{"objectType": "column", "objectName": "t.d"}},
	} {
		_, err := c.alter(t, tc.sql)
		failsWith(t, tc.sql, err, reasons.DependentsExist, tc.meta)
	}
	if _, err := c.alter(t, "ALTER TABLE t ALTER COLUMN s DROP FIELD b"); err != nil {
		t.Errorf("DROP FIELD of a field that nothing reads: %v", err)
	}
}

// On a table that the transaction created, the actions that run in the
// background on a table that exists end at once in place: ADD INDEX, ADD
// UNIQUE, ADD CHECK, REBUILD INDEX, REBUILD CONSTRAINT, NOT NULL, and REF.
// On a table that exists they need IN BACKGROUND, which this server does
// not run. IN BACKGROUND on a table that the transaction created fails with
// INVALID_REQUEST.
func TestTheBackgroundActionsEndAtOnceOnATableOfTheTransaction(t *testing.T) {
	const create = "CREATE TABLE %s (id INT64, n Nullable(INT64), k INT64, m INT64, PRIMARY KEY (id), CONSTRAINT u UNIQUE (k), CONSTRAINT positive CHECK (m > 0), INDEX (n))"
	c := newDDL(t, "CREATE TABLE parents (id INT64, PRIMARY KEY (id))", fmt.Sprintf(create, "old"))
	c.create(t, fmt.Sprintf(create, "t"))
	for _, tc := range []struct {
		action string
		check  func(def *catalog.Table) bool
	}{
		{"ADD INDEX (k)", func(def *catalog.Table) bool { _, ok := def.IndexOf(3); return ok && len(def.Indexes) == 2 }},
		{"ADD CONSTRAINT v UNIQUE (n, k)", func(def *catalog.Table) bool {
			return len(def.Uniques) == 2 && def.Uniques[1].Name == "v" && slices.Equal(def.Uniques[1].Columns, []catalog.ColumnID{2, 3})
		}},
		{"ADD UNIQUE (n)", func(def *catalog.Table) bool { return len(def.Uniques) == 2 && def.Uniques[1].Name == "_n_key" }},
		{"ADD CHECK (n < k)", func(def *catalog.Table) bool {
			return len(def.Checks) == 2 && def.Checks[1] == catalog.Check{ID: def.MaxConstraintID, Name: "_n_k_check", Condition: catalog.Expression{SQL: "n < k"}}
		}},
		{"REBUILD INDEX (n)", func(def *catalog.Table) bool { return def.Indexes[0].KeyVersion == catalog.NewEntryKeyVersion }},
		{"REBUILD CONSTRAINT u", func(def *catalog.Table) bool { return def.Uniques[0].KeyVersion == catalog.NewEntryKeyVersion }},
		{"ALTER COLUMN n SET DATA TYPE INT64", func(def *catalog.Table) bool { return !def.Columns[1].Type.Nullable() }},
		{"ALTER COLUMN k SET DATA TYPE REF(parents)", func(def *catalog.Table) bool {
			k, ok := def.RefKeyOf(3)
			return def.Columns[2].IsLink() && ok && k.ID == def.MaxIndexID
		}},
	} {
		a, err := c.alter(t, "ALTER TABLE t "+tc.action)
		switch {
		case err != nil:
			t.Errorf("%s on a table of the transaction: %v", tc.action, err)
		case !tc.check(a.Def):
			t.Errorf("%s on a table of the transaction gives %+v", tc.action, a.Def)
		}
		_, err = c.alter(t, "ALTER TABLE t "+tc.action+" IN BACKGROUND")
		failsWith(t, tc.action+" IN BACKGROUND on a table of the transaction", err, reasons.InvalidRequest, nil)
		_, err = c.alter(t, "ALTER TABLE old "+tc.action)
		failsWith(t, tc.action+" on a table that exists", err, reasons.InvalidRequest, nil)
		_, err = c.alter(t, "ALTER TABLE old "+tc.action+" IN BACKGROUND")
		failsWith(t, tc.action+" IN BACKGROUND on a table that exists", err, reasons.Unimplemented, nil)
	}
	for _, tc := range []struct {
		action string
		want   reasons.Error
		meta   map[string]string
	}{
		{"ADD INDEX (nope)", reasons.ObjectNotFound, map[string]string{"objectType": "column", "objectName": "t.nope"}},
		{"ADD INDEX (n)", reasons.InvalidRequest, nil},
		{"ADD INDEX (id)", reasons.InvalidRequest, nil},
		{"ADD CONSTRAINT u UNIQUE (n)", reasons.ObjectAlreadyExists, map[string]string{"objectType": "constraint", "objectName": "t.u"}},
		{"ADD CHECK (nope > 0)", reasons.ObjectNotFound, nil},
		{"REBUILD INDEX (k)", reasons.ObjectNotFound, map[string]string{"objectType": "index", "objectName": "t.k"}},
		{"REBUILD CONSTRAINT nope", reasons.ObjectNotFound, map[string]string{"objectType": "constraint", "objectName": "t.nope"}},
		{"REBUILD CONSTRAINT positive", reasons.InvalidRequest, nil},
		{"REBUILD CONSTRAINT _pkey", reasons.InvalidRequest, nil},
		{"ALTER COLUMN id SET DATA TYPE REF(parents)", reasons.Error{}, nil},
		{"ALTER COLUMN k SET DATA TYPE REF(nowhere)", reasons.ObjectNotFound, nil},
		{"ALTER COLUMN k SET DATA TYPE REF(t)", reasons.InvalidRequest, nil},
	} {
		_, err := c.alter(t, "ALTER TABLE t "+tc.action)
		if tc.want == (reasons.Error{}) {
			if err != nil {
				t.Errorf("%s: %v", tc.action, err)
			}
			continue
		}
		failsWith(t, tc.action, err, tc.want, tc.meta)
	}
}

// ADD INDEX, ADD UNIQUE, and ADD CHECK keep the limits of a table: at most
// maxEntrySets indexes, unique constraints, and keys of REF columns
// together, and at most maxChecks CHECK constraints.
func TestTheAddActionsKeepTheLimitsOfATable(t *testing.T) {
	columns := make([]string, maxEntrySets+1)
	indexes := make([]string, maxEntrySets-1)
	checks := make([]string, maxChecks-1)
	for i := range columns {
		columns[i] = fmt.Sprintf("c%d INT64", i)
	}
	for i := range indexes {
		indexes[i] = fmt.Sprintf("INDEX (c%d)", i)
	}
	for i := range checks {
		checks[i] = fmt.Sprintf("CHECK (c%d > 0)", i)
	}
	all := strings.Join(append(append(columns, "id INT64", "PRIMARY KEY (id)"), append(indexes, checks...)...), ", ")
	for _, tc := range []struct {
		last, over string
	}{
		{"ADD INDEX (c63)", "ADD INDEX (c64)"},
		{"ADD UNIQUE (c63)", "ADD UNIQUE (c64)"},
		{"ADD CHECK (c63 > 0)", "ADD CHECK (c64 > 0)"},
	} {
		c := newDDL(t)
		c.create(t, "CREATE TABLE t ("+all+")")
		c.apply(t, "ALTER TABLE t "+tc.last)
		_, err := c.alter(t, "ALTER TABLE t "+tc.over)
		failsWith(t, tc.over+" over the limit", err, reasons.InvalidValue, nil)
	}
}

// A REF that the transaction gives to a column of a table that it created
// follows the rules of the links of CREATE TABLE. Two tables of one
// transaction can point to each other, when one of the links allows NULL. A
// cycle of links that do not allow NULL fails with INVALID_REQUEST, from a
// new REF and from a REF that stops allowing NULL, and so does a link
// between a table with TENANT KEY and a table without it.
func TestARefOfATableOfTheTransactionFollowsTheRulesOfTheLinks(t *testing.T) {
	c := newDDL(t)
	c.create(t, "CREATE TABLE a (id INT64, b_id Nullable(INT64), b_must INT64, PRIMARY KEY (id))")
	c.create(t, "CREATE TABLE b (id INT64, a_id REF(a), PRIMARY KEY (id))")
	c.create(t, "CREATE TABLE tenanted (tenant STRING, id INT64, x INT64, TENANT KEY (tenant), PRIMARY KEY (id))")
	c.create(t, "CREATE TABLE gen (id INT64, n INT64, g INT64 AS (n) STORED, PRIMARY KEY (id))")
	c.create(t, "CREATE TABLE owners (tenant STRING, id STRING, TENANT KEY (tenant), PRIMARY KEY (id))")
	c.create(t, "CREATE TABLE owned (tenant STRING, id INT64, TENANT KEY (tenant), PRIMARY KEY (id))")
	c.create(t, "CREATE TABLE counted (id INT64, n INT64 AUTO_INCREMENT, PRIMARY KEY (id))")
	refs := make([]string, maxLinksTo)
	for i := range refs {
		refs[i] = fmt.Sprintf("r%d REF(hub)", i)
	}
	c.create(t, "CREATE TABLE hub (id INT64, PRIMARY KEY (id))")
	c.create(t, "CREATE TABLE many (id INT64, "+strings.Join(refs, ", ")+", x INT64, PRIMARY KEY (id))")
	a := c.apply(t, "ALTER TABLE a ALTER COLUMN b_id SET DATA TYPE Nullable(REF(b))")
	b := c.tables["b"]
	if !slices.Contains(b.IncomingLinks, catalog.IncomingLink{Table: a.Def.ID, Column: 2, TableName: "public.a"}) {
		t.Errorf("the links to b are %+v, want the column b_id of a", b.IncomingLinks)
	}
	c.apply(t, "ALTER TABLE a ALTER COLUMN b_id SET DATA TYPE Nullable(INT64)")
	if len(c.tables["b"].IncomingLinks) != 0 {
		t.Errorf("the links to b are %+v after the REF is gone, want none", c.tables["b"].IncomingLinks)
	}
	c.create(t, "CREATE TABLE self (id INT64, up Nullable(REF(self)), PRIMARY KEY (id))")
	c.create(t, "CREATE TABLE leaf (id INT64, up Nullable(REF(gen)), PRIMARY KEY (id))")
	if a := c.apply(t, "ALTER TABLE leaf ALTER COLUMN up SET DATA TYPE REF(gen)"); a.Def.Columns[1].Type.Nullable() {
		t.Errorf("the column up of leaf has the type %s, want REF(gen)", a.Def.Columns[1].Type)
	}
	c.apply(t, "ALTER TABLE a ALTER COLUMN b_id SET DATA TYPE Nullable(REF(b))")
	for _, sql := range []string{
		"ALTER TABLE a ALTER COLUMN b_id SET DATA TYPE REF(b)",
		"ALTER TABLE self ALTER COLUMN up SET DATA TYPE REF(self)",
	} {
		_, err := c.alter(t, sql)
		failsWith(t, sql+", a REF that stops allowing NULL", err, reasons.InvalidRequest, nil)
	}
	c.apply(t, "ALTER TABLE a ALTER COLUMN b_id SET DATA TYPE Nullable(INT64)")
	for _, sql := range []string{
		"ALTER TABLE a ALTER COLUMN b_must SET DATA TYPE REF(b)",
		"ALTER TABLE a ALTER COLUMN b_id SET DATA TYPE REF(b)",
		"ALTER TABLE tenanted ALTER COLUMN x SET DATA TYPE REF(a)",
		"ALTER TABLE gen ALTER COLUMN g SET DATA TYPE REF(a)",
		"ALTER TABLE owned ALTER COLUMN tenant SET DATA TYPE REF(owners)",
		"ALTER TABLE counted ALTER COLUMN n SET DATA TYPE REF(a)",
	} {
		_, err := c.alter(t, sql)
		failsWith(t, sql, err, reasons.InvalidRequest, nil)
	}
	_, err := c.alter(t, "ALTER TABLE many ALTER COLUMN x SET DATA TYPE REF(hub)")
	failsWith(t, "a REF over the limit of the links that point to a table", err, reasons.InvalidValue, nil)
	self := c.apply(t, "ALTER TABLE a ALTER COLUMN b_id SET DATA TYPE Nullable(REF(a))")
	if want := (catalog.IncomingLink{Table: self.Def.ID, Column: 2, TableName: "public.a"}); !slices.Contains(self.Def.IncomingLinks, want) || len(self.Peers) != 0 {
		t.Errorf("the links to a are %+v with the peers %+v, want its own column b_id", self.Def.IncomingLinks, self.Peers)
	}
}
