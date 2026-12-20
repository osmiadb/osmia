package catalog

import (
	"math"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// articles returns a table with the ID id, with indexes, constraints, and
// columns with a DEFAULT, a generated expression, and AUTO_INCREMENT:
//
//	id INT64 (1) AUTO_INCREMENT, title STRING (2) DEFAULT 'untitled',
//	tags Array(STRING) (3), score Nullable(INT64) (4),
//	slug STRING (5) AS (lower(title)) STORED,
//	PRIMARY KEY (id) (1), UNIQUE (slug) (2), CHECK (score >= 0) (3),
//	INDEX (tags) (1), INDEX (score) (2)
func articles(t testing.TB, id ObjectID) *Table {
	t.Helper()
	tags, err := types.ArrayOf(stringType)
	if err != nil {
		t.Fatal(err)
	}
	tbl := typed(t, id, stringType, tags, nullInt64, stringType)
	tbl.Columns[0].AutoIncrement = true
	tbl.Columns[1].Name, tbl.Columns[1].Default = "title", &Expression{SQL: "'untitled'"}
	tbl.Columns[2].Name = "tags"
	tbl.Columns[3].Name = "score"
	tbl.Columns[4].Name, tbl.Columns[4].Generated = "slug", &Expression{SQL: "lower(title)"}
	mustAdd(t, func() error { _, err := tbl.AddUnique("_slug_key", []ColumnID{5}); return err })
	mustAdd(t, func() error { _, err := tbl.AddCheck("score_not_negative", Expression{SQL: "score >= 0"}); return err })
	mustAdd(t, func() error { _, err := tbl.AddIndex(3); return err })
	mustAdd(t, func() error { _, err := tbl.AddIndex(4); return err })
	return tbl
}

// mustAdd fails the test when add fails.
func mustAdd(t testing.TB, add func() error) {
	t.Helper()
	if err := add(); err != nil {
		t.Fatal(err)
	}
}

// A table with indexes, unique constraints, CHECK constraints, and columns
// with a DEFAULT, a generated expression, and AUTO_INCREMENT decodes to its
// definition.
func TestTheIndexesAndTheConstraintsDecodeToTheDefinitionThatWasEncoded(t *testing.T) {
	tbl := articles(t, 9)
	value, err := EncodeDescriptor(tbl)
	if err != nil {
		t.Fatalf("EncodeDescriptor: %v", err)
	}
	got, err := DecodeDescriptor(9, value)
	if err != nil {
		t.Fatalf("DecodeDescriptor: %v", err)
	}
	if !reflect.DeepEqual(got, tbl) {
		t.Errorf("DecodeDescriptor(EncodeDescriptor(%+v)) = %+v", tbl, got)
	}
}

// invalidParts are changes to the table articles that make a definition
// that a build cannot read and write.
var invalidParts = []struct {
	name   string
	change func(*Table)
}{
	{"an index with the ID 0", func(t *Table) { t.Indexes[0].ID = 0 }},
	{"an index above the highest index ID", func(t *Table) { t.MaxIndexID = 1 }},
	{"two indexes with one ID", func(t *Table) { t.Indexes[1].ID = t.Indexes[0].ID }},
	{"two indexes on one column", func(t *Table) { t.Indexes[1].Column = t.Indexes[0].Column }},
	{"an index with no column", func(t *Table) { t.Indexes[1].Column = 0 }},
	{"an index with a key version that this build does not know", func(t *Table) { t.Indexes[1].KeyVersion = 2 }},
	{"an index with a column that the table does not have", func(t *Table) { t.Indexes[1].Column = 9 }},
	{"an index on the sole column of a single-column primary key", func(t *Table) { t.Indexes[1].Column = 1 }},
	{"an index of a JSON column", func(t *Table) {
		t.Columns[3].Type = types.Of(types.JSON)
		t.Checks = nil
	}},
	{"an index of an Array of Struct", func(t *Table) {
		s, _ := types.StructOf([]types.Field{{Name: "a", Type: int64Type, ID: 1}})
		t.Columns[2].Type, _ = types.ArrayOf(s)
		t.Columns[2].MaxFieldID = 1
	}},
	{"a unique constraint with the ID of the primary key", func(t *Table) { t.Uniques[0].ID = t.PrimaryKey.ID }},
	{"a unique constraint with the name of the primary key", func(t *Table) { t.Uniques[0].Name = t.PrimaryKey.Name }},
	{"a unique constraint above the highest constraint ID", func(t *Table) { t.MaxConstraintID = 2 }},
	{"a unique constraint with no name", func(t *Table) { t.Uniques[0].Name = "" }},
	{"a unique constraint with no column", func(t *Table) { t.Uniques[0].Columns = nil }},
	{"a unique constraint with a key version that this build does not know", func(t *Table) { t.Uniques[0].KeyVersion = 0 }},
	{"a unique constraint of an Array column", func(t *Table) { t.Uniques[0].Columns = []ColumnID{3} }},
	{"a unique constraint with a column twice", func(t *Table) { t.Uniques[0].Columns = []ColumnID{5, 5} }},
	{"a CHECK constraint with the name of a unique constraint", func(t *Table) { t.Checks[0].Name = t.Uniques[0].Name }},
	{"a CHECK constraint with the ID 0", func(t *Table) { t.Checks[0].ID = 0 }},
	{"a CHECK constraint with no condition", func(t *Table) { t.Checks[0].Condition = Expression{} }},
	{"a DEFAULT with no text", func(t *Table) { t.Columns[1].Default = &Expression{} }},
	{"a column with a DEFAULT and a generated expression", func(t *Table) { t.Columns[4].Default = &Expression{SQL: "'x'"} }},
	{"an AUTO_INCREMENT column with a DEFAULT", func(t *Table) { t.Columns[0].Default = &Expression{SQL: "1"} }},
	{"an AUTO_INCREMENT STRING column", func(t *Table) { t.Columns[1].AutoIncrement, t.Columns[1].Default = true, nil }},
	{"an AUTO_INCREMENT column that allows NULL", func(t *Table) { t.Columns[3].AutoIncrement = true }},
	{"a generated column in the primary key", func(t *Table) { t.Columns[0].AutoIncrement, t.Columns[0].Generated = false, &Expression{SQL: "1"} }},
}

func TestTheCatalogRefusesIndexesAndConstraintsThatBreakTheRules(t *testing.T) {
	for _, c := range invalidParts {
		tbl := articles(t, 9)
		c.change(tbl)
		if _, err := EncodeDescriptor(tbl); err == nil {
			t.Errorf("EncodeDescriptor of %s: no error", c.name)
		}
		tm, err := tableMessage(tbl)
		if err != nil {
			t.Fatal(err)
		}
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: tm}})
		if _, err := DecodeDescriptor(9, value); err == nil {
			t.Errorf("DecodeDescriptor of %s: no error", c.name)
		}
	}
	// A column that allows NULL is a column of an index and of a unique
	// constraint, and columns of a composite primary key can be indexed.
	tbl := articles(t, 9)
	tbl.Uniques[0].Columns = []ColumnID{4, 2}
	tbl.PrimaryKey.Columns = []ColumnID{1, 2}
	if _, err := tbl.AddIndex(2); err != nil {
		t.Fatalf("AddIndex on 2nd PK column: %v", err)
	}
	if _, err := EncodeDescriptor(tbl); err != nil {
		t.Errorf("EncodeDescriptor of nullable and composite-PK indexed columns: %v", err)
	}
}

// AddIndex gives each index the ID after the highest index ID, and AddUnique
// and AddCheck give each constraint the ID after the highest constraint ID,
// which the primary key shares. None gives an ID after the highest ID that
// a table can give.
func TestATableGivesIDsToItsIndexesAndConstraints(t *testing.T) {
	tbl := accounts(t, 5)
	tbl.MaxIndexID = 4
	if id, err := tbl.AddIndex(2); err != nil || id != 5 || tbl.MaxIndexID != 5 {
		t.Errorf("AddIndex = %d, %v, and the highest index ID is %d, want 5", id, err, tbl.MaxIndexID)
	}
	if id, err := tbl.AddUnique("b", []ColumnID{2}); err != nil || id != 2 {
		t.Errorf("AddUnique = %d, %v, want 2", id, err)
	}
	if id, err := tbl.AddCheck("c", Expression{SQL: "balance >= 0"}); err != nil || id != 3 || tbl.MaxConstraintID != 3 {
		t.Errorf("AddCheck = %d, %v, and the highest constraint ID is %d, want 3", id, err, tbl.MaxConstraintID)
	}
	if ix, found := tbl.IndexOf(2); !found || ix.ID != 5 || ix.Column != 2 || ix.KeyVersion != NewEntryKeyVersion {
		t.Errorf("IndexOf(2) = %+v, %v", ix, found)
	}
	if _, found := tbl.IndexOf(3); found {
		t.Error("IndexOf finds a column with no index")
	}
	for _, name := range []string{"accounts_pk", "b", "c"} {
		if !tbl.HasConstraint(name) {
			t.Errorf("HasConstraint(%q) = false", name)
		}
	}
	if tbl.HasConstraint("a") {
		t.Error("HasConstraint finds an unknown name")
	}

	full := accounts(t, 5)
	full.MaxIndexID, full.MaxConstraintID = math.MaxUint32, math.MaxUint32
	if _, err := full.AddIndex(2); err == nil || len(full.Indexes) != 0 {
		t.Errorf("AddIndex after the highest index ID = %v, and the table has %d indexes", err, len(full.Indexes))
	}
	if _, err := full.AddUnique("b", []ColumnID{2}); err == nil || len(full.Uniques) != 0 {
		t.Errorf("AddUnique after the highest constraint ID = %v", err)
	}
	if _, err := full.AddCheck("c", Expression{SQL: "TRUE"}); err == nil || len(full.Checks) != 0 {
		t.Errorf("AddCheck after the highest constraint ID = %v", err)
	}
}

// The name that a table gives to a constraint is "_", the names of its
// columns each with "_" after it, and the suffix, with the lowest number
// from 1 that frees it when a constraint has the name.
func TestATableGivesNamesToItsConstraints(t *testing.T) {
	tbl := accounts(t, 5)
	for _, c := range []struct {
		columns []string
		suffix  string
		want    string
	}{
		{[]string{"owner"}, "key", "_owner_key"},
		{[]string{"owner", "balance"}, "key", "_owner_balance_key"},
		{[]string{"balance"}, "check", "_balance_check"},
		{nil, "check", "_check"},
	} {
		if got := GiveConstraintName(c.columns, c.suffix, tbl.HasConstraint); got != c.want {
			t.Errorf("GiveConstraintName(%q, %q) = %q, want %q", c.columns, c.suffix, got, c.want)
		}
	}
	for _, want := range []string{"_owner_key", "_owner_key1", "_owner_key2"} {
		got := GiveConstraintName([]string{"owner"}, "key", tbl.HasConstraint)
		if got != want {
			t.Fatalf("GiveConstraintName with the constraints %v = %q, want %q", tbl.Uniques, got, want)
		}
		mustAdd(t, func() error { _, err := tbl.AddUnique(got, []ColumnID{2}); return err })
	}
}

// A clone takes indexes, constraints, and columns, and the table that it
// came from keeps its own. An index is multi-valued when it has an Array
// column.
func TestACloneOfATableChangesAlone(t *testing.T) {
	tbl := articles(t, 9)
	// Make room in each list, so that an append to a shared list would
	// write into the list of the table.
	tbl.Indexes = append(make([]Index, 0, 8), tbl.Indexes...)
	tbl.Uniques = append(make([]Unique, 0, 8), tbl.Uniques...)
	tbl.Checks = append(make([]Check, 0, 8), tbl.Checks...)
	tbl.Columns = append(make([]Column, 0, 8), tbl.Columns...)
	before := articles(t, 9)
	c := tbl.Clone()
	mustAdd(t, func() error { _, err := c.AddIndex(2); return err })
	mustAdd(t, func() error { _, err := c.AddUnique("more_key", []ColumnID{2}); return err })
	mustAdd(t, func() error { _, err := c.AddCheck("more_check", Expression{SQL: "TRUE"}); return err })
	mustAdd(t, func() error { _, err := c.AddColumn("more", typestest.Nullable(stringType)); return err })
	if !reflect.DeepEqual(tbl.Indexes, before.Indexes) || !reflect.DeepEqual(tbl.Uniques, before.Uniques) || !reflect.DeepEqual(tbl.Checks, before.Checks) || !reflect.DeepEqual(tbl.Columns, before.Columns) || tbl.MaxIndexID != before.MaxIndexID {
		t.Errorf("the table after adds to its clone is %+v, want %+v", tbl, before)
	}
	if !tbl.Indexes[0].MultiValued(tbl) || tbl.Indexes[1].MultiValued(tbl) {
		t.Errorf("MultiValued of the indexes %+v = %v, %v; want true for the index of the Array", tbl.Indexes, tbl.Indexes[0].MultiValued(tbl), tbl.Indexes[1].MultiValued(tbl))
	}
}
