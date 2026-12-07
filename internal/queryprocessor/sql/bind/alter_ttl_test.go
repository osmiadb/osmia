package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// facts returns an Append-Only table t: the TIME INDEX at, name, amount
// DECIMAL(12, 2), a Nullable INT64 n, a STRING code with an index, and a
// TTL of 30 days.
func facts(t *testing.T) *catalog.Table {
	t.Helper()
	decimal, err := types.DecimalOf(12, 2)
	if err != nil {
		t.Fatal(err)
	}
	n, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	tbl := &catalog.Table{ID: 7, KeyVersion: catalog.KeyVersion1, AppendOnly: true}
	for _, c := range []catalog.Column{
		{Name: "at", Type: types.Of(types.Timestamp)},
		{Name: "name", Type: types.Of(types.String)},
		{Name: "amount", Type: decimal},
		{Name: "n", Type: n},
		{Name: "code", Type: types.Of(types.String)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.TimeIndexColumn = 1
	if _, err := tbl.AddIndex(5); err != nil {
		t.Fatal(err)
	}
	tbl.TTLInterval = days(t, 30)
	return tbl
}

// days returns the INTERVAL of n days.
func days(t *testing.T, n int64) timeval.Interval {
	t.Helper()
	iv, ok := timeval.IntervalFromMicros(n * 24 * 60 * 60 * 1_000_000)
	if !ok {
		t.Fatalf("%d days is no INTERVAL", n)
	}
	return iv
}

// bindFacts binds sql on the Append-Only table of facts, which existed at the
// snapshot of the transaction when existed is true, and was created by the
// transaction otherwise.
func bindFacts(t *testing.T, sql string, existed bool) (*AlterTable, error) {
	t.Helper()
	tbl := facts(t)
	snap := &catalog.Table{ID: tbl.ID + 1}
	if existed {
		snap = tbl
	}
	var uses, reads, snaps int
	st, err := bindAlter(t, sql, oneTable{t: tbl, reads: &uses}, oneTable{t: tbl, reads: &reads}, oneTable{t: snap, reads: &snaps})
	if err != nil {
		return nil, err
	}
	return st.(*AlterTable), nil
}

// An Append-Only table takes the actions that change its definition alone,
// and the TTL of the table. It takes no action that adds what it does not
// have, and no change of its TIME INDEX. Of the actions that process its
// rows, it takes ADD INDEX and ADD CHECK in a job, and the others only in
// the transaction that created it.
func TestAnAppendOnlyTableTakesItsActionsOfAlterTable(t *testing.T) {
	ok := reasons.Error{}
	for _, c := range []struct {
		sql             string
		existed, sameTx reasons.Error
	}{
		{"ALTER TABLE t ADD COLUMN x Nullable(INT64)", ok, ok},
		{"ALTER TABLE t ADD COLUMN x INT64 DEFAULT 5", ok, ok},
		{"ALTER TABLE t ADD COLUMN x TIMESTAMP DEFAULT NOW()", ok, ok},
		{"ALTER TABLE t ADD COLUMN x UUID DEFAULT uuidv7()", reasons.InvalidRequest, ok},
		{"ALTER TABLE t ADD COLUMN x UUID DEFAULT uuidv7() IN BACKGROUND", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t ADD COLUMN x Nullable(INT64) AS (n) STORED", reasons.InvalidRequest, ok},
		{"ALTER TABLE t ADD COLUMN x INT64 AUTO_INCREMENT", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t ADD COLUMN x Nullable(REF(t))", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t ADD COLUMN x Array(Nullable(REF(t)))", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t ADD COLUMN x Nullable(STRING) TTL at + INTERVAL '1 day' SET NULL", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t DROP COLUMN name", ok, ok},
		{"ALTER TABLE t DROP COLUMN at", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t RENAME COLUMN at TO occurred_at", ok, ok},
		{"ALTER TABLE t RENAME TO u", ok, ok},
		{"ALTER TABLE t ALTER COLUMN at SET DEFAULT NOW()", ok, ok},
		{"ALTER TABLE t ALTER COLUMN name DROP DEFAULT", ok, ok},
		{"ALTER TABLE t ALTER COLUMN name SET DATA TYPE Nullable(STRING)", ok, ok},
		{"ALTER TABLE t ALTER COLUMN amount SET DATA TYPE DECIMAL(18, 2)", ok, ok},
		{"ALTER TABLE t ALTER COLUMN n SET DATA TYPE INT64", reasons.InvalidRequest, ok},
		{"ALTER TABLE t ALTER COLUMN at SET DATA TYPE TIMESTAMP('Asia/Tokyo')", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN code SET DATA TYPE REF(t)", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN n DROP EXPRESSION", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN n ADD FIELD a Nullable(INT64)", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN n RENAME FIELD a TO b", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN n DROP FIELD a", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN n SET TTL at + INTERVAL '1 day' SET NULL", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN n DROP TTL", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t ADD INDEX (name)", reasons.InvalidRequest, ok},
		{"ALTER TABLE t ADD INDEX (name) IN BACKGROUND", reasons.Unimplemented, reasons.InvalidRequest},
		{"ALTER TABLE t ADD INDEX (at)", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t DROP INDEX (code)", ok, ok},
		{"ALTER TABLE t REBUILD INDEX (code) IN BACKGROUND", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t ADD CHECK (n > 0) IN BACKGROUND", reasons.Unimplemented, reasons.InvalidRequest},
		{"ALTER TABLE t ADD CHECK (n > 0)", reasons.InvalidRequest, ok},
		{"ALTER TABLE t ADD CONSTRAINT u UNIQUE (name) IN BACKGROUND", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t REBUILD CONSTRAINT u IN BACKGROUND", reasons.InvalidRequest, reasons.InvalidRequest},
		{"ALTER TABLE t SET TTL at + INTERVAL '7 days'", ok, ok},
		{"ALTER TABLE t DROP TTL", ok, ok},
	} {
		for _, existed := range []bool{true, false} {
			want := c.sameTx
			if existed {
				want = c.existed
			}
			if _, err := bindFacts(t, c.sql, existed); reasonOf(err) != want {
				t.Errorf("%s on a table that existed %v: %v, want the reason %v", c.sql, existed, err, want)
			}
		}
	}
}

// SET TTL of an Append-Only table has the form and the bounds of the TTL of
// CREATE APPEND ONLY TABLE, and DROP TTL leaves the table with no TTL.
func TestSetTTLAndDropTTLChangeTheTTLOfAnAppendOnlyTable(t *testing.T) {
	a, err := bindFacts(t, "ALTER TABLE t SET TTL at + INTERVAL '7 days'", true)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := a.Def.TTLInterval, days(t, 7); got != want {
		t.Errorf("SET TTL gives the TTL %v, want %v", got, want)
	}
	if a.Old.TTLInterval != days(t, 30) {
		t.Errorf("SET TTL changed the definition before the statement to the TTL %v", a.Old.TTLInterval)
	}
	a, err = bindFacts(t, "ALTER TABLE t DROP TTL", true)
	if err != nil {
		t.Fatal(err)
	}
	if a.Def.TTLInterval != (timeval.Interval{}) {
		t.Errorf("DROP TTL leaves the TTL %v, want none", a.Def.TTLInterval)
	}
	for _, c := range []struct {
		sql  string
		want reasons.Error
	}{
		{"ALTER TABLE t SET TTL at + INTERVAL '1 hour'", reasons.InvalidValue},
		{"ALTER TABLE t SET TTL NOW()", reasons.InvalidRequest},
		{"ALTER TABLE t SET TTL at - INTERVAL '2 days'", reasons.InvalidRequest},
		{"ALTER TABLE t SET TTL n", reasons.TypeMismatch},
		{"ALTER TABLE t SET TTL missing + INTERVAL '2 days'", reasons.ObjectNotFound},
	} {
		if _, err := bindFacts(t, c.sql, true); reasonOf(err) != c.want {
			t.Errorf("%s: %v, want the reason %v", c.sql, err, c.want)
		}
	}
}

// ALTER TABLE of the TTL of a standard table and of its columns is not
// built.
func TestAlterTableOfTheTTLOfAStandardTableIsNotBuilt(t *testing.T) {
	tbl := items(t)
	var uses, reads, snap int
	for _, sql := range []string{
		"ALTER TABLE t SET TTL NOW()",
		"ALTER TABLE t DROP TTL",
		"ALTER TABLE t ALTER COLUMN name SET TTL NOW() SET ''",
		"ALTER TABLE t ALTER COLUMN name DROP TTL",
	} {
		_, err := bindAlter(t, sql, oneTable{t: tbl, reads: &uses}, oneTable{t: tbl, reads: &reads}, oneTable{t: tbl, reads: &snap})
		if reasonOf(err) != reasons.Unimplemented {
			t.Errorf("%s: %v, want UNIMPLEMENTED", sql, err)
		}
	}
}
