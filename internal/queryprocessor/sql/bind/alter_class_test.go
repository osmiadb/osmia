package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// bindAlter binds sql with the catalog uses for the names that the
// statement only uses, reads for the others, and snapshot for the
// definitions at the snapshot of the transaction.
func bindAlter(t *testing.T, sql string, uses, reads, snapshot catalog.Reader) (Statement, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	b, err := Bind(p, Catalog{Uses: uses, Reads: reads, Snapshot: snapshot}, Request{})
	return b.Statement, err
}

// The class of an action and IN BACKGROUND decide whether it binds, by
// whether the table existed at the snapshot of the transaction: IN
// BACKGROUND goes with an action in a job alone, and only on a table that
// has rows, which this server does not run. The snapshot is read only when
// the answer needs it.
func TestTheClassOfAnActionAndInBackgroundDecideWhetherItBinds(t *testing.T) {
	tbl := items(t)
	for _, c := range []struct {
		class        alterClass
		inBackground bool
		existed      bool
		want         reasons.Error
		readsSnap    bool
	}{
		{immediate, false, true, reasons.Error{}, false},
		{immediate, false, false, reasons.Error{}, false},
		{immediate, true, true, reasons.InvalidRequest, false},
		{immediate, true, false, reasons.InvalidRequest, false},
		{background, false, true, reasons.InvalidRequest, true},
		{background, true, true, reasons.Unimplemented, true},
		{background, false, false, reasons.Error{}, true},
		{background, true, false, reasons.InvalidRequest, true},
	} {
		snap := &catalog.Table{ID: tbl.ID + 1}
		if c.existed {
			snap = tbl
		}
		var reads int
		b := &binder{catalog: Catalog{Snapshot: oneTable{t: snap, reads: &reads}}}
		s := &syntax.AlterTable{Action: syntax.AlterAddIndex, InBackground: c.inBackground}
		err := b.checkAlterClass(s, &AlterTable{Full: "public.t", Old: tbl}, c.class)
		if got := reasonOf(err); got != c.want {
			t.Errorf("class %d with IN BACKGROUND %v on a table that existed %v: %v, want the reason %v", c.class, c.inBackground, c.existed, err, c.want)
		}
		if (reads > 0) != c.readsSnap {
			t.Errorf("class %d with IN BACKGROUND %v read the snapshot %d times, want reads %v", c.class, c.inBackground, reads, c.readsSnap)
		}
	}
}

// ALTER TABLE checks IN BACKGROUND before the action of a class that the
// action alone decides: an action that changes the definition alone fails
// with IN BACKGROUND, and an index or a constraint that it adds or rebuilds
// on a table that existed fails without it. ADD COLUMN and SET DATA TYPE
// leave the check to their binders, which find the class.
func TestAlterTableChecksInBackgroundOfTheActionsOfAFixedClass(t *testing.T) {
	tbl := items(t)
	var uses, reads, snap int
	cat, snapshot := oneTable{t: tbl, reads: &reads}, oneTable{t: tbl, reads: &snap}
	for _, c := range []struct {
		sql  string
		want reasons.Error
	}{
		{"ALTER TABLE t DROP COLUMN name IN BACKGROUND", reasons.InvalidRequest},
		{"ALTER TABLE t RENAME TO u IN BACKGROUND", reasons.InvalidRequest},
		{"ALTER TABLE t DROP INDEX (name) IN BACKGROUND", reasons.InvalidRequest},
		{"ALTER TABLE t DROP TTL IN BACKGROUND", reasons.InvalidRequest},
		{"ALTER TABLE t ADD INDEX (name)", reasons.InvalidRequest},
		{"ALTER TABLE t REBUILD INDEX (name)", reasons.InvalidRequest},
		{"ALTER TABLE t ADD CONSTRAINT u UNIQUE (name)", reasons.InvalidRequest},
		{"ALTER TABLE t ADD CHECK (id > 0)", reasons.InvalidRequest},
		{"ALTER TABLE t REBUILD CONSTRAINT u", reasons.InvalidRequest},
		{"ALTER TABLE t ADD INDEX (name) IN BACKGROUND", reasons.Unimplemented},
		{"ALTER TABLE t ADD COLUMN n Nullable(INT64) IN BACKGROUND", reasons.InvalidRequest},
		{"ALTER TABLE t ADD COLUMN n INT64 AS (id) STORED", reasons.InvalidRequest},
		{"ALTER TABLE t ADD COLUMN n INT64 AS (id) STORED IN BACKGROUND", reasons.Unimplemented},
		{"ALTER TABLE t ALTER COLUMN name SET DATA TYPE Nullable(STRING) IN BACKGROUND", reasons.InvalidRequest},
	} {
		_, err := bindAlter(t, c.sql, oneTable{t: tbl, reads: &uses}, cat, snapshot)
		if got := reasonOf(err); got != c.want {
			t.Errorf("%s: %v, want the reason %v", c.sql, err, c.want)
		}
	}
	if uses != 0 {
		t.Errorf("ALTER TABLE read the catalog of the uses %d times, want none", uses)
	}
}
