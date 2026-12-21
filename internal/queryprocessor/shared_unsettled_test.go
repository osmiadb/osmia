package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// A read of unsettled_events() references a SHARED table, so that its
// request pins the snapshot of the SHARED tables, when it follows a LINK of
// the Stream of its Consumer that leads to it, also in a subquery or a
// WITH.
func TestAReadOfUnsettledEventsReferencesTheSharedTablesThatItCanRead(t *testing.T) {
	c := newSharedDLQCatalog()
	for _, x := range []struct {
		sql  string
		want bool
	}{
		{"SELECT * FROM unsettled_events(cl)", false},
		{"SELECT u.pl.id FROM unsettled_events(public.cl) AS u", true},
		{"SELECT * FROM unsettled_events(cp)", false},
		{"SELECT 1 WHERE EXISTS (SELECT 1 FROM unsettled_events(cl))", false},
		{"SELECT 1 WHERE EXISTS (SELECT 1 FROM unsettled_events(cl) AS u WHERE u.pl.lim > 1)", true},
		{"WITH u AS (SELECT _seq FROM unsettled_events(cl)) SELECT * FROM u", false},
		{"WITH u AS (SELECT u.pl.lim FROM unsettled_events(cl) AS u) SELECT * FROM u", true},
		{"CROSS TENANT SELECT * FROM unsettled_events(cl)", false},
		{"CROSS TENANT SELECT u.pl.lim FROM unsettled_events(cl) AS u", true},
	} {
		p, perr := syntax.Parse(x.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", x.sql, perr)
		}
		got, err := sharedrefs.WalkStmt(p.Statement, c)
		if err != nil || got != x.want {
			t.Errorf("sharedrefs.WalkStmt(%q) = %v, %v, want %v", x.sql, got, err, x.want)
		}
	}
}
