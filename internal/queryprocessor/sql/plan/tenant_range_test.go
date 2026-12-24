package plan

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// tenantRangesOf plans the CROSS TENANT query sql over the catalog of
// oneConsumer, and returns the TenantRange of each of its reads of the
// events of ev, of the DLQ of w, and of the unsettled events of w.
func tenantRangesOf(t *testing.T, sql string) []*TenantRange {
	t.Helper()
	p, perr := syntax.Parse("CROSS TENANT " + sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := newOneConsumer()
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{Query: true, ReadOnly: true})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	pl := Build(s.Statement)
	var out []*TenantRange
	for _, s := range StreamScans(pl) {
		out = append(out, s.Tenants)
	}
	for _, s := range DeadLetterScans(pl) {
		out = append(out, s.Keys.Tenants)
	}
	for _, s := range UnsettledScans(pl) {
		out = append(out, s.Keys.Tenants)
	}
	for _, s := range CompletedScans(pl) {
		out = append(out, s.Keys.Tenants)
	}
	return out
}

// The TenantRange of a read of every tenant holds each term of the
// top-level AND of WHERE that compares the tenant column with a value that
// is fixed for the read: '=', IS NOT DISTINCT FROM, and IN with a list as
// conditions of equality, has() as an Array, and the comparisons and
// BETWEEN as bounds, on either side. A term under OR or NOT, a term whose
// value reads the row of the read, IN with a query, and a term on another
// column narrow nothing. The value of a term that reads the query that
// encloses a correlated subquery is fixed for the read.
func TestTheTenantRangeOfAReadHoldsTheTermsOnItsTenantColumn(t *testing.T) {
	for _, c := range []struct {
		where                       string
		equal, arrays, lower, upper int
		none                        bool
	}{
		{where: "tn = 'a'", equal: 1},
		{where: "'a' = tn", equal: 1},
		{where: "tn IS NOT DISTINCT FROM $p1", equal: 1},
		{where: "tn IN ('a', 'b') AND tn = $p1", equal: 2},
		{where: "has(ARRAY['a', 'b'], tn)", arrays: 1},
		{where: "tn > 'a' AND 'z' >= tn", lower: 1, upper: 1},
		{where: "tn BETWEEN 'a' AND 'c'", lower: 1, upper: 1},
		{where: "tn < 'c' AND typ = 'x'", upper: 1},
		{where: "tn = 'a' OR tn = 'b'", none: true},
		{where: "NOT (tn = 'a')", none: true},
		{where: "tn <> 'a'", none: true},
		{where: "CAST(tn AS STRING) = typ", none: true},
		{where: "tn IN (SELECT e.tn FROM ev AS e)", none: true},
		{where: "typ = 'a'", none: true},
	} {
		for _, from := range []string{"ev", "dead_letters(w)", "unsettled_events(w)", "completed_events(w)"} {
			where := c.where
			if from == "completed_events(w)" {
				where = strings.ReplaceAll(where, "typ = 'x'", "_outcome = 'ACK'")
				where = strings.ReplaceAll(where, "typ = 'a'", "_outcome = 'ACK'")
				where = strings.ReplaceAll(where, "= typ", "= _outcome")
			}
			rs := tenantRangesOf(t, "SELECT * FROM "+from+" WHERE "+where)
			if len(rs) == 0 {
				t.Fatalf("%s WHERE %s has no read of events", from, c.where)
			}
			r := rs[0]
			if c.none {
				if r != nil {
					t.Errorf("%s WHERE %s has the TenantRange %+v, want none", from, c.where, r)
				}
				continue
			}
			if r == nil || len(r.Equal) != c.equal || len(r.Arrays) != c.arrays || len(r.Lower) != c.lower || len(r.Upper) != c.upper {
				t.Errorf("%s WHERE %s has the TenantRange %+v, want %d conditions of equality, %d Arrays, and %d and %d bounds", from, c.where, r, c.equal, c.arrays, c.lower, c.upper)
			}
		}
	}
	rs := tenantRangesOf(t, "SELECT e.typ FROM ev AS e WHERE EXISTS (SELECT 1 FROM dead_letters(w) AS d WHERE d.tn = e.tn)")
	if len(rs) != 2 || rs[0] != nil || rs[1] == nil || len(rs[1].Equal) != 1 {
		t.Errorf("a correlated subquery that pins its tenant has the TenantRanges %+v, want none for the query and one condition of equality for the subquery", rs)
	}
}
