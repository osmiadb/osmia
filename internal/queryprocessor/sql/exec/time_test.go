package exec

import (
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// timeOf returns the conditions on the TIME INDEX of the scan of the
// Append-Only table t (at TIMESTAMP, n INT64, TIME INDEX (at)) by the SELECT
// with the condition where.
func timeOf(t *testing.T, where string) *plan.Column {
	t.Helper()
	tbl := catalog.NewTable(7)
	tbl.AppendOnly = true
	for _, c := range []catalog.Column{{Name: "at", Type: types.Of(types.Timestamp)}, {Name: "n", Type: types.Of(types.Int64)}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.TimeIndexColumn = 1
	p, perr := syntax.Parse("SELECT * FROM t WHERE " + where)
	if perr != nil {
		t.Fatal(perr)
	}
	c := oneTable{t: tbl}
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	return plan.Scans(plan.Build(s.Statement))[0].Time.Time
}

// The range of a read by the TIME INDEX holds each time index value for
// which its conditions can hold, and no other: '>' and '<' leave out their
// value, the bounds of several conditions meet, the values of IN give their
// lowest and highest value, and a NULL bound or an IN of NULL alone gives no
// row. A condition that is not of a TIMESTAMP narrows nothing.
func TestTheRangeOfATimeIndexReadFollowsItsConditions(t *testing.T) {
	const second = 1_000_000
	for _, c := range []struct {
		where  string
		ok     bool
		lo, hi int64
	}{
		{"at >= '1970-01-01T00:00:01Z'", true, second, math.MaxInt64},
		{"at > '1970-01-01T00:00:01Z'", true, second + 1, math.MaxInt64},
		{"at < '1970-01-01T00:00:01Z'", true, math.MinInt64, second - 1},
		{"at <= '1970-01-01T00:00:01Z' AND at > '1970-01-01T00:00:00Z' AND at >= '1969-12-31T00:00:00Z'", true, 1, second},
		{"at BETWEEN '1970-01-01T00:00:01Z' AND '1970-01-01T00:00:03Z'", true, second, 3 * second},
		{"at IN ('1970-01-01T00:00:03Z', NULL, '1970-01-01T00:00:01Z')", true, second, 3 * second},
		{"at = '1970-01-01T00:00:02Z' AND at < '1970-01-01T00:00:05Z'", true, 2 * second, 2 * second},
		{"at > NULL", false, 0, 0},
		{"at IN (NULL)", false, 0, 0},
	} {
		got, ok := timeBounds(timeOf(t, c.where), nil, &bind.Env{})
		if ok != c.ok || ok && (got.Lo != c.lo || got.Hi != c.hi) {
			t.Errorf("the range of %s = [%d, %d], %v; want [%d, %d], %v", c.where, got.Lo, got.Hi, ok, c.lo, c.hi, c.ok)
		}
	}
	if got, ok := timeBounds(nil, nil, &bind.Env{}); !ok || got.Lo != math.MinInt64 || got.Hi != math.MaxInt64 {
		t.Errorf("the range with no condition = [%d, %d], %v; want every time index value", got.Lo, got.Hi, ok)
	}
}
