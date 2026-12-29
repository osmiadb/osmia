package bind

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestLegacyIntervalLiteralsAndStringCoercion(t *testing.T) {
	outOfRange := reasons.ValueOutOfRange
	for _, c := range []struct {
		expr string
		want outcome
	}{
		{"INTERVAL '1 day 2 hours'", outcome{typ: "INTERVAL", value: "1d2h"}},
		{"INTERVAL '3652500 days'", outcome{typ: "INTERVAL", value: "3652500d"}},
		{"INTERVAL '3652500 days 1 microsecond'", outcome{reason: outOfRange}},
		{"INTERVAL '-3652500 days -1 microsecond'", outcome{reason: outOfRange}},
	} {
		if got := selected(t, c.expr); got != c.want {
			t.Errorf("SELECT %s = %+v, want %+v", c.expr, got, c.want)
		}
	}
	for _, c := range []struct {
		col, expr string
		want      outcome
	}{
		{"iv", "'30 minutes'", outcome{value: "30m"}},
		{"iv", "'3652501 days'", outcome{reason: outOfRange}},
	} {
		if got := insertOutcome(t, c.col, c.expr); got != c.want {
			t.Errorf("INSERT of %s into %s = %+v, want %+v", c.expr, c.col, got, c.want)
		}
	}
	if got, want := whereOutcome(t, "iv = '30 minutes'"), (outcome{value: "true"}); got != want {
		t.Errorf("WHERE iv = '30 minutes' = %+v, want %+v", got, want)
	}
	if got, want := whereOutcome(t, "iv <= '30 minutes'"), (outcome{value: "true"}); got != want {
		t.Errorf("WHERE iv <= '30 minutes' = %+v, want %+v", got, want)
	}

	var reads int
	cat := oneTable{t: nominalTable(t), reads: &reads}
	for _, c := range []struct {
		sql, wantType string
	}{
		{"SELECT tl FROM t WHERE tl = INTERVAL '1 hour'", "public.ttl"},
		{"SELECT tl FROM t WHERE tl = '1 hour'", "public.ttl"},
	} {
		b, err := bindInBound(t, c.sql, cat, cat)
		if err != nil {
			t.Errorf("bind %q: %v", c.sql, err)
			continue
		}
		if got := b.Statement.(*Select).Columns[0].Type.String(); got != c.wantType {
			t.Errorf("bind %q: col 0 type = %s, want %s", c.sql, got, c.wantType)
		}
	}
}

func TestLegacyTimeBucketStringStep(t *testing.T) {
	c := events(t)
	bucket := "SELECT time_bucket(INTERVAL '15 minutes', at, $o) AS b FROM e GROUP BY b FILL FROM TIMESTAMP '2026-01-01T00:00:00Z' TO $p2 STEP '15 minutes'"
	s := selectIn(t, bucket, c)
	if f := s.Fill; f == nil || f.Unit != 0 || f.Step.Micros() != 15*60_000_000 || !f.Width.IsSome() || !f.Origin.IsSome() || f.Zone.IsSome() {
		t.Errorf("the Fill of %s = %+v, want a STEP of 15 minutes with the width and the origin", bucket, f)
	}
	for _, tt := range []struct {
		sql  string
		want reasons.Error
	}{
		{"SELECT time_bucket(INTERVAL '1 hour', at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour'", reasons.Error{}},
		{"SELECT time_bucket(INTERVAL '1 hour', at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE 'UTC'", reasons.InvalidRequest},
		{"SELECT time_bucket(INTERVAL '1 hour', at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 fortnight'", reasons.InvalidValue},
		{"SELECT time_bucket(INTERVAL '1 hour', at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP '0 hours'", reasons.InvalidValue},
		{"SELECT time_bucket(INTERVAL '1 hour', at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP '-1 hours'", reasons.InvalidValue},
	} {
		_, err := bindIn(t, tt.sql, c, c)
		if got := reasonOf(err); got != tt.want {
			t.Errorf("bind of %s = %v, want the reason %v", tt.sql, err, tt.want)
		}
	}
}

func TestLegacyTableTTLEquivalenceAndErrors(t *testing.T) {
	pc, _ := newPrivCatalog(t)
	parentTarget, found, err := pc.Name(pc.namespaces["other"], "parent")
	if err != nil || !found {
		t.Fatalf("lookup other.parent: found=%t err=%v", found, err)
	}
	parentDesc, found, err := pc.Descriptor(parentTarget.ID)
	if err != nil || !found {
		t.Fatalf("descriptor other.parent: found=%t err=%v", found, err)
	}
	if _, err := parentDesc.(*catalog.Table).AddColumn("exp", types.Of(types.Timestamp)); err != nil {
		t.Fatalf("add exp column to other.parent: %v", err)
	}

	bSet, err := bindTTLSQL(t, "CREATE TABLE public.s_set (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO other.parent) SET ttl = p.exp", pc)
	bLeg, errLeg := bindTTLSQL(t, "CREATE TABLE public.s_set (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO other.parent, TTL (p.exp))", pc)
	if err != nil || errLeg != nil {
		t.Fatalf("CREATE SET ttl err = %v, TTL (...) err = %v", err, errLeg)
	}
	setTTL, setOK := bSet.Statement.(*CreateTable).Def.RowTTL.Get()
	legTTL, legOK := bLeg.Statement.(*CreateTable).Def.RowTTL.Get()
	if !setOK || !legOK || setTTL.Expr != legTTL.Expr || !slices.Equal(setTTL.ReferencedColumnIDs, legTTL.ReferencedColumnIDs) || !slices.Equal(setTTL.LinkedRefs, legTTL.LinkedRefs) {
		t.Fatalf("CREATE TABLE SET ttl RowTTL = (%+v, %t), want identical to TTL (...) (%+v, %t)", setTTL, setOK, legTTL, legOK)
	}
	if !slices.Equal(bSet.Privileges, bLeg.Privileges) {
		t.Fatalf("CREATE TABLE SET ttl privileges = %+v, want identical to TTL (...): %+v", bSet.Privileges, bLeg.Privileges)
	}

	s := newTTLSchema(t,
		"CREATE TABLE legacy_null (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (NULL))",
	)
	if spec, ok := s.tabs["legacy_null"].RowTTL.Get(); !ok || spec.Expr.SQL != "NULL" {
		t.Fatalf("CREATE TABLE TTL (NULL) RowTTL = (%+v, %t), want Some(Expr.SQL=%q)", spec, ok, "NULL")
	}
	for _, sql := range []string{
		"CREATE TABLE t (id INT64, a TIMESTAMP, b TIMESTAMP, PRIMARY KEY (id), TTL (a), TTL (b))",
		"CREATE TABLE dup1 (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at)) SET ttl = at",
		"CREATE TABLE dup2 (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at)) SET ttl = NULL",
		"CREATE TABLE dup_ttl (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at)) SET TTL = at",
		"CREATE TABLE dup_mixed (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at)) SET Ttl = at",
	} {
		_, err := bindTTLAlterSQL(t, sql, s.tabs, s.tabs)
		wantError(t, sql, err, reasons.InvalidRequest, nil)
	}
}
