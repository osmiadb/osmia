package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// events returns the table e:
//
//	id INT64, at TIMESTAMP, day DATE, et event_time, x Nullable(INT64),
//	tz STRING, w INTERVAL, PRIMARY KEY (id)
//
// where event_time is a nominal type over TIMESTAMP.
func events(t *testing.T) tables {
	t.Helper()
	et := types.NominalOf(types.NominalTarget{ID: 201, Schema: "public", Name: "event_time"}, types.Of(types.Timestamp))
	x, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	tbl := catalog.NewTable(9)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)}, {Name: "at", Type: types.Of(types.Timestamp)}, {Name: "day", Type: types.Of(types.Date)},
		{Name: "et", Type: et}, {Name: "x", Type: x}, {Name: "tz", Type: types.Of(types.String)}, {Name: "w", Type: types.Of(types.Interval)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return tables{"e": tbl}
}

// FILTER (WHERE ...) follows a call of an aggregate function, with or
// without *, DISTINCT, or arguments. Its condition is BOOL or
// Nullable(BOOL), and a parameter there is BOOL. A condition of another
// type fails with TYPE_MISMATCH, and an aggregate function in it, FILTER
// after a call of another function, and a call whose argument and FILTER
// read only the columns of an enclosing query fail with INVALID_REQUEST.
func TestFilterTakesAConditionOfTheRowsOfAnAggregate(t *testing.T) {
	c := events(t)
	for _, sql := range []string{
		"SELECT count(*) FILTER (WHERE x > 0) AS n FROM e",
		"SELECT count(DISTINCT x) FILTER (WHERE x IS NOT NULL) AS n, avg(100 / x) FILTER (WHERE x > 0) AS a FROM e",
		"SELECT sum(x) FILTER (WHERE $p1) AS s, min(x) FILTER (WHERE NULL) AS m FROM e GROUP BY tz",
		"SELECT percentile(x, 0.5) FILTER (WHERE id > 1) AS p FROM e",
		"SELECT (SELECT count(*) FILTER (WHERE e.id > 0 AND f.id > 1) FROM e AS f) AS n FROM e",
	} {
		b, err := bindInBound(t, sql, c, c)
		if err != nil {
			t.Errorf("bind %s: %v, want success", sql, err)
			continue
		}
		for _, p := range b.Params {
			if p.Type.NonNull().Kind() != types.Bool {
				t.Errorf("bind %s: the parameter has the type %s, want BOOL", sql, p.Type)
			}
		}
	}
	s := selectIn(t, "SELECT count(*) FILTER (WHERE x > 0) AS n, count(*) AS m FROM e", c)
	if a := s.Aggregates; len(a) != 2 || a[0].Filter == nil || a[1].Filter != nil {
		t.Errorf("the aggregates = %+v, want the first with FILTER and the second without", a)
	}
	for _, tt := range []struct {
		sql  string
		want reasons.Error
	}{
		{"SELECT count(*) FILTER (WHERE x) AS n FROM e", reasons.TypeMismatch},
		{"SELECT count(*) FILTER (WHERE count(*) > 0) AS n FROM e", reasons.InvalidRequest},
		{"SELECT lower(tz) FILTER (WHERE id > 0) AS l FROM e", reasons.InvalidRequest},
		{"SELECT coalesce(x, 0) FILTER (WHERE id > 0) AS l FROM e", reasons.InvalidRequest},
		{"SELECT (SELECT count(*) FILTER (WHERE e.id > 0) FROM e AS f) AS n FROM e", reasons.InvalidRequest},
		{"SELECT x FROM e WHERE count(*) FILTER (WHERE id > 0) > 1", reasons.InvalidRequest},
	} {
		_, err := bindIn(t, tt.sql, c, c)
		if got := reasonOf(err); got != tt.want {
			t.Errorf("bind of %s = %v, want the reason %v", tt.sql, err, tt.want)
		}
	}
}

// A key of GROUP BY that is a name alone, which names no column, is the
// item of the SELECT with that name after AS. The name and the expression
// of the item read the key in the items, HAVING, and ORDER BY. Two
// occurrences of a parameter in a key are the same parameter. A column of
// FROM with the name stays the key. A name of two items fails with
// INVALID_REQUEST.
func TestGroupByReadsTheNameOfAnItem(t *testing.T) {
	c := events(t)
	for _, tt := range []struct {
		sql     string
		columns string
	}{
		{"SELECT date_trunc('day', at, 'UTC') AS d, count(*) AS n FROM e GROUP BY d HAVING d > TIMESTAMP '2026-01-01T00:00:00Z' ORDER BY d", "d:TIMESTAMP n:INT64"},
		{"SELECT x + 1 AS y, max(id) AS m FROM e GROUP BY y HAVING count(*) > y", "y:Nullable(INT64) m:Nullable(INT64)"},
		{"SELECT id AS k FROM e GROUP BY k", "k:INT64"},
		{"SELECT date_trunc('day', at, $tz) AS d FROM e GROUP BY date_trunc('day', at, $tz)", "d:Nullable(TIMESTAMP)"},
		{"SELECT x AS id FROM e GROUP BY x, id", "id:Nullable(INT64)"},
		{"WITH e AS (SELECT STRUCT(2 AS i) AS i) SELECT e.i AS e FROM e GROUP BY e", "e:Struct(i INT64)"},
		{"WITH e AS (SELECT STRUCT(2 AS i) AS i) SELECT e.i AS e, e.i.i AS j FROM e GROUP BY e HAVING e.i.i > 0 ORDER BY e.i.i", "e:Struct(i INT64) j:INT64"},
		{"WITH q AS (SELECT STRUCT(2 AS i) AS s) SELECT s AS k, k.i AS j, count(*) AS n FROM q GROUP BY k HAVING k.i > 0 ORDER BY k.i", "k:Struct(i INT64) j:INT64 n:INT64"},
	} {
		s := selectIn(t, tt.sql, c)
		if got := columnsText(s.Columns); got != tt.columns {
			t.Errorf("%s has the columns %s, want %s", tt.sql, got, tt.columns)
		}
	}
	for _, tt := range []struct {
		sql  string
		want reasons.Error
	}{
		{"SELECT x AS id FROM e GROUP BY id", reasons.InvalidRequest},
		{"SELECT x AS y, id AS y FROM e GROUP BY y", reasons.InvalidRequest},
		{"SELECT count(*) AS n FROM e GROUP BY n", reasons.InvalidRequest},
		{"SELECT 1 AS one FROM e GROUP BY other", reasons.ObjectNotFound},
	} {
		_, err := bindIn(t, tt.sql, c, c)
		if got := reasonOf(err); got != tt.want {
			t.Errorf("bind of %s = %v, want the reason %v", tt.sql, err, tt.want)
		}
	}
}

// FILL follows a GROUP BY of one key of date_trunc or time_bucket of a
// TIMESTAMP, or of a nominal type over it. Its bounds have the type of the
// key, or TIMESTAMP, and a parameter there takes the type of the key. STEP is
// a string literal: one unit of date_trunc, with TIME ZONE, the expression
// of the time zone of the call, or a positive INTERVAL for time_bucket,
// without TIME ZONE.
func TestFillBindsTheBucketsOfTheKey(t *testing.T) {
	c := events(t)
	day := "SELECT date_trunc('day', at, $tz) AS d, count(*) AS n FROM e GROUP BY d FILL FROM $p1 TO $p2 STEP '1 days' TIME ZONE $tz"
	b, err := bindInBound(t, day, c, c)
	if err != nil {
		t.Fatalf("bind %s: %v", day, err)
	}
	f := b.Statement.(*Select).Fill
	if f == nil || f.Unit != timeval.UnitDay || !f.Zone.IsSome() || f.Width.IsSome() {
		t.Errorf("the Fill of %s = %+v, want the unit day with a time zone", day, f)
	}
	for _, p := range b.Params {
		if want := map[string]types.Kind{"tz": types.String, "p1": types.Timestamp, "p2": types.Timestamp}[p.Name]; p.Type.NonNull().Kind() != want {
			t.Errorf("the parameter %s of %s has the type %s, want %s", p.Name, day, p.Type, types.Of(want))
		}
	}
	nominal := "SELECT date_trunc('hour', et, 'UTC') AS h, count(*) AS n FROM e WHERE et >= $p1 GROUP BY h FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE 'UTC'"
	b, err = bindInBound(t, nominal, c, c)
	if err != nil {
		t.Fatalf("bind %s: %v", nominal, err)
	}
	for _, p := range b.Params {
		if p.Type.NonNull().Kind() != types.Nominal {
			t.Errorf("the parameter %s of %s has the type %s, want event_time", p.Name, nominal, p.Type)
		}
	}
	bucket := "SELECT time_bucket(INTERVAL '15 minutes', at, $o) AS b FROM e GROUP BY b FILL FROM TIMESTAMP '2026-01-01T00:00:00Z' TO $p2 STEP '15 minutes'"
	s := selectIn(t, bucket, c)
	if f := s.Fill; f == nil || f.Unit != 0 || f.Step.Micros() != 15*60_000_000 || !f.Width.IsSome() || !f.Origin.IsSome() || f.Zone.IsSome() {
		t.Errorf("the Fill of %s = %+v, want a STEP of 15 minutes with the width and the origin", bucket, f)
	}
	bucketUnit := "SELECT time_bucket(15m, at, $o) AS b FROM e GROUP BY b FILL FROM TIMESTAMP '2026-01-01T00:00:00Z' TO $p2 STEP 15m"
	s = selectIn(t, bucketUnit, c)
	if f := s.Fill; f == nil || f.Unit != 0 || f.Step.Micros() != 15*60_000_000 || !f.Width.IsSome() || !f.Origin.IsSome() || f.Zone.IsSome() {
		t.Errorf("the Fill of %s = %+v, want a STEP of 15m with the width and the origin", bucketUnit, f)
	}
	for _, sql := range []string{
		"SELECT date_trunc('week', at, 'UTC') AS wk FROM e GROUP BY wk FILL FROM CAST(NULL AS TIMESTAMP) TO now() STEP '1 week' TIME ZONE 'UTC'",
		"SELECT date_trunc('month', at, 'Asia/' || 'Tokyo') AS m FROM e GROUP BY date_trunc('month', at, 'Asia/' || 'Tokyo') FILL FROM $p1 TO $p2 STEP '1 months' TIME ZONE 'Asia/' || 'Tokyo'",
		"SELECT time_bucket($w, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour'",
	} {
		if _, err := bindIn(t, sql, c, c); err != nil {
			t.Errorf("bind %s: %v, want success", sql, err)
		}
	}
}

// An expression of FILL that reads a column of an enclosing query fails
// with INVALID_REQUEST, as one that reads a column of FROM does: FROM, TO,
// TIME ZONE, and the width and the origin of time_bucket.
func TestFillFailsForAColumnOfAnEnclosingQuery(t *testing.T) {
	c := events(t)
	for _, tt := range []struct {
		sql  string
		want reasons.Error
	}{
		{"SELECT (SELECT count(*) AS n FROM e AS f GROUP BY date_trunc('day', f.at, 'UTC') FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 'UTC' LIMIT 1) AS c FROM e", reasons.Error{}},
		{"SELECT (SELECT count(*) AS n FROM e AS f GROUP BY date_trunc('day', f.at, 'UTC') FILL FROM e.at TO $p2 STEP '1 day' TIME ZONE 'UTC' LIMIT 1) AS c FROM e", reasons.InvalidRequest},
		{"SELECT (SELECT count(*) AS n FROM e AS f GROUP BY date_trunc('day', f.at, 'UTC') FILL FROM $p1 TO e.at STEP '1 day' TIME ZONE 'UTC' LIMIT 1) AS c FROM e", reasons.InvalidRequest},
		{"SELECT (SELECT count(*) AS n FROM e AS f GROUP BY date_trunc('day', f.at, e.tz) FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE e.tz LIMIT 1) AS c FROM e", reasons.InvalidRequest},
		{"SELECT (SELECT count(*) AS n FROM e AS f GROUP BY time_bucket(INTERVAL '1 hour', f.at) FILL FROM $p1 TO $p2 STEP '1 hour' LIMIT 1) AS c FROM e", reasons.Error{}},
		{"SELECT (SELECT count(*) AS n FROM e AS f GROUP BY time_bucket(e.w, f.at) FILL FROM $p1 TO $p2 STEP '1 hour' LIMIT 1) AS c FROM e", reasons.InvalidRequest},
		{"SELECT (SELECT count(*) AS n FROM e AS f GROUP BY time_bucket(INTERVAL '1 hour', f.at, e.at) FILL FROM $p1 TO $p2 STEP '1 hour' LIMIT 1) AS c FROM e", reasons.InvalidRequest},
	} {
		_, err := bindIn(t, tt.sql, c, c)
		if got := reasonOf(err); got != tt.want {
			t.Errorf("bind of %s = %v, want the reason %v", tt.sql, err, tt.want)
		}
	}
}

// The rules of FILL: each break fails with its reason.
func TestFillFailsForEachBrokenRule(t *testing.T) {
	c := events(t)
	const tail = " FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 'UTC'"
	for _, tt := range []struct {
		sql  string
		want reasons.Error
	}{
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d" + tail, reasons.Error{}},
		{"SELECT date_trunc('day', at, 'UTC') AS d, x FROM e GROUP BY x, d" + tail, reasons.InvalidRequest},
		{"SELECT day FROM e GROUP BY day" + tail, reasons.InvalidRequest},
		{"SELECT date_trunc('month', day) AS m FROM e GROUP BY m" + tail, reasons.InvalidRequest},
		{"SELECT id FROM e GROUP BY id" + tail, reasons.InvalidRequest},
		{"SELECT at FROM e GROUP BY at" + tail, reasons.InvalidRequest},
		{"SELECT at FROM e GROUP BY at FILL FROM $p1 TO $p2 STEP 1", reasons.TypeMismatch},
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d FILL FROM at TO $p2 STEP '1 day' TIME ZONE 'UTC'", reasons.InvalidRequest},
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d FILL FROM 1 TO $p2 STEP '1 day' TIME ZONE 'UTC'", reasons.TypeMismatch},
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d FILL FROM $p1 TO max(at) STEP '1 day' TIME ZONE 'UTC'", reasons.InvalidRequest},
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d FILL FROM $p1 TO $p2 STEP $s TIME ZONE 'UTC'", reasons.TypeMismatch},
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d FILL FROM $p1 TO $p2 STEP INTERVAL '1 day' TIME ZONE 'UTC'", reasons.TypeMismatch},
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d FILL FROM $p1 TO $p2 STEP 1d TIME ZONE 'UTC'", reasons.TypeMismatch},
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d FILL FROM $p1 TO $p2 STEP 1 TIME ZONE 'UTC'", reasons.TypeMismatch},
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d FILL FROM $p1 TO $p2 STEP '2 days' TIME ZONE 'UTC'", reasons.InvalidValue},
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d FILL FROM $p1 TO $p2 STEP '1 Day' TIME ZONE 'UTC'", reasons.InvalidValue},
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE 'UTC'", reasons.InvalidRequest},
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d FILL FROM $p1 TO $p2 STEP '1 day'", reasons.InvalidRequest},
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 'Asia/Tokyo'", reasons.InvalidRequest},
		{"SELECT date_trunc('day', at, $tz) AS d FROM e GROUP BY d FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE $other", reasons.InvalidRequest},
		{"SELECT date_trunc('day', at, tz) AS d FROM e GROUP BY d FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE tz", reasons.InvalidRequest},
		{"SELECT date_trunc('day', at, 'UTC') AS d FROM e GROUP BY d FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 1", reasons.TypeMismatch},
		{"SELECT time_bucket(INTERVAL '1 hour', at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour'", reasons.Error{}},
		{"SELECT time_bucket(1h, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP 1h", reasons.Error{}},
		{"SELECT time_bucket(1h, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP 1h TIME ZONE 'UTC'", reasons.InvalidRequest},
		{"SELECT time_bucket(1h, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP 0s", reasons.InvalidValue},
		{"SELECT time_bucket(1h, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP -1h", reasons.InvalidValue},
		{"SELECT time_bucket(1h, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP -0s", reasons.InvalidValue},
		{"SELECT time_bucket(1h, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP -315576000001s", reasons.ValueOutOfRange},
		{"SELECT time_bucket(1h, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP 0.1us", reasons.InvalidValue},
		{"SELECT time_bucket(1h, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP 1", reasons.TypeMismatch},
		{"SELECT time_bucket(1h, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP $s", reasons.TypeMismatch},
		{"SELECT time_bucket(1h, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP INTERVAL '1 hour'", reasons.TypeMismatch},
		{"SELECT time_bucket(1h, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP 1h + 1h", reasons.TypeMismatch},
		{"SELECT time_bucket(1h, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP NOT 1h", reasons.TypeMismatch},
		{"SELECT time_bucket(INTERVAL '1 hour', at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE 'UTC'", reasons.InvalidRequest},
		{"SELECT time_bucket(INTERVAL '1 hour', at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 fortnight'", reasons.InvalidValue},
		{"SELECT time_bucket(INTERVAL '1 hour', at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP '0 hours'", reasons.InvalidValue},
		{"SELECT time_bucket(INTERVAL '1 hour', at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP '-1 hours'", reasons.InvalidValue},
		{"SELECT time_bucket(w, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour'", reasons.InvalidRequest},
		{"SELECT time_bucket(INTERVAL '1 hour', at, at) AS b FROM e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour'", reasons.InvalidRequest},
		{"SELECT date_trunc('hour', et, 'UTC') AS h FROM e GROUP BY h FILL FROM CAST($p1 AS TIMESTAMP) TO $p2 STEP '1 hour' TIME ZONE 'UTC'", reasons.Error{}},
		{"SELECT date_trunc('hour', at, 'UTC') AS h FROM e GROUP BY h FILL FROM et TO $p2 STEP '1 hour' TIME ZONE 'UTC'", reasons.TypeMismatch},
	} {
		_, err := bindIn(t, tt.sql, c, c)
		if got := reasonOf(err); got != tt.want {
			t.Errorf("bind of %s = %v, want the reason %v", tt.sql, err, tt.want)
		}
	}
}
