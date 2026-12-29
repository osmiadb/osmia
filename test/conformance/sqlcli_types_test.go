package conformance

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
)

// The SQL of a table with a column of each type, and of a row with a value
// in each column.
const (
	createEveryType = "CREATE TABLE every (id INT64, b BOOL, u UINT64, f FLOAT64, d DECIMAL(12, 2), s STRING, bt BYTES, " +
		"uu UUID, ts TIMESTAMP, tz TIMESTAMP, dt DATE, iv INTERVAL, j JSON, a Array(DECIMAL(5, 1)), " +
		"r Struct(x INT64, y Nullable(STRING), z Struct(w BYTES)), m Map(STRING, Array(UINT64)), mk Map(INT64, BYTES), " +
		"mt Map(TIMESTAMP, Array(TIMESTAMP)), n Nullable(STRING), PRIMARY KEY (id))"
	insertEveryType = "INSERT INTO every (id, b, u, f, d, s, bt, uu, ts, tz, dt, iv, j, a, r, m, mk, mt, n) VALUES " +
		"(1, TRUE, 18446744073709551615, 1.5e2, 1234.5, 'a\"b', X'dead', '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091', " +
		"TIMESTAMP '2026-01-15T00:00:00.5Z', TIMESTAMP '2026-01-15T00:00:00Z', DATE '2026-01-15', '1 day 2 hours 0.25 seconds', " +
		"'{\"b\": [1, 2], \"a\": null}', ARRAY[1, 2.5], STRUCT(1, NULL, STRUCT(X'00')), MAP['k' => ARRAY[1, 2], 'e' => ARRAY[]], " +
		"MAP[2 => X'00', -1 => X'ff'], MAP[TIMESTAMP '2026-01-15T00:00:00Z' => ARRAY[TIMESTAMP '2026-01-15T15:00:00Z']], NULL)"
)

// --format json writes each value as json_object makes it a value of JSON:
// a number for a numeric type, the text form of its type for UUID,
// TIMESTAMP, DATE, and INTERVAL, Base64 for BYTES, and an object for a
// Struct and a Map. A TIMESTAMP is in UTC with the offset Z, also inside an
// Array and a Map, as CAST to STRING writes it. A Map whose
// keys are not STRING has the keys as strings of their values of JSON.
func TestSQLWritesEveryTypeAsJSON(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createEveryType+"; "+insertEveryType).wantExit(t, 0)
	r := sqlCLI(t, s, "", "-c", "SELECT *, CAST(tz AS STRING) AS tz_text, CAST(iv AS STRING) AS iv_text, CAST(f AS STRING) AS f_text FROM every", "--format", "json")
	r.wantExit(t, 0)
	want := `{"id":1,"b":true,"u":18446744073709551615,"f":150,"d":1234.50,"s":"a\"b","bt":"3q0=",` +
		`"uu":"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091","ts":"2026-01-15T00:00:00.500000Z","tz":"2026-01-15T00:00:00.000000Z",` +
		`"dt":"2026-01-15","iv":"1d2h250ms","j":{"a":null,"b":[1,2]},"a":[1.0,2.5],` +
		`"r":{"x":1,"y":null,"z":{"w":"AA=="}},"m":{"e":[],"k":[1,2]},"mk":{"-1":"/w==","2":"AA=="},` +
		`"mt":{"2026-01-15T00:00:00.000000Z":["2026-01-15T15:00:00.000000Z"]},"n":null,` +
		`"tz_text":"2026-01-15T00:00:00.000000Z","iv_text":"1d2h250ms","f_text":"150"}` + "\n"
	if r.stdout != want {
		t.Errorf("osmia sql wrote\n%s\nwant\n%s", r.stdout, want)
	}
	r.jsonRecords(t)
}

// --format json writes NULL as null, also in a field of a Struct, and a query
// with no rows writes nothing.
func TestSQLWritesNullOfEveryTypeAsJSONNull(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", "CREATE TABLE nulls (id INT64, d Nullable(DECIMAL(3, 1)), tz Nullable(TIMESTAMP), "+
		"r Nullable(Struct(x Nullable(INT64))), m Map(STRING, INT64), PRIMARY KEY (id)); "+
		"INSERT INTO nulls (id, d, tz, r, m) VALUES (1, NULL, NULL, NULL, MAP[]), (2, NULL, NULL, STRUCT(NULL), MAP[])").wantExit(t, 0)
	r := sqlCLI(t, s, "", "-c", "SELECT * FROM nulls ORDER BY id", "--format", "json")
	r.wantExit(t, 0)
	want := `{"id":1,"d":null,"tz":null,"r":null,"m":{}}` + "\n" + `{"id":2,"d":null,"tz":null,"r":{"x":null},"m":{}}` + "\n"
	if r.stdout != want {
		t.Errorf("osmia sql wrote\n%s\nwant\n%s", r.stdout, want)
	}
	r = sqlCLI(t, s, "", "-c", "SELECT * FROM nulls WHERE id = 3", "--format", "json")
	r.wantExit(t, 0)
	if strings.TrimSpace(r.stdout) != "" {
		t.Errorf("a result with no rows wrote %q", r.stdout)
	}
}

// --format json writes a number with all its digits, as its text form: a
// DECIMAL of 38 digits and the largest UINT64 come out exact.
func TestSQLWritesEachDigitOfANumberAsJSON(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", "CREATE TABLE big (id INT64, d DECIMAL(38, 10), u UINT64, PRIMARY KEY (id)); "+
		"INSERT INTO big (id, d, u) VALUES (-9223372036854775808, -9999999999999999999999999999.9999999999, 18446744073709551615)").wantExit(t, 0)
	r := sqlCLI(t, s, "", "-c", "SELECT id, d, u, CAST(d AS STRING) AS d_text FROM big", "--format", "json")
	r.wantExit(t, 0)
	want := `{"id":-9223372036854775808,"d":-9999999999999999999999999999.9999999999,"u":18446744073709551615,` +
		`"d_text":"-9999999999999999999999999999.9999999999"}` + "\n"
	if r.stdout != want {
		t.Errorf("osmia sql wrote\n%s\nwant\n%s", r.stdout, want)
	}
}

// osmia sql --format table renders direct byte_size definition-view columns in
// exact binary units while keeping computed expressions, *_stats.size_bytes,
// and --format json as exact UINT64 integers.
func TestSQLCLIFormatsByteSizeSettingsInTableOnly(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createTKString+"; CREATE STREAM ev (ws tk_string, type STRING) TENANT KEY (ws) WITH (max_size = '64 MiB', max_size_per_tenant = '1536 KiB')").wantExit(t, 0)

	// Wildcard SELECT * header and formatted byte-size values in table mode.
	star := sqlCLI(t, s, "", "--format", "table", "-c", "SELECT * FROM system.streams")
	star.wantExit(t, 0)
	lines := strings.Split(star.stdout, "\n")
	if len(lines) < 3 {
		t.Fatalf("SELECT * FROM system.streams table output too short:\n%s", star.stdout)
	}
	headerParts := strings.Split(lines[0], "|")
	wantCols := systemviews.Streams.Columns()
	if len(headerParts) != len(wantCols) {
		t.Fatalf("header has %d columns (%q), want %d", len(headerParts), lines[0], len(wantCols))
	}
	for i, c := range wantCols {
		if got := strings.TrimSpace(headerParts[i]); got != c.Name() {
			t.Errorf("header col %d = %q, want %q", i, got, c.Name())
		}
	}
	if !strings.Contains(lines[2], "64MiB") || !strings.Contains(lines[2], "1536KiB") {
		t.Errorf("SELECT * FROM system.streams row = %q, want 64MiB and 1536KiB", lines[2])
	}

	// Computed expression stays raw integer while direct aliased column formats.
	expr := sqlCLI(t, s, "", "--format", "table", "-c", "SELECT max_bytes AS mb, max_bytes / 2 AS half FROM system.streams")
	expr.wantExit(t, 0)
	if !strings.Contains(expr.stdout, "64MiB") || !strings.Contains(expr.stdout, "33554432") || strings.Contains(expr.stdout, "32MiB") {
		t.Errorf("table output for direct + computed:\n%s", expr.stdout)
	}

	// *_stats.size_bytes stays raw integer in table mode.
	stats := sqlCLI(t, s, "", "--format", "table", "-c", "SELECT size_bytes FROM system.stream_stats")
	stats.wantExit(t, 0)
	if strings.Contains(stats.stdout, "0B") || !strings.Contains(stats.stdout, "\n0\n") {
		t.Errorf("table output for stream_stats.size_bytes:\n%s", stats.stdout)
	}

	// --format json keeps exact integer UINT64 values.
	js := sqlCLI(t, s, "", "--format", "json", "-c", "SELECT max_bytes, max_bytes_per_tenant FROM system.streams")
	js.wantExit(t, 0)
	if want := "{\"max_bytes\":67108864,\"max_bytes_per_tenant\":1572864}\n"; js.stdout != want {
		t.Errorf("json output = %q, want %q", js.stdout, want)
	}
}
