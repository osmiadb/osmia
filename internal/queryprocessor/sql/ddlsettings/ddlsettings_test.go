package ddlsettings

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// settingsOf parses sql and returns its op, settings list, and clause form.
func settingsOf(t *testing.T, sql string) (Op, []*syntax.Setting, syntax.SettingsForm) {
	t.Helper()
	parsed, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	switch s := parsed.Statement.(type) {
	case *syntax.CreateTable:
		return Create, s.Settings, s.SettingsForm
	case *syntax.AlterTable:
		return Alter, s.Settings, s.SettingsForm
	case *syntax.CreateStream:
		return Create, s.Settings, s.SettingsForm
	case *syntax.AlterStream:
		return Alter, s.Settings, s.SettingsForm
	case *syntax.CreateQueue:
		return Create, s.Settings, s.SettingsForm
	case *syntax.AlterQueue:
		return Alter, s.Settings, s.SettingsForm
	case *syntax.CreateConsumer:
		return Create, s.Settings, s.SettingsForm
	case *syntax.AlterConsumer:
		return Alter, s.Settings, s.SettingsForm
	}
	t.Fatalf("Parse(%q) is a %T", sql, parsed.Statement)
	return 0, nil, syntax.SettingsClauseNone
}

// check checks the settings of the statement sql with the schema.
func check(t *testing.T, schema *Schema, sql string) (map[string]Value, error) {
	t.Helper()
	op, list, form := settingsOf(t, sql)
	return schema.Check(op, list, form)
}

// metadata returns the reason and the metadata that the server sends for err.
func metadata(t *testing.T, err error) (string, map[string]string) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("the error %v is not a *dberr.Error", err)
	}
	m, uerr := connectproto.UnmarshalErrorDetail(e.Wire("trace").Details()[0])
	if uerr != nil {
		t.Fatal(uerr)
	}
	info := m.(*errdetails.ErrorInfo)
	return info.GetReason(), info.GetMetadata()
}

// TestSchemasMatchSystemViewsSettings verifies that every Schema slice carries
// exactly as many entries as the generated systemviews.<View>Settings struct.
func TestSchemasMatchSystemViewsSettings(t *testing.T) {
	for _, tc := range []struct {
		schema *Schema
		fields int
	}{
		{&Table, reflect.TypeFor[systemviews.TablesSettings[Setting]]().NumField()},
		{&Stream, reflect.TypeFor[systemviews.StreamsSettings[Setting]]().NumField()},
		{&Queue, reflect.TypeFor[systemviews.QueuesSettings[Setting]]().NumField()},
		{&Consumer, reflect.TypeFor[systemviews.ConsumersSettings[Setting]]().NumField()},
		{&Schedule, reflect.TypeFor[systemviews.SchedulesSettings[Setting]]().NumField()},
		{&Token, reflect.TypeFor[systemviews.TokensSettings[Setting]]().NumField()},
		{&TokenIssuer, reflect.TypeFor[systemviews.TokenIssuersSettings[Setting]]().NumField()},
	} {
		if len(tc.schema.Settings) != tc.fields {
			t.Errorf("%s schema has %d settings, want %d from systemviews", tc.schema.Object, len(tc.schema.Settings), tc.fields)
		}
	}
}

func TestStreamDefaults(t *testing.T) {
	got, err := check(t, &Stream, "CREATE STREAM s")
	if err != nil {
		t.Fatal(err)
	}
	for name, v := range map[string]Value{
		"max_age":              {Null: true},
		"max_bytes":            {Null: true},
		"max_bytes_per_tenant": {Null: true},
		"on_full":              {Enum: "REJECT"},
	} {
		if !got[name].Equal(v) {
			t.Errorf("%s = %+v, want %+v", name, got[name], v)
		}
	}
	if len(got) != 4 {
		t.Errorf("CREATE STREAM s has %d settings, want 4", len(got))
	}
}

func TestStreamSettings(t *testing.T) {
	sevenDays, _ := timeval.IntervalFromMicros(7 * 86_400_000_000)
	got, err := check(t, &Stream, `CREATE STREAM s SET MAX_AGE = 7d, "max_bytes" = 10GiB, max_bytes_per_tenant = 1.5MiB, on_full = 'DROP_OLDEST'`)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Value{
		"max_age":              {Interval: sevenDays},
		"max_bytes":            {Size: 10 << 30},
		"max_bytes_per_tenant": {Size: 3 << 19},
		"on_full":              {Enum: "DROP_OLDEST"},
	}
	for name, v := range want {
		if !got[name].Equal(v) {
			t.Errorf("%s = %+v, want %+v", name, got[name], v)
		}
	}
	got, err = check(t, &Stream, "ALTER STREAM s SET max_age = NULL, on_full = 'REJECT'")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || !got["max_age"].Equal(Value{Null: true}) || !got["on_full"].Equal(Value{Enum: "REJECT"}) {
		t.Errorf("ALTER STREAM = %+v, want max_age NULL and on_full REJECT", got)
	}
}

func TestTableSettings(t *testing.T) {
	for _, sql := range []string{
		"CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET ttl = at + 1d",
		`CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET "ttl" = at`,
		"CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET ttl = NULL",
		"ALTER TABLE t SET TTL = at + 1d",
		"ALTER TABLE t SET ttl = NULL",
	} {
		op, list, form := settingsOf(t, sql)
		if _, err := CheckTable(op, list, form); err != nil {
			t.Errorf("CheckTable(%q): %v", sql, err)
		}
	}
	for _, sql := range []string{
		`CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET "TTL" = at`,
		"CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET ttl = at, ttl = at",
		"CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET scope = 'TENANT'",
		"CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET created_at = NOW()",
		"CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET max_bytes = 1MiB",
		`ALTER TABLE t SET "TTL" = at`,
		"ALTER TABLE t SET ttl = at, ttl = at",
		"ALTER TABLE t SET unknown = 1",
	} {
		op, list, form := settingsOf(t, sql)
		_, err := CheckTable(op, list, form)
		wantReason(t, sql, err, reasons.InvalidRequest)
	}
	if _, err := CheckTable(Create, nil, syntax.SettingsClauseLegacyParen); reasonOfErr(err) != reasons.InvalidRequest {
		t.Errorf("CheckTable with SettingsClauseLegacyParen = %v, want INVALID_REQUEST", err)
	}
}

// failure is a statement whose settings fail with the reason. at, when it
// is not "", is the text at the sqlOffset of the error.
type failure struct {
	sql, reason, at string
}

func checkFailures(t *testing.T, schema *Schema, tests []failure) {
	t.Helper()
	for _, tt := range tests {
		got, err := check(t, schema, tt.sql)
		if err == nil {
			t.Errorf("%s = %+v, want %s", tt.sql, got, tt.reason)
			continue
		}
		reason, md := metadata(t, err)
		want := map[string]string{}
		if tt.at != "" {
			want["sqlOffset"] = itoa(strings.Index(tt.sql, tt.at))
		}
		if reason != tt.reason || len(md) != len(want) || md["sqlOffset"] != want["sqlOffset"] {
			t.Errorf("%s failed with %s %v: %v; want %s %v", tt.sql, reason, md, err, tt.reason, want)
		}
		if strings.Contains(err.Error(), "secret") {
			t.Errorf("%s failed with the message %q, which holds the text of the value", tt.sql, err.Error())
		}
	}
}

func itoa(n int) string {
	var b []byte
	for {
		b = append([]byte{byte('0' + n%10)}, b...)
		if n /= 10; n == 0 {
			return string(b)
		}
	}
}

func reasonOfErr(err error) reasons.Error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Reason()
	}
	return reasons.Error{}
}

func TestTypedStreamSettings(t *testing.T) {
	checkFailures(t, &Stream, []failure{
		{"CREATE STREAM s SET retention = 'LIMITS'", "INVALID_REQUEST", ""},
		{"ALTER STREAM s SET retention = 'WORKQUEUE'", "INVALID_REQUEST", ""},
	})
	for _, c := range []struct {
		sql    string
		tenant bool
		ok     bool
	}{
		{"CREATE STREAM s SET max_bytes_per_tenant = 1MiB", false, false},
		{"CREATE STREAM s SET max_bytes_per_tenant = NULL", false, true},
		{"CREATE STREAM s SET max_bytes_per_tenant = 1MiB", true, true},
		{"ALTER STREAM s SET max_bytes_per_tenant = 2MiB", false, false},
		{"ALTER STREAM s SET max_bytes = 2MiB", false, true},
	} {
		values, err := check(t, &Stream, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		err = CheckPerTenant("stream", values, c.tenant)
		if c.ok && err != nil {
			t.Errorf("%s with TENANT KEY %t: %v", c.sql, c.tenant, err)
		}
		if !c.ok {
			wantReason(t, c.sql, err, reasons.InvalidRequest)
		}
	}
}

func TestStreamSettingErrors(t *testing.T) {
	checkFailures(t, &Stream, []failure{
		// Setting names, legacy aliases rejected in SET, read-only columns, duplicates, quoted case.
		{"CREATE STREAM s SET max_ages = 7d", "INVALID_REQUEST", ""},
		{"CREATE STREAM s SET max_size = 10MiB", "INVALID_REQUEST", ""},
		{"CREATE STREAM s SET max_size_per_tenant = 10MiB", "INVALID_REQUEST", ""},
		{"CREATE STREAM s SET scope = 'TENANT'", "INVALID_REQUEST", ""},
		{"CREATE STREAM s SET created_at = NOW()", "INVALID_REQUEST", ""},
		{`CREATE STREAM s SET "MAX_AGE" = 7d`, "INVALID_REQUEST", ""},
		{"CREATE STREAM s SET max_age = 7d, max_age = 8d", "INVALID_REQUEST", ""},
		{"CREATE STREAM s SET max_age = 7d, Max_Age = NULL", "INVALID_REQUEST", ""},
		{"ALTER STREAM s SET max_bytes = NULL, max_bytes = NULL", "INVALID_REQUEST", ""},

		// Non-ASCII characters do not fold to ASCII setting names.
		{"CREATE STREAM s SET max_\u212aytes = 1MiB", "INVALID_REQUEST", ""},
		{"CREATE STREAM s SET max_byte\u017f = 1MiB", "INVALID_REQUEST", ""},

		// Values that are not literals.
		{"CREATE STREAM s SET max_age = $p1", "INVALID_REQUEST", ""},
		{"CREATE STREAM s SET max_age = '7 ' || 'days'", "INVALID_REQUEST", ""},
		{"CREATE STREAM s SET max_age = secret", "INVALID_REQUEST", ""},
		{"CREATE STREAM s SET max_age = lower('7 DAYS')", "INVALID_REQUEST", ""},
		{"CREATE STREAM s SET max_age = -NULL", "INVALID_REQUEST", ""},

		// NULL for non-nullable Stream setting fails with INVALID_REQUEST.
		{"ALTER STREAM s SET on_full = NULL", "INVALID_REQUEST", ""},

		// Wrong literal kinds (including quoted strings rejected in SET and bare integers for bytes).
		{"CREATE STREAM s SET max_age = 5", "TYPE_MISMATCH", "5"},
		{"CREATE STREAM s SET max_age = '7 days'", "TYPE_MISMATCH", "'7 days'"},
		{"CREATE STREAM s SET max_age = '7d'", "TYPE_MISMATCH", "'7d'"},
		{"CREATE STREAM s SET max_age = INTERVAL '7 days'", "TYPE_MISMATCH", "INTERVAL"},
		{"CREATE STREAM s SET max_bytes = 1048576", "TYPE_MISMATCH", "1048576"},
		{"CREATE STREAM s SET max_bytes = 1048576.0", "TYPE_MISMATCH", "1048576.0"},
		{"CREATE STREAM s SET max_bytes = 1e6", "TYPE_MISMATCH", "1e6"},
		{"CREATE STREAM s SET max_bytes = '64MiB'", "TYPE_MISMATCH", "'64MiB'"},
		{"CREATE STREAM s SET max_bytes = '64 MiB'", "TYPE_MISMATCH", "'64 MiB'"},
		{"CREATE STREAM s SET max_bytes = -1MiB", "TYPE_MISMATCH", "-"},
		{"CREATE STREAM s SET max_bytes = X'00'", "TYPE_MISMATCH", "X'00'"},
		{"CREATE STREAM s SET on_full = 1.5", "TYPE_MISMATCH", "1.5"},

		// Enums.
		{"ALTER STREAM s SET on_full = 'DROP'", "INVALID_VALUE", ""},

		// Intervals.
		{"CREATE STREAM s SET max_age = 999ms", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET max_age = 0s", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET max_age = -7d", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET max_age = 99999999999d", "VALUE_OUT_OF_RANGE", ""},
		{"CREATE STREAM s SET max_age = -99999999999d", "VALUE_OUT_OF_RANGE", ""},

		// Sizes.
		{"CREATE STREAM s SET max_bytes = 1023KiB", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET max_bytes = 0.5MiB", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET max_bytes = 0B", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET max_bytes_per_tenant = 1048575B", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET max_bytes = 1.0000001MiB", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET max_bytes = 16777216TiB", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET max_bytes = 18446744073709551616B", "INVALID_VALUE", ""},
	})

	// Non-empty list with SettingsClauseNone fails with INTERNAL.
	_, list, _ := settingsOf(t, "CREATE STREAM s SET max_age = 1d")
	if _, err := Stream.Check(Create, list, syntax.SettingsClauseNone); reasonOfErr(err) != reasons.Internal {
		t.Errorf("SettingsClauseNone with non-empty list = %v, want INTERNAL", err)
	}
}

var sizes = Schema{Object: "test", Settings: []Setting{{Name: "size", Kind: ByteSize, Mutable: true}}}

func TestSizes(t *testing.T) {
	for text, want := range map[string]uint64{
		"0B":                      0,
		"1B":                      1,
		"1.5KiB":                  1536,
		"0.5KiB":                  512,
		"1.5MiB":                  1572864,
		"0.25MiB":                 262144,
		"01.50MiB":                1572864,
		"1.000000000000000000GiB": 1 << 30,
		"0.0009765625KiB":         1,
		"0.0000000000009094947017729282379150390625TiB": 1,
		"10GiB":                              10 << 30,
		"100MiB":                             100 << 20,
		"16777215TiB":                        16777215 << 40,
		"18446744073709551615B":              1<<64 - 1,
		"0000000000000000000000000000001TiB": 1 << 40,
		"17179869183.999999999068677425384521484375GiB": 1<<64 - 1,
	} {
		got, err := check(t, &sizes, "CREATE STREAM s SET size = "+text)
		if err != nil || !got["size"].Equal(Value{Size: want}) {
			t.Errorf("%s = %+v, %v; want %d bytes", text, got["size"], err, want)
		}
	}
	checkFailures(t, &sizes, []failure{
		{"CREATE STREAM s SET size = 1.5B", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET size = 0.1KiB", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET size = 0.00000000000045474735088646411895751953125TiB", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET size = 17179869184GiB", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET size = 16777215.9999999999999TiB", "INVALID_VALUE", ""},
	})
}

func TestIntegersAndTimestamps(t *testing.T) {
	schema := Schema{Object: "test", Settings: []Setting{
		{Name: "max_deliver", Kind: Uint64Count, Mutable: true, Min: 1, Max: 1000, Default: Value{Int: 5}},
		{Name: "floor", Kind: Uint64Count, Mutable: true, Min: -5, Default: Value{Int: 1}},
		{Name: "ack_wait", Kind: Interval, Mutable: true, Min: 1_000_000, Max: 3_600_000_000, Default: Value{Null: true}},
		{Name: "start_at", Kind: Timestamp, Nullable: true, Mutable: true, Default: Value{Null: true}},
	}}
	got, err := check(t, &schema, "CREATE STREAM s SET max_deliver = 1000, floor = -5, ack_wait = 1h, start_at = TIMESTAMP '2026-01-15T09:00:00+09:00'")
	if err != nil {
		t.Fatal(err)
	}
	start, _ := timeval.ParseTimestamp("2026-01-15T00:00:00Z")
	hour, _ := timeval.IntervalFromMicros(3_600_000_000)
	if got["max_deliver"].Int != 1000 || got["floor"].Int != -5 || got["ack_wait"].Interval != hour || got["start_at"].Timestamp != start {
		t.Errorf("the settings = %+v", got)
	}
	got, err = check(t, &schema, "CREATE STREAM s SET max_deliver = 1, floor = 9223372036854775807, start_at = '2026-01-15T09:00:00+09:00'")
	if err != nil || got["max_deliver"].Int != 1 || got["floor"].Int != 1<<63-1 || got["start_at"].Timestamp != start {
		t.Errorf("the settings = %+v, %v", got, err)
	}
	checkFailures(t, &schema, []failure{
		{"CREATE STREAM s SET max_deliver = 0", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET max_deliver = 1001", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET max_deliver = -1", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET floor = -6", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET floor = 9223372036854775808", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET floor = 99999999999999999999", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET max_deliver = '5'", "TYPE_MISMATCH", "'5'"},
		{"CREATE STREAM s SET max_deliver = 1KiB", "TYPE_MISMATCH", "1KiB"},
		{"CREATE STREAM s SET max_deliver = 5.0", "TYPE_MISMATCH", "5.0"},
		{"CREATE STREAM s SET max_deliver = 5e0", "TYPE_MISMATCH", "5e0"},
		{"CREATE STREAM s SET max_deliver = NULL", "INVALID_REQUEST", ""},
		{"CREATE STREAM s SET ack_wait = 999ms", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET ack_wait = 61m", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET start_at = '2026-01-15T09:00:00'", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET start_at = 'secret'", "INVALID_VALUE", ""},
		{"CREATE STREAM s SET start_at = DATE '2026-01-15'", "TYPE_MISMATCH", "DATE"},
		{"CREATE STREAM s SET start_at = TIMESTAMP 'secret'", "INVALID_VALUE", ""},
	})
}

func TestFormatMicrosMsgCanonicalUnits(t *testing.T) {
	for _, tc := range []struct {
		micros int64
		want   string
	}{
		{0, "0s"},
		{1, "1us"},
		{-1, "-1us"},
		{1_500_000, "1s500ms"},
		{-90 * 60 * 1_000_000, "-1h30m"},
		{(86_400 + 2*3_600 + 30) * 1_000_000, "1d2h30s"},
		{315_576_000_000*1_000_000 - 1, "3652499d23h59m59s999ms999us"},
	} {
		if got := formatMicrosMsg(tc.micros).String(); got != tc.want {
			t.Errorf("formatMicrosMsg(%d) = %q, want %q", tc.micros, got, tc.want)
		}
	}
}
