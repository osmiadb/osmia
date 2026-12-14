package ddlsettings

import (
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// settingsOf parses the statement sql, a CREATE or an ALTER of a Stream or
// of a Consumer, and returns its kind and its settings.
func settingsOf(t *testing.T, sql string) (Op, []*syntax.Setting) {
	t.Helper()
	parsed, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	switch s := parsed.Statement.(type) {
	case *syntax.CreateStream:
		return Create, s.Settings
	case *syntax.AlterStream:
		return Alter, s.Settings
	case *syntax.CreateQueue:
		return Create, s.Settings
	case *syntax.AlterQueue:
		return Alter, s.Settings
	case *syntax.CreateConsumer:
		return Create, s.Settings
	case *syntax.AlterConsumer:
		return Alter, s.Settings
	}
	t.Fatalf("Parse(%q) is a %T", sql, parsed.Statement)
	return 0, nil
}

// check checks the settings of the statement sql with the schema.
func check(t *testing.T, schema *Schema, sql string) (map[string]Value, error) {
	t.Helper()
	op, list := settingsOf(t, sql)
	return schema.Check(op, list)
}

// metadata returns the reason and the metadata that the server sends for
// err.
func metadata(t *testing.T, err error) (string, map[string]string) {
	t.Helper()
	var e *dberr.Error
	if !errors.As(err, &e) {
		t.Fatalf("the error %v is not a *dberr.Error", err)
	}
	m, uerr := connectproto.UnmarshalErrorDetail(e.Wire("trace").Details()[0])
	if uerr != nil {
		t.Fatal(uerr)
	}
	info := m.(*errdetails.ErrorInfo)
	return info.GetReason(), info.GetMetadata()
}

func TestStreamDefaults(t *testing.T) {
	got, err := check(t, &Stream, "CREATE STREAM s")
	if err != nil {
		t.Fatal(err)
	}
	for name, v := range map[string]Value{
		"max_age":             {Null: true},
		"max_size":            {Null: true},
		"max_size_per_tenant": {Null: true},
		"on_full":             {Enum: "REJECT"},
	} {
		if got[name] != v {
			t.Errorf("%s = %+v, want %+v", name, got[name], v)
		}
	}
	if len(got) != 4 {
		t.Errorf("CREATE STREAM s has %d settings, want 4", len(got))
	}
	got, err = check(t, &UntypedStream, "CREATE STREAM s")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Value{
		"retention":           {Enum: "LIMITS"},
		"max_age":             {Null: true},
		"max_size":            {Null: true},
		"max_size_per_tenant": {Null: true},
		"on_full":             {Enum: "REJECT"},
	}
	if len(got) != len(want) {
		t.Errorf("CREATE STREAM s has %d settings, want %d", len(got), len(want))
	}
	for name, v := range want {
		if got[name] != v {
			t.Errorf("%s = %+v, want %+v", name, got[name], v)
		}
	}
}

func TestStreamSettings(t *testing.T) {
	sevenDays, _ := timeval.IntervalFromMicros(7 * 86_400_000_000)
	got, err := check(t, &UntypedStream, `CREATE STREAM s (retention = 'WORKQUEUE', MAX_AGE = '7 days', "max_size" = '10 GiB', max_size_per_tenant = '1.5 MiB', on_full = 'DROP_OLDEST')`)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Value{
		"retention":           {Enum: "WORKQUEUE"},
		"max_age":             {Interval: sevenDays},
		"max_size":            {Size: 10 << 30},
		"max_size_per_tenant": {Size: 3 << 19},
		"on_full":             {Enum: "DROP_OLDEST"},
	}
	for name, v := range want {
		if got[name] != v {
			t.Errorf("%s = %+v, want %+v", name, got[name], v)
		}
	}
	// ALTER returns only the settings that it changes.
	got, err = check(t, &Stream, "ALTER STREAM s SET (max_age = NULL, on_full = 'REJECT')")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got["max_age"] != (Value{Null: true}) || got["on_full"] != (Value{Enum: "REJECT"}) {
		t.Errorf("ALTER STREAM = %+v, want max_age NULL and on_full REJECT", got)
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

// WITH (...) of CREATE STREAM takes no retention, and a Stream without
// TENANT KEY takes no max_size_per_tenant but NULL.
func TestTypedStreamSettings(t *testing.T) {
	checkFailures(t, &Stream, []failure{
		{"CREATE STREAM s WITH (retention = 'LIMITS')", "INVALID_REQUEST", ""},
		{"ALTER STREAM s SET (retention = 'WORKQUEUE')", "INVALID_REQUEST", ""},
	})
	for _, c := range []struct {
		sql    string
		tenant bool
		ok     bool
	}{
		{"CREATE STREAM s WITH (max_size_per_tenant = '1 MiB')", false, false},
		{"CREATE STREAM s WITH (max_size_per_tenant = NULL)", false, true},
		{"CREATE STREAM s WITH (max_size_per_tenant = '1 MiB')", true, true},
		{"ALTER STREAM s SET (max_size_per_tenant = '2 MiB')", false, false},
		{"ALTER STREAM s SET (max_size = '2 MiB')", false, true},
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
	checkFailures(t, &UntypedStream, []failure{
		// The settings of the statement.
		{"CREATE STREAM s (max_ages = '7 days')", "INVALID_REQUEST", ""},
		{`CREATE STREAM s ("MAX_AGE" = '7 days')`, "INVALID_REQUEST", ""},
		{"CREATE STREAM s (max_age = '7 days', max_age = '8 days')", "INVALID_REQUEST", ""},
		{"CREATE STREAM s (max_age = '7 days', Max_Age = NULL)", "INVALID_REQUEST", ""},
		{"ALTER STREAM s SET (retention = 'LIMITS')", "INVALID_REQUEST", ""},
		{"ALTER STREAM s SET (max_size = NULL, max_size = NULL)", "INVALID_REQUEST", ""},

		// A value that is not a literal.
		{"CREATE STREAM s (max_age = $p1)", "INVALID_REQUEST", ""},
		{"CREATE STREAM s (max_age = '7 ' || 'days')", "INVALID_REQUEST", ""},
		{"CREATE STREAM s (max_age = secret)", "INVALID_REQUEST", ""},
		{"CREATE STREAM s (max_age = lower('7 DAYS'))", "INVALID_REQUEST", ""},
		{"CREATE STREAM s (max_age = -NULL)", "INVALID_REQUEST", ""},

		// NULL for a setting that does not take it.
		{"CREATE STREAM s (retention = NULL)", "INVALID_REQUEST", ""},
		{"ALTER STREAM s SET (on_full = NULL)", "INVALID_REQUEST", ""},

		// A literal of the wrong kind.
		{"CREATE STREAM s (max_age = 5)", "TYPE_MISMATCH", "5"},
		{"CREATE STREAM s (max_age = INTERVAL '7 days')", "TYPE_MISMATCH", "INTERVAL"},
		{"CREATE STREAM s (max_age = -'7 days')", "TYPE_MISMATCH", "-"},
		{"CREATE STREAM s (max_size = 1048576)", "TYPE_MISMATCH", "1048576"},
		{"CREATE STREAM s (max_size = X'00')", "TYPE_MISMATCH", "X'00'"},
		{"CREATE STREAM s (retention = TRUE)", "TYPE_MISMATCH", "TRUE"},
		{"CREATE STREAM s (on_full = 1.5)", "TYPE_MISMATCH", "1.5"},

		// Enums.
		{"CREATE STREAM s (retention = 'limits')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (retention = 'secret')", "INVALID_VALUE", ""},
		{"ALTER STREAM s SET (on_full = 'DROP')", "INVALID_VALUE", ""},

		// Intervals.
		{"CREATE STREAM s (max_age = '999 milliseconds')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_age = '0 seconds')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_age = '-1 day')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_age = '7 Days')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_age = 'secret')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_age = '')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_age = '99999999999 days')", "VALUE_OUT_OF_RANGE", ""},

		// Sizes.
		{"CREATE STREAM s (max_size = '1023 KiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '0.5 MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '0 B')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size_per_tenant = '1048575 B')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '-1 MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '1 mib')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '1 MIB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '1 MB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '1MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '1  MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = ' 1 MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '1 MiB ')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '1. MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '.5 GiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '1e3 MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '+1 MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '1,5 MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '1048576.5 B')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '1.0000001 MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '16777216 TiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '18446744073709551616 B')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '999999999999999999999999 GiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = 'secret MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_size = '')", "INVALID_VALUE", ""},
	})
}

// sizes is a schema of one size without bounds.
var sizes = Schema{Object: "test", Settings: []Setting{{Name: "size", Kind: Size, Mutable: true}}}

func TestSizes(t *testing.T) {
	for text, want := range map[string]uint64{
		"0 B":                      0,
		"1 B":                      1,
		"1.5 KiB":                  1536,
		"0.5 KiB":                  512,
		"1.5 MiB":                  1572864,
		"0.25 MiB":                 262144,
		"01.50 MiB":                1572864,
		"1.000000000000000000 GiB": 1 << 30,
		"0.0009765625 KiB":         1,
		"0.0000000000009094947017729282379150390625 TiB": 1,
		"10 GiB":                              10 << 30,
		"100 MiB":                             100 << 20,
		"16777215 TiB":                        16777215 << 40,
		"18446744073709551615 B":              1<<64 - 1,
		"0000000000000000000000000000001 TiB": 1 << 40,
		"17179869183.999999999068677425384521484375 GiB": 1<<64 - 1,
	} {
		got, err := check(t, &sizes, "CREATE STREAM s (size = '"+text+"')")
		if err != nil || got["size"] != (Value{Size: want}) {
			t.Errorf("'%s' = %+v, %v; want %d bytes", text, got["size"], err, want)
		}
	}
	checkFailures(t, &sizes, []failure{
		{"CREATE STREAM s (size = '1.5 B')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (size = '0.1 KiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (size = '0.00000000000045474735088646411895751953125 TiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (size = '17179869184 GiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (size = '16777215.9999999999999 TiB')", "INVALID_VALUE", ""},
	})
}

func TestIntegersAndTimestamps(t *testing.T) {
	schema := Schema{Object: "test", Settings: []Setting{
		{Name: "max_deliver", Kind: Integer, Mutable: true, Min: 1, Max: 1000, Default: Value{Int: 5}},
		{Name: "floor", Kind: Integer, Mutable: true, Min: -5, Default: Value{Int: 1}},
		{Name: "ack_wait", Kind: Interval, Mutable: true, Min: 1_000_000, Max: 3_600_000_000, Default: Value{Null: true}},
		{Name: "start_at", Kind: Timestamp, Nullable: true, Mutable: true, Default: Value{Null: true}},
	}}
	got, err := check(t, &schema, "CREATE STREAM s (max_deliver = 1000, floor = -5, ack_wait = '1 hour', start_at = '2026-01-15T09:00:00+09:00')")
	if err != nil {
		t.Fatal(err)
	}
	start, _ := timeval.ParseTimestamp("2026-01-15T00:00:00Z")
	hour, _ := timeval.IntervalFromMicros(3_600_000_000)
	if got["max_deliver"].Int != 1000 || got["floor"].Int != -5 || got["ack_wait"].Interval != hour || got["start_at"].Timestamp != start {
		t.Errorf("the settings = %+v", got)
	}
	got, err = check(t, &schema, "CREATE STREAM s (max_deliver = 1, floor = 9223372036854775807)")
	if err != nil || got["max_deliver"].Int != 1 || got["floor"].Int != 1<<63-1 {
		t.Errorf("the settings = %+v, %v", got, err)
	}
	checkFailures(t, &schema, []failure{
		{"CREATE STREAM s (max_deliver = 0)", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_deliver = 1001)", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_deliver = -1)", "INVALID_VALUE", ""},
		{"CREATE STREAM s (floor = -6)", "INVALID_VALUE", ""},
		{"CREATE STREAM s (floor = 9223372036854775808)", "INVALID_VALUE", ""},
		{"CREATE STREAM s (floor = 99999999999999999999)", "INVALID_VALUE", ""},
		{"CREATE STREAM s (max_deliver = '5')", "TYPE_MISMATCH", "'5'"},
		{"CREATE STREAM s (max_deliver = 5.0)", "TYPE_MISMATCH", "5.0"},
		{"CREATE STREAM s (max_deliver = 5e0)", "TYPE_MISMATCH", "5e0"},
		{"CREATE STREAM s (max_deliver = NULL)", "INVALID_REQUEST", ""},
		{"CREATE STREAM s (ack_wait = '999 milliseconds')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (ack_wait = '61 minutes')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (start_at = '2026-01-15T09:00:00')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (start_at = 'secret')", "INVALID_VALUE", ""},
		{"CREATE STREAM s (start_at = TIMESTAMP '2026-01-15T09:00:00Z')", "TYPE_MISMATCH", "TIMESTAMP"},
	})
}
