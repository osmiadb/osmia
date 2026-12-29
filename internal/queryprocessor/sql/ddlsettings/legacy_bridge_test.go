package ddlsettings

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

func TestLegacyParenAliasesAndQuotedValues(t *testing.T) {
	sevenDays, _ := timeval.IntervalFromMicros(7 * 86_400_000_000)

	// Stream legacy aliases and quoted duration/size strings.
	got, err := check(t, &Stream, `CREATE STREAM s WITH (MAX_AGE = '7 days', "max_size" = '10 GiB', max_size_per_tenant = '1.5 MiB', on_full = 'DROP_OLDEST')`)
	if err != nil {
		t.Fatalf("legacy stream: %v", err)
	}
	wantStream := map[string]Value{
		"max_age":              {Interval: sevenDays},
		"max_bytes":            {Size: 10 << 30},
		"max_bytes_per_tenant": {Size: 3 << 19},
		"on_full":              {Enum: "DROP_OLDEST"},
	}
	for name, v := range wantStream {
		if !got[name].Equal(v) {
			t.Errorf("stream[%s] = %+v, want %+v", name, got[name], v)
		}
	}

	// Queue legacy aliases map to unified names.
	op, list, form := settingsOf(t, "ALTER QUEUE q SET (max_size = '2 MiB', max_inflight_per_tenant = 4, dead_letter_max_size_per_tenant = '1 MiB', completed_max_size = '8 MiB')")
	got, err = CheckQueue(op, list, form, true)
	if err != nil {
		t.Fatalf("legacy queue: %v", err)
	}
	for name, want := range map[string]uint64{
		"max_bytes":                        2 << 20,
		"dead_letter_max_bytes_per_tenant": 1 << 20,
		"completed_max_bytes":              8 << 20,
	} {
		if got[name].Size != want {
			t.Errorf("queue[%s].Size = %d, want %d", name, got[name].Size, want)
		}
	}
	if got["max_delivering_per_tenant"].Int != 4 {
		t.Errorf("queue[max_delivering_per_tenant].Int = %d, want 4", got["max_delivering_per_tenant"].Int)
	}

	// Consumer legacy aliases map to unified names.
	op, list, form = settingsOf(t, "ALTER CONSUMER c SET (max_inflight = 8, dead_letter_max_size = '4 MiB', completed_max_size = '16 MiB')")
	got, err = CheckConsumer(op, list, form, false)
	if err != nil {
		t.Fatalf("legacy consumer: %v", err)
	}
	if got["max_delivering"].Int != 8 || got["dead_letter_max_bytes"].Size != 4<<20 || got["completed_max_bytes"].Size != 16<<20 {
		t.Errorf("legacy consumer values = %+v", got)
	}

	// Schedule legacy aliases map to unified names.
	got, err = checkSchedule(t, "ALTER SCHEDULE s SET (max_size = '2 MiB', max_inflight = 3, dead_letter_max_size = '1 MiB', completed_max_size = '4 MiB')")
	if err != nil {
		t.Fatalf("legacy schedule: %v", err)
	}
	if got["max_bytes"].Size != 2<<20 || got["max_delivering"].Int != 3 || got["dead_letter_max_bytes"].Size != 1<<20 || got["completed_max_bytes"].Size != 4<<20 {
		t.Errorf("legacy schedule values = %+v", got)
	}

	// Token and TokenIssuer legacy WITH (...)/SET (...) clauses carry SettingsClauseLegacyParen.
	op, list, form = parseTokenSettings(t, "CREATE TOKEN t WITH (role = 'app', sha256 = '0000000000000000000000000000000000000000000000000000000000000000')")
	if form != syntax.SettingsClauseLegacyParen {
		t.Fatalf("legacy token form = %v, want SettingsClauseLegacyParen", form)
	}
	if _, err := CheckToken(op, list, form); err != nil {
		t.Fatalf("legacy token: %v", err)
	}
	if _, err := checkIssuerSQL(t, "CREATE TOKEN ISSUER c FOR 'https://auth.example.com' WITH (jwks_url = 'https://auth.example.com/jwks', audience = 'a', roles = ARRAY['app'])"); err != nil {
		t.Fatalf("legacy token issuer: %v", err)
	}
	if _, err := checkIssuerSQL(t, "ALTER TOKEN ISSUER c SET (audience = 'b')"); err != nil {
		t.Fatalf("legacy alter token issuer: %v", err)
	}
}

func TestLegacyParenRestrictions(t *testing.T) {
	checkFailures(t, &Stream, []failure{
		// Bare integers for byte limits remain rejected with TYPE_MISMATCH in legacy form.
		{"CREATE STREAM s WITH (max_size = 1048576)", "TYPE_MISMATCH", "1048576"},
		{"CREATE STREAM s WITH (max_size = 1048576.0)", "TYPE_MISMATCH", "1048576.0"},
		{"CREATE STREAM s WITH (max_size = 1e6)", "TYPE_MISMATCH", "1e6"},
		{"CREATE STREAM s WITH (max_bytes = 1048576)", "TYPE_MISMATCH", "1048576"},
		// Quoted size strings are allowed only on legacy alias names, not on new names.
		{"CREATE STREAM s WITH (max_bytes = '10 MiB')", "TYPE_MISMATCH", "'10 MiB'"},
		// Typed INTERVAL literal remains rejected with TYPE_MISMATCH.
		{"CREATE STREAM s WITH (max_age = INTERVAL '7 days')", "TYPE_MISMATCH", "INTERVAL"},
		// Duplicate alias + unified name is rejected.
		{"CREATE STREAM s WITH (max_size = '1 MiB', max_bytes = 2MiB)", "INVALID_REQUEST", ""},
		// Quoted uppercase legacy alias fails case-sensitive check.
		{`CREATE STREAM s WITH ("MAX_SIZE" = '1 MiB')`, "INVALID_REQUEST", ""},
		// Invalid legacy quoted duration/size forms.
		{"CREATE STREAM s WITH (max_age = '999 milliseconds')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_age = '0 seconds')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_age = '-1 day')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_age = '7 Days')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_age = 'secret')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_age = '')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_age = '99999999999 days')", "VALUE_OUT_OF_RANGE", ""},
		{"CREATE STREAM s WITH (max_age = -'7 days')", "TYPE_MISMATCH", "-"},
		{"CREATE STREAM s WITH (max_size = '1023 KiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '1 mib')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '1 MB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '1MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '1  MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = ' 1 MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '1 MiB ')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '1. MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '.5 GiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '1e3 MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '+1 MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '1,5 MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '1048576.5 B')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '1.0000001 MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '16777216 TiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '18446744073709551616 B')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '999999999999999999999999 GiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = 'secret MiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = -'1 MiB')", "TYPE_MISMATCH", "-"},
	})

	// Legacy paren rejects TIMESTAMP typed literal.
	tsSchema := Schema{Object: "test", Settings: []Setting{
		{Name: "expires_at", Kind: Timestamp, Nullable: true, Mutable: true, Default: Value{Null: true}},
	}}
	checkFailures(t, &tsSchema, []failure{
		{"CREATE STREAM s WITH (expires_at = TIMESTAMP '2026-01-15T09:00:00Z')", "TYPE_MISMATCH", "TIMESTAMP"},
	})

	// Unified ByteSize name in legacy parens must recommend size literal syntax,
	// while legacy size aliases recommend quoted space-separated size syntax.
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{"CREATE STREAM s WITH (max_bytes = '10 MiB')", "the setting max_bytes takes a size literal such as 100MiB"},
		{"ALTER STREAM s SET (max_bytes = '64 MiB')", "the setting max_bytes takes a size literal such as 100MiB"},
		{"CREATE STREAM s WITH (max_bytes = 1048576)", "the setting max_bytes takes a size literal such as 100MiB"},
		{"CREATE STREAM s WITH (max_size = 1048576)", "the setting max_bytes takes a string literal of a size such as '100 MiB'"},
	} {
		_, err := check(t, &Stream, tc.sql)
		if err == nil || reasonOfErr(err) != reasons.TypeMismatch || err.Error() != tc.want {
			t.Errorf("%s = %v (reason=%s), want %q (TYPE_MISMATCH)", tc.sql, err, reasonOfErr(err).Reason(), tc.want)
		}
	}

	// Legacy-form NULL reasons and wrong-unit/quoted integer counts.
	legacyNullCases := []struct {
		name string
		sql  string
		run  func(Op, []*syntax.Setting, syntax.SettingsForm) error
		want reasons.Error
	}{
		{"stream create on_full NULL", "CREATE STREAM s WITH (on_full = NULL)", func(op Op, list []*syntax.Setting, form syntax.SettingsForm) error {
			_, err := Stream.Check(op, list, form)
			return err
		}, reasons.InvalidRequest},
		{"stream alter on_full NULL", "ALTER STREAM s SET (on_full = NULL)", func(op Op, list []*syntax.Setting, form syntax.SettingsForm) error {
			_, err := Stream.Check(op, list, form)
			return err
		}, reasons.InvalidRequest},
		{"queue ack_wait NULL", "ALTER QUEUE q SET (ack_wait = NULL)", func(op Op, list []*syntax.Setting, form syntax.SettingsForm) error {
			_, err := CheckQueue(op, list, form, false)
			return err
		}, reasons.InvalidRequest},
		{"queue completed_max_age NULL", "ALTER QUEUE q SET (completed_max_age = NULL)", func(op Op, list []*syntax.Setting, form syntax.SettingsForm) error {
			_, err := CheckQueue(op, list, form, false)
			return err
		}, reasons.InvalidValue},
		{"queue completed_max_size NULL", "ALTER QUEUE q SET (completed_max_size = NULL)", func(op Op, list []*syntax.Setting, form syntax.SettingsForm) error {
			_, err := CheckQueue(op, list, form, false)
			return err
		}, reasons.InvalidValue},
		{"consumer ack_wait NULL", "ALTER CONSUMER c SET (ack_wait = NULL)", func(op Op, list []*syntax.Setting, form syntax.SettingsForm) error {
			_, err := CheckConsumer(op, list, form, false)
			return err
		}, reasons.InvalidRequest},
		{"consumer completed_max_age NULL", "ALTER CONSUMER c SET (completed_max_age = NULL)", func(op Op, list []*syntax.Setting, form syntax.SettingsForm) error {
			_, err := CheckConsumer(op, list, form, false)
			return err
		}, reasons.InvalidValue},
		{"consumer completed_max_size NULL", "ALTER CONSUMER c SET (completed_max_size = NULL)", func(op Op, list []*syntax.Setting, form syntax.SettingsForm) error {
			_, err := CheckConsumer(op, list, form, false)
			return err
		}, reasons.InvalidValue},
		{"queue max_deliver size literal", "ALTER QUEUE q SET (max_deliver = 1KiB)", func(op Op, list []*syntax.Setting, form syntax.SettingsForm) error {
			_, err := CheckQueue(op, list, form, false)
			return err
		}, reasons.TypeMismatch},
		{"queue max_deliver quoted count", "ALTER QUEUE q SET (max_deliver = '5')", func(op Op, list []*syntax.Setting, form syntax.SettingsForm) error {
			_, err := CheckQueue(op, list, form, false)
			return err
		}, reasons.TypeMismatch},
	}
	for _, tc := range legacyNullCases {
		op, list, form := settingsOf(t, tc.sql)
		if form != syntax.SettingsClauseLegacyParen {
			t.Fatalf("%s: form = %v, want SettingsClauseLegacyParen", tc.name, form)
		}
		if err := tc.run(op, list, form); reasonOfErr(err) != tc.want {
			t.Errorf("%s (%s) = %v, want %s", tc.name, tc.sql, err, tc.want.Reason())
		}
	}

	for _, tc := range []struct {
		sql  string
		want reasons.Error
	}{
		{"CREATE SCHEDULE s WITH (cron = '0 9 * * *', ack_wait = NULL)", reasons.InvalidValue},
		{"ALTER SCHEDULE s SET (ack_wait = NULL)", reasons.InvalidValue},
	} {
		parsed, err := syntax.Parse(tc.sql)
		if err != nil {
			t.Fatalf("Parse(%q): %v", tc.sql, err)
		}
		var (
			op   Op
			list []*syntax.Setting
			form syntax.SettingsForm
		)
		switch s := parsed.Statement.(type) {
		case *syntax.CreateSchedule:
			op, list, form = Create, s.Settings, s.SettingsForm
		case *syntax.AlterSchedule:
			op, list, form = Alter, s.Settings, s.SettingsForm
		}
		if form != syntax.SettingsClauseLegacyParen {
			t.Fatalf("%s: form = %v, want SettingsClauseLegacyParen", tc.sql, form)
		}
		if _, err := CheckSchedule(op, list, form); reasonOfErr(err) != tc.want {
			t.Errorf("%s = %v, want %s", tc.sql, err, tc.want.Reason())
		}
	}

	for _, sql := range []string{
		"ALTER TOKEN t SET (role = NULL)",
		"ALTER TOKEN t SET (sha256 = NULL)",
	} {
		op, list, form := parseTokenSettings(t, sql)
		if form != syntax.SettingsClauseLegacyParen {
			t.Fatalf("%s: form = %v, want SettingsClauseLegacyParen", sql, form)
		}
		if _, err := CheckToken(op, list, form); reasonOfErr(err) != reasons.InvalidValue {
			t.Errorf("%s = %v, want INVALID_VALUE", sql, err)
		}
	}

	for _, sql := range []string{
		"ALTER TOKEN ISSUER c SET (jwks_url = NULL)",
		"ALTER TOKEN ISSUER c SET (audience = NULL)",
		"ALTER TOKEN ISSUER c SET (roles = NULL)",
	} {
		parsed, err := syntax.Parse(sql)
		if err != nil {
			t.Fatalf("Parse(%q): %v", sql, err)
		}
		s := parsed.Statement.(*syntax.AlterTokenIssuer)
		if s.SettingsForm != syntax.SettingsClauseLegacyParen {
			t.Fatalf("%s: form = %v, want SettingsClauseLegacyParen", sql, s.SettingsForm)
		}
		if _, err := CheckTokenIssuer(Alter, s.Settings, s.SettingsForm); reasonOfErr(err) != reasons.InvalidValue {
			t.Errorf("%s = %v, want INVALID_VALUE", sql, err)
		}
	}
}

func TestLegacySizesParsing(t *testing.T) {
	legacySizes := Schema{Object: "stream", Settings: []Setting{{Name: "max_bytes", Kind: ByteSize, Mutable: true}}}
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
		got, err := check(t, &legacySizes, "CREATE STREAM s WITH (max_size = '"+text+"')")
		if err != nil || !got["max_bytes"].Equal(Value{Size: want}) {
			t.Errorf("'%s' = %+v, %v; want %d bytes", text, got["max_bytes"], err, want)
		}
	}
	checkFailures(t, &legacySizes, []failure{
		{"CREATE STREAM s WITH (max_size = '1.5 B')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '0.1 KiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '0.00000000000045474735088646411895751953125 TiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '17179869184 GiB')", "INVALID_VALUE", ""},
		{"CREATE STREAM s WITH (max_size = '16777215.9999999999999 TiB')", "INVALID_VALUE", ""},
	})

	// Legacy parenthesized form rejects non-NULL max_size_per_tenant without TENANT KEY.
	op, list, form := settingsOf(t, "CREATE QUEUE q WITH (max_size_per_tenant = '1 MiB')")
	if form != syntax.SettingsClauseLegacyParen {
		t.Fatalf("expected SettingsClauseLegacyParen, got %v", form)
	}
	if _, err := CheckQueue(op, list, form, true); err != nil {
		t.Errorf("max_size_per_tenant with TENANT KEY: %v", err)
	}
	if _, err := CheckQueue(op, list, form, false); reasonOfErr(err) != reasons.InvalidRequest {
		t.Errorf("max_size_per_tenant without TENANT KEY = %v, want INVALID_REQUEST", err)
	}
}
