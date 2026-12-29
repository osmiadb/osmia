package bind

import (
	"maps"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// schedulesCatalog is a catalog with the namespace public, the Stream jobs
// (ID 2), and the Schedule nightly (ID 3), which is paused, with the cron
// expression '0 2 * * *' in Asia/Tokyo and a retry_delay_max of one minute.
type schedulesCatalog map[string]catalog.Descriptor

func newSchedulesCatalog() schedulesCatalog {
	return schedulesCatalog{
		"jobs": catalog.NewStream(2),
		"nightly": &catalog.Schedule{
			ID:             3,
			Cron:           "0 2 * * *",
			TimeZone:       "Asia/Tokyo",
			MaxSizeBytes:   64 << 20,
			PausedAt:       opt.Some[ids.EpochMicros](20),
			Anchor:         catalog.StampAt(ids.EpochMicros(10)),
			DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](1), AckWait: 300_000_000, MaxDeliver: 5, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 5_000_000, RetryDelayMax: 60_000_000},
		},
	}
}

func (c schedulesCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	d, ok := c[name]
	if ns != catalog.PublicID || !ok {
		return catalog.NameTarget{}, false, nil
	}
	return d.Object(), true, nil
}

func (c schedulesCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	for _, d := range c {
		if d.Object().ID == id {
			return d, true, nil
		}
	}
	return nil, false, nil
}

// CREATE SCHEDULE binds the definition with the settings of the statement
// and the defaults of the others.
func TestCreateScheduleBindsItsSettings(t *testing.T) {
	c := newSchedulesCatalog()
	s, err := bindIn(t, "CREATE SCHEDULE billing_report WITH (cron = '0 9 * * *', time_zone = 'Asia/Tokyo', ack_wait = '2 minutes', dead_letter_max_size = '1 MiB')", c, c)
	if err != nil {
		t.Fatal(err)
	}
	got := s.(*CreateSchedule)
	want := &catalog.Schedule{
		Cron:         "0 9 * * *",
		TimeZone:     "Asia/Tokyo",
		MaxSizeBytes: 64 << 20,
		DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight: opt.Some[uint64](1), AckWait: 120_000_000, MaxDeliver: 5, MaxDefer: catalog.ConsumerMaxDeferDefault,
			RetryDelayMin: 5_000_000, RetryDelayMax: 300_000_000, DeadLetterMaxSize: opt.Some[uint64](1 << 20),
			CompletedMaxAge: opt.Some(catalog.ScheduleCompletedMaxAgeDefaultMicros), CompletedMaxSize: opt.Some(catalog.CompletedMaxSizeDefaultBytes),
		},
	}
	if got.Namespace != catalog.PublicID || got.Name != "billing_report" || got.Full != "public.billing_report" || *got.Def != *want {
		t.Errorf("bind = %+v with %+v, want public.billing_report with %+v", got, got.Def, want)
	}
}

// A CREATE SCHEDULE of a name that an object has fails with
// OBJECT_ALREADY_EXISTS, and binds to Nothing with IF NOT EXISTS, without
// a check of its settings. A name of 63 bytes is a name, one of 64 bytes or
// with an upper-case letter fails with INVALID_VALUE.
func TestCreateScheduleTakesAFreeName(t *testing.T) {
	c := newSchedulesCatalog()
	for _, sql := range []string{
		"CREATE SCHEDULE IF NOT EXISTS nightly WITH (cron = '0 9 * * *')",
		"CREATE SCHEDULE IF NOT EXISTS jobs WITH (max_inflight = 0)",
	} {
		if s, err := bindIn(t, sql, c, c); err != nil {
			t.Errorf("bind %q: %v", sql, err)
		} else if _, ok := s.(*Nothing); !ok {
			t.Errorf("bind %q = %T, want Nothing", sql, s)
		}
	}
	if _, err := bindIn(t, "CREATE SCHEDULE "+strings.Repeat("a", 63)+" WITH (cron = '0 9 * * *')", c, c); err != nil {
		t.Errorf("CREATE SCHEDULE of a name of 63 bytes: %v", err)
	}
	for sql, want := range map[string]reasons.Error{
		"CREATE SCHEDULE nightly WITH (cron = '0 9 * * *')":                           reasons.ObjectAlreadyExists,
		"CREATE SCHEDULE jobs WITH (cron = '0 9 * * *')":                              reasons.ObjectAlreadyExists,
		"CREATE SCHEDULE " + strings.Repeat("a", 64) + " WITH (cron = '0 9 * * *')":   reasons.InvalidValue,
		`CREATE SCHEDULE "Daily" WITH (cron = '0 9 * * *')`:                           reasons.InvalidValue,
		"CREATE SCHEDULE s WITH (cron = '0 9 * * *', retry_delay_min = '10 minutes')": reasons.InvalidValue,
		"CREATE SCHEDULE s": reasons.InvalidRequest,
		"CREATE SCHEDULE nowhere.s WITH (cron = '0 9 * * *')": reasons.ObjectNotFound,
	} {
		_, err := bindIn(t, sql, c, c)
		if got := reasonOf(err); got != want {
			t.Errorf("bind %q: %v, want %s", sql, err, want.Reason())
		}
	}
}

// ALTER SCHEDULE binds the definition with the settings of the statement
// in place of those of the Schedule, and keeps the others. The retry delays
// of the result are checked: a retry_delay_min over the retry_delay_max of
// the Schedule fails with INVALID_VALUE.
func TestAlterScheduleChangesTheSettingsThatItWrites(t *testing.T) {
	c := newSchedulesCatalog()
	s, err := bindIn(t, "ALTER SCHEDULE nightly SET (cron = '0 3 * * *', max_inflight = 4)", c, c)
	if err != nil {
		t.Fatal(err)
	}
	got := s.(*AlterSchedule)
	want := *c["nightly"].(*catalog.Schedule)
	want.Cron, want.MaxInflight = "0 3 * * *", opt.Some[uint64](4)
	if got.Full != "public.nightly" || *got.Def != want {
		t.Errorf("bind = %+v with %+v, want public.nightly with %+v", got, got.Def, want)
	}
	if c["nightly"].(*catalog.Schedule).MaxInflight != opt.Some[uint64](1) {
		t.Error("ALTER SCHEDULE changed the definition in the catalog")
	}
	_, err = bindIn(t, "ALTER SCHEDULE nightly SET (retry_delay_min = '2 minutes')", c, c)
	if got := reasonOf(err); got != reasons.InvalidValue {
		t.Errorf("ALTER SCHEDULE with a retry_delay_min over retry_delay_max: %v, want INVALID_VALUE", err)
	}
}

// ALTER SCHEDULE and DROP SCHEDULE of a name that no Schedule has fail with
// OBJECT_NOT_FOUND of a SCHEDULE: also of a Stream, and of a name that no
// object can have. DROP SCHEDULE IF EXISTS binds to Nothing then. DROP
// SCHEDULE with and without CASCADE drops the Schedule.
func TestAStatementOnAScheduleFindsOnlyASchedule(t *testing.T) {
	c := newSchedulesCatalog()
	for _, name := range []string{"missing", "jobs", strings.Repeat("a", 64)} {
		for _, sql := range []string{
			"ALTER SCHEDULE " + name + " SET (max_inflight = 2)",
			"DROP SCHEDULE " + name,
		} {
			_, err := bindIn(t, sql, c, c)
			if got := reasonOf(err); got != reasons.ObjectNotFound {
				t.Errorf("bind %q: %v, want OBJECT_NOT_FOUND", sql, err)
				continue
			}
			if got, want := metadataOf(t, err), map[string]string{"objectType": "SCHEDULE", "objectName": "public." + name}; !maps.Equal(got, want) {
				t.Errorf("bind %q: the metadata %v, want %v", sql, got, want)
			}
		}
		if s, err := bindIn(t, "DROP SCHEDULE IF EXISTS "+name, c, c); err != nil {
			t.Errorf("DROP SCHEDULE IF EXISTS %s: %v", name, err)
		} else if _, ok := s.(*Nothing); !ok {
			t.Errorf("DROP SCHEDULE IF EXISTS %s = %T, want Nothing", name, s)
		}
	}
	for _, sql := range []string{"DROP SCHEDULE nightly", "DROP SCHEDULE IF EXISTS public.nightly CASCADE"} {
		s, err := bindIn(t, sql, c, c)
		if err != nil {
			t.Fatalf("bind %q: %v", sql, err)
		}
		if got, want := s, (&DropSchedule{Namespace: catalog.PublicID, Schema: "public", Name: "nightly", ID: 3}); *got.(*DropSchedule) != *want {
			t.Errorf("bind %q = %+v, want %+v", sql, got, want)
		}
	}
}

func TestScheduleParentheslessSet(t *testing.T) {
	c := newSchedulesCatalog()
	s, err := bindIn(t, "CREATE SCHEDULE weekly SET cron = '0 9 * * 1', max_bytes = 4MiB, max_delivering = 2, ack_wait = 2m", c, c)
	if err != nil {
		t.Fatalf("CREATE SCHEDULE SET: %v", err)
	}
	def := s.(*CreateSchedule).Def
	if def.Cron != "0 9 * * 1" || def.MaxSizeBytes != 4<<20 || def.MaxInflight != opt.Some[uint64](2) || def.AckWait != 120_000_000 {
		t.Fatalf("unexpected schedule def: %+v", def)
	}
	s, err = bindIn(t, "ALTER SCHEDULE nightly SET max_bytes = 8MiB, max_delivering = 3", c, c)
	if err != nil {
		t.Fatalf("ALTER SCHEDULE SET: %v", err)
	}
	alt := s.(*AlterSchedule).Def
	if alt.MaxSizeBytes != 8<<20 || alt.MaxInflight != opt.Some[uint64](3) {
		t.Fatalf("unexpected altered schedule def: %+v", alt)
	}
}
