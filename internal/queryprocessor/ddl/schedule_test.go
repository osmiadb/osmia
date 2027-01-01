package ddl

import (
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// testSchedule returns the Schedule id with the cron expression '0 9 * * *'
// in UTC and the default settings of CREATE SCHEDULE.
func testSchedule(id catalog.ObjectID) *catalog.Schedule {
	return &catalog.Schedule{
		ID:             id,
		Cron:           "0 9 * * *",
		TimeZone:       "UTC",
		MaxSizeBytes:   64 << 20,
		DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](1), AckWait: 300_000_000, MaxDeliver: 5, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 5_000_000, RetryDelayMax: 300_000_000},
	}
}

// scheduleIn returns the definition of the Schedule id that m holds.
func scheduleIn(t *testing.T, m *memTxn, id catalog.ObjectID) *catalog.Schedule {
	t.Helper()
	d, found, err := catalog.Get(m.get).Descriptor(id)
	if err != nil || !found {
		t.Fatalf("the definition of the schedule %d: %v, found %t", id, err, found)
	}
	s, ok := d.(*catalog.Schedule)
	if !ok {
		t.Fatalf("the definition of the object %d is a %T", id, d)
	}
	return s
}

// The anchor of a Schedule is the commit time of the CREATE SCHEDULE, or of
// the last ALTER SCHEDULE that changed cron or time_zone. An ALTER SCHEDULE
// that keeps both keeps the anchor, also in the transaction of the CREATE
// SCHEDULE, where the anchor is the commit time of that transaction. ALTER
// SCHEDULE keeps whether the Schedule is paused, and its paused time.
func TestTheAnchorOfAScheduleIsTheCommitOfItsRule(t *testing.T) {
	m := &memTxn{keys: map[string][]byte{}}
	t1 := time.Date(2026, 12, 15, 1, 0, 0, 0, time.UTC)
	if err := CreateSchedule(m, catalog.PublicID, "s", "public.s", testSchedule(5)); err != nil {
		t.Fatal(err)
	}
	if got := scheduleIn(t, m, 5); !got.Anchor.IsPending() || got.PausedAt.IsSome() {
		t.Errorf("the schedule in the transaction of its CREATE = %+v, want the pending anchor and not paused", got)
	}
	settings := testSchedule(5)
	settings.MaxInflight = opt.Some[uint64](3)
	if err := AlterSchedule(m, "public.s", settings); err != nil {
		t.Fatal(err)
	}
	m.commit(t, t1)
	if got := scheduleIn(t, m, 5); got.Anchor != catalog.CommitTimeAt(ids.EpochMicrosOf(t1)) || got.MaxInflight != opt.Some[uint64](3) {
		t.Fatalf("the schedule after the commit = %+v, want the anchor %d and max_delivering 3", got, t1.UnixMicro())
	}

	paused := scheduleIn(t, m, 5).Clone()
	paused.PausedAt = opt.Some(ids.EpochMicrosOf(t1) + 7)
	if err := putDefinition(m, paused, "public.s"); err != nil {
		t.Fatal(err)
	}
	t2 := t1.Add(time.Hour)
	for i, c := range []struct {
		change     func(s *catalog.Schedule)
		wantAnchor ids.EpochMicros
	}{
		{func(s *catalog.Schedule) { s.AckWait = 1_000_000 }, ids.EpochMicrosOf(t1)},
		{func(*catalog.Schedule) {}, ids.EpochMicrosOf(t1)},
		{func(s *catalog.Schedule) { s.Cron = "30 9 * * *" }, ids.EpochMicrosOf(t2.Add(2 * time.Second))},
		{func(s *catalog.Schedule) { s.TimeZone = "Asia/Tokyo" }, ids.EpochMicrosOf(t2.Add(3 * time.Second))},
		{func(s *catalog.Schedule) { s.DeadLetterMaxAge = opt.Some[ids.DurationMicros](1_000_000) }, ids.EpochMicrosOf(t2.Add(3 * time.Second))},
	} {
		s := scheduleIn(t, m, 5).Clone()
		s.PausedAt, s.Anchor = opt.None[ids.EpochMicros](), catalog.CommitTimeAt(0)
		c.change(s)
		if err := AlterSchedule(m, "public.s", s); err != nil {
			t.Fatal(err)
		}
		m.commit(t, t2.Add(time.Duration(i)*time.Second))
		got := scheduleIn(t, m, 5)
		if got.Anchor != catalog.CommitTimeAt(c.wantAnchor) {
			t.Errorf("ALTER %d: the anchor is %+v, want %d", i, got.Anchor, c.wantAnchor)
		}
		if got.PausedAt != opt.Some(ids.EpochMicrosOf(t1)+7) {
			t.Errorf("ALTER %d: the schedule is %+v, want paused at %d", i, got, t1.UnixMicro()+7)
		}
	}
}

// DropSchedule removes the name and the definition of the Schedule, also
// in the transaction of its CREATE SCHEDULE, whose commit then writes
// nothing of it.
func TestDropScheduleRemovesItsKeys(t *testing.T) {
	m := &memTxn{keys: map[string][]byte{}}
	if err := CreateSchedule(m, catalog.PublicID, "s", "public.s", testSchedule(5)); err != nil {
		t.Fatal(err)
	}
	if err := DropSchedule(m, catalog.PublicID, catalog.PublicName, "s", 5); err != nil {
		t.Fatal(err)
	}
	m.commit(t, time.Unix(1, 0))
	if len(m.keys) != 0 {
		t.Errorf("CREATE and DROP SCHEDULE left the keys %q, want none", m.keys)
	}
	if err := DropSchedule(m, catalog.PublicID, catalog.PublicName, "s", 5); err == nil {
		t.Error("DropSchedule of a schedule with no definition: no error")
	}
}

// DropNamespace of a namespace with a Schedule fails with DEPENDENTS_EXIST,
// and with cascade removes the Schedule with the namespace.
func TestDropNamespaceDropsItsSchedulesOnlyWithCascade(t *testing.T) {
	m := &memTxn{keys: map[string][]byte{}}
	if err := CreateNamespace(m, "jobs", &catalog.Namespace{ID: 2}); err != nil {
		t.Fatal(err)
	}
	if err := CreateSchedule(m, 2, "nightly", "jobs.nightly", testSchedule(3)); err != nil {
		t.Fatal(err)
	}
	m.commit(t, time.Unix(1, 0))
	_, err := DropNamespace(m, statementAccount(t), 2, "jobs", false)
	wantReason(t, "DropNamespace without cascade", err, reasons.DependentsExist)
	if len(m.keys) != 4 {
		t.Errorf("the failed DropNamespace left %d keys, want the 4 keys of the namespace and the schedule", len(m.keys))
	}
	if _, err := DropNamespace(m, statementAccount(t), 2, "jobs", true); err != nil {
		t.Fatalf("DropNamespace with cascade: %v", err)
	}
	if len(m.keys) != 0 {
		t.Errorf("DropNamespace with cascade left the keys %q, want none", m.keys)
	}
}

// CREATE SCHEDULE fails with SIZE_LIMIT_EXCEEDED, and writes nothing, when
// the definition would exceed the limit of a definition, and when the
// catalog is full.
func TestCreateScheduleChecksTheLimitsOfTheCatalog(t *testing.T) {
	m := &memTxn{keys: map[string][]byte{}}
	long := testSchedule(5)
	long.Cron = "0" + strings.Repeat(",0", catalog.DefinitionMaxBytes/2) + " 9 * * *"
	err := CreateSchedule(m, catalog.PublicID, "s", "public.s", long)
	wantReason(t, "CREATE SCHEDULE over the limit of a definition", err, reasons.SizeLimitExceeded)
	if len(m.keys) != 0 {
		t.Errorf("the failed CREATE SCHEDULE left %d keys, want none", len(m.keys))
	}

	if err := m.Put(catalog.DescriptorKey(99), paddedDescriptor(t, catalog.NewStream(99), catalog.MaxBytes)); err != nil {
		t.Fatal(err)
	}
	err = CreateSchedule(m, catalog.PublicID, "s", "public.s", testSchedule(5))
	wantReason(t, "CREATE SCHEDULE on a full catalog", err, reasons.SizeLimitExceeded)
	if len(m.keys) != 1 {
		t.Errorf("the failed CREATE SCHEDULE left %d keys, want 1", len(m.keys))
	}
}
