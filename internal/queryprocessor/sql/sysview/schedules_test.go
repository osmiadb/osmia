package sysview

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// system.schedules shows each Schedule with its settings, by namespace and
// then by name, and no other object: the Queue jobs of eventCatalog has no
// row. A Schedule shows the limits of its DLQ that it has, and NULL for
// those that it does not have.
func TestSystemSchedulesListsTheSchedulesWithTheirSettings(t *testing.T) {
	s := newState()
	eventCatalog(t, s)
	s.object(t, catalog.NoNamespace, "billing", &catalog.Namespace{ID: 40})
	s.object(t, 40, "daily_report", &catalog.Schedule{
		ID:             41,
		Cron:           "0 9 * * *",
		TimeZone:       "Asia/Tokyo",
		MaxSizeBytes:   64 << 20,
		PausedAt:       opt.Some[ids.EpochMicros](2),
		Anchor:         catalog.StampAt(ids.EpochMicros(1)),
		DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](1), AckWait: 300_000_000, MaxDeliver: 5, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 5_000_000, RetryDelayMax: 300_000_000},
	})
	s.object(t, catalog.PublicID, "sync_rates", &catalog.Schedule{
		ID:             42,
		Cron:           "0 * * * *",
		TimeZone:       "UTC",
		MaxSizeBytes:   1 << 20,
		Anchor:         catalog.StampAt(ids.EpochMicros(1)),
		DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](10_000), AckWait: 120_000_000, MaxDeliver: 1000, MaxDefer: 1, RetryDelayMin: 1_000, RetryDelayMax: 86_400_000_000, DeadLetterMaxAge: opt.Some[ids.DurationMicros](1_000_000), DeadLetterMaxSize: opt.Some[uint64](1 << 20)},
	})
	s.object(t, catalog.PublicID, "a_report", &catalog.Schedule{
		ID:             43,
		Cron:           "30 18 1 * *",
		TimeZone:       "UTC",
		MaxSizeBytes:   1 << 20,
		Anchor:         catalog.StampAt(ids.EpochMicros(1)),
		DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](1), AckWait: 1_000_000, MaxDeliver: 1, MaxDefer: 1, RetryDelayMin: 1_000, RetryDelayMax: 1_000},
	})
	want := []string{
		"'billing' | 'daily_report' | '0 9 * * *' | 'Asia/Tokyo' | 67108864 | 1 | INTERVAL 300000000 µs | 5 | 100 | INTERVAL 5000000 µs | INTERVAL 300000000 µs | NULL | NULL | INTERVAL 604800000000 µs | 67108864",
		"'public' | 'a_report' | '30 18 1 * *' | 'UTC' | 1048576 | 1 | INTERVAL 1000000 µs | 1 | 1 | INTERVAL 1000 µs | INTERVAL 1000 µs | NULL | NULL | INTERVAL 604800000000 µs | 67108864",
		"'public' | 'sync_rates' | '0 * * * *' | 'UTC' | 1048576 | 10000 | INTERVAL 120000000 µs | 1000 | 1 | INTERVAL 1000 µs | INTERVAL 86400000000 µs | INTERVAL 1000000 µs | 1048576 | INTERVAL 604800000000 µs | 67108864",
	}
	if got := read(t, systemviews.Schedules, s.context(t, "")); !slices.Equal(got, want) {
		t.Errorf("system.schedules has the rows\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// system.schedule_stats shows the state of the firing of each Schedule,
// which the Global Shard holds, with the counts of its ticks. The next
// scheduled time is the first after the anchor and the last counted time;
// a firing that waits shows its reason and a next time in the past. A
// paused Schedule shows when it was paused, and no next time and no wait.
// A Schedule with no state of its firing counted nothing.
func TestSystemScheduleStatsShowsTheFiringAndTheTicks(t *testing.T) {
	s := newState()
	eventCatalog(t, s)
	start := time.Date(2026, time.December, 1, 9, 0, 30, 0, time.UTC)
	schedule := func(id catalog.ObjectID, name string, paused bool) {
		d := &catalog.Schedule{
			ID:             id,
			Cron:           "* * * * *",
			TimeZone:       "UTC",
			MaxSizeBytes:   1 << 20,
			Anchor:         catalog.StampAt(ids.EpochMicros(start.UnixMicro())),
			DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](1), AckWait: 1_000_000, MaxDeliver: 1, MaxDefer: 1, RetryDelayMin: 1_000, RetryDelayMax: 1_000},
		}
		if paused {
			d.PausedAt = opt.Some(ids.EpochMicrosOf(start.Add(10 * time.Minute)))
		}
		s.object(t, catalog.PublicID, name, d)
	}
	schedule(51, "a_wait", false)
	schedule(52, "b_paused", true)
	schedule(53, "c_new", false)
	state := func(id catalog.ObjectID, st streamkey.ScheduleState) {
		if err := s.Put(streamkey.ScheduleStateKey(id), streamkey.EncodeScheduleState(st)); err != nil {
			t.Fatal(err)
		}
	}
	state(51, streamkey.ScheduleState{
		HasLastScheduled: true, LastScheduledMicros: ids.EpochMicros(start.Add(150 * time.Second).UnixMicro()),
		SkippedMissedCount: 3, SkippedStillRunningCount: 1, LastSkipReason: streamkey.SkipStillRunning, BlockedReason: streamkey.BlockedBufferFull,
	})
	state(52, streamkey.ScheduleState{
		HasLastScheduled: true, LastScheduledMicros: ids.EpochMicros(start.Add(90 * time.Second).UnixMicro()),
		SkippedMissedCount: 1, LastSkipReason: streamkey.SkipMissed, BlockedReason: streamkey.BlockedBufferFull,
	})
	ticks := events{visible: 2, visibleBytes: 1 << 19, oldest: start.Add(time.Minute).UnixMicro()}
	putShard(t, s, 51, ticks)
	if err := putTenant(s, 51, keyspace.NoTenant(), 0, ticks); err != nil {
		t.Fatal(err)
	}
	key, err := consumerkey.ConsumerTenantStatsKey(51, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(key, consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{InStream: consumerkey.ConsumerBandCounts{
		PendingCount: 1, DeliveringCount: 1, OldestPendingAt: ids.EpochMicros(start.Add(time.Minute).UnixMicro()),
	}})); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(consumerkey.ConsumerShardMetaKey(51), consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{ShardDLQCount: 2, ShardDLQBytes: 128, DLQDroppedCount: 3})); err != nil {
		t.Fatal(err)
	}
	c := s.context(t, "")
	c.Now = start.Add(4 * time.Minute)
	c.Server.ConsumerWorkers = func(id catalog.ObjectID) uint64 { return uint64(id) - 50 }
	at := func(d time.Duration) string { return fmt.Sprintf("TIMESTAMP %d µs", start.Add(d).UnixMicro()) }
	want := []string{
		"'public' | 'a_wait' | 'ACTIVE' | NULL | " + at(210*time.Second) + " | 'BUFFER_FULL' | " + at(150*time.Second) + " | 4 | 'STILL_RUNNING' | 1 | 1 | 1 | 1 | 0 | 0 | 524288 | 50 | INTERVAL 180000000 µs | 2 | 128 | 3 | 0 | 0",
		"'public' | 'b_paused' | 'PAUSED' | " + at(10*time.Minute) + " | NULL | NULL | " + at(90*time.Second) + " | 1 | 'MISSED' | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | NULL | 0 | 0 | 0 | 0 | 0",
		"'public' | 'c_new' | 'ACTIVE' | NULL | " + at(30*time.Second) + " | NULL | NULL | 0 | NULL | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | NULL | 0 | 0 | 0 | 0 | 0",
	}
	if got := read(t, systemviews.ScheduleStats, c); !slices.Equal(got, want) {
		t.Errorf("system.schedule_stats has the rows\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestSystemScheduleStatsUsesScheduleResumeMicrosBaseline(t *testing.T) {
	s := newState()
	eventCatalog(t, s)
	base := time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC)
	s.object(t, catalog.PublicID, "every_min", &catalog.Schedule{
		ID:             61,
		Cron:           "* * * * *",
		TimeZone:       "UTC",
		MaxSizeBytes:   1 << 20,
		Anchor:         catalog.StampAt(ids.EpochMicros(base.UnixMicro())),
		DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](1), AckWait: 1_000_000, MaxDeliver: 1, MaxDefer: 1, RetryDelayMin: 1_000, RetryDelayMax: 1_000},
	})
	ctrl, err := catalog.EncodeControlState(catalog.ControlState{
		ScheduleResumeMicros: opt.Some(ids.EpochMicros(base.Add(10 * time.Minute).UnixMicro())),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(keyspace.ControlStateKey(), ctrl); err != nil {
		t.Fatal(err)
	}
	c := s.context(t, "")
	c.Now = base.Add(10 * time.Minute)
	want := fmt.Sprintf("TIMESTAMP %d µs", base.Add(11*time.Minute).UnixMicro())
	rows := read(t, systemviews.ScheduleStats, c)
	if len(rows) != 1 || !strings.Contains(rows[0], " | "+want+" | ") {
		t.Fatalf("system.schedule_stats = %v, want next_at %s", rows, want)
	}
}

func TestScheduleViewsShowLiveCompletedSettingsAndCounts(t *testing.T) {
	s := newState()
	eventCatalog(t, s)
	base := time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC)
	s.object(t, catalog.PublicID, "custom", &catalog.Schedule{
		ID:           71,
		Cron:         "* * * * *",
		TimeZone:     "UTC",
		MaxSizeBytes: 1 << 20,
		Anchor:       catalog.StampAt(ids.EpochMicros(base.UnixMicro())),
		DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight: opt.Some[uint64](1), AckWait: 1_000_000, MaxDeliver: 1, MaxDefer: 1, RetryDelayMin: 1_000, RetryDelayMax: 1_000,
			CompletedMaxAge: opt.Some[ids.DurationMicros](0), CompletedMaxSize: opt.Some[uint64](8 << 20),
		},
	})
	putCompleted(t, s, 71, keyspace.NoTenant(), 6, 900, ids.EpochMicros(base.UnixMicro()))
	c := s.context(t, "")
	c.Now = base
	c.SystemLookup = func(_ *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error {
		return s.scan(lower, upper, fn)
	}
	if got := read(t, systemviews.Schedules, c); len(got) != 1 || !strings.HasSuffix(got[0], " | INTERVAL 0 µs | 8388608") {
		t.Errorf("system.schedules = %q, want 0s and 8388608", got)
	}
	if got := read(t, systemviews.ScheduleStats, c); len(got) != 1 || !strings.HasSuffix(got[0], " | 6 | 900") {
		t.Errorf("system.schedule_stats = %q, want completed 6 | 900", got)
	}
}

func TestSystemScheduleStatsNextAtReflectsClockJumpReset(t *testing.T) {
	s := newState()
	eventCatalog(t, s)
	day0 := time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC)
	day20 := day0.Add(20 * 24 * time.Hour)
	s.object(t, catalog.PublicID, "daily", &catalog.Schedule{
		ID:             81,
		Cron:           "0 9 * * *",
		TimeZone:       "UTC",
		MaxSizeBytes:   1 << 20,
		Anchor:         catalog.StampAt(ids.EpochMicrosOf(day20.Add(8*time.Hour + 10*time.Minute))),
		DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](1), AckWait: 1_000_000, MaxDeliver: 1, MaxDefer: 1, RetryDelayMin: 1_000, RetryDelayMax: 1_000},
	})
	st := streamkey.ScheduleState{
		HasLastScheduled:    true,
		LastScheduledMicros: ids.EpochMicrosOf(day20.Add(9 * time.Hour)),
	}
	if err := s.Put(streamkey.ScheduleStateKey(81), streamkey.EncodeScheduleState(st)); err != nil {
		t.Fatal(err)
	}
	c := s.context(t, "")
	c.Now = day0.Add(8*time.Hour + 40*time.Minute)
	want := fmt.Sprintf("TIMESTAMP %d µs", day0.Add(9*time.Hour).UnixMicro())
	rows := read(t, systemviews.ScheduleStats, c)
	if len(rows) != 1 || !strings.Contains(rows[0], " | "+want+" | ") {
		t.Fatalf("system.schedule_stats = %v, want next_at %s", rows, want)
	}
}
