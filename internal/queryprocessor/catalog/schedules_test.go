package catalog

import (
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

// newSchedule returns the definition of the Schedule id with the default
// settings of CREATE SCHEDULE and the cron expression '0 9 * * *' in
// Asia/Tokyo, anchored at a commit.
func newSchedule(id ObjectID) *Schedule {
	return &Schedule{
		ID: id, Cron: "0 9 * * *", TimeZone: "Asia/Tokyo", MaxSizeBytes: 64 << 20,
		DeliveryPolicy: DeliveryPolicy{
			MaxInflight: opt.Some[uint64](1), AckWait: 300_000_000, MaxDeliver: 5, MaxDefer: ConsumerMaxDeferDefault,
			RetryDelayMin: 5_000_000, RetryDelayMax: 300_000_000,
			CompletedMaxAge: opt.Some(ScheduleCompletedMaxAgeDefaultMicros), CompletedMaxSize: opt.Some(CompletedMaxSizeDefaultBytes),
		},
		Anchor: StampAt(ids.EpochMicrosOf(time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC))),
	}
}

// someSchedules are definitions of Schedules that a build can read and
// write: the default one, one with every setting at its lowest and paused,
// one at the highest bounds, and one whose anchor is at the commit.
func someSchedules() []*Schedule {
	lowest := newSchedule(8)
	lowest.MaxSizeBytes = StreamMaxSizeMinBytes
	lowest.MaxInflight, lowest.AckWait, lowest.MaxDeliver, lowest.MaxDefer = opt.Some[uint64](ConsumerMaxInflightMin), ConsumerAckWaitMinMicros, ConsumerMaxDeliverMin, ConsumerMaxDeferMin
	lowest.RetryDelayMin, lowest.RetryDelayMax = ConsumerRetryDelayMinMicros, ConsumerRetryDelayMinMicros
	lowest.DeadLetterMaxAge = opt.Some[ids.DurationMicros](DeadLetterMaxAgeMinMicros)
	lowest.DeadLetterMaxSize = opt.Some[uint64](DeadLetterMaxSizeMinBytes)
	lowest.CompletedMaxAge, lowest.CompletedMaxSize = opt.Some[ids.DurationMicros](0), opt.Some(CompletedMaxSizeMinBytes)
	anchor, _ := lowest.Anchor.Time()
	lowest.PausedAt = opt.Some(anchor + 1)
	highest := &Schedule{
		ID: math.MaxUint64, Cron: "*/5 0-23 1-31 1-12 *", TimeZone: "UTC", MaxSizeBytes: math.MaxUint64,
		DeliveryPolicy: DeliveryPolicy{
			MaxInflight: opt.Some[uint64](ConsumerMaxInflightMax), AckWait: ConsumerAckWaitMaxMicros, MaxDeliver: ConsumerMaxDeliverMax, MaxDefer: ConsumerMaxDeferMax,
			RetryDelayMin: ConsumerRetryDelayMaxMicros, RetryDelayMax: ConsumerRetryDelayMaxMicros,
			CompletedMaxAge: opt.Some(ScheduleCompletedMaxAgeDefaultMicros), CompletedMaxSize: opt.Some(CompletedMaxSizeDefaultBytes),
		},
		Anchor: StampAt(math.MaxInt64),
	}
	atCommit := newSchedule(10)
	atCommit.Anchor = StampAtCommit()
	return []*Schedule{newSchedule(7), lowest, highest, atCommit}
}

func TestAScheduleDecodesToTheDefinitionThatWasEncoded(t *testing.T) {
	for _, s := range someSchedules() {
		value, err := EncodeDescriptor(s)
		if err != nil {
			t.Fatalf("EncodeDescriptor(%+v): %v", s, err)
		}
		got, err := DecodeDescriptor(s.ID, value)
		if err != nil {
			t.Fatalf("DecodeDescriptor of %+v: %v", s, err)
		}
		if !reflect.DeepEqual(got, s) {
			t.Errorf("DecodeDescriptor(EncodeDescriptor(%+v)) = %+v", s, got)
		}
		if got.Object() != (NameTarget{Kind: KindSchedule, ID: s.ID}) {
			t.Errorf("Object() = %v, want the schedule %d", got.Object(), s.ID)
		}
	}
}

// invalidSchedules are changes that make a Schedule a definition that no
// build can use.
var invalidSchedules = []struct {
	name   string
	change func(*Schedule)
}{
	{"no object ID", func(s *Schedule) { s.ID = 0 }},
	{"a cron expression of four fields", func(s *Schedule) { s.Cron = "0 9 * *" }},
	{"a cron expression that restricts both days", func(s *Schedule) { s.Cron = "0 9 1 * 1" }},
	{"a time zone that the server does not have", func(s *Schedule) { s.TimeZone = "asia/tokyo" }},
	{"no time zone", func(s *Schedule) { s.TimeZone = "" }},
	{"a max_bytes under 1 MiB", func(s *Schedule) { s.MaxSizeBytes = StreamMaxSizeMinBytes - 1 }},
	{"no max_delivering", func(s *Schedule) { s.MaxInflight = opt.None[uint64]() }},
	{"a max_delivering over 10000", func(s *Schedule) { s.MaxInflight = opt.Some[uint64](ConsumerMaxInflightMax + 1) }},
	{"an ack_wait under one second", func(s *Schedule) { s.AckWait = ConsumerAckWaitMinMicros - 1 }},
	{"a max_deliver over 1000", func(s *Schedule) { s.MaxDeliver = ConsumerMaxDeliverMax + 1 }},
	{"a max_defer of 0", func(s *Schedule) { s.MaxDefer = 0 }},
	{"a retry_delay_min over retry_delay_max", func(s *Schedule) { s.RetryDelayMin = s.RetryDelayMax + 1 }},
	{"a dead_letter_max_bytes under 1 MiB", func(s *Schedule) { s.DeadLetterMaxSize = opt.Some[uint64](DeadLetterMaxSizeMinBytes - 1) }},
	{"a completed_max_age below zero", func(s *Schedule) { s.CompletedMaxAge = opt.Some[ids.DurationMicros](-1) }},
	{"a completed_max_bytes under 1 MiB", func(s *Schedule) { s.CompletedMaxSize = opt.Some(CompletedMaxSizeMinBytes - 1) }},
}

func TestTheCatalogRefusesAScheduleThatABuildCannotUse(t *testing.T) {
	for _, c := range invalidSchedules {
		s := newSchedule(5)
		c.change(s)
		if value, err := EncodeDescriptor(s); err == nil {
			t.Errorf("%s: EncodeDescriptor = %x, want an error", c.name, value)
		}
		if s.ID == 0 {
			// The ID is in the key, not in the value.
			continue
		}
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Schedule{Schedule: scheduleMessage(s)}})
		if got, err := DecodeDescriptor(5, value); err == nil {
			t.Errorf("%s: DecodeDescriptor = %+v, want an error", c.name, got)
		}
	}
	sm := scheduleMessage(newSchedule(5))
	sm.PausedAtMicros = 1
	value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Schedule{Schedule: sm}})
	if got, err := DecodeDescriptor(5, value); err == nil {
		t.Errorf("a paused time when it is not paused: DecodeDescriptor = %+v, want an error", got)
	}
}

// AtCommit sets an anchor at the commit to the commit time, and keeps
// another anchor. The definition with the commit time has the size of the
// definition with the anchor at the commit, so a transaction can write it in
// the place of the other at its commit.
func TestAScheduleTakesTheCommitTimeInPlaceOfAtCommit(t *testing.T) {
	commit := time.Date(2026, 12, 15, 9, 30, 0, 123_000, time.UTC)
	anchor := newSchedule(4).Anchor
	for _, c := range []struct {
		name       string
		anchor     CommitStamp
		wantAnchor CommitStamp
		stamps     bool
	}{
		{"a known anchor", anchor, anchor, false},
		{"the anchor at the commit", StampAtCommit(), StampAt(ids.EpochMicrosOf(commit)), true},
	} {
		s := newSchedule(4)
		s.Anchor = c.anchor
		if got := s.StampsAtCommit(); got != c.stamps {
			t.Errorf("%s: StampsAtCommit() = %v, want %v", c.name, got, c.stamps)
		}
		placeholder, err := EncodeDescriptor(s)
		if err != nil {
			t.Fatal(err)
		}
		got := s.AtCommit(commit)
		if got.Anchor != c.wantAnchor {
			t.Errorf("%s: AtCommit gives the anchor %+v, want %+v", c.name, got.Anchor, c.wantAnchor)
		}
		if s.Anchor != c.anchor {
			t.Errorf("%s: AtCommit changed its schedule to %+v", c.name, s)
		}
		value, err := EncodeDescriptor(got)
		if err != nil {
			t.Fatal(err)
		}
		if len(value) != len(placeholder) {
			t.Errorf("%s: the definition at the commit has %d bytes, and with the anchor at the commit %d", c.name, len(value), len(placeholder))
		}
	}
}

// A committed definition has its anchor at a time, and a definition with the
// anchor at the commit has no committed anchor.
func TestTheCommittedAnchorOfAScheduleIsAKnownTime(t *testing.T) {
	s := newSchedule(4)
	want, _ := s.Anchor.Time()
	if got, err := s.CommittedAnchor(); err != nil || got != want {
		t.Errorf("CommittedAnchor() = %d, %v, want %d", got, err, want)
	}
	s.Anchor = StampAtCommit()
	if got, err := s.CommittedAnchor(); err == nil {
		t.Errorf("CommittedAnchor() of the anchor at the commit = %d, want an error", got)
	}
}
