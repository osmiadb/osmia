package catalog

import (
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// newSchedule returns the definition of the Schedule id with the default
// settings of CREATE SCHEDULE and the cron expression '0 9 * * *' in
// Asia/Tokyo, anchored at a commit.
func newSchedule(id ObjectID) *Schedule {
	return &Schedule{
		ID: id, Cron: "0 9 * * *", TimeZone: "Asia/Tokyo", MaxSizeBytes: 64 << 20,
		MaxInflight: 1, AckWaitMicros: 300_000_000, MaxDeliver: 5, MaxDefer: ConsumerMaxDeferDefault,
		RetryDelayMinMicros: 5_000_000, RetryDelayMaxMicros: 300_000_000,
		AnchorMicros: time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC).UnixMicro(),
	}
}

// someSchedules are definitions of Schedules that a build can read and
// write: the default one, one with every setting at its lowest and paused,
// one at the highest bounds, and one whose times are AtCommitMicros.
func someSchedules() []*Schedule {
	lowest := newSchedule(8)
	lowest.MaxSizeBytes = StreamMaxSizeMinBytes
	lowest.MaxInflight, lowest.AckWaitMicros, lowest.MaxDeliver, lowest.MaxDefer = ConsumerMaxInflightMin, ConsumerAckWaitMinMicros, ConsumerMaxDeliverMin, ConsumerMaxDeferMin
	lowest.RetryDelayMinMicros, lowest.RetryDelayMaxMicros = ConsumerRetryDelayMinMicros, ConsumerRetryDelayMinMicros
	lowest.HasDeadLetterMaxAge, lowest.DeadLetterMaxAge = true, DeadLetterMaxAgeMinMicros
	lowest.HasDeadLetterMaxSize, lowest.DeadLetterMaxSize = true, DeadLetterMaxSizeMinBytes
	lowest.Paused, lowest.PausedAtMicros = true, lowest.AnchorMicros+1
	highest := &Schedule{
		ID: math.MaxUint64, Cron: "*/5 0-23 1-31 1-12 *", TimeZone: "UTC", MaxSizeBytes: math.MaxUint64,
		MaxInflight: ConsumerMaxInflightMax, AckWaitMicros: ConsumerAckWaitMaxMicros, MaxDeliver: ConsumerMaxDeliverMax, MaxDefer: ConsumerMaxDeferMax,
		RetryDelayMinMicros: ConsumerRetryDelayMaxMicros, RetryDelayMaxMicros: ConsumerRetryDelayMaxMicros,
		AnchorMicros: math.MaxInt64,
	}
	atCommit := newSchedule(10)
	atCommit.AnchorMicros = AtCommitMicros
	atCommit.Paused, atCommit.PausedAtMicros = true, AtCommitMicros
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
	{"a max_size under 1 MiB", func(s *Schedule) { s.MaxSizeBytes = StreamMaxSizeMinBytes - 1 }},
	{"no max_inflight", func(s *Schedule) { s.MaxInflight = 0 }},
	{"a max_inflight over 10000", func(s *Schedule) { s.MaxInflight = ConsumerMaxInflightMax + 1 }},
	{"an ack_wait under one second", func(s *Schedule) { s.AckWaitMicros = ConsumerAckWaitMinMicros - 1 }},
	{"a max_deliver over 1000", func(s *Schedule) { s.MaxDeliver = ConsumerMaxDeliverMax + 1 }},
	{"a max_defer of 0", func(s *Schedule) { s.MaxDefer = 0 }},
	{"a retry_delay_min over retry_delay_max", func(s *Schedule) { s.RetryDelayMinMicros = s.RetryDelayMaxMicros + 1 }},
	{"a dead_letter_max_size with no dead_letter_max_size", func(s *Schedule) { s.DeadLetterMaxSize = DeadLetterMaxSizeMinBytes }},
	{"a paused time when it is not paused", func(s *Schedule) { s.PausedAtMicros = 1 }},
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
}

// AtCommit sets each time that is AtCommitMicros to the commit time, and
// keeps the others. The definition with the commit time has the size of
// the definition with AtCommitMicros, so a transaction can write it in the
// place of the other at its commit.
func TestAScheduleTakesTheCommitTimeInPlaceOfAtCommit(t *testing.T) {
	commit := time.Date(2026, 12, 15, 9, 30, 0, 123_000, time.UTC)
	anchor := newSchedule(4).AnchorMicros
	for _, c := range []struct {
		name                     string
		anchor, pausedAt         int64
		wantAnchor, wantPausedAt int64
		stamps                   bool
	}{
		{"neither", anchor, 0, anchor, 0, false},
		{"the anchor", AtCommitMicros, 0, commit.UnixMicro(), 0, true},
		{"the paused time", anchor, AtCommitMicros, anchor, commit.UnixMicro(), true},
		{"both", AtCommitMicros, AtCommitMicros, commit.UnixMicro(), commit.UnixMicro(), true},
	} {
		s := newSchedule(4)
		s.AnchorMicros, s.Paused, s.PausedAtMicros = c.anchor, c.pausedAt != 0, c.pausedAt
		if got := s.StampsAtCommit(); got != c.stamps {
			t.Errorf("%s: StampsAtCommit() = %v, want %v", c.name, got, c.stamps)
		}
		placeholder, err := EncodeDescriptor(s)
		if err != nil {
			t.Fatal(err)
		}
		got := s.AtCommit(commit)
		if got.AnchorMicros != c.wantAnchor || got.PausedAtMicros != c.wantPausedAt {
			t.Errorf("%s: AtCommit gives the anchor %d and the paused time %d, want %d and %d", c.name, got.AnchorMicros, got.PausedAtMicros, c.wantAnchor, c.wantPausedAt)
		}
		if s.AnchorMicros != c.anchor || s.PausedAtMicros != c.pausedAt {
			t.Errorf("%s: AtCommit changed its schedule to %+v", c.name, s)
		}
		value, err := EncodeDescriptor(got)
		if err != nil {
			t.Fatal(err)
		}
		if len(value) != len(placeholder) {
			t.Errorf("%s: the definition at the commit has %d bytes, and with AtCommitMicros %d", c.name, len(value), len(placeholder))
		}
	}
}
