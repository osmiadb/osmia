package catalog

import (
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"

	"github.com/osmiadb/osmia/internal/cron"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

// Schedule is the definition of a Schedule: a cron expression whose
// instants add ticks, and the settings of the deliveries of a global Queue
// without TENANT KEY, which deliver the ticks. A Schedule always has a
// max_bytes and a max_delivering. Each time is in microseconds, and each size
// in bytes.
type Schedule struct {
	// ID is the object ID of the Schedule. It is the part of the descriptor
	// key, and not a part of the value.
	ID ObjectID
	// Cron is the cron expression, and TimeZone the IANA name of the zone
	// in which it reads the wall clock.
	Cron     string
	TimeZone string
	// MaxSizeBytes is the most bytes of the ticks that are not settled, at
	// least StreamMaxSizeMinBytes.
	MaxSizeBytes uint64
	DeliveryPolicy
	// PausedAt is the commit time of PAUSE SCHEDULE since the Unix epoch
	// when the automatic firing is stopped, and missing otherwise.
	PausedAt opt.Val[ids.EpochMicros]
	// Anchor is the commit time of the CREATE SCHEDULE, of the last ALTER
	// SCHEDULE that changed Cron or TimeZone, or of the last RESUME
	// SCHEDULE. The automatic firing counts the instants after it. A
	// transaction that writes the Schedule holds it at the commit until the
	// commit sets it.
	Anchor CommitStamp
}

// noEvents is the definition of the events of every Schedule: its ticks
// have no column and no tenant.
var noEvents EventSchema

// Events returns the definition of the ticks of s, which have no column and
// no tenant. It is shared, so the caller does not change it.
func (*Schedule) Events() *EventSchema { return &noEvents }

// Object returns the kind and the ID of the Schedule.
func (s *Schedule) Object() NameTarget { return NameTarget{Kind: KindSchedule, ID: s.ID} }

// EffectiveCompletedMaxAge returns the completed_max_age of s, falling back
// to ScheduleCompletedMaxAgeDefaultMicros when unset.
func (s *Schedule) EffectiveCompletedMaxAge() ids.DurationMicros {
	return s.CompletedMaxAgeOr(ScheduleCompletedMaxAgeDefaultMicros)
}

// Limits returns the limits of the ticks of s: a Schedule is a Queue of
// ticks with a max_bytes.
func (s *Schedule) Limits() Limits {
	return Limits{MaxSize: opt.Some(s.MaxSizeBytes), IsQueue: true, IsSchedule: true}
}

// Clone returns a copy of s that a change can edit while s stays as it is.
func (s *Schedule) Clone() *Schedule {
	c := *s
	return &c
}

// StampsAtCommit reports whether the anchor of s is at the commit of the
// transaction that writes s.
func (s *Schedule) StampsAtCommit() bool { return s.Anchor.AtCommit() }

// AtCommit returns a copy of s with the anchor commitTime when the anchor
// of s is at the commit.
func (s *Schedule) AtCommit(commitTime time.Time) *Schedule {
	c := s.Clone()
	c.Anchor = c.Anchor.commit(commitTime)
	return c
}

// CommittedAnchor returns the anchor of s, a committed definition. It fails
// when the anchor is at the commit, which no committed definition has.
func (s *Schedule) CommittedAnchor() (ids.EpochMicros, error) {
	t, ok := s.Anchor.Time()
	if !ok {
		return 0, fmt.Errorf("the schedule %d has its anchor at a commit, which no committed definition has", s.ID)
	}
	return t, nil
}

// validate checks that s is a definition that a build can read and write:
// it has an object ID, a cron expression and a time zone that cron.Parse
// takes, a max_bytes of at least StreamMaxSizeMinBytes, the settings of its
// deliveries within the bounds of the settings of a Consumer, and a paused
// time only when it is paused.
func (s *Schedule) validate() error {
	if s.ID == 0 {
		return fmt.Errorf("the schedule has the object ID 0")
	}
	owner := fmt.Sprintf("the schedule %d", s.ID)
	if _, err := cron.Parse(s.Cron, s.TimeZone); err != nil {
		return fmt.Errorf("%s has the cron expression %q in the time zone %q: %w", owner, s.Cron, s.TimeZone, err)
	}
	switch {
	case s.MaxSizeBytes < StreamMaxSizeMinBytes:
		return fmt.Errorf("%s has a max_bytes of %d bytes, less than the lowest %d", owner, s.MaxSizeBytes, StreamMaxSizeMinBytes)
	case !s.MaxInflight.IsSome():
		return fmt.Errorf("%s has no max_delivering", owner)
	}
	return s.DeliveryPolicy.validate(owner)
}

// scheduleMessage returns the message of the definition s, which is valid.
func scheduleMessage(s *Schedule) *internalv1.ScheduleDescriptor {
	return &internalv1.ScheduleDescriptor{
		Cron:                   s.Cron,
		TimeZone:               s.TimeZone,
		MaxSizeBytes:           s.MaxSizeBytes,
		MaxInflight:            orZero(s.MaxInflight),
		AckWaitMicros:          int64(s.AckWait),
		MaxDeliver:             s.MaxDeliver,
		MaxDefer:               s.MaxDefer,
		RetryDelayMinMicros:    int64(s.RetryDelayMin),
		RetryDelayMaxMicros:    int64(s.RetryDelayMax),
		HasDeadLetterMaxAge:    s.DeadLetterMaxAge.IsSome(),
		DeadLetterMaxAgeMicros: int64(orZero(s.DeadLetterMaxAge)),
		HasDeadLetterMaxSize:   s.DeadLetterMaxSize.IsSome(),
		DeadLetterMaxSizeBytes: orZero(s.DeadLetterMaxSize),
		Paused:                 s.PausedAt.IsSome(),
		PausedAtMicros:         int64(orZero(s.PausedAt)),
		AnchorMicros:           s.Anchor.micros(),
		CompletedMaxAgeMicros:  new(int64(s.EffectiveCompletedMaxAge())),
		CompletedMaxSizeBytes:  new(s.EffectiveCompletedMaxSize()),
	}
}

// schedule returns the definition of the Schedule id in msg. It fails
// when msg has the value of a setting that it marks as missing.
func schedule(id ObjectID, msg *internalv1.ScheduleDescriptor) (*Schedule, error) {
	owner := fmt.Sprintf("the schedule %d", id)
	policy, err := deliveryPolicy(owner, msg, ScheduleCompletedMaxAgeDefaultMicros, msg.CompletedMaxAgeMicros, msg.CompletedMaxSizeBytes)
	if err != nil {
		return nil, err
	}
	pausedAt, err := present(owner, "paused_at", msg.GetPaused(), ids.EpochMicros(msg.GetPausedAtMicros()))
	if err != nil {
		return nil, err
	}
	return &Schedule{
		ID:             id,
		Cron:           msg.GetCron(),
		TimeZone:       msg.GetTimeZone(),
		MaxSizeBytes:   msg.GetMaxSizeBytes(),
		DeliveryPolicy: policy,
		PausedAt:       pausedAt,
		Anchor:         commitStamp(msg.GetAnchorMicros()),
	}, nil
}
