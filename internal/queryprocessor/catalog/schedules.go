package catalog

import (
	"fmt"
	"math"
	"time"

	"github.com/osmiadb/osmia/internal/cron"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// AtCommitMicros is the value of AnchorMicros or of PausedAtMicros of a
// Schedule that a transaction writes and that the commit of the
// transaction sets to its commit time. The statements of the transaction
// read this value, so a later statement of the same transaction that keeps
// the time also keeps the time of the commit. No committed definition has
// it.
const AtCommitMicros int64 = math.MinInt64

// Schedule is the definition of a Schedule: a cron expression whose
// instants add ticks, and the settings of the deliveries of a global Queue
// without TENANT KEY, which deliver the ticks. A Schedule always has a
// max_size. A limit of the DLQ that the Schedule does not have has its Has
// field false and its value 0. Each time is in microseconds, and each size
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
	MaxSizeBytes         uint64
	MaxInflight          uint64
	AckWaitMicros        int64
	MaxDeliver           uint64
	MaxDefer             uint64
	RetryDelayMinMicros  int64
	RetryDelayMaxMicros  int64
	HasDeadLetterMaxAge  bool
	DeadLetterMaxAge     int64
	HasDeadLetterMaxSize bool
	DeadLetterMaxSize    uint64
	// Paused is true when PAUSE SCHEDULE stopped the automatic firing, and
	// PausedAtMicros is then the commit time of that statement since the
	// Unix epoch. PausedAtMicros is 0 when Paused is false.
	Paused         bool
	PausedAtMicros int64
	// AnchorMicros is the commit time of the CREATE SCHEDULE, of the last
	// ALTER SCHEDULE that changed Cron or TimeZone, or of the last RESUME
	// SCHEDULE, since the Unix epoch. The automatic firing counts the
	// instants after it.
	AnchorMicros int64
}

// noEvents is the definition of the events of every Schedule: its ticks
// have no column and no tenant.
var noEvents EventSchema

// Events returns the definition of the ticks of s, which have no column and
// no tenant. It is shared, so the caller does not change it.
func (*Schedule) Events() *EventSchema { return &noEvents }

// Object returns the kind and the ID of the Schedule.
func (s *Schedule) Object() NameTarget { return NameTarget{Kind: KindSchedule, ID: s.ID} }

// Clone returns a copy of s that a change can edit while s stays as it is.
func (s *Schedule) Clone() *Schedule {
	c := *s
	return &c
}

// StampsAtCommit reports whether a time of s is AtCommitMicros, which the
// commit of the transaction that writes s sets.
func (s *Schedule) StampsAtCommit() bool {
	return s.AnchorMicros == AtCommitMicros || s.PausedAtMicros == AtCommitMicros
}

// AtCommit returns a copy of s in which each time that is AtCommitMicros
// is commitTime.
func (s *Schedule) AtCommit(commitTime time.Time) *Schedule {
	c := s.Clone()
	for _, t := range []*int64{&c.AnchorMicros, &c.PausedAtMicros} {
		if *t == AtCommitMicros {
			*t = commitTime.UnixMicro()
		}
	}
	return c
}

// validate checks that s is a definition that a build can read and write:
// it has an object ID, a cron expression and a time zone that cron.Parse
// takes, a max_size of at least StreamMaxSizeMinBytes, the settings of its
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
		return fmt.Errorf("%s has a max_size of %d bytes, less than the lowest %d", owner, s.MaxSizeBytes, StreamMaxSizeMinBytes)
	case s.MaxInflight == 0:
		return fmt.Errorf("%s has a max_inflight of 0", owner)
	case !s.Paused && s.PausedAtMicros != 0:
		return fmt.Errorf("%s is not paused and has the paused time %d", owner, s.PausedAtMicros)
	}
	return delivery{
		maxInflight: s.MaxInflight, ackWaitMicros: s.AckWaitMicros, maxDeliver: s.MaxDeliver, maxDefer: s.MaxDefer,
		retryDelayMinMicros: s.RetryDelayMinMicros, retryDelayMaxMicros: s.RetryDelayMaxMicros,
		hasDeadLetterMaxAge: s.HasDeadLetterMaxAge, deadLetterMaxAge: s.DeadLetterMaxAge,
		hasDeadLetterMaxSize: s.HasDeadLetterMaxSize, deadLetterMaxSize: s.DeadLetterMaxSize,
	}.validate(owner)
}

// scheduleMessage returns the message of the definition s, which is valid.
func scheduleMessage(s *Schedule) *internalv1.ScheduleDescriptor {
	return &internalv1.ScheduleDescriptor{
		Cron:                   s.Cron,
		TimeZone:               s.TimeZone,
		MaxSizeBytes:           s.MaxSizeBytes,
		MaxInflight:            s.MaxInflight,
		AckWaitMicros:          s.AckWaitMicros,
		MaxDeliver:             s.MaxDeliver,
		MaxDefer:               s.MaxDefer,
		RetryDelayMinMicros:    s.RetryDelayMinMicros,
		RetryDelayMaxMicros:    s.RetryDelayMaxMicros,
		HasDeadLetterMaxAge:    s.HasDeadLetterMaxAge,
		DeadLetterMaxAgeMicros: s.DeadLetterMaxAge,
		HasDeadLetterMaxSize:   s.HasDeadLetterMaxSize,
		DeadLetterMaxSizeBytes: s.DeadLetterMaxSize,
		Paused:                 s.Paused,
		PausedAtMicros:         s.PausedAtMicros,
		AnchorMicros:           s.AnchorMicros,
	}
}

// schedule returns the definition of the Schedule id in msg.
func schedule(id ObjectID, msg *internalv1.ScheduleDescriptor) *Schedule {
	return &Schedule{
		ID:                   id,
		Cron:                 msg.GetCron(),
		TimeZone:             msg.GetTimeZone(),
		MaxSizeBytes:         msg.GetMaxSizeBytes(),
		MaxInflight:          msg.GetMaxInflight(),
		AckWaitMicros:        msg.GetAckWaitMicros(),
		MaxDeliver:           msg.GetMaxDeliver(),
		MaxDefer:             msg.GetMaxDefer(),
		RetryDelayMinMicros:  msg.GetRetryDelayMinMicros(),
		RetryDelayMaxMicros:  msg.GetRetryDelayMaxMicros(),
		HasDeadLetterMaxAge:  msg.GetHasDeadLetterMaxAge(),
		DeadLetterMaxAge:     msg.GetDeadLetterMaxAgeMicros(),
		HasDeadLetterMaxSize: msg.GetHasDeadLetterMaxSize(),
		DeadLetterMaxSize:    msg.GetDeadLetterMaxSizeBytes(),
		Paused:               msg.GetPaused(),
		PausedAtMicros:       msg.GetPausedAtMicros(),
		AnchorMicros:         msg.GetAnchorMicros(),
	}
}
