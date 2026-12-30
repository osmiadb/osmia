package adjudicator

// DeadlineKind is the kind of a deadline that a run leaves: a time at which
// the state of the shard changes with no request of a client, so that a
// request of the transitions over time must run then. The kinds are
// closed. Each operation whose run creates such a time leaves it with its
// kind, and the answer of the request gives the earliest date and the
// earliest monotonic end as NextDue.
//
// Work that is due at once is no deadline: a DLQ over its
// dead_letter_max_bytes, which the change of the catalog that lowers the
// limit leaves, and the rest of the work of a request whose answer says
// More.
type DeadlineKind uint8

const (
	// DeadlineScheduled is the visible_at of a scheduled event.
	DeadlineScheduled DeadlineKind = iota
	// DeadlineMaxAge is the time at which a visible event of a Stream with
	// a max_age expires.
	DeadlineMaxAge
	// DeadlineAckWait is the end of the ack_wait of a delivery.
	DeadlineAckWait
	// DeadlineRedelivery is the time at which an event that waits for a
	// redelivery, or is deferred, becomes due again.
	DeadlineRedelivery
	// DeadlineDLQAge is the time at which the oldest event of a DLQ passes
	// its dead_letter_max_age.
	DeadlineDLQAge
	// DeadlineCompletedAge is the time at which the oldest completed_event
	// record passes its completed_max_age.
	DeadlineCompletedAge
	// DeadlineScheduleFire is the next scheduled time of a Schedule.
	DeadlineScheduleFire

	deadlineKinds
)

// DeadlineKinds returns every DeadlineKind.
func DeadlineKinds() []DeadlineKind {
	kinds := make([]DeadlineKind, 0, deadlineKinds)
	for k := range deadlineKinds {
		kinds = append(kinds, k)
	}
	return kinds
}

func (k DeadlineKind) String() string {
	switch k {
	case DeadlineScheduled:
		return "scheduled"
	case DeadlineMaxAge:
		return "max_age"
	case DeadlineAckWait:
		return "ack_wait"
	case DeadlineRedelivery:
		return "redelivery"
	case DeadlineDLQAge:
		return "dead_letter_max_age"
	case DeadlineCompletedAge:
		return "completed_max_age"
	case DeadlineScheduleFire:
		return "schedule_fire"
	case deadlineKinds:
	}
	return "unknown"
}
