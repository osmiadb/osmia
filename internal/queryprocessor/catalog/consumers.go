package catalog

import (
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A Consumer receives every event of one Stream. The definition of a
// Consumer has the ID and the name of its Stream, and the definition of the
// Stream has an AttachedConsumer for each of its Consumers. A DROP of the
// Stream so finds its Consumers in every namespace without reading their
// definitions.

// The bounds of the settings of a Consumer and of a Queue, in their units:
// microseconds for a time, and bytes for a size.
const (
	// ConsumerMaxInflightMin is the lowest max_delivering_per_tenant and
	// max_delivering. ConsumerMaxInflightPerTenantMax is the highest
	// max_delivering_per_tenant, and ConsumerMaxInflightMax the highest
	// max_delivering.
	ConsumerMaxInflightMin          = 1
	ConsumerMaxInflightPerTenantMax = 1_000
	ConsumerMaxInflightMax          = 10_000
	// ConsumerMaxDeferMin and ConsumerMaxDeferMax bound max_defer, and
	// ConsumerMaxDeferDefault is its value when a statement does not write
	// it.
	ConsumerMaxDeferMin      = 1
	ConsumerMaxDeferMax      = 1_000
	ConsumerMaxDeferDefault  = 100
	ConsumerAckWaitMinMicros = 1_000_000
	ConsumerAckWaitMaxMicros = 60 * 60 * 1_000_000
	ConsumerMaxDeliverMin    = 1
	ConsumerMaxDeliverMax    = 1000
	// ConsumerRetryDelayMinMicros and ConsumerRetryDelayMaxMicros bound
	// retry_delay_min and retry_delay_max. retry_delay_min is also at most
	// retry_delay_max.
	ConsumerRetryDelayMinMicros = 1_000
	ConsumerRetryDelayMaxMicros = 24 * 60 * 60 * 1_000_000
	// DeadLetterMaxAgeMinMicros is the shortest dead_letter_max_age, and
	// DeadLetterMaxSizeMinBytes the smallest dead_letter_max_bytes: an event
	// of the largest size fits.
	DeadLetterMaxAgeMinMicros = 1_000_000
	DeadLetterMaxSizeMinBytes = 1 << 20
	// ConsumerCompletedMaxAgeDefaultMicros is the default completed_max_age of
	// a Consumer or a Queue (24 hours), ScheduleCompletedMaxAgeDefaultMicros
	// that of a Schedule (7 days), CompletedMaxSizeMinBytes the lowest
	// completed_max_bytes (1 MiB), and CompletedMaxSizeDefaultBytes its default
	// (64 MiB).
	ConsumerCompletedMaxAgeDefaultMicros ids.DurationMicros = 24 * 60 * 60 * 1_000_000
	ScheduleCompletedMaxAgeDefaultMicros ids.DurationMicros = 7 * 24 * 60 * 60 * 1_000_000
	CompletedMaxSizeMinBytes             uint64             = 1 << 20
	CompletedMaxSizeDefaultBytes         uint64             = 64 << 20
)

// ConsumerStart is where a Consumer starts to receive the events of its
// Stream. The set is closed: StartEarliest, StartLatest, or StartTime.
type ConsumerStart interface {
	consumerStart()
	acceptConsumerStart(v consumerStartVisitor)
}

// StartEarliest starts at the first event that the Stream keeps.
type StartEarliest struct{}

// StartLatest starts at the first event that becomes visible after the
// Consumer is created.
type StartLatest struct{}

// StartDecision records how a StartTime consumer compared against its
// CREATE CONSUMER commit time.
type StartDecision uint8

const (
	// StartDecisionPending means the decision awaits commit-time stamping
	// inside the transaction that writes the Consumer.
	StartDecisionPending StartDecision = iota
	// StartDecisionTakesLater means At was at or before commit time, so
	// every event that becomes visible later is taken.
	StartDecisionTakesLater
	// StartDecisionCompares means At was after commit time, so events are
	// compared against At.
	StartDecisionCompares
)

// StartTime starts at the first event whose visible_at is at At or after it.
// Decision records the decision made at CREATE CONSUMER commit time.
type StartTime struct {
	At       ids.EpochMicros
	Decision StartDecision
}

func (StartEarliest) consumerStart() {}
func (StartLatest) consumerStart()   {}
func (StartTime) consumerStart()     {}

func (s StartEarliest) acceptConsumerStart(v consumerStartVisitor) { v.earliest(s) }
func (s StartLatest) acceptConsumerStart(v consumerStartVisitor)   { v.latest(s) }
func (s StartTime) acceptConsumerStart(v consumerStartVisitor)     { v.time(s) }

// ConsumerStartCases holds one handler for each ConsumerStart variant.
//
//exhaustruct:enforce
type ConsumerStartCases[R any] struct {
	Earliest func(StartEarliest) R
	Latest   func(StartLatest) R
	Time     func(StartTime) R
}

// MatchConsumerStart runs the handler in cases matching the concrete
// ConsumerStart variant of s.
func MatchConsumerStart[R any](s ConsumerStart, cases ConsumerStartCases[R]) R {
	m := &consumerStartMatcher[R]{cases: cases}
	s.acceptConsumerStart(m)
	return m.out
}

type consumerStartVisitor interface {
	earliest(StartEarliest)
	latest(StartLatest)
	time(StartTime)
}

type consumerStartMatcher[R any] struct {
	cases ConsumerStartCases[R]
	out   R
}

func (m *consumerStartMatcher[R]) earliest(s StartEarliest) { m.out = m.cases.Earliest(s) }
func (m *consumerStartMatcher[R]) latest(s StartLatest)     { m.out = m.cases.Latest(s) }
func (m *consumerStartMatcher[R]) time(s StartTime)         { m.out = m.cases.Time(s) }

// Consumer is the definition of a Consumer. It has MaxInflightPerTenant
// and DeadLetterMaxSizePerTenant only when its Stream has TENANT KEY.
type Consumer struct {
	// ID is the object ID of the Consumer. It is the part of the descriptor
	// key, and not a part of the value.
	ID ObjectID
	// Stream is the object ID of the Stream of the Consumer, StreamSchema
	// the name of its namespace, and StreamName its name.
	Stream       ObjectID
	StreamSchema string
	StreamName   string
	Start        ConsumerStart
	DeliveryPolicy
	TenantDeliveryLimits
	// PausedAt is the commit time of the PAUSE CONSUMER that holds the
	// deliveries of the Consumer, in microseconds since the Unix epoch. It
	// is missing when the Consumer is not paused.
	PausedAt opt.Val[ids.EpochMicros]
}

// AttachedConsumer is a Consumer of a Stream, in the definition of the
// Stream.
type AttachedConsumer struct {
	ID ObjectID
	// Namespace is the namespace of the Consumer, Schema the name of the
	// namespace, and Name the name of the Consumer in it. SchemaIdent and
	// NameIdent carry validated identifiers for errors and logs.
	Namespace   ObjectID
	Schema      string
	Name        string
	SchemaIdent dberr.Ident
	NameIdent   dberr.Ident
}

// Full returns the name of the Consumer with its namespace.
func (a AttachedConsumer) Full() string { return a.Schema + "." + a.Name }

// Ident returns the qualified identifier of the Consumer for errors and logs.
func (a AttachedConsumer) Ident() dberr.Ident { return dberr.Qualified(a.SchemaIdent, a.NameIdent) }

// NewConsumer returns the definition of a new Consumer of the Stream stream,
// which has the name name in the namespace schema, with the object ID 0 and
// the default max_defer, completed_max_age, and completed_max_bytes. A
// statement sets the other settings.
func NewConsumer(stream ObjectID, schema, name string) *Consumer {
	return &Consumer{
		Stream: stream, StreamSchema: schema, StreamName: name,
		DeliveryPolicy: DeliveryPolicy{
			MaxDefer:         ConsumerMaxDeferDefault,
			CompletedMaxAge:  opt.Some(ConsumerCompletedMaxAgeDefaultMicros),
			CompletedMaxSize: opt.Some(CompletedMaxSizeDefaultBytes),
		},
	}
}

// EffectiveCompletedMaxAge returns the completed_max_age of c, falling back
// to ConsumerCompletedMaxAgeDefaultMicros when unset.
func (c *Consumer) EffectiveCompletedMaxAge() ids.DurationMicros {
	return c.CompletedMaxAgeOr(ConsumerCompletedMaxAgeDefaultMicros)
}

// Object returns the kind and the ID of the Consumer.
func (c *Consumer) Object() NameTarget { return NameTarget{Kind: KindConsumer, ID: c.ID} }

// Clone returns a copy of c that a change can edit while c stays as it is.
func (c *Consumer) Clone() *Consumer {
	d := *c
	return &d
}

// StampsAtCommit reports whether c's START AT TIMESTAMP decision must be
// stamped at transaction commit.
func (c *Consumer) StampsAtCommit() bool {
	s, ok := c.Start.(StartTime)
	return ok && s.Decision == StartDecisionPending
}

// AtCommit returns a copy of c with its START AT TIMESTAMP decision fixed at
// commitTime when StampsAtCommit is true, and c itself otherwise.
func (c *Consumer) AtCommit(commitTime time.Time) *Consumer {
	if !c.StampsAtCommit() {
		return c
	}
	d := c.Clone()
	s := d.Start.(StartTime)
	if s.At <= ids.EpochMicrosOf(commitTime) {
		s.Decision = StartDecisionTakesLater
	} else {
		s.Decision = StartDecisionCompares
	}
	d.Start = s
	return d
}

// CommittedStartTime returns the committed START AT TIMESTAMP value and
// whether later events are always taken. It fails when c does not use
// StartTime or its commit-time decision is still pending.
func (c *Consumer) CommittedStartTime() (at ids.EpochMicros, takesLater bool, err error) {
	s, ok := c.Start.(StartTime)
	if !ok {
		return 0, false, fmt.Errorf("the consumer %d does not start at a timestamp", c.ID)
	}
	switch s.Decision {
	case StartDecisionTakesLater:
		return s.At, true, nil
	case StartDecisionCompares:
		return s.At, false, nil
	case StartDecisionPending:
		return 0, false, fmt.Errorf("the consumer %d has a start_at decision at a commit, which no committed definition has", c.ID)
	default:
		return 0, false, fmt.Errorf("the consumer %d has a start_at_decision %d that this build does not know", c.ID, s.Decision)
	}
}

// StreamFull returns the name of the Stream of c with its namespace.
func (c *Consumer) StreamFull() string { return c.StreamSchema + "." + c.StreamName }

// validate checks that c is a definition that a build can read and write:
// it has an object ID and a Stream, a known start, and each
// setting within its bounds.
func (c *Consumer) validate() error {
	switch {
	case c.ID == 0:
		return fmt.Errorf("the consumer has the object ID 0")
	case c.Stream == 0 || c.StreamSchema == "" || c.StreamName == "":
		return fmt.Errorf("the consumer %d has no stream", c.ID)
	case c.Start == nil:
		return fmt.Errorf("the consumer %d has a start_at that this build does not know", c.ID)
	case c.MaxInflightPerTenant.IsSome() == c.MaxInflight.IsSome():
		return fmt.Errorf("the consumer %d has a max_delivering_per_tenant of %d and a max_delivering of %d, and has one of them", c.ID, orZero(c.MaxInflightPerTenant), orZero(c.MaxInflight))
	case c.DeadLetterMaxSizePerTenant.IsSome() && !c.MaxInflightPerTenant.IsSome():
		return fmt.Errorf("the consumer %d has a dead_letter_max_bytes_per_tenant and a stream without TENANT KEY", c.ID)
	}
	if s, ok := c.Start.(StartTime); ok && s.Decision > StartDecisionCompares {
		return fmt.Errorf("the consumer %d has a start_at_decision %d that this build does not know", c.ID, s.Decision)
	}
	owner := fmt.Sprintf("the consumer %d", c.ID)
	if err := c.DeliveryPolicy.validate(owner); err != nil {
		return err
	}
	return c.TenantDeliveryLimits.validate(owner)
}

// validateAttached checks the Consumers of the Stream s: each has an object
// ID, a namespace, and a name, and the IDs grow.
func (s *Stream) validateAttached() error {
	var last ObjectID
	for _, a := range s.Consumers {
		switch {
		case a.ID <= last:
			return fmt.Errorf("the stream %d has the consumer %d after the consumer %d", s.ID, a.ID, last)
		case a.Namespace == 0 || a.Schema == "" || a.Name == "":
			return fmt.Errorf("the stream %d has the consumer %d with no name", s.ID, a.ID)
		}
		last = a.ID
	}
	return nil
}

// consumerMessage returns the message of the definition c, which is valid.
func consumerMessage(c *Consumer) *internalv1.ConsumerDescriptor {
	msg := &internalv1.ConsumerDescriptor{
		StreamId:               uint64(c.Stream),
		StreamSchema:           c.StreamSchema,
		StreamName:             c.StreamName,
		MaxInflightPerTenant:   orZero(c.MaxInflightPerTenant),
		MaxInflight:            orZero(c.MaxInflight),
		AckWaitMicros:          int64(c.AckWait),
		MaxDeliver:             c.MaxDeliver,
		MaxDefer:               c.MaxDefer,
		RetryDelayMinMicros:    int64(c.RetryDelayMin),
		RetryDelayMaxMicros:    int64(c.RetryDelayMax),
		HasDeadLetterMaxAge:    c.DeadLetterMaxAge.IsSome(),
		DeadLetterMaxAgeMicros: int64(orZero(c.DeadLetterMaxAge)),
		HasDeadLetterMaxSize:   c.DeadLetterMaxSize.IsSome(),
		DeadLetterMaxSizeBytes: orZero(c.DeadLetterMaxSize),
		Paused:                 c.PausedAt.IsSome(),
		PausedAtMicros:         int64(orZero(c.PausedAt)),

		HasDeadLetterMaxSizePerTenant:   c.DeadLetterMaxSizePerTenant.IsSome(),
		DeadLetterMaxSizePerTenantBytes: orZero(c.DeadLetterMaxSizePerTenant),
		CompletedMaxAgeMicros:           new(int64(c.EffectiveCompletedMaxAge())),
		CompletedMaxSizeBytes:           new(c.EffectiveCompletedMaxSize()),
	}
	MatchConsumerStart(c.Start, ConsumerStartCases[struct{}]{
		Earliest: func(StartEarliest) struct{} {
			msg.StartAtKind = internalv1.ConsumerStartAt_CONSUMER_START_AT_EARLIEST
			return struct{}{}
		},
		Latest: func(StartLatest) struct{} {
			msg.StartAtKind = internalv1.ConsumerStartAt_CONSUMER_START_AT_LATEST
			return struct{}{}
		},
		Time: func(s StartTime) struct{} {
			msg.StartAtKind = internalv1.ConsumerStartAt_CONSUMER_START_AT_TIME
			msg.StartAtMicros = int64(s.At)
			switch s.Decision {
			case StartDecisionTakesLater:
				msg.StartAtDecision = internalv1.ConsumerStartAtDecision_CONSUMER_START_AT_DECISION_TAKES_LATER
			case StartDecisionCompares:
				msg.StartAtDecision = internalv1.ConsumerStartAtDecision_CONSUMER_START_AT_DECISION_COMPARES
			case StartDecisionPending:
				msg.StartAtDecision = internalv1.ConsumerStartAtDecision_CONSUMER_START_AT_DECISION_PENDING
			}
			return struct{}{}
		},
	})
	return msg
}

// consumer returns the definition of the Consumer id in msg. A start that
// this build does not know stays nil, which validate refuses. It fails when
// msg has the value of a setting that it marks as missing.
func consumer(id ObjectID, msg *internalv1.ConsumerDescriptor) (*Consumer, error) {
	owner := fmt.Sprintf("the consumer %d", id)
	policy, err := deliveryPolicy(owner, msg, ConsumerCompletedMaxAgeDefaultMicros, msg.CompletedMaxAgeMicros, msg.CompletedMaxSizeBytes)
	if err != nil {
		return nil, err
	}
	limits, err := tenantDeliveryLimits(owner, msg)
	if err != nil {
		return nil, err
	}
	pausedAt, err := present(owner, "paused_at", msg.GetPaused(), ids.EpochMicros(msg.GetPausedAtMicros()))
	if err != nil {
		return nil, err
	}
	c := &Consumer{
		ID:                   id,
		Stream:               ObjectID(msg.GetStreamId()),
		StreamSchema:         msg.GetStreamSchema(),
		StreamName:           msg.GetStreamName(),
		DeliveryPolicy:       policy,
		TenantDeliveryLimits: limits,
		PausedAt:             pausedAt,
	}
	switch msg.GetStartAtKind() {
	case internalv1.ConsumerStartAt_CONSUMER_START_AT_EARLIEST, internalv1.ConsumerStartAt_CONSUMER_START_AT_LATEST:
		if msg.GetStartAtMicros() != 0 {
			return nil, fmt.Errorf("%s starts at no time and has the time %d", owner, msg.GetStartAtMicros())
		}
		if msg.GetStartAtDecision() != internalv1.ConsumerStartAtDecision_CONSUMER_START_AT_DECISION_UNSPECIFIED {
			return nil, fmt.Errorf("%s starts at no time and has start_at_decision %d", owner, msg.GetStartAtDecision())
		}
		if msg.GetStartAtKind() == internalv1.ConsumerStartAt_CONSUMER_START_AT_EARLIEST {
			c.Start = StartEarliest{}
		} else {
			c.Start = StartLatest{}
		}
	case internalv1.ConsumerStartAt_CONSUMER_START_AT_TIME:
		var decision StartDecision
		switch msg.GetStartAtDecision() {
		case internalv1.ConsumerStartAtDecision_CONSUMER_START_AT_DECISION_PENDING:
			decision = StartDecisionPending
		case internalv1.ConsumerStartAtDecision_CONSUMER_START_AT_DECISION_TAKES_LATER:
			decision = StartDecisionTakesLater
		case internalv1.ConsumerStartAtDecision_CONSUMER_START_AT_DECISION_COMPARES:
			decision = StartDecisionCompares
		case internalv1.ConsumerStartAtDecision_CONSUMER_START_AT_DECISION_UNSPECIFIED:
			return nil, fmt.Errorf("%s has an unspecified start_at_decision", owner)
		default:
			return nil, fmt.Errorf("%s has an invalid start_at_decision %d", owner, msg.GetStartAtDecision())
		}
		c.Start = StartTime{At: ids.EpochMicros(msg.GetStartAtMicros()), Decision: decision}
	case internalv1.ConsumerStartAt_CONSUMER_START_AT_UNSPECIFIED:
		if msg.GetStartAtDecision() != internalv1.ConsumerStartAtDecision_CONSUMER_START_AT_DECISION_UNSPECIFIED {
			return nil, fmt.Errorf("%s has an unspecified start kind with start_at_decision %d", owner, msg.GetStartAtDecision())
		}
	}
	return c, nil
}

// attachedMessages returns the messages of the Consumers list.
func attachedMessages(list []AttachedConsumer) []*internalv1.AttachedConsumer {
	if len(list) == 0 {
		return nil
	}
	out := make([]*internalv1.AttachedConsumer, len(list))
	for i, a := range list {
		out[i] = &internalv1.AttachedConsumer{
			ConsumerId:   uint64(a.ID),
			NamespaceId:  uint64(a.Namespace),
			SchemaName:   a.Schema,
			ConsumerName: a.Name,
		}
	}
	return out
}

// attached returns the Consumers of the messages msgs.
func attached(msgs []*internalv1.AttachedConsumer) []AttachedConsumer {
	if len(msgs) == 0 {
		return nil
	}
	out := make([]AttachedConsumer, len(msgs))
	for i, m := range msgs {
		a := AttachedConsumer{
			ID:        ObjectID(m.GetConsumerId()),
			Namespace: ObjectID(m.GetNamespaceId()),
			Schema:    m.GetSchemaName(),
			Name:      m.GetConsumerName(),
		}
		if sv, err := types.ParseName("schema", a.Schema); err == nil {
			a.SchemaIdent = dberr.IdentOf(sv)
		}
		if nv, err := types.ParseName("consumer", a.Name); err == nil {
			a.NameIdent = dberr.IdentOf(nv)
		}
		out[i] = a
	}
	return out
}
