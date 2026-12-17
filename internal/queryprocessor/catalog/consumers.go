package catalog

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// A Consumer receives every event of one Stream. The definition of a
// Consumer has the ID and the name of its Stream, and the definition of the
// Stream has an AttachedConsumer for each of its Consumers. A DROP of the
// Stream so finds its Consumers in every namespace without reading their
// definitions.

// The bounds of the settings of a Consumer and of a Queue, in their units:
// microseconds for a time, and bytes for a size.
const (
	// ConsumerMaxInflightMin is the lowest max_inflight_per_tenant and
	// max_inflight. ConsumerMaxInflightPerTenantMax is the highest
	// max_inflight_per_tenant, and ConsumerMaxInflightMax the highest
	// max_inflight.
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
	// DeadLetterMaxSizeMinBytes the smallest dead_letter_max_size: an event
	// of the largest size fits.
	DeadLetterMaxAgeMinMicros = 1_000_000
	DeadLetterMaxSizeMinBytes = 1 << 20
)

// ConsumerStartAt is where a Consumer starts to receive the events of its
// Stream.
type ConsumerStartAt uint8

// The places where a Consumer starts.
const (
	// StartEarliest starts at the first event that the Stream keeps.
	StartEarliest ConsumerStartAt = iota + 1
	// StartLatest starts at the first event that becomes visible after the
	// Consumer is created.
	StartLatest
	// StartTime starts at the first event whose visible_at is at
	// StartAtMicros or after it.
	StartTime
)

// Consumer is the definition of a Consumer. A limit that the Consumer does
// not have has its Has field false and its value 0.
type Consumer struct {
	// ID is the object ID of the Consumer. It is the part of the descriptor
	// key, and not a part of the value.
	ID ObjectID
	// Stream is the object ID of the Stream of the Consumer, StreamSchema
	// the name of its namespace, and StreamName its name.
	Stream       ObjectID
	StreamSchema string
	StreamName   string
	StartAt      ConsumerStartAt
	// StartAtMicros is the time of StartTime, in microseconds since the
	// Unix epoch, and 0 for another StartAt.
	StartAtMicros int64
	// MaxInflightPerTenant is the most events in process for one tenant,
	// and MaxInflight the most for the whole Consumer. A Consumer has one
	// of them, and the other is 0.
	MaxInflightPerTenant uint64
	MaxInflight          uint64
	AckWaitMicros        int64
	MaxDeliver           uint64
	// MaxDefer is the most DEFERs of one event: the next DEFER moves it to
	// the DLQ.
	MaxDefer             uint64
	RetryDelayMinMicros  int64
	RetryDelayMaxMicros  int64
	HasDeadLetterMaxAge  bool
	DeadLetterMaxAge     int64
	HasDeadLetterMaxSize bool
	DeadLetterMaxSize    uint64
	// DeadLetterMaxSizePerTenant is the most bytes of events that the DLQ
	// keeps for one tenant on one shard, at least DeadLetterMaxSizeMinBytes.
	// Only a Consumer of a Stream with TENANT KEY has it.
	HasDeadLetterMaxSizePerTenant bool
	DeadLetterMaxSizePerTenant    uint64
	// Paused is true while PAUSE CONSUMER holds the deliveries of the
	// Consumer. PausedAtMicros is the commit time of that PAUSE CONSUMER, in
	// microseconds since the Unix epoch, and 0 when the Consumer is not
	// paused.
	Paused         bool
	PausedAtMicros int64
}

// AttachedConsumer is a Consumer of a Stream, in the definition of the
// Stream.
type AttachedConsumer struct {
	ID ObjectID
	// Namespace is the namespace of the Consumer, Schema the name of the
	// namespace, and Name the name of the Consumer in it.
	Namespace ObjectID
	Schema    string
	Name      string
}

// Full returns the name of the Consumer with its namespace.
func (a AttachedConsumer) Full() string { return a.Schema + "." + a.Name }

// NewConsumer returns the definition of a new Consumer of the Stream stream,
// which has the name name in the namespace schema, with the object ID 0 and
// MaxDefer ConsumerMaxDeferDefault. A statement sets the other settings.
func NewConsumer(stream ObjectID, schema, name string) *Consumer {
	return &Consumer{Stream: stream, StreamSchema: schema, StreamName: name, MaxDefer: ConsumerMaxDeferDefault}
}

// Object returns the kind and the ID of the Consumer.
func (c *Consumer) Object() NameTarget { return NameTarget{Kind: KindConsumer, ID: c.ID} }

// Clone returns a copy of c that a change can edit while c stays as it is.
func (c *Consumer) Clone() *Consumer {
	d := *c
	return &d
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
	case c.StartAt != StartEarliest && c.StartAt != StartLatest && c.StartAt != StartTime:
		return fmt.Errorf("the consumer %d has a start_at that this build does not know", c.ID)
	case c.StartAt != StartTime && c.StartAtMicros != 0:
		return fmt.Errorf("the consumer %d starts at no time and has the time %d", c.ID, c.StartAtMicros)
	case (c.MaxInflightPerTenant == 0) == (c.MaxInflight == 0):
		return fmt.Errorf("the consumer %d has a max_inflight_per_tenant of %d and a max_inflight of %d, and has one of them", c.ID, c.MaxInflightPerTenant, c.MaxInflight)
	case !c.Paused && c.PausedAtMicros != 0:
		return fmt.Errorf("the consumer %d is not paused and has the paused time %d", c.ID, c.PausedAtMicros)
	case c.HasDeadLetterMaxSizePerTenant && c.MaxInflightPerTenant == 0:
		return fmt.Errorf("the consumer %d has a dead_letter_max_size_per_tenant and a stream without TENANT KEY", c.ID)
	}
	return delivery{
		maxInflightPerTenant: c.MaxInflightPerTenant, maxInflight: c.MaxInflight,
		ackWaitMicros: c.AckWaitMicros, maxDeliver: c.MaxDeliver, maxDefer: c.MaxDefer,
		retryDelayMinMicros: c.RetryDelayMinMicros, retryDelayMaxMicros: c.RetryDelayMaxMicros,
		hasDeadLetterMaxAge: c.HasDeadLetterMaxAge, deadLetterMaxAge: c.DeadLetterMaxAge,
		hasDeadLetterMaxSize: c.HasDeadLetterMaxSize, deadLetterMaxSize: c.DeadLetterMaxSize,
		hasDeadLetterMaxSizePerTenant: c.HasDeadLetterMaxSizePerTenant, deadLetterMaxSizePerTenant: c.DeadLetterMaxSizePerTenant,
	}.validate(fmt.Sprintf("the consumer %d", c.ID))
}

// delivery is the settings of the deliveries of a Consumer or of a Queue,
// which share their bounds.
type delivery struct {
	maxInflightPerTenant, maxInflight        uint64
	ackWaitMicros                            int64
	maxDeliver, maxDefer                     uint64
	retryDelayMinMicros, retryDelayMaxMicros int64
	hasDeadLetterMaxAge                      bool
	deadLetterMaxAge                         int64
	hasDeadLetterMaxSize                     bool
	deadLetterMaxSize                        uint64
	hasDeadLetterMaxSizePerTenant            bool
	deadLetterMaxSizePerTenant               uint64
}

// validate checks that each setting of d, the settings of the object that
// owner names, is within its bounds. A max_inflight_per_tenant or a
// max_inflight of 0 is one that the object does not have.
func (d delivery) validate(owner string) error {
	switch {
	case d.maxInflightPerTenant != 0 && (d.maxInflightPerTenant < ConsumerMaxInflightMin || d.maxInflightPerTenant > ConsumerMaxInflightPerTenantMax):
		return fmt.Errorf("%s has a max_inflight_per_tenant of %d", owner, d.maxInflightPerTenant)
	case d.maxInflight != 0 && (d.maxInflight < ConsumerMaxInflightMin || d.maxInflight > ConsumerMaxInflightMax):
		return fmt.Errorf("%s has a max_inflight of %d", owner, d.maxInflight)
	case d.ackWaitMicros < ConsumerAckWaitMinMicros || d.ackWaitMicros > ConsumerAckWaitMaxMicros:
		return fmt.Errorf("%s has an ack_wait of %d microseconds", owner, d.ackWaitMicros)
	case d.maxDeliver < ConsumerMaxDeliverMin || d.maxDeliver > ConsumerMaxDeliverMax:
		return fmt.Errorf("%s has a max_deliver of %d", owner, d.maxDeliver)
	case d.maxDefer < ConsumerMaxDeferMin || d.maxDefer > ConsumerMaxDeferMax:
		return fmt.Errorf("%s has a max_defer of %d", owner, d.maxDefer)
	case d.retryDelayMinMicros < ConsumerRetryDelayMinMicros || d.retryDelayMaxMicros > ConsumerRetryDelayMaxMicros || d.retryDelayMinMicros > d.retryDelayMaxMicros:
		return fmt.Errorf("%s has the retry delays from %d to %d microseconds", owner, d.retryDelayMinMicros, d.retryDelayMaxMicros)
	case d.hasDeadLetterMaxAge && d.deadLetterMaxAge < DeadLetterMaxAgeMinMicros || !d.hasDeadLetterMaxAge && d.deadLetterMaxAge != 0:
		return fmt.Errorf("%s has a dead_letter_max_age of %d microseconds", owner, d.deadLetterMaxAge)
	case d.hasDeadLetterMaxSize && d.deadLetterMaxSize < DeadLetterMaxSizeMinBytes || !d.hasDeadLetterMaxSize && d.deadLetterMaxSize != 0:
		return fmt.Errorf("%s has a dead_letter_max_size of %d bytes", owner, d.deadLetterMaxSize)
	case d.hasDeadLetterMaxSizePerTenant && d.deadLetterMaxSizePerTenant < DeadLetterMaxSizeMinBytes || !d.hasDeadLetterMaxSizePerTenant && d.deadLetterMaxSizePerTenant != 0:
		return fmt.Errorf("%s has a dead_letter_max_size_per_tenant of %d bytes", owner, d.deadLetterMaxSizePerTenant)
	}
	return nil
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
		StartAtMicros:          c.StartAtMicros,
		MaxInflightPerTenant:   c.MaxInflightPerTenant,
		MaxInflight:            c.MaxInflight,
		AckWaitMicros:          c.AckWaitMicros,
		MaxDeliver:             c.MaxDeliver,
		MaxDefer:               c.MaxDefer,
		RetryDelayMinMicros:    c.RetryDelayMinMicros,
		RetryDelayMaxMicros:    c.RetryDelayMaxMicros,
		HasDeadLetterMaxAge:    c.HasDeadLetterMaxAge,
		DeadLetterMaxAgeMicros: c.DeadLetterMaxAge,
		HasDeadLetterMaxSize:   c.HasDeadLetterMaxSize,
		DeadLetterMaxSizeBytes: c.DeadLetterMaxSize,
		Paused:                 c.Paused,
		PausedAtMicros:         c.PausedAtMicros,

		HasDeadLetterMaxSizePerTenant:   c.HasDeadLetterMaxSizePerTenant,
		DeadLetterMaxSizePerTenantBytes: c.DeadLetterMaxSizePerTenant,
	}
	switch c.StartAt {
	case StartEarliest:
		msg.StartAtKind = internalv1.ConsumerStartAt_CONSUMER_START_AT_EARLIEST
	case StartLatest:
		msg.StartAtKind = internalv1.ConsumerStartAt_CONSUMER_START_AT_LATEST
	case StartTime:
		msg.StartAtKind = internalv1.ConsumerStartAt_CONSUMER_START_AT_TIME
	}
	return msg
}

// consumer returns the definition of the Consumer id in msg. A start that
// this build does not know stays 0, which validate refuses.
func consumer(id ObjectID, msg *internalv1.ConsumerDescriptor) *Consumer {
	c := &Consumer{
		ID:                   id,
		Stream:               ObjectID(msg.GetStreamId()),
		StreamSchema:         msg.GetStreamSchema(),
		StreamName:           msg.GetStreamName(),
		StartAtMicros:        msg.GetStartAtMicros(),
		MaxInflightPerTenant: msg.GetMaxInflightPerTenant(),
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

		HasDeadLetterMaxSizePerTenant: msg.GetHasDeadLetterMaxSizePerTenant(),
		DeadLetterMaxSizePerTenant:    msg.GetDeadLetterMaxSizePerTenantBytes(),
	}
	switch msg.GetStartAtKind() {
	case internalv1.ConsumerStartAt_CONSUMER_START_AT_EARLIEST:
		c.StartAt = StartEarliest
	case internalv1.ConsumerStartAt_CONSUMER_START_AT_LATEST:
		c.StartAt = StartLatest
	case internalv1.ConsumerStartAt_CONSUMER_START_AT_TIME:
		c.StartAt = StartTime
	case internalv1.ConsumerStartAt_CONSUMER_START_AT_UNSPECIFIED:
	}
	return c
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
		out[i] = AttachedConsumer{
			ID:        ObjectID(m.GetConsumerId()),
			Namespace: ObjectID(m.GetNamespaceId()),
			Schema:    m.GetSchemaName(),
			Name:      m.GetConsumerName(),
		}
	}
	return out
}
