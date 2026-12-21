package catalog

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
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
	StartAt      ConsumerStartAt
	// StartAtMicros is the time of StartTime, in microseconds since the
	// Unix epoch, and 0 for another StartAt.
	StartAtMicros ids.EpochMicros
	DeliveryPolicy
	TenantDeliveryLimits
	// Paused is true while PAUSE CONSUMER holds the deliveries of the
	// Consumer. PausedAtMicros is the commit time of that PAUSE CONSUMER, in
	// microseconds since the Unix epoch, and 0 when the Consumer is not
	// paused.
	Paused         bool
	PausedAtMicros ids.EpochMicros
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
// MaxDefer ConsumerMaxDeferDefault. A statement sets the other settings.
func NewConsumer(stream ObjectID, schema, name string) *Consumer {
	return &Consumer{Stream: stream, StreamSchema: schema, StreamName: name, DeliveryPolicy: DeliveryPolicy{MaxDefer: ConsumerMaxDeferDefault}}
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
	case c.MaxInflightPerTenant.IsSome() == c.MaxInflight.IsSome():
		return fmt.Errorf("the consumer %d has a max_inflight_per_tenant of %d and a max_inflight of %d, and has one of them", c.ID, orZero(c.MaxInflightPerTenant), orZero(c.MaxInflight))
	case !c.Paused && c.PausedAtMicros != 0:
		return fmt.Errorf("the consumer %d is not paused and has the paused time %d", c.ID, c.PausedAtMicros)
	case c.DeadLetterMaxSizePerTenant.IsSome() && !c.MaxInflightPerTenant.IsSome():
		return fmt.Errorf("the consumer %d has a dead_letter_max_size_per_tenant and a stream without TENANT KEY", c.ID)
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
		StartAtMicros:          int64(c.StartAtMicros),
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
		Paused:                 c.Paused,
		PausedAtMicros:         int64(c.PausedAtMicros),

		HasDeadLetterMaxSizePerTenant:   c.DeadLetterMaxSizePerTenant.IsSome(),
		DeadLetterMaxSizePerTenantBytes: orZero(c.DeadLetterMaxSizePerTenant),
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
// this build does not know stays 0, which validate refuses. It fails when
// msg has the value of a setting that it marks as missing.
func consumer(id ObjectID, msg *internalv1.ConsumerDescriptor) (*Consumer, error) {
	owner := fmt.Sprintf("the consumer %d", id)
	policy, err := deliveryPolicy(owner, msg)
	if err != nil {
		return nil, err
	}
	limits, err := tenantDeliveryLimits(owner, msg)
	if err != nil {
		return nil, err
	}
	c := &Consumer{
		ID:                   id,
		Stream:               ObjectID(msg.GetStreamId()),
		StreamSchema:         msg.GetStreamSchema(),
		StreamName:           msg.GetStreamName(),
		StartAtMicros:        ids.EpochMicros(msg.GetStartAtMicros()),
		DeliveryPolicy:       policy,
		TenantDeliveryLimits: limits,
		Paused:               msg.GetPaused(),
		PausedAtMicros:       ids.EpochMicros(msg.GetPausedAtMicros()),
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
