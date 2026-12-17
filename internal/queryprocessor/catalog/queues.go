package catalog

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// Queue is the definition of a Queue: a typed work queue whose events one
// competing delivery state consumes, with its own DLQ. It has the limits of
// the size of a Stream, without max_age and on_full, and the settings of the
// deliveries of a Consumer, without start_at. A limit that the Queue does not
// have has its Has field false and its value 0. Each time is in
// microseconds, and each size in bytes.
type Queue struct {
	// ID is the object ID of the Queue. It is the part of the descriptor key,
	// and not a part of the value.
	ID ObjectID
	// Schema is the definition of the events of the Queue.
	Schema EventSchema
	// MaxSizeBytes is the most bytes of events that the Queue keeps on one
	// shard, and MaxSizePerTenantBytes the most that it keeps for one
	// tenant, each at least StreamMaxSizeMinBytes. Only a Queue with TENANT
	// KEY has MaxSizePerTenantBytes.
	HasMaxSize            bool
	MaxSizeBytes          uint64
	HasMaxSizePerTenant   bool
	MaxSizePerTenantBytes uint64
	// MaxInflightPerTenant is the most events in process for one tenant of
	// a Queue with TENANT KEY, and MaxInflight the most for a Queue without
	// it. The other is 0.
	MaxInflightPerTenant uint64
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
	// DeadLetterMaxSizePerTenant is the most bytes of events that the DLQ
	// keeps for one tenant on one shard. Only a Queue with TENANT KEY has
	// it.
	HasDeadLetterMaxSizePerTenant bool
	DeadLetterMaxSizePerTenant    uint64
	// Paused is true while PAUSE QUEUE holds the deliveries of the Queue.
	// PausedAtMicros is the commit time of that PAUSE QUEUE, in
	// microseconds since the Unix epoch, and 0 when the Queue is not
	// paused.
	Paused         bool
	PausedAtMicros int64
}

// Object returns the kind and the ID of the Queue.
func (q *Queue) Object() NameTarget { return NameTarget{Kind: KindQueue, ID: q.ID} }

// Clone returns a copy of q that a change can edit while q stays as it is.
func (q *Queue) Clone() *Queue {
	c := *q
	c.Schema = q.Schema.Clone()
	return &c
}

// validate checks that q is a definition that a build can read and write:
// it has an object ID and a valid EventSchema, each size limit that it has is
// at least StreamMaxSizeMinBytes and each that it does not have is 0, it has
// max_size_per_tenant and max_inflight_per_tenant only with TENANT KEY and
// max_inflight only without it, and each setting of its deliveries is within
// the bounds of the settings of a Consumer.
func (q *Queue) validate() error {
	if q.ID == 0 {
		return fmt.Errorf("the queue has the object ID 0")
	}
	owner := fmt.Sprintf("the queue %d", q.ID)
	if err := q.Schema.validate(owner); err != nil {
		return err
	}
	for _, l := range []struct {
		name  string
		has   bool
		bytes uint64
	}{{"max_size", q.HasMaxSize, q.MaxSizeBytes}, {"max_size_per_tenant", q.HasMaxSizePerTenant, q.MaxSizePerTenantBytes}} {
		switch {
		case l.has && l.bytes < StreamMaxSizeMinBytes:
			return fmt.Errorf("%s has a %s of %d bytes, less than the lowest %d", owner, l.name, l.bytes, StreamMaxSizeMinBytes)
		case !l.has && l.bytes != 0:
			return fmt.Errorf("%s has no %s and a %s of %d bytes", owner, l.name, l.name, l.bytes)
		}
	}
	tenant := q.Schema.HasTenant()
	switch {
	case !q.Paused && q.PausedAtMicros != 0:
		return fmt.Errorf("%s is not paused and has the paused time %d", owner, q.PausedAtMicros)
	case q.HasMaxSizePerTenant && !tenant:
		return fmt.Errorf("%s has a max_size_per_tenant and no TENANT KEY", owner)
	case q.HasDeadLetterMaxSizePerTenant && !tenant:
		return fmt.Errorf("%s has a dead_letter_max_size_per_tenant and no TENANT KEY", owner)
	case tenant && (q.MaxInflightPerTenant == 0 || q.MaxInflight != 0):
		return fmt.Errorf("%s has TENANT KEY, a max_inflight_per_tenant of %d, and a max_inflight of %d", owner, q.MaxInflightPerTenant, q.MaxInflight)
	case !tenant && (q.MaxInflight == 0 || q.MaxInflightPerTenant != 0):
		return fmt.Errorf("%s has no TENANT KEY, a max_inflight_per_tenant of %d, and a max_inflight of %d", owner, q.MaxInflightPerTenant, q.MaxInflight)
	}
	return delivery{
		maxInflightPerTenant: q.MaxInflightPerTenant, maxInflight: q.MaxInflight,
		ackWaitMicros: q.AckWaitMicros, maxDeliver: q.MaxDeliver, maxDefer: q.MaxDefer,
		retryDelayMinMicros: q.RetryDelayMinMicros, retryDelayMaxMicros: q.RetryDelayMaxMicros,
		hasDeadLetterMaxAge: q.HasDeadLetterMaxAge, deadLetterMaxAge: q.DeadLetterMaxAge,
		hasDeadLetterMaxSize: q.HasDeadLetterMaxSize, deadLetterMaxSize: q.DeadLetterMaxSize,
		hasDeadLetterMaxSizePerTenant: q.HasDeadLetterMaxSizePerTenant, deadLetterMaxSizePerTenant: q.DeadLetterMaxSizePerTenant,
	}.validate(owner)
}

// queueMessage returns the message of the definition q, which is valid.
func queueMessage(q *Queue) *internalv1.QueueDescriptor {
	return &internalv1.QueueDescriptor{
		Schema:                 eventSchemaMessage(q.Schema),
		HasMaxSize:             q.HasMaxSize,
		MaxSizeBytes:           q.MaxSizeBytes,
		HasMaxSizePerTenant:    q.HasMaxSizePerTenant,
		MaxSizePerTenantBytes:  q.MaxSizePerTenantBytes,
		MaxInflightPerTenant:   q.MaxInflightPerTenant,
		MaxInflight:            q.MaxInflight,
		AckWaitMicros:          q.AckWaitMicros,
		MaxDeliver:             q.MaxDeliver,
		MaxDefer:               q.MaxDefer,
		RetryDelayMinMicros:    q.RetryDelayMinMicros,
		RetryDelayMaxMicros:    q.RetryDelayMaxMicros,
		HasDeadLetterMaxAge:    q.HasDeadLetterMaxAge,
		DeadLetterMaxAgeMicros: q.DeadLetterMaxAge,
		HasDeadLetterMaxSize:   q.HasDeadLetterMaxSize,
		DeadLetterMaxSizeBytes: q.DeadLetterMaxSize,
		Paused:                 q.Paused,
		PausedAtMicros:         q.PausedAtMicros,

		HasDeadLetterMaxSizePerTenant:   q.HasDeadLetterMaxSizePerTenant,
		DeadLetterMaxSizePerTenantBytes: q.DeadLetterMaxSizePerTenant,
	}
}

// queue returns the definition of the Queue id in msg. It fails when a
// column of its events has a type that this build does not know.
func queue(id ObjectID, msg *internalv1.QueueDescriptor) (*Queue, error) {
	schema, err := eventSchema(fmt.Sprintf("the queue %d", id), msg.GetSchema())
	if err != nil {
		return nil, err
	}
	return &Queue{
		ID:                    id,
		Schema:                schema,
		HasMaxSize:            msg.GetHasMaxSize(),
		MaxSizeBytes:          msg.GetMaxSizeBytes(),
		HasMaxSizePerTenant:   msg.GetHasMaxSizePerTenant(),
		MaxSizePerTenantBytes: msg.GetMaxSizePerTenantBytes(),
		MaxInflightPerTenant:  msg.GetMaxInflightPerTenant(),
		MaxInflight:           msg.GetMaxInflight(),
		AckWaitMicros:         msg.GetAckWaitMicros(),
		MaxDeliver:            msg.GetMaxDeliver(),
		MaxDefer:              msg.GetMaxDefer(),
		RetryDelayMinMicros:   msg.GetRetryDelayMinMicros(),
		RetryDelayMaxMicros:   msg.GetRetryDelayMaxMicros(),
		HasDeadLetterMaxAge:   msg.GetHasDeadLetterMaxAge(),
		DeadLetterMaxAge:      msg.GetDeadLetterMaxAgeMicros(),
		HasDeadLetterMaxSize:  msg.GetHasDeadLetterMaxSize(),
		DeadLetterMaxSize:     msg.GetDeadLetterMaxSizeBytes(),
		Paused:                msg.GetPaused(),
		PausedAtMicros:        msg.GetPausedAtMicros(),

		HasDeadLetterMaxSizePerTenant: msg.GetHasDeadLetterMaxSizePerTenant(),
		DeadLetterMaxSizePerTenant:    msg.GetDeadLetterMaxSizePerTenantBytes(),
	}, nil
}
