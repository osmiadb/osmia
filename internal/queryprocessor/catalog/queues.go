package catalog

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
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
	// DeliveryPolicy is the settings of the deliveries of the Queue. A
	// Queue with TENANT KEY has TenantDeliveryLimits.MaxInflightPerTenant
	// and no MaxInflight, and a Queue without it has MaxInflight and no
	// TenantDeliveryLimits.
	DeliveryPolicy
	TenantDeliveryLimits
	// Paused is true while PAUSE QUEUE holds the deliveries of the Queue.
	// PausedAtMicros is the commit time of that PAUSE QUEUE, in
	// microseconds since the Unix epoch, and 0 when the Queue is not
	// paused.
	Paused         bool
	PausedAtMicros ids.EpochMicros
}

// Object returns the kind and the ID of the Queue.
func (q *Queue) Object() NameTarget { return NameTarget{Kind: KindQueue, ID: q.ID} }

// Limits returns the limits of the events of q: a Queue rejects an event
// that a size limit has no room for.
func (q *Queue) Limits() Limits {
	return Limits{
		MaxSize:          sizeLimit(q.HasMaxSize, q.MaxSizeBytes),
		MaxSizePerTenant: sizeLimit(q.HasMaxSizePerTenant, q.MaxSizePerTenantBytes),
		IsQueue:          true,
	}
}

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
	case q.DeadLetterMaxSizePerTenant.IsSome() && !tenant:
		return fmt.Errorf("%s has a dead_letter_max_size_per_tenant and no TENANT KEY", owner)
	case tenant && (!q.MaxInflightPerTenant.IsSome() || q.MaxInflight.IsSome()):
		return fmt.Errorf("%s has TENANT KEY, a max_inflight_per_tenant of %d, and a max_inflight of %d", owner, orZero(q.MaxInflightPerTenant), orZero(q.MaxInflight))
	case !tenant && (!q.MaxInflight.IsSome() || q.MaxInflightPerTenant.IsSome()):
		return fmt.Errorf("%s has no TENANT KEY, a max_inflight_per_tenant of %d, and a max_inflight of %d", owner, orZero(q.MaxInflightPerTenant), orZero(q.MaxInflight))
	}
	if err := q.DeliveryPolicy.validate(owner); err != nil {
		return err
	}
	return q.TenantDeliveryLimits.validate(owner)
}

// queueMessage returns the message of the definition q, which is valid.
func queueMessage(q *Queue) (*internalv1.QueueDescriptor, error) {
	schema, err := eventSchemaMessage(q.Schema)
	if err != nil {
		return nil, err
	}
	return &internalv1.QueueDescriptor{
		Schema:                 schema,
		HasMaxSize:             q.HasMaxSize,
		MaxSizeBytes:           q.MaxSizeBytes,
		HasMaxSizePerTenant:    q.HasMaxSizePerTenant,
		MaxSizePerTenantBytes:  q.MaxSizePerTenantBytes,
		MaxInflightPerTenant:   orZero(q.MaxInflightPerTenant),
		MaxInflight:            orZero(q.MaxInflight),
		AckWaitMicros:          int64(q.AckWait),
		MaxDeliver:             q.MaxDeliver,
		MaxDefer:               q.MaxDefer,
		RetryDelayMinMicros:    int64(q.RetryDelayMin),
		RetryDelayMaxMicros:    int64(q.RetryDelayMax),
		HasDeadLetterMaxAge:    q.DeadLetterMaxAge.IsSome(),
		DeadLetterMaxAgeMicros: int64(orZero(q.DeadLetterMaxAge)),
		HasDeadLetterMaxSize:   q.DeadLetterMaxSize.IsSome(),
		DeadLetterMaxSizeBytes: orZero(q.DeadLetterMaxSize),
		Paused:                 q.Paused,
		PausedAtMicros:         int64(q.PausedAtMicros),

		HasDeadLetterMaxSizePerTenant:   q.DeadLetterMaxSizePerTenant.IsSome(),
		DeadLetterMaxSizePerTenantBytes: orZero(q.DeadLetterMaxSizePerTenant),
	}, nil
}

// queue returns the definition of the Queue id in msg. It fails when a
// column of its events has a type that this build does not know, and when
// msg has the value of a setting that it marks as missing.
func queue(id ObjectID, msg *internalv1.QueueDescriptor) (*Queue, error) {
	owner := fmt.Sprintf("the queue %d", id)
	schema, err := eventSchema(owner, msg.GetSchema())
	if err != nil {
		return nil, err
	}
	policy, err := deliveryPolicy(owner, msg)
	if err != nil {
		return nil, err
	}
	limits, err := tenantDeliveryLimits(owner, msg)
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
		DeliveryPolicy:        policy,
		TenantDeliveryLimits:  limits,
		Paused:                msg.GetPaused(),
		PausedAtMicros:        ids.EpochMicros(msg.GetPausedAtMicros()),
	}, nil
}
