package catalog

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

// Queue is the definition of a Queue: a typed work queue whose events one
// competing delivery state consumes, with its own DLQ. It has the limits of
// the size of a Stream, without max_age and on_full, and the settings of the
// deliveries of a Consumer, without start_at. A limit that the Queue does not
// have holds no value. Each time is in microseconds, and each size in bytes.
type Queue struct {
	// ID is the object ID of the Queue. It is the part of the descriptor key,
	// and not a part of the value.
	ID ObjectID
	// Schema is the definition of the events of the Queue.
	Schema EventSchema
	// MaxSize is the most bytes of events that the Queue keeps on one shard,
	// and MaxSizePerTenant the most that it keeps for one tenant, each at
	// least StreamMaxSizeMinBytes. Only a Queue with TENANT KEY has
	// MaxSizePerTenant.
	MaxSize          opt.Val[uint64]
	MaxSizePerTenant opt.Val[uint64]
	// DeliveryPolicy is the settings of the deliveries of the Queue. A
	// Queue with TENANT KEY has TenantDeliveryLimits.MaxInflightPerTenant
	// and no MaxInflight, and a Queue without it has MaxInflight and no
	// TenantDeliveryLimits.
	DeliveryPolicy
	TenantDeliveryLimits
	// PausedAt is the commit time of the PAUSE QUEUE that holds the
	// deliveries of the Queue, in microseconds since the Unix epoch. It is
	// missing when the Queue is not paused.
	PausedAt opt.Val[ids.EpochMicros]
	// IncomingDeleteHooks lists ID-only ON DELETE EMIT INTO hooks targeting q,
	// sorted strictly by (Table, Hook).
	IncomingDeleteHooks []IncomingDeleteHook
}

// Object returns the kind and the ID of the Queue.
func (q *Queue) Object() NameTarget { return NameTarget{Kind: KindQueue, ID: q.ID} }

// EffectiveCompletedMaxAge returns the completed_max_age of q, falling back
// to ConsumerCompletedMaxAgeDefaultMicros when unset.
func (q *Queue) EffectiveCompletedMaxAge() ids.DurationMicros {
	return q.CompletedMaxAgeOr(ConsumerCompletedMaxAgeDefaultMicros)
}

// Limits returns the limits of the events of q: a Queue rejects an event
// that a size limit has no room for.
func (q *Queue) Limits() Limits {
	return Limits{
		MaxSize:          q.MaxSize,
		MaxSizePerTenant: q.MaxSizePerTenant,
		IsQueue:          true,
	}
}

// Clone returns a copy of q that a change can edit while q stays as it is.
func (q *Queue) Clone() *Queue {
	c := *q
	c.Schema = q.Schema.Clone()
	c.IncomingDeleteHooks = slices.Clone(q.IncomingDeleteHooks)
	return &c
}

// validate checks that q is a definition that a build can read and write:
// it has an object ID and a valid EventSchema, each size limit that it has is
// at least StreamMaxSizeMinBytes and each that it does not have is 0, it has
// max_bytes_per_tenant and max_delivering_per_tenant only with TENANT KEY and
// max_delivering only without it, and each setting of its deliveries is within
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
		name string
		val  opt.Val[uint64]
	}{{"max_bytes", q.MaxSize}, {"max_bytes_per_tenant", q.MaxSizePerTenant}} {
		if bytes, ok := l.val.Get(); ok && bytes < StreamMaxSizeMinBytes {
			return fmt.Errorf("%s has a %s of %d bytes, less than the lowest %d", owner, l.name, bytes, StreamMaxSizeMinBytes)
		}
	}
	tenant := q.Schema.HasTenant()
	switch {
	case q.MaxSizePerTenant.IsSome() && !tenant:
		return fmt.Errorf("%s has a max_bytes_per_tenant and no TENANT KEY", owner)
	case q.DeadLetterMaxSizePerTenant.IsSome() && !tenant:
		return fmt.Errorf("%s has a dead_letter_max_bytes_per_tenant and no TENANT KEY", owner)
	case tenant && (!q.MaxInflightPerTenant.IsSome() || q.MaxInflight.IsSome()):
		return fmt.Errorf("%s has TENANT KEY, a max_delivering_per_tenant of %d, and a max_delivering of %d", owner, orZero(q.MaxInflightPerTenant), orZero(q.MaxInflight))
	case !tenant && (!q.MaxInflight.IsSome() || q.MaxInflightPerTenant.IsSome()):
		return fmt.Errorf("%s has no TENANT KEY, a max_delivering_per_tenant of %d, and a max_delivering of %d", owner, orZero(q.MaxInflightPerTenant), orZero(q.MaxInflight))
	}
	if err := q.DeliveryPolicy.validate(owner); err != nil {
		return err
	}
	if err := validateIncomingDeleteHooks(owner, q.IncomingDeleteHooks); err != nil {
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
		HasMaxSize:             q.MaxSize.IsSome(),
		MaxSizeBytes:           orZero(q.MaxSize),
		HasMaxSizePerTenant:    q.MaxSizePerTenant.IsSome(),
		MaxSizePerTenantBytes:  orZero(q.MaxSizePerTenant),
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
		Paused:                 q.PausedAt.IsSome(),
		PausedAtMicros:         int64(orZero(q.PausedAt)),

		HasDeadLetterMaxSizePerTenant:   q.DeadLetterMaxSizePerTenant.IsSome(),
		DeadLetterMaxSizePerTenantBytes: orZero(q.DeadLetterMaxSizePerTenant),
		CompletedMaxAgeMicros:           new(int64(q.EffectiveCompletedMaxAge())),
		CompletedMaxSizeBytes:           new(q.EffectiveCompletedMaxSize()),
		IncomingDeleteHooks:             incomingDeleteHookMessages(q.IncomingDeleteHooks),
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
	maxSize, err := present(owner, "max_bytes", msg.GetHasMaxSize(), msg.GetMaxSizeBytes())
	if err != nil {
		return nil, err
	}
	maxSizePerTenant, err := present(owner, "max_bytes_per_tenant", msg.GetHasMaxSizePerTenant(), msg.GetMaxSizePerTenantBytes())
	if err != nil {
		return nil, err
	}
	pausedAt, err := present(owner, "paused_at", msg.GetPaused(), ids.EpochMicros(msg.GetPausedAtMicros()))
	if err != nil {
		return nil, err
	}
	policy, err := deliveryPolicy(owner, msg, ConsumerCompletedMaxAgeDefaultMicros, msg.CompletedMaxAgeMicros, msg.CompletedMaxSizeBytes)
	if err != nil {
		return nil, err
	}
	limits, err := tenantDeliveryLimits(owner, msg)
	if err != nil {
		return nil, err
	}
	incomingHooks, err := incomingDeleteHooksOf(msg.GetIncomingDeleteHooks())
	if err != nil {
		return nil, err
	}
	return &Queue{
		ID:                   id,
		Schema:               schema,
		MaxSize:              maxSize,
		MaxSizePerTenant:     maxSizePerTenant,
		DeliveryPolicy:       policy,
		TenantDeliveryLimits: limits,
		PausedAt:             pausedAt,
		IncomingDeleteHooks:  incomingHooks,
	}, nil
}
