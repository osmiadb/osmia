package catalog

import (
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// DeliveryPolicy is the settings of the deliveries of a Consumer, of a
// Queue, and of a Schedule, which share their bounds. A setting that the
// object does not have holds no value.
type DeliveryPolicy struct {
	// MaxInflight is the most events in process for the whole object. A
	// Schedule always has it. A Consumer and a Queue have it, or
	// TenantDeliveryLimits.MaxInflightPerTenant, and not both.
	MaxInflight opt.Val[uint64]
	AckWait     ids.DurationMicros
	MaxDeliver  uint64
	// MaxDefer is the most DEFERs of one event: the next DEFER moves it to
	// the DLQ.
	MaxDefer                     uint64
	RetryDelayMin, RetryDelayMax ids.DurationMicros
	// DeadLetterMaxAge is the longest time that the DLQ keeps an event, and
	// DeadLetterMaxSize the most bytes of events that it keeps on one shard.
	DeadLetterMaxAge  opt.Val[ids.DurationMicros]
	DeadLetterMaxSize opt.Val[uint64]
}

// TenantDeliveryLimits is the settings of the deliveries that hold for one
// tenant. Only a Consumer and a Queue have them, and only with TENANT KEY on
// their events.
type TenantDeliveryLimits struct {
	// MaxInflightPerTenant is the most events in process for one tenant.
	MaxInflightPerTenant opt.Val[uint64]
	// DeadLetterMaxSizePerTenant is the most bytes of events that the DLQ
	// keeps for one tenant on one shard.
	DeadLetterMaxSizePerTenant opt.Val[uint64]
}

// validate checks that each setting of d, the settings of the object that
// owner names, is within its bounds.
func (d DeliveryPolicy) validate(owner string) error {
	if n, ok := d.MaxInflight.Get(); ok && (n < ConsumerMaxInflightMin || n > ConsumerMaxInflightMax) {
		return fmt.Errorf("%s has a max_delivering of %d", owner, n)
	}
	switch {
	case d.AckWait < ConsumerAckWaitMinMicros || d.AckWait > ConsumerAckWaitMaxMicros:
		return fmt.Errorf("%s has an ack_wait of %d microseconds", owner, d.AckWait)
	case d.MaxDeliver < ConsumerMaxDeliverMin || d.MaxDeliver > ConsumerMaxDeliverMax:
		return fmt.Errorf("%s has a max_deliver of %d", owner, d.MaxDeliver)
	case d.MaxDefer < ConsumerMaxDeferMin || d.MaxDefer > ConsumerMaxDeferMax:
		return fmt.Errorf("%s has a max_defer of %d", owner, d.MaxDefer)
	case d.RetryDelayMin < ConsumerRetryDelayMinMicros || d.RetryDelayMax > ConsumerRetryDelayMaxMicros || d.RetryDelayMin > d.RetryDelayMax:
		return fmt.Errorf("%s has the retry delays from %d to %d microseconds", owner, d.RetryDelayMin, d.RetryDelayMax)
	}
	if age, ok := d.DeadLetterMaxAge.Get(); ok && age < DeadLetterMaxAgeMinMicros {
		return fmt.Errorf("%s has a dead_letter_max_age of %d microseconds", owner, age)
	}
	if size, ok := d.DeadLetterMaxSize.Get(); ok && size < DeadLetterMaxSizeMinBytes {
		return fmt.Errorf("%s has a dead_letter_max_bytes of %d bytes", owner, size)
	}
	return nil
}

// validate checks that each limit of l, the limits of the object that owner
// names, is within its bounds.
func (l TenantDeliveryLimits) validate(owner string) error {
	if n, ok := l.MaxInflightPerTenant.Get(); ok && (n < ConsumerMaxInflightMin || n > ConsumerMaxInflightPerTenantMax) {
		return fmt.Errorf("%s has a max_delivering_per_tenant of %d", owner, n)
	}
	if size, ok := l.DeadLetterMaxSizePerTenant.Get(); ok && size < DeadLetterMaxSizeMinBytes {
		return fmt.Errorf("%s has a dead_letter_max_bytes_per_tenant of %d bytes", owner, size)
	}
	return nil
}

// deliveryMessage is the fields of the settings of the deliveries that the
// messages of a Consumer, of a Queue, and of a Schedule share.
type deliveryMessage interface {
	GetMaxInflight() uint64
	GetAckWaitMicros() int64
	GetMaxDeliver() uint64
	GetMaxDefer() uint64
	GetRetryDelayMinMicros() int64
	GetRetryDelayMaxMicros() int64
	GetHasDeadLetterMaxAge() bool
	GetDeadLetterMaxAgeMicros() int64
	GetHasDeadLetterMaxSize() bool
	GetDeadLetterMaxSizeBytes() uint64
}

// deliveryPolicy returns the settings of the deliveries in msg, of the
// object that owner names. It fails when msg has the value of a setting
// that it marks as missing.
func deliveryPolicy(owner string, msg deliveryMessage) (DeliveryPolicy, error) {
	age, err := present(owner, "dead_letter_max_age", msg.GetHasDeadLetterMaxAge(), ids.DurationMicros(msg.GetDeadLetterMaxAgeMicros()))
	if err != nil {
		return DeliveryPolicy{}, err
	}
	size, err := present(owner, "dead_letter_max_bytes", msg.GetHasDeadLetterMaxSize(), msg.GetDeadLetterMaxSizeBytes())
	if err != nil {
		return DeliveryPolicy{}, err
	}
	return DeliveryPolicy{
		MaxInflight:       nonZero(msg.GetMaxInflight()),
		AckWait:           ids.DurationMicros(msg.GetAckWaitMicros()),
		MaxDeliver:        msg.GetMaxDeliver(),
		MaxDefer:          msg.GetMaxDefer(),
		RetryDelayMin:     ids.DurationMicros(msg.GetRetryDelayMinMicros()),
		RetryDelayMax:     ids.DurationMicros(msg.GetRetryDelayMaxMicros()),
		DeadLetterMaxAge:  age,
		DeadLetterMaxSize: size,
	}, nil
}

// tenantDeliveryMessage is the fields of the limits for one tenant that the
// messages of a Consumer and of a Queue share.
type tenantDeliveryMessage interface {
	GetMaxInflightPerTenant() uint64
	GetHasDeadLetterMaxSizePerTenant() bool
	GetDeadLetterMaxSizePerTenantBytes() uint64
}

// tenantDeliveryLimits returns the limits for one tenant in msg, of the
// object that owner names. It fails when msg has the value of a limit that
// it marks as missing.
func tenantDeliveryLimits(owner string, msg tenantDeliveryMessage) (TenantDeliveryLimits, error) {
	size, err := present(owner, "dead_letter_max_bytes_per_tenant", msg.GetHasDeadLetterMaxSizePerTenant(), msg.GetDeadLetterMaxSizePerTenantBytes())
	if err != nil {
		return TenantDeliveryLimits{}, err
	}
	return TenantDeliveryLimits{MaxInflightPerTenant: nonZero(msg.GetMaxInflightPerTenant()), DeadLetterMaxSizePerTenant: size}, nil
}

// present returns v when has is true, and no value otherwise. It fails when
// has is false and v is not the zero value: the message holds a value that
// it marks as missing.
func present[T comparable](owner, name string, has bool, v T) (opt.Val[T], error) {
	var zero T
	switch {
	case has:
		return opt.Some(v), nil
	case v != zero:
		return opt.None[T](), fmt.Errorf("%s has no %s and a %s of %v", owner, name, name, v)
	}
	return opt.None[T](), nil
}

// nonZero returns n, or no value when n is 0, which a message holds for a
// count that the object does not have.
func nonZero(n uint64) opt.Val[uint64] {
	if n == 0 {
		return opt.None[uint64]()
	}
	return opt.Some(n)
}

// orZero returns the value of v, or the zero value when v holds none, as a
// message holds it.
func orZero[T any](v opt.Val[T]) T {
	x, _ := v.Get()
	return x
}

// CommitTime is a time of a definition that a transaction writes: a known
// commit time, or a pending commit time that the commit sets. Its zero value
// is PendingCommitTime, so an unset CommitTime never silently means the Unix
// epoch. The statements of the transaction read the pending CommitTime, so a
// later statement of the same transaction that keeps the time also keeps the
// time of the commit. No committed definition has a pending CommitTime.
type CommitTime struct {
	known opt.Val[ids.EpochMicros]
}

// CommitTimeAt returns the known commit time t.
func CommitTimeAt(t ids.EpochMicros) CommitTime { return CommitTime{known: opt.Some(t)} }

// PendingCommitTime returns the pending commit time that the commit sets to
// its commit time.
func PendingCommitTime() CommitTime { return CommitTime{} }

// Time returns the known time of c, and false when c is pending.
func (c CommitTime) Time() (ids.EpochMicros, bool) { return c.known.Get() }

// IsPending reports whether the commit sets the time of c.
func (c CommitTime) IsPending() bool { return !c.known.IsSome() }

// validate rejects a known CommitTime equal to atCommitMicros, which is the
// wire placeholder of a pending commit time.
func (c CommitTime) validate(owner, field string) error {
	if t, ok := c.known.Get(); ok && int64(t) == atCommitMicros {
		return fmt.Errorf("%s has %s %d, which is reserved for a pending commit time", owner, field, t)
	}
	return nil
}

// atCommitMicros is the wire placeholder of a pending commit time. A time
// field of a message is fixed-size, so the definition with the commit time
// has the same size as the definition with the pending placeholder.
const atCommitMicros int64 = math.MinInt64

// micros returns c as a message holds it.
func (c CommitTime) micros() int64 {
	if t, ok := c.known.Get(); ok {
		return int64(t)
	}
	return atCommitMicros
}

// commitTimeFromMicros returns the CommitTime that a message holds as micros.
func commitTimeFromMicros(micros int64) CommitTime {
	if micros == atCommitMicros {
		return PendingCommitTime()
	}
	return CommitTimeAt(ids.EpochMicros(micros))
}
