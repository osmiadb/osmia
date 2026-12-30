package catalog

import (
	"fmt"
	"math"
	"time"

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
	// CompletedMaxAge is how long completed_events() keeps a terminal record,
	// in microseconds; 0 disables recording. When absent, the object's default
	// applies (24 hours for Consumer/Queue, 7 days for Schedule).
	CompletedMaxAge opt.Val[ids.DurationMicros]
	// CompletedMaxSize is the most bytes of 0x02 completed_event records kept
	// on one shard. When absent, CompletedMaxSizeDefaultBytes (64 MiB) applies.
	CompletedMaxSize opt.Val[uint64]
}

// CompletedMaxAgeOr returns CompletedMaxAge when set, or def when absent.
func (d DeliveryPolicy) CompletedMaxAgeOr(def ids.DurationMicros) ids.DurationMicros {
	if age, ok := d.CompletedMaxAge.Get(); ok {
		return age
	}
	return def
}

// EffectiveCompletedMaxSize returns CompletedMaxSize when set, or
// CompletedMaxSizeDefaultBytes when absent.
func (d DeliveryPolicy) EffectiveCompletedMaxSize() uint64 {
	if size, ok := d.CompletedMaxSize.Get(); ok {
		return size
	}
	return CompletedMaxSizeDefaultBytes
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
	if age, ok := d.CompletedMaxAge.Get(); ok && age < 0 {
		return fmt.Errorf("%s has a completed_max_age of %d microseconds", owner, age)
	}
	if size, ok := d.CompletedMaxSize.Get(); ok && size < CompletedMaxSizeMinBytes {
		return fmt.Errorf("%s has a completed_max_bytes of %d bytes", owner, size)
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
// that it marks as missing. Absent optional completed_max_age_micros and
// completed_max_size_bytes fields take defaultCompletedMaxAge and
// CompletedMaxSizeDefaultBytes, while an explicit 0 is preserved.
func deliveryPolicy(owner string, msg deliveryMessage, defaultCompletedMaxAge ids.DurationMicros, rawCompletedAge *int64, rawCompletedSize *uint64) (DeliveryPolicy, error) {
	age, err := present(owner, "dead_letter_max_age", msg.GetHasDeadLetterMaxAge(), ids.DurationMicros(msg.GetDeadLetterMaxAgeMicros()))
	if err != nil {
		return DeliveryPolicy{}, err
	}
	size, err := present(owner, "dead_letter_max_bytes", msg.GetHasDeadLetterMaxSize(), msg.GetDeadLetterMaxSizeBytes())
	if err != nil {
		return DeliveryPolicy{}, err
	}
	completedAge := defaultCompletedMaxAge
	if rawCompletedAge != nil {
		completedAge = ids.DurationMicros(*rawCompletedAge)
	}
	completedSize := CompletedMaxSizeDefaultBytes
	if rawCompletedSize != nil {
		completedSize = *rawCompletedSize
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
		CompletedMaxAge:   opt.Some(completedAge),
		CompletedMaxSize:  opt.Some(completedSize),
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

// CommitStamp is a time of a definition that a transaction writes: a time
// that is known, or the commit time of the transaction, which the commit
// sets. The statements of the transaction read the stamp at the commit, so a
// later statement of the same transaction that keeps the time also keeps the
// time of the commit. No committed definition has a stamp at the commit.
type CommitStamp struct {
	at       ids.EpochMicros
	atCommit bool
}

// StampAt returns the stamp of the known time t.
func StampAt(t ids.EpochMicros) CommitStamp { return CommitStamp{at: t} }

// StampAtCommit returns the stamp that the commit of the transaction sets
// to its commit time.
func StampAtCommit() CommitStamp { return CommitStamp{atCommit: true} }

// Time returns the time of c. It returns false for a stamp at the commit.
func (c CommitStamp) Time() (ids.EpochMicros, bool) { return c.at, !c.atCommit }

// AtCommit reports whether the commit sets the time of c.
func (c CommitStamp) AtCommit() bool { return c.atCommit }

// commit returns c with the commit time commitTime in the place of a stamp
// at the commit.
func (c CommitStamp) commit(commitTime time.Time) CommitStamp {
	if c.atCommit {
		return StampAt(ids.EpochMicrosOf(commitTime))
	}
	return c
}

// atCommitMicros is the time of a stamp at the commit in a message. A time
// field of a message is fixed-size, so the definition with the commit time
// has the size of the definition with the stamp at the commit.
const atCommitMicros int64 = math.MinInt64

// micros returns c as a message holds it.
func (c CommitStamp) micros() int64 {
	if c.atCommit {
		return atCommitMicros
	}
	return int64(c.at)
}

// commitStamp returns the stamp that a message holds as micros.
func commitStamp(micros int64) CommitStamp {
	if micros == atCommitMicros {
		return StampAtCommit()
	}
	return StampAt(ids.EpochMicros(micros))
}
