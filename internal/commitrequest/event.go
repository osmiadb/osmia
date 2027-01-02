package commitrequest

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// DomainKind identifies the commit-point domain that owns a DomainOp or
// emitted event entry.
type DomainKind uint8

const (
	// DomainLegacyStream identifies operations and emits owned by the legacy
	// Stream, Queue, Consumer, Schedule, and Outbox path.
	DomainLegacyStream DomainKind = 0
	// DomainEvent identifies operations and emits owned by the EVENT
	// append-only fact log domain extension.
	DomainEvent DomainKind = 1
)

// String returns the readable name of k.
func (k DomainKind) String() string {
	switch k {
	case DomainLegacyStream:
		return "legacy_stream"
	case DomainEvent:
		return "event"
	default:
		return "unknown"
	}
}

// DomainOp is an operation handled by a commit-point domain extension outside
// internal/adjudicator. Its concrete variants use value receivers; error-
// returning type switches must still include a fail-closed default branch to
// reject typed-nil pointer values.
//
//sumtype:decl
type DomainOp interface {
	Domain() DomainKind
	ObjectID() ids.ObjectID
	RunsAlone() bool
	IsTransitionOnly() bool
	AssignsEmit() bool
	DefaultDiskFullPolicy() DiskFullPolicy
	isDomainOp()
}

// EventLimits holds the retention and capacity limits of an EVENT log on one
// shard. Absent fields mean no limit.
type EventLimits struct {
	MaxAge           opt.Val[ids.DurationMicros]
	MaxSize          opt.Val[uint64]
	MaxSizePerTenant opt.Val[uint64]
}

// EventEmit appends one event to an EVENT log.
type EventEmit struct {
	Event   ids.ObjectID
	Name    dberr.Ident
	Limits  EventLimits
	Payload logentry.StreamEvent
}

func (EventEmit) Domain() DomainKind                    { return DomainEvent }
func (op EventEmit) ObjectID() ids.ObjectID             { return op.Event }
func (EventEmit) RunsAlone() bool                       { return false }
func (EventEmit) IsTransitionOnly() bool                { return false }
func (EventEmit) AssignsEmit() bool                     { return true }
func (EventEmit) DefaultDiskFullPolicy() DiskFullPolicy { return DiskFullRejectClient }
func (EventEmit) isDomainOp()                           {}

// EventTruncate deletes every event of one tenant (or NoTenant) in an EVENT
// log while preserving sequence numbers.
type EventTruncate struct {
	Event  ids.ObjectID
	Tenant keyspace.Tenant
}

func (EventTruncate) Domain() DomainKind                    { return DomainEvent }
func (op EventTruncate) ObjectID() ids.ObjectID             { return op.Event }
func (EventTruncate) RunsAlone() bool                       { return false }
func (EventTruncate) IsTransitionOnly() bool                { return false }
func (EventTruncate) AssignsEmit() bool                     { return false }
func (EventTruncate) DefaultDiskFullPolicy() DiskFullPolicy { return DiskFullAdmitClient }
func (EventTruncate) isDomainOp()                           {}

// EventPurgeTenant deletes every event and tenant key of one tenant in an
// EVENT log while preserving sequence numbers.
type EventPurgeTenant struct {
	Event        ids.ObjectID
	TenantTypeID ids.TenantTypeID
	Tenant       string
}

func (EventPurgeTenant) Domain() DomainKind                    { return DomainEvent }
func (op EventPurgeTenant) ObjectID() ids.ObjectID             { return op.Event }
func (EventPurgeTenant) RunsAlone() bool                       { return false }
func (EventPurgeTenant) IsTransitionOnly() bool                { return false }
func (EventPurgeTenant) AssignsEmit() bool                     { return false }
func (EventPurgeTenant) DefaultDiskFullPolicy() DiskFullPolicy { return DiskFullAdmitClient }
func (EventPurgeTenant) isDomainOp()                           {}

// EventExpire deletes up to MaxExpiredEvents events older than MaxAgeMicros
// in an EVENT log. It writes no entry when nothing expires.
type EventExpire struct {
	Event        ids.ObjectID
	MaxAgeMicros ids.DurationMicros
}

func (EventExpire) Domain() DomainKind                    { return DomainEvent }
func (op EventExpire) ObjectID() ids.ObjectID             { return op.Event }
func (EventExpire) RunsAlone() bool                       { return false }
func (EventExpire) IsTransitionOnly() bool                { return true }
func (EventExpire) AssignsEmit() bool                     { return false }
func (EventExpire) DefaultDiskFullPolicy() DiskFullPolicy { return DiskFullAllowInternal }
func (EventExpire) isDomainOp()                           {}

// DefaultDomainDiskFullPolicy resolves the disk-full policy for DomainOps by
// combining every operation's compile-time policy under StrictestDiskFullPolicy.
// It returns DiskFullPolicyUnset when ops is empty or contains a nil element.
func DefaultDomainDiskFullPolicy(ops []DomainOp) DiskFullPolicy {
	if len(ops) == 0 || ops[0] == nil {
		return DiskFullPolicyUnset
	}
	out := ops[0].DefaultDiskFullPolicy()
	for _, op := range ops[1:] {
		if op == nil {
			return DiskFullPolicyUnset
		}
		out = StrictestDiskFullPolicy(out, op.DefaultDiskFullPolicy())
	}
	return out
}
