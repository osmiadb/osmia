package bind

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A Queue shares the names of a namespace with the tables, the Streams, and
// the Consumers. A statement on a Queue that names another object finds no
// Queue, and a statement on another object that names a Queue finds no such
// object: both fail with OBJECT_NOT_FOUND, with the type of the object that
// the statement wanted. So CREATE CONSUMER ... ON <queue> and SEEK CONSUMER
// <queue> fail with OBJECT_NOT_FOUND: a Queue is its own single consumer.

// CreateQueue is a CREATE QUEUE of a Queue whose name no object has.
type CreateQueue struct {
	// Namespace is the namespace of the Queue, Name the name of the Queue
	// in it, and Full the name with the namespace.
	Namespace  catalog.ObjectID
	Name, Full string
	// Def is the definition of the Queue, with the object ID 0. The Queue
	// gets its object ID when the statement runs.
	Def *catalog.Queue
}

// TruncateQueue is a TRUNCATE QUEUE: the events of the Queue in the
// partition of the transaction go at the commit.
type TruncateQueue struct {
	// ID is the object ID of the Queue, Schema the name of its namespace,
	// Object its name in it, and Name the name with the namespace.
	ID                   catalog.ObjectID
	Schema, Object, Name string
	// Tenant is the tenant of the transaction, whose events go, or the zero
	// Key for a Queue without TENANT KEY.
	Tenant tenant.Key
}

func (*CreateQueue) bound()   {}
func (*TruncateQueue) bound() {}

// queue returns the definition of the Queue name, and the name of its
// namespace. It reads the names and the definition from c. It returns
// OBJECT_NOT_FOUND when the namespace or the Queue does not exist, also when
// the name names another kind of object.
func queue(name *syntax.ObjectName, c catalog.Reader) (*catalog.Queue, string, error) {
	target, nsName, found, err := lookupObject(name, c)
	if err != nil {
		return nil, "", err
	}
	full := nsName + "." + name.Name.Name
	if !found || target.Kind != catalog.KindQueue {
		return nil, "", notFound(catalog.ObjectQueue, full)
	}
	d, found, err := c.Descriptor(target.ID)
	if err != nil {
		return nil, "", err
	}
	q, ok := d.(*catalog.Queue)
	if !found || !ok {
		return nil, "", fmt.Errorf("the name of the queue %d names no definition of a queue", target.ID)
	}
	return q, nsName, nil
}

// bindCreateQueue binds CREATE QUEUE [IF NOT EXISTS] <queue> [(<column,
// constraint, or link>, ...) [TENANT KEY (<column>)]] [WITH (<setting> =
// <value>, ...)]. It reads the names of the namespace and of the Queue
// through Reads, so the transaction reads that the name is not used. With
// IF NOT EXISTS, a name that an object already has binds to Nothing, and the
// statement does not check its definition.
func (b *binder) bindCreateQueue(s *syntax.CreateQueue) (Statement, error) {
	n, err := b.newObject(s.Name, s.IfNotExists, catalog.ObjectQueue)
	if err != nil || n == nil {
		return nothingOr(n, err)
	}
	def := &catalog.Queue{}
	if def.Schema, err = b.eventSchema(&s.EventDef, s.Name, n.full, catalog.KindQueue); err != nil {
		return nil, err
	}
	if err := setEventSettings(def, s.Settings, ddlsettings.Create); err != nil {
		return nil, err
	}
	return &CreateQueue{Namespace: n.ns, Name: n.name, Full: n.full, Def: def}, nil
}

// setQueue sets the settings values of a CREATE QUEUE or an ALTER QUEUE in
// the definition def, by their names, and checks the retry delays of the
// result.
func setQueue(def *catalog.Queue, values map[string]ddlsettings.Value) error {
	for name, v := range values {
		switch name {
		case "max_size":
			def.HasMaxSize, def.MaxSizeBytes = !v.Null, v.Size
		case "max_size_per_tenant":
			def.HasMaxSizePerTenant, def.MaxSizePerTenantBytes = !v.Null, v.Size
		default:
			if !(deliveryFields{
				maxInflightPerTenant: &def.MaxInflightPerTenant, maxInflight: &def.MaxInflight, ackWait: &def.AckWaitMicros,
				maxDeliver: &def.MaxDeliver, maxDefer: &def.MaxDefer, retryMin: &def.RetryDelayMinMicros, retryMax: &def.RetryDelayMaxMicros,
				hasDLQAge: &def.HasDeadLetterMaxAge, dlqAge: &def.DeadLetterMaxAge, hasDLQSize: &def.HasDeadLetterMaxSize, dlqSize: &def.DeadLetterMaxSize,
			}).set(name, v) {
				return fmt.Errorf("the settings of a queue have the setting %q, which a queue does not have", name)
			}
		}
	}
	return ddlsettings.CheckRetryDelays(def.RetryDelayMinMicros, def.RetryDelayMaxMicros)
}

// bindAlterQueue binds ALTER QUEUE <queue> SET (<setting> = <value>, ...)
// and ALTER QUEUE <queue> <action>, as bindAlterEvents does.
func (b *binder) bindAlterQueue(s *syntax.AlterQueue) (Statement, error) {
	return b.bindAlterEvents(catalog.KindQueue, &s.AlterEvents)
}

// bindDropQueue binds DROP QUEUE [IF EXISTS] <queue> [CASCADE]. It reads the
// names of the namespace and of the Queue, and the definition of the Queue,
// through Reads, so the transaction reads the definition that it changes.
// Nothing depends on a Queue, so CASCADE binds to the same. With IF EXISTS,
// a Queue that does not exist binds to Nothing.
func (b *binder) bindDropQueue(s *syntax.DropQueue) (Statement, error) {
	def, nsName, err := queue(s.Name, b.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{}, nil
		}
		return nil, err
	}
	ns, _, err := namespace(s.Name.Schema, b.catalog.Uses)
	if err != nil {
		return nil, err
	}
	return &DropStream{Kind: catalog.KindQueue, Namespace: ns, Name: s.Name.Name.Name, Full: nsName + "." + s.Name.Name.Name, ID: def.ID, Cascade: s.Cascade}, nil
}

// bindTruncateQueue binds TRUNCATE QUEUE <queue>. The statement only uses
// the definition of the Queue. It truncates the events of one partition: of
// the tenant of the transaction for a Queue with TENANT KEY of the tenant
// type of the transaction, and of the Queue for a Queue without TENANT KEY
// in a transaction without a tenant ID. Another pair fails with
// INVALID_REQUEST: the statement truncates no other partition.
func (b *binder) bindTruncateQueue(s *syntax.TruncateQueue) (Statement, error) {
	q, nsName, err := queue(s.Queue, b.catalog.Uses)
	if err != nil {
		return nil, err
	}
	full := nsName + "." + s.Queue.Name.Name
	_, has := b.tenant.Get()
	switch {
	case q.Schema.HasTenant() && !has:
		//msgcheck:allow the name of a queue is allowed in an error
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the queue %s has TENANT KEY, and TRUNCATE QUEUE truncates the events of one tenant; send it with the tenant", full))
	case !q.Schema.HasTenant() && has:
		//msgcheck:allow the name of a queue is allowed in an error
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the queue %s has no TENANT KEY, and its events have no tenant; send TRUNCATE QUEUE without a tenant", full))
	case has && uint64(q.Schema.TenantType) != b.tenant.TypeID():
		//msgcheck:allow the name of a queue is allowed in an error
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the queue %s has TENANT KEY of another tenant type than the tenant of the transaction", full))
	}
	return &TruncateQueue{ID: q.ID, Schema: nsName, Object: s.Queue.Name.Name, Name: full, Tenant: b.tenant}, nil
}
