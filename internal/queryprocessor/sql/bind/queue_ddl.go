package bind

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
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
	// Object its name in it, and Name the name with the namespace. NameIdent
	// carries the validated qualified name for errors and logs.
	ID                   catalog.ObjectID
	Schema, Object, Name string
	NameIdent            dberr.Ident
}

func (*CreateQueue) bound()   {}
func (*TruncateQueue) bound() {}

func (s *CreateQueue) accept(v statementVisitors)   { v.stream.createQueue(s) }
func (s *TruncateQueue) accept(v statementVisitors) { v.stream.truncateQueue(s) }

func (*CreateQueue) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))   {}
func (*TruncateQueue) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink)) {}

// queue returns the definition of the Queue name, and the name of its
// namespace. It reads the names and the definition from c. It returns
// OBJECT_NOT_FOUND when the namespace or the Queue does not exist, also when
// the name names another kind of object.
func queue(name *syntax.ObjectName, c catalog.Reader) (*catalog.Queue, string, error) {
	target, nsName, found, err := lookupObject(name, c)
	if err != nil {
		return nil, "", err
	}
	if !found || target.Kind != catalog.KindQueue {
		return nil, "", catalog.NotFound(catalog.ObjectQueue, dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(name.Name)))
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
func (b ddlBinder) bindCreateQueue(s *syntax.CreateQueue) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivCreate, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	if err := b.recordLinkSchemas(s.Links); err != nil {
		return nil, err
	}
	n, err := b.newObject(s.Name, s.IfNotExists, objQueue)
	if err != nil || n == nil {
		return nothingOr(n, err, statements.CreateQueue)
	}
	def := &catalog.Queue{}
	if def.Schema, err = b.eventSchema(&s.EventDef, n.full, catalog.KindQueue); err != nil {
		return nil, err
	}
	if err := setEventSettings(def, s.Settings, s.SettingsForm, ddlsettings.Create); err != nil {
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
		case "max_bytes":
			if v.Null {
				def.MaxSize = opt.None[uint64]()
			} else {
				def.MaxSize = opt.Some(v.Size)
			}
		case "max_bytes_per_tenant":
			if v.Null {
				def.MaxSizePerTenant = opt.None[uint64]()
			} else {
				def.MaxSizePerTenant = opt.Some(v.Size)
			}
		default:
			if !setDelivery(&def.DeliveryPolicy, name, v) && !setTenantDelivery(&def.TenantDeliveryLimits, name, v) {
				return fmt.Errorf("the settings of a queue have the setting %q, which a queue does not have", name)
			}
		}
	}
	return ddlsettings.CheckRetryDelays(def.RetryDelayMin, def.RetryDelayMax)
}

// bindAlterQueue binds ALTER QUEUE <queue> SET (<setting> = <value>, ...)
// and ALTER QUEUE <queue> <action>, as bindAlterEvents does.
func (b ddlBinder) bindAlterQueue(s *syntax.AlterQueue) (Statement, error) {
	return b.bindAlterEvents(catalog.KindQueue, &s.AlterEvents)
}

// bindDropQueue binds DROP QUEUE [IF EXISTS] <queue> [CASCADE]. It reads the
// names of the namespace and of the Queue, and the definition of the Queue,
// through Reads, so the transaction reads the definition that it changes.
// Nothing depends on a Queue, so CASCADE binds to the same. With IF EXISTS,
// a Queue that does not exist binds to Nothing.
func (b ddlBinder) bindDropQueue(s *syntax.DropQueue) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivDrop, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	def, nsName, err := queue(s.Name, b.s.cfg.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{Kind: statements.DropQueue}, nil
		}
		return nil, err
	}
	ns, _, err := namespace(s.Name.Schema, b.s.cfg.catalog.Uses)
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
func (b ddlBinder) bindTruncateQueue(s *syntax.TruncateQueue) (Statement, error) {
	q, nsName, err := queue(s.Queue, b.s.cfg.catalog.Uses)
	if err != nil {
		return nil, err
	}
	full := nsName + "." + s.Queue.Name.Name
	typeID, has := b.s.cfg.scope.TenantType.Get()
	fullID := dberr.Qualified(schemaIdent(s.Queue.Schema), dberr.IdentOf(s.Queue.Name))
	switch {
	case q.Schema.HasTenant() && !has:
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the queue %s has TENANT KEY, and TRUNCATE QUEUE truncates the events of one tenant; send it with the tenant", fullID))
	case !q.Schema.HasTenant() && has:
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the queue %s has no TENANT KEY, and its events have no tenant; send TRUNCATE QUEUE without a tenant", fullID))
	case has && q.Schema.TenantType != typeID:
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the queue %s has TENANT KEY of another tenant type than the tenant of the transaction", fullID))
	}
	if err := b.s.out.recordEventPriv(authz.PrivTruncate, eventQueue, nsName, s.Queue.Name.Name); err != nil {
		return nil, err
	}
	return &TruncateQueue{ID: q.ID, Schema: nsName, Object: s.Queue.Name.Name, Name: full, NameIdent: qualifiedIdent(full)}, nil
}
