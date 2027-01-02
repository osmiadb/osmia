package bind

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// A Consumer shares the names of a namespace with the tables and the
// Streams. A statement on a Consumer that names another object finds no
// Consumer, and a CREATE CONSUMER whose ON names another object than a
// Stream finds no Stream: both fail with OBJECT_NOT_FOUND. A Consumer can
// be in another namespace than its Stream.

// CreateConsumer is a CREATE CONSUMER of a Consumer whose name no object
// has.
type CreateConsumer struct {
	// Namespace is the namespace of the Consumer, Schema its name, Name
	// the name of the Consumer in it, and Full the name with the namespace.
	Namespace          catalog.ObjectID
	Schema, Name, Full string
	// Def is the definition of the Consumer, with the object ID 0. The
	// Consumer gets its object ID when the statement runs.
	Def *catalog.Consumer
}

// AlterConsumer is an ALTER CONSUMER of a Consumer that exists.
type AlterConsumer struct {
	// Full is the name of the Consumer with its namespace.
	Full string
	// Def is the definition of the Consumer after the statement.
	Def *catalog.Consumer
}

// DropConsumer is a DROP CONSUMER of a Consumer that exists.
type DropConsumer struct {
	// Namespace is the namespace of the Consumer, Schema its name, Name the
	// name of the Consumer in it, and ID its object ID.
	Namespace    catalog.ObjectID
	Schema, Name string
	ID           catalog.ObjectID
}

func (*CreateConsumer) bound() {}
func (*AlterConsumer) bound()  {}
func (*DropConsumer) bound()   {}

func (s *CreateConsumer) accept(v statementVisitors) { v.stream.createConsumer(s) }
func (s *AlterConsumer) accept(v statementVisitors)  { v.stream.alterConsumer(s) }
func (s *DropConsumer) accept(v statementVisitors)   { v.stream.dropConsumer(s) }

func (*CreateConsumer) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink)) {}
func (*AlterConsumer) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))  {}
func (*DropConsumer) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))   {}

// consumer returns the definition of the Consumer name, its namespace, and
// the name of the namespace. It reads the names and the definition from c.
// It returns OBJECT_NOT_FOUND when the namespace or the Consumer does not
// exist, also when the name names another kind of object.
func consumer(name *syntax.ObjectName, c catalog.Reader) (*catalog.Consumer, catalog.ObjectID, string, error) {
	ns, nsName, err := namespace(name.Schema, c)
	if err != nil {
		return nil, 0, "", err
	}
	target, found, err := c.Name(ns, name.Name.Name)
	if err != nil {
		return nil, 0, "", err
	}
	if !found || target.Kind != catalog.KindConsumer {
		return nil, 0, "", catalog.NotFound(catalog.ObjectConsumer, dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(name.Name)))
	}
	d, found, err := c.Descriptor(target.ID)
	if err != nil {
		return nil, 0, "", err
	}
	def, ok := d.(*catalog.Consumer)
	if !found || !ok {
		return nil, 0, "", fmt.Errorf("the name of the consumer %d names no definition of a consumer", target.ID)
	}
	return def, ns, nsName, nil
}

// bindCreateConsumer binds CREATE CONSUMER [IF NOT EXISTS] <consumer> ON
// <stream> [START AT { LATEST | EARLIEST | TIMESTAMP <literal> }] [SET
// <setting> = <value>, ...]. The Consumer receives every event of the
// Stream from where START AT says, LATEST without it. It reads the names of
// the namespace and of the Consumer, and the names and the definition of
// the Stream, through Reads: the statement writes the definition of the
// Stream with the new Consumer. With IF NOT EXISTS, a name that an object
// already has binds to Nothing, and the statement checks neither the Stream
// nor the settings.
//
// A Consumer of a Stream with TENANT KEY takes max_delivering_per_tenant, and
// a Consumer of a Stream without it takes max_delivering.
func (b ddlBinder) bindCreateConsumer(s *syntax.CreateConsumer) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivCreate, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	if s.Stream != nil {
		target, nsName, found, err := lookupObject(s.Stream, b.s.cfg.catalog.Reads)
		if err != nil {
			if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.ObjectNotFound {
				return nil, err
			}
		} else if found && target.Kind == catalog.KindEvent {
			if s.IfNotExists {
				n, err := b.newObject(s.Name, true, objConsumer)
				if err != nil || n == nil {
					return nothingOr(n, err, statements.CreateConsumer)
				}
			}
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("CREATE CONSUMER cannot subscribe to the event %s; a consumer subscribes only to a stream", dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(s.Stream.Name))))
		}
		if err := b.s.out.recordEventPriv(authz.PrivSubscribe, eventStream, schemaNameOf(s.Stream), s.Stream.Name.Name); err != nil {
			return nil, err
		}
	}
	n, err := b.newObject(s.Name, s.IfNotExists, objConsumer)
	if err != nil || n == nil {
		return nothingOr(n, err, statements.CreateConsumer)
	}
	st, streamSchema, err := stream(s.Stream, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	perTenant := st.Schema.HasTenant()
	values, err := ddlsettings.CheckConsumer(ddlsettings.Create, s.Settings, perTenant)
	if err != nil {
		return nil, err
	}
	def := catalog.NewConsumer(st.ID, streamSchema, s.Stream.Name.Name)
	def.Start = catalog.StartLatest{}
	switch s.StartAt {
	case syntax.ConsumerStartNone, syntax.ConsumerStartLatest:
	case syntax.ConsumerStartEarliest:
		def.Start = catalog.StartEarliest{}
	case syntax.ConsumerStartTimestamp:
		ts, err := ddlsettings.StartTime(s.StartValue)
		if err != nil {
			return nil, err
		}
		def.Start = catalog.StartTime{At: ids.EpochMicros(ts.Micros()), CommittedAt: catalog.PendingCommitTime()}
	}
	if err := setConsumer(def, values); err != nil {
		return nil, err
	}
	return &CreateConsumer{Namespace: n.ns, Schema: n.schema, Name: n.name, Full: n.full, Def: def}, nil
}

// bindAlterConsumer binds ALTER CONSUMER <consumer> SET <setting> = <value>,
// ... It reads the names and the definition of the Consumer through
// Reads, so the transaction reads the definition that it changes. The
// Consumer takes the one of max_delivering_per_tenant and max_delivering that
// it has. START AT does not change after CREATE CONSUMER.
func (b ddlBinder) bindAlterConsumer(s *syntax.AlterConsumer) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivAlter, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	old, _, nsName, err := consumer(s.Name, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	values, err := ddlsettings.CheckConsumer(ddlsettings.Alter, s.Settings, old.MaxInflightPerTenant.IsSome())
	if err != nil {
		return nil, err
	}
	def := old.Clone()
	if err := setConsumer(def, values); err != nil {
		return nil, err
	}
	return &AlterConsumer{Full: nsName + "." + s.Name.Name.Name, Def: def}, nil
}

// setConsumer sets the settings values of a CREATE CONSUMER or an ALTER
// CONSUMER in the definition def, by their names, and checks the retry
// delays of the result.
func setConsumer(def *catalog.Consumer, values map[string]ddlsettings.Value) error {
	for name, v := range values {
		if !setDelivery(&def.DeliveryPolicy, name, v) && !setTenantDelivery(&def.TenantDeliveryLimits, name, v) {
			return fmt.Errorf("the settings of a consumer have the setting %q, which a consumer does not have", name)
		}
	}
	return ddlsettings.CheckRetryDelays(def.RetryDelayMin, def.RetryDelayMax)
}

// setDelivery sets the setting name to v in p, and reports whether name is
// a setting of the deliveries that a Consumer, a Queue, and a Schedule
// share.
func setDelivery(p *catalog.DeliveryPolicy, name string, v ddlsettings.Value) bool {
	switch name {
	case "max_delivering":
		p.MaxInflight = opt.Some(uint64(v.Int))
	case "ack_wait":
		p.AckWait = ids.DurationMicros(v.Interval.Micros())
	case "max_deliver":
		p.MaxDeliver = uint64(v.Int)
	case "max_defer":
		p.MaxDefer = uint64(v.Int)
	case "retry_delay_min":
		p.RetryDelayMin = ids.DurationMicros(v.Interval.Micros())
	case "retry_delay_max":
		p.RetryDelayMax = ids.DurationMicros(v.Interval.Micros())
	case "dead_letter_max_age":
		p.DeadLetterMaxAge = opt.None[ids.DurationMicros]()
		if !v.Null {
			p.DeadLetterMaxAge = opt.Some(ids.DurationMicros(v.Interval.Micros()))
		}
	case "dead_letter_max_bytes":
		p.DeadLetterMaxSize = sizeSetting(v)
	default:
		return false
	}
	return true
}

// setTenantDelivery sets the setting name to v in l, and reports whether
// name is a limit of the deliveries for one tenant, which a Consumer and a
// Queue have.
func setTenantDelivery(l *catalog.TenantDeliveryLimits, name string, v ddlsettings.Value) bool {
	switch name {
	case "max_delivering_per_tenant":
		l.MaxInflightPerTenant = opt.Some(uint64(v.Int))
	case "dead_letter_max_bytes_per_tenant":
		l.DeadLetterMaxSizePerTenant = sizeSetting(v)
	default:
		return false
	}
	return true
}

// sizeSetting returns the size of v, or no size when v is NULL.
func sizeSetting(v ddlsettings.Value) opt.Val[uint64] {
	if v.Null {
		return opt.None[uint64]()
	}
	return opt.Some(v.Size)
}

// bindDropConsumer binds DROP CONSUMER [IF EXISTS] <consumer> [CASCADE]. It
// reads the names and the definition of the Consumer through Reads, so the
// transaction reads the definition that it removes. Nothing depends on a
// Consumer, so CASCADE binds to the same. With IF EXISTS, a Consumer that
// does not exist binds to Nothing.
func (b ddlBinder) bindDropConsumer(s *syntax.DropConsumer) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivDrop, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	def, ns, nsName, err := consumer(s.Name, b.s.cfg.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{Kind: statements.DropConsumer}, nil
		}
		return nil, err
	}
	return &DropConsumer{Namespace: ns, Schema: nsName, Name: s.Name.Name.Name, ID: def.ID}, nil
}
