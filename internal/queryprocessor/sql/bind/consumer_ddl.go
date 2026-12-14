package bind

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
	// Namespace is the namespace of the Consumer, Name the name of the
	// Consumer in it, and ID its object ID.
	Namespace catalog.ObjectID
	Name      string
	ID        catalog.ObjectID
}

func (*CreateConsumer) bound() {}
func (*AlterConsumer) bound()  {}
func (*DropConsumer) bound()   {}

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
		return nil, 0, "", notFound(catalog.ObjectConsumer, nsName+"."+name.Name.Name)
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
// <stream> [START AT { LATEST | EARLIEST | TIMESTAMP <literal> }] [WITH
// (<setting> = <value>, ...)], and the untyped form CREATE CONSUMER
// <consumer> ON <stream> (<setting> = <value>, ...), with filter and
// start_at among the settings. A statement that writes neither START AT nor
// WITH has the form of either, which bindUntypedConsumer binds. It reads the
// names of the namespace and of the Consumer, and the names and the
// definition of the Stream, through Reads: the statement writes the
// definition of the Stream with the new Consumer. With IF NOT EXISTS, a name
// that an object already has binds to Nothing, and the statement checks
// neither the Stream nor the settings.
//
// A Consumer of a Stream with TENANT KEY takes max_inflight_per_tenant, and
// a Consumer of a Stream without it takes max_inflight.
func (b *binder) bindCreateConsumer(s *syntax.CreateConsumer) (Statement, error) {
	n, err := b.newObject(s.Name, s.IfNotExists, catalog.ObjectConsumer)
	if err != nil || n == nil {
		return nothingOr(n, err)
	}
	st, streamSchema, err := stream(s.Stream, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	if s.StartAt == syntax.ConsumerStartNone && !s.WithSettings {
		return b.bindUntypedConsumer(s, n, st, streamSchema)
	}
	perTenant := st.Schema.HasTenant()
	values, err := ddlsettings.CheckConsumer(ddlsettings.Create, s.Settings, perTenant)
	if err != nil {
		return nil, err
	}
	def := catalog.NewConsumer(st.ID, streamSchema, s.Stream.Name.Name)
	def.Filter, def.StartAt = "#", catalog.StartLatest
	switch s.StartAt {
	case syntax.ConsumerStartNone, syntax.ConsumerStartLatest:
	case syntax.ConsumerStartEarliest:
		def.StartAt = catalog.StartEarliest
	case syntax.ConsumerStartTimestamp:
		ts, err := ddlsettings.StartTime(s.StartValue)
		if err != nil {
			return nil, err
		}
		def.StartAt, def.StartAtMicros = catalog.StartTime, ts.Micros()
	}
	if err := setConsumer(def, values); err != nil {
		return nil, err
	}
	return &CreateConsumer{Namespace: n.ns, Schema: n.schema, Name: n.name, Full: n.full, Def: def}, nil
}

// bindUntypedConsumer binds the untyped form of CREATE CONSUMER s of the
// Consumer n on the Stream st, whose namespace has the name streamSchema.
// The Consumer takes max_inflight_per_tenant. On a 'WORKQUEUE' Stream, a
// filter that overlaps the filter of another Consumer of the Stream fails
// with INVALID_REQUEST: the filters split the events of the Stream among
// its Consumers.
func (b *binder) bindUntypedConsumer(s *syntax.CreateConsumer, n *newName, st *catalog.Stream, streamSchema string) (Statement, error) {
	workQueue := st.Retention == catalog.RetentionWorkQueue
	values, err := ddlsettings.CheckUntypedConsumer(s.Settings, workQueue)
	if err != nil {
		return nil, err
	}
	def := catalog.NewConsumer(st.ID, streamSchema, s.Stream.Name.Name)
	if err := setConsumer(def, values); err != nil {
		return nil, err
	}
	if workQueue {
		def.StartAt = catalog.StartEarliest
		for _, other := range st.Consumers {
			if catalog.FiltersOverlap(def.Filter, other.Filter) {
				//msgcheck:allow the message holds the names of a stream and a consumer, which the rule allows
				return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the filter of the consumer %s overlaps the filter of the consumer %s of the 'WORKQUEUE' stream %s; a TYPE goes to at most one consumer of such a stream", n.full, other.Full(), def.StreamFull()))
			}
		}
	}
	return &CreateConsumer{Namespace: n.ns, Schema: n.schema, Name: n.name, Full: n.full, Def: def}, nil
}

// bindAlterConsumer binds ALTER CONSUMER <consumer> SET (<setting> = <value>,
// ...). It reads the names and the definition of the Consumer through
// Reads, so the transaction reads the definition that it changes. The
// Consumer takes the one of max_inflight_per_tenant and max_inflight that
// it has. filter and start_at do not change after CREATE CONSUMER.
func (b *binder) bindAlterConsumer(s *syntax.AlterConsumer) (Statement, error) {
	old, _, nsName, err := consumer(s.Name, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	values, err := ddlsettings.CheckConsumer(ddlsettings.Alter, s.Settings, old.MaxInflightPerTenant != 0)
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
		switch name {
		case "filter":
			def.Filter = v.Text
		case "start_at":
			def.StartAtMicros = 0
			switch v.Enum {
			case "EARLIEST":
				def.StartAt = catalog.StartEarliest
			case "LATEST":
				def.StartAt = catalog.StartLatest
			default:
				def.StartAt, def.StartAtMicros = catalog.StartTime, v.Timestamp.Micros()
			}
		default:
			if !(deliveryFields{
				maxInflightPerTenant: &def.MaxInflightPerTenant, maxInflight: &def.MaxInflight, ackWait: &def.AckWaitMicros,
				maxDeliver: &def.MaxDeliver, maxDefer: &def.MaxDefer, retryMin: &def.RetryDelayMinMicros, retryMax: &def.RetryDelayMaxMicros,
				hasDLQAge: &def.HasDeadLetterMaxAge, dlqAge: &def.DeadLetterMaxAge, hasDLQSize: &def.HasDeadLetterMaxSize, dlqSize: &def.DeadLetterMaxSize,
			}).set(name, v) {
				return fmt.Errorf("the settings of a consumer have the setting %q, which a consumer does not have", name)
			}
		}
	}
	return ddlsettings.CheckRetryDelays(def.RetryDelayMinMicros, def.RetryDelayMaxMicros)
}

// deliveryFields are the fields of the settings of the deliveries of a
// Consumer or of a Queue, which share their names.
type deliveryFields struct {
	maxInflightPerTenant, maxInflight, maxDeliver, maxDefer, dlqSize *uint64
	ackWait, retryMin, retryMax, dlqAge                              *int64
	hasDLQAge, hasDLQSize                                            *bool
}

// set sets the setting name to v in its field, and reports whether name is
// a setting of the deliveries.
func (f deliveryFields) set(name string, v ddlsettings.Value) bool {
	switch name {
	case "max_inflight_per_tenant":
		*f.maxInflightPerTenant = uint64(v.Int)
	case "max_inflight":
		*f.maxInflight = uint64(v.Int)
	case "ack_wait":
		*f.ackWait = v.Interval.Micros()
	case "max_deliver":
		*f.maxDeliver = uint64(v.Int)
	case "max_defer":
		*f.maxDefer = uint64(v.Int)
	case "retry_delay_min":
		*f.retryMin = v.Interval.Micros()
	case "retry_delay_max":
		*f.retryMax = v.Interval.Micros()
	case "dead_letter_max_age":
		*f.hasDLQAge, *f.dlqAge = !v.Null, 0
		if !v.Null {
			*f.dlqAge = v.Interval.Micros()
		}
	case "dead_letter_max_size":
		*f.hasDLQSize, *f.dlqSize = !v.Null, v.Size
	default:
		return false
	}
	return true
}

// bindDropConsumer binds DROP CONSUMER [IF EXISTS] <consumer> [CASCADE]. It
// reads the names and the definition of the Consumer through Reads, so the
// transaction reads the definition that it removes. Nothing depends on a
// Consumer, so CASCADE binds to the same. With IF EXISTS, a Consumer that
// does not exist binds to Nothing.
func (b *binder) bindDropConsumer(s *syntax.DropConsumer) (Statement, error) {
	def, ns, _, err := consumer(s.Name, b.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{}, nil
		}
		return nil, err
	}
	return &DropConsumer{Namespace: ns, Name: s.Name.Name.Name, ID: def.ID}, nil
}
