package bind

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
// <stream> [(<setting> = <value>, ...)]. It reads the names of the
// namespace and of the Consumer, and the names and the definition of the
// Stream, through Reads: the statement writes the definition of the Stream
// with the new Consumer. With IF NOT EXISTS, a name that an object already
// has binds to Nothing, and the statement checks neither the Stream nor the
// settings. On a 'WORKQUEUE' Stream, a filter that overlaps the filter of
// another Consumer of the Stream fails with INVALID_REQUEST: the filters
// split the events of the Stream among its Consumers.
func (b *binder) bindCreateConsumer(s *syntax.CreateConsumer) (Statement, error) {
	if s.StartAt != syntax.ConsumerStartNone || s.WithSettings {
		return nil, notBuilt("this server does not build START AT or WITH on CREATE CONSUMER")
	}
	ns, nsName, err := namespace(s.Name.Schema, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	name := s.Name.Name.Name
	full := nsName + "." + name
	_, found, err := b.catalog.Reads.Name(ns, name)
	if err != nil {
		return nil, err
	}
	if found {
		if s.IfNotExists {
			return &Nothing{}, nil
		}
		//msgcheck:allow the message and the metadata hold the type and the name of an object, which the rule allows
		return nil, dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the namespace %s already has an object with the name of the consumer %s", nsName, full),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectConsumer),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, full))
	}
	if err := types.CheckName("consumer", name); err != nil {
		return nil, err
	}
	st, streamSchema, err := stream(s.Stream, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	workQueue := st.Retention == catalog.RetentionWorkQueue
	values, err := ddlsettings.CheckConsumer(ddlsettings.Create, s.Settings, workQueue)
	if err != nil {
		return nil, err
	}
	def := &catalog.Consumer{Stream: st.ID, StreamSchema: streamSchema, StreamName: s.Stream.Name.Name}
	if err := setConsumer(def, values); err != nil {
		return nil, err
	}
	if workQueue {
		def.StartAt = catalog.StartEarliest
		for _, other := range st.Consumers {
			if catalog.FiltersOverlap(def.Filter, other.Filter) {
				//msgcheck:allow the message holds the names of a stream and a consumer, which the rule allows
				return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the filter of the consumer %s overlaps the filter of the consumer %s of the 'WORKQUEUE' stream %s; a TYPE goes to at most one consumer of such a stream", full, other.Full(), def.StreamFull()))
			}
		}
	}
	return &CreateConsumer{Namespace: ns, Schema: nsName, Name: name, Full: full, Def: def}, nil
}

// bindAlterConsumer binds ALTER CONSUMER <consumer> SET (<setting> = <value>,
// ...). It reads the names and the definition of the Consumer through
// Reads, so the transaction reads the definition that it changes. filter and
// start_at do not change after CREATE CONSUMER.
func (b *binder) bindAlterConsumer(s *syntax.AlterConsumer) (Statement, error) {
	old, _, nsName, err := consumer(s.Name, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	values, err := ddlsettings.CheckConsumer(ddlsettings.Alter, s.Settings, false)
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
		case "max_inflight_per_tenant":
			def.MaxInflightPerTenant = uint64(v.Int)
		case "ack_wait":
			def.AckWaitMicros = v.Interval.Micros()
		case "max_deliver":
			def.MaxDeliver = uint64(v.Int)
		case "retry_delay_min":
			def.RetryDelayMinMicros = v.Interval.Micros()
		case "retry_delay_max":
			def.RetryDelayMaxMicros = v.Interval.Micros()
		case "dead_letter_max_age":
			def.HasDeadLetterMaxAge, def.DeadLetterMaxAge = !v.Null, 0
			if !v.Null {
				def.DeadLetterMaxAge = v.Interval.Micros()
			}
		case "dead_letter_max_size":
			def.HasDeadLetterMaxSize, def.DeadLetterMaxSize = !v.Null, v.Size
		default:
			return fmt.Errorf("the settings of a consumer have the setting %q, which a consumer does not have", name)
		}
	}
	return ddlsettings.CheckRetryDelays(def.RetryDelayMinMicros, def.RetryDelayMaxMicros)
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
