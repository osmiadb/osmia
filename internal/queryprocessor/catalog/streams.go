package catalog

import (
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// StreamRetention is how a Stream keeps its events.
type StreamRetention uint8

// The ways that a Stream keeps its events.
const (
	// RetentionLimits keeps the events within the limits of time and size
	// of the Stream.
	RetentionLimits StreamRetention = iota + 1
	// RetentionWorkQueue drops an event when it is consumed.
	RetentionWorkQueue
)

// StreamOnFull is what an EMIT does when a size limit of its Stream has no
// room for its event.
type StreamOnFull uint8

// The things that an EMIT can do when a size limit has no room.
const (
	// OnFullReject aborts the transaction of the EMIT.
	OnFullReject StreamOnFull = iota + 1
	// OnFullDropOldest deletes the oldest events of the shard, or of the
	// tenant, until the event fits.
	OnFullDropOldest
)

// The lowest values of the limits of a Stream.
const (
	// StreamMaxAgeMinMicros is the shortest max_age, one second in
	// microseconds.
	StreamMaxAgeMinMicros = 1_000_000
	// StreamMaxSizeMinBytes is the smallest max_size and
	// max_size_per_tenant, 1 MiB: an event of the largest size fits.
	StreamMaxSizeMinBytes = 1 << 20
)

// Stream is the definition of a Stream. A limit that the Stream does not
// have has its Has field false and its value 0.
type Stream struct {
	// ID is the object ID of the Stream. It is the part of the descriptor
	// key, and not a part of the value.
	ID        ObjectID
	Retention StreamRetention
	// MaxAgeMicros is the longest time that the Stream keeps an event after
	// it became visible, at least StreamMaxAgeMinMicros.
	HasMaxAge    bool
	MaxAgeMicros int64
	// MaxSizeBytes is the most bytes of events that the Stream keeps on one
	// shard, and MaxSizePerTenantBytes the most that it keeps for one
	// tenant, each at least StreamMaxSizeMinBytes.
	HasMaxSize            bool
	MaxSizeBytes          uint64
	HasMaxSizePerTenant   bool
	MaxSizePerTenantBytes uint64
	OnFull                StreamOnFull
	// Consumers are the Consumers of the Stream, in the order of their IDs.
	Consumers []AttachedConsumer
	// Schema is the definition of the events of the Stream.
	Schema EventSchema
}

// NewStream returns the definition of a new Stream with the object ID id and
// the default settings: it keeps its events within its limits, has no limit,
// and rejects an EMIT when a limit has no room.
func NewStream(id ObjectID) *Stream {
	return &Stream{ID: id, Retention: RetentionLimits, OnFull: OnFullReject}
}

// Object returns the kind and the ID of the Stream.
func (s *Stream) Object() NameTarget { return NameTarget{Kind: KindStream, ID: s.ID} }

// Clone returns a copy of s that a change can edit while s stays as it is.
func (s *Stream) Clone() *Stream {
	c := *s
	c.Consumers = slices.Clone(s.Consumers)
	c.Schema = s.Schema.Clone()
	return &c
}

// validate checks that s is a definition that a build can read and write:
// it has an object ID, a known retention and a known on_full, and each limit
// that it has is at least its lowest value, and each that it does not have
// is 0, its Consumers are valid, and its events have a valid EventSchema.
func (s *Stream) validate() error {
	switch {
	case s.ID == 0:
		return fmt.Errorf("the stream has the object ID 0")
	case s.Retention != RetentionLimits && s.Retention != RetentionWorkQueue:
		return fmt.Errorf("the stream %d has a retention that this build does not know", s.ID)
	case s.OnFull != OnFullReject && s.OnFull != OnFullDropOldest:
		return fmt.Errorf("the stream %d has an on_full that this build does not know", s.ID)
	case s.HasMaxAge && s.MaxAgeMicros < StreamMaxAgeMinMicros:
		return fmt.Errorf("the stream %d has a max_age of %d microseconds, less than the lowest %d", s.ID, s.MaxAgeMicros, StreamMaxAgeMinMicros)
	case !s.HasMaxAge && s.MaxAgeMicros != 0:
		return fmt.Errorf("the stream %d has no max_age and a max_age of %d microseconds", s.ID, s.MaxAgeMicros)
	}
	for _, l := range []struct {
		name  string
		has   bool
		bytes uint64
	}{{"max_size", s.HasMaxSize, s.MaxSizeBytes}, {"max_size_per_tenant", s.HasMaxSizePerTenant, s.MaxSizePerTenantBytes}} {
		switch {
		case l.has && l.bytes < StreamMaxSizeMinBytes:
			return fmt.Errorf("the stream %d has a %s of %d bytes, less than the lowest %d", s.ID, l.name, l.bytes, StreamMaxSizeMinBytes)
		case !l.has && l.bytes != 0:
			return fmt.Errorf("the stream %d has no %s and a %s of %d bytes", s.ID, l.name, l.name, l.bytes)
		}
	}
	if err := s.Schema.validate(fmt.Sprintf("the stream %d", s.ID)); err != nil {
		return err
	}
	return s.validateAttached()
}

// streamMessage returns the message of the definition s, which is valid.
func streamMessage(s *Stream) *internalv1.StreamDescriptor {
	msg := &internalv1.StreamDescriptor{
		Retention:             internalv1.StreamRetention_STREAM_RETENTION_LIMITS,
		HasMaxAge:             s.HasMaxAge,
		MaxAgeMicros:          s.MaxAgeMicros,
		HasMaxSize:            s.HasMaxSize,
		MaxSizeBytes:          s.MaxSizeBytes,
		HasMaxSizePerTenant:   s.HasMaxSizePerTenant,
		MaxSizePerTenantBytes: s.MaxSizePerTenantBytes,
		OnFull:                internalv1.StreamOnFull_STREAM_ON_FULL_REJECT,
		Consumers:             attachedMessages(s.Consumers),
		Schema:                eventSchemaMessage(s.Schema),
	}
	if s.Retention == RetentionWorkQueue {
		msg.Retention = internalv1.StreamRetention_STREAM_RETENTION_WORKQUEUE
	}
	if s.OnFull == OnFullDropOldest {
		msg.OnFull = internalv1.StreamOnFull_STREAM_ON_FULL_DROP_OLDEST
	}
	return msg
}

// stream returns the definition of the Stream id in msg. A retention or an
// on_full that this build does not know stays 0, which validate refuses. It
// fails when a column of its events has a type that this build does not
// know.
func stream(id ObjectID, msg *internalv1.StreamDescriptor) (*Stream, error) {
	schema, err := eventSchema(fmt.Sprintf("the stream %d", id), msg.GetSchema())
	if err != nil {
		return nil, err
	}
	s := &Stream{
		ID:                    id,
		HasMaxAge:             msg.GetHasMaxAge(),
		MaxAgeMicros:          msg.GetMaxAgeMicros(),
		HasMaxSize:            msg.GetHasMaxSize(),
		MaxSizeBytes:          msg.GetMaxSizeBytes(),
		HasMaxSizePerTenant:   msg.GetHasMaxSizePerTenant(),
		MaxSizePerTenantBytes: msg.GetMaxSizePerTenantBytes(),
		Consumers:             attached(msg.GetConsumers()),
		Schema:                schema,
	}
	switch msg.GetRetention() {
	case internalv1.StreamRetention_STREAM_RETENTION_LIMITS:
		s.Retention = RetentionLimits
	case internalv1.StreamRetention_STREAM_RETENTION_WORKQUEUE:
		s.Retention = RetentionWorkQueue
	case internalv1.StreamRetention_STREAM_RETENTION_UNSPECIFIED:
	}
	switch msg.GetOnFull() {
	case internalv1.StreamOnFull_STREAM_ON_FULL_REJECT:
		s.OnFull = OnFullReject
	case internalv1.StreamOnFull_STREAM_ON_FULL_DROP_OLDEST:
		s.OnFull = OnFullDropOldest
	case internalv1.StreamOnFull_STREAM_ON_FULL_UNSPECIFIED:
	}
	return s, nil
}

// EventSchema is the definition of the events of a Stream or of a Queue:
// their typed columns, their CHECK constraints, their LINKs, and their
// TENANT KEY. The columns follow the rules of the columns of a table, except
// that none is AUTO_INCREMENT, and none has a name that begins with "_",
// which the system columns of the events have. A LINK of the events is
// never ENFORCED, and has no name that begins with "_". A CHECK constraint
// with a name that the DB gave begins with "_", as on a table. The events
// have no primary key, no index, and no unique constraint.
type EventSchema struct {
	// Columns are the columns of the events, in the order of their
	// definition.
	Columns []Column
	// MaxColumnID, MaxConstraintID, and MaxLinkID are the highest IDs that
	// the definition gave to a column, to a constraint, and to a LINK. They
	// only grow. 0 is the value before the definition gives the first ID.
	MaxColumnID     ColumnID
	MaxConstraintID ConstraintID
	MaxLinkID       LinkID
	// TenantColumn is the ID of the column of TENANT KEY, or 0 for the
	// events of a global Stream or Queue, which have no tenant. TenantType
	// is the tenant type of the column, or 0. The tenant column is of the
	// tenant type, does not allow NULL, and has no DEFAULT and no generated
	// expression.
	TenantColumn ColumnID
	TenantType   ObjectID
	// Checks are the CHECK constraints and Links the LINKs, each in the
	// order of their IDs.
	Checks []Check
	Links  []Link
}

// HasTenant reports whether the events have a TENANT KEY column.
func (e *EventSchema) HasTenant() bool { return e.TenantColumn != 0 }

// TakesTenant reports whether a request in the tenant of the tenant type
// typeID, or in no tenant when has is false, is in the partition of the
// events of e: a tenant of the tenant type of e with TENANT KEY, no tenant
// for events with columns and no TENANT KEY, and any tenant or none for
// events with no column, which take the tenant of the transaction that
// emits them.
func (e *EventSchema) TakesTenant(has bool, typeID ObjectID) bool {
	switch {
	case e.HasTenant():
		return has && typeID == e.TenantType
	case len(e.Columns) > 0:
		return !has
	}
	return true
}

// ColumnIndex returns the position of the column id in e.Columns. found is
// false when e has no such column.
func (e *EventSchema) ColumnIndex(id ColumnID) (i int, found bool) {
	i = slices.IndexFunc(e.Columns, func(c Column) bool { return c.ID == id })
	return i, i >= 0
}

// Clone returns a copy of e whose lists a change can edit while e stays as
// it is.
func (e EventSchema) Clone() EventSchema {
	e.Columns = slices.Clone(e.Columns)
	e.Checks = slices.Clone(e.Checks)
	e.Links = slices.Clone(e.Links)
	return e
}

// eventNamePrefix begins the names of the system columns of the events,
// and the names that the DB gives to constraints.
const eventNamePrefix = "_"

// validate checks that e, the events of the object that owner names, is a
// definition that a build can read and write: the IDs of its columns, its
// constraints, and its links are given and unique, the names are set,
// unique, and do not begin with eventNamePrefix, except the names of the
// CHECK constraints, each type is known and each column follows the rules of
// a column, no column is AUTO_INCREMENT, the tenant column is valid, each
// CHECK has a condition, and each LINK has columns of e and a target table
// and is not ENFORCED.
func (e *EventSchema) validate(owner string) error {
	for i, c := range e.Columns {
		what := fmt.Sprintf("the column %q of %s", c.Name, owner)
		switch {
		case c.ID == 0 || c.ID > e.MaxColumnID:
			return fmt.Errorf("%s has the ID %d, which is not from 1 to the highest column ID %d", what, c.ID, e.MaxColumnID)
		case c.Name == "":
			return fmt.Errorf("the column %d of %s has no name", c.ID, owner)
		case strings.HasPrefix(c.Name, eventNamePrefix):
			return fmt.Errorf("%s begins with %q, which the system columns of the events have", what, eventNamePrefix)
		case !c.Type.Complete():
			return fmt.Errorf("%s has no type", what)
		case c.AutoIncrement:
			return fmt.Errorf("%s is AUTO_INCREMENT, which a column of events is not", what)
		}
		if err := types.CheckStoredColumnType(c.Type); err != nil {
			// A descriptor with such a column is broken data, a defect, so
			// the error keeps the message and drops the reason.
			return fmt.Errorf("%s: %s", what, err.Error())
		}
		if err := checkFieldIDs(c.Type, c.MaxFieldID, map[types.FieldID]bool{}); err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		if err := checkColumnParts(what, c); err != nil {
			return err
		}
		for _, d := range e.Columns[:i] {
			if d.ID == c.ID {
				return fmt.Errorf("%s has two columns with the ID %d", owner, c.ID)
			}
			if d.Name == c.Name {
				return fmt.Errorf("%s has two columns with the name %q", owner, c.Name)
			}
		}
	}
	if err := e.validateTenant(owner); err != nil {
		return err
	}
	if err := e.validateChecks(owner); err != nil {
		return err
	}
	return e.validateLinks(owner)
}

// validateTenant checks the tenant column and the tenant type of e, the
// events of the object that owner names.
func (e *EventSchema) validateTenant(owner string) error {
	if !e.HasTenant() {
		if e.TenantType != 0 {
			return fmt.Errorf("%s has the tenant type %d and no tenant column", owner, e.TenantType)
		}
		return nil
	}
	pos, found := e.ColumnIndex(e.TenantColumn)
	if !found {
		return fmt.Errorf("%s has the tenant column ID %d, which is no column of its events", owner, e.TenantColumn)
	}
	c := e.Columns[pos]
	switch {
	case c.Type.Kind() != types.Nominal || !c.Type.NominalTarget().IsTenant:
		return fmt.Errorf("the tenant column %q of %s has the type %s, which is no tenant type", c.Name, owner, c.Type)
	case ObjectID(c.Type.NominalTarget().ID) != e.TenantType:
		return fmt.Errorf("the tenant column %q of %s has the type %s, and its events have the tenant type %d", c.Name, owner, c.Type, e.TenantType)
	case c.Type.Nullable():
		return fmt.Errorf("the tenant column %q of %s allows NULL", c.Name, owner)
	case c.Default != nil || c.Generated != nil:
		return fmt.Errorf("the tenant column %q of %s has DEFAULT or a generated expression", c.Name, owner)
	}
	return nil
}

// validateChecks checks the CHECK constraints of e, the events of the object
// that owner names: each has an ID up to MaxConstraintID, a name, and a
// condition, and no two have the same ID or name.
func (e *EventSchema) validateChecks(owner string) error {
	for i, c := range e.Checks {
		switch {
		case c.ID == 0 || c.ID > e.MaxConstraintID:
			return fmt.Errorf("the constraint %q of %s has the ID %d, which is not from 1 to the highest constraint ID %d", c.Name, owner, c.ID, e.MaxConstraintID)
		case c.Name == "":
			return fmt.Errorf("the constraint %d of %s has no name", c.ID, owner)
		case c.Condition.SQL == "":
			return fmt.Errorf("the CHECK constraint %q of %s has no condition", c.Name, owner)
		}
		for _, d := range e.Checks[:i] {
			if d.ID == c.ID {
				return fmt.Errorf("%s has two constraints with the ID %d", owner, c.ID)
			}
			if d.Name == c.Name {
				return fmt.Errorf("%s has two constraints with the name %q", owner, c.Name)
			}
		}
	}
	return nil
}

// validateLinks checks the LINKs of e, the events of the object that owner
// names: each has an ID up to MaxLinkID, a name that is no name of a column
// and does not begin with eventNamePrefix, columns of e that are not
// generated, each once, and a target table, and is not ENFORCED, and no two
// have the same ID or name.
func (e *EventSchema) validateLinks(owner string) error {
	for i, l := range e.Links {
		what := fmt.Sprintf("the link %q of %s", l.Name, owner)
		switch {
		case l.ID == 0 || l.ID > e.MaxLinkID:
			return fmt.Errorf("%s has the ID %d, which is not from 1 to the highest link ID %d", what, l.ID, e.MaxLinkID)
		case l.Name == "":
			return fmt.Errorf("the link %d of %s has no name", l.ID, owner)
		case strings.HasPrefix(l.Name, eventNamePrefix):
			return fmt.Errorf("%s begins with %q, which the system columns of the events have", what, eventNamePrefix)
		case l.Enforced:
			return fmt.Errorf("%s is ENFORCED, which a link of events is not", what)
		case len(l.Columns) == 0:
			return fmt.Errorf("%s has no column", what)
		case l.TargetTable == 0 || l.TargetSchema == "" || l.TargetName == "":
			return fmt.Errorf("%s has no target table", what)
		case slices.ContainsFunc(e.Columns, func(c Column) bool { return c.Name == l.Name }):
			return fmt.Errorf("%s shares a name with a column of the events", what)
		}
		for j, id := range l.Columns {
			pos, found := e.ColumnIndex(id)
			switch {
			case !found:
				return fmt.Errorf("%s has the column ID %d, which is no column of the events", what, id)
			case slices.Contains(l.Columns[:j], id):
				return fmt.Errorf("%s has the column %q twice", what, e.Columns[pos].Name)
			case !e.Columns[pos].Type.Keyable():
				return fmt.Errorf("%s has the column %q of the type %s, which it does not take", what, e.Columns[pos].Name, e.Columns[pos].Type)
			case e.Columns[pos].Generated != nil:
				return fmt.Errorf("%s has the generated column %q", what, e.Columns[pos].Name)
			}
		}
		for _, other := range e.Links[:i] {
			if other.ID == l.ID {
				return fmt.Errorf("%s has two links with the ID %d", owner, l.ID)
			}
			if other.Name == l.Name {
				return fmt.Errorf("%s has two links with the name %q", owner, l.Name)
			}
		}
	}
	return nil
}

// eventSchemaMessage returns the message of e.
func eventSchemaMessage(e EventSchema) *internalv1.EventSchemaDescriptor {
	return &internalv1.EventSchemaDescriptor{
		Columns:         columnMessages(e.Columns),
		MaxColumnId:     uint32(e.MaxColumnID),
		MaxConstraintId: uint32(e.MaxConstraintID),
		MaxLinkId:       uint32(e.MaxLinkID),
		TenantColumnId:  uint32(e.TenantColumn),
		TenantTypeId:    uint64(e.TenantType),
		Checks:          checkMessages(e.Checks),
		Links:           linkMessages(e.Links),
	}
}

// eventSchema returns the definition of the events in msg, of the object
// that owner names. It fails when a column has a type that this build does
// not know.
func eventSchema(owner string, msg *internalv1.EventSchemaDescriptor) (EventSchema, error) {
	cols, err := columnsOf(owner, msg.GetColumns())
	if err != nil {
		return EventSchema{}, err
	}
	return EventSchema{
		Columns:         cols,
		MaxColumnID:     ColumnID(msg.GetMaxColumnId()),
		MaxConstraintID: ConstraintID(msg.GetMaxConstraintId()),
		MaxLinkID:       LinkID(msg.GetMaxLinkId()),
		TenantColumn:    ColumnID(msg.GetTenantColumnId()),
		TenantType:      ObjectID(msg.GetTenantTypeId()),
		Checks:          checksOf(msg.GetChecks()),
		Links:           linksOf(msg.GetLinks()),
	}, nil
}
