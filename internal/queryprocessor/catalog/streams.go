package catalog

import (
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
	// StreamMaxSizeMinBytes is the smallest max_bytes and
	// max_bytes_per_tenant, 1 MiB: an event of the largest size fits.
	StreamMaxSizeMinBytes = 1 << 20
)

// Stream is the definition of a Stream. A limit that the Stream does not
// have holds no value.
type Stream struct {
	// ID is the object ID of the Stream. It is the part of the descriptor
	// key, and not a part of the value.
	ID ObjectID
	// MaxAge is the longest time that the Stream keeps an event after it
	// became visible, at least StreamMaxAgeMinMicros.
	MaxAge opt.Val[ids.DurationMicros]
	// MaxSize is the most bytes of events that the Stream keeps on one
	// shard, and MaxSizePerTenant the most that it keeps for one tenant,
	// each at least StreamMaxSizeMinBytes.
	MaxSize          opt.Val[uint64]
	MaxSizePerTenant opt.Val[uint64]
	OnFull           StreamOnFull
	// Consumers are the Consumers of the Stream, in the order of their IDs.
	Consumers []AttachedConsumer
	// Schema is the definition of the events of the Stream.
	Schema EventSchema
	// IncomingDeleteHooks lists ID-only ON DELETE EMIT INTO hooks targeting s,
	// sorted strictly by (Table, Hook).
	IncomingDeleteHooks []IncomingDeleteHook
}

// NewStream returns the definition of a new Stream with the object ID id and
// the default settings: it has no limit, and rejects an EMIT when a limit
// has no room.
func NewStream(id ObjectID) *Stream {
	return &Stream{ID: id, OnFull: OnFullReject}
}

// Object returns the kind and the ID of the Stream.
func (s *Stream) Object() NameTarget { return NameTarget{Kind: KindStream, ID: s.ID} }

// Limits is the limits of the events of a Stream, a Queue, or a Schedule, as
// the Adjudicator keeps them on each shard.
type Limits struct {
	// MaxAge is how long a Stream keeps an event after it became visible.
	MaxAge opt.Val[ids.DurationMicros]
	// MaxSize is the most bytes of events that the object keeps on a shard,
	// and MaxSizePerTenant the most that it keeps for one tenant.
	MaxSize          opt.Val[uint64]
	MaxSizePerTenant opt.Val[uint64]
	// DropOldest is true when an EMIT that a size limit has no room for
	// deletes the oldest events, and false when it is rejected.
	DropOldest bool
	// IsQueue is true for a Queue and a Schedule, and IsSchedule for a
	// Schedule.
	IsQueue, IsSchedule bool
}

// Limits returns the limits of the events of s.
func (s *Stream) Limits() Limits {
	return Limits{
		MaxAge:           s.MaxAge,
		MaxSize:          s.MaxSize,
		MaxSizePerTenant: s.MaxSizePerTenant,
		DropOldest:       s.OnFull == OnFullDropOldest,
	}
}

// Clone returns a copy of s that a change can edit while s stays as it is.
func (s *Stream) Clone() *Stream {
	c := *s
	c.Consumers = slices.Clone(s.Consumers)
	c.Schema = s.Schema.Clone()
	c.IncomingDeleteHooks = slices.Clone(s.IncomingDeleteHooks)
	return &c
}

// validate checks that s is a definition that a build can read and write:
// it has an object ID and a known on_full, and each limit
// that it has is at least its lowest value, its Consumers are valid, and its
// events have a valid EventSchema.
func (s *Stream) validate() error {
	switch {
	case s.ID == 0:
		return fmt.Errorf("the stream has the object ID 0")
	case s.OnFull != OnFullReject && s.OnFull != OnFullDropOldest:
		return fmt.Errorf("the stream %d has an on_full that this build does not know", s.ID)
	}
	if age, ok := s.MaxAge.Get(); ok && age < StreamMaxAgeMinMicros {
		return fmt.Errorf("the stream %d has a max_age of %d microseconds, less than the lowest %d", s.ID, age, StreamMaxAgeMinMicros)
	}
	for _, l := range []struct {
		name string
		val  opt.Val[uint64]
	}{{"max_bytes", s.MaxSize}, {"max_bytes_per_tenant", s.MaxSizePerTenant}} {
		if bytes, ok := l.val.Get(); ok && bytes < StreamMaxSizeMinBytes {
			return fmt.Errorf("the stream %d has a %s of %d bytes, less than the lowest %d", s.ID, l.name, bytes, StreamMaxSizeMinBytes)
		}
	}
	if err := s.Schema.validate(fmt.Sprintf("the stream %d", s.ID)); err != nil {
		return err
	}
	if err := validateIncomingDeleteHooks(fmt.Sprintf("the stream %d", s.ID), s.IncomingDeleteHooks); err != nil {
		return err
	}
	return s.validateAttached()
}

// streamMessage returns the message of the definition s, which is valid.
func streamMessage(s *Stream) (*internalv1.StreamDescriptor, error) {
	schema, err := eventSchemaMessage(s.Schema)
	if err != nil {
		return nil, err
	}
	msg := &internalv1.StreamDescriptor{
		HasMaxAge:             s.MaxAge.IsSome(),
		MaxAgeMicros:          int64(orZero(s.MaxAge)),
		HasMaxSize:            s.MaxSize.IsSome(),
		MaxSizeBytes:          orZero(s.MaxSize),
		HasMaxSizePerTenant:   s.MaxSizePerTenant.IsSome(),
		MaxSizePerTenantBytes: orZero(s.MaxSizePerTenant),
		OnFull:                internalv1.StreamOnFull_STREAM_ON_FULL_REJECT,
		Consumers:             attachedMessages(s.Consumers),
		Schema:                schema,
		IncomingDeleteHooks:   incomingDeleteHookMessages(s.IncomingDeleteHooks),
	}
	if s.OnFull == OnFullDropOldest {
		msg.OnFull = internalv1.StreamOnFull_STREAM_ON_FULL_DROP_OLDEST
	}
	return msg, nil
}

// stream returns the definition of the Stream id in msg. An on_full that
// this build does not know stays 0, which validate refuses. It
// fails when a column of its events has a type that this build does not
// know, or when msg has the value of a limit that it marks as missing.
func stream(id ObjectID, msg *internalv1.StreamDescriptor) (*Stream, error) {
	owner := fmt.Sprintf("the stream %d", id)
	schema, err := eventSchema(owner, msg.GetSchema())
	if err != nil {
		return nil, err
	}
	maxAge, err := present(owner, "max_age", msg.GetHasMaxAge(), ids.DurationMicros(msg.GetMaxAgeMicros()))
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
	incomingHooks, err := incomingDeleteHooksOf(msg.GetIncomingDeleteHooks())
	if err != nil {
		return nil, err
	}
	s := &Stream{
		ID:                  id,
		MaxAge:              maxAge,
		MaxSize:             maxSize,
		MaxSizePerTenant:    maxSizePerTenant,
		Consumers:           attached(msg.GetConsumers()),
		Schema:              schema,
		IncomingDeleteHooks: incomingHooks,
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
	ColumnSchema
}

// TakesTenant reports whether a request in the tenant of the tenant type
// typeID, or in no tenant when has is false, is in the partition of the
// events of e: a tenant of the tenant type of e with TENANT KEY, and no
// tenant without TENANT KEY.
func (e *EventSchema) TakesTenant(has bool, typeID ids.TenantTypeID) bool {
	if spec, tenanted := e.TenantSpec(); tenanted {
		return has && typeID == spec.Type
	}
	return !has
}

// Clone returns a copy of e whose lists a change can edit while e stays as
// it is.
func (e EventSchema) Clone() EventSchema {
	return EventSchema{e.ColumnSchema.Clone()}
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
		case c.TTL.IsSome():
			return fmt.Errorf("%s has a TTL, which a column of events does not have", what)
		}
		if err := types.CheckStoredColumnType(c.Type); err != nil {
			// A descriptor with such a column is broken data, a defect, so
			// the error keeps the message and drops the reason.
			return fmt.Errorf("%s: %s", what, err.Error())
		}
		if err := checkFieldIDs(c.Type, c.MaxFieldID, map[types.FieldID]bool{}); err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		if c.Stage != StagePublic {
			return fmt.Errorf("%s has non-public stage %s", what, c.Stage)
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
		case c.Stage != StagePublic:
			return fmt.Errorf("the CHECK constraint %q of %s has non-public stage %s", c.Name, owner, c.Stage)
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
		case l.Stage != StagePublic:
			return fmt.Errorf("%s has non-public stage %s", what, l.Stage)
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
func eventSchemaMessage(e EventSchema) (*internalv1.EventSchemaDescriptor, error) {
	cols, err := columnMessages(e.Columns)
	if err != nil {
		return nil, err
	}
	return &internalv1.EventSchemaDescriptor{
		Columns:         cols,
		MaxColumnId:     uint32(e.MaxColumnID),
		MaxConstraintId: uint32(e.MaxConstraintID),
		MaxLinkId:       uint32(e.MaxLinkID),
		TenantColumnId:  uint32(e.TenantColumn),
		TenantTypeId:    uint64(e.TenantType),
		Checks:          checkMessages(e.Checks),
		Links:           linkMessages(e.Links),
	}, nil
}

// eventSchema returns the definition of the events in msg, of the object
// that owner names. It fails when a column has a type that this build does
// not know.
func eventSchema(owner string, msg *internalv1.EventSchemaDescriptor) (EventSchema, error) {
	cols, err := columnsOf(owner, msg.GetColumns())
	if err != nil {
		return EventSchema{}, err
	}
	checks, err := checksOf(msg.GetChecks())
	if err != nil {
		return EventSchema{}, err
	}
	links, err := linksOf(msg.GetLinks())
	if err != nil {
		return EventSchema{}, err
	}
	return EventSchema{ColumnSchema{
		Columns:         cols,
		MaxColumnID:     ColumnID(msg.GetMaxColumnId()),
		MaxConstraintID: ConstraintID(msg.GetMaxConstraintId()),
		MaxLinkID:       LinkID(msg.GetMaxLinkId()),
		TenantColumn:    ColumnID(msg.GetTenantColumnId()),
		TenantType:      ids.TenantTypeID(msg.GetTenantTypeId()),
		Checks:          checks,
		Links:           links,
	}}, nil
}
