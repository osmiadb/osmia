package catalog

import (
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Positions of the five system columns in EventLogSystemColumns.
const (
	EventLogEventIDColumn = iota
	EventLogSeqColumn
	EventLogEmittedAtColumn
	EventLogHeadersColumn
	EventLogCausedByColumn
	EventLogSystemColumnCount
)

// eventLogSystemColumns holds the five system columns of every EVENT log read,
// in fixed SELECT * order before user-defined columns.
var eventLogSystemColumns = []StreamColumn{
	{Name: "_event_id", Type: types.Of(types.UUID)},
	{Name: "_seq", Type: types.Of(types.Uint64)},
	{Name: "_emitted_at", Type: types.Of(types.Timestamp)},
	{Name: "_headers", Type: eventHeadersType},
	{Name: "_caused_by", Type: eventCausedByType},
}

// eventLogSystemColumnPositions maps each EventLog*Column index to its matching
// entry in EventSystemColumns for reusing validated identifiers.
var eventLogSystemColumnPositions = [EventLogSystemColumnCount]int{
	EventLogEventIDColumn:   EventIDColumn,
	EventLogSeqColumn:       SeqColumn,
	EventLogEmittedAtColumn: EmittedAtColumn,
	EventLogHeadersColumn:   HeadersColumn,
	EventLogCausedByColumn:  CausedByColumn,
}

// EventLogSystemColumns returns the five system columns of an EVENT log:
// _event_id, _seq, _emitted_at, _headers, and _caused_by. The caller must not
// modify the returned slice.
func EventLogSystemColumns() []StreamColumn { return eventLogSystemColumns }

// EventLogSystemColumnIdent returns the validated identifier of the system
// column at index col in EventLogSystemColumns.
func EventLogSystemColumnIdent(col int) dberr.Ident {
	return EventSystemColumnIdent(eventLogSystemColumnPositions[col])
}

// EventLogHeadersColumnSpec returns the column specification of the writable
// non-Nullable _headers system column of an EVENT log.
func EventLogHeadersColumnSpec() Column {
	return Column{Name: "_headers", Type: eventHeadersType}
}

// EventRef identifies an EVENT log and the tenant scope of one statement
// reading or writing its events.
type EventRef struct {
	ID        ObjectID
	Def       *Event
	Name      string
	NameIdent dberr.Ident
	Tenant    tenant.Key
	// Every is true when a CROSS TENANT query reads the events of every tenant.
	Every bool
}

// ObjectType returns ObjectEvent.
func (EventRef) ObjectType() string { return ObjectEvent }

// Event is the definition of an EVENT append-only fact log. It carries no LINK
// fields. A limit that the Event does not have holds no value.
type Event struct {
	ID               ObjectID
	Columns          []Column
	MaxColumnID      ColumnID
	MaxConstraintID  ConstraintID
	TenantKey        opt.Val[TenantKeySpec]
	Checks           []Check
	MaxAge           opt.Val[ids.DurationMicros]
	MaxSize          opt.Val[uint64]
	MaxSizePerTenant opt.Val[uint64]
}

// NewEvent returns a new Event descriptor with object ID id and no limits.
func NewEvent(id ObjectID) *Event {
	return &Event{ID: id}
}

// Object returns the kind and object ID of e.
func (e *Event) Object() NameTarget { return NameTarget{Kind: KindEvent, ID: e.ID} }

// HasTenant reports whether e declares a TENANT KEY.
func (e *Event) HasTenant() bool { return e.TenantKey.IsSome() }

// TenantTypeID returns the tenant type ID of e's TENANT KEY, or
// ids.NoTenantType when e has no TENANT KEY.
func (e *Event) TenantTypeID() ids.TenantTypeID {
	if spec, ok := e.TenantKey.Get(); ok {
		return spec.Type
	}
	return ids.NoTenantType
}

// TakesTenant reports whether a request for the given tenant scope belongs to
// a partition of e.
func (e *Event) TakesTenant(has bool, typeID ids.TenantTypeID) bool {
	if spec, ok := e.TenantKey.Get(); ok {
		return has && typeID == spec.Type
	}
	return !has
}

// ColumnIndex returns the position of column id in e.Columns.
func (e *Event) ColumnIndex(id ColumnID) (ColPos, bool) {
	idx := slices.IndexFunc(e.Columns, func(c Column) bool { return c.ID == id })
	return ColPos(idx), idx >= 0
}

// ColumnIndexByName returns the position of column name in e.Columns.
func (e *Event) ColumnIndexByName(name string) (ColPos, bool) {
	idx := slices.IndexFunc(e.Columns, func(c Column) bool { return c.Name == name })
	return ColPos(idx), idx >= 0
}

// Limits returns the retention and capacity limits of e. EVENT logs never use
// DropOldest, Queue, or Schedule semantics.
func (e *Event) Limits() Limits {
	return Limits{
		MaxAge:           e.MaxAge,
		MaxSize:          e.MaxSize,
		MaxSizePerTenant: e.MaxSizePerTenant,
	}
}

// ColumnSchema returns e's columns, CHECK constraints, and TENANT KEY as a
// ColumnSchema with cloned slices so callers may edit it independently of e.
func (e *Event) ColumnSchema() ColumnSchema {
	cs := ColumnSchema{
		Columns:         slices.Clone(e.Columns),
		MaxColumnID:     e.MaxColumnID,
		MaxConstraintID: e.MaxConstraintID,
		Checks:          slices.Clone(e.Checks),
	}
	if spec, ok := e.TenantKey.Get(); ok {
		cs.TenantColumn = spec.Column
		cs.TenantType = spec.Type
	}
	return cs
}

// Clone returns a copy of e whose slices can be modified independently.
func (e *Event) Clone() *Event {
	c := *e
	c.Columns = slices.Clone(e.Columns)
	c.Checks = slices.Clone(e.Checks)
	return &c
}

func (e *Event) validate() error {
	if e.ID == 0 {
		return fmt.Errorf("the event has the object ID 0")
	}
	owner := fmt.Sprintf("the event %d", e.ID)
	if age, ok := e.MaxAge.Get(); ok && age < StreamMaxAgeMinMicros {
		return fmt.Errorf("%s has a max_age of %d microseconds, less than the lowest %d", owner, age, StreamMaxAgeMinMicros)
	}
	for _, l := range []struct {
		name string
		val  opt.Val[uint64]
	}{{"max_bytes", e.MaxSize}, {"max_bytes_per_tenant", e.MaxSizePerTenant}} {
		if b, ok := l.val.Get(); ok && b < StreamMaxSizeMinBytes {
			return fmt.Errorf("%s has a %s of %d bytes, less than the lowest %d", owner, l.name, b, StreamMaxSizeMinBytes)
		}
	}
	if !e.TenantKey.IsSome() && e.MaxSizePerTenant.IsSome() {
		return fmt.Errorf("%s has max_bytes_per_tenant without TENANT KEY", owner)
	}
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
	if spec, ok := e.TenantKey.Get(); ok {
		if spec.Column == 0 {
			return fmt.Errorf("%s has a tenant key with column ID 0", owner)
		}
		pos, found := e.ColumnIndex(spec.Column)
		if !found {
			return fmt.Errorf("%s has the tenant column ID %d, which is none of its columns", owner, spec.Column)
		}
		c := e.Columns[pos]
		var gotType ids.TenantTypeID
		var isTenant bool
		if c.Type.Kind() == types.Nominal {
			gotType, isTenant = c.Type.NominalTarget().TenantType()
		}
		switch {
		case !isTenant || gotType == ids.NoTenantType:
			return fmt.Errorf("the tenant column %q of %s is not of a declared tenant type", c.Name, owner)
		case gotType != spec.Type:
			return fmt.Errorf("the tenant column %q of %s has tenant type %d, want %d", c.Name, owner, gotType, spec.Type)
		case c.Type.Nullable():
			return fmt.Errorf("the tenant column %q of %s allows NULL", c.Name, owner)
		case c.Default != nil || c.AutoIncrement || c.Generated != nil:
			return fmt.Errorf("the tenant column %q of %s has a DEFAULT, AUTO_INCREMENT, or generated expression", c.Name, owner)
		}
	}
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

func eventMessage(e *Event) (*internalv1.EventDescriptor, error) {
	cols, err := columnMessages(e.Columns)
	if err != nil {
		return nil, err
	}
	var tenantCol uint32
	var tenantType uint64
	if spec, ok := e.TenantKey.Get(); ok {
		tenantCol = uint32(spec.Column)
		tenantType = uint64(spec.Type)
	}
	return &internalv1.EventDescriptor{
		Columns:               cols,
		MaxColumnId:           uint32(e.MaxColumnID),
		MaxConstraintId:       uint32(e.MaxConstraintID),
		TenantColumnId:        tenantCol,
		TenantTypeId:          tenantType,
		Checks:                checkMessages(e.Checks),
		HasMaxAge:             e.MaxAge.IsSome(),
		MaxAgeMicros:          int64(orZero(e.MaxAge)),
		HasMaxSize:            e.MaxSize.IsSome(),
		MaxSizeBytes:          orZero(e.MaxSize),
		HasMaxSizePerTenant:   e.MaxSizePerTenant.IsSome(),
		MaxSizePerTenantBytes: orZero(e.MaxSizePerTenant),
	}, nil
}

func eventFromProto(id ObjectID, msg *internalv1.EventDescriptor) (*Event, error) {
	owner := fmt.Sprintf("the event %d", id)
	cols, err := columnsOf(owner, msg.GetColumns())
	if err != nil {
		return nil, err
	}
	checks, err := checksOf(msg.GetChecks())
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
	var tenantKey opt.Val[TenantKeySpec]
	if msg.GetTenantColumnId() != 0 || msg.GetTenantTypeId() != 0 {
		tenantKey = opt.Some(TenantKeySpec{
			Column: ColumnID(msg.GetTenantColumnId()),
			Type:   ids.TenantTypeID(msg.GetTenantTypeId()),
		})
	}
	return &Event{
		ID:               id,
		Columns:          cols,
		MaxColumnID:      ColumnID(msg.GetMaxColumnId()),
		MaxConstraintID:  ConstraintID(msg.GetMaxConstraintId()),
		TenantKey:        tenantKey,
		Checks:           checks,
		MaxAge:           maxAge,
		MaxSize:          maxSize,
		MaxSizePerTenant: maxSizePerTenant,
	}, nil
}
