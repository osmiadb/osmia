package bind

import (
	"errors"
	"fmt"
	"slices"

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

// eventLogDef adapts an EVENT descriptor's link-free columns, CHECK
// constraints, and TENANT KEY to schemaDef while binding CREATE EVENT and
// ALTER EVENT. Every write-back rejects non-empty LINK fields.
type eventLogDef struct {
	id catalog.ObjectID
	cs *catalog.ColumnSchema
}

func (d eventLogDef) objectID() catalog.ObjectID     { return d.id }
func (d eventLogDef) columns() *catalog.ColumnSchema { return d.cs }
func (eventLogDef) table() (*catalog.Table, bool)    { return nil, false }
func (d eventLogDef) hasConstraint(name string) bool { return d.cs.HasCheck(name) }
func (d eventLogDef) own(r *relation, full string)   { r.eventsID, r.eventsName = d.id, full }

func eventToColumnSchema(ev *catalog.Event) *catalog.ColumnSchema {
	cs := &catalog.ColumnSchema{
		Columns:         slices.Clone(ev.Columns),
		MaxColumnID:     ev.MaxColumnID,
		MaxConstraintID: ev.MaxConstraintID,
		Checks:          slices.Clone(ev.Checks),
	}
	if spec, ok := ev.TenantKey.Get(); ok {
		cs.TenantColumn = spec.Column
		cs.TenantType = spec.Type
	}
	return cs
}

func applyColumnSchemaToEvent(ev *catalog.Event, cs *catalog.ColumnSchema) error {
	if len(cs.Links) > 0 || cs.MaxLinkID != 0 {
		return dberr.Internal(errors.New("event descriptor cannot hold LINK definitions"))
	}
	ev.Columns = slices.Clone(cs.Columns)
	ev.MaxColumnID = cs.MaxColumnID
	ev.MaxConstraintID = cs.MaxConstraintID
	ev.Checks = slices.Clone(cs.Checks)
	if cs.HasTenant() {
		ev.TenantKey = opt.Some(catalog.TenantKeySpec{Column: cs.TenantColumn, Type: cs.TenantType})
	} else {
		ev.TenantKey = opt.None[catalog.TenantKeySpec]()
	}
	return nil
}

// syncedObject brings a.object in sync with a.def and returns it.
// For an EVENT, a.def holds a detached ColumnSchema copy of a.object.
func (a *alteration) syncedObject() (catalog.Descriptor, error) {
	err := catalog.MatchDescriptor(a.object, catalog.DescriptorCases[error]{
		Namespace:   func(*catalog.Namespace) error { return nil },
		NominalType: func(*catalog.NominalType) error { return nil },
		Table:       func(*catalog.Table) error { return nil },
		Stream:      func(*catalog.Stream) error { return nil },
		Queue:       func(*catalog.Queue) error { return nil },
		Consumer:    func(*catalog.Consumer) error { return nil },
		Schedule:    func(*catalog.Schedule) error { return nil },
		Event: func(ev *catalog.Event) error {
			return applyColumnSchemaToEvent(ev, a.def.columns())
		},
	})
	if err != nil {
		return nil, err
	}
	return a.object, nil
}

// CreateEvent is a bound CREATE EVENT statement for a new object name.
type CreateEvent struct {
	Namespace  catalog.ObjectID
	Name, Full string
	Def        *catalog.Event
}

// AlterEvent is a bound ALTER EVENT statement: either SET settings or an
// immediate online schema alteration.
type AlterEvent struct {
	Full        string
	FullIdent   dberr.Ident
	Old, Def    *catalog.Event
	Origin      *ColumnExpr
	OriginCheck *OriginCheck
	Rename      *Rename
}

// DropEvent is a bound DROP EVENT statement.
type DropEvent struct {
	Namespace  catalog.ObjectID
	Name, Full string
	ID         catalog.ObjectID
}

func (*CreateEvent) bound() {}
func (*AlterEvent) bound()  {}
func (*DropEvent) bound()   {}

func (s *CreateEvent) accept(v statementVisitors) { v.stream.createEvent(s) }
func (s *AlterEvent) accept(v statementVisitors)  { v.stream.alterEvent(s) }
func (s *DropEvent) accept(v statementVisitors)   { v.stream.dropEvent(s) }

func (*CreateEvent) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink)) {}
func (*AlterEvent) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))  {}
func (*DropEvent) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))   {}

// eventDesc resolves name to an *catalog.Event descriptor and its namespace
// name. Wrong object kinds and missing names fail with OBJECT_NOT_FOUND.
func eventDesc(name *syntax.ObjectName, c catalog.Reader) (*catalog.Event, string, error) {
	target, nsName, found, err := lookupObject(name, c)
	if err != nil {
		return nil, "", err
	}
	if !found || target.Kind != catalog.KindEvent {
		return nil, "", catalog.NotFound(catalog.ObjectEvent, dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(name.Name)))
	}
	d, found, err := c.Descriptor(target.ID)
	if err != nil {
		return nil, "", err
	}
	ev, ok := d.(*catalog.Event)
	if !found || !ok {
		return nil, "", fmt.Errorf("the name of the event %d names no definition of an event", target.ID)
	}
	return ev, nsName, nil
}

func refuseEventLogElements(d *syntax.EventDef, full string) error {
	if err := refuseEventElements(d, full, catalog.KindEvent); err != nil {
		return err
	}
	if len(d.Links) > 0 {
		return noEventElement(dberr.Sprintf("a LINK"), full, catalog.KindEvent)
	}
	return nil
}

func (b ddlBinder) bindCreateEvent(s *syntax.CreateEvent) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivCreate, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	n, err := b.newObject(s.Name, s.IfNotExists, objEvent)
	if err != nil || n == nil {
		return nothingOr(n, err, statements.CreateEvent)
	}
	if err := refuseEventLogElements(&s.EventDef, n.full); err != nil {
		return nil, err
	}
	if err := checkTenantKeyColumnDef(s.Columns, s.TenantKey, n.full); err != nil {
		return nil, err
	}
	cs := &catalog.ColumnSchema{}
	if err := b.declaredColumns(cs, s.Columns, n.full); err != nil {
		return nil, err
	}
	if s.TenantKey != nil {
		if err := setTenantColumn(cs, s.TenantKey, n.full); err != nil {
			return nil, err
		}
	}
	sd := eventLogDef{cs: cs}
	if err := b.columnExpressions(sd, s.Columns, n.full); err != nil {
		return nil, err
	}
	if err := b.checkConstraints(sd, s.Constraints, n.full); err != nil {
		return nil, err
	}
	def := catalog.NewEvent(0)
	if err := applyColumnSchemaToEvent(def, cs); err != nil {
		return nil, err
	}
	if err := applyEventSettings(def, s.Settings, ddlsettings.Create); err != nil {
		return nil, err
	}
	return &CreateEvent{Namespace: n.ns, Name: n.name, Full: n.full, Def: def}, nil
}

func (b ddlBinder) bindAlterEvent(s *syntax.AlterEvent) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivAlter, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	old, nsName, err := eventDesc(s.Name, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	full := nsName + "." + s.Name.Name.Name
	def := old.Clone()
	out := &AlterEvent{Full: full, FullIdent: qualifiedIdent(full), Old: old, Def: def}
	if s.Alter == nil {
		if err := applyEventSettings(def, s.Settings, ddlsettings.Alter); err != nil {
			return nil, err
		}
		return out, nil
	}
	cs := eventToColumnSchema(def)
	a := &alteration{
		name:   s.Name,
		full:   full,
		kind:   catalog.KindEvent,
		old:    eventLogDef{id: old.ID, cs: eventToColumnSchema(old)},
		def:    eventLogDef{id: old.ID, cs: cs},
		object: def,
	}
	switch s.Alter.Action {
	case syntax.AlterAddColumn:
		if s.Alter.ColumnDef.AutoIncrement {
			return nil, refuseEvent(s.Alter, full, catalog.KindEvent, dberr.Sprintf("AUTO_INCREMENT column"))
		}
		_, err = b.addColumn(s.Alter, a)
	case syntax.AlterDropColumn:
		err = b.dropColumn(s.Alter, a)
	case syntax.AlterRenameTable:
		err = b.renameTable(s.Alter, a)
	case syntax.AlterRenameColumn:
		err = b.renameColumn(s.Alter, a)
	case syntax.AlterSetDefault, syntax.AlterDropDefault:
		err = b.alterDefault(s.Alter, a)
	case syntax.AlterDropConstraint:
		err = dropConstraint(s.Alter, a)
	case syntax.AlterAddConstraint:
		if s.Alter.Constraint.Kind != syntax.ConstraintCheck {
			what := dberr.Sprintf("UNIQUE constraint")
			if s.Alter.Constraint.Kind == syntax.ConstraintPrimaryKey {
				what = dberr.Sprintf("PRIMARY KEY")
			}
			return nil, refuseEvent(s.Alter, full, catalog.KindEvent, what)
		}
		out.OriginCheck, err = b.addEventCheck(s.Alter, a)
	case syntax.AlterSetDataType:
		var plan Statement
		plan, err = b.setDataType(s.Alter, a)
		if err == nil && plan != nil {
			return nil, dberr.Internal(fmt.Errorf("ALTER EVENT SET DATA TYPE produced a DDL job plan"))
		}
	case syntax.AlterDropExpression:
		err = b.dropExpression(s.Alter, a)
	case syntax.AlterAddField:
		err = b.addField(s.Alter, a)
	case syntax.AlterRenameField:
		err = b.renameFieldAction(s.Alter, a)
	case syntax.AlterDropField:
		err = b.dropField(s.Alter, a)
	case syntax.AlterAddLink, syntax.AlterDropLink:
		return nil, refuseEvent(s.Alter, full, catalog.KindEvent, dberr.Sprintf("LINK"))
	case syntax.AlterAddIndex, syntax.AlterDropIndex, syntax.AlterRebuildIndex:
		return nil, refuseEvent(s.Alter, full, catalog.KindEvent, dberr.Sprintf("INDEX"))
	case syntax.AlterRebuildConstraint:
		return nil, refuseEvent(s.Alter, full, catalog.KindEvent, dberr.Sprintf("unique constraint"))
	case syntax.AlterSetTTL, syntax.AlterDropTTL:
		return nil, refuseEvent(s.Alter, full, catalog.KindEvent, dberr.Sprintf("TTL"))
	default:
		return nil, dberr.Internal(fmt.Errorf("bind alter event: unexpected action %d", s.Alter.Action))
	}
	if err != nil {
		return nil, err
	}
	if _, err := a.syncedObject(); err != nil {
		return nil, err
	}
	out.Origin, out.Rename = a.origin, a.rename
	return out, nil
}

func applyEventSettings(def *catalog.Event, list []*syntax.Setting, op ddlsettings.Op) error {
	values, err := ddlsettings.Event.Check(op, list)
	if err != nil {
		return err
	}
	if err := ddlsettings.CheckPerTenant("event", values, def.HasTenant()); err != nil {
		return err
	}
	for name, v := range values {
		switch name {
		case "max_age":
			if v.Null {
				def.MaxAge = opt.None[ids.DurationMicros]()
			} else {
				def.MaxAge = opt.Some(ids.DurationMicros(v.Interval.Micros()))
			}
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
			return fmt.Errorf("the settings of an event have the setting %q, which an event does not have", name)
		}
	}
	return nil
}

func (b ddlBinder) bindDropEvent(s *syntax.DropEvent) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivDrop, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	def, nsName, err := eventDesc(s.Name, b.s.cfg.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{Kind: statements.DropEvent}, nil
		}
		return nil, err
	}
	ns, _, err := namespace(s.Name.Schema, b.s.cfg.catalog.Uses)
	if err != nil {
		return nil, err
	}
	return &DropEvent{Namespace: ns, Name: s.Name.Name.Name, Full: nsName + "." + s.Name.Name.Name, ID: def.ID}, nil
}

func (b ddlBinder) bindTruncateEvent(s *syntax.TruncateEvent) (Statement, error) {
	_, nsName, err := eventDesc(s.Event, b.s.cfg.catalog.Uses)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordEventPriv(authz.PrivTruncate, eventEvent, nsName, s.Event.Name.Name); err != nil {
		return nil, err
	}
	return nil, notBuilt(dberr.Sprintf("this server does not run %s", dberr.IdentOf(statements.TruncateEvent)))
}
