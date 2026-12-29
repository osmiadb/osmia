package bind

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// A Schedule shares the names of a namespace with the other objects. A
// statement on a Schedule that names another object finds no Schedule, and
// fails with OBJECT_NOT_FOUND.

// CreateSchedule is a CREATE SCHEDULE of a Schedule whose name no object
// has.
type CreateSchedule struct {
	// Namespace is the namespace of the Schedule, Name the name of the
	// Schedule in it, and Full the name with the namespace.
	Namespace  catalog.ObjectID
	Name, Full string
	// Def is the definition of the Schedule, with the object ID 0. The
	// Schedule gets its object ID when the statement runs.
	Def *catalog.Schedule
}

// AlterSchedule is an ALTER SCHEDULE of a Schedule that exists.
type AlterSchedule struct {
	// Full is the name of the Schedule with its namespace.
	Full string
	// Def is the definition of the Schedule with the settings after the
	// statement.
	Def *catalog.Schedule
}

// DropSchedule is a DROP SCHEDULE of a Schedule that exists.
type DropSchedule struct {
	// Namespace is the namespace of the Schedule, Schema its name, Name the
	// name of the Schedule in it, and ID its object ID.
	Namespace    catalog.ObjectID
	Schema, Name string
	ID           catalog.ObjectID
}

func (*CreateSchedule) bound() {}
func (*AlterSchedule) bound()  {}
func (*DropSchedule) bound()   {}

func (s *CreateSchedule) accept(v statementVisitors) { v.stream.createSchedule(s) }
func (s *AlterSchedule) accept(v statementVisitors)  { v.stream.alterSchedule(s) }
func (s *DropSchedule) accept(v statementVisitors)   { v.stream.dropSchedule(s) }

func (*CreateSchedule) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink)) {}
func (*AlterSchedule) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))  {}
func (*DropSchedule) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))   {}

// schedule returns the definition of the Schedule name, its namespace, and
// the name of the namespace. It reads the names and the definition from c.
// It returns OBJECT_NOT_FOUND when the namespace or the Schedule does not
// exist, also when the name names another kind of object.
func schedule(name *syntax.ObjectName, c catalog.Reader) (*catalog.Schedule, catalog.ObjectID, string, error) {
	ns, nsName, err := namespace(name.Schema, c)
	if err != nil {
		return nil, 0, "", err
	}
	target, found, err := c.Name(ns, name.Name.Name)
	if err != nil {
		return nil, 0, "", err
	}
	if !found || target.Kind != catalog.KindSchedule {
		return nil, 0, "", catalog.NotFound(catalog.ObjectSchedule, dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(name.Name)))
	}
	d, found, err := c.Descriptor(target.ID)
	if err != nil {
		return nil, 0, "", err
	}
	s, ok := d.(*catalog.Schedule)
	if !found || !ok {
		return nil, 0, "", fmt.Errorf("the name of the schedule %d names no definition of a schedule", target.ID)
	}
	return s, ns, nsName, nil
}

// bindCreateSchedule binds CREATE SCHEDULE [IF NOT EXISTS] <schedule> WITH
// (cron = <expression>, <setting> = <value>, ...). It reads the names of the
// namespace and of the Schedule through Reads, so the transaction reads
// that the name is not used. With IF NOT EXISTS, a name that an object
// already has binds to Nothing, and the statement does not check the
// settings.
func (b ddlBinder) bindCreateSchedule(s *syntax.CreateSchedule) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivCreate, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	n, err := b.newObject(s.Name, s.IfNotExists, objSchedule)
	if err != nil || n == nil {
		return nothingOr(n, err, statements.CreateSchedule)
	}
	values, err := ddlsettings.CheckSchedule(ddlsettings.Create, s.Settings, s.SettingsForm)
	if err != nil {
		return nil, err
	}
	def := &catalog.Schedule{}
	if err := setSchedule(def, values); err != nil {
		return nil, err
	}
	return &CreateSchedule{Namespace: n.ns, Name: n.name, Full: n.full, Def: def}, nil
}

// bindAlterSchedule binds ALTER SCHEDULE <schedule> SET (<setting> = <value>,
// ...). It reads the names and the definition of the Schedule through
// Reads, so the transaction reads the definition that it changes.
func (b ddlBinder) bindAlterSchedule(s *syntax.AlterSchedule) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivAlter, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	old, _, nsName, err := schedule(s.Name, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	values, err := ddlsettings.CheckSchedule(ddlsettings.Alter, s.Settings, s.SettingsForm)
	if err != nil {
		return nil, err
	}
	def := old.Clone()
	if err := setSchedule(def, values); err != nil {
		return nil, err
	}
	return &AlterSchedule{Full: nsName + "." + s.Name.Name.Name, Def: def}, nil
}

// setSchedule sets the settings values of a CREATE SCHEDULE or an ALTER
// SCHEDULE in the definition def, by their names, and checks the retry
// delays of the result. A Schedule has no limit for one tenant, which
// ddlsettings.Schedule does not list.
func setSchedule(def *catalog.Schedule, values map[string]ddlsettings.Value) error {
	for name, v := range values {
		switch name {
		case "cron":
			def.Cron = v.Text
		case "time_zone":
			def.TimeZone = v.Text
		case "max_bytes":
			def.MaxSizeBytes = v.Size
		default:
			if !setDelivery(&def.DeliveryPolicy, name, v) {
				return fmt.Errorf("the settings of a schedule have the setting %q, which a schedule does not have", name)
			}
		}
	}
	return ddlsettings.CheckRetryDelays(def.RetryDelayMin, def.RetryDelayMax)
}

// bindDropSchedule binds DROP SCHEDULE [IF EXISTS] <schedule> [CASCADE]. It
// reads the names and the definition of the Schedule through Reads, so the
// transaction reads the definition that it removes. Nothing depends on a
// Schedule, so CASCADE binds to the same. With IF EXISTS, a Schedule that
// does not exist binds to Nothing.
func (b ddlBinder) bindDropSchedule(s *syntax.DropSchedule) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivDrop, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	def, ns, nsName, err := schedule(s.Name, b.s.cfg.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{Kind: statements.DropSchedule}, nil
		}
		return nil, err
	}
	return &DropSchedule{Namespace: ns, Schema: nsName, Name: s.Name.Name.Name, ID: def.ID}, nil
}
