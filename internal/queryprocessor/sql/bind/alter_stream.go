package bind

import (
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The events of a Stream and of a Queue have columns, CHECK constraints,
// and LINKs that follow the rules of those of a table, and a TENANT KEY,
// with no primary key, no index, no unique constraint, no AUTO_INCREMENT, no
// ENFORCED link, and no TTL. CREATE STREAM, CREATE QUEUE, ALTER STREAM, and
// ALTER QUEUE so bind the events against their catalog.ColumnSchema with the
// steps of CREATE TABLE and the actions of ALTER TABLE that a table and the
// events share, after they refuse what the events do not have. The events
// never change after they are written, so ALTER takes only an action that
// changes the definition alone, whatever the events are: an action that
// would check or fill the events, such as ADD COLUMN with uuidv7(), takes
// only an object that the transaction created, which has no event
// (alter_class.go). ADD CHECK on an object with events takes a condition
// that reads only columns that the transaction added, whose values in the
// events are the values that ADD COLUMN gave them: the statement checks the
// condition on those values once.

// cloneEvents returns a copy of d, a Stream or a Queue, that a statement
// can change, and the events of the copy. It returns false for another
// object.
func cloneEvents(d catalog.Descriptor) (catalog.Descriptor, *catalog.EventSchema, bool) {
	switch d := d.(type) {
	case *catalog.Stream:
		c := d.Clone()
		return c, &c.Schema, true
	case *catalog.Queue:
		c := d.Clone()
		return c, &c.Schema, true
	case *catalog.Namespace, *catalog.NominalType, *catalog.Table, *catalog.Consumer, *catalog.Schedule, *catalog.Event:
	}
	return d, nil, false
}

// eventSchema binds the definition of the events of the statement that
// creates the Stream or the Queue full, of the kind kind, whose name has
// its namespace: the columns, the CHECK constraints, the LINKs, and TENANT
// KEY of d.
func (b ddlBinder) eventSchema(d *syntax.EventDef, full string, kind catalog.ObjectKind) (catalog.EventSchema, error) {
	if err := refuseEventElements(d, full, kind); err != nil {
		return catalog.EventSchema{}, err
	}
	if err := checkTenantKeyColumnDef(d.Columns, d.TenantKey, full); err != nil {
		return catalog.EventSchema{}, err
	}
	var e catalog.EventSchema
	if err := b.declaredColumns(&e.ColumnSchema, d.Columns, full); err != nil {
		return catalog.EventSchema{}, err
	}
	if d.TenantKey != nil {
		if err := setTenantColumn(&e.ColumnSchema, d.TenantKey, full); err != nil {
			return catalog.EventSchema{}, err
		}
	}
	def := eventsDef{e: &e}
	// The links come after the expressions, which give each generated
	// column its expression: a link takes no generated column.
	if err := b.columnExpressions(def, d.Columns, full); err != nil {
		return catalog.EventSchema{}, err
	}
	counts := map[uint64]int{}
	for _, ld := range d.Links {
		if err := checkEventLinkName(ld.Name, kind); err != nil {
			return catalog.EventSchema{}, err
		}
		if err := b.addTableLink(def, ld, nil, full, counts, nil); err != nil {
			return catalog.EventSchema{}, err
		}
	}
	if err := b.checkConstraints(def, d.Constraints, full); err != nil {
		return catalog.EventSchema{}, err
	}
	return e, nil
}

// refuseEventElements fails with INVALID_REQUEST when d, the definition of
// the events of the object full of the kind kind, has an element that
// events do not have: a primary key, a unique constraint, an index, an
// AUTO_INCREMENT column, or an ENFORCED link.
func refuseEventElements(d *syntax.EventDef, full string, kind catalog.ObjectKind) error {
	var what dberr.Msg
	switch {
	case slices.ContainsFunc(d.Constraints, func(c *syntax.Constraint) bool { return c.Kind == syntax.ConstraintPrimaryKey }):
		what = dberr.Sprintf("a PRIMARY KEY")
	case slices.ContainsFunc(d.Constraints, func(c *syntax.Constraint) bool { return c.Kind == syntax.ConstraintUnique }):
		what = dberr.Sprintf("a UNIQUE constraint")
	case len(d.Indexes) > 0:
		what = dberr.Sprintf("an INDEX")
	case slices.ContainsFunc(d.Columns, func(c *syntax.ColumnDef) bool { return c.AutoIncrement }):
		what = dberr.Sprintf("an AUTO_INCREMENT column")
	case slices.ContainsFunc(d.Links, func(l *syntax.LinkDef) bool { return l.Enforced }):
		what = dberr.Sprintf("an ENFORCED link")
	default:
		return nil
	}
	return noEventElement(what, full, kind)
}

// checkEventLinkName returns INVALID_VALUE when name, the name that a
// statement gives to a new link of a Stream or a Queue of the kind kind,
// begins with reservedPrefix: the system columns of the events have such
// names, and a link and a column of one object do not share a name.
func checkEventLinkName(name *syntax.Ident, kind catalog.ObjectKind) error {
	if strings.HasPrefix(name.Name, reservedPrefix) {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the name of the link %s of a %s begins with %q, which the DB keeps for the system columns of the events", dberr.IdentOf(name), objectKindWord(kind), reservedPrefix))
	}
	return nil
}

// noEventElement returns the INVALID_REQUEST error of what, an element of a
// table that the events of the object full of the kind kind do not have.
func noEventElement(what dberr.Msg, full string, kind catalog.ObjectKind) error {
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the %s %s has %s, which the events of %s do not have: an event is written once and has no key", objectKindWord(kind), qualifiedIdent(full), what, objectKindWithArticle(kind)))
}

// AlterStream is an ALTER STREAM or an ALTER QUEUE of an object that
// exists: SET <setting> = <value>, ..., which changes its settings, or an action on its
// events, which changes the definition alone.
type AlterStream struct {
	// Kind is KindStream or KindQueue.
	Kind catalog.ObjectKind
	// Full is the name of the object with its namespace. FullIdent carries
	// the validated qualified name for errors and logs.
	Full      string
	FullIdent dberr.Ident
	// Old is the definition of the object before the statement, and Def the
	// definition after it: a *catalog.Stream or a *catalog.Queue.
	Old, Def catalog.Descriptor
	// Peers are the definitions of the tables that the statement changes
	// with the object: the targets of a link that it adds or drops, or of the
	// links of an object that it renames.
	Peers []catalog.TableDefinition
	// Origin is the DEFAULT of the column that ADD COLUMN adds, which the
	// statement evaluates once, at the transaction time, into the
	// OriginDefault of the column in Def: the value that the events written
	// before it read. It is nil for another action.
	Origin *ColumnExpr
	// OriginCheck is the CHECK constraint that ADD CHECK adds to an object
	// that existed before the transaction, when the statement checks it on
	// the values that the events written before the transaction read: the
	// OriginDefault of each column that the condition reads, all added by
	// the transaction. It is nil for another action.
	OriginCheck *OriginCheck
	// Rename is the name that RENAME TO gives the object, or nil for another
	// action.
	Rename *Rename
	// CheckLinks is true when SET DATA TYPE switched a column between a
	// nominal type and its base type: the transaction checks the types of
	// the links of the object at its end.
	CheckLinks bool
}

// OriginCheck is a CHECK constraint that the statement checks on the
// values of the events that are there.
type OriginCheck struct {
	Check
	// Columns are the positions of the columns of Def that the condition
	// reads. The other values of the row are NULL.
	Columns []int
}

// eventObject returns the definition of the Stream or the Queue name, of the
// kind kind, and the name of its namespace. It reads the names and the
// definition from c. It returns OBJECT_NOT_FOUND when the namespace or the
// object does not exist, also when the name names an object of another
// kind.
func eventObject(kind catalog.ObjectKind, name *syntax.ObjectName, c catalog.Reader) (catalog.Descriptor, string, error) {
	if kind == catalog.KindStream {
		s, nsName, err := stream(name, c)
		if err != nil {
			return nil, "", err
		}
		return s, nsName, nil
	}
	q, nsName, err := queue(name, c)
	if err != nil {
		return nil, "", err
	}
	return q, nsName, nil
}

// bindAlterEvents binds ALTER STREAM and ALTER QUEUE, of the kind kind. It
// reads the names and the definition of the object through Reads, so the
// transaction reads the definition that it changes, and conflicts with
// another change of it.
func (b ddlBinder) bindAlterEvents(kind catalog.ObjectKind, s *syntax.AlterEvents) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivAlter, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	if s.Alter != nil && s.Alter.Action == syntax.AlterAddLink && s.Alter.Link != nil {
		if err := b.recordLinkSchemas([]*syntax.LinkDef{s.Alter.Link}); err != nil {
			return nil, err
		}
	}
	old, nsName, err := eventObject(kind, s.Name, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	full := nsName + "." + s.Name.Name.Name
	def, events, _ := cloneEvents(old)
	out := &AlterStream{Kind: kind, Full: full, FullIdent: qualifiedIdent(full), Old: old, Def: def}
	if s.Alter == nil {
		if err := setEventSettings(out.Def, s.Settings, ddlsettings.Alter); err != nil {
			return nil, err
		}
		return out, nil
	}
	id := old.Object().ID
	oldEvents, _ := catalog.EventsOf(old)
	a := &alteration{name: s.Name, full: full, kind: kind, old: eventsDef{id: id, e: oldEvents}, def: eventsDef{id: id, e: events}, object: def}
	switch s.Alter.Action {
	case syntax.AlterAddColumn:
		if s.Alter.ColumnDef.AutoIncrement {
			return nil, refuseEvent(s.Alter, full, kind, dberr.Sprintf("AUTO_INCREMENT column"))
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
	case syntax.AlterDropLink:
		err = b.dropLink(s.Alter, a)
	case syntax.AlterAddConstraint:
		if s.Alter.Constraint.Kind != syntax.ConstraintCheck {
			return nil, refuseEvent(s.Alter, full, kind, dberr.Sprintf("UNIQUE constraint"))
		}
		out.OriginCheck, err = b.addEventCheck(s.Alter, a)
	case syntax.AlterAddLink:
		if s.Alter.Link.Enforced {
			return nil, refuseEvent(s.Alter, full, kind, dberr.Sprintf("ENFORCED link"))
		}
		if err = checkEventLinkName(s.Alter.Link.Name, kind); err == nil {
			err = b.addTableLink(a.def, s.Alter.Link, nil, full, map[uint64]int{}, a)
		}
	case syntax.AlterSetDataType:
		var plan Statement
		plan, err = b.setDataType(s.Alter, a)
		if err == nil && plan != nil {
			return nil, dberr.Internal(fmt.Errorf("ALTER %s SET DATA TYPE produced a DDL job plan", kind))
		}
	case syntax.AlterDropExpression:
		err = b.dropExpression(s.Alter, a)
	case syntax.AlterAddField:
		err = b.addField(s.Alter, a)
	case syntax.AlterRenameField:
		err = b.renameFieldAction(s.Alter, a)
	case syntax.AlterDropField:
		err = b.dropField(s.Alter, a)
	case syntax.AlterAddIndex, syntax.AlterDropIndex, syntax.AlterRebuildIndex:
		return nil, refuseEvent(s.Alter, full, kind, dberr.Sprintf("INDEX"))
	case syntax.AlterRebuildConstraint:
		return nil, refuseEvent(s.Alter, full, kind, dberr.Sprintf("unique constraint"))
	case syntax.AlterSetTTL, syntax.AlterDropTTL:
		return nil, refuseEvent(s.Alter, full, kind, dberr.Sprintf("TTL"))
	}
	if err != nil {
		return nil, err
	}
	out.Peers, out.Origin, out.Rename, out.CheckLinks = a.peers, a.origin, a.rename, a.checkLinks
	return out, nil
}

// refuseEvent fails with INVALID_REQUEST when the action of s is one that
// ALTER STREAM, ALTER QUEUE, and ALTER EVENT do not take on the object full
// of the kind kind: what names the unsupported feature.
func refuseEvent(s *syntax.SchemaAlteration, full string, kind catalog.ObjectKind, what dberr.Msg) error {
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("ALTER %s ... %s of the %s %s: the events of %s have no %s", objectKindUpper(kind), alterActionMsg(s.Action), objectKindWord(kind), qualifiedIdent(full), objectKindWithArticle(kind), what))
}

// addEventCheck binds ADD [CONSTRAINT <name>] CHECK (<condition>) into a,
// which alters the events of a Stream, a Queue, or an Event. On an object that
// the transaction created, which has no event, the constraint is added as
// CREATE would add it. On an object that existed before, the condition
// reads only columns that the transaction added, whose values in each event
// that is there are the values that ADD COLUMN gave them: it returns the
// constraint, which the statement checks on those values. A condition that
// reads a column that was there before fails with INVALID_REQUEST: the
// statement would check each event.
func (b ddlBinder) addEventCheck(s *syntax.SchemaAlteration, a *alteration) (*OriginCheck, error) {
	if err := b.checkConstraints(a.def, []*syntax.Constraint{s.Constraint}, a.full); err != nil {
		return nil, err
	}
	id := a.def.objectID()
	d, existed, err := b.s.cfg.catalog.Snapshot.Descriptor(id)
	if err != nil || !existed {
		return nil, err
	}
	if d == nil {
		return nil, fmt.Errorf("the object %d of the ALTER of the events %s has no events at the snapshot", id, a.full)
	}
	hasCol, ok := snapshotColumnIndex(d)
	if !ok {
		return nil, fmt.Errorf("the object %d of the ALTER of the events %s has no events at the snapshot", id, a.full)
	}
	reads := map[int]bool{}
	x, err := b.checkCondition(s.Constraint.Check, defRow(a.def, a.full), reads)
	if err != nil {
		return nil, err
	}
	def := a.def.columns()
	last := def.Checks[len(def.Checks)-1]
	out := &OriginCheck{Check: Check{Name: last.Name, NameIdent: dberr.IdentOf(last), Condition: x.AsEval()}}
	for pos, col := range def.Columns {
		if !reads[pos] {
			continue
		}
		if hasCol(col.ID) {
			withArticle := objectKindWithArticle(a.kind)
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the CHECK constraint %s of the %s %s reads the column %s, which the events that are there have, and the events do not change to be checked; a CHECK constraint added to %s that has events reads only columns that the same transaction added", dberr.IdentOf(def.Checks[len(def.Checks)-1]), objectKindWord(a.kind), qualifiedIdent(a.full), dberr.IdentOf(col), withArticle))
		}
		out.Columns = append(out.Columns, pos)
	}
	return out, nil
}

func snapshotColumnIndex(d catalog.Descriptor) (func(catalog.ColumnID) bool, bool) {
	fn := catalog.MatchDescriptor(d, catalog.DescriptorCases[func(catalog.ColumnID) bool]{
		Namespace:   func(*catalog.Namespace) func(catalog.ColumnID) bool { return nil },
		NominalType: func(*catalog.NominalType) func(catalog.ColumnID) bool { return nil },
		Table:       func(*catalog.Table) func(catalog.ColumnID) bool { return nil },
		Stream: func(s *catalog.Stream) func(catalog.ColumnID) bool {
			return func(id catalog.ColumnID) bool { _, ok := s.Schema.ColumnIndex(id); return ok }
		},
		Queue: func(q *catalog.Queue) func(catalog.ColumnID) bool {
			return func(id catalog.ColumnID) bool { _, ok := q.Schema.ColumnIndex(id); return ok }
		},
		Consumer: func(*catalog.Consumer) func(catalog.ColumnID) bool { return nil },
		Schedule: func(*catalog.Schedule) func(catalog.ColumnID) bool { return nil },
		Event: func(e *catalog.Event) func(catalog.ColumnID) bool {
			return func(id catalog.ColumnID) bool { _, ok := e.ColumnIndex(id); return ok }
		},
	})
	return fn, fn != nil
}

// setEventSettings checks the settings list of a statement of the kind op
// on d, a Stream or a Queue, and sets them in d.
func setEventSettings(d catalog.Descriptor, list []*syntax.Setting, op ddlsettings.Op) error {
	switch d := d.(type) {
	case *catalog.Stream:
		values, err := ddlsettings.Stream.Check(op, list)
		if err != nil {
			return err
		}
		if err := ddlsettings.CheckPerTenant("stream", values, d.Schema.HasTenant()); err != nil {
			return err
		}
		return setStream(d, values)
	case *catalog.Queue:
		values, err := ddlsettings.CheckQueue(op, list, d.Schema.HasTenant())
		if err != nil {
			return err
		}
		return setQueue(d, values)
	case *catalog.Namespace, *catalog.NominalType, *catalog.Table, *catalog.Consumer, *catalog.Schedule, *catalog.Event:
	}
	return fmt.Errorf("the settings of %T, which is no Stream and no Queue", d)
}
