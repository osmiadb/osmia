package bind

import (
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The events of a Stream and of a Queue have columns, CHECK constraints,
// and LINKs that follow the rules of those of a table, and a TENANT KEY,
// with no primary key, no index, no unique constraint, no AUTO_INCREMENT, no
// ENFORCED link, and no TTL. CREATE STREAM, CREATE QUEUE, ALTER STREAM, and
// ALTER QUEUE so bind the events as a table without a primary key, which
// EventTable gives, with the steps of CREATE TABLE and the actions of ALTER
// TABLE, after they refuse what the events do not have. The events never
// change after they are written, so ALTER takes only an action that changes
// the definition alone, whatever the events are: an action that would check
// or fill the events, such as ADD COLUMN with uuidv7(), takes only an
// object that the transaction created, which has no event (alter_class.go).
// ADD CHECK on an object with events takes a condition that reads only
// columns that the transaction added, whose values in the events are the
// values that ADD COLUMN gave them: the statement checks the condition on
// those values once.

// EventTable returns the definition of a table with the object ID id that
// has the columns, the CHECK constraints, the links, and the TENANT KEY of
// e, and no primary key. Its lists are copies, which a statement can change
// while e stays as it is.
func EventTable(id catalog.ObjectID, e catalog.EventSchema) *catalog.Table {
	e = e.Clone()
	t := catalog.NewTable(id)
	t.Columns, t.MaxColumnID, t.MaxConstraintID, t.MaxLinkID = e.Columns, e.MaxColumnID, e.MaxConstraintID, e.MaxLinkID
	t.TenantColumn, t.TenantType = e.TenantColumn, e.TenantType
	t.Checks, t.Links = e.Checks, e.Links
	return t
}

// eventSchemaOf returns the events of t, a table that EventTable gave and a
// statement changed.
func eventSchemaOf(t *catalog.Table) catalog.EventSchema {
	return catalog.EventSchema{
		Columns:         t.Columns,
		MaxColumnID:     t.MaxColumnID,
		MaxConstraintID: t.MaxConstraintID,
		MaxLinkID:       t.MaxLinkID,
		TenantColumn:    t.TenantColumn,
		TenantType:      t.TenantType,
		Checks:          t.Checks,
		Links:           t.Links,
	}
}

// EventSchemaOf returns the definition of the events of d, a Stream or a
// Queue, which the caller can change. It returns nil for another object.
func EventSchemaOf(d catalog.Descriptor) *catalog.EventSchema {
	switch d := d.(type) {
	case *catalog.Stream:
		return &d.Schema
	case *catalog.Queue:
		return &d.Schema
	}
	return nil
}

// cloneEvents returns a copy of d, a Stream or a Queue, that a statement
// can change.
func cloneEvents(d catalog.Descriptor) catalog.Descriptor {
	switch d := d.(type) {
	case *catalog.Stream:
		return d.Clone()
	case *catalog.Queue:
		return d.Clone()
	}
	panic(fmt.Sprintf("bind: %T is no Stream and no Queue", d))
}

// eventSchema binds the definition of the events of the statement that
// creates the Stream or the Queue name, of the kind kind, whose name with
// its namespace is full: the columns, the CHECK constraints, the LINKs, and
// TENANT KEY of d.
func (b *binder) eventSchema(d *syntax.EventDef, name *syntax.ObjectName, full string, kind catalog.ObjectKind) (catalog.EventSchema, error) {
	if err := refuseEventElements(d, full, kind); err != nil {
		return catalog.EventSchema{}, err
	}
	decl := &syntax.CreateTable{Name: name, Columns: d.Columns, Constraints: d.Constraints, Links: d.Links}
	if d.TenantKey != nil {
		decl.Scope, decl.TenantKey = syntax.ScopeTenant, d.TenantKey
	}
	if err := checkTenantKeyColumnDef(decl, full); err != nil {
		return catalog.EventSchema{}, err
	}
	t := catalog.NewTable(0)
	if err := b.declaredColumns(t, decl, full); err != nil {
		return catalog.EventSchema{}, err
	}
	if err := tenantKey(t, decl, full); err != nil {
		return catalog.EventSchema{}, err
	}
	// The links come after the expressions, which give each generated
	// column its expression: a link takes no generated column.
	if err := b.columnExpressions(t, decl, full); err != nil {
		return catalog.EventSchema{}, err
	}
	counts := map[uint64]int{}
	for _, ld := range d.Links {
		if err := checkEventLinkName(ld.Name.Name, kind); err != nil {
			return catalog.EventSchema{}, err
		}
		if err := b.addTableLink(t, ld, nil, full, counts, nil); err != nil {
			return catalog.EventSchema{}, err
		}
	}
	if err := b.checkConstraints(t, decl, full); err != nil {
		return catalog.EventSchema{}, err
	}
	return eventSchemaOf(t), nil
}

// refuseEventElements fails with INVALID_REQUEST when d, the definition of
// the events of the object full of the kind kind, has an element that
// events do not have: a primary key, a unique constraint, an index, an
// AUTO_INCREMENT column, an ENFORCED link, or a TTL.
func refuseEventElements(d *syntax.EventDef, full string, kind catalog.ObjectKind) error {
	var what string
	switch {
	case slices.ContainsFunc(d.Constraints, func(c *syntax.Constraint) bool { return c.Kind == syntax.ConstraintPrimaryKey }):
		what = "a PRIMARY KEY"
	case slices.ContainsFunc(d.Constraints, func(c *syntax.Constraint) bool { return c.Kind == syntax.ConstraintUnique }):
		what = "a UNIQUE constraint"
	case len(d.Indexes) > 0:
		what = "an INDEX"
	case slices.ContainsFunc(d.Columns, func(c *syntax.ColumnDef) bool { return c.AutoIncrement }):
		what = "an AUTO_INCREMENT column"
	case slices.ContainsFunc(d.Links, func(l *syntax.LinkDef) bool { return l.Enforced }):
		what = "an ENFORCED link"
	case len(d.InTupleTTLs) > 0 || slices.ContainsFunc(d.Columns, func(c *syntax.ColumnDef) bool { return c.TTL != nil }):
		what = "a TTL"
	default:
		return nil
	}
	return noEventElement(what, full, kind)
}

// checkEventLinkName returns INVALID_VALUE when name, the name that a
// statement gives to a new link of a Stream or a Queue of the kind kind,
// begins with reservedPrefix: the system columns of the events have such
// names, and a link and a column of one object do not share a name.
func checkEventLinkName(name string, kind catalog.ObjectKind) error {
	if strings.HasPrefix(name, reservedPrefix) {
		//msgcheck:allow the message holds the name of a link and the kind of an object, which the rule allows
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the name of the link %s of a %s begins with %q, which the DB keeps for the system columns of the events", name, kind, reservedPrefix))
	}
	return nil
}

// noEventElement returns the INVALID_REQUEST error of what, an element of a
// table that the events of the object full of the kind kind do not have.
func noEventElement(what, full string, kind catalog.ObjectKind) error {
	//msgcheck:allow the message holds the kind and the name of an object, which the rule allows; what is a constant of the callers
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the %s %s has %s, which the events of a %s do not have: an event is written once and has no key", kind, full, what, kind))
}

// AlterStream is an ALTER STREAM or an ALTER QUEUE of an object that
// exists: SET (...), which changes its settings, or an action on its
// events, which changes the definition alone.
type AlterStream struct {
	// Kind is KindStream or KindQueue.
	Kind catalog.ObjectKind
	// Full is the name of the object with its namespace.
	Full string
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
func (b *binder) bindAlterEvents(kind catalog.ObjectKind, s *syntax.AlterEvents) (Statement, error) {
	old, nsName, err := eventObject(kind, s.Name, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	full := nsName + "." + s.Name.Name.Name
	out := &AlterStream{Kind: kind, Full: full, Old: old, Def: cloneEvents(old)}
	if s.Alter == nil {
		if err := setEventSettings(out.Def, s.Settings, ddlsettings.Alter); err != nil {
			return nil, err
		}
		return out, nil
	}
	if err := refuseEventAction(s.Alter, full, kind); err != nil {
		return nil, err
	}
	id := old.Object().ID
	schema := EventSchemaOf(out.Def)
	a := &AlterTable{Full: full, Old: EventTable(id, *EventSchemaOf(old)), Def: EventTable(id, *schema), kind: kind}
	//exhaustive:ignore
	switch s.Alter.Action {
	case syntax.AlterAddColumn, syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterDropConstraint, syntax.AlterDropLink:
		err = b.alterColumns(s.Alter, a)
	case syntax.AlterAddConstraint:
		out.OriginCheck, err = b.addEventCheck(s.Alter, a)
	case syntax.AlterAddLink:
		if err = checkEventLinkName(s.Alter.Link.Name.Name, kind); err == nil {
			err = b.addTableLink(a.Def, s.Alter.Link, nil, full, map[uint64]int{}, a)
		}
	default:
		err = b.alterTypes(s.Alter, a)
	}
	if err != nil {
		return nil, err
	}
	*schema = eventSchemaOf(a.Def)
	out.Peers, out.Origin, out.Rename, out.CheckLinks = a.Peers, a.Origin, a.Rename, a.CheckLinks
	return out, nil
}

// refuseEventAction fails with INVALID_REQUEST when the action of s is one
// that ALTER STREAM and ALTER QUEUE do not take on the object full of the
// kind kind: an action on an index, a unique constraint, or a TTL, which
// the events do not have, an AUTO_INCREMENT column, and an ENFORCED link.
func refuseEventAction(s *syntax.AlterTable, full string, kind catalog.ObjectKind) error {
	what := ""
	//exhaustive:ignore
	switch s.Action {
	case syntax.AlterAddIndex, syntax.AlterDropIndex, syntax.AlterRebuildIndex:
		what = "an INDEX"
	case syntax.AlterRebuildConstraint:
		what = "a unique constraint"
	case syntax.AlterSetTTL, syntax.AlterDropTTL, syntax.AlterSetColumnTTL, syntax.AlterDropColumnTTL:
		what = "a TTL"
	case syntax.AlterAddColumn:
		switch {
		case s.ColumnDef.AutoIncrement:
			what = "an AUTO_INCREMENT column"
		case s.ColumnDef.TTL != nil:
			what = "a TTL"
		}
	case syntax.AlterAddConstraint:
		if s.Constraint.Kind != syntax.ConstraintCheck {
			what = "a UNIQUE constraint"
		}
	case syntax.AlterAddLink:
		if s.Link.Enforced {
			what = "an ENFORCED link"
		}
	}
	if what == "" {
		return nil
	}
	//msgcheck:allow the message holds the words of an action, and the kind and the name of an object, which the rule allows; what is a constant
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("ALTER %s ... %s of the %s %s: the events of a %s have no %s", strings.ToUpper(kind.String()), s.Action, kind, full, kind, strings.TrimPrefix(strings.TrimPrefix(what, "an "), "a ")))
}

// addEventCheck binds ADD [CONSTRAINT <name>] CHECK (<condition>) into a,
// whose table holds the events of a Stream or a Queue. On an object that
// the transaction created, which has no event, the constraint is added as
// CREATE would add it. On an object that existed before, the condition
// reads only columns that the transaction added, whose values in each event
// that is there are the values that ADD COLUMN gave them: it returns the
// constraint, which the statement checks on those values. A condition that
// reads a column that was there before fails with INVALID_REQUEST: the
// statement would check each event.
func (b *binder) addEventCheck(s *syntax.AlterTable, a *AlterTable) (*OriginCheck, error) {
	decl := &syntax.CreateTable{Name: s.Name, Constraints: []*syntax.Constraint{s.Constraint}}
	if err := b.checkConstraints(a.Def, decl, a.Full); err != nil {
		return nil, err
	}
	d, existed, err := b.catalog.Snapshot.Descriptor(a.Def.ID)
	if err != nil || !existed {
		return nil, err
	}
	before := EventSchemaOf(d)
	if before == nil {
		return nil, fmt.Errorf("the object %d of the ALTER of the events %s has no events at the snapshot", a.Def.ID, a.Full)
	}
	reads := map[int]bool{}
	short := s.Name.Name.Name
	schema, _ := catalog.SplitName(a.Full)
	x, err := b.checkCondition(s.Constraint.Check, Table{TableRef: catalog.TableRef{Def: a.Def, Name: a.Full}, Schema: schema, Object: short, As: short}, reads)
	if err != nil {
		return nil, err
	}
	out := &OriginCheck{Check: Check{Name: a.Def.Checks[len(a.Def.Checks)-1].Name, Condition: x}}
	for pos, col := range a.Def.Columns {
		if !reads[pos] {
			continue
		}
		if _, had := before.ColumnIndex(col.ID); had {
			_, word := a.object()
			//msgcheck:allow the message holds the names of a column and an object, which the rule allows
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the CHECK constraint %s of the %s %s reads the column %s, which the events that are there have, and the events do not change to be checked; a CHECK constraint added to a %s that has events reads only columns that the same transaction added", out.Name, word, a.Full, col.Name, word))
		}
		out.Columns = append(out.Columns, pos)
	}
	return out, nil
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
	}
	return fmt.Errorf("the settings of %T, which is no Stream and no Queue", d)
}
