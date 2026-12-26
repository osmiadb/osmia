package ddl

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// A Stream and a Queue have events whose columns can use nominal types and
// whose LINKs point to tables, as the columns and the links of a table do:
// a statement that creates, changes, renames, or drops one writes the
// nominal types that its columns use and the tables that its links point to,
// as it does for a table. The links of events are never ENFORCED, so a
// table that a link of events points to checks no event: the link only
// stops DROP TABLE of its target, and the types of its columns stop DROP
// TYPE.

// eventSchema returns the definition of the events of d, a Stream or a
// Queue.
func eventSchema(d catalog.Descriptor) (*catalog.EventSchema, error) {
	switch d := d.(type) {
	case *catalog.Stream:
		return &d.Schema, nil
	case *catalog.Queue:
		return &d.Schema, nil
	}
	return nil, fmt.Errorf("the object %d is no Stream and no Queue", d.Object().ID)
}

// eventsUser returns the object d, a Stream or a Queue whose name with its
// namespace is full, as the user of the nominal types of its columns.
func eventsUser(d catalog.Descriptor, full string) (columnsUser, error) {
	e, err := eventSchema(d)
	if err != nil {
		return columnsUser{}, err
	}
	return columnsUser{kind: d.Object().Kind, id: d.Object().ID, full: full, cols: e.Columns}, nil
}

// CreateStream writes the definition of the new Stream s and its name name
// in the namespace ns, as createEvents does. full is the name of s with its
// namespace.
func CreateStream(tx Txn, ns catalog.ObjectID, name, full string, s *catalog.Stream) error {
	return createEvents(tx, ns, name, full, s)
}

// createEvents writes the definition of the new Stream or Queue d, its name
// name in the namespace ns, the definition of each table that a link of its
// events points to, with the link, and each nominal type that a column of
// its events uses. full is the name of d with its namespace.
func createEvents(tx Txn, ns catalog.ObjectID, name, full string, d catalog.Descriptor) error {
	target, err := catalog.EncodeNameTarget(d.Object())
	if err != nil {
		return err
	}
	e, err := eventSchema(d)
	if err != nil {
		return err
	}
	if err := putDefinition(tx, d, full); err != nil {
		return err
	}
	if err := tx.Put(catalog.NameKey(ns, name), target); err != nil {
		return err
	}
	if err := linkTargets(tx, d.Object().Kind, d.Object().ID, e.Links, full); err != nil {
		return err
	}
	u, err := eventsUser(d, full)
	if err != nil {
		return err
	}
	return addTypeUsers(tx, u)
}

// AlterEvents writes def, the definition of a Stream or a Queue that an
// ALTER STREAM or an ALTER QUEUE changed from old, whose name with its
// namespace is full, the definition of each table of peers, which the change
// writes too, and the nominal types whose use by the columns of the events
// changed. Each definition passes the limits of the catalog, as
// putDefinition checks them. The events keep their bytes: the change removes
// no key.
func AlterEvents(tx Txn, old, def catalog.Descriptor, full string, peers []catalog.TableDefinition) error {
	if err := putDefinition(tx, def, full); err != nil {
		return err
	}
	for _, p := range peers {
		if err := putDefinition(tx, p.Def, p.Name); err != nil {
			return err
		}
	}
	before, err := eventsUser(old, full)
	if err != nil {
		return err
	}
	after, err := eventsUser(def, full)
	if err != nil {
		return err
	}
	return syncTypeUsers(tx, before, after)
}

// RenameEvents moves the name of the Stream or the Queue def in the
// namespace ns from from to to, whose name with its namespace is then full.
// The nominal types that its columns use name it by full, and so does each
// Consumer of a Stream. The definitions of the tables that its links point
// to are in the change of ALTER, as its peers.
func RenameEvents(tx Txn, ns catalog.ObjectID, from, to, full string, def catalog.Descriptor) error {
	target, err := catalog.EncodeNameTarget(def.Object())
	if err != nil {
		return err
	}
	if err := tx.Delete(catalog.NameKey(ns, from)); err != nil {
		return err
	}
	if err := tx.Put(catalog.NameKey(ns, to), target); err != nil {
		return err
	}
	schema, _ := catalog.SplitName(full)
	if err := renameObjectGrants(tx, def.Object().Kind, schema, from, to); err != nil {
		return err
	}
	u, err := eventsUser(def, full)
	if err != nil {
		return err
	}
	if err := addTypeUsers(tx, u); err != nil {
		return err
	}
	st, ok := def.(*catalog.Stream)
	if !ok {
		return nil
	}
	for _, a := range st.Consumers {
		d, found, err := catalog.Get(unnamed(tx)).Descriptor(a.ID)
		if err != nil {
			return err
		}
		c, ok := d.(*catalog.Consumer)
		if !found || !ok {
			return fmt.Errorf("the stream %d lists the consumer %d, which has no definition of a consumer", st.ID, a.ID)
		}
		c = c.Clone()
		c.StreamName = to
		if err := putDefinition(tx, c, a.Full()); err != nil {
			return err
		}
	}
	return nil
}

// DropStream removes the name name of the Stream id in the namespace ns, and
// its definition, as dropEvents does. full is the name of the Stream with its
// namespace. It reads the definition of the Stream. A Stream with a
// Consumer fails with DEPENDENTS_EXIST, unless cascade is true: then it
// also removes the name and the definition of each Consumer of the Stream,
// in every namespace. The events of the Stream are on the shards of their
// tenants, and the removal of the definition removes them there: no key of
// the catalog holds an event.
func DropStream(tx Txn, ns catalog.ObjectID, name, full string, id catalog.ObjectID, cascade bool) error {
	return dropStream(tx, ns, name, full, id, cascade, nil, "DROP STREAM")
}

func dropStream(tx Txn, ns catalog.ObjectID, name, full string, id catalog.ObjectID, cascade bool, droppedTables func(catalog.ObjectID) bool, what dberr.ConstMsg) error {
	st, err := streamDef(tx, id)
	if err != nil {
		return err
	}
	if err := checkDropEventDeleteHooks(tx, st, full, droppedTables, what); err != nil {
		return err
	}
	if len(st.Consumers) > 0 {
		if !cascade {
			return consumersExist(full, st.Consumers[0])
		}
		if err := dropAttached(tx, st); err != nil {
			return err
		}
	}
	return dropEvents(tx, ns, name, full, st)
}

// dropEvents removes the name name of the Stream or the Queue d in the
// namespace ns, and its definition, the links of its events from the
// definitions of their targets, and its columns from the Users of the
// nominal types that they use. full is the name of d with its namespace.
func dropEvents(tx Txn, ns catalog.ObjectID, name, full string, d catalog.Descriptor) error {
	e, err := eventSchema(d)
	if err != nil {
		return err
	}
	id := d.Object().ID
	if err := unlinkTargets(tx, id, e.Links, func(catalog.ObjectID) bool { return false }); err != nil {
		return err
	}
	u, err := eventsUser(d, full)
	if err != nil {
		return err
	}
	if err := removeTypeUsers(tx, []columnsUser{u}); err != nil {
		return err
	}
	schema, object := catalog.SplitName(full)
	if err := deleteObjectGrants(tx, d.Object().Kind, schema, object); err != nil {
		return err
	}
	if err := tx.Delete(catalog.NameKey(ns, name)); err != nil {
		return err
	}
	return tx.Delete(catalog.DescriptorKey(id))
}
