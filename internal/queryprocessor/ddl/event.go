package ddl

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// eventUser returns the Event ev, whose qualified name is full, as a user of
// the nominal types referenced by its columns.
func eventUser(ev *catalog.Event, full string) columnsUser {
	return columnsUser{kind: catalog.KindEvent, id: ev.ID, full: full, cols: ev.Columns}
}

// eventDef reads the Event descriptor for id from tx.
func eventDef(tx Txn, id catalog.ObjectID) (*catalog.Event, error) {
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(id)
	if err != nil {
		return nil, err
	}
	ev, ok := d.(*catalog.Event)
	if !found || !ok {
		return nil, fmt.Errorf("the event %d has a name and no definition of an event", id)
	}
	return ev, nil
}

// CreateEvent writes the descriptor of the new Event ev, its name in namespace
// ns, and registers each nominal type used by its columns.
func CreateEvent(tx Txn, ns catalog.ObjectID, name, full string, ev *catalog.Event) error {
	target, err := catalog.EncodeNameTarget(ev.Object())
	if err != nil {
		return err
	}
	if err := putDefinition(tx, ev, full); err != nil {
		return err
	}
	if err := tx.Put(catalog.NameKey(ns, name), target); err != nil {
		return err
	}
	return addTypeUsers(tx, eventUser(ev, full))
}

// AlterEvent writes the updated Event descriptor def (changed from old) with
// qualified name full and updates nominal type users for changed columns.
func AlterEvent(tx Txn, old, def *catalog.Event, full string) error {
	if err := putDefinition(tx, def, full); err != nil {
		return err
	}
	return syncTypeUsers(tx, eventUser(old, full), eventUser(def, full))
}

// RenameEvent moves the name of def within namespace ns from from to to
// (qualified name full), renames object-scoped grants, and updates the stored
// qualified name in each nominal type user entry referencing def.
func RenameEvent(tx Txn, ns catalog.ObjectID, from, to, full string, def *catalog.Event) error {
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
	if err := renameObjectGrants(tx, catalog.KindEvent, schema, from, to); err != nil {
		return err
	}
	return addTypeUsers(tx, eventUser(def, full))
}

// DropEvent removes the name, descriptor, nominal type user entries, and
// object-scoped grants of the Event id in namespace ns.
func DropEvent(tx Txn, ns catalog.ObjectID, name, full string, id catalog.ObjectID) error {
	ev, err := eventDef(tx, id)
	if err != nil {
		return err
	}
	if err := removeTypeUsers(tx, []columnsUser{eventUser(ev, full)}); err != nil {
		return err
	}
	schema, object := catalog.SplitName(full)
	if err := deleteObjectGrants(tx, catalog.KindEvent, schema, object); err != nil {
		return err
	}
	if err := tx.Delete(catalog.NameKey(ns, name)); err != nil {
		return err
	}
	return tx.Delete(catalog.DescriptorKey(id))
}
