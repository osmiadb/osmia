package ddl

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// CreateNamespace writes the definition of the new namespace n, and its name
// name.
func CreateNamespace(tx Txn, name string, n *catalog.Namespace) error {
	target, err := catalog.EncodeNameTarget(n.Object())
	if err != nil {
		return err
	}
	if err := putDefinition(tx, n, name); err != nil {
		return err
	}
	return tx.Put(catalog.NameKey(catalog.NoNamespace, name), target)
}

// DropNamespace removes the namespace id with the name name. It reads every
// name in the namespace, so a transaction that adds or removes an object in
// it conflicts with this one. When the namespace has an object, it fails
// with DEPENDENTS_EXIST, unless cascade is true: then it drops the objects
// as DropStream with CASCADE drops a Stream, DropQueue drops a Queue,
// DropSchedule drops a Schedule, DropConsumer drops a Consumer, and
// DropTable drops a table, after it reads the definition of each. It drops
// the Streams, the Queues, and the Schedules first: the
// Streams take their Consumers with them, also those in another namespace,
// and the Consumers that are left are those of the Streams of other
// namespaces; their links leave the tables that the statement drops after
// them. It also fails with DEPENDENTS_EXIST when a
// link of a table of another namespace points to one of the tables, with
// CASCADE too: CASCADE does not change the columns of another table. It
// holds the names of the objects in acct while it drops them.
func DropNamespace(tx Txn, acct *account.Statement, id catalog.ObjectID, name string, cascade bool) error {
	type object struct {
		name   string
		target catalog.NameTarget
	}
	var objects []object
	span := catalog.NameSpan(id)
	err := tx.Scan(nil, span.Start, span.End, func(key, value []byte) error {
		_, n, err := catalog.DecodeNameKey(key)
		if err != nil {
			return err
		}
		target, err := catalog.DecodeNameTarget(value)
		if err != nil {
			return err
		}
		if !cascade {
			return dependentsExist(name, target, n)
		}
		if err := acct.Hold(len(key) + len(value)); err != nil {
			return err
		}
		objects = append(objects, object{name: n, target: target})
		return acct.Pass(len(key) + len(value))
	})
	if err != nil {
		return err
	}
	dropped := map[catalog.ObjectID]bool{}
	for _, o := range objects {
		switch o.target.Kind {
		case catalog.KindStream:
			st, err := streamDef(tx, o.target.ID)
			if err != nil {
				return err
			}
			for _, c := range st.Consumers {
				dropped[c.ID] = true
			}
			if err := DropStream(tx, id, o.name, name+"."+o.name, o.target.ID, true); err != nil {
				return err
			}
		case catalog.KindQueue:
			if err := DropQueue(tx, id, o.name, name+"."+o.name, o.target.ID); err != nil {
				return err
			}
		case catalog.KindSchedule:
			if err := DropSchedule(tx, id, name, o.name, o.target.ID); err != nil {
				return err
			}
		case catalog.KindNamespace, catalog.KindTable, catalog.KindConsumer, catalog.KindType:
		}
	}
	tables := make([]droppedTable, 0, len(objects))
	var types []droppedType
	for _, o := range objects {
		switch o.target.Kind {
		case catalog.KindStream, catalog.KindQueue, catalog.KindSchedule:
			continue
		case catalog.KindConsumer:
			if !dropped[o.target.ID] {
				if err := DropConsumer(tx, id, name, o.name, o.target.ID); err != nil {
					return err
				}
			}
			continue
		case catalog.KindTable:
		case catalog.KindType:
			types = append(types, droppedType{ns: id, name: o.name, full: name + "." + o.name, id: o.target.ID})
			continue
		case catalog.KindNamespace:
			return fmt.Errorf("drop the namespace %d: the name %q in it names a %s, and DROP SCHEMA drops only types, tables, streams, queues, consumers, and schedules", id, o.name, o.target.Kind)
		}
		d, found, err := catalog.Get(unnamed(tx)).Descriptor(o.target.ID)
		if err != nil {
			return err
		}
		def, ok := d.(*catalog.Table)
		if !found || !ok {
			return fmt.Errorf("drop the namespace %d: the table %d has a name and no descriptor", id, o.target.ID)
		}
		tables = append(tables, droppedTable{ns: id, name: o.name, full: name + "." + o.name, def: def})
		if err := acct.Pass(0); err != nil {
			return err
		}
	}
	if err := dropTables(tx, tables, "DROP SCHEMA"); err != nil {
		return err
	}
	for _, dt := range types {
		if err := dropType(tx, dt, "DROP SCHEMA"); err != nil {
			return err
		}
		if err := acct.Pass(0); err != nil {
			return err
		}
	}
	if err := deleteObjectGrants(tx, catalog.KindNamespace, name, ""); err != nil {
		return err
	}
	if err := tx.Delete(catalog.NameKey(catalog.NoNamespace, name)); err != nil {
		return err
	}
	return tx.Delete(catalog.DescriptorKey(id))
}

// dependentsExist returns the DEPENDENTS_EXIST error of DROP SCHEMA of the
// namespace ns, which has the object target with the name name.
func dependentsExist(ns string, target catalog.NameTarget, name string) error {
	nsIdent := nameIdent("schema", ns)
	return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("the namespace %s is not empty: it has the %s %s.%s; drop the objects in it first, or add CASCADE", nsIdent, dberr.IdentOf(target.Kind), nsIdent, nameIdent("object", name)),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchema),
		dberr.FieldIdent(reasons.MetadataObjectName, nsIdent))
}
