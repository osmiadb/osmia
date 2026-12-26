package ddl

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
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
func DropNamespace(tx Txn, acct *account.Statement, id catalog.ObjectID, name string, cascade bool) ([]ids.JobID, error) {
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
		if err := acct.Hold(len(key) + len(value)); err != nil {
			return err
		}
		objects = append(objects, object{name: n, target: target})
		return acct.Pass(len(key) + len(value))
	})
	if err != nil {
		return nil, err
	}
	if !cascade && len(objects) > 0 {
		for _, o := range objects {
			if o.target.Kind != catalog.KindTable {
				continue
			}
			d, found, err := catalog.Get(unnamed(tx)).Descriptor(o.target.ID)
			if err != nil {
				return nil, err
			}
			def, ok := d.(*catalog.Table)
			if !found || !ok {
				continue
			}
			holders, _, leaseShards, err := tableJobHolders(tx, def)
			if err != nil {
				return nil, err
			}
			if len(leaseShards) > 0 {
				return nil, &TableJobLeaseError{
					What:       "DROP SCHEMA",
					TableID:    def.ID,
					TableFull:  name + "." + o.name,
					Shards:     leaseShards,
					HolderJobs: holders,
				}
			}
			if minJob, hasJob := ids.MinJobID(holders); hasJob {
				nsIdent := nameIdent("schema", name)
				return nil, dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("DROP SCHEMA of the namespace %s conflicts with active job %s on the table %s.%s; wait for the job to finish, kill it, or add CASCADE", nsIdent, dberr.IdentOf(minJob), nsIdent, nameIdent("object", o.name)),
					dberr.FieldIdent(reasons.MetadataJobId, dberr.IdentOf(minJob)))
			}
		}
		return nil, dependentsExist(name, objects[0].target, objects[0].name)
	}
	droppedTableIDs := map[catalog.ObjectID]bool{}
	droppedEventIDs := map[catalog.ObjectID]bool{}
	for _, o := range objects {
		switch o.target.Kind {
		case catalog.KindTable:
			droppedTableIDs[o.target.ID] = true
		case catalog.KindStream, catalog.KindQueue:
			droppedEventIDs[o.target.ID] = true
		case catalog.KindNamespace, catalog.KindConsumer, catalog.KindSchedule, catalog.KindType:
		}
	}
	isDroppedTable := func(tid catalog.ObjectID) bool { return droppedTableIDs[tid] }
	isDroppedEvent := func(eid catalog.ObjectID) bool { return droppedEventIDs[eid] }
	dropped := map[catalog.ObjectID]bool{}
	for _, o := range objects {
		switch o.target.Kind {
		case catalog.KindStream:
			st, err := streamDef(tx, o.target.ID)
			if err != nil {
				return nil, err
			}
			for _, c := range st.Consumers {
				dropped[c.ID] = true
			}
			if err := dropStream(tx, id, o.name, name+"."+o.name, o.target.ID, true, isDroppedTable, "DROP SCHEMA"); err != nil {
				return nil, err
			}
		case catalog.KindQueue:
			if err := dropQueue(tx, id, o.name, name+"."+o.name, o.target.ID, isDroppedTable, "DROP SCHEMA"); err != nil {
				return nil, err
			}
		case catalog.KindSchedule:
			if err := DropSchedule(tx, id, name, o.name, o.target.ID); err != nil {
				return nil, err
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
					return nil, err
				}
			}
			continue
		case catalog.KindTable:
		case catalog.KindType:
			types = append(types, droppedType{ns: id, name: o.name, full: name + "." + o.name, id: o.target.ID})
			continue
		case catalog.KindNamespace:
			return nil, fmt.Errorf("drop the namespace %d: the name %q in it names a %s, and DROP SCHEMA drops only types, tables, streams, queues, consumers, and schedules", id, o.name, o.target.Kind)
		}
		d, found, err := catalog.Get(unnamed(tx)).Descriptor(o.target.ID)
		if err != nil {
			return nil, err
		}
		def, ok := d.(*catalog.Table)
		if !found || !ok {
			return nil, fmt.Errorf("drop the namespace %d: the table %d has a name and no descriptor", id, o.target.ID)
		}
		tables = append(tables, droppedTable{ns: id, name: o.name, full: name + "." + o.name, def: def})
		if err := acct.Pass(0); err != nil {
			return nil, err
		}
	}
	killed, err := dropTablesWithDroppedEvents(tx, tables, isDroppedEvent, true, "DROP SCHEMA")
	if err != nil {
		return nil, err
	}
	for _, dt := range types {
		if err := dropType(tx, dt, "DROP SCHEMA"); err != nil {
			return nil, err
		}
		if err := acct.Pass(0); err != nil {
			return nil, err
		}
	}
	if err := deleteObjectGrants(tx, catalog.KindNamespace, name, ""); err != nil {
		return nil, err
	}
	if err := tx.Delete(catalog.NameKey(catalog.NoNamespace, name)); err != nil {
		return nil, err
	}
	return killed, tx.Delete(catalog.DescriptorKey(id))
}

// dependentsExist returns the DEPENDENTS_EXIST error of DROP SCHEMA of the
// namespace ns, which has the object target with the name name.
func dependentsExist(ns string, target catalog.NameTarget, name string) error {
	nsIdent := nameIdent("schema", ns)
	return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("the namespace %s is not empty: it has the %s %s.%s; drop the objects in it first, or add CASCADE", nsIdent, dberr.IdentOf(target.Kind), nsIdent, nameIdent("object", name)),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchema),
		dberr.FieldIdent(reasons.MetadataObjectName, nsIdent))
}
