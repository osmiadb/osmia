package ddl

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// CreateQueue writes the definition of the new Queue q and its name name in
// the namespace ns, as createEvents does. full is the name of q with its
// namespace.
func CreateQueue(tx Txn, ns catalog.ObjectID, name, full string, q *catalog.Queue) error {
	return createEvents(tx, ns, name, full, q)
}

// DropQueue removes the name name of the Queue id in the namespace ns, and
// its definition, as dropEvents does. full is the name of the Queue with its
// namespace. Nothing depends on a Queue. The events and the deliveries of
// the Queue are on the shards of their tenants, and the removal of the
// definition removes them there.
func DropQueue(tx Txn, ns catalog.ObjectID, name, full string, id catalog.ObjectID) error {
	return dropQueue(tx, ns, name, full, id, nil, "DROP QUEUE")
}

func dropQueue(tx Txn, ns catalog.ObjectID, name, full string, id catalog.ObjectID, droppedTables func(catalog.ObjectID) bool, what dberr.ConstMsg) error {
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(id)
	if err != nil {
		return err
	}
	q, ok := d.(*catalog.Queue)
	if !found || !ok {
		return fmt.Errorf("the queue %d has no definition of a queue", id)
	}
	if err := checkDropEventDeleteHooks(tx, q, full, droppedTables, what); err != nil {
		return err
	}
	return dropEvents(tx, ns, name, full, q)
}
