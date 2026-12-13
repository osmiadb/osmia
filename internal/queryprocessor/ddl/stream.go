package ddl

import "github.com/osmiadb/osmia/internal/queryprocessor/catalog"

// CreateStream writes the definition of the new Stream s and its name name
// in the namespace ns. full is the name of s with its namespace.
func CreateStream(tx Txn, ns catalog.ObjectID, name, full string, s *catalog.Stream) error {
	target, err := catalog.EncodeNameTarget(s.Object())
	if err != nil {
		return err
	}
	if err := putDefinition(tx, s, full); err != nil {
		return err
	}
	tx.Put(catalog.NameKey(ns, name), target)
	return nil
}

// AlterStream writes s, the new definition of the Stream full, which
// exists.
func AlterStream(tx Txn, full string, s *catalog.Stream) error {
	return putDefinition(tx, s, full)
}

// DropStream removes the name name of the Stream id in the namespace ns, and
// its definition. full is the name of the Stream with its namespace. It
// reads the definition of the Stream. A Stream with a Consumer fails with
// DEPENDENTS_EXIST, unless cascade is true: then it also removes the name
// and the definition of each Consumer of the Stream, in every namespace. The
// events of the Stream are on the shards of their tenants, and the removal
// of the definition removes them there: no key of the catalog holds an
// event.
func DropStream(tx Txn, ns catalog.ObjectID, name, full string, id catalog.ObjectID, cascade bool) error {
	st, err := streamDef(tx, id)
	if err != nil {
		return err
	}
	if len(st.Consumers) > 0 {
		if !cascade {
			return consumersExist(full, st.Consumers[0])
		}
		dropAttached(tx, st)
	}
	tx.Delete(catalog.NameKey(ns, name))
	tx.Delete(catalog.DescriptorKey(id))
	return nil
}
