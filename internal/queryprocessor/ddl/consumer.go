package ddl

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// The definition of a Stream lists its Consumers, so each statement that
// creates or drops a Consumer also writes the definition of its Stream. Two
// such statements on one Stream so conflict, and a CREATE CONSUMER conflicts
// with a DROP STREAM of its Stream. The state of a Consumer is on the shards
// of the tenants: the removal of the definition of a Consumer removes its
// state there, as the removal of the definition of a Stream removes its
// events.

// CreateConsumer writes the definition of the new Consumer c, its name name
// in the namespace ns, whose name is schema, and the definition of the Stream
// of c with c among its Consumers.
func CreateConsumer(tx Txn, ns catalog.ObjectID, schema, name string, c *catalog.Consumer) error {
	st, err := streamDef(tx, c.Stream)
	if err != nil {
		return err
	}
	st = st.Clone()
	st.Consumers = append(st.Consumers, catalog.AttachedConsumer{ID: c.ID, Namespace: ns, Schema: schema, Name: name, SchemaIdent: nameIdent("schema", schema), NameIdent: nameIdent("consumer", name)})
	target, err := catalog.EncodeNameTarget(c.Object())
	if err != nil {
		return err
	}
	if err := putDefinition(tx, st, c.StreamFull()); err != nil {
		return err
	}
	if err := putDefinition(tx, c, schema+"."+name); err != nil {
		return err
	}
	return tx.Put(catalog.NameKey(ns, name), target)
}

// AlterConsumer writes c, the new definition of the Consumer full, which
// exists. The definition of the Stream does not change: it has the filter
// of c, which ALTER CONSUMER does not change.
func AlterConsumer(tx Txn, full string, c *catalog.Consumer) error {
	return putDefinition(tx, c, full)
}

// DropConsumer removes the name name of the Consumer id in the namespace ns
// (named schema), its definition, any grants on it, and the Consumer from the
// definition of its Stream.
func DropConsumer(tx Txn, ns catalog.ObjectID, schema, name string, id catalog.ObjectID) error {
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(id)
	if err != nil {
		return err
	}
	c, ok := d.(*catalog.Consumer)
	if !found || !ok {
		return fmt.Errorf("drop the consumer %d: it has a name and no definition of a consumer", id)
	}
	st, err := streamDef(tx, c.Stream)
	if err != nil {
		return err
	}
	st = st.Clone()
	i := slices.IndexFunc(st.Consumers, func(a catalog.AttachedConsumer) bool { return a.ID == id })
	if i < 0 {
		return fmt.Errorf("drop the consumer %d: the stream %d does not list it", id, c.Stream)
	}
	st.Consumers = slices.Delete(st.Consumers, i, i+1)
	if err := putDefinition(tx, st, c.StreamFull()); err != nil {
		return err
	}
	if err := deleteObjectGrants(tx, catalog.KindConsumer, schema, name); err != nil {
		return err
	}
	if err := tx.Delete(catalog.NameKey(ns, name)); err != nil {
		return err
	}
	return tx.Delete(catalog.DescriptorKey(id))
}

// dropAttached removes the name and the definition of each Consumer of the
// Stream st, in each namespace, without writing the definition of st.
func dropAttached(tx Txn, st *catalog.Stream) error {
	for _, a := range st.Consumers {
		if err := deleteObjectGrants(tx, catalog.KindConsumer, a.Schema, a.Name); err != nil {
			return err
		}
		if err := tx.Delete(catalog.NameKey(a.Namespace, a.Name)); err != nil {
			return err
		}
		if err := tx.Delete(catalog.DescriptorKey(a.ID)); err != nil {
			return err
		}
	}
	return nil
}

// consumersExist returns the DEPENDENTS_EXIST error of a DROP STREAM without
// CASCADE of the Stream full, which has the Consumer c. The metadata names
// c, which the user drops first.
func consumersExist(full string, c catalog.AttachedConsumer) error {
	return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("the stream %s has the consumer %s; drop its consumers first, or add CASCADE", qualifiedIdent(full), c.Ident()),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectConsumer),
		dberr.FieldIdent(reasons.MetadataObjectName, c.Ident()))
}

// streamDef returns the definition of the Stream id, which exists.
func streamDef(tx Txn, id catalog.ObjectID) (*catalog.Stream, error) {
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(id)
	if err != nil {
		return nil, err
	}
	st, ok := d.(*catalog.Stream)
	if !found || !ok {
		return nil, fmt.Errorf("the stream %d has no definition of a stream", id)
	}
	return st, nil
}
