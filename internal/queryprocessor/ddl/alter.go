package ddl

import "github.com/osmiadb/osmia/internal/queryprocessor/catalog"

// AlterTable writes def, the definition of a table that an ALTER TABLE
// changed from old, whose name with its namespace is full, and the
// definition of each table of peers, which the change writes too, such as
// the target of a link that the change removes. Each definition passes the
// limits of the catalog, as putDefinition checks them: a definition that
// grows over its limit, or a catalog that grows over its limit, fails with
// SIZE_LIMIT_EXCEEDED, and a change that does not make the catalog larger
// passes. A column of def of a type that no column can have fails with
// INVALID_REQUEST. Then AlterTable removes the keys that the change takes away, as
// DroppedSpans gives them.
func AlterTable(tx Txn, old, def *catalog.Table, full string, peers []catalog.TableDefinition) error {
	if err := checkColumnTypes(def); err != nil {
		return err
	}
	if err := putDefinition(tx, def, full); err != nil {
		return err
	}
	for _, p := range peers {
		if err := putDefinition(tx, p.Def, p.Name); err != nil {
			return err
		}
	}
	if err := syncTypeUsers(tx, columnsUser{kind: catalog.KindTable, id: old.ID, full: full, cols: old.Columns}, columnsUser{kind: catalog.KindTable, id: def.ID, full: full, cols: def.Columns}); err != nil {
		return err
	}
	spans, err := catalog.DroppedSpans(old, def)
	if err != nil {
		return err
	}
	deleteSpans(tx, spans)
	return nil
}

// RenameTable moves the name of the table id in the namespace ns from from
// to to.
func RenameTable(tx Txn, ns catalog.ObjectID, from, to string, id catalog.ObjectID) error {
	target, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: id})
	if err != nil {
		return err
	}
	tx.Delete(catalog.NameKey(ns, from))
	tx.Put(catalog.NameKey(ns, to), target)
	return nil
}
