package access

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Definition is the definition of a table that a statement writes, with the
// name of the table and its namespace.
type Definition struct {
	Def  *catalog.Table
	Name string
}

// AlterTable writes def, the definition of a table that an ALTER TABLE
// changed from old, whose name with its namespace is full, and the
// definition of each table of peers, which the change writes too, such as
// the target of a link that the change removes. Each definition passes the
// limits of the catalog, as putDefinition checks them: a definition that
// grows over its limit, or a catalog that grows over its limit, fails with
// SIZE_LIMIT_EXCEEDED, and a change that does not make the catalog larger
// passes. Then AlterTable removes the keys that the change takes away, as
// DroppedSpans gives them.
func AlterTable(tx Txn, old, def *catalog.Table, full string, peers []Definition) error {
	if err := putDefinition(tx, def, full); err != nil {
		return err
	}
	for _, p := range peers {
		if err := putDefinition(tx, p.Def, p.Name); err != nil {
			return err
		}
	}
	if err := syncAlteredTypeUsers(tx, old, def, full); err != nil {
		return err
	}
	spans, err := DroppedSpans(old, def)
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

// OriginDefault returns the bytes of catalog.Column.OriginDefault for v, the
// value that the column c, which ADD COLUMN adds to the table t, has in
// the rows that are there: empty for NULL, and otherwise the field of v in
// a row after the column ID. v fits c as the value that a statement writes
// does, or OriginDefault fails with the error of Encode, such as
// NOT_NULL_VIOLATION.
func OriginDefault(t Table, c catalog.Column, v types.Value) ([]byte, error) {
	if v.IsNull() {
		if !allowsNull(c) {
			//msgcheck:allow the message and the metadata hold the names of a table and a column, which the rule allows
			return nil, dberr.New(reasons.NotNullViolation, fmt.Sprintf("the DEFAULT of the column %s of the table %s is NULL, and the column does not allow NULL", c.Name, t.Name),
				//msgcheck:allow the name of a table is allowed in an error
				dberr.Field(reasons.MetadataTable, t.Name),
				//msgcheck:allow the name of a column is allowed in an error
				dberr.Field(reasons.MetadataColumn, c.Name))
		}
		return nil, nil
	}
	if err := c.Type.Check(v); err != nil {
		return nil, columnError(err, t, c)
	}
	return appendField(nil, c, v)[uvarintLen(uint64(c.ID)):], nil
}

// DroppedSpans returns the spans of the keys of the table that the change
// of its definition from old to def takes away, of every tenant: the
// entries of each index, of each key of a REF column, and of each unique
// constraint that def does not have, the counters of each AUTO_INCREMENT
// column that def does not have, and the row ID map and the row ID counters
// when def has no single-column bitmap index left. An Append-Only table
// keeps no such keys. The spans are in that order, each in the order of the
// IDs.
//
// The DDL that changes the definition deletes these spans, and so does a
// Data Shard that catches up with the catalog by the difference of two
// catalogs, so both remove the same keys.
func DroppedSpans(old, def *catalog.Table) ([]keyspace.Span, error) {
	if old.AppendOnly {
		return nil, nil
	}
	id := uint64(old.ID)
	all := keyspace.AllTenants()
	var spans []keyspace.Span
	add := func(s keyspace.Span, err error) error {
		spans = append(spans, s)
		return err
	}
	for _, ix := range old.Indexes {
		if !slices.ContainsFunc(def.Indexes, func(n catalog.Index) bool { return n.ID == ix.ID }) {
			if err := add(keyspace.IndexEntrySpan(id, uint64(ix.ID), all)); err != nil {
				return nil, err
			}
		}
	}
	for _, k := range old.RefKeys {
		if !slices.ContainsFunc(def.RefKeys, func(n catalog.RefKey) bool { return n.ID == k.ID }) {
			if err := add(keyspace.IndexEntrySpan(id, uint64(k.ID), all)); err != nil {
				return nil, err
			}
		}
	}
	for _, u := range old.Uniques {
		if !slices.ContainsFunc(def.Uniques, func(n catalog.Unique) bool { return n.ID == u.ID }) {
			if err := add(keyspace.UniqueEntrySpan(id, uint64(u.ID), all)); err != nil {
				return nil, err
			}
		}
	}
	for _, c := range old.Columns {
		if !c.AutoIncrement {
			continue
		}
		if pos, found := def.ColumnIndex(c.ID); found && def.Columns[pos].AutoIncrement {
			continue
		}
		if err := add(keyspace.AutoIncrementSpan(id, uint64(c.ID), all)); err != nil {
			return nil, err
		}
	}
	if HasBitmapIndexes(old) && !HasBitmapIndexes(def) {
		spans = append(spans, keyspace.RowIdMapGroupSpan(id), keyspace.RowIdCounterGroupSpan(id))
	}
	return spans, nil
}
