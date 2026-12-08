package access

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A link is a REF column: each of its values that is not NULL names a row
// of its target table by the primary key of that row, in the tenant of the
// row of the link. The links hold at the end of each statement: every value
// of a link names a row that exists.
//
// A statement owes two kinds of checks, which Checks keeps until the end of
// the statement and then runs on the state at that end:
//
//   - A row that a statement writes with a value of a link that is not
//     NULL, and that the row did not have, needs the row that the value
//     names. The check reads the key of that row, once for each row that the
//     statement names. When the key holds no row, the statement fails with
//     REFERENCE_VIOLATION.
//   - A row of a target that a statement removes, or whose primary key it
//     changes, takes its key away. When no row has the key at the end of
//     the statement, the check reads, for each link that points to the
//     table, the range of the key of the link that holds the rows that point
//     to the key. When the range holds a row, the statement fails with
//     DEPENDENTS_EXIST.
//
// Both reads are reads of the transaction. A transaction that commits after
// the snapshot of this one a row that a check found missing, or a row in a
// range that a check found empty, wrote into the read, so this one
// conflicts, and its next run meets the row. So the links hold in every
// committed state.

// Links holds what the checks of the links of a write to a table read: the
// targets of the links of the table, and the links that point to the
// table. bind fills it for a statement that writes the table.
type Links struct {
	// Targets holds the target of each REF column of the table.
	Targets []Target
	// Incoming holds each REF column that points to the table.
	Incoming []Incoming
	// TableTargets holds the target of each table-level LINK of the table.
	TableTargets []TableTarget
	// TableIncoming holds each table-level LINK that points to the table.
	TableIncoming []TableIncoming
}

// Target is the target of a link of a table: the table whose rows the
// values of the column at the position Column of the table name.
type Target struct {
	Column int
	// Def is the definition of the target, and Name its name with its
	// namespace.
	Def  *catalog.Table
	Name string
}

// Incoming is a link that points to a table: the column at the position
// Column of the table Def, whose name with its namespace is Name.
type Incoming struct {
	Def    *catalog.Table
	Name   string
	Column int
}

// TableTarget is the target of a table-level LINK of a table: the target table
// whose primary key the constituent columns at positions Columns match.
type TableTarget struct {
	Link    catalog.Link
	Columns []int
	Def     *catalog.Table
	Name    string
}

// TableIncoming is a table-level LINK of child table Def (qualified Name) that
// points to a parent table.
type TableIncoming struct {
	Def     *catalog.Table
	Name    string
	Link    catalog.Link
	Columns []int
}

// Checks holds the checks of the links that the changes of one statement
// owe, from the calls of its Apply up to its Finish. The zero Checks owes
// nothing.
type Checks struct {
	targets      []targetCheck
	tableTargets []tableTargetCheck
	removed      []removedKey
	// named, tableNamed, and gone hold keys so that a statement checks each row once.
	named, tableNamed, gone map[string]bool
}

// targetCheck is the check of the row that a value of the link at Column
// of t names: the row at key. target is in the Links of t, so the reads of
// the checks of one target have one source.
type targetCheck struct {
	t      Table
	column int
	target *Target
	key    []byte
}

// tableTargetCheck is the check of the target row referenced by a table-level
// LINK of t when all constituent columns are non-NULL.
type tableTargetCheck struct {
	t      Table
	target *TableTarget
	key    []byte
}

// removedKey is the key of a row of t that the statement took away: key,
// with the tenant id of the row and the values of its primary key columns.
type removedKey struct {
	t      Table
	key    []byte
	id     tenant.ID
	values []types.Value
}

// Apply writes the changes of a statement to the table t as the function
// Apply does, without the checks of the links. It keeps those checks until
// Finish.
func (c *Checks) Apply(tx Txn, acct *account.Statement, t *Table, of string, changes ...Change) error {
	uniqueSets, err := uniqueEntrySets(t.Def)
	if err != nil {
		return err
	}
	if err := apply(tx, acct, t, of, uniqueSets, changes); err != nil {
		return err
	}
	if t.Links == nil {
		return nil
	}
	for _, ch := range changes {
		if err := c.add(acct, *t, ch); err != nil {
			return err
		}
	}
	return nil
}

// add keeps the checks that the change ch of a row of t owes. It counts the
// key of each check in acct, the working memory of the statement.
func (c *Checks) add(acct *account.Statement, t Table, ch Change) error {
	if c.named == nil {
		c.named, c.tableNamed, c.gone = map[string]bool{}, map[string]bool{}, map[string]bool{}
	}
	if ch.New != nil {
		id, err := rowTenant(t.Def, t.Name, ch.New.Values)
		if err != nil {
			return err
		}
		var oldID tenant.ID
		if ch.Old != nil {
			if oldID, err = rowTenant(t.Def, t.Name, ch.Old.Values); err != nil {
				return err
			}
		}
		for i := range t.Links.Targets {
			target := &t.Links.Targets[i]
			v := ch.New.Values[target.Column]
			if v.IsNull() || (ch.Old != nil && oldID == id && types.Equal(ch.Old.Values[target.Column], v)) {
				continue
			}
			key, err := targetKey(*target, id, v)
			if err != nil {
				return err
			}
			if c.named[string(key)] {
				continue
			}
			if err := acct.Hold(len(key)); err != nil {
				return err
			}
			c.named[string(key)] = true
			c.targets = append(c.targets, targetCheck{t: t, column: target.Column, target: target, key: key})
		}
		for i := range t.Links.TableTargets {
			target := &t.Links.TableTargets[i]
			vals := make([]types.Value, len(target.Columns))
			hasNull := false
			sameAsOld := ch.Old != nil && oldID == id
			for j, pos := range target.Columns {
				v := ch.New.Values[pos]
				if v.IsNull() {
					hasNull = true
					break
				}
				vals[j] = v
				if sameAsOld && (ch.Old.Values[pos].IsNull() || !types.Equal(ch.Old.Values[pos], v)) {
					sameAsOld = false
				}
			}
			if hasNull || sameAsOld {
				continue
			}
			key, err := tableTargetKey(*target, id, vals)
			if err != nil {
				return err
			}
			dedup := string(key)
			if c.tableNamed[dedup] {
				continue
			}
			if err := acct.Hold(len(key)); err != nil {
				return err
			}
			c.tableNamed[dedup] = true
			c.tableTargets = append(c.tableTargets, tableTargetCheck{t: t, target: target, key: key})
		}
	}
	if (len(t.Links.Incoming) == 0 && len(t.Links.TableIncoming) == 0) || !ch.moves() || c.gone[string(ch.Old.key)] {
		return nil
	}
	id, err := rowTenant(t.Def, t.Name, ch.Old.Values)
	if err != nil {
		return err
	}
	pkVals := make([]types.Value, len(t.Def.PrimaryKey.Columns))
	for i, colID := range t.Def.PrimaryKey.Columns {
		pos, found := t.Def.ColumnIndex(colID)
		if !found {
			return fmt.Errorf("the primary key of the table %d has a column that the table does not have", t.Def.ID)
		}
		pkVals[i] = ch.Old.Values[pos]
	}
	if err := acct.Hold(len(ch.Old.key)); err != nil {
		return err
	}
	c.gone[string(ch.Old.key)] = true
	c.removed = append(c.removed, removedKey{t: t, key: ch.Old.key, id: id, values: pkVals})
	return nil
}

// targetKey returns the key of the row of the target of a link that the
// value v of the link names, in the tenant id of the row of the link. A
// target without a tenant column has rows of no tenant.
func targetKey(target Target, id tenant.ID, v types.Value) ([]byte, error) {
	kt := keyspace.NoTenant()
	if target.Def.HasTenant() {
		var err error
		if kt, err = keyTenant(target.Def, id); err != nil {
			return nil, err
		}
	}
	return rowKey(target.Def, kt, []types.Value{v})
}

// tableTargetKey returns the key of the target row of a table-level LINK whose
// constituent columns have the non-NULL values vals, in tenant id.
func tableTargetKey(target TableTarget, id tenant.ID, vals []types.Value) ([]byte, error) {
	kt := keyspace.NoTenant()
	if target.Def.HasTenant() {
		var err error
		if kt, err = keyTenant(target.Def, id); err != nil {
			return nil, err
		}
	}
	return rowKey(target.Def, kt, vals)
}

// Finish runs the checks that c keeps, on the state at the end of the
// statement: after the last call of Apply. It reads through tx, and passes
// each key that it reads through acct. The read of the key of a target has
// the target as its source, and the read of the rows that point to a key
// has the link. The read of a key that the statement took away has the
// primary key of its table: a row that a later commit puts at the key
// meets it.
func (c *Checks) Finish(tx Txn, acct *account.Statement) error {
	for _, ch := range c.targets {
		_, found, err := tx.Get(ch.target, ch.key)
		if err != nil {
			return err
		}
		if err := acct.Pass(len(ch.key)); err != nil {
			return err
		}
		if !found {
			return referenceViolation(ch)
		}
	}
	for _, ch := range c.tableTargets {
		_, found, err := tx.Get(ch.target, ch.key)
		if err != nil {
			return err
		}
		if err := acct.Pass(len(ch.key)); err != nil {
			return err
		}
		if !found {
			return tableReferenceViolation(ch)
		}
	}
	for _, r := range c.removed {
		_, found, err := tx.Get(keyOf(r.t, Key{Kind: PrimaryKey}), r.key)
		if err != nil {
			return err
		}
		if err := acct.Pass(len(r.key)); err != nil {
			return err
		}
		if found {
			continue
		}
		for i := range r.t.Links.Incoming {
			if err := checkNoLink(tx, acct, r, &r.t.Links.Incoming[i]); err != nil {
				return err
			}
		}
		for i := range r.t.Links.TableIncoming {
			if err := checkNoTableLink(tx, acct, r, &r.t.Links.TableIncoming[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkNoLink fails with DEPENDENTS_EXIST when a row of the table of the
// link in points to the key that r took away: when the key of the link
// holds a row with the value of the key of r, in the tenant of r.
func checkNoLink(tx Txn, acct *account.Statement, r removedKey, in *Incoming) error {
	span, err := bitmapLinkSpan(*in, r.id, r.values[0])
	if err != nil {
		return err
	}
	err = tx.Scan(in, span.Start, span.End, func(key, _ []byte) error {
		if err := acct.Pass(len(key)); err != nil {
			return err
		}
		return errLinked
	})
	if errors.Is(err, errLinked) {
		return linkedRow(r.t.Name, *in)
	}
	return err
}

// checkNoTableLink fails with DEPENDENTS_EXIST when any row of child table in
// points to the parent primary key removed by r.
//
// When the link matches a prefix of the child's primary key, it scans the
// child table_row prefix span directly. Otherwise, if one constituent column
// is the child's sole primary-key column, it point-probes that single row;
// else it intersects forward 0x00 bitmap chunks across constituent columns in
// key_name order.
func checkNoTableLink(tx Txn, acct *account.Statement, r removedKey, in *TableIncoming) error {
	def := in.Def
	kt := keyspace.NoTenant()
	if def.HasTenant() {
		var err error
		if kt, err = keyTenant(def, r.id); err != nil {
			return err
		}
	}
	if def.LinkMatchesPKPrefix(in.Link) {
		kvs := make([]keyspace.Value, len(in.Columns))
		for i, pos := range in.Columns {
			kv, err := keyValue(def.Columns[pos].Type, r.values[i])
			if err != nil {
				return fmt.Errorf("the value of the link %q of the table %d: %w", in.Link.Name, def.ID, err)
			}
			kvs[i] = kv
		}
		span, err := keyspace.TableRowValuesSpan(uint64(def.ID), kt, kvs)
		if err != nil {
			return err
		}
		src := &tableIncomingSource{name: in.pkPrefixReadName()}
		err = tx.Scan(src, span.Start, span.End, func(key, _ []byte) error {
			if err := acct.Pass(len(key)); err != nil {
				return err
			}
			return errLinked
		})
		if errors.Is(err, errLinked) {
			return tableLinkedRow(r.t.Name, *in)
		}
		return err
	}
	// If a constituent column is the sole column of a 1-column PK on the child
	// table, at most one child row can match: point-probe that row directly.
	if len(def.PrimaryKey.Columns) == 1 {
		pkColID := def.PrimaryKey.Columns[0]
		if idx := slices.Index(in.Link.Columns, pkColID); idx >= 0 {
			pkKey, err := rowKey(def, kt, []types.Value{r.values[idx]})
			if err != nil {
				return err
			}
			src := &tableIncomingSource{name: in.columnReadName(in.Columns[idx], true)}
			val, found, err := tx.Get(src, pkKey)
			if err != nil {
				return err
			}
			if err := acct.Pass(len(pkKey) + len(val)); err != nil {
				return err
			}
			if !found {
				return nil
			}
			row, err := (Table{Def: def, Name: in.Name}).DecodeRow(pkKey, val)
			if err != nil {
				return err
			}
			for i, pos := range in.Columns {
				if row[pos].IsNull() || !types.Equal(row[pos], r.values[i]) {
					return nil
				}
			}
			return tableLinkedRow(r.t.Name, *in)
		}
	}
	type indexedCol struct {
		colName string
		linkIdx int
		colPos  int
		ix      catalog.Index
	}
	cols := make([]indexedCol, len(in.Columns))
	for i, pos := range in.Columns {
		col := def.Columns[pos]
		ix, found := def.IndexOf(col.ID)
		if !found {
			return fmt.Errorf("the link %q of the table %d has no index on column %q", in.Link.Name, def.ID, col.Name)
		}
		cols[i] = indexedCol{colName: col.Name, linkIdx: i, colPos: pos, ix: ix}
	}
	slices.SortFunc(cols, func(a, b indexedCol) int { return cmp.Compare(a.colName, b.colName) })
	if len(cols) == 1 {
		c := cols[0]
		kv, err := keyValue(def.Columns[c.colPos].Type, r.values[c.linkIdx])
		if err != nil {
			return fmt.Errorf("the value of the link %q of the table %d: %w", in.Link.Name, def.ID, err)
		}
		span, err := keyspace.BitmapForwardValueSpan(uint64(def.ID), uint64(c.ix.ID), kt, keyspace.BitmapOf(kv))
		if err != nil {
			return err
		}
		src := &tableIncomingSource{name: in.columnReadName(c.colPos, false)}
		err = tx.Scan(src, span.Start, span.End, func(key, _ []byte) error {
			if err := acct.Pass(len(key)); err != nil {
				return err
			}
			return errLinked
		})
		if errors.Is(err, errLinked) {
			return tableLinkedRow(r.t.Name, *in)
		}
		return err
	}
	scope := acct.Scope()
	defer scope.Release()
	var acc *trackedBitmap
	defer func() { acc.release() }()
	for i, c := range cols {
		colType := def.Columns[c.colPos].Type
		kv, err := keyValue(colType, r.values[c.linkIdx])
		if err != nil {
			return fmt.Errorf("the value of the link %q of the table %d: %w", in.Link.Name, def.ID, err)
		}
		valKind, ok := keyKinds[colType.ValueType().Kind()]
		if !ok {
			return fmt.Errorf("the link %q of the table %d has non-keyable column %q", in.Link.Name, def.ID, c.colName)
		}
		span, err := keyspace.BitmapForwardValueSpan(uint64(def.ID), uint64(c.ix.ID), kt, keyspace.BitmapOf(kv))
		if err != nil {
			return err
		}
		cur := newTrackedBitmap(scope)
		src := &tableIncomingSource{name: in.columnReadName(c.colPos, false)}
		err = tx.Scan(src, span.Start, span.End, func(key, value []byte) error {
			if err := acct.Pass(len(key) + len(value)); err != nil {
				return err
			}
			_, _, _, _, chunkID, err := keyspace.DecodeBitmapForwardKey(key, def.HasTenant(), valKind)
			if err != nil {
				return err
			}
			if err := cur.bm.AddChunk(chunkID, value); err != nil {
				return err
			}
			return cur.sync()
		})
		if err != nil {
			cur.release()
			return err
		}
		if i == 0 {
			acc = cur
		} else {
			acc.bm.And(cur.bm)
			cur.release()
			if err := acc.sync(); err != nil {
				return err
			}
		}
		if acc.bm.IsEmpty() {
			return nil
		}
	}
	if !acc.bm.IsEmpty() {
		return tableLinkedRow(r.t.Name, *in)
	}
	return nil
}

// tableIncomingSource is a comparable txn.Source for an incoming table LINK
// check read.
type tableIncomingSource struct {
	name txn.ReadName
}

func (s *tableIncomingSource) ReadName() txn.ReadName { return s.name }

// tableReferenceViolation returns the REFERENCE_VIOLATION error of ch: all
// constituent columns of a table-level LINK are non-NULL and match no row of
// the target table.
func tableReferenceViolation(ch tableTargetCheck) error {
	where := ""
	if ch.target.Def.HasTenant() {
		where = " in the tenant of the row"
	}
	//msgcheck:allow the message and the metadata hold the names of tables and of a link, which the rule allows
	return dberr.New(reasons.ReferenceViolation, fmt.Sprintf("the link %s of a row of the table %s names a row that the table %s does not have%s", ch.target.Link.Name, ch.t.Name, ch.target.Name, where),
		//msgcheck:allow the name of a table is allowed in an error
		dberr.Field(reasons.MetadataTable, ch.t.Name),
		//msgcheck:allow the name of a link is allowed in an error
		dberr.Field(reasons.MetadataLink, ch.target.Link.Name))
}

// tableLinkedRow returns the DEPENDENTS_EXIST error when removing a parent row
// or changing its primary key while a child row still references it via in.
func tableLinkedRow(name string, in TableIncoming) error {
	link := LinkName(in.Name, in.Link.Name)
	//msgcheck:allow the message and the metadata hold the names of tables and of a link, which the rule allows
	return dberr.New(reasons.DependentsExist, fmt.Sprintf("the statement removes a row of the table %s, or changes its primary key, and the link %s of the table %s still points to the row; remove the rows that point to it first", name, in.Link.Name, in.Name),
		dberr.Field(reasons.MetadataObjectType, "link"),
		//msgcheck:allow the name of an object is allowed in an error
		dberr.Field(reasons.MetadataObjectName, link))
}

// errLinked stops the scan of checkNoLink at the first row that points to
// the key.
var errLinked = errors.New("a row points to the key")

// referenceViolation returns the REFERENCE_VIOLATION error of the check ch:
// the value of a link names no row of its target.
func referenceViolation(ch targetCheck) error {
	col := ch.t.Def.Columns[ch.column].Name
	where := ""
	if ch.target.Def.HasTenant() {
		where = " in the tenant of the row"
	}
	//msgcheck:allow the message and the metadata hold the names of tables and of a column, which the rule allows
	return dberr.New(reasons.ReferenceViolation, fmt.Sprintf("the column %s of a row of the table %s names a row that the table %s does not have%s", col, ch.t.Name, ch.target.Name, where),
		//msgcheck:allow the name of a table is allowed in an error
		dberr.Field(reasons.MetadataTable, ch.t.Name),
		//msgcheck:allow the name of a column is allowed in an error
		dberr.Field(reasons.MetadataColumn, col))
}

// linkedRow returns the DEPENDENTS_EXIST error of a row of the table name
// that a statement removes, or whose primary key it changes, while a row of
// the link in still points to it.
func linkedRow(name string, in Incoming) error {
	column := LinkName(in.Name, in.Def.Columns[in.Column].Name)
	//msgcheck:allow the message and the metadata hold the names of tables and of a column, which the rule allows
	return dberr.New(reasons.DependentsExist, fmt.Sprintf("the statement removes a row of the table %s, or changes its primary key, and the column %s of the table %s still points to the row; remove the rows that point to it first", name, in.Def.Columns[in.Column].Name, in.Name),
		dberr.Field(reasons.MetadataObjectType, "column"),
		//msgcheck:allow the name of an object is allowed in an error
		dberr.Field(reasons.MetadataObjectName, column))
}

// LinkName returns the name of the link column of the table table, whose
// name has its namespace, as the errors give it: the name of the table
// without its namespace, ".", and the name of the column.
func LinkName(table, column string) string {
	if i := strings.LastIndexByte(table, '.'); i >= 0 {
		table = table[i+1:]
	}
	return table + "." + column
}
