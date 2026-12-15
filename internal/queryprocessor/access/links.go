package access

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// An ENFORCED table-level LINK keeps a referential relationship from one or
// more constituent columns of a table to the primary key of a target table, in
// the tenant of the row. The links hold at the end of each statement: whenever
// all constituent columns of a link are non-NULL, their tuple names a row that
// exists in the target table. A default LINK has no check, and bind gives a
// written table only its ENFORCED links in Table.Links.
//
// A statement owes two kinds of checks, which Checks keeps until the end of
// the statement and then runs on the state at that end:
//
//   - A row that a statement writes with all constituent columns of a link
//     non-NULL, and that changed relative to the old row, needs the target row.
//     The check reads the key of that row once per distinct target key. When
//     the key holds no row, the statement fails with REFERENCE_VIOLATION.
//   - A row of a target that a statement removes, or whose primary key it
//     changes, takes its key away. When no row has the key at the end of the
//     statement, the check verifies that no incoming LINK still points to it.
//     When one does, the statement fails with DEPENDENTS_EXIST.
//
// ApplyRow checks the target rows of a row at once instead, before it
// writes the row, on the state with the rows that the statement wrote
// before: a row of a statement with ON ROW ERROR SKIP that fails leaves no
// write and no check behind.
//
// Both reads are reads of the transaction, so concurrent conflicting writes
// abort and retry.

// Checks holds the checks of the links that the changes of one statement
// owe, from the calls of its Apply up to its Finish. The zero Checks owes
// nothing.
type Checks struct {
	tableTargets []tableTargetCheck
	removed      []removedKey
	// tableNamed and gone hold keys so that a statement checks each row once.
	tableNamed, gone map[string]bool
}

// tableTargetCheck is the check of the target row referenced by a table-level
// LINK of t when all constituent columns are non-NULL.
type tableTargetCheck struct {
	t      Table
	target *catalog.TableTarget
	key    []byte
	// row is the index of the first row of the statement that owes the
	// check.
	row int
}

// RowError is an error of a check that Finish runs after the last row of
// the statement, with the index of the row of the statement that owed the
// check: the N of its Change.
type RowError struct {
	Row int
	Err error
}

func (e *RowError) Error() string { return e.Err.Error() }

// Unwrap returns the error of the check.
func (e *RowError) Unwrap() error { return e.Err }

// removedKey is the key of a row of t that the statement took away: key,
// with the tenant id of the row, the value of its tenant column, and the
// values of its primary key columns.
type removedKey struct {
	t      Table
	key    []byte
	id     tenant.Key
	tenant types.Value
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
	if c.tableNamed == nil {
		c.tableNamed, c.gone = map[string]bool{}, map[string]bool{}
	}
	targets, err := ownedTargets(t, ch)
	if err != nil {
		return err
	}
	for _, o := range targets {
		dedup := string(o.key)
		if c.tableNamed[dedup] {
			continue
		}
		if err := acct.Hold(len(o.key)); err != nil {
			return err
		}
		c.tableNamed[dedup] = true
		c.tableTargets = append(c.tableTargets, tableTargetCheck{t: t, target: o.target, key: o.key, row: ch.N})
	}
	if len(t.Links.TableIncoming) == 0 || !ch.moves() || c.gone[string(ch.Old.key)] {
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
	var tenantVal types.Value
	if t.Def.HasTenant() {
		pos, _ := t.Def.ColumnIndex(t.Def.TenantColumn)
		tenantVal = ch.Old.Values[pos]
	}
	if err := acct.Hold(len(ch.Old.key)); err != nil {
		return err
	}
	c.gone[string(ch.Old.key)] = true
	c.removed = append(c.removed, removedKey{t: t, key: ch.Old.key, id: id, tenant: tenantVal, values: pkVals})
	return nil
}

// ownedTarget is the target row that a row names through an ENFORCED
// table-level LINK: the link, and the key of the row.
type ownedTarget struct {
	target *catalog.TableTarget
	key    []byte
}

// ownedTargets returns the target rows that the change ch of a row of t
// owes: for each ENFORCED table-level LINK of t whose constituent columns
// are all non-NULL in the new row, and which names another row than the
// old row of ch in its tenant, the row that it names.
func ownedTargets(t Table, ch Change) ([]ownedTarget, error) {
	if ch.New == nil || t.Links == nil {
		return nil, nil
	}
	id, err := rowTenant(t.Def, t.Name, ch.New.Values)
	if err != nil {
		return nil, err
	}
	var oldID tenant.Key
	if ch.Old != nil {
		if oldID, err = rowTenant(t.Def, t.Name, ch.Old.Values); err != nil {
			return nil, err
		}
	}
	var out []ownedTarget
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
			return nil, err
		}
		out = append(out, ownedTarget{target: target, key: key})
	}
	return out, nil
}

// checkTargetsNow checks the target rows that the change ch of a row of t
// owes, as Finish does, on the state of the transaction before ch writes
// its row. A target that is the new row of ch itself holds. It fails with
// REFERENCE_VIOLATION when a target does not exist. The read of the key of
// a target is a read of the transaction, with the target as its source.
func checkTargetsNow(tx Txn, acct *account.Statement, t Table, ch Change) error {
	targets, err := ownedTargets(t, ch)
	if err != nil {
		return err
	}
	for _, o := range targets {
		if o.target.Def.ID == t.Def.ID && bytes.Equal(o.key, ch.New.key) {
			continue
		}
		_, found, err := tx.Get(o.target, o.key)
		if err != nil {
			return err
		}
		if err := acct.Pass(len(o.key)); err != nil {
			return err
		}
		if !found {
			return tableReferenceViolation(tableTargetCheck{t: t, target: o.target, key: o.key, row: ch.N})
		}
	}
	return nil
}

// tableTargetKey returns the key of the target row of a table-level LINK whose
// constituent columns have the non-NULL values vals, in tenant id.
func tableTargetKey(target catalog.TableTarget, id tenant.Key, vals []types.Value) ([]byte, error) {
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
// statement: after the last call of Apply. The REFERENCE_VIOLATION of a row
// that names a target that does not exist is a RowError. It reads through tx, and passes
// each key that it reads through acct. The read of the key of a target has
// the target as its source, and the read of the rows that point to a key
// has the link. The read of a key that the statement took away has the
// primary key of its table: a row that a later commit puts at the key
// meets it.
func (c *Checks) Finish(tx Txn, acct *account.Statement) error {
	for _, ch := range c.tableTargets {
		_, found, err := tx.Get(ch.target, ch.key)
		if err != nil {
			return err
		}
		if err := acct.Pass(len(ch.key)); err != nil {
			return err
		}
		if !found {
			return &RowError{Row: ch.row, Err: tableReferenceViolation(ch)}
		}
	}
	for _, r := range c.removed {
		_, found, err := tx.Get(keyOf(r.t, catalog.Key{Kind: catalog.PrimaryKeyKind}), r.key)
		if err != nil {
			return err
		}
		if err := acct.Pass(len(r.key)); err != nil {
			return err
		}
		if found {
			continue
		}
		for i := range r.t.Links.TableIncoming {
			if err := checkNoTableLink(tx, acct, r, &r.t.Links.TableIncoming[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkNoTableLink fails with DEPENDENTS_EXIST when any row of child table in
// points to the parent primary key removed by r.
//
// A child row of another tenant names a row of its own tenant, so the check
// reads the tenant of r alone, where the tenant column of the child has the
// tenant of r. A constituent column that is that tenant column holds a value
// that only the target rows whose primary key value there is the tenant of r
// match. When the other constituent columns are a prefix of the primary key
// of the child without its tenant column, the check scans the rows of that
// prefix: with no such column, every row of the tenant. Otherwise, if one
// constituent column is the child's sole primary-key column, it point-probes
// that single row; else it intersects forward 0x00 bitmap chunks across the
// other constituent columns in key_name order.
func checkNoTableLink(tx Txn, acct *account.Statement, r removedKey, in *catalog.TableIncoming) error {
	def := in.Def
	kt := keyspace.NoTenant()
	if def.HasTenant() {
		var err error
		if kt, err = keyTenant(def, r.id); err != nil {
			return err
		}
		for i, col := range in.Link.Columns {
			if col == def.TenantColumn && !types.Equal(r.values[i], r.tenant) {
				return nil
			}
		}
	}
	if def.LinkCoveredByKey(in.Link) {
		span, err := linkPrefixSpan(def, kt, r, in)
		if err != nil {
			return err
		}
		src := &tableIncomingSource{name: in.PKPrefixReadName()}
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
	if len(def.PrimaryKey.Columns) == 1 && def.PrimaryKey.Columns[0] != def.TenantColumn {
		pkColID := def.PrimaryKey.Columns[0]
		if idx := slices.Index(in.Link.Columns, pkColID); idx >= 0 {
			pkKey, err := rowKey(def, kt, []types.Value{r.values[idx]})
			if err != nil {
				return err
			}
			src := &tableIncomingSource{name: in.ColumnReadName(in.Columns[idx], true)}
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
			row, err := (Table{TableRef: catalog.TableRef{Def: def, Name: in.Name}}).DecodeRow(pkKey, val)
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
	cols := make([]indexedCol, 0, len(in.Columns))
	for i, pos := range in.Columns {
		col := def.Columns[pos]
		if def.HasTenant() && col.ID == def.TenantColumn {
			continue
		}
		ix, found := def.IndexOf(col.ID)
		if !found {
			return fmt.Errorf("the link %q of the table %d has no index on column %q", in.Link.Name, def.ID, col.Name)
		}
		cols = append(cols, indexedCol{colName: col.Name, linkIdx: i, colPos: pos, ix: ix})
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
		src := &tableIncomingSource{name: in.ColumnReadName(c.colPos, false)}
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
		src := &tableIncomingSource{name: in.ColumnReadName(c.colPos, false)}
		err = tx.Scan(src, span.Start, span.End, func(key, value []byte) error {
			if err := acct.Pass(len(key) + len(value)); err != nil {
				return err
			}
			_, _, _, _, chunkID, err := keyspace.DecodeBitmapForwardKey(key, def.TenantTypeID(), valKind)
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

// linkPrefixSpan returns the span of the rows of the child table def of in, in
// the tenant kt, that point to the row r removed when in.Link is covered by
// the primary key of def: the prefix of the primary key of LinkKeyPrefix,
// with the value of the tenant column of r where that prefix has the tenant
// column.
func linkPrefixSpan(def *catalog.Table, kt keyspace.Tenant, r removedKey, in *catalog.TableIncoming) (keyspace.Span, error) {
	prefix := def.LinkKeyPrefix(in.Link)
	kvs := make([]keyspace.Value, len(prefix))
	for i, li := range prefix {
		v := r.tenant
		if li >= 0 {
			v = r.values[li]
		}
		pos, _ := def.ColumnIndex(def.PrimaryKey.Columns[i])
		kv, err := keyValue(def.Columns[pos].Type, v)
		if err != nil {
			return keyspace.Span{}, fmt.Errorf("the value of the link %q of the table %d: %w", in.Link.Name, def.ID, err)
		}
		kvs[i] = kv
	}
	return keyspace.TableRowValuesSpan(uint64(def.ID), kt, kvs)
}

// tableIncomingSource is a comparable catalog.ReadSource for an incoming table LINK
// check read.
type tableIncomingSource struct {
	name catalog.ReadName
}

func (s *tableIncomingSource) ReadName() catalog.ReadName { return s.name }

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
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.Field(reasons.MetadataObjectName, ch.t.Name),
		//msgcheck:allow the name of a link is allowed in an error
		dberr.Field(reasons.MetadataLink, ch.target.Link.Name))
}

// tableLinkedRow returns the DEPENDENTS_EXIST error when removing a parent row
// or changing its primary key while a child row still references it via in.
func tableLinkedRow(name string, in catalog.TableIncoming) error {
	link := catalog.LinkName(in.Name, in.Link.Name)
	//msgcheck:allow the message and the metadata hold the names of tables and of a link, which the rule allows
	return dberr.New(reasons.DependentsExist, fmt.Sprintf("the statement removes a row of the table %s, or changes its primary key, and the link %s of the table %s still points to the row; remove the rows that point to it first", name, in.Link.Name, in.Name),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
		//msgcheck:allow the name of an object is allowed in an error
		dberr.Field(reasons.MetadataObjectName, link))
}

// errLinked stops the scan of checkNoTableLink at the first row that points to
// the key.
var errLinked = errors.New("a row points to the key")
