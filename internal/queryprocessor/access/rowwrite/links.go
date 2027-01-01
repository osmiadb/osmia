package rowwrite

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/trackedbm"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// An ENFORCED table-level LINK keeps a referential relationship from one or
// more constituent columns of a table to a key of a target table, in the
// tenant of the row: its primary key, or one of its UNIQUE constraints. The
// links hold at the end of each statement: whenever all constituent columns
// of a link are non-NULL, their tuple names a row that exists in the target
// table. A default LINK has no check, and bind gives a written table only its
// ENFORCED links in codec.Table.Links.
//
// A statement owes two kinds of checks, which Checks keeps until the end of
// the statement and then runs on the state at that end:
//
//   - A row that a statement writes with all constituent columns of a link
//     non-NULL, and that changed relative to the old row, needs the target row.
//     Checks (Apply + Finish) deduplicates via tableNamed and reads each
//     distinct target key once per statement; ApplyRow (checkTargetsNow)
//     checks each changed row immediately without cross-row deduplication.
//     In both paths, for a primary key, targetKey.findTarget looks up the
//     target's table_row (0x01) without recording a read and records a point
//     read on its row_id_map (0x19) key when catalog.HasRowIDs(target.Def) and
//     the row carries a non-zero row ID prefix (so concurrent non-key parent
//     UPDATEs do not conflict, while DELETE—which always emits row_id_map
//     delete history while catalog.HasRowIDs(target.Def) is true, even if the
//     on-disk entry is absent—same-primary-key DELETE+INSERT, TRUNCATE TABLE,
//     DROP TABLE, and PURGE TENANT conflict). Otherwise (a missing parent row,
//     an index-less SHARED parent where catalog.HasRowIDs is false, or a
//     SHARED row with rowID == 0 awaiting ADD INDEX backfill) it records a
//     point read on the parent's table_row (0x01) key. In both cases the read
//     keeps target as its ReadSource so conflict metadata and EXPLAIN report
//     PRIMARY_KEY. For a UNIQUE constraint, targetKey.findTarget scans the
//     span of unique_entry (0x03) entries matching the tuple. Commit-time
//     ADD LINK rebuild probes (Builder.probeNewOutgoingLinks) and checkTaken's
//     self-replacement check read table_row (0x01) via Get (and scan
//     unique_entry (0x03) for a UNIQUE constraint). When the target holds no
//     row, the statement fails with REFERENCE_VIOLATION.
//   - A row of a target that a statement removes, or whose key it changes,
//     takes its key away: the primary key of a row that it removes or moves,
//     and the tuple of a UNIQUE constraint with no NULL that it removes or
//     changes. A tuple with a NULL is the target of no row. When no row has
//     the key at the end of the statement, the check verifies that no
//     incoming LINK that names that key still points to it. When one does,
//     the statement fails with DEPENDENTS_EXIST. So a statement that moves a
//     tuple from one row to another, as a swap of two values in one UPDATE,
//     takes nothing away.
//
// ApplyRow checks the row at once instead, before it writes the row, on the
// state with the rows that the statement wrote before, without cross-row
// deduplication: a row of a statement with ON ROW ERROR SKIP that fails
// leaves no write and no check behind.
//
// The reads are reads of the transaction, so concurrent conflicting writes
// abort and retry. Each read of the rows that point to a key has a source of
// its link, which every row of the statement shares.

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
	t      codec.Table
	target *catalog.TableTarget
	key    targetKey
	// row is the index of the first row of the statement that owes the
	// check.
	row int
}

// targetKey is a sealed union naming where the target of a link holds the row
// that a tuple of a link names: either a primary-key row key (pkTargetKey) or
// a UNIQUE-constraint entry span (uniqueTargetKey).
type targetKey interface {
	isTargetKey()
	// dedupKey returns a string that names this key among the keys of one
	// statement.
	dedupKey() string
	// heldBytes returns the byte count charged to acct.Hold.
	heldBytes() int
	// findRaw reads through tx with the source src using Get on table_row
	// (0x01) or Scan on unique_entry (0x03), and passes the read bytes through
	// acct.
	findRaw(tx TableWriter, acct *account.Statement, src catalog.ReadSource) (bool, error)
	// findTarget checks target existence for statement-execution outgoing link
	// checks, narrowing primary-key reads to row_id_map (0x19) when
	// catalog.HasRowIDs(target.Def) && rowID != 0 and falling back to
	// table_row (0x01) otherwise. It passes the read bytes through acct.
	findTarget(tx TableWriter, acct *account.Statement, target *catalog.TableTarget) (bool, error)
	// ownsTuple reports whether row, a row of def, is the row named by this
	// key with constituent tuple values vals.
	ownsTuple(def *catalog.Table, row codec.Row, vals []types.Value) bool
}

type pkTargetKey struct {
	rowKey []byte
	kt     keyspace.Tenant
}

func (pkTargetKey) isTargetKey()       {}
func (k pkTargetKey) dedupKey() string { return string(k.rowKey) }
func (k pkTargetKey) heldBytes() int   { return len(k.rowKey) }

func (k pkTargetKey) findRaw(tx TableWriter, acct *account.Statement, src catalog.ReadSource) (bool, error) {
	val, found, err := tx.Get(src, k.rowKey)
	if err != nil {
		return false, err
	}
	if err := acct.Pass(len(k.rowKey) + len(val)); err != nil {
		return false, err
	}
	if found {
		acct.AddScanBytes(uint64(rowvalue.CountedSize(k.rowKey, val)))
	}
	return found, nil
}

func (k pkTargetKey) findTarget(tx TableWriter, acct *account.Statement, target *catalog.TableTarget) (bool, error) {
	val, found, err := tx.Lookup(k.rowKey)
	if err != nil {
		return false, err
	}
	readKey := k.rowKey
	if found && catalog.HasRowIDs(target.Def) {
		rowID, _, err := codec.DecodeRowIDPrefix(target.Def.ID, val)
		if err != nil {
			return false, err
		}
		if rowID != 0 {
			mapKey, err := tablekey.RowIdMapKey(target.Def.ID, k.kt, rowID)
			if err != nil {
				return false, err
			}
			readKey = mapKey
		}
	}
	if err := tx.RecordReadKey(target, readKey); err != nil {
		return false, err
	}
	if err := acct.Pass(len(k.rowKey) + len(val)); err != nil {
		return false, err
	}
	if found {
		acct.AddScanBytes(uint64(rowvalue.CountedSize(k.rowKey, val)))
	}
	return found, nil
}

func (k pkTargetKey) ownsTuple(_ *catalog.Table, row codec.Row, _ []types.Value) bool {
	return bytes.Equal(k.rowKey, row.Key())
}

type uniqueTargetKey struct {
	unique catalog.ConstraintID
	span   keyspace.Span
}

func (uniqueTargetKey) isTargetKey()       {}
func (k uniqueTargetKey) dedupKey() string { return string(k.span.Start) }
func (k uniqueTargetKey) heldBytes() int   { return len(k.span.Start) + len(k.span.End) }

func (k uniqueTargetKey) findRaw(tx TableWriter, acct *account.Statement, src catalog.ReadSource) (bool, error) {
	return scanUniqueSpan(tx, acct, src, k.span)
}

func (k uniqueTargetKey) findTarget(tx TableWriter, acct *account.Statement, target *catalog.TableTarget) (bool, error) {
	return scanUniqueSpan(tx, acct, target, k.span)
}

func (k uniqueTargetKey) ownsTuple(def *catalog.Table, row codec.Row, vals []types.Value) bool {
	key, found := def.KeyPositions(k.unique)
	if !found {
		return false
	}
	for i, pos := range key {
		if v := row.Values[pos]; v.IsNull() || !types.Equal(v, vals[i]) {
			return false
		}
	}
	return true
}

func scanUniqueSpan(tx TableWriter, acct *account.Statement, src catalog.ReadSource, span keyspace.Span) (bool, error) {
	found := false
	err := tx.Scan(src, span.Start, span.End, func(key, _ []byte) error {
		found = true
		if err := acct.Pass(len(key)); err != nil {
			return err
		}
		acct.AddScanBytes(uint64(len(key)))
		return errLinked
	})
	if err != nil && !errors.Is(err, errLinked) {
		return false, err
	}
	if !found {
		return false, acct.Pass(len(span.Start))
	}
	return true, nil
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

// removedKey is a key of a row of t that the statement took away: the key
// unique, 0 for the primary key, where key is, with the tenant id of the row,
// the value of its tenant column, and the values of the columns of the key in
// their order.
type removedKey struct {
	t      codec.Table
	unique catalog.ConstraintID
	key    targetKey
	id     tenant.Key
	tenant types.Value
	values []types.Value
}

// Apply writes the changes of a statement to the table t as the function
// Apply does, without the checks of the links. It keeps those checks until
// Finish.
func (c *Checks) Apply(tx TableWriter, acct *account.Statement, t *codec.Table, of dberr.ConstMsg, changes ...Change) error {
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
func (c *Checks) add(acct *account.Statement, t codec.Table, ch Change) error {
	if c.tableNamed == nil {
		c.tableNamed, c.gone = map[string]bool{}, map[string]bool{}
	}
	targets, err := ownedTargets(t, ch)
	if err != nil {
		return err
	}
	for _, o := range targets {
		dedup := o.key.dedupKey()
		if c.tableNamed[dedup] {
			continue
		}
		if err := acct.Hold(o.key.heldBytes()); err != nil {
			return err
		}
		c.tableNamed[dedup] = true
		c.tableTargets = append(c.tableTargets, tableTargetCheck{t: t, target: o.target, key: o.key, row: ch.N})
	}
	taken, err := takenKeys(t, ch)
	if err != nil {
		return err
	}
	for _, r := range taken {
		dedup := r.key.dedupKey()
		if c.gone[dedup] {
			continue
		}
		if err := acct.Hold(r.key.heldBytes()); err != nil {
			return err
		}
		c.gone[dedup] = true
		c.removed = append(c.removed, r)
	}
	return nil
}

// takenKeys returns the keys that the change ch of a row of t takes away and
// that a link of t.Links.TableIncoming names, once each, as takesKey says.
func takenKeys(t codec.Table, ch Change) ([]removedKey, error) {
	oldKV, hasOld := ch.Old.Get()
	if t.Links == nil || len(t.Links.TableIncoming) == 0 || !hasOld {
		return nil, nil
	}
	id, sameTenant, err := changeTenant(t.Def, t.NameIdent, ch)
	if err != nil {
		return nil, err
	}
	var tenantVal types.Value
	if t.Def.HasTenant() {
		pos, _ := t.Def.ColumnIndex(t.Def.TenantColumn)
		tenantVal = oldKV.Values()[pos]
	}
	var out []removedKey
	var seen []catalog.ConstraintID
	for i := range t.Links.TableIncoming {
		unique := t.Links.TableIncoming[i].Link.TargetUnique
		if slices.Contains(seen, unique) {
			continue
		}
		seen = append(seen, unique)
		vals, taken, err := takesKey(t.Def, unique, ch, sameTenant)
		if err != nil {
			return nil, err
		}
		if !taken {
			continue
		}
		var key targetKey
		if unique != 0 {
			span, err := uniqueTupleSpan(t.Def, unique, id, vals)
			if err != nil {
				return nil, err
			}
			key = uniqueTargetKey{unique: unique, span: span}
		} else {
			kt, err := codec.KeyTenant(t.Def, id)
			if err != nil {
				return nil, err
			}
			key = pkTargetKey{rowKey: oldKV.Key(), kt: kt}
		}
		out = append(out, removedKey{t: t, unique: unique, key: key, id: id, tenant: tenantVal, values: vals})
	}
	return out, nil
}

// changeTenant returns the tenant of the old row of the change ch of a row
// of the table def with the name name, and whether the new row of ch has
// that tenant. ch has an old row.
func changeTenant(def *catalog.Table, name dberr.Ident, ch Change) (tenant.Key, bool, error) {
	oldKV, _ := ch.Old.Get()
	id, err := codec.RowTenant(def, name, oldKV.Values())
	if err != nil {
		return tenant.Key{}, false, err
	}
	next, ok := ch.New.Get()
	if !ok {
		return id, false, nil
	}
	newID, err := codec.RowTenant(def, name, next.Values())
	if err != nil {
		return tenant.Key{}, false, err
	}
	return id, newID == id, nil
}

// takesKey reports whether the change ch of a row of def takes away the key
// that a link with the TargetUnique unique names, and returns the values of
// that key in the old row. ch takes away the primary key when it removes or
// moves the row. It takes away a tuple of a UNIQUE constraint with no NULL in
// the old row when it removes the row, gives the new row another tenant, or
// changes a column of the tuple: sameTenant says whether the new row has the
// tenant of the old row.
func takesKey(def *catalog.Table, unique catalog.ConstraintID, ch Change, sameTenant bool) ([]types.Value, bool, error) {
	oldKV, hasOld := ch.Old.Get()
	if !hasOld {
		return nil, false, nil
	}
	oldVals := oldKV.Values()
	positions, found := def.KeyPositions(unique)
	if !found {
		return nil, false, fmt.Errorf("a link that points to the table %d names the unique constraint %d, which the table does not have", def.ID, unique)
	}
	next, hasNew := ch.New.Get()
	vals := make([]types.Value, len(positions))
	hasNull, same := false, hasNew && sameTenant
	for j, pos := range positions {
		vals[j] = oldVals[pos]
		if vals[j].IsNull() {
			hasNull = true
		}
		if same && (next.Values()[pos].IsNull() || !types.Equal(next.Values()[pos], vals[j])) {
			same = false
		}
	}
	if unique == 0 {
		return vals, ch.moves(), nil
	}
	return vals, !hasNull && !same, nil
}

// uniqueTupleSpan returns the span of the entries of the UNIQUE constraint
// unique of def with the non-NULL values vals, in the tenant id.
func uniqueTupleSpan(def *catalog.Table, unique catalog.ConstraintID, id tenant.Key, vals []types.Value) (keyspace.Span, error) {
	e, err := (codec.Table{TableRef: catalog.TableRef{Def: def}, Tenant: id}).EntryKeysOf(catalog.UniqueKey(unique))
	if err != nil {
		return keyspace.Span{}, err
	}
	return e.Span(vals)
}

// ownedTarget is the target row that a row names through an ENFORCED
// table-level LINK: the link, where the target holds the row, and the values
// of the constituent columns.
type ownedTarget struct {
	target *catalog.TableTarget
	key    targetKey
	vals   []types.Value
}

// ownedTargets returns the target rows that the change ch of a row of t
// owes: for each ENFORCED table-level LINK of t whose constituent columns
// are all non-NULL in the new row, and which names another row than the
// old row of ch in its tenant, the row that it names.
func ownedTargets(t codec.Table, ch Change) ([]ownedTarget, error) {
	next, hasNew := ch.New.Get()
	if !hasNew || t.Links == nil {
		return nil, nil
	}
	id, err := codec.RowTenant(t.Def, t.NameIdent, next.Values())
	if err != nil {
		return nil, err
	}
	oldKV, hasOld := ch.Old.Get()
	var oldID tenant.Key
	if hasOld {
		if oldID, err = codec.RowTenant(t.Def, t.NameIdent, oldKV.Values()); err != nil {
			return nil, err
		}
	}
	var out []ownedTarget
	for i := range t.Links.TableTargets {
		target := &t.Links.TableTargets[i]
		vals := make([]types.Value, len(target.Columns))
		hasNull := false
		sameAsOld := hasOld && oldID == id
		for j, pos := range target.Columns {
			v := next.Values()[pos]
			if v.IsNull() {
				hasNull = true
				break
			}
			vals[j] = v
			if sameAsOld && (oldKV.Values()[pos].IsNull() || !types.Equal(oldKV.Values()[pos], v)) {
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
		out = append(out, ownedTarget{target: target, key: key, vals: vals})
	}
	return out, nil
}

// checkTargetsNow checks the target rows that the change ch of a row of t
// owes, as Finish does, on the state of the transaction before ch writes
// its row. A target that is the new row of ch itself holds: a row whose key
// is the key of the row, or whose tuple of the UNIQUE constraint is the
// tuple of the link. It fails with REFERENCE_VIOLATION when a target does
// not exist. The read of the key of a target is a read of the transaction,
// with the target as its source.
func checkTargetsNow(tx TableWriter, acct *account.Statement, t codec.Table, ch Change) error {
	next, hasNew := ch.New.Get()
	targets, err := ownedTargets(t, ch)
	if err != nil {
		return err
	}
	for _, o := range targets {
		if hasNew && o.target.Def.ID == t.Def.ID && o.key.ownsTuple(t.Def, next.row, o.vals) {
			continue
		}
		found, err := o.key.findTarget(tx, acct, o.target)
		if err != nil {
			return err
		}
		if !found {
			return tableReferenceViolation(tableTargetCheck{t: t, target: o.target, key: o.key, row: ch.N})
		}
	}
	return nil
}

// tableTargetKey returns where the target of a table-level LINK holds the row
// that the non-NULL values vals of its constituent columns name, in tenant
// id.
func tableTargetKey(target catalog.TableTarget, id tenant.Key, vals []types.Value) (targetKey, error) {
	if target.Link.TargetUnique != 0 {
		span, err := uniqueTupleSpan(target.Def, target.Link.TargetUnique, id, vals)
		if err != nil {
			return nil, err
		}
		return uniqueTargetKey{unique: target.Link.TargetUnique, span: span}, nil
	}
	kt, err := codec.KeyTenant(target.Def, id)
	if err != nil {
		return nil, err
	}
	key, err := codec.BuildRowKey(target.Def, kt, vals)
	if err != nil {
		return nil, err
	}
	return pkTargetKey{rowKey: key, kt: kt}, nil
}

// Finish runs the checks that c keeps, on the state at the end of the
// statement: after the last call of Apply. The REFERENCE_VIOLATION of a row
// that names a target that does not exist is a RowError. It reads through tx, and passes
// each key that it reads through acct. The read of the key of a target has
// the target as its source, and the read of the rows that point to a key
// has the link. The read of a key that the statement took away has the
// key of its table: a row that a later commit puts at the key meets it.
func (c *Checks) Finish(tx TableWriter, acct *account.Statement) error {
	for _, ch := range c.tableTargets {
		found, err := ch.key.findTarget(tx, acct, ch.target)
		if err != nil {
			return err
		}
		if !found {
			return &RowError{Row: ch.row, Err: tableReferenceViolation(ch)}
		}
	}
	for _, r := range c.removed {
		if err := checkTaken(tx, acct, r, nil); err != nil {
			return err
		}
	}
	return nil
}

// checkTaken fails with DEPENDENTS_EXIST when no row of r.t holds the key
// that r took away, and a row of a link that names that key points to it.
// skip is nil after the writes of the statement. Before the write of a
// change that ApplyRow checks, skip is the old row of the change, the one
// row that holds the key: the check reads no holder of the key then, and a
// row of the link whose key is skip.Key() is out of it.
func checkTaken(tx TableWriter, acct *account.Statement, r removedKey, skip *codec.Row) error {
	if skip == nil {
		k := catalog.PKKey()
		if r.unique != 0 {
			k = catalog.UniqueKey(r.unique)
		}
		found, err := r.key.findRaw(tx, acct, codec.KeyOf(r.t, k))
		if err != nil || found {
			return err
		}
	}
	for i := range r.t.Links.TableIncoming {
		in := &r.t.Links.TableIncoming[i]
		if in.Link.TargetUnique != r.unique {
			continue
		}
		if err := checkNoTableLink(tx, acct, r, in, skip); err != nil {
			return err
		}
	}
	return nil
}

// checkTakenNow checks, as ApplyRow does, the keys that the change ch of a
// row of t takes away, before ch writes its row: ch keeps the primary key of
// its row, and can change the tuple of a UNIQUE constraint. The old row of ch
// is out of the reads of the rows that point to a key, as the new row
// replaces it, and the new row fails the check when it points to a key that
// ch takes away from it.
func checkTakenNow(tx TableWriter, acct *account.Statement, t codec.Table, ch Change) error {
	taken, err := takenKeys(t, ch)
	if err != nil {
		return err
	}
	next, hasNew := ch.New.Get()
	for _, r := range taken {
		for i := range t.Links.TableIncoming {
			in := &t.Links.TableIncoming[i]
			if in.Link.TargetUnique != r.unique || in.Def.ID != t.Def.ID || !hasNew {
				continue
			}
			if pointsTo(next.Values(), in, r) {
				return tableLinkedRow(t.NameIdent, *in)
			}
		}
		var oldRow *codec.Row
		if oldKV, ok := ch.Old.Get(); ok {
			o := oldKV.Row()
			oldRow = &o
		}
		if err := checkTaken(tx, acct, r, oldRow); err != nil {
			return err
		}
	}
	return nil
}

// pointsTo reports whether the row of the child of in with the values row
// points to the key that r took away.
func pointsTo(row []types.Value, in *catalog.TableIncoming, r removedKey) bool {
	for i, pos := range in.Columns {
		if row[pos].IsNull() || !types.Equal(row[pos], r.values[i]) {
			return false
		}
	}
	return true
}

// rowSkip matches old rows of the same table that a check ignores because the
// statement or rebuild is removing or replacing them.
type rowSkip struct {
	row    *codec.Row
	keys   map[string]bool
	rowIDs map[uint64]bool
}

func (s rowSkip) active() bool {
	return s.row != nil || len(s.keys) > 0
}

func (s rowSkip) matchesKey(key []byte) bool {
	if s.row != nil && bytes.Equal(key, s.row.Key()) {
		return true
	}
	return s.keys[string(key)]
}

func (s rowSkip) removeFrom(acc *trackedbm.Bitmap) error {
	if s.row != nil {
		if err := acc.Remove(uint64(s.row.RowID())); err != nil {
			return err
		}
	}
	for id := range s.rowIDs {
		if err := acc.Remove(id); err != nil {
			return err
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
// other constituent columns in key_name order. The row whose key is the key
// of skip, when skip is a row of the child, does not count.
func checkNoTableLink(tx TableWriter, acct *account.Statement, r removedKey, in *catalog.TableIncoming, skip *codec.Row) error {
	return checkNoTableLinkSkip(tx, acct, r, in, rowSkip{row: skip})
}

func checkNoTableLinkSkip(tx TableWriter, acct *account.Statement, r removedKey, in *catalog.TableIncoming, skip rowSkip) error {
	def := in.Def
	if skip.active() && def.ID != r.t.Def.ID {
		skip = rowSkip{}
	}
	kt := keyspace.NoTenant()
	if def.HasTenant() {
		var err error
		if kt, err = codec.KeyTenant(def, r.id); err != nil {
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
		src := tableIncomingSource{in: in, prefix: true}
		err = tx.Scan(src, span.Start, span.End, func(key, value []byte) error {
			if err := acct.Pass(len(key) + len(value)); err != nil {
				return err
			}
			acct.AddScanBytes(uint64(rowvalue.CountedSize(key, value)))
			if skip.matchesKey(key) {
				return nil
			}
			return errLinked
		})
		if errors.Is(err, errLinked) {
			return tableLinkedRow(r.t.NameIdent, *in)
		}
		return err
	}
	// If a constituent column is the sole column of a 1-column PK on the child
	// table, at most one child row can match: point-probe that row directly.
	if len(def.PrimaryKey.Columns) == 1 && def.PrimaryKey.Columns[0] != def.TenantColumn {
		pkColID := def.PrimaryKey.Columns[0]
		if idx := slices.Index(in.Link.Columns, pkColID); idx >= 0 {
			pkKey, err := codec.BuildRowKey(def, kt, []types.Value{r.values[idx]})
			if err != nil {
				return err
			}
			src := tableIncomingSource{in: in, pos: in.Columns[idx], pk: true}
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
			acct.AddScanBytes(uint64(rowvalue.CountedSize(pkKey, val)))
			if skip.matchesKey(pkKey) {
				return nil
			}
			ct := codec.Table{TableRef: catalog.TableRef{Def: def, Name: in.Name, NameIdent: in.NameIdent}}
			st, err := ct.DecodeStored(pkKey, val)
			if err != nil {
				return err
			}
			read, err := st.ReadRow(tableWriterLookup{w: tx, src: src, acct: acct}, codec.NewNeed(len(def.Columns)).Values(in.Columns).Build())
			if err != nil {
				return err
			}
			row := read.Values
			for i, pos := range in.Columns {
				if row[pos].IsNull() || !types.Equal(row[pos], r.values[i]) {
					return nil
				}
			}
			return tableLinkedRow(r.t.NameIdent, *in)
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
	if len(cols) == 1 && !skip.active() {
		c := cols[0]
		kv, err := codec.KeyValue(def.Columns[c.colPos].Type, r.values[c.linkIdx])
		if err != nil {
			return fmt.Errorf("the value of the link %q of the table %d: %w", in.Link.Name, def.ID, err)
		}
		span, err := tablekey.BitmapForwardValueSpan(def.ID, c.ix.ID, kt, tablekey.BitmapOf(kv))
		if err != nil {
			return err
		}
		src := tableIncomingSource{in: in, pos: c.colPos}
		err = tx.Scan(src, span.Start, span.End, func(key, value []byte) error {
			if err := acct.Pass(len(key) + len(value)); err != nil {
				return err
			}
			acct.AddScanBytes(uint64(rowvalue.CountedSize(key, value)))
			return errLinked
		})
		if errors.Is(err, errLinked) {
			return tableLinkedRow(r.t.NameIdent, *in)
		}
		return err
	}
	scope := acct.Scope()
	defer scope.Release()
	var acc *trackedbm.Bitmap
	defer func() { acc.Release() }()
	for i, c := range cols {
		colType := def.Columns[c.colPos].Type
		kv, err := codec.KeyValue(colType, r.values[c.linkIdx])
		if err != nil {
			return fmt.Errorf("the value of the link %q of the table %d: %w", in.Link.Name, def.ID, err)
		}
		valKind, ok := codec.KeyKindOf(colType.ValueType().Kind())
		if !ok {
			return fmt.Errorf("the link %q of the table %d has non-keyable column %q", in.Link.Name, def.ID, c.colName)
		}
		span, err := tablekey.BitmapForwardValueSpan(def.ID, c.ix.ID, kt, tablekey.BitmapOf(kv))
		if err != nil {
			return err
		}
		cur := trackedbm.New(scope)
		src := tableIncomingSource{in: in, pos: c.colPos}
		err = tx.Scan(src, span.Start, span.End, func(key, value []byte) error {
			if err := acct.Pass(len(key) + len(value)); err != nil {
				return err
			}
			acct.AddScanBytes(uint64(rowvalue.CountedSize(key, value)))
			_, _, _, _, chunkID, err := tablekey.DecodeBitmapForwardKey(key, def.TenantTypeID(), valKind)
			if err != nil {
				return err
			}
			if err := cur.AddChunk(uint64(chunkID), value); err != nil {
				return err
			}
			return nil
		})
		if err != nil {
			cur.Release()
			return err
		}
		if i == 0 {
			acc = cur
			if err := skip.removeFrom(acc); err != nil {
				return err
			}
		} else {
			err := acc.And(cur)
			cur.Release()
			if err != nil {
				return err
			}
		}
		if acc.IsEmpty() {
			return nil
		}
	}
	if !acc.IsEmpty() {
		return tableLinkedRow(r.t.NameIdent, *in)
	}
	return nil
}

// linkPrefixSpan returns the span of the rows of the child table def of in, in
// the tenant kt, that point to the key r removed when in.Link is covered by
// the primary key of def: the prefix of the primary key of LinkKeyPrefix,
// with the value of the tenant column of r where that prefix has the tenant
// column.
func linkPrefixSpan(def *catalog.Table, kt keyspace.Tenant, r removedKey, in *catalog.TableIncoming) (keyspace.Span, error) {
	prefix := def.LinkKeyPrefix(in.Link)
	kvs := make([]tablekey.Value, len(prefix))
	for i, li := range prefix {
		v := r.tenant
		if li >= 0 {
			v = r.values[li]
		}
		pos, _ := def.ColumnIndex(def.PrimaryKey.Columns[i])
		kv, err := codec.KeyValue(def.Columns[pos].Type, v)
		if err != nil {
			return keyspace.Span{}, fmt.Errorf("the value of the link %q of the table %d: %w", in.Link.Name, def.ID, err)
		}
		kvs[i] = kv
	}
	return tablekey.TableRowValuesSpan(def.ID, kt, kvs)
}

// tableIncomingSource is the source of a read of the check of the incoming
// table LINK in: the range of a prefix of the primary key of the child when
// prefix, and otherwise the read by the column at the position pos of the
// child, of the primary key when pk and of its index otherwise. It is a
// comparable value, so the reads of the checks of all the rows of a
// statement have one source for each read of each link, and the sources of
// the transaction do not grow with the rows.
type tableIncomingSource struct {
	in     *catalog.TableIncoming
	prefix bool
	pos    int
	pk     bool
}

func (s tableIncomingSource) ReadName() catalog.ReadName {
	if s.prefix {
		return s.in.PKPrefixReadName()
	}
	return s.in.ColumnReadName(s.pos, s.pk)
}

// tableReferenceViolation returns the REFERENCE_VIOLATION error of ch: all
// constituent columns of a table-level LINK are non-NULL and match no row of
// the target table.
func tableReferenceViolation(ch tableTargetCheck) error {
	where := dberr.Sprintf("")
	if ch.target.Def.HasTenant() {
		where = dberr.Sprintf(" in the tenant of the row")
	}
	return dberr.NewMsg(reasons.ReferenceViolation, dberr.Sprintf("the link %s of a row of the table %s names a row that the table %s does not have%s", dberr.IdentOf(ch.target.Link), ch.t.NameIdent, ch.target.NameIdent, where),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.FieldIdent(reasons.MetadataObjectName, ch.t.NameIdent),
		dberr.FieldIdent(reasons.MetadataLink, dberr.IdentOf(ch.target.Link)))
}

// tableLinkedRow returns the DEPENDENTS_EXIST error when removing a parent row
// or changing its key while a child row still references it via in.
func tableLinkedRow(name dberr.Ident, in catalog.TableIncoming) error {
	link := dberr.Qualified(in.NameIdent, dberr.IdentOf(in.Link))
	return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("the statement removes a row of the table %s, or changes the key of the row that the link %s of the table %s names, and that link still points to the row; remove the rows that point to it first", name, dberr.IdentOf(in.Link), in.NameIdent),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
		dberr.FieldIdent(reasons.MetadataObjectName, link))
}

// errLinked stops the scan of checkNoTableLink at the first row that points to
// the key.
var errLinked = errors.New("a row points to the key")
