package harness

import (
	"bytes"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The checks run the rules of the tables on the writes of the statements, as
// the rules of the tables say, and not with the code of the server:
//
//   - A generated column has the value of its expression on the other
//     columns of its row, after each INSERT and each UPDATE of the row.
//   - An AUTO_INCREMENT column that an INSERT leaves out takes the next
//     number of the counter of its column and of the tenant of its row. The
//     checks cannot compute the numbers that the server gives: the numbers
//     of a committed entry are the values of the column in the new rows of
//     the entry, which each counter gives in the order of the inserts
//     (recordNumbers). Elsewhere, a number is a number that no row has.
//   - A row whose CHECK condition is FALSE fails the statement with
//     CHECK_VIOLATION.
//   - At the end of a statement, two rows of one tenant with the same values
//     of a unique constraint, none NULL, fail the statement with
//     UNIQUE_VIOLATION, as two rows with one primary key do.
//   - At the end of a statement, a link that the statement wrote and that
//     names no row of its target, in the tenant of its row, fails the
//     statement with REFERENCE_VIOLATION; and a row that the statement
//     deleted and that a link names fails it with DEPENDENTS_EXIST.
//
// The entries of the indexes, of the unique constraints, and of the keys of
// the links of a row are the keys that access.Table.EntryKeys gives for the
// row. A statement that changes a row removes the entries of the old row
// that the new row does not have, and writes those of the new row that the
// old row does not have. The checks of the reads compare the rows that a
// read through an index returns with the rows of the rules, so an entry
// that EntryKeys derives wrongly gives other rows than the rules.

// rowChange is the change of one row by a statement: the row before it and
// the row after it, either nil for an insert or a delete.
type rowChange struct {
	old, new []Value
}

// tableRules holds the rules of a table that the checks run on its writes.
type tableRules struct {
	t *catalog.Table
	// generated holds the expression of each generated column, and
	// defaults the DEFAULT of each column with one, by its position.
	generated map[int]syntax.Expr
	defaults  map[int]syntax.Expr
	// checks are the conditions of the CHECK constraints.
	checks []checkRule
	// uniques holds the positions of the columns of each unique constraint.
	uniques [][]int
	// links are the table-level LINKs with ENFORCED, whose rows a write
	// checks, and their constituent column positions.
	links []linkRule
	// auto are the positions of the AUTO_INCREMENT columns.
	auto []int
	// entries says that the table has entries: row IDs, which every table
	// with an index has, or a unique constraint.
	entries bool
}

// linkRule is a table-level LINK with the positions of its constituent columns.
type linkRule struct {
	link catalog.Link
	pos  []int
}

// checkRule is a CHECK constraint: its name and its condition.
type checkRule struct {
	name string
	cond syntax.Expr
}

// rulesOf returns the rules of the table t. It returns an error when an
// expression of t does not parse.
func (m *txModel) rulesOf(t *catalog.Table) (*tableRules, error) {
	if r, ok := m.rules[t]; ok {
		return r, nil
	}
	r := &tableRules{t: t, generated: map[int]syntax.Expr{}, defaults: map[int]syntax.Expr{}, entries: catalog.HasRowIDs(t) || len(t.Uniques) > 0}
	for i, c := range t.Columns {
		if c.Generated != nil {
			e, err := syntax.ParseExpression(c.Generated.SQL)
			if err != nil {
				return nil, fmt.Errorf("the expression of the generated column %s of the table %d: %w", c.Name, t.ID, err)
			}
			r.generated[i] = e
		}
		if c.Default != nil {
			e, err := syntax.ParseExpression(c.Default.SQL)
			if err != nil {
				return nil, fmt.Errorf("the DEFAULT of the column %s of the table %d: %w", c.Name, t.ID, err)
			}
			r.defaults[i] = e
		}
		if c.AutoIncrement {
			r.auto = append(r.auto, i)
		}
	}
	for _, lnk := range t.Links {
		if !lnk.Enforced {
			continue
		}
		var pos []int
		for _, id := range lnk.Columns {
			i, ok := t.ColumnIndex(id)
			if !ok {
				return nil, fmt.Errorf("the link %s of the table %d has the column ID %d, which the table does not have", lnk.Name, t.ID, id)
			}
			pos = append(pos, i)
		}
		r.links = append(r.links, linkRule{link: lnk, pos: pos})
	}
	for _, ck := range t.Checks {
		e, err := syntax.ParseExpression(ck.Condition.SQL)
		if err != nil {
			return nil, fmt.Errorf("the condition of the CHECK constraint %s of the table %d: %w", ck.Name, t.ID, err)
		}
		r.checks = append(r.checks, checkRule{name: ck.Name, cond: e})
	}
	for _, u := range t.Uniques {
		var pos []int
		for _, id := range u.Columns {
			i, ok := t.ColumnIndex(id)
			if !ok {
				return nil, fmt.Errorf("the unique constraint %s of the table %d has the column ID %d, which the table does not have", u.Name, t.ID, id)
			}
			pos = append(pos, i)
		}
		r.uniques = append(r.uniques, pos)
	}
	m.rules[t] = r
	return r, nil
}

// rowEvaluator returns the evaluator of an expression of the table t, such
// as a generated column or a CHECK condition, on the row row: the
// expression names the columns of the row without the name of the table,
// and reads nothing else.
func rowEvaluator(t *catalog.Table, row []Value) evaluator {
	return evaluator{frame: (*frame)(nil).one(t, "", row), ids: anyVolatile{}}
}

// generate sets the generated columns of row to the values of their
// expressions. It returns the reasons of the errors that the evaluations can
// end with, and failed when an evaluation that the row needs fails or gives
// a value that its column does not hold.
func (r *tableRules) generate(row []Value) (fails failures, failed bool, err error) {
	ev := rowEvaluator(r.t, row)
	for _, pos := range slices.Sorted(maps.Keys(r.generated)) {
		c := r.t.Columns[pos]
		o, err := ev.eval(r.generated[pos], c.Type)
		if err != nil {
			return 0, false, fmt.Errorf("the generated column %s: %w", c.Name, err)
		}
		fails |= o.fails
		if !o.ok {
			failed = true
			continue
		}
		v, err := storeValue(o.v, c.Type)
		if se, ok := errors.AsType[*storeError](err); ok {
			fails, failed = fails|se.fail, true
			continue
		}
		if err != nil {
			return 0, false, fmt.Errorf("the generated column %s: %w", c.Name, err)
		}
		row[pos] = v
	}
	return fails, failed, nil
}

// check runs the CHECK constraints on row. It returns the reasons of the
// errors that the conditions can end with, and failed when a condition is
// FALSE or fails.
func (r *tableRules) check(row []Value) (fails failures, failed bool, err error) {
	ev := rowEvaluator(r.t, row)
	for _, ck := range r.checks {
		o, err := ev.eval(ck.cond, boolType)
		if err != nil {
			return 0, false, fmt.Errorf("the CHECK constraint %s: %w", ck.name, err)
		}
		fails |= o.fails
		switch {
		case !o.ok:
			failed = true
		case o.v.Bool != nil && !*o.v.Bool:
			fails, failed = fails|failCheck, true
		}
	}
	return fails, failed, nil
}

// complete sets the generated columns of row, and then runs the CHECK
// constraints on it, as a write of the row does. It returns the reasons of
// the errors that the row can end with, and failed when it fails.
func (r *tableRules) complete(row []Value) (fails failures, failed bool, err error) {
	if fails, failed, err = r.generate(row); err != nil || failed {
		return fails, failed, err
	}
	f, failed, err := r.check(row)
	return fails | f, failed, err
}

// counterKey returns the key of the counter of the AUTO_INCREMENT column at
// pos of t for the tenant ref tn, or for the table when t has no tenant
// column.
func counterKey(t *catalog.Table, pos int, tn string) (string, error) {
	kt := keyspace.NoTenant()
	if t.HasTenant() {
		kt = tenantKeyspace(tn)
	}
	key, err := keyspace.AutoIncrementKey(uint64(t.ID), uint64(t.Columns[pos].ID), kt)
	return string(key), err
}

// freshNumbers is the first number that the checks give to an
// AUTO_INCREMENT column where they do not know the number of the server: a
// number far above the numbers of a run, which no row has.
const freshNumbers = 1 << 40

// number returns the number that the AUTO_INCREMENT column at pos of t takes
// for the new row row: the next number of its counter that the committed
// entry of the batch recorded, or a number that no row has. It notes that
// the batch used the counter.
func (b *batchRun) number(t *catalog.Table, pos int, row []Value) (Value, error) {
	tn, _ := rowTenant(t, row)
	key, err := counterKey(t, pos, tn)
	if err != nil {
		return Value{}, err
	}
	b.counters[key] = true
	if ns := b.numbers[key]; len(ns) > 0 {
		b.numbers[key] = ns[1:]
		return ns[0], nil
	}
	b.fresh++
	n := int64(freshNumbers + b.fresh)
	if t.Columns[pos].Type.Kind() == types.Uint64 {
		return Uint64Value(uint64(n)), nil
	}
	return Int64Value(n), nil
}

// recordNumbers returns the numbers that the committed entry with the
// changes ch gave to the AUTO_INCREMENT columns, on the state of m before
// the entry: by the key of each counter, the values of the column in the
// rows that the entry writes or deletes and that the state does not have,
// in their order. A counter gives its numbers in order, so the order of the
// numbers is the order of the inserts. The value of a row that the entry
// deletes comes from its key, so it is known for a column of the primary
// key.
func recordNumbers(m *txModel, ch *entryChanges) (map[string][]Value, error) {
	out := map[string][]Value{}
	add := func(t *catalog.Table, row []Value) error {
		for i, c := range t.Columns {
			if !c.AutoIncrement || row[i].isNull() {
				continue
			}
			tn, _ := rowTenant(t, row)
			key, err := counterKey(t, i, tn)
			if err != nil {
				return err
			}
			out[key] = append(out[key], row[i])
		}
		return nil
	}
	for key, r := range ch.stored {
		t := ch.rowTables[key]
		if _, old := m.rows[t.ID][key]; old || !slices.ContainsFunc(t.Columns, func(c catalog.Column) bool { return c.AutoIncrement }) {
			continue
		}
		if err := add(t, r.values); err != nil {
			return nil, err
		}
	}
	for key := range ch.deletedRows {
		id, err := rowTable([]byte(key))
		if err != nil {
			return nil, err
		}
		t := m.tables[id]
		if t == nil || !slices.ContainsFunc(t.Columns, func(c catalog.Column) bool { return c.AutoIncrement }) {
			continue
		}
		if _, old := m.rows[t.ID][key]; old {
			continue
		}
		row, err := keyRow(t, []byte(key))
		if err != nil {
			return nil, err
		}
		if err := add(t, row); err != nil {
			return nil, err
		}
	}
	for key, ns := range out {
		slices.SortFunc(ns, func(a, b Value) int {
			c, _ := compareValues(a, b)
			return c
		})
		out[key] = ns
	}
	return out, nil
}

// keyRow returns a row of t with the values of the key of the row whose key
// is key, and NULL in the other columns.
func keyRow(t *catalog.Table, key []byte) ([]Value, error) {
	k := *t
	k.Columns = nil
	var at []int
	for i, c := range t.Columns {
		if t.HasTenant() && c.ID == t.TenantColumn || slices.Contains(t.PrimaryKey.Columns, c.ID) {
			k.Columns = append(k.Columns, c)
			at = append(at, i)
		}
	}
	r, err := decodeRow(&k, key, nil)
	if err != nil {
		return nil, err
	}
	row := make([]Value, len(t.Columns))
	for i := range row {
		row[i] = NullValue()
	}
	for j, i := range at {
		row[i] = r.values[j]
	}
	return row, nil
}

// applyRules runs the rules of the table t at the end of a statement of the
// batch that made the changes changes, after the batch wrote them: the
// unique constraints and the links of the rows that the statement wrote, the
// links that name the rows that it deleted, and the entries of the changed
// rows. It returns the reasons of the errors that the statement fails with,
// or 0.
func (b *batchRun) applyRules(t *catalog.Table, changes []rowChange) (failures, error) {
	r, err := b.m.rulesOf(t)
	if err != nil {
		return 0, err
	}
	var fails failures
	if len(r.uniques) > 0 {
		f, err := b.uniqueFails(t, r)
		if err != nil {
			return 0, err
		}
		fails |= f
	}
	for _, ch := range changes {
		if ch.new != nil {
			for _, lr := range r.links {
				anyNull := false
				unchanged := ch.old != nil
				for _, pos := range lr.pos {
					v := ch.new[pos]
					if v.isNull() {
						anyNull = true
						break
					}
					if unchanged && !sameValue(ch.old[pos], v) {
						unchanged = false
					}
				}
				if anyNull || unchanged {
					continue
				}
				found, err := b.named(t, lr, ch.new)
				if err != nil {
					return 0, err
				}
				if !found {
					fails |= failReference
				}
			}
		}
		if ch.new == nil {
			f, err := b.dependents(t, ch.old)
			if err != nil {
				return 0, err
			}
			fails |= f
		} else if ch.old != nil {
			oldKey, err := rowKey(t, ch.old)
			if err != nil {
				return 0, err
			}
			newKey, err := rowKey(t, ch.new)
			if err != nil {
				return 0, err
			}
			if oldKey != newKey && !b.exists(t, oldKey) {
				f, err := b.dependents(t, ch.old)
				if err != nil {
					return 0, err
				}
				fails |= f
			}
		}
	}
	if r.entries {
		if err := b.writeEntries(t, changes); err != nil {
			return 0, err
		}
	}
	return fails, nil
}

// uniqueFails returns failUnique when two rows of t of one tenant have the
// same values of a unique constraint of r, none of them NULL, on the state
// of the batch.
func (b *batchRun) uniqueFails(t *catalog.Table, r *tableRules) (failures, error) {
	rows := b.rows(t)
	for _, pos := range r.uniques {
		seen := map[string]bool{}
		for _, kr := range rows {
			vs := make([]Value, 0, len(pos)+1)
			tn, _ := rowTenant(t, kr.row)
			vs = append(vs, StringValue(tn))
			null := false
			for _, i := range pos {
				null = null || kr.row[i].isNull()
				vs = append(vs, kr.row[i])
			}
			if null {
				continue
			}
			text := rowText(vs)
			if seen[text] {
				return failUnique, nil
			}
			seen[text] = true
		}
	}
	return 0, nil
}

// targetOf returns the target of the link lr on the state of the batch.
func (b *batchRun) targetOf(lnk catalog.Link) (*catalog.Table, error) {
	name := strings.TrimPrefix(lnk.TargetName, catalog.PublicName+".")
	return b.table(name)
}

// named reports whether the link lr of the row row of t names a row of
// its target, in the tenant of the row, on the state of the batch.
func (b *batchRun) named(t *catalog.Table, lr linkRule, row []Value) (bool, error) {
	target, err := b.targetOf(lr.link)
	if err != nil {
		return false, err
	}
	tn, _ := rowTenant(t, row)
	vals := make([]Value, len(lr.pos))
	for i, pos := range lr.pos {
		vals[i] = row[pos]
	}
	key, err := refKey(target, tn, vals)
	if err != nil {
		return false, err
	}
	return b.exists(target, key), nil
}

// refKey returns the text of the key, as rowKey returns it, of the row of
// target that the values vs of a link name in the tenant tn.
func refKey(target *catalog.Table, tn string, vs []Value) (string, error) {
	if len(target.PrimaryKey.Columns) != len(vs) {
		return "", fmt.Errorf("the target %d of a link has a primary key of %d columns, got %d", target.ID, len(target.PrimaryKey.Columns), len(vs))
	}
	key := make([]Value, 0, len(vs)+1)
	if target.HasTenant() {
		pos, ok := target.ColumnIndex(target.TenantColumn)
		if !ok {
			return "", fmt.Errorf("the tenant column of the table %d is no column of the table", target.ID)
		}
		tv, err := tenantValue(target.Columns[pos], tn)
		if err != nil {
			return "", err
		}
		key = append(key, tv)
	}
	for _, v := range vs {
		v.tenant = ""
		key = append(key, v)
	}
	text, err := json.Marshal(key)
	return string(text), err
}

// dependents returns failDependents when a link with ENFORCED of a table of
// the state of the batch names the row old of t, which a statement deleted,
// in the tenant of the row.
func (b *batchRun) dependents(t *catalog.Table, old []Value) (failures, error) {
	key, err := rowKey(t, old)
	if err != nil {
		return 0, err
	}
	tn, _ := rowTenant(t, old)
	for _, id := range slices.Sorted(maps.Keys(b.m.tables)) {
		child := b.m.tables[id]
		if b.dropped(child) {
			continue
		}
		for _, lnk := range child.Links {
			if lnk.TargetTable != t.ID || !lnk.Enforced {
				continue
			}
			positions := make([]int, len(lnk.Columns))
			ok := true
			for i, colID := range lnk.Columns {
				p, found := child.ColumnIndex(colID)
				if !found {
					ok = false
					break
				}
				positions[i] = p
			}
			if !ok {
				continue
			}
			for _, kr := range b.rowsOf(child, "") {
				vals := make([]Value, len(positions))
				anyNull := false
				for i, p := range positions {
					if kr.row[p].isNull() {
						anyNull = true
						break
					}
					vals[i] = kr.row[p]
				}
				if anyNull {
					continue
				}
				ctn, _ := rowTenant(child, kr.row)
				if t.HasTenant() && ctn != tn {
					continue
				}
				named, err := refKey(t, ctn, vals)
				if err != nil {
					return 0, err
				}
				if named == key {
					return failDependents, nil
				}
			}
		}
	}
	return 0, nil
}

// dropped reports whether a statement of the batch dropped the table t.
func (b *batchRun) dropped(t *catalog.Table) bool {
	for name, nt := range b.names {
		if nt == nil && b.m.names[name] == t.ID {
			return true
		}
	}
	return false
}

// writeEntries notes the writes of unique entries, 0x01 reverse bitmap
// entries, row_id_map entries, and 0x00 forward bitmap deltas for changes of
// rows of t.
func (b *batchRun) writeEntries(t *catalog.Table, changes []rowChange) error {
	hasRowIDs := catalog.HasRowIDs(t)
	tbl := access.Table{Def: t}
	// Pre-resolve old row IDs before updating b.rowIDs so multi-row PK swaps
	// read each row's pre-statement row ID.
	type preparedEntry struct {
		oldTyped, newTyped   []types.Value
		oldRawKey, newRawKey []byte
		oldRowID             uint64
		sameTen              bool
	}
	// A table with row IDs and no other entry needs only the key of a row,
	// and no value of its other columns.
	typed := catalog.HasBitmapIndexes(t) || len(t.Uniques) > 0
	encode := func(row []Value) ([]types.Value, []byte, error) {
		if !typed {
			key, err := rowRawKey(t, row)
			return nil, key, err
		}
		values, err := typedRow(t, row)
		if err != nil {
			return nil, nil, err
		}
		key, _, err := tbl.EncodeRow(values)
		return values, key, err
	}
	preps := make([]preparedEntry, len(changes))
	for i, ch := range changes {
		var pe preparedEntry
		var err error
		if ch.old != nil {
			if pe.oldTyped, pe.oldRawKey, err = encode(ch.old); err != nil {
				return err
			}
			if hasRowIDs {
				if id, ok := b.rowIDs[string(pe.oldRawKey)]; ok {
					pe.oldRowID = id
				} else if sr, ok := b.m.rows[t.ID][string(pe.oldRawKey)]; ok {
					pe.oldRowID = sr.rowID
				}
			}
		}
		if ch.new != nil {
			if pe.newTyped, pe.newRawKey, err = encode(ch.new); err != nil {
				return err
			}
		}
		pe.sameTen = ch.old != nil && ch.new != nil
		if pe.sameTen && t.HasTenant() {
			_, oldKt, _, oerr := keyspace.DecodeTableRowPrefix(pe.oldRawKey, t.TenantTypeID())
			_, newKt, _, nerr := keyspace.DecodeTableRowPrefix(pe.newRawKey, t.TenantTypeID())
			if oerr != nil || nerr != nil {
				return errors.Join(oerr, nerr)
			}
			pe.sameTen = oldKt == newKt
		}
		preps[i] = pe
	}
	if hasRowIDs {
		for i, ch := range changes {
			pe := preps[i]
			if ch.old != nil && (ch.new == nil || !bytes.Equal(pe.oldRawKey, pe.newRawKey)) {
				delete(b.rowIDs, string(pe.oldRawKey))
				delete(b.expectedRowIDs, string(pe.oldRawKey))
			}
		}
	}
	for i, ch := range changes {
		pe := preps[i]
		oldTyped, newTyped := pe.oldTyped, pe.newTyped
		oldRawKey, newRawKey := pe.oldRawKey, pe.newRawKey
		oldU, err := uniqueKeySet(t, oldTyped)
		if err != nil {
			return err
		}
		nextU, err := uniqueKeySet(t, newTyped)
		if err != nil {
			return err
		}
		for k := range oldU {
			if !nextU[k] {
				b.entries[k] = false
			}
		}
		for k := range nextU {
			if !oldU[k] {
				b.entries[k] = true
			}
		}
		if !hasRowIDs {
			continue
		}
		oldRowID := pe.oldRowID
		sameTen := pe.sameTen
		var newRowID uint64
		var isTransient bool
		if ch.new != nil {
			if sameTen {
				newRowID = oldRowID
				if newRowID != 0 {
					b.expectedRowIDs[string(newRawKey)] = newRowID
				}
			} else {
				_, kt, _, kerr := keyspace.DecodeTableRowPrefix(newRawKey, t.TenantTypeID())
				if kerr == nil {
					if ctrKey, cerr := keyspace.RowIdCounterKey(uint64(t.ID), kt); cerr == nil {
						b.rowIDCounters[string(ctrKey)] = true
					}
				}
				newRowID, isTransient = b.takeNewRowID(t, newRawKey)
			}
			if newRowID != 0 {
				b.rowIDs[string(newRawKey)] = newRowID
			}
		}
		if ch.old != nil && ch.new == nil && oldRowID != 0 {
			if _, existed := b.m.rows[t.ID][string(oldRawKey)]; !existed {
				isTransient = true
			}
		}
		var oldBE, newBE access.BitmapRowEntries
		if ch.old != nil && oldRowID != 0 {
			oldBE, err = rowIDEntries(tbl, oldTyped, oldRawKey, oldRowID)
			if err != nil {
				return err
			}
		}
		if ch.new != nil && newRowID != 0 {
			newBE, err = rowIDEntries(tbl, newTyped, newRawKey, newRowID)
			if err != nil {
				return err
			}
		}
		// row_id_map
		if ch.old != nil && oldRowID != 0 && (ch.new == nil || !sameTen) {
			k := string(oldBE.RowIDMapKey)
			b.entries[k] = false
			delete(b.rowIDMapValues, k)
		}
		if ch.new != nil && newRowID != 0 && (ch.old == nil || !sameTen || !bytes.Equal(oldRawKey, newRawKey)) {
			k := string(newBE.RowIDMapKey)
			b.entries[k] = true
			b.rowIDMapValues[k] = newBE.PKBytes
		}
		// 0x01 reverse entries
		if ch.old != nil && oldRowID != 0 && (ch.new == nil || !sameTen) {
			for _, rv := range oldBE.Reverse {
				k := string(rv.Key)
				b.entries[k] = false
				delete(b.revValues, k)
			}
		}
		if ch.new != nil && newRowID != 0 && (ch.old == nil || !sameTen) {
			for _, rv := range newBE.Reverse {
				k := string(rv.Key)
				b.entries[k] = true
				b.revValues[k] = rv.Value
			}
		}
		if sameTen && oldRowID != 0 && newRowID != 0 {
			for j := range oldBE.Reverse {
				if !bytes.Equal(oldBE.Reverse[j].Value, newBE.Reverse[j].Value) {
					k := string(newBE.Reverse[j].Key)
					b.entries[k] = true
					b.revValues[k] = newBE.Reverse[j].Value
				}
			}
		}
		// 0x00 forward bitmap deltas
		if ch.old != nil && oldRowID != 0 && (ch.new == nil || !sameTen) {
			off := keyspace.BitmapChunkOffset(oldRowID)
			for _, fk := range oldBE.ForwardKeys {
				b.editBitmap(string(fk), off, false, isTransient)
			}
		}
		if ch.new != nil && newRowID != 0 && (ch.old == nil || !sameTen) {
			off := keyspace.BitmapChunkOffset(newRowID)
			for _, fk := range newBE.ForwardKeys {
				b.editBitmap(string(fk), off, true, isTransient)
			}
		}
		if sameTen && oldRowID != 0 && newRowID != 0 {
			off := keyspace.BitmapChunkOffset(oldRowID)
			oldFwd := map[string]bool{}
			for _, fk := range oldBE.ForwardKeys {
				oldFwd[string(fk)] = true
			}
			newFwd := map[string]bool{}
			for _, fk := range newBE.ForwardKeys {
				newFwd[string(fk)] = true
			}
			for k := range oldFwd {
				if !newFwd[k] {
					b.editBitmap(k, off, false, isTransient)
				}
			}
			for k := range newFwd {
				if !oldFwd[k] {
					b.editBitmap(k, off, true, isTransient)
				}
			}
		}
	}
	return nil
}

// takeNewRowID returns the next newly allocated row ID in ascending order for
// table t and the tenant of rawRowKey (discovered from newly created rows in
// b.ch.stored and deleted transient row_id_map entries in b.ch.entries). It
// also reports whether that row ID was deleted before commit (transient).
func (b *batchRun) takeNewRowID(t *catalog.Table, rawRowKey []byte) (uint64, bool) {
	if !b.newRowIDsInit[t.ID] {
		b.newRowIDsInit[t.ID] = true
		type tenantRowID struct {
			tenant string
			rowID  uint64
		}
		preExisting := map[tenantRowID]bool{}
		for rawKey, sr := range b.m.rows[t.ID] {
			if sr.rowID == 0 {
				continue
			}
			if slices.ContainsFunc(b.ch.ranges, func(dr logentry.TableDeleteRange) bool {
				return (keyspace.Span{Start: dr.Lower, End: dr.Upper}).Contains([]byte(rawKey))
			}) {
				continue
			}
			_, kt, _, err := keyspace.DecodeTableRowPrefix([]byte(rawKey), t.TenantTypeID())
			if err != nil {
				continue
			}
			tnID, _ := kt.ID()
			preExisting[tenantRowID{tenant: tnID, rowID: sr.rowID}] = true
		}
		seen := map[tenantRowID]bool{}
		for rawKey, sr := range b.ch.stored {
			if sr.rowID == 0 || b.ch.rowTables[rawKey] != t {
				continue
			}
			_, kt, _, err := keyspace.DecodeTableRowPrefix([]byte(rawKey), t.TenantTypeID())
			if err != nil {
				continue
			}
			tnID, _ := kt.ID()
			tr := tenantRowID{tenant: tnID, rowID: sr.rowID}
			if preExisting[tr] || seen[tr] {
				continue
			}
			seen[tr] = true
			tk := transientKey{table: t.ID, tenant: tnID}
			b.newRowIDs[tk] = append(b.newRowIDs[tk], sr.rowID)
		}
		for k, written := range b.ch.entries {
			if written || !bytes.HasPrefix([]byte(k), keys.RowIdMap.Tag()) {
				continue
			}
			tid, kt, rid, err := keyspace.DecodeRowIdMapKey([]byte(k), t.TenantTypeID())
			if err != nil || catalog.ObjectID(tid) != t.ID || rid == 0 {
				continue
			}
			tnID, _ := kt.ID()
			tr := tenantRowID{tenant: tnID, rowID: rid}
			if preExisting[tr] || seen[tr] {
				continue
			}
			seen[tr] = true
			tk := transientKey{table: t.ID, tenant: tnID}
			b.newRowIDs[tk] = append(b.newRowIDs[tk], rid)
		}
		for tk := range b.newRowIDs {
			slices.Sort(b.newRowIDs[tk])
		}
	}
	_, kt, _, err := keyspace.DecodeTableRowPrefix(rawRowKey, t.TenantTypeID())
	if err != nil {
		return 0, false
	}
	tnID, _ := kt.ID()
	tk := transientKey{table: t.ID, tenant: tnID}
	ids := b.newRowIDs[tk]
	if len(ids) == 0 {
		return 0, false
	}
	rid := ids[0]
	b.newRowIDs[tk] = ids[1:]
	mapKey, merr := keyspace.RowIdMapKey(uint64(t.ID), kt, rid)
	var isTransient bool
	if merr == nil {
		written, ok := b.ch.entries[string(mapKey)]
		isTransient = ok && !written
	}
	return rid, isTransient
}

// uniqueKeySet returns the unique entry keys of the row typed of t, or none
// for a nil row.
func uniqueKeySet(t *catalog.Table, typed []types.Value) (map[string]bool, error) {
	out := map[string]bool{}
	if typed == nil {
		return out, nil
	}
	ks, err := access.Table{Def: t}.UniqueKeys(typed)
	if err != nil {
		return nil, fmt.Errorf("the unique entries of a row of the table %d: %w", t.ID, err)
	}
	for _, k := range ks {
		out[string(k)] = true
	}
	return out, nil
}

// rowIDEntries returns the row ID entries of the row of tbl with the key
// rawKey, the row ID rowID, and the values typed: with the entries of its
// bitmap indexes when the table has them, and otherwise its row ID map
// entry alone, which the key gives.
func rowIDEntries(tbl access.Table, typed []types.Value, rawKey []byte, rowID uint64) (access.BitmapRowEntries, error) {
	if catalog.HasBitmapIndexes(tbl.Def) {
		return tbl.BitmapRowEntries(typed, rowID)
	}
	_, kt, pk, err := keyspace.DecodeTableRowPrefix(rawKey, tbl.Def.TenantTypeID())
	if err != nil {
		return access.BitmapRowEntries{}, err
	}
	mapKey, err := keyspace.RowIdMapKey(uint64(tbl.Def.ID), kt, rowID)
	if err != nil {
		return access.BitmapRowEntries{}, err
	}
	return access.BitmapRowEntries{RowIDMapKey: mapKey, PKBytes: pk}, nil
}

// rowRawKey returns the key of the row row of t in the state, from the
// values of its primary key and of its tenant column alone.
func rowRawKey(t *catalog.Table, row []Value) ([]byte, error) {
	typedAt := func(id catalog.ColumnID) (types.Value, error) {
		pos, ok := t.ColumnIndex(id)
		if !ok {
			return types.Value{}, fmt.Errorf("the key of the table %d has the column ID %d, which the table does not have", t.ID, id)
		}
		v, err := typedValue(row[pos], t.Columns[pos].Type.ValueType())
		if err != nil {
			return types.Value{}, fmt.Errorf("the column %s of a row of the table %d: %w", t.Columns[pos].Name, t.ID, err)
		}
		return v, nil
	}
	ten := tenant.Key{}
	if t.HasTenant() {
		v, err := typedAt(t.TenantColumn)
		if err != nil {
			return nil, err
		}
		if ten, err = tenant.Of(t.TenantTypeID(), v, "the tenant column"); err != nil {
			return nil, err
		}
	}
	pk := make([]types.Value, len(t.PrimaryKey.Columns))
	for i, id := range t.PrimaryKey.Columns {
		v, err := typedAt(id)
		if err != nil {
			return nil, err
		}
		pk[i] = v
	}
	return access.Table{Def: t, Tenant: ten}.RowKey(pk)
}

// typedRow returns the row row of t as the values of the types of its
// columns.
func typedRow(t *catalog.Table, row []Value) ([]types.Value, error) {
	out := make([]types.Value, len(row))
	for i, v := range row {
		tv, err := typedValue(v, t.Columns[i].Type.ValueType())
		if err != nil {
			return nil, fmt.Errorf("the column %s of a row of the table %d: %w", t.Columns[i].Name, t.ID, err)
		}
		out[i] = tv
	}
	return out, nil
}

// typedValue returns v as a value of the type t. It takes the kinds of the
// columns of the tables with entries of the load, and the scalar kinds of
// the columns of a primary key.
func typedValue(v Value, t types.Type) (types.Value, error) {
	if v.isNull() {
		return types.Null(), nil
	}
	//exhaustive:ignore
	switch v.kind() {
	case types.Bool:
		return types.BoolValue(*v.Bool), nil
	case types.Int64:
		return types.Int64Value(*v.Int64), nil
	case types.Uint64:
		return types.Uint64Value(*v.Uint64), nil
	case types.Float64:
		return types.Float64Value(*v.Float64), nil
	case types.Decimal:
		d, err := decimal.Parse(*v.Decimal)
		if err != nil {
			return types.Value{}, err
		}
		return types.DecimalValue(d), nil
	case types.Bytes:
		b, err := hex.DecodeString(*v.Bytes)
		if err != nil {
			return types.Value{}, fmt.Errorf("a BYTES is not in hexadecimal: %w", err)
		}
		return types.BytesValue(string(b)), nil
	case types.Timestamp:
		ts, err := timeval.ParseTimestamp(*v.Timestamp)
		if err != nil {
			return types.Value{}, err
		}
		return types.TimestampValue(ts), nil
	case types.Date:
		d, err := timeval.ParseDate(*v.Date)
		if err != nil {
			return types.Value{}, err
		}
		return types.DateValue(d), nil
	case types.Interval:
		iv, err := timeval.ParseInterval(*v.Interval)
		if err != nil {
			return types.Value{}, err
		}
		return types.IntervalValue(iv), nil
	case types.String:
		return types.StringValue(*v.String), nil
	case types.UUID:
		u, err := uuidvalue.Parse(*v.UUID)
		if err != nil {
			return types.Value{}, err
		}
		return types.UUIDValue(u), nil
	case types.Array:
		elems := make([]types.Value, len(*v.Array))
		elemType := t.Elem().ValueType()
		for i, e := range *v.Array {
			tv, err := typedValue(e, elemType)
			if err != nil {
				return types.Value{}, err
			}
			elems[i] = tv
		}
		return types.ArrayValue(elems), nil
	}
	return types.Value{}, notRunForm("a value of the kind %s in a table with entries", v.kind())
}

// selfLinked reports whether the rows rows of t have a row and a row whose
// link with ENFORCED names it, in the tenant of the row.
func selfLinked(t *catalog.Table, rows [][]Value) bool {
	keys := map[string]bool{}
	for _, row := range rows {
		if key, err := rowKey(t, row); err == nil {
			keys[key] = true
		}
	}
	for _, row := range rows {
		tn, _ := rowTenant(t, row)
		for _, lnk := range t.Links {
			if lnk.TargetTable != t.ID || !lnk.Enforced {
				continue
			}
			vals := make([]Value, len(lnk.Columns))
			anyNull := false
			missing := false
			for i, colID := range lnk.Columns {
				pos, ok := t.ColumnIndex(colID)
				if !ok {
					missing = true
					break
				}
				if row[pos].isNull() {
					anyNull = true
					break
				}
				vals[i] = row[pos]
			}
			if anyNull || missing {
				continue
			}
			if key, err := refKey(t, tn, vals); err == nil && keys[key] {
				if own, _ := rowKey(t, row); own != key {
					return true
				}
			}
		}
	}
	return false
}

// equalNumbers reports whether a row of a table with a tenant column that
// the numbers of the committed entry, by the keys of their counters, gave
// has the key of a row of another tenant on the state of m after the entry.
func equalNumbers(m *txModel, numbers map[string][]Value) bool {
	for _, t := range m.tables {
		pk := t.PrimaryKey.Columns
		if !t.HasTenant() || len(pk) != 1 {
			continue
		}
		pos, ok := t.ColumnIndex(pk[0])
		if !ok || !t.Columns[pos].AutoIncrement {
			continue
		}
		tenants := map[string]map[string]bool{}
		for _, r := range m.rows[t.ID] {
			tn, _ := rowTenant(t, r.values)
			text := rowText([]Value{r.values[pos]})
			if tenants[text] == nil {
				tenants[text] = map[string]bool{}
			}
			tenants[text][tn] = true
		}
		for _, tn := range m.tenantsOf(t) {
			key, err := counterKey(t, pos, tn)
			if err != nil {
				continue
			}
			for _, n := range numbers[key] {
				if len(tenants[rowText([]Value{n})]) > 1 {
					return true
				}
			}
		}
	}
	return false
}

// tenantsOf returns the tenants of the rows of t on the state of m.
func (m *txModel) tenantsOf(t *catalog.Table) []string {
	set := map[string]bool{}
	for _, r := range m.rows[t.ID] {
		tn, _ := rowTenant(t, r.values)
		set[tn] = true
	}
	return slices.Sorted(maps.Keys(set))
}
