package sqlmodel

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// A link names a key of its target: the primary key, or a UNIQUE constraint
// (catalog.Link.TargetUnique). The model names the row that a link names by
// a text, which LinkKey gives for the values of the link and OwnedKey for a
// row of the target: the text of the key of the row (RefKey, RowKey) for the
// primary key, and the text of the values of the constraint, after the
// tenant of the row, for a UNIQUE constraint. A row whose values of the
// constraint hold a NULL is the target of no link.

// LinkKey returns the text that names the row of target that the values vals
// of a link with the TargetUnique unique name, in the tenant tn.
func LinkKey(target *catalog.Table, unique catalog.ConstraintID, tn string, vals []Value) (string, error) {
	if unique == 0 {
		return RefKey(target, tn, vals)
	}
	key := make([]Value, 0, len(vals)+1)
	if target.HasTenant() {
		pos, ok := target.ColumnIndex(target.TenantColumn)
		if !ok {
			return "", fmt.Errorf("the tenant column of the table %d is no column of the table", target.ID)
		}
		tv, err := TenantValue(target.Columns[pos], tn)
		if err != nil {
			return "", err
		}
		key = append(key, tv)
	}
	key = append(key, vals...)
	text, err := json.Marshal(key)
	return "unique " + strconv.FormatUint(uint64(unique), 10) + " " + string(text), err
}

// OwnedKey returns the LinkKey of the row row of t for a link with the
// TargetUnique unique, and false when the values of that key in the row hold
// a NULL.
func OwnedKey(t *catalog.Table, unique catalog.ConstraintID, row []Value) (string, bool, error) {
	return DefaultTenantLayout().OwnedKey(t, unique, row)
}

// OwnedKey returns the LinkKey of the row row of t under l for a link with
// the TargetUnique unique, and false when the values of that key hold a NULL.
func (l TenantLayout) OwnedKey(t *catalog.Table, unique catalog.ConstraintID, row []Value) (string, bool, error) {
	if unique == 0 {
		key, err := RowKey(t, row)
		return key, true, err
	}
	pos, ok := t.KeyPositions(unique)
	if !ok {
		return "", false, fmt.Errorf("the table %d has no unique constraint %d", t.ID, unique)
	}
	posInts := make([]int, len(pos))
	for i, p := range pos {
		posInts[i] = int(p)
	}
	vals := linkVals(row, posInts)
	if slices.ContainsFunc(vals, func(v Value) bool { return v.IsNull() }) {
		return "", false, nil
	}
	tn, _ := l.RowTenant(t, row)
	key, err := LinkKey(t, unique, tn, vals)
	return key, true, err
}

// rowOfLink returns the row of d, the rows of a table, that the text key of
// a link with the TargetUnique unique names.
func (d *tableData) rowOfLink(unique catalog.ConstraintID, key string) ([]Value, bool, error) {
	if unique == 0 {
		row, ok := d.rowOf(key)
		return row, ok, nil
	}
	for _, r := range d.rows {
		k, ok, err := d.layout.OwnedKey(d.t, unique, r.Values)
		if err != nil {
			return nil, false, err
		}
		if ok && k == key {
			return r.Values, true, nil
		}
	}
	return nil, false, nil
}

// owned reports whether a row of t on the state of tx has the text key of a
// link with the TargetUnique unique.
func (tx *Tx) owned(t *catalog.Table, unique catalog.ConstraintID, key string) (bool, error) {
	if unique == 0 {
		return tx.exists(t, key)
	}
	rows, err := tx.view(t, "")
	if err != nil {
		return false, err
	}
	for _, r := range rows {
		k, ok, err := tx.opts.Layout.OwnedKey(t, unique, r.Values)
		if err != nil {
			return false, err
		}
		if ok && k == key {
			return true, nil
		}
	}
	return false, nil
}

// named reports whether the link lr of the row row of t names a row of its
// target, in the tenant of the row, on the state of tx.
func (tx *Tx) named(t *catalog.Table, lr linkRule, row []Value) (bool, error) {
	target, ok := tx.src.Def(lr.link.TargetTable)
	if !ok {
		return false, fmt.Errorf("%w: the state has no target %d of the link %s", ErrNoTable, lr.link.TargetTable, lr.link.Name)
	}
	tn, _ := tx.opts.Layout.RowTenant(t, row)
	key, err := LinkKey(target, lr.link.TargetUnique, tn, linkVals(row, lr.pos))
	if err != nil {
		return false, err
	}
	return tx.owned(target, lr.link.TargetUnique, key)
}

// namesItself reports whether the link lr of the row row of t names row
// itself under l.
func (l TenantLayout) namesItself(t *catalog.Table, lr linkRule, row []Value) (bool, error) {
	if lr.link.TargetTable != t.ID {
		return false, nil
	}
	tn, _ := l.RowTenant(t, row)
	key, err := LinkKey(t, lr.link.TargetUnique, tn, linkVals(row, lr.pos))
	if err != nil {
		return false, err
	}
	own, ok, err := l.OwnedKey(t, lr.link.TargetUnique, row)
	return ok && own == key, err
}

// dependents returns FailDependents when the change of a row of t from old
// to new takes away a key that a link with ENFORCED of a table of the
// catalog of b names, and a row of that link names it, in the tenant of the
// row, on the state of tx. A change takes away the key of the old row that
// the new row does not have, and that no row of t has at the end of the
// statement. pending is true when tx holds the state before the change, as
// a statement that writes one row at a time checks it: the change is then
// the only one of the key, and the rows of t that point to the key are seen
// after the change.
func (tx *Tx) dependents(b *Bound, t *catalog.Table, old, new []Value, pending bool) (Failures, error) {
	oldRow, err := RowKey(t, old)
	if err != nil {
		return 0, err
	}
	tables := b.cat.Tables()
	for _, id := range slices.Sorted(maps.Keys(tables)) {
		child := tables[id]
		if _, ok := tx.src.Def(id); !ok {
			continue
		}
		for _, lnk := range child.Links {
			if lnk.TargetTable != t.ID || !lnk.Enforced {
				continue
			}
			key, ok, err := tx.opts.Layout.OwnedKey(t, lnk.TargetUnique, old)
			if err != nil {
				return 0, err
			}
			if !ok {
				continue
			}
			if new != nil {
				if kept, ok, err := tx.opts.Layout.OwnedKey(t, lnk.TargetUnique, new); err != nil {
					return 0, err
				} else if ok && kept == key {
					continue
				}
			}
			if !pending {
				still, err := tx.owned(t, lnk.TargetUnique, key)
				if err != nil {
					return 0, err
				}
				if still {
					continue
				}
			}
			pos, err := positions(child, lnk.Columns, "the link "+lnk.Name)
			if err != nil {
				continue
			}
			rows, err := tx.view(child, "")
			if err != nil {
				return 0, err
			}
			for _, kr := range rows {
				values := kr.Values
				if pending && child.ID == t.ID && kr.Key == oldRow {
					if new == nil {
						continue
					}
					values = new
				}
				vals := linkVals(values, pos)
				if slices.ContainsFunc(vals, func(v Value) bool { return v.IsNull() }) {
					continue
				}
				ctn, _ := tx.opts.Layout.RowTenant(child, values)
				named, err := LinkKey(t, lnk.TargetUnique, ctn, vals)
				if err != nil {
					return 0, err
				}
				if named == key {
					return FailDependents, nil
				}
			}
		}
	}
	return 0, nil
}

// linkKeyOf returns the constituent columns cols of the link ld to target in
// the order of the key of target that ld names, and the TargetUnique of that
// key: the primary key without a list of target columns, or with the columns
// of the primary key in any order, and otherwise the UNIQUE constraint with
// the columns of the list.
func linkKeyOf(target *catalog.Table, ld *syntax.LinkDef, cols []catalog.ColumnID) ([]catalog.ColumnID, catalog.ConstraintID, error) {
	if ld.TargetColumns == nil {
		return cols, 0, nil
	}
	named := make([]catalog.ColumnID, len(ld.TargetColumns))
	for i, ident := range ld.TargetColumns {
		pos, ok := target.ColumnIndexByName(ident.Name)
		if !ok {
			return nil, 0, fmt.Errorf("%w %s: the target %d of the link %s", ErrNoColumn, ident.Name, target.ID, ld.Name.Name)
		}
		named[i] = target.Columns[pos].ID
	}
	key, unique := target.PrimaryKey.Columns, catalog.ConstraintID(0)
	if len(named) != len(key) || slices.ContainsFunc(named, func(c catalog.ColumnID) bool { return !slices.Contains(key, c) }) {
		u, ok := target.UniqueOn(named)
		if !ok {
			return nil, 0, NotRunForm("the link %s names no key of its target", ld.Name.Name)
		}
		key, unique = u.Columns, u.ID
	}
	if len(cols) != len(key) {
		return nil, 0, NotRunForm("the link %s has %d columns for a key of %d", ld.Name.Name, len(cols), len(key))
	}
	out := make([]catalog.ColumnID, len(key))
	for i, c := range key {
		out[i] = cols[slices.Index(named, c)]
	}
	return out, unique, nil
}
