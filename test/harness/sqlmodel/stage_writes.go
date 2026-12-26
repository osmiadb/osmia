package sqlmodel

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type colVolatile struct {
	t        *catalog.Table
	pos      int
	row      []Value
	fn       func(t *catalog.Table, pos int, row []Value, kind types.Kind) (Value, bool)
	fallback Volatile
}

func (v colVolatile) Next(kind types.Kind) Value {
	if v.fn != nil {
		if got, ok := v.fn(v.t, v.pos, v.row, kind); ok {
			return got
		}
	}
	if v.fallback != nil {
		return v.fallback.Next(kind)
	}
	return AnyVolatile{}.Next(kind)
}

func (tx *Tx) isMissing(id catalog.ObjectID, key string, colID catalog.ColumnID) bool {
	return tx.opts.MissingColumn != nil && tx.opts.MissingColumn(id, key, colID)
}

func (tx *Tx) fillWriteOnlyDefaults(b *Bound, w *writeBind, oldKey string, row []Value) (filled bool, fails Failures, failed bool, err error) {
	t := w.def
	for _, pos := range slices.Sorted(maps.Keys(w.rules.defaults)) {
		c := t.Columns[pos]
		if c.Stage != catalog.StageWriteOnly || !tx.isMissing(t.ID, oldKey, c.ID) {
			continue
		}
		ev := evaluator{b: b, ids: colVolatile{t: t, pos: pos, row: row, fn: tx.opts.DefaultVolatile, fallback: tx.opts.Volatile}}
		var o outcome
		o, err = ev.eval(w.rules.defaults[pos], c.Type)
		if err != nil {
			return false, 0, false, err
		}
		fails |= o.fails
		if !o.ok {
			failed = true
			continue
		}
		v, serr := StoreValue(o.v, c.Type)
		if se, ok := errors.AsType[*storeError](serr); ok {
			fails |= se.fail
			failed = true
			continue
		}
		if serr != nil {
			return false, 0, false, fmt.Errorf("the column %s: %w", c.Name, serr)
		}
		row[pos] = v
		filled = true
	}
	return filled, fails, failed, nil
}

func (tx *Tx) hasMissingWriteOnlyGen(t *catalog.Table, oldKey string) bool {
	return slices.ContainsFunc(t.Columns, func(c catalog.Column) bool {
		return c.Stage == catalog.StageWriteOnly && c.Generated != nil && tx.isMissing(t.ID, oldKey, c.ID)
	})
}

func samePublicStoredValues(a, b []Value, cols []catalog.Column) bool {
	for i, c := range cols {
		if c.Stage != catalog.StagePublic {
			continue
		}
		if !SameStoredValues(a[i:i+1], b[i:i+1]) {
			return false
		}
	}
	return true
}

// update runs the UPDATE s. A column of SET that the table does not have
// fails the binding of the UPDATE, also when no row passes WHERE, as on the
// server.
func (tx *Tx) update(qr *queryRun, s *syntax.Update) (*Result, error) {
	w := qr.b.write
	t := w.def
	all, err := tx.view(t, tx.tenant)
	if err != nil {
		return nil, err
	}
	ev := qr.ev
	rows, fails, failed, err := tx.written(qr, t, s.Where, all)
	if err != nil {
		return nil, err
	}
	what := "the UPDATE of the table " + w.name
	if len(s.Set) == 0 {
		// Every item of SET was OPTIONAL, and the request left each out:
		// the UPDATE reads its rows, and writes nothing.
		if failed {
			return nil, &FailError{Fails: fails, What: what}
		}
		tx.fails |= fails
		matched := make([][]Value, len(rows))
		for k, r := range rows {
			matched[k] = r.Values
		}
		res, err := tx.returning(qr, matched)
		if err != nil {
			return nil, err
		}
		res.MatchedCount = opt.Some(uint64(len(rows)))
		res.ChangedCount = opt.Some[uint64](0)
		return res, nil
	}
	var next [][]Value
	var filledWOs []bool
	var missingGens []bool
	for _, r := range rows {
		row := slices.Clone(r.Values)
		ev.frame = (*frame)(nil).one(t, r.Values)
		rowFailed := false
		for k, a := range s.Set {
			i := w.set[k]
			o, err := ev.eval(a.Value, t.Columns[i].Type)
			if err != nil {
				return nil, err
			}
			fails |= o.fails
			if !o.ok {
				rowFailed = true
				continue
			}
			v, err := StoreValue(o.v, t.Columns[i].Type)
			if se, ok := errors.AsType[*storeError](err); ok {
				fails, rowFailed = fails|se.fail, true
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("the column %s: %w", t.Columns[i].Name, err)
			}
			row[i] = v
		}
		filledWO := false
		if !rowFailed {
			var df Failures
			var dfailed bool
			filledWO, df, dfailed, err = tx.fillWriteOnlyDefaults(qr.b, w, r.Key, row)
			if err != nil {
				return nil, err
			}
			fails |= df
			rowFailed = dfailed
		}
		if !rowFailed {
			f, ruleFailed, err := w.rules.complete(qr.b, row)
			if err != nil {
				return nil, err
			}
			fails, rowFailed = fails|f, ruleFailed
		}
		if !rowFailed {
			hf, hfailed, err := tx.validateDeleteHooks(qr.b, t, row)
			if err != nil {
				return nil, err
			}
			fails, rowFailed = fails|hf, hfailed
		}
		failed = failed || rowFailed
		next = append(next, row)
		filledWOs = append(filledWOs, filledWO)
		missingGens = append(missingGens, tx.hasMissingWriteOnlyGen(t, r.Key))
	}
	if failed {
		return nil, &FailError{Fails: fails, What: what}
	}
	tx.fails |= fails
	newKeys := make([]string, len(next))
	for k, row := range next {
		if newKeys[k], err = RowKey(t, row); err != nil {
			return nil, err
		}
	}
	// Remove the old keys that move first, so that rows can swap or shift
	// their primary keys.
	for k, key := range newKeys {
		if key != rows[k].Key {
			tx.put(rowRef{table: t.ID, key: rows[k].Key}, write{def: t, row: rows[k].Values, deleted: true})
		}
	}
	var changes []rowChange
	var returned [][]Value
	var publicChangedCount uint64
	stmtFloors := map[Counter]uint64{}
	for k, row := range next {
		key := newKeys[k]
		publicChanged := key != rows[k].Key || !samePublicStoredValues(rows[k].Values, row, t.Columns)
		if !publicChanged && !filledWOs[k] && !missingGens[k] && SameStoredValues(rows[k].Values, row) {
			returned = append(returned, rows[k].Values)
			continue
		}
		if key != rows[k].Key {
			taken, err := tx.exists(t, key)
			if err != nil {
				return nil, err
			}
			if taken {
				return nil, &FailError{Fails: FailUnique | tx.fails, What: what}
			}
		}
		tx.put(rowRef{table: t.ID, key: key}, write{def: t, row: row})
		changes = append(changes, rowChange{old: rows[k].Values, new: row})
		if publicChanged {
			publicChangedCount++
			returned = append(returned, row)
			for _, pos := range w.rules.auto {
				if slices.Contains(w.set, pos) {
					raiseFloor(tx.layout, stmtFloors, t, pos, row)
				}
			}
		} else {
			returned = append(returned, rows[k].Values)
		}
	}
	if len(changes) > 0 {
		f, err := tx.applyRules(qr.b, w.rules, changes)
		if err != nil {
			return nil, err
		}
		if f != 0 {
			return nil, &FailError{Fails: f | tx.fails, What: what}
		}
		mergeFloors(tx.floors, stmtFloors)
	}
	res, err := tx.returning(qr, returned)
	if err != nil {
		return nil, err
	}
	res.MatchedCount = opt.Some(uint64(len(rows)))
	res.ChangedCount = opt.Some(publicChangedCount)
	return res, nil
}
