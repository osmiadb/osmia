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
	"github.com/osmiadb/osmia/test/harness/history"
)

func bindTableDeleteHooks(cat *Catalog, t *catalog.Table, mode deleteHookMode) (*Bound, []boundDeleteHook, error) {
	if len(t.OnDeleteEmits) == 0 {
		return nil, nil, nil
	}
	bd := newBinder(cat, nil, nil)
	rowScope := &scope{items: []scopeItem{{def: t}}}
	var out []boundDeleteHook
	for _, h := range t.OnDeleteEmits {
		switch h.Stage {
		case catalog.StagePublic:
		case catalog.StageWriteOnly:
			if mode == deleteHookEmitPublic {
				continue
			}
		case catalog.StageDeleteOnly:
			continue
		default:
			return nil, nil, fmt.Errorf("bind ON DELETE hook %q on table %d: unknown stage %s", h.Name, t.ID, h.Stage)
		}
		bh, err := bindDeleteHook(bd, rowScope, h)
		if err != nil {
			return nil, nil, fmt.Errorf("bind ON DELETE hook %q on table %d: %w", h.Name, t.ID, err)
		}
		out = append(out, bh)
	}
	return bd.b, out, nil
}

// validateDeleteHooks evaluates every StagePublic and StageWriteOnly ON DELETE
// EMIT INTO hook of t against row without emitting any event.
func (tx *Tx) validateDeleteHooks(b *Bound, t *catalog.Table, row []Value) (Failures, bool, error) {
	hb, hooks, err := bindTableDeleteHooks(b.cat, t, deleteHookTrial)
	if err != nil || len(hooks) == 0 {
		return 0, false, err
	}
	rk, err := RowKey(t, row)
	if err != nil {
		return 0, false, err
	}
	tn, _ := tx.layout.RowTenant(t, row)
	qr := newQueryRun(hb, tx, tn, evaluator{b: hb, ids: tx.opts.Volatile})
	ev := qr.evaluator((*frame)(nil).one(t, row))
	_, mayFail, skip, err := evalDeleteHooksFor(hb, t, hooks, ev, row, rk, deleteHookTrial)
	if err != nil {
		return 0, false, err
	}
	if skip != nil {
		return skip.Fails, true, nil
	}
	return mayFail, false, nil
}

// deleteWithHooks runs DELETE on t, evaluating and returning StagePublic
// ON DELETE EMIT INTO events in declaration order per deleted row.
func (tx *Tx) deleteWithHooks(qr *queryRun, s *syntax.Delete) (*Result, error) {
	w := qr.b.write
	t := w.def
	all, err := tx.view(t, tx.tenant)
	if err != nil {
		return nil, err
	}
	rows, fails, failed, err := tx.written(qr, t, s.Where, all)
	if err != nil {
		return nil, err
	}
	if failed {
		return nil, &FailError{Fails: fails, What: "the DELETE of the table " + w.name}
	}
	tx.fails |= fails
	hb, hooks, err := bindTableDeleteHooks(qr.b.cat, t, deleteHookEmitPublic)
	if err != nil {
		return nil, err
	}
	var emits []TTLEmittedEvent
	if len(hooks) > 0 {
		for _, r := range rows {
			tn, _ := tx.layout.RowTenant(t, r.Values)
			hqr := newQueryRun(hb, tx, tn, evaluator{b: hb, ids: tx.opts.Volatile})
			ev := hqr.evaluator((*frame)(nil).one(t, r.Values))
			rowEmits, mayFail, skip, herr := evalDeleteHooksFor(hb, t, hooks, ev, r.Values, r.Key, deleteHookEmitPublic)
			if herr != nil {
				return nil, herr
			}
			if skip != nil {
				return nil, &FailError{Fails: skip.Fails | tx.fails, What: "the DELETE of the table " + w.name}
			}
			tx.fails |= mayFail
			emits = append(emits, rowEmits...)
		}
	}
	deleted := make([][]Value, len(rows))
	changes := make([]rowChange, len(rows))
	for k, r := range rows {
		tx.put(rowRef{table: t.ID, key: r.Key}, write{def: t, row: r.Values, deleted: true})
		deleted[k] = r.Values
		changes[k] = rowChange{old: r.Values}
	}
	f, err := tx.applyRules(qr.b, w.rules, changes)
	if err != nil {
		return nil, err
	}
	if f != 0 {
		return nil, &FailError{Fails: f | tx.fails, What: "the DELETE of the table " + w.name}
	}
	res, err := tx.returning(qr, deleted)
	if err != nil {
		return nil, err
	}
	res.MatchedCount = opt.Some(uint64(len(rows)))
	res.ChangedCount = opt.Some(uint64(len(rows)))
	res.Emits = emits
	return res, nil
}

func evalDeleteHooksFor(b *Bound, table *catalog.Table, hooks []boundDeleteHook, ev evaluator, row []Value, rk string, mode deleteHookMode) ([]TTLEmittedEvent, Failures, *TTLSkip, error) {
	var emits []TTLEmittedEvent
	var mayFail Failures
	for _, bh := range hooks {
		if mode == deleteHookEmitPublic && bh.hook.Stage != catalog.StagePublic {
			continue
		}
		if bh.where != nil {
			wo, err := ev.eval(bh.where, boolType)
			if err != nil {
				return nil, 0, nil, fmt.Errorf("evaluate ON DELETE hook %q WHERE: %w", bh.hook.Name, err)
			}
			if err := checkNoMissingEnforcedLink(table.ID, rk, wo.fails); err != nil {
				return nil, 0, nil, err
			}
			if !wo.ok {
				return nil, 0, &TTLSkip{RowKey: rk, Fails: mayFail | wo.fails, Hook: opt.Some(bh.hook.Name)}, nil
			}
			mayFail |= wo.fails
			if !wo.isTrue() {
				continue
			}
		}

		dst := make([]Value, len(bh.targetDef.Columns))
		for i := range dst {
			dst[i] = history.NullValue()
		}
		if bh.targetDef.HasTenant() && table.HasTenant() {
			srcPos, ok := table.ColumnIndex(table.TenantColumn)
			dstPos, dok := bh.targetDef.ColumnIndex(bh.targetDef.TenantColumn)
			if ok && dok {
				dst[dstPos] = row[srcPos]
			}
		}
		setCols := make(map[int]bool, len(bh.targetColPos))
		for i, colPos := range bh.targetColPos {
			o, err := ev.eval(bh.values[i], bh.targetDef.Columns[colPos].Type)
			if err != nil {
				return nil, 0, nil, fmt.Errorf("evaluate ON DELETE hook %q value %d: %w", bh.hook.Name, i, err)
			}
			if err := checkNoMissingEnforcedLink(table.ID, rk, o.fails); err != nil {
				return nil, 0, nil, err
			}
			if !o.ok {
				return nil, 0, &TTLSkip{RowKey: rk, Fails: mayFail | o.fails, Hook: opt.Some(bh.hook.Name)}, nil
			}
			mayFail |= o.fails
			v, serr := StoreValue(o.v, bh.targetDef.Columns[colPos].Type)
			if se, ok := errors.AsType[*storeError](serr); ok {
				return nil, 0, &TTLSkip{RowKey: rk, Fails: mayFail | se.fail, Hook: opt.Some(bh.hook.Name)}, nil
			}
			if serr != nil {
				return nil, 0, nil, fmt.Errorf("store ON DELETE hook %q value %d: %w", bh.hook.Name, i, serr)
			}
			dst[colPos] = v
			setCols[colPos] = true
		}

		// Fill omitted target columns from DEFAULT expressions before generated
		// columns, NOT NULL, and CHECK validation.
		defEV := evaluator{b: b, ids: AnyVolatile{}}
		for _, pos := range slices.Sorted(maps.Keys(bh.targetRules.defaults)) {
			if setCols[pos] || bh.targetDef.Columns[pos].Stage == catalog.StageDeleteOnly {
				continue
			}
			if bh.targetDef.HasTenant() && bh.targetDef.Columns[pos].ID == bh.targetDef.TenantColumn {
				continue
			}
			o, err := defEV.eval(bh.targetRules.defaults[pos], bh.targetDef.Columns[pos].Type)
			if err != nil {
				return nil, 0, nil, fmt.Errorf("evaluate ON DELETE hook %q target default: %w", bh.hook.Name, err)
			}
			if err := checkNoMissingEnforcedLink(bh.targetDef.ID, rk, o.fails); err != nil {
				return nil, 0, nil, err
			}
			if !o.ok {
				return nil, 0, &TTLSkip{RowKey: rk, Fails: mayFail | o.fails, Hook: opt.Some(bh.hook.Name)}, nil
			}
			mayFail |= o.fails
			v, serr := StoreValue(o.v, bh.targetDef.Columns[pos].Type)
			if se, ok := errors.AsType[*storeError](serr); ok {
				return nil, 0, &TTLSkip{RowKey: rk, Fails: mayFail | se.fail, Hook: opt.Some(bh.hook.Name)}, nil
			}
			if serr != nil {
				return nil, 0, nil, serr
			}
			dst[pos] = v
		}

		genFails, genFailed, err := bh.targetRules.generate(b, dst)
		if err != nil {
			return nil, 0, nil, err
		}
		if err := checkNoMissingEnforcedLink(bh.targetDef.ID, rk, genFails); err != nil {
			return nil, 0, nil, err
		}
		mayFail |= genFails
		if genFailed {
			return nil, 0, &TTLSkip{RowKey: rk, Fails: mayFail, Hook: opt.Some(bh.hook.Name)}, nil
		}
		for pos, col := range bh.targetDef.Columns {
			if col.Stage == catalog.StageDeleteOnly {
				continue
			}
			if !col.Type.Nullable() && dst[pos].IsNull() {
				return nil, 0, &TTLSkip{RowKey: rk, Fails: mayFail | FailNotNull, Hook: opt.Some(bh.hook.Name)}, nil
			}
		}
		checkFails, checkFailed, err := bh.targetRules.check(b, dst)
		if err != nil {
			return nil, 0, nil, err
		}
		if err := checkNoMissingEnforcedLink(bh.targetDef.ID, rk, checkFails); err != nil {
			return nil, 0, nil, err
		}
		mayFail |= checkFails
		if checkFailed {
			return nil, 0, &TTLSkip{RowKey: rk, Fails: mayFail, Hook: opt.Some(bh.hook.Name)}, nil
		}

		var ordVal opt.Val[Value]
		if bh.orderingKey != nil {
			o, err := ev.eval(bh.orderingKey, types.Of(types.String))
			if err != nil {
				return nil, 0, nil, fmt.Errorf("evaluate ON DELETE hook %q ORDERING KEY: %w", bh.hook.Name, err)
			}
			if err := checkNoMissingEnforcedLink(table.ID, rk, o.fails); err != nil {
				return nil, 0, nil, err
			}
			if !o.ok {
				return nil, 0, &TTLSkip{RowKey: rk, Fails: mayFail | o.fails, Hook: opt.Some(bh.hook.Name)}, nil
			}
			mayFail |= o.fails
			if !o.v.IsNull() {
				v, serr := StoreValue(o.v, types.Of(types.String))
				if se, ok := errors.AsType[*storeError](serr); ok {
					return nil, 0, &TTLSkip{RowKey: rk, Fails: mayFail | se.fail, Hook: opt.Some(bh.hook.Name)}, nil
				}
				if serr != nil {
					return nil, 0, nil, fmt.Errorf("store ON DELETE hook %q ORDERING KEY: %w", bh.hook.Name, serr)
				}
				ordVal = opt.Some(v)
			}
		}
		var hdrVal opt.Val[Value]
		if bh.headers != nil {
			hdrType, err := types.MapOf(types.Of(types.String), types.Of(types.String))
			if err != nil {
				return nil, 0, nil, err
			}
			o, err := ev.eval(bh.headers, hdrType)
			if err != nil {
				return nil, 0, nil, fmt.Errorf("evaluate ON DELETE hook %q HEADERS: %w", bh.hook.Name, err)
			}
			if err := checkNoMissingEnforcedLink(table.ID, rk, o.fails); err != nil {
				return nil, 0, nil, err
			}
			if !o.ok {
				return nil, 0, &TTLSkip{RowKey: rk, Fails: mayFail | o.fails, Hook: opt.Some(bh.hook.Name)}, nil
			}
			mayFail |= o.fails
			if o.v.IsNull() {
				return nil, 0, &TTLSkip{RowKey: rk, Fails: mayFail | FailInvalid, Hook: opt.Some(bh.hook.Name)}, nil
			}
			v, serr := StoreValue(o.v, hdrType)
			if se, ok := errors.AsType[*storeError](serr); ok {
				return nil, 0, &TTLSkip{RowKey: rk, Fails: mayFail | se.fail, Hook: opt.Some(bh.hook.Name)}, nil
			}
			if serr != nil {
				return nil, 0, nil, fmt.Errorf("store ON DELETE hook %q HEADERS: %w", bh.hook.Name, serr)
			}
			hdrVal = opt.Some(v)
		}
		if mode == deleteHookEmitPublic {
			emits = append(emits, TTLEmittedEvent{
				HookID:      bh.hook.ID,
				HookName:    bh.hook.Name,
				Target:      bh.hook.Target,
				Row:         dst,
				OrderingKey: ordVal,
				Headers:     hdrVal,
			})
		}
	}
	return emits, mayFail, nil, nil
}
