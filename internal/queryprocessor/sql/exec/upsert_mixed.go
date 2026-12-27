package exec

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// isMixedUpsert reports whether p is a strict INSERT ... ON CONFLICT DO UPDATE
// in which at least one AUTO_INCREMENT column omitted by INSERT is written by
// an active DO UPDATE SET assignment in env.
func isMixedUpsert(p *plan.Insert, env *bind.Env) bool {
	if p.OnRowErrorSkip || p.OnConflict == nil || p.OnConflict.Update == nil {
		return false
	}
	upd := p.OnConflict.Update
	updAuto := usedAutoColumns(upd.AutoIncrement, upd.Targets, usedAssignments(upd.Optional, env))
	for _, a := range p.AutoIncrement {
		if a.Written {
			continue
		}
		if slices.ContainsFunc(updAuto, func(u bind.AutoColumn) bool {
			return u.Written && u.Pos == a.Pos
		}) {
			return true
		}
	}
	return false
}

type autoSlot struct {
	row    int
	colPos int
}

type taintedSlot struct {
	slot  autoSlot
	mark  commitrequest.Mark
	limit uint64
	floor uint64
	prov  uint64
}

// mixedUpsert executes a strict INSERT ... ON CONFLICT DO UPDATE whose INSERT
// omits an AUTO_INCREMENT column that DO UPDATE writes. It evaluates defaults
// once into preRows and runs provisional attempts inside transaction
// savepoints. Real numbers allocated from Leader are retained in fixed across
// attempts; any slot under an active DO UPDATE floor, invalidated by an
// earlier higher number, or preceded by a provisional slot on the same counter
// receives a provisional value locally without touching Leader until
// checks.Finish succeeds. After checks.Finish succeeds, finalizeTainted calls
// Savepoint.ConfirmNumbers to validate and allocate all tainted slots
// atomically; on mismatch no live counter is mutated, observedBase records the
// observed counter bases, the savepoint rolls back, and the next attempt
// replays from preRows.
type mixedUpsert struct {
	d            *tableDML
	p            *plan.Insert
	fill         opt.Val[types.Value]
	t            codec.Table
	env          *bind.Env
	of           dberr.ConstMsg
	used         []int
	need         codec.Need
	preRows      [][]types.Value
	fixed        map[autoSlot]uint64
	observedBase map[string]uint64
	tainted      []taintedSlot
	lastAssigned map[string]uint64
	hasProv      map[string]bool
	insertRaises pendingRaises
	stmtFloor    pendingRaises
}

func newMixedUpsert(d *tableDML, p *plan.Insert, fill opt.Val[types.Value], t codec.Table, env *bind.Env) *mixedUpsert {
	used := usedAssignments(p.OnConflict.Update.Optional, env)
	return &mixedUpsert{
		d:            d,
		p:            p,
		fill:         fill,
		t:            t,
		env:          env,
		of:           rowsOf(p),
		used:         used,
		need:         upsertOldNeed(p, used, t, env),
		fixed:        map[autoSlot]uint64{},
		observedBase: map[string]uint64{},
		lastAssigned: map[string]uint64{},
		hasProv:      map[string]bool{},
	}
}

func (m *mixedUpsert) execute() (Result, error) {
	preScope := m.d.acct.Scope()
	defer preScope.Release()

	for attempt := 0; ; attempt++ {
		res, done, err := m.runAttempt(attempt, preScope)
		if err != nil {
			return Result{}, err
		}
		if done {
			return res, nil
		}
	}
}

func (m *mixedUpsert) executePreRows(preScope *account.Statement) (Result, error) {
	for attempt := 1; ; attempt++ {
		res, done, err := m.runAttempt(attempt, preScope)
		if err != nil {
			return Result{}, err
		}
		if done {
			return res, nil
		}
	}
}

func (m *mixedUpsert) runAttempt(attempt int, preScope *account.Statement) (Result, bool, error) {
	sp, err := m.d.tx.Savepoint()
	if err != nil {
		return Result{}, false, err
	}
	defer sp.Rollback()

	clear(m.lastAssigned)
	clear(m.hasProv)
	m.tainted = m.tainted[:0]
	m.insertRaises = pendingRaises{}
	m.stmtFloor = pendingRaises{}

	attemptScope := m.d.acct.Scope()
	defer attemptScope.Release()
	u := m.newUpserted(attemptScope)

	apply := func(i int, values []types.Value) error {
		var rowInsertRaises pendingRaises
		if err := m.numberRow(sp, i, values, &rowInsertRaises); err != nil {
			return err
		}
		row, err := encodeRow(m.t, values, m.p.Generated, m.env)
		if err != nil {
			return err
		}
		if err := checkRow(m.p.Table, row.Values, m.env); err != nil {
			return err
		}
		if err := m.d.validateDeleteHooks(m.p.Table, m.t, row, m.env); err != nil {
			return err
		}
		return m.d.upsertRow(m.p, &m.t, &u, row, i, m.of, m.used, m.need, m.env, rowInsertRaises, &m.insertRaises, &m.stmtFloor)
	}

	if attempt == 0 {
		decide := func(i int, values []types.Value) error {
			base, err := m.d.fillDefaults(m.p, m.fill, values, m.env)
			if err != nil {
				return err
			}
			if err := preScope.Hold(account.RowMemorySize(0, base)); err != nil {
				return err
			}
			m.preRows = append(m.preRows, slices.Clone(base))
			return apply(i, base)
		}
		_, err = insertRowPipeline(m.p).run(m.d.rows, m.env, decide)
		if err == nil {
			err = u.checks.Finish(m.d.tx, m.d.acct)
		}
		if err != nil {
			sp.Rollback()
			m.d.paths.forget()
			return Result{}, false, m.stmtErr(err)
		}
	} else {
		for i, base := range m.preRows {
			if err := apply(i, slices.Clone(base)); err != nil {
				sp.Rollback()
				m.d.paths.forget()
				return Result{}, false, m.rowErr(i, err)
			}
			if err := m.d.acct.Pass(0); err != nil {
				sp.Rollback()
				m.d.paths.forget()
				return Result{}, false, m.rowErr(i, err)
			}
		}
		if err := u.checks.Finish(m.d.tx, m.d.acct); err != nil {
			sp.Rollback()
			m.d.paths.forget()
			return Result{}, false, m.stmtErr(err)
		}
	}

	mismatch, err := m.finalizeTainted(sp)
	if err != nil {
		sp.Rollback()
		m.d.paths.forget()
		return Result{}, false, err
	}
	if mismatch {
		sp.Rollback()
		m.d.paths.forget()
		if err := m.d.acct.Pass(0); err != nil {
			return Result{}, false, err
		}
		return Result{}, false, nil
	}

	if err := m.commitAttempt(sp, &u); err != nil {
		sp.Rollback()
		m.d.paths.forget()
		return Result{}, false, err
	}
	res, err := m.finishResult(&u)
	return res, true, err
}

func (m *mixedUpsert) newUpserted(acct *account.Statement) upserted {
	var ret *returnedIndicesCollector
	if m.p.RowIndexed && m.p.Items != nil {
		ret = &returnedIndicesCollector{acct: acct, indices: []uint32{}}
	}
	return upserted{acct: acct, keys: map[string]bool{}, returned: ret}
}

func (m *mixedUpsert) numberRow(sp *txn.Savepoint, rowIdx int, row []types.Value, raises *pendingRaises) error {
	for _, a := range m.p.AutoIncrement {
		col := m.t.Def.Columns[a.Pos]
		raise, ok := rowwrite.Raises(col, row[a.Pos])
		if a.Written && !ok {
			continue
		}
		mk, err := rowwrite.Counter(m.t, col, row)
		if err != nil {
			return err
		}
		limit := rowwrite.CounterLimit(col)
		if a.Written {
			raises.add(mk, limit, raise)
			continue
		}
		key := string(mk.Key)
		slot := autoSlot{row: rowIdx, colPos: a.Pos}
		floor := m.stmtFloor.floorOf(mk.Key)
		minPrev := max(m.lastAssigned[key], floor)
		n, fixed := m.fixed[slot]
		switch {
		case fixed && n > minPrev:
			m.lastAssigned[key] = n
			row[a.Pos] = rowwrite.Number(col, n)
		case floor == 0 && !fixed && !m.hasProv[key]:
			n, err := m.d.tx.TakeNumber(mk, limit)
			switch {
			case err != nil:
				return err
			case n == 0:
				return rowwrite.CounterFull(m.t, col)
			}
			m.fixed[slot] = n
			m.lastAssigned[key] = n
			row[a.Pos] = rowwrite.Number(col, n)
		default:
			base := max(minPrev, sp.CounterBase(mk), m.observedBase[key])
			if base >= limit {
				return rowwrite.CounterFull(m.t, col)
			}
			prov := base + 1
			m.hasProv[key] = true
			m.lastAssigned[key] = prov
			m.tainted = append(m.tainted, taintedSlot{
				slot:  slot,
				mark:  mk,
				limit: limit,
				floor: floor,
				prov:  prov,
			})
			row[a.Pos] = rowwrite.Number(col, prov)
		}
	}
	return nil
}

func (m *mixedUpsert) finalizeTainted(sp *txn.Savepoint) (bool, error) {
	if len(m.tainted) == 0 {
		return false, nil
	}
	takes := make([]commitrequest.CounterTake, len(m.tainted))
	for i, ts := range m.tainted {
		takes[i] = commitrequest.CounterTake{
			Mark:  ts.mark,
			Limit: ts.limit,
			Floor: ts.floor,
			Want:  ts.prov,
		}
	}
	res, err := sp.ConfirmNumbers(takes)
	if err != nil {
		return false, m.stmtErr(err)
	}
	switch res := res.(type) {
	case commitrequest.CounterTakesMatched:
		for _, ts := range m.tainted {
			m.fixed[ts.slot] = ts.prov
		}
		return false, nil
	case commitrequest.CounterTakesFull:
		ts := m.tainted[res.Index]
		return false, m.rowErr(ts.slot.row, rowwrite.CounterFull(m.t, m.t.Def.Columns[ts.slot.colPos]))
	case commitrequest.CounterTakesMismatch:
		for i, ts := range m.tainted {
			k := string(ts.mark.Key)
			m.observedBase[k] = max(m.observedBase[k], res.Observed[i])
		}
		return true, nil
	default:
		return false, fmt.Errorf("unexpected counter take outcome %T", res)
	}
}

func (m *mixedUpsert) commitAttempt(sp *txn.Savepoint, u *upserted) error {
	if err := m.insertRaises.apply(m.d.tx); err != nil {
		return err
	}
	if err := m.stmtFloor.apply(m.d.tx); err != nil {
		return err
	}
	if u.wrote {
		rowwrite.Wrote(m.d.tx, m.t)
	}
	sp.Commit()
	return nil
}

func (m *mixedUpsert) finishResult(u *upserted) (Result, error) {
	counts := Result{
		MatchedCount: opt.Some(u.matched),
		ChangedCount: opt.Some(u.changed),
	}
	res, err := returnedRows(m.d.acct, m.p.Returning, counts, u.rows, m.env)
	if err != nil {
		return Result{}, err
	}
	res.ReturnedRowIndices = u.returned.result()
	return res, nil
}

func (m *mixedUpsert) stmtErr(err error) error {
	if m.p.ErrorRowIndexed {
		return atRow(err)
	}
	return err
}

func (m *mixedUpsert) rowErr(row int, err error) error {
	return m.stmtErr(&rowwrite.RowError{Row: row, Err: err})
}
