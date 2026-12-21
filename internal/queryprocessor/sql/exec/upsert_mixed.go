package exec

import (
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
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
	row    int
	colPos int
	mark   commitrequest.Mark
	limit  uint64
	floor  uint64
	prov   uint64
}

// mixedUpsert executes a strict INSERT ... ON CONFLICT DO UPDATE whose INSERT
// omits an AUTO_INCREMENT column that DO UPDATE writes. It evaluates defaults
// once into preRows, runs the statement inside a transaction savepoint using
// provisional numbers after any earlier accepted DO UPDATE raise, finalizes
// real numbers only after checks.Finish succeeds, and replays once from
// preRows when any real number differs from its provisional value.
type mixedUpsert struct {
	r            *writeRun
	p            *plan.Insert
	t            access.Table
	env          *bind.Env
	of           dberr.ConstMsg
	preRows      [][]types.Value
	slotNums     map[autoSlot]uint64
	tainted      []taintedSlot
	lastAssigned map[string]uint64
	insertRaises pendingRaises
	stmtFloor    pendingRaises
}

func newMixedUpsert(r *writeRun, p *plan.Insert, t access.Table, env *bind.Env) *mixedUpsert {
	return &mixedUpsert{
		r:            r,
		p:            p,
		t:            t,
		env:          env,
		of:           rowsOf(p),
		slotNums:     map[autoSlot]uint64{},
		lastAssigned: map[string]uint64{},
	}
}

func (m *mixedUpsert) execute() (Result, error) {
	preScope := m.r.acct.Scope()
	defer preScope.Release()

	sp, err := m.r.tx.Savepoint()
	if err != nil {
		return Result{}, err
	}
	defer sp.Rollback()

	attemptScope := m.r.acct.Scope()
	u := m.newUpserted(attemptScope)
	decide := func(i int, values []types.Value) error {
		base, err := m.r.fillDefaults(m.p, values, m.env)
		if err != nil {
			return err
		}
		if err := preScope.Hold(account.RowMemorySize(0, base)); err != nil {
			return err
		}
		m.preRows = append(m.preRows, slices.Clone(base))
		var rowInsertRaises pendingRaises
		if err := m.numberPass1(sp, i, base, &rowInsertRaises); err != nil {
			return err
		}
		row, err := encodeRow(m.t, base, m.p.Generated, m.env)
		if err != nil {
			return err
		}
		if err := checkRow(m.p.Table, row.Values, m.env); err != nil {
			return err
		}
		return m.r.upsertRow(m.p, &m.t, &u, row, i, m.of, m.env, rowInsertRaises, &m.insertRaises, &m.stmtFloor)
	}
	_, err = insertRowPipeline(m.p).run(m.r.run, m.env, decide)
	if err == nil {
		err = u.checks.Finish(m.r.tx, m.r.acct)
	}
	if err != nil {
		sp.Rollback()
		m.r.forget()
		attemptScope.Release()
		return Result{}, m.stmtErr(err)
	}

	mismatch, err := m.finalizeTainted()
	if err != nil {
		sp.Rollback()
		m.r.forget()
		attemptScope.Release()
		return Result{}, err
	}
	if !mismatch {
		if err := m.commitAttempt(sp, &u); err != nil {
			sp.Rollback()
			m.r.forget()
			attemptScope.Release()
			return Result{}, err
		}
		res, err := m.finishResult(&u)
		attemptScope.Release()
		return res, err
	}

	sp.Rollback()
	m.r.forget()
	attemptScope.Release()
	return m.replay()
}

func (m *mixedUpsert) replay() (Result, error) {
	sp, err := m.r.tx.Savepoint()
	if err != nil {
		return Result{}, err
	}
	defer sp.Rollback()

	m.insertRaises = pendingRaises{}
	m.stmtFloor = pendingRaises{}
	attemptScope := m.r.acct.Scope()
	defer attemptScope.Release()
	u := m.newUpserted(attemptScope)
	for i, base := range m.preRows {
		values := slices.Clone(base)
		var rowInsertRaises pendingRaises
		if err := m.numberPass2(i, values, &rowInsertRaises); err != nil {
			sp.Rollback()
			m.r.forget()
			return Result{}, m.rowErr(i, err)
		}
		row, err := encodeRow(m.t, values, m.p.Generated, m.env)
		if err != nil {
			sp.Rollback()
			m.r.forget()
			return Result{}, m.rowErr(i, err)
		}
		if err := checkRow(m.p.Table, row.Values, m.env); err != nil {
			sp.Rollback()
			m.r.forget()
			return Result{}, m.rowErr(i, err)
		}
		if err := m.r.upsertRow(m.p, &m.t, &u, row, i, m.of, m.env, rowInsertRaises, &m.insertRaises, &m.stmtFloor); err != nil {
			sp.Rollback()
			m.r.forget()
			return Result{}, m.rowErr(i, err)
		}
		if err := m.r.acct.Pass(0); err != nil {
			sp.Rollback()
			m.r.forget()
			return Result{}, m.rowErr(i, err)
		}
	}
	if err := u.checks.Finish(m.r.tx, m.r.acct); err != nil {
		sp.Rollback()
		m.r.forget()
		return Result{}, m.stmtErr(err)
	}
	if err := m.commitAttempt(sp, &u); err != nil {
		sp.Rollback()
		m.r.forget()
		return Result{}, err
	}
	return m.finishResult(&u)
}

func (m *mixedUpsert) newUpserted(acct *account.Statement) upserted {
	var ret *returnedIndicesCollector
	if m.p.RowIndexed && m.p.Items != nil {
		ret = &returnedIndicesCollector{acct: acct, indices: []uint32{}}
	}
	return upserted{acct: acct, keys: map[string]bool{}, returned: ret}
}

func (m *mixedUpsert) numberPass1(sp *txn.Savepoint, rowIdx int, row []types.Value, raises *pendingRaises) error {
	for _, a := range m.p.AutoIncrement {
		col := m.t.Def.Columns[a.Pos]
		raise, ok := access.Raises(col, row[a.Pos])
		if a.Written && !ok {
			continue
		}
		mk, err := access.Counter(m.t, col, row)
		if err != nil {
			return err
		}
		limit := access.CounterLimit(col)
		if a.Written {
			raises.add(mk, limit, raise)
			continue
		}
		key := string(mk.Key)
		floor := m.stmtFloor.floorOf(mk.Key)
		if floor == 0 {
			n, err := m.r.tx.TakeNumber(mk, limit)
			switch {
			case err != nil:
				return err
			case n == 0:
				return access.CounterFull(m.t, col)
			}
			m.lastAssigned[key] = max(m.lastAssigned[key], n)
			m.slotNums[autoSlot{row: rowIdx, colPos: a.Pos}] = n
			row[a.Pos] = access.Number(col, n)
			continue
		}
		base := max(m.lastAssigned[key], sp.CounterBase(mk), floor)
		if base >= limit {
			return access.CounterFull(m.t, col)
		}
		prov := base + 1
		m.lastAssigned[key] = prov
		m.slotNums[autoSlot{row: rowIdx, colPos: a.Pos}] = prov
		m.tainted = append(m.tainted, taintedSlot{
			row:    rowIdx,
			colPos: a.Pos,
			mark:   mk,
			limit:  limit,
			floor:  floor,
			prov:   prov,
		})
		row[a.Pos] = access.Number(col, prov)
	}
	return nil
}

func (m *mixedUpsert) numberPass2(rowIdx int, row []types.Value, raises *pendingRaises) error {
	for _, a := range m.p.AutoIncrement {
		col := m.t.Def.Columns[a.Pos]
		raise, ok := access.Raises(col, row[a.Pos])
		if a.Written && !ok {
			continue
		}
		mk, err := access.Counter(m.t, col, row)
		if err != nil {
			return err
		}
		limit := access.CounterLimit(col)
		if a.Written {
			raises.add(mk, limit, raise)
			continue
		}
		n := m.slotNums[autoSlot{row: rowIdx, colPos: a.Pos}]
		if floor := m.stmtFloor.floorOf(mk.Key); floor > 0 && n <= floor {
			// A DO UPDATE expression reading excluded.<auto_col> can produce a
			// higher floor during replay than in pass 1; acquire a fresh number
			// above it to preserve monotonicity.
			if err := m.r.tx.RaiseOnCommit(mk, limit, floor); err != nil {
				return err
			}
			n, err = m.r.tx.TakeNumber(mk, limit)
			switch {
			case err != nil:
				return err
			case n == 0:
				return access.CounterFull(m.t, col)
			}
		}
		row[a.Pos] = access.Number(col, n)
	}
	return nil
}

func (m *mixedUpsert) finalizeTainted() (bool, error) {
	mismatch := false
	for i := range m.tainted {
		ts := &m.tainted[i]
		if err := m.r.tx.RaiseOnCommit(ts.mark, ts.limit, ts.floor); err != nil {
			return false, m.rowErr(ts.row, err)
		}
		n, err := m.r.tx.TakeNumber(ts.mark, ts.limit)
		if err != nil {
			return false, m.rowErr(ts.row, err)
		}
		if n == 0 {
			return false, m.rowErr(ts.row, access.CounterFull(m.t, m.t.Def.Columns[ts.colPos]))
		}
		m.slotNums[autoSlot{row: ts.row, colPos: ts.colPos}] = n
		if n != ts.prov {
			mismatch = true
		}
	}
	return mismatch, nil
}

func (m *mixedUpsert) commitAttempt(sp *txn.Savepoint, u *upserted) error {
	if err := m.insertRaises.apply(m.r.tx); err != nil {
		return err
	}
	if err := m.stmtFloor.apply(m.r.tx); err != nil {
		return err
	}
	if u.wrote {
		access.Wrote(m.r.tx, m.t)
	}
	sp.Commit()
	return nil
}

func (m *mixedUpsert) finishResult(u *upserted) (Result, error) {
	counts := Result{
		MatchedCount: opt.Some(u.matched),
		ChangedCount: opt.Some(u.changed),
	}
	res, err := m.r.returned(m.p.Returning, counts, u.rows, m.env)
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
	return m.stmtErr(&access.RowError{Row: row, Err: err})
}
