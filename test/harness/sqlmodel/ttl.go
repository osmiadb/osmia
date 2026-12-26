package sqlmodel

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/history"
)

// TTLOptions configures optional behavior during BoundTTL.EvalRow.
type TTLOptions struct {
	// SkipUniqueCheck disables checking UNIQUE constraints against other rows in
	// the pre-chunk snapshot when evaluating column TTL updates.
	SkipUniqueCheck bool
}

// TTLIndexDelta records the logical entry changes for one single-column
// secondary index caused by a row deletion or column TTL update. For a scalar
// index, NULL produces a single entry; for an Array column index, NULL produces
// one entry, an empty array produces zero entries, and a non-empty array
// produces one entry per distinct element.
type TTLIndexDelta struct {
	IndexID ids.IndexID
	Column  catalog.ColumnID
	Removed []Value
	Added   []Value
}

// TTLUniqueDelta records the logical key-tuple changes for one UNIQUE
// constraint caused by a row deletion or column TTL update. Tuples containing
// any NULL are omitted.
type TTLUniqueDelta struct {
	ConstraintID ids.ConstraintID
	Name         string
	Removed      [][]Value
	Added        [][]Value
}

// TTLEmittedEvent is one event emitted by a StagePublic ON DELETE EMIT INTO
// hook when a row expires via row TTL.
type TTLEmittedEvent struct {
	HookID      ids.DeleteHookID
	HookName    string
	Target      catalog.EmitTarget
	Row         []Value
	OrderingKey opt.Val[Value]
	Headers     opt.Val[Value]
}

// TTLRowResult is the sealed outcome of evaluating row and column TTL rules on
// one pre-chunk row.
type TTLRowResult interface {
	acceptTTL(ttlResultVisitor)
}

// TTLRowCases handles every TTLRowResult variant exhaustively.
//
//exhaustruct:enforce
type TTLRowCases[R any] struct {
	NoChange func(TTLNoChange) R
	Delete   func(TTLDelete) R
	Update   func(TTLUpdate) R
	Skip     func(TTLSkip) R
}

type ttlResultVisitor interface {
	noChange(TTLNoChange)
	del(TTLDelete)
	update(TTLUpdate)
	skip(TTLSkip)
}

type ttlResultMatcher[R any] struct {
	cases TTLRowCases[R]
	out   R
}

func (m *ttlResultMatcher[R]) noChange(r TTLNoChange) { m.out = m.cases.NoChange(r) }
func (m *ttlResultMatcher[R]) del(r TTLDelete)        { m.out = m.cases.Delete(r) }
func (m *ttlResultMatcher[R]) update(r TTLUpdate)     { m.out = m.cases.Update(r) }
func (m *ttlResultMatcher[R]) skip(r TTLSkip)         { m.out = m.cases.Skip(r) }

// MatchTTLResult dispatches r exhaustively over c.
func MatchTTLResult[R any](r TTLRowResult, c TTLRowCases[R]) R {
	m := &ttlResultMatcher[R]{cases: c}
	r.acceptTTL(m)
	return m.out
}

// TTLSkipReason is a value from the closed set of modeled reason labels
// emitted by osmia_table_ttl_skipped_rows_total. The runtime-only reasons
// size_limit_exceeded, shared_data_size, and buffer_full are outside pure
// row-level sqlmodel evaluation.
type TTLSkipReason string

const (
	TTLSkipValueOutOfRange  TTLSkipReason = "value_out_of_range"
	TTLSkipCheckViolation   TTLSkipReason = "check_violation"
	TTLSkipUniqueViolation  TTLSkipReason = "unique_violation"
	TTLSkipNotNullViolation TTLSkipReason = "not_null_violation"
	TTLSkipDivisionByZero   TTLSkipReason = "division_by_zero"
	TTLSkipInvalidValue     TTLSkipReason = "invalid_value"
	TTLSkipDependentsExist  TTLSkipReason = "dependents_exist"
)

var ttlSkipReasons = [...]struct {
	f      Failures
	reason TTLSkipReason
}{
	{FailRange, TTLSkipValueOutOfRange},
	{FailCheck, TTLSkipCheckViolation},
	{FailUnique, TTLSkipUniqueViolation},
	{FailNotNull, TTLSkipNotNullViolation},
	{FailZero, TTLSkipDivisionByZero},
	{FailInvalid, TTLSkipInvalidValue},
	{FailDependents, TTLSkipDependentsExist},
}

// Valid reports whether r is one of the modeled TTLSkipReason values.
func (r TTLSkipReason) Valid() bool {
	for _, m := range ttlSkipReasons {
		if r == m.reason {
			return true
		}
	}
	return false
}

// AllTTLSkipReasons returns every modeled TTLSkipReason in canonical order.
func AllTTLSkipReasons() []TTLSkipReason {
	out := make([]TTLSkipReason, len(ttlSkipReasons))
	for i, m := range ttlSkipReasons {
		out[i] = m.reason
	}
	return out
}

// TTLNoChange reports that neither row TTL nor any column TTL mutated the row.
// MayFail holds possible evaluation failures when an expression could either
// succeed or fail.
type TTLNoChange struct {
	RowKey  string
	MayFail Failures
}

func (r TTLNoChange) acceptTTL(v ttlResultVisitor) { v.noChange(r) }

// TTLDelete reports that the row TTL deadline expired (<= leaderTime) and the
// row should be deleted along with its PUBLIC ON DELETE hook events and index
// removals. Row expiry always supersedes column TTL expiry. MayFail holds
// possible evaluation failures when an expression could either succeed or fail.
type TTLDelete struct {
	RowKey       string
	OldRow       []Value
	Deadline     timeval.Timestamp
	Emits        []TTLEmittedEvent
	IndexDeltas  []TTLIndexDelta
	UniqueDeltas []TTLUniqueDelta
	MayFail      Failures
}

func (r TTLDelete) acceptTTL(v ttlResultVisitor) { v.del(r) }

// TTLUpdate reports that the row did not expire while one or more column TTL
// deadlines expired and produced a changed row after replacement and GENERATED
// column recomputation. No ON DELETE hook events are emitted. MayFail holds
// possible evaluation failures when an expression could either succeed or fail.
type TTLUpdate struct {
	RowKey            string
	OldRow            []Value
	NewRow            []Value
	ExpiredColumns    []catalog.ColumnID
	RecomputedColumns []catalog.ColumnID
	IndexDeltas       []TTLIndexDelta
	UniqueDeltas      []TTLUniqueDelta
	MayFail           Failures
}

func (r TTLUpdate) acceptTTL(v ttlResultVisitor) { v.update(r) }

// TTLSkip reports that TTL evaluation or validation failed for the row, so the
// row must remain unchanged and be skipped with a reason from the closed
// TTLSkipReason set.
type TTLSkip struct {
	RowKey string
	Fails  Failures
	Column opt.Val[catalog.ColumnID]
	Hook   opt.Val[string]
}

func (r TTLSkip) acceptTTL(v ttlResultVisitor) { v.skip(r) }

// SkipReasons maps every failure bit in r.Fails to its closed TTLSkipReason.
// It returns an error when r.Fails is zero or contains any bit outside the
// modeled TTL skip-reason set.
func (r TTLSkip) SkipReasons() ([]TTLSkipReason, error) {
	if r.Fails == 0 {
		return nil, errors.New("TTLSkip has no failure bits")
	}
	var out []TTLSkipReason
	remaining := r.Fails
	for _, m := range ttlSkipReasons {
		if remaining&m.f != 0 {
			out = append(out, m.reason)
			remaining &^= m.f
		}
	}
	if remaining != 0 {
		return nil, fmt.Errorf("TTLSkip failure %s is outside the closed table TTL skip-reason set", remaining)
	}
	return out, nil
}

// SkipReason returns the first closed TTLSkipReason in canonical order after
// verifying that r.Fails is non-zero and every bit maps to the closed set.
func (r TTLSkip) SkipReason() (TTLSkipReason, error) {
	rs, err := r.SkipReasons()
	if err != nil {
		return "", err
	}
	return rs[0], nil
}

type boundColTTL struct {
	pos     int
	col     catalog.Column
	expr    syntax.Expr
	setExpr syntax.Expr
}

type boundDeleteHook struct {
	hook         catalog.OnDeleteEmit
	targetDef    *catalog.Table
	targetRules  *tableRules
	targetColPos []int
	values       []syntax.Expr
	where        syntax.Expr
	orderingKey  syntax.Expr
	headers      syntax.Expr
}

// BoundTTL holds pre-bound row TTL, column TTL, table rule, and StagePublic
// and StageWriteOnly ON DELETE hook expressions for one table descriptor at one
// catalog version.
type BoundTTL struct {
	b       *Bound
	cat     *Catalog
	table   *catalog.Table
	rules   *tableRules
	rowTTL  syntax.Expr
	colTTLs []boundColTTL
	hooks   []boundDeleteHook
}

// BindTTL parses and binds tableID's row TTL, column TTLs, generated/CHECK/
// UNIQUE rules, and StagePublic and StageWriteOnly ON DELETE EMIT INTO hooks
// against cat. StageDeleteOnly hooks are ignored.
//
// Pure row-level evaluation models the row/expression skip reasons in
// TTLSkipReason. Runtime limits outside row-level sqlmodel state
// (size_limit_exceeded, shared_data_size, and buffer_full) are not modeled
// here.
func BindTTL(cat *Catalog, tableID catalog.ObjectID) (*BoundTTL, error) {
	if cat == nil {
		return nil, errors.New("BindTTL: catalog is nil")
	}
	t, _, ok := cat.TableByID(tableID)
	if !ok {
		return nil, fmt.Errorf("%w: table %d", ErrNoTable, tableID)
	}
	bd := newBinder(cat, nil, nil)
	rowScope := &scope{items: []scopeItem{{def: t}}}
	rules, err := bd.rulesOf(t)
	if err != nil {
		return nil, err
	}

	out := &BoundTTL{
		b:     bd.b,
		cat:   cat,
		table: t,
		rules: rules,
	}
	if spec, has := t.RowTTL.Get(); has {
		expr, perr := syntax.ParseExpression(spec.Expr.SQL)
		if perr != nil {
			return nil, fmt.Errorf("parse row TTL on table %d: %w", t.ID, perr)
		}
		if berr := bd.bindExpr(expr, rowScope); berr != nil {
			return nil, fmt.Errorf("bind row TTL on table %d: %w", t.ID, berr)
		}
		out.rowTTL = expr
	}
	for pos, col := range t.Columns {
		if col.Stage == catalog.StageDeleteOnly {
			continue
		}
		spec, has := col.TTL.Get()
		if !has {
			continue
		}
		expr, perr := syntax.ParseExpression(spec.Expr.SQL)
		if perr != nil {
			return nil, fmt.Errorf("parse column %q TTL on table %d: %w", col.Name, t.ID, perr)
		}
		if berr := bd.bindExpr(expr, rowScope); berr != nil {
			return nil, fmt.Errorf("bind column %q TTL on table %d: %w", col.Name, t.ID, berr)
		}
		setExpr, perr := syntax.ParseExpression(spec.SetExpr.SQL)
		if perr != nil {
			return nil, fmt.Errorf("parse column %q TTL SET on table %d: %w", col.Name, t.ID, perr)
		}
		if berr := bd.bindExpr(setExpr, nil); berr != nil {
			return nil, fmt.Errorf("bind column %q TTL SET on table %d: %w", col.Name, t.ID, berr)
		}
		out.colTTLs = append(out.colTTLs, boundColTTL{
			pos:     pos,
			col:     col,
			expr:    expr,
			setExpr: setExpr,
		})
	}
	for _, h := range t.OnDeleteEmits {
		switch h.Stage {
		case catalog.StagePublic, catalog.StageWriteOnly:
		case catalog.StageDeleteOnly:
			continue
		default:
			return nil, fmt.Errorf("bind ON DELETE hook %q on table %d: unknown stage %s", h.Name, t.ID, h.Stage)
		}
		bh, herr := bindDeleteHook(bd, rowScope, h)
		if herr != nil {
			return nil, fmt.Errorf("bind ON DELETE hook %q on table %d: %w", h.Name, t.ID, herr)
		}
		out.hooks = append(out.hooks, bh)
	}
	return out, nil
}

func bindDeleteHook(bd *binder, rowScope *scope, h catalog.OnDeleteEmit) (boundDeleteHook, error) {
	var targetID catalog.ObjectID
	switch tg := h.Target.(type) {
	case catalog.StreamTarget:
		targetID = tg.ID
	case catalog.QueueTarget:
		targetID = tg.ID
	case nil:
		return boundDeleteHook{}, errors.New("delete hook has no target")
	default:
		return boundDeleteHook{}, fmt.Errorf("unsupported delete hook target %T", h.Target)
	}
	targetDef, _, ok := bd.cat.TableByID(targetID)
	if !ok {
		return boundDeleteHook{}, fmt.Errorf("%w: delete hook target %d", ErrNoTable, targetID)
	}
	targetRules, err := bd.rulesOf(targetDef)
	if err != nil {
		return boundDeleteHook{}, err
	}
	if len(h.TargetColumnIDs) != len(h.Values) {
		return boundDeleteHook{}, fmt.Errorf("target columns (%d) and values (%d) differ", len(h.TargetColumnIDs), len(h.Values))
	}
	targetColPos := make([]int, len(h.TargetColumnIDs))
	vals := make([]syntax.Expr, len(h.Values))
	for i, colID := range h.TargetColumnIDs {
		pos, found := targetDef.ColumnIndex(colID)
		if !found {
			return boundDeleteHook{}, fmt.Errorf("%w: target column ID %d on object %d", ErrNoColumn, colID, targetID)
		}
		targetColPos[i] = int(pos)
		expr, perr := syntax.ParseExpression(h.Values[i].SQL)
		if perr != nil {
			return boundDeleteHook{}, fmt.Errorf("parse value %d: %w", i, perr)
		}
		if berr := bd.bindExpr(expr, rowScope); berr != nil {
			return boundDeleteHook{}, fmt.Errorf("bind value %d: %w", i, berr)
		}
		vals[i] = expr
	}
	parseOpt := func(name string, src opt.Val[catalog.Expression]) (syntax.Expr, error) {
		eSpec, has := src.Get()
		if !has {
			return nil, nil
		}
		expr, perr := syntax.ParseExpression(eSpec.SQL)
		if perr != nil {
			return nil, fmt.Errorf("parse %s: %w", name, perr)
		}
		if berr := bd.bindExpr(expr, rowScope); berr != nil {
			return nil, fmt.Errorf("bind %s: %w", name, berr)
		}
		return expr, nil
	}
	whereExpr, err := parseOpt("WHERE", h.Where)
	if err != nil {
		return boundDeleteHook{}, err
	}
	ordExpr, err := parseOpt("ORDERING KEY", h.OrderingKey)
	if err != nil {
		return boundDeleteHook{}, err
	}
	hdrExpr, err := parseOpt("HEADERS", h.Headers)
	if err != nil {
		return boundDeleteHook{}, err
	}
	return boundDeleteHook{
		hook:         h,
		targetDef:    targetDef,
		targetRules:  targetRules,
		targetColPos: targetColPos,
		values:       vals,
		where:        whereExpr,
		orderingKey:  ordExpr,
		headers:      hdrExpr,
	}, nil
}

// EvalTTLRow binds and evaluates tableID's row and column TTL rules for row
// against the pre-chunk snapshot src at leaderTime.
func EvalTTLRow(cat *Catalog, src Tables, tableID catalog.ObjectID, row []Value, leaderTime time.Time, opts TTLOptions) (TTLRowResult, error) {
	bt, err := BindTTL(cat, tableID)
	if err != nil {
		return nil, err
	}
	return bt.EvalRow(src, row, leaderTime, opts)
}

// EvalRow evaluates b's row TTL, column TTLs, replacement expressions,
// generated columns, CHECK/UNIQUE/ENFORCED-dependent rules, logical
// index/unique deltas, and ON DELETE hooks (emitting only StagePublic hooks on
// row TTL delete, and running write-time trial evaluation over both StagePublic
// and StageWriteOnly hooks on column TTL updates) against the pre-chunk
// snapshot src at leaderTime. A missing ENFORCED link target returns an error
// rather than TTLSkip.
func (b *BoundTTL) EvalRow(src Tables, row []Value, leaderTime time.Time, opts TTLOptions) (TTLRowResult, error) {
	if src == nil {
		return nil, errors.New("BoundTTL.EvalRow: snapshot state is nil")
	}
	if len(row) != len(b.table.Columns) {
		return nil, fmt.Errorf("BoundTTL.EvalRow: row has %d values, table %d has %d columns", len(row), b.table.ID, len(b.table.Columns))
	}
	rk, err := RowKey(b.table, row)
	if err != nil {
		return nil, err
	}
	tn, _ := b.cat.Layout().RowTenant(b.table, row)
	qr := newQueryRun(b.b, src, tn, evaluator{b: b.b, ids: AnyVolatile{}})
	ev := qr.evaluator((*frame)(nil).one(b.table, row))
	var mayFail Failures

	// Evaluate row TTL first against the unchanged pre-chunk row.
	if b.rowTTL != nil {
		dl, expired, fails, mf, derr := evalTTLDeadline(ev, b.rowTTL, leaderTime)
		if derr != nil {
			return nil, fmt.Errorf("evaluate row TTL on table %d: %w", b.table.ID, derr)
		}
		if err := checkNoMissingEnforcedLink(b.table.ID, rk, fails|mf); err != nil {
			return nil, err
		}
		if fails != 0 {
			return TTLSkip{RowKey: rk, Fails: fails}, nil
		}
		mayFail |= mf
		if expired {
			emits, hookMayFail, skip, eerr := b.evalDeleteHooks(ev, row, rk, deleteHookEmitPublic)
			if eerr != nil {
				return nil, eerr
			}
			if skip != nil {
				skip.Fails |= mayFail
				return *skip, nil
			}
			mayFail |= hookMayFail
			idxDeltas, uqDeltas, derr := computeTTLDeltas(b.table, row, nil)
			if derr != nil {
				return nil, derr
			}
			return TTLDelete{
				RowKey:       rk,
				OldRow:       slices.Clone(row),
				Deadline:     dl,
				Emits:        emits,
				IndexDeltas:  idxDeltas,
				UniqueDeltas: uqDeltas,
				MayFail:      mayFail,
			}, nil
		}
	}

	// Row is not expired; evaluate every column TTL against the unchanged row.
	next := slices.Clone(row)
	var expiredCols []catalog.ColumnID
	for _, ct := range b.colTTLs {
		_, expired, fails, mf, derr := evalTTLDeadline(ev, ct.expr, leaderTime)
		if derr != nil {
			return nil, fmt.Errorf("evaluate column %q TTL on table %d: %w", ct.col.Name, b.table.ID, derr)
		}
		if err := checkNoMissingEnforcedLink(b.table.ID, rk, fails|mf); err != nil {
			return nil, err
		}
		if fails != 0 {
			return TTLSkip{RowKey: rk, Fails: mayFail | fails, Column: opt.Some(ct.col.ID)}, nil
		}
		mayFail |= mf
		if !expired {
			continue
		}
		replEV := evaluator{b: b.b, ids: AnyVolatile{}}
		o, rerr := replEV.eval(ct.setExpr, ct.col.Type)
		if rerr != nil {
			return nil, fmt.Errorf("evaluate column %q TTL SET on table %d: %w", ct.col.Name, b.table.ID, rerr)
		}
		if err := checkNoMissingEnforcedLink(b.table.ID, rk, o.fails); err != nil {
			return nil, err
		}
		if !o.ok {
			return TTLSkip{RowKey: rk, Fails: mayFail | o.fails, Column: opt.Some(ct.col.ID)}, nil
		}
		mayFail |= o.fails
		v, serr := StoreValue(o.v, ct.col.Type)
		if se, ok := errors.AsType[*storeError](serr); ok {
			return TTLSkip{RowKey: rk, Fails: mayFail | se.fail, Column: opt.Some(ct.col.ID)}, nil
		}
		if serr != nil {
			return nil, fmt.Errorf("store column %q TTL replacement on table %d: %w", ct.col.Name, b.table.ID, serr)
		}
		next[ct.pos] = v
		expiredCols = append(expiredCols, ct.col.ID)
	}
	if len(expiredCols) == 0 {
		return TTLNoChange{RowKey: rk, MayFail: mayFail}, nil
	}

	// Recompute GENERATED columns from the updated row values.
	genBefore := slices.Clone(next)
	genFails, genFailed, err := b.rules.generate(b.b, next)
	if err != nil {
		return nil, err
	}
	if err := checkNoMissingEnforcedLink(b.table.ID, rk, genFails); err != nil {
		return nil, err
	}
	mayFail |= genFails
	if genFailed {
		return TTLSkip{RowKey: rk, Fails: mayFail}, nil
	}
	var recomputed []catalog.ColumnID
	for _, pos := range slices.Sorted(maps.Keys(b.rules.generated)) {
		if !SameStoredValues(genBefore[pos:pos+1], next[pos:pos+1]) {
			recomputed = append(recomputed, b.table.Columns[pos].ID)
		}
	}

	// Skip rewrites when every column (including generated columns) is unchanged.
	if SameStoredValues(row, next) {
		return TTLNoChange{RowKey: rk, MayFail: mayFail}, nil
	}

	checkFails, checkFailed, err := b.rules.check(b.b, next)
	if err != nil {
		return nil, err
	}
	if err := checkNoMissingEnforcedLink(b.table.ID, rk, checkFails); err != nil {
		return nil, err
	}
	mayFail |= checkFails
	if checkFailed {
		return TTLSkip{RowKey: rk, Fails: mayFail}, nil
	}

	if !opts.SkipUniqueCheck {
		dup, uerr := b.hasUniqueCollision(src, tn, rk, next)
		if uerr != nil {
			return nil, uerr
		}
		if dup {
			return TTLSkip{RowKey: rk, Fails: mayFail | FailUnique}, nil
		}
	}

	// Reject clearing or changing a UNIQUE key referenced by an ENFORCED link.
	tx := &Tx{src: src, layout: b.cat.Layout()}
	depFails, derr := tx.dependents(b.b, b.table, row, next, true)
	if derr != nil {
		return nil, derr
	}
	if depFails != 0 {
		return TTLSkip{RowKey: rk, Fails: mayFail | depFails}, nil
	}

	// Write-time trial evaluation of StagePublic and StageWriteOnly ON DELETE
	// hooks against next; events are discarded.
	if len(b.hooks) > 0 {
		nextEV := qr.evaluator((*frame)(nil).one(b.table, next))
		_, hookMayFail, skip, herr := b.evalDeleteHooks(nextEV, next, rk, deleteHookTrial)
		if herr != nil {
			return nil, herr
		}
		if skip != nil {
			skip.Fails |= mayFail
			return *skip, nil
		}
		mayFail |= hookMayFail
	}

	idxDeltas, uqDeltas, err := computeTTLDeltas(b.table, row, next)
	if err != nil {
		return nil, err
	}
	return TTLUpdate{
		RowKey:            rk,
		OldRow:            slices.Clone(row),
		NewRow:            next,
		ExpiredColumns:    expiredCols,
		RecomputedColumns: recomputed,
		IndexDeltas:       idxDeltas,
		UniqueDeltas:      uqDeltas,
		MayFail:           mayFail,
	}, nil
}

func checkNoMissingEnforcedLink(tableID catalog.ObjectID, rk string, fails Failures) error {
	if fails&FailReference != 0 {
		return fmt.Errorf("missing ENFORCED link target while evaluating TTL for table %d row %s", tableID, rk)
	}
	return nil
}

func evalTTLDeadline(ev evaluator, expr syntax.Expr, leaderTime time.Time) (dl timeval.Timestamp, expired bool, fails, mayFail Failures, err error) {
	o, err := ev.eval(expr, types.Of(types.Timestamp))
	if err != nil {
		return timeval.Timestamp{}, false, 0, 0, err
	}
	if !o.ok {
		return timeval.Timestamp{}, false, o.fails, 0, nil
	}
	if o.v.IsNull() {
		return timeval.Timestamp{}, false, 0, o.fails, nil
	}
	if KindOf(o.v) != types.Timestamp || o.v.Timestamp == nil {
		return timeval.Timestamp{}, false, 0, 0, fmt.Errorf("TTL expression evaluated to %s, want TIMESTAMP", KindOf(o.v))
	}
	ts, perr := timeval.ParseTimestamp(*o.v.Timestamp)
	if perr != nil {
		return timeval.Timestamp{}, false, 0, 0, fmt.Errorf("parse TTL timestamp %q: %w", *o.v.Timestamp, perr)
	}
	sec, nsec := ts.Unix()
	tsTime := time.Unix(sec, int64(nsec)).UTC()
	return ts, !tsTime.After(leaderTime), 0, o.fails, nil
}

type deleteHookMode uint8

const (
	deleteHookEmitPublic deleteHookMode = iota + 1
	deleteHookTrial
)

func (b *BoundTTL) evalDeleteHooks(ev evaluator, row []Value, rk string, mode deleteHookMode) ([]TTLEmittedEvent, Failures, *TTLSkip, error) {
	var emits []TTLEmittedEvent
	var mayFail Failures
	for _, bh := range b.hooks {
		if mode == deleteHookEmitPublic && bh.hook.Stage != catalog.StagePublic {
			continue
		}
		if bh.where != nil {
			wo, err := ev.eval(bh.where, boolType)
			if err != nil {
				return nil, 0, nil, fmt.Errorf("evaluate ON DELETE hook %q WHERE: %w", bh.hook.Name, err)
			}
			if err := checkNoMissingEnforcedLink(b.table.ID, rk, wo.fails); err != nil {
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
		if bh.targetDef.HasTenant() && b.table.HasTenant() {
			srcPos, ok := b.table.ColumnIndex(b.table.TenantColumn)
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
			if err := checkNoMissingEnforcedLink(b.table.ID, rk, o.fails); err != nil {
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
		defEV := evaluator{b: b.b, ids: AnyVolatile{}}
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

		genFails, genFailed, err := bh.targetRules.generate(b.b, dst)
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
		checkFails, checkFailed, err := bh.targetRules.check(b.b, dst)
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
			if err := checkNoMissingEnforcedLink(b.table.ID, rk, o.fails); err != nil {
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
			if err := checkNoMissingEnforcedLink(b.table.ID, rk, o.fails); err != nil {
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

func (b *BoundTTL) hasUniqueCollision(src Tables, tn, selfKey string, candidate []Value) (bool, error) {
	if len(b.table.Uniques) == 0 {
		return false, nil
	}
	scopeRows, err := src.Rows(b.table.ID, tn)
	if err != nil {
		return false, err
	}
	atDef, ok := src.Def(b.table.ID)
	if !ok {
		return false, fmt.Errorf("%w: table %d", ErrNoTable, b.table.ID)
	}
	for _, u := range b.table.Uniques {
		if u.Stage == catalog.StageDeleteOnly {
			continue
		}
		pos, perr := positions(b.table, u.Columns, "unique constraint "+u.Name)
		if perr != nil {
			return false, perr
		}
		newTuple, hasNew := nonNullTuple(candidate, pos)
		if !hasNew {
			continue
		}
		for _, other := range scopeRows {
			if other.Key == selfKey {
				continue
			}
			otherRow := ProjectRow(other.Values, atDef, b.table)
			otherTuple, hasOther := nonNullTuple(otherRow, pos)
			if hasOther && SameStoredValues(newTuple, otherTuple) {
				return true, nil
			}
		}
	}
	return false, nil
}

func computeTTLDeltas(t *catalog.Table, oldRow, newRow []Value) ([]TTLIndexDelta, []TTLUniqueDelta, error) {
	var idxDeltas []TTLIndexDelta
	for _, ix := range t.Indexes {
		pos, ok := t.ColumnIndex(ix.Column)
		if !ok {
			return nil, nil, fmt.Errorf("%w: index %d column %d on table %d", ErrNoColumn, ix.ID, ix.Column, t.ID)
		}
		isArray := t.Columns[pos].Type.Kind() == types.Array
		oldEntries, err := logicalIndexEntries(oldRow[pos], isArray)
		if err != nil {
			return nil, nil, err
		}
		// StageDeleteOnly indexes never write new entries; DELETE and UPDATE
		// both clear every old entry.
		var newEntries map[string]Value
		if newRow != nil && ix.Stage != catalog.StageDeleteOnly {
			newEntries, err = logicalIndexEntries(newRow[pos], isArray)
			if err != nil {
				return nil, nil, err
			}
		}
		var removed, added []Value
		for _, k := range slices.Sorted(maps.Keys(oldEntries)) {
			if _, still := newEntries[k]; !still {
				removed = append(removed, oldEntries[k])
			}
		}
		for _, k := range slices.Sorted(maps.Keys(newEntries)) {
			if _, had := oldEntries[k]; !had {
				added = append(added, newEntries[k])
			}
		}
		if len(removed) > 0 || len(added) > 0 {
			idxDeltas = append(idxDeltas, TTLIndexDelta{
				IndexID: ix.ID,
				Column:  ix.Column,
				Removed: removed,
				Added:   added,
			})
		}
	}

	var uqDeltas []TTLUniqueDelta
	for _, u := range t.Uniques {
		pos, perr := positions(t, u.Columns, "unique constraint "+u.Name)
		if perr != nil {
			return nil, nil, perr
		}
		oldTuple, hasOld := nonNullTuple(oldRow, pos)
		var newTuple []Value
		var hasNew bool
		// StageDeleteOnly UNIQUE constraints never write new entries; DELETE
		// and UPDATE both clear any non-NULL old tuple.
		if newRow != nil && u.Stage != catalog.StageDeleteOnly {
			newTuple, hasNew = nonNullTuple(newRow, pos)
		}
		if hasOld == hasNew && (!hasOld || SameStoredValues(oldTuple, newTuple)) {
			continue
		}
		var d TTLUniqueDelta
		d.ConstraintID = u.ID
		d.Name = u.Name
		if hasOld {
			d.Removed = [][]Value{oldTuple}
		}
		if hasNew {
			d.Added = [][]Value{newTuple}
		}
		uqDeltas = append(uqDeltas, d)
	}
	return idxDeltas, uqDeltas, nil
}

func logicalIndexEntries(v Value, isArray bool) (map[string]Value, error) {
	out := map[string]Value{}
	add := func(x Value) error {
		b, err := json.Marshal(x, json.Deterministic(true))
		if err != nil {
			return fmt.Errorf("encode logical index value: %w", err)
		}
		out[string(b)] = x
		return nil
	}
	if !isArray || v.IsNull() || v.Array == nil {
		if err := add(v); err != nil {
			return nil, err
		}
		return out, nil
	}
	for _, elem := range *v.Array {
		if err := add(elem); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func nonNullTuple(row []Value, pos []int) ([]Value, bool) {
	out := make([]Value, len(pos))
	for i, p := range pos {
		if row[p].IsNull() {
			return nil, false
		}
		out[i] = row[p]
	}
	return out, true
}
