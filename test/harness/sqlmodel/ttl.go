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
)

// TTLIndexDelta records the logical entry changes for one single-column
// secondary index caused by a row deletion. For a scalar index, NULL produces
// a single entry; for an Array column index, NULL produces one entry, an empty
// array produces zero entries, and a non-empty array produces one entry per
// distinct element.
type TTLIndexDelta struct {
	IndexID ids.IndexID
	Column  catalog.ColumnID
	Removed []Value
}

// TTLUniqueDelta records the logical key-tuple changes for one UNIQUE
// constraint caused by a row deletion. Tuples containing any NULL are omitted.
type TTLUniqueDelta struct {
	ConstraintID ids.ConstraintID
	Name         string
	Removed      [][]Value
}

// TTLRowResult is the sealed outcome of evaluating row TTL rules on one
// pre-chunk row.
type TTLRowResult interface {
	acceptTTL(ttlResultVisitor)
}

// TTLRowCases handles every TTLRowResult variant exhaustively.
//
//exhaustruct:enforce
type TTLRowCases[R any] struct {
	NoChange func(TTLNoChange) R
	Delete   func(TTLDelete) R
	Skip     func(TTLSkip) R
}

type ttlResultVisitor interface {
	noChange(TTLNoChange)
	del(TTLDelete)
	skip(TTLSkip)
}

type ttlResultMatcher[R any] struct {
	cases TTLRowCases[R]
	out   R
}

func (m *ttlResultMatcher[R]) noChange(r TTLNoChange) { m.out = m.cases.NoChange(r) }
func (m *ttlResultMatcher[R]) del(r TTLDelete)        { m.out = m.cases.Delete(r) }
func (m *ttlResultMatcher[R]) skip(r TTLSkip)         { m.out = m.cases.Skip(r) }

// MatchTTLResult dispatches r exhaustively over c.
func MatchTTLResult[R any](r TTLRowResult, c TTLRowCases[R]) R {
	m := &ttlResultMatcher[R]{cases: c}
	r.acceptTTL(m)
	return m.out
}

// TTLSkipReason is a value from the closed set of modeled reason labels
// emitted by osmia_table_ttl_skipped_rows_total. The runtime-only reason
// size_limit_exceeded is outside pure row-level sqlmodel evaluation.
type TTLSkipReason string

const (
	TTLSkipValueOutOfRange  TTLSkipReason = "value_out_of_range"
	TTLSkipNotNullViolation TTLSkipReason = "not_null_violation"
	TTLSkipDivisionByZero   TTLSkipReason = "division_by_zero"
	TTLSkipInvalidValue     TTLSkipReason = "invalid_value"
)

var ttlSkipReasons = [...]struct {
	f      Failures
	reason TTLSkipReason
}{
	{FailRange, TTLSkipValueOutOfRange},
	{FailNotNull, TTLSkipNotNullViolation},
	{FailZero, TTLSkipDivisionByZero},
	{FailInvalid, TTLSkipInvalidValue},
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

// TTLNoChange reports that row TTL did not delete the row. MayFail holds
// possible evaluation failures when an expression could either succeed or fail.
type TTLNoChange struct {
	RowKey  string
	MayFail Failures
}

func (r TTLNoChange) acceptTTL(v ttlResultVisitor) { v.noChange(r) }

// TTLDelete reports that the row TTL deadline expired (<= leaderTime) and the
// row should be deleted along with its index removals. MayFail holds possible
// evaluation failures when an expression could either succeed or fail.
type TTLDelete struct {
	RowKey       string
	OldRow       []Value
	Deadline     timeval.Timestamp
	IndexDeltas  []TTLIndexDelta
	UniqueDeltas []TTLUniqueDelta
	MayFail      Failures
}

func (r TTLDelete) acceptTTL(v ttlResultVisitor) { v.del(r) }

// TTLSkip reports that TTL evaluation failed for the row, so the row must
// remain unchanged and be skipped with a reason from the closed TTLSkipReason
// set.
type TTLSkip struct {
	RowKey string
	Fails  Failures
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

// BoundTTL holds the pre-bound row TTL expression for one table descriptor at
// one catalog version.
type BoundTTL struct {
	b      *Bound
	cat    *Catalog
	table  *catalog.Table
	rowTTL syntax.Expr
}

// BindTTL parses and binds tableID's row TTL expression against cat.
//
// Pure row-level evaluation models the expression skip reasons in
// TTLSkipReason. The runtime size_limit_exceeded limit is not modeled here.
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

	out := &BoundTTL{
		b:     bd.b,
		cat:   cat,
		table: t,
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
	return out, nil
}

// EvalTTLRow binds and evaluates tableID's row TTL rule for row against the
// pre-chunk snapshot src at leaderTime.
func EvalTTLRow(cat *Catalog, src Tables, tableID catalog.ObjectID, row []Value, leaderTime time.Time) (TTLRowResult, error) {
	bt, err := BindTTL(cat, tableID)
	if err != nil {
		return nil, err
	}
	return bt.EvalRow(src, row, leaderTime)
}

// EvalRow evaluates b's row TTL and logical index/unique removal deltas
// against the pre-chunk snapshot src at leaderTime. A missing ENFORCED link
// target returns an error rather than TTLSkip.
func (b *BoundTTL) EvalRow(src Tables, row []Value, leaderTime time.Time) (TTLRowResult, error) {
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

	if b.rowTTL != nil {
		dlOpt, expired, fails, mf, derr := evalTTLDeadline(ev, b.rowTTL, leaderTime)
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
			dl, _ := dlOpt.Get()
			idxDeltas, uqDeltas, derr := computeTTLDeltas(b.table, row)
			if derr != nil {
				return nil, derr
			}
			return TTLDelete{
				RowKey:       rk,
				OldRow:       slices.Clone(row),
				Deadline:     dl,
				IndexDeltas:  idxDeltas,
				UniqueDeltas: uqDeltas,
				MayFail:      mayFail,
			}, nil
		}
	}
	return TTLNoChange{RowKey: rk, MayFail: mayFail}, nil
}

func checkNoMissingEnforcedLink(tableID catalog.ObjectID, rk string, fails Failures) error {
	if fails&FailReference != 0 {
		return fmt.Errorf("missing ENFORCED link target while evaluating TTL for table %d row %s", tableID, rk)
	}
	return nil
}

// Deadlines evaluates b's row TTL deadline (if present and non-NULL) for row
// against src without comparing it to a leader time. A deadline whose
// expression fails is omitted because EvalRow reports that failure
// independently of leader time.
func (b *BoundTTL) Deadlines(src Tables, row []Value) (opt.Val[time.Time], error) {
	if src == nil {
		return opt.None[time.Time](), errors.New("BoundTTL.Deadlines: snapshot state is nil")
	}
	if len(row) != len(b.table.Columns) {
		return opt.None[time.Time](), fmt.Errorf("BoundTTL.Deadlines: row has %d values, table %d has %d columns", len(row), b.table.ID, len(b.table.Columns))
	}
	if b.rowTTL == nil {
		return opt.None[time.Time](), nil
	}
	tn, _ := b.cat.Layout().RowTenant(b.table, row)
	qr := newQueryRun(b.b, src, tn, evaluator{b: b.b, ids: AnyVolatile{}})
	ev := qr.evaluator((*frame)(nil).one(b.table, row))
	dlOpt, _, fails, mf, derr := evalTTLDeadline(ev, b.rowTTL, time.Time{})
	if derr != nil {
		return opt.None[time.Time](), fmt.Errorf("evaluate row TTL on table %d: %w", b.table.ID, derr)
	}
	if fails != 0 || (mf&FailReference != 0) {
		return opt.None[time.Time](), nil
	}
	dl, has := dlOpt.Get()
	if !has {
		return opt.None[time.Time](), nil
	}
	sec, nsec := dl.Unix()
	return opt.Some(time.Unix(sec, int64(nsec)).UTC()), nil
}

func evalTTLDeadline(ev evaluator, expr syntax.Expr, leaderTime time.Time) (dl opt.Val[timeval.Timestamp], expired bool, fails, mayFail Failures, err error) {
	o, err := ev.eval(expr, types.Of(types.Timestamp))
	if err != nil {
		return opt.None[timeval.Timestamp](), false, 0, 0, err
	}
	if !o.ok {
		return opt.None[timeval.Timestamp](), false, o.fails, 0, nil
	}
	if o.v.IsNull() {
		return opt.None[timeval.Timestamp](), false, 0, o.fails, nil
	}
	if KindOf(o.v) != types.Timestamp || o.v.Timestamp == nil {
		return opt.None[timeval.Timestamp](), false, 0, 0, fmt.Errorf("TTL expression evaluated to %s, want TIMESTAMP", KindOf(o.v))
	}
	ts, perr := timeval.ParseTimestamp(*o.v.Timestamp)
	if perr != nil {
		return opt.None[timeval.Timestamp](), false, 0, 0, fmt.Errorf("parse TTL timestamp %q: %w", *o.v.Timestamp, perr)
	}
	sec, nsec := ts.Unix()
	tsTime := time.Unix(sec, int64(nsec)).UTC()
	return opt.Some(ts), !tsTime.After(leaderTime), 0, o.fails, nil
}

func computeTTLDeltas(t *catalog.Table, oldRow []Value) ([]TTLIndexDelta, []TTLUniqueDelta, error) {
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
		var removed []Value
		for _, k := range slices.Sorted(maps.Keys(oldEntries)) {
			removed = append(removed, oldEntries[k])
		}
		if len(removed) > 0 {
			idxDeltas = append(idxDeltas, TTLIndexDelta{
				IndexID: ix.ID,
				Column:  ix.Column,
				Removed: removed,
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
		if !hasOld {
			continue
		}
		uqDeltas = append(uqDeltas, TTLUniqueDelta{
			ConstraintID: u.ID,
			Name:         u.Name,
			Removed:      [][]Value{oldTuple},
		})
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
