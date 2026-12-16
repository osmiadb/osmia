package access

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// BitmapExpr is a node in a 3-valued single-column bitmap predicate tree.
type BitmapExpr struct {
	Kind scanplan.BitmapExprKind
	// IndexID is the catalog IndexID for leaf predicates.
	IndexID uint32
	// Source names the read for OCC conflict attribution.
	Source catalog.ReadSource
	// Value is the single operand for BitmapEq and BitmapHas.
	Value types.Value
	// Values is the operand list for BitmapIn, BitmapHasAny, and BitmapHasAll.
	Values []types.Value
	// NullOperand is true when the array argument to BitmapHasAny or
	// BitmapHasAll is SQL NULL (distinguished from an empty ARRAY[] where
	// len(Values) == 0 && !NullOperand).
	NullOperand bool
	// NullUnknown is true for a BitmapIn of has(<array>, <col>): with no
	// value, it is UNKNOWN on the rows whose <col> is NULL, and FALSE on
	// the others. It is true for a BitmapPK and a BitmapUnique too, but for
	// one whose condition IN (...) or IN (<query>) has no value, which is
	// FALSE on every row, also on the NULL that the target of an unset link
	// reads.
	NullUnknown bool
	// Lower and Upper hold range bounds for BitmapRange.
	Lower, Upper []scanplan.Bound[types.Value]
	// KeyRange, KeyEmpty, and KeyUnknown configure BitmapPK and
	// BitmapUnique leaves: the ranges of the key that the leaf matches,
	// whether the ranges hold no value, and whether a value of the
	// condition is NULL, which makes the leaf UNKNOWN on each row that it
	// does not match.
	KeyRange   Range
	KeyEmpty   bool
	KeyUnknown bool
	// Link configures BitmapLink leaves.
	Link *BitmapLinkExpr
	// Children holds child expressions for BitmapAnd, BitmapOr, and BitmapNot.
	Children []*BitmapExpr
}

// BitmapEvalResult holds the evaluated TRUE RoaringBitmap for a BitmapExpr and
// the total KV bytes scanned while evaluating it. The caller must call Release
// to return the bitmap's working memory charge to the statement account.
type BitmapEvalResult struct {
	Rows         *bitmap.RoaringBitmap
	ScannedBytes int64
	tracked      *trackedBitmap
}

// Release frees the statement working-memory charge held by r.
func (r *BitmapEvalResult) Release() {
	if r == nil {
		return
	}
	r.tracked.release()
	r.Rows = nil
}

// trackedBitmap pairs a RoaringBitmap with its exact ByteSize charge in an
// account.Statement.
type trackedBitmap struct {
	bm      *bitmap.RoaringBitmap
	acct    *account.Statement
	charged int64
}

func newTrackedBitmap(acct *account.Statement) *trackedBitmap {
	return &trackedBitmap{bm: bitmap.NewRoaring(), acct: acct}
}

func (tb *trackedBitmap) sync() error {
	if tb == nil || tb.acct == nil {
		return nil
	}
	cur := tb.bm.ByteSize()
	delta := cur - tb.charged
	if delta > 0 {
		if err := tb.acct.Hold(int(delta)); err != nil {
			return err
		}
		tb.charged = cur
	} else if delta < 0 {
		tb.acct.ReleaseBytes(int(-delta))
		tb.charged = cur
	}
	return nil
}

func (tb *trackedBitmap) cloneInto(acct *account.Statement) (*trackedBitmap, error) {
	cp := &trackedBitmap{bm: tb.bm.Clone(), acct: acct}
	if err := cp.sync(); err != nil {
		return nil, err
	}
	return cp, nil
}

func (tb *trackedBitmap) release() {
	if tb == nil {
		return
	}
	if tb.acct != nil && tb.charged > 0 {
		tb.acct.ReleaseBytes(int(tb.charged))
		tb.charged = 0
	}
	tb.bm = nil
}

type bitmapEvalPair struct {
	trueBM  *trackedBitmap
	falseBM *trackedBitmap
}

type bitmapEvaluator struct {
	tx           ReverseTxn
	acct         *account.Statement
	scope        *account.Statement
	t            Table
	kt           keyspace.Tenant
	specs        map[uint32]bitmapIndexSpec
	liveRows     *trackedBitmap
	nullRows     map[uint32]*trackedBitmap
	scannedBytes int64
}

// EvalBitmap evaluates expr over the single-column bitmap indexes of t using
// 3-valued SQL (TrueBitmap, FalseBitmap) logic. All allocated RoaringBitmap
// container bytes are charged against acct (64 MiB, SIZE_LIMIT_EXCEEDED).
// Leaves reachable under NOT compute FalseBitmap using LiveRows (row_id_map)
// and NullRows (0x00 || 0x01) and record complementary 0x00 spans in tx OCC
// Reads.
func EvalBitmap(tx ReverseTxn, acct *account.Statement, t Table, expr *BitmapExpr) (*BitmapEvalResult, error) {
	if expr == nil {
		return nil, fmt.Errorf("evaluate bitmap expression on table %d: expression is nil", t.Def.ID)
	}
	if t.EveryTenant() {
		return nil, fmt.Errorf("evaluate bitmap expression on table %d: tenanted table requires a tenant ID", t.Def.ID)
	}
	kt, err := keyTenant(t.Def, t.Tenant)
	if err != nil {
		return nil, err
	}
	specList, err := bitmapIndexSpecs(t.Def)
	if err != nil {
		return nil, err
	}
	specs := make(map[uint32]bitmapIndexSpec, len(specList))
	for _, s := range specList {
		specs[uint32(s.id)] = s
	}

	scope := acct.Scope()
	defer scope.Release()

	ev := &bitmapEvaluator{
		tx:       tx,
		acct:     acct,
		scope:    scope,
		t:        t,
		kt:       kt,
		specs:    specs,
		nullRows: map[uint32]*trackedBitmap{},
	}

	pair, err := ev.eval(expr, true, false)
	if err != nil {
		return nil, err
	}
	if pair.falseBM != nil {
		pair.falseBM.release()
	}
	out := pair.trueBM
	if out == nil {
		out = newTrackedBitmap(acct)
	} else {
		// Transfer the returned bitmap's memory charge from scope to acct
		// before scope.Release() runs.
		n := out.charged
		if n > 0 {
			scope.ReleaseBytes(int(n))
			if err := acct.Hold(int(n)); err != nil {
				return nil, err
			}
		}
		out.acct = acct
	}
	return &BitmapEvalResult{
		Rows:         out.bm,
		ScannedBytes: ev.scannedBytes,
		tracked:      out,
	}, nil
}

func (ev *bitmapEvaluator) specOf(indexID uint32) (bitmapIndexSpec, error) {
	s, ok := ev.specs[indexID]
	if !ok {
		return bitmapIndexSpec{}, fmt.Errorf("evaluate bitmap expression on table %d: unknown bitmap index ID %d", ev.t.Def.ID, indexID)
	}
	return s, nil
}

func (ev *bitmapEvaluator) valueKind(spec bitmapIndexSpec) (keyspace.ValueKind, error) {
	typ := spec.colType
	if spec.isArray {
		typ = typ.Elem()
	}
	kind, ok := keyKinds[typ.ValueType().Kind()]
	if !ok {
		return 0, fmt.Errorf("bitmap index %s of table %d has unsupported type %s", spec.what, ev.t.Def.ID, spec.colType)
	}
	return kind, nil
}

func (ev *bitmapEvaluator) getLiveRows(src catalog.ReadSource) (*trackedBitmap, error) {
	span, err := keyspace.RowIdMapSpan(uint64(ev.t.Def.ID), ev.kt.Scope())
	if err != nil {
		return nil, err
	}
	if ev.liveRows != nil {
		// Record the OCC span under src too (deduplicated per statement in tx).
		if err := ev.tx.RecordReadRange(src, span.Start, span.End); err != nil {
			return nil, err
		}
		return ev.liveRows, nil
	}
	tb := newTrackedBitmap(ev.scope)
	err = ev.tx.Scan(src, span.Start, span.End, func(key, value []byte) error {
		n := len(key) + len(value)
		ev.scannedBytes += int64(n)
		if err := ev.acct.Pass(n); err != nil {
			return err
		}
		_, _, rowID, err := keyspace.DecodeRowIdMapKey(key, ev.t.Def.TenantTypeID())
		if err != nil {
			return err
		}
		tb.bm.Add(rowID)
		return tb.sync()
	})
	if err != nil {
		tb.release()
		return nil, err
	}
	ev.liveRows = tb
	return tb, nil
}

func (ev *bitmapEvaluator) getNullRows(spec bitmapIndexSpec, src catalog.ReadSource) (*trackedBitmap, error) {
	span, err := keyspace.BitmapForwardValueSpan(uint64(ev.t.Def.ID), spec.id, ev.kt, keyspace.BitmapNull())
	if err != nil {
		return nil, err
	}
	if cached, ok := ev.nullRows[uint32(spec.id)]; ok {
		if err := ev.tx.RecordReadRange(src, span.Start, span.End); err != nil {
			return nil, err
		}
		return cached, nil
	}
	tb := newTrackedBitmap(ev.scope)
	if err := ev.scanForwardSpanInto(spec, src, span, tb); err != nil {
		tb.release()
		return nil, err
	}
	ev.nullRows[uint32(spec.id)] = tb
	return tb, nil
}

func (ev *bitmapEvaluator) scanForwardSpanInto(spec bitmapIndexSpec, src catalog.ReadSource, span keyspace.Span, dst *trackedBitmap) error {
	valKind, err := ev.valueKind(spec)
	if err != nil {
		return err
	}
	return ev.tx.Scan(src, span.Start, span.End, func(key, value []byte) error {
		n := len(key) + len(value)
		ev.scannedBytes += int64(n)
		if err := ev.acct.Pass(n); err != nil {
			return err
		}
		_, _, _, _, chunkID, err := keyspace.DecodeBitmapForwardKey(key, ev.t.Def.TenantTypeID(), valKind)
		if err != nil {
			return err
		}
		if err := dst.bm.AddChunk(chunkID, value); err != nil {
			return err
		}
		return dst.sync()
	})
}

// recordComplementaryNonNullSpans records the complementary 0x00 value spans
// within [nonNull.Start, nonNull.End) not covered by covered (which must be
// sorted and non-overlapping sub-spans of nonNull).
func (ev *bitmapEvaluator) recordComplementaryNonNullSpans(spec bitmapIndexSpec, src catalog.ReadSource, covered []keyspace.Span) error {
	nonNull, err := keyspace.BitmapForwardRangeSpan(uint64(ev.t.Def.ID), spec.id, ev.kt, nil, nil)
	if err != nil {
		return err
	}
	cur := nonNull.Start
	for _, cs := range covered {
		if bytes.Compare(cur, cs.Start) < 0 {
			if err := ev.tx.RecordReadRange(src, cur, cs.Start); err != nil {
				return err
			}
		}
		if bytes.Compare(cs.End, cur) > 0 {
			cur = cs.End
		}
	}
	if bytes.Compare(cur, nonNull.End) < 0 {
		if err := ev.tx.RecordReadRange(src, cur, nonNull.End); err != nil {
			return err
		}
	}
	return nil
}

// nonNullRows returns (LiveRows \ NullRows) as a fresh trackedBitmap in scope.
func (ev *bitmapEvaluator) nonNullRows(spec bitmapIndexSpec, src catalog.ReadSource) (*trackedBitmap, error) {
	live, err := ev.getLiveRows(src)
	if err != nil {
		return nil, err
	}
	nulls, err := ev.getNullRows(spec, src)
	if err != nil {
		return nil, err
	}
	out, err := live.cloneInto(ev.scope)
	if err != nil {
		return nil, err
	}
	out.bm.AndNot(nulls.bm)
	if err := out.sync(); err != nil {
		out.release()
		return nil, err
	}
	return out, nil
}

// deriveFalseFromTrue computes FalseBitmap = (LiveRows \ NullRows) \ trueBM
// and records complementary 0x00 value spans in OCC Reads.
func (ev *bitmapEvaluator) deriveFalseFromTrue(spec bitmapIndexSpec, src catalog.ReadSource, trueBM *trackedBitmap, covered []keyspace.Span) (*trackedBitmap, error) {
	if err := ev.recordComplementaryNonNullSpans(spec, src, covered); err != nil {
		return nil, err
	}
	falseBM, err := ev.nonNullRows(spec, src)
	if err != nil {
		return nil, err
	}
	if trueBM != nil && !trueBM.bm.IsEmpty() {
		falseBM.bm.AndNot(trueBM.bm)
		if err := falseBM.sync(); err != nil {
			falseBM.release()
			return nil, err
		}
	}
	return falseBM, nil
}

func (ev *bitmapEvaluator) eval(e *BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	if e == nil {
		return bitmapEvalPair{}, fmt.Errorf("evaluate bitmap expression on table %d: nil child expression", ev.t.Def.ID)
	}
	switch e.Kind {
	case scanplan.BitmapNot:
		if len(e.Children) != 1 {
			return bitmapEvalPair{}, fmt.Errorf("evaluate scanplan.BitmapNot: got %d children, want 1", len(e.Children))
		}
		child, err := ev.eval(e.Children[0], needFalse, needTrue)
		if err != nil {
			return bitmapEvalPair{}, err
		}
		return bitmapEvalPair{trueBM: child.falseBM, falseBM: child.trueBM}, nil

	case scanplan.BitmapAnd:
		return ev.evalAnd(e.Children, needTrue, needFalse)

	case scanplan.BitmapOr:
		return ev.evalOr(e.Children, needTrue, needFalse)

	case scanplan.BitmapEq:
		return ev.evalEq(e, needTrue, needFalse)

	case scanplan.BitmapIn:
		return ev.evalIn(e, needTrue, needFalse)

	case scanplan.BitmapRange:
		return ev.evalRange(e, needTrue, needFalse)

	case scanplan.BitmapIsNull:
		return ev.evalIsNull(e, needTrue, needFalse)

	case scanplan.BitmapIsNotNull:
		return ev.evalIsNotNull(e, needTrue, needFalse)

	case scanplan.BitmapHas:
		return ev.evalHas(e, needTrue, needFalse)

	case scanplan.BitmapHasAny:
		return ev.evalHasAny(e, needTrue, needFalse)

	case scanplan.BitmapHasAll:
		return ev.evalHasAll(e, needTrue, needFalse)

	case scanplan.BitmapAllRows:
		live, err := ev.getLiveRows(e.Source)
		if err != nil {
			return bitmapEvalPair{}, err
		}
		var pair bitmapEvalPair
		if needTrue {
			if pair.trueBM, err = live.cloneInto(ev.scope); err != nil {
				return bitmapEvalPair{}, err
			}
		}
		if needFalse {
			if pair.falseBM, err = live.cloneInto(ev.scope); err != nil {
				pair.trueBM.release()
				return bitmapEvalPair{}, err
			}
		}
		return pair, nil

	case scanplan.BitmapPK:
		return ev.evalPK(e, needTrue, needFalse)

	case scanplan.BitmapUnique:
		return ev.evalUnique(e, needTrue, needFalse)

	case scanplan.BitmapLink:
		return ev.evalLink(e.Link, needTrue, needFalse)

	case scanplan.BitmapIsTrue:
		return ev.evalIsTrue(e, needTrue, needFalse)

	case scanplan.BitmapInQuery, scanplan.BitmapNotDistinct, scanplan.BitmapInArray:
		return bitmapEvalPair{}, fmt.Errorf("evaluate bitmap expression: kind %d is a planned kind that the executor lowers before the scan", e.Kind)

	default:
		return bitmapEvalPair{}, fmt.Errorf("evaluate bitmap expression: unknown kind %d", e.Kind)
	}
}

func (ev *bitmapEvaluator) evalAnd(children []*BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	if len(children) == 0 {
		return bitmapEvalPair{}, fmt.Errorf("evaluate scanplan.BitmapAnd: no children")
	}
	acc, err := ev.eval(children[0], needTrue, needFalse)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	for _, ch := range children[1:] {
		next, err := ev.eval(ch, needTrue, needFalse)
		if err != nil {
			acc.trueBM.release()
			acc.falseBM.release()
			return bitmapEvalPair{}, err
		}
		if needTrue {
			acc.trueBM.bm.And(next.trueBM.bm)
			next.trueBM.release()
			if err := acc.trueBM.sync(); err != nil {
				acc.trueBM.release()
				acc.falseBM.release()
				next.falseBM.release()
				return bitmapEvalPair{}, err
			}
		} else {
			next.trueBM.release()
		}
		if needFalse {
			acc.falseBM.bm.Or(next.falseBM.bm)
			next.falseBM.release()
			if err := acc.falseBM.sync(); err != nil {
				acc.trueBM.release()
				acc.falseBM.release()
				return bitmapEvalPair{}, err
			}
		} else {
			next.falseBM.release()
		}
	}
	return acc, nil
}

func (ev *bitmapEvaluator) evalOr(children []*BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	if len(children) == 0 {
		return bitmapEvalPair{}, fmt.Errorf("evaluate scanplan.BitmapOr: no children")
	}
	acc, err := ev.eval(children[0], needTrue, needFalse)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	for _, ch := range children[1:] {
		next, err := ev.eval(ch, needTrue, needFalse)
		if err != nil {
			acc.trueBM.release()
			acc.falseBM.release()
			return bitmapEvalPair{}, err
		}
		if needTrue {
			acc.trueBM.bm.Or(next.trueBM.bm)
			next.trueBM.release()
			if err := acc.trueBM.sync(); err != nil {
				acc.trueBM.release()
				acc.falseBM.release()
				next.falseBM.release()
				return bitmapEvalPair{}, err
			}
		} else {
			next.trueBM.release()
		}
		if needFalse {
			acc.falseBM.bm.And(next.falseBM.bm)
			next.falseBM.release()
			if err := acc.falseBM.sync(); err != nil {
				acc.trueBM.release()
				acc.falseBM.release()
				return bitmapEvalPair{}, err
			}
		} else {
			next.falseBM.release()
		}
	}
	return acc, nil
}

func (ev *bitmapEvaluator) emptyPair(needTrue, needFalse bool) bitmapEvalPair {
	var p bitmapEvalPair
	if needTrue {
		p.trueBM = newTrackedBitmap(ev.scope)
	}
	if needFalse {
		p.falseBM = newTrackedBitmap(ev.scope)
	}
	return p
}

func (ev *bitmapEvaluator) evalEq(e *BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if spec.isArray {
		return bitmapEvalPair{}, fmt.Errorf("scanplan.BitmapEq cannot target Array index %s", spec.what)
	}
	if e.Value.IsNull() {
		// col = NULL is UNKNOWN for every row.
		return ev.emptyPair(needTrue, needFalse), nil
	}
	if !keyHolds(spec.colType, e.Value) {
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = newTrackedBitmap(ev.scope)
		}
		if needFalse {
			p.falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, nil, nil)
			if err != nil {
				p.trueBM.release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	kv, err := keyValue(spec.colType, e.Value)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	span, err := keyspace.BitmapForwardValueSpan(uint64(ev.t.Def.ID), spec.id, ev.kt, keyspace.BitmapOf(kv))
	if err != nil {
		return bitmapEvalPair{}, err
	}
	trueBM := newTrackedBitmap(ev.scope)
	if err := ev.scanForwardSpanInto(spec, e.Source, span, trueBM); err != nil {
		trueBM.release()
		return bitmapEvalPair{}, err
	}
	var falseBM *trackedBitmap
	if needFalse {
		falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, trueBM, []keyspace.Span{span})
		if err != nil {
			trueBM.release()
			return bitmapEvalPair{}, err
		}
	}
	if !needTrue {
		trueBM.release()
		trueBM = nil
	}
	return bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}, nil
}

func (ev *bitmapEvaluator) sortedDistinctValueSpans(spec bitmapIndexSpec, valType types.Type, values []types.Value) (spans []keyspace.Span, hasNull bool, hasOutOfRange bool, err error) {
	for _, v := range values {
		if v.IsNull() {
			hasNull = true
			continue
		}
		if !keyHolds(valType, v) {
			hasOutOfRange = true
			continue
		}
		kv, err := keyValue(valType, v)
		if err != nil {
			return nil, false, false, err
		}
		sp, err := keyspace.BitmapForwardValueSpan(uint64(ev.t.Def.ID), spec.id, ev.kt, keyspace.BitmapOf(kv))
		if err != nil {
			return nil, false, false, err
		}
		spans = append(spans, sp)
	}
	slices.SortFunc(spans, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
	spans = slices.CompactFunc(spans, func(a, b keyspace.Span) bool { return bytes.Equal(a.Start, b.Start) })
	return spans, hasNull, hasOutOfRange, nil
}

func (ev *bitmapEvaluator) evalIn(e *BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if spec.isArray {
		return bitmapEvalPair{}, fmt.Errorf("scanplan.BitmapIn cannot target Array index %s", spec.what)
	}
	if len(e.Values) == 0 && e.NullUnknown {
		// has(ARRAY[], x) is FALSE where x is not NULL, and UNKNOWN where
		// it is.
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = newTrackedBitmap(ev.scope)
		}
		if needFalse {
			if err := ev.recordComplementaryNonNullSpans(spec, e.Source, nil); err != nil {
				p.trueBM.release()
				return bitmapEvalPair{}, err
			}
			if p.falseBM, err = ev.nonNullRows(spec, e.Source); err != nil {
				p.trueBM.release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	if len(e.Values) == 0 {
		// SQL x IN () is FALSE for every live row (including NULL).
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = newTrackedBitmap(ev.scope)
		}
		if needFalse {
			live, err := ev.getLiveRows(e.Source)
			if err != nil {
				p.trueBM.release()
				return bitmapEvalPair{}, err
			}
			p.falseBM, err = live.cloneInto(ev.scope)
			if err != nil {
				p.trueBM.release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	spans, hasNull, _, err := ev.sortedDistinctValueSpans(spec, spec.colType, e.Values)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	// When the IN list contains NULL, the predicate is never FALSE (only TRUE
	// or UNKNOWN), so when only FalseBitmap is needed we return empty.
	if hasNull && !needTrue {
		return ev.emptyPair(false, needFalse), nil
	}
	trueBM := newTrackedBitmap(ev.scope)
	for _, sp := range spans {
		if err := ev.scanForwardSpanInto(spec, e.Source, sp, trueBM); err != nil {
			trueBM.release()
			return bitmapEvalPair{}, err
		}
	}
	var falseBM *trackedBitmap
	if needFalse {
		if hasNull {
			falseBM = newTrackedBitmap(ev.scope)
		} else {
			falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, trueBM, spans)
			if err != nil {
				trueBM.release()
				return bitmapEvalPair{}, err
			}
		}
	}
	if !needTrue {
		trueBM.release()
		trueBM = nil
	}
	return bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}, nil
}

func (ev *bitmapEvaluator) evalRange(e *BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if spec.isArray {
		return bitmapEvalPair{}, fmt.Errorf("scanplan.BitmapRange cannot target Array index %s", spec.what)
	}
	// Any NULL bound makes SQL comparison UNKNOWN for every row.
	for _, b := range e.Lower {
		if b.Value.IsNull() {
			return ev.emptyPair(needTrue, needFalse), nil
		}
	}
	for _, b := range e.Upper {
		if b.Value.IsNull() {
			return ev.emptyPair(needTrue, needFalse), nil
		}
	}
	lo, okLo := keyBounds(spec.colType, e.Lower, false)
	hi, okHi := keyBounds(spec.colType, e.Upper, true)
	emptyRange := !okLo || !okHi
	var span keyspace.Span
	if !emptyRange {
		toEntryBounds := func(bs []scanplan.Bound[types.Value]) ([]keyspace.EntryBound, error) {
			out := make([]keyspace.EntryBound, len(bs))
			for i, b := range bs {
				kv, err := keyValue(spec.colType, b.Value)
				if err != nil {
					return nil, err
				}
				out[i] = keyspace.EntryBound{Value: kv, Inclusive: b.Inclusive}
			}
			return out, nil
		}
		loEB, err := toEntryBounds(lo)
		if err != nil {
			return bitmapEvalPair{}, err
		}
		hiEB, err := toEntryBounds(hi)
		if err != nil {
			return bitmapEvalPair{}, err
		}
		span, err = keyspace.BitmapForwardRangeSpan(uint64(ev.t.Def.ID), spec.id, ev.kt, loEB, hiEB)
		if err != nil {
			return bitmapEvalPair{}, err
		}
		if bytes.Compare(span.Start, span.End) >= 0 {
			emptyRange = true
		}
	}
	if emptyRange {
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = newTrackedBitmap(ev.scope)
		}
		if needFalse {
			p.falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, nil, nil)
			if err != nil {
				p.trueBM.release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	trueBM := newTrackedBitmap(ev.scope)
	if err := ev.scanForwardSpanInto(spec, e.Source, span, trueBM); err != nil {
		trueBM.release()
		return bitmapEvalPair{}, err
	}
	var falseBM *trackedBitmap
	if needFalse {
		falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, trueBM, []keyspace.Span{span})
		if err != nil {
			trueBM.release()
			return bitmapEvalPair{}, err
		}
	}
	if !needTrue {
		trueBM.release()
		trueBM = nil
	}
	return bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}, nil
}

func (ev *bitmapEvaluator) evalIsNull(e *BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	var p bitmapEvalPair
	if needTrue {
		nulls, err := ev.getNullRows(spec, e.Source)
		if err != nil {
			return bitmapEvalPair{}, err
		}
		p.trueBM, err = nulls.cloneInto(ev.scope)
		if err != nil {
			return bitmapEvalPair{}, err
		}
	}
	if needFalse {
		if err := ev.recordComplementaryNonNullSpans(spec, e.Source, nil); err != nil {
			p.trueBM.release()
			return bitmapEvalPair{}, err
		}
		p.falseBM, err = ev.nonNullRows(spec, e.Source)
		if err != nil {
			p.trueBM.release()
			return bitmapEvalPair{}, err
		}
	}
	return p, nil
}

func (ev *bitmapEvaluator) evalIsNotNull(e *BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	// IS NOT NULL is the exact 3VL negation of IS NULL (never UNKNOWN).
	p, err := ev.evalIsNull(e, needFalse, needTrue)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	return bitmapEvalPair{trueBM: p.falseBM, falseBM: p.trueBM}, nil
}

// evalIsTrue evaluates Children[0] IS TRUE, which is never UNKNOWN: the
// rows for which the child is TRUE, and as FALSE the other live rows.
func (ev *bitmapEvaluator) evalIsTrue(e *BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	if len(e.Children) != 1 {
		return bitmapEvalPair{}, fmt.Errorf("evaluate scanplan.BitmapIsTrue: got %d children, want 1", len(e.Children))
	}
	child, err := ev.eval(e.Children[0], true, false)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	p := bitmapEvalPair{trueBM: child.trueBM}
	if needFalse {
		live, err := ev.getLiveRows(e.Source)
		if err != nil {
			p.trueBM.release()
			return bitmapEvalPair{}, err
		}
		if p.falseBM, err = live.cloneInto(ev.scope); err != nil {
			p.trueBM.release()
			return bitmapEvalPair{}, err
		}
		p.falseBM.bm.AndNot(p.trueBM.bm)
		if err := p.falseBM.sync(); err != nil {
			p.trueBM.release()
			p.falseBM.release()
			return bitmapEvalPair{}, err
		}
	}
	if !needTrue {
		p.trueBM.release()
		p.trueBM = nil
	}
	return p, nil
}

func (ev *bitmapEvaluator) evalHas(e *BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if !spec.isArray {
		return bitmapEvalPair{}, fmt.Errorf("scanplan.BitmapHas requires an Array index, got %s", spec.what)
	}
	if e.Value.IsNull() {
		return ev.emptyPair(needTrue, needFalse), nil
	}
	elemType := spec.colType.Elem()
	if !keyHolds(elemType, e.Value) {
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = newTrackedBitmap(ev.scope)
		}
		if needFalse {
			p.falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, nil, nil)
			if err != nil {
				p.trueBM.release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	kv, err := keyValue(elemType, e.Value)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	span, err := keyspace.BitmapForwardValueSpan(uint64(ev.t.Def.ID), spec.id, ev.kt, keyspace.BitmapOf(kv))
	if err != nil {
		return bitmapEvalPair{}, err
	}
	trueBM := newTrackedBitmap(ev.scope)
	if err := ev.scanForwardSpanInto(spec, e.Source, span, trueBM); err != nil {
		trueBM.release()
		return bitmapEvalPair{}, err
	}
	var falseBM *trackedBitmap
	if needFalse {
		falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, trueBM, []keyspace.Span{span})
		if err != nil {
			trueBM.release()
			return bitmapEvalPair{}, err
		}
	}
	if !needTrue {
		trueBM.release()
		trueBM = nil
	}
	return bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}, nil
}

func (ev *bitmapEvaluator) evalHasAny(e *BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if !spec.isArray {
		return bitmapEvalPair{}, fmt.Errorf("scanplan.BitmapHasAny requires an Array index, got %s", spec.what)
	}
	if e.NullOperand {
		return ev.emptyPair(needTrue, needFalse), nil
	}
	if len(e.Values) == 0 {
		// has_any(col, ARRAY[]) is FALSE for every non-NULL array, UNKNOWN for NULL.
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = newTrackedBitmap(ev.scope)
		}
		if needFalse {
			p.falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, nil, nil)
			if err != nil {
				p.trueBM.release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	spans, _, _, err := ev.sortedDistinctValueSpans(spec, spec.colType.Elem(), e.Values)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	trueBM := newTrackedBitmap(ev.scope)
	for _, sp := range spans {
		if err := ev.scanForwardSpanInto(spec, e.Source, sp, trueBM); err != nil {
			trueBM.release()
			return bitmapEvalPair{}, err
		}
	}
	var falseBM *trackedBitmap
	if needFalse {
		falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, trueBM, spans)
		if err != nil {
			trueBM.release()
			return bitmapEvalPair{}, err
		}
	}
	if !needTrue {
		trueBM.release()
		trueBM = nil
	}
	return bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}, nil
}

func (ev *bitmapEvaluator) evalHasAll(e *BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if !spec.isArray {
		return bitmapEvalPair{}, fmt.Errorf("scanplan.BitmapHasAll requires an Array index, got %s", spec.what)
	}
	if e.NullOperand {
		return ev.emptyPair(needTrue, needFalse), nil
	}
	if len(e.Values) == 0 {
		// has_all(col, ARRAY[]) is TRUE for every non-NULL array (all LiveRows
		// when col is NOT NULL) and UNKNOWN for NULL, never FALSE.
		var p bitmapEvalPair
		if needTrue {
			if spec.colType.Nullable() {
				p.trueBM, err = ev.nonNullRows(spec, e.Source)
			} else {
				var live *trackedBitmap
				live, err = ev.getLiveRows(e.Source)
				if err == nil {
					p.trueBM, err = live.cloneInto(ev.scope)
				}
			}
			if err != nil {
				return bitmapEvalPair{}, err
			}
		}
		if needFalse {
			p.falseBM = newTrackedBitmap(ev.scope)
		}
		return p, nil
	}
	spans, _, hasOutOfRange, err := ev.sortedDistinctValueSpans(spec, spec.colType.Elem(), e.Values)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if hasOutOfRange {
		// At least one required element cannot exist in any row of the column.
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = newTrackedBitmap(ev.scope)
		}
		if needFalse {
			p.falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, nil, nil)
			if err != nil {
				p.trueBM.release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	var trueBM *trackedBitmap
	for i, sp := range spans {
		cur := newTrackedBitmap(ev.scope)
		if err := ev.scanForwardSpanInto(spec, e.Source, sp, cur); err != nil {
			cur.release()
			trueBM.release()
			return bitmapEvalPair{}, err
		}
		if i == 0 {
			trueBM = cur
		} else {
			trueBM.bm.And(cur.bm)
			cur.release()
			if err := trueBM.sync(); err != nil {
				trueBM.release()
				return bitmapEvalPair{}, err
			}
		}
	}
	if trueBM == nil {
		trueBM = newTrackedBitmap(ev.scope)
	}
	var falseBM *trackedBitmap
	if needFalse {
		falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, trueBM, spans)
		if err != nil {
			trueBM.release()
			return bitmapEvalPair{}, err
		}
	}
	if !needTrue {
		trueBM.release()
		trueBM = nil
	}
	return bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}, nil
}

// evalPK evaluates a BitmapPK leaf into a 3-valued (trueBM, falseBM) pair by
// scanning matching table_row spans and reading only [0x00, uvarint(row_id)].
func (ev *bitmapEvaluator) evalPK(e *BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	if e.KeyEmpty {
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = newTrackedBitmap(ev.scope)
		}
		if needFalse {
			if e.KeyUnknown {
				p.falseBM = newTrackedBitmap(ev.scope)
			} else {
				fullSpan, err := keyspace.TableRowSpan(uint64(ev.t.Def.ID), ev.kt.Scope())
				if err != nil {
					p.trueBM.release()
					return bitmapEvalPair{}, err
				}
				if err := ev.tx.RecordReadRange(e.Source, fullSpan.Start, fullSpan.End); err != nil {
					p.trueBM.release()
					return bitmapEvalPair{}, err
				}
				live, err := ev.getLiveRows(e.Source)
				if err != nil {
					p.trueBM.release()
					return bitmapEvalPair{}, err
				}
				p.falseBM, err = live.cloneInto(ev.scope)
				if err != nil {
					p.trueBM.release()
					return bitmapEvalPair{}, err
				}
			}
		}
		return p, nil
	}

	trueBM := newTrackedBitmap(ev.scope)
	var covered []keyspace.Span
	err := e.KeyRange.ranges(ev.t, ev.acct, func(span keyspace.Span) error {
		if needFalse && !e.KeyUnknown {
			covered = append(covered, span)
		}
		return ev.tx.Scan(e.Source, span.Start, span.End, func(key, value []byte) error {
			n := len(key) + len(value)
			ev.scannedBytes += int64(n)
			if err := ev.acct.Pass(n); err != nil {
				return err
			}
			rowID, _, err := decodeRowIDPrefix(ev.t.Def.ID, value)
			if err != nil {
				return err
			}
			if rowID == 0 {
				return fmt.Errorf("scanplan.BitmapPK on table %d: table_row value has no row ID prefix", ev.t.Def.ID)
			}
			trueBM.bm.Add(rowID)
			return trueBM.sync()
		})
	})
	if err != nil {
		trueBM.release()
		return bitmapEvalPair{}, err
	}

	var falseBM *trackedBitmap
	if needFalse {
		if e.KeyUnknown {
			falseBM = newTrackedBitmap(ev.scope)
		} else {
			if err := ev.recordComplementaryTableRowSpans(e.Source, covered); err != nil {
				trueBM.release()
				return bitmapEvalPair{}, err
			}
			live, err := ev.getLiveRows(e.Source)
			if err != nil {
				trueBM.release()
				return bitmapEvalPair{}, err
			}
			falseBM, err = live.cloneInto(ev.scope)
			if err != nil {
				trueBM.release()
				return bitmapEvalPair{}, err
			}
			if !trueBM.bm.IsEmpty() {
				falseBM.bm.AndNot(trueBM.bm)
				if err := falseBM.sync(); err != nil {
					trueBM.release()
					falseBM.release()
					return bitmapEvalPair{}, err
				}
			}
		}
	}
	if !needTrue {
		trueBM.release()
		trueBM = nil
	}
	return bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}, nil
}

func (ev *bitmapEvaluator) recordComplementaryTableRowSpans(src catalog.ReadSource, covered []keyspace.Span) error {
	full, err := keyspace.TableRowSpan(uint64(ev.t.Def.ID), ev.kt.Scope())
	if err != nil {
		return err
	}
	cur := full.Start
	for _, cs := range covered {
		if bytes.Compare(cur, cs.Start) < 0 {
			if err := ev.tx.RecordReadRange(src, cur, cs.Start); err != nil {
				return err
			}
		}
		if bytes.Compare(cs.End, cur) > 0 {
			cur = cs.End
		}
	}
	if bytes.Compare(cur, full.End) < 0 {
		if err := ev.tx.RecordReadRange(src, cur, full.End); err != nil {
			return err
		}
	}
	return nil
}

// evalBitmapPairOnTable evaluates expr on target table t returning (trueBM, falseBM)
// tracked in scope and updating *scannedBytes.
func evalBitmapPairOnTable(tx ReverseTxn, acct, scope *account.Statement, t Table, expr *BitmapExpr, needTrue, needFalse bool, scannedBytes *int64) (bitmapEvalPair, error) {
	if expr == nil {
		return bitmapEvalPair{}, fmt.Errorf("evaluate bitmap expression on table %d: expression is nil", t.Def.ID)
	}
	if t.EveryTenant() {
		return bitmapEvalPair{}, fmt.Errorf("evaluate bitmap expression on table %d: tenanted table requires a tenant ID", t.Def.ID)
	}
	kt, err := keyTenant(t.Def, t.Tenant)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	specList, err := bitmapIndexSpecs(t.Def)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	specs := make(map[uint32]bitmapIndexSpec, len(specList))
	for _, s := range specList {
		specs[uint32(s.id)] = s
	}
	sub := &bitmapEvaluator{
		tx:       tx,
		acct:     acct,
		scope:    scope,
		t:        t,
		kt:       kt,
		specs:    specs,
		nullRows: map[uint32]*trackedBitmap{},
	}
	pair, err := sub.eval(expr, needTrue, needFalse)
	if scannedBytes != nil {
		*scannedBytes += sub.scannedBytes
	}
	return pair, err
}
