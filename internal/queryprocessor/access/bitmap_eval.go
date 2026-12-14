package access

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// BitmapExprKind identifies a node in a single-column bitmap predicate tree.
type BitmapExprKind uint8

const (
	// BitmapEq matches <col> = Value on a scalar or REF indexed column.
	BitmapEq BitmapExprKind = iota + 1
	// BitmapIn matches <col> IN (Values...) on a scalar or REF indexed column.
	BitmapIn
	// BitmapRange matches Lower/Upper bounds on a scalar or REF indexed column.
	BitmapRange
	// BitmapIsNull matches <col> IS NULL on any indexed column.
	BitmapIsNull
	// BitmapIsNotNull matches <col> IS NOT NULL on any indexed column.
	BitmapIsNotNull
	// BitmapHas matches has(<col>, Value) on an indexed Array(T) column.
	BitmapHas
	// BitmapHasAny matches has_any(<col>, Values) on an indexed Array(T) column.
	BitmapHasAny
	// BitmapHasAll matches has_all(<col>, Values) on an indexed Array(T) column.
	BitmapHasAll
	// BitmapAnd combines Children with 3-valued SQL AND.
	BitmapAnd
	// BitmapOr combines Children with 3-valued SQL OR.
	BitmapOr
	// BitmapNot negates Children[0] with 3-valued SQL NOT.
	BitmapNot
	// BitmapAllRows returns (LiveRows, LiveRows) as a conservative fallback
	// when evaluating a fixed bound expression fails at runtime, deferring
	// short-circuit error semantics to per-row WHERE evaluation.
	BitmapAllRows
	// BitmapPK evaluates a PRIMARY_KEY equality, IN, range, or composite PK
	// prefix condition into a row_id bitmap by scanning matching table_row
	// spans and reading only the [0x00, uvarint(row_id)] prefix.
	BitmapPK
	// BitmapLink evaluates a single- or multi-hop cross-link predicate into a
	// row_id bitmap on the origin table with 3-valued logic on Nullable links.
	BitmapLink
	// BitmapIsTrue is Children[0] IS TRUE: TRUE where Children[0] is TRUE,
	// and FALSE on every other live row, which it reads under Source.
	BitmapIsTrue
)

// LinkColumnAccess describes one constituent column of a LINK on a table:
// either a single-column bitmap index (IndexID > 0), the sole column of a
// 1-column PRIMARY KEY (IsSolePK == true), or the tenant column of the table
// (IsTenantKey == true), whose value in every row of the tenant of the table
// is that tenant.
type LinkColumnAccess struct {
	ColPos      int
	IndexID     uint32
	Source      catalog.ReadSource
	IsSolePK    bool
	IsTenantKey bool
	Nullable    bool
}

// BitmapLinkHop describes one LINK hop from Origin to Target for cross-link
// WHERE evaluation, adaptive lazy probing, and key-ordered pagination.
type BitmapLinkHop struct {
	Link           catalog.Link
	Origin         Table
	Target         Table
	PKPrefix       bool
	PKSource       catalog.ReadSource
	Cols           []LinkColumnAccess
	TargetPKSource catalog.ReadSource
	Nullable       bool
}

// UniqueTargetPred evaluates a predicate on a 0-bitmap-index target table using
// a UNIQUE constraint, yielding exact matching target PK tuples directly.
type UniqueTargetPred struct {
	Range   Range
	Source  catalog.ReadSource
	Empty   bool
	Unknown bool
	IsNull  bool
	AllRows bool
}

// BitmapLinkExpr describes a cross-link predicate along a chain of one or more
// LINK hops (Hops[0]: S -> T1, ..., Hops[k-1]: T_{k-1} -> Tk).
type BitmapLinkExpr struct {
	Hops         []BitmapLinkHop
	TargetExpr   *BitmapExpr
	TargetUnique *UniqueTargetPred
	IsNull       bool
}

// AdaptiveLinkPred is a top-level AND cross-link conjunct (possibly negated
// with Not=true) evaluated adaptively by comparing |B_local| vs |B_target|.
type AdaptiveLinkPred struct {
	Link BitmapLinkExpr
	Not  bool
}

// BitmapExpr is a node in a 3-valued single-column bitmap predicate tree.
type BitmapExpr struct {
	Kind BitmapExprKind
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
	// the others.
	NullUnknown bool
	// Lower and Upper hold range bounds for BitmapRange.
	Lower, Upper []Bound
	// PKRange, PKEmpty, and PKUnknown configure BitmapPK leaves.
	PKRange   Range
	PKEmpty   bool
	PKUnknown bool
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
	case BitmapNot:
		if len(e.Children) != 1 {
			return bitmapEvalPair{}, fmt.Errorf("evaluate BitmapNot: got %d children, want 1", len(e.Children))
		}
		child, err := ev.eval(e.Children[0], needFalse, needTrue)
		if err != nil {
			return bitmapEvalPair{}, err
		}
		return bitmapEvalPair{trueBM: child.falseBM, falseBM: child.trueBM}, nil

	case BitmapAnd:
		return ev.evalAnd(e.Children, needTrue, needFalse)

	case BitmapOr:
		return ev.evalOr(e.Children, needTrue, needFalse)

	case BitmapEq:
		return ev.evalEq(e, needTrue, needFalse)

	case BitmapIn:
		return ev.evalIn(e, needTrue, needFalse)

	case BitmapRange:
		return ev.evalRange(e, needTrue, needFalse)

	case BitmapIsNull:
		return ev.evalIsNull(e, needTrue, needFalse)

	case BitmapIsNotNull:
		return ev.evalIsNotNull(e, needTrue, needFalse)

	case BitmapHas:
		return ev.evalHas(e, needTrue, needFalse)

	case BitmapHasAny:
		return ev.evalHasAny(e, needTrue, needFalse)

	case BitmapHasAll:
		return ev.evalHasAll(e, needTrue, needFalse)

	case BitmapAllRows:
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

	case BitmapPK:
		return ev.evalPK(e, needTrue, needFalse)

	case BitmapLink:
		return ev.evalLink(e.Link, needTrue, needFalse)

	case BitmapIsTrue:
		return ev.evalIsTrue(e, needTrue, needFalse)

	default:
		return bitmapEvalPair{}, fmt.Errorf("evaluate bitmap expression: unknown kind %d", e.Kind)
	}
}

func (ev *bitmapEvaluator) evalAnd(children []*BitmapExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	if len(children) == 0 {
		return bitmapEvalPair{}, fmt.Errorf("evaluate BitmapAnd: no children")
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
		return bitmapEvalPair{}, fmt.Errorf("evaluate BitmapOr: no children")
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
		return bitmapEvalPair{}, fmt.Errorf("BitmapEq cannot target Array index %s", spec.what)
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
		return bitmapEvalPair{}, fmt.Errorf("BitmapIn cannot target Array index %s", spec.what)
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
		return bitmapEvalPair{}, fmt.Errorf("BitmapRange cannot target Array index %s", spec.what)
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
		toEntryBounds := func(bs []Bound) ([]keyspace.EntryBound, error) {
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
		return bitmapEvalPair{}, fmt.Errorf("evaluate BitmapIsTrue: got %d children, want 1", len(e.Children))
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
		return bitmapEvalPair{}, fmt.Errorf("BitmapHas requires an Array index, got %s", spec.what)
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
		return bitmapEvalPair{}, fmt.Errorf("BitmapHasAny requires an Array index, got %s", spec.what)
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
		return bitmapEvalPair{}, fmt.Errorf("BitmapHasAll requires an Array index, got %s", spec.what)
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
	if e.PKEmpty {
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = newTrackedBitmap(ev.scope)
		}
		if needFalse {
			if e.PKUnknown {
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
	err := e.PKRange.ranges(ev.t, ev.acct, func(span keyspace.Span) error {
		if needFalse && !e.PKUnknown {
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
				return fmt.Errorf("BitmapPK on table %d: table_row value has no row ID prefix", ev.t.Def.ID)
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
		if e.PKUnknown {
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

// evalLink evaluates a single- or multi-hop BitmapLinkExpr into a 3-valued
// (trueBM, falseBM) pair on ev.t using pull-back from the final target table.
func (ev *bitmapEvaluator) evalLink(le *BitmapLinkExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	if le == nil || len(le.Hops) == 0 {
		return bitmapEvalPair{}, fmt.Errorf("evaluate BitmapLink on table %d: empty hop chain", ev.t.Def.ID)
	}
	lastHop := le.Hops[len(le.Hops)-1]
	target := lastHop.Target

	var truePKs, falsePKs [][]types.Value
	var err error
	if le.TargetUnique != nil {
		truePKs, falsePKs, err = evalUniqueTargetPKs(ev.tx, ev.acct, ev.scope, target, le.TargetUnique, needTrue, needFalse, &ev.scannedBytes)
		if err != nil {
			return bitmapEvalPair{}, err
		}
	} else {
		pair, err := evalBitmapPairOnTable(ev.tx, ev.acct, ev.scope, target, le.TargetExpr, needTrue, needFalse, &ev.scannedBytes)
		if err != nil {
			return bitmapEvalPair{}, err
		}
		if needTrue && pair.trueBM != nil {
			truePKs, err = extractPKsFromBitmap(ev.tx, ev.acct, ev.scope, target, lastHop.TargetPKSource, pair.trueBM.bm, &ev.scannedBytes)
			pair.trueBM.release()
			if err != nil {
				pair.falseBM.release()
				return bitmapEvalPair{}, err
			}
		} else {
			pair.trueBM.release()
		}
		if needFalse && pair.falseBM != nil {
			falsePKs, err = extractPKsFromBitmap(ev.tx, ev.acct, ev.scope, target, lastHop.TargetPKSource, pair.falseBM.bm, &ev.scannedBytes)
			pair.falseBM.release()
			if err != nil {
				return bitmapEvalPair{}, err
			}
		} else {
			pair.falseBM.release()
		}
	}

	// Pull back hop by hop from len(Hops)-1 down to 0.
	for i := len(le.Hops) - 1; i >= 0; i-- {
		hop := le.Hops[i]
		if i > 0 && !catalog.HasBitmapIndexes(hop.Origin.Def) {
			var nextTrue, nextFalse [][]types.Value
			if needTrue {
				nextTrue, err = pullBackHopToPKs(ev.tx, ev.acct, ev.scope, hop, truePKs, &ev.scannedBytes)
				if err != nil {
					return bitmapEvalPair{}, err
				}
			}
			if needFalse {
				nextFalse, err = pullBackHopToPKs(ev.tx, ev.acct, ev.scope, hop, falsePKs, &ev.scannedBytes)
				if err != nil {
					return bitmapEvalPair{}, err
				}
			}
			truePKs, falsePKs = nextTrue, nextFalse
			continue
		}
		hopScope := ev.scope
		if i > 0 {
			hopScope = ev.acct.Scope()
		}
		var hopTrue, hopFalse *trackedBitmap
		if needTrue {
			hopTrue, err = pullBackHop(ev.tx, ev.acct, hopScope, hop, truePKs, &ev.scannedBytes)
			if err != nil {
				if i > 0 {
					hopScope.Release()
				}
				return bitmapEvalPair{}, err
			}
			if le.IsNull && hop.Nullable {
				if err := unionUnsetLinkRows(ev.tx, ev.acct, hop, hopTrue, &ev.scannedBytes); err != nil {
					hopTrue.release()
					if i > 0 {
						hopScope.Release()
					}
					return bitmapEvalPair{}, err
				}
			}
		}
		if needFalse {
			hopFalse, err = pullBackHop(ev.tx, ev.acct, hopScope, hop, falsePKs, &ev.scannedBytes)
			if err != nil {
				hopTrue.release()
				if i > 0 {
					hopScope.Release()
				}
				return bitmapEvalPair{}, err
			}
		}
		if i == 0 {
			return bitmapEvalPair{trueBM: hopTrue, falseBM: hopFalse}, nil
		}
		prevTargetPKSource := le.Hops[i-1].TargetPKSource
		truePKs, falsePKs = nil, nil
		if needTrue && hopTrue != nil {
			truePKs, err = extractPKsFromBitmap(ev.tx, ev.acct, ev.scope, hop.Origin, prevTargetPKSource, hopTrue.bm, &ev.scannedBytes)
			hopTrue.release()
			if err != nil {
				hopFalse.release()
				hopScope.Release()
				return bitmapEvalPair{}, err
			}
		}
		if needFalse && hopFalse != nil {
			falsePKs, err = extractPKsFromBitmap(ev.tx, ev.acct, ev.scope, hop.Origin, prevTargetPKSource, hopFalse.bm, &ev.scannedBytes)
			hopFalse.release()
			if err != nil {
				hopScope.Release()
				return bitmapEvalPair{}, err
			}
		}
		hopScope.Release()
	}
	return bitmapEvalPair{}, nil
}

// extractPKsFromBitmap converts each row_id in bm on table t into its decoded
// primary-key value tuple via row_id_map, charging held tuples against scope.
func extractPKsFromBitmap(tx ReverseTxn, acct, scope *account.Statement, t Table, pkSrc catalog.ReadSource, bm *bitmap.RoaringBitmap, scannedBytes *int64) ([][]types.Value, error) {
	if bm == nil || bm.IsEmpty() {
		return nil, nil
	}
	kt, err := keyTenant(t.Def, t.Tenant)
	if err != nil {
		return nil, err
	}
	tableID := uint64(t.Def.ID)
	rowPrefix, err := keyspace.TableRowPrefix(tableID, kt)
	if err != nil {
		return nil, err
	}
	dec := t.rowDecoder()
	if dec.err != nil {
		return nil, dec.err
	}
	pkPositions := make([]int, len(t.Def.PrimaryKey.Columns))
	for i, id := range t.Def.PrimaryKey.Columns {
		pos, _ := t.Def.ColumnIndex(id)
		pkPositions[i] = pos
	}

	out := make([][]types.Value, 0, min(bm.Cardinality(), 1024))
	var loopErr error
	bm.ForEach(func(rowID uint64) bool {
		mapKey, err := keyspace.RowIdMapKey(tableID, kt, rowID)
		if err != nil {
			loopErr = err
			return false
		}
		pkBytes, found, err := tx.Get(pkSrc, mapKey)
		if err != nil {
			loopErr = err
			return false
		}
		if !found {
			loopErr = fmt.Errorf("cross-link pull-back on table %d: row ID %d missing from row_id_map", t.Def.ID, rowID)
			return false
		}
		n := len(mapKey) + len(pkBytes)
		if scannedBytes != nil {
			*scannedBytes += int64(n)
		}
		if err := acct.Pass(n); err != nil {
			loopErr = err
			return false
		}
		rowKey := make([]byte, len(rowPrefix)+len(pkBytes))
		copy(rowKey, rowPrefix)
		copy(rowKey[len(rowPrefix):], pkBytes)
		fullRow, err := dec.decodeKey(t.Def, rowKey)
		if err != nil {
			loopErr = err
			return false
		}
		pkVals := make([]types.Value, len(pkPositions))
		for i, pos := range pkPositions {
			pkVals[i] = fullRow[pos]
		}
		if err := scope.Hold(account.ValuesMemorySize(pkVals)); err != nil {
			loopErr = err
			return false
		}
		out = append(out, pkVals)
		return true
	})
	if loopErr != nil {
		return nil, loopErr
	}
	return out, nil
}

// evalUniqueTargetPKs scans a 0-bitmap-index target table's UNIQUE constraint
// to produce exact matching (truePKs, falsePKs) primary-key tuples directly.
func evalUniqueTargetPKs(tx ReverseTxn, acct, scope *account.Statement, target Table, pred *UniqueTargetPred, needTrue, needFalse bool, scannedBytes *int64) (truePKs, falsePKs [][]types.Value, err error) {
	e, err := target.entryKeysOf(pred.Range.Key)
	if err != nil {
		return nil, nil, err
	}
	dec := target.rowDecoder()
	if dec.err != nil {
		return nil, nil, dec.err
	}
	pkPositions := make([]int, len(target.Def.PrimaryKey.Columns))
	for i, id := range target.Def.PrimaryKey.Columns {
		pos, _ := target.Def.ColumnIndex(id)
		pkPositions[i] = pos
	}
	scanSpanPKs := func(span keyspace.Span, seen map[string]struct{}, dst *[][]types.Value) error {
		return tx.Scan(pred.Source, span.Start, span.End, func(key, value []byte) error {
			n := len(key) + len(value)
			if scannedBytes != nil {
				*scannedBytes += int64(n)
			}
			if err := acct.Pass(n); err != nil {
				return err
			}
			rowKey, _, err := e.decodeEntry(key)
			if err != nil {
				return err
			}
			if _, dup := seen[string(rowKey)]; dup {
				return nil
			}
			fullRow, err := dec.decodeKey(target.Def, rowKey)
			if err != nil {
				return err
			}
			pkVals := make([]types.Value, len(pkPositions))
			for i, pos := range pkPositions {
				pkVals[i] = fullRow[pos]
			}
			if err := scope.Hold(account.HashEntryOverhead + len(rowKey) + account.ValuesMemorySize(pkVals)); err != nil {
				return err
			}
			seen[string(rowKey)] = struct{}{}
			*dst = append(*dst, pkVals)
			return nil
		})
	}

	var covered []keyspace.Span
	if !pred.Empty {
		trueSeen := map[string]struct{}{}
		err = pred.Range.ranges(target, acct, func(span keyspace.Span) error {
			if needFalse && !pred.Unknown && !pred.IsNull {
				covered = append(covered, span)
			}
			if needTrue {
				return scanSpanPKs(span, trueSeen, &truePKs)
			}
			return nil
		})
		if err != nil {
			return nil, nil, err
		}
	}

	if needFalse && !pred.Unknown {
		nonNull, err := e.between(nil, nil, nil)
		if err != nil {
			return nil, nil, err
		}
		falseSeen := map[string]struct{}{}
		if pred.IsNull || pred.Empty {
			if err := scanSpanPKs(nonNull, falseSeen, &falsePKs); err != nil {
				return nil, nil, err
			}
		} else {
			cur := nonNull.Start
			for _, cs := range covered {
				if bytes.Compare(cur, cs.Start) < 0 {
					if err := scanSpanPKs(keyspace.Span{Start: cur, End: cs.Start}, falseSeen, &falsePKs); err != nil {
						return nil, nil, err
					}
				}
				if bytes.Compare(cs.End, cur) > 0 {
					cur = cs.End
				}
			}
			if bytes.Compare(cur, nonNull.End) < 0 {
				if err := scanSpanPKs(keyspace.Span{Start: cur, End: nonNull.End}, falseSeen, &falsePKs); err != nil {
					return nil, nil, err
				}
			}
		}
	}
	return truePKs, falsePKs, nil
}

// encodeLinkTupleKey encodes a slice of already-encoded bitmap scalar values
// into a length-prefixed canonical key for exact composite tuple matching.
func encodeLinkTupleKey(encVals [][]byte) string {
	total := 0
	for _, b := range encVals {
		total += binary.MaxVarintLen64 + len(b)
	}
	buf := make([]byte, 0, total)
	for _, b := range encVals {
		buf = binary.AppendUvarint(buf, uint64(len(b)))
		buf = append(buf, b...)
	}
	return string(buf)
}

// encodeValuesAsBitmapScalars encodes a PK tuple using the same scalar bitmap
// representation stored in 0x01 reverse entries.
func encodeValuesAsBitmapScalars(hop BitmapLinkHop, vals []types.Value) ([][]byte, bool, error) {
	enc := make([][]byte, len(hop.Cols))
	for i, col := range hop.Cols {
		if col.IsTenantKey {
			continue
		}
		colType := hop.Origin.Def.Columns[col.ColPos].Type
		v := vals[i]
		if v.IsNull() || !keyHolds(colType, v) {
			return nil, false, nil
		}
		kv, err := keyValue(colType, v)
		if err != nil {
			return nil, false, err
		}
		b, err := keyspace.EncodeBitmapValue(keyspace.BitmapOf(kv))
		if err != nil {
			return nil, false, err
		}
		enc[i] = b
	}
	return enc, true, nil
}

// tenantValue returns the value of the tenant column of t in the rows of its
// tenant t.Tenant, or NULL when t has no tenant column.
func (t Table) tenantValue() (types.Value, error) {
	if !t.Def.HasTenant() {
		return types.Null(), nil
	}
	pos, found := t.Def.ColumnIndex(t.Def.TenantColumn)
	if !found {
		return types.Value{}, fmt.Errorf("the table %d has the tenant column ID %d, which is no column of the table", t.Def.ID, t.Def.TenantColumn)
	}
	c := t.Def.Columns[pos]
	v, ok := t.Tenant.Value(c.Type.ValueType().Kind())
	if !ok {
		return types.Value{}, fmt.Errorf("the tenant of a read of the table %d is no value of the tenant column %q of the type %s", t.Def.ID, c.Name, c.Type)
	}
	return v, nil
}

// linkTenantHolds reports whether a row of the tenant of hop.Origin can point
// to the target row whose primary key has the values vals: the value of each
// constituent column that is the tenant column of hop.Origin is tenantVal,
// from tenantValue.
func linkTenantHolds(hop BitmapLinkHop, tenantVal types.Value, vals []types.Value) bool {
	for i, col := range hop.Cols {
		if col.IsTenantKey && (vals[i].IsNull() || !types.Equal(vals[i], tenantVal)) {
			return false
		}
	}
	return true
}

// linkKeySpan returns the range of the keys of the rows of hop.Origin, a hop
// with PKPrefix, that point to the target row whose primary key has the
// values vals, and false when no row of the tenant of hop.Origin can point
// to that row. tenantVal is from tenantValue.
func linkKeySpan(hop BitmapLinkHop, tenantVal types.Value, vals []types.Value) (keyspace.Span, bool, error) {
	def := hop.Origin.Def
	for i, col := range hop.Cols {
		if vals[i].IsNull() || !keyHolds(def.Columns[col.ColPos].Type, vals[i]) {
			return keyspace.Span{}, false, nil
		}
	}
	if !linkTenantHolds(hop, tenantVal, vals) {
		return keyspace.Span{}, false, nil
	}
	prefix := def.LinkKeyPrefix(hop.Link)
	pk := make([]types.Value, len(prefix))
	for i, li := range prefix {
		pk[i] = tenantVal
		if li >= 0 {
			pk[i] = vals[li]
		}
	}
	sp, err := hop.Origin.keySpan(pk)
	return sp, err == nil, err
}

// pullBackHop maps a slice of non-NULL target PK tuples back across hop into a
// row_id bitmap on hop.Origin (which must have HasBitmapIndexes(hop.Origin.Def)).
// When hop is a non-PK-prefix composite link and len(targetPKs) > 1, exact
// composite tuple equality is verified against targetPKs to eliminate
// cross-product false positives across constituent columns.
func pullBackHop(tx ReverseTxn, acct, scope *account.Statement, hop BitmapLinkHop, targetPKs [][]types.Value, scannedBytes *int64) (*trackedBitmap, error) {
	out := newTrackedBitmap(scope)
	if len(targetPKs) == 0 {
		return out, nil
	}
	origin := hop.Origin
	kt, err := keyTenant(origin.Def, origin.Tenant)
	if err != nil {
		out.release()
		return nil, err
	}
	tenantVal, err := origin.tenantValue()
	if err != nil {
		out.release()
		return nil, err
	}
	if slices.ContainsFunc(hop.Cols, func(c LinkColumnAccess) bool { return c.IsTenantKey }) {
		targetPKs = slices.DeleteFunc(slices.Clone(targetPKs), func(vals []types.Value) bool {
			return !linkTenantHolds(hop, tenantVal, vals)
		})
		if len(targetPKs) == 0 {
			return out, nil
		}
	}
	tableID := uint64(origin.Def.ID)

	if hop.PKPrefix {
		spans := make([]keyspace.Span, 0, len(targetPKs))
		for _, pkVals := range targetPKs {
			sp, ok, err := linkKeySpan(hop, tenantVal, pkVals)
			if err != nil {
				out.release()
				return nil, err
			}
			if ok {
				spans = append(spans, sp)
			}
		}
		slices.SortFunc(spans, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
		spans = slices.CompactFunc(spans, func(a, b keyspace.Span) bool { return bytes.Equal(a.Start, b.Start) })
		for _, sp := range spans {
			err := tx.Scan(hop.PKSource, sp.Start, sp.End, func(key, value []byte) error {
				n := len(key) + len(value)
				if scannedBytes != nil {
					*scannedBytes += int64(n)
				}
				if err := acct.Pass(n); err != nil {
					return err
				}
				rowID, _, err := decodeRowIDPrefix(origin.Def.ID, value)
				if err != nil {
					return err
				}
				out.bm.Add(rowID)
				return out.sync()
			})
			if err != nil {
				out.release()
				return nil, err
			}
		}
		return out, nil
	}

	// Non-PK-prefix link: check whether any constituent column is the sole
	// column of a 1-column PK on Origin.
	solePKIdx := -1
	for i, col := range hop.Cols {
		if col.IsSolePK {
			solePKIdx = i
			break
		}
	}
	if solePKIdx >= 0 {
		type pkProbe struct {
			rowKey []byte
			vals   []types.Value
		}
		tupleScope := acct.Scope()
		defer tupleScope.Release()
		targetSet := map[string]struct{}{}
		probes := make([]pkProbe, 0, len(targetPKs))
		seenKey := map[string]struct{}{}
		for _, pkVals := range targetPKs {
			enc, ok, err := encodeValuesAsBitmapScalars(hop, pkVals)
			if err != nil {
				out.release()
				return nil, err
			}
			if !ok {
				continue
			}
			tk := encodeLinkTupleKey(enc)
			if _, exists := targetSet[tk]; !exists {
				if err := tupleScope.Hold(account.HashEntryOverhead + len(tk)); err != nil {
					out.release()
					return nil, err
				}
				targetSet[tk] = struct{}{}
			}
			rk, err := rowKey(origin.Def, kt, []types.Value{pkVals[solePKIdx]})
			if err != nil {
				out.release()
				return nil, err
			}
			if _, dup := seenKey[string(rk)]; dup {
				continue
			}
			seenKey[string(rk)] = struct{}{}
			probes = append(probes, pkProbe{rowKey: rk, vals: pkVals})
		}
		slices.SortFunc(probes, func(a, b pkProbe) int { return bytes.Compare(a.rowKey, b.rowKey) })
		for _, pr := range probes {
			val, found, err := tx.Get(hop.PKSource, pr.rowKey)
			if err != nil {
				out.release()
				return nil, err
			}
			n := len(pr.rowKey) + len(val)
			if scannedBytes != nil {
				*scannedBytes += int64(n)
			}
			if err := acct.Pass(n); err != nil {
				out.release()
				return nil, err
			}
			if !found {
				continue
			}
			rowVals, rowID, err := origin.DecodeRowWithID(pr.rowKey, val)
			if err != nil {
				out.release()
				return nil, err
			}
			rowColVals := make([]types.Value, len(hop.Cols))
			hasNull := false
			for j, col := range hop.Cols {
				if rowVals[col.ColPos].IsNull() {
					hasNull = true
					break
				}
				rowColVals[j] = rowVals[col.ColPos]
			}
			if hasNull {
				continue
			}
			enc, ok, err := encodeValuesAsBitmapScalars(hop, rowColVals)
			if err != nil {
				out.release()
				return nil, err
			}
			if !ok {
				continue
			}
			if _, match := targetSet[encodeLinkTupleKey(enc)]; match {
				out.bm.Add(rowID)
				if err := out.sync(); err != nil {
					out.release()
					return nil, err
				}
			}
		}
		return out, nil
	}

	// All constituent columns have single-column bitmap indexes.
	workScope := acct.Scope()
	defer workScope.Release()

	var acc *trackedBitmap
	defer func() { acc.release() }()

	indexed := 0
	for j, col := range hop.Cols {
		if col.IsTenantKey {
			continue
		}
		indexed++
		colType := origin.Def.Columns[col.ColPos].Type
		valKind, ok := keyKinds[colType.ValueType().Kind()]
		if !ok {
			out.release()
			return nil, fmt.Errorf("cross-link pull-back on table %d: unsupported column type %s", origin.Def.ID, colType)
		}
		spans := make([]keyspace.Span, 0, len(targetPKs))
		for _, pkVals := range targetPKs {
			v := pkVals[j]
			if v.IsNull() || !keyHolds(colType, v) {
				continue
			}
			kv, err := keyValue(colType, v)
			if err != nil {
				out.release()
				return nil, err
			}
			sp, err := keyspace.BitmapForwardValueSpan(tableID, uint64(col.IndexID), kt, keyspace.BitmapOf(kv))
			if err != nil {
				out.release()
				return nil, err
			}
			spans = append(spans, sp)
		}
		slices.SortFunc(spans, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
		spans = slices.CompactFunc(spans, func(a, b keyspace.Span) bool { return bytes.Equal(a.Start, b.Start) })
		if len(spans) == 0 {
			return out, nil
		}
		cur := newTrackedBitmap(workScope)
		for _, sp := range spans {
			err := tx.Scan(col.Source, sp.Start, sp.End, func(key, value []byte) error {
				n := len(key) + len(value)
				if scannedBytes != nil {
					*scannedBytes += int64(n)
				}
				if err := acct.Pass(n); err != nil {
					return err
				}
				_, _, _, _, chunkID, err := keyspace.DecodeBitmapForwardKey(key, origin.Def.TenantTypeID(), valKind)
				if err != nil {
					return err
				}
				if err := cur.bm.AddChunk(chunkID, value); err != nil {
					return err
				}
				return cur.sync()
			})
			if err != nil {
				cur.release()
				out.release()
				return nil, err
			}
		}
		if acc == nil {
			acc = cur
		} else {
			acc.bm.And(cur.bm)
			cur.release()
			if err := acc.sync(); err != nil {
				out.release()
				return nil, err
			}
		}
		if acc.bm.IsEmpty() {
			return out, nil
		}
	}

	// Verify exact composite tuple equality when more than one column has an
	// index and len(targetPKs) > 1 so cross-product false positives across
	// separate single-column bitmaps are eliminated.
	if indexed > 1 && len(targetPKs) > 1 {
		targetSet := make(map[string]struct{}, len(targetPKs))
		for _, pkVals := range targetPKs {
			enc, ok, err := encodeValuesAsBitmapScalars(hop, pkVals)
			if err != nil {
				out.release()
				return nil, err
			}
			if !ok {
				continue
			}
			tk := encodeLinkTupleKey(enc)
			if _, exists := targetSet[tk]; !exists {
				if err := workScope.Hold(account.HashEntryOverhead + len(tk)); err != nil {
					out.release()
					return nil, err
				}
				targetSet[tk] = struct{}{}
			}
		}
		encVals := make([][]byte, len(hop.Cols))
		var verifyErr error
		acc.bm.ForEach(func(rowID uint64) bool {
			for j, col := range hop.Cols {
				if col.IsTenantKey {
					continue
				}
				revKey, err := keyspace.BitmapReverseKey(tableID, uint64(col.IndexID), kt, rowID)
				if err != nil {
					verifyErr = err
					return false
				}
				val, found, err := tx.Get(col.Source, revKey)
				if err != nil {
					verifyErr = err
					return false
				}
				if !found {
					verifyErr = fmt.Errorf("cross-link composite verify on table %d: row ID %d missing 0x01 entry in index %d", origin.Def.ID, rowID, col.IndexID)
					return false
				}
				n := len(revKey) + len(val)
				if scannedBytes != nil {
					*scannedBytes += int64(n)
				}
				if err := acct.Pass(n); err != nil {
					verifyErr = err
					return false
				}
				if len(val) == 1 && val[0] == 0x01 {
					return true
				}
				encVals[j] = val
			}
			if _, match := targetSet[encodeLinkTupleKey(encVals)]; match {
				out.bm.Add(rowID)
				if err := out.sync(); err != nil {
					verifyErr = err
					return false
				}
			}
			return true
		})
		if verifyErr != nil {
			out.release()
			return nil, verifyErr
		}
		return out, nil
	}

	out.bm.Or(acc.bm)
	if err := out.sync(); err != nil {
		out.release()
		return nil, err
	}
	return out, nil
}

// unionUnsetLinkRows adds every row_id of hop.Origin where at least one
// nullable constituent column of hop is NULL into dst.
func unionUnsetLinkRows(tx ReverseTxn, acct *account.Statement, hop BitmapLinkHop, dst *trackedBitmap, scannedBytes *int64) error {
	if !hop.Nullable || hop.PKPrefix {
		return nil
	}
	origin := hop.Origin
	kt, err := keyTenant(origin.Def, origin.Tenant)
	if err != nil {
		return err
	}
	tableID := uint64(origin.Def.ID)
	for _, col := range hop.Cols {
		if !col.Nullable || col.IndexID == 0 {
			continue
		}
		colType := origin.Def.Columns[col.ColPos].Type
		valKind, ok := keyKinds[colType.ValueType().Kind()]
		if !ok {
			return fmt.Errorf("unset link rows on table %d: unsupported column type %s", origin.Def.ID, colType)
		}
		span, err := keyspace.BitmapForwardValueSpan(tableID, uint64(col.IndexID), kt, keyspace.BitmapNull())
		if err != nil {
			return err
		}
		err = tx.Scan(col.Source, span.Start, span.End, func(key, value []byte) error {
			n := len(key) + len(value)
			if scannedBytes != nil {
				*scannedBytes += int64(n)
			}
			if err := acct.Pass(n); err != nil {
				return err
			}
			_, _, _, _, chunkID, err := keyspace.DecodeBitmapForwardKey(key, origin.Def.TenantTypeID(), valKind)
			if err != nil {
				return err
			}
			if err := dst.bm.AddChunk(chunkID, value); err != nil {
				return err
			}
			return dst.sync()
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// crossLinkNoLocalPullLimit bounds the target cardinality pulled back eagerly
// when the source table has no local bitmap filter, keeping OCC read_record
// well below 4 MiB and allowing LIMIT / page_size early stop on large targets.
const crossLinkNoLocalPullLimit uint64 = 1024

// lazyLinkProbe evaluates a cross-link predicate lazily for candidate origin
// rows using memoized PeekRowID lookups against the pre-evaluated target bitmap.
type lazyLinkProbe struct {
	hops         []BitmapLinkHop
	targetBM     *trackedBitmap
	uniqueKeySet map[string]struct{}
	isNull       bool
	not          bool
	scope        *account.Statement
	originKT     keyspace.Tenant
	tenantVal    types.Value
	targetKTs    []keyspace.Tenant
	colSpecs     []bitmapIndexSpec
	midMemo      []map[string][]types.Value
	finalMemo    map[string]bool
}

func newLazyLinkUniqueProbe(scope *account.Statement, hops []BitmapLinkHop, uniquePKs [][]types.Value, isNull, not bool) (*lazyLinkProbe, error) {
	p, err := newLazyLinkProbe(scope, hops, nil, isNull, not)
	if err != nil {
		return nil, err
	}
	lastIdx := len(hops) - 1
	lastHop := hops[lastIdx]
	set := make(map[string]struct{}, len(uniquePKs))
	for _, pkVals := range uniquePKs {
		tKey, err := rowKey(lastHop.Target.Def, p.targetKTs[lastIdx], pkVals)
		if err != nil {
			return nil, err
		}
		ks := string(tKey)
		if _, exists := set[ks]; !exists {
			if err := scope.Hold(account.HashEntryOverhead + len(ks)); err != nil {
				return nil, err
			}
			set[ks] = struct{}{}
		}
	}
	p.uniqueKeySet = set
	return p, nil
}

// pullBackHopToPKs pulls targetPKs back through a 0-bitmap-index PK-prefix hop
// by scanning hop.Origin's matching table_row prefix spans and decoding PK
// tuples directly from keys without touching row_id or row_id_map.
func pullBackHopToPKs(tx ReverseTxn, acct, scope *account.Statement, hop BitmapLinkHop, targetPKs [][]types.Value, scannedBytes *int64) ([][]types.Value, error) {
	if len(targetPKs) == 0 {
		return nil, nil
	}
	origin := hop.Origin
	tenantVal, err := origin.tenantValue()
	if err != nil {
		return nil, err
	}
	type pkSpan struct {
		span keyspace.Span
	}
	spans := make([]pkSpan, 0, len(targetPKs))
	seenSpan := map[string]struct{}{}
	for _, pkVals := range targetPKs {
		sp, ok, err := linkKeySpan(hop, tenantVal, pkVals)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		sk := string(sp.Start)
		if _, dup := seenSpan[sk]; dup {
			continue
		}
		seenSpan[sk] = struct{}{}
		spans = append(spans, pkSpan{span: sp})
	}
	slices.SortFunc(spans, func(a, b pkSpan) int { return bytes.Compare(a.span.Start, b.span.Start) })
	pkColPos := make([]int, len(origin.Def.PrimaryKey.Columns))
	for i, id := range origin.Def.PrimaryKey.Columns {
		pkColPos[i], _ = origin.Def.ColumnIndex(id)
	}
	dec := origin.rowDecoder()
	var out [][]types.Value
	for _, ps := range spans {
		err := tx.Scan(hop.PKSource, ps.span.Start, ps.span.End, func(key, value []byte) error {
			n := len(key) + len(value)
			if scannedBytes != nil {
				*scannedBytes += int64(n)
			}
			if err := acct.Pass(n); err != nil {
				return err
			}
			fullRow, err := dec.decodeKey(origin.Def, key)
			if err != nil {
				return err
			}
			pkTuple := make([]types.Value, len(pkColPos))
			for i, pos := range pkColPos {
				pkTuple[i] = fullRow[pos]
			}
			if err := scope.Hold(account.ValuesMemorySize(pkTuple)); err != nil {
				return err
			}
			out = append(out, pkTuple)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func newLazyLinkProbe(scope *account.Statement, hops []BitmapLinkHop, targetBM *trackedBitmap, isNull, not bool) (*lazyLinkProbe, error) {
	origin := hops[0].Origin
	originKT, err := keyTenant(origin.Def, origin.Tenant)
	if err != nil {
		return nil, err
	}
	tenantVal, err := origin.tenantValue()
	if err != nil {
		return nil, err
	}
	targetKTs := make([]keyspace.Tenant, len(hops))
	for i, h := range hops {
		kt, err := keyTenant(h.Target.Def, h.Target.Tenant)
		if err != nil {
			return nil, err
		}
		targetKTs[i] = kt
	}
	colSpecs := make([]bitmapIndexSpec, len(hops[0].Cols))
	for i, col := range hops[0].Cols {
		if col.IndexID > 0 {
			spec, err := bitmapIndexByID(origin.Def, col.IndexID)
			if err != nil {
				return nil, err
			}
			colSpecs[i] = spec
		}
	}
	var midMemo []map[string][]types.Value
	if len(hops) > 1 {
		midMemo = make([]map[string][]types.Value, len(hops)-1)
		for i := range midMemo {
			midMemo[i] = map[string][]types.Value{}
		}
	}
	return &lazyLinkProbe{
		hops:      hops,
		targetBM:  targetBM,
		isNull:    isNull,
		not:       not,
		scope:     scope,
		originKT:  originKT,
		tenantVal: tenantVal,
		targetKTs: targetKTs,
		colSpecs:  colSpecs,
		midMemo:   midMemo,
		finalMemo: map[string]bool{},
	}, nil
}

func (p *lazyLinkProbe) release() {
	if p == nil {
		return
	}
	p.targetBM.release()
	p.targetBM = nil
}

// probeRowID tests whether originRowID satisfies p, optionally reusing
// knownFirstVal, the value of hop 0's first constituent column other than the
// tenant column, when streaming that column's forward index.
func (p *lazyLinkProbe) probeRowID(tx ReverseTxn, acct *account.Statement, originRowID uint64, knownFirstVal *types.Value, scannedBytes *int64) (bool, error) {
	hop0 := p.hops[0]
	origin := hop0.Origin
	tableID := uint64(origin.Def.ID)
	vals := make([]types.Value, len(hop0.Cols))

	if hop0.PKPrefix {
		mapKey, err := keyspace.RowIdMapKey(tableID, p.originKT, originRowID)
		if err != nil {
			return false, err
		}
		pkBytes, found, err := tx.Get(hop0.PKSource, mapKey)
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("lazy cross-link probe on table %d: row ID %d missing from row_id_map", origin.Def.ID, originRowID)
		}
		n := len(mapKey) + len(pkBytes)
		if scannedBytes != nil {
			*scannedBytes += int64(n)
		}
		if err := acct.Pass(n); err != nil {
			return false, err
		}
		rowPrefix, err := keyspace.TableRowPrefix(tableID, p.originKT)
		if err != nil {
			return false, err
		}
		rk := make([]byte, len(rowPrefix)+len(pkBytes))
		copy(rk, rowPrefix)
		copy(rk[len(rowPrefix):], pkBytes)
		fullRow, err := origin.rowDecoder().decodeKey(origin.Def, rk)
		if err != nil {
			return false, err
		}
		for i, col := range hop0.Cols {
			vals[i] = fullRow[col.ColPos]
		}
		return p.probeFirstHopVals(tx, acct, vals, scannedBytes)
	}

	for i, col := range hop0.Cols {
		if col.IsTenantKey {
			vals[i] = p.tenantVal
			continue
		}
		if knownFirstVal != nil {
			vals[i] = *knownFirstVal
			knownFirstVal = nil
			if vals[i].IsNull() {
				return p.isNull && !p.not, nil
			}
			continue
		}
		if col.IsSolePK {
			mapKey, err := keyspace.RowIdMapKey(tableID, p.originKT, originRowID)
			if err != nil {
				return false, err
			}
			pkBytes, found, err := tx.Get(hop0.PKSource, mapKey)
			if err != nil {
				return false, err
			}
			if !found {
				return false, fmt.Errorf("lazy cross-link probe on table %d: row ID %d missing from row_id_map", origin.Def.ID, originRowID)
			}
			n := len(mapKey) + len(pkBytes)
			if scannedBytes != nil {
				*scannedBytes += int64(n)
			}
			if err := acct.Pass(n); err != nil {
				return false, err
			}
			rowPrefix, err := keyspace.TableRowPrefix(tableID, p.originKT)
			if err != nil {
				return false, err
			}
			rk := make([]byte, len(rowPrefix)+len(pkBytes))
			copy(rk, rowPrefix)
			copy(rk[len(rowPrefix):], pkBytes)
			fullRow, err := origin.rowDecoder().decodeKey(origin.Def, rk)
			if err != nil {
				return false, err
			}
			vals[i] = fullRow[col.ColPos]
			continue
		}
		revKey, err := keyspace.BitmapReverseKey(tableID, uint64(col.IndexID), p.originKT, originRowID)
		if err != nil {
			return false, err
		}
		enc, found, err := tx.Get(col.Source, revKey)
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("lazy cross-link probe on table %d: row ID %d missing 0x01 entry in index %d", origin.Def.ID, originRowID, col.IndexID)
		}
		n := len(revKey) + len(enc)
		if scannedBytes != nil {
			*scannedBytes += int64(n)
		}
		if err := acct.Pass(n); err != nil {
			return false, err
		}
		v, err := reverseValue(p.colSpecs[i], enc)
		if err != nil {
			return false, err
		}
		if v.IsNull() {
			return p.isNull && !p.not, nil
		}
		vals[i] = v
	}
	return p.probeFirstHopVals(tx, acct, vals, scannedBytes)
}

// probeRowValues tests whether an already-decoded origin row satisfies p.
func (p *lazyLinkProbe) probeRowValues(tx ReverseTxn, acct *account.Statement, rowVals []types.Value, scannedBytes *int64) (bool, error) {
	hop0 := p.hops[0]
	vals := make([]types.Value, len(hop0.Cols))
	for i, col := range hop0.Cols {
		v := rowVals[col.ColPos]
		if v.IsNull() {
			return p.isNull && !p.not, nil
		}
		vals[i] = v
	}
	return p.probeFirstHopVals(tx, acct, vals, scannedBytes)
}

func (p *lazyLinkProbe) probeFirstHopVals(tx ReverseTxn, acct *account.Statement, curVals []types.Value, scannedBytes *int64) (bool, error) {
	for _, v := range curVals {
		if v.IsNull() {
			return p.isNull && !p.not, nil
		}
	}
	// Follow intermediate hops 0..len(hops)-2 via memoized target row reads.
	for i := 0; i < len(p.hops)-1; i++ {
		hop := p.hops[i]
		nextHop := p.hops[i+1]
		tKey, err := rowKey(hop.Target.Def, p.targetKTs[i], curVals)
		if err != nil {
			return false, err
		}
		nextVals, cached := p.midMemo[i][string(tKey)]
		if !cached {
			rawVal, found, err := tx.Get(hop.TargetPKSource, tKey)
			if err != nil {
				return false, err
			}
			n := len(tKey) + len(rawVal)
			if scannedBytes != nil {
				*scannedBytes += int64(n)
			}
			if err := acct.Pass(n); err != nil {
				return false, err
			}
			if !found {
				return false, nil
			}
			decoded, err := hop.Target.DecodeRow(tKey, rawVal)
			if err != nil {
				return false, err
			}
			nextVals = make([]types.Value, len(nextHop.Cols))
			for j, col := range nextHop.Cols {
				nextVals[j] = decoded[col.ColPos]
			}
			if err := p.scope.Hold(account.HashEntryOverhead + len(tKey) + account.ValuesMemorySize(nextVals)); err != nil {
				return false, err
			}
			p.midMemo[i][string(tKey)] = nextVals
		}
		for _, v := range nextVals {
			if v.IsNull() {
				return p.isNull && !p.not, nil
			}
		}
		curVals = nextVals
	}

	// Final hop: check uniqueKeySet (0-bitmap target) or memoized PeekRowID ∈ targetBM.
	lastIdx := len(p.hops) - 1
	lastHop := p.hops[lastIdx]
	tKey, err := rowKey(lastHop.Target.Def, p.targetKTs[lastIdx], curVals)
	if err != nil {
		return false, err
	}
	if p.uniqueKeySet != nil {
		_, hit := p.uniqueKeySet[string(tKey)]
		return hit, nil
	}
	if hit, cached := p.finalMemo[string(tKey)]; cached {
		return hit, nil
	}
	rawVal, found, err := tx.Get(lastHop.TargetPKSource, tKey)
	if err != nil {
		return false, err
	}
	n := len(tKey) + len(rawVal)
	if scannedBytes != nil {
		*scannedBytes += int64(n)
	}
	if err := acct.Pass(n); err != nil {
		return false, err
	}
	hit := false
	if found {
		rowID, _, err := decodeRowIDPrefix(lastHop.Target.Def.ID, rawVal)
		if err != nil {
			return false, err
		}
		hit = p.targetBM.bm.Contains(rowID)
	}
	if err := p.scope.Hold(account.HashEntryOverhead + len(tKey) + 1); err != nil {
		return false, err
	}
	p.finalMemo[string(tKey)] = hit
	return hit, nil
}

// adaptiveLinkState holds the result of evaluating local WHERE and adaptive
// cross-link predicates on table t:
//   - empty is true when the conjunction is statically/dynamically empty.
//   - localBM is non-nil when a candidate row_id bitmap on t was built (from
//     local WHERE and/or pulled-back cross-links); nil when t has no local
//     filter and every cross-link chose the lazy-probe branch.
//   - probes lists the cross-link predicates whose |B_target| exceeded |B_local|
//     (or crossLinkNoLocalPullLimit when localBM == nil) and will be evaluated
//     lazily with memoized PeekRowID as candidates stream.
type adaptiveLinkState struct {
	empty        bool
	localBM      *trackedBitmap
	probes       []*lazyLinkProbe
	scannedBytes int64
}

func (s *adaptiveLinkState) release() {
	if s == nil {
		return
	}
	s.localBM.release()
	s.localBM = nil
	for _, p := range s.probes {
		p.release()
	}
	s.probes = nil
}

// prepareAdaptiveLinks evaluates whereExpr (when non-nil) and lazyLinks on
// table t (which has HasBitmapIndexes(t.Def) == true), comparing exact
// RoaringBitmap cardinalities |B_local| vs |B_target| to decide per predicate
// between pull-back and lazy memoized probing.
func prepareAdaptiveLinks(tx ReverseTxn, acct, scope *account.Statement, t Table, whereExpr *BitmapExpr, lazyLinks []AdaptiveLinkPred) (*adaptiveLinkState, error) {
	st := &adaptiveLinkState{}
	if whereExpr != nil {
		pair, err := evalBitmapPairOnTable(tx, acct, scope, t, whereExpr, true, false, &st.scannedBytes)
		if err != nil {
			return nil, err
		}
		st.localBM = pair.trueBM
		if st.localBM == nil || st.localBM.bm.IsEmpty() {
			st.release()
			st.empty = true
			return st, nil
		}
	}
	if len(lazyLinks) == 0 {
		return st, nil
	}

	type evaluatedLink struct {
		pred      AdaptiveLinkPred
		targetBM  *trackedBitmap
		uniquePKs [][]types.Value
		card      uint64
		isUnique  bool
	}
	evals := make([]evaluatedLink, 0, len(lazyLinks))
	cleanupEvals := func() {
		for _, el := range evals {
			el.targetBM.release()
		}
	}

	for _, pred := range lazyLinks {
		lastHop := pred.Link.Hops[len(pred.Link.Hops)-1]
		target := lastHop.Target
		if pred.Link.TargetUnique != nil {
			truePKs, falsePKs, err := evalUniqueTargetPKs(tx, acct, scope, target, pred.Link.TargetUnique, !pred.Not, pred.Not, &st.scannedBytes)
			if err != nil {
				cleanupEvals()
				st.release()
				return nil, err
			}
			pks := truePKs
			if pred.Not {
				pks = falsePKs
			}
			if len(pks) == 0 && (!pred.Link.IsNull || pred.Not || !anyHopNullable(pred.Link.Hops)) {
				cleanupEvals()
				st.release()
				st.empty = true
				return st, nil
			}
			evals = append(evals, evaluatedLink{pred: pred, uniquePKs: pks, card: uint64(len(pks)), isUnique: true})
			continue
		}
		pair, err := evalBitmapPairOnTable(tx, acct, scope, target, pred.Link.TargetExpr, !pred.Not, pred.Not, &st.scannedBytes)
		if err != nil {
			cleanupEvals()
			st.release()
			return nil, err
		}
		bm := pair.trueBM
		if pred.Not {
			bm = pair.falseBM
		}
		card := uint64(0)
		if bm != nil {
			card = bm.bm.Cardinality()
		}
		if card == 0 && (!pred.Link.IsNull || pred.Not || !anyHopNullable(pred.Link.Hops)) {
			bm.release()
			cleanupEvals()
			st.release()
			st.empty = true
			return st, nil
		}
		evals = append(evals, evaluatedLink{pred: pred, targetBM: bm, card: card})
	}

	// Process smallest |B_target| (and 0-bitmap-index unique targets) first so
	// pulling back a selective target shrinks |B_local| before evaluating larger ones.
	slices.SortStableFunc(evals, func(a, b evaluatedLink) int {
		if a.isUnique != b.isUnique {
			if a.isUnique {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.card, b.card)
	})

	for idx, el := range evals {
		pullBack := el.isUnique
		if !pullBack {
			if st.localBM != nil {
				pullBack = el.card <= st.localBM.bm.Cardinality()
			} else {
				pullBack = el.card <= crossLinkNoLocalPullLimit
			}
		}
		if pullBack {
			pulled, err := pullBackChainFromTarget(tx, acct, scope, el.pred.Link.Hops, el.targetBM, el.uniquePKs, el.pred.Link.IsNull && !el.pred.Not, &st.scannedBytes)
			el.targetBM.release()
			evals[idx].targetBM = nil
			if err != nil {
				cleanupEvals()
				st.release()
				return nil, err
			}
			if st.localBM == nil {
				st.localBM = pulled
			} else {
				st.localBM.bm.And(pulled.bm)
				pulled.release()
				if err := st.localBM.sync(); err != nil {
					cleanupEvals()
					st.release()
					return nil, err
				}
			}
			if st.localBM.bm.IsEmpty() {
				cleanupEvals()
				st.release()
				st.empty = true
				return st, nil
			}
			continue
		}

		// |B_local| < |B_target| (or no local filter and |B_target| > pull limit):
		// keep targetBM as a lazy memoized probe.
		probe, err := newLazyLinkProbe(scope, el.pred.Link.Hops, el.targetBM, el.pred.Link.IsNull, el.pred.Not)
		evals[idx].targetBM = nil
		if err != nil {
			el.targetBM.release()
			cleanupEvals()
			st.release()
			return nil, err
		}
		st.probes = append(st.probes, probe)
	}
	return st, nil
}

func anyHopNullable(hops []BitmapLinkHop) bool {
	for _, h := range hops {
		if h.Nullable {
			return true
		}
	}
	return false
}

func pullBackChainFromTarget(tx ReverseTxn, acct, scope *account.Statement, hops []BitmapLinkHop, targetBM *trackedBitmap, uniquePKs [][]types.Value, includeUnset bool, scannedBytes *int64) (*trackedBitmap, error) {
	lastHop := hops[len(hops)-1]
	pks := uniquePKs
	var err error
	if targetBM != nil {
		pks, err = extractPKsFromBitmap(tx, acct, scope, lastHop.Target, lastHop.TargetPKSource, targetBM.bm, scannedBytes)
		if err != nil {
			return nil, err
		}
	}
	for i := len(hops) - 1; i >= 0; i-- {
		hop := hops[i]
		if i > 0 && !catalog.HasBitmapIndexes(hop.Origin.Def) {
			pks, err = pullBackHopToPKs(tx, acct, scope, hop, pks, scannedBytes)
			if err != nil {
				return nil, err
			}
			continue
		}
		hopScope := scope
		if i > 0 {
			hopScope = acct.Scope()
		}
		cur, err := pullBackHop(tx, acct, hopScope, hop, pks, scannedBytes)
		if err != nil {
			if i > 0 {
				hopScope.Release()
			}
			return nil, err
		}
		if includeUnset && hop.Nullable {
			if err := unionUnsetLinkRows(tx, acct, hop, cur, scannedBytes); err != nil {
				cur.release()
				if i > 0 {
					hopScope.Release()
				}
				return nil, err
			}
		}
		if i == 0 {
			return cur, nil
		}
		pks, err = extractPKsFromBitmap(tx, acct, scope, hop.Origin, hops[i-1].TargetPKSource, cur.bm, scannedBytes)
		cur.release()
		hopScope.Release()
		if err != nil {
			return nil, err
		}
	}
	return newTrackedBitmap(scope), nil
}

// prepareNoBitmapLazyProbes evaluates cross-link target predicates for a
// 0-bitmap-index origin table without ever constructing or touching row_id
// bitmaps on the origin table.
func prepareNoBitmapLazyProbes(tx ReverseTxn, acct, scope *account.Statement, lazyLinks []AdaptiveLinkPred, scannedBytes *int64) (probes []*lazyLinkProbe, empty bool, err error) {
	cleanup := func() {
		for _, p := range probes {
			p.release()
		}
	}
	for _, pred := range lazyLinks {
		lastHop := pred.Link.Hops[len(pred.Link.Hops)-1]
		target := lastHop.Target
		if pred.Link.TargetUnique != nil {
			if pred.Link.TargetUnique.AllRows {
				continue
			}
			truePKs, falsePKs, err := evalUniqueTargetPKs(tx, acct, scope, target, pred.Link.TargetUnique, !pred.Not, pred.Not, scannedBytes)
			if err != nil {
				cleanup()
				return nil, false, err
			}
			pks := truePKs
			if pred.Not {
				pks = falsePKs
			}
			if len(pks) == 0 && (!pred.Link.IsNull || pred.Not || !anyHopNullable(pred.Link.Hops)) {
				cleanup()
				return nil, true, nil
			}
			p, err := newLazyLinkUniqueProbe(scope, pred.Link.Hops, pks, pred.Link.IsNull, pred.Not)
			if err != nil {
				cleanup()
				return nil, false, err
			}
			probes = append(probes, p)
			continue
		}
		if pred.Link.TargetExpr != nil && pred.Link.TargetExpr.Kind == BitmapAllRows {
			continue
		}
		pair, err := evalBitmapPairOnTable(tx, acct, scope, target, pred.Link.TargetExpr, !pred.Not, pred.Not, scannedBytes)
		if err != nil {
			cleanup()
			return nil, false, err
		}
		bm := pair.trueBM
		if pred.Not {
			bm = pair.falseBM
		}
		card := uint64(0)
		if bm != nil {
			card = bm.bm.Cardinality()
		}
		if card == 0 && (!pred.Link.IsNull || pred.Not || !anyHopNullable(pred.Link.Hops)) {
			bm.release()
			cleanup()
			return nil, true, nil
		}
		p, err := newLazyLinkProbe(scope, pred.Link.Hops, bm, pred.Link.IsNull, pred.Not)
		if err != nil {
			bm.release()
			cleanup()
			return nil, false, err
		}
		probes = append(probes, p)
	}
	return probes, false, nil
}
