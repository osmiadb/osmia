package access

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/trackedbm"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// BitmapEvalResult holds the evaluated TRUE RoaringBitmap for a BitmapPredicate
// and the total KV bytes scanned while evaluating it. The caller must call
// Release to return the bitmap's working memory charge to the statement account.
type BitmapEvalResult struct {
	Rows         *bitmap.RoaringBitmap
	ScannedBytes int64
	tracked      *trackedbm.Bitmap
}

// Release frees the statement working-memory charge held by r.
func (r *BitmapEvalResult) Release() {
	if r == nil {
		return
	}
	r.tracked.Release()
	r.Rows = nil
}

type bitmapEvalPair struct {
	trueBM  *trackedbm.Bitmap
	falseBM *trackedbm.Bitmap
}

type bitmapEvaluator struct {
	tx           source.ScanSource
	acct         *account.Statement
	scope        *account.Statement
	t            codec.Table
	kt           keyspace.Tenant
	specs        map[ids.IndexID]codec.BitmapIndexSpec
	liveRows     *trackedbm.Bitmap
	nullRows     map[ids.IndexID]*trackedbm.Bitmap
	scannedBytes int64
}

// EvalBitmap evaluates expr over the single-column bitmap indexes of t using
// 3-valued SQL (TrueBitmap, FalseBitmap) logic. All allocated RoaringBitmap
// container bytes are charged against acct (64 MiB, SIZE_LIMIT_EXCEEDED).
// Leaves reachable under NOT compute FalseBitmap using LiveRows (row_id_map)
// and NullRows (0x00 || 0x01) and record complementary 0x00 spans in tx OCC
// Reads.
func EvalBitmap(tx source.ScanSource, acct *account.Statement, t codec.Table, expr BitmapPredicate) (*BitmapEvalResult, error) {
	if expr == nil {
		return nil, fmt.Errorf("evaluate bitmap expression on table %d: expression is nil", t.Def.ID)
	}
	if t.EveryTenant() {
		return nil, fmt.Errorf("evaluate bitmap expression on table %d: tenanted table requires a tenant ID", t.Def.ID)
	}
	kt, err := codec.KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return nil, err
	}
	specList, err := codec.BitmapIndexSpecs(t.Def)
	if err != nil {
		return nil, err
	}
	specs := make(map[ids.IndexID]codec.BitmapIndexSpec, len(specList))
	for _, s := range specList {
		specs[s.ID] = s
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
		nullRows: map[ids.IndexID]*trackedbm.Bitmap{},
	}

	pair, err := ev.eval(expr, true, false)
	if err != nil {
		return nil, err
	}
	if pair.falseBM != nil {
		pair.falseBM.Release()
	}
	out := pair.trueBM
	if out == nil {
		out = trackedbm.New(acct)
	} else {
		if err := out.TransferTo(acct); err != nil {
			return nil, err
		}
	}
	return &BitmapEvalResult{
		Rows:         out.BM,
		ScannedBytes: ev.scannedBytes,
		tracked:      out,
	}, nil
}

func (ev *bitmapEvaluator) specOf(indexID ids.IndexID) (codec.BitmapIndexSpec, error) {
	s, ok := ev.specs[indexID]
	if !ok {
		return codec.BitmapIndexSpec{}, fmt.Errorf("evaluate bitmap expression on table %d: unknown bitmap index ID %d", ev.t.Def.ID, indexID)
	}
	return s, nil
}

func (ev *bitmapEvaluator) valueKind(spec codec.BitmapIndexSpec) (tablekey.ValueKind, error) {
	typ := spec.ColType
	if spec.IsArray {
		typ = typ.Elem()
	}
	kind, ok := codec.KeyKindOf(typ.ValueType().Kind())
	if !ok {
		return 0, fmt.Errorf("bitmap index %s of table %d has unsupported type %s", spec.What, ev.t.Def.ID, spec.ColType)
	}
	return kind, nil
}

func (ev *bitmapEvaluator) getLiveRows(src catalog.ReadSource) (*trackedbm.Bitmap, error) {
	span, err := tablekey.RowIdMapSpan(ev.t.Def.ID, ev.kt.Scope())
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
	tb := trackedbm.New(ev.scope)
	err = ev.tx.Scan(src, span.Start, span.End, func(key, value []byte) error {
		n := len(key) + len(value)
		ev.scannedBytes += int64(n)
		if err := ev.acct.Pass(n); err != nil {
			return err
		}
		_, _, rowID, err := tablekey.DecodeRowIdMapKey(key, ev.t.Def.TenantTypeID())
		if err != nil {
			return err
		}
		tb.BM.Add(uint64(rowID))
		return tb.Sync()
	})
	if err != nil {
		tb.Release()
		return nil, err
	}
	ev.liveRows = tb
	return tb, nil
}

func (ev *bitmapEvaluator) getNullRows(spec codec.BitmapIndexSpec, src catalog.ReadSource) (*trackedbm.Bitmap, error) {
	span, err := tablekey.BitmapForwardValueSpan(ev.t.Def.ID, spec.ID, ev.kt, tablekey.BitmapNull())
	if err != nil {
		return nil, err
	}
	if cached, ok := ev.nullRows[spec.ID]; ok {
		if err := ev.tx.RecordReadRange(src, span.Start, span.End); err != nil {
			return nil, err
		}
		return cached, nil
	}
	tb := trackedbm.New(ev.scope)
	if err := ev.scanForwardSpanInto(spec, src, span, tb); err != nil {
		tb.Release()
		return nil, err
	}
	ev.nullRows[spec.ID] = tb
	return tb, nil
}

func (ev *bitmapEvaluator) scanForwardSpanInto(spec codec.BitmapIndexSpec, src catalog.ReadSource, span keyspace.Span, dst *trackedbm.Bitmap) error {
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
		_, _, _, _, chunkID, err := tablekey.DecodeBitmapForwardKey(key, ev.t.Def.TenantTypeID(), valKind)
		if err != nil {
			return err
		}
		if err := dst.BM.AddChunk(uint64(chunkID), value); err != nil {
			return err
		}
		return dst.Sync()
	})
}

// recordComplementaryNonNullSpans records the complementary 0x00 value spans
// within [nonNull.Start, nonNull.End) not covered by covered (which must be
// sorted and non-overlapping sub-spans of nonNull).
func (ev *bitmapEvaluator) recordComplementaryNonNullSpans(spec codec.BitmapIndexSpec, src catalog.ReadSource, covered []keyspace.Span) error {
	nonNull, err := tablekey.BitmapForwardRangeSpan(ev.t.Def.ID, spec.ID, ev.kt, nil, nil)
	if err != nil {
		return err
	}
	return WalkComplementarySpans(nonNull, covered, func(gap keyspace.Span) error {
		return ev.tx.RecordReadRange(src, gap.Start, gap.End)
	})
}

// nonNullRows returns (LiveRows \ NullRows) as a fresh trackedBitmap in scope.
func (ev *bitmapEvaluator) nonNullRows(spec codec.BitmapIndexSpec, src catalog.ReadSource) (*trackedbm.Bitmap, error) {
	live, err := ev.getLiveRows(src)
	if err != nil {
		return nil, err
	}
	nulls, err := ev.getNullRows(spec, src)
	if err != nil {
		return nil, err
	}
	out, err := live.CloneInto(ev.scope)
	if err != nil {
		return nil, err
	}
	out.BM.AndNot(nulls.BM)
	if err := out.Sync(); err != nil {
		out.Release()
		return nil, err
	}
	return out, nil
}

// deriveFalseFromTrue computes FalseBitmap = (LiveRows \ NullRows) \ trueBM
// and records complementary 0x00 value spans in OCC Reads.
func (ev *bitmapEvaluator) deriveFalseFromTrue(spec codec.BitmapIndexSpec, src catalog.ReadSource, trueBM *trackedbm.Bitmap, covered []keyspace.Span) (*trackedbm.Bitmap, error) {
	if err := ev.recordComplementaryNonNullSpans(spec, src, covered); err != nil {
		return nil, err
	}
	falseBM, err := ev.nonNullRows(spec, src)
	if err != nil {
		return nil, err
	}
	if trueBM != nil && !trueBM.BM.IsEmpty() {
		falseBM.BM.AndNot(trueBM.BM)
		if err := falseBM.Sync(); err != nil {
			falseBM.Release()
			return nil, err
		}
	}
	return falseBM, nil
}

func (ev *bitmapEvaluator) eval(e BitmapPredicate, needTrue, needFalse bool) (bitmapEvalPair, error) {
	if e == nil {
		return bitmapEvalPair{}, fmt.Errorf("evaluate bitmap expression on table %d: nil child expression", ev.t.Def.ID)
	}
	var pair bitmapEvalPair
	err := MatchBitmapPredicate(e, BitmapPredicateCases[error]{
		Not: func(p NotPred) error {
			child, err := ev.eval(p.Child, needFalse, needTrue)
			if err != nil {
				return err
			}
			pair = bitmapEvalPair{trueBM: child.falseBM, falseBM: child.trueBM}
			return nil
		},
		And: func(p AndPred) error {
			var err error
			pair, err = ev.evalAnd(p.Children, needTrue, needFalse)
			return err
		},
		Or: func(p OrPred) error {
			var err error
			pair, err = ev.evalOr(p.Children, needTrue, needFalse)
			return err
		},
		Eq: func(p EqPred) error {
			var err error
			pair, err = ev.evalEq(p, needTrue, needFalse)
			return err
		},
		In: func(p InPred) error {
			var err error
			pair, err = ev.evalIn(p, needTrue, needFalse)
			return err
		},
		InEmptyArray: func(p InEmptyArrayPred) error {
			var err error
			pair, err = ev.evalInEmptyArray(p, needTrue, needFalse)
			return err
		},
		Range: func(p RangePred) error {
			var err error
			pair, err = ev.evalRange(p, needTrue, needFalse)
			return err
		},
		IsNull: func(p IsNullPred) error {
			var err error
			pair, err = ev.evalIsNull(p, needTrue, needFalse)
			return err
		},
		IsNotNull: func(p IsNotNullPred) error {
			var err error
			pair, err = ev.evalIsNotNull(p, needTrue, needFalse)
			return err
		},
		Has: func(p HasPred) error {
			var err error
			pair, err = ev.evalHas(p, needTrue, needFalse)
			return err
		},
		HasAny: func(p HasAnyPred) error {
			var err error
			pair, err = ev.evalHasAny(p, needTrue, needFalse)
			return err
		},
		HasAll: func(p HasAllPred) error {
			var err error
			pair, err = ev.evalHasAll(p, needTrue, needFalse)
			return err
		},
		AllRows: func(p AllRowsPred) error {
			live, err := ev.getLiveRows(p.Source)
			if err != nil {
				return err
			}
			if needTrue {
				if pair.trueBM, err = live.CloneInto(ev.scope); err != nil {
					return err
				}
			}
			if needFalse {
				if pair.falseBM, err = live.CloneInto(ev.scope); err != nil {
					pair.trueBM.Release()
					pair.trueBM = nil
					return err
				}
			}
			return nil
		},
		PK: func(p PKPred) error {
			var err error
			pair, err = ev.evalPK(p, needTrue, needFalse)
			return err
		},
		Unique: func(p UniquePred) error {
			var err error
			pair, err = ev.evalUnique(p, needTrue, needFalse)
			return err
		},
		Link: func(p LinkPred) error {
			var err error
			pair, err = ev.evalLink(&p.Link, needTrue, needFalse)
			return err
		},
		IsTrue: func(p IsTruePred) error {
			var err error
			pair, err = ev.evalIsTrue(p, needTrue, needFalse)
			return err
		},
	})
	return pair, err
}

func (ev *bitmapEvaluator) evalAnd(children []BitmapPredicate, needTrue, needFalse bool) (bitmapEvalPair, error) {
	if len(children) == 0 {
		return bitmapEvalPair{}, fmt.Errorf("evaluate AndPred: no children")
	}
	if needTrue && !needFalse {
		return ev.evalAndTrue(children)
	}
	acc, err := ev.eval(children[0], needTrue, needFalse)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	for _, ch := range children[1:] {
		next, err := ev.eval(ch, needTrue, needFalse)
		if err != nil {
			acc.trueBM.Release()
			acc.falseBM.Release()
			return bitmapEvalPair{}, err
		}
		if needTrue {
			acc.trueBM.BM.And(next.trueBM.BM)
			next.trueBM.Release()
			if err := acc.trueBM.Sync(); err != nil {
				acc.trueBM.Release()
				acc.falseBM.Release()
				next.falseBM.Release()
				return bitmapEvalPair{}, err
			}
		} else {
			next.trueBM.Release()
		}
		if needFalse {
			acc.falseBM.BM.Or(next.falseBM.BM)
			next.falseBM.Release()
			if err := acc.falseBM.Sync(); err != nil {
				acc.trueBM.Release()
				acc.falseBM.Release()
				return bitmapEvalPair{}, err
			}
		} else {
			next.falseBM.Release()
		}
	}
	return acc, nil
}

// evalAndTrue evaluates the TRUE rows of the AND of children in two phases.
// It evaluates first each child that is not a wide leaf, and stops as soon
// as their AND has no row. It then narrows their rows by each wide leaf: by
// the 0x01 entries of the index of the leaf for those rows, with a reverse
// bitmap read of them, when narrowReverse says so, and by its 0x00 entries
// otherwise. A wide leaf is a range of a scalar index, whose 0x00 entries
// can hold most rows of the table.
func (ev *bitmapEvaluator) evalAndTrue(children []BitmapPredicate) (bitmapEvalPair, error) {
	var narrow []BitmapPredicate
	var wide []RangePred
	for _, ch := range children {
		if r, ok := ev.wideRange(ch); ok {
			wide = append(wide, r)
		} else {
			narrow = append(narrow, ch)
		}
	}
	var acc *trackedbm.Bitmap
	fold := func(e BitmapPredicate) error {
		next, err := ev.eval(e, true, false)
		if err != nil {
			return err
		}
		if acc == nil {
			acc = next.trueBM
			return nil
		}
		acc.BM.And(next.trueBM.BM)
		next.trueBM.Release()
		return acc.Sync()
	}
	for _, ch := range narrow {
		if err := fold(ch); err != nil {
			acc.Release()
			return bitmapEvalPair{}, err
		}
		if acc.BM.IsEmpty() {
			return bitmapEvalPair{trueBM: acc}, nil
		}
	}
	reverse := false
	if acc != nil {
		var err error
		if reverse, err = ev.narrowReverse(acc.BM, wide); err != nil {
			acc.Release()
			return bitmapEvalPair{}, err
		}
	}
	for _, ch := range wide {
		var err error
		if reverse {
			err = ev.narrowByReverse(acc, ch)
		} else {
			err = fold(ch)
		}
		if err != nil {
			acc.Release()
			return bitmapEvalPair{}, err
		}
		if acc.BM.IsEmpty() {
			break
		}
	}
	return bitmapEvalPair{trueBM: acc}, nil
}

// wideRange returns p as a RangePred when p is a wide leaf of an AND: a range
// of a scalar index.
func (ev *bitmapEvaluator) wideRange(p BitmapPredicate) (RangePred, bool) {
	if p == nil {
		return RangePred{}, false
	}
	var out RangePred
	ok := MatchBitmapPredicate(p, BitmapPredicateCases[bool]{
		Range: func(r RangePred) bool {
			spec, err := ev.specOf(r.IndexID)
			if err != nil || spec.IsArray {
				return false
			}
			out = r
			return true
		},
		And:          func(AndPred) bool { return false },
		Or:           func(OrPred) bool { return false },
		Not:          func(NotPred) bool { return false },
		IsTrue:       func(IsTruePred) bool { return false },
		AllRows:      func(AllRowsPred) bool { return false },
		Eq:           func(EqPred) bool { return false },
		In:           func(InPred) bool { return false },
		InEmptyArray: func(InEmptyArrayPred) bool { return false },
		IsNull:       func(IsNullPred) bool { return false },
		IsNotNull:    func(IsNotNullPred) bool { return false },
		Has:          func(HasPred) bool { return false },
		HasAny:       func(HasAnyPred) bool { return false },
		HasAll:       func(HasAllPred) bool { return false },
		PK:           func(PKPred) bool { return false },
		Unique:       func(UniquePred) bool { return false },
		Link:         func(LinkPred) bool { return false },
	})
	return out, ok
}

// narrowReverse reports whether the AND narrows the rows bm by the wide
// leaves wide through their 0x01 entries: bm has at most
// SmallCandidateLimit rows, or fewer than one in SparseOrderDenom of the
// row IDs that the tenant has used, and the record of the reverse bitmap
// reads of bm fits what the transaction can still record. The choice
// depends only on the state of the transaction, so each replica makes the
// same.
func (ev *bitmapEvaluator) narrowReverse(bm *bitmap.RoaringBitmap, wide []RangePred) (bool, error) {
	if len(wide) == 0 {
		return false, nil
	}
	if n := bm.Cardinality(); n > SmallCandidateLimit() {
		key, err := tablekey.RowIdCounterKey(ev.t.Def.ID, ev.kt)
		if err != nil {
			return false, err
		}
		value, found, err := ev.tx.Lookup(key)
		if err != nil || !found {
			return false, err
		}
		used, err := codec.DecodeRowIDCounter(value)
		if err != nil || used == 0 || n > (used-1)/SparseOrderDenom {
			return false, err
		}
	}
	enc := bm.Clone()
	enc.RunOptimize()
	var size int64
	for _, e := range wide {
		prefix, err := tablekey.BitmapReversePrefix(ev.t.Def.ID, e.IndexID, ev.kt)
		if err != nil {
			return false, err
		}
		size += account.ReverseBitmapReadSize(prefix, enc.EncodedLen())
	}
	return size <= ev.tx.RemainingReadRecord(), nil
}

// narrowByReverse keeps the rows of acc that the range e matches, from
// the values of the index of e that their 0x01 entries hold. It records the
// read of those entries as a reverse bitmap read of the rows, and counts
// the bytes of each entry that it reads, which each replica has alike.
func (ev *bitmapEvaluator) narrowByReverse(acc *trackedbm.Bitmap, e RangePred) (err error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return err
	}
	span, empty := keyspace.Span{}, rangeHasNull(e)
	if !empty {
		if span, empty, err = ev.rangeSpan(spec, e); err != nil {
			return err
		}
	}
	if empty {
		acc.BM = bitmap.NewRoaring()
		return acc.Sync()
	}
	prefix, err := tablekey.IndexEntryPrefix(ev.t.Def.ID, spec.ID, ev.kt)
	if err != nil {
		return err
	}
	prefix = append(prefix, 0x00) // the mark of a forward entry
	keep := func(enc []byte) bool {
		if bytes.Equal(enc, codec.BitmapNullEncoded()) {
			return false
		}
		key := append(slices.Clip(prefix), enc...)
		return bytes.Compare(key, span.Start) >= 0 && bytes.Compare(key, span.End) < 0
	}
	if err := ev.tx.RecordReadReverseBitmap(e.Source, ev.t.Def.ID, spec.ID, ev.kt, acc.BM); err != nil {
		return err
	}
	rc, err := openReverseCursor(ev.tx, ev.t.Def.ID, spec, ev.kt)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, rc.close()) }()
	kept := bitmap.NewRoaring()
	var loopErr error
	acc.BM.ForEach(func(rid uint64) bool {
		var (
			enc []byte
			n   int
		)
		if enc, n, loopErr = rc.value(ids.RowID(rid)); loopErr != nil {
			return false
		}
		ev.scannedBytes += int64(n)
		if loopErr = ev.acct.Pass(n); loopErr != nil {
			return false
		}
		if keep(enc) {
			kept.Add(rid)
		}
		return true
	})
	if loopErr != nil {
		return loopErr
	}
	acc.BM = kept
	return acc.Sync()
}

func (ev *bitmapEvaluator) evalOr(children []BitmapPredicate, needTrue, needFalse bool) (bitmapEvalPair, error) {
	if len(children) == 0 {
		return bitmapEvalPair{}, fmt.Errorf("evaluate OrPred: no children")
	}
	acc, err := ev.eval(children[0], needTrue, needFalse)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	for _, ch := range children[1:] {
		next, err := ev.eval(ch, needTrue, needFalse)
		if err != nil {
			acc.trueBM.Release()
			acc.falseBM.Release()
			return bitmapEvalPair{}, err
		}
		if needTrue {
			acc.trueBM.BM.Or(next.trueBM.BM)
			next.trueBM.Release()
			if err := acc.trueBM.Sync(); err != nil {
				acc.trueBM.Release()
				acc.falseBM.Release()
				next.falseBM.Release()
				return bitmapEvalPair{}, err
			}
		} else {
			next.trueBM.Release()
		}
		if needFalse {
			acc.falseBM.BM.And(next.falseBM.BM)
			next.falseBM.Release()
			if err := acc.falseBM.Sync(); err != nil {
				acc.trueBM.Release()
				acc.falseBM.Release()
				return bitmapEvalPair{}, err
			}
		} else {
			next.falseBM.Release()
		}
	}
	return acc, nil
}

func (ev *bitmapEvaluator) emptyPair(needTrue, needFalse bool) bitmapEvalPair {
	var p bitmapEvalPair
	if needTrue {
		p.trueBM = trackedbm.New(ev.scope)
	}
	if needFalse {
		p.falseBM = trackedbm.New(ev.scope)
	}
	return p
}

func (ev *bitmapEvaluator) evalEq(e EqPred, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if spec.IsArray {
		return bitmapEvalPair{}, fmt.Errorf("EqPred cannot target Array index %s", spec.What)
	}
	if e.Value.IsNull() {
		// col = NULL is UNKNOWN for every row.
		return ev.emptyPair(needTrue, needFalse), nil
	}
	if !keyHolds(spec.ColType, e.Value) {
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = trackedbm.New(ev.scope)
		}
		if needFalse {
			p.falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, nil, nil)
			if err != nil {
				p.trueBM.Release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	kv, err := codec.KeyValue(spec.ColType, e.Value)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	span, err := tablekey.BitmapForwardValueSpan(ev.t.Def.ID, spec.ID, ev.kt, tablekey.BitmapOf(kv))
	if err != nil {
		return bitmapEvalPair{}, err
	}
	trueBM := trackedbm.New(ev.scope)
	if err := ev.scanForwardSpanInto(spec, e.Source, span, trueBM); err != nil {
		trueBM.Release()
		return bitmapEvalPair{}, err
	}
	var falseBM *trackedbm.Bitmap
	if needFalse {
		falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, trueBM, []keyspace.Span{span})
		if err != nil {
			trueBM.Release()
			return bitmapEvalPair{}, err
		}
	}
	if !needTrue {
		trueBM.Release()
		trueBM = nil
	}
	return bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}, nil
}

func (ev *bitmapEvaluator) sortedDistinctValueSpans(spec codec.BitmapIndexSpec, valType types.Type, values []types.Value) (spans []keyspace.Span, hasNull bool, hasOutOfRange bool, err error) {
	for _, v := range values {
		if v.IsNull() {
			hasNull = true
			continue
		}
		if !keyHolds(valType, v) {
			hasOutOfRange = true
			continue
		}
		kv, err := codec.KeyValue(valType, v)
		if err != nil {
			return nil, false, false, err
		}
		sp, err := tablekey.BitmapForwardValueSpan(ev.t.Def.ID, spec.ID, ev.kt, tablekey.BitmapOf(kv))
		if err != nil {
			return nil, false, false, err
		}
		spans = append(spans, sp)
	}
	slices.SortFunc(spans, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
	spans = slices.CompactFunc(spans, func(a, b keyspace.Span) bool { return bytes.Equal(a.Start, b.Start) })
	return spans, hasNull, hasOutOfRange, nil
}

func (ev *bitmapEvaluator) evalIn(e InPred, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if spec.IsArray {
		return bitmapEvalPair{}, fmt.Errorf("InPred cannot target Array index %s", spec.What)
	}
	if len(e.Values) == 0 {
		// SQL x IN () is FALSE for every live row (including NULL).
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = trackedbm.New(ev.scope)
		}
		if needFalse {
			live, err := ev.getLiveRows(e.Source)
			if err != nil {
				p.trueBM.Release()
				return bitmapEvalPair{}, err
			}
			p.falseBM, err = live.CloneInto(ev.scope)
			if err != nil {
				p.trueBM.Release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	spans, hasNull, _, err := ev.sortedDistinctValueSpans(spec, spec.ColType, e.Values)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	// When the IN list contains NULL, the predicate is never FALSE (only TRUE
	// or UNKNOWN), so when only FalseBitmap is needed we return empty.
	if hasNull && !needTrue {
		return ev.emptyPair(false, needFalse), nil
	}
	trueBM := trackedbm.New(ev.scope)
	for _, sp := range spans {
		if err := ev.scanForwardSpanInto(spec, e.Source, sp, trueBM); err != nil {
			trueBM.Release()
			return bitmapEvalPair{}, err
		}
	}
	var falseBM *trackedbm.Bitmap
	if needFalse {
		if hasNull {
			falseBM = trackedbm.New(ev.scope)
		} else {
			falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, trueBM, spans)
			if err != nil {
				trueBM.Release()
				return bitmapEvalPair{}, err
			}
		}
	}
	if !needTrue {
		trueBM.Release()
		trueBM = nil
	}
	return bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}, nil
}

func (ev *bitmapEvaluator) evalInEmptyArray(e InEmptyArrayPred, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if spec.IsArray {
		return bitmapEvalPair{}, fmt.Errorf("InEmptyArrayPred cannot target Array index %s", spec.What)
	}
	var p bitmapEvalPair
	if needTrue {
		p.trueBM = trackedbm.New(ev.scope)
	}
	if needFalse {
		if err := ev.recordComplementaryNonNullSpans(spec, e.Source, nil); err != nil {
			p.trueBM.Release()
			return bitmapEvalPair{}, err
		}
		if p.falseBM, err = ev.nonNullRows(spec, e.Source); err != nil {
			p.trueBM.Release()
			return bitmapEvalPair{}, err
		}
	}
	return p, nil
}

func (ev *bitmapEvaluator) evalRange(e RangePred, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if spec.IsArray {
		return bitmapEvalPair{}, fmt.Errorf("RangePred cannot target Array index %s", spec.What)
	}
	// Any NULL bound makes SQL comparison UNKNOWN for every row.
	if rangeHasNull(e) {
		return ev.emptyPair(needTrue, needFalse), nil
	}
	span, emptyRange, err := ev.rangeSpan(spec, e)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if emptyRange {
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = trackedbm.New(ev.scope)
		}
		if needFalse {
			p.falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, nil, nil)
			if err != nil {
				p.trueBM.Release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	trueBM := trackedbm.New(ev.scope)
	if err := ev.scanForwardSpanInto(spec, e.Source, span, trueBM); err != nil {
		trueBM.Release()
		return bitmapEvalPair{}, err
	}
	var falseBM *trackedbm.Bitmap
	if needFalse {
		falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, trueBM, []keyspace.Span{span})
		if err != nil {
			trueBM.Release()
			return bitmapEvalPair{}, err
		}
	}
	if !needTrue {
		trueBM.Release()
		trueBM = nil
	}
	return bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}, nil
}

// rangeHasNull reports whether a bound of the RangePred e is NULL, which
// makes the comparison UNKNOWN on every row.
func rangeHasNull(e RangePred) bool {
	for _, b := range e.Lower {
		if b.Value.IsNull() {
			return true
		}
	}
	for _, b := range e.Upper {
		if b.Value.IsNull() {
			return true
		}
	}
	return false
}

// rangeSpan returns the span of the 0x00 entries of the index spec that the
// RangePred e, whose bounds are not NULL, matches, and whether it matches
// no value.
func (ev *bitmapEvaluator) rangeSpan(spec codec.BitmapIndexSpec, e RangePred) (span keyspace.Span, empty bool, err error) {
	lo, okLo := keyBounds(spec.ColType, e.Lower, false)
	hi, okHi := keyBounds(spec.ColType, e.Upper, true)
	if !okLo || !okHi {
		return keyspace.Span{}, true, nil
	}
	toEntryBounds := func(bs []scanplan.Bound[types.Value]) ([]tablekey.EntryBound, error) {
		out := make([]tablekey.EntryBound, len(bs))
		for i, b := range bs {
			kv, err := codec.KeyValue(spec.ColType, b.Value)
			if err != nil {
				return nil, err
			}
			out[i] = tablekey.EntryBound{Value: kv, Inclusive: b.Inclusive}
		}
		return out, nil
	}
	loEB, err := toEntryBounds(lo)
	if err != nil {
		return keyspace.Span{}, false, err
	}
	hiEB, err := toEntryBounds(hi)
	if err != nil {
		return keyspace.Span{}, false, err
	}
	span, err = tablekey.BitmapForwardRangeSpan(ev.t.Def.ID, spec.ID, ev.kt, loEB, hiEB)
	if err != nil {
		return keyspace.Span{}, false, err
	}
	return span, bytes.Compare(span.Start, span.End) >= 0, nil
}

func (ev *bitmapEvaluator) evalIsNull(e IsNullPred, needTrue, needFalse bool) (bitmapEvalPair, error) {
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
		p.trueBM, err = nulls.CloneInto(ev.scope)
		if err != nil {
			return bitmapEvalPair{}, err
		}
	}
	if needFalse {
		if err := ev.recordComplementaryNonNullSpans(spec, e.Source, nil); err != nil {
			p.trueBM.Release()
			return bitmapEvalPair{}, err
		}
		p.falseBM, err = ev.nonNullRows(spec, e.Source)
		if err != nil {
			p.trueBM.Release()
			return bitmapEvalPair{}, err
		}
	}
	return p, nil
}

func (ev *bitmapEvaluator) evalIsNotNull(e IsNotNullPred, needTrue, needFalse bool) (bitmapEvalPair, error) {
	// IS NOT NULL is the exact 3VL negation of IS NULL (never UNKNOWN).
	p, err := ev.evalIsNull(IsNullPred(e), needFalse, needTrue)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	return bitmapEvalPair{trueBM: p.falseBM, falseBM: p.trueBM}, nil
}

// evalIsTrue evaluates e.Child IS TRUE, which is never UNKNOWN: the rows for
// which the child is TRUE, and as FALSE the other live rows.
func (ev *bitmapEvaluator) evalIsTrue(e IsTruePred, needTrue, needFalse bool) (bitmapEvalPair, error) {
	child, err := ev.eval(e.Child, true, false)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	p := bitmapEvalPair{trueBM: child.trueBM}
	if needFalse {
		live, err := ev.getLiveRows(e.Source)
		if err != nil {
			p.trueBM.Release()
			return bitmapEvalPair{}, err
		}
		if p.falseBM, err = live.CloneInto(ev.scope); err != nil {
			p.trueBM.Release()
			return bitmapEvalPair{}, err
		}
		p.falseBM.BM.AndNot(p.trueBM.BM)
		if err := p.falseBM.Sync(); err != nil {
			p.trueBM.Release()
			p.falseBM.Release()
			return bitmapEvalPair{}, err
		}
	}
	if !needTrue {
		p.trueBM.Release()
		p.trueBM = nil
	}
	return p, nil
}

func (ev *bitmapEvaluator) evalHas(e HasPred, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if !spec.IsArray {
		return bitmapEvalPair{}, fmt.Errorf("HasPred requires an Array index, got %s", spec.What)
	}
	if e.Value.IsNull() {
		return ev.emptyPair(needTrue, needFalse), nil
	}
	elemType := spec.ColType.Elem()
	if !keyHolds(elemType, e.Value) {
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = trackedbm.New(ev.scope)
		}
		if needFalse {
			p.falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, nil, nil)
			if err != nil {
				p.trueBM.Release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	kv, err := codec.KeyValue(elemType, e.Value)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	span, err := tablekey.BitmapForwardValueSpan(ev.t.Def.ID, spec.ID, ev.kt, tablekey.BitmapOf(kv))
	if err != nil {
		return bitmapEvalPair{}, err
	}
	trueBM := trackedbm.New(ev.scope)
	if err := ev.scanForwardSpanInto(spec, e.Source, span, trueBM); err != nil {
		trueBM.Release()
		return bitmapEvalPair{}, err
	}
	var falseBM *trackedbm.Bitmap
	if needFalse {
		falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, trueBM, []keyspace.Span{span})
		if err != nil {
			trueBM.Release()
			return bitmapEvalPair{}, err
		}
	}
	if !needTrue {
		trueBM.Release()
		trueBM = nil
	}
	return bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}, nil
}

func (ev *bitmapEvaluator) evalHasAny(e HasAnyPred, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if !spec.IsArray {
		return bitmapEvalPair{}, fmt.Errorf("HasAnyPred requires an Array index, got %s", spec.What)
	}
	values, ok := e.Values.Get()
	if !ok {
		return ev.emptyPair(needTrue, needFalse), nil
	}
	if len(values) == 0 {
		// has_any(col, ARRAY[]) is FALSE for every non-NULL array, UNKNOWN for NULL.
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = trackedbm.New(ev.scope)
		}
		if needFalse {
			p.falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, nil, nil)
			if err != nil {
				p.trueBM.Release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	spans, _, _, err := ev.sortedDistinctValueSpans(spec, spec.ColType.Elem(), values)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	trueBM := trackedbm.New(ev.scope)
	for _, sp := range spans {
		if err := ev.scanForwardSpanInto(spec, e.Source, sp, trueBM); err != nil {
			trueBM.Release()
			return bitmapEvalPair{}, err
		}
	}
	var falseBM *trackedbm.Bitmap
	if needFalse {
		falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, trueBM, spans)
		if err != nil {
			trueBM.Release()
			return bitmapEvalPair{}, err
		}
	}
	if !needTrue {
		trueBM.Release()
		trueBM = nil
	}
	return bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}, nil
}

func (ev *bitmapEvaluator) evalHasAll(e HasAllPred, needTrue, needFalse bool) (bitmapEvalPair, error) {
	spec, err := ev.specOf(e.IndexID)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if !spec.IsArray {
		return bitmapEvalPair{}, fmt.Errorf("HasAllPred requires an Array index, got %s", spec.What)
	}
	values, ok := e.Values.Get()
	if !ok {
		return ev.emptyPair(needTrue, needFalse), nil
	}
	if len(values) == 0 {
		// has_all(col, ARRAY[]) is TRUE for every non-NULL array (all LiveRows
		// when col is NOT NULL) and UNKNOWN for NULL, never FALSE.
		var p bitmapEvalPair
		if needTrue {
			if spec.ColType.Nullable() {
				p.trueBM, err = ev.nonNullRows(spec, e.Source)
			} else {
				var live *trackedbm.Bitmap
				live, err = ev.getLiveRows(e.Source)
				if err == nil {
					p.trueBM, err = live.CloneInto(ev.scope)
				}
			}
			if err != nil {
				return bitmapEvalPair{}, err
			}
		}
		if needFalse {
			p.falseBM = trackedbm.New(ev.scope)
		}
		return p, nil
	}
	spans, _, hasOutOfRange, err := ev.sortedDistinctValueSpans(spec, spec.ColType.Elem(), values)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	if hasOutOfRange {
		// At least one required element cannot exist in any row of the column.
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = trackedbm.New(ev.scope)
		}
		if needFalse {
			p.falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, nil, nil)
			if err != nil {
				p.trueBM.Release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	var trueBM *trackedbm.Bitmap
	for i, sp := range spans {
		cur := trackedbm.New(ev.scope)
		if err := ev.scanForwardSpanInto(spec, e.Source, sp, cur); err != nil {
			cur.Release()
			trueBM.Release()
			return bitmapEvalPair{}, err
		}
		if i == 0 {
			trueBM = cur
		} else {
			trueBM.BM.And(cur.BM)
			cur.Release()
			if err := trueBM.Sync(); err != nil {
				trueBM.Release()
				return bitmapEvalPair{}, err
			}
		}
	}
	if trueBM == nil {
		trueBM = trackedbm.New(ev.scope)
	}
	var falseBM *trackedbm.Bitmap
	if needFalse {
		falseBM, err = ev.deriveFalseFromTrue(spec, e.Source, trueBM, spans)
		if err != nil {
			trueBM.Release()
			return bitmapEvalPair{}, err
		}
	}
	if !needTrue {
		trueBM.Release()
		trueBM = nil
	}
	return bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}, nil
}

// evalPK evaluates a PKPred leaf into a 3-valued (trueBM, falseBM) pair by
// scanning matching table_row spans and reading only [0x00, uvarint(row_id)].
func (ev *bitmapEvaluator) evalPK(e PKPred, needTrue, needFalse bool) (bitmapEvalPair, error) {
	emptyAllFalse := func() (bitmapEvalPair, error) {
		var p bitmapEvalPair
		if needTrue {
			p.trueBM = trackedbm.New(ev.scope)
		}
		if needFalse {
			fullSpan, err := tablekey.TableRowSpan(ev.t.Def.ID, ev.kt.Scope())
			if err != nil {
				p.trueBM.Release()
				return bitmapEvalPair{}, err
			}
			if err := ev.tx.RecordReadRange(e.Source, fullSpan.Start, fullSpan.End); err != nil {
				p.trueBM.Release()
				return bitmapEvalPair{}, err
			}
			live, err := ev.getLiveRows(e.Source)
			if err != nil {
				p.trueBM.Release()
				return bitmapEvalPair{}, err
			}
			p.falseBM, err = live.CloneInto(ev.scope)
			if err != nil {
				p.trueBM.Release()
				return bitmapEvalPair{}, err
			}
		}
		return p, nil
	}
	var p bitmapEvalPair
	err := MatchKeyMatch(e.Match, KeyMatchCases[error]{
		EmptyUnknown: func(KeyMatchEmptyUnknown) error {
			p = ev.emptyPair(needTrue, needFalse)
			return nil
		},
		EmptyFalse: func(KeyMatchEmptyFalse) error {
			var err error
			p, err = emptyAllFalse()
			return err
		},
		EmptyNullUnknown: func(KeyMatchEmptyNullUnknown) error {
			var err error
			p, err = emptyAllFalse()
			return err
		},
		Range: func(m KeyMatchRange) error {
			trueBM := trackedbm.New(ev.scope)
			var covered []keyspace.Span
			err := m.Range.ranges(ev.t, ev.acct, func(span keyspace.Span) error {
				if needFalse && !m.NonMatchUnknown {
					covered = append(covered, span)
				}
				return ev.tx.Scan(e.Source, span.Start, span.End, func(key, value []byte) error {
					n := len(key) + len(value)
					ev.scannedBytes += int64(n)
					if err := ev.acct.Pass(n); err != nil {
						return err
					}
					rowID, _, err := codec.DecodeRowIDPrefix(ev.t.Def.ID, value)
					if err != nil {
						return err
					}
					if rowID == 0 {
						return fmt.Errorf("PKPred on table %d: table_row value has no row ID prefix", ev.t.Def.ID)
					}
					trueBM.BM.Add(uint64(rowID))
					return trueBM.Sync()
				})
			})
			if err != nil {
				trueBM.Release()
				return err
			}
			var falseBM *trackedbm.Bitmap
			if needFalse {
				if m.NonMatchUnknown {
					falseBM = trackedbm.New(ev.scope)
				} else {
					if err := ev.recordComplementaryTableRowSpans(e.Source, covered); err != nil {
						trueBM.Release()
						return err
					}
					live, err := ev.getLiveRows(e.Source)
					if err != nil {
						trueBM.Release()
						return err
					}
					falseBM, err = live.CloneInto(ev.scope)
					if err != nil {
						trueBM.Release()
						return err
					}
					if !trueBM.BM.IsEmpty() {
						falseBM.BM.AndNot(trueBM.BM)
						if err := falseBM.Sync(); err != nil {
							trueBM.Release()
							falseBM.Release()
							return err
						}
					}
				}
			}
			if !needTrue {
				trueBM.Release()
				trueBM = nil
			}
			p = bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}
			return nil
		},
	})
	return p, err
}

func (ev *bitmapEvaluator) recordComplementaryTableRowSpans(src catalog.ReadSource, covered []keyspace.Span) error {
	full, err := tablekey.TableRowSpan(ev.t.Def.ID, ev.kt.Scope())
	if err != nil {
		return err
	}
	return WalkComplementarySpans(full, covered, func(gap keyspace.Span) error {
		return ev.tx.RecordReadRange(src, gap.Start, gap.End)
	})
}

// evalBitmapPairOnTable evaluates expr on target table t returning (trueBM, falseBM)
// tracked in scope and updating *scannedBytes.
func evalBitmapPairOnTable(tx source.ScanSource, acct, scope *account.Statement, t codec.Table, expr BitmapPredicate, needTrue, needFalse bool, scannedBytes *int64) (bitmapEvalPair, error) {
	if expr == nil {
		return bitmapEvalPair{}, fmt.Errorf("evaluate bitmap expression on table %d: expression is nil", t.Def.ID)
	}
	if t.EveryTenant() {
		return bitmapEvalPair{}, fmt.Errorf("evaluate bitmap expression on table %d: tenanted table requires a tenant ID", t.Def.ID)
	}
	kt, err := codec.KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	specList, err := codec.BitmapIndexSpecs(t.Def)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	specs := make(map[ids.IndexID]codec.BitmapIndexSpec, len(specList))
	for _, s := range specList {
		specs[s.ID] = s
	}
	sub := &bitmapEvaluator{
		tx:       tx,
		acct:     acct,
		scope:    scope,
		t:        t,
		kt:       kt,
		specs:    specs,
		nullRows: map[ids.IndexID]*trackedbm.Bitmap{},
	}
	pair, err := sub.eval(expr, needTrue, needFalse)
	if scannedBytes != nil {
		*scannedBytes += sub.scannedBytes
	}
	return pair, err
}
