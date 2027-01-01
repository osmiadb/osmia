package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// selectScanRequest bundles the inputs used to choose the access path of one
// base-table scan.
//
//exhaustruct:enforce
type selectScanRequest struct {
	table   *bind.Table
	at      Place
	conds   []*bind.Expr
	settled []bind.EvalExpr
	order   []bind.SortKey
	mode    orderMode
}

// accessPath is the sealed choice of access path for a base-table Scan.
//
//sumtype:decl
type accessPath interface {
	accessPath()
	accept(v accessPathVisitor)
}

type fullPKAccess struct{}

type keyRangeAccess struct {
	rng Range
}

type bitmapAccess struct {
	plan *BitmapPlan
}

func (fullPKAccess) accessPath()   {}
func (keyRangeAccess) accessPath() {}
func (bitmapAccess) accessPath()   {}

func (v fullPKAccess) accept(vis accessPathVisitor)   { vis.fullPK(v) }
func (v keyRangeAccess) accept(vis accessPathVisitor) { vis.keyRange(v) }
func (v bitmapAccess) accept(vis accessPathVisitor)   { vis.bitmap(v) }

//exhaustruct:enforce
type accessPathCases[R any] struct {
	FullPK   func(fullPKAccess) R
	KeyRange func(keyRangeAccess) R
	Bitmap   func(bitmapAccess) R
}

func matchAccessPath[R any](p accessPath, cases accessPathCases[R]) R {
	m := &accessPathMatcher[R]{cases: cases}
	p.accept(m)
	return m.out
}

type accessPathVisitor interface {
	fullPK(fullPKAccess)
	keyRange(keyRangeAccess)
	bitmap(bitmapAccess)
}

type accessPathMatcher[R any] struct {
	cases accessPathCases[R]
	out   R
}

func (m *accessPathMatcher[R]) fullPK(v fullPKAccess)     { m.out = m.cases.FullPK(v) }
func (m *accessPathMatcher[R]) keyRange(v keyRangeAccess) { m.out = m.cases.KeyRange(v) }
func (m *accessPathMatcher[R]) bitmap(v bitmapAccess)     { m.out = m.cases.Bitmap(v) }

// selectAccessPath chooses the key range, bitmap plan, or full primary-key
// scan for req according to the three-tier access-path priority order.
// settled holds the terms of the top-level AND of WHERE that the scan settles
// once for its tenant; they choose no index because each holds for every row
// of the tenant or for none.
func selectAccessPath(req selectScanRequest) accessPath {
	if req.table.EveryTenant() {
		return fullPKAccess{}
	}

	c := conditionsOf(req.conds, req.table, req.at)
	keys := pkAndUniqueKeyDefs(req.table.Def)
	pkKey := keys[0]

	// Priority 1a: single '=' on every column of PRIMARY KEY or of a UNIQUE
	// constraint in top-level AND always reads directly by that key without
	// bitmap indexes.
	if len(req.conds) > 0 {
		if r, ok := singleEqRange(c, keys); ok {
			return keyRangeAccess{rng: r}
		}
	}

	bmCols := bitmapColumns(req.table.Def)
	hasBM := catalog.HasPublicBitmapIndexes(req.table.Def)
	var bmWhere BitmapPredicate
	rest := slices.DeleteFunc(slices.Clone(req.conds), func(x *bind.Expr) bool { return slices.Contains(req.settled, x.AsEval()) })
	plain, semis := splitSemis(rest, req.table, req.at, bmCols, hasBM, pkKey)
	if len(plain) == 1 {
		bmWhere = extractBitmapExpr(plain[0], req.table, req.at, bmCols, hasBM, pkKey, linkMatchOverApprox)
	} else {
		bmWhere = extractAnd(plain, req.table, req.at, bmCols, hasBM, pkKey, linkMatchOverApprox)
	}
	bmWhere = withSemis(bmWhere, semis)
	// Each term that extracts as under NOT holds exactly on the rows of its
	// bitmap. A semi-join that the run probes lazily narrows nothing.
	exact := !slices.ContainsFunc(rest, func(x *bind.Expr) bool {
		return x.Semi().IsSome() || extractBitmapExpr(x, req.table, req.at, bmCols, hasBM, pkKey, linkMatchExact) == nil
	})
	nonNull := nonNullColumns(req.conds, req.table, req.at)
	orderReq := orderRequest{
		table:   req.table,
		at:      req.at,
		order:   req.order,
		bmCols:  bmCols,
		nonNull: nonNull,
		mode:    req.mode,
	}
	whereOrder := planBitmapOrder(orderReq, orderWithWhere)

	// Priority 1b: when no bitmap index (nor cross-link predicate) participates
	// in WHERE or ORDER BY, full equality (= / IN / IS NULL / IS NOT DISTINCT
	// FROM / has(<array>, <col>)) on every column of PRIMARY KEY or any UNIQUE
	// constraint reads directly from that key.
	if len(req.conds) > 0 && !indexInWhere(bmWhere) && !usesBitmapIndex(whereOrder) {
		if r, ok := fullEqRange(c, keys); ok {
			return keyRangeAccess{rng: r}
		}
	}

	// Priority 2: single-column bitmap indexes, PKPred, UniquePred, and
	// cross-link WHERE. The keys combine when an index takes part in WHERE,
	// though the folds of key prefixes hold its leaves. A key alone reads by
	// its range in Priority 3a.
	if shouldUseBitmap(bmWhere, usesBitmapIndex(whereOrder)) {
		return bitmapAccess{plan: buildBitmapPlan(req.table, bmWhere, exact, whereOrder)}
	}

	// Priority 3a: longest matching prefix of PRIMARY KEY or UNIQUE constraint.
	if len(req.conds) > 0 {
		if best, ok := bestKeyPrefix(c, keys); ok {
			return keyRangeAccess{rng: best}
		}
	}

	// Priority 3b: scan leading ORDER BY column's single-column bitmap index,
	// 1-hop cross-link ORDER BY index, or non-null UNIQUE key order.
	if len(req.order) > 0 {
		if bp := buildOrderOnlyBitmapPlan(req.table, orderReq, len(rest) == 0); bp != nil {
			return bitmapAccess{plan: bp}
		}
	}

	// Priority 3c: full PRIMARY KEY scan.
	return fullPKAccess{}
}

// singleEqRange returns the range of the first key in keys whose every column
// has a top-level '=' comparison in c.
func singleEqRange(c conditions, keys []keyDef) (Range, bool) {
	for _, k := range keys {
		if len(k.columns) > 0 && allSingleEq(c, k) {
			r, _ := c.rangeOf(k)
			return r, true
		}
	}
	return Range{}, false
}

// fullEqRange returns the range of the first key in keys whose every column
// has an equality condition in c.
func fullEqRange(c conditions, keys []keyDef) (Range, bool) {
	for _, k := range keys {
		if len(k.columns) == 0 {
			continue
		}
		r, equal := c.rangeOf(k)
		if equal == len(k.columns) {
			return r, true
		}
	}
	return Range{}, false
}

// shouldUseBitmap reports whether Priority 2 selects a BitmapPlan over a
// Priority 3a single-key range.
func shouldUseBitmap(bmWhere BitmapPredicate, hasOrderBM bool) bool {
	if bmWhere == nil {
		return false
	}
	return hasNonPKBitmapLeaf(bmWhere) ||
		hasOrderBM ||
		isCompoundBitmapPK(bmWhere) ||
		keyOnlyInBitmap(bmWhere, false) ||
		(indexInWhere(bmWhere) && keysCombined(bmWhere))
}

// bestKeyPrefix returns the longest matching key prefix in keys, breaking ties
// by equality column count, then key order (primary key first, then UNIQUE
// name in UTF-8 byte order).
func bestKeyPrefix(c conditions, keys []keyDef) (Range, bool) {
	var best Range
	bestEqual := 0
	for _, k := range keys {
		r, equal := c.rangeOf(k)
		if len(r.Columns) > len(best.Columns) || len(r.Columns) == len(best.Columns) && equal > bestEqual {
			best, bestEqual = r, equal
		}
	}
	return best, len(best.Columns) > 0
}

// buildBitmapPlan assembles the Priority 2 BitmapPlan for a narrowed bitmap
// WHERE tree, applying the canonical ORDER BY choice and deduplicated
// EXPLAIN/OCC ScanReads.
func buildBitmapPlan(t *bind.Table, where BitmapPredicate, exact bool, orderChoice bitmapOrderChoice) *BitmapPlan {
	bp := &BitmapPlan{Where: where, Exact: exact}
	applyBitmapOrder(bp, orderChoice)
	finalizeBitmapReads(t, bp)
	return bp
}

// buildOrderOnlyBitmapPlan builds a Priority 3b BitmapPlan driven solely by
// ORDER BY, or nil when the scan would not emit rows in ORDER BY order (or
// when a full primary-key scan in Priority 3c already provides that order).
func buildOrderOnlyBitmapPlan(t *bind.Table, orderReq orderRequest, exact bool) *BitmapPlan {
	choice := planBitmapOrder(orderReq, orderOnly)
	if !isOrderedChoice(choice) {
		return nil
	}
	bp := &BitmapPlan{Exact: exact}
	applyBitmapOrder(bp, choice)
	finalizeBitmapReads(t, bp)
	return bp
}
