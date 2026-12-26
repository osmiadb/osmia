package exec

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// lazyScope is a scope of the account of a run that the run takes when it
// first needs it.
type lazyScope struct {
	acct  *account.Statement
	scope *account.Statement
}

func (l *lazyScope) get() *account.Statement {
	if l.scope == nil {
		l.scope = l.acct.Scope()
	}
	return l.scope
}

func (l *lazyScope) release() {
	if l.scope != nil {
		l.scope.Release()
	}
}

func flipOrderDir(desc, nullsFirst, reverse bool) (bool, bool) {
	if reverse {
		return !desc, !nullsFirst
	}
	return desc, nullsFirst
}

func configureOrderPage(opts *access.OrderPageOptions, pp *plan.PagePlan, tokOpt opt.Val[decodedPageToken], page PageRequest) {
	if tok, hasTok := tokOpt.Get(); hasTok {
		opts.Boundary = buildBitmapPageBoundary(pp, tok)
	}
	opts.ScanLimit = page.ScanLimit
	opts.Want = opt.Some(uint64(page.Size) + 1)
	opts.Residual = pp.Where.IsSome() && !pp.Scan.Bitmap.Exact
}

func buildBitmapPageBoundary(pp *plan.PagePlan, tok decodedPageToken) *access.BitmapPageBoundary {
	if tok.skipValue {
		return &access.BitmapPageBoundary{
			OrderValue:     tok.values[0],
			Inclusive:      tok.inclusive,
			SkipOrderValue: true,
		}
	}
	def := pp.Scan.Table.Def
	valByPos := make([]types.Value, len(def.Columns))
	for i, k := range pp.Order {
		if slot, ok := k.DirectSlot.Get(); ok {
			valByPos[slot] = tok.values[i]
		} else if lp, ok := k.DirectLinkLocalPos.Get(); ok {
			valByPos[lp] = tok.values[i]
		}
	}
	pkVals := make([]types.Value, len(def.PrimaryKey.Columns))
	for i, id := range def.PrimaryKey.Columns {
		pos, _ := def.ColumnIndex(id)
		pkVals[i] = valByPos[pos]
	}
	var then []types.Value
	if bp := pp.Scan.Bitmap; bp != nil && len(bp.OrderBy) > 1 {
		then = tok.values[1:len(bp.OrderBy)]
	}
	return &access.BitmapPageBoundary{
		OrderValue: tok.values[0],
		ThenValues: then,
		PKValues:   pkVals,
		Inclusive:  tok.inclusive,
	}
}

// pageScanOutcome is the sealed result of preparing a key-ordered table page scan.
type pageScanOutcome interface {
	pageScanOutcome()
}

type emptyPageScan struct{}

func (emptyPageScan) pageScanOutcome() {}

type heapFallbackPageScan struct{}

func (heapFallbackPageScan) pageScanOutcome() {}

// readyPageScan holds a prepared key-ordered pageScan and its non-nil cleanup.
type readyPageScan struct {
	scan  pageScan
	clean func()
}

func (readyPageScan) pageScanOutcome() {}

// keyRangePageScan prepares a key-ordered pageScan for primary-key, unique,
// or range table scans. It returns heapFallbackPageScan when a runtime WHERE
// equality fails to bind a key column and the caller must fall back to
// runHeapPage.
func (pe *pageExecutor) keyRangePageScan(kind pageKind, pp *plan.PagePlan, left []types.Value, tokOpt opt.Val[decodedPageToken], page PageRequest, env *bind.Env) (pageScanOutcome, error) {
	tok, hasTok := tokOpt.Get()
	scope := &lazyScope{acct: pe.acct}
	var (
		rng        access.Range
		src        catalog.ReadSource
		localWhere access.BitmapPredicate
		semis      []*semiDriver
		lazyLinks  []access.AdaptiveLinkPred
		nonNullKey bool
		empty      bool
		err        error
	)
	if bp := pp.Scan.Bitmap; kind != tableRangePage {
		var whereExpr access.BitmapPredicate
		if whereExpr, semis, err = pe.scanner.evalTopLevelBitmap(usedWhere(bp.Where, env), left, env, scope.get, bitmapRowSource(bp)); err != nil {
			scope.release()
			return nil, err
		}
		localWhere, lazyLinks = splitTopLevelAdaptiveLinks(whereExpr)
		rng = access.Range{Key: bp.OrderKey}
		keyRange, keyEmpty, rest := splitTopLevelKeyRange(localWhere, bp.OrderKey)
		if keyRange != nil {
			rng = *keyRange
		}
		localWhere, empty = rest, keyEmpty
		src, nonNullKey = bp.OrderSource, kind == tableUniquePage
	} else {
		var rbuf rangeBuffer
		var ok bool
		reverse := (pp.KeyOrder == plan.ReverseKeyOrder) != (hasTok && tok.isPrev)
		if err = pe.semis.choosePageRange(pp, left, env, pe.acct, tokOpt, reverse, page.ScanLimit); err != nil {
			scope.release()
			return nil, err
		}
		if rng, ok, err = values(pp.Scan.Range, left, env, scope.get, &rbuf); err != nil {
			scope.release()
			return nil, err
		}
		src, empty = pp.Scan, !ok
	}
	if empty {
		scope.release()
		return emptyPageScan{}, nil
	}
	var boundary *access.PageBoundary
	if hasTok {
		var canKeyOrder bool
		if boundary, canKeyOrder = buildPageBoundary(pp, rng, tok); !canKeyOrder {
			scope.release()
			return heapFallbackPageScan{}, nil
		}
	}
	scan := func(reverse bool, fn pageRowFunc) (pageEnd, error) {
		opts := access.PageScanOptions{
			Reverse:    reverse,
			Boundary:   boundary,
			LazyLinks:  lazyLinks,
			ScanLimit:  page.ScanLimit,
			NonNullKey: nonNullKey,
			Need:       readNeed(pp.Scan, env),
		}
		var chooseErr error
		if opts.Where, chooseErr = pe.semis.chooseBitmap(pp.Scan, localWhere, semis, env, pe.acct, pe.semis.pageCount(pp.Scan, rng, src, opts)); chooseErr != nil {
			return pageEnd{}, chooseErr
		}
		res, scanErr := access.ScanPage(pe.tx.scanSource(), pe.acct, pe.tables.table(pp.Scan.Table.TableRef), rng, src, opts, fn)
		return scanPageEnd(res), scanErr
	}
	return readyPageScan{scan: scan, clean: scope.release}, nil
}

type orderScanKind uint8

const (
	orderIndexScan orderScanKind = iota
	orderCrossLinkScan
)

// orderPageScan prepares a key-ordered pageScan over scalar bitmap indexes
// (orderIndexScan) or a 1-hop link target column (orderCrossLinkScan).
func (pe *pageExecutor) orderPageScan(kind orderScanKind, pp *plan.PagePlan, left []types.Value, tokOpt opt.Val[decodedPageToken], page PageRequest, env *bind.Env) (pageScanOutcome, error) {
	tok, hasTok := tokOpt.Get()
	reverse := hasTok && tok.isPrev
	var (
		semis []*semiDriver
		scope *lazyScope
		empty bool
		err   error
		where access.BitmapPredicate
		setW  func(access.BitmapPredicate)
		count func() bitmapCount
		run   func(fn pageRowFunc) (access.BitmapPageResult, error)
	)
	switch kind {
	case orderIndexScan:
		var opts access.BitmapPageOptions
		opts, semis, scope, empty, err = pe.scanner.bitmapOrderOptions(pp.Scan, left, env, reverse)
		if err != nil || empty {
			break
		}
		configureOrderPage(&opts.OrderPageOptions, pp, tokOpt, page)
		opts.Need = readNeed(pp.Scan, env)
		where = opts.Where
		setW = func(w access.BitmapPredicate) { opts.Where = w }
		count = func() bitmapCount { return pe.semis.bitmapPageCount(pp.Scan, opts) }
		run = func(fn pageRowFunc) (access.BitmapPageResult, error) {
			return access.ScanBitmapPage(pe.tx.scanSource(), pe.acct, pe.tables.table(pp.Scan.Table.TableRef), opts, fn)
		}
	case orderCrossLinkScan:
		var opts access.CrossLinkPageOptions
		opts, semis, scope, empty, err = pe.scanner.crossLinkOrderOptions(pp.Scan, left, env, reverse)
		if err != nil || empty {
			break
		}
		configureOrderPage(&opts.OrderPageOptions, pp, tokOpt, page)
		opts.Need = readNeed(pp.Scan, env)
		where = opts.Where
		setW = func(w access.BitmapPredicate) { opts.Where = w }
		count = func() bitmapCount { return pe.semis.crossLinkPageCount(pp.Scan, opts) }
		run = func(fn pageRowFunc) (access.BitmapPageResult, error) {
			return access.ScanCrossLinkPage(pe.tx.scanSource(), pe.acct, pe.tables.table(pp.Scan.Table.TableRef), opts, func(row codec.Row, _ types.Value, size int) (access.PageAction, error) {
				return fn(row, size)
			})
		}
	}
	if err != nil || empty {
		scope.release()
		if err != nil {
			return nil, err
		}
		return emptyPageScan{}, nil
	}
	scan := func(_ bool, fn pageRowFunc) (pageEnd, error) {
		chosen, chooseErr := pe.semis.chooseBitmap(pp.Scan, where, semis, env, pe.acct, count())
		if chooseErr != nil {
			return pageEnd{}, chooseErr
		}
		setW(chosen)
		res, scanErr := run(fn)
		return bitmapPageEnd(res), scanErr
	}
	return readyPageScan{scan: scan, clean: scope.release}, nil
}

// bitmapOrderOptions returns the options of access.ScanBitmapPage for the
// scan s in the order of its bitmap indexes, in the reverse order when
// reverse is true, with the bounds of WHERE on the first ORDER BY column
// split from WHERE, and the scope that holds the values of WHERE. empty is
// true when WHERE holds for no row.
func (sc *tableScanner) bitmapOrderOptions(s *plan.Scan, left []types.Value, env *bind.Env, reverse bool) (opts access.BitmapPageOptions, semis []*semiDriver, scope *lazyScope, empty bool, err error) {
	scope = &lazyScope{acct: sc.acct}
	bp := s.Bitmap
	oc := bp.OrderBy[0]
	rowSource := bitmapRowSource(bp)
	opts.NullOrder = access.NullOrderAll
	opts.ScanLimit = access.DefaultPageScanLimit()
	var remExpr access.BitmapPredicate
	if bp.ExtraNullWhere != nil {
		// Nullable composite PK-shortcut ORDER BY: keep WHERE predicates on
		// oc.Key in remWhere so rows with (p_id = X, m_id IS NULL) are still
		// visited in the merged NULL phase.
		if remExpr, semis, err = sc.evalTopLevelBitmap(usedWhere(bp.Where, env), left, env, scope.get, rowSource); err != nil {
			return opts, nil, scope, false, err
		}
		if opts.ExtraNullWhere, err = sc.evalBitmapExpr(bp.ExtraNullWhere, left, env, scope.get, rowSource); err != nil {
			return opts, nil, scope, false, err
		}
	} else {
		opts.OrderLower, opts.OrderUpper, opts.NullOrder, remExpr, semis, empty, err = sc.splitOrderWhere(usedWhere(bp.Where, env), oc.IndexID, left, env, scope.get, rowSource)
		if err != nil || empty {
			return opts, nil, scope, empty, err
		}
	}
	opts.Where, opts.LazyLinks = splitTopLevelAdaptiveLinks(remExpr)
	opts.OrderIndexID = oc.IndexID
	opts.Desc, opts.NullsFirst = flipOrderDir(oc.Desc, oc.NullsFirst, reverse)
	opts.PKDesc = bp.OrderPKDesc != reverse
	for _, then := range bp.OrderBy[1:] {
		c := scanplan.MapOrderCol(then, readSource)
		c.Desc, c.NullsFirst = flipOrderDir(c.Desc, c.NullsFirst, reverse)
		opts.ThenBy = append(opts.ThenBy, c)
	}
	opts.OrderSource, opts.RowSource = oc.Source, rowSource
	if opts.Columnar, err = sc.columnar(s, true, true); err != nil {
		return opts, nil, scope, false, err
	}
	return opts, semis, scope, false, nil
}

// crossLinkOrderOptions returns the options of access.ScanCrossLinkPage for
// the scan s over a 1-hop link target column s.<link>.<col>, in the reverse
// order when reverse is true, sharing lazyScope and columnar wiring with
// bitmapOrderOptions. empty is true when WHERE holds for no row.
func (sc *tableScanner) crossLinkOrderOptions(s *plan.Scan, left []types.Value, env *bind.Env, reverse bool) (opts access.CrossLinkPageOptions, semis []*semiDriver, scope *lazyScope, empty bool, err error) {
	scope = &lazyScope{acct: sc.acct}
	bp := s.Bitmap
	clo := bp.CrossLinkOrder
	rowSource := bitmapRowSource(bp)
	var remWhere access.BitmapPredicate
	var lazyLinks []access.AdaptiveLinkPred
	opts.OrderLower, opts.OrderUpper, opts.NullOrder, remWhere, lazyLinks, semis, empty, err = sc.splitCrossLinkOrderWhere(usedWhere(bp.Where, env), clo, left, env, scope.get, rowSource)
	if err != nil || empty {
		return opts, nil, scope, empty, err
	}
	opts.Hop = sc.accessLinkHop(clo.Hop)
	opts.OrderIndexID = clo.OrderIndexID
	opts.Desc, opts.NullsFirst = flipOrderDir(clo.Desc, clo.NullsFirst, reverse)
	opts.PKDesc = bp.OrderPKDesc != reverse
	opts.Where = remWhere
	opts.LazyLinks = lazyLinks
	opts.OrderSource = clo.OrderSource
	opts.RowSource = rowSource
	opts.ScanLimit = access.DefaultPageScanLimit()
	if opts.Columnar, err = sc.columnar(s, true, true); err != nil {
		return opts, nil, scope, false, err
	}
	return opts, semis, scope, false, nil
}

// splitCrossLinkOrderWhere extracts 1-hop cross-link predicates on the
// ORDER BY column into direct ScanCrossLinkPage span bounds, splitting all
// remaining predicates into local remWhere, adaptive lazyLinks, and semis.
func (sc *tableScanner) splitCrossLinkOrderWhere(
	where plan.BitmapPredicate,
	clo *plan.CrossLinkOrderBy,
	left []types.Value,
	env *bind.Env,
	acct func() *account.Statement,
	baseRowSource catalog.ReadSource,
) (lower, upper []scanplan.Bound[types.Value], nullOrder access.NullOrderMode, remWhere access.BitmapPredicate, lazyLinks []access.AdaptiveLinkPred, semis []*semiDriver, empty bool, err error) {
	nullOrder = access.NullOrderAll
	if where == nil {
		return nil, nil, nullOrder, nil, nil, nil, false, nil
	}
	conjuncts := []plan.BitmapPredicate{where}
	if and, ok := asPlanAnd(where); ok {
		conjuncts = and.Children
	}
	var remAccess []access.BitmapPredicate
	for _, ch := range conjuncts {
		if sj, ok := asPlanSemiJoin(ch); ok {
			semis = append(semis, sc.newSemiDriver(sj.Semi, sj.Leaf, left, env, acct, baseRowSource))
			continue
		}
		var handled bool
		if err := plan.MatchBitmapPredicate(ch, plan.BitmapPredicateCases[error]{
			Link: func(lp *plan.LinkPred) error {
				if len(lp.Link.Hops) != 1 || lp.Link.Hops[0].Path.Index != clo.Hop.Path.Index || lp.Link.TargetWhere == nil {
					return nil
				}
				handled = true
				lo, hi, targetNull, remTarget, targetSemis, isEmpty, splitErr := sc.splitOrderWhere(lp.Link.TargetWhere, clo.OrderIndexID, left, env, acct, clo.Hop.TargetPKSource)
				if splitErr != nil {
					return splitErr
				}
				if len(targetSemis) > 0 {
					return fmt.Errorf("unexpected semi-join inside cross-link target predicate")
				}
				if isEmpty {
					empty = true
					return nil
				}
				lower = append(lower, lo...)
				upper = append(upper, hi...)
				nextNull, ok := nullOrder.Narrow(targetNull)
				if !ok {
					empty = true
					return nil
				}
				nullOrder = nextNull
				if remTarget != nil {
					remAccess = append(remAccess, access.LinkPred{
						Link: access.BitmapLinkExpr{
							Hops:   sc.accessLinkHops(lp.Link.Hops),
							Target: access.BitmapTargetPred{Expr: remTarget},
							IsNull: lp.Link.IsNull,
						},
					})
				}
				return nil
			},
			And:          func(*plan.AndPred) error { return nil },
			Or:           func(*plan.OrPred) error { return nil },
			Not:          func(*plan.NotPred) error { return nil },
			Optional:     func(*plan.OptionalPred) error { return nil },
			Eq:           func(*plan.EqPred) error { return nil },
			In:           func(*plan.InPred) error { return nil },
			InQuery:      func(*plan.InQueryPred) error { return nil },
			InArray:      func(*plan.InArrayPred) error { return nil },
			Range:        func(*plan.RangePred) error { return nil },
			IsNull:       func(*plan.IsNullPred) error { return nil },
			Has:          func(*plan.HasPred) error { return nil },
			HasAny:       func(*plan.HasAnyPred) error { return nil },
			HasAll:       func(*plan.HasAllPred) error { return nil },
			PK:           func(*plan.PKPred) error { return nil },
			Unique:       func(*plan.UniquePred) error { return nil },
			NotDistinct:  func(*plan.NotDistinctPred) error { return nil },
			TupleInQuery: func(*plan.TupleInQueryPred) error { return nil },
			SemiJoin:     func(*plan.SemiJoinPred) error { return nil },
		}); err != nil {
			return nil, nil, nullOrder, nil, nil, nil, false, err
		}
		if empty {
			return nil, nil, nullOrder, nil, nil, nil, true, nil
		}
		if handled {
			continue
		}
		ev, evalErr := sc.evalBitmapExpr(ch, left, env, acct, baseRowSource)
		if evalErr != nil {
			return nil, nil, nullOrder, nil, nil, nil, false, evalErr
		}
		remAccess = append(remAccess, ev)
	}
	var combined access.BitmapPredicate
	if len(remAccess) == 1 {
		combined = remAccess[0]
	} else if len(remAccess) > 1 {
		combined = access.AndPred{Children: remAccess}
	}
	remWhere, lazyLinks = splitTopLevelAdaptiveLinks(combined)
	return lower, upper, nullOrder, remWhere, lazyLinks, semis, false, nil
}

// splitOrderWhere separates top-level AND conjuncts on orderKey (equality,
// IS NOT DISTINCT FROM, range, IS NULL) into direct ScanBitmapPage span
// bounds so OCC spans stay page-scoped, leaving all remaining conjuncts in
// remWhere and top-level semi-joins in remSemis. A conjunct whose value fails
// to evaluate narrows nothing: the statement evaluates its term on each row.
func (sc *tableScanner) splitOrderWhere(where plan.BitmapPredicate, orderIndexID catalog.IndexID, left []types.Value, env *bind.Env, acct func() *account.Statement, baseRowSource catalog.ReadSource) (lower, upper []scanplan.Bound[types.Value], nullOrder access.NullOrderMode, remWhere access.BitmapPredicate, remSemis []*semiDriver, empty bool, err error) {
	nullOrder = access.NullOrderAll
	if where == nil {
		return nil, nil, nullOrder, nil, nil, false, nil
	}
	conjuncts := []plan.BitmapPredicate{where}
	if and, ok := asPlanAnd(where); ok {
		conjuncts = and.Children
	}
	narrowNull := func(c access.NullOrderMode) {
		next, ok := nullOrder.Narrow(c)
		if !ok {
			empty = true
			return
		}
		nullOrder = next
	}
	var rem []plan.BitmapPredicate
	for _, ch := range conjuncts {
		if sj, ok := asPlanSemiJoin(ch); ok {
			remSemis = append(remSemis, sc.newSemiDriver(sj.Semi, sj.Leaf, left, env, acct, baseRowSource))
			continue
		}
		err := plan.MatchBitmapPredicate(ch, plan.BitmapPredicateCases[error]{
			Eq: func(p *plan.EqPred) error {
				if p.IndexID != orderIndexID {
					rem = append(rem, p)
					return nil
				}
				v, evalErr := p.Value.Eval(left, env)
				if evalErr != nil {
					return sc.acct.Pass(0)
				}
				if v.IsNull() {
					empty = true
					return nil
				}
				lower = append(lower, scanplan.Bound[types.Value]{Value: v, Inclusive: true})
				upper = append(upper, scanplan.Bound[types.Value]{Value: v, Inclusive: true})
				narrowNull(access.NullOrderExclude)
				return nil
			},
			NotDistinct: func(p *plan.NotDistinctPred) error {
				idxID, ok := p.IndexID()
				if !ok || idxID != orderIndexID {
					rem = append(rem, p)
					return nil
				}
				v, evalErr := p.Value.Eval(left, env)
				if evalErr != nil {
					return sc.acct.Pass(0)
				}
				if v.IsNull() {
					narrowNull(access.NullOrderOnly)
					return nil
				}
				lower = append(lower, scanplan.Bound[types.Value]{Value: v, Inclusive: true})
				upper = append(upper, scanplan.Bound[types.Value]{Value: v, Inclusive: true})
				narrowNull(access.NullOrderExclude)
				return nil
			},
			Range: func(p *plan.RangePred) error {
				if p.IndexID != orderIndexID {
					rem = append(rem, p)
					return nil
				}
				if len(p.Arith) > 0 {
					within, none := arithWithin(p.Arith, left, env)
					if none {
						empty = true
						return nil
					}
					if len(within) != 1 {
						// The order of the index reads one range: the leaf
						// keeps the union of the intervals in the bitmap of
						// its rows, or each row when the comparisons narrow
						// nothing.
						rem = append(rem, p)
						return nil
					}
					lower = append(lower, scanplan.Bound[types.Value]{Value: within[0].Lo, Inclusive: true})
					upper = append(upper, scanplan.Bound[types.Value]{Value: within[0].Hi, Inclusive: true})
					narrowNull(access.NullOrderExclude)
					if empty {
						return nil
					}
				}
				var chLo, chHi []scanplan.Bound[types.Value]
				for _, b := range p.Lower {
					v, evalErr := b.Value.Eval(left, env)
					if evalErr != nil {
						return sc.acct.Pass(0)
					}
					if v.IsNull() {
						empty = true
						return nil
					}
					chLo = append(chLo, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
				}
				for _, b := range p.Upper {
					v, evalErr := b.Value.Eval(left, env)
					if evalErr != nil {
						return sc.acct.Pass(0)
					}
					if v.IsNull() {
						empty = true
						return nil
					}
					chHi = append(chHi, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
				}
				lower = append(lower, chLo...)
				upper = append(upper, chHi...)
				narrowNull(access.NullOrderExclude)
				return nil
			},
			IsNull: func(p *plan.IsNullPred) error {
				if p.IndexID != orderIndexID {
					rem = append(rem, p)
					return nil
				}
				narrowNull(access.NullOrderOnly)
				return nil
			},
			And:          func(*plan.AndPred) error { rem = append(rem, ch); return nil },
			Or:           func(*plan.OrPred) error { rem = append(rem, ch); return nil },
			Not:          func(*plan.NotPred) error { rem = append(rem, ch); return nil },
			Optional:     func(*plan.OptionalPred) error { rem = append(rem, ch); return nil },
			In:           func(*plan.InPred) error { rem = append(rem, ch); return nil },
			InQuery:      func(*plan.InQueryPred) error { rem = append(rem, ch); return nil },
			InArray:      func(*plan.InArrayPred) error { rem = append(rem, ch); return nil },
			Has:          func(*plan.HasPred) error { rem = append(rem, ch); return nil },
			HasAny:       func(*plan.HasAnyPred) error { rem = append(rem, ch); return nil },
			HasAll:       func(*plan.HasAllPred) error { rem = append(rem, ch); return nil },
			PK:           func(*plan.PKPred) error { rem = append(rem, ch); return nil },
			Unique:       func(*plan.UniquePred) error { rem = append(rem, ch); return nil },
			Link:         func(*plan.LinkPred) error { rem = append(rem, ch); return nil },
			TupleInQuery: func(*plan.TupleInQueryPred) error { rem = append(rem, ch); return nil },
			SemiJoin:     func(*plan.SemiJoinPred) error { rem = append(rem, ch); return nil },
		})
		if err != nil {
			return nil, nil, nullOrder, nil, nil, false, err
		}
		if empty {
			return nil, nil, nullOrder, nil, nil, true, nil
		}
	}
	if len(rem) == 1 {
		remWhere, err = sc.evalBitmapExpr(rem[0], left, env, acct, baseRowSource)
		if err != nil {
			return nil, nil, nullOrder, nil, nil, false, err
		}
	} else if len(rem) > 1 {
		children := make([]access.BitmapPredicate, len(rem))
		for i, ch := range rem {
			ev, evalErr := sc.evalBitmapExpr(ch, left, env, acct, baseRowSource)
			if evalErr != nil {
				return nil, nil, nullOrder, nil, nil, false, evalErr
			}
			children[i] = ev
		}
		remWhere = access.AndPred{Children: children}
	}
	return lower, upper, nullOrder, remWhere, remSemis, false, nil
}
