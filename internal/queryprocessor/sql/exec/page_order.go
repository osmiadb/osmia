package exec

import (
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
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
//
//sumtype:decl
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
	tbl := pe.tables.table(pp.Scan.Table.TableRef)
	var (
		rng        access.Range
		localWhere access.BitmapPredicate
		semis      []*semiDriver
		lazyLinks  []access.AdaptiveLinkPred
		nonNullKey bool
		empty      bool
		err        error
	)
	if bp := pp.Scan.Bitmap; kind != tableRangePage {
		var whereExpr access.BitmapPredicate
		if whereExpr, semis, err = pe.scanner.evalTopLevelBitmap(usedWhere(bp.Where, env), left, env, scope.get, bitmapBaseRowSource(bp)); err != nil {
			scope.release()
			return nil, err
		}
		localWhere, lazyLinks = splitTopLevelAdaptiveLinks(whereExpr)
		rng = access.Range{Key: bp.OrderKey}
		nonNullKey = kind == tableUniquePage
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
		empty = !ok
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
		}
		bp := pp.Scan.Bitmap
		if kind == tableRangePage || bp == nil {
			src, serr := pe.scanner.chosenRangeSource(pp.Scan, env)
			if serr != nil {
				return pageEnd{}, serr
			}
			res, scanErr := access.ScanPage(pe.tx.scanSource(), pe.acct, tbl, rng, readNeed(pp.Scan, env), src, opts, fn)
			return scanPageEnd(res), scanErr
		}
		buildSel := func(acct *account.Statement, w access.BitmapPredicate) (access.Selection, access.BitmapPredicate, bool, error) {
			keys, rest, kerr := access.TakeKeys(tbl, acct, bp.OrderKey, w)
			if kerr != nil {
				return nil, nil, false, kerr
			}
			if ks, ok := keys.Get(); ok {
				if ks.IsEmpty() {
					return nil, nil, true, nil
				}
				return access.SpanRange{Key: bp.OrderKey, Keys: ks}, rest, false, nil
			}
			return access.Range{Key: bp.OrderKey}, rest, false, nil
		}
		countFn := func(tx source.ScanSource, acct *account.Statement, w access.BitmapPredicate, limit uint64) (uint64, bool, error) {
			sel, rest, isEmpty, kerr := buildSel(acct, w)
			if kerr != nil || isEmpty {
				return 0, true, kerr
			}
			src, serr := pe.scanner.chosenOrderSource(pp.Scan, bp.OrderKey, env)
			if serr != nil {
				return 0, false, serr
			}
			return pe.semis.pageCount(pp.Scan, sel, src, opts)(tx, acct, rest, limit)
		}
		chosen, chooseErr := pe.semis.chooseBitmap(pp.Scan, localWhere, semis, env, pe.acct, countFn)
		if chooseErr != nil {
			return pageEnd{}, chooseErr
		}
		sel, rest, isEmpty, kerr := buildSel(scope.get(), chosen)
		if kerr != nil || isEmpty {
			return pageEnd{}, kerr
		}
		src, serr := pe.scanner.chosenOrderSource(pp.Scan, bp.OrderKey, env)
		if serr != nil {
			return pageEnd{}, serr
		}
		opts.Where = rest
		res, scanErr := access.ScanPage(pe.tx.scanSource(), pe.acct, tbl, sel, readNeed(pp.Scan, env), src, opts, fn)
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
	tbl := pe.tables.table(pp.Scan.Table.TableRef)
	var (
		semis []*semiDriver
		scope *lazyScope
		empty bool
		err   error
		scan  pageScan
	)
	switch kind {
	case orderIndexScan:
		var opts access.BitmapPageOptions
		opts, semis, scope, empty, err = pe.scanner.bitmapOrderOptions(pp.Scan, left, env, reverse)
		if err != nil || empty {
			break
		}
		configureOrderPage(&opts.OrderPageOptions, pp, tokOpt, page)
		need := readNeed(pp.Scan, env)
		rawWhere := opts.Where
		scan = func(_ bool, fn pageRowFunc) (pageEnd, error) {
			chosen, chooseErr := pe.semis.chooseBitmap(pp.Scan, rawWhere, semis, env, pe.acct, pe.semis.bitmapPageCount(pp.Scan, tbl, opts))
			if chooseErr != nil {
				return pageEnd{}, chooseErr
			}
			bp := pp.Scan.Bitmap
			if bp.ExtraNullWhere == nil {
				keys, rest, kerr := access.TakeKeys(tbl, scope.get(), catalog.IndexKey(opts.OrderIndexID), chosen)
				if kerr != nil {
					return pageEnd{}, kerr
				}
				if ks, ok := keys.Get(); ok && ks.IsEmpty() {
					return pageEnd{}, nil
				}
				opts.Keys, opts.Where = keys, rest
				orderSrc, serr := pe.scanner.chosenOrderSource(pp.Scan, catalog.IndexKey(opts.OrderIndexID), env)
				if serr != nil {
					return pageEnd{}, serr
				}
				opts.OrderSource = readSource(orderSrc)
			} else {
				opts.Where = chosen
			}
			opts.RowSource = activeRowSource(bp, opts.Where, opts.LazyLinks, opts.OrderSource)
			res, scanErr := access.ScanBitmapPage(pe.tx.scanSource(), pe.acct, tbl, need, opts, fn)
			return bitmapPageEnd(res), scanErr
		}
	case orderCrossLinkScan:
		var opts access.CrossLinkPageOptions
		opts, semis, scope, empty, err = pe.scanner.crossLinkOrderOptions(pp.Scan, left, env, reverse)
		if err != nil || empty {
			break
		}
		configureOrderPage(&opts.OrderPageOptions, pp, tokOpt, page)
		need := readNeed(pp.Scan, env)
		rawWhere := opts.Where
		scan = func(_ bool, fn pageRowFunc) (pageEnd, error) {
			chosen, chooseErr := pe.semis.chooseBitmap(pp.Scan, rawWhere, semis, env, pe.acct, pe.semis.crossLinkPageCount(pp.Scan, opts))
			if chooseErr != nil {
				return pageEnd{}, chooseErr
			}
			opts.Where = chosen
			opts.RowSource = activeRowSource(pp.Scan.Bitmap, chosen, opts.LazyLinks, nil)
			res, scanErr := access.ScanCrossLinkPage(pe.tx.scanSource(), pe.acct, tbl, need, opts, func(row codec.Row, _ types.Value, size int) (access.PageAction, error) {
				return fn(row, size)
			})
			return bitmapPageEnd(res), scanErr
		}
	}
	if err != nil || empty {
		scope.release()
		if err != nil {
			return nil, err
		}
		return emptyPageScan{}, nil
	}
	return readyPageScan{scan: scan, clean: scope.release}, nil
}

// bitmapOrderOptions returns the options of access.ScanBitmapPage for the
// scan s in the order of its bitmap indexes, in the reverse order when
// reverse is true, and the scope that holds the values of WHERE.
func (sc *tableScanner) bitmapOrderOptions(s *plan.Scan, left []types.Value, env *bind.Env, reverse bool) (opts access.BitmapPageOptions, semis []*semiDriver, scope *lazyScope, empty bool, err error) {
	scope = &lazyScope{acct: sc.acct}
	bp := s.Bitmap
	oc := bp.OrderBy[0]
	rowSource := bitmapBaseRowSource(bp)
	opts.ScanLimit = access.DefaultPageScanLimit()
	remExpr, semis, err := sc.evalTopLevelBitmap(usedWhere(bp.Where, env), left, env, scope.get, rowSource)
	if err != nil {
		return opts, nil, scope, false, err
	}
	if bp.ExtraNullWhere != nil {
		if opts.ExtraNullWhere, err = sc.evalBitmapExpr(bp.ExtraNullWhere, left, env, scope.get, rowSource); err != nil {
			return opts, nil, scope, false, err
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
	opts.OrderSource, opts.RowSource = readSource(oc.Source), rowSource
	if opts.Columnar, err = sc.columnar(s, true, true); err != nil {
		return opts, nil, scope, false, err
	}
	return opts, semis, scope, false, nil
}

// crossLinkOrderOptions returns the options of access.ScanCrossLinkPage for
// the scan s over a 1-hop link target column s.<link>.<col>, in the reverse
// order when reverse is true. Matching 1-hop target predicates are narrowed
// via access.TakeKeys into opts.Keys in the target table's forward index space;
// residual target conditions stay inside opts.LazyLinks.
func (sc *tableScanner) crossLinkOrderOptions(s *plan.Scan, left []types.Value, env *bind.Env, reverse bool) (opts access.CrossLinkPageOptions, semis []*semiDriver, scope *lazyScope, empty bool, err error) {
	scope = &lazyScope{acct: sc.acct}
	bp := s.Bitmap
	clo := bp.CrossLinkOrder
	rowSource := bitmapBaseRowSource(bp)
	opts.Hop = sc.accessLinkHop(clo.Hop)
	opts.OrderIndexID = clo.OrderIndexID
	opts.Desc, opts.NullsFirst = flipOrderDir(clo.Desc, clo.NullsFirst, reverse)
	opts.PKDesc = bp.OrderPKDesc != reverse
	opts.OrderSource = readSource(clo.OrderSource)
	opts.RowSource = rowSource
	opts.ScanLimit = access.DefaultPageScanLimit()

	where := usedWhere(bp.Where, env)
	var remAccess []access.BitmapPredicate
	var targetSets []scanplan.KeySet
	if where != nil {
		conjuncts := []plan.BitmapPredicate{where}
		if and, ok := asPlanAnd(where); ok {
			conjuncts = and.Children
		}
		targetKey := catalog.IndexKey(clo.OrderIndexID)
		for _, ch := range conjuncts {
			if sj, ok := asPlanSemiJoin(ch); ok {
				semis = append(semis, sc.newSemiDriver(sj.Semi, sj.Leaf, left, env, scope.get, rowSource))
				continue
			}
			var handled bool
			if err := plan.MatchBitmapPredicate(ch, plan.BitmapPredicateCases[error]{
				Link: func(lp *plan.LinkPred) error {
					if len(lp.Link.Hops) != 1 || lp.Link.Hops[0].Path == nil || lp.Link.Hops[0].Path.Name != clo.Hop.Path.Name || lp.Link.TargetWhere == nil {
						return nil
					}
					handled = true
					tw, evalErr := sc.evalBitmapExpr(lp.Link.TargetWhere, left, env, scope.get, clo.Hop.TargetPKSource)
					if evalErr != nil {
						return evalErr
					}
					keys, remTarget, kerr := access.TakeKeys(opts.Hop.Target, scope.get(), targetKey, tw)
					if kerr != nil {
						return kerr
					}
					if ks, ok := keys.Get(); ok {
						if ks.IsEmpty() {
							empty = true
							return nil
						}
						targetSets = append(targetSets, ks)
					}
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
				return opts, nil, scope, false, err
			}
			if empty {
				return opts, nil, scope, true, nil
			}
			if handled {
				continue
			}
			ev, evalErr := sc.evalBitmapExpr(ch, left, env, scope.get, rowSource)
			if evalErr != nil {
				return opts, nil, scope, false, evalErr
			}
			remAccess = append(remAccess, ev)
		}
	}
	if len(targetSets) > 0 {
		merged := targetSets[0]
		for _, ks := range targetSets[1:] {
			var ierr error
			if merged, ierr = merged.Intersect(ks); ierr != nil {
				return opts, nil, scope, false, ierr
			}
			if merged.IsEmpty() {
				return opts, nil, scope, true, nil
			}
		}
		opts.Keys = opt.Some(merged)
	}
	var combined access.BitmapPredicate
	if len(remAccess) == 1 {
		combined = remAccess[0]
	} else if len(remAccess) > 1 {
		combined = access.AndPred{Children: remAccess}
	}
	opts.Where, opts.LazyLinks = splitTopLevelAdaptiveLinks(combined)
	if opts.Columnar, err = sc.columnar(s, true, true); err != nil {
		return opts, nil, scope, false, err
	}
	return opts, semis, scope, false, nil
}
