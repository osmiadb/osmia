package plan

import (
	"cmp"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// finalizeBitmapReads attaches immutable ScanReads, static narrowing widths,
// and unnarrowed read_scope values to every leaf, ORDER BY column, semi-join
// fallback, and cross-link hop of bp.
func finalizeBitmapReads(t *bind.Table, bp *BitmapPlan) {
	hasBM := catalog.HasPublicBitmapIndexes(t.Def)
	hasOrderWalk := bp.OrderByKey || len(bp.OrderBy) > 0 || bp.CrossLinkOrder != nil

	// optional is true while attaching reads from an OPTIONAL term. A read
	// stays optional while only OPTIONAL terms use it. Required uses own the
	// width once any required term uses the read.
	optional := false
	inNot := false
	hasRequiredPullable := false

	use := func(r *ScanRead, created bool, rangeCols int, scope ReadScope) *ScanRead {
		nc := scanplan.NarrowedCols(rangeCols)
		switch {
		case created || r.Optional && !optional:
			r.Optional, r.RangeCols, r.Scope = optional, nc, scope
		case r.Optional == optional:
			if nc > r.RangeCols {
				r.RangeCols = nc
			}
			r.Scope = mergeScope(r.Scope, scope)
		}
		return r
	}

	baseByKey := map[catalog.Key]*ScanRead{}
	baseUniques := map[catalog.Key]*ScanRead{}
	orderWidthMap := map[scanplan.NarrowCols]*ScanRead{}

	getBasePK := func(rangeCols int, scope ReadScope) *ScanRead {
		created := bp.PKSource == nil
		if created {
			bp.PKSource = &ScanRead{Table: *t, Key: catalog.PKKey()}
		}
		return use(bp.PKSource, created, rangeCols, scope)
	}
	getBase := func(m map[catalog.Key]*ScanRead, k catalog.Key, rangeCols int, scope ReadScope) *ScanRead {
		r, ok := m[k]
		if !ok {
			r = &ScanRead{Table: *t, Key: k}
			m[k] = r
		}
		return use(r, !ok, rangeCols, scope)
	}
	getBaseIdx := func(id catalog.IndexID, rangeCols int, scope ReadScope) *ScanRead {
		return getBase(baseByKey, catalog.IndexKey(id), rangeCols, scope)
	}
	getBaseUnique := func(k catalog.Key, rangeCols int, scope ReadScope) *ScanRead {
		return getBase(baseUniques, k, rangeCols, scope)
	}

	type keyWidth struct {
		key   catalog.Key
		width scanplan.NarrowCols
	}
	type hopCollector struct {
		path    *bind.Path
		target  bind.Table
		pks     map[scanplan.NarrowCols]*ScanRead
		uniques map[keyWidth]*ScanRead
		indexes map[catalog.Key]*ScanRead
	}
	hopsByPath := map[int]*hopCollector{}
	var hopOrder []int
	getHop := func(p *bind.Path, target bind.Table) *hopCollector {
		if hc, ok := hopsByPath[p.Index]; ok {
			return hc
		}
		hc := &hopCollector{
			path:    p,
			target:  target,
			pks:     map[scanplan.NarrowCols]*ScanRead{},
			uniques: map[keyWidth]*ScanRead{},
			indexes: map[catalog.Key]*ScanRead{},
		}
		hopsByPath[p.Index] = hc
		hopOrder = append(hopOrder, p.Index)
		return hc
	}
	getHopPK := func(hc *hopCollector, width int) *ScanRead {
		w := scanplan.NarrowedCols(width)
		r, ok := hc.pks[w]
		if !ok {
			r = &ScanRead{Table: hc.target, Key: catalog.PKKey(), Path: hc.path.Name, PathIdent: hc.path.PathIdent()}
			hc.pks[w] = r
		}
		return use(r, !ok, width, ScopeFull)
	}
	getHopUnique := func(hc *hopCollector, k catalog.Key, width int) *ScanRead {
		kw := keyWidth{key: k, width: scanplan.NarrowedCols(width)}
		r, ok := hc.uniques[kw]
		if !ok {
			r = &ScanRead{Table: hc.target, Key: k, Path: hc.path.Name, PathIdent: hc.path.PathIdent()}
			hc.uniques[kw] = r
		}
		return use(r, !ok, width, ScopeFull)
	}
	getHopIdx := func(hc *hopCollector, id catalog.IndexID, rangeCols int, scope ReadScope) *ScanRead {
		k := catalog.IndexKey(id)
		r, ok := hc.indexes[k]
		if !ok {
			r = &ScanRead{Table: hc.target, Key: k, Path: hc.path.Name, PathIdent: hc.path.PathIdent()}
			hc.indexes[k] = r
		}
		return use(r, !ok, rangeCols, scope)
	}

	firstNonTenantFallbackKey := func(hop *PlannedLinkHop) (catalog.Key, bool) {
		if hop.PKPrefix {
			return catalog.PKKey(), true
		}
		for _, c := range hop.Cols {
			var (
				key catalog.Key
				ok  bool
			)
			scanplan.MatchLinkColSource(c.Access, scanplan.LinkColSourceCases[*ScanRead, struct{}]{
				Tenant:   func(scanplan.LinkColTenant[*ScanRead]) struct{} { return struct{}{} },
				PKPrefix: func(scanplan.LinkColPKPrefix[*ScanRead]) struct{} { key, ok = catalog.PKKey(), true; return struct{}{} },
				SolePK:   func(scanplan.LinkColSolePK[*ScanRead]) struct{} { key, ok = catalog.PKKey(), true; return struct{}{} },
				Index: func(ci scanplan.LinkColIndex[*ScanRead]) struct{} {
					key, ok = catalog.IndexKey(ci.IndexID), true
					return struct{}{}
				},
			})
			if ok {
				return key, true
			}
		}
		return catalog.Key{}, false
	}

	newPullBackRead := func(key catalog.Key, rangeCols int) *ScanRead {
		r := &ScanRead{
			Table:     *t,
			Key:       key,
			RangeCols: scanplan.NarrowedCols(rangeCols),
			Scope:     ScopeFull,
			Optional:  optional,
		}
		bp.PullBacks = append(bp.PullBacks, r)
		return r
	}

	// attachHopCols attaches reads for one link hop. For hop0 (prevHop == nil)
	// inside a LinkPred (isOrderHop == false), each pull-back owns its own
	// ScanRead in bp.PullBacks rather than merging into local key reads.
	attachHopCols := func(hop *PlannedLinkHop, prevHop *hopCollector, topLevelLink, isOrderHop bool, isSingleHop bool) *hopCollector {
		hc := getHop(hop.Path, hop.Target)
		fullPK := getHopPK(hc, len(hop.Target.Def.PrimaryKey.Columns))
		hop.TargetPKSource, hop.TargetKeySource = fullPK, fullPK
		if k := hop.Link.TargetKeyOf(); k.Kind() == catalog.UniqueKeyKind {
			_, _, cols := catalog.KeyName(hop.Target.Def, k, -1)
			hop.TargetKeySource = getHopUnique(hc, k, len(cols))
		}
		// Under OrderByKey, hop0 only probes rows yielded by the key walk.
		if prevHop == nil && bp.OrderByKey && !isOrderHop {
			return hc
		}
		// On a 0-bitmap origin, hop0 can be pulled back only when it is a
		// 1-hop non-nullable PK-prefix link.
		if prevHop == nil && !hasBM && !isOrderHop {
			if isSingleHop && !hop.Nullable && hop.PKPrefix {
				hop.PKSource = newPullBackRead(catalog.PKKey(), len(hop.Origin.Def.LinkKeyPrefix(hop.Link)))
				if !optional {
					hasRequiredPullable = true
				}
			}
			return hc
		}
		// On a bitmap origin with no required local bitmap condition and no
		// order walk, each top-level link also owns an ADAPTIVE fallback read.
		if prevHop == nil && hasBM && !hasOrderWalk && !hasRequiredLocalBitmap(bp.Where) && topLevelLink && !isOrderHop {
			if fbKey, ok := firstNonTenantFallbackKey(hop); ok {
				fb := &ScanRead{
					Table:    *t,
					Key:      fbKey,
					Scope:    ScopeAdaptive,
					Optional: optional,
				}
				hop.FallbackSource = fb
				bp.LinkFallbacks = append(bp.LinkFallbacks, fb)
			}
		}
		if hop.PKPrefix {
			prefixLen := len(hop.Origin.Def.LinkKeyPrefix(hop.Link))
			if prevHop == nil {
				if isOrderHop {
					hop.PKSource = getBasePK(prefixLen, ScopeFull)
				} else {
					hop.PKSource = newPullBackRead(catalog.PKKey(), prefixLen)
				}
			} else {
				hop.PKSource = getHopPK(prevHop, prefixLen)
			}
			return hc
		}
		pkSrc := func() *ScanRead {
			if prevHop == nil {
				if isOrderHop {
					return getBasePK(1, ScopeFull)
				}
				return newPullBackRead(catalog.PKKey(), 1)
			}
			return getHopPK(prevHop, 1)
		}
		idxSrc := func(id catalog.IndexID) *ScanRead {
			if prevHop == nil {
				if isOrderHop {
					return getBaseIdx(id, 1, ScopeFull)
				}
				return newPullBackRead(catalog.IndexKey(id), 1)
			}
			return getHopIdx(prevHop, id, 1, ScopeFull)
		}
		for i := range hop.Cols {
			hop.Cols[i].Access = scanplan.MatchLinkColSource(hop.Cols[i].Access, scanplan.LinkColSourceCases[*ScanRead, scanplan.LinkColSource[*ScanRead]]{
				Tenant:   func(c scanplan.LinkColTenant[*ScanRead]) scanplan.LinkColSource[*ScanRead] { return c },
				PKPrefix: func(c scanplan.LinkColPKPrefix[*ScanRead]) scanplan.LinkColSource[*ScanRead] { return c },
				SolePK: func(scanplan.LinkColSolePK[*ScanRead]) scanplan.LinkColSource[*ScanRead] {
					src := pkSrc()
					hop.PKSource = src
					return scanplan.LinkColSolePK[*ScanRead]{Source: src}
				},
				Index: func(c scanplan.LinkColIndex[*ScanRead]) scanplan.LinkColSource[*ScanRead] {
					return scanplan.LinkColIndex[*ScanRead]{IndexID: c.IndexID, Source: idxSrc(c.IndexID)}
				},
			})
		}
		return hc
	}

	var attachTargetExpr func(e BitmapPredicate, hc *hopCollector)
	attachTargetExpr = func(e BitmapPredicate, hc *hopCollector) {
		if e == nil {
			return
		}
		MatchBitmapPredicate(e, BitmapPredicateCases[struct{}]{
			And: func(p *AndPred) struct{} {
				for _, ch := range p.Children {
					attachTargetExpr(ch, hc)
				}
				return struct{}{}
			},
			Or: func(p *OrPred) struct{} {
				for _, ch := range p.Children {
					attachTargetExpr(ch, hc)
				}
				return struct{}{}
			},
			Not: func(p *NotPred) struct{} {
				attachTargetExpr(p.Child, hc)
				return struct{}{}
			},
			Optional: func(p *OptionalPred) struct{} {
				attachTargetExpr(p.Pred, hc)
				return struct{}{}
			},
			NotDistinct: func(p *NotDistinctPred) struct{} {
				attachTargetExpr(p.Eq, hc)
				attachTargetExpr(p.Null, hc)
				return struct{}{}
			},
			TupleInQuery: func(p *TupleInQueryPred) struct{} {
				for i := range p.Cols {
					p.Cols[i].Source = getHopIdx(hc, p.Cols[i].IndexID, 1, ScopeFull)
				}
				return struct{}{}
			},
			SemiJoin: func(p *SemiJoinPred) struct{} {
				attachTargetExpr(p.Leaf, hc)
				return struct{}{}
			},
			PK: func(p *PKPred) struct{} {
				p.Source = getHopPK(hc, p.KeyRangeCols)
				return struct{}{}
			},
			Unique: func(p *UniquePred) struct{} {
				p.Source = getHopUnique(hc, p.Key, p.KeyRangeCols)
				return struct{}{}
			},
			Eq: func(p *EqPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			In: func(p *InPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			InQuery: func(p *InQueryPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			InArray: func(p *InArrayPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			Range: func(p *RangePred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			IsNull: func(p *IsNullPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			Has: func(p *HasPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			HasAny: func(p *HasAnyPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			HasAll: func(p *HasAllPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			Link: func(*LinkPred) struct{} { return struct{}{} },
		})
	}

	reuseOrder0Not := func(id catalog.IndexID) *ScanRead {
		if inNot && len(bp.OrderBy) > 0 && bp.ExtraNullWhere == nil && bp.OrderBy[0].IndexID == id && !bp.OrderBy[0].Source.RangeCols.IsNarrowed() {
			return bp.OrderBy[0].Source
		}
		return nil
	}

	attachOrderKeyWidth := func(key catalog.Key, w int) *ScanRead {
		nc := scanplan.NarrowedCols(w)
		if r, ok := orderWidthMap[nc]; ok {
			return r
		}
		if key.Kind() == catalog.PrimaryKeyKind {
			return getBasePK(w, ScopeFull)
		}
		return getBaseUnique(key, w, ScopeFull)
	}

	var attachWhere func(e BitmapPredicate, topLevel bool)
	attachWhere = func(e BitmapPredicate, topLevel bool) {
		if e == nil {
			return
		}
		MatchBitmapPredicate(e, BitmapPredicateCases[struct{}]{
			And: func(p *AndPred) struct{} {
				for _, ch := range p.Children {
					attachWhere(ch, topLevel)
				}
				return struct{}{}
			},
			Or: func(p *OrPred) struct{} {
				for _, ch := range p.Children {
					attachWhere(ch, false)
				}
				return struct{}{}
			},
			Not: func(p *NotPred) struct{} {
				prevNot := inNot
				inNot = true
				defer func() { inNot = prevNot }()
				attachWhere(p.Child, topLevel && isLinkPred(p.Child))
				return struct{}{}
			},
			Optional: func(p *OptionalPred) struct{} {
				prevOpt := optional
				optional = true
				defer func() { optional = prevOpt }()
				attachWhere(p.Pred, topLevel)
				return struct{}{}
			},
			NotDistinct: func(p *NotDistinctPred) struct{} {
				attachWhere(p.Eq, topLevel)
				attachWhere(p.Null, topLevel)
				return struct{}{}
			},
			TupleInQuery: func(p *TupleInQueryPred) struct{} {
				for i := range p.Cols {
					p.Cols[i].Source = getBaseIdx(p.Cols[i].IndexID, 1, ScopeFull)
				}
				return struct{}{}
			},
			SemiJoin: func(p *SemiJoinPred) struct{} {
				attachWhere(p.Leaf, false)
				return struct{}{}
			},
			PK: func(p *PKPred) struct{} {
				if bp.OrderByKey && bp.OrderKey.Kind() == catalog.PrimaryKeyKind {
					p.Source = attachOrderKeyWidth(bp.OrderKey, p.KeyRangeCols)
					return struct{}{}
				}
				p.Source = getBasePK(p.KeyRangeCols, ScopeFull)
				return struct{}{}
			},
			Unique: func(p *UniquePred) struct{} {
				if bp.OrderByKey && bp.OrderKey == p.Key {
					p.Source = attachOrderKeyWidth(bp.OrderKey, p.KeyRangeCols)
					return struct{}{}
				}
				p.Source = getBaseUnique(p.Key, p.KeyRangeCols, ScopeFull)
				return struct{}{}
			},
			Link: func(p *LinkPred) struct{} {
				var prev *hopCollector
				singleHop := len(p.Link.Hops) == 1
				for i := range p.Link.Hops {
					prev = attachHopCols(&p.Link.Hops[i], prev, topLevel, false, singleHop)
				}
				if p.Link.TargetWhere != nil {
					attachTargetExpr(p.Link.TargetWhere, prev)
				}
				if p.Link.TargetUnique != nil {
					p.Link.TargetUnique.Source = getHopUnique(prev, p.Link.TargetUnique.Range.Key, len(p.Link.TargetUnique.Range.Columns))
				}
				return struct{}{}
			},
			Eq: func(p *EqPred) struct{} {
				if r := reuseOrder0Not(p.IndexID); r != nil {
					p.Source = r
					return struct{}{}
				}
				p.Source = getBaseIdx(p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			In: func(p *InPred) struct{} {
				if r := reuseOrder0Not(p.IndexID); r != nil {
					p.Source = r
					return struct{}{}
				}
				p.Source = getBaseIdx(p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			InQuery: func(p *InQueryPred) struct{} {
				if r := reuseOrder0Not(p.IndexID); r != nil {
					p.Source = r
					return struct{}{}
				}
				p.Source = getBaseIdx(p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			InArray: func(p *InArrayPred) struct{} {
				if r := reuseOrder0Not(p.IndexID); r != nil {
					p.Source = r
					return struct{}{}
				}
				p.Source = getBaseIdx(p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			Range: func(p *RangePred) struct{} {
				if r := reuseOrder0Not(p.IndexID); r != nil {
					p.Source = r
					return struct{}{}
				}
				p.Source = getBaseIdx(p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			IsNull: func(p *IsNullPred) struct{} {
				if r := reuseOrder0Not(p.IndexID); r != nil {
					p.Source = r
					return struct{}{}
				}
				p.Source = getBaseIdx(p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			Has: func(p *HasPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			HasAny: func(p *HasAnyPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
			HasAll: func(p *HasAllPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1, ScopeFull)
				return struct{}{}
			},
		})
	}

	whereToAttach := bp.Where
	switch {
	case bp.OrderByKey:
		widths := reachableOrderWidths(t.Def, bp.OrderKey, bp.Where)
		whereToAttach = splitWalkExact(bp.Where, func(leaf BitmapPredicate) bool {
			return isExactForKey(t.Def, bp.OrderKey, leaf)
		})
		for _, w := range widths {
			scope := ScopeFull
			if !w.IsNarrowed() && len(widths) > 1 {
				scope = ScopeAdaptive
			}
			r := &ScanRead{Table: *t, Key: bp.OrderKey, RangeCols: w, Scope: scope}
			bp.OrderWidths = append(bp.OrderWidths, OrderWidth{Width: w, Source: r})
			orderWidthMap[w] = r
		}
		bp.OrderSource = bp.OrderWidths[0].Source
	case len(bp.OrderBy) > 0:
		oc0 := bp.OrderBy[0]
		k0 := catalog.IndexKey(oc0.IndexID)
		if bp.ExtraNullWhere != nil {
			r := &ScanRead{Table: *t, Key: k0, RangeCols: scanplan.Unnarrowed(), Scope: ScopeFull}
			bp.OrderWidths = []OrderWidth{{Width: scanplan.Unnarrowed(), Source: r}}
			orderWidthMap[scanplan.Unnarrowed()] = r
			bp.OrderBy[0].Source = r
		} else {
			widths := reachableOrderWidths(t.Def, k0, bp.Where)
			whereToAttach = splitWalkExact(bp.Where, func(leaf BitmapPredicate) bool {
				return isExactForIndex(t.Def, oc0.IndexID, leaf)
			})
			for _, w := range widths {
				scope := ScopeFull
				if !w.IsNarrowed() && (len(widths) > 1 || (hasRequiredResidualBitmap(whereToAttach) && !alwaysCoversIndex(whereToAttach, oc0.IndexID))) {
					scope = ScopeAdaptive
				}
				r := &ScanRead{Table: *t, Key: k0, RangeCols: w, Scope: scope}
				bp.OrderWidths = append(bp.OrderWidths, OrderWidth{Width: w, Source: r})
				orderWidthMap[w] = r
			}
			bp.OrderBy[0].Source = bp.OrderWidths[0].Source
		}
	case bp.CrossLinkOrder != nil:
		clo := bp.CrossLinkOrder
		targetKey := catalog.IndexKey(clo.OrderIndexID)
		var targetPred BitmapPredicate
		targetPred, whereToAttach = crossLinkTargetPred(bp.Where, clo.Hop.Path, clo.Hop.Target.Def, clo.OrderIndexID)
		w := narrowWidth(clo.Hop.Target.Def, targetKey, targetPred)
		hc := attachHopCols(&clo.Hop, nil, false, true, true)
		clo.OrderSource = getHopIdx(hc, clo.OrderIndexID, w.Cols(), ScopeFull)
	}

	attachWhere(whereToAttach, true)
	attachWhere(bp.ExtraNullWhere, false)

	// Attach later ORDER BY indexes: reuse the required WHERE RANGE read if
	// WHERE narrows that index; otherwise emit an unnarrowed CANDIDATES read.
	for i := 1; i < len(bp.OrderBy); i++ {
		idxID := bp.OrderBy[i].IndexID
		ki := catalog.IndexKey(idxID)
		if narrowWidth(t.Def, ki, bp.Where).IsNarrowed() {
			if r, ok := baseByKey[ki]; ok && !r.Optional && r.RangeCols.IsNarrowed() {
				bp.OrderBy[i].Source = r
				continue
			}
			bp.OrderBy[i].Source = getBaseIdx(idxID, 1, ScopeFull)
			continue
		}
		cand := &ScanRead{Table: *t, Key: ki, Scope: ScopeCandidates}
		bp.OrderBy[i].Source = cand
		bp.PullBacks = append(bp.PullBacks, cand)
	}

	if hasTopLevelSemiJoin(bp.Where) && !hasRequiredLocalBitmap(bp.Where) && !hasRequiredLink(bp.Where) && !hasOrderWalk {
		bp.PKFallbackSource = &ScanRead{Table: *t, Key: catalog.PKKey(), Scope: ScopeAdaptive}
	}

	if !hasBM && !bp.OrderByKey {
		scope := ScopeFull
		if hasRequiredPullable {
			scope = ScopeAdaptive
		}
		getBasePK(0, scope)
	} else if omittable(bp.Where) && !hasOrderWalk {
		// A run that omits every term of WHERE reads every row of the table
		// by its primary key, unless the order of an index or a key gives
		// the rows.
		getBasePK(0, ScopeFull)
	}

	bp.Reads = readsByName(t.Def, baseByKey)
	bp.Uniques = readsByName(t.Def, baseUniques)

	if len(hopOrder) > 0 {
		bp.HopReads = make([]HopReadGroup, 0, len(hopOrder))
		for _, pathIdx := range hopOrder {
			hc := hopsByPath[pathIdx]
			grp := make([]*ScanRead, 0, len(hc.pks)+len(hc.uniques)+len(hc.indexes))
			for _, r := range hc.pks {
				grp = append(grp, r)
			}
			for _, r := range hc.uniques {
				grp = append(grp, r)
			}
			for _, r := range hc.indexes {
				grp = append(grp, r)
			}
			slices.SortFunc(grp, func(a, b *ScanRead) int {
				_, aName, aCols := catalog.KeyName(hc.target.Def, a.Key, a.RangeCols.Cols())
				_, bName, bCols := catalog.KeyName(hc.target.Def, b.Key, b.RangeCols.Cols())
				aType, _, _ := catalog.KeyName(hc.target.Def, a.Key, 0)
				bType, _, _ := catalog.KeyName(hc.target.Def, b.Key, 0)
				return cmp.Or(
					cmp.Compare(keyRank(aType), keyRank(bType)),
					cmp.Compare(aName, bName),
					cmp.Compare(len(aCols), len(bCols)),
				)
			})
			bp.HopReads = append(bp.HopReads, HopReadGroup{Path: hc.path, Reads: grp})
		}
	}
}

// readsByName returns the reads of reads, keys of the table def, in the
// UTF-8 byte order of the names of their keys.
func readsByName(def *catalog.Table, reads map[catalog.Key]*ScanRead) []*ScanRead {
	out := make([]*ScanRead, 0, len(reads))
	for _, r := range reads {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b *ScanRead) int {
		_, aName, _ := catalog.KeyName(def, a.Key, 0)
		_, bName, _ := catalog.KeyName(def, b.Key, 0)
		return cmp.Compare(aName, bName)
	})
	return out
}
