package plan

import (
	"cmp"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// finalizeBitmapReads attaches deduplicated ScanReads to every leaf, ORDER BY
// column, and cross-link hop of bp, keeping PRIMARY_KEY first followed by
// UNIQUE and INDEX rows in key_name UTF-8 byte order for both base table and
// each link hop.
func finalizeBitmapReads(t *bind.Table, bp *BitmapPlan) {
	// optional is true while the reads come from an OPTIONAL term. A read
	// stays optional while only such terms use it. The columns that the
	// uses of a read narrow are those of its required uses once it has one:
	// a run that omits the OPTIONAL terms reads it with those alone.
	optional := false
	use := func(r *ScanRead, created bool, rangeCols int) *ScanRead {
		switch {
		case created || r.Optional && !optional:
			r.Optional, r.RangeCols = optional, rangeCols
		case r.Optional == optional:
			r.RangeCols = max(r.RangeCols, rangeCols)
		}
		return r
	}
	baseByKey := map[catalog.Key]*ScanRead{}
	getBasePK := func(rangeCols int) *ScanRead {
		created := bp.PKSource == nil
		if created {
			bp.PKSource = &ScanRead{Table: *t, Key: catalog.PKKey()}
		}
		return use(bp.PKSource, created, rangeCols)
	}
	getBase := func(m map[catalog.Key]*ScanRead, k catalog.Key, rangeCols int) *ScanRead {
		r, ok := m[k]
		if !ok {
			r = &ScanRead{Table: *t, Key: k}
			m[k] = r
		}
		return use(r, !ok, rangeCols)
	}
	getBaseIdx := func(id catalog.IndexID, rangeCols int) *ScanRead {
		return getBase(baseByKey, catalog.IndexKey(id), rangeCols)
	}
	baseUniques := map[catalog.Key]*ScanRead{}
	getBaseUnique := func(k catalog.Key, rangeCols int) *ScanRead {
		return getBase(baseUniques, k, rangeCols)
	}

	type hopCollector struct {
		path    *bind.Path
		target  bind.Table
		pk      *ScanRead
		uniques map[catalog.Key]*ScanRead
		indexes map[catalog.Key]*ScanRead
	}
	hopsByPath := map[int]*hopCollector{}
	var hopOrder []int
	getHop := func(p *bind.Path, target bind.Table) *hopCollector {
		pkCols := len(target.Def.PrimaryKey.Columns)
		if hc, ok := hopsByPath[p.Index]; ok {
			use(hc.pk, false, pkCols)
			return hc
		}
		hc := &hopCollector{
			path:    p,
			target:  target,
			pk:      &ScanRead{Table: target, Key: catalog.PKKey(), Path: p.Name, PathIdent: p.PathIdent()},
			uniques: map[catalog.Key]*ScanRead{},
			indexes: map[catalog.Key]*ScanRead{},
		}
		use(hc.pk, true, pkCols)
		hopsByPath[p.Index] = hc
		hopOrder = append(hopOrder, p.Index)
		return hc
	}
	getHopRead := func(hc *hopCollector, m map[catalog.Key]*ScanRead, k catalog.Key, rangeCols int) *ScanRead {
		r, ok := m[k]
		if !ok {
			r = &ScanRead{Table: hc.target, Key: k, Path: hc.path.Name, PathIdent: hc.path.PathIdent()}
			m[k] = r
		}
		return use(r, !ok, rangeCols)
	}
	getHopUnique := func(hc *hopCollector, k catalog.Key, rangeCols int) *ScanRead {
		return getHopRead(hc, hc.uniques, k, rangeCols)
	}
	getHopIdx := func(hc *hopCollector, id catalog.IndexID, rangeCols int) *ScanRead {
		return getHopRead(hc, hc.indexes, catalog.IndexKey(id), rangeCols)
	}

	attachHopCols := func(hop *PlannedLinkHop, prevHop *hopCollector) *hopCollector {
		hc := getHop(hop.Path, hop.Target)
		hop.TargetPKSource, hop.TargetKeySource = hc.pk, hc.pk
		if k := hop.Link.TargetKeyOf(); k.Kind() == catalog.UniqueKeyKind {
			_, _, cols := catalog.KeyName(hop.Target.Def, k, -1)
			hop.TargetKeySource = getHopUnique(hc, k, len(cols))
		}
		if hop.PKPrefix {
			if prevHop == nil {
				hop.PKSource = getBasePK(len(hop.Origin.Def.LinkKeyPrefix(hop.Link)))
			} else {
				hop.PKSource = prevHop.pk
			}
			return hc
		}
		pkSrc := func() *ScanRead {
			if prevHop == nil {
				return getBasePK(1)
			}
			return prevHop.pk
		}
		idxSrc := func(id catalog.IndexID) *ScanRead {
			if prevHop == nil {
				return getBaseIdx(id, 1)
			}
			return getHopIdx(prevHop, id, 1)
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
					p.Cols[i].Source = getHopIdx(hc, p.Cols[i].IndexID, 1)
				}
				return struct{}{}
			},
			SemiJoin: func(p *SemiJoinPred) struct{} {
				attachTargetExpr(p.Leaf, hc)
				return struct{}{}
			},
			PK: func(p *PKPred) struct{} {
				p.Source = hc.pk
				return struct{}{}
			},
			Eq: func(p *EqPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			In: func(p *InPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			InQuery: func(p *InQueryPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			InArray: func(p *InArrayPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			Range: func(p *RangePred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			IsNull: func(p *IsNullPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			Has: func(p *HasPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			HasAny: func(p *HasAnyPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			HasAll: func(p *HasAllPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			Link:   func(*LinkPred) struct{} { return struct{}{} },
			Unique: func(*UniquePred) struct{} { return struct{}{} },
		})
	}

	var attachWhere func(e BitmapPredicate)
	attachWhere = func(e BitmapPredicate) {
		if e == nil {
			return
		}
		MatchBitmapPredicate(e, BitmapPredicateCases[struct{}]{
			And: func(p *AndPred) struct{} {
				for _, ch := range p.Children {
					attachWhere(ch)
				}
				return struct{}{}
			},
			Or: func(p *OrPred) struct{} {
				for _, ch := range p.Children {
					attachWhere(ch)
				}
				return struct{}{}
			},
			Not: func(p *NotPred) struct{} {
				attachWhere(p.Child)
				return struct{}{}
			},
			Optional: func(p *OptionalPred) struct{} {
				optional = true
				defer func() { optional = false }()
				attachWhere(p.Pred)
				return struct{}{}
			},
			NotDistinct: func(p *NotDistinctPred) struct{} {
				attachWhere(p.Eq)
				attachWhere(p.Null)
				return struct{}{}
			},
			TupleInQuery: func(p *TupleInQueryPred) struct{} {
				for i := range p.Cols {
					p.Cols[i].Source = getBaseIdx(p.Cols[i].IndexID, 1)
				}
				return struct{}{}
			},
			SemiJoin: func(p *SemiJoinPred) struct{} {
				attachWhere(p.Leaf)
				return struct{}{}
			},
			PK: func(p *PKPred) struct{} {
				p.Source = getBasePK(p.KeyRangeCols)
				return struct{}{}
			},
			Unique: func(p *UniquePred) struct{} {
				p.Source = getBaseUnique(p.Key, p.KeyRangeCols)
				return struct{}{}
			},
			Link: func(p *LinkPred) struct{} {
				var prev *hopCollector
				for i := range p.Link.Hops {
					prev = attachHopCols(&p.Link.Hops[i], prev)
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
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			In: func(p *InPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			InQuery: func(p *InQueryPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			InArray: func(p *InArrayPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			Range: func(p *RangePred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			IsNull: func(p *IsNullPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			Has: func(p *HasPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			HasAny: func(p *HasAnyPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			HasAll: func(p *HasAllPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
		})
	}

	if bp.OrderByKey {
		if bp.OrderKey.Kind() == catalog.UniqueKeyKind {
			bp.OrderSource = getBaseUnique(bp.OrderKey, 0)
		} else {
			bp.OrderSource = getBasePK(0)
		}
	}
	attachWhere(bp.Where)
	if omittable(bp.Where) && len(bp.OrderBy) == 0 && bp.CrossLinkOrder == nil && !bp.OrderByKey {
		// A run that omits every term of WHERE reads every row of the table
		// by its primary key, unless the order of an index or a key gives
		// the rows.
		getBasePK(0)
	}
	attachWhere(bp.ExtraNullWhere)
	for i := range bp.OrderBy {
		bp.OrderBy[i].Source = getBaseIdx(bp.OrderBy[i].IndexID, 0)
	}
	if bp.CrossLinkOrder != nil {
		hc := attachHopCols(&bp.CrossLinkOrder.Hop, nil)
		bp.CrossLinkOrder.OrderSource = getHopIdx(hc, bp.CrossLinkOrder.OrderIndexID, 0)
	}

	bp.Reads = readsByName(t.Def, baseByKey)
	bp.Uniques = readsByName(t.Def, baseUniques)

	if len(hopOrder) > 0 {
		bp.HopReads = make([]HopReadGroup, 0, len(hopOrder))
		for _, pathIdx := range hopOrder {
			hc := hopsByPath[pathIdx]
			grp := make([]*ScanRead, 0, 1+len(hc.uniques)+len(hc.indexes))
			grp = append(grp, hc.pk)
			if len(hc.uniques) > 0 {
				grp = append(grp, readsByName(hc.target.Def, hc.uniques)...)
			}
			if len(hc.indexes) > 0 {
				grp = append(grp, readsByName(hc.target.Def, hc.indexes)...)
			}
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
