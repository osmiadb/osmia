package rangegen

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// smallCandidateLimit mirrors access.SmallCandidateLimit: the most
// candidates that CandidateTopK and the order of one value of the first
// ORDER BY column by row_id_map hold in any case.
func smallCandidateLimit() int { return int(testport.Threshold(1024, 4)) }

// sparseOrderDenom mirrors access.SparseOrderDenom.
const sparseOrderDenom = 16

// orderScanReq is a scan of a bitmap plan in the order of its indexes, as
// access.ScanBitmapPage reads it.
type orderScanReq struct {
	where      *Expr
	pred       *compiledPred
	inSets     map[*syntax.In]sqlmodel.InSet
	hOuter     []history.Value
	outerTable *TableDef
	outerRow   []Value
	dynSets    map[*Expr]*DynInSet
	// filter is true when the caller drops the rows for which where does
	// not hold, and residual when it can drop a row of the bitmap of WHERE.
	filter, residual bool
	// want is the most rows that the caller takes, or 0 for every row.
	want int
	// pageSize is the size of a page, or 0 for a scan without pages, which
	// stops after limit rows when limit > 0.
	pageSize int
	limit    int
	reverse  bool
	boundary *ShadowPageBoundary
	// cutoffAfter > 0 cuts the scan off after that many units.
	cutoffAfter int
}

// orderScanRes is the outcome of shadowOrderScan.
type orderScanRes struct {
	rows                              []ShadowRow
	hasMore, cutOff                   bool
	lookahead, cutoffRow, pastStopRow *ShadowRow
}

// sparse reports whether n candidates are fewer than one in
// sparseOrderDenom of the row IDs that the tenant has used.
func (s *orderShadow) sparse(n int) bool {
	used := int(s.db.Table(s.ten, s.t.Name).NextRowID) - 1
	return used > 0 && n <= (used-1)/sparseOrderDenom
}

// orderStreamProbeLimit mirrors access.OrderStreamProbeLimit.
func orderStreamProbeLimit() int { return int(testport.Threshold(4096, 16)) }

// orderPhase is a phase of the walk of the 0x00 entries of the first ORDER
// BY column: the NULL value, or the values in the bounds.
type orderPhase struct {
	isNull bool
	desc   bool
	lo, hi *Value
	loIncl bool
	hiIncl bool
}

func (ph orderPhase) holds(v Value) bool {
	if ph.isNull || v.Null {
		return ph.isNull == v.Null
	}
	return withinBounds(v, ph.lo, ph.loIncl, ph.hi, ph.hiIncl)
}

// orderShadow is one run of shadowOrderScan.
type orderShadow struct {
	db     *ShadowDB
	ten    string
	sp     *ScanPlan
	t      *TableDef
	req    orderScanReq
	rec    *readRecorder
	keys   []SortKey
	pkDesc bool
	rowSrc ReadSource
	phases []orderPhase
	rowOf  map[uint64]ShadowRow

	units    int
	accepted int
	// probed counts the 0x00 entries of the first ORDER BY column that the
	// walk read, and walked holds the candidates in them while the walk can
	// pivot to CandidateTopK.
	probed    int
	walked    map[uint64]bool
	lookahead bool
	done      bool
	res       orderScanRes
	// seq holds the candidates in the order in which the scan takes them,
	// and stop the place in it of the lookahead or the cutoff.
	seq  []ShadowRow
	stop int
}

// shadowOrderScan mirrors access.ScanBitmapPage for the bitmap plan sp of
// the tenant ten, as orderScan in access says: the way that the scan takes,
// the rows that it passes, the units that count toward ScanLimit, and the
// reads that it records.
func shadowOrderScan(db *ShadowDB, ten string, sp *ScanPlan, req orderScanReq, rec *readRecorder) orderScanRes {
	t := sp.Table
	s := &orderShadow{db: db, ten: ten, sp: sp, t: t, req: req, rec: rec, stop: -1}
	s.keys = slices.Clone(sp.BMOrderKeys)
	s.pkDesc = sp.OrderPKDesc
	if req.reverse {
		for i := range s.keys {
			s.keys[i].Desc, s.keys[i].NullsFirst = !s.keys[i].Desc, !s.keys[i].NullsFirst
		}
		s.pkDesc = !s.pkDesc
	}
	s.rowSrc = bmIndexSource(sp, sp.BMOrderCols[0].Name)
	s.rowOf = map[uint64]ShadowRow{}
	for _, r := range db.Table(ten, t.Name).Rows {
		s.rowOf[r.RowID] = r
	}

	split := splitShadowOrderWhere(usedBM(sp.BMWhere), sp.BMOrderCols[0])
	if split.empty {
		return s.res
	}
	var whereIDs []uint64
	if split.rem != nil {
		whereIDs = evalShadowBitmap(db, ten, sp, split.rem, req.outerRow, req.dynSets, rec)
		if len(whereIDs) == 0 {
			return s.res
		}
	}
	s.phases = s.buildPhases(split)

	if split.rem != nil {
		card := len(whereIDs)
		if card <= smallCandidateLimit() || s.sparse(card) {
			s.topK(whereIDs, nil)
			s.finish()
			return s.res
		}
	}
	var whereSet map[uint64]bool
	if split.rem != nil {
		whereSet = map[uint64]bool{}
		for _, id := range whereIDs {
			whereSet[id] = true
		}
	}
	s.forward(whereSet)
	s.finish()
	return s.res
}

// buildPhases returns the phases of the walk of the first ORDER BY column,
// with the bounds of split and the boundary of the page.
func (s *orderShadow) buildPhases(split orderSplit) []orderPhase {
	k0 := s.keys[0]
	includeNull := !split.excludeNull
	includeNonNull := !split.nullOnly
	lo, loIncl, hi, hiIncl := split.lo, split.loIncl, split.hi, split.hiIncl
	if includeNonNull && split.bounded {
		includeNull = false
		includeNonNull = !split.noValue
	}
	if b := s.req.boundary; b != nil {
		v := b.OrderVals[0]
		if v.Null {
			if !k0.NullsFirst {
				includeNonNull = false
			}
		} else {
			if k0.NullsFirst {
				includeNull = false
			}
			if !k0.Desc {
				if lo == nil || Compare(v, *lo) > 0 || Compare(v, *lo) == 0 && loIncl {
					lo, loIncl = &v, true
				}
			} else if hi == nil || Compare(v, *hi) < 0 || Compare(v, *hi) == 0 && hiIncl {
				hi, hiIncl = &v, true
			}
		}
	}
	if lo != nil && hi != nil {
		if c := Compare(*lo, *hi); c > 0 || c == 0 && (!loIncl || !hiIncl) {
			includeNonNull = false
		}
	}
	nonNull := orderPhase{desc: k0.Desc, lo: lo, loIncl: loIncl, hi: hi, hiIncl: hiIncl}
	var phases []orderPhase
	if k0.NullsFirst {
		if includeNull {
			phases = append(phases, orderPhase{isNull: true})
		}
		if includeNonNull {
			phases = append(phases, nonNull)
		}
	} else {
		if includeNonNull {
			phases = append(phases, nonNull)
		}
		if includeNull {
			phases = append(phases, orderPhase{isNull: true})
		}
	}
	return phases
}

// cmpRows compares two rows by the ORDER BY columns from first on, in the
// order of the scan, and then by the primary key.
func (s *orderShadow) cmpRows(a, b []Value, first int) int {
	for i := first; i < len(s.keys); i++ {
		k := s.keys[i]
		if c := CompareNullable(a[k.Col], b[k.Col], k.Desc, k.NullsFirst); c != 0 {
			return c
		}
	}
	return s.cmpPK(ExtractPK(s.t, a), ExtractPK(s.t, b))
}

func (s *orderShadow) cmpPK(a, b []Value) int {
	c := CompareTuple(a, b)
	if s.pkDesc {
		return -c
	}
	return c
}

// pastBoundary reports whether the row r, whose first ORDER BY columns
// before first equal those of the boundary, is past the boundary on the
// columns from first on and the primary key.
func (s *orderShadow) pastBoundary(r []Value, first int) bool {
	b := s.req.boundary
	for i := first; i < len(s.keys); i++ {
		k := s.keys[i]
		if c := CompareNullable(r[k.Col], b.OrderVals[i], k.Desc, k.NullsFirst); c != 0 {
			return c > 0
		}
	}
	c := s.cmpPK(ExtractPK(s.t, r), b.PK)
	return c > 0 || c == 0 && b.Inclusive
}

// isBoundary reports whether v is the value of the first ORDER BY column of
// the boundary.
func (s *orderShadow) isBoundary(v Value) bool {
	b := s.req.boundary
	return b != nil && !b.SkipOrderValue && b.OrderVals[0].Equal(v)
}

// recordRevSet records the reverse bitmap reads of the candidates ids on
// the ORDER BY columns from first on.
func (s *orderShadow) recordRevSet(ids []uint64, first int) {
	if s.rec == nil {
		return
	}
	set := map[uint64]bool{}
	for _, id := range ids {
		set[id] = true
	}
	for _, ix := range s.sp.BMOrderCols[first:] {
		s.rec.add(ReadSpan{Source: bmIndexSource(s.sp, ix.Name), Tenant: s.ten, Table: s.t.Name, Kind: SpanBitmapRevSet, IndexName: ix.Name, RowIDs: set})
	}
}

// group is one value of the first ORDER BY column that the walk passes, and
// charged is true when a unit of it counted.
type group struct {
	val     Value
	ids     []uint64
	charged bool
	phase   *phaseRec
}

// phaseRec is the value of the first ORDER BY column up to which the walk
// of a phase records its span.
type phaseRec struct {
	bound *Value
}

func (g *group) mark() {
	if g != nil && g.phase != nil {
		v := g.val
		g.phase.bound = &v
	}
}

// take counts one unit of g, or stops the scan through false when it cuts
// the scan off there.
func (s *orderShadow) take(g *group, at ShadowRow) bool {
	if s.req.cutoffAfter > 0 && s.units >= s.req.cutoffAfter {
		s.res.hasMore, s.res.cutOff = true, true
		cp := at.Clone()
		s.res.cutoffRow = &cp
		s.done = true
		return false
	}
	g.mark()
	if g != nil {
		g.charged = true
	}
	s.units++
	return true
}

// emit passes the row r to the caller.
func (s *orderShadow) emit(r ShadowRow) {
	if s.req.filter && s.req.pred != nil && s.req.pred.evalPrepared(r.Values, s.req.hOuter, s.req.inSets) != TruthTrue {
		return
	}
	s.res.rows = append(s.res.rows, r.Clone())
	s.accepted++
	switch {
	case s.req.pageSize > 0 && s.accepted >= s.req.pageSize:
		s.lookahead = true
	case s.req.pageSize == 0 && s.req.limit > 0 && s.accepted >= s.req.limit:
		s.done = true
	}
}

// lookaheadAt stops the scan at the row r, which tells that the page has
// more rows.
func (s *orderShadow) lookaheadAt(g *group, r ShadowRow) {
	g.mark()
	s.res.hasMore = true
	cp := r.Clone()
	s.res.lookahead = &cp
	s.done = true
}

// visit passes the candidate r as one unit, with the reads of its row: its
// row_id_map key when the scan orders by the primary key, and its row, or
// the reverse entries of the columns that the keys of the scan do not hold.
func (s *orderShadow) visit(g *group, r ShadowRow, byPK bool) {
	if s.lookahead {
		s.lookaheadAt(g, r)
		return
	}
	if !s.take(g, r) {
		return
	}
	if s.rec != nil {
		if byPK {
			s.rec.add(ReadSpan{Source: s.rowSrc, Tenant: s.ten, Table: s.t.Name, Kind: SpanRowIDMapPoint, RowID: r.RowID})
		}
		if s.sp.Cover.Covered {
			for _, ix := range s.sp.Cover.ReverseCols {
				s.rec.add(ReadSpan{Source: s.rowSrc, Tenant: s.ten, Table: s.t.Name, Kind: SpanBitmapRevPoint, IndexName: ix.Name, RowID: r.RowID})
			}
		} else {
			s.rec.add(ReadSpan{Source: s.rowSrc, Tenant: s.ten, Table: s.t.Name, Kind: SpanTableRowPoint, PointPK: ExtractPK(s.t, r.Values)})
		}
	}
	s.emit(r)
}

// topK mirrors CandidateTopK over the candidates ids, of the value g of the
// first ORDER BY column or of the whole scan for a nil g: it records their
// reverse entries, and passes those past the boundary in the order of the
// scan.
func (s *orderShadow) topK(ids []uint64, g *group) {
	first := 0
	if g != nil {
		first = 1
	}
	s.recordRevSet(ids, first)
	var cands []ShadowRow
	for _, id := range ids {
		r := s.rowOf[id]
		if g == nil {
			v := r.Values[s.keys[0].Col]
			if !slices.ContainsFunc(s.phases, func(ph orderPhase) bool { return ph.holds(v) }) {
				continue
			}
			if s.isBoundary(v) && !s.pastBoundary(r.Values, 1) {
				continue
			}
		} else if s.isBoundary(g.val) && !s.pastBoundary(r.Values, 1) {
			continue
		}
		cands = append(cands, r)
	}
	slices.SortFunc(cands, func(a, b ShadowRow) int { return s.cmpRows(a.Values, b.Values, first) })
	s.run(g, cands, true)
}

// run visits the rows rows of g in their order, and counts g as one unit
// when it visited none.
func (s *orderShadow) run(g *group, rows []ShadowRow, byPK bool) {
	start := len(s.seq)
	s.seq = append(s.seq, rows...)
	for i, r := range rows {
		if s.done {
			return
		}
		s.visit(g, r, byPK)
		if s.done && s.stop < 0 {
			s.stop = start + i
		}
	}
	if !s.done && g != nil && !g.charged {
		s.emptyGroup(g)
	}
}

// emptyGroup counts the value g, which has no row past the boundary, as
// one unit.
func (s *orderShadow) emptyGroup(g *group) {
	g.mark()
	s.units++
}

// forward mirrors ForwardOrderStream: the walk of the values of the first
// ORDER BY column, phase by phase, with the candidates whereSet, or every
// row for nil. A walk over candidates for a caller that takes at most want
// rows pivots to CandidateTopK over the candidates that it did not read,
// at the first value of a phase after the first, once it read
// orderStreamProbeLimit entries: one for each chunk of the row IDs of a
// value.
func (s *orderShadow) forward(whereSet map[uint64]bool) {
	t := s.t
	k0 := s.keys[0]
	col := k0.Col
	if whereSet != nil && s.req.want > 0 {
		s.walked = map[uint64]bool{}
	}
	for _, ph := range s.phases {
		if s.done {
			return
		}
		var vals []Value
		byVal := map[string][]uint64{}
		for _, r := range s.db.Table(s.ten, t.Name).Rows {
			v := r.Values[col]
			if !ph.holds(v) {
				continue
			}
			key := v.SQL()
			if _, ok := byVal[key]; !ok {
				vals = append(vals, v)
			}
			byVal[key] = append(byVal[key], r.RowID)
		}
		slices.SortFunc(vals, func(a, b Value) int { return CompareNullable(a, b, ph.desc, false) })
		pr := &phaseRec{}
		stopped, pivoted := false, false
		var rest []uint64
		next := len(vals)
		for i, v := range vals {
			ids := byVal[v.SQL()]
			slices.Sort(ids)
			if i > 0 && s.walked != nil && s.probed >= orderStreamProbeLimit() {
				bound := vals[i-1]
				pr.bound = &bound
				for id := range whereSet {
					if !s.walked[id] {
						rest = append(rest, id)
					}
				}
				slices.Sort(rest)
				stopped, pivoted = true, true
				break
			}
			chunks := map[uint64]bool{}
			for _, id := range ids {
				chunks[id>>bitmap.ChunkShift] = true
			}
			s.probed += len(chunks)
			g := &group{val: v, phase: pr}
			for _, id := range ids {
				if whereSet == nil || whereSet[id] {
					g.ids = append(g.ids, id)
					if s.walked != nil {
						s.walked[id] = true
					}
				}
			}
			next = i + 1
			if s.lookahead {
				if row, ok := s.anyMatch(g); ok {
					s.lookaheadAt(g, row)
					s.stop = len(s.seq)
					s.seq = append(s.seq, row)
					stopped = true
					break
				}
				continue
			}
			if s.req.cutoffAfter > 0 && s.units >= s.req.cutoffAfter {
				s.res.hasMore, s.res.cutOff = true, true
				s.done, stopped = true, true
				rows := s.groupRows(g)
				if len(rows) > 0 {
					cp := rows[0].Clone()
					s.res.cutoffRow = &cp
				}
				s.stop = len(s.seq)
				s.seq = append(s.seq, rows...)
				break
			}
			s.process(g)
			if s.done {
				stopped = true
				break
			}
		}
		if stopped && !pivoted {
			// The first candidate of the next values comes after the stop.
			for _, v := range vals[next:] {
				g := &group{val: v}
				for _, id := range byVal[v.SQL()] {
					if whereSet == nil || whereSet[id] {
						g.ids = append(g.ids, id)
					}
				}
				if rows := s.groupRows(g); len(rows) > 0 {
					s.seq = append(s.seq, rows[0])
					break
				}
			}
		}
		if s.rec != nil {
			src := bmIndexSource(s.sp, s.sp.BMOrderCols[0].Name)
			ix := s.sp.BMOrderCols[0].Name
			switch {
			case !stopped && ph.isNull:
				s.rec.add(ReadSpan{Source: src, Tenant: s.ten, Table: t.Name, Kind: SpanBitmapFwdValue, IndexName: ix, FwdVal: NullVal(t.Columns[col].Kind)})
			case !stopped:
				s.rec.add(ReadSpan{Source: src, Tenant: s.ten, Table: t.Name, Kind: SpanBitmapFwdRange, IndexName: ix, LoFwd: ph.lo, LoFwdIncl: ph.loIncl, HiFwd: ph.hi, HiFwdIncl: ph.hiIncl})
			case pr.bound == nil:
			case ph.isNull:
				s.rec.add(ReadSpan{Source: src, Tenant: s.ten, Table: t.Name, Kind: SpanBitmapFwdValue, IndexName: ix, FwdVal: NullVal(t.Columns[col].Kind)})
			case !ph.desc:
				s.rec.add(ReadSpan{Source: src, Tenant: s.ten, Table: t.Name, Kind: SpanBitmapFwdRange, IndexName: ix, LoFwd: ph.lo, LoFwdIncl: ph.loIncl, HiFwd: pr.bound, HiFwdIncl: true})
			default:
				s.rec.add(ReadSpan{Source: src, Tenant: s.ten, Table: t.Name, Kind: SpanBitmapFwdRange, IndexName: ix, LoFwd: pr.bound, LoFwdIncl: true, HiFwd: ph.hi, HiFwdIncl: ph.hiIncl})
			}
		}
		if pivoted {
			s.walked = nil
			s.topK(rest, nil)
			return
		}
	}
}

// groupRows returns the candidates of g in the order of the scan.
func (s *orderShadow) groupRows(g *group) []ShadowRow {
	rows := make([]ShadowRow, 0, len(g.ids))
	for _, id := range g.ids {
		rows = append(rows, s.rowOf[id])
	}
	if !s.byRowID() {
		slices.SortFunc(rows, func(a, b ShadowRow) int { return s.cmpRows(a.Values, b.Values, 1) })
	}
	return rows
}

// byRowID reports whether the scan passes the rows of one value in the
// order of their row IDs, from the keys of the scan alone.
func (s *orderShadow) byRowID() bool {
	return s.sp.Cover.Covered && !s.sp.Cover.NeedsPK && s.req.boundary == nil && len(s.keys) == 1
}

// anyMatch returns a candidate of g past the boundary, which a lookahead
// finds.
func (s *orderShadow) anyMatch(g *group) (ShadowRow, bool) {
	for _, r := range s.groupRows(g) {
		if !s.isBoundary(g.val) || s.pastBoundary(r.Values, 1) {
			return r, true
		}
	}
	return ShadowRow{}, false
}

// process passes the rows of the value g as orderScan.process says.
func (s *orderShadow) process(g *group) {
	if len(g.ids) == 0 {
		s.emptyGroup(g)
		return
	}
	switch {
	case len(s.keys) > 1:
		s.topK(g.ids, g)
	case s.byRowID():
		s.run(g, s.groupRows(g), false)
	case len(g.ids) <= smallCandidateLimit():
		var rows []ShadowRow
		for _, r := range s.groupRows(g) {
			if s.isBoundary(g.val) && !s.pastBoundary(r.Values, 1) {
				continue
			}
			rows = append(rows, r)
		}
		s.run(g, rows, true)
	case s.t.IsPKCol(s.keys[0].Col) && !s.t.KeyLeads(s.keys[0].Col) && s.req.pageSize > 0:
		s.topK(g.ids, g)
	case s.req.want > 0 && s.sparse(len(g.ids)):
		s.topK(g.ids, g)
	default:
		s.walkPK(g)
	}
}

// walkPK mirrors the walk of table_row in the order of the primary key for
// the rows of g: each row that it visits is one unit, and it records the
// key of each row of g. When the first ORDER BY column leads the primary
// key, the walk visits the rows of the value of g alone.
func (s *orderShadow) walkPK(g *group) {
	member := map[uint64]bool{}
	for _, id := range g.ids {
		member[id] = true
	}
	col := s.keys[0].Col
	rows := slices.Clone(s.db.Table(s.ten, s.t.Name).Rows)
	if s.t.KeyLeads(col) {
		rows = slices.DeleteFunc(rows, func(r ShadowRow) bool { return !r.Values[col].Equal(g.val) })
	}
	slices.SortFunc(rows, func(a, b ShadowRow) int { return s.cmpPK(ExtractPK(s.t, a.Values), ExtractPK(s.t, b.Values)) })
	for _, r := range rows {
		if s.isBoundary(g.val) {
			c := s.cmpPK(ExtractPK(s.t, r.Values), s.req.boundary.PK)
			if c < 0 || c == 0 && !s.req.boundary.Inclusive {
				continue
			}
		}
		if member[r.RowID] {
			s.seq = append(s.seq, r)
		}
		if s.done {
			continue
		}
		if s.lookahead {
			if member[r.RowID] {
				s.lookaheadAt(g, r)
				s.stop = len(s.seq) - 1
			}
			continue
		}
		if !s.take(g, r) {
			s.stop = len(s.seq) - 1
			if !member[r.RowID] {
				s.stop = len(s.seq)
			}
			continue
		}
		if !member[r.RowID] {
			continue
		}
		if s.rec != nil {
			s.rec.add(ReadSpan{Source: s.rowSrc, Tenant: s.ten, Table: s.t.Name, Kind: SpanTableRowPoint, PointPK: ExtractPK(s.t, r.Values)})
		}
		s.emit(r)
	}
	if !s.done && !g.charged {
		s.emptyGroup(g)
	}
}

// finish sets the row after the stop of the scan.
func (s *orderShadow) finish() {
	if s.stop >= 0 && s.stop+1 < len(s.seq) {
		cp := s.seq[s.stop+1].Clone()
		s.res.pastStopRow = &cp
	}
}
