package rangegen

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
)

// ReadSource mirrors catalog.ReadName (and TX_CONFLICT metadata / EXPLAIN columns).
type ReadSource struct {
	Schema       string
	Object       string
	KeyType      string
	KeyName      string
	RangeColumns []string
	Path         string
}

// Equal reports whether a and b describe the same ReadSource.
func (a ReadSource) Equal(b ReadSource) bool {
	return a.Schema == b.Schema &&
		a.Object == b.Object &&
		a.KeyType == b.KeyType &&
		a.KeyName == b.KeyName &&
		slices.Equal(a.RangeColumns, b.RangeColumns) &&
		a.Path == b.Path
}

// ConflictMeta returns the expected TX_CONFLICT ErrorInfo metadata map for src.
// When includeStep is true (batch transactions), stepIndex is included.
func (src ReadSource) ConflictMeta(step int, includeStep bool) map[string]string {
	m := map[string]string{
		"objectType":   "TABLE",
		"objectName":   src.Schema + "." + src.Object,
		"keyType":      src.KeyType,
		"rangeColumns": strings.Join(src.RangeColumns, ","),
	}
	if src.KeyName != "" {
		m["keyName"] = src.KeyName
	}
	if src.Path != "" {
		m["path"] = src.Path
	}
	if includeStep {
		m["stepIndex"] = fmt.Sprintf("%d", step)
	}
	return m
}

// ReadSpanKind identifies the physical key/range shape of a recorded ReadSpan.
type ReadSpanKind int

const (
	SpanTableRowPoint ReadSpanKind = iota
	SpanTableRowRange
	SpanUniqueRange
	SpanBitmapFwdValue
	SpanBitmapFwdRange
	SpanBitmapRevPoint
	SpanRowIDMapPoint
	SpanRowIDMapAll
)

// UniqueBound represents a prefix or full entry key bound (Vals, optional PK)
// in ascending unique_entry order (NULLs last in each unique column).
type UniqueBound struct {
	Vals []Value
	PK   []Value // nil for prefix-only bound
}

// ReadSpan is one physical OCC read recorded by ShadowExecution.
type ReadSpan struct {
	StepIndex int
	Source    ReadSource
	Tenant    string
	Table     string
	Kind      ReadSpanKind
	IndexName string

	// SpanTableRowPoint:
	PointPK []Value

	// SpanTableRowRange:
	LoPK   []Value // nil = unbounded below
	LoIncl bool
	HiPK   []Value // nil = unbounded above
	HiIncl bool

	// SpanUniqueRange:
	LoUniq           *UniqueBound // nil = unbounded below
	LoUniqIncl       bool
	HiUniq           *UniqueBound // nil = unbounded above
	HiUniqIncl       bool
	ExcludeNullAtCol int // >= 0 when range bounds on that unique col exclude NULL

	// SpanBitmapFwdValue:
	FwdVal Value // Null=true matches 0x01 NULL bucket

	// SpanBitmapFwdRange (always excludes NULL):
	LoFwd     *Value // nil = unbounded below
	LoFwdIncl bool
	HiFwd     *Value // nil = unbounded above
	HiFwdIncl bool

	// SpanBitmapRevPoint / SpanRowIDMapPoint:
	RowID uint64

	// IsLookaheadEntry is true when this span was extended specifically for a
	// 1-entry raw pagination lookahead.
	IsLookaheadEntry bool
}

// KeySpace returns the KeySpaceKind of rs.
func (rs ReadSpan) KeySpace() KeySpaceKind {
	switch rs.Kind {
	case SpanTableRowPoint, SpanTableRowRange:
		return KSRow
	case SpanUniqueRange:
		return KSUnique
	case SpanBitmapFwdValue, SpanBitmapFwdRange:
		return KSBitmapFwd
	case SpanBitmapRevPoint:
		return KSBitmapRev
	case SpanRowIDMapPoint, SpanRowIDMapAll:
		return KSRowIDMap
	default:
		return KSRow
	}
}

// MatchesWriteRange reports whether a TRUNCATE TABLE range-delete intersects rs.
func (rs ReadSpan) MatchesWriteRange(wr WriteRange) bool {
	return rs.Tenant == wr.Tenant && rs.Table == wr.Table
}

// MatchesWriteKey reports whether a single physical KV write wk intersects rs.
func (rs ReadSpan) MatchesWriteKey(wk WriteKey) bool {
	if rs.Tenant != wk.Tenant || rs.Table != wk.Table {
		return false
	}
	if rs.KeySpace() != wk.Kind {
		return false
	}
	switch rs.Kind {
	case SpanTableRowPoint:
		return TuplesEqual(wk.PK, rs.PointPK)

	case SpanTableRowRange:
		if rs.LoPK != nil {
			c := comparePKPrefix(wk.PK, rs.LoPK)
			if c < 0 || (c == 0 && !rs.LoIncl) {
				return false
			}
		}
		if rs.HiPK != nil {
			c := comparePKPrefix(wk.PK, rs.HiPK)
			if c > 0 || (c == 0 && !rs.HiIncl) {
				return false
			}
		}
		return true

	case SpanUniqueRange:
		if rs.IndexName != wk.IndexName {
			return false
		}
		if rs.ExcludeNullAtCol >= 0 && rs.ExcludeNullAtCol < len(wk.UniqueVals) && wk.UniqueVals[rs.ExcludeNullAtCol].Null {
			return false
		}
		if rs.LoUniq != nil {
			c := compareUniqueEntryBound(wk.UniqueVals, wk.PK, *rs.LoUniq)
			if c < 0 || (c == 0 && !rs.LoUniqIncl) {
				return false
			}
		}
		if rs.HiUniq != nil {
			c := compareUniqueEntryBound(wk.UniqueVals, wk.PK, *rs.HiUniq)
			if c > 0 || (c == 0 && !rs.HiUniqIncl) {
				return false
			}
		}
		return true

	case SpanBitmapFwdValue:
		if rs.IndexName != wk.IndexName {
			return false
		}
		if rs.FwdVal.Null || wk.BitmapVal.Null {
			return rs.FwdVal.Null == wk.BitmapVal.Null
		}
		return Compare(wk.BitmapVal, rs.FwdVal) == 0

	case SpanBitmapFwdRange:
		if rs.IndexName != wk.IndexName {
			return false
		}
		if wk.BitmapVal.Null {
			return false
		}
		if rs.LoFwd != nil {
			c := Compare(wk.BitmapVal, *rs.LoFwd)
			if c < 0 || (c == 0 && !rs.LoFwdIncl) {
				return false
			}
		}
		if rs.HiFwd != nil {
			c := Compare(wk.BitmapVal, *rs.HiFwd)
			if c > 0 || (c == 0 && !rs.HiFwdIncl) {
				return false
			}
		}
		return true

	case SpanBitmapRevPoint:
		return rs.IndexName == wk.IndexName && rs.RowID == wk.RowID

	case SpanRowIDMapPoint:
		return rs.RowID == wk.RowID

	case SpanRowIDMapAll:
		return true
	}
	return false
}

// comparePKPrefix compares a full key pk against a prefix or full key bound.
func comparePKPrefix(pk, bound []Value) int {
	n := min(len(pk), len(bound))
	for i := range n {
		if c := Compare(pk[i], bound[i]); c != 0 {
			return c
		}
	}
	return 0
}

// compareUniqueEntryBound compares a full unique entry (vals, pk) against a
// prefix or full UniqueBound in ascending key order (NULLs last).
func compareUniqueEntryBound(vals, pk []Value, bound UniqueBound) int {
	n := min(len(vals), len(bound.Vals))
	for i := range n {
		if c := CompareNullable(vals[i], bound.Vals[i], false, false); c != 0 {
			return c
		}
	}
	if bound.PK == nil {
		return 0
	}
	return comparePKPrefix(pk, bound.PK)
}

// ShadowPageBoundary is the logical cursor boundary of a paginated SELECT.
type ShadowPageBoundary struct {
	OrderVals      []Value // values matching CompletedOrder
	PK             []Value // primary key of boundary row
	OrderVal       Value   // leading order column value (for bitmap page)
	UniqueVals     []Value // UNIQUE column values (for UNIQUE page)
	Inclusive      bool
	SkipOrderValue bool
}

// ShadowPageReq configures paginated execution in ShadowExecuteTx.
type ShadowPageReq struct {
	PageSize    uint32
	Reverse     bool // true for PageReversePrev
	Boundary    *ShadowPageBoundary
	CutoffAfter int // > 0 simulates ScanLimit=1 cutoff after CutoffAfter entries
}

// PageTrace records key entries encountered during a paginated scan so
// BoundaryProbe can synthesize exact 4-point page boundary probes.
type PageTrace struct {
	Table           string
	PlanKind        PlanKind
	UniqueName      string // for PlanUnique
	OrderIndexName  string // for PlanBitmap key-order
	OrderCol        int    // leading order col position
	OrderDesc       bool
	OrderNullsFirst bool
	PKDesc          bool
	OrderByPK       bool
	KeyOrder        KeyOrderKind
	Reverse         bool
	CutOff          bool
	HasMore         bool
	StartBoundary   *ShadowPageBoundary
	BeforeStartRow  *ShadowRow // an existing row strictly before start boundary, if any
	WindowRows      []ShadowRow
	LookaheadRow    *ShadowRow // lookahead L (non-nil when HasMore && !CutOff)
	CutoffRow       *ShadowRow // first row NOT read due to cutoff (non-nil when CutOff)
	PastStopRow     *ShadowRow // first row strictly after lookahead/cutoff, if any
	NextBoundary    *ShadowPageBoundary
	PrevBoundary    *ShadowPageBoundary
}

// StepResult holds the exact shadow result of executing one StmtSpec.
type StepResult struct {
	Rows          [][]Value
	AffectedCount uint64
	HasMore       bool
	CutOff        bool
	Page          *PageTrace
	VisitedPaths  map[string][][]Value // pathName -> list of visited target PKs
}

// TxShadowResult is the complete outcome of ShadowExecuteTx.
type TxShadowResult struct {
	PostDB    *ShadowDB
	Steps     []StepResult
	Reads     []ReadSpan
	StepReads [][]ReadSpan // reads grouped by StepIndex
	Writes    WriteFootprint
	WroteAny  bool
}

// ShadowExecuteTx executes steps (0..k overlay steps + target step) on a clone
// of initialDB in tenant, returning exact results, post-state, and ordered
// physical ReadSpans. pageReq applies to the LAST step when non-nil.
func ShadowExecuteTx(initialDB *ShadowDB, ten string, steps []PlannedStmt, pageReq *ShadowPageReq) (*TxShadowResult, error) {
	txDB := initialDB.Clone()
	res := &TxShadowResult{
		PostDB:    txDB,
		Steps:     make([]StepResult, len(steps)),
		StepReads: make([][]ReadSpan, len(steps)),
	}
	for i := range steps {
		var pr *ShadowPageReq
		if i == len(steps)-1 {
			pr = pageReq
		}
		sr, reads, writes, wrote, err := shadowExecStep(txDB, ten, i, &steps[i], pr)
		if err != nil {
			return nil, fmt.Errorf("step %d (%s): %w", i, steps[i].Spec.SQL, err)
		}
		res.Steps[i] = sr
		res.StepReads[i] = reads
		res.Reads = append(res.Reads, reads...)
		res.Writes.Keys = append(res.Writes.Keys, writes.Keys...)
		res.Writes.Ranges = append(res.Writes.Ranges, writes.Ranges...)
		if wrote {
			res.WroteAny = true
		}
	}
	return res, nil
}

type readRecorder struct {
	step  int
	reads []ReadSpan
	seen  map[string]bool
}

func (rr *readRecorder) add(rs ReadSpan) {
	rs.StepIndex = rr.step
	// Point reads are never deduplicated in txn.readSet; range reads are deduplicated
	// per statement. Keeping exact key signature mirrors txn.readSet.span.
	if rs.Kind != SpanTableRowPoint && rs.Kind != SpanBitmapRevPoint && rs.Kind != SpanRowIDMapPoint {
		sig := spanSignature(rs)
		if rr.seen == nil {
			rr.seen = map[string]bool{}
		}
		if rr.seen[sig] {
			return
		}
		rr.seen[sig] = true
	}
	rr.reads = append(rr.reads, rs)
}

func spanSignature(rs ReadSpan) string {
	return fmt.Sprintf("%d|%s|%s|%d|%s|%v|%v|%v|%v|%v|%v|%v|%v|%v|%v|%v|%v|%d",
		rs.StepIndex, rs.Tenant, rs.Table, rs.Kind, rs.IndexName,
		rs.LoPK, rs.LoIncl, rs.HiPK, rs.HiIncl,
		rs.LoUniq, rs.LoUniqIncl, rs.HiUniq, rs.HiUniqIncl,
		rs.FwdVal, rs.LoFwd, rs.LoFwdIncl, rs.HiFwd, rs.ExcludeNullAtCol)
}

func shadowExecStep(db *ShadowDB, ten string, stepIdx int, ps *PlannedStmt, pageReq *ShadowPageReq) (StepResult, []ReadSpan, WriteFootprint, bool, error) {
	rec := &readRecorder{step: stepIdx}
	stmt := ps.Spec
	t := db.Cluster.Tables[stmt.Table]

	switch stmt.Kind {
	case StmtSelect, StmtSelectCorrSub:
		sr, err := execSelect(db, ten, ps, pageReq, rec)
		return sr, rec.reads, WriteFootprint{}, false, err

	case StmtUpdate:
		return execUpdate(db, ten, ps, t, rec)

	case StmtDelete:
		return execDelete(db, ten, ps, t, rec)

	case StmtInsert:
		return execInsert(db, ten, ps, t, rec)

	case StmtUpsert:
		return execUpsert(db, ten, ps, t, rec)

	default:
		return StepResult{}, nil, WriteFootprint{}, false, fmt.Errorf("unknown StmtKind %d", stmt.Kind)
	}
}

func scanReadSource(sp *ScanPlan) ReadSource {
	kt := "PRIMARY_KEY"
	if sp.Kind == PlanUnique {
		kt = "UNIQUE"
	}
	rcols := make([]string, len(sp.RangeCols))
	for i, c := range sp.RangeCols {
		rcols[i] = sp.Table.Columns[c].Name
	}
	return ReadSource{
		Schema:       "public",
		Object:       sp.Table.Name,
		KeyType:      kt,
		KeyName:      sp.KeyName,
		RangeColumns: rcols,
		Path:         sp.Path,
	}
}

func bmReadSource(sp *ScanPlan, r BMReadInfo) ReadSource {
	var rcols []string
	if r.Narrows {
		rcols = []string{sp.Table.Columns[r.Index.Col].Name}
	}
	return ReadSource{
		Schema:       "public",
		Object:       sp.Table.Name,
		KeyType:      r.Index.KeyType,
		KeyName:      r.Index.Name,
		RangeColumns: rcols,
		Path:         sp.Path,
	}
}

func bmPKSource(sp *ScanPlan) ReadSource {
	rcols := make([]string, len(sp.BMPKRangeCols))
	for i, col := range sp.BMPKRangeCols {
		rcols[i] = sp.Table.Columns[col].Name
	}
	return ReadSource{
		Schema:       "public",
		Object:       sp.Table.Name,
		KeyType:      "PRIMARY_KEY",
		RangeColumns: rcols,
		Path:         sp.Path,
	}
}

// bmUniqueSource returns the read of the UNIQUE constraint name of the
// bitmap plan sp.
func bmUniqueSource(sp *ScanPlan, name string) ReadSource {
	for _, u := range sp.BMUniqueReads {
		if u.Unique.Name == name {
			return bmUniqueReadSource(sp, u)
		}
	}
	return bmUniqueReadSource(sp, sp.BMUniqueReads[0])
}

func bmUniqueReadSource(sp *ScanPlan, u BMUniqueRead) ReadSource {
	rcols := make([]string, len(u.RangeCols))
	for i, col := range u.RangeCols {
		rcols[i] = sp.Table.Columns[col].Name
	}
	return ReadSource{
		Schema:       "public",
		Object:       sp.Table.Name,
		KeyType:      "UNIQUE",
		KeyName:      u.Unique.Name,
		RangeColumns: rcols,
		Path:         sp.Path,
	}
}

// bmRowSource returns the read of the bitmap plan sp under which a scan
// reads its rows: the first read of a UNIQUE constraint or an index that no
// OPTIONAL term alone uses, or the primary key, or the first such read.
func bmRowSource(sp *ScanPlan) ReadSource {
	for _, u := range sp.BMUniqueReads {
		if !u.Optional {
			return bmUniqueReadSource(sp, u)
		}
	}
	for _, r := range sp.BMReads {
		if !r.Optional {
			return bmReadSource(sp, r)
		}
	}
	switch {
	case sp.HasBMPK || len(sp.BMUniqueReads)+len(sp.BMReads) == 0:
		return bmPKSource(sp)
	case len(sp.BMUniqueReads) > 0:
		return bmUniqueReadSource(sp, sp.BMUniqueReads[0])
	}
	return bmReadSource(sp, sp.BMReads[0])
}

// splitPKNode returns the first BitmapPK conjunct of the top-level AND of
// where, as the run evaluates it for the outer row outerRow, and the other
// conjuncts. A run evaluates an IS NOT DISTINCT FROM that is not under NOT
// as its leaf of equality, or of IS NULL for NULL.
func splitPKNode(where *BMNode, outerRow []Value) (pkNode *BMNode, rem *BMNode) {
	if where == nil {
		return nil, nil
	}
	cs := []*BMNode{where}
	if where.Kind == ExprAnd {
		cs = where.Children
	}
	var remNodes []*BMNode
	for _, ch := range cs {
		if ch.Kind == ExprNotDistinct && !ch.Exact {
			if ch.Leaf.Op.Eval(outerRow).Null {
				ch = ch.Children[1]
			} else {
				ch = ch.Children[0]
			}
		}
		if ch.IsPK && pkNode == nil {
			pkNode = ch
		} else {
			remNodes = append(remNodes, ch)
		}
	}
	switch len(remNodes) {
	case 0:
	case 1:
		rem = remNodes[0]
	default:
		rem = &BMNode{Kind: ExprAnd, Children: remNodes}
	}
	return pkNode, rem
}

// pkEmptyOf reports whether a NULL, an IS NULL, or an empty list of values
// leaves the range of the BitmapPK leaf n empty, and whether a NULL makes it
// UNKNOWN rather than FALSE, for the outer row outerRow. Bounds that cross
// leave the range empty too, but a run then still reads the other
// conjuncts of its WHERE.
// pkEmptyOf returns whether the ranges of the BitmapPK or BitmapUnique leaf
// n hold no value, whether a value of its terms is NULL, and whether a term
// IN (...) or IN (<query>) has no value, which makes the leaf FALSE, not
// UNKNOWN, on the rows whose column is NULL.
func pkEmptyOf(n *BMNode, outerRow []Value, dynSets map[*Expr]*DynInSet) (empty, unknown, nullFalse bool) {
	// The entries of a UNIQUE constraint hold NULL, and the primary key
	// does not.
	nulls := n.Unique != nil
	for _, term := range n.KeyTerms {
		//exhaustive:ignore
		switch term.Kind {
		case ExprEq:
			if term.Op.Eval(outerRow).Null {
				unknown, empty = true, true
			}
		case ExprNotDistinct:
			if term.Op.Eval(outerRow).Null && !nulls {
				empty = true
			}
		case ExprIn:
			nonNull := 0
			for _, o := range term.Ops {
				if o.Eval(outerRow).Null {
					unknown = true
				} else {
					nonNull++
				}
			}
			if nonNull == 0 {
				empty = true
				nullFalse = nullFalse || len(term.Ops) == 0
			}
		case ExprInArray:
			if term.ArrNull {
				empty, unknown = true, true
			} else if len(term.Ops) == 0 {
				empty = true
			}
		case ExprInQuery:
			dyn := dynSets[term]
			if dyn == nil || len(dyn.Vals) == 0 {
				empty = true
				nullFalse = nullFalse || dyn == nil || !dyn.HasNull
			}
			if dyn != nil && dyn.HasNull {
				unknown = true
			}
		case ExprIsNull:
			empty = empty || !nulls
		case ExprRange, ExprBetween:
			for _, b := range term.Bounds {
				if b.Op.Eval(outerRow).Null {
					unknown, empty = true, true
				}
			}
		}
	}
	return empty, unknown, nullFalse
}

// keyWhereOf returns the terms of the BitmapPK or BitmapUnique leaf n as one
// predicate.
func keyWhereOf(n *BMNode) *Expr {
	if len(n.KeyTerms) == 1 {
		return n.KeyTerms[0]
	}
	return &Expr{Kind: ExprAnd, Children: n.KeyTerms}
}

func bmIndexSource(sp *ScanPlan, indexName string) ReadSource {
	for _, r := range sp.BMReads {
		if r.Index.Name == indexName {
			return bmReadSource(sp, r)
		}
	}
	return bmReadSource(sp, sp.BMReads[0])
}

func execSelect(db *ShadowDB, ten string, ps *PlannedStmt, pageReq *ShadowPageReq, rec *readRecorder) (StepResult, error) {
	stmt := ps.Spec
	sp := ps.MainScan
	t := sp.Table

	// 1. Evaluate uncorrelated IN (SELECT ...) subquery first (matches exec/scan.go
	// evaluating fixed expressions in range/bitmap before scanning outer table).
	var dynSets map[*Expr]*DynInSet
	if ps.InQueryRef != nil && ps.SubScan != nil {
		subRows, err := execNonPaginatedScan(db, ten, ps.SubScan, ps.InQueryRef.InQuery.SubWhere, nil, nil, 0, rec)
		if err != nil {
			return StepResult{}, err
		}
		dyn := &DynInSet{}
		subCol := ps.InQueryRef.InQuery.SubCol
		for _, r := range subRows {
			v := r.Values[subCol]
			if v.Null {
				dyn.HasNull = true
			} else {
				dyn.Vals = append(dyn.Vals, v)
			}
		}
		dynSets = map[*Expr]*DynInSet{ps.InQueryRef: dyn}
	}

	// 2. Paginated SELECT.
	if stmt.PageMode != PageNone && pageReq != nil {
		return execPaginatedSelect(db, ten, ps, dynSets, pageReq, rec)
	}

	// 3. Non-paginated SELECT.
	// Determine if LIMIT can stop scan early (only when no Sort/Group sits above Scan).
	hasGroup := stmt.Proj == ProjGroupByBarrier
	needsSort := len(stmt.OrderBy) > 0 && !hasGroup && !isScanInOrder(sp, stmt.OrderBy, stmt.Where)
	scanLimit := 0
	if stmt.Limit > 0 && !needsSort && !hasGroup && stmt.Kind != StmtSelectCorrSub {
		scanLimit = stmt.Limit
	}

	// For correlated subquery, run outer scan and evaluate subquery on every row
	// where outer WHERE is not TruthFalse (matching allHold left-to-right short-circuiting).
	var matched []ShadowRow
	if stmt.Kind == StmtSelectCorrSub {
		// Scan outer table WITHOUT residual filtering first so we can apply
		// left-to-right allHold and run subquery on TruthTrue or TruthUnknown rows!
		outerCands, err := execNonPaginatedScanRaw(db, ten, sp, stmt.Where, nil, dynSets, 0, rec)
		if err != nil {
			return StepResult{}, err
		}
		for _, orow := range outerCands {
			outerTruth := TruthTrue
			if stmt.Where != nil {
				outerTruth = stmt.Where.Eval(orow.Values, nil, dynSets)
			}
			if outerTruth == TruthFalse {
				continue
			}
			// Run correlated subquery (SELECT count(*) FROM b WHERE SubWhere) with orow as outerRow!
			if _, err := execNonPaginatedScan(db, ten, ps.SubScan, stmt.SubWhere, orow.Values, nil, 0, rec); err != nil {
				return StepResult{}, err
			}
			// (SELECT count(*) ...) >= 0 is always TruthTrue!
			if outerTruth == TruthTrue {
				matched = append(matched, orow)
			}
		}
	} else {
		var err error
		matched, err = execNonPaginatedScan(db, ten, sp, stmt.Where, nil, dynSets, scanLimit, rec)
		if err != nil {
			return StepResult{}, err
		}
	}

	// 4. GROUP BY barrier (ProjGroupByBarrier: SELECT g, count(*) ... GROUP BY g ORDER BY ...).
	if hasGroup {
		type grp struct {
			key   Value
			count int64
		}
		var groups []grp
		for _, r := range matched {
			v := r.Values[stmt.GroupCol]
			found := false
			for i := range groups {
				if groups[i].key.Equal(v) {
					groups[i].count++
					found = true
					break
				}
			}
			if !found {
				groups = append(groups, grp{key: v, count: 1})
			}
		}
		if len(stmt.OrderBy) > 0 {
			slices.SortFunc(groups, func(a, b grp) int {
				for _, k := range stmt.OrderBy {
					if k.Col < 0 {
						c := cmp.Compare(a.count, b.count)
						if k.Desc {
							c = -c
						}
						if c != 0 {
							return c
						}
					} else {
						if c := CompareNullable(a.key, b.key, k.Desc, k.NullsFirst); c != 0 {
							return c
						}
					}
				}
				return CompareNullable(a.key, b.key, false, false)
			})
		}
		if stmt.Limit > 0 && len(groups) > stmt.Limit {
			groups = groups[:stmt.Limit]
		}
		out := make([][]Value, len(groups))
		for i, g := range groups {
			out[i] = []Value{g.key, IntVal(g.count)}
		}
		return StepResult{Rows: out, AffectedCount: uint64(len(out))}, nil
	}

	// 5. Sort if needed, then apply LIMIT.
	if needsSort {
		slices.SortFunc(matched, func(a, b ShadowRow) int {
			for _, k := range stmt.OrderBy {
				if c := CompareNullable(a.Values[k.Col], b.Values[k.Col], k.Desc, k.NullsFirst); c != 0 {
					return c
				}
			}
			return CompareTuple(ExtractPK(t, a.Values), ExtractPK(t, b.Values))
		})
	}
	if stmt.Limit > 0 && len(matched) > stmt.Limit {
		matched = matched[:stmt.Limit]
	}

	// 6. Project SELECT list (evaluating REF paths and recording path point reads!).
	if stmt.Proj == ProjCount {
		return StepResult{
			Rows:          [][]Value{{IntVal(int64(len(matched)))}},
			AffectedCount: 1,
		}, nil
	}

	visitedPaths := map[string][][]Value{}
	pathCache := map[string]*ShadowRow{} // mirrors exec/path.go last-row cache per path
	pathCacheKey := map[string]Value{}

	followPath := func(row ShadowRow, ch PathChain) (Value, error) {
		curTable := t
		curVals := row.Values
		curPath := stmt.TablePath()
		for i, hopName := range ch.Hops {
			pos := curTable.ColPos(hopName)
			refVal := curVals[pos]
			if refVal.Null {
				target := db.Cluster.Tables[curTable.Columns[pos].RefTarget]
				// Walk to final target type if multi-hop.
				ft := target
				for j := i + 1; j < len(ch.Hops); j++ {
					p := ft.ColPos(ch.Hops[j])
					ft = db.Cluster.Tables[ft.Columns[p].RefTarget]
				}
				finalPos := ft.ColPos(ch.FinalCol)
				return NullVal(ft.Columns[finalPos].Kind), nil
			}
			target := db.Cluster.Tables[curTable.Columns[pos].RefTarget]
			targetPKName := target.Columns[target.PK[0]].Name
			isLastHop := i == len(ch.Hops)-1
			if isLastHop && ch.FinalCol == targetPKName {
				// Terminal single-col PK elision: returns refVal directly, NO read!
				return refVal, nil
			}
			curPath = curPath + "." + curTable.Columns[pos].LinkName
			var targetRow *ShadowRow
			if prev, ok := pathCache[curPath]; ok && pathCacheKey[curPath].Equal(refVal) {
				targetRow = prev
			} else {
				pk := []Value{refVal}
				src := ReadSource{
					Schema:       "public",
					Object:       target.Name,
					KeyType:      "PRIMARY_KEY",
					RangeColumns: []string{targetPKName},
					Path:         curPath,
				}
				rec.add(ReadSpan{
					Source:  src,
					Tenant:  ten,
					Table:   target.Name,
					Kind:    SpanTableRowPoint,
					PointPK: pk,
				})
				visitedPaths[curPath] = append(visitedPaths[curPath], pk)
				_, foundRow := db.FindByPK(ten, target.Name, pk)
				if foundRow == nil {
					return Value{}, fmt.Errorf("missing REF target %s(%v) on path %s", target.Name, refVal, curPath)
				}
				cp := foundRow.Clone()
				targetRow = &cp
				pathCache[curPath] = targetRow
				pathCacheKey[curPath] = refVal
			}
			curTable = target
			curVals = targetRow.Values
		}
		return curVals[curTable.ColPos(ch.FinalCol)], nil
	}

	out := make([][]Value, 0, len(matched))
	for _, r := range matched {
		var projRow []Value
		//exhaustive:ignore
		switch stmt.Proj {
		case ProjAll:
			projRow = slices.Clone(r.Values)
		case ProjRefMultiHop, ProjRefTerminalPK:
			for _, c := range stmt.ProjCols {
				projRow = append(projRow, r.Values[c])
			}
			for _, ch := range stmt.Paths {
				v, err := followPath(r, ch)
				if err != nil {
					return StepResult{}, err
				}
				projRow = append(projRow, v)
			}
		default:
			for _, c := range stmt.ProjCols {
				projRow = append(projRow, r.Values[c])
			}
		}
		out = append(out, projRow)
	}
	return StepResult{
		Rows:          out,
		AffectedCount: uint64(len(out)),
		VisitedPaths:  visitedPaths,
	}, nil
}

// execNonPaginatedScan scans sp, applies residual WHERE, enforces limit (when
// > 0), and records every physical ReadSpan in rec.
func execNonPaginatedScan(db *ShadowDB, ten string, sp *ScanPlan, where *Expr, outerRow []Value, dynSets map[*Expr]*DynInSet, limit int, rec *readRecorder) ([]ShadowRow, error) {
	raw, err := execNonPaginatedScanRaw(db, ten, sp, where, outerRow, dynSets, 0, nil)
	_ = raw
	if err != nil {
		return nil, err
	}
	// Run with actual recorder and early-stop limit aware of residual WHERE.
	return execScanWithFilter(db, ten, sp, where, outerRow, dynSets, limit, rec, true)
}

func execNonPaginatedScanRaw(db *ShadowDB, ten string, sp *ScanPlan, where *Expr, outerRow []Value, dynSets map[*Expr]*DynInSet, limit int, rec *readRecorder) ([]ShadowRow, error) {
	return execScanWithFilter(db, ten, sp, where, outerRow, dynSets, limit, rec, false)
}

func execScanWithFilter(db *ShadowDB, ten string, sp *ScanPlan, where *Expr, outerRow []Value, dynSets map[*Expr]*DynInSet, limit int, rec *readRecorder, filterResidual bool) ([]ShadowRow, error) {
	t := sp.Table
	ts := db.Table(ten, t.Name)

	switch sp.Kind {
	case PlanPK, PlanUnique:
		src := scanReadSource(sp)
		spans, ok := buildKeyRangeSpans(sp, where, outerRow, dynSets, ten, src)
		if !ok {
			return nil, nil
		}
		// access/scan.go:479 records ALL spans of r even when LIMIT stops early!
		if rec != nil {
			for _, span := range spans {
				rec.add(span)
			}
		}
		var out []ShadowRow
		if sp.Kind == PlanPK {
			for _, span := range spans {
				for _, r := range ts.Rows {
					pk := ExtractPK(t, r.Values)
					if !span.MatchesWriteKey(WriteKey{Tenant: ten, Table: t.Name, Kind: KSRow, PK: pk}) {
						continue
					}
					if filterResidual && where != nil && where.Eval(r.Values, outerRow, dynSets) != TruthTrue {
						continue
					}
					out = append(out, r.Clone())
					if limit > 0 && len(out) >= limit {
						return out, nil
					}
				}
			}
			return out, nil
		}

		// PlanUnique: iterate entries sorted by (unique_cols [NULLs last], PK).
		u, _ := t.UniqueByName(sp.KeyName)
		sorted := slices.Clone(ts.Rows)
		slices.SortFunc(sorted, func(a, b ShadowRow) int {
			return compareUniqueEntries(t, u, a.Values, b.Values)
		})
		for _, span := range spans {
			for _, r := range sorted {
				uVals := ExtractUnique(u, r.Values)
				pk := ExtractPK(t, r.Values)
				if !span.MatchesWriteKey(WriteKey{Tenant: ten, Table: t.Name, Kind: KSUnique, IndexName: u.Name, UniqueVals: uVals, PK: pk}) {
					continue
				}
				// Non-covering UNIQUE scan calls tx.Get(src, rowKey) for each entry visited.
				if !sp.Cover.UniqueCovered && rec != nil {
					rec.add(ReadSpan{
						Source:  src,
						Tenant:  ten,
						Table:   t.Name,
						Kind:    SpanTableRowPoint,
						PointPK: pk,
					})
				}
				if filterResidual && where != nil && where.Eval(r.Values, outerRow, dynSets) != TruthTrue {
					continue
				}
				out = append(out, r.Clone())
				if limit > 0 && len(out) >= limit {
					return out, nil
				}
			}
		}
		return out, nil

	case PlanBitmap:
		// Priority 3b: ORDER BY-only bitmap scan (ScanBitmapPage with PageScanNoLimit).
		if sp.BMWhere == nil {
			oc := sp.BMOrderCols[0]
			ok := sp.BMOrderKeys[0]
			src := bmReadSource(sp, sp.BMReads[0])
			return execOrderOnlyBitmapScan(db, ten, sp, oc, ok, src, where, outerRow, dynSets, limit, rec, filterResidual)
		}
		// Priority 2 OrderByPK: ScanPage over table_row intersected with remaining bitmap WHERE.
		if sp.OrderByPK {
			src := bmPKSource(sp)
			pkNode, remWhere := splitPKNode(usedBM(sp.BMWhere), outerRow)
			var baseSpans []ReadSpan
			if pkNode != nil {
				if empty, _, _ := pkEmptyOf(pkNode, outerRow, dynSets); empty {
					return nil, nil
				}
				pkPlan := &ScanPlan{Table: t, Path: sp.Path, Kind: PlanPK, KeyCols: t.PK, RangeCols: pkNode.KeyRangeCols}
				baseSpans, _ = buildKeyRangeSpans(pkPlan, keyWhereOf(pkNode), outerRow, dynSets, ten, src)
			} else {
				baseSpans = []ReadSpan{{Source: src, Tenant: ten, Table: t.Name, Kind: SpanTableRowRange}}
			}
			var whereSet map[uint64]bool
			if remWhere != nil {
				ids := evalShadowBitmap(db, ten, sp, remWhere, outerRow, dynSets, rec)
				if len(ids) == 0 {
					return nil, nil
				}
				whereSet = map[uint64]bool{}
				for _, id := range ids {
					whereSet[id] = true
				}
			}
			if sp.OrderPKDesc {
				slices.Reverse(baseSpans)
			}
			allRows := slices.Clone(ts.Rows)
			if sp.OrderPKDesc {
				slices.Reverse(allRows)
			}
			var out []ShadowRow
			stopped := false
			for _, s := range baseSpans {
				var lastTouchedPK []Value
				for _, r := range allRows {
					pk := ExtractPK(t, r.Values)
					if !s.MatchesWriteKey(WriteKey{Tenant: ten, Table: t.Name, Kind: KSRow, PK: pk}) {
						continue
					}
					lastTouchedPK = pk
					if whereSet != nil && !whereSet[r.RowID] {
						continue
					}
					if filterResidual && where != nil && where.Eval(r.Values, outerRow, dynSets) != TruthTrue {
						continue
					}
					out = append(out, r.Clone())
					if limit > 0 && len(out) >= limit {
						stopped = true
						break
					}
				}
				if rec != nil {
					if !stopped {
						rec.add(s)
					} else if lastTouchedPK != nil {
						clipped := s
						if sp.OrderPKDesc {
							clipped.LoPK, clipped.LoIncl = lastTouchedPK, true
						} else {
							clipped.HiPK, clipped.HiIncl = lastTouchedPK, true
						}
						rec.add(clipped)
					}
				}
				if stopped {
					break
				}
			}
			return out, nil
		}
		// Priority 2: EvalBitmap -> optional 0x01 OrderBy sort -> fetchAndEmit.
		root := usedBM(sp.BMWhere)
		if root == nil {
			root = &BMNode{AllRows: true}
		}
		candIDs := evalShadowBitmap(db, ten, sp, root, outerRow, dynSets, rec)
		if len(candIDs) == 0 {
			return nil, nil
		}
		rowByID := map[uint64]ShadowRow{}
		for _, r := range ts.Rows {
			rowByID[r.RowID] = r
		}
		// Order candidate rowIDs.
		if len(sp.BMOrderCols) > 0 {
			// ScanBitmap reads 0x01 reverse entry for EVERY candidate rowID before sorting!
			for _, rid := range candIDs {
				if rec != nil {
					for _, oc := range sp.BMOrderCols {
						rec.add(ReadSpan{
							Source:    bmIndexSource(sp, oc.Name),
							Tenant:    ten,
							Table:     t.Name,
							Kind:      SpanBitmapRevPoint,
							IndexName: oc.Name,
							RowID:     rid,
						})
					}
				}
			}
			slices.SortFunc(candIDs, func(a, b uint64) int {
				ra, rb := rowByID[a], rowByID[b]
				for i, oc := range sp.BMOrderCols {
					k := sp.BMOrderKeys[i]
					if c := CompareNullable(ra.Values[oc.Col], rb.Values[oc.Col], k.Desc, k.NullsFirst); c != 0 {
						return c
					}
				}
				return cmp.Compare(a, b)
			})
		}

		rowSrc := bmRowSource(sp)
		var out []ShadowRow
		for _, rid := range candIDs {
			r := rowByID[rid]
			if rec != nil {
				if sp.Cover.Covered {
					if sp.Cover.NeedsPK {
						rec.add(ReadSpan{Source: rowSrc, Tenant: ten, Table: t.Name, Kind: SpanRowIDMapPoint, RowID: rid})
					}
					for _, revIx := range sp.Cover.ReverseCols {
						rec.add(ReadSpan{Source: rowSrc, Tenant: ten, Table: t.Name, Kind: SpanBitmapRevPoint, IndexName: revIx.Name, RowID: rid})
					}
				} else {
					rec.add(ReadSpan{Source: rowSrc, Tenant: ten, Table: t.Name, Kind: SpanRowIDMapPoint, RowID: rid})
					rec.add(ReadSpan{Source: rowSrc, Tenant: ten, Table: t.Name, Kind: SpanTableRowPoint, PointPK: ExtractPK(t, r.Values)})
				}
			}
			if filterResidual && where != nil && where.Eval(r.Values, outerRow, dynSets) != TruthTrue {
				continue
			}
			out = append(out, r.Clone())
			if limit > 0 && len(out) >= limit {
				break
			}
		}
		return out, nil
	}
	return nil, nil
}

func execOrderOnlyBitmapScan(db *ShadowDB, ten string, sp *ScanPlan, oc IndexDef, sk SortKey, src ReadSource, where *Expr, outerRow []Value, dynSets map[*Expr]*DynInSet, limit int, rec *readRecorder, filterResidual bool) ([]ShadowRow, error) {
	t := sp.Table
	ts := db.Table(ten, t.Name)
	byRowID := sp.Cover.Covered && !sp.Cover.NeedsPK

	type phase struct {
		isNull bool
		desc   bool
	}
	var phases []phase
	if sk.NullsFirst {
		phases = []phase{{isNull: true}, {isNull: false, desc: sk.Desc}}
	} else {
		phases = []phase{{isNull: false, desc: sk.Desc}, {isNull: true}}
	}

	var out []ShadowRow
	for _, ph := range phases {
		// Group rows in this phase by oc.Col value.
		var rows []ShadowRow
		for _, r := range ts.Rows {
			if r.Values[oc.Col].Null == ph.isNull {
				rows = append(rows, r)
			}
		}
		slices.SortFunc(rows, func(a, b ShadowRow) int {
			if !ph.isNull {
				if c := CompareNullable(a.Values[oc.Col], b.Values[oc.Col], ph.desc, false); c != 0 {
					return c
				}
			}
			if byRowID {
				return cmp.Compare(a.RowID, b.RowID)
			}
			c := CompareTuple(ExtractPK(t, a.Values), ExtractPK(t, b.Values))
			if sp.OrderPKDesc {
				return -c
			}
			return c
		})

		stopped := false
		var lastVal Value
		hasLastVal := false
		for _, r := range rows {
			lastVal = r.Values[oc.Col]
			hasLastVal = true
			if rec != nil {
				if !byRowID {
					rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanRowIDMapPoint, RowID: r.RowID})
				}
				if sp.Cover.Covered {
					for _, revIx := range sp.Cover.ReverseCols {
						rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanBitmapRevPoint, IndexName: revIx.Name, RowID: r.RowID})
					}
				} else {
					rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanTableRowPoint, PointPK: ExtractPK(t, r.Values)})
				}
			}
			if filterResidual && where != nil && where.Eval(r.Values, outerRow, dynSets) != TruthTrue {
				continue
			}
			out = append(out, r.Clone())
			if limit > 0 && len(out) >= limit {
				stopped = true
				break
			}
		}
		if rec != nil {
			if !stopped {
				if ph.isNull {
					rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdValue, IndexName: oc.Name, FwdVal: NullVal(t.Columns[oc.Col].Kind)})
				} else {
					rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdRange, IndexName: oc.Name})
				}
			} else if hasLastVal {
				if ph.isNull {
					rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdValue, IndexName: oc.Name, FwdVal: NullVal(t.Columns[oc.Col].Kind)})
				} else if !ph.desc {
					hi := lastVal
					rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdRange, IndexName: oc.Name, HiFwd: &hi, HiFwdIncl: true})
				} else {
					lo := lastVal
					rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdRange, IndexName: oc.Name, LoFwd: &lo, LoFwdIncl: true})
				}
			}
		}
		if stopped {
			break
		}
	}
	return out, nil
}

// evalShadowBitmap mirrors access/bitmap_eval.go exactly, returning sorted
// matching RowIDs and recording every 0x00 / complementary / row_id_map read.
func evalShadowBitmap(db *ShadowDB, ten string, sp *ScanPlan, root *BMNode, outerRow []Value, dynSets map[*Expr]*DynInSet, rec *readRecorder) []uint64 {
	t := sp.Table
	ts := db.Table(ten, t.Name)

	allLive := func(src ReadSource) map[uint64]bool {
		if rec != nil {
			rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanRowIDMapAll})
		}
		m := make(map[uint64]bool, len(ts.Rows))
		for _, r := range ts.Rows {
			m[r.RowID] = true
		}
		return m
	}
	nullRows := func(ix IndexDef, src ReadSource) map[uint64]bool {
		if rec != nil {
			rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdValue, IndexName: ix.Name, FwdVal: NullVal(t.Columns[ix.Col].Kind)})
		}
		m := map[uint64]bool{}
		for _, r := range ts.Rows {
			if r.Values[ix.Col].Null {
				m[r.RowID] = true
			}
		}
		return m
	}

	type valSpan struct {
		lo     *Value
		loIncl bool
		hi     *Value
		hiIncl bool
		exact  *Value
	}
	recordComplementary := func(ix IndexDef, src ReadSource, covered []valSpan) {
		if rec == nil {
			return
		}
		if len(covered) == 0 {
			rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdRange, IndexName: ix.Name})
			return
		}
		// Sort covered spans ascending.
		slices.SortFunc(covered, func(a, b valSpan) int {
			var av, bv *Value
			if a.exact != nil {
				av = a.exact
			} else {
				av = a.lo
			}
			if b.exact != nil {
				bv = b.exact
			} else {
				bv = b.lo
			}
			if av == nil && bv == nil {
				return 0
			}
			if av == nil {
				return -1
			}
			if bv == nil {
				return 1
			}
			return Compare(*av, *bv)
		})
		var curLo *Value
		curLoIncl := true
		for _, cs := range covered {
			var csStart *Value
			var csStartIncl bool
			var csEnd *Value
			var csEndIncl bool
			if cs.exact != nil {
				csStart, csStartIncl = cs.exact, true
				csEnd, csEndIncl = cs.exact, true
			} else {
				csStart, csStartIncl = cs.lo, cs.loIncl
				csEnd, csEndIncl = cs.hi, cs.hiIncl
			}
			if csStart != nil {
				// Emit [curLo, csStart) (or <= csStart if !csStartIncl).
				hi := *csStart
				hiIncl := !csStartIncl
				if curLo == nil || Compare(*curLo, hi) < 0 || (Compare(*curLo, hi) == 0 && curLoIncl && hiIncl) {
					rec.add(ReadSpan{
						Source:    src,
						Tenant:    ten,
						Table:     t.Name,
						Kind:      SpanBitmapFwdRange,
						IndexName: ix.Name,
						LoFwd:     curLo,
						LoFwdIncl: curLoIncl,
						HiFwd:     &hi,
						HiFwdIncl: hiIncl,
					})
				}
			}
			if csEnd == nil {
				return
			}
			nextLo := *csEnd
			curLo = &nextLo
			curLoIncl = !csEndIncl
		}
		rec.add(ReadSpan{
			Source:    src,
			Tenant:    ten,
			Table:     t.Name,
			Kind:      SpanBitmapFwdRange,
			IndexName: ix.Name,
			LoFwd:     curLo,
			LoFwdIncl: curLoIncl,
		})
	}

	deriveFalse := func(ix IndexDef, src ReadSource, trueSet map[uint64]bool, covered []valSpan) map[uint64]bool {
		recordComplementary(ix, src, covered)
		live := allLive(src)
		nulls := nullRows(ix, src)
		out := map[uint64]bool{}
		for id := range live {
			if !nulls[id] && !trueSet[id] {
				out[id] = true
			}
		}
		return out
	}

	var eval func(n *BMNode, needTrue, needFalse bool) (tSet, fSet map[uint64]bool)
	eval = func(n *BMNode, needTrue, needFalse bool) (map[uint64]bool, map[uint64]bool) {
		if n.AllRows {
			live := allLive(bmRowSource(sp))
			var tSet, fSet map[uint64]bool
			if needTrue {
				tSet = live
			}
			if needFalse {
				fSet = live
			}
			return tSet, fSet
		}
		//exhaustive:ignore
		switch n.Kind {
		case ExprNot:
			ct, cf := eval(n.Children[0], needFalse, needTrue)
			return cf, ct
		case ExprAnd:
			tAcc, fAcc := eval(n.Children[0], needTrue, needFalse)
			for _, ch := range n.Children[1:] {
				nt, nf := eval(ch, needTrue, needFalse)
				if needTrue {
					for id := range tAcc {
						if !nt[id] {
							delete(tAcc, id)
						}
					}
				}
				if needFalse {
					if fAcc == nil {
						fAcc = map[uint64]bool{}
					}
					for id := range nf {
						fAcc[id] = true
					}
				}
			}
			return tAcc, fAcc
		case ExprOr:
			tAcc, fAcc := eval(n.Children[0], needTrue, needFalse)
			for _, ch := range n.Children[1:] {
				nt, nf := eval(ch, needTrue, needFalse)
				if needTrue {
					if tAcc == nil {
						tAcc = map[uint64]bool{}
					}
					for id := range nt {
						tAcc[id] = true
					}
				}
				if needFalse {
					for id := range fAcc {
						if !nf[id] {
							delete(fAcc, id)
						}
					}
				}
			}
			return tAcc, fAcc
		case ExprNotDistinct:
			if n.Leaf.Op.Eval(outerRow).Null {
				return eval(n.Children[1], needTrue, needFalse)
			}
			if !n.Exact {
				return eval(n.Children[0], needTrue, needFalse)
			}
			// Under NOT, the rows for which the equality is UNKNOWN are rows
			// for which IS NOT DISTINCT FROM is FALSE: the live rows of the
			// read of the leaf of equality, but those for which it is TRUE.
			ct, _ := eval(n.Children[0], true, false)
			var fs map[uint64]bool
			if needFalse {
				src := bmPKSource(sp)
				switch {
				case n.Children[0].Unique != nil:
					src = bmUniqueSource(sp, n.Children[0].Unique.Name)
				case !n.Children[0].IsPK:
					src = bmIndexSource(sp, n.Children[0].Index.Name)
				}
				fs = map[uint64]bool{}
				for id := range allLive(src) {
					if !ct[id] {
						fs[id] = true
					}
				}
			}
			return ct, fs
		}

		if n.IsPK {
			src := bmPKSource(sp)
			// Check 3VL unknown / empty on PK terms, as evalRange3VL does.
			pkEmpty, pkUnknown, _ := pkEmptyOf(n, outerRow, dynSets)
			if pkEmpty {
				var fs map[uint64]bool
				if needFalse {
					if pkUnknown {
						fs = map[uint64]bool{}
					} else {
						if rec != nil {
							rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanTableRowRange})
						}
						fs = allLive(src)
					}
				}
				return map[uint64]bool{}, fs
			}
			pkPlan := &ScanPlan{
				Table:     t,
				Path:      sp.Path,
				Kind:      PlanPK,
				KeyCols:   t.PK,
				RangeCols: n.KeyRangeCols,
			}
			spans, ok := buildKeyRangeSpans(pkPlan, keyWhereOf(n), outerRow, dynSets, ten, src)
			if !ok {
				spans = nil
			}
			tSet := map[uint64]bool{}
			for _, s := range spans {
				if rec != nil {
					rec.add(s)
				}
				for _, r := range ts.Rows {
					pk := ExtractPK(t, r.Values)
					if s.MatchesWriteKey(WriteKey{Tenant: ten, Table: t.Name, Kind: KSRow, PK: pk}) {
						tSet[r.RowID] = true
					}
				}
			}
			var fSet map[uint64]bool
			if needFalse {
				if pkUnknown {
					fSet = map[uint64]bool{}
				} else {
					if rec != nil {
						if len(spans) == 0 {
							rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanTableRowRange})
						} else {
							first := spans[0]
							if len(first.LoPK) > 0 {
								rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanTableRowRange, HiPK: first.LoPK, HiIncl: !first.LoIncl})
							}
							for i := 0; i+1 < len(spans); i++ {
								a, b := spans[i], spans[i+1]
								if len(a.HiPK) > 0 && len(b.LoPK) > 0 {
									rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanTableRowRange, LoPK: a.HiPK, LoIncl: !a.HiIncl, HiPK: b.LoPK, HiIncl: !b.LoIncl})
								}
							}
							last := spans[len(spans)-1]
							if len(last.HiPK) > 0 {
								rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanTableRowRange, LoPK: last.HiPK, LoIncl: !last.HiIncl})
							}
						}
					}
					live := allLive(src)
					fSet = map[uint64]bool{}
					for id := range live {
						if !tSet[id] {
							fSet[id] = true
						}
					}
				}
			}
			return tSet, fSet
		}

		if n.Unique != nil {
			// access/bitmap_unique.go: the leaf scans the entries of the
			// constraint in its ranges, and reads the Row ID of each from its
			// row, which it does not record. Under NOT, it reads every entry
			// of the constraint and the live rows, and its FALSE rows are
			// those that it does not match whose first column is not NULL. A
			// term IN (...) or IN (<query>) with no value is FALSE on every
			// live row, and reads no entry.
			u := *n.Unique
			src := bmUniqueSource(sp, u.Name)
			empty, unknown, nullFalse := pkEmptyOf(n, outerRow, dynSets)
			var spans []ReadSpan
			if !empty {
				uPlan := &ScanPlan{Table: t, Path: sp.Path, Kind: PlanUnique, KeyName: u.Name, KeyCols: u.Columns, RangeCols: n.KeyRangeCols}
				spans, _ = buildKeyRangeSpans(uPlan, keyWhereOf(n), outerRow, dynSets, ten, src)
			}
			tSet := map[uint64]bool{}
			for _, s := range spans {
				if rec != nil {
					rec.add(s)
				}
				for _, r := range ts.Rows {
					if s.MatchesWriteKey(WriteKey{Tenant: ten, Table: t.Name, Kind: KSUnique, IndexName: u.Name, UniqueVals: ExtractUnique(u, r.Values), PK: ExtractPK(t, r.Values)}) {
						tSet[r.RowID] = true
					}
				}
			}
			var fSet map[uint64]bool
			if needFalse {
				fSet = map[uint64]bool{}
				switch {
				case unknown:
				case empty && nullFalse:
					for id := range allLive(src) {
						fSet[id] = true
					}
				default:
					if rec != nil {
						rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanUniqueRange, IndexName: u.Name, ExcludeNullAtCol: -1})
					}
					allLive(src)
					for _, r := range ts.Rows {
						if !tSet[r.RowID] && !r.Values[u.Columns[0]].Null {
							fSet[r.RowID] = true
						}
					}
				}
			}
			return tSet, fSet
		}

		ix := n.Index
		src := bmIndexSource(sp, ix.Name)
		//exhaustive:ignore
		switch n.Kind {
		case ExprEq:
			v := n.Leaf.Op.Eval(outerRow)
			if v.Null {
				return map[uint64]bool{}, map[uint64]bool{}
			}
			if !KeyHolds(v) {
				var fs map[uint64]bool
				if needFalse {
					fs = deriveFalse(ix, src, nil, nil)
				}
				return map[uint64]bool{}, fs
			}
			if rec != nil {
				rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdValue, IndexName: ix.Name, FwdVal: v})
			}
			tsSet := map[uint64]bool{}
			for _, r := range ts.Rows {
				if !r.Values[ix.Col].Null && Compare(r.Values[ix.Col], v) == 0 {
					tsSet[r.RowID] = true
				}
			}
			var fs map[uint64]bool
			if needFalse {
				vv := v
				fs = deriveFalse(ix, src, tsSet, []valSpan{{exact: &vv}})
			}
			return tsSet, fs

		case ExprInArray:
			if n.Leaf.ArrNull {
				// has(NULL, <col>) is UNKNOWN for each row.
				return map[uint64]bool{}, map[uint64]bool{}
			}
			if len(n.Leaf.Ops) == 0 {
				// has([], <col>) is FALSE where <col> is not NULL, and
				// UNKNOWN where it is.
				var fs map[uint64]bool
				if needFalse {
					fs = deriveFalse(ix, src, nil, nil)
				}
				return map[uint64]bool{}, fs
			}
			fallthrough
		case ExprIn, ExprInQuery:
			var vals []Value
			hasNull := false
			if n.Kind == ExprIn || n.Kind == ExprInArray {
				for _, o := range n.Leaf.Ops {
					v := o.Eval(outerRow)
					if v.Null {
						hasNull = true
					} else {
						vals = append(vals, v)
					}
				}
			} else if dyn := dynSets[n.Leaf]; dyn != nil {
				vals = dyn.Vals
				hasNull = dyn.HasNull
			}
			if len(vals) == 0 && !hasNull {
				var fs map[uint64]bool
				if needFalse {
					fs = allLive(src)
				}
				return map[uint64]bool{}, fs
			}
			if hasNull && !needTrue {
				return map[uint64]bool{}, map[uint64]bool{}
			}
			// Deduplicate representable values.
			var validVals []Value
			for _, v := range vals {
				if KeyHolds(v) && !slices.ContainsFunc(validVals, func(x Value) bool { return Compare(x, v) == 0 }) {
					validVals = append(validVals, v)
				}
			}
			slices.SortFunc(validVals, Compare)
			tsSet := map[uint64]bool{}
			var covered []valSpan
			for _, v := range validVals {
				if rec != nil {
					rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdValue, IndexName: ix.Name, FwdVal: v})
				}
				vv := v
				covered = append(covered, valSpan{exact: &vv})
				for _, r := range ts.Rows {
					if !r.Values[ix.Col].Null && Compare(r.Values[ix.Col], v) == 0 {
						tsSet[r.RowID] = true
					}
				}
			}
			var fs map[uint64]bool
			if needFalse {
				if hasNull {
					fs = map[uint64]bool{}
				} else {
					fs = deriveFalse(ix, src, tsSet, covered)
				}
			}
			return tsSet, fs

		case ExprRange, ExprBetween:
			bounds := n.MergedBounds
			if bounds == nil {
				bounds = n.Leaf.Bounds
			}
			var lo *Value
			loIncl := true
			var hi *Value
			hiIncl := true
			empty := false
			for _, b := range bounds {
				bv := b.Op.Eval(outerRow)
				if bv.Null {
					return map[uint64]bool{}, map[uint64]bool{}
				}
				nb, nIncl, ok, past := NormalizeDecimalBound(bv, !b.Lower, b.Inclusive)
				if past {
					empty = true
					continue
				}
				if !ok {
					continue
				}
				if b.Lower {
					if lo == nil || Compare(nb, *lo) > 0 || (Compare(nb, *lo) == 0 && !nIncl) {
						vv := nb
						lo, loIncl = &vv, nIncl
					}
				} else {
					if hi == nil || Compare(nb, *hi) < 0 || (Compare(nb, *hi) == 0 && !nIncl) {
						vv := nb
						hi, hiIncl = &vv, nIncl
					}
				}
			}
			if !empty && lo != nil && hi != nil {
				c := Compare(*lo, *hi)
				if c > 0 || (c == 0 && (!loIncl || !hiIncl)) {
					empty = true
				}
			}
			if empty {
				var fs map[uint64]bool
				if needFalse {
					fs = deriveFalse(ix, src, nil, nil)
				}
				return map[uint64]bool{}, fs
			}
			if rec != nil {
				rec.add(ReadSpan{
					Source:    src,
					Tenant:    ten,
					Table:     t.Name,
					Kind:      SpanBitmapFwdRange,
					IndexName: ix.Name,
					LoFwd:     lo,
					LoFwdIncl: loIncl,
					HiFwd:     hi,
					HiFwdIncl: hiIncl,
				})
			}
			tsSet := map[uint64]bool{}
			for _, r := range ts.Rows {
				v := r.Values[ix.Col]
				if v.Null {
					continue
				}
				if lo != nil {
					c := Compare(v, *lo)
					if c < 0 || (c == 0 && !loIncl) {
						continue
					}
				}
				if hi != nil {
					c := Compare(v, *hi)
					if c > 0 || (c == 0 && !hiIncl) {
						continue
					}
				}
				tsSet[r.RowID] = true
			}
			var fs map[uint64]bool
			if needFalse {
				fs = deriveFalse(ix, src, tsSet, []valSpan{{lo: lo, loIncl: loIncl, hi: hi, hiIncl: hiIncl}})
			}
			return tsSet, fs

		case ExprIsNull:
			var tsSet, fs map[uint64]bool
			if needTrue {
				tsSet = nullRows(ix, src)
			}
			if needFalse {
				recordComplementary(ix, src, nil)
				live := allLive(src)
				nulls := nullRows(ix, src)
				fs = map[uint64]bool{}
				for id := range live {
					if !nulls[id] {
						fs[id] = true
					}
				}
			}
			return tsSet, fs

		case ExprHas:
			ev := n.Leaf.Op.Eval(outerRow)
			if ev.Null {
				return map[uint64]bool{}, map[uint64]bool{}
			}
			if rec != nil {
				rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdValue, IndexName: ix.Name, FwdVal: ev})
			}
			tsSet := map[uint64]bool{}
			for _, r := range ts.Rows {
				if slices.Contains(r.Values[ix.Col].Elems, ev.Str) {
					tsSet[r.RowID] = true
				}
			}
			var fs map[uint64]bool
			if needFalse {
				vv := ev
				fs = deriveFalse(ix, src, tsSet, []valSpan{{exact: &vv}})
			}
			return tsSet, fs

		case ExprHasAny:
			av := n.Leaf.Op.Eval(outerRow)
			if av.Null {
				return map[uint64]bool{}, map[uint64]bool{}
			}
			elems := DistinctElems(av)
			if len(elems) == 0 {
				var fs map[uint64]bool
				if needFalse {
					fs = deriveFalse(ix, src, nil, nil)
				}
				return map[uint64]bool{}, fs
			}
			tsSet := map[uint64]bool{}
			var covered []valSpan
			for _, elem := range elems {
				ev := StrVal(elem)
				if rec != nil {
					rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdValue, IndexName: ix.Name, FwdVal: ev})
				}
				covered = append(covered, valSpan{exact: &ev})
				for _, r := range ts.Rows {
					if slices.Contains(r.Values[ix.Col].Elems, elem) {
						tsSet[r.RowID] = true
					}
				}
			}
			var fs map[uint64]bool
			if needFalse {
				fs = deriveFalse(ix, src, tsSet, covered)
			}
			return tsSet, fs

		case ExprHasAll:
			av := n.Leaf.Op.Eval(outerRow)
			if av.Null {
				return map[uint64]bool{}, map[uint64]bool{}
			}
			elems := DistinctElems(av)
			if len(elems) == 0 {
				var tsSet map[uint64]bool
				if needTrue {
					tsSet = allLive(src)
				}
				return tsSet, map[uint64]bool{}
			}
			var tsSet map[uint64]bool
			var covered []valSpan
			for i, elem := range elems {
				ev := StrVal(elem)
				if rec != nil {
					rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdValue, IndexName: ix.Name, FwdVal: ev})
				}
				covered = append(covered, valSpan{exact: &ev})
				cur := map[uint64]bool{}
				for _, r := range ts.Rows {
					if slices.Contains(r.Values[ix.Col].Elems, elem) {
						cur[r.RowID] = true
					}
				}
				if i == 0 {
					tsSet = cur
				} else {
					for id := range tsSet {
						if !cur[id] {
							delete(tsSet, id)
						}
					}
				}
			}
			var fs map[uint64]bool
			if needFalse {
				fs = deriveFalse(ix, src, tsSet, covered)
			}
			return tsSet, fs
		}
		return map[uint64]bool{}, map[uint64]bool{}
	}

	trueSet, _ := eval(root, true, false)
	ids := make([]uint64, 0, len(trueSet))
	for id := range trueSet {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// buildKeyRangeSpans computes the sorted, non-overlapping PK or UNIQUE ReadSpans
// matching access/scan.go:Range.ranges.
func buildKeyRangeSpans(sp *ScanPlan, where *Expr, outerRow []Value, dynSets map[*Expr]*DynInSet, ten string, src ReadSource) ([]ReadSpan, bool) {
	t := sp.Table
	if len(sp.RangeCols) == 0 {
		if sp.Kind == PlanPK {
			return []ReadSpan{{Source: src, Tenant: ten, Table: t.Name, Kind: SpanTableRowRange}}, true
		}
		return []ReadSpan{{Source: src, Tenant: ten, Table: t.Name, Kind: SpanUniqueRange, IndexName: sp.KeyName, ExcludeNullAtCol: -1}}, true
	}

	terms := requiredTerms(where)
	var eqLists [][]Value
	var boundCol = -1
	var loVal, hiVal *Value
	loIncl, hiIncl := true, true

	for i, col := range sp.RangeCols {
		var eqGroups [][]Value
		var lowerBounds, upperBounds []RangeBound
		for _, term := range terms {
			if term.Col != col {
				continue
			}
			//exhaustive:ignore
			switch term.Kind {
			case ExprEq:
				v := term.Op.Eval(outerRow)
				if v.Null {
					return nil, false
				}
				eqGroups = append(eqGroups, []Value{v})
			case ExprIsNull:
				eqGroups = append(eqGroups, []Value{NullVal(t.Columns[col].Kind)})
			case ExprNotDistinct:
				eqGroups = append(eqGroups, []Value{term.Op.Eval(outerRow)})
			case ExprInArray:
				if term.ArrNull || len(term.Ops) == 0 {
					return nil, false
				}
				vs := make([]Value, len(term.Ops))
				for i, o := range term.Ops {
					vs[i] = o.Eval(outerRow)
				}
				eqGroups = append(eqGroups, vs)
			case ExprIn:
				var vs []Value
				for _, o := range term.Ops {
					v := o.Eval(outerRow)
					if !v.Null {
						vs = append(vs, v)
					}
				}
				if len(vs) == 0 {
					return nil, false
				}
				eqGroups = append(eqGroups, vs)
			case ExprInQuery:
				if dyn := dynSets[term]; dyn != nil {
					if len(dyn.Vals) == 0 {
						return nil, false
					}
					eqGroups = append(eqGroups, slices.Clone(dyn.Vals))
				} else {
					return nil, false
				}
			case ExprRange, ExprBetween:
				for _, b := range term.Bounds {
					if b.Lower {
						lowerBounds = append(lowerBounds, b)
					} else {
						upperBounds = append(upperBounds, b)
					}
				}
			}
		}

		// Compute normalized lower/upper bounds on this column.
		var cLo, cHi *Value
		cLoIncl, cHiIncl := true, true
		for _, b := range lowerBounds {
			bv := b.Op.Eval(outerRow)
			if bv.Null {
				return nil, false
			}
			nb, nIncl, ok, past := NormalizeDecimalBound(bv, false, b.Inclusive)
			if past {
				return nil, false
			}
			if ok && (cLo == nil || Compare(nb, *cLo) > 0 || (Compare(nb, *cLo) == 0 && !nIncl)) {
				vv := nb
				cLo, cLoIncl = &vv, nIncl
			}
		}
		for _, b := range upperBounds {
			bv := b.Op.Eval(outerRow)
			if bv.Null {
				return nil, false
			}
			nb, nIncl, ok, past := NormalizeDecimalBound(bv, true, b.Inclusive)
			if past {
				return nil, false
			}
			if ok && (cHi == nil || Compare(nb, *cHi) < 0 || (Compare(nb, *cHi) == 0 && !nIncl)) {
				vv := nb
				cHi, cHiIncl = &vv, nIncl
			}
		}
		if cLo != nil && cHi != nil {
			c := Compare(*cLo, *cHi)
			if c > 0 || (c == 0 && (!cLoIncl || !cHiIncl)) {
				return nil, false
			}
		}

		if len(eqGroups) > 0 {
			// Intersect all equality groups and filter by [cLo, cHi] and keyHolds/nullability.
			allowNull := sp.Kind == PlanUnique
			cand := eqGroups[0]
			var kept []Value
			for _, v := range cand {
				if v.Null && !allowNull {
					continue
				}
				if !v.Null && !KeyHolds(v) {
					continue
				}
				if (cLo != nil || cHi != nil) && v.Null {
					continue
				}
				if cLo != nil {
					c := Compare(v, *cLo)
					if c < 0 || (c == 0 && !cLoIncl) {
						continue
					}
				}
				if cHi != nil {
					c := Compare(v, *cHi)
					if c > 0 || (c == 0 && !cHiIncl) {
						continue
					}
				}
				inAll := true
				for _, g := range eqGroups[1:] {
					if !slices.ContainsFunc(g, func(x Value) bool { return x.Equal(v) }) {
						inAll = false
						break
					}
				}
				if inAll && !slices.ContainsFunc(kept, func(x Value) bool { return x.Equal(v) }) {
					kept = append(kept, v)
				}
			}
			if len(kept) == 0 {
				return nil, false
			}
			slices.SortFunc(kept, func(a, b Value) int { return CompareNullable(a, b, false, false) })
			eqLists = append(eqLists, kept)
		} else {
			boundCol = i
			loVal, loIncl = cLo, cLoIncl
			hiVal, hiIncl = cHi, cHiIncl
			break
		}
	}

	// Cartesian product of eqLists.
	prefixes := [][]Value{{}}
	for _, list := range eqLists {
		var next [][]Value
		for _, p := range prefixes {
			for _, v := range list {
				next = append(next, append(slices.Clone(p), v))
			}
		}
		prefixes = next
	}

	var spans []ReadSpan
	for _, pref := range prefixes {
		if sp.Kind == PlanPK {
			rs := ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanTableRowRange}
			if boundCol < 0 {
				rs.LoPK, rs.LoIncl = slices.Clone(pref), true
				rs.HiPK, rs.HiIncl = slices.Clone(pref), true
			} else {
				if loVal != nil {
					rs.LoPK, rs.LoIncl = append(slices.Clone(pref), *loVal), loIncl
				} else if len(pref) > 0 {
					rs.LoPK, rs.LoIncl = slices.Clone(pref), true
				}
				if hiVal != nil {
					rs.HiPK, rs.HiIncl = append(slices.Clone(pref), *hiVal), hiIncl
				} else if len(pref) > 0 {
					rs.HiPK, rs.HiIncl = slices.Clone(pref), true
				}
			}
			spans = append(spans, rs)
		} else {
			rs := ReadSpan{
				Source:           src,
				Tenant:           ten,
				Table:            t.Name,
				Kind:             SpanUniqueRange,
				IndexName:        sp.KeyName,
				ExcludeNullAtCol: -1,
			}
			if boundCol < 0 {
				lo := &UniqueBound{Vals: slices.Clone(pref)}
				hi := &UniqueBound{Vals: slices.Clone(pref)}
				rs.LoUniq, rs.LoUniqIncl = lo, true
				rs.HiUniq, rs.HiUniqIncl = hi, true
			} else {
				rs.ExcludeNullAtCol = boundCol
				if loVal != nil {
					rs.LoUniq = &UniqueBound{Vals: append(slices.Clone(pref), *loVal)}
					rs.LoUniqIncl = loIncl
				} else if len(pref) > 0 {
					rs.LoUniq = &UniqueBound{Vals: slices.Clone(pref)}
					rs.LoUniqIncl = true
				}
				if hiVal != nil {
					rs.HiUniq = &UniqueBound{Vals: append(slices.Clone(pref), *hiVal)}
					rs.HiUniqIncl = hiIncl
				} else if len(pref) > 0 {
					rs.HiUniq = &UniqueBound{Vals: slices.Clone(pref)}
					rs.HiUniqIncl = true
				}
			}
			spans = append(spans, rs)
		}
	}
	return spans, len(spans) > 0
}

func compareUniqueEntries(t *TableDef, u UniqueDef, a, b []Value) int {
	for _, col := range u.Columns {
		if c := CompareNullable(a[col], b[col], false, false); c != 0 {
			return c
		}
	}
	return CompareTuple(ExtractPK(t, a), ExtractPK(t, b))
}

// execPaginatedSelect executes all 5 pagination modes with exact page-scoped
// OCC spans, 1-entry lookahead (without fetching table_row on UNIQUE/bitmap),
// and deterministic ScanLimit=1 byte cutoff.
func execPaginatedSelect(db *ShadowDB, ten string, ps *PlannedStmt, dynSets map[*Expr]*DynInSet, pageReq *ShadowPageReq, rec *readRecorder) (StepResult, error) {
	stmt := ps.Spec
	sp := ps.MainScan
	t := sp.Table
	ts := db.Table(ten, t.Name)
	order := sp.CompletedOrder

	// Helper to project result rows.
	project := func(rows []ShadowRow) [][]Value {
		out := make([][]Value, len(rows))
		for i, r := range rows {
			if stmt.Proj == ProjAll {
				out[i] = slices.Clone(r.Values)
			} else {
				p := make([]Value, len(stmt.ProjCols))
				for j, c := range stmt.ProjCols {
					p[j] = r.Values[c]
				}
				out[i] = p
			}
		}
		return out
	}

	makeOrderVals := func(r ShadowRow) []Value {
		vs := make([]Value, len(order))
		for i, k := range order {
			vs[i] = r.Values[k.Col]
		}
		return vs
	}

	// Non-key-order heap pagination (PageNonKeyOrderHeap): scans entire range!
	if sp.KeyOrder == KeyOrderNone {
		allMatched, err := execNonPaginatedScan(db, ten, sp, stmt.Where, nil, dynSets, 0, rec)
		if err != nil {
			return StepResult{}, err
		}
		slices.SortFunc(allMatched, func(a, b ShadowRow) int {
			for _, k := range order {
				if c := CompareNullable(a.Values[k.Col], b.Values[k.Col], k.Desc, k.NullsFirst); c != 0 {
					return c
				}
			}
			return CompareTuple(ExtractPK(t, a.Values), ExtractPK(t, b.Values))
		})
		// Filter by boundary if present.
		var filtered []ShadowRow
		for _, r := range allMatched {
			if pageReq.Boundary != nil {
				c := compareByOrder(r.Values, pageReq.Boundary.OrderVals, order)
				if pageReq.Reverse {
					if c >= 0 {
						continue
					}
				} else {
					if c <= 0 {
						continue
					}
				}
			}
			filtered = append(filtered, r)
		}
		if pageReq.Reverse {
			slices.Reverse(filtered)
		}
		hasMore := uint32(len(filtered)) > pageReq.PageSize
		if hasMore {
			filtered = filtered[:pageReq.PageSize]
		}
		if pageReq.Reverse {
			slices.Reverse(filtered)
		}
		trace := &PageTrace{
			Table:         t.Name,
			PlanKind:      sp.Kind,
			KeyOrder:      KeyOrderNone,
			Reverse:       pageReq.Reverse,
			HasMore:       hasMore,
			StartBoundary: pageReq.Boundary,
			WindowRows:    filtered,
		}
		if len(filtered) > 0 {
			if (!pageReq.Reverse && hasMore) || pageReq.Reverse {
				last := filtered[len(filtered)-1]
				trace.NextBoundary = &ShadowPageBoundary{OrderVals: makeOrderVals(last), PK: ExtractPK(t, last.Values)}
			}
			if (pageReq.Reverse && hasMore) || (!pageReq.Reverse && pageReq.Boundary != nil) {
				first := filtered[0]
				trace.PrevBoundary = &ShadowPageBoundary{OrderVals: makeOrderVals(first), PK: ExtractPK(t, first.Values)}
			}
		}
		return StepResult{
			Rows:          project(filtered),
			AffectedCount: uint64(len(filtered)),
			HasMore:       hasMore,
			Page:          trace,
		}, nil
	}

	// Key-ordered pagination on Bitmap (ORDER BY col, pk...).
	if sp.Kind == PlanBitmap && !sp.OrderByPK {
		return execBitmapKeyOrderPage(db, ten, ps, dynSets, pageReq, rec)
	}

	// Key-ordered pagination on PK, UNIQUE, or Bitmap+OrderByPK.
	var whereSet map[uint64]bool
	var src ReadSource
	var baseSpans []ReadSpan
	var uDef UniqueDef
	isUnique := sp.Kind == PlanUnique

	if sp.Kind == PlanBitmap && sp.OrderByPK {
		src = bmPKSource(sp)
		pkNode, remWhere := splitPKNode(usedBM(sp.BMWhere), nil)
		if pkNode != nil {
			if empty, _, _ := pkEmptyOf(pkNode, nil, dynSets); empty {
				return StepResult{Page: &PageTrace{Table: t.Name, PlanKind: PlanBitmap, OrderByPK: true, KeyOrder: sp.KeyOrder}}, nil
			}
			pkPlan := &ScanPlan{Table: t, Path: sp.Path, Kind: PlanPK, KeyCols: t.PK, RangeCols: pkNode.KeyRangeCols}
			baseSpans, _ = buildKeyRangeSpans(pkPlan, keyWhereOf(pkNode), nil, dynSets, ten, src)
		} else {
			baseSpans = []ReadSpan{{Source: src, Tenant: ten, Table: t.Name, Kind: SpanTableRowRange}}
		}
		if remWhere != nil {
			ids := evalShadowBitmap(db, ten, sp, remWhere, nil, dynSets, rec)
			if len(ids) == 0 {
				return StepResult{Page: &PageTrace{Table: t.Name, PlanKind: PlanBitmap, OrderByPK: true, KeyOrder: sp.KeyOrder}}, nil
			}
			whereSet = map[uint64]bool{}
			for _, id := range ids {
				whereSet[id] = true
			}
		}
	} else {
		src = scanReadSource(sp)
		var ok bool
		baseSpans, ok = buildKeyRangeSpans(sp, stmt.Where, nil, dynSets, ten, src)
		if !ok {
			return StepResult{Page: &PageTrace{Table: t.Name, PlanKind: sp.Kind, KeyOrder: sp.KeyOrder}}, nil
		}
		if isUnique {
			uDef, _ = t.UniqueByName(sp.KeyName)
		}
	}

	// Determine KV scan direction: ReverseKeyOrder flips scan direction; Reverse (prev_page_token) flips again.
	kvReverse := (sp.KeyOrder == KeyOrderReverse) != pageReq.Reverse
	if kvReverse {
		slices.Reverse(baseSpans)
	}

	// Order all live rows in KV ascending order.
	allRows := slices.Clone(ts.Rows)
	if isUnique {
		slices.SortFunc(allRows, func(a, b ShadowRow) int {
			return compareUniqueEntries(t, uDef, a.Values, b.Values)
		})
	}
	if kvReverse {
		slices.Reverse(allRows)
	}

	// Compute boundary clipping and capture BeforeStartRow for probe synthesis.
	var beforeStart *ShadowRow
	var emitted []ShadowRow
	var lookaheadRow, cutoffRow, pastStopRow *ShadowRow
	hasMore, cutOff := false, false
	scannedEntries := 0
	inLookahead := false
	stopped := false

	for _, s := range baseSpans {
		if stopped {
			break
		}
		// Clip span against pageReq.Boundary.
		clipped := s
		if pageReq.Boundary != nil {
			if !isUnique {
				bPK := pageReq.Boundary.PK
				if !kvReverse {
					if clipped.HiPK != nil && (comparePKPrefix(bPK, clipped.HiPK) > 0 || (comparePKPrefix(bPK, clipped.HiPK) == 0 && !clipped.HiIncl)) {
						continue
					}
					if clipped.LoPK == nil || comparePKPrefix(bPK, clipped.LoPK) >= 0 {
						clipped.LoPK, clipped.LoIncl = slices.Clone(bPK), pageReq.Boundary.Inclusive
					}
				} else {
					if clipped.LoPK != nil && (comparePKPrefix(bPK, clipped.LoPK) < 0 || (comparePKPrefix(bPK, clipped.LoPK) == 0 && !clipped.LoIncl)) {
						continue
					}
					if clipped.HiPK == nil || comparePKPrefix(bPK, clipped.HiPK) <= 0 {
						clipped.HiPK, clipped.HiIncl = slices.Clone(bPK), pageReq.Boundary.Inclusive
					}
				}
			} else {
				ub := UniqueBound{Vals: slices.Clone(pageReq.Boundary.UniqueVals), PK: slices.Clone(pageReq.Boundary.PK)}
				if !kvReverse {
					if clipped.HiUniq != nil && (compareUniqueEntryBound(ub.Vals, ub.PK, *clipped.HiUniq) > 0 || (compareUniqueEntryBound(ub.Vals, ub.PK, *clipped.HiUniq) == 0 && !clipped.HiUniqIncl)) {
						continue
					}
					if clipped.LoUniq == nil || compareUniqueEntryBound(ub.Vals, ub.PK, *clipped.LoUniq) >= 0 {
						clipped.LoUniq, clipped.LoUniqIncl = &ub, pageReq.Boundary.Inclusive
					}
				} else {
					if clipped.LoUniq != nil && (compareUniqueEntryBound(ub.Vals, ub.PK, *clipped.LoUniq) < 0 || (compareUniqueEntryBound(ub.Vals, ub.PK, *clipped.LoUniq) == 0 && !clipped.LoUniqIncl)) {
						continue
					}
					if clipped.HiUniq == nil || compareUniqueEntryBound(ub.Vals, ub.PK, *clipped.HiUniq) <= 0 {
						clipped.HiUniq, clipped.HiUniqIncl = &ub, pageReq.Boundary.Inclusive
					}
				}
			}
		}

		// Record any row that fell strictly BEFORE the clipped start boundary (for RolePageBeforeStart).
		for _, r := range allRows {
			var wk WriteKey
			if isUnique {
				wk = WriteKey{Tenant: ten, Table: t.Name, Kind: KSUnique, IndexName: uDef.Name, UniqueVals: ExtractUnique(uDef, r.Values), PK: ExtractPK(t, r.Values)}
			} else {
				wk = WriteKey{Tenant: ten, Table: t.Name, Kind: KSRow, PK: ExtractPK(t, r.Values)}
			}
			if s.MatchesWriteKey(wk) && !clipped.MatchesWriteKey(wk) {
				cp := r.Clone()
				beforeStart = &cp
			}
		}

		var lastTouched *ShadowRow
		spanStopped := false
		for _, r := range allRows {
			var wk WriteKey
			if isUnique {
				wk = WriteKey{Tenant: ten, Table: t.Name, Kind: KSUnique, IndexName: uDef.Name, UniqueVals: ExtractUnique(uDef, r.Values), PK: ExtractPK(t, r.Values)}
			} else {
				wk = WriteKey{Tenant: ten, Table: t.Name, Kind: KSRow, PK: ExtractPK(t, r.Values)}
			}
			if !clipped.MatchesWriteKey(wk) {
				continue
			}
			if spanStopped {
				if pastStopRow == nil {
					cp := r.Clone()
					pastStopRow = &cp
				}
				continue
			}
			if inLookahead {
				if !isUnique && whereSet != nil && !whereSet[r.RowID] {
					continue
				}
				// 1-entry raw lookahead: does NOT fetch table_row on UNIQUE!
				hasMore = true
				cp := r.Clone()
				lookaheadRow = &cp
				lastTouched = &cp
				spanStopped = true
				stopped = true
				continue
			}
			if pageReq.CutoffAfter > 0 && scannedEntries >= pageReq.CutoffAfter {
				hasMore = true
				cutOff = true
				cp := r.Clone()
				cutoffRow = &cp
				spanStopped = true
				stopped = true
				continue
			}
			scannedEntries++
			cp := r.Clone()
			lastTouched = &cp
			if isUnique && rec != nil {
				// access/page.go:364 records base table_row point read for processed UNIQUE entry.
				rec.add(ReadSpan{Source: src, Tenant: ten, Table: t.Name, Kind: SpanTableRowPoint, PointPK: ExtractPK(t, r.Values)})
			}
			if !isUnique && whereSet != nil && !whereSet[r.RowID] {
				continue
			}
			if stmt.Where != nil && stmt.Where.Eval(r.Values, nil, dynSets) != TruthTrue {
				continue
			}
			emitted = append(emitted, cp)
			if uint32(len(emitted)) >= pageReq.PageSize {
				inLookahead = true
			}
		}

		if rec != nil {
			if !spanStopped {
				rec.add(clipped)
			} else if lastTouched != nil {
				partial := clipped
				if !isUnique {
					pk := ExtractPK(t, lastTouched.Values)
					if !kvReverse {
						partial.HiPK, partial.HiIncl = pk, true
					} else {
						partial.LoPK, partial.LoIncl = pk, true
					}
				} else {
					ub := UniqueBound{Vals: ExtractUnique(uDef, lastTouched.Values), PK: ExtractPK(t, lastTouched.Values)}
					if !kvReverse {
						partial.HiUniq, partial.HiUniqIncl = &ub, true
					} else {
						partial.LoUniq, partial.LoUniqIncl = &ub, true
					}
				}
				rec.add(partial)
			}
		}
	}

	if pageReq.Reverse {
		slices.Reverse(emitted)
	}

	makeBound := func(r ShadowRow) *ShadowPageBoundary {
		b := &ShadowPageBoundary{
			OrderVals: makeOrderVals(r),
			PK:        ExtractPK(t, r.Values),
		}
		if isUnique {
			b.UniqueVals = ExtractUnique(uDef, r.Values)
		}
		return b
	}
	trace := &PageTrace{
		Table:           t.Name,
		PlanKind:        sp.Kind,
		UniqueName:      sp.KeyName,
		OrderCol:        order[0].Col,
		OrderDesc:       order[0].Desc,
		OrderNullsFirst: order[0].NullsFirst,
		OrderByPK:       sp.OrderByPK,
		KeyOrder:        sp.KeyOrder,
		Reverse:         pageReq.Reverse,
		CutOff:          cutOff,
		HasMore:         hasMore,
		StartBoundary:   pageReq.Boundary,
		BeforeStartRow:  beforeStart,
		WindowRows:      emitted,
		LookaheadRow:    lookaheadRow,
		CutoffRow:       cutoffRow,
		PastStopRow:     pastStopRow,
	}
	if len(emitted) > 0 {
		if !pageReq.Reverse {
			if hasMore {
				trace.NextBoundary = makeBound(emitted[len(emitted)-1])
			}
			if pageReq.Boundary != nil {
				trace.PrevBoundary = makeBound(emitted[0])
			}
		} else {
			if hasMore {
				trace.PrevBoundary = makeBound(emitted[0])
			}
			trace.NextBoundary = makeBound(emitted[len(emitted)-1])
		}
	}
	return StepResult{
		Rows:          project(emitted),
		AffectedCount: uint64(len(emitted)),
		HasMore:       hasMore,
		CutOff:        cutOff,
		Page:          trace,
	}, nil
}

// execBitmapKeyOrderPage models access.ScanBitmapPage + exec.runBitmapKeyOrderPage
// for ORDER BY <indexed_col>, <pk...>.
func execBitmapKeyOrderPage(db *ShadowDB, ten string, ps *PlannedStmt, dynSets map[*Expr]*DynInSet, pageReq *ShadowPageReq, rec *readRecorder) (StepResult, error) {
	stmt := ps.Spec
	sp := ps.MainScan
	t := sp.Table
	ts := db.Table(ten, t.Name)
	oc := sp.BMOrderCols[0]
	sk := sp.BMOrderKeys[0]
	order := sp.CompletedOrder
	// The walk of the index reads the rows of its entries under the read of
	// the index.
	orderSrc := bmIndexSource(sp, oc.Name)
	rowSrc := orderSrc

	emptyPage := StepResult{Page: &PageTrace{Table: t.Name, PlanKind: PlanBitmap, OrderIndexName: oc.Name, OrderCol: oc.Col, KeyOrder: sp.KeyOrder}}
	split := splitShadowOrderWhere(usedBM(sp.BMWhere), oc)
	if split.empty {
		return emptyPage, nil
	}
	var whereSet map[uint64]bool
	if split.rem != nil {
		ids := evalShadowBitmap(db, ten, sp, split.rem, nil, dynSets, rec)
		if len(ids) == 0 {
			return emptyPage, nil
		}
		whereSet = map[uint64]bool{}
		for _, id := range ids {
			whereSet[id] = true
		}
	}

	effDesc := sk.Desc
	effNullsFirst := sk.NullsFirst
	effPKDesc := sp.OrderPKDesc
	if pageReq.Reverse {
		effDesc = !effDesc
		effNullsFirst = !effNullsFirst
		effPKDesc = !effPKDesc
	}

	type phase struct {
		isNull bool
		desc   bool
		lo     *Value
		loIncl bool
		hi     *Value
		hiIncl bool
	}
	includeNull := !split.excludeNull
	includeNonNull := !split.nullOnly
	nonNullLo, nonNullLoIncl := split.lo, split.loIncl
	nonNullHi, nonNullHiIncl := split.hi, split.hiIncl
	if includeNonNull && split.bounded {
		includeNull = false
		includeNonNull = !split.noValue
	}
	var boundaryVal *Value
	var boundaryPK []Value
	if pageReq.Boundary != nil {
		b := pageReq.Boundary
		boundaryPK = b.PK
		v := b.OrderVal
		boundaryVal = &v
		if b.OrderVal.Null {
			if !effNullsFirst {
				includeNonNull = false
			}
		} else {
			if effNullsFirst {
				includeNull = false
			}
			if !effDesc {
				if nonNullLo == nil || Compare(v, *nonNullLo) > 0 || Compare(v, *nonNullLo) == 0 && nonNullLoIncl {
					nonNullLo, nonNullLoIncl = &v, true
				}
			} else {
				if nonNullHi == nil || Compare(v, *nonNullHi) < 0 || Compare(v, *nonNullHi) == 0 && nonNullHiIncl {
					nonNullHi, nonNullHiIncl = &v, true
				}
			}
		}
	}
	if nonNullLo != nil && nonNullHi != nil {
		if c := Compare(*nonNullLo, *nonNullHi); c > 0 || c == 0 && (!nonNullLoIncl || !nonNullHiIncl) {
			includeNonNull = false
		}
	}

	nonNull := phase{isNull: false, desc: effDesc, lo: nonNullLo, loIncl: nonNullLoIncl, hi: nonNullHi, hiIncl: nonNullHiIncl}
	var phases []phase
	if effNullsFirst {
		if includeNull {
			phases = append(phases, phase{isNull: true})
		}
		if includeNonNull {
			phases = append(phases, nonNull)
		}
	} else {
		if includeNonNull {
			phases = append(phases, nonNull)
		}
		if includeNull {
			phases = append(phases, phase{isNull: true})
		}
	}

	pkPasses := func(pk []Value) bool {
		if pageReq.Boundary == nil || boundaryPK == nil {
			return true
		}
		c := CompareTuple(pk, boundaryPK)
		if effPKDesc {
			c = -c
		}
		if pageReq.Boundary.Inclusive {
			return c >= 0
		}
		return c > 0
	}

	// Find a row strictly before the start boundary for RolePageBeforeStart.
	var beforeStart *ShadowRow
	if pageReq.Boundary != nil {
		for _, r := range ts.Rows {
			c := compareByOrder(r.Values, pageReq.Boundary.OrderVals, order)
			if (!pageReq.Reverse && c < 0) || (pageReq.Reverse && c > 0) {
				cp := r.Clone()
				beforeStart = &cp
				break
			}
		}
	}

	var emitted []ShadowRow
	var lookaheadRow, cutoffRow, pastStopRow *ShadowRow
	hasMore, cutOff := false, false
	inLookahead := false
	processedUnits := 0
	stopped := false

	for _, ph := range phases {
		if stopped {
			break
		}
		// Group rows in phase by oc.Col value.
		type group struct {
			val  Value
			rows []ShadowRow
		}
		var phaseRows []ShadowRow
		for _, r := range ts.Rows {
			v := r.Values[oc.Col]
			if v.Null != ph.isNull {
				continue
			}
			if !ph.isNull && !withinBounds(v, ph.lo, ph.loIncl, ph.hi, ph.hiIncl) {
				continue
			}
			phaseRows = append(phaseRows, r)
		}
		slices.SortFunc(phaseRows, func(a, b ShadowRow) int {
			if !ph.isNull {
				if c := CompareNullable(a.Values[oc.Col], b.Values[oc.Col], ph.desc, false); c != 0 {
					return c
				}
			}
			c := CompareTuple(ExtractPK(t, a.Values), ExtractPK(t, b.Values))
			if effPKDesc {
				return -c
			}
			return c
		})
		var groups []group
		for _, r := range phaseRows {
			v := r.Values[oc.Col]
			if len(groups) == 0 || !groups[len(groups)-1].val.Equal(v) {
				groups = append(groups, group{val: v, rows: []ShadowRow{r}})
			} else {
				groups[len(groups)-1].rows = append(groups[len(groups)-1].rows, r)
			}
		}

		var occBound *Value
		phaseStopped := false
		for _, g := range groups {
			isBoundVal := boundaryVal != nil && boundaryVal.Equal(g.val)
			if phaseStopped {
				if pastStopRow == nil && len(g.rows) > 0 {
					cp := g.rows[0].Clone()
					pastStopRow = &cp
				}
				continue
			}
			if inLookahead {
				// Lookahead scans chunk and checks whereBM (+ boundary PK if boundaryVal).
				for _, r := range g.rows {
					if whereSet != nil && !whereSet[r.RowID] {
						continue
					}
					if isBoundVal {
						if rec != nil {
							rec.add(ReadSpan{Source: rowSrc, Tenant: ten, Table: t.Name, Kind: SpanRowIDMapPoint, RowID: r.RowID})
						}
						if !pkPasses(ExtractPK(t, r.Values)) {
							continue
						}
					}
					hasMore = true
					cp := r.Clone()
					lookaheadRow = &cp
					vv := g.val
					occBound = &vv
					phaseStopped = true
					stopped = true
					break
				}
				continue
			}

			// Cutoff before starting this group (bitmap_scan.go:562).
			if pageReq.CutoffAfter > 0 && processedUnits >= pageReq.CutoffAfter {
				hasMore = true
				cutOff = true
				if len(g.rows) > 0 {
					cp := g.rows[0].Clone()
					cutoffRow = &cp
				}
				phaseStopped = true
				stopped = true
				continue
			}

			// Collect matching ties in this group.
			var ties []ShadowRow
			for _, r := range g.rows {
				if whereSet != nil && !whereSet[r.RowID] {
					continue
				}
				if isBoundVal && !pkPasses(ExtractPK(t, r.Values)) {
					if rec != nil {
						rec.add(ReadSpan{Source: rowSrc, Tenant: ten, Table: t.Name, Kind: SpanRowIDMapPoint, RowID: r.RowID})
					}
					continue
				}
				ties = append(ties, r)
			}
			if len(ties) == 0 {
				vv := g.val
				occBound = &vv
				processedUnits++
				continue
			}

			for ti, r := range ties {
				if inLookahead {
					vv := g.val
					occBound = &vv
					if rec != nil {
						rec.add(ReadSpan{Source: rowSrc, Tenant: ten, Table: t.Name, Kind: SpanRowIDMapPoint, RowID: r.RowID})
					}
					hasMore = true
					cp := r.Clone()
					lookaheadRow = &cp
					phaseStopped = true
					stopped = true
					break
				}
				if pageReq.CutoffAfter > 0 && processedUnits >= pageReq.CutoffAfter {
					if ti > 0 {
						vv := g.val
						occBound = &vv
					}
					hasMore = true
					cutOff = true
					cp := r.Clone()
					cutoffRow = &cp
					phaseStopped = true
					stopped = true
					break
				}
				vv := g.val
				occBound = &vv
				if rec != nil {
					rec.add(ReadSpan{Source: rowSrc, Tenant: ten, Table: t.Name, Kind: SpanRowIDMapPoint, RowID: r.RowID})
					rec.add(ReadSpan{Source: rowSrc, Tenant: ten, Table: t.Name, Kind: SpanTableRowPoint, PointPK: ExtractPK(t, r.Values)})
				}
				processedUnits++
				if stmt.Where != nil && stmt.Where.Eval(r.Values, nil, dynSets) != TruthTrue {
					continue
				}
				emitted = append(emitted, r.Clone())
				if uint32(len(emitted)) >= pageReq.PageSize {
					inLookahead = true
				}
			}
		}

		// Record exact page-scoped OCC span on OrderIndexID (bitmap_scan.go:841-885).
		if rec != nil {
			if !phaseStopped {
				if ph.isNull {
					rec.add(ReadSpan{Source: orderSrc, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdValue, IndexName: oc.Name, FwdVal: NullVal(t.Columns[oc.Col].Kind)})
				} else {
					rec.add(ReadSpan{Source: orderSrc, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdRange, IndexName: oc.Name, LoFwd: ph.lo, LoFwdIncl: ph.loIncl, HiFwd: ph.hi, HiFwdIncl: ph.hiIncl})
				}
			} else if occBound != nil {
				if ph.isNull {
					rec.add(ReadSpan{Source: orderSrc, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdValue, IndexName: oc.Name, FwdVal: NullVal(t.Columns[oc.Col].Kind)})
				} else if !ph.desc {
					rec.add(ReadSpan{Source: orderSrc, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdRange, IndexName: oc.Name, LoFwd: ph.lo, LoFwdIncl: ph.loIncl, HiFwd: occBound, HiFwdIncl: true})
				} else {
					rec.add(ReadSpan{Source: orderSrc, Tenant: ten, Table: t.Name, Kind: SpanBitmapFwdRange, IndexName: oc.Name, LoFwd: occBound, LoFwdIncl: true, HiFwd: ph.hi, HiFwdIncl: ph.hiIncl})
				}
			}
		}
	}

	if pageReq.Reverse {
		slices.Reverse(emitted)
	}

	makeOrderVals := func(r ShadowRow) []Value {
		vs := make([]Value, len(order))
		for i, k := range order {
			vs[i] = r.Values[k.Col]
		}
		return vs
	}
	makeBound := func(r ShadowRow) *ShadowPageBoundary {
		return &ShadowPageBoundary{
			OrderVals: makeOrderVals(r),
			PK:        ExtractPK(t, r.Values),
			OrderVal:  r.Values[oc.Col],
		}
	}
	trace := &PageTrace{
		Table:           t.Name,
		PlanKind:        PlanBitmap,
		OrderIndexName:  oc.Name,
		OrderCol:        oc.Col,
		OrderDesc:       sk.Desc,
		OrderNullsFirst: sk.NullsFirst,
		PKDesc:          sp.OrderPKDesc,
		KeyOrder:        sp.KeyOrder,
		Reverse:         pageReq.Reverse,
		CutOff:          cutOff,
		HasMore:         hasMore,
		StartBoundary:   pageReq.Boundary,
		BeforeStartRow:  beforeStart,
		WindowRows:      emitted,
		LookaheadRow:    lookaheadRow,
		CutoffRow:       cutoffRow,
		PastStopRow:     pastStopRow,
	}
	if len(emitted) > 0 {
		if !pageReq.Reverse {
			if hasMore {
				trace.NextBoundary = makeBound(emitted[len(emitted)-1])
			}
			if pageReq.Boundary != nil {
				trace.PrevBoundary = makeBound(emitted[0])
			}
		} else {
			if hasMore {
				trace.PrevBoundary = makeBound(emitted[0])
			}
			trace.NextBoundary = makeBound(emitted[len(emitted)-1])
		}
	}

	out := make([][]Value, len(emitted))
	for i, r := range emitted {
		if stmt.Proj == ProjAll {
			out[i] = slices.Clone(r.Values)
		} else {
			p := make([]Value, len(stmt.ProjCols))
			for j, c := range stmt.ProjCols {
				p[j] = r.Values[c]
			}
			out[i] = p
		}
	}
	return StepResult{
		Rows:          out,
		AffectedCount: uint64(len(out)),
		HasMore:       hasMore,
		CutOff:        cutOff,
		Page:          trace,
	}, nil
}

func compareByOrder(row, boundVals []Value, order []SortKey) int {
	for i, k := range order {
		if c := CompareNullable(row[k.Col], boundVals[i], k.Desc, k.NullsFirst); c != 0 {
			return c
		}
	}
	return 0
}

func execUpdate(db *ShadowDB, ten string, ps *PlannedStmt, t *TableDef, rec *readRecorder) (StepResult, []ReadSpan, WriteFootprint, bool, error) {
	stmt := ps.Spec
	matched, err := execNonPaginatedScan(db, ten, ps.MainScan, stmt.Where, nil, nil, 0, rec)
	if err != nil {
		return StepResult{}, nil, WriteFootprint{}, false, err
	}
	var totalWrites WriteFootprint
	var newRows []ShadowRow
	for _, old := range matched {
		nextVals := slices.Clone(old.Values)
		if stmt.IncV {
			nextVals[t.VCol] = IntVal(old.Values[t.VCol].Int + 1)
		}
		for i, col := range stmt.SetCols {
			if i < len(stmt.SetVals) {
				nextVals[col] = stmt.SetVals[i]
			}
		}
		oldPK := ExtractPK(t, old.Values)
		fp, err := db.ApplyMutation(Mutation{
			Kind:      MutUpdateIndexedCol,
			Tenant:    ten,
			Table:     t.Name,
			OldPK:     oldPK,
			NewValues: nextVals,
		})
		if err != nil {
			return StepResult{}, nil, WriteFootprint{}, false, err
		}
		totalWrites.Keys = append(totalWrites.Keys, fp.Keys...)
		// Record non-NULL uniqueCheck reads for any changed UNIQUE entry.
		recordUniqueChecks(t, ten, &old, nextVals, rec)
		// Forward link checks for changed non-NULL REF columns.
		for _, col := range t.RefColumns() {
			nv := nextVals[col]
			if !nv.Null && !nv.Equal(old.Values[col]) {
				target := db.Cluster.Tables[t.Columns[col].RefTarget]
				rec.add(ReadSpan{
					Source: ReadSource{
						Schema:       "public",
						Object:       target.Name,
						KeyType:      "PRIMARY_KEY",
						RangeColumns: []string{target.Columns[target.PK[0]].Name},
					},
					Tenant:  ten,
					Table:   target.Name,
					Kind:    SpanTableRowPoint,
					PointPK: []Value{nv},
				})
			}
		}
		newRows = append(newRows, ShadowRow{RowID: old.RowID, Values: nextVals})
	}
	return StepResult{AffectedCount: uint64(len(newRows))}, rec.reads, totalWrites, len(newRows) > 0, nil
}

func execDelete(db *ShadowDB, ten string, ps *PlannedStmt, t *TableDef, rec *readRecorder) (StepResult, []ReadSpan, WriteFootprint, bool, error) {
	stmt := ps.Spec
	matched, err := execNonPaginatedScan(db, ten, ps.MainScan, stmt.Where, nil, nil, 0, rec)
	if err != nil {
		return StepResult{}, nil, WriteFootprint{}, false, err
	}
	var totalWrites WriteFootprint
	pkSrc := ReadSource{
		Schema:       "public",
		Object:       t.Name,
		KeyType:      "PRIMARY_KEY",
		RangeColumns: pkColNames(t),
	}
	for _, old := range matched {
		oldPK := ExtractPK(t, old.Values)
		fp, err := db.ApplyMutation(Mutation{
			Kind:   MutDelete,
			Tenant: ten,
			Table:  t.Name,
			OldPK:  oldPK,
		})
		if err != nil {
			return StepResult{}, nil, WriteFootprint{}, false, err
		}
		totalWrites.Keys = append(totalWrites.Keys, fp.Keys...)
		if len(t.Incoming) > 0 {
			rec.add(ReadSpan{Source: pkSrc, Tenant: ten, Table: t.Name, Kind: SpanTableRowPoint, PointPK: oldPK})
			recordIncomingNoLinkReads(t, ten, old.Values[t.PK[0]], rec)
		}
	}
	return StepResult{AffectedCount: uint64(len(matched))}, rec.reads, totalWrites, len(matched) > 0, nil
}

func execInsert(db *ShadowDB, ten string, ps *PlannedStmt, t *TableDef, rec *readRecorder) (StepResult, []ReadSpan, WriteFootprint, bool, error) {
	stmt := ps.Spec
	row := slices.Clone(stmt.InsertRow)
	if t.HasTenant {
		row[t.TenantCol] = StrVal(ten)
	}
	pk := ExtractPK(t, row)
	// INSERT reads PK absence via keyOf(t, PrimaryKey).
	rec.add(ReadSpan{
		Source: ReadSource{
			Schema:       "public",
			Object:       t.Name,
			KeyType:      "PRIMARY_KEY",
			RangeColumns: pkColNames(t),
		},
		Tenant:  ten,
		Table:   t.Name,
		Kind:    SpanTableRowPoint,
		PointPK: pk,
	})
	fp, err := db.InsertRow(ten, t.Name, row)
	if err != nil {
		return StepResult{}, nil, WriteFootprint{}, false, err
	}
	// Non-NULL UNIQUE checks (NULL UNIQUE values read NOTHING -> multiple-NULL coexistence!).
	recordUniqueChecks(t, ten, nil, row, rec)
	// Forward REF target checks.
	for _, col := range t.RefColumns() {
		v := row[col]
		if v.Null {
			continue
		}
		target := db.Cluster.Tables[t.Columns[col].RefTarget]
		rec.add(ReadSpan{
			Source: ReadSource{
				Schema:       "public",
				Object:       target.Name,
				KeyType:      "PRIMARY_KEY",
				RangeColumns: []string{target.Columns[target.PK[0]].Name},
			},
			Tenant:  ten,
			Table:   target.Name,
			Kind:    SpanTableRowPoint,
			PointPK: []Value{v},
		})
	}
	return StepResult{AffectedCount: 1}, rec.reads, fp, true, nil
}

func execUpsert(db *ShadowDB, ten string, ps *PlannedStmt, t *TableDef, rec *readRecorder) (StepResult, []ReadSpan, WriteFootprint, bool, error) {
	stmt := ps.Spec
	row := slices.Clone(stmt.InsertRow)
	if t.HasTenant {
		row[t.TenantCol] = StrVal(ten)
	}
	u, ok := t.UniqueByName(stmt.UpsertKey)
	if !ok {
		return StepResult{}, nil, WriteFootprint{}, false, fmt.Errorf("unknown upsert key %q on %s", stmt.UpsertKey, t.Name)
	}
	uVals := ExtractUnique(u, row)
	uSrc := ReadSource{
		Schema:       "public",
		Object:       t.Name,
		KeyType:      "UNIQUE",
		KeyName:      u.Name,
		RangeColumns: uniqueColNames(t, u),
	}
	var matched *ShadowRow
	if !hasAnyNull(uVals) {
		// access.Conflict scans UniqueEntryValuesSpan(u, uVals) under keyOf(t, u).
		rec.add(ReadSpan{
			Source:           uSrc,
			Tenant:           ten,
			Table:            t.Name,
			Kind:             SpanUniqueRange,
			IndexName:        u.Name,
			LoUniq:           &UniqueBound{Vals: slices.Clone(uVals)},
			LoUniqIncl:       true,
			HiUniq:           &UniqueBound{Vals: slices.Clone(uVals)},
			HiUniqIncl:       true,
			ExcludeNullAtCol: -1,
		})
		for i := range db.Table(ten, t.Name).Rows {
			r := &db.Table(ten, t.Name).Rows[i]
			if TuplesEqual(ExtractUnique(u, r.Values), uVals) {
				cp := r.Clone()
				matched = &cp
				break
			}
		}
		if matched != nil {
			// access.Conflict calls tx.Get(keyOf(t, u), matchedRowKey)!
			rec.add(ReadSpan{
				Source:  uSrc,
				Tenant:  ten,
				Table:   t.Name,
				Kind:    SpanTableRowPoint,
				PointPK: ExtractPK(t, matched.Values),
			})
		}
	}
	if matched == nil {
		// Insert path.
		return execInsert(db, ten, ps, t, rec)
	}
	// DO UPDATE path.
	nextVals := slices.Clone(matched.Values)
	if stmt.IncV {
		nextVals[t.VCol] = IntVal(row[t.VCol].Int + 1)
	}
	for i, col := range stmt.SetCols {
		if i < len(stmt.SetVals) {
			nextVals[col] = stmt.SetVals[i]
		}
	}
	oldPK := ExtractPK(t, matched.Values)
	fp, err := db.ApplyMutation(Mutation{
		Kind:      MutUpdateUnindexed,
		Tenant:    ten,
		Table:     t.Name,
		OldPK:     oldPK,
		NewValues: nextVals,
	})
	if err != nil {
		return StepResult{}, nil, WriteFootprint{}, false, err
	}
	recordUniqueChecks(t, ten, matched, nextVals, rec)
	return StepResult{AffectedCount: 1}, rec.reads, fp, true, nil
}

func recordUniqueChecks(t *TableDef, ten string, old *ShadowRow, nextVals []Value, rec *readRecorder) {
	for _, u := range t.Uniques {
		nVals := ExtractUnique(u, nextVals)
		if hasAnyNull(nVals) {
			continue
		}
		if old != nil && TuplesEqual(ExtractUnique(u, old.Values), nVals) {
			continue
		}
		rec.add(ReadSpan{
			Source: ReadSource{
				Schema:       "public",
				Object:       t.Name,
				KeyType:      "UNIQUE",
				KeyName:      u.Name,
				RangeColumns: uniqueColNames(t, u),
			},
			Tenant:           ten,
			Table:            t.Name,
			Kind:             SpanUniqueRange,
			IndexName:        u.Name,
			LoUniq:           &UniqueBound{Vals: slices.Clone(nVals)},
			LoUniqIncl:       true,
			HiUniq:           &UniqueBound{Vals: slices.Clone(nVals)},
			HiUniqIncl:       true,
			ExcludeNullAtCol: -1,
		})
	}
}

func recordIncomingNoLinkReads(t *TableDef, ten string, removedKeyVal Value, rec *readRecorder) {
	for _, in := range t.Incoming {
		if in.KeyLeads {
			rec.add(ReadSpan{
				Source: ReadSource{
					Schema:       "public",
					Object:       in.Table,
					KeyType:      "PRIMARY_KEY",
					RangeColumns: []string{in.ColName},
				},
				Tenant: ten,
				Table:  in.Table,
				Kind:   SpanTableRowRange,
				LoPK:   []Value{removedKeyVal},
				LoIncl: true,
				HiPK:   []Value{removedKeyVal},
				HiIncl: true,
			})
		} else {
			rec.add(ReadSpan{
				Source: ReadSource{
					Schema:       "public",
					Object:       in.Table,
					KeyType:      "INDEX",
					KeyName:      in.ColName,
					RangeColumns: []string{in.ColName},
				},
				Tenant:    ten,
				Table:     in.Table,
				Kind:      SpanBitmapFwdValue,
				IndexName: in.ColName,
				FwdVal:    removedKeyVal,
			})
		}
	}
}

func pkColNames(t *TableDef) []string {
	out := make([]string, len(t.PK))
	for i, c := range t.PK {
		out[i] = t.Columns[c].Name
	}
	return out
}

func uniqueColNames(t *TableDef, u UniqueDef) []string {
	out := make([]string, len(u.Columns))
	for i, c := range u.Columns {
		out[i] = t.Columns[c].Name
	}
	return out
}

// orderSplit is the part of the predicate of a page in the order of an
// index that narrows the walk of the index: the bounds of its non-NULL
// values, NULL alone, or no NULL, and the other conjuncts, which filter the
// rows of the walk.
type orderSplit struct {
	bounded        bool
	lo, hi         *Value
	loIncl, hiIncl bool
	noValue        bool
	nullOnly       bool
	excludeNull    bool
	empty          bool
	rem            *BMNode
}

// splitShadowOrderWhere separates the conjuncts of the top-level AND of
// where on the index oc that narrow its walk: '=', IS NOT DISTINCT FROM,
// a range, and IS NULL. The other conjuncts stay in rem. empty is true when
// no row can meet them.
func splitShadowOrderWhere(where *BMNode, oc IndexDef) orderSplit {
	var out orderSplit
	if where == nil {
		return out
	}
	conjuncts := []*BMNode{where}
	if where.Kind == ExprAnd {
		conjuncts = where.Children
	}
	var rem []*BMNode
	var bounds []RangeBound
	bound := func(v Value, lower bool) {
		bounds = append(bounds, RangeBound{Op: fixedOp(v.SQL(), v), Lower: lower, Inclusive: true})
	}
	for _, ch := range conjuncts {
		onOrder := !ch.IsPK && ch.Unique == nil && ch.Index.Name == oc.Name && (ch.Kind != ExprNotDistinct || ch.Keyed)
		if !onOrder {
			rem = append(rem, ch)
			continue
		}
		//exhaustive:ignore
		switch ch.Kind {
		case ExprEq:
			v := ch.Leaf.Op.Eval(nil)
			if v.Null {
				return orderSplit{empty: true}
			}
			bound(v, true)
			bound(v, false)
			out.excludeNull = true
		case ExprNotDistinct:
			v := ch.Leaf.Op.Eval(nil)
			if v.Null {
				out.nullOnly = true
				continue
			}
			bound(v, true)
			bound(v, false)
			out.excludeNull = true
		case ExprRange, ExprBetween:
			bs := ch.MergedBounds
			if bs == nil {
				bs = ch.Leaf.Bounds
			}
			for _, b := range bs {
				v := b.Op.Eval(nil)
				if v.Null {
					return orderSplit{empty: true}
				}
				bounds = append(bounds, RangeBound{Op: fixedOp(v.SQL(), v), Lower: b.Lower, Inclusive: b.Inclusive})
			}
			out.excludeNull = true
		case ExprIsNull:
			out.nullOnly = true
		default:
			rem = append(rem, ch)
		}
	}
	if out.nullOnly && out.excludeNull {
		return orderSplit{empty: true}
	}
	switch len(rem) {
	case 0:
	case 1:
		out.rem = rem[0]
	default:
		out.rem = &BMNode{Kind: ExprAnd, Children: rem}
	}
	out.bounded = len(bounds) > 0
	out.loIncl, out.hiIncl = true, true
	for _, b := range bounds {
		v := b.Op.Eval(nil)
		nb, nIncl, ok, past := NormalizeDecimalBound(v, !b.Lower, b.Inclusive)
		if past {
			out.noValue = true
			continue
		}
		if !ok {
			continue
		}
		if b.Lower {
			if out.lo == nil || Compare(nb, *out.lo) > 0 || Compare(nb, *out.lo) == 0 && !nIncl {
				out.lo, out.loIncl = &nb, nIncl
			}
		} else if out.hi == nil || Compare(nb, *out.hi) < 0 || Compare(nb, *out.hi) == 0 && !nIncl {
			out.hi, out.hiIncl = &nb, nIncl
		}
	}
	if out.lo != nil && out.hi != nil {
		if c := Compare(*out.lo, *out.hi); c > 0 || c == 0 && (!out.loIncl || !out.hiIncl) {
			out.noValue = true
		}
	}
	return out
}

// withinBounds reports whether v is after lo and before hi, each of which is
// in the range when its Incl is true. A nil bound bounds nothing.
func withinBounds(v Value, lo *Value, loIncl bool, hi *Value, hiIncl bool) bool {
	if lo != nil {
		if c := Compare(v, *lo); c < 0 || c == 0 && !loIncl {
			return false
		}
	}
	if hi != nil {
		if c := Compare(v, *hi); c > 0 || c == 0 && !hiIncl {
			return false
		}
	}
	return true
}
