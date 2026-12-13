package rangegen

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
)

// Scenario is a self-contained test case for the EXPLAIN <-> Read-Set <-> OCC
// duality: 0..2 preliminary uncommitted OverlaySteps in Tx A, followed by the
// Target statement (with optional pagination mode), and a list of synthesized
// BoundaryProbes for Tx B.
type Scenario struct {
	Name         string
	Tenant       string
	OverlaySteps []PlannedStmt
	Target       PlannedStmt
	PageMode     PageMode
	PageSize     uint32
	IsReadOnly   bool // true when Target is SELECT and len(OverlaySteps)==0 (write-anchor needed for OCC commit)
	// For PageForwardFollow / PageReversePrev: PrimePages is the number of
	// forward pages to advance on the same snapshot/state before running Target
	// (1 for ForwardFollow -> page 2; 2 for ReversePrev -> prev from page 2).
	PrimePages int
}

// AllSteps returns OverlaySteps followed by Target.
func (sc *Scenario) AllSteps() []PlannedStmt {
	out := make([]PlannedStmt, 0, len(sc.OverlaySteps)+1)
	out = append(out, sc.OverlaySteps...)
	out = append(out, sc.Target)
	return out
}

// BoundaryProbe is one targeted concurrent Tx B mutation synthesized for a
// Scenario, tagged with its BoundaryRole.
type BoundaryProbe struct {
	Role     BoundaryRole
	Desc     string
	Mutation Mutation
}

// Suite builds the deterministic comprehensive suite of Scenarios covering all
// 8 ProjModes, all 5 PageModes, all 7 MutationKinds, uncommitted OverlaySteps,
// REF multi-hop & terminal .id, checkNoLink (REF + PK-leading), UNIQUE
// multi-NULL / collision / ON CONFLICT, and randomized multi-index predicates.
func BuildSuite(cluster *Cluster, db *ShadowDB, r *rand.Rand, randomCount int) []Scenario {
	ten := cluster.TargetTenant()
	pTbl := cluster.Tables["p"]
	cRefTbl := cluster.Tables["c_ref"]
	cLeadTbl := cluster.Tables["c_lead"]

	pRows := db.Table(ten, "p").Rows
	cRefRows := db.Table(ten, "c_ref").Rows

	// Pick representative existing non-null values from seeded rows on p and c_ref.
	// Row id=40 (pRows[5]) has zero incoming dependents so PK-move probes always
	// succeed on it across all covering projection modes.
	pxVal := pRows[5].Values[pTbl.ColPos("x")]   // row id=40 (no dependents)
	pu1Val := pRows[2].Values[pTbl.ColPos("u1")] // row id=10 (always non-null u1)

	makeSel := func(name string, s *StmtSpec, overlays ...*StmtSpec) Scenario {
		if s.SQL == "" {
			s.SQL = RenderSelectSQL(cluster, s)
		}
		var ovs []PlannedStmt
		for _, o := range overlays {
			ovs = append(ovs, *PlanStmt(cluster, o))
		}
		isReadOnly := s.Kind == StmtSelect || s.Kind == StmtSelectCorrSub
		for _, o := range ovs {
			if o.Spec.Kind != StmtSelect && o.Spec.Kind != StmtSelectCorrSub {
				isReadOnly = false
			}
		}
		return Scenario{
			Name:         name,
			Tenant:       ten,
			OverlaySteps: ovs,
			Target:       *PlanStmt(cluster, s),
			PageMode:     s.PageMode,
			PageSize:     s.PageSize,
			IsReadOnly:   isReadOnly,
		}
	}

	var suite []Scenario

	// --- 1. Covering scan projection modes (all 8 ProjModes) ---
	xCol := pTbl.ColPos("x")
	yCol := pTbl.ColPos("y")
	zCol := pTbl.ColPos("z")
	u1Col := pTbl.ColPos("u1")
	idCol := pTbl.ColPos("id")
	vCol := pTbl.ColPos("v")

	eqX := &Expr{Kind: ExprEq, Col: xCol, Op: fixedOp(pxVal.SQL(), pxVal), SQL: "x = " + pxVal.SQL()}
	geX := &Expr{Kind: ExprRange, Col: xCol, Bounds: []RangeBound{{Op: fixedOp(pxVal.SQL(), pxVal), Lower: true, Inclusive: true}}, SQL: "x >= " + pxVal.SQL()}
	geU1 := &Expr{Kind: ExprRange, Col: u1Col, Bounds: []RangeBound{{Op: fixedOp(pu1Val.SQL(), pu1Val), Lower: true, Inclusive: true}}, SQL: "u1 >= " + pu1Val.SQL()}

	// ProjMode 1: SELECT * (non-covering bitmap scan).
	suite = append(suite, makeSel("proj_all_bitmap", &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjAll, Where: eqX,
	}))

	// ProjMode 2: count(*) (bitmap covering, c.pk == false).
	suite = append(suite, makeSel("proj_count_bitmap", &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjCount, Where: eqX,
	}))

	// ProjMode 3: fixedColumns + tenant (bitmap covering, c.pk == false, zero 0x01 / row_id_map).
	fixedCols := []int{xCol}
	if pTbl.HasTenant {
		fixedCols = []int{xCol, pTbl.TenantCol}
	}
	suite = append(suite, makeSel("proj_fixed_tenant", &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjFixedAndTenant, ProjCols: fixedCols, Where: eqX,
	}))

	// ProjMode 4: PK-only (bitmap covering, c.pk == true -> reads row_id_map, catches PK-move!).
	suite = append(suite, makeSel("proj_pk_only", &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjPKOnly, ProjCols: []int{idCol}, Where: eqX,
	}))

	// ProjMode 5a: Covered 0x01 reverse (SELECT y WHERE x = v -> c.pk == false, reads 0x01(y), NO table_row, NO row_id_map).
	suite = append(suite, makeSel("proj_covered_reverse", &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjCoveredReverseOrUnique, ProjCols: []int{yCol}, Where: eqX,
	}))

	// ProjMode 5b: Covered UNIQUE scan (SELECT id, u1 WHERE u1 >= v -> entryCover, NO table_row).
	suite = append(suite, makeSel("proj_covered_unique", &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjCoveredReverseOrUnique, ProjCols: []int{idCol, u1Col}, Where: geU1,
	}))

	// ProjMode 5c: Covered Priority 3b ORDER BY-only (SELECT x ORDER BY x -> c.pk == false, byRowID).
	suite = append(suite, makeSel("proj_covered_order_only", &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjCoveredReverseOrUnique, ProjCols: []int{xCol},
		OrderBy: []SortKey{{Col: xCol}},
	}))

	// ProjMode 6: GROUP BY barrier keeping cover despite ORDER BY count(*) DESC!
	suite = append(suite, makeSel("proj_groupby_barrier", &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjGroupByBarrier, GroupCol: xCol, Where: geX,
		OrderBy: []SortKey{{Col: -1, Desc: true}, {Col: xCol}},
	}))

	// ProjMode 7a: 1-hop REF path (SELECT c.k0, c.parent.v FROM c_ref AS c WHERE c.x >= ...).
	cxVal := cRefRows[1].Values[cRefTbl.ColPos("x")]
	cGeX := &Expr{Kind: ExprRange, Col: cRefTbl.ColPos("x"), Bounds: []RangeBound{{Op: fixedOp(cxVal.SQL(), cxVal), Lower: true, Inclusive: true}}, SQL: "c.x >= " + cxVal.SQL()}
	suite = append(suite, makeSel("proj_ref_1hop", &StmtSpec{
		Kind: StmtSelect, Table: "c_ref", Alias: "c", Proj: ProjRefMultiHop,
		ProjCols: []int{cRefTbl.ColPos("k0")},
		Paths:    []PathChain{{StartCol: cRefTbl.ColPos("parent"), Hops: []string{"parent"}, FinalCol: "v"}},
		Where:    cGeX,
	}))

	// ProjMode 7b: 2-hop REF path (SELECT c.k0, c.parent.mgr.v FROM c_ref AS c WHERE c.parent = 20).
	cParentEq20 := &Expr{Kind: ExprEq, Col: cRefTbl.ColPos("parent"), Op: fixedOp("20", IntVal(20)), SQL: "c.parent = 20"}
	suite = append(suite, makeSel("proj_ref_2hop", &StmtSpec{
		Kind: StmtSelect, Table: "c_ref", Alias: "c", Proj: ProjRefMultiHop,
		ProjCols: []int{cRefTbl.ColPos("k0")},
		Paths:    []PathChain{{StartCol: cRefTbl.ColPos("parent"), Hops: []string{"parent", "mgr"}, FinalCol: "v"}},
		Where:    cParentEq20,
	}))

	// ProjMode 7c: NULL REF row path (WHERE c.parent IS NULL -> path never followed!).
	cParentNull := &Expr{Kind: ExprIsNull, Col: cRefTbl.ColPos("parent"), SQL: "c.parent IS NULL"}
	suite = append(suite, makeSel("proj_ref_null", &StmtSpec{
		Kind: StmtSelect, Table: "c_ref", Alias: "c", Proj: ProjRefMultiHop,
		ProjCols: []int{cRefTbl.ColPos("k0")},
		Paths:    []PathChain{{StartCol: cRefTbl.ColPos("parent"), Hops: []string{"parent"}, FinalCol: "v"}},
		Where:    cParentNull,
	}))

	// ProjMode 8a: Terminal single-col PK elision (SELECT c.k0, c.parent.id -> NO path read!).
	suite = append(suite, makeSel("proj_ref_terminal_id", &StmtSpec{
		Kind: StmtSelect, Table: "c_ref", Alias: "c", Proj: ProjRefTerminalPK,
		ProjCols: []int{cRefTbl.ColPos("k0")},
		Paths:    []PathChain{{StartCol: cRefTbl.ColPos("parent"), Hops: []string{"parent"}, FinalCol: "id"}},
		Where:    cParentEq20,
	}))

	// ProjMode 8b: 2-hop with terminal .id elision (c.parent.mgr.id -> 1 hop c.parent, NO 2nd hop!).
	suite = append(suite, makeSel("proj_ref_2hop_terminal_id", &StmtSpec{
		Kind: StmtSelect, Table: "c_ref", Alias: "c", Proj: ProjRefTerminalPK,
		ProjCols: []int{cRefTbl.ColPos("k0")},
		Paths:    []PathChain{{StartCol: cRefTbl.ColPos("parent"), Hops: []string{"parent", "mgr"}, FinalCol: "id"}},
		Where:    cParentEq20,
	}))

	// --- 2. All 5 Pagination Modes across PK, UNIQUE, Bitmap-OrderBy, Bitmap-OrderByPK, and Heap ---
	// 2a. PK ForwardFirst / ForwardFollow / ReversePrev / ByteCutoff.
	for _, pm := range []struct {
		name  string
		mode  PageMode
		prime int
	}{
		{"page_pk_fwd_first", PageForwardFirst, 0},
		{"page_pk_fwd_follow", PageForwardFollow, 1},
		{"page_pk_rev_prev", PageReversePrev, 2},
		{"page_pk_byte_cutoff", PageByteCutoff, 0},
	} {
		sc := makeSel(pm.name, &StmtSpec{
			Kind: StmtSelect, Table: "p", Proj: ProjPKOnly, ProjCols: []int{idCol, vCol},
			OrderBy: []SortKey{{Col: idCol}}, PageMode: pm.mode, PageSize: 2,
		})
		sc.PrimePages = pm.prime
		suite = append(suite, sc)
	}

	// 2b. UNIQUE ForwardFirst / ForwardFollow / ReversePrev / ByteCutoff (including UNIQUE lookahead non-key update!).
	u1NotNull := &Expr{Kind: ExprRange, Col: u1Col, Bounds: []RangeBound{{Op: fixedOp(SeedDomains[pTbl.Columns[u1Col].Kind][0].SQL(), SeedDomains[pTbl.Columns[u1Col].Kind][0]), Lower: true, Inclusive: true}}, SQL: "u1 >= " + SeedDomains[pTbl.Columns[u1Col].Kind][0].SQL()}
	for _, pm := range []struct {
		name  string
		mode  PageMode
		prime int
	}{
		{"page_uniq_fwd_first", PageForwardFirst, 0},
		{"page_uniq_fwd_follow", PageForwardFollow, 1},
		{"page_uniq_rev_prev", PageReversePrev, 2},
		{"page_uniq_byte_cutoff", PageByteCutoff, 0},
	} {
		sc := makeSel(pm.name, &StmtSpec{
			Kind: StmtSelect, Table: "p", Proj: ProjPKOnly, ProjCols: []int{idCol, u1Col, vCol},
			Where: u1NotNull, OrderBy: []SortKey{{Col: u1Col}}, PageMode: pm.mode, PageSize: 2,
		})
		sc.PrimePages = pm.prime
		suite = append(suite, sc)
	}

	// 2c. Bitmap OrderBy ForwardFirst / ForwardFollow / ByteCutoff.
	for _, pm := range []struct {
		name  string
		mode  PageMode
		prime int
	}{
		{"page_bm_fwd_first", PageForwardFirst, 0},
		{"page_bm_fwd_follow", PageForwardFollow, 1},
		{"page_bm_byte_cutoff", PageByteCutoff, 0},
	} {
		sc := makeSel(pm.name, &StmtSpec{
			Kind: StmtSelect, Table: "p", Proj: ProjPKOnly, ProjCols: []int{idCol, zCol, vCol},
			OrderBy: []SortKey{{Col: zCol}}, PageMode: pm.mode, PageSize: 2,
		})
		sc.PrimePages = pm.prime
		suite = append(suite, sc)
	}

	// 2d. Bitmap + OrderByPK ForwardFirst (WHERE x >= ... ORDER BY id).
	suite = append(suite, makeSel("page_bm_order_pk", &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjPKOnly, ProjCols: []int{idCol, xCol, vCol},
		Where: geX, OrderBy: []SortKey{{Col: idCol}}, PageMode: PageForwardFirst, PageSize: 2,
	}))

	// 2e. Non-Key-Order Heap Pagination (ORDER BY v -> scans entire table!).
	suite = append(suite, makeSel("page_heap_nonkey", &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjPKOnly, ProjCols: []int{idCol, vCol},
		OrderBy: []SortKey{{Col: vCol}}, PageMode: PageNonKeyOrderHeap, PageSize: 2,
	}))

	// --- 3. checkNoLink (DELETE & PK-move on parent p row 50 which has 0 dependents) ---
	eq50 := &Expr{Kind: ExprEq, Col: idCol, Op: fixedOp("50", IntVal(50)), SQL: "id = 50"}
	suite = append(suite, makeSel("check_nolink_delete_p50", &StmtSpec{
		Kind: StmtDelete, Table: "p", Where: eq50,
		SQL: "DELETE FROM p WHERE id = 50",
	}))
	suite = append(suite, makeSel("check_nolink_pkmove_p50", &StmtSpec{
		Kind: StmtUpdate, Table: "p", Where: eq50,
		SetCols: []int{idCol}, SetVals: []Value{IntVal(55)},
		SQL: "UPDATE p SET id = 55 WHERE id = 50",
	}))

	// --- 4. UNIQUE multiple-NULL coexistence, non-NULL collision, and ON CONFLICT (u1) DO UPDATE ---
	nullInsRow := makeFreshPRow(pTbl, ten, 60, NullVal(pTbl.Columns[u1Col].Kind), NullVal(pTbl.Columns[pTbl.ColPos("u2")].Kind))
	suite = append(suite, makeSel("unique_multi_null_insert", &StmtSpec{
		Kind: StmtInsert, Table: "p", InsertRow: nullInsRow,
		SQL: pTbl.InsertSQL(nullInsRow),
	}))

	freshU1 := OutOfDomainValue(pTbl.Columns[u1Col].Kind, 1)
	nonNullInsRow := makeFreshPRow(pTbl, ten, 62, freshU1, NullVal(pTbl.Columns[pTbl.ColPos("u2")].Kind))
	suite = append(suite, makeSel("unique_nonnull_insert", &StmtSpec{
		Kind: StmtInsert, Table: "p", InsertRow: nonNullInsRow,
		SQL: pTbl.InsertSQL(nonNullInsRow),
	}))

	// ON CONFLICT (u1) DO UPDATE matching existing row id=10 (which has u1 = pu1Val).
	upsertRow := makeFreshPRow(pTbl, ten, 64, pu1Val, NullVal(pTbl.Columns[pTbl.ColPos("u2")].Kind))
	upsertRow[vCol] = IntVal(77)
	suite = append(suite, makeSel("upsert_on_conflict_u1", &StmtSpec{
		Kind: StmtUpsert, Table: "p", InsertRow: upsertRow, UpsertKey: "u1_single", IncV: true,
		SQL: pTbl.InsertSQL(upsertRow) + " ON CONFLICT (u1) DO UPDATE SET v = excluded.v + 1",
	}))

	// --- 5. Uncommitted OverlaySteps in Tx A ---
	// 5a. Overlay empties a 0x00 bitmap chunk (UPDATE sole row with x = uniqueX to another value),
	// followed by a 0-row SELECT count(*) WHERE x = uniqueX -> phantom guard!
	// Find a value of x held by only 1 row on p (row 50's x value, or pick a fresh x=OutOfDomainValue).
	ovUniqueX := OutOfDomainValue(pTbl.Columns[xCol].Kind, 4)
	ovRow50 := pRows[len(pRows)-1] // id = 50
	ovStep0 := &StmtSpec{
		Kind: StmtUpdate, Table: "p",
		Where:   &Expr{Kind: ExprEq, Col: idCol, Op: fixedOp("50", IntVal(50)), SQL: "id = 50"},
		SetCols: []int{xCol}, SetVals: []Value{ovUniqueX},
		SQL: "UPDATE p SET x = " + ovUniqueX.SQL() + " WHERE id = 50",
	}
	ovStep1 := &StmtSpec{
		Kind: StmtDelete, Table: "p",
		Where: &Expr{Kind: ExprEq, Col: idCol, Op: fixedOp("50", IntVal(50)), SQL: "id = 50"},
		SQL:   "DELETE FROM p WHERE id = 50",
	}
	_ = ovRow50
	suite = append(suite, makeSel("overlay_empty_chunk_phantom", &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjCount,
		Where: &Expr{Kind: ExprEq, Col: xCol, Op: fixedOp(ovUniqueX.SQL(), ovUniqueX), SQL: "x = " + ovUniqueX.SQL()},
	}, ovStep0, ovStep1))

	// 5b. Overlay leading insert clips page lookahead on PageForwardFirst!
	leadInsRow := makeFreshPRow(pTbl, ten, -15, NullVal(pTbl.Columns[u1Col].Kind), NullVal(pTbl.Columns[pTbl.ColPos("u2")].Kind))
	leadOv := &StmtSpec{
		Kind: StmtInsert, Table: "p", InsertRow: leadInsRow,
		SQL: pTbl.InsertSQL(leadInsRow),
	}
	suite = append(suite, makeSel("overlay_leading_insert_page", &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjPKOnly, ProjCols: []int{idCol, vCol},
		OrderBy: []SortKey{{Col: idCol}}, PageMode: PageForwardFirst, PageSize: 2,
	}, leadOv))

	// 5c. Multi-step minimum StepIndex conflict attribution (Step 0 reads PK=40, Step 1 reads INDEX x=pxVal).
	step0Read := &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjPKOnly, ProjCols: []int{idCol, vCol},
		Where: &Expr{Kind: ExprEq, Col: idCol, Op: fixedOp("40", IntVal(40)), SQL: "id = 40"},
	}
	step0Read.SQL = RenderSelectSQL(cluster, step0Read)
	suite = append(suite, makeSel("overlay_min_step_attr", &StmtSpec{
		Kind: StmtSelect, Table: "p", Proj: ProjAll, Where: eqX,
	}, step0Read))

	// --- 6. PK-leading child c_lead scan & composite PK c_ref scans ---
	cLeadParentEq := &Expr{Kind: ExprEq, Col: cLeadTbl.ColPos("parent"), Op: fixedOp("10", IntVal(10)), SQL: "parent = 10"}
	suite = append(suite, makeSel("clead_pk_prefix", &StmtSpec{
		Kind: StmtSelect, Table: "c_lead", Proj: ProjAll, Where: cLeadParentEq,
	}))

	// --- 7. Randomized multi-index statements (AND/OR/NOT, Array, IN-subquery, Correlated subquery, DML) ---
	for i := range randomCount {
		suite = append(suite, generateRandomScenario(cluster, db, r, i))
	}

	return suite
}

func makeFreshPRow(pTbl *TableDef, ten string, id int64, u1, u2 Value) []Value {
	row := make([]Value, len(pTbl.Columns))
	if pTbl.HasTenant {
		row[pTbl.TenantCol] = StrVal(ten)
	}
	row[pTbl.ColPos("id")] = IntVal(id)
	row[pTbl.ColPos("mgr")] = NullVal(Int64)
	row[pTbl.ColPos("x")] = NullVal(pTbl.Columns[pTbl.ColPos("x")].Kind)
	row[pTbl.ColPos("y")] = NullVal(pTbl.Columns[pTbl.ColPos("y")].Kind)
	row[pTbl.ColPos("z")] = NullVal(pTbl.Columns[pTbl.ColPos("z")].Kind)
	row[pTbl.ColPos("u1")] = u1
	row[pTbl.ColPos("u2")] = u2
	row[pTbl.ColPos("tags")] = ArrVal()
	row[pTbl.ColPos("v")] = IntVal(1)
	row[pTbl.ColPos("pad")] = StrVal("fresh")
	return row
}

// generateRandomScenario generates a randomized multi-index statement across p,
// c_ref, and c_lead (covering AND, OR, NOT, Array has/has_any/has_all,
// uncorrelated IN (SELECT ...), correlated subqueries, ORDER BY, LIMIT, UPDATE,
// DELETE, covering projections, and optional overlay step).
func generateRandomScenario(cluster *Cluster, db *ShadowDB, r *rand.Rand, idx int) Scenario {
	ten := cluster.TargetTenant()
	tables := []string{"p", "c_ref", "c_lead"}
	tName := tables[r.IntN(len(tables))]
	t := cluster.Tables[tName]

	var stmt *StmtSpec
	switch r.IntN(7) {
	case 0, 1, 2, 3:
		// Single-table SELECT / UPDATE / DELETE with rich boolean/array/index WHERE.
		stmt = &StmtSpec{Table: tName}
		if r.IntN(8) > 0 {
			stmt.Where = genWhere(cluster, t, "", stmt, r, nil)
		}
		switch r.IntN(6) {
		case 0:
			stmt.Kind = StmtUpdate
			stmt.IncV = true
			stmt.SQL = "UPDATE " + tName + " SET v = v + 1"
			if stmt.Where != nil {
				stmt.SQL += " WHERE " + stmt.Where.SQL
			}
		case 1:
			// Delete only on c_ref or c_lead so random deletes don't violate p's dependents.
			if tName == "p" {
				tName = "c_ref"
				t = cluster.Tables[tName]
				stmt = &StmtSpec{Table: tName}
				if r.IntN(4) > 0 {
					stmt.Where = genWhere(cluster, t, "", stmt, r, nil)
				}
			}
			stmt.Kind = StmtDelete
			stmt.SQL = "DELETE FROM " + tName
			if stmt.Where != nil {
				stmt.SQL += " WHERE " + stmt.Where.SQL
			}
		default:
			stmt.Kind = StmtSelect
			switch r.IntN(5) {
			case 0:
				stmt.Proj = ProjCount
			case 1:
				stmt.Proj = ProjPKOnly
				stmt.ProjCols = slices.Clone(t.PK)
			case 2:
				stmt.Proj = ProjCoveredReverseOrUnique
				stmt.ProjCols = []int{t.ExtraScalars[0]}
			default:
				stmt.Proj = ProjAll
			}
			// Optional ORDER BY on PK or indexed scalar column.
			switch r.IntN(4) {
			case 0:
				ordCol := t.ExtraScalars[r.IntN(len(t.ExtraScalars))]
				desc := r.IntN(2) == 0
				nf := desc
				explicitNF := r.IntN(2) == 0
				if explicitNF {
					nf = r.IntN(2) == 0
				}
				stmt.OrderBy = []SortKey{{Col: ordCol, Desc: desc, NullsFirst: nf, ExplicitNF: explicitNF}}
			case 1:
				if t.Columns[t.PK[0]].RefTarget == "" {
					stmt.OrderBy = []SortKey{{Col: t.PK[0]}}
				}
			}
			if stmt.Where != nil && stmt.Proj != ProjCount && r.IntN(3) == 0 {
				stmt.Limit = 1 + r.IntN(2)
			}
			stmt.SQL = RenderSelectSQL(cluster, stmt)
		}

	case 4:
		// Uncorrelated col IN (SELECT ...) dynamic bitmap narrowing on p or c_ref.
		aName := "p"
		if r.IntN(2) == 0 {
			aName = "c_ref"
		}
		aTbl := cluster.Tables[aName]
		bName := "p"
		if r.IntN(2) == 0 {
			bName = "c_ref"
		}
		bTbl := cluster.Tables[bName]
		// Find matching scalar column kind pair between aTbl indexed scalar and bTbl.
		aCol, bCol := -1, -1
		for _, ac := range aTbl.ExtraScalars {
			for bc, col := range bTbl.Columns {
				if col.IsTenant || col.Kind == StringArray || col.RefTarget != "" {
					continue
				}
				if aTbl.Columns[ac].Kind == col.Kind && aTbl.Columns[ac].NominalType == col.NominalType {
					aCol, bCol = ac, bc
					break
				}
			}
			if aCol >= 0 {
				break
			}
		}
		if aCol < 0 {
			aTbl, bTbl = cluster.Tables["p"], cluster.Tables["p"]
			aName, bName = "p", "p"
			aCol, bCol = aTbl.ColPos("x"), bTbl.ColPos("x")
		}
		stmt = &StmtSpec{Kind: StmtSelect, Table: aName, Alias: "a", Proj: ProjAll}
		subWhere := genWhere(cluster, bTbl, "b", stmt, r, nil)
		inSQL := "a." + aTbl.Columns[aCol].Name + " IN (SELECT b." + bTbl.Columns[bCol].Name + " FROM " + bName + " AS b WHERE " + subWhere.SQL + ")"
		inExpr := &Expr{
			Kind: ExprInQuery,
			Col:  aCol,
			InQuery: &InQuerySpec{
				SubTable: bName,
				SubAlias: "b",
				SubCol:   bCol,
				SubWhere: subWhere,
			},
			SQL: inSQL,
		}
		if r.IntN(3) == 0 {
			inExpr = &Expr{Kind: ExprNot, Children: []*Expr{inExpr}, SQL: "NOT (" + inSQL + ")"}
		}
		if aTbl.TagsCol >= 0 && r.IntN(2) == 0 {
			arrExpr := genArrayLeaf(aTbl, "a", stmt, r)
			inExpr = &Expr{Kind: ExprAnd, Children: []*Expr{inExpr, arrExpr}, SQL: inExpr.SQL + " AND " + arrExpr.SQL}
		}
		stmt.Where = inExpr
		stmt.SQL = RenderSelectSQL(cluster, stmt)

	case 5:
		// Correlated subquery SELECT * FROM a AS a WHERE <outer> AND (SELECT count(*) FROM b AS b WHERE <sub>) >= 0.
		aTbl := cluster.Tables["p"]
		bTbl := cluster.Tables["c_ref"]
		if r.IntN(2) == 0 {
			aTbl, bTbl = bTbl, aTbl
		}
		stmt = &StmtSpec{
			Kind:     StmtSelectCorrSub,
			Table:    aTbl.Name,
			Alias:    "a",
			Proj:     ProjAll,
			SubTable: bTbl.Name,
			SubAlias: "b",
		}
		stmt.Where = genWhere(cluster, aTbl, "a", stmt, r, nil)
		stmt.SubWhere = genWhere(cluster, bTbl, "b", stmt, r, aTbl)
		stmt.SQL = RenderSelectSQL(cluster, stmt)

	default:
		// Array(STRING) bitmap predicate with AND / OR / NOT.
		aName := "p"
		if r.IntN(2) == 0 {
			aName = "c_ref"
		}
		aTbl := cluster.Tables[aName]
		stmt = &StmtSpec{Kind: StmtSelect, Table: aName, Proj: ProjPKOnly, ProjCols: slices.Clone(aTbl.PK)}
		arr := genArrayLeaf(aTbl, "", stmt, r)
		if r.IntN(3) == 0 {
			arr = &Expr{Kind: ExprNot, Children: []*Expr{arr}, SQL: "NOT (" + arr.SQL + ")"}
		}
		if r.IntN(2) == 0 {
			other := genScalarLeaf(aTbl, "", stmt, r, nil)
			if r.IntN(2) == 0 {
				arr = &Expr{Kind: ExprAnd, Children: []*Expr{arr, other}, SQL: "(" + arr.SQL + " AND " + other.SQL + ")"}
			} else {
				arr = &Expr{Kind: ExprOr, Children: []*Expr{arr, other}, SQL: "(" + arr.SQL + " OR " + other.SQL + ")"}
			}
		}
		stmt.Where = arr
		stmt.SQL = RenderSelectSQL(cluster, stmt)
	}

	_ = db
	return Scenario{
		Name:       fmt.Sprintf("rand_%02d_%s", idx, stmt.Table),
		Tenant:     ten,
		Target:     *PlanStmt(cluster, stmt),
		IsReadOnly: stmt.Kind == StmtSelect || stmt.Kind == StmtSelectCorrSub,
	}
}

func genWhere(cluster *Cluster, t *TableDef, alias string, stmt *StmtSpec, r *rand.Rand, outerTbl *TableDef) *Expr {
	_ = cluster
	n := 1 + r.IntN(2)
	if r.IntN(4) == 0 {
		return genBoolExpr(t, alias, stmt, r, outerTbl, 2)
	}
	if n == 1 {
		return genBoolExpr(t, alias, stmt, r, outerTbl, 1)
	}
	left := genBoolExpr(t, alias, stmt, r, outerTbl, 1)
	right := genBoolExpr(t, alias, stmt, r, outerTbl, 1)
	return chainExpr(ExprAnd, left, right)
}

func chainExpr(kind ExprKind, a, b *Expr) *Expr {
	op := " AND "
	if kind == ExprOr {
		op = " OR "
	}
	var chs []*Expr
	if a.Kind == kind {
		chs = append(chs, a.Children...)
	} else {
		chs = append(chs, a)
	}
	if b.Kind == kind {
		chs = append(chs, b.Children...)
	} else {
		chs = append(chs, b)
	}
	return &Expr{Kind: kind, Children: chs, SQL: "(" + a.SQL + op + b.SQL + ")"}
}

func genBoolExpr(t *TableDef, alias string, stmt *StmtSpec, r *rand.Rand, outerTbl *TableDef, depth int) *Expr {
	if depth > 0 {
		switch n := r.IntN(10); {
		case n < 2:
			sub := genBoolExpr(t, alias, stmt, r, outerTbl, depth-1)
			return &Expr{Kind: ExprNot, Children: []*Expr{sub}, SQL: "NOT (" + sub.SQL + ")"}
		case n < 4:
			l := genBoolExpr(t, alias, stmt, r, outerTbl, depth-1)
			rt := genBoolExpr(t, alias, stmt, r, outerTbl, depth-1)
			return chainExpr(ExprOr, l, rt)
		case n < 6:
			l := genBoolExpr(t, alias, stmt, r, outerTbl, depth-1)
			rt := genBoolExpr(t, alias, stmt, r, outerTbl, depth-1)
			return chainExpr(ExprAnd, l, rt)
		}
	}
	if t.TagsCol >= 0 && r.IntN(5) == 0 {
		return genArrayLeaf(t, alias, stmt, r)
	}
	return genScalarLeaf(t, alias, stmt, r, outerTbl)
}

func genScalarLeaf(t *TableDef, alias string, stmt *StmtSpec, r *rand.Rand, outerTbl *TableDef) *Expr {
	qual := func(c int) string {
		if alias != "" {
			return alias + "." + t.Columns[c].Name
		}
		return t.Columns[c].Name
	}
	// Candidate scalar columns (PK, indexed scalars, uniques, unindexed v; skip REF for range ops).
	var cols []int
	for i, c := range t.Columns {
		if c.IsTenant || c.Kind == StringArray || i == t.PadCol || c.RefTarget != "" {
			continue
		}
		cols = append(cols, i)
	}
	// Bias toward indexed scalars and PK/unique columns.
	col := cols[r.IntN(len(cols))]
	if len(t.ExtraScalars) > 0 && r.IntN(2) == 0 {
		col = t.ExtraScalars[r.IntN(len(t.ExtraScalars))]
	}
	k := t.Columns[col].Kind
	cname := qual(col)

	pickOp := func() Operand {
		if outerTbl != nil && r.IntN(3) == 0 {
			var match []int
			for oc, c := range outerTbl.Columns {
				if !c.IsTenant && c.Kind == k && oc != outerTbl.PadCol && c.RefTarget == "" && c.NominalType == t.Columns[col].NominalType {
					match = append(match, oc)
				}
			}
			if len(match) > 0 {
				oc := match[r.IntN(len(match))]
				return corrOp("a."+outerTbl.Columns[oc].Name, oc)
			}
		}
		switch r.IntN(16) {
		case 0:
			return fixedOp("NULL", NullVal(k))
		case 1, 2:
			v := SeedDomains[k][r.IntN(len(SeedDomains[k]))]
			stmt.Params = append(stmt.Params, v)
			return fixedOp("$p"+strconv.Itoa(len(stmt.Params)), v)
		case 3, 4, 5:
			v := ProbeConstants[k][r.IntN(len(ProbeConstants[k]))]
			return fixedOp(v.SQL(), v)
		default:
			v := SeedDomains[k][r.IntN(len(SeedDomains[k]))]
			return fixedOp(v.SQL(), v)
		}
	}

	switch r.IntN(12) {
	case 0, 1, 2:
		o := pickOp()
		return &Expr{Kind: ExprEq, Col: col, Op: o, SQL: cname + " = " + o.SQL}
	case 3, 4:
		n := 1 + r.IntN(3)
		ops := make([]Operand, n)
		ss := make([]string, n)
		for i := range n {
			ops[i] = pickOp()
			ss[i] = ops[i].SQL
		}
		return &Expr{Kind: ExprIn, Col: col, Ops: ops, SQL: cname + " IN (" + strings.Join(ss, ", ") + ")"}
	case 5, 6, 7:
		type rop struct {
			sym   string
			lower bool
			incl  bool
		}
		rops := []rop{{"<", false, false}, {"<=", false, true}, {">", true, false}, {">=", true, true}}
		ch := rops[r.IntN(len(rops))]
		o := pickOp()
		return &Expr{
			Kind:   ExprRange,
			Col:    col,
			Bounds: []RangeBound{{Op: o, Lower: ch.lower, Inclusive: ch.incl}},
			SQL:    cname + " " + ch.sym + " " + o.SQL,
		}
	case 8:
		lo, hi := pickOp(), pickOp()
		return &Expr{
			Kind: ExprBetween,
			Col:  col,
			Bounds: []RangeBound{
				{Op: lo, Lower: true, Inclusive: true},
				{Op: hi, Lower: false, Inclusive: true},
			},
			SQL: cname + " BETWEEN " + lo.SQL + " AND " + hi.SQL,
		}
	case 9:
		return &Expr{Kind: ExprIsNull, Col: col, SQL: cname + " IS NULL"}
	case 10:
		o := pickOp()
		return &Expr{Kind: ExprNeq, Col: col, Op: o, SQL: cname + " != " + o.SQL}
	default:
		return &Expr{Kind: ExprIsNotNull, Col: col, SQL: cname + " IS NOT NULL"}
	}
}

func genArrayLeaf(t *TableDef, alias string, stmt *StmtSpec, r *rand.Rand) *Expr {
	col := t.TagsCol
	cname := t.Columns[col].Name
	if alias != "" {
		cname = alias + "." + cname
	}
	pickElem := func() Operand {
		if r.IntN(8) == 0 {
			return fixedOp("NULL", NullVal(String))
		}
		v := StrVal(TagConstants[r.IntN(len(TagConstants))])
		if r.IntN(4) == 0 {
			stmt.Params = append(stmt.Params, v)
			return fixedOp("$p"+strconv.Itoa(len(stmt.Params)), v)
		}
		return fixedOp(v.SQL(), v)
	}
	pickArr := func() Operand {
		var v Value
		switch r.IntN(4) {
		case 0:
			v = ArrVal()
		case 1:
			v = ArrVal(TagConstants[r.IntN(len(TagConstants))])
		default:
			v = ArrVal(TagConstants[r.IntN(len(TagConstants))], TagConstants[r.IntN(len(TagConstants))])
		}
		if r.IntN(4) == 0 {
			stmt.Params = append(stmt.Params, v)
			return fixedOp("$p"+strconv.Itoa(len(stmt.Params)), v)
		}
		return fixedOp(v.SQL(), v)
	}

	switch r.IntN(4) {
	case 0:
		o := pickElem()
		return &Expr{Kind: ExprHas, Col: col, Op: o, SQL: "has(" + cname + ", " + o.SQL + ")"}
	case 1:
		o := pickArr()
		return &Expr{Kind: ExprHasAny, Col: col, Op: o, SQL: "has_any(" + cname + ", " + o.SQL + ")"}
	case 2:
		o := pickArr()
		return &Expr{Kind: ExprHasAll, Col: col, Op: o, SQL: "has_all(" + cname + ", " + o.SQL + ")"}
	default:
		o := pickArr()
		return &Expr{Kind: ExprArrEq, Col: col, Op: o, SQL: cname + " = " + o.SQL}
	}
}

// SynthesizeProbes generates targeted BoundaryProbes for sc against db given
// Tx A's shadow execution txARes, systematically covering every applicable
// BoundaryRole (covering scans, PK-move with/without PK proj, 4-point page
// boundaries + UNIQUE lookahead non-key update, REF visited/unvisited/NULL/
// terminal-PK, checkNoLink match/±1/NULL, UNIQUE multi-NULL/collision/upsert,
// empty-chunk phantom, TRUNCATE, all 5 adjacent tenants, and general in/out).
func SynthesizeProbes(cluster *Cluster, db *ShadowDB, sc *Scenario, txARes *TxShadowResult, r *rand.Rand) []BoundaryProbe {
	ten := sc.Tenant
	target := sc.Target
	stmt := target.Spec
	t := cluster.Tables[stmt.Table]
	targetStep := txARes.Steps[len(txARes.Steps)-1]

	var probes []BoundaryProbe
	addProbe := func(role BoundaryRole, desc string, m Mutation) {
		// Validate that Tx B mutation is legal on S0 before emitting it!
		if _, err := db.Clone().ApplyMutation(m); err != nil {
			return
		}
		probes = append(probes, BoundaryProbe{Role: role, Desc: desc, Mutation: m})
	}

	// Helper: build an unindexed update (v = v + 1, pad = ...) on row.
	makeUnindexedUpdate := func(tbl *TableDef, tenantID string, row ShadowRow) Mutation {
		next := slices.Clone(row.Values)
		next[tbl.VCol] = IntVal(row.Values[tbl.VCol].Int + 1)
		setCols := []int{tbl.VCol}
		if tbl.PadCol >= 0 {
			next[tbl.PadCol] = StrVal(row.Values[tbl.PadCol].Str + "x")
			setCols = append(setCols, tbl.PadCol)
		}
		oldPK := ExtractPK(tbl, row.Values)
		return Mutation{
			Kind:      MutUpdateUnindexed,
			Tenant:    tenantID,
			Table:     tbl.Name,
			SQLs:      []string{BuildUpdateSQL(tbl, oldPK, setCols, next)},
			OldPK:     oldPK,
			NewValues: next,
		}
	}

	// Helper: find an existing row on tbl whose PK has no incoming dependents (safe for DELETE / PK-move).
	findMovableRow := func(tbl *TableDef, candidates []ShadowRow) (ShadowRow, bool) {
		for _, cand := range candidates {
			if len(tbl.Incoming) == 0 {
				return cand, true
			}
			// Test if moving PK to a fresh key succeeds on a clone.
			fresh := freshPKFor(db, tbl, ten, cand)
			next := slices.Clone(cand.Values)
			for i, pkc := range tbl.PK {
				next[pkc] = fresh[i]
			}
			m := Mutation{Kind: MutUpdateMovePK, Tenant: ten, Table: tbl.Name, OldPK: ExtractPK(tbl, cand.Values), NewValues: next}
			if _, err := db.Clone().ApplyMutation(m); err == nil {
				return cand, true
			}
		}
		return ShadowRow{}, false
	}

	// Helper: build a PK-move mutation keeping all non-PK columns identical!
	makePKMove := func(tbl *TableDef, tenantID string, row ShadowRow) (Mutation, bool) {
		fresh := freshPKFor(db, tbl, tenantID, row)
		next := slices.Clone(row.Values)
		for i, pkc := range tbl.PK {
			next[pkc] = fresh[i]
		}
		oldPK := ExtractPK(tbl, row.Values)
		m := Mutation{
			Kind:      MutUpdateMovePK,
			Tenant:    tenantID,
			Table:     tbl.Name,
			SQLs:      []string{BuildUpdateSQL(tbl, oldPK, tbl.PK, next)},
			OldPK:     oldPK,
			NewValues: next,
		}
		if _, err := db.Clone().ApplyMutation(m); err != nil {
			return Mutation{}, false
		}
		return m, true
	}

	// --- 1. Covering-scan probes (CoverNonCoveredUpdate, CoverCoveredUpdate, CoverPKMoveNoPKProj, CoverPKMoveWithPKProj) ---
	if target.MainScan != nil && target.MainScan.Cover.Covered {
		cov := target.MainScan.Cover
		// Pick a live row on t that matches the scan (use a row whose PK/RowID is in the scan or matches WHERE).
		var hitRows []ShadowRow
		for _, row := range db.Table(ten, t.Name).Rows {
			if stmt.Where == nil || stmt.Where.Eval(row.Values, nil, nil) == TruthTrue {
				hitRows = append(hitRows, row)
			}
		}
		if len(hitRows) > 0 {
			hr := hitRows[0]
			// 1a. Non-covered update (v, pad) -> NO conflict!
			addProbe(RoleCoverNonCoveredUpdate, "update unindexed v/pad on covered row", makeUnindexedUpdate(t, ten, hr))

			// 1b. Covered column update -> CONFLICT!
			covCol := -1
			mutKind := MutUpdateIndexedCol
			if cov.UniqueCovered && len(target.MainScan.KeyCols) > 0 {
				covCol = target.MainScan.KeyCols[0]
				mutKind = MutUpdateUniqueCol
			} else if len(cov.ReverseCols) > 0 {
				covCol = cov.ReverseCols[0].Col
			} else if len(target.MainScan.BMOrderCols) > 0 {
				covCol = target.MainScan.BMOrderCols[0].Col
			} else {
				for col := range cov.FixedCols {
					covCol = col
					break
				}
			}
			if covCol >= 0 {
				next := slices.Clone(hr.Values)
				next[covCol] = OutOfDomainValue(t.Columns[covCol].Kind, 2)
				oldPK := ExtractPK(t, hr.Values)
				addProbe(RoleCoverCoveredUpdate, "update covered col "+t.Columns[covCol].Name, Mutation{
					Kind:      mutKind,
					Tenant:    ten,
					Table:     t.Name,
					SQLs:      []string{BuildUpdateSQL(t, oldPK, []int{covCol}, next)},
					OldPK:     oldPK,
					NewValues: next,
				})
			}

			// 1c. PK-move on covered bitmap scan: c.pk == false -> NO conflict; c.pk == true -> CONFLICT!
			if target.MainScan.Kind == PlanBitmap {
				// Find a movable matching row (on p, row 50 has no dependents; if not in hitRows, try all hitRows).
				if movable, ok := findMovableRow(t, hitRows); ok {
					if m, ok := makePKMove(t, ten, movable); ok {
						if !cov.NeedsPK {
							addProbe(RoleCoverPKMoveNoPKProj, "PK-move preserving indexed cols (c.pk==false)", m)
						} else {
							addProbe(RoleCoverPKMoveWithPKProj, "PK-move preserving indexed cols (c.pk==true)", m)
						}
					}
				} else if t.Name == "p" {
					// If hitRows all have dependents (e.g. id=10), update row 50 to match? No, S0 is fixed.
					// Ensure a row with no dependents (id=50) matches or test on id=40 (which has no dependents either!).
					// Row 40 has no dependents in Seed!
					if _, r40 := db.FindByPK(ten, "p", []Value{IntVal(40)}); r40 != nil {
						if stmt.Where == nil || stmt.Where.Eval(r40.Values, nil, nil) == TruthTrue {
							if m, ok := makePKMove(t, ten, *r40); ok {
								if !cov.NeedsPK {
									addProbe(RoleCoverPKMoveNoPKProj, "PK-move on p(40) (c.pk==false)", m)
								} else {
									addProbe(RoleCoverPKMoveWithPKProj, "PK-move on p(40) (c.pk==true)", m)
								}
							}
						}
					}
				}
			}
		}
	}

	// --- 2. 4-point page boundary probes (BeforeStart, InsideWindow, AtLookahead/Cutoff, LookaheadNonKeyUpdate, PastStop) ---
	if targetStep.Page != nil {
		pt := targetStep.Page
		// 2a. BeforeStart: update/insert strictly before start boundary (for Follow / ReversePrev).
		if pt.BeforeStartRow != nil {
			addProbe(RolePageBeforeStart, "update row before page start boundary", makeUnindexedUpdate(t, ten, *pt.BeforeStartRow))
		}
		// 2b. InsideWindow: update a row inside the returned page window.
		if len(pt.WindowRows) > 0 {
			wr := pt.WindowRows[0]
			addProbe(RolePageInsideWindow, "update row inside page window", makeUnindexedUpdate(t, ten, wr))
			// Also synthesize a dense-gap INSERT inside window when possible!
			if pt.PlanKind == PlanPK && len(pt.WindowRows) >= 2 {
				loPK := ExtractPK(t, pt.WindowRows[0].Values)[0]
				hiPK := ExtractPK(t, pt.WindowRows[1].Values)[0]
				if mid, ok := MidValue(loPK, hiPK); ok && t.Name == "p" {
					ins := makeFreshPRow(t, ten, mid.Int, NullVal(t.Columns[t.ColPos("u1")].Kind), NullVal(t.Columns[t.ColPos("u2")].Kind))
					addProbe(RolePageInsideWindow, "insert dense gap PK inside window", Mutation{
						Kind: MutInsert, Tenant: ten, Table: t.Name, SQLs: []string{t.InsertSQL(ins)}, NewValues: ins,
					})
				}
			}
		}
		// 2c. AtLookahead (or Cutoff):
		if pt.LookaheadRow != nil {
			lr := *pt.LookaheadRow
			if pt.PlanKind == PlanUnique {
				// UNIQUE lookahead non-key update (v) -> NO conflict!
				addProbe(RolePageLookaheadNonKeyUpdate, "UNIQUE lookahead non-key v update", makeUnindexedUpdate(t, ten, lr))
				// UNIQUE lookahead key-col update (u1) -> CONFLICT!
				uCol := t.ColPos(pt.UniqueName)
				if u, ok := t.UniqueByName(pt.UniqueName); ok {
					uCol = u.Columns[0]
				}
				next := slices.Clone(lr.Values)
				next[uCol] = OutOfDomainValue(t.Columns[uCol].Kind, 3)
				oldPK := ExtractPK(t, lr.Values)
				addProbe(RolePageAtLookahead, "UNIQUE lookahead key-col update", Mutation{
					Kind: MutUpdateUniqueCol, Tenant: ten, Table: t.Name,
					SQLs: []string{BuildUpdateSQL(t, oldPK, []int{uCol}, next)}, OldPK: oldPK, NewValues: next,
				})
			} else if pt.PlanKind == PlanBitmap && !pt.OrderByPK {
				// Bitmap key-order lookahead: updating order col -> CONFLICT!
				next := slices.Clone(lr.Values)
				next[pt.OrderCol] = OutOfDomainValue(t.Columns[pt.OrderCol].Kind, 3)
				oldPK := ExtractPK(t, lr.Values)
				addProbe(RolePageAtLookahead, "bitmap lookahead order-col update", Mutation{
					Kind: MutUpdateIndexedCol, Tenant: ten, Table: t.Name,
					SQLs: []string{BuildUpdateSQL(t, oldPK, []int{pt.OrderCol}, next)}, OldPK: oldPK, NewValues: next,
				})
			} else {
				// PK lookahead: updating row at lookahead -> CONFLICT!
				addProbe(RolePageAtLookahead, "PK lookahead row update", makeUnindexedUpdate(t, ten, lr))
			}
		}
		if pt.CutOff && pt.CutoffRow != nil {
			// Cutoff stops BEFORE CutoffRow: updating CutoffRow (past cutoff!) -> NO conflict!
			addProbe(RolePagePastStop, "update row at/after byte cutoff (untouched)", makeUnindexedUpdate(t, ten, *pt.CutoffRow))
			// Updating the last scanned row right before cutoff -> CONFLICT!
			if len(pt.WindowRows) > 0 {
				addProbe(RolePageAtLookahead, "update last scanned row right at byte cutoff", makeUnindexedUpdate(t, ten, pt.WindowRows[len(pt.WindowRows)-1]))
			}
		}
		// 2d. PastStop: 1 step strictly past lookahead / stop!
		if pt.PastStopRow != nil {
			addProbe(RolePagePastStop, "update existing row past page stop", makeUnindexedUpdate(t, ten, *pt.PastStopRow))
		}
		// Also synthesize a dense +1 key past lookahead on PK/UNIQUE!
		if pt.PlanKind == PlanPK && pt.LookaheadRow != nil && t.Name == "p" && !pt.Reverse && pt.KeyOrder == KeyOrderForward {
			lpk := ExtractPK(t, pt.LookaheadRow.Values)[0]
			pastPK := NextValue(lpk)
			ins := makeFreshPRow(t, ten, pastPK.Int, NullVal(t.Columns[t.ColPos("u1")].Kind), NullVal(t.Columns[t.ColPos("u2")].Kind))
			addProbe(RolePagePastStop, "insert +1 key past PK lookahead", Mutation{
				Kind: MutInsert, Tenant: ten, Table: t.Name, SQLs: []string{t.InsertSQL(ins)}, NewValues: ins,
			})
		}
	}

	// --- 3. REF path probes (VisitedTarget, UnvisitedOrNull, TerminalPKElision) ---
	if len(stmt.Paths) > 0 {
		pTbl := cluster.Tables["p"]
		visitedIDs := map[int64]bool{}
		for _, pks := range targetStep.VisitedPaths {
			for _, pk := range pks {
				visitedIDs[pk[0].Int] = true
			}
		}
		// 3a. Visited target update -> CONFLICT!
		for _, pr := range db.Table(ten, "p").Rows {
			id := pr.Values[pTbl.ColPos("id")].Int
			if visitedIDs[id] {
				addProbe(RoleRefVisitedTarget, fmt.Sprintf("update visited REF target p(%d)", id), makeUnindexedUpdate(pTbl, ten, pr))
				break
			}
		}
		// 3b. Unvisited target update -> NO conflict!
		for _, pr := range db.Table(ten, "p").Rows {
			id := pr.Values[pTbl.ColPos("id")].Int
			if !visitedIDs[id] {
				role := RoleRefUnvisitedOrNull
				desc := fmt.Sprintf("update unvisited REF target p(%d)", id)
				if stmt.Proj == ProjRefTerminalPK && len(target.PathHops) == 0 {
					// Target WAS referenced by c.parent, but terminal .id elided the read!
					role = RoleRefTerminalPKElision
					desc = fmt.Sprintf("update elided terminal-.id target p(%d)", id)
				}
				addProbe(role, desc, makeUnindexedUpdate(pTbl, ten, pr))
				break
			}
		}
		// For 2-hop terminal .id elision (c.parent.mgr.id): hop 1 (id=20) IS visited,
		// while hop 2 target (id=10, mgr of 20) is ELIDED -> NO conflict!
		if stmt.Proj == ProjRefTerminalPK && len(target.PathHops) > 0 {
			if _, r10 := db.FindByPK(ten, "p", []Value{IntVal(10)}); r10 != nil && !visitedIDs[10] {
				addProbe(RoleRefTerminalPKElision, "update elided 2nd-hop terminal-.id target p(10)", makeUnindexedUpdate(pTbl, ten, *r10))
			}
		}
	}

	// --- 4. checkNoLink probes (Match vs Adjacent ±1 / NULL) ---
	if (stmt.Kind == StmtDelete || (stmt.Kind == StmtUpdate && slices.ContainsFunc(stmt.SetCols, t.IsPKCol))) && len(t.Incoming) > 0 {
		// Target is removing/moving p(50).
		cRefTbl := cluster.Tables["c_ref"]
		cLeadTbl := cluster.Tables["c_lead"]
		// 4a. Matching child insert on c_ref (non-leading REF -> key_type='REF') -> CONFLICT!
		cRefMatch := makeFreshCRefRow(cRefTbl, ten, OutOfDomainValue(cRefTbl.Columns[cRefTbl.ColPos("k0")].Kind, 5), OutOfDomainValue(cRefTbl.Columns[cRefTbl.ColPos("k1")].Kind, 5), IntVal(50))
		addProbe(RoleCheckNoLinkMatch, "insert c_ref pointing to removed p(50) [REF]", Mutation{
			Kind: MutInsert, Tenant: ten, Table: "c_ref", SQLs: []string{cRefTbl.InsertSQL(cRefMatch)}, NewValues: cRefMatch,
		})
		// 4b. Matching child insert on c_lead (PK-leading REF -> key_type='PRIMARY_KEY') -> CONFLICT!
		cLeadMatch := makeFreshCLeadRow(cLeadTbl, ten, 50, 99)
		addProbe(RoleCheckNoLinkMatch, "insert c_lead pointing to removed p(50) [PRIMARY_KEY]", Mutation{
			Kind: MutInsert, Tenant: ten, Table: "c_lead", SQLs: []string{cLeadTbl.InsertSQL(cLeadMatch)}, NewValues: cLeadMatch,
		})
		// 4c. Adjacent parent PK (40) on c_lead & NULL parent on c_ref -> NO conflict!
		cLeadAdj := makeFreshCLeadRow(cLeadTbl, ten, 40, 99)
		addProbe(RoleCheckNoLinkAdjacentOrNull, "insert c_lead pointing to adjacent p(40)", Mutation{
			Kind: MutInsert, Tenant: ten, Table: "c_lead", SQLs: []string{cLeadTbl.InsertSQL(cLeadAdj)}, NewValues: cLeadAdj,
		})
		cRefNull := makeFreshCRefRow(cRefTbl, ten, OutOfDomainValue(cRefTbl.Columns[cRefTbl.ColPos("k0")].Kind, 6), OutOfDomainValue(cRefTbl.Columns[cRefTbl.ColPos("k1")].Kind, 6), NullVal(Int64))
		addProbe(RoleCheckNoLinkAdjacentOrNull, "insert c_ref with NULL parent", Mutation{
			Kind: MutInsert, Tenant: ten, Table: "c_ref", SQLs: []string{cRefTbl.InsertSQL(cRefNull)}, NewValues: cRefNull,
		})
	}

	// --- 5. UNIQUE multi-NULL coexistence, non-NULL collision, and ON CONFLICT matched-row update ---
	if stmt.Kind == StmtInsert && stmt.Table == "p" {
		u1Col := t.ColPos("u1")
		u2Col := t.ColPos("u2")
		if stmt.InsertRow[u1Col].Null {
			// Concurrent insert of another row with u1 = NULL (different PK) -> NO conflict!
			otherNull := makeFreshPRow(t, ten, 61, NullVal(t.Columns[u1Col].Kind), NullVal(t.Columns[u2Col].Kind))
			addProbe(RoleUniqueMultiNullCoexist, "concurrent insert with NULL UNIQUE u1", Mutation{
				Kind: MutInsert, Tenant: ten, Table: "p", SQLs: []string{t.InsertSQL(otherNull)}, NewValues: otherNull,
			})
		} else {
			// Concurrent insert of another row with SAME non-NULL u1 (different PK) -> CONFLICT!
			colliding := makeFreshPRow(t, ten, 63, stmt.InsertRow[u1Col], NullVal(t.Columns[u2Col].Kind))
			addProbe(RoleUniqueNonNullCollision, "concurrent insert colliding on non-NULL UNIQUE u1", Mutation{
				Kind: MutInsert, Tenant: ten, Table: "p", SQLs: []string{t.InsertSQL(colliding)}, NewValues: colliding,
			})
		}
	}
	if stmt.Kind == StmtUpsert && stmt.Table == "p" {
		// Find the existing row matched by ON CONFLICT (u1) and update its unindexed v -> CONFLICT!
		u, _ := t.UniqueByName(stmt.UpsertKey)
		uVals := ExtractUnique(u, stmt.InsertRow)
		for _, row := range db.Table(ten, "p").Rows {
			if TuplesEqual(ExtractUnique(u, row.Values), uVals) {
				addProbe(RoleUpsertOnConflictMatch, "update unindexed v on ON CONFLICT matched row", makeUnindexedUpdate(t, ten, row))
				break
			}
		}
	}

	// --- 6. Overlay empty-chunk phantom guard ---
	if sc.Name == "overlay_empty_chunk_phantom" {
		xCol := t.ColPos("x")
		ovVal := stmt.Where.Op.FixedVal
		ins := makeFreshPRow(t, ten, 70, NullVal(t.Columns[t.ColPos("u1")].Kind), NullVal(t.Columns[t.ColPos("u2")].Kind))
		ins[xCol] = ovVal
		addProbe(RoleOverlayEmptyChunkPhantom, "concurrent insert matching emptied 0x00 chunk", Mutation{
			Kind: MutInsert, Tenant: ten, Table: "p", SQLs: []string{t.InsertSQL(ins)}, NewValues: ins,
		})
	}

	// --- 7. TRUNCATE TABLE probe (on c_ref / c_lead / p) ---
	if sc.Name == "clead_pk_prefix" || sc.Name == "proj_all_bitmap" || sc.Name == "proj_ref_1hop" {
		addProbe(RoleTruncateTable, "concurrent TRUNCATE TABLE "+stmt.Table, Mutation{
			Kind: MutTruncateTable, Tenant: ten, Table: stmt.Table, SQLs: BuildTruncateSQLs(stmt.Table),
		})
	}

	// --- 8. All 5 Adversarial Adjacent-Tenant probes (ModeTenanted) ---
	if cluster.Mode == ModeTenanted && (sc.Name == "proj_all_bitmap" || sc.Name == "page_pk_fwd_first" || sc.Name == "proj_ref_1hop" || sc.Name == "clead_pk_prefix" || sc.Name == "unique_nonnull_insert") {
		for _, nt := range cluster.Tenants.Neighbors() {
			nRows := db.Table(nt.ID, t.Name).Rows
			if len(nRows) > 0 {
				// Mutate an identical matching row in the neighbor tenant -> MUST NOT conflict!
				addProbe(nt.Role, fmt.Sprintf("update same key in neighbor tenant %s (%s)", nt.Role, nt.ID), makeUnindexedUpdate(t, nt.ID, nRows[0]))
			}
		}
	}

	// --- 9. General RangeIn / RangeOut / Delete probes (for randomized & multi-index scenarios) ---
	if len(probes) == 0 || strings.HasPrefix(sc.Name, "rand_") || sc.Name == "overlay_min_step_attr" || sc.Name == "clead_pk_prefix" {
		synthGeneralProbes(cluster, db, sc, txARes, r, addProbe)
	}

	return probes
}

func synthGeneralProbes(
	cluster *Cluster,
	db *ShadowDB,
	sc *Scenario,
	txARes *TxShadowResult,
	r *rand.Rand,
	addProbe func(BoundaryRole, string, Mutation),
) {
	ten := sc.Tenant
	t := cluster.Tables[sc.Target.Spec.Table]
	rows := db.Table(ten, t.Name).Rows

	// Candidate mutations on existing rows (update unindexed, update indexed, delete) and fresh inserts.
	var cands []Mutation
	for _, row := range rows {
		oldPK := ExtractPK(t, row.Values)
		// 1. Update unindexed v.
		nextV := slices.Clone(row.Values)
		nextV[t.VCol] = IntVal(row.Values[t.VCol].Int + 1)
		cands = append(cands, Mutation{
			Kind: MutUpdateUnindexed, Tenant: ten, Table: t.Name,
			SQLs: []string{BuildUpdateSQL(t, oldPK, []int{t.VCol}, nextV)}, OldPK: oldPK, NewValues: nextV,
		})
		// 2. Update one indexed scalar col (x/y/z) or tags.
		if len(t.ExtraScalars) > 0 {
			col := t.ExtraScalars[r.IntN(len(t.ExtraScalars))]
			nextI := slices.Clone(row.Values)
			dom := SeedDomains[t.Columns[col].Kind]
			nv := dom[r.IntN(len(dom))]
			if nv.Equal(row.Values[col]) {
				nv = OutOfDomainValue(t.Columns[col].Kind, 7)
			}
			nextI[col] = nv
			cands = append(cands, Mutation{
				Kind: MutUpdateIndexedCol, Tenant: ten, Table: t.Name,
				SQLs: []string{BuildUpdateSQL(t, oldPK, []int{col}, nextI)}, OldPK: oldPK, NewValues: nextI,
			})
		}
		if t.TagsCol >= 0 {
			nextT := slices.Clone(row.Values)
			nextT[t.TagsCol] = randomTagArray(r, TagConstants)
			if !nextT[t.TagsCol].Equal(row.Values[t.TagsCol]) {
				cands = append(cands, Mutation{
					Kind: MutUpdateIndexedCol, Tenant: ten, Table: t.Name,
					SQLs: []string{BuildUpdateSQL(t, oldPK, []int{t.TagsCol}, nextT)}, OldPK: oldPK, NewValues: nextT,
				})
			}
		}
		// 3. Delete (when legal).
		cands = append(cands, Mutation{
			Kind: MutDelete, Tenant: ten, Table: t.Name,
			SQLs: []string{BuildDeleteSQL(t, oldPK)}, OldPK: oldPK,
		})
	}
	// 4. Fresh insert with in-domain indexed values and out-of-domain indexed values.
	for attempt := range 2 {
		var ins []Value
		switch t.Name {
		case "p":
			ins = makeFreshPRow(t, ten, 80+int64(attempt), NullVal(t.Columns[t.ColPos("u1")].Kind), NullVal(t.Columns[t.ColPos("u2")].Kind))
		case "c_ref":
			ins = makeFreshCRefRow(t, ten, OutOfDomainValue(t.Columns[t.ColPos("k0")].Kind, 8+attempt), OutOfDomainValue(t.Columns[t.ColPos("k1")].Kind, 8+attempt), NullVal(Int64))
		case "c_lead":
			ins = makeFreshCLeadRow(t, ten, 50, 80+int64(attempt))
		}
		if ins != nil {
			for _, col := range t.ExtraScalars {
				if attempt == 0 {
					dom := SeedDomains[t.Columns[col].Kind]
					ins[col] = dom[r.IntN(len(dom))]
				} else {
					ins[col] = OutOfDomainValue(t.Columns[col].Kind, 9)
				}
			}
			if t.TagsCol >= 0 {
				if attempt == 0 {
					ins[t.TagsCol] = ArrVal("p", "q")
				} else {
					ins[t.TagsCol] = ArrVal("z_none")
				}
			}
			cands = append(cands, Mutation{
				Kind: MutInsert, Tenant: ten, Table: t.Name, SQLs: []string{t.InsertSQL(ins)}, NewValues: ins,
			})
		}
	}

	// Pick up to 1 conflicting and 1 non-conflicting probe from candidates.
	var gotIn, gotOut bool
	for _, m := range cands {
		if gotIn && gotOut {
			break
		}
		fp, err := db.Clone().ApplyMutation(m)
		if err != nil {
			continue
		}
		pred := PredictConflict(txARes, fp, RoleRangeIn, ExactPhysical, false)
		if pred.Verdict == MustConflict && !gotIn {
			addProbe(RoleRangeIn, "general in-range "+m.Kind.String(), m)
			gotIn = true
		} else if pred.Verdict == MustNotConflict && !gotOut {
			addProbe(RoleRangeOut, "general out-of-range "+m.Kind.String(), m)
			gotOut = true
		}
	}
}

func freshPKFor(db *ShadowDB, t *TableDef, ten string, row ShadowRow) []Value {
	pk := ExtractPK(t, row.Values)
	for off := 1; off < 100; off++ {
		cand := slices.Clone(pk)
		cand[len(cand)-1] = OutOfDomainValue(t.Columns[t.PK[len(t.PK)-1]].Kind, 20+off)
		if idx, _ := db.FindByPK(ten, t.Name, cand); idx < 0 {
			return cand
		}
	}
	return pk
}

func makeFreshCRefRow(t *TableDef, ten string, k0, k1, parent Value) []Value {
	row := make([]Value, len(t.Columns))
	if t.HasTenant {
		row[t.TenantCol] = StrVal(ten)
	}
	row[t.ColPos("k0")] = k0
	row[t.ColPos("k1")] = k1
	row[t.ColPos("parent")] = parent
	row[t.ColPos("x")] = NullVal(t.Columns[t.ColPos("x")].Kind)
	row[t.ColPos("y")] = NullVal(t.Columns[t.ColPos("y")].Kind)
	row[t.ColPos("u1")] = NullVal(t.Columns[t.ColPos("u1")].Kind)
	row[t.ColPos("tags")] = ArrVal()
	row[t.ColPos("v")] = IntVal(1)
	row[t.ColPos("pad")] = StrVal("cref")
	return row
}

func makeFreshCLeadRow(t *TableDef, ten string, parent, seq int64) []Value {
	row := make([]Value, len(t.Columns))
	if t.HasTenant {
		row[t.TenantCol] = StrVal(ten)
	}
	row[t.ColPos("parent")] = IntVal(parent)
	row[t.ColPos("seq")] = IntVal(seq)
	row[t.ColPos("x")] = NullVal(t.Columns[t.ColPos("x")].Kind)
	row[t.ColPos("v")] = IntVal(1)
	row[t.ColPos("pad")] = StrVal("clead")
	return row
}
