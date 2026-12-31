package queryprocessor

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/choice"
)

// rdPageWindow captures the position of a paginated query's real output rows
// within the full ordered result set on the current snapshot.
type rdPageWindow struct {
	beforeStart  []rdValue
	windowRows   [][]rdValue
	lookaheadRow []rdValue
	pastStopRow  []rdValue
	cutoffRow    []rdValue
	orderCol     int
	orderIsPK    bool
	orderIsUniq  bool
	uniqName     string
	hasMoreAfter bool
}

// rdSynthesizeProbes builds targeted concurrent Tx B mutations for sc using
// real snapshot rows, real EXPLAIN rows, and an overlap checker on Tx A's real
// reads.
func rdSynthesizeProbes(
	c *rdCluster,
	sc *rdScenario,
	explainRows []plan.Read,
	pw *rdPageWindow,
	checkOverlap func(rdMutation) (bool, error),
) ([]rdBoundaryProbe, error) {
	ten := sc.tenant
	stmt := sc.target
	t := c.tables[stmt.table]
	rows := c.seedRows[ten][t.name]

	var probes []rdBoundaryProbe
	addProbe := func(role rdBoundaryRole, desc string, m rdMutation) {
		probes = append(probes, rdBoundaryProbe{role: role, desc: desc, mutation: m})
	}
	makeUnindexedUpdate := func(tbl *rdTableDef, tenantID string, row []rdValue) rdMutation {
		next := slices.Clone(row)
		next[tbl.vCol] = rdIntVal(row[tbl.vCol].intV + 1)
		setCols := []int{tbl.vCol}
		if tbl.padCol >= 0 {
			next[tbl.padCol] = rdStrVal(row[tbl.padCol].str + "x")
			setCols = append(setCols, tbl.padCol)
		}
		oldPK := tbl.extractPK(row)
		return rdMutation{
			kind:   rdMutUpdateUnindexed,
			tenant: tenantID,
			table:  tbl.name,
			sqls:   []string{tbl.buildUpdateSQL(oldPK, setCols, next)},
			oldPK:  oldPK,
		}
	}

	// 1. Covering-scan probes (non-covered update vs covered-column update).
	if stmt.isSelect() && isCoveringProj(stmt.proj) {
		hitRows, err := rdFilterMatchingRows(t, stmt.where, rows)
		if err != nil {
			return nil, err
		}
		if len(hitRows) == 0 {
			hitRows = rows
		}
		if len(hitRows) > 0 {
			hr := hitRows[0]
			addProbe(rdRoleCoverNonCoveredUpdate, "update unindexed v/pad on covered row", makeUnindexedUpdate(t, ten, hr))
			covCol, mutKind := pickCoveredCol(t, stmt, explainRows)
			if covCol >= 0 {
				next := slices.Clone(hr)
				next[covCol] = rdOutOfDomainValue(t.columns[covCol].kind, 2)
				oldPK := t.extractPK(hr)
				addProbe(rdRoleCoverCoveredUpdate, "update covered col "+t.columns[covCol].name, rdMutation{
					kind:   mutKind,
					tenant: ten,
					table:  t.name,
					sqls:   []string{t.buildUpdateSQL(oldPK, []int{covCol}, next)},
					oldPK:  oldPK,
				})
			}
		}
	}

	// 2. Page boundary probes derived from the real ordered result set.
	if pw != nil {
		if pw.beforeStart != nil {
			addProbe(rdRolePageBeforeStart, "update row before page start boundary", makeUnindexedUpdate(t, ten, pw.beforeStart))
		}
		if len(pw.windowRows) > 0 {
			addProbe(rdRolePageInsideWindow, "update first row inside page window", makeUnindexedUpdate(t, ten, pw.windowRows[0]))
			if len(pw.windowRows) >= 2 {
				addProbe(rdRolePageInsideWindow, "update second row inside page window", makeUnindexedUpdate(t, ten, pw.windowRows[1]))
				if pw.orderIsPK && t.name == "p" {
					loPK := t.extractPK(pw.windowRows[0])[0]
					hiPK := t.extractPK(pw.windowRows[1])[0]
					if mid, ok := rdMidValue(loPK, hiPK); ok {
						ins := rdMakeFreshPRow(t, ten, mid.intV, rdNullVal(t.columns[t.colPos("u1")].kind), rdNullVal(t.columns[t.colPos("u2")].kind))
						addProbe(rdRolePageInsideWindow, "insert dense gap PK inside window", rdMutation{
							kind: rdMutInsert, tenant: ten, table: t.name, sqls: []string{t.insertSQL(ins)},
						})
					}
				}
			}
		}
		if pw.lookaheadRow != nil {
			lr := pw.lookaheadRow
			switch {
			case pw.orderIsUniq:
				addProbe(rdRolePageLookaheadNonKeyUpdate, "UNIQUE lookahead non-key v update", makeUnindexedUpdate(t, ten, lr))
				uCol := t.colPos("u1")
				if u, ok := t.uniqueByName(pw.uniqName); ok {
					uCol = u.columns[0]
				}
				next := slices.Clone(lr)
				next[uCol] = rdOutOfDomainValue(t.columns[uCol].kind, 3)
				oldPK := t.extractPK(lr)
				addProbe(rdRolePageAtLookahead, "UNIQUE lookahead key-col update", rdMutation{
					kind: rdMutUpdateUniqueCol, tenant: ten, table: t.name,
					sqls: []string{t.buildUpdateSQL(oldPK, []int{uCol}, next)}, oldPK: oldPK,
				})
				if !pw.hasMoreAfter {
					nullNext := slices.Clone(lr)
					nullNext[uCol] = rdNullVal(t.columns[uCol].kind)
					addProbe(rdRolePageAtLookahead, "UNIQUE sole lookahead row set to NULL", rdMutation{
						kind: rdMutUpdateUniqueCol, tenant: ten, table: t.name,
						sqls: []string{t.buildUpdateSQL(oldPK, []int{uCol}, nullNext)}, oldPK: oldPK,
					})
				}
			case !pw.orderIsPK && pw.orderCol >= 0:
				next := slices.Clone(lr)
				next[pw.orderCol] = rdOutOfDomainValue(t.columns[pw.orderCol].kind, 3)
				oldPK := t.extractPK(lr)
				addProbe(rdRolePageAtLookahead, "bitmap lookahead order-col update", rdMutation{
					kind: rdMutUpdateIndexedCol, tenant: ten, table: t.name,
					sqls: []string{t.buildUpdateSQL(oldPK, []int{pw.orderCol}, next)}, oldPK: oldPK,
				})
			default:
				addProbe(rdRolePageAtLookahead, "PK lookahead row update", makeUnindexedUpdate(t, ten, lr))
				if !pw.hasMoreAfter && t.name == "p" {
					pkID := t.extractPK(lr)[0].intV
					if (sc.pageMode != rdPageReversePrev && pkID == 50) || (sc.pageMode == rdPageReversePrev && pkID == -10) {
						oldPK := t.extractPK(lr)
						addProbe(rdRolePageAtLookahead, fmt.Sprintf("delete sole remaining PK lookahead row p(%d)", pkID), rdMutation{
							kind: rdMutDelete, tenant: ten, table: t.name,
							sqls: []string{t.buildDeleteSQL(oldPK)}, oldPK: oldPK,
						})
					}
				}
			}
		}
		if pw.cutoffRow != nil {
			addProbe(rdRolePagePastStop, "update row at/after byte cutoff", makeUnindexedUpdate(t, ten, pw.cutoffRow))
			if len(pw.windowRows) > 0 {
				addProbe(rdRolePageAtLookahead, "update last scanned row right at byte cutoff", makeUnindexedUpdate(t, ten, pw.windowRows[len(pw.windowRows)-1]))
			}
		}
		if pw.pastStopRow != nil {
			addProbe(rdRolePagePastStop, "update existing row past page stop", makeUnindexedUpdate(t, ten, pw.pastStopRow))
		}
		if !pw.orderIsPK && !pw.orderIsUniq && pw.orderCol >= 0 && checkOverlap != nil {
			for _, row := range rows {
				next := slices.Clone(row)
				next[pw.orderCol] = rdOutOfDomainValue(t.columns[pw.orderCol].kind, 6)
				oldPK := t.extractPK(row)
				m := rdMutation{
					kind: rdMutUpdateIndexedCol, tenant: ten, table: t.name,
					sqls: []string{t.buildUpdateSQL(oldPK, []int{pw.orderCol}, next)}, oldPK: oldPK,
				}
				ov, err := checkOverlap(m)
				if err != nil {
					return nil, fmt.Errorf("checkOverlap(%s): %w", m.sqls, err)
				}
				if !ov {
					addProbe(rdRoleRangeOut, "update order column of a row outside page", m)
					break
				}
			}
		}
		if pw.orderIsPK && pw.lookaheadRow != nil && t.name == "p" && sc.pageMode == rdPageForwardFirst {
			lpk := t.extractPK(pw.lookaheadRow)[0]
			pastPK := rdNextValue(lpk)
			ins := rdMakeFreshPRow(t, ten, pastPK.intV, rdNullVal(t.columns[t.colPos("u1")].kind), rdNullVal(t.columns[t.colPos("u2")].kind))
			addProbe(rdRolePagePastStop, "insert +1 key past PK lookahead", rdMutation{
				kind: rdMutInsert, tenant: ten, table: t.name, sqls: []string{t.insertSQL(ins)},
			})
		}
	}

	// 3. LINK path probes (visited target, unvisited target, terminal .id elision).
	if len(stmt.paths) > 0 {
		pTbl := c.tables["p"]
		pRows := c.seedRows[ten]["p"]
		findP := func(id int64) []rdValue {
			idCol := pTbl.colPos("id")
			for _, pr := range pRows {
				if pr[idCol].intV == id {
					return pr
				}
			}
			return nil
		}
		switch sc.name {
		case "proj_ref_1hop":
			if pr := findP(10); pr != nil {
				addProbe(rdRoleRefVisitedTarget, "update visited REF target p(10)", makeUnindexedUpdate(pTbl, ten, pr))
			}
			if pr := findP(50); pr != nil {
				addProbe(rdRoleRefUnvisitedOrNull, "update unvisited REF target p(50)", makeUnindexedUpdate(pTbl, ten, pr))
			}
		case "proj_ref_2hop":
			if pr := findP(20); pr != nil {
				addProbe(rdRoleRefVisitedTarget, "update visited hop-1 REF target p(20)", makeUnindexedUpdate(pTbl, ten, pr))
			}
			if pr := findP(10); pr != nil {
				addProbe(rdRoleRefVisitedTarget, "update visited hop-2 REF target p(10)", makeUnindexedUpdate(pTbl, ten, pr))
			}
			if pr := findP(50); pr != nil {
				addProbe(rdRoleRefUnvisitedOrNull, "update unvisited REF target p(50)", makeUnindexedUpdate(pTbl, ten, pr))
			}
		case "proj_ref_null":
			if pr := findP(0); pr != nil {
				addProbe(rdRoleRefUnvisitedOrNull, "update REF target p(0) under NULL path", makeUnindexedUpdate(pTbl, ten, pr))
			}
		case "proj_ref_terminal_id":
			if pr := findP(20); pr != nil {
				addProbe(rdRoleRefTerminalPKElision, "update elided terminal-.id target p(20)", makeUnindexedUpdate(pTbl, ten, pr))
			}
		case "proj_ref_2hop_terminal_id":
			if pr := findP(20); pr != nil {
				addProbe(rdRoleRefVisitedTarget, "update visited hop-1 target p(20)", makeUnindexedUpdate(pTbl, ten, pr))
			}
			if pr := findP(10); pr != nil {
				addProbe(rdRoleRefTerminalPKElision, "update elided 2nd-hop terminal-.id target p(10)", makeUnindexedUpdate(pTbl, ten, pr))
			}
		}
	}

	// 4. checkNoLink probes on DELETE FROM p WHERE id = 50.
	if stmt.kind == rdStmtDelete && len(t.incoming) > 0 {
		cRefTbl := c.tables["c_ref"]
		cLeadTbl := c.tables["c_lead"]
		cRefMatch := rdMakeFreshCRefRow(cRefTbl, ten, rdOutOfDomainValue(cRefTbl.columns[cRefTbl.colPos("k0")].kind, 5), rdOutOfDomainValue(cRefTbl.columns[cRefTbl.colPos("k1")].kind, 5), rdIntVal(50))
		addProbe(rdRoleCheckNoLinkMatch, "insert c_ref pointing to removed p(50)", rdMutation{
			kind: rdMutInsert, tenant: ten, table: "c_ref", sqls: []string{cRefTbl.insertSQL(cRefMatch)},
		})
		cLeadMatch := rdMakeFreshCLeadRow(cLeadTbl, ten, 50, 99)
		addProbe(rdRoleCheckNoLinkMatch, "insert c_lead pointing to removed p(50)", rdMutation{
			kind: rdMutInsert, tenant: ten, table: "c_lead", sqls: []string{cLeadTbl.insertSQL(cLeadMatch)},
		})
		cLeadAdj := rdMakeFreshCLeadRow(cLeadTbl, ten, 40, 99)
		addProbe(rdRoleCheckNoLinkAdjacentOrNull, "insert c_lead pointing to adjacent p(40)", rdMutation{
			kind: rdMutInsert, tenant: ten, table: "c_lead", sqls: []string{cLeadTbl.insertSQL(cLeadAdj)},
		})
		cRefNull := rdMakeFreshCRefRow(cRefTbl, ten, rdOutOfDomainValue(cRefTbl.columns[cRefTbl.colPos("k0")].kind, 6), rdOutOfDomainValue(cRefTbl.columns[cRefTbl.colPos("k1")].kind, 6), rdNullVal(sqltypes.Int64))
		addProbe(rdRoleCheckNoLinkAdjacentOrNull, "insert c_ref with NULL parent", rdMutation{
			kind: rdMutInsert, tenant: ten, table: "c_ref", sqls: []string{cRefTbl.insertSQL(cRefNull)},
		})
	}

	// 5. UNIQUE multi-NULL coexistence, non-NULL collision, and ON CONFLICT matched-row update.
	if stmt.kind == rdStmtInsert && stmt.table == "p" {
		u1Col, u2Col := t.colPos("u1"), t.colPos("u2")
		if stmt.insertRow[u1Col].null {
			otherNull := rdMakeFreshPRow(t, ten, 61, rdNullVal(t.columns[u1Col].kind), rdNullVal(t.columns[u2Col].kind))
			addProbe(rdRoleUniqueMultiNullCoexist, "concurrent insert with NULL UNIQUE u1", rdMutation{
				kind: rdMutInsert, tenant: ten, table: "p", sqls: []string{t.insertSQL(otherNull)},
			})
		} else {
			colliding := rdMakeFreshPRow(t, ten, 63, stmt.insertRow[u1Col], rdNullVal(t.columns[u2Col].kind))
			addProbe(rdRoleUniqueNonNullCollision, "concurrent insert colliding on non-NULL UNIQUE u1", rdMutation{
				kind: rdMutInsert, tenant: ten, table: "p", sqls: []string{t.insertSQL(colliding)},
			})
		}
	}
	if stmt.kind == rdStmtUpsert && stmt.table == "p" {
		if u, ok := t.uniqueByName(stmt.upsertKey); ok {
			uCol := u.columns[0]
			want := stmt.insertRow[uCol]
			for _, row := range rows {
				if row[uCol].equal(want) {
					addProbe(rdRoleUpsertOnConflictMatch, "update unindexed v on ON CONFLICT matched row", makeUnindexedUpdate(t, ten, row))
					break
				}
			}
		}
	}

	// 6. Overlay empty-chunk phantom guard.
	if sc.name == "overlay_empty_chunk_phantom" {
		xCol := t.colPos("x")
		ovVal := stmt.where.op.fixedVal
		ins := rdMakeFreshPRow(t, ten, 70, rdNullVal(t.columns[t.colPos("u1")].kind), rdNullVal(t.columns[t.colPos("u2")].kind))
		ins[xCol] = ovVal
		addProbe(rdRoleOverlayEmptyChunkPhantom, "concurrent insert matching emptied bitmap chunk", rdMutation{
			kind: rdMutInsert, tenant: ten, table: "p", sqls: []string{t.insertSQL(ins)},
		})
	}

	// 7. TRUNCATE TABLE probe (truncate ENFORCED child tables before parent p).
	if sc.name == "clead_pk_prefix" || sc.name == "proj_all_bitmap" || sc.name == "proj_ref_1hop" {
		sqls := []string{"TRUNCATE TABLE " + stmt.table}
		if stmt.table == "p" {
			sqls = []string{"TRUNCATE TABLE c_ref", "TRUNCATE TABLE c_lead", "TRUNCATE TABLE p"}
		}
		addProbe(rdRoleTruncateTable, "concurrent TRUNCATE TABLE "+stmt.table, rdMutation{
			kind: rdMutTruncateTable, tenant: ten, table: stmt.table, sqls: sqls,
		})
	}

	// 8. All 5 adjacent-tenant probes in ModeTenanted.
	if c.mode == rdModeTenanted && (stmt.crossTenant || sc.name == "proj_all_bitmap" || sc.name == "page_pk_fwd_first" || sc.name == "proj_ref_1hop" || sc.name == "clead_pk_prefix" || sc.name == "unique_nonnull_insert") {
		for _, nt := range c.tenants.neighbors() {
			nRows := c.seedRows[nt.id][t.name]
			if len(nRows) > 0 {
				addProbe(nt.role, fmt.Sprintf("update same key in neighbor tenant %s (%s)", nt.role, nt.id), makeUnindexedUpdate(t, nt.id, nRows[0]))
			}
		}
	}

	// 9. Columns read only by omitted OPTIONAL items.
	if cols := rdOmittedOnlyCols(t, stmt); len(cols) > 0 {
		hitRows, err := rdFilterMatchingRows(t, stmt.where, rows)
		if err != nil {
			return nil, err
		}
		var row []rdValue
		if len(hitRows) > 0 {
			row = hitRows[0]
		} else if len(rows) > 0 {
			row = rows[0]
		}
		for _, col := range cols {
			if row == nil {
				break
			}
			next := slices.Clone(row)
			kind := rdMutUpdateUnindexed
			_, indexed := t.bitmapIndexOn(col)
			switch {
			case col == t.tagsCol:
				next[col] = rdArrVal("z_none")
				kind = rdMutUpdateIndexedCol
			case indexed:
				next[col] = rdOutOfDomainValue(t.columns[col].kind, 4)
				kind = rdMutUpdateIndexedCol
			case slices.ContainsFunc(t.uniques, func(u rdUniqueDef) bool { return slices.Contains(u.columns, col) }):
				next[col] = rdOutOfDomainValue(t.columns[col].kind, 4)
				kind = rdMutUpdateUniqueCol
			case t.columns[col].kind == sqltypes.Int64:
				next[col] = rdIntVal(row[col].intV + 1)
			default:
				next[col] = rdOutOfDomainValue(t.columns[col].kind, 4)
			}
			oldPK := t.extractPK(row)
			addProbe(rdRoleOptionalOmittedColumn, "update "+t.columns[col].name+", read only by omitted OPTIONAL items", rdMutation{
				kind: kind, tenant: ten, table: t.name,
				sqls: []string{t.buildUpdateSQL(oldPK, []int{col}, next)}, oldPK: oldPK,
			})
		}
	}

	// 10. Dedicated reverse-bitmap and complementary-range probes so read-recording omissions flip results.
	if sc.name == "reverse_bitmap_narrow_and" {
		if stmt.where == nil || len(stmt.where.children) < 2 || len(stmt.where.children[1].bounds) == 0 {
			return nil, fmt.Errorf("reverse_bitmap_narrow_and: unexpected WHERE structure %+v", stmt.where)
		}
		xPred := stmt.where.children[0]
		targetY := stmt.where.children[1].bounds[0].op.fixedVal
		yCol := t.colPos("y")
		xRows, err := rdFilterMatchingRows(t, xPred, rows)
		if err != nil {
			return nil, err
		}
		hitRows, err := rdFilterMatchingRows(t, stmt.where, rows)
		if err != nil {
			return nil, err
		}
		added := false
		for _, row := range xRows {
			oldPK := t.extractPK(row)
			alreadyHit := slices.ContainsFunc(hitRows, func(hr []rdValue) bool {
				return slices.EqualFunc(t.extractPK(hr), oldPK, rdValue.equal)
			})
			if alreadyHit {
				continue
			}
			next := slices.Clone(row)
			next[yCol] = targetY
			addProbe(rdRoleRangeIn, "move excluded x-matching row y into range", rdMutation{
				kind: rdMutUpdateIndexedCol, tenant: ten, table: t.name,
				sqls: []string{t.buildUpdateSQL(oldPK, []int{yCol}, next)}, oldPK: oldPK,
			})
			added = true
			break
		}
		if !added {
			return nil, fmt.Errorf("reverse_bitmap_narrow_and: no excluded x-matching row found for %s", stmt.sql)
		}
	}
	if sc.name == "bitmap_not_eq_complementary" {
		xCol := t.colPos("x")
		ins := rdMakeFreshPRow(t, ten, 88, rdNullVal(t.columns[t.colPos("u1")].kind), rdNullVal(t.columns[t.colPos("u2")].kind))
		ins[xCol] = rdOutOfDomainValue(t.columns[xCol].kind, 5)
		addProbe(rdRoleRangeIn, "insert row in complementary non-NULL bitmap span", rdMutation{
			kind: rdMutInsert, tenant: ten, table: t.name, sqls: []string{t.insertSQL(ins)},
		})
	}

	// 11. General RangeIn / RangeOut / Delete / Insert probes for generated and multi-step scenarios.
	if len(probes) == 0 || sc.feature != rdFeatureFixed || sc.name == "overlay_min_step_attr" || sc.name == "clead_pk_prefix" {
		if err := rdSynthGeneralProbes(c, sc, checkOverlap, addProbe); err != nil {
			return nil, err
		}
	}
	return probes, nil
}

func isCoveringProj(p rdProjMode) bool {
	switch p {
	case rdProjCount, rdProjFixedAndTenant, rdProjPKOnly, rdProjCoveredReverseOrUnique, rdProjGroupByBarrier:
		return true
	case rdProjAll, rdProjRefMultiHop, rdProjRefTerminalPK:
		return false
	}
	return false
}

func pickCoveredCol(t *rdTableDef, stmt *rdStmtSpec, explainRows []plan.Read) (int, rdMutationKind) {
	for _, er := range explainRows {
		if er.Object != t.name {
			continue
		}
		if er.KeyType == "UNIQUE" {
			if u, ok := t.uniqueByName(er.KeyName); ok && len(u.columns) > 0 {
				return u.columns[0], rdMutUpdateUniqueCol
			}
		}
	}
	if stmt.proj == rdProjCoveredReverseOrUnique && len(stmt.projCols) > 0 {
		for _, col := range stmt.projCols {
			if _, ok := t.bitmapIndexOn(col); ok {
				return col, rdMutUpdateIndexedCol
			}
		}
	}
	if len(stmt.orderBy) > 0 && stmt.orderBy[0].col >= 0 {
		if _, ok := t.bitmapIndexOn(stmt.orderBy[0].col); ok {
			return stmt.orderBy[0].col, rdMutUpdateIndexedCol
		}
	}
	if len(t.extraScalars) > 0 {
		return t.extraScalars[0], rdMutUpdateIndexedCol
	}
	return -1, rdMutUpdateUnindexed
}

func rdSynthGeneralProbes(
	c *rdCluster,
	sc *rdScenario,
	checkOverlap func(rdMutation) (bool, error),
	addProbe func(rdBoundaryRole, string, rdMutation),
) error {
	if checkOverlap == nil {
		return nil
	}
	src := sc.src
	ten := sc.tenant
	t := c.tables[sc.target.table]
	rows := c.seedRows[ten][t.name]

	var cands []rdMutation
	for _, row := range rows {
		oldPK := t.extractPK(row)
		nextV := slices.Clone(row)
		nextV[t.vCol] = rdIntVal(row[t.vCol].intV + 1)
		cands = append(cands, rdMutation{
			kind: rdMutUpdateUnindexed, tenant: ten, table: t.name,
			sqls: []string{t.buildUpdateSQL(oldPK, []int{t.vCol}, nextV)}, oldPK: oldPK,
		})
		if len(t.extraScalars) > 0 {
			col := choice.Pick(src, t.extraScalars)
			nextI := slices.Clone(row)
			nv := choice.Pick(src, rdSeedDomains.Get(t.columns[col].kind))
			if nv.equal(row[col]) {
				nv = rdOutOfDomainValue(t.columns[col].kind, 7)
			}
			nextI[col] = nv
			cands = append(cands, rdMutation{
				kind: rdMutUpdateIndexedCol, tenant: ten, table: t.name,
				sqls: []string{t.buildUpdateSQL(oldPK, []int{col}, nextI)}, oldPK: oldPK,
			})
		}
		if len(t.indexes) == 0 && len(t.uniques) > 0 {
			col := t.uniques[0].columns[0]
			nextU := slices.Clone(row)
			nextU[col] = rdOutOfDomainValue(t.columns[col].kind, 7)
			cands = append(cands, rdMutation{
				kind: rdMutUpdateUniqueCol, tenant: ten, table: t.name,
				sqls: []string{t.buildUpdateSQL(oldPK, []int{col}, nextU)}, oldPK: oldPK,
			})
			if w := t.colPos("w"); w >= 0 {
				nextW := slices.Clone(row)
				nextW[w] = choice.Pick(src, rdSeedDomains.Get(t.columns[w].kind))
				if !nextW[w].equal(row[w]) {
					cands = append(cands, rdMutation{
						kind: rdMutUpdateUnindexed, tenant: ten, table: t.name,
						sqls: []string{t.buildUpdateSQL(oldPK, []int{w}, nextW)}, oldPK: oldPK,
					})
				}
			}
		}
		if t.tagsCol >= 0 {
			nextT := slices.Clone(row)
			nextT[t.tagsCol] = rdDrawTagArray(src, rdTagConstants)
			if !nextT[t.tagsCol].equal(row[t.tagsCol]) {
				cands = append(cands, rdMutation{
					kind: rdMutUpdateIndexedCol, tenant: ten, table: t.name,
					sqls: []string{t.buildUpdateSQL(oldPK, []int{t.tagsCol}, nextT)}, oldPK: oldPK,
				})
			}
		}
		// Only propose deleting p(50) (unreferenced) or rows from child/nb tables.
		if t.name != "p" || oldPK[0].intV == 50 {
			cands = append(cands, rdMutation{
				kind: rdMutDelete, tenant: ten, table: t.name,
				sqls: []string{t.buildDeleteSQL(oldPK)}, oldPK: oldPK,
			})
		}
	}
	for attempt := range 2 {
		var ins []rdValue
		switch t.name {
		case "p":
			ins = rdMakeFreshPRow(t, ten, 80+int64(attempt), rdNullVal(t.columns[t.colPos("u1")].kind), rdNullVal(t.columns[t.colPos("u2")].kind))
		case "c_ref":
			ins = rdMakeFreshCRefRow(t, ten, rdOutOfDomainValue(t.columns[t.colPos("k0")].kind, 8+attempt), rdOutOfDomainValue(t.columns[t.colPos("k1")].kind, 8+attempt), rdNullVal(sqltypes.Int64))
		case "c_lead":
			ins = rdMakeFreshCLeadRow(t, ten, 50, 80+int64(attempt))
		case "nb":
			u := rdNullVal(t.columns[t.colPos("u")].kind)
			if attempt == 1 {
				u = rdOutOfDomainValue(u.kind, 9)
			}
			ins = rdMakeFreshNBRow(t, ten, 80+int64(attempt), u)
		}
		if ins != nil {
			for _, col := range t.extraScalars {
				if attempt == 0 {
					ins[col] = choice.Pick(src, rdSeedDomains.Get(t.columns[col].kind))
				} else {
					ins[col] = rdOutOfDomainValue(t.columns[col].kind, 9)
				}
			}
			if t.tagsCol >= 0 {
				if attempt == 0 {
					ins[t.tagsCol] = rdArrVal("p", "q")
				} else {
					ins[t.tagsCol] = rdArrVal("z_none")
				}
			}
			cands = append(cands, rdMutation{
				kind: rdMutInsert, tenant: ten, table: t.name, sqls: []string{t.insertSQL(ins)},
			})
		}
	}

	type group struct{ in, out bool }
	var groups [2]group
	for _, m := range cands {
		g := &groups[0]
		if m.kind == rdMutUpdateIndexedCol || m.kind == rdMutUpdateUniqueCol || m.kind == rdMutInsert {
			g = &groups[1]
		}
		if g.in && g.out {
			continue
		}
		ov, err := checkOverlap(m)
		if err != nil {
			return fmt.Errorf("checkOverlap(%s): %w", m.sqls, err)
		}
		if ov && !g.in {
			addProbe(rdRoleRangeIn, "general in-range "+m.kind.String(), m)
			g.in = true
		} else if !ov && !g.out {
			addProbe(rdRoleRangeOut, "general out-of-range "+m.kind.String(), m)
			g.out = true
		}
	}
	return nil
}

func rdTypesToRDValues(t *testing.T, cols []types.Type, rows [][]types.Value) [][]rdValue {
	t.Helper()
	out := make([][]rdValue, len(rows))
	for i, r := range rows {
		row := make([]rdValue, len(r))
		for j, v := range r {
			k, ok := cols[j].ValueType().Kind().SQLType()
			if !ok {
				t.Fatalf("unsupported column type %s", cols[j])
			}
			row[j] = rdFromTypesValue(t, k, v)
		}
		out[i] = row
	}
	return out
}

type rdTableIDDecoderFn func(key []byte, tenantTypeID ids.TenantTypeID) (ids.ObjectID, error)

type rdTableIDDecoders struct{}

func (rdTableIDDecoders) TableRow() rdTableIDDecoderFn {
	return func(k []byte, tt ids.TenantTypeID) (ids.ObjectID, error) {
		tid, _, _, err := tablekey.DecodeTableRowPrefix(k, tt)
		return tid, err
	}
}
func (rdTableIDDecoders) IndexEntry() rdTableIDDecoderFn {
	return func(k []byte, tt ids.TenantTypeID) (ids.ObjectID, error) {
		tid, _, _, _, err := tablekey.DecodeIndexEntryPrefix(k, tt)
		return tid, err
	}
}
func (rdTableIDDecoders) UniqueEntry() rdTableIDDecoderFn {
	return func(k []byte, tt ids.TenantTypeID) (ids.ObjectID, error) {
		tid, _, _, _, err := tablekey.DecodeUniqueEntryPrefix(k, tt)
		return tid, err
	}
}
func (rdTableIDDecoders) RowIdMap() rdTableIDDecoderFn {
	return func(k []byte, tt ids.TenantTypeID) (ids.ObjectID, error) {
		tid, _, _, err := tablekey.DecodeRowIdMapPrefix(k, tt)
		return tid, err
	}
}
func (rdTableIDDecoders) AutoIncrement() rdTableIDDecoderFn     { return nil }
func (rdTableIDDecoders) ColumnarPart() rdTableIDDecoderFn      { return nil }
func (rdTableIDDecoders) ColumnarWatermark() rdTableIDDecoderFn { return nil }
func (rdTableIDDecoders) RowIdCounter() rdTableIDDecoderFn      { return nil }
func (rdTableIDDecoders) ColumnarMark() rdTableIDDecoderFn      { return nil }
func (rdTableIDDecoders) RowCell() rdTableIDDecoderFn           { return nil }

func (h *rdHarness) tableNameOfKey(key []byte, kind keys.Kind) (string, bool) {
	dec, ok := tablekey.MatchKind(kind, rdTableIDDecoders{})
	if !ok || dec == nil {
		return "", false
	}
	for id, tbl := range h.tablesByID {
		tid, err := dec(key, tbl.TenantTypeID())
		if err == nil && tid == id {
			return h.idToName[id], true
		}
	}
	return "", false
}

func rdSpanContainsRange(sp keyspace.Span, rr commitrequest.Range) bool {
	if bytes.Compare(rr.Lower, sp.Start) < 0 {
		return false
	}
	if sp.End != nil && bytes.Compare(rr.Lower, sp.End) >= 0 {
		return false
	}
	if rr.Upper != nil {
		if bytes.Compare(rr.Upper, rr.Lower) <= 0 {
			return false
		}
		if sp.End != nil && bytes.Compare(rr.Upper, sp.End) > 0 {
			return false
		}
	} else if sp.End != nil {
		return false
	}
	return true
}

type rdReadSpanCheckFn func(tbl *catalog.Table, rr commitrequest.Range, name catalog.ReadName, scope keyspace.Scope, kt keyspace.Tenant, isAll bool) (keyspace.Span, bool, string)

type rdReadSpanChecks struct{}

func (rdReadSpanChecks) TableRow() rdReadSpanCheckFn {
	return func(tbl *catalog.Table, rr commitrequest.Range, _ catalog.ReadName, scope keyspace.Scope, _ keyspace.Tenant, _ bool) (keyspace.Span, bool, string) {
		sp, err := tablekey.TableRowSpan(tbl.ID, scope)
		if err != nil {
			return keyspace.Span{}, false, fmt.Sprintf("TableRowSpan: %v", err)
		}
		return sp, rr.ReverseRows != nil, ""
	}
}
func (rdReadSpanChecks) RowIdMap() rdReadSpanCheckFn {
	return func(tbl *catalog.Table, rr commitrequest.Range, _ catalog.ReadName, scope keyspace.Scope, _ keyspace.Tenant, _ bool) (keyspace.Span, bool, string) {
		sp, err := tablekey.RowIdMapSpan(tbl.ID, scope)
		if err != nil {
			return keyspace.Span{}, false, fmt.Sprintf("RowIdMapSpan: %v", err)
		}
		return sp, rr.ReverseRows != nil, ""
	}
}
func (rdReadSpanChecks) IndexEntry() rdReadSpanCheckFn {
	return func(tbl *catalog.Table, rr commitrequest.Range, name catalog.ReadName, scope keyspace.Scope, kt keyspace.Tenant, isAll bool) (keyspace.Span, bool, string) {
		var (
			gotTID  ids.ObjectID
			gotIdx  ids.IndexID
			rest    []byte
			decoded bool
			err     error
		)
		isRev := rr.ReverseRows != nil
		if !isAll {
			gotTID, gotIdx, _, rest, err = tablekey.DecodeIndexEntryPrefix(rr.Lower, tbl.TenantTypeID())
			if err != nil {
				return keyspace.Span{}, isRev, fmt.Sprintf("DecodeIndexEntryPrefix(%x): %v", rr.Lower, err)
			}
			decoded = true
			if gotTID != tbl.ID {
				return keyspace.Span{}, isRev, fmt.Sprintf("index_entry tableID=%d want %d for %+v", gotTID, tbl.ID, name)
			}
			if len(rest) == 0 || (rest[0] != 0x00 && rest[0] != 0x01) {
				return keyspace.Span{}, isRev, fmt.Sprintf("index_entry missing valid direction byte in %x for %+v", rr.Lower, name)
			}
			if rest[0] == 0x01 {
				isRev = true
			} else if rr.ReverseRows != nil {
				return keyspace.Span{}, isRev, fmt.Sprintf("ReverseRows set on forward (0x00) index_entry %x for %+v", rr.Lower, name)
			}
		}
		wantIdx := gotIdx
		hasRowID := false
		if decoded && len(rest) > 1 {
			_, hasRowID = tablekey.DecodeBitmapReverseSuffix(rest[1:])
		}
		// RowSource attributes 0x01 point reads of covered/link/residual columns
		// to the scan's primary ReadSource; forward (0x00) spans, non-point 0x01
		// ranges, and ReverseRows bitmap sets must match name.KeyName's exact index ID
		// (and are forbidden under PRIMARY_KEY).
		isReversePoint := decoded && isRev && rr.ReverseRows == nil && rdIsPointRange(rr) && hasRowID
		validIdx := decoded && slices.ContainsFunc(tbl.Indexes, func(ix catalog.Index) bool { return ix.ID == gotIdx })
		switch name.KeyType {
		case "INDEX":
			idxID, ok := rdTableIndexID(tbl, name.KeyName)
			if !ok {
				return keyspace.Span{}, isRev, fmt.Sprintf("index %q not found on table %s", name.KeyName, name.Object)
			}
			if isReversePoint {
				if !validIdx {
					return keyspace.Span{}, isRev, fmt.Sprintf("reverse point index_entry %x has invalid indexID %d for %+v", rr.Lower, gotIdx, name)
				}
			} else if decoded && gotIdx != idxID {
				return keyspace.Span{}, isRev, fmt.Sprintf("index_entry (rev=%t,dir=0x%02x,rr=%t,point=%t) indexID=%d want %d (%s) for %+v", isRev, rest[0], rr.ReverseRows != nil, rdIsPointRange(rr), gotIdx, idxID, name.KeyName, name)
			} else {
				wantIdx = idxID
			}
		case "PRIMARY_KEY":
			if !isReversePoint || !validIdx {
				return keyspace.Span{}, isRev, fmt.Sprintf("PRIMARY_KEY index_entry %x (rev=%t,rr=%t,point=%t) must be a 0x01 point read of a valid index for %+v", rr.Lower, isRev, rr.ReverseRows != nil, rdIsPointRange(rr), name)
			}
		default:
			if !validIdx {
				return keyspace.Span{}, isRev, fmt.Sprintf("index_entry %x has invalid indexID for %+v", rr.Lower, name)
			}
		}
		var expSpan keyspace.Span
		switch {
		case isAll:
			expSpan, err = tablekey.IndexEntrySpan(tbl.ID, wantIdx, scope)
		case isRev:
			expSpan, err = tablekey.BitmapReverseSpan(tbl.ID, wantIdx, kt)
		default:
			expSpan, err = tablekey.BitmapForwardSpan(tbl.ID, wantIdx, kt)
		}
		if err != nil {
			return keyspace.Span{}, isRev, fmt.Sprintf("index span: %v", err)
		}
		return expSpan, isRev, ""
	}
}
func (rdReadSpanChecks) UniqueEntry() rdReadSpanCheckFn {
	return func(tbl *catalog.Table, rr commitrequest.Range, name catalog.ReadName, scope keyspace.Scope, _ keyspace.Tenant, isAll bool) (keyspace.Span, bool, string) {
		if name.KeyType != "UNIQUE" {
			return keyspace.Span{}, false, fmt.Sprintf("unique_entry not allowed for keyType %q in %+v", name.KeyType, name)
		}
		cid, ok := rdTableUniqueID(tbl, name.KeyName)
		if !ok {
			return keyspace.Span{}, false, fmt.Sprintf("unique constraint %q not found on table %s", name.KeyName, name.Object)
		}
		if !isAll {
			gotTID, gotCID, _, _, err := tablekey.DecodeUniqueEntryPrefix(rr.Lower, tbl.TenantTypeID())
			if err != nil {
				return keyspace.Span{}, false, fmt.Sprintf("DecodeUniqueEntryPrefix(%x): %v", rr.Lower, err)
			}
			if gotTID != tbl.ID || gotCID != cid {
				return keyspace.Span{}, false, fmt.Sprintf("unique_entry (table=%d,cid=%d) want (%d,%d) for %+v", gotTID, gotCID, tbl.ID, cid, name)
			}
		}
		expSpan, err := tablekey.UniqueEntrySpan(tbl.ID, cid, scope)
		if err != nil {
			return keyspace.Span{}, false, fmt.Sprintf("UniqueEntrySpan: %v", err)
		}
		return expSpan, rr.ReverseRows != nil, ""
	}
}
func (rdReadSpanChecks) AutoIncrement() rdReadSpanCheckFn     { return nil }
func (rdReadSpanChecks) ColumnarPart() rdReadSpanCheckFn      { return nil }
func (rdReadSpanChecks) ColumnarWatermark() rdReadSpanCheckFn { return nil }
func (rdReadSpanChecks) RowIdCounter() rdReadSpanCheckFn      { return nil }
func (rdReadSpanChecks) ColumnarMark() rdReadSpanCheckFn      { return nil }
func (rdReadSpanChecks) RowCell() rdReadSpanCheckFn           { return nil }

func (h *rdHarness) verifyReadSpan(rr commitrequest.Range, kind keys.Kind, name catalog.ReadName, sc *rdScenario) string {
	tbl, ok := h.catalogTableByName(name.Object)
	if !ok {
		return fmt.Sprintf("unknown table %q in source %+v", name.Object, name)
	}
	var (
		scope keyspace.Scope
		kt    keyspace.Tenant
		isAll bool
	)
	if sc.target.crossTenant {
		scope = keyspace.AllTenants()
		isAll = true
	} else if tbl.HasTenant() {
		kt = keyspace.ForTenant(tbl.TenantTypeID(), sc.tenant)
		scope = kt.Scope()
	} else {
		kt = keyspace.NoTenant()
		scope = kt.Scope()
	}
	check, ok := tablekey.MatchKind(kind, rdReadSpanChecks{})
	if !ok || check == nil {
		if !rdKeyspaceAllowed(name.KeyType, kind, rr.ReverseRows != nil) {
			return fmt.Sprintf("keyspace kind=%v (rev=%t) not allowed for source %+v", kind, rr.ReverseRows != nil, name)
		}
		return ""
	}
	expSpan, isRev, msg := check(tbl, rr, name, scope, kt, isAll)
	if msg != "" {
		return msg
	}
	if !rdKeyspaceAllowed(name.KeyType, kind, isRev) {
		return fmt.Sprintf("keyspace kind=%v (rev=%t) not allowed for source %+v", kind, isRev, name)
	}
	if !rdSpanContainsRange(expSpan, rr) {
		return fmt.Sprintf("range [%x, %x) escapes expected span [%x, %x) for %+v", rr.Lower, rr.Upper, expSpan.Start, expSpan.End, name)
	}
	return ""
}

func rdTableIndexID(tbl *catalog.Table, colName string) (ids.IndexID, bool) {
	for _, ix := range tbl.Indexes {
		if pos, ok := tbl.ColumnIndex(ix.Column); ok && tbl.Columns[pos].Name == colName {
			return ix.ID, true
		}
	}
	return 0, false
}

func rdTableUniqueID(tbl *catalog.Table, name string) (ids.ConstraintID, bool) {
	for _, u := range tbl.Uniques {
		if u.Name == name {
			return u.ID, true
		}
	}
	return 0, false
}
