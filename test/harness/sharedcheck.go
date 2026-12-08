package harness

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// errSharedOrderCycle reports that cross-shard SHARED linearization edges form
// a cycle with per-shard commit order or Meta catalog epoch boundaries.
var errSharedOrderCycle = errors.New("committed cross-shard SHARED dependencies form a cycle")

// sharedSnap identifies a matched cross-shard snapshot for a tenanted read
// that touched a SHARED table.
type sharedSnap struct {
	meta   logentry.LSN
	tenant logentry.LSN
	shard0 logentry.LSN
}

// lowerShard0Before returns the highest Shard 0 commit LSN seen so far whose
// operation (or any retried send of its key group) succeeded before operation
// opIdx started.
func (c *txChecker) lowerShard0Before(opIdx int) logentry.LSN {
	start := c.started(opIdx)
	var lower logentry.LSN
	for _, gLSN := range c.shard0LSNs {
		gOp, ok := c.commitOp[gLSN]
		if !ok {
			continue
		}
		for _, d := range c.sends(gOp) {
			if c.ops[d].Outcome == OK && len(c.committed[d]) == 1 && c.ops[d].Ended >= 0 && c.ops[d].Ended <= start {
				lower = max(lower, gLSN)
				break
			}
		}
	}
	return lower
}

// entryReadsMatch reports whether the non-paginated entry reads recorded since
// before agree with the client's response for operation i.
func (c *txChecker) entryReadsMatch(before checkMark, i int) bool {
	op := c.ops[i]
	if op.Outcome != OK || replayed(op) || len(c.committed[i]) != 1 {
		return true
	}
	got := results(op)
	if len(got) == 0 {
		return true
	}
	for _, rc := range c.entryReads[before.reads:] {
		if rc.step >= len(got) {
			continue
		}
		if seen := resultSet(got[rc.step].Rows); !rc.res.gives(seen) {
			return false
		}
	}
	return true
}

// stmtReadTables collects the table names read by s (including subqueries).
func stmtReadTables(s syntax.Statement, add func(string)) {
	addQuery := func(q *syntax.Query) {
		if q == nil {
			return
		}
		_ = queryTables(q, nil, add)
	}
	addExpr := func(e syntax.Expr) {
		if e == nil {
			return
		}
		_ = exprQueries(e, func(sub *syntax.Query) error {
			return queryTables(sub, nil, add)
		})
	}
	switch s := s.(type) {
	case *syntax.Query:
		addQuery(s)
	case *syntax.Insert:
		addQuery(s.Query)
		for _, row := range s.Values {
			for _, e := range row {
				addExpr(e)
			}
		}
		for _, it := range s.Returning {
			addExpr(it.Expr)
		}
	case *syntax.Update:
		for _, a := range s.Set {
			addExpr(a.Value)
		}
		addExpr(s.Where)
		for _, it := range s.Returning {
			addExpr(it.Expr)
		}
	case *syntax.Delete:
		addExpr(s.Where)
		for _, it := range s.Returning {
			addExpr(it.Expr)
		}
	}
}

// opReadsShared reports whether any statement of operation i reads a SHARED table.
func (c *txChecker) opReadsShared(i int) bool {
	found := false
	for _, s := range c.statements[i] {
		stmtReadTables(s, func(name string) {
			if found {
				return
			}
			for _, linked := range c.model.linked([]string{name}) {
				if id, ok := c.model.names[linked]; ok {
					if t := c.model.tables[id]; t != nil && t.Shared {
						found = true
						return
					}
				}
			}
		})
	}
	return found
}

// sharedCommitCandidates returns the candidate Shard 0 states of the SHARED
// reads of the Data Shard commit at lsn on sid, newest first: the LSNs of the
// Shard 0 commits and of the catalog-changing Meta commits that are before lsn
// and not before c.maxSharedLSN[sid]. A Meta commit stands for Shard 0 right
// after it syncs that catalog change. The commit reads SHARED tables at the
// Shard 0 state of its snapshot, and its conflict check covers them up to the
// Shard 0 state at its commit. Shard 0 syncs a catalog change apart from the
// Data Shard, so both states can be in an earlier catalog epoch than the
// commit.
func (c *txChecker) sharedCommitCandidates(sid string, lsn logentry.LSN) []logentry.LSN {
	minS0 := c.maxSharedLSN[sid]
	if minS0 >= lsn {
		return nil
	}
	set := map[logentry.LSN]bool{}
	if minS0 > 0 {
		set[minS0] = true
	}
	for _, gLSN := range slices.Concat(c.shard0LSNs, c.metaLSNs) {
		if gLSN >= minS0 && gLSN < lsn {
			set[gLSN] = true
		}
	}
	out := slices.Collect(maps.Keys(set))
	slices.Sort(out)
	slices.Reverse(out)
	return out
}

// recordSharedSeen updates cross-shard Shard 0 lower bounds and linearization
// metadata after commit lsn of operation i succeeded on Data Shard sid.
func (c *txChecker) recordSharedSeen(lsn logentry.LSN, i int, sharedLSN logentry.LSN) {
	if !c.multiShard {
		return
	}
	sid := c.shardOf[lsn]
	if sid == "" || sid == shardmap.MetaID || sid == shardmap.GlobalID {
		return
	}
	if sharedLSN != 0 {
		c.sharedLinearize[lsn] = sharedLSN
		c.maxSharedLSN[sid] = max(c.maxSharedLSN[sid], sharedLSN)
		c.sharedSeen[lsn] = sharedLSN
		return
	}
	if !c.opReadsShared(i) {
		return
	}
	var seen logentry.LSN
	for _, s := range c.statements[i] {
		stmtReadTables(s, func(name string) {
			for _, linked := range c.model.linked([]string{name}) {
				v := c.model.version(linked, lsn)
				if v.table != nil && v.table.Shared && v.lsn > seen {
					seen = v.lsn
				}
			}
		})
	}
	if seen > 0 {
		c.maxSharedLSN[sid] = max(c.maxSharedLSN[sid], seen)
		c.sharedSeen[lsn] = seen
	}
}

// obsReadsShared reports whether any observation in obs touches a SHARED table.
func (c *txChecker) obsReadsShared(obs []observation) bool {
	for _, o := range obs {
		for _, name := range c.model.linked(o.spec.tables) {
			if t := c.latestTable(name); t != nil && t.Shared {
				return true
			}
		}
	}
	return false
}

// isMetaEpoch reports whether lsn is a catalog-changing Meta commit recorded
// in c.metaLSNs.
func (c *txChecker) isMetaEpoch(lsn logentry.LSN) bool {
	_, found := slices.BinarySearch(c.metaLSNs, lsn)
	return found
}

// metaEpochAt returns the latest catalog-changing Meta commit LSN at or before
// lsn, or 0 if none exists.
func (c *txChecker) metaEpochAt(lsn logentry.LSN) logentry.LSN {
	var epoch logentry.LSN
	for _, ml := range c.metaLSNs {
		if ml > lsn {
			break
		}
		epoch = ml
	}
	return epoch
}

// nextMetaLSN returns the first catalog-changing Meta commit LSN strictly
// greater than mLSN, or math.MaxUint64 if mLSN is at or after the last one.
func (c *txChecker) nextMetaLSN(mLSN logentry.LSN) logentry.LSN {
	for _, ml := range c.metaLSNs {
		if ml > mLSN {
			return ml
		}
	}
	return logentry.LSN(math.MaxUint64)
}

// lastShardLSNBefore returns the highest commit LSN on shardID strictly less
// than limit, or 0 if none exists.
func (c *txChecker) lastShardLSNBefore(shardID string, limit logentry.LSN) logentry.LSN {
	var best logentry.LSN
	for _, lsn := range c.lsns {
		if lsn >= limit {
			break
		}
		if c.shardOf[lsn] == shardID {
			best = lsn
		}
	}
	return best
}

// shardCausalFloorAt returns the highest Shard 0 commit LSN causally preceding
// or observed by any commit on sid at or before tLSN.
func (c *txChecker) shardCausalFloorAt(sid string, tLSN logentry.LSN) logentry.LSN {
	var floor logentry.LSN
	for _, lsn := range c.lsns {
		if lsn > tLSN {
			break
		}
		if c.shardOf[lsn] == sid {
			floor = max(floor, c.shardCausalFloor[lsn])
		}
	}
	return floor
}

// tenantCausalFloor returns the highest commit LSN on sid that causally
// preceded Shard 0 commit s0LSN (i.e. succeeded in done before s0LSN or any
// earlier Shard 0 commit started).
func (c *txChecker) tenantCausalFloor(sid string, s0LSN logentry.LSN, done []int) logentry.LSN {
	if s0LSN == 0 {
		return 0
	}
	var floor logentry.LSN
	for _, gLSN := range c.shard0LSNs {
		if gLSN > s0LSN {
			break
		}
		gOp, ok := c.commitOp[gLSN]
		if !ok {
			continue
		}
		gStart := c.started(gOp)
		for _, d := range done {
			if c.ops[d].Ended > gStart {
				break
			}
			if at := c.committed[d][0]; c.shardOf[at] == sid {
				floor = max(floor, at)
			}
		}
	}
	return floor
}

// commitDoneEnd maps each committed LSN to the earliest Ended index of an
// operation in done that returned OK for that commit.
func (c *txChecker) commitDoneEnd(done []int) map[logentry.LSN]int {
	out := make(map[logentry.LSN]int, len(done))
	for _, d := range done {
		lsn := c.committed[d][0]
		if prev, ok := out[lsn]; !ok || c.ops[d].Ended < prev {
			out[lsn] = c.ops[d].Ended
		}
	}
	return out
}

// shardLSNInterval is a contiguous sequence of valid commit LSNs on one shard
// that produce an identical state on the tables touched by a read.
type shardLSNInterval struct {
	lsns []logentry.LSN
}

// leastAtOrAbove returns the smallest LSN in iv.lsns that is >= target, or
// (0, false) if target exceeds the interval.
func (iv shardLSNInterval) leastAtOrAbove(target logentry.LSN) (logentry.LSN, bool) {
	idx, _ := slices.BinarySearch(iv.lsns, target)
	if idx >= len(iv.lsns) {
		return 0, false
	}
	return iv.lsns[idx], true
}

// matchTenantSharedIn checks whether a tenanted read that touches a SHARED
// table matches a same-epoch, causally consistent pair of snapshots
// (tenantShardLSN, shard0LSN) within each shard's real-time window, preserving
// TX-3 causality and TX-4 read-after-write visibility on both shards.
func (c *txChecker) matchTenantSharedIn(i int, obs []observation, done []int) (sharedSnap, bool, error) {
	const maxPairs = 4096
	sm := shardmap.Default()
	tn := c.ops[i].Request.Tenant
	sid := sm.ShardForTenant(tn)
	opEnd := c.ops[i].Ended

	touched := map[string]bool{}
	for _, o := range obs {
		for _, name := range c.model.linked(o.spec.tables) {
			touched[name] = true
		}
	}
	touchedNames := slices.Collect(maps.Keys(touched))
	slices.Sort(touchedNames)

	loM, hiM := c.shardWindow(i, done, shardmap.MetaID)
	metaSet := map[logentry.LSN]bool{c.metaEpochAt(loM): true}
	for _, ml := range c.metaLSNs {
		if ml <= loM || ml > hiM {
			continue
		}
		if j, ok := c.commitOp[ml]; ok && opEnd >= 0 && c.started(j) > opEnd {
			break
		}
		metaSet[ml] = true
	}
	metaCands := slices.Collect(maps.Keys(metaSet))
	slices.Sort(metaCands)

	lo0, hi0 := c.shardWindow(i, done, shardmap.GlobalID)
	loT, hiT := c.shardWindow(i, done, sid)

	// shardIntervals partitions all valid LSNs of shardID in [sLo, sHi] into
	// intervals with identical state on touchedNames (for tenant tn on sid,
	// and for SHARED tables on GlobalID), keeping every intermediate shard LSN
	// so causal floors on unrelated tables or idempotent writes are satisfied.
	shardIntervals := func(shardID string, mLSN, sLo, sHi logentry.LSN) []shardLSNInterval {
		if sLo > sHi {
			return nil
		}
		changeSet := map[logentry.LSN]bool{}
		for _, name := range touchedNames {
			for _, v := range c.model.versions[name] {
				if v.lsn > sLo && v.lsn <= sHi && c.shardOf[v.lsn] == shardID {
					changeSet[v.lsn] = true
				}
			}
		}
		fingerprint := func(lsn logentry.LSN) string {
			var b strings.Builder
			for _, name := range touchedNames {
				v := c.model.version(name, lsn)
				mv := c.model.version(name, mLSN)
				b.WriteString(name)
				if v.table == nil {
					b.WriteString("=nil;")
					continue
				}
				if mv.table != nil && v.table == mv.table {
					b.WriteString("=s:")
				} else {
					b.WriteString("=p:")
				}
				if shardID == shardmap.GlobalID {
					if v.table.Shared {
						for _, kr := range v.keyed("") {
							b.WriteString(rowText(kr.row))
							b.WriteByte(',')
						}
					}
				} else if v.table.HasTenant() {
					for _, kr := range v.keyed(tn) {
						b.WriteString(rowText(kr.row))
						b.WriteByte(',')
					}
				}
				b.WriteByte(';')
			}
			return b.String()
		}

		out := []shardLSNInterval{{lsns: []logentry.LSN{sLo}}}
		curFP := fingerprint(sLo)
		for _, lsn := range c.lsns {
			if lsn <= sLo {
				continue
			}
			if lsn > sHi {
				break
			}
			if c.shardOf[lsn] != shardID {
				continue
			}
			if j, ok := c.commitOp[lsn]; ok && opEnd >= 0 && c.started(j) > opEnd {
				break
			}
			if !changeSet[lsn] {
				out[len(out)-1].lsns = append(out[len(out)-1].lsns, lsn)
				continue
			}
			fp := fingerprint(lsn)
			if fp == curFP {
				out[len(out)-1].lsns = append(out[len(out)-1].lsns, lsn)
				continue
			}
			curFP = fp
			out = append(out, shardLSNInterval{lsns: []logentry.LSN{lsn}})
		}
		return out
	}

	// causalWitness finds the least fixed point (tLSN, s0LSN) in tInt × s0Int
	// satisfying s0LSN >= shardCausalFloorAt(sid, tLSN) and
	// tLSN >= tenantCausalFloor(sid, s0LSN, done). Because both floors are
	// monotonically non-decreasing, a least fixed point exists iff any valid
	// pair exists in tInt × s0Int.
	causalWitness := func(tInt, s0Int shardLSNInterval) (logentry.LSN, logentry.LSN, bool) {
		t := tInt.lsns[0]
		s0 := s0Int.lsns[0]
		for {
			needS0 := max(s0, c.shardCausalFloorAt(sid, t))
			nextS0, ok := s0Int.leastAtOrAbove(needS0)
			if !ok {
				return 0, 0, false
			}
			needT := max(t, c.tenantCausalFloor(sid, nextS0, done))
			nextT, ok := tInt.leastAtOrAbove(needT)
			if !ok {
				return 0, 0, false
			}
			if nextS0 == s0 && nextT == t {
				return t, s0, true
			}
			t, s0 = nextT, nextS0
		}
	}

	evals := 0
	for _, mLSN := range metaCands {
		nextM := c.nextMetaLSN(mLSN)
		floorT := c.lastShardLSNBefore(sid, mLSN)
		floor0 := c.lastShardLSNBefore(shardmap.GlobalID, mLSN)
		tInts := shardIntervals(sid, mLSN, max(loT, floorT), min(hiT, nextM-1))
		if len(tInts) == 0 {
			continue
		}
		s0Ints := shardIntervals(shardmap.GlobalID, mLSN, max(lo0, floor0), min(hi0, nextM-1))
		if len(s0Ints) == 0 {
			continue
		}
		for _, tInt := range tInts {
			for _, s0Int := range s0Ints {
				tLSN, s0LSN, ok := causalWitness(tInt, s0Int)
				if !ok {
					continue
				}
				if evals >= maxPairs {
					return sharedSnap{}, false, nil
				}
				evals++
				matched, err := c.model.matchesWithSource(obs, func(reqTn string) source {
					return c.model.tenantSharedSource(mLSN, tLSN, s0LSN, reqTn)
				}, 0, c.tokenBounds)
				if err != nil {
					return sharedSnap{}, false, err
				}
				if matched {
					return sharedSnap{meta: mLSN, tenant: tLSN, shard0: s0LSN}, true, nil
				}
			}
		}
	}
	return sharedSnap{}, false, nil
}

// tenantSharedSource returns a table source serving SHARED tables from s0LSN
// and tenant-partitioned tables from tLSN, using catalog definitions from mLSN.
func (m *txModel) tenantSharedSource(mLSN, tLSN, s0LSN logentry.LSN, tn string) source {
	return func(name string) (*catalog.Table, []keyedRow, error) {
		mv := m.version(name, mLSN)
		if mv.table == nil {
			return nil, nil, fmt.Errorf("%w %s", errNoTable, name)
		}
		if mv.table.Shared {
			gv := m.version(name, s0LSN)
			rows := gv.keyed("")
			if gv.table != nil && gv.table != mv.table {
				var err error
				if rows, err = projectKeyed(gv.table, mv.table, rows); err != nil {
					return nil, nil, err
				}
			}
			return mv.table, rows, nil
		}
		tv := m.version(name, tLSN)
		rows := tv.keyed(tn)
		if tv.table != nil && tv.table != mv.table {
			var err error
			if rows, err = projectKeyed(tv.table, mv.table, rows); err != nil {
				return nil, nil, err
			}
		}
		return mv.table, rows, nil
	}
}

// checkSharedIsolation verifies SH-1 at the client request level: a tenanted
// operation must never succeed or commit when writing any non-tenant table
// (including SHARED tables) or when reading any non-SHARED non-tenant table.
func (c *txChecker) checkSharedIsolation() {
	for i, op := range c.ops {
		if op.Request == nil || op.Request.Tenant == "" {
			continue
		}
		if op.Outcome != OK && len(c.committed[i]) == 0 {
			continue
		}
		for j, s := range c.statements[i] {
			var writeTable string
			switch st := s.(type) {
			case *syntax.Insert:
				writeTable = st.Table.Name.Name
			case *syntax.Update:
				writeTable = st.Table.Name.Name
			case *syntax.Delete:
				if st.Table != nil {
					writeTable = st.Table.Name.Name
				}
			case *syntax.TruncateTable:
				writeTable = st.Table.Name.Name
			}
			if writeTable != "" {
				if t := c.latestTable(writeTable); t != nil && !t.HasTenant() {
					c.add("SH-1", "statement %d of tenanted operation %d (tenant %q) wrote non-tenant table %s", j, op.ID, op.Request.Tenant, writeTable)
				}
			}
			var readNames []string
			stmtReadTables(s, func(name string) {
				if !slices.Contains(readNames, name) {
					readNames = append(readNames, name)
				}
			})
			for _, name := range readNames {
				if t := c.latestTable(name); t != nil && !t.HasTenant() && !t.Shared {
					c.add("SH-1", "statement %d of tenanted operation %d (tenant %q) read non-SHARED non-tenant table %s", j, op.ID, op.Request.Tenant, name)
				}
			}
		}
	}
}

// reorderSharedCommits topologically reorders commits so that any Data Shard
// commit lsn with c.sharedLinearize[lsn] = s0 runs after s0 and before the
// first Shard 0 commit after s0, while preserving per-shard commit order,
// Meta catalog epoch boundaries, and c.sharedSeen dependencies. It returns
// ok = false if the constraints contain a cycle.
//
// A Data Shard commit whose s0 precedes the last Meta commit before it can run
// before that Meta commit. Its transaction opened the snapshots of its Data
// Shard and of Shard 0 at one catalog version. Its Shard 0 snapshot is not
// after s0, because s0 is the newest candidate that its reads match. So it ran
// on the catalog of the epoch of s0 or of an earlier epoch. A transaction that
// a catalog change affects does not commit after its Data Shard syncs that
// change, so the Meta commits after s0 do not change its result.
func (c *txChecker) reorderSharedCommits(commits []logentry.LSN) ([]logentry.LSN, bool) {
	if len(c.sharedLinearize) == 0 || len(commits) <= 1 {
		return commits, true
	}
	n := len(commits)
	idxOf := make(map[logentry.LSN]int, n)
	for i, lsn := range commits {
		idxOf[lsn] = i
	}
	adj := make([][]int, n)
	indeg := make([]int, n)
	seenEdge := make(map[[2]int]bool, n*2)
	addEdge := func(u, v int) {
		if u == v || u < 0 || v < 0 || seenEdge[[2]int{u, v}] {
			return
		}
		seenEdge[[2]int{u, v}] = true
		adj[u] = append(adj[u], v)
		indeg[v]++
	}

	// 1. Preserve per-shard order and catalog-changing Meta epoch boundaries.
	lastOnShard := map[string]int{}
	lastMeta := -1
	var shard0Idx []int
	for i, lsn := range commits {
		sid := c.shardOf[lsn]
		if c.isMetaEpoch(lsn) {
			for j := range i {
				addEdge(j, i)
			}
			lastMeta = i
			lastOnShard[sid] = i
			continue
		}
		if s0, ok := c.sharedLinearize[lsn]; lastMeta >= 0 && (!ok || s0 >= commits[lastMeta]) {
			addEdge(lastMeta, i)
		}
		if prev, ok := lastOnShard[sid]; ok {
			addEdge(prev, i)
		}
		lastOnShard[sid] = i
		if sid == shardmap.GlobalID {
			shard0Idx = append(shard0Idx, i)
		}
	}

	// 2. Enforce sharedSeen lower bounds and sharedLinearize upper bounds.
	for i, lsn := range commits {
		if seen, ok := c.sharedSeen[lsn]; ok {
			if u, exists := idxOf[seen]; exists {
				addEdge(u, i)
			}
		}
		if s0, ok := c.sharedLinearize[lsn]; ok {
			if u, exists := idxOf[s0]; exists {
				addEdge(u, i)
			}
			for _, gIdx := range shard0Idx {
				if commits[gIdx] > s0 {
					addEdge(i, gIdx)
					break
				}
			}
		}
	}

	// Kahn's algorithm breaking ties by original CommitLog order.
	done := make([]bool, n)
	out := make([]logentry.LSN, 0, n)
	for range n {
		pick := -1
		for i := range n {
			if !done[i] && indeg[i] == 0 {
				pick = i
				break
			}
		}
		if pick < 0 {
			return nil, false
		}
		done[pick] = true
		out = append(out, commits[pick])
		for _, v := range adj[pick] {
			indeg[v]--
		}
	}
	return out, true
}

// reorderedReadSlots computes candidate replay slot indices p in [0, len(commits)]
// directly on the reordered commits timeline for read-only operation opIdx,
// preserving pre-commit replay slots even when a concurrent Data Shard commit
// was reordered before an earlier Shard 0 commit that opIdx does not depend on.
func (c *txChecker) reorderedReadSlots(opIdx int, obs []observation, commits []logentry.LSN, done []int) []int {
	op := c.ops[opIdx]
	changedLSNs := map[logentry.LSN]bool{}
	for _, o := range obs {
		for _, name := range c.model.linked(o.spec.tables) {
			for _, v := range c.model.versions[name] {
				changedLSNs[v.lsn] = true
			}
		}
	}
	doneEnd := c.commitDoneEnd(done)
	minPos := 0
	maxPos := len(commits)
	for k, clsn := range commits {
		isMeta := c.isMetaEpoch(clsn)
		if ended, ok := doneEnd[clsn]; ok && ended <= op.Invoked {
			if changedLSNs[clsn] || isMeta {
				minPos = max(minPos, k+1)
			}
		}
		if j, ok := c.commitOp[clsn]; ok && op.Ended >= 0 && c.started(j) > op.Ended && isMeta {
			maxPos = min(maxPos, k)
			break
		}
	}
	if maxPos < minPos {
		return nil
	}
	slots := []int{minPos}
	for k := minPos; k < maxPos; k++ {
		clsn := commits[k]
		if j, ok := c.commitOp[clsn]; ok && op.Ended >= 0 && c.started(j) > op.Ended {
			continue
		}
		if changedLSNs[clsn] || c.isMetaEpoch(clsn) {
			slots = append(slots, k+1)
		}
	}
	return slots
}
