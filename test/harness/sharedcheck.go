package harness

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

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
// operation succeeded before operation opIdx started.
func (c *txChecker) lowerShard0Before(opIdx int) logentry.LSN {
	start := c.started(opIdx)
	var lower logentry.LSN
	for _, gLSN := range c.shard0LSNs {
		gOp, ok := c.commitOp[gLSN]
		if !ok {
			continue
		}
		if c.ops[gOp].Outcome == OK && c.ops[gOp].Ended >= 0 && c.ops[gOp].Ended <= start {
			lower = max(lower, gLSN)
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

// sharedCommitCandidates returns candidate Shard 0 state LSNs strictly before
// lsn in the same catalog epoch and not before c.maxSharedLSN[sid], ordered
// newest first.
func (c *txChecker) sharedCommitCandidates(sid string, lsn logentry.LSN) []logentry.LSN {
	minS0 := max(c.lastMetaLSN, c.maxSharedLSN[sid])
	if minS0 >= lsn {
		return nil
	}
	set := map[logentry.LSN]bool{}
	if minS0 > 0 {
		set[minS0] = true
	}
	for _, gLSN := range c.shard0LSNs {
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

// nextMetaLSN returns the first Meta commit LSN strictly greater than mLSN, or
// math.MaxUint64 if mLSN is at or after the last Meta commit.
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

// tenantCausalFloor returns the highest commit LSN on sid that causally
// preceded Shard 0 commit s0LSN (i.e. succeeded before s0LSN or any earlier
// Shard 0 commit started).
func (c *txChecker) tenantCausalFloor(sid string, s0LSN logentry.LSN) logentry.LSN {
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
		for _, tLSN := range c.lsns {
			if c.shardOf[tLSN] != sid {
				continue
			}
			tOp, ok := c.commitOp[tLSN]
			if !ok {
				continue
			}
			if c.ops[tOp].Outcome == OK && c.ops[tOp].Ended >= 0 && c.ops[tOp].Ended <= gStart {
				floor = max(floor, tLSN)
			}
		}
	}
	return floor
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

	touched := map[string]bool{}
	for _, o := range obs {
		for _, name := range c.model.linked(o.spec.tables) {
			touched[name] = true
		}
	}
	touchedNames := slices.Collect(maps.Keys(touched))
	slices.Sort(touchedNames)

	candsFor := func(shardID string) []logentry.LSN {
		lo, hi := c.shardWindow(i, done, shardID)
		set := map[logentry.LSN]bool{lo: true}
		if shardID == shardmap.MetaID {
			for _, ml := range c.metaLSNs {
				if ml > lo && ml <= hi {
					set[ml] = true
				}
			}
		} else {
			for _, name := range touchedNames {
				for _, v := range c.model.versions[name] {
					if v.lsn > lo && v.lsn <= hi && c.shardOf[v.lsn] == shardID {
						set[v.lsn] = true
					}
				}
			}
		}
		list := slices.Collect(maps.Keys(set))
		slices.Sort(list)
		return c.dedupeShardCandidates(shardID, touchedNames, list, sm)
	}

	metaCands := candsFor(shardmap.MetaID)
	s0Cands := candsFor(shardmap.GlobalID)
	tCands := candsFor(sid)

	evals := 0
	for _, mLSN := range metaCands {
		nextM := c.nextMetaLSN(mLSN)
		floorT := c.lastShardLSNBefore(sid, mLSN)
		floor0 := c.lastShardLSNBefore(shardmap.GlobalID, mLSN)
		for _, tLSN := range tCands {
			if tLSN < floorT || tLSN >= nextM {
				continue
			}
			minS0 := max(floor0, c.shardCausalFloor[tLSN])
			for _, s0LSN := range s0Cands {
				if s0LSN < minS0 || s0LSN >= nextM {
					continue
				}
				if tLSN < c.tenantCausalFloor(sid, s0LSN) {
					continue
				}
				if evals >= maxPairs {
					return sharedSnap{}, false, nil
				}
				evals++
				ok, err := c.model.matchesWithSource(obs, func(reqTn string) source {
					return c.model.tenantSharedSource(mLSN, tLSN, s0LSN, reqTn)
				}, 0, c.tokenBounds)
				if err != nil {
					return sharedSnap{}, false, err
				}
				if ok {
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

	// 1. Preserve per-shard order and Meta catalog epoch boundaries.
	lastOnShard := map[string]int{}
	lastMeta := -1
	var shard0Idx []int
	for i, lsn := range commits {
		sid := c.shardOf[lsn]
		if sid == shardmap.MetaID {
			for j := range i {
				addEdge(j, i)
			}
			lastMeta = i
			lastOnShard[sid] = i
			continue
		}
		if lastMeta >= 0 {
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
func (c *txChecker) reorderedReadSlots(opIdx int, obs []observation, commits []logentry.LSN) []int {
	op := c.ops[opIdx]
	changedLSNs := map[logentry.LSN]bool{}
	for _, o := range obs {
		for _, name := range c.model.linked(o.spec.tables) {
			for _, v := range c.model.versions[name] {
				changedLSNs[v.lsn] = true
			}
		}
	}
	minPos := 0
	maxPos := len(commits)
	for k, clsn := range commits {
		j, ok := c.commitOp[clsn]
		if !ok {
			continue
		}
		isMeta := c.shardOf[clsn] == shardmap.MetaID
		if c.ops[j].Outcome == OK && c.ops[j].Ended >= 0 && c.ops[j].Ended <= op.Invoked {
			if changedLSNs[clsn] || isMeta {
				minPos = max(minPos, k+1)
			}
		}
		if op.Ended >= 0 && c.started(j) > op.Ended && (changedLSNs[clsn] || isMeta) {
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
		if changedLSNs[clsn] || c.shardOf[clsn] == shardmap.MetaID {
			slots = append(slots, k+1)
		}
	}
	return slots
}
