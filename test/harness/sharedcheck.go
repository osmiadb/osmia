package harness

import (
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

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

// matchTenantSharedIn checks whether a tenanted read that touches a SHARED
// table matches a same-epoch pair of snapshots (tenantShardLSN, shard0LSN)
// within each shard's real-time window, preserving TX-4 on both shards.
func (c *txChecker) matchTenantSharedIn(i int, obs []observation, done []int) (bool, error) {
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
		for _, name := range touchedNames {
			for _, v := range c.model.versions[name] {
				if v.lsn > lo && v.lsn <= hi && c.shardOf[v.lsn] == shardID {
					set[v.lsn] = true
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
		for _, tLSN := range tCands {
			for _, s0LSN := range s0Cands {
				if evals >= maxPairs {
					return false, nil
				}
				evals++
				ok, err := c.model.matchesWithSource(obs, func(reqTn string) source {
					return c.model.tenantSharedSource(mLSN, tLSN, s0LSN, reqTn)
				}, 0, c.tokenBounds)
				if err != nil || ok {
					return ok, err
				}
			}
		}
	}
	return false, nil
}

// tenantSharedSource returns a table source serving SHARED tables from s0LSN
// and tenant-partitioned tables from tLSN, using catalog definitions from mLSN.
func (m *txModel) tenantSharedSource(mLSN, tLSN, s0LSN logentry.LSN, tn string) source {
	return func(name string) (*catalog.Table, []keyedRow, error) {
		mv := m.version(name, mLSN)
		if mv.table == nil {
			// Fall back to the data shard's version if Meta's window starts at 0.
			dv := m.version(name, max(tLSN, s0LSN))
			if dv.table == nil {
				return nil, nil, fmt.Errorf("%w %s", errNoTable, name)
			}
			mv = dv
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
// Meta catalog epoch boundaries, and c.sharedSeen dependencies.
func (c *txChecker) reorderSharedCommits(commits []logentry.LSN) []logentry.LSN {
	if len(c.sharedLinearize) == 0 || len(commits) <= 1 {
		return commits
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
			// Fallback to original order if an unexpected cycle occurs.
			return commits
		}
		done[pick] = true
		out = append(out, commits[pick])
		for _, v := range adj[pick] {
			indeg[v]--
		}
	}
	return out
}
