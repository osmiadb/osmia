package probecheck

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// CheckEntryReads compares each recorded model read result from checkEntry
// against the client response of the operation matched to that commit.
func (c *Checker) CheckEntryReads(env Env) {
	for _, rc := range c.entryReads {
		opIdx, got, ok := env.CommitResults(rc.LSN, rc.Op)
		if !ok || rc.Step >= len(got) {
			continue
		}
		if why := checkcore.EntryReadDiff(env.History.Ops[opIdx].Request.Method(), rc, got[rc.Step]); why != "" {
			env.Findings.AddViolation("TX-3", "the committed entry at LSN %d of the transaction of operation %d has its %s %d, %s", rc.LSN, env.History.Ops[opIdx].ID, rc.What, rc.Step, why)
		}
	}
	stepBoundsByLSN := map[logentry.LSN]map[string]checkcore.PageBoundary{}
	for _, pc := range c.entryPages {
		opIdx, got, ok := env.CommitResults(pc.LSN, pc.Op)
		if !ok || pc.Step >= len(got) {
			continue
		}
		sb := stepBoundsByLSN[pc.LSN]
		if sb == nil {
			sb = map[string]checkcore.PageBoundary{}
			stepBoundsByLSN[pc.LSN] = sb
		}
		var b *checkcore.PageBoundary
		if pc.StepSpec.PageToken != "" {
			if tb, found := sb[pc.StepSpec.PageToken]; found {
				b = &tb
			} else if tb, found := c.tokenBounds[pc.StepSpec.PageToken]; found {
				b = &tb
			}
		}
		mismatch, err := env.MatchPageResult(pc.PS, pc.StepSpec, got[pc.Step], env.History.Ops[opIdx].Request.Method(), b, sb)
		if err != nil {
			env.Findings.AddViolation("TX-3", "the committed entry at LSN %d of the transaction of operation %d has paginated read %d that cannot be verified: %v", pc.LSN, env.History.Ops[opIdx].ID, pc.Step, err)
			continue
		}
		if mismatch != "" {
			env.Findings.AddViolation("TX-3", "the committed entry at LSN %d of the transaction of operation %d has paginated read %d, which disagrees with the state before the entry: %s", pc.LSN, env.History.Ops[opIdx].ID, pc.Step, mismatch)
		}
	}
}

// Observations returns what the reads of operation i saw. A replayed
// response holds what the reads of another send of the key saw, which the
// checks of the keys compare. The server refuses an operation of c.refused
// before its statements run, and checkRefused judges its answer.
func (c *Checker) Observations(ops []history.Op, i int) ([]checkcore.Observation, error) {
	op := ops[i]
	if checkcore.Replayed(op) || c.refused[i] {
		return nil, nil
	}
	var out []checkcore.Observation
	steps := op.Request.Steps()
	hasStepParams := workload.HasStepParams(steps)
	for j, s := range c.statements[i] {
		q, ok := s.(*syntax.Query)
		if _, _, stream := checkcore.StreamRead(s); !ok || stream {
			continue
		}
		if _, consumers := checkcore.ConsumerRead(s); consumers {
			continue
		}
		if q.ExcludingFenced {
			continue
		}
		spec, err := checkcore.ReadOf(q)
		if err != nil {
			return nil, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
		}
		opTn, _ := op.Request.Tenant.Get()
		var p *syntax.Parsed
		if i < len(c.parsed) && j < len(c.parsed[i]) {
			p = c.parsed[i][j]
		}
		o := checkcore.Observation{
			Spec:    spec,
			Tenant:  opTn,
			Params:  steps[j].Params,
			Step:    steps[j],
			StepIdx: j,
			Base:    checkcore.StepScopeBase(op.Request, len(steps)),
			Parsed:  p,
			Method:  op.Request.Method(),
		}
		res := checkcore.Results(op)
		switch {
		case op.Outcome == history.OK && len(res) != len(c.statements[i]):
			return nil, fmt.Errorf("operation %d succeeded with no result for each of its %d statements", op.ID, len(c.statements[i]))
		case spec.Fromless():
			// A read without FROM reads no state. Keep it when the operation
			// uses step_params so dependent steps can resolve its result.
			if hasStepParams && j < len(res) {
				o.Exists, o.Rows, o.Result = true, sqlmodel.ResultSet(res[j].Rows), res[j]
				out = append(out, o)
			}
		case j < len(res):
			o.Exists, o.Rows, o.Result = true, sqlmodel.ResultSet(res[j].Rows), res[j]
			out = append(out, o)
		case op.Request.Method() == history.MethodQuery && op.Outcome == history.Fail && op.Reason == reasons.ObjectNotFound.Reason():
			out = append(out, o)
		}
	}
	return out, nil
}

// CheckReads checks each read against the states of the commits.
func (c *Checker) CheckReads(env Env) error {
	if c.matchedLSN == nil {
		c.matchedLSN = map[int]logentry.LSN{}
	}
	if c.matchedSharedSnap == nil {
		c.matchedSharedSnap = map[int]checkcore.SharedSnap{}
	}
	done := env.History.Done()
	for i, op := range env.History.Ops {
		obs, err := c.Observations(env.History.Ops, i)
		if err != nil {
			return err
		}
		if len(obs) == 0 {
			continue
		}
		lower, upper, last := env.History.Window(env.Idempotency, i, done)
		matched, found, err := c.matchIn(env, obs, lower, upper, nil)
		if err != nil {
			return fmt.Errorf("operation %d: %w", op.ID, err)
		}
		singleMatch := found
		if !found && env.History.MultiShard && !op.Request.Tenant.IsSome() && op.Request.Method() == history.MethodQuery {
			found, err = c.matchCrossTenantIn(env, i, obs, done)
			if err != nil {
				return fmt.Errorf("operation %d: %w", op.ID, err)
			}
		}
		var matchedShared checkcore.SharedSnap
		var sharedMatch bool
		if !found && env.History.MultiShard && op.Request.Tenant.IsSome() && env.ObsReadsShared(obs) {
			matchedShared, sharedMatch, err = env.MatchTenantShared(i, obs, done, nil)
			if err != nil {
				return fmt.Errorf("operation %d: %w", op.ID, err)
			}
			found = sharedMatch
		}
		if found {
			switch {
			case singleMatch:
				c.matchedLSN[i] = matched
			case sharedMatch:
				c.matchedSharedSnap[i] = matchedShared
			}
			continue
		}
		invariant := "TX-4"
		if last >= 0 && env.History.Ops[last].Request.Life < op.Request.Life {
			invariant = "TX-1"
		}
		seen, ok, err := c.matchBefore(env, obs, lower)
		if err != nil {
			return fmt.Errorf("operation %d: %w", op.ID, err)
		}
		if ok {
			env.Findings.AddViolation(invariant, "the reads of operation %d see the state at LSN %d, and operation %d succeeded before operation %d started, with its commit at LSN %d", op.ID, seen, env.History.Ops[last].ID, op.ID, lower)
			continue
		}
		env.Findings.AddViolation(invariant, "the reads of operation %d see no committed state from LSN %d to LSN %d: %s", op.ID, lower, upper, describeObservations(obs))
	}
	return nil
}

// MatchWalk matches paginated walk operation i against a single snapshot or a
// cross-shard tenant/SHARED snapshot.
func (c *Checker) MatchWalk(env Env, i int, hasSnap bool, done []int, accept checkcore.AcceptState) (checkcore.SharedSnap, bool, error) {
	obs, err := c.Observations(env.History.Ops, i)
	if err != nil {
		return checkcore.SharedSnap{}, false, err
	}
	if hasSnap {
		lower, upper, _ := env.History.Window(env.Idempotency, i, done)
		lsn, found, err := c.matchIn(env, obs, lower, upper, accept)
		if err != nil || found {
			return checkcore.SharedSnap{Tenant: lsn}, found, err
		}
		if !env.History.MultiShard || !env.History.Ops[i].Request.Tenant.IsSome() || !env.ObsReadsShared(obs) {
			return checkcore.SharedSnap{}, false, nil
		}
	}
	return env.MatchTenantShared(i, obs, done, accept)
}

// CheckOrders checks the order of the rows of each read with ORDER BY that
// the server answered: each row comes after the row before it, in the order
// of the columns of ORDER BY, by the rules of their types and of NULL. A
// read in another order is a violation of TX-3: no run of the batches one
// at a time returns it.
func (c *Checker) CheckOrders(ops []history.Op, findings *checkcore.Findings) {
	for i, op := range ops {
		// checkRefused judges the answer of a refused operation.
		if c.refused[i] {
			continue
		}
		res := checkcore.Results(op)
		steps := op.Request.Steps()
		base := checkcore.StepScopeBase(op.Request, len(steps))
		for j, s := range c.statements[i] {
			q, ok := s.(*syntax.Query)
			_, consumers := checkcore.ConsumerRead(s)
			if _, _, stream := checkcore.StreamRead(s); !ok || stream || consumers || j >= len(res) {
				continue
			}
			if j < len(steps) && len(steps[j].StepParams) > 0 {
				var p *syntax.Parsed
				if i < len(c.parsed) && j < len(c.parsed[i]) {
					p = c.parsed[i][j]
				} else {
					p, _ = syntax.Parse(steps[j].SQL)
				}
				if p != nil {
					if params, err := resolveParamsFromResponse(p, steps[j], res, base); err == nil {
						if resolved, rerr := sqlmodel.Resolve(p.Statement, params); rerr == nil {
							if rq, isQ := resolved.(*syntax.Query); isQ {
								q = rq
							}
						}
					}
				}
			}
			spec, err := checkcore.ReadOf(q)
			var orderCols []checkcore.SortColumn
			switch ord := spec.Order.(type) {
			case checkcore.ColumnOrder:
				orderCols = ord.Columns
			case checkcore.NoOrder, checkcore.ExprOrder:
			}
			if err != nil || len(orderCols) == 0 {
				// Observations reports a read of another form.
				continue
			}
			if j < len(steps) && steps[j].PageSize > 0 {
				// Paginated queries may omit ORDER BY columns from SELECT;
				// their full order is verified against the reference model.
				allPresent := true
				for _, o := range orderCols {
					if slices.IndexFunc(res[j].Columns, func(col history.Column) bool { return col.Name == o.Name }) < 0 {
						allPresent = false
						break
					}
				}
				if !allPresent {
					continue
				}
			}
			if problem := orderProblem(res[j], orderCols); problem != "" {
				findings.AddViolation("TX-3", "statement %d of operation %d returned its rows out of the order of its ORDER BY: %s", j, op.ID, problem)
			}
		}
	}
}

// orderProblem says where the rows of res are out of the order of the columns
// order, as the end of a sentence. It returns "" for rows in the order.
func orderProblem(res history.StepResult, order []checkcore.SortColumn) string {
	pos := make([]int, len(order))
	for k, o := range order {
		pos[k] = slices.IndexFunc(res.Columns, func(c history.Column) bool { return c.Name == o.Name })
		if pos[k] < 0 {
			return fmt.Sprintf("the result has no column %s", o.Name)
		}
	}
	keyOf := func(row []history.Value) string {
		key := make([]history.Value, len(pos))
		for k, p := range pos {
			key[k] = row[p]
		}
		return history.RowText(key)
	}
	for r := 1; r < len(res.Rows); r++ {
		a, b := res.Rows[r-1], res.Rows[r]
		c := 0
		for k, p := range pos {
			var err error
			if c, err = sqlmodel.SortOrder(a[p], b[p], order[k].Desc, order[k].NullsFirst); err != nil {
				return fmt.Sprintf("the rows %d and %d have values of ORDER BY without an order: %v", r-1, r, err)
			}
			if c != 0 {
				break
			}
		}
		if c > 0 {
			return fmt.Sprintf("the row %d with %s comes before the row %d with %s", r-1, keyOf(a), r, keyOf(b))
		}
	}
	return ""
}

// matchIn reports whether the observations are the state at one LSN from
// lower to upper, returning the first such LSN. A state must also pass
// accept, when it is not nil.
func (c *Checker) matchIn(env Env, obs []checkcore.Observation, lower, upper logentry.LSN, accept checkcore.AcceptState) (logentry.LSN, bool, error) {
	for _, lsn := range env.Model.Changes(obs, lower, upper) {
		ok, err := env.Model.MatchesWithSource(obs, func(tn string) checkcore.Source { return env.Model.Source(lsn, tn) }, lsn, c.tokenBounds)
		if err == nil && ok && accept != nil {
			ok, err = accept(func(tn string) checkcore.Source { return env.Model.Source(lsn, tn) })
		}
		if ok || err != nil {
			return lsn, ok, err
		}
	}
	return 0, false, nil
}

// matchBefore returns the last LSN before lower whose state the observations
// are.
func (c *Checker) matchBefore(env Env, obs []checkcore.Observation, lower logentry.LSN) (logentry.LSN, bool, error) {
	if lower == 0 {
		return 0, false, nil
	}
	lsns := env.Model.Changes(obs, 0, lower-1)
	for k := len(lsns) - 1; k >= 0; k-- {
		lsn := lsns[k]
		if ok, err := env.Model.MatchesWithSource(obs, func(tn string) checkcore.Source { return env.Model.Source(lsn, tn) }, lsn, c.tokenBounds); ok || err != nil {
			return lsn, ok, err
		}
	}
	return 0, false, nil
}

// describeObservations returns the observations in a form for a message.
func describeObservations(obs []checkcore.Observation) string {
	var b bytes.Buffer
	for k, o := range obs {
		if k > 0 {
			b.WriteString("; ")
		}
		names := strings.Join(o.Spec.Tables, ", ")
		switch {
		case !o.Exists:
			fmt.Fprintf(&b, "a missing table among %s", names)
		case o.Spec.Whole != "":
			fmt.Fprintf(&b, "%d rows of %s", len(o.Rows), names)
		default:
			fmt.Fprintf(&b, "%d rows of a query of %s", len(o.Rows), names)
		}
	}
	return b.String()
}

func dedupeShardCandidates(model checkcore.ModelView, sid ids.ShardID, touched []string, cands []logentry.LSN, sm shardmap.Map) []logentry.LSN {
	if len(cands) <= 1 || sid == shardmap.MetaID {
		return cands
	}
	shardFingerprint := func(lsn logentry.LSN) string {
		var b strings.Builder
		for _, name := range touched {
			v, ok := model.Version(name, lsn)
			b.WriteString(name)
			if !ok || !v.HasTable() {
				b.WriteString("=nil;")
				continue
			}
			b.WriteByte('=')
			if !v.HasTenant() {
				if sid == shardmap.GlobalID {
					for _, kr := range v.Keyed("") {
						b.WriteString(history.RowText(kr.Values))
						b.WriteByte(',')
					}
				}
				b.WriteByte(';')
				continue
			}
			if sid == shardmap.GlobalID {
				b.WriteByte(';')
				continue
			}
			tbl, _ := v.Table()
			var owned []string
			for _, row := range v.Rows() {
				if tn, ok := sqlmodel.RowTenant(&tbl, row); ok && tn != "" && ids.ShardID(sqlmodel.ShardOfTenant(sm, tn)) == sid {
					owned = append(owned, history.RowText(row))
				}
			}
			slices.Sort(owned)
			for _, r := range owned {
				b.WriteString(r)
				b.WriteByte(',')
			}
			b.WriteByte(';')
		}
		return b.String()
	}
	out := make([]logentry.LSN, 0, len(cands))
	var prev string
	for k, lsn := range cands {
		fp := shardFingerprint(lsn)
		if k == 0 || fp != prev {
			out = append(out, lsn)
			prev = fp
		}
	}
	return out
}

// matchCrossTenantIn searches composite per-shard snapshots within the causal
// window of cross-tenant Query i.
func (c *Checker) matchCrossTenantIn(env Env, i int, obs []checkcore.Observation, done []int) (bool, error) {
	const maxCompositeEvals = 8192
	sm := shardmap.Default()
	allShards := append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, shardmap.DefaultDataShardIDs()...)
	touchedTables := make(map[string]bool)
	for _, o := range obs {
		for _, name := range env.Model.Linked(o.Spec.Tables) {
			touchedTables[name] = true
		}
	}
	touchedNames := slices.Collect(maps.Keys(touchedTables))
	slices.Sort(touchedNames)

	cands := make(map[ids.ShardID][]logentry.LSN, len(allShards))
	for _, sid := range allShards {
		lo, hi := env.History.ShardWindow(env.Idempotency, i, done, sid)
		set := map[logentry.LSN]bool{lo: true}
		for name := range touchedTables {
			for lsn := range env.Model.VersionLSNs(name) {
				if lsn > lo && lsn <= hi && env.History.ShardOf[lsn] == sid {
					set[lsn] = true
				}
			}
		}
		list := slices.Collect(maps.Keys(set))
		slices.Sort(list)
		cands[sid] = dedupeShardCandidates(env.Model, sid, touchedNames, list, sm)
	}

	var branching []ids.ShardID
	total := 1
	fixed := make(map[ids.ShardID]logentry.LSN, len(allShards))
	for _, sid := range allShards {
		list := cands[sid]
		if len(list) == 1 {
			fixed[sid] = list[0]
			continue
		}
		branching = append(branching, sid)
		if total <= maxCompositeEvals {
			total *= len(list)
		}
	}

	matchesComposite := func(vec map[ids.ShardID]logentry.LSN) (bool, error) {
		src := env.CompositeSource(vec, sm)
		for _, o := range obs {
			res, err := o.Spec.Run(env.Model, src, "", o.Params)
			if sqlmodel.MissingName(err) {
				if o.Exists {
					return false, nil
				}
				continue
			}
			if _, failed := errors.AsType[*sqlmodel.FailError](err); failed {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			if !o.Exists || !res.Gives(o.Rows) {
				return false, nil
			}
		}
		return true, nil
	}

	snap := maps.Clone(fixed)
	if len(branching) == 0 {
		return matchesComposite(snap)
	}

	evals := 0
	visited := make(map[[10]logentry.LSN]bool)
	eval := func(vec map[ids.ShardID]logentry.LSN) (matched, exhausted bool, err error) {
		var key [10]logentry.LSN
		for idx, sid := range allShards {
			if idx < len(key) {
				key[idx] = vec[sid]
			}
		}
		if visited[key] {
			return false, evals >= maxCompositeEvals, nil
		}
		if evals >= maxCompositeEvals {
			return false, true, nil
		}
		visited[key] = true
		evals++
		ok, err := matchesComposite(vec)
		return ok, evals >= maxCompositeEvals, err
	}

	if total > maxCompositeEvals {
		pivotSet := make(map[logentry.LSN]bool)
		for _, sid := range branching {
			for _, lsn := range cands[sid] {
				pivotSet[lsn] = true
			}
		}
		pivots := slices.Collect(maps.Keys(pivotSet))
		slices.Sort(pivots)

		baseAt := func(pivot logentry.LSN) map[ids.ShardID]int {
			idxByShard := make(map[ids.ShardID]int, len(branching))
			for _, sid := range branching {
				list := cands[sid]
				pos, found := slices.BinarySearch(list, pivot)
				if !found && pos > 0 {
					pos--
				}
				idxByShard[sid] = pos
			}
			return idxByShard
		}

		// Pass 1: exact cut at each pivot across all branching shards.
		for _, pivot := range pivots {
			pIdx := baseAt(pivot)
			for _, sid := range branching {
				snap[sid] = cands[sid][pIdx[sid]]
			}
			ok, exhausted, err := eval(snap)
			if err != nil || ok {
				return ok, err
			}
			if exhausted {
				return false, nil
			}
		}

		// Pass 2: small per-shard snapshot skews around each pivot.
		oneShifts := []int{-1, 1, -2, 2, -3, 3}
		for _, pivot := range pivots {
			pIdx := baseAt(pivot)
			for _, sid := range branching {
				snap[sid] = cands[sid][pIdx[sid]]
			}
			for _, b := range branching {
				list := cands[b]
				orig := snap[b]
				for _, d := range oneShifts {
					k := pIdx[b] + d
					if k < 0 || k >= len(list) {
						continue
					}
					snap[b] = list[k]
					ok, exhausted, err := eval(snap)
					if err != nil || ok {
						return ok, err
					}
					if exhausted {
						return false, nil
					}
				}
				snap[b] = orig
			}
		}

		pairPasses := [][]int{{-1, 1}, {-2, 2}}
		for _, shifts := range pairPasses {
			for _, pivot := range pivots {
				pIdx := baseAt(pivot)
				for _, sid := range branching {
					snap[sid] = cands[sid][pIdx[sid]]
				}
				for i1 := range len(branching) {
					b1 := branching[i1]
					l1 := cands[b1]
					o1 := snap[b1]
					for _, d1 := range shifts {
						k1 := pIdx[b1] + d1
						if k1 < 0 || k1 >= len(l1) {
							continue
						}
						snap[b1] = l1[k1]
						for i2 := i1 + 1; i2 < len(branching); i2++ {
							b2 := branching[i2]
							l2 := cands[b2]
							o2 := snap[b2]
							for _, d2 := range shifts {
								k2 := pIdx[b2] + d2
								if k2 < 0 || k2 >= len(l2) {
									continue
								}
								snap[b2] = l2[k2]
								ok, exhausted, err := eval(snap)
								if err != nil || ok {
									return ok, err
								}
								if exhausted {
									return false, nil
								}
							}
							snap[b2] = o2
						}
					}
					snap[b1] = o1
				}
			}
		}

		tripleShifts := []int{-1, 1}
		for _, pivot := range pivots {
			pIdx := baseAt(pivot)
			for _, sid := range branching {
				snap[sid] = cands[sid][pIdx[sid]]
			}
			for i1 := range len(branching) {
				b1 := branching[i1]
				l1 := cands[b1]
				o1 := snap[b1]
				for _, d1 := range tripleShifts {
					k1 := pIdx[b1] + d1
					if k1 < 0 || k1 >= len(l1) {
						continue
					}
					snap[b1] = l1[k1]
					for i2 := i1 + 1; i2 < len(branching); i2++ {
						b2 := branching[i2]
						l2 := cands[b2]
						o2 := snap[b2]
						for _, d2 := range tripleShifts {
							k2 := pIdx[b2] + d2
							if k2 < 0 || k2 >= len(l2) {
								continue
							}
							snap[b2] = l2[k2]
							for i3 := i2 + 1; i3 < len(branching); i3++ {
								b3 := branching[i3]
								l3 := cands[b3]
								o3 := snap[b3]
								for _, d3 := range tripleShifts {
									k3 := pIdx[b3] + d3
									if k3 < 0 || k3 >= len(l3) {
										continue
									}
									snap[b3] = l3[k3]
									ok, exhausted, err := eval(snap)
									if err != nil || ok {
										return ok, err
									}
									if exhausted {
										return false, nil
									}
								}
								snap[b3] = o3
							}
						}
						snap[b2] = o2
					}
				}
				snap[b1] = o1
			}
		}
		return false, nil
	}

	var search func(idx int) (bool, error)
	search = func(idx int) (bool, error) {
		if idx == len(branching) {
			ok, _, err := eval(snap)
			return ok, err
		}
		sid := branching[idx]
		for _, lsn := range cands[sid] {
			snap[sid] = lsn
			ok, err := search(idx + 1)
			if err != nil || ok {
				return ok, err
			}
		}
		return false, nil
	}
	return search(0)
}
