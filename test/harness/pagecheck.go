package harness

import (
	"fmt"
	"maps"
	"slices"
	"sort"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// CheckNameOutput is the name of the check of EL-1 output and log leakage.
const CheckNameOutput = "output"

// pageBoundary is the logical cursor boundary carried by an opaque page_token,
// derived independently from the rows observed in the history.
type pageBoundary struct {
	sql       string
	params    []Value
	tenant    string
	key       []Value
	isPrev    bool
	inclusive bool
}

// pagedRow is one row produced by a paginated query in the reference model,
// carrying both its completed ORDER BY key (with PK tie-breaking) and its
// projected output values.
type pagedRow struct {
	orderKey []Value
	proj     []Value
	projText string
}

// pagedRelation is the full sorted result of a single-table paginated query
// on one state, along with key-range entries for residual-WHERE lookahead.
type pagedRelation struct {
	table     *catalog.Table
	completed []sortColumn
	rows      []pagedRow
	// rangeKeys holds the completed ORDER BY keys of all rows of the table
	// that fall inside the key-range terms of WHERE (even if they fail a
	// residual WHERE predicate), sorted by completed ORDER BY.
	rangeKeys [][]Value
	hasWhere  bool
	ok        bool
	fails     failures
}

// isDirectOrderColumn reports whether sc names a direct column of table t
// (either unqualified `col` or table-qualified `alias.col`), rather than a
// cross-link path such as `s.l1.rank` or `l1.rank`.
func isDirectOrderColumn(t *catalog.Table, sc sortColumn) bool {
	if sc.ref == nil || len(sc.ref.Parts) <= 1 {
		return true
	}
	if len(sc.ref.Parts) == 2 {
		_, isLink := t.LinkByName(sc.ref.Parts[0].Name)
		return !isLink
	}
	return false
}

// completedOrder returns the explicit ORDER BY items followed by any remaining
// primary-key columns of t in the direction of the last explicit ORDER BY item.
func completedOrder(t *catalog.Table, order []sortColumn) []sortColumn {
	out := slices.Clone(order)
	if len(out) == 0 || t == nil {
		return out
	}
	lastDesc := out[len(out)-1].desc
	seen := make(map[string]bool, len(out))
	for _, sc := range out {
		if isDirectOrderColumn(t, sc) {
			seen[sc.name] = true
		}
	}
	for _, id := range t.PrimaryKey.Columns {
		pos, ok := t.ColumnIndex(id)
		if !ok {
			continue
		}
		name := t.Columns[pos].Name
		if seen[name] {
			continue
		}
		seen[name] = true
		out = append(out, sortColumn{name: name, desc: lastDesc, nullsFirst: lastDesc})
	}
	return out
}

// compareOrderKeys compares two completed ORDER BY key tuples according to order.
func compareOrderKeys(a, b []Value, order []sortColumn) (int, error) {
	if len(a) != len(order) || len(b) != len(order) {
		return 0, fmt.Errorf("order key lengths %d and %d do not match %d sort columns", len(a), len(b), len(order))
	}
	for i, sc := range order {
		c, err := sortOrderWithNulls(a[i], b[i], sc.desc, sc.nullsFirst)
		if err != nil {
			return 0, err
		}
		if c != 0 {
			return c, nil
		}
	}
	return 0, nil
}

// evalPaged evaluates a single-table paginated SELECT on qr and returns all
// matching rows sorted by the completed ORDER BY (including PK tie-breaking).
func evalPaged(qr *queryRun, q *syntax.Query, spec readSpec) (pagedRelation, error) {
	if len(q.Selects) != 1 || len(q.With) > 0 || len(spec.order) == 0 || q.Selects[0].From == nil {
		return pagedRelation{}, notRunForm("a paginated query of a form that the harness does not run")
	}
	s := q.Selects[0]
	tableName, alias, err := fromName(s.From.First)
	if err != nil {
		return pagedRelation{}, err
	}
	td, err := qr.table(tableName)
	if err != nil {
		return pagedRelation{}, err
	}
	t := td.t
	completed := completedOrder(t, spec.order)
	orderPos := make([]int, len(completed))
	for i, sc := range completed {
		if !isDirectOrderColumn(t, sc) && sc.ref != nil {
			orderPos[i] = -1
			continue
		}
		pos, ok := t.ColumnIndexByName(sc.name)
		if !ok {
			return pagedRelation{}, notRunForm("paginated ORDER BY column %s is not a column of %s", sc.name, tableName)
		}
		orderPos[i] = pos
	}

	base := &frame{}
	pass, fails, failed, err := qr.evaluator(base).pick(t, alias, s.Where, td.rows)
	if err != nil {
		return pagedRelation{}, err
	}
	if failed {
		return pagedRelation{table: t, completed: completed, ok: false, fails: fails}, nil
	}

	extractKey := func(row []Value) ([]Value, bool, failures, error) {
		k := make([]Value, len(orderPos))
		var kFails failures
		for i, pos := range orderPos {
			if pos >= 0 {
				k[i] = resultValue(row[pos])
				continue
			}
			ev := qr.evaluator(base.one(t, alias, row))
			o, err := ev.eval(completed[i].ref, types.Type{})
			if err != nil {
				return nil, false, 0, err
			}
			kFails |= o.fails
			if !o.ok {
				return nil, false, kFails, nil
			}
			k[i] = resultValue(o.v)
		}
		return k, true, kFails, nil
	}

	out := pagedRelation{
		table:     t,
		completed: completed,
		hasWhere:  s.Where != nil,
		ok:        true,
		fails:     fails,
	}
	cols := columnNames(s.Items, []fromItem{{name: alias, data: td}})
	for _, r := range pass {
		rel := newRelation()
		rel.cols = slices.Clone(cols)
		if err := qr.project(s.Items, qr.evaluator(base.one(t, alias, r.row)), &rel); err != nil {
			return pagedRelation{}, err
		}
		out.fails |= rel.fails
		if !rel.ok {
			out.ok = false
			continue
		}
		k, kok, kf, err := extractKey(r.row)
		if err != nil {
			return pagedRelation{}, err
		}
		out.fails |= kf
		if !kok {
			out.ok = false
			continue
		}
		proj := rel.rows[0]
		out.rows = append(out.rows, pagedRow{
			orderKey: k,
			proj:     proj,
			projText: rowText(proj),
		})
	}
	var sortErr error
	slices.SortStableFunc(out.rows, func(a, b pagedRow) int {
		c, err := compareOrderKeys(a.orderKey, b.orderKey, completed)
		if err != nil {
			sortErr = err
		}
		return c
	})
	if sortErr != nil {
		return pagedRelation{}, notRunForm("paginated ORDER BY values without an order: %v", sortErr)
	}

	if s.Where != nil {
		terms := keyTerms(t, alias, s.Where)
		ev := qr.evaluator(base)
		for _, r := range td.rows {
			inside := true
			ev.frame = base.one(t, alias, r.row)
			for _, term := range terms {
				o, terr := ev.eval(term, boolType)
				if terr != nil {
					return pagedRelation{}, terr
				}
				if !o.isTrue() {
					inside = false
					break
				}
			}
			if inside {
				k, kok, _, err := extractKey(r.row)
				if err != nil {
					return pagedRelation{}, err
				}
				if kok {
					out.rangeKeys = append(out.rangeKeys, k)
				}
			}
		}
		slices.SortStableFunc(out.rangeKeys, func(a, b []Value) int {
			c, _ := compareOrderKeys(a, b, completed)
			return c
		})
	}
	return out, nil
}

// hasRangeBeyond reports whether ps has at least one in-range table row strictly
// beyond key (after key when !isPrev, before key when isPrev). This captures
// key-order 1-entry lookahead when a residual WHERE filters out trailing rows.
func (ps pagedRelation) hasRangeBeyond(key []Value, isPrev bool) bool {
	if !ps.hasWhere {
		return false
	}
	for _, rk := range ps.rangeKeys {
		c, err := compareOrderKeys(rk, key, ps.completed)
		if err != nil {
			continue
		}
		if (!isPrev && c > 0) || (isPrev && c < 0) {
			return true
		}
	}
	return false
}

// slicePage computes the expected page rows and whether more rows must/may
// exist in the requested direction for pageSize and optional boundary b.
func (ps pagedRelation) slicePage(pageSize uint32, b *pageBoundary) (want []pagedRow, mustMore, mayMore bool, err error) {
	isPrev := b != nil && b.isPrev
	var cand []pagedRow
	if b == nil {
		cand = ps.rows
	} else {
		for _, r := range ps.rows {
			c, cerr := compareOrderKeys(r.orderKey, b.key, ps.completed)
			if cerr != nil {
				return nil, false, false, cerr
			}
			if !isPrev {
				if (b.inclusive && c >= 0) || (!b.inclusive && c > 0) {
					cand = append(cand, r)
				}
			} else {
				if (b.inclusive && c <= 0) || (!b.inclusive && c < 0) {
					cand = append(cand, r)
				}
			}
		}
	}
	n := int(pageSize)
	if !isPrev {
		if len(cand) > n {
			return cand[:n], true, true, nil
		}
		want = cand
		if len(want) == n && len(want) > 0 && ps.hasRangeBeyond(want[len(want)-1].orderKey, false) {
			return want, false, true, nil
		}
		return want, false, false, nil
	}
	if len(cand) > n {
		return cand[len(cand)-n:], true, true, nil
	}
	want = cand
	if len(want) == n && len(want) > 0 && ps.hasRangeBeyond(want[0].orderKey, true) {
		return want, false, true, nil
	}
	return want, false, false, nil
}

// matchPageResult checks whether the server's StepResult got matches the
// expected page of ps for step with optional boundary b. On match, it records
// any emitted next/prev page tokens into nextBounds for subsequent steps in
// the same single-snapshot operation.
func matchPageResult(ps pagedRelation, step Step, got StepResult, method string, b *pageBoundary, nextBounds map[string]pageBoundary) (string, error) {
	if len(got.Rows) > int(step.PageSize) {
		return fmt.Sprintf("returned %d rows, exceeding page_size %d", len(got.Rows), step.PageSize), nil
	}
	if method != MethodQuery && got.Count != uint64(len(got.Rows)) {
		return fmt.Sprintf("returned count %d for %d rows", got.Count, len(got.Rows)), nil
	}
	isPrev := b != nil && b.isPrev
	if step.PageToken == "" && got.PrevPageToken != "" {
		return "returned non-empty prev_page_token on the first page", nil
	}
	if step.PageToken != "" && !isPrev && got.PrevPageToken == "" {
		return "returned empty prev_page_token on a continuation forward page", nil
	}
	if step.PageToken != "" && isPrev && got.NextPageToken == "" {
		return "returned empty next_page_token on a backward page", nil
	}
	want, mustMore, mayMore, err := ps.slicePage(step.PageSize, b)
	if err != nil {
		return "", err
	}
	if len(got.Rows) != len(want) {
		return fmt.Sprintf("returned %d rows, want %d", len(got.Rows), len(want)), nil
	}
	for r := range want {
		gotRow := make([]Value, len(got.Rows[r]))
		for k, v := range got.Rows[r] {
			gotRow[k] = resultValue(v)
		}
		if gt := rowText(gotRow); gt != want[r].projText {
			return fmt.Sprintf("row %d is %s, want %s", r, gt, want[r].projText), nil
		}
	}
	gotMore := got.NextPageToken != ""
	if isPrev {
		gotMore = got.PrevPageToken != ""
	}
	if mustMore && !gotMore {
		return "returned empty continuation token when more rows exist", nil
	}
	if !mayMore && gotMore {
		return "returned non-empty continuation token at the end of the range", nil
	}
	if nextBounds != nil {
		if len(want) > 0 {
			if got.NextPageToken != "" {
				nextBounds[got.NextPageToken] = pageBoundary{sql: step.SQL, params: step.Params, key: want[len(want)-1].orderKey, isPrev: false, inclusive: false}
			}
			if got.PrevPageToken != "" {
				nextBounds[got.PrevPageToken] = pageBoundary{sql: step.SQL, params: step.Params, key: want[0].orderKey, isPrev: true, inclusive: false}
			}
		} else if b != nil {
			if !isPrev && got.PrevPageToken != "" {
				nextBounds[got.PrevPageToken] = pageBoundary{sql: step.SQL, params: step.Params, key: b.key, isPrev: true, inclusive: true}
			}
			if isPrev && got.NextPageToken != "" {
				nextBounds[got.NextPageToken] = pageBoundary{sql: step.SQL, params: step.Params, key: b.key, isPrev: false, inclusive: true}
			}
		}
	}
	return "", nil
}

// extractRowOrderKey extracts the completed ORDER BY key from a returned row
// when all completed ORDER BY columns are present in cols.
func extractRowOrderKey(cols []Column, row []Value, completed []sortColumn) ([]Value, bool) {
	key := make([]Value, len(completed))
	for i, sc := range completed {
		pos := slices.IndexFunc(cols, func(c Column) bool { return c.Name == sc.name })
		if pos < 0 || pos >= len(row) {
			return nil, false
		}
		key[i] = resultValue(row[pos])
	}
	return key, true
}

// buildTokenBounds derives the logical boundary of every page_token emitted in
// the history from the observed rows, without decoding opaque token bytes.
func (c *txChecker) buildTokenBounds() {
	c.tokenBounds = map[string]pageBoundary{}
	order := make([]int, 0, len(c.ops))
	for i, op := range c.ops {
		if op.Request == nil {
			continue
		}
		order = append(order, i)
	}
	sort.SliceStable(order, func(a, b int) bool {
		ea, eb := c.ops[order[a]].Ended, c.ops[order[b]].Ended
		if ea < 0 {
			ea = c.ops[order[a]].Invoked
		}
		if eb < 0 {
			eb = c.ops[order[b]].Invoked
		}
		return ea < eb
	})
	for _, i := range order {
		op := c.ops[i]
		res := results(op)
		if len(res) == 0 {
			continue
		}
		for j, s := range c.statements[i] {
			if j >= len(res) || op.Request.Steps[j].PageSize == 0 {
				continue
			}
			q, ok := s.(*syntax.Query)
			if !ok {
				continue
			}
			spec, err := readOf(q)
			if err != nil || len(spec.tables) != 1 || len(spec.order) == 0 {
				continue
			}
			t := c.latestTable(spec.tables[0])
			if t == nil {
				continue
			}
			completed := completedOrder(t, spec.order)
			step := op.Request.Steps[j]
			sr := res[j]
			if len(sr.Rows) > 0 {
				if firstKey, ok := extractRowOrderKey(sr.Columns, sr.Rows[0], completed); ok && sr.PrevPageToken != "" {
					c.tokenBounds[sr.PrevPageToken] = pageBoundary{
						sql: step.SQL, params: step.Params, tenant: op.Request.Tenant,
						key: firstKey, isPrev: true, inclusive: false,
					}
				}
				if lastKey, ok := extractRowOrderKey(sr.Columns, sr.Rows[len(sr.Rows)-1], completed); ok && sr.NextPageToken != "" {
					c.tokenBounds[sr.NextPageToken] = pageBoundary{
						sql: step.SQL, params: step.Params, tenant: op.Request.Tenant,
						key: lastKey, isPrev: false, inclusive: false,
					}
				}
			} else if step.PageToken != "" {
				if b, ok := c.tokenBounds[step.PageToken]; ok {
					if !b.isPrev && sr.PrevPageToken != "" {
						c.tokenBounds[sr.PrevPageToken] = pageBoundary{
							sql: b.sql, params: b.params, tenant: b.tenant,
							key: b.key, isPrev: true, inclusive: true,
						}
					}
					if b.isPrev && sr.NextPageToken != "" {
						c.tokenBounds[sr.NextPageToken] = pageBoundary{
							sql: b.sql, params: b.params, tenant: b.tenant,
							key: b.key, isPrev: false, inclusive: true,
						}
					}
				}
			}
		}
	}
}

// latestTable returns the most recent non-nil catalog definition of table name
// in c.model.
func (c *txChecker) latestTable(name string) *catalog.Table {
	if id, ok := c.model.names[name]; ok {
		if t := c.model.tables[id]; t != nil {
			return t
		}
	}
	vs := c.model.versions[name]
	for k := len(vs) - 1; k >= 0; k-- {
		if vs[k].table != nil {
			return vs[k].table
		}
	}
	return nil
}

// checkPageChains verifies multi-request Query pagination chains across
// evolving snapshots: within each page and across forward/backward pages, rows
// strictly advance in completed ORDER BY order without duplicates, and token
// presence rules hold. Per-page snapshot validity is checked by checkReads.
func (c *txChecker) checkPageChains() {
	type chainKey struct {
		life, worker, chain int
	}
	chains := map[chainKey][]int{}
	for i, op := range c.ops {
		if op.Request == nil {
			continue
		}
		if op.Outcome == Fail && op.Reason == reasons.InvalidRequest.Reason() && op.Request.Tenant != "" && hasPagedStep(op.Request.Steps) {
			c.add("TN-1", "paginated operation %d for tenant %q was rejected with INVALID_REQUEST (%s)", op.ID, op.Request.Tenant, op.Error)
		}
		if op.Request.Method != MethodQuery || op.Request.PageChain == 0 {
			continue
		}
		k := chainKey{life: op.Request.Life, worker: op.Worker, chain: op.Request.PageChain}
		chains[k] = append(chains[k], i)
	}
	keys := slices.Collect(maps.Keys(chains))
	slices.SortFunc(keys, func(a, b chainKey) int {
		if a.life != b.life {
			return a.life - b.life
		}
		if a.worker != b.worker {
			return a.worker - b.worker
		}
		return a.chain - b.chain
	})
	for _, k := range keys {
		list := chains[k]
		sort.Slice(list, func(a, b int) bool { return c.ops[list[a]].Invoked < c.ops[list[b]].Invoked })
		var (
			fwdLastKey   []Value
			hasFwdLast   bool
			bwdBoundKey  []Value
			hasBwdBound  bool
			bwdInclusive bool
		)
		for idx, i := range list {
			op := c.ops[i]
			if op.Outcome != OK || op.Response == nil || len(op.Response.Results) != 1 || len(op.Request.Steps) != 1 {
				continue
			}
			step := op.Request.Steps[0]
			sr := op.Response.Results[0]
			q, ok := c.statements[i][0].(*syntax.Query)
			if !ok {
				continue
			}
			spec, err := readOf(q)
			if err != nil || len(spec.tables) != 1 || len(spec.order) == 0 {
				continue
			}
			t := c.latestTable(spec.tables[0])
			if t == nil {
				continue
			}
			completed := completedOrder(t, spec.order)
			if len(sr.Rows) > int(step.PageSize) {
				c.add("TX-3", "paginated Query operation %d (chain %d) returned %d rows, exceeding page_size %d", op.ID, k.chain, len(sr.Rows), step.PageSize)
			}
			if idx == 0 && step.PageToken == "" && sr.PrevPageToken != "" {
				c.add("TX-3", "paginated Query operation %d (chain %d) returned non-empty prev_page_token on page 0", op.ID, k.chain)
			}
			// Strict ordering within page in completed ORDER BY order (no duplicates).
			rowKeys := make([][]Value, 0, len(sr.Rows))
			for r, row := range sr.Rows {
				rk, ok := extractRowOrderKey(sr.Columns, row, completed)
				if !ok {
					rowKeys = nil
					break
				}
				if r > 0 {
					cmp, cerr := compareOrderKeys(rowKeys[r-1], rk, completed)
					if cerr != nil || cmp >= 0 {
						c.add("TX-3", "paginated Query operation %d (chain %d) rows %d and %d do not strictly advance in completed ORDER BY order: %s vs %s", op.ID, k.chain, r-1, r, rowText(rowKeys[r-1]), rowText(rk))
					}
				}
				rowKeys = append(rowKeys, rk)
			}
			if len(sr.Rows) > 0 && len(rowKeys) == 0 {
				continue
			}
			if step.PageDir != PageBackward {
				if step.PageToken != "" && sr.PrevPageToken == "" {
					c.add("TX-3", "paginated forward Query operation %d (chain %d) returned empty prev_page_token", op.ID, k.chain)
				}
				if len(rowKeys) > 0 {
					if hasFwdLast {
						cmp, cerr := compareOrderKeys(fwdLastKey, rowKeys[0], completed)
						if cerr != nil || cmp >= 0 {
							c.add("TX-3", "paginated forward Query operation %d (chain %d) did not strictly advance past prior page boundary: %s vs %s", op.ID, k.chain, rowText(fwdLastKey), rowText(rowKeys[0]))
						}
					}
					fwdLastKey, hasFwdLast = rowKeys[len(rowKeys)-1], true
					bwdBoundKey, hasBwdBound, bwdInclusive = rowKeys[0], true, false
				} else if hasFwdLast {
					// Empty trailing forward page -> its prev_page_token is inclusive of fwdLastKey.
					bwdBoundKey, hasBwdBound, bwdInclusive = fwdLastKey, true, true
				}
			} else {
				if sr.NextPageToken == "" {
					c.add("TX-3", "paginated backward Query operation %d (chain %d) returned empty next_page_token", op.ID, k.chain)
				}
				if len(rowKeys) > 0 {
					if hasBwdBound {
						cmp, cerr := compareOrderKeys(rowKeys[len(rowKeys)-1], bwdBoundKey, completed)
						bad := cerr != nil || (bwdInclusive && cmp > 0) || (!bwdInclusive && cmp >= 0)
						if bad {
							c.add("TX-3", "paginated backward Query operation %d (chain %d) did not move strictly before prior boundary: %s vs %s", op.ID, k.chain, rowText(rowKeys[len(rowKeys)-1]), rowText(bwdBoundKey))
						}
					}
					bwdBoundKey, hasBwdBound, bwdInclusive = rowKeys[0], true, false
				}
			}
		}
	}
}

// checkSingleSnapshotPagination verifies full forward concatenation and
// backward walk equivalence against the unpaginated reference model for
// multi-page single-snapshot ExecuteTx / Transaction operations, and counts
// SceneInteractiveSameSnapshotPagination.
func (c *txChecker) checkSingleSnapshotPagination() error {
	for i, op := range c.ops {
		if op.Request == nil || op.Request.Method == MethodQuery || replayed(op) {
			continue
		}
		res := results(op)
		if len(res) == 0 {
			continue
		}
		var pageSteps []int
		for j := range c.statements[i] {
			if j < len(res) && op.Request.Steps[j].PageSize > 0 {
				pageSteps = append(pageSteps, j)
			}
		}
		if len(pageSteps) < 2 {
			continue
		}
		// Determine the snapshot for this single-snapshot transaction.
		snapLSN, hasSnap := c.matchedLSN[i]
		snapShared, hasSharedSnap := c.matchedSharedSnap[i]
		if !hasSnap && !hasSharedSnap {
			if at := c.committed[i]; len(at) == 1 && (c.group[i] < 0 || c.executor(c.group[i]) == i) {
				snapLSN, hasSnap = c.prevLSN(at[0]), true
			}
		}
		if !hasSnap && !hasSharedSnap {
			continue
		}
		if !hasSnap {
			snapLSN = snapShared.tenant
		}
		firstIdx := pageSteps[0]
		firstStep := op.Request.Steps[firstIdx]
		if firstStep.PageToken != "" {
			continue
		}
		q, ok := c.statements[i][firstIdx].(*syntax.Query)
		if !ok {
			continue
		}
		spec, err := readOf(q)
		if err != nil || len(spec.tables) != 1 || len(spec.order) == 0 {
			continue
		}
		// Only compare concatenation/reassembly when all paginated steps query
		// the exact same SQL+Params before any write step, and each step chains
		// directly from the previous step's emitted next/prev page token.
		var fwdRows []string
		var fwdComplete bool
		var bwdPages [][]string
		var bwdComplete bool
		var lastFwdPage []string
		var wantNextTok, wantPrevTok string
		fwdChained := true
		bwdChained := true
		sameQuery := true
		for idx, j := range pageSteps {
			st := op.Request.Steps[j]
			if st.SQL != firstStep.SQL || rowText(st.Params) != rowText(firstStep.Params) {
				sameQuery = false
				break
			}
			// Stop if a write step occurred before step j.
			if j > firstIdx {
				wrote := false
				for k := firstIdx; k < j; k++ {
					if _, isQ := c.statements[i][k].(*syntax.Query); !isQ {
						wrote = true
						break
					}
				}
				if wrote {
					sameQuery = false
					break
				}
			}
			sr := res[j]
			pageTexts := make([]string, len(sr.Rows))
			for r, row := range sr.Rows {
				norm := make([]Value, len(row))
				for col, v := range row {
					norm[col] = resultValue(v)
				}
				pageTexts[r] = rowText(norm)
			}
			if st.PageDir != PageBackward {
				if idx > 0 && st.PageToken != wantNextTok {
					fwdChained = false
				}
				fwdRows = append(fwdRows, pageTexts...)
				lastFwdPage = pageTexts
				wantNextTok = sr.NextPageToken
				wantPrevTok = sr.PrevPageToken
				if sr.NextPageToken == "" {
					fwdComplete = true
				}
			} else {
				if st.PageToken != wantPrevTok {
					bwdChained = false
				}
				bwdPages = append(bwdPages, pageTexts)
				wantPrevTok = sr.PrevPageToken
				if sr.PrevPageToken == "" {
					bwdComplete = true
				}
			}
		}
		if !sameQuery {
			continue
		}
		// Verify forward concatenation and backward walk against the unpaginated
		// model result with PK tie-breaking at snapLSN.
		if fwdComplete && fwdChained {
			src := c.model.source(snapLSN, op.Request.Tenant)
			if !hasSnap && hasSharedSnap {
				src = c.model.tenantSharedSource(snapShared.meta, snapShared.tenant, snapShared.shard0, op.Request.Tenant)
			}
			qr := newQueryRun(src, evaluator{params: firstStep.Params, ids: anyVolatile{}, everyTenant: op.Request.Tenant == ""})
			ps, err := evalPaged(qr, q, spec)
			if err != nil && !missingName(err) {
				return fmt.Errorf("operation %d: %w", op.ID, err)
			}
			if err == nil && ps.ok {
				wantAll := make([]string, len(ps.rows))
				for r, pr := range ps.rows {
					wantAll[r] = pr.projText
				}
				if !slices.Equal(fwdRows, wantAll) {
					c.add("TX-3", "single-snapshot forward pagination of operation %d at LSN %d returned %d rows, differing from the unpaginated PK-tie-broken result (%d rows)", op.ID, snapLSN, len(fwdRows), len(wantAll))
				}
				if bwdComplete && bwdChained && len(bwdPages) > 0 {
					var bwdAll []string
					for p := len(bwdPages) - 1; p >= 0; p-- {
						bwdAll = append(bwdAll, bwdPages[p]...)
					}
					bwdAll = append(bwdAll, lastFwdPage...)
					if !slices.Equal(bwdAll, wantAll) {
						c.add("TX-3", "single-snapshot backward pagination of operation %d at LSN %d reassembled %d rows, differing from the unpaginated PK-tie-broken result (%d rows)", op.ID, snapLSN, len(bwdAll), len(wantAll))
					}
				}
			}
		}
		// Count SceneInteractiveSameSnapshotPagination when an interactive
		// Transaction performed >= 2 paginated steps on one consistent snapshot
		// while another worker committed a mutation to the same table and tenant
		// between pages.
		if op.Request.Method == MethodTransaction && c.hasConcurrentCommitMutation(i, snapLSN, spec.tables[0], op.Request.Tenant) {
			c.scenes[SceneInteractiveSameSnapshotPagination]++
		}
	}
	return nil
}

// prevLSN returns the committed LSN immediately preceding target in c.lsns, or
// 0 when target is the first commit.
func (c *txChecker) prevLSN(target logentry.LSN) logentry.LSN {
	var prev logentry.LSN
	for _, lsn := range c.lsns {
		if lsn >= target {
			return prev
		}
		prev = lsn
	}
	return prev
}

// hasConcurrentCommitMutation reports whether another worker committed an
// INSERT, UPDATE, or DELETE on table in tenant strictly after snapLSN while
// opIdx was open (ending before opIdx ended).
func (c *txChecker) hasConcurrentCommitMutation(opIdx int, snapLSN logentry.LSN, table, tn string) bool {
	op := c.ops[opIdx]
	if op.Ended < 0 {
		return false
	}
	for _, lsn := range c.lsns {
		if lsn <= snapLSN {
			continue
		}
		j, ok := c.commitOp[lsn]
		if !ok || j == opIdx {
			continue
		}
		other := c.ops[j]
		if other.Worker == op.Worker || other.Request.Life != op.Request.Life || other.Request.Tenant != tn {
			continue
		}
		if other.Ended < 0 || other.Ended > op.Ended || other.Ended < op.Invoked {
			continue
		}
		if opMutatesTable(c.statements[j], table) {
			return true
		}
	}
	return false
}

// opMutatesTable reports whether any statement in stmts is an INSERT, UPDATE,
// or DELETE targeting table.
func opMutatesTable(stmts []syntax.Statement, table string) bool {
	for _, s := range stmts {
		switch s := s.(type) {
		case *syntax.Insert:
			if s.Table.Name.Name == table {
				return true
			}
		case *syntax.Update:
			if s.Table.Name.Name == table {
				return true
			}
		case *syntax.Delete:
			if s.Table != nil && s.Table.Name.Name == table {
				return true
			}
		}
	}
	return false
}

// isInvalidPageProbe reports whether op is a request that intentionally sends
// an invalid or mismatched page_token expecting INVALID_VALUE.
func isInvalidPageProbe(op Op) bool {
	return op.Request != nil && op.Request.PageProbe && op.Reason == reasons.InvalidValue.Reason()
}
