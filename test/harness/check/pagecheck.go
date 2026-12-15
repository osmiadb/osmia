package check

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// pageBoundary is the logical cursor boundary carried by an opaque page_token,
// derived independently from the rows observed in the history.
type pageBoundary struct {
	sql       string
	params    []history.Value
	tenant    string
	key       []history.Value
	isPrev    bool
	inclusive bool
}

// isDirectOrderColumn reports whether sc names a direct column of table t
// (either unqualified `col` or table-qualified `alias.col`), rather than a
// cross-link path such as `s.l1.rank` or `l1.rank`.
func isDirectOrderColumn(t *catalog.Table, sc SortColumn) bool {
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
func completedOrder(t *catalog.Table, order []SortColumn) []SortColumn {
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
		out = append(out, SortColumn{name: name, desc: lastDesc, nullsFirst: lastDesc})
	}
	return out
}

// compareOrderKeys compares two completed ORDER BY key tuples according to order.
func compareOrderKeys(a, b []history.Value, order []SortColumn) (int, error) {
	if len(a) != len(order) || len(b) != len(order) {
		return 0, fmt.Errorf("order key lengths %d and %d do not match %d sort columns", len(a), len(b), len(order))
	}
	for i, sc := range order {
		c, err := sqlmodel.SortOrder(a[i], b[i], sc.desc, sc.nullsFirst)
		if err != nil {
			return 0, err
		}
		if c != 0 {
			return c, nil
		}
	}
	return 0, nil
}

// hasRangeBeyond reports whether ps has at least one in-range table row strictly
// beyond key (after key when !isPrev, before key when isPrev). This captures
// key-order 1-entry lookahead when a residual WHERE filters out trailing rows.
func hasRangeBeyond(ps *sqlmodel.Paged, key []history.Value, isPrev bool) bool {
	if !ps.HasWhere {
		return false
	}
	for _, rk := range ps.RangeKeys {
		c, err := ps.Compare(rk, key)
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
func slicePage(ps *sqlmodel.Paged, pageSize uint32, b *pageBoundary) (want []sqlmodel.PagedRow, mustMore, mayMore bool, err error) {
	isPrev := b != nil && b.isPrev
	var cand []sqlmodel.PagedRow
	if b == nil {
		cand = ps.Rows
	} else {
		for _, r := range ps.Rows {
			c, cerr := ps.Compare(r.Key, b.key)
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
		if len(want) == n && len(want) > 0 && hasRangeBeyond(ps, want[len(want)-1].Key, false) {
			return want, false, true, nil
		}
		return want, false, false, nil
	}
	if len(cand) > n {
		return cand[len(cand)-n:], true, true, nil
	}
	want = cand
	if len(want) == n && len(want) > 0 && hasRangeBeyond(ps, want[0].Key, true) {
		return want, false, true, nil
	}
	return want, false, false, nil
}

// matchPageResult checks whether the server's StepResult got matches the
// expected page of ps for step with optional boundary b. On match, it records
// any emitted next/prev page tokens into nextBounds for subsequent steps in
// the same single-snapshot operation.
func matchPageResult(ps *sqlmodel.Paged, step history.Step, got history.StepResult, method string, b *pageBoundary, nextBounds map[string]pageBoundary) (string, error) {
	if len(got.Rows) > int(step.PageSize) {
		return fmt.Sprintf("returned %d rows, exceeding page_size %d", len(got.Rows), step.PageSize), nil
	}
	if method != history.MethodQuery && got.Count != uint64(len(got.Rows)) {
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
	want, mustMore, mayMore, err := slicePage(ps, step.PageSize, b)
	if err != nil {
		return "", err
	}
	if len(got.Rows) != len(want) {
		return fmt.Sprintf("returned %d rows, want %d", len(got.Rows), len(want)), nil
	}
	for r := range want {
		gotRow := make([]history.Value, len(got.Rows[r]))
		for k, v := range got.Rows[r] {
			gotRow[k] = sqlmodel.ResultValue(v)
		}
		if gt := history.RowText(gotRow); gt != want[r].Text {
			return fmt.Sprintf("row %d is %s, want %s", r, gt, want[r].Text), nil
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
				nextBounds[got.NextPageToken] = pageBoundary{sql: step.SQL, params: step.Params, key: want[len(want)-1].Key, isPrev: false, inclusive: false}
			}
			if got.PrevPageToken != "" {
				nextBounds[got.PrevPageToken] = pageBoundary{sql: step.SQL, params: step.Params, key: want[0].Key, isPrev: true, inclusive: false}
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
func extractRowOrderKey(cols []history.Column, row []history.Value, completed []SortColumn) ([]history.Value, bool) {
	key := make([]history.Value, len(completed))
	for i, sc := range completed {
		pos := slices.IndexFunc(cols, func(c history.Column) bool { return c.Name == sc.name })
		if pos < 0 || pos >= len(row) {
			return nil, false
		}
		key[i] = sqlmodel.ResultValue(row[pos])
	}
	return key, true
}

// buildTokenBounds derives the logical boundary of every page_token emitted in
// the history from the observed rows, without decoding opaque token bytes.
func (c *TxChecker) buildTokenBounds() {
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
		if len(res) == 0 || c.refused[i] {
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
func (c *TxChecker) latestTable(name string) *catalog.Table {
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
func (c *TxChecker) checkPageChains() {
	type chainKey struct {
		life, worker, chain int
	}
	chains := map[chainKey][]int{}
	for i, op := range c.ops {
		if op.Request == nil {
			continue
		}
		if op.Outcome == history.Fail && op.Reason == reasons.InvalidRequest.Reason() && op.Request.Tenant != "" && HasPagedStep(op.Request.Steps) {
			c.add("TN-1", "paginated operation %d for tenant %q was rejected with INVALID_REQUEST (%s)", op.ID, op.Request.Tenant, op.Error)
		}
		if op.Request.Method != history.MethodQuery || op.Request.PageChain == 0 {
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
			fwdLastKey   []history.Value
			hasFwdLast   bool
			bwdBoundKey  []history.Value
			hasBwdBound  bool
			bwdInclusive bool
		)
		for idx, i := range list {
			op := c.ops[i]
			if op.Outcome != history.OK || op.Response == nil || len(op.Response.Results) != 1 || len(op.Request.Steps) != 1 || c.refused[i] {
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
			rowKeys := make([][]history.Value, 0, len(sr.Rows))
			for r, row := range sr.Rows {
				rk, ok := extractRowOrderKey(sr.Columns, row, completed)
				if !ok {
					rowKeys = nil
					break
				}
				if r > 0 {
					cmp, cerr := compareOrderKeys(rowKeys[r-1], rk, completed)
					if cerr != nil || cmp >= 0 {
						c.add("TX-3", "paginated Query operation %d (chain %d) rows %d and %d do not strictly advance in completed ORDER BY order: %s vs %s", op.ID, k.chain, r-1, r, history.RowText(rowKeys[r-1]), history.RowText(rk))
					}
				}
				rowKeys = append(rowKeys, rk)
			}
			if len(sr.Rows) > 0 && len(rowKeys) == 0 {
				continue
			}
			if step.PageDir != history.PageBackward {
				if step.PageToken != "" && sr.PrevPageToken == "" {
					c.add("TX-3", "paginated forward Query operation %d (chain %d) returned empty prev_page_token", op.ID, k.chain)
				}
				if len(rowKeys) > 0 {
					if hasFwdLast {
						cmp, cerr := compareOrderKeys(fwdLastKey, rowKeys[0], completed)
						if cerr != nil || cmp >= 0 {
							c.add("TX-3", "paginated forward Query operation %d (chain %d) did not strictly advance past prior page boundary: %s vs %s", op.ID, k.chain, history.RowText(fwdLastKey), history.RowText(rowKeys[0]))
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
							c.add("TX-3", "paginated backward Query operation %d (chain %d) did not move strictly before prior boundary: %s vs %s", op.ID, k.chain, history.RowText(rowKeys[len(rowKeys)-1]), history.RowText(bwdBoundKey))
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
func (c *TxChecker) checkSingleSnapshotPagination() error {
	for i, op := range c.ops {
		if op.Request == nil || op.Request.Method == history.MethodQuery || Replayed(op) || c.refused[i] {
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
		// A snapshot that checkReads matched is the state that the statements
		// of the operation read as sent. A snapshot from the commit is the
		// state before the commit, whose names are those of snapshotStatement.
		snapLSN, hasSnap := c.matchedLSN[i]
		snapShared, hasSharedSnap := c.matchedSharedSnap[i]
		fromCommit := false
		if !hasSnap && !hasSharedSnap {
			if at := c.committed[i]; len(at) == 1 && (c.group[i] < 0 || c.executor(c.group[i]) == i) {
				snapLSN, hasSnap, fromCommit = c.prevLSN(at[0]), true, true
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
		stmt := c.statements[i][firstIdx]
		if fromCommit {
			var err error
			if stmt, err = c.snapshotStatement(i, firstIdx); err != nil {
				return err
			}
		}
		q, ok := stmt.(*syntax.Query)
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
			if st.SQL != firstStep.SQL || history.RowText(st.Params) != history.RowText(firstStep.Params) {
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
				norm := make([]history.Value, len(row))
				for col, v := range row {
					norm[col] = sqlmodel.ResultValue(v)
				}
				pageTexts[r] = history.RowText(norm)
			}
			if st.PageDir != history.PageBackward {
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
			ps, err := spec.page(c.model, src, op.Request.Tenant, firstStep.Params)
			if _, failed := errors.AsType[*sqlmodel.FailError](err); err != nil && !failed {
				return fmt.Errorf("operation %d at LSN %d: %w", op.ID, snapLSN, err)
			}
			if err == nil {
				wantAll := make([]string, len(ps.Rows))
				for r, pr := range ps.Rows {
					wantAll[r] = pr.Text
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
		if op.Request.Method == history.MethodTransaction && c.hasConcurrentCommitMutation(i, snapLSN, spec.tables[0], op.Request.Tenant) {
			c.scenes[SceneInteractiveSameSnapshotPagination]++
		}
	}
	return nil
}

// snapshotStatement returns statement j of operation i in the names of the
// state before the commit of the operation: the statement that ran across a
// rename in the canonical text of those names (renamedSteps), or the
// statement as the operation sent it.
func (c *TxChecker) snapshotStatement(i, j int) (syntax.Statement, error) {
	at := c.committed[i]
	if len(at) != 1 {
		return c.statements[i][j], nil
	}
	steps, ok := c.boundSteps[at[0]]
	if !ok {
		return c.statements[i][j], nil
	}
	p, err := syntax.Parse(steps[j].SQL)
	if err != nil {
		return nil, fmt.Errorf("the text %q of statement %d of operation %d: %w", steps[j].SQL, j, c.ops[i].ID, err)
	}
	return sqlmodel.Resolve(p.Statement, steps[j].Params)
}

// prevLSN returns the committed LSN immediately preceding target in c.lsns, or
// 0 when target is the first commit.
func (c *TxChecker) prevLSN(target logentry.LSN) logentry.LSN {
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
func (c *TxChecker) hasConcurrentCommitMutation(opIdx int, snapLSN logentry.LSN, table, tn string) bool {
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
			if s.Table != nil && s.Table.Name.Name == table {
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
func isInvalidPageProbe(op history.Op) bool {
	return op.Request != nil && op.Request.PageProbe && op.Reason == reasons.InvalidValue.Reason()
}
