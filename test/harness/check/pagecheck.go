package check

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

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
	// place says how sure the boundary is at key: a page that stopped at
	// the limit of its scan resumes past rows that the history does not
	// show. A nil key is the start of the rows in the direction of the
	// token.
	place boundPlace
}

// boundPlace is where the place of a page_token is, from key of its
// pageBoundary, in the direction of the token.
type boundPlace uint8

const (
	// placeAt is a place at key.
	placeAt boundPlace = iota
	// placeAtOrPast is a place at key or further in the direction of the
	// token: a page that read rows up to key stopped at the limit of its
	// scan, past rows that WHERE excluded. A read of the token can pass
	// over the rows of WHERE that follow key.
	placeAtOrPast
	// placeAtOrBefore is a place at key or before it in the direction of
	// the token: the token back of a page with no row that read from a
	// placeAtOrPast token. A read of the token can give the rows of WHERE
	// before key.
	placeAtOrBefore
	// placeUnknown is a place that the rows of the history do not bound.
	placeUnknown
)

// reversed returns the place of a token back, against the direction of the
// token of p, from the same place.
func (p boundPlace) reversed() boundPlace {
	switch p {
	case placeAtOrPast:
		return placeAtOrBefore
	case placeAtOrBefore:
		return placeAtOrPast
	case placeAt, placeUnknown:
	}
	return p
}

// ahead returns the place of the token ahead of a page with no row that
// read from a token at p, and stopped at the limit of its scan: further in
// the direction of the read than p.
func (p boundPlace) ahead() boundPlace {
	if p == placeAt || p == placeAtOrPast {
		return placeAtOrPast
	}
	return placeUnknown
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

// readOrder returns the rows of ps in the direction of the read of the
// boundary b, and the number of them that lie before the place of b, which
// a read from the place of b does not give.
func readOrder(ps *sqlmodel.Paged, b *pageBoundary) (rows []sqlmodel.PagedRow, before int, err error) {
	rows = ps.Rows
	if b == nil {
		return rows, 0, nil
	}
	if b.isPrev {
		rows = slices.Clone(rows)
		slices.Reverse(rows)
	}
	if b.key == nil {
		return rows, 0, nil
	}
	for _, r := range rows {
		c, cerr := ps.Compare(r.Key, b.key)
		if cerr != nil {
			return nil, 0, cerr
		}
		if b.isPrev {
			c = -c
		}
		if c > 0 || (c == 0 && b.inclusive) {
			break
		}
		before++
	}
	return rows, before, nil
}

// matchPageResult checks whether the server's StepResult got matches the
// expected page of ps for step with optional boundary b. On match, it records
// any emitted next/prev page tokens into nextBounds for subsequent steps in
// the same single-snapshot operation.
//
// A page in the order of a key can stop at the limit of its scan: it then
// gives fewer rows than page_size, the first rows of WHERE after its
// boundary (the rows nearest to it, for a read back), and a token in its
// direction. The place of that token is past its last row, at the last row
// that the scan passed, so the boundary of the token is placeAtOrPast.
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
	rows, before, err := readOrder(ps, b)
	if err != nil {
		return "", err
	}
	// gotRows are the rows of the page in the direction of the read.
	gotRows := make([]string, len(got.Rows))
	for r, row := range got.Rows {
		vals := make([]history.Value, len(row))
		for k, v := range row {
			vals[k] = sqlmodel.ResultValue(v)
		}
		gotRows[r] = history.RowText(vals)
	}
	if isPrev {
		slices.Reverse(gotRows)
	}
	ahead, back := got.NextPageToken, got.PrevPageToken
	if isPrev {
		ahead, back = back, ahead
	}
	place := placeAt
	if b != nil {
		place = b.place
	}
	// The page gives rows[from : from+len(gotRows)]: from is before for a
	// place at the boundary, and can be after it, or before it, for a place
	// that the history does not show.
	lo, hi := before, before
	switch place {
	case placeAtOrPast:
		hi = len(rows)
	case placeAtOrBefore:
		lo = 0
	case placeUnknown:
		lo, hi = 0, len(rows)
	case placeAt:
	}
	full := len(gotRows) == int(step.PageSize)
	from := -1
	for at := lo; at <= hi && at+len(gotRows) <= len(rows); at++ {
		if slices.EqualFunc(gotRows, rows[at:at+len(gotRows)], func(g string, w sqlmodel.PagedRow) bool { return g == w.Text }) {
			from = at
			break
		}
	}
	end := len(rows)
	if len(gotRows) > 0 {
		if from < 0 {
			return fmt.Sprintf("returned %d rows that are not the rows of the range after the boundary, in their order", len(gotRows)), nil
		}
		end = from + len(gotRows)
	} else if place == placeAt || place == placeAtOrBefore {
		end = before
	}
	switch {
	case full && end < len(rows) && ahead == "":
		return "returned empty continuation token when more rows exist", nil
	case full && end == len(rows) && ahead != "" && !hasRangeBeyond(ps, rows[end-1].Key, isPrev):
		return "returned non-empty continuation token at the end of the range", nil
	case !full && ahead == "" && end < len(rows) && (len(gotRows) > 0 || place == placeAt || place == placeAtOrBefore):
		return fmt.Sprintf("returned %d rows and no continuation token, want %d", len(gotRows), min(len(rows)-end+len(gotRows), int(step.PageSize))), nil
	}
	if nextBounds != nil {
		for tok, nb := range pageBounds(step, b, len(got.Rows), ahead, back, func(first bool) ([]history.Value, bool) {
			if first {
				return rows[from].Key, true
			}
			return rows[end-1].Key, true
		}) {
			nextBounds[tok] = nb
		}
	}
	return "", nil
}

// pageBounds returns the boundaries of the tokens ahead and back of a page
// of n rows of step, read from the boundary b, or from the start when b is
// nil. key returns the key of the first row of the page in the direction
// of the read, or of the last one, and false when the rows do not show it;
// the token of that key then has no boundary. The token back of a page with rows
// resumes before its first row. The token ahead resumes after the last row
// of a full page, and at the last row that the scan passed for a page with
// fewer rows. The tokens of a page with no row resume at the boundary b,
// back, or past it, ahead.
func pageBounds(step history.Step, b *pageBoundary, n int, ahead, back string, key func(first bool) ([]history.Value, bool)) map[string]pageBoundary {
	isPrev := b != nil && b.isPrev
	at := func(key []history.Value, prev, inclusive bool, place boundPlace) pageBoundary {
		return pageBoundary{sql: step.SQL, params: step.Params, key: key, isPrev: prev, inclusive: inclusive, place: place}
	}
	out := map[string]pageBoundary{}
	switch {
	case n > 0:
		if k, ok := key(true); ok && back != "" {
			out[back] = at(k, !isPrev, false, placeAt)
		}
		if k, ok := key(false); ok && ahead != "" {
			place := placeAt
			if n < int(step.PageSize) {
				place = placeAtOrPast
			}
			out[ahead] = at(k, isPrev, false, place)
		}
	case b == nil:
		if ahead != "" {
			out[ahead] = at(nil, false, false, placeAtOrPast)
		}
	default:
		if back != "" {
			// A place past the start of the rows is anywhere for a read
			// back.
			place := b.place.reversed()
			if b.key == nil {
				place = placeUnknown
			}
			out[back] = at(b.key, !isPrev, true, place)
		}
		if ahead != "" {
			out[ahead] = at(b.key, isPrev, b.inclusive, b.place.ahead())
		}
	}
	return out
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
			if j >= len(res) || op.Request.Steps()[j].PageSize == 0 {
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
			step := op.Request.Steps()[j]
			sr := res[j]
			var b *pageBoundary
			if step.PageToken != "" {
				tb, ok := c.tokenBounds[step.PageToken]
				if !ok {
					tb = pageBoundary{isPrev: step.PageDir == history.PageBackward, place: placeUnknown}
				}
				b = &tb
			}
			ahead, back := sr.NextPageToken, sr.PrevPageToken
			if b != nil && b.isPrev {
				ahead, back = back, ahead
			}
			if len(sr.Rows) == 0 && ahead != "" {
				c.scenes[ScenePageStoppedWithNoRow]++
			}
			for tok, nb := range pageBounds(step, b, len(sr.Rows), ahead, back, func(first bool) ([]history.Value, bool) {
				// The first row in the direction of the read is the first
				// row of the page, or its last row for a read back.
				r := 0
				if first == (b != nil && b.isPrev) {
					r = len(sr.Rows) - 1
				}
				return extractRowOrderKey(sr.Columns, sr.Rows[r], completed)
			}) {
				nb.tenant, _ = op.Request.Tenant.Get()
				c.tokenBounds[tok] = nb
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
		opTn, hasTn := op.Request.Tenant.Get()
		if op.Outcome == history.Fail && op.Reason == reasons.InvalidRequest.Reason() && hasTn && workload.HasPagedStep(op.Request.Steps()) {
			c.add("TN-1", "paginated operation %d for tenant %q was rejected with INVALID_REQUEST (%s)", op.ID, opTn, op.Error)
		}
		qBody, isQuery := op.Request.Query()
		if !isQuery {
			continue
		}
		chain, hasChain := qBody.PageChain.Get()
		if !hasChain || chain == 0 {
			continue
		}
		k := chainKey{life: op.Request.Life, worker: op.Worker, chain: chain}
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
			// fwdCut says that the last forward page stopped at the limit
			// of its scan: its next token resumes past its last row.
			fwdCut bool
		)
		for idx, i := range list {
			op := c.ops[i]
			if op.Outcome != history.OK || op.Response == nil || len(op.Response.Results) != 1 || len(op.Request.Steps()) != 1 || c.refused[i] {
				continue
			}
			step := op.Request.Steps()[0]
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
				} else if hasFwdLast && !fwdCut {
					// Empty trailing forward page -> its prev_page_token is inclusive of fwdLastKey.
					bwdBoundKey, hasBwdBound, bwdInclusive = fwdLastKey, true, true
				} else {
					// The page read from a place past fwdLastKey, which no
					// row shows: its prev_page_token resumes there.
					hasBwdBound = false
				}
				fwdCut = sr.NextPageToken != "" && len(sr.Rows) < int(step.PageSize)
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
//
// The pages of a walk read one state. The walk of an operation that made a
// commit (madeCommit) reads the state before that commit, in the order of
// the commits. Any other operation, such as a send of a key that failed
// while another send of the key committed, can read any state of its window.
// checkReads matched its reads at the first state that each page fits, but a
// page that stopped past ScanLimit with no row does not tell where it
// stopped, and so fits more than one state of the window. When the
// walk does not give the rows of the read at that state, the check looks for
// a state of the window that the reads and the walk both match.
func (c *TxChecker) checkSingleSnapshotPagination() error {
	done := c.done()
	for i, op := range c.ops {
		if op.Request == nil || op.Request.Method() == history.MethodQuery || Replayed(op) || c.refused[i] {
			continue
		}
		res := results(op)
		if len(res) == 0 {
			continue
		}
		var pageSteps []int
		for j := range c.statements[i] {
			if j < len(res) && op.Request.Steps()[j].PageSize > 0 {
				pageSteps = append(pageSteps, j)
			}
		}
		if len(pageSteps) < 2 {
			continue
		}
		// Determine the snapshot for this single-snapshot transaction.
		// A snapshot that checkReads matched is the state that the statements
		// of the operation read as sent. A snapshot from the commit is the
		// state before the commit that the send made (madeCommit), whose
		// names are those of snapshotStatement.
		snapLSN, hasSnap := c.matchedLSN[i]
		snapShared, hasSharedSnap := c.matchedSharedSnap[i]
		// sceneLSN is the first state that the reads match, or the state
		// before the commit when checkReads matched none.
		sceneLSN := snapLSN
		if !hasSnap {
			sceneLSN = snapShared.tenant
		}
		commitLSN, fromCommit := c.madeCommit(i)
		if fromCommit {
			if !hasSnap && !hasSharedSnap {
				sceneLSN = c.prevLSN(commitLSN)
			}
			snapLSN, hasSnap, hasSharedSnap = c.prevLSN(commitLSN), true, false
		}
		if !hasSnap && !hasSharedSnap {
			continue
		}
		if !hasSnap {
			snapLSN = snapShared.tenant
		}
		firstIdx := pageSteps[0]
		firstStep := op.Request.Steps()[firstIdx]
		if firstStep.PageToken != "" {
			continue
		}
		stmt := c.statements[i][firstIdx]
		if fromCommit {
			var err error
			if stmt, err = c.snapshotStatement(i, firstIdx, commitLSN); err != nil {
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
			st := op.Request.Steps()[j]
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
			var bwdAll []string
			hasBwd := bwdComplete && bwdChained && len(bwdPages) > 0
			if hasBwd {
				for p := len(bwdPages) - 1; p >= 0; p-- {
					bwdAll = append(bwdAll, bwdPages[p]...)
				}
				bwdAll = append(bwdAll, lastFwdPage...)
			}
			// walk returns the rows of the unpaginated read on the state
			// whose tables srcOf gives, and whether the forward and the
			// backward walks give them. failed is true when the read fails
			// on the state.
			walk := func(srcOf func(tn string) source) (want []string, fwdOK, bwdOK, failed bool, err error) {
				opTn, _ := op.Request.Tenant.Get()
				ps, err := spec.page(c.model, srcOf(opTn), opTn, firstStep.Params)
				if _, f := errors.AsType[*sqlmodel.FailError](err); f {
					return nil, false, false, true, nil
				}
				if err != nil {
					return nil, false, false, false, err
				}
				want = make([]string, len(ps.Rows))
				for r, pr := range ps.Rows {
					want[r] = pr.Text
				}
				return want, slices.Equal(fwdRows, want), !hasBwd || slices.Equal(bwdAll, want), false, nil
			}
			srcOf := func(tn string) source { return c.model.source(snapLSN, tn) }
			switch {
			case fromCommit:
				srcOf = c.commitSource(commitLSN)
			case !hasSnap:
				srcOf = func(tn string) source {
					return c.model.tenantSharedSource(snapShared.meta, snapShared.tenant, snapShared.shard0, tn)
				}
			}
			wantAll, fwdOK, bwdOK, failed, err := walk(srcOf)
			if err != nil {
				return fmt.Errorf("operation %d at LSN %d: %w", op.ID, snapLSN, err)
			}
			if !failed && (!fwdOK || !bwdOK) && !fromCommit {
				matched, found, err := c.matchWalk(i, hasSnap, done, func(srcOf func(tn string) source) (bool, error) {
					_, fwdOK, bwdOK, failed, err := walk(srcOf)
					return !failed && fwdOK && bwdOK, err
				})
				if err != nil {
					return fmt.Errorf("operation %d: %w", op.ID, err)
				}
				if found {
					fwdOK, bwdOK = true, true
					snapLSN, sceneLSN = matched.tenant, matched.tenant
				}
			}
			if !failed {
				if !fwdOK {
					c.add("TX-3", "single-snapshot forward pagination of operation %d at LSN %d returned %d rows, differing from the unpaginated PK-tie-broken result (%d rows)", op.ID, snapLSN, len(fwdRows), len(wantAll))
				}
				if !bwdOK {
					c.add("TX-3", "single-snapshot backward pagination of operation %d at LSN %d reassembled %d rows, differing from the unpaginated PK-tie-broken result (%d rows)", op.ID, snapLSN, len(bwdAll), len(wantAll))
				}
			}
		}
		// Count SceneInteractiveSameSnapshotPagination when an interactive
		// Transaction performed >= 2 paginated steps on one consistent snapshot
		// while another worker committed a mutation to the same table and tenant
		// between pages.
		opTn, _ := op.Request.Tenant.Get()
		if op.Request.Method() == history.MethodTransaction && c.hasConcurrentCommitMutation(i, sceneLSN, spec.tables[0], opTn) {
			c.scenes[SceneInteractiveSameSnapshotPagination]++
		}
	}
	return nil
}

// matchWalk returns a state of the window of operation i that the reads of
// the operation match and that also passes accept, and whether there is
// one. The state is at one LSN, the tenant field of the snapshot, as
// checkReads matches the reads, or a pair of the states of the shards of a
// read with a tenant ID of a SHARED table. When hasSnap is true, checkReads
// matched the reads at one LSN, and a pair counts when no state at one LSN
// passes accept. done is what c.done returns.
func (c *TxChecker) matchWalk(i int, hasSnap bool, done []int, accept acceptState) (sharedSnap, bool, error) {
	obs, err := c.observations(i)
	if err != nil {
		return sharedSnap{}, false, err
	}
	if hasSnap {
		lower, upper, _ := c.window(i, done)
		lsn, found, err := c.matchIn(obs, lower, upper, accept)
		if err != nil || found {
			return sharedSnap{tenant: lsn}, found, err
		}
		if !c.multiShard || !c.ops[i].Request.Tenant.IsSome() || !c.obsReadsShared(obs) {
			return sharedSnap{}, false, nil
		}
	}
	return c.matchTenantSharedIn(i, obs, done, accept)
}

// commitSource returns the tables of the state before the commit at, as a
// read with each tenant ID sees them. A commit on a Data Shard that ran on
// an earlier Shard 0 state reads its SHARED tables there, with the
// definitions of the snapshot whose names it ran in when it comes before
// the Meta commits after that snapshot.
func (c *TxChecker) commitSource(at logentry.LSN) func(tn string) source {
	prev := c.prevLSN(at)
	s0, linearized := c.sharedLinearize[at]
	if !linearized {
		return func(tn string) source { return c.model.source(prev, tn) }
	}
	meta := prev
	if m, ok := c.beforeMeta[at]; ok {
		meta = m
	}
	return func(tn string) source { return c.model.tenantSharedSource(meta, prev, s0, tn) }
}

// madeCommit returns the commit that operation i made, and whether the
// history gives it one: the one commit of its marker when no other send
// shares the marker, the one commit of its key when i is the send that ran
// and committed (executor), or the commit of a key that committed more than
// once that assignMultiCommitOps gave i. The commits of a key are those of
// each of its sends (attribute), so a send that failed has them too, and
// made none of them.
func (c *TxChecker) madeCommit(i int) (logentry.LSN, bool) {
	at, g := c.committed[i], c.group[i]
	switch {
	case len(at) == 0:
		return 0, false
	case g < 0:
		return at[0], len(at) == 1 && len(c.sends(i)) == 1
	case len(at) == 1:
		return at[0], c.executor(g) == i
	}
	for _, lsn := range at {
		if c.multiAssigned[lsn] && c.commitOp[lsn] == i {
			return lsn, true
		}
	}
	return 0, false
}

// snapshotStatement returns statement j of operation i in the names of the
// state before its commit at: the statement that ran across a rename in the
// canonical text of those names (renamedSteps), or the statement as the
// operation sent it.
func (c *TxChecker) snapshotStatement(i, j int, at logentry.LSN) (syntax.Statement, error) {
	steps, ok := c.boundSteps[at]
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
		otherTn, _ := other.Request.Tenant.Get()
		if other.Worker == op.Worker || other.Request.Life != op.Request.Life || otherTn != tn {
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
	if op.Request == nil {
		return false
	}
	qBody, ok := op.Request.Query()
	return ok && qBody.PageProbe && op.Reason == reasons.InvalidValue.Reason()
}
