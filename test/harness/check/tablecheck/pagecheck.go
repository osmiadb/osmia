package tablecheck

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func isDirectOrderColumn(t *catalog.Table, sc checkcore.SortColumn) bool {
	if sc.Ref == nil || len(sc.Ref.Parts) <= 1 {
		return true
	}
	if len(sc.Ref.Parts) == 2 {
		_, isLink := t.LinkByName(sc.Ref.Parts[0].Name)
		return !isLink
	}
	return false
}

// CompletedOrder returns the explicit ORDER BY items followed by any remaining
// primary-key columns of t in the direction of the last explicit item.
func CompletedOrder(t *catalog.Table, order []checkcore.SortColumn) []checkcore.SortColumn {
	out := slices.Clone(order)
	if len(out) == 0 || t == nil {
		return out
	}
	lastDesc := out[len(out)-1].Desc
	seen := make(map[string]bool, len(out))
	for _, sc := range out {
		if isDirectOrderColumn(t, sc) {
			seen[sc.Name] = true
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
		out = append(out, checkcore.SortColumn{Name: name, Desc: lastDesc, NullsFirst: lastDesc})
	}
	return out
}

// CompareOrderKeys compares two completed ORDER BY key tuples according to order.
func CompareOrderKeys(a, b []history.Value, order []checkcore.SortColumn) (int, error) {
	if len(a) != len(order) || len(b) != len(order) {
		return 0, fmt.Errorf("order key lengths %d and %d do not match %d sort columns", len(a), len(b), len(order))
	}
	for i, sc := range order {
		c, err := sqlmodel.SortOrder(a[i], b[i], sc.Desc, sc.NullsFirst)
		if err != nil {
			return 0, err
		}
		if c != 0 {
			return c, nil
		}
	}
	return 0, nil
}

// HasRangeBeyond reports whether ps has at least one in-range row strictly beyond key.
func HasRangeBeyond(ps *sqlmodel.Paged, key []history.Value, isPrev bool) bool {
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

// ReadOrder returns the rows of ps in the direction of b and the count of rows
// before b's boundary.
func ReadOrder(ps *sqlmodel.Paged, b *checkcore.PageBoundary) (rows []sqlmodel.PagedRow, before int, err error) {
	rows = ps.Rows
	if b == nil {
		return rows, 0, nil
	}
	if b.IsPrev {
		rows = slices.Clone(rows)
		slices.Reverse(rows)
	}
	if b.Key == nil {
		return rows, 0, nil
	}
	for _, r := range rows {
		c, cerr := ps.Compare(r.Key, b.Key)
		if cerr != nil {
			return nil, 0, cerr
		}
		if b.IsPrev {
			c = -c
		}
		if c > 0 || (c == 0 && b.Inclusive) {
			break
		}
		before++
	}
	return rows, before, nil
}

// MatchPageResult checks whether got matches the expected page of ps for step
// with optional boundary b, recording emitted tokens into nextBounds.
func MatchPageResult(ps *sqlmodel.Paged, step history.Step, got history.StepResult, method string, b *checkcore.PageBoundary, nextBounds map[string]checkcore.PageBoundary) (string, error) {
	if len(got.Rows) > int(step.PageSize) {
		return fmt.Sprintf("returned %d rows, exceeding page_size %d", len(got.Rows), step.PageSize), nil
	}
	if method != history.MethodQuery && (got.MatchedCount != uint64(len(got.Rows)) || got.ChangedCount != 0) {
		return fmt.Sprintf("returned counts (matched_count=%d, changed_count=%d) for %d rows", got.MatchedCount, got.ChangedCount, len(got.Rows)), nil
	}
	isPrev := b != nil && b.IsPrev
	if step.PageToken == "" && got.PrevPageToken != "" {
		return "returned non-empty prev_page_token on the first page", nil
	}
	if step.PageToken != "" && !isPrev && got.PrevPageToken == "" {
		return "returned empty prev_page_token on a continuation forward page", nil
	}
	if step.PageToken != "" && isPrev && got.NextPageToken == "" {
		return "returned empty next_page_token on a backward page", nil
	}
	rows, before, err := ReadOrder(ps, b)
	if err != nil {
		return "", err
	}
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
	place := checkcore.PlaceAt
	if b != nil {
		place = b.Place
	}
	lo, hi := before, before
	switch place {
	case checkcore.PlaceAtOrPast:
		hi = len(rows)
	case checkcore.PlaceAtOrBefore:
		lo = 0
	case checkcore.PlaceUnknown:
		lo, hi = 0, len(rows)
	case checkcore.PlaceAt:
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
	} else if place == checkcore.PlaceAt || place == checkcore.PlaceAtOrBefore {
		end = before
	}
	switch {
	case full && end < len(rows) && ahead == "":
		return "returned empty continuation token when more rows exist", nil
	case full && end == len(rows) && ahead != "" && !HasRangeBeyond(ps, rows[end-1].Key, isPrev):
		return "returned non-empty continuation token at the end of the range", nil
	case !full && ahead == "" && end < len(rows) && (len(gotRows) > 0 || place == checkcore.PlaceAt || place == checkcore.PlaceAtOrBefore):
		return fmt.Sprintf("returned %d rows and no continuation token, want %d", len(gotRows), min(len(rows)-end+len(gotRows), int(step.PageSize))), nil
	}
	if nextBounds != nil {
		bounds := PageBounds(step, b, len(got.Rows), ahead, back, func(first bool) ([]history.Value, bool) {
			if first {
				return rows[from].Key, true
			}
			return rows[end-1].Key, true
		})
		for _, tok := range slices.Sorted(maps.Keys(bounds)) {
			nextBounds[tok] = bounds[tok]
		}
	}
	return "", nil
}

// PageBounds returns the logical boundaries of the tokens ahead and back of a
// page of n rows.
func PageBounds(step history.Step, b *checkcore.PageBoundary, n int, ahead, back string, key func(first bool) ([]history.Value, bool)) map[string]checkcore.PageBoundary {
	isPrev := b != nil && b.IsPrev
	at := func(key []history.Value, prev, inclusive bool, place checkcore.BoundPlace) checkcore.PageBoundary {
		return checkcore.PageBoundary{SQL: step.SQL, Params: step.Params, Key: key, IsPrev: prev, Inclusive: inclusive, Place: place}
	}
	out := map[string]checkcore.PageBoundary{}
	switch {
	case n > 0:
		if k, ok := key(true); ok && back != "" {
			out[back] = at(k, !isPrev, false, checkcore.PlaceAt)
		}
		if k, ok := key(false); ok && ahead != "" {
			place := checkcore.PlaceAt
			if n < int(step.PageSize) {
				place = checkcore.PlaceAtOrPast
			}
			out[ahead] = at(k, isPrev, false, place)
		}
	case b == nil:
		if ahead != "" {
			out[ahead] = at(nil, false, false, checkcore.PlaceAtOrPast)
		}
	default:
		if back != "" {
			place := b.Place.Reversed()
			if b.Key == nil {
				place = checkcore.PlaceUnknown
			}
			out[back] = at(b.Key, !isPrev, true, place)
		}
		if ahead != "" {
			out[ahead] = at(b.Key, isPrev, b.Inclusive, b.Place.Ahead())
		}
	}
	return out
}

// ExtractRowOrderKey extracts the completed ORDER BY key from row if all
// completed columns appear in cols.
func ExtractRowOrderKey(cols []history.Column, row []history.Value, completed []checkcore.SortColumn) ([]history.Value, bool) {
	key := make([]history.Value, len(completed))
	for i, sc := range completed {
		pos := slices.IndexFunc(cols, func(c history.Column) bool { return c.Name == sc.Name })
		if pos < 0 || pos >= len(row) {
			return nil, false
		}
		key[i] = sqlmodel.ResultValue(row[pos])
	}
	return key, true
}

// BuildTokenBounds derives the logical boundary of every emitted page_token in
// h from observed rows.
func BuildTokenBounds(h *checkcore.HistoryIndex, model checkcore.ModelView, f *checkcore.Findings) map[string]checkcore.PageBoundary {
	bounds := map[string]checkcore.PageBoundary{}
	order := make([]int, 0, len(h.Ops))
	for i, op := range h.Ops {
		if op.Request == nil {
			continue
		}
		order = append(order, i)
	}
	slices.SortStableFunc(order, func(a, b int) int {
		ea, eb := h.Ops[a].Ended, h.Ops[b].Ended
		if ea < 0 {
			ea = h.Ops[a].Invoked
		}
		if eb < 0 {
			eb = h.Ops[b].Invoked
		}
		return cmp.Compare(ea, eb)
	})
	for _, i := range order {
		op := h.Ops[i]
		res := checkcore.Results(op)
		if len(res) == 0 || h.Refused[i] {
			continue
		}
		for j, s := range h.Statements[i] {
			if j >= len(res) || op.Request.Steps()[j].PageSize == 0 {
				continue
			}
			q, ok := s.(*syntax.Query)
			if !ok {
				continue
			}
			spec, err := checkcore.ReadOf(q)
			var orderCols []checkcore.SortColumn
			switch ord := spec.Order.(type) {
			case checkcore.ColumnOrder:
				orderCols = ord.Columns
			case checkcore.NoOrder, checkcore.ExprOrder:
			}
			if err != nil || len(spec.Tables) != 1 || len(orderCols) == 0 {
				continue
			}
			t, ok := model.LatestTable(spec.Tables[0])
			if !ok {
				continue
			}
			completed := CompletedOrder(&t, orderCols)
			step := op.Request.Steps()[j]
			sr := res[j]
			var b *checkcore.PageBoundary
			if step.PageToken != "" {
				tb, ok := bounds[step.PageToken]
				if !ok {
					tb = checkcore.PageBoundary{IsPrev: step.PageDir == history.PageBackward, Place: checkcore.PlaceUnknown}
				}
				b = &tb
			}
			ahead, back := sr.NextPageToken, sr.PrevPageToken
			if b != nil && b.IsPrev {
				ahead, back = back, ahead
			}
			if len(sr.Rows) == 0 && ahead != "" {
				f.RecordScene(checkcore.ScenePageStoppedWithNoRow, 1)
			}
			bnds := PageBounds(step, b, len(sr.Rows), ahead, back, func(first bool) ([]history.Value, bool) {
				r := 0
				if first == (b != nil && b.IsPrev) {
					r = len(sr.Rows) - 1
				}
				return ExtractRowOrderKey(sr.Columns, sr.Rows[r], completed)
			})
			for _, tok := range slices.Sorted(maps.Keys(bnds)) {
				nb := bnds[tok]
				nb.Tenant, _ = op.Request.Tenant.Get()
				bounds[tok] = nb
			}
		}
	}
	return bounds
}

// CheckPageChains verifies multi-request Query pagination chains.
func CheckPageChains(h *checkcore.HistoryIndex, model checkcore.ModelView, f *checkcore.Findings) {
	type chainKey struct {
		life, worker, chain int
	}
	chains := map[chainKey][]int{}
	for i, op := range h.Ops {
		if op.Request == nil {
			continue
		}
		opTn, hasTn := op.Request.Tenant.Get()
		if op.Outcome == history.Fail && op.Reason == reasons.InvalidRequest.Reason() && hasTn && workload.HasPagedStep(op.Request.Steps()) {
			f.AddViolation("TN-1", "paginated operation %d for tenant %q was rejected with INVALID_REQUEST (%s)", op.ID, opTn, op.Error)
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
	keys := slices.SortedFunc(maps.Keys(chains), func(a, b chainKey) int {
		if c := cmp.Compare(a.life, b.life); c != 0 {
			return c
		}
		if c := cmp.Compare(a.worker, b.worker); c != 0 {
			return c
		}
		return cmp.Compare(a.chain, b.chain)
	})
	for _, k := range keys {
		list := chains[k]
		slices.SortFunc(list, func(a, b int) int { return cmp.Compare(h.Ops[a].Invoked, h.Ops[b].Invoked) })
		var (
			fwdLastKey   []history.Value
			hasFwdLast   bool
			bwdBoundKey  []history.Value
			hasBwdBound  bool
			bwdInclusive bool
			fwdCut       bool
		)
		for idx, i := range list {
			op := h.Ops[i]
			if op.Outcome != history.OK || op.Response == nil || len(op.Response.Results) != 1 || len(op.Request.Steps()) != 1 || h.Refused[i] {
				continue
			}
			step := op.Request.Steps()[0]
			sr := op.Response.Results[0]
			q, ok := h.Statements[i][0].(*syntax.Query)
			if !ok {
				continue
			}
			spec, err := checkcore.ReadOf(q)
			var orderCols []checkcore.SortColumn
			switch ord := spec.Order.(type) {
			case checkcore.ColumnOrder:
				orderCols = ord.Columns
			case checkcore.NoOrder, checkcore.ExprOrder:
			}
			if err != nil || len(spec.Tables) != 1 || len(orderCols) == 0 {
				continue
			}
			t, ok := model.LatestTable(spec.Tables[0])
			if !ok {
				continue
			}
			completed := CompletedOrder(&t, orderCols)
			if len(sr.Rows) > int(step.PageSize) {
				f.AddViolation("TX-3", "paginated Query operation %d (chain %d) returned %d rows, exceeding page_size %d", op.ID, k.chain, len(sr.Rows), step.PageSize)
			}
			if idx == 0 && step.PageToken == "" && sr.PrevPageToken != "" {
				f.AddViolation("TX-3", "paginated Query operation %d (chain %d) returned non-empty prev_page_token on page 0", op.ID, k.chain)
			}
			rowKeys := make([][]history.Value, 0, len(sr.Rows))
			for r, row := range sr.Rows {
				rk, ok := ExtractRowOrderKey(sr.Columns, row, completed)
				if !ok {
					rowKeys = nil
					break
				}
				if r > 0 {
					c, cerr := CompareOrderKeys(rowKeys[r-1], rk, completed)
					if cerr != nil || c >= 0 {
						f.AddViolation("TX-3", "paginated Query operation %d (chain %d) rows %d and %d do not strictly advance in completed ORDER BY order: %s vs %s", op.ID, k.chain, r-1, r, history.RowText(rowKeys[r-1]), history.RowText(rk))
					}
				}
				rowKeys = append(rowKeys, rk)
			}
			if len(sr.Rows) > 0 && len(rowKeys) == 0 {
				continue
			}
			if step.PageDir != history.PageBackward {
				if step.PageToken != "" && sr.PrevPageToken == "" {
					f.AddViolation("TX-3", "paginated forward Query operation %d (chain %d) returned empty prev_page_token", op.ID, k.chain)
				}
				if len(rowKeys) > 0 {
					if hasFwdLast {
						c, cerr := CompareOrderKeys(fwdLastKey, rowKeys[0], completed)
						if cerr != nil || c >= 0 {
							f.AddViolation("TX-3", "paginated forward Query operation %d (chain %d) did not strictly advance past prior page boundary: %s vs %s", op.ID, k.chain, history.RowText(fwdLastKey), history.RowText(rowKeys[0]))
						}
					}
					fwdLastKey, hasFwdLast = rowKeys[len(rowKeys)-1], true
					bwdBoundKey, hasBwdBound, bwdInclusive = rowKeys[0], true, false
				} else if hasFwdLast && !fwdCut {
					bwdBoundKey, hasBwdBound, bwdInclusive = fwdLastKey, true, true
				} else {
					hasBwdBound = false
				}
				fwdCut = sr.NextPageToken != "" && len(sr.Rows) < int(step.PageSize)
			} else {
				if sr.NextPageToken == "" {
					f.AddViolation("TX-3", "paginated backward Query operation %d (chain %d) returned empty next_page_token", op.ID, k.chain)
				}
				if len(rowKeys) > 0 {
					if hasBwdBound {
						c, cerr := CompareOrderKeys(rowKeys[len(rowKeys)-1], bwdBoundKey, completed)
						bad := cerr != nil || (bwdInclusive && c > 0) || (!bwdInclusive && c >= 0)
						if bad {
							f.AddViolation("TX-3", "paginated backward Query operation %d (chain %d) did not move strictly before prior boundary: %s vs %s", op.ID, k.chain, history.RowText(rowKeys[len(rowKeys)-1]), history.RowText(bwdBoundKey))
						}
					}
					bwdBoundKey, hasBwdBound, bwdInclusive = rowKeys[0], true, false
				}
			}
		}
	}
}

// SingleSnapshotInput supplies the matched snapshots and callbacks needed to
// check multi-page single-snapshot transactions.
type SingleSnapshotInput struct {
	History           *checkcore.HistoryIndex
	Idempotency       *checkcore.IdempotencyIndex
	Model             checkcore.ModelView
	MatchedLSN        map[int]logentry.LSN
	MatchedSharedSnap map[int]checkcore.SharedSnap
	SharedLinearizeAt func(logentry.LSN) (logentry.LSN, bool)
	BeforeMetaAt      func(logentry.LSN) (logentry.LSN, bool)
	MatchWalk         func(i int, hasSnap bool, done []int, accept checkcore.AcceptState) (checkcore.SharedSnap, bool, error)
}

// CheckSingleSnapshotPagination verifies forward concatenation and backward
// walk equivalence for multi-page single-snapshot ExecuteTx / Transaction ops.
func CheckSingleSnapshotPagination(in SingleSnapshotInput, f *checkcore.Findings) error {
	h := in.History
	done := h.Done()
	for i, op := range h.Ops {
		if op.Request == nil || op.Request.Method() == history.MethodQuery || checkcore.Replayed(op) || h.Refused[i] {
			continue
		}
		res := checkcore.Results(op)
		if len(res) == 0 {
			continue
		}
		var pageSteps []int
		for j := range h.Statements[i] {
			if j < len(res) && op.Request.Steps()[j].PageSize > 0 {
				pageSteps = append(pageSteps, j)
			}
		}
		if len(pageSteps) < 2 {
			continue
		}
		snapLSN, hasSnap := in.MatchedLSN[i]
		snapShared, hasSharedSnap := in.MatchedSharedSnap[i]
		sceneLSN := snapLSN
		if !hasSnap {
			sceneLSN = snapShared.Tenant
		}
		commitLSN, fromCommit := h.MadeCommit(in.Idempotency, i)
		if fromCommit {
			if !hasSnap && !hasSharedSnap {
				sceneLSN = h.PrevLSN(commitLSN)
			}
			snapLSN, hasSnap, hasSharedSnap = h.PrevLSN(commitLSN), true, false
		}
		if !hasSnap && !hasSharedSnap {
			continue
		}
		if !hasSnap {
			snapLSN = snapShared.Tenant
		}
		firstIdx := pageSteps[0]
		firstStep := op.Request.Steps()[firstIdx]
		if firstStep.PageToken != "" {
			continue
		}
		stmt := h.Statements[i][firstIdx]
		if fromCommit {
			var err error
			if stmt, err = SnapshotStatement(h, i, firstIdx, commitLSN); err != nil {
				return err
			}
		}
		q, ok := stmt.(*syntax.Query)
		if !ok {
			continue
		}
		spec, err := checkcore.ReadOf(q)
		var orderCols []checkcore.SortColumn
		switch ord := spec.Order.(type) {
		case checkcore.ColumnOrder:
			orderCols = ord.Columns
		case checkcore.NoOrder, checkcore.ExprOrder:
		}
		if err != nil || len(spec.Tables) != 1 || len(orderCols) == 0 {
			continue
		}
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
			if j > firstIdx {
				wrote := false
				for k := firstIdx; k < j; k++ {
					if _, isQ := h.Statements[i][k].(*syntax.Query); !isQ {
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
		if fwdComplete && fwdChained {
			var bwdAll []string
			hasBwd := bwdComplete && bwdChained && len(bwdPages) > 0
			if hasBwd {
				for p := len(bwdPages) - 1; p >= 0; p-- {
					bwdAll = append(bwdAll, bwdPages[p]...)
				}
				bwdAll = append(bwdAll, lastFwdPage...)
			}
			walk := func(srcOf func(tn string) checkcore.Source) (want []string, fwdOK, bwdOK, failed bool, err error) {
				opTn, _ := op.Request.Tenant.Get()
				ps, err := spec.Page(in.Model, srcOf(opTn), opTn, firstStep.Params)
				if _, isFail := errors.AsType[*sqlmodel.FailError](err); isFail {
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
			srcOf := func(tn string) checkcore.Source { return in.Model.Source(snapLSN, tn) }
			switch {
			case fromCommit:
				srcOf = CommitSource(h, in.Model, in.SharedLinearizeAt, in.BeforeMetaAt, commitLSN)
			case !hasSnap:
				srcOf = func(tn string) checkcore.Source {
					return checkcore.TenantSharedSource(in.Model, snapShared.Meta, snapShared.Tenant, snapShared.Shard0, tn)
				}
			}
			wantAll, fwdOK, bwdOK, failed, err := walk(srcOf)
			if err != nil {
				return fmt.Errorf("operation %d at LSN %d: %w", op.ID, snapLSN, err)
			}
			if !failed && (!fwdOK || !bwdOK) && !fromCommit && in.MatchWalk != nil {
				matched, found, err := in.MatchWalk(i, hasSnap, done, func(srcOf func(tn string) checkcore.Source) (bool, error) {
					_, fwdOK, bwdOK, failed, err := walk(srcOf)
					return !failed && fwdOK && bwdOK, err
				})
				if err != nil {
					return fmt.Errorf("operation %d: %w", op.ID, err)
				}
				if found {
					fwdOK, bwdOK = true, true
					snapLSN, sceneLSN = matched.Tenant, matched.Tenant
				}
			}
			if !failed {
				if !fwdOK {
					f.AddViolation("TX-3", "single-snapshot forward pagination of operation %d at LSN %d returned %d rows, differing from the unpaginated PK-tie-broken result (%d rows)", op.ID, snapLSN, len(fwdRows), len(wantAll))
				}
				if !bwdOK {
					f.AddViolation("TX-3", "single-snapshot backward pagination of operation %d at LSN %d reassembled %d rows, differing from the unpaginated PK-tie-broken result (%d rows)", op.ID, snapLSN, len(bwdAll), len(wantAll))
				}
			}
		}
		opTn, _ := op.Request.Tenant.Get()
		if op.Request.Method() == history.MethodTransaction && HasConcurrentCommitMutation(h, i, sceneLSN, spec.Tables[0], opTn) {
			f.RecordScene(checkcore.SceneInteractiveSameSnapshotPagination, 1)
		}
	}
	return nil
}

// CommitSource returns the tables of the state before commit at.
func CommitSource(h *checkcore.HistoryIndex, model checkcore.ModelView, sharedLinearizeAt, beforeMetaAt func(logentry.LSN) (logentry.LSN, bool), at logentry.LSN) func(tn string) checkcore.Source {
	prev := h.PrevLSN(at)
	var s0 logentry.LSN
	var linearized bool
	if sharedLinearizeAt != nil {
		s0, linearized = sharedLinearizeAt(at)
	}
	if !linearized {
		return func(tn string) checkcore.Source { return model.Source(prev, tn) }
	}
	meta := prev
	if beforeMetaAt != nil {
		if m, ok := beforeMetaAt(at); ok {
			meta = m
		}
	}
	return func(tn string) checkcore.Source { return checkcore.TenantSharedSource(model, meta, prev, s0, tn) }
}

// SnapshotStatement returns statement j of operation i in the names of the
// state before its commit at.
func SnapshotStatement(h *checkcore.HistoryIndex, i, j int, at logentry.LSN) (syntax.Statement, error) {
	steps, ok := h.BoundSteps[at]
	if !ok {
		return h.Statements[i][j], nil
	}
	p, err := syntax.Parse(steps[j].SQL)
	if err != nil {
		return nil, fmt.Errorf("the text %q of statement %d of operation %d: %w", steps[j].SQL, j, h.Ops[i].ID, err)
	}
	if len(steps[j].StepParams) > 0 {
		return p.Statement, nil
	}
	return sqlmodel.Resolve(p.Statement, steps[j].Params)
}

// HasConcurrentCommitMutation reports whether another worker committed an
// INSERT, UPDATE, or DELETE on table in tenant strictly after snapLSN while
// opIdx was open.
func HasConcurrentCommitMutation(h *checkcore.HistoryIndex, opIdx int, snapLSN logentry.LSN, table, tn string) bool {
	op := h.Ops[opIdx]
	if op.Ended < 0 {
		return false
	}
	for _, lsn := range h.LSNs {
		if lsn <= snapLSN {
			continue
		}
		j, ok := h.CommitOp[lsn]
		if !ok || j == opIdx {
			continue
		}
		other := h.Ops[j]
		otherTn, _ := other.Request.Tenant.Get()
		if other.Worker == op.Worker || other.Request.Life != op.Request.Life || otherTn != tn {
			continue
		}
		if other.Ended < 0 || other.Ended > op.Ended || other.Ended < op.Invoked {
			continue
		}
		if OpMutatesTable(h.Statements[j], table) {
			return true
		}
	}
	return false
}

// OpMutatesTable reports whether any statement in stmts is an INSERT, UPDATE,
// or DELETE targeting table.
func OpMutatesTable(stmts []syntax.Statement, table string) bool {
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

// IsInvalidPageProbe reports whether op intentionally sends an invalid or
// mismatched page_token expecting INVALID_VALUE.
func IsInvalidPageProbe(op history.Op) bool {
	if op.Request == nil {
		return false
	}
	qBody, ok := op.Request.Query()
	if !ok {
		return false
	}
	pr, hasProbe := qBody.Probe.Get()
	return hasProbe && pr == history.PageQueryProbe() && op.Reason == reasons.InvalidValue.Reason()
}
