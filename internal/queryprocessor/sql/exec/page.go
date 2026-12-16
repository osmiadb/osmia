package exec

import (
	"crypto/sha256"
	"errors"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ExecutePage runs the plan p with optional pagination parameters page.
// When page.Size == 0, behavior matches Execute.
func ExecutePage(tx Txn, acct *account.Statement, p plan.Plan, params *bind.ParamValues, lead Leader, page PageRequest) (Result, error) {
	if page.Size == 0 {
		return Execute(tx, acct, p, params, lead)
	}
	r, env := newRun(tx, acct, p, params, lead)
	res, err := r.executePage(p, env, page)
	if cerr := r.closeCursors(); cerr != nil {
		return Result{}, errors.Join(err, cerr)
	}
	return res, err
}

func (r *run) executePage(p plan.Plan, env *bind.Env, page PageRequest) (Result, error) {
	switch p := p.(type) {
	case *plan.Select:
		res := collected{acct: r.acct, rows: [][]types.Value{}}
		n, tokens, err := r.selectPage(p, env, page, &res)
		if err != nil {
			return Result{}, err
		}
		return Result{
			Count:         n,
			Columns:       res.columns,
			Rows:          res.rows,
			NextPageToken: tokens.Next,
			PrevPageToken: tokens.Prev,
		}, nil
	case *plan.Explain:
		if err := validateExplainPageToken(p, env, page); err != nil {
			return Result{}, err
		}
		return explain(r.tx, r.acct, p)
	}
	return r.execute(p, env)
}

// StreamPage runs the plan p of a query with optional pagination parameters
// page, passing columns and rows to out and returning the page tokens.
func StreamPage(tx Txn, acct *account.Statement, p plan.Plan, params *bind.ParamValues, lead Leader, page PageRequest, out Rows) (PageTokens, error) {
	if page.Size == 0 {
		return PageTokens{}, Stream(tx, acct, p, params, lead, out)
	}
	if s, ok := p.(*plan.Select); ok {
		r, env := newRun(tx, acct, p, params, lead)
		_, tokens, err := r.selectPage(s, env, page, out)
		return tokens, errors.Join(err, r.closeCursors())
	}
	res, err := ExecutePage(tx, acct, p, params, lead, page)
	if err != nil {
		return PageTokens{}, err
	}
	if err := out.Columns(res.Columns); err != nil {
		return PageTokens{}, err
	}
	for _, row := range res.Rows {
		if err := out.Row(row); err != nil {
			return PageTokens{}, err
		}
	}
	return PageTokens{Next: res.NextPageToken, Prev: res.PrevPageToken}, nil
}

// validateExplainPageToken checks the page token of the request page of the
// EXPLAIN p in env against the page of its SELECT: the page of the branch
// that the run takes, for a SELECT with ORDER BY SWITCH.
func validateExplainPageToken(p *plan.Explain, env *bind.Env, page PageRequest) error {
	if page.Token == "" {
		return nil
	}
	sel, ok := p.Of.(*plan.Select)
	if !ok {
		return invalidPageToken()
	}
	sel, err := selectBranch(sel, env)
	if err != nil {
		return err
	}
	if sel.Page == nil {
		return invalidPageToken()
	}
	_, err = decodePageToken(page.Token, page.Fingerprint, sel.Page.Order)
	return err
}

func (r *run) selectPage(p *plan.Select, env *bind.Env, page PageRequest, out Rows) (uint64, PageTokens, error) {
	p, err := selectBranch(p, env)
	if err != nil {
		return 0, PageTokens{}, err
	}
	pp := p.Page
	var (
		tok    decodedPageToken
		hasTok bool
	)
	if page.Token != "" {
		var err error
		tok, err = decodePageToken(page.Token, page.Fingerprint, pp.Order)
		if err != nil {
			return 0, PageTokens{}, err
		}
		hasTok = true
	}
	if err := out.Columns(p.Columns); err != nil {
		return 0, PageTokens{}, err
	}
	if pp.Stream != nil {
		return r.streamSelectPage(pp, hasTok, tok, page, env, out)
	}
	if pp.DeadLetters != nil {
		return r.deadLetterSelectPage(pp, hasTok, tok, page, env, out)
	}
	if pp.Unsettled != nil {
		return r.unsettledSelectPage(pp, hasTok, tok, page, env, out)
	}
	if pp.KeyOrder != plan.NoKeyOrder {
		// left is the row on which the bounds of the scan read the tenant
		// column of the table, and the paths that start at it.
		left, skip, err := r.foldRow(pp.Scan, nil, env)
		if err != nil {
			return 0, PageTokens{}, err
		}
		if skip {
			return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), nil
		}
		if bp := pp.Scan.Bitmap; bp != nil {
			if bp.CrossLinkOrder != nil {
				return r.runCrossLinkKeyOrderPage(pp, left, hasTok, tok, page, env, out)
			}
			if bp.OrderByPK {
				if !hasTok || !tok.skipValue {
					var scope *account.Statement
					defer func() {
						if scope != nil {
							scope.Release()
						}
					}()
					getAcct := func() *account.Statement {
						if scope == nil {
							scope = r.acct.Scope()
						}
						return scope
					}
					var whereExpr *access.BitmapExpr
					if where := usedWhere(bp.Where, env); where != nil {
						var err error
						if whereExpr, err = r.evalBitmapExpr(where, left, env, getAcct, bitmapRowSource(bp), catalog.HasBitmapIndexes(pp.Scan.Table.Def)); err != nil {
							return 0, PageTokens{}, err
						}
					}
					localWhere, lazyLinks := splitTopLevelAdaptiveLinks(whereExpr)
					pkRange, pkEmpty, localWhere := splitTopLevelPKRange(localWhere)
					if pkEmpty {
						return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), nil
					}
					rng := access.Range{Key: catalog.Key{Kind: catalog.PrimaryKeyKind}}
					if pkRange != nil {
						rng = *pkRange
					}
					var boundary *access.PageBoundary
					canKeyOrder := true
					if hasTok {
						boundary, canKeyOrder = buildPageBoundary(pp, rng, tok)
					}
					if canKeyOrder {
						return r.runKeyOrderPage(pp, r.tablePageScan(pp, rng, bp.PKSource, localWhere, lazyLinks, boundary, page), hasTok, tok, page, env, out)
					}
				}
			} else if len(bp.OrderBy) >= 1 {
				return r.runBitmapKeyOrderPage(pp, left, hasTok, tok, page, env, out)
			}
		} else if !hasTok || !tok.skipValue {
			var scope *account.Statement
			defer func() {
				if scope != nil {
					scope.Release()
				}
			}()
			var rbuf rangeBuffer
			rng, ok, err := values(pp.Scan.Range, left, env, func() *account.Statement {
				if scope == nil {
					scope = r.acct.Scope()
				}
				return scope
			}, &rbuf)
			if err != nil {
				return 0, PageTokens{}, err
			}
			if !ok {
				return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), nil
			}
			var boundary *access.PageBoundary
			canKeyOrder := true
			if hasTok {
				boundary, canKeyOrder = buildPageBoundary(pp, rng, tok)
			}
			if canKeyOrder {
				return r.runKeyOrderPage(pp, r.tablePageScan(pp, rng, pp.Scan, nil, nil, boundary, page), hasTok, tok, page, env, out)
			}
		}
	}
	return r.runHeapPage(pp, func(fn func(row access.Row, size int) (bool, error)) error {
		return r.scanWhere(pp.Scan, pp.Where, env, fn)
	}, hasTok, tok, page, env, out)
}

// pageScan reads the rows of a page in the order of its keys, or in the
// reverse order when reverse is true, and acts on the PageAction of fn.
type pageScan func(reverse bool, fn func(row access.Row, size int) (access.PageAction, error)) (access.PageScanResult, error)

// tablePageScan returns the pageScan of the range rng of the table of pp,
// through the source src, from boundary.
func (r *run) tablePageScan(pp *plan.PagePlan, rng access.Range, src catalog.ReadSource, where *access.BitmapExpr, lazyLinks []access.AdaptiveLinkPred, boundary *access.PageBoundary, page PageRequest) pageScan {
	return func(reverse bool, fn func(row access.Row, size int) (access.PageAction, error)) (access.PageScanResult, error) {
		opts := access.PageScanOptions{
			Reverse:   reverse,
			Boundary:  boundary,
			Where:     where,
			LazyLinks: lazyLinks,
			ScanLimit: page.ScanLimit,
		}
		return access.ScanPage(r.tx, r.acct, r.table(pp.Scan.Table.TableRef), rng, src, opts, fn)
	}
}

// streamSelectPage runs the paginated SELECT pp of the events of a Stream.
// A read of the visible events in the order of seq reads a page of the index
// by sequence number, and a read of the scheduled events in the order of
// visible_at a page of their index by visible_at. A read in another order
// reads every event of the range, as runHeapPage does. A paginated SELECT
// reads one tenant, or the events with no tenant.
func (r *run) streamSelectPage(pp *plan.PagePlan, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	if hasTok && tok.skipValue {
		return 0, PageTokens{}, invalidPageToken()
	}
	sp := pp.Stream
	rng, ok, err := streamRange(sp.Scan, r.tx.Tenant(), nil, env)
	if err != nil {
		return 0, PageTokens{}, err
	}
	if !ok {
		return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), nil
	}
	if pp.KeyOrder == plan.NoKeyOrder {
		return r.runHeapPage(pp, func(fn func(row access.Row, size int) (bool, error)) error {
			err := r.scanEvents(sp.Scan, rng, func(values []types.Value) error {
				ok, err := holds(pp.Where, values, env)
				if err != nil || !ok {
					return err
				}
				more, err := fn(access.Row{Values: values}, account.ValuesMemorySize(values))
				if err == nil && !more {
					err = errEnough
				}
				return err
			})
			if errors.Is(err, errEnough) {
				return nil
			}
			return err
		}, hasTok, tok, page, env, out)
	}
	timeIndex := catalog.IndexEmittedAt
	if sp.Scan.Scheduled {
		timeIndex = catalog.IndexVisibleAt
	}
	seqRng, timeRng := rng, access.StreamRange{Tenant: rng.Tenant, Index: timeIndex}
	if rng.Index == catalog.IndexEmittedAt && !sp.Scan.Scheduled {
		seqRng, timeRng = access.StreamRange{Tenant: rng.Tenant}, rng
	} else if len(sp.TimeLower)+len(sp.TimeUpper) > 0 {
		byTime := *sp.Scan
		byTime.Index, byTime.Key, byTime.Lower, byTime.Upper = timeIndex, nil, sp.TimeLower, sp.TimeUpper
		if timeRng, ok, err = streamRange(&byTime, r.tx.Tenant(), nil, env); err != nil {
			return 0, PageTokens{}, err
		} else if !ok {
			return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), nil
		}
	}
	if sp.Scan.Scheduled {
		return r.scheduledKeyOrderPage(pp, timeRng, hasTok, tok, page, env, out)
	}
	opts := access.StreamPageOptions{ScanLimit: page.ScanLimit}
	if hasTok {
		opts.HasBoundary, opts.Boundary, opts.Inclusive = true, tok.values[sp.SeqKey].AsUint64(), tok.inclusive
	}
	scan := func(reverse bool, fn func(row access.Row, size int) (access.PageAction, error)) (access.PageScanResult, error) {
		opts.Reverse = reverse
		return access.ScanStreamPage(r.tx, sp.Scan, r.acct, r.stream(sp.Scan.Stream.StreamRef), seqRng, timeRng, opts, func(values []types.Value, size int) (access.PageAction, error) {
			return fn(access.Row{Values: values}, size)
		})
	}
	return r.runKeyOrderPage(pp, scan, hasTok, tok, page, env, out)
}

// scheduledKeyOrderPage runs the paginated SELECT pp of the scheduled events
// of a Stream in the order of visible_at and then of seq: it reads a page of
// their index by visible_at, of the tenant and between the bounds of
// visible_at of rng, from the boundary of the token tok. The scan of pp is
// the source of the read.
func (r *run) scheduledKeyOrderPage(pp *plan.PagePlan, rng access.StreamRange, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	sp := pp.Stream
	opts := access.StreamPageOptions{ScanLimit: page.ScanLimit}
	if hasTok {
		opts.HasBoundary, opts.Inclusive = true, tok.inclusive
		opts.BoundaryAt, opts.Boundary = tok.values[sp.VisibleKey].AsTimestamp().Micros(), tok.values[sp.SeqKey].AsUint64()
	}
	scan := func(reverse bool, fn func(row access.Row, size int) (access.PageAction, error)) (access.PageScanResult, error) {
		opts.Reverse = reverse
		return access.ScanScheduledPage(r.tx, sp.Scan, r.acct, r.stream(sp.Scan.Stream.StreamRef), rng, opts, func(values []types.Value, size int) (access.PageAction, error) {
			return fn(access.Row{Values: values}, size)
		})
	}
	return r.runKeyOrderPage(pp, scan, hasTok, tok, page, env, out)
}

func emptyPageTokens(hasTok bool, tok decodedPageToken, fp [sha256.Size]byte) PageTokens {
	if !hasTok {
		return PageTokens{}
	}
	if tok.skipValue {
		if tok.isPrev {
			return PageTokens{Next: encodeSkipPageToken(false, fp, tok.values[0])}
		}
		return PageTokens{Prev: encodeSkipPageToken(true, fp, tok.values[0])}
	}
	if tok.isPrev {
		return PageTokens{Next: encodePageToken(false, true, fp, tok.values)}
	}
	return PageTokens{Prev: encodePageToken(true, true, fp, tok.values)}
}

// buildPageBoundary combines single-equality WHERE prefix column values from
// rng with the logical boundary values from tok. ok is false if a WHERE
// equality expression failed to evaluate at runtime and left a key column
// unbound.
func buildPageBoundary(pp *plan.PagePlan, rng access.Range, tok decodedPageToken) (*access.PageBoundary, bool) {
	def := pp.Scan.Table.Def
	b := &access.PageBoundary{
		ColValues: make([]types.Value, len(def.Columns)),
		HasCol:    make([]bool, len(def.Columns)),
		Inclusive: tok.inclusive,
	}
	keyColPos := scanKeyColumnPositions(def, rng.Key)
	for j, c := range rng.Columns {
		if j >= len(keyColPos) {
			break
		}
		pos := keyColPos[j]
		if pos >= len(pp.OneCol) || !pp.OneCol[pos] {
			continue
		}
		for _, vs := range c.Equal {
			if len(vs) == 1 {
				b.ColValues[pos] = vs[0]
				b.HasCol[pos] = true
				break
			}
		}
	}
	for i, k := range pp.Order {
		if k.Value.Slot >= 0 {
			b.ColValues[k.Value.Slot] = tok.values[i]
			b.HasCol[k.Value.Slot] = true
		} else if lp, ok := k.Value.LinkCol.DirectLocalPos(0); ok {
			b.ColValues[lp] = tok.values[i]
			b.HasCol[lp] = true
		}
	}
	for pos, isOne := range pp.OneCol {
		if isOne && !b.HasCol[pos] {
			return nil, false
		}
	}
	return b, true
}

func scanKeyColumnPositions(def *catalog.Table, k catalog.Key) []int {
	var ids []catalog.ColumnID
	switch k.Kind {
	case catalog.PrimaryKeyKind:
		ids = def.PrimaryKey.Columns
	case catalog.UniqueKeyKind:
		for _, u := range def.Uniques {
			if uint32(u.ID) == k.ID {
				ids = u.Columns
				break
			}
		}
	case catalog.IndexKeyKind:
	}
	out := make([]int, len(ids))
	for i, id := range ids {
		pos, _ := def.ColumnIndex(id)
		out[i] = pos
	}
	return out
}

func (r *run) runKeyOrderPage(pp *plan.PagePlan, scan pageScan, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	isPrev := hasTok && tok.isPrev
	kvReverse := (pp.KeyOrder == plan.ReverseKeyOrder) != isPrev
	batching := needsItemsBatch(pp.Items, pp.StoredItem)

	if !isPrev {
		var (
			count          uint64
			firstOrderVals []types.Value
			lastOrderVals  []types.Value
			pageScope      *account.Statement
			rawRows        [][]types.Value
			rawOrderVals   [][]types.Value
			rawHeld        []int
		)
		if batching {
			pageScope = r.acct.Scope()
			defer pageScope.Release()
		}
		scanRes, err := scan(kvReverse, func(row access.Row, size int) (access.PageAction, error) {
			ok, err := holds(pp.Where, row.Values, env)
			if err != nil {
				return access.PageStop, err
			}
			if !ok {
				return access.PageContinue, nil
			}
			orderVals, err := evalOrderValues(pp.Order, row.Values, env)
			if err != nil {
				return access.PageStop, err
			}
			if batching {
				sz := account.RowMemorySize(size, row.Values) + orderKeysMemorySize(pp.Order, orderVals)
				if err := pageScope.Hold(sz); err != nil {
					return access.PageStop, err
				}
				rawRows = append(rawRows, row.Values)
				rawOrderVals = append(rawOrderVals, orderVals)
				rawHeld = append(rawHeld, sz)
			} else {
				proj, err := projectPageRow(pp, row.Values, orderVals, env)
				if err != nil {
					return access.PageStop, err
				}
				if err := out.Row(proj); err != nil {
					return access.PageStop, err
				}
			}
			tokenVals := orderVals
			if cursor := row.CursorValues(); cursor != nil {
				tokenVals, err = evalOrderValues(pp.Order, cursor, env)
				if err != nil {
					return access.PageStop, err
				}
			}
			if count == 0 {
				firstOrderVals = tokenVals
			}
			lastOrderVals = tokenVals
			count++
			if count == uint64(page.Size) {
				return access.PageLookahead, nil
			}
			return access.PageContinue, nil
		})
		if err != nil {
			return 0, PageTokens{}, err
		}
		if batching && len(rawRows) > 0 {
			if _, err := r.projectBatch(rawRows, nil, rawOrderVals, pp.Items, pp.StoredItem, env, func(i int, vals []types.Value, _ int) (bool, error) {
				pageScope.ReleaseBytes(rawHeld[i])
				rawHeld[i] = 0
				return true, out.Row(vals)
			}); err != nil {
				return 0, PageTokens{}, err
			}
		}
		var tokens PageTokens
		if scanRes.HasMore {
			if scanRes.CutOff {
				cutVals, err := evalOrderValues(pp.Order, scanRes.LastScannedRow, env)
				if err != nil {
					return 0, PageTokens{}, err
				}
				tokens.Next = encodePageToken(false, false, page.Fingerprint, cutVals)
			} else {
				tokens.Next = encodePageToken(false, false, page.Fingerprint, lastOrderVals)
			}
		}
		if hasTok {
			if count > 0 {
				tokens.Prev = encodePageToken(true, false, page.Fingerprint, firstOrderVals)
			} else {
				tokens.Prev = emptyPageTokens(hasTok, tok, page.Fingerprint).Prev
			}
		}
		return count, tokens, nil
	}

	// Reverse (prev_page_token) key-order scan: buffer rows in
	// statement_memory, reverse into ORDER BY order, then release each row
	// from revScope before emitting to out so collected does not double-count.
	revScope := r.acct.Scope()
	defer revScope.Release()
	var (
		revRows        [][]types.Value
		revOrderVals   [][]types.Value
		revSizes       []int
		firstOrderVals []types.Value // nearest to boundary -> last row in ORDER BY order
		lastOrderVals  []types.Value // furthest from boundary -> first row in ORDER BY order
	)
	scanRes, err := scan(kvReverse, func(row access.Row, size int) (access.PageAction, error) {
		ok, err := holds(pp.Where, row.Values, env)
		if err != nil {
			return access.PageStop, err
		}
		if !ok {
			return access.PageContinue, nil
		}
		orderVals, err := evalOrderValues(pp.Order, row.Values, env)
		if err != nil {
			return access.PageStop, err
		}
		if batching {
			sz := account.RowMemorySize(size, row.Values) + orderKeysMemorySize(pp.Order, orderVals)
			if err := revScope.Hold(sz); err != nil {
				return access.PageStop, err
			}
			revRows = append(revRows, row.Values)
			revOrderVals = append(revOrderVals, orderVals)
			revSizes = append(revSizes, sz)
		} else {
			proj, err := projectPageRow(pp, row.Values, orderVals, env)
			if err != nil {
				return access.PageStop, err
			}
			sz := account.CollectedRowSize(proj)
			if err := revScope.Hold(sz); err != nil {
				return access.PageStop, err
			}
			revRows = append(revRows, proj)
			revSizes = append(revSizes, sz)
		}
		tokenVals := orderVals
		if cursor := row.CursorValues(); cursor != nil {
			tokenVals, err = evalOrderValues(pp.Order, cursor, env)
			if err != nil {
				return access.PageStop, err
			}
		}
		if len(revRows) == 1 {
			firstOrderVals = tokenVals
		}
		lastOrderVals = tokenVals
		if uint64(len(revRows)) == uint64(page.Size) {
			return access.PageLookahead, nil
		}
		return access.PageContinue, nil
	})
	if err != nil {
		return 0, PageTokens{}, err
	}
	if batching && len(revRows) > 0 {
		for l, ri := 0, len(revRows)-1; l < ri; l, ri = l+1, ri-1 {
			revRows[l], revRows[ri] = revRows[ri], revRows[l]
			revOrderVals[l], revOrderVals[ri] = revOrderVals[ri], revOrderVals[l]
			revSizes[l], revSizes[ri] = revSizes[ri], revSizes[l]
		}
		if _, err := r.projectBatch(revRows, nil, revOrderVals, pp.Items, pp.StoredItem, env, func(i int, vals []types.Value, _ int) (bool, error) {
			revScope.ReleaseBytes(revSizes[i])
			revSizes[i] = 0
			return true, out.Row(vals)
		}); err != nil {
			return 0, PageTokens{}, err
		}
	} else {
		for i := len(revRows) - 1; i >= 0; i-- {
			revScope.ReleaseBytes(revSizes[i])
			if err := out.Row(revRows[i]); err != nil {
				return 0, PageTokens{}, err
			}
		}
	}
	var tokens PageTokens
	if scanRes.HasMore {
		if scanRes.CutOff {
			cutVals, err := evalOrderValues(pp.Order, scanRes.LastScannedRow, env)
			if err != nil {
				return 0, PageTokens{}, err
			}
			tokens.Prev = encodePageToken(true, false, page.Fingerprint, cutVals)
		} else {
			tokens.Prev = encodePageToken(true, false, page.Fingerprint, lastOrderVals)
		}
	}
	if len(revRows) > 0 {
		tokens.Next = encodePageToken(false, false, page.Fingerprint, firstOrderVals)
	} else {
		tokens.Next = emptyPageTokens(hasTok, tok, page.Fingerprint).Next
	}
	return uint64(len(revRows)), tokens, nil
}

func buildBitmapPageBoundary(pp *plan.PagePlan, tok decodedPageToken) *access.BitmapPageBoundary {
	if tok.skipValue {
		return &access.BitmapPageBoundary{
			OrderValue:     tok.values[0],
			SkipOrderValue: true,
		}
	}
	def := pp.Scan.Table.Def
	valByPos := make([]types.Value, len(def.Columns))
	for i, k := range pp.Order {
		if k.Value.Slot >= 0 {
			valByPos[k.Value.Slot] = tok.values[i]
		} else if lp, ok := k.Value.LinkCol.DirectLocalPos(0); ok {
			valByPos[lp] = tok.values[i]
		}
	}
	pkVals := make([]types.Value, len(def.PrimaryKey.Columns))
	for i, id := range def.PrimaryKey.Columns {
		pos, _ := def.ColumnIndex(id)
		pkVals[i] = valByPos[pos]
	}
	var then []types.Value
	if bp := pp.Scan.Bitmap; bp != nil && len(bp.OrderBy) > 1 {
		then = tok.values[1:len(bp.OrderBy)]
	}
	return &access.BitmapPageBoundary{
		OrderValue: tok.values[0],
		ThenValues: then,
		PKValues:   pkVals,
		Inclusive:  tok.inclusive,
	}
}

// runBitmapKeyOrderPage executes key-order pagination over scalar bitmap
// indexes via access.ScanBitmapPage, extracting direct WHERE bounds on the
// first ORDER BY column so OCC spans stay page-scoped.
func (r *run) runBitmapKeyOrderPage(pp *plan.PagePlan, left []types.Value, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	var boundary *access.BitmapPageBoundary
	if hasTok {
		boundary = buildBitmapPageBoundary(pp, tok)
	}
	opts, scope, empty, err := r.bitmapOrderOptions(pp.Scan, left, env, hasTok && tok.isPrev)
	defer scope.release()
	if err != nil {
		return 0, PageTokens{}, err
	}
	if empty {
		return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), nil
	}
	opts.Boundary = boundary
	opts.ScanLimit = page.ScanLimit
	opts.Want = uint64(page.Size) + 1
	opts.Residual = pp.Where != nil && !pp.Scan.Bitmap.Exact
	return r.driveBitmapPage(pp, func(fn func(row access.Row, size int) (access.PageAction, error)) (access.BitmapPageResult, error) {
		return access.ScanBitmapPage(r.tx, r.acct, r.table(pp.Scan.Table.TableRef), opts, fn)
	}, hasTok, tok, page, env, out)
}

// lazyScope is a scope of the account of a run that the run takes when it
// first needs it.
type lazyScope struct {
	acct  *account.Statement
	scope *account.Statement
}

func (l *lazyScope) get() *account.Statement {
	if l.scope == nil {
		l.scope = l.acct.Scope()
	}
	return l.scope
}

func (l *lazyScope) release() {
	if l.scope != nil {
		l.scope.Release()
	}
}

// bitmapOrderOptions returns the options of access.ScanBitmapPage for the
// scan s in the order of its bitmap indexes, in the reverse order when
// reverse is true, with the bounds of WHERE on the first ORDER BY column
// split from WHERE, and the scope that holds the values of WHERE. empty is
// true when WHERE holds for no row.
func (r *run) bitmapOrderOptions(s *plan.Scan, left []types.Value, env *bind.Env, reverse bool) (opts access.BitmapPageOptions, scope *lazyScope, empty bool, err error) {
	scope = &lazyScope{acct: r.acct}
	bp := s.Bitmap
	oc := bp.OrderBy[0]
	rowSource := bitmapRowSource(bp)
	baseHasBM := catalog.HasBitmapIndexes(s.Table.Def)
	var remExpr *access.BitmapExpr
	if bp.ExtraNullWhere != nil {
		// Nullable composite PK-shortcut ORDER BY: keep WHERE predicates on
		// oc.Key in remWhere so rows with (p_id = X, m_id IS NULL) are still
		// visited in the merged NULL phase.
		if where := usedWhere(bp.Where, env); where != nil {
			if remExpr, err = r.evalBitmapExpr(where, left, env, scope.get, rowSource, baseHasBM); err != nil {
				return opts, scope, false, err
			}
		}
		if opts.ExtraNullWhere, err = r.evalBitmapExpr(bp.ExtraNullWhere, left, env, scope.get, rowSource, baseHasBM); err != nil {
			return opts, scope, false, err
		}
	} else {
		opts.OrderLower, opts.OrderUpper, opts.OrderNullOnly, opts.OrderExcludeNull, remExpr, empty, err = r.splitOrderWhere(usedWhere(bp.Where, env), oc.Key, left, env, scope.get, rowSource, baseHasBM)
		if err != nil || empty {
			return opts, scope, empty, err
		}
	}
	opts.Where, opts.LazyLinks = splitTopLevelAdaptiveLinks(remExpr)
	flip := func(desc, nullsFirst bool) (bool, bool) {
		if reverse {
			return !desc, !nullsFirst
		}
		return desc, nullsFirst
	}
	opts.OrderIndexID = oc.Key.ID
	opts.Desc, opts.NullsFirst = flip(oc.Desc, oc.NullsFirst)
	opts.PKDesc = bp.OrderPKDesc != reverse
	for _, then := range bp.OrderBy[1:] {
		c := scanplan.MapOrderCol(then, readSource)
		c.Desc, c.NullsFirst = flip(c.Desc, c.NullsFirst)
		opts.ThenBy = append(opts.ThenBy, c)
	}
	opts.OrderSource, opts.RowSource = oc.Source, oc.Source
	if col := r.columnar(); col != nil && !s.Table.Def.Shared && r.projected(col, s) {
		opts.Columnar = col
	}
	return opts, scope, false, nil
}

// runCrossLinkKeyOrderPage executes key-order pagination over a 1-hop link
// target column s.<link>.<col> via access.ScanCrossLinkPage, merging unset-link
// rows and target NULL rows into one NULL group tie-broken by S's primary key.
func (r *run) runCrossLinkKeyOrderPage(pp *plan.PagePlan, left []types.Value, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	bp := pp.Scan.Bitmap
	clo := bp.CrossLinkOrder

	var scope *account.Statement
	defer func() {
		if scope != nil {
			scope.Release()
		}
	}()
	getAcct := func() *account.Statement {
		if scope == nil {
			scope = r.acct.Scope()
		}
		return scope
	}

	orderLower, orderUpper, orderNullOnly, orderExcludeNull, remWhere, lazyLinks, empty, err := r.splitCrossLinkOrderWhere(usedWhere(bp.Where, env), clo, left, env, getAcct, bitmapRowSource(bp), catalog.HasBitmapIndexes(pp.Scan.Table.Def))
	if err != nil {
		return 0, PageTokens{}, err
	}
	if empty {
		return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), nil
	}

	var boundary *access.BitmapPageBoundary
	if hasTok {
		boundary = buildBitmapPageBoundary(pp, tok)
	}

	isPrev := hasTok && tok.isPrev
	desc, nullsFirst, pkDesc := clo.Desc, clo.NullsFirst, bp.OrderPKDesc
	if isPrev {
		desc, nullsFirst, pkDesc = !desc, !nullsFirst, !pkDesc
	}
	hop := r.accessLinkHop(clo.Hop)
	opts := access.CrossLinkPageOptions{
		Hop:              hop,
		OrderIndexID:     clo.OrderKey.ID,
		Desc:             desc,
		NullsFirst:       nullsFirst,
		PKDesc:           pkDesc,
		Boundary:         boundary,
		OrderLower:       orderLower,
		OrderUpper:       orderUpper,
		OrderNullOnly:    orderNullOnly,
		OrderExcludeNull: orderExcludeNull,
		Where:            remWhere,
		LazyLinks:        lazyLinks,
		ScanLimit:        page.ScanLimit,
		OrderSource:      clo.OrderSource,
		RowSource:        bitmapRowSource(bp),
	}
	return r.driveBitmapPage(pp, func(fn func(row access.Row, size int) (access.PageAction, error)) (access.BitmapPageResult, error) {
		return access.ScanCrossLinkPage(r.tx, r.acct, r.table(pp.Scan.Table.TableRef), opts, func(row access.Row, _ types.Value, size int) (access.PageAction, error) {
			return fn(row, size)
		})
	}, hasTok, tok, page, env, out)
}

func (r *run) driveBitmapPage(
	pp *plan.PagePlan,
	runScan func(fn func(row access.Row, size int) (access.PageAction, error)) (access.BitmapPageResult, error),
	hasTok bool,
	tok decodedPageToken,
	page PageRequest,
	env *bind.Env,
	out Rows,
) (uint64, PageTokens, error) {
	isPrev := hasTok && tok.isPrev
	batching := needsItemsBatch(pp.Items, pp.StoredItem)

	cutoffToken := func(prev bool, scanRes access.BitmapPageResult) (string, error) {
		if scanRes.LastScannedRow != nil {
			cutVals, err := evalOrderValues(pp.Order, scanRes.LastScannedRow, env)
			if err != nil {
				return "", err
			}
			return encodePageToken(prev, false, page.Fingerprint, cutVals), nil
		}
		if scanRes.HasLastOrderValue {
			return encodeSkipPageToken(prev, page.Fingerprint, scanRes.LastScannedOrderValue), nil
		}
		return "", nil
	}

	if !isPrev {
		var (
			count          uint64
			firstOrderVals []types.Value
			lastOrderVals  []types.Value
			pageScope      *account.Statement
			rawRows        [][]types.Value
			rawOrderVals   [][]types.Value
			rawHeld        []int
		)
		if batching {
			pageScope = r.acct.Scope()
			defer pageScope.Release()
		}
		scanRes, err := runScan(func(row access.Row, size int) (access.PageAction, error) {
			ok, err := holds(pp.Where, row.Values, env)
			if err != nil {
				return access.PageStop, err
			}
			if !ok {
				return access.PageContinue, nil
			}
			orderVals, err := evalOrderValues(pp.Order, row.Values, env)
			if err != nil {
				return access.PageStop, err
			}
			if batching {
				sz := account.RowMemorySize(size, row.Values) + orderKeysMemorySize(pp.Order, orderVals)
				if err := pageScope.Hold(sz); err != nil {
					return access.PageStop, err
				}
				rawRows = append(rawRows, row.Values)
				rawOrderVals = append(rawOrderVals, orderVals)
				rawHeld = append(rawHeld, sz)
			} else {
				proj, err := projectPageRow(pp, row.Values, orderVals, env)
				if err != nil {
					return access.PageStop, err
				}
				if err := out.Row(proj); err != nil {
					return access.PageStop, err
				}
			}
			tokenVals := orderVals
			if cursor := row.CursorValues(); cursor != nil {
				tokenVals, err = evalOrderValues(pp.Order, cursor, env)
				if err != nil {
					return access.PageStop, err
				}
			}
			if count == 0 {
				firstOrderVals = tokenVals
			}
			lastOrderVals = tokenVals
			count++
			if count == uint64(page.Size) {
				return access.PageLookahead, nil
			}
			return access.PageContinue, nil
		})
		if err != nil {
			return 0, PageTokens{}, err
		}
		if batching && len(rawRows) > 0 {
			if _, err := r.projectBatch(rawRows, nil, rawOrderVals, pp.Items, pp.StoredItem, env, func(i int, vals []types.Value, _ int) (bool, error) {
				pageScope.ReleaseBytes(rawHeld[i])
				rawHeld[i] = 0
				return true, out.Row(vals)
			}); err != nil {
				return 0, PageTokens{}, err
			}
		}
		var tokens PageTokens
		if scanRes.HasMore {
			if scanRes.CutOff {
				tokens.Next, err = cutoffToken(false, scanRes)
				if err != nil {
					return 0, PageTokens{}, err
				}
			} else {
				tokens.Next = encodePageToken(false, false, page.Fingerprint, lastOrderVals)
			}
		}
		if hasTok {
			if count > 0 {
				tokens.Prev = encodePageToken(true, false, page.Fingerprint, firstOrderVals)
			} else {
				tokens.Prev = emptyPageTokens(hasTok, tok, page.Fingerprint).Prev
			}
		}
		return count, tokens, nil
	}

	revScope := r.acct.Scope()
	defer revScope.Release()
	var (
		revRows        [][]types.Value
		revOrderVals   [][]types.Value
		revSizes       []int
		firstOrderVals []types.Value
		lastOrderVals  []types.Value
	)
	scanRes, err := runScan(func(row access.Row, size int) (access.PageAction, error) {
		ok, err := holds(pp.Where, row.Values, env)
		if err != nil {
			return access.PageStop, err
		}
		if !ok {
			return access.PageContinue, nil
		}
		orderVals, err := evalOrderValues(pp.Order, row.Values, env)
		if err != nil {
			return access.PageStop, err
		}
		if batching {
			sz := account.RowMemorySize(size, row.Values) + orderKeysMemorySize(pp.Order, orderVals)
			if err := revScope.Hold(sz); err != nil {
				return access.PageStop, err
			}
			revRows = append(revRows, row.Values)
			revOrderVals = append(revOrderVals, orderVals)
			revSizes = append(revSizes, sz)
		} else {
			proj, err := projectPageRow(pp, row.Values, orderVals, env)
			if err != nil {
				return access.PageStop, err
			}
			sz := account.CollectedRowSize(proj)
			if err := revScope.Hold(sz); err != nil {
				return access.PageStop, err
			}
			revRows = append(revRows, proj)
			revSizes = append(revSizes, sz)
		}
		tokenVals := orderVals
		if cursor := row.CursorValues(); cursor != nil {
			tokenVals, err = evalOrderValues(pp.Order, cursor, env)
			if err != nil {
				return access.PageStop, err
			}
		}
		if len(revRows) == 1 {
			firstOrderVals = tokenVals
		}
		lastOrderVals = tokenVals
		if uint64(len(revRows)) == uint64(page.Size) {
			return access.PageLookahead, nil
		}
		return access.PageContinue, nil
	})
	if err != nil {
		return 0, PageTokens{}, err
	}
	if batching && len(revRows) > 0 {
		for l, ri := 0, len(revRows)-1; l < ri; l, ri = l+1, ri-1 {
			revRows[l], revRows[ri] = revRows[ri], revRows[l]
			revOrderVals[l], revOrderVals[ri] = revOrderVals[ri], revOrderVals[l]
			revSizes[l], revSizes[ri] = revSizes[ri], revSizes[l]
		}
		if _, err := r.projectBatch(revRows, nil, revOrderVals, pp.Items, pp.StoredItem, env, func(i int, vals []types.Value, _ int) (bool, error) {
			revScope.ReleaseBytes(revSizes[i])
			revSizes[i] = 0
			return true, out.Row(vals)
		}); err != nil {
			return 0, PageTokens{}, err
		}
	} else {
		for i := len(revRows) - 1; i >= 0; i-- {
			revScope.ReleaseBytes(revSizes[i])
			if err := out.Row(revRows[i]); err != nil {
				return 0, PageTokens{}, err
			}
		}
	}
	var tokens PageTokens
	if scanRes.HasMore {
		if scanRes.CutOff {
			tokens.Prev, err = cutoffToken(true, scanRes)
			if err != nil {
				return 0, PageTokens{}, err
			}
		} else {
			tokens.Prev = encodePageToken(true, false, page.Fingerprint, lastOrderVals)
		}
	}
	if len(revRows) > 0 {
		tokens.Next = encodePageToken(false, false, page.Fingerprint, firstOrderVals)
	} else {
		tokens.Next = emptyPageTokens(hasTok, tok, page.Fingerprint).Next
	}
	return uint64(len(revRows)), tokens, nil
}

// splitCrossLinkOrderWhere separates top-level AND bounds on clo's target
// ORDER BY column into direct ScanCrossLinkPage span bounds, splitting all
// remaining predicates into local remWhere and adaptive lazyLinks.
func (r *run) splitCrossLinkOrderWhere(
	where *plan.BitmapExpr,
	clo *plan.CrossLinkOrderBy,
	left []types.Value,
	env *bind.Env,
	acct func() *account.Statement,
	baseRowSource catalog.ReadSource,
	baseHasBM bool,
) (lower, upper []scanplan.Bound[types.Value], nullOnly, excludeNull bool, remWhere *access.BitmapExpr, lazyLinks []access.AdaptiveLinkPred, empty bool, err error) {
	if where == nil {
		return nil, nil, false, false, nil, nil, false, nil
	}
	var conjuncts []*plan.BitmapExpr
	if where.Kind == scanplan.BitmapAnd {
		conjuncts = where.Children
	} else {
		conjuncts = []*plan.BitmapExpr{where}
	}
	var remAccess []*access.BitmapExpr
	for _, ch := range conjuncts {
		if ch.Kind == scanplan.BitmapLink && len(ch.Link.Hops) == 1 && ch.Link.Hops[0].Path.Index == clo.Hop.Path.Index && ch.Link.TargetWhere != nil {
			lo, hi, no, en, remTarget, isEmpty, splitErr := r.splitOrderWhere(ch.Link.TargetWhere, clo.OrderKey, left, env, acct, clo.Hop.TargetPKSource, true)
			if splitErr != nil {
				return nil, nil, false, false, nil, nil, false, splitErr
			}
			if isEmpty {
				return nil, nil, false, false, nil, nil, true, nil
			}
			lower = append(lower, lo...)
			upper = append(upper, hi...)
			nullOnly = nullOnly || no
			excludeNull = excludeNull || en
			if remTarget != nil {
				remAccess = append(remAccess, &access.BitmapExpr{
					Kind: scanplan.BitmapLink,
					Link: &access.BitmapLinkExpr{
						Hops:       r.accessLinkHops(ch.Link.Hops),
						TargetExpr: remTarget,
						IsNull:     ch.Link.IsNull,
					},
				})
			}
			continue
		}
		ev, evalErr := r.evalBitmapExpr(ch, left, env, acct, baseRowSource, baseHasBM)
		if evalErr != nil {
			return nil, nil, false, false, nil, nil, false, evalErr
		}
		remAccess = append(remAccess, ev)
	}
	if nullOnly && excludeNull {
		return nil, nil, false, false, nil, nil, true, nil
	}
	var combined *access.BitmapExpr
	if len(remAccess) == 1 {
		combined = remAccess[0]
	} else if len(remAccess) > 1 {
		combined = &access.BitmapExpr{Kind: scanplan.BitmapAnd, Children: remAccess}
	}
	remWhere, lazyLinks = splitTopLevelAdaptiveLinks(combined)
	return lower, upper, nullOnly, excludeNull, remWhere, lazyLinks, false, nil
}

// splitOrderWhere separates top-level AND conjuncts on orderKey (equality,
// IS NOT DISTINCT FROM, range, IS NULL) into direct ScanBitmapPage span
// bounds so OCC spans stay page-scoped, leaving all remaining conjuncts in
// remWhere. A conjunct whose value fails to evaluate narrows nothing: the
// statement evaluates its term on each row.
func (r *run) splitOrderWhere(where *plan.BitmapExpr, orderKey catalog.Key, left []types.Value, env *bind.Env, acct func() *account.Statement, baseRowSource catalog.ReadSource, baseHasBM bool) (lower, upper []scanplan.Bound[types.Value], nullOnly, excludeNull bool, remWhere *access.BitmapExpr, empty bool, err error) {
	if where == nil {
		return nil, nil, false, false, nil, false, nil
	}
	var conjuncts []*plan.BitmapExpr
	if where.Kind == scanplan.BitmapAnd {
		conjuncts = where.Children
	} else {
		conjuncts = []*plan.BitmapExpr{where}
	}
	var rem []*plan.BitmapExpr
	for _, ch := range conjuncts {
		if ch.Key != orderKey {
			rem = append(rem, ch)
			continue
		}
		if len(ch.Arith) > 0 {
			within, none := arithWithin(ch.Arith, left, env)
			if none {
				return nil, nil, false, false, nil, true, nil
			}
			if len(within) != 1 {
				// The order of the index reads one range: the leaf keeps
				// the union of the intervals in the bitmap of its rows, or
				// each row when the comparisons narrow nothing.
				rem = append(rem, ch)
				continue
			}
			lower = append(lower, scanplan.Bound[types.Value]{Value: within[0].Lo, Inclusive: true})
			upper = append(upper, scanplan.Bound[types.Value]{Value: within[0].Hi, Inclusive: true})
			excludeNull = true
		}
		switch ch.Kind {
		case scanplan.BitmapEq:
			v, evalErr := ch.Value.Eval(left, env)
			if evalErr != nil {
				if perr := r.acct.Pass(0); perr != nil {
					return nil, nil, false, false, nil, false, perr
				}
				continue
			}
			if v.IsNull() {
				return nil, nil, false, false, nil, true, nil
			}
			lower = append(lower, scanplan.Bound[types.Value]{Value: v, Inclusive: true})
			upper = append(upper, scanplan.Bound[types.Value]{Value: v, Inclusive: true})
			excludeNull = true
		case scanplan.BitmapNotDistinct:
			v, evalErr := ch.Value.Eval(left, env)
			if evalErr != nil {
				if perr := r.acct.Pass(0); perr != nil {
					return nil, nil, false, false, nil, false, perr
				}
				continue
			}
			if v.IsNull() {
				nullOnly = true
				continue
			}
			lower = append(lower, scanplan.Bound[types.Value]{Value: v, Inclusive: true})
			upper = append(upper, scanplan.Bound[types.Value]{Value: v, Inclusive: true})
			excludeNull = true
		case scanplan.BitmapRange:
			var chLo, chHi []scanplan.Bound[types.Value]
			failed := false
			for _, b := range ch.Lower {
				v, evalErr := b.Value.Eval(left, env)
				if evalErr != nil {
					if perr := r.acct.Pass(0); perr != nil {
						return nil, nil, false, false, nil, false, perr
					}
					failed = true
					break
				}
				if v.IsNull() {
					return nil, nil, false, false, nil, true, nil
				}
				chLo = append(chLo, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
			}
			if !failed {
				for _, b := range ch.Upper {
					v, evalErr := b.Value.Eval(left, env)
					if evalErr != nil {
						if perr := r.acct.Pass(0); perr != nil {
							return nil, nil, false, false, nil, false, perr
						}
						failed = true
						break
					}
					if v.IsNull() {
						return nil, nil, false, false, nil, true, nil
					}
					chHi = append(chHi, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
				}
			}
			if failed {
				continue
			}
			lower = append(lower, chLo...)
			upper = append(upper, chHi...)
			excludeNull = true
		case scanplan.BitmapIsNull:
			nullOnly = true
		case scanplan.BitmapAnd, scanplan.BitmapOr, scanplan.BitmapNot, scanplan.BitmapIn,
			scanplan.BitmapInQuery, scanplan.BitmapHas, scanplan.BitmapHasAny, scanplan.BitmapHasAll,
			scanplan.BitmapPK, scanplan.BitmapUnique, scanplan.BitmapLink, scanplan.BitmapInArray,
			scanplan.BitmapIsNotNull, scanplan.BitmapAllRows, scanplan.BitmapIsTrue:
			rem = append(rem, ch)
		}
	}
	if nullOnly && excludeNull {
		return nil, nil, false, false, nil, true, nil
	}
	if len(rem) == 1 {
		remWhere, err = r.evalBitmapExpr(rem[0], left, env, acct, baseRowSource, baseHasBM)
		if err != nil {
			return nil, nil, false, false, nil, false, err
		}
	} else if len(rem) > 1 {
		children := make([]*access.BitmapExpr, len(rem))
		for i, ch := range rem {
			ev, evalErr := r.evalBitmapExpr(ch, left, env, acct, baseRowSource, baseHasBM)
			if evalErr != nil {
				return nil, nil, false, false, nil, false, evalErr
			}
			children[i] = ev
		}
		remWhere = &access.BitmapExpr{Kind: scanplan.BitmapAnd, Children: children}
	}
	return lower, upper, nullOnly, excludeNull, remWhere, false, nil
}

// runHeapPage executes non-key-ordered pagination using a bounded heap of at
// most page_size + 1 rows, freeing evicted rows via ReleaseBytes so
// statement_memory remains O(page_size).
func (r *run) runHeapPage(pp *plan.PagePlan, scan func(fn func(row access.Row, size int) (bool, error)) error, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	isPrev := hasTok && tok.isPrev
	maxHeap := uint64(page.Size) + 1
	initCap := int(min(maxHeap, 1024))

	heapScope := r.acct.Scope()
	defer heapScope.Release()

	h := make([]held, 0, initCap)
	better := func(a, b held) bool {
		c := compareTuple(a.keys, b.keys, pp.Order)
		if isPrev {
			return c > 0
		}
		return c < 0
	}

	err := scan(func(row access.Row, size int) (bool, error) {
		keys, err := evalOrderValues(pp.Order, row.Values, env)
		if err != nil {
			return false, err
		}
		if hasTok {
			if tok.skipValue {
				c := compareSorted(keys[0], tok.values[0], pp.Order[0].Desc, pp.Order[0].NullsFirst)
				if (!isPrev && c <= 0) || (isPrev && c >= 0) {
					return true, nil
				}
			} else {
				c := compareTuple(keys, tok.values, pp.Order)
				if !isPrev {
					if (tok.inclusive && c < 0) || (!tok.inclusive && c <= 0) {
						return true, nil
					}
				} else {
					if (tok.inclusive && c > 0) || (!tok.inclusive && c >= 0) {
						return true, nil
					}
				}
			}
		}
		heldSize := account.SortRowOverhead + account.RowMemorySize(size, row.Values) + orderKeysMemorySize(pp.Order, keys)
		cand := held{row: row.Values, keys: keys, size: heldSize}
		if uint64(len(h)) < maxHeap {
			if err := heapScope.Hold(heldSize); err != nil {
				return false, err
			}
			h = append(h, cand)
			pageHeapSiftUp(h, len(h)-1, better)
			return true, nil
		}
		if !better(cand, h[0]) {
			return true, nil
		}
		evicted := h[0].size
		heapScope.ReleaseBytes(evicted)
		if err := heapScope.Hold(heldSize); err != nil {
			_ = heapScope.Hold(evicted)
			return false, err
		}
		h[0] = cand
		pageHeapSiftDown(h, 0, better)
		return true, nil
	})
	if err != nil {
		return 0, PageTokens{}, err
	}

	hasMore := uint64(len(h)) > uint64(page.Size)
	if hasMore {
		heapScope.ReleaseBytes(h[0].size)
		last := len(h) - 1
		h[0] = h[last]
		h[last] = held{}
		h = h[:last]
	}

	if len(h) > 1 {
		tmp := make([]held, len(h))
		if err := r.sortStable(h, tmp, func(a, b held) int {
			return compareTuple(a.keys, b.keys, pp.Order)
		}); err != nil {
			return 0, PageTokens{}, err
		}
	}

	var firstKeys, lastKeys []types.Value
	if len(h) > 0 {
		firstKeys = h[0].keys
		lastKeys = h[len(h)-1].keys
	}

	batching := needsItemsBatch(pp.Items, pp.StoredItem) && len(h) > 0

	if !isPrev {
		if batching {
			rawRows := make([][]types.Value, len(h))
			rawKeys := make([][]types.Value, len(h))
			for i, item := range h {
				rawRows[i] = item.row
				rawKeys[i] = item.keys
			}
			if _, err := r.projectBatch(rawRows, nil, rawKeys, pp.Items, pp.StoredItem, env, func(i int, vals []types.Value, _ int) (bool, error) {
				heapScope.ReleaseBytes(h[i].size)
				h[i].size = 0
				return true, out.Row(vals)
			}); err != nil {
				return 0, PageTokens{}, err
			}
		} else {
			for _, item := range h {
				proj, err := projectPageRow(pp, item.row, item.keys, env)
				if err != nil {
					return 0, PageTokens{}, err
				}
				if err := out.Row(proj); err != nil {
					return 0, PageTokens{}, err
				}
			}
		}
		var tokens PageTokens
		if hasMore {
			tokens.Next = encodePageToken(false, false, page.Fingerprint, lastKeys)
		}
		if hasTok {
			if len(h) > 0 {
				tokens.Prev = encodePageToken(true, false, page.Fingerprint, firstKeys)
			} else {
				tokens.Prev = emptyPageTokens(hasTok, tok, page.Fingerprint).Prev
			}
		}
		return uint64(len(h)), tokens, nil
	}

	// Reverse (prev_page_token): hold projected rows in statement_memory while
	// materializing the page, releasing per row before out.Row to avoid
	// double-counting with collected.
	revScope := r.acct.Scope()
	defer revScope.Release()
	projRows := make([][]types.Value, len(h))
	projSizes := make([]int, len(h))
	if batching {
		rawRows := make([][]types.Value, len(h))
		rawKeys := make([][]types.Value, len(h))
		for i, item := range h {
			rawRows[i] = item.row
			rawKeys[i] = item.keys
		}
		if _, err := r.projectBatch(rawRows, nil, rawKeys, pp.Items, pp.StoredItem, env, func(i int, proj []types.Value, _ int) (bool, error) {
			sz := account.CollectedRowSize(proj)
			if err := revScope.Hold(sz); err != nil {
				return false, err
			}
			projRows[i] = proj
			projSizes[i] = sz
			return true, nil
		}); err != nil {
			return 0, PageTokens{}, err
		}
	} else {
		for i, item := range h {
			proj, err := projectPageRow(pp, item.row, item.keys, env)
			if err != nil {
				return 0, PageTokens{}, err
			}
			sz := account.CollectedRowSize(proj)
			if err := revScope.Hold(sz); err != nil {
				return 0, PageTokens{}, err
			}
			projRows[i] = proj
			projSizes[i] = sz
		}
	}
	heapScope.Release()
	for i := range projRows {
		revScope.ReleaseBytes(projSizes[i])
		if err := out.Row(projRows[i]); err != nil {
			return 0, PageTokens{}, err
		}
	}
	var tokens PageTokens
	if hasMore {
		tokens.Prev = encodePageToken(true, false, page.Fingerprint, firstKeys)
	}
	if len(h) > 0 {
		tokens.Next = encodePageToken(false, false, page.Fingerprint, lastKeys)
	} else {
		tokens.Next = emptyPageTokens(hasTok, tok, page.Fingerprint).Next
	}
	return uint64(len(h)), tokens, nil
}

func evalOrderValues(order []bind.SortKey, row []types.Value, env *bind.Env) ([]types.Value, error) {
	vals := make([]types.Value, len(order))
	for i, k := range order {
		v, err := k.Value.Eval(row, env)
		if err != nil {
			return nil, err
		}
		vals[i] = v
	}
	return vals, nil
}

// orderKeysMemorySize returns the in-memory size of the evaluated ORDER BY
// keys held by a heap entry: ValueSlotBytes for column references and full
// ValueMemorySize for computed expressions.
func orderKeysMemorySize(order []bind.SortKey, keys []types.Value) int {
	n := 0
	for i, k := range order {
		if k.Value.Slot < 0 {
			n += account.ValueMemorySize(keys[i])
		} else {
			n += account.ValueSlotBytes
		}
	}
	return n
}

func projectPageRow(pp *plan.PagePlan, row, orderVals []types.Value, env *bind.Env) ([]types.Value, error) {
	values := make([]types.Value, len(pp.Items))
	for j, x := range pp.Items {
		if k := pp.StoredItem[j]; k >= 0 && orderVals != nil {
			values[j] = orderVals[k]
			continue
		}
		v, err := x.Eval(row, env)
		if err != nil {
			return nil, err
		}
		values[j] = v
	}
	return values, nil
}

func compareTuple(a, b []types.Value, order []bind.SortKey) int {
	for i, k := range order {
		if c := compareSorted(a[i], b[i], k.Desc, k.NullsFirst); c != 0 {
			return c
		}
	}
	return 0
}

// pageHeapSiftUp maintains the worst element at h[0] (i.e. parent is worse
// than or equal to children under better).
func pageHeapSiftUp(h []held, i int, better func(a, b held) bool) {
	for i > 0 {
		p := (i - 1) / 2
		if !better(h[p], h[i]) {
			break
		}
		h[p], h[i] = h[i], h[p]
		i = p
	}
}

func pageHeapSiftDown(h []held, i int, better func(a, b held) bool) {
	n := len(h)
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && better(h[worst], h[right]) {
			worst = right
		}
		if !better(h[i], h[worst]) {
			break
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}
