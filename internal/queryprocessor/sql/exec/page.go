package exec

import (
	"crypto/sha256"
	"errors"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ExecutePage runs the plan p with optional pagination parameters page.
// When page.Size == 0, behavior matches Execute.
func ExecutePage(tx Txn, acct *account.Statement, p plan.Plan, params []types.Value, lead Leader, page PageRequest) (Result, error) {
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
		if err := validateExplainPageToken(p, page); err != nil {
			return Result{}, err
		}
		return explain(r.tx, r.acct, p)
	}
	return r.execute(p, env)
}

// StreamPage runs the plan p of a query with optional pagination parameters
// page, passing columns and rows to out and returning the page tokens.
func StreamPage(tx Txn, acct *account.Statement, p plan.Plan, params []types.Value, lead Leader, page PageRequest, out Rows) (PageTokens, error) {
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

func validateExplainPageToken(p *plan.Explain, page PageRequest) error {
	if page.Token == "" {
		return nil
	}
	sel, ok := p.Of.(*plan.Select)
	if !ok || sel.Page == nil {
		return invalidPageToken()
	}
	_, err := decodePageToken(page.Token, page.Fingerprint, sel.Page.Order)
	return err
}

func (r *run) selectPage(p *plan.Select, env *bind.Env, page PageRequest, out Rows) (uint64, PageTokens, error) {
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
	if pp.KeyOrder != plan.NoKeyOrder && pp.Scan.Time != nil {
		return r.runTimeKeyOrderPage(pp, hasTok, tok, page, env, out)
	}
	if pp.KeyOrder != plan.NoKeyOrder {
		if bp := pp.Scan.Bitmap; bp != nil {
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
					whereExpr, err := r.evalBitmapExpr(bp.Where, nil, env, getAcct)
					if err != nil {
						return 0, PageTokens{}, err
					}
					rng := access.Range{Key: access.Key{Kind: access.PrimaryKey}}
					var boundary *access.PageBoundary
					canKeyOrder := true
					if hasTok {
						boundary, canKeyOrder = buildPageBoundary(pp, rng, tok)
					}
					if canKeyOrder {
						return r.runKeyOrderPage(pp, r.tablePageScan(pp, rng, bp.PKSource, whereExpr, boundary, page), hasTok, tok, page, env, out)
					}
				}
			} else if len(bp.OrderBy) == 1 {
				return r.runBitmapKeyOrderPage(pp, hasTok, tok, page, env, out)
			}
		} else if !hasTok || !tok.skipValue {
			var scope *account.Statement
			defer func() {
				if scope != nil {
					scope.Release()
				}
			}()
			var rbuf rangeBuffer
			rng, ok, err := values(pp.Scan.Range, nil, env, func() *account.Statement {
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
				return r.runKeyOrderPage(pp, r.tablePageScan(pp, rng, pp.Scan, nil, boundary, page), hasTok, tok, page, env, out)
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
func (r *run) tablePageScan(pp *plan.PagePlan, rng access.Range, src txn.Source, where *access.BitmapExpr, boundary *access.PageBoundary, page PageRequest) pageScan {
	return func(reverse bool, fn func(row access.Row, size int) (access.PageAction, error)) (access.PageScanResult, error) {
		opts := access.PageScanOptions{
			Reverse:   reverse,
			Boundary:  boundary,
			Where:     where,
			ScanLimit: page.ScanLimit,
		}
		return access.ScanPage(r.tx, r.acct, pp.Scan.Table.Table, rng, src, opts, fn)
	}
}

// streamSelectPage runs the paginated SELECT pp of the events of a Stream.
// A read of the visible events in the order of seq reads a page of the index
// by sequence number, and a read of the scheduled events in the order of
// visible_at a page of their index by visible_at. A read in another order
// reads every event of the range, as runHeapPage does, and so does a read
// whose tenant does not evaluate, which reads every tenant: WHERE then
// evaluates the term of the tenant on each event.
func (r *run) streamSelectPage(pp *plan.PagePlan, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	if hasTok && tok.skipValue {
		return 0, PageTokens{}, invalidPageToken()
	}
	sp := pp.Stream
	rng, ok, err := streamRange(sp.Scan, nil, env)
	if err != nil {
		return 0, PageTokens{}, err
	}
	if !ok {
		return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), nil
	}
	if pp.KeyOrder == plan.NoKeyOrder || rng.Every {
		return r.runHeapPage(pp, func(fn func(row access.Row, size int) (bool, error)) error {
			err := r.scanEvents(sp.Scan, rng, func(values []types.Value) error {
				ok, err := holds(pp.Where, values, env)
				if err != nil || !ok {
					return err
				}
				more, err := fn(access.Row{Values: values}, access.ValuesMemorySize(values))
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
	if sp.Scan.Scheduled {
		return r.scheduledKeyOrderPage(pp, rng.Tenant, hasTok, tok, page, env, out)
	}
	seqRng, timeRng := rng, access.StreamRange{Tenant: rng.Tenant, ByTime: true}
	if rng.ByTime {
		seqRng, timeRng = access.StreamRange{Tenant: rng.Tenant}, rng
	} else if len(sp.TimeLower)+len(sp.TimeUpper) > 0 {
		byTime := *sp.Scan
		byTime.ByTime, byTime.Lower, byTime.Upper = true, sp.TimeLower, sp.TimeUpper
		if timeRng, ok, err = streamRange(&byTime, nil, env); err != nil {
			return 0, PageTokens{}, err
		} else if !ok {
			return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), nil
		}
	}
	opts := access.StreamPageOptions{ScanLimit: page.ScanLimit}
	if hasTok {
		opts.HasBoundary, opts.Boundary, opts.Inclusive = true, tok.values[sp.SeqKey].AsUint64(), tok.inclusive
	}
	scan := func(reverse bool, fn func(row access.Row, size int) (access.PageAction, error)) (access.PageScanResult, error) {
		opts.Reverse = reverse
		return access.ScanStreamPage(r.tx, sp.Scan, r.acct, sp.Scan.Stream.Stream, seqRng, timeRng, opts, func(values []types.Value, size int) (access.PageAction, error) {
			return fn(access.Row{Values: values}, size)
		})
	}
	return r.runKeyOrderPage(pp, scan, hasTok, tok, page, env, out)
}

// scheduledKeyOrderPage runs the paginated SELECT pp of the scheduled events
// of the tenant kt of a Stream in the order of visible_at and then of seq:
// it reads a page of their index by visible_at from the boundary of the
// token tok. The read has no source, as EXPLAIN shows no row for it.
func (r *run) scheduledKeyOrderPage(pp *plan.PagePlan, kt keyspace.Tenant, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	sp := pp.Stream
	opts := access.StreamPageOptions{ScanLimit: page.ScanLimit}
	if hasTok {
		opts.HasBoundary, opts.Inclusive = true, tok.inclusive
		opts.BoundaryAt, opts.Boundary = tok.values[sp.VisibleKey].AsTimestamp().Micros(), tok.values[sp.SeqKey].AsUint64()
	}
	scan := func(reverse bool, fn func(row access.Row, size int) (access.PageAction, error)) (access.PageScanResult, error) {
		opts.Reverse = reverse
		return access.ScanScheduledPage(r.tx, nil, r.acct, sp.Scan.Stream.Stream, kt, opts, func(values []types.Value, size int) (access.PageAction, error) {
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
		if !pp.OneCol[pos] {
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
		}
	}
	for pos, isOne := range pp.OneCol {
		if isOne && !b.HasCol[pos] {
			return nil, false
		}
	}
	return b, true
}

func scanKeyColumnPositions(def *catalog.Table, k access.Key) []int {
	var ids []catalog.ColumnID
	switch k.Kind {
	case access.PrimaryKey:
		ids = def.PrimaryKey.Columns
	case access.UniqueKey:
		for _, u := range def.Uniques {
			if uint32(u.ID) == k.ID {
				ids = u.Columns
				break
			}
		}
	case access.IndexKey, access.RefKey, access.TimeIndexKey:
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

	if !isPrev {
		var (
			count          uint64
			firstOrderVals []types.Value
			lastOrderVals  []types.Value
		)
		scanRes, err := scan(kvReverse, func(row access.Row, _ int) (access.PageAction, error) {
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
			proj, err := projectPageRow(pp, row.Values, orderVals, env)
			if err != nil {
				return access.PageStop, err
			}
			if err := out.Row(proj); err != nil {
				return access.PageStop, err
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

	// Reverse (prev_page_token) key-order scan: buffer projected rows in
	// statement_memory (counted by access.CollectedRowSize), reverse into ORDER BY
	// order, then release each row from revScope before emitting to out so
	// ExecuteTx/Transaction collected does not double-count.
	revScope := r.acct.Scope()
	defer revScope.Release()
	var (
		revRows        [][]types.Value
		revSizes       []int
		firstOrderVals []types.Value // nearest to boundary -> last row in ORDER BY order
		lastOrderVals  []types.Value // furthest from boundary -> first row in ORDER BY order
	)
	scanRes, err := scan(kvReverse, func(row access.Row, _ int) (access.PageAction, error) {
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
		proj, err := projectPageRow(pp, row.Values, orderVals, env)
		if err != nil {
			return access.PageStop, err
		}
		sz := access.CollectedRowSize(proj)
		if err := revScope.Hold(sz); err != nil {
			return access.PageStop, err
		}
		revRows = append(revRows, proj)
		revSizes = append(revSizes, sz)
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
	for i := len(revRows) - 1; i >= 0; i-- {
		revScope.ReleaseBytes(revSizes[i])
		if err := out.Row(revRows[i]); err != nil {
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

// runBitmapKeyOrderPage executes key-order pagination over a single-column
// scalar/REF bitmap index via access.ScanBitmapPage, extracting direct WHERE
// bounds on the ORDER BY column so OCC spans stay page-scoped.
func (r *run) runBitmapKeyOrderPage(pp *plan.PagePlan, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	bp := pp.Scan.Bitmap
	oc := bp.OrderBy[0]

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

	orderLower, orderUpper, orderNullOnly, orderExcludeNull, remWhere, empty, err := r.splitOrderWhere(bp.Where, oc.Key, env, getAcct)
	if err != nil {
		return 0, PageTokens{}, err
	}
	if empty {
		return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), nil
	}

	var boundary *access.BitmapPageBoundary
	if hasTok {
		if tok.skipValue {
			boundary = &access.BitmapPageBoundary{
				OrderValue:     tok.values[0],
				SkipOrderValue: true,
			}
		} else {
			def := pp.Scan.Table.Def
			valByPos := make([]types.Value, len(def.Columns))
			for i, k := range pp.Order {
				if k.Value.Slot >= 0 {
					valByPos[k.Value.Slot] = tok.values[i]
				}
			}
			pkVals := make([]types.Value, len(def.PrimaryKey.Columns))
			for i, id := range def.PrimaryKey.Columns {
				pos, _ := def.ColumnIndex(id)
				pkVals[i] = valByPos[pos]
			}
			boundary = &access.BitmapPageBoundary{
				OrderValue: tok.values[0],
				PKValues:   pkVals,
				Inclusive:  tok.inclusive,
			}
		}
	}

	isPrev := hasTok && tok.isPrev
	desc, nullsFirst, pkDesc := oc.Desc, oc.NullsFirst, bp.OrderPKDesc
	if isPrev {
		desc, nullsFirst, pkDesc = !desc, !nullsFirst, !pkDesc
	}
	opts := access.BitmapPageOptions{
		OrderIndexID:     oc.Key.ID,
		Desc:             desc,
		NullsFirst:       nullsFirst,
		PKDesc:           pkDesc,
		Boundary:         boundary,
		OrderLower:       orderLower,
		OrderUpper:       orderUpper,
		OrderNullOnly:    orderNullOnly,
		OrderExcludeNull: orderExcludeNull,
		Where:            remWhere,
		ScanLimit:        page.ScanLimit,
		OrderSource:      oc.Source,
		RowSource:        oc.Source,
	}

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
		)
		scanRes, err := access.ScanBitmapPage(r.tx, r.acct, pp.Scan.Table.Table, opts, func(row access.Row, _ int) (access.PageAction, error) {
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
			proj, err := projectPageRow(pp, row.Values, orderVals, env)
			if err != nil {
				return access.PageStop, err
			}
			if err := out.Row(proj); err != nil {
				return access.PageStop, err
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
		revSizes       []int
		firstOrderVals []types.Value
		lastOrderVals  []types.Value
	)
	scanRes, err := access.ScanBitmapPage(r.tx, r.acct, pp.Scan.Table.Table, opts, func(row access.Row, _ int) (access.PageAction, error) {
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
		proj, err := projectPageRow(pp, row.Values, orderVals, env)
		if err != nil {
			return access.PageStop, err
		}
		sz := access.CollectedRowSize(proj)
		if err := revScope.Hold(sz); err != nil {
			return access.PageStop, err
		}
		revRows = append(revRows, proj)
		revSizes = append(revSizes, sz)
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
	for i := len(revRows) - 1; i >= 0; i-- {
		revScope.ReleaseBytes(revSizes[i])
		if err := out.Row(revRows[i]); err != nil {
			return 0, PageTokens{}, err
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

// splitOrderWhere separates top-level AND conjuncts on orderKey (equality,
// range, IS NULL) into direct ScanBitmapPage span bounds so OCC spans stay
// page-scoped, leaving all remaining conjuncts in remWhere.
func (r *run) splitOrderWhere(where *plan.BitmapExpr, orderKey access.Key, env *bind.Env, acct func() *account.Statement) (lower, upper []access.Bound, nullOnly, excludeNull bool, remWhere *access.BitmapExpr, empty bool, err error) {
	if where == nil {
		return nil, nil, false, false, nil, false, nil
	}
	var conjuncts []*plan.BitmapExpr
	if where.Kind == plan.BitmapAnd {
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
		switch ch.Kind {
		case plan.BitmapEq:
			v, evalErr := ch.Value.Eval(nil, env)
			if evalErr != nil {
				if perr := r.acct.Pass(0); perr != nil {
					return nil, nil, false, false, nil, false, perr
				}
				continue
			}
			if v.IsNull() {
				return nil, nil, false, false, nil, true, nil
			}
			lower = append(lower, access.Bound{Value: v, Inclusive: true})
			upper = append(upper, access.Bound{Value: v, Inclusive: true})
			excludeNull = true
		case plan.BitmapRange:
			var chLo, chHi []access.Bound
			failed := false
			for _, b := range ch.Lower {
				v, evalErr := b.Value.Eval(nil, env)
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
				chLo = append(chLo, access.Bound{Value: v, Inclusive: b.Inclusive})
			}
			if !failed {
				for _, b := range ch.Upper {
					v, evalErr := b.Value.Eval(nil, env)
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
					chHi = append(chHi, access.Bound{Value: v, Inclusive: b.Inclusive})
				}
			}
			if failed {
				continue
			}
			lower = append(lower, chLo...)
			upper = append(upper, chHi...)
			excludeNull = true
		case plan.BitmapIsNull:
			nullOnly = true
		case plan.BitmapAnd, plan.BitmapOr, plan.BitmapNot, plan.BitmapIn,
			plan.BitmapInQuery, plan.BitmapHas, plan.BitmapHasAny, plan.BitmapHasAll:
			rem = append(rem, ch)
		}
	}
	if nullOnly && excludeNull {
		return nil, nil, false, false, nil, true, nil
	}
	if len(rem) == 1 {
		remWhere, err = r.evalBitmapExpr(rem[0], nil, env, acct)
		if err != nil {
			return nil, nil, false, false, nil, false, err
		}
	} else if len(rem) > 1 {
		children := make([]*access.BitmapExpr, len(rem))
		for i, ch := range rem {
			ev, evalErr := r.evalBitmapExpr(ch, nil, env, acct)
			if evalErr != nil {
				return nil, nil, false, false, nil, false, evalErr
			}
			children[i] = ev
		}
		remWhere = &access.BitmapExpr{Kind: access.BitmapAnd, Children: children}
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
		heldSize := access.SortRowOverhead + access.RowMemorySize(size, row.Values) + orderKeysMemorySize(pp.Order, keys)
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

	if !isPrev {
		for _, item := range h {
			proj, err := projectPageRow(pp, item.row, item.keys, env)
			if err != nil {
				return 0, PageTokens{}, err
			}
			if err := out.Row(proj); err != nil {
				return 0, PageTokens{}, err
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
	for i, item := range h {
		proj, err := projectPageRow(pp, item.row, item.keys, env)
		if err != nil {
			return 0, PageTokens{}, err
		}
		sz := access.CollectedRowSize(proj)
		if err := revScope.Hold(sz); err != nil {
			return 0, PageTokens{}, err
		}
		projRows[i] = proj
		projSizes[i] = sz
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
			n += access.ValueMemorySize(keys[i])
		} else {
			n += access.ValueSlotBytes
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
