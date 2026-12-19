package exec

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/heapx"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ExecutePage runs the plan p with optional pagination parameters page.
// When page.Size == 0, behavior matches Execute. inserts must not be nil.
func ExecutePage(tx Txn, acct *account.Statement, p plan.Plan, params *bind.ParamValues, lead Leader, page PageRequest, inserts *LastInserts) (Result, error) {
	if page.Size == 0 {
		return Execute(tx, acct, p, params, lead, inserts)
	}
	r, env := newRun(tx, tx, inserts, acct, p, params, lead)
	w := &writeRun{run: r, tx: tx, inserts: inserts}
	res, err := w.executePage(p, env, page)
	if cerr := r.closeCursors(); cerr != nil {
		return Result{}, errors.Join(err, cerr)
	}
	return res, err
}

func (r *writeRun) executePage(p plan.Plan, env *bind.Env, page PageRequest) (Result, error) {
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

// StreamPage runs the plan p of a query, a SELECT or an EXPLAIN, in tx with
// the values params of its parameters, the leader lead, and the optional
// pagination parameters page. It passes the columns of the result to out,
// and then each row, in the order of the result, and returns the page
// tokens. A SELECT passes each row as soon as it has it, so out can make
// the statement wait, and the statement reads no more meanwhile. When
// StreamPage fails after it passed rows, those rows are the first rows of
// the result. A query does not commit, so it records no use of a
// definition.
func StreamPage(tx ReadContext, acct *account.Statement, p plan.Plan, params *bind.ParamValues, lead Leader, page PageRequest, out Rows) (PageTokens, error) {
	r, env := newRun(tx, queryOnly{}, queryOnly{}, acct, p, params, lead)
	tokens, err := r.query(p, env, page, out)
	return tokens, errors.Join(err, r.closeCursors())
}

// query runs the plan p of a query in the Env env, as StreamPage does.
func (r *run) query(p plan.Plan, env *bind.Env, page PageRequest, out Rows) (PageTokens, error) {
	switch p := p.(type) {
	case *plan.Select:
		if page.Size == 0 {
			_, err := r.selectRows(p, env, out)
			return PageTokens{}, err
		}
		_, tokens, err := r.selectPage(p, env, page, out)
		return tokens, err
	case *plan.Explain:
		if page.Size > 0 {
			if err := validateExplainPageToken(p, env, page); err != nil {
				return PageTokens{}, err
			}
		}
		res, err := explain(queryOnly{}, r.acct, p)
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
		return PageTokens{}, nil
	}
	return PageTokens{}, fmt.Errorf("a query runs a SELECT or an EXPLAIN, and not the plan %T", p)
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

// pageKind is the way that a paginated SELECT reads its pages. It decides
// the values that the tokens of its pages can hold, so each kind has a case
// in the test of the size of the largest token.
type pageKind uint8

const (
	// tableHeapPage reads every row of WHERE of a table and keeps the rows
	// of the page in a heap. A heap page of a Stream, of a DLQ, or of the
	// unsettled events is streamHeapPage, deadLetterHeapPage, or
	// unsettledHeapPage.
	tableHeapPage pageKind = iota
	// tableRangePage reads a range of the primary key, of an index, or of
	// a UNIQUE constraint in the order of its key.
	tableRangePage
	// tablePrimaryKeyPage and tableUniquePage read the rows of the bitmaps
	// of WHERE in the order of the primary key or of a UNIQUE constraint.
	tablePrimaryKeyPage
	tableUniquePage
	// tableIndexOrderPage reads in the order of single-column bitmap
	// indexes and then of the primary key.
	tableIndexOrderPage
	// tableCrossLinkPage reads in the order of a column of the target of
	// a link and then of the primary key.
	tableCrossLinkPage
	// streamSeqPage reads the visible events of a Stream in the order of
	// seq, and streamScheduledPage the scheduled events in the order of
	// visible_at and seq.
	streamSeqPage
	streamScheduledPage
	streamHeapPage
	deadLetterKeyPage
	deadLetterHeapPage
	unsettledKeyPage
	unsettledHeapPage
	// pageKinds is the number of the kinds.
	pageKinds
)

// kindOfPage returns the pageKind of the plan pp.
func kindOfPage(pp *plan.PagePlan) pageKind {
	heap := pp.KeyOrder == plan.NoKeyOrder
	switch {
	case pp.Stream != nil && heap:
		return streamHeapPage
	case pp.Stream != nil && pp.Stream.Scan.Scheduled:
		return streamScheduledPage
	case pp.Stream != nil:
		return streamSeqPage
	case pp.DeadLetters != nil && heap:
		return deadLetterHeapPage
	case pp.DeadLetters != nil:
		return deadLetterKeyPage
	case pp.Unsettled != nil && heap:
		return unsettledHeapPage
	case pp.Unsettled != nil:
		return unsettledKeyPage
	case heap:
		return tableHeapPage
	}
	switch bp := pp.Scan.Bitmap; {
	case bp == nil:
		return tableRangePage
	case bp.CrossLinkOrder != nil:
		return tableCrossLinkPage
	case bp.OrderByKey && bp.OrderKey.Kind == catalog.UniqueKeyKind:
		return tableUniquePage
	case bp.OrderByKey:
		return tablePrimaryKeyPage
	case len(bp.OrderBy) > 0:
		return tableIndexOrderPage
	}
	return tableHeapPage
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
	switch kind := kindOfPage(pp); kind {
	case streamSeqPage, streamScheduledPage, streamHeapPage:
		return r.streamSelectPage(pp, hasTok, tok, page, env, out)
	case deadLetterKeyPage, deadLetterHeapPage:
		return r.deadLetterSelectPage(pp, hasTok, tok, page, env, out)
	case unsettledKeyPage, unsettledHeapPage:
		return r.unsettledSelectPage(pp, hasTok, tok, page, env, out)
	case tableRangePage, tablePrimaryKeyPage, tableUniquePage, tableIndexOrderPage, tableCrossLinkPage:
		if n, tokens, done, err := r.tableKeyOrderPage(kind, pp, hasTok, tok, page, env, out); done || err != nil {
			return n, tokens, err
		}
	case tableHeapPage, pageKinds:
	}
	return r.runHeapPage(pp, func(fn func(row access.Row, size int) (bool, error)) error {
		return r.scanWhere(pp.Scan, pp.Where, env, fn)
	}, hasTok, tok, page, env, out)
}

// tableKeyOrderPage runs the page of pp, of the kind kind, of a table in
// the order of a key. done is false when the page cannot read in that
// order, and runs as a heap page: after a token that skips a value of the
// first item of ORDER BY, which only a page in the order of bitmap indexes
// gives, or when a condition of WHERE on a column of the key does not give
// one value.
func (r *run) tableKeyOrderPage(kind pageKind, pp *plan.PagePlan, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (n uint64, tokens PageTokens, done bool, err error) {
	// left is the row on which the bounds of the scan read the tenant
	// column of the table, and the paths that start at it.
	left, skip, err := r.foldRow(pp.Scan, nil, env)
	if err != nil {
		return 0, PageTokens{}, true, err
	}
	if skip {
		return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), true, nil
	}
	if kind == tableCrossLinkPage {
		n, tokens, err = r.runCrossLinkKeyOrderPage(pp, left, hasTok, tok, page, env, out)
		return n, tokens, true, err
	}
	if kind == tableIndexOrderPage {
		n, tokens, err = r.runBitmapKeyOrderPage(pp, left, hasTok, tok, page, env, out)
		return n, tokens, true, err
	}
	if hasTok && tok.skipValue {
		return 0, PageTokens{}, false, nil
	}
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
	var (
		rng               access.Range
		src               catalog.ReadSource
		localWhere        access.BitmapPredicate
		semis             []*semiDriver
		lazyLinks         []access.AdaptiveLinkPred
		nonNullKey, empty bool
	)
	if bp := pp.Scan.Bitmap; kind != tableRangePage {
		var whereExpr access.BitmapPredicate
		if whereExpr, semis, err = r.evalTopLevelBitmap(usedWhere(bp.Where, env), left, env, getAcct, bitmapRowSource(bp)); err != nil {
			return 0, PageTokens{}, true, err
		}
		localWhere, lazyLinks = splitTopLevelAdaptiveLinks(whereExpr)
		rng = access.Range{Key: bp.OrderKey}
		keyRange, keyEmpty, rest := splitTopLevelKeyRange(localWhere, bp.OrderKey)
		if keyRange != nil {
			rng = *keyRange
		}
		localWhere, empty = rest, keyEmpty
		src, nonNullKey = bp.OrderSource, kind == tableUniquePage
	} else {
		var rbuf rangeBuffer
		var ok bool
		reverse := (pp.KeyOrder == plan.ReverseKeyOrder) != (hasTok && tok.isPrev)
		if err = r.choosePageRangeSemis(pp, left, env, hasTok, tok, reverse, page.ScanLimit); err != nil {
			return 0, PageTokens{}, true, err
		}
		if rng, ok, err = values(pp.Scan.Range, left, env, getAcct, &rbuf); err != nil {
			return 0, PageTokens{}, true, err
		}
		src, empty = pp.Scan, !ok
	}
	if empty {
		return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), true, nil
	}
	var boundary *access.PageBoundary
	if hasTok {
		var canKeyOrder bool
		if boundary, canKeyOrder = buildPageBoundary(pp, rng, tok); !canKeyOrder {
			return 0, PageTokens{}, false, nil
		}
	}
	n, tokens, err = r.runKeyOrderPage(pp, r.tablePageScan(pp, rng, src, localWhere, semis, lazyLinks, boundary, page, nonNullKey, env), hasTok, tok, page, env, out)
	return n, tokens, true, err
}

// pageScan reads the rows of a page in the order of its keys, or in the
// reverse order when reverse is true, and acts on the PageAction of fn.
type pageScan func(reverse bool, fn pageRowFunc) (access.PageScanResult, error)

// tablePageScan returns the pageScan of the range rng of the table of pp,
// through the source src, from boundary. nonNullKey passes over the entries
// of a UNIQUE constraint that hold NULL, which no row of the page holds.
// The scan chooses for the semi-joins of where in env, by the rows of the
// page in its direction.
func (r *run) tablePageScan(pp *plan.PagePlan, rng access.Range, src catalog.ReadSource, where access.BitmapPredicate, semis []*semiDriver, lazyLinks []access.AdaptiveLinkPred, boundary *access.PageBoundary, page PageRequest, nonNullKey bool, env *bind.Env) pageScan {
	return func(reverse bool, fn func(row access.Row, size int) (access.PageAction, error)) (access.PageScanResult, error) {
		opts := access.PageScanOptions{
			Reverse:    reverse,
			Boundary:   boundary,
			LazyLinks:  lazyLinks,
			ScanLimit:  page.ScanLimit,
			NonNullKey: nonNullKey,
		}
		var err error
		if opts.Where, err = r.chooseBitmapSemis(pp.Scan, where, semis, env, r.pageCount(pp.Scan, rng, src, opts)); err != nil {
			return access.PageScanResult{}, err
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
		// The token back resumes at the same edge of the group: it gives
		// the group when tok passed it, and passes it when tok gave it.
		if tok.isPrev {
			return PageTokens{Next: encodeSkipPageToken(false, !tok.inclusive, fp, tok.values[0])}
		}
		return PageTokens{Prev: encodeSkipPageToken(true, !tok.inclusive, fp, tok.values[0])}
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
		o, ok := k.Value.Origin.Get()
		if !ok {
			continue
		}
		bind.MatchColumnOrigin(o, bind.ColumnOriginCases[struct{}]{
			Local: func(slot int) struct{} {
				b.ColValues[slot] = tok.values[i]
				b.HasCol[slot] = true
				return struct{}{}
			},
			Outer: func(int) struct{} { return struct{}{} },
			Link: func(lc *bind.LinkColumn) struct{} {
				if lp, ok := lc.DirectLocalPos(0); ok {
					b.ColValues[lp] = tok.values[i]
					b.HasCol[lp] = true
				}
				return struct{}{}
			},
		})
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

// runKeyOrderPage runs the page of pp through scan, in the order of its
// keys, or in the reverse order, as the order of the page and the
// direction of tok say.
func (r *run) runKeyOrderPage(pp *plan.PagePlan, scan pageScan, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	reverse := (pp.KeyOrder == plan.ReverseKeyOrder) != (hasTok && tok.isPrev)
	return r.drivePage(pp, func(fn pageRowFunc) (pageEnd, error) {
		res, err := scan(reverse, fn)
		return pageEnd{more: res.HasMore, cutOff: res.CutOff, lastRow: res.LastScannedRow}, err
	}, hasTok, tok, page, env, out)
}

// pageRowFunc takes one row of a page, of the size size in bytes, and says
// how the read goes on.
type pageRowFunc = func(row access.Row, size int) (access.PageAction, error)

// pageRead reads the rows of a page in the direction of the page, passes
// each to fn, and says how the read ended.
type pageRead func(fn pageRowFunc) (pageEnd, error)

// pageEnd is how the read of a page ended: more is true when rows follow
// the page, and cutOff when the read stopped past ScanLimit. Then the next
// page resumes after lastRow, the values of the last row that the read
// passed, or, when it is nil and hasLastOrderValue is true, after the
// value lastOrderValue of the first ORDER BY column.
type pageEnd struct {
	more, cutOff      bool
	lastRow           []types.Value
	lastOrderValue    types.Value
	hasLastOrderValue bool
}

// bitmapPageEnd returns the pageEnd of a read of bitmap indexes that ended
// with res.
func bitmapPageEnd(res access.BitmapPageResult) pageEnd {
	return pageEnd{
		more:              res.HasMore,
		cutOff:            res.CutOff,
		lastRow:           res.LastScannedRow,
		lastOrderValue:    res.LastScannedOrderValue,
		hasLastOrderValue: res.HasLastOrderValue,
	}
}

// drivePage runs the page of pp through read, which reads the rows in the
// direction of the page: in the order of ORDER BY for a page with no token
// or after a next_page_token, and in the reverse order after a
// prev_page_token. It passes the rows of the page to out in the order of
// ORDER BY. A page that reads in the reverse order holds its projected rows
// in statement_memory until the read ends, and a page whose items project
// in batches holds the rows that it read; each row leaves statement_memory
// before it goes to out, which counts it.
func (r *run) drivePage(pp *plan.PagePlan, read pageRead, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	isPrev := hasTok && tok.isPrev
	batching := needsItemsBatch(pp.Items, pp.StoredItem)
	var scope *account.Statement
	if batching || isPrev {
		scope = r.acct.Scope()
		defer scope.Release()
	}
	var (
		count             uint64
		nearest, furthest []types.Value
		rows, orderVals   [][]types.Value
		sizes             []int
	)
	end, err := read(func(row access.Row, size int) (access.PageAction, error) {
		ok, err := holds(pp.Where, row.Values, env)
		if err != nil {
			return access.PageStop, err
		}
		if !ok {
			return access.PageContinue, nil
		}
		vals, err := r.heldPageOrderKey(pp, row.Values, env)
		if err != nil {
			return access.PageStop, err
		}
		switch {
		case batching:
			sz := account.RowMemorySize(size, row.Values) + orderKeysMemorySize(pp.Order, vals)
			if err := scope.Hold(sz); err != nil {
				return access.PageStop, err
			}
			rows, orderVals, sizes = append(rows, row.Values), append(orderVals, vals), append(sizes, sz)
		default:
			proj, err := projectPageRow(pp, row.Values, vals, env)
			if err != nil {
				return access.PageStop, err
			}
			if !isPrev {
				if err := out.Row(proj); err != nil {
					return access.PageStop, err
				}
				break
			}
			sz := account.CollectedRowSize(proj)
			if err := scope.Hold(sz); err != nil {
				return access.PageStop, err
			}
			rows, sizes = append(rows, proj), append(sizes, sz)
		}
		at := vals
		if cursor := row.CursorValues(); cursor != nil {
			if at, err = pageOrderKey(pp, cursor, env); err != nil {
				return access.PageStop, err
			}
		}
		if count == 0 {
			nearest = at
		}
		furthest = at
		count++
		if count == uint64(page.Size) {
			return access.PageLookahead, nil
		}
		return access.PageContinue, nil
	})
	if err != nil {
		return 0, PageTokens{}, err
	}
	if isPrev {
		slices.Reverse(rows)
		slices.Reverse(orderVals)
		slices.Reverse(sizes)
	}
	if batching && len(rows) > 0 {
		if _, err := r.projectBatch(rows, nil, orderVals, pp.Items, pp.StoredItem, env, func(i int, vals []types.Value, _ int) (bool, error) {
			scope.ReleaseBytes(sizes[i])
			sizes[i] = 0
			return true, out.Row(vals)
		}); err != nil {
			return 0, PageTokens{}, err
		}
	} else {
		for i, proj := range rows {
			scope.ReleaseBytes(sizes[i])
			if err := out.Row(proj); err != nil {
				return 0, PageTokens{}, err
			}
		}
	}
	tokens, err := pageTokens(pp, isPrev, hasTok, tok, page, env, count, nearest, furthest, end)
	if err != nil {
		return 0, PageTokens{}, err
	}
	return count, tokens, nil
}

// pageOrderKey returns the values of the ORDER BY items of pp on the row
// row: the place of the row in the order of the page, which a page token
// holds.
func pageOrderKey(pp *plan.PagePlan, row []types.Value, env *bind.Env) ([]types.Value, error) {
	vals := make([]types.Value, len(pp.Order))
	for i, k := range pp.Order {
		v, err := k.Value.Eval(row, env)
		if err != nil {
			return nil, err
		}
		vals[i] = v
	}
	return vals, nil
}

// heldPageOrderKey returns pageOrderKey of a row on which WHERE of pp
// holds, and records the size of the key in the account of the statement.
// A key over account.PageOrderKeyMax fails the statement, as a token that
// holds the key would. The key of a row that WHERE excludes, which a token
// of a page that ends past ScanLimit can hold, is not recorded: WHERE
// excludes the row from the statement, so its values fail nothing.
func (r *run) heldPageOrderKey(pp *plan.PagePlan, row []types.Value, env *bind.Env) ([]types.Value, error) {
	vals, err := pageOrderKey(pp, row, env)
	if err != nil {
		return nil, err
	}
	if err := r.acct.RecordPageOrderKey(account.ValuesMemorySize(vals)); err != nil {
		return nil, err
	}
	return vals, nil
}

// pageTokens returns the tokens of a page of count rows that read in the
// direction of tok, as drivePage says, and ended as end says. nearest is
// the place of the row that the read passed first, and furthest of the row
// that it passed last. The token ahead, in the direction of the read,
// resumes after furthest when rows follow the page, or after the place where
// the read stopped past ScanLimit. The token back, against the direction of
// the read, resumes before nearest, or at the boundary of tok for a page
// with no row; a page with no token has no token back.
func pageTokens(pp *plan.PagePlan, isPrev, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, count uint64, nearest, furthest []types.Value, end pageEnd) (PageTokens, error) {
	fp := page.Fingerprint
	var ahead, back string
	if end.more {
		switch {
		case !end.cutOff:
			ahead = encodePageToken(isPrev, false, fp, furthest)
		case end.lastRow != nil:
			at, err := pageOrderKey(pp, end.lastRow, env)
			if err != nil {
				return PageTokens{}, err
			}
			ahead = encodePageToken(isPrev, false, fp, at)
		case end.hasLastOrderValue:
			ahead = encodeSkipPageToken(isPrev, false, fp, end.lastOrderValue)
		}
	}
	switch {
	case !hasTok:
	case count > 0:
		back = encodePageToken(!isPrev, false, fp, nearest)
	case isPrev:
		back = emptyPageTokens(hasTok, tok, fp).Next
	default:
		back = emptyPageTokens(hasTok, tok, fp).Prev
	}
	if isPrev {
		return PageTokens{Next: back, Prev: ahead}, nil
	}
	return PageTokens{Next: ahead, Prev: back}, nil
}

func buildBitmapPageBoundary(pp *plan.PagePlan, tok decodedPageToken) *access.BitmapPageBoundary {
	if tok.skipValue {
		return &access.BitmapPageBoundary{
			OrderValue:     tok.values[0],
			Inclusive:      tok.inclusive,
			SkipOrderValue: true,
		}
	}
	def := pp.Scan.Table.Def
	valByPos := make([]types.Value, len(def.Columns))
	for i, k := range pp.Order {
		o, ok := k.Value.Origin.Get()
		if !ok {
			continue
		}
		bind.MatchColumnOrigin(o, bind.ColumnOriginCases[struct{}]{
			Local: func(slot int) struct{} {
				valByPos[slot] = tok.values[i]
				return struct{}{}
			},
			Outer: func(int) struct{} { return struct{}{} },
			Link: func(lc *bind.LinkColumn) struct{} {
				if lp, ok := lc.DirectLocalPos(0); ok {
					valByPos[lp] = tok.values[i]
				}
				return struct{}{}
			},
		})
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
	opts, semis, scope, empty, err := r.bitmapOrderOptions(pp.Scan, left, env, hasTok && tok.isPrev)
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
	where := opts.Where
	return r.drivePage(pp, func(fn pageRowFunc) (pageEnd, error) {
		var err error
		if opts.Where, err = r.chooseBitmapSemis(pp.Scan, where, semis, env, r.bitmapPageCount(pp.Scan, opts)); err != nil {
			return pageEnd{}, err
		}
		res, err := access.ScanBitmapPage(r.tx, r.acct, r.table(pp.Scan.Table.TableRef), opts, fn)
		return bitmapPageEnd(res), err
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
func (r *run) bitmapOrderOptions(s *plan.Scan, left []types.Value, env *bind.Env, reverse bool) (opts access.BitmapPageOptions, semis []*semiDriver, scope *lazyScope, empty bool, err error) {
	scope = &lazyScope{acct: r.acct}
	bp := s.Bitmap
	oc := bp.OrderBy[0]
	rowSource := bitmapRowSource(bp)
	var remExpr access.BitmapPredicate
	if bp.ExtraNullWhere != nil {
		// Nullable composite PK-shortcut ORDER BY: keep WHERE predicates on
		// oc.Key in remWhere so rows with (p_id = X, m_id IS NULL) are still
		// visited in the merged NULL phase.
		if remExpr, semis, err = r.evalTopLevelBitmap(usedWhere(bp.Where, env), left, env, scope.get, rowSource); err != nil {
			return opts, nil, scope, false, err
		}
		if opts.ExtraNullWhere, err = r.evalBitmapExpr(bp.ExtraNullWhere, left, env, scope.get, rowSource); err != nil {
			return opts, nil, scope, false, err
		}
	} else {
		opts.OrderLower, opts.OrderUpper, opts.OrderNullOnly, opts.OrderExcludeNull, remExpr, semis, empty, err = r.splitOrderWhere(usedWhere(bp.Where, env), oc.Key, left, env, scope.get, rowSource)
		if err != nil || empty {
			return opts, nil, scope, empty, err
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
	opts.OrderSource, opts.RowSource = oc.Source, rowSource
	if col, ok := r.tx.Columnar(); ok && !s.Table.Def.Shared && r.projected(col, s) {
		opts.Columnar = col
	}
	return opts, semis, scope, false, nil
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

	orderLower, orderUpper, orderNullOnly, orderExcludeNull, remWhere, lazyLinks, semis, empty, err := r.splitCrossLinkOrderWhere(usedWhere(bp.Where, env), clo, left, env, getAcct, bitmapRowSource(bp))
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
		LazyLinks:        lazyLinks,
		ScanLimit:        page.ScanLimit,
		OrderSource:      clo.OrderSource,
		RowSource:        bitmapRowSource(bp),
	}
	return r.drivePage(pp, func(fn pageRowFunc) (pageEnd, error) {
		var err error
		if opts.Where, err = r.chooseBitmapSemis(pp.Scan, remWhere, semis, env, r.crossLinkPageCount(pp.Scan, opts)); err != nil {
			return pageEnd{}, err
		}
		res, err := access.ScanCrossLinkPage(r.tx, r.acct, r.table(pp.Scan.Table.TableRef), opts, func(row access.Row, _ types.Value, size int) (access.PageAction, error) {
			return fn(row, size)
		})
		return bitmapPageEnd(res), err
	}, hasTok, tok, page, env, out)
}

// splitCrossLinkOrderWhere extracts 1-hop cross-link predicates on the
// ORDER BY column into direct ScanCrossLinkPage span bounds, splitting all
// remaining predicates into local remWhere, adaptive lazyLinks, and semis.
func (r *run) splitCrossLinkOrderWhere(
	where plan.BitmapPredicate,
	clo *plan.CrossLinkOrderBy,
	left []types.Value,
	env *bind.Env,
	acct func() *account.Statement,
	baseRowSource catalog.ReadSource,
) (lower, upper []scanplan.Bound[types.Value], nullOnly, excludeNull bool, remWhere access.BitmapPredicate, lazyLinks []access.AdaptiveLinkPred, semis []*semiDriver, empty bool, err error) {
	if where == nil {
		return nil, nil, false, false, nil, nil, nil, false, nil
	}
	conjuncts := []plan.BitmapPredicate{where}
	if and, ok := asPlanAnd(where); ok {
		conjuncts = and.Children
	}
	var remAccess []access.BitmapPredicate
	for _, ch := range conjuncts {
		if sj, ok := asPlanSemiJoin(ch); ok {
			semis = append(semis, &semiDriver{
				r:         r,
				s:         sj.Semi,
				env:       env,
				leaf:      sj.Leaf,
				left:      left,
				acct:      acct,
				rowSource: baseRowSource,
			})
			continue
		}
		var handled bool
		if err := plan.MatchBitmapPredicate(ch, plan.BitmapPredicateCases[error]{
			Link: func(lp *plan.LinkPred) error {
				if len(lp.Link.Hops) != 1 || lp.Link.Hops[0].Path.Index != clo.Hop.Path.Index || lp.Link.TargetWhere == nil {
					return nil
				}
				handled = true
				lo, hi, no, en, remTarget, targetSemis, isEmpty, splitErr := r.splitOrderWhere(lp.Link.TargetWhere, clo.OrderKey, left, env, acct, clo.Hop.TargetPKSource)
				if splitErr != nil {
					return splitErr
				}
				if len(targetSemis) > 0 {
					return fmt.Errorf("unexpected semi-join inside cross-link target predicate")
				}
				if isEmpty {
					empty = true
					return nil
				}
				lower = append(lower, lo...)
				upper = append(upper, hi...)
				nullOnly = nullOnly || no
				excludeNull = excludeNull || en
				if remTarget != nil {
					remAccess = append(remAccess, access.LinkPred{
						Link: access.BitmapLinkExpr{
							Hops:   r.accessLinkHops(lp.Link.Hops),
							Target: access.BitmapTargetPred{Expr: remTarget},
							IsNull: lp.Link.IsNull,
						},
					})
				}
				return nil
			},
			And:          func(*plan.AndPred) error { return nil },
			Or:           func(*plan.OrPred) error { return nil },
			Not:          func(*plan.NotPred) error { return nil },
			Optional:     func(*plan.OptionalPred) error { return nil },
			Eq:           func(*plan.EqPred) error { return nil },
			In:           func(*plan.InPred) error { return nil },
			InQuery:      func(*plan.InQueryPred) error { return nil },
			InArray:      func(*plan.InArrayPred) error { return nil },
			Range:        func(*plan.RangePred) error { return nil },
			IsNull:       func(*plan.IsNullPred) error { return nil },
			Has:          func(*plan.HasPred) error { return nil },
			HasAny:       func(*plan.HasAnyPred) error { return nil },
			HasAll:       func(*plan.HasAllPred) error { return nil },
			PK:           func(*plan.PKPred) error { return nil },
			Unique:       func(*plan.UniquePred) error { return nil },
			NotDistinct:  func(*plan.NotDistinctPred) error { return nil },
			TupleInQuery: func(*plan.TupleInQueryPred) error { return nil },
			SemiJoin:     func(*plan.SemiJoinPred) error { return nil },
		}); err != nil {
			return nil, nil, false, false, nil, nil, nil, false, err
		}
		if empty {
			return nil, nil, false, false, nil, nil, nil, true, nil
		}
		if handled {
			continue
		}
		ev, evalErr := r.evalBitmapExpr(ch, left, env, acct, baseRowSource)
		if evalErr != nil {
			return nil, nil, false, false, nil, nil, nil, false, evalErr
		}
		remAccess = append(remAccess, ev)
	}
	if nullOnly && excludeNull {
		return nil, nil, false, false, nil, nil, nil, true, nil
	}
	var combined access.BitmapPredicate
	if len(remAccess) == 1 {
		combined = remAccess[0]
	} else if len(remAccess) > 1 {
		combined = access.AndPred{Children: remAccess}
	}
	remWhere, lazyLinks = splitTopLevelAdaptiveLinks(combined)
	return lower, upper, nullOnly, excludeNull, remWhere, lazyLinks, semis, false, nil
}

// splitOrderWhere separates top-level AND conjuncts on orderKey (equality,
// IS NOT DISTINCT FROM, range, IS NULL) into direct ScanBitmapPage span
// bounds so OCC spans stay page-scoped, leaving all remaining conjuncts in
// remWhere and top-level semi-joins in remSemis. A conjunct whose value fails
// to evaluate narrows nothing: the statement evaluates its term on each row.
func (r *run) splitOrderWhere(where plan.BitmapPredicate, orderKey catalog.Key, left []types.Value, env *bind.Env, acct func() *account.Statement, baseRowSource catalog.ReadSource) (lower, upper []scanplan.Bound[types.Value], nullOnly, excludeNull bool, remWhere access.BitmapPredicate, remSemis []*semiDriver, empty bool, err error) {
	if where == nil {
		return nil, nil, false, false, nil, nil, false, nil
	}
	conjuncts := []plan.BitmapPredicate{where}
	if and, ok := asPlanAnd(where); ok {
		conjuncts = and.Children
	}
	var rem []plan.BitmapPredicate
	for _, ch := range conjuncts {
		if sj, ok := asPlanSemiJoin(ch); ok {
			remSemis = append(remSemis, &semiDriver{
				r:         r,
				s:         sj.Semi,
				env:       env,
				leaf:      sj.Leaf,
				left:      left,
				acct:      acct,
				rowSource: baseRowSource,
			})
			continue
		}
		err := plan.MatchBitmapPredicate(ch, plan.BitmapPredicateCases[error]{
			Eq: func(p *plan.EqPred) error {
				if p.Key != orderKey {
					rem = append(rem, p)
					return nil
				}
				v, evalErr := p.Value.Eval(left, env)
				if evalErr != nil {
					return r.acct.Pass(0)
				}
				if v.IsNull() {
					empty = true
					return nil
				}
				lower = append(lower, scanplan.Bound[types.Value]{Value: v, Inclusive: true})
				upper = append(upper, scanplan.Bound[types.Value]{Value: v, Inclusive: true})
				excludeNull = true
				return nil
			},
			NotDistinct: func(p *plan.NotDistinctPred) error {
				idxKey, ok := p.IndexKey()
				if !ok || idxKey != orderKey {
					rem = append(rem, p)
					return nil
				}
				v, evalErr := p.Value.Eval(left, env)
				if evalErr != nil {
					return r.acct.Pass(0)
				}
				if v.IsNull() {
					nullOnly = true
					return nil
				}
				lower = append(lower, scanplan.Bound[types.Value]{Value: v, Inclusive: true})
				upper = append(upper, scanplan.Bound[types.Value]{Value: v, Inclusive: true})
				excludeNull = true
				return nil
			},
			Range: func(p *plan.RangePred) error {
				if p.Key != orderKey {
					rem = append(rem, p)
					return nil
				}
				if len(p.Arith) > 0 {
					within, none := arithWithin(p.Arith, left, env)
					if none {
						empty = true
						return nil
					}
					if len(within) != 1 {
						// The order of the index reads one range: the leaf
						// keeps the union of the intervals in the bitmap of
						// its rows, or each row when the comparisons narrow
						// nothing.
						rem = append(rem, p)
						return nil
					}
					lower = append(lower, scanplan.Bound[types.Value]{Value: within[0].Lo, Inclusive: true})
					upper = append(upper, scanplan.Bound[types.Value]{Value: within[0].Hi, Inclusive: true})
					excludeNull = true
				}
				var chLo, chHi []scanplan.Bound[types.Value]
				for _, b := range p.Lower {
					v, evalErr := b.Value.Eval(left, env)
					if evalErr != nil {
						return r.acct.Pass(0)
					}
					if v.IsNull() {
						empty = true
						return nil
					}
					chLo = append(chLo, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
				}
				for _, b := range p.Upper {
					v, evalErr := b.Value.Eval(left, env)
					if evalErr != nil {
						return r.acct.Pass(0)
					}
					if v.IsNull() {
						empty = true
						return nil
					}
					chHi = append(chHi, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
				}
				lower = append(lower, chLo...)
				upper = append(upper, chHi...)
				excludeNull = true
				return nil
			},
			IsNull: func(p *plan.IsNullPred) error {
				if p.Key != orderKey {
					rem = append(rem, p)
					return nil
				}
				nullOnly = true
				return nil
			},
			And:          func(*plan.AndPred) error { rem = append(rem, ch); return nil },
			Or:           func(*plan.OrPred) error { rem = append(rem, ch); return nil },
			Not:          func(*plan.NotPred) error { rem = append(rem, ch); return nil },
			Optional:     func(*plan.OptionalPred) error { rem = append(rem, ch); return nil },
			In:           func(*plan.InPred) error { rem = append(rem, ch); return nil },
			InQuery:      func(*plan.InQueryPred) error { rem = append(rem, ch); return nil },
			InArray:      func(*plan.InArrayPred) error { rem = append(rem, ch); return nil },
			Has:          func(*plan.HasPred) error { rem = append(rem, ch); return nil },
			HasAny:       func(*plan.HasAnyPred) error { rem = append(rem, ch); return nil },
			HasAll:       func(*plan.HasAllPred) error { rem = append(rem, ch); return nil },
			PK:           func(*plan.PKPred) error { rem = append(rem, ch); return nil },
			Unique:       func(*plan.UniquePred) error { rem = append(rem, ch); return nil },
			Link:         func(*plan.LinkPred) error { rem = append(rem, ch); return nil },
			TupleInQuery: func(*plan.TupleInQueryPred) error { rem = append(rem, ch); return nil },
			SemiJoin:     func(*plan.SemiJoinPred) error { rem = append(rem, ch); return nil },
		})
		if err != nil {
			return nil, nil, false, false, nil, nil, false, err
		}
		if empty {
			return nil, nil, false, false, nil, nil, true, nil
		}
	}
	if nullOnly && excludeNull {
		return nil, nil, false, false, nil, nil, true, nil
	}
	if len(rem) == 1 {
		remWhere, err = r.evalBitmapExpr(rem[0], left, env, acct, baseRowSource)
		if err != nil {
			return nil, nil, false, false, nil, nil, false, err
		}
	} else if len(rem) > 1 {
		children := make([]access.BitmapPredicate, len(rem))
		for i, ch := range rem {
			ev, evalErr := r.evalBitmapExpr(ch, left, env, acct, baseRowSource)
			if evalErr != nil {
				return nil, nil, false, false, nil, nil, false, evalErr
			}
			children[i] = ev
		}
		remWhere = access.AndPred{Children: children}
	}
	return lower, upper, nullOnly, excludeNull, remWhere, remSemis, false, nil
}

// runHeapPage executes non-key-ordered pagination using a bounded heap of at
// most page_size + 1 rows, freeing evicted rows via ReleaseBytes so
// statement_memory remains O(page_size). It passes the rows of the page to
// out in the order of ORDER BY in either direction, and gives the tokens as
// drivePage does.
func (r *run) runHeapPage(pp *plan.PagePlan, scan func(fn func(row access.Row, size int) (bool, error)) error, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	isPrev := hasTok && tok.isPrev
	maxHeap := uint64(page.Size) + 1

	heapScope := r.acct.Scope()
	defer heapScope.Release()

	better := func(a, b held) bool {
		c := compareTuple(a.keys, b.keys, pp.Order)
		if isPrev {
			return c > 0
		}
		return c < 0
	}
	// bounded holds the best rows that came, with the worst of them first.
	bounded := heapx.New(func(a, b held) bool { return better(b, a) })

	err := scan(func(row access.Row, size int) (bool, error) {
		keys, err := r.heldPageOrderKey(pp, row.Values, env)
		if err != nil {
			return false, err
		}
		if hasTok {
			if tok.skipValue {
				c := compareSorted(keys[0], tok.values[0], pp.Order[0].Desc, pp.Order[0].NullsFirst)
				if isPrev {
					c = -c
				}
				if c < 0 || (c == 0 && !tok.inclusive) {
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
		if uint64(bounded.Len()) < maxHeap {
			if err := heapScope.Hold(heldSize); err != nil {
				return false, err
			}
			bounded.Push(cand)
			return true, nil
		}
		worst, _ := bounded.Peek()
		if !better(cand, worst) {
			return true, nil
		}
		evicted := worst.size
		heapScope.ReleaseBytes(evicted)
		if err := heapScope.Hold(heldSize); err != nil {
			//msgcheck:allow evicted is the count of bytes that account gave the row, not a value of the row
			_ = heapScope.Hold(evicted)
			return false, err
		}
		bounded.Replace(0, cand)
		return true, nil
	})
	if err != nil {
		return 0, PageTokens{}, err
	}
	h := bounded.Take()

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

	batching := needsItemsBatch(pp.Items, pp.StoredItem) && len(h) > 0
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
	// The heap holds the rows in the order of ORDER BY: a page after a
	// prev_page_token passed the last of them first.
	var nearest, furthest []types.Value
	if len(h) > 0 {
		nearest, furthest = h[0].keys, h[len(h)-1].keys
		if isPrev {
			nearest, furthest = furthest, nearest
		}
	}
	tokens, err := pageTokens(pp, isPrev, hasTok, tok, page, env, uint64(len(h)), nearest, furthest, pageEnd{more: hasMore})
	if err != nil {
		return 0, PageTokens{}, err
	}
	return uint64(len(h)), tokens, nil
}

// orderKeysMemorySize returns the in-memory size of the evaluated ORDER BY
// keys held by a heap entry: ValueSlotBytes for column references and full
// ValueMemorySize for computed expressions.
func orderKeysMemorySize(order []bind.SortKey, keys []types.Value) int {
	n := 0
	for i, k := range order {
		if _, ok := k.Value.LocalSlot(); !ok {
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
