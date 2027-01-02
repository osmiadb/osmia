package exec

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// pageExecutor runs paginated SELECT plans over key-ordered table scans,
// bitmap/cross-link order scans, streams, DLQs, unsettled events, and bounded
// heaps.
//
// # Invariants
//
//   - pageExecutor holds only ReadContext and never writes.
//   - Reverse-direction reads and batched projections hold rows in a child scope
//     released before returning.
//
//exhaustruct:enforce
type pageExecutor struct {
	tx      ReadContext
	acct    *account.Statement
	tables  *tableCache
	scanner *tableScanner
	paths   *pathFollower
	semis   *semiPlanner
}

// ExecutePage runs the plan p with optional pagination parameters page.
// When page.Size == 0, behavior matches Execute.
func ExecutePage(tx Txn, acct *account.Statement, p plan.Plan, params *bind.ParamValues, lead Leader, page PageRequest) (Result, error) {
	if page.Size == 0 {
		return Execute(tx, acct, p, params, lead)
	}
	r, env := newRun(Transactional(tx), tx, acct, p, params, lead)
	res, err := executePage(tx, r, p, env, page)
	if cerr := r.cursors.close(); cerr != nil {
		return Result{}, errors.Join(err, cerr)
	}
	return res, err
}

func executePage(tx Txn, r *run, p plan.Plan, env *bind.Env, page PageRequest) (Result, error) {
	switch p := p.(type) {
	case *plan.Select:
		res := collected{acct: r.acct, rows: [][]types.Value{}}
		n, tokens, err := r.pages.selectPage(p, env, page, &res)
		if err != nil {
			return Result{}, err
		}
		return Result{
			MatchedCount:  opt.Some(n),
			Columns:       res.columns,
			Rows:          res.rows,
			NextPageToken: tokens.Next,
			PrevPageToken: tokens.Prev,
		}, nil
	case *plan.Explain:
		if err := validateExplainPageToken(p, env, page); err != nil {
			return Result{}, err
		}
		return explain(tx, r.acct, p)
	}
	return execute(tx, r, p, env)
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
	r, env := newRun(tx, queryOnly{}, acct, p, params, lead)
	tokens, err := r.query(p, env, page, out)
	return tokens, errors.Join(err, r.cursors.close())
}

// query runs the plan p of a query in the Env env, as StreamPage does.
func (r *run) query(p plan.Plan, env *bind.Env, page PageRequest, out Rows) (PageTokens, error) {
	switch p := p.(type) {
	case *plan.Select:
		if page.Size == 0 {
			_, err := r.selectRows(p, env, out)
			return PageTokens{}, err
		}
		_, tokens, err := r.pages.selectPage(p, env, page, out)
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
			if err := r.acct.Pass(0); err != nil {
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
	if sel, err := selectBranch(sel, env); err != nil {
		return err
	} else if sel.Page == nil {
		return invalidPageToken()
	} else {
		_, err = decodePageToken(page.Token, page.Fingerprint, sel.Page.Order)
		return err
	}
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
	// eventSeqPage reads an EVENT log in _seq order.
	eventSeqPage
	eventHeapPage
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
	case pp.Event != nil && heap:
		return eventHeapPage
	case pp.Event != nil:
		return eventSeqPage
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
	case bp.OrderByKey && bp.OrderKey.Kind() == catalog.UniqueKeyKind:
		return tableUniquePage
	case bp.OrderByKey:
		return tablePrimaryKeyPage
	case len(bp.OrderBy) > 0:
		return tableIndexOrderPage
	}
	return tableHeapPage
}

func (pe *pageExecutor) selectPage(p *plan.Select, env *bind.Env, page PageRequest, out Rows) (uint64, PageTokens, error) {
	p, err := selectBranch(p, env)
	if err != nil {
		return 0, PageTokens{}, err
	}
	pp := p.Page
	var tokOpt opt.Val[decodedPageToken]
	if page.Token != "" {
		tok, err := decodePageToken(page.Token, page.Fingerprint, pp.Order)
		if err != nil {
			return 0, PageTokens{}, err
		}
		tokOpt = opt.Some(tok)
	}
	if err := out.Columns(p.Columns); err != nil {
		return 0, PageTokens{}, err
	}
	switch kind := kindOfPage(pp); kind {
	case eventSeqPage, eventHeapPage:
		return pe.eventSelectPage(pp, tokOpt, page, env, out)
	case streamSeqPage, streamScheduledPage, streamHeapPage:
		return pe.streamSelectPage(pp, tokOpt, page, env, out)
	case deadLetterKeyPage, deadLetterHeapPage:
		return pe.deadLetterSelectPage(pp, tokOpt, page, env, out)
	case unsettledKeyPage, unsettledHeapPage:
		return pe.unsettledSelectPage(pp, tokOpt, page, env, out)
	case tableRangePage, tablePrimaryKeyPage, tableUniquePage, tableIndexOrderPage, tableCrossLinkPage:
		if n, tokens, done, err := pe.tableKeyOrderPage(kind, pp, tokOpt, page, env, out); done || err != nil {
			return n, tokens, err
		}
	case tableHeapPage, pageKinds:
	}
	return pe.runHeapPage(pp, func(scanAcct *account.Statement, fn func(row codec.Row, size int) (bool, error)) error {
		return pe.scanner.scanWhereWithAcct(scanAcct, pp.Scan, pp.Where, env, fn)
	}, tokOpt, page, env, out)
}

// tableKeyOrderPage runs the page of pp, of the kind kind, of a table in
// the order of a key through the shared runKeyOrderPage driver. done is false
// when the page cannot read in that order, and runs as a heap page: after a
// token that skips a value of the first item of ORDER BY, which only a page
// in the order of bitmap indexes gives, or when a condition of WHERE on a
// column of the key does not give one value.
func (pe *pageExecutor) tableKeyOrderPage(kind pageKind, pp *plan.PagePlan, tokOpt opt.Val[decodedPageToken], page PageRequest, env *bind.Env, out Rows) (n uint64, tokens PageTokens, done bool, err error) {
	tok, hasTok := tokOpt.Get()
	left, skip, err := pe.scanner.foldRow(pp.Scan, nil, env)
	if err != nil {
		return 0, PageTokens{}, true, err
	}
	if skip {
		return 0, emptyPageTokens(tokOpt, page.Fingerprint), true, nil
	}
	var outcome pageScanOutcome
	switch kind {
	case tableCrossLinkPage:
		outcome, err = pe.orderPageScan(orderCrossLinkScan, pp, left, tokOpt, page, env)
	case tableIndexOrderPage:
		outcome, err = pe.orderPageScan(orderIndexScan, pp, left, tokOpt, page, env)
	case tableRangePage, tablePrimaryKeyPage, tableUniquePage:
		if hasTok && tok.skipValue {
			return 0, PageTokens{}, false, nil
		}
		outcome, err = pe.keyRangePageScan(kind, pp, left, tokOpt, page, env)
	case tableHeapPage, eventSeqPage, eventHeapPage, streamSeqPage, streamScheduledPage, streamHeapPage, deadLetterKeyPage, deadLetterHeapPage, unsettledKeyPage, unsettledHeapPage, pageKinds:
		return 0, PageTokens{}, false, nil
	}
	if err != nil {
		return 0, PageTokens{}, true, err
	}
	switch o := outcome.(type) {
	case emptyPageScan:
		return 0, emptyPageTokens(tokOpt, page.Fingerprint), true, nil
	case heapFallbackPageScan:
		return 0, PageTokens{}, false, nil
	case readyPageScan:
		defer o.clean()
		n, tokens, err = pe.runKeyOrderPage(pp, o.scan, tokOpt, page, env, out)
		return n, tokens, true, err
	default:
		return 0, PageTokens{}, true, errors.New("unexpected page scan outcome")
	}
}

// pageScan reads the rows of a page in the order of its keys, or in the
// reverse order when reverse is true, acts on the PageAction of fn, and
// reports how the read ended.
type pageScan func(reverse bool, fn pageRowFunc) (pageEnd, error)

// eventSelectPage runs a paginated SELECT pp over an EVENT log. A read ordered
// by _seq scans a page of EventBySeq (0x2e/0x01); any other order scans every
// matching event as runHeapPage does. A paginated SELECT reads one tenant, or
// the events of a global EVENT.
func (pe *pageExecutor) eventSelectPage(pp *plan.PagePlan, tokOpt opt.Val[decodedPageToken], page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	tok, hasTok := tokOpt.Get()
	if hasTok && tok.skipValue {
		return 0, PageTokens{}, invalidPageToken()
	}
	ep := pp.Event
	rng, ok, err := eventLogRange(ep.Scan, pe.tx.Tenant(), nil, env)
	if err != nil {
		return 0, PageTokens{}, err
	}
	if !ok {
		return 0, emptyPageTokens(tokOpt, page.Fingerprint), nil
	}
	if pp.KeyOrder == plan.NoKeyOrder {
		return pe.runHeapPage(pp, func(scanAcct *account.Statement, fn func(row codec.Row, size int) (bool, error)) error {
			err := scanEventLog(pe.tx, scanAcct, ep.Scan, rng, func(values []types.Value) error {
				ok, err := holds(pp.Where, values, env)
				if err != nil || !ok {
					return err
				}
				more, err := fn(codec.Row{Values: values}, account.ValuesMemorySize(values))
				if err == nil && !more {
					err = errEnough
				}
				return err
			})
			if errors.Is(err, errEnough) {
				return nil
			}
			return err
		}, tokOpt, page, env, out)
	}
	seqRng, timeRng := rng, access.EventLogRange{Tenant: rng.Tenant, Index: catalog.IndexEmittedAt}
	if rng.Index == catalog.IndexEmittedAt {
		seqRng, timeRng = access.EventLogRange{Tenant: rng.Tenant}, rng
	} else if len(ep.TimeLower)+len(ep.TimeUpper) > 0 {
		byTime := *ep.Scan
		byTime.Index, byTime.Lower, byTime.Upper = catalog.IndexEmittedAt, ep.TimeLower, ep.TimeUpper
		if timeRng, ok, err = eventLogRange(&byTime, pe.tx.Tenant(), nil, env); err != nil {
			return 0, PageTokens{}, err
		} else if !ok {
			return 0, emptyPageTokens(tokOpt, page.Fingerprint), nil
		}
	}
	opts := access.StreamPageOptions{ScanLimit: page.ScanLimit}
	if hasTok {
		opts.Boundary = opt.Some(access.StreamBoundary{Seq: ids.StreamSeq(tok.values[ep.SeqKey].AsUint64()), Inclusive: tok.inclusive})
	}
	scan := func(reverse bool, fn func(row codec.Row, size int) (access.PageAction, error)) (pageEnd, error) {
		opts.Reverse = reverse
		res, err := access.ScanEventLogPage(pe.tx.eventSource(), ep.Scan, pe.acct, eventInTenant(ep.Scan.Event.EventRef, pe.tx.Tenant()), seqRng, timeRng, opts, func(values []types.Value, size int) (access.PageAction, error) {
			return fn(codec.Row{Values: values}, size)
		})
		return scanPageEnd(res), err
	}
	return pe.runKeyOrderPage(pp, scan, tokOpt, page, env, out)
}

// streamSelectPage runs the paginated SELECT pp of the events of a Stream.
// A read of the visible events in the order of seq reads a page of the index
// by sequence number, and a read of the scheduled events in the order of
// visible_at a page of their index by visible_at. A read in another order
// reads every event of the range, as runHeapPage does. A paginated SELECT
// reads one tenant, or the events with no tenant.
func (pe *pageExecutor) streamSelectPage(pp *plan.PagePlan, tokOpt opt.Val[decodedPageToken], page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	tok, hasTok := tokOpt.Get()
	if hasTok && tok.skipValue {
		return 0, PageTokens{}, invalidPageToken()
	}
	sp := pp.Stream
	rng, ok, err := streamRange(sp.Scan, pe.tx.Tenant(), nil, env)
	if err != nil {
		return 0, PageTokens{}, err
	}
	if !ok {
		return 0, emptyPageTokens(tokOpt, page.Fingerprint), nil
	}
	if pp.KeyOrder == plan.NoKeyOrder {
		return pe.runHeapPage(pp, func(scanAcct *account.Statement, fn func(row codec.Row, size int) (bool, error)) error {
			err := scanEvents(pe.tx, scanAcct, sp.Scan, rng, func(values []types.Value) error {
				ok, err := holds(pp.Where, values, env)
				if err != nil || !ok {
					return err
				}
				more, err := fn(codec.Row{Values: values}, account.ValuesMemorySize(values))
				if err == nil && !more {
					err = errEnough
				}
				return err
			})
			if errors.Is(err, errEnough) {
				return nil
			}
			return err
		}, tokOpt, page, env, out)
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
		byTime.Index, byTime.Key, byTime.Lower, byTime.Upper = timeIndex, opt.None[bind.EvalExpr](), sp.TimeLower, sp.TimeUpper
		if timeRng, ok, err = streamRange(&byTime, pe.tx.Tenant(), nil, env); err != nil {
			return 0, PageTokens{}, err
		} else if !ok {
			return 0, emptyPageTokens(tokOpt, page.Fingerprint), nil
		}
	}
	if sp.Scan.Scheduled {
		return pe.scheduledKeyOrderPage(pp, timeRng, tokOpt, page, env, out)
	}
	opts := access.StreamPageOptions{ScanLimit: page.ScanLimit}
	if hasTok {
		opts.Boundary = opt.Some(access.StreamBoundary{Seq: ids.StreamSeq(tok.values[sp.SeqKey].AsUint64()), Inclusive: tok.inclusive})
	}
	scan := func(reverse bool, fn func(row codec.Row, size int) (access.PageAction, error)) (pageEnd, error) {
		opts.Reverse = reverse
		res, err := access.ScanStreamPage(pe.tx.eventSource(), sp.Scan, pe.acct, streamInTenant(sp.Scan.Stream.StreamRef, pe.tx.Tenant()), seqRng, timeRng, opts, func(values []types.Value, size int) (access.PageAction, error) {
			return fn(codec.Row{Values: values}, size)
		})
		return scanPageEnd(res), err
	}
	return pe.runKeyOrderPage(pp, scan, tokOpt, page, env, out)
}

func (pe *pageExecutor) scheduledKeyOrderPage(pp *plan.PagePlan, rng access.StreamRange, tokOpt opt.Val[decodedPageToken], page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	sp := pp.Stream
	opts := access.StreamPageOptions{ScanLimit: page.ScanLimit}
	if tok, hasTok := tokOpt.Get(); hasTok {
		opts.Boundary = opt.Some(access.StreamBoundary{Seq: ids.StreamSeq(tok.values[sp.SeqKey].AsUint64()), At: ids.EpochMicros(tok.values[sp.VisibleKey].AsTimestamp().Micros()), Inclusive: tok.inclusive})
	}
	scan := func(reverse bool, fn func(row codec.Row, size int) (access.PageAction, error)) (pageEnd, error) {
		opts.Reverse = reverse
		res, err := access.ScanScheduledPage(pe.tx.eventSource(), sp.Scan, pe.acct, streamInTenant(sp.Scan.Stream.StreamRef, pe.tx.Tenant()), rng, opts, func(values []types.Value, size int) (access.PageAction, error) {
			return fn(codec.Row{Values: values}, size)
		})
		return scanPageEnd(res), err
	}
	return pe.runKeyOrderPage(pp, scan, tokOpt, page, env, out)
}

func emptyPageTokens(tokOpt opt.Val[decodedPageToken], fp [sha256.Size]byte) PageTokens {
	tok, hasTok := tokOpt.Get()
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
		if slot, ok := k.DirectSlot.Get(); ok {
			b.ColValues[slot] = tok.values[i]
			b.HasCol[slot] = true
		} else if lp, ok := k.DirectLinkLocalPos.Get(); ok {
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
	switch k.Kind() {
	case catalog.PrimaryKeyKind:
		ids = def.PrimaryKey.Columns
	case catalog.UniqueKeyKind:
		cid, _ := k.Unique()
		for _, u := range def.Uniques {
			if u.ID == cid {
				ids = u.Columns
				break
			}
		}
	case catalog.IndexKeyKind:
	}
	out := make([]int, len(ids))
	for i, id := range ids {
		pos, _ := def.ColumnIndex(id)
		out[i] = int(pos)
	}
	return out
}

// runKeyOrderPage runs the page of pp through scan, in the order of its
// keys, or in the reverse order, as the order of the page and the
// direction of tok say.
func (pe *pageExecutor) runKeyOrderPage(pp *plan.PagePlan, scan pageScan, tokOpt opt.Val[decodedPageToken], page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	tok, hasTok := tokOpt.Get()
	reverse := (pp.KeyOrder == plan.ReverseKeyOrder) != (hasTok && tok.isPrev)
	return pe.drivePage(pp, func(fn pageRowFunc) (pageEnd, error) {
		return scan(reverse, fn)
	}, tokOpt, page, env, out)
}

// pageRowFunc takes one row of a page, of the size size in bytes, and says
// how the read goes on.
type pageRowFunc = func(row codec.Row, size int) (access.PageAction, error)

// pageEnd is how the read of a page ended: more is true when rows follow
// the page, and cutOff when the read stopped past ScanLimit. Then the next
// page resumes after lastRow, the values of the last row that the read
// passed, or, when it is nil and lastOrderValue is set, after that value
// of the first ORDER BY column.
type pageEnd struct {
	more, cutOff   bool
	lastRow        []types.Value
	lastOrderValue opt.Val[types.Value]
	scannedBytes   int64
}

// scanPageEnd returns the pageEnd of a key-ordered scan that ended with res.
func scanPageEnd(res access.PageScanResult) pageEnd {
	return pageEnd{more: res.HasMore, cutOff: res.CutOff, lastRow: res.LastScannedRow, scannedBytes: res.ScannedBytes}
}

// bitmapPageEnd returns the pageEnd of a read of bitmap indexes that ended
// with res.
func bitmapPageEnd(res access.BitmapPageResult) pageEnd {
	return pageEnd{
		more:           res.HasMore,
		cutOff:         res.CutOff,
		lastRow:        res.LastScannedRow,
		lastOrderValue: res.LastScannedOrderValue,
		scannedBytes:   res.ScannedBytes,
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
func (pe *pageExecutor) drivePage(pp *plan.PagePlan, read func(fn pageRowFunc) (pageEnd, error), tokOpt opt.Val[decodedPageToken], page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	tok, hasTok := tokOpt.Get()
	isPrev := hasTok && tok.isPrev
	batching := needsItemsBatch(pp.Items, pp.StoredItem)
	var scope *account.Statement
	if batching || isPrev {
		scope = pe.acct.Scope()
		defer scope.Release()
	}
	var (
		count             uint64
		nearest, furthest []types.Value
		rows, orderVals   [][]types.Value
		sizes             []int
	)
	end, err := read(func(row codec.Row, size int) (access.PageAction, error) {
		ok, err := holds(pp.Where, row.Values, env)
		if err != nil {
			return access.PageStop, err
		}
		if !ok {
			return access.PageContinue, nil
		}
		vals, err := pe.heldPageOrderKey(pp, row.Values, env)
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
				// The scan counts the row. This call takes a seat again
				// after a yield of out, before the scan reads on.
				if err := pe.acct.PassRows(0, 0); err != nil {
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
	pe.acct.RecordPageScannedBytes(uint64(max(end.scannedBytes, 0)))
	if err != nil {
		return 0, PageTokens{}, err
	}
	if isPrev {
		slices.Reverse(rows)
		slices.Reverse(orderVals)
		slices.Reverse(sizes)
	}
	if batching && len(rows) > 0 {
		if err := pe.emitPageBatch(pp, rows, orderVals, sizes, scope, env, out); err != nil {
			return 0, PageTokens{}, err
		}
	} else {
		for i, proj := range rows {
			scope.ReleaseBytes(sizes[i])
			if err := out.Row(proj); err != nil {
				return 0, PageTokens{}, err
			}
			if err := pe.acct.Pass(0); err != nil {
				return 0, PageTokens{}, err
			}
		}
	}
	tokens, err := pageTokens(pp, isPrev, tokOpt, page, env, count, nearest, furthest, end)
	if err != nil {
		return 0, PageTokens{}, err
	}
	return count, tokens, nil
}

// emitPageBatch projects finalized returned page rows through projectBatch,
// releasing each row's held bytes from scope before passing it to out.
func (pe *pageExecutor) emitPageBatch(pp *plan.PagePlan, rows, orderVals [][]types.Value, sizes []int, scope *account.Statement, env *bind.Env, out Rows) error {
	_, err := pe.paths.projectBatch(rows, nil, orderVals, pp.Items, pp.Correlated, pp.StoredItem, env, func(i int, vals []types.Value, _ int) (bool, error) {
		scope.ReleaseBytes(sizes[i])
		sizes[i] = 0
		return true, out.Row(vals)
	})
	return err
}

// pageOrderKey returns the values of the ORDER BY items of pp on the row
// row: the place of the row in the order of the page, which a page token
// holds.
func pageOrderKey(pp *plan.PagePlan, row []types.Value, env *bind.Env) ([]types.Value, error) {
	vals := make([]types.Value, len(pp.Order))
	for i, k := range pp.Order {
		v, err := k.Expr.Eval(row, env)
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
func (pe *pageExecutor) heldPageOrderKey(pp *plan.PagePlan, row []types.Value, env *bind.Env) ([]types.Value, error) {
	vals, err := pageOrderKey(pp, row, env)
	if err != nil {
		return nil, err
	}
	if err := pe.acct.RecordPageOrderKey(account.ValuesMemorySize(vals)); err != nil {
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
func pageTokens(pp *plan.PagePlan, isPrev bool, tokOpt opt.Val[decodedPageToken], page PageRequest, env *bind.Env, count uint64, nearest, furthest []types.Value, end pageEnd) (PageTokens, error) {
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
		case end.lastOrderValue.IsSome():
			v, _ := end.lastOrderValue.Get()
			ahead = encodeSkipPageToken(isPrev, false, fp, v)
		}
	}
	switch {
	case !tokOpt.IsSome():
	case count > 0:
		back = encodePageToken(!isPrev, false, fp, nearest)
	case isPrev:
		back = emptyPageTokens(tokOpt, fp).Next
	default:
		back = emptyPageTokens(tokOpt, fp).Prev
	}
	if isPrev {
		return PageTokens{Next: back, Prev: ahead}, nil
	}
	return PageTokens{Next: ahead, Prev: back}, nil
}

// runHeapPage executes non-key-ordered pagination using a bounded pageHeap of
// at most page_size + 1 rows, freeing evicted rows via ReleaseBytes so
// statement_memory remains O(page_size). It passes the rows of the page to
// out in the order of ORDER BY in either direction, sharing batched projection
// with drivePage, and gives the tokens as drivePage does.
func (pe *pageExecutor) runHeapPage(pp *plan.PagePlan, scan func(scanAcct *account.Statement, fn func(row codec.Row, size int) (bool, error)) error, tokOpt opt.Val[decodedPageToken], page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	baseAcct := pe.acct.Scope()
	defer func() {
		pe.acct.RecordPageScannedBytes(baseAcct.ScopeScannedBytes())
		baseAcct.Release()
	}()
	tok, hasTok := tokOpt.Get()
	isPrev := hasTok && tok.isPrev
	maxHeap := int64(page.Size) + 1

	heapScope := pe.acct.Scope()
	defer heapScope.Release()

	bounded := newPageHeap[struct{}](pp.Order, maxHeap, isPrev)

	err := scan(baseAcct, func(row codec.Row, size int) (bool, error) {
		keys, err := pe.heldPageOrderKey(pp, row.Values, env)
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
		err = bounded.offer(struct{}{}, row.Values, keys, heldSize, func(evicted opt.Val[int]) error {
			oldSize, replace := evicted.Get()
			if !replace {
				return heapScope.Hold(heldSize)
			}
			heapScope.ReleaseBytes(oldSize)
			if err := heapScope.Hold(heldSize); err != nil {
				_ = heapScope.Hold(oldSize)
				return err
			}
			return nil
		})
		if err != nil {
			return false, err
		}
		return true, nil
	})
	if err != nil {
		return 0, PageTokens{}, err
	}

	hasMore := int64(bounded.len()) > int64(page.Size)
	if hasMore {
		if worst, ok := bounded.pop(); ok {
			heapScope.ReleaseBytes(worst.size)
		}
	}
	taken := bounded.take()
	h := make([]held, len(taken))
	for i, item := range taken {
		h[i] = item.held
	}

	if len(h) > 1 {
		tmp := make([]held, len(h))
		if err := sortStable(pe.acct, h, tmp, func(a, b held) int {
			return compareTuple(a.keys, b.keys, pp.Order)
		}); err != nil {
			return 0, PageTokens{}, err
		}
	}

	batching := needsItemsBatch(pp.Items, pp.StoredItem) && len(h) > 0
	if batching {
		rawRows := make([][]types.Value, len(h))
		rawKeys := make([][]types.Value, len(h))
		sizes := make([]int, len(h))
		for i, item := range h {
			rawRows[i] = item.row
			rawKeys[i] = item.keys
			sizes[i] = item.size
		}
		if err := pe.emitPageBatch(pp, rawRows, rawKeys, sizes, heapScope, env, out); err != nil {
			return 0, PageTokens{}, err
		}
	} else {
		for _, item := range h {
			proj, err := projectPageRow(pp, item.row, item.keys, env)
			if err != nil {
				return 0, PageTokens{}, err
			}
			heapScope.ReleaseBytes(item.size)
			if err := out.Row(proj); err != nil {
				return 0, PageTokens{}, err
			}
			if err := pe.acct.Pass(0); err != nil {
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
	tokens, err := pageTokens(pp, isPrev, tokOpt, page, env, uint64(len(h)), nearest, furthest, pageEnd{more: hasMore})
	if err != nil {
		return 0, PageTokens{}, err
	}
	return uint64(len(h)), tokens, nil
}

// orderKeysMemorySize returns the in-memory size of the evaluated ORDER BY
// keys held by a heap entry: ValueSlotBytes for column references and full
// ValueMemorySize for computed expressions.
func orderKeysMemorySize(order []plan.OrderKey, keys []types.Value) int {
	n := 0
	for i, k := range order {
		if !k.DirectSlot.IsSome() {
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
