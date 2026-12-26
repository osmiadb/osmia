package access

import (
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/trackedbm"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// BitmapPageBoundary describes the resume position for key-order
// ScanBitmapPage on ORDER BY <col>, <then...>, <pk...>.
type BitmapPageBoundary struct {
	// OrderValue is the boundary value of <col> (may be NULL).
	OrderValue types.Value
	// ThenValues holds the boundary values of the ORDER BY columns after
	// <col>, in the order of ThenBy. Ignored when SkipOrderValue is true.
	ThenValues []types.Value
	// PKValues holds the boundary primary key values in primary key order.
	// Ignored when SkipOrderValue is true.
	PKValues []types.Value
	// Inclusive includes the exact boundary row when true.
	Inclusive bool
	// SkipOrderValue puts the boundary at an edge of the entire OrderValue
	// group: past the group when Inclusive is false (used to resume past a
	// value group whose rows were all excluded by WHERE before a scan
	// cutoff), and before it when Inclusive is true, so that the scan gives
	// the whole group (used to read back from a page that resumed past the
	// group).
	SkipOrderValue bool
}

// NullOrderMode selects whether an index-ordered page scan walks both NULL
// and non-NULL entries, NULL entries only, or non-NULL entries only. The zero
// value is invalid and rejected by buildOrderPagePhases.
type NullOrderMode uint8

const (
	// NullOrderAll walks both NULL and non-NULL entries.
	NullOrderAll NullOrderMode = iota + 1
	// NullOrderOnly restricts the 0x00 walk to NULL entries only.
	NullOrderOnly
	// NullOrderExclude excludes NULL entries from the 0x00 walk.
	NullOrderExclude
)

// Narrow combines m with constraint. ok is false only when m and constraint
// are disjoint (NullOrderOnly and NullOrderExclude). If either mode is
// invalid, Narrow returns that invalid mode with ok = true so validate rejects
// it instead of silently treating it as an empty result.
func (m NullOrderMode) Narrow(constraint NullOrderMode) (next NullOrderMode, ok bool) {
	switch m {
	case NullOrderAll:
		return constraint, true
	case NullOrderOnly:
		switch constraint {
		case NullOrderAll, NullOrderOnly:
			return NullOrderOnly, true
		case NullOrderExclude:
			return NullOrderOnly, false
		default:
			return constraint, true
		}
	case NullOrderExclude:
		switch constraint {
		case NullOrderAll, NullOrderExclude:
			return NullOrderExclude, true
		case NullOrderOnly:
			return NullOrderExclude, false
		default:
			return constraint, true
		}
	default:
		return m, true
	}
}

// OrderPageOptions holds the pagination options shared by ScanBitmapPage and
// ScanCrossLinkPage.
//
// # Invariants
//   - NullOrder must be NullOrderAll, NullOrderOnly, or NullOrderExclude; the
//     zero value is rejected.
//   - ScanLimit's zero value applies the default per-page cutoff.
//   - When Want is Some(n), n must be positive.
//   - When Residual is true, Want does not cap candidate selection because
//     post-scan residual filter evaluation can discard emitted rows.
//
//exhaustruct:enforce
type OrderPageOptions struct {
	// OrderIndexID is the single-column scalar/REF bitmap index ID for <col>.
	OrderIndexID ids.IndexID
	// Desc is true for ORDER BY <col> DESC.
	Desc bool
	// NullsFirst is true for ORDER BY <col> ... NULLS FIRST.
	NullsFirst bool
	// PKDesc is true when the completed <pk...> tie-break is descending.
	PKDesc bool
	// Reverse walks in the opposite of the query's ORDER BY direction
	// (servicing prev_page_token).
	Reverse bool
	// Boundary narrows the walk to entries past (or at, when Inclusive) the
	// boundary. Nil starts from the beginning (or end, when Reverse).
	Boundary *BitmapPageBoundary
	// OrderLower and OrderUpper optionally clip the non-NULL 0x00 range of
	// OrderIndexID (excluding NULL when non-empty) so single-column WHERE
	// bounds on the ORDER BY column stay page-scoped for OCC.
	OrderLower, OrderUpper []scanplan.Bound[types.Value]
	// NullOrder selects whether the 0x00 walk includes NULL entries, non-NULL
	// entries, or both.
	NullOrder NullOrderMode
	// Where optionally filters rows by a 3-valued bitmap predicate.
	Where BitmapPredicate
	// LazyLinks optionally filters rows with adaptive cross-link predicates.
	LazyLinks []AdaptiveLinkPred
	// Need selects which columns to decode from table_row KV entries.
	Need codec.Need
	// OrderSource attributes 0x00 range reads on OrderIndexID for OCC.
	OrderSource catalog.ReadSource
	// RowSource attributes row_id_map, table_row, and 0x01 reads for OCC.
	RowSource catalog.ReadSource
	// ScanLimit selects the per-page scanned-byte cutoff policy. Its zero
	// value applies PageScanMaxBytes (or the test-only small cutoff).
	ScanLimit PageScanLimit
	// Want is the most rows that the caller takes from the scan, counting
	// the row after a page that tells it the page has more, or None when it
	// takes every row. For ScanBitmapPage it bounds topK, sparse, and walked
	// selection. For ScanCrossLinkPage it bounds the top-K tie heap in
	// collectBitmapTies and collectPKPrefixTies, disabled when Residual is
	// true or LazyLinks is non-empty.
	Want opt.Val[uint64]
	// Residual is true when the caller drops some of the rows that the scan
	// gives it, so Want does not bound candidate selection (disabled in
	// ScanCrossLinkPage; ScanBitmapPage uses growing rounds in topK).
	Residual bool
	// Columnar, when it is not nil, serves sealed candidate metadata from the
	// columnar projection of the table.
	Columnar source.ColumnarSource
}

// validate checks NullOrder and Want invariants and returns the resolved
// scanned-byte cutoff.
func (o OrderPageOptions) validate() (opt.Val[int64], error) {
	switch o.NullOrder {
	case NullOrderAll, NullOrderOnly, NullOrderExclude:
	default:
		return opt.None[int64](), fmt.Errorf("invalid null order mode %d", o.NullOrder)
	}
	if w, ok := o.Want.Get(); ok && w == 0 {
		return opt.None[int64](), fmt.Errorf("page scan want must be positive when set")
	}
	return o.ScanLimit.resolve(), nil
}

// BitmapPageOptions configures ScanBitmapPage.
//
//exhaustruct:enforce
type BitmapPageOptions struct {
	OrderPageOptions
	// ThenBy holds the scalar bitmap indexes of the ORDER BY columns after
	// <col>, which order the rows of one value of <col> before the primary
	// key does.
	ThenBy []scanplan.OrderCol[catalog.ReadSource]
	// ExtraNullWhere optionally identifies additional row IDs that belong to
	// the NULL group (used for nullable composite PK-shortcut ORDER BY such as
	// ORDER BY s.milestone.project_id where milestone_no IS NULL short-circuits
	// the expression to NULL). It takes no ThenBy.
	ExtraNullWhere BitmapPredicate
	// Columns holds the positions of the columns that the caller reads, or is
	// nil for every column, as BitmapScanOptions.Columns says. When the keys
	// hold each of them, none is a column of the primary key, ThenBy is
	// empty, and Boundary is nil, the scan gives the rows of one value of
	// <col> in the order of their row IDs instead of their primary keys, and
	// reads no row_id_map. So a caller that pages gives no Columns.
	Columns []int
}

// BitmapPageResult reports the outcome of ScanBitmapPage.
type BitmapPageResult struct {
	// HasMore is true when 1-entry lookahead found another matching entry or
	// the scan-byte cutoff stopped before exhausting the index.
	HasMore bool
	// CutOff is true when ScanLimit stopped the scan.
	CutOff bool
	// LastScannedRow holds the decoded row values of the last row processed
	// before a cutoff, with the values of the ORDER BY columns and of the
	// primary key at which the next page resumes (nil if cutoff happened
	// after non-matching index chunks alone).
	LastScannedRow []types.Value
	// LastScannedOrderValue holds the <col> value of the last processed value
	// group before a cutoff, when present.
	LastScannedOrderValue opt.Val[types.Value]
	// ScannedBytes is the total bytes counted toward ScanLimit (WHERE bitmap
	// bytes + walked <col> 0x00 and row_id_map bytes + fetched table_row bytes).
	ScannedBytes int64
}

type bitmapPagePhase struct {
	span    keyspace.Span
	reverse bool
	isNull  bool
}

// ScanBitmapPage performs key-ordered pagination over scalar or REF bitmap
// indexes (<col>, <then...>, <pk...>), as orderScan says. It stops cleanly
// when accumulated scanned bytes would exceed PageScanMaxBytes (64 MiB,
// processing at least one entry first), supports 1-entry PageLookahead
// without fetching table_row, and records page-scoped OCC read spans. When
// the keys of the scan hold every column of opts.Columns, it gives each row
// from them without fetching table_row, and counts the bytes of those keys
// alone.
func ScanBitmapPage(tx source.ScanSource, acct *account.Statement, t codec.Table, opts BitmapPageOptions, fn func(row codec.Row, size int) (PageAction, error)) (BitmapPageResult, error) {
	return scanBitmapPage(tx, acct, t, opts, pageRowSink{row: fn})
}

func scanBitmapPage(tx source.ScanSource, acct *account.Statement, t codec.Table, opts BitmapPageOptions, out pageRowSink) (BitmapPageResult, error) {
	if t.EveryTenant() {
		return BitmapPageResult{}, fmt.Errorf("bitmap page scan on table %d: tenanted table requires a tenant ID", t.Def.ID)
	}
	adaptScope := acct.Scope()
	defer adaptScope.Release()

	var (
		whereBM    *trackedbm.Bitmap
		lazyProbes []*lazyLinkProbe
		extraBytes int64
	)
	if opts.Where != nil || len(opts.LazyLinks) > 0 {
		st, err := prepareAdaptiveLinks(tx, acct, adaptScope, t, opts.Where, opts.LazyLinks, &extraBytes)
		if err != nil {
			acct.AddScanBytes(uint64(extraBytes))
			return BitmapPageResult{ScannedBytes: extraBytes}, err
		}
		defer st.release()
		if st.empty {
			acct.AddScanBytes(uint64(extraBytes))
			return BitmapPageResult{ScannedBytes: extraBytes}, nil
		}
		if st.localBM != nil {
			whereBM = st.localBM
		}
		lazyProbes = st.probes
	}
	return scanBitmapPageWithProbes(tx, acct, t, opts, whereBM, lazyProbes, extraBytes, out)
}

func scanBitmapPageWithProbes(tx source.ScanSource, acct *account.Statement, t codec.Table, opts BitmapPageOptions, whereBM *trackedbm.Bitmap, lazyProbes []*lazyLinkProbe, initialScannedBytes int64, out pageRowSink) (BitmapPageResult, error) {
	s, err := newOrderScan(tx, acct, t, opts, whereBM, lazyProbes, initialScannedBytes, out)
	if err != nil {
		acct.AddScanBytes(uint64(initialScannedBytes))
		return BitmapPageResult{ScannedBytes: initialScannedBytes}, err
	}
	defer func() {
		acct.AddScanBytes(uint64(s.res.ScannedBytes))
	}()
	defer s.release()
	if err := s.run(); err != nil && !errors.Is(err, errPageStop) {
		return s.res, err
	}
	if err := s.finish(); err != nil {
		return s.res, err
	}
	return s.res, nil
}

// forward walks the 0x00 entries of <col> through GroupOrderWalker.
func (s *orderScan) forward() error {
	return s.GroupOrderWalker.run(s)
}

func (s *orderScan) beginGroup(h *groupHeader) *orderGroup {
	return &orderGroup{groupHeader: h, bm: bitmap.NewRoaring()}
}

func (s *orderScan) addChunk(g *orderGroup, h *groupHeader, _ []byte, val []byte, chunkID ids.ChunkID) error {
	s.probed++
	if err := h.scope.Hold(len(val)); err != nil {
		return err
	}
	return s.addChunkToGroup(g, chunkID, val)
}

func (s *orderScan) onGroupBoundary(pw *phaseWalk, _ []byte) error {
	return s.pivot(pw)
}

func (s *orderScan) lookaheadPolicy() groupLookahead {
	return chunkLookahead{
		onChunk:         s.lookaheadChunk,
		onSyntheticNull: s.lookaheadSyntheticNull,
	}
}

func (s *orderScan) hasSyntheticNull() bool {
	return s.extraNullBM != nil
}

// lookaheadChunk reports through errPageStop whether a single 0x00 chunk
// holds at least one matching row (respecting whereBM, extraNullBM,
// lazyProbes, and the boundary) without fetching table_row.
func (s *orderScan) lookaheadChunk(pw *phaseWalk, key, val, encVal []byte, chunkID ids.ChunkID) error {
	s.probed++
	ch, err := bitmap.DecodeChunk(val)
	if err != nil {
		return err
	}
	g := bitmap.NewRoaring()
	ch.ForEach(func(off uint16) bool {
		rid := tablekey.BitmapRowID(chunkID, off)
		if s.whereBM != nil && !s.whereBM.Contains(uint64(rid)) {
			return true
		}
		if !pw.phase.isNull && s.extraNullBM != nil && s.extraNullBM.Contains(uint64(rid)) {
			return true
		}
		g.Add(uint64(rid))
		return true
	})
	if err := s.walk(g); err != nil {
		return err
	}
	found, err := s.anyMatch(g, encVal)
	if err != nil || !found {
		return err
	}
	s.res.HasMore = true
	pw.cs.Touch(key)
	return errPageStop
}

// lookaheadSyntheticNull reports through errPageStop whether a row of
// extraNullBM, which the NULL phase holds without a 0x00 entry, matches.
func (s *orderScan) lookaheadSyntheticNull() error {
	g := bitmap.NewRoaring()
	s.extraNullBM.ForEach(func(rid uint64) bool {
		if s.whereBM == nil || s.whereBM.Contains(rid) {
			g.Add(rid)
		}
		return true
	})
	found, err := s.anyMatch(g, codec.BitmapNullEncoded())
	if err != nil || !found {
		return err
	}
	s.res.HasMore = true
	return errPageStop
}

func (s *orderScan) processGroup(g *orderGroup, _ *groupHeader) error {
	return s.process(g)
}

func (s *orderScan) handlePivot() error {
	if s.rest != nil {
		return s.topK(s.rest, nil)
	}
	return nil
}

// anyMatch reports whether a row of g, the rows of the value encVal of
// <col>, is past the boundary and passes the lazy probes. It records no
// read: the 0x00 entries of the value hold the rows of g.
func (s *orderScan) anyMatch(g *bitmap.RoaringBitmap, encVal []byte) (bool, error) {
	if g.IsEmpty() {
		return false, nil
	}
	if s.isBoundary(encVal) && len(s.cols) > 1 {
		// The rows of the boundary value of <col> resolve the other ORDER
		// BY columns, as a page does, one candidate at a time.
		grp := &orderGroup{groupHeader: &groupHeader{encVal: encVal}}
		if err := s.recordThen(g); err != nil {
			return false, err
		}
		var after *topEntry
		for {
			sel, err := s.selectTop(g, grp, 1, after)
			if err != nil {
				return false, err
			}
			if len(sel.out) == 0 {
				sel.release()
				return false, nil
			}
			e := sel.out[0]
			sel.release()
			ok, err := s.probesPass(e.rid, nil)
			if err != nil || ok {
				return ok, err
			}
			after = &e
		}
	}
	needPK := s.isBoundary(encVal)
	var found bool
	var loopErr error
	g.ForEach(func(raw uint64) bool {
		rid := ids.RowID(raw)
		if needPK {
			_, pk, err := s.lookupPK(rid)
			if err != nil {
				loopErr = err
				return false
			}
			if !s.pkPasses(pk) {
				return true
			}
		}
		ok, err := s.probesPass(rid, nil)
		if err != nil {
			loopErr = err
			return false
		}
		found = ok
		return !ok
	})
	return found, loopErr
}

func orderPhaseOptsFromOrder(opts OrderPageOptions) orderPhaseOptions {
	var b opt.Val[orderBoundary]
	if opts.Boundary != nil {
		b = opt.Some(orderBoundary{
			orderValue:     opts.Boundary.OrderValue,
			inclusive:      opts.Boundary.Inclusive,
			skipOrderValue: opts.Boundary.SkipOrderValue,
		})
	}
	return orderPhaseOptions{
		orderLower: opts.OrderLower,
		orderUpper: opts.OrderUpper,
		nullOrder:  opts.NullOrder,
		boundary:   b,
	}
}
