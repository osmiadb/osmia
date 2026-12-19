package access

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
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

// PageScanNoLimit disables the per-page scanned-byte cutoff in ScanBitmapPage
// (used for non-paginated ORDER BY scans over single-column bitmap indexes).
const PageScanNoLimit int64 = -1

// BitmapPageOptions configures ScanBitmapPage.
type BitmapPageOptions struct {
	// OrderIndexID is the single-column scalar/REF bitmap index ID for <col>.
	OrderIndexID uint32
	// Desc is true for ORDER BY <col> DESC.
	Desc bool
	// NullsFirst is true for ORDER BY <col> ... NULLS FIRST.
	NullsFirst bool
	// ThenBy holds the scalar bitmap indexes of the ORDER BY columns after
	// <col>, which order the rows of one value of <col> before the primary
	// key does.
	ThenBy []scanplan.OrderCol[catalog.ReadSource]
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
	// OrderNullOnly restricts the 0x00 walk to NULL entries only.
	OrderNullOnly bool
	// OrderExcludeNull excludes NULL entries from the 0x00 walk.
	OrderExcludeNull bool
	// Where optionally filters rows by a 3-valued bitmap predicate.
	Where BitmapPredicate
	// LazyLinks optionally filters rows with adaptive cross-link predicates.
	LazyLinks []AdaptiveLinkPred
	// ExtraNullWhere optionally identifies additional row IDs that belong to
	// the NULL group (used for nullable composite PK-shortcut ORDER BY such as
	// ORDER BY s.milestone.project_id where milestone_no IS NULL short-circuits
	// the expression to NULL). It takes no ThenBy.
	ExtraNullWhere BitmapPredicate
	// OrderSource attributes 0x00 range reads on OrderIndexID for OCC.
	OrderSource catalog.ReadSource
	// RowSource attributes row_id_map, table_row, and 0x01 reads for OCC.
	RowSource catalog.ReadSource
	// ScanLimit overrides PageScanMaxBytes when positive; PageScanNoLimit
	// disables the scanned-byte cutoff.
	ScanLimit int64
	// Columns holds the positions of the columns that the caller reads, or is
	// nil for every column, as BitmapScanOptions.Columns says. When the keys
	// hold each of them, none is a column of the primary key, ThenBy is
	// empty, and Boundary is nil, the scan gives the rows of one value of
	// <col> in the order of their row IDs instead of their primary keys, and
	// reads no row_id_map. So a caller that pages gives no Columns.
	Columns []int
	// Want is the most rows that the caller takes from the scan, counting
	// the row after a page that tells it the page has more, or 0 when it
	// takes every row.
	Want uint64
	// Residual is true when the caller drops some of the rows that the scan
	// gives it, so Want does not bound the rows that the scan reads.
	Residual bool
	// Columnar, when it is not nil, gives the values of the ORDER BY columns
	// of the sealed candidates from the columnar projection of the table.
	Columnar txn.Columnar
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
	// group before a cutoff (valid when HasLastOrderValue is true).
	LastScannedOrderValue types.Value
	HasLastOrderValue     bool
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
func ScanBitmapPage(tx Reader, acct *account.Statement, t Table, opts BitmapPageOptions, fn func(row Row, size int) (PageAction, error)) (BitmapPageResult, error) {
	adaptScope := acct.Scope()
	defer adaptScope.Release()

	var (
		whereBM    *bitmap.RoaringBitmap
		lazyProbes []*lazyLinkProbe
		extraBytes int64
	)
	if opts.Where != nil || len(opts.LazyLinks) > 0 {
		st, err := prepareAdaptiveLinks(tx, acct, adaptScope, t, opts.Where, opts.LazyLinks)
		if err != nil {
			return BitmapPageResult{}, err
		}
		defer st.release()
		extraBytes += st.scannedBytes
		if st.empty {
			return BitmapPageResult{ScannedBytes: extraBytes}, nil
		}
		if st.localBM != nil {
			whereBM = st.localBM.bm
		}
		lazyProbes = st.probes
	}
	return scanBitmapPageWithProbes(tx, acct, t, opts, whereBM, lazyProbes, extraBytes, fn)
}

func scanBitmapPageWithProbes(tx Reader, acct *account.Statement, t Table, opts BitmapPageOptions, whereBM *bitmap.RoaringBitmap, lazyProbes []*lazyLinkProbe, initialScannedBytes int64, fn func(row Row, size int) (PageAction, error)) (BitmapPageResult, error) {
	if t.EveryTenant() {
		return BitmapPageResult{}, fmt.Errorf("bitmap page scan on table %d: tenanted table requires a tenant ID", t.Def.ID)
	}
	s, err := newOrderScan(tx, acct, t, opts, whereBM, lazyProbes, initialScannedBytes, fn)
	if err != nil {
		return BitmapPageResult{}, err
	}
	defer s.release()
	if err := s.run(); err != nil && !errors.Is(err, errPageStop) {
		return BitmapPageResult{}, err
	}
	if err := s.finish(); err != nil {
		return BitmapPageResult{}, err
	}
	return s.res, nil
}

// phaseWalk is the walk of one phase of the 0x00 entries of <col>, with the
// page-scoped bounds of the span that it records.
type phaseWalk struct {
	phase          bitmapPagePhase
	occUpper       []byte // forward stop bound (exclusive)
	occLower       []byte // reverse stop bound (inclusive)
	lastTouchedKey []byte
	// lastEnc is the encoded value of <col> of the last entry that the walk
	// read.
	lastEnc []byte
}

// forward walks the 0x00 entries of <col> phase by phase, and passes the rows
// of each value of <col> as process says.
func (s *orderScan) forward() error {
	for _, phase := range s.phases {
		stopped, err := s.walkPhase(phase)
		if err != nil {
			return err
		}
		if s.rest != nil {
			return s.topK(s.rest, nil)
		}
		if stopped {
			return errPageStop
		}
	}
	return nil
}

// walkPhase walks the entries of one phase, and records the span that it
// read. stopped is true when the scan stopped in the phase.
func (s *orderScan) walkPhase(phase bitmapPagePhase) (stopped bool, err error) {
	w := &phaseWalk{phase: phase}
	var cur *orderGroup
	release := func() {
		if cur != nil {
			cur.scope.Release()
			cur = nil
		}
	}
	defer release()
	visit := func(key, val []byte) error {
		encVal, orderVal, chunkID, err := s.parseChunkKey(key)
		if err != nil {
			return err
		}
		if cur != nil && !bytes.Equal(cur.encVal, encVal) {
			g := cur
			cur = nil
			if err := s.process(g); err != nil {
				return err
			}
		}
		if w.lastEnc != nil && !bytes.Equal(w.lastEnc, encVal) {
			if err := s.pivot(w); err != nil {
				return err
			}
		}
		w.lastEnc = encVal
		s.probed++
		if s.mode == PageLookahead {
			return s.lookaheadChunk(w, key, val, encVal, chunkID)
		}
		if cur == nil {
			cur = &orderGroup{w: w, s: s, encVal: encVal, orderVal: orderVal, isNull: phase.isNull, bm: bitmap.NewRoaring(), scope: s.acct.Scope()}
		}
		if err := cur.scope.Hold(len(val)); err != nil {
			return err
		}
		if err := cur.addChunk(chunkID, val); err != nil {
			return err
		}
		cur.bytes += int64(len(key) + len(val))
		return nil
	}
	if phase.reverse {
		err = s.tx.LookupRangeReverse(phase.span.Start, phase.span.End, visit)
	} else {
		err = s.tx.LookupRange(phase.span.Start, phase.span.End, visit)
	}
	switch {
	case errors.Is(err, errPageStop), errors.Is(err, errPivot):
		stopped = true
	case err != nil:
		return false, err
	}
	if s.rest != nil {
		return true, s.recordPhase(w, true)
	}
	if !stopped && phase.isNull && cur == nil && s.extraNullBM != nil {
		if s.mode == PageLookahead {
			if err := s.lookaheadExtraNull(); err != nil && !errors.Is(err, errPageStop) {
				return false, err
			} else if err != nil {
				stopped = true
			}
		} else {
			cur = &orderGroup{w: w, s: s, encVal: bitmapNullEncoded, orderVal: types.Null(), isNull: true, bm: bitmap.NewRoaring(), scope: s.acct.Scope()}
		}
	}
	if !stopped && cur != nil {
		g := cur
		cur = nil
		if err := s.process(g); err != nil {
			if !errors.Is(err, errPageStop) {
				return false, err
			}
			stopped = true
		}
	}
	return stopped, s.recordPhase(w, stopped)
}

// recordPhase records the span of the phase of w that the walk read: the
// whole span, or, when the walk stopped, the part of it up to the last value
// that the walk used.
func (s *orderScan) recordPhase(w *phaseWalk, stopped bool) error {
	if !stopped {
		return s.tx.RecordReadRange(s.opts.OrderSource, w.phase.span.Start, w.phase.span.End)
	}
	if lower, upper, ok := w.stoppedSpan(); ok {
		return s.tx.RecordReadRange(s.opts.OrderSource, lower, upper)
	}
	return nil
}

// stoppedSpan returns the part of the span of the phase of w that a walk
// that stopped records: the part up to the last value that the walk used.
// ok is false when the walk records no part.
func (w *phaseWalk) stoppedSpan() (lower, upper []byte, ok bool) {
	phase := w.phase
	if !phase.reverse {
		end := w.occUpper
		if w.lastTouchedKey != nil {
			after := keyAfter(w.lastTouchedKey)
			if end == nil || bytes.Compare(after, end) > 0 {
				end = after
			}
		}
		if end == nil {
			return nil, nil, false
		}
		if phase.span.End != nil && bytes.Compare(end, phase.span.End) > 0 {
			end = phase.span.End
		}
		if bytes.Compare(phase.span.Start, end) < 0 {
			return phase.span.Start, end, true
		}
		return nil, nil, false
	}
	start := w.occLower
	if w.lastTouchedKey != nil && (start == nil || bytes.Compare(w.lastTouchedKey, start) < 0) {
		start = w.lastTouchedKey
	}
	if start == nil {
		return nil, nil, false
	}
	if bytes.Compare(start, phase.span.Start) < 0 {
		start = phase.span.Start
	}
	if bytes.Compare(start, phase.span.End) < 0 {
		return start, phase.span.End, true
	}
	return nil, nil, false
}

// mark extends the span of the phase of w that the walk records to the value
// encVal of <col>.
func (w *phaseWalk) mark(s *orderScan, encVal []byte) error {
	gSpan, err := tablekey.BitmapForwardValueEncodedSpan(ids.ObjectID(s.tableID), s.cols[0].spec.id, s.kt, encVal)
	if err != nil {
		return err
	}
	if !w.phase.reverse {
		if w.occUpper == nil || bytes.Compare(gSpan.End, w.occUpper) > 0 {
			w.occUpper = gSpan.End
		}
	} else if w.occLower == nil || bytes.Compare(gSpan.Start, w.occLower) < 0 {
		w.occLower = gSpan.Start
	}
	return nil
}

// lookaheadChunk reports through errPageStop whether a single 0x00 chunk
// holds at least one matching row (respecting whereBM, extraNullBM,
// lazyProbes, and the boundary) without fetching table_row.
func (s *orderScan) lookaheadChunk(w *phaseWalk, key, val []byte, encVal []byte, chunkID uint64) error {
	ch, err := bitmap.DecodeChunk(val)
	if err != nil {
		return err
	}
	g := bitmap.NewRoaring()
	ch.ForEach(func(off uint16) bool {
		rid := tablekey.BitmapRowID(ids.ChunkID(chunkID), off)
		if s.whereBM != nil && !s.whereBM.Contains(uint64(rid)) {
			return true
		}
		if !w.phase.isNull && s.extraNullBM != nil && s.extraNullBM.Contains(uint64(rid)) {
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
	w.lastTouchedKey = bytes.Clone(key)
	return errPageStop
}

// lookaheadExtraNull reports through errPageStop whether a row of
// extraNullBM, which the NULL phase holds without a 0x00 entry, matches.
func (s *orderScan) lookaheadExtraNull() error {
	g := bitmap.NewRoaring()
	s.extraNullBM.ForEach(func(rid uint64) bool {
		if s.whereBM == nil || s.whereBM.Contains(rid) {
			g.Add(rid)
		}
		return true
	})
	found, err := s.anyMatch(g, bitmapNullEncoded)
	if err != nil || !found {
		return err
	}
	s.res.HasMore = true
	return errPageStop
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
		grp := &orderGroup{s: s, encVal: encVal}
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
	g.ForEach(func(rid uint64) bool {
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

// parseChunkKey decodes a 0x00 chunk key of <col> into its encoded value,
// its value, and its chunk ID.
func (s *orderScan) parseChunkKey(key []byte) (encVal []byte, orderVal types.Value, chunkID uint64, err error) {
	c := s.cols[0]
	_, _, _, bv, cid, err := tablekey.DecodeBitmapForwardKey(key, ids.TenantTypeID(s.t.Def.TenantTypeID()), c.valKind)
	if err != nil {
		return nil, types.Value{}, 0, err
	}
	if bv.IsNull() {
		return bitmapNullEncoded, types.Null(), uint64(cid), nil
	}
	v, err := keyValueOf(c.spec.colType, bv.Value())
	if err != nil {
		return nil, types.Value{}, 0, err
	}
	// The exact encoded value slice, directly from the key.
	rest := key[s.fwdPrefixLen:]
	_, afterVal, err := tablekey.DecodeBitmapValue(rest, c.valKind)
	if err != nil {
		return nil, types.Value{}, 0, err
	}
	return bytes.Clone(rest[:len(rest)-len(afterVal)]), v, uint64(cid), nil
}

func buildBitmapPagePhases(t Table, tableID ids.ObjectID, spec bitmapIndexSpec, kt keyspace.Tenant, effDesc, effNullsFirst bool, opts BitmapPageOptions) (phases []bitmapPagePhase, boundaryEncVal, boundaryPK []byte, err error) {
	b := opts.Boundary
	includeNull := !opts.OrderExcludeNull
	includeNonNull := !opts.OrderNullOnly

	var nonNullSpan keyspace.Span
	if includeNonNull {
		if len(opts.OrderLower) > 0 || len(opts.OrderUpper) > 0 {
			includeNull = false
			lo, ok := keyBounds(spec.colType, opts.OrderLower, false)
			if !ok {
				includeNonNull = false
			}
			var hi []scanplan.Bound[types.Value]
			if includeNonNull {
				hi, ok = keyBounds(spec.colType, opts.OrderUpper, true)
				if !ok {
					includeNonNull = false
				}
			}
			if includeNonNull {
				toKeyBounds := func(bs []scanplan.Bound[types.Value]) ([]tablekey.EntryBound, error) {
					out := make([]tablekey.EntryBound, len(bs))
					for i, eb := range bs {
						kv, err := keyValue(spec.colType, eb.Value)
						if err != nil {
							return nil, err
						}
						out[i] = tablekey.EntryBound{Value: kv, Inclusive: eb.Inclusive}
					}
					return out, nil
				}
				klo, err := toKeyBounds(lo)
				if err != nil {
					return nil, nil, nil, err
				}
				khi, err := toKeyBounds(hi)
				if err != nil {
					return nil, nil, nil, err
				}
				nonNullSpan, err = tablekey.BitmapForwardRangeSpan(tableID, spec.id, kt, klo, khi)
				if err != nil {
					return nil, nil, nil, err
				}
				if bytes.Compare(nonNullSpan.Start, nonNullSpan.End) >= 0 {
					includeNonNull = false
				}
			}
		} else {
			nonNullSpan, err = tablekey.BitmapForwardRangeSpan(tableID, spec.id, kt, nil, nil)
			if err != nil {
				return nil, nil, nil, err
			}
		}
	}
	nullSpan, err := tablekey.BitmapForwardValueSpan(tableID, spec.id, kt, tablekey.BitmapNull())
	if err != nil {
		return nil, nil, nil, err
	}

	if b != nil {
		if !b.SkipOrderValue {
			if len(b.PKValues) != len(t.Def.PrimaryKey.Columns) {
				return nil, nil, nil, invalidPageBoundary()
			}
			for i, id := range t.Def.PrimaryKey.Columns {
				pos, found := t.Def.ColumnIndex(id)
				if !found || b.PKValues[i].IsNull() || !keyHolds(t.Def.Columns[pos].Type, b.PKValues[i]) {
					return nil, nil, nil, invalidPageBoundary()
				}
			}
			rk, err := rowKey(t.Def, kt, b.PKValues)
			if err != nil {
				return nil, nil, nil, invalidPageBoundary()
			}
			_, _, pkBytes, err := tablekey.DecodeTableRowPrefix(rk, ids.TenantTypeID(t.Def.TenantTypeID()))
			if err != nil {
				return nil, nil, nil, invalidPageBoundary()
			}
			boundaryPK = pkBytes
		}

		if b.OrderValue.IsNull() {
			if !effNullsFirst {
				includeNonNull = false
			}
			switch {
			case b.SkipOrderValue && !b.Inclusive:
				includeNull = false
			case !b.SkipOrderValue:
				boundaryEncVal = bitmapNullEncoded
			}
		} else {
			if effNullsFirst {
				includeNull = false
			}
			if includeNonNull {
				if keyHolds(spec.colType, b.OrderValue) {
					kv, err := keyValue(spec.colType, b.OrderValue)
					if err != nil {
						return nil, nil, nil, invalidPageBoundary()
					}
					encVal, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(kv))
					if err != nil {
						return nil, nil, nil, invalidPageBoundary()
					}
					bSpan, err := tablekey.BitmapForwardValueEncodedSpan(tableID, spec.id, kt, encVal)
					if err != nil {
						return nil, nil, nil, invalidPageBoundary()
					}
					if !effDesc {
						if b.SkipOrderValue {
							edge := bSpan.End
							if b.Inclusive {
								edge = bSpan.Start
							}
							if bytes.Compare(edge, nonNullSpan.Start) > 0 {
								nonNullSpan.Start = edge
							}
						} else {
							if bytes.Compare(bSpan.Start, nonNullSpan.Start) > 0 {
								nonNullSpan.Start = bSpan.Start
							}
							boundaryEncVal = encVal
						}
					} else {
						if b.SkipOrderValue {
							edge := bSpan.Start
							if b.Inclusive {
								edge = bSpan.End
							}
							if bytes.Compare(edge, nonNullSpan.End) < 0 {
								nonNullSpan.End = edge
							}
						} else {
							if bytes.Compare(bSpan.End, nonNullSpan.End) < 0 {
								nonNullSpan.End = bSpan.End
							}
							boundaryEncVal = encVal
						}
					}
				} else {
					// Out-of-range DECIMAL boundary: clip to closest representable bound.
					kb, ok, past := keyBound(spec.colType, scanplan.Bound[types.Value]{Value: b.OrderValue, Inclusive: b.Inclusive}, effDesc)
					if past {
						includeNonNull = false
					} else if ok {
						kv, err := keyValue(spec.colType, kb.Value)
						if err != nil {
							return nil, nil, nil, invalidPageBoundary()
						}
						bSpan, err := tablekey.BitmapForwardValueSpan(tableID, spec.id, kt, tablekey.BitmapOf(kv))
						if err != nil {
							return nil, nil, nil, invalidPageBoundary()
						}
						if !effDesc {
							if bytes.Compare(bSpan.Start, nonNullSpan.Start) > 0 {
								nonNullSpan.Start = bSpan.Start
							}
						} else {
							if bytes.Compare(bSpan.End, nonNullSpan.End) < 0 {
								nonNullSpan.End = bSpan.End
							}
						}
					}
				}
			}
		}
	}

	addPhase := func(p bitmapPagePhase) {
		if bytes.Compare(p.span.Start, p.span.End) < 0 {
			phases = append(phases, p)
		}
	}
	if effNullsFirst {
		if includeNull {
			addPhase(bitmapPagePhase{span: nullSpan, reverse: false, isNull: true})
		}
		if includeNonNull {
			addPhase(bitmapPagePhase{span: nonNullSpan, reverse: effDesc, isNull: false})
		}
	} else {
		if includeNonNull {
			addPhase(bitmapPagePhase{span: nonNullSpan, reverse: effDesc, isNull: false})
		}
		if includeNull {
			addPhase(bitmapPagePhase{span: nullSpan, reverse: false, isNull: true})
		}
	}
	return phases, boundaryEncVal, boundaryPK, nil
}
