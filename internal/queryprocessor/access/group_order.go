package access

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// orderBoundary describes the ORDER BY value edge used when building 0x00
// forward scan phases without touching the origin table's primary key.
type orderBoundary struct {
	orderValue     types.Value
	inclusive      bool
	skipOrderValue bool
}

// orderPhaseOptions configures buildOrderPagePhases for one scalar bitmap
// index column.
type orderPhaseOptions struct {
	orderLower []scanplan.Bound[types.Value]
	orderUpper []scanplan.Bound[types.Value]
	nullOrder  NullOrderMode
	boundary   opt.Val[orderBoundary]
}

// phaseWalk tracks one phase of the 0x00 forward entries of the ORDER BY
// column together with its page-scoped ClippedScan.
type phaseWalk struct {
	phase bitmapPagePhase
	cs    ClippedScan
	// lastEnc is the encoded value of the last entry that the walk read.
	lastEnc []byte
}

// mark extends the recorded span of pw's phase to cover the value encVal.
func (pw *phaseWalk) mark(w *GroupOrderWalker, encVal []byte) error {
	gSpan, err := tablekey.BitmapForwardValueEncodedSpan(w.indexTableID, w.indexSpec.ID, w.indexKT, encVal)
	if err != nil {
		return err
	}
	pw.cs.Widen(gSpan)
	return nil
}

// groupHeader holds the shared metadata and byte accounting of one value group
// walked by GroupOrderWalker.
type groupHeader struct {
	walk     *phaseWalk
	encVal   []byte
	orderVal types.Value
	isNull   bool
	// bytes is the size of the 0x00 entries of the value group, and skipped
	// the size of row_id_map entries of rows skipped before the boundary.
	bytes   int64
	skipped int64
	// extraScan holds group-level bytes already passed to acct.Pass (for
	// example, target PK extraction and pull-back reads); extraPass holds the
	// subset of group-level bytes still due to acct.Pass.
	extraScan int64
	extraPass int64
	charged   bool
	scope     *account.Statement
}

// mark extends the recorded span of h's phase walk to cover h's encoded value.
func (h *groupHeader) mark(w *GroupOrderWalker) error {
	if h.walk == nil {
		return nil
	}
	return h.walk.mark(w, h.encVal)
}

// groupLookahead is a sealed sum selecting how GroupOrderWalker executes
// PageLookahead: either per 0x00 chunk as entries arrive, or by buffering each
// full value group and dispatching it to processGroup.
type groupLookahead interface {
	groupLookahead()
}

type chunkLookahead struct {
	onChunk         func(pw *phaseWalk, key, val, encVal []byte, chunkID ids.ChunkID) error
	onSyntheticNull func() error
}

type wholeGroupLookahead struct{}

func (chunkLookahead) groupLookahead()      {}
func (wholeGroupLookahead) groupLookahead() {}

// GroupTieResolver supplies table-specific group state, lookahead policy,
// pivot, and tie-emission logic driven by GroupOrderWalker.
type GroupTieResolver[G any] interface {
	beginGroup(h *groupHeader) G
	addChunk(g G, h *groupHeader, key, val []byte, chunkID ids.ChunkID) error
	onGroupBoundary(pw *phaseWalk, encVal []byte) error
	lookaheadPolicy() groupLookahead
	hasSyntheticNull() bool
	processGroup(g G, h *groupHeader) error
	handlePivot() error
}

// GroupOrderWalker executes the shared phase-and-value-group cursor walk over
// a single-column scalar bitmap index's 0x00 forward entries, unifying
// ScanBitmapPage and ScanCrossLinkPage. It owns the phase walk, chunk key
// decoding, boundary checks, ScanLimit accounting, OCC span widening, mode,
// and BitmapPageResult cursor fields. Resolver-specific cursor state (such as
// orderScan's lastKey, lastVal, and lastOrder for table_row walks that visit
// non-member rows) stays in each resolver.
type GroupOrderWalker struct {
	tx           source.ScanSource
	acct         *account.Statement
	indexTableID ids.ObjectID
	indexSpec    codec.BitmapIndexSpec
	indexValKind tablekey.ValueKind
	indexKT      keyspace.Tenant
	fwdPrefixLen int
	orderSource  catalog.ReadSource
	phases       []bitmapPagePhase
	scanLimit    opt.Val[int64]
	// bEnc is the encoded boundary value of the first ORDER BY column, or nil
	// when there is no boundary or the boundary skips its value group.
	bEnc []byte
	// bPK is the encoded origin primary key bytes of the boundary, or nil when
	// there is no boundary or the boundary skips its value group.
	bPK         []byte
	pkInclusive bool
	pkDesc      bool
	mode        PageAction
	units       int
	res         BitmapPageResult
}

// run walks every phase in w.phases and dispatches value groups to r.
func (w *GroupOrderWalker) run[G any](r GroupTieResolver[G]) error {
	for _, phase := range w.phases {
		stopped, pivoted, err := w.walkPhase(phase, r)
		if err != nil {
			return err
		}
		if pivoted {
			return r.handlePivot()
		}
		if stopped {
			return errPageStop
		}
	}
	return nil
}

func (w *GroupOrderWalker) walkPhase[G any](phase bitmapPagePhase, r GroupTieResolver[G]) (stopped, pivoted bool, err error) {
	pw := &phaseWalk{phase: phase, cs: NewClippedScan(w.tx, w.orderSource, phase.span, phase.reverse)}
	lookahead := r.lookaheadPolicy()
	type activeGroup struct {
		header *groupHeader
		state  G
	}
	var cur *activeGroup
	release := func() {
		if cur != nil {
			cur.header.scope.Release()
			cur = nil
		}
	}
	defer release()

	startGroup := func(encVal []byte, orderVal types.Value) *activeGroup {
		h := &groupHeader{
			walk:     pw,
			encVal:   encVal,
			orderVal: orderVal,
			isNull:   phase.isNull,
			scope:    w.acct.Scope(),
		}
		return &activeGroup{header: h, state: r.beginGroup(h)}
	}

	visit := func(key, val []byte) error {
		encVal, orderVal, chunkID, err := w.parseChunkKey(key)
		if err != nil {
			return err
		}
		if cur != nil && !bytes.Equal(cur.header.encVal, encVal) {
			g := cur
			cur = nil
			err := r.processGroup(g.state, g.header)
			g.header.scope.Release()
			if err != nil {
				return err
			}
		}
		if pw.lastEnc != nil && !bytes.Equal(pw.lastEnc, encVal) {
			if err := r.onGroupBoundary(pw, encVal); err != nil {
				return err
			}
		}
		pw.lastEnc = encVal
		if w.mode == PageLookahead {
			switch la := lookahead.(type) {
			case chunkLookahead:
				return la.onChunk(pw, key, val, encVal, chunkID)
			case wholeGroupLookahead:
				// Buffer the full group and inspect it in processGroup.
			default:
				return fmt.Errorf("unexpected group lookahead %T", lookahead)
			}
		}
		if cur == nil {
			cur = startGroup(encVal, orderVal)
		}
		if err := r.addChunk(cur.state, cur.header, key, val, chunkID); err != nil {
			return err
		}
		cur.header.bytes += int64(len(key) + len(val))
		return nil
	}

	stopped, err = pw.cs.Walk(visit)
	switch {
	case errors.Is(err, errPivot):
		stopped, pivoted, err = true, true, nil
	case err != nil:
		return false, false, err
	}
	if pivoted {
		return true, true, pw.cs.Record(true)
	}
	if !stopped && phase.isNull && cur == nil && r.hasSyntheticNull() {
		if w.mode == PageLookahead {
			switch la := lookahead.(type) {
			case chunkLookahead:
				if err := la.onSyntheticNull(); err != nil {
					if !errors.Is(err, errPageStop) {
						return false, false, err
					}
					stopped = true
				}
			case wholeGroupLookahead:
				cur = startGroup(codec.BitmapNullEncoded(), types.Null())
			default:
				return false, false, fmt.Errorf("unexpected group lookahead %T", lookahead)
			}
		} else {
			cur = startGroup(codec.BitmapNullEncoded(), types.Null())
		}
	}
	if !stopped && cur != nil {
		g := cur
		cur = nil
		err := r.processGroup(g.state, g.header)
		g.header.scope.Release()
		if err != nil {
			if !errors.Is(err, errPageStop) {
				return false, false, err
			}
			stopped = true
		}
	}
	return stopped, false, pw.cs.Record(stopped)
}

// parseChunkKey decodes a 0x00 forward chunk key into its encoded value,
// logical value, and chunk ID.
func (w *GroupOrderWalker) parseChunkKey(key []byte) (encVal []byte, orderVal types.Value, chunkID ids.ChunkID, err error) {
	_, _, _, bv, cid, err := tablekey.DecodeBitmapForwardKey(key, w.indexKT.TypeID(), w.indexValKind)
	if err != nil {
		return nil, types.Value{}, 0, err
	}
	if bv.IsNull() {
		return codec.BitmapNullEncoded(), types.Null(), cid, nil
	}
	v, err := codec.KeyValueOf(w.indexSpec.ColType, bv.Value())
	if err != nil {
		return nil, types.Value{}, 0, err
	}
	rest := key[w.fwdPrefixLen:]
	_, afterVal, err := tablekey.DecodeBitmapValue(rest, w.indexValKind)
	if err != nil {
		return nil, types.Value{}, 0, err
	}
	return bytes.Clone(rest[:len(rest)-len(afterVal)]), v, cid, nil
}

// isBoundary reports whether encVal matches the boundary value of the first
// ORDER BY column.
func (w *GroupOrderWalker) isBoundary(encVal []byte) bool {
	return w.bEnc != nil && bytes.Equal(encVal, w.bEnc)
}

// pkPasses reports whether the encoded origin primary key pk is past the
// boundary.
func (w *GroupOrderWalker) pkPasses(pk []byte) bool {
	if w.bPK == nil {
		return true
	}
	c := bytes.Compare(pk, w.bPK)
	if w.pkDesc {
		c = -c
	}
	if w.pkInclusive {
		return c >= 0
	}
	return c > 0
}

// lookupPK reads the row_id_map entry of rid on tableID/kt without recording
// an OCC read.
func (w *GroupOrderWalker) lookupPK(tableID ids.ObjectID, kt keyspace.Tenant, rid ids.RowID, scanName string) (mapKey, pk []byte, err error) {
	mapKey, err = tablekey.RowIdMapKey(tableID, kt, rid)
	if err != nil {
		return nil, nil, err
	}
	pk, found, err := w.tx.Lookup(mapKey)
	if err != nil {
		return nil, nil, err
	}
	if !found {
		return nil, nil, fmt.Errorf("%s on table %d: row ID %d missing from row_id_map", scanName, tableID, rid)
	}
	return mapKey, pk, nil
}

// checkGroupLimit returns errPageStop and marks CutOff when processing h's
// 0x00 entry bytes would exceed scanLimit after at least one unit.
func (w *GroupOrderWalker) checkGroupLimit(h *groupHeader) error {
	if limit, limited := w.scanLimit.Get(); limited && w.units > 0 && w.res.ScannedBytes+h.bytes > limit {
		w.res.HasMore, w.res.CutOff = true, true
		return errPageStop
	}
	return nil
}

// emptyGroup accounts a value group with zero rows past the boundary as one
// unit.
func (w *GroupOrderWalker) emptyGroup(h *groupHeader) error {
	if err := h.mark(w); err != nil {
		return err
	}
	scanTotal := h.bytes + h.skipped + h.extraScan
	passTotal := h.bytes + h.skipped + h.extraPass
	w.res.ScannedBytes += scanTotal
	w.units++
	w.setLast(nil, h)
	return w.acct.Pass(int(passTotal))
}

// setLast updates the last processed row and value group cursor state.
func (w *GroupOrderWalker) setLast(values []types.Value, h *groupHeader) {
	w.res.LastScannedRow = values
	if h != nil {
		w.res.LastScannedOrderValue = opt.Some(h.orderVal)
	}
}

// lookahead records that another matching row follows the current page.
func (w *GroupOrderWalker) lookahead(h *groupHeader) error {
	if h != nil {
		if err := h.mark(w); err != nil {
			return err
		}
	}
	w.res.HasMore = true
	return errPageStop
}

// take accounts one unit of scanBytes (total toward ScanLimit) and passBytes
// (still due to acct.Pass), adding h's group bytes on the first unit of h.
// It returns errPageStop and sets CutOff when scanBytes would exceed scanLimit
// after at least one unit.
func (w *GroupOrderWalker) take(h *groupHeader, scanBytes, passBytes int64) error {
	if h != nil && !h.charged {
		scanBytes += h.bytes + h.skipped + h.extraScan
		passBytes += h.bytes + h.skipped + h.extraPass
	}
	if limit, limited := w.scanLimit.Get(); limited && w.units > 0 && w.res.ScannedBytes+scanBytes > limit {
		if h != nil && h.charged {
			if err := h.mark(w); err != nil {
				return err
			}
		}
		w.res.HasMore, w.res.CutOff = true, true
		return errPageStop
	}
	if h != nil {
		if err := h.mark(w); err != nil {
			return err
		}
		h.charged = true
	}
	w.units++
	w.res.ScannedBytes += scanBytes
	if passBytes > 0 {
		return w.acct.Pass(int(passBytes))
	}
	return nil
}

// encodeBoundaryPK validates and encodes the origin table's primary key bytes
// from b when b is non-nil and does not skip its OrderValue group.
func encodeBoundaryPK(origin codec.Table, originKT keyspace.Tenant, b *BitmapPageBoundary) ([]byte, error) {
	if b == nil || b.SkipOrderValue {
		return nil, nil
	}
	if len(b.PKValues) != len(origin.Def.PrimaryKey.Columns) {
		return nil, invalidPageBoundary()
	}
	for i, id := range origin.Def.PrimaryKey.Columns {
		pos, found := origin.Def.ColumnIndex(id)
		if !found || b.PKValues[i].IsNull() || !keyHolds(origin.Def.Columns[pos].Type, b.PKValues[i]) {
			return nil, invalidPageBoundary()
		}
	}
	rk, err := codec.BuildRowKey(origin.Def, originKT, b.PKValues)
	if err != nil {
		return nil, invalidPageBoundary()
	}
	_, _, pkBytes, err := tablekey.DecodeTableRowPrefix(rk, origin.Def.TenantTypeID())
	if err != nil {
		return nil, invalidPageBoundary()
	}
	return pkBytes, nil
}

// buildOrderPagePhases constructs the ordered 0x00 forward scan phases and
// optional boundary encoded value for spec on tableID/kt. It never inspects
// origin PK values, so both ScanBitmapPage and ScanCrossLinkPage share it
// directly: when boundary.skipOrderValue is true, the boundary value group is
// clipped away and boundaryEncVal is nil; when false, the boundary value group
// is kept and boundaryEncVal holds its encoded value.
func buildOrderPagePhases(
	tableID ids.ObjectID,
	spec codec.BitmapIndexSpec,
	kt keyspace.Tenant,
	effDesc, effNullsFirst bool,
	opts orderPhaseOptions,
) (phases []bitmapPagePhase, boundaryEncVal []byte, err error) {
	var includeNull, includeNonNull bool
	switch opts.nullOrder {
	case NullOrderAll:
		includeNull, includeNonNull = true, true
	case NullOrderOnly:
		includeNull = true
	case NullOrderExclude:
		includeNonNull = true
	default:
		return nil, nil, fmt.Errorf("invalid null order mode %d", opts.nullOrder)
	}

	var nonNullSpan keyspace.Span
	if includeNonNull {
		if len(opts.orderLower) > 0 || len(opts.orderUpper) > 0 {
			includeNull = false
			lo, ok := keyBounds(spec.ColType, opts.orderLower, false)
			if !ok {
				includeNonNull = false
			}
			var hi []scanplan.Bound[types.Value]
			if includeNonNull {
				hi, ok = keyBounds(spec.ColType, opts.orderUpper, true)
				if !ok {
					includeNonNull = false
				}
			}
			if includeNonNull {
				toKeyBounds := func(bs []scanplan.Bound[types.Value]) ([]tablekey.EntryBound, error) {
					out := make([]tablekey.EntryBound, len(bs))
					for i, eb := range bs {
						kv, err := codec.KeyValue(spec.ColType, eb.Value)
						if err != nil {
							return nil, err
						}
						out[i] = tablekey.EntryBound{Value: kv, Inclusive: eb.Inclusive}
					}
					return out, nil
				}
				klo, err := toKeyBounds(lo)
				if err != nil {
					return nil, nil, err
				}
				khi, err := toKeyBounds(hi)
				if err != nil {
					return nil, nil, err
				}
				nonNullSpan, err = tablekey.BitmapForwardRangeSpan(tableID, spec.ID, kt, klo, khi)
				if err != nil {
					return nil, nil, err
				}
				if bytes.Compare(nonNullSpan.Start, nonNullSpan.End) >= 0 {
					includeNonNull = false
				}
			}
		} else {
			nonNullSpan, err = tablekey.BitmapForwardRangeSpan(tableID, spec.ID, kt, nil, nil)
			if err != nil {
				return nil, nil, err
			}
		}
	}
	nullSpan, err := tablekey.BitmapForwardValueSpan(tableID, spec.ID, kt, tablekey.BitmapNull())
	if err != nil {
		return nil, nil, err
	}

	if b, hasBoundary := opts.boundary.Get(); hasBoundary {
		if b.orderValue.IsNull() {
			if !effNullsFirst {
				includeNonNull = false
			}
			switch {
			case b.skipOrderValue && !b.inclusive:
				includeNull = false
			case !b.skipOrderValue:
				boundaryEncVal = codec.BitmapNullEncoded()
			}
		} else {
			if effNullsFirst {
				includeNull = false
			}
			if includeNonNull {
				if keyHolds(spec.ColType, b.orderValue) {
					kv, err := codec.KeyValue(spec.ColType, b.orderValue)
					if err != nil {
						return nil, nil, invalidPageBoundary()
					}
					encVal, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(kv))
					if err != nil {
						return nil, nil, invalidPageBoundary()
					}
					bSpan, err := tablekey.BitmapForwardValueEncodedSpan(tableID, spec.ID, kt, encVal)
					if err != nil {
						return nil, nil, invalidPageBoundary()
					}
					if !effDesc {
						if b.skipOrderValue {
							edge := bSpan.End
							if b.inclusive {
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
						if b.skipOrderValue {
							edge := bSpan.Start
							if b.inclusive {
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
					kb, ok, past := keyBound(spec.ColType, scanplan.Bound[types.Value]{Value: b.orderValue, Inclusive: b.inclusive}, effDesc)
					if past {
						includeNonNull = false
					} else if ok {
						kv, err := codec.KeyValue(spec.ColType, kb.Value)
						if err != nil {
							return nil, nil, invalidPageBoundary()
						}
						bSpan, err := tablekey.BitmapForwardValueSpan(tableID, spec.ID, kt, tablekey.BitmapOf(kv))
						if err != nil {
							return nil, nil, invalidPageBoundary()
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
	return phases, boundaryEncVal, nil
}
