package access

import (
	"bytes"
	"container/heap"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/cells"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colscan"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/trackedbm"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// CrossLinkPageOptions configures ScanCrossLinkPage for 1-hop key-ordered
// cursor pagination on ORDER BY s.<link>.<col> [ASC | DESC] [NULLS FIRST | NULLS LAST].
//
//exhaustruct:enforce
type CrossLinkPageOptions struct {
	OrderPageOptions
	Hop scanplan.LinkHop[codec.Table, catalog.ReadSource]
}

// ScanCrossLinkPage performs 1-hop key-ordered cursor pagination for
// ORDER BY s.<link>.<col> [ASC | DESC] [NULLS FIRST | NULLS LAST] when <col>
// has a single-column scalar bitmap index on Hop.Target. Unset-link rows on S
// and rows whose target has <col> IS NULL are merged into a single NULL group,
// and equal parents and the merged NULL group are tie-broken by S's primary
// key in the ORDER BY direction.
func ScanCrossLinkPage(tx source.ScanSource, acct *account.Statement, t codec.Table, need codec.Need, opts CrossLinkPageOptions, fn func(row codec.Row, orderVal types.Value, size int) (PageAction, error)) (BitmapPageResult, error) {
	return scanCrossLinkPage(tx, acct, t, need, opts, anyCrossLinkSink{fn: fn})
}

func scanCrossLinkPage(tx source.ScanSource, acct *account.Statement, t codec.Table, need codec.Need, opts CrossLinkPageOptions, out crossLinkSink) (BitmapPageResult, error) {
	if t.EveryTenant() {
		return BitmapPageResult{}, fmt.Errorf("cross-link page scan on table %d: tenanted table requires a tenant ID", t.Def.ID)
	}
	target := opts.Hop.Target
	if target.EveryTenant() {
		return BitmapPageResult{}, fmt.Errorf("cross-link page scan on target table %d: tenanted table requires a tenant ID", target.Def.ID)
	}
	spec, err := codec.BitmapIndexByID(target.Def, opts.OrderIndexID)
	if err != nil {
		return BitmapPageResult{}, err
	}
	if spec.IsArray() {
		return BitmapPageResult{}, fmt.Errorf("cross-link page scan on target table %d: index %s is an Array column", target.Def.ID, spec.What)
	}
	valKind, ok := codec.KeyKindOf(spec.ColType.ValueType().Kind())
	if !ok {
		return BitmapPageResult{}, fmt.Errorf("cross-link page scan on target table %d: unsupported column type %s", target.Def.ID, spec.ColType)
	}

	originKT, err := codec.KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return BitmapPageResult{}, err
	}
	targetKT, err := codec.KeyTenant(target.Def, target.Tenant)
	if err != nil {
		return BitmapPageResult{}, err
	}
	originRowPrefix, err := tablekey.TableRowPrefix(t.Def.ID, originKT)
	if err != nil {
		return BitmapPageResult{}, err
	}
	fwdPrefix, err := tablekey.IndexEntryPrefix(target.Def.ID, spec.ID, targetKT)
	if err != nil {
		return BitmapPageResult{}, err
	}

	scanLimit, err := opts.validate()
	if err != nil {
		return BitmapPageResult{}, err
	}

	effDesc, effNullsFirst, effPKDesc := opts.Desc, opts.NullsFirst, opts.PKDesc
	if opts.Reverse {
		effDesc, effNullsFirst, effPKDesc = !effDesc, !effNullsFirst, !effPKDesc
	}

	boundaryPK, err := encodeBoundaryPK(t, originKT, opts.Boundary)
	if err != nil {
		return BitmapPageResult{}, err
	}
	phases, boundaryEncVal, err := buildOrderPagePhases(target.Def.ID, spec, targetKT, effDesc, effNullsFirst, orderPhaseOptsFromOrder(opts.OrderPageOptions))
	if err != nil {
		return BitmapPageResult{}, err
	}

	adaptScope := acct.Scope()
	defer adaptScope.Release()
	var (
		initialBytes int64
		whereBM      *trackedbm.Bitmap
		lazyProbes   []*lazyLinkProbe
	)
	if opts.Where != nil || len(opts.LazyLinks) > 0 {
		if catalog.HasPublicBitmapIndexes(t.Def) {
			st, err := prepareAdaptiveLinks(tx, acct, adaptScope, t, opts.Where, opts.LazyLinks, &initialBytes)
			if err != nil {
				acct.AddScanBytes(uint64(initialBytes))
				return BitmapPageResult{ScannedBytes: initialBytes}, err
			}
			defer st.release()
			if st.empty {
				acct.AddScanBytes(uint64(initialBytes))
				return BitmapPageResult{ScannedBytes: initialBytes}, nil
			}
			if st.localBM != nil {
				whereBM = st.localBM
			}
			lazyProbes = st.probes
		} else if len(opts.LazyLinks) > 0 {
			probes, empty, err := prepareNoBitmapLazyProbes(tx, acct, adaptScope, opts.LazyLinks, &initialBytes)
			if err != nil {
				acct.AddScanBytes(uint64(initialBytes))
				return BitmapPageResult{ScannedBytes: initialBytes}, err
			}
			defer func() {
				for _, p := range probes {
					p.release()
				}
			}()
			if empty {
				acct.AddScanBytes(uint64(initialBytes))
				return BitmapPageResult{ScannedBytes: initialBytes}, nil
			}
			lazyProbes = probes
		}
	}

	w := GroupOrderWalker{
		tx:           tx,
		acct:         acct,
		indexTableID: target.Def.ID,
		indexSpec:    spec,
		indexValKind: valKind,
		indexKT:      targetKT,
		fwdPrefixLen: len(fwdPrefix) + 1,
		orderSource:  opts.OrderSource,
		phases:       phases,
		scanLimit:    scanLimit,
		bEnc:         boundaryEncVal,
		bPK:          boundaryPK,
		pkInclusive:  opts.Boundary != nil && !opts.Boundary.SkipOrderValue && opts.Boundary.Inclusive,
		pkDesc:       effPKDesc,
		mode:         PageContinue,
		res:          BitmapPageResult{ScannedBytes: initialBytes},
	}
	defer func() {
		acct.AddScanBytes(uint64(w.res.ScannedBytes))
	}()
	r := &crossLinkTieResolver{
		w:                &w,
		origin:           t,
		originKT:         originKT,
		originRowPrefix:  originRowPrefix,
		originHasBitmaps: catalog.HasPublicBitmapIndexes(t.Def),
		target:           target,
		opts:             opts,
		need:             probeNeed(len(t.Def.Columns), need, lazyProbes),
		whereBM:          whereBM,
		lazyProbes:       lazyProbes,
		out:              out,
		colState:         columnarUnchecked{},
	}
	if err := w.run(r); err != nil && !errors.Is(err, errPageStop) {
		return w.res, err
	}
	return w.res, nil
}

type crossLinkChunk struct {
	chunkID ids.ChunkID
	data    []byte
}

// originTie is a sealed origin row candidate produced for one target value
// group, either via row_id_map (when origin has bitmap indexes) or directly
// from a PK-prefix table_row span (when origin has no bitmap indexes).
//
//sumtype:decl
type originTie interface {
	originTie()
	pk() []byte
	mapKeyToRecord() []byte
}

type bitmapOriginTie struct {
	rowID   ids.RowID
	mapKey  []byte
	pkBytes []byte
}

func (bitmapOriginTie) originTie()               {}
func (t bitmapOriginTie) pk() []byte             { return t.pkBytes }
func (t bitmapOriginTie) mapKeyToRecord() []byte { return t.mapKey }
func (t bitmapOriginTie) mapBytes() int64        { return int64(len(t.mapKey) + len(t.pkBytes)) }

type rowOriginTie struct {
	pkBytes []byte
	rowKey  []byte
	rowVal  []byte
}

func (rowOriginTie) originTie()             {}
func (t rowOriginTie) pk() []byte           { return t.pkBytes }
func (rowOriginTie) mapKeyToRecord() []byte { return nil }

type crossLinkGroup struct {
	chunks []crossLinkChunk
}

//sumtype:decl
type columnarOriginState interface {
	columnarOriginState()
}

type columnarUnchecked struct{}

func (columnarUnchecked) columnarOriginState() {}

type columnarUnavailable struct{}

func (columnarUnavailable) columnarOriginState() {}

//exhaustruct:enforce
type columnarReady struct {
	scan   *colscan.MetaScan
	tenant *colscan.Tenant
	groups []colscan.Group
}

func (columnarReady) columnarOriginState() {}

type crossLinkTieResolver struct {
	w                *GroupOrderWalker
	origin           codec.Table
	originKT         keyspace.Tenant
	originRowPrefix  []byte
	originHasBitmaps bool
	target           codec.Table
	opts             CrossLinkPageOptions
	need             codec.Need
	whereBM          *trackedbm.Bitmap
	lazyProbes       []*lazyLinkProbe
	out              crossLinkSink
	emitted          uint64
	colState         columnarOriginState
}

// tieCap returns the maximum number of origin ties to retain for the current
// target value group when bounded top-K tie collection is safe.
func (r *crossLinkTieResolver) tieCap() opt.Val[int] {
	if r.opts.Residual || len(r.lazyProbes) > 0 {
		return opt.None[int]()
	}
	want, ok := r.opts.Want.Get()
	if !ok || want <= r.emitted {
		return opt.None[int]()
	}
	rem := want - r.emitted
	if rem > uint64(math.MaxInt) {
		return opt.None[int]()
	}
	return opt.Some(int(rem))
}

func (r *crossLinkTieResolver) ensureColumnar() (opt.Val[columnarReady], error) {
	switch st := r.colState.(type) {
	case columnarReady:
		return opt.Some(st), nil
	case columnarUnavailable:
		return opt.None[columnarReady](), nil
	case columnarUnchecked:
		if r.opts.Columnar == nil || r.origin.Def.Shared {
			r.colState = columnarUnavailable{}
			return opt.None[columnarReady](), nil
		}
		c, err := colscan.NewMeta(r.w.tx, r.w.acct, r.origin, r.opts.RowSource, r.opts.Columnar, []int{})
		if err != nil {
			return opt.None[columnarReady](), err
		}
		ct, err := c.OpenTenant(r.originKT)
		switch {
		case errors.Is(err, colscan.ErrNoProjection):
			r.colState = columnarUnavailable{}
			return opt.None[columnarReady](), nil
		case err != nil:
			return opt.None[columnarReady](), err
		}
		gs, err := c.Groups(ct)
		if err != nil {
			return opt.None[columnarReady](), err
		}
		ready := columnarReady{scan: c, tenant: ct, groups: gs}
		r.colState = ready
		return opt.Some(ready), nil
	default:
		return opt.None[columnarReady](), fmt.Errorf("unexpected columnar origin state %T", r.colState)
	}
}

type heldOriginTie struct {
	tie  originTie
	held int
}

// tieCollector gathers originTie candidates for one target value group. When
// cap is Some(k) with k > 0, it keeps at most k best candidates in PK order via
// a max-heap rooted at the worst kept candidate, skipping bytes.Clone and
// groupScope.Hold for candidates strictly worse than the root.
type tieCollector struct {
	scope  *account.Statement
	pkDesc bool
	cap    opt.Val[int]
	items  []heldOriginTie
}

func newTieCollector(scope *account.Statement, pkDesc bool, cap opt.Val[int]) *tieCollector {
	return &tieCollector{scope: scope, pkDesc: pkDesc, cap: cap}
}

func (c *tieCollector) worse(a, b []byte) bool {
	cmpPK := bytes.Compare(a, b)
	if c.pkDesc {
		return cmpPK < 0
	}
	return cmpPK > 0
}

func (c *tieCollector) Len() int           { return len(c.items) }
func (c *tieCollector) Less(i, j int) bool { return c.worse(c.items[i].tie.pk(), c.items[j].tie.pk()) }
func (c *tieCollector) Swap(i, j int)      { c.items[i], c.items[j] = c.items[j], c.items[i] }
func (c *tieCollector) Push(x any)         { c.items = append(c.items, x.(heldOriginTie)) }
func (c *tieCollector) Pop() any {
	last := len(c.items) - 1
	item := c.items[last]
	c.items[last] = heldOriginTie{}
	c.items = c.items[:last]
	return item
}

func (c *tieCollector) offer(pk []byte, held int, build func() originTie) error {
	capN, bounded := c.cap.Get()
	if bounded && len(c.items) == capN {
		if !c.worse(c.items[0].tie.pk(), pk) {
			return nil
		}
		oldHeld := c.items[0].held
		if delta := held - oldHeld; delta > 0 {
			if err := c.scope.Hold(delta); err != nil {
				return err
			}
		} else if delta < 0 {
			c.scope.ReleaseBytes(-delta)
		}
		c.items[0] = heldOriginTie{tie: build(), held: held}
		heap.Fix(c, 0)
		return nil
	}
	if err := c.scope.Hold(held); err != nil {
		return err
	}
	item := heldOriginTie{tie: build(), held: held}
	if bounded {
		heap.Push(c, item)
	} else {
		c.items = append(c.items, item)
	}
	return nil
}

func (c *tieCollector) sorted(sortFn func([]originTie)) []originTie {
	if len(c.items) == 0 {
		return nil
	}
	out := make([]originTie, len(c.items))
	for i, it := range c.items {
		out[i] = it.tie
	}
	sortFn(out)
	return out
}

func (r *crossLinkTieResolver) beginGroup(_ *groupHeader) *crossLinkGroup {
	return &crossLinkGroup{}
}

func (r *crossLinkTieResolver) addChunk(g *crossLinkGroup, h *groupHeader, key, val []byte, chunkID ids.ChunkID) error {
	if err := h.scope.Hold(len(val)); err != nil {
		return err
	}
	g.chunks = append(g.chunks, crossLinkChunk{
		chunkID: chunkID,
		data:    bytes.Clone(val),
	})
	h.walk.cs.Touch(key)
	return nil
}

func (r *crossLinkTieResolver) onGroupBoundary(_ *phaseWalk, _ []byte) error {
	return nil
}

func (r *crossLinkTieResolver) lookaheadPolicy() groupLookahead {
	return wholeGroupLookahead{}
}

func (r *crossLinkTieResolver) hasSyntheticNull() bool {
	return r.opts.Hop.Nullable
}

func (r *crossLinkTieResolver) handlePivot() error {
	return nil
}

func (r *crossLinkTieResolver) processGroup(g *crossLinkGroup, h *groupHeader) error {
	chunks := g.chunks
	if r.w.mode == PageLookahead {
		return r.lookaheadGroup(h, chunks)
	}
	if err := r.w.checkGroupLimit(h); err != nil {
		return err
	}
	groupScope := r.w.acct.Scope()
	defer groupScope.Release()

	ties, extraScan, extraPass, err := r.collectOriginTies(h, chunks, groupScope)
	if err != nil {
		return err
	}
	h.extraScan, h.extraPass = extraScan, extraPass
	if len(ties) == 0 {
		return r.w.emptyGroup(h)
	}
	for _, tie := range ties {
		if err := r.processTie(h, tie); err != nil {
			return err
		}
	}
	return nil
}

func (r *crossLinkTieResolver) lookaheadGroup(h *groupHeader, chunks []crossLinkChunk) error {
	groupScope := r.w.acct.Scope()
	defer groupScope.Release()

	ties, _, _, err := r.collectOriginTies(h, chunks, groupScope)
	if err != nil {
		return err
	}
	for _, tie := range ties {
		if err := r.lookaheadTie(h, tie); err != nil {
			return err
		}
	}
	return h.mark(r.w)
}

func (r *crossLinkTieResolver) lookaheadTie(h *groupHeader, tie originTie) error {
	if len(r.lazyProbes) > 0 {
		matched, err := r.probesMatchTie(tie)
		if err != nil {
			return err
		}
		if !matched {
			return r.recordTieLookaheadRead(h, tie)
		}
	}
	if err := r.recordTieLookaheadRead(h, tie); err != nil {
		return err
	}
	return r.w.lookahead(h)
}

func (r *crossLinkTieResolver) recordTieLookaheadRead(h *groupHeader, tie originTie) error {
	if err := h.mark(r.w); err != nil {
		return err
	}
	if mapKey := tie.mapKeyToRecord(); mapKey != nil {
		return r.w.tx.RecordReadKey(r.opts.RowSource, mapKey)
	}
	return nil
}

// probesMatchTie reports whether the probes hold for tie, for a lookahead,
// which decodes no more of an origin row than the probes read.
func (r *crossLinkTieResolver) probesMatchTie(tie originTie) (bool, error) {
	switch t := tie.(type) {
	case bitmapOriginTie:
		return r.probeRowID(t.rowID, nil)
	case rowOriginTie:
		need := probesOnlyNeed(len(r.origin.Def.Columns), r.lazyProbes)
		row, err := cells.New(r.w.tx, r.w.acct).DecodeRead(r.origin, t.rowKey, t.rowVal, need)
		if err != nil {
			return false, err
		}
		return r.probeValues(row.Values, nil)
	default:
		return false, fmt.Errorf("unexpected origin tie type %T", tie)
	}
}

func (r *crossLinkTieResolver) probeRowID(rowID ids.RowID, probeBytes *int64) (bool, error) {
	for _, p := range r.lazyProbes {
		ok, err := p.probeRowID(r.w.tx, r.w.acct, rowID, nil, probeBytes)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

func (r *crossLinkTieResolver) probeValues(values []types.Value, probeBytes *int64) (bool, error) {
	for _, p := range r.lazyProbes {
		ok, err := p.probeRowValues(r.w.tx, r.w.acct, values, probeBytes)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

func (r *crossLinkTieResolver) lookupOriginRow(rowID ids.RowID, pkBytes []byte) (rowKey, rowVal []byte, err error) {
	rowKey = make([]byte, len(r.originRowPrefix)+len(pkBytes))
	copy(rowKey, r.originRowPrefix)
	copy(rowKey[len(r.originRowPrefix):], pkBytes)
	rowVal, found, err := r.w.tx.Lookup(rowKey)
	if err != nil {
		return nil, nil, err
	}
	if !found {
		return nil, nil, fmt.Errorf("cross-link page scan on table %d: row ID %d points to missing table_row %x", r.origin.Def.ID, rowID, rowKey)
	}
	return rowKey, rowVal, nil
}

// processTie runs the probes on tie and passes its row to the sink when they
// hold. It decodes the origin row once: the probes of a row that the tie
// holds read the values of that decode.
func (r *crossLinkTieResolver) processTie(h *groupHeader, tie originTie) error {
	if r.w.mode == PageLookahead {
		return r.lookaheadTie(h, tie)
	}
	reader := cells.New(r.w.tx, r.w.acct)
	var probeBytes int64
	switch t := tie.(type) {
	case bitmapOriginTie:
		matched, err := r.probeRowID(t.rowID, &probeBytes)
		if err != nil {
			return err
		}
		if !matched {
			return r.skipUnmatchedTie(h, tie, nil, probeBytes)
		}
		rowKey, rowVal, err := r.lookupOriginRow(t.rowID, t.pkBytes)
		if err != nil {
			return err
		}
		row, err := r.out.decode(reader, r.origin, rowKey, rowVal, r.need)
		if err != nil {
			return err
		}
		rowSize := int(rowvalue.CountedSize(rowKey, rowVal))
		if err := r.w.take(h, t.mapBytes()+int64(rowSize)+probeBytes, t.mapBytes()+int64(len(rowKey)+len(rowVal))); err != nil {
			return err
		}
		if mapKey := tie.mapKeyToRecord(); mapKey != nil {
			if err := r.w.tx.RecordReadKey(r.opts.RowSource, mapKey); err != nil {
				return err
			}
		}
		if err := r.w.tx.RecordReadKey(r.opts.RowSource, rowKey); err != nil {
			return err
		}
		return r.sendTie(h, row, rowSize)
	case rowOriginTie:
		row, err := r.out.decode(reader, r.origin, t.rowKey, t.rowVal, r.need)
		if err != nil {
			return err
		}
		matched, err := r.probeValues(row.values(), &probeBytes)
		if err != nil {
			return err
		}
		if !matched {
			return r.skipUnmatchedTie(h, tie, row.values(), probeBytes)
		}
		rowSize := int(rowvalue.CountedSize(t.rowKey, t.rowVal))
		if err := r.w.take(h, int64(rowSize)+probeBytes, 0); err != nil {
			return err
		}
		return r.sendTie(h, row, rowSize)
	default:
		return fmt.Errorf("unexpected origin tie type %T", tie)
	}
}

func (r *crossLinkTieResolver) sendTie(h *groupHeader, row crossLinkRow, rowSize int) error {
	r.w.setLast(row.values(), h)
	r.emitted++
	mode, err := row.send(h.orderVal, rowSize)
	if err != nil {
		return err
	}
	r.w.mode = mode
	if mode == PageStop {
		return errPageStop
	}
	return nil
}

func (r *crossLinkTieResolver) skipUnmatchedTie(h *groupHeader, tie originTie, decodedValues []types.Value, probeBytes int64) error {
	var (
		rowKey, rowVal        []byte
		mapBytes              int64
		rowScanBytes, rowPass int64
	)
	switch t := tie.(type) {
	case bitmapOriginTie:
		mapBytes = t.mapBytes()
		if r.w.scanLimit.IsSome() {
			var err error
			rowKey, rowVal, err = r.lookupOriginRow(t.rowID, t.pkBytes)
			if err != nil {
				return err
			}
			rowScanBytes = rowvalue.CountedSize(rowKey, rowVal)
			rowPass = int64(len(rowKey) + len(rowVal))
		}
	case rowOriginTie:
		rowScanBytes = rowvalue.CountedSize(t.rowKey, t.rowVal)
	}
	if err := r.w.take(h, mapBytes+rowScanBytes+probeBytes, mapBytes+rowPass); err != nil {
		return err
	}
	if mapKey := tie.mapKeyToRecord(); mapKey != nil {
		if err := r.w.tx.RecordReadKey(r.opts.RowSource, mapKey); err != nil {
			return err
		}
	}
	var lastVals []types.Value
	if r.w.scanLimit.IsSome() {
		if decodedValues != nil {
			lastVals = decodedValues
		} else if rowKey != nil {
			row, err := cells.New(r.w.tx, r.w.acct).DecodeRead(r.origin, rowKey, rowVal, r.need)
			if err != nil {
				return err
			}
			lastVals = row.Values
		}
	}
	r.w.setLast(lastVals, h)
	return nil
}

// collectOriginTies converts target chunks in h (plus unset-link rows of S when
// h.isNull) into PK-sorted originTie items on S. extraScan is group-level scan
// bytes to charge to ScannedBytes; extraPass is the subset not yet passed to
// acct.Pass.
func (r *crossLinkTieResolver) collectOriginTies(h *groupHeader, chunks []crossLinkChunk, groupScope *account.Statement) (ties []originTie, extraScan, extraPass int64, err error) {
	targetBM := trackedbm.New(groupScope)
	defer targetBM.Release()
	for _, gc := range chunks {
		if err := targetBM.AddChunk(uint64(gc.chunkID), gc.data); err != nil {
			return nil, 0, 0, err
		}
	}
	var pullBytes int64
	targetPKs, err := extractPKsFromBitmap(r.w.tx, r.w.acct, groupScope, r.target, r.opts.Hop.TargetPKSource, targetBM, &pullBytes)
	if err != nil {
		return nil, 0, 0, err
	}
	targetBM.Release()

	needPKFilter := r.w.isBoundary(h.encVal)
	if !r.originHasBitmaps {
		ties, err = r.collectPKPrefixTies(targetPKs, needPKFilter, groupScope, &pullBytes)
		if err != nil {
			return nil, 0, 0, err
		}
		return ties, pullBytes, 0, nil
	}
	ties, skippedMapBytes, err := r.collectBitmapTies(h, targetPKs, needPKFilter, groupScope, &pullBytes)
	if err != nil {
		return nil, 0, 0, err
	}
	return ties, pullBytes + skippedMapBytes, skippedMapBytes, nil
}

func (r *crossLinkTieResolver) collectPKPrefixTies(targetPKs [][]types.Value, needPKFilter bool, groupScope *account.Statement, pullBytes *int64) ([]originTie, error) {
	tenantVal, err := tenantValue(r.origin)
	if err != nil {
		return nil, err
	}
	targetKeys, err := hopKeys(r.w.tx, r.w.acct, groupScope, r.opts.Hop, targetPKs, pullBytes)
	if err != nil {
		return nil, err
	}
	spans := make([]keyspace.Span, 0, len(targetKeys))
	for _, keyVals := range targetKeys {
		sp, ok, err := linkKeySpan(r.opts.Hop, tenantVal, keyVals)
		if err != nil {
			return nil, err
		}
		if ok {
			spans = append(spans, sp)
		}
	}
	slices.SortFunc(spans, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
	spans = slices.CompactFunc(spans, func(a, b keyspace.Span) bool { return bytes.Equal(a.Start, b.Start) })

	collector := newTieCollector(groupScope, r.w.pkDesc, r.tieCap())
	for _, sp := range spans {
		err := r.w.tx.Scan(r.opts.Hop.PKSource, sp.Start, sp.End, func(key, value []byte) error {
			n := int(rowvalue.CountedSize(key, value))
			if err := r.w.acct.Pass(len(key) + len(value)); err != nil {
				return err
			}
			_, _, pkBytes, err := tablekey.DecodeTableRowPrefix(key, r.origin.Def.TenantTypeID())
			if err != nil {
				return err
			}
			if needPKFilter && !r.w.pkPasses(pkBytes) {
				*pullBytes += int64(n)
				return nil
			}
			held := account.BitmapOrderEntryOverhead + n
			return collector.offer(pkBytes, held, func() originTie {
				return rowOriginTie{
					pkBytes: bytes.Clone(pkBytes),
					rowKey:  bytes.Clone(key),
					rowVal:  bytes.Clone(value),
				}
			})
		})
		if err != nil {
			return nil, err
		}
	}
	return collector.sorted(r.sortTies), nil
}

func (r *crossLinkTieResolver) collectBitmapTies(h *groupHeader, targetPKs [][]types.Value, needPKFilter bool, groupScope *account.Statement, pullBytes *int64) ([]originTie, int64, error) {
	originBM, err := pullBackHop(r.w.tx, r.w.acct, groupScope, r.opts.Hop, targetPKs, pullBytes)
	if err != nil {
		return nil, 0, err
	}
	defer originBM.Release()
	if h.isNull && r.opts.Hop.Nullable {
		if err := unionUnsetLinkRows(r.w.tx, r.w.acct, r.opts.Hop, originBM, pullBytes); err != nil {
			return nil, 0, err
		}
	}
	if r.whereBM != nil {
		if err := originBM.And(r.whereBM); err != nil {
			return nil, 0, err
		}
	}
	if originBM.IsEmpty() {
		return nil, 0, nil
	}

	collector := newTieCollector(groupScope, r.w.pkDesc, r.tieCap())
	var (
		skippedMapBytes int64
		gatherErr       error
	)
	addTie := func(rid ids.RowID, mapKey, pkBytes []byte) error {
		mb := int64(len(mapKey) + len(pkBytes))
		if needPKFilter && !r.w.pkPasses(pkBytes) {
			if err := r.w.tx.RecordReadKey(r.opts.RowSource, mapKey); err != nil {
				return err
			}
			skippedMapBytes += mb
			return nil
		}
		held := account.BitmapOrderEntryOverhead + len(mapKey) + len(pkBytes)
		return collector.offer(pkBytes, held, func() originTie {
			return bitmapOriginTie{
				rowID:   rid,
				mapKey:  mapKey,
				pkBytes: bytes.Clone(pkBytes),
			}
		})
	}
	forEachKV := func(iter func(func(uint64) bool)) error {
		iter(func(raw uint64) bool {
			rid := ids.RowID(raw)
			mapKey, pkBytes, err := r.w.lookupPK(r.origin.Def.ID, r.originKT, rid, "cross-link page scan")
			if err != nil {
				gatherErr = err
				return false
			}
			if err := addTie(rid, mapKey, pkBytes); err != nil {
				gatherErr = err
				return false
			}
			return true
		})
		return gatherErr
	}
	colOpt, err := r.ensureColumnar()
	if err != nil {
		return nil, 0, err
	}
	col, ok := colOpt.Get()
	if !ok {
		if err := forEachKV(originBM.ForEach); err != nil {
			return nil, 0, err
		}
		return collector.sorted(r.sortTies), skippedMapBytes, nil
	}
	rawBytes := int(originBM.ByteSize())
	if err := groupScope.Hold(rawBytes); err != nil {
		return nil, 0, err
	}
	rawBM := originBM.Clone()
	fileBM, kvBM, err := col.scan.FilterInFiles(col.tenant, r.originRowPrefix, rawBM)
	if err != nil {
		groupScope.ReleaseBytes(rawBytes)
		return nil, 0, err
	}
	splitBytes := int(fileBM.ByteSize() + kvBM.ByteSize())
	// Charge fileBM and kvBM before releasing rawBytes and originBM so peak
	// memory reflects their coexistence during FilterInFiles.
	if err := groupScope.Hold(splitBytes); err != nil {
		groupScope.ReleaseBytes(rawBytes)
		return nil, 0, err
	}
	groupScope.ReleaseBytes(rawBytes)
	originBM.Release()
	defer groupScope.ReleaseBytes(splitBytes)

	minID, maxID := col.tenant.SealedRange()
	for _, g := range col.groups {
		if !fileBM.HasAnyInRange(uint64(max(g.Span.MinRowID, minID)), uint64(min(g.Span.MaxRowID, maxID))) {
			continue
		}
		if err := col.scan.ReadPKs(col.tenant, g, fileBM, func(rid ids.RowID, pkBytes []byte) error {
			mapKey, err := tablekey.RowIdMapKey(r.origin.Def.ID, r.originKT, rid)
			if err != nil {
				return err
			}
			return addTie(rid, mapKey, pkBytes)
		}); err != nil {
			return nil, 0, err
		}
	}
	if err := forEachKV(kvBM.ForEach); err != nil {
		return nil, 0, err
	}
	return collector.sorted(r.sortTies), skippedMapBytes, nil
}

func (r *crossLinkTieResolver) sortTies(ties []originTie) {
	slices.SortFunc(ties, func(a, b originTie) int {
		c := bytes.Compare(a.pk(), b.pk())
		if r.w.pkDesc {
			return -c
		}
		return c
	})
}
