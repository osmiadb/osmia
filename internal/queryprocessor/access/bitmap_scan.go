package access

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// BitmapScanOptions configures ScanBitmap.
type BitmapScanOptions struct {
	// Where is the 3-valued bitmap predicate producing candidate row IDs, or
	// nil when LazyLinks supplies all filtering.
	Where BitmapPredicate
	// LazyLinks holds top-level AND cross-link predicates evaluated adaptively
	// by comparing |B_local| vs |B_target|.
	LazyLinks []AdaptiveLinkPred
	// OrderByKey scans the range KeyRange of the primary key or of a UNIQUE
	// constraint in the order of the key (descending when OrderPKDesc is
	// true), intersecting with the candidate bitmap and lazy link probes,
	// and records the reads of the key through KeySource. A scan in the
	// order of a UNIQUE constraint passes over its entries that hold NULL:
	// no row of the scan holds NULL in the columns of the constraint.
	OrderByKey  bool
	OrderPKDesc bool
	KeyRange    Range
	KeySource   catalog.ReadSource
	// PKSource attributes the reads of table_row of a cross-link scan of a
	// table without bitmap indexes.
	PKSource catalog.ReadSource
	// RowSource attributes row_id_map, table_row, and 0x01 point reads of a
	// row for OCC.
	RowSource catalog.ReadSource
	// Columns holds the positions of the columns that the caller reads, or is
	// nil for every column. When the keys of the scan hold each of them, a
	// row holds their values and NULL in each other column, and the scan
	// reads no table_row (cover.go).
	Columns []int
	// Columnar, when it is not nil, reads the rows of the candidates from
	// the columnar projection, for a scan that reads the rows (colscan.go). Its Columns are the Columns of the scan.
	Columnar *ColumnarScan
	// Unordered is true when the caller does not need the rows in the order
	// of their Row IDs: the scan can then read many candidates of the KV
	// Store in the order of the keys of the rows.
	Unordered bool
}

// compareEncodedBitmapValues orders two ascending encoded_val slices (0x01 for
// NULL, or 0x00 || order_preserving_bytes for non-NULL) according to desc and
// nullsFirst.
func compareEncodedBitmapValues(a, b []byte, desc, nullsFirst bool) int {
	aNull := len(a) == 1 && a[0] == 0x01
	bNull := len(b) == 1 && b[0] == 0x01
	if aNull || bNull {
		if aNull && bNull {
			return 0
		}
		if aNull {
			if nullsFirst {
				return -1
			}
			return 1
		}
		if nullsFirst {
			return 1
		}
		return -1
	}
	c := bytes.Compare(a, b)
	if desc {
		return -c
	}
	return c
}

// ScanBitmap evaluates opts.Where via EvalBitmap, and maps the candidate row
// IDs row_id -> pk -> table_row via row_id_map, in the order of the row IDs,
// or of the primary key for OrderByKey. A scan in the order of bitmap
// indexes reads through ScanBitmapPage. When the keys
// of the scan hold every column of opts.Columns, it gives each row from them
// instead, and fn gets the bytes of the keys that the scan read for the row.
func ScanBitmap(tx Reader, acct *account.Statement, t Table, opts BitmapScanOptions, fn func(row Row, size int) (bool, error)) error {
	if opts.Where == nil && len(opts.LazyLinks) == 0 && !opts.OrderByKey {
		return fmt.Errorf("bitmap scan on table %d: Where expression is nil", t.Def.ID)
	}
	if t.EveryTenant() {
		return fmt.Errorf("bitmap scan on table %d: tenanted table requires a tenant ID", t.Def.ID)
	}
	// Source table without bitmap indexes (e.g., PK-prefix LINK cross-link WHERE):
	// handle OrderByKey via ScanPage (with 0-bitmap lazy probes) or pull back small
	// targets into PK-prefix spans / stream table_row lazily.
	if !catalog.HasBitmapIndexes(t.Def) {
		if opts.OrderByKey {
			src := opts.KeySource
			if src == nil {
				src = opts.RowSource
			}
			_, err := ScanPage(tx, acct, t, opts.KeyRange, src, PageScanOptions{
				Reverse:    opts.OrderPKDesc,
				LazyLinks:  opts.LazyLinks,
				ScanLimit:  PageScanNoLimit,
				NonNullKey: opts.KeyRange.Key.Kind == catalog.UniqueKeyKind,
			}, func(row Row, size int) (PageAction, error) {
				more, err := fn(row, size)
				if err != nil || !more {
					return PageStop, err
				}
				return PageContinue, nil
			})
			return err
		}
		return scanNoBitmapCrossLink(tx, acct, t, opts, fn)
	}
	if opts.OrderByKey {
		src := opts.KeySource
		if src == nil {
			src = opts.RowSource
		}
		_, err := ScanPage(tx, acct, t, opts.KeyRange, src, PageScanOptions{
			Reverse:    opts.OrderPKDesc,
			Where:      opts.Where,
			LazyLinks:  opts.LazyLinks,
			ScanLimit:  PageScanNoLimit,
			NonNullKey: opts.KeyRange.Key.Kind == catalog.UniqueKeyKind,
		}, func(row Row, size int) (PageAction, error) {
			more, err := fn(row, size)
			if err != nil || !more {
				return PageStop, err
			}
			return PageContinue, nil
		})
		return err
	}

	kt, err := keyTenant(t.Def, t.Tenant)
	if err != nil {
		return err
	}
	tableID := t.Def.ID
	rowPrefix, err := tablekey.TableRowPrefix(tableID, kt)
	if err != nil {
		return err
	}

	adaptScope := acct.Scope()
	defer adaptScope.Release()
	st, err := prepareAdaptiveLinks(tx, acct, adaptScope, t, opts.Where, opts.LazyLinks)
	if err != nil {
		return err
	}
	defer st.release()
	if st.empty {
		return nil
	}

	var cover *bitmapCover
	if len(st.probes) == 0 {
		cover, err = newBitmapCover(t, kt, opts.Columns, opts.Where, nil)
		if err != nil {
			return err
		}
	}
	fetchAndEmit := func(rowID uint64) (bool, error) {
		if cover != nil {
			row, size, err := cover.row(tx, opts.RowSource, rowID, nil, nil)
			if err != nil {
				return false, err
			}
			if err := acct.Pass(size); err != nil {
				return false, err
			}
			return fn(row, size)
		}
		mapKey, err := tablekey.RowIdMapKey(tableID, kt, ids.RowID(rowID))
		if err != nil {
			return false, err
		}
		pkBytes, found, err := tx.Get(opts.RowSource, mapKey)
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("bitmap scan on table %d: row ID %d missing from row_id_map", t.Def.ID, rowID)
		}
		rowKey := make([]byte, len(rowPrefix)+len(pkBytes))
		copy(rowKey, rowPrefix)
		copy(rowKey[len(rowPrefix):], pkBytes)

		rowVal, found, err := tx.Get(opts.RowSource, rowKey)
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("bitmap scan on table %d: row ID %d points to missing table_row %x", t.Def.ID, rowID, rowKey)
		}
		size := len(rowKey) + len(rowVal)
		if err := acct.Pass(size); err != nil {
			return false, err
		}
		values, rid, err := t.DecodeRowWithID(rowKey, rowVal)
		if err != nil {
			return false, err
		}
		return fn(Row{Values: values, key: rowKey, rowID: rid}, size)
	}

	// No local candidate bitmap (S had no local filter and all cross-links chose
	// the lazy-probe branch because |B_target| > crossLinkNoLocalPullLimit):
	// stream from the first probe's own link key so physical KV reads match
	// static EXPLAIN and stop at LIMIT.
	if st.localBM == nil {
		return streamLazyLinkOrigin(tx, acct, t, kt, st.probes, fetchAndEmit, fn)
	}

	probesMatchRowID := func(rowID uint64) (bool, error) {
		for _, p := range st.probes {
			ok, err := p.probeRowID(tx, acct, rowID, nil, nil)
			if err != nil || !ok {
				return false, err
			}
		}
		return true, nil
	}

	if cover == nil && opts.Columnar != nil {
		return scanBitmapColumnar(tx, acct, t, kt, opts, st.localBM.bm, probesMatchRowID, fetchAndEmit, fn)
	}
	var loopErr error
	st.localBM.bm.ForEach(func(rowID uint64) bool {
		ok, err := probesMatchRowID(rowID)
		if err != nil {
			loopErr = err
			return false
		}
		if !ok {
			return true
		}
		more, err := fetchAndEmit(rowID)
		if err != nil {
			loopErr = err
			return false
		}
		return more
	})
	return loopErr
}

// streamLazyLinkOrigin streams candidate rows of table t directly from the
// first lazy probe's own link key (the table_row of a PK-prefix link or of a
// link whose first constituent column other than the tenant column is the
// sole primary key column, or else that column's 0x00 forward index) when t
// has no local bitmap filter and every
// cross-link chose the lazy-probe branch. It records a single half-open OCC
// span up to the stopped key and halts immediately when fn returns false.
func streamLazyLinkOrigin(
	tx Reader,
	acct *account.Statement,
	t Table,
	kt keyspace.Tenant,
	probes []*lazyLinkProbe,
	fetchAndEmit func(rowID uint64) (bool, error),
	fn func(row Row, size int) (bool, error),
) error {
	p0 := probes[0]
	hop0 := p0.hops[0]
	tableID := t.Def.ID

	keyIdx := slices.IndexFunc(hop0.Cols, func(c scanplan.LinkCol[catalog.ReadSource]) bool { return !c.IsTenant() })
	if hop0.PKPrefix || (keyIdx >= 0 && hop0.Cols[keyIdx].IsSolePK()) {
		fullSpan, err := tablekey.TableRowSpan(tableID, kt.Scope())
		if err != nil {
			return err
		}
		var (
			stopped        bool
			lastTouchedKey []byte
		)
		scanErr := tx.LookupRange(fullSpan.Start, fullSpan.End, func(key, value []byte) error {
			lastTouchedKey = bytes.Clone(key)
			size := len(key) + len(value)
			if err := acct.Pass(size); err != nil {
				return err
			}
			values, rowID, err := t.DecodeRowWithID(key, value)
			if err != nil {
				return err
			}
			for _, p := range probes {
				ok, err := p.probeRowValues(tx, acct, values, nil)
				if err != nil {
					return err
				}
				if !ok {
					return nil
				}
			}
			more, err := fn(Row{Values: values, key: bytes.Clone(key), rowID: rowID}, size)
			if err != nil {
				return err
			}
			if !more {
				stopped = true
				return errPageStop
			}
			return nil
		})
		if scanErr != nil && !errors.Is(scanErr, errPageStop) {
			return scanErr
		}
		if !stopped {
			return tx.RecordReadRange(hop0.PKSource, fullSpan.Start, fullSpan.End)
		}
		if lastTouchedKey != nil {
			return tx.RecordReadRange(hop0.PKSource, fullSpan.Start, keyAfter(lastTouchedKey))
		}
		return nil
	}

	// Stream hop0.Cols[keyIdx]'s 0x00 forward index. When it is the only
	// constituent column other than the tenant column, probe each distinct
	// target key ONCE per 0x00 value group before fetching any row_id_map or
	// table_row on t.
	if keyIdx < 0 {
		return fmt.Errorf("stream lazy link on table %d: the link %q has no column other than the tenant column and is not covered by the primary key", t.Def.ID, hop0.Link.Name)
	}
	col0 := hop0.Cols[keyIdx]
	singleKey := !slices.ContainsFunc(hop0.Cols[keyIdx+1:], func(c scanplan.LinkCol[catalog.ReadSource]) bool { return !c.IsTenant() })
	idxCol0, ok := linkColIndex(col0)
	if !ok {
		return fmt.Errorf("stream lazy link on table %d: the link %q leading column %d has no bitmap index", t.Def.ID, hop0.Link.Name, col0.ColPos)
	}
	spec, err := bitmapIndexByID(t.Def, idxCol0.Key.ID)
	if err != nil {
		return err
	}
	valKind, ok := keyKinds[spec.colType.ValueType().Kind()]
	if !ok {
		return fmt.Errorf("stream lazy link on table %d: unsupported column type %s", t.Def.ID, spec.colType)
	}
	var spans []keyspace.Span
	if p0.unset && hop0.Nullable {
		nullSp, err := tablekey.BitmapForwardValueSpan(tableID, spec.id, kt, tablekey.BitmapNull())
		if err != nil {
			return err
		}
		spans = append(spans, nullSp)
	}
	nonNullSp, err := tablekey.BitmapForwardRangeSpan(tableID, spec.id, kt, nil, nil)
	if err != nil {
		return err
	}
	spans = append(spans, nonNullSp)

	for _, sp := range spans {
		var (
			stopped        bool
			lastTouchedKey []byte
		)
		scanErr := tx.LookupRange(sp.Start, sp.End, func(key, value []byte) error {
			lastTouchedKey = bytes.Clone(key)
			if err := acct.Pass(len(key) + len(value)); err != nil {
				return err
			}
			_, _, _, bv, chunkID, err := tablekey.DecodeBitmapForwardKey(key, ids.TenantTypeID(t.Def.TenantTypeID()), valKind)
			if err != nil {
				return err
			}
			var colVal types.Value
			if bv.IsNull() {
				colVal = types.Null()
			} else {
				colVal, err = keyValueOf(spec.colType, bv.Value())
				if err != nil {
					return err
				}
			}
			if singleKey {
				vals := make([]types.Value, len(hop0.Cols))
				for i, c := range hop0.Cols {
					vals[i] = p0.tenantVal
					if !c.IsTenant() {
						vals[i] = colVal
					}
				}
				ok, err := p0.probeFirstHopVals(tx, acct, vals, nil)
				if err != nil {
					return err
				}
				if !ok {
					return nil
				}
			}
			ch, err := bitmap.DecodeChunk(value)
			if err != nil {
				return err
			}
			var loopErr error
			ch.ForEach(func(off uint16) bool {
				rid := tablekey.BitmapRowID(chunkID, off)
				startProbe := 0
				if singleKey {
					startProbe = 1
				}
				for pi := startProbe; pi < len(probes); pi++ {
					var known *types.Value
					if pi == 0 {
						known = &colVal
					}
					ok, err := probes[pi].probeRowID(tx, acct, uint64(rid), known, nil)
					if err != nil {
						loopErr = err
						return false
					}
					if !ok {
						return true
					}
				}
				more, err := fetchAndEmit(uint64(rid))
				if err != nil {
					loopErr = err
					return false
				}
				if !more {
					stopped = true
					loopErr = errPageStop
					return false
				}
				return true
			})
			return loopErr
		})
		if scanErr != nil && !errors.Is(scanErr, errPageStop) {
			return scanErr
		}
		if !stopped {
			if err := tx.RecordReadRange(idxCol0.Source, sp.Start, sp.End); err != nil {
				return err
			}
			continue
		}
		if lastTouchedKey != nil {
			if err := tx.RecordReadRange(idxCol0.Source, sp.Start, keyAfter(lastTouchedKey)); err != nil {
				return err
			}
		}
		return nil
	}
	return nil
}

// scanNoBitmapCrossLink executes a cross-link scan on a source table t that
// has no bitmap indexes (!HasBitmapIndexes(t.Def)), where the first hop is a
// primary-key prefix of t. Small targets pull back into sorted table_row prefix
// spans; large targets stream table_row with memoized PeekRowID probes and stop
// immediately on LIMIT.
func scanNoBitmapCrossLink(tx Reader, acct *account.Statement, t Table, opts BitmapScanOptions, fn func(row Row, size int) (bool, error)) error {
	kt, err := keyTenant(t.Def, t.Tenant)
	if err != nil {
		return err
	}
	scope := acct.Scope()
	defer scope.Release()

	fallbackSrc := opts.PKSource
	if fallbackSrc == nil {
		fallbackSrc = opts.RowSource
	}

	type evaluated struct {
		pred      AdaptiveLinkPred
		targetBM  *trackedBitmap
		uniquePKs [][]types.Value
		card      uint64
		isUnique  bool
	}
	evals := make([]evaluated, 0, len(opts.LazyLinks))
	cleanup := func() {
		for _, el := range evals {
			el.targetBM.release()
		}
	}
	defer cleanup()

	for _, pred := range opts.LazyLinks {
		lastHop := pred.Link.Hops[len(pred.Link.Hops)-1]
		target := lastHop.Target
		var (
			el    evaluated
			skip  bool
			empty bool
		)
		err := MatchLinkTarget(pred.Link.Target, LinkTargetCases[error]{
			AllRows: func(AllRowsTargetPred) error {
				skip = true
				return nil
			},
			Unique: func(t UniqueTargetPred) error {
				truePKs, falsePKs, err := evalUniqueTargetPKs(tx, acct, scope, target, t, !pred.Not, pred.Not, nil)
				if err != nil {
					return err
				}
				pks := truePKs
				if pred.Not {
					pks = falsePKs
				}
				if len(pks) == 0 && (!pred.unsetMatches() || !anyHopNullable(pred.Link.Hops)) {
					empty = true
					return nil
				}
				el = evaluated{pred: pred, uniquePKs: pks, card: uint64(len(pks)), isUnique: true}
				return nil
			},
			Bitmap: func(t BitmapTargetPred) error {
				if isAllRows(t.Expr) {
					skip = true
					return nil
				}
				pair, err := evalBitmapPairOnTable(tx, acct, scope, target, t.Expr, !pred.Not, pred.Not, nil)
				if err != nil {
					return err
				}
				bm := pair.trueBM
				if pred.Not {
					bm = pair.falseBM
				}
				card := uint64(0)
				if bm != nil {
					card = bm.bm.Cardinality()
				}
				if card == 0 && (!pred.unsetMatches() || !anyHopNullable(pred.Link.Hops)) {
					bm.release()
					empty = true
					return nil
				}
				el = evaluated{pred: pred, targetBM: bm, card: card}
				return nil
			},
		})
		if err != nil {
			return err
		}
		if empty {
			return nil
		}
		if skip {
			continue
		}
		evals = append(evals, el)
	}

	// If every cross-link predicate degraded to AllRows (or none present),
	// stream t's table_row directly for residual WHERE evaluation.
	if len(evals) == 0 {
		fullSpan, err := tablekey.TableRowSpan(t.Def.ID, kt.Scope())
		if err != nil {
			return err
		}
		var stopped bool
		var lastTouchedKey []byte
		visit := func(key, value []byte) error {
			lastTouchedKey = bytes.Clone(key)
			size := len(key) + len(value)
			if err := acct.Pass(size); err != nil {
				return err
			}
			values, rowID, err := t.DecodeRowWithID(key, value)
			if err != nil {
				return err
			}
			more, err := fn(Row{Values: values, key: bytes.Clone(key), rowID: rowID}, size)
			if err != nil {
				return err
			}
			if !more {
				stopped = true
				return errPageStop
			}
			return nil
		}
		var scanErr error
		if opts.OrderPKDesc {
			scanErr = tx.LookupRangeReverse(fullSpan.Start, fullSpan.End, visit)
		} else {
			scanErr = tx.LookupRange(fullSpan.Start, fullSpan.End, visit)
		}
		if scanErr != nil && !errors.Is(scanErr, errPageStop) {
			return scanErr
		}
		if !stopped {
			return tx.RecordReadRange(fallbackSrc, fullSpan.Start, fullSpan.End)
		}
		if lastTouchedKey != nil {
			if opts.OrderPKDesc {
				return tx.RecordReadRange(fallbackSrc, lastTouchedKey, fullSpan.End)
			}
			return tx.RecordReadRange(fallbackSrc, fullSpan.Start, keyAfter(lastTouchedKey))
		}
		return nil
	}

	// Pick the most selective single-hop/multi-hop predicate as driver.
	bestIdx := 0
	for i := 1; i < len(evals); i++ {
		if (evals[i].isUnique && !evals[bestIdx].isUnique) || (evals[i].isUnique == evals[bestIdx].isUnique && evals[i].card < evals[bestIdx].card) {
			bestIdx = i
		}
	}
	driver := evals[bestIdx]
	driverHop0 := driver.pred.Link.Hops[0]

	// Build lazy probes for all remaining predicates.
	var probes []*lazyLinkProbe
	defer func() {
		for _, p := range probes {
			p.release()
		}
	}()
	addProbe := func(i int) error {
		el := evals[i]
		if el.isUnique {
			p, err := newLazyLinkUniqueProbe(scope, el.pred.Link.Hops, el.uniquePKs, el.pred.unsetMatches(), el.pred.Not)
			if err != nil {
				return err
			}
			probes = append(probes, p)
			return nil
		}
		p, err := newLazyLinkProbe(scope, el.pred.Link.Hops, el.targetBM, el.pred.unsetMatches(), el.pred.Not)
		evals[i].targetBM = nil
		if err != nil {
			return err
		}
		probes = append(probes, p)
		return nil
	}

	canPullDriver := driverHop0.PKPrefix && (driver.isUnique || driver.card <= crossLinkNoLocalPullLimit) && len(driver.pred.Link.Hops) == 1 && !driverHop0.Nullable
	if canPullDriver {
		for i := range evals {
			if i == bestIdx {
				continue
			}
			if err := addProbe(i); err != nil {
				return err
			}
		}
		pks := driver.uniquePKs
		if !driver.isUnique {
			var err error
			pks, err = extractPKsFromBitmap(tx, acct, scope, driverHop0.Target, driverHop0.TargetPKSource, driver.targetBM.bm, nil)
			if err != nil {
				return err
			}
		}
		pks, err := hopKeys(tx, acct, scope, driverHop0, pks, nil)
		if err != nil {
			return err
		}
		tenantVal, err := t.tenantValue()
		if err != nil {
			return err
		}
		spans := make([]keyspace.Span, 0, len(pks))
		for _, pkVals := range pks {
			sp, ok, err := linkKeySpan(driverHop0, tenantVal, pkVals)
			if err != nil {
				return err
			}
			if ok {
				spans = append(spans, sp)
			}
		}
		slices.SortFunc(spans, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
		spans = slices.CompactFunc(spans, func(a, b keyspace.Span) bool { return bytes.Equal(a.Start, b.Start) })
		if opts.OrderPKDesc {
			slices.Reverse(spans)
		}
		for _, sp := range spans {
			var stopped bool
			var lastTouchedKey []byte
			visit := func(key, value []byte) error {
				lastTouchedKey = bytes.Clone(key)
				size := len(key) + len(value)
				if err := acct.Pass(size); err != nil {
					return err
				}
				values, rowID, err := t.DecodeRowWithID(key, value)
				if err != nil {
					return err
				}
				for _, p := range probes {
					ok, err := p.probeRowValues(tx, acct, values, nil)
					if err != nil {
						return err
					}
					if !ok {
						return nil
					}
				}
				more, err := fn(Row{Values: values, key: bytes.Clone(key), rowID: rowID}, size)
				if err != nil {
					return err
				}
				if !more {
					stopped = true
					return errPageStop
				}
				return nil
			}
			var scanErr error
			if opts.OrderPKDesc {
				scanErr = tx.LookupRangeReverse(sp.Start, sp.End, visit)
			} else {
				scanErr = tx.LookupRange(sp.Start, sp.End, visit)
			}
			if scanErr != nil && !errors.Is(scanErr, errPageStop) {
				return scanErr
			}
			if !stopped {
				if err := tx.RecordReadRange(driverHop0.PKSource, sp.Start, sp.End); err != nil {
					return err
				}
				continue
			}
			if lastTouchedKey != nil {
				if opts.OrderPKDesc {
					return tx.RecordReadRange(driverHop0.PKSource, lastTouchedKey, sp.End)
				}
				return tx.RecordReadRange(driverHop0.PKSource, sp.Start, keyAfter(lastTouchedKey))
			}
			return nil
		}
		return nil
	}

	// Large target or multi-hop on 0-bitmap source: stream table_row with lazy probes.
	for i := range evals {
		if err := addProbe(i); err != nil {
			return err
		}
	}
	fullSpan, err := tablekey.TableRowSpan(t.Def.ID, kt.Scope())
	if err != nil {
		return err
	}
	var stopped bool
	var lastTouchedKey []byte
	visit := func(key, value []byte) error {
		lastTouchedKey = bytes.Clone(key)
		size := len(key) + len(value)
		if err := acct.Pass(size); err != nil {
			return err
		}
		values, rowID, err := t.DecodeRowWithID(key, value)
		if err != nil {
			return err
		}
		for _, p := range probes {
			ok, err := p.probeRowValues(tx, acct, values, nil)
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
		}
		more, err := fn(Row{Values: values, key: bytes.Clone(key), rowID: rowID}, size)
		if err != nil {
			return err
		}
		if !more {
			stopped = true
			return errPageStop
		}
		return nil
	}
	var scanErr error
	if opts.OrderPKDesc {
		scanErr = tx.LookupRangeReverse(fullSpan.Start, fullSpan.End, visit)
	} else {
		scanErr = tx.LookupRange(fullSpan.Start, fullSpan.End, visit)
	}
	if scanErr != nil && !errors.Is(scanErr, errPageStop) {
		return scanErr
	}
	if !stopped {
		return tx.RecordReadRange(driverHop0.PKSource, fullSpan.Start, fullSpan.End)
	}
	if lastTouchedKey != nil {
		if opts.OrderPKDesc {
			return tx.RecordReadRange(driverHop0.PKSource, lastTouchedKey, fullSpan.End)
		}
		return tx.RecordReadRange(driverHop0.PKSource, fullSpan.Start, keyAfter(lastTouchedKey))
	}
	return nil
}
