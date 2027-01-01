package access

import (
	"bytes"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/cells"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colscan"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/trackedbm"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/opt"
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
	KeyRange    Selection
	KeySource   catalog.ReadSource
	// PKSource attributes the reads of table_row of a cross-link scan of a
	// table without bitmap indexes.
	PKSource catalog.ReadSource
	// RowSource attributes row_id_map, table_row, and 0x01 point reads of a
	// row for OCC.
	RowSource catalog.ReadSource
	// Columns holds the positions of the columns that the caller reads, or is
	// nil for every column. When the keys of the scan hold each of them, a
	// Row holds their values and NULL in each other column, and the scan
	// reads no table_row (cover.go).
	Columns []int
	// Columnar, when it is not nil, reads the rows of the candidates from
	// the columnar projection, for a scan that reads the rows (access/colscan). Its Columns are the Columns of the scan.
	Columnar *colscan.Options
	// Unordered is true when the caller does not need the rows in the order
	// of their codec.Row IDs: the scan can then read many candidates of the KV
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

// pkOrderOpts controls small-match PK-sorted bitmap execution in scanBitmap.
type pkOrderOpts struct {
	sortSmall bool
	afterPK   opt.Val[[]byte]
}

// pkOrderBitmapSortLimit bounds the bitmap cardinality for which
// scanBitmapSortedPK resolves and sorts primary keys directly from row_id_map
// instead of streaming table_row in PK order.
const pkOrderBitmapSortLimit uint64 = 4096

// afterPKClipLower returns the exclusive KV lower bound strictly past afterPK
// for an ascending primary-key scan, or no value when no clipping applies.
func afterPKClipLower(t codec.Table, keyRange Selection, reverse bool, afterPKOpt opt.Val[[]byte]) (opt.Val[[]byte], error) {
	var none opt.Val[[]byte]
	afterPK, hasAfter := afterPKOpt.Get()
	if !hasAfter || reverse || keyRange.selectionKey().Kind() != catalog.PrimaryKeyKind {
		return none, nil
	}
	kt, err := codec.KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return none, err
	}
	lastKey, err := codec.TableRowKeyFromPK(t.Def.ID, kt, afterPK)
	if err != nil {
		return none, err
	}
	return opt.Some(codec.KeyAfter(lastKey)), nil
}

// ScanBitmap evaluates opts.Where via EvalBitmap, and maps the candidate row
// IDs row_id -> pk -> table_row via row_id_map, in the order of the row IDs,
// or of the primary key for OrderByKey. A scan in the order of bitmap
// indexes reads through ScanBitmapPage. When the keys
// of the scan hold every column of opts.Columns, it gives each row from them
// instead, and fn gets the bytes of the keys that the scan read for the row.
func ScanBitmap(tx source.ScanSource, acct *account.Statement, t codec.Table, need codec.Need, opts BitmapScanOptions, fn func(row codec.Row, size int) (bool, error)) error {
	return scanBitmap(tx, acct, t, need, opts, pkOrderOpts{}, anyRowSink{fn: fn})
}

func scanBitmap(tx source.ScanSource, acct *account.Statement, t codec.Table, need codec.Need, opts BitmapScanOptions, pkOpts pkOrderOpts, out rowSink) error {
	if opts.Where == nil && len(opts.LazyLinks) == 0 && !opts.OrderByKey {
		return fmt.Errorf("bitmap scan on table %d: Where expression is nil", t.Def.ID)
	}
	if t.EveryTenant() {
		return fmt.Errorf("bitmap scan on table %d: tenanted table requires a tenant ID", t.Def.ID)
	}
	// Source table without bitmap indexes (e.g., PK-prefix LINK cross-link WHERE):
	// handle OrderByKey via ScanPage (with 0-bitmap lazy probes) or pull back small
	// targets into PK-prefix spans / stream table_row lazily.
	if !catalog.HasPublicBitmapIndexes(t.Def) {
		if opts.OrderByKey {
			src := opts.KeySource
			if src == nil {
				src = opts.RowSource
			}
			keyRange := opts.KeyRange
			if keyRange == nil {
				keyRange = Range{Key: catalog.PKKey()}
			}
			clipLower, err := afterPKClipLower(t, keyRange, opts.OrderPKDesc, pkOpts.afterPK)
			if err != nil {
				return err
			}
			_, err = scanPage(tx, acct, t, keyRange, need, src, PageScanOptions{
				Reverse:    opts.OrderPKDesc,
				LazyLinks:  opts.LazyLinks,
				ScanLimit:  UnlimitedPageScan(),
				NonNullKey: keyRange.selectionKey().Kind() == catalog.UniqueKeyKind,
			}, pageInternalOpts{clipLower: clipLower}, out.pageSink())
			return err
		}
		return scanNoBitmapCrossLink(tx, acct, t, need, opts, out)
	}
	if opts.OrderByKey {
		src := opts.KeySource
		if src == nil {
			src = opts.RowSource
		}
		keyRange := opts.KeyRange
		if keyRange == nil {
			keyRange = Range{Key: catalog.PKKey()}
		}
		clipLower, err := afterPKClipLower(t, keyRange, opts.OrderPKDesc, pkOpts.afterPK)
		if err != nil {
			return err
		}
		internal := pageInternalOpts{clipLower: clipLower}
		if pkOpts.sortSmall && opts.Where != nil && len(opts.LazyLinks) == 0 && !opts.OrderPKDesc {
			if rng, isRange := keyRange.(Range); isRange && rng.selectionKey().Kind() == catalog.PrimaryKeyKind && len(rng.Columns) == 0 {
				adaptScope := acct.Scope()
				defer adaptScope.Release()
				var adaptBytes int64
				defer func() {
					acct.AddScanBytes(uint64(adaptBytes))
				}()
				st, err := prepareAdaptiveLinks(tx, acct, adaptScope, t, opts.Where, nil, &adaptBytes)
				if err != nil {
					return err
				}
				defer st.release()
				if st.empty {
					return nil
				}
				if st.localBM != nil && st.localBM.Cardinality() <= pkOrderBitmapSortLimit {
					done, err := scanBitmapSortedPK(tx, acct, t, need, opts, st.localBM, pkOpts.afterPK, out)
					if err != nil || done {
						return err
					}
				}
				if st.localBM != nil {
					internal.whereBM = st.localBM
				}
			}
		}
		_, err = scanPage(tx, acct, t, keyRange, need, src, PageScanOptions{
			Reverse:    opts.OrderPKDesc,
			Where:      opts.Where,
			LazyLinks:  opts.LazyLinks,
			ScanLimit:  UnlimitedPageScan(),
			NonNullKey: keyRange.selectionKey().Kind() == catalog.UniqueKeyKind,
		}, internal, out.pageSink())
		return err
	}

	kt, err := codec.KeyTenant(t.Def, t.Tenant)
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
	var adaptBytes int64
	defer func() {
		acct.AddScanBytes(uint64(adaptBytes))
	}()
	st, err := prepareAdaptiveLinks(tx, acct, adaptScope, t, opts.Where, opts.LazyLinks, &adaptBytes)
	if err != nil {
		return err
	}
	defer st.release()
	if st.empty {
		return nil
	}

	var (
		cover  *bitmapCover
		anyOut anyRowSink
		isAny  bool
	)
	if anyOut, isAny = out.(anyRowSink); isAny && len(st.probes) == 0 {
		cover, err = newBitmapCover(t, kt, opts.Columns, opts.Where, nil)
		if err != nil {
			return err
		}
	}
	rowSource := opts.RowSource
	if st.driverSource != nil {
		rowSource = st.driverSource
	} else if st.localBM == nil && len(st.probes) > 0 && st.probes[0].hops[0].FallbackSource != nil {
		rowSource = st.probes[0].hops[0].FallbackSource
	}
	rowNeed := probeNeed(len(t.Def.Columns), need, st.probes)
	reader := cells.New(tx, acct)
	fetchAndEmit := func(rowID ids.RowID) (bool, error) {
		if cover != nil {
			row, size, err := cover.row(tx, rowSource, rowID, nil, nil)
			if err != nil {
				return false, err
			}
			if err := acct.Pass(size); err != nil {
				return false, err
			}
			acct.AddScanBytes(uint64(size))
			return anyOut.sendRow(row, size)
		}
		mapKey, err := tablekey.RowIdMapKey(tableID, kt, rowID)
		if err != nil {
			return false, err
		}
		pkBytes, found, err := tx.Get(rowSource, mapKey)
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("bitmap scan on table %d: row ID %d missing from row_id_map", t.Def.ID, rowID)
		}
		rowKey := make([]byte, len(rowPrefix)+len(pkBytes))
		copy(rowKey, rowPrefix)
		copy(rowKey[len(rowPrefix):], pkBytes)

		rowVal, found, err := tx.Get(rowSource, rowKey)
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("bitmap scan on table %d: row ID %d points to missing table_row %x", t.Def.ID, rowID, rowKey)
		}
		if err := acct.Pass(len(rowKey) + len(rowVal)); err != nil {
			return false, err
		}
		size := int(rowvalue.CountedSize(rowKey, rowVal))
		acct.AddScanBytes(uint64(len(mapKey) + len(pkBytes) + size))
		return decodeSendRow(out, reader, t, rowKey, rowVal, rowNeed, size, nil)
	}

	// No local candidate bitmap (S had no local filter and all cross-links chose
	// the lazy-probe branch because |B_target| > crossLinkNoLocalPullLimit):
	// stream from the first probe's own link key so physical KV reads match
	// static EXPLAIN and stop at LIMIT.
	if st.localBM == nil {
		return streamLazyLinkOrigin(tx, acct, t, kt, st.probes, rowNeed, fetchAndEmit, out)
	}

	probesMatchRowID := func(rowID ids.RowID) (bool, error) {
		var probeBytes int64
		defer func() {
			acct.AddScanBytes(uint64(probeBytes))
		}()
		for _, p := range st.probes {
			ok, err := p.probeRowID(tx, acct, rowID, nil, &probeBytes)
			if err != nil || !ok {
				return false, err
			}
		}
		return true, nil
	}

	if isAny && cover == nil && opts.Columnar != nil {
		return colscan.ScanBitmapColumnar(tx, acct, t, kt, rowNeed, rowSource, opts.Columnar, opts.Unordered, st.localBM, probesMatchRowID, func(rowID ids.RowID) (bool, error) {
			return fetchAndEmit(rowID)
		}, anyOut.sendRow)
	}
	var loopErr error
	st.localBM.ForEach(func(raw uint64) bool {
		rowID := ids.RowID(raw)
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

// scanBitmapSortedPK resolves and sorts up to pkOrderBitmapSortLimit matching
// primary keys directly from row_id_map so indexed PK-ordered scans touch only
// matching rows instead of scanning every table_row entry. It releases its PK
// scope and returns done=false if remaining statement memory is insufficient,
// letting the caller fall back to streaming scanPage with the same bitmap.
func scanBitmapSortedPK(
	tx source.ScanSource,
	acct *account.Statement,
	t codec.Table,
	need codec.Need,
	opts BitmapScanOptions,
	bm *trackedbm.Bitmap,
	afterPKOpt opt.Val[[]byte],
	out rowSink,
) (done bool, err error) {
	card := bm.Cardinality()
	if card == 0 {
		return true, nil
	}
	pkScope := acct.Scope()
	defer pkScope.Release()
	var mapBytes int64
	defer func() {
		acct.AddScanBytes(uint64(mapBytes))
	}()
	kt, err := codec.KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return false, err
	}
	tableID := t.Def.ID
	rowPrefix, err := tablekey.TableRowPrefix(tableID, kt)
	if err != nil {
		return false, err
	}
	rowSource := opts.RowSource
	if rowSource == nil {
		rowSource = opts.KeySource
	}
	afterPK, hasAfter := afterPKOpt.Get()
	pks := make([][]byte, 0, card)
	var (
		loopErr  error
		overflow bool
	)
	bm.ForEach(func(raw uint64) bool {
		rowID := ids.RowID(raw)
		mapKey, merr := tablekey.RowIdMapKey(tableID, kt, rowID)
		if merr != nil {
			loopErr = merr
			return false
		}
		pkBytes, found, gerr := tx.Get(rowSource, mapKey)
		if gerr != nil {
			loopErr = gerr
			return false
		}
		if !found {
			loopErr = fmt.Errorf("bitmap scan on table %d: row ID %d missing from row_id_map", tableID, rowID)
			return false
		}
		n := len(mapKey) + len(pkBytes)
		mapBytes += int64(n)
		if perr := acct.Pass(n); perr != nil {
			loopErr = perr
			return false
		}
		if hasAfter && bytes.Compare(pkBytes, afterPK) <= 0 {
			return true
		}
		if int64(len(pkBytes)) > pkScope.Available() {
			overflow = true
			return false
		}
		if herr := pkScope.Hold(len(pkBytes)); herr != nil {
			loopErr = herr
			return false
		}
		pks = append(pks, bytes.Clone(pkBytes))
		return true
	})
	if loopErr != nil {
		return false, loopErr
	}
	if overflow {
		return false, nil
	}
	slices.SortFunc(pks, bytes.Compare)
	reader := cells.New(tx, acct)
	for _, pkBytes := range pks {
		rowKey := slices.Concat(rowPrefix, pkBytes)
		rowVal, found, gerr := tx.Get(rowSource, rowKey)
		if gerr != nil {
			return true, gerr
		}
		if !found {
			return true, fmt.Errorf("bitmap scan on table %d: missing table_row %x", tableID, rowKey)
		}
		if perr := acct.Pass(len(rowKey) + len(rowVal)); perr != nil {
			return true, perr
		}
		size := int(rowvalue.CountedSize(rowKey, rowVal))
		acct.AddScanBytes(uint64(size))
		more, derr := decodeSendRow(out, reader, t, rowKey, rowVal, need, size, nil)
		if derr != nil || !more {
			return true, derr
		}
	}
	return true, nil
}

// streamLazyLinkOrigin streams candidate rows of table t directly from the
// first lazy probe's own link key (the table_row of a PK-prefix link or of a
// link whose first constituent column other than the tenant column is the
// sole primary key column, or else that column's 0x00 forward index) when t
// has no local bitmap filter and every
// cross-link chose the lazy-probe branch. It records a single half-open OCC
// span up to the stopped key and halts immediately when fn returns false.
func streamLazyLinkOrigin(
	tx source.ScanSource,
	acct *account.Statement,
	t codec.Table,
	kt keyspace.Tenant,
	probes []*lazyLinkProbe,
	need codec.Need,
	fetchAndEmit func(rowID ids.RowID) (bool, error),
	out rowSink,
) error {
	p0 := probes[0]
	hop0 := p0.hops[0]
	tableID := t.Def.ID
	reader := cells.New(tx, acct)

	keyIdx := slices.IndexFunc(hop0.Cols, func(c scanplan.LinkCol[catalog.ReadSource]) bool { return !c.IsTenant() })
	if hop0.PKPrefix || (keyIdx >= 0 && hop0.Cols[keyIdx].IsSolePK()) {
		fullSpan, err := tablekey.TableRowSpan(tableID, kt.Scope())
		if err != nil {
			return err
		}
		streamSrc := hop0.FallbackSource
		if streamSrc == nil {
			streamSrc = hop0.PKSource
		}
		cs := NewClippedScan(tx, streamSrc, fullSpan, false)
		_, err = cs.Run(func(key, value []byte) error {
			cs.Touch(key)
			size := int(rowvalue.CountedSize(key, value))
			if err := acct.Pass(len(key) + len(value)); err != nil {
				return err
			}
			acct.AddScanBytes(uint64(size))
			var probeErr error
			more, err := decodeSendRow(out, reader, t, bytes.Clone(key), value, need, size, func(values []types.Value) (bool, error) {
				for _, p := range probes {
					var probeBytes int64
					ok, perr := p.probeRowValues(tx, acct, values, &probeBytes)
					acct.AddScanBytes(uint64(probeBytes))
					if perr != nil {
						probeErr = perr
						return false, perr
					}
					if !ok {
						return false, nil
					}
				}
				return true, nil
			})
			if probeErr != nil {
				return probeErr
			}
			if err != nil {
				return err
			}
			if !more {
				return errPageStop
			}
			return nil
		})
		return err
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
	spec, err := codec.BitmapIndexByID(t.Def, idxCol0.IndexID)
	if err != nil {
		return err
	}
	valKind, ok := codec.KeyKindOf(spec.ColType.ValueType().Kind())
	if !ok {
		return fmt.Errorf("stream lazy link on table %d: unsupported column type %s", t.Def.ID, spec.ColType)
	}
	var spans []keyspace.Span
	if p0.unset && hop0.Nullable {
		nullSp, err := tablekey.BitmapForwardValueSpan(tableID, spec.ID, kt, tablekey.BitmapNull())
		if err != nil {
			return err
		}
		spans = append(spans, nullSp)
	}
	nonNullSp, err := tablekey.BitmapForwardRangeSpan(tableID, spec.ID, kt, nil, nil)
	if err != nil {
		return err
	}
	spans = append(spans, nonNullSp)

	streamSrc := hop0.FallbackSource
	if streamSrc == nil {
		streamSrc = idxCol0.Source
	}
	for _, sp := range spans {
		cs := NewClippedScan(tx, streamSrc, sp, false)
		stopped, scanErr := cs.Run(func(key, value []byte) error {
			cs.Touch(key)
			entryBytes := len(key) + len(value)
			if err := acct.Pass(entryBytes); err != nil {
				return err
			}
			acct.AddScanBytes(uint64(entryBytes))
			_, _, _, bv, chunkID, err := tablekey.DecodeBitmapForwardKey(key, t.Def.TenantTypeID(), valKind)
			if err != nil {
				return err
			}
			var colVal types.Value
			if bv.IsNull() {
				colVal = types.Null()
			} else {
				colVal, err = codec.KeyValueOf(spec.ColType, bv.Value())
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
				var probeBytes int64
				ok, err := p0.probeFirstHopVals(tx, acct, vals, &probeBytes)
				acct.AddScanBytes(uint64(probeBytes))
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
					var probeBytes int64
					ok, err := probes[pi].probeRowID(tx, acct, rid, known, &probeBytes)
					acct.AddScanBytes(uint64(probeBytes))
					if err != nil {
						loopErr = err
						return false
					}
					if !ok {
						return true
					}
				}
				more, err := fetchAndEmit(rid)
				if err != nil {
					loopErr = err
					return false
				}
				if !more {
					loopErr = errPageStop
					return false
				}
				return true
			})
			return loopErr
		})
		if scanErr != nil {
			return scanErr
		}
		if stopped {
			return nil
		}
	}
	return nil
}

// scanNoBitmapCrossLink executes a cross-link scan on a source table t that
// has no public bitmap indexes (!HasPublicBitmapIndexes(t.Def)), where the first hop is a
// primary-key prefix of t. Small targets pull back into sorted table_row prefix
// spans; large targets stream table_row with memoized PeekRowID probes and stop
// immediately on LIMIT.
func scanNoBitmapCrossLink(tx source.ScanSource, acct *account.Statement, t codec.Table, need codec.Need, opts BitmapScanOptions, out rowSink) error {
	reader := cells.New(tx, acct)
	kt, err := codec.KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return err
	}
	scope := acct.Scope()
	defer scope.Release()

	fallbackSrc := opts.PKSource
	if fallbackSrc == nil {
		fallbackSrc = opts.RowSource
	}

	evals := make([]matchedHopTarget, 0, len(opts.LazyLinks))
	cleanup := func() {
		for _, el := range evals {
			el.release()
		}
	}
	defer cleanup()

	var scannedBytes int64
	defer func() {
		acct.AddScanBytes(uint64(scannedBytes))
	}()

	for _, pred := range opts.LazyLinks {
		res, err := evalHopChainTarget(tx, acct, scope, pred, true, &scannedBytes)
		if err != nil {
			return err
		}
		switch el := res.(type) {
		case hopTargetEmpty:
			return nil
		case hopTargetSkip:
			continue
		case matchedHopTarget:
			evals = append(evals, el)
		default:
			return fmt.Errorf("unexpected hop chain target %T", res)
		}
	}

	// If every cross-link predicate degraded to AllRows (or none present),
	// stream t's table_row directly for residual WHERE evaluation.
	if len(evals) == 0 {
		fullSpan, err := tablekey.TableRowSpan(t.Def.ID, kt.Scope())
		if err != nil {
			return err
		}
		cs := NewClippedScan(tx, fallbackSrc, fullSpan, opts.OrderPKDesc)
		_, err = cs.Run(func(key, value []byte) error {
			cs.Touch(key)
			size := int(rowvalue.CountedSize(key, value))
			if err := acct.Pass(len(key) + len(value)); err != nil {
				return err
			}
			scannedBytes += int64(size)
			more, err := decodeSendRow(out, reader, t, bytes.Clone(key), value, need, size, nil)
			if err != nil {
				return err
			}
			if !more {
				return errPageStop
			}
			return nil
		})
		return err
	}

	// Pick the most selective single-hop/multi-hop predicate as driver.
	bestIdx := 0
	for i := 1; i < len(evals); i++ {
		if compareHopSelectivity(evals[i], evals[bestIdx]) < 0 {
			bestIdx = i
		}
	}
	driver := evals[bestIdx]
	driverPred := driver.predOf()
	driverHop0 := driverPred.Link.Hops[0]

	// Build lazy probes for all remaining predicates.
	var probes []*lazyLinkProbe
	defer func() {
		for _, p := range probes {
			p.release()
		}
	}()
	addProbe := func(i int) error {
		p, err := evals[i].newProbe(scope)
		if err != nil {
			return err
		}
		probes = append(probes, p)
		return nil
	}

	driverPullable := driver.targetCard() <= crossLinkNoLocalPullLimit
	canPullDriver := driverHop0.PKPrefix && driverPullable && len(driverPred.Link.Hops) == 1 && !driverHop0.Nullable
	if canPullDriver {
		for i := range evals {
			if i == bestIdx {
				continue
			}
			if err := addProbe(i); err != nil {
				return err
			}
		}
		pks, err := driver.targetPKs(tx, acct, scope, driverHop0, &scannedBytes)
		if err != nil {
			return err
		}
		pks, err = hopKeys(tx, acct, scope, driverHop0, pks, &scannedBytes)
		if err != nil {
			return err
		}
		tenantVal, err := tenantValue(t)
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
		rowNeed := probeNeed(len(t.Def.Columns), need, probes)
		for _, sp := range spans {
			cs := NewClippedScan(tx, driverHop0.PKSource, sp, opts.OrderPKDesc)
			stopped, scanErr := cs.Run(func(key, value []byte) error {
				cs.Touch(key)
				size := int(rowvalue.CountedSize(key, value))
				if err := acct.Pass(len(key) + len(value)); err != nil {
					return err
				}
				scannedBytes += int64(size)
				var probeErr error
				more, err := decodeSendRow(out, reader, t, bytes.Clone(key), value, rowNeed, size, func(values []types.Value) (bool, error) {
					for _, p := range probes {
						ok, perr := p.probeRowValues(tx, acct, values, &scannedBytes)
						if perr != nil {
							probeErr = perr
							return false, perr
						}
						if !ok {
							return false, nil
						}
					}
					return true, nil
				})
				if probeErr != nil {
					return probeErr
				}
				if err != nil {
					return err
				}
				if !more {
					return errPageStop
				}
				return nil
			})
			if scanErr != nil {
				return scanErr
			}
			if stopped {
				return nil
			}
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
	rowNeed := probeNeed(len(t.Def.Columns), need, probes)
	lazySrc := driverHop0.FallbackSource
	if lazySrc == nil {
		lazySrc = fallbackSrc
	}
	cs := NewClippedScan(tx, lazySrc, fullSpan, opts.OrderPKDesc)
	_, err = cs.Run(func(key, value []byte) error {
		cs.Touch(key)
		size := int(rowvalue.CountedSize(key, value))
		if err := acct.Pass(len(key) + len(value)); err != nil {
			return err
		}
		scannedBytes += int64(size)
		var probeErr error
		more, err := decodeSendRow(out, reader, t, bytes.Clone(key), value, rowNeed, size, func(values []types.Value) (bool, error) {
			for _, p := range probes {
				ok, perr := p.probeRowValues(tx, acct, values, &scannedBytes)
				if perr != nil {
					probeErr = perr
					return false, perr
				}
				if !ok {
					return false, nil
				}
			}
			return true, nil
		})
		if probeErr != nil {
			return probeErr
		}
		if err != nil {
			return err
		}
		if !more {
			return errPageStop
		}
		return nil
	})
	return err
}
