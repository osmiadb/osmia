package access

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// BitmapScanOptions configures ScanBitmap.
type BitmapScanOptions struct {
	// Where is the 3-valued bitmap predicate producing candidate row IDs, or
	// nil when LazyLinks supplies all filtering.
	Where *BitmapExpr
	// LazyLinks holds top-level AND cross-link predicates evaluated adaptively
	// by comparing |B_local| vs |B_target|.
	LazyLinks []AdaptiveLinkPred
	// OrderBy optionally orders candidate row IDs using 0x01 reverse entries
	// before fetching table_rows.
	OrderBy []scanplan.OrderCol[catalog.ReadSource]
	// OrderByPK scans table_row in PK order (descending when OrderPKDesc is
	// true) intersecting with the candidate bitmap and lazy link probes.
	OrderByPK   bool
	OrderPKDesc bool
	PKRange     Range
	PKSource    catalog.ReadSource
	// RowSource attributes row_id_map, table_row, and 0x01 point reads of a
	// row for OCC.
	RowSource catalog.ReadSource
	// Columns holds the positions of the columns that the caller reads, or is
	// nil for every column. When the keys of the scan hold each of them, a
	// row holds their values and NULL in each other column, and the scan
	// reads no table_row (cover.go).
	Columns []int
	// Columnar, when it is not nil, reads the rows of the candidates from
	// the columnar projection, for a scan without OrderBy that reads the
	// rows (colscan.go). Its Columns are the Columns of the scan.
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

// ScanBitmap evaluates opts.Where via EvalBitmap, optionally sorts the
// candidate row IDs using 0x01 reverse entries on opts.OrderBy before fetching
// table_rows, and maps row_id -> pk -> table_row via row_id_map. When the keys
// of the scan hold every column of opts.Columns, it gives each row from them
// instead, and fn gets the bytes of the keys that the scan read for the row.
func ScanBitmap(tx ReverseTxn, acct *account.Statement, t Table, opts BitmapScanOptions, fn func(row Row, size int) (bool, error)) error {
	if opts.Where == nil && len(opts.LazyLinks) == 0 && !opts.OrderByPK {
		return fmt.Errorf("bitmap scan on table %d: Where expression is nil", t.Def.ID)
	}
	if t.EveryTenant() {
		return fmt.Errorf("bitmap scan on table %d: tenanted table requires a tenant ID", t.Def.ID)
	}
	// Source table without bitmap indexes (e.g., PK-prefix LINK cross-link WHERE):
	// handle OrderByPK via ScanPage (with 0-bitmap lazy probes) or pull back small
	// targets into PK-prefix spans / stream table_row lazily.
	if !catalog.HasBitmapIndexes(t.Def) {
		if opts.OrderByPK {
			rng := opts.PKRange
			rng.Key = catalog.Key{Kind: catalog.PrimaryKeyKind}
			src := opts.PKSource
			if src == nil {
				src = opts.RowSource
			}
			_, err := ScanPage(tx, acct, t, rng, src, PageScanOptions{
				Reverse:   opts.OrderPKDesc,
				LazyLinks: opts.LazyLinks,
				ScanLimit: PageScanNoLimit,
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
	if opts.OrderByPK {
		rng := opts.PKRange
		rng.Key = catalog.Key{Kind: catalog.PrimaryKeyKind}
		src := opts.PKSource
		if src == nil {
			src = opts.RowSource
		}
		_, err := ScanPage(tx, acct, t, rng, src, PageScanOptions{
			Reverse:   opts.OrderPKDesc,
			Where:     opts.Where,
			LazyLinks: opts.LazyLinks,
			ScanLimit: PageScanNoLimit,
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
	tableID := uint64(t.Def.ID)
	rowPrefix, err := keyspace.TableRowPrefix(tableID, kt)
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

	var given []uint32
	for _, oc := range opts.OrderBy {
		given = append(given, oc.Key.ID)
	}
	var cover *bitmapCover
	if len(st.probes) == 0 {
		cover, err = newBitmapCover(t, kt, opts.Columns, opts.Where, given)
		if err != nil {
			return err
		}
	}
	fetchAndEmit := func(rowID uint64, keys [][]byte) (bool, error) {
		if cover != nil {
			row, size, err := cover.row(tx, opts.RowSource, rowID, nil, keys)
			if err != nil {
				return false, err
			}
			if err := acct.Pass(size); err != nil {
				return false, err
			}
			return fn(row, size)
		}
		mapKey, err := keyspace.RowIdMapKey(tableID, kt, rowID)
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
	// stream from ORDER BY index (if single-column) or from the first probe's
	// own link key so physical KV reads match static EXPLAIN and stop at LIMIT.
	if st.localBM == nil {
		if len(opts.OrderBy) == 1 {
			oc := opts.OrderBy[0]
			_, err := scanBitmapPageWithProbes(tx, acct, t, BitmapPageOptions{
				OrderIndexID: oc.Key.ID,
				Desc:         oc.Desc,
				NullsFirst:   oc.NullsFirst,
				ScanLimit:    PageScanNoLimit,
				OrderSource:  oc.Source,
				RowSource:    opts.RowSource,
			}, nil, st.probes, 0, func(row Row, size int) (PageAction, error) {
				more, err := fn(row, size)
				if err != nil || !more {
					return PageStop, err
				}
				return PageContinue, nil
			})
			return err
		}
		if len(opts.OrderBy) >= 2 {
			return streamLazyMultiOrderBy(tx, acct, t, kt, opts, st.probes, fetchAndEmit)
		}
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

	if len(opts.OrderBy) == 0 {
		if cover == nil && opts.Columnar != nil {
			return scanBitmapColumnar(tx, acct, t, kt, opts, st.localBM.bm, probesMatchRowID, func(rowID uint64) (bool, error) { return fetchAndEmit(rowID, nil) }, fn)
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
			more, err := fetchAndEmit(rowID, nil)
			if err != nil {
				loopErr = err
				return false
			}
			return more
		})
		return loopErr
	}

	// Validate ORDER BY index specs.
	for _, oc := range opts.OrderBy {
		spec, err := bitmapIndexByID(t.Def, oc.Key.ID)
		if err != nil {
			return err
		}
		if spec.isArray {
			return fmt.Errorf("bitmap ORDER BY on table %d: index %s is an Array column", t.Def.ID, spec.what)
		}
	}

	// Read 0x01 reverse entries for every candidate row ID and sort before
	// fetching table_rows.
	sortScope := acct.Scope()
	defer sortScope.Release()

	type sortCandidate struct {
		rowID uint64
		keys  [][]byte
	}
	candidates := make([]sortCandidate, 0, min(st.localBM.bm.Cardinality(), 1024))
	var gatherErr error
	st.localBM.bm.ForEach(func(rowID uint64) bool {
		ok, err := probesMatchRowID(rowID)
		if err != nil {
			gatherErr = err
			return false
		}
		if !ok {
			return true
		}
		keys := make([][]byte, len(opts.OrderBy))
		rowMem := account.BitmapOrderEntryOverhead + len(opts.OrderBy)*account.BitmapOrderKeyOverhead
		for i, oc := range opts.OrderBy {
			revKey, err := keyspace.BitmapReverseKey(tableID, uint64(oc.Key.ID), kt, rowID)
			if err != nil {
				gatherErr = err
				return false
			}
			val, found, err := tx.Get(oc.Source, revKey)
			if err != nil {
				gatherErr = err
				return false
			}
			if !found {
				gatherErr = fmt.Errorf("bitmap ORDER BY on table %d: row ID %d missing 0x01 entry in index %d", t.Def.ID, rowID, oc.Key.ID)
				return false
			}
			if err := acct.Pass(len(revKey) + len(val)); err != nil {
				gatherErr = err
				return false
			}
			keys[i] = bytes.Clone(val)
			rowMem += len(val)
		}
		if err := sortScope.Hold(rowMem); err != nil {
			gatherErr = err
			return false
		}
		candidates = append(candidates, sortCandidate{rowID: rowID, keys: keys})
		return true
	})
	if gatherErr != nil {
		return gatherErr
	}
	// Release the candidate bitmap and probes before sorting and fetching base rows.
	st.release()

	slices.SortFunc(candidates, func(a, b sortCandidate) int {
		for i, oc := range opts.OrderBy {
			if c := compareEncodedBitmapValues(a.keys[i], b.keys[i], oc.Desc, oc.NullsFirst); c != 0 {
				return c
			}
		}
		return cmp.Compare(a.rowID, b.rowID)
	})

	for _, c := range candidates {
		more, err := fetchAndEmit(c.rowID, c.keys)
		if err != nil {
			return err
		}
		if !more {
			return nil
		}
	}
	return nil
}

// BitmapPageBoundary describes the resume position for key-order
// ScanBitmapPage on ORDER BY <col>, <pk...>.
type BitmapPageBoundary struct {
	// OrderValue is the boundary value of <col> (may be NULL).
	OrderValue types.Value
	// PKValues holds the boundary primary key values in primary key order.
	// Ignored when SkipOrderValue is true.
	PKValues []types.Value
	// Inclusive includes the exact (OrderValue, PKValues) row when true.
	Inclusive bool
	// SkipOrderValue skips the entire OrderValue group (used to resume past a
	// value group whose rows were all excluded by WHERE before a scan cutoff).
	SkipOrderValue bool
}

// PageScanNoLimit disables the per-page scanned-byte cutoff in ScanBitmapPage
// (used for non-paginated ORDER BY scans over a single-column bitmap index).
const PageScanNoLimit int64 = -1

// BitmapPageOptions configures ScanBitmapPage.
type BitmapPageOptions struct {
	// OrderIndexID is the single-column scalar/REF bitmap index ID for <col>.
	OrderIndexID uint32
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
	// OrderNullOnly restricts the 0x00 walk to NULL entries only.
	OrderNullOnly bool
	// OrderExcludeNull excludes NULL entries from the 0x00 walk.
	OrderExcludeNull bool
	// Where optionally filters rows by a 3-valued bitmap predicate.
	Where *BitmapExpr
	// LazyLinks optionally filters rows with adaptive cross-link predicates.
	LazyLinks []AdaptiveLinkPred
	// ExtraNullWhere optionally identifies additional row IDs that belong to
	// the NULL group (used for nullable composite PK-shortcut ORDER BY such as
	// ORDER BY s.milestone.project_id where milestone_no IS NULL short-circuits
	// the expression to NULL).
	ExtraNullWhere *BitmapExpr
	// OrderSource attributes 0x00 range reads on OrderIndexID for OCC.
	OrderSource catalog.ReadSource
	// RowSource attributes row_id_map, table_row, and 0x01 reads for OCC.
	RowSource catalog.ReadSource
	// ScanLimit overrides PageScanMaxBytes when positive; PageScanNoLimit
	// disables the scanned-byte cutoff.
	ScanLimit int64
	// Columns holds the positions of the columns that the caller reads, or is
	// nil for every column, as BitmapScanOptions.Columns says. When the keys
	// hold each of them, none is a column of the primary key, and Boundary
	// is nil, the scan gives the rows of one value of <col> in the order of
	// their row IDs instead of their primary keys, and reads no row_id_map.
	// So a caller that pages gives no Columns.
	Columns []int
}

// BitmapPageResult reports the outcome of ScanBitmapPage.
type BitmapPageResult struct {
	// HasMore is true when 1-entry lookahead found another matching entry or
	// the scan-byte cutoff stopped before exhausting the index.
	HasMore bool
	// CutOff is true when ScanLimit stopped the scan.
	CutOff bool
	// LastScannedRow holds the decoded row values of the last matching row
	// processed before a cutoff (nil if cutoff happened after non-matching
	// index chunks alone).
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

// ScanBitmapPage performs key-ordered pagination over a single-column scalar or
// REF bitmap index (<col>, <pk...>). It walks <col>'s 0x00 chunks in ORDER BY
// direction starting from opts.Boundary, intersects each value's row IDs with
// opts.Where (when non-nil), breaks <col> ties by PK via row_id_map, stops
// cleanly when accumulated scanned bytes would exceed PageScanMaxBytes (64 MiB,
// processing at least one entry first), supports 1-entry PageLookahead without
// fetching table_row, and records page-scoped OCC read spans. When the keys of
// the scan hold every column of opts.Columns, it gives each row from them
// without fetching table_row, and counts the bytes of those keys alone; it
// orders ties by row ID, as BitmapPageOptions.Columns says, when it needs no
// primary key.
func ScanBitmapPage(tx ReverseTxn, acct *account.Statement, t Table, opts BitmapPageOptions, fn func(row Row, size int) (PageAction, error)) (BitmapPageResult, error) {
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

func scanBitmapPageWithProbes(tx ReverseTxn, acct *account.Statement, t Table, opts BitmapPageOptions, whereBM *bitmap.RoaringBitmap, lazyProbes []*lazyLinkProbe, initialScannedBytes int64, fn func(row Row, size int) (PageAction, error)) (BitmapPageResult, error) {
	if t.EveryTenant() {
		return BitmapPageResult{}, fmt.Errorf("bitmap page scan on table %d: tenanted table requires a tenant ID", t.Def.ID)
	}
	spec, err := bitmapIndexByID(t.Def, opts.OrderIndexID)
	if err != nil {
		return BitmapPageResult{}, err
	}
	if spec.isArray {
		return BitmapPageResult{}, fmt.Errorf("bitmap page scan on table %d: index %s is an Array column", t.Def.ID, spec.what)
	}
	valKind, ok := keyKinds[spec.colType.ValueType().Kind()]
	if !ok {
		return BitmapPageResult{}, fmt.Errorf("bitmap page scan on table %d: unsupported column type %s", t.Def.ID, spec.colType)
	}
	kt, err := keyTenant(t.Def, t.Tenant)
	if err != nil {
		return BitmapPageResult{}, err
	}
	tableID := uint64(t.Def.ID)
	rowPrefix, err := keyspace.TableRowPrefix(tableID, kt)
	if err != nil {
		return BitmapPageResult{}, err
	}

	scanLimit := opts.ScanLimit
	if scanLimit == 0 {
		scanLimit = PageScanMaxBytes
	}

	effDesc := opts.Desc
	effNullsFirst := opts.NullsFirst
	effPKDesc := opts.PKDesc
	if opts.Reverse {
		effDesc = !effDesc
		effNullsFirst = !effNullsFirst
		effPKDesc = !effPKDesc
	}

	// Build phase spans and boundary filter.
	phases, boundaryEncVal, boundaryPK, err := buildBitmapPagePhases(t, tableID, spec, kt, effDesc, effNullsFirst, opts)
	if err != nil {
		return BitmapPageResult{}, err
	}

	var cover *bitmapCover
	if len(lazyProbes) == 0 && opts.ExtraNullWhere == nil {
		cover, err = newBitmapCover(t, kt, opts.Columns, opts.Where, []uint32{opts.OrderIndexID})
		if err != nil {
			return BitmapPageResult{}, err
		}
	}
	byRowID := cover != nil && !cover.pk && opts.Boundary == nil

	res := BitmapPageResult{ScannedBytes: initialScannedBytes}
	var extraNullBM *bitmap.RoaringBitmap
	if opts.ExtraNullWhere != nil {
		enRes, err := EvalBitmap(tx, acct, t, opts.ExtraNullWhere)
		if err != nil {
			return BitmapPageResult{}, err
		}
		defer enRes.Release()
		res.ScannedBytes += enRes.ScannedBytes
		if !enRes.Rows.IsEmpty() {
			extraNullBM = enRes.Rows
		}
	}

	pkPassesBoundary := func(pkBytes []byte) bool {
		if opts.Boundary == nil || opts.Boundary.SkipOrderValue {
			return true
		}
		c := bytes.Compare(pkBytes, boundaryPK)
		if effPKDesc {
			c = -c
		}
		if opts.Boundary.Inclusive {
			return c >= 0
		}
		return c > 0
	}

	isBoundaryVal := func(encVal []byte) bool {
		return boundaryEncVal != nil && bytes.Equal(encVal, boundaryEncVal)
	}

	// Helper to decode a 0x00 chunk key into (encodedVal, orderVal, chunkID).
	fwdPrefix, err := keyspace.IndexEntryPrefix(tableID, spec.id, kt)
	if err != nil {
		return BitmapPageResult{}, err
	}
	fwdPrefixLen := len(fwdPrefix) + 1 // +1 for bitmapForwardMark (0x00)

	parseChunkKey := func(key []byte) (encVal []byte, orderVal types.Value, chunkID uint64, err error) {
		_, _, _, bv, cid, err := keyspace.DecodeBitmapForwardKey(key, t.Def.TenantTypeID(), valKind)
		if err != nil {
			return nil, types.Value{}, 0, err
		}
		if bv.IsNull() {
			return bitmapNullEncoded, types.Null(), cid, nil
		}
		v, err := keyValueOf(spec.colType, bv.Value())
		if err != nil {
			return nil, types.Value{}, 0, err
		}
		// Compute exact encoded value slice directly from key without re-encoding.
		rest := key[fwdPrefixLen:]
		_, afterVal, err := keyspace.DecodeBitmapValue(rest, valKind)
		if err != nil {
			return nil, types.Value{}, 0, err
		}
		enc := rest[:len(rest)-len(afterVal)]
		return bytes.Clone(enc), v, cid, nil
	}

	type groupChunk struct {
		chunkID uint64
		data    []byte
	}
	type valueGroup struct {
		encVal     []byte
		orderVal   types.Value
		chunks     []groupChunk
		groupBytes int64
		scope      *account.Statement
	}
	type tieEntry struct {
		rowID    uint64
		mapKey   []byte
		pkBytes  []byte
		mapBytes int64
	}

	mode := PageContinue
	processedUnits := 0

	for _, phase := range phases {
		var (
			stopped        bool
			curGroup       *valueGroup
			occUpper       []byte // forward stop bound (exclusive)
			occLower       []byte // reverse stop bound (inclusive)
			lastTouchedKey []byte
		)

		markGroupOCC := func(encVal []byte) error {
			gSpan, err := keyspace.BitmapForwardValueEncodedSpan(tableID, spec.id, kt, encVal)
			if err != nil {
				return err
			}
			if !phase.reverse {
				if occUpper == nil || bytes.Compare(gSpan.End, occUpper) > 0 {
					occUpper = gSpan.End
				}
			} else {
				if occLower == nil || bytes.Compare(gSpan.Start, occLower) < 0 {
					occLower = gSpan.Start
				}
			}
			return nil
		}

		// lookaheadChunk checks whether a single 0x00 chunk contains at least
		// one matching entry (respecting whereBM, extraNullBM, lazyProbes, and
		// boundary PK filter) without fetching table_row.
		lookaheadChunk := func(key, val []byte, encVal []byte, chunkID uint64) (bool, error) {
			ch, err := bitmap.DecodeChunk(val)
			if err != nil {
				return false, err
			}
			needPKCheck := isBoundaryVal(encVal)
			var foundMatch bool
			var checkErr error
			ch.ForEach(func(off uint16) bool {
				rid := keyspace.BitmapRowID(chunkID, off)
				if whereBM != nil && !whereBM.Contains(rid) {
					return true
				}
				if !phase.isNull && extraNullBM != nil && extraNullBM.Contains(rid) {
					return true
				}
				if needPKCheck {
					mapKey, err := keyspace.RowIdMapKey(tableID, kt, rid)
					if err != nil {
						checkErr = err
						return false
					}
					pkBytes, ok, err := tx.Lookup(mapKey)
					if err != nil {
						checkErr = err
						return false
					}
					if !ok {
						checkErr = fmt.Errorf("bitmap page scan on table %d: row ID %d missing from row_id_map", t.Def.ID, rid)
						return false
					}
					if err := tx.RecordReadKey(opts.RowSource, mapKey); err != nil {
						checkErr = err
						return false
					}
					if !pkPassesBoundary(pkBytes) {
						return true
					}
				}
				for _, p := range lazyProbes {
					ok, err := p.probeRowID(tx, acct, rid, nil, nil)
					if err != nil {
						checkErr = err
						return false
					}
					if !ok {
						return true
					}
				}
				foundMatch = true
				return false
			})
			if checkErr != nil {
				return false, checkErr
			}
			if foundMatch {
				res.HasMore = true
				lastTouchedKey = bytes.Clone(key)
				stopped = true
				return true, nil
			}
			return false, nil
		}

		processGroup := func(g *valueGroup) error {
			defer g.scope.Release()
			if scanLimit > 0 && processedUnits > 0 && res.ScannedBytes+g.groupBytes > scanLimit {
				res.HasMore = true
				res.CutOff = true
				stopped = true
				return errPageStop
			}

			groupScope := acct.Scope()
			defer groupScope.Release()

			var matchingIDs []uint64
			var matchErr error
			seenInNull := map[uint64]struct{}{}
			for _, gc := range g.chunks {
				ch, err := bitmap.DecodeChunk(gc.data)
				if err != nil {
					return err
				}
				ch.ForEach(func(off uint16) bool {
					rid := keyspace.BitmapRowID(gc.chunkID, off)
					if whereBM != nil && !whereBM.Contains(rid) {
						return true
					}
					if !phase.isNull && extraNullBM != nil && extraNullBM.Contains(rid) {
						return true
					}
					if phase.isNull && extraNullBM != nil {
						seenInNull[rid] = struct{}{}
					}
					if err := groupScope.Hold(account.BitmapOrderEntryOverhead); err != nil {
						matchErr = err
						return false
					}
					matchingIDs = append(matchingIDs, rid)
					return true
				})
				if matchErr != nil {
					return matchErr
				}
			}
			if phase.isNull && extraNullBM != nil {
				extraNullBM.ForEach(func(rid uint64) bool {
					if whereBM != nil && !whereBM.Contains(rid) {
						return true
					}
					if _, dup := seenInNull[rid]; dup {
						return true
					}
					if err := groupScope.Hold(account.BitmapOrderEntryOverhead); err != nil {
						matchErr = err
						return false
					}
					matchingIDs = append(matchingIDs, rid)
					return true
				})
				if matchErr != nil {
					return matchErr
				}
			}

			if len(matchingIDs) == 0 {
				if err := markGroupOCC(g.encVal); err != nil {
					return err
				}
				res.ScannedBytes += g.groupBytes
				processedUnits++
				res.LastScannedRow = nil
				res.LastScannedOrderValue = g.orderVal
				res.HasLastOrderValue = true
				return acct.Pass(int(g.groupBytes))
			}

			ties := make([]tieEntry, 0, min(len(matchingIDs), 1024))
			var skippedMapBytes int64
			if byRowID {
				slices.Sort(matchingIDs)
				for _, rid := range matchingIDs {
					ties = append(ties, tieEntry{rowID: rid})
				}
			} else {
				needPKFilter := isBoundaryVal(g.encVal)
				for _, rid := range matchingIDs {
					mapKey, err := keyspace.RowIdMapKey(tableID, kt, rid)
					if err != nil {
						return err
					}
					pkBytes, found, err := tx.Lookup(mapKey)
					if err != nil {
						return err
					}
					if !found {
						return fmt.Errorf("bitmap page scan on table %d: row ID %d missing from row_id_map", t.Def.ID, rid)
					}
					mapBytes := int64(len(mapKey) + len(pkBytes))
					if needPKFilter && !pkPassesBoundary(pkBytes) {
						if err := tx.RecordReadKey(opts.RowSource, mapKey); err != nil {
							return err
						}
						groupScope.ReleaseBytes(account.BitmapOrderEntryOverhead)
						skippedMapBytes += mapBytes
						continue
					}
					if err := groupScope.Hold(len(mapKey) + len(pkBytes)); err != nil {
						return err
					}
					ties = append(ties, tieEntry{
						rowID:    rid,
						mapKey:   mapKey,
						pkBytes:  bytes.Clone(pkBytes),
						mapBytes: mapBytes,
					})
				}
				slices.SortFunc(ties, func(a, b tieEntry) int {
					c := bytes.Compare(a.pkBytes, b.pkBytes)
					if effPKDesc {
						return -c
					}
					return c
				})
			}
			matchingIDs = nil

			if len(ties) == 0 {
				if err := markGroupOCC(g.encVal); err != nil {
					return err
				}
				total := g.groupBytes + skippedMapBytes
				res.ScannedBytes += total
				processedUnits++
				res.LastScannedRow = nil
				res.LastScannedOrderValue = g.orderVal
				res.HasLastOrderValue = true
				return acct.Pass(int(total))
			}

			groupCharged := false
			for _, tie := range ties {
				var probeBytes int64
				if len(lazyProbes) > 0 {
					matched := true
					for _, p := range lazyProbes {
						ok, err := p.probeRowID(tx, acct, tie.rowID, nil, &probeBytes)
						if err != nil {
							return err
						}
						if !ok {
							matched = false
							break
						}
					}
					if !matched {
						if mode == PageLookahead {
							if err := markGroupOCC(g.encVal); err != nil {
								return err
							}
							if tie.mapKey != nil {
								if err := tx.RecordReadKey(opts.RowSource, tie.mapKey); err != nil {
									return err
								}
							}
							continue
						}
						var rowKey, rowVal []byte
						var rowSize int
						if scanLimit > 0 {
							rowKey = make([]byte, len(rowPrefix)+len(tie.pkBytes))
							copy(rowKey, rowPrefix)
							copy(rowKey[len(rowPrefix):], tie.pkBytes)
							var found bool
							rowVal, found, err = tx.Lookup(rowKey)
							if err != nil {
								return err
							}
							if !found {
								return fmt.Errorf("bitmap page scan on table %d: row ID %d points to missing table_row %x", t.Def.ID, tie.rowID, rowKey)
							}
							rowSize = len(rowKey) + len(rowVal)
						}
						passBytes := tie.mapBytes + int64(rowSize)
						if !groupCharged {
							passBytes += g.groupBytes + skippedMapBytes
						}
						scanBytes := passBytes + probeBytes
						if scanLimit > 0 && processedUnits > 0 && res.ScannedBytes+scanBytes > scanLimit {
							if groupCharged {
								if err := markGroupOCC(g.encVal); err != nil {
									return err
								}
							}
							res.HasMore = true
							res.CutOff = true
							stopped = true
							return errPageStop
						}
						if err := markGroupOCC(g.encVal); err != nil {
							return err
						}
						if tie.mapKey != nil {
							if err := tx.RecordReadKey(opts.RowSource, tie.mapKey); err != nil {
								return err
							}
						}
						groupCharged = true
						processedUnits++
						res.ScannedBytes += scanBytes
						if passBytes > 0 {
							if err := acct.Pass(int(passBytes)); err != nil {
								return err
							}
						}
						if scanLimit > 0 {
							values, _, err := t.DecodeRowWithID(rowKey, rowVal)
							if err != nil {
								return err
							}
							res.LastScannedRow = values
						} else {
							res.LastScannedRow = nil
						}
						res.LastScannedOrderValue = g.orderVal
						res.HasLastOrderValue = true
						continue
					}
				}
				if mode == PageLookahead {
					if err := markGroupOCC(g.encVal); err != nil {
						return err
					}
					if tie.mapKey != nil {
						if err := tx.RecordReadKey(opts.RowSource, tie.mapKey); err != nil {
							return err
						}
					}
					res.HasMore = true
					stopped = true
					return errPageStop
				}

				var row Row
				var rowKey, rowVal []byte
				var rowSize int
				if cover != nil {
					if row, rowSize, err = cover.row(tx, opts.RowSource, tie.rowID, tie.pkBytes, [][]byte{g.encVal}); err != nil {
						return err
					}
				} else {
					rowKey = make([]byte, len(rowPrefix)+len(tie.pkBytes))
					copy(rowKey, rowPrefix)
					copy(rowKey[len(rowPrefix):], tie.pkBytes)
					var found bool
					if rowVal, found, err = tx.Lookup(rowKey); err != nil {
						return err
					} else if !found {
						return fmt.Errorf("bitmap page scan on table %d: row ID %d points to missing table_row %x", t.Def.ID, tie.rowID, rowKey)
					}
					rowSize = len(rowKey) + len(rowVal)
				}

				passBytes := tie.mapBytes + int64(rowSize)
				if !groupCharged {
					passBytes += g.groupBytes + skippedMapBytes
				}
				scanBytes := passBytes + probeBytes
				if scanLimit > 0 && processedUnits > 0 && res.ScannedBytes+scanBytes > scanLimit {
					if groupCharged {
						if err := markGroupOCC(g.encVal); err != nil {
							return err
						}
					}
					res.HasMore = true
					res.CutOff = true
					stopped = true
					return errPageStop
				}

				if err := markGroupOCC(g.encVal); err != nil {
					return err
				}
				if tie.mapKey != nil {
					if err := tx.RecordReadKey(opts.RowSource, tie.mapKey); err != nil {
						return err
					}
				}
				if cover == nil {
					if err := tx.RecordReadKey(opts.RowSource, rowKey); err != nil {
						return err
					}
				}
				groupCharged = true
				processedUnits++
				res.ScannedBytes += scanBytes
				if passBytes > 0 {
					if err := acct.Pass(int(passBytes)); err != nil {
						return err
					}
				}
				if cover == nil {
					values, rid, err := t.DecodeRowWithID(rowKey, rowVal)
					if err != nil {
						return err
					}
					row = Row{Values: values, key: rowKey, rowID: rid}
				}
				values := row.Values
				var cursor []types.Value
				if (opts.ExtraNullWhere == nil || !phase.isNull) && !types.Equal(values[spec.colPos], g.orderVal) {
					cursor = slices.Clone(values)
					cursor[spec.colPos] = g.orderVal
				}
				if cursor != nil {
					res.LastScannedRow = cursor
				} else {
					res.LastScannedRow = values
				}
				res.LastScannedOrderValue = g.orderVal
				res.HasLastOrderValue = true

				row.cursor = cursor
				mode, err = fn(row, rowSize)
				if err != nil {
					return err
				}
				if mode == PageStop {
					stopped = true
					return errPageStop
				}
			}
			return nil
		}

		visit := func(key, val []byte) error {
			encVal, orderVal, chunkID, err := parseChunkKey(key)
			if err != nil {
				return err
			}
			if mode == PageLookahead {
				matched, err := lookaheadChunk(key, val, encVal, chunkID)
				if err != nil {
					return err
				}
				if matched {
					return errPageStop
				}
				return nil
			}
			if curGroup != nil && !bytes.Equal(curGroup.encVal, encVal) {
				g := curGroup
				curGroup = nil
				if err := processGroup(g); err != nil {
					return err
				}
				if mode == PageLookahead {
					matched, err := lookaheadChunk(key, val, encVal, chunkID)
					if err != nil {
						return err
					}
					if matched {
						return errPageStop
					}
					return nil
				}
			}
			if curGroup == nil {
				curGroup = &valueGroup{encVal: encVal, orderVal: orderVal, scope: acct.Scope()}
			}
			if err := curGroup.scope.Hold(len(val)); err != nil {
				return err
			}
			curGroup.chunks = append(curGroup.chunks, groupChunk{
				chunkID: chunkID,
				data:    bytes.Clone(val),
			})
			curGroup.groupBytes += int64(len(key) + len(val))
			return nil
		}

		var scanErr error
		if phase.reverse {
			scanErr = tx.LookupRangeReverse(phase.span.Start, phase.span.End, visit)
		} else {
			scanErr = tx.LookupRange(phase.span.Start, phase.span.End, visit)
		}
		if scanErr != nil && !errors.Is(scanErr, errPageStop) {
			if curGroup != nil {
				curGroup.scope.Release()
				curGroup = nil
			}
			return BitmapPageResult{}, scanErr
		}
		if !stopped && phase.isNull && curGroup == nil && extraNullBM != nil {
			if mode == PageLookahead {
				needPKCheck := isBoundaryVal(bitmapNullEncoded)
				var foundMatch bool
				var checkErr error
				extraNullBM.ForEach(func(rid uint64) bool {
					if whereBM != nil && !whereBM.Contains(rid) {
						return true
					}
					if needPKCheck {
						mapKey, err := keyspace.RowIdMapKey(tableID, kt, rid)
						if err != nil {
							checkErr = err
							return false
						}
						pkBytes, ok, err := tx.Lookup(mapKey)
						if err != nil {
							checkErr = err
							return false
						}
						if !ok {
							checkErr = fmt.Errorf("bitmap page scan on table %d: row ID %d missing from row_id_map", t.Def.ID, rid)
							return false
						}
						if err := tx.RecordReadKey(opts.RowSource, mapKey); err != nil {
							checkErr = err
							return false
						}
						if !pkPassesBoundary(pkBytes) {
							return true
						}
					}
					for _, p := range lazyProbes {
						ok, err := p.probeRowID(tx, acct, rid, nil, nil)
						if err != nil {
							checkErr = err
							return false
						}
						if !ok {
							return true
						}
					}
					foundMatch = true
					return false
				})
				if checkErr != nil {
					return BitmapPageResult{}, checkErr
				}
				if foundMatch {
					res.HasMore = true
					stopped = true
				}
			} else {
				curGroup = &valueGroup{encVal: bitmapNullEncoded, orderVal: types.Null(), scope: acct.Scope()}
			}
		}
		if !stopped && curGroup != nil {
			g := curGroup
			curGroup = nil
			if err := processGroup(g); err != nil && !errors.Is(err, errPageStop) {
				return BitmapPageResult{}, err
			}
		} else if curGroup != nil {
			curGroup.scope.Release()
			curGroup = nil
		}

		if !stopped {
			if err := tx.RecordReadRange(opts.OrderSource, phase.span.Start, phase.span.End); err != nil {
				return BitmapPageResult{}, err
			}
			continue
		}

		// Record the exact page-scoped OCC span touched in this phase.
		if !phase.reverse {
			end := occUpper
			if lastTouchedKey != nil {
				after := keyAfter(lastTouchedKey)
				if end == nil || bytes.Compare(after, end) > 0 {
					end = after
				}
			}
			if end != nil {
				if phase.span.End != nil && bytes.Compare(end, phase.span.End) > 0 {
					end = phase.span.End
				}
				if bytes.Compare(phase.span.Start, end) < 0 {
					if err := tx.RecordReadRange(opts.OrderSource, phase.span.Start, end); err != nil {
						return BitmapPageResult{}, err
					}
				}
			}
		} else {
			start := occLower
			if lastTouchedKey != nil {
				if start == nil || bytes.Compare(lastTouchedKey, start) < 0 {
					start = lastTouchedKey
				}
			}
			if start != nil {
				if bytes.Compare(start, phase.span.Start) < 0 {
					start = phase.span.Start
				}
				if bytes.Compare(start, phase.span.End) < 0 {
					if err := tx.RecordReadRange(opts.OrderSource, start, phase.span.End); err != nil {
						return BitmapPageResult{}, err
					}
				}
			}
		}
		break
	}

	return res, nil
}

func buildBitmapPagePhases(t Table, tableID uint64, spec bitmapIndexSpec, kt keyspace.Tenant, effDesc, effNullsFirst bool, opts BitmapPageOptions) (phases []bitmapPagePhase, boundaryEncVal, boundaryPK []byte, err error) {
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
				toKeyBounds := func(bs []scanplan.Bound[types.Value]) ([]keyspace.EntryBound, error) {
					out := make([]keyspace.EntryBound, len(bs))
					for i, eb := range bs {
						kv, err := keyValue(spec.colType, eb.Value)
						if err != nil {
							return nil, err
						}
						out[i] = keyspace.EntryBound{Value: kv, Inclusive: eb.Inclusive}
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
				nonNullSpan, err = keyspace.BitmapForwardRangeSpan(tableID, spec.id, kt, klo, khi)
				if err != nil {
					return nil, nil, nil, err
				}
				if bytes.Compare(nonNullSpan.Start, nonNullSpan.End) >= 0 {
					includeNonNull = false
				}
			}
		} else {
			nonNullSpan, err = keyspace.BitmapForwardRangeSpan(tableID, spec.id, kt, nil, nil)
			if err != nil {
				return nil, nil, nil, err
			}
		}
	}
	nullSpan, err := keyspace.BitmapForwardValueSpan(tableID, spec.id, kt, keyspace.BitmapNull())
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
			_, _, pkBytes, err := keyspace.DecodeTableRowPrefix(rk, t.Def.TenantTypeID())
			if err != nil {
				return nil, nil, nil, invalidPageBoundary()
			}
			boundaryPK = pkBytes
		}

		if b.OrderValue.IsNull() {
			if !effNullsFirst {
				includeNonNull = false
			}
			if b.SkipOrderValue {
				includeNull = false
			} else {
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
					encVal, err := keyspace.EncodeBitmapValue(keyspace.BitmapOf(kv))
					if err != nil {
						return nil, nil, nil, invalidPageBoundary()
					}
					bSpan, err := keyspace.BitmapForwardValueEncodedSpan(tableID, spec.id, kt, encVal)
					if err != nil {
						return nil, nil, nil, invalidPageBoundary()
					}
					if !effDesc {
						if b.SkipOrderValue {
							if bytes.Compare(bSpan.End, nonNullSpan.Start) > 0 {
								nonNullSpan.Start = bSpan.End
							}
						} else {
							if bytes.Compare(bSpan.Start, nonNullSpan.Start) > 0 {
								nonNullSpan.Start = bSpan.Start
							}
							boundaryEncVal = encVal
						}
					} else {
						if b.SkipOrderValue {
							if bytes.Compare(bSpan.Start, nonNullSpan.End) < 0 {
								nonNullSpan.End = bSpan.Start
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
						bSpan, err := keyspace.BitmapForwardValueSpan(tableID, spec.id, kt, keyspace.BitmapOf(kv))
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

// streamLazyLinkOrigin streams candidate rows of table t directly from the
// first lazy probe's own link key (the table_row of a PK-prefix link or of a
// link whose first constituent column other than the tenant column is the
// sole primary key column, or else that column's 0x00 forward index) when t
// has no local bitmap filter and every
// cross-link chose the lazy-probe branch. It records a single half-open OCC
// span up to the stopped key and halts immediately when fn returns false.
func streamLazyLinkOrigin(
	tx ReverseTxn,
	acct *account.Statement,
	t Table,
	kt keyspace.Tenant,
	probes []*lazyLinkProbe,
	fetchAndEmit func(rowID uint64, keys [][]byte) (bool, error),
	fn func(row Row, size int) (bool, error),
) error {
	p0 := probes[0]
	hop0 := p0.hops[0]
	tableID := uint64(t.Def.ID)

	keyIdx := slices.IndexFunc(hop0.Cols, func(c scanplan.LinkCol[catalog.ReadSource]) bool { return !c.IsTenantKey })
	if hop0.PKPrefix || (keyIdx >= 0 && hop0.Cols[keyIdx].IsSolePK) {
		fullSpan, err := keyspace.TableRowSpan(tableID, kt.Scope())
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
	singleKey := !slices.ContainsFunc(hop0.Cols[keyIdx+1:], func(c scanplan.LinkCol[catalog.ReadSource]) bool { return !c.IsTenantKey })
	spec, err := bitmapIndexByID(t.Def, col0.Key.ID)
	if err != nil {
		return err
	}
	valKind, ok := keyKinds[spec.colType.ValueType().Kind()]
	if !ok {
		return fmt.Errorf("stream lazy link on table %d: unsupported column type %s", t.Def.ID, spec.colType)
	}
	var spans []keyspace.Span
	if p0.isNull && !p0.not && hop0.Nullable {
		nullSp, err := keyspace.BitmapForwardValueSpan(tableID, spec.id, kt, keyspace.BitmapNull())
		if err != nil {
			return err
		}
		spans = append(spans, nullSp)
	}
	nonNullSp, err := keyspace.BitmapForwardRangeSpan(tableID, spec.id, kt, nil, nil)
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
			_, _, _, bv, chunkID, err := keyspace.DecodeBitmapForwardKey(key, t.Def.TenantTypeID(), valKind)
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
					if !c.IsTenantKey {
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
				rid := keyspace.BitmapRowID(chunkID, off)
				startProbe := 0
				if singleKey {
					startProbe = 1
				}
				for pi := startProbe; pi < len(probes); pi++ {
					var known *types.Value
					if pi == 0 {
						known = &colVal
					}
					ok, err := probes[pi].probeRowID(tx, acct, rid, known, nil)
					if err != nil {
						loopErr = err
						return false
					}
					if !ok {
						return true
					}
				}
				more, err := fetchAndEmit(rid, nil)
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
			if err := tx.RecordReadRange(col0.Source, sp.Start, sp.End); err != nil {
				return err
			}
			continue
		}
		if lastTouchedKey != nil {
			if err := tx.RecordReadRange(col0.Source, sp.Start, keyAfter(lastTouchedKey)); err != nil {
				return err
			}
		}
		return nil
	}
	return nil
}

// streamLazyMultiOrderBy streams candidates in exact multi-column opts.OrderBy
// order when S has no local bitmap filter (st.localBM == nil) and all
// cross-links chose the lazy-probe branch. It walks opts.OrderBy[0]'s forward
// 0x00 value groups in order, filters each group with probes, sorts matching
// ties within each group using 0x01 reverse entries of opts.OrderBy[1:], and
// stops immediately when fetchAndEmit returns false (e.g., LIMIT).
func streamLazyMultiOrderBy(
	tx ReverseTxn,
	acct *account.Statement,
	t Table,
	kt keyspace.Tenant,
	opts BitmapScanOptions,
	probes []*lazyLinkProbe,
	fetchAndEmit func(rowID uint64, given [][]byte) (bool, error),
) error {
	tableID := uint64(t.Def.ID)
	specs := make([]bitmapIndexSpec, len(opts.OrderBy))
	for i, oc := range opts.OrderBy {
		sp, err := bitmapIndexByID(t.Def, oc.Key.ID)
		if err != nil {
			return err
		}
		specs[i] = sp
	}
	oc0 := opts.OrderBy[0]
	spec0 := specs[0]
	valKind, ok := keyKinds[spec0.colType.ValueType().Kind()]
	if !ok {
		return fmt.Errorf("bitmap scan on table %d: unsupported column type %s", t.Def.ID, spec0.colType)
	}
	fwdPrefix, err := keyspace.IndexEntryPrefix(tableID, spec0.id, kt)
	if err != nil {
		return err
	}
	fwdPrefixLen := len(fwdPrefix) + 1

	nonNullSpan, err := keyspace.BitmapForwardRangeSpan(tableID, spec0.id, kt, nil, nil)
	if err != nil {
		return err
	}
	nullSpan, err := keyspace.BitmapForwardValueSpan(tableID, spec0.id, kt, keyspace.BitmapNull())
	if err != nil {
		return err
	}
	type phase struct {
		span    keyspace.Span
		reverse bool
		isNull  bool
	}
	var phases []phase
	if oc0.NullsFirst {
		phases = []phase{
			{span: nullSpan, reverse: false, isNull: true},
			{span: nonNullSpan, reverse: oc0.Desc, isNull: false},
		}
	} else {
		phases = []phase{
			{span: nonNullSpan, reverse: oc0.Desc, isNull: false},
			{span: nullSpan, reverse: false, isNull: true},
		}
	}

	stopped := false
	for _, ph := range phases {
		if stopped {
			break
		}
		var (
			curEncVal  []byte
			curIDs     []uint64
			occUpper   []byte
			occLower   []byte
			groupScope *account.Statement
		)
		releaseGroup := func() {
			if groupScope != nil {
				groupScope.Release()
				groupScope = nil
			}
			curEncVal = nil
			curIDs = nil
		}
		flushGroup := func() error {
			if len(curIDs) == 0 {
				releaseGroup()
				return nil
			}
			defer releaseGroup()
			gSpan, err := keyspace.BitmapForwardValueEncodedSpan(tableID, spec0.id, kt, curEncVal)
			if err != nil {
				return err
			}
			if ph.reverse {
				if occLower == nil || bytes.Compare(gSpan.Start, occLower) < 0 {
					occLower = gSpan.Start
				}
			} else {
				if occUpper == nil || bytes.Compare(gSpan.End, occUpper) > 0 {
					occUpper = gSpan.End
				}
			}
			var matched []uint64
			for _, rid := range curIDs {
				ok := true
				for _, p := range probes {
					hit, err := p.probeRowID(tx, acct, rid, nil, nil)
					if err != nil {
						return err
					}
					if !hit {
						ok = false
						break
					}
				}
				if ok {
					matched = append(matched, rid)
				}
			}
			if len(matched) == 0 {
				return nil
			}
			if len(matched) > 1 {
				type sortEntry struct {
					rowID uint64
					vals  []types.Value
					encs  [][]byte
				}
				entries := make([]sortEntry, len(matched))
				for i, rid := range matched {
					vals := make([]types.Value, len(opts.OrderBy)-1)
					encs := make([][]byte, len(opts.OrderBy)-1)
					for k := 1; k < len(opts.OrderBy); k++ {
						revKey, err := keyspace.BitmapReverseKey(tableID, uint64(opts.OrderBy[k].Key.ID), kt, rid)
						if err != nil {
							return err
						}
						enc, found, err := tx.Get(opts.OrderBy[k].Source, revKey)
						if err != nil {
							return err
						}
						if !found {
							return fmt.Errorf("bitmap scan on table %d: row ID %d missing 0x01 entry in index %d", t.Def.ID, rid, opts.OrderBy[k].Key.ID)
						}
						if err := acct.Pass(len(revKey) + len(enc)); err != nil {
							return err
						}
						v, err := reverseValue(specs[k], enc)
						if err != nil {
							return err
						}
						vals[k-1] = v
						encs[k-1] = enc
						if err := groupScope.Hold(account.ValueMemorySize(v) + len(enc)); err != nil {
							return err
						}
					}
					entries[i] = sortEntry{rowID: rid, vals: vals, encs: encs}
				}
				slices.SortFunc(entries, func(a, b sortEntry) int {
					for k := 1; k < len(opts.OrderBy); k++ {
						va, vb := a.vals[k-1], b.vals[k-1]
						oc := opts.OrderBy[k]
						if va.IsNull() != vb.IsNull() {
							if va.IsNull() == oc.NullsFirst {
								return -1
							}
							return 1
						}
						if !va.IsNull() {
							if c := types.Compare(va, vb); c != 0 {
								if oc.Desc {
									return -c
								}
								return c
							}
						}
					}
					return cmp.Compare(a.rowID, b.rowID)
				})
				for _, e := range entries {
					given := make([][]byte, len(opts.OrderBy))
					given[0] = curEncVal
					copy(given[1:], e.encs)
					more, err := fetchAndEmit(e.rowID, given)
					if err != nil {
						return err
					}
					if !more {
						stopped = true
						return errPageStop
					}
				}
				return nil
			}
			more, err := fetchAndEmit(matched[0], nil)
			if err != nil {
				return err
			}
			if !more {
				stopped = true
				return errPageStop
			}
			return nil
		}

		visit := func(key, value []byte) error {
			if err := acct.Pass(len(key) + len(value)); err != nil {
				return err
			}
			var encVal []byte
			var chunkID uint64
			if ph.isNull {
				_, _, _, _, cid, err := keyspace.DecodeBitmapForwardKey(key, t.Def.TenantTypeID(), valKind)
				if err != nil {
					return err
				}
				encVal = bitmapNullEncoded
				chunkID = cid
			} else {
				_, _, _, _, cid, err := keyspace.DecodeBitmapForwardKey(key, t.Def.TenantTypeID(), valKind)
				if err != nil {
					return err
				}
				rest := key[fwdPrefixLen:]
				_, afterVal, err := keyspace.DecodeBitmapValue(rest, valKind)
				if err != nil {
					return err
				}
				encVal = rest[:len(rest)-len(afterVal)]
				chunkID = cid
			}
			if curEncVal != nil && !bytes.Equal(curEncVal, encVal) {
				if err := flushGroup(); err != nil {
					return err
				}
			}
			if curEncVal == nil {
				groupScope = acct.Scope()
				curEncVal = bytes.Clone(encVal)
			}
			chunk, err := bitmap.DecodeChunk(value)
			if err != nil {
				return err
			}
			var holdErr error
			chunk.ForEach(func(off uint16) bool {
				rid := keyspace.BitmapRowID(chunkID, off)
				if err := groupScope.Hold(8); err != nil {
					holdErr = err
					return false
				}
				curIDs = append(curIDs, rid)
				return true
			})
			if holdErr != nil {
				return holdErr
			}
			return nil
		}

		var scanErr error
		if ph.reverse {
			scanErr = tx.LookupRangeReverse(ph.span.Start, ph.span.End, visit)
		} else {
			scanErr = tx.LookupRange(ph.span.Start, ph.span.End, visit)
		}
		if scanErr == nil {
			scanErr = flushGroup()
		} else {
			releaseGroup()
		}
		if scanErr != nil && !errors.Is(scanErr, errPageStop) {
			return scanErr
		}
		if !stopped {
			if err := tx.RecordReadRange(oc0.Source, ph.span.Start, ph.span.End); err != nil {
				return err
			}
		} else if ph.reverse {
			if occLower != nil {
				start := occLower
				if bytes.Compare(start, ph.span.Start) < 0 {
					start = ph.span.Start
				}
				if bytes.Compare(start, ph.span.End) < 0 {
					if err := tx.RecordReadRange(oc0.Source, start, ph.span.End); err != nil {
						return err
					}
				}
			}
		} else if occUpper != nil {
			end := occUpper
			if bytes.Compare(end, ph.span.End) > 0 {
				end = ph.span.End
			}
			if bytes.Compare(ph.span.Start, end) < 0 {
				if err := tx.RecordReadRange(oc0.Source, ph.span.Start, end); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// scanNoBitmapCrossLink executes a cross-link scan on a source table t that
// has no bitmap indexes (!HasBitmapIndexes(t.Def)), where the first hop is a
// primary-key prefix of t. Small targets pull back into sorted table_row prefix
// spans; large targets stream table_row with memoized PeekRowID probes and stop
// immediately on LIMIT.
func scanNoBitmapCrossLink(tx ReverseTxn, acct *account.Statement, t Table, opts BitmapScanOptions, fn func(row Row, size int) (bool, error)) error {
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
		if pred.Link.TargetUnique != nil {
			if pred.Link.TargetUnique.AllRows {
				continue
			}
			truePKs, falsePKs, err := evalUniqueTargetPKs(tx, acct, scope, target, pred.Link.TargetUnique, !pred.Not, pred.Not, nil)
			if err != nil {
				return err
			}
			pks := truePKs
			if pred.Not {
				pks = falsePKs
			}
			if len(pks) == 0 && (!pred.Link.IsNull || pred.Not || !anyHopNullable(pred.Link.Hops)) {
				return nil
			}
			evals = append(evals, evaluated{pred: pred, uniquePKs: pks, card: uint64(len(pks)), isUnique: true})
			continue
		}
		if pred.Link.TargetExpr != nil && pred.Link.TargetExpr.Kind == scanplan.BitmapAllRows {
			continue
		}
		pair, err := evalBitmapPairOnTable(tx, acct, scope, target, pred.Link.TargetExpr, !pred.Not, pred.Not, nil)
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
		if card == 0 && (!pred.Link.IsNull || pred.Not || !anyHopNullable(pred.Link.Hops)) {
			bm.release()
			return nil
		}
		evals = append(evals, evaluated{pred: pred, targetBM: bm, card: card})
	}

	// If every cross-link predicate degraded to AllRows (or none present),
	// stream t's table_row directly for residual WHERE evaluation.
	if len(evals) == 0 {
		fullSpan, err := keyspace.TableRowSpan(uint64(t.Def.ID), kt.Scope())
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
			p, err := newLazyLinkUniqueProbe(scope, el.pred.Link.Hops, el.uniquePKs, el.pred.Link.IsNull, el.pred.Not)
			if err != nil {
				return err
			}
			probes = append(probes, p)
			return nil
		}
		p, err := newLazyLinkProbe(scope, el.pred.Link.Hops, el.targetBM, el.pred.Link.IsNull, el.pred.Not)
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
	fullSpan, err := keyspace.TableRowSpan(uint64(t.Def.ID), kt.Scope())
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

// CrossLinkPageOptions configures ScanCrossLinkPage for 1-hop key-ordered
// cursor pagination on ORDER BY s.<link>.<col> [ASC | DESC] [NULLS FIRST | NULLS LAST].
type CrossLinkPageOptions struct {
	Hop              scanplan.LinkHop[Table, catalog.ReadSource]
	OrderIndexID     uint32
	Desc             bool
	NullsFirst       bool
	PKDesc           bool
	Reverse          bool
	Boundary         *BitmapPageBoundary
	OrderLower       []scanplan.Bound[types.Value]
	OrderUpper       []scanplan.Bound[types.Value]
	OrderNullOnly    bool
	OrderExcludeNull bool
	Where            *BitmapExpr
	LazyLinks        []AdaptiveLinkPred
	OrderSource      catalog.ReadSource
	RowSource        catalog.ReadSource
	ScanLimit        int64
}

// ScanCrossLinkPage performs 1-hop key-ordered cursor pagination for
// ORDER BY s.<link>.<col> [ASC | DESC] [NULLS FIRST | NULLS LAST] when <col>
// has a single-column scalar bitmap index on Hop.Target. Unset-link rows on S
// and rows whose target has <col> IS NULL are merged into a single NULL group,
// and equal parents and the merged NULL group are tie-broken by S's primary
// key in the ORDER BY direction.
func ScanCrossLinkPage(tx ReverseTxn, acct *account.Statement, t Table, opts CrossLinkPageOptions, fn func(row Row, orderVal types.Value, size int) (PageAction, error)) (BitmapPageResult, error) {
	if t.EveryTenant() {
		return BitmapPageResult{}, fmt.Errorf("cross-link page scan on table %d: tenanted table requires a tenant ID", t.Def.ID)
	}
	target := opts.Hop.Target
	if target.EveryTenant() {
		return BitmapPageResult{}, fmt.Errorf("cross-link page scan on target table %d: tenanted table requires a tenant ID", target.Def.ID)
	}
	spec, err := bitmapIndexByID(target.Def, opts.OrderIndexID)
	if err != nil {
		return BitmapPageResult{}, err
	}
	if spec.isArray {
		return BitmapPageResult{}, fmt.Errorf("cross-link page scan on target table %d: index %s is an Array column", target.Def.ID, spec.what)
	}
	valKind, ok := keyKinds[spec.colType.ValueType().Kind()]
	if !ok {
		return BitmapPageResult{}, fmt.Errorf("cross-link page scan on target table %d: unsupported column type %s", target.Def.ID, spec.colType)
	}

	originKT, err := keyTenant(t.Def, t.Tenant)
	if err != nil {
		return BitmapPageResult{}, err
	}
	targetKT, err := keyTenant(target.Def, target.Tenant)
	if err != nil {
		return BitmapPageResult{}, err
	}
	originTableID := uint64(t.Def.ID)
	targetTableID := uint64(target.Def.ID)
	originRowPrefix, err := keyspace.TableRowPrefix(originTableID, originKT)
	if err != nil {
		return BitmapPageResult{}, err
	}

	scanLimit := opts.ScanLimit
	if scanLimit == 0 {
		scanLimit = PageScanMaxBytes
	}

	effDesc := opts.Desc
	effNullsFirst := opts.NullsFirst
	effPKDesc := opts.PKDesc
	if opts.Reverse {
		effDesc = !effDesc
		effNullsFirst = !effNullsFirst
		effPKDesc = !effPKDesc
	}

	// Build target 0x00 phases and boundary value using Target's index spec,
	// while encoding boundaryPK from Origin table S's primary key.
	phases, boundaryEncVal, boundaryPK, err := buildCrossLinkPagePhases(t, originKT, target, targetTableID, spec, targetKT, effDesc, effNullsFirst, opts)
	if err != nil {
		return BitmapPageResult{}, err
	}

	adaptScope := acct.Scope()
	defer adaptScope.Release()
	var (
		res        BitmapPageResult
		whereBM    *bitmap.RoaringBitmap
		lazyProbes []*lazyLinkProbe
	)
	if opts.Where != nil || len(opts.LazyLinks) > 0 {
		if catalog.HasBitmapIndexes(t.Def) {
			st, err := prepareAdaptiveLinks(tx, acct, adaptScope, t, opts.Where, opts.LazyLinks)
			if err != nil {
				return BitmapPageResult{}, err
			}
			defer st.release()
			res.ScannedBytes += st.scannedBytes
			if st.empty {
				return res, nil
			}
			if st.localBM != nil {
				whereBM = st.localBM.bm
			}
			lazyProbes = st.probes
		} else if len(opts.LazyLinks) > 0 {
			probes, empty, err := prepareNoBitmapLazyProbes(tx, acct, adaptScope, opts.LazyLinks, &res.ScannedBytes)
			if err != nil {
				return BitmapPageResult{}, err
			}
			defer func() {
				for _, p := range probes {
					p.release()
				}
			}()
			if empty {
				return res, nil
			}
			lazyProbes = probes
		}
	}

	pkPassesBoundary := func(pkBytes []byte) bool {
		if opts.Boundary == nil || opts.Boundary.SkipOrderValue {
			return true
		}
		c := bytes.Compare(pkBytes, boundaryPK)
		if effPKDesc {
			c = -c
		}
		if opts.Boundary.Inclusive {
			return c >= 0
		}
		return c > 0
	}
	isBoundaryVal := func(encVal []byte) bool {
		return boundaryEncVal != nil && bytes.Equal(encVal, boundaryEncVal)
	}

	fwdPrefix, err := keyspace.IndexEntryPrefix(targetTableID, spec.id, targetKT)
	if err != nil {
		return BitmapPageResult{}, err
	}
	fwdPrefixLen := len(fwdPrefix) + 1

	parseTargetChunkKey := func(key []byte) (encVal []byte, orderVal types.Value, chunkID uint64, err error) {
		_, _, _, bv, cid, err := keyspace.DecodeBitmapForwardKey(key, target.Def.TenantTypeID(), valKind)
		if err != nil {
			return nil, types.Value{}, 0, err
		}
		if bv.IsNull() {
			return bitmapNullEncoded, types.Null(), cid, nil
		}
		v, err := keyValueOf(spec.colType, bv.Value())
		if err != nil {
			return nil, types.Value{}, 0, err
		}
		rest := key[fwdPrefixLen:]
		_, afterVal, err := keyspace.DecodeBitmapValue(rest, valKind)
		if err != nil {
			return nil, types.Value{}, 0, err
		}
		enc := rest[:len(rest)-len(afterVal)]
		return bytes.Clone(enc), v, cid, nil
	}

	type groupChunk struct {
		chunkID uint64
		data    []byte
	}
	type valueGroup struct {
		encVal     []byte
		orderVal   types.Value
		chunks     []groupChunk
		groupBytes int64
		scope      *account.Statement
	}
	type tieEntry struct {
		rowID    uint64
		mapKey   []byte
		pkBytes  []byte
		rowKey   []byte
		rowVal   []byte
		mapBytes int64
	}

	originHasBitmaps := catalog.HasBitmapIndexes(t.Def)
	mode := PageContinue
	processedUnits := 0

	for _, phase := range phases {
		var (
			stopped        bool
			curGroup       *valueGroup
			occUpper       []byte
			occLower       []byte
			lastTouchedKey []byte
		)

		markGroupOCC := func(encVal []byte) error {
			gSpan, err := keyspace.BitmapForwardValueEncodedSpan(targetTableID, spec.id, targetKT, encVal)
			if err != nil {
				return err
			}
			if !phase.reverse {
				if occUpper == nil || bytes.Compare(gSpan.End, occUpper) > 0 {
					occUpper = gSpan.End
				}
			} else {
				if occLower == nil || bytes.Compare(gSpan.Start, occLower) < 0 {
					occLower = gSpan.Start
				}
			}
			return nil
		}

		// collectOriginTies converts target chunks in g (plus unset-link rows of S
		// when phase.isNull) into PK-sorted tieEntry items on S.
		// extraScanBytes is group-level scan bytes to charge to res.ScannedBytes;
		// extraPassBytes is the subset of extraScanBytes not yet charged to acct.Pass.
		collectOriginTies := func(g *valueGroup, groupScope *account.Statement) (ties []tieEntry, extraScanBytes, extraPassBytes int64, err error) {
			targetBM := newTrackedBitmap(groupScope)
			defer targetBM.release()
			for _, gc := range g.chunks {
				if err := targetBM.bm.AddChunk(gc.chunkID, gc.data); err != nil {
					return nil, 0, 0, err
				}
			}
			if err := targetBM.sync(); err != nil {
				return nil, 0, 0, err
			}
			var pullBytes int64
			targetPKs, err := extractPKsFromBitmap(tx, acct, groupScope, target, opts.Hop.TargetPKSource, targetBM.bm, &pullBytes)
			if err != nil {
				return nil, 0, 0, err
			}
			targetBM.release()

			needPKFilter := isBoundaryVal(g.encVal)

			if !originHasBitmaps {
				// S has no bitmap indexes -> Hop.PKPrefix is true and !Hop.Nullable.
				tenantVal, err := t.tenantValue()
				if err != nil {
					return nil, 0, 0, err
				}
				spans := make([]keyspace.Span, 0, len(targetPKs))
				for _, pkVals := range targetPKs {
					sp, ok, err := linkKeySpan(opts.Hop, tenantVal, pkVals)
					if err != nil {
						return nil, 0, 0, err
					}
					if ok {
						spans = append(spans, sp)
					}
				}
				slices.SortFunc(spans, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
				spans = slices.CompactFunc(spans, func(a, b keyspace.Span) bool { return bytes.Equal(a.Start, b.Start) })
				for _, sp := range spans {
					err := tx.Scan(opts.Hop.PKSource, sp.Start, sp.End, func(key, value []byte) error {
						n := len(key) + len(value)
						if err := acct.Pass(n); err != nil {
							return err
						}
						_, _, pkBytes, err := keyspace.DecodeTableRowPrefix(key, t.Def.TenantTypeID())
						if err != nil {
							return err
						}
						if needPKFilter && !pkPassesBoundary(pkBytes) {
							pullBytes += int64(n)
							return nil
						}
						if err := groupScope.Hold(account.BitmapOrderEntryOverhead + len(key) + len(value)); err != nil {
							return err
						}
						ties = append(ties, tieEntry{
							pkBytes: bytes.Clone(pkBytes),
							rowKey:  bytes.Clone(key),
							rowVal:  bytes.Clone(value),
						})
						return nil
					})
					if err != nil {
						return nil, 0, 0, err
					}
				}
				slices.SortFunc(ties, func(a, b tieEntry) int {
					c := bytes.Compare(a.pkBytes, b.pkBytes)
					if effPKDesc {
						return -c
					}
					return c
				})
				return ties, pullBytes, 0, nil
			}

			originBM, err := pullBackHop(tx, acct, groupScope, opts.Hop, targetPKs, &pullBytes)
			if err != nil {
				return nil, 0, 0, err
			}
			defer originBM.release()
			if phase.isNull && opts.Hop.Nullable {
				if err := unionUnsetLinkRows(tx, acct, opts.Hop, originBM, &pullBytes); err != nil {
					return nil, 0, 0, err
				}
			}
			if whereBM != nil {
				originBM.bm.And(whereBM)
				if err := originBM.sync(); err != nil {
					return nil, 0, 0, err
				}
			}
			if originBM.bm.IsEmpty() {
				return nil, pullBytes, 0, nil
			}

			var skippedMapBytes int64
			var gatherErr error
			originBM.bm.ForEach(func(rid uint64) bool {
				mapKey, err := keyspace.RowIdMapKey(originTableID, originKT, rid)
				if err != nil {
					gatherErr = err
					return false
				}
				pkBytes, found, err := tx.Lookup(mapKey)
				if err != nil {
					gatherErr = err
					return false
				}
				if !found {
					gatherErr = fmt.Errorf("cross-link page scan on table %d: row ID %d missing from row_id_map", t.Def.ID, rid)
					return false
				}
				mb := int64(len(mapKey) + len(pkBytes))
				if needPKFilter && !pkPassesBoundary(pkBytes) {
					if err := tx.RecordReadKey(opts.RowSource, mapKey); err != nil {
						gatherErr = err
						return false
					}
					skippedMapBytes += mb
					return true
				}
				if err := groupScope.Hold(account.BitmapOrderEntryOverhead + len(mapKey) + len(pkBytes)); err != nil {
					gatherErr = err
					return false
				}
				ties = append(ties, tieEntry{
					rowID:    rid,
					mapKey:   mapKey,
					pkBytes:  bytes.Clone(pkBytes),
					mapBytes: mb,
				})
				return true
			})
			if gatherErr != nil {
				return nil, 0, 0, gatherErr
			}
			slices.SortFunc(ties, func(a, b tieEntry) int {
				c := bytes.Compare(a.pkBytes, b.pkBytes)
				if effPKDesc {
					return -c
				}
				return c
			})
			return ties, pullBytes + skippedMapBytes, skippedMapBytes, nil
		}

		processGroup := func(g *valueGroup) error {
			defer g.scope.Release()
			if mode == PageLookahead {
				groupScope := acct.Scope()
				defer groupScope.Release()
				ties, _, _, err := collectOriginTies(g, groupScope)
				if err != nil {
					return err
				}
				for _, tie := range ties {
					if len(lazyProbes) > 0 {
						matched := true
						if originHasBitmaps {
							for _, p := range lazyProbes {
								ok, err := p.probeRowID(tx, acct, tie.rowID, nil, nil)
								if err != nil {
									return err
								}
								if !ok {
									matched = false
									break
								}
							}
						} else {
							vals, _, err := t.DecodeRowWithID(tie.rowKey, tie.rowVal)
							if err != nil {
								return err
							}
							for _, p := range lazyProbes {
								ok, err := p.probeRowValues(tx, acct, vals, nil)
								if err != nil {
									return err
								}
								if !ok {
									matched = false
									break
								}
							}
						}
						if !matched {
							if err := markGroupOCC(g.encVal); err != nil {
								return err
							}
							if tie.mapKey != nil {
								if err := tx.RecordReadKey(opts.RowSource, tie.mapKey); err != nil {
									return err
								}
							}
							continue
						}
					}
					if err := markGroupOCC(g.encVal); err != nil {
						return err
					}
					if tie.mapKey != nil {
						if err := tx.RecordReadKey(opts.RowSource, tie.mapKey); err != nil {
							return err
						}
					}
					res.HasMore = true
					stopped = true
					return errPageStop
				}
				if err := markGroupOCC(g.encVal); err != nil {
					return err
				}
				return nil
			}

			if scanLimit > 0 && processedUnits > 0 && res.ScannedBytes+g.groupBytes > scanLimit {
				res.HasMore = true
				res.CutOff = true
				stopped = true
				return errPageStop
			}

			groupScope := acct.Scope()
			defer groupScope.Release()

			ties, extraScanBytes, extraPassBytes, err := collectOriginTies(g, groupScope)
			if err != nil {
				return err
			}
			if len(ties) == 0 {
				if err := markGroupOCC(g.encVal); err != nil {
					return err
				}
				res.ScannedBytes += g.groupBytes + extraScanBytes
				processedUnits++
				res.LastScannedRow = nil
				res.LastScannedOrderValue = g.orderVal
				res.HasLastOrderValue = true
				if pass := g.groupBytes + extraPassBytes; pass > 0 {
					return acct.Pass(int(pass))
				}
				return nil
			}

			groupCharged := false
			for _, tie := range ties {
				var (
					rowKey, rowVal []byte
					decodedValues  []types.Value
					decodedRID     uint64
					probeBytes     int64
				)
				if len(lazyProbes) > 0 {
					matched := true
					if originHasBitmaps {
						for _, p := range lazyProbes {
							ok, err := p.probeRowID(tx, acct, tie.rowID, nil, &probeBytes)
							if err != nil {
								return err
							}
							if !ok {
								matched = false
								break
							}
						}
					} else {
						rowKey, rowVal = tie.rowKey, tie.rowVal
						decodedValues, decodedRID, err = t.DecodeRowWithID(rowKey, rowVal)
						if err != nil {
							return err
						}
						for _, p := range lazyProbes {
							ok, err := p.probeRowValues(tx, acct, decodedValues, &probeBytes)
							if err != nil {
								return err
							}
							if !ok {
								matched = false
								break
							}
						}
					}
					if !matched {
						if mode == PageLookahead {
							if err := markGroupOCC(g.encVal); err != nil {
								return err
							}
							if tie.mapKey != nil {
								if err := tx.RecordReadKey(opts.RowSource, tie.mapKey); err != nil {
									return err
								}
							}
							continue
						}
						var rowScanBytes, rowPassBytes int64
						if originHasBitmaps {
							if scanLimit > 0 {
								rowKey = make([]byte, len(originRowPrefix)+len(tie.pkBytes))
								copy(rowKey, originRowPrefix)
								copy(rowKey[len(originRowPrefix):], tie.pkBytes)
								var found bool
								rowVal, found, err = tx.Lookup(rowKey)
								if err != nil {
									return err
								}
								if !found {
									return fmt.Errorf("cross-link page scan on table %d: row ID %d points to missing table_row %x", t.Def.ID, tie.rowID, rowKey)
								}
								rowScanBytes = int64(len(rowKey) + len(rowVal))
								rowPassBytes = rowScanBytes
							}
						} else {
							rowScanBytes = int64(len(rowKey) + len(rowVal))
						}
						scanBytes := tie.mapBytes + rowScanBytes + probeBytes
						passBytes := tie.mapBytes + rowPassBytes
						if !groupCharged {
							scanBytes += g.groupBytes + extraScanBytes
							passBytes += g.groupBytes + extraPassBytes
						}
						if scanLimit > 0 && processedUnits > 0 && res.ScannedBytes+scanBytes > scanLimit {
							if groupCharged {
								if err := markGroupOCC(g.encVal); err != nil {
									return err
								}
							}
							res.HasMore = true
							res.CutOff = true
							stopped = true
							return errPageStop
						}
						if err := markGroupOCC(g.encVal); err != nil {
							return err
						}
						if tie.mapKey != nil {
							if err := tx.RecordReadKey(opts.RowSource, tie.mapKey); err != nil {
								return err
							}
						}
						groupCharged = true
						processedUnits++
						res.ScannedBytes += scanBytes
						if passBytes > 0 {
							if err := acct.Pass(int(passBytes)); err != nil {
								return err
							}
						}
						if scanLimit > 0 {
							if originHasBitmaps {
								decodedValues, _, err = t.DecodeRowWithID(rowKey, rowVal)
								if err != nil {
									return err
								}
							}
							res.LastScannedRow = decodedValues
						} else {
							res.LastScannedRow = nil
						}
						res.LastScannedOrderValue = g.orderVal
						res.HasLastOrderValue = true
						continue
					}
				}
				if mode == PageLookahead {
					if err := markGroupOCC(g.encVal); err != nil {
						return err
					}
					if tie.mapKey != nil {
						if err := tx.RecordReadKey(opts.RowSource, tie.mapKey); err != nil {
							return err
						}
					}
					res.HasMore = true
					stopped = true
					return errPageStop
				}

				if originHasBitmaps {
					rowKey = make([]byte, len(originRowPrefix)+len(tie.pkBytes))
					copy(rowKey, originRowPrefix)
					copy(rowKey[len(originRowPrefix):], tie.pkBytes)
					var found bool
					rowVal, found, err = tx.Lookup(rowKey)
					if err != nil {
						return err
					}
					if !found {
						return fmt.Errorf("cross-link page scan on table %d: row ID %d points to missing table_row %x", t.Def.ID, tie.rowID, rowKey)
					}
				} else if rowKey == nil {
					rowKey, rowVal = tie.rowKey, tie.rowVal
				}
				rowSize := len(rowKey) + len(rowVal)
				scanBytes := tie.mapBytes + int64(rowSize) + probeBytes
				passBytes := tie.mapBytes
				if originHasBitmaps {
					passBytes += int64(rowSize)
				}
				if !groupCharged {
					scanBytes += g.groupBytes + extraScanBytes
					passBytes += g.groupBytes + extraPassBytes
				}
				if scanLimit > 0 && processedUnits > 0 && res.ScannedBytes+scanBytes > scanLimit {
					if groupCharged {
						if err := markGroupOCC(g.encVal); err != nil {
							return err
						}
					}
					res.HasMore = true
					res.CutOff = true
					stopped = true
					return errPageStop
				}

				if err := markGroupOCC(g.encVal); err != nil {
					return err
				}
				if tie.mapKey != nil {
					if err := tx.RecordReadKey(opts.RowSource, tie.mapKey); err != nil {
						return err
					}
				}
				if originHasBitmaps {
					if err := tx.RecordReadKey(opts.RowSource, rowKey); err != nil {
						return err
					}
				}
				groupCharged = true
				processedUnits++
				res.ScannedBytes += scanBytes
				if passBytes > 0 {
					if err := acct.Pass(int(passBytes)); err != nil {
						return err
					}
				}
				values, rid := decodedValues, decodedRID
				if values == nil {
					values, rid, err = t.DecodeRowWithID(rowKey, rowVal)
					if err != nil {
						return err
					}
				}
				res.LastScannedRow = values
				res.LastScannedOrderValue = g.orderVal
				res.HasLastOrderValue = true

				mode, err = fn(Row{Values: values, key: rowKey, rowID: rid}, g.orderVal, rowSize)
				if err != nil {
					return err
				}
				if mode == PageStop {
					stopped = true
					return errPageStop
				}
			}
			return nil
		}

		visit := func(key, val []byte) error {
			encVal, orderVal, chunkID, err := parseTargetChunkKey(key)
			if err != nil {
				return err
			}
			if curGroup != nil && !bytes.Equal(curGroup.encVal, encVal) {
				g := curGroup
				curGroup = nil
				if err := processGroup(g); err != nil {
					return err
				}
			}
			if curGroup == nil {
				curGroup = &valueGroup{encVal: encVal, orderVal: orderVal, scope: acct.Scope()}
			}
			if err := curGroup.scope.Hold(len(val)); err != nil {
				return err
			}
			curGroup.chunks = append(curGroup.chunks, groupChunk{
				chunkID: chunkID,
				data:    bytes.Clone(val),
			})
			curGroup.groupBytes += int64(len(key) + len(val))
			lastTouchedKey = bytes.Clone(key)
			return nil
		}

		var scanErr error
		if phase.reverse {
			scanErr = tx.LookupRangeReverse(phase.span.Start, phase.span.End, visit)
		} else {
			scanErr = tx.LookupRange(phase.span.Start, phase.span.End, visit)
		}
		if scanErr != nil && !errors.Is(scanErr, errPageStop) {
			if curGroup != nil {
				curGroup.scope.Release()
				curGroup = nil
			}
			return BitmapPageResult{}, scanErr
		}
		// In the NULL phase, unset-link rows on S still form a NULL group even
		// when Target has zero rows with <col> IS NULL.
		if !stopped && phase.isNull && curGroup == nil && opts.Hop.Nullable {
			curGroup = &valueGroup{encVal: bitmapNullEncoded, orderVal: types.Null(), scope: acct.Scope()}
		}
		if !stopped && curGroup != nil {
			g := curGroup
			curGroup = nil
			if err := processGroup(g); err != nil && !errors.Is(err, errPageStop) {
				return BitmapPageResult{}, err
			}
		} else if curGroup != nil {
			curGroup.scope.Release()
			curGroup = nil
		}

		if !stopped {
			if err := tx.RecordReadRange(opts.OrderSource, phase.span.Start, phase.span.End); err != nil {
				return BitmapPageResult{}, err
			}
			continue
		}

		if !phase.reverse {
			end := occUpper
			if lastTouchedKey != nil {
				after := keyAfter(lastTouchedKey)
				if end == nil || bytes.Compare(after, end) > 0 {
					end = after
				}
			}
			if end != nil {
				if phase.span.End != nil && bytes.Compare(end, phase.span.End) > 0 {
					end = phase.span.End
				}
				if bytes.Compare(phase.span.Start, end) < 0 {
					if err := tx.RecordReadRange(opts.OrderSource, phase.span.Start, end); err != nil {
						return BitmapPageResult{}, err
					}
				}
			}
		} else {
			start := occLower
			if lastTouchedKey != nil {
				if start == nil || bytes.Compare(lastTouchedKey, start) < 0 {
					start = lastTouchedKey
				}
			}
			if start != nil {
				if bytes.Compare(start, phase.span.Start) < 0 {
					start = phase.span.Start
				}
				if bytes.Compare(start, phase.span.End) < 0 {
					if err := tx.RecordReadRange(opts.OrderSource, start, phase.span.End); err != nil {
						return BitmapPageResult{}, err
					}
				}
			}
		}
		break
	}
	return res, nil
}

func buildCrossLinkPagePhases(
	origin Table,
	originKT keyspace.Tenant,
	target Table,
	targetTableID uint64,
	spec bitmapIndexSpec,
	targetKT keyspace.Tenant,
	effDesc, effNullsFirst bool,
	opts CrossLinkPageOptions,
) (phases []bitmapPagePhase, boundaryEncVal, boundaryPK []byte, err error) {
	// Encode boundaryPK from Origin table S's primary key.
	if opts.Boundary != nil && !opts.Boundary.SkipOrderValue {
		if len(opts.Boundary.PKValues) != len(origin.Def.PrimaryKey.Columns) {
			return nil, nil, nil, invalidPageBoundary()
		}
		for i, id := range origin.Def.PrimaryKey.Columns {
			pos, found := origin.Def.ColumnIndex(id)
			if !found || opts.Boundary.PKValues[i].IsNull() || !keyHolds(origin.Def.Columns[pos].Type, opts.Boundary.PKValues[i]) {
				return nil, nil, nil, invalidPageBoundary()
			}
		}
		rk, err := rowKey(origin.Def, originKT, opts.Boundary.PKValues)
		if err != nil {
			return nil, nil, nil, invalidPageBoundary()
		}
		_, _, pkBytes, err := keyspace.DecodeTableRowPrefix(rk, origin.Def.TenantTypeID())
		if err != nil {
			return nil, nil, nil, invalidPageBoundary()
		}
		boundaryPK = pkBytes
	}

	// Delegate Target phase/span/boundaryEncVal computation to buildBitmapPagePhases
	// with a dummy SkipOrderValue=false boundary carrying only OrderValue so Target's
	// PK validation is skipped.
	var targetBoundary *BitmapPageBoundary
	if opts.Boundary != nil {
		targetBoundary = &BitmapPageBoundary{
			OrderValue:     opts.Boundary.OrderValue,
			Inclusive:      opts.Boundary.Inclusive,
			SkipOrderValue: true,
		}
	}
	bmOpts := BitmapPageOptions{
		OrderIndexID:     opts.OrderIndexID,
		Desc:             opts.Desc,
		NullsFirst:       opts.NullsFirst,
		Boundary:         targetBoundary,
		OrderLower:       opts.OrderLower,
		OrderUpper:       opts.OrderUpper,
		OrderNullOnly:    opts.OrderNullOnly,
		OrderExcludeNull: opts.OrderExcludeNull,
	}
	if opts.Boundary != nil && !opts.Boundary.SkipOrderValue {
		// Temporarily construct target phases without skipping the boundary value group itself.
		bmOpts.Boundary = nil
	}
	phases, _, _, err = buildBitmapPagePhases(target, targetTableID, spec, targetKT, effDesc, effNullsFirst, bmOpts)
	if err != nil {
		return nil, nil, nil, err
	}
	if opts.Boundary == nil {
		return phases, nil, nil, nil
	}
	if opts.Boundary.SkipOrderValue {
		return phases, nil, nil, nil
	}

	// Re-clip phases for an exact (OrderValue, OriginPK) boundary without
	// skipping the boundary OrderValue group itself.
	b := opts.Boundary
	var clipped []bitmapPagePhase
	if b.OrderValue.IsNull() {
		boundaryEncVal = bitmapNullEncoded
		for _, ph := range phases {
			if !effNullsFirst && !ph.isNull {
				continue
			}
			clipped = append(clipped, ph)
		}
		return clipped, boundaryEncVal, boundaryPK, nil
	}

	var bSpan keyspace.Span
	var hasBSpan bool
	if keyHolds(spec.colType, b.OrderValue) {
		kv, err := keyValue(spec.colType, b.OrderValue)
		if err != nil {
			return nil, nil, nil, invalidPageBoundary()
		}
		encVal, err := keyspace.EncodeBitmapValue(keyspace.BitmapOf(kv))
		if err != nil {
			return nil, nil, nil, invalidPageBoundary()
		}
		bSpan, err = keyspace.BitmapForwardValueEncodedSpan(targetTableID, spec.id, targetKT, encVal)
		if err != nil {
			return nil, nil, nil, invalidPageBoundary()
		}
		boundaryEncVal = encVal
		hasBSpan = true
	} else {
		kb, ok, past := keyBound(spec.colType, scanplan.Bound[types.Value]{Value: b.OrderValue, Inclusive: b.Inclusive}, effDesc)
		if past {
			for _, ph := range phases {
				if ph.isNull && !effNullsFirst {
					clipped = append(clipped, ph)
				}
			}
			return clipped, nil, boundaryPK, nil
		}
		if ok {
			kv, err := keyValue(spec.colType, kb.Value)
			if err != nil {
				return nil, nil, nil, invalidPageBoundary()
			}
			bSpan, err = keyspace.BitmapForwardValueSpan(targetTableID, spec.id, targetKT, keyspace.BitmapOf(kv))
			if err != nil {
				return nil, nil, nil, invalidPageBoundary()
			}
			hasBSpan = true
		}
	}

	for _, ph := range phases {
		if ph.isNull {
			if !effNullsFirst {
				clipped = append(clipped, ph)
			}
			continue
		}
		if hasBSpan {
			if !effDesc {
				if bytes.Compare(bSpan.Start, ph.span.Start) > 0 {
					ph.span.Start = bSpan.Start
				}
			} else {
				if bytes.Compare(bSpan.End, ph.span.End) < 0 {
					ph.span.End = bSpan.End
				}
			}
		}
		if bytes.Compare(ph.span.Start, ph.span.End) < 0 {
			clipped = append(clipped, ph)
		}
	}
	return clipped, boundaryEncVal, boundaryPK, nil
}
