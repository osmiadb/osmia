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
