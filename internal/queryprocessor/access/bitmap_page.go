package access

import (
	"bytes"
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
