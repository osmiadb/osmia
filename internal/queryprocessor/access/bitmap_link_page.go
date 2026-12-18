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
	originTableID := t.Def.ID
	targetTableID := target.Def.ID
	originRowPrefix, err := tablekey.TableRowPrefix(originTableID, originKT)
	if err != nil {
		return BitmapPageResult{}, err
	}

	scanLimit := opts.ScanLimit
	if scanLimit == 0 {
		scanLimit = pageScanLimit()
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

	fwdPrefix, err := tablekey.IndexEntryPrefix(targetTableID, spec.id, targetKT)
	if err != nil {
		return BitmapPageResult{}, err
	}
	fwdPrefixLen := len(fwdPrefix) + 1

	parseTargetChunkKey := func(key []byte) (encVal []byte, orderVal types.Value, chunkID uint64, err error) {
		_, _, _, bv, cid, err := tablekey.DecodeBitmapForwardKey(key, ids.TenantTypeID(target.Def.TenantTypeID()), valKind)
		if err != nil {
			return nil, types.Value{}, 0, err
		}
		if bv.IsNull() {
			return bitmapNullEncoded, types.Null(), uint64(cid), nil
		}
		v, err := keyValueOf(spec.colType, bv.Value())
		if err != nil {
			return nil, types.Value{}, 0, err
		}
		rest := key[fwdPrefixLen:]
		_, afterVal, err := tablekey.DecodeBitmapValue(rest, valKind)
		if err != nil {
			return nil, types.Value{}, 0, err
		}
		enc := rest[:len(rest)-len(afterVal)]
		return bytes.Clone(enc), v, uint64(cid), nil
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
			gSpan, err := tablekey.BitmapForwardValueEncodedSpan(targetTableID, spec.id, targetKT, encVal)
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
				targetKeys, err := hopKeys(tx, acct, groupScope, opts.Hop, targetPKs, &pullBytes)
				if err != nil {
					return nil, 0, 0, err
				}
				spans := make([]keyspace.Span, 0, len(targetKeys))
				for _, keyVals := range targetKeys {
					sp, ok, err := linkKeySpan(opts.Hop, tenantVal, keyVals)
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
						_, _, pkBytes, err := tablekey.DecodeTableRowPrefix(key, ids.TenantTypeID(t.Def.TenantTypeID()))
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
				mapKey, err := tablekey.RowIdMapKey(originTableID, originKT, ids.RowID(rid))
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
	targetTableID ids.ObjectID,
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
		_, _, pkBytes, err := tablekey.DecodeTableRowPrefix(rk, ids.TenantTypeID(origin.Def.TenantTypeID()))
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
		encVal, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(kv))
		if err != nil {
			return nil, nil, nil, invalidPageBoundary()
		}
		bSpan, err = tablekey.BitmapForwardValueEncodedSpan(targetTableID, spec.id, targetKT, encVal)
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
			bSpan, err = tablekey.BitmapForwardValueSpan(targetTableID, spec.id, targetKT, tablekey.BitmapOf(kv))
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
