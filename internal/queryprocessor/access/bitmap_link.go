package access

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/trackedbm"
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

// LinkTarget is a sealed sum interface describing the predicate evaluated on
// the final target table of a BitmapLinkExpr.
type LinkTarget interface {
	linkTarget()
	acceptLinkTarget(v linkTargetVisitor)
}

// BitmapTargetPred evaluates Expr on a bitmap-indexed target table.
type BitmapTargetPred struct {
	Expr BitmapPredicate
}

// UniqueTargetPred evaluates a predicate on a 0-bitmap-index target table using
// a UNIQUE constraint, yielding exact matching target PK tuples directly.
// Match is always non-nil.
type UniqueTargetPred struct {
	Key    catalog.Key
	Source catalog.ReadSource
	Match  KeyMatch
	IsNull bool
}

func (BitmapTargetPred) linkTarget() {}
func (UniqueTargetPred) linkTarget() {}

func (t BitmapTargetPred) acceptLinkTarget(v linkTargetVisitor) { v.bitmap(t) }
func (t UniqueTargetPred) acceptLinkTarget(v linkTargetVisitor) { v.unique(t) }

// LinkTargetCases holds one handler for each LinkTarget variant.
//
//exhaustruct:enforce
type LinkTargetCases[R any] struct {
	Bitmap func(BitmapTargetPred) R
	Unique func(UniqueTargetPred) R
}

// MatchLinkTarget runs the handler in c matching the concrete LinkTarget
// variant of t.
func MatchLinkTarget[R any](t LinkTarget, c LinkTargetCases[R]) R {
	m := &linkTargetMatcher[R]{cases: c}
	t.acceptLinkTarget(m)
	return m.out
}

type linkTargetVisitor interface {
	bitmap(BitmapTargetPred)
	unique(UniqueTargetPred)
}

type linkTargetMatcher[R any] struct {
	cases LinkTargetCases[R]
	out   R
}

func (m *linkTargetMatcher[R]) bitmap(t BitmapTargetPred) { m.out = m.cases.Bitmap(t) }
func (m *linkTargetMatcher[R]) unique(t UniqueTargetPred) { m.out = m.cases.Unique(t) }

// BitmapLinkExpr describes a cross-link predicate along a chain of one or more
// LINK hops (Hops[0]: S -> T1, ..., Hops[k-1]: T_{k-1} -> Tk).
type BitmapLinkExpr struct {
	Hops   []scanplan.LinkHop[codec.Table, catalog.ReadSource]
	Target LinkTarget
	IsNull bool
}

func linkColIndex(col scanplan.LinkCol[catalog.ReadSource]) (scanplan.LinkColIndex[catalog.ReadSource], bool) {
	var out scanplan.LinkColIndex[catalog.ReadSource]
	ok := scanplan.MatchLinkColSource(col.Access, scanplan.LinkColSourceCases[catalog.ReadSource, bool]{
		Tenant:   func(scanplan.LinkColTenant[catalog.ReadSource]) bool { return false },
		PKPrefix: func(scanplan.LinkColPKPrefix[catalog.ReadSource]) bool { return false },
		SolePK:   func(scanplan.LinkColSolePK[catalog.ReadSource]) bool { return false },
		Index:    func(c scanplan.LinkColIndex[catalog.ReadSource]) bool { out = c; return true },
	})
	return out, ok
}

// AdaptiveLinkPred is a top-level AND cross-link conjunct (possibly negated
// with Not=true) evaluated adaptively by comparing |B_local| vs |B_target|.
type AdaptiveLinkPred struct {
	Link BitmapLinkExpr
	Not  bool
}

// unsetMatches reports whether p holds for a row whose link at a hop is
// unset, whose target reads NULL in each column: IS NULL holds for it, and
// so does NOT of a predicate that is FALSE on NULL (falseOnUnset).
func (p AdaptiveLinkPred) unsetMatches() bool {
	if p.Not {
		return p.Link.falseOnUnset()
	}
	return p.Link.IsNull
}

// falseOnUnset reports whether the predicate of le is FALSE on a row whose
// link is unset: its target has NULL in each column, and a condition IN
// (...) or IN (<query>) with no value is FALSE on it.
func (le *BitmapLinkExpr) falseOnUnset() bool {
	return MatchLinkTarget(le.Target, LinkTargetCases[bool]{
		Bitmap: func(t BitmapTargetPred) bool { return falseOnNull(t.Expr) },
		Unique: func(t UniqueTargetPred) bool { return keyMatchFalseOnNull(t.Match) },
	})
}

// evalLink evaluates a single- or multi-hop BitmapLinkExpr into a 3-valued
// (trueBM, falseBM) pair on ev.t using pull-back from the final target table.
// A row whose link at a hop is unset reads NULL from the target: it is in
// the true rows for IS NULL, and in the false rows for a predicate that is
// FALSE on NULL (falseOnUnset).
func (ev *bitmapEvaluator) evalLink(le *BitmapLinkExpr, needTrue, needFalse bool) (bitmapEvalPair, error) {
	if le == nil || len(le.Hops) == 0 {
		return bitmapEvalPair{}, fmt.Errorf("evaluate LinkPred on table %d: empty hop chain", ev.t.Def.ID)
	}
	lastHop := le.Hops[len(le.Hops)-1]
	target := lastHop.Target

	var truePKs, falsePKs [][]types.Value
	var err error
	err = MatchLinkTarget(le.Target, LinkTargetCases[error]{
		Unique: func(t UniqueTargetPred) error {
			truePKs, falsePKs, err = evalUniqueTargetPKs(ev.tx, ev.acct, ev.scope, target, t, needTrue, needFalse, &ev.scannedBytes)
			return err
		},
		Bitmap: func(t BitmapTargetPred) error {
			pair, err := evalBitmapPairOnTable(ev.tx, ev.acct, ev.scope, target, t.Expr, needTrue, needFalse, &ev.scannedBytes)
			if err != nil {
				return err
			}
			if needTrue && pair.trueBM != nil {
				truePKs, err = extractPKsFromBitmap(ev.tx, ev.acct, ev.scope, target, lastHop.TargetPKSource, pair.trueBM.BM, &ev.scannedBytes)
				pair.trueBM.Release()
				if err != nil {
					pair.falseBM.Release()
					return err
				}
			} else {
				pair.trueBM.Release()
			}
			if needFalse && pair.falseBM != nil {
				falsePKs, err = extractPKsFromBitmap(ev.tx, ev.acct, ev.scope, target, lastHop.TargetPKSource, pair.falseBM.BM, &ev.scannedBytes)
				pair.falseBM.Release()
				if err != nil {
					return err
				}
			} else {
				pair.falseBM.Release()
			}
			return nil
		},
	})
	if err != nil {
		return bitmapEvalPair{}, err
	}

	// Pull back hop by hop from len(Hops)-1 down to 0.
	for i := len(le.Hops) - 1; i >= 0; i-- {
		hop := le.Hops[i]
		if i > 0 && !catalog.HasBitmapIndexes(hop.Origin.Def) {
			var nextTrue, nextFalse [][]types.Value
			if needTrue {
				nextTrue, err = pullBackHopToPKs(ev.tx, ev.acct, ev.scope, hop, truePKs, &ev.scannedBytes)
				if err != nil {
					return bitmapEvalPair{}, err
				}
			}
			if needFalse {
				nextFalse, err = pullBackHopToPKs(ev.tx, ev.acct, ev.scope, hop, falsePKs, &ev.scannedBytes)
				if err != nil {
					return bitmapEvalPair{}, err
				}
			}
			truePKs, falsePKs = nextTrue, nextFalse
			continue
		}
		hopScope := ev.scope
		if i > 0 {
			hopScope = ev.acct.Scope()
		}
		var hopTrue, hopFalse *trackedbm.Bitmap
		if needTrue {
			hopTrue, err = pullBackHop(ev.tx, ev.acct, hopScope, hop, truePKs, &ev.scannedBytes)
			if err != nil {
				if i > 0 {
					hopScope.Release()
				}
				return bitmapEvalPair{}, err
			}
			if le.IsNull && hop.Nullable {
				if err := unionUnsetLinkRows(ev.tx, ev.acct, hop, hopTrue, &ev.scannedBytes); err != nil {
					hopTrue.Release()
					if i > 0 {
						hopScope.Release()
					}
					return bitmapEvalPair{}, err
				}
			}
		}
		if needFalse {
			hopFalse, err = pullBackHop(ev.tx, ev.acct, hopScope, hop, falsePKs, &ev.scannedBytes)
			if err != nil {
				hopTrue.Release()
				if i > 0 {
					hopScope.Release()
				}
				return bitmapEvalPair{}, err
			}
			if hop.Nullable && le.falseOnUnset() {
				if err := unionUnsetLinkRows(ev.tx, ev.acct, hop, hopFalse, &ev.scannedBytes); err != nil {
					hopTrue.Release()
					hopFalse.Release()
					if i > 0 {
						hopScope.Release()
					}
					return bitmapEvalPair{}, err
				}
			}
		}
		if i == 0 {
			return bitmapEvalPair{trueBM: hopTrue, falseBM: hopFalse}, nil
		}
		prevTargetPKSource := le.Hops[i-1].TargetPKSource
		truePKs, falsePKs = nil, nil
		if needTrue && hopTrue != nil {
			truePKs, err = extractPKsFromBitmap(ev.tx, ev.acct, ev.scope, hop.Origin, prevTargetPKSource, hopTrue.BM, &ev.scannedBytes)
			hopTrue.Release()
			if err != nil {
				hopFalse.Release()
				hopScope.Release()
				return bitmapEvalPair{}, err
			}
		}
		if needFalse && hopFalse != nil {
			falsePKs, err = extractPKsFromBitmap(ev.tx, ev.acct, ev.scope, hop.Origin, prevTargetPKSource, hopFalse.BM, &ev.scannedBytes)
			hopFalse.Release()
			if err != nil {
				hopScope.Release()
				return bitmapEvalPair{}, err
			}
		}
		hopScope.Release()
	}
	return bitmapEvalPair{}, nil
}

// extractPKsFromBitmap converts each row_id in bm on table t into its decoded
// primary-key value tuple via row_id_map, charging held tuples against scope.
func extractPKsFromBitmap(tx source.ScanSource, acct, scope *account.Statement, t codec.Table, pkSrc catalog.ReadSource, bm *bitmap.RoaringBitmap, scannedBytes *int64) ([][]types.Value, error) {
	if bm == nil || bm.IsEmpty() {
		return nil, nil
	}
	kt, err := codec.KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return nil, err
	}
	tableID := t.Def.ID
	rowPrefix, err := tablekey.TableRowPrefix(tableID, kt)
	if err != nil {
		return nil, err
	}
	pkPositions := make([]int, len(t.Def.PrimaryKey.Columns))
	for i, id := range t.Def.PrimaryKey.Columns {
		pos, _ := t.Def.ColumnIndex(id)
		pkPositions[i] = int(pos)
	}

	out := make([][]types.Value, 0, min(bm.Cardinality(), 1024))
	var loopErr error
	bm.ForEach(func(raw uint64) bool {
		rowID := ids.RowID(raw)
		mapKey, err := tablekey.RowIdMapKey(tableID, kt, rowID)
		if err != nil {
			loopErr = err
			return false
		}
		pkBytes, found, err := tx.Get(pkSrc, mapKey)
		if err != nil {
			loopErr = err
			return false
		}
		if !found {
			loopErr = fmt.Errorf("cross-link pull-back on table %d: row ID %d missing from row_id_map", t.Def.ID, rowID)
			return false
		}
		n := len(mapKey) + len(pkBytes)
		if scannedBytes != nil {
			*scannedBytes += int64(n)
		}
		if err := acct.Pass(n); err != nil {
			loopErr = err
			return false
		}
		rowKey := make([]byte, len(rowPrefix)+len(pkBytes))
		copy(rowKey, rowPrefix)
		copy(rowKey[len(rowPrefix):], pkBytes)
		fullRow, err := t.DecodeKey(rowKey)
		if err != nil {
			loopErr = err
			return false
		}
		pkVals := make([]types.Value, len(pkPositions))
		for i, pos := range pkPositions {
			pkVals[i] = fullRow[pos]
		}
		if err := scope.Hold(account.ValuesMemorySize(pkVals)); err != nil {
			loopErr = err
			return false
		}
		out = append(out, pkVals)
		return true
	})
	if loopErr != nil {
		return nil, loopErr
	}
	return out, nil
}

// evalUniqueTargetPKs scans a 0-bitmap-index target table's UNIQUE constraint
// to produce exact matching (truePKs, falsePKs) primary-key tuples directly.
func evalUniqueTargetPKs(tx source.ScanSource, acct, scope *account.Statement, target codec.Table, pred UniqueTargetPred, needTrue, needFalse bool, scannedBytes *int64) (truePKs, falsePKs [][]types.Value, err error) {
	e, err := target.EntryKeysOf(pred.Key)
	if err != nil {
		return nil, nil, err
	}
	pkPositions := make([]int, len(target.Def.PrimaryKey.Columns))
	for i, id := range target.Def.PrimaryKey.Columns {
		pos, _ := target.Def.ColumnIndex(id)
		pkPositions[i] = int(pos)
	}
	scanSpanPKs := func(span keyspace.Span, seen map[string]struct{}, dst *[][]types.Value) error {
		return tx.Scan(pred.Source, span.Start, span.End, func(key, value []byte) error {
			n := len(key) + len(value)
			if scannedBytes != nil {
				*scannedBytes += int64(n)
			}
			if err := acct.Pass(n); err != nil {
				return err
			}
			rowKey, _, err := e.DecodeEntry(key)
			if err != nil {
				return err
			}
			if _, dup := seen[string(rowKey)]; dup {
				return nil
			}
			fullRow, err := target.DecodeKey(rowKey)
			if err != nil {
				return err
			}
			pkVals := make([]types.Value, len(pkPositions))
			for i, pos := range pkPositions {
				pkVals[i] = fullRow[pos]
			}
			if err := scope.Hold(account.HashEntryOverhead + len(rowKey) + account.ValuesMemorySize(pkVals)); err != nil {
				return err
			}
			seen[string(rowKey)] = struct{}{}
			*dst = append(*dst, pkVals)
			return nil
		})
	}

	err = MatchKeyMatch(pred.Match, KeyMatchCases[error]{
		Range: func(m KeyMatchRange) error {
			var covered []keyspace.Span
			trueSeen := map[string]struct{}{}
			if err := m.Range.ranges(target, acct, func(span keyspace.Span) error {
				if needFalse && !m.NonMatchUnknown && !pred.IsNull {
					covered = append(covered, span)
				}
				if needTrue {
					return scanSpanPKs(span, trueSeen, &truePKs)
				}
				return nil
			}); err != nil {
				return err
			}
			if !needFalse || m.NonMatchUnknown {
				return nil
			}
			nonNull, err := entryKeyLayout{e}.between(nil, nil, nil)
			if err != nil {
				return err
			}
			falseSeen := map[string]struct{}{}
			if pred.IsNull {
				return scanSpanPKs(nonNull, falseSeen, &falsePKs)
			}
			return WalkComplementarySpans(nonNull, covered, func(gap keyspace.Span) error {
				return scanSpanPKs(gap, falseSeen, &falsePKs)
			})
		},
		EmptyUnknown: func(KeyMatchEmptyUnknown) error {
			return nil
		},
		EmptyFalse: func(KeyMatchEmptyFalse) error {
			if !needFalse {
				return nil
			}
			all, err := e.Span(nil)
			if err != nil {
				return err
			}
			return scanSpanPKs(all, map[string]struct{}{}, &falsePKs)
		},
		EmptyNullUnknown: func(KeyMatchEmptyNullUnknown) error {
			if !needFalse {
				return nil
			}
			nonNull, err := entryKeyLayout{e}.between(nil, nil, nil)
			if err != nil {
				return err
			}
			return scanSpanPKs(nonNull, map[string]struct{}{}, &falsePKs)
		},
	})
	if err != nil {
		return nil, nil, err
	}
	return truePKs, falsePKs, nil
}

// hopKeys returns the tuples of the key of hop.Target that hop.Link names,
// of the rows of hop.Target whose primary keys are pks: pks itself for the
// primary key. For a UNIQUE constraint it reads each row by its primary key
// through hop.TargetPKSource, and returns the values of the columns of the
// constraint of each row that it finds, except a tuple with a NULL, which no
// link names. It counts the tuples that it holds in scope.
func hopKeys(tx source.ScanSource, acct, scope *account.Statement, hop scanplan.LinkHop[codec.Table, catalog.ReadSource], pks [][]types.Value, scannedBytes *int64) ([][]types.Value, error) {
	if hop.Link.TargetUnique == 0 || len(pks) == 0 {
		return pks, nil
	}
	target := hop.Target
	key, found := target.Def.KeyPositions(hop.Link.TargetUnique)
	if !found {
		return nil, fmt.Errorf("the link %q names the unique constraint %d, which the table %d does not have", hop.Link.Name, hop.Link.TargetUnique, target.Def.ID)
	}
	kt, err := codec.KeyTenant(target.Def, target.Tenant)
	if err != nil {
		return nil, err
	}
	out := make([][]types.Value, 0, len(pks))
	for _, pk := range pks {
		rk, err := codec.BuildRowKey(target.Def, kt, pk)
		if err != nil {
			return nil, err
		}
		val, found, err := tx.Get(hop.TargetPKSource, rk)
		if err != nil {
			return nil, err
		}
		n := len(rk) + len(val)
		if scannedBytes != nil {
			*scannedBytes += int64(n)
		}
		if err := acct.Pass(n); err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		row, err := target.DecodeRow(rk, val)
		if err != nil {
			return nil, err
		}
		vals := make([]types.Value, len(key))
		for i, pos := range key {
			vals[i] = row[pos]
		}
		if slices.ContainsFunc(vals, types.Value.IsNull) {
			continue
		}
		if err := scope.Hold(account.ValuesMemorySize(vals)); err != nil {
			return nil, err
		}
		out = append(out, vals)
	}
	return out, nil
}

// hopTargetKey returns a key that names the row of hop.Target, in the tenant
// part kt, that the non-NULL values vals of the columns of hop.Link name,
// without a read: the key of the row for the primary key, and the start of
// the span of the entries with vals for a UNIQUE constraint.
func hopTargetKey(hop scanplan.LinkHop[codec.Table, catalog.ReadSource], kt keyspace.Tenant, vals []types.Value) ([]byte, error) {
	if hop.Link.TargetUnique == 0 {
		return codec.BuildRowKey(hop.Target.Def, kt, vals)
	}
	span, err := hopEntrySpan(hop, vals)
	return span.Start, err
}

// hopEntrySpan returns the span of the entries of the UNIQUE constraint of
// hop.Target that hop.Link names, with the values vals.
func hopEntrySpan(hop scanplan.LinkHop[codec.Table, catalog.ReadSource], vals []types.Value) (keyspace.Span, error) {
	e, err := hop.Target.EntryKeysOf(hop.Link.TargetKeyOf())
	if err != nil {
		return keyspace.Span{}, err
	}
	return e.Span(vals)
}

// hopTargetRow returns the key of the row of hop.Target, in the tenant part
// kt, that the non-NULL values vals of the columns of hop.Link name, and
// false when no row has them. For the primary key it reads nothing and
// returns true: the read of the row tells whether it is there. For a UNIQUE
// constraint it reads the span of the entries with vals through
// hop.TargetKeySource, also when the span holds none.
func hopTargetRow(tx source.ScanSource, acct *account.Statement, hop scanplan.LinkHop[codec.Table, catalog.ReadSource], kt keyspace.Tenant, vals []types.Value, scannedBytes *int64) ([]byte, bool, error) {
	if hop.Link.TargetUnique == 0 {
		key, err := codec.BuildRowKey(hop.Target.Def, kt, vals)
		return key, true, err
	}
	e, err := hop.Target.EntryKeysOf(hop.Link.TargetKeyOf())
	if err != nil {
		return nil, false, err
	}
	span, err := e.Span(vals)
	if err != nil {
		return nil, false, err
	}
	var rk []byte
	err = tx.Scan(hop.TargetKeySource, span.Start, span.End, func(key, _ []byte) error {
		if scannedBytes != nil {
			*scannedBytes += int64(len(key))
		}
		if err := acct.Pass(len(key)); err != nil {
			return err
		}
		var err error
		if rk, _, err = e.DecodeEntry(key); err != nil {
			return err
		}
		return errHopFound
	})
	if err != nil && !errors.Is(err, errHopFound) {
		return nil, false, err
	}
	return rk, rk != nil, nil
}

// encodeLinkTupleKey encodes a slice of already-encoded bitmap scalar values
// into a length-prefixed canonical key for exact composite tuple matching.
func encodeLinkTupleKey(encVals [][]byte) string {
	total := 0
	for _, b := range encVals {
		total += binary.MaxVarintLen64 + len(b)
	}
	buf := make([]byte, 0, total)
	for _, b := range encVals {
		buf = binary.AppendUvarint(buf, uint64(len(b)))
		buf = append(buf, b...)
	}
	return string(buf)
}

// encodeValuesAsBitmapScalars encodes a PK tuple using the same scalar bitmap
// representation stored in 0x01 reverse entries.
func encodeValuesAsBitmapScalars(hop scanplan.LinkHop[codec.Table, catalog.ReadSource], vals []types.Value) ([][]byte, bool, error) {
	enc := make([][]byte, len(hop.Cols))
	for i, col := range hop.Cols {
		if col.IsTenant() {
			continue
		}
		colType := hop.Origin.Def.Columns[col.ColPos].Type
		v := vals[i]
		if v.IsNull() || !keyHolds(colType, v) {
			return nil, false, nil
		}
		kv, err := codec.KeyValue(colType, v)
		if err != nil {
			return nil, false, err
		}
		b, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(kv))
		if err != nil {
			return nil, false, err
		}
		enc[i] = b
	}
	return enc, true, nil
}

// tenantValue returns the value of the tenant column of t in the rows of its
// tenant t.Tenant, or NULL when t has no tenant column.
func tenantValue(t codec.Table) (types.Value, error) {
	if !t.Def.HasTenant() {
		return types.Null(), nil
	}
	pos, found := t.Def.ColumnIndex(t.Def.TenantColumn)
	if !found {
		return types.Value{}, fmt.Errorf("the table %d has the tenant column ID %d, which is no column of the table", t.Def.ID, t.Def.TenantColumn)
	}
	c := t.Def.Columns[pos]
	v, ok := t.Tenant.Value(c.Type.ValueType().Kind())
	if !ok {
		return types.Value{}, fmt.Errorf("the tenant of a read of the table %d is no value of the tenant column %q of the type %s", t.Def.ID, c.Name, c.Type)
	}
	return v, nil
}

// linkTenantHolds reports whether a row of the tenant of hop.Origin can point
// to the target row whose primary key has the values vals: the value of each
// constituent column that is the tenant column of hop.Origin is tenantVal,
// from tenantValue.
func linkTenantHolds(hop scanplan.LinkHop[codec.Table, catalog.ReadSource], tenantVal types.Value, vals []types.Value) bool {
	for i, col := range hop.Cols {
		if col.IsTenant() && (vals[i].IsNull() || !types.Equal(vals[i], tenantVal)) {
			return false
		}
	}
	return true
}

// linkKeySpan returns the range of the keys of the rows of hop.Origin, a hop
// with PKPrefix, that point to the target row whose primary key has the
// values vals, and false when no row of the tenant of hop.Origin can point
// to that row. tenantVal is from tenantValue.
func linkKeySpan(hop scanplan.LinkHop[codec.Table, catalog.ReadSource], tenantVal types.Value, vals []types.Value) (keyspace.Span, bool, error) {
	def := hop.Origin.Def
	for i, col := range hop.Cols {
		if vals[i].IsNull() || !keyHolds(def.Columns[col.ColPos].Type, vals[i]) {
			return keyspace.Span{}, false, nil
		}
	}
	if !linkTenantHolds(hop, tenantVal, vals) {
		return keyspace.Span{}, false, nil
	}
	prefix := def.LinkKeyPrefix(hop.Link)
	pk := make([]types.Value, len(prefix))
	for i, li := range prefix {
		pk[i] = tenantVal
		if li >= 0 {
			pk[i] = vals[li]
		}
	}
	sp, err := hop.Origin.KeySpan(pk)
	return sp, err == nil, err
}

// pullBackHop maps a slice of non-NULL target PK tuples back across hop into a
// row_id bitmap on hop.Origin (which must have HasBitmapIndexes(hop.Origin.Def)).
// It compares the constituent columns with the tuples of the key of the
// target that the link names (hopKeys).
// When hop is a non-PK-prefix composite link and len(targetPKs) > 1, exact
// composite tuple equality is verified against targetPKs to eliminate
// cross-product false positives across constituent columns.
func pullBackHop(tx source.ScanSource, acct, scope *account.Statement, hop scanplan.LinkHop[codec.Table, catalog.ReadSource], targetPKs [][]types.Value, scannedBytes *int64) (*trackedbm.Bitmap, error) {
	out := trackedbm.New(scope)
	targetPKs, err := hopKeys(tx, acct, scope, hop, targetPKs, scannedBytes)
	if err != nil {
		out.Release()
		return nil, err
	}
	if len(targetPKs) == 0 {
		return out, nil
	}
	origin := hop.Origin
	kt, err := codec.KeyTenant(origin.Def, origin.Tenant)
	if err != nil {
		out.Release()
		return nil, err
	}
	tenantVal, err := tenantValue(origin)
	if err != nil {
		out.Release()
		return nil, err
	}
	if slices.ContainsFunc(hop.Cols, (scanplan.LinkCol[catalog.ReadSource]).IsTenant) {
		targetPKs = slices.DeleteFunc(slices.Clone(targetPKs), func(vals []types.Value) bool {
			return !linkTenantHolds(hop, tenantVal, vals)
		})
		if len(targetPKs) == 0 {
			return out, nil
		}
	}
	tableID := origin.Def.ID

	if hop.PKPrefix {
		spans := make([]keyspace.Span, 0, len(targetPKs))
		for _, pkVals := range targetPKs {
			sp, ok, err := linkKeySpan(hop, tenantVal, pkVals)
			if err != nil {
				out.Release()
				return nil, err
			}
			if ok {
				spans = append(spans, sp)
			}
		}
		slices.SortFunc(spans, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
		spans = slices.CompactFunc(spans, func(a, b keyspace.Span) bool { return bytes.Equal(a.Start, b.Start) })
		for _, sp := range spans {
			err := tx.Scan(hop.PKSource, sp.Start, sp.End, func(key, value []byte) error {
				n := len(key) + len(value)
				if scannedBytes != nil {
					*scannedBytes += int64(n)
				}
				if err := acct.Pass(n); err != nil {
					return err
				}
				rowID, _, err := codec.DecodeRowIDPrefix(origin.Def.ID, value)
				if err != nil {
					return err
				}
				out.BM.Add(uint64(rowID))
				return out.Sync()
			})
			if err != nil {
				out.Release()
				return nil, err
			}
		}
		return out, nil
	}

	// Non-PK-prefix link: check whether any constituent column is the sole
	// column of a 1-column PK on Origin.
	solePKIdx := -1
	for i, col := range hop.Cols {
		if col.IsSolePK() {
			solePKIdx = i
			break
		}
	}
	if solePKIdx >= 0 {
		type pkProbe struct {
			rowKey []byte
			vals   []types.Value
		}
		tupleScope := acct.Scope()
		defer tupleScope.Release()
		targetSet := map[string]struct{}{}
		probes := make([]pkProbe, 0, len(targetPKs))
		seenKey := map[string]struct{}{}
		for _, pkVals := range targetPKs {
			enc, ok, err := encodeValuesAsBitmapScalars(hop, pkVals)
			if err != nil {
				out.Release()
				return nil, err
			}
			if !ok {
				continue
			}
			tk := encodeLinkTupleKey(enc)
			if _, exists := targetSet[tk]; !exists {
				if err := tupleScope.Hold(account.HashEntryOverhead + len(tk)); err != nil {
					out.Release()
					return nil, err
				}
				targetSet[tk] = struct{}{}
			}
			rk, err := codec.BuildRowKey(origin.Def, kt, []types.Value{pkVals[solePKIdx]})
			if err != nil {
				out.Release()
				return nil, err
			}
			if _, dup := seenKey[string(rk)]; dup {
				continue
			}
			seenKey[string(rk)] = struct{}{}
			probes = append(probes, pkProbe{rowKey: rk, vals: pkVals})
		}
		slices.SortFunc(probes, func(a, b pkProbe) int { return bytes.Compare(a.rowKey, b.rowKey) })
		for _, pr := range probes {
			val, found, err := tx.Get(hop.PKSource, pr.rowKey)
			if err != nil {
				out.Release()
				return nil, err
			}
			n := len(pr.rowKey) + len(val)
			if scannedBytes != nil {
				*scannedBytes += int64(n)
			}
			if err := acct.Pass(n); err != nil {
				out.Release()
				return nil, err
			}
			if !found {
				continue
			}
			rowVals, rowID, err := origin.DecodeRowWithID(pr.rowKey, val)
			if err != nil {
				out.Release()
				return nil, err
			}
			rowColVals := make([]types.Value, len(hop.Cols))
			hasNull := false
			for j, col := range hop.Cols {
				if rowVals[col.ColPos].IsNull() {
					hasNull = true
					break
				}
				rowColVals[j] = rowVals[col.ColPos]
			}
			if hasNull {
				continue
			}
			enc, ok, err := encodeValuesAsBitmapScalars(hop, rowColVals)
			if err != nil {
				out.Release()
				return nil, err
			}
			if !ok {
				continue
			}
			if _, match := targetSet[encodeLinkTupleKey(enc)]; match {
				out.BM.Add(uint64(rowID))
				if err := out.Sync(); err != nil {
					out.Release()
					return nil, err
				}
			}
		}
		return out, nil
	}

	// All constituent columns have single-column bitmap indexes.
	workScope := acct.Scope()
	defer workScope.Release()

	var acc *trackedbm.Bitmap
	defer func() { acc.Release() }()

	indexed := 0
	for j, col := range hop.Cols {
		idxCol, isIdx := linkColIndex(col)
		if !isIdx {
			continue
		}
		indexed++
		colType := origin.Def.Columns[col.ColPos].Type
		valKind, ok := codec.KeyKindOf(colType.ValueType().Kind())
		if !ok {
			out.Release()
			return nil, fmt.Errorf("cross-link pull-back on table %d: unsupported column type %s", origin.Def.ID, colType)
		}
		spans := make([]keyspace.Span, 0, len(targetPKs))
		for _, pkVals := range targetPKs {
			v := pkVals[j]
			if v.IsNull() || !keyHolds(colType, v) {
				continue
			}
			kv, err := codec.KeyValue(colType, v)
			if err != nil {
				out.Release()
				return nil, err
			}
			sp, err := tablekey.BitmapForwardValueSpan(tableID, idxCol.IndexID, kt, tablekey.BitmapOf(kv))
			if err != nil {
				out.Release()
				return nil, err
			}
			spans = append(spans, sp)
		}
		slices.SortFunc(spans, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
		spans = slices.CompactFunc(spans, func(a, b keyspace.Span) bool { return bytes.Equal(a.Start, b.Start) })
		if len(spans) == 0 {
			return out, nil
		}
		cur := trackedbm.New(workScope)
		for _, sp := range spans {
			err := tx.Scan(idxCol.Source, sp.Start, sp.End, func(key, value []byte) error {
				n := len(key) + len(value)
				if scannedBytes != nil {
					*scannedBytes += int64(n)
				}
				if err := acct.Pass(n); err != nil {
					return err
				}
				_, _, _, _, chunkID, err := tablekey.DecodeBitmapForwardKey(key, origin.Def.TenantTypeID(), valKind)
				if err != nil {
					return err
				}
				if err := cur.BM.AddChunk(uint64(chunkID), value); err != nil {
					return err
				}
				return cur.Sync()
			})
			if err != nil {
				cur.Release()
				out.Release()
				return nil, err
			}
		}
		if acc == nil {
			acc = cur
		} else {
			acc.BM.And(cur.BM)
			cur.Release()
			if err := acc.Sync(); err != nil {
				out.Release()
				return nil, err
			}
		}
		if acc.BM.IsEmpty() {
			return out, nil
		}
	}

	// Verify exact composite tuple equality when more than one column has an
	// index and len(targetPKs) > 1 so cross-product false positives across
	// separate single-column bitmaps are eliminated.
	if indexed > 1 && len(targetPKs) > 1 {
		targetSet := make(map[string]struct{}, len(targetPKs))
		for _, pkVals := range targetPKs {
			enc, ok, err := encodeValuesAsBitmapScalars(hop, pkVals)
			if err != nil {
				out.Release()
				return nil, err
			}
			if !ok {
				continue
			}
			tk := encodeLinkTupleKey(enc)
			if _, exists := targetSet[tk]; !exists {
				if err := workScope.Hold(account.HashEntryOverhead + len(tk)); err != nil {
					out.Release()
					return nil, err
				}
				targetSet[tk] = struct{}{}
			}
		}
		encVals := make([][]byte, len(hop.Cols))
		var verifyErr error
		acc.BM.ForEach(func(raw uint64) bool {
			rowID := ids.RowID(raw)
			for j, col := range hop.Cols {
				idxCol, isIdx := linkColIndex(col)
				if !isIdx {
					continue
				}
				revKey, err := tablekey.BitmapReverseKey(tableID, idxCol.IndexID, kt, rowID)
				if err != nil {
					verifyErr = err
					return false
				}
				val, found, err := tx.Get(idxCol.Source, revKey)
				if err != nil {
					verifyErr = err
					return false
				}
				if !found {
					verifyErr = fmt.Errorf("cross-link composite verify on table %d: row ID %d missing 0x01 entry in index %d", origin.Def.ID, rowID, idxCol.IndexID)
					return false
				}
				n := len(revKey) + len(val)
				if scannedBytes != nil {
					*scannedBytes += int64(n)
				}
				if err := acct.Pass(n); err != nil {
					verifyErr = err
					return false
				}
				if len(val) == 1 && val[0] == 0x01 {
					return true
				}
				encVals[j] = val
			}
			if _, match := targetSet[encodeLinkTupleKey(encVals)]; match {
				out.BM.Add(raw)
				if err := out.Sync(); err != nil {
					verifyErr = err
					return false
				}
			}
			return true
		})
		if verifyErr != nil {
			out.Release()
			return nil, verifyErr
		}
		return out, nil
	}

	out.BM.Or(acc.BM)
	if err := out.Sync(); err != nil {
		out.Release()
		return nil, err
	}
	return out, nil
}

// unionUnsetLinkRows adds every row_id of hop.Origin where at least one
// nullable constituent column of hop is NULL into dst.
func unionUnsetLinkRows(tx source.ScanSource, acct *account.Statement, hop scanplan.LinkHop[codec.Table, catalog.ReadSource], dst *trackedbm.Bitmap, scannedBytes *int64) error {
	if !hop.Nullable || hop.PKPrefix {
		return nil
	}
	origin := hop.Origin
	kt, err := codec.KeyTenant(origin.Def, origin.Tenant)
	if err != nil {
		return err
	}
	tableID := origin.Def.ID
	for _, col := range hop.Cols {
		idxCol, isIdx := linkColIndex(col)
		if !col.Nullable || !isIdx {
			continue
		}
		colType := origin.Def.Columns[col.ColPos].Type
		valKind, ok := codec.KeyKindOf(colType.ValueType().Kind())
		if !ok {
			return fmt.Errorf("unset link rows on table %d: unsupported column type %s", origin.Def.ID, colType)
		}
		span, err := tablekey.BitmapForwardValueSpan(tableID, idxCol.IndexID, kt, tablekey.BitmapNull())
		if err != nil {
			return err
		}
		err = tx.Scan(idxCol.Source, span.Start, span.End, func(key, value []byte) error {
			n := len(key) + len(value)
			if scannedBytes != nil {
				*scannedBytes += int64(n)
			}
			if err := acct.Pass(n); err != nil {
				return err
			}
			_, _, _, _, chunkID, err := tablekey.DecodeBitmapForwardKey(key, origin.Def.TenantTypeID(), valKind)
			if err != nil {
				return err
			}
			if err := dst.BM.AddChunk(uint64(chunkID), value); err != nil {
				return err
			}
			return dst.Sync()
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// crossLinkNoLocalPullLimit bounds the target cardinality pulled back eagerly
// when the source table has no local bitmap filter, keeping OCC read_record
// well below 4 MiB and allowing LIMIT / page_size early stop on large targets.
const crossLinkNoLocalPullLimit uint64 = 1024

// lazyLinkProbe evaluates a cross-link predicate lazily for candidate origin
// rows using memoized PeekRowID lookups against the pre-evaluated target bitmap.
type lazyLinkProbe struct {
	hops         []scanplan.LinkHop[codec.Table, catalog.ReadSource]
	targetBM     *trackedbm.Bitmap
	uniqueKeySet map[string]struct{}
	// unset is the result of the probe for a row whose link at a hop is
	// unset (AdaptiveLinkPred.unsetMatches).
	unset     bool
	not       bool
	scope     *account.Statement
	originKT  keyspace.Tenant
	tenantVal types.Value
	targetKTs []keyspace.Tenant
	colSpecs  []codec.BitmapIndexSpec
	midMemo   []map[string][]types.Value
	finalMemo map[string]bool
}

func newLazyLinkUniqueProbe(scope *account.Statement, hops []scanplan.LinkHop[codec.Table, catalog.ReadSource], uniquePKs [][]types.Value, unset, not bool) (*lazyLinkProbe, error) {
	p, err := newLazyLinkProbe(scope, hops, nil, unset, not)
	if err != nil {
		return nil, err
	}
	lastIdx := len(hops) - 1
	lastHop := hops[lastIdx]
	set := make(map[string]struct{}, len(uniquePKs))
	for _, pkVals := range uniquePKs {
		tKey, err := codec.BuildRowKey(lastHop.Target.Def, p.targetKTs[lastIdx], pkVals)
		if err != nil {
			return nil, err
		}
		ks := string(tKey)
		if _, exists := set[ks]; !exists {
			if err := scope.Hold(account.HashEntryOverhead + len(ks)); err != nil {
				return nil, err
			}
			set[ks] = struct{}{}
		}
	}
	p.uniqueKeySet = set
	return p, nil
}

// pullBackHopToPKs pulls targetPKs back through a 0-bitmap-index PK-prefix hop
// by scanning hop.Origin's matching table_row prefix spans and decoding PK
// tuples directly from keys without touching row_id or row_id_map. It
// compares the constituent columns with the tuples of the key of the target
// that the link names (hopKeys).
func pullBackHopToPKs(tx source.ScanSource, acct, scope *account.Statement, hop scanplan.LinkHop[codec.Table, catalog.ReadSource], targetPKs [][]types.Value, scannedBytes *int64) ([][]types.Value, error) {
	targetPKs, err := hopKeys(tx, acct, scope, hop, targetPKs, scannedBytes)
	if err != nil || len(targetPKs) == 0 {
		return nil, err
	}
	origin := hop.Origin
	tenantVal, err := tenantValue(origin)
	if err != nil {
		return nil, err
	}
	spans := make([]keyspace.Span, 0, len(targetPKs))
	seenSpan := map[string]struct{}{}
	for _, pkVals := range targetPKs {
		sp, ok, err := linkKeySpan(hop, tenantVal, pkVals)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		sk := string(sp.Start)
		if _, dup := seenSpan[sk]; dup {
			continue
		}
		seenSpan[sk] = struct{}{}
		spans = append(spans, sp)
	}
	slices.SortFunc(spans, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
	pkColPos := make([]catalog.ColPos, len(origin.Def.PrimaryKey.Columns))
	for i, id := range origin.Def.PrimaryKey.Columns {
		pkColPos[i], _ = origin.Def.ColumnIndex(id)
	}
	var out [][]types.Value
	for _, ps := range spans {
		err := tx.Scan(hop.PKSource, ps.Start, ps.End, func(key, value []byte) error {
			n := len(key) + len(value)
			if scannedBytes != nil {
				*scannedBytes += int64(n)
			}
			if err := acct.Pass(n); err != nil {
				return err
			}
			fullRow, err := origin.DecodeKey(key)
			if err != nil {
				return err
			}
			pkTuple := make([]types.Value, len(pkColPos))
			for i, pos := range pkColPos {
				pkTuple[i] = fullRow[pos]
			}
			if err := scope.Hold(account.ValuesMemorySize(pkTuple)); err != nil {
				return err
			}
			out = append(out, pkTuple)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func newLazyLinkProbe(scope *account.Statement, hops []scanplan.LinkHop[codec.Table, catalog.ReadSource], targetBM *trackedbm.Bitmap, unset, not bool) (*lazyLinkProbe, error) {
	origin := hops[0].Origin
	originKT, err := codec.KeyTenant(origin.Def, origin.Tenant)
	if err != nil {
		return nil, err
	}
	tenantVal, err := tenantValue(origin)
	if err != nil {
		return nil, err
	}
	targetKTs := make([]keyspace.Tenant, len(hops))
	for i, h := range hops {
		kt, err := codec.KeyTenant(h.Target.Def, h.Target.Tenant)
		if err != nil {
			return nil, err
		}
		targetKTs[i] = kt
	}
	colSpecs := make([]codec.BitmapIndexSpec, len(hops[0].Cols))
	for i, col := range hops[0].Cols {
		if idxCol, isIdx := linkColIndex(col); isIdx {
			spec, err := codec.BitmapIndexByID(origin.Def, idxCol.IndexID)
			if err != nil {
				return nil, err
			}
			colSpecs[i] = spec
		}
	}
	var midMemo []map[string][]types.Value
	if len(hops) > 1 {
		midMemo = make([]map[string][]types.Value, len(hops)-1)
		for i := range midMemo {
			midMemo[i] = map[string][]types.Value{}
		}
	}
	return &lazyLinkProbe{
		hops:      hops,
		targetBM:  targetBM,
		unset:     unset,
		not:       not,
		scope:     scope,
		originKT:  originKT,
		tenantVal: tenantVal,
		targetKTs: targetKTs,
		colSpecs:  colSpecs,
		midMemo:   midMemo,
		finalMemo: map[string]bool{},
	}, nil
}

func (p *lazyLinkProbe) release() {
	if p == nil {
		return
	}
	p.targetBM.Release()
	p.targetBM = nil
}

// probeRowID tests whether originRowID satisfies p, optionally reusing
// knownFirstVal, the value of hop 0's first constituent column other than the
// tenant column, when streaming that column's forward index.
func (p *lazyLinkProbe) probeRowID(tx source.ScanSource, acct *account.Statement, originRowID ids.RowID, knownFirstVal *types.Value, scannedBytes *int64) (bool, error) {
	hop0 := p.hops[0]
	origin := hop0.Origin
	tableID := origin.Def.ID
	vals := make([]types.Value, len(hop0.Cols))

	if hop0.PKPrefix {
		mapKey, err := tablekey.RowIdMapKey(tableID, p.originKT, originRowID)
		if err != nil {
			return false, err
		}
		pkBytes, found, err := tx.Get(hop0.PKSource, mapKey)
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("lazy cross-link probe on table %d: row ID %d missing from row_id_map", origin.Def.ID, originRowID)
		}
		n := len(mapKey) + len(pkBytes)
		if scannedBytes != nil {
			*scannedBytes += int64(n)
		}
		if err := acct.Pass(n); err != nil {
			return false, err
		}
		rowPrefix, err := tablekey.TableRowPrefix(tableID, p.originKT)
		if err != nil {
			return false, err
		}
		rk := make([]byte, len(rowPrefix)+len(pkBytes))
		copy(rk, rowPrefix)
		copy(rk[len(rowPrefix):], pkBytes)
		fullRow, err := origin.DecodeKey(rk)
		if err != nil {
			return false, err
		}
		for i, col := range hop0.Cols {
			vals[i] = fullRow[col.ColPos]
		}
		return p.probeFirstHopVals(tx, acct, vals, scannedBytes)
	}

	for i, col := range hop0.Cols {
		if col.IsTenant() {
			vals[i] = p.tenantVal
			continue
		}
		if knownFirstVal != nil {
			vals[i] = *knownFirstVal
			knownFirstVal = nil
			if vals[i].IsNull() {
				return p.unset, nil
			}
			continue
		}
		if col.IsSolePK() {
			mapKey, err := tablekey.RowIdMapKey(tableID, p.originKT, originRowID)
			if err != nil {
				return false, err
			}
			pkBytes, found, err := tx.Get(hop0.PKSource, mapKey)
			if err != nil {
				return false, err
			}
			if !found {
				return false, fmt.Errorf("lazy cross-link probe on table %d: row ID %d missing from row_id_map", origin.Def.ID, originRowID)
			}
			n := len(mapKey) + len(pkBytes)
			if scannedBytes != nil {
				*scannedBytes += int64(n)
			}
			if err := acct.Pass(n); err != nil {
				return false, err
			}
			rowPrefix, err := tablekey.TableRowPrefix(tableID, p.originKT)
			if err != nil {
				return false, err
			}
			rk := make([]byte, len(rowPrefix)+len(pkBytes))
			copy(rk, rowPrefix)
			copy(rk[len(rowPrefix):], pkBytes)
			fullRow, err := origin.DecodeKey(rk)
			if err != nil {
				return false, err
			}
			vals[i] = fullRow[col.ColPos]
			continue
		}
		idxCol, isIdx := linkColIndex(col)
		if !isIdx {
			return false, fmt.Errorf("lazy cross-link probe on table %d: constituent column %d has no bitmap index", origin.Def.ID, col.ColPos)
		}
		revKey, err := tablekey.BitmapReverseKey(tableID, idxCol.IndexID, p.originKT, originRowID)
		if err != nil {
			return false, err
		}
		enc, found, err := tx.Get(idxCol.Source, revKey)
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("lazy cross-link probe on table %d: row ID %d missing 0x01 entry in index %d", origin.Def.ID, originRowID, idxCol.IndexID)
		}
		n := len(revKey) + len(enc)
		if scannedBytes != nil {
			*scannedBytes += int64(n)
		}
		if err := acct.Pass(n); err != nil {
			return false, err
		}
		v, err := reverseValue(p.colSpecs[i], enc)
		if err != nil {
			return false, err
		}
		if v.IsNull() {
			return p.unset, nil
		}
		vals[i] = v
	}
	return p.probeFirstHopVals(tx, acct, vals, scannedBytes)
}

// probeRowValues tests whether an already-decoded origin row satisfies p.
func (p *lazyLinkProbe) probeRowValues(tx source.ScanSource, acct *account.Statement, rowVals []types.Value, scannedBytes *int64) (bool, error) {
	hop0 := p.hops[0]
	vals := make([]types.Value, len(hop0.Cols))
	for i, col := range hop0.Cols {
		v := rowVals[col.ColPos]
		if v.IsNull() {
			return p.unset, nil
		}
		vals[i] = v
	}
	return p.probeFirstHopVals(tx, acct, vals, scannedBytes)
}

func (p *lazyLinkProbe) probeFirstHopVals(tx source.ScanSource, acct *account.Statement, curVals []types.Value, scannedBytes *int64) (bool, error) {
	for _, v := range curVals {
		if v.IsNull() {
			return p.unset, nil
		}
	}
	// Follow intermediate hops 0..len(hops)-2 via memoized target row reads.
	for i := 0; i < len(p.hops)-1; i++ {
		hop := p.hops[i]
		nextHop := p.hops[i+1]
		memoKey, err := hopTargetKey(hop, p.targetKTs[i], curVals)
		if err != nil {
			return false, err
		}
		nextVals, cached := p.midMemo[i][string(memoKey)]
		if !cached {
			tKey, found, err := hopTargetRow(tx, acct, hop, p.targetKTs[i], curVals, scannedBytes)
			if err != nil || !found {
				return false, err
			}
			rawVal, found, err := tx.Get(hop.TargetPKSource, tKey)
			if err != nil {
				return false, err
			}
			n := len(tKey) + len(rawVal)
			if scannedBytes != nil {
				*scannedBytes += int64(n)
			}
			if err := acct.Pass(n); err != nil {
				return false, err
			}
			if !found {
				return false, nil
			}
			decoded, err := hop.Target.DecodeRow(tKey, rawVal)
			if err != nil {
				return false, err
			}
			nextVals = make([]types.Value, len(nextHop.Cols))
			for j, col := range nextHop.Cols {
				nextVals[j] = decoded[col.ColPos]
			}
			if err := p.scope.Hold(account.HashEntryOverhead + len(memoKey) + account.ValuesMemorySize(nextVals)); err != nil {
				return false, err
			}
			p.midMemo[i][string(memoKey)] = nextVals
		}
		for _, v := range nextVals {
			if v.IsNull() {
				return p.unset, nil
			}
		}
		curVals = nextVals
	}

	// Final hop: check uniqueKeySet (0-bitmap target) or memoized PeekRowID ∈ targetBM.
	lastIdx := len(p.hops) - 1
	lastHop := p.hops[lastIdx]
	memoKey, err := hopTargetKey(lastHop, p.targetKTs[lastIdx], curVals)
	if err != nil {
		return false, err
	}
	if p.uniqueKeySet != nil && lastHop.Link.TargetUnique == 0 {
		_, hit := p.uniqueKeySet[string(memoKey)]
		return hit, nil
	}
	if hit, cached := p.finalMemo[string(memoKey)]; cached {
		return hit, nil
	}
	tKey, found, err := hopTargetRow(tx, acct, lastHop, p.targetKTs[lastIdx], curVals, scannedBytes)
	if err != nil {
		return false, err
	}
	hit := false
	switch {
	case !found:
	case p.uniqueKeySet != nil:
		_, hit = p.uniqueKeySet[string(tKey)]
	default:
		rawVal, found, err := tx.Get(lastHop.TargetPKSource, tKey)
		if err != nil {
			return false, err
		}
		n := len(tKey) + len(rawVal)
		if scannedBytes != nil {
			*scannedBytes += int64(n)
		}
		if err := acct.Pass(n); err != nil {
			return false, err
		}
		if found {
			rowID, _, err := codec.DecodeRowIDPrefix(lastHop.Target.Def.ID, rawVal)
			if err != nil {
				return false, err
			}
			hit = p.targetBM.BM.Contains(uint64(rowID))
		}
	}
	if err := p.scope.Hold(account.HashEntryOverhead + len(memoKey) + 1); err != nil {
		return false, err
	}
	p.finalMemo[string(memoKey)] = hit
	return hit, nil
}

// adaptiveLinkState holds the result of evaluating local WHERE and adaptive
// cross-link predicates on table t:
//   - empty is true when the conjunction is statically/dynamically empty.
//   - localBM is non-nil when a candidate row_id bitmap on t was built (from
//     local WHERE and/or pulled-back cross-links); nil when t has no local
//     filter and every cross-link chose the lazy-probe branch.
//   - probes lists the cross-link predicates whose |B_target| exceeded |B_local|
//     (or crossLinkNoLocalPullLimit when localBM == nil) and will be evaluated
//     lazily with memoized PeekRowID as candidates stream.
type adaptiveLinkState struct {
	empty        bool
	localBM      *trackedbm.Bitmap
	probes       []*lazyLinkProbe
	scannedBytes int64
}

func (s *adaptiveLinkState) release() {
	if s == nil {
		return
	}
	s.localBM.Release()
	s.localBM = nil
	for _, p := range s.probes {
		p.release()
	}
	s.probes = nil
}

// hopChainTarget is a sealed result of evaluating an adaptive cross-link
// predicate's final target table: empty, skipped (an AllRows predicate when
// skipping is enabled), or a matchedHopTarget carrying either UNIQUE PKs or a
// target row-ID bitmap.
type hopChainTarget interface {
	hopChainTarget()
}

type hopTargetEmpty struct{}
type hopTargetSkip struct{}

func (hopTargetEmpty) hopChainTarget() {}
func (hopTargetSkip) hopChainTarget()  {}

// matchedHopTarget is a sealed non-empty, non-skipped hopChainTarget.
type matchedHopTarget interface {
	hopChainTarget
	matchedHopTarget()
	hopRank() int
	predOf() AdaptiveLinkPred
	targetCard() uint64
	release()
	targetPKs(tx source.ScanSource, acct, scope *account.Statement, hop scanplan.LinkHop[codec.Table, catalog.ReadSource], scannedBytes *int64) ([][]types.Value, error)
	pullBack(tx source.ScanSource, acct, scope *account.Statement, includeUnset bool, scannedBytes *int64) (*trackedbm.Bitmap, error)
	newProbe(scope *account.Statement) (*lazyLinkProbe, error)
}

func compareHopSelectivity(a, b matchedHopTarget) int {
	if ra, rb := a.hopRank(), b.hopRank(); ra != rb {
		return cmp.Compare(ra, rb)
	}
	return cmp.Compare(a.targetCard(), b.targetCard())
}

type uniqueHopTarget struct {
	pred AdaptiveLinkPred
	pks  [][]types.Value
}

func (uniqueHopTarget) hopChainTarget()             {}
func (uniqueHopTarget) matchedHopTarget()           {}
func (*uniqueHopTarget) hopRank() int               { return 0 }
func (u *uniqueHopTarget) predOf() AdaptiveLinkPred { return u.pred }
func (u *uniqueHopTarget) targetCard() uint64       { return uint64(len(u.pks)) }
func (*uniqueHopTarget) release()                   {}

func (u *uniqueHopTarget) targetPKs(_ source.ScanSource, _, _ *account.Statement, _ scanplan.LinkHop[codec.Table, catalog.ReadSource], _ *int64) ([][]types.Value, error) {
	return u.pks, nil
}

func (u *uniqueHopTarget) pullBack(tx source.ScanSource, acct, scope *account.Statement, includeUnset bool, scannedBytes *int64) (*trackedbm.Bitmap, error) {
	return pullBackChainFromTarget(tx, acct, scope, u.pred.Link.Hops, nil, u.pks, includeUnset, scannedBytes)
}

func (u *uniqueHopTarget) newProbe(scope *account.Statement) (*lazyLinkProbe, error) {
	return newLazyLinkUniqueProbe(scope, u.pred.Link.Hops, u.pks, u.pred.unsetMatches(), u.pred.Not)
}

type bitmapHopTarget struct {
	pred AdaptiveLinkPred
	bm   *trackedbm.Bitmap
}

func (bitmapHopTarget) hopChainTarget()             {}
func (bitmapHopTarget) matchedHopTarget()           {}
func (*bitmapHopTarget) hopRank() int               { return 1 }
func (b *bitmapHopTarget) predOf() AdaptiveLinkPred { return b.pred }

func (b *bitmapHopTarget) targetCard() uint64 {
	if b.bm == nil {
		return 0
	}
	return b.bm.BM.Cardinality()
}

func (b *bitmapHopTarget) release() {
	b.bm.Release()
	b.bm = nil
}

func (b *bitmapHopTarget) targetPKs(tx source.ScanSource, acct, scope *account.Statement, hop scanplan.LinkHop[codec.Table, catalog.ReadSource], scannedBytes *int64) ([][]types.Value, error) {
	return extractPKsFromBitmap(tx, acct, scope, hop.Target, hop.TargetPKSource, b.bm.BM, scannedBytes)
}

func (b *bitmapHopTarget) pullBack(tx source.ScanSource, acct, scope *account.Statement, includeUnset bool, scannedBytes *int64) (*trackedbm.Bitmap, error) {
	return pullBackChainFromTarget(tx, acct, scope, b.pred.Link.Hops, b.bm, nil, includeUnset, scannedBytes)
}

func (b *bitmapHopTarget) newProbe(scope *account.Statement) (*lazyLinkProbe, error) {
	bm := b.bm
	b.bm = nil
	p, err := newLazyLinkProbe(scope, b.pred.Link.Hops, bm, b.pred.unsetMatches(), b.pred.Not)
	if err != nil {
		bm.Release()
		return nil, err
	}
	return p, nil
}

// evalHopChainTarget evaluates pred's final target predicate once across all
// adaptive cross-link callers. When skipAllRows is true, an AllRows target
// predicate returns hopTargetSkip{} without evaluating a bitmap.
func evalHopChainTarget(
	tx source.ScanSource,
	acct, scope *account.Statement,
	pred AdaptiveLinkPred,
	skipAllRows bool,
	scannedBytes *int64,
) (hopChainTarget, error) {
	lastHop := pred.Link.Hops[len(pred.Link.Hops)-1]
	target := lastHop.Target
	var res hopChainTarget
	err := MatchLinkTarget(pred.Link.Target, LinkTargetCases[error]{
		Unique: func(t UniqueTargetPred) error {
			truePKs, falsePKs, err := evalUniqueTargetPKs(tx, acct, scope, target, t, !pred.Not, pred.Not, scannedBytes)
			if err != nil {
				return err
			}
			pks := truePKs
			if pred.Not {
				pks = falsePKs
			}
			if len(pks) == 0 && (!pred.unsetMatches() || !anyHopNullable(pred.Link.Hops)) {
				res = hopTargetEmpty{}
				return nil
			}
			res = &uniqueHopTarget{pred: pred, pks: pks}
			return nil
		},
		Bitmap: func(t BitmapTargetPred) error {
			if skipAllRows && isAllRows(t.Expr) {
				res = hopTargetSkip{}
				return nil
			}
			pair, err := evalBitmapPairOnTable(tx, acct, scope, target, t.Expr, !pred.Not, pred.Not, scannedBytes)
			if err != nil {
				return err
			}
			bm := pair.trueBM
			if pred.Not {
				bm = pair.falseBM
			}
			var card uint64
			if bm != nil {
				card = bm.BM.Cardinality()
			}
			if card == 0 && (!pred.unsetMatches() || !anyHopNullable(pred.Link.Hops)) {
				bm.Release()
				res = hopTargetEmpty{}
				return nil
			}
			res = &bitmapHopTarget{pred: pred, bm: bm}
			return nil
		},
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

// prepareAdaptiveLinks evaluates whereExpr (when non-nil) and lazyLinks on
// table t (which has HasBitmapIndexes(t.Def) == true), comparing exact
// RoaringBitmap cardinalities |B_local| vs |B_target| to decide per predicate
// between pull-back and lazy memoized probing.
func prepareAdaptiveLinks(tx source.ScanSource, acct, scope *account.Statement, t codec.Table, whereExpr BitmapPredicate, lazyLinks []AdaptiveLinkPred) (*adaptiveLinkState, error) {
	st := &adaptiveLinkState{}
	if whereExpr != nil {
		pair, err := evalBitmapPairOnTable(tx, acct, scope, t, whereExpr, true, false, &st.scannedBytes)
		if err != nil {
			return nil, err
		}
		st.localBM = pair.trueBM
		if st.localBM == nil || st.localBM.BM.IsEmpty() {
			st.release()
			st.empty = true
			return st, nil
		}
	}
	if len(lazyLinks) == 0 {
		return st, nil
	}

	evals := make([]matchedHopTarget, 0, len(lazyLinks))
	cleanupEvals := func() {
		for _, el := range evals {
			el.release()
		}
	}

	for _, pred := range lazyLinks {
		res, err := evalHopChainTarget(tx, acct, scope, pred, false, &st.scannedBytes)
		if err != nil {
			cleanupEvals()
			st.release()
			return nil, err
		}
		switch el := res.(type) {
		case hopTargetEmpty:
			cleanupEvals()
			st.release()
			st.empty = true
			return st, nil
		case hopTargetSkip:
			continue
		case matchedHopTarget:
			evals = append(evals, el)
		default:
			cleanupEvals()
			st.release()
			return nil, fmt.Errorf("unexpected hop chain target %T", res)
		}
	}

	// Process smallest |B_target| (and 0-bitmap-index unique targets) first so
	// pulling back a selective target shrinks |B_local| before evaluating larger ones.
	slices.SortStableFunc(evals, compareHopSelectivity)

	for _, el := range evals {
		var pullBack bool
		switch el.(type) {
		case *uniqueHopTarget:
			pullBack = true
		case *bitmapHopTarget:
			if st.localBM != nil {
				pullBack = el.targetCard() <= st.localBM.BM.Cardinality()
			} else {
				pullBack = el.targetCard() <= crossLinkNoLocalPullLimit
			}
		}
		if pullBack {
			pulled, err := el.pullBack(tx, acct, scope, el.predOf().unsetMatches(), &st.scannedBytes)
			el.release()
			if err != nil {
				cleanupEvals()
				st.release()
				return nil, err
			}
			if st.localBM == nil {
				st.localBM = pulled
			} else {
				st.localBM.BM.And(pulled.BM)
				pulled.Release()
				if err := st.localBM.Sync(); err != nil {
					cleanupEvals()
					st.release()
					return nil, err
				}
			}
			if st.localBM.BM.IsEmpty() {
				cleanupEvals()
				st.release()
				st.empty = true
				return st, nil
			}
			continue
		}

		// |B_local| < |B_target| (or no local filter and |B_target| > pull limit):
		// keep targetBM as a lazy memoized probe.
		probe, err := el.newProbe(scope)
		if err != nil {
			cleanupEvals()
			st.release()
			return nil, err
		}
		st.probes = append(st.probes, probe)
	}
	return st, nil
}

func anyHopNullable(hops []scanplan.LinkHop[codec.Table, catalog.ReadSource]) bool {
	for _, h := range hops {
		if h.Nullable {
			return true
		}
	}
	return false
}

func pullBackChainFromTarget(tx source.ScanSource, acct, scope *account.Statement, hops []scanplan.LinkHop[codec.Table, catalog.ReadSource], targetBM *trackedbm.Bitmap, uniquePKs [][]types.Value, includeUnset bool, scannedBytes *int64) (*trackedbm.Bitmap, error) {
	lastHop := hops[len(hops)-1]
	pks := uniquePKs
	var err error
	if targetBM != nil {
		pks, err = extractPKsFromBitmap(tx, acct, scope, lastHop.Target, lastHop.TargetPKSource, targetBM.BM, scannedBytes)
		if err != nil {
			return nil, err
		}
	}
	for i := len(hops) - 1; i >= 0; i-- {
		hop := hops[i]
		if i > 0 && !catalog.HasBitmapIndexes(hop.Origin.Def) {
			pks, err = pullBackHopToPKs(tx, acct, scope, hop, pks, scannedBytes)
			if err != nil {
				return nil, err
			}
			continue
		}
		hopScope := scope
		if i > 0 {
			hopScope = acct.Scope()
		}
		cur, err := pullBackHop(tx, acct, hopScope, hop, pks, scannedBytes)
		if err != nil {
			if i > 0 {
				hopScope.Release()
			}
			return nil, err
		}
		if includeUnset && hop.Nullable {
			if err := unionUnsetLinkRows(tx, acct, hop, cur, scannedBytes); err != nil {
				cur.Release()
				if i > 0 {
					hopScope.Release()
				}
				return nil, err
			}
		}
		if i == 0 {
			return cur, nil
		}
		pks, err = extractPKsFromBitmap(tx, acct, scope, hop.Origin, hops[i-1].TargetPKSource, cur.BM, scannedBytes)
		cur.Release()
		hopScope.Release()
		if err != nil {
			return nil, err
		}
	}
	return trackedbm.New(scope), nil
}

// prepareNoBitmapLazyProbes evaluates cross-link target predicates for a
// 0-bitmap-index origin table without ever constructing or touching row_id
// bitmaps on the origin table.
func prepareNoBitmapLazyProbes(tx source.ScanSource, acct, scope *account.Statement, lazyLinks []AdaptiveLinkPred, scannedBytes *int64) (probes []*lazyLinkProbe, empty bool, err error) {
	cleanup := func() {
		for _, p := range probes {
			p.release()
		}
	}
	for _, pred := range lazyLinks {
		res, err := evalHopChainTarget(tx, acct, scope, pred, true, scannedBytes)
		if err != nil {
			cleanup()
			return nil, false, err
		}
		switch el := res.(type) {
		case hopTargetEmpty:
			cleanup()
			return nil, true, nil
		case hopTargetSkip:
			continue
		case matchedHopTarget:
			probe, err := el.newProbe(scope)
			if err != nil {
				cleanup()
				return nil, false, err
			}
			probes = append(probes, probe)
		default:
			cleanup()
			return nil, false, fmt.Errorf("unexpected hop chain target %T", res)
		}
	}
	return probes, false, nil
}

var errHopFound = errors.New("hop target found")
