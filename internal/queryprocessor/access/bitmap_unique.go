package access

import (
	"bytes"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/trackedbm"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// A BitmapUnique leaf reads the entries of a UNIQUE constraint in its ranges,
// and the codec.Row ID of the row of each entry from the header of the row. The
// read of the row adds nothing to the reads of the transaction: the read of
// the entries conflicts with each write that adds, removes, or changes an
// entry in the ranges, and the primary key of a row, which the entry holds,
// does not change. The entries hold NULL, so IS NULL reads the entries of
// NULL as another value.
//
// A leaf under NOT narrows the first column of its constraint alone. Its
// FALSE rows are the live rows that it does not match and whose first column
// is not NULL, and none when a value of its condition is NULL. Such a leaf
// reads every entry of the constraint for the tenant: the entries in its
// ranges, and the others as a range that it scans only for the entries of
// NULL. A leaf whose condition IN (...) or IN (<query>) has no value is
// FALSE on every live row, NULL or not, and reads no entry.

// evalUnique evaluates the UniquePred p into its TRUE and FALSE rows.
func (ev *bitmapEvaluator) evalUnique(p UniquePred, needTrue, needFalse bool) (bitmapEvalPair, error) {
	ent, err := ev.t.EntryKeysOf(p.Key)
	if err != nil {
		return bitmapEvalPair{}, err
	}
	var pair bitmapEvalPair
	err = MatchKeyMatch(p.Match, KeyMatchCases[error]{
		Range: func(m KeyMatchRange) error {
			if needFalse && len(m.Range.Columns) > 1 {
				return fmt.Errorf("evaluate UniquePred on table %d under NOT: the leaf narrows %d columns of the key %+v, and a leaf under NOT narrows one", ev.t.Def.ID, len(m.Range.Columns), p.Key)
			}
			trueBM := trackedbm.New(ev.scope)
			var covered []keyspace.Span
			if err := m.Range.ranges(ev.t, ev.acct, func(span keyspace.Span) error {
				covered = append(covered, span)
				return ev.tx.Scan(p.Source, span.Start, span.End, ev.uniqueRowsInto(ent, trueBM))
			}); err != nil {
				trueBM.Release()
				return err
			}
			var falseBM *trackedbm.Bitmap
			if needFalse {
				if m.NonMatchUnknown {
					falseBM = trackedbm.New(ev.scope)
				} else {
					var err error
					falseBM, err = ev.uniqueFalseRows(ent, p.Source, trueBM, covered)
					if err != nil {
						trueBM.Release()
						return err
					}
				}
			}
			if !needTrue {
				trueBM.Release()
				trueBM = nil
			}
			pair = bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}
			return nil
		},
		EmptyUnknown: func(KeyMatchEmptyUnknown) error {
			pair = ev.emptyPair(needTrue, needFalse)
			return nil
		},
		EmptyFalse: func(KeyMatchEmptyFalse) error {
			if needTrue {
				pair.trueBM = trackedbm.New(ev.scope)
			}
			if needFalse {
				var err error
				pair.falseBM, err = ev.liveRowsCopy(p.Source)
				if err != nil {
					pair.trueBM.Release()
					return err
				}
			}
			return nil
		},
		EmptyNullUnknown: func(KeyMatchEmptyNullUnknown) error {
			trueBM := trackedbm.New(ev.scope)
			var falseBM *trackedbm.Bitmap
			if needFalse {
				var err error
				falseBM, err = ev.uniqueFalseRows(ent, p.Source, trueBM, nil)
				if err != nil {
					trueBM.Release()
					return err
				}
			}
			if !needTrue {
				trueBM.Release()
				trueBM = nil
			}
			pair = bitmapEvalPair{trueBM: trueBM, falseBM: falseBM}
			return nil
		},
	})
	return pair, err
}

// liveRowsCopy returns a copy of the live rows under src.
func (ev *bitmapEvaluator) liveRowsCopy(src catalog.ReadSource) (*trackedbm.Bitmap, error) {
	live, err := ev.getLiveRows(src)
	if err != nil {
		return nil, err
	}
	return live.CloneInto(ev.scope)
}

// uniqueFalseRows returns the live rows that are not in trueBM and whose
// first column of the constraint ent is not NULL. It reads every entry of
// ent for the tenant under src: the spans covered, which the caller scanned,
// and the others, of which it scans the entries of NULL when the first
// column can be NULL and covered does not hold them.
func (ev *bitmapEvaluator) uniqueFalseRows(ent *codec.EntryKeys, src catalog.ReadSource, trueBM *trackedbm.Bitmap, covered []keyspace.Span) (*trackedbm.Bitmap, error) {
	constraintID, ok := ent.Key().Unique()
	if !ok {
		return nil, fmt.Errorf("uniqueFalseRows: key is not a unique constraint (kind %d)", ent.Key().Kind())
	}
	tableID := ev.t.Def.ID
	all, err := tablekey.UniqueEntryValuesSpan(tableID, constraintID, ev.kt, nil)
	if err != nil {
		return nil, err
	}
	if err := WalkComplementarySpans(all, covered, func(gap keyspace.Span) error {
		return ev.tx.RecordReadRange(src, gap.Start, gap.End)
	}); err != nil {
		return nil, err
	}
	nulls := trackedbm.New(ev.scope)
	defer nulls.Release()
	if ent.Column(0).Typ.Nullable() {
		nullSpan, err := tablekey.UniqueEntryValuesSpan(tableID, constraintID, ev.kt, []tablekey.EntryValue{tablekey.EntryNull(false)})
		if err != nil {
			return nil, err
		}
		inTrue := slices.ContainsFunc(covered, func(cs keyspace.Span) bool {
			return bytes.Compare(cs.Start, nullSpan.Start) <= 0 && bytes.Compare(nullSpan.End, cs.End) <= 0
		})
		// The read of the span is in the reads already: covered holds it, or
		// the ranges recorded above do.
		if !inTrue {
			if err := ev.tx.LookupRange(nullSpan.Start, nullSpan.End, ev.uniqueRowsInto(ent, nulls)); err != nil {
				return nil, err
			}
		}
	}
	out, err := ev.liveRowsCopy(src)
	if err != nil {
		return nil, err
	}
	if err := out.AndNot(trueBM); err != nil {
		out.Release()
		return nil, err
	}
	if err := out.AndNot(nulls); err != nil {
		out.Release()
		return nil, err
	}
	return out, nil
}

// uniqueRowsInto returns the function of a scan of the entries of the
// constraint ent that adds the codec.Row ID of the row of each entry to dst.
func (ev *bitmapEvaluator) uniqueRowsInto(ent *codec.EntryKeys, dst *trackedbm.Bitmap) func(key, value []byte) error {
	return func(key, value []byte) error {
		rowKey, err := ent.RowKey(key)
		if err != nil {
			return err
		}
		row, found, err := ev.tx.Lookup(rowKey)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("UniquePred on table %d: the entry %x of the key %+v has no row at %x", ev.t.Def.ID, key, ent.Key(), rowKey)
		}
		ev.scannedBytes += int64(len(key)+len(value)) + rowvalue.CountedSize(rowKey, row)
		if err := ev.acct.Pass(len(key) + len(value) + len(rowKey) + len(row)); err != nil {
			return err
		}
		rowID, _, err := codec.DecodeRowIDPrefix(ev.t.Def.ID, row)
		if err != nil {
			return err
		}
		if rowID == 0 {
			return fmt.Errorf("UniquePred on table %d: table_row value has no row ID prefix", ev.t.Def.ID)
		}
		return dst.Add(uint64(rowID))
	}
}
