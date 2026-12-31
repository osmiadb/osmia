package access

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/cells"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type entryKeyLayout struct {
	*codec.EntryKeys
}

func (e entryKeyLayout) width() int { return e.Len() }

func (e entryKeyLayout) column(i int) (types.Type, error) {
	return e.Column(i).Typ, nil
}

func (entryKeyLayout) nulls() bool { return true }

func (e entryKeyLayout) span(vs []types.Value) (keyspace.Span, error) {
	return e.Span(vs)
}

func (e entryKeyLayout) between(vs []types.Value, lower, upper []scanplan.Bound[types.Value]) (keyspace.Span, error) {
	if len(vs) >= e.Len() {
		return keyspace.Span{}, fmt.Errorf("the entries of the key %+v of the table %d have %d columns, and a range has bounds on the column %d", e.Key(), e.Table().Def.ID, e.Len(), len(vs)+1)
	}
	typ := e.Column(len(vs)).Typ
	ends := func(bs []scanplan.Bound[types.Value]) ([]tablekey.EntryBound, error) {
		out := make([]tablekey.EntryBound, len(bs))
		for i, b := range bs {
			v, err := codec.KeyValue(typ, b.Value)
			if err != nil {
				return nil, fmt.Errorf("a bound of the column %d of the key %+v of the table %d: %w", len(vs)+1, e.Key(), e.Table().Def.ID, err)
			}
			out[i] = tablekey.EntryBound{Value: v, Inclusive: b.Inclusive}
		}
		return out, nil
	}
	lo, err := ends(lower)
	if err != nil {
		return keyspace.Span{}, err
	}
	hi, err := ends(upper)
	if err != nil {
		return keyspace.Span{}, err
	}
	return e.Between(vs, lo, hi)
}

// scanEntries reads the rows of t in the ranges of r, a range of the
// entries of a unique constraint, with the columns cols, in reverse order
// when reverse is true.
func scanEntries(tx source.ScanSource, acct *account.Statement, t codec.Table, sel Selection, cols []int, need codec.Need, src catalog.ReadSource, reverse bool, out rowSink) error {
	key := sel.selectionKey()
	e, err := t.EntryKeysOf(key)
	if err != nil {
		return err
	}
	var (
		cover  *entryCover
		anyOut anyRowSink
	)
	if s, ok := out.(anyRowSink); ok {
		anyOut = s
		cover, err = newEntryCover(e, cols)
		if err != nil {
			return err
		}
	}
	reader := cells.New(tx, acct)
	return scanKeys(tx, acct, t, sel, src, reverse, func(keyBytes, _ []byte) (bool, error) {
		if err := acct.Pass(len(keyBytes)); err != nil {
			return false, err
		}
		if cover != nil {
			row, err := cover.row(e, keyBytes)
			if err != nil {
				return false, err
			}
			acct.AddScanBytes(uint64(len(keyBytes)))
			return anyOut.sendRow(row, len(keyBytes))
		}
		rowKey, err := e.RowKey(keyBytes)
		if err != nil {
			return false, err
		}
		value, found, err := tx.Get(src, rowKey)
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("the entry %x of the key %+v of the table %d has no row at %x", keyBytes, key, t.Def.ID, rowKey)
		}
		rowSize := int(rowvalue.CountedSize(rowKey, value))
		acct.AddScanBytes(uint64(len(keyBytes) + rowSize))
		return decodeSendRow(out, reader, t, rowKey, value, need, rowSize, nil)
	})
}
