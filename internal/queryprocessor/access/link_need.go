package access

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/cells"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// rowSink is a sealed sum of a general codec.Row sink (which may receive
// covering-index or .cpart rows) and a KV-only codec.KVRow sink. Only
// anyRowSink offers sendRow, so non-KV branches cannot target a kvRowSink.
//
//sumtype:decl
type rowSink interface {
	rowSink()
	pageSink() pageRowSink
}

type anyRowSink struct {
	fn func(codec.Row, int) (bool, error)
}

func (anyRowSink) rowSink() {}

func (s anyRowSink) sendRow(r codec.Row, size int) (bool, error) {
	return s.fn(r, size)
}

func (s anyRowSink) pageSink() pageRowSink {
	return anyPageSink{fn: func(r codec.Row, size int) (PageAction, error) {
		return pageMore(s.fn(r, size))
	}}
}

type kvRowSink struct {
	fn func(codec.KVRow, int) (bool, error)
}

func (kvRowSink) rowSink() {}

func (s kvRowSink) pageSink() pageRowSink {
	return kvPageSink{fn: func(kr codec.KVRow, size int) (PageAction, error) {
		return pageMore(s.fn(kr, size))
	}}
}

// pageRowSink is a sealed sum of a general paginated codec.Row sink and a
// KV-only paginated codec.KVRow sink.
//
//sumtype:decl
type pageRowSink interface {
	pageRowSink()
}

type anyPageSink struct {
	fn func(codec.Row, int) (PageAction, error)
}

func (anyPageSink) pageRowSink() {}

func (s anyPageSink) sendRow(r codec.Row, size int) (PageAction, error) {
	return s.fn(r, size)
}

type kvPageSink struct {
	fn func(codec.KVRow, int) (PageAction, error)
}

func (kvPageSink) pageRowSink() {}

// crossLinkSink is a sealed sum of a general paginated cross-link codec.Row
// sink and a KV-only paginated cross-link codec.KVRow sink.
type crossLinkSink interface {
	// decode decodes an origin row once, in the form that the sink takes.
	decode(reader cells.Reader, t codec.Table, key, value []byte, need codec.Need) (crossLinkRow, error)
}

// crossLinkRow is an origin row that a crossLinkSink decoded: the values that
// the probes of the scan read, and the delivery of the row to the sink.
type crossLinkRow interface {
	values() []types.Value
	send(orderVal types.Value, size int) (PageAction, error)
}

type anyCrossLinkSink struct {
	fn func(codec.Row, types.Value, int) (PageAction, error)
}

func (s anyCrossLinkSink) decode(reader cells.Reader, t codec.Table, key, value []byte, need codec.Need) (crossLinkRow, error) {
	row, err := reader.DecodeRead(t, key, value, need)
	if err != nil {
		return nil, err
	}
	return anyCrossLinkRow{row: row, fn: s.fn}, nil
}

type anyCrossLinkRow struct {
	row codec.Row
	fn  func(codec.Row, types.Value, int) (PageAction, error)
}

func (r anyCrossLinkRow) values() []types.Value { return r.row.Values }

func (r anyCrossLinkRow) send(orderVal types.Value, size int) (PageAction, error) {
	return r.fn(r.row, orderVal, size)
}

type kvCrossLinkSink struct {
	fn func(codec.KVRow, types.Value, int) (PageAction, error)
}

func (s kvCrossLinkSink) decode(reader cells.Reader, t codec.Table, key, value []byte, need codec.Need) (crossLinkRow, error) {
	row, err := reader.Decode(t, key, value, need)
	if err != nil {
		return nil, err
	}
	return kvCrossLinkRow{row: row, fn: s.fn}, nil
}

type kvCrossLinkRow struct {
	row codec.KVRow
	fn  func(codec.KVRow, types.Value, int) (PageAction, error)
}

func (r kvCrossLinkRow) values() []types.Value { return r.row.Values() }

func (r kvCrossLinkRow) send(orderVal types.Value, size int) (PageAction, error) {
	return r.fn(r.row, orderVal, size)
}

func pageMore(more bool, err error) (PageAction, error) {
	if err != nil || !more {
		return PageStop, err
	}
	return PageContinue, nil
}

func decodeSendRow(out rowSink, reader cells.Reader, t codec.Table, key, value []byte, need codec.Need, size int, check func([]types.Value) (bool, error)) (bool, error) {
	switch s := out.(type) {
	case anyRowSink:
		row, err := reader.DecodeRead(t, key, value, need)
		if err != nil {
			return false, err
		}
		if check != nil {
			if ok, err := check(row.Values); err != nil || !ok {
				return err == nil, err
			}
		}
		return s.fn(row, size)
	case kvRowSink:
		kv, err := reader.Decode(t, key, value, need)
		if err != nil {
			return false, err
		}
		if check != nil {
			if ok, err := check(kv.Values()); err != nil || !ok {
				return err == nil, err
			}
		}
		return s.fn(kv, size)
	default:
		return false, fmt.Errorf("access: unknown rowSink %T", out)
	}
}

func decodeSendPage(out pageRowSink, reader cells.Reader, t codec.Table, key, value []byte, need codec.Need, size int, after func([]types.Value) (cursor []types.Value, emit bool, err error)) (PageAction, error) {
	switch s := out.(type) {
	case anyPageSink:
		row, err := reader.DecodeRead(t, key, value, need)
		if err != nil {
			return PageStop, err
		}
		if after != nil {
			cursor, emit, err := after(row.Values)
			if err != nil {
				return PageStop, err
			}
			if !emit {
				return PageContinue, nil
			}
			if cursor != nil {
				row = row.WithCursor(cursor)
			}
		}
		return s.fn(row, size)
	case kvPageSink:
		kv, err := reader.Decode(t, key, value, need)
		if err != nil {
			return PageStop, err
		}
		if after != nil {
			cursor, emit, err := after(kv.Values())
			if err != nil {
				return PageStop, err
			}
			if !emit {
				return PageContinue, nil
			}
			if cursor != nil {
				kv = kv.WithCursor(cursor)
			}
		}
		return s.fn(kv, size)
	default:
		return PageStop, fmt.Errorf("access: unknown pageRowSink %T", out)
	}
}

// ScanKV reads table_row KV entries of t in r and passes strictly KV-decoded
// codec.KVRow values to fn (never covering-index or .cpart rows).
func ScanKV(tx source.ScanSource, acct *account.Statement, t codec.Table, r Range, need codec.Need, src catalog.ReadSource, fn func(row codec.KVRow, size int) (bool, error)) error {
	return scanRows(tx, acct, t, r, nil, need, src, false, kvRowSink{fn: fn})
}

// ScanReverseKV reads table_row KV entries of t in r in reverse key order and
// passes strictly KV-decoded codec.KVRow values to fn.
func ScanReverseKV(tx source.ScanSource, acct *account.Statement, t codec.Table, r Range, need codec.Need, src catalog.ReadSource, fn func(row codec.KVRow, size int) (bool, error)) error {
	return scanRows(tx, acct, t, r, nil, need, src, true, kvRowSink{fn: fn})
}

// ScanBitmapKV reads table_row KV entries matching opts and passes strictly
// KV-decoded codec.KVRow values to fn (ignoring opts.Columns and opts.Columnar).
func ScanBitmapKV(tx source.ScanSource, acct *account.Statement, t codec.Table, need codec.Need, opts BitmapScanOptions, fn func(row codec.KVRow, size int) (bool, error)) error {
	opts.Columns = nil
	opts.Columnar = nil
	return scanBitmap(tx, acct, t, need, opts, pkOrderOpts{}, kvRowSink{fn: fn})
}

// ScanBitmapKVByPK reads table_row KV entries matching opts in ascending
// primary-key order (ignoring opts.Columns and opts.Columnar), skipping rows
// with PK <= afterPK when set. For a full primary-key range without lazy
// links, it evaluates the bitmap predicate once; when at most 4096 row IDs
// match and the resolved primary keys fit in remaining statement memory, it
// resolves and sorts PKs via row_id_map so reads scale with the matches rather
// than total table size. When more than 4096 row IDs match or remaining
// statement memory is insufficient, it falls back to streaming table_row
// starting strictly after afterPK while reusing the evaluated bitmap.
func ScanBitmapKVByPK(tx source.ScanSource, acct *account.Statement, t codec.Table, need codec.Need, opts BitmapScanOptions, afterPK opt.Val[[]byte], fn func(row codec.KVRow, size int) (bool, error)) error {
	opts.Columns = nil
	opts.Columnar = nil
	return scanBitmap(tx, acct, t, need, opts, pkOrderOpts{sortSmall: true, afterPK: afterPK}, kvRowSink{fn: fn})
}

// ScanBitmapPageKV reads table_row KV entries in bitmap index order and passes
// strictly KV-decoded codec.KVRow values to fn (ignoring opts.Columns).
func ScanBitmapPageKV(tx source.ScanSource, acct *account.Statement, t codec.Table, need codec.Need, opts BitmapPageOptions, fn func(row codec.KVRow, size int) (PageAction, error)) (BitmapPageResult, error) {
	opts.Columns = nil
	return scanBitmapPage(tx, acct, t, need, opts, kvPageSink{fn: fn})
}

// ScanCrossLinkPageKV reads table_row KV entries in 1-hop cross-link order
// and passes strictly KV-decoded codec.KVRow values to fn.
func ScanCrossLinkPageKV(tx source.ScanSource, acct *account.Statement, t codec.Table, need codec.Need, opts CrossLinkPageOptions, fn func(row codec.KVRow, orderVal types.Value, size int) (PageAction, error)) (BitmapPageResult, error) {
	return scanCrossLinkPage(tx, acct, t, need, opts, kvCrossLinkSink{fn: fn})
}

func needWithExtras(width int, base codec.Need, add func(*codec.NeedBuilder)) codec.Need {
	b := codec.NewNeed(width)
	for pos := range width {
		switch base.Level(pos) {
		case codec.NeedNone:
		case codec.NeedValue:
			b.Value(pos)
		case codec.NeedCompare:
			b.Compare(pos)
		}
	}
	add(b)
	return b.Build()
}

func probeNeed(width int, base codec.Need, probes []*lazyLinkProbe) codec.Need {
	if len(probes) == 0 {
		return base
	}
	return needWithExtras(width, base, func(b *codec.NeedBuilder) {
		for _, p := range probes {
			if len(p.hops) == 0 {
				continue
			}
			for _, col := range p.hops[0].Cols {
				b.Value(int(col.ColPos))
			}
		}
	})
}

func probesOnlyNeed(width int, probes []*lazyLinkProbe) codec.Need {
	return probeNeed(width, codec.None(), probes)
}

func orderNeed(width int, base codec.Need, cols []orderCol, probes []*lazyLinkProbe) codec.Need {
	return needWithExtras(width, base, func(b *codec.NeedBuilder) {
		for _, c := range cols {
			b.Value(c.spec.ColPos)
		}
		for _, p := range probes {
			if len(p.hops) == 0 {
				continue
			}
			for _, col := range p.hops[0].Cols {
				b.Value(int(col.ColPos))
			}
		}
	})
}

func entryNeed(width int, base codec.Need, e *codec.EntryKeys, probes []*lazyLinkProbe) codec.Need {
	if e == nil && len(probes) == 0 {
		return base
	}
	return needWithExtras(width, base, func(b *codec.NeedBuilder) {
		if e != nil {
			for i := range e.Len() {
				b.Value(e.Column(i).Pos)
			}
		}
		for _, p := range probes {
			if len(p.hops) == 0 {
				continue
			}
			for _, col := range p.hops[0].Cols {
				b.Value(int(col.ColPos))
			}
		}
	})
}

func decodeColumns(tx source.ScanSource, acct *account.Statement, t codec.Table, key, val []byte, cols []catalog.ColPos) ([]types.Value, error) {
	nb := codec.NewNeed(len(t.Def.Columns))
	for _, pos := range cols {
		nb.Value(int(pos))
	}
	row, err := cells.New(tx, acct).DecodeRead(t, key, val, nb.Build())
	return row.Values, err
}

func decodeHopRow(tx source.ScanSource, acct *account.Statement, t codec.Table, key, val []byte, cols []scanplan.LinkCol[catalog.ReadSource]) ([]types.Value, ids.RowID, error) {
	b := codec.NewNeed(len(t.Def.Columns))
	for _, col := range cols {
		b.Value(int(col.ColPos))
	}
	row, err := cells.New(tx, acct).DecodeRead(t, key, val, b.Build())
	return row.Values, row.RowID(), err
}
