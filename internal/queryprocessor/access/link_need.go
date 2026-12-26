package access

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/cells"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// rowSink delivers either a general codec.Row (which may come from a covering
// index or .cpart projection) or strictly a KV-decoded codec.KVRow.
type rowSink struct {
	row func(codec.Row, int) (bool, error)
	kv  func(codec.KVRow, int) (bool, error)
}

func (s rowSink) sendKV(kr codec.KVRow, size int) (bool, error) {
	if s.kv != nil {
		return s.kv(kr, size)
	}
	return s.row(kr.Row(), size)
}

func (s rowSink) sendNonKV(r codec.Row, size int) (bool, error) {
	if s.kv != nil {
		panic("access: non-KV row emitted to KV-only scan")
	}
	return s.row(r, size)
}

func (s rowSink) kvOnly() bool { return s.kv != nil }

func (s rowSink) pageSink() pageRowSink {
	if s.kv != nil {
		return pageRowSink{kv: func(kr codec.KVRow, size int) (PageAction, error) {
			more, err := s.kv(kr, size)
			if err != nil || !more {
				return PageStop, err
			}
			return PageContinue, nil
		}}
	}
	return pageRowSink{row: func(row codec.Row, size int) (PageAction, error) {
		more, err := s.row(row, size)
		if err != nil || !more {
			return PageStop, err
		}
		return PageContinue, nil
	}}
}

// pageRowSink delivers either a general codec.Row or strictly a codec.KVRow
// for paginated scans.
type pageRowSink struct {
	row func(codec.Row, int) (PageAction, error)
	kv  func(codec.KVRow, int) (PageAction, error)
}

func (s pageRowSink) sendKV(kr codec.KVRow, size int) (PageAction, error) {
	if s.kv != nil {
		return s.kv(kr, size)
	}
	return s.row(kr.Row(), size)
}

func (s pageRowSink) sendNonKV(r codec.Row, size int) (PageAction, error) {
	if s.kv != nil {
		panic("access: non-KV row emitted to KV-only scan")
	}
	return s.row(r, size)
}

func (s pageRowSink) kvOnly() bool { return s.kv != nil }

// ScanKV reads table_row KV entries of t in r and passes strictly KV-decoded
// codec.KVRow values to fn (never covering-index or .cpart rows).
func ScanKV(tx source.ScanSource, acct *account.Statement, t codec.Table, r Range, need codec.Need, src catalog.ReadSource, fn func(row codec.KVRow, size int) (bool, error)) error {
	return scanRows(tx, acct, t, r, nil, need, src, false, rowSink{kv: fn})
}

// ScanReverseKV reads table_row KV entries of t in r in reverse key order and
// passes strictly KV-decoded codec.KVRow values to fn.
func ScanReverseKV(tx source.ScanSource, acct *account.Statement, t codec.Table, r Range, need codec.Need, src catalog.ReadSource, fn func(row codec.KVRow, size int) (bool, error)) error {
	return scanRows(tx, acct, t, r, nil, need, src, true, rowSink{kv: fn})
}

// ScanBitmapKV reads table_row KV entries matching opts and passes strictly
// KV-decoded codec.KVRow values to fn (ignoring opts.Columns and opts.Columnar).
func ScanBitmapKV(tx source.ScanSource, acct *account.Statement, t codec.Table, opts BitmapScanOptions, fn func(row codec.KVRow, size int) (bool, error)) error {
	opts.Columns = nil
	opts.Columnar = nil
	return scanBitmap(tx, acct, t, opts, rowSink{kv: fn})
}

// ScanBitmapPageKV reads table_row KV entries in bitmap index order and passes
// strictly KV-decoded codec.KVRow values to fn (ignoring opts.Columns).
func ScanBitmapPageKV(tx source.ScanSource, acct *account.Statement, t codec.Table, opts BitmapPageOptions, fn func(row codec.KVRow, size int) (PageAction, error)) (BitmapPageResult, error) {
	opts.Columns = nil
	return scanBitmapPage(tx, acct, t, opts, pageRowSink{kv: fn})
}

// ScanCrossLinkPageKV reads table_row KV entries in 1-hop cross-link order
// and passes strictly KV-decoded codec.KVRow values to fn.
func ScanCrossLinkPageKV(tx source.ScanSource, acct *account.Statement, t codec.Table, opts CrossLinkPageOptions, fn func(row codec.KVRow, orderVal types.Value, size int) (PageAction, error)) (BitmapPageResult, error) {
	return scanCrossLinkPage(tx, acct, t, opts, func(kr codec.KVRow, orderVal types.Value, size int) (PageAction, error) {
		return fn(kr, orderVal, size)
	})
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
	kv, err := cells.New(tx, acct).Decode(t, key, val, nb.Build())
	return kv.Values(), err
}

func decodeHopRow(tx source.ScanSource, acct *account.Statement, t codec.Table, key, val []byte, cols []scanplan.LinkCol[catalog.ReadSource]) ([]types.Value, ids.RowID, error) {
	b := codec.NewNeed(len(t.Def.Columns))
	for _, col := range cols {
		b.Value(int(col.ColPos))
	}
	kv, err := cells.New(tx, acct).Decode(t, key, val, b.Build())
	return kv.Values(), kv.RowID(), err
}
