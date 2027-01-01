package exec

import (
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// execScanSink is a sealed delivery for tableScanner.scanExec: either a plain
// codec.Row read (eligible for covering entries and .cpart projections) or a
// strictly KV-decoded codec.KVRow write input. Each way to read a table is a
// method, so that a sink that does not deliver one of them does not compile.
type execScanSink interface {
	// columnar reads the rows from the projection of the table when the
	// transaction can, and reports whether it did.
	columnar(sc *tableScanner, s *plan.Scan, rng access.Range, src catalog.ReadSource, env *bind.Env) (done bool, err error)
	scanRange(sc *tableScanner, tx source.ScanSource, scanAcct *account.Statement, tbl codec.Table, rng access.Range, src catalog.ReadSource, s *plan.Scan, env *bind.Env) error
	scanCrossLink(sc *tableScanner, tx source.ScanSource, tbl codec.Table, s *plan.Scan, env *bind.Env, opts access.CrossLinkPageOptions) error
	// scanOrdered reads the rows in the order of bitmap indexes.
	scanOrdered(sc *tableScanner, tx source.ScanSource, tbl codec.Table, s *plan.Scan, env *bind.Env, opts access.BitmapPageOptions) error
	scanBitmap(sc *tableScanner, tx source.ScanSource, scanAcct *account.Statement, tbl codec.Table, s *plan.Scan, env *bind.Env, opts access.BitmapScanOptions) error
}

type readExecSink struct {
	hook *colHook
	fn   func(row codec.Row, size int) (bool, error)
}

type kvExecSink struct {
	need            codec.Need
	sortMatchesByPK bool
	afterPK         opt.Val[[]byte]
	fn              func(row codec.KVRow, size int) (bool, error)
}

// passed calls the delivery of a row and, when the scan goes on, counts pass
// bytes in the account of the statement.
func (sc *tableScanner) passed(more bool, err error, pass int) (bool, error) {
	if err != nil || !more {
		return false, err
	}
	return true, sc.acct.Pass(pass)
}

// paged is passed for a scan that reads pages.
func (sc *tableScanner) paged(more bool, err error) (access.PageAction, error) {
	if more, err = sc.passed(more, err, 0); err != nil || !more {
		return access.PageStop, err
	}
	return access.PageContinue, nil
}

func (r readExecSink) columnar(sc *tableScanner, s *plan.Scan, rng access.Range, src catalog.ReadSource, env *bind.Env) (bool, error) {
	return sc.scanColumnar(s, rng, src, r.hook, env, r.fn)
}

func (r readExecSink) scanRange(sc *tableScanner, tx source.ScanSource, scanAcct *account.Statement, tbl codec.Table, rng access.Range, src catalog.ReadSource, s *plan.Scan, env *bind.Env) error {
	scan := access.Scan
	if s.Reverse {
		scan = access.ScanReverse
	}
	return scan(tx, scanAcct, tbl, rng, s.ColumnsIn(env), readNeed(s, env), src, func(row codec.Row, size int) (bool, error) {
		more, err := r.fn(row, size)
		return sc.passed(more, err, size)
	})
}

func (r readExecSink) scanCrossLink(sc *tableScanner, tx source.ScanSource, tbl codec.Table, s *plan.Scan, env *bind.Env, opts access.CrossLinkPageOptions) error {
	_, err := access.ScanCrossLinkPage(tx, sc.acct, tbl, readNeed(s, env), opts, func(row codec.Row, _ types.Value, size int) (access.PageAction, error) {
		return sc.paged(r.fn(row, size))
	})
	return err
}

func (r readExecSink) scanOrdered(sc *tableScanner, tx source.ScanSource, tbl codec.Table, s *plan.Scan, env *bind.Env, opts access.BitmapPageOptions) error {
	opts.Columns = s.ColumnsIn(env)
	_, err := access.ScanBitmapPage(tx, sc.acct, tbl, readNeed(s, env), opts, func(row codec.Row, size int) (access.PageAction, error) {
		return sc.paged(r.fn(row, size))
	})
	return err
}

func (r readExecSink) scanBitmap(sc *tableScanner, tx source.ScanSource, scanAcct *account.Statement, tbl codec.Table, s *plan.Scan, env *bind.Env, opts access.BitmapScanOptions) error {
	opts.Columns = s.ColumnsIn(env)
	opts.Unordered = s.Unordered || r.hook != nil && r.hook.unordered
	col, err := sc.columnar(s, false, !opts.Unordered)
	if err != nil {
		return err
	}
	opts.Columnar = colOpts(col, s, nil, env)
	return access.ScanBitmap(tx, scanAcct, tbl, readNeed(s, env), opts, func(row codec.Row, size int) (bool, error) {
		more, err := r.fn(row, size)
		return sc.passed(more, err, 0)
	})
}

// columnar reads nothing: a projection has no rows that a write can take.
func (kvExecSink) columnar(*tableScanner, *plan.Scan, access.Range, catalog.ReadSource, *bind.Env) (bool, error) {
	return false, nil
}

func (k kvExecSink) scanRange(sc *tableScanner, tx source.ScanSource, scanAcct *account.Statement, tbl codec.Table, rng access.Range, src catalog.ReadSource, s *plan.Scan, _ *bind.Env) error {
	scan := access.ScanKV
	if s.Reverse {
		scan = access.ScanReverseKV
	}
	return scan(tx, scanAcct, tbl, rng, k.need, src, func(row codec.KVRow, size int) (bool, error) {
		more, err := k.fn(row, size)
		return sc.passed(more, err, size)
	})
}

func (k kvExecSink) scanCrossLink(sc *tableScanner, tx source.ScanSource, tbl codec.Table, _ *plan.Scan, _ *bind.Env, opts access.CrossLinkPageOptions) error {
	_, err := access.ScanCrossLinkPageKV(tx, sc.acct, tbl, k.need, opts, func(row codec.KVRow, _ types.Value, size int) (access.PageAction, error) {
		return sc.paged(k.fn(row, size))
	})
	return err
}

func (k kvExecSink) scanOrdered(sc *tableScanner, tx source.ScanSource, tbl codec.Table, _ *plan.Scan, _ *bind.Env, opts access.BitmapPageOptions) error {
	_, err := access.ScanBitmapPageKV(tx, sc.acct, tbl, k.need, opts, func(row codec.KVRow, size int) (access.PageAction, error) {
		return sc.paged(k.fn(row, size))
	})
	return err
}

func (k kvExecSink) scanBitmap(sc *tableScanner, tx source.ScanSource, scanAcct *account.Statement, tbl codec.Table, _ *plan.Scan, _ *bind.Env, opts access.BitmapScanOptions) error {
	fn := func(row codec.KVRow, size int) (bool, error) {
		more, err := k.fn(row, size)
		return sc.passed(more, err, 0)
	}
	if k.sortMatchesByPK {
		return access.ScanBitmapKVByPK(tx, scanAcct, tbl, k.need, opts, k.afterPK, fn)
	}
	return access.ScanBitmapKV(tx, scanAcct, tbl, k.need, opts, fn)
}
