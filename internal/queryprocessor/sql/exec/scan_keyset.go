package exec

import (
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// primaryKeySet computes the canonical primary-key KeySet restricting s for
// the bound environment env without recording speculative outer reads or outer
// range reads. Real OCC reads from folded paths, subqueries, and pulled-back
// semi-join inner queries are preserved.
//
// Returned Some(ks) always belongs to tablekey.TableRowSpan(t.Def.ID, kt.Scope()).
// Returns None when s scans every tenant, when s is a Range plan on a non-PK
// key or with zero columns, or when active conditions do not narrow the
// primary key.
func (sc *tableScanner) primaryKeySet(s *plan.Scan, env *bind.Env) (opt.Val[scanplan.KeySet], error) {
	if s.Table.EveryTenant() {
		return opt.None[scanplan.KeySet](), nil
	}
	t := sc.tables.table(s.Table.TableRef)
	kt, err := codec.KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return opt.None[scanplan.KeySet](), err
	}
	space, err := tablekey.TableRowSpan(t.Def.ID, kt.Scope())
	if err != nil {
		return opt.None[scanplan.KeySet](), err
	}
	var left []types.Value
	if s.Fold != nil {
		row, skip, err := sc.foldRow(s, nil, env)
		if err != nil {
			return opt.None[scanplan.KeySet](), err
		}
		if skip {
			return opt.Some(scanplan.EmptyKeySet(space)), nil
		}
		left = row
	}

	scratch := sc.acct.Scope()
	defer scratch.Release()
	getScratch := func() *account.Statement { return scratch }

	if s.Bitmap == nil {
		if err := sc.semis.chooseRange(s, left, env, sc.acct); err != nil {
			return opt.None[scanplan.KeySet](), err
		}
		if s.Range.Key.Kind() != catalog.PrimaryKeyKind || len(s.Range.Columns) == 0 {
			return opt.None[scanplan.KeySet](), nil
		}
		var rbuf rangeBuffer
		rng, ok, err := values(s.Range, left, env, getScratch, &rbuf)
		if err != nil {
			return opt.None[scanplan.KeySet](), err
		}
		if !ok {
			return opt.Some(scanplan.EmptyKeySet(space)), nil
		}
		if len(rng.Columns) == 0 {
			return opt.None[scanplan.KeySet](), nil
		}
		ks, err := rng.KeySet(t, scratch)
		if err != nil {
			return opt.None[scanplan.KeySet](), err
		}
		return opt.Some(ks), nil
	}

	bp := s.Bitmap
	rowSource := bitmapBaseRowSource(bp)
	whereExpr, semis, err := sc.evalTopLevelBitmap(usedWhere(bp.Where, env), left, env, getScratch, rowSource)
	if err != nil {
		return opt.None[scanplan.KeySet](), err
	}
	localWhere, lazyLinks := splitTopLevelAdaptiveLinks(whereExpr)

	countFn := func(tx source.ScanSource, acct *account.Statement, w access.BitmapPredicate, limit uint64) (uint64, bool, error) {
		var (
			sel access.Selection = access.Range{Key: catalog.PKKey()}
			rem                  = w
		)
		keys, rest, err := access.TakeKeys(t, acct, catalog.PKKey(), w)
		if err != nil {
			return 0, false, err
		}
		if ks, ok := keys.Get(); ok {
			if ks.IsEmpty() {
				return 0, true, nil
			}
			sel = access.SpanRange{Key: catalog.PKKey(), Keys: ks}
			rem = rest
		}
		var n uint64
		pOpts := access.PageScanOptions{Where: rem, LazyLinks: lazyLinks, ScanLimit: access.UnlimitedPageScan()}
		_, err = access.ScanPage(tx, acct, t, sel, codec.None(), rowSource, pOpts, func(codec.Row, int) (access.PageAction, error) {
			n++
			return pageAction(n <= limit), nil
		})
		return n, n <= limit, err
	}
	chosen, err := sc.semis.chooseBitmap(s, localWhere, semis, env, sc.acct, countFn)
	if err != nil {
		return opt.None[scanplan.KeySet](), err
	}
	if chosen == nil {
		return opt.None[scanplan.KeySet](), nil
	}
	keys, _, err := access.TakeKeys(t, scratch, catalog.PKKey(), chosen)
	if err != nil {
		return opt.None[scanplan.KeySet](), err
	}
	return keys, nil
}
