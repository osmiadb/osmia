package access

import (
	"bytes"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// uniqueOrderTables returns the table items (id INT64, target_id INT64, grp
// INT64, u INT64), PRIMARY KEY (id), INDEX (target_id), INDEX (grp), UNIQUE
// (u), with the rows 1 to 8, and the table targets (id INT64, flag INT64),
// PRIMARY KEY (id), INDEX (flag), with the rows 1 to 1030 of flag 1 and the
// row 2000 of flag 0. The row id of items has grp = id % 2 and u = 10 * id,
// and its target_id is 2000 for the row 7 and id for the others. It also
// returns the predicate grp = 1, the lazy link to a target of flag 1, and
// the key of UNIQUE (u).
func uniqueOrderTables(t *testing.T) (*bitmapMemTxn, codec.Table, BitmapPredicate, []AdaptiveLinkPred, catalog.Key) {
	t.Helper()
	i64 := types.Of(types.Int64)
	targetsDef := catalog.NewTable(521)
	for _, name := range []string{"id", "flag"} {
		if _, err := targetsDef.AddColumn(name, i64); err != nil {
			t.Fatal(err)
		}
	}
	if err := targetsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	flagIdx, err := targetsDef.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	itemsDef := catalog.NewTable(522)
	for _, name := range []string{"id", "target_id", "grp", "u"} {
		if _, err := itemsDef.AddColumn(name, i64); err != nil {
			t.Fatal(err)
		}
	}
	if err := itemsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tidIdx, err := itemsDef.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	grpIdx, err := itemsDef.AddIndex(3)
	if err != nil {
		t.Fatal(err)
	}
	uq, err := itemsDef.AddUnique("items_u_key", []catalog.ColumnID{4})
	if err != nil {
		t.Fatal(err)
	}
	targets := codec.Table{TableRef: catalog.TableRef{Def: targetsDef}}
	items := codec.Table{TableRef: catalog.TableRef{Def: itemsDef}}
	tx := newBitmapMemTxn()
	acct := statement(t)
	for i := int64(1); i <= 1030; i++ {
		if err := rowwrite.Apply(tx, acct, &targets, "VALUES", rowwrite.Change{New: encoded(t, targets, []types.Value{types.Int64Value(i), types.Int64Value(1)})}); err != nil {
			t.Fatal(err)
		}
	}
	if err := rowwrite.Apply(tx, acct, &targets, "VALUES", rowwrite.Change{New: encoded(t, targets, []types.Value{types.Int64Value(2000), types.Int64Value(0)})}); err != nil {
		t.Fatal(err)
	}
	for id := int64(1); id <= 8; id++ {
		target := id
		if id == 7 {
			target = 2000
		}
		if err := rowwrite.Apply(tx, acct, &items, "VALUES", rowwrite.Change{New: encoded(t, items, []types.Value{types.Int64Value(id), types.Int64Value(target), types.Int64Value(id % 2), types.Int64Value(10 * id)})}); err != nil {
			t.Fatal(err)
		}
	}
	where := EqPred{IndexID: grpIdx, Value: types.Int64Value(1)}
	lazy := []AdaptiveLinkPred{{Link: BitmapLinkExpr{
		Hops: []scanplan.LinkHop[codec.Table, catalog.ReadSource]{{
			Origin: items,
			Target: targets,
			Cols:   []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 1, Access: scanplan.LinkColIndex[catalog.ReadSource]{IndexID: tidIdx}}},
		}},
		Target: BitmapTargetPred{Expr: EqPred{IndexID: flagIdx, Value: types.Int64Value(1)}},
	}}}
	return tx, items, where, lazy, catalog.UniqueKey(uq)
}

// pointReads returns the ids of the rows of items whose keys tx recorded as
// point reads.
func pointReads(t *testing.T, tx *bitmapMemTxn, items codec.Table) []int64 {
	t.Helper()
	var ids []int64
	for id := int64(1); id <= 8; id++ {
		key, err := items.RowKey([]types.Value{types.Int64Value(id)})
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range tx.reads {
			if bytes.Equal(r.Lower, key) && bytes.Equal(r.Upper, codec.KeyAfter(key)) {
				ids = append(ids, id)
				break
			}
		}
	}
	return ids
}

// A page in the order of a UNIQUE constraint gives only the rows of WHERE
// that pass the links, and it records the read of a row only when the
// links read its values: the read of the bitmaps of WHERE holds whether a
// row is in WHERE. Its lookahead passes over the rows that WHERE or the
// links leave out, so a page after the last such row has no next page.
// A page cut off at a row out of WHERE resumes after that row.
func TestScanPageInTheOrderOfAUniqueConstraintKeepsWhereAndLinks(t *testing.T) {
	for _, c := range []struct {
		name  string
		links bool
		// last is the row after which the page looks ahead, or 0.
		last      int64
		wantRows  []int64
		wantMore  bool
		wantReads []int64
	}{
		{name: "where", wantRows: []int64{1, 3, 5, 7}},
		{name: "where and links", links: true, wantRows: []int64{1, 3, 5}, wantReads: []int64{1, 3, 5, 7}},
		{name: "lookahead past rows out of where", last: 5, wantRows: []int64{1, 3, 5}, wantMore: true},
		{name: "lookahead past the last row of where", last: 7, wantRows: []int64{1, 3, 5, 7}},
		{name: "lookahead past the last row of the links", links: true, last: 5, wantRows: []int64{1, 3, 5}, wantReads: []int64{1, 3, 5, 7}},
		{name: "lookahead before the last row of the links", links: true, last: 3, wantRows: []int64{1, 3}, wantMore: true, wantReads: []int64{1, 3, 5}},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx, items, where, lazy, uq := uniqueOrderTables(t)
			opts := PageScanOptions{Need: codec.Every(), Where: where, ScanLimit: UnlimitedPageScan()}
			if c.links {
				opts.LazyLinks = lazy
			}
			tx.resetCounters()
			var got []int64
			res, err := ScanPage(source.TransactionalScan(tx, tx), statement(t), items, Range{Key: uq}, nil, opts, func(row codec.Row, _ int) (PageAction, error) {
				id := row.Values[0].AsInt64()
				got = append(got, id)
				if id == c.last {
					return PageLookahead, nil
				}
				return PageContinue, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, c.wantRows) || res.HasMore != c.wantMore {
				t.Errorf("the page gives %v with HasMore %v, want %v with %v", got, res.HasMore, c.wantRows, c.wantMore)
			}
			wantReads := c.wantReads
			if wantReads == nil {
				wantReads = c.wantRows
			}
			if reads := pointReads(t, tx, items); !slices.Equal(reads, wantReads) {
				t.Errorf("the page records the reads of the rows %v, want %v", reads, wantReads)
			}
		})
	}

	t.Run("cutoff at a row out of where", func(t *testing.T) {
		tx, items, where, _, uq := uniqueOrderTables(t)
		var got []int64
		res, err := ScanPage(source.TransactionalScan(tx, tx), statement(t), items, Range{Key: uq}, nil, PageScanOptions{Need: codec.Every(), Reverse: true, Where: where, ScanLimit: mustBytesLimit(t, 1)}, func(row codec.Row, _ int) (PageAction, error) {
			got = append(got, row.Values[0].AsInt64())
			return PageContinue, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 0 || !res.CutOff || res.LastScannedRow == nil || res.LastScannedRow[0].AsInt64() != 8 || res.LastScannedRow[3].AsInt64() != 80 {
			t.Fatalf("the page gives %v, cut off %v after %v, want no row, cut off after the row 8 with u 80", got, res.CutOff, res.LastScannedRow)
		}
	})

	t.Run("bitmap scan", func(t *testing.T) {
		tx, items, where, lazy, uq := uniqueOrderTables(t)
		var got []int64
		if err := ScanBitmap(source.TransactionalScan(tx, tx), statement(t), items, BitmapScanOptions{Need: codec.Every(), Where: where, LazyLinks: lazy, OrderByKey: true, KeyRange: Range{Key: uq}}, func(row codec.Row, _ int) (bool, error) {
			got = append(got, row.Values[0].AsInt64())
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if want := []int64{1, 3, 5}; !slices.Equal(got, want) {
			t.Fatalf("the scan gives %v, want %v", got, want)
		}
	})
}
